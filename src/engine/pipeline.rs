//! Evaluates pipeline stages on single lines, for the stages SQL can't express.
//!
//! Semantics follow Loki's `pkg/logql/log`. Labels live in the line's three maps: parsers,
//! `label_format` and errors write `parsed`; `drop`/`keep` remove from all three. Errors are the
//! parsed labels `__error__` and `__error_details__`, and like in Loki they don't drop the line.

mod detect;
mod json;
mod logfmt;
mod pattern;
mod template;

use std::{borrow::Cow, collections::btree_map::Entry, sync::LazyLock};

use regex::Regex;

pub use self::detect::{DetectedField, FieldParser, FieldType, detect_fields};
use self::{json::JsonParser, logfmt::LogfmtParser, pattern::Pattern, template::Template};
use super::line::LogLine;
use crate::{
    logql::ast::{
        CmpOp, LabelFilter, LabelFormatOp, LabelSelector, LineFilterOp, MatchOp, Matcher, Parser,
        Stage, Unwrap, UnwrapConversion,
    },
    units::{duration_seconds, go_duration, parse_bytes, parse_float, u64_to_f64},
};

#[derive(Debug, thiserror::Error)]
#[error("invalid pipeline: {0}")]
pub struct CompileError(pub String);

/// Labels a stage sets when it fails.
pub const ERROR: &str = "__error__";
pub const ERROR_DETAILS: &str = "__error_details__";
/// Appended to an extracted label whose name a stream label or structured metadata holds.
const DUPLICATE_SUFFIX: &str = "_extracted";

const ERR_JSON: &str = "JSONParserErr";
const ERR_LOGFMT: &str = "LogfmtParserErr";
const ERR_LABEL_FILTER: &str = "LabelFilterErr";
const ERR_TEMPLATE: &str = "TemplateFormatErr";
const ERR_SAMPLE: &str = "SampleExtractionErr";

/// Stages compiled once per query (regexes, templates).
#[derive(Debug)]
pub struct Pipeline {
    stages: Vec<Compiled>,
}

#[derive(Debug)]
enum Compiled {
    LineFilter {
        negate: bool,
        any: Vec<LineMatch>,
    },
    Json(JsonParser),
    Logfmt(LogfmtParser),
    Regexp {
        re: Regex,
        names: Vec<(usize, String)>,
    },
    Pattern(Pattern),
    Unpack,
    LabelFilter(Filter),
    LineFormat(Template),
    LabelFormat(Vec<FormatOp>),
    Drop(Vec<Selector>),
    Keep(Vec<Selector>),
    Decolorize,
}

impl Pipeline {
    pub fn new(stages: &[Stage]) -> Result<Self, CompileError> {
        let stages = stages.iter().map(Compiled::new).collect::<Result<_, _>>()?;
        Ok(Self { stages })
    }

    /// Runs all stages; `false` means a filter dropped the line.
    pub fn process(&self, line: &mut LogLine) -> bool {
        self.stages.iter().all(|stage| stage.process(line))
    }
}

impl Compiled {
    fn new(stage: &Stage) -> Result<Self, CompileError> {
        Ok(match stage {
            Stage::LineFilter { op, values } => {
                let negate = matches!(
                    op,
                    LineFilterOp::NotContains | LineFilterOp::NotMatch | LineFilterOp::NotPattern
                );
                let any = values
                    .iter()
                    .map(|v| LineMatch::new(*op, v))
                    .collect::<Result<_, _>>()?;
                Self::LineFilter { negate, any }
            }
            Stage::Parser(Parser::Json(params)) => Self::Json(JsonParser::new(params)?),
            Stage::Parser(Parser::Logfmt {
                strict,
                keep_empty,
                params,
            }) => Self::Logfmt(LogfmtParser::new(*strict, *keep_empty, params)),
            Stage::Parser(Parser::Regexp(re)) => {
                let re = Regex::new(re).map_err(|e| CompileError(format!("regexp: {e}")))?;
                let names: Vec<_> = re
                    .capture_names()
                    .enumerate()
                    .filter_map(|(i, n)| Some((i, flatten_name(&[n?]))))
                    .collect();
                if names.is_empty() {
                    return Err(CompileError(
                        "regexp: at least one named capture must be supplied".to_owned(),
                    ));
                }
                Self::Regexp { re, names }
            }
            Stage::Parser(Parser::Pattern(p)) => {
                Self::Pattern(Pattern::parser(p).map_err(CompileError)?)
            }
            Stage::Parser(Parser::Unpack) => Self::Unpack,
            Stage::LabelFilter(f) => Self::LabelFilter(Filter::new(f)?),
            Stage::LineFormat(t) => Self::LineFormat(
                Template::new(t).map_err(|e| CompileError(format!("line_format: {e}")))?,
            ),
            Stage::LabelFormat(ops) => Self::LabelFormat(FormatOp::compile(ops)?),
            Stage::Drop(sels) => {
                Self::Drop(sels.iter().map(Selector::new).collect::<Result<_, _>>()?)
            }
            Stage::Keep(sels) => {
                Self::Keep(sels.iter().map(Selector::new).collect::<Result<_, _>>()?)
            }
            Stage::Decolorize => Self::Decolorize,
        })
    }

    fn process(&self, line: &mut LogLine) -> bool {
        match self {
            Self::LineFilter { negate, any } => {
                any.iter().any(|m| m.matches(&line.line)) != *negate
            }
            Self::Json(p) => {
                p.process(line);
                true
            }
            Self::Logfmt(p) => {
                p.process(line);
                true
            }
            Self::Regexp { re, names } => {
                let found: Vec<(String, String)> =
                    re.captures(&line.line).map_or_else(Vec::new, |caps| {
                        let value = |i: usize| caps.get(i).map_or("", |m| m.as_str()).to_owned();
                        names
                            .iter()
                            .map(|(i, name)| (name.clone(), value(*i)))
                            .collect()
                    });
                for (name, value) in found {
                    set_extracted(line, name, value);
                }
                true
            }
            Self::Pattern(p) => {
                let found: Vec<(String, String)> = p
                    .captures(&line.line)
                    .into_iter()
                    .zip(p.names())
                    .map(|(value, name)| (name.clone(), value.to_owned()))
                    .collect();
                for (name, value) in found {
                    set_extracted(line, name, value);
                }
                true
            }
            Self::Unpack => {
                json::unpack(line);
                true
            }
            Self::LabelFilter(f) => f.process(line),
            Self::LineFormat(t) => {
                match t.render(line) {
                    Ok(formatted) => line.line = formatted,
                    Err(e) => set_err(line, ERR_TEMPLATE, Some(e)),
                }
                true
            }
            Self::LabelFormat(ops) => {
                FormatOp::process(ops, line);
                true
            }
            Self::Drop(selectors) => {
                drop_labels(selectors, line);
                true
            }
            Self::Keep(selectors) => {
                keep_labels(selectors, line);
                true
            }
            Self::Decolorize => {
                if let Some(ansi) = ANSI.as_ref()
                    && let Cow::Owned(clean) = ansi.replace_all(&line.line, "")
                {
                    line.line = clean;
                }
                true
            }
        }
    }
}

/// ANSI escape sequences, the pattern of github.com/acarl005/stripansi (MIT).
static ANSI: LazyLock<Option<Regex>> = LazyLock::new(|| {
    Regex::new(
        r"[\x{1B}\x{9B}][\[\]()#;?]*(?:(?:(?:[a-zA-Z0-9]*(?:;[a-zA-Z0-9]*)*)?\x{07})|(?:(?:[0-9]{1,4}(?:;[0-9]{0,4})*)?[0-9A-PRZcf-ntqry=><~]))",
    )
    .ok()
});

// ---------------------------------------------------------------------------------------------
// Label helpers

/// Loki's label name sanitizing, for a nested json key path joined with `_`: invalid
/// characters become `_`, a leading digit gets a `_` prefix, blank parts are skipped.
fn flatten_name(path: &[&str]) -> String {
    let mut out = String::new();
    for part in path {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push('_');
        }
        if out.is_empty() && part.starts_with(|c: char| c.is_ascii_digit()) {
            out.push('_');
        }
        out.extend(part.chars().map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        }));
    }
    out
}

/// Sets a label a parser extracted: renamed with `_extracted` when a stream label or structured
/// metadata holds the name, skipped when an earlier parser already set it (the first value wins).
fn set_extracted(line: &mut LogLine, name: String, value: String) {
    if name.is_empty() {
        return;
    }
    let name = if line.stream.contains_key(&name) || line.metadata.contains_key(&name) {
        name + DUPLICATE_SUFFIX
    } else {
        name
    };
    if let Entry::Vacant(e) = line.parsed.entry(name) {
        e.insert(value);
    }
}

/// Sets a parsed label, which takes over the name from structured metadata.
fn set_parsed(line: &mut LogLine, name: String, value: String) {
    line.metadata.remove(&name);
    line.parsed.insert(name, value);
}

fn set_err(line: &mut LogLine, err: &str, details: Option<String>) {
    line.parsed.insert(ERROR.to_owned(), err.to_owned());
    match details.filter(|d| !d.is_empty()) {
        Some(d) => line.parsed.insert(ERROR_DETAILS.to_owned(), d),
        None => line.parsed.remove(ERROR_DETAILS),
    };
}

fn has_err(line: &LogLine) -> bool {
    line.parsed.get(ERROR).is_some_and(|e| !e.is_empty())
}

fn remove_label(line: &mut LogLine, name: &str) {
    line.stream.remove(name);
    line.metadata.remove(name);
    line.parsed.remove(name);
}

// ---------------------------------------------------------------------------------------------
// Line filters

#[derive(Debug)]
enum LineMatch {
    Contains(String),
    Regex(Regex),
    Pattern(Pattern),
}

impl LineMatch {
    fn new(op: LineFilterOp, value: &str) -> Result<Self, CompileError> {
        Ok(match op {
            LineFilterOp::Contains | LineFilterOp::NotContains => Self::Contains(value.to_owned()),
            LineFilterOp::Match | LineFilterOp::NotMatch => Self::Regex(
                Regex::new(value).map_err(|e| CompileError(format!("line filter: {e}")))?,
            ),
            LineFilterOp::Pattern | LineFilterOp::NotPattern => {
                Self::Pattern(Pattern::line_filter(value).map_err(CompileError)?)
            }
        })
    }

    fn matches(&self, line: &str) -> bool {
        match self {
            Self::Contains(s) => line.contains(s.as_str()),
            Self::Regex(re) => re.is_match(line),
            Self::Pattern(p) => p.matches(line),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Label filters

/// A string matcher; regexes are anchored on both ends and `.` matches newlines, as in Loki.
#[derive(Debug)]
struct StrMatch {
    negate: bool,
    kind: StrMatchKind,
}

#[derive(Debug)]
enum StrMatchKind {
    Eq(String),
    Re(Regex),
}

impl StrMatch {
    fn new(op: MatchOp, value: &str) -> Result<Self, CompileError> {
        let kind = match op {
            MatchOp::Eq | MatchOp::Neq => StrMatchKind::Eq(value.to_owned()),
            MatchOp::Re | MatchOp::Nre => StrMatchKind::Re(
                Regex::new(&format!("^(?s:{value})$"))
                    .map_err(|e| CompileError(format!("label matcher: {e}")))?,
            ),
        };
        Ok(Self {
            negate: matches!(op, MatchOp::Neq | MatchOp::Nre),
            kind,
        })
    }

    fn matches(&self, value: &str) -> bool {
        let hit = match &self.kind {
            StrMatchKind::Eq(s) => s == value,
            StrMatchKind::Re(re) => re.is_match(value),
        };
        hit != self.negate
    }
}

#[derive(Debug)]
enum Filter {
    And(Box<Filter>, Box<Filter>),
    Or(Box<Filter>, Box<Filter>),
    Str {
        name: String,
        m: StrMatch,
    },
    Number {
        name: String,
        op: CmpOp,
        value: f64,
    },
    Duration {
        name: String,
        op: CmpOp,
        nanos: i128,
    },
    Bytes {
        name: String,
        op: CmpOp,
        value: u64,
    },
}

impl Filter {
    fn new(f: &LabelFilter) -> Result<Self, CompileError> {
        Ok(match f {
            LabelFilter::And(a, b) => Self::And(Box::new(Self::new(a)?), Box::new(Self::new(b)?)),
            LabelFilter::Or(a, b) => Self::Or(Box::new(Self::new(a)?), Box::new(Self::new(b)?)),
            LabelFilter::Matcher(Matcher { name, op, value }) => Self::Str {
                name: name.clone(),
                m: StrMatch::new(*op, value)?,
            },
            LabelFilter::Number { name, op, value } => Self::Number {
                name: name.clone(),
                op: *op,
                value: *value,
            },
            LabelFilter::Duration { name, op, value } => Self::Duration {
                name: name.clone(),
                op: *op,
                nanos: i128::try_from(value.as_nanos()).unwrap_or(i128::MAX),
            },
            LabelFilter::Bytes { name, op, value } => Self::Bytes {
                name: name.clone(),
                op: *op,
                value: *value,
            },
        })
    }

    /// Like Loki: a missing label fails a numeric comparison; a value that doesn't convert sets
    /// `__error__` (unless one is set already) and passes, so `| __error__=""` can drop it.
    fn process(&self, line: &mut LogLine) -> bool {
        match self {
            // `and` evaluates both sides, either may set an error.
            Self::And(a, b) => {
                let left = a.process(line);
                b.process(line) && left
            }
            Self::Or(a, b) => a.process(line) || b.process(line),
            Self::Str { name, m } => m.matches(line.get(name).unwrap_or_default()),
            Self::Number { name, op, value } => {
                compare_label(line, name, parse_float, |v| cmp(*op, &v, value))
            }
            Self::Duration { name, op, nanos } => {
                compare_label(line, name, go_duration, |v| cmp(*op, &i128::from(v), nanos))
            }
            Self::Bytes { name, op, value } => {
                compare_label(line, name, parse_bytes, |v| cmp(*op, &v, value))
            }
        }
    }
}

fn compare_label<T>(
    line: &mut LogLine,
    name: &str,
    parse: impl FnOnce(&str) -> Result<T, String>,
    test: impl FnOnce(T) -> bool,
) -> bool {
    let Some(raw) = line.get(name) else {
        return false;
    };
    match parse(raw) {
        Ok(v) => test(v),
        Err(e) => {
            if !has_err(line) {
                set_err(line, ERR_LABEL_FILTER, Some(e));
            }
            true
        }
    }
}

fn cmp<T: PartialOrd>(op: CmpOp, a: &T, b: &T) -> bool {
    match op {
        CmpOp::Eq => a == b,
        CmpOp::Neq => a != b,
        CmpOp::Gt => a > b,
        CmpOp::Ge => a >= b,
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
    }
}

// ---------------------------------------------------------------------------------------------
// label_format, drop, keep

#[derive(Debug)]
enum FormatOp {
    Rename { dst: String, src: String },
    Template { dst: String, template: Template },
}

impl FormatOp {
    fn compile(ops: &[LabelFormatOp]) -> Result<Vec<Self>, CompileError> {
        let mut seen = Vec::new();
        ops.iter()
            .map(|op| {
                let dst = match op {
                    LabelFormatOp::Rename { dst, .. } | LabelFormatOp::Template { dst, .. } => dst,
                };
                if dst == ERROR {
                    return Err(CompileError(format!("label_format: {ERROR} cannot be formatted")));
                }
                if seen.contains(&dst) {
                    return Err(CompileError(format!(
                        "label_format: multiple label name '{dst}' not allowed in a single format operation"
                    )));
                }
                seen.push(dst);
                Ok(match op {
                    LabelFormatOp::Rename { dst, src } => Self::Rename { dst: dst.clone(), src: src.clone() },
                    LabelFormatOp::Template { dst, template } => Self::Template {
                        dst: dst.clone(),
                        template: Template::new(template)
                            .map_err(|e| CompileError(format!("label_format {dst}: {e}")))?,
                    },
                })
            })
            .collect()
    }

    /// Applies the operations in order. Like Loki, templates see the labels as they were when
    /// the first template ran, so all templates render at that point.
    fn process(ops: &[Self], line: &mut LogLine) {
        let mut rendered: Option<Vec<Option<Result<String, String>>>> = None;
        for (i, op) in ops.iter().enumerate() {
            match op {
                Self::Rename { dst, src } => {
                    if let Some(v) = line.get(src).map(str::to_owned) {
                        set_parsed(line, dst.clone(), v);
                        remove_label(line, src);
                    }
                }
                Self::Template { dst, .. } => {
                    let rendered = rendered.get_or_insert_with(|| {
                        ops.iter()
                            .map(|op| match op {
                                Self::Template { template, .. } => Some(template.render(line)),
                                Self::Rename { .. } => None,
                            })
                            .collect()
                    });
                    match rendered.get_mut(i).and_then(Option::take) {
                        Some(Ok(v)) => set_parsed(line, dst.clone(), v),
                        Some(Err(e)) => set_err(line, ERR_TEMPLATE, Some(e)),
                        None => {}
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
enum Selector {
    Name(String),
    Matcher { name: String, m: StrMatch },
}

impl Selector {
    fn new(sel: &LabelSelector) -> Result<Self, CompileError> {
        Ok(match sel {
            LabelSelector::Name(n) => Self::Name(n.clone()),
            LabelSelector::Matcher(Matcher { name, op, value }) => Self::Matcher {
                name: name.clone(),
                m: StrMatch::new(*op, value)?,
            },
        })
    }

    fn name(&self) -> &str {
        match self {
            Self::Name(n) | Self::Matcher { name: n, .. } => n,
        }
    }

    /// Whether the selector picks the label `name` with this line's value.
    fn selects(&self, name: &str, line: &LogLine) -> bool {
        self.name() == name
            && match self {
                Self::Name(_) => true,
                Self::Matcher { m, .. } => m.matches(line.get(name).unwrap_or_default()),
            }
    }
}

fn drop_labels(sels: &[Selector], line: &mut LogLine) {
    for sel in sels {
        let name = sel.name();
        if !sel.selects(name, line) {
            continue;
        }
        // Dropping `__error__` keeps `__error_details__` and vice versa, like Loki.
        if name == ERROR || name == ERROR_DETAILS {
            line.parsed.remove(name);
        } else {
            remove_label(line, name);
        }
    }
}

/// Keeps the selected labels from all three maps, plus the error labels.
fn keep_labels(sels: &[Selector], line: &mut LogLine) {
    if sels.is_empty() {
        return;
    }
    let mut names: Vec<&String> = line
        .stream
        .keys()
        .chain(line.metadata.keys())
        .chain(line.parsed.keys())
        .collect();
    names.sort_unstable();
    names.dedup();
    let doomed: Vec<String> = names
        .into_iter()
        .filter(|n| *n != ERROR && *n != ERROR_DETAILS && !sels.iter().any(|s| s.selects(n, line)))
        .cloned()
        .collect();
    for name in doomed {
        remove_label(line, &name);
    }
}

// ---------------------------------------------------------------------------------------------
// unwrap

/// The sample value of `| unwrap` for a line that went through the pipeline. `None` when the
/// label is missing or empty (Loki skips such lines); `Err` holds the conversion error.
#[must_use]
pub fn unwrap_value(line: &LogLine, unwrap: &Unwrap) -> Option<Result<f64, String>> {
    let raw = line.get(&unwrap.label).filter(|v| !v.is_empty())?;
    Some(match unwrap.conversion {
        UnwrapConversion::None => parse_float(raw),
        UnwrapConversion::Duration => go_duration(raw).map(duration_seconds),
        UnwrapConversion::Bytes => parse_bytes(raw).map(u64_to_f64),
    })
}

/// `| unwrap` with its post filters, Loki's `streamLabelSampleExtractor` after the pipeline.
#[derive(Debug)]
pub struct Unwrapper {
    unwrap: Unwrap,
    post_filters: Vec<Filter>,
}

impl Unwrapper {
    pub fn new(unwrap: &Unwrap) -> Result<Self, CompileError> {
        Ok(Self {
            unwrap: unwrap.clone(),
            post_filters: unwrap
                .post_filters
                .iter()
                .map(Filter::new)
                .collect::<Result<_, _>>()?,
        })
    }

    /// The sample value, or `None` when the line yields no sample. A value that doesn't convert
    /// becomes 0 with `__error__="SampleExtractionErr"`, which a post filter like
    /// `| __error__=""` can drop.
    pub fn process(&self, line: &mut LogLine) -> Option<f64> {
        let value = match unwrap_value(line, &self.unwrap)? {
            Ok(v) => v,
            Err(e) => {
                set_err(line, ERR_SAMPLE, Some(e));
                0.0
            }
        };
        self.post_filters
            .iter()
            .all(|f| f.process(line))
            .then_some(value)
    }
}

/// Owned label pairs, as `Labels` or a `Vec`.
#[cfg(test)]
fn labels<T: FromIterator<(String, String)>>(pairs: &[(&str, &str)]) -> T {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[cfg(test)]
mod tests;
