//! Moves the parts of a LogQL log expression that SQL can evaluate into `WHERE` conditions.

use regex::Regex;

use crate::{
    engine::{
        level,
        logs::Prepared,
        matcher::LabelMatcher,
        pipeline::{ERROR, ERROR_DETAILS, Filter},
    },
    greptime::Schema,
    logql::ast::{
        LabelFilter, LabelFormatOp, LabelSelector, LineFilterOp, MatchOp, Matcher, Stage,
    },
};

use super::{detected_level, metadata_value, quote_ident, quote_str};

/// A log expression split into SQL conditions and the stages left for the Rust pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pushdown {
    /// SQL boolean expressions, all of which must hold. Empty means "all lines".
    pub conditions: Vec<String>,
    /// Indices of the stages SQL can't evaluate, in order.
    pub remaining: Vec<usize>,
}

/// Splits `query` into SQL conditions and remaining stages.
///
/// - Stream matchers become conditions. Matchers on labels that aren't columns compare
///   against `""`, since Loki treats a missing label as empty, and fold to `FALSE` or to TRUE,
///   which is dropped.
/// - Line filters (`|=`, `!=`, `|~`, `!~`) are pushed unless `line_format`/`decolorize`
///   changed the line before them. Pattern filters (`|>`, `!>`) stay.
/// - Label filters made only of string matchers (with `and`/`or`) are pushed unless an
///   earlier stage may set (`may_set`) one of their labels. A label then still has the value
///   it has in the table: a label column, `detected_level`, structured metadata, else `""`.
/// - `drop` of labels that are absent (not in the table, set by no earlier stage) does
///   nothing, e.g. `drop __error__` before anything could fail.
///
/// Pushed stages change no labels, so only the remaining ones can set a label. Pushing filters
/// ahead of other stages is safe because filters commute with stages that don't change what
/// they look at.
#[must_use]
pub fn pushdown(schema: &Schema, query: &Prepared) -> Pushdown {
    let stages = &query.log.pipeline;
    let mut conditions = matchers(schema, &query.selector);
    let mut remaining: Vec<usize> = Vec::new();
    for (i, stage) in stages.iter().enumerate() {
        let before = || remaining.iter().map(|&j| &stages[j]);
        let set_before = |name: &str| before().any(|s| may_set(s, name));
        let cond = match stage {
            Stage::LineFilter { op, values }
                if !before().any(|s| matches!(s, Stage::LineFormat(_) | Stage::Decolorize)) =>
            {
                line_filter(schema, *op, values)
            }
            Stage::LabelFilter(_) => query
                .pipeline
                .label_filter(i)
                .and_then(|f| label_filter(schema, f, &set_before)),
            Stage::Drop(selectors)
                if selectors.iter().all(|s| {
                    let name = selector_name(s);
                    !set_before(name) && initial(schema, name).is_none()
                }) =>
            {
                Some(Cond::True)
            }
            _ => None,
        };
        match cond {
            Some(cond) => cond.push_to(&mut conditions),
            None => remaining.push(i),
        }
    }
    Pushdown {
        conditions,
        remaining,
    }
}

/// Conditions for a compiled stream selector, e.g. the `query` of metadata endpoints.
#[must_use]
pub fn matchers(schema: &Schema, selector: &[LabelMatcher]) -> Vec<String> {
    let mut conditions = Vec::new();
    for m in selector {
        stream_matcher(schema, m).push_to(&mut conditions);
    }
    conditions
}

/// One condition for the lines any of `selectors` selects, like `/series`' `match[]`; no
/// selectors select everything.
#[must_use]
pub fn any_matchers(schema: &Schema, selectors: &[Vec<LabelMatcher>]) -> Vec<String> {
    let mut conditions = Vec::new();
    if !selectors.is_empty() {
        selectors
            .iter()
            .map(|selector| {
                selector
                    .iter()
                    .map(|m| stream_matcher(schema, m))
                    .fold(Cond::True, Cond::and)
            })
            .fold(Cond::False, Cond::or)
            .push_to(&mut conditions);
    }
    conditions
}

/// A stream matcher; labels that aren't columns are missing, i.e. `""`.
fn stream_matcher(schema: &Schema, m: &LabelMatcher) -> Cond {
    if schema.is_label(&m.name) {
        column_matcher(&quote_ident(&m.name), true, m)
    } else {
        Cond::known(m.matches(""))
    }
}

/// A condition, folded where it is known at plan time.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Cond {
    True,
    False,
    Sql(String),
}

impl Cond {
    fn known(holds: bool) -> Self {
        if holds { Self::True } else { Self::False }
    }

    /// Adds the condition to `conditions`; TRUE adds nothing.
    fn push_to(self, conditions: &mut Vec<String>) {
        match self {
            Self::True => {}
            Self::False => conditions.push("FALSE".to_owned()),
            Self::Sql(sql) => conditions.push(sql),
        }
    }

    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, c) | (c, Self::True) => c,
            (Self::Sql(a), Self::Sql(b)) => Self::Sql(format!("({a}) AND ({b})")),
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, c) | (c, Self::False) => c,
            (Self::Sql(a), Self::Sql(b)) => Self::Sql(format!("({a}) OR ({b})")),
        }
    }
}

/// A regex as SQL literal. `DataFusion` rewrites literal-only regexes (`a\\b`, `x$`) to `LIKE`
/// without escaping backslashes, so `\\d` would match `d`. A capture group stops that rewrite.
fn regex_str(re: &str) -> String {
    if re.contains('\\') {
        quote_str(&format!("({re})"))
    } else {
        quote_str(re)
    }
}

/// `expr op value`. A NULL `expr` acts like `""`; `IS NULL` is only added when the matcher
/// accepts `""`, so plain comparisons stay index-friendly.
fn column_matcher(expr: &str, nullable: bool, m: &LabelMatcher) -> Cond {
    let re = || regex_str(m.regex().map_or("", Regex::as_str));
    let cond = match (m.op, m.value.as_str()) {
        (MatchOp::Re, ".*") => return Cond::True,
        (MatchOp::Nre, ".*") => return Cond::False,
        (MatchOp::Eq, v) => format!("{expr} = {}", quote_str(v)),
        (MatchOp::Neq, v) => format!("{expr} <> {}", quote_str(v)),
        (MatchOp::Re, ".+") => format!("{expr} <> ''"),
        (MatchOp::Re, _) => format!("{expr} ~ {}", re()),
        (MatchOp::Nre, _) => format!("{expr} !~ {}", re()),
    };
    Cond::Sql(if nullable && m.matches("") {
        format!("{expr} IS NULL OR {cond}")
    } else {
        cond
    })
}

fn line_filter(schema: &Schema, op: LineFilterOp, values: &[String]) -> Option<Cond> {
    let line = quote_ident(&schema.line_column);
    let each = |op: &str, sep: &str| {
        let parts: Vec<_> = values
            .iter()
            .map(|v| match op {
                "contains" => format!("contains({line}, {})", quote_str(v)),
                _ => format!("{line} {op} {}", regex_str(v)),
            })
            .collect();
        parts.join(sep)
    };
    let sql = match op {
        LineFilterOp::Contains => each("contains", " OR "),
        LineFilterOp::NotContains => format!("NOT ({})", each("contains", " OR ")),
        LineFilterOp::Match => each("~", " OR "),
        LineFilterOp::NotMatch => each("!~", " AND "),
        LineFilterOp::Pattern | LineFilterOp::NotPattern => return None,
    };
    Some(if values.is_empty() {
        Cond::True
    } else {
        Cond::Sql(sql)
    })
}

/// `None` if the filter needs something SQL doesn't have (numbers, labels an earlier stage
/// may have set).
fn label_filter(
    schema: &Schema,
    filter: &Filter,
    set_before: &dyn Fn(&str) -> bool,
) -> Option<Cond> {
    let sub = |f| label_filter(schema, f, set_before);
    match filter {
        Filter::And(a, b) => Some(sub(a)?.and(sub(b)?)),
        Filter::Or(a, b) => Some(sub(a)?.or(sub(b)?)),
        Filter::Str(m) if !set_before(&m.name) => Some(match initial(schema, &m.name) {
            Some((expr, nullable)) => column_matcher(&expr, nullable, m),
            None => Cond::known(m.matches("")),
        }),
        _ => None,
    }
}

/// A label's value before any stage ran, as SQL, and whether it may be NULL. `None` if no line
/// has the label. Names starting with `__` belong to the pipeline, like `__error__`.
fn initial(schema: &Schema, name: &str) -> Option<(String, bool)> {
    if schema.is_label(name) {
        Some((quote_ident(name), true))
    } else if name == level::LABEL {
        Some((format!("({})", detected_level(schema)), false))
    } else if name.starts_with("__") {
        None
    } else {
        metadata_value(schema, name).map(|value| (value, true))
    }
}

/// Whether `stage` may set, change or remove the label `name`. Stages that can fail set
/// [`ERROR`] and [`ERROR_DETAILS`].
fn may_set(stage: &Stage, name: &str) -> bool {
    let error = name == ERROR || name == ERROR_DETAILS;
    match stage {
        // `detected_level` is structured metadata, so a parser would add `detected_level_extracted`.
        Stage::Parser(_) => name != level::LABEL,
        Stage::LabelFormat(ops) => ops.iter().any(|op| match op {
            LabelFormatOp::Rename { dst, src } => dst == name || src == name,
            LabelFormatOp::Template { dst, .. } => dst == name || error,
        }),
        Stage::LineFormat(_) => error,
        Stage::LabelFilter(f) => error && converts(f),
        Stage::Drop(selectors) => selectors.iter().any(|s| selector_name(s) == name),
        // `keep` keeps the error labels and the labels it names bare.
        Stage::Keep(selectors) => {
            !error
                && !selectors
                    .iter()
                    .any(|s| matches!(s, LabelSelector::Name(n) if n == name))
        }
        Stage::LineFilter { .. } | Stage::Decolorize => false,
    }
}

/// Whether the filter converts values (numbers, durations, bytes), which can fail.
fn converts(filter: &LabelFilter) -> bool {
    match filter {
        LabelFilter::And(a, b) | LabelFilter::Or(a, b) => converts(a) || converts(b),
        LabelFilter::Matcher(_) => false,
        LabelFilter::Number { .. } | LabelFilter::Duration { .. } | LabelFilter::Bytes { .. } => {
            true
        }
    }
}

fn selector_name(selector: &LabelSelector) -> &str {
    match selector {
        LabelSelector::Name(name) | LabelSelector::Matcher(Matcher { name, .. }) => name,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::matcher,
        greptime::TimeUnit,
        logql::ast::{LogExpr, Parser},
    };

    fn push(schema: &Schema, log: &LogExpr) -> Pushdown {
        pushdown(schema, &Prepared::new(log).unwrap())
    }

    fn schema() -> Schema {
        Schema {
            table: "logs".into(),
            time_column: "ts".into(),
            time_unit: TimeUnit::Nanosecond,
            line_column: "line".into(),
            label_columns: vec!["job".into(), "level".into()],
            metadata_column: None,
        }
    }

    fn m(name: &str, op: MatchOp, value: &str) -> Matcher {
        Matcher {
            name: name.into(),
            op,
            value: value.into(),
        }
    }

    fn filter(name: &str, op: MatchOp, value: &str) -> Stage {
        Stage::LabelFilter(LabelFilter::Matcher(m(name, op, value)))
    }

    fn contains(v: &str) -> Stage {
        Stage::LineFilter {
            op: LineFilterOp::Contains,
            values: vec![v.into()],
        }
    }

    #[test]
    fn selector_matchers() {
        let s = schema();
        let conds = |sel: &[Matcher]| matchers(&s, &matcher::compile(sel).unwrap());
        assert_eq!(conds(&[]), Vec::<String>::new());
        assert_eq!(conds(&[m("job", MatchOp::Eq, "a")]), [r#""job" = 'a'"#]);
        assert_eq!(conds(&[m("job", MatchOp::Neq, "")]), [r#""job" <> ''"#]);
        assert_eq!(
            conds(&[m("job", MatchOp::Neq, "a")]),
            [r#""job" IS NULL OR "job" <> 'a'"#]
        );
        assert_eq!(
            conds(&[m("job", MatchOp::Re, "a|b")]),
            [r#""job" ~ '^(?s:a|b)$'"#]
        );
        assert_eq!(
            conds(&[m("job", MatchOp::Re, "a*")]),
            [r#""job" IS NULL OR "job" ~ '^(?s:a*)$'"#]
        );
        assert_eq!(conds(&[m("job", MatchOp::Re, ".+")]), [r#""job" <> ''"#]);
        assert_eq!(conds(&[m("job", MatchOp::Re, ".*")]), Vec::<String>::new());
        // `pod` is not a column, so it compares against "".
        assert_eq!(conds(&[m("pod", MatchOp::Eq, "")]), Vec::<String>::new());
        assert_eq!(conds(&[m("pod", MatchOp::Re, ".+")]), ["FALSE"]);
    }

    #[test]
    fn any_selector() {
        let s = schema();
        let any = |selectors: &[&[Matcher]]| {
            let selectors: Vec<_> = selectors
                .iter()
                .map(|sel| matcher::compile(sel).unwrap())
                .collect();
            any_matchers(&s, &selectors)
        };
        let a = m("job", MatchOp::Eq, "a");
        let b = m("level", MatchOp::Eq, "b");
        let missing = m("pod", MatchOp::Eq, "x");
        assert_eq!(any(&[]), Vec::<String>::new());
        assert_eq!(any(&[&[]]), Vec::<String>::new());
        assert_eq!(
            any(&[&[a.clone(), b.clone()], std::slice::from_ref(&b)]),
            [r#"(("job" = 'a') AND ("level" = 'b')) OR ("level" = 'b')"#]
        );
        assert_eq!(
            any(&[&[a.clone(), missing.clone()], &[b]]),
            [r#""level" = 'b'"#]
        );
        assert_eq!(any(&[&[a, missing]]), ["FALSE"]);
    }

    #[test]
    fn stages() {
        let s = schema();
        let log = LogExpr {
            selector: vec![m("job", MatchOp::Eq, "a")],
            pipeline: vec![
                Stage::LineFilter {
                    op: LineFilterOp::Contains,
                    values: vec!["x".into(), "y".into()],
                },
                Stage::LineFilter {
                    op: LineFilterOp::Pattern,
                    values: vec!["<_> x".into()],
                },
                Stage::Parser(Parser::Json(vec![])),
                filter("level", MatchOp::Eq, "info"),
                filter("detected_level", MatchOp::Neq, ""),
                filter("status", MatchOp::Eq, "500"),
                Stage::LineFilter {
                    op: LineFilterOp::NotMatch,
                    values: vec![r"\d".into()],
                },
                Stage::LineFormat("{{.msg}}".into()),
                contains("z"),
            ],
        };
        let p = push(&s, &log);
        assert_eq!(
            p.conditions[..2],
            [
                r#""job" = 'a'"#.to_owned(),
                r#"contains("line", 'x') OR contains("line", 'y')"#.to_owned(),
            ]
        );
        assert!(p.conditions[2].ends_with(" <> ''"));
        assert_eq!(p.conditions[3], r#""line" !~ '(\d)'"#);
        // `level` after `json` may come from the line.
        assert_eq!(p.remaining, [1, 2, 3, 5, 7, 8]);
    }

    #[test]
    fn label_changes_block_pushdown() {
        let s = schema();
        let blocked = |before: Stage| {
            let log = LogExpr {
                selector: vec![],
                pipeline: vec![before, filter("job", MatchOp::Eq, "a")],
            };
            push(&s, &log).conditions.is_empty()
        };
        let rename = LabelFormatOp::Rename {
            dst: "x".into(),
            src: "job".into(),
        };
        assert!(blocked(Stage::LabelFormat(vec![rename])));
        assert!(blocked(Stage::Drop(vec![LabelSelector::Name(
            "job".into()
        )])));
        assert!(blocked(Stage::Keep(vec![LabelSelector::Name(
            "level".into()
        )])));
        assert!(!blocked(Stage::Keep(vec![LabelSelector::Name(
            "job".into()
        )])));
        assert!(!blocked(Stage::Drop(vec![LabelSelector::Name(
            "__error__".into()
        )])));
        assert!(blocked(Stage::Parser(Parser::Unpack)));
    }

    #[test]
    fn structured_metadata_and_error_drops() {
        let s = Schema {
            metadata_column: Some("meta".into()),
            ..schema()
        };
        let drop_errors = || {
            Stage::Drop(vec![
                LabelSelector::Name("__error__".into()),
                LabelSelector::Name("__error_details__".into()),
            ])
        };
        let log = LogExpr {
            selector: vec![],
            pipeline: vec![
                drop_errors(),
                filter("pod", MatchOp::Neq, ""),
                filter("trace", MatchOp::Eq, "t1"),
                filter("__error__", MatchOp::Eq, ""),
                Stage::Parser(Parser::Logfmt {
                    strict: false,
                    keep_empty: false,
                    params: vec![],
                }),
                filter("pod", MatchOp::Eq, "p1"),
                drop_errors(),
            ],
        };
        let p = push(&s, &log);
        assert_eq!(
            p.conditions,
            [
                r#"json_get_string("meta", 'pod') <> ''"#,
                r#"json_get_string("meta", 'trace') = 't1'"#
            ]
        );
        // Nothing can have failed before the parser, so `__error__=""` holds. After it the label
        // may come from the line, and the parser may set errors.
        assert_eq!(p.remaining, [4, 5, 6]);
        // Without a metadata column `pod` and `trace` are missing.
        let p = push(&schema(), &log);
        assert_eq!(p.conditions, ["FALSE", "FALSE"]);
        assert_eq!(p.remaining, [4, 5, 6]);
    }

    #[test]
    fn stages_that_may_fail_set_errors() {
        let s = schema();
        let error_filter_pushed = |before: Stage| {
            let log = LogExpr {
                selector: vec![],
                pipeline: vec![before, filter(ERROR, MatchOp::Eq, "")],
            };
            !push(&s, &log).remaining.contains(&1)
        };
        let number = LabelFilter::Number {
            name: "x".into(),
            op: crate::logql::ast::CmpOp::Gt,
            value: 1.0,
        };
        assert!(!error_filter_pushed(Stage::LabelFilter(number)));
        assert!(!error_filter_pushed(Stage::LineFormat("{{.x}}".into())));
        assert!(error_filter_pushed(Stage::Keep(vec![LabelSelector::Name(
            "job".into()
        )])));
        assert!(error_filter_pushed(contains("x")));
        assert!(error_filter_pushed(filter("job", MatchOp::Eq, "a")));
    }

    #[test]
    fn mixed_label_filter_stays() {
        let s = schema();
        let f = LabelFilter::Or(
            Box::new(LabelFilter::Matcher(m("job", MatchOp::Eq, "a"))),
            Box::new(LabelFilter::Number {
                name: "job".into(),
                op: crate::logql::ast::CmpOp::Gt,
                value: 1.0,
            }),
        );
        let log = LogExpr {
            selector: vec![],
            pipeline: vec![Stage::LabelFilter(f)],
        };
        let p = push(&s, &log);
        assert_eq!(p.conditions, Vec::<String>::new());
        assert_eq!(p.remaining, [0]);
    }
}
