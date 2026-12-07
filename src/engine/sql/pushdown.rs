//! Moves the parts of a LogQL log expression that SQL can evaluate into `WHERE` conditions.

use regex::Regex;

use crate::{
    engine::{level, logs::Prepared, matcher::LabelMatcher, pipeline::Filter},
    greptime::Schema,
    logql::ast::{LabelFilter, LabelFormatOp, LabelSelector, LineFilterOp, MatchOp, Stage},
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
/// - Stream matchers become conditions; matchers on labels that aren't columns compare
///   against `""` (Loki: missing label == empty) and fold to TRUE (dropped) or `FALSE`.
/// - Line filters (`|=`, `!=`, `|~`, `!~`) are pushed unless `line_format`/`decolorize`
///   changed the line before them. Pattern filters (`|>`, `!>`) stay.
/// - Label filters made only of string matchers (with `and`/`or`) over label columns,
///   `detected_level` or structured metadata are pushed unless an earlier
///   `label_format`/`drop`/`keep` touches one of their labels. After a parser only
///   `detected_level` is pushed: the parser sets the labels a stream lacks, and the column of
///   such a stream is empty.
/// - `drop __error__, __error_details__` is dropped while no earlier stage could set an error.
///
/// Pushing filters ahead of other stages is safe: filters commute with stages that don't
/// change what they look at.
#[must_use]
pub fn pushdown(schema: &Schema, query: &Prepared<'_>) -> Pushdown {
    let stages = &query.log.pipeline;
    let mut conditions = matchers(schema, &query.selector);
    let mut remaining: Vec<usize> = Vec::new();
    let mut line_changed = false;
    for (i, stage) in stages.iter().enumerate() {
        let before = &stages[..i];
        let cond = match stage {
            Stage::LineFilter { op, values } if !line_changed => line_filter(schema, *op, values),
            Stage::LabelFilter(filter) if !touched(before, filter) => {
                let parsed = before.iter().any(|s| matches!(s, Stage::Parser(_)));
                query
                    .pipeline
                    .label_filter(i)
                    .and_then(|f| label_filter(schema, f, parsed))
            }
            Stage::Drop(selectors)
                if selectors.iter().all(is_error_label)
                    && remaining
                        .iter()
                        .all(|&j| matches!(stages[j], Stage::LineFilter { .. })) =>
            {
                Some(Cond::True)
            }
            _ => None,
        };
        line_changed |= matches!(stage, Stage::LineFormat(_) | Stage::Decolorize);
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

/// Conditions for a compiled stream selector, e.g. the `query`/`match[]` of metadata
/// endpoints.
#[must_use]
pub fn matchers(schema: &Schema, selector: &[LabelMatcher]) -> Vec<String> {
    let mut conditions = Vec::new();
    for m in selector {
        let cond = if schema.is_label(&m.name) {
            column_matcher(&quote_ident(&m.name), true, m)
        } else {
            Cond::known(m.matches(""))
        };
        cond.push_to(&mut conditions);
    }
    conditions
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

/// `None` if the filter needs something SQL doesn't have (numbers, parsed labels, errors).
/// `parsed`: a parser ran before the filter, so labels may come from the line.
fn label_filter(schema: &Schema, filter: &Filter, parsed: bool) -> Option<Cond> {
    match filter {
        Filter::And(a, b) => {
            Some(label_filter(schema, a, parsed)?.and(label_filter(schema, b, parsed)?))
        }
        Filter::Or(a, b) => {
            Some(label_filter(schema, a, parsed)?.or(label_filter(schema, b, parsed)?))
        }
        Filter::Str(m) if !parsed && schema.is_label(&m.name) => {
            Some(column_matcher(&quote_ident(&m.name), true, m))
        }
        Filter::Str(m) if m.name == level::LABEL => Some(column_matcher(
            &format!("({})", detected_level(schema)),
            false,
            m,
        )),
        Filter::Str(m) if !parsed && !m.name.starts_with("__") => {
            metadata_value(schema, &m.name).map(|value| column_matcher(&value, true, m))
        }
        _ => None,
    }
}

/// A bare `__error__` or `__error_details__` in `drop`.
fn is_error_label(selector: &LabelSelector) -> bool {
    matches!(selector, LabelSelector::Name(n) if n == "__error__" || n == "__error_details__")
}

/// Whether an earlier stage may have changed a label the filter reads.
fn touched(before: &[Stage], filter: &LabelFilter) -> bool {
    let mut names = Vec::new();
    filter_names(filter, &mut names);
    names
        .iter()
        .any(|name| before.iter().any(|stage| touches(stage, name)))
}

fn filter_names<'a>(filter: &'a LabelFilter, out: &mut Vec<&'a str>) {
    match filter {
        LabelFilter::And(a, b) | LabelFilter::Or(a, b) => {
            filter_names(a, out);
            filter_names(b, out);
        }
        LabelFilter::Matcher(m) => out.push(&m.name),
        LabelFilter::Number { name, .. }
        | LabelFilter::Duration { name, .. }
        | LabelFilter::Bytes { name, .. } => {
            out.push(name);
        }
    }
}

fn touches(stage: &Stage, name: &str) -> bool {
    match stage {
        Stage::LabelFormat(ops) => ops.iter().any(|op| match op {
            LabelFormatOp::Rename { dst, src } => dst == name || src == name,
            LabelFormatOp::Template { dst, .. } => dst == name,
        }),
        Stage::Drop(selectors) => selectors.iter().any(|s| match s {
            LabelSelector::Name(n) => n == name,
            LabelSelector::Matcher(m) => m.name == name,
        }),
        // Only a bare `keep name` leaves the label alone.
        Stage::Keep(selectors) => !selectors
            .iter()
            .any(|s| matches!(s, LabelSelector::Name(n) if n == name)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        engine::matcher,
        greptime::TimeUnit,
        logql::ast::{LogExpr, Matcher, Parser},
    };

    fn push(schema: &Schema, log: &LogExpr) -> Pushdown {
        pushdown(schema, &Prepared::new(log).unwrap())
    }

    fn schema() -> Schema {
        Schema {
            database: "public".into(),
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
        // Not a column: compared against "".
        assert_eq!(conds(&[m("pod", MatchOp::Eq, "")]), Vec::<String>::new());
        assert_eq!(conds(&[m("pod", MatchOp::Re, ".+")]), ["FALSE"]);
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
        // After a parser the label may come from the line; the parser may also set errors.
        assert_eq!(p.remaining, [3, 4, 5, 6]);
        // Without a metadata column such filters stay in Rust.
        assert_eq!(push(&schema(), &log).remaining.len(), 6);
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
