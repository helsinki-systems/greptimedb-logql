//! Moves the parts of a LogQL log expression that SQL can evaluate into `WHERE` conditions.

use regex::Regex;

use crate::{
    engine::level,
    greptime::Schema,
    logql::ast::{
        LabelFilter, LabelFormatOp, LabelSelector, LineFilterOp, LogExpr, MatchOp, Matcher, Stage,
    },
};

use super::{detected_level, metadata_value, quote_ident, quote_str};

/// A log expression split into SQL conditions and the stages left for the Rust pipeline.
#[derive(Debug, Clone, PartialEq)]
pub struct Pushdown {
    /// SQL boolean expressions, all of which must hold. Empty means "all lines".
    pub conditions: Vec<String>,
    /// Stages SQL can't evaluate, in their original order.
    pub remaining: Vec<Stage>,
}

/// Splits `log` into SQL conditions and remaining stages.
///
/// - Stream matchers become conditions; matchers on labels that aren't columns compare
///   against `""` (Loki: missing label == empty) and fold to TRUE (dropped) or `FALSE`.
/// - Line filters (`|=`, `!=`, `|~`, `!~`) are pushed unless `line_format`/`decolorize`
///   changed the line before them. Pattern filters (`|>`, `!>`) stay.
/// - Label filters made only of string matchers (with `and`/`or`) over label columns or
///   `detected_level` are pushed unless an earlier `label_format`/`drop`/`keep` touches one
///   of their labels. Parsers don't block: in Loki, extracted labels that clash with stream
///   labels get an `_extracted` suffix.
/// - With a structured metadata column, string matchers on other labels compare the metadata
///   value, as long as no parser ran before (it could have set the label instead).
/// - `drop __error__, __error_details__` is dropped while no earlier stage could set an error.
///
/// Pushing filters ahead of other stages is safe: filters commute with stages that don't
/// change what they look at.
pub fn pushdown(schema: &Schema, log: &LogExpr) -> Result<Pushdown, regex::Error> {
    let mut conditions = matchers(schema, &log.selector)?;
    let mut remaining: Vec<Stage> = Vec::new();
    let mut line_changed = false;
    for (i, stage) in log.pipeline.iter().enumerate() {
        let before = &log.pipeline[..i];
        let cond = match stage {
            Stage::LineFilter { op, values } if !line_changed => line_filter(schema, *op, values)?,
            Stage::LabelFilter(filter) if !touched(before, filter) => {
                let parsed = before.iter().any(|s| matches!(s, Stage::Parser(_)));
                label_filter(schema, filter, parsed)?
            }
            Stage::Drop(selectors)
                if selectors.iter().all(is_error_label)
                    && remaining
                        .iter()
                        .all(|s| matches!(s, Stage::LineFilter { .. })) =>
            {
                Some(Cond::True)
            }
            _ => None,
        };
        line_changed |= matches!(stage, Stage::LineFormat(_) | Stage::Decolorize);
        match cond {
            Some(Cond::True) => {}
            Some(Cond::False) => conditions.push("FALSE".to_owned()),
            Some(Cond::Sql(sql)) => conditions.push(sql),
            None => remaining.push(stage.clone()),
        }
    }
    Ok(Pushdown {
        conditions,
        remaining,
    })
}

/// Conditions for a stream selector, e.g. the `query`/`match[]` of metadata endpoints.
pub fn matchers(schema: &Schema, selector: &[Matcher]) -> Result<Vec<String>, regex::Error> {
    let mut conditions = Vec::new();
    for m in selector {
        let cond = if schema.is_label(&m.name) {
            column_matcher(&quote_ident(&m.name), true, m)?
        } else if matches(m, "")? {
            Cond::True
        } else {
            Cond::False
        };
        match cond {
            Cond::True => {}
            Cond::False => conditions.push("FALSE".to_owned()),
            Cond::Sql(sql) => conditions.push(sql),
        }
    }
    Ok(conditions)
}

/// A condition, folded where it is known at plan time.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Cond {
    True,
    False,
    Sql(String),
}

impl Cond {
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

/// Loki anchors label regexes; `(?s)` like Prometheus.
fn anchored(re: &str) -> String {
    format!("^(?s:{re})$")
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

fn matches(m: &Matcher, value: &str) -> Result<bool, regex::Error> {
    Ok(match m.op {
        MatchOp::Eq => m.value == value,
        MatchOp::Neq => m.value != value,
        MatchOp::Re => Regex::new(&anchored(&m.value))?.is_match(value),
        MatchOp::Nre => !Regex::new(&anchored(&m.value))?.is_match(value),
    })
}

/// `expr op value`. A NULL `expr` acts like `""`; `IS NULL` is only added when the matcher
/// accepts `""`, so plain comparisons stay index-friendly.
fn column_matcher(expr: &str, nullable: bool, m: &Matcher) -> Result<Cond, regex::Error> {
    let accepts_empty = matches(m, "")?;
    let cond = match (m.op, m.value.as_str()) {
        (MatchOp::Re, ".*") => return Ok(Cond::True),
        (MatchOp::Nre, ".*") => return Ok(Cond::False),
        (MatchOp::Eq, v) => format!("{expr} = {}", quote_str(v)),
        (MatchOp::Neq, v) => format!("{expr} <> {}", quote_str(v)),
        (MatchOp::Re, ".+") => format!("{expr} <> ''"),
        (MatchOp::Re, v) => format!("{expr} ~ {}", regex_str(&anchored(v))),
        (MatchOp::Nre, v) => format!("{expr} !~ {}", regex_str(&anchored(v))),
    };
    Ok(Cond::Sql(if nullable && accepts_empty {
        format!("{expr} IS NULL OR {cond}")
    } else {
        cond
    }))
}

fn line_filter(
    schema: &Schema,
    op: LineFilterOp,
    values: &[String],
) -> Result<Option<Cond>, regex::Error> {
    let line = quote_ident(&schema.line_column);
    if matches!(op, LineFilterOp::Match | LineFilterOp::NotMatch) {
        for re in values {
            Regex::new(re)?;
        }
    }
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
        LineFilterOp::Pattern | LineFilterOp::NotPattern => return Ok(None),
    };
    Ok(Some(if values.is_empty() {
        Cond::True
    } else {
        Cond::Sql(sql)
    }))
}

/// `None` if the filter needs something SQL doesn't have (numbers, parsed labels, errors).
/// `parsed`: a parser ran before the filter.
fn label_filter(
    schema: &Schema,
    filter: &LabelFilter,
    parsed: bool,
) -> Result<Option<Cond>, regex::Error> {
    let both = |a, b| -> Result<_, regex::Error> {
        Ok(label_filter(schema, a, parsed)?.zip(label_filter(schema, b, parsed)?))
    };
    Ok(match filter {
        LabelFilter::And(a, b) => both(a, b)?.map(|(a, b)| a.and(b)),
        LabelFilter::Or(a, b) => both(a, b)?.map(|(a, b)| a.or(b)),
        LabelFilter::Matcher(m) if schema.is_label(&m.name) => {
            Some(column_matcher(&quote_ident(&m.name), true, m)?)
        }
        LabelFilter::Matcher(m) if m.name == level::LABEL => Some(column_matcher(
            &format!("({})", detected_level(schema)),
            false,
            m,
        )?),
        LabelFilter::Matcher(m) if !parsed && !m.name.starts_with("__") => {
            match metadata_value(schema, &m.name) {
                Some(value) => Some(column_matcher(&value, true, m)?),
                None => None,
            }
        }
        _ => None,
    })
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
    use crate::{greptime::TimeUnit, logql::ast::Parser};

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
        let conds = |sel: &[Matcher]| matchers(&s, sel).unwrap();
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
        assert!(matchers(&s, &[m("job", MatchOp::Re, "(")]).is_err());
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
        let p = pushdown(&s, &log).unwrap();
        assert_eq!(
            p.conditions[..3],
            [
                r#""job" = 'a'"#.to_owned(),
                r#"contains("line", 'x') OR contains("line", 'y')"#.to_owned(),
                r#""level" = 'info'"#.to_owned(),
            ]
        );
        assert!(p.conditions[3].ends_with(" <> ''"));
        assert_eq!(p.conditions[4], r#""line" !~ '(\d)'"#);
        assert_eq!(
            p.remaining,
            [
                log.pipeline[1].clone(),
                log.pipeline[2].clone(),
                log.pipeline[5].clone(),
                log.pipeline[7].clone(),
                log.pipeline[8].clone(),
            ]
        );
    }

    #[test]
    fn label_changes_block_pushdown() {
        let s = schema();
        let blocked = |before: Stage| {
            let log = LogExpr {
                selector: vec![],
                pipeline: vec![before, filter("job", MatchOp::Eq, "a")],
            };
            pushdown(&s, &log).unwrap().conditions.is_empty()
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
        assert!(!blocked(Stage::Parser(Parser::Unpack)));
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
        let p = pushdown(&s, &log).unwrap();
        assert_eq!(
            p.conditions,
            [
                r#"json_get_string("meta", 'pod') <> ''"#,
                r#"json_get_string("meta", 'trace') = 't1'"#
            ]
        );
        // After a parser the label may come from the line; the parser may also set errors.
        assert_eq!(p.remaining, log.pipeline[3..].to_vec());
        // Without a metadata column such filters stay in Rust.
        assert_eq!(pushdown(&schema(), &log).unwrap().remaining.len(), 6);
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
        let p = pushdown(&s, &log).unwrap();
        assert_eq!(p.conditions, Vec::<String>::new());
        assert_eq!(p.remaining.len(), 1);
    }
}
