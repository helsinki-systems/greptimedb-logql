//! Builds GreptimeDB SQL from LogQL and decodes the results.
//!
//! Builders are pure `(&Schema, …) -> String` functions. The `decode_*` functions turn the
//! [`Rows`] back into values.
//! `conditions` are SQL boolean expressions from [`pushdown`] or [`matchers`].
//!
//! Performance choices:
//! - Label matchers are plain comparisons on the TAG columns (`"job" = 'x'`) so GreptimeDB can
//!   prune by primary key; `IS NULL OR` is only added when the matcher accepts `""`.
//! - The time range compares the raw time index with integer literals in its own unit, which
//!   GreptimeDB uses to prune files by time.
//! - `select_lines` sorts by the raw time index with a `LIMIT`, which GreptimeDB runs as a top-k
//!   instead of a full sort.
//! - The Loki push API stores empty label values as `''`. Loki treats them as absent, so
//!   grouping queries use `NULLIF(col, '')`, in projections only and never in `WHERE`.
//! - Line filters use `contains()`, which needs no `LIKE` escaping, and `~`. Regexes containing
//!   a backslash get a capture group to avoid a `DataFusion` `LIKE` rewrite bug (see `pushdown`).

mod pushdown;

use std::{collections::BTreeSet, fmt::Write as _, mem, time::Duration};

use serde_json::Value;

pub use pushdown::{Pushdown, any_matchers, matchers, pushdown};

use super::{
    QueryError, level,
    line::{Labels, LogLine},
};
use crate::greptime::{Error, Rows, Schema};

/// Quotes an identifier, so `a"b` becomes `"a""b"`.
#[must_use]
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quotes a string literal. GreptimeDB takes backslashes literally, without MySQL-style
/// escapes, so only `'` needs doubling and regexes like `\d` arrive intact.
#[must_use]
pub fn quote_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Latest accepted timestamp, early 2116. Half of i64 leaves room for ranges and offsets, so
/// time arithmetic can't overflow.
pub const MAX_TIME_NS: i64 = i64::MAX / 2;

/// `[start_ns, end_ns)` in unix nanoseconds, like Loki's `start`/`end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start_ns: i64,
    pub end_ns: i64,
}

impl TimeRange {
    /// Rejects times outside 1970..2116 and ranges that end before they start.
    pub fn check(self) -> Result<Self, QueryError> {
        if ![self.start_ns, self.end_ns]
            .iter()
            .all(|t| (0..=MAX_TIME_NS).contains(t))
        {
            return Err(QueryError::BadRequest(
                "timestamps must be between 1970 and 2116".into(),
            ));
        }
        if self.end_ns < self.start_ns {
            return Err(QueryError::BadRequest(
                "end must not be before start".into(),
            ));
        }
        Ok(self)
    }

    /// The last `window` of the range.
    #[must_use]
    pub fn last(self, window: Duration) -> Self {
        let window = i64::try_from(window.as_nanos()).unwrap_or(i64::MAX);
        Self {
            start_ns: self.start_ns.max(self.end_ns.saturating_sub(window)),
            ..self
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    /// Oldest first
    Forward,
    /// Newest first
    Backward,
}

/// What an aggregation sums up per group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measure {
    /// Number of lines
    Count,
    /// Bytes of the lines (UTF-8)
    Bytes,
}

/// Labels an aggregation groups by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupBy<'a> {
    /// Every stream label, i.e. one group per stream.
    Streams,
    /// Every label of a line: stream labels, `detected_level` and structured metadata, like the
    /// series of a Loki 3 metric query.
    Series,
    /// The listed labels, read from label columns, `detected_level`, else structured metadata.
    Labels(&'a [String]),
}

/// Alias of the structured metadata column in [`GroupBy::Series`] results.
const METADATA_ALIAS: &str = "__structured_metadata__";

/// Totals for `index/stats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub streams: u64,
    pub entries: u64,
    pub bytes: u64,
}

/// SQL for Loki's `detected_level`, mirroring [`level::detect`]. Each step is the `ELSE` of
/// the one before, so a step, regexes included, only runs where the earlier ones found nothing.
#[must_use]
pub fn detected_level(schema: &Schema) -> String {
    // `CASE lower(x) WHEN 'trc' THEN 'trace' … ELSE else_ END`
    let spellings = |x: &str, short: bool, else_: &str| {
        let mut sql = format!("CASE lower({x})");
        let short = if short { level::SHORT_LEVELS } else { &[] };
        for (from, to) in level::LEVELS.iter().chain(short) {
            let _ = write!(sql, " WHEN {} THEN {}", quote_str(from), quote_str(to));
        }
        let _ = write!(sql, " ELSE {else_} END");
        sql
    };
    let line = quote_ident(&schema.line_column);
    let captured = |re: &str| format!("regexp_match({line}, {})[1]", quote_str(re));
    let keyword = spellings(&captured(level::KEYWORD), false, &quote_str(level::UNKNOWN));
    let from_line = spellings(&captured(level::LINE_FIELD), false, &keyword);

    let mut labels: Vec<String> = Vec::new();
    let meta = |key: &str| metadata_value(schema, key).map(|v| format!("NULLIF({v}, '')"));
    labels.extend(meta(level::LABEL));
    labels.extend(
        level::FIELDS
            .iter()
            .filter(|f| schema.is_label(f))
            .map(|f| format!("NULLIF({}, '')", quote_ident(f))),
    );
    labels.extend(level::FIELDS.iter().filter_map(|f| meta(f)));
    if labels.is_empty() {
        return from_line;
    }
    // Unknown label values stay as they are; without a label the line decides.
    let label = format!("COALESCE({})", labels.join(", "));
    spellings(&label, true, &format!("COALESCE({label}, {from_line})"))
}

/// Log lines in `range`, ordered by time, as `ts_ns, line, [metadata,] label columns…`.
#[must_use]
pub fn select_lines(
    schema: &Schema,
    conditions: &[String],
    range: TimeRange,
    direction: Direction,
    limit: usize,
    offset: usize,
) -> String {
    let ts = quote_ident(&schema.time_column);
    // Aliased because the sort adds the raw time index to the projection, which would clash.
    let mut cols = vec![
        format!("{} AS \"__ts_ns\"", to_ns(schema, &ts)),
        quote_ident(&schema.line_column),
    ];
    cols.extend(schema.metadata_column.iter().map(|c| quote_ident(c)));
    cols.extend(schema.label_columns.iter().map(|c| quote_ident(c)));
    let order = match direction {
        Direction::Forward => "ASC",
        Direction::Backward => "DESC",
    };
    let mut sql = format!(
        "SELECT {} FROM {} WHERE {} ORDER BY {ts} {order} LIMIT {limit}",
        cols.join(", "),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range)
    );
    if offset > 0 {
        let _ = write!(sql, " OFFSET {offset}");
    }
    sql
}

/// Decodes [`select_lines`]. `stream` holds the non-empty label columns, `metadata` the
/// structured metadata plus `detected_level`.
pub fn decode_lines(schema: &Schema, rows: Rows) -> Result<Vec<LogLine>, Error> {
    let labels_at = 2 + usize::from(schema.metadata_column.is_some());
    let width = labels_at + schema.label_columns.len();
    rows.rows
        .into_iter()
        .map(|mut row| {
            if row.len() != width {
                return Err(Error::Decode(format!(
                    "expected {width} columns, got {}",
                    row.len()
                )));
            }
            let ts_ns = row[0]
                .as_i64()
                .ok_or_else(|| Error::Decode(format!("bad timestamp {}", row[0])))?;
            let line = take_string(&mut row[1]).unwrap_or_default();
            let stream: Labels = schema
                .label_columns
                .iter()
                .zip(&mut row[labels_at..])
                .filter_map(|(name, v)| {
                    take_string(v)
                        .filter(|v| !v.is_empty())
                        .map(|v| (name.clone(), v))
                })
                .collect();
            let mut metadata = if labels_at > 2 {
                decode_metadata(mem::take(&mut row[2]))?
            } else {
                Labels::new()
            };
            let level = level::detect(&stream, &metadata, &line).to_owned();
            metadata.insert(level::LABEL.to_owned(), level);
            Ok(LogLine {
                ts_ns,
                line,
                stream,
                metadata,
                parsed: Labels::new(),
            })
        })
        .collect()
}

/// Moves a string out of `value`; `None` if it isn't one.
fn take_string(value: &mut Value) -> Option<String> {
    match mem::take(value) {
        Value::String(s) => Some(s),
        _ => None,
    }
}

/// The structured metadata JSON object; non-string values keep their JSON text.
fn decode_metadata(value: Value) -> Result<Labels, Error> {
    let object = match value {
        Value::Null => return Ok(Labels::new()),
        Value::Object(o) => o,
        Value::String(s) => {
            return decode_metadata(
                serde_json::from_str(&s).map_err(|e| Error::Decode(e.to_string()))?,
            );
        }
        v => {
            return Err(Error::Decode(format!(
                "structured metadata is not an object: {v}"
            )));
        }
    };
    Ok(object
        .into_iter()
        .map(|(k, v)| match v {
            Value::String(s) => (k, s),
            v => (k, v.to_string()),
        })
        .collect())
}

/// Time buckets for [`bucket_counts`], `width` wide and starting at `origin_ns` plus multiples
/// of `width`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Buckets {
    pub width: Duration,
    pub origin_ns: i64,
}

/// Counts or bytes per group and bucket, as `labels…, bucket_start_ns, value`, at most `limit`
/// rows.
#[must_use]
pub fn bucket_counts(
    schema: &Schema,
    conditions: &[String],
    range: TimeRange,
    buckets: Buckets,
    group: GroupBy<'_>,
    measure: Measure,
    limit: usize,
) -> String {
    let bin = format!(
        "date_bin(INTERVAL '{} nanoseconds', {}, to_timestamp_nanos({}))",
        buckets.width.as_nanos().max(1),
        quote_ident(&schema.time_column),
        buckets.origin_ns
    );
    let groups = group_exprs(schema, group);
    let mut cols = projections(&groups);
    cols.push(to_ns(schema, &bin));
    cols.push(measure_sql(schema, measure));
    format!(
        "SELECT {} FROM {} WHERE {}{} LIMIT {limit}",
        cols.join(", "),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range),
        group_by(groups.iter().map(|(expr, _)| expr).chain([&bin]))
    )
}

/// Decodes [`bucket_counts`] into `(labels, bucket_start_ns, value)`.
pub fn decode_buckets(rows: &Rows) -> Result<Vec<(Labels, i64, f64)>, Error> {
    rows.rows
        .iter()
        .map(|row| {
            let (labels, rest) = split_labels(rows, row, 2)?;
            let ts = rest[0]
                .as_i64()
                .ok_or_else(|| Error::Decode(format!("bad bucket {}", rest[0])))?;
            Ok((labels, ts, number(&rest[1])?))
        })
        .collect()
}

/// Counts non-empty values per label column in range, as one row `count(…) AS "label", …`.
/// With `distinct` it counts distinct values, which is Drilldown's `detected_labels`
/// cardinality. `None` if there are no label columns.
#[must_use]
pub fn per_label(
    schema: &Schema,
    conditions: &[String],
    range: TimeRange,
    distinct: bool,
) -> Option<String> {
    if schema.label_columns.is_empty() {
        return None;
    }
    let distinct = if distinct { "DISTINCT " } else { "" };
    let cols: Vec<_> = schema
        .label_columns
        .iter()
        .map(|c| {
            let col = quote_ident(c);
            format!("count({distinct}NULLIF({col}, '')) AS {col}")
        })
        .collect();
    Some(format!(
        "SELECT {} FROM {} WHERE {}",
        cols.join(", "),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range)
    ))
}

/// Decodes [`per_label`] into `(label, count)`, sorted, labels without values left out.
pub fn decode_per_label(rows: &Rows) -> Result<Vec<(String, u64)>, Error> {
    let Some(row) = rows.rows.first() else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for (name, v) in rows.columns.iter().zip(row) {
        let n = count(v)?;
        if n > 0 {
            out.push((name.clone(), n));
        }
    }
    Ok(out)
}

/// Distinct non-empty values of a label column or `detected_level`, sorted.
/// `None` if the label doesn't exist, so there are no values.
#[must_use]
pub fn label_values(
    schema: &Schema,
    name: &str,
    conditions: &[String],
    range: TimeRange,
    limit: usize,
) -> Option<String> {
    let (expr, non_empty) = if schema.is_label(name) {
        let col = quote_ident(name);
        (col.clone(), Some(format!("{col} <> ''")))
    } else if name == level::LABEL {
        (detected_level(schema), None)
    } else {
        return None;
    };
    let mut conditions = conditions.to_vec();
    conditions.extend(non_empty);
    Some(format!(
        "SELECT DISTINCT {expr} AS \"value\" FROM {} WHERE {} ORDER BY \"value\" LIMIT {limit}",
        quote_ident(&schema.table),
        where_clause(schema, &conditions, range)
    ))
}

/// Decodes [`label_values`].
pub fn decode_label_values(rows: &Rows) -> Result<Vec<String>, Error> {
    rows.rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::String(s)) => Ok(s.clone()),
            v => Err(Error::Decode(format!("bad label value {v:?}"))),
        })
        .collect()
}

/// Distinct label sets, one per stream. `None` if there are no label columns.
#[must_use]
pub fn series(
    schema: &Schema,
    conditions: &[String],
    range: TimeRange,
    limit: usize,
) -> Option<String> {
    let groups = group_exprs(schema, GroupBy::Streams);
    if groups.is_empty() {
        return None;
    }
    Some(format!(
        "SELECT DISTINCT {} FROM {} WHERE {} LIMIT {limit}",
        projections(&groups).join(", "),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range)
    ))
}

/// Decodes [`series`].
pub fn decode_series(rows: &Rows) -> Result<Vec<Labels>, Error> {
    rows.rows
        .iter()
        .map(|row| Ok(split_labels(rows, row, 0)?.0))
        .collect()
}

/// Streams, entries and bytes in range.
#[must_use]
pub fn stats(schema: &Schema, conditions: &[String], range: TimeRange) -> String {
    let groups = group_exprs(schema, GroupBy::Streams);
    let group_by = group_by(groups.iter().map(|(expr, _)| expr));
    format!(
        "SELECT count(*), sum(\"entries\"), sum(\"bytes\") FROM (SELECT count(*) AS \"entries\", {} AS \"bytes\" \
         FROM {} WHERE {}{group_by} HAVING count(*) > 0)",
        measure_sql(schema, Measure::Bytes),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range),
    )
}

/// Decodes [`stats`].
pub fn decode_stats(rows: &Rows) -> Result<Stats, Error> {
    match rows.rows.first().map(Vec::as_slice) {
        Some([streams, entries, bytes]) => Ok(Stats {
            streams: count(streams)?,
            entries: count(entries)?,
            bytes: count(bytes)?,
        }),
        None => Ok(Stats::default()),
        Some(row) => Err(Error::Decode(format!("bad stats row {row:?}"))),
    }
}

/// Lines or bytes per group over the whole range, largest first, as `labels…, value`.
#[must_use]
pub fn volume(
    schema: &Schema,
    conditions: &[String],
    range: TimeRange,
    group: GroupBy<'_>,
    measure: Measure,
    limit: usize,
) -> String {
    let groups = group_exprs(schema, group);
    let mut cols = projections(&groups);
    cols.push(format!("{} AS \"__value\"", measure_sql(schema, measure)));
    let group_by = group_by(groups.iter().map(|(expr, _)| expr));
    format!(
        "SELECT {} FROM {} WHERE {}{group_by} HAVING count(*) > 0 ORDER BY \"__value\" DESC LIMIT {limit}",
        cols.join(", "),
        quote_ident(&schema.table),
        where_clause(schema, conditions, range),
    )
}

/// Decodes [`volume`] into `(labels, value)`.
pub fn decode_volume(rows: &Rows) -> Result<Vec<(Labels, u64)>, Error> {
    rows.rows
        .iter()
        .map(|row| {
            let (labels, rest) = split_labels(rows, row, 1)?;
            Ok((labels, count(&rest[0])?))
        })
        .collect()
}

/// Time range plus `conditions`, AND-ed.
fn where_clause(schema: &Schema, conditions: &[String], range: TimeRange) -> String {
    let ts = quote_ident(&schema.time_column);
    let unit = schema.time_unit.nanos();
    // `ts * unit >= start` holds exactly when `ts >= ceil(start / unit)`. Likewise for the
    // exclusive end.
    let ceil = |ns: i64| ns.div_euclid(unit) + i64::from(ns.rem_euclid(unit) != 0);
    let mut parts = vec![format!(
        "{ts} >= {} AND {ts} < {}",
        ceil(range.start_ns),
        ceil(range.end_ns)
    )];
    parts.extend(conditions.iter().map(|c| format!("({c})")));
    parts.join(" AND ")
}

/// A timestamp expression as unix nanoseconds.
fn to_ns(schema: &Schema, expr: &str) -> String {
    match schema.time_unit.nanos() {
        1 => format!("CAST({expr} AS BIGINT)"),
        n => format!("CAST({expr} AS BIGINT) * {n}"),
    }
}

fn measure_sql(schema: &Schema, measure: Measure) -> String {
    match measure {
        Measure::Count => "count(*)".to_owned(),
        Measure::Bytes => format!("sum(octet_length({}))", quote_ident(&schema.line_column)),
    }
}

/// `(expr, label name)` for each group label. Empty values become NULL, which means absent.
fn group_exprs(schema: &Schema, group: GroupBy<'_>) -> Vec<(String, String)> {
    let columns = schema.label_columns.iter().map(String::as_str);
    let names: BTreeSet<&str> = match group {
        GroupBy::Streams => columns.collect(),
        GroupBy::Series => columns.chain([level::LABEL]).collect(),
        GroupBy::Labels(names) => names.iter().map(String::as_str).collect(),
    };
    let mut exprs: Vec<_> = names
        .into_iter()
        .filter_map(|name| {
            let expr = if schema.is_label(name) {
                format!("NULLIF({}, '')", quote_ident(name))
            } else if name == level::LABEL {
                detected_level(schema)
            } else {
                format!("NULLIF({}, '')", metadata_value(schema, name)?)
            };
            Some((expr, name.to_owned()))
        })
        .collect();
    if let (GroupBy::Series, Some(meta)) = (group, &schema.metadata_column) {
        exprs.push((quote_ident(meta), METADATA_ALIAS.to_owned()));
    }
    exprs
}

/// `expr AS "label"` for each group.
fn projections(groups: &[(String, String)]) -> Vec<String> {
    groups
        .iter()
        .map(|(expr, name)| format!("{expr} AS {}", quote_ident(name)))
        .collect()
}

/// ` GROUP BY …`, empty without expressions.
fn group_by<'a>(exprs: impl Iterator<Item = &'a String>) -> String {
    let exprs: Vec<&str> = exprs.map(String::as_str).collect();
    if exprs.is_empty() {
        String::new()
    } else {
        format!(" GROUP BY {}", exprs.join(", "))
    }
}

/// A structured metadata value as SQL string, NULL when missing. `None` if there is no
/// metadata column.
fn metadata_value(schema: &Schema, key: &str) -> Option<String> {
    let meta = schema.metadata_column.as_ref()?;
    Some(format!(
        "json_get_string({}, {})",
        quote_ident(meta),
        quote_str(key)
    ))
}

/// Labels from all but the last `fixed` columns, named after the column and absent when NULL
/// or empty, and the remaining values. Structured metadata adds its entries but never
/// overrides a label.
fn split_labels<'a>(
    rows: &Rows,
    row: &'a [Value],
    fixed: usize,
) -> Result<(Labels, &'a [Value]), Error> {
    let n = rows
        .columns
        .len()
        .checked_sub(fixed)
        .filter(|n| row.len() == n + fixed)
        .ok_or_else(|| Error::Decode(format!("unexpected row {row:?}")))?;
    let mut labels = Labels::new();
    let mut metadata = Labels::new();
    for (name, v) in rows.columns.iter().zip(&row[..n]) {
        if name == METADATA_ALIAS {
            metadata = decode_metadata(v.clone())?;
        } else if let Some(v) = v.as_str().filter(|v| !v.is_empty()) {
            labels.insert(name.clone(), v.to_owned());
        }
    }
    for (k, v) in metadata {
        if !v.is_empty() {
            labels.entry(k).or_insert(v);
        }
    }
    Ok((labels, &row[n..]))
}

/// A non-negative integer; NULL (e.g. `sum` over nothing) is 0.
fn count(v: &Value) -> Result<u64, Error> {
    match v {
        Value::Null => Ok(0),
        v => v
            .as_u64()
            .ok_or_else(|| Error::Decode(format!("expected a count, got {v}"))),
    }
}

fn number(v: &Value) -> Result<f64, Error> {
    match v {
        Value::Null => Ok(0.0),
        v => v
            .as_f64()
            .ok_or_else(|| Error::Decode(format!("expected a number, got {v}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_window() {
        let range = TimeRange {
            start_ns: 100,
            end_ns: 1000,
        };
        assert_eq!(range.last(Duration::from_nanos(300)).start_ns, 700);
        assert_eq!(range.last(Duration::from_nanos(5000)), range);
        assert_eq!(range.last(Duration::MAX), range);
    }

    #[test]
    fn quoting() {
        assert_eq!(quote_ident(r#"a"b"#), r#""a""b""#);
        assert_eq!(quote_str(r"it's \d"), r"'it''s \d'");
    }

    #[test]
    fn time_range_in_column_unit() {
        let mut schema = Schema {
            table: "t".into(),
            time_column: "ts".into(),
            time_unit: crate::greptime::TimeUnit::Millisecond,
            line_column: "line".into(),
            label_columns: vec![],
            metadata_column: None,
        };
        let range = TimeRange {
            start_ns: 1_500_000,
            end_ns: 3_000_000,
        };
        assert_eq!(
            where_clause(&schema, &[], range),
            r#""ts" >= 2 AND "ts" < 3"#
        );
        schema.time_unit = crate::greptime::TimeUnit::Nanosecond;
        assert_eq!(
            where_clause(&schema, &["x".into()], range),
            r#""ts" >= 1500000 AND "ts" < 3000000 AND (x)"#
        );
    }
}
