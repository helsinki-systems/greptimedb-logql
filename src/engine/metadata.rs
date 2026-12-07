//! Label browser and Logs Drilldown metadata.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::{
    Engine, FieldSummary, QueryError,
    line::{Labels, LogLine},
    logs::{self, Prepared},
    matcher::LabelMatcher,
    pipeline::{FieldParser, FieldType, detect_fields},
    sql::{self, Direction, GroupBy, Measure, Stats, TimeRange},
};
use crate::greptime::{self, Rows, Schema};

/// Most label values or series a metadata call returns.
const MAX_VALUES: usize = 10_000;
/// Newest lines `detected_fields` inspects, like Grafana's default line limit.
const DETECT_SAMPLE: usize = 1000;

/// Runs `sql` and decodes the result; no SQL means there's nothing to find.
async fn fetch<T: Default>(
    engine: &Engine,
    sql: Option<String>,
    decode: impl FnOnce(&Rows) -> Result<T, greptime::Error>,
) -> Result<T, QueryError> {
    match sql {
        Some(sql) => Ok(decode(&engine.client.query(&sql).await?)?),
        None => Ok(T::default()),
    }
}

/// The newest lines `query` selects, which Drilldown's field endpoints inspect.
async fn sample(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared<'_>,
    range: TimeRange,
) -> Result<Vec<LogLine>, QueryError> {
    logs::select(
        engine,
        schema,
        query,
        range,
        Direction::Backward,
        DETECT_SAMPLE,
        |_| true,
    )
    .await
}

pub(super) async fn labels(
    engine: &Engine,
    schema: &Schema,
    selector: &[LabelMatcher],
    range: TimeRange,
) -> Result<Vec<String>, QueryError> {
    let sql = sql::per_label(schema, &sql::matchers(schema, selector), range, false);
    let labels = fetch(engine, sql, sql::decode_per_label).await?;
    Ok(labels.into_iter().map(|(name, _)| name).collect())
}

pub(super) async fn label_values(
    engine: &Engine,
    schema: &Schema,
    name: &str,
    selector: &[LabelMatcher],
    range: TimeRange,
) -> Result<Vec<String>, QueryError> {
    let sql = sql::label_values(
        schema,
        name,
        &sql::matchers(schema, selector),
        range,
        MAX_VALUES,
    );
    fetch(engine, sql, sql::decode_label_values).await
}

/// Union over the selectors; no selectors select everything.
pub(super) async fn series(
    engine: &Engine,
    schema: &Schema,
    selectors: &[Vec<LabelMatcher>],
    range: TimeRange,
) -> Result<Vec<Labels>, QueryError> {
    let mut out = BTreeSet::new();
    let all = [Vec::new()];
    for selector in if selectors.is_empty() {
        &all[..]
    } else {
        selectors
    } {
        let sql = sql::series(schema, &sql::matchers(schema, selector), range, MAX_VALUES);
        out.extend(fetch(engine, sql, sql::decode_series).await?);
    }
    Ok(out.into_iter().collect())
}

pub(super) async fn stats(
    engine: &Engine,
    schema: &Schema,
    selector: &[LabelMatcher],
    range: TimeRange,
) -> Result<Stats, QueryError> {
    let sql = sql::stats(schema, &sql::matchers(schema, selector), range);
    fetch(engine, Some(sql), sql::decode_stats).await
}

/// Bytes per combination of the selector's label names, like Loki's volume.
pub(super) async fn volume(
    engine: &Engine,
    schema: &Schema,
    selector: &[LabelMatcher],
    range: TimeRange,
    limit: usize,
) -> Result<Vec<(Labels, u64)>, QueryError> {
    let names: Vec<String> = selector.iter().map(|m| m.name.clone()).collect();
    let conditions = sql::matchers(schema, selector);
    let sql = sql::volume(
        schema,
        &conditions,
        range,
        GroupBy::Labels(&names),
        Measure::Bytes,
        limit,
    );
    fetch(engine, Some(sql), sql::decode_volume).await
}

pub(super) async fn detected_labels(
    engine: &Engine,
    schema: &Schema,
    selector: &[LabelMatcher],
    range: TimeRange,
) -> Result<Vec<(String, u64)>, QueryError> {
    let sql = sql::per_label(schema, &sql::matchers(schema, selector), range, true);
    fetch(engine, sql, sql::decode_per_label).await
}

/// Fields of the newest lines `log` selects (after its pipeline), merged by label like
/// Loki: cardinality counts distinct values, the type is the last one seen. At most
/// `limit` fields, sorted by label.
pub(super) async fn detected_fields(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared<'_>,
    range: TimeRange,
    limit: usize,
) -> Result<Vec<FieldSummary>, QueryError> {
    let lines = sample(engine, schema, query, range).await?;
    let mut fields: BTreeMap<String, Field> = BTreeMap::new();
    for line in &lines {
        for f in detect_fields(line) {
            if !fields.contains_key(&f.label) && fields.len() >= limit {
                continue;
            }
            let field = fields.entry(f.label).or_insert_with(|| Field {
                values: HashSet::new(),
                kind: f.field_type,
                parsers: Vec::new(),
                json_path: Vec::new(),
            });
            field.kind = f.field_type;
            if let Some(parser) = f.parser.filter(|p| !field.parsers.contains(p)) {
                field.parsers.push(parser);
            }
            if f.parser == Some(FieldParser::Json) {
                field.json_path = f.json_path;
            }
            field.values.insert(f.value);
        }
    }
    Ok(fields
        .into_iter()
        .map(|(label, f)| FieldSummary {
            label,
            field_type: f.kind.as_str(),
            cardinality: u64::try_from(f.values.len()).unwrap_or(u64::MAX),
            parsers: f.parsers.into_iter().map(FieldParser::as_str).collect(),
            json_path: f.json_path,
        })
        .collect())
}

/// Distinct values of field `name` in the same sample as [`detected_fields`], sorted.
pub(super) async fn detected_field_values(
    engine: &Engine,
    schema: &Schema,
    name: &str,
    query: &Prepared<'_>,
    range: TimeRange,
    limit: usize,
) -> Result<Vec<String>, QueryError> {
    let lines = sample(engine, schema, query, range).await?;
    let mut values = BTreeSet::new();
    for line in &lines {
        values.extend(
            detect_fields(line)
                .into_iter()
                .filter(|f| f.label == name)
                .map(|f| f.value),
        );
    }
    Ok(values.into_iter().take(limit).collect())
}

#[derive(Debug)]
struct Field {
    values: HashSet<String>,
    /// Type of the last value seen
    kind: FieldType,
    parsers: Vec<FieldParser>,
    json_path: Vec<String>,
}
