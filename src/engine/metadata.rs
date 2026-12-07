//! Label browser and Logs Drilldown metadata.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use super::{
    Engine, FieldSummary, QueryError,
    line::Labels,
    logs::{self, bad_regex},
    pipeline::{FieldParser, FieldType, detect_fields},
    sql::{self, Direction, GroupBy, Measure, Stats, TimeRange},
};
use crate::{
    greptime::{Rows, Schema},
    logql::ast::{LogExpr, Matcher},
};

/// Most label values or series a metadata call returns.
const MAX_VALUES: usize = 10_000;
/// Newest lines `detected_fields` inspects, like Grafana's default line limit.
const DETECT_SAMPLE: usize = 1000;

fn conditions(schema: &Schema, selector: Option<&[Matcher]>) -> Result<Vec<String>, QueryError> {
    sql::matchers(schema, selector.unwrap_or_default()).map_err(|e| bad_regex(&e))
}

async fn rows(engine: &Engine, sql: Option<String>) -> Result<Option<Rows>, QueryError> {
    Ok(match sql {
        Some(sql) => Some(engine.client.query(&sql).await?),
        None => None,
    })
}

pub(super) async fn labels(
    engine: &Engine,
    schema: &Schema,
    selector: Option<&[Matcher]>,
    range: TimeRange,
) -> Result<Vec<String>, QueryError> {
    let sql = sql::label_names(schema, &conditions(schema, selector)?, range);
    Ok(rows(engine, sql)
        .await?
        .map(|r| sql::decode_label_names(&r))
        .transpose()?
        .unwrap_or_default())
}

pub(super) async fn label_values(
    engine: &Engine,
    schema: &Schema,
    name: &str,
    selector: Option<&[Matcher]>,
    range: TimeRange,
) -> Result<Vec<String>, QueryError> {
    let sql = sql::label_values(
        schema,
        name,
        &conditions(schema, selector)?,
        range,
        MAX_VALUES,
    );
    Ok(rows(engine, sql)
        .await?
        .map(|r| sql::decode_label_values(&r))
        .transpose()?
        .unwrap_or_default())
}

/// Union over the selectors; no selectors select everything.
pub(super) async fn series(
    engine: &Engine,
    schema: &Schema,
    selectors: &[Vec<Matcher>],
    range: TimeRange,
) -> Result<Vec<Labels>, QueryError> {
    let mut out = BTreeSet::new();
    let all = [Vec::new()];
    for selector in if selectors.is_empty() {
        &all[..]
    } else {
        selectors
    } {
        let sql = sql::series(
            schema,
            &conditions(schema, Some(selector))?,
            range,
            MAX_VALUES,
        );
        if let Some(rows) = rows(engine, sql).await? {
            out.extend(sql::decode_series(&rows)?);
        }
    }
    Ok(out.into_iter().collect())
}

pub(super) async fn stats(
    engine: &Engine,
    schema: &Schema,
    selector: &[Matcher],
    range: TimeRange,
) -> Result<Stats, QueryError> {
    let sql = sql::stats(schema, &conditions(schema, Some(selector))?, range);
    Ok(sql::decode_stats(&engine.client.query(&sql).await?)?)
}

/// Bytes per combination of the selector's label names, like Loki's volume.
pub(super) async fn volume(
    engine: &Engine,
    schema: &Schema,
    selector: &[Matcher],
    range: TimeRange,
    limit: usize,
) -> Result<Vec<(Labels, u64)>, QueryError> {
    let names: Vec<String> = selector.iter().map(|m| m.name.clone()).collect();
    let conditions = conditions(schema, Some(selector))?;
    let sql = sql::volume(
        schema,
        &conditions,
        range,
        GroupBy::Labels(&names),
        Measure::Bytes,
        limit,
    );
    Ok(sql::decode_volume(&engine.client.query(&sql).await?)?)
}

pub(super) async fn detected_labels(
    engine: &Engine,
    schema: &Schema,
    selector: &[Matcher],
    range: TimeRange,
) -> Result<Vec<(String, u64)>, QueryError> {
    let sql = sql::detected_labels(schema, &conditions(schema, Some(selector))?, range);
    Ok(rows(engine, sql)
        .await?
        .map(|r| sql::decode_detected_labels(&r))
        .transpose()?
        .unwrap_or_default())
}

/// Fields of the newest lines `log` selects (after its pipeline), merged by label like
/// Loki: cardinality counts distinct values, the type is the last one seen. At most
/// `limit` fields, sorted by label.
pub(super) async fn detected_fields(
    engine: &Engine,
    schema: &Schema,
    log: &LogExpr,
    range: TimeRange,
    limit: usize,
) -> Result<Vec<FieldSummary>, QueryError> {
    let lines = logs::select(
        engine,
        schema,
        log,
        range,
        Direction::Backward,
        DETECT_SAMPLE,
        |_| true,
    )
    .await?;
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
    log: &LogExpr,
    range: TimeRange,
    limit: usize,
) -> Result<Vec<String>, QueryError> {
    let lines = logs::select(
        engine,
        schema,
        log,
        range,
        Direction::Backward,
        DETECT_SAMPLE,
        |_| true,
    )
    .await?;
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
