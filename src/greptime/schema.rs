use std::{sync::Arc, time::Instant};

use serde_json::Value;
use tokio::sync::Mutex;

use crate::{config::GreptimeConfig, engine::sql::quote_str};

use super::{Client, Error};

/// GreptimeDB's Loki push API stores structured metadata as a JSON object in this column.
const METADATA_COLUMN: &str = "structured_metadata";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl TimeUnit {
    /// Nanoseconds per unit.
    #[must_use]
    pub fn nanos(self) -> i64 {
        match self {
            Self::Second => 1_000_000_000,
            Self::Millisecond => 1_000_000,
            Self::Microsecond => 1_000,
            Self::Nanosecond => 1,
        }
    }

    /// From `information_schema.columns.greptime_data_type`, e.g. `TimestampNanosecond`.
    fn from_greptime(data_type: &str) -> Option<Self> {
        Some(match data_type {
            "TimestampSecond" => Self::Second,
            "TimestampMillisecond" => Self::Millisecond,
            "TimestampMicrosecond" => Self::Microsecond,
            "TimestampNanosecond" => Self::Nanosecond,
            _ => return None,
        })
    }
}

/// Columns of the log table, discovered from `information_schema`.
///
/// GreptimeDB's Loki push API creates: the time index `greptime_timestamp` (ns), `line`,
/// `structured_metadata` (JSON) and one string TAG column per stream label.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    pub database: String,
    pub table: String,
    pub time_column: String,
    pub time_unit: TimeUnit,
    pub line_column: String,
    /// String TAG columns, i.e. Loki stream labels, sorted.
    pub label_columns: Vec<String>,
    /// JSON column with Loki's structured metadata, if the table has one.
    pub metadata_column: Option<String>,
}

impl Schema {
    #[must_use]
    pub fn is_label(&self, name: &str) -> bool {
        self.label_columns.iter().any(|c| c == name)
    }

    /// Reads the table's columns from `information_schema.columns`.
    pub async fn load(client: &Client, cfg: &GreptimeConfig) -> Result<Self, Error> {
        let sql = format!(
            "SELECT column_name, semantic_type, greptime_data_type FROM information_schema.columns \
             WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
            quote_str(&cfg.database),
            quote_str(&cfg.table)
        );
        let rows = client.query(&sql).await?;
        if rows.rows.is_empty() {
            return Err(Error::NoTable {
                database: cfg.database.clone(),
                table: cfg.table.clone(),
            });
        }

        let mut time = None;
        let mut has_line = false;
        let mut label_columns = Vec::new();
        let mut metadata_column = None;
        for row in &rows.rows {
            let [
                Value::String(name),
                Value::String(semantic),
                Value::String(data_type),
            ] = row.as_slice()
            else {
                return Err(Error::Decode(format!(
                    "unexpected information_schema row: {row:?}"
                )));
            };
            match (semantic.as_str(), data_type.as_str()) {
                ("TIMESTAMP", _) => {
                    time = TimeUnit::from_greptime(data_type).map(|unit| (name.clone(), unit));
                }
                ("TAG", "String") => label_columns.push(name.clone()),
                _ if *name == cfg.line_column => has_line = true,
                ("FIELD", "Json") if name == METADATA_COLUMN => {
                    metadata_column = Some(name.clone());
                }
                _ => {}
            }
        }
        let (time_column, time_unit) = time
            .ok_or_else(|| Error::Decode(format!("{} has no timestamp time index", cfg.table)))?;
        if !has_line {
            return Err(Error::Decode(format!(
                "{} has no line column {:?}",
                cfg.table, cfg.line_column
            )));
        }
        label_columns.sort();
        Ok(Self {
            database: cfg.database.clone(),
            table: cfg.table.clone(),
            time_column,
            time_unit,
            line_column: cfg.line_column.clone(),
            label_columns,
            metadata_column,
        })
    }
}

/// Caches the schema; labels appear as GreptimeDB adds columns, so it refreshes after
/// `schema_refresh`. Cheap to clone.
#[derive(Debug, Clone)]
pub struct SchemaCache {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    client: Client,
    cfg: GreptimeConfig,
    /// Last good schema and when it was (re)validated
    cached: Mutex<Option<(Instant, Arc<Schema>)>>,
}

impl SchemaCache {
    #[must_use]
    pub fn new(client: Client, cfg: GreptimeConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                client,
                cfg,
                cached: Mutex::new(None),
            }),
        }
    }

    /// The cached schema, reloaded when stale. If reloading fails, the last good schema is
    /// served for another refresh period.
    pub async fn get(&self) -> Result<Arc<Schema>, Error> {
        // Held across the reload so concurrent callers share one query.
        let mut cached = self.inner.cached.lock().await;
        if let Some((at, schema)) = &*cached
            && at.elapsed() < self.inner.cfg.schema_refresh
        {
            return Ok(Arc::clone(schema));
        }
        match Schema::load(&self.inner.client, &self.inner.cfg).await {
            Ok(schema) => {
                let schema = Arc::new(schema);
                *cached = Some((Instant::now(), Arc::clone(&schema)));
                Ok(schema)
            }
            Err(e) => match cached.as_mut() {
                Some((at, schema)) => {
                    tracing::warn!(error = %e, "schema refresh failed, keeping the last one");
                    *at = Instant::now();
                    Ok(Arc::clone(schema))
                }
                None => Err(e),
            },
        }
    }
}
