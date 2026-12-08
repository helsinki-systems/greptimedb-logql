//! Evaluates LogQL queries against GreptimeDB.
//!
//! SQL evaluates what it can (`sql::pushdown`) and the Rust pipeline runs the rest. Log queries
//! live in `logs`, range aggregations in `range`, everything above them in `eval`, metadata
//! endpoints in `metadata` and log patterns in `patterns`. A missing table, which means nothing
//! was pushed yet, gives empty results instead of errors.

mod eval;
pub mod level;
pub mod line;
mod logs;
pub mod matcher;
mod metadata;
mod patterns;
pub mod pipeline;
mod range;
pub mod result;
pub mod sql;

use std::{sync::Arc, time::Duration};

use futures_util::future::try_join_all;

use crate::{
    config::{GreptimeConfig, Limits},
    greptime::{self, Client, Schema, SchemaCache},
    logql::ast::{Expr, LogExpr, Matcher, SampleExpr},
};

pub use logs::Prepared;
pub use result::{FieldSummary, Pattern, QueryError, QueryParams, QueryResult, Sample, Series};
pub use sql::{Direction, Stats, TimeRange};

use line::{Labels, LogLine};

#[derive(Debug, Clone)]
pub struct Engine {
    pub client: Client,
    pub schema: SchemaCache,
    pub limits: Limits,
}

impl Engine {
    pub fn new(cfg: &GreptimeConfig, limits: Limits) -> Result<Self, greptime::Error> {
        let client = Client::new(cfg)?;
        Ok(Self {
            schema: SchemaCache::new(client.clone(), cfg.clone()),
            client,
            limits,
        })
    }

    /// Checks `range`, then runs `f` on the table's schema. Returns `T::default()` while the
    /// table doesn't exist.
    async fn on_table<T: Default>(
        &self,
        range: TimeRange,
        f: impl AsyncFnOnce(&Schema) -> Result<T, QueryError>,
    ) -> Result<T, QueryError> {
        range.check()?;
        match self.schema.get().await {
            Ok(schema) => f(&schema).await,
            Err(greptime::Error::NoTable { .. }) => Ok(T::default()),
            Err(e) => Err(e.into()),
        }
    }

    /// [`Self::on_table`] for label lookups. `f` gets only the last `metadata_window` of
    /// `range`, because GreptimeDB reads every row in it.
    async fn on_labels<T: Default>(
        &self,
        range: TimeRange,
        f: impl AsyncFnOnce(&Schema, TimeRange) -> Result<T, QueryError>,
    ) -> Result<T, QueryError> {
        let narrow = range.last(self.limits.metadata_window);
        self.on_table(range, async |schema| f(schema, narrow).await)
            .await
    }

    /// Serves `query` and `query_range`. Log queries return `Streams`. Metric queries return
    /// `Matrix` for a range and `Vector` or `Scalar` for an instant.
    pub async fn query(
        &self,
        expr: &Expr,
        params: &QueryParams,
    ) -> Result<QueryResult, QueryError> {
        let range = TimeRange {
            start_ns: params.start_ns,
            end_ns: params.end_ns,
        };
        match expr {
            Expr::Log(log) => {
                let query = Prepared::new(log)?;
                let lines = self
                    .on_table(range, async |schema| {
                        logs::query(self, schema, &query, params).await
                    })
                    .await?;
                Ok(QueryResult::Streams(lines))
            }
            Expr::Sample(sample) => self.metric(sample, params, range).await,
        }
    }

    async fn metric(
        &self,
        expr: &SampleExpr,
        params: &QueryParams,
        range: TimeRange,
    ) -> Result<QueryResult, QueryError> {
        let steps = eval::Steps::new(params, self.limits.max_points)?;
        let regexes = eval::label_regexes(expr)?;
        let ranges = eval::range_aggs(expr)
            .into_iter()
            .map(|(r, grouping)| range::RangeQuery::new(r, grouping).map(Arc::new))
            .collect::<Result<Vec<_>, _>>()?;
        // `vector(1)+vector(1)` (Grafana's health check) needs no table.
        let fetched = if ranges.is_empty() {
            Vec::new()
        } else {
            self.on_table(range, async |schema| {
                let fetches = ranges.iter().map(|q| range::fetch(self, schema, q, &steps));
                Ok(Some(try_join_all(fetches).await?))
            })
            .await?
            .unwrap_or_else(|| ranges.iter().map(|q| q.no_table(&steps)).collect())
        };
        let value = eval::eval(
            expr,
            &steps,
            &mut fetched.into_iter(),
            &mut regexes.into_iter(),
        )?;
        eval::into_result(
            value,
            &steps,
            params.instant,
            eval::sorts(expr),
            self.limits.max_series,
        )
    }

    /// Up to `limit` lines of the log query `query` in `range`, after its pipeline, that `keep`
    /// accepts. Live tailing uses it to skip lines it sent already.
    pub async fn lines(
        &self,
        query: &Prepared,
        range: TimeRange,
        direction: Direction,
        limit: usize,
        keep: impl FnMut(&LogLine) -> bool,
    ) -> Result<Vec<LogLine>, QueryError> {
        self.on_table(range, async |schema| {
            logs::select(self, schema, query, range, direction, limit, keep).await
        })
        .await
    }

    /// `/labels` lists the indexed labels with data in range, sorted. `selector` narrows the list.
    pub async fn labels(
        &self,
        selector: Option<&[Matcher]>,
        range: TimeRange,
    ) -> Result<Vec<String>, QueryError> {
        let selector = matcher::compile(selector.unwrap_or_default())?;
        self.on_labels(range, async |schema, range| {
            metadata::labels(self, schema, &selector, range).await
        })
        .await
    }

    /// `/label/<name>/values`, sorted. Works for `detected_level` too.
    pub async fn label_values(
        &self,
        name: &str,
        selector: Option<&[Matcher]>,
        range: TimeRange,
    ) -> Result<Vec<String>, QueryError> {
        let selector = matcher::compile(selector.unwrap_or_default())?;
        self.on_labels(range, async |schema, range| {
            metadata::label_values(self, schema, name, &selector, range).await
        })
        .await
    }

    /// `/series` lists the distinct label sets matching any of the selectors.
    pub async fn series(
        &self,
        selectors: &[Vec<Matcher>],
        range: TimeRange,
    ) -> Result<Vec<Labels>, QueryError> {
        let selectors = selectors
            .iter()
            .map(|s| matcher::compile(s))
            .collect::<Result<Vec<_>, _>>()?;
        self.on_labels(range, async |schema, range| {
            metadata::series(self, schema, &selectors, range).await
        })
        .await
    }

    /// `/index/stats`
    pub async fn stats(&self, selector: &[Matcher], range: TimeRange) -> Result<Stats, QueryError> {
        let selector = matcher::compile(selector)?;
        self.on_table(range, async |schema| {
            metadata::stats(self, schema, &selector, range).await
        })
        .await
    }

    /// `/index/volume` sums bytes per combination of the labels named in `selector`, like Loki.
    /// Largest first.
    pub async fn volume(
        &self,
        selector: &[Matcher],
        range: TimeRange,
        limit: usize,
    ) -> Result<Vec<(Labels, u64)>, QueryError> {
        let selector = matcher::compile(selector)?;
        self.on_table(range, async |schema| {
            metadata::volume(self, schema, &selector, range, limit).await
        })
        .await
    }

    /// `/detected_labels` lists the indexed labels and their cardinality. `selector` may be empty.
    pub async fn detected_labels(
        &self,
        selector: &[Matcher],
        range: TimeRange,
    ) -> Result<Vec<(String, u64)>, QueryError> {
        let selector = matcher::compile(selector)?;
        self.on_labels(range, async |schema, range| {
            metadata::detected_labels(self, schema, &selector, range).await
        })
        .await
    }

    /// `/detected_fields` lists the fields found in a sample of the lines `log` selects.
    pub async fn detected_fields(
        &self,
        log: &LogExpr,
        range: TimeRange,
        limit: usize,
    ) -> Result<Vec<FieldSummary>, QueryError> {
        let query = Prepared::new(log)?;
        self.on_table(range, async |schema| {
            metadata::detected_fields(self, schema, &query, range, limit).await
        })
        .await
    }

    /// `/patterns` clusters the newest lines `log` selects with Drain, per level, and counts
    /// each cluster's lines per `step`. Most frequent first.
    pub async fn patterns(
        &self,
        log: &LogExpr,
        range: TimeRange,
        step: Duration,
    ) -> Result<Vec<Pattern>, QueryError> {
        let query = Prepared::new(log)?;
        self.on_table(range, async |schema| {
            patterns::query(self, schema, &query, range, step).await
        })
        .await
    }

    /// `/detected_field/<name>/values`
    pub async fn detected_field_values(
        &self,
        name: &str,
        log: &LogExpr,
        range: TimeRange,
        limit: usize,
    ) -> Result<Vec<String>, QueryError> {
        let query = Prepared::new(log)?;
        self.on_table(range, async |schema| {
            metadata::detected_field_values(self, schema, name, &query, range, limit).await
        })
        .await
    }
}
