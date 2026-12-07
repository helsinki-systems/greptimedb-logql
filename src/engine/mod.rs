//! Evaluates LogQL queries against GreptimeDB.
//!
//! SQL does what it can (`sql::pushdown`), the Rust pipeline the rest. Log queries live in
//! `logs`, range aggregations in `range`, everything above them in `eval`, metadata endpoints
//! in `metadata`, log patterns in `patterns`. A missing table (nothing pushed yet) gives empty results, not errors.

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

use std::time::Duration;

use crate::{
    config::Limits,
    greptime::{self, Client, Schema, SchemaCache},
    logql::ast::{Expr, LogExpr, Matcher, SampleExpr},
};

pub use logs::Prepared;
pub use result::{
    Entry, FieldSummary, Pattern, QueryError, QueryParams, QueryResult, Sample, Series, Stream,
};
pub use sql::{Direction, Stats, TimeRange};

use line::{Labels, LogLine};

#[derive(Debug, Clone)]
pub struct Engine {
    pub client: Client,
    pub schema: SchemaCache,
    pub limits: Limits,
}

impl Engine {
    #[must_use]
    pub fn new(client: Client, schema: SchemaCache, limits: Limits) -> Self {
        Self {
            client,
            schema,
            limits,
        }
    }

    /// Checks `range`, then runs `f` on the table's schema; `T::default()` while the table
    /// doesn't exist.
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

    /// `query` and `query_range`. Log queries give `Streams`; metric queries give `Matrix`
    /// (range) or `Vector`/`Scalar` (instant).
    #[tracing::instrument(level = "info", skip_all, fields(query = %expr, instant = params.instant))]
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
                let streams = self
                    .on_table(range, async |schema| {
                        logs::query(self, schema, &query, params).await
                    })
                    .await?;
                Ok(QueryResult::Streams(streams))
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
            .map(|(r, grouping)| range::RangeQuery::new(r, grouping))
            .collect::<Result<Vec<_>, _>>()?;
        // `vector(1)+vector(1)` (Grafana's health check) needs no table.
        let fetched = if ranges.is_empty() {
            Vec::new()
        } else {
            self.on_table(range, async |schema| {
                let mut fetched = Vec::with_capacity(ranges.len());
                for q in &ranges {
                    fetched.push(range::fetch(self, schema, q, &steps).await?);
                }
                Ok(Some(fetched))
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
        query: &Prepared<'_>,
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

    /// `/labels`: indexed labels with data in range, sorted. `selector` narrows it.
    pub async fn labels(
        &self,
        selector: Option<&[Matcher]>,
        range: TimeRange,
    ) -> Result<Vec<String>, QueryError> {
        let selector = matcher::compile(selector.unwrap_or_default())?;
        self.on_table(range, async |schema| {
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
        self.on_table(range, async |schema| {
            metadata::label_values(self, schema, name, &selector, range).await
        })
        .await
    }

    /// `/series`: distinct label sets matching any of the selectors.
    pub async fn series(
        &self,
        selectors: &[Vec<Matcher>],
        range: TimeRange,
    ) -> Result<Vec<Labels>, QueryError> {
        let selectors = selectors
            .iter()
            .map(|s| matcher::compile(s))
            .collect::<Result<Vec<_>, _>>()?;
        self.on_table(range, async |schema| {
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

    /// `/index/volume`: bytes per combination of the labels named in `selector` (like Loki),
    /// largest first.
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

    /// `/detected_labels`: indexed labels and their cardinality; `selector` may be empty.
    pub async fn detected_labels(
        &self,
        selector: &[Matcher],
        range: TimeRange,
    ) -> Result<Vec<(String, u64)>, QueryError> {
        let selector = matcher::compile(selector)?;
        self.on_table(range, async |schema| {
            metadata::detected_labels(self, schema, &selector, range).await
        })
        .await
    }

    /// `/detected_fields`: fields found in (a sample of) the lines `log` selects.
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

    /// `/patterns`: Drain clusters of the newest lines `log` selects, per level, with their
    /// line counts per `step`. Most frequent first.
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
