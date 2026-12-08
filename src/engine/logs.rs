//! Log queries. SQL selects the lines and the Rust pipeline runs the stages SQL can't.

use std::sync::Arc;

use futures_util::future::try_join;

use super::{
    Engine, QueryError, QueryParams,
    line::LogLine,
    matcher::{self, LabelMatcher},
    pipeline::Pipeline,
    sql::{self, Direction, TimeRange},
};
use crate::{
    greptime::{self, Client, Schema},
    logql::ast::LogExpr,
};

/// Rows per SQL query while a pipeline filters in Rust.
const PAGE: usize = 5000;
/// Instant log queries look back this far, like Loki's default `max_look_back_period`.
const INSTANT_LOOKBACK_NS: i64 = 30_000_000_000;

/// Pages through `select_lines` in time order. Each page continues after the last timestamp
/// seen (keyset paging), skipping the rows already returned for that timestamp. Rows sharing a
/// timestamp may come back in any order, so across a page boundary such ties can repeat or be
/// missed. Pages are decoded on the blocking pool.
pub(super) struct Scan<'a> {
    client: &'a Client,
    schema: Arc<Schema>,
    conditions: &'a [String],
    range: TimeRange,
    direction: Direction,
    /// Last timestamp returned and how many rows with it were returned
    boundary: Option<(i64, usize)>,
    done: bool,
    pub rows: usize,
    pub queries: usize,
}

impl<'a> Scan<'a> {
    pub(super) fn new(
        client: &'a Client,
        schema: Arc<Schema>,
        conditions: &'a [String],
        range: TimeRange,
        direction: Direction,
    ) -> Self {
        Self {
            client,
            schema,
            conditions,
            range,
            direction,
            boundary: None,
            done: false,
            rows: 0,
            queries: 0,
        }
    }

    /// Up to `max` more lines; empty once everything was read.
    pub(super) async fn next(&mut self, max: usize) -> Result<Vec<LogLine>, greptime::Error> {
        if self.done || max == 0 {
            return Ok(Vec::new());
        }
        let skip = self.boundary.map_or(0, |(_, n)| n);
        let sql = sql::select_lines(
            &self.schema,
            self.conditions,
            self.range,
            self.direction,
            max,
            skip,
        );
        let rows = self.client.query(&sql).await?;
        let schema = Arc::clone(&self.schema);
        let lines = crate::blocking(move || sql::decode_lines(&schema, rows)).await?;
        self.queries += 1;
        self.rows += lines.len();
        self.done = lines.len() < max;
        if let Some(last) = lines.last() {
            let same = lines
                .iter()
                .rev()
                .take_while(|l| l.ts_ns == last.ts_ns)
                .count();
            let seen = match self.boundary {
                Some((ts, n)) if ts == last.ts_ns => n + same,
                _ => same,
            };
            self.boundary = Some((last.ts_ns, seen));
            match self.direction {
                Direction::Forward => self.range.start_ns = last.ts_ns,
                Direction::Backward => self.range.end_ns = last.ts_ns + 1,
            }
        }
        Ok(lines)
    }
}

/// A log query compiled once before anything runs, so an invalid regex or template fails here.
/// Live tailing reuses it for every poll.
#[derive(Debug)]
pub struct Prepared {
    pub(crate) log: LogExpr,
    pub(crate) selector: Vec<LabelMatcher>,
    /// All stages; [`sql::pushdown`] tells which still need to run. Shared with the blocking
    /// pool.
    pub(crate) pipeline: Arc<Pipeline>,
}

impl Prepared {
    pub fn new(log: &LogExpr) -> Result<Self, QueryError> {
        Ok(Self {
            log: log.clone(),
            selector: matcher::compile(&log.selector)?,
            pipeline: Arc::new(
                Pipeline::new(&log.pipeline).map_err(|e| QueryError::BadRequest(e.to_string()))?,
            ),
        })
    }
}

/// Ends paging once `limit` lines were kept.
struct Full;

/// Up to `limit` lines `query` selects, in `direction` order, after its pipeline and `keep`.
/// Stops early after `max_scan_rows` rows, returning what it has. The pipeline runs on the
/// blocking pool while the next page is fetched.
pub(super) async fn select(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared,
    range: TimeRange,
    direction: Direction,
    limit: usize,
    mut keep: impl FnMut(&LogLine) -> bool,
) -> Result<Vec<LogLine>, QueryError> {
    let pushed = sql::pushdown(schema, query);
    // Without stages left every row is kept, so one query of `limit` rows is enough and there
    // is nothing to fetch ahead.
    let prefetch = !pushed.remaining.is_empty();
    let page = if prefetch { PAGE } else { limit };
    let mut scan = Scan::new(
        &engine.client,
        Arc::new(schema.clone()),
        &pushed.conditions,
        range,
        direction,
    );
    let mut out = Vec::new();
    // The page fetched while the previous one was processed
    let mut next: Option<Vec<LogLine>> = None;
    while out.len() < limit {
        let lines = if let Some(lines) = next.take() {
            lines
        } else {
            let budget = engine.limits.max_scan_rows.saturating_sub(scan.rows);
            if budget == 0 {
                tracing::info!(
                    rows = scan.rows,
                    kept = out.len(),
                    "scan limit reached, returning partial result"
                );
                break;
            }
            scan.next(page.min(budget)).await?
        };
        if lines.is_empty() {
            break;
        }
        let (pipeline, remaining) = (Arc::clone(&query.pipeline), pushed.remaining.clone());
        let passed = crate::blocking(move || {
            lines
                .into_iter()
                .filter_map(|mut line| pipeline.process_only(&remaining, &mut line).then_some(line))
                .collect::<Vec<_>>()
        });
        let add = async {
            for line in passed.await {
                if keep(&line) {
                    out.push(line);
                    if out.len() == limit {
                        return Err(Full);
                    }
                }
            }
            Ok(())
        };
        // Fetch ahead only after the first page, since usually that one fills `limit` already.
        // Once `limit` lines are kept, the fetch is dropped.
        let budget = engine.limits.max_scan_rows.saturating_sub(scan.rows);
        let ahead = prefetch && budget > 0 && scan.queries > 1;
        let fetch = async {
            Ok::<_, Full>(if ahead {
                Some(scan.next(page.min(budget)).await)
            } else {
                None
            })
        };
        match try_join(add, fetch).await {
            Ok(((), fetched)) => next = fetched.transpose()?,
            Err(Full) => break,
        }
    }
    tracing::debug!(
        sql_queries = scan.queries,
        rows_scanned = scan.rows,
        lines = out.len(),
        rust_stages = pushed.remaining.len(),
        "lines selected"
    );
    Ok(out)
}

/// Runs a log query. Returns up to `limit` lines, capped at `max_entries`, across all streams
/// in `[start, end)`, in `direction` order.
pub(super) async fn query(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared,
    params: &QueryParams,
) -> Result<Vec<LogLine>, QueryError> {
    let range = if params.instant {
        TimeRange {
            start_ns: params.end_ns - INSTANT_LOOKBACK_NS,
            end_ns: params.end_ns + 1,
        }
    } else {
        TimeRange {
            start_ns: params.start_ns,
            end_ns: params.end_ns,
        }
    };
    let limit = params.limit.min(engine.limits.max_entries);
    select(
        engine,
        schema,
        query,
        range,
        params.direction,
        limit,
        |_| true,
    )
    .await
}
