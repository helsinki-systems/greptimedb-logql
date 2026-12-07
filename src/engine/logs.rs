//! Log queries: SQL selects the lines, the Rust pipeline runs the stages SQL couldn't.

use std::collections::BTreeMap;

use super::{
    Engine, Entry, QueryError, QueryParams, Stream,
    line::{Labels, LogLine},
    matcher::{self, LabelMatcher},
    pipeline::Pipeline,
    sql::{self, Direction, TimeRange},
};
use crate::{
    greptime::{self, Client, Schema},
    logql::ast::LogExpr,
};

/// Rows per SQL query while a pipeline filters in Rust.
pub(super) const PAGE: usize = 5000;
/// Instant log queries look back this far, like Loki's default `max_look_back_period`.
const INSTANT_LOOKBACK_NS: i64 = 30_000_000_000;

/// Pages through `select_lines` in time order. Each page continues after the last timestamp
/// seen (keyset paging), skipping the rows already returned for that timestamp. Rows sharing a
/// timestamp may come back in any order, so across a page boundary such ties can repeat or be
/// missed.
pub(super) struct Scan<'a> {
    client: &'a Client,
    schema: &'a Schema,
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
        schema: &'a Schema,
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
            self.schema,
            self.conditions,
            self.range,
            self.direction,
            max,
            skip,
        );
        let lines = sql::decode_lines(self.schema, &self.client.query(&sql).await?)?;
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
                Direction::Backward => self.range.end_ns = last.ts_ns.saturating_add(1),
            }
        }
        Ok(lines)
    }
}

/// A log query compiled once, before anything runs: an invalid regex or template fails here.
/// Live tailing reuses it for every poll.
#[derive(Debug)]
pub struct Prepared<'a> {
    pub(crate) log: &'a LogExpr,
    pub(crate) selector: Vec<LabelMatcher>,
    /// All stages; [`sql::pushdown`] tells which still need to run
    pub(crate) pipeline: Pipeline,
}

impl<'a> Prepared<'a> {
    pub fn new(log: &'a LogExpr) -> Result<Self, QueryError> {
        Ok(Self {
            log,
            selector: matcher::compile(&log.selector)?,
            pipeline: Pipeline::new(&log.pipeline)
                .map_err(|e| QueryError::BadRequest(e.to_string()))?,
        })
    }
}

/// Up to `limit` lines `query` selects, in `direction` order, after its pipeline and `keep`.
/// Stops early after `max_scan_rows` rows, returning what it has.
pub(super) async fn select(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared<'_>,
    range: TimeRange,
    direction: Direction,
    limit: usize,
    mut keep: impl FnMut(&LogLine) -> bool,
) -> Result<Vec<LogLine>, QueryError> {
    let pushed = sql::pushdown(schema, query);
    // Without stages left every row is kept, so one query of `limit` rows does it.
    let page = if pushed.remaining.is_empty() {
        limit
    } else {
        PAGE
    };
    let mut scan = Scan::new(&engine.client, schema, &pushed.conditions, range, direction);
    let mut out = Vec::new();
    'pages: while out.len() < limit {
        let budget = engine.limits.max_scan_rows.saturating_sub(scan.rows);
        if budget == 0 {
            tracing::info!(
                rows = scan.rows,
                kept = out.len(),
                "scan limit reached, returning partial result"
            );
            break;
        }
        let lines = scan.next(page.min(budget)).await?;
        if lines.is_empty() {
            break;
        }
        for mut line in lines {
            if query.pipeline.process_only(&pushed.remaining, &mut line) && keep(&line) {
                out.push(line);
                if out.len() == limit {
                    break 'pages;
                }
            }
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

/// A log query: up to `limit` (capped at `max_entries`) lines across all streams in
/// `[start, end)`, grouped by the stream labels left after the pipeline.
pub(super) async fn query(
    engine: &Engine,
    schema: &Schema,
    query: &Prepared<'_>,
    params: &QueryParams,
) -> Result<Vec<Stream>, QueryError> {
    let range = if params.instant {
        TimeRange {
            start_ns: params.end_ns.saturating_sub(INSTANT_LOOKBACK_NS),
            end_ns: params.end_ns.saturating_add(1),
        }
    } else {
        TimeRange {
            start_ns: params.start_ns,
            end_ns: params.end_ns,
        }
    };
    let limit = params.limit.min(engine.limits.max_entries);
    let lines = select(
        engine,
        schema,
        query,
        range,
        params.direction,
        limit,
        |_| true,
    )
    .await?;
    let mut streams: BTreeMap<Labels, Vec<Entry>> = BTreeMap::new();
    for line in lines {
        streams.entry(line.stream).or_default().push(Entry {
            ts_ns: line.ts_ns,
            line: line.line,
            metadata: line.metadata,
            parsed: line.parsed,
        });
    }
    Ok(streams
        .into_iter()
        .map(|(labels, entries)| Stream { labels, entries })
        .collect())
}
