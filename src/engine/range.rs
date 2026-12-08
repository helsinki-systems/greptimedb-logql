//! Range aggregations (`count_over_time`, `rate`, `avg_over_time(… | unwrap x …)`, …).
//!
//! A window at evaluation time `t` covers `(t - offset - range, t - offset]`, like Loki.
//!
//! - Fast path. It applies when SQL evaluates the whole log expression, the op only counts
//!   lines or bytes, and window edges fall on whole units of the time column. GreptimeDB then
//!   sums per series and bucket (`bucket_counts`), and each window is a sum of whole buckets.
//!   Buckets are `gcd(range, step)` wide and end on window ends, so the windows are exact. The
//!   grouping a parent `sum by` injects goes into SQL.
//! - Slow path. Everything else fetches the lines and runs the pipeline in Rust, on the
//!   blocking pool while the next page is fetched.
//!
//! Series labels are all labels of a line after the pipeline: stream labels, structured
//! metadata including `detected_level`, and parsed labels (Loki 3). Both paths agree on that.

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::Arc,
};

use futures_util::future::try_join;

use super::{
    Engine, QueryError,
    eval::{self, Steps, Track, check_series, count_f64, group_labels},
    line::{Labels, LogLine},
    logs::{Prepared, Scan},
    pipeline::{ERROR, Unwrapper},
    sql::{self, Direction, GroupBy, MAX_TIME_NS, Measure, TimeRange},
};
use crate::{
    greptime::Schema,
    logql::ast::{Grouping, LabelFilter, MatchOp, Matcher, RangeAgg, RangeOp, Stage},
};

/// Most buckets per series the fast path asks GreptimeDB for.
const MAX_BUCKETS: i64 = 50_000;
/// Rows per SQL query of the slow path. It reads everything in range anyway and keeps only
/// samples, so few large pages beat many small ones.
const PAGE: usize = 50_000;

/// A range aggregation, compiled and checked before anything runs. Owned, so the slow path can
/// share it with the blocking pool.
#[derive(Debug)]
pub(super) struct RangeQuery {
    r: RangeAgg,
    /// The effective grouping, see `eval::range_aggs`
    grouping: Option<Grouping>,
    log: Prepared,
    unwrapper: Option<Unwrapper>,
    window: Window,
}

impl RangeQuery {
    pub(super) fn new(r: &RangeAgg, grouping: Option<Grouping>) -> Result<Self, QueryError> {
        Ok(Self {
            r: r.clone(),
            grouping,
            log: Prepared::new(&r.log)?,
            unwrapper: r
                .unwrap
                .as_ref()
                .map(Unwrapper::new)
                .transpose()
                .map_err(|e| QueryError::BadRequest(e.to_string()))?,
            window: Window::new(r)?,
        })
    }

    /// The tracks while there is no table, so no data.
    pub(super) fn no_table(&self, steps: &Steps) -> Vec<Track> {
        absent(&self.r, Vec::new(), steps)
    }
}

/// The tracks of `q` at every step.
pub(super) async fn fetch(
    engine: &Engine,
    schema: &Schema,
    q: &Arc<RangeQuery>,
    steps: &Steps,
) -> Result<Vec<Track>, QueryError> {
    let r = &q.r;
    let pushed = sql::pushdown(schema, &q.log);
    let countable = matches!(
        r.op,
        RangeOp::CountOverTime
            | RangeOp::Rate
            | RangeOp::BytesOverTime
            | RangeOp::BytesRate
            | RangeOp::AbsentOverTime
    );
    let tracks = if countable
        && r.unwrap.is_none()
        && pushed.remaining.is_empty()
        && q.window.aligned(steps, schema.time_unit.nanos())
    {
        fast(engine, schema, q, &pushed.conditions, steps).await?
    } else {
        slow(engine, schema, q, &pushed, steps).await?
    };
    Ok(absent(r, tracks, steps))
}

/// For `absent_over_time`, one series that is 1 at the steps where no series has a value, with
/// the selector's equality matchers as labels. Other ops pass through.
fn absent(r: &RangeAgg, tracks: Vec<Track>, steps: &Steps) -> Vec<Track> {
    if r.op != RangeOp::AbsentOverTime {
        return tracks;
    }
    let values: Vec<_> = (0..steps.len)
        .map(|s| (!tracks.iter().any(|t| t.values[s].is_some())).then_some(1.0))
        .collect();
    vec![Track {
        labels: absent_labels(&r.log.selector),
        values,
    }]
}

/// The labels of `absent_over_time`'s series, as in Prometheus' `absent`. Takes the `name="value"` matchers, minus names other matchers use.
fn absent_labels(selector: &[Matcher]) -> Labels {
    let mut labels = Labels::new();
    let mut others = Vec::new();
    for m in selector {
        if m.op == MatchOp::Eq && !labels.contains_key(&m.name) {
            labels.insert(m.name.clone(), m.value.clone());
        } else {
            others.push(&m.name);
        }
    }
    labels.retain(|k, _| !others.contains(&k));
    labels
}

/// Window geometry, in nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Window {
    range: i64,
    offset: i64,
}

impl Window {
    /// Range plus offset may be at most [`MAX_TIME_NS`], so with checked times nothing
    /// overflows.
    fn new(r: &RangeAgg) -> Result<Self, QueryError> {
        let nanos = |d: std::time::Duration| i64::try_from(d.as_nanos()).ok();
        let (Some(range), Some(offset)) = (nanos(r.range), nanos(r.offset.unwrap_or_default()))
        else {
            return Err(too_wide());
        };
        if range <= 0 {
            return Err(QueryError::BadRequest("invalid range".into()));
        }
        if range.checked_add(offset).is_none_or(|w| w > MAX_TIME_NS) {
            return Err(too_wide());
        }
        Ok(Self { range, offset })
    }

    /// The inclusive window end at step `i`.
    fn end(self, steps: &Steps, i: usize) -> i64 {
        steps.ts(i) - self.offset
    }

    /// All rows any window needs: `(first end - range, last end]`.
    fn cover(self, steps: &Steps) -> TimeRange {
        TimeRange {
            start_ns: self.end(steps, 0) - self.range + 1,
            end_ns: self.end(steps, steps.len - 1) + 1,
        }
    }

    /// Whether all window ends and starts fall on whole time units, as the fast path's buckets
    /// need.
    fn aligned(self, steps: &Steps, unit_ns: i64) -> bool {
        [self.end(steps, 0), steps.step_ns, self.range]
            .iter()
            .all(|ns| ns % unit_ns == 0)
    }

    fn seconds(self) -> f64 {
        std::time::Duration::from_nanos(self.range.unsigned_abs()).as_secs_f64()
    }
}

fn too_wide() -> QueryError {
    QueryError::BadRequest("range plus offset must not exceed 146 years".into())
}

// ---------------------------------------------------------------------------------------------
// Fast path

/// Bucket width, the origin that puts bucket edges on window ends, and the bucket count.
/// Buckets start one time unit after a window end, so a bucket covers
/// `(start - unit, start + width - unit]` in Loki's left-open terms.
fn buckets(window: Window, steps: &Steps, unit_ns: i64) -> Result<(i64, i64, i64), QueryError> {
    let width = gcd(window.range, steps.step_ns);
    let count = (steps.last() - steps.start_ns + window.range) / width;
    if count > MAX_BUCKETS {
        return Err(QueryError::Limit(format!(
            "range and step share only a {}ms bucket ({count} buckets); use a step that divides the range",
            width / 1_000_000
        )));
    }
    Ok((width, window.end(steps, 0) + unit_ns, count))
}

fn gcd(a: i64, b: i64) -> i64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

async fn fast(
    engine: &Engine,
    schema: &Schema,
    q: &RangeQuery,
    conditions: &[String],
    steps: &Steps,
) -> Result<Vec<Track>, QueryError> {
    let (r, grouping, window) = (&q.r, q.grouping.as_ref(), q.window);
    let unit = schema.time_unit.nanos();
    let (width, origin, count) = buckets(window, steps, unit)?;
    let group = match grouping {
        _ if r.op == RangeOp::AbsentOverTime => GroupBy::Labels(&[]),
        Some(g) if !g.without => GroupBy::Labels(&g.labels),
        _ => GroupBy::Series,
    };
    let measure = match r.op {
        RangeOp::BytesOverTime | RangeOp::BytesRate => Measure::Bytes,
        _ => Measure::Count,
    };
    let bucket = sql::Buckets {
        width: std::time::Duration::from_nanos(width.unsigned_abs()),
        origin_ns: origin,
    };
    // A series has at most one row per bucket, and the cover range may touch one bucket more
    // than `count`. More rows mean too many series.
    let max_series = engine.limits.max_series;
    let max_rows = max_series.saturating_mul(usize::try_from(count + 1).unwrap_or(usize::MAX));
    let sql = sql::bucket_counts(
        schema,
        conditions,
        window.cover(steps),
        bucket,
        group,
        measure,
        max_rows.saturating_add(1),
    );
    let rows = engine.client.query(&sql).await?;
    if rows.rows.len() > max_rows {
        check_series(max_series.saturating_add(1), max_series)?;
    }
    tracing::debug!(
        path = "fast",
        bucket_ns = width,
        rows = rows.rows.len(),
        "range aggregation"
    );
    let mut series: BTreeMap<Labels, BTreeMap<i64, f64>> = BTreeMap::new();
    for (labels, start, value) in sql::decode_buckets(&rows)? {
        let labels = series_labels(labels, grouping, None);
        *series.entry(labels).or_default().entry(start).or_default() += value;
    }
    check_series(series.len(), engine.limits.max_series)?;
    Ok(series
        .into_iter()
        .map(|(labels, buckets)| Track {
            labels,
            values: bucket_windows(r.op, &buckets, window, steps, unit),
        })
        .collect())
}

/// Window values from per-bucket sums keyed by bucket start (see [`buckets`]).
fn bucket_windows(
    op: RangeOp,
    buckets: &BTreeMap<i64, f64>,
    window: Window,
    steps: &Steps,
    unit_ns: i64,
) -> Vec<Option<f64>> {
    (0..steps.len)
        .map(|i| {
            let end = window.end(steps, i);
            let mut in_window = buckets
                .range(end - window.range + unit_ns..end + unit_ns)
                .peekable();
            in_window.peek()?;
            let total: f64 = in_window.map(|(_, v)| v).sum();
            Some(match op {
                RangeOp::Rate | RangeOp::BytesRate => total / window.seconds(),
                _ => total,
            })
        })
        .collect()
}

/// Labels of a sample, without empty values and reduced by the grouping. The unwrapped label is
/// dropped unless `by` keeps it, like Loki.
fn series_labels(
    mut labels: Labels,
    grouping: Option<&Grouping>,
    unwrapped: Option<&str>,
) -> Labels {
    labels.retain(|_, v| !v.is_empty());
    if let Some(g) = grouping {
        labels = group_labels(&labels, g);
    }
    if let Some(name) = unwrapped.filter(|_| grouping.is_none_or(|g| g.without)) {
        labels.remove(name);
    }
    labels
}

// ---------------------------------------------------------------------------------------------
// Slow path

/// [`series_labels`] of a line after the pipeline; `by` only reads the labels it keeps.
fn line_labels(line: &LogLine, grouping: Option<&Grouping>, unwrapped: Option<&str>) -> Labels {
    match grouping {
        Some(g) if !g.without => g
            .labels
            .iter()
            .filter_map(|name| {
                let value = line.get(name).filter(|v| !v.is_empty())?;
                Some((name.clone(), value.to_owned()))
            })
            .collect(),
        _ => series_labels(line.all_labels(), grouping, unwrapped),
    }
}

async fn slow(
    engine: &Engine,
    schema: &Schema,
    q: &Arc<RangeQuery>,
    pushed: &sql::Pushdown,
    steps: &Steps,
) -> Result<Vec<Track>, QueryError> {
    let (r, window) = (&q.r, q.window);
    let (max_rows, max_series) = (engine.limits.max_scan_rows, engine.limits.max_series);
    let mut scan = Scan::new(
        &engine.client,
        Arc::new(schema.clone()),
        &pushed.conditions,
        window.cover(steps),
        Direction::Forward,
    );
    // One row more than allowed tells whether there were too many.
    let page = |scan: &Scan<'_>| PAGE.min(max_rows.saturating_add(1).saturating_sub(scan.rows));
    let mut lines = scan.next(page(&scan)).await?;
    let mut samples = HashMap::new();
    loop {
        if scan.rows > max_rows {
            return Err(QueryError::Limit(format!(
                "query needs more than {max_rows} log lines; narrow the time range or the selector, or use \
                 filters GreptimeDB can evaluate (stream selectors, line filters, string label filters)"
            )));
        }
        if lines.is_empty() {
            break;
        }
        // The next page is fetched meanwhile; an error drops that fetch.
        let (q, remaining) = (Arc::clone(q), pushed.remaining.clone());
        let sampling = crate::blocking(move || {
            add_samples(&q, &remaining, lines, &mut samples, max_series).map(|()| samples)
        });
        let max = page(&scan);
        let fetch = async { Ok::<_, QueryError>(scan.next(max).await) };
        let next;
        (samples, next) = try_join(sampling, fetch).await?;
        lines = next?;
    }
    tracing::debug!(
        path = "slow",
        sql_queries = scan.queries,
        rows_scanned = scan.rows,
        "range aggregation"
    );
    Ok(samples
        .into_iter()
        .map(|(labels, points)| {
            let values = (0..steps.len)
                .map(|i| {
                    let end = window.end(steps, i);
                    let lo = points.partition_point(|p| p.0 <= end - window.range);
                    let hi = points.partition_point(|p| p.0 <= end);
                    over_time(r.op, &points[lo..hi], window, end)
                })
                .collect();
            Track { labels, values }
        })
        .collect())
}

/// Adds the samples of `lines` after the `remaining` stages. Fails on a pipeline error the query
/// doesn't filter on and on too many series.
fn add_samples(
    q: &RangeQuery,
    remaining: &[usize],
    lines: Vec<LogLine>,
    samples: &mut HashMap<Labels, Vec<(i64, f64)>>,
    max_series: usize,
) -> Result<(), QueryError> {
    let (r, grouping) = (&q.r, q.grouping.as_ref());
    let keep_errors = keeps_errors(r);
    for mut line in lines {
        let Some(value) = sample(q, remaining, &mut line) else {
            continue;
        };
        let labels = if r.op == RangeOp::AbsentOverTime {
            Labels::new()
        } else {
            line_labels(&line, grouping, r.unwrap.as_ref().map(|u| u.label.as_str()))
        };
        if let Some(err) = labels.get(ERROR).filter(|e| !e.is_empty() && !keep_errors) {
            return Err(QueryError::BadRequest(format!(
                "pipeline error: '{err}' for series: '{}'. Use a label filter to skip it (e.g. | {ERROR}!=\"{err}\"), \
                 or | {ERROR}=\"\" to skip all errors",
                format_labels(&labels)
            )));
        }
        let series = samples.len();
        match samples.entry(labels) {
            Entry::Occupied(e) => e.into_mut().push((line.ts_ns, value)),
            Entry::Vacant(e) => {
                check_series(series + 1, max_series)?;
                e.insert(vec![(line.ts_ns, value)]);
            }
        }
    }
    Ok(())
}

/// The sample a line contributes after the `remaining` stages: the unwrapped value, else 1 or
/// its bytes.
fn sample(q: &RangeQuery, remaining: &[usize], line: &mut LogLine) -> Option<f64> {
    if !q.log.pipeline.process_only(remaining, line) {
        return None;
    }
    match &q.unwrapper {
        Some(u) => u.process(line),
        None if matches!(q.r.op, RangeOp::BytesOverTime | RangeOp::BytesRate) => {
            Some(count_f64(line.line.len()))
        }
        None => Some(1.0),
    }
}

/// Whether the query filters on `__error__` itself, so errored samples are kept instead of
/// failing the query (Loki's `KeepsErroredLines`).
fn keeps_errors(r: &RangeAgg) -> bool {
    fn mentions(f: &LabelFilter) -> bool {
        match f {
            LabelFilter::And(a, b) | LabelFilter::Or(a, b) => mentions(a) || mentions(b),
            LabelFilter::Matcher(m) => {
                m.name == ERROR && !(m.op == MatchOp::Eq && m.value.is_empty())
            }
            _ => false,
        }
    }
    let stages = r.log.pipeline.iter().filter_map(|s| match s {
        Stage::LabelFilter(f) => Some(f),
        _ => None,
    });
    stages
        .chain(r.unwrap.iter().flat_map(|u| &u.post_filters))
        .any(mentions)
}

fn format_labels(labels: &Labels) -> String {
    let pairs: Vec<_> = labels.iter().map(|(k, v)| format!("{k}={v:?}")).collect();
    format!("{{{}}}", pairs.join(", "))
}

/// The value of a window with ascending `points`, `None` when empty. `end` is the window end.
fn over_time(op: RangeOp, points: &[(i64, f64)], window: Window, end: i64) -> Option<f64> {
    let (first, last) = (points.first()?, points.last()?);
    let values = || points.iter().map(|p| p.1);
    let n = count_f64(points.len());
    let sum = || values().sum::<f64>();
    Some(match op {
        RangeOp::CountOverTime | RangeOp::AbsentOverTime => n,
        RangeOp::Rate | RangeOp::BytesRate => sum() / window.seconds(),
        RangeOp::BytesOverTime | RangeOp::SumOverTime => sum(),
        RangeOp::AvgOverTime => sum() / n,
        RangeOp::MaxOverTime => eval::max(values()),
        RangeOp::MinOverTime => eval::min(values()),
        RangeOp::FirstOverTime => first.1,
        RangeOp::LastOverTime => last.1,
        RangeOp::StdvarOverTime => eval::variance(values()),
        RangeOp::StddevOverTime => eval::variance(values()).sqrt(),
        RangeOp::QuantileOverTime(q) => quantile(q, values().collect()),
        RangeOp::RateCounter => counter_rate(points, window, end),
    })
}

/// Prometheus' quantile with linear interpolation, adapted from Prometheus (Apache-2.0).
fn quantile(q: f64, mut values: Vec<f64>) -> f64 {
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    values.sort_by(f64::total_cmp);
    let rank = q * (count_f64(values.len()) - 1.0);
    let lower = rank.floor();
    let weight = rank - lower;
    let lo = index(lower);
    let hi = (lo + 1).min(values.len() - 1);
    values[lo] * (1.0 - weight) + values[hi] * weight
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a rank in 0..len"
)]
fn index(rank: f64) -> usize {
    rank as usize
}

/// `rate_counter`, Prometheus' extrapolated counter rate over the window. Adapted from
/// Prometheus' `extrapolatedRate` (Apache-2.0).
fn counter_rate(points: &[(i64, f64)], window: Window, end: i64) -> f64 {
    let (Some(first), Some(last)) = (points.first(), points.last()) else {
        return 0.0;
    };
    if points.len() < 2 {
        return 0.0;
    }
    let secs = |ns: i64| std::time::Duration::from_nanos(ns.unsigned_abs()).as_secs_f64();
    let mut result = last.1 - first.1;
    let mut prev = 0.0;
    for p in points {
        if p.1 < prev {
            result += prev;
        }
        prev = p.1;
    }
    let mut to_start = secs(first.0 - (end - window.range));
    let mut to_end = secs(end - last.0);
    let sampled = secs(last.0 - first.0);
    let average = sampled / count_f64(points.len() - 1);
    let threshold = average * 1.1;
    if to_start >= threshold {
        to_start = average / 2.0;
    }
    if result > 0.0 && first.1 >= 0.0 {
        to_start = to_start.min(sampled * (first.1 / result));
    }
    if to_end >= threshold {
        to_end = average / 2.0;
    }
    result * ((sampled + to_start + to_end) / sampled) / window.seconds()
}

#[cfg(test)]
mod tests;
