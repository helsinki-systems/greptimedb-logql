//! One handler per Loki endpoint: parse parameters, call the engine, encode.

use std::time::{Duration, Instant};

use axum::{
    Json,
    extract::{Path, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use serde_json::json;

use super::{
    ApiError,
    params::{Params, now_ns},
    response::{self, success},
};
use crate::{
    engine::{Direction, Engine, QueryParams, QueryResult, Sample, Series},
    logql::{
        self,
        ast::{Expr, Grouping, LogExpr, RangeAgg, RangeOp, SampleExpr, VectorAgg, VectorOp},
    },
};

type Result<T = Response> = std::result::Result<T, ApiError>;

/// The Loki version we claim to be; Drilldown gates features on it.
const LOKI_VERSION: &str = "3.6.0";
const DEFAULT_LIMIT: usize = 100;
const DETECTED_LIMIT: usize = 1000;

/// Instant query at `time`.
pub(super) async fn query(
    State(engine): State<Engine>,
    headers: HeaderMap,
    params: Params,
) -> Result {
    let expr = params.query()?;
    let time = params.time("time", now_ns())?;
    let qp = QueryParams {
        start_ns: time,
        end_ns: time,
        step: Duration::ZERO,
        limit: limit(&engine, &params)?,
        direction: params.direction()?,
        instant: true,
    };
    run(&engine, &expr, &qp, categorize(&headers)).await
}

pub(super) async fn query_range(
    State(engine): State<Engine>,
    headers: HeaderMap,
    params: Params,
) -> Result {
    let expr = params.query()?;
    let range = params.range(now_ns())?;
    let qp = QueryParams {
        start_ns: range.start_ns,
        end_ns: range.end_ns,
        step: params.step(range, engine.limits.max_points)?,
        limit: limit(&engine, &params)?,
        direction: params.direction()?,
        instant: false,
    };
    run(&engine, &expr, &qp, categorize(&headers)).await
}

async fn run(engine: &Engine, expr: &Expr, qp: &QueryParams, categorize: bool) -> Result {
    let started = Instant::now();
    let result = engine.query(expr, qp).await?;
    Ok(response::query(&result, qp.direction, categorize, started.elapsed()).into_response())
}

/// `limit`, capped at the configured maximum instead of failing like Loki.
pub(super) fn limit(engine: &Engine, params: &Params) -> Result<usize> {
    Ok(params
        .positive("limit", DEFAULT_LIMIT)?
        .min(engine.limits.max_entries))
}

/// Whether the client asked for `X-Loki-Response-Encoding-Flags: categorize-labels`.
pub(super) fn categorize(headers: &HeaderMap) -> bool {
    headers
        .get_all("x-loki-response-encoding-flags")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|flag| flag.trim() == "categorize-labels")
}

pub(super) async fn labels(State(engine): State<Engine>, params: Params) -> Result {
    let selector = params.selector()?;
    let range = params.range(now_ns())?;
    Ok(success(engine.labels(selector.as_deref(), range).await?).into_response())
}

pub(super) async fn label_values(
    State(engine): State<Engine>,
    Path(name): Path<String>,
    params: Params,
) -> Result {
    let selector = params.selector()?;
    let range = params.range(now_ns())?;
    Ok(success(
        engine
            .label_values(&name, selector.as_deref(), range)
            .await?,
    )
    .into_response())
}

/// `match[]` may repeat; Loki also accepts `match`.
pub(super) async fn series(State(engine): State<Engine>, params: Params) -> Result {
    let selectors = params
        .all("match[]")
        .chain(params.all("match"))
        .map(logql::parse_selector)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let range = params.range(now_ns())?;
    Ok(success(engine.series(&selectors, range).await?).into_response())
}

pub(super) async fn index_stats(State(engine): State<Engine>, params: Params) -> Result {
    let selector = params.log_query()?.selector;
    let stats = engine.stats(&selector, params.range(now_ns())?).await?;
    // There are no chunks; one per stream keeps size estimates sensible.
    Ok(Json(json!({
        "streams": stats.streams,
        "chunks": stats.streams,
        "entries": stats.entries,
        "bytes": stats.bytes,
    }))
    .into_response())
}

/// Bytes per combination of the selector's labels over the whole range (like Loki), as a vector at `end`.
pub(super) async fn volume(State(engine): State<Engine>, params: Params) -> Result {
    let selector = params.log_query()?.selector;
    let range = params.range(now_ns())?;
    let limit = params.positive("limit", DEFAULT_LIMIT)?;
    let started = Instant::now();
    let volumes = engine.volume(&selector, range, limit).await?;
    let samples = volumes
        .into_iter()
        .map(|(labels, n)| Sample {
            labels,
            ts_ns: range.end_ns,
            value: count_f64(n),
        })
        .collect();
    let result = QueryResult::Vector(samples);
    Ok(response::query(&result, Direction::Backward, false, started.elapsed()).into_response())
}

#[allow(clippy::cast_precision_loss)] // volumes stay far below 2^53
fn count_f64(n: u64) -> f64 {
    n as f64
}

/// Like `volume` per `step`: `sum by (<selector labels>) (bytes_over_time(<selector> [step]))`,
/// keeping the `limit` largest series.
pub(super) async fn volume_range(State(engine): State<Engine>, params: Params) -> Result {
    let selector = params.log_query()?.selector;
    let range = params.range(now_ns())?;
    let step = params.step(range, engine.limits.max_points)?;
    let limit = params.positive("limit", DEFAULT_LIMIT)?;

    let mut by: Vec<String> = Vec::new();
    for m in &selector {
        if !by.contains(&m.name) {
            by.push(m.name.clone());
        }
    }
    let expr = Expr::Sample(SampleExpr::Vector(VectorAgg {
        op: VectorOp::Sum,
        grouping: Some(Grouping {
            without: false,
            labels: by,
        }),
        inner: Box::new(SampleExpr::Range(RangeAgg {
            op: RangeOp::BytesOverTime,
            log: LogExpr {
                selector,
                pipeline: Vec::new(),
            },
            unwrap: None,
            range: step,
            offset: None,
            grouping: None,
        })),
    }));
    let qp = QueryParams {
        start_ns: range.start_ns,
        end_ns: range.end_ns,
        step,
        limit,
        direction: Direction::Backward,
        instant: false,
    };
    let started = Instant::now();
    let mut result = engine.query(&expr, &qp).await?;
    if let QueryResult::Matrix(series) = &mut result {
        let total = |s: &Series| s.points.iter().map(|p| p.1).sum::<f64>();
        series.sort_by(|a, b| total(b).total_cmp(&total(a)));
        series.truncate(limit);
    }
    Ok(response::query(&result, Direction::Backward, false, started.elapsed()).into_response())
}

/// `query` may be empty: then all streams count.
pub(super) async fn detected_labels(State(engine): State<Engine>, params: Params) -> Result {
    let selector = params.selector()?.unwrap_or_default();
    let labels = engine
        .detected_labels(&selector, params.range(now_ns())?)
        .await?;
    let labels: Vec<_> = labels
        .iter()
        .map(|(label, cardinality)| json!({"label": label, "cardinality": cardinality}))
        .collect();
    Ok(Json(json!({ "detectedLabels": labels })).into_response())
}

pub(super) async fn detected_fields(State(engine): State<Engine>, params: Params) -> Result {
    let log = params.log_query()?;
    let range = params.range(now_ns())?;
    let limit = params.positive("limit", DETECTED_LIMIT)?;
    let fields = engine.detected_fields(&log, range, limit).await?;
    Ok(response::detected_fields(&fields, limit).into_response())
}

pub(super) async fn detected_field_values(
    State(engine): State<Engine>,
    Path(name): Path<String>,
    params: Params,
) -> Result {
    let log = params.log_query()?;
    let range = params.range(now_ns())?;
    let limit = params.positive("limit", DETECTED_LIMIT)?;
    let values = engine
        .detected_field_values(&name, &log, range, limit)
        .await?;
    Ok(Json(json!({ "values": values, "limit": limit })).into_response())
}

/// Computed per request from a sample of the lines; `query` may have a pipeline.
pub(super) async fn patterns(State(engine): State<Engine>, params: Params) -> Result {
    let log = params.log_query()?;
    let range = params.range(now_ns())?;
    let step = params.step(range, engine.limits.max_points)?;
    let patterns = engine.patterns(&log, range, step).await?;
    let data: Vec<_> = patterns
        .iter()
        .map(|p| json!({"pattern": p.pattern, "level": p.level, "samples": p.samples}))
        .collect();
    Ok(success(data).into_response())
}

/// Drilldown's feature switches.
pub(super) async fn drilldown_limits(State(engine): State<Engine>) -> Response {
    Json(json!({
        "limits": {
            "retention_period": "0s",
            "max_entries_limit_per_query": engine.limits.max_entries,
            "volume_enabled": true,
            "discover_log_levels": true,
        },
        "pattern_ingester_enabled": true,
        "version": LOKI_VERSION,
    }))
    .into_response()
}

pub(super) async fn buildinfo() -> Response {
    Json(json!({
        "version": LOKI_VERSION,
        "revision": concat!(env!("CARGO_PKG_NAME"), "-", env!("CARGO_PKG_VERSION")),
        "branch": "",
        "buildUser": "",
        "buildDate": "",
        "goVersion": "",
    }))
    .into_response()
}

pub(super) async fn format_query(params: Params) -> Result {
    Ok(success(params.query()?.to_string()).into_response())
}
