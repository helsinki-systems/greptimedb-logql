//! Times queries whose pipeline runs in Rust (the slow path) on a large dataset, with a fast
//! path query as control. Ignored by default; run it with
//! `scripts/with-greptime cargo test --release --test bench -- --ignored --nocapture`.
//! `BENCH_LINES` sets how many lines are pushed (default 500k).
#![cfg(test)] // lets the helpers unwrap like tests do

mod common;

use std::time::{Duration, Instant};

use common::{SEC, T0, config, limits, push};
use greptimedb_logql::{
    config::Limits,
    engine::{Direction, Engine, QueryParams, QueryResult, TimeRange, pipeline::Pipeline, sql},
    logql::{parse, parse_log_expr},
};
use serde_json::{Value, json};

const STREAMS: usize = 4;
/// Lines per push
const BATCH: usize = 10_000;
/// Lines are spread evenly over this much time from `T0`.
const SPAN_NS: i64 = 3 * 3600 * SEC;
/// Timed runs per query, after one warm-up
const RUNS: usize = 7;

const UA: &str = "Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0";
type Request = (&'static str, &'static str, &'static str, u16, &'static str);
/// `(level, method, path, status, msg)`. Only `latency_ms` varies between lines, so the parsed
/// labels make few series.
const REQUESTS: [Request; 6] = [
    ("info", "GET", "/api/v1/orders", 200, "request completed"),
    (
        "info",
        "GET",
        "/api/v1/products/search",
        200,
        "request completed",
    ),
    ("info", "POST", "/api/v1/orders", 201, "order created"),
    ("debug", "GET", "/healthz", 204, "health check ok"),
    (
        "info",
        "GET",
        "/api/v1/users/me",
        301,
        "redirecting to canonical path",
    ),
    (
        "warn",
        "GET",
        "/api/v1/products/item",
        404,
        "product not found in catalog",
    ),
];
/// Every 1000th line, so `status="500"` drops nearly everything.
const ERROR: Request = (
    "error",
    "POST",
    "/api/v1/orders",
    500,
    "upstream timed out while saving order",
);

/// A JSON line of 200 to 220 bytes.
fn line(i: usize) -> String {
    let (level, method, path, status, msg) = if i.is_multiple_of(1000) {
        ERROR
    } else {
        REQUESTS[i % REQUESTS.len()]
    };
    let latency = (i * 7919) % 2000;
    format!(
        r#"{{"level":"{level}","method":"{method}","path":"{path}","status":{status},"latency_ms":{latency},"user_agent":"{UA}","msg":"{msg}"}}"#
    )
}

/// Runs `q` once to warm up, then `RUNS` times. Returns the result size and the sorted times.
async fn time(engine: &Engine, q: &str, params: &QueryParams) -> (usize, Vec<Duration>) {
    let expr = parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
    let mut size = 0;
    let mut times = Vec::new();
    for run in 0..=RUNS {
        let started = Instant::now();
        let got = engine
            .query(&expr, params)
            .await
            .unwrap_or_else(|e| panic!("{q}: {e}"));
        if run > 0 {
            times.push(started.elapsed());
        }
        size = match got {
            QueryResult::Streams(lines) => lines.len(),
            QueryResult::Matrix(series) => series.len(),
            other => panic!("{q}: {other:?}"),
        };
    }
    assert!(size > 0, "{q}: empty result");
    times.sort();
    (size, times)
}

/// Where the slow path's time goes: one SQL query for all lines (GreptimeDB, HTTP and JSON
/// parsing), decoding the rows, and running `| json` on them.
async fn breakdown(engine: &Engine, range: TimeRange, n: usize) {
    let schema = engine.schema.get().await.unwrap();
    let sql = sql::select_lines(&schema, &[], range, Direction::Forward, n, 0);
    let log = parse_log_expr(r#"{app="bench"} | json"#).unwrap();
    let pipeline = Pipeline::new(&log.pipeline).unwrap();
    for _ in 0..2 {
        let started = Instant::now();
        let rows = engine.client.query(&sql).await.unwrap();
        let fetched = started.elapsed();
        let started = Instant::now();
        let mut lines = sql::decode_lines(&schema, rows).unwrap();
        let decoded = started.elapsed();
        let started = Instant::now();
        let kept = lines
            .iter_mut()
            .map(|l| pipeline.process(l))
            .filter(|&k| k)
            .count();
        let processed = started.elapsed();
        eprintln!(
            "{kept} lines: fetch {:.0} ms, decode {:.0} ms, | json {:.0} ms",
            ms(fetched),
            ms(decoded),
            ms(processed)
        );
    }
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "slow benchmark, see the top of the file"]
async fn slow_path() {
    let Some(cfg) = config("bench") else { return };
    let n: usize = std::env::var("BENCH_LINES").map_or(500_000, |v| v.parse().unwrap());
    let step_ns = SPAN_NS / i64::try_from(n).unwrap();

    let started = Instant::now();
    for start in (0..n).step_by(BATCH) {
        let end = (start + BATCH).min(n);
        let streams = (0..STREAMS)
            .map(|s| {
                let values: Vec<Value> = (start..end)
                    .filter(|i| i % STREAMS == s)
                    .map(|i| {
                        let ts = T0 + i64::try_from(i).unwrap() * step_ns;
                        json!([ts.to_string(), line(i)])
                    })
                    .collect();
                json!({"stream": {"app": "bench", "pod": format!("p{s}")}, "values": values})
            })
            .collect();
        push(&cfg, Value::Array(streams)).await;
    }
    eprintln!(
        "pushed {n} lines in {:.1}s",
        started.elapsed().as_secs_f64()
    );

    let engine = Engine::new(
        &cfg,
        Limits {
            max_scan_rows: usize::MAX,
            ..limits()
        },
    )
    .unwrap();
    // Range queries step every minute; the log query takes `limit` and `direction`.
    let params = QueryParams {
        start_ns: T0,
        end_ns: T0 + SPAN_NS,
        step: Duration::from_secs(60),
        limit: 1000,
        direction: Direction::Backward,
        instant: false,
    };
    let queries = [
        r#"{app="bench"} | json | status="500""#,
        r#"sum by (status) (count_over_time({app="bench"} | json [5m]))"#,
        r#"avg_over_time({app="bench"} | json | unwrap latency_ms [5m])"#,
        r#"sum(count_over_time({app="bench"}[5m]))"#,
    ];
    let range = TimeRange {
        start_ns: T0,
        end_ns: T0 + SPAN_NS,
    };
    breakdown(&engine, range, n).await;
    eprintln!("  best ms median ms   size  query");
    for q in queries {
        let (size, times) = time(&engine, q, &params).await;
        eprintln!(
            "{:>9.1} {:>9.1} {size:>6}  {q}",
            ms(times[0]),
            ms(times[RUNS / 2])
        );
    }
}
