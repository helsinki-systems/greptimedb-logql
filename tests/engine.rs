//! The engine against a real GreptimeDB. Run via `scripts/with-greptime cargo test`; without
//! `GREPTIME_URL` the tests skip.
#![cfg(test)] // lets the helpers unwrap like tests do
#![allow(clippy::too_many_lines)] // scenarios share one pushed dataset and read top to bottom

use std::time::Duration;

use greptime_logql::{
    config::{GreptimeConfig, Limits},
    engine::{
        Direction, Engine, QueryError, QueryParams, QueryResult, Sample, Series, Stats, TimeRange,
        line::Labels,
    },
    greptime::{Client, SchemaCache},
    logql::{parse, parse_log_expr, parse_selector},
};
use serde_json::{Value, json};

/// Start of a minute.
const T0: i64 = 1_699_999_980_000_000_000;
const SEC: i64 = 1_000_000_000;
const HOUR: TimeRange = TimeRange {
    start_ns: T0,
    end_ns: T0 + 3600 * SEC,
};

fn config(name: &str) -> Option<GreptimeConfig> {
    let Ok(url) = std::env::var("GREPTIME_URL") else {
        eprintln!("GREPTIME_URL not set, skipping");
        return None;
    };
    Some(GreptimeConfig {
        url: url.parse().unwrap(),
        database: "public".into(),
        table: format!("engine_{name}_{}", std::process::id()),
        line_column: "line".into(),
        username: None,
        password_file: None,
        timeout: Duration::from_secs(30),
        schema_refresh: Duration::from_secs(60),
    })
}

fn engine(cfg: &GreptimeConfig, limits: Limits) -> Engine {
    let client = Client::new(cfg).unwrap();
    Engine::new(
        client.clone(),
        SchemaCache::new(client, cfg.clone()),
        limits,
    )
}

async fn push(cfg: &GreptimeConfig, streams: Value) {
    let resp = reqwest::Client::new()
        .post(cfg.url.join("v1/loki/api/v1/push").unwrap())
        .header("X-Greptime-Log-Table-Name", &cfg.table)
        .json(&json!({ "streams": streams }))
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "push failed: {}",
        resp.text().await.unwrap()
    );
}

fn ts(offset_s: i64) -> String {
    (T0 + offset_s * SEC).to_string()
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// Services like Drilldown sees them: logfmt and json lines, structured metadata.
async fn drilldown(name: &str, limits: Limits) -> Option<Engine> {
    let cfg = config(name)?;
    push(
        &cfg,
        json!([
            {
                "stream": {"service_name": "api", "cluster": "prod"},
                "values": [
                    [ts(1), r#"ts=1 msg="request timeout foo" status=500 request_body=body1 latency=100ms level=error"#, {"pod": "p1"}],
                    [ts(2), r#"{"method":"GET","status":200,"latency":"50ms","request":{"path":"/a"}}"#, {"pod": "p2"}],
                    [ts(3), r#"ts=3 msg="all good" status=200 latency=300ms level=info"#, {"pod": "p1"}],
                    [ts(61), r#"{"method":"POST","status":500,"msg":"error saving"}"#, {"pod": "p1"}],
                    [ts(62), r#"ts=62 msg="slow" latency=1s level=warn"#],
                ]
            },
            {
                "stream": {"service_name": "api", "cluster": "dev"},
                "values": [[ts(5), r#"ts=5 msg="debug stuff" level=debug latency=10ms"#]]
            },
            {
                "stream": {"service_name": "web", "app": "x"},
                "values": [
                    [ts(10), "err: disk full"],
                    [ts(70), "all ok"],
                    [ts(71), "error again", {"level": "error"}],
                ]
            },
        ]),
    )
    .await;
    Some(engine(&cfg, limits))
}

fn range_params(start_s: i64, end_s: i64, step_s: u64) -> QueryParams {
    QueryParams {
        start_ns: T0 + start_s * SEC,
        end_ns: T0 + end_s * SEC,
        step: Duration::from_secs(step_s),
        limit: 100,
        direction: Direction::Backward,
        instant: false,
    }
}

fn instant_params(at_s: i64) -> QueryParams {
    QueryParams {
        start_ns: T0 + at_s * SEC,
        end_ns: T0 + at_s * SEC,
        instant: true,
        ..range_params(0, 0, 1)
    }
}

async fn query(engine: &Engine, q: &str, params: &QueryParams) -> Result<QueryResult, QueryError> {
    engine
        .query(&parse(q).unwrap_or_else(|e| panic!("{q}: {e}")), params)
        .await
}

/// `T0..T0+120s` every minute, as `(labels, [(seconds after T0, value)])`.
async fn minutes(engine: &Engine, q: &str) -> Vec<(Labels, Vec<(i64, f64)>)> {
    match query(engine, q, &range_params(0, 120, 60))
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
    {
        QueryResult::Matrix(series) => series
            .into_iter()
            .map(|s| {
                (
                    s.labels,
                    s.points
                        .into_iter()
                        .map(|(t, v)| ((t - T0) / SEC, v))
                        .collect(),
                )
            })
            .collect(),
        other => panic!("{q}: {other:?}"),
    }
}

async fn vector(engine: &Engine, q: &str, at_s: i64) -> Vec<(Labels, f64)> {
    match query(engine, q, &instant_params(at_s))
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
    {
        QueryResult::Vector(samples) => samples.into_iter().map(|s| (s.labels, s.value)).collect(),
        other => panic!("{q}: {other:?}"),
    }
}

/// Log lines of a log query, in result order across streams, with their stream labels.
async fn lines(
    engine: &Engine,
    q: &str,
    direction: Direction,
    limit: usize,
) -> Vec<(Labels, String)> {
    let params = QueryParams {
        direction,
        limit,
        ..range_params(0, 3600, 1)
    };
    let QueryResult::Streams(streams) = query(engine, q, &params)
        .await
        .unwrap_or_else(|e| panic!("{q}: {e}"))
    else {
        panic!("{q}: not streams")
    };
    let mut entries: Vec<_> = streams
        .into_iter()
        .flat_map(|s| {
            s.entries
                .into_iter()
                .map(move |e| (e.ts_ns, s.labels.clone(), e.line))
        })
        .collect();
    entries.sort_by_key(|e| {
        if direction == Direction::Forward {
            e.0
        } else {
            -e.0
        }
    });
    entries
        .into_iter()
        .map(|(_, labels, line)| (labels, line))
        .collect()
}

fn texts(lines: &[(Labels, String)]) -> Vec<&str> {
    lines.iter().map(|(_, l)| l.as_str()).collect()
}

#[tokio::test]
async fn drilldown_queries() {
    let Some(e) = drilldown("drilldown", Limits::default()).await else {
        return;
    };
    let level = |l: &str| labels(&[("detected_level", l)]);

    let got = minutes(
        &e,
        r#"sum by (detected_level) (count_over_time({ service_name="api", cluster="prod" } [1m]))"#,
    )
    .await;
    assert_eq!(
        got,
        [
            (level("error"), vec![(60, 1.0), (120, 1.0)]),
            (level("info"), vec![(60, 1.0)]),
            (level("unknown"), vec![(60, 1.0)]),
            (level("warn"), vec![(120, 1.0)]),
        ]
    );
    let got = minutes(
        &e,
        r#"sum(count_over_time({service_name="api"} [1m])) by (detected_level)"#,
    )
    .await;
    assert_eq!(got.len(), 5);
    assert_eq!(got[0], (level("debug"), vec![(60, 1.0)]));

    let got = minutes(
        &e,
        r#"sum(count_over_time({service_name="api" ,cluster != ""} [1m])) by (cluster)"#,
    )
    .await;
    assert_eq!(
        got,
        [
            (labels(&[("cluster", "dev")]), vec![(60, 1.0)]),
            (labels(&[("cluster", "prod")]), vec![(60, 3.0), (120, 2.0)]),
        ]
    );

    // Structured metadata: filtered and grouped in SQL.
    let got = minutes(
        &e,
        r#"sum by (pod) (count_over_time({service_name="api"} | pod!="" [1m]))"#,
    )
    .await;
    assert_eq!(
        got,
        [
            (labels(&[("pod", "p1")]), vec![(60, 2.0), (120, 1.0)]),
            (labels(&[("pod", "p2")]), vec![(60, 1.0)]),
        ]
    );

    let got = minutes(
        &e,
        r#"sum by (method) (count_over_time({service_name="api"} | json method="[\"method\"]" | drop __error__, __error_details__ | method!="" [1m]))"#,
    )
    .await;
    assert_eq!(
        got,
        [
            (labels(&[("method", "GET")]), vec![(60, 1.0)]),
            (labels(&[("method", "POST")]), vec![(120, 1.0)])
        ]
    );

    let got = minutes(&e, r#"avg_over_time({service_name="api"} | logfmt | unwrap duration(latency) | __error__="" [1m]) by ()"#).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].0, Labels::new());
    assert!(
        (got[0].1[0].1 - 0.41 / 3.0).abs() < 1e-9 && got[0].1[1] == (120, 1.0),
        "{got:?}"
    );

    let got = vector(
        &e,
        r#"sum by (level) (count_over_time({service_name="api"} | logfmt | keep level [3600s]))"#,
        3600,
    )
    .await;
    assert_eq!(
        got,
        [
            (Labels::new(), 2.0),
            (labels(&[("level", "debug")]), 1.0),
            (labels(&[("level", "error")]), 1.0),
            (labels(&[("level", "info")]), 1.0),
            (labels(&[("level", "warn")]), 1.0),
        ]
    );

    // Explore's log volume; `level` is structured metadata here.
    let got = minutes(&e, r#"sum by (level, detected_level) (count_over_time({app="x"} |= "err" | drop __error__ [1m]))"#).await;
    assert_eq!(
        got,
        [
            (level("error"), vec![(60, 1.0)]),
            (
                labels(&[("detected_level", "error"), ("level", "error")]),
                vec![(120, 1.0)]
            ),
        ]
    );

    assert_eq!(
        vector(
            &e,
            r#"sum(count_over_time({service_name="api"} [3600s]))"#,
            3600
        )
        .await,
        [(Labels::new(), 6.0)]
    );

    let got = lines(
        &e,
        "{service_name=`api` } | detected_level=`error` or detected_level=``",
        Direction::Backward,
        100,
    )
    .await;
    assert_eq!(got.len(), 2);
    assert_eq!(
        got[0].1,
        r#"{"method":"POST","status":500,"msg":"error saving"}"#
    );
    assert!(got[1].1.starts_with("ts=1 "));

    let q = r#"{service_name="api"} | detected_level="error" | pod="p1" |> "ts=<_> msg=<_>" |= "timeout" |~ "(?i)foo" | json | logfmt | drop __error__, __error_details__ | status="500" | line_format "{{.request_body}}""#;
    let got = lines(&e, q, Direction::Backward, 100).await;
    assert_eq!(
        got,
        [(
            labels(&[("cluster", "prod"), ("service_name", "api")]),
            "body1".to_owned()
        )]
    );
}

#[tokio::test]
async fn log_queries() {
    let Some(e) = drilldown("logs", Limits::default()).await else {
        return;
    };
    let prod = labels(&[("cluster", "prod"), ("service_name", "api")]);
    let dev = labels(&[("cluster", "dev"), ("service_name", "api")]);

    let got = lines(&e, r#"{service_name="api"}"#, Direction::Forward, 4).await;
    assert_eq!(
        got.iter().map(|(l, _)| l.clone()).collect::<Vec<_>>(),
        [prod.clone(), prod.clone(), prod.clone(), dev]
    );
    let got = lines(&e, r#"{service_name="api"}"#, Direction::Backward, 2).await;
    assert_eq!(
        texts(&got),
        [
            r#"ts=62 msg="slow" latency=1s level=warn"#,
            r#"{"method":"POST","status":500,"msg":"error saving"}"#
        ]
    );
    assert_eq!(lines(&e, "{}", Direction::Forward, 100).await.len(), 9);

    // Stages in Rust, with the limit counting kept lines.
    let got = lines(
        &e,
        r#"{service_name="api"} | json | status >= 500"#,
        Direction::Backward,
        100,
    )
    .await;
    assert_eq!(
        texts(&got),
        [r#"{"method":"POST","status":500,"msg":"error saving"}"#]
    );
    let got = lines(
        &e,
        r#"{service_name="api"} | logfmt | level=~"info|debug" | line_format "{{.msg}}""#,
        Direction::Forward,
        100,
    )
    .await;
    assert_eq!(texts(&got), ["all good", "debug stuff"]);
    let got = lines(
        &e,
        r#"{service_name="api"} | pattern "ts=<ts> msg=<_>" | ts > 2"#,
        Direction::Backward,
        2,
    )
    .await;
    assert_eq!(got.len(), 2);
    assert!(
        got[0].1.starts_with("ts=62 ") && got[1].1.starts_with("ts=5 "),
        "{got:?}"
    );

    // Entries carry structured metadata and parsed labels apart from the stream labels.
    let params = QueryParams {
        limit: 1,
        ..range_params(0, 2, 1)
    };
    let QueryResult::Streams(streams) = query(&e, r#"{cluster="prod"} | logfmt"#, &params)
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(streams.len(), 1);
    let entry = &streams[0].entries[0];
    assert_eq!((entry.ts_ns, streams[0].labels.clone()), (T0 + SEC, prod));
    assert_eq!(
        entry.metadata,
        labels(&[("detected_level", "error"), ("pod", "p1")])
    );
    assert_eq!(entry.parsed["request_body"], "body1");
    // End is exclusive.
    let params = QueryParams {
        limit: 100,
        direction: Direction::Forward,
        ..range_params(1, 3, 1)
    };
    let QueryResult::Streams(streams) = query(&e, r#"{cluster="prod"}"#, &params).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(streams[0].entries.len(), 2);

    assert!(matches!(
        query(&e, r#"{service_name=~"("}"#, &params).await,
        Err(QueryError::BadRequest(_))
    ));
}

#[tokio::test]
async fn parsed_labels_fill_empty_label_columns() {
    let Some(cfg) = config("parsed") else { return };
    // `level` is a column because of `app="y"`; for `app="x"` it is empty and comes from the line.
    push(
        &cfg,
        json!([
            {"stream": {"app": "x"}, "values": [
                [ts(1), r#"{"level":"error","msg":"a"}"#],
                [ts(2), "level=error msg=c"],
            ]},
            {"stream": {"app": "y", "level": "info"}, "values": [[ts(3), r#"{"level":"error"}"#]]},
        ]),
    )
    .await;
    let e = engine(&cfg, Limits::default());
    let got = |q: &'static str| {
        let e = e.clone();
        async move { lines(&e, q, Direction::Forward, 100).await }
    };
    assert_eq!(
        texts(&got(r#"{app="x"} | json | level="error""#).await),
        [r#"{"level":"error","msg":"a"}"#]
    );
    assert_eq!(
        texts(&got(r#"{app="x"} | logfmt | level="error""#).await),
        ["level=error msg=c"]
    );
    assert_eq!(
        texts(&got(r#"{app="x"} | json | level="""#).await),
        ["level=error msg=c"]
    );
    // The stream label wins over the parsed one (which becomes `level_extracted`).
    assert_eq!(
        texts(&got(r#"{app=~"x|y"} | json | level="info""#).await),
        [r#"{"level":"error"}"#]
    );
    assert_eq!(
        vector(
            &e,
            r#"sum(count_over_time({app="x"} | json | level="error" [1h]))"#,
            3600
        )
        .await,
        [(Labels::new(), 1.0)]
    );
}

#[tokio::test]
async fn pages_through_many_lines() {
    let Some(cfg) = config("pages") else { return };
    let values = |odd: i64| -> Vec<Value> {
        (0..6000)
            .map(|i| {
                json!([
                    (T0 + (2 * i + odd) * 1000).to_string(),
                    format!("line {}", 2 * i + odd)
                ])
            })
            .collect()
    };
    push(&cfg, json!([{"stream": {"job": "a"}, "values": values(0)}, {"stream": {"job": "b"}, "values": values(1)}])).await;
    let e = engine(
        &cfg,
        Limits {
            max_entries: 20_000,
            ..Limits::default()
        },
    );
    for direction in [Direction::Forward, Direction::Backward] {
        // `decolorize` runs in Rust, so lines come in pages.
        let got = lines(&e, "{} | decolorize", direction, 20_000).await;
        let mut want: Vec<String> = (0..12_000).map(|i| format!("line {i}")).collect();
        if direction == Direction::Backward {
            want.reverse();
        }
        assert_eq!(got.into_iter().map(|(_, l)| l).collect::<Vec<_>>(), want);
    }
}

#[tokio::test]
async fn fast_and_slow_paths_agree() {
    let Some(e) = drilldown("paths", Limits::default()).await else {
        return;
    };
    // `{P}` becomes nothing (SQL does everything) or `| decolorize` (lines go through Rust).
    let queries = [
        r#"count_over_time({service_name="api"}{P}[1m])"#,
        r#"sum by (detected_level) (count_over_time({service_name="api"}{P}[1m]))"#,
        r#"sum by (pod) (rate({service_name="api"} | pod!=""{P}[1m]))"#,
        r#"bytes_over_time({service_name=~".+"}{P}[1m])"#,
        r#"sum without (pod) (bytes_rate({service_name=~".+"}{P}[2m]))"#,
        r#"count_over_time({app="x"}{P}[90s] offset 30s)"#,
        r#"absent_over_time({service_name="api", cluster="dev"}{P}[1m])"#,
        r"sum(count_over_time({}{P}[1m])) / sum(count_over_time({}{P}[2m]))",
    ];
    for q in queries {
        let fast = q.replace("{P}", "");
        let slow = q.replace("{P}", " | decolorize");
        let (fast_range, slow_range) = (minutes(&e, &fast).await, minutes(&e, &slow).await);
        assert!(!fast_range.is_empty(), "{fast}");
        assert_eq!(fast_range, slow_range, "{fast}");
        for at in [60, 61, 90] {
            assert_eq!(
                vector(&e, &fast, at).await,
                vector(&e, &slow, at).await,
                "{fast} at {at}s"
            );
        }
    }
    // Series carry stream labels, structured metadata and detected_level, like Loki 3.
    let got = minutes(&e, r#"count_over_time({cluster="prod"}[1m])"#).await;
    assert_eq!(
        got[0].0,
        labels(&[
            ("cluster", "prod"),
            ("detected_level", "error"),
            ("pod", "p1"),
            ("service_name", "api")
        ])
    );
    // Instant results equal the matching range point.
    let at_60: Vec<_> = got
        .iter()
        .filter_map(|(l, p)| p.iter().find(|p| p.0 == 60).map(|p| (l.clone(), p.1)))
        .collect();
    assert_eq!(
        vector(&e, r#"count_over_time({cluster="prod"}[1m])"#, 60).await,
        at_60
    );
}

#[tokio::test]
async fn unaligned_steps_on_second_table() {
    let Some(cfg) = config("seconds") else { return };
    let client = Client::new(&cfg).unwrap();
    let table = format!("\"{}\"", cfg.table);
    client
        .query(&format!(
            r#"CREATE TABLE {table} ("ts" TIMESTAMP(0) TIME INDEX, "line" STRING, "host" STRING, PRIMARY KEY ("host"))"#
        ))
        .await
        .unwrap();
    let s = |offset: i64| T0 / SEC + offset;
    client
        .query(&format!(
            "INSERT INTO {table} VALUES ({}, 'a', 'h'), ({}, 'b', 'h'), ({}, 'c', 'h')",
            s(1),
            s(61),
            s(150)
        ))
        .await
        .unwrap();
    let e = engine(&cfg, Limits::default());
    // Evaluated at 60s, 120.5s and 181s: windows (0, 60], (60.5, 120.5], (121, 181].
    let params = QueryParams {
        step: Duration::from_millis(60_500),
        ..range_params(60, 181, 1)
    };
    for q in [
        r#"count_over_time({host="h"}[1m])"#,
        r#"count_over_time({host="h"} | decolorize [1m])"#,
    ] {
        let Ok(QueryResult::Matrix(series)) = query(&e, q, &params).await else {
            panic!("{q}")
        };
        let values: Vec<f64> = series[0].points.iter().map(|p| p.1).collect();
        assert_eq!(values, [1.0, 1.0, 1.0], "{q}");
    }
}

#[tokio::test]
async fn metric_operations() {
    let Some(e) = drilldown("metric", Limits::default()).await else {
        return;
    };
    let latency = r#"{service_name="api"} | logfmt | unwrap duration(latency) | __error__="""#;
    let got = vector(
        &e,
        &format!("max_over_time({latency} [1h]) by (cluster)"),
        3600,
    )
    .await;
    assert_eq!(
        got,
        [
            (labels(&[("cluster", "dev")]), 0.01),
            (labels(&[("cluster", "prod")]), 1.0)
        ]
    );
    let got = vector(&e, &format!("sum(sum_over_time({latency} [1h]))"), 3600).await;
    assert!((got[0].1 - 1.41).abs() < 1e-9, "{got:?}");
    let got = vector(
        &e,
        &format!("quantile_over_time(0.5, {latency} [1h]) by (cluster)"),
        3600,
    )
    .await;
    assert_eq!(got[1], (labels(&[("cluster", "prod")]), 0.3));

    let got = vector(
        &e,
        r"topk(1, sum by (service_name) (count_over_time({}[1h]))) > bool 3",
        3600,
    )
    .await;
    assert_eq!(got, [(labels(&[("service_name", "api")]), 1.0)]);
    let got =
        vector(&e, r#"sum by (cluster) (count_over_time({service_name="api"}[1h])) / ignoring (cluster) group_left sum(count_over_time({service_name="api"}[1h]))"#, 3600)
            .await;
    assert_eq!(
        got,
        [
            (labels(&[("cluster", "dev")]), 1.0 / 6.0),
            (labels(&[("cluster", "prod")]), 5.0 / 6.0)
        ]
    );
    let got = vector(&e, r#"label_replace(sum by (cluster) (count_over_time({service_name="api"}[1h])), "env", "$1", "cluster", "(p.*)")"#, 3600).await;
    assert_eq!(got[1].0, labels(&[("cluster", "prod"), ("env", "prod")]));

    // Errors fail metric queries unless the query drops them or groups them away (like Loki).
    let err = query(
        &e,
        r#"count_over_time({service_name="api"} | json [1h])"#,
        &instant_params(3600),
    )
    .await;
    assert!(
        matches!(&err, Err(QueryError::BadRequest(m)) if m.contains("JSONParserErr")),
        "{err:?}"
    );
    assert_eq!(
        vector(
            &e,
            r#"sum(count_over_time({service_name="api"} | json [1h]))"#,
            3600
        )
        .await,
        [(Labels::new(), 6.0)]
    );
    let got = vector(
        &e,
        r#"count(count_over_time({service_name="api"} | json | __error__!="" [1h]))"#,
        3600,
    )
    .await;
    assert_eq!(got, [(Labels::new(), 4.0)]);
}

#[tokio::test]
async fn limits() {
    let tight = Limits {
        max_scan_rows: 3,
        max_series: 2,
        max_points: 10,
        max_entries: 2,
        ..Limits::default()
    };
    let Some(e) = drilldown("limits", tight).await else {
        return;
    };
    // The fast path doesn't scan rows.
    assert_eq!(
        vector(&e, r"sum(count_over_time({}[1h]))", 3600).await,
        [(Labels::new(), 9.0)]
    );
    let slow = query(
        &e,
        r"sum(count_over_time({} | decolorize [1h]))",
        &instant_params(3600),
    )
    .await;
    assert!(matches!(slow, Err(QueryError::Limit(_))), "{slow:?}");
    let series = query(&e, r"count_over_time({}[1h])", &instant_params(3600)).await;
    assert!(matches!(series, Err(QueryError::Limit(_))), "{series:?}");
    let points = query(
        &e,
        r"sum(count_over_time({}[1m]))",
        &range_params(0, 600, 60),
    )
    .await;
    assert!(matches!(points, Err(QueryError::Limit(_))), "{points:?}");
    // Log queries cap the limit at max_entries and return partial results at max_scan_rows.
    assert_eq!(lines(&e, "{}", Direction::Forward, 100).await.len(), 2);
    assert_eq!(
        lines(&e, r#"{} |> "zzz<_>""#, Direction::Forward, 100)
            .await
            .len(),
        0
    );
}

#[tokio::test]
async fn health_check_and_missing_table() {
    let Some(cfg) = config("missing") else { return };
    let e = engine(&cfg, Limits::default());
    let health = QueryParams {
        start_ns: 4_000_000_000 * SEC,
        end_ns: 4_000_000_000 * SEC,
        ..instant_params(0)
    };
    assert_eq!(
        query(&e, "vector(1)+vector(1)", &health).await.unwrap(),
        QueryResult::Vector(vec![Sample {
            labels: Labels::new(),
            ts_ns: 4_000_000_000 * SEC,
            value: 2.0
        }])
    );
    assert_eq!(
        query(&e, "1 + 1", &health).await.unwrap(),
        QueryResult::Scalar {
            ts_ns: 4_000_000_000 * SEC,
            value: 2.0
        }
    );

    // Nothing pushed yet: empty results, not errors.
    assert_eq!(
        query(&e, r#"{job="a"}"#, &range_params(0, 60, 1))
            .await
            .unwrap(),
        QueryResult::Streams(vec![])
    );
    assert_eq!(minutes(&e, r#"rate({job="a"}[1m])"#).await, []);
    assert_eq!(
        minutes(&e, r#"absent_over_time({job="a"}[1m])"#).await,
        [(
            labels(&[("job", "a")]),
            vec![(0, 1.0), (60, 1.0), (120, 1.0)]
        )]
    );
    let all = parse_selector("{}").unwrap();
    assert_eq!(e.labels(None, HOUR).await.unwrap(), Vec::<String>::new());
    assert_eq!(
        e.label_values("job", None, HOUR).await.unwrap(),
        Vec::<String>::new()
    );
    assert_eq!(
        e.series(std::slice::from_ref(&all), HOUR).await.unwrap(),
        Vec::<Labels>::new()
    );
    assert_eq!(e.stats(&all, HOUR).await.unwrap(), Stats::default());
    assert_eq!(e.volume(&all, HOUR, 10).await.unwrap(), []);
    assert_eq!(e.detected_labels(&all, HOUR).await.unwrap(), []);
    let log = parse_log_expr("{}").unwrap();
    assert_eq!(e.detected_fields(&log, HOUR, 10).await.unwrap(), []);
    assert_eq!(
        e.detected_field_values("x", &log, HOUR, 10).await.unwrap(),
        Vec::<String>::new()
    );

    // Invalid queries fail before the table is looked up.
    for q in [
        r#"{job=~"("}"#,
        r#"{job="a"} |~ "(""#,
        r#"{job="a"} | x=~"(""#,
        r#"rate({job="a"} | line_format "{{" [1m])"#,
        r#"label_replace(vector(1), "a", "$1", "b", "(")"#,
    ] {
        let got = query(&e, q, &range_params(0, 60, 1)).await;
        assert!(
            matches!(got, Err(QueryError::BadRequest(_))),
            "{q}: {got:?}"
        );
    }
    let bad = parse_selector(r#"{job=~"("}"#).unwrap();
    assert!(matches!(
        e.labels(Some(&bad), HOUR).await,
        Err(QueryError::BadRequest(_))
    ));
}

#[tokio::test]
async fn metadata() {
    let Some(e) = drilldown("metadata", Limits::default()).await else {
        return;
    };
    let sel = |s: &str| parse_selector(s).unwrap();

    assert_eq!(
        e.labels(None, HOUR).await.unwrap(),
        ["app", "cluster", "service_name"]
    );
    assert_eq!(
        e.labels(Some(&sel(r#"{app="x"}"#)), HOUR).await.unwrap(),
        ["app", "service_name"]
    );
    assert_eq!(
        e.label_values("service_name", None, HOUR).await.unwrap(),
        ["api", "web"]
    );
    assert_eq!(
        e.label_values("detected_level", Some(&sel(r#"{app="x"}"#)), HOUR)
            .await
            .unwrap(),
        ["error", "unknown"]
    );
    assert_eq!(
        e.label_values("__stream_shard__", None, HOUR)
            .await
            .unwrap(),
        Vec::<String>::new()
    );
    assert!(matches!(
        e.labels(Some(&sel(r#"{app=~"("}"#)), HOUR).await,
        Err(QueryError::BadRequest(_))
    ));

    let series = e
        .series(
            &[sel(r#"{service_name="api"}"#), sel(r#"{cluster="prod"}"#)],
            HOUR,
        )
        .await
        .unwrap();
    assert_eq!(
        series,
        [
            labels(&[("cluster", "dev"), ("service_name", "api")]),
            labels(&[("cluster", "prod"), ("service_name", "api")]),
        ]
    );

    let api = e
        .stats(&sel(r#"{service_name="api"}"#), HOUR)
        .await
        .unwrap();
    assert_eq!((api.streams, api.entries), (2, 6));
    let web = e
        .stats(&sel(r#"{service_name="web"}"#), HOUR)
        .await
        .unwrap();
    assert_eq!(
        e.volume(&sel(r#"{service_name=~".+"}"#), HOUR, 10)
            .await
            .unwrap(),
        [
            (labels(&[("service_name", "api")]), api.bytes),
            (labels(&[("service_name", "web")]), web.bytes),
        ]
    );
    assert_eq!(
        e.volume(&sel(r#"{service_name=~".+"}"#), HOUR, 1)
            .await
            .unwrap()
            .len(),
        1
    );

    let detected = e.detected_labels(&[], HOUR).await.unwrap();
    assert_eq!(
        detected,
        [
            ("app".to_owned(), 1),
            ("cluster".to_owned(), 2),
            ("service_name".to_owned(), 2)
        ]
    );

    let log = |q: &str| parse_log_expr(q).unwrap();
    let fields = e
        .detected_fields(&log(r#"{service_name="api"}"#), HOUR, 100)
        .await
        .unwrap();
    let field = |name: &str| {
        fields
            .iter()
            .find(|f| f.label == name)
            .unwrap_or_else(|| panic!("{name}: {fields:?}"))
    };
    let status = field("status");
    assert_eq!(
        (
            status.field_type,
            status.cardinality,
            status.parsers.clone()
        ),
        ("int", 2, vec!["json", "logfmt"])
    );
    assert_eq!(
        (field("pod").cardinality, field("pod").parsers.is_empty()),
        (2, true)
    );
    assert_eq!(field("request_path").json_path, ["request", "path"]);
    assert_eq!(field("latency").field_type, "duration");
    assert_eq!(
        e.detected_fields(&log(r#"{service_name="api"}"#), HOUR, 2)
            .await
            .unwrap()
            .len(),
        2
    );
    // The query's own pipeline runs first.
    let fields = e
        .detected_fields(
            &log(r#"{service_name="api"} | logfmt | level="info""#),
            HOUR,
            100,
        )
        .await
        .unwrap();
    assert_eq!(
        fields
            .iter()
            .find(|f| f.label == "msg")
            .map(|f| f.cardinality),
        Some(1)
    );

    let values = e
        .detected_field_values("status", &log(r#"{service_name="api"}"#), HOUR, 100)
        .await
        .unwrap();
    assert_eq!(values, ["200", "500"]);
    assert_eq!(
        e.detected_field_values("pod", &log(r#"{service_name="api"}"#), HOUR, 1)
            .await
            .unwrap(),
        ["p1"]
    );
}

/// Every query `docs/grafana-loki-api.md` lists parses and runs.
#[tokio::test]
async fn documented_queries_run() {
    let Some(e) = drilldown("docs", Limits::default()).await else {
        return;
    };
    let docs = include_str!("../docs/grafana-loki-api.md");
    let section = docs
        .split("- Queries it sends")
        .nth(1)
        .unwrap()
        .split("\n- ")
        .next()
        .unwrap();
    let queries: Vec<String> = section
        .lines()
        .filter_map(|l| l.trim().strip_prefix("- "))
        .flat_map(|l| l.split(", instant "))
        .map(|q| {
            let q = q.trim().trim_start_matches("Explore volume: ");
            let q = q.strip_suffix(" (structured metadata)").unwrap_or(q);
            let q = if q.starts_with("``") {
                &q[2..q.len() - 2]
            } else {
                q.trim_matches('`')
            };
            q.trim()
                .replace("<base>", r#"{service_name="api"} | logfmt"#)
        })
        .collect();
    assert_eq!(queries.len(), 11, "{queries:#?}");
    for q in &queries {
        let params = range_params(0, 120, 60);
        let result = query(&e, q, &params)
            .await
            .unwrap_or_else(|err| panic!("{q}: {err}"));
        let empty = match result {
            QueryResult::Streams(s) => s.is_empty(),
            QueryResult::Matrix(s) => s.iter().all(|s: &Series| s.points.is_empty()),
            other => panic!("{q}: {other:?}"),
        };
        assert!(!empty, "{q}");
    }
}
