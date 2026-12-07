//! The Loki API end to end against a real GreptimeDB, the way Grafana calls it. Run via
//! `scripts/with-greptime cargo test`; without `GREPTIME_URL` the tests skip.
#![cfg(test)] // lets the helpers unwrap like tests do

use std::time::Duration;

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use greptime_logql::{
    api,
    config::{GreptimeConfig, Limits},
    engine::Engine,
    greptime::{Client, SchemaCache},
};
use http_body_util::BodyExt as _;
use serde_json::{Value, json};
use tower::ServiceExt as _;

/// Start of a minute, so 60s buckets start here: 2023-11-14T22:13:00Z.
const T0_S: i64 = 1_699_999_980;
const SEC: i64 = 1_000_000_000;
const T0: i64 = T0_S * SEC;

fn ts(offset_s: i64) -> String {
    (T0 + offset_s * SEC).to_string()
}

/// A router over a fresh table holding two services' logs, or `None` without `GREPTIME_URL`.
async fn app(name: &str) -> Option<Router> {
    let Ok(url) = std::env::var("GREPTIME_URL") else {
        eprintln!("GREPTIME_URL not set, skipping");
        return None;
    };
    let cfg = GreptimeConfig {
        url: url.parse().unwrap(),
        database: "public".into(),
        table: format!("api_{name}_{}", std::process::id()),
        line_column: "line".into(),
        username: None,
        password_file: None,
        timeout: Duration::from_secs(30),
        schema_refresh: Duration::from_secs(60),
    };
    let streams = json!([
        {
            "stream": {"service_name": "api", "cluster": "prod", "job": "api"},
            "values": [
                [ts(1), "level=info method=GET status=200 duration=15ms", {"trace_id": "t1"}],
                [ts(2), "level=error method=POST status=500 duration=1.5s"],
                [ts(61), "level=info method=GET status=200 duration=3ms"],
            ]
        },
        {
            "stream": {"service_name": "web", "cluster": "dev", "job": "web"},
            "values": [
                [ts(3), r#"{"request":{"method":"GET"},"msg":"hello"}"#],
                [ts(70), r#"{"request":{"method":"PUT"},"msg":"bye"}"#],
            ]
        },
    ]);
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

    let client = Client::new(&cfg).unwrap();
    Some(api::router(Engine::new(
        client.clone(),
        SchemaCache::new(client, cfg),
        Limits::default(),
    )))
}

/// GETs `/loki/api/v1/<path>`; `query` is URL-encoded here. Asserts 200 and returns the JSON.
async fn get(app: &Router, path: &str, params: &[(&str, &str)], categorize: bool) -> Value {
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params)
        .finish();
    let mut req = Request::get(format!("/loki/api/v1/{path}?{query}"));
    if categorize {
        req = req.header("X-Loki-Response-Encoding-Flags", "categorize-labels");
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(body.to_vec()).unwrap();
    assert_eq!(status, StatusCode::OK, "{path}?{query}: {body}");
    serde_json::from_str(&body).unwrap()
}

fn range(start_s: i64, end_s: i64) -> [(&'static str, String); 2] {
    [("start", ts(start_s)), ("end", ts(end_s))]
}

/// `params` plus `start`/`end` covering all test data.
fn all_time<'a>(
    params: &[(&'a str, &'a str)],
    times: &'a [(&'static str, String); 2],
) -> Vec<(&'a str, &'a str)> {
    params
        .iter()
        .copied()
        .chain(times.iter().map(|(k, v)| (*k, v.as_str())))
        .collect()
}

fn sorted_by_metric(result: &Value) -> Vec<Value> {
    let mut items = result.as_array().unwrap().clone();
    items.sort_by_key(|s| s["metric"].to_string());
    items
}

#[tokio::test]
async fn health_check() {
    let Some(app) = app("health").await else {
        return;
    };
    let body = get(
        &app,
        "query",
        &[("query", "vector(1)+vector(1)"), ("time", "4000000000")],
        true,
    )
    .await;
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["resultType"], "vector");
    // 10 digits are seconds.
    assert_eq!(
        body["data"]["result"],
        json!([{"metric": {}, "value": [4_000_000_000_i64, "2"]}])
    );
}

#[tokio::test]
async fn log_queries() {
    let Some(app) = app("logs").await else { return };
    let times = range(0, 3600);

    // Grafana's way: categorized labels, newest first, limited across streams.
    let params = all_time(
        &[("query", r#"{cluster=~"prod|dev"}"#), ("limit", "2")],
        &times,
    );
    let body = get(&app, "query_range", &params, true).await;
    assert_eq!(body["data"]["encodingFlags"], json!(["categorize-labels"]));
    assert_eq!(body["data"]["resultType"], "streams");
    let mut result = body["data"]["result"].as_array().unwrap().clone();
    result.sort_by_key(|s| s["stream"]["job"].to_string());
    assert_eq!(
        result,
        [
            json!({"stream": {"cluster": "prod", "job": "api", "service_name": "api"}, "values": [
                [ts(61), "level=info method=GET status=200 duration=3ms", {"structuredMetadata": {"detected_level": "info"}}],
            ]}),
            json!({"stream": {"cluster": "dev", "job": "web", "service_name": "web"}, "values": [
                [ts(70), r#"{"request":{"method":"PUT"},"msg":"bye"}"#, {"structuredMetadata": {"detected_level": "unknown"}}],
            ]}),
        ]
    );

    // Parsed labels are categorized too.
    let params = all_time(
        &[("query", r#"{service_name="api"} | logfmt | status >= 500"#)],
        &times,
    );
    let body = get(&app, "query_range", &params, true).await;
    assert_eq!(
        body["data"]["result"],
        json!([
            {"stream": {"cluster": "prod", "job": "api", "service_name": "api"}, "values": [
                [ts(2), "level=error method=POST status=500 duration=1.5s", {
                    "structuredMetadata": {"detected_level": "error"},
                    "parsed": {"duration": "1.5s", "level": "error", "method": "POST", "status": "500"},
                }],
            ]},
        ])
    );

    // Without the flag all labels are stream labels; the end is exclusive.
    let (start, end) = (ts(0), ts(61));
    let params = [
        ("query", r#"{service_name="api"} | logfmt | method="GET""#),
        ("start", start.as_str()),
        ("end", end.as_str()),
        ("direction", "FORWARD"),
    ];
    let body = get(&app, "query_range", &params, false).await;
    assert_eq!(body["data"].get("encodingFlags"), None);
    assert_eq!(
        body["data"]["result"],
        json!([
            {
                "stream": {
                    "cluster": "prod", "job": "api", "service_name": "api", "detected_level": "info", "trace_id": "t1",
                    "duration": "15ms", "level": "info", "method": "GET", "status": "200",
                },
                "values": [[ts(1), "level=info method=GET status=200 duration=15ms"]],
            },
        ])
    );
}

#[tokio::test]
async fn metric_queries() {
    let Some(app) = app("metrics").await else {
        return;
    };
    let times = range(0, 120);
    let query = r#"sum by (service_name) (count_over_time({job=~".+"} [1m]))"#;
    let params = all_time(&[("query", query), ("step", "60000ms")], &times);
    let body = get(&app, "query_range", &params, true).await;
    assert_eq!(body["data"]["resultType"], "matrix");
    assert_eq!(
        sorted_by_metric(&body["data"]["result"]),
        [
            json!({"metric": {"service_name": "api"}, "values": [[T0_S + 60, "2"], [T0_S + 120, "1"]]}),
            json!({"metric": {"service_name": "web"}, "values": [[T0_S + 60, "1"], [T0_S + 120, "1"]]}),
        ]
    );

    let time = ts(120);
    let params = [
        (
            "query",
            r#"sum(count_over_time({service_name="api"} [3600s]))"#,
        ),
        ("time", time.as_str()),
    ];
    let body = get(&app, "query", &params, true).await;
    assert_eq!(
        body["data"]["result"],
        json!([{"metric": {}, "value": [T0_S + 120, "3"]}])
    );
}

#[tokio::test]
async fn labels_and_series() {
    let Some(app) = app("labels").await else {
        return;
    };
    let times = range(0, 3600);
    let body = get(&app, "labels", &all_time(&[], &times), false).await;
    assert_eq!(
        body,
        json!({"status": "success", "data": ["cluster", "job", "service_name"]})
    );

    let body = get(&app, "label/job/values", &all_time(&[], &times), false).await;
    assert_eq!(body, json!({"status": "success", "data": ["api", "web"]}));
    let params = all_time(&[("query", r#"{cluster="prod"}"#)], &times);
    let body = get(&app, "label/service_name/values", &params, false).await;
    assert_eq!(body, json!({"status": "success", "data": ["api"]}));

    let params = all_time(
        &[
            ("match[]", r#"{job="web"}"#),
            ("match[]", r#"{job="nope"}"#),
        ],
        &times,
    );
    let body = get(&app, "series", &params, false).await;
    assert_eq!(
        body,
        json!({"status": "success", "data": [{"cluster": "dev", "job": "web", "service_name": "web"}]})
    );

    let params = all_time(&[("query", r#"{job=~".+"}"#)], &times);
    let body = get(&app, "index/stats", &params, false).await;
    let bytes = [46, 48, 45, 42, 40];
    assert_eq!(
        body,
        json!({"streams": 2, "chunks": 2, "entries": 5, "bytes": bytes.iter().sum::<i64>()})
    );
}

#[tokio::test]
async fn volume() {
    let Some(app) = app("volume").await else {
        return;
    };
    // Drilldown sends ISO timestamps here. Volumes are bytes, like Loki's.
    let params = [
        ("query", r#"{service_name=~".+"}"#),
        ("start", "2023-11-14T22:13:00Z"),
        ("end", "2023-11-14T23:13:00.000Z"),
        ("limit", "5000"),
    ];
    let body = get(&app, "index/volume", &params, false).await;
    let end = T0_S + 3600;
    assert_eq!(body["data"]["resultType"], "vector");
    assert_eq!(
        body["data"]["result"],
        json!([
            {"metric": {"service_name": "api"}, "value": [end, "139"]},
            {"metric": {"service_name": "web"}, "value": [end, "82"]},
        ])
    );

    let times = range(0, 120);
    let params = all_time(
        &[("query", r#"{service_name=~".+"}"#), ("step", "60")],
        &times,
    );
    let body = get(&app, "index/volume_range", &params, false).await;
    assert_eq!(body["data"]["resultType"], "matrix");
    assert_eq!(
        sorted_by_metric(&body["data"]["result"]),
        [
            json!({"metric": {"service_name": "api"}, "values": [[T0_S + 60, "94"], [T0_S + 120, "45"]]}),
            json!({"metric": {"service_name": "web"}, "values": [[T0_S + 60, "42"], [T0_S + 120, "40"]]}),
        ]
    );
}

#[tokio::test]
async fn detected() {
    let Some(app) = app("detected").await else {
        return;
    };
    let times = range(0, 3600);

    let body = get(
        &app,
        "detected_labels",
        &all_time(&[("query", "")], &times),
        false,
    )
    .await;
    let mut labels = body["detectedLabels"].as_array().unwrap().clone();
    labels.sort_by_key(|l| l["label"].to_string());
    assert_eq!(
        labels,
        [
            json!({"label": "cluster", "cardinality": 2}),
            json!({"label": "job", "cardinality": 2}),
            json!({"label": "service_name", "cardinality": 2}),
        ]
    );

    let field = |body: &Value, label: &str| {
        body["fields"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["label"] == label)
            .cloned()
            .unwrap_or(Value::Null)
    };
    let params = all_time(&[("query", r#"{service_name="api"} | logfmt"#)], &times);
    let body = get(&app, "detected_fields", &params, false).await;
    assert_eq!(body["limit"], 1000);
    assert_eq!(
        field(&body, "status"),
        json!({"label": "status", "type": "int", "cardinality": 2, "parsers": ["logfmt"]})
    );
    assert_eq!(
        field(&body, "duration"),
        json!({"label": "duration", "type": "duration", "cardinality": 3, "parsers": ["logfmt"]})
    );
    assert_eq!(
        field(&body, "trace_id"),
        json!({"label": "trace_id", "type": "string", "cardinality": 1, "parsers": null})
    );

    let params = all_time(&[("query", r#"{service_name="web"}"#)], &times);
    let body = get(&app, "detected_fields", &params, false).await;
    assert_eq!(
        field(&body, "request_method"),
        json!({
            "label": "request_method", "type": "string", "cardinality": 2, "parsers": ["json"], "jsonPath": ["request", "method"],
        })
    );

    let params = all_time(&[("query", r#"{service_name="api"}"#)], &times);
    let body = get(&app, "detected_field/method/values", &params, false).await;
    let mut values = body["values"].as_array().unwrap().clone();
    values.sort_by_key(ToString::to_string);
    assert_eq!(values, [json!("GET"), json!("POST")]);
    assert_eq!(body["limit"], 1000);
}

#[tokio::test]
async fn patterns() {
    let Some(app) = app("patterns").await else {
        return;
    };
    // Drilldown sends ISO times and its panel interval.
    let params = [
        ("query", r#"{service_name="api"}"#),
        ("start", "2023-11-14T22:13:00Z"),
        ("end", "2023-11-14T22:15:00Z"),
        ("step", "1m"),
    ];
    let body = get(&app, "patterns", &params, false).await;
    assert_eq!(
        body,
        json!({"status": "success", "data": [
            {
                "pattern": "level=info method=GET status=200 duration=<_>",
                "level": "info",
                "samples": [[T0_S, 1], [T0_S + 60, 1]],
            },
            {
                "pattern": "level=error method=POST status=500 duration=1.5s",
                "level": "error",
                "samples": [[T0_S, 1]],
            },
        ]})
    );
}
