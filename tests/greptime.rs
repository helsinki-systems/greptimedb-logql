//! SQL builders against a real GreptimeDB. Run via `scripts/with-greptime cargo test`;
//! without `GREPTIME_URL` the tests skip.
#![cfg(test)] // lets the helpers unwrap like tests do
#![allow(clippy::too_many_lines)] // scenarios share one pushed dataset and read top to bottom

use std::{collections::BTreeMap, time::Duration};

use greptime_logql::{
    config::GreptimeConfig,
    engine::{
        Prepared,
        line::Labels,
        matcher,
        sql::{self, Direction, GroupBy, Measure, TimeRange},
    },
    greptime::{Client, Error, Schema, SchemaCache, TimeUnit},
    logql::ast::{LabelFilter, LineFilterOp, LogExpr, MatchOp, Matcher, Stage},
};
use serde_json::{Value, json};

/// Start of a minute, so 60s buckets start here.
const T0: i64 = 1_699_999_980_000_000_000;
const SEC: i64 = 1_000_000_000;
const ALL: TimeRange = TimeRange {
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
        table: format!("{name}_{}", std::process::id()),
        line_column: "line".into(),
        username: None,
        password_file: None,
        timeout: Duration::from_secs(30),
        schema_refresh: Duration::from_secs(60),
    })
}

/// Pushes `{"streams": streams}` through GreptimeDB's Loki push API into the config's table.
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

fn bucket_secs(secs: u64) -> sql::Buckets {
    sql::Buckets {
        width: Duration::from_secs(secs),
        origin_ns: 0,
    }
}

fn m(name: &str, op: MatchOp, value: &str) -> Matcher {
    Matcher {
        name: name.into(),
        op,
        value: value.into(),
    }
}

/// A few streams like promtail would push from journald.
async fn logs_table(name: &str) -> Option<(Client, Schema)> {
    let cfg = config(name)?;
    push(
        &cfg,
        json!([
            {
                "stream": {"job": "systemd-journal", "nodename": "web-1", "unit": "nginx.service", "service_name": "nginx"},
                "values": [
                    [ts(1), "GET /index.html 200"],
                    [ts(2), "level=error msg=\"upstream timed out\"", {"trace_id": "t1"}],
                    [ts(61), r"WARN slow request 'x' \d"],
                ]
            },
            {
                "stream": {"job": "systemd-journal", "nodename": "db-1", "unit": "postgres.service", "service_name": "postgres", "level": "WARNING"},
                "values": [
                    [ts(3), "checkpoint starting"],
                    [ts(70), "connection received", {"trace_id": "t2", "user": "bob"}],
                ]
            },
            {
                "stream": {"job": "varlogs", "nodename": "web-1", "service_name": "nginx", "cluster": ""},
                "values": [[ts(4), "debug: cache miss"]]
            },
        ]),
    )
    .await;
    let client = Client::new(&cfg).unwrap();
    let schema = SchemaCache::new(client.clone(), cfg).get().await.unwrap();
    Some((client, (*schema).clone()))
}

async fn lines(client: &Client, schema: &Schema, log: LogExpr) -> Vec<String> {
    let pushed = sql::pushdown(schema, &Prepared::new(&log).unwrap());
    assert_eq!(
        pushed.remaining,
        Vec::<usize>::new(),
        "expected everything to be pushed down"
    );
    let sql = sql::select_lines(schema, &pushed.conditions, ALL, Direction::Forward, 100, 0);
    let rows = client.query(&sql).await.unwrap();
    sql::decode_lines(schema, &rows)
        .unwrap()
        .into_iter()
        .map(|l| l.line)
        .collect()
}

#[tokio::test]
async fn select_lines_and_pushdown() {
    let Some((client, schema)) = logs_table("lines").await else {
        return;
    };
    assert_eq!(schema.time_column, "greptime_timestamp");
    assert_eq!(schema.time_unit, TimeUnit::Nanosecond);
    assert_eq!(
        schema.label_columns,
        [
            "cluster",
            "job",
            "level",
            "nodename",
            "service_name",
            "unit"
        ]
    );
    assert_eq!(
        schema.metadata_column.as_deref(),
        Some("structured_metadata")
    );

    let query = |direction, range, limit, offset| {
        let sql = sql::select_lines(&schema, &[], range, direction, limit, offset);
        let client = client.clone();
        let schema = schema.clone();
        async move { sql::decode_lines(&schema, &client.query(&sql).await.unwrap()).unwrap() }
    };
    let newest = query(Direction::Backward, ALL, 100, 0).await;
    assert_eq!(
        newest.iter().map(|l| l.ts_ns).collect::<Vec<_>>(),
        [70, 61, 4, 3, 2, 1].map(|s| T0 + s * SEC)
    );
    assert_eq!(newest[0].line, "connection received");
    assert_eq!(
        newest[0].stream,
        labels(&[
            ("job", "systemd-journal"),
            ("level", "WARNING"),
            ("nodename", "db-1"),
            ("service_name", "postgres"),
            ("unit", "postgres.service"),
        ])
    );
    assert_eq!(
        newest[0].metadata,
        labels(&[
            ("detected_level", "warn"),
            ("trace_id", "t2"),
            ("user", "bob")
        ])
    );
    // The empty `cluster` label is absent, like in Loki.
    assert_eq!(newest[2].stream.get("cluster"), None);
    assert_eq!(newest[2].metadata, labels(&[("detected_level", "debug")]));

    let page = query(Direction::Forward, ALL, 2, 1).await;
    assert_eq!(
        page.iter().map(|l| l.ts_ns).collect::<Vec<_>>(),
        [T0 + 2 * SEC, T0 + 3 * SEC]
    );
    // End is exclusive.
    let range = TimeRange {
        start_ns: T0 + SEC,
        end_ns: T0 + 3 * SEC,
    };
    assert_eq!(query(Direction::Forward, range, 100, 0).await.len(), 2);

    let selector = |sel: Vec<Matcher>, pipeline: Vec<Stage>| LogExpr {
        selector: sel,
        pipeline,
    };
    let filter = |op, values: &[&str]| Stage::LineFilter {
        op,
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    };
    let nginx = || vec![m("service_name", MatchOp::Eq, "nginx")];

    let got = lines(
        &client,
        &schema,
        selector(
            nginx(),
            vec![filter(LineFilterOp::Contains, &["error", "WARN"])],
        ),
    )
    .await;
    assert_eq!(
        got,
        [
            "level=error msg=\"upstream timed out\"",
            r"WARN slow request 'x' \d"
        ]
    );
    // Backslashes and quotes reach GreptimeDB intact.
    let got = lines(
        &client,
        &schema,
        selector(vec![], vec![filter(LineFilterOp::Match, &[r"'x' \\d$"])]),
    )
    .await;
    assert_eq!(got, [r"WARN slow request 'x' \d"]);
    let got = lines(
        &client,
        &schema,
        selector(
            nginx(),
            vec![filter(LineFilterOp::NotMatch, &["(?i)get", "debug"])],
        ),
    )
    .await;
    assert_eq!(got.len(), 2);
    let got = lines(
        &client,
        &schema,
        selector(
            nginx(),
            vec![filter(LineFilterOp::NotContains, &["error", "WARN"])],
        ),
    )
    .await;
    assert_eq!(got, ["GET /index.html 200", "debug: cache miss"]);

    // Missing and empty labels both equal "".
    let count = |sel: Vec<Matcher>| {
        let (client, schema) = (client.clone(), schema.clone());
        async move { lines(&client, &schema, selector(sel, vec![])).await.len() }
    };
    assert_eq!(count(vec![m("cluster", MatchOp::Eq, "")]).await, 6);
    assert_eq!(count(vec![m("cluster", MatchOp::Neq, "")]).await, 0);
    assert_eq!(count(vec![m("level", MatchOp::Neq, "")]).await, 2);
    assert_eq!(count(vec![m("level", MatchOp::Nre, "WARN.*")]).await, 4);
    assert_eq!(
        count(vec![m("unit", MatchOp::Re, "nginx|postgres")]).await,
        0
    );
    assert_eq!(
        count(vec![m("unit", MatchOp::Re, "(nginx|postgres)\\.service")]).await,
        5
    );
    assert_eq!(count(vec![m("pod", MatchOp::Eq, "")]).await, 6);
    assert_eq!(count(vec![m("pod", MatchOp::Re, ".+")]).await, 0);

    let level_filter =
        |op, value: &str| Stage::LabelFilter(LabelFilter::Matcher(m("detected_level", op, value)));
    let got = lines(
        &client,
        &schema,
        selector(vec![], vec![level_filter(MatchOp::Eq, "error")]),
    )
    .await;
    assert_eq!(got, ["level=error msg=\"upstream timed out\""]);
    let got = lines(
        &client,
        &schema,
        selector(nginx(), vec![level_filter(MatchOp::Re, "unknown|debug")]),
    )
    .await;
    assert_eq!(got, ["GET /index.html 200", "debug: cache miss"]);
}

/// `(stream, line, structured metadata, Loki's detected_level)`, labels and metadata as JSON.
const LEVEL_CASES: &[(&str, &str, &str, &str)] = &[
    (r#"{"level": "WARNING"}"#, "error everywhere", "{}", "warn"),
    (r#"{"level": " Err "}"#, "x", "{}", " Err "),
    (
        r#"{"level": "", "severity": "fatal"}"#,
        "info",
        "{}",
        "fatal",
    ),
    (r#"{"Severity": "E"}"#, "x", "{}", "error"),
    (
        r#"{"level": "info"}"#,
        "x",
        r#"{"detected_level": "WARNING"}"#,
        "warn",
    ),
    (r#"{"level": "info"}"#, "x", r#"{"level": "error"}"#, "info"),
    ("{}", "error x", r#"{"lvl": "Dbg", "level": ""}"#, "debug"),
    ("{}", "x", r#"{"detected_level": "custom"}"#, "custom"),
    ("{}", "FATAL: out of memory, error", "{}", "fatal"),
    ("{}", "errors happen, misc:error", "{}", "unknown"),
    ("{}", "[request] INFO: Matched route", "{}", "info"),
    (
        "{}",
        r#"level=info msg="retrying after error""#,
        "{}",
        "info",
    ),
    (
        "{}",
        r#"{"level":"debug","msg":"cache warn threshold"}"#,
        "{}",
        "debug",
    ),
    ("{}", r#"{"Severity": "WRN"}"#, "{}", "warn"),
    ("{}", r#"level=custom msg="disk error""#, "{}", "error"),
    ("{}", "Exception in thread main", "{}", "unknown"),
    ("{}", "TRACE ünïcödé", "{}", "trace"),
    ("{}", "(warning) disk 90% full", "{}", "warn"),
    ("{}", "nothing to see", "{}", "unknown"),
];

#[tokio::test]
async fn detected_level_matches_rust() {
    let Some(cfg) = config("levels") else { return };
    let parse = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    let streams: Vec<Value> = LEVEL_CASES
        .iter()
        .enumerate()
        .map(|(i, (stream, line, meta, _))| {
            let mut stream = parse(stream);
            stream["job"] = json!("a");
            let ts = ts(i64::try_from(i).unwrap());
            json!({"stream": stream, "values": [[ts, line, parse(meta)]]})
        })
        .collect();
    push(&cfg, Value::Array(streams)).await;
    let client = Client::new(&cfg).unwrap();
    let schema = SchemaCache::new(client.clone(), cfg).get().await.unwrap();

    let rows = client
        .query(&sql::select_lines(
            &schema,
            &[],
            ALL,
            Direction::Forward,
            100,
            0,
        ))
        .await
        .unwrap();
    let rust: Vec<String> = sql::decode_lines(&schema, &rows)
        .unwrap()
        .into_iter()
        .map(|l| l.metadata["detected_level"].clone())
        .collect();
    let sql = format!(
        "SELECT {} FROM {} ORDER BY greptime_timestamp",
        sql::detected_level(&schema),
        sql::quote_ident(&schema.table)
    );
    let from_sql: Vec<String> = client
        .query(&sql)
        .await
        .unwrap()
        .rows
        .iter()
        .map(|r| r[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(from_sql, rust);
    assert_eq!(rust, LEVEL_CASES.iter().map(|c| c.3).collect::<Vec<_>>());
}

#[tokio::test]
async fn aggregations() {
    let Some((client, schema)) = logs_table("aggs").await else {
        return;
    };
    let query = |sql: String| {
        let client = client.clone();
        async move { client.query(&sql).await.unwrap() }
    };
    let nginx = sql::matchers(
        &schema,
        &matcher::compile(&[m("service_name", MatchOp::Eq, "nginx")]).unwrap(),
    );

    let sql = sql::bucket_counts(
        &schema,
        &nginx,
        ALL,
        bucket_secs(60),
        GroupBy::Streams,
        Measure::Count,
        100,
    );
    let mut buckets = sql::decode_buckets(&query(sql).await).unwrap();
    buckets.sort_by_key(|b| (b.1, b.0.clone()));
    let web = labels(&[
        ("job", "systemd-journal"),
        ("nodename", "web-1"),
        ("service_name", "nginx"),
        ("unit", "nginx.service"),
    ]);
    let varlogs = labels(&[
        ("job", "varlogs"),
        ("nodename", "web-1"),
        ("service_name", "nginx"),
    ]);
    assert_eq!(
        buckets,
        [
            (web.clone(), T0, 2.0),
            (varlogs, T0, 1.0),
            (web, T0 + 60 * SEC, 1.0)
        ]
    );

    let by = [
        "detected_level".to_owned(),
        "nodename".to_owned(),
        "nope".to_owned(),
    ];
    let sql = sql::bucket_counts(
        &schema,
        &[],
        ALL,
        bucket_secs(3600),
        GroupBy::Labels(&by),
        Measure::Bytes,
        100,
    );
    let buckets: BTreeMap<Labels, f64> = sql::decode_buckets(&query(sql).await)
        .unwrap()
        .into_iter()
        .map(|(l, _, v)| (l, v))
        .collect();
    assert_eq!(
        buckets[&labels(&[("detected_level", "warn"), ("nodename", "db-1")])],
        38.0
    );
    assert_eq!(
        buckets[&labels(&[("detected_level", "unknown"), ("nodename", "web-1")])],
        19.0
    );
    assert_eq!(buckets.len(), 5);

    let by = ["service_name".to_owned()];
    let sql = sql::volume(
        &schema,
        &[],
        ALL,
        GroupBy::Labels(&by),
        Measure::Count,
        5000,
    );
    assert_eq!(
        sql::decode_volume(&query(sql).await).unwrap(),
        [
            (labels(&[("service_name", "nginx")]), 4),
            (labels(&[("service_name", "postgres")]), 2)
        ]
    );
    let sql = sql::volume(
        &schema,
        &["FALSE".into()],
        ALL,
        GroupBy::Labels(&[]),
        Measure::Count,
        10,
    );
    assert_eq!(sql::decode_volume(&query(sql).await).unwrap(), Vec::new());

    let stats = sql::decode_stats(&query(sql::stats(&schema, &[], ALL)).await).unwrap();
    assert_eq!(
        (stats.streams, stats.entries, stats.bytes),
        (3, 6, 19 + 36 + 24 + 19 + 19 + 17)
    );
    let none = TimeRange {
        start_ns: 0,
        end_ns: SEC,
    };
    assert_eq!(
        sql::decode_stats(&query(sql::stats(&schema, &[], none)).await).unwrap(),
        sql::Stats::default()
    );

    let names: Vec<_> =
        sql::decode_per_label(&query(sql::per_label(&schema, &[], ALL, false).unwrap()).await)
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect();
    assert_eq!(names, ["job", "level", "nodename", "service_name", "unit"]);

    let values = |name: &str, conditions: &[String]| {
        let sql = sql::label_values(&schema, name, conditions, ALL, 100);
        let client = client.clone();
        async move { sql::decode_label_values(&client.query(&sql.unwrap()).await.unwrap()).unwrap() }
    };
    assert_eq!(values("nodename", &[]).await, ["db-1", "web-1"]);
    assert_eq!(values("unit", &nginx).await, ["nginx.service"]);
    assert_eq!(values("cluster", &[]).await, Vec::<String>::new());
    assert_eq!(
        values("detected_level", &[]).await,
        ["debug", "error", "unknown", "warn"]
    );
    assert_eq!(sql::label_values(&schema, "nope", &[], ALL, 100), None);

    let mut series =
        sql::decode_series(&query(sql::series(&schema, &nginx, ALL, 100).unwrap()).await).unwrap();
    series.sort();
    assert_eq!(
        series,
        [
            labels(&[
                ("job", "systemd-journal"),
                ("nodename", "web-1"),
                ("service_name", "nginx"),
                ("unit", "nginx.service")
            ]),
            labels(&[
                ("job", "varlogs"),
                ("nodename", "web-1"),
                ("service_name", "nginx")
            ]),
        ]
    );

    let detected =
        sql::decode_per_label(&query(sql::per_label(&schema, &[], ALL, true).unwrap()).await)
            .unwrap();
    assert_eq!(
        detected,
        [
            ("job".to_owned(), 2),
            ("level".to_owned(), 1),
            ("nodename".to_owned(), 2),
            ("service_name".to_owned(), 2),
            ("unit".to_owned(), 2)
        ]
    );
}

#[tokio::test]
async fn response_limits() {
    let Some((client, schema)) = logs_table("limits").await else {
        return;
    };
    let sql = sql::bucket_counts(
        &schema,
        &[],
        ALL,
        bucket_secs(1),
        GroupBy::Series,
        Measure::Count,
        2,
    );
    assert_eq!(client.query(&sql).await.unwrap().rows.len(), 2);
    let err = client
        .with_max_body(1000)
        .query("SELECT repeat('x', 2000)")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::TooLarge(1000)), "{err}");
}

#[tokio::test]
async fn string_literals_round_trip() {
    let Some(cfg) = config("strings") else { return };
    let client = Client::new(&cfg).unwrap();
    for s in [
        "it's",
        r"a\b",
        r"trailing\",
        r"\'",
        "%_",
        "ünï 🦀",
        "two\nlines\ttab",
        r"\d+\b",
        "\"",
        "",
    ] {
        let alias = if s.is_empty() { "empty" } else { s };
        let sql = format!(
            "SELECT {} AS {}",
            sql::quote_str(s),
            sql::quote_ident(alias)
        );
        let rows = client.query(&sql).await.unwrap();
        assert_eq!(rows.rows, [[json!(s)]], "{s:?}");
        assert_eq!(rows.columns, [alias], "{s:?}");
    }
    let sql = format!(
        "SELECT 'a 12 b' ~ {}, 'a12b' ~ {}",
        sql::quote_str(r"\b\d+\b"),
        sql::quote_str(r"\b\d+\b")
    );
    assert_eq!(
        client.query(&sql).await.unwrap().rows,
        [[json!(true), json!(false)]]
    );
}

#[tokio::test]
async fn errors_and_schema_refresh() {
    let Some(mut cfg) = config("refresh") else {
        return;
    };
    let client = Client::new(&cfg).unwrap();
    let err = client.query("SELECT nope FROM nowhere").await.unwrap_err();
    assert!(matches!(err, Error::Greptime { code: 4001, .. }), "{err}");

    cfg.schema_refresh = Duration::ZERO;
    let cache = SchemaCache::new(client, cfg.clone());
    assert!(matches!(cache.get().await, Err(Error::NoTable { .. })));
    push(
        &cfg,
        json!([{"stream": {"job": "a"}, "values": [[ts(0), "x"]]}]),
    )
    .await;
    assert_eq!(cache.get().await.unwrap().label_columns, ["job"]);
    push(
        &cfg,
        json!([{"stream": {"job": "a", "pod": "p"}, "values": [[ts(1), "y"]]}]),
    )
    .await;
    assert_eq!(cache.get().await.unwrap().label_columns, ["job", "pod"]);
}

#[tokio::test]
async fn millisecond_time_index() {
    let Some(cfg) = config("millis") else { return };
    let client = Client::new(&cfg).unwrap();
    let table = sql::quote_ident(&cfg.table);
    client
        .query(&format!(
            r#"CREATE TABLE {table} ("ts" TIMESTAMP(3) TIME INDEX, "line" STRING, "host" STRING, PRIMARY KEY ("host"))"#
        ))
        .await
        .unwrap();
    client
        .query(&format!(
            "INSERT INTO {table} VALUES (1000, 'a', 'h'), (2500, 'b', 'h'), (2600, 'c', 'h')"
        ))
        .await
        .unwrap();
    let schema = SchemaCache::new(client.clone(), cfg).get().await.unwrap();
    assert_eq!(
        (
            schema.time_column.as_str(),
            schema.time_unit,
            schema.metadata_column.clone()
        ),
        ("ts", TimeUnit::Millisecond, None)
    );

    // 2.5s inclusive .. 2.6s exclusive, with sub-millisecond bounds rounded correctly.
    let range = TimeRange {
        start_ns: 2_499_999_999,
        end_ns: 2_600_000_000,
    };
    let rows = client
        .query(&sql::select_lines(
            &schema,
            &[],
            range,
            Direction::Forward,
            10,
            0,
        ))
        .await
        .unwrap();
    let got = sql::decode_lines(&schema, &rows).unwrap();
    assert_eq!(
        got.iter()
            .map(|l| (l.ts_ns, l.line.as_str()))
            .collect::<Vec<_>>(),
        [(2_500_000_000, "b")]
    );

    let all = TimeRange {
        start_ns: 0,
        end_ns: 10 * SEC,
    };
    let sql = sql::bucket_counts(
        &schema,
        &[],
        all,
        bucket_secs(1),
        GroupBy::Streams,
        Measure::Count,
        100,
    );
    let mut buckets = sql::decode_buckets(&client.query(&sql).await.unwrap()).unwrap();
    buckets.sort_by_key(|b| b.1);
    let h = labels(&[("host", "h")]);
    assert_eq!(buckets, [(h.clone(), SEC, 1.0), (h, 2 * SEC, 2.0)]);
}

#[tokio::test]
async fn backslashes_in_filters() {
    let Some(cfg) = config("backslash") else {
        return;
    };
    let values = json!([[ts(1), r"x \d"], [ts(2), "nod"], [ts(3), r"C:\Users\bob"]]);
    push(
        &cfg,
        json!([{"stream": {"path": r"C:\logs"}, "values": values}]),
    )
    .await;
    let client = Client::new(&cfg).unwrap();
    let schema = SchemaCache::new(client.clone(), cfg).get().await.unwrap();

    let line = |op, v: &str| {
        let log = LogExpr {
            selector: vec![],
            pipeline: vec![Stage::LineFilter {
                op,
                values: vec![v.to_owned()],
            }],
        };
        let (client, schema) = (client.clone(), schema.clone());
        async move { lines(&client, &schema, log).await }
    };
    assert_eq!(line(LineFilterOp::Match, r"\\d$").await, [r"x \d"]);
    assert_eq!(
        line(LineFilterOp::Match, r"C:\\Users").await,
        [r"C:\Users\bob"]
    );
    assert_eq!(line(LineFilterOp::NotMatch, r"\\").await, ["nod"]);
    assert_eq!(line(LineFilterOp::Contains, r"\d").await, [r"x \d"]);

    let selected = |matcher| {
        let log = LogExpr {
            selector: vec![matcher],
            pipeline: vec![],
        };
        let (client, schema) = (client.clone(), schema.clone());
        async move { lines(&client, &schema, log).await.len() }
    };
    assert_eq!(selected(m("path", MatchOp::Eq, r"C:\logs")).await, 3);
    assert_eq!(selected(m("path", MatchOp::Re, r"C:\\l.*")).await, 3);
    assert_eq!(selected(m("path", MatchOp::Re, r"C:\\x.*")).await, 0);
}
