//! Live tailing end to end: a websocket client against the router on a real TCP port, reading
//! from a real GreptimeDB. Run via `scripts/with-greptime cargo test`; without `GREPTIME_URL`
//! the tests skip.
#![cfg(test)] // lets the helpers unwrap like tests do

use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt as _, StreamExt as _};
use greptime_logql::{
    api,
    config::{GreptimeConfig, Limits},
    engine::Engine,
    greptime::{Client, SchemaCache},
};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{self, Message, protocol::frame::coding::CloseCode},
};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

const SEC: i64 = 1_000_000_000;

fn now_ns() -> i64 {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    i64::try_from(d.as_nanos()).unwrap()
}

/// Serves the API over a fresh table, allowing one tail at a time; `None` without `GREPTIME_URL`.
async fn serve(name: &str) -> Option<(SocketAddr, GreptimeConfig)> {
    let Ok(url) = std::env::var("GREPTIME_URL") else {
        eprintln!("GREPTIME_URL not set, skipping");
        return None;
    };
    let cfg = GreptimeConfig {
        url: url.parse().unwrap(),
        database: "public".into(),
        table: format!("tail_{name}_{}", std::process::id()),
        line_column: "line".into(),
        username: None,
        password_file: None,
        timeout: Duration::from_secs(30),
        schema_refresh: Duration::from_secs(60),
    };
    let limits = Limits {
        max_tails: 1,
        tail_poll_interval: Duration::from_millis(100),
        ..Limits::default()
    };
    let client = Client::new(&cfg).unwrap();
    let app = api::router(Engine::new(
        client.clone(),
        SchemaCache::new(client, cfg.clone()),
        limits,
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Some((addr, cfg))
}

/// Pushes `[stream labels, ts_ns, line]` through GreptimeDB's Loki push API.
async fn push(cfg: &GreptimeConfig, lines: &[(Value, i64, &str)]) {
    let streams: Vec<_> = lines
        .iter()
        .map(|(labels, ts, line)| json!({"stream": labels, "values": [[ts.to_string(), line]]}))
        .collect();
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

async fn connect(addr: SocketAddr, query: &str) -> Result<Ws, tungstenite::Error> {
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("query", query)
        .finish();
    let (ws, _) = connect_async(format!("ws://{addr}/loki/api/v1/tail?{query}")).await?;
    Ok(ws)
}

/// Reads tail messages until `want` lines arrived, then for `settle` longer to catch
/// duplicates. Returns `(stream, line)` per entry.
async fn read(ws: &mut Ws, want: usize, settle: Duration) -> Vec<(Value, String)> {
    let mut got = Vec::new();
    let mut deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut settling = false;
    loop {
        if !settling && got.len() >= want {
            settling = true;
            deadline = tokio::time::Instant::now() + settle;
        }
        let Ok(msg) = tokio::time::timeout_at(deadline, ws.next()).await else {
            assert!(settling, "timed out with {got:?}");
            return got;
        };
        match msg.unwrap().unwrap() {
            Message::Text(text) => {
                let msg: Value = serde_json::from_str(&text).unwrap();
                assert!(msg.get("encodingFlags").is_none(), "{msg}");
                for stream in msg["streams"].as_array().unwrap() {
                    for value in stream["values"].as_array().unwrap() {
                        assert_eq!(value.as_array().unwrap().len(), 2, "{msg}");
                        got.push((stream["stream"].clone(), value[1].as_str().unwrap().into()));
                    }
                }
            }
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn tail() {
    let Some((addr, cfg)) = serve("live").await else {
        return;
    };
    let t = json!({"job": "t"});
    let start = now_ns();
    push(
        &cfg,
        &[
            (t.clone(), start - 60 * SEC, "old"),
            (json!({"job": "other"}), start, "x"),
        ],
    )
    .await;

    // Metric queries are refused before the upgrade.
    match connect(addr, r#"count_over_time({job="t"}[1m])"#).await {
        Err(tungstenite::Error::Http(resp)) => assert_eq!(resp.status(), 400),
        other => panic!("expected a 400, got {other:?}"),
    }

    // Without categorize-labels, structured metadata (incl. `detected_level`) joins the stream.
    let labels = json!({"job": "t", "detected_level": "unknown"});
    let mut ws = connect(addr, r#"{job="t"}"#).await.unwrap();
    assert_eq!(
        read(&mut ws, 1, Duration::ZERO).await,
        [(labels.clone(), "old".into())]
    );

    // One tail at a time: a second one is closed with the reason.
    let mut second = connect(addr, r#"{job="t"}"#).await.unwrap();
    match second.next().await {
        Some(Ok(Message::Close(Some(frame)))) => {
            assert_eq!(frame.code, CloseCode::Error);
            assert!(
                frame.reason.contains("max concurrent tail requests"),
                "{frame}"
            );
        }
        other => panic!("expected a close frame, got {other:?}"),
    }

    let now = now_ns();
    push(&cfg, &[(t.clone(), now, "a")]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Older than `a`, which was sent already: a shipper's late batch.
    push(
        &cfg,
        &[
            (t.clone(), now - 5 * SEC, "late"),
            (t.clone(), now + 1, "b"),
        ],
    )
    .await;
    let mut got = read(&mut ws, 3, Duration::from_secs(1)).await;
    got.sort_by(|a, b| a.1.cmp(&b.1));
    let want: Vec<(Value, String)> = ["a", "b", "late"]
        .iter()
        .map(|l| (labels.clone(), (*l).into()))
        .collect();
    assert_eq!(got, want);

    // Closing frees the slot for the next tail.
    ws.send(Message::Close(None)).await.unwrap();
    drop(ws);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut ws = connect(addr, r#"{job="t"} |= "late""#).await.unwrap();
    assert_eq!(
        read(&mut ws, 1, Duration::from_millis(500)).await,
        [(labels, "late".into())]
    );
}
