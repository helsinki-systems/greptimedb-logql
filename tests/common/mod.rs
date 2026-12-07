//! Helpers shared by the integration tests; each test crate uses some of them.
#![allow(dead_code)]

use std::time::Duration;

use greptime_logql::{
    config::{GreptimeConfig, Limits},
    engine::{Engine, line::Labels},
    greptime::{Client, SchemaCache},
};
use serde_json::{Value, json};

pub(crate) const SEC: i64 = 1_000_000_000;
/// Start of a minute, so 60s buckets start here: 2023-11-14T22:13:00Z.
pub(crate) const T0: i64 = 1_699_999_980 * SEC;

/// `T0` plus `offset_s` seconds, as Loki's push API wants it.
pub(crate) fn ts(offset_s: i64) -> String {
    (T0 + offset_s * SEC).to_string()
}

pub(crate) fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

/// A config for a fresh table named after the test crate, `name` and the process, or `None`
/// without `GREPTIME_URL`.
pub(crate) fn config(name: &str) -> Option<GreptimeConfig> {
    let Ok(url) = std::env::var("GREPTIME_URL") else {
        eprintln!("GREPTIME_URL not set, skipping");
        return None;
    };
    Some(GreptimeConfig {
        url: url.parse().unwrap(),
        database: "public".into(),
        table: format!("{}_{name}_{}", env!("CARGO_CRATE_NAME"), std::process::id()),
        line_column: "line".into(),
        username: None,
        password_file: None,
        timeout: Duration::from_secs(30),
        schema_refresh: Duration::from_secs(60),
    })
}

/// Pushes `{"streams": streams}` through GreptimeDB's Loki push API into the config's table.
pub(crate) async fn push(cfg: &GreptimeConfig, streams: Value) {
    // Plain HTTP; the system's CA certificates may be missing.
    let resp = reqwest::Client::builder()
        .tls_certs_only([])
        .build()
        .unwrap()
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

pub(crate) fn engine(cfg: &GreptimeConfig, limits: Limits) -> Engine {
    let client = Client::new(cfg).unwrap();
    Engine::new(
        client.clone(),
        SchemaCache::new(client, cfg.clone()),
        limits,
    )
}
