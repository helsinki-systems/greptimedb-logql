use std::time::Instant;

use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tracing::Instrument;

use crate::config::GreptimeConfig;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("greptime request failed: {0}")]
    Http(#[from] reqwest::Error),
    /// GreptimeDB answered with an error, e.g. invalid SQL.
    #[error("greptime error {code}: {msg}")]
    Greptime { code: i64, msg: String },
    #[error("unexpected greptime response: {0}")]
    Decode(String),
    #[error("invalid greptime config: {0}")]
    Config(String),
    #[error("greptime response is larger than {0} bytes; narrow the query")]
    TooLarge(usize),
    /// The log table doesn't exist (yet), e.g. nothing was pushed.
    #[error("table {database}.{table} not found")]
    NoTable { database: String, table: String },
}

/// Result of one SQL statement.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Rows {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// Default for [`Client::with_max_body`].
const MAX_BODY: usize = 256 << 20;
/// Larger responses are parsed on the blocking pool; small ones aren't worth the hop.
const BLOCKING_PARSE: usize = 1 << 20;

/// Runs SQL through GreptimeDB's HTTP API (`POST /v1/sql?db=…`).
#[derive(Debug, Clone)]
pub struct Client {
    http: reqwest::Client,
    url: url::Url,
    auth: Option<(String, SecretString)>,
    max_body: usize,
}

impl Client {
    /// Reads the password file (if any) once.
    pub fn new(cfg: &GreptimeConfig) -> Result<Self, Error> {
        let mut url = cfg.url.clone();
        url.path_segments_mut()
            .map_err(|()| Error::Config(format!("not a base url: {}", cfg.url)))?
            .pop_if_empty()
            .extend(["v1", "sql"]);
        url.query_pairs_mut().append_pair("db", &cfg.database);

        let password = match &cfg.password_file {
            Some(path) => fs_err::read_to_string(path)
                .map_err(|e| Error::Config(e.to_string()))?
                .trim_end_matches(['\r', '\n'])
                .to_owned(),
            None => String::new(),
        };
        let auth = cfg
            .username
            .clone()
            .map(|user| (user, SecretString::from(password)));

        let mut http = reqwest::Client::builder().timeout(cfg.timeout);
        // Plain HTTP needs no CA certificates. Skipping the system's keeps it working on hosts
        // that have none.
        if url.scheme() == "http" {
            http = http.tls_certs_only([]);
        }
        let http = http.build()?;
        Ok(Self {
            http,
            url,
            auth,
            max_body: MAX_BODY,
        })
    }

    /// Fails responses larger than `bytes` with [`Error::TooLarge`] instead of buffering them.
    #[must_use]
    pub fn with_max_body(self, bytes: usize) -> Self {
        Self {
            max_body: bytes,
            ..self
        }
    }

    /// Runs one statement; for several, only the first result is returned.
    pub async fn query(&self, sql: &str) -> Result<Rows, Error> {
        let span = tracing::debug_span!("greptime_sql", sql);
        async {
            let started = Instant::now();
            let result = self.send(sql).await;
            tracing::debug!(
                elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
                rows = result.as_ref().map_or(0, |r| r.rows.len()),
                ok = result.is_ok(),
                "greptime sql done"
            );
            result
        }
        .instrument(span)
        .await
    }

    async fn send(&self, sql: &str) -> Result<Rows, Error> {
        let mut req = self.http.post(self.url.clone()).form(&[("sql", sql)]);
        if let Some((user, password)) = &self.auth {
            req = req.basic_auth(user, Some(password.expose_secret()));
        }
        let mut resp = req.send().await?;
        let status = resp.status();
        let mut body = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            if body.len() + chunk.len() > self.max_body {
                return Err(Error::TooLarge(self.max_body));
            }
            body.extend_from_slice(&chunk);
        }
        let large = body.len() > BLOCKING_PARSE;
        let parse = move || {
            serde_json::from_slice::<Response>(&body).map_err(|e| {
                let start = String::from_utf8_lossy(&body[..body.len().min(200)]);
                Error::Decode(format!("HTTP {status}: {e}: {start}"))
            })
        };
        let parsed = if large {
            crate::blocking(parse).await
        } else {
            parse()
        }?;
        if let Some(msg) = parsed.error {
            return Err(Error::Greptime {
                code: parsed.code.unwrap_or(i64::from(status.as_u16())),
                msg,
            });
        }
        if !status.is_success() {
            return Err(Error::Decode(format!(
                "HTTP {status} without error message"
            )));
        }
        Ok(parsed
            .output
            .into_iter()
            .next()
            .and_then(|o| o.records)
            .map(|r| Rows {
                columns: r
                    .schema
                    .column_schemas
                    .into_iter()
                    .map(|c| c.name)
                    .collect(),
                rows: r.rows,
            })
            .unwrap_or_default())
    }
}

/// `{"output":[{"records":{"schema":{"column_schemas":[{"name":…}]},"rows":[[…]]}}]}`,
/// or `{"code":…,"error":"…"}`. Statements without results have `{"affectedrows":n}` instead of `records`.
#[derive(Deserialize)]
struct Response {
    #[serde(default)]
    output: Vec<Output>,
    code: Option<i64>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Output {
    records: Option<Records>,
}

#[derive(Deserialize)]
struct Records {
    schema: RecordSchema,
    rows: Vec<Vec<serde_json::Value>>,
}

#[derive(Deserialize)]
struct RecordSchema {
    column_schemas: Vec<ColumnSchema>,
}

#[derive(Deserialize)]
struct ColumnSchema {
    name: String,
}
