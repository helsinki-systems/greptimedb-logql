//! Command line and environment configuration.

use std::{net::SocketAddr, path::PathBuf, time::Duration};

use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about)]
pub struct Args {
    /// Address the Loki API listens on
    #[arg(long, env = "LISTEN", default_value = "127.0.0.1:3100")]
    pub listen: SocketAddr,

    /// OTLP gRPC endpoint for traces (needs the `otel` feature)
    #[arg(long, env = "OTEL_ENDPOINT")]
    pub otel_endpoint: Option<String>,

    #[command(flatten)]
    pub greptime: GreptimeConfig,

    #[command(flatten)]
    pub limits: Limits,
}

#[derive(Debug, Clone, clap::Args)]
pub struct GreptimeConfig {
    /// GreptimeDB HTTP API, e.g. `http://127.0.0.1:4000`
    #[arg(
        long = "greptime-url",
        env = "GREPTIME_URL",
        default_value = "http://127.0.0.1:4000"
    )]
    pub url: url::Url,

    #[arg(
        long = "greptime-database",
        env = "GREPTIME_DATABASE",
        default_value = "public"
    )]
    pub database: String,

    /// Table the Loki push API writes to
    #[arg(
        long = "greptime-table",
        env = "GREPTIME_TABLE",
        default_value = "loki_logs"
    )]
    pub table: String,

    /// Column holding the log line
    #[arg(
        long = "greptime-line-column",
        env = "GREPTIME_LINE_COLUMN",
        default_value = "line"
    )]
    pub line_column: String,

    #[arg(long = "greptime-username", env = "GREPTIME_USERNAME")]
    pub username: Option<String>,

    /// File containing the password, read once at startup
    #[arg(long = "greptime-password-file", env = "GREPTIME_PASSWORD_FILE")]
    pub password_file: Option<PathBuf>,

    /// Timeout of a single SQL request
    #[arg(long = "greptime-timeout", env = "GREPTIME_TIMEOUT", default_value = "60s", value_parser = parse_duration)]
    pub timeout: Duration,

    /// How long the table's column list is cached; new labels show up after this
    #[arg(long = "schema-refresh", env = "SCHEMA_REFRESH", default_value = "60s", value_parser = parse_duration)]
    pub schema_refresh: Duration,
}

/// Guards against queries that would pull too much data out of GreptimeDB, and how hard live
/// tailing polls it.
#[derive(Debug, Clone, Copy, clap::Args)]
pub struct Limits {
    /// Most log lines a query returns, whatever `limit` asks for
    #[arg(long, env = "MAX_ENTRIES", default_value_t = 5000)]
    pub max_entries: usize,

    /// Most rows fetched when a pipeline stage can't run in SQL (e.g. `| json | x="y"`)
    #[arg(long, env = "MAX_SCAN_ROWS", default_value_t = 1_000_000)]
    pub max_scan_rows: usize,

    /// Most series a metric query returns
    #[arg(long, env = "MAX_SERIES", default_value_t = 2000)]
    pub max_series: usize,

    /// Most points per series in a range query
    #[arg(long, env = "MAX_POINTS", default_value_t = 11_000)]
    pub max_points: usize,

    /// Most concurrent live tails (`/tail` websockets); more are closed with an error
    #[arg(long, env = "MAX_TAILS", default_value_t = 32)]
    pub max_tails: usize,

    /// How often a live tail polls GreptimeDB for new lines
    #[arg(long, env = "TAIL_POLL_INTERVAL", default_value = "1s", value_parser = parse_duration)]
    pub tail_poll_interval: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_entries: 5000,
            max_scan_rows: 1_000_000,
            max_series: 2000,
            max_points: 11_000,
            max_tails: 32,
            tail_poll_interval: Duration::from_secs(1),
        }
    }
}

/// `60s`, `5m`, `1h`, `500ms`, or plain seconds.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let (num, unit) = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .map_or((s, "s"), |i| s.split_at(i));
    let n: f64 = num.parse().map_err(|_| format!("invalid duration: {s}"))?;
    let secs = match unit {
        "ms" => n / 1000.0,
        "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return Err(format!("invalid duration unit in {s}")),
    };
    Duration::try_from_secs_f64(secs).map_err(|e| format!("invalid duration {s}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("60s"), Ok(Duration::from_secs(60)));
        assert_eq!(parse_duration("5m"), Ok(Duration::from_secs(300)));
        assert_eq!(parse_duration("250ms"), Ok(Duration::from_millis(250)));
        assert_eq!(parse_duration("2"), Ok(Duration::from_secs(2)));
        assert!(parse_duration("1d").is_err());
    }
}
