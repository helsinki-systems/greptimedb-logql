//! What the engine returns to the API layer, independent of Loki's JSON encoding.

use std::time::Duration;

use crate::{
    engine::{line::Labels, sql::Direction},
    greptime,
};

/// Parameters shared by instant and range queries. Times are unix nanoseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryParams {
    /// Range start (inclusive); for instant queries equal to `end_ns`
    pub start_ns: i64,
    /// Range end (exclusive for log queries); the evaluation time of instant queries
    pub end_ns: i64,
    /// Resolution of range metric queries; ignored for log and instant queries
    pub step: Duration,
    /// Max log lines across all streams; ignored for metric queries
    pub limit: usize,
    pub direction: Direction,
    pub instant: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    Streams(Vec<Stream>),
    Matrix(Vec<Series>),
    Vector(Vec<Sample>),
    Scalar { ts_ns: i64, value: f64 },
}

/// Lines sharing one set of stream (indexed) labels, ordered by the query direction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stream {
    pub labels: Labels,
    pub entries: Vec<Entry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub ts_ns: i64,
    pub line: String,
    /// Structured metadata, incl. `detected_level`
    pub metadata: Labels,
    /// Labels extracted by the pipeline
    pub parsed: Labels,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    pub labels: Labels,
    /// `(ts_ns, value)`, ascending
    pub points: Vec<(i64, f64)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    pub labels: Labels,
    pub ts_ns: i64,
    pub value: f64,
}

/// One entry of Drilldown's `detected_fields`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSummary {
    pub label: String,
    /// Loki's type name: `string int float boolean duration bytes`
    pub field_type: &'static str,
    pub cardinality: u64,
    /// `json`/`logfmt`; empty for structured metadata
    pub parsers: Vec<&'static str>,
    /// Path segments for json fields, e.g. `["request","method"]`
    pub json_path: Vec<String>,
}

/// One entry of Drilldown's `patterns`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pattern {
    /// Loki's pattern syntax: literal text and `<_>` wildcards
    pub pattern: String,
    pub level: String,
    /// `(unix seconds, lines)` per step, ascending
    pub samples: Vec<(i64, u64)>,
}

#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    /// The query is invalid or unsupported (HTTP 400)
    #[error("{0}")]
    BadRequest(String),
    /// A limit from `config::Limits` or on GreptimeDB's response size was hit (HTTP 400)
    #[error("{0}")]
    Limit(String),
    /// GreptimeDB failed (HTTP 500). Queries are validated before SQL is built, so this is
    /// never the user's fault.
    #[error(transparent)]
    Greptime(greptime::Error),
}

impl From<greptime::Error> for QueryError {
    fn from(e: greptime::Error) -> Self {
        match e {
            greptime::Error::TooLarge(_) => Self::Limit(e.to_string()),
            e => Self::Greptime(e),
        }
    }
}
