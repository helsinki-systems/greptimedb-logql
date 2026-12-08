//! Loki's JSON encoding of query results (`pkg/util/marshal`).

use std::{borrow::Cow, collections::BTreeMap};

use axum::Json;
use serde::{Serialize, Serializer, ser::SerializeTuple as _};
use serde_json::{Value, json};

use crate::engine::{
    FieldSummary, QueryResult,
    line::{Labels, LogLine},
};

#[derive(Debug, Serialize)]
pub(crate) struct Success<T> {
    status: &'static str,
    data: T,
}

/// `{"status":"success","data":…}`
pub(crate) fn success<T: Serialize>(data: T) -> Json<Success<T>> {
    Json(Success {
        status: "success",
        data,
    })
}

/// The body of `query` and `query_range`. With `categorize`, entries are 3-tuples that carry
/// structured metadata and parsed labels separately from the stream labels. Without it, those
/// labels are merged into the stream labels, as Loki does for clients that don't ask for them.
pub(crate) fn query(result: &QueryResult, categorize: bool) -> Json<Success<impl Serialize + '_>> {
    let (result_type, json) = match result {
        QueryResult::Streams(lines) => ("streams", ResultJson::Streams(streams(lines, categorize))),
        QueryResult::Matrix(series) => {
            let json = series
                .iter()
                .map(|s| SeriesJson {
                    metric: &s.labels,
                    values: s.points.iter().map(|&(t, v)| Point(t, v)).collect(),
                })
                .collect();
            ("matrix", ResultJson::Matrix(json))
        }
        QueryResult::Vector(samples) => {
            let json = samples
                .iter()
                .map(|s| SampleJson {
                    metric: &s.labels,
                    value: Point(s.ts_ns, s.value),
                })
                .collect();
            ("vector", ResultJson::Vector(json))
        }
        QueryResult::Scalar { ts_ns, value } => {
            ("scalar", ResultJson::Scalar(Point(*ts_ns, *value)))
        }
    };
    success(QueryData {
        result_type,
        encoding_flags: categorize.then_some(["categorize-labels"]),
        result: json,
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryData<'a> {
    result_type: &'static str,
    /// Grafana's parser reads `result` in one pass, so the flags have to come first.
    #[serde(skip_serializing_if = "Option::is_none")]
    encoding_flags: Option<[&'static str; 1]>,
    result: ResultJson<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum ResultJson<'a> {
    Streams(Vec<StreamJson<'a>>),
    Matrix(Vec<SeriesJson<'a>>),
    Vector(Vec<SampleJson<'a>>),
    Scalar(Point),
}

#[derive(Serialize)]
struct StreamJson<'a> {
    stream: Cow<'a, Labels>,
    values: Vec<EntryJson<'a>>,
}

/// `["<ns>", "line"]` or `["<ns>", "line", {"structuredMetadata": …, "parsed": …}]`
struct EntryJson<'a>(&'a LogLine, bool);

impl<'a> Serialize for EntryJson<'a> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let EntryJson(l, categorize) = *self;
        let mut t = s.serialize_tuple(if categorize { 3 } else { 2 })?;
        t.serialize_element(&l.ts_ns.to_string())?;
        t.serialize_element(&l.line)?;
        if categorize {
            let non_empty = |labels: &'a Labels| Some(labels).filter(|l| !l.is_empty());
            t.serialize_element(&Categories {
                structured_metadata: non_empty(&l.metadata),
                parsed: non_empty(&l.parsed),
            })?;
        }
        t.end()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Categories<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    structured_metadata: Option<&'a Labels>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parsed: Option<&'a Labels>,
}

/// `lines` grouped into streams sorted by labels. Each stream keeps the lines' query order.
/// Without `categorize`, lines with different metadata or parsed labels end up in different
/// streams.
fn streams(lines: &[LogLine], categorize: bool) -> Vec<StreamJson<'_>> {
    let mut groups: BTreeMap<Cow<'_, Labels>, Vec<EntryJson<'_>>> = BTreeMap::new();
    for line in lines {
        groups
            .entry(stream(line, categorize))
            .or_default()
            .push(EntryJson(line, categorize));
    }
    groups
        .into_iter()
        .map(|(stream, values)| StreamJson { stream, values })
        .collect()
}

/// The stream labels. Without `categorize`, they include metadata and parsed labels too.
fn stream(line: &LogLine, categorize: bool) -> Cow<'_, Labels> {
    if categorize || (line.metadata.is_empty() && line.parsed.is_empty()) {
        Cow::Borrowed(&line.stream)
    } else {
        Cow::Owned(line.all_labels())
    }
}

/// A `/tail` message: one stream per line, in the given order, like Loki's tailer.
/// `categorize` works as for [`query`].
pub(crate) fn tail(lines: &[LogLine], categorize: bool) -> serde_json::Result<String> {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Message<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        encoding_flags: Option<[&'static str; 1]>,
        streams: Vec<StreamJson<'a>>,
    }
    let streams = lines
        .iter()
        .map(|line| StreamJson {
            stream: stream(line, categorize),
            values: vec![EntryJson(line, categorize)],
        })
        .collect();
    serde_json::to_string(&Message {
        encoding_flags: categorize.then_some(["categorize-labels"]),
        streams,
    })
}

#[derive(Serialize)]
struct SeriesJson<'a> {
    metric: &'a Labels,
    values: Vec<Point>,
}

#[derive(Serialize)]
struct SampleJson<'a> {
    metric: &'a Labels,
    value: Point,
}

/// `[<unix seconds>, "<value>"]`, timestamps at millisecond precision like Prometheus.
struct Point(i64, f64);

impl Serialize for Point {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut t = s.serialize_tuple(2)?;
        let ms = self.0.div_euclid(1_000_000);
        if ms.rem_euclid(1000) == 0 {
            t.serialize_element(&ms.div_euclid(1000))?;
        } else {
            #[allow(clippy::cast_precision_loss)] // millisecond timestamps are far below 2^53
            t.serialize_element(&(ms as f64 / 1000.0))?;
        }
        t.serialize_element(&format_value(self.1))?;
        t.end()
    }
}

/// Prometheus' sample formatting: shortest round-trip decimal, `NaN`, `+Inf`, `-Inf`.
pub(crate) fn format_value(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v.is_infinite() {
        (if v > 0.0 { "+Inf" } else { "-Inf" }).into()
    } else {
        v.to_string()
    }
}

/// Body of `detected_fields`.
pub(crate) fn detected_fields(fields: &[FieldSummary], limit: usize) -> Json<Value> {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Field<'a> {
        label: &'a str,
        #[serde(rename = "type")]
        kind: &'a str,
        cardinality: u64,
        /// `null` for structured metadata
        parsers: Option<&'a [&'static str]>,
        #[serde(skip_serializing_if = "Option::is_none")]
        json_path: Option<&'a [String]>,
    }
    let fields: Vec<_> = fields
        .iter()
        .map(|f| Field {
            label: &f.label,
            kind: f.field_type,
            cardinality: f.cardinality,
            parsers: Some(f.parsers.as_slice()).filter(|p| !p.is_empty()),
            json_path: Some(f.json_path.as_slice()).filter(|p| !p.is_empty()),
        })
        .collect();
    Json(json!({ "fields": fields, "limit": limit }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Sample, Series, line::labels};

    const SEC: i64 = 1_000_000_000;

    fn line(
        ts_ns: i64,
        stream: &[(&str, &str)],
        line: &str,
        metadata: &[(&str, &str)],
        parsed: &[(&str, &str)],
    ) -> LogLine {
        LogLine {
            ts_ns,
            line: line.into(),
            stream: labels(stream),
            metadata: labels(metadata),
            parsed: labels(parsed),
        }
    }

    /// The response's `data`. Grafana needs `encodingFlags` before `result`, which `Value`
    /// can't show, so the text is checked for it.
    fn data(result: &QueryResult, categorize: bool) -> Value {
        let text = serde_json::to_string(&query(result, categorize).0).unwrap();
        if categorize {
            assert!(text.find("encodingFlags").unwrap() < text.find("\"result\"").unwrap());
        }
        let mut body: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(body["status"], "success");
        body["data"].take()
    }

    /// Newest first.
    fn streams() -> QueryResult {
        let api = &[("app", "api")];
        let error = &[("detected_level", "error")];
        let status = &[("status", "500")];
        QueryResult::Streams(vec![
            line(
                1_700_000_000_123_456_789,
                &[("app", "web")],
                "x",
                &[("trace_id", "t1")],
                &[],
            ),
            line(3 * SEC, api, "c", error, status),
            line(2 * SEC, api, "b", &[], &[]),
            line(SEC, api, "a", error, status),
        ])
    }

    #[test]
    fn streams_categorized() {
        assert_eq!(
            data(&streams(), true),
            json!({
                "resultType": "streams",
                "encodingFlags": ["categorize-labels"],
                "result": [
                    {"stream": {"app": "api"}, "values": [
                        ["3000000000", "c", {"structuredMetadata": {"detected_level": "error"}, "parsed": {"status": "500"}}],
                        ["2000000000", "b", {}],
                        ["1000000000", "a", {"structuredMetadata": {"detected_level": "error"}, "parsed": {"status": "500"}}],
                    ]},
                    {"stream": {"app": "web"}, "values": [
                        ["1700000000123456789", "x", {"structuredMetadata": {"trace_id": "t1"}}],
                    ]},
                ],
            })
        );
    }

    #[test]
    fn streams_folded() {
        assert_eq!(
            data(&streams(), false),
            json!({
                "resultType": "streams",
                "result": [
                    {"stream": {"app": "api"}, "values": [["2000000000", "b"]]},
                    {"stream": {"app": "api", "detected_level": "error", "status": "500"}, "values": [
                        ["3000000000", "c"],
                        ["1000000000", "a"],
                    ]},
                    {"stream": {"app": "web", "trace_id": "t1"}, "values": [["1700000000123456789", "x"]]},
                ],
            })
        );
    }

    #[test]
    fn streams_regrouped() {
        // Two streams that only differ by a label the merge overrides end up in one.
        let streams = QueryResult::Streams(vec![
            line(0, &[("a", "2")], "y", &[], &[]),
            line(SEC, &[("a", "1")], "x", &[], &[("a", "2")]),
            line(2 * SEC, &[("a", "2")], "z", &[], &[]),
        ]);
        assert_eq!(
            data(&streams, false)["result"],
            json!([{"stream": {"a": "2"}, "values": [["0", "y"], ["1000000000", "x"], ["2000000000", "z"]]}])
        );
        assert_eq!(
            data(&QueryResult::Streams(vec![]), true)["result"],
            json!([])
        );
    }

    #[test]
    fn tail_messages() {
        let lines = [
            line(SEC, &[("app", "api")], "a", &[("pod", "p1")], &[]),
            line(2 * SEC, &[("app", "web")], "b", &[], &[]),
        ];
        let msg = |categorize| {
            let text = tail(&lines, categorize).unwrap();
            if categorize {
                assert!(text.find("encodingFlags").unwrap() < text.find("streams").unwrap());
            }
            serde_json::from_str::<Value>(&text).unwrap()
        };
        assert_eq!(
            msg(false),
            json!({"streams": [
                {"stream": {"app": "api", "pod": "p1"}, "values": [["1000000000", "a"]]},
                {"stream": {"app": "web"}, "values": [["2000000000", "b"]]},
            ]})
        );
        assert_eq!(
            msg(true),
            json!({
                "streams": [
                    {"stream": {"app": "api"}, "values": [["1000000000", "a", {"structuredMetadata": {"pod": "p1"}}]]},
                    {"stream": {"app": "web"}, "values": [["2000000000", "b", {}]]},
                ],
                "encodingFlags": ["categorize-labels"],
            })
        );
    }

    #[test]
    fn matrix_vector_scalar() {
        let matrix = QueryResult::Matrix(vec![Series {
            labels: labels(&[("level", "info")]),
            points: vec![
                (1_700_000_000 * SEC, 1.0),
                (1_700_000_060 * SEC + 500_000_000, 0.1),
                (1_700_000_120_001_999_999, 2.5e-7),
            ],
        }]);
        assert_eq!(
            data(&matrix, true),
            json!({
                "resultType": "matrix",
                "encodingFlags": ["categorize-labels"],
                "result": [{"metric": {"level": "info"}, "values": [
                    [1_700_000_000, "1"],
                    [1_700_000_060.5, "0.1"],
                    [1_700_000_120.001, "0.00000025"],
                ]}],
            })
        );

        let vector = QueryResult::Vector(vec![
            Sample {
                labels: labels(&[]),
                ts_ns: 4_000_000_000 * SEC,
                value: 2.0,
            },
            Sample {
                labels: labels(&[("a", "b")]),
                ts_ns: -1_500_000_000,
                value: f64::NAN,
            },
        ]);
        assert_eq!(
            data(&vector, false),
            json!({
                "resultType": "vector",
                "result": [
                    {"metric": {}, "value": [4_000_000_000_i64, "2"]},
                    {"metric": {"a": "b"}, "value": [-1.5, "NaN"]},
                ],
            })
        );

        let scalar = QueryResult::Scalar {
            ts_ns: 10 * SEC,
            value: f64::INFINITY,
        };
        assert_eq!(
            data(&scalar, false),
            json!({"resultType": "scalar", "result": [10, "+Inf"]})
        );
    }

    #[test]
    fn health_check_shape() {
        let vector = QueryResult::Vector(vec![Sample {
            labels: Labels::new(),
            ts_ns: 4_000_000_000 * SEC,
            value: 2.0,
        }]);
        let body = serde_json::to_string(&query(&vector, true).0).unwrap();
        assert!(body.starts_with(r#"{"status":"success","data":{"resultType":"vector","encodingFlags":["categorize-labels"],"result":[{"metric":{},"value":[4000000000,"2"]}]"#), "{body}");
    }

    #[test]
    fn values() {
        for (v, want) in [
            (2.0, "2"),
            (-0.5, "-0.5"),
            (0.1 + 0.2, "0.30000000000000004"),
            (1e21, "1000000000000000000000"),
            (1.5e-7, "0.00000015"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "+Inf"),
            (f64::NEG_INFINITY, "-Inf"),
        ] {
            assert_eq!(format_value(v), want);
        }
    }

    #[test]
    fn fields() {
        let fields = [
            FieldSummary {
                label: "status".into(),
                field_type: "int",
                cardinality: 5,
                parsers: vec!["logfmt"],
                json_path: vec![],
            },
            FieldSummary {
                label: "method".into(),
                field_type: "string",
                cardinality: 4,
                parsers: vec!["json"],
                json_path: vec!["request".into(), "method".into()],
            },
            FieldSummary {
                label: "pod".into(),
                field_type: "string",
                cardinality: 3,
                parsers: vec![],
                json_path: vec![],
            },
        ];
        assert_eq!(
            serde_json::to_value(&detected_fields(&fields, 1000).0).unwrap(),
            json!({
                "fields": [
                    {"label": "status", "type": "int", "cardinality": 5, "parsers": ["logfmt"]},
                    {"label": "method", "type": "string", "cardinality": 4, "parsers": ["json"], "jsonPath": ["request", "method"]},
                    {"label": "pod", "type": "string", "cardinality": 3, "parsers": null},
                ],
                "limit": 1000,
            })
        );
    }
}
