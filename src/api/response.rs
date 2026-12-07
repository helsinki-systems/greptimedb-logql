//! Loki's JSON encoding of query results (`pkg/util/marshal`).

use std::{borrow::Cow, collections::BTreeMap, time::Duration};

use axum::Json;
use serde::{Serialize, Serializer, ser::SerializeTuple as _};

use crate::engine::{Direction, Entry, FieldSummary, QueryResult, Stream, line::Labels};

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

/// The body of `query` and `query_range`. With `categorize`, entries are 3-tuples carrying
/// structured metadata and parsed labels apart from the stream labels; without, those labels
/// are folded into the stream labels like Loki does for clients that don't ask for it.
pub(crate) fn query(
    result: &QueryResult,
    direction: Direction,
    categorize: bool,
    exec_time: Duration,
) -> Json<Success<impl Serialize + '_>> {
    let (result_type, json, returned) = match result {
        QueryResult::Streams(streams) => {
            let returned = streams.iter().map(|s| s.entries.len()).sum();
            (
                "streams",
                ResultJson::Streams(stream_json(streams, direction, categorize)),
                returned,
            )
        }
        QueryResult::Matrix(series) => {
            let json = series
                .iter()
                .map(|s| SeriesJson {
                    metric: &s.labels,
                    values: s.points.iter().map(|&(t, v)| Point(t, v)).collect(),
                })
                .collect();
            ("matrix", ResultJson::Matrix(json), series.len())
        }
        QueryResult::Vector(samples) => {
            let json = samples
                .iter()
                .map(|s| SampleJson {
                    metric: &s.labels,
                    value: Point(s.ts_ns, s.value),
                })
                .collect();
            ("vector", ResultJson::Vector(json), samples.len())
        }
        QueryResult::Scalar { ts_ns, value } => {
            ("scalar", ResultJson::Scalar(Point(*ts_ns, *value)), 1)
        }
    };
    success(QueryData {
        result_type,
        result: json,
        encoding_flags: categorize.then_some(["categorize-labels"]),
        stats: StatsJson {
            summary: Summary {
                exec_time: exec_time.as_secs_f64(),
                queue_time: 0.0,
                total_entries_returned: returned,
            },
        },
    })
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryData<'a> {
    result_type: &'static str,
    result: ResultJson<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    encoding_flags: Option<[&'static str; 1]>,
    stats: StatsJson,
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
struct StatsJson {
    summary: Summary,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Summary {
    /// Seconds
    exec_time: f64,
    queue_time: f64,
    total_entries_returned: usize,
}

#[derive(Serialize)]
struct StreamJson<'a> {
    stream: Cow<'a, Labels>,
    values: Values<'a>,
}

struct Values<'a> {
    entries: Vec<&'a Entry>,
    categorize: bool,
}

impl Serialize for Values<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.entries.iter().map(|e| EntryJson(e, self.categorize)))
    }
}

/// `["<ns>", "line"]` or `["<ns>", "line", {"structuredMetadata": …, "parsed": …}]`
struct EntryJson<'a>(&'a Entry, bool);

impl<'a> Serialize for EntryJson<'a> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let EntryJson(e, categorize) = *self;
        let mut t = s.serialize_tuple(if categorize { 3 } else { 2 })?;
        t.serialize_element(&e.ts_ns.to_string())?;
        t.serialize_element(&e.line)?;
        if categorize {
            let non_empty = |labels: &'a Labels| Some(labels).filter(|l| !l.is_empty());
            t.serialize_element(&Categories {
                structured_metadata: non_empty(&e.metadata),
                parsed: non_empty(&e.parsed),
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

fn stream_json(streams: &[Stream], direction: Direction, categorize: bool) -> Vec<StreamJson<'_>> {
    if categorize {
        return streams
            .iter()
            .map(|s| StreamJson {
                stream: Cow::Borrowed(&s.labels),
                values: Values {
                    entries: s.entries.iter().collect(),
                    categorize,
                },
            })
            .collect();
    }
    // Entries with different metadata or parsed labels end up in different streams.
    let mut groups: BTreeMap<Cow<'_, Labels>, Vec<&Entry>> = BTreeMap::new();
    for stream in streams {
        for entry in &stream.entries {
            groups
                .entry(merged(&stream.labels, entry))
                .or_default()
                .push(entry);
        }
    }
    groups
        .into_iter()
        .map(|(stream, mut entries)| {
            match direction {
                Direction::Forward => entries.sort_by_key(|e| e.ts_ns),
                Direction::Backward => entries.sort_by_key(|e| std::cmp::Reverse(e.ts_ns)),
            }
            StreamJson {
                stream,
                values: Values {
                    entries,
                    categorize,
                },
            }
        })
        .collect()
}

/// Stream labels plus the entry's metadata and parsed labels.
fn merged<'a>(labels: &'a Labels, entry: &Entry) -> Cow<'a, Labels> {
    if entry.metadata.is_empty() && entry.parsed.is_empty() {
        return Cow::Borrowed(labels);
    }
    let mut all = labels.clone();
    all.extend(
        entry
            .metadata
            .iter()
            .chain(&entry.parsed)
            .map(|(k, v)| (k.clone(), v.clone())),
    );
    Cow::Owned(all)
}

/// A `/tail` message: one stream per entry, in the given order, like Loki's tailer.
/// `categorize` works as for [`query`].
pub(crate) fn tail(entries: &[(Labels, Entry)], categorize: bool) -> serde_json::Result<String> {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Message<'a> {
        streams: Vec<StreamJson<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        encoding_flags: Option<[&'static str; 1]>,
    }
    let streams = entries
        .iter()
        .map(|(labels, entry)| StreamJson {
            stream: if categorize {
                Cow::Borrowed(labels)
            } else {
                merged(labels, entry)
            },
            values: Values {
                entries: vec![entry],
                categorize,
            },
        })
        .collect();
    serde_json::to_string(&Message {
        streams,
        encoding_flags: categorize.then_some(["categorize-labels"]),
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
pub(crate) fn detected_fields(fields: &[FieldSummary], limit: usize) -> Json<impl Serialize + '_> {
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
    #[derive(Serialize)]
    struct Body<'a> {
        fields: Vec<Field<'a>>,
        limit: usize,
    }
    let fields = fields
        .iter()
        .map(|f| Field {
            label: &f.label,
            kind: f.field_type,
            cardinality: f.cardinality,
            parsers: Some(f.parsers.as_slice()).filter(|p| !p.is_empty()),
            json_path: Some(f.json_path.as_slice()).filter(|p| !p.is_empty()),
        })
        .collect();
    Json(Body { fields, limit })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::engine::{Sample, Series};

    const SEC: i64 = 1_000_000_000;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn entry(ts_ns: i64, line: &str, metadata: &[(&str, &str)], parsed: &[(&str, &str)]) -> Entry {
        Entry {
            ts_ns,
            line: line.into(),
            metadata: labels(metadata),
            parsed: labels(parsed),
        }
    }

    /// `data` of the encoded result, without the timing-dependent stats.
    fn data(result: &QueryResult, direction: Direction, categorize: bool) -> Value {
        let mut body =
            serde_json::to_value(&query(result, direction, categorize, Duration::ZERO).0).unwrap();
        assert_eq!(body["status"], "success");
        assert_eq!(body["data"]["stats"]["summary"]["execTime"], 0.0);
        body["data"].as_object_mut().unwrap().remove("stats");
        body["data"].take()
    }

    fn streams() -> QueryResult {
        QueryResult::Streams(vec![
            Stream {
                labels: labels(&[("app", "api")]),
                entries: vec![
                    entry(
                        3 * SEC,
                        "c",
                        &[("detected_level", "error")],
                        &[("status", "500")],
                    ),
                    entry(2 * SEC, "b", &[], &[]),
                    entry(
                        SEC,
                        "a",
                        &[("detected_level", "error")],
                        &[("status", "500")],
                    ),
                ],
            },
            Stream {
                labels: labels(&[("app", "web")]),
                entries: vec![entry(
                    1_700_000_000_123_456_789,
                    "x",
                    &[("trace_id", "t1")],
                    &[],
                )],
            },
        ])
    }

    #[test]
    fn streams_categorized() {
        assert_eq!(
            data(&streams(), Direction::Backward, true),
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
            data(&streams(), Direction::Backward, false),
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
    fn streams_regrouped_in_direction() {
        // Two streams that only differ by a label the merge overrides end up in one.
        let streams = QueryResult::Streams(vec![
            Stream {
                labels: labels(&[("a", "1")]),
                entries: vec![entry(SEC, "x", &[], &[("a", "2")])],
            },
            Stream {
                labels: labels(&[("a", "2")]),
                entries: vec![entry(0, "y", &[], &[]), entry(2 * SEC, "z", &[], &[])],
            },
        ]);
        let got = data(&streams, Direction::Forward, false);
        assert_eq!(
            got["result"],
            json!([{"stream": {"a": "2"}, "values": [["0", "y"], ["1000000000", "x"], ["2000000000", "z"]]}])
        );
        assert_eq!(
            data(&QueryResult::Streams(vec![]), Direction::Forward, true)["result"],
            json!([])
        );
    }

    #[test]
    fn tail_messages() {
        let entries = [
            (
                labels(&[("app", "api")]),
                entry(SEC, "a", &[("pod", "p1")], &[]),
            ),
            (labels(&[("app", "web")]), entry(2 * SEC, "b", &[], &[])),
        ];
        let msg = |categorize| {
            serde_json::from_str::<Value>(&tail(&entries, categorize).unwrap()).unwrap()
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
            data(&matrix, Direction::Backward, true),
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
            data(&vector, Direction::Backward, false),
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
            data(&scalar, Direction::Backward, false),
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
        let body =
            serde_json::to_string(&query(&vector, Direction::Backward, true, Duration::ZERO).0)
                .unwrap();
        assert!(body.starts_with(r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[4000000000,"2"]}]"#), "{body}");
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
