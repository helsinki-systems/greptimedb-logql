//! Field detection for Logs Drilldown's `detected_fields`, after Loki's `parseDetectedFields`
//! (`pkg/querier/queryrange/detected_fields.go`).

use super::{
    DUPLICATE_SUFFIX, ERROR, ERROR_DETAILS, LogLine,
    convert::{parse_bool, parse_bytes, parse_duration, parse_float},
    flatten_name, json,
    logfmt::{Decoder, Pair},
};

/// Loki's `DetectedFieldType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FieldType {
    Int,
    Float,
    Boolean,
    Duration,
    Bytes,
    String,
}

impl FieldType {
    /// Infers the type of one value, trying int, float, bool, duration and bytes in turn.
    #[must_use]
    pub fn infer(value: &str) -> Self {
        if value.parse::<i64>().is_ok() {
            Self::Int
        } else if parse_float(value).is_ok() {
            Self::Float
        } else if parse_bool(value).is_some() {
            Self::Boolean
        } else if parse_duration(value).is_ok() {
            Self::Duration
        } else if parse_bytes(value).is_ok() {
            Self::Bytes
        } else {
            Self::String
        }
    }

    /// The name Loki's API uses.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Float => "float",
            Self::Boolean => "boolean",
            Self::Duration => "duration",
            Self::Bytes => "bytes",
            Self::String => "string",
        }
    }
}

/// The parser a field came from; Loki reports `parsers: null` for structured metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FieldParser {
    Json,
    Logfmt,
}

impl FieldParser {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Logfmt => "logfmt",
        }
    }
}

/// One field value found on one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedField {
    pub label: String,
    pub value: String,
    /// Inferred from this value alone.
    pub field_type: FieldType,
    /// `None` for structured metadata.
    pub parser: Option<FieldParser>,
    /// For json fields, the keys leading to the value (`["request", "method"]` for
    /// `request_method`); empty otherwise.
    pub json_path: Vec<String>,
}

impl DetectedField {
    fn new(
        label: String,
        value: String,
        parser: Option<FieldParser>,
        json_path: Vec<String>,
    ) -> Self {
        let field_type = FieldType::infer(&value);
        Self {
            label,
            value,
            field_type,
            parser,
            json_path,
        }
    }
}

/// The fields of a line: structured metadata, then what `json` (or, when the line isn't a JSON
/// object, `logfmt`) extracts, then labels a query's parsers already put in `parsed`. Names
/// clashing with stream labels get Loki's `_extracted` suffix.
///
/// Callers aggregate across lines: Loki merges entries by label (a field seen in metadata and
/// json reports `parsers: ["json"]`), counts distinct values for the cardinality and takes the
/// type of the last value it inspected.
#[must_use]
pub fn detect_fields(line: &LogLine) -> Vec<DetectedField> {
    let mut fields: Vec<DetectedField> = line
        .metadata
        .iter()
        .map(|(k, v)| DetectedField::new(k.clone(), v.clone(), None, Vec::new()))
        .collect();
    // Loki treats a query's parsed labels as not being stream labels.
    let clashes = |name: &str| line.stream.contains_key(name) && !line.parsed.contains_key(name);
    let start = fields.len();
    let mut add = |name: String, value: String, parser, path: Vec<String>| {
        if name.is_empty() {
            return;
        }
        let name = if clashes(&name) {
            name + DUPLICATE_SUFFIX
        } else {
            name
        };
        // The first value wins, like the parsers.
        if !fields[start..].iter().any(|f| f.label == name) {
            fields.push(DetectedField::new(name, value, Some(parser), path));
        }
    };
    let parser = if let Ok(json::Value::Object(_, object)) = json::parse(&line.line) {
        json::walk(&object, &mut Vec::new(), &mut |path, value| {
            let json_path = path.iter().map(|p| (*p).to_owned()).collect();
            add(flatten_name(path), value, FieldParser::Json, json_path);
        });
        FieldParser::Json
    } else {
        let mut dec = Decoder::new(&line.line);
        while let Some(pair) = dec.next_pair() {
            if let Pair::Ok(key, value) = pair
                && !value.is_empty()
            {
                add(
                    flatten_name(&[key]),
                    value.replace('\u{fffd}', " "),
                    FieldParser::Logfmt,
                    Vec::new(),
                );
            }
        }
        FieldParser::Logfmt
    };
    for (name, value) in &line.parsed {
        if name != ERROR
            && name != ERROR_DETAILS
            && !fields[start..].iter().any(|f| &f.label == name)
        {
            fields.push(DetectedField::new(
                name.clone(),
                value.clone(),
                Some(parser),
                Vec::new(),
            ));
        }
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infer_like_loki() {
        // Same order of checks as Loki's determineType.
        let cases = [
            ("42", FieldType::Int),
            ("-1", FieldType::Int),
            ("1.5", FieldType::Float),
            ("1e3", FieldType::Float),
            ("true", FieldType::Boolean),
            ("F", FieldType::Boolean),
            ("10ms", FieldType::Duration),
            ("1h30m", FieldType::Duration),
            ("5MB", FieldType::Bytes),
            ("1.5 KiB", FieldType::Bytes),
            ("GET", FieldType::String),
            ("", FieldType::String),
        ];
        for (value, want) in cases {
            assert_eq!(FieldType::infer(value), want, "{value}");
        }
    }

    /// Label, value, type, parser and json path.
    type Row<'a> = (&'a str, &'a str, &'a str, Option<&'a str>, Vec<&'a str>);

    fn summary(fields: &[DetectedField]) -> Vec<Row<'_>> {
        fields
            .iter()
            .map(|f| {
                let path = f.json_path.iter().map(String::as_str).collect();
                (
                    f.label.as_str(),
                    f.value.as_str(),
                    f.field_type.as_str(),
                    f.parser.map(FieldParser::as_str),
                    path,
                )
            })
            .collect()
    }

    #[test]
    fn json_lines() {
        let line = LogLine {
            line: r#"{"app":"x","request":{"method":"GET","took":"10ms","bytes":512},"tags":["a"],"ok":true,"n":null}"#.to_owned(),
            stream: [("app".to_owned(), "svc".to_owned())].into(),
            metadata: [("trace_id".to_owned(), "abc".to_owned())].into(),
            ..LogLine::default()
        };
        assert_eq!(
            summary(&detect_fields(&line)),
            [
                ("trace_id", "abc", "string", None, vec![]),
                ("app_extracted", "x", "string", Some("json"), vec!["app"]),
                (
                    "request_method",
                    "GET",
                    "string",
                    Some("json"),
                    vec!["request", "method"]
                ),
                (
                    "request_took",
                    "10ms",
                    "duration",
                    Some("json"),
                    vec!["request", "took"]
                ),
                (
                    "request_bytes",
                    "512",
                    "int",
                    Some("json"),
                    vec!["request", "bytes"]
                ),
                ("ok", "true", "boolean", Some("json"), vec!["ok"]),
            ]
        );
    }

    #[test]
    fn logfmt_fallback_and_query_labels() {
        let line = LogLine {
            line: "level=info msg=\"hello world\" size=1.5KB empty=".to_owned(),
            parsed: [
                ("custom".to_owned(), "1.5".to_owned()),
                (ERROR.to_owned(), "JSONParserErr".to_owned()),
            ]
            .into(),
            ..LogLine::default()
        };
        assert_eq!(
            summary(&detect_fields(&line)),
            [
                ("level", "info", "string", Some("logfmt"), vec![]),
                ("msg", "hello world", "string", Some("logfmt"), vec![]),
                ("size", "1.5KB", "bytes", Some("logfmt"), vec![]),
                ("custom", "1.5", "float", Some("logfmt"), vec![]),
            ]
        );
    }
}
