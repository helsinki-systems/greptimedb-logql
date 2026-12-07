//! `detected_level`, the level Loki's distributor derives for every line
//! (`pkg/distributor/field_detection.go`). The first of these wins:
//!
//! 1. `detected_level` in structured metadata
//! 2. the first [`FIELDS`] stream label
//! 3. the first [`FIELDS`] structured metadata entry
//! 4. a level field in the line ([`LINE_FIELD`]) naming one of [`LEVELS`]
//! 5. the leftmost level keyword in the line ([`KEYWORD`])
//! 6. `unknown`
//!
//! 1-3 are normalized: known spellings become the level, other values stay as they are.
//! Unlike Loki, 4 is a regex instead of a JSON/logfmt parse, and OTLP severity numbers are
//! ignored.
//!
//! SQL (`sql::detected_level`) and [`detect`] must agree, so both build on the tables and
//! regexes here. GreptimeDB evaluates regexes with the same `regex` crate.

use std::sync::LazyLock;

use regex::Regex;

use super::line::Labels;

pub const LABEL: &str = "detected_level";
pub const UNKNOWN: &str = "unknown";

/// Labels naming the level, by priority: Loki's defaults without `log.level`, which can't be a
/// label column (and `json_get_string` would read it as a path).
pub const FIELDS: &[&str] = &[
    "level",
    "LEVEL",
    "Level",
    "severity",
    "SEVERITY",
    "Severity",
    "SeverityText",
    "lvl",
    "LVL",
    "Lvl",
    "severity_text",
    "Severity_Text",
    "SEVERITY_TEXT",
];

/// Spellings of a level, compared lowercased, and the level they mean.
pub const LEVELS: &[(&str, &str)] = &[
    ("trace", "trace"),
    ("trc", "trace"),
    ("debug", "debug"),
    ("dbg", "debug"),
    ("info", "info"),
    ("inf", "info"),
    ("information", "info"),
    ("warn", "warn"),
    ("wrn", "warn"),
    ("warning", "warn"),
    ("error", "error"),
    ("err", "error"),
    ("critical", "critical"),
    ("fatal", "fatal"),
];

/// One-letter spellings, only understood in labels.
pub const SHORT_LEVELS: &[(&str, &str)] = &[
    ("d", "debug"),
    ("i", "info"),
    ("w", "warn"),
    ("e", "error"),
    ("c", "critical"),
];

/// A JSON string or logfmt field holding the level; group 1 is the value.
pub const LINE_FIELD: &str = r#"(?i)(?:^|[\s{,])(?:"(?:level|log\.level|severity|severitytext|severity_text|lvl)"\s*:\s*"|(?:level|log\.level|severity|severitytext|severity_text|lvl)="?)(\w+)"#;

/// A level keyword between Loki's word delimiters; group 1 is the keyword (one of [`LEVELS`]).
pub const KEYWORD: &str = r#"(?i)(?:^|[ \t\n\[({"'=|])(critical|debug|error|err|fatal|info|trace|warning|warn)(?:$|[ \t\n\[\](){}:,!"'=|])"#;

static LINE_FIELD_RE: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new(LINE_FIELD).ok());
static KEYWORD_RE: LazyLock<Option<Regex>> = LazyLock::new(|| Regex::new(KEYWORD).ok());

/// The level a spelling from [`LEVELS`] means.
fn known(value: &str) -> Option<&'static str> {
    let lower = value.to_lowercase();
    LEVELS
        .iter()
        .find(|(from, _)| *from == lower)
        .map(|(_, to)| *to)
}

/// A level label's value as Loki normalizes it.
fn normalize(value: &str) -> String {
    let lower = value.to_lowercase();
    known(value)
        .or_else(|| {
            SHORT_LEVELS
                .iter()
                .find(|(from, _)| *from == lower)
                .map(|(_, to)| *to)
        })
        .map_or_else(|| value.to_owned(), str::to_owned)
}

/// The level of a line with these stream labels and structured metadata.
#[must_use]
pub fn detect(stream: &Labels, metadata: &Labels, line: &str) -> String {
    let get = |labels: &Labels, name: &str| labels.get(name).filter(|v| !v.is_empty()).cloned();
    let label = get(metadata, LABEL)
        .or_else(|| FIELDS.iter().find_map(|f| get(stream, f)))
        .or_else(|| FIELDS.iter().find_map(|f| get(metadata, f)));
    if let Some(v) = label {
        return normalize(&v);
    }
    let captured = |re: Option<&Regex>| known(re?.captures(line)?.get(1)?.as_str());
    captured(LINE_FIELD_RE.as_ref())
        .or_else(|| captured(KEYWORD_RE.as_ref()))
        .unwrap_or(UNKNOWN)
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn line(l: &str) -> String {
        detect(&Labels::new(), &Labels::new(), l)
    }

    #[test]
    fn regexes_compile() {
        assert!(LINE_FIELD_RE.is_some() && KEYWORD_RE.is_some());
    }

    #[test]
    fn labels_before_line() {
        let none = Labels::new();
        let stream = labels(&[("level", "WARNING"), ("lvl", "x")]);
        assert_eq!(detect(&stream, &none, "error"), "warn");
        assert_eq!(detect(&labels(&[("Severity", "E")]), &none, "x"), "error");
        assert_eq!(
            detect(&labels(&[("level", "Custom")]), &none, "x"),
            "Custom"
        );
        let meta = labels(&[("detected_level", "ERR"), ("level", "info")]);
        assert_eq!(detect(&stream, &meta, "x"), "error");
        assert_eq!(detect(&none, &labels(&[("lvl", "dbg")]), "error"), "debug");
        assert_eq!(detect(&stream, &labels(&[("level", "info")]), "x"), "warn");
    }

    #[test]
    fn line_field_then_keywords() {
        assert_eq!(line(r#"level=info msg="retrying after error""#), "info");
        assert_eq!(
            line(r#"{"level":"debug","msg":"cache warn threshold"}"#),
            "debug"
        );
        assert_eq!(line(r#"{"Severity": "WARN"}"#), "warn");
        // Unknown field values fall back to keywords; one-letter spellings don't count.
        assert_eq!(line(r#"level=custom msg="disk error""#), "error");
        assert_eq!(line("lvl=e x"), "unknown");
    }

    #[test]
    fn leftmost_keyword() {
        assert_eq!(line("[request] INFO: Matched route, error"), "info");
        assert_eq!(line("FATAL: out of memory, error"), "fatal");
        assert_eq!(line("warning: disk full"), "warn");
        assert_eq!(line("errors happen, misc:error"), "unknown");
        assert_eq!(line("Exception in thread main"), "unknown");
    }
}
