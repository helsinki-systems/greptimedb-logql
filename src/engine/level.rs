//! `detected_level`, the level Loki derives for every line.
//!
//! SQL (`sql.rs`) and the Rust pipeline both evaluate it and must agree, so both build on
//! [`ALIASES`] and [`RULES`]. GreptimeDB evaluates regexes with the same `regex` crate.

use std::sync::LazyLock;

use regex::Regex;

pub const LABEL: &str = "detected_level";
/// Columns or labels that, when set, name the level directly.
pub const LEVEL_FIELDS: &[&str] = &["level", "severity", "lvl", "loglevel"];
pub const UNKNOWN: &str = "unknown";

/// Spellings of a level label value and the level they mean, compared lowercased.
pub const ALIASES: &[(&str, &str)] = &[
    ("emerg", "critical"),
    ("emergency", "critical"),
    ("alert", "critical"),
    ("crit", "critical"),
    ("critical", "critical"),
    ("fatal", "critical"),
    ("panic", "critical"),
    ("err", "error"),
    ("eror", "error"),
    ("error", "error"),
    ("warn", "warn"),
    ("warning", "warn"),
    ("notice", "info"),
    ("info", "info"),
    ("information", "info"),
    ("informational", "info"),
    ("dbug", "debug"),
    ("debug", "debug"),
    ("trace", "trace"),
];

/// Without a level field, the first rule whose regex matches the line wins.
pub const RULES: &[(&str, &str)] = &[
    (
        "critical",
        r"(?i)\b(crit|critical|fatal|panic|emerg|emergency)\b",
    ),
    ("error", r"(?i)\b(err|error|exception)\b"),
    ("warn", r"(?i)\b(warn|warning)\b"),
    ("info", r"(?i)\b(info|notice)\b"),
    ("debug", r"(?i)\bdebug\b"),
    ("trace", r"(?i)\btrace\b"),
];

static COMPILED: LazyLock<Vec<(&'static str, Regex)>> = LazyLock::new(|| {
    RULES
        .iter()
        .filter_map(|(level, re)| Regex::new(re).ok().map(|re| (*level, re)))
        .collect()
});

/// Maps a level field's value to Loki's level names; other values pass through lowercased.
#[must_use]
pub fn normalize(value: &str) -> String {
    let lower = value.trim().to_lowercase();
    ALIASES
        .iter()
        .find(|(from, _)| *from == lower)
        .map_or(lower, |(_, to)| (*to).to_owned())
}

/// The level of a line given its level field, if any.
#[must_use]
pub fn detect(level_field: Option<&str>, line: &str) -> String {
    if let Some(v) = level_field.filter(|v| !v.trim().is_empty()) {
        return normalize(v);
    }
    COMPILED
        .iter()
        .find(|(_, re)| re.is_match(line))
        .map_or_else(|| UNKNOWN.to_owned(), |(level, _)| (*level).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_rules_compile() {
        assert_eq!(COMPILED.len(), RULES.len());
    }

    #[test]
    fn field_wins_over_line() {
        assert_eq!(detect(Some("WARNING"), "error everywhere"), "warn");
        assert_eq!(detect(Some(" "), "an error"), "error");
    }

    #[test]
    fn line_keywords() {
        assert_eq!(detect(None, "[request] INFO: Matched route"), "info");
        assert_eq!(detect(None, "FATAL: out of memory, error"), "critical");
        assert_eq!(detect(None, "errors happen"), "unknown");
        assert_eq!(detect(None, "level=debug msg=x"), "debug");
    }
}
