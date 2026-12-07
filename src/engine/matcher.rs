//! Label matchers (`=`, `!=`, `=~`, `!~`) compiled once per query.

use regex::Regex;

use super::QueryError;
use crate::logql::ast::{MatchOp, Matcher};

/// A regex that must match the whole value, with `.` matching newlines, like Loki's label
/// regexes.
pub fn anchored(re: &str) -> Result<Regex, regex::Error> {
    Regex::new(&format!("^(?s:{re})$"))
}

/// Compiles a stream selector.
pub fn compile(selector: &[Matcher]) -> Result<Vec<LabelMatcher>, QueryError> {
    selector
        .iter()
        .map(LabelMatcher::new)
        .collect::<Result<_, _>>()
        .map_err(|e| QueryError::BadRequest(format!("invalid regex: {e}")))
}

/// A compiled [`Matcher`].
#[derive(Debug, Clone)]
pub struct LabelMatcher {
    pub name: String,
    pub op: MatchOp,
    pub value: String,
    /// Anchored, for `=~` and `!~`
    re: Option<Regex>,
}

impl LabelMatcher {
    pub fn new(m: &Matcher) -> Result<Self, regex::Error> {
        let re = match m.op {
            MatchOp::Re | MatchOp::Nre => Some(anchored(&m.value)?),
            MatchOp::Eq | MatchOp::Neq => None,
        };
        Ok(Self {
            name: m.name.clone(),
            op: m.op,
            value: m.value.clone(),
            re,
        })
    }

    /// The anchored regex of `=~` and `!~`.
    #[must_use]
    pub fn regex(&self) -> Option<&Regex> {
        self.re.as_ref()
    }

    /// Whether a label with `value` passes; a missing label has the value `""`.
    #[must_use]
    pub fn matches(&self, value: &str) -> bool {
        match (&self.re, self.op) {
            (Some(re), MatchOp::Nre) => !re.is_match(value),
            (Some(re), _) => re.is_match(value),
            (None, MatchOp::Neq) => self.value != value,
            (None, _) => self.value == value,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matcher(op: MatchOp, value: &str) -> LabelMatcher {
        LabelMatcher::new(&Matcher {
            name: "x".into(),
            op,
            value: value.into(),
        })
        .unwrap()
    }

    #[test]
    fn matches_whole_values() {
        assert!(matcher(MatchOp::Eq, "a").matches("a"));
        assert!(matcher(MatchOp::Neq, "a").matches(""));
        assert!(matcher(MatchOp::Re, "a|b").matches("b"));
        assert!(!matcher(MatchOp::Re, "a").matches("ab"));
        assert!(matcher(MatchOp::Re, "a.b").matches("a\nb"));
        assert!(matcher(MatchOp::Nre, "a+").matches(""));
        assert!(
            LabelMatcher::new(&Matcher {
                name: "x".into(),
                op: MatchOp::Re,
                value: "(".into(),
            })
            .is_err()
        );
    }
}
