//! `| logfmt`. The decoder accepts go-logfmt's syntax (MIT, see `THIRD_PARTY_NOTICES`). Like
//! Loki, it reports a malformed pair and continues with the next one.

use std::borrow::Cow;

use super::{DUPLICATE_SUFFIX, ERR_LOGFMT, LogLine, flatten_name, json, set_err, set_extracted};

/// Result of scanning one `key=value` pair.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Pair<'a> {
    Ok(&'a str, Cow<'a, str>),
    /// Malformed; the decoder recorded the error and skipped to the next space.
    Bad,
}

#[derive(Debug)]
pub(super) struct Decoder<'a> {
    line: &'a str,
    pos: usize,
    err: Option<String>,
}

/// Length of the bare word at the start of `s`. Words end at whitespace, control bytes, `=`
/// and `"`.
fn word_len(s: &[u8]) -> usize {
    s.iter()
        .position(|&c| c <= b' ' || c == b'=' || c == b'"')
        .unwrap_or(s.len())
}

impl<'a> Decoder<'a> {
    pub(super) fn new(line: &'a str) -> Self {
        Self {
            line,
            pos: 0,
            err: None,
        }
    }

    /// The last syntax error, formatted like Loki's.
    pub(super) fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }

    fn rest(&self) -> &'a [u8] {
        self.line.as_bytes().get(self.pos..).unwrap_or_default()
    }

    /// Consumes the next `n` bytes, which end at an ASCII byte or the end of the line.
    fn take(&mut self, n: usize) -> &'a str {
        let text = self.line.get(self.pos..self.pos + n).unwrap_or_default();
        self.pos += n;
        text
    }

    /// Records a syntax error at the current position, counting from 1.
    fn error(&mut self, msg: impl std::fmt::Display) {
        self.err = Some(format!(
            "logfmt syntax error at pos {} : {msg}",
            self.pos + 1
        ));
    }

    /// Reports the current byte as unexpected and drops the rest of the word, so that decoding
    /// resumes at the next pair.
    fn reject(&mut self) -> Pair<'a> {
        let rest = self.rest();
        let c = rest.first().copied().unwrap_or_default();
        self.error(format_args!("unexpected {:?}", char::from(c)));
        self.pos += rest.iter().position(|&c| c <= b' ').unwrap_or(rest.len());
        Pair::Bad
    }

    /// The next pair, or `None` at the end of the line.
    pub(super) fn next_pair(&mut self) -> Option<Pair<'a>> {
        self.pos += self.rest().iter().position(|&c| c > b' ')?;
        let key = self.take(word_len(self.rest()));
        match self.rest().first() {
            None => return Some(Pair::Ok(key, Cow::Borrowed(""))),
            Some(&c) if c <= b' ' => return Some(Pair::Ok(key, Cow::Borrowed(""))),
            Some(b'"') => return Some(self.reject()),
            Some(_) if key.is_empty() => return Some(self.reject()),
            Some(_) => self.pos += 1, // '='
        }
        if self.rest().first() == Some(&b'"') {
            return Some(self.quoted().map_or(Pair::Bad, |v| Pair::Ok(key, v)));
        }
        let value = self.take(word_len(self.rest()));
        if matches!(self.rest().first(), Some(b'=' | b'"')) {
            return Some(self.reject());
        }
        Some(Pair::Ok(key, Cow::Borrowed(value)))
    }

    /// The quoted value at the current position; `None` after a syntax error.
    fn quoted(&mut self) -> Option<Cow<'a, str>> {
        let body = self.rest().get(1..).unwrap_or_default();
        // The closing quote is the first one that no backslash escapes.
        let mut i = 0;
        let mut has_escapes = false;
        while body.get(i).is_some_and(|&c| c != b'"') {
            if body.get(i) == Some(&b'\\') {
                has_escapes = true;
                i += 1;
            }
            i += 1;
        }
        if i >= body.len() {
            self.pos = self.line.len();
            self.error("unterminated quoted value");
            return None;
        }
        self.pos += 1;
        let raw = self.take(i);
        self.pos += 1;
        if !has_escapes {
            return Some(Cow::Borrowed(raw));
        }
        let value = json::unescape(raw);
        if value.is_none() {
            self.error("invalid quoted value");
        }
        value.map(Cow::Owned)
    }
}

#[derive(Debug)]
pub(super) struct LogfmtParser {
    strict: bool,
    keep_empty: bool,
    /// `label="key"` pairs; empty means all keys.
    params: Vec<(String, String)>,
}

impl LogfmtParser {
    pub(super) fn new(strict: bool, keep_empty: bool, params: &[(String, String)]) -> Self {
        Self {
            strict,
            keep_empty,
            params: params.to_vec(),
        }
    }

    pub(super) fn process(&self, line: &mut LogLine) {
        let text = std::mem::take(&mut line.line);
        let mut dec = Decoder::new(&text);
        while let Some(pair) = dec.next_pair() {
            let Pair::Ok(key, value) = pair else {
                if self.strict {
                    break;
                }
                continue;
            };
            let key = flatten_name(&[key]);
            if key.is_empty() {
                continue;
            }
            if self.params.is_empty() {
                if self.keep_empty || !value.is_empty() {
                    set_extracted(line, key, value.replace('\u{fffd}', " "));
                }
            } else {
                self.set_param(line, &key, &value);
            }
        }
        // Every requested label exists afterwards, empty when the key is missing.
        for (label, _) in &self.params {
            if !line.parsed.contains_key(label)
                && !line.stream.contains_key(label)
                && !line.metadata.contains_key(label)
            {
                line.parsed.insert(label.clone(), String::new());
            }
        }
        if self.strict
            && let Some(err) = dec.err()
        {
            set_err(line, ERR_LOGFMT, Some(err.to_owned()));
        }
        line.line = text;
    }

    /// With params, a later duplicate key overwrites an earlier one, except for labels renamed
    /// because a stream label or structured metadata holds the name (Loki's behaviour).
    fn set_param(&self, line: &mut LogLine, key: &str, value: &str) {
        let value = if value.contains('\u{fffd}') {
            ""
        } else {
            value
        };
        for (label, _) in self.params.iter().filter(|(_, k)| k == key) {
            if line.stream.contains_key(label) || line.metadata.contains_key(label) {
                let renamed = format!("{label}{DUPLICATE_SUFFIX}");
                line.parsed
                    .entry(renamed)
                    .or_insert_with(|| value.to_owned());
            } else {
                line.parsed.insert(label.clone(), value.to_owned());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pairs (`None` for malformed ones) and the last error.
    type Scanned<'a> = (Vec<Option<(&'a str, String)>>, Option<String>);

    fn pairs(line: &str) -> Scanned<'_> {
        let mut dec = Decoder::new(line);
        let mut out = Vec::new();
        while let Some(p) = dec.next_pair() {
            out.push(match p {
                Pair::Ok(k, v) => Some((k, v.into_owned())),
                Pair::Bad => None,
            });
        }
        (out, dec.err().map(str::to_owned))
    }

    #[test]
    fn decoder() {
        let ok = |k: &'static str, v: &str| Some((k, v.to_owned()));
        // Inputs from go-logfmt's decode tests.
        assert_eq!(
            pairs(r#"a=1 b="bar" ƒ=2h3s r="esc\t" d x=sf "#),
            (
                vec![
                    ok("a", "1"),
                    ok("b", "bar"),
                    ok("ƒ", "2h3s"),
                    ok("r", "esc\t"),
                    ok("d", ""),
                    ok("x", "sf")
                ],
                None
            )
        );
        assert_eq!(
            pairs("y=f\"o x=1"),
            (
                vec![None, ok("x", "1")],
                Some("logfmt syntax error at pos 4 : unexpected '\"'".to_owned())
            )
        );
        assert_eq!(
            pairs("=a b=1"),
            (
                vec![None, ok("b", "1")],
                Some("logfmt syntax error at pos 1 : unexpected '='".to_owned())
            )
        );
        assert_eq!(
            pairs(r#"a="unterminated"#),
            (
                vec![None],
                Some("logfmt syntax error at pos 16 : unterminated quoted value".to_owned())
            )
        );
        assert_eq!(pairs("a= b=\"\""), (vec![ok("a", ""), ok("b", "")], None));
    }
}
