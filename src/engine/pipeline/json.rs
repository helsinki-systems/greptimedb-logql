//! `| json` and `| unpack`, on a small JSON reader that keeps numbers as written and borrows
//! strings from the line unless they hold escapes.

use std::borrow::Cow;

use super::{CompileError, ERR_JSON, LogLine, flatten_name, set_err, set_extracted, set_parsed};

/// The reader rejects deeper documents instead of risking a stack overflow.
const MAX_DEPTH: usize = 256;

pub(super) type Fields<'a> = Vec<(Cow<'a, str>, Value<'a>)>;

#[derive(Debug)]
pub(super) enum Value<'a> {
    /// Raw text and fields, in document order.
    Object(&'a str, Fields<'a>),
    /// Raw text and elements.
    Array(&'a str, Vec<Value<'a>>),
    String(Cow<'a, str>),
    /// As written in the document.
    Number(&'a str),
    Bool(bool),
    Null,
}

impl Value<'_> {
    /// A scalar as a label value, with strings unescaped and numbers as written. `None` for the
    /// rest.
    pub(super) fn scalar(&self) -> Option<String> {
        match self {
            Value::String(s) => Some(clean_string(s)),
            Value::Number(n) => Some((*n).to_owned()),
            Value::Bool(b) => Some(b.to_string()),
            Value::Object(..) | Value::Array(..) | Value::Null => None,
        }
    }
}

/// Loki replaces invalid UTF-8 (decoded as U+FFFD) with spaces.
pub(super) fn clean_string(s: &str) -> String {
    s.replace('\u{fffd}', " ")
}

/// Parses the first JSON value in `s`. Trailing bytes are ignored, like Loki's jsonparser does.
pub(super) fn parse(s: &str) -> Result<Value<'_>, String> {
    Reader {
        s,
        pos: 0,
        depth: 0,
    }
    .value()
}

struct Reader<'a> {
    s: &'a str,
    pos: usize,
    depth: usize,
}

impl<'a> Reader<'a> {
    fn peek(&self) -> Option<u8> {
        self.s.as_bytes().get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.pos += 1;
        }
    }

    fn error(&self, what: &str) -> String {
        match self.peek() {
            Some(c) => format!(
                "{what}: unexpected {:?} at offset {}",
                char::from(c),
                self.pos
            ),
            None => format!("{what}: unexpected end of input"),
        }
    }

    fn expect(&mut self, c: u8, what: &str) -> Result<(), String> {
        self.skip_ws();
        if self.peek() == Some(c) {
            self.pos += 1;
            Ok(())
        } else {
            Err(self.error(what))
        }
    }

    /// The text from `start` up to the current position; both sit on ASCII bytes.
    fn since(&self, start: usize) -> &'a str {
        self.s.get(start..self.pos).unwrap_or_default()
    }

    fn value(&mut self) -> Result<Value<'a>, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'{' | b'[') => {
                if self.depth >= MAX_DEPTH {
                    return Err("document nested too deeply".to_owned());
                }
                self.depth += 1;
                let v = if self.peek() == Some(b'{') {
                    self.object()
                } else {
                    self.array()
                };
                self.depth -= 1;
                v
            }
            Some(b'"') => self.string().map(Value::String),
            Some(b't') => self.literal("true", Value::Bool(true)),
            Some(b'f') => self.literal("false", Value::Bool(false)),
            Some(b'n') => self.literal("null", Value::Null),
            Some(b'-' | b'0'..=b'9') => {
                let start = self.pos;
                while matches!(
                    self.peek(),
                    Some(b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E')
                ) {
                    self.pos += 1;
                }
                Ok(Value::Number(self.since(start)))
            }
            _ => Err(self.error("invalid value")),
        }
    }

    fn object(&mut self) -> Result<Value<'a>, String> {
        let start = self.pos;
        self.pos += 1;
        let mut fields = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(Value::Object(self.since(start), fields));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(self.error("invalid object key"));
            }
            let key = self.string()?;
            self.expect(b':', "missing ':' in object")?;
            fields.push((key, self.value()?));
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(Value::Object(self.since(start), fields));
                }
                _ => return Err(self.error("unterminated object")),
            }
        }
    }

    fn array(&mut self) -> Result<Value<'a>, String> {
        let start = self.pos;
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(Value::Array(self.since(start), items));
        }
        loop {
            items.push(self.value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(Value::Array(self.since(start), items));
                }
                _ => return Err(self.error("unterminated array")),
            }
        }
    }

    fn literal(&mut self, word: &str, value: Value<'a>) -> Result<Value<'a>, String> {
        if self
            .s
            .get(self.pos..)
            .is_some_and(|rest| rest.starts_with(word))
        {
            self.pos += word.len();
            Ok(value)
        } else {
            Err(self.error("invalid literal"))
        }
    }

    /// A string starting at the opening quote.
    fn string(&mut self) -> Result<Cow<'a, str>, String> {
        self.pos += 1;
        let start = self.pos;
        let rest = self.s.as_bytes().get(start..).unwrap_or_default();
        let Some(end) = rest.iter().position(|&b| b == b'"' || b == b'\\') else {
            self.pos = self.s.len();
            return Err("unterminated string".to_owned());
        };
        if rest.get(end) == Some(&b'"') {
            self.pos = start + end + 1;
            return Ok(Cow::Borrowed(
                self.s.get(start..start + end).unwrap_or_default(),
            ));
        }
        // Slow path: find the closing quote, skipping escaped characters.
        let mut i = end;
        while let Some(&b) = rest.get(i) {
            match b {
                b'\\' => i += 2,
                b'"' => break,
                _ => i += 1,
            }
        }
        if rest.get(i) != Some(&b'"') {
            self.pos = self.s.len();
            return Err("unterminated string".to_owned());
        }
        self.pos = start + i + 1;
        let raw = self.s.get(start..start + i).unwrap_or_default();
        unescape(raw)
            .map(Cow::Owned)
            .ok_or_else(|| format!("invalid escape in string {raw:?}"))
    }
}

/// Resolves JSON escapes (also `\'`, which logfmt allows). Lone surrogates become U+FFFD.
pub(super) fn unescape(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        let decoded = match chars.next()? {
            c @ ('"' | '\\' | '/' | '\'') => c,
            'b' => '\u{8}',
            'f' => '\u{c}',
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'u' => {
                let hi = hex4(&mut chars)?;
                if (0xD800..0xDC00).contains(&hi) {
                    // Expect the low half of a surrogate pair.
                    let mut ahead = chars.clone();
                    let lo = (ahead.next() == Some('\\') && ahead.next() == Some('u'))
                        .then(|| hex4(&mut ahead))
                        .flatten()
                        .filter(|lo| (0xDC00..0xE000).contains(lo));
                    match lo {
                        Some(lo) => {
                            chars = ahead;
                            char::from_u32(0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00))
                                .unwrap_or('\u{fffd}')
                        }
                        None => '\u{fffd}',
                    }
                } else {
                    char::from_u32(hi).unwrap_or('\u{fffd}')
                }
            }
            _ => return None,
        };
        out.push(decoded);
    }
    Some(out)
}

fn hex4(chars: &mut std::str::Chars<'_>) -> Option<u32> {
    (0..4).try_fold(0, |acc, _| Some(acc * 16 + chars.next()?.to_digit(16)?))
}

/// Calls `f(path, value)` for every string, number and bool, descending into objects. Arrays and
/// nulls are skipped, like Loki's `json` without parameters.
pub(super) fn walk<'v>(
    fields: &'v Fields<'_>,
    path: &mut Vec<&'v str>,
    f: &mut impl FnMut(&[&'v str], String),
) {
    for (key, value) in fields {
        path.push(key);
        match value {
            Value::Object(_, inner) => walk(inner, path, f),
            v => {
                if let Some(s) = v.scalar() {
                    f(path, s);
                }
            }
        }
        path.pop();
    }
}

/// One step of a `| json label="a.b[0]"` path.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Key(String),
    Index(usize),
}

/// Parses Loki's json expression syntax: `a.b`, `a[0]`, `a["key with space"]`, `["a"]["b"]`.
fn parse_path(expr: &str) -> Result<Vec<Segment>, String> {
    type Chars<'a> = std::iter::Peekable<std::str::Chars<'a>>;
    fn skip_ws(chars: &mut Chars<'_>) {
        while chars.next_if(|c| matches!(c, ' ' | '\t' | '\n')).is_some() {}
    }
    fn ident(chars: &mut Chars<'_>) -> String {
        let mut s = String::new();
        while let Some(c) = chars.next_if(|c| c.is_ascii_alphanumeric() || *c == '_') {
            s.push(c);
        }
        s
    }
    let bad = |what: &str| format!("invalid json expression {expr:?}: {what}");
    let is_ident_start = |c: char| c.is_ascii_alphabetic() || c == '_';
    let mut chars = expr.chars().peekable();
    let mut path = Vec::new();
    loop {
        skip_ws(&mut chars);
        match chars.next() {
            None => break,
            Some(c) if path.is_empty() && is_ident_start(c) => {
                let mut key = c.to_string();
                key.push_str(&ident(&mut chars));
                path.push(Segment::Key(key));
            }
            Some('.') if !path.is_empty() => {
                skip_ws(&mut chars);
                let key = ident(&mut chars);
                if !key.starts_with(is_ident_start) {
                    return Err(bad("expected a field after '.'"));
                }
                path.push(Segment::Key(key));
            }
            Some('[') => {
                skip_ws(&mut chars);
                match chars.next() {
                    Some('"') => {
                        // Like Loki, the key has no escapes and ends at '"' or ']'.
                        let key: String = chars
                            .by_ref()
                            .take_while(|c| *c != '"' && *c != ']')
                            .collect();
                        path.push(Segment::Key(key));
                    }
                    Some(c) if c.is_ascii_digit() => {
                        let mut digits = c.to_string();
                        while let Some(d) = chars.next_if(char::is_ascii_digit) {
                            digits.push(d);
                        }
                        path.push(Segment::Index(
                            digits.parse().map_err(|_| bad("index out of range"))?,
                        ));
                    }
                    _ => return Err(bad("expected a string or an index after '['")),
                }
                skip_ws(&mut chars);
                if chars.next() != Some(']') {
                    return Err(bad("expected ']'"));
                }
            }
            Some(c) => return Err(bad(&format!("unexpected {c:?}"))),
        }
    }
    if path.is_empty() {
        return Err(bad("empty"));
    }
    Ok(path)
}

fn lookup<'v, 'a>(mut value: &'v Value<'a>, path: &[Segment]) -> Option<&'v Value<'a>> {
    for segment in path {
        value = match (value, segment) {
            // The first of duplicate keys wins, like Loki.
            (Value::Object(_, fields), Segment::Key(k)) => {
                &fields.iter().find(|(key, _)| key == k)?.1
            }
            (Value::Array(_, items), Segment::Index(i)) => items.get(*i)?,
            _ => return None,
        };
    }
    Some(value)
}

/// `| json` with or without `label="path"` parameters.
#[derive(Debug)]
pub(super) struct JsonParser {
    params: Vec<(String, Vec<Segment>)>,
}

impl JsonParser {
    pub(super) fn new(params: &[(String, String)]) -> Result<Self, CompileError> {
        let params = params
            .iter()
            .map(|(label, expr)| Ok((label.clone(), parse_path(expr).map_err(CompileError)?)))
            .collect::<Result<_, CompileError>>()?;
        Ok(Self { params })
    }

    pub(super) fn process(&self, line: &mut LogLine) {
        if self.params.is_empty() {
            extract_all(line);
        } else {
            self.extract_params(line);
        }
    }

    fn extract_params(&self, line: &mut LogLine) {
        // Loki only checks that the line starts like JSON.
        if line.line.is_empty() {
            return;
        }
        if !line.line.starts_with(['"', '{', '[']) {
            set_err(line, ERR_JSON, None);
            return;
        }
        let text = std::mem::take(&mut line.line);
        let doc = parse(&text);
        if let Err(e) = &doc {
            set_err(line, ERR_JSON, Some(e.clone()));
        }
        for (label, path) in &self.params {
            let found = doc.as_ref().ok().and_then(|doc| lookup(doc, path));
            let Some(found) = found else { continue };
            let value = match found {
                Value::Object(raw, _) | Value::Array(raw, _) => (*raw).to_owned(),
                Value::Null => String::new(),
                v => v.scalar().unwrap_or_default(),
            };
            let name = if line.stream.contains_key(label) || line.metadata.contains_key(label) {
                format!("{label}{}", super::DUPLICATE_SUFFIX)
            } else {
                label.clone()
            };
            set_parsed(line, name, value);
        }
        // Every label exists afterwards, empty when the path is missing.
        for (label, _) in &self.params {
            if line.get(label).is_none() {
                line.parsed.insert(label.clone(), String::new());
            }
        }
        line.line = text;
    }
}

fn extract_all(line: &mut LogLine) {
    let text = std::mem::take(&mut line.line);
    match parse(&text) {
        Ok(Value::Object(_, fields)) => {
            walk(&fields, &mut Vec::new(), &mut |path, value| {
                set_extracted(line, flatten_name(path), value);
            });
        }
        Ok(_) => set_err(line, ERR_JSON, Some("Value is not an object".to_owned())),
        Err(e) => set_err(line, ERR_JSON, Some(e)),
    }
    line.line = text;
}

/// `| unpack` turns string fields into labels, and `_entry` replaces the line. Without `_entry`
/// the line is left alone, like Loki.
pub(super) fn unpack(line: &mut LogLine) {
    if line.line.is_empty() {
        return;
    }
    if !line.line.starts_with('{') {
        set_err(
            line,
            ERR_JSON,
            Some("expecting json object(6), but it is not".to_owned()),
        );
        return;
    }
    let text = std::mem::take(&mut line.line);
    let fields = match parse(&text) {
        Ok(Value::Object(_, fields)) => fields,
        Ok(_) => Vec::new(),
        Err(e) => {
            set_err(line, ERR_JSON, Some(e));
            line.line = text;
            return;
        }
    };
    let mut entry = None;
    let mut labels = Vec::new();
    for (key, value) in fields {
        let Value::String(s) = value else { continue };
        if key == "_entry" {
            entry = Some(s.into_owned());
        } else {
            labels.push((flatten_name(&[key.as_ref()]), clean_string(&s)));
        }
    }
    match entry {
        Some(entry) => {
            for (name, value) in labels {
                set_extracted(line, name, value);
            }
            line.line = entry;
        }
        None => line.line = text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_keeps_numbers_and_unescapes() {
        let doc =
            parse(r#" {"n": -1.50e3, "s": "a\"bé😀", "a": [1, {"x": null}], "t": true} trailing"#)
                .unwrap();
        let Value::Object(_, fields) = doc else {
            panic!("not an object")
        };
        let got: Vec<_> = fields
            .iter()
            .map(|(k, v)| (k.as_ref(), v.scalar()))
            .collect();
        assert_eq!(
            got,
            [
                ("n", Some("-1.50e3".to_owned())),
                ("s", Some("a\"bé😀".to_owned())),
                ("a", None),
                ("t", Some("true".to_owned()))
            ]
        );
    }

    #[test]
    fn reader_rejects_malformed() {
        for bad in [
            "",
            "{",
            r#"{"a"}"#,
            r#"{"a":}"#,
            r#"{"a":1,}"#,
            r#"{"a":"x}"#,
            "[1 2]",
            "nul",
            &"[".repeat(1000),
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn paths() {
        use Segment::{Index, Key};
        let key = |s: &str| Key(s.to_owned());
        let cases = [
            ("a.b", vec![key("a"), key("b")]),
            ("servers[0]", vec![key("servers"), Index(0)]),
            (
                r#"request.headers["User-Agent"]"#,
                vec![key("request"), key("headers"), key("User-Agent")],
            ),
            // Grafana Logs Drilldown sends the bracket form.
            (
                r#"["request"]["method"]"#,
                vec![key("request"), key("method")],
            ),
            (
                r#"["key with space"][1].x"#,
                vec![key("key with space"), Index(1), key("x")],
            ),
        ];
        for (expr, want) in cases {
            assert_eq!(parse_path(expr), Ok(want), "{expr}");
        }
        for bad in ["", "a-b", "a..b", "a[x]", "a[1.5]", "[0", ".a", "1a"] {
            assert!(parse_path(bad).is_err(), "{bad}");
        }
    }
}
