//! Splits a query into tokens. Accepts the same syntax as Loki's LogQL lexer.

use std::time::Duration;

use super::parse::ParseError;

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Tok {
    LBrace,
    RBrace,
    LParen,
    RParen,
    Comma,
    /// `=`
    Eq,
    /// `==`
    CmpEq,
    /// `!=`
    Neq,
    /// `=~`
    Re,
    /// `!~`
    Nre,
    /// `!>`
    Npa,
    /// `|=`
    PipeExact,
    /// `|~`
    PipeMatch,
    /// `|>`
    PipePattern,
    Pipe,
    Gt,
    Ge,
    Lt,
    Le,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Ident(String),
    Str(String),
    Num(f64),
    /// A number with a duration unit, e.g. `5m` or `1.5s`
    Dur(Duration),
    /// A number with a byte unit, e.g. `10KB`
    Bytes(u64),
    /// `[5m]`
    Range(Duration),
    /// `--strict`, without the dashes
    Flag(String),
    Eof,
}

impl Tok {
    /// For error messages.
    pub(super) fn describe(&self) -> String {
        let sym = match self {
            Tok::Ident(s) => return format!("identifier {s:?}"),
            Tok::Str(s) => return format!("string {s:?}"),
            Tok::Num(n) => return format!("number {n}"),
            Tok::Dur(d) => return format!("duration {d:?}"),
            Tok::Bytes(b) => return format!("byte size {b}B"),
            Tok::Range(d) => return format!("range [{d:?}]"),
            Tok::Flag(s) => return format!("flag --{s}"),
            Tok::Eof => return "end of input".to_owned(),
            Tok::LBrace => "{",
            Tok::RBrace => "}",
            Tok::LParen => "(",
            Tok::RParen => ")",
            Tok::Comma => ",",
            Tok::Eq => "=",
            Tok::CmpEq => "==",
            Tok::Neq => "!=",
            Tok::Re => "=~",
            Tok::Nre => "!~",
            Tok::Npa => "!>",
            Tok::PipeExact => "|=",
            Tok::PipeMatch => "|~",
            Tok::PipePattern => "|>",
            Tok::Pipe => "|",
            Tok::Gt => ">",
            Tok::Ge => ">=",
            Tok::Lt => "<",
            Tok::Le => "<=",
            Tok::Add => "+",
            Tok::Sub => "-",
            Tok::Mul => "*",
            Tok::Div => "/",
            Tok::Mod => "%",
            Tok::Pow => "^",
        };
        format!("\"{sym}\"")
    }
}

#[derive(Debug)]
pub(super) struct Token {
    pub(super) tok: Tok,
    /// Byte offset of the token's first character
    pub(super) pos: usize,
}

/// Tokenizes the whole query; the last token is always `Eof`.
pub(super) fn lex(src: &str) -> Result<Vec<Token>, ParseError> {
    let mut lexer = Lexer { src, pos: 0 };
    let mut toks = Vec::new();
    loop {
        lexer.skip_trivia();
        let pos = lexer.pos;
        let Some(c) = lexer.bump() else {
            toks.push(Token { tok: Tok::Eof, pos });
            return Ok(toks);
        };
        let tok = lexer.token(c, pos)?;
        toks.push(Token { tok, pos });
    }
}

#[derive(Debug)]
struct Lexer<'a> {
    src: &'a str,
    /// Byte offset, always on a char boundary
    pos: usize,
}

impl<'a> Lexer<'a> {
    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.pos += c.len_utf8();
        Some(c)
    }

    fn eat(&mut self, c: char) -> bool {
        let found = self.peek() == Some(c);
        if found {
            self.pos += c.len_utf8();
        }
        found
    }

    fn eat_while(&mut self, f: impl Fn(char) -> bool) {
        while self.peek().is_some_and(&f) {
            self.bump();
        }
    }

    /// Whitespace and `#` comments
    fn skip_trivia(&mut self) {
        loop {
            self.eat_while(char::is_whitespace);
            if self.peek() != Some('#') {
                return;
            }
            self.eat_while(|c| c != '\n');
        }
    }

    /// Lexes the token starting with `c` at `start`; `c` is already consumed.
    fn token(&mut self, c: char, start: usize) -> Result<Tok, ParseError> {
        let tok = match c {
            '{' => Tok::LBrace,
            '}' => Tok::RBrace,
            '(' => Tok::LParen,
            ')' => Tok::RParen,
            ',' => Tok::Comma,
            '+' => Tok::Add,
            '*' => Tok::Mul,
            '/' => Tok::Div,
            '%' => Tok::Mod,
            '^' => Tok::Pow,
            '=' if self.eat('=') => Tok::CmpEq,
            '=' if self.eat('~') => Tok::Re,
            '=' => Tok::Eq,
            '!' if self.eat('=') => Tok::Neq,
            '!' if self.eat('~') => Tok::Nre,
            '!' if self.eat('>') => Tok::Npa,
            '|' if self.eat('=') => Tok::PipeExact,
            '|' if self.eat('~') => Tok::PipeMatch,
            '|' if self.eat('>') => Tok::PipePattern,
            '|' => Tok::Pipe,
            '>' if self.eat('=') => Tok::Ge,
            '>' => Tok::Gt,
            '<' if self.eat('=') => Tok::Le,
            '<' => Tok::Lt,
            '-' if self
                .rest()
                .strip_prefix('-')
                .is_some_and(|r| r.starts_with(|c: char| c.is_ascii_alphabetic())) =>
            {
                self.bump();
                self.eat_while(|c| c.is_ascii_alphabetic() || c == '-');
                Tok::Flag(self.src[start + 2..self.pos].to_owned())
            }
            '-' => Tok::Sub,
            '"' => Tok::Str(self.quoted(start)?),
            '`' => {
                let Some(end) = self.rest().find('`') else {
                    return Err(ParseError::new(start, "unterminated raw string"));
                };
                let s = self.rest()[..end].to_owned();
                self.pos += end + 1;
                Tok::Str(s)
            }
            '[' => {
                let Some(end) = self.rest().find(']') else {
                    return Err(ParseError::new(start, "missing closing ']' in range"));
                };
                let text = &self.rest()[..end];
                let range = parse_prom_duration(text.trim()).ok_or_else(|| {
                    ParseError::new(start, format!("invalid range duration {text:?}"))
                })?;
                self.pos += end + 1;
                Tok::Range(range)
            }
            '.' if self.peek().is_some_and(|c| c.is_ascii_digit()) => self.number(start)?,
            c if c.is_ascii_digit() => self.number(start)?,
            c if c.is_ascii_alphabetic() || c == '_' => {
                self.eat_while(|c| c.is_ascii_alphanumeric() || c == '_');
                Tok::Ident(self.src[start..self.pos].to_owned())
            }
            c => {
                return Err(ParseError::new(
                    start,
                    format!("unexpected character {c:?}"),
                ));
            }
        };
        Ok(tok)
    }

    /// A number, or a duration/byte size when a unit follows directly (`5m`, `1h30m`, `10KB`).
    fn number(&mut self, start: usize) -> Result<Tok, ParseError> {
        self.eat_while(|c| c.is_ascii_digit());
        if !self.src[start..self.pos].contains('.') && self.eat('.') {
            self.eat_while(|c| c.is_ascii_digit());
        }
        let exp = self.rest().as_bytes();
        if matches!(exp.first(), Some(b'e' | b'E')) {
            let digits = if matches!(exp.get(1), Some(b'+' | b'-')) {
                2
            } else {
                1
            };
            if exp.get(digits).is_some_and(u8::is_ascii_digit) {
                self.pos += digits;
                self.eat_while(|c| c.is_ascii_digit());
            }
        }
        let is_unit = |c: char| c.is_ascii_alphabetic() || c == 'µ' || c == 'μ';
        if self.peek().is_some_and(is_unit) {
            self.eat_while(|c| is_unit(c) || c.is_ascii_digit() || c == '.');
            let text = &self.src[start..self.pos];
            return parse_duration(text)
                .map(Tok::Dur)
                .or_else(|| parse_bytes(text).map(Tok::Bytes))
                .ok_or_else(|| {
                    ParseError::new(
                        start,
                        format!("invalid number, duration or byte size {text:?}"),
                    )
                });
        }
        let text = &self.src[start..self.pos];
        match text.parse::<f64>() {
            Ok(n) if n.is_finite() => Ok(Tok::Num(n)),
            _ => Err(ParseError::new(start, format!("invalid number {text:?}"))),
        }
    }

    /// A Go double-quoted string; the opening quote is consumed.
    fn quoted(&mut self, start: usize) -> Result<String, ParseError> {
        let mut buf = Vec::new();
        loop {
            let pos = self.pos;
            match self.bump() {
                None | Some('\n') => return Err(ParseError::new(start, "unterminated string")),
                Some('"') => break,
                Some('\\') => self.escape(&mut buf, pos)?,
                Some(c) => buf.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes()),
            }
        }
        // `\x` and octal escapes write raw bytes, which may not form UTF-8
        String::from_utf8(buf).map_err(|_| ParseError::new(start, "string is not valid UTF-8"))
    }

    /// The escape sequence after the backslash at `pos`, as in Go.
    fn escape(&mut self, buf: &mut Vec<u8>, pos: usize) -> Result<(), ParseError> {
        let invalid = || ParseError::new(pos, "invalid escape sequence");
        let byte = match self.bump().ok_or_else(invalid)? {
            'a' => 0x07,
            'b' => 0x08,
            'f' => 0x0c,
            'n' => b'\n',
            'r' => b'\r',
            't' => b'\t',
            'v' => 0x0b,
            '\\' => b'\\',
            '"' => b'"',
            'x' => self
                .digits(2, 16)
                .and_then(|v| u8::try_from(v).ok())
                .ok_or_else(invalid)?,
            '0'..='7' => {
                self.pos -= 1;
                self.digits(3, 8)
                    .and_then(|v| u8::try_from(v).ok())
                    .ok_or_else(invalid)?
            }
            c @ ('u' | 'U') => {
                let len = if c == 'u' { 4 } else { 8 };
                let c = self
                    .digits(len, 16)
                    .and_then(char::from_u32)
                    .ok_or_else(invalid)?;
                buf.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
                return Ok(());
            }
            _ => return Err(invalid()),
        };
        buf.push(byte);
        Ok(())
    }

    /// Exactly `n` digits in `radix`.
    fn digits(&mut self, n: usize, radix: u32) -> Option<u32> {
        let s = self.rest().get(..n)?;
        if !s.chars().all(|c| c.is_digit(radix)) {
            return None;
        }
        self.pos += n;
        u32::from_str_radix(s, radix).ok()
    }
}

/// A duration in Prometheus or Go syntax, like Loki's label filters and `offset`.
fn parse_duration(s: &str) -> Option<Duration> {
    parse_prom_duration(s).or_else(|| parse_go_duration(s))
}

/// Prometheus' `model.ParseDuration`: `1y2w3d4h5m6s7ms`, units in this order, each at most once.
fn parse_prom_duration(s: &str) -> Option<Duration> {
    const DAY: u64 = 86_400_000;
    const UNITS: [(&str, u64); 7] = [
        ("y", 365 * DAY),
        ("w", 7 * DAY),
        ("d", DAY),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1000),
        ("ms", 1),
    ];
    if s == "0" {
        return Some(Duration::ZERO);
    }
    if s.is_empty() {
        return None;
    }
    let (mut rest, mut next, mut millis) = (s, 0, 0_u64);
    while !rest.is_empty() {
        let num_len = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        let (num, tail) = rest.split_at(num_len);
        let unit_len = tail
            .find(|c: char| c.is_ascii_digit())
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let i = next + UNITS[next..].iter().position(|(u, _)| *u == unit)?;
        next = i + 1;
        millis = millis.checked_add(num.parse::<u64>().ok()?.checked_mul(UNITS[i].1)?)?;
        rest = tail;
    }
    Some(Duration::from_millis(millis))
}

/// Go's `time.ParseDuration`, without a sign: `1h2m`, `1.5s`, `10µs`.
fn parse_go_duration(s: &str) -> Option<Duration> {
    if s == "0" {
        return Some(Duration::ZERO);
    }
    if s.is_empty() {
        return None;
    }
    let (mut rest, mut nanos) = (s, 0_u128);
    while !rest.is_empty() {
        let num_len = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        let (num, tail) = rest.split_at(num_len);
        let unit_len = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let unit = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        nanos = nanos.checked_add(scaled(num, unit)?)?;
        rest = tail;
    }
    Some(Duration::from_nanos(u64::try_from(nanos).ok()?))
}

/// A byte size like go-humanize's `ParseBytes`: `10KB`, `1.5MiB`, case-insensitive.
fn parse_bytes(s: &str) -> Option<u64> {
    let num_len = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num, unit) = s.split_at(num_len);
    let unit: u128 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1000,
        "ki" | "kib" => 1 << 10,
        "m" | "mb" => 1000_u128.pow(2),
        "mi" | "mib" => 1 << 20,
        "g" | "gb" => 1000_u128.pow(3),
        "gi" | "gib" => 1 << 30,
        "t" | "tb" => 1000_u128.pow(4),
        "ti" | "tib" => 1 << 40,
        "p" | "pb" => 1000_u128.pow(5),
        "pi" | "pib" => 1 << 50,
        "e" | "eb" => 1000_u128.pow(6),
        "ei" | "eib" => 1 << 60,
        _ => return None,
    };
    u64::try_from(scaled(num, unit)?).ok()
}

/// `num * unit` for a decimal `num` like `1.5`, truncated; integer math to stay exact.
fn scaled(num: &str, unit: u128) -> Option<u128> {
    let (int, frac) = num.split_once('.').unwrap_or((num, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    let int = if int.is_empty() {
        0
    } else {
        int.parse::<u128>().ok()?
    };
    // More digits can't matter: units are below 10^19
    let frac = frac.get(..frac.len().min(19))?;
    let frac_part = if frac.is_empty() {
        0
    } else {
        frac.parse::<u128>().ok()? * unit / 10_u128.pow(u32::try_from(frac.len()).ok()?)
    };
    int.checked_mul(unit)?.checked_add(frac_part)
}
