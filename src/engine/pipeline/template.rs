//! The Go `text/template` subset `line_format` and `label_format` templates use: text, `{{.label}}`,
//! literals, pipelines and calls of Loki's template functions, parentheses, `{{if}}`/`{{else if}}`/
//! `{{else}}`, trim markers and comments. Anything else is rejected when the query compiles.
//!
//! Function semantics follow Loki's function map (`pkg/logql/log/fmt.go`, which pulls in some
//! sprig functions). Missing labels render as empty strings (`missingkey=zero`).

use std::{borrow::Cow, fmt::Write as _};

use regex::Regex;

use super::convert::{f64_to_i64, i64_to_f64, parse_float};
use crate::engine::line::LogLine;

#[derive(Debug)]
pub(super) struct Template {
    nodes: Vec<Node>,
}

#[derive(Debug)]
enum Node {
    Text(String),
    Action(Pipe),
    If {
        branches: Vec<(Pipe, Vec<Node>)>,
        otherwise: Vec<Node>,
    },
}

/// Commands joined by `|`; each command's result is the last argument of the next.
#[derive(Debug)]
struct Pipe(Vec<Cmd>);

#[derive(Debug)]
enum Cmd {
    /// A lone operand; only valid as the first command.
    Operand(Operand),
    Call(Func, Vec<Operand>),
}

#[derive(Debug)]
enum Operand {
    Field(String),
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Nil,
    /// A literal regex argument, compiled once.
    Regex(Regex),
    /// A function used as an argument is called without arguments, e.g. `__timestamp__`.
    Call(Func),
    Pipe(Box<Pipe>),
}

impl Template {
    pub(super) fn new(src: &str) -> Result<Self, String> {
        let tokens = lex(src)?;
        let mut parser = Parser {
            tokens,
            pos: 0,
            depth: 0,
        };
        let (nodes, end) = parser.list()?;
        match end {
            Closing::Eof => Ok(Self { nodes }),
            Closing::Else | Closing::ElseIf(_) => Err("unexpected {{else}}".to_owned()),
            Closing::End => Err("unexpected {{end}}".to_owned()),
        }
    }

    /// Renders against the line's labels, `__line__` and `__timestamp__`.
    pub(super) fn render(&self, line: &LogLine) -> Result<String, String> {
        let mut out = String::new();
        render(&self.nodes, line, &mut out)?;
        Ok(out)
    }
}

/// Longest string a template or one of its functions may produce.
const MAX_LEN: usize = 1 << 20;

fn check_len(len: usize) -> Result<(), String> {
    if len > MAX_LEN {
        return Err(format!("template output exceeds {MAX_LEN} bytes"));
    }
    Ok(())
}

fn render(nodes: &[Node], line: &LogLine, out: &mut String) -> Result<(), String> {
    for node in nodes {
        match node {
            Node::Text(t) => out.push_str(t),
            Node::Action(pipe) => pipe.eval(line)?.print(out),
            Node::If {
                branches,
                otherwise,
            } => {
                let mut chosen = otherwise;
                for (cond, body) in branches {
                    if cond.eval(line)?.truthy() {
                        chosen = body;
                        break;
                    }
                }
                render(chosen, line, out)?;
            }
        }
        check_len(out.len())?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Lexer

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Text(String),
    Open,
    Close,
    Bar,
    LParen,
    RParen,
    Str(String),
    Int(i64),
    Float(f64),
    Ident(String),
    Field(String),
}

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

fn lex(src: &str) -> Result<Vec<Tok>, String> {
    let mut toks = Vec::new();
    let mut rest = src;
    let mut trim_next_text = false;
    loop {
        let (text, after) = match rest.find("{{") {
            Some(i) => (&rest[..i], Some(&rest[i + 2..])),
            None => (rest, None),
        };
        let mut text = if trim_next_text {
            text.trim_start_matches(is_space)
        } else {
            text
        };
        let Some(after) = after else {
            if !text.is_empty() {
                toks.push(Tok::Text(text.to_owned()));
            }
            return Ok(toks);
        };
        // `{{- ` trims the whitespace before it.
        let mut inner = after;
        if let Some(trimmed) = after.strip_prefix('-').filter(|t| t.starts_with(is_space)) {
            text = text.trim_end_matches(is_space);
            inner = trimmed;
        }
        if !text.is_empty() {
            toks.push(Tok::Text(text.to_owned()));
        }
        let (rest_after, trim) =
            if let Some(comment) = inner.trim_start_matches(is_space).strip_prefix("/*") {
                let end = comment.find("*/").ok_or("unclosed comment")?;
                close_delim(&comment[end + 2..]).ok_or("comment ends before closing delimiter")?
            } else {
                toks.push(Tok::Open);
                lex_action(inner, &mut toks)?
            };
        rest = rest_after;
        trim_next_text = trim;
    }
}

/// Matches `}}` or ` -}}` at the start of `s`: the rest and whether to trim the following text.
fn close_delim(s: &str) -> Option<(&str, bool)> {
    if let Some(rest) = s.strip_prefix("}}") {
        return Some((rest, false));
    }
    let trimmed = s.trim_start_matches(is_space);
    (trimmed.len() < s.len())
        .then(|| trimmed.strip_prefix("-}}").map(|rest| (rest, true)))
        .flatten()
}

/// Lexes one action up to and including its closing delimiter.
fn lex_action<'s>(mut s: &'s str, toks: &mut Vec<Tok>) -> Result<(&'s str, bool), String> {
    loop {
        if let Some((rest, trim)) = close_delim(s) {
            toks.push(Tok::Close);
            return Ok((rest, trim));
        }
        let Some(c) = s.chars().next() else {
            return Err("unclosed action".to_owned());
        };
        let (tok, len) = match c {
            c if is_space(c) => {
                s = s.trim_start_matches(is_space);
                continue;
            }
            '|' => (Tok::Bar, 1),
            '(' => (Tok::LParen, 1),
            ')' => (Tok::RParen, 1),
            '"' => quoted(s)?,
            '`' => {
                let end = s[1..].find('`').ok_or("unterminated raw string")?;
                (Tok::Str(s[1..=end].to_owned()), end + 2)
            }
            '.' if s[1..].starts_with(|c: char| is_ident_char(c) && !c.is_ascii_digit()) => {
                let len = 1 + s[1..].find(|c| !is_ident_char(c)).unwrap_or(s.len() - 1);
                if s[len..].starts_with('.') {
                    return Err(format!("unsupported field chain {}", &s[..len]));
                }
                (Tok::Field(s[1..len].to_owned()), len)
            }
            c if c.is_ascii_digit()
                || ((c == '-' || c == '+' || c == '.')
                    && s[1..].starts_with(|d: char| d.is_ascii_digit())) =>
            {
                let len = number_len(s);
                (number(&s[..len])?, len)
            }
            c if is_ident_char(c) => {
                let len = s.find(|c| !is_ident_char(c)).unwrap_or(s.len());
                (Tok::Ident(s[..len].to_owned()), len)
            }
            '.' => return Err("unsupported '.' (the whole label map)".to_owned()),
            '$' => return Err("unsupported template variable".to_owned()),
            c => return Err(format!("unsupported character {c:?} in action")),
        };
        toks.push(tok);
        s = &s[len..];
    }
}

fn is_ident_char(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

/// Length of the number token at the start of `s`, including exponent signs like `1e-5`.
fn number_len(s: &str) -> usize {
    let bytes = s.as_bytes();
    let mut len = 1;
    while let Some(&c) = bytes.get(len) {
        let exp_sign = matches!(c, b'+' | b'-') && matches!(bytes.get(len - 1), Some(b'e' | b'E'));
        if !(c.is_ascii_alphanumeric() || c == b'.' || c == b'_' || exp_sign) {
            break;
        }
        len += 1;
    }
    len
}

fn number(s: &str) -> Result<Tok, String> {
    if let Ok(i) = s.parse() {
        return Ok(Tok::Int(i));
    }
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))
        && let Ok(i) = i64::from_str_radix(hex, 16)
    {
        return Ok(Tok::Int(i));
    }
    parse_float(s)
        .map(Tok::Float)
        .map_err(|_| format!("bad number syntax: {s:?}"))
}

/// A Go interpreted string literal at the start of `s`, and its length.
fn quoted(s: &str) -> Result<(Tok, usize), String> {
    let mut out = String::new();
    let mut chars = s.char_indices().skip(1);
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Ok((Tok::Str(out), i + 1)),
            '\n' => break,
            '\\' => {
                let (_, e) = chars.next().ok_or("unterminated string")?;
                let mut hex = |n: usize| -> Result<char, String> {
                    let digits: String = chars.by_ref().take(n).map(|(_, c)| c).collect();
                    u32::from_str_radix(&digits, 16)
                        .ok()
                        .and_then(char::from_u32)
                        .ok_or_else(|| format!("invalid escape \\{e}{digits}"))
                };
                out.push(match e {
                    'a' => '\u{7}',
                    'b' => '\u{8}',
                    'f' => '\u{c}',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'v' => '\u{b}',
                    '\\' | '"' => e,
                    'x' => hex(2)?,
                    'u' => hex(4)?,
                    'U' => hex(8)?,
                    _ => return Err(format!("unsupported escape \\{e} in string")),
                });
            }
            c => out.push(c),
        }
    }
    Err("unterminated string".to_owned())
}

// ---------------------------------------------------------------------------------------------
// Parser

/// What ended a node list.
enum Closing {
    Eof,
    Else,
    ElseIf(Pipe),
    End,
}

struct Parser {
    tokens: Vec<Tok>,
    pos: usize,
    /// Nesting of parentheses and `{{if}}`s
    depth: usize,
}

/// Parsing, rendering and dropping recurse, so this keeps them from overflowing the stack.
const MAX_DEPTH: usize = 64;

impl Parser {
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        if self.depth >= MAX_DEPTH {
            return Err("template is nested too deeply".to_owned());
        }
        self.depth += 1;
        let result = f(self);
        self.depth -= 1;
        result
    }

    fn peek(&self) -> Option<&Tok> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Tok> {
        let tok = self.tokens.get(self.pos).cloned();
        self.pos += 1;
        tok
    }

    fn expect(&mut self, want: &Tok) -> Result<(), String> {
        match self.next() {
            Some(t) if t == *want => Ok(()),
            t => Err(format!("unexpected {t:?}, expected {want:?}")),
        }
    }

    fn keyword(&mut self, word: &str) -> bool {
        let hit = matches!(self.peek(), Some(Tok::Ident(w)) if w == word);
        if hit {
            self.pos += 1;
        }
        hit
    }

    fn list(&mut self) -> Result<(Vec<Node>, Closing), String> {
        let mut nodes = Vec::new();
        loop {
            match self.next() {
                None => return Ok((nodes, Closing::Eof)),
                Some(Tok::Text(t)) => nodes.push(Node::Text(t)),
                Some(Tok::Open) => {
                    if self.keyword("if") {
                        let cond = self.pipe_until_close()?;
                        nodes.push(self.nested(|p| p.if_branches(cond))?);
                    } else if self.keyword("else") {
                        if self.keyword("if") {
                            return Ok((nodes, Closing::ElseIf(self.pipe_until_close()?)));
                        }
                        self.expect(&Tok::Close)?;
                        return Ok((nodes, Closing::Else));
                    } else if self.keyword("end") {
                        self.expect(&Tok::Close)?;
                        return Ok((nodes, Closing::End));
                    } else {
                        nodes.push(Node::Action(self.pipe_until_close()?));
                    }
                }
                Some(t) => return Err(format!("unexpected {t:?}")),
            }
        }
    }

    fn if_branches(&mut self, first: Pipe) -> Result<Node, String> {
        let mut branches = Vec::new();
        let mut cond = first;
        loop {
            let (body, end) = self.list()?;
            branches.push((cond, body));
            match end {
                Closing::End => {
                    return Ok(Node::If {
                        branches,
                        otherwise: Vec::new(),
                    });
                }
                Closing::Else => {
                    let (otherwise, end) = self.list()?;
                    return match end {
                        Closing::End => Ok(Node::If {
                            branches,
                            otherwise,
                        }),
                        _ => Err("expected {{end}} after {{else}}".to_owned()),
                    };
                }
                Closing::ElseIf(next) => cond = next,
                Closing::Eof => return Err("unexpected EOF, missing {{end}}".to_owned()),
            }
        }
    }

    fn pipe_until_close(&mut self) -> Result<Pipe, String> {
        let pipe = self.pipe()?;
        self.expect(&Tok::Close)?;
        Ok(pipe)
    }

    fn pipe(&mut self) -> Result<Pipe, String> {
        let mut cmds = vec![self.cmd()?];
        while self.peek() == Some(&Tok::Bar) {
            self.pos += 1;
            match self.cmd()? {
                Cmd::Operand(_) => {
                    return Err("non-function in a pipeline stage after '|'".to_owned());
                }
                call @ Cmd::Call(..) => cmds.push(call),
            }
        }
        Ok(Pipe(cmds))
    }

    fn cmd(&mut self) -> Result<Cmd, String> {
        let mut operands = Vec::new();
        while !matches!(
            self.peek(),
            None | Some(Tok::Bar | Tok::Close | Tok::RParen)
        ) {
            operands.push(self.operand()?);
        }
        let mut operands = operands.into_iter();
        match operands.next() {
            None => Err("missing value for command".to_owned()),
            Some(Operand::Call(func)) => {
                let mut args: Vec<Operand> = operands.collect();
                // Compile literal regexes once instead of on every line.
                if matches!(
                    func,
                    Func::RegexReplaceAll | Func::RegexReplaceAllLiteral | Func::Count
                ) && let Some(Operand::Str(re)) = args.first()
                {
                    let re =
                        Regex::new(re).map_err(|e| format!("invalid regex in template: {e}"))?;
                    args[0] = Operand::Regex(re);
                }
                Ok(Cmd::Call(func, args))
            }
            Some(op) if operands.len() == 0 => Ok(Cmd::Operand(op)),
            Some(_) => Err("can't give arguments to a non-function".to_owned()),
        }
    }

    fn operand(&mut self) -> Result<Operand, String> {
        Ok(match self.next() {
            Some(Tok::Field(f)) => Operand::Field(f),
            Some(Tok::Str(s)) => Operand::Str(s),
            Some(Tok::Int(i)) => Operand::Int(i),
            Some(Tok::Float(f)) => Operand::Float(f),
            Some(Tok::LParen) => {
                let pipe = self.nested(Self::pipe)?;
                self.expect(&Tok::RParen)?;
                Operand::Pipe(Box::new(pipe))
            }
            Some(Tok::Ident(name)) => match name.as_str() {
                "true" => Operand::Bool(true),
                "false" => Operand::Bool(false),
                "nil" => Operand::Nil,
                _ => Operand::Call(Func::lookup(&name)?),
            },
            t => return Err(format!("unexpected {t:?} in operand")),
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Values and evaluation

#[derive(Debug, Clone)]
enum Value<'a> {
    Str(Cow<'a, str>),
    Int(i64),
    Float(f64),
    Bool(bool),
    /// Unix nanoseconds, shown in UTC.
    Time(i64),
    Regex(&'a Regex),
    Nil,
}

impl Value<'_> {
    fn truthy(&self) -> bool {
        match self {
            Value::Str(s) => !s.is_empty(),
            Value::Int(i) => *i != 0,
            Value::Float(f) => *f != 0.0,
            Value::Bool(b) => *b,
            Value::Time(_) | Value::Regex(_) => true,
            Value::Nil => false,
        }
    }

    fn print(&self, out: &mut String) {
        match self {
            Value::Str(s) => out.push_str(s),
            Value::Int(i) => {
                let _ = write!(out, "{i}");
            }
            Value::Float(f) => out.push_str(&go_float(*f)),
            Value::Bool(b) => {
                let _ = write!(out, "{b}");
            }
            Value::Time(ns) => {
                out.push_str(&format_time("2006-01-02 15:04:05.999999999 -0700 MST", *ns));
            }
            Value::Regex(re) => out.push_str(re.as_str()),
            Value::Nil => out.push_str("<no value>"),
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::Int(_) => "int",
            Value::Float(_) => "float64",
            Value::Bool(_) => "bool",
            Value::Time(_) => "time.Time",
            Value::Regex(_) => "regex",
            Value::Nil => "nil",
        }
    }
}

/// Go's `%v` for floats: shortest representation, exponent form outside `1e-4 ≤ |f| < 1e6`.
fn go_float(f: f64) -> String {
    if f.is_nan() {
        return "NaN".to_owned();
    }
    if f.is_infinite() {
        return if f > 0.0 { "+Inf" } else { "-Inf" }.to_owned();
    }
    let sci = format!("{f:e}");
    let (mantissa, exp) = sci.split_once('e').unwrap_or((&sci, "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if (-4..6).contains(&exp) {
        format!("{f}")
    } else {
        format!(
            "{mantissa}e{}{:02}",
            if exp < 0 { '-' } else { '+' },
            exp.abs()
        )
    }
}

impl Pipe {
    fn eval<'a>(&'a self, line: &'a LogLine) -> Result<Value<'a>, String> {
        let mut piped: Option<Value<'a>> = None;
        for cmd in &self.0 {
            let value = match cmd {
                Cmd::Operand(op) => op.eval(line)?,
                Cmd::Call(func, args) => {
                    let mut vals = args
                        .iter()
                        .map(|a| a.eval(line))
                        .collect::<Result<Vec<_>, _>>()?;
                    vals.extend(piped.take());
                    func.call(vals, line)?
                }
            };
            // Bounds each result, so nested calls can't compound growth
            if let Value::Str(s) = &value {
                check_len(s.len())?;
            }
            piped = Some(value);
        }
        Ok(piped.unwrap_or(Value::Nil))
    }
}

impl Operand {
    fn eval<'a>(&'a self, line: &'a LogLine) -> Result<Value<'a>, String> {
        Ok(match self {
            Operand::Field(name) => Value::Str(Cow::Borrowed(line.get(name).unwrap_or_default())),
            Operand::Str(s) => Value::Str(Cow::Borrowed(s)),
            Operand::Int(i) => Value::Int(*i),
            Operand::Float(f) => Value::Float(*f),
            Operand::Bool(b) => Value::Bool(*b),
            Operand::Nil => Value::Nil,
            Operand::Regex(re) => Value::Regex(re),
            Operand::Call(func) => func.call(Vec::new(), line)?,
            Operand::Pipe(pipe) => pipe.eval(line)?,
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Functions

macro_rules! funcs {
    ($($name:literal => $variant:ident,)*) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Func { $($variant,)* }

        impl Func {
            fn lookup(name: &str) -> Result<Self, String> {
                match name {
                    $($name => Ok(Func::$variant),)*
                    "with" | "range" | "define" | "template" | "block" | "break" | "continue" | "if"
                    | "else" | "end" => Err(format!("unsupported template keyword {name:?}")),
                    _ => Err(format!("function {name:?} not defined or not supported")),
                }
            }

            fn name(self) -> &'static str {
                match self { $(Func::$variant => $name,)* }
            }
        }
    };
}

funcs! {
    "__line__" => Line,
    "__timestamp__" => Timestamp,
    "ToLower" => ToLower,
    "lower" => Lower,
    "ToUpper" => ToUpper,
    "upper" => Upper,
    "title" => Title,
    "Title" => TitleAlias,
    "Replace" => Replace,
    "replace" => ReplaceAll,
    "Trim" => Trim,
    "TrimLeft" => TrimLeft,
    "TrimRight" => TrimRight,
    "TrimPrefix" => TrimPrefix,
    "TrimSuffix" => TrimSuffix,
    "TrimSpace" => TrimSpace,
    "trim" => TrimSpaceSprig,
    "trimAll" => TrimAll,
    "trimPrefix" => TrimPrefixSprig,
    "trimSuffix" => TrimSuffixSprig,
    "trunc" => Trunc,
    "substr" => Substr,
    "contains" => Contains,
    "hasPrefix" => HasPrefix,
    "hasSuffix" => HasSuffix,
    "repeat" => Repeat,
    "default" => Default,
    "regexReplaceAll" => RegexReplaceAll,
    "regexReplaceAllLiteral" => RegexReplaceAllLiteral,
    "count" => Count,
    "alignLeft" => AlignLeft,
    "alignRight" => AlignRight,
    "unixEpoch" => UnixEpoch,
    "unixEpochMillis" => UnixEpochMillis,
    "unixEpochNanos" => UnixEpochNanos,
    "date" => Date,
    "add" => Add,
    "sub" => Sub,
    "mul" => Mul,
    "div" => Div,
    "mod" => Mod,
    "addf" => Addf,
    "subf" => Subf,
    "mulf" => Mulf,
    "divf" => Divf,
    "int" => Int,
    "float64" => Float64,
    "eq" => Eq,
    "ne" => Ne,
    "lt" => Lt,
    "le" => Le,
    "gt" => Gt,
    "ge" => Ge,
    "and" => And,
    "or" => Or,
    "not" => Not,
    "len" => Len,
}

/// Typed access to call arguments, with Go-like errors.
struct Args<'a> {
    func: Func,
    vals: Vec<Value<'a>>,
}

impl<'a> Args<'a> {
    fn arity(&self, want: usize) -> Result<(), String> {
        if self.vals.len() == want {
            Ok(())
        } else {
            Err(format!(
                "wrong number of args for {}: want {want} got {}",
                self.func.name(),
                self.vals.len()
            ))
        }
    }

    fn at_least(&self, want: usize) -> Result<(), String> {
        if self.vals.len() >= want {
            Ok(())
        } else {
            Err(format!(
                "wrong number of args for {}: want at least {want} got {}",
                self.func.name(),
                self.vals.len()
            ))
        }
    }

    fn wrong_type(&self, i: usize, want: &str) -> String {
        let got = self.vals.get(i).map_or("nothing", Value::kind);
        format!(
            "wrong type for value in {}: expected {want}; got {got}",
            self.func.name()
        )
    }

    fn str(&self, i: usize) -> Result<&str, String> {
        match self.vals.get(i) {
            Some(Value::Str(s)) => Ok(s),
            _ => Err(self.wrong_type(i, "string")),
        }
    }

    fn int(&self, i: usize) -> Result<i64, String> {
        match self.vals.get(i) {
            Some(Value::Int(n)) => Ok(*n),
            Some(Value::Float(f)) if f.fract() == 0.0 => Ok(f64_to_i64(*f)),
            _ => Err(self.wrong_type(i, "int")),
        }
    }

    fn time(&self, i: usize) -> Result<i64, String> {
        match self.vals.get(i) {
            Some(Value::Time(ns)) => Ok(*ns),
            _ => Err(self.wrong_type(i, "time.Time")),
        }
    }

    /// A regex argument: precompiled when it was a literal, compiled here otherwise.
    fn regex(&self, i: usize) -> Result<Cow<'a, Regex>, String> {
        match self.vals.get(i) {
            Some(Value::Regex(re)) => Ok(Cow::Borrowed(*re)),
            Some(Value::Str(s)) => Regex::new(s).map(Cow::Owned).map_err(|e| e.to_string()),
            _ => Err(self.wrong_type(i, "string")),
        }
    }

    /// One-string-in, one-string-out functions.
    fn map_str(self, f: impl FnOnce(&str) -> String) -> Result<Value<'a>, String> {
        self.arity(1)?;
        Ok(owned(f(self.str(0)?)))
    }

    /// `f(a, s)` where `s` is the last argument, the sprig convention.
    fn str2(self, f: impl FnOnce(&str, &str) -> String) -> Result<Value<'a>, String> {
        self.arity(2)?;
        Ok(owned(f(self.str(0)?, self.str(1)?)))
    }
}

fn owned<'a>(s: String) -> Value<'a> {
    Value::Str(Cow::Owned(s))
}

/// sprig's `toInt64`: lenient, 0 when the value doesn't convert.
fn to_int(v: &Value<'_>) -> i64 {
    match v {
        Value::Int(i) => *i,
        Value::Float(f) => f64_to_i64(*f),
        Value::Bool(b) => i64::from(*b),
        Value::Str(s) => s
            .parse()
            .ok()
            .or_else(|| {
                parse_float(s)
                    .ok()
                    .filter(|f| f.fract() == 0.0)
                    .map(f64_to_i64)
            })
            .unwrap_or(0),
        Value::Time(_) | Value::Regex(_) | Value::Nil => 0,
    }
}

/// sprig's `toFloat64`: lenient, 0 when the value doesn't convert.
fn to_float(v: &Value<'_>) -> f64 {
    match v {
        Value::Int(i) => i64_to_f64(*i),
        Value::Float(f) => *f,
        Value::Bool(b) => f64::from(u8::from(*b)),
        Value::Str(s) => parse_float(s).unwrap_or(0.0),
        Value::Time(_) | Value::Regex(_) | Value::Nil => 0.0,
    }
}

/// Go's `eq`/`lt` family: same basic kinds only.
fn compare(a: &Value<'_>, b: &Value<'_>) -> Result<std::cmp::Ordering, String> {
    let ord = match (a, b) {
        (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
        (Value::Int(a), Value::Int(b)) | (Value::Time(a), Value::Time(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        _ => {
            return Err(format!(
                "incompatible types for comparison: {} and {}",
                a.kind(),
                b.kind()
            ));
        }
    };
    ord.ok_or_else(|| "NaN is not comparable".to_owned())
}

fn trunc(c: i64, s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let n = i64::try_from(chars.len()).unwrap_or(i64::MAX);
    let skip = |k: i64| usize::try_from(k).unwrap_or(0);
    if c < 0 && n + c > 0 {
        return chars[skip(n + c)..].iter().collect();
    }
    if c >= 0 && n > c {
        return chars[..skip(c)].iter().collect();
    }
    s.to_owned()
}

fn substr(start: i64, end: i64, s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let n = i64::try_from(chars.len()).unwrap_or(i64::MAX);
    let (start, end) = (start.min(n), end.min(n));
    let idx = |k: i64| usize::try_from(k).unwrap_or(0);
    let range = match (start < 0, end < 0) {
        (true, true) => return String::new(),
        (true, false) => 0..idx(end),
        (false, true) => idx(start)..chars.len(),
        (false, false) if start > end => return String::new(),
        (false, false) => idx(start)..idx(end),
    };
    chars[range].iter().collect()
}

/// Loki's `alignLeft`/`alignRight`: pads or cuts to `count` characters.
fn align(count: i64, s: &str, left: bool) -> String {
    let chars: Vec<char> = s.chars().collect();
    let Ok(count) = usize::try_from(count) else {
        return s.to_owned();
    };
    if count == chars.len() {
        return s.to_owned();
    }
    if count > chars.len() {
        let pad = " ".repeat(count - chars.len());
        return if left {
            format!("{s}{pad}")
        } else {
            format!("{pad}{s}")
        };
    }
    if left {
        chars[..count].iter().collect()
    } else {
        chars[chars.len() - count..].iter().collect()
    }
}

/// Go's `strings.Title`: upper-cases the first letter of each word.
fn title(s: &str) -> String {
    let is_sep = |c: char| {
        if c.is_ascii() {
            !(c.is_ascii_alphanumeric() || c == '_')
        } else {
            !c.is_alphanumeric() && c.is_whitespace()
        }
    };
    let mut prev = ' ';
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if is_sep(prev) {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        prev = c;
    }
    out
}

/// Go's `strings.Replace`; a negative `n` replaces all.
fn go_replace(s: &str, old: &str, new: &str, n: i64) -> Result<String, String> {
    let n = usize::try_from(n).unwrap_or(usize::MAX);
    // An empty `old` matches before every char and at the end
    let matches = if old.is_empty() {
        s.chars().count() + 1
    } else {
        s.matches(old).count()
    };
    check_len(
        s.len()
            .saturating_add(matches.min(n).saturating_mul(new.len())),
    )?;
    Ok(s.replacen(old, new, n))
}

/// `Regex::replace_all`, failing before the result grows past `MAX_LEN`.
fn regex_replace(re: &Regex, s: &str, repl: &str, expand: bool) -> Result<String, String> {
    // Each `$` reference expands to at most the whole match
    let refs = if expand { repl.matches('$').count() } else { 0 };
    let mut out = String::new();
    let mut last = 0;
    for caps in re.captures_iter(s) {
        let Some(m) = caps.get(0) else { continue };
        out.push_str(&s[last..m.start()]);
        check_len(out.len() + repl.len() + refs.saturating_mul(m.len()))?;
        if expand {
            caps.expand(repl, &mut out);
        } else {
            out.push_str(repl);
        }
        last = m.end();
    }
    out.push_str(&s[last..]);
    Ok(out)
}

impl Func {
    #[expect(clippy::too_many_lines, reason = "one arm per function reads best")]
    fn call<'a>(self, vals: Vec<Value<'a>>, line: &'a LogLine) -> Result<Value<'a>, String> {
        let a = Args { func: self, vals };
        let trim_set = |cutset: &str| -> Vec<char> { cutset.chars().collect() };
        Ok(match self {
            Func::Line => {
                a.arity(0)?;
                Value::Str(Cow::Borrowed(&line.line))
            }
            Func::Timestamp => {
                a.arity(0)?;
                Value::Time(line.ts_ns)
            }
            Func::ToLower | Func::Lower => return a.map_str(str::to_lowercase),
            Func::ToUpper | Func::Upper => return a.map_str(str::to_uppercase),
            Func::Title | Func::TitleAlias => return a.map_str(title),
            Func::TrimSpace | Func::TrimSpaceSprig => return a.map_str(|s| s.trim().to_owned()),
            // Go's strings functions take the string first.
            Func::Trim => {
                return a.str2(|s, cut| s.trim_matches(trim_set(cut).as_slice()).to_owned());
            }
            Func::TrimLeft => {
                return a.str2(|s, cut| s.trim_start_matches(trim_set(cut).as_slice()).to_owned());
            }
            Func::TrimRight => {
                return a.str2(|s, cut| s.trim_end_matches(trim_set(cut).as_slice()).to_owned());
            }
            Func::TrimPrefix => return a.str2(|s, p| s.strip_prefix(p).unwrap_or(s).to_owned()),
            Func::TrimSuffix => return a.str2(|s, p| s.strip_suffix(p).unwrap_or(s).to_owned()),
            // sprig's take the string last, so it can be piped in.
            Func::TrimAll => {
                return a.str2(|cut, s| s.trim_matches(trim_set(cut).as_slice()).to_owned());
            }
            Func::TrimPrefixSprig => {
                return a.str2(|p, s| s.strip_prefix(p).unwrap_or(s).to_owned());
            }
            Func::TrimSuffixSprig => {
                return a.str2(|p, s| s.strip_suffix(p).unwrap_or(s).to_owned());
            }
            Func::Replace => {
                a.arity(4)?;
                owned(go_replace(a.str(0)?, a.str(1)?, a.str(2)?, a.int(3)?)?)
            }
            Func::ReplaceAll => {
                a.arity(3)?;
                owned(go_replace(a.str(2)?, a.str(0)?, a.str(1)?, -1)?)
            }
            Func::Trunc => {
                a.arity(2)?;
                owned(trunc(a.int(0)?, a.str(1)?))
            }
            Func::Substr => {
                a.arity(3)?;
                owned(substr(a.int(0)?, a.int(1)?, a.str(2)?))
            }
            Func::Contains | Func::HasPrefix | Func::HasSuffix => {
                a.arity(2)?;
                let (needle, s) = (a.str(0)?, a.str(1)?);
                Value::Bool(match self {
                    Func::Contains => s.contains(needle),
                    Func::HasPrefix => s.starts_with(needle),
                    _ => s.ends_with(needle),
                })
            }
            Func::Repeat => {
                a.arity(2)?;
                let n =
                    usize::try_from(a.int(0)?).map_err(|_| "repeat: negative count".to_owned())?;
                let s = a.str(1)?;
                check_len(s.len().saturating_mul(n))?;
                owned(s.repeat(n))
            }
            Func::Default => {
                a.at_least(1)?;
                let mut vals = a.vals.into_iter();
                let fallback = vals.next().unwrap_or(Value::Nil);
                match vals.next() {
                    Some(given) if given.truthy() => given,
                    _ => fallback,
                }
            }
            Func::RegexReplaceAll | Func::RegexReplaceAllLiteral => {
                a.arity(3)?;
                let (re, s, repl) = (a.regex(0)?, a.str(1)?, a.str(2)?);
                owned(regex_replace(&re, s, repl, self == Func::RegexReplaceAll)?)
            }
            Func::Count => {
                a.arity(2)?;
                Value::Int(
                    i64::try_from(a.regex(0)?.find_iter(a.str(1)?).count()).unwrap_or(i64::MAX),
                )
            }
            Func::AlignLeft | Func::AlignRight => {
                a.arity(2)?;
                let count = a.int(0)?;
                check_len(usize::try_from(count).unwrap_or(0))?;
                owned(align(count, a.str(1)?, self == Func::AlignLeft))
            }
            Func::UnixEpoch | Func::UnixEpochMillis | Func::UnixEpochNanos => {
                a.arity(1)?;
                let ns = a.time(0)?;
                owned(
                    match self {
                        Func::UnixEpoch => ns.div_euclid(1_000_000_000),
                        Func::UnixEpochMillis => ns.div_euclid(1_000_000),
                        _ => ns,
                    }
                    .to_string(),
                )
            }
            Func::Date => {
                a.arity(2)?;
                let ns = match a.vals.get(1) {
                    Some(Value::Time(ns)) => *ns,
                    Some(Value::Int(secs)) => secs.saturating_mul(1_000_000_000),
                    _ => return Err(a.wrong_type(1, "time.Time")),
                };
                owned(format_time(a.str(0)?, ns))
            }
            Func::Add | Func::Mul => {
                a.at_least(1)?;
                let ints = a.vals.iter().map(to_int);
                Value::Int(if self == Func::Add {
                    ints.fold(0, i64::wrapping_add)
                } else {
                    ints.fold(1, i64::wrapping_mul)
                })
            }
            Func::Sub | Func::Div | Func::Mod => {
                a.arity(2)?;
                let (x, y) = (to_int(&a.vals[0]), to_int(&a.vals[1]));
                Value::Int(match self {
                    Func::Sub => x.wrapping_sub(y),
                    Func::Div => x.checked_div(y).ok_or("integer divide by zero")?,
                    _ => x.checked_rem(y).ok_or("integer divide by zero")?,
                })
            }
            Func::Addf | Func::Subf | Func::Mulf | Func::Divf => {
                a.at_least(1)?;
                let mut floats = a.vals.iter().map(to_float);
                let first = floats.next().unwrap_or(0.0);
                Value::Float(match self {
                    Func::Addf => floats.fold(first, |x, y| x + y),
                    Func::Subf => floats.fold(first, |x, y| x - y),
                    Func::Mulf => floats.fold(first, |x, y| x * y),
                    _ => floats.fold(first, |x, y| x / y),
                })
            }
            Func::Int => {
                a.arity(1)?;
                Value::Int(to_int(&a.vals[0]))
            }
            Func::Float64 => {
                a.arity(1)?;
                Value::Float(to_float(&a.vals[0]))
            }
            Func::Eq => {
                a.at_least(2)?;
                let mut any = false;
                for other in &a.vals[1..] {
                    any |= compare(&a.vals[0], other)?.is_eq();
                }
                Value::Bool(any)
            }
            Func::Ne | Func::Lt | Func::Le | Func::Gt | Func::Ge => {
                a.arity(2)?;
                let ord = compare(&a.vals[0], &a.vals[1])?;
                Value::Bool(match self {
                    Func::Ne => ord.is_ne(),
                    Func::Lt => ord.is_lt(),
                    Func::Le => ord.is_le(),
                    Func::Gt => ord.is_gt(),
                    _ => ord.is_ge(),
                })
            }
            // Go returns the first falsy (`and`) or truthy (`or`) argument, else the last.
            Func::And | Func::Or => {
                a.at_least(1)?;
                let want = self == Func::Or;
                let mut vals = a.vals.into_iter();
                let mut last = Value::Nil;
                for v in vals.by_ref() {
                    if v.truthy() == want {
                        return Ok(v);
                    }
                    last = v;
                }
                last
            }
            Func::Not => {
                a.arity(1)?;
                Value::Bool(!a.vals[0].truthy())
            }
            Func::Len => {
                a.arity(1)?;
                Value::Int(i64::try_from(a.str(0)?.len()).unwrap_or(i64::MAX))
            }
        })
    }
}

// ---------------------------------------------------------------------------------------------
// Go time formatting (UTC)

/// Civil date of a day count since 1970-01-01 (Howard Hinnant's algorithm).
fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const DAYS: [&str; 7] = [
    "Sunday",
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
];

fn name_at(names: &[&'static str], i: i64) -> &'static str {
    usize::try_from(i)
        .ok()
        .and_then(|i| names.get(i))
        .copied()
        .unwrap_or_default()
}

fn short(name: &str) -> String {
    name.get(..3).unwrap_or(name).to_owned()
}

/// Formats Unix nanoseconds in UTC with a Go reference layout such as `2006-01-02T15:04:05Z07:00`.
pub(super) fn format_time(layout: &str, ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let nanos = ns.rem_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (year, month, day) = civil(days);
    let (hour, minute, second) = (sod / 3600, sod % 3600 / 60, sod % 60);
    let yday = days - days_before_year(year) + 1;
    let weekday = (days + 4).rem_euclid(7);
    let hour12 = if hour % 12 == 0 { 12 } else { hour % 12 };

    let mut out = String::new();
    let mut rest = layout;
    while let Some(c) = rest.chars().next() {
        let starts = |p: &str| rest.starts_with(p);
        let lower_after = |n: usize| rest[n..].starts_with(|c: char| c.is_ascii_lowercase());
        let mut w = |len: usize, s: String| -> usize {
            out.push_str(&s);
            len
        };
        let consumed = match c {
            'J' if starts("January") => w(7, name_at(&MONTHS, month - 1).to_owned()),
            'J' if starts("Jan") && !lower_after(3) => w(3, short(name_at(&MONTHS, month - 1))),
            'M' if starts("Monday") => w(6, name_at(&DAYS, weekday).to_owned()),
            'M' if starts("Mon") && !lower_after(3) => w(3, short(name_at(&DAYS, weekday))),
            'M' if starts("MST") => w(3, "UTC".to_owned()),
            '0' if starts("002") => w(3, format!("{yday:03}")),
            '0' if starts("01") => w(2, format!("{month:02}")),
            '0' if starts("02") => w(2, format!("{day:02}")),
            '0' if starts("03") => w(2, format!("{hour12:02}")),
            '0' if starts("04") => w(2, format!("{minute:02}")),
            '0' if starts("05") => w(2, format!("{second:02}")),
            '0' if starts("06") => w(2, format!("{:02}", year.rem_euclid(100))),
            '1' if starts("15") => w(2, format!("{hour:02}")),
            '1' => w(1, month.to_string()),
            '2' if starts("2006") => w(4, format!("{year:04}")),
            '2' => w(1, day.to_string()),
            '_' if starts("_2") && !starts("_2006") => w(2, format!("{day:>2}")),
            '_' if starts("__2") => w(3, format!("{yday:>3}")),
            '3' => w(1, hour12.to_string()),
            '4' => w(1, minute.to_string()),
            '5' => w(1, second.to_string()),
            'P' if starts("PM") => w(2, if hour >= 12 { "PM" } else { "AM" }.to_owned()),
            'p' if starts("pm") => w(2, if hour >= 12 { "pm" } else { "am" }.to_owned()),
            '-' | 'Z' => {
                let offsets = [
                    ("070000", "+000000"),
                    ("07:00:00", "+00:00:00"),
                    ("0700", "+0000"),
                    ("07:00", "+00:00"),
                    ("07", "+00"),
                ];
                match offsets.iter().find(|(p, _)| rest[1..].starts_with(p)) {
                    Some((p, utc)) => w(
                        1 + p.len(),
                        if c == 'Z' {
                            "Z".to_owned()
                        } else {
                            (*utc).to_owned()
                        },
                    ),
                    None => w(1, c.to_string()),
                }
            }
            '.' | ',' if rest[1..].starts_with(['0', '9']) => {
                let digit = rest[1..].chars().next().unwrap_or('0');
                let n = rest[1..].chars().take_while(|d| *d == digit).count();
                if rest[1 + n..].starts_with(|d: char| d.is_ascii_digit()) {
                    w(1, c.to_string())
                } else {
                    let frac = format!("{nanos:09}");
                    let frac = &frac[..n.min(9)];
                    let frac = if digit == '9' {
                        frac.trim_end_matches('0')
                    } else {
                        frac
                    };
                    w(
                        1 + n,
                        if frac.is_empty() {
                            String::new()
                        } else {
                            format!("{c}{frac}")
                        },
                    )
                }
            }
            c => w(c.len_utf8(), c.to_string()),
        };
        rest = &rest[consumed..];
    }
    out
}

fn days_before_year(year: i64) -> i64 {
    let y = year - 1;
    365 * (year - 1970) + (y.div_euclid(4) - y.div_euclid(100) + y.div_euclid(400))
        - (1969 / 4 - 1969 / 100 + 1969 / 400)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::line::Labels;

    fn line(labels: &[(&str, &str)]) -> LogLine {
        LogLine {
            ts_ns: 1_796_825_251_250_000_000,
            line: "a log line".to_owned(),
            parsed: labels
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect::<Labels>(),
            ..LogLine::default()
        }
    }

    fn render(src: &str, labels: &[(&str, &str)]) -> Result<String, String> {
        Template::new(src)
            .map_err(|e| format!("compile: {e}"))?
            .render(&line(labels))
    }

    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a str);

    #[test]
    fn template_functions() {
        let ur = &[("user", "ann"), ("role", "admin")][..];
        let cases: &[Case<'_>] = &[
            ("id{{.user}}-{{  .role  }}", ur, "idann-admin"),
            (
                r#"{{.user}}:{{ Replace .role "admin" "root" -1 }}"#,
                ur,
                "ann:root",
            ),
            (
                r#"{{.user}}:{{ .role | replace "admin" "root" }}"#,
                ur,
                "ann:root",
            ),
            ("{{.user | title }}", ur, "Ann"),
            (
                "{{.role | substr 1 4 }} {{ .user | trunc 1 }} {{ .user | trunc 5 }}",
                ur,
                "dmi a ann",
            ),
            (
                r#"{{.user | trim }} {{ .role | trimAll "x" }} {{ .role | trimPrefix "xa" }} {{ .role | trimSuffix "nx" }}"#,
                &[("user", "  ann "), ("role", "xadminx")],
                "ann admin dminx xadmi",
            ),
            (
                "{{.user | lower }} {{ .role | upper }}",
                &[("user", "AnN"), ("role", "admin")],
                "ann ADMIN",
            ),
            (r#"{{ "ab" | repeat 2 }}"#, ur, "abab"),
            (
                r#"{{ if .user | contains "N"}}yes{{end}}-{{ if .user | contains "q"}}no{{end}}"#,
                &[("user", "AnN")],
                "yes-",
            ),
            (
                r#"{{ if .user | hasPrefix "An" }}yes{{end}}-{{ if .user | hasPrefix "N"}}no{{end}}"#,
                &[("user", "AnN")],
                "yes-",
            ),
            (
                r#"{{ regexReplaceAll "(N)" .user "m" }}"#,
                &[("user", "AnN")],
                "Anm",
            ),
            (
                r#"{{ regexReplaceAllLiteral "(N)" .user "${1}" }}"#,
                &[("user", "AnN")],
                "An${1}",
            ),
            (r#"{{.user | count "x|z" }}"#, &[("user", "xyz xyz")], "4"),
            (
                "id {{.user}}-{{  .role  }}",
                &[("role", "admin")],
                "id -admin",
            ),
            ("x {{.user | ToUpper }} y{{  .role  }}", ur, "x ANN yadmin"),
            (
                "{{ add .a 1 | sub .b | mul .c | div .d}}",
                &[("a", "2"), ("b", "5"), ("c", "4"), ("d", "24")],
                "3",
            ),
            (
                r#"{{.user | default "-" }}{{.role | default "-"}}{{.unknown | default "-"}}"#,
                &[("user", "ann"), ("role", "")],
                "ann--",
            ),
            (
                "{{ __timestamp__ | unixEpoch }} role {{ .role }}",
                &[("role", "7")],
                "1796825251 role 7",
            ),
            ("{{div .code 100 }}", &[("code", "404")], "4"),
            ("{{ __line__ }}", &[], "a log line"),
        ];
        for (src, labels, want) in cases {
            assert_eq!(render(src, labels).as_deref(), Ok(*want), "{src}");
        }
    }

    #[test]
    fn go_template_syntax() {
        let labels = &[("level", "error"), ("n", "5"), ("msg", "a b")][..];
        let cases = [
            (
                "{{ if eq .level \"error\" }}E{{ else if eq .level \"warn\" }}W{{ else }}-{{ end }}",
                "E",
            ),
            ("{{if .missing}}x{{else}}y{{end}}", "y"),
            ("a  {{- .level -}}  b", "aerrorb"),
            ("a {{/* comment */}} b", "a  b"),
            ("{{ ToUpper (TrimSpace .msg) }}", "A B"),
            ("{{ .msg | ToUpper | TrimSpace }}", "A B"),
            ("{{ if and .level (not .missing) }}ok{{ end }}", "ok"),
            (
                "{{ alignLeft 5 .level }}|{{ alignRight 7 .level }}",
                "error|  error",
            ),
            // A piped value becomes the last argument, here the replacement.
            (
                "{{ .msg | regexReplaceAll \"(\\\\w)\" \"<$1>\" }}",
                "<$a b>",
            ),
            (
                "{{ regexReplaceAll \"(\\\\w+)\" .msg \"<$1>\" }}",
                "<a> <b>",
            ),
            ("{{ .5 }} {{ 1e-5 }} {{ -3 }}", "0.5 1e-05 -3"),
            ("{{ `raw \\n` }}", "raw \\n"),
            (
                "{{ addf .n 0.5 }} {{ divf 1 4 }} {{ mulf 1e6 1e3 }}",
                "5.5 0.25 1e+09",
            ),
        ];
        for (src, want) in cases {
            assert_eq!(render(src, labels).as_deref(), Ok(want), "{src}");
        }
    }

    #[test]
    fn unsupported_syntax_is_a_compile_error() {
        for src in [
            "{{ range .x }}{{ end }}",
            "{{ with .x }}{{ end }}",
            "{{ $x := 1 }}",
            "{{ .a.b }}",
            "{{ . }}",
            "{{ printf \"%s\" .x }}",
            "{{ if .x }}",
            "{{ end }}",
            "{{ .x",
            "{{ }}",
            "{{ .x .y }}",
            "{{ .x | .y }}",
            r#"{{ regexReplaceAll "(" .x "" }}"#,
        ] {
            assert!(Template::new(src).is_err(), "{src}");
        }
    }

    #[test]
    fn rejects_deep_nesting() {
        let parens = format!("{{{{{}1{}}}}}", "(".repeat(10_000), ")".repeat(10_000));
        let ifs = format!("{}x{}", "{{if 1}}".repeat(10_000), "{{end}}".repeat(10_000));
        for src in [parens, ifs] {
            let err = Template::new(&src).expect_err(&src[..20]);
            assert!(err.contains("too deeply"), "{err}");
        }
        assert_eq!(
            render("{{ ((1)) }}{{if 1}}{{if 1}}x{{end}}{{end}}", &[]).as_deref(),
            Ok("1x")
        );
    }

    #[test]
    fn output_is_bounded() {
        let big = "x".repeat(100_000);
        let labels = &[("big", big.as_str())][..];
        for src in [
            r#"{{ alignLeft 1099511627776 "x" }}"#,
            r#"{{ alignRight 1099511627776 "x" }}"#,
            "{{ repeat 11 .big }}",
            r#"{{ replace "" .big .big }}"#,
            r#"{{ Replace .big "x" .big -1 }}"#,
            r#"{{ regexReplaceAll "x" .big .big }}"#,
            r#"{{ regexReplaceAll ".+" .big "$0$0$0$0$0$0$0$0$0$0$0" }}"#,
            r#"{{ regexReplaceAllLiteral "" .big .big }}"#,
            "{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}{{.big}}",
        ] {
            let err = render(src, labels).expect_err(src);
            assert!(err.contains("exceeds"), "{src}: {err}");
        }
        assert_eq!(
            render(r#"{{ Replace .big "x" "yy" 2 | trunc 5 }}"#, labels).as_deref(),
            Ok("yyyyx")
        );
    }

    #[test]
    fn runtime_errors() {
        // Wrong arity fails per line, not at compile time.
        assert!(render(r#"{{replace "x" .user}}"#, &[("user", "ann")]).is_err());
        assert!(render("{{ div 1 0 }}", &[]).is_err());
        assert!(render("{{ trunc .n .x }}", &[("n", "1")]).is_err());
    }

    #[test]
    fn time_layouts() {
        // 2026-12-09 14:07:31.25 UTC, a Wednesday.
        let ns = 1_796_825_251_250_000_000;
        let cases = [
            ("2006-01-02", "2026-12-09"),
            ("2006-01-02T15:04:05.000Z07:00", "2026-12-09T14:07:31.250Z"),
            (
                "Mon Jan _2 3:04:05.999 PM MST -0700 002",
                "Wed Dec  9 2:07:31.25 PM UTC +0000 343",
            ),
            ("Monday, January 2 06 .9", "Wednesday, December 9 26 .2"),
            (
                "2006-01-02 15:04:05.999999999 -0700 MST",
                "2026-12-09 14:07:31.25 +0000 UTC",
            ),
        ];
        for (layout, want) in cases {
            assert_eq!(format_time(layout, ns), want, "{layout}");
        }
        assert_eq!(
            format_time("2006-01-02 15:04:05", -1),
            "1969-12-31 23:59:59"
        );
        assert_eq!(
            format_time("2006-01-02 002", 951_782_400_000_000_000),
            "2000-02-29 060"
        );
    }

    #[test]
    fn floats_print_like_go() {
        let cases = [
            (2.5, "2.5"),
            (3.0, "3"),
            (100_000.0, "100000"),
            (1e6, "1e+06"),
            (1_234_567.0, "1.234567e+06"),
            (0.0001, "0.0001"),
            (1.5e-5, "1.5e-05"),
        ];
        for (f, want) in cases {
            assert_eq!(go_float(f), want);
        }
    }
}
