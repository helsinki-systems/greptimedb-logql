//! Recursive descent parser for LogQL, accepting the same grammar as Loki.

use std::time::Duration;

use super::ast::{
    BinaryExpr, BinaryOp, CmpOp, Expr, GroupModifier, Grouping, LabelFilter, LabelFormatOp,
    LabelReplace, LabelSelector, LineFilterOp, LogExpr, MatchOp, Matcher, Parser as LineParser,
    RangeAgg, RangeOp, SampleExpr, Stage, Unwrap, UnwrapConversion, VectorAgg, VectorMatching,
    VectorOp,
};
use super::lexer::{Tok, Token, lex};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("parse error at {pos}: {msg}")]
pub struct ParseError {
    /// Byte offset into the query
    pub pos: usize,
    pub msg: String,
}

impl ParseError {
    pub(super) fn new(pos: usize, msg: impl Into<String>) -> Self {
        Self {
            pos,
            msg: msg.into(),
        }
    }
}

type Result<T> = std::result::Result<T, ParseError>;

/// Maximum depth of the syntax tree, counting parentheses. Every pass over the tree recurses, so
/// this keeps deep (`((((…))))`) or long (`a="1" or a="1" or …`) queries from overflowing the stack.
const MAX_DEPTH: usize = 64;

/// Parses a full LogQL query.
pub fn parse(input: &str) -> Result<Expr> {
    let mut p = Parser::new(input)?;
    let node = p.expr(0)?;
    p.eof()?;
    Ok(match node {
        Node::Log(log, _) => Expr::Log(log),
        Node::Sample(sample) => Expr::Sample(sample),
    })
}

/// Parses a log query; sample expressions are an error.
pub fn parse_log_expr(input: &str) -> Result<LogExpr> {
    match parse(input)? {
        Expr::Log(log) => Ok(log),
        Expr::Sample(_) => Err(ParseError::new(
            0,
            "expected a log query, got a metric query",
        )),
    }
}

/// Parses a bare stream selector, `{a="b", c=~"d"}`, as in `/series?match[]=`.
pub fn parse_selector(input: &str) -> Result<Vec<Matcher>> {
    let mut p = Parser::new(input)?;
    let selector = p.selector()?;
    p.eof()?;
    Ok(selector)
}

/// Binding strength of binary operators, as in Prometheus.
fn precedence(op: BinaryOp) -> u8 {
    match op {
        BinaryOp::Or => 1,
        BinaryOp::And | BinaryOp::Unless => 2,
        BinaryOp::Eq
        | BinaryOp::Neq
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::Lt
        | BinaryOp::Le => 3,
        BinaryOp::Add | BinaryOp::Sub => 4,
        BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => 5,
        BinaryOp::Pow => 6,
    }
}

fn binary_op(tok: &Tok) -> Option<BinaryOp> {
    Some(match tok {
        Tok::Ident(s) => match s.as_str() {
            "or" => BinaryOp::Or,
            "and" => BinaryOp::And,
            "unless" => BinaryOp::Unless,
            _ => return None,
        },
        Tok::CmpEq => BinaryOp::Eq,
        Tok::Neq => BinaryOp::Neq,
        Tok::Gt => BinaryOp::Gt,
        Tok::Ge => BinaryOp::Ge,
        Tok::Lt => BinaryOp::Lt,
        Tok::Le => BinaryOp::Le,
        Tok::Add => BinaryOp::Add,
        Tok::Sub => BinaryOp::Sub,
        Tok::Mul => BinaryOp::Mul,
        Tok::Div => BinaryOp::Div,
        Tok::Mod => BinaryOp::Mod,
        Tok::Pow => BinaryOp::Pow,
        _ => return None,
    })
}

/// `QuantileOverTime` gets a placeholder parameter that the caller fills in.
fn range_op(name: &str) -> Option<RangeOp> {
    Some(match name {
        "count_over_time" => RangeOp::CountOverTime,
        "rate" => RangeOp::Rate,
        "bytes_over_time" => RangeOp::BytesOverTime,
        "bytes_rate" => RangeOp::BytesRate,
        "absent_over_time" => RangeOp::AbsentOverTime,
        "sum_over_time" => RangeOp::SumOverTime,
        "avg_over_time" => RangeOp::AvgOverTime,
        "max_over_time" => RangeOp::MaxOverTime,
        "min_over_time" => RangeOp::MinOverTime,
        "first_over_time" => RangeOp::FirstOverTime,
        "last_over_time" => RangeOp::LastOverTime,
        "stddev_over_time" => RangeOp::StddevOverTime,
        "stdvar_over_time" => RangeOp::StdvarOverTime,
        "quantile_over_time" => RangeOp::QuantileOverTime(0.0),
        "rate_counter" => RangeOp::RateCounter,
        _ => return None,
    })
}

/// `Topk` and `Bottomk` get a placeholder parameter that the caller fills in.
fn vector_op(name: &str) -> Option<VectorOp> {
    Some(match name {
        "sum" => VectorOp::Sum,
        "avg" => VectorOp::Avg,
        "min" => VectorOp::Min,
        "max" => VectorOp::Max,
        "count" => VectorOp::Count,
        "stddev" => VectorOp::Stddev,
        "stdvar" => VectorOp::Stdvar,
        "topk" => VectorOp::Topk(0),
        "bottomk" => VectorOp::Bottomk(0),
        "sort" => VectorOp::Sort,
        "sort_desc" => VectorOp::SortDesc,
        _ => return None,
    })
}

/// A parsed (sub)expression before we know whether its context wants logs or samples.
#[derive(Debug)]
enum Node {
    /// With the position of the query, for errors
    Log(LogExpr, usize),
    Sample(SampleExpr),
}

impl Node {
    fn into_sample(self) -> Result<SampleExpr> {
        match self {
            Node::Sample(sample) => Ok(sample),
            Node::Log(_, pos) => Err(ParseError::new(
                pos,
                "expected a metric query; wrap log queries in a range aggregation such as count_over_time({…}[5m])",
            )),
        }
    }
}

/// The argument of a range aggregation; `range` is `None` until we've seen it.
#[derive(Debug)]
struct LogRange {
    log: LogExpr,
    unwrap: Option<Unwrap>,
    range: Option<Duration>,
    offset: Option<Duration>,
}

#[derive(Debug)]
struct Parser {
    toks: Vec<Token>,
    /// Index of the next token, never past the final `Eof`
    i: usize,
    /// Current recursion depth of `expr`, `log_range` and `label_filter`
    nesting: usize,
}

impl Parser {
    fn new(input: &str) -> Result<Self> {
        Ok(Self {
            toks: lex(input)?,
            i: 0,
            nesting: 0,
        })
    }

    /// Runs `f` one level deeper, failing past `MAX_DEPTH`.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.check_depth(1)?;
        self.nesting += 1;
        let result = f(self);
        self.nesting -= 1;
        result
    }

    /// Fails if a subtree of `depth` at the current nesting exceeds `MAX_DEPTH`.
    fn check_depth(&self, depth: usize) -> Result<()> {
        if self.nesting + depth > MAX_DEPTH {
            return Err(ParseError::new(self.pos(), "query is nested too deeply"));
        }
        Ok(())
    }

    fn peek(&self) -> &Tok {
        self.peek_at(0)
    }

    fn peek_at(&self, n: usize) -> &Tok {
        &self.toks[(self.i + n).min(self.toks.len() - 1)].tok
    }

    fn pos(&self) -> usize {
        self.toks[self.i].pos
    }

    fn bump(&mut self) -> Tok {
        let tok = self.peek().clone();
        self.i = (self.i + 1).min(self.toks.len() - 1);
        tok
    }

    fn eat(&mut self, tok: &Tok) -> bool {
        let found = self.peek() == tok;
        if found {
            self.bump();
        }
        found
    }

    fn at_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Tok::Ident(s) if s == kw)
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        let found = self.at_kw(kw);
        if found {
            self.bump();
        }
        found
    }

    fn expect(&mut self, tok: &Tok) -> Result<()> {
        if self.eat(tok) {
            Ok(())
        } else {
            Err(self.unexpected(&tok.describe()))
        }
    }

    fn unexpected(&self, expected: &str) -> ParseError {
        ParseError::new(
            self.pos(),
            format!("unexpected {}, expected {expected}", self.peek().describe()),
        )
    }

    fn ident(&mut self, what: &str) -> Result<String> {
        match self.peek() {
            Tok::Ident(s) => {
                let s = s.clone();
                self.bump();
                Ok(s)
            }
            _ => Err(self.unexpected(what)),
        }
    }

    fn string(&mut self) -> Result<String> {
        match self.peek() {
            Tok::Str(s) => {
                let s = s.clone();
                self.bump();
                Ok(s)
            }
            _ => Err(self.unexpected("string")),
        }
    }

    /// A number literal with optional sign.
    fn number(&mut self) -> Result<f64> {
        let negative = self.eat(&Tok::Sub);
        if !negative {
            self.eat(&Tok::Add);
        }
        match *self.peek() {
            Tok::Num(n) => {
                self.bump();
                Ok(if negative { -n } else { n })
            }
            _ => Err(self.unexpected("number")),
        }
    }

    /// `item (, item)*`
    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T>) -> Result<Vec<T>> {
        let mut items = vec![item(self)?];
        while self.eat(&Tok::Comma) {
            items.push(item(self)?);
        }
        Ok(items)
    }

    fn eof(&self) -> Result<()> {
        match self.peek() {
            Tok::Eof => Ok(()),
            Tok::Range(_) => Err(ParseError::new(
                self.pos(),
                "a range is only allowed inside a range aggregation such as count_over_time({…}[5m])",
            )),
            _ => Err(self.unexpected("end of input")),
        }
    }

    /// Binary operators by precedence climbing; operands bind tighter than `min_prec`.
    fn expr(&mut self, min_prec: u8) -> Result<Node> {
        self.nested(|p| p.binary_expr(min_prec))
    }

    fn binary_expr(&mut self, min_prec: u8) -> Result<Node> {
        let mut lhs = self.primary()?;
        let mut depth = match &lhs {
            Node::Log(log, _) => pipeline_depth(&log.pipeline),
            Node::Sample(sample) => sample_depth(sample),
        };
        while let Some(op) = binary_op(self.peek()) {
            let prec = precedence(op);
            if prec < min_prec {
                break;
            }
            let pos = self.pos();
            self.bump();
            let lhs_sample = lhs.into_sample()?;
            let return_bool = self.eat_kw("bool");
            if return_bool && precedence(op) != 3 {
                return Err(ParseError::new(
                    pos,
                    "bool modifier is only allowed on comparisons",
                ));
            }
            let matching = self.vector_matching()?;
            // `^` is right-associative, everything else left-associative
            let rhs_min = if op == BinaryOp::Pow { prec } else { prec + 1 };
            let rhs = self.expr(rhs_min)?.into_sample()?;
            depth = 1 + depth.max(sample_depth(&rhs));
            self.check_depth(depth)?;
            lhs = Node::Sample(SampleExpr::Binary(Box::new(BinaryExpr {
                op,
                return_bool,
                matching,
                lhs: lhs_sample,
                rhs,
            })));
        }
        Ok(lhs)
    }

    /// `on (a) group_left (b)`, `ignoring (a)`
    fn vector_matching(&mut self) -> Result<Option<VectorMatching>> {
        let on = if self.eat_kw("on") {
            true
        } else if self.eat_kw("ignoring") {
            false
        } else {
            return Ok(None);
        };
        let labels = self.labels()?;
        let left = self.eat_kw("group_left");
        let group = if left || self.eat_kw("group_right") {
            let labels = if *self.peek() == Tok::LParen {
                self.labels()?
            } else {
                Vec::new()
            };
            Some(if left {
                GroupModifier::Left(labels)
            } else {
                GroupModifier::Right(labels)
            })
        } else {
            None
        };
        Ok(Some(VectorMatching { on, labels, group }))
    }

    fn primary(&mut self) -> Result<Node> {
        let pos = self.pos();
        match self.peek() {
            Tok::LBrace => Ok(Node::Log(self.log_expr()?, pos)),
            Tok::LParen => {
                self.bump();
                let node = self.expr(0)?;
                self.expect(&Tok::RParen)?;
                Ok(node)
            }
            Tok::Num(_) | Tok::Add | Tok::Sub => {
                Ok(Node::Sample(SampleExpr::Literal(self.number()?)))
            }
            Tok::Ident(name) => {
                let name = name.clone();
                self.function(&name).map(Node::Sample)
            }
            _ => Err(self.unexpected("expression")),
        }
    }

    fn function(&mut self, name: &str) -> Result<SampleExpr> {
        let pos = self.pos();
        let call = *self.peek_at(1) == Tok::LParen;
        if let Some(op) = range_op(name) {
            self.bump();
            return self.range_agg(name, op, pos);
        }
        if let Some(op) = vector_op(name) {
            self.bump();
            return self.vector_agg(op);
        }
        match name {
            "vector" if call => {
                self.bump();
                self.bump();
                let n = self.number()?;
                self.expect(&Tok::RParen)?;
                Ok(SampleExpr::VectorLiteral(n))
            }
            "label_replace" if call => {
                self.bump();
                self.bump();
                let inner = self.expr(0)?.into_sample()?;
                let mut arg = || -> Result<String> {
                    self.expect(&Tok::Comma)?;
                    self.string()
                };
                let (dst, replacement, src, regex) = (arg()?, arg()?, arg()?, arg()?);
                self.expect(&Tok::RParen)?;
                Ok(SampleExpr::LabelReplace(Box::new(LabelReplace {
                    inner,
                    dst,
                    replacement,
                    src,
                    regex,
                })))
            }
            _ if call => Err(ParseError::new(
                pos,
                format!("unsupported function {name:?}"),
            )),
            _ => Err(self.unexpected("expression")),
        }
    }

    /// After the function name: `(log_range) grouping?`
    fn range_agg(&mut self, name: &str, mut op: RangeOp, pos: usize) -> Result<SampleExpr> {
        use RangeOp as R;
        self.expect(&Tok::LParen)?;
        if let RangeOp::QuantileOverTime(q) = &mut op {
            *q = self.number()?;
            self.expect(&Tok::Comma)?;
        }
        let LogRange {
            log,
            unwrap,
            range,
            offset,
        } = self.log_range()?;
        let Some(range) = range else {
            return Err(self.unexpected("range such as [5m]"));
        };
        self.expect(&Tok::RParen)?;
        let grouping = self.grouping()?;

        // Loki's rules for which range aggregations need or allow unwrap and grouping
        let needs_unwrap = matches!(
            op,
            R::SumOverTime
                | R::AvgOverTime
                | R::MaxOverTime
                | R::MinOverTime
                | R::FirstOverTime
                | R::LastOverTime
                | R::StddevOverTime
                | R::StdvarOverTime
                | R::QuantileOverTime(_)
                | R::RateCounter
        );
        if unwrap.is_none() && needs_unwrap {
            return Err(ParseError::new(pos, format!("{name} requires | unwrap")));
        }
        if unwrap.is_some() && !needs_unwrap && !matches!(op, R::Rate | R::AbsentOverTime) {
            return Err(ParseError::new(
                pos,
                format!("{name} can't be used with | unwrap"),
            ));
        }
        if grouping.is_some()
            && matches!(
                op,
                R::CountOverTime | R::BytesOverTime | R::BytesRate | R::SumOverTime
            )
        {
            return Err(ParseError::new(
                pos,
                format!("grouping is not allowed for {name}"),
            ));
        }
        Ok(SampleExpr::Range(RangeAgg {
            op,
            log,
            unwrap,
            range,
            offset,
            grouping,
        }))
    }

    /// `{…} | stages [5m] offset 1h`, `{…}[5m] | stages`, `({…} | stages)[5m]`
    fn log_range(&mut self) -> Result<LogRange> {
        if self.eat(&Tok::LParen) {
            let mut inner = self.nested(Self::log_range)?;
            self.expect(&Tok::RParen)?;
            if inner.range.is_none() {
                (inner.range, inner.offset) = self.range_offset()?;
            }
            return Ok(inner);
        }
        let selector = self.selector()?;
        let (mut range, mut offset) = self.range_offset()?;
        let (pipeline, unwrap) = self.pipeline(true)?;
        if range.is_none() {
            (range, offset) = self.range_offset()?;
        }
        Ok(LogRange {
            log: LogExpr { selector, pipeline },
            unwrap,
            range,
            offset,
        })
    }

    /// An optional `[5m]`, optionally followed by `offset 1h`.
    fn range_offset(&mut self) -> Result<(Option<Duration>, Option<Duration>)> {
        let Tok::Range(range) = *self.peek() else {
            return Ok((None, None));
        };
        self.bump();
        if !self.eat_kw("offset") {
            return Ok((Some(range), None));
        }
        match *self.peek() {
            Tok::Dur(offset) => {
                self.bump();
                Ok((Some(range), Some(offset)))
            }
            _ => Err(self.unexpected("duration")),
        }
    }

    /// After the name: `(5, expr)`, with grouping before or after.
    fn vector_agg(&mut self, mut op: VectorOp) -> Result<SampleExpr> {
        let mut grouping = self.grouping()?;
        self.expect(&Tok::LParen)?;
        if let VectorOp::Topk(k) | VectorOp::Bottomk(k) = &mut op {
            let pos = self.pos();
            let n = self.number()?;
            // Integral floats print without fraction, so this rejects 1.5, -1 and 1e30
            *k = n
                .to_string()
                .parse()
                .ok()
                .filter(|&k| k > 0)
                .ok_or_else(|| {
                    ParseError::new(pos, format!("expected a positive integer, got {n}"))
                })?;
            self.expect(&Tok::Comma)?;
        }
        let inner = self.expr(0)?.into_sample()?;
        self.expect(&Tok::RParen)?;
        if grouping.is_none() {
            grouping = self.grouping()?;
        }
        Ok(SampleExpr::Vector(VectorAgg {
            op,
            grouping,
            inner: Box::new(inner),
        }))
    }

    /// An optional `by (a, b)` or `without (a)`.
    fn grouping(&mut self) -> Result<Option<Grouping>> {
        let without = if self.eat_kw("by") {
            false
        } else if self.eat_kw("without") {
            true
        } else {
            return Ok(None);
        };
        Ok(Some(Grouping {
            without,
            labels: self.labels()?,
        }))
    }

    /// `(a, b)`, possibly empty
    fn labels(&mut self) -> Result<Vec<String>> {
        self.expect(&Tok::LParen)?;
        if self.eat(&Tok::RParen) {
            return Ok(Vec::new());
        }
        let labels = self.list(|p| p.ident("label name"))?;
        self.expect(&Tok::RParen)?;
        Ok(labels)
    }

    fn log_expr(&mut self) -> Result<LogExpr> {
        let selector = self.selector()?;
        let (pipeline, _) = self.pipeline(false)?;
        Ok(LogExpr { selector, pipeline })
    }

    /// `{a="b", c=~"d"}`; empty `{}` is allowed and matches every stream.
    fn selector(&mut self) -> Result<Vec<Matcher>> {
        self.expect(&Tok::LBrace)?;
        if self.eat(&Tok::RBrace) {
            return Ok(Vec::new());
        }
        let matchers = self.list(Self::matcher)?;
        self.expect(&Tok::RBrace)?;
        Ok(matchers)
    }

    fn matcher(&mut self) -> Result<Matcher> {
        let name = self.ident("label name")?;
        let Some(op) = self.match_op() else {
            return Err(self.unexpected("one of = != =~ !~"));
        };
        Ok(Matcher {
            name,
            op,
            value: self.string()?,
        })
    }

    fn match_op(&mut self) -> Option<MatchOp> {
        let op = match self.peek() {
            Tok::Eq => MatchOp::Eq,
            Tok::Neq => MatchOp::Neq,
            Tok::Re => MatchOp::Re,
            Tok::Nre => MatchOp::Nre,
            _ => return None,
        };
        self.bump();
        Some(op)
    }

    /// Stages after a selector. With `allow_unwrap` (in range aggregations) it may end in
    /// `| unwrap x`, followed only by label filters.
    fn pipeline(&mut self, allow_unwrap: bool) -> Result<(Vec<Stage>, Option<Unwrap>)> {
        let mut stages = Vec::new();
        let mut unwrap: Option<Unwrap> = None;
        loop {
            let pos = self.pos();
            let stage = if let Some(op) = self.line_filter_op() {
                self.line_filter(op)?
            } else if self.eat(&Tok::Pipe) {
                if self.at_kw("unwrap") {
                    if !allow_unwrap || unwrap.is_some() {
                        return Err(ParseError::new(
                            self.pos(),
                            "unwrap is only allowed once, inside a range aggregation such as sum_over_time",
                        ));
                    }
                    unwrap = Some(self.unwrap()?);
                    continue;
                }
                self.stage()?
            } else {
                return Ok((stages, unwrap));
            };
            match (&mut unwrap, stage) {
                (None, stage) => stages.push(stage),
                (Some(unwrap), Stage::LabelFilter(filter)) => unwrap.post_filters.push(filter),
                (Some(_), _) => {
                    return Err(ParseError::new(pos, "only label filters may follow unwrap"));
                }
            }
        }
    }

    fn line_filter_op(&mut self) -> Option<LineFilterOp> {
        let op = match self.peek() {
            Tok::PipeExact => LineFilterOp::Contains,
            Tok::Neq => LineFilterOp::NotContains,
            Tok::PipeMatch => LineFilterOp::Match,
            Tok::Nre => LineFilterOp::NotMatch,
            Tok::PipePattern => LineFilterOp::Pattern,
            Tok::Npa => LineFilterOp::NotPattern,
            _ => return None,
        };
        self.bump();
        Some(op)
    }

    /// After the operator: `"a" or "b"`
    fn line_filter(&mut self, op: LineFilterOp) -> Result<Stage> {
        let mut values = vec![self.line_filter_value()?];
        while self.at_kw("or") && matches!(self.peek_at(1), Tok::Str(_)) {
            self.bump();
            values.push(self.line_filter_value()?);
        }
        Ok(Stage::LineFilter { op, values })
    }

    fn line_filter_value(&mut self) -> Result<String> {
        if self.at_kw("ip") && *self.peek_at(1) == Tok::LParen {
            return Err(ParseError::new(self.pos(), "ip() filters are unsupported"));
        }
        self.string()
    }

    /// A stage after `|`.
    fn stage(&mut self) -> Result<Stage> {
        let kw = match self.peek() {
            Tok::Ident(kw) => kw.clone(),
            _ => return Ok(Stage::LabelFilter(self.label_filter()?)),
        };
        let parser = match kw.as_str() {
            "json" => {
                self.bump();
                LineParser::Json(self.extraction_params()?)
            }
            "logfmt" => {
                self.bump();
                let (mut strict, mut keep_empty) = (false, false);
                while let Tok::Flag(flag) = self.peek() {
                    match flag.as_str() {
                        "strict" => strict = true,
                        "keep-empty" => keep_empty = true,
                        _ => {
                            return Err(ParseError::new(
                                self.pos(),
                                format!("unknown logfmt flag --{flag}"),
                            ));
                        }
                    }
                    self.bump();
                }
                LineParser::Logfmt {
                    strict,
                    keep_empty,
                    params: self.extraction_params()?,
                }
            }
            "regexp" => {
                self.bump();
                LineParser::Regexp(self.string()?)
            }
            "pattern" => {
                self.bump();
                LineParser::Pattern(self.string()?)
            }
            "unpack" => {
                self.bump();
                LineParser::Unpack
            }
            _ => return self.non_parser_stage(&kw),
        };
        Ok(Stage::Parser(parser))
    }

    fn non_parser_stage(&mut self, kw: &str) -> Result<Stage> {
        let stage = match kw {
            "line_format" => {
                self.bump();
                Stage::LineFormat(self.string()?)
            }
            "label_format" => {
                self.bump();
                Stage::LabelFormat(self.list(Self::label_format_op)?)
            }
            "drop" => {
                self.bump();
                Stage::Drop(self.list(Self::label_selector)?)
            }
            "keep" => {
                self.bump();
                Stage::Keep(self.list(Self::label_selector)?)
            }
            "decolorize" => {
                self.bump();
                Stage::Decolorize
            }
            _ => Stage::LabelFilter(self.label_filter()?),
        };
        Ok(stage)
    }

    /// Optional `a="b.c", d` of `json`/`logfmt`; bare `d` means `d="d"`.
    fn extraction_params(&mut self) -> Result<Vec<(String, String)>> {
        if !matches!(self.peek(), Tok::Ident(_)) {
            return Ok(Vec::new());
        }
        self.list(|p| {
            let label = p.ident("label name")?;
            let key = if p.eat(&Tok::Eq) {
                p.string()?
            } else {
                label.clone()
            };
            Ok((label, key))
        })
    }

    /// `dst=src` or `dst="{{.template}}"`
    fn label_format_op(&mut self) -> Result<LabelFormatOp> {
        let dst = self.ident("label name")?;
        self.expect(&Tok::Eq)?;
        let op = match self.peek() {
            Tok::Ident(src) => LabelFormatOp::Rename {
                dst,
                src: src.clone(),
            },
            Tok::Str(template) => LabelFormatOp::Template {
                dst,
                template: template.clone(),
            },
            _ => return Err(self.unexpected("label name or template string")),
        };
        self.bump();
        Ok(op)
    }

    /// `a` or `a="b"` in `drop`/`keep`
    fn label_selector(&mut self) -> Result<LabelSelector> {
        let name = self.ident("label name")?;
        match self.match_op() {
            Some(op) => Ok(LabelSelector::Matcher(Matcher {
                name,
                op,
                value: self.string()?,
            })),
            None => Ok(LabelSelector::Name(name)),
        }
    }

    /// `or` of `and`s; `,`, `and` and plain whitespace all mean `and`.
    fn label_filter(&mut self) -> Result<LabelFilter> {
        self.nested(Self::label_filter_or)
    }

    fn label_filter_or(&mut self) -> Result<LabelFilter> {
        let mut lhs = self.label_filter_and()?;
        let mut depth = filter_depth(&lhs);
        while self.eat_kw("or") {
            let rhs = self.label_filter_and()?;
            depth = 1 + depth.max(filter_depth(&rhs));
            self.check_depth(depth)?;
            lhs = LabelFilter::Or(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn label_filter_and(&mut self) -> Result<LabelFilter> {
        let mut lhs = self.label_filter_atom()?;
        let mut depth = filter_depth(&lhs);
        loop {
            let juxtaposed = *self.peek() == Tok::LParen
                || (matches!(self.peek(), Tok::Ident(kw) if kw != "or")
                    && is_comparison(self.peek_at(1)));
            if !(self.eat_kw("and") || self.eat(&Tok::Comma) || juxtaposed) {
                return Ok(lhs);
            }
            let rhs = self.label_filter_atom()?;
            depth = 1 + depth.max(filter_depth(&rhs));
            self.check_depth(depth)?;
            lhs = LabelFilter::And(Box::new(lhs), Box::new(rhs));
        }
    }

    fn label_filter_atom(&mut self) -> Result<LabelFilter> {
        if self.eat(&Tok::LParen) {
            let filter = self.label_filter()?;
            self.expect(&Tok::RParen)?;
            return Ok(filter);
        }
        let name = self.ident("label filter")?;
        let match_op = match self.peek() {
            Tok::Eq => Some(MatchOp::Eq),
            Tok::Neq => Some(MatchOp::Neq),
            Tok::Re => Some(MatchOp::Re),
            Tok::Nre => Some(MatchOp::Nre),
            _ => None,
        };
        let cmp_op = match self.peek() {
            Tok::Eq | Tok::CmpEq => Some(CmpOp::Eq),
            Tok::Neq => Some(CmpOp::Neq),
            Tok::Gt => Some(CmpOp::Gt),
            Tok::Ge => Some(CmpOp::Ge),
            Tok::Lt => Some(CmpOp::Lt),
            Tok::Le => Some(CmpOp::Le),
            _ => None,
        };
        if match_op.is_none() && cmp_op.is_none() {
            return Err(self.unexpected("comparison operator"));
        }
        self.bump();
        let filter = match (self.peek().clone(), match_op, cmp_op) {
            (Tok::Str(value), Some(op), _) => {
                self.bump();
                LabelFilter::Matcher(Matcher { name, op, value })
            }
            (Tok::Num(_) | Tok::Add | Tok::Sub, _, Some(op)) => LabelFilter::Number {
                name,
                op,
                value: self.number()?,
            },
            (Tok::Dur(value), _, Some(op)) => {
                self.bump();
                LabelFilter::Duration { name, op, value }
            }
            (Tok::Bytes(value), _, Some(op)) => {
                self.bump();
                LabelFilter::Bytes { name, op, value }
            }
            (Tok::Ident(f), _, Some(_)) if f == "ip" && *self.peek_at(1) == Tok::LParen => {
                return Err(ParseError::new(
                    self.pos(),
                    "ip() label filters are unsupported",
                ));
            }
            (_, Some(_), None) => return Err(self.unexpected("string")),
            (_, None, _) => return Err(self.unexpected("number, duration or byte size")),
            (_, Some(_), Some(_)) => {
                return Err(self.unexpected("string, number, duration or byte size"));
            }
        };
        Ok(filter)
    }

    /// `unwrap x`, `unwrap duration(x)`, `unwrap bytes(x)`
    fn unwrap(&mut self) -> Result<Unwrap> {
        self.bump();
        let conversion = match self.peek() {
            Tok::Ident(f) if *self.peek_at(1) == Tok::LParen => match f.as_str() {
                "duration" | "duration_seconds" => UnwrapConversion::Duration,
                "bytes" => UnwrapConversion::Bytes,
                _ => {
                    return Err(ParseError::new(
                        self.pos(),
                        format!("unknown unwrap conversion {f:?}"),
                    ));
                }
            },
            _ => UnwrapConversion::None,
        };
        let label = if conversion == UnwrapConversion::None {
            self.ident("label name")?
        } else {
            self.bump();
            self.bump();
            let label = self.ident("label name")?;
            self.expect(&Tok::RParen)?;
            label
        };
        Ok(Unwrap {
            label,
            conversion,
            post_filters: Vec::new(),
        })
    }
}

fn is_comparison(tok: &Tok) -> bool {
    matches!(
        tok,
        Tok::Eq
            | Tok::CmpEq
            | Tok::Neq
            | Tok::Re
            | Tok::Nre
            | Tok::Gt
            | Tok::Ge
            | Tok::Lt
            | Tok::Le
    )
}

// Depths of already-checked subtrees, so recursing is safe.

fn sample_depth(sample: &SampleExpr) -> usize {
    1 + match sample {
        SampleExpr::Binary(b) => sample_depth(&b.lhs).max(sample_depth(&b.rhs)),
        SampleExpr::Vector(v) => sample_depth(&v.inner),
        SampleExpr::LabelReplace(l) => sample_depth(&l.inner),
        SampleExpr::Range(r) => {
            let post = r.unwrap.iter().flat_map(|u| &u.post_filters);
            pipeline_depth(&r.log.pipeline).max(post.map(filter_depth).max().unwrap_or(0))
        }
        SampleExpr::Literal(_) | SampleExpr::VectorLiteral(_) => 0,
    }
}

fn pipeline_depth(pipeline: &[Stage]) -> usize {
    let filters = pipeline.iter().filter_map(|stage| match stage {
        Stage::LabelFilter(filter) => Some(filter_depth(filter)),
        _ => None,
    });
    filters.max().unwrap_or(0)
}

fn filter_depth(filter: &LabelFilter) -> usize {
    match filter {
        LabelFilter::And(a, b) | LabelFilter::Or(a, b) => 1 + filter_depth(a).max(filter_depth(b)),
        _ => 1,
    }
}
