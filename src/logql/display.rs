//! Prints the syntax tree back as LogQL, e.g. for `/format_query`.
//!
//! The output parses back to the same tree; parentheses only appear where precedence needs them.

use std::fmt::{self, Display, Formatter, Write as _};
use std::time::Duration;

use super::ast::{
    BinaryExpr, BinaryOp, CmpOp, Expr, GroupModifier, Grouping, LabelFilter, LabelFormatOp,
    LabelSelector, LineFilterOp, LogExpr, MatchOp, Matcher, Parser, RangeAgg, RangeOp, SampleExpr,
    Stage, Unwrap, UnwrapConversion, VectorAgg, VectorMatching, VectorOp,
};
use super::parse::precedence;

impl Display for Expr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Expr::Log(log) => log.fmt(f),
            Expr::Sample(sample) => sample.fmt(f),
        }
    }
}

impl Display for LogExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{{{}}}", List(&self.selector))?;
        for stage in &self.pipeline {
            write!(f, " {stage}")?;
        }
        Ok(())
    }
}

impl Display for Matcher {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let op = match self.op {
            MatchOp::Eq => "=",
            MatchOp::Neq => "!=",
            MatchOp::Re => "=~",
            MatchOp::Nre => "!~",
        };
        write!(f, "{}{op}{}", self.name, Quoted(&self.value))
    }
}

impl Display for Stage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Stage::LineFilter { op, values } => {
                f.write_str(match op {
                    LineFilterOp::Contains => "|=",
                    LineFilterOp::NotContains => "!=",
                    LineFilterOp::Match => "|~",
                    LineFilterOp::NotMatch => "!~",
                    LineFilterOp::Pattern => "|>",
                    LineFilterOp::NotPattern => "!>",
                })?;
                for (i, value) in values.iter().enumerate() {
                    write!(f, "{}{}", if i == 0 { " " } else { " or " }, Quoted(value))?;
                }
                Ok(())
            }
            Stage::Parser(parser) => write!(f, "| {parser}"),
            Stage::LabelFilter(filter) => write!(f, "| {filter}"),
            Stage::LineFormat(template) => write!(f, "| line_format {}", Quoted(template)),
            Stage::LabelFormat(ops) => write!(f, "| label_format {}", List(ops)),
            Stage::Drop(labels) => write!(f, "| drop {}", List(labels)),
            Stage::Keep(labels) => write!(f, "| keep {}", List(labels)),
            Stage::Decolorize => f.write_str("| decolorize"),
        }
    }
}

impl Display for Parser {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let params = match self {
            Parser::Json(params) => {
                f.write_str("json")?;
                params
            }
            Parser::Logfmt {
                strict,
                keep_empty,
                params,
            } => {
                f.write_str("logfmt")?;
                if *strict {
                    f.write_str(" --strict")?;
                }
                if *keep_empty {
                    f.write_str(" --keep-empty")?;
                }
                params
            }
            Parser::Regexp(re) => return write!(f, "regexp {}", Quoted(re)),
            Parser::Pattern(pattern) => return write!(f, "pattern {}", Quoted(pattern)),
            Parser::Unpack => return f.write_str("unpack"),
        };
        for (i, (label, key)) in params.iter().enumerate() {
            f.write_str(if i == 0 { " " } else { ", " })?;
            if label == key {
                f.write_str(label)?;
            } else {
                write!(f, "{label}={}", Quoted(key))?;
            }
        }
        Ok(())
    }
}

impl Display for LabelFormatOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            LabelFormatOp::Rename { dst, src } => write!(f, "{dst}={src}"),
            LabelFormatOp::Template { dst, template } => write!(f, "{dst}={}", Quoted(template)),
        }
    }
}

impl Display for LabelSelector {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            LabelSelector::Name(name) => f.write_str(name),
            LabelSelector::Matcher(matcher) => matcher.fmt(f),
        }
    }
}

impl Display for LabelFilter {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let cmp = |op: &CmpOp| match op {
            CmpOp::Eq => "==",
            CmpOp::Neq => "!=",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
        };
        // Both are left-associative and `and` binds tighter than `or`
        match self {
            LabelFilter::And(lhs, rhs) => write!(
                f,
                "{} and {}",
                Paren(lhs, matches!(**lhs, LabelFilter::Or(..))),
                Paren(
                    rhs,
                    matches!(**rhs, LabelFilter::Or(..) | LabelFilter::And(..))
                )
            ),
            LabelFilter::Or(lhs, rhs) => {
                write!(
                    f,
                    "{lhs} or {}",
                    Paren(rhs, matches!(**rhs, LabelFilter::Or(..)))
                )
            }
            LabelFilter::Matcher(matcher) => matcher.fmt(f),
            LabelFilter::Number { name, op, value } => write!(f, "{name} {} {value}", cmp(op)),
            LabelFilter::Duration { name, op, value } => {
                write!(f, "{name} {} {}", cmp(op), Dur(*value))
            }
            LabelFilter::Bytes { name, op, value } => {
                write!(f, "{name} {} {}", cmp(op), ByteSize(*value))
            }
        }
    }
}

impl Display for SampleExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            SampleExpr::Range(range) => range.fmt(f),
            SampleExpr::Vector(vector) => vector.fmt(f),
            SampleExpr::Binary(binary) => binary.fmt(f),
            SampleExpr::Literal(n) => write!(f, "{n}"),
            SampleExpr::VectorLiteral(n) => write!(f, "vector({n})"),
            SampleExpr::LabelReplace(l) => write!(
                f,
                "label_replace({}, {}, {}, {}, {})",
                l.inner,
                Quoted(&l.dst),
                Quoted(&l.replacement),
                Quoted(&l.src),
                Quoted(&l.regex)
            ),
        }
    }
}

impl Display for RangeAgg {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let name = match self.op {
            RangeOp::CountOverTime => "count_over_time",
            RangeOp::Rate => "rate",
            RangeOp::BytesOverTime => "bytes_over_time",
            RangeOp::BytesRate => "bytes_rate",
            RangeOp::AbsentOverTime => "absent_over_time",
            RangeOp::SumOverTime => "sum_over_time",
            RangeOp::AvgOverTime => "avg_over_time",
            RangeOp::MaxOverTime => "max_over_time",
            RangeOp::MinOverTime => "min_over_time",
            RangeOp::FirstOverTime => "first_over_time",
            RangeOp::LastOverTime => "last_over_time",
            RangeOp::StddevOverTime => "stddev_over_time",
            RangeOp::StdvarOverTime => "stdvar_over_time",
            RangeOp::QuantileOverTime(_) => "quantile_over_time",
            RangeOp::RateCounter => "rate_counter",
        };
        write!(f, "{name}(")?;
        if let RangeOp::QuantileOverTime(q) = self.op {
            write!(f, "{q}, ")?;
        }
        self.log.fmt(f)?;
        if let Some(unwrap) = &self.unwrap {
            write!(f, " {unwrap}")?;
        }
        // `{a="b"}[5m]` but `{a="b"} | json [5m]`
        if !self.log.pipeline.is_empty() || self.unwrap.is_some() {
            f.write_char(' ')?;
        }
        write!(f, "[{}]", Dur(self.range))?;
        if let Some(offset) = self.offset {
            write!(f, " offset {}", Dur(offset))?;
        }
        f.write_char(')')?;
        if let Some(grouping) = &self.grouping {
            write!(f, " {grouping}")?;
        }
        Ok(())
    }
}

impl Display for Unwrap {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self.conversion {
            UnwrapConversion::None => write!(f, "| unwrap {}", self.label)?,
            UnwrapConversion::Duration => write!(f, "| unwrap duration({})", self.label)?,
            UnwrapConversion::Bytes => write!(f, "| unwrap bytes({})", self.label)?,
        }
        for filter in &self.post_filters {
            write!(f, " | {filter}")?;
        }
        Ok(())
    }
}

impl Display for VectorAgg {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self.op {
            VectorOp::Sum => "sum",
            VectorOp::Avg => "avg",
            VectorOp::Min => "min",
            VectorOp::Max => "max",
            VectorOp::Count => "count",
            VectorOp::Stddev => "stddev",
            VectorOp::Stdvar => "stdvar",
            VectorOp::Topk(_) => "topk",
            VectorOp::Bottomk(_) => "bottomk",
            VectorOp::Sort => "sort",
            VectorOp::SortDesc => "sort_desc",
        })?;
        if let Some(grouping) = &self.grouping {
            write!(f, " {grouping} ")?;
        }
        f.write_char('(')?;
        if let VectorOp::Topk(k) | VectorOp::Bottomk(k) = self.op {
            write!(f, "{k}, ")?;
        }
        write!(f, "{})", self.inner)
    }
}

impl Display for Grouping {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let kw = if self.without { "without" } else { "by" };
        write!(f, "{kw} ({})", List(&self.labels))
    }
}

impl Display for BinaryExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let prec = precedence(self.op);
        let right_assoc = self.op == BinaryOp::Pow;
        let operand_prec = |e: &SampleExpr| match e {
            SampleExpr::Binary(b) => Some(precedence(b.op)),
            _ => None,
        };
        let lhs_paren =
            operand_prec(&self.lhs).is_some_and(|p| p < prec || (p == prec && right_assoc));
        let rhs_paren =
            operand_prec(&self.rhs).is_some_and(|p| p < prec || (p == prec && !right_assoc));
        let op = match self.op {
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::Mod => "%",
            BinaryOp::Pow => "^",
            BinaryOp::Eq => "==",
            BinaryOp::Neq => "!=",
            BinaryOp::Gt => ">",
            BinaryOp::Ge => ">=",
            BinaryOp::Lt => "<",
            BinaryOp::Le => "<=",
            BinaryOp::And => "and",
            BinaryOp::Or => "or",
            BinaryOp::Unless => "unless",
        };
        write!(f, "{} {op}", Paren(&self.lhs, lhs_paren))?;
        if self.return_bool {
            f.write_str(" bool")?;
        }
        if let Some(matching) = &self.matching {
            write!(f, " {matching}")?;
        }
        write!(f, " {}", Paren(&self.rhs, rhs_paren))
    }
}

impl Display for VectorMatching {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let kw = if self.on { "on" } else { "ignoring" };
        write!(f, "{kw} ({})", List(&self.labels))?;
        let (kw, labels) = match &self.group {
            None => return Ok(()),
            Some(GroupModifier::Left(labels)) => ("group_left", labels),
            Some(GroupModifier::Right(labels)) => ("group_right", labels),
        };
        write!(f, " {kw}")?;
        if !labels.is_empty() {
            write!(f, " ({})", List(labels))?;
        }
        Ok(())
    }
}

/// Comma-separated items
struct List<'a, T>(&'a [T]);

impl<T: Display> Display for List<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (i, item) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            item.fmt(f)?;
        }
        Ok(())
    }
}

/// Wraps in parentheses when the flag is set.
struct Paren<T>(T, bool);

impl<T: Display> Display for Paren<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if self.1 {
            write!(f, "({})", self.0)
        } else {
            self.0.fmt(f)
        }
    }
}

/// A string literal; raw (backticks) when that saves escaping quotes or backslashes, as in regexes.
struct Quoted<'a>(&'a str);

impl Display for Quoted<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let s = self.0;
        // Go drops `\r` from raw strings
        if s.contains(['\\', '"']) && !s.contains(['`', '\r']) {
            return write!(f, "`{s}`");
        }
        f.write_char('"')?;
        for c in s.chars() {
            match c {
                '"' => f.write_str("\\\"")?,
                '\\' => f.write_str("\\\\")?,
                '\n' => f.write_str("\\n")?,
                '\r' => f.write_str("\\r")?,
                '\t' => f.write_str("\\t")?,
                c if c.is_control() => write!(f, "\\u{:04x}", u32::from(c))?,
                c => f.write_char(c)?,
            }
        }
        f.write_char('"')
    }
}

/// Prometheus units (`1h30m`) for whole milliseconds, as ranges need; else Go units (`1s500us`).
struct Dur(Duration);

impl Display for Dur {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        const MS: u128 = 1_000_000;
        const S: u128 = 1000 * MS;
        const DAY: u128 = 86_400 * S;
        let nanos = self.0.as_nanos();
        if nanos == 0 {
            return f.write_str("0s");
        }
        let units: &[(&str, u128)] = if nanos.is_multiple_of(MS) {
            &[
                ("y", 365 * DAY),
                ("w", 7 * DAY),
                ("d", DAY),
                ("h", 3600 * S),
                ("m", 60 * S),
                ("s", S),
                ("ms", MS),
            ]
        } else {
            &[
                ("h", 3600 * S),
                ("m", 60 * S),
                ("s", S),
                ("ms", MS),
                ("us", 1000),
                ("ns", 1),
            ]
        };
        let mut rest = nanos;
        for &(unit, size) in units {
            if rest >= size {
                write!(f, "{}{unit}", rest / size)?;
                rest %= size;
            }
        }
        Ok(())
    }
}

/// In the largest unit that divides evenly, e.g. `1KiB`, `1500KB`.
struct ByteSize(u64);

impl Display for ByteSize {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        const UNITS: [(&str, u64); 10] = [
            ("PiB", 1 << 50),
            ("PB", 1_000_000_000_000_000),
            ("TiB", 1 << 40),
            ("TB", 1_000_000_000_000),
            ("GiB", 1 << 30),
            ("GB", 1_000_000_000),
            ("MiB", 1 << 20),
            ("MB", 1_000_000),
            ("KiB", 1 << 10),
            ("KB", 1000),
        ];
        let n = self.0;
        match UNITS
            .iter()
            .find(|&&(_, size)| n != 0 && n.is_multiple_of(size))
        {
            Some((unit, size)) => write!(f, "{}{unit}", n / size),
            None => write!(f, "{n}B"),
        }
    }
}
