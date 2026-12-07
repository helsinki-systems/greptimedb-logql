//! LogQL syntax tree. `parse` builds it, `engine` evaluates it.
//!
//! Covers the subset Grafana's Explore and Logs Drilldown generate. Grafana substitutes its
//! own variables (`$__auto`, `$__interval`, …) before a query reaches us.

use std::time::Duration;

/// A full LogQL query: either selects log lines or computes samples from them.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Log(LogExpr),
    Sample(SampleExpr),
}

/// `{a="b"} |= "x" | json | level="error"`
#[derive(Debug, Clone, PartialEq)]
pub struct LogExpr {
    pub selector: Vec<Matcher>,
    pub pipeline: Vec<Stage>,
}

/// `name op "value"`, in stream selectors and label filters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matcher {
    pub name: String,
    pub op: MatchOp,
    pub value: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchOp {
    /// `=`
    Eq,
    /// `!=`
    Neq,
    /// `=~`, anchored on both ends like in Loki
    Re,
    /// `!~`
    Nre,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Stage {
    /// `|= "a" or "b"`: the line passes if any of `values` matches. With `!=` and `!~` it
    /// passes if none matches.
    LineFilter {
        op: LineFilterOp,
        values: Vec<String>,
    },
    /// `| json`, `| json a="b.c"`, `| logfmt`, `| regexp "…"`, `| pattern "…"`, `| unpack`
    Parser(Parser),
    /// `| level="error"`, `| status >= 500 and duration > 1s`
    LabelFilter(LabelFilter),
    /// `| line_format "{{.msg}}"`
    LineFormat(String),
    /// `| label_format a=b, c="{{.d}}"`
    LabelFormat(Vec<LabelFormatOp>),
    /// `| drop a, b="x"`: drops a label, or only where it matches.
    Drop(Vec<LabelSelector>),
    /// `| keep a, b="x"`
    Keep(Vec<LabelSelector>),
    /// `| decolorize`
    Decolorize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineFilterOp {
    /// `|=`
    Contains,
    /// `!=`
    NotContains,
    /// `|~`, unanchored
    Match,
    /// `!~`
    NotMatch,
    /// `|>`, Loki's pattern match (`<_>` wildcards)
    Pattern,
    /// `!>`
    NotPattern,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parser {
    /// Without params extracts every field, flattening nested keys with `_`.
    /// With params extracts only `label="json.path"` pairs.
    Json(Vec<(String, String)>),
    Logfmt {
        strict: bool,
        keep_empty: bool,
        /// `label="key"` pairs; empty means all keys
        params: Vec<(String, String)>,
    },
    /// Named captures become labels.
    Regexp(String),
    /// `<name>` captures become labels, `<_>` is a wildcard.
    Pattern(String),
    Unpack,
}

#[derive(Debug, Clone, PartialEq)]
pub enum LabelFilter {
    And(Box<LabelFilter>, Box<LabelFilter>),
    Or(Box<LabelFilter>, Box<LabelFilter>),
    /// String comparison, `=`, `!=`, `=~`, `!~`
    Matcher(Matcher),
    /// `status >= 500`; non-numeric values fail the filter (Loki sets `__error__`).
    Number {
        name: String,
        op: CmpOp,
        value: f64,
    },
    /// `duration > 1s`; compared in seconds.
    Duration {
        name: String,
        op: CmpOp,
        value: Duration,
    },
    /// `size > 1KB`; compared in bytes.
    Bytes {
        name: String,
        op: CmpOp,
        value: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Neq,
    Gt,
    Ge,
    Lt,
    Le,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelFormatOp {
    /// `dst=src`
    Rename { dst: String, src: String },
    /// `dst="{{.template}}"`
    Template { dst: String, template: String },
}

/// Argument of `drop`/`keep`: a bare name, or a matcher restricting which values apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelSelector {
    Name(String),
    Matcher(Matcher),
}

/// Expressions that produce samples.
#[derive(Debug, Clone, PartialEq)]
pub enum SampleExpr {
    Range(RangeAgg),
    Vector(VectorAgg),
    Binary(Box<BinaryExpr>),
    /// A bare number, e.g. the `2` in `rate(…) * 2`
    Literal(f64),
    /// `vector(1)`
    VectorLiteral(f64),
    /// `label_replace(expr, "dst", "replacement", "src", "regex")`
    LabelReplace(Box<LabelReplace>),
}

/// `count_over_time({…} | json [5m] offset 1h)`, `sum_over_time({…} | unwrap x [1m]) by (a)`
#[derive(Debug, Clone, PartialEq)]
pub struct RangeAgg {
    pub op: RangeOp,
    pub log: LogExpr,
    pub unwrap: Option<Unwrap>,
    pub range: Duration,
    pub offset: Option<Duration>,
    /// Only for unwrapped ops, e.g. `avg_over_time(… | unwrap x [1m]) by (a)`
    pub grouping: Option<Grouping>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RangeOp {
    CountOverTime,
    Rate,
    BytesOverTime,
    BytesRate,
    AbsentOverTime,
    // These need `| unwrap`:
    SumOverTime,
    AvgOverTime,
    MaxOverTime,
    MinOverTime,
    FirstOverTime,
    LastOverTime,
    StddevOverTime,
    StdvarOverTime,
    QuantileOverTime(f64),
    RateCounter,
}

/// `| unwrap latency`, `| unwrap duration(d)`, `| unwrap bytes(b)`, with optional
/// `| __error__=""`-style filters after it.
#[derive(Debug, Clone, PartialEq)]
pub struct Unwrap {
    pub label: String,
    pub conversion: UnwrapConversion,
    pub post_filters: Vec<LabelFilter>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnwrapConversion {
    /// Plain float
    None,
    /// `duration(x)` / `duration_seconds(x)`: parsed as a Go duration, in seconds
    Duration,
    /// `bytes(x)`: parsed as a humanized byte size
    Bytes,
}

/// `sum by (a) (…)`, `topk(5, …)`
#[derive(Debug, Clone, PartialEq)]
pub struct VectorAgg {
    pub op: VectorOp,
    pub grouping: Option<Grouping>,
    pub inner: Box<SampleExpr>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum VectorOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Stddev,
    Stdvar,
    Topk(usize),
    Bottomk(usize),
    Sort,
    SortDesc,
}

/// `by (a, b)` or `without (a)`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grouping {
    pub without: bool,
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BinaryExpr {
    pub op: BinaryOp,
    /// `bool` modifier, so comparisons return 0 or 1 instead of filtering
    pub return_bool: bool,
    pub matching: Option<VectorMatching>,
    pub lhs: SampleExpr,
    pub rhs: SampleExpr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Eq,
    Neq,
    Gt,
    Ge,
    Lt,
    Le,
    And,
    Or,
    Unless,
}

/// `on (a)` / `ignoring (a)`, optionally `group_left (b)` / `group_right (b)`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorMatching {
    pub on: bool,
    pub labels: Vec<String>,
    pub group: Option<GroupModifier>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroupModifier {
    Left(Vec<String>),
    Right(Vec<String>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct LabelReplace {
    pub inner: SampleExpr,
    pub dst: String,
    pub replacement: String,
    pub src: String,
    pub regex: String,
}
