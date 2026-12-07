//! Evaluates metric expressions at fixed evaluation timestamps, with Loki's semantics.
//!
//! Every series is a [`Track`]: labels plus one optional value per step. Range aggregations
//! are fetched first (`range.rs`); everything above them is computed here.

use std::collections::{BTreeMap, HashMap, HashSet};

use regex::Regex;

use super::{
    QueryError, QueryParams, QueryResult, Sample, Series, TimeRange, line::Labels,
    matcher::anchored,
};
use crate::logql::ast::{
    BinaryExpr, BinaryOp, GroupModifier, Grouping, LabelReplace, RangeAgg, RangeOp, SampleExpr,
    VectorMatching, VectorOp,
};

/// Evaluation timestamps: `start, start + step, …` (`len` of them). Instant queries have one
/// step and `step_ns == 0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Steps {
    pub start_ns: i64,
    pub step_ns: i64,
    pub len: usize,
}

impl Steps {
    /// Range queries include `end`, like Loki.
    pub(super) fn new(params: &QueryParams, max_points: usize) -> Result<Self, QueryError> {
        let range = TimeRange {
            start_ns: params.start_ns,
            end_ns: params.end_ns,
        }
        .check()?;
        if params.instant {
            return Ok(Self {
                start_ns: range.end_ns,
                step_ns: 0,
                len: 1,
            });
        }
        let step_ns = i64::try_from(params.step.as_nanos())
            .ok()
            .filter(|s| *s > 0)
            .ok_or_else(|| QueryError::BadRequest("step must be positive".into()))?;
        Ok(Self {
            start_ns: range.start_ns,
            step_ns,
            len: points(range, step_ns, max_points)?,
        })
    }

    pub(super) fn ts(&self, i: usize) -> i64 {
        self.start_ns + self.step_ns * i64::try_from(i).unwrap_or_default()
    }

    pub(super) fn last(&self) -> i64 {
        self.ts(self.len - 1)
    }
}

/// Steps of `step_ns` in `range`, both ends included; more than `max_points` is an error.
pub(super) fn points(
    range: TimeRange,
    step_ns: i64,
    max_points: usize,
) -> Result<usize, QueryError> {
    let len = usize::try_from((range.end_ns - range.start_ns) / step_ns + 1).unwrap_or(usize::MAX);
    if len > max_points {
        return Err(QueryError::Limit(format!(
            "query would return {len} points per series, more than the limit of {max_points}; increase the step"
        )));
    }
    Ok(len)
}

/// A series with one optional value per step.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Track {
    pub labels: Labels,
    pub values: Vec<Option<f64>>,
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Value {
    Scalar(f64),
    Vector(Vec<Track>),
}

/// The range aggregations of `expr` in evaluation order, with their effective grouping. That is
/// their own grouping, else the one a parent `sum` injects (Loki's `canInjectVectorGrouping`).
/// The injected grouping also drops labels like `__error__` that the parent wouldn't keep.
pub(super) fn range_aggs(expr: &SampleExpr) -> Vec<(&RangeAgg, Option<Grouping>)> {
    fn walk<'a>(
        expr: &'a SampleExpr,
        inject: Option<Grouping>,
        out: &mut Vec<(&'a RangeAgg, Option<Grouping>)>,
    ) {
        match expr {
            SampleExpr::Range(r) => out.push((r, r.grouping.clone().or(inject))),
            SampleExpr::Vector(v) => {
                let injectable = matches!(
                    &*v.inner,
                    SampleExpr::Range(r) if matches!(
                        r.op,
                        RangeOp::CountOverTime | RangeOp::Rate | RangeOp::BytesOverTime | RangeOp::BytesRate | RangeOp::SumOverTime
                    )
                );
                let inject = (v.op == VectorOp::Sum && injectable).then(|| {
                    v.grouping.clone().unwrap_or(Grouping {
                        without: false,
                        labels: Vec::new(),
                    })
                });
                walk(&v.inner, inject, out);
            }
            SampleExpr::Binary(b) => {
                walk(&b.lhs, None, out);
                walk(&b.rhs, None, out);
            }
            SampleExpr::LabelReplace(l) => walk(&l.inner, None, out),
            SampleExpr::Literal(_) | SampleExpr::VectorLiteral(_) => {}
        }
    }
    let mut out = Vec::new();
    walk(expr, None, &mut out);
    out
}

/// The `label_replace` regexes of `expr`, compiled, in evaluation order.
pub(super) fn label_regexes(expr: &SampleExpr) -> Result<Vec<Regex>, QueryError> {
    fn walk(expr: &SampleExpr, out: &mut Vec<Regex>) -> Result<(), QueryError> {
        match expr {
            SampleExpr::LabelReplace(l) => {
                out.push(anchored(&l.regex).map_err(|e| {
                    QueryError::BadRequest(format!("invalid regex in label_replace: {e}"))
                })?);
                walk(&l.inner, out)
            }
            SampleExpr::Vector(v) => walk(&v.inner, out),
            SampleExpr::Binary(b) => {
                walk(&b.lhs, out)?;
                walk(&b.rhs, out)
            }
            SampleExpr::Range(_) | SampleExpr::Literal(_) | SampleExpr::VectorLiteral(_) => Ok(()),
        }
    }
    let mut out = Vec::new();
    walk(expr, &mut out)?;
    Ok(out)
}

/// Evaluates `expr`; `ranges` yields the tracks of [`range_aggs`] and `regexes` the
/// [`label_regexes`], in the same order.
pub(super) fn eval(
    expr: &SampleExpr,
    steps: &Steps,
    ranges: &mut impl Iterator<Item = Vec<Track>>,
    regexes: &mut impl Iterator<Item = Regex>,
) -> Result<Value, QueryError> {
    Ok(match expr {
        SampleExpr::Range(_) => Value::Vector(ranges.next().unwrap_or_default()),
        SampleExpr::Literal(v) => Value::Scalar(*v),
        SampleExpr::VectorLiteral(v) => Value::Vector(vec![Track {
            labels: Labels::new(),
            values: vec![Some(*v); steps.len],
        }]),
        SampleExpr::Vector(v) => {
            let inner = vector(eval(&v.inner, steps, ranges, regexes)?, "aggregation")?;
            Value::Vector(aggregate(v.op, v.grouping.as_ref(), inner, steps.len))
        }
        SampleExpr::LabelReplace(l) => {
            let re = regexes.next();
            let inner = vector(eval(&l.inner, steps, ranges, regexes)?, "label_replace")?;
            match re {
                Some(re) => Value::Vector(label_replace(inner, l, &re)?),
                None => Value::Vector(inner),
            }
        }
        SampleExpr::Binary(b) => {
            let lhs = eval(&b.lhs, steps, ranges, regexes)?;
            let rhs = eval(&b.rhs, steps, ranges, regexes)?;
            binary(b, lhs, rhs, steps.len)?
        }
    })
}

fn vector(value: Value, what: &str) -> Result<Vec<Track>, QueryError> {
    match value {
        Value::Vector(tracks) => Ok(tracks),
        Value::Scalar(_) => Err(QueryError::BadRequest(format!(
            "{what} expects a vector, got a scalar"
        ))),
    }
}

/// Whether the result keeps the order `sort`/`sort_desc` gave it (Loki's `Sortable`).
pub(super) fn sorts(expr: &SampleExpr) -> bool {
    match expr {
        SampleExpr::Vector(v) => {
            matches!(v.op, VectorOp::Sort | VectorOp::SortDesc) || sorts(&v.inner)
        }
        SampleExpr::Binary(b) => sorts(&b.lhs) || sorts(&b.rhs),
        SampleExpr::LabelReplace(l) => sorts(&l.inner),
        SampleExpr::Range(_) | SampleExpr::Literal(_) | SampleExpr::VectorLiteral(_) => false,
    }
}

/// The API result: `Scalar`/`Vector` for instant queries, `Matrix` for range queries. Series are
/// sorted by labels unless `keep_order` (instant `sort`/`sort_desc`).
pub(super) fn into_result(
    value: Value,
    steps: &Steps,
    instant: bool,
    keep_order: bool,
    max_series: usize,
) -> Result<QueryResult, QueryError> {
    let mut tracks = match value {
        Value::Scalar(value) if instant => {
            return Ok(QueryResult::Scalar {
                ts_ns: steps.start_ns,
                value,
            });
        }
        Value::Scalar(v) => vec![Track {
            labels: Labels::new(),
            values: vec![Some(v); steps.len],
        }],
        Value::Vector(tracks) => tracks,
    };
    tracks.retain(|t| t.values.iter().any(Option::is_some));
    check_series(tracks.len(), max_series)?;
    if !(instant && keep_order) {
        tracks.sort_by(|a, b| a.labels.cmp(&b.labels));
    }
    Ok(if instant {
        QueryResult::Vector(
            tracks
                .into_iter()
                .filter_map(|t| {
                    Some(Sample {
                        ts_ns: steps.start_ns,
                        value: t.values.first().copied()??,
                        labels: t.labels,
                    })
                })
                .collect(),
        )
    } else {
        QueryResult::Matrix(
            tracks
                .into_iter()
                .map(|t| Series {
                    points: t
                        .values
                        .iter()
                        .enumerate()
                        .filter_map(|(i, v)| Some((steps.ts(i), (*v)?)))
                        .collect(),
                    labels: t.labels,
                })
                .collect(),
        )
    })
}

pub(super) fn check_series(n: usize, max_series: usize) -> Result<(), QueryError> {
    if n > max_series {
        return Err(QueryError::Limit(format!(
            "query returns more than {max_series} series; narrow the selector or aggregate with sum by (…)"
        )));
    }
    Ok(())
}

/// `by` keeps the listed labels, `without` drops them.
pub(super) fn group_labels(labels: &Labels, grouping: &Grouping) -> Labels {
    select_labels(labels, &grouping.labels, !grouping.without)
}

/// The labels named in `names` if `listed`, else the others.
fn select_labels(labels: &Labels, names: &[String], listed: bool) -> Labels {
    labels
        .iter()
        .filter(|(name, _)| names.contains(name) == listed)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Track indices by group key, in key order.
fn groups(tracks: &[Track], key: impl Fn(&Labels) -> Labels) -> BTreeMap<Labels, Vec<usize>> {
    let mut groups: BTreeMap<Labels, Vec<usize>> = BTreeMap::new();
    for (i, t) in tracks.iter().enumerate() {
        groups.entry(key(&t.labels)).or_default().push(i);
    }
    groups
}

// ---------------------------------------------------------------------------------------------
// Vector aggregation

fn aggregate(
    op: VectorOp,
    grouping: Option<&Grouping>,
    tracks: Vec<Track>,
    len: usize,
) -> Vec<Track> {
    let key = |labels: &Labels| {
        grouping
            .map(|g| group_labels(labels, g))
            .unwrap_or_default()
    };
    match op {
        VectorOp::Sort | VectorOp::SortDesc => return sort(tracks, op == VectorOp::SortDesc),
        VectorOp::Topk(k) | VectorOp::Bottomk(k) => {
            return top_k(tracks, k, matches!(op, VectorOp::Topk(_)), &key, len);
        }
        _ => {}
    }
    groups(&tracks, key)
        .into_iter()
        .map(|(labels, members)| {
            let values = (0..len)
                .map(|s| {
                    let values: Vec<f64> = members
                        .iter()
                        .filter_map(|&i| tracks[i].values[s])
                        .collect();
                    (!values.is_empty()).then(|| reduce(op, &values))
                })
                .collect();
            Track { labels, values }
        })
        .collect()
}

/// `sum avg min max count stddev stdvar` of non-empty `values`.
fn reduce(op: VectorOp, values: &[f64]) -> f64 {
    let n = count_f64(values.len());
    let all = || values.iter().copied();
    match op {
        VectorOp::Avg => all().sum::<f64>() / n,
        VectorOp::Min => min(all()),
        VectorOp::Max => max(all()),
        VectorOp::Count => n,
        VectorOp::Stdvar => variance(all()),
        VectorOp::Stddev => variance(all()).sqrt(),
        _ => all().sum(),
    }
}

/// The smallest value; NaN only wins when it's all there is, like Loki.
pub(super) fn min(values: impl Iterator<Item = f64>) -> f64 {
    values.fold(f64::NAN, |a, v| if a.is_nan() || v < a { v } else { a })
}

/// The largest value; NaN only wins when it's all there is, like Loki.
pub(super) fn max(values: impl Iterator<Item = f64>) -> f64 {
    values.fold(f64::NAN, |a, v| if a.is_nan() || v > a { v } else { a })
}

/// Population variance of non-empty `values`.
pub(super) fn variance(values: impl Iterator<Item = f64> + Clone) -> f64 {
    let n = count_f64(values.clone().count());
    let mean = values.clone().sum::<f64>() / n;
    values.map(|v| (v - mean).powi(2)).sum::<f64>() / n
}

#[expect(clippy::cast_precision_loss, reason = "counts stay far below 2^52")]
pub(super) fn count_f64(n: usize) -> f64 {
    n as f64
}

/// Orders by value at the first step (instant queries), NaN last.
fn sort(mut tracks: Vec<Track>, desc: bool) -> Vec<Track> {
    let first = |t: &Track| t.values.first().copied().flatten().unwrap_or(f64::NAN);
    tracks.sort_by(|a, b| by_value(first(a), first(b), desc));
    tracks
}

fn by_value(a: f64, b: f64, desc: bool) -> std::cmp::Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Greater,
        (false, true) => std::cmp::Ordering::Less,
        _ if desc => b.total_cmp(&a),
        _ => a.total_cmp(&b),
    }
}

/// Keeps, per group and step, the `k` largest (or smallest) values; tracks keep their labels.
fn top_k(
    tracks: Vec<Track>,
    k: usize,
    largest: bool,
    key: &dyn Fn(&Labels) -> Labels,
    len: usize,
) -> Vec<Track> {
    let groups = groups(&tracks, key);
    let mut tracks = tracks;
    for members in groups.values() {
        for s in 0..len {
            let mut present: Vec<(f64, usize)> = members
                .iter()
                .filter_map(|&i| Some((tracks[i].values[s]?, i)))
                .collect();
            present.sort_by(|a, b| by_value(a.0, b.0, largest));
            for (_, i) in present.into_iter().skip(k) {
                tracks[i].values[s] = None;
            }
        }
    }
    tracks.retain(|t| t.values.iter().any(Option::is_some));
    tracks
}

// ---------------------------------------------------------------------------------------------
// Binary operations

fn binary(b: &BinaryExpr, lhs: Value, rhs: Value, len: usize) -> Result<Value, QueryError> {
    let set_op = matches!(b.op, BinaryOp::And | BinaryOp::Or | BinaryOp::Unless);
    Ok(match (lhs, rhs) {
        (Value::Vector(l), Value::Vector(r)) if set_op => {
            Value::Vector(set_operation(b, &l, &r, len)?)
        }
        (Value::Vector(l), Value::Vector(r)) => Value::Vector(vector_operation(b, &l, &r, len)?),
        _ if set_op => {
            return Err(QueryError::BadRequest(
                "and, or and unless need vectors on both sides".into(),
            ));
        }
        (Value::Scalar(l), Value::Scalar(r)) => Value::Scalar(apply(b.op, l, r)),
        (Value::Vector(tracks), Value::Scalar(s)) => {
            Value::Vector(with_scalar(b, tracks, |v| (v, s)))
        }
        (Value::Scalar(s), Value::Vector(tracks)) => {
            Value::Vector(with_scalar(b, tracks, |v| (s, v)))
        }
    })
}

/// Arithmetic, or 1/0 for comparisons. Division by zero gives NaN, like Loki.
fn apply(op: BinaryOp, l: f64, r: f64) -> f64 {
    let truth = |b: bool| if b { 1.0 } else { 0.0 };
    match op {
        BinaryOp::Add => l + r,
        BinaryOp::Sub => l - r,
        BinaryOp::Mul => l * r,
        BinaryOp::Div | BinaryOp::Mod if r == 0.0 => f64::NAN,
        BinaryOp::Div => l / r,
        BinaryOp::Mod => l % r,
        BinaryOp::Pow => l.powf(r),
        BinaryOp::Eq => truth(exactly_equal(l, r)),
        BinaryOp::Neq => truth(!exactly_equal(l, r)),
        BinaryOp::Gt => truth(l > r),
        BinaryOp::Ge => truth(l >= r),
        BinaryOp::Lt => truth(l < r),
        BinaryOp::Le => truth(l <= r),
        BinaryOp::And | BinaryOp::Or | BinaryOp::Unless => f64::NAN,
    }
}

#[expect(clippy::float_cmp, reason = "LogQL's == compares exactly")]
fn exactly_equal(l: f64, r: f64) -> bool {
    l == r
}

/// One sample's result. Comparisons without `bool` filter and return `keep`, the vector side's
/// value.
fn merge(b: &BinaryExpr, l: f64, r: f64, keep: f64) -> Option<f64> {
    let comparison = matches!(
        b.op,
        BinaryOp::Eq | BinaryOp::Neq | BinaryOp::Gt | BinaryOp::Ge | BinaryOp::Lt | BinaryOp::Le
    );
    let v = apply(b.op, l, r);
    if !comparison || b.return_bool {
        Some(v)
    } else {
        (v > 0.0).then_some(keep)
    }
}

/// `vector op scalar` or `scalar op vector`. `operands` turns a vector value into `(l, r)`.
fn with_scalar(
    b: &BinaryExpr,
    tracks: Vec<Track>,
    operands: impl Fn(f64) -> (f64, f64),
) -> Vec<Track> {
    tracks
        .into_iter()
        .map(|t| Track {
            values: t
                .values
                .iter()
                .map(|v| {
                    let v = (*v)?;
                    let (l, r) = operands(v);
                    merge(b, l, r, v)
                })
                .collect(),
            labels: t.labels,
        })
        .filter(|t| t.values.iter().any(Option::is_some))
        .collect()
}

/// The labels two samples are matched on.
fn signature(labels: &Labels, matching: Option<&VectorMatching>) -> Labels {
    match matching {
        None => labels.clone(),
        Some(m) => select_labels(labels, &m.labels, m.on),
    }
}

/// Signatures of the tracks with a value at step `s`.
fn present<'a>(tracks: &[Track], sigs: &'a [Labels], s: usize) -> HashSet<&'a Labels> {
    tracks
        .iter()
        .zip(sigs)
        .filter(|(t, _)| t.values[s].is_some())
        .map(|(_, sig)| sig)
        .collect()
}

/// `and`, `or`, `unless`, per step.
fn set_operation(
    b: &BinaryExpr,
    lhs: &[Track],
    rhs: &[Track],
    len: usize,
) -> Result<Vec<Track>, QueryError> {
    let m = b.matching.as_ref();
    let lsigs: Vec<Labels> = lhs.iter().map(|t| signature(&t.labels, m)).collect();
    let rsigs: Vec<Labels> = rhs.iter().map(|t| signature(&t.labels, m)).collect();
    let mut out = Output::new(len);
    for s in 0..len {
        let (left, right) = (present(lhs, &lsigs, s), present(rhs, &rsigs, s));
        for (t, sig) in lhs.iter().zip(&lsigs) {
            let keep = match b.op {
                BinaryOp::And => right.contains(sig),
                BinaryOp::Unless => !right.contains(sig),
                _ => true,
            };
            if let Some(v) = t.values[s].filter(|_| keep) {
                out.set(&t.labels, s, v, "duplicate series in set operation")?;
            }
        }
        if b.op == BinaryOp::Or {
            for (t, sig) in rhs.iter().zip(&rsigs) {
                if let Some(v) = t.values[s].filter(|_| !left.contains(sig)) {
                    out.set(&t.labels, s, v, "duplicate series in set operation")?;
                }
            }
        }
    }
    Ok(out.tracks)
}

/// Arithmetic and comparisons between vectors, with `on`/`ignoring` and `group_left`/`group_right`.
fn vector_operation(
    bin: &BinaryExpr,
    lhs: &[Track],
    rhs: &[Track],
    len: usize,
) -> Result<Vec<Track>, QueryError> {
    let m = bin.matching.as_ref();
    let group_right = matches!(
        m.and_then(|m| m.group.as_ref()),
        Some(GroupModifier::Right(_))
    );
    let one_to_one = m.is_none_or(|m| m.group.is_none());
    // The "one" side must have unique signatures; the "many" side is matched against it.
    let (many, one) = if group_right { (rhs, lhs) } else { (lhs, rhs) };
    let many_sigs: Vec<Labels> = many.iter().map(|t| signature(&t.labels, m)).collect();
    let one_sigs: Vec<Labels> = one.iter().map(|t| signature(&t.labels, m)).collect();
    let duplicate = if one_to_one {
        "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)"
    } else {
        "multiple matches for labels: grouping labels must ensure unique matches"
    };
    let mut result_labels: HashMap<(usize, usize), Labels> = HashMap::new();
    let mut out = Output::new(len);
    for s in 0..len {
        let mut index: HashMap<&Labels, usize> = HashMap::new();
        for (j, sig) in one_sigs
            .iter()
            .enumerate()
            .filter(|(j, _)| one[*j].values[s].is_some())
        {
            if index.insert(sig, j).is_some() {
                let side = if group_right { "left" } else { "right" };
                return Err(QueryError::BadRequest(format!(
                    "found duplicate series on the {side} hand-side; many-to-many matching not allowed: \
                     matching labels must be unique on one side"
                )));
            }
        }
        for (i, t) in many.iter().enumerate() {
            let (Some(mv), Some(&j)) = (t.values[s], index.get(&many_sigs[i])) else {
                continue;
            };
            let ov = one[j].values[s].unwrap_or(f64::NAN);
            let (left, right) = if group_right { (ov, mv) } else { (mv, ov) };
            if let Some(v) = merge(bin, left, right, left) {
                let labels = result_labels
                    .entry((i, j))
                    .or_insert_with(|| result_metric(&t.labels, &one[j].labels, m));
                out.set(labels, s, v, duplicate)?;
            }
        }
    }
    Ok(out.tracks)
}

/// Labels of a vector operation's result, from the "many" side (Loki's `resultMetric`).
fn result_metric(many: &Labels, one: &Labels, matching: Option<&VectorMatching>) -> Labels {
    let Some(m) = matching else {
        return many.clone();
    };
    let (mut labels, include) = match &m.group {
        None => (signature(many, Some(m)), &[][..]),
        Some(GroupModifier::Left(include) | GroupModifier::Right(include)) => {
            (many.clone(), &include[..])
        }
    };
    for name in include {
        match one.get(name).filter(|v| !v.is_empty()) {
            Some(v) => labels.insert(name.clone(), v.clone()),
            None => labels.remove(name),
        };
    }
    labels
}

/// `re` is the anchored `lr.regex`.
fn label_replace(
    tracks: Vec<Track>,
    lr: &LabelReplace,
    re: &Regex,
) -> Result<Vec<Track>, QueryError> {
    let mut out = Output::new(tracks.first().map_or(0, |t| t.values.len()));
    for t in tracks {
        let mut labels = t.labels;
        let src = labels.get(&lr.src).map_or("", String::as_str);
        if let Some(caps) = re.captures(src) {
            let mut value = String::new();
            caps.expand(&lr.replacement, &mut value);
            if value.is_empty() {
                labels.remove(&lr.dst);
            } else {
                labels.insert(lr.dst.clone(), value);
            }
        }
        for (s, v) in t.values.into_iter().enumerate() {
            if let Some(v) = v {
                out.set(
                    &labels,
                    s,
                    v,
                    "vector cannot contain metrics with the same labelset",
                )?;
            }
        }
    }
    Ok(out.tracks)
}

/// Collects result values by labels; two values for the same labels and step are an error.
struct Output {
    tracks: Vec<Track>,
    index: HashMap<Labels, usize>,
    len: usize,
}

impl Output {
    fn new(len: usize) -> Self {
        Self {
            tracks: Vec::new(),
            index: HashMap::new(),
            len,
        }
    }

    fn set(
        &mut self,
        labels: &Labels,
        step: usize,
        value: f64,
        duplicate: &str,
    ) -> Result<(), QueryError> {
        let i = if let Some(&i) = self.index.get(labels) {
            i
        } else {
            self.tracks.push(Track {
                labels: labels.clone(),
                values: vec![None; self.len],
            });
            self.index.insert(labels.clone(), self.tracks.len() - 1);
            self.tracks.len() - 1
        };
        match &mut self.tracks[i].values[step] {
            Some(_) => Err(QueryError::BadRequest(duplicate.to_owned())),
            slot => {
                *slot = Some(value);
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
