//! Request parameters, parsed like Loki's `pkg/loghttp/params.go`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::{
    body::Bytes,
    extract::{FromRequest, Request},
    http::header::CONTENT_TYPE,
};

use super::ApiError;
use crate::{
    engine::{Direction, TimeRange},
    logql::{
        self,
        ast::{Expr, Matcher, SampleExpr},
    },
};

const NANOS_PER_SEC: i64 = 1_000_000_000;
const HOUR_NS: i64 = 3600 * NANOS_PER_SEC;
/// Latest accepted timestamp, early 2116. Half of i64 leaves room for ranges and offsets.
const MAX_TIME_NS: i64 = i64::MAX / 2;

/// Query string and, for form POSTs, body parameters (body first, like Go's `r.Form`).
#[derive(Debug, Default)]
pub(crate) struct Params(Vec<(String, String)>);

impl<S: Send + Sync> FromRequest<S> for Params {
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, ApiError> {
        let query = req
            .uri()
            .query()
            .map(|q| pairs(q.as_bytes()))
            .unwrap_or_default();
        let is_form = req
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| ct.starts_with("application/x-www-form-urlencoded"));
        if !is_form {
            return Ok(Self(query));
        }
        let body = Bytes::from_request(req, state)
            .await
            .map_err(|e| ApiError::BadRequest(e.body_text()))?;
        let mut all = pairs(&body);
        all.extend(query);
        Ok(Self(all))
    }
}

fn pairs(input: &[u8]) -> Vec<(String, String)> {
    url::form_urlencoded::parse(input).into_owned().collect()
}

impl Params {
    #[cfg(test)]
    pub(crate) fn from_query(query: &str) -> Self {
        Self(pairs(query.as_bytes()))
    }

    /// The first value; `None` if empty, as Loki treats empty values as absent.
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
            .filter(|v| !v.is_empty())
    }

    pub(crate) fn all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.0
            .iter()
            .filter(move |(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// The `query` parameter as a full LogQL query.
    pub(crate) fn query(&self) -> Result<Expr, ApiError> {
        let expr = logql::parse(self.get("query").unwrap_or_default())?;
        if let Expr::Sample(sample) = &expr {
            check_windows(sample)?;
        }
        Ok(expr)
    }

    /// The `query` parameter as a log query.
    pub(crate) fn log_query(&self) -> Result<logql::ast::LogExpr, ApiError> {
        Ok(logql::parse_log_expr(
            self.get("query").unwrap_or_default(),
        )?)
    }

    /// The stream selector of the `query` parameter (a pipeline is ignored); `None` without one.
    pub(crate) fn selector(&self) -> Result<Option<Vec<Matcher>>, ApiError> {
        self.get("query")
            .map(|q| Ok(logql::parse_log_expr(q)?.selector))
            .transpose()
    }

    /// `start`/`end`: end defaults to now, start to an hour before end.
    pub(crate) fn range(&self, now_ns: i64) -> Result<TimeRange, ApiError> {
        let end_ns = self.time("end", now_ns)?;
        let start_ns = self.time("start", end_ns.saturating_sub(HOUR_NS))?;
        if end_ns < start_ns {
            return Err(ApiError::BadRequest(
                "end timestamp must not be before or equal to start time".into(),
            ));
        }
        Ok(TimeRange { start_ns, end_ns })
    }

    /// A timestamp parameter in unix nanoseconds.
    pub(crate) fn time(&self, name: &str, default_ns: i64) -> Result<i64, ApiError> {
        let Some(v) = self.get(name) else {
            return Ok(default_ns);
        };
        let ns = parse_timestamp(v)
            .ok_or_else(|| invalid(name, &format!("cannot parse {v:?} to a valid timestamp")))?;
        if !(0..=MAX_TIME_NS).contains(&ns) {
            return Err(invalid(
                name,
                &format!("{v:?} is not between 1970 and 2116"),
            ));
        }
        Ok(ns)
    }

    /// `step`, defaulting to Loki's `max(floor(range/250), 1)` seconds. Rejects steps that would
    /// give more than `max_points` points.
    pub(crate) fn step(&self, range: TimeRange, max_points: usize) -> Result<Duration, ApiError> {
        let range_ns = range.end_ns.saturating_sub(range.start_ns);
        let step = match self.get("step") {
            None => Duration::from_secs((range_ns / NANOS_PER_SEC / 250).max(1).unsigned_abs()),
            Some(v) => parse_step(v).ok_or_else(|| {
                invalid("step", &format!("cannot parse {v:?} to a valid duration"))
            })?,
        };
        if step.is_zero() {
            return Err(ApiError::BadRequest(
                "zero or negative query resolution step widths are not accepted. Try a positive integer".into(),
            ));
        }
        let points = u128::from(range_ns.unsigned_abs()) / step.as_nanos();
        if points > max_points as u128 {
            return Err(ApiError::BadRequest(format!(
                "exceeded maximum resolution of {max_points} points per timeseries. Try increasing the value of the step parameter"
            )));
        }
        Ok(step)
    }

    /// `direction`: `forward` or `backward` (default), any case.
    pub(crate) fn direction(&self) -> Result<Direction, ApiError> {
        match self
            .get("direction")
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None | Some("backward") => Ok(Direction::Backward),
            Some("forward") => Ok(Direction::Forward),
            Some(v) => Err(invalid(
                "direction",
                &format!("{v:?} is not forward or backward"),
            )),
        }
    }

    /// A positive integer parameter like `limit`.
    pub(crate) fn positive(&self, name: &str, default: usize) -> Result<usize, ApiError> {
        let Some(v) = self.get(name) else {
            return Ok(default);
        };
        match v.parse::<i64>() {
            Ok(n) if n > 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX)),
            Ok(_) => Err(ApiError::BadRequest(format!(
                "{name} must be a positive value"
            ))),
            Err(_) => Err(invalid(name, &format!("cannot parse {v:?} as an integer"))),
        }
    }
}

/// Rejects a range plus offset over `MAX_TIME_NS`, so `start - offset - range` fits in i64.
fn check_windows(expr: &SampleExpr) -> Result<(), ApiError> {
    match expr {
        SampleExpr::Range(r) => {
            let window = r.range.checked_add(r.offset.unwrap_or_default());
            if window.is_none_or(|w| w.as_nanos() > MAX_TIME_NS.unsigned_abs().into()) {
                return Err(ApiError::BadRequest(
                    "range plus offset must not exceed 146 years".into(),
                ));
            }
            Ok(())
        }
        SampleExpr::Vector(v) => check_windows(&v.inner),
        SampleExpr::LabelReplace(l) => check_windows(&l.inner),
        SampleExpr::Binary(b) => check_windows(&b.lhs).and(check_windows(&b.rhs)),
        SampleExpr::Literal(_) | SampleExpr::VectorLiteral(_) => Ok(()),
    }
}

fn invalid(name: &str, msg: &str) -> ApiError {
    ApiError::BadRequest(format!("invalid parameter {name:?}: {msg}"))
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

/// Loki's `parseTimestamp`: with a `.` float seconds (to the millisecond); an integer of up to
/// 10 digits is seconds, longer ones nanoseconds; anything else RFC 3339.
pub(crate) fn parse_timestamp(v: &str) -> Option<i64> {
    if v.contains('.')
        && let Ok(secs) = v.parse::<f64>()
    {
        let whole = secs.trunc();
        let millis = ((secs - whole) * 1000.0).round();
        // Rejects NaN, infinities and anything outside i64 nanoseconds.
        if !(-9.2e9..9.2e9).contains(&whole) {
            return None;
        }
        #[allow(clippy::cast_possible_truncation)]
        // range-checked above; `millis` is within ±1000
        return Some(whole as i64 * NANOS_PER_SEC + millis as i64 * 1_000_000);
    }
    match v.parse::<i64>() {
        Ok(n) if v.len() <= 10 => n.checked_mul(NANOS_PER_SEC),
        Ok(n) => Some(n),
        Err(_) => parse_rfc3339(v),
    }
}

/// `2006-01-02T15:04:05.999999999Z07:00`, as Go's `time.RFC3339Nano` parses it.
fn parse_rfc3339(v: &str) -> Option<i64> {
    let b = v.as_bytes();
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        let digits = b.get(range)?;
        digits
            .iter()
            .all(u8::is_ascii_digit)
            .then(|| digits.iter().fold(0, |n, d| n * 10 + i64::from(d - b'0')))
    };
    if b.len() < 20
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hour, min, sec) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || min > 59
        || sec > 59
    {
        return None;
    }
    let mut rest = &v[19..];
    let mut nanos = 0;
    if let Some(frac) = rest.strip_prefix('.') {
        let len = frac.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=9).contains(&len) {
            return None;
        }
        let digits: i64 = frac[..len].parse().ok()?;
        nanos = digits * 10_i64.pow(9 - u32::try_from(len).ok()?);
        rest = &frac[len..];
    }
    let offset_secs = match rest.as_bytes() {
        b"Z" => 0,
        [sign @ (b'+' | b'-'), h1, h2, b':', m1, m2] => {
            let field = |a: u8, b: u8| -> Option<i64> {
                (a.is_ascii_digit() && b.is_ascii_digit())
                    .then(|| i64::from(a - b'0') * 10 + i64::from(b - b'0'))
            };
            let (h, m) = (field(*h1, *h2)?, field(*m1, *m2)?);
            if h > 23 || m > 59 {
                return None;
            }
            if *sign == b'-' {
                -(h * 3600 + m * 60)
            } else {
                h * 3600 + m * 60
            }
        }
        _ => return None,
    };
    let secs =
        days_from_civil(year, month, day) * 86400 + hour * 3600 + min * 60 + sec - offset_secs;
    secs.checked_mul(NANOS_PER_SEC)?.checked_add(nanos)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 (Howard Hinnant's `days_from_civil`).
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Float seconds or a Prometheus duration like `1m30s`; `None` if invalid or negative.
pub(crate) fn parse_step(v: &str) -> Option<Duration> {
    if let Ok(secs) = v.parse::<f64>() {
        return Duration::try_from_secs_f64(secs).ok();
    }
    parse_prom_duration(v)
}

/// Prometheus' `model.ParseDuration`: units `y w d h m s ms`, each at most once, largest first.
fn parse_prom_duration(v: &str) -> Option<Duration> {
    const UNITS: [(&str, u64); 7] = [
        ("y", 365 * 86_400_000),
        ("w", 7 * 86_400_000),
        ("d", 86_400_000),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1000),
        ("ms", 1),
    ];
    let mut rest = v;
    let mut millis: u64 = 0;
    let mut next_unit = 0;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let n: u64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit_len = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        let unit = &rest[..unit_len];
        rest = &rest[unit_len..];
        let i = next_unit + UNITS[next_unit..].iter().position(|(u, _)| *u == unit)?;
        millis = millis.checked_add(n.checked_mul(UNITS[i].1)?)?;
        next_unit = i + 1;
    }
    (!v.is_empty()).then(|| Duration::from_millis(millis))
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: i64 = NANOS_PER_SEC;

    #[test]
    fn timestamps() {
        for (input, want) in [
            ("4000000000", Some(4_000_000_000 * SEC)),
            ("1700000000", Some(1_700_000_000 * SEC)),
            ("0", Some(0)),
            ("-5", Some(-5 * SEC)),
            ("1700000000123456789", Some(1_700_000_000_123_456_789)),
            ("17000000001", Some(17_000_000_001)),
            ("1700000000.5", Some(1_700_000_000 * SEC + 500_000_000)),
            (
                "1700000000.1234567",
                Some(1_700_000_000 * SEC + 123_000_000),
            ),
            ("1.9996", Some(2 * SEC)),
            ("2023-11-14T22:13:20Z", Some(1_700_000_000 * SEC)),
            (
                "2023-11-14T22:13:20.123456789Z",
                Some(1_700_000_000_123_456_789),
            ),
            (
                "2023-11-14T22:13:20.5Z",
                Some(1_700_000_000 * SEC + 500_000_000),
            ),
            ("2023-11-15T00:13:20+02:00", Some(1_700_000_000 * SEC)),
            ("2023-11-14T20:13:20-02:00", Some(1_700_000_000 * SEC)),
            ("1970-01-01T00:00:00Z", Some(0)),
            ("2024-02-29T00:00:00Z", Some(1_709_164_800 * SEC)),
            ("2023-02-29T00:00:00Z", None),
            ("2023-11-14 22:13:20Z", None),
            ("2023-11-14T22:13:20", None),
            ("2023-11-14T22:13:20.Z", None),
            ("2023-11-14T22:13:20+0200", None),
            ("now", None),
            ("1e3", None),
            ("NaN.", None),
            ("10000000000000000000.0", None),
            ("99999999999", Some(99_999_999_999)),
            ("9999999999", None), // seconds overflowing i64 nanoseconds
            ("ünïcödé-12345678901", None),
        ] {
            assert_eq!(parse_timestamp(input), want, "{input}");
        }
    }

    #[test]
    fn steps() {
        for (input, want) in [
            ("15", Some(Duration::from_secs(15))),
            ("0.5", Some(Duration::from_millis(500))),
            ("15ms", Some(Duration::from_millis(15))),
            ("1m30s", Some(Duration::from_secs(90))),
            ("1h", Some(Duration::from_secs(3600))),
            ("2d", Some(Duration::from_hours(48))),
            ("1y", Some(Duration::from_hours(365 * 24))),
            ("1s500ms", Some(Duration::from_millis(1500))),
            ("30s1m", None),
            ("1m1m", None),
            ("1.5m", None),
            ("-1", None),
            ("5x", None),
            ("ms", None),
            ("", None),
        ] {
            assert_eq!(parse_step(input), want, "{input}");
        }
    }

    #[test]
    fn range_and_step() {
        let range = |q| Params::from_query(q).range(10_000 * SEC);
        assert_eq!(
            range("").unwrap(),
            TimeRange {
                start_ns: 6400 * SEC,
                end_ns: 10_000 * SEC
            }
        );
        assert_eq!(
            range("end=5000").unwrap(),
            TimeRange {
                start_ns: 1400 * SEC,
                end_ns: 5000 * SEC
            }
        );
        assert_eq!(
            range("start=1&end=1").unwrap(),
            TimeRange {
                start_ns: SEC,
                end_ns: SEC
            }
        );
        assert!(range("start=2&end=1").is_err());
        assert!(range("start=x").is_err());

        let step = |q: &str, range_s: i64| {
            Params::from_query(q)
                .step(
                    TimeRange {
                        start_ns: 0,
                        end_ns: range_s * SEC,
                    },
                    11_000,
                )
                .map_err(|e| e.to_string())
        };
        assert_eq!(step("", 3600), Ok(Duration::from_secs(14)));
        assert_eq!(step("", 60), Ok(Duration::from_secs(1)));
        assert_eq!(step("step=60000ms", 3600), Ok(Duration::from_secs(60)));
        assert!(
            step("step=0", 3600)
                .unwrap_err()
                .contains("zero or negative")
        );
        assert!(step("step=-1", 3600).unwrap_err().contains("cannot parse"));
        assert!(
            step("step=1ms", 3600)
                .unwrap_err()
                .contains("maximum resolution")
        );
    }

    #[test]
    fn direction_and_limit() {
        let direction = |q| Params::from_query(q).direction().ok();
        assert_eq!(direction(""), Some(Direction::Backward));
        assert_eq!(direction("direction=FORWARD"), Some(Direction::Forward));
        assert_eq!(direction("direction=Backward"), Some(Direction::Backward));
        assert_eq!(direction("direction=up"), None);

        let limit = |q| Params::from_query(q).positive("limit", 100).ok();
        assert_eq!(limit(""), Some(100));
        assert_eq!(limit("limit="), Some(100));
        assert_eq!(limit("limit=1000"), Some(1000));
        assert_eq!(limit("limit=0"), None);
        assert_eq!(limit("limit=-3"), None);
        assert_eq!(limit("limit=1.5"), None);
    }

    #[test]
    fn repeated_and_selector() {
        let p = Params::from_query("match[]=%7Ba%3D%22b%22%7D&match[]={c=~\"d\"}&query=");
        assert_eq!(
            p.all("match[]").collect::<Vec<_>>(),
            [r#"{a="b"}"#, r#"{c=~"d"}"#]
        );
        assert_eq!(p.selector().unwrap(), None);
        let p = Params::from_query("query={a=\"b\"} |= \"x\"");
        assert_eq!(p.selector().unwrap().unwrap().len(), 1);
        let err = Params::from_query("query={a=")
            .selector()
            .unwrap_err()
            .to_string();
        assert!(err.starts_with("parse error at "), "{err}");
    }
}
