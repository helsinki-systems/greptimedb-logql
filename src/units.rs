//! Go-compatible value parsing, so queries, filters and flags accept what Loki accepts:
//! `strconv.ParseFloat`, `time.ParseDuration`, Prometheus' `model.ParseDuration` and
//! go-humanize's `ParseBytes`. Also civil-date math and lossy numeric casts. The duration and
//! byte parsers are adapted from Go (BSD-3-Clause), Prometheus (Apache-2.0) and go-humanize (MIT),
//! see `THIRD_PARTY_NOTICES`.

use std::time::Duration;

pub(crate) const NANOS_PER_SEC: i64 = 1_000_000_000;

/// Go's `strconv.ParseFloat`, minus hex floats and digit underscores.
pub(crate) fn parse_float(s: &str) -> Result<f64, String> {
    let v: f64 = s
        .parse()
        .map_err(|_| format!("strconv.ParseFloat: parsing {s:?}: invalid syntax"))?;
    // Go reports overflow as an error, Rust rounds to infinity.
    let literal_inf = s
        .trim_start_matches(['+', '-'])
        .get(..3)
        .is_some_and(|p| p.eq_ignore_ascii_case("inf"));
    if v.is_infinite() && !literal_inf {
        return Err(format!(
            "strconv.ParseFloat: parsing {s:?}: value out of range"
        ));
    }
    Ok(v)
}

/// Go's `strconv.ParseBool`.
pub(crate) fn parse_bool(s: &str) -> Option<bool> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

/// A Prometheus duration, else a non-negative Go one, like Loki's `parseDuration`.
pub(crate) fn duration(s: &str) -> Option<Duration> {
    prom_duration(s).or_else(|| {
        let nanos = go_duration(s).ok()?;
        Some(Duration::from_nanos(u64::try_from(nanos).ok()?))
    })
}

/// Prometheus' `model.ParseDuration`: `1y2w3d4h5m6s7ms`, units in this order, each at most once.
pub(crate) fn prom_duration(s: &str) -> Option<Duration> {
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

/// `1 << 63`, the largest magnitude a Go duration can hold (as a negative value).
const DURATION_LIMIT: u64 = 1 << 63;

/// Go's `time.ParseDuration` (`1h30m`, `1.5s`, `-300ms`, `0`), in nanoseconds.
pub(crate) fn go_duration(input: &str) -> Result<i64, String> {
    let invalid = || format!("time: invalid duration {input:?}");
    let (neg, mut s) = match input.as_bytes().first() {
        Some(b'-') => (true, &input[1..]),
        Some(b'+') => (false, &input[1..]),
        _ => (false, input),
    };
    if s == "0" {
        return Ok(0);
    }
    if s.is_empty() {
        return Err(invalid());
    }
    let mut total: u64 = 0;
    while !s.is_empty() {
        let digits = s.bytes().take_while(u8::is_ascii_digit).count();
        let (int_part, rest) = s.split_at(digits);
        let mut v: u64 = 0;
        for c in int_part.bytes() {
            v = v
                .checked_mul(10)
                .and_then(|v| v.checked_add(u64::from(c - b'0')))
                .filter(|v| *v <= DURATION_LIMIT)
                .ok_or_else(invalid)?;
        }
        s = rest;
        // Fraction: digits past what fits are ignored, like Go.
        let (mut frac, mut scale, mut has_frac) = (0_u64, 1_f64, false);
        if let Some(rest) = s.strip_prefix('.') {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            let (frac_part, rest) = rest.split_at(digits);
            has_frac = digits > 0;
            let mut overflow = false;
            for c in frac_part.bytes() {
                match frac
                    .checked_mul(10)
                    .and_then(|f| f.checked_add(u64::from(c - b'0')))
                {
                    Some(f) if !overflow && f <= DURATION_LIMIT => {
                        frac = f;
                        scale *= 10.0;
                    }
                    _ => overflow = true,
                }
            }
            s = rest;
        }
        if digits == 0 && !has_frac {
            return Err(invalid());
        }
        let unit_len = s
            .bytes()
            .take_while(|c| *c != b'.' && !c.is_ascii_digit())
            .count();
        let (unit, rest) = s.split_at(unit_len);
        s = rest;
        let unit: u64 = match unit {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            "" => return Err(format!("time: missing unit in duration {input:?}")),
            _ => return Err(format!("time: unknown unit {unit:?} in duration {input:?}")),
        };
        let mut v = v
            .checked_mul(unit)
            .filter(|v| *v <= DURATION_LIMIT)
            .ok_or_else(invalid)?;
        if frac > 0 {
            v = v.saturating_add(f64_to_u64(u64_to_f64(frac) * (u64_to_f64(unit) / scale)));
        }
        total = total
            .checked_add(v)
            .filter(|t| *t <= DURATION_LIMIT)
            .ok_or_else(invalid)?;
    }
    if neg {
        // `total` may be exactly 1 << 63, which only fits negated.
        return Ok(0_i64.wrapping_sub_unsigned(total));
    }
    i64::try_from(total).map_err(|_| invalid())
}

/// A Go duration in seconds, like `time.Duration.Seconds`.
/// `d` in nanoseconds, at most `i64::MAX`.
pub(crate) fn nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}

pub(crate) fn duration_seconds(nanos: i64) -> f64 {
    i64_to_f64(nanos / NANOS_PER_SEC) + i64_to_f64(nanos % NANOS_PER_SEC) / 1e9
}

/// go-humanize's `ParseBytes`: `42`, `1.5 KB` (×1000), `2MiB` (×1024), case-insensitive.
pub(crate) fn parse_bytes(s: &str) -> Result<u64, String> {
    let num_len = s
        .bytes()
        .take_while(|c| c.is_ascii_digit() || *c == b'.' || *c == b',')
        .count();
    let (num, unit) = s.split_at(num_len);
    let f: f64 = num
        .replace(',', "")
        .parse()
        .map_err(|_| format!("strconv.ParseFloat: parsing {num:?}: invalid syntax"))?;
    let unit = unit.trim().to_lowercase();
    let pow = |base: u64, exp: u32| base.pow(exp);
    let multiplier = match unit.as_str() {
        "" | "b" => 1,
        "k" | "kb" => pow(1000, 1),
        "ki" | "kib" => pow(1024, 1),
        "m" | "mb" => pow(1000, 2),
        "mi" | "mib" => pow(1024, 2),
        "g" | "gb" => pow(1000, 3),
        "gi" | "gib" => pow(1024, 3),
        "t" | "tb" => pow(1000, 4),
        "ti" | "tib" => pow(1024, 4),
        "p" | "pb" => pow(1000, 5),
        "pi" | "pib" => pow(1024, 5),
        "e" | "eb" => pow(1000, 6),
        "ei" | "eib" => pow(1024, 6),
        _ => return Err(format!("unhandled size name: {unit}")),
    };
    let bytes = f * u64_to_f64(multiplier);
    if bytes >= u64_to_f64(u64::MAX) {
        return Err(format!("too large: {s}"));
    }
    Ok(f64_to_u64(bytes))
}

// Civil dates, Howard Hinnant's algorithms.

/// Days since 1970-01-01 of a proleptic Gregorian date.
pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `(year, month, day)` of a day count since 1970-01-01.
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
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

#[expect(clippy::cast_precision_loss, reason = "Go converts the same way")]
pub(crate) fn i64_to_f64(v: i64) -> f64 {
    v as f64
}

#[expect(clippy::cast_precision_loss, reason = "Go converts the same way")]
pub(crate) fn u64_to_f64(v: u64) -> f64 {
    v as f64
}

/// Truncates toward zero, saturating at the bounds (Go's result is unspecified there).
#[expect(
    clippy::cast_possible_truncation,
    reason = "saturating truncation is intended"
)]
pub(crate) fn f64_to_i64(v: f64) -> i64 {
    v as i64
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "saturating truncation is intended"
)]
pub(crate) fn f64_to_u64(v: f64) -> u64 {
    v as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_durations() {
        // Cases from Go's time.ParseDuration tests.
        let ok = [
            ("0", 0),
            ("5s", 5_000_000_000),
            ("-5s", -5_000_000_000),
            ("+5s", 5_000_000_000),
            ("1.5h", 5_400_000_000_000),
            ("1h30m", 5_400_000_000_000),
            ("10.5s4m", 250_500_000_000),
            (".5s", 500_000_000),
            ("1.s", 1_000_000_000),
            ("100ns", 100),
            ("1µs", 1_000),
            ("1.238734ms", 1_238_734),
            ("9223372036854775807ns", i64::MAX),
            ("-9223372036854775808ns", i64::MIN),
        ];
        for (input, want) in ok {
            assert_eq!(go_duration(input), Ok(want), "{input}");
        }
        for bad in [
            "",
            "3",
            "-",
            "s",
            ".",
            "1d",
            "1.5",
            "9223372036854775808ns",
            "x5s",
        ] {
            assert!(go_duration(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn prom_durations() {
        let ok = [
            ("0", 0),
            ("1y", 365 * 86_400_000),
            ("1w2d", 9 * 86_400_000),
            ("1h30m", 5_400_000),
            ("1m5s10ms", 65_010),
        ];
        for (input, want) in ok {
            assert_eq!(prom_duration(input), Some(Duration::from_millis(want)));
        }
        for bad in ["", "5", "1s1m", "1m1m", "1.5s", "-1s", "1us"] {
            assert_eq!(prom_duration(bad), None, "{bad}");
        }
        // Loki falls back to Go syntax.
        assert_eq!(duration("1.5s"), Some(Duration::from_millis(1500)));
        assert_eq!(duration("-1s"), None);
    }

    #[test]
    fn bytes_like_humanize() {
        // Cases from go-humanize's bytes_test.go.
        let ok = [
            ("42", 42),
            ("42MB", 42_000_000),
            ("42mib", 44_040_192),
            ("42 MiB", 44_040_192),
            ("42.5 KB", 42_500),
            ("1,234 B", 1_234),
            ("5k", 5_000),
        ];
        for (input, want) in ok {
            assert_eq!(parse_bytes(input), Ok(want), "{input}");
        }
        for bad in ["", "foo", "42 zb", "-5KB", "1e3"] {
            assert!(parse_bytes(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn floats_reject_overflow() {
        assert_eq!(parse_float("1.5e3"), Ok(1500.0));
        assert_eq!(parse_float("-Inf").map(f64::is_infinite), Ok(true));
        assert!(parse_float("1e400").is_err());
        assert!(parse_float("10ms").is_err());
    }

    #[test]
    fn civil_dates_round_trip() {
        for (date, days) in [
            ((1970, 1, 1), 0),
            ((1969, 12, 31), -1),
            ((2000, 2, 29), 11_016),
            ((2023, 11, 14), 19_675),
        ] {
            assert_eq!(days_from_civil(date.0, date.1, date.2), days, "{date:?}");
            assert_eq!(civil_from_days(days), date, "{days}");
        }
    }
}
