//! Go-compatible value parsing, so filters and `unwrap` accept what Loki accepts:
//! `strconv.ParseFloat`, `time.ParseDuration` and go-humanize's `ParseBytes`.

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

const NANOS_PER_SEC: i64 = 1_000_000_000;
/// `1 << 63`, the largest magnitude a Go duration can hold (as a negative value).
const DURATION_LIMIT: u64 = 1 << 63;

/// Go's `time.ParseDuration` (`1h30m`, `1.5s`, `-300ms`, `0`), in nanoseconds.
pub(crate) fn parse_duration(input: &str) -> Result<i64, String> {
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
fn f64_to_u64(v: f64) -> u64 {
    v as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_like_go() {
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
            assert_eq!(parse_duration(input), Ok(want), "{input}");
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
            assert!(parse_duration(bad).is_err(), "{bad}");
        }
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
}
