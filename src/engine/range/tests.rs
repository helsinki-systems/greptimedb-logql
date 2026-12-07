use super::*;

const SEC: i64 = 1_000_000_000;

fn window(range_s: i64, offset_s: i64) -> Window {
    Window {
        range: range_s * SEC,
        offset: offset_s * SEC,
    }
}

/// The bucket GreptimeDB's `date_bin` puts `ts` in.
fn bin(ts: i64, width: i64, origin: i64) -> i64 {
    origin + (ts - origin).div_euclid(width) * width
}

#[test]
fn bucket_windows_match_raw_windows() {
    // Lines on and around window edges; the fast path must count exactly what the slow one does.
    let lines: Vec<i64> = [0, 1, 29, 30, 31, 59, 60, 61, 89, 90, 120, 150, 179, 180]
        .iter()
        .map(|s| s * SEC)
        .collect();
    let cases = [
        // (range, offset, step), all in seconds; step 0 = instant query at 180s
        (60, 0, 30),
        (30, 0, 60),
        (90, 0, 60),
        (60, 30, 30),
        (60, 0, 0),
        (45, 15, 0),
    ];
    for (range_s, offset_s, step_s) in cases {
        let steps = if step_s == 0 {
            Steps {
                start_ns: 180 * SEC,
                step_ns: 0,
                len: 1,
            }
        } else {
            Steps {
                start_ns: 60 * SEC,
                step_ns: step_s * SEC,
                len: usize::try_from(120 / step_s + 1).unwrap(),
            }
        };
        let window = window(range_s, offset_s);
        for unit in [1, 1_000_000] {
            let (width, origin, _) = buckets(window, &steps, unit).unwrap();
            let mut sums = BTreeMap::new();
            for ts in &lines {
                *sums.entry(bin(*ts, width, origin)).or_insert(0.0) += 1.0;
            }
            let points: Vec<(i64, f64)> = lines.iter().map(|ts| (*ts, 1.0)).collect();
            let raw: Vec<_> = (0..steps.len)
                .map(|i| {
                    let end = window.end(&steps, i);
                    let lo = points.partition_point(|p| p.0 <= end - window.range);
                    let hi = points.partition_point(|p| p.0 <= end);
                    over_time(RangeOp::CountOverTime, &points[lo..hi], window, end)
                })
                .collect();
            let fast = bucket_windows(RangeOp::CountOverTime, &sums, window, &steps, unit);
            assert_eq!(
                fast, raw,
                "range {range_s}s offset {offset_s}s step {step_s}s unit {unit}"
            );
        }
    }
}

#[test]
fn bucket_widths() {
    let steps = |step_s: i64, len| Steps {
        start_ns: 0,
        step_ns: step_s * SEC,
        len,
    };
    assert_eq!(
        buckets(window(60, 0), &steps(30, 10), 1).unwrap().0,
        30 * SEC
    );
    assert_eq!(
        buckets(window(300, 0), &steps(120, 10), 1).unwrap().0,
        60 * SEC
    );
    assert_eq!(
        buckets(window(3600, 0), &steps(0, 1), 1).unwrap(),
        (3600 * SEC, 1, 1)
    );
    assert_eq!(
        buckets(window(60, 10), &steps(60, 1), 1_000_000).unwrap(),
        (60 * SEC, -10 * SEC + 1_000_000, 1)
    );
    // 61s and 60s only share 1s buckets: a day of them is too many.
    assert!(matches!(
        buckets(window(61, 0), &steps(60, 1440), 1),
        Err(QueryError::Limit(_))
    ));
}

#[test]
fn range_ops() {
    let points = [(10 * SEC, 4.0), (20 * SEC, 1.0), (30 * SEC, 7.0)];
    let w = window(60, 0);
    let end = 60 * SEC;
    let cases = [
        (RangeOp::CountOverTime, 3.0),
        (RangeOp::Rate, 0.2),
        (RangeOp::BytesOverTime, 12.0),
        (RangeOp::BytesRate, 0.2),
        (RangeOp::SumOverTime, 12.0),
        (RangeOp::AvgOverTime, 4.0),
        (RangeOp::MaxOverTime, 7.0),
        (RangeOp::MinOverTime, 1.0),
        (RangeOp::FirstOverTime, 4.0),
        (RangeOp::LastOverTime, 7.0),
        (RangeOp::StdvarOverTime, 6.0),
        (RangeOp::QuantileOverTime(0.5), 4.0),
        (RangeOp::QuantileOverTime(0.75), 5.5),
        (RangeOp::QuantileOverTime(2.0), f64::INFINITY),
    ];
    for (op, want) in cases {
        let got = over_time(op, &points, w, end).unwrap();
        assert!(
            (got - want).abs() < 1e-9 || got.to_bits() == want.to_bits(),
            "{op:?}: {got} != {want}"
        );
    }
    assert_eq!(over_time(RangeOp::CountOverTime, &[], w, end), None);
}

#[test]
fn rate_counter_extrapolates() {
    // A counter growing 1/s, sampled every 10s across the whole window: 1/s.
    let points: Vec<_> = (1..=6)
        .map(|i| (i * 10 * SEC, f64::from(i32::try_from(i * 10).unwrap())))
        .collect();
    let got = counter_rate(&points, window(60, 0), 60 * SEC);
    assert!((got - 1.0).abs() < 1e-9, "{got}");
    // A reset adds the value before it.
    let reset = [
        (10 * SEC, 10.0),
        (20 * SEC, 20.0),
        (30 * SEC, 5.0),
        (40 * SEC, 15.0),
    ];
    assert!(counter_rate(&reset, window(60, 0), 60 * SEC) > 0.0);
    assert!(counter_rate(&reset[..1], window(60, 0), 60 * SEC).abs() < f64::EPSILON);
}

#[test]
fn labels_of_samples() {
    let labels = |pairs: &[(&str, &str)]| -> Labels {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    };
    let all = || labels(&[("a", "1"), ("b", "2"), ("latency", "5"), ("empty", "")]);
    let by = |names: &[&str], without| Grouping {
        without,
        labels: names.iter().map(|n| (*n).to_owned()).collect(),
    };
    assert_eq!(
        series_labels(all(), None, None),
        labels(&[("a", "1"), ("b", "2"), ("latency", "5")])
    );
    assert_eq!(
        series_labels(all(), None, Some("latency")),
        labels(&[("a", "1"), ("b", "2")])
    );
    assert_eq!(
        series_labels(all(), Some(&by(&["a", "latency"], false)), Some("latency")),
        labels(&[("a", "1"), ("latency", "5")])
    );
    assert_eq!(
        series_labels(all(), Some(&by(&["a"], true)), Some("latency")),
        labels(&[("b", "2")])
    );
    assert_eq!(
        series_labels(all(), Some(&by(&[], false)), None),
        Labels::new()
    );

    // A line's labels: parsed over metadata over stream, empty values dropped.
    let line = LogLine {
        stream: labels(&[("a", "s"), ("b", "2"), ("empty", "x")]),
        metadata: labels(&[("a", "m")]),
        parsed: labels(&[("a", "1"), ("latency", "5"), ("empty", "")]),
        ..LogLine::default()
    };
    for grouping in [
        None,
        Some(by(&["a", "latency", "empty", "missing"], false)),
        Some(by(&["a"], true)),
    ] {
        assert_eq!(
            line_labels(&line, grouping.as_ref(), Some("latency")),
            series_labels(line.all_labels(), grouping.as_ref(), Some("latency"))
        );
    }

    let selector =
        crate::logql::parse_selector(r#"{a="1", b="2", b="3", c=~"x", d!="y"}"#).unwrap();
    assert_eq!(absent_labels(&selector), labels(&[("a", "1")]));
}

#[test]
fn errors_kept_only_when_asked() {
    let range = |q: &str| match crate::logql::parse(q).unwrap() {
        crate::logql::ast::Expr::Sample(crate::logql::ast::SampleExpr::Range(r)) => r,
        other => panic!("{other:?}"),
    };
    assert!(!keeps_errors(&range(
        r#"count_over_time({a="b"} | json | __error__="" [1m])"#
    )));
    assert!(keeps_errors(&range(
        r#"count_over_time({a="b"} | json | __error__!="" [1m])"#
    )));
    assert!(keeps_errors(&range(
        r#"sum_over_time({a="b"} | unwrap x | __error__="SampleExtractionErr" [1m])"#
    )));
    assert!(!keeps_errors(&range(
        r#"count_over_time({a="b"} | json [1m])"#
    )));
}

#[test]
fn windows_stay_in_bounds() {
    let window = |q: &str| match crate::logql::parse(q).unwrap() {
        crate::logql::ast::Expr::Sample(crate::logql::ast::SampleExpr::Range(r)) => Window::new(&r),
        other => panic!("{other:?}"),
    };
    assert!(window(r#"rate({a="b"}[1m] offset 1h)"#).is_ok());
    for q in [
        r#"rate({a="b"}[100000d])"#,
        r#"rate({a="b"}[1d] offset 100000d)"#,
    ] {
        assert!(matches!(window(q), Err(QueryError::BadRequest(_))), "{q}");
    }
}
