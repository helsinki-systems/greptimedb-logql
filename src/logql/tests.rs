use std::time::Duration;

use super::ast::{
    BinaryExpr, BinaryOp, CmpOp, Expr, Grouping, LabelFilter, LabelFormatOp, LabelSelector,
    LineFilterOp, LogExpr, MatchOp, Matcher, Parser, RangeAgg, RangeOp, SampleExpr, Stage, Unwrap,
    UnwrapConversion, VectorAgg, VectorOp,
};
use super::{parse, parse_log_expr, parse_selector};

/// Queries seen from Grafana's Explore and Logs Drilldown.
const REAL_QUERIES: &[&str] = &[
    r#"{service_name="kimai"}"#,
    r#"{nodename="bwi01", job="/var/log/kimai/bwi/prod.log"} |= "error" != "health" |~ `(?i)timeout`"#,
    r#"{service_name=`nginx`} | json | logfmt | drop __error__, __error_details__ | detected_level=~"error|warn""#,
    r#"sum by (detected_level) (count_over_time({service_name="kimai"} | drop __error__ [1m]))"#,
    r#"sum(count_over_time({job="x"} |= "a" or "b" [5m])) by (nodename)"#,
    r#"topk(10, sum by (unit) (rate({nodename=~"web.*"}[5m])))"#,
    "vector(1)+vector(1)",
    r#"sum by (le) (rate({job="x"} | json | unwrap duration(latency) | __error__="" [1m])) > 0.5"#,
    r#"quantile_over_time(0.99, {job="x"} | logfmt | unwrap bytes(size) [5m]) by (host)"#,
    r#"{job="x"} | pattern `<ip> - - <_> "<method> <path> <_>"` | status >= 500 and method="GET", path!~"/health.*""#,
    r#"{job="x"} | label_format lvl=level, msg="{{.method}} {{.path}}" | line_format "{{.msg}}" | keep lvl, msg"#,
    "{}",
    r#"{ a="x" ,b != "" } | detected_level=``"#,
    r#"{a="b"} |> "a <_> b" or "c <_>" !> "x" !> "y""#,
    r#"{a="b"} | json method="[\"request\"][\"method\"]""#,
    r#"{a="b"} | detected_level="error" or detected_level="warn""#,
    r#"avg_over_time({s="a"} | logfmt | unwrap duration(latency) | __error__="" [1m]) by ()"#,
    "sum   by (a)\n\t(count_over_time({a=\"b\"}   [3600s]))  /  count_over_time({a=\"b\"}[1d] offset 90s)",
];

/// More syntax, for round-trips.
const SYNTAX: &[&str] = &[
    r#"{a="b"} |~ "\\d+\"" !~ "x" |= "\u00e9\t" | logfmt --strict --keep-empty a, b="c" | regexp `(?P<x>\d+)` | unpack | decolorize"#,
    r#"{a="b"} | x == 5 | y != -1.5 | d > 1h2m | e <= 10us | s > 1KiB | (a="b" or c="d") and e="f""#,
    r#"{a="b"} | a="1" or b="2" or c="3" | (a="1", b="2"), c="3" | a="1" and (b="2" and c="3")"#,
    r#"{a="b"} | label_format a=b | drop a, b="x", c!~"y" | keep a | json"#,
    r#"count_over_time({a="b"}[5m] offset 1h | json)"#,
    r#"count_over_time(({a="b"} |= "x")[5m] offset 1h)"#,
    r#"rate({a="b"} | unwrap x | __error__="" | y > 1 [1m])"#,
    r#"absent_over_time({a="b"}[1m]) or vector(0)"#,
    r#"sum without (a) (rate({a="b"}[1m])) / ignoring (b) group_right sum(rate({a="b"}[1m]))"#,
    r#"bottomk by (a) (3, sort_desc(rate({a="b"}[1m]))) > bool on (a) group_left (c) vector(1)"#,
    r#"label_replace(rate({a="b"}[1m]), "dst", "$1", "src", "(.*)") unless rate({a="c"}[1m])"#,
    "2 ^ 3 ^ 2 * (1 + 2) % 7 - -1e3 - (4 - 5) >= 0",
    "# comment\n{a=\"b\"} # trailing\n  |= \"x\" # more",
];

#[test]
fn round_trips() {
    for q in REAL_QUERIES.iter().chain(SYNTAX) {
        let expr = parse(q).unwrap_or_else(|e| panic!("{q}: {e}"));
        let printed = expr.to_string();
        assert_eq!(
            parse(&printed).as_ref(),
            Ok(&expr),
            "{q}\nprinted as {printed}"
        );
    }
}

#[test]
fn equivalent_forms() {
    let cases = [
        ("1 + 2 * 3", "1 + (2 * 3)"),
        ("2 ^ 3 ^ 2", "2 ^ (3 ^ 2)"),
        ("1 - 2 - 3", "(1 - 2) - 3"),
        (
            "vector(1) or vector(2) and vector(3) > 1",
            "vector(1) or (vector(2) and (vector(3) > 1))",
        ),
        (
            r#"sum(rate({a="b"}[1m])) by (a)"#,
            r#"sum by (a) (rate({a="b"}[1m]))"#,
        ),
        (
            r#"{a="b"} | x="1" or y="2", z="3""#,
            r#"{a="b"} | x="1" or (y="2" and z="3")"#,
        ),
        (
            r#"{a="b"} | x="1" y="2" (z="3")"#,
            r#"{a="b"} | x="1" and y="2" and z="3""#,
        ),
        (
            r#"count_over_time({a="b"}[5m] | json)"#,
            r#"count_over_time({a="b"} | json [5m])"#,
        ),
        (
            r#"count_over_time(({a="b"} | json)[5m])"#,
            r#"count_over_time({a="b"} | json [5m])"#,
        ),
        (
            r#"count_over_time(({a="b"} | json [5m]))"#,
            r#"count_over_time({a="b"} | json [5m])"#,
        ),
        (
            r#"count_over_time({a="b"}[5m])"#,
            r#"count_over_time({a="b"}[300s])"#,
        ),
        (
            r#"rate({a="b"} | unwrap duration_seconds(x) [1m])"#,
            r#"rate({a="b"} | unwrap duration(x) [1m])"#,
        ),
        (r#"{a="b"} | json d"#, r#"{a="b"} | json d="d""#),
        ("{a=`b`}", r#"({a="b"})"#),
        (r#"{a="b"} | x = 5"#, r#"{a="b"} | x == +5"#),
        (r#"{a="b"} | d > 90s"#, r#"{a="b"} | d > 1m30s"#),
        (r#"{a="b"} | s > 1kb"#, r#"{a="b"} | s > 1000B"#),
    ];
    for (a, b) in cases {
        assert_eq!(parse(a), parse(b), "{a} vs {b}");
    }
}

#[test]
fn canonical_output() {
    let cases = [
        (
            r#"sum(count_over_time({a="b"}|="x"or"y"[90m]offset 1h))by(a)"#,
            r#"sum by (a) (count_over_time({a="b"} |= "x" or "y" [1h30m] offset 1h))"#,
        ),
        (
            r#"{a="b"} |~ "\\d+" | pattern "<a> \"<b>\"""#,
            r#"{a="b"} |~ `\d+` | pattern `<a> "<b>"`"#,
        ),
        (r#"{a="b\n`"}"#, r#"{a="b\n`"}"#),
        (
            "(1 + 2) * 3 ^ (2 ^ 1) - (4 - 5)",
            "(1 + 2) * 3 ^ 2 ^ 1 - (4 - 5)",
        ),
        (
            r#"{a="b"} | x="1", (y="2" or z="3")"#,
            r#"{a="b"} | x="1" and (y="2" or z="3")"#,
        ),
        (
            r#"{a="b"} | d > 1.5s | e < 10µs | s >= 1024B | x = 1e3"#,
            r#"{a="b"} | d > 1s500ms | e < 10us | s >= 1KiB | x == 1000"#,
        ),
        (
            r#"topk(5,rate({a="b"}[5m]))by(a)"#,
            r#"topk by (a) (5, rate({a="b"}[5m]))"#,
        ),
        (
            r#"rate({a="b"}[1d]) > bool on(a) group_left vector(1)"#,
            r#"rate({a="b"}[1d]) > bool on (a) group_left vector(1)"#,
        ),
    ];
    for (input, want) in cases {
        assert_eq!(
            parse(input).map(|e| e.to_string()).as_deref(),
            Ok(want),
            "{input}"
        );
    }
}

fn m(name: &str, op: MatchOp, value: &str) -> Matcher {
    Matcher {
        name: name.into(),
        op,
        value: value.into(),
    }
}

fn job_x() -> Vec<Matcher> {
    vec![m("job", MatchOp::Eq, "x")]
}

fn only_filter(q: &str) -> LabelFilter {
    match parse_log_expr(q).unwrap().pipeline.as_slice() {
        [Stage::LabelFilter(filter)] => filter.clone(),
        other => panic!("{q}: {other:?}"),
    }
}

#[test]
fn label_filter_values() {
    let num = |op, value| LabelFilter::Number {
        name: "x".into(),
        op,
        value,
    };
    let dur = |value| LabelFilter::Duration {
        name: "x".into(),
        op: CmpOp::Gt,
        value,
    };
    let bytes = |value| LabelFilter::Bytes {
        name: "x".into(),
        op: CmpOp::Gt,
        value,
    };
    let cases = [
        (
            r#"x="500""#,
            LabelFilter::Matcher(m("x", MatchOp::Eq, "500")),
        ),
        ("x >= 500", num(CmpOp::Ge, 500.0)),
        ("x = 5", num(CmpOp::Eq, 5.0)),
        ("x != 1.5", num(CmpOp::Neq, 1.5)),
        ("x < -2", num(CmpOp::Lt, -2.0)),
        ("x > 1h2m", dur(Duration::from_mins(62))),
        ("x > 1.5s", dur(Duration::from_millis(1500))),
        ("x > 100ms", dur(Duration::from_millis(100))),
        ("x > 10us", dur(Duration::from_micros(10))),
        ("x > 10µs", dur(Duration::from_micros(10))),
        ("x > 5ns", dur(Duration::from_nanos(5))),
        ("x > 1w1d", dur(Duration::from_hours(8 * 24))),
        ("x > 10B", bytes(10)),
        ("x > 1KB", bytes(1000)),
        ("x > 1KiB", bytes(1024)),
        ("x > 1.5MB", bytes(1_500_000)),
        ("x > 2gib", bytes(2 << 30)),
        ("x > 1M", bytes(1_000_000)),
    ];
    for (filter, want) in cases {
        assert_eq!(
            only_filter(&format!("{{a=\"b\"}} | {filter}")),
            want,
            "{filter}"
        );
    }
}

#[test]
fn string_escapes() {
    let selector = parse_selector(r#"{a="\"\\\n\t\u00e9\x41\101é", b=`\d"`}"#).unwrap();
    assert_eq!(
        selector,
        [
            m("a", MatchOp::Eq, "\"\\\n\téAAé"),
            m("b", MatchOp::Eq, r#"\d""#)
        ]
    );
}

#[test]
fn log_pipeline() {
    let q = r#"{job="x"} |= "a" or "b" | json a="b.c", d | logfmt --keep-empty | label_format x=y, z="{{.a}}" | drop a, b="c""#;
    let want = LogExpr {
        selector: job_x(),
        pipeline: vec![
            Stage::LineFilter {
                op: LineFilterOp::Contains,
                values: vec!["a".into(), "b".into()],
            },
            Stage::Parser(Parser::Json(vec![
                ("a".into(), "b.c".into()),
                ("d".into(), "d".into()),
            ])),
            Stage::Parser(Parser::Logfmt {
                strict: false,
                keep_empty: true,
                params: vec![],
            }),
            Stage::LabelFormat(vec![
                LabelFormatOp::Rename {
                    dst: "x".into(),
                    src: "y".into(),
                },
                LabelFormatOp::Template {
                    dst: "z".into(),
                    template: "{{.a}}".into(),
                },
            ]),
            Stage::Drop(vec![
                LabelSelector::Name("a".into()),
                LabelSelector::Matcher(m("b", MatchOp::Eq, "c")),
            ]),
        ],
    };
    assert_eq!(parse_log_expr(q), Ok(want));
}

#[test]
fn metric_query() {
    let q = r#"sum by (le) (quantile_over_time(0.99, {job="x"} | json | unwrap duration(latency) | __error__="" [1m] offset 5m) by (a)) > 0.5"#;
    let range = RangeAgg {
        op: RangeOp::QuantileOverTime(0.99),
        log: LogExpr {
            selector: job_x(),
            pipeline: vec![Stage::Parser(Parser::Json(vec![]))],
        },
        unwrap: Some(Unwrap {
            label: "latency".into(),
            conversion: UnwrapConversion::Duration,
            post_filters: vec![LabelFilter::Matcher(m("__error__", MatchOp::Eq, ""))],
        }),
        range: Duration::from_mins(1),
        offset: Some(Duration::from_mins(5)),
        grouping: Some(Grouping {
            without: false,
            labels: vec!["a".into()],
        }),
    };
    let want = SampleExpr::Binary(Box::new(BinaryExpr {
        op: BinaryOp::Gt,
        return_bool: false,
        matching: None,
        lhs: SampleExpr::Vector(VectorAgg {
            op: VectorOp::Sum,
            grouping: Some(Grouping {
                without: false,
                labels: vec!["le".into()],
            }),
            inner: Box::new(SampleExpr::Range(range)),
        }),
        rhs: SampleExpr::Literal(0.5),
    }));
    assert_eq!(parse(q), Ok(Expr::Sample(want)));
}

#[test]
fn errors() {
    let cases = [
        ("", 0, "expected expression"),
        (r#"{a="b""#, 6, r#"expected "}""#),
        (r#"{é="x"}"#, 1, "unexpected character"),
        (r#"{a="é"} foo"#, 9, "expected end of input"),
        (r#"{a="\q"}"#, 4, "invalid escape"),
        (r#"{a="b"} |= "x"#, 11, "unterminated string"),
        (r#"{a="b"} |= ip("1.2.3.4")"#, 11, "unsupported"),
        (r#"{a="b"} | x > "5""#, 14, "expected number"),
        (r#"{a="b"} | d > 5xyz"#, 14, "invalid number"),
        (r#"{a="b"} | logfmt --foo"#, 17, "unknown logfmt flag"),
        (r#"{a="b"}[5m]"#, 7, "range aggregation"),
        (r#"{a="b"} | unwrap x"#, 10, "unwrap"),
        (r#"{a="b"} or vector(1)"#, 0, "expected a metric query"),
        (r#"rate({a="b"})"#, 12, "range"),
        (r#"rate({a="b"}[1x])"#, 12, "invalid range"),
        (
            r#"rate({a="b"} | unwrap x |= "y" [1m])"#,
            24,
            "only label filters",
        ),
        (r#"sum_over_time({a="b"}[5m])"#, 0, "requires | unwrap"),
        (
            r#"count_over_time({a="b"} | unwrap x [5m])"#,
            0,
            "can't be used with | unwrap",
        ),
        (
            r#"count_over_time({a="b"}[5m]) by (x)"#,
            0,
            "grouping is not allowed",
        ),
        (r#"topk(1.5, rate({a="b"}[1m]))"#, 5, "positive integer"),
        ("vector(1) + bool vector(1)", 10, "bool"),
        (
            r#"approx_topk(1, rate({a="b"}[1m]))"#,
            0,
            "unsupported function",
        ),
    ];
    for (q, pos, msg) in cases {
        let err = parse(q).expect_err(q);
        assert!(err.pos == pos && err.msg.contains(msg), "{q}: {err}");
    }
}

#[test]
fn entry_points_reject_other_kinds() {
    assert_eq!(
        parse_selector(r#"{a="b"} |= "x""#).map_err(|e| e.pos),
        Err(8)
    );
    assert!(parse_log_expr(r#"rate({a="b"}[1m])"#).is_err());
}

#[test]
fn rejects_deep_queries() {
    // On a tokio worker's 2 MiB stack, to show that parsing, printing and dropping don't recurse
    // unbounded (debug builds take up to ~17 KiB per level)
    let run = || {
        let nest = |open: &str, inner: &str, close: &str| {
            format!("{}{inner}{}", open.repeat(1000), close.repeat(1000))
        };
        let deep = [
            nest("(", "1", ")"),
            nest("sum(", "vector(1)", ")"),
            nest("label_replace(", "vector(1)", r#", "a", "b", "c", "d")"#),
            format!("count_over_time({}[1m])", nest("(", r#"{a="b"}"#, ")")),
            format!(r#"{{a="b"}} | {}"#, nest("(", r#"x="1""#, ")")),
            format!(r#"{{a="b"}} | x="1"{}"#, r#" or x="1""#.repeat(10_000)),
            format!(r#"{{a="b"}} | x="1"{}"#, r#", x="1""#.repeat(10_000)),
            format!("1{}", " + 1".repeat(10_000)),
            format!("1{}", " ^ 1".repeat(10_000)),
        ];
        for q in deep {
            let err = parse(&q).expect_err(&q[..30]);
            assert!(err.msg.contains("too deeply"), "{}: {err}", &q[..30]);
        }

        let ok = format!(
            "{}rate({{a=\"b\"}} | x=\"1\"{} [1m]){}",
            "sum(".repeat(25),
            r#" or x="1""#.repeat(25),
            ")".repeat(25)
        );
        let expr = parse(&ok).unwrap();
        assert_eq!(parse(&expr.to_string()), Ok(expr));
    };
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(run)
        .unwrap()
        .join()
        .unwrap();
}
