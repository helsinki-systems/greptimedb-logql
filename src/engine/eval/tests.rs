use std::time::Duration;

use super::*;
use crate::{
    engine::Direction,
    logql::{ast::Expr, parse},
};

fn track(labels: &[(&str, &str)], values: &[Option<f64>]) -> Track {
    let labels = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    Track {
        labels,
        values: values.to_vec(),
    }
}

fn sample_expr(query: &str) -> SampleExpr {
    match parse(query).unwrap() {
        Expr::Sample(expr) => expr,
        Expr::Log(_) => panic!("not a metric query: {query}"),
    }
}

/// Evaluates `query` with `inputs` as the results of its range aggregations.
fn run(query: &str, inputs: Vec<Vec<Track>>) -> Result<Value, QueryError> {
    let len = inputs
        .iter()
        .flatten()
        .map(|t| t.values.len())
        .max()
        .unwrap_or(1);
    let steps = Steps {
        start_ns: 0,
        step_ns: 1,
        len,
    };
    let expr = sample_expr(query);
    let regexes = label_regexes(&expr)?;
    eval(
        &expr,
        &steps,
        &mut inputs.into_iter(),
        &mut regexes.into_iter(),
    )
}

/// Like `run`, expecting a vector, sorted by labels.
fn tracks(query: &str, inputs: Vec<Vec<Track>>) -> Vec<Track> {
    let Value::Vector(mut tracks) = run(query, inputs).unwrap_or_else(|e| panic!("{query}: {e}"))
    else {
        panic!("{query}: not a vector")
    };
    tracks.sort_by(|a, b| a.labels.cmp(&b.labels));
    tracks
}

const R: &str = r#"rate({job="x"}[1m])"#;

#[test]
fn steps() {
    let params = |start_ns, end_ns, step_ms, instant| QueryParams {
        start_ns,
        end_ns,
        step: Duration::from_millis(step_ms),
        limit: 100,
        direction: Direction::Backward,
        instant,
    };
    let s = Steps::new(&params(0, 10_000_000_000, 5000, false), 100).unwrap();
    assert_eq!((s.len, s.ts(0), s.last()), (3, 0, 10_000_000_000));
    // End is included when it falls on a step, like Loki.
    assert_eq!(
        Steps::new(&params(0, 9_999_999_999, 5000, false), 100)
            .unwrap()
            .len,
        2
    );
    assert_eq!(
        Steps::new(&params(5, 7, 0, true), 100).unwrap(),
        Steps {
            start_ns: 7,
            step_ns: 0,
            len: 1
        }
    );
    assert!(matches!(
        Steps::new(&params(0, 10_000_000_000, 5000, false), 2),
        Err(QueryError::Limit(_))
    ));
    assert!(matches!(
        Steps::new(&params(0, 1, 0, false), 100),
        Err(QueryError::BadRequest(_))
    ));
    assert!(matches!(
        Steps::new(&params(2, 1, 1, false), 100),
        Err(QueryError::BadRequest(_))
    ));
    // Times outside 1970..2116 are rejected, so step and window arithmetic can't overflow.
    for (start, end) in [(-1, 0), (0, i64::MAX), (i64::MIN, i64::MAX)] {
        assert!(matches!(
            Steps::new(&params(start, end, 1, false), 100),
            Err(QueryError::BadRequest(_))
        ));
        assert!(matches!(
            Steps::new(&params(start, end, 0, true), 100),
            Err(QueryError::BadRequest(_))
        ));
    }
}

#[test]
fn grouping_injection() {
    let by = |labels: &[&str]| {
        Some(Grouping {
            without: false,
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
        })
    };
    let cases = [
        (
            r#"sum by (a) (count_over_time({x="y"}[1m]))"#,
            vec![by(&["a"])],
        ),
        (r#"sum(rate({x="y"}[1m]))"#, vec![by(&[])]),
        (
            r#"sum by (a) (sum_over_time({x="y"} | unwrap v [1m]))"#,
            vec![by(&["a"])],
        ),
        // Only `sum` over additive range ops.
        (r#"max by (a) (count_over_time({x="y"}[1m]))"#, vec![None]),
        (
            r#"sum by (a) (max_over_time({x="y"} | unwrap v [1m]))"#,
            vec![None],
        ),
        (
            r#"sum by (a) (avg_over_time({x="y"} | unwrap v [1m]) by (b))"#,
            vec![by(&["b"])],
        ),
        (
            r#"sum(rate({x="y"}[1m]) * 2) / count_over_time({x="y"}[5m])"#,
            vec![None, None],
        ),
    ];
    for (query, want) in cases {
        let expr = sample_expr(query);
        let got: Vec<_> = range_aggs(&expr).into_iter().map(|(_, g)| g).collect();
        assert_eq!(got, want, "{query}");
    }
}

#[test]
fn vector_aggregations() {
    let input = || {
        vec![
            track(&[("a", "1"), ("b", "x")], &[Some(1.0)]),
            track(&[("a", "1"), ("b", "y")], &[Some(3.0)]),
            track(&[("a", "2"), ("b", "x")], &[Some(5.0)]),
        ]
    };
    let cases = [
        (
            "sum by (a)",
            vec![
                track(&[("a", "1")], &[Some(4.0)]),
                track(&[("a", "2")], &[Some(5.0)]),
            ],
        ),
        (
            "sum without (b)",
            vec![
                track(&[("a", "1")], &[Some(4.0)]),
                track(&[("a", "2")], &[Some(5.0)]),
            ],
        ),
        ("sum", vec![track(&[], &[Some(9.0)])]),
        (
            "avg by (a)",
            vec![
                track(&[("a", "1")], &[Some(2.0)]),
                track(&[("a", "2")], &[Some(5.0)]),
            ],
        ),
        (
            "min by (a)",
            vec![
                track(&[("a", "1")], &[Some(1.0)]),
                track(&[("a", "2")], &[Some(5.0)]),
            ],
        ),
        (
            "max by (a)",
            vec![
                track(&[("a", "1")], &[Some(3.0)]),
                track(&[("a", "2")], &[Some(5.0)]),
            ],
        ),
        (
            "count by (b)",
            vec![
                track(&[("b", "x")], &[Some(2.0)]),
                track(&[("b", "y")], &[Some(1.0)]),
            ],
        ),
        ("stdvar", vec![track(&[], &[Some(8.0 / 3.0)])]),
        (
            "stddev by (a)",
            vec![
                track(&[("a", "1")], &[Some(1.0)]),
                track(&[("a", "2")], &[Some(0.0)]),
            ],
        ),
        (
            "topk(1,",
            vec![track(&[("a", "2"), ("b", "x")], &[Some(5.0)])],
        ),
        (
            "bottomk by (a) (1,",
            vec![
                track(&[("a", "1"), ("b", "x")], &[Some(1.0)]),
                track(&[("a", "2"), ("b", "x")], &[Some(5.0)]),
            ],
        ),
    ];
    for (agg, want) in cases {
        let query = if agg.ends_with(',') {
            format!("{agg} {R})")
        } else {
            format!("{agg} ({R})")
        };
        assert_eq!(tracks(&query, vec![input()]), want, "{query}");
    }
}

#[test]
fn aggregations_per_step() {
    let input = || {
        vec![
            track(&[("a", "1")], &[Some(1.0), Some(5.0), None]),
            track(&[("a", "2")], &[Some(3.0), Some(2.0), None]),
        ]
    };
    assert_eq!(
        tracks(&format!("topk(1, {R})"), vec![input()]),
        [
            track(&[("a", "1")], &[None, Some(5.0), None]),
            track(&[("a", "2")], &[Some(3.0), None, None]),
        ]
    );
    assert_eq!(
        tracks(&format!("sum({R})"), vec![input()]),
        [track(&[], &[Some(4.0), Some(7.0), None])]
    );
    // sort_desc keeps its order for instant queries.
    let Value::Vector(sorted) = run(
        &format!("sort_desc({R})"),
        vec![vec![
            track(&[("a", "1")], &[Some(1.0)]),
            track(&[("a", "2")], &[Some(f64::NAN)]),
            track(&[("a", "3")], &[Some(3.0)]),
        ]],
    )
    .unwrap() else {
        panic!()
    };
    let order: Vec<_> = sorted.iter().map(|t| t.labels["a"].as_str()).collect();
    assert_eq!(order, ["3", "1", "2"]);
}

#[test]
fn scalar_operations() {
    let scalar = |q| match run(q, vec![]).unwrap() {
        Value::Scalar(v) => v,
        Value::Vector(_) => panic!("{q}: not a scalar"),
    };
    assert!((scalar("2 * 3 + 1 - 2 ^ 2") - 3.0).abs() < 1e-9);
    assert!((scalar("7 % 4") - 3.0).abs() < 1e-9);
    assert!((scalar("2 > bool 1") - 1.0).abs() < 1e-9);
    assert!(scalar("1 / 0").is_nan());
    assert!(matches!(
        run("1 and 2", vec![]),
        Err(QueryError::BadRequest(_))
    ));
}

#[test]
fn vector_scalar_operations() {
    let input = || vec![track(&[("a", "1")], &[Some(1.0), Some(3.0)])];
    let cases = [
        (format!("{R} * 2"), [Some(2.0), Some(6.0)]),
        (format!("10 - {R}"), [Some(9.0), Some(7.0)]),
        // Comparisons filter and keep the vector's value, whichever side it is on.
        (format!("{R} > 2"), [None, Some(3.0)]),
        (format!("2 < {R}"), [None, Some(3.0)]),
        (format!("{R} > bool 2"), [Some(0.0), Some(1.0)]),
        (format!("{R} == 1"), [Some(1.0), None]),
    ];
    for (query, want) in cases {
        assert_eq!(
            tracks(&query, vec![input()]),
            [track(&[("a", "1")], &want)],
            "{query}"
        );
    }
    assert_eq!(tracks(&format!("{R} > 5"), vec![input()]), []);
}

#[test]
fn vector_matching() {
    let r1 = format!("{R} {{OP}} rate({{job=\"y\"}}[1m])");
    // (operator, lhs, rhs, result)
    let cases = [
        (
            "/",
            vec![
                track(&[("a", "1")], &[Some(6.0)]),
                track(&[("a", "2")], &[Some(8.0)]),
            ],
            vec![
                track(&[("a", "1")], &[Some(2.0)]),
                track(&[("a", "3")], &[Some(1.0)]),
            ],
            vec![track(&[("a", "1")], &[Some(3.0)])],
        ),
        (
            "/ on (a)",
            vec![track(&[("a", "1"), ("b", "x")], &[Some(6.0)])],
            vec![track(&[("a", "1"), ("c", "z")], &[Some(2.0)])],
            vec![track(&[("a", "1")], &[Some(3.0)])],
        ),
        (
            "/ ignoring (b)",
            vec![track(&[("a", "1"), ("b", "x")], &[Some(6.0)])],
            vec![track(&[("a", "1")], &[Some(2.0)])],
            vec![track(&[("a", "1")], &[Some(3.0)])],
        ),
        (
            "/ on (a) group_left (c)",
            vec![
                track(&[("a", "1"), ("b", "x")], &[Some(6.0)]),
                track(&[("a", "1"), ("b", "y")], &[Some(4.0)]),
            ],
            vec![track(&[("a", "1"), ("c", "z")], &[Some(2.0)])],
            vec![
                track(&[("a", "1"), ("b", "x"), ("c", "z")], &[Some(3.0)]),
                track(&[("a", "1"), ("b", "y"), ("c", "z")], &[Some(2.0)]),
            ],
        ),
        (
            "- on (a) group_right",
            vec![track(&[("a", "1")], &[Some(10.0)])],
            vec![
                track(&[("a", "1"), ("b", "x")], &[Some(3.0)]),
                track(&[("a", "1"), ("b", "y")], &[Some(4.0)]),
            ],
            vec![
                track(&[("a", "1"), ("b", "x")], &[Some(7.0)]),
                track(&[("a", "1"), ("b", "y")], &[Some(6.0)]),
            ],
        ),
        (
            ">",
            vec![
                track(&[("a", "1")], &[Some(5.0)]),
                track(&[("a", "2")], &[Some(1.0)]),
            ],
            vec![
                track(&[("a", "1")], &[Some(3.0)]),
                track(&[("a", "2")], &[Some(3.0)]),
            ],
            vec![track(&[("a", "1")], &[Some(5.0)])],
        ),
        (
            "> bool",
            vec![
                track(&[("a", "1")], &[Some(5.0)]),
                track(&[("a", "2")], &[Some(1.0)]),
            ],
            vec![
                track(&[("a", "1")], &[Some(3.0)]),
                track(&[("a", "2")], &[Some(3.0)]),
            ],
            vec![
                track(&[("a", "1")], &[Some(1.0)]),
                track(&[("a", "2")], &[Some(0.0)]),
            ],
        ),
    ];
    for (op, lhs, rhs, want) in cases {
        let query = r1.replace("{OP}", op);
        assert_eq!(tracks(&query, vec![lhs, rhs]), want, "{query}");
    }

    let many = || {
        vec![
            track(&[("a", "1"), ("b", "x")], &[Some(1.0)]),
            track(&[("a", "1"), ("b", "y")], &[Some(1.0)]),
        ]
    };
    let one = || vec![track(&[("a", "1")], &[Some(1.0)])];
    for (op, lhs, rhs) in [
        ("+ on (a)", many(), one()),
        ("+ on (a)", one(), many()),
        ("+ on (a) group_left", one(), many()),
    ] {
        let query = r1.replace("{OP}", op);
        assert!(
            matches!(run(&query, vec![lhs, rhs]), Err(QueryError::BadRequest(_))),
            "{query}"
        );
    }
}

#[test]
fn set_operations() {
    let lhs = || {
        vec![
            track(&[("a", "1")], &[Some(1.0), Some(1.0)]),
            track(&[("a", "2")], &[Some(2.0), Some(2.0)]),
        ]
    };
    let rhs = || {
        vec![
            track(&[("a", "1")], &[None, Some(9.0)]),
            track(&[("a", "3")], &[Some(7.0), Some(7.0)]),
        ]
    };
    let cases = [
        ("and", vec![track(&[("a", "1")], &[None, Some(1.0)])]),
        (
            "unless",
            vec![
                track(&[("a", "1")], &[Some(1.0), None]),
                track(&[("a", "2")], &[Some(2.0), Some(2.0)]),
            ],
        ),
        (
            "or",
            [lhs(), vec![track(&[("a", "3")], &[Some(7.0), Some(7.0)])]].concat(),
        ),
        ("or on ()", lhs()),
        ("and ignoring (a)", lhs()),
    ];
    for (op, want) in cases {
        let query = format!("{R} {op} rate({{job=\"y\"}}[1m])");
        assert_eq!(tracks(&query, vec![lhs(), rhs()]), want, "{query}");
    }
}

#[test]
fn label_replace_and_literals() {
    let input = || {
        vec![
            track(&[("src", "web-1")], &[Some(1.0)]),
            track(&[("src", "db")], &[Some(2.0)]),
        ]
    };
    let query = format!(r#"label_replace({R}, "host", "$1", "src", "(.*)-\\d")"#);
    assert_eq!(
        tracks(&query, vec![input()]),
        [
            track(&[("host", "web"), ("src", "web-1")], &[Some(1.0)]),
            track(&[("src", "db")], &[Some(2.0)]),
        ]
    );
    // An empty replacement removes the label, which here makes the series collide.
    let query = format!(r#"label_replace({R}, "src", "", "src", ".*")"#);
    assert!(matches!(
        run(&query, vec![input()]),
        Err(QueryError::BadRequest(_))
    ));

    assert_eq!(
        tracks("vector(1) + vector(1)", vec![]),
        [track(&[], &[Some(2.0)])]
    );
}

#[test]
fn results() {
    let steps = Steps {
        start_ns: 10,
        step_ns: 5,
        len: 2,
    };
    let input = vec![
        track(&[("a", "2")], &[Some(2.0), None]),
        track(&[("a", "1")], &[None, Some(1.0)]),
        track(&[("a", "3")], &[None, None]),
    ];
    let labels = |a: &str| [("a".to_owned(), a.to_owned())].into();
    assert_eq!(
        into_result(Value::Vector(input.clone()), &steps, false, false, 10).unwrap(),
        QueryResult::Matrix(vec![
            Series {
                labels: labels("1"),
                points: vec![(15, 1.0)]
            },
            Series {
                labels: labels("2"),
                points: vec![(10, 2.0)]
            },
        ])
    );
    assert!(matches!(
        into_result(Value::Vector(input), &steps, false, false, 1),
        Err(QueryError::Limit(_))
    ));
    assert_eq!(
        into_result(Value::Scalar(4.0), &steps, false, false, 10).unwrap(),
        QueryResult::Matrix(vec![Series {
            labels: Labels::new(),
            points: vec![(10, 4.0), (15, 4.0)]
        }])
    );

    let instant = Steps {
        start_ns: 7,
        step_ns: 0,
        len: 1,
    };
    let input = vec![
        track(&[("a", "2")], &[Some(1.0)]),
        track(&[("a", "1")], &[Some(2.0)]),
    ];
    let order = |keep_order| match into_result(
        Value::Vector(input.clone()),
        &instant,
        true,
        keep_order,
        10,
    )
    .unwrap()
    {
        QueryResult::Vector(samples) => samples
            .into_iter()
            .map(|s| s.labels["a"].clone())
            .collect::<Vec<_>>(),
        other => panic!("{other:?}"),
    };
    assert_eq!(order(false), ["1", "2"]);
    assert_eq!(order(true), ["2", "1"]);
    assert_eq!(
        into_result(Value::Scalar(2.0), &instant, true, false, 10).unwrap(),
        QueryResult::Scalar {
            ts_ns: 7,
            value: 2.0
        }
    );
}
