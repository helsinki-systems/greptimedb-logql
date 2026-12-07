//! Pipeline tests. Expected values follow Loki's behaviour.

use super::*;
use crate::{
    engine::line::{Labels, labels},
    logql::{
        ast::{Expr, SampleExpr},
        parse, parse_log_expr,
    },
};

fn line(text: &str) -> LogLine {
    LogLine {
        line: text.to_owned(),
        ..LogLine::default()
    }
}

fn with_stream(text: &str, stream: &[(&str, &str)]) -> LogLine {
    LogLine {
        stream: labels(stream),
        ..line(text)
    }
}

/// Compiles the pipeline `stages` of a log query, e.g. `| json | x > 1`.
fn pipeline(stages: &str) -> Result<Pipeline, CompileError> {
    let query = format!("{{app=\"x\"}} {stages}");
    Pipeline::new(&parse_log_expr(&query).unwrap().pipeline)
}

fn run(stages: &str, line: &mut LogLine) -> bool {
    pipeline(stages).unwrap().process(line)
}

/// The `| unwrap …` stage, with its post filters, of `stages`.
fn parse_unwrap(stages: &str) -> Unwrap {
    let query = format!("sum_over_time({{app=\"x\"}} {stages} [1m])");
    let Ok(Expr::Sample(SampleExpr::Range(agg))) = parse(&query) else {
        panic!("not a range aggregation: {query}");
    };
    agg.unwrap.unwrap()
}

type Pairs<'a> = &'a [(&'a str, &'a str)];

/// Parsed labels without the error details, whose wording differs from Loki's.
fn parsed(line: &LogLine) -> Labels {
    line.parsed
        .iter()
        .filter(|(k, _)| k.as_str() != ERROR_DETAILS)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

#[test]
fn line_filters() {
    let cases = [
        (r#"|= "error""#, true),
        (r#"|= "warn" or "error""#, true),
        (r#"|= """#, true),
        (r#"!= "warn" or "error""#, false),
        (r#"!= "warn" or "debug""#, true),
        (r#"|~ "err(or)?""#, true),
        (r#"|~ "^error""#, false),
        (r#"!~ "^an" or "x""#, false),
        (r#"|> "<_> error <_>""#, true),
        (r#"|> "a <_> b" or "an <_>""#, true),
        (r#"|> "a <_> b" or "c <_>""#, false),
        (r#"!> "<_> error <_>""#, false),
    ];
    for (filter, want) in cases {
        assert_eq!(run(filter, &mut line("an error here")), want, "{filter}");
    }
}

#[test]
fn json_without_params() {
    // Nested objects flatten with `_`; names a stream label or structured metadata holds get
    // `_extracted`.
    let mut l = with_stream(
        r#"{"svc":"web","env":"dev","req":{"id":"r1","route":{"name":"home"}}}"#,
        &[("svc", "x"), ("req_id", "y")],
    );
    l.metadata = labels(&[("env", "m")]);
    assert!(run("| json", &mut l));
    assert_eq!(
        l.parsed,
        labels(&[
            ("svc_extracted", "web"),
            ("env_extracted", "dev"),
            ("req_id_extracted", "r1"),
            ("req_route_name", "home"),
        ])
    );

    // Numbers as written, arrays and nulls skipped, names sanitized, the first duplicate wins.
    let mut l =
        line(r#"{"n":1.50,"b":false,"a":[1],"z":null,"k-1":"x","2x":"y","s":"\"q\"","n":2}"#);
    run("| json", &mut l);
    assert_eq!(
        l.parsed,
        labels(&[
            ("n", "1.50"),
            ("b", "false"),
            ("k_1", "x"),
            ("_2x", "y"),
            ("s", "\"q\"")
        ])
    );

    // An earlier parser's label is kept.
    let mut l = line(r#"{"level":"json"}"#);
    l.parsed = labels(&[("level", "first")]);
    run("| json", &mut l);
    assert_eq!(l.parsed, labels(&[("level", "first")]));

    for bad in ["not json", "", "[1]", r#"{"a":"#] {
        let mut l = line(bad);
        assert!(run("| json", &mut l), "errors don't drop the line");
        assert_eq!(parsed(&l), labels(&[(ERROR, "JSONParserErr")]), "{bad}");
        assert!(l.parsed.contains_key(ERROR_DETAILS));
        assert_eq!(l.line, bad);
    }
}

#[test]
fn json_with_params() {
    let test_line = r#"{"svc":"web","key with space":"v1","clé ✓ 🚀":"v2","none":null,"flag":true,"env":"dev","req":{"id":"r1","route":{"name":"home", "tags": [7,8,9,"last"]}}}"#;
    let cases: &[(&str, Pairs<'_>)] = &[
        (r#"svc="svc""#, &[("svc", "web")]),
        (r#"s=`["key with space"]`"#, &[("s", "v1")]),
        (r#"u=`["clé ✓ 🚀"]`"#, &[("u", "v2")]),
        (r#"id="req.id""#, &[("id", "r1")]),
        (r#"id=`req["id"]`"#, &[("id", "r1")]),
        (r#"id=`["req"]["id"]`"#, &[("id", "r1")]),
        (r#"id=`["req"].id`"#, &[("id", "r1")]),
        (r#"tag="req.route.tags[0]""#, &[("tag", "7")]),
        (r#"tag="req.route.tags[3]""#, &[("tag", "last")]),
        (r#"empty=`req[""]`"#, &[("empty", "")]),
        (r#"tags="req.route.tags""#, &[("tags", r#"[7,8,9,"last"]"#)]),
        (
            r#"route="req.route""#,
            &[("route", r#"{"name":"home", "tags": [7,8,9,"last"]}"#)],
        ),
        (r#"missing="req.missing""#, &[("missing", "")]),
        (r#"n="none""#, &[("n", "")]),
        (r#"f="flag""#, &[("f", "true")]),
    ];
    for (params, want) in cases {
        let mut l = line(test_line);
        run(&format!("| json {params}"), &mut l);
        assert_eq!(l.parsed, labels(want), "{params}");
    }

    // A stream label keeps its name.
    let mut l = with_stream(test_line, &[("id", "x")]);
    run(r#"| json id="req.id""#, &mut l);
    assert_eq!(l.parsed, labels(&[("id_extracted", "r1")]));

    // Invalid JSON gives only the error, no empty labels.
    let mut l = line("not { json");
    run(r#"| json id="req.id""#, &mut l);
    assert_eq!(l.parsed, labels(&[(ERROR, "JSONParserErr")]));

    // The first of duplicate fields wins.
    let mut l = line(r#"{"svc":"first","svc":"second"}"#);
    run(r#"| json svc="svc""#, &mut l);
    assert_eq!(l.parsed, labels(&[("svc", "first")]));
}

#[test]
fn logfmt() {
    // With stream label foo=bar where it matters.
    let cases: &[(&str, Pairs<'_>)] = &[
        ("k====v=w", &[]),
        ("a=x b=\u{fffd}y", &[("a", "x"), ("b", " y")]),
        ("flag k=v", &[("k", "v")]),
        (
            r#"msg="line1\nline2\tend""#,
            &[("msg", "line1\nline2\tend")],
        ),
        (r#"msg="a b\\c d""#, &[("msg", r"a b\c d")]),
        (r#"msg="first value" msg=2s"#, &[("msg", "first value")]),
        (
            r#"foo="x y" took=2s"#,
            &[("foo_extracted", "x y"), ("took", "2s")],
        ),
        (
            r#"foo="x y" a.b=2s some-key=z"#,
            &[("foo_extracted", "x y"), ("a_b", "2s"), ("some_key", "z")],
        ),
    ];
    for (text, want) in cases {
        let mut l = with_stream(text, &[("foo", "bar")]);
        run("| logfmt", &mut l);
        assert_eq!(l.parsed, labels(want), "{text}");
    }

    // --strict stops at the first error and reports it.
    let mut l = line("a=1 key====v=w b=2");
    run("| logfmt --strict", &mut l);
    assert_eq!(
        l.parsed,
        labels(&[
            ("a", "1"),
            (ERROR, "LogfmtParserErr"),
            (
                ERROR_DETAILS,
                "logfmt syntax error at pos 9 : unexpected '='"
            ),
        ])
    );

    let mut l = line("a= b");
    run("| logfmt --keep-empty", &mut l);
    assert_eq!(l.parsed, labels(&[("a", ""), ("b", "")]));

    // With params only the requested keys come out, renamed, and empty when missing.
    let mut l = with_stream("level=info msg=hi took=5ms", &[("msg", "x")]);
    run(r#"| logfmt lvl="level", msg, gone="nope""#, &mut l);
    assert_eq!(
        l.parsed,
        labels(&[("lvl", "info"), ("msg_extracted", "hi"), ("gone", "")])
    );
}

#[test]
fn regexp_and_pattern() {
    let cases: &[(&str, &str, Pairs<'_>, Pairs<'_>)] = &[
        ("(?P<w>one|two)x", "three", &[], &[]),
        (
            "(?P<head>.*)end",
            "first end second end",
            &[],
            &[("head", "first end second ")],
        ),
        (
            r"(?P<code>\d+)!",
            "404!",
            &[("code", "x")],
            &[("code_extracted", "404")],
        ),
        (
            r"user=(?P<user>\w+);ms=(?P<ms>\d+)(ms)?",
            "user=ann;ms=75ms",
            &[],
            &[("user", "ann"), ("ms", "75")],
        ),
        ("(?P<l>a)|(?P<r>b)", "b", &[], &[("l", ""), ("r", "b")]),
    ];
    for (pattern, text, stream, want) in cases {
        let mut l = with_stream(text, stream);
        run(&format!("| regexp `{pattern}`"), &mut l);
        assert_eq!(l.parsed, labels(want), "{pattern}");
    }

    let mut l = with_stream(
        r#"level=info ts=2026-12-09T10:00:00Z caller=http.go:12 msg="GET /api/items (200) 3.5ms""#,
        &[("verb", "x")],
    );
    run(
        r#"| pattern `<_> msg="<verb> <route> (<code>) <took>"`"#,
        &mut l,
    );
    assert_eq!(
        l.parsed,
        labels(&[
            ("verb_extracted", "GET"),
            ("route", "/api/items"),
            ("code", "200"),
            ("took", "3.5ms"),
        ])
    );
}

#[test]
fn unpack() {
    // Without `_entry` nothing is unpacked; only string fields become labels.
    let cases: &[(&str, Pairs<'_>, &str)] = &[
        (
            r#"{"n":2,"app":"web","env":"dev","_entry":"hello world","obj":{"k":"v"}}"#,
            &[("app_extracted", "web"), ("env", "dev")],
            "hello world",
        ),
        (
            r#"{"n":2,"app":"web","env":"dev","obj":{"k":"v"}}"#,
            &[],
            r#"{"n":2,"app":"web","env":"dev","obj":{"k":"v"}}"#,
        ),
        ("", &[], ""),
        (
            r#"[1,"a"]"#,
            &[
                (ERROR, "JSONParserErr"),
                (ERROR_DETAILS, "expecting json object(6), but it is not"),
            ],
            r#"[1,"a"]"#,
        ),
    ];
    for (text, want, want_line) in cases {
        let mut l = with_stream(text, &[("app", "bar")]);
        run("| unpack", &mut l);
        assert_eq!(
            (&l.parsed, l.line.as_str()),
            (&labels(want), *want_line),
            "{text}"
        );
    }
}

#[test]
fn numeric_label_filters() {
    let parsed_labels: Labels = labels(&[
        ("status", "502"),
        ("took", "1.5s"),
        ("size", "2KB"),
        ("bad", "abc"),
    ]);
    // (filter, passes, error)
    let cases = [
        ("status >= 500", true, None),
        ("status < 500", false, None),
        ("status != 502", false, None),
        ("missing == 0", false, None),
        ("took > 1s", true, None),
        ("took == 1.5s", true, None),
        ("took < 1.5s", false, None),
        ("size > 1999B", true, None),
        ("size == 2KiB", false, None),
        // In Loki a value that doesn't convert sets the error and the line passes.
        ("bad > 1", true, Some("LabelFilterErr")),
        ("status > 0s", true, Some("LabelFilterErr")),
        ("status < 500 and bad > 1", false, Some("LabelFilterErr")),
        ("status >= 500 or bad > 1", true, None),
    ];
    for (filter, pass, err) in cases {
        let mut l = LogLine {
            parsed: parsed_labels.clone(),
            ..line("x")
        };
        assert_eq!(run(&format!("| {filter}"), &mut l), pass, "{filter}");
        assert_eq!(l.parsed.get(ERROR).map(String::as_str), err, "{filter}");
    }

    // A later `__error__=""` drops the errored line; the first error is kept.
    let mut l = LogLine {
        parsed: labels(&[("bad", "abc"), (ERROR, "JSONParserErr")]),
        ..line("x")
    };
    assert!(!run(r#"| bad > 1 | __error__="""#, &mut l));
    assert_eq!(
        l.parsed.get(ERROR).map(String::as_str),
        Some("JSONParserErr")
    );
}

#[test]
fn string_label_filters() {
    let mut l = LogLine {
        stream: labels(&[("app", "api")]),
        metadata: labels(&[("level", "warn")]),
        parsed: labels(&[("level", "error"), ("msg", "a\nb")]),
        ..line("x")
    };
    let cases = [
        (r#"level="error""#, true),
        (r#"app=~"ap""#, false),
        (r#"app=~"ap.|web""#, true),
        (r#"app!~"web""#, true),
        // `.` matches newlines, like in Loki and the SQL pushdown
        (r#"msg=~"a.b""#, true),
        (r#"missing="""#, true),
        (r#"missing!="""#, false),
        (r#"__error__="""#, true),
    ];
    for (filter, want) in cases {
        assert_eq!(run(&format!("| {filter}"), &mut l), want, "{filter}");
    }
}

#[test]
fn line_format() {
    let mut l = LogLine {
        ts_ns: 1_796_817_600_000_000_000,
        parsed: labels(&[("user", "ann")]),
        ..line("orig")
    };
    assert!(run(
        r#"| line_format `{{.user}} {{ __line__ }} {{ __timestamp__ | date "2006-01-02" }}`"#,
        &mut l
    ));
    assert_eq!(l.line, "ann orig 2026-12-09");

    // A failing template keeps the line and sets the error.
    let mut l = line("orig");
    run("| line_format `{{ div 1 0 }}`", &mut l);
    assert_eq!(
        (l.line.as_str(), l.parsed.get(ERROR).map(String::as_str)),
        ("orig", Some("TemplateFormatErr"))
    );
}

#[test]
fn label_format() {
    // Starting labels: app=api (stream), level=warn (metadata), user=ann, role=admin (parsed).
    let cases: &[(&str, Pairs<'_>)] = &[
        (
            "role=user",
            &[("app", "api"), ("level", "warn"), ("role", "ann")],
        ),
        (
            "user=`{{.user}} as {{.role}}`",
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann as admin"),
                ("role", "admin"),
            ],
        ),
        (
            "who=`{{.user}} as {{.role}}`, role=user",
            &[
                ("app", "api"),
                ("level", "warn"),
                ("who", "ann as admin"),
                ("role", "ann"),
            ],
        ),
        // Templates see the labels from before the stage's first template.
        (
            "role=`x`, who=`{{.role}}`",
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann"),
                ("role", "x"),
                ("who", "admin"),
            ],
        ),
        (
            r#"who=`{{.user | default "-" }} and {{.nope | default "-"}}`"#,
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann"),
                ("role", "admin"),
                ("who", "ann and -"),
            ],
        ),
        (
            "svc=app, lvl=level",
            &[
                ("user", "ann"),
                ("role", "admin"),
                ("svc", "api"),
                ("lvl", "warn"),
            ],
        ),
    ];
    for (ops, want) in cases {
        let mut l = LogLine {
            stream: labels(&[("app", "api")]),
            metadata: labels(&[("level", "warn")]),
            parsed: labels(&[("user", "ann"), ("role", "admin")]),
            ..line("x")
        };
        run(&format!("| label_format {ops}"), &mut l);
        assert_eq!(l.all_labels(), labels(want), "{ops}");
    }

    for bad in [
        r#"a=b, a="x""#,
        r#"__error__="x""#,
        "a=`{{ range . }}{{ end }}`",
    ] {
        assert!(pipeline(&format!("| label_format {bad}")).is_err(), "{bad}");
    }
}

#[test]
fn drop_and_keep() {
    let fresh = || LogLine {
        stream: labels(&[("app", "api"), ("env", "prod")]),
        metadata: labels(&[("trace", "t1")]),
        parsed: labels(&[
            ("level", "debug"),
            ("msg", "hi"),
            (ERROR, "JSONParserErr"),
            (ERROR_DETAILS, "d"),
        ]),
        ..line("x")
    };
    let cases: &[(&str, &[&str])] = &[
        (
            "| drop env, trace, msg",
            &["app", "level", ERROR, ERROR_DETAILS],
        ),
        (
            r#"| drop level="info", app="api""#,
            &["env", "trace", "level", "msg", ERROR, ERROR_DETAILS],
        ),
        (
            "| drop __error__",
            &["app", "env", "trace", "level", "msg", ERROR_DETAILS],
        ),
        (
            r#"| keep app, trace, level="info""#,
            &["app", "trace", ERROR, ERROR_DETAILS],
        ),
        (r#"| keep level="debug""#, &["level", ERROR, ERROR_DETAILS]),
    ];
    for (stage, want) in cases {
        let mut l = fresh();
        run(stage, &mut l);
        let mut got: Vec<_> = l.all_labels().into_keys().collect();
        let mut want: Vec<_> = want.iter().map(|s| (*s).to_owned()).collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "{stage}");
    }

    // Drilldown's `| drop __error__, __error_details__` lets errored lines pass `__error__=""`.
    let mut l = line("not json");
    assert!(run(
        r#"| json | drop __error__, __error_details__ | __error__="""#,
        &mut l
    ));
    assert!(l.parsed.is_empty());
}

#[test]
fn decolorize() {
    let mut l = line("\u{1b}[31mred\u{1b}[0m plain \u{1b}[1;32mbold\u{1b}[m");
    run("| decolorize", &mut l);
    assert_eq!(l.line, "red plain bold");
}

#[test]
fn unwrap() {
    let l = LogLine {
        parsed: labels(&[
            ("n", "1.5"),
            ("took", "250ms"),
            ("size", "1.5 KiB"),
            ("bad", "x"),
            ("empty", ""),
        ]),
        ..line("x")
    };
    let cases = [
        ("| unwrap n", Some(Ok(1.5))),
        ("| unwrap duration(took)", Some(Ok(0.25))),
        ("| unwrap bytes(size)", Some(Ok(1536.0))),
        ("| unwrap empty", None),
        ("| unwrap missing", None),
    ];
    for (stage, want) in cases {
        assert_eq!(unwrap_value(&l, &parse_unwrap(stage)), want, "{stage}");
    }
    assert!(matches!(
        unwrap_value(&l, &parse_unwrap("| unwrap bad")),
        Some(Err(_))
    ));

    // A conversion error becomes 0 with an error that `__error__=""` drops.
    let unwrapper = |stages| Unwrapper::new(&parse_unwrap(stages)).unwrap();
    let u = unwrapper(r#"| unwrap bad | __error__="""#);
    assert_eq!(u.process(&mut l.clone()), None);
    let mut errored = l.clone();
    assert_eq!(unwrapper("| unwrap bad").process(&mut errored), Some(0.0));
    assert_eq!(
        errored.parsed.get(ERROR).map(String::as_str),
        Some("SampleExtractionErr")
    );
    let u = unwrapper(r#"| unwrap n | __error__="""#);
    assert_eq!(u.process(&mut l.clone()), Some(1.5));
}

#[test]
fn compile_errors() {
    for bad in [
        r#"|~ "(""#,
        r#"|> "<a> x""#,
        r#"| regexp "(a)(b)""#,
        r#"| regexp "(?P<a""#,
        r#"| pattern "<_> foo""#,
        r#"| json a="b-c""#,
        r#"| a=~"[""#,
        "| line_format `{{ with .a }}x{{ end }}`",
        r#"| drop a!~"(""#,
    ] {
        assert!(pipeline(bad).is_err(), "{bad}");
    }
}
