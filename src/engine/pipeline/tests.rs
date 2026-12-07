//! Pipeline tests. Expected values follow Loki's behaviour.

use std::time::Duration;

use super::*;
use crate::engine::line::Labels;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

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

fn run(stages: &[Stage], line: &mut LogLine) -> bool {
    Pipeline::new(stages).unwrap().process(line)
}

fn matcher(name: &str, op: MatchOp, value: &str) -> Matcher {
    Matcher {
        name: name.to_owned(),
        op,
        value: value.to_owned(),
    }
}

fn params(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

const ERR_LABELS: [&str; 2] = [ERROR, ERROR_DETAILS];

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
    use LineFilterOp::{Contains, Match, NotContains, NotMatch, NotPattern, Pattern};
    let f = |op, values: &[&str]| Stage::LineFilter {
        op,
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    };
    let cases = [
        (f(Contains, &["error"]), "an error here", true),
        (f(Contains, &["warn", "error"]), "an error here", true),
        (f(Contains, &[""]), "anything", true),
        (f(NotContains, &["warn", "error"]), "an error here", false),
        (f(NotContains, &["warn", "debug"]), "an error here", true),
        (f(Match, &["err(or)?"]), "an error here", true),
        (f(Match, &["^error"]), "an error here", false),
        (f(NotMatch, &["^an", "x"]), "an error here", false),
        (f(Pattern, &["<_> error <_>"]), "an error here", true),
        (f(Pattern, &["a <_> b", "an <_>"]), "an error here", true),
        (f(Pattern, &["a <_> b", "c <_>"]), "an error here", false),
        (f(NotPattern, &["<_> error <_>"]), "an error here", false),
    ];
    for (stage, text, want) in cases {
        assert_eq!(
            run(std::slice::from_ref(&stage), &mut line(text)),
            want,
            "{stage:?}"
        );
    }
}

#[test]
fn json_without_params() {
    let json = || Stage::Parser(Parser::Json(Vec::new()));
    // Nested objects flatten with `_`; names a stream label or structured metadata holds get
    // `_extracted`.
    let mut l = with_stream(
        r#"{"svc":"web","env":"dev","req":{"id":"r1","route":{"name":"home"}}}"#,
        &[("svc", "x"), ("req_id", "y")],
    );
    l.metadata = labels(&[("env", "m")]);
    assert!(run(&[json()], &mut l));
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
    run(&[json()], &mut l);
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
    run(&[json()], &mut l);
    assert_eq!(l.parsed, labels(&[("level", "first")]));

    for bad in ["not json", "", "[1]", r#"{"a":"#] {
        let mut l = line(bad);
        assert!(run(&[json()], &mut l), "errors don't drop the line");
        assert_eq!(parsed(&l), labels(&[(ERROR, "JSONParserErr")]), "{bad}");
        assert!(l.parsed.contains_key(ERROR_DETAILS));
        assert_eq!(l.line, bad);
    }
}

#[test]
fn json_with_params() {
    let test_line = r#"{"svc":"web","key with space":"v1","clé ✓ 🚀":"v2","none":null,"flag":true,"env":"dev","req":{"id":"r1","route":{"name":"home", "tags": [7,8,9,"last"]}}}"#;
    let cases: &[(&str, &str, Pairs<'_>)] = &[
        ("svc", "svc", &[("svc", "web")]),
        ("s", r#"["key with space"]"#, &[("s", "v1")]),
        ("u", r#"["clé ✓ 🚀"]"#, &[("u", "v2")]),
        ("id", "req.id", &[("id", "r1")]),
        ("id", r#"req["id"]"#, &[("id", "r1")]),
        ("id", r#"["req"]["id"]"#, &[("id", "r1")]),
        ("id", r#"["req"].id"#, &[("id", "r1")]),
        ("tag", "req.route.tags[0]", &[("tag", "7")]),
        ("tag", "req.route.tags[3]", &[("tag", "last")]),
        ("empty", r#"req[""]"#, &[("empty", "")]),
        ("tags", "req.route.tags", &[("tags", r#"[7,8,9,"last"]"#)]),
        (
            "route",
            "req.route",
            &[("route", r#"{"name":"home", "tags": [7,8,9,"last"]}"#)],
        ),
        ("missing", "req.missing", &[("missing", "")]),
        ("n", "none", &[("n", "")]),
        ("f", "flag", &[("f", "true")]),
    ];
    for (label, path, want) in cases {
        let mut l = line(test_line);
        run(
            &[Stage::Parser(Parser::Json(params(&[(label, path)])))],
            &mut l,
        );
        assert_eq!(l.parsed, labels(want), "{path}");
    }

    // A stream label keeps its name.
    let stage = Stage::Parser(Parser::Json(params(&[("id", "req.id")])));
    let mut l = with_stream(test_line, &[("id", "x")]);
    run(std::slice::from_ref(&stage), &mut l);
    assert_eq!(l.parsed, labels(&[("id_extracted", "r1")]));

    // Invalid JSON gives only the error, no empty labels.
    let mut l = line("not { json");
    run(std::slice::from_ref(&stage), &mut l);
    assert_eq!(l.parsed, labels(&[(ERROR, "JSONParserErr")]));

    // The first of duplicate fields wins.
    let mut l = line(r#"{"svc":"first","svc":"second"}"#);
    run(
        &[Stage::Parser(Parser::Json(params(&[("svc", "svc")])))],
        &mut l,
    );
    assert_eq!(l.parsed, labels(&[("svc", "first")]));
}

#[test]
fn logfmt() {
    let logfmt = |strict, keep_empty, p: &[(&str, &str)]| {
        Stage::Parser(Parser::Logfmt {
            strict,
            keep_empty,
            params: params(p),
        })
    };
    // With stream label foo=bar where it matters.
    let cases: &[(&str, &[(&str, &str)])] = &[
        ("k====v=w", &[]),
        ("a=x b=\u{fffd}y", &[("a", "x"), ("b", " y")]),
        ("flag k=v", &[("k", "v")]),
        (r#"msg="line1\nline2\tend""#, &[("msg", "line1\nline2\tend")]),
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
        run(&[logfmt(false, false, &[])], &mut l);
        assert_eq!(l.parsed, labels(want), "{text}");
    }

    // --strict stops at the first error and reports it.
    let mut l = line("a=1 key====v=w b=2");
    run(&[logfmt(true, false, &[])], &mut l);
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
    run(&[logfmt(false, true, &[])], &mut l);
    assert_eq!(l.parsed, labels(&[("a", ""), ("b", "")]));

    // Params: only the requested keys, renamed, and empty when missing.
    let mut l = with_stream("level=info msg=hi took=5ms", &[("msg", "x")]);
    run(
        &[logfmt(
            false,
            false,
            &[("lvl", "level"), ("msg", "msg"), ("gone", "nope")],
        )],
        &mut l,
    );
    assert_eq!(
        l.parsed,
        labels(&[("lvl", "info"), ("msg_extracted", "hi"), ("gone", "")])
    );
}

#[test]
fn regexp_and_pattern() {
    let re = |r: &str| Stage::Parser(Parser::Regexp(r.to_owned()));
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
        run(&[re(pattern)], &mut l);
        assert_eq!(l.parsed, labels(want), "{pattern}");
    }

    let mut l = with_stream(
        r#"level=info ts=2026-12-09T10:00:00Z caller=http.go:12 msg="GET /api/items (200) 3.5ms""#,
        &[("verb", "x")],
    );
    run(
        &[Stage::Parser(Parser::Pattern(
            r#"<_> msg="<verb> <route> (<code>) <took>""#.to_owned(),
        ))],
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
        run(&[Stage::Parser(Parser::Unpack)], &mut l);
        assert_eq!(
            (&l.parsed, l.line.as_str()),
            (&labels(want), *want_line),
            "{text}"
        );
    }
}

#[test]
fn numeric_label_filters() {
    use CmpOp::{Eq, Ge, Gt, Lt, Neq};
    let num = |name: &str, op, value| LabelFilter::Number {
        name: name.to_owned(),
        op,
        value,
    };
    let dur = |op, secs| LabelFilter::Duration {
        name: "took".to_owned(),
        op,
        value: Duration::from_secs_f64(secs),
    };
    let bytes = |op, value| LabelFilter::Bytes {
        name: "size".to_owned(),
        op,
        value,
    };
    let parsed_labels = labels(&[
        ("status", "502"),
        ("took", "1.5s"),
        ("size", "2KB"),
        ("bad", "abc"),
    ]);
    // (filter, passes, error)
    let cases = [
        (num("status", Ge, 500.0), true, None),
        (num("status", Lt, 500.0), false, None),
        (num("status", Neq, 502.0), false, None),
        (num("missing", Eq, 0.0), false, None),
        (dur(Gt, 1.0), true, None),
        (dur(Eq, 1.5), true, None),
        (dur(Lt, 1.5), false, None),
        (bytes(Gt, 1999), true, None),
        (bytes(Eq, 2048), false, None),
        // Loki: a value that doesn't convert sets the error and the line passes.
        (num("bad", Gt, 1.0), true, Some("LabelFilterErr")),
        (
            LabelFilter::Duration {
                name: "status".to_owned(),
                op: Gt,
                value: Duration::ZERO,
            },
            true,
            Some("LabelFilterErr"),
        ),
        (
            LabelFilter::And(
                Box::new(num("status", Lt, 500.0)),
                Box::new(num("bad", Gt, 1.0)),
            ),
            false,
            Some("LabelFilterErr"),
        ),
        (
            LabelFilter::Or(
                Box::new(num("status", Ge, 500.0)),
                Box::new(num("bad", Gt, 1.0)),
            ),
            true,
            None,
        ),
    ];
    for (filter, pass, err) in cases {
        let mut l = LogLine {
            parsed: parsed_labels.clone(),
            ..line("x")
        };
        assert_eq!(
            run(&[Stage::LabelFilter(filter.clone())], &mut l),
            pass,
            "{filter:?}"
        );
        assert_eq!(l.parsed.get(ERROR).map(String::as_str), err, "{filter:?}");
    }

    // A later `__error__=""` drops the errored line; the first error is kept.
    let mut l = LogLine {
        parsed: labels(&[("bad", "abc"), (ERROR, "JSONParserErr")]),
        ..line("x")
    };
    let stages = [
        Stage::LabelFilter(num("bad", Gt, 1.0)),
        Stage::LabelFilter(LabelFilter::Matcher(matcher(ERROR, MatchOp::Eq, ""))),
    ];
    assert!(!run(&stages, &mut l));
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
        (matcher("level", MatchOp::Eq, "error"), true),
        (matcher("app", MatchOp::Re, "ap"), false),
        (matcher("app", MatchOp::Re, "ap.|web"), true),
        (matcher("app", MatchOp::Nre, "web"), true),
        // `.` matches newlines, like in Loki and the SQL pushdown
        (matcher("msg", MatchOp::Re, "a.b"), true),
        (matcher("missing", MatchOp::Eq, ""), true),
        (matcher("missing", MatchOp::Neq, ""), false),
        (matcher(ERROR, MatchOp::Eq, ""), true),
    ];
    for (m, want) in cases {
        assert_eq!(
            run(
                &[Stage::LabelFilter(LabelFilter::Matcher(m.clone()))],
                &mut l
            ),
            want,
            "{m:?}"
        );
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
        &[Stage::LineFormat(
            "{{.user}} {{ __line__ }} {{ __timestamp__ | date \"2006-01-02\" }}".to_owned()
        )],
        &mut l
    ));
    assert_eq!(l.line, "ann orig 2026-12-09");

    // A failing template keeps the line and sets the error.
    let mut l = line("orig");
    run(&[Stage::LineFormat("{{ div 1 0 }}".to_owned())], &mut l);
    assert_eq!(
        (l.line.as_str(), l.parsed.get(ERROR).map(String::as_str)),
        ("orig", Some("TemplateFormatErr"))
    );
}

#[test]
fn label_format() {
    let rename = |dst: &str, src: &str| LabelFormatOp::Rename {
        dst: dst.to_owned(),
        src: src.to_owned(),
    };
    let tmpl = |dst: &str, t: &str| LabelFormatOp::Template {
        dst: dst.to_owned(),
        template: t.to_owned(),
    };
    // Starting labels: app=api (stream), level=warn (metadata), user=ann, role=admin (parsed).
    let cases: Vec<(Vec<LabelFormatOp>, Pairs<'_>)> = vec![
        (
            vec![rename("role", "user")],
            &[("app", "api"), ("level", "warn"), ("role", "ann")],
        ),
        (
            vec![tmpl("user", "{{.user}} as {{.role}}")],
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann as admin"),
                ("role", "admin"),
            ],
        ),
        (
            vec![tmpl("who", "{{.user}} as {{.role}}"), rename("role", "user")],
            &[
                ("app", "api"),
                ("level", "warn"),
                ("who", "ann as admin"),
                ("role", "ann"),
            ],
        ),
        // Templates see the labels from before the stage's first template.
        (
            vec![tmpl("role", "x"), tmpl("who", "{{.role}}")],
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann"),
                ("role", "x"),
                ("who", "admin"),
            ],
        ),
        (
            vec![tmpl(
                "who",
                r#"{{.user | default "-" }} and {{.nope | default "-"}}"#,
            )],
            &[
                ("app", "api"),
                ("level", "warn"),
                ("user", "ann"),
                ("role", "admin"),
                ("who", "ann and -"),
            ],
        ),
        (
            vec![rename("svc", "app"), rename("lvl", "level")],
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
        run(&[Stage::LabelFormat(ops.clone())], &mut l);
        assert_eq!(l.all_labels(), labels(want), "{ops:?}");
    }

    for bad in [
        vec![rename("a", "b"), tmpl("a", "x")],
        vec![tmpl(ERROR, "x")],
        vec![tmpl("a", "{{ range . }}{{ end }}")],
    ] {
        assert!(
            Pipeline::new(&[Stage::LabelFormat(bad.clone())]).is_err(),
            "{bad:?}"
        );
    }
}

#[test]
fn drop_and_keep() {
    let name = |n: &str| LabelSelector::Name(n.to_owned());
    let sel = |n: &str, v: &str| LabelSelector::Matcher(matcher(n, MatchOp::Eq, v));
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
    let cases: Vec<(Stage, Vec<&str>)> = vec![
        (
            Stage::Drop(vec![name("env"), name("trace"), name("msg")]),
            vec!["app", "level", ERROR, ERROR_DETAILS],
        ),
        (
            Stage::Drop(vec![sel("level", "info"), sel("app", "api")]),
            vec!["env", "trace", "level", "msg", ERROR, ERROR_DETAILS],
        ),
        (
            Stage::Drop(vec![name(ERROR)]),
            vec!["app", "env", "trace", "level", "msg", ERROR_DETAILS],
        ),
        (
            Stage::Keep(vec![name("app"), name("trace"), sel("level", "info")]),
            vec!["app", "trace", ERROR, ERROR_DETAILS],
        ),
        (
            Stage::Keep(vec![sel("level", "debug")]),
            vec!["level", ERROR, ERROR_DETAILS],
        ),
    ];
    for (stage, want) in cases {
        let mut l = fresh();
        run(std::slice::from_ref(&stage), &mut l);
        let mut got: Vec<_> = l.all_labels().into_keys().collect();
        let mut want: Vec<_> = want.iter().map(|s| (*s).to_owned()).collect();
        got.sort();
        want.sort();
        assert_eq!(got, want, "{stage:?}");
    }

    // Drilldown's `| drop __error__, __error_details__` lets errored lines pass `__error__=""`.
    let mut l = line("not json");
    let stages = [
        Stage::Parser(Parser::Json(Vec::new())),
        Stage::Drop(ERR_LABELS.iter().map(|n| name(n)).collect()),
        Stage::LabelFilter(LabelFilter::Matcher(matcher(ERROR, MatchOp::Eq, ""))),
    ];
    assert!(run(&stages, &mut l));
    assert!(l.parsed.is_empty());
}

#[test]
fn decolorize() {
    let mut l = line("\u{1b}[31mred\u{1b}[0m plain \u{1b}[1;32mbold\u{1b}[m");
    run(&[Stage::Decolorize], &mut l);
    assert_eq!(l.line, "red plain bold");
}

#[test]
fn unwrap() {
    let unwrap = |label: &str, conversion, post_filters| Unwrap {
        label: label.to_owned(),
        conversion,
        post_filters,
    };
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
        (unwrap("n", UnwrapConversion::None, vec![]), Some(Ok(1.5))),
        (
            unwrap("took", UnwrapConversion::Duration, vec![]),
            Some(Ok(0.25)),
        ),
        (
            unwrap("size", UnwrapConversion::Bytes, vec![]),
            Some(Ok(1536.0)),
        ),
        (unwrap("empty", UnwrapConversion::None, vec![]), None),
        (unwrap("missing", UnwrapConversion::None, vec![]), None),
    ];
    for (u, want) in cases {
        assert_eq!(unwrap_value(&l, &u), want, "{u:?}");
    }
    assert!(matches!(
        unwrap_value(&l, &unwrap("bad", UnwrapConversion::None, vec![])),
        Some(Err(_))
    ));

    // A conversion error becomes 0 with an error that `__error__=""` drops.
    let drop_errors = vec![LabelFilter::Matcher(matcher(ERROR, MatchOp::Eq, ""))];
    let u = Unwrapper::new(&unwrap("bad", UnwrapConversion::None, drop_errors.clone())).unwrap();
    assert_eq!(u.process(&mut l.clone()), None);
    let u = Unwrapper::new(&unwrap("bad", UnwrapConversion::None, vec![])).unwrap();
    let mut errored = l.clone();
    assert_eq!(u.process(&mut errored), Some(0.0));
    assert_eq!(
        errored.parsed.get(ERROR).map(String::as_str),
        Some("SampleExtractionErr")
    );
    let u = Unwrapper::new(&unwrap("n", UnwrapConversion::None, drop_errors)).unwrap();
    assert_eq!(u.process(&mut l.clone()), Some(1.5));
}

#[test]
fn compile_errors() {
    let bad = [
        Stage::LineFilter {
            op: LineFilterOp::Match,
            values: vec!["(".to_owned()],
        },
        Stage::LineFilter {
            op: LineFilterOp::Pattern,
            values: vec!["<a> x".to_owned()],
        },
        Stage::Parser(Parser::Regexp("(a)(b)".to_owned())),
        Stage::Parser(Parser::Regexp("(?P<a".to_owned())),
        Stage::Parser(Parser::Pattern("<_> foo".to_owned())),
        Stage::Parser(Parser::Json(params(&[("a", "b-c")]))),
        Stage::LabelFilter(LabelFilter::Matcher(matcher("a", MatchOp::Re, "["))),
        Stage::LineFormat("{{ with .a }}x{{ end }}".to_owned()),
        Stage::Drop(vec![LabelSelector::Matcher(matcher(
            "a",
            MatchOp::Nre,
            "(",
        ))]),
    ];
    for stage in bad {
        assert!(
            Pipeline::new(std::slice::from_ref(&stage)).is_err(),
            "{stage:?}"
        );
    }
}
