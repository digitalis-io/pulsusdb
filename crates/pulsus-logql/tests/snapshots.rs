//! `assert_eq!` snapshots of `{:#?}` Debug output over every M1 query
//! shape (docs/features.md §2), plus the `Display`-round-trip oracle:
//! `parse(ast.to_string()) == ast` (task-manager resolution #1). Derived
//! `Debug` is the snapshot mechanism — no `insta` (lean-deps ethos).

use pulsus_logql::parse;

/// Asserts `parse(query)` succeeds and its pretty Debug form matches
/// `expected`, then re-parses `Display`'d output and checks it produces
/// an equal AST — the round-trip fuzz oracle.
fn assert_snapshot(query: &str, expected: &str) {
    let expr = parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
    let actual = format!("{expr:#?}");
    assert_eq!(actual.trim(), expected.trim(), "query: {query}");

    let rendered = expr.to_string();
    let reparsed = parse(&rendered)
        .unwrap_or_else(|e| panic!("expected the rendered form {rendered:?} to reparse, got {e}"));
    assert_eq!(
        reparsed, expr,
        "round-trip mismatch: {query:?} -> {rendered:?}"
    );
}

#[test]
fn a_selector_with_a_single_equality_matcher() {
    assert_snapshot(
        r#"{app="x"}"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [],
    },
)
"#,
    );
}

#[test]
fn a_selector_with_every_matcher_operator() {
    assert_snapshot(
        r#"{app="x", env!="prod", host=~"web.*", host!~"db.*"}"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
                Matcher {
                    name: "env",
                    op: Neq,
                    value: "prod",
                },
                Matcher {
                    name: "host",
                    op: Re,
                    value: "web.*",
                },
                Matcher {
                    name: "host",
                    op: Nre,
                    value: "db.*",
                },
            ],
        },
        pipeline: [],
    },
)
"#,
    );
}

#[test]
fn a_positive_contains_line_filter() {
    assert_snapshot(
        r#"{app="x"} |= "err""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: Contains,
                    head: Text(
                        "err",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_negative_line_filter_with_no_leading_pipe() {
    // Review-cycle-mandated case: `!=` at stage position, no leading `|`.
    assert_snapshot(
        r#"{app="x"} != "err""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: NotContains,
                    head: Text(
                        "err",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_negative_regex_line_filter_with_no_leading_pipe() {
    assert_snapshot(
        r#"{app="x"} !~ "e.*r""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: NotRegex,
                    head: Text(
                        "e.*r",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_chained_mix_of_all_four_line_filter_operators() {
    assert_snapshot(
        r#"{app="x"} |= "a" != "b" |~ "c" !~ "d""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: Contains,
                    head: Text(
                        "a",
                    ),
                    or_matches: [],
                },
            ),
            LineFilter(
                LineFilter {
                    op: NotContains,
                    head: Text(
                        "b",
                    ),
                    or_matches: [],
                },
            ),
            LineFilter(
                LineFilter {
                    op: Regex,
                    head: Text(
                        "c",
                    ),
                    or_matches: [],
                },
            ),
            LineFilter(
                LineFilter {
                    op: NotRegex,
                    head: Text(
                        "d",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn an_ip_line_filter_head() {
    assert_snapshot(
        r#"{app="x"} |= ip("10.0.0.0/8")"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: Contains,
                    head: Ip(
                        "10.0.0.0/8",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_negative_ip_line_filter() {
    assert_snapshot(
        r#"{app="x"} != ip("10.0.0.0/8")"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: NotContains,
                    head: Ip(
                        "10.0.0.0/8",
                    ),
                    or_matches: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn an_or_line_filter_of_two_literals() {
    assert_snapshot(
        r#"{app="x"} |= "a" or "b""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: Contains,
                    head: Text(
                        "a",
                    ),
                    or_matches: [
                        Text(
                            "b",
                        ),
                    ],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_mixed_or_line_filter_of_a_literal_and_an_ip() {
    assert_snapshot(
        r#"{app="x"} |= "a" or ip("10.0.0.0/8")"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LineFilter(
                LineFilter {
                    op: Contains,
                    head: Text(
                        "a",
                    ),
                    or_matches: [
                        Ip(
                            "10.0.0.0/8",
                        ),
                    ],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn an_ip_label_filter() {
    assert_snapshot(
        r#"{app="x"} | addr = ip("10.0.0.0/8")"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LabelFilter(
                Ip {
                    name: "addr",
                    value: "10.0.0.0/8",
                    negated: false,
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_negated_ip_label_filter() {
    assert_snapshot(
        r#"{app="x"} | addr != ip("10.0.0.0/8")"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            LabelFilter(
                Ip {
                    name: "addr",
                    value: "10.0.0.0/8",
                    negated: true,
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn matcher_context_neq_and_filter_context_neq_in_one_query() {
    // Disambiguation, both directions, in a single parse: `!=` inside
    // `{...}` is a MatchOp; `!=` after the selector is a LineFilterOp.
    let expr = parse(r#"{app="x", env!="prod"} != "err""#).unwrap();
    let pulsus_logql::Expr::Log(log) = &expr else {
        panic!("expected a log expr");
    };
    assert_eq!(log.selector.matchers[1].op, pulsus_logql::MatchOp::Neq);
    assert_eq!(log.pipeline.len(), 1);
    let pulsus_logql::Stage::LineFilter(lf) = &log.pipeline[0] else {
        panic!("expected a line filter stage");
    };
    assert_eq!(lf.op, pulsus_logql::LineFilterOp::NotContains);
}

#[test]
fn rate_over_a_selector() {
    assert_snapshot(
        r#"rate({app="x"}[5m])"#,
        r#"
Metric(
    Range {
        op: Rate,
        range: LogRange {
            selector: LogExpr {
                selector: StreamSelector {
                    matchers: [
                        Matcher {
                            name: "app",
                            op: Eq,
                            value: "x",
                        },
                    ],
                },
                pipeline: [],
            },
            range: Duration(
                300000000000,
            ),
            unwrap: None,
            offset_ns: None,
        },
        param: None,
        grouping: None,
    },
)
"#,
    );
}

#[test]
fn count_over_time_over_a_selector() {
    assert_snapshot(
        r#"count_over_time({app="x"}[5m])"#,
        r#"
Metric(
    Range {
        op: CountOverTime,
        range: LogRange {
            selector: LogExpr {
                selector: StreamSelector {
                    matchers: [
                        Matcher {
                            name: "app",
                            op: Eq,
                            value: "x",
                        },
                    ],
                },
                pipeline: [],
            },
            range: Duration(
                300000000000,
            ),
            unwrap: None,
            offset_ns: None,
        },
        param: None,
        grouping: None,
    },
)
"#,
    );
}

#[test]
fn bytes_rate_over_a_selector() {
    assert_snapshot(
        r#"bytes_rate({app="x"}[5m])"#,
        r#"
Metric(
    Range {
        op: BytesRate,
        range: LogRange {
            selector: LogExpr {
                selector: StreamSelector {
                    matchers: [
                        Matcher {
                            name: "app",
                            op: Eq,
                            value: "x",
                        },
                    ],
                },
                pipeline: [],
            },
            range: Duration(
                300000000000,
            ),
            unwrap: None,
            offset_ns: None,
        },
        param: None,
        grouping: None,
    },
)
"#,
    );
}

#[test]
fn bytes_over_time_over_a_selector() {
    assert_snapshot(
        r#"bytes_over_time({app="x"}[5m])"#,
        r#"
Metric(
    Range {
        op: BytesOverTime,
        range: LogRange {
            selector: LogExpr {
                selector: StreamSelector {
                    matchers: [
                        Matcher {
                            name: "app",
                            op: Eq,
                            value: "x",
                        },
                    ],
                },
                pipeline: [],
            },
            range: Duration(
                300000000000,
            ),
            unwrap: None,
            offset_ns: None,
        },
        param: None,
        grouping: None,
    },
)
"#,
    );
}

#[test]
fn a_range_agg_over_a_selector_with_line_filters() {
    assert_snapshot(
        r#"count_over_time({app="x"} |= "a" != "b" [5m])"#,
        r#"
Metric(
    Range {
        op: CountOverTime,
        range: LogRange {
            selector: LogExpr {
                selector: StreamSelector {
                    matchers: [
                        Matcher {
                            name: "app",
                            op: Eq,
                            value: "x",
                        },
                    ],
                },
                pipeline: [
                    LineFilter(
                        LineFilter {
                            op: Contains,
                            head: Text(
                                "a",
                            ),
                            or_matches: [],
                        },
                    ),
                    LineFilter(
                        LineFilter {
                            op: NotContains,
                            head: Text(
                                "b",
                            ),
                            or_matches: [],
                        },
                    ),
                ],
            },
            range: Duration(
                300000000000,
            ),
            unwrap: None,
            offset_ns: None,
        },
        param: None,
        grouping: None,
    },
)
"#,
    );
}

#[test]
fn a_compound_duration_literal() {
    let expr = parse(r#"rate({app="x"}[1h30m])"#).unwrap();
    let pulsus_logql::Expr::Metric(pulsus_logql::MetricExpr::Range { range, .. }) = &expr else {
        panic!("expected a range agg");
    };
    assert_eq!(
        range.range.as_nanos(),
        3_600_000_000_000 + 30 * 60_000_000_000
    );
}

#[test]
fn sum_with_no_grouping() {
    assert_snapshot(
        r#"sum(rate({app="x"}[5m]))"#,
        r#"
Metric(
    Vector {
        op: Sum,
        grouping: None,
        param: None,
        inner: Range {
            op: Rate,
            range: LogRange {
                selector: LogExpr {
                    selector: StreamSelector {
                        matchers: [
                            Matcher {
                                name: "app",
                                op: Eq,
                                value: "x",
                            },
                        ],
                    },
                    pipeline: [],
                },
                range: Duration(
                    300000000000,
                ),
                unwrap: None,
                offset_ns: None,
            },
            param: None,
            grouping: None,
        },
    },
)
"#,
    );
}

#[test]
fn sum_with_prefix_by_grouping() {
    assert_snapshot(
        r#"sum by(app)(rate({app="x"}[5m]))"#,
        r#"
Metric(
    Vector {
        op: Sum,
        grouping: Some(
            Grouping {
                kind: By,
                labels: [
                    "app",
                ],
            },
        ),
        param: None,
        inner: Range {
            op: Rate,
            range: LogRange {
                selector: LogExpr {
                    selector: StreamSelector {
                        matchers: [
                            Matcher {
                                name: "app",
                                op: Eq,
                                value: "x",
                            },
                        ],
                    },
                    pipeline: [],
                },
                range: Duration(
                    300000000000,
                ),
                unwrap: None,
                offset_ns: None,
            },
            param: None,
            grouping: None,
        },
    },
)
"#,
    );
}

#[test]
fn sum_with_postfix_by_grouping_normalizes_to_the_same_ast_as_prefix() {
    let prefix = parse(r#"sum by(app)(rate({app="x"}[5m]))"#).unwrap();
    let postfix = parse(r#"sum(rate({app="x"}[5m])) by(app)"#).unwrap();
    assert_eq!(prefix, postfix);
}

#[test]
fn avg_without_grouping_with_multiple_labels() {
    assert_snapshot(
        r#"avg without(app, env)(count_over_time({app="x"}[5m]))"#,
        r#"
Metric(
    Vector {
        op: Avg,
        grouping: Some(
            Grouping {
                kind: Without,
                labels: [
                    "app",
                    "env",
                ],
            },
        ),
        param: None,
        inner: Range {
            op: CountOverTime,
            range: LogRange {
                selector: LogExpr {
                    selector: StreamSelector {
                        matchers: [
                            Matcher {
                                name: "app",
                                op: Eq,
                                value: "x",
                            },
                        ],
                    },
                    pipeline: [],
                },
                range: Duration(
                    300000000000,
                ),
                unwrap: None,
                offset_ns: None,
            },
            param: None,
            grouping: None,
        },
    },
)
"#,
    );
}

#[test]
fn min_and_max_and_count_vector_aggs_parse() {
    for op_name in ["min", "max", "count"] {
        let query = format!(r#"{op_name}(count_over_time({{app="x"}}[5m]))"#);
        assert!(parse(&query).is_ok(), "expected {query:?} to parse");
    }
}

// ---------------------------------------------------------------------
// M6-09 pipeline stages: parsers, label filters, formats, unwrap. Every
// construct that moved out of `errors.rs`'s NotYetSupported set gets a
// round-trip snapshot (`parse(ast.to_string()) == ast` — AC1); key
// shapes also pin their full Debug form.
// ---------------------------------------------------------------------

/// The round-trip half of [`assert_snapshot`] alone, for the wide M6-09
/// construct matrix where the full Debug form would add bulk without
/// pinning anything the round-trip identity doesn't.
fn assert_round_trip(query: &str) {
    let expr = parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
    let rendered = expr.to_string();
    let reparsed = parse(&rendered)
        .unwrap_or_else(|e| panic!("expected the rendered form {rendered:?} to reparse, got {e}"));
    assert_eq!(
        reparsed, expr,
        "round-trip mismatch: {query:?} -> {rendered:?}"
    );
}

#[test]
fn a_json_parser_stage_with_a_label_filter() {
    assert_snapshot(
        r#"{app="x"} | json | status = "500""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            Parser(
                Json {
                    extractions: [],
                },
            ),
            LabelFilter(
                Match(
                    Matcher {
                        name: "status",
                        op: Eq,
                        value: "500",
                    },
                ),
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_numeric_label_filter_carries_the_raw_literal() {
    assert_snapshot(
        r#"{app="x"} | logfmt | took > 250ms"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            Parser(
                Logfmt {
                    strict: false,
                    keep_empty: false,
                    extractions: [],
                },
            ),
            LabelFilter(
                Compare {
                    name: "took",
                    op: Gt,
                    rhs: DurationOrBytes(
                        "250ms",
                    ),
                },
            ),
        ],
    },
)
"#,
    );
}

/// The plan v3 delta 1 combined form: unwrap as an ordered stage with
/// post-unwrap label filters preserved in position, inside a range
/// aggregation.
#[test]
fn unwrap_with_post_unwrap_label_filters_round_trips_in_position() {
    let query = r#"count_over_time({a="b"} | json | unwrap duration(latency) | __error__ = "" | latency > 1s [5m])"#;
    assert_round_trip(query);

    let expr = parse(query).unwrap();
    let pulsus_logql::Expr::Metric(pulsus_logql::MetricExpr::Range { range, .. }) = &expr else {
        panic!("expected a range aggregation");
    };
    // `LogRange.unwrap` stays retained-but-unused: the stage lives in the
    // ordered pipeline instead.
    assert_eq!(range.unwrap, None);
    let pipeline = &range.selector.pipeline;
    assert_eq!(pipeline.len(), 4);
    assert!(matches!(
        &pipeline[1],
        pulsus_logql::Stage::Unwrap(u)
            if u.label == "latency" && u.conversion.as_deref() == Some("duration")
    ));
    assert!(matches!(&pipeline[2], pulsus_logql::Stage::LabelFilter(_)));
    assert!(matches!(&pipeline[3], pulsus_logql::Stage::LabelFilter(_)));
}

#[test]
fn every_new_pipeline_construct_round_trips() {
    let queries = [
        // Parsers, bare and with extractions (incl. the bare-identifier
        // shorthand, which canonicalizes to `label="label"`).
        r#"{a="b"} | json"#,
        r#"{a="b"} | json first_server="servers[0]", ua="request.headers.User-Agent""#,
        r#"{a="b"} | json host"#,
        r#"{a="b"} | logfmt"#,
        r#"{a="b"} | logfmt host="hostname""#,
        r#"{a="b"} | regexp "(?P<method>\\w+) (?P<path>\\S+)""#,
        r#"{a="b"} | regexp `(?P<method>\w+) (?P<path>\S+)`"#,
        r#"{a="b"} | pattern "<method> <path> <_> <status>""#,
        // String label filters, all four operators.
        r#"{a="b"} | status = "500""#,
        r#"{a="b"} | status != "500""#,
        r#"{a="b"} | status =~ "5..""#,
        r#"{a="b"} | status !~ "2..""#,
        // Numeric label filters over number / duration / bytes literals.
        r#"{a="b"} | status == 500"#,
        r#"{a="b"} | status != 500"#,
        r#"{a="b"} | ratio > 0.5"#,
        r#"{a="b"} | took >= 250ms"#,
        r#"{a="b"} | took < 1h30m"#,
        r#"{a="b"} | size <= 5KB"#,
        r#"{a="b"} | size > 1MiB"#,
        // Boolean mini-grammar: `and`, `or`, `,`, parens, nesting.
        r#"{a="b"} | json | status = "500" and level = "error""#,
        r#"{a="b"} | json | status = "500", level = "error""#,
        r#"{a="b"} | json | status = "500" or level = "error""#,
        r#"{a="b"} | json | (status = "500" or status = "503") and level = "error""#,
        r#"{a="b"} | json | level = "error" or (took > 250ms and size > 5KB)"#,
        // Formats.
        r#"{a="b"} | json | line_format "{{.method}} {{.path}}""#,
        r#"{a="b"} | logfmt | label_format lvl=level"#,
        r#"{a="b"} | logfmt | label_format lvl=level, summary="{{.method}} {{.path}}""#,
        // Unwrap, bare and converted, log-range position.
        r#"count_over_time({a="b"} | logfmt | unwrap bytes_processed [5m])"#,
        r#"rate({a="b"} | json | unwrap duration_seconds(latency) [1m])"#,
        r#"rate({a="b"} | json | unwrap bytes(sz) [1m])"#,
        // Line filters interleaved with the new stages (pre-unwrap).
        r#"{a="b"} |= "err" | json | status = "500""#,
        r#"{a="b"} | line_format "{{.msg}}" |= "err""#,
        // A bare log query with unwrap parses (the planner, not the
        // parser, owns the "unwrap needs a range aggregation" rejection).
        r#"{a="b"} | json | unwrap latency"#,
    ];
    for query in queries {
        assert_round_trip(query);
    }
}

#[test]
fn boolean_label_filters_default_to_and_binding_tighter_than_or() {
    let expr = parse(r#"{a="b"} | x = "1" or y = "2" and z = "3""#).unwrap();
    let pulsus_logql::Expr::Log(log) = &expr else {
        panic!("expected a log expr");
    };
    let pulsus_logql::Stage::LabelFilter(filter) = &log.pipeline[0] else {
        panic!("expected a label filter stage");
    };
    // `or` is loosest: x or (y and z).
    // Issue #272: reached through the driver — `Or(Match, And(Match,
    // Match))` in pre-order — which pins the whole tree rather than two
    // operands.
    assert_eq!(
        label_filter_shape(filter),
        ["Or", "Match", "And", "Match", "Match"]
    );
}

#[test]
fn consecutive_label_filter_stages_stay_separate_stages() {
    let expr = parse(r#"{a="b"} | json | status = "500" | level = "error""#).unwrap();
    let pulsus_logql::Expr::Log(log) = &expr else {
        panic!("expected a log expr");
    };
    assert_eq!(log.pipeline.len(), 3);
    assert!(matches!(
        &log.pipeline[1],
        pulsus_logql::Stage::LabelFilter(_)
    ));
    assert!(matches!(
        &log.pipeline[2],
        pulsus_logql::Stage::LabelFilter(_)
    ));
}

#[test]
fn an_eq_label_filter_with_a_numeric_rhs_canonicalizes_to_double_eq() {
    // RHS-typed dispatch: `= 500` is the numeric comparison (upstream
    // accepts both spellings); canonical Display renders `== 500`.
    let expr = parse(r#"{a="b"} | status = 500"#).unwrap();
    assert_eq!(expr.to_string(), r#"{a="b"} | status == 500"#);
    assert_round_trip(r#"{a="b"} | status = 500"#);
}

// ---------------------------------------------------------------------
// M8-LQ1 (issue #200): the unpack / decolorize / drop / keep stages and
// the `logfmt` `--strict`/`--keep-empty` flags. Debug shape pins for the
// data-carrying stages plus the round-trip oracle for every new form.
// ---------------------------------------------------------------------

#[test]
fn an_unpack_stage_parses_to_its_argumentless_node() {
    assert_snapshot(
        r#"{app="x"} | unpack"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            Unpack,
        ],
    },
)
"#,
    );
}

#[test]
fn a_drop_stage_with_bare_and_matcher_qualified_elements() {
    assert_snapshot(
        r#"{app="x"} | drop level, status=~"5..", host!="local""#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            Drop(
                [
                    DropKeepElem {
                        label: "level",
                        matcher: None,
                    },
                    DropKeepElem {
                        label: "status",
                        matcher: Some(
                            LabelMatch {
                                op: Re,
                                value: "5..",
                            },
                        ),
                    },
                    DropKeepElem {
                        label: "host",
                        matcher: Some(
                            LabelMatch {
                                op: Neq,
                                value: "local",
                            },
                        ),
                    },
                ],
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn a_logfmt_stage_with_both_flags_pins_its_debug_shape() {
    assert_snapshot(
        r#"{app="x"} | logfmt --strict --keep-empty"#,
        r#"
Log(
    LogExpr {
        selector: StreamSelector {
            matchers: [
                Matcher {
                    name: "app",
                    op: Eq,
                    value: "x",
                },
            ],
        },
        pipeline: [
            Parser(
                Logfmt {
                    strict: true,
                    keep_empty: true,
                    extractions: [],
                },
            ),
        ],
    },
)
"#,
    );
}

#[test]
fn every_new_m8_lq1_stage_round_trips() {
    let queries = [
        r#"{a="b"} | unpack"#,
        r#"{a="b"} | decolorize"#,
        r#"{a="b"} | drop level"#,
        r#"{a="b"} | drop level, status"#,
        r#"{a="b"} | drop level="info""#,
        r#"{a="b"} | drop status=~"5..", host!~"db.*""#,
        r#"{a="b"} | keep app"#,
        r#"{a="b"} | keep app, env="prod""#,
        // logfmt flags, singly and combined, bare and with extractions.
        r#"{a="b"} | logfmt --strict"#,
        r#"{a="b"} | logfmt --keep-empty"#,
        r#"{a="b"} | logfmt --strict --keep-empty"#,
        r#"{a="b"} | logfmt --strict host="hostname""#,
        // Interleaved with other stages (unpack/decolorize rewrite the line).
        r#"{a="b"} | unpack | status = "500""#,
        r#"{a="b"} | decolorize |= "err""#,
        r#"{a="b"} | logfmt | drop __error__ | keep level"#,
    ];
    for query in queries {
        assert_round_trip(query);
    }
}

// ---------------------------------------------------------------------
// M6-10: the full over-time set, parameterized aggregations, and binary
// operations. Round-trip oracle (`parse(ast.to_string()) == ast`) for
// every construct that moved out of `errors.rs`'s NotYetSupported set
// (AC1), plus tree-shape pins for precedence/associativity (AC4c's
// parser half).
// ---------------------------------------------------------------------

#[test]
fn every_over_time_aggregation_round_trips() {
    let queries = [
        r#"sum_over_time({a="b"} | logfmt | unwrap took [5m])"#,
        r#"avg_over_time({a="b"} | logfmt | unwrap duration(took) [5m])"#,
        r#"min_over_time({a="b"} | json | unwrap latency [5m])"#,
        r#"max_over_time({a="b"} | json | unwrap latency [5m])"#,
        r#"stddev_over_time({a="b"} | logfmt | unwrap v [5m])"#,
        r#"stdvar_over_time({a="b"} | logfmt | unwrap v [5m])"#,
        r#"quantile_over_time(0.95, {a="b"} | logfmt | unwrap v [5m])"#,
        r#"first_over_time({a="b"} | logfmt | unwrap v [5m])"#,
        r#"last_over_time({a="b"} | logfmt | unwrap v [5m])"#,
        r#"absent_over_time({a="b"}[5m])"#,
        r#"absent_over_time({a="b"} | logfmt | unwrap v [5m])"#,
        r#"rate({a="b"} | logfmt | unwrap bytes(sz) [1m])"#,
    ];
    for query in queries {
        assert_round_trip(query);
    }
}

#[test]
fn quantile_over_time_carries_its_raw_parameter() {
    let expr = parse(r#"quantile_over_time(0.95, {a="b"} | logfmt | unwrap v [5m])"#).unwrap();
    let pulsus_logql::Expr::Metric(pulsus_logql::MetricExpr::Range { op, param, .. }) = &expr
    else {
        panic!("expected a range aggregation");
    };
    assert_eq!(*op, pulsus_logql::RangeAggOp::QuantileOverTime);
    assert_eq!(param.as_deref(), Some("0.95"));
}

#[test]
fn new_vector_aggregations_round_trip_with_grouping_and_params() {
    let queries = [
        r#"stddev(rate({a="b"}[5m]))"#,
        r#"stdvar by(app)(rate({a="b"}[5m]))"#,
        r#"topk(5, rate({a="b"}[5m]))"#,
        r#"bottomk(3, rate({a="b"}[5m]))"#,
        r#"approx_topk(5, rate({a="b"}[5m]))"#,
        r#"topk by(app)(5, rate({a="b"}[5m]))"#,
        r#"sum by(app)(topk(2, count_over_time({a="b"}[5m])))"#,
        r#"sum(approx_topk(2, count_over_time({a="b"}[5m])))"#,
    ];
    for query in queries {
        assert_round_trip(query);
    }
}

/// Issue #221 AC 1: `approx_topk(5, ...)` parses like `topk` —
/// `VectorAggOp::ApproxTopk`, `grouping: None`, raw `param` `"5"`.
#[test]
fn approx_topk_parses_with_no_grouping_and_its_raw_k() {
    let expr = parse(r#"approx_topk(5, rate({a="b"}[5m]))"#).unwrap();
    let pulsus_logql::Expr::Metric(pulsus_logql::MetricExpr::Vector {
        op,
        grouping,
        param,
        ..
    }) = &expr
    else {
        panic!("expected a vector aggregation");
    };
    assert_eq!(*op, pulsus_logql::VectorAggOp::ApproxTopk);
    assert_eq!(param.as_deref(), Some("5"));
    assert!(grouping.is_none());
}

#[test]
fn topk_carries_its_raw_k_parameter_and_grouping() {
    let expr = parse(r#"topk by(app)(5, rate({a="b"}[5m]))"#).unwrap();
    let pulsus_logql::Expr::Metric(pulsus_logql::MetricExpr::Vector {
        op,
        grouping,
        param,
        ..
    }) = &expr
    else {
        panic!("expected a vector aggregation");
    };
    assert_eq!(*op, pulsus_logql::VectorAggOp::Topk);
    assert_eq!(param.as_deref(), Some("5"));
    assert_eq!(grouping.as_ref().unwrap().labels, vec!["app".to_string()]);
}

#[test]
fn every_binary_operator_round_trips() {
    for op in [
        "+", "-", "*", "/", "%", "^", "==", "!=", ">", "<", ">=", "<=", "and", "or", "unless",
    ] {
        let query = format!(r#"rate({{a="b"}}[5m]) {op} rate({{a="c"}}[5m])"#);
        assert_round_trip(&query);
    }
}

#[test]
fn scalar_literals_and_both_orientations_round_trip() {
    let queries = [
        "2",
        "0.95",
        r#"rate({a="b"}[5m]) * 2"#,
        r#"2 - rate({a="b"}[5m])"#,
        r#"2 ^ 2 ^ 3"#,
        r#"(rate({a="b"}[5m]) + rate({a="c"}[5m])) * 2"#,
        r#"rate({a="b"}[5m]) > bool 0.5"#,
        r#"sum(rate({a="b"}[5m]) + rate({a="c"}[5m]))"#,
    ];
    for query in queries {
        assert_round_trip(query);
    }
}

/// Issue #221: `vector(<NUMBER>)` parses to `MetricExpr::VectorFn` with
/// the raw number text and round-trips through `Display`.
#[test]
fn vector_function_parses_and_round_trips() {
    use pulsus_logql::MetricExpr;
    let expr = parse("vector(0)").unwrap();
    assert_eq!(
        expr,
        pulsus_logql::Expr::Metric(MetricExpr::VectorFn("0".to_string()))
    );
    for query in [
        "vector(0)",
        "vector(5)",
        "vector(0.95)",
        "vector(5) + vector(2)",
    ] {
        assert_round_trip(query);
    }
}

/// Issue #221: `vector()` accepts only a `NUMBER` arg — an inner
/// expression is rejected, mirroring Loki v3.7.4's grammar.
#[test]
fn vector_function_rejects_a_non_number_argument() {
    use pulsus_logql::LogQlError;
    match parse(r#"vector(rate({a="b"}[5m]))"#) {
        Err(LogQlError::UnexpectedToken { expected, .. }) => {
            assert!(expected.contains("vector value"), "{expected}");
        }
        other => panic!("expected vector() to reject a non-number arg, got {other:?}"),
    }
}

/// AC4c (parser half): `^` is right-associative — `2 ^ 2 ^ 3` must parse
/// as `2 ^ (2 ^ 3)`, never `(2 ^ 2) ^ 3`.
#[test]
fn caret_is_right_associative() {
    let expr = parse("2 ^ 2 ^ 3").unwrap();
    // Right-associative: the RIGHT operand nests. Left-associativity
    // would read ["Binary(^)", "Binary(^)", "Literal(2)", ...].
    assert_eq!(
        metric_shape(metric_root(&expr)),
        [
            "Binary(^)",
            "Literal(2)",
            "Binary(^)",
            "Literal(2)",
            "Literal(3)"
        ]
    );
}

/// AC4c (parser half): `*` binds tighter than `+` — `a + b * c` parses
/// as `a + (b * c)`.
#[test]
fn multiplication_binds_tighter_than_addition() {
    let expr = parse("1 + 2 * 3").unwrap();
    assert_eq!(
        metric_shape(metric_root(&expr)),
        [
            "Binary(+)",
            "Literal(1)",
            "Binary(*)",
            "Literal(2)",
            "Literal(3)"
        ]
    );
}

/// Comparisons bind looser than arithmetic and `and` looser still:
/// `a > b + c and d` parses as `(a > (b + c)) and d`.
#[test]
fn comparison_and_set_operator_precedence_nests_correctly() {
    let expr = parse("1 > 2 + 3 and 4").unwrap();
    assert_eq!(
        metric_shape(metric_root(&expr)),
        [
            "Binary(and)",
            "Binary(>)",
            "Literal(1)",
            "Binary(+)",
            "Literal(2)",
            "Literal(3)",
            "Literal(4)"
        ]
    );
}

#[test]
fn bool_modifier_is_captured_and_rendered() {
    use pulsus_logql::{BinModifier, MetricExpr};
    let expr = parse(r#"rate({a="b"}[5m]) > bool 0.5"#).unwrap();
    let pulsus_logql::Expr::Metric(MetricExpr::Binary { modifier, .. }) = &expr else {
        panic!("expected a binary expr");
    };
    assert_eq!(
        *modifier,
        Some(BinModifier {
            return_bool: true,
            matching: None,
        })
    );
    assert_eq!(expr.to_string(), r#"rate({a="b"}[5m]) > bool 0.5"#);
}

/// Issue #91: every vector-matching modifier form parses into the
/// specified [`VectorMatching`] and round-trips through `Display`.
#[test]
fn vector_matching_modifiers_are_captured_and_render() {
    use pulsus_logql::{BinModifier, MatchGroup, MetricExpr, VectorMatching};

    let cases: &[(&str, VectorMatching)] = &[
        (
            r#"rate({a="b"}[5m]) / on(app) rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec!["app".to_string()],
                group: None,
            },
        ),
        (
            r#"rate({a="b"}[5m]) / ignoring(inst) rate({a="c"}[5m])"#,
            VectorMatching {
                on: false,
                labels: vec!["inst".to_string()],
                group: None,
            },
        ),
        (
            r#"rate({a="b"}[5m]) / on(app) group_left rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec!["app".to_string()],
                group: Some(MatchGroup::Left(vec![])),
            },
        ),
        (
            r#"rate({a="b"}[5m]) * on(app) group_left(extra) rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec!["app".to_string()],
                group: Some(MatchGroup::Left(vec!["extra".to_string()])),
            },
        ),
        (
            r#"rate({a="b"}[5m]) * on(app) group_right(a, b) rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec!["app".to_string()],
                group: Some(MatchGroup::Right(vec!["a".to_string(), "b".to_string()])),
            },
        ),
        (
            r#"rate({a="b"}[5m]) == bool on() rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec![],
                group: None,
            },
        ),
    ];

    for (query, want) in cases {
        let expr = parse(query).unwrap_or_else(|e| panic!("parse {query:?}: {e}"));
        let pulsus_logql::Expr::Metric(MetricExpr::Binary { modifier, .. }) = &expr else {
            panic!("expected a binary expr for {query:?}");
        };
        let modifier = modifier.as_ref().expect("a modifier");
        assert_eq!(
            modifier.matching.as_ref(),
            Some(want),
            "matching clause for {query:?}"
        );
        // Round-trip: reparse of the rendered form equals the original.
        assert_round_trip(query);
    }

    // `bool` + matching coexist on a comparison.
    let expr = parse(r#"rate({a="b"}[5m]) == bool on() rate({a="c"}[5m])"#).unwrap();
    let pulsus_logql::Expr::Metric(MetricExpr::Binary { modifier, .. }) = &expr else {
        panic!("expected a binary expr");
    };
    assert_eq!(
        *modifier,
        Some(BinModifier {
            return_bool: true,
            matching: Some(VectorMatching {
                on: true,
                labels: vec![],
                group: None,
            }),
        })
    );
}

/// Issue #91: a bare `group_left`/`group_right` with no preceding
/// `on`/`ignoring` is a positional parse error (an `UnexpectedToken`,
/// NOT `NotYetSupported`) — oracle-pinned: Loki rejects it HTTP 400.
#[test]
fn group_modifier_without_on_or_ignoring_is_a_parse_error() {
    use pulsus_logql::LogQlError;
    for query in [
        r#"rate({a="b"}[5m]) / group_left rate({a="c"}[5m])"#,
        r#"rate({a="b"}[5m]) / group_right(x) rate({a="c"}[5m])"#,
    ] {
        let err = parse(query).expect_err("must reject a bare grouping modifier");
        assert!(
            matches!(err, LogQlError::UnexpectedToken { .. }),
            "expected UnexpectedToken for {query:?}, got {err:?}"
        );
    }
}

/// Issue #91 (review round 2, finding 1): a label appearing in BOTH the
/// `on`/`ignoring` signature AND the `group_left`/`group_right` include
/// list. Prometheus rejects this at parse time ("label \"x\" must not
/// occur in ON and GROUP clause at once"), and the review expected Loki
/// to inherit that rule — but the `grafana/loki:3.4.2` oracle does NOT:
/// it PARSES and EVALUATES `... on(x) group_left(x) ...` (probed live —
/// HTTP 200 with a correctly joined result, both `query` and
/// `query_range`). Matching the oracle (the standing "don't invent rules,
/// match Loki" mandate), we therefore ACCEPT the overlap rather than
/// synthesize a Prometheus-only rejection Loki lacks. This test locks the
/// oracle-confirmed acceptance so a future "add the Prometheus check"
/// change cannot silently regress LogQL/Loki parity.
#[test]
fn a_label_shared_by_on_and_group_clauses_parses_matching_the_loki_oracle() {
    use pulsus_logql::{MatchGroup, MetricExpr, VectorMatching};
    for (query, want) in [
        (
            r#"rate({a="b"}[5m]) / on(x) group_left(x) rate({a="c"}[5m])"#,
            VectorMatching {
                on: true,
                labels: vec!["x".to_string()],
                group: Some(MatchGroup::Left(vec!["x".to_string()])),
            },
        ),
        (
            r#"rate({a="b"}[5m]) / ignoring(y) group_left(y) rate({a="c"}[5m])"#,
            VectorMatching {
                on: false,
                labels: vec!["y".to_string()],
                group: Some(MatchGroup::Left(vec!["y".to_string()])),
            },
        ),
    ] {
        let expr = parse(query).unwrap_or_else(|e| panic!("must parse {query:?}: {e}"));
        let pulsus_logql::Expr::Metric(MetricExpr::Binary { modifier, .. }) = &expr else {
            panic!("expected a binary expr for {query:?}");
        };
        assert_eq!(
            modifier.as_ref().and_then(|m| m.matching.as_ref()),
            Some(&want),
            "matching clause for {query:?}"
        );
        assert_round_trip(query);
    }
}

/// Parenthesized grouping overrides precedence and the tree shape
/// round-trips through the paren-preserving `Display`.
#[test]
fn explicit_parens_override_precedence() {
    let expr = parse("(1 + 2) * 3").unwrap();
    assert_eq!(
        metric_shape(metric_root(&expr)),
        [
            "Binary(*)",
            "Binary(+)",
            "Literal(1)",
            "Literal(2)",
            "Literal(3)"
        ]
    );
    assert_eq!(expr.to_string(), "(1 + 2) * 3");
}

#[test]
fn every_m1_subset_query_shape_from_features_md_section_2_parses() {
    // docs/features.md §2: "stream selectors with =, !=, =~, !~; line
    // filters |=, !=, |~, !~; range aggregations rate, count_over_time,
    // bytes_rate, bytes_over_time; vector aggregations sum, avg, min,
    // max, count with by/without."
    let queries = [
        r#"{app="x"}"#,
        r#"{app!="x"}"#,
        r#"{app=~"x.*"}"#,
        r#"{app!~"x.*"}"#,
        r#"{app="x"} |= "a""#,
        r#"{app="x"} != "a""#,
        r#"{app="x"} |~ "a""#,
        r#"{app="x"} !~ "a""#,
        r#"rate({app="x"}[5m])"#,
        r#"count_over_time({app="x"}[5m])"#,
        r#"bytes_rate({app="x"}[5m])"#,
        r#"bytes_over_time({app="x"}[5m])"#,
        r#"sum(rate({app="x"}[5m]))"#,
        r#"avg(rate({app="x"}[5m]))"#,
        r#"min(rate({app="x"}[5m]))"#,
        r#"max(rate({app="x"}[5m]))"#,
        r#"count(rate({app="x"}[5m]))"#,
        r#"sum by(app)(rate({app="x"}[5m]))"#,
        r#"sum without(app)(rate({app="x"}[5m]))"#,
        r#"sum(rate({app="x"}[5m])) by(app)"#,
        r#"sum(rate({app="x"}[5m])) without(app)"#,
    ];
    for query in queries {
        parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
    }
}

// ---------------------------------------------------------------------
// Issue #221: `variants(<metricExpr>, …) of (<logRangeExpr>)`.
// ---------------------------------------------------------------------

/// A1 — a single-variant `variants` expression parses to
/// `Expr::Metric(MetricExpr::Variants(..))` with one variant and the
/// common range, and `Display` round-trips.
#[test]
fn a_single_variant_variants_expression_parses_and_round_trips() {
    let query = r#"variants(count_over_time({app="x"}[5m])) of ({app="x"}[5m])"#;
    let expr = parse(query).unwrap();
    assert_eq!(
        metric_shape(metric_root(&expr)),
        ["Variants", "VariantsExpr(1)", "Range(count_over_time)"]
    );
    assert_round_trip(query);
}

/// A2 — multi-variant + a piped common range round-trips (including a
/// common range that itself carries an unwrap — dead syntax downstream,
/// but grammatical).
#[test]
fn multi_variant_with_piped_common_range_round_trips() {
    for query in [
        r#"variants(count_over_time({app="x"}[30s]), bytes_over_time({app="x"}[5m])) of ({app="x"} | logfmt [5m])"#,
        r#"variants(sum by(env)(count_over_time({app="x"}[5m])), sum_over_time({app="x"} | unwrap d [5m])) of ({app="x"} | json [5m])"#,
        r#"variants(count_over_time({app="x"}[5m])) of ({app="x"} | json | unwrap d | d > 5 [5m])"#,
    ] {
        assert_round_trip(query);
    }
}

/// A3 — `variants(…) of (…)` is a legal binary operand on either side
/// (the reference's `binOpExpr: expr OP expr` admits it), parsing to a
/// `MetricExpr::Binary` with a `Variants` operand.
#[test]
fn variants_is_a_legal_top_level_binary_operand() {
    for (query, left) in [
        (
            r#"variants(count_over_time({app="x"}[5m])) of ({app="x"}[5m]) + 1"#,
            true,
        ),
        (
            r#"1 + variants(count_over_time({app="x"}[5m])) of ({app="x"}[5m])"#,
            false,
        ),
    ] {
        let expr = parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
        let shape = metric_shape(metric_root(&expr));
        let expected = if left {
            vec![
                "Binary(+)".to_string(),
                "Variants".to_string(),
                "VariantsExpr(1)".to_string(),
                "Range(count_over_time)".to_string(),
                "Literal(1)".to_string(),
            ]
        } else {
            vec![
                "Binary(+)".to_string(),
                "Literal(1)".to_string(),
                "Variants".to_string(),
                "VariantsExpr(1)".to_string(),
                "Range(count_over_time)".to_string(),
            ]
        };
        assert_eq!(shape, expected, "expected a Variants operand for {query:?}");
        assert_round_trip(query);
    }
}

/// `variants(…) of (…) or variants(…) of (…)` — both operands variants
/// (reference-probed 200).
#[test]
fn variants_or_variants_parses() {
    assert_round_trip(
        r#"variants(count_over_time({app="x"}[5m])) of ({app="x"}[5m]) or variants(bytes_over_time({app="x"}[5m])) of ({app="x"}[5m])"#,
    );
}

/// Issue #276 — `label_replace(<metricExpr>, "dst", "replacement",
/// "src", "regex")` is a `metricExpr` alternative in the reference
/// grammar, so it round-trips in EVERY metric position (each shape a
/// reference-probed 200): bare, parenthesized, under vector
/// aggregations, as a binary operand, nested in itself, and over a
/// binary/`vector(n)` inner expression.
#[test]
fn label_replace_round_trips_in_every_metric_position() {
    for query in [
        r#"label_replace(rate({app="x"}[5m]), "dst", "v-$1", "src", "x-(.*)")"#,
        r#"(label_replace(rate({app="x"}[5m]), "dst", "v", "src", ".*"))"#,
        r#"sum(label_replace(rate({app="x"}[5m]), "dst", "v", "src", ".*"))"#,
        r#"sum by(dst)(label_replace(rate({app="x"}[5m]), "dst", "$1", "src", "(.*)"))"#,
        r#"topk(2, label_replace(rate({app="x"}[5m]), "dst", "v", "src", ".*"))"#,
        r#"label_replace(rate({app="x"}[5m]), "dst", "v", "src", ".*") + 1"#,
        r#"1 + label_replace(rate({app="x"}[5m]), "dst", "v", "src", ".*")"#,
        r#"label_replace(label_replace(rate({app="x"}[5m]), "a", "b", "c", "d"), "e", "f", "g", "h")"#,
        r#"label_replace(rate({app="x"}[5m]) + rate({app="y"}[5m]), "dst", "v", "src", ".*")"#,
        r#"label_replace(vector(1), "dst", "v", "src", ".*")"#,
        // Empty-string arguments are grammatical (their semantics are a
        // pulsus-read concern).
        r#"label_replace(rate({app="x"}[5m]), "", "", "", "")"#,
    ] {
        assert_round_trip(query);
    }
}

/// The parsed shape: a `LabelReplace` node whose sole child is the inner
/// metric expression, reached through the #272 iterative driver.
#[test]
fn label_replace_parses_to_a_label_replace_node() {
    let expr = parse(r#"label_replace(rate({app="x"}[5m]), "dst", "v-$1", "src", "x-(.*)")"#)
        .expect("parse");
    let shape = metric_shape(metric_root(&expr));
    assert_eq!(
        shape,
        vec!["LabelReplace(dst)".to_string(), "Range(rate)".to_string()]
    );
}

/// Pre-order node kinds of a metric expression, reached through the #272
/// iterative driver — a consumer cannot open a child handle any other
/// way. Strictly more shape than the pre-#272 positional destructuring:
/// the whole tree is pinned, not two operands.
fn metric_shape(root: &pulsus_logql::MetricExpr) -> Vec<String> {
    use pulsus_logql::{MeNode, MetricExpr};
    let mut out = Vec::new();
    pulsus_logql::for_each_metric_expr(root, |node| {
        out.push(match node {
            MeNode::Expr(MetricExpr::Range { op, .. }) => format!("Range({op})"),
            MeNode::Expr(MetricExpr::Vector { op, .. }) => format!("Vector({op})"),
            MeNode::Expr(MetricExpr::Literal(raw)) => format!("Literal({raw})"),
            MeNode::Expr(MetricExpr::VectorFn(raw)) => format!("VectorFn({raw})"),
            MeNode::Expr(MetricExpr::Binary { op, .. }) => format!("Binary({op})"),
            MeNode::Expr(MetricExpr::Variants(_)) => "Variants".to_string(),
            MeNode::Expr(MetricExpr::LabelReplace { dst, .. }) => format!("LabelReplace({dst})"),
            MeNode::Expr(MetricExpr::Compare(_)) => "Compare".to_string(),
            MeNode::Var(v) => format!("VariantsExpr({})", v.variants.len()),
        });
    });
    out
}

fn metric_root(expr: &pulsus_logql::Expr) -> &pulsus_logql::MetricExpr {
    match expr {
        pulsus_logql::Expr::Metric(m) => m,
        pulsus_logql::Expr::Log(_) => panic!("expected a metric expression"),
    }
}

/// Pre-order node kinds of a label-filter tree, reached through the #272
/// iterative driver — a consumer cannot open a child handle any other way.
fn label_filter_shape(root: &pulsus_logql::LabelFilterExpr) -> Vec<&'static str> {
    use pulsus_logql::LabelFilterExpr as L;
    let mut out = Vec::new();
    pulsus_logql::for_each_label_filter(root, |node| {
        out.push(match node {
            L::Match(_) => "Match",
            L::Compare { .. } => "Compare",
            L::Ip { .. } => "Ip",
            L::And(..) => "And",
            L::Or(..) => "Or",
        });
    });
    out
}

/// Issue #288 — the parser KEEPS repeated grouping labels in the AST,
/// exactly as the reference's grammar does (its `labels:` rule appends
/// verbatim and `Grouping.String()` renders the duplicates back), so
/// `by (fp, fp)` and `by (fp)` are two DIFFERENT parsed queries that
/// evaluate identically: deduplication is a `pulsus-read` plan-time
/// normalization, never a parse-time rewrite. Round-trip pins the
/// duplicated rendering for both grouping kinds and both positions.
#[test]
fn repeated_grouping_labels_survive_the_parse_and_round_trip() {
    for (query, labels) in [
        (
            r#"sum by(fp, fp)(count_over_time({app="x"}[5m]))"#,
            vec!["fp", "fp"],
        ),
        (
            r#"sum without(env, fp, env)(count_over_time({app="x"}[5m]))"#,
            vec!["env", "fp", "env"],
        ),
        (
            r#"sum(count_over_time({app="x"}[5m])) by(fp, fp, fp)"#,
            vec!["fp", "fp", "fp"],
        ),
    ] {
        assert_round_trip(query);
        let expr = parse(query).expect("parse");
        let pulsus_logql::MetricExpr::Vector { ref grouping, .. } = *metric_root(&expr) else {
            panic!("expected a vector aggregation for {query}");
        };
        let got = &grouping.as_ref().expect("grouping").labels;
        assert_eq!(got, &labels, "{query}: the AST must keep the duplicates");
    }
}

/// Issue #757: `word(…)` parses as a `Words` alternative, as the head or
/// any `or` alternative; its keyword is case-insensitive, and `Display`
/// writes it lowercase and reparses to the same AST.
#[test]
fn a_word_line_filter_parses_renders_and_round_trips() {
    use pulsus_logql::{Expr, LineFilter, LineFilterOp, LineMatch, Stage};
    fn words(ws: &[&str]) -> LineMatch {
        LineMatch::Words(ws.iter().map(|w| w.to_string()).collect())
    }
    let cases: Vec<(&str, &str, LineFilter)> = vec![
        (
            r#"{a="x"} |= word("memcached")"#,
            r#"{a="x"} |= word("memcached")"#,
            LineFilter {
                op: LineFilterOp::Contains,
                head: words(&["memcached"]),
                or_matches: vec![],
            },
        ),
        (
            r#"{a="x"} != word("connection", "refused")"#,
            r#"{a="x"} != word("connection", "refused")"#,
            LineFilter {
                op: LineFilterOp::NotContains,
                head: words(&["connection", "refused"]),
                or_matches: vec![],
            },
        ),
        (
            r#"{a="x"} |= WORD("a")"#,
            r#"{a="x"} |= word("a")"#,
            LineFilter {
                op: LineFilterOp::Contains,
                head: words(&["a"]),
                or_matches: vec![],
            },
        ),
        (
            r#"{a="x"} |= word("a") or "b""#,
            r#"{a="x"} |= word("a") or "b""#,
            LineFilter {
                op: LineFilterOp::Contains,
                head: words(&["a"]),
                or_matches: vec![LineMatch::Text("b".to_string())],
            },
        ),
        (
            r#"{a="x"} |= "b" or word("a") or ip("10.0.0.1")"#,
            r#"{a="x"} |= "b" or word("a") or ip("10.0.0.1")"#,
            LineFilter {
                op: LineFilterOp::Contains,
                head: LineMatch::Text("b".to_string()),
                or_matches: vec![words(&["a"]), LineMatch::Ip("10.0.0.1".to_string())],
            },
        ),
    ];
    for (query, rendered, want) in cases {
        let expr = parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
        let Expr::Log(log) = &expr else {
            panic!("{query}: not a log query: {expr:?}")
        };
        assert_eq!(log.pipeline, vec![Stage::LineFilter(want)], "{query}");
        assert_eq!(expr.to_string(), rendered, "{query}");
        let reparsed = parse(&expr.to_string())
            .unwrap_or_else(|e| panic!("{query}: the rendered form must reparse, got {e}"));
        assert_eq!(reparsed, expr, "{query}");
    }
}

/// Issue #873: `compare(<range>, <selection>)` parses wherever a metric may
/// stand, `Display` writes it in one form, and that form reads back to the
/// same tree.
#[test]
fn compare_parses_renders_and_round_trips() {
    for (query, rendered) in [
        (
            r#"compare({a="x"}[10m], level="error")"#,
            r#"compare({a="x"}[10m], level="error")"#,
        ),
        (
            r#"compare({a="x"}[10m], |= "bank timeout")"#,
            r#"compare({a="x"}[10m], |= "bank timeout")"#,
        ),
        (
            r#"compare({a="x"}[10m], != word("bank") or ip("10.0.0.0/8"))"#,
            r#"compare({a="x"}[10m], != word("bank") or ip("10.0.0.0/8"))"#,
        ),
        (
            r#"compare({a="x"}[10m], (level="error" or took > 1s) and addr=ip("10.0.0.0/8"))"#,
            r#"compare({a="x"}[10m], (level="error" or took > 1s) and addr = ip("10.0.0.0/8"))"#,
        ),
        (
            r#"COMPARE({a="x"}[10m], level="error")"#,
            r#"compare({a="x"}[10m], level="error")"#,
        ),
        (
            r#"compare({a="x"} |= "refused" | n > 1 [10m] offset 1h, level="error")"#,
            r#"compare({a="x"} |= "refused" | n > 1[10m] offset 1h, level="error")"#,
        ),
        (
            r#"topk(5, compare({a="x"}[10m], level="error"))"#,
            r#"topk(5, compare({a="x"}[10m], level="error"))"#,
        ),
        (
            r#"compare({a="x"}[10m], level="error") > 0.5"#,
            r#"compare({a="x"}[10m], level="error") > 0.5"#,
        ),
        (
            r#"label_replace(compare({a="x"}[10m], level="error"), "b", "$1", "a", "(.*)")"#,
            r#"label_replace(compare({a="x"}[10m], level="error"), "b", "$1", "a", "(.*)")"#,
        ),
    ] {
        let expr = parse(query).unwrap_or_else(|e| panic!("expected {query:?} to parse, got {e}"));
        assert!(
            matches!(expr, pulsus_logql::Expr::Metric(_)),
            "{query}: a metric query"
        );
        assert_eq!(expr.to_string(), rendered, "{query}");
        let reparsed = parse(rendered).unwrap_or_else(|e| panic!("{rendered}: {e}"));
        assert_eq!(reparsed, expr, "{rendered}");
    }
}
