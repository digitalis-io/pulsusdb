//! Issue #583 (R9), case `T-B5`: **one window rule across the five reads
//! a client can ask for**, asserted on the emitted statement text.
//!
//! Hermetic — compiling only, no ClickHouse. One window is compiled five
//! ways: a search, a trace fetch, a tag-value read, a metrics range query
//! and a service-graph request. What the case asserts:
//!
//! * every `_ns` column bound anywhere in the search, metrics and graph
//!   reads uses the half-open operators, `>=` on the low side and `<` on
//!   the high side;
//! * the reads whose bound IS the request's window — the search statement,
//!   the tag-value read and the service graph's span read — carry the
//!   request's own literals on `start_ns`;
//! * the trace fetch carries **no** time bound at all: it is a `trace_id`
//!   point read (`traces/spans/fetch.rs`);
//! * the tag-value read names no `timestamp_ns`.
//!
//! The metrics read is the routed range statement of `{} | rate()`, and
//! the graph read the statement of `spans/graph.rs` on a single node
//! (issue #602 part 3a: the previous metrics and graph SQL went).
//!
//! **Two windows are deliberately outside this case.** The per-step range
//! selector inside a metrics query keeps the right-closed instants the
//! query language defines for it (`metrics_plan.rs`) — so the metrics
//! statement's bound is checked for its operators and NOT for the
//! request's literals, which are not what it selects. And `compare()`'s
//! `start`/`end` arguments keep the reference's `(start, end]`. Neither is
//! a request window. The metrics query compiled here is a plain `rate()`,
//! so no selection window is rendered at all and the second exclusion is
//! structural rather than a carve-out.

use pulsus_read::TAG_VALUES_MAX;
use pulsus_read::traces::metrics_plan::{MetricsCtx, MetricsParams};
use pulsus_read::traces::spans::search::plan_statement_sliced;
use pulsus_read::traces::spans::tags::{TagNarrowing, name_values_sql, narrowing_from_query};
use pulsus_read::traces::{GraphWindow, SERVICE_GRAPH_MAX_EDGES, spans_graph_sql};
use pulsus_read::{SearchParams, StatementTables, plan_search_request, plan_trace_metrics_routed};

/// The one request window every read below is compiled over:
/// 2023-11-14T22:13:20Z to +3h, the shape the search and metrics golden
/// suites already use. It crosses a UTC midnight, which is what gives the
/// tag read's day clause two days to name.
const START_NS: i64 = 1_700_000_000_000_000_000;
const END_NS: i64 = 1_700_010_800_000_000_000;

/// 400 s divides both bounds exactly, so the metrics planner's outward
/// epoch snap is the identity here and the emitted literals are the
/// request's own.
const STEP_MS: i64 = 400_000;

static TABLES: std::sync::LazyLock<StatementTables<'static>> =
    std::sync::LazyLock::new(|| StatementTables {
        spans: "spans",
        error_spans: "error_spans",
        resources: "resources",
        traces: "traces",
        indexed: &[],
        tenant: empty_term(),
    });

/// The search statement the empty selector compiles to over the window.
fn search_statements() -> Vec<(&'static str, String)> {
    let query = pulsus_traceql::parse("{}").expect("the empty selector parses");
    let request = plan_search_request(
        &query,
        &SearchParams {
            start_ns: START_NS,
            end_ns: END_NS,
            limit: 20,
            spss: 3,
        },
        &TABLES,
        64,
    )
    .expect("the empty selector plans");
    let statement = plan_statement_sliced(
        empty_term(),
        &request,
        "spans",
        "traces",
        "resources",
        64,
        &[],
        None,
    )
    .expect("the empty selector compiles");
    vec![("search statement", statement.sql().to_string())]
}

/// The routed range statement of `{} | rate()`.
fn metrics_statement() -> String {
    let query = pulsus_traceql::parse("{} | rate()").expect("the metrics query parses");
    let routed = plan_trace_metrics_routed(
        &query,
        &MetricsParams {
            start_ns: START_NS,
            end_ns: END_NS,
            step_ms: STEP_MS,
            exemplars: None,
            floor_ns: i64::MIN,
        },
        &MetricsCtx {
            scan_budget_rows: 1_000_000_000,
            max_series: 1_000,
            distributed: false,
            skip_unavailable_shards: false,
        },
        &TABLES,
    )
    .expect("the metrics query plans");
    routed.statement().range_sql().to_string()
}

/// The service-graph statement on a single node.
fn graph_statement() -> String {
    spans_graph_sql(
        empty_term(),
        GraphWindow {
            start_ns: START_NS,
            end_ns: END_NS,
        },
        None,
        SERVICE_GRAPH_MAX_EDGES,
    )
}

fn fetch_statement() -> String {
    pulsus_read::traces::spans::fetch::indexed_fetch_sql(
        empty_term(),
        "traces",
        "spans",
        "resources",
        "000102030405060708090a0b0c0d0e0f",
    )
}

fn tag_values_statement() -> String {
    let window =
        pulsus_read::traces::window_sql::WindowSql::start_closed_end_open(START_NS, END_NS);
    let narrowing_with_one_term: TagNarrowing = narrowing_from_query(
        r#"{span.a="x"}"#,
        &pulsus_read::traces::spans::predicate::PredicateCtx {
            window,
            spans_table: "spans",
            resources_table: "resources",
            indexed: &[],
            tenant: empty_term(),
        },
    );
    name_values_sql(
        empty_term(),
        "spans",
        "traces",
        window,
        &narrowing_with_one_term,
        10_000,
        TAG_VALUES_MAX + 1,
    )
}

/// Every comparison of an `_ns` column in `sql`, as the operator that
/// follows the column name — so a bound written with an unexpected
/// operator is reported rather than merely missing from a `contains` check.
fn bound_operators(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let needle = "_ns ";
    let mut rest = sql;
    while let Some(at) = rest.find(needle) {
        let after = &rest[at + needle.len()..];
        let op: String = after
            .chars()
            .take_while(|c| matches!(c, '<' | '>' | '=' | '!'))
            .collect();
        if !op.is_empty() {
            out.push(op);
        }
        rest = after;
    }
    out
}

/// `T-B5`: the five reads, one window, one rule.
#[test]
fn every_request_window_renders_the_one_half_open_bound() {
    let mut wrong: Vec<String> = Vec::new();

    let search = search_statements();
    let metrics = ("metrics range query", metrics_statement());
    let graph = ("service graph", graph_statement());

    // -- every read: the operators, wherever an `_ns` bound appears. The
    //    metrics statement is here and not below because its literals are
    //    the range selector's instants, which the query language owns
    //    (module doc).
    for (label, sql) in search.iter().chain([&metrics, &graph]) {
        let unexpected: Vec<String> = bound_operators(sql)
            .into_iter()
            .filter(|op| op != ">=" && op != "<")
            .collect();
        if !unexpected.is_empty() {
            wrong.push(format!(
                "{label}: every _ns bound must be >= or <, found {unexpected:?}:\n{sql}"
            ));
        }
    }

    // -- the service graph's span read: the request's own literals.
    for bound in [
        format!("start_ns >= {START_NS} "),
        format!("start_ns < {END_NS}"),
    ] {
        if !graph.1.contains(&bound) {
            wrong.push(format!("{}: expected `{bound}`:\n{}", graph.0, graph.1));
        }
    }
    // The search statement bounds `spans.start_ns`, by the same rule.
    let span_bound = format!("start_ns >= {START_NS} AND start_ns < {END_NS}");
    let (label, sql) = &search[0];
    if !sql.contains(&span_bound) {
        wrong.push(format!("{label}: expected `{span_bound}`:\n{sql}"));
    }

    // -- the point read: no window at all, and it gains none.
    for (label, sql) in [("trace fetch", fetch_statement())] {
        if sql.contains("timestamp_ns >") || sql.contains("timestamp_ns <") {
            wrong.push(format!(
                "{label}: a `trace_id` point read carries no time bound and gains none:\n{sql}"
            ));
        }
    }

    // -- the tag-value read (issue #598 part 2): the window's own
    //    half-open bound on `spans.start_ns`, and no `timestamp_ns`.
    let tag_values = tag_values_statement();
    if !tag_values.contains(&span_bound) {
        wrong.push(format!(
            "tag-value read: expected `{span_bound}`:\n{tag_values}"
        ));
    }
    if tag_values.contains("timestamp_ns") {
        wrong.push(format!(
            "tag-value read: the span-store read names no `timestamp_ns`:\n{tag_values}"
        ));
    }

    assert!(
        wrong.is_empty(),
        "{} of the five reads render a window this rule does not allow:\n{}",
        wrong.len(),
        wrong.join("\n\n")
    );
}

// =====================================================================
// Issue #588 — the span-scope predicate compiler, text only
// =====================================================================
//
// Hermetic. What a leaf and a membership statement RENDER; the answers
// those renderings give live in `tests/traces_query_v2_live.rs`, and the
// two halves meet at `T-C4`, which freezes the exact statement that suite
// issues.
//
// `T-C7` is not a case here: it is the existing `golden_sql_freeze` suite,
// run unchanged. (The digest it named, over the previous metrics SQL's
// goldens, went with that SQL, #602 part 3a.)

use pulsus_read::traces::PlanError;
use pulsus_read::traces::spans::predicate::{
    PredicateCtx, compile_span_leaf, compile_span_leaf_in, compile_span_predicate,
    compile_span_predicate_in, span_membership_sql,
};
use pulsus_read::traces::spans::projection::Projection;
use pulsus_read::traces::spans::search::{SearchFilter, compile_search, search_sql};
use pulsus_read::traces::window_sql::WindowSql;
use pulsus_traceql::{
    AttrScope, ComparisonOp, Field, FieldExpr, FieldOp, Intrinsic, SpansetExpr, SpansetFilter,
    Value,
};

/// The `T-B1` window: `[start, end)` one nanosecond wide, so all three
/// clauses are rendered from one instant and the day and bucket bounds are
/// each a single value.
const T_B1_START: i64 = 1_790_094_846_486_853_636;
const T_B1_END: i64 = 1_790_094_846_486_853_637;

fn t_b1_window() -> WindowSql {
    WindowSql::start_closed_end_open(T_B1_START, T_B1_END)
}

/// The filter body of a one-spanset query.
fn filter_body(query: &str) -> FieldExpr {
    let parsed =
        pulsus_traceql::parse(query).unwrap_or_else(|e| panic!("{query} must parse: {e:?}"));
    match parsed.spanset {
        SpansetExpr::Filter(SpansetFilter { body: Some(b) }) => b,
        other => panic!("{query}: expected one filter with a body, got {other}"),
    }
}

/// The predicate text `query` compiles to.
fn rendered(query: &str) -> String {
    compile_span_predicate(&filter_body(query))
        .unwrap_or_else(|e| panic!("{query} must compile: {e}"))
        .sql()
        .to_string()
}

/// The error `query` is refused with.
fn refusal(query: &str) -> PlanError {
    match compile_span_predicate(&filter_body(query)) {
        Err(e) => e,
        Ok(p) => panic!("{query} must be refused, it compiled to `{}`", p.sql()),
    }
}

fn attr(key: &str) -> Field {
    Field::Attribute {
        scope: AttrScope::Span,
        key: key.to_string(),
    }
}

/// A `Value::Duration`, taken from a parsed query — `Duration::from_nanos`
/// is crate-private, so the parser is the only constructor a test has.
fn duration_value(query: &str) -> Value {
    match filter_body(query) {
        FieldExpr::Binary { rhs, .. } => match *rhs {
            FieldExpr::Literal(v @ Value::Duration(_)) => v,
            other => panic!("{query}: expected a duration literal, got {other}"),
        },
        other => panic!("{query}: expected a comparison, got {other}"),
    }
}

fn leaf_text(field: &Field, op: ComparisonOp, value: &Value) -> String {
    compile_span_leaf(field, op, value)
        .unwrap_or_else(|e| panic!("{field} {op} {value} must compile: {e}"))
        .sql()
        .to_string()
}

// ---------------------------------------------------------------------
// the operator set, for the two generated matrices
// ---------------------------------------------------------------------

/// Every `ComparisonOp` the language has. **The compile gate is
/// [`op_is_ordered`]**, whose `match` has no wildcard arm: a ninth variant
/// fails to compile until it is classified. This array is the iteration
/// order and `the_four_ordered_operators_are_a_complement` checks the two
/// classes partition it.
const ALL_OPS: [ComparisonOp; 8] = [
    ComparisonOp::Eq,
    ComparisonOp::Neq,
    ComparisonOp::Gt,
    ComparisonOp::Gte,
    ComparisonOp::Lt,
    ComparisonOp::Lte,
    ComparisonOp::Re,
    ComparisonOp::Nre,
];

/// **No wildcard arm**: a ninth `ComparisonOp` variant fails to compile
/// here rather than being skipped by `T-C6b`.
fn op_is_ordered(op: ComparisonOp) -> bool {
    match op {
        ComparisonOp::Gt | ComparisonOp::Gte | ComparisonOp::Lt | ComparisonOp::Lte => true,
        ComparisonOp::Eq | ComparisonOp::Neq | ComparisonOp::Re | ComparisonOp::Nre => false,
    }
}

/// The four ordered operators, as the COMPLEMENT of the four that are not
/// — `pulsus_traceql` offers no constant for it, and a list written out
/// here is how an earlier draft of this case used `>` twice and `<` not at
/// all.
fn ordered_ops() -> Vec<ComparisonOp> {
    ALL_OPS
        .into_iter()
        .filter(|op| op_is_ordered(*op))
        .collect()
}

#[test]
fn the_four_ordered_operators_are_a_complement() {
    for (i, operator) in ALL_OPS.iter().enumerate() {
        for later in &ALL_OPS[i + 1..] {
            assert_ne!(operator, later, "ALL_OPS lists an operator twice");
        }
    }
    let not_ordered: Vec<ComparisonOp> = ALL_OPS
        .into_iter()
        .filter(|op| !op_is_ordered(*op))
        .collect();
    assert_eq!(
        not_ordered,
        vec![
            ComparisonOp::Eq,
            ComparisonOp::Neq,
            ComparisonOp::Re,
            ComparisonOp::Nre
        ]
    );
    assert_eq!(ordered_ops().len() + not_ordered.len(), ALL_OPS.len());
    assert_eq!(ordered_ops().len(), 4);
}

// ---------------------------------------------------------------------
// T-C1 — the static keywords' digits, which do not go through `f64`
// ---------------------------------------------------------------------

/// `T-C1`: `maxInt` and `minInt` arrive as ordinary decimal literals and
/// must render as their own digits. `render_num(parse_num("9223372036854775807"))`
/// is `9223372036854776000` — one more than `2^63 - 1`, which ClickHouse
/// types `UInt64` — so a rendering that goes through `f64` is visible in
/// the text even where no answer distinguishes it (`minInt`'s case).
#[test]
fn t_c1_the_static_integer_keywords_render_their_own_digits() {
    let max = rendered(r#"{ span.a < maxInt }"#);
    assert_eq!(max, numeric_pair_text("<", "9223372036854775807"));
    assert_eq!(
        max.matches("9223372036854775807").count(),
        4,
        "the digit string appears once per typed variant: {max}"
    );
    let min = rendered(r#"{ span.a = minInt }"#);
    assert_eq!(min, numeric_pair_text("=", "-9223372036854775808"));
    assert_eq!(
        min.matches("-9223372036854775808").count(),
        4,
        "the digit string appears once per typed variant: {min}"
    );
}

// ---------------------------------------------------------------------
// T-C2 — the attribute path, twice escaped
// ---------------------------------------------------------------------

/// `T-C2`: the writer's own JSON-path escape, then the identifier quote.
/// Neither is optional and the order is not free — escaping `%` first is
/// what keeps the key spelled `a%2Eb` off the key `a.b`'s stored path.
#[test]
fn t_c2_the_attribute_path_carries_both_escapes() {
    let dotted = leaf_text(
        &attr("http.response.status_code"),
        ComparisonOp::Eq,
        &Value::Number("200".to_string()),
    );
    assert!(
        dotted.contains("attrs.`http%2Eresponse%2Estatus_code`"),
        "{dotted}"
    );

    // A client-chosen OTLP key becomes a SQL IDENTIFIER here for the first
    // time. Unescaped, `attrs.`a`b`` is `Code: 62 ... Back quoted string is
    // not closed`.
    let backtick = leaf_text(
        &attr("a`b"),
        ComparisonOp::Eq,
        &Value::Number("1".to_string()),
    );
    assert!(backtick.contains("attrs.`a\\`b`"), "{backtick}");

    let escaped_percent = leaf_text(
        &attr("a%2Eb"),
        ComparisonOp::Eq,
        &Value::Number("1".to_string()),
    );
    let dot_key = leaf_text(
        &attr("a.b"),
        ComparisonOp::Eq,
        &Value::Number("1".to_string()),
    );
    assert!(
        escaped_percent.contains("attrs.`a%252Eb`"),
        "{escaped_percent}"
    );
    assert!(dot_key.contains("attrs.`a%2Eb`"), "{dot_key}");
    assert_ne!(
        escaped_percent, dot_key,
        "the key `a%2Eb` and the key `a.b` must not share a stored path"
    );
}

// ---------------------------------------------------------------------
// T-C3 / T-C4 — the window, and the one place it composes with a predicate
// ---------------------------------------------------------------------

/// `T-C3`: the three clauses the span table's read carries, each rendered
/// from one `WindowSql`.
///
/// Two of them differ in shape from the issue's own text, and both
/// differences are decisions already taken: the bucket bound divides
/// **server-side** so the reader never reproduces `intDiv`'s rounding, and
/// the day clause carries the explicit `'UTC'` that makes it
/// byte-identical to `spans`' own `PARTITION BY` — without it the
/// expression is a different one and the partition prune is lost.
/// A quote in an attribute value is escaped in every literal the
/// predicate renders, so the value cannot end the string (moved from the
/// previous filter compiler's tests, issue #602 part 3a).
#[test]
fn injection_attempt_in_an_attr_value_is_neutralized() {
    let sql = rendered(r#"{ span.k = "x'; DROP TABLE spans; --" }"#);
    let escaped = r"'x\'; DROP TABLE spans; --'";
    assert_eq!(
        sql.matches(escaped).count(),
        2,
        "two escaped literals: {sql}"
    );
    assert_eq!(
        sql.matches("DROP TABLE").count(),
        2,
        "no literal other than the two escaped ones: {sql}"
    );
}

#[test]
fn t_c3_the_span_tables_three_window_clauses() {
    let window = t_b1_window();
    assert_eq!(
        window.span_time_clause(),
        "start_ns >= 1790094846486853636 AND start_ns < 1790094846486853637"
    );
    assert_eq!(
        window.span_bucket_clause(),
        "intDiv(start_ns, 300000000000) BETWEEN intDiv(1790094846486853636, 300000000000) AND \
         intDiv(1790094846486853636, 300000000000)"
    );
    assert_eq!(
        window.span_day_clause(),
        "toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND \
         toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22')"
    );
}

/// `T-C4`: the whole membership statement, byte for byte — the ONE place a
/// window and a predicate compose, so the text frozen here is the text the
/// live suite ran.
#[test]
fn t_c4_the_membership_statement_is_frozen_whole() {
    let predicate =
        compile_span_predicate(&filter_body(r#"{ span.http.response.status_code != 200 }"#))
            .expect("T-A1 compiles");
    assert_eq!(
        span_membership_sql(empty_term(), "spans", t_b1_window(), &predicate),
        format!(
            "SELECT lower(hex(span_id)) AS id\n\
         FROM spans\n\
         WHERE org_id = '' AND start_ns >= 1790094846486853636 AND start_ns < 1790094846486853637\n\
         \x20 AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790094846486853636, 300000000000) \
         AND intDiv(1790094846486853636, 300000000000)\n\
         \x20 AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-09-22') AND \
         toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-09-22')\n\
         \x20 AND ({})\n\
         ORDER BY id",
            numeric_pair_at("attrs.`http%2Eresponse%2Estatus_code`", "!=", "200")
        )
    );
}

// ---------------------------------------------------------------------
// T-C5 — every out-of-scope construct refuses, naming itself
// ---------------------------------------------------------------------

/// The intrinsics this compiler serves. Every other `Intrinsic` variant is
/// #594's and must REFUSE rather than compile something wrong.
const IN_SCOPE_INTRINSICS: [Intrinsic; 21] = [
    Intrinsic::NestedSetParent,
    Intrinsic::NestedSetLeft,
    Intrinsic::NestedSetRight,
    Intrinsic::TraceDuration,
    Intrinsic::RootName,
    Intrinsic::RootServiceName,
    Intrinsic::ChildCount,
    Intrinsic::Name,
    Intrinsic::Duration,
    Intrinsic::Status,
    Intrinsic::Kind,
    Intrinsic::StatusMessage,
    Intrinsic::SpanId,
    Intrinsic::ParentId,
    Intrinsic::TraceId,
    Intrinsic::InstrumentationName,
    Intrinsic::InstrumentationVersion,
    Intrinsic::EventName,
    Intrinsic::EventTimeSinceStart,
    Intrinsic::LinkSpanId,
    Intrinsic::LinkTraceId,
];

/// The issue each out-of-scope intrinsic is refused with, and `None` for
/// the fourteen this compiler serves. **No wildcard arm**: a new
/// `Intrinsic` variant fails to compile here until it is classified.
fn intrinsic_target(intrinsic: Intrinsic) -> Option<&'static str> {
    match intrinsic {
        Intrinsic::Name
        | Intrinsic::Duration
        | Intrinsic::Status
        | Intrinsic::Kind
        | Intrinsic::StatusMessage
        | Intrinsic::SpanId
        | Intrinsic::ParentId
        | Intrinsic::TraceId
        | Intrinsic::InstrumentationName
        | Intrinsic::InstrumentationVersion
        | Intrinsic::EventName
        | Intrinsic::EventTimeSinceStart
        | Intrinsic::LinkSpanId
        | Intrinsic::LinkTraceId
        | Intrinsic::ChildCount
        | Intrinsic::TraceDuration
        | Intrinsic::RootName
        | Intrinsic::RootServiceName
        | Intrinsic::NestedSetParent
        | Intrinsic::NestedSetLeft
        | Intrinsic::NestedSetRight => None,
    }
}

/// Section 2's refusal: a `resource.` field compiled with no context.
const RESOURCE_NEEDS_WINDOW: &str = "the \"resource.\" attribute scope needs the request window: \
                                     compile it with compile_span_predicate_in (issue #589)";

/// Part 2 section 5.1's refusal: a `.` field compiled with no context.
const UNSCOPED_NEEDS_WINDOW: &str = "the \".\" attribute scope needs the request window: \
                                     compile it with compile_span_predicate_in (issue #589)";

/// `T-C5`: driven from `Intrinsic::ALL` and `AttrScope::ALL`, which the
/// `enum_with_all!` macro generates from the same token list as the
/// variants — so a new variant fails this test rather than being skipped.
///
/// Each refusal's issue is asserted as the whole `(issue …)` suffix: a
/// bare `#589` would also match the wrong part.
#[test]
fn t_c5_every_out_of_scope_field_refuses_and_names_itself() {
    let mut out_of_scope = 0usize;
    for intrinsic in Intrinsic::ALL.iter().copied() {
        let got = compile_span_leaf(
            &Field::Intrinsic(intrinsic),
            ComparisonOp::Eq,
            &Value::String("x".to_string()),
        );
        let Some(target) = intrinsic_target(intrinsic) else {
            assert!(
                !matches!(got, Err(PlanError::UnsupportedField(_))),
                "{intrinsic} is served but refused as unsupported: {got:?}"
            );
            continue;
        };
        out_of_scope += 1;
        match got {
            Err(PlanError::UnsupportedField(msg)) => assert!(
                msg.contains(&intrinsic.to_string()) && msg.ends_with(&format!("(issue {target})")),
                "{intrinsic}: the refusal must name the construct and end `(issue {target})`, \
                 got {msg:?}"
            ),
            other => panic!("{intrinsic} must be UnsupportedField, got {other:?}"),
        }
    }
    assert_eq!(
        out_of_scope + IN_SCOPE_INTRINSICS.len(),
        Intrinsic::ALL.len(),
        "every intrinsic is either in scope or refused — a new variant belongs in one list"
    );
    for intrinsic in IN_SCOPE_INTRINSICS {
        assert_eq!(intrinsic_target(intrinsic), None, "{intrinsic}");
    }

    let mut visited_scopes = 0usize;
    for scope in AttrScope::ALL.iter().copied() {
        let got = compile_span_leaf(
            &Field::Attribute {
                scope,
                key: "k".to_string(),
            },
            ComparisonOp::Eq,
            &Value::String("x".to_string()),
        );
        visited_scopes += 1;
        match scope {
            AttrScope::Span | AttrScope::Instrumentation | AttrScope::Event | AttrScope::Link => {
                assert!(got.is_ok(), "{scope} compiles with no context: {got:?}");
            }
            AttrScope::Resource => {
                assert_eq!(
                    got.map(|p| p.sql().to_string()),
                    Err(PlanError::UnsupportedField(
                        RESOURCE_NEEDS_WINDOW.to_string()
                    )),
                    "resource. with no context"
                );
            }
            AttrScope::Unscoped => {
                assert_eq!(
                    got.map(|p| p.sql().to_string()),
                    Err(PlanError::UnsupportedField(
                        UNSCOPED_NEEDS_WINDOW.to_string()
                    )),
                    ". with no context"
                );
            }
        }
    }
    assert_eq!(visited_scopes, AttrScope::ALL.len());

    // The expression-level constructs part 3c serves now compile.
    for query in [
        r#"{ span.a + 1 = 2 }"#,
        r#"{ 1 = 1 }"#,
        r#"{ (span.a = 1) = true }"#,
        r#"{ !span.a = span.b }"#,
    ] {
        let got = compile_span_predicate(&filter_body(query)).map(|p| p.sql().to_string());
        assert!(got.is_ok(), "{query} must compile: {got:?}");
    }

    // The expression-level constructs part 3e serves now compile; `.a`
    // needs the window, so every row is compiled in a context.
    for query in [
        r#"{ event.a = span.b + 1 }"#,
        r#"{ event.a + 1 = 2 }"#,
        r#"{ !event.a = span.b }"#,
        r#"{ .a + 1 = 2 }"#,
    ] {
        let got =
            compile_span_predicate_in(&filter_body(query), &ctx()).map(|p| p.sql().to_string());
        assert!(got.is_ok(), "{query} must compile: {got:?}");
    }
    assert_eq!(
        compile_span_predicate(&FieldExpr::Literal(Value::Number("5".to_string())))
            .map(|p| p.sql().to_string()),
        Err(PlanError::TypeMismatch(
            "a non-boolean literal is not a predicate".to_string()
        )),
        "{{ 5 }}, which the validator rejects first and nothing will serve"
    );
}

// ---------------------------------------------------------------------
// T-C6 / T-C6b — the refusals that are kept
// ---------------------------------------------------------------------

/// `T-C6`: the fixed refusals, each message compared byte for byte against
/// the previous filter compiler's text, which went with the previous
/// metrics SQL (#602 part 3a).
///
/// `{ duration =~ "x" }` takes the OPERAND message, not the operator one:
/// the previous filter compiler checked the value before the operator and
/// this compiler keeps that order. The
/// operator message is reachable only with a duration operand, asserted
/// below through the leaf.
#[test]
fn t_c6_the_fixed_refusals_keep_their_messages() {
    for (query, message) in [
        (
            r#"{ duration > 100 }"#,
            "duration requires a duration literal",
        ),
        (
            r#"{ duration =~ "x" }"#,
            "duration requires a duration literal",
        ),
        (r#"{ name = 5 }"#, "name requires a string value"),
        (r#"{ status > ok }"#, "status supports only = and !="),
        (r#"{ kind > internal }"#, "kind supports only = and !="),
        (
            r#"{ span.k > true }"#,
            "attribute \"k\" does not support operator > on this value type",
        ),
        (
            r#"{ span.k > error }"#,
            "attribute \"k\" does not support operator > on this value type",
        ),
    ] {
        assert_eq!(
            refusal(query),
            PlanError::TypeMismatch(message.to_string()),
            "{query}"
        );
    }
    assert_eq!(
        compile_span_leaf(
            &Field::Intrinsic(Intrinsic::Duration),
            ComparisonOp::Re,
            &duration_value(r#"{ duration > 1ns }"#),
        )
        .expect_err("a regex operator on duration is refused"),
        PlanError::TypeMismatch("duration does not support regex operators".to_string())
    );
    // Issue #493: a `status` or `kind` keyword against an attribute is no
    // match, under `=` and `!=`, not a refusal.
    for query in [r#"{ span.k = error }"#, r#"{ span.k != server }"#] {
        assert_eq!(rendered(query), "false", "{query}");
    }
}

/// `T-C6b`: the two carved-out fields' refusal matrix, as a CROSS PRODUCT
/// rather than a list of queries — `docs/api.md:1118` says of them that
/// "any ordered comparison at those fields stay `400`", and a list is how
/// an earlier draft used `>` twice and `<` not at all.
#[test]
fn t_c6b_the_carved_out_fields_refuse_every_ordered_comparison() {
    const CARVED_OUT: [Intrinsic; 2] = [
        Intrinsic::InstrumentationName,
        Intrinsic::InstrumentationVersion,
    ];
    let operands = [
        Value::String("j".to_string()),
        Value::Number("5".to_string()),
    ];
    let mut seen = 0usize;
    for field in CARVED_OUT {
        for op in ordered_ops() {
            for value in &operands {
                let err = compile_span_leaf(&Field::Intrinsic(field), op, value)
                    .expect_err("an ordered comparison at a carved-out field is a 400");
                assert_eq!(
                    err,
                    PlanError::TypeMismatch(format!("{field} supports only = != =~ !~")),
                    "{field} {op} {value:?}"
                );
                seen += 1;
            }
        }
    }
    assert_eq!(
        seen,
        CARVED_OUT.len() * ordered_ops().len() * operands.len()
    );
}

// ---------------------------------------------------------------------
// T-C8 — the shapes at those same fields that are NOT refusals
// ---------------------------------------------------------------------

/// `T-C8`: a cross-type `=`/`!=` at a carved-out field folds to the
/// literal `false`, and an ordered comparison on a STRING renders — it is
/// a reference `200` (`crates/pulsus-traceql/src/validate.rs:767-770`) and
/// our own validator accepts it, so the shipped compiler's `400` there was
/// strictness this pass must not inherit.
#[test]
fn t_c8_the_shapes_that_render_rather_than_refuse() {
    assert_eq!(rendered(r#"{ instrumentation:name = 5 }"#), "false");
    assert_eq!(rendered(r#"{ instrumentation:version != 5 }"#), "false");
    assert_eq!(rendered(r#"{ name > "a" }"#), "name > 'a'");
    assert_eq!(
        rendered(r#"{ span.k >= "a" }"#),
        "(coalesce(attrs.`k`.:String >= 'a', false) OR arrayExists(ae -> coalesce(ae >= 'a', \
         false), attrs.`k`.:`Array(Nullable(String))`))"
    );
}

// ---------------------------------------------------------------------
// T-C9 / T-C10 — the three id columns
// ---------------------------------------------------------------------

/// `T-C9`: the literal is lowercased for `=`/`!=` and for nothing else,
/// and the raw-byte fast path carries the OPERATOR — an earlier draft
/// admitted `!=` to that path and then rendered `=`, which inverts all
/// three id columns' answers.
#[test]
fn t_c9_the_id_columns_fast_path_keeps_its_operator_and_lowercases_only_equality() {
    assert_eq!(
        rendered(r#"{ span:id = "0A1B2C3D4E5F60A1" }"#),
        "span_id = unhex('0a1b2c3d4e5f60a1')"
    );
    assert_eq!(
        rendered(r#"{ span:id != "0A1B2C3D4E5F60A1" }"#),
        "span_id != unhex('0a1b2c3d4e5f60a1')"
    );
    assert_eq!(
        rendered(r#"{ span:parentID != "0A1B2C3D4E5F60A1" }"#),
        "parent_span_id != unhex('0a1b2c3d4e5f60a1')"
    );
    assert_eq!(
        rendered(r#"{ trace:id != "0A1B2C3D4E5F60710A1B2C3D4E5F6071" }"#),
        "trace_id != toFixedString(unhex('0a1b2c3d4e5f60710a1b2c3d4e5f6071'), 16)"
    );
    // A regex may be deliberately case-sensitive, so the pattern's case
    // survives and the key read is NOT taken.
    assert_eq!(
        rendered(r#"{ span:id =~ "0A1B.*" }"#),
        "match(lower(hex(span_id)), '^(?:0A1B.*)$')"
    );
    // The width guard: `unhex('')` is zero bytes and a `FixedString`
    // right-pads, so dropping it makes `= ""` equal every root span.
    let empty = rendered(r#"{ span:parentID = "" }"#);
    assert_eq!(empty, "lower(hex(parent_span_id)) = ''");
    assert!(!empty.contains("unhex"), "{empty}");
}

/// `T-C10`: an ordered operator never takes the key read. No answer on
/// either fixture distinguishes `lower(hex(col)) <op> S` from a
/// `FixedString` comparison — hex encoding preserves order — so this text
/// is the only instrument.
#[test]
fn t_c10_an_ordered_id_comparison_is_lexicographic_on_hex_text() {
    let text = rendered(r#"{ span:id < "0a1b2c3d4e5f60a4" }"#);
    assert_eq!(text, "lower(hex(span_id)) < '0a1b2c3d4e5f60a4'");
    assert!(!text.contains("unhex"), "{text}");
    assert!(!text.contains("FixedString"), "{text}");
}

// ---------------------------------------------------------------------
// T-C11 — the literal on the left
// ---------------------------------------------------------------------

/// `T-C11`: a literal on the left mirrors the operator, so the two
/// spellings are one rendering.
#[test]
fn t_c11_a_literal_on_the_left_mirrors_the_operator() {
    assert_eq!(
        rendered(r#"{ 500 <= span.http.response.status_code }"#),
        rendered(r#"{ span.http.response.status_code >= 500 }"#)
    );
    assert_eq!(
        rendered(r#"{ 200 != span.http.response.status_code }"#),
        rendered(r#"{ span.http.response.status_code != 200 }"#)
    );
}

// =====================================================================
// Issue #589 part 1 — resource and instrumentation conditions, and the
// boolean operators, text only
// =====================================================================

/// `T-B1`'s window and the unqualified resource table: what every
/// resource leaf below is compiled against.
fn ctx() -> PredicateCtx<'static> {
    PredicateCtx {
        window: t_b1_window(),
        spans_table: "spans",
        resources_table: "resources",
        indexed: &[],
        tenant: empty_term(),
    }
}

/// `R(p)` — section 3.1's resource subquery, from `W`'s own day bound.
fn r_of(condition: &str) -> String {
    format!(
        "resource_id IN (SELECT resource_id FROM resources WHERE org_id = '' AND {} AND ({condition}))",
        t_b1_window().resources_day_clause()
    )
}

/// The predicate text `query` compiles to with [`ctx`].
fn rendered_in(query: &str) -> String {
    compile_span_predicate_in(&filter_body(query), &ctx())
        .unwrap_or_else(|e| panic!("{query} must compile in a context: {e}"))
        .sql()
        .to_string()
}

fn scoped(scope: AttrScope, key: &str) -> Field {
    Field::Attribute {
        scope,
        key: key.to_string(),
    }
}

/// The four operand kinds the cross products run every operator against.
fn cross_operands() -> [Value; 4] {
    [
        Value::String("v".to_string()),
        Value::Number("3".to_string()),
        duration_value(r#"{ duration > 1s }"#),
        Value::Bool(true),
    ]
}

/// One cross-product cell: the span leaf, and the same leaf at `scope`.
/// `None` is the truthiness cell, `{ <scope>k }`.
fn cell(
    scope: AttrScope,
    cell: Option<(ComparisonOp, &Value)>,
    with_ctx: bool,
) -> (Result<String, PlanError>, Result<String, PlanError>) {
    let text = |r: Result<pulsus_read::traces::spans::predicate::SpanPredicate, PlanError>| {
        r.map(|p| p.sql().to_string())
    };
    match cell {
        Some((op, value)) => {
            let span = text(compile_span_leaf(&attr("k"), op, value));
            let other = if with_ctx {
                text(compile_span_leaf_in(&scoped(scope, "k"), op, value, &ctx()))
            } else {
                text(compile_span_leaf(&scoped(scope, "k"), op, value))
            };
            (span, other)
        }
        None => {
            let span = text(compile_span_predicate(&FieldExpr::Field(attr("k"))));
            let expr = FieldExpr::Field(scoped(scope, "k"));
            let other = if with_ctx {
                text(compile_span_predicate_in(&expr, &ctx()))
            } else {
                text(compile_span_predicate(&expr))
            };
            (span, other)
        }
    }
}

/// Every cell of the cross product: `ALL_OPS` × [`cross_operands`], then
/// truthiness.
fn cross_cells() -> Vec<Option<(ComparisonOp, Value)>> {
    let mut out: Vec<Option<(ComparisonOp, Value)>> = Vec::new();
    for op in ALL_OPS {
        for value in cross_operands() {
            out.push(Some((op, value)));
        }
    }
    out.push(None);
    out
}

// ---------------------------------------------------------------------
// T-C12 — the resource cross product
// ---------------------------------------------------------------------

/// `T-C12`: where `span.k` renders `L`, `resource.k` renders `R(pos(L))`,
/// or `NOT (R(pos(L)))` when `L` is negated — the negation is OUTSIDE the
/// subquery. Where `span.k` is refused, `resource.k` is refused with the
/// same error.
#[test]
fn t_c12_a_resource_leaf_is_the_span_leaf_inside_the_subquery() {
    let mut seen = 0usize;
    for case in cross_cells() {
        let (span, resource) = cell(
            AttrScope::Resource,
            case.as_ref().map(|(op, v)| (*op, v)),
            true,
        );
        seen += 1;
        let want = match span {
            Ok(l) => Ok(match l.strip_prefix("NOT ") {
                Some(pos) => format!("NOT ({})", r_of(pos)),
                None => r_of(&l),
            }),
            Err(e) => Err(e),
        };
        assert_eq!(resource, want, "{case:?}");
    }
    assert_eq!(seen, ALL_OPS.len() * 4 + 1);

    assert_eq!(
        rendered_in(r#"{ resource.k != nil }"#),
        r_of(
            "dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )
    );
    assert_eq!(
        rendered_in(r#"{ resource.k = nil }"#),
        format!(
            "NOT ({})",
            r_of(
                "dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
            )
        )
    );
}

// ---------------------------------------------------------------------
// T-C13 — the instrumentation cross product
// ---------------------------------------------------------------------

/// `T-C13`: `instrumentation.k` is `span.k` with the root `scope_attrs.`
/// in place of `attrs.`, for every cell. It needs no context.
#[test]
fn t_c13_an_instrumentation_leaf_is_the_span_leaf_on_scope_attrs() {
    let mut seen = 0usize;
    for case in cross_cells() {
        let (span, scope) = cell(
            AttrScope::Instrumentation,
            case.as_ref().map(|(op, v)| (*op, v)),
            false,
        );
        seen += 1;
        let want = span.map(|l| l.replace("attrs.`", "scope_attrs.`"));
        assert_eq!(scope, want, "{case:?}");
    }
    assert_eq!(seen, ALL_OPS.len() * 4 + 1);

    assert_eq!(
        rendered(r#"{ instrumentation.k != nil }"#),
        "(dynamicType(scope_attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
    );
    assert_eq!(
        rendered(r#"{ instrumentation.k = nil }"#),
        "NOT (dynamicType(scope_attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
    );

    // `T-T9`'s compile half.
    let build = rendered(r#"{ instrumentation.otel.scope.build = "release" }"#);
    assert_eq!(
        build,
        "(coalesce(scope_attrs.`otel%2Escope%2Ebuild`.:String = 'release', false) OR \
         has(scope_attrs.`otel%2Escope%2Ebuild`.:`Array(Nullable(String))`, 'release'))"
    );
    assert_eq!(
        build.matches("attrs.`").count(),
        build.matches("scope_attrs.`").count(),
        "every attribute path is under scope_attrs: {build}"
    );
}

// ---------------------------------------------------------------------
// T-C14 — `resource.service.name`
// ---------------------------------------------------------------------

/// `T-C14`: section 3.3's table, byte for byte. Every string and regex
/// comparison is gated on the value having been stored as a string, and
/// a negation goes outside the gate.
#[test]
fn t_c14_the_service_name_reads_the_span_row_gated_on_its_type() {
    let svc = scoped(AttrScope::Resource, "service.name");
    let leaf = |op: ComparisonOp, v: Value| {
        compile_span_leaf_in(&svc, op, &v, &ctx()).map(|p| p.sql().to_string())
    };
    let string = |t: &str| Value::String(t.to_string());
    let number = |t: &str| Value::Number(t.to_string());

    // Issue #493: the span row where it holds a string, the resource row
    // otherwise, each a disjunct of its own.
    let path = "attrs.`service%2Ename`";
    let sa = format!("{path}.:`Array(Nullable(String))`");
    let ba = format!("{path}.:`Array(Nullable(Bool))`");
    // Every operator, `!=` and `!~` included, holds on a value of the
    // literal's type, any element (issue #493): no half is negated.
    let any_s = |cond: &str| format!("arrayExists(ae -> coalesce({cond}, false), {sa})");
    let eq_svc = format!("(coalesce({path}.:String = 'svc', false) OR has({sa}, 'svc'))");
    let re_sv = format!(
        "(coalesce(match({path}.:String, '^(?:sv.*)$'), false) OR {})",
        any_s("match(ae, '^(?:sv.*)$')")
    );
    assert_eq!(
        leaf(ComparisonOp::Eq, string("svc")),
        Ok(svc_split("service = 'svc'", &r_of(&eq_svc)))
    );
    assert_eq!(
        leaf(ComparisonOp::Neq, string("svc")),
        Ok(svc_split(
            "service != 'svc'",
            &r_of(&format!(
                "(coalesce({path}.:String != 'svc', false) OR {})",
                any_s("ae != 'svc'")
            ))
        ))
    );
    assert_eq!(
        leaf(ComparisonOp::Re, string("sv.*")),
        Ok(svc_split("match(service, '^(?:sv.*)$')", &r_of(&re_sv)))
    );
    assert_eq!(
        leaf(ComparisonOp::Nre, string("sv.*")),
        Ok(svc_split(
            "NOT match(service, '^(?:sv.*)$')",
            &r_of(&format!(
                "(coalesce(NOT match({path}.:String, '^(?:sv.*)$'), false) OR {})",
                any_s("NOT match(ae, '^(?:sv.*)$')")
            ))
        ))
    );
    for op in ordered_ops() {
        assert_eq!(
            leaf(op, string("svc")),
            Ok(svc_split(
                &format!("service {op} 'svc'"),
                &r_of(&format!(
                    "(coalesce({path}.:String {op} 'svc', false) OR {})",
                    any_s(&format!("ae {op} 'svc'"))
                ))
            )),
            "{op}"
        );
    }
    // A number or boolean literal matches no span row's string, `!=`
    // included (issue #476); the resource row's half reads the value as
    // any resource key's.
    for op in [ComparisonOp::Eq, ComparisonOp::Neq]
        .into_iter()
        .chain(ordered_ops())
    {
        assert_eq!(
            leaf(op, number("5")),
            Ok(svc_split(
                "false",
                &r_of(&numeric_pair_at(path, &op.to_string(), "5"))
            )),
            "{op}"
        );
    }
    let eq_true = format!("(coalesce({path}.:Bool = true, false) OR has({ba}, true))");
    assert_eq!(
        leaf(ComparisonOp::Eq, Value::Bool(true)),
        Ok(svc_split("false", &r_of(&eq_true)))
    );
    assert_eq!(
        leaf(ComparisonOp::Neq, Value::Bool(true)),
        Ok(svc_split(
            "false",
            &r_of(&format!(
                "(coalesce({path}.:Bool != true, false) OR \
                 arrayExists(ae -> coalesce(ae != true, false), {ba}))"
            ))
        ))
    );
    for op in [ComparisonOp::Re, ComparisonOp::Nre] {
        assert_eq!(
            leaf(op, number("5")),
            Err(PlanError::TypeMismatch(
                "resource.service.name requires a string value".to_string()
            )),
            "{op}"
        );
    }
    // The refusal again, from the query text.
    assert_eq!(
        refusal_in(r#"{ resource.service.name =~ 5 }"#),
        PlanError::TypeMismatch("resource.service.name requires a string value".to_string())
    );

    // Truthiness reads the resource row's boolean; presence is the span
    // row's string type or the resource row's value.
    assert_eq!(
        rendered_in(r#"{ resource.service.name }"#),
        svc_split(
            "false",
            &r_of(&format!("coalesce({path}.:Bool = true, false)"))
        )
    );
    let present = format!(
        "(service_type = 'string' OR {})",
        r_of(&format!(
            "dynamicType({path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        ))
    );
    assert_eq!(rendered_in(r#"{ resource.service.name != nil }"#), present);
    assert_eq!(
        rendered_in(r#"{ resource.service.name = nil }"#),
        format!("NOT ({present})")
    );
}

/// The error `query` is refused with in [`ctx`].
fn refusal_in(query: &str) -> PlanError {
    match compile_span_predicate_in(&filter_body(query), &ctx()) {
        Err(e) => e,
        Ok(p) => panic!("{query} must be refused, it compiled to `{}`", p.sql()),
    }
}

// ---------------------------------------------------------------------
// T-C15 — the subquery, the context and the window
// ---------------------------------------------------------------------

/// `T-C15`: the subquery is inline text carrying `W`'s own day bound;
/// with no context a resource field is refused; and a predicate compiled
/// for one window cannot be composed with another.
#[test]
fn t_c15_a_resource_leaf_carries_its_window_inline() {
    assert_eq!(
        rendered_in(r#"{ resource.k8s.pod.name = "payment-a" }"#),
        "resource_id IN (SELECT resource_id FROM resources WHERE org_id = '' AND \
         day >= toDate(fromUnixTimestamp64Nano(1790094846486853636), 'UTC') \
         AND day <= toDate(fromUnixTimestamp64Nano(1790094846486853636), 'UTC') AND \
         ((coalesce(attrs.`k8s%2Epod%2Ename`.:String = 'payment-a', false) OR \
         has(attrs.`k8s%2Epod%2Ename`.:`Array(Nullable(String))`, 'payment-a'))))"
    );
    assert_eq!(
        refusal(r#"{ resource.k8s.pod.name = "payment-a" }"#),
        PlanError::UnsupportedField(RESOURCE_NEEDS_WINDOW.to_string())
    );
    // The same window composes.
    let predicate = compile_span_predicate_in(
        &filter_body(r#"{ resource.k8s.pod.name = "payment-a" }"#),
        &ctx(),
    )
    .expect("compiles");
    assert!(
        span_membership_sql(empty_term(), "spans", t_b1_window(), &predicate)
            .contains("resource_id IN")
    );
}

#[test]
#[should_panic(expected = "different window")]
fn t_c15_a_resource_predicate_refuses_another_window() {
    let predicate = compile_span_predicate_in(
        &filter_body(r#"{ resource.k8s.pod.name = "payment-a" }"#),
        &ctx(),
    )
    .expect("compiles");
    let other = WindowSql::start_closed_end_open(T_B1_START, T_B1_END + 1);
    let _ = span_membership_sql(empty_term(), "spans", other, &predicate);
}

// ---------------------------------------------------------------------
// T-C16 / T-C17 — the operators
// ---------------------------------------------------------------------

/// `T-C16`: every operand parenthesised once, so the SQL grouping is the
/// parse tree's and SQL's own `AND`-before-`OR` never applies.
#[test]
fn t_c16_the_operators_keep_the_parse_trees_grouping() {
    let first = rendered(r#"{ span.a = 1 }"#);
    let second = rendered(r#"{ span.b = 2 }"#);
    let third = rendered(r#"{ span.c = 3 }"#);
    assert_eq!(
        rendered(r#"{ span.a = 1 && span.b = 2 }"#),
        format!("({first}) AND ({second})")
    );
    assert_eq!(
        rendered(r#"{ span.a = 1 || span.b = 2 }"#),
        format!("({first}) OR ({second})")
    );
    assert_eq!(
        rendered(r#"{ span.a = 1 || span.b = 2 && span.c = 3 }"#),
        format!("(({first}) OR ({second})) AND ({third})")
    );
    assert_eq!(rendered(r#"{ !(span.a = 1) }"#), format!("NOT ({first})"));
}

/// `T-C17`: `!=` at resource scope is the span leaf inside the subquery,
/// never `NOT` of the equality, which a resource lacking the key, an empty
/// array or an array of another type would satisfy (issue #493).
#[test]
fn t_c17_a_resource_inequality_is_the_span_leaf_in_the_subquery() {
    let span = rendered(r#"{ span.k != "v" }"#);
    assert!(!span.starts_with("NOT "), "{span}");
    assert_eq!(rendered_in(r#"{ resource.k != "v" }"#), r_of(&span));
}

// ---------------------------------------------------------------------
// T-C18 — `!` over a bare field
// ---------------------------------------------------------------------

/// The demand condition and message for `!<root>.<key>` at span or
/// instrumentation scope.
fn demand(path: &str, field: &str) -> String {
    format!(
        "throwIf(dynamicType({path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType({path}) != 'Bool', \
         'expression (!{field}) expected a boolean')"
    )
}

/// `T-C18`: `{ !f }` matches only `false`, and a present non-boolean
/// fails the statement. Every demand is lifted out of the expression into
/// one `plus`, which does not short-circuit.
#[test]
fn t_c18_not_over_a_bare_field_demands_a_boolean() {
    let path = "attrs.`k`";
    let dk = demand(path, "span.k");
    let t_false = format!("coalesce({path}.:Bool = false, false)");
    let t_true = format!("coalesce({path}.:Bool = true, false)");

    assert_eq!(
        rendered(r#"{ !span.k }"#),
        format!("({dk} + toUInt8({t_false})) = 1")
    );
    assert_eq!(
        rendered(r#"{ !instrumentation.k }"#),
        format!(
            "({} + toUInt8(coalesce(scope_attrs.`k`.:Bool = false, false))) = 1",
            demand("scope_attrs.`k`", "instrumentation.k")
        )
    );
    assert_eq!(
        rendered_in(r#"{ !resource.k }"#),
        format!(
            "(throwIf({}, 'expression (!resource.k) expected a boolean') + toUInt8({})) = 1",
            r_of(
                "dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(attrs.`k`) != 'Bool'"
            ),
            r_of("coalesce(attrs.`k`.:Bool = false, false)")
        )
    );
    let sp = "attrs.`service%2Ename`";
    assert_eq!(
        rendered_in(r#"{ !resource.service.name }"#),
        format!(
            "(throwIf((service_type = 'string' OR {}), \
             'expression (!resource.service.name) expected a boolean') + toUInt8({})) = 1",
            r_of(&format!(
                "dynamicType({sp}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType({sp}) != 'Bool'"
            )),
            svc_split(
                "false",
                &r_of(&format!("coalesce({sp}.:Bool = false, false)"))
            )
        )
    );
    // `(!f) op lit`: `= b` wants `!b`, `!= b` wants `b`, anything else
    // matches nothing — and the demand stays.
    assert_eq!(
        rendered(r#"{ !span.k = true }"#),
        format!("({dk} + toUInt8({t_false})) = 1")
    );
    assert_eq!(
        rendered(r#"{ !span.k != true }"#),
        format!("({dk} + toUInt8({t_true})) = 1")
    );
    assert_eq!(
        rendered(r#"{ !span.k = 1 }"#),
        format!("({dk} + toUInt8(false)) = 1")
    );
    assert_eq!(
        rendered(r#"{ true = !span.k }"#),
        format!("({dk} + toUInt8({t_false})) = 1")
    );
    // Lifted out of a short-circuiting operator.
    assert_eq!(
        rendered(r#"{ true || !span.k }"#),
        format!("({dk} + toUInt8((true) OR ({t_false}))) = 1")
    );
    // One `throwIf` per distinct demand, in pre-order.
    let (first, second) = ("attrs.`a`", "attrs.`b`");
    assert_eq!(
        rendered(r#"{ !span.a && !span.b }"#),
        format!(
            "({} + {} + toUInt8((coalesce({first}.:Bool = false, false)) AND \
             (coalesce({second}.:Bool = false, false)))) = 1",
            demand(first, "span.a"),
            demand(second, "span.b")
        )
    );
    assert_eq!(
        rendered(r#"{ !span.k && !span.k }"#),
        format!("({dk} + toUInt8(({t_false}) AND ({t_false}))) = 1")
    );
    let both = compile_span_predicate(&filter_body(r#"{ !span.a && !span.b }"#)).expect("compiles");
    assert_eq!(
        both.demand_messages(),
        [
            "expression (!span.a) expected a boolean".to_string(),
            "expression (!span.b) expected a boolean".to_string(),
        ]
    );

    // No demand, no wrapper.
    let plain = rendered(r#"{ span.a = 1 }"#);
    assert!(
        !plain.contains("throwIf") && !plain.contains("toUInt8"),
        "{plain}"
    );
    assert!(
        compile_span_predicate(&filter_body(r#"{ span.a = 1 }"#))
            .expect("compiles")
            .demand_messages()
            .is_empty()
    );

    assert_eq!(
        refusal(r#"{ !instrumentation:name }"#),
        PlanError::TypeMismatch(
            "expression (!instrumentation:name) expected a boolean".to_string()
        )
    );

    for query in [
        r#"{ !span.k }"#,
        r#"{ !instrumentation.k }"#,
        r#"{ !span.a && !span.b }"#,
        r#"{ true || !span.k }"#,
    ] {
        assert!(!rendered(query).contains("NOT IN ('None'"), "{query}");
    }
    for query in [r#"{ !resource.k }"#, r#"{ !resource.service.name }"#] {
        assert!(!rendered_in(query).contains("NOT IN ('None'"), "{query}");
    }
}

// =====================================================================
// Issue #589 part 2 — event and link conditions, the four event and link
// intrinsics, and the unscoped `.k` chain, text only
// =====================================================================

/// The five typed reads a span-row attribute text carries, each with the
/// lambda variable an element condition binds it to (section 3.1).
const READS: [(&str, &str); 8] = [
    (".:String", "s"),
    (".:Int64", "i"),
    (".:Float64", "f"),
    (".:Bool", "b"),
    (".:`Array(Nullable(String))`", "sa"),
    (".:`Array(Nullable(Int64))`", "ia"),
    (".:`Array(Nullable(Float64))`", "fa"),
    (".:`Array(Nullable(Bool))`", "ba"),
];

/// This test's own rewrite of the span leaf `span_text` (key `k`) into the
/// element condition over `array` (`events` or `links`): replace each
/// ``attrs.`k`<suffix>`` with its variable, list the variables in
/// first-use order, and wrap in `arrayExists`.
fn element_of(array: &str, span_text: &str) -> String {
    let positive = span_text;
    let needle = "attrs.`k`";
    let mut body = String::new();
    let mut vars: Vec<(&str, &str)> = Vec::new();
    let mut rest = positive;
    while let Some(at) = rest.find(needle) {
        body.push_str(&rest[..at]);
        let after = &rest[at + needle.len()..];
        let (suffix, var) = READS
            .iter()
            .copied()
            .find(|(suffix, _)| after.starts_with(suffix))
            .unwrap_or_else(|| panic!("an untyped read in {span_text}"));
        body.push_str(var);
        if !vars.iter().any(|(_, v)| *v == var) {
            vars.push((suffix, var));
        }
        rest = &after[suffix.len()..];
    }
    body.push_str(rest);
    assert!(!vars.is_empty(), "no attribute read in {span_text}");
    let names: Vec<&str> = vars.iter().map(|(_, v)| *v).collect();
    let args = if names.len() > 1 {
        format!("({})", names.join(", "))
    } else {
        names[0].to_string()
    };
    let arrays: Vec<String> = vars
        .iter()
        .map(|(suffix, _)| format!("{array}.attrs.`k`{suffix}"))
        .collect();
    format!("arrayExists({args} -> {body}, {})", arrays.join(", "))
}

// ---------------------------------------------------------------------
// T-C20 — the element cross product
// ---------------------------------------------------------------------

/// `T-C20`: where `span.k` renders `L`, `event.k` and `link.k` render the
/// test's own rewrite of `L` ([`element_of`]); where `span.k` is refused,
/// they are refused with the same error. `!=` is any element differing,
/// as every other operator (issue #493, measured).
#[test]
fn t_c20_an_event_or_link_leaf_is_any_match_over_the_typed_array() {
    let mut seen = 0usize;
    for (scope, array) in [(AttrScope::Event, "events"), (AttrScope::Link, "links")] {
        for case in cross_cells() {
            let (span, element) = cell(scope, case.as_ref().map(|(op, v)| (*op, v)), false);
            seen += 1;
            assert_eq!(
                element,
                span.map(|l| element_of(array, &l)),
                "{scope} {case:?}"
            );
        }
    }
    assert_eq!(seen, 2 * (ALL_OPS.len() * 4 + 1));

    // Section 3.2's four texts.
    assert_eq!(
        rendered(r#"{ event.k = "v" }"#),
        "arrayExists((s, sa) -> (coalesce(s = 'v', false) OR has(sa, 'v')), \
         events.attrs.`k`.:String, events.attrs.`k`.:`Array(Nullable(String))`)"
    );
    assert_eq!(
        rendered(r#"{ event.k != 3 }"#),
        element_of("events", &numeric_pair_at("attrs.`k`", "!=", "3"))
    );
    assert_eq!(
        rendered(r#"{ link.k =~ "v" }"#),
        "arrayExists((s, sa) -> (coalesce(match(s, '^(?:v)$'), false) OR \
         arrayExists(ae -> coalesce(match(ae, '^(?:v)$'), false), sa)), links.attrs.`k`.:String, \
         links.attrs.`k`.:`Array(Nullable(String))`)"
    );
    assert_eq!(
        rendered(r#"{ event.k }"#),
        "arrayExists(b -> coalesce(b = true, false), events.attrs.`k`.:Bool)"
    );
    // Section 3.3's two.
    assert_eq!(
        rendered(r#"{ event.k != nil }"#),
        "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`k`)"
    );
    assert_eq!(
        rendered(r#"{ event.k = nil }"#),
        "NOT arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`k`)"
    );
}

// ---------------------------------------------------------------------
// T-C21 — the unscoped chain, generated
// ---------------------------------------------------------------------

/// The chain's scopes, in its order (section 5.1).
const CHAIN: [AttrScope; 5] = [
    AttrScope::Span,
    AttrScope::Resource,
    AttrScope::Event,
    AttrScope::Link,
    AttrScope::Instrumentation,
];

/// What `field` compiles to in [`ctx`]: the cell's leaf, or `{ field }`.
fn chain_cell_text(
    field: Field,
    cell: &Option<(ComparisonOp, Value)>,
) -> Result<String, PlanError> {
    match cell {
        Some((op, v)) => compile_span_leaf_in(&field, *op, v, &ctx()),
        None => compile_span_predicate_in(&FieldExpr::Field(field), &ctx()),
    }
    .map(|p| p.sql().to_string())
}

/// `{ <scope>key != nil }` in [`ctx`].
fn presence_text(scope: AttrScope, key: &str) -> String {
    compile_span_predicate_in(
        &FieldExpr::Exists {
            field: scoped(scope, key),
            negated: false,
        },
        &ctx(),
    )
    .unwrap_or_else(|e| panic!("{scope}{key} != nil must compile: {e}"))
    .sql()
    .to_string()
}

/// Section 5.2's `P_resource` at `service.name`: the span row's string, or
/// the resource row's value (issue #493).
fn service_present_resource() -> String {
    format!(
        "(service_type = 'string' OR {})",
        r_of(
            "dynamicType(attrs.`service%2Ename`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )
    )
}

/// Section 5.2's `X_resource` at `service.name`, built from `R` and `G`.
fn service_x_resource(cell: &Option<(ComparisonOp, Value)>) -> String {
    // Issue #493: the span row's string, as issue #602 part 1 (D2) read it
    // — a non-string literal `false` — and the resource row's value as any
    // resource key's.
    let other = chain_cell_text(scoped(AttrScope::Resource, "k"), cell)
        .expect("resource.k compiles where span.k does")
        .replace("attrs.`k`", "attrs.`service%2Ename`");
    svc_split(&service_x_string(cell), &other)
}

/// [`service_x_resource`]'s span-row half: every operator on `service`;
/// a non-string literal `false` (issue #476).
fn service_x_string(cell: &Option<(ComparisonOp, Value)>) -> String {
    match cell {
        Some((ComparisonOp::Re, Value::String(s))) => format!("match(service, '^(?:{s})$')"),
        Some((ComparisonOp::Nre, Value::String(s))) => {
            format!("NOT match(service, '^(?:{s})$')")
        }
        Some((op, Value::String(s))) => format!("service {op} '{s}'"),
        _ => "false".to_string(),
    }
}

/// `T-C21`: `.key <op> v` is section 5.1's `multiIf` over the five scopes'
/// own compiled texts, in the chain's order, with `D` `false`: a span
/// lacking the key everywhere matches nothing (issue #493); at
/// `service.name` the resource branch is section 5.2's.
#[test]
fn t_c21_the_unscoped_chain_is_built_from_each_scopes_own_text() {
    let mut seen = 0usize;
    for key in ["k", "service.name"] {
        for case in cross_cells() {
            seen += 1;
            let got = chain_cell_text(scoped(AttrScope::Unscoped, key), &case);
            let x_span = chain_cell_text(scoped(AttrScope::Span, key), &case);
            let want = x_span.map(|x_span| {
                let mut args: Vec<String> = Vec::new();
                for scope in CHAIN {
                    let (presence, compared) =
                        if scope == AttrScope::Resource && key == "service.name" {
                            (service_present_resource(), service_x_resource(&case))
                        } else {
                            let compared = chain_cell_text(scoped(scope, key), &case)
                                .unwrap_or_else(|e| {
                                    panic!("{scope}{key} refuses where span.{key} compiles: {e}")
                                });
                            (presence_text(scope, key), compared)
                        };
                    args.push(presence);
                    args.push(compared);
                }
                assert!(!x_span.starts_with("NOT "), "{x_span}");
                format!("multiIf({}, false)", args.join(", "))
            });
            assert_eq!(got, want, ".{key} {case:?}");
        }
    }
    assert_eq!(seen, 2 * (ALL_OPS.len() * 4 + 1));

    let day_clause = t_b1_window().resources_day_clause();
    // Section 5.3's text for `!= "v"`: any element of a string value
    // differing (issue #493), and `false` for a span lacking the key.
    let held = "IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')";
    let c_at = |path: &str| {
        format!(
            "(coalesce({path}.:String != 'v', false) OR \
             arrayExists(ae -> coalesce(ae != 'v', false), {path}.:`Array(Nullable(String))`))"
        )
    };
    let c_span = c_at("attrs.`k`");
    assert_eq!(
        rendered_in(r#"{ .k != "v" }"#),
        format!(
            "multiIf((dynamicType(attrs.`k`) {held}), {c_span}, \
             resource_id IN (SELECT resource_id FROM resources WHERE org_id = '' AND {day_clause} AND \
             (dynamicType(attrs.`k`) {held})), {}, \
             arrayExists(d -> dynamicType(d) {held}, events.attrs.`k`), {}, \
             arrayExists(d -> dynamicType(d) {held}, links.attrs.`k`), {}, \
             (dynamicType(scope_attrs.`k`) {held}), {}, false)",
            r_of(&c_span),
            element_of("events", &c_span),
            element_of("links", &c_span),
            c_at("scope_attrs.`k`"),
        )
    );

    // Section 5.2's resource branches and `P_resource`, byte for byte, each
    // the second and first argument pair of its chain.
    // Issue #602 part 1 (D2): the span row's string alone; a non-string
    // literal is `false`.
    let sp = "attrs.`service%2Ename`";
    let svc_x = svc_split(
        "service = 'x'",
        &r_of(&format!(
            "(coalesce({sp}.:String = 'x', false) OR has({sp}.:`Array(Nullable(String))`, 'x'))"
        )),
    );
    let svc_n = svc_split("false", &r_of(&numeric_pair_at(sp, "=", "12345")));
    let svc_p = service_present_resource();
    for (query, x_resource) in [
        (r#"{ .service.name = "x" }"#, &svc_x),
        (r#"{ .service.name = 12345 }"#, &svc_n),
    ] {
        let got = rendered_in(query);
        let span_pair = format!(
            "multiIf({}, {}, ",
            presence_text(AttrScope::Span, "service.name"),
            chain_cell_text(
                scoped(AttrScope::Span, "service.name"),
                &match filter_body(query) {
                    FieldExpr::Binary { rhs, .. } => match *rhs {
                        FieldExpr::Literal(v) => Some((ComparisonOp::Eq, v)),
                        other => panic!("{other}"),
                    },
                    other => panic!("{other}"),
                }
            )
            .expect("span.service.name compiles")
        );
        let prefix = format!("{span_pair}{svc_p}, {x_resource}, ");
        assert!(
            got.starts_with(&prefix),
            "{query}:\n{got}\nmust start\n{prefix}"
        );
    }

    // Presence and absence: every scope's presence, ORed in the chain's
    // order, never ANDed.
    let presence = format!(
        "((dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))) OR ({}) OR \
         (arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`k`)) OR \
         (arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), links.attrs.`k`)) OR \
         ((dynamicType(scope_attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')))",
        r_of(
            "dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )
    );
    assert_eq!(rendered_in(r#"{ .k != nil }"#), presence);
    assert_eq!(rendered_in(r#"{ .k = nil }"#), format!("NOT ({presence})"));
}

// ---------------------------------------------------------------------
// T-C22 — the four intrinsics
// ---------------------------------------------------------------------

/// `T-C22`: section 4's texts and refusals, byte for byte.
#[test]
fn t_c22_the_event_and_link_intrinsics_are_any_match_over_their_arrays() {
    assert_eq!(
        rendered(r#"{ event:name !~ "e.*" }"#),
        "arrayExists(n -> NOT match(n, '^(?:e.*)$'), events.name)"
    );
    assert_eq!(
        rendered(r#"{ event:timeSinceStart < 3ms }"#),
        "arrayExists(t -> toInt128(t) - start_ns < 3000000, events.time_ns)"
    );
    assert_eq!(
        rendered(r#"{ event:timeSinceStart != 2ms }"#),
        "arrayExists(t -> toInt128(t) - start_ns != 2000000, events.time_ns)"
    );
    assert_eq!(
        rendered(r#"{ link:traceID != "AB" }"#),
        "arrayExists(h -> lower(hex(h)) != 'ab', links.trace_id)"
    );
    assert_eq!(
        rendered(r#"{ link:spanID =~ "0A.*" }"#),
        "arrayExists(h -> match(lower(hex(h)), '^(?:0A.*)$'), links.span_id)"
    );
    // A bare number is nanoseconds.
    assert_eq!(
        rendered(r#"{ event:timeSinceStart > 5 }"#),
        "arrayExists(t -> toInt128(t) - start_ns > 5, events.time_ns)"
    );
    // An ordered string comparison renders.
    assert_eq!(
        rendered(r#"{ event:name > "a" }"#),
        "arrayExists(n -> n > 'a', events.name)"
    );

    for (query, message) in [
        (
            r#"{ event:name = 5 }"#,
            "event:name requires a string value",
        ),
        (
            r#"{ event:timeSinceStart = "x" }"#,
            "event:timeSinceStart requires a duration or a number",
        ),
        (
            r#"{ event:timeSinceStart =~ "x" }"#,
            "event:timeSinceStart requires a duration or a number",
        ),
        (
            r#"{ link:spanID = 5 }"#,
            "link:spanID requires a string value",
        ),
        (
            r#"{ link:traceID = 5 }"#,
            "link:traceID requires a string value",
        ),
    ] {
        assert_eq!(
            refusal(query),
            PlanError::TypeMismatch(message.to_string()),
            "{query}"
        );
    }
    assert_eq!(
        compile_span_leaf(
            &Field::Intrinsic(Intrinsic::EventTimeSinceStart),
            ComparisonOp::Re,
            &duration_value(r#"{ duration > 1ms }"#),
        )
        .map(|p| p.sql().to_string()),
        Err(PlanError::TypeMismatch(
            "event:timeSinceStart does not support regex operators".to_string()
        ))
    );
    // `!` over each keeps part 1's plan-time refusal.
    for intrinsic in [
        "event:name",
        "event:timeSinceStart",
        "link:spanID",
        "link:traceID",
    ] {
        assert_eq!(
            refusal(&format!("{{ !{intrinsic} }}")),
            PlanError::TypeMismatch(format!("expression (!{intrinsic}) expected a boolean"))
        );
    }
}

/// A scope's presence of `key` as the chain tests it, in [`ctx`] — written
/// out, not compiled, so a change to the compiled presence moves only the
/// compiled side of an assertion. `T-C24` freezes the same five texts.
fn presence_fixed(scope: AttrScope, key: &str) -> String {
    let encoded = key.replace('.', "%2E");
    match scope {
        AttrScope::Span => format!(
            "(dynamicType(attrs.`{encoded}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
        ),
        AttrScope::Resource => r_of(&format!(
            "dynamicType(attrs.`{encoded}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )),
        AttrScope::Event => {
            format!(
                "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`{encoded}`)"
            )
        }
        AttrScope::Link => format!(
            "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), links.attrs.`{encoded}`)"
        ),
        AttrScope::Instrumentation => format!(
            "(dynamicType(scope_attrs.`{encoded}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
        ),
        AttrScope::Unscoped => panic!("the chain has no presence of its own"),
    }
}

/// `!<e>.key`'s match, `want` false: part 2's any element, or with `all`
/// part 3d's decision 7 — the key held and no element `true`.
fn not_element_match(array: &str, key: &str, all: bool) -> String {
    let path = format!("{array}.attrs.`{}`", key.replace('.', "%2E"));
    if all {
        format!(
            "(arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), {path}) AND NOT arrayExists(b -> \
             coalesce(b = true, false), {path}.:Bool))"
        )
    } else {
        format!("arrayExists(b -> coalesce(b = false, false), {path}.:Bool)")
    }
}

/// `!<e>.key`'s demand condition: some element holds a non-boolean.
fn not_element_demand(array: &str, key: &str) -> String {
    format!(
        "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', {array}.attrs.`{}`)",
        key.replace('.', "%2E")
    )
}

/// `{ !<e>.key }` in full, `want` false, `all` as [`not_element_match`].
fn not_element_text(array: &str, scope: AttrScope, key: &str, all: bool) -> String {
    format!(
        "(throwIf({}, 'expression (!{scope}{key}) expected a boolean') + toUInt8({})) = 1",
        not_element_demand(array, key),
        not_element_match(array, key, all)
    )
}

/// `{ !.key }` in full in [`ctx`], `want` false: section 6 of part 2's
/// `multiIf` over each scope's match and over each scope's demand, the
/// event and link matches every element with `all` (part 3d's decision 7).
/// `key` carries no `.`, so the resource scope is not `service.name`'s.
fn not_chain_text(key: &str, all: bool) -> String {
    assert!(!key.contains('.'), "service.name's chain is T-C23's own");
    let t_span = format!("coalesce(attrs.`{key}`.:Bool = false, false)");
    let t_in = format!("coalesce(scope_attrs.`{key}`.:Bool = false, false)");
    let presence = |scope: AttrScope| presence_fixed(scope, key);
    let text = format!(
        "multiIf({}, {t_span}, {}, {}, {}, {}, {}, {}, {}, {t_in}, false)",
        presence(AttrScope::Span),
        presence(AttrScope::Resource),
        r_of(&t_span),
        presence(AttrScope::Event),
        not_element_match("events", key, all),
        presence(AttrScope::Link),
        not_element_match("links", key, all),
        presence(AttrScope::Instrumentation),
    );
    let condition = not_chain_demand(key);
    format!(
        "(throwIf({condition}, 'expression (!.{key}) expected a boolean') + toUInt8({text})) = 1"
    )
}

/// `!.key`'s demand condition in [`ctx`]: each scope's, chosen by the
/// chain. `key` carries no `.`.
fn not_chain_demand(key: &str) -> String {
    let c_span = format!(
        "dynamicType(attrs.`{key}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(attrs.`{key}`) != 'Bool'"
    );
    let c_in = format!(
        "dynamicType(scope_attrs.`{key}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(scope_attrs.`{key}`) != 'Bool'"
    );
    let presence = |scope: AttrScope| presence_fixed(scope, key);
    format!(
        "multiIf({}, {c_span}, {}, {}, {}, {}, {}, {}, {}, {c_in}, false)",
        presence(AttrScope::Span),
        presence(AttrScope::Resource),
        r_of(&c_span),
        presence(AttrScope::Event),
        not_element_demand("events", key),
        presence(AttrScope::Link),
        not_element_demand("links", key),
        presence(AttrScope::Instrumentation),
    )
}

// ---------------------------------------------------------------------
// T-C23 — `!` over the new scopes
// ---------------------------------------------------------------------

/// `T-C23`: section 6. `T` and the demand condition `c` are any-match for
/// `event.`/`link.`, and a `multiIf` over the scopes for `.`.
#[test]
fn t_c23_not_over_an_event_link_or_unscoped_field_demands_a_boolean() {
    let elem = |array: &str| {
        (
            format!("arrayExists(b -> coalesce(b = false, false), {array}.attrs.`k`.:Bool)"),
            format!(
                "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', \
                 {array}.attrs.`k`)"
            ),
        )
    };
    let (t_ev, c_ev) = elem("events");
    let (t_lk, c_lk) = elem("links");
    assert_eq!(
        rendered(r#"{ !event.k }"#),
        format!(
            "(throwIf({c_ev}, 'expression (!event.k) expected a boolean') + toUInt8({t_ev})) = 1"
        )
    );
    assert_eq!(
        rendered(r#"{ !link.k = true }"#),
        format!(
            "(throwIf({c_lk}, 'expression (!link.k) expected a boolean') + toUInt8({t_lk})) = 1"
        )
    );

    assert_eq!(rendered_in(r#"{ !.k }"#), not_chain_text("k", false));

    // At `service.name`: section 5.2's `P_resource`, part 1's `T` and `c`.
    let ps = |scope: AttrScope| presence_text(scope, "service.name");
    let span_path = "attrs.`service%2Ename`";
    let in_path = "scope_attrs.`service%2Ename`";
    let elem_s = |array: &str| {
        (
            format!(
                "arrayExists(b -> coalesce(b = false, false), {array}.attrs.`service%2Ename`.:Bool)"
            ),
            format!(
                "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', \
                 {array}.attrs.`service%2Ename`)"
            ),
        )
    };
    let (ts_ev, cs_ev) = elem_s("events");
    let (ts_lk, cs_lk) = elem_s("links");
    let ts_r = svc_split(
        "false",
        &r_of(&format!("coalesce({span_path}.:Bool = false, false)")),
    );
    let cs_r = format!(
        "(service_type = 'string' OR {})",
        r_of(&format!(
            "dynamicType({span_path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType({span_path}) != 'Bool'"
        ))
    );
    let ts = format!(
        "multiIf({}, coalesce({span_path}.:Bool = false, false), {}, \
         {ts_r}, {}, {ts_ev}, {}, {ts_lk}, {}, \
         coalesce({in_path}.:Bool = false, false), false)",
        ps(AttrScope::Span),
        service_present_resource(),
        ps(AttrScope::Event),
        ps(AttrScope::Link),
        ps(AttrScope::Instrumentation),
    );
    let cs = format!(
        "multiIf({}, dynamicType({span_path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType({span_path}) != 'Bool', \
         {}, {cs_r}, {}, {cs_ev}, {}, {cs_lk}, {}, \
         dynamicType({in_path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType({in_path}) != 'Bool', false)",
        ps(AttrScope::Span),
        service_present_resource(),
        ps(AttrScope::Event),
        ps(AttrScope::Link),
        ps(AttrScope::Instrumentation),
    );
    assert_eq!(
        rendered_in(r#"{ !.service.name }"#),
        format!(
            "(throwIf({cs}, 'expression (!.service.name) expected a boolean') + toUInt8({ts})) = 1"
        )
    );

    // Lifted out of a short-circuiting operator, once.
    let lifted = rendered(r#"{ true || !event.k }"#);
    assert_eq!(
        lifted,
        format!(
            "(throwIf({c_ev}, 'expression (!event.k) expected a boolean') + \
             toUInt8((true) OR ({t_ev}))) = 1"
        )
    );
    assert_eq!(lifted.matches("throwIf(").count(), 1, "{lifted}");
    assert_eq!(
        compile_span_predicate(&filter_body(r#"{ true || !event.k }"#))
            .expect("compiles")
            .demand_messages(),
        ["expression (!event.k) expected a boolean".to_string()]
    );
}

// ---------------------------------------------------------------------
// T-C24 — the chain's truthiness, presence and context
// ---------------------------------------------------------------------

/// `T-C24`: `{ .k }` is the chain of `{ sc.k }` with `D = false`;
/// `{ .k = nil }` and `{ .k != nil }` are the ORed presences; the chain
/// needs the window, and `event.` does not.
#[test]
fn t_c24_the_chain_needs_the_window_and_the_element_scopes_do_not() {
    let day_clause = t_b1_window().resources_day_clause();
    let r_present = format!(
        "resource_id IN (SELECT resource_id FROM resources WHERE org_id = '' AND {day_clause} AND \
         (dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')))"
    );
    let r_true = format!(
        "resource_id IN (SELECT resource_id FROM resources WHERE org_id = '' AND {day_clause} AND \
         (coalesce(attrs.`k`.:Bool = true, false)))"
    );
    assert_eq!(
        rendered_in(r#"{ .k }"#),
        format!(
            "multiIf((dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')), coalesce(attrs.`k`.:Bool = true, false), \
             {r_present}, {r_true}, \
             arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`k`), \
             arrayExists(b -> coalesce(b = true, false), events.attrs.`k`.:Bool), \
             arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), links.attrs.`k`), \
             arrayExists(b -> coalesce(b = true, false), links.attrs.`k`.:Bool), \
             (dynamicType(scope_attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')), coalesce(scope_attrs.`k`.:Bool = true, false), \
             false)"
        )
    );
    let presence = format!(
        "((dynamicType(attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))) OR ({r_present}) OR \
         (arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`k`)) OR \
         (arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), links.attrs.`k`)) OR \
         ((dynamicType(scope_attrs.`k`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')))"
    );
    assert_eq!(rendered_in(r#"{ .k != nil }"#), presence);
    assert_eq!(rendered_in(r#"{ .k = nil }"#), format!("NOT ({presence})"));

    assert_eq!(
        refusal(r#"{ .k = 1 }"#),
        PlanError::UnsupportedField(UNSCOPED_NEEDS_WINDOW.to_string())
    );
    assert_eq!(
        rendered(r#"{ event.k = 1 }"#),
        element_of("events", &numeric_pair_at("attrs.`k`", "=", "1"))
    );
    let predicate = compile_span_predicate(&filter_body(r#"{ event.k = 1 }"#)).expect("compiles");
    // No resource subquery, so no window is carried: another window composes.
    let other = WindowSql::start_closed_end_open(T_B1_START, T_B1_END + 1);
    assert!(span_membership_sql(empty_term(), "spans", other, &predicate).contains("arrayExists"));
}

// =====================================================================
// Issue #589 part 3a — field against field on the span row, text only
// =====================================================================

/// `L op R` with both sides fields, built directly so a pair the
/// validator would refuse first still reaches the compiler.
fn field_compare_expr(lhs: &Field, op: ComparisonOp, rhs: &Field) -> FieldExpr {
    FieldExpr::Binary {
        op: FieldOp::Cmp(op),
        lhs: Box::new(FieldExpr::Field(lhs.clone())),
        rhs: Box::new(FieldExpr::Field(rhs.clone())),
    }
}

/// The six operators a field-against-field comparison serves.
const FF_OPS: [ComparisonOp; 6] = [
    ComparisonOp::Eq,
    ComparisonOp::Neq,
    ComparisonOp::Lt,
    ComparisonOp::Lte,
    ComparisonOp::Gt,
    ComparisonOp::Gte,
];

fn ff_symbol(op: ComparisonOp) -> &'static str {
    match op {
        ComparisonOp::Eq => "=",
        ComparisonOp::Neq => "!=",
        ComparisonOp::Gt => ">",
        ComparisonOp::Gte => ">=",
        ComparisonOp::Lt => "<",
        ComparisonOp::Lte => "<=",
        ComparisonOp::Re | ComparisonOp::Nre => panic!("no field-against-field regex"),
    }
}

/// This test's own copy of the integer-against-float rule: the integer
/// side is compared exactly, as written.
fn ff_mixed_int(text: &str) -> String {
    text.to_string()
}

/// One operand of the part-3a design's section 3.1, with the part-3b
/// design's section 5.2 resource operands: the field, its arms by class,
/// whether it can be `NULL`, and whether it needs the context.
///
/// A resource-row arm reads the lambda variable, written `{v}` here and
/// replaced by `r1` on the left and `r2` on the right. `types` is the text
/// of the operand's type set, `tupleElement(Q(k), 3)`; `s_on_span_row`
/// leaves the scalar string arm ungated; `bind` says the operand is bound
/// to `V(k)` (section 5.3).
struct FfOperand {
    field: Field,
    arms: Vec<(&'static str, String)>,
    nullable: bool,
    needs_ctx: bool,
    types: Option<String>,
    s_on_span_row: bool,
    bind: bool,
}

impl FfOperand {
    fn arm(&self, class: &str, var: &str) -> Option<String> {
        self.arms
            .iter()
            .find(|(c, _)| *c == class)
            .map(|(_, e)| e.replace("{v}", var))
    }

    /// The gate of the scalar arm of `class`, or of the array arm whose
    /// elements are `class` — section 5.4, from this file's own type names.
    fn gate(&self, class: &str, array: bool) -> Option<String> {
        let types = self.types.as_deref()?;
        let name = ff_type_name(class)?;
        if array {
            return Some(format!("has({types}, 'Array(Nullable({name}))')"));
        }
        if class == "s" && self.s_on_span_row {
            return None;
        }
        Some(format!("has({types}, '{name}')"))
    }

    /// `V(k)` for a bound operand.
    fn bound_value(&self) -> String {
        match &self.field {
            Field::Attribute {
                scope: AttrScope::Resource,
                key,
            } => v_of(&ff_resource_path(key)),
            other => panic!("{other} is not bound"),
        }
    }
}

/// Section 5.2's type names, scalar by class.
fn ff_type_name(class: &str) -> Option<&'static str> {
    match class {
        "s" => Some("String"),
        "i" => Some("Int64"),
        "f" => Some("Float64"),
        "b" => Some("Bool"),
        _ => None,
    }
}

/// `P(k)` for the keys these cases use: the writer's escape of `.` is
/// `%2E`, and none of them carries a `%` or a backtick.
fn ff_resource_path(key: &str) -> String {
    format!("attrs.`{}`", key.replace('.', "%2E"))
}

/// `Q(k)` — section 5.1, from [`ctx`]'s window and table; each value as its
/// type's name and its text (issue #600 part 2).
fn q_of(path: &str) -> String {
    format!(
        "(SELECT (groupArray(resource_id), groupArray((dynamicType({path}), toString({path}))), \
         groupUniqArray(dynamicType({path}))) FROM resources WHERE org_id = '' AND {} AND \
         dynamicType({path}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))",
        t_b1_window().resources_day_clause()
    )
}

/// `V(k)` — section 5.1: `Q(k)` once under its alias, the text read back as
/// the type it names.
fn v_of(path: &str) -> String {
    let query = q_of(path);
    let rq = format!(
        "rq_{:016x}",
        query.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        })
    );
    let arms = [
        "String",
        "Int64",
        "Float64",
        "Bool",
        "Array(Nullable(String))",
        "Array(Nullable(Int64))",
        "Array(Nullable(Float64))",
        "Array(Nullable(Bool))",
    ]
    .map(|t| {
        format!("tupleElement(rv, 1) = '{t}', CAST(CAST(tupleElement(rv, 2), '{t}'), 'Dynamic')")
    })
    .join(", ");
    format!(
        "arrayElement(arrayMap(rv -> multiIf({arms}, NULL), [arrayElement(tupleElement({query} AS {rq}, 2), \
         transform(resource_id, tupleElement({rq}, 1), arrayEnumerate(tupleElement({rq}, 1)), 0))]), 1)"
    )
}

/// `G(k, 'T')` — section 5.1.
fn g_of(path: &str, type_name: &str) -> String {
    format!("has(tupleElement({}, 3), '{type_name}')", q_of(path))
}

/// Section 5.2's `resource.k` row: every class read from the bound value,
/// each gated on the key's type set.
fn ff_resource(key: &str) -> FfOperand {
    let typed = |t: &str| format!("dynamicElement({{v}}, '{t}')");
    FfOperand {
        field: scoped(AttrScope::Resource, key),
        arms: vec![
            ("s", typed("String")),
            ("i", typed("Int64")),
            ("f", typed("Float64")),
            ("b", typed("Bool")),
            ("sa", typed("Array(Nullable(String))")),
            ("ia", typed("Array(Nullable(Int64))")),
            ("fa", typed("Array(Nullable(Float64))")),
            ("ba", typed("Array(Nullable(Bool))")),
        ],
        nullable: true,
        needs_ctx: true,
        types: Some(format!("tupleElement({}, 3)", q_of(&ff_resource_path(key)))),
        s_on_span_row: false,
        bind: true,
    }
}

/// An attribute operand's eight typed reads at `root`.
fn ff_attr(scope: AttrScope, root: &str, key: &str) -> FfOperand {
    let path = format!("{root}.`{key}`");
    FfOperand {
        field: scoped(scope, key),
        arms: vec![
            ("s", format!("{path}.:String")),
            ("i", format!("{path}.:Int64")),
            ("f", format!("{path}.:Float64")),
            ("b", format!("{path}.:Bool")),
            ("sa", format!("{path}.:`Array(Nullable(String))`")),
            ("ia", format!("{path}.:`Array(Nullable(Int64))`")),
            ("fa", format!("{path}.:`Array(Nullable(Float64))`")),
            ("ba", format!("{path}.:`Array(Nullable(Bool))`")),
        ],
        nullable: true,
        needs_ctx: false,
        types: None,
        s_on_span_row: false,
        bind: false,
    }
}

fn ff_intrinsic(intrinsic: Intrinsic, class: &'static str, expr: &str) -> FfOperand {
    FfOperand {
        field: Field::Intrinsic(intrinsic),
        arms: vec![(class, expr.to_string())],
        nullable: false,
        needs_ctx: false,
        types: None,
        s_on_span_row: false,
        bind: false,
    }
}

/// Section 3.1's operands, with the part-3b design's two resource operands.
fn ff_operands() -> Vec<FfOperand> {
    vec![
        ff_attr(AttrScope::Span, "attrs", "a"),
        ff_attr(AttrScope::Instrumentation, "scope_attrs", "a"),
        ff_intrinsic(Intrinsic::Name, "s", "name"),
        ff_intrinsic(Intrinsic::StatusMessage, "s", "status_message"),
        ff_intrinsic(Intrinsic::SpanId, "s", "lower(hex(span_id))"),
        ff_intrinsic(Intrinsic::ParentId, "s", "lower(hex(parent_span_id))"),
        ff_intrinsic(Intrinsic::TraceId, "s", "lower(hex(trace_id))"),
        ff_intrinsic(Intrinsic::InstrumentationName, "s", "scope_name"),
        ff_intrinsic(Intrinsic::InstrumentationVersion, "s", "scope_version"),
        ff_intrinsic(Intrinsic::Duration, "i", "duration_ns"),
        ff_intrinsic(Intrinsic::Status, "st", "status_code"),
        ff_intrinsic(Intrinsic::Kind, "kd", "kind"),
        ff_resource("a"),
        // Issue #493: every arm from the resource row, the string arm from
        // the span row when it holds the value as a string.
        {
            let mut svc = ff_resource("service.name");
            svc.arms[0].1 =
                "if(service_type = 'string', CAST(service, 'String'), dynamicElement({v}, 'String'))"
                    .to_string();
            svc.s_on_span_row = true;
            svc
        },
    ]
}

/// Section 3.2's scalar pairs in order, each with whether an ordered
/// operator has a term.
const FF_SCALAR_PAIRS: [(&str, &str, bool); 8] = [
    ("s", "s", true),
    ("i", "i", true),
    ("i", "f", true),
    ("f", "i", true),
    ("f", "f", true),
    ("b", "b", false),
    ("st", "st", false),
    ("kd", "kd", false),
];

/// Section 3.2's `(scalar class, element class)` array pairs in order.
const FF_ARRAY_PAIRS: [(&str, &str, bool); 6] = [
    ("s", "s", true),
    ("i", "i", true),
    ("i", "f", true),
    ("f", "i", true),
    ("f", "f", true),
    ("b", "b", false),
];

/// The two sides of one pair with the integer side of a mixed pair
/// passed through [`ff_mixed_int`].
fn ff_mixed(lc: &str, rc: &str, left: &str, right: &str) -> (String, String) {
    match (lc, rc) {
        ("i", "f") => (ff_mixed_int(left), right.to_string()),
        ("f", "i") => (left.to_string(), ff_mixed_int(right)),
        _ => (left.to_string(), right.to_string()),
    }
}

fn ff_array_term(op: ComparisonOp, left: &str, right: &str, array: &str) -> String {
    if op == ComparisonOp::Neq {
        format!(
            "(notEmpty({array}) AND arrayAll(x -> coalesce({left} != {right}, false), {array}))"
        )
    } else {
        format!(
            "arrayExists(x -> coalesce({left} {} {right}, false), {array})",
            ff_symbol(op)
        )
    }
}

/// Section 5.4's wrapper: a term with a gate on either side, or both,
/// left first, is `if(<gates>, <term>, false)`.
fn ff_gated(term: String, gl: Option<String>, gr: Option<String>) -> String {
    let gates: Vec<String> = gl.into_iter().chain(gr).collect();
    if gates.is_empty() {
        term
    } else {
        format!("if({}, {term}, false)", gates.join(" AND "))
    }
}

/// The text section 3.2 gives `L op R`, built from this file's own copy of
/// the rules, with the part-3b design's gates (5.4) and binding (5.3): the
/// left operand reads `r1`, the right `r2`.
fn ff_expected(left: &FfOperand, op: ComparisonOp, right: &FfOperand) -> String {
    let Some(body) = ff_body(left, op, right) else {
        return "false".to_string();
    };
    match (left.bind, right.bind) {
        (false, false) => body,
        (true, false) => format!("arrayExists(r1 -> {body}, [{}])", left.bound_value()),
        (false, true) => format!("arrayExists(r2 -> {body}, [{}])", right.bound_value()),
        (true, true) => format!(
            "arrayExists((r1, r2) -> {body}, [{}], [{}])",
            left.bound_value(),
            right.bound_value()
        ),
    }
}

/// [`ff_expected`]'s terms, ORed and unbound; `None` when there is no
/// term. Part 3d's section 5.2 reuses it for an element against a scalar.
fn ff_body(left: &FfOperand, op: ComparisonOp, right: &FfOperand) -> Option<String> {
    let sym = ff_symbol(op);
    let ordered = op_is_ordered(op);
    let coalesced = left.nullable || right.nullable;
    let (lv, rv) = ("r1", "r2");
    let mut terms = Vec::new();
    for (lc, rc, ordered_ok) in FF_SCALAR_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(left_arm), Some(right_arm)) = (left.arm(lc, lv), right.arm(rc, rv)) else {
            continue;
        };
        let (left_text, right_text) = ff_mixed(lc, rc, &left_arm, &right_arm);
        let comparison = format!("{left_text} {sym} {right_text}");
        let term = if coalesced {
            format!("coalesce({comparison}, false)")
        } else {
            comparison
        };
        terms.push(ff_gated(term, left.gate(lc, false), right.gate(rc, false)));
    }
    // The array on the right: the left's scalar against each element.
    for (scalar_class, element_class, ordered_ok) in FF_ARRAY_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(scalar), Some(array)) = (
            left.arm(scalar_class, lv),
            right.arm(&format!("{element_class}a"), rv),
        ) else {
            continue;
        };
        let (left_text, right_text) = ff_mixed(scalar_class, element_class, &scalar, "x");
        terms.push(ff_gated(
            ff_array_term(op, &left_text, &right_text, &array),
            left.gate(scalar_class, false),
            right.gate(element_class, true),
        ));
    }
    // The array on the left: each element against the right's scalar.
    for (scalar_class, element_class, ordered_ok) in FF_ARRAY_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(array), Some(scalar)) = (
            left.arm(&format!("{element_class}a"), lv),
            right.arm(scalar_class, rv),
        ) else {
            continue;
        };
        let (left_text, right_text) = ff_mixed(element_class, scalar_class, "x", &scalar);
        terms.push(ff_gated(
            ff_array_term(op, &left_text, &right_text, &array),
            left.gate(element_class, true),
            right.gate(scalar_class, false),
        ));
    }
    if terms.is_empty() {
        return None;
    }
    Some(format!("({})", terms.join(" OR ")))
}

/// `T-C25`: every pair of section 3.1's operands, with the part-3b design's
/// two resource operands, under each of the six operators — 1,176 cells —
/// compiles to the text this file builds from its own copy of the rules,
/// with no demand. With no context a cell naming either resource operand
/// is refused and every other cell is the same text.
#[test]
fn t_c25_field_against_field_is_the_generated_cross_product() {
    let operands = ff_operands();
    assert_eq!(operands.len(), 14);
    let mut cells = 0usize;
    for left in &operands {
        for right in &operands {
            for op in FF_OPS {
                cells += 1;
                let expr = field_compare_expr(&left.field, op, &right.field);
                let want = ff_expected(left, op, right);
                let label = format!("{} {op} {}", left.field, right.field);
                let got = compile_span_predicate_in(&expr, &ctx())
                    .unwrap_or_else(|e| panic!("{label} must compile in a context: {e}"));
                assert_eq!(got.sql(), want, "{label}");
                assert!(got.demand_messages().is_empty(), "{label}: no demand");
                let bare = compile_span_predicate(&expr).map(|p| p.sql().to_string());
                if left.needs_ctx || right.needs_ctx {
                    assert_eq!(
                        bare,
                        Err(PlanError::UnsupportedField(
                            RESOURCE_NEEDS_WINDOW.to_string()
                        )),
                        "{label} with no context"
                    );
                } else {
                    assert_eq!(bare, Ok(want), "{label} with no context");
                }
            }
        }
    }
    assert_eq!(cells, 1_176);
}

/// `T-C26`: the part-3a design's section 3.5 texts, byte for byte.
#[test]
fn t_c26_the_measured_field_against_field_texts() {
    assert_eq!(
        rendered(r#"{ name != span.k }"#),
        "(coalesce(name != attrs.`k`.:String, false) OR \
         (notEmpty(attrs.`k`.:`Array(Nullable(String))`) AND \
         arrayAll(x -> coalesce(name != x, false), attrs.`k`.:`Array(Nullable(String))`)))"
    );
    assert_eq!(rendered(r#"{ status = span.k }"#), "false");
    assert_eq!(
        rendered(r#"{ status = status }"#),
        "(status_code = status_code)"
    );
    // The part-3b design's section 5.7, with `Q`, `V` and `G` spelled out
    // from `ctx()`.
    let path = "attrs.`k`";
    // Issue #493: `resource.service.name` binds the resource value; its
    // string arm reads the span row when it holds a string, its other arms
    // the resource row, gated as `resource.k`'s.
    let sp = "attrs.`service%2Ename`";
    let svc_s = |var: &str| {
        format!(
            "if(service_type = 'string', CAST(service, 'String'), dynamicElement({var}, 'String'))"
        )
    };
    let svc_string_pair = |op: &str, other: &str| {
        format!(
            "arrayExists(r1 -> (coalesce({} {op} {other}, false) OR if({}, arrayExists(x -> \
             coalesce(x {op} {other}, false), dynamicElement(r1, 'Array(Nullable(String))')), \
             false)), [{}])",
            svc_s("r1"),
            g_of(sp, "Array(Nullable(String))"),
            v_of(sp)
        )
    };
    assert_eq!(
        rendered_in(r#"{ resource.service.name < instrumentation:version }"#),
        svc_string_pair("<", "scope_version")
    );
    assert_eq!(
        rendered_in(r#"{ resource.k < name }"#),
        format!(
            "arrayExists(r1 -> (if({}, coalesce(dynamicElement(r1, 'String') < name, false), \
             false) OR if({}, arrayExists(x -> coalesce(x < name, false), dynamicElement(r1, \
             'Array(Nullable(String))')), false)), [{}])",
            g_of(path, "String"),
            g_of(path, "Array(Nullable(String))"),
            v_of(path)
        )
    );
    assert_eq!(
        rendered_in(r#"{ duration = resource.service.name }"#),
        format!(
            "arrayExists(r2 -> (if({}, coalesce(duration_ns = dynamicElement(r2, 'Int64'), false), false) \
             OR if({}, coalesce(duration_ns = dynamicElement(r2, 'Float64'), false), false) \
             OR if({}, arrayExists(x -> coalesce(duration_ns = x, false), dynamicElement(r2, \
             'Array(Nullable(Int64))')), false) OR if({}, arrayExists(x -> coalesce(duration_ns = x, \
             false), dynamicElement(r2, 'Array(Nullable(Float64))')), false)), [{}])",
            g_of(sp, "Int64"),
            g_of(sp, "Float64"),
            g_of(sp, "Array(Nullable(Int64))"),
            g_of(sp, "Array(Nullable(Float64))"),
            v_of(sp)
        )
    );
    assert_eq!(
        rendered_in(r#"{ resource.service.name = name }"#),
        svc_string_pair("=", "name")
    );
    assert_eq!(rendered_in(r#"{ resource.k = status }"#), "false");
    assert_eq!(
        rendered(r#"{ duration > span.k }"#),
        "(coalesce(duration_ns > attrs.`k`.:Int64, false) OR \
         coalesce(duration_ns > attrs.`k`.:Float64, false) OR \
         arrayExists(x -> coalesce(duration_ns > x, false), attrs.`k`.:`Array(Nullable(Int64))`) OR \
         arrayExists(x -> coalesce(duration_ns > x, false), attrs.`k`.:`Array(Nullable(Float64))`))"
    );
    assert_eq!(
        rendered(r#"{ span.k = span.j }"#),
        "(coalesce(attrs.`k`.:String = attrs.`j`.:String, false) OR \
         coalesce(attrs.`k`.:Int64 = attrs.`j`.:Int64, false) OR \
         coalesce(attrs.`k`.:Int64 = attrs.`j`.:Float64, false) OR \
         coalesce(attrs.`k`.:Float64 = attrs.`j`.:Int64, false) OR \
         coalesce(attrs.`k`.:Float64 = attrs.`j`.:Float64, false) OR \
         coalesce(attrs.`k`.:Bool = attrs.`j`.:Bool, false) OR \
         arrayExists(x -> coalesce(attrs.`k`.:String = x, false), attrs.`j`.:`Array(Nullable(String))`) OR \
         arrayExists(x -> coalesce(attrs.`k`.:Int64 = x, false), attrs.`j`.:`Array(Nullable(Int64))`) OR \
         arrayExists(x -> coalesce(attrs.`k`.:Int64 = x, false), attrs.`j`.:`Array(Nullable(Float64))`) OR \
         arrayExists(x -> coalesce(attrs.`k`.:Float64 = x, false), attrs.`j`.:`Array(Nullable(Int64))`) OR \
         arrayExists(x -> coalesce(attrs.`k`.:Float64 = x, false), attrs.`j`.:`Array(Nullable(Float64))`) OR \
         arrayExists(x -> coalesce(attrs.`k`.:Bool = x, false), attrs.`j`.:`Array(Nullable(Bool))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:String, false), attrs.`k`.:`Array(Nullable(String))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:Int64, false), attrs.`k`.:`Array(Nullable(Int64))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:Int64, false), attrs.`k`.:`Array(Nullable(Float64))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:Float64, false), attrs.`k`.:`Array(Nullable(Int64))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:Float64, false), attrs.`k`.:`Array(Nullable(Float64))`) OR \
         arrayExists(x -> coalesce(x = attrs.`j`.:Bool, false), attrs.`k`.:`Array(Nullable(Bool))`))"
    );
}

/// `T-C27`: the part-3a design's section 3.6 refusals, whole strings, in
/// their order — the regex operator first, then the left operand, then the
/// right.
#[test]
fn t_c27_the_field_against_field_refusals() {
    let span_a = scoped(AttrScope::Span, "a");
    let refused_bare = |expr: &FieldExpr| match compile_span_predicate(expr) {
        Err(e) => e,
        Ok(p) => panic!("{expr} must be refused, it compiled to `{}`", p.sql()),
    };
    let refused_in = |expr: &FieldExpr| match compile_span_predicate_in(expr, &ctx()) {
        Err(e) => e,
        Ok(p) => panic!("{expr} must be refused, it compiled to `{}`", p.sql()),
    };
    let check = |expr: FieldExpr, want: PlanError| {
        assert_eq!(refused_bare(&expr), want, "{expr} with no context");
        assert_eq!(refused_in(&expr), want, "{expr} in a context");
    };

    for intrinsic in [
        Intrinsic::NestedSetParent,
        Intrinsic::NestedSetLeft,
        Intrinsic::NestedSetRight,
        Intrinsic::ChildCount,
    ] {
        let want = PlanError::UnsupportedField(format!(
            "{intrinsic} as an operand needs the request window: compile it with \
             compile_span_predicate_in (issue #594)"
        ));
        let field = Field::Intrinsic(intrinsic);
        for expr in [
            field_compare_expr(&field, ComparisonOp::Eq, &span_a),
            field_compare_expr(&span_a, ComparisonOp::Eq, &field),
        ] {
            assert_eq!(refused_bare(&expr), want, "{expr} with no context");
            assert!(
                compile_span_predicate_in(&expr, &ctx()).is_ok(),
                "{expr} in a context"
            );
        }
    }

    // An event set opposite a #594 intrinsic: the intrinsic's own refusal,
    // whichever side it is on (part 3d's section 5.6).
    let event_k = scoped(AttrScope::Event, "k");
    let nested_left = Field::Intrinsic(Intrinsic::NestedSetLeft);
    let nested_refusal = PlanError::UnsupportedField(
        "nestedSetLeft as an operand needs the request window: compile it with \
         compile_span_predicate_in (issue #594)"
            .to_string(),
    );
    for expr in [
        field_compare_expr(&event_k, ComparisonOp::Eq, &nested_left),
        field_compare_expr(&nested_left, ComparisonOp::Eq, &event_k),
    ] {
        assert_eq!(
            refused_bare(&expr),
            nested_refusal,
            "{expr} with no context"
        );
        assert!(
            compile_span_predicate_in(&expr, &ctx()).is_ok(),
            "{expr} in a context"
        );
    }

    let span_b = scoped(AttrScope::Span, "b");
    for op in [ComparisonOp::Re, ComparisonOp::Nre] {
        let regex = PlanError::TypeMismatch(
            "a field-against-field comparison does not support regex operators".to_string(),
        );
        check(field_compare_expr(&span_a, op, &span_b), regex.clone());
        // The operator is checked before either operand.
        check(field_compare_expr(&event_k, op, &nested_left), regex);
    }
}

// =====================================================================
// Issue #589 part 3b — field against field with a resource operand
// =====================================================================

/// `T-C28`: a comparison reading a resource operand carries its window,
/// so composing it with another window panics, as `T-C15`'s literal leaf
/// does. `resource.service.name` is not one: it is read from the span row
/// alone (issue #602 part 1, D2).
#[test]
#[should_panic(expected = "different window")]
fn t_c28_a_resource_operand_refuses_another_window() {
    let predicate = compile_span_predicate_in(&filter_body(r#"{ resource.a = span.b }"#), &ctx())
        .expect("compiles");
    let other = WindowSql::start_closed_end_open(T_B1_START, T_B1_END + 1);
    let _ = span_membership_sql(empty_term(), "spans", other, &predicate);
}

// =====================================================================
// Issue #589 part 3c — sides that are expressions
// =====================================================================

/// The design's section 5.3 `NI` and `NF`.
const AX_NI: &str = "CAST(NULL, 'Nullable(Int256)')";
const AX_NF: &str = "CAST(NULL, 'Nullable(Float64)')";

/// One arithmetic value as this file builds it from its own copy of
/// section 5.3's tables: the tuple text, and whether a duration is in it.
#[derive(Clone)]
struct Ax {
    text: String,
    dur: bool,
}

/// A span or instrumentation attribute leaf at `root`.
fn ax_attr(root: &str, key: &str) -> Ax {
    let path = format!("{root}.`{key}`");
    Ax {
        text: format!("tuple(toInt256({path}.:Int64), {path}.:Float64)"),
        dur: false,
    }
}

fn ax_duration() -> Ax {
    Ax {
        text: format!("tuple(toInt256(duration_ns), {AX_NF})"),
        dur: true,
    }
}

/// An integer constant: `digits` is `I(v)`.
fn ax_int(digits: &str, dur: bool) -> Ax {
    Ax {
        text: format!("tuple(toInt256({digits}), {AX_NF})"),
        dur,
    }
}

/// A float constant: `rendered` is `render_num(x)`.
fn ax_float(rendered: &str) -> Ax {
    Ax {
        text: format!("tuple({AX_NI}, toFloat64('{rendered}'))"),
        dur: false,
    }
}

/// A resource attribute leaf, its value `V(k)` spelled out from [`ctx`].
fn ax_resource(key: &str) -> Ax {
    Ax {
        text: format!(
            "arrayElement(arrayMap(pv -> tuple(toInt256(dynamicElement(pv, 'Int64')), \
             dynamicElement(pv, 'Float64')), [{}]), 1)",
            v_of(&ff_resource_path(key))
        ),
        dur: false,
    }
}

/// `NEG(x)`.
fn ax_neg_int(text: &str) -> String {
    format!("if({text} != 0 AND negate({text}) = {text}, NULL, negate({text}))")
}

/// A binary node, `op` one of `+ - * / % ^`.
fn ax_bin(op: &str, left: &Ax, right: &Ax) -> Ax {
    let (l1, l2) = ("tupleElement(pl, 1)", "tupleElement(pl, 2)");
    let (r1, r2) = ("tupleElement(pr, 1)", "tupleElement(pr, 2)");
    let fl = format!("coalesce({l2}, toFloat64({l1}))");
    let fr = format!("coalesce({r2}, toFloat64({r1}))");
    let both_null = format!("{l2} IS NULL AND {r2} IS NULL");
    let dur = left.dur || right.dur;
    let (i, float_text) = match op {
        "+" => (
            format!(
                "if(({l1} > 0 AND {r1} > 0 AND {l1} + {r1} <= 0) OR ({l1} < 0 AND {r1} < 0 AND \
                 {l1} + {r1} >= 0), NULL, {l1} + {r1})"
            ),
            format!("if({both_null}, NULL, {fl} + {fr})"),
        ),
        "-" => (
            format!(
                "if(({l1} >= 0 AND {r1} < 0 AND {l1} - {r1} < 0) OR ({l1} < 0 AND {r1} > 0 AND \
                 {l1} - {r1} >= 0), NULL, {l1} - {r1})"
            ),
            format!("if({both_null}, NULL, {fl} - {fr})"),
        ),
        "*" => (
            format!(
                "if(abs(toFloat64({l1} * {r1}) - toFloat64({l1}) * toFloat64({r1})) <= 1e-6 * \
                 abs(toFloat64({l1}) * toFloat64({r1})), {l1} * {r1}, NULL)"
            ),
            format!("if({both_null}, NULL, {fl} * {fr})"),
        ),
        "/" if dur => (AX_NI.to_string(), format!("{fl} / {fr}")),
        "/" => (
            format!(
                "multiIf({r1} = 0, NULL, {r1} = -1, {}, intDiv({l1}, if({r1} = 0 OR {r1} = -1, \
                 1, {r1})))",
                ax_neg_int(l1)
            ),
            format!("if({both_null}, NULL, {fl} / {fr})"),
        ),
        "%" => (
            format!(
                "multiIf({r1} = 0, NULL, {r1} = -1, {l1} * 0, {l1} % if({r1} = 0 OR {r1} = -1, \
                 1, {r1}))"
            ),
            format!("if({both_null}, NULL, {fl} % {fr})"),
        ),
        "^" => {
            let pf = format!("pow(toFloat64({l1}), toFloat64({r1}))");
            let fold = format!(
                "tupleElement(arrayFold((pa, pk) -> (if(bitTest(toUInt8(assumeNotNull({r1})), \
                 pk), tupleElement(pa, 1) * tupleElement(pa, 2), tupleElement(pa, 1)), \
                 tupleElement(pa, 2) * tupleElement(pa, 2)), range(8), (toInt256(1), \
                 assumeNotNull({l1}))), 1)"
            );
            (
                format!(
                    "if({l1} IS NULL OR {r1} IS NULL OR {r1} < 0, NULL, if({r1} >= 256, \
                     multiIf({l1} = 0, 0, {l1} = 1, 1, {l1} = -1, if({r1} % 2 = 0, 1, -1), \
                     NULL), arrayElement(arrayMap(pq -> if(isFinite({pf}) AND \
                     abs(toFloat64(pq) - {pf}) <= 1e-6 * abs({pf}), pq, NULL), [{fold}]), 1)))"
                ),
                format!("if({both_null} AND coalesce({r1} >= 0, false), NULL, pow({fl}, {fr}))"),
            )
        }
        other => panic!("not an arithmetic operator: {other}"),
    };
    Ax {
        text: format!(
            "arrayElement(arrayMap((pl, pr) -> tuple({i}, {float_text}), [{}], [{}]), 1)",
            left.text, right.text
        ),
        dur,
    }
}

/// `<node> <sym> <literal>` with the node the left side, bound to `a1`, and
/// the literal an integer constant: section 5.2's arms through part 3a's
/// terms.
fn ax_compare_left(node: &Ax, sym: &str, literal: &str) -> String {
    format!(
        "arrayExists(a1 -> (coalesce(tupleElement(a1, 1) {sym} {literal}, false) OR \
         coalesce(tupleElement(a1, 2) {sym} {literal}, false)), [{}])",
        node.text
    )
}

const AX_OPS: [&str; 6] = ["+", "-", "*", "/", "%", "^"];

/// `T-C29`: every ordered pair of section 9's five operands with at least
/// one field, under each arithmetic operator, in `{ <L> <op> <R> > 3 }` —
/// 126 cells — compiles to the text this file builds from its own copy of
/// section 5.3, with no demand.
#[test]
fn t_c29_arithmetic_is_the_generated_cross_product() {
    let operands: [(&str, Ax, bool); 5] = [
        ("span.a", ax_attr("attrs", "a"), true),
        ("instrumentation.a", ax_attr("scope_attrs", "a"), true),
        ("duration", ax_duration(), true),
        ("2", ax_int("2", false), false),
        ("0.5", ax_float("0.5"), false),
    ];
    let mut cells = 0usize;
    for (lq, la, lf) in &operands {
        for (rq, ra, rf) in &operands {
            if !lf && !rf {
                continue;
            }
            for op in AX_OPS {
                cells += 1;
                let query = format!("{{ {lq} {op} {rq} > 3 }}");
                let predicate = compile_span_predicate(&filter_body(&query))
                    .unwrap_or_else(|e| panic!("{query} must compile: {e}"));
                assert_eq!(
                    predicate.sql(),
                    ax_compare_left(&ax_bin(op, la, ra), ">", "3"),
                    "{query}"
                );
                assert!(predicate.demand_messages().is_empty(), "{query}: no demand");
            }
        }
    }
    assert_eq!(cells, 126);
}

/// `T-C30`: section 9's fixed texts, byte for byte.
#[test]
fn t_c30_the_measured_arithmetic_texts() {
    assert_eq!(
        rendered(r#"{ -span.a > 0 }"#),
        "arrayExists(a1 -> (coalesce(tupleElement(a1, 1) > 0, false) OR \
         coalesce(tupleElement(a1, 2) > 0, false)), [arrayElement(arrayMap(pl -> \
         tuple(if(tupleElement(pl, 1) != 0 AND negate(tupleElement(pl, 1)) = tupleElement(pl, 1), \
         NULL, negate(tupleElement(pl, 1))), negate(tupleElement(pl, 2))), \
         [tuple(toInt256(attrs.`a`.:Int64), attrs.`a`.:Float64)]), 1)])"
    );
    assert_eq!(
        rendered(r#"{ duration / 1ms > 1 }"#),
        "arrayExists(a1 -> (coalesce(tupleElement(a1, 1) > 1, false) OR \
         coalesce(tupleElement(a1, 2) > 1, false)), [arrayElement(arrayMap((pl, pr) -> \
         tuple(CAST(NULL, 'Nullable(Int256)'), coalesce(tupleElement(pl, 2), \
         toFloat64(tupleElement(pl, 1))) / coalesce(tupleElement(pr, 2), \
         toFloat64(tupleElement(pr, 1)))), [tuple(toInt256(duration_ns), CAST(NULL, \
         'Nullable(Float64)'))], [tuple(toInt256(1000000), CAST(NULL, \
         'Nullable(Float64)'))]), 1)])"
    );
    let (first, second) = (ax_attr("attrs", "a"), ax_attr("attrs", "b"));
    assert_eq!(
        rendered(r#"{ span.a / span.b = -3 }"#),
        ax_compare_left(&ax_bin("/", &first, &second), "=", "-3")
    );
    assert_eq!(
        rendered(r#"{ span.a ^ 2 > 8 }"#),
        ax_compare_left(&ax_bin("^", &first, &ax_int("2", false)), ">", "8")
    );
    assert_eq!(
        rendered_in(r#"{ span.a * resource.r > 7 }"#),
        ax_compare_left(&ax_bin("*", &first, &ax_resource("r")), ">", "7")
    );
    assert_eq!(
        rendered(r#"{ !span.f = span.g }"#),
        "(throwIf(dynamicType(attrs.`f`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(attrs.`f`) != 'Bool', \
         'expression (!span.f) expected a boolean') + toUInt8((coalesce((NOT attrs.`f`.:Bool) = \
         attrs.`g`.:Bool, false) OR arrayExists(x -> coalesce((NOT attrs.`f`.:Bool) = x, false), \
         attrs.`g`.:`Array(Nullable(Bool))`)))) = 1"
    );
}

/// `T-C31`: a literal-only side folds to the constant it computes, and a
/// folded integer division or modulo by zero is `false`.
#[test]
fn t_c31_a_literal_only_side_folds() {
    for (folded, plain) in [
        (r#"{ span.a = 2 - 1 }"#, r#"{ span.a = 1 }"#),
        (r#"{ span.a = -7 / 2 }"#, r#"{ span.a = -3 }"#),
        (r#"{ span.a = -7 % 2 }"#, r#"{ span.a = -1 }"#),
        (r#"{ span.a = 5.0 / 2 }"#, r#"{ span.a = 2.5 }"#),
        (r#"{ span.a > 1ms + 1ms }"#, r#"{ span.a > 2000000 }"#),
    ] {
        assert_eq!(rendered(folded), rendered(plain), "{folded}");
    }
    assert_eq!(
        rendered_in(r#"{ .a = 2 ^ 3 }"#),
        rendered_in(r#"{ .a = 8 }"#)
    );
    for query in [
        r#"{ span.a = 1 / 0 }"#,
        r#"{ span.a = 1 % 0 }"#,
        r#"{ span.a + 1 / 0 > 0 }"#,
    ] {
        assert_eq!(rendered(query), "false", "{query}");
    }
    let duration_by_zero = rendered(r#"{ span.a < 1ms / 0 }"#);
    assert_ne!(duration_by_zero, "false");
    assert!(
        duration_by_zero.contains("tupleElement(a2, 2)"),
        "a duration's zero divisor is the run-time infinity: {duration_by_zero}"
    );
}

/// The cap's refusal, section 5.6.
fn cap_refusal() -> PlanError {
    PlanError::UnsupportedField(
        "an arithmetic expression of more than 64 operations is not supported".to_string(),
    )
}

/// `{ span.a + span.a + … }` with `nodes` operators.
fn span_chain(nodes: usize) -> String {
    vec!["span.a"; nodes + 1].join(" + ")
}

/// `T-C32`: a zero divisor folds the comparison to `false`, a set operand
/// beside it included; folding comes before anything else for a lone
/// field; the cap counts across the predicate and not a folded subtree.
#[test]
fn t_c32_the_order_of_the_rules_and_the_cap() {
    // A lone set opposite a side folding to no value is `false` (part 3d's
    // decision 8), and so is a set inside arithmetic beside one, under
    // every operator: the comparison is `false` before any set loop is
    // built, so an empty set's `!=` does not override it (part 3e's
    // decision 15).
    for query in [
        r#"{ 1 / 0 = event.a }"#,
        r#"{ 1 / 0 = event.a + 1 }"#,
        r#"{ event.a + 1 / 0 = 2 }"#,
        r#"{ event.a + 1 / 0 != 2 }"#,
        r#"{ 1 / 0 != event.a + 1 }"#,
    ] {
        assert_eq!(rendered(query), "false", "{query}");
    }
    assert_eq!(
        rendered(r#"{ event.a = 1 + 1 }"#),
        rendered(r#"{ event.a = 2 }"#)
    );
    let q64 = format!("{{ {} > 0 }}", span_chain(64));
    assert!(
        compile_span_predicate(&filter_body(&q64)).is_ok(),
        "64 operations compile"
    );
    let q65 = format!("{{ {} > 0 }}", span_chain(65));
    assert_eq!(refusal(&q65), cap_refusal(), "65 operations");
    let split = format!("{{ {} > 0 && {} > 0 }}", span_chain(33), span_chain(32));
    assert_eq!(refusal(&split), cap_refusal(), "33 and 32 operations");
    let ones = vec!["1"; 200].join(" + ");
    assert_eq!(
        rendered(&format!("{{ span.a = {ones} }}")),
        rendered(r#"{ span.a = 200 }"#),
        "a folded chain is not counted"
    );
}

/// Part 1's numeric pair over `number`.
fn numeric_pair_text(op: &str, number: &str) -> String {
    numeric_pair_at("attrs.`a`", op, number)
}

/// `numeric_pair`'s text at path `path` (issue #493): the two scalar arms,
/// then `has` over the two arrays for `=` and any element for the others.
fn numeric_pair_at(path: &str, op: &str, number: &str) -> String {
    let (ia, fa) = (
        format!("{path}.:`Array(Nullable(Int64))`"),
        format!("{path}.:`Array(Nullable(Float64))`"),
    );
    let arrays = if op == "=" && !number.starts_with("toInt256") {
        format!("has({ia}, {number}) OR has({fa}, {number})")
    } else {
        format!(
            "arrayExists(ae -> coalesce(ae {op} {number}, false), {ia}) OR \
             arrayExists(ae -> coalesce(ae {op} {number}, false), {fa})"
        )
    };
    format!(
        "(coalesce({path}.:Int64 {op} {number}, false) OR coalesce({path}.:Float64 {op} {number}, false) OR {arrays})"
    )
}

/// `resource.service.name`'s two halves (issue #493).
fn svc_split(string: &str, other: &str) -> String {
    format!("((service_type = 'string' AND {string}) OR (NOT service_type = 'string' AND {other}))")
}

/// `T-C33`: the literal pairs, and the literals at the 64- and 128-bit
/// edges.
#[test]
fn t_c33_literal_pairs_and_the_integer_boundaries() {
    assert_eq!(
        rendered(r#"{ "abc" =~ "a.*" }"#),
        "match('abc', '^(?:a.*)$')"
    );
    assert_eq!(
        rendered(r#"{ "abc" !~ "a.*" }"#),
        "NOT match('abc', '^(?:a.*)$')"
    );
    assert_eq!(
        rendered(r#"{ "a\nb" =~ "a.b" }"#),
        "match('a\\nb', '^(?:a.b)$')"
    );
    for pattern in ["(", "(?=a)"] {
        let got = refusal(&format!(r#"{{ "abc" =~ "{pattern}" }}"#));
        let leaf = refusal(&format!(r#"{{ name =~ "{pattern}" }}"#));
        assert_eq!(got, leaf, "{pattern}: the leaf's own error");
        assert!(
            matches!(&got, PlanError::TypeMismatch(m) if m.starts_with("invalid regex")),
            "{pattern}: {got:?}"
        );
    }
    for (query, text) in [
        (r#"{ "b" < "a" }"#, "('b' < 'a')"),
        (r#"{ 1s = 1000000000 }"#, "(1000000000 = 1000000000)"),
        (
            r#"{ 9007199254740993 = 9007199254740992.0 }"#,
            "(9007199254740993 = toFloat64('9007199254740992'))",
        ),
        (r#"{ ok != error }"#, "(1 != 2)"),
        (
            r#"{ 18446744073709551615ns = 18446744073709551615ns }"#,
            "(18446744073709551615 = 18446744073709551615)",
        ),
        (
            r#"{ 18446744073709551615ns + 1ns > 18446744073709551615ns }"#,
            "(toInt256('18446744073709551616') > 18446744073709551615)",
        ),
        (
            r#"{ 170141183460469231731687303715884105727 = 170141183460469231731687303715884105727 }"#,
            "(toInt256('170141183460469231731687303715884105727') = \
             toInt256('170141183460469231731687303715884105727'))",
        ),
        (
            r#"{ -170141183460469231731687303715884105728 < -170141183460469231731687303715884105727 }"#,
            "(toInt256('-170141183460469231731687303715884105728') < \
             toInt256('-170141183460469231731687303715884105727'))",
        ),
        (
            r#"{ 340282366920938463463374607431768211455 > 340282366920938463463374607431768211454 }"#,
            "(toInt256('340282366920938463463374607431768211455') > \
             toInt256('340282366920938463463374607431768211454'))",
        ),
        (
            r#"{ duration < 18446744073709551615ns }"#,
            "duration_ns < 18446744073709551615",
        ),
        (
            r#"{ event:timeSinceStart < 18446744073709551615ns }"#,
            "arrayExists(t -> toInt128(t) - start_ns < 18446744073709551615, events.time_ns)",
        ),
        (
            r#"{ event:timeSinceStart = 18446744073709551615 }"#,
            "arrayExists(t -> toInt128(t) - start_ns = 18446744073709551615, events.time_ns)",
        ),
    ] {
        assert_eq!(rendered(query), text, "{query}");
    }
    for (query, op, number) in [
        (
            r#"{ span.a = 340282366920938463463374607431768211455 }"#,
            "=",
            "toInt256('340282366920938463463374607431768211455')",
        ),
        (
            r#"{ span.a = -170141183460469231731687303715884105728 }"#,
            "=",
            "toInt256('-170141183460469231731687303715884105728')",
        ),
        (
            r#"{ span.a = 170141183460469231731687303715884105727 }"#,
            "=",
            "toInt256('170141183460469231731687303715884105727')",
        ),
        (
            r#"{ span.a = -(170141183460469231731687303715884105728) }"#,
            "=",
            "toInt256('-170141183460469231731687303715884105728')",
        ),
        (
            r#"{ span.a < 18446744073709551615ns }"#,
            "<",
            "18446744073709551615",
        ),
        (r#"{ span.a = -1 }"#, "=", "-1"),
    ] {
        assert_eq!(rendered(query), numeric_pair_text(op, number), "{query}");
    }
    for (query, literal) in [
        (
            r#"{ 340282366920938463463374607431768211456 = 1 }"#,
            "340282366920938463463374607431768211456",
        ),
        (
            r#"{ -170141183460469231731687303715884105729 = 1 }"#,
            "-170141183460469231731687303715884105729",
        ),
        (
            r#"{ span.a = 340282366920938463463374607431768211456 }"#,
            "340282366920938463463374607431768211456",
        ),
        (
            r#"{ span.a < -170141183460469231731687303715884105729 }"#,
            "-170141183460469231731687303715884105729",
        ),
        (
            r#"{ span.a + 340282366920938463463374607431768211456 > 0 }"#,
            "340282366920938463463374607431768211456",
        ),
        (
            r#"{ span.a + -170141183460469231731687303715884105729 > 0 }"#,
            "-170141183460469231731687303715884105729",
        ),
    ] {
        assert_eq!(
            refusal(query),
            PlanError::TypeMismatch(format!("integer literal out of range: {literal}")),
            "{query}"
        );
    }
    // The sign positions: a negative operand, a nested negation and a
    // parenthesised literal fold as the signed value.
    for (folded, plain) in [
        (r#"{ span.a = 3 - -1 }"#, r#"{ span.a = 4 }"#),
        (r#"{ span.a = - -1 }"#, r#"{ span.a = 1 }"#),
        (r#"{ span.a = -(1) }"#, r#"{ span.a = -1 }"#),
    ] {
        assert_eq!(rendered(folded), rendered(plain), "{folded}");
    }
    let negative_operand = rendered(r#"{ span.a - -1 > 0 }"#);
    assert_eq!(
        negative_operand,
        ax_compare_left(
            &ax_bin("-", &ax_attr("attrs", "a"), &ax_int("-1", false)),
            ">",
            "0"
        )
    );
    let negative_zero = rendered(r#"{ span.a > 1 / -0.0 }"#);
    assert!(
        negative_zero.contains("toFloat64('-0')"),
        "the sign of zero is kept: {negative_zero}"
    );
}

// =====================================================================
// Issue #589 part 3d — field against field with event, link and unscoped
// operands
// =====================================================================

/// One of part 3d's seven set operands (section 5.1).
#[derive(Clone, Copy)]
enum SetKind {
    /// `event.k` or `link.k`: the `JSON` array's root, and the key.
    Attr(&'static str, &'static str),
    EventName,
    TimeSinceStart,
    LinkSpanId,
    LinkTraceId,
    /// `.k`.
    Chain(&'static str),
}

struct SetSpec {
    field: Field,
    kind: SetKind,
}

/// Every class an attribute element can hold: this file's class name and
/// the stored type it is read as (part 3b's `T_c`).
const ELEMENT_TYPES: [(&str, &str); 8] = [
    ("s", "String"),
    ("i", "Int64"),
    ("f", "Float64"),
    ("b", "Bool"),
    ("sa", "Array(Nullable(String))"),
    ("ia", "Array(Nullable(Int64))"),
    ("fa", "Array(Nullable(Float64))"),
    ("ba", "Array(Nullable(Bool))"),
];

/// The seven operands `T-C34` pairs with 3c's fourteen.
fn set_operands() -> Vec<SetSpec> {
    vec![
        SetSpec {
            field: scoped(AttrScope::Event, "a"),
            kind: SetKind::Attr("events.attrs", "a"),
        },
        SetSpec {
            field: scoped(AttrScope::Link, "a"),
            kind: SetKind::Attr("links.attrs", "a"),
        },
        SetSpec {
            field: Field::Intrinsic(Intrinsic::EventName),
            kind: SetKind::EventName,
        },
        SetSpec {
            field: Field::Intrinsic(Intrinsic::EventTimeSinceStart),
            kind: SetKind::TimeSinceStart,
        },
        SetSpec {
            field: Field::Intrinsic(Intrinsic::LinkSpanId),
            kind: SetKind::LinkSpanId,
        },
        SetSpec {
            field: Field::Intrinsic(Intrinsic::LinkTraceId),
            kind: SetKind::LinkTraceId,
        },
        SetSpec {
            field: scoped(AttrScope::Unscoped, "a"),
            kind: SetKind::Chain("a"),
        },
    ]
}

/// `C(k)`, section 5.4, for the chain at position `position`: every scope's value
/// tagged with its scope, the elements of the first scope holding `k` kept.
fn chain_c(key: &str, position: usize) -> String {
    chain_c_over(key, &format!("r{position}"))
}

/// [`chain_c`] reading its resource value from the variable `rv`: part
/// 3e binds a chain occurrence's value to `cr<k>`.
fn chain_c_over(key: &str, rv: &str) -> String {
    let encoded = key.replace('.', "%2E");
    let (span, ev, lk, sc) = (
        format!("attrs.`{encoded}`"),
        format!("events.attrs.`{encoded}`"),
        format!("links.attrs.`{encoded}`"),
        format!("scope_attrs.`{encoded}`"),
    );
    let (pr, values, rt) = if key == "service.name" {
        (
            format!(
                "(service_type = 'string' OR dynamicType({rv}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
            ),
            format!(
                "[if(service_type = 'string', CAST(CAST(service, 'String'), 'Dynamic'), {rv})]"
            ),
            "[2]".to_string(),
        )
    } else {
        (
            format!(
                "dynamicType({rv}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
            ),
            format!("[{rv}]"),
            "[2]".to_string(),
        )
    };
    let tag = format!(
        "multiIf(dynamicType({span}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 1, {pr}, 2, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
         {ev}), 3, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), {lk}), 4, \
         dynamicType({sc}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 5, 0)"
    );
    format!(
        "arrayFilter((d, g) -> g = {tag} AND dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), arrayConcat([{span}], {values}, \
         {ev}, {lk}, [{sc}]), arrayConcat([1], {rt}, arrayMap(d -> 3, {ev}), arrayMap(d -> 4, \
         {lk}), [5]))"
    )
}

/// The per-class lists of section 5.3 over a `Dynamic` array `src`.
fn dynamic_lists(src: &str) -> Vec<(&'static str, String)> {
    ELEMENT_TYPES
        .iter()
        .map(|(class, type_name)| {
            (
                *class,
                format!("arrayMap(d -> dynamicElement(d, '{type_name}'), arrayFilter(d -> dynamicType(d) = '{type_name}', {src}))"),
            )
        })
        .collect()
}

impl SetSpec {
    fn needs_ctx(&self) -> bool {
        matches!(self.kind, SetKind::Chain(_))
    }

    /// `S`, section 5.1, at position `position`.
    fn array(&self, position: usize) -> String {
        match self.kind {
            SetKind::Attr(root, key) => {
                format!(
                    "arrayFilter(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), {root}.`{key}`)"
                )
            }
            SetKind::EventName => "events.name".to_string(),
            SetKind::TimeSinceStart => {
                "arrayMap(t -> toInt128(t) - start_ns, events.time_ns)".to_string()
            }
            SetKind::LinkSpanId => "arrayMap(h -> lower(hex(h)), links.span_id)".to_string(),
            SetKind::LinkTraceId => "arrayMap(h -> lower(hex(h)), links.trace_id)".to_string(),
            SetKind::Chain(_) => format!("c{position}"),
        }
    }

    fn nullable(&self) -> bool {
        matches!(self.kind, SetKind::Attr(..) | SetKind::Chain(_))
    }

    /// The element `e<n>` as a 3c operand: its arms by class.
    fn element(&self, position: usize) -> FfOperand {
        let name = format!("e{position}");
        let arms = match self.kind {
            SetKind::Attr(..) | SetKind::Chain(_) => ELEMENT_TYPES
                .iter()
                .map(|(class, t)| (*class, format!("dynamicElement({name}, '{t}')")))
                .collect(),
            SetKind::EventName | SetKind::LinkSpanId | SetKind::LinkTraceId => vec![("s", name)],
            SetKind::TimeSinceStart => vec![("i", name)],
        };
        FfOperand {
            field: self.field.clone(),
            arms,
            nullable: self.nullable(),
            needs_ctx: self.needs_ctx(),
            types: None,
            s_on_span_row: false,
            bind: false,
        }
    }

    /// `|S|`, section 5.3.
    fn count(&self, position: usize) -> String {
        match self.kind {
            SetKind::Attr(root, key) => {
                format!(
                    "arrayCount(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), {root}.`{key}`)"
                )
            }
            SetKind::EventName => "length(events.name)".to_string(),
            SetKind::TimeSinceStart => "length(events.time_ns)".to_string(),
            SetKind::LinkSpanId => "length(links.span_id)".to_string(),
            SetKind::LinkTraceId => "length(links.trace_id)".to_string(),
            SetKind::Chain(_) => format!("length(c{position})"),
        }
    }

    /// `S_c` for every class the set has, section 5.3.
    fn lists(&self, position: usize) -> Vec<(&'static str, String)> {
        match self.kind {
            SetKind::Attr(root, key) => dynamic_lists(&format!("{root}.`{key}`")),
            SetKind::Chain(_) => dynamic_lists(&format!("c{position}")),
            SetKind::EventName | SetKind::LinkSpanId | SetKind::LinkTraceId => {
                vec![("s", self.array(position))]
            }
            SetKind::TimeSinceStart => vec![("i", self.array(position))],
        }
    }

    /// A chain's presence; an event, link or intrinsic set has none.
    fn presence(&self, position: usize) -> Option<String> {
        match self.kind {
            SetKind::Chain(_) => Some(format!("notEmpty(c{position})")),
            _ => None,
        }
    }

    /// The chain's own variable and `C(k)`.
    fn chain(&self, position: usize) -> Option<(String, String)> {
        match self.kind {
            SetKind::Chain(key) => Some((format!("c{position}"), chain_c(key, position))),
            _ => None,
        }
    }

    /// The resource value the chain reads, bound to `r<n>`.
    fn bind(&self, position: usize) -> Option<(String, String)> {
        match self.kind {
            // `service.name` is read from the span row alone (D2).
            SetKind::Chain("service.name") => None,
            SetKind::Chain(key) => Some((format!("r{position}"), v_of(&ff_resource_path(key)))),
            _ => None,
        }
    }
}

/// A scalar's presence, section 5.1, at position `position`.
fn ff_presence(scalar: &FfOperand, position: usize) -> Option<String> {
    match &scalar.field {
        Field::Attribute {
            scope: AttrScope::Span,
            key,
        } => Some(format!(
            "dynamicType(attrs.`{key}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )),
        Field::Attribute {
            scope: AttrScope::Instrumentation,
            key,
        } => Some(format!(
            "dynamicType(scope_attrs.`{key}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )),
        Field::Attribute {
            scope: AttrScope::Resource,
            key,
        } if key == "service.name" => Some(format!(
            "(service_type = 'string' OR dynamicType(r{position}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'))"
        )),
        Field::Attribute {
            scope: AttrScope::Resource,
            ..
        } => Some(format!(
            "dynamicType(r{position}) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"
        )),
        Field::Intrinsic(_) => None,
        other => panic!("{other} is not one of 3c's scalars"),
    }
}

/// One side of a part-3d comparison.
#[derive(Clone, Copy)]
enum Side<'a> {
    Scalar(&'a FfOperand),
    Set(&'a SetSpec),
}

impl Side<'_> {
    fn field(&self) -> &Field {
        match self {
            Side::Scalar(s) => &s.field,
            Side::Set(s) => &s.field,
        }
    }

    fn is_set(&self) -> bool {
        matches!(self, Side::Set(_))
    }

    /// The refusal the side gives with no context, if it needs one.
    fn needs_window(&self) -> Option<PlanError> {
        match self {
            Side::Scalar(s) if s.needs_ctx => Some(PlanError::UnsupportedField(
                RESOURCE_NEEDS_WINDOW.to_string(),
            )),
            Side::Set(s) if s.needs_ctx() => Some(PlanError::UnsupportedField(
                UNSCOPED_NEEDS_WINDOW.to_string(),
            )),
            _ => None,
        }
    }

    fn bind(&self, position: usize) -> Option<(String, String)> {
        match self {
            Side::Scalar(s) if s.bind => Some((format!("r{position}"), s.bound_value())),
            Side::Scalar(_) => None,
            Side::Set(s) => s.bind(position),
        }
    }
}

/// Section 5.2: one set against a scalar, the set at position `position`.
fn element_expected(
    set: &SetSpec,
    position: usize,
    op: ComparisonOp,
    scalar: &FfOperand,
) -> String {
    let element = set.element(position);
    let body = if position == 1 {
        ff_body(&element, op, scalar)
    } else {
        ff_body(scalar, op, &element)
    };
    // Decision 9: with no term, `= < <= > >=` match nothing and `!=` keeps
    // its every-element rule over a body of `false`.
    let body = match body {
        Some(body) => body,
        None if op == ComparisonOp::Neq => "false".to_string(),
        None => return "false".to_string(),
    };
    let (element_name, array) = (format!("e{position}"), set.array(position));
    if op != ComparisonOp::Neq {
        return format!("arrayExists({element_name} -> {body}, {array})");
    }
    let scalar_presence = ff_presence(scalar, 3 - position);
    let presences: Vec<String> = if position == 1 {
        [set.presence(position), scalar_presence]
    } else {
        [scalar_presence, set.presence(position)]
    }
    .into_iter()
    .flatten()
    .collect();
    let all = format!("arrayAll({element_name} -> {body}, {array})");
    if presences.is_empty() {
        all
    } else {
        format!("({} AND {all})", presences.join(" AND "))
    }
}

/// Section 5.3: two sets, by their class lists.
fn class_lists_expected(left: &SetSpec, op: ComparisonOp, right: &SetSpec) -> String {
    let (ll, rl) = (left.lists(1), right.lists(2));
    let get = |lists: &[(&str, String)], class: &str| {
        lists
            .iter()
            .find(|(c, _)| *c == class)
            .map(|(_, t)| t.clone())
    };
    let nullable = left.nullable() || right.nullable();
    let sym = ff_symbol(op);
    let cmp = |lc: &str, rc: &str, left_text: &str, right_text: &str| {
        let (left_text, right_text) = ff_mixed(lc, rc, left_text, right_text);
        if nullable {
            format!("coalesce({left_text} {sym} {right_text}, false)")
        } else {
            format!("({left_text} {sym} {right_text})")
        }
    };
    let neq = op == ComparisonOp::Neq;
    let ordered = op_is_ordered(op);
    let mut terms = Vec::new();
    for (lc, rc, ordered_ok) in FF_SCALAR_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(lt), Some(rt)) = (get(&ll, lc), get(&rl, rc)) else {
            continue;
        };
        terms.push(if neq {
            format!(
                "arraySum(p -> arrayCount(q -> {}, {rt}), {lt})",
                cmp(lc, rc, "p", "q")
            )
        } else {
            format!(
                "arrayExists(x -> arrayExists(y -> {}, {rt}), {lt})",
                cmp(lc, rc, "x", "y")
            )
        });
    }
    // The array on the right.
    for (scalar_class, element_class, ordered_ok) in FF_ARRAY_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(lt), Some(rt)) = (
            get(&ll, scalar_class),
            get(&rl, &format!("{element_class}a")),
        ) else {
            continue;
        };
        terms.push(if neq {
            format!(
                "arraySum(p -> arrayCount(q -> (notEmpty(q) AND arrayAll(x -> {}, q)), {rt}), \
                 {lt})",
                cmp(scalar_class, element_class, "p", "x")
            )
        } else {
            format!(
                "arrayExists(x -> arrayExists(w -> arrayExists(y -> {}, w), {rt}), {lt})",
                cmp(scalar_class, element_class, "x", "y")
            )
        });
    }
    // The array on the left.
    for (scalar_class, element_class, ordered_ok) in FF_ARRAY_PAIRS {
        if ordered && !ordered_ok {
            continue;
        }
        let (Some(lt), Some(rt)) = (
            get(&ll, &format!("{element_class}a")),
            get(&rl, scalar_class),
        ) else {
            continue;
        };
        terms.push(if neq {
            format!(
                "arraySum(p -> arrayCount(q -> (notEmpty(p) AND arrayAll(x -> {}, p)), {rt}), \
                 {lt})",
                cmp(element_class, scalar_class, "x", "q")
            )
        } else {
            format!(
                "arrayExists(u -> arrayExists(x -> arrayExists(y -> {}, {rt}), u), {lt})",
                cmp(element_class, scalar_class, "x", "y")
            )
        });
    }
    // Decision 9: with no term, `!=` counts no pair, so it holds when either
    // set is empty.
    if terms.is_empty() {
        if !neq {
            return "false".to_string();
        }
        terms.push("0".to_string());
    }
    if !neq {
        return format!("({})", terms.join(" OR "));
    }
    let pred = format!(
        "(({}) = {} * {})",
        terms.join(" + "),
        left.count(1),
        right.count(2)
    );
    let presences: Vec<String> = [left.presence(1), right.presence(2)]
        .into_iter()
        .flatten()
        .collect();
    if presences.is_empty() {
        pred
    } else {
        format!("({} AND {pred})", presences.join(" AND "))
    }
}

/// The text part 3d gives `L op R`, at least one side a set: section 5.2
/// or 5.3, then 5.5's binding — the chains, left outermost, inside the
/// resource values.
fn set_pair_expected(left: Side<'_>, op: ComparisonOp, right: Side<'_>) -> String {
    let pred = match (left, right) {
        (Side::Set(a), Side::Set(b)) => class_lists_expected(a, op, b),
        (Side::Set(a), Side::Scalar(s)) => element_expected(a, 1, op, s),
        (Side::Scalar(s), Side::Set(b)) => element_expected(b, 2, op, s),
        (Side::Scalar(_), Side::Scalar(_)) => panic!("no set: 3c's ff_expected"),
    };
    if pred == "false" {
        return pred;
    }
    let mut text = pred;
    for (side, position) in [(right, 2), (left, 1)] {
        if let Side::Set(set) = side
            && let Some((chain_name, chain)) = set.chain(position)
        {
            text = format!("arrayExists({chain_name} -> {text}, [{chain}])");
        }
    }
    let binds: Vec<(String, String)> = [left.bind(1), right.bind(2)]
        .into_iter()
        .flatten()
        .collect();
    match binds.as_slice() {
        [] => text,
        [(v, value)] => format!("arrayExists({v} -> {text}, [{value}])"),
        [(v1, x1), (v2, x2)] => format!("arrayExists(({v1}, {v2}) -> {text}, [{x1}], [{x2}])"),
        many => panic!("{} binds", many.len()),
    }
}

/// `T-C34`: every ordered pair of 3c's fourteen operands and part 3d's
/// seven sets with at least one set, under each of the six operators —
/// 1,470 cells — compiles to the text this file builds from its own copy
/// of section 5, with no demand; a pair sharing no type pair under `!=`
/// expects decision 9's text. With no context the first operand needing
/// it, left before right, gives its own refusal; every other cell is the
/// same text.
#[test]
fn t_c34_set_operands_are_the_generated_cross_product() {
    let scalars = ff_operands();
    let sets = set_operands();
    assert_eq!((scalars.len(), sets.len()), (14, 7));
    let sides: Vec<Side<'_>> = scalars
        .iter()
        .map(Side::Scalar)
        .chain(sets.iter().map(Side::Set))
        .collect();
    let mut cells = 0usize;
    for left in &sides {
        for right in &sides {
            if !left.is_set() && !right.is_set() {
                continue;
            }
            for op in FF_OPS {
                cells += 1;
                let expr = field_compare_expr(left.field(), op, right.field());
                let want = set_pair_expected(*left, op, *right);
                let label = format!("{} {op} {}", left.field(), right.field());
                let got = compile_span_predicate_in(&expr, &ctx())
                    .unwrap_or_else(|e| panic!("{label} must compile in a context: {e}"));
                assert_eq!(got.sql(), want, "{label}");
                assert!(got.demand_messages().is_empty(), "{label}: no demand");
                let bare = compile_span_predicate(&expr).map(|p| p.sql().to_string());
                match left.needs_window().or_else(|| right.needs_window()) {
                    Some(refusal) => assert_eq!(bare, Err(refusal), "{label} with no context"),
                    None => assert_eq!(bare, Ok(want), "{label} with no context"),
                }
            }
        }
    }
    assert_eq!(cells, 1_470);
}

/// `T-C35`: section 5.7's texts, byte for byte, `V(a)` and `C(a)` spelled
/// out from [`ctx`].
#[test]
fn t_c35_the_set_comparison_texts() {
    assert_eq!(
        rendered(r#"{ event.a = name }"#),
        "arrayExists(e1 -> (coalesce(dynamicElement(e1, 'String') = name, false) OR \
         arrayExists(x -> coalesce(x = name, false), dynamicElement(e1, \
         'Array(Nullable(String))'))), arrayFilter(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
         events.attrs.`a`))"
    );
    assert_eq!(
        rendered(r#"{ event.a != name }"#),
        "arrayAll(e1 -> (coalesce(dynamicElement(e1, 'String') != name, false) OR \
         (notEmpty(dynamicElement(e1, 'Array(Nullable(String))')) AND arrayAll(x -> \
         coalesce(x != name, false), dynamicElement(e1, 'Array(Nullable(String))')))), \
         arrayFilter(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`a`))"
    );
    assert_eq!(
        rendered(r#"{ event:name != span.s }"#),
        "(dynamicType(attrs.`s`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND arrayAll(e1 -> (coalesce(e1 != \
         attrs.`s`.:String, false) OR (notEmpty(attrs.`s`.:`Array(Nullable(String))`) AND \
         arrayAll(x -> coalesce(e1 != x, false), attrs.`s`.:`Array(Nullable(String))`))), \
         events.name))"
    );
    assert_eq!(
        rendered(r#"{ event:timeSinceStart < duration }"#),
        "arrayExists(e1 -> (e1 < duration_ns), arrayMap(t -> toInt128(t) - start_ns, \
         events.time_ns))"
    );
    assert_eq!(
        rendered(r#"{ link:spanID != span:id }"#),
        "arrayAll(e1 -> (e1 != lower(hex(span_id))), arrayMap(h -> lower(hex(h)), \
         links.span_id))"
    );
    assert_eq!(
        rendered(r#"{ event:name = link:spanID }"#),
        "(arrayExists(x -> arrayExists(y -> (x = y), arrayMap(h -> lower(hex(h)), \
         links.span_id)), events.name))"
    );
    assert_eq!(
        rendered(r#"{ event:name != link:spanID }"#),
        "((arraySum(p -> arrayCount(q -> (p != q), arrayMap(h -> lower(hex(h)), \
         links.span_id)), events.name)) = length(events.name) * length(links.span_id))"
    );
    let c_a = "arrayFilter((d, g) -> g = multiIf(dynamicType(attrs.`a`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 1, \
               dynamicType(r1) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 2, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
               events.attrs.`a`), 3, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
               links.attrs.`a`), 4, dynamicType(scope_attrs.`a`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 5, 0) AND \
               dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), arrayConcat([attrs.`a`], [r1], events.attrs.`a`, \
               links.attrs.`a`, [scope_attrs.`a`]), arrayConcat([1], [2], arrayMap(d -> 3, \
               events.attrs.`a`), arrayMap(d -> 4, links.attrs.`a`), [5]))";
    assert_eq!(
        rendered_in(r#"{ .a != name }"#),
        format!(
            "arrayExists(r1 -> arrayExists(c1 -> (notEmpty(c1) AND arrayAll(e1 -> \
             (coalesce(dynamicElement(e1, 'String') != name, false) OR \
             (notEmpty(dynamicElement(e1, 'Array(Nullable(String))')) AND arrayAll(x -> \
             coalesce(x != name, false), dynamicElement(e1, 'Array(Nullable(String))')))), \
             c1)), [{c_a}]), [{}])",
            v_of("attrs.`a`")
        )
    );
    assert_eq!(rendered(r#"{ event.a = status }"#), "false");
    // Decision 9: `!=` with no term holds exactly when the set is empty.
    assert_eq!(
        rendered(r#"{ event:name != duration }"#),
        "arrayAll(e1 -> false, events.name)"
    );
    assert_eq!(
        rendered(r#"{ event:name != event:timeSinceStart }"#),
        "((0) = length(events.name) * length(events.time_ns))"
    );
}

/// `T-C36`: the chain needs its window and an event set does not; the
/// regex operators keep part 3a's refusal.
#[test]
fn t_c36_the_set_operand_refusals() {
    assert_eq!(
        refusal(r#"{ .a = span.b }"#),
        PlanError::UnsupportedField(UNSCOPED_NEEDS_WINDOW.to_string())
    );
    assert!(
        compile_span_predicate(&filter_body(r#"{ event.a = span.b }"#)).is_ok(),
        "an event set needs no context"
    );
    assert_eq!(
        refusal(r#"{ event.a =~ link.a }"#),
        PlanError::TypeMismatch(
            "a field-against-field comparison does not support regex operators".to_string()
        )
    );
}

/// `T-C37`: a chain operand reads the resource row, so its predicate
/// carries its window and composing it with another panics, as `T-C28`'s
/// do.
#[test]
#[should_panic(expected = "different window")]
fn t_c37_a_chain_operand_refuses_another_window() {
    let predicate =
        compile_span_predicate_in(&filter_body(r#"{ .a = span.b }"#), &ctx()).expect("compiles");
    let other = WindowSql::start_closed_end_open(T_B1_START, T_B1_END + 1);
    let _ = span_membership_sql(empty_term(), "spans", other, &predicate);
}

/// `T-C38`'s leaf cells: what `compile_span_leaf_in` answered for each of
/// the seven operands at the branch point, generated once and checked in,
/// so a change to the leaf moves only the compiled side of a cell. One
/// line per cell: operand, the leaf's operator and value, then `ok` and
/// the text or `err` and the error.
const T_C38_LEAVES: &str = include_str!("fixtures/traces_compile_v2_t_c38_leaf.tsv");

/// One outcome as `T_C38_LEAVES` writes it.
fn outcome(got: Result<String, PlanError>) -> String {
    match got {
        Ok(sql) => format!("ok\t{sql}"),
        Err(e) => format!("err\t{e:?}"),
    }
}

fn t_c38_leaf(operand: &str, leaf: &str) -> String {
    let mut found = T_C38_LEAVES.lines().filter_map(|line| {
        let mut cols = line.splitn(3, '\t');
        let (operand_cell, leaf_cell, rest) = (cols.next()?, cols.next()?, cols.next()?);
        (operand_cell == operand && leaf_cell == leaf).then(|| rest.to_string())
    });
    let one = found
        .next()
        .unwrap_or_else(|| panic!("no leaf cell for {operand} {leaf}"));
    assert!(
        found.next().is_none(),
        "two leaf cells for {operand} {leaf}"
    );
    one
}

/// What one `T-C38` row expects of every operand.
enum Shape {
    Leaf(&'static str),
    Not {
        all: bool,
    },
    False,
    /// Part 3e's build, from [`ex_expected`].
    Expr(ExShape),
    Exists {
        negated: bool,
    },
    Pair,
    Regex,
}

/// `T-C38`: section 9.1's table — the seven operands under 32 shapes, 224
/// cells, each against its exact outcome.
#[test]
fn t_c38_every_compile_path_for_every_set_operand() {
    // (query with `{F}` for the operand, the row's shape)
    let rows: [(&str, Shape); 32] = [
        ("{ {F} }", Shape::Leaf("= true")),
        ("{ !{F} }", Shape::Not { all: false }),
        ("{ !{F} = true }", Shape::Not { all: false }),
        ("{ true = !{F} }", Shape::Not { all: false }),
        ("{ !{F} != false }", Shape::Not { all: true }),
        ("{ false != !{F} }", Shape::Not { all: true }),
        ("{ {F} = 2 }", Shape::Leaf("= 2")),
        (r#"{ {F} = "x" }"#, Shape::Leaf("= \"x\"")),
        ("{ {F} < 1ms }", Shape::Leaf("< 1ms")),
        (r#"{ {F} =~ "x" }"#, Shape::Leaf("=~ \"x\"")),
        ("{ {F} = 1 + 1 }", Shape::Leaf("= 2")),
        ("{ 1ms + 1ms < {F} }", Shape::Leaf("> 2000000")),
        ("{ {F} > 1000 * 3 }", Shape::Leaf("> 3000")),
        ("{ {F} = -1 }", Shape::Leaf("= -1")),
        ("{ {F} = maxInt + 1 }", Shape::Leaf("= 9223372036854775808")),
        ("{ {F} = 1 / 0 }", Shape::False),
        ("{ 1 / 0 = {F} }", Shape::False),
        ("{ {F} < 1 % 0 }", Shape::False),
        ("{ 1 % 0 < {F} }", Shape::False),
        ("{ 1 / 0 = {F} + 1 }", Shape::False),
        ("{ {F} = 2.0 ^ 0.5 }", Shape::Expr(ExShape::VsPow)),
        ("{ {F} != nil }", Shape::Exists { negated: false }),
        ("{ {F} = nil }", Shape::Exists { negated: true }),
        ("{ {F} = span.a }", Shape::Pair),
        ("{ span.a = {F} }", Shape::Pair),
        ("{ {F} = {G} }", Shape::Pair),
        ("{ {F} =~ span.b }", Shape::Regex),
        ("{ {F} + 1 = 2 }", Shape::Expr(ExShape::PlusOneVsTwo)),
        ("{ {F} = span.b + 1 }", Shape::Expr(ExShape::VsSpanBPlusOne)),
        ("{ !{F} = span.b }", Shape::Expr(ExShape::NotVsSpanB)),
        ("{ span.b = !{F} }", Shape::Expr(ExShape::SpanBVsNot)),
        ("{ {F} = (span.b = 1) }", Shape::Expr(ExShape::VsBool)),
    ];
    let sets = set_operands();
    let span_a = ff_attr(AttrScope::Span, "attrs", "a");
    let mut cells = 0usize;
    for set in &sets {
        let field_text = set.field.to_string();
        // Section 9.1's `G`: `event:name`, or `link:spanID` opposite it.
        let other = if matches!(set.kind, SetKind::EventName) {
            &sets[4]
        } else {
            &sets[2]
        };
        for (template, shape) in &rows {
            cells += 1;
            let query = template
                .replace("{F}", &field_text)
                .replace("{G}", &other.field.to_string());
            let got = outcome(
                compile_span_predicate_in(&filter_body(&query), &ctx())
                    .map(|p| p.sql().to_string()),
            );
            let bool_err = || {
                Err(PlanError::TypeMismatch(format!(
                    "expression (!{field_text}) expected a boolean"
                )))
            };
            let want = match shape {
                Shape::Leaf(leaf) => t_c38_leaf(&field_text, leaf),
                Shape::Not { all } => outcome(match (set.kind, &set.field) {
                    (SetKind::Attr(root, key), Field::Attribute { scope, .. }) => {
                        let array = root.trim_end_matches(".attrs");
                        Ok(not_element_text(array, *scope, key, *all))
                    }
                    (SetKind::Chain(key), _) => Ok(not_chain_text(key, *all)),
                    _ => bool_err(),
                }),
                Shape::False => outcome(Ok("false".to_string())),
                Shape::Expr(shape) => outcome(ex_expected(*shape, set, other, ComparisonOp::Eq)),
                Shape::Exists { negated } => outcome(match set.kind {
                    SetKind::Attr(root, key) => {
                        let present = format!(
                            "arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), {root}.`{key}`)"
                        );
                        Ok(if *negated {
                            format!("NOT {present}")
                        } else {
                            present
                        })
                    }
                    SetKind::Chain(key) => {
                        let any = CHAIN
                            .iter()
                            .map(|scope| format!("({})", presence_fixed(*scope, key)))
                            .collect::<Vec<_>>()
                            .join(" OR ");
                        Ok(if *negated {
                            format!("NOT ({any})")
                        } else {
                            any
                        })
                    }
                    // Issue #764: an event or link intrinsic's presence is
                    // "at least one element"; `= nil` is the validator's
                    // refusal, in its words.
                    _ if *negated => Err(PlanError::TypeMismatch(format!(
                        "{field_text} = nil is not valid: intrinsics cannot be nil"
                    ))),
                    SetKind::EventName => Ok("arrayExists(n -> true, events.name)".to_string()),
                    SetKind::TimeSinceStart => {
                        Ok("arrayExists(t -> true, events.time_ns)".to_string())
                    }
                    SetKind::LinkSpanId => Ok("arrayExists(h -> true, links.span_id)".to_string()),
                    SetKind::LinkTraceId => {
                        Ok("arrayExists(h -> true, links.trace_id)".to_string())
                    }
                }),
                Shape::Pair => {
                    let me = Side::Set(set);
                    let text = if template.starts_with("{ span.a") {
                        set_pair_expected(Side::Scalar(&span_a), ComparisonOp::Eq, me)
                    } else if template.contains("{G}") {
                        set_pair_expected(me, ComparisonOp::Eq, Side::Set(other))
                    } else {
                        set_pair_expected(me, ComparisonOp::Eq, Side::Scalar(&span_a))
                    };
                    outcome(Ok(text))
                }
                Shape::Regex => outcome(Err(PlanError::TypeMismatch(
                    "a field-against-field comparison does not support regex operators".to_string(),
                ))),
            };
            assert_eq!(got, want, "{query}");
        }
    }
    assert_eq!(cells, 224);
}

/// `T-C39`: decision 7's `!=` over every element, the literal on either
/// side; part 2's `=` unchanged; decision 8's fold over the four
/// intrinsics and to no value.
#[test]
fn t_c39_not_over_a_set_and_the_folded_side() {
    assert_eq!(
        rendered(r#"{ !event.f != false }"#),
        "(throwIf(arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', \
         events.attrs.`f`), 'expression (!event.f) expected a boolean') + \
         toUInt8((arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`f`) AND NOT \
         arrayExists(b -> coalesce(b = true, false), events.attrs.`f`.:Bool)))) = 1"
    );
    let any = "(throwIf(arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', \
               events.attrs.`f`), 'expression (!event.f) expected a boolean') + \
               toUInt8(arrayExists(b -> coalesce(b = false, false), events.attrs.`f`.:Bool))) = 1";
    assert_eq!(rendered(r#"{ !event.f = true }"#), any);
    assert_eq!(rendered(r#"{ true = !event.f }"#), any);
    let link_all = "(throwIf(arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != \
                    'Bool', links.attrs.`lf`), 'expression (!link.lf) expected a boolean') + \
                    toUInt8((arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), links.attrs.`lf`) AND \
                    NOT arrayExists(b -> coalesce(b = false, false), links.attrs.`lf`.:Bool)))) \
                    = 1";
    assert_eq!(rendered(r#"{ !link.lf != true }"#), link_all);
    assert_eq!(rendered(r#"{ true != !link.lf }"#), link_all);
    assert_eq!(
        rendered(r#"{ event:timeSinceStart > 5ms + 4ms }"#),
        "arrayExists(t -> toInt128(t) - start_ns > 9000000, events.time_ns)"
    );
    assert_eq!(rendered(r#"{ event:name = 1 / 0 }"#), "false");
    assert_eq!(rendered_in(r#"{ .a < 1 % 0 }"#), "false");
}

// =====================================================================
// Issue #589 part 3e — event, link and unscoped operands in expressions
// =====================================================================

/// One occurrence of a set operand (part 3e's section 5.1): its element
/// variable `e<k>`, its set, a chain's variable `c<k>`, `C(k)` over `cr<k>`
/// and `V(k)`, and whether it is a `!F` side.
struct ExOcc {
    var: String,
    array: String,
    chain: Option<(String, String, String)>,
    negated: bool,
}

/// What the operands of one comparison contribute to section 5.4's build,
/// in pre-order, left side first.
#[derive(Default)]
struct ExFrame {
    occurrences: Vec<ExOcc>,
    /// Decision 11's presences of the scalar field leaves.
    scalars: Vec<String>,
    /// The arithmetic sides' `a<n>` and their tuples.
    a_binds: Vec<(String, String)>,
    /// A condition read in two terms.
    conditions: Vec<(String, String)>,
    /// `!F`'s demands, `(condition, message)`.
    demands: Vec<(String, String)>,
}

/// The part-3c typed `NULL` tuple of a leaf with no number.
fn ax_no_number() -> Ax {
    Ax {
        text: format!("tuple({AX_NI}, {AX_NF})"),
        dur: false,
    }
}

/// Unary minus over `operand`: part 3c's node.
fn ax_neg(operand: &Ax) -> Ax {
    Ax {
        text: format!(
            "arrayElement(arrayMap(pl -> tuple({}, negate(tupleElement(pl, 2))), [{}]), 1)",
            ax_neg_int("tupleElement(pl, 1)"),
            operand.text
        ),
        dur: operand.dur,
    }
}

impl ExFrame {
    /// Registers `set` as the next occurrence and returns its number.
    fn occurrence(&mut self, set: &SetSpec, negated: bool) -> usize {
        let occurrence = self.occurrences.len() + 1;
        let chain = match set.kind {
            SetKind::Chain(key) => Some((
                format!("c{occurrence}"),
                chain_c_over(key, &format!("cr{occurrence}")),
                v_of(&ff_resource_path(key)),
            )),
            _ => None,
        };
        self.occurrences.push(ExOcc {
            var: format!("e{occurrence}"),
            array: set.array(occurrence),
            chain,
            negated,
        });
        occurrence
    }

    /// A lone set field side: part 3d's element arms over `e<k>`.
    fn set_side(&mut self, set: &SetSpec) -> FfOperand {
        let occurrence = self.occurrence(set, false);
        set.element(occurrence)
    }

    /// `!F` as a side (section 5.3), `F` an attribute or chain set.
    fn not_side(&mut self, set: &SetSpec) -> FfOperand {
        let occurrence = self.occurrence(set, true);
        let (condition, label) = match (set.kind, &set.field) {
            (SetKind::Attr(root, key), Field::Attribute { scope, .. }) => (
                not_element_demand(root.trim_end_matches(".attrs"), key),
                format!("{scope}{key}"),
            ),
            (SetKind::Chain(key), _) => (not_chain_demand(key), format!(".{key}")),
            _ => panic!("an intrinsic `!F` is refused"),
        };
        self.demands.push((
            condition,
            format!("expression (!{label}) expected a boolean"),
        ));
        FfOperand {
            field: set.field.clone(),
            arms: vec![("b", format!("(NOT dynamicElement(e{occurrence}, 'Bool'))"))],
            nullable: true,
            needs_ctx: false,
            types: None,
            s_on_span_row: false,
            bind: false,
        }
    }

    /// A set leaf inside arithmetic (section 5.2).
    fn set_leaf(&mut self, set: &SetSpec) -> Ax {
        let occurrence = self.occurrence(set, false);
        match set.kind {
            SetKind::Attr(..) | SetKind::Chain(_) => Ax {
                text: format!(
                    "tuple(toInt256(dynamicElement(e{occurrence}, 'Int64')), dynamicElement(e{occurrence}, \
                     'Float64'))"
                ),
                dur: false,
            },
            SetKind::TimeSinceStart => Ax {
                text: format!("tuple(toInt256(e{occurrence}), {AX_NF})"),
                dur: true,
            },
            SetKind::EventName | SetKind::LinkSpanId | SetKind::LinkTraceId => ax_no_number(),
        }
    }

    /// A span attribute, lone or in arithmetic: decision 11's presence.
    fn span_attr(&mut self, key: &str) {
        self.scalars
            .push(format!("dynamicType(attrs.`{key}`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))')"));
    }

    /// An arithmetic side at `position`: its tuple bound to `a<position>`.
    fn arith_side(&mut self, position: usize, ax: Ax) -> FfOperand {
        let name = format!("a{position}");
        self.a_binds.push((name.clone(), ax.text));
        FfOperand {
            field: attr("unused"),
            arms: vec![
                ("i", format!("tupleElement({name}, 1)")),
                ("f", format!("tupleElement({name}, 2)")),
            ],
            nullable: true,
            needs_ctx: false,
            types: None,
            s_on_span_row: false,
            bind: false,
        }
    }

    /// Section 5.4's build over the two sides' arms.
    fn build(&self, left: &FfOperand, op: ComparisonOp, right: &FfOperand) -> String {
        let neq = op == ComparisonOp::Neq;
        let text = match ff_body(left, op, right) {
            Some(body) => Some(body),
            None if neq => Some("false".to_string()),
            None => None,
        };
        let text = match text {
            None => "false".to_string(),
            Some(body) => self.loops(body, neq),
        };
        if self.demands.is_empty() {
            return text;
        }
        let mut sql = String::from("(");
        for (condition, message) in &self.demands {
            sql.push_str(&format!("throwIf({condition}, '{message}') + "));
        }
        format!("{sql}toUInt8({text})) = 1")
    }

    fn loops(&self, body: String, neq: bool) -> String {
        // 1. the arithmetic sides' bindings.
        let mut text = ex_bind(&self.a_binds, body);
        // 2. each occurrence, last first.
        for occ in self.occurrences.iter().rev() {
            let each = if neq { "arrayAll" } else { "arrayExists" };
            text = format!("{each}({} -> {text}, {})", occ.var, occ.array);
        }
        // 3. `!=`: the presences — the scalar leaves, then the chains, then
        //    the `!F` sets — each text once.
        if neq {
            let mut presences: Vec<String> = Vec::new();
            let chains = self.occurrences.iter().filter_map(|occ| {
                occ.chain
                    .as_ref()
                    .map(|(var, _, _)| format!("notEmpty({var})"))
            });
            let negated = self
                .occurrences
                .iter()
                .filter(|occ| occ.negated)
                .map(|occ| format!("notEmpty({})", occ.array));
            for presence in self.scalars.iter().cloned().chain(chains).chain(negated) {
                if !presences.contains(&presence) {
                    presences.push(presence);
                }
            }
            if !presences.is_empty() {
                text = format!("({} AND {text})", presences.join(" AND "));
            }
        }
        // 4. each chain, last first.
        for occ in self.occurrences.iter().rev() {
            if let Some((var, chain, _)) = &occ.chain {
                text = format!("arrayExists({var} -> {text}, [{chain}])");
            }
        }
        // 5. the chains' resource values (no lone resource field here).
        let chains = self.occurrences.iter().enumerate().filter_map(|(i, occ)| {
            occ.chain
                .as_ref()
                .map(|(_, _, value)| (format!("cr{}", i + 1), value.clone()))
        });
        let bound: Vec<(String, String)> = self.conditions.iter().cloned().chain(chains).collect();
        ex_bind(&bound, text)
    }
}

/// Part 3c's binding of values to variables, one lambda over one-element
/// arrays.
fn ex_bind(binds: &[(String, String)], body: String) -> String {
    match binds {
        [] => body,
        [(v, x)] => format!("arrayExists({v} -> {body}, [{x}])"),
        many => {
            let vars: Vec<&str> = many.iter().map(|(v, _)| v.as_str()).collect();
            let values: Vec<String> = many.iter().map(|(_, x)| format!("[{x}]")).collect();
            format!(
                "arrayExists(({}) -> {body}, {})",
                vars.join(", "),
                values.join(", ")
            )
        }
    }
}

/// The shapes part 3e serves, each with `F` a set operand and `G` the
/// second one of `T-C38`.
#[derive(Clone, Copy, Debug)]
enum ExShape {
    /// `{ F + 1 op span.a }`
    PlusOneVsSpanA,
    /// `{ span.a op F * 2 }`
    SpanAVsTimesTwo,
    /// `{ -F op 0 }`
    NegVsZero,
    /// `{ F op (span.b = 1) }`
    VsBool,
    /// `{ !F op span.a }`
    NotVsSpanA,
    /// `{ F + G op 1 }`
    PlusG,
    /// `{ F op 2.0 ^ 0.5 }`
    VsPow,
    /// `{ F + 1 op 2 }`
    PlusOneVsTwo,
    /// `{ F op span.b + 1 }`
    VsSpanBPlusOne,
    /// `{ !F op span.b }`
    NotVsSpanB,
    /// `{ span.b op !F }`
    SpanBVsNot,
}

impl ExShape {
    fn query(self, field: &str, other: &str, op: ComparisonOp) -> String {
        let op = ff_symbol(op);
        match self {
            ExShape::PlusOneVsSpanA => format!("{{ {field} + 1 {op} span.a }}"),
            ExShape::SpanAVsTimesTwo => format!("{{ span.a {op} {field} * 2 }}"),
            ExShape::NegVsZero => format!("{{ -{field} {op} 0 }}"),
            ExShape::VsBool => format!("{{ {field} {op} (span.b = 1) }}"),
            ExShape::NotVsSpanA => format!("{{ !{field} {op} span.a }}"),
            ExShape::PlusG => format!("{{ {field} + {other} {op} 1 }}"),
            ExShape::VsPow => format!("{{ {field} {op} 2.0 ^ 0.5 }}"),
            ExShape::PlusOneVsTwo => format!("{{ {field} + 1 {op} 2 }}"),
            ExShape::VsSpanBPlusOne => format!("{{ {field} {op} span.b + 1 }}"),
            ExShape::NotVsSpanB => format!("{{ !{field} {op} span.b }}"),
            ExShape::SpanBVsNot => format!("{{ span.b {op} !{field} }}"),
        }
    }
}

/// A literal's arms.
fn ex_literal(digits: &str) -> FfOperand {
    ff_intrinsic(Intrinsic::Duration, "i", digits)
}

/// What part 3e compiles `shape` to in [`ctx`], from this file's own copy
/// of section 5: the build of 5.4 over part 3c's node rules and part 3a's
/// terms, or 5.3's refusal of an intrinsic `!F`.
fn ex_expected(
    shape: ExShape,
    set: &SetSpec,
    other_set: &SetSpec,
    op: ComparisonOp,
) -> Result<String, PlanError> {
    let mut frame = ExFrame::default();
    let intrinsic_not = || {
        Err(PlanError::TypeMismatch(format!(
            "expression (!{}) expected a boolean",
            set.field
        )))
    };
    let is_attr_or_chain = matches!(set.kind, SetKind::Attr(..) | SetKind::Chain(_));
    let (left, right) = match shape {
        ExShape::PlusOneVsSpanA => {
            let leaf = frame.set_leaf(set);
            let left = frame.arith_side(1, ax_bin("+", &leaf, &ax_int("1", false)));
            frame.span_attr("a");
            (left, ff_attr(AttrScope::Span, "attrs", "a"))
        }
        ExShape::SpanAVsTimesTwo => {
            frame.span_attr("a");
            let leaf = frame.set_leaf(set);
            let right = frame.arith_side(2, ax_bin("*", &leaf, &ax_int("2", false)));
            (ff_attr(AttrScope::Span, "attrs", "a"), right)
        }
        ExShape::NegVsZero => {
            let leaf = frame.set_leaf(set);
            (frame.arith_side(1, ax_neg(&leaf)), ex_literal("0"))
        }
        ExShape::VsBool => {
            let left = frame.set_side(set);
            // Opposite an attribute's elements the condition is read twice
            // and so bound; an intrinsic's hold no boolean at all.
            let condition = format!("({})", numeric_pair_at("attrs.`b`", "=", "1"));
            let arm = if is_attr_or_chain {
                frame.conditions.push(("b2".to_string(), condition));
                "b2".to_string()
            } else {
                condition
            };
            (left, ff_intrinsic(Intrinsic::Name, "b", &arm))
        }
        ExShape::NotVsSpanA => {
            if !is_attr_or_chain {
                return intrinsic_not();
            }
            let left = frame.not_side(set);
            frame.span_attr("a");
            (left, ff_attr(AttrScope::Span, "attrs", "a"))
        }
        ExShape::PlusG => {
            let first = frame.set_leaf(set);
            let second = frame.set_leaf(other_set);
            (
                frame.arith_side(1, ax_bin("+", &first, &second)),
                ex_literal("1"),
            )
        }
        ExShape::VsPow => {
            let left = frame.set_side(set);
            let right = frame.arith_side(2, ax_bin("^", &ax_float("2"), &ax_float("0.5")));
            (left, right)
        }
        ExShape::PlusOneVsTwo => {
            let leaf = frame.set_leaf(set);
            (
                frame.arith_side(1, ax_bin("+", &leaf, &ax_int("1", false))),
                ex_literal("2"),
            )
        }
        ExShape::VsSpanBPlusOne => {
            let left = frame.set_side(set);
            frame.span_attr("b");
            let right =
                frame.arith_side(2, ax_bin("+", &ax_attr("attrs", "b"), &ax_int("1", false)));
            (left, right)
        }
        ExShape::NotVsSpanB => {
            if !is_attr_or_chain {
                return intrinsic_not();
            }
            let left = frame.not_side(set);
            frame.span_attr("b");
            (left, ff_attr(AttrScope::Span, "attrs", "b"))
        }
        ExShape::SpanBVsNot => {
            if !is_attr_or_chain {
                return intrinsic_not();
            }
            frame.span_attr("b");
            let right = frame.not_side(set);
            (ff_attr(AttrScope::Span, "attrs", "b"), right)
        }
    };
    Ok(frame.build(&left, op, &right))
}

/// `T-C40`'s six shapes.
const T_C40_SHAPES: [ExShape; 6] = [
    ExShape::PlusOneVsSpanA,
    ExShape::SpanAVsTimesTwo,
    ExShape::NegVsZero,
    ExShape::VsBool,
    ExShape::NotVsSpanA,
    ExShape::PlusG,
];

/// `T-C38`'s `G` for `set`: `event:name`, or `link:spanID` opposite it.
fn second_set<'a>(sets: &'a [SetSpec], set: &SetSpec) -> &'a SetSpec {
    if matches!(set.kind, SetKind::EventName) {
        &sets[4]
    } else {
        &sets[2]
    }
}

/// `T-C40`: the seven set operands × six shapes × the six operators — 252
/// cells — each the exact text this file builds from its own copy of
/// section 5, or 5.3's exact refusal.
#[test]
fn t_c40_set_operands_in_expressions_are_the_generated_cross_product() {
    let sets = set_operands();
    let mut cells = 0usize;
    for set in &sets {
        let other = second_set(&sets, set);
        for shape in T_C40_SHAPES {
            for op in FF_OPS {
                cells += 1;
                let query = shape.query(&set.field.to_string(), &other.field.to_string(), op);
                let got = compile_span_predicate_in(&filter_body(&query), &ctx())
                    .map(|p| p.sql().to_string());
                assert_eq!(got, ex_expected(shape, set, other, op), "{query}");
            }
        }
    }
    assert_eq!(cells, 252);
}

/// `T-C41`: section 5.5's texts, byte for byte, `V(a)` and `C(a)` spelled
/// out from [`ctx`].
#[test]
fn t_c41_the_set_expression_texts() {
    assert_eq!(
        rendered(r#"{ -event.a > 0 }"#),
        "arrayExists(e1 -> arrayExists(a1 -> (coalesce(tupleElement(a1, 1) > 0, false) OR \
         coalesce(tupleElement(a1, 2) > 0, false)), [arrayElement(arrayMap(pl -> \
         tuple(if(tupleElement(pl, 1) != 0 AND negate(tupleElement(pl, 1)) = tupleElement(pl, \
         1), NULL, negate(tupleElement(pl, 1))), negate(tupleElement(pl, 2))), \
         [tuple(toInt256(dynamicElement(e1, 'Int64')), dynamicElement(e1, 'Float64'))]), 1)]), \
         arrayFilter(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), events.attrs.`a`))"
    );
    assert_eq!(
        rendered(r#"{ event:timeSinceStart / 1ms > 9.5 }"#),
        "arrayExists(e1 -> arrayExists(a1 -> (coalesce(tupleElement(a1, 1) > toFloat64('9.5'), \
         false) OR coalesce(tupleElement(a1, 2) > toFloat64('9.5'), false)), \
         [arrayElement(arrayMap((pl, pr) -> tuple(CAST(NULL, 'Nullable(Int256)'), \
         coalesce(tupleElement(pl, 2), toFloat64(tupleElement(pl, 1))) / \
         coalesce(tupleElement(pr, 2), toFloat64(tupleElement(pr, 1)))), [tuple(toInt256(e1), \
         CAST(NULL, 'Nullable(Float64)'))], [tuple(toInt256(1000000), CAST(NULL, \
         'Nullable(Float64)'))]), 1)]), arrayMap(t -> toInt128(t) - start_ns, events.time_ns))"
    );
    assert_eq!(
        rendered(r#"{ !event.f = span.g }"#),
        "(throwIf(arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND dynamicType(d) != 'Bool', \
         events.attrs.`f`), 'expression (!event.f) expected a boolean') + \
         toUInt8(arrayExists(e1 -> (coalesce((NOT dynamicElement(e1, 'Bool')) = \
         attrs.`g`.:Bool, false) OR arrayExists(x -> coalesce((NOT dynamicElement(e1, 'Bool')) = \
         x, false), attrs.`g`.:`Array(Nullable(Bool))`)), arrayFilter(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
         events.attrs.`f`)))) = 1"
    );
    // A duration divided by a plain number divides as a float: the
    // element's duration flag, not the divisor's, decides it.
    let tss = Ax {
        text: format!("tuple(toInt256(e1), {AX_NF})"),
        dur: true,
    };
    assert_eq!(
        rendered(r#"{ event:timeSinceStart / 7 > 1392857.1 }"#),
        format!(
            "arrayExists(e1 -> arrayExists(a1 -> (coalesce(tupleElement(a1, 1) > \
             toFloat64('1392857.1'), false) OR coalesce(tupleElement(a1, 2) > \
             toFloat64('1392857.1'), false)), [{}]), arrayMap(t -> toInt128(t) - start_ns, \
             events.time_ns))",
            ax_bin("/", &tss, &ax_int("7", false)).text
        )
    );
    let plus = ax_bin("+", &ax_no_number(), &ax_int("1", false));
    assert_eq!(
        rendered(r#"{ event:name + 1 != 2 }"#),
        format!(
            "arrayAll(e1 -> arrayExists(a1 -> (coalesce(tupleElement(a1, 1) != 2, false) OR \
             coalesce(tupleElement(a1, 2) != 2, false)), [{}]), events.name)",
            plus.text
        )
    );
    let c_a = "arrayFilter((d, g) -> g = multiIf(dynamicType(attrs.`a`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 1, \
               dynamicType(cr1) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 2, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
               events.attrs.`a`), 3, arrayExists(d -> dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), \
               links.attrs.`a`), 4, dynamicType(scope_attrs.`a`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), 5, 0) AND \
               dynamicType(d) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))'), arrayConcat([attrs.`a`], [cr1], events.attrs.`a`, \
               links.attrs.`a`, [scope_attrs.`a`]), arrayConcat([1], [2], arrayMap(d -> 3, \
               events.attrs.`a`), arrayMap(d -> 4, links.attrs.`a`), [5]))";
    let a1 = FfOperand {
        field: attr("unused"),
        arms: vec![
            ("i", "tupleElement(a1, 1)".to_string()),
            ("f", "tupleElement(a1, 2)".to_string()),
        ],
        nullable: true,
        needs_ctx: false,
        types: None,
        s_on_span_row: false,
        bind: false,
    };
    let terms = ff_body(
        &a1,
        ComparisonOp::Neq,
        &ff_attr(AttrScope::Span, "attrs", "c"),
    )
    .expect("terms");
    let node = ax_bin(
        "+",
        &Ax {
            text: "tuple(toInt256(dynamicElement(e1, 'Int64')), dynamicElement(e1, 'Float64'))"
                .to_string(),
            dur: false,
        },
        &ax_int("1", false),
    );
    assert_eq!(
        rendered_in(r#"{ .a + 1 != span.c }"#),
        format!(
            "arrayExists(cr1 -> arrayExists(c1 -> (dynamicType(attrs.`c`) IN ('String', 'Int64', 'Float64', 'Bool', 'Array(Nullable(String))', 'Array(Nullable(Int64))', 'Array(Nullable(Float64))', 'Array(Nullable(Bool))') AND \
             notEmpty(c1) AND arrayAll(e1 -> arrayExists(a1 -> {terms}, [{}]), c1)), [{c_a}]), \
             [{}])",
            node.text,
            v_of("attrs.`a`")
        )
    );
}

/// The refusal of a third set operand (decision 13).
fn too_many_sets() -> PlanError {
    PlanError::UnsupportedField(
        "a comparison with more than 2 event, link or unscoped operands is not supported"
            .to_string(),
    )
}

/// `T-C42`: decision 13's cap, counted per occurrence across both sides;
/// no outcome of `T-C38`'s or `T-C40`'s cells names a part of #589; the
/// refusals parts 3a–3d keep are unchanged.
#[test]
fn t_c42_the_limits_and_the_refusals_that_remain() {
    for query in [
        r#"{ event.a + link.a + event.b > 1 }"#,
        r#"{ event.a + event.b = link.a }"#,
        r#"{ event.a - event.a = event.a }"#,
        // The cap is applied before a side folding to no value makes the
        // comparison `false`, in either order.
        r#"{ event.a + event.a + event.a + 1 / 0 != 2 }"#,
        r#"{ 2 != event.a + event.a + event.a + 1 / 0 }"#,
    ] {
        assert_eq!(
            compile_span_predicate_in(&filter_body(query), &ctx()).map(|p| p.sql().to_string()),
            Err(too_many_sets()),
            "{query}"
        );
    }
    for query in [
        r#"{ event.a + link.a > 1 }"#,
        r#"{ event.a - event.a = 1 }"#,
    ] {
        assert!(
            compile_span_predicate_in(&filter_body(query), &ctx()).is_ok(),
            "{query} compiles"
        );
    }

    // No outcome names a part of #589.
    let sets = set_operands();
    let mut queries: Vec<String> = Vec::new();
    for set in &sets {
        let field = set.field.to_string();
        let other = second_set(&sets, set).field.to_string();
        for shape in T_C40_SHAPES {
            for op in FF_OPS {
                queries.push(shape.query(&field, &other, op));
            }
        }
        for template in [
            "{ 1 / 0 = {F} + 1 }",
            "{ {F} = 2.0 ^ 0.5 }",
            "{ {F} + 1 = 2 }",
            "{ {F} = span.b + 1 }",
            "{ !{F} = span.b }",
            "{ span.b = !{F} }",
            "{ {F} = (span.b = 1) }",
        ] {
            queries.push(template.replace("{F}", &field));
        }
    }
    assert_eq!(queries.len(), 7 * (36 + 7));
    for query in &queries {
        let got = outcome(
            compile_span_predicate_in(&filter_body(query), &ctx()).map(|p| p.sql().to_string()),
        );
        assert!(!got.contains("#589 part"), "{query}: {got}");
    }

    // The refusals parts 3a–3d keep.
    assert_eq!(
        refusal(r#"{ event.a =~ span.b }"#),
        PlanError::TypeMismatch(
            "a field-against-field comparison does not support regex operators".to_string()
        )
    );
    assert_eq!(
        refusal(r#"{ event.a + nestedSetLeft > 1 }"#),
        PlanError::UnsupportedField(
            "nestedSetLeft as an operand needs the request window: compile it with \
             compile_span_predicate_in (issue #594)"
                .to_string()
        )
    );
    assert_eq!(
        refusal(r#"{ .a + 1 = 2 }"#),
        PlanError::UnsupportedField(UNSCOPED_NEEDS_WINDOW.to_string())
    );
    assert_eq!(
        refusal(r#"{ event.a + resource.r > 1 }"#),
        PlanError::UnsupportedField(RESOURCE_NEEDS_WINDOW.to_string())
    );
}

/// `T-C43` (issue #764): `!= nil` on an intrinsic is `true` for the 17 every
/// span holds and "at least one element" for the four event and link ones,
/// with and without a context; `= nil` is the validator's refusal, in its
/// words, on every intrinsic.
#[test]
fn t_c43_presence_on_every_intrinsic() {
    for intrinsic in Intrinsic::ALL.iter().copied() {
        // No wildcard arm: a new intrinsic decides here.
        let want = match intrinsic {
            Intrinsic::EventName => "arrayExists(n -> true, events.name)",
            Intrinsic::EventTimeSinceStart => "arrayExists(t -> true, events.time_ns)",
            Intrinsic::LinkSpanId => "arrayExists(h -> true, links.span_id)",
            Intrinsic::LinkTraceId => "arrayExists(h -> true, links.trace_id)",
            Intrinsic::Name
            | Intrinsic::Duration
            | Intrinsic::Status
            | Intrinsic::Kind
            | Intrinsic::NestedSetParent
            | Intrinsic::NestedSetLeft
            | Intrinsic::NestedSetRight
            | Intrinsic::StatusMessage
            | Intrinsic::ChildCount
            | Intrinsic::SpanId
            | Intrinsic::ParentId
            | Intrinsic::TraceId
            | Intrinsic::TraceDuration
            | Intrinsic::RootName
            | Intrinsic::RootServiceName
            | Intrinsic::InstrumentationName
            | Intrinsic::InstrumentationVersion => "true",
        };
        let present = format!("{{ {intrinsic} != nil }}");
        let absent = format!("{{ {intrinsic} = nil }}");
        assert_eq!(outcome_of(&present), Ok(want.to_string()), "{present}");
        assert_eq!(
            outcome_in(&present),
            Ok(want.to_string()),
            "{present} in a context"
        );
        let refused = PlanError::TypeMismatch(format!(
            "{intrinsic} = nil is not valid: intrinsics cannot be nil"
        ));
        assert_eq!(outcome_of(&absent), Err(refused.clone()), "{absent}");
        assert_eq!(outcome_in(&absent), Err(refused), "{absent} in a context");
    }
    assert_eq!(
        outcome_of("{ !(name != nil) }"),
        Ok("NOT (true)".to_string())
    );
    assert_eq!(
        outcome_in("{nestedSetParent<0 && true && status != nil}"),
        Ok("((parent_span_id = toFixedString('', 8)) AND (true)) AND (true)".to_string())
    );
}

/// The context-free compile of `query`, as a result.
fn outcome_of(query: &str) -> Result<String, PlanError> {
    compile_span_predicate(&filter_body(query)).map(|p| p.sql().to_string())
}

/// The compile of `query` in [`ctx`], as a result.
fn outcome_in(query: &str) -> Result<String, PlanError> {
    compile_span_predicate_in(&filter_body(query), &ctx()).map(|p| p.sql().to_string())
}

// =====================================================================
// Issue #590 — the search statement
// =====================================================================

/// The predicate a search body compiles to in `ctx`: `{}` has no body and
/// is `{ true }` (the predicate compiler's own reading).
fn search_predicate(
    query: &str,
    ctx: &PredicateCtx<'_>,
) -> pulsus_read::traces::spans::predicate::SpanPredicate {
    let parsed =
        pulsus_traceql::parse(query).unwrap_or_else(|e| panic!("{query} must parse: {e:?}"));
    let body = match parsed.spanset {
        SpansetExpr::Filter(SpansetFilter { body: Some(b) }) => b,
        SpansetExpr::Filter(SpansetFilter { body: None }) => FieldExpr::Literal(Value::Bool(true)),
        other => panic!("{query}: expected one filter, got {other}"),
    };
    compile_span_predicate_in(&body, ctx).unwrap_or_else(|e| panic!("{query} must compile: {e}"))
}

/// `T-B4`: the statement bounds both span reads by the sort key's leading
/// column, rendered from `start` and from `end - 1` and divided
/// server-side.
#[test]
fn t_b4_the_search_statement_carries_the_bucket_bound() {
    let predicate = search_predicate("{}", &ctx());
    let sql = search_sql(
        empty_term(),
        "spans",
        "traces",
        t_b1_window(),
        &SearchFilter::One(predicate),
        &Projection::none(),
        20,
        3,
    );
    let bound = "intDiv(start_ns, 300000000000) BETWEEN intDiv(1790094846486853636, 300000000000) \
                 AND intDiv(1790094846486853636, 300000000000)";
    assert_eq!(sql.matches(bound).count(), 2, "{sql}");
    assert!(!sql.contains("1790094846486853637, 300000000000)"), "{sql}");
    assert_eq!(1_790_094_846_486_853_636_i64 / 300_000_000_000, 5_966_982);
}

/// The window the search goldens are rendered for: g1's three hours,
/// `[1790084801, 1790095601)` s.
fn g1_window() -> WindowSql {
    WindowSql::start_closed_end_open(1_790_084_801_000_000_000, 1_790_095_601_000_000_000)
}

/// The search goldens: file stem, query, `limit` and `spss`. Every one
/// renders through `compile_search`, its projection included: issue #591
/// part 2 serves the off-row projections `resource_attribute` and
/// `event_intrinsic` waited for, and adds the four after `instrumentation`.
const SEARCH_GOLDENS: [(&str, &str, u32, u32); 19] = [
    ("match_all", "{}", 20, 3),
    (
        "service",
        r#"{ resource.service.name = "checkout" }"#,
        20,
        3,
    ),
    (
        "span_attribute",
        r#"{ span.http.response.status_code >= 500 }"#,
        20,
        3,
    ),
    (
        "resource_attribute",
        r#"{ resource.k8s.pod.name =~ "checkout.*" }"#,
        20,
        3,
    ),
    ("event_intrinsic", r#"{ event:name = "exception" }"#, 20, 3),
    ("demand", r#"{ !span.app.cache.hit }"#, 20, 3),
    ("limits", "{}", 5, 10),
    (
        "spanset_and",
        r#"{ resource.service.name = "checkout" } && { status = error }"#,
        20,
        3,
    ),
    (
        "spanset_or",
        r#"{ resource.service.name = "frontend" } || { span.http.response.status_code >= 500 }"#,
        20,
        3,
    ),
    (
        "spanset_nested",
        r#"{ span.a = 1 } || { span.b = 2 } && { span.c = 3 }"#,
        20,
        3,
    ),
    (
        "name_and_kind",
        r#"{ name =~ "GET.*" && kind = client }"#,
        20,
        3,
    ),
    (
        "literal_and_stored",
        r#"{ span.app.user.id = "u-10013" || span.app.discount.ratio > 0.45 }"#,
        20,
        3,
    ),
    (
        "instrumentation",
        r#"{ instrumentation.otel.scope.build = "release" && instrumentation:name = "otel" }"#,
        20,
        3,
    ),
    (
        "unscoped_span",
        r#"{ .http.response.status_code >= 500 }"#,
        20,
        3,
    ),
    (
        "unscoped_resource",
        r#"{ .k8s.pod.name =~ "checkout.*" }"#,
        20,
        3,
    ),
    ("event_element", r#"{ event.retry.count > 1 }"#, 20, 3),
    (
        "link_element",
        r#"{ link.messaging.kafka.offset > 0 }"#,
        20,
        3,
    ),
    (
        "structural_child",
        r#"{ resource.service.name = "frontend" } > { status = error }"#,
        20,
        3,
    ),
    (
        "structural_parent",
        r#"{ status = error } < { status = error }"#,
        20,
        3,
    ),
];

fn search_golden_dir() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("golden")
        .join("traces_spans_search")
}

/// One golden's text: two comment lines, then the one statement.
fn search_golden(stem: &str, query: &str, limit: u32, spss: u32) -> String {
    let window = g1_window();
    let ctx = PredicateCtx {
        window,
        spans_table: "spans",
        resources_table: "resources",
        indexed: &[],
        tenant: empty_term(),
    };
    let parsed =
        pulsus_traceql::parse(query).unwrap_or_else(|e| panic!("{query} must parse: {e:?}"));
    let statement = compile_search(&parsed, &ctx, "spans", "traces", limit, spss)
        .unwrap_or_else(|e| panic!("{query} must compile: {e}"));
    format!(
        "-- case: {stem}\n-- q: {query} limit={limit} spss={spss}\n{}\n",
        statement.sql()
    )
}

/// The eighteen goldens of `golden/traces_spans_search/`, byte for byte,
/// collected and asserted once.
#[test]
fn search_statement_goldens_match() {
    let mut missing: Vec<String> = Vec::new();
    let mut drifted: Vec<String> = Vec::new();
    for (stem, query, limit, spss) in SEARCH_GOLDENS {
        let path = search_golden_dir().join(format!("{stem}.sql"));
        match std::fs::read_to_string(&path) {
            Err(e) => missing.push(format!("{stem} ({path:?}: {e})")),
            Ok(expected) => {
                if search_golden(stem, query, limit, spss) != expected {
                    drifted.push(format!("{stem} ({path:?})"));
                }
            }
        }
    }
    assert!(
        missing.is_empty() && drifted.is_empty(),
        "{} search golden(s) missing:\n{}\n{} drifted:\n{}\nif the change is intentional, run \
         `cargo test -p pulsus-read --test traces_compile_v2 -- --ignored \
         regenerate_search_statement_goldens` and review the diff",
        missing.len(),
        missing.join("\n"),
        drifted.len(),
        drifted.join("\n")
    );
}

/// Regenerates the search goldens. `#[ignore]`d: run explicitly after an
/// intentional change to the statement, review the diff, and say so.
#[test]
#[ignore = "regenerates the committed goldens; run explicitly, see doc comment"]
fn regenerate_search_statement_goldens() {
    let dir = search_golden_dir();
    std::fs::create_dir_all(&dir).expect("create golden dir");
    for (stem, query, limit, spss) in SEARCH_GOLDENS {
        let path = dir.join(format!("{stem}.sql"));
        std::fs::write(&path, search_golden(stem, query, limit, spss))
            .unwrap_or_else(|e| panic!("write {path:?}: {e}"));
    }
}

/// A predicate compiled for one window, composed into a search over
/// another, panics, as `span_membership_sql` does.
#[test]
#[should_panic(expected = "different window")]
fn search_sql_rejects_another_windows_predicate() {
    // `resource.k` reads the resource table, so the predicate carries its
    // window; `resource.service.name = "x"` reads the span row and would not.
    let predicate = search_predicate(r#"{ resource.k = "x" }"#, &ctx());
    let other = WindowSql::start_closed_end_open(T_B1_START, T_B1_END + 1);
    let _ = search_sql(
        empty_term(),
        "spans",
        "traces",
        other,
        &SearchFilter::One(predicate),
        &Projection::none(),
        20,
        3,
    );
}

// =====================================================================
// Issue #591 part 1 — the search statement answers a plain query whole
// =====================================================================

/// `compile_search` over `query` in [`ctx`], with the statement's usual
/// `limit` and `spss`.
fn compile_search_of(
    query: &str,
) -> Result<pulsus_read::traces::spans::search::SearchStatement, PlanError> {
    let parsed =
        pulsus_traceql::parse(query).unwrap_or_else(|e| panic!("{query} must parse: {e:?}"));
    compile_search(&parsed, &ctx(), "spans", "traces", 20, 3)
}

/// Section 8.2: a query whose off-row fields project nothing compiles,
/// and issue #591 part 2's section 7.1: so does one that projects an
/// off-row value.
#[test]
fn compile_search_serves_off_row_projections() {
    for query in [
        r#"{ .env != "prod" }"#,
        r#"{ resource.k !~ "x" }"#,
        r#"{ .a = nil }"#,
        r#"{ .a = .b }"#,
        r#"{ !(.a = 1) }"#,
        r#"{ .a = 1 }"#,
        r#"{ resource.k = "x" }"#,
        r#"{ event.k = "x" }"#,
        r#"{ link.k = "x" }"#,
        r#"{ event:name = "x" }"#,
        r#"{ resource.k * 2 > 5 }"#,
        r#"{ event.k * 2 > 5 }"#,
        r#"{ .k * 2 > 5 }"#,
        r#"{ event.k = event.k }"#,
        r#"{ event:timeSinceStart * 2 > 3ms }"#,
        r#"{ event:name = event:name }"#,
    ] {
        if let Err(e) = compile_search_of(query) {
            panic!("{query} must compile: {e}");
        }
    }
}

/// Section 8.2: a spanset tree reads the window once — one `FROM spans`
/// before `top` closes, and no `trace_id IN` set built from a read.
#[test]
fn a_tree_reads_the_window_once() {
    let statement =
        compile_search_of(r#"{ resource.service.name = "checkout" } && { status = error }"#)
            .unwrap_or_else(|e| panic!("spanset_and must compile: {e}"));
    let sql = statement.sql();
    let top = sql
        .find(") AS top")
        .unwrap_or_else(|| panic!("no top: {sql}"));
    assert_eq!(sql[..top].matches("FROM spans").count(), 1, "{sql}");
    assert!(!sql.contains("trace_id IN (SELECT trace_id"), "{sql}");
}

/// Section 8.2: more than 255 projection groups is refused rather than
/// wrapping the `UInt8` group index.
#[test]
fn the_projection_is_bounded() {
    // Built as a tree, not parsed: the parser's 64-level nesting limit
    // refuses a filter of 256 conditions before it reaches the compiler.
    let mut body: Option<FieldExpr> = None;
    for i in 1..=256 {
        let cond = FieldExpr::Binary {
            op: FieldOp::Cmp(ComparisonOp::Eq),
            lhs: Box::new(FieldExpr::Field(scoped(AttrScope::Span, &format!("a{i}")))),
            rhs: Box::new(FieldExpr::Literal(Value::Number(i.to_string()))),
        };
        body = Some(match body {
            None => cond,
            Some(prev) => FieldExpr::Binary {
                op: FieldOp::Bool(pulsus_traceql::BoolOp::And),
                lhs: Box::new(prev),
                rhs: Box::new(cond),
            },
        });
    }
    let query = pulsus_traceql::Query {
        spanset: SpansetExpr::Filter(SpansetFilter { body }),
        pipeline: Vec::new(),
        hints: Vec::new(),
    };
    match compile_search(&query, &ctx(), "spans", "traces", 20, 3) {
        Err(PlanError::UnsupportedField(msg)) => assert!(
            msg.contains("255"),
            "the refusal names the limit of 255 fields, got {msg:?}"
        ),
        Err(other) => panic!("expected UnsupportedField, got {other:?}"),
        Ok(_) => panic!("256 projection groups must be refused"),
    }
}

// =====================================================================
// Issue #591 part 3 — the fork routes by the plan
// =====================================================================

/// Whether the route plans `query` over [`g1_window`], with the search
/// defaults.
fn route_accepts(query: &str) -> bool {
    let parsed =
        pulsus_traceql::parse(query).unwrap_or_else(|e| panic!("{query} must parse: {e:?}"));
    plan_search_request(
        &parsed,
        &SearchParams {
            start_ns: 1_790_084_801_000_000_000,
            end_ns: 1_790_095_601_000_000_000,
            limit: 20,
            spss: 3,
        },
        &StatementTables {
            spans: "spans",
            error_spans: "error_spans",
            resources: "resources",
            traces: "traces",
            indexed: &[],
            tenant: empty_term(),
        },
        64,
    )
    .is_ok()
}

/// Section 6.1: `plan_statement` refuses every shape of section 3.1's
/// table that reaches it — a `|` stage, a structural operator, a
/// nested-set or trace-level intrinsic, part 2's residual set shapes — and
/// gives a statement for a covered search.
#[test]
fn the_route_refuses_and_serves_each_shape() {
    let mut wrong = Vec::new();
    for query in [
        r#"{ event.k * event.k > 5 }"#,
        r#"{ .k + 1 > .k }"#,
        r#"{ link.lk - link.lk != 0 }"#,
    ] {
        if route_accepts(query) {
            wrong.push(format!("{query}: served, must be refused"));
        }
    }
    for query in [
        r#"{ event.k * 2 > 5 }"#,
        r#"{ .k = .k }"#,
        r#"{ span.k = "x" }"#,
        "{}",
        // Issue #602 part 1: an aggregate over any attribute scope, a key
        // at any scope, and a field inside a boolean-valued operand.
        r#"{ .a = 1 } | avg(resource.k) > 1"#,
        r#"{ .a = 1 } | sum(event.e) > 1"#,
        r#"{ .a = 1 } | max(link.l) > 1"#,
        r#"{ .a = 1 } | min(instrumentation.i) > 1"#,
        r#"{ .a = 1 } | by(event.e)"#,
        r#"{ .a = 1 } | by(resource.k)"#,
        r#"{ .a = 1 } | by(link.l)"#,
        r#"{ .a = 1 } | by(instrumentation.i)"#,
        r#"{ .a = 1 } | by(.u)"#,
        r#"{ (event.k = 1) = true }"#,
        r#"{ !event.k = false }"#,
        // Issue #592 part 1: later `{…}` filters and `select()` after a
        // single filter.
        r#"{ .a = 1 } | { }"#,
        r#"{ .a = 1 } | ({ name = "b" })"#,
        r#"{ } | { .a = 1 } | { name = "b" }"#,
        r#"{ .a = 1 } | select(name)"#,
        r#"{ status = error } | select(span.http.status_code, .foo, resource.service.name)"#,
        // Issue #592 part 2: the four inventory rows, and two shapes.
        r#"{ .a = 1 } | by(resource.service.name)"#,
        r#"{ .a = 1 } | coalesce()"#,
        r#"{ .a = 1 } | by(name) | { name = "b" }"#,
        r#"{ .a = 1 } | { name = "b" } | by(name)"#,
        r#"{ } | by(span.a) | coalesce()"#,
        r#"{ } | by(status) | select(span.a)"#,
        // Issue #592 part 3: the six inventory rows, and three shapes.
        r#"{ resource.service.name = "checkout" } | avg(duration) > 100ms"#,
        r#"{ .a = 1 } | count() > 2 | select(duration)"#,
        r#"{ status = error } | count() > 3"#,
        r#"{} | max(duration) <= 5s"#,
        r#"{} | min(.retries) < 2"#,
        r#"{} | sum(span.bytes) >= 1000"#,
        r#"{ resource.service.name = "checkout" } | count() > 5 | { status = error }"#,
        r#"{ } | { status = error } | count() > 1"#,
        r#"{ } | count() > 2 | coalesce()"#,
        // Issue #602 part 2a: a tree with a later filter, an aggregate
        // with `by()`, two aggregates, two `by()`s, and a `by()` after
        // `coalesce()`.
        r#"{ .a = 1 } && { .b = 2 } | { .c = 3 }"#,
        r#"{ .a = 1 } | by(name) | count() > 1"#,
        r#"{ .a = 1 } | count() > 1 | by(name)"#,
        r#"{ .a = 1 } | count() > 1 | count() > 2"#,
        r#"{ .a = 1 } | by(span.a) | by(name)"#,
        r#"{ .a = 1 } | by(span.a) | coalesce() | by(name)"#,
        // Issue #593 part 1: the ten inventory rows, and four shapes.
        r#"{ .a = 1 } > { .b = 2 } > { .c = 3 }"#,
        r#"{ .a = 1 } > { .b = 2 }"#,
        r#"{ .a = 1 } < { .b = 2 }"#,
        r#"{ .a = 1 } !> { .b = 2 }"#,
        r#"{ .a = 1 } !~ { .b = 2 }"#,
        r#"({ .a = 1 } && { .b = 2 }) > { .c = 3 }"#,
        r#"{ .a = 1 } ~ { .b = 2 } | count() > 1"#,
        r#"{ .a = 1 } ~ { .b = 2 }"#,
        r#"{ .a = 1 } &> { .b = 2 }"#,
        r#"{ .a = 1 } &~ { .b = 2 }"#,
        r#"({ .a = 1 } > { .b = 2 }) && { .c = 3 }"#,
        r#"{ .a = 1 } &< ({ .b = 2 } || { .c = 3 })"#,
        r#"{ .a = 1 } !< { .b = 2 } | by(name)"#,
        r#"{ .a = 1 } > { .b = 2 } | { .c = 3 } | select(span.d)"#,
        // Issue #593 part 2: the three inventory rows, and three shapes.
        r#"{ .a = 1 } && { .b = 2 } >> { .c = 3 } || { .d = 4 }"#,
        r#"{ .a = 1 } << { .b = 2 }"#,
        r#"{ .a = 1 } >> { .b = 2 }"#,
        r#"{ .a = 1 } !<< { .b = 2 }"#,
        r#"({ .a = 1 } > { .b = 2 }) && ({ .c = 3 } &>> { .d = 4 })"#,
        r#"{ .a = 1 } !>> { .b = 2 } | by(name)"#,
        // Issue #594 part 1: two inventory rows, and three shapes.
        r#"{ traceDuration > 1s }"#,
        r#"{ span:childCount > 2 }"#,
        r#"{ rootName = "x" } | count() > 1"#,
        r#"{ span:childCount < 1 } && { trace:rootService = "a" }"#,
        r#"{ trace:duration > 1s } >> { }"#,
        // Issue #594 part 2: three inventory rows, and four shapes.
        r#"{ nestedSetLeft > 0 }"#,
        r#"{ nestedSetParent < 0 }"#,
        r#"{ nestedSetRight >= 1 }"#,
        r#"{ nestedSetLeft > 0 } | select(name)"#,
        r#"{ nestedSetParent < 0 } && { name = "a" }"#,
        r#"{ nestedSetParent < 0 } > { }"#,
        r#"{ nestedSetParent < 0 } | by(name)"#,
        // Issue #594 part 3: the per-trace values as operands, and the
        // seven as by() keys.
        r#"{ .a = trace:duration }"#,
        r#"{ event.k = trace:rootName }"#,
        r#"{ duration * 2 > traceDuration }"#,
        r#"{ rootServiceName != resource.service.name } > { }"#,
        r#"{ } | by(trace:duration)"#,
        r#"{ } | by(rootName)"#,
        r#"{ } | by(trace:rootService) | coalesce()"#,
        r#"{ } | by(span:childCount)"#,
        r#"{ } | by(nestedSetParent)"#,
        r#"{ } | by(nestedSetLeft)"#,
        r#"{ name = "a" } | by(nestedSetRight)"#,
        // Issue #594 part 4: a child count or a number as an operand, a
        // numbered comparison in any statement, and select() of the seven.
        r#"{ nestedSetLeft = nestedSetParent }"#,
        r#"{ nestedSetLeft + 1 > 2 }"#,
        r#"{ span:childCount + 1 > 2 }"#,
        r#"{ span:childCount = nestedSetLeft }"#,
        r#"{ nestedSetLeft > 2 } && { nestedSetParent < 0 }"#,
        r#"{ nestedSetParent < 0 } > { nestedSetLeft > 2 }"#,
        r#"{ nestedSetLeft > 0 } | by(name)"#,
        r#"{ } | { nestedSetLeft = 0 } | count() > 1"#,
        r#"{ nestedSetLeft > 1 && nestedSetRight < 6 }"#,
        r#"{ } | select(nestedSetLeft, trace:duration, span:childCount)"#,
        r#"{ trace:rootName = name } | by(resource.service.name)"#,
        // Issue #602 part 2b.
        r#"{ .a = 1 } | by(trace:id) | coalesce()"#,
    ] {
        if !route_accepts(query) {
            wrong.push(format!("{query}: refused, must be served"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #592 part 3: a float `sum`/`avg` adds in today's order — the
/// spanset's, ascending `(start_ns, span_id)` — by an ordered fold, not
/// the database's own `sum`, whose order is its reading strategy's.
#[test]
fn a_float_sum_folds_in_span_order() {
    for query in [
        r#"{ } | sum(span.n) > 0"#,
        r#"{ } | avg(span.n) > 0"#,
        r#"{ } | sum(duration) > 1s"#,
        r#"{ } | avg(duration) > 1s"#,
    ] {
        let sql = compile_search_of(query)
            .unwrap_or_else(|e| panic!("{query}: {e:?}"))
            .sql()
            .to_string();
        assert!(
            sql.contains(
                "arrayFold((acc, e) -> acc + e.1, arraySort(e -> (e.2, e.3), ml0), toFloat64('-0'))"
            ) && sql.contains(", start_ns, span_id), ")
                && sql.contains(" AS l0,")
                && !sql.contains("sumIf(toFloat64(duration_ns)")
                && !sql.contains("sumIf(assumeNotNull(")
                && !sql.contains("avgIf("),
            "{query}: the float sum must fold in span order"
        );
    }
}

/// Issue #594 part 1: every trace leaf of a statement reads one per-trace
/// scalar, and a child leaf reads it for the trace's outside buckets.
#[test]
fn one_per_trace_read_serves_every_leaf() {
    let count = |sql: &str, needle: &str| sql.matches(needle).count();
    let statement = compile_search_of(
        r#"{ trace:rootService = "a" && trace:duration > 1h } | { rootName != "b" }"#,
    )
    .expect("served");
    let sql = statement.sql();
    assert_eq!(count(sql, "FROM traces"), 2, "{sql}");
    let defs: Vec<&str> = sql
        .match_indices(" AS tl_")
        .map(|(i, _)| &sql[i + 4..i + 39])
        .collect();
    assert_eq!(defs.len(), 3, "{sql}");
    for definition in &defs {
        assert_eq!(
            count(sql, &format!(" AS {definition}")),
            1,
            "{definition} defined once"
        );
    }
    let statement = compile_search_of(r#"{ span:childCount > 2 }"#).expect("served");
    assert_eq!(
        count(statement.sql(), "FROM traces"),
        2,
        "{}",
        statement.sql()
    );
    assert!(
        statement.sql().contains("per_trace.1"),
        "{}",
        statement.sql()
    );
    let statement = compile_search_of(r#"{ name = "a" }"#).expect("served");
    assert_eq!(
        count(statement.sql(), "FROM traces"),
        1,
        "{}",
        statement.sql()
    );
}

/// Issue #594 part 2 (`T-A21`): a `nestedSetParent` comparison that holds
/// for `-1` alone reads no numbering; any other nested-set comparison
/// reads it, scoped per read.
#[test]
fn a_root_comparison_reads_no_numbering() {
    let count = |sql: &str, needle: &str| sql.matches(needle).count();
    for query in [
        "{ nestedSetParent < 0 }",
        "{ nestedSetParent = -1 }",
        "{ nestedSetParent <= -0.5 }",
        "{ 0 > nestedSetParent }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let sql = statement.sql();
        assert!(
            sql.contains("parent_span_id = toFixedString('', 8)")
                && !sql.contains("arrayFold")
                && !sql.contains("RECURSIVE")
                && !sql.contains("nested_keys"),
            "{query}: {sql}"
        );
    }
    for query in [
        "{ nestedSetParent < 1 }",
        "{ nestedSetLeft > 5 }",
        "{ nestedSetLeft > 2 && nestedSetParent < 0 }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let sql = statement.sql();
        for needle in [
            "WITH trace_keys AS nested_keys ",
            "WITH detail_keys AS nested_keys ",
            " AS trace_keys,",
            " AS detail_keys,",
            " AS nested_values",
        ] {
            assert_eq!(count(sql, needle), 1, "{query}: {needle} in {sql}");
        }
    }
    // The numbering groups traces in blocks of 256 (section 4.1).
    let statement = compile_search_of("{ nestedSetLeft > 5 }").expect("served");
    assert_eq!(
        statement
            .sql()
            .matches("SETTINGS max_block_size = 256")
            .count(),
        4,
        "{}",
        statement.sql()
    );
    let statement = compile_search_of(r#"{ name = "a" }"#).expect("served");
    assert!(
        !statement.sql().contains("nested_keys"),
        "{}",
        statement.sql()
    );
    // Issue #594 part 4: in every other statement, and twice, each read
    // binds its own traces' numbering.
    for query in [
        "{ nestedSetLeft > 2 } && { nestedSetParent < 0 }",
        "{ nestedSetParent < 0 } > { nestedSetLeft > 2 }",
        "{ nestedSetLeft > 0 } | by(name)",
        "{ } | { nestedSetLeft = 0 }",
        "{ nestedSetLeft > 0 } | count() > 1",
        "{ nestedSetLeft > 1 && nestedSetRight < 6 }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let sql = statement.sql();
        for needle in [
            "WITH trace_keys AS nested_keys ",
            "WITH detail_keys AS nested_keys ",
            " AS trace_keys,",
            " AS detail_keys,",
            " AS nested_values",
        ] {
            assert_eq!(count(sql, needle), 1, "{query}: {needle} in {sql}");
        }
    }
    // A sliced statement numbers the traces that reach its slice.
    let parsed = pulsus_traceql::parse("{ nestedSetLeft > 5 }").expect("parses");
    let slice = WindowSql::start_closed_end_open(T_B1_END - 300_000_000_000, T_B1_END);
    let statement = pulsus_read::traces::spans::search::compile_search_sliced(
        &parsed,
        &ctx(),
        "spans",
        "traces",
        20,
        3,
        64,
        Some(slice),
    )
    .expect("served");
    assert!(
        statement.sql().contains(
            "AND last_start_ns >= 1790094546486853637 AND start_ns <= 1790094846486853636))) AS trace_keys"
        ),
        "{}",
        statement.sql()
    );
}

/// Issue #595 part 2: a filter carries `indexHint(has(<index expression>,
/// '<value>'))` exactly for each `key = "<string>"` among its body's
/// top-level `&&` operands on an indexed key of that scope, and nothing
/// for any other shape.
#[test]
fn a_filter_hints_only_what_its_body_requires() {
    use pulsus_config::IndexedScope;
    use pulsus_read::traces::spans::attr_index::IndexedAttr;
    let attr = |scope, key: &str| IndexedAttr {
        scope,
        key: key.to_string(),
    };
    let indexed = [
        attr(IndexedScope::Span, "app.request.id"),
        attr(IndexedScope::Span, "app.code"),
        attr(IndexedScope::Event, "exception.type"),
    ];
    // The index expressions, written out here rather than taken from the
    // code under test: a span key's every string, and an event key's.
    let span_expr = |path: &str| {
        format!(
            "arrayMap(x -> ifNull(x, ''), arrayConcat(attrs.`{path}`.:`Array(Nullable(String))`, [attrs.`{path}`.:String]))"
        )
    };
    let event_expr = |path: &str| {
        format!(
            "arrayMap(x -> ifNull(x, ''), arrayConcat(events.attrs.`{path}`.:String, arrayFlatten(events.attrs.`{path}`.:`Array(Nullable(String))`)))"
        )
    };
    let window = pulsus_read::traces::window_sql::WindowSql::start_closed_end_open(
        1_000_000_000_000,
        2_000_000_000_000,
    );
    let ctx = pulsus_read::traces::spans::predicate::PredicateCtx {
        window,
        spans_table: "spans",
        resources_table: "resources",
        indexed: &indexed,
        tenant: empty_term(),
    };
    let req = |v: &str| format!("indexHint(has({}, '{v}'))", span_expr("app%2Erequest%2Eid"));
    let mut wrong = Vec::new();
    for (query, want) in [
        (r#"{ span.app.request.id = "r1" }"#, vec![req("r1")]),
        (r#"{ "r1" = span.app.request.id }"#, vec![req("r1")]),
        (
            r#"{ span.app.request.id = "r1" && name = "x" }"#,
            vec![req("r1")],
        ),
        (
            r#"{ span.app.request.id = "r1" && span.app.code = "500" }"#,
            vec![
                req("r1"),
                format!("indexHint(has({}, '500'))", span_expr("app%2Ecode")),
            ],
        ),
        (r#"{ span.app.request.id = "it's" }"#, vec![req("it\\'s")]),
        (
            r#"{ event.exception.type = "boom" }"#,
            vec![format!(
                "indexHint(has({}, 'boom'))",
                event_expr("exception%2Etype")
            )],
        ),
        (
            r#"{ span.app.request.id = "r1" } && { name = "x" }"#,
            vec![req("r1")],
        ),
        (r#"{ span.app.request.id = "r1" || name = "x" }"#, vec![]),
        (r#"{ !(span.app.request.id = "r1") }"#, vec![]),
        (r#"{ span.app.request.id != "r1" }"#, vec![]),
        (r#"{ span.app.request.id =~ "r1" }"#, vec![]),
        ("{ span.app.code = 500 }", vec![]),
        (r#"{ .app.request.id = "r1" }"#, vec![]),
        (r#"{ resource.app.request.id = "r1" }"#, vec![]),
        (r#"{ span.other = "r1" }"#, vec![]),
        (r#"{ span.exception.type = "boom" }"#, vec![]),
        (
            r#"{ span.app.request.id = "r1" } >> { name = "x" }"#,
            vec![],
        ),
    ] {
        let st = pulsus_read::traces::spans::search::compile_search(
            &pulsus_traceql::parse(query).unwrap(),
            &ctx,
            "spans",
            "traces",
            20,
            3,
        )
        .unwrap_or_else(|e| panic!("{query}: {e}"));
        let sql = st.sql();
        let mut got: Vec<String> = Vec::new();
        let mut rest = sql;
        while let Some(i) = rest.find("indexHint(") {
            let tail = &rest[i..];
            let end = tail.find(")) AND ").map(|j| j + 2).unwrap_or(tail.len());
            let hint = tail[..end].to_string();
            if !got.contains(&hint) {
                got.push(hint);
            }
            rest = &tail[end..];
        }
        if got != want {
            wrong.push(format!("{query}\n  got  {got:?}\n  want {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #594 part 3: a per-trace value read as an operand is a lookup into
/// one scalar per value, over the traces reaching the part of the window
/// the top-K reads; a by() key on one of the seven reads the returned
/// traces after the top-K.
#[test]
fn a_trace_value_reads_the_traces_its_top_k_reads() {
    let count = |sql: &str, needle: &str| sql.matches(needle).count();
    let predicate =
        compile_span_predicate(&filter_body("{ duration = trace:duration }")).expect("compiles");
    assert_eq!(
        predicate.sql(),
        "(coalesce(duration_ns = transform(trace_id, tv_duration.1, tv_duration.2, \
         CAST(NULL, 'Nullable(Int64)')), false))"
    );
    let whole = compile_search_of("{ duration = trace:duration }").expect("served");
    let (first, last) = (
        t_b1_window().first_included_ns(),
        t_b1_window().last_included_ns(),
    );
    assert_eq!(
        count(
            whole.sql(),
            &format!(
                "HAVING max(last_start_ns) >= {first} AND min(start_ns) <= {last})) AS tv_duration,"
            )
        ),
        1,
        "{}",
        whole.sql()
    );
    let parsed = pulsus_traceql::parse("{ duration = trace:duration }").expect("parses");
    let slice = WindowSql::start_closed_end_open(T_B1_END - 300_000_000_000, T_B1_END);
    let sliced = pulsus_read::traces::spans::search::compile_search_sliced(
        &parsed,
        &ctx(),
        "spans",
        "traces",
        20,
        3,
        64,
        Some(slice),
    )
    .expect("served");
    assert_eq!(
        count(
            sliced.sql(),
            "HAVING max(last_start_ns) >= 1790094546486853637 AND min(start_ns) <= 1790094846486853636)) AS tv_duration,"
        ),
        1,
        "{}",
        sliced.sql()
    );
    let statement = compile_search_of("{ name = trace:rootName && trace:rootService != name }")
        .expect("served");
    for (needle, count_wanted) in [
        (" AS tv_root_name,", 1),
        (" AS tv_root_service,", 1),
        ("tv_duration", 0),
    ] {
        assert_eq!(
            count(statement.sql(), needle),
            count_wanted,
            "{needle}: {}",
            statement.sql()
        );
    }
    for query in ["{ trace:duration > 1s }", r#"{ name = "a" }"#] {
        let statement = compile_search_of(query).expect("served");
        assert_eq!(
            count(statement.sql(), "tv_"),
            0,
            "{query}: {}",
            statement.sql()
        );
    }
    for (query, values, keys, numbering) in [
        ("{ } | by(trace:rootService)", 1, 0, 0),
        ("{ } | by(span:childCount)", 1, 1, 0),
        ("{ } | by(nestedSetLeft)", 1, 1, 1),
        ("{ } | by(name)", 0, 0, 0),
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e:?}"));
        let sql = statement.sql();
        assert_eq!(
            (
                count(sql, ") AS group_values"),
                count(sql, ") AS group_keys"),
                count(sql, "SETTINGS max_block_size = 256"),
                count(sql, " AND trace_id IN (SELECT arrayJoin(top.1))"),
            ),
            // The per-trace read's own trace id condition follows its
            // tenant term (issue #738), so it is counted once beside the
            // lookups'.
            (values, keys, numbering, values + 1),
            "{query}: {sql}"
        );
    }
}

/// Issue #594 part 4: a comparison reading a child count or a number is the
/// membership of the read's spans joined to them; a literal side folds to
/// part 1's leaf; `select()` of a number reads the returned traces'.
#[test]
fn a_count_or_number_operand_joins_the_read_spans() {
    let count = |sql: &str, needle: &str| sql.matches(needle).count();
    let text = |query: &str| {
        compile_span_predicate_in(&filter_body(query), &ctx())
            .unwrap_or_else(|e| panic!("{query}: {e:?}"))
            .sql()
            .to_string()
    };
    let keys = "(intDiv(start_ns, 300000000000), trace_id) IN (SELECT arrayJoin(nested_keys))";
    let child_text = text("{ span:childCount + 1 > 2 }");
    assert!(
        child_text.starts_with(&format!(
            "(trace_id, span_id) IN (SELECT trace_id, span_id FROM spans LEFT JOIN (SELECT \
             trace_id, parent_span_id AS span_id, count() AS pv_children FROM spans WHERE org_id = '' AND {keys} \
             AND parent_span_id != toFixedString('', 8) GROUP BY trace_id, parent_span_id) AS \
             pv_c USING (trace_id, span_id) WHERE org_id = '' AND {keys} AND ("
        )) && count(&child_text, "pv_n") == 0,
        "{child_text}"
    );
    let number_text = text("{ nestedSetLeft = nestedSetParent + 1 }");
    assert_eq!(
        (
            count(&number_text, ") AS pv_n USING (trace_id, span_id)"),
            count(&number_text, "max_block_size = 256"),
            count(&number_text, "pv_c")
        ),
        (1, 1, 0),
        "{number_text}"
    );
    let both_text = text("{ span:childCount = nestedSetLeft }");
    assert_eq!(
        (
            count(&both_text, ") AS pv_n USING"),
            count(&both_text, ") AS pv_c USING")
        ),
        (1, 1),
        "{both_text}"
    );
    let having_text = text("{ span:childCount > 1 + 1 }");
    assert!(
        having_text.contains("HAVING uniqExact(span_id, start_ns, kind) > 2")
            && !having_text.contains("pv_"),
        "{having_text}"
    );
    let statement = compile_search_of("{ } | select(nestedSetLeft)").expect("served");
    assert_eq!(
        (
            count(statement.sql(), " AS detail_keys,"),
            count(statement.sql(), " AS nested_values"),
            count(statement.sql(), "nested_keys")
        ),
        (1, 1, 0),
        "{}",
        statement.sql()
    );
    let statement =
        compile_search_of("{ } | select(trace:duration, span:childCount)").expect("served");
    assert_eq!(
        count(statement.sql(), "nested_values"),
        0,
        "{}",
        statement.sql()
    );
}

// =====================================================================
// Issue #602 part 1 — every key, aggregate argument and projected value
// the previous engine reads, read by the statement
// =====================================================================

/// The 27 queries of fixture K (issue #602 part 1, section 4.2), which the
/// live suite answers on the statement.
const FIXTURE_K_QUERIES: [&str; 27] = [
    "{ } | by(.u)",
    "{ } | by(resource.u)",
    "{ } | by(resource.rk)",
    "{ } | by(instrumentation.u)",
    "{ } | by(event.u)",
    "{ } | by(link.u)",
    "{ } | by(duration)",
    "{ } | by(statusMessage)",
    "{ } | by(span:parentID)",
    "{ } | by(span:id)",
    "{ } | by(instrumentation:name)",
    "{ } | by(instrumentation:version)",
    "{ } | by(.service.name)",
    "{ } | sum(resource.rk) > 0",
    "{ } | max(instrumentation.u) > 2",
    "{ } | max(event.u) > 0",
    "{ } | avg(link.lk) > 1",
    "{ !.f = true }",
    "{ !span.f = true }",
    "{ (.u = 3) = true }",
    r#"{ (span.u = "span") = true }"#,
    "{ (event.u = 3) = true }",
    r#"{ (statusMessage = "boom") = true }"#,
    r#"{ !(statusMessage = "boom") = false }"#,
    r#"{ (resource.service.name = "svc-k") = true }"#,
    r#"{ (instrumentation:name = "lib-a") = true }"#,
    r#"{ (name = "k1") = true }"#,
];

/// The two queries the statement refuses as a `400` (issue #602 part 2b).
const PART_TWO: [&str; 2] = ["{ !-.a }", "{ -!.a }"];

/// Section 4.4: the statement compiles fixture K's 27 queries and
/// refuses the two arithmetic negations part 2b answers `400`.
#[test]
fn the_statement_compiles_fixture_k_and_refuses_the_two_negations() {
    let mut wrong = Vec::new();
    for text in FIXTURE_K_QUERIES {
        if let Err(e) = compile_search_of(text) {
            wrong.push(format!("{text}: refused: {e}"));
        }
    }
    for text in PART_TWO {
        if compile_search_of(text).is_ok() {
            wrong.push(format!("{text}: compiled, must be refused"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Section 4.4: no statement reads a value off its typed path, and none
/// carries an off-path demand.
#[test]
fn no_statement_reads_a_value_off_its_path() {
    for query in [
        "{ } | by(span.a)",
        "{ } | select(.a)",
        "{ } | min(.a) < 1",
        "{ .a != nil }",
    ] {
        let statement =
            compile_search_of(query).unwrap_or_else(|e| panic!("{query} must compile: {e}"));
        assert!(
            statement.demands().is_empty(),
            "{query}: demands {:?}",
            statement.demands()
        );
        let sql = statement.sql();
        assert!(
            !sql.contains("attrs_other") && !sql.contains(".^"),
            "{query} reads a value off its path:\n{sql}"
        );
    }
}

/// Section 4.4 (D4, D9): an event or link intrinsic as a `by()` key is
/// refused with the previous planner's text, naming its own field;
/// `by(trace:id)` is served (issue #602 part 2b).
#[test]
fn an_event_or_link_intrinsic_key_is_refused() {
    let collection = |field: &str| {
        format!(
            "by({field}): grouping by a span-event / span-link intrinsic is not supported \
             (a span carries a collection of events/links, so there is no single group value)"
        )
    };
    for (query, want) in [
        ("{ } | by(event:name)", collection("event:name")),
        (
            "{ } | by(event:timeSinceStart)",
            collection("event:timeSinceStart"),
        ),
        ("{ } | by(link:spanID)", collection("link:spanID")),
        ("{ } | by(link:traceID)", collection("link:traceID")),
    ] {
        match compile_search_of(query) {
            Err(PlanError::UnsupportedField(msg)) => {
                assert_eq!(msg, want, "{query}");
            }
            Err(other) => panic!("{query}: expected UnsupportedField, got {other:?}"),
            Ok(s) => panic!("{query}: expected a refusal, compiled to {}", s.sql()),
        }
    }
}

/// Issue #602 part 2a, plan §3.5: a shape the search statement cannot
/// fold is refused with the previous planner's exact text.
#[test]
fn compile_search_refuses_with_the_previous_planners_texts() {
    let mut wrong = Vec::new();
    for (query, want) in [
        (
            "{ .a = 1 } | { .b = 2 } && { .c = 3 }",
            "type mismatch: ({ .b = 2 } && { .c = 3 }) is not executable as a pipeline stage: a \
             `|` stage must be a single { ... } filter, not a cross-spanset or structural \
             operation",
        ),
        (
            "{ } | avg(span:childCount) > 1",
            "type mismatch: span:childCount is not numerically aggregatable",
        ),
        (
            "{ true } | avg(trace:duration) > 1s",
            "type mismatch: traceDuration is not numerically aggregatable",
        ),
        (
            "{ true } | avg(.a + 1) > 1",
            "type mismatch: avg((.a + 1)) is not an executable aggregation source: only a bare \
             duration or attribute can be aggregated",
        ),
        (
            "{ } | select(event:name)",
            "type mismatch: select() of this intrinsic is not supported",
        ),
        (
            "{ } | by(event:name)",
            "unsupported field: by(event:name): grouping by a span-event / span-link intrinsic \
             is not supported (a span carries a collection of events/links, so there is no \
             single group value)",
        ),
    ] {
        match compile_search_of(query) {
            Err(e) if e.to_string() == want => {}
            Err(e) => wrong.push(format!("{query}\n  want: {want}\n  got:  {e}")),
            Ok(s) => wrong.push(format!("{query}: compiled to {}", s.sql())),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #602 part 2b: a statement reads a table inside a read of it when
/// it holds a structural operator or reads the numbering, and is then sent
/// shard-local clustered.
#[test]
fn a_structural_statement_nests_its_reads() {
    let mut wrong = Vec::new();
    for (query, want) in [
        (r#"{ .a = 1 } > { .b = 2 }"#, true),
        (r#"{ .a = 1 } >> { .b = 2 } | by(name)"#, true),
        (r#"{ .a = 1 } && { .b = 2 }"#, false),
        ("{ nestedSetLeft > 0 }", true),
        (r#"{ .a = 1 }"#, false),
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        if statement.nests_reads() != want {
            wrong.push(format!(
                "{query}: nests_reads {}, want {want}",
                statement.nests_reads()
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #1094: no form of `>>` or `<<` sends a recursive statement, and
/// each half of the statement groups the traces' spans once, in small blocks.
#[test]
fn a_climb_is_not_recursive() {
    let mut wrong = Vec::new();
    for query in [
        "{ .a = 1 } >> { .b = 2 }",
        "{ .a = 1 } !>> { .b = 2 }",
        "{ .a = 1 } &>> { .b = 2 }",
        "{ .a = 1 } << { .b = 2 }",
        "{ .a = 1 } !<< { .b = 2 }",
        "{ .a = 1 } &<< { .b = 2 }",
        "{ .a = 1 } &>> { .b = 2 } &<< { .c = 3 } ~ { .d = 4 }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        // Once in the top-K and once in the detail.
        let small_blocks = statement
            .sql()
            .matches("GROUP BY trace_id\n            SETTINGS max_block_size = 256")
            .count();
        let got = (statement.sql().contains("RECURSIVE"), small_blocks);
        let want = (false, 2);
        if got != want {
            wrong.push(format!(
                "{query}: (recursive, small-block groupings) {got:?}, want {want:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #1094: for each place a filter stands in the search, one walk writes
/// it at most ten times in a statement, whatever the operators, their number
/// and their nesting: once for the newest slice's candidates, once for the
/// value the answer shows, and, in each half, where the traces are chosen,
/// where the spans are flagged, where the rows are kept and, under a leading
/// `!`, as the rows it takes from.
#[test]
fn a_chain_writes_each_filter_a_fixed_number_of_times() {
    let slice = WindowSql::start_closed_end_open(T_B1_END - 300_000_000_000, T_B1_END);
    let filter = |index: usize| format!("{{ name = \"op{index}\" }}");
    let mut wrong = Vec::new();
    for op in [
        ">>", "<<", "!>>", "!<<", "&>>", "&<<", ">", "<", "!>", "!<", "&>", "&<", "~", "!~", "&~",
        "&&", "||",
    ] {
        let first = filter(0);
        let on_the_left = (1..4).fold(first.clone(), |chain, index| {
            format!("({chain}) {op} {}", filter(index))
        });
        let on_the_right = (1..4).fold(first, |chain, index| {
            format!("{} {op} ({chain})", filter(index))
        });
        for spanset in [
            format!("({on_the_left}) >> {}", filter(4)),
            format!("{} >> ({on_the_right})", filter(4)),
            format!("({} >> {on_the_left})", filter(4)),
            format!("({on_the_right}) {op} ({} << {})", filter(4), filter(5)),
        ] {
            let query = pulsus_traceql::parse(&spanset).expect("parses");
            let statement = pulsus_read::traces::spans::search::compile_search_sliced(
                &query,
                &ctx(),
                "spans",
                "traces",
                20,
                3,
                64,
                Some(slice),
            )
            .expect("served");
            for index in 0..6 {
                let text = format!("name = 'op{index}'");
                let written = statement.sql().matches(&text).count();
                if written > 10 {
                    wrong.push(format!("{spanset}: {text} {written} times"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #1094: a search without `>>` or `<<` is set tests while these write
/// at most 12 filters, and one walk beyond, each side of a `||` at the top
/// for itself. The search holds at most 16 operators, and a `||` of filters
/// is one filter.
///
/// Never run this against a renderer that writes an operator's sides out more
/// than once per operator, as before the walk of a whole condition: the
/// chains of 16 and 17 would use up the machine's memory while their text is
/// built.
#[test]
fn a_condition_of_many_operators_is_walked_and_of_more_than_sixteen_refused() {
    let chain = |op: &str, operators: usize| vec!["{ .a = 7 }"; operators + 1].join(op);
    let count = |query: &str, text: &str| {
        let statement = compile_search_of(query).expect("served");
        statement.sql().matches(text).count()
    };
    let mut wrong = Vec::new();
    // The longest chain of each operator that is set tests.
    for (op, longest) in [
        (" > ", 11),
        (" < ", 11),
        (" ~ ", 1),
        (" !> ", 11),
        (" !< ", 11),
        (" !~ ", 1),
        (" &> ", 2),
        (" &< ", 2),
        (" &~ ", 1),
        (" >> ", 0),
    ] {
        for (operators, walks) in [(longest, 0), (longest + 1, 2), (16, 2)] {
            let got = count(&chain(op, operators), "AS linked");
            if got != walks {
                wrong.push(format!("{operators} {op}: {got} walks, want {walks}"));
            }
        }
    }
    for (query, walks) in [
        (format!("({}) && {{ .b = 1 }}", chain(" > ", 4)), 0),
        (format!("({}) && {{ .b = 1 }}", chain(" > ", 5)), 2),
        (format!("{} || {}", chain(" ~ ", 7), chain(" ~ ", 8)), 4),
        (format!("({}) > {{ }}", chain(" || ", 40)), 0),
        (
            "(({ .a = 1 } > { .b = 1 }) || { .c = 1 }) ~ { .d = 1 }".to_string(),
            0,
        ),
        (
            "(({ .a = 1 } > { .b = 1 } > { .c = 1 }) || { .d = 1 }) ~ { .e = 1 }".to_string(),
            2,
        ),
    ] {
        let got = count(&query, "AS linked");
        if got != walks {
            wrong.push(format!("{query}: {got} walks, want {walks}"));
        }
    }
    for query in [
        chain(" > ", 17),
        chain(" >> ", 17),
        format!("({}) && {{ .b = 1 }}", chain(" ~ ", 16)),
        format!("{} || {}", chain(" !> ", 8), chain(" ~ ", 8)),
    ] {
        let refused = compile_search_of(&query).err();
        if refused != Some(PlanError::TooManyOperators { count: 17, cap: 16 }) {
            wrong.push(format!("{query}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #1094: a filter used again in a chain is the walk's same array, and
/// the 17 filters a walk can hold each have a bit of their own.
#[test]
fn a_walk_holds_each_filter_once() {
    let again = compile_search_of("{ .a = 1 } >> { .a = 1 } ~ { .a = 1 }").expect("served");
    let arrays = |name: &str| again.sql().matches(&format!("nodes) AS {name},")).count();
    assert_eq!((arrays("f1"), arrays("f2")), (2, 0), "{}", again.sql());

    // Never run this case against a renderer that writes an operator's sides
    // out more than once: its text would use up the machine's memory. There
    // the assertion above fails first, so keep it first.
    let most: Vec<String> = (0..17).map(|index| format!("{{ .a = {index} }}")).collect();
    let most = compile_search_of(&most.join(" >> ")).expect("served");
    for index in 0..17 {
        let flag = format!("> 0, {}, 0) AS f{}", 1_u64 << index, index + 1);
        assert!(
            most.sql().contains(&format!("{flag},")) || most.sql().contains(&format!("{flag}\n")),
            "{flag}"
        );
    }
}

/// Issue #602 part 2b: sliced, every read inside a structural membership
/// is keyed on the slice's candidates; whole, the top-K's read the window.
/// The detail's read the returned traces alone (issue #1094).
#[test]
fn a_sliced_structural_statement_reads_only_its_candidates() {
    let unscoped = "FROM spans WHERE org_id = '' AND start_ns >= ";
    let scoped = "FROM spans WHERE org_id = '' AND (intDiv(start_ns, 300000000000), trace_id) IN\n\
                  (SELECT arrayJoin(arrayConcat(arrayFlatten(arrayMap((t, ks) -> arrayMap(k -> (k, t), ks), \
                  cand.1, cand.2)), cand_keys)))";
    let scoped_returned = format!("{scoped} AND trace_id IN (SELECT arrayJoin(top.1)) AND ");
    let returned = "FROM spans WHERE org_id = '' AND trace_id IN (SELECT arrayJoin(top.1)) AND ";
    let slice = WindowSql::start_closed_end_open(T_B1_END - 300_000_000_000, T_B1_END);
    let mut wrong = Vec::new();
    for (query, reads) in [
        (r#"{ .a = 1 } > { .b = 2 }"#, 1),
        (r#"{ .a = 1 } ~ { .b = 2 }"#, 2),
        (r#"{ .a = 1 } >> { .b = 2 }"#, 2),
        (r#"({ .a = 1 } > { .b = 2 }) && { .c = 3 }"#, 4),
    ] {
        let parsed = pulsus_traceql::parse(query).expect("parses");
        let sliced = pulsus_read::traces::spans::search::compile_search_sliced(
            &parsed,
            &ctx(),
            "spans",
            "traces",
            20,
            3,
            64,
            Some(slice),
        )
        .expect("served");
        let whole = compile_search_of(query).expect("served");
        // Each membership read appears once in the top-K and once in the
        // detail.
        let got = (
            sliced.sql().matches(scoped).count(),
            sliced.sql().matches(unscoped).count(),
            sliced.sql().matches(&scoped_returned).count(),
            whole.sql().matches(scoped).count(),
            whole.sql().matches(unscoped).count(),
            whole.sql().matches(returned).count(),
        );
        let want = (2 * reads, 0, reads, 0, reads, reads);
        if got != want {
            wrong.push(format!(
                "{query}: (sliced scoped, sliced window, sliced returned, whole scoped, \
                 whole window, whole returned) {got:?}, want {want:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #602 part 2c-1: every one-field nested-set condition projects that
/// field's own number (`docs/api.md` §4.2), the element of `nested_values`
/// the field decodes from — the bare field on both sides, arithmetic, and a
/// negated literal. Measured against the reference: each of these projects
/// its field there, and the statement projected nothing before the fix.
#[test]
fn every_one_field_nested_set_condition_projects_its_number() {
    let mut wrong = Vec::new();
    for (query, element) in [
        ("{ nestedSetLeft = nestedSetLeft }", 2),
        ("{ nestedSetRight >= nestedSetRight }", 3),
        ("{ nestedSetLeft + 1 > 2 }", 2),
        ("{ nestedSetLeft * 2 > 0 }", 2),
        ("{ nestedSetParent > -2 }", 4),
        ("{ nestedSetParent + 1 > -1 }", 4),
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let projection = statement.projection();
        let number = format!(
            "toString(transform(concat(trace_id, span_id), nested_values.1, nested_values.{element}, toInt64(0)))"
        );
        if !(projection.reads_numbers() && projection.sql().contains(&number)) {
            wrong.push(format!("{query}: does not project `{number}`"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #602 part 2c-1: a root-only parent comparison, a negated literal
/// included, projects `-1` and reads no numbering — the fast path stays.
#[test]
fn a_root_only_parent_comparison_projects_minus_one_without_the_numbering() {
    let mut wrong = Vec::new();
    for query in [
        "{ nestedSetParent = -1 }",
        "{ nestedSetParent < 0 }",
        "{ -1 = nestedSetParent }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let projection = statement.projection();
        if projection.reads_numbers()
            || !projection.sql().contains("'-1'")
            || statement.sql().contains("nested_keys")
        {
            wrong.push(format!("{query}: {}", projection.sql()));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #602 part 2c-2a: a condition naming more than one field projects
/// nothing on the search statement (ledger
/// `traceql-matched-span-multi-field-leaf-not-projected`).
#[test]
fn a_multi_field_condition_projects_nothing_on_the_statement() {
    let nothing = "CAST([], 'Array(Tuple(UInt8, String, String))')";
    let mut wrong = Vec::new();
    for query in [
        "{ .a = .b }",
        "{ .a + .b > 5 }",
        "{ .a = event:name }",
        "{ traceDuration > 1s }",
        "{ span:childCount > 0 }",
    ] {
        let statement = compile_search_of(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let sql = statement.projection().sql();
        if sql != nothing {
            wrong.push(format!("{query}: projects {sql}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Issue #649: a `by()` key that is a field expression compiles, its
/// contributor named as the reference names the stage; a key reading an
/// event or link intrinsic is refused naming the key.
#[test]
fn a_by_expression_key_compiles_or_is_refused_by_name() {
    let mut wrong = Vec::new();
    for (query, want) in [
        ("{ .a = 1 } | by(.b + .c)", "by(.b + .c)"),
        ("{ } | by(-span.a)", "by(-span.a)"),
        ("{ } | by(!span.a)", "by(!span.a)"),
        ("{ } | by(span.a = 1)", "by(span.a = 1)"),
        (
            "{ } | by(nestedSetLeft * nestedSetLeft)",
            "by(nestedSetLeft * nestedSetLeft)",
        ),
        (
            "{ } | by(nestedSetRight - nestedSetLeft)",
            "by(nestedSetRight - nestedSetLeft)",
        ),
        (
            "{ } | by(span:childCount + traceDuration)",
            "by(span:childCount + traceDuration)",
        ),
    ] {
        match compile_search_of(query) {
            Ok(s) => {
                let got: Vec<String> = s
                    .grouping()
                    .map(|g| g.contributors.iter().map(|c| c.display.clone()).collect())
                    .unwrap_or_default();
                if got != [want.to_string()] {
                    wrong.push(format!("{query}: contributors {got:?}, want [{want}]"));
                }
            }
            Err(e) => wrong.push(format!("{query}: refused: {e}")),
        }
    }
    for (query, want) in [(
        "{ } | by(event:timeSinceStart + 1)",
        "by(event:timeSinceStart + 1): grouping by a span-event / span-link intrinsic \
             (event:timeSinceStart) is not supported (a span carries a collection of \
             events/links, so there is no single group value)",
    )] {
        match compile_search_of(query) {
            Err(PlanError::UnsupportedField(m)) if m == want => {}
            other => wrong.push(format!("{query}: {:?}", other.map(|s| s.sql().len()))),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The empty tenant (issue #738): every fixture here is pushed with no
/// `X-Scope-OrgID`.
#[allow(dead_code)]
fn empty_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant")
}

/// [`empty_tenant`]'s term, for a statement built outside an engine.
#[allow(dead_code)]
fn empty_term() -> &'static pulsus_read::traces::tenant_scope::TenantTerm {
    static TERM: std::sync::LazyLock<pulsus_read::traces::tenant_scope::TenantTerm> =
        std::sync::LazyLock::new(|| {
            pulsus_read::traces::tenant_scope::TenantTerm::of(&empty_tenant())
        });
    &TERM
}

/// The statements a filter reaches, each holding its predicate.
fn statements_of(filter: &str) -> [(&'static str, String); 4] {
    let search = |text: &str| {
        let query = pulsus_traceql::parse(text).expect("the search parses");
        compile_search(&query, &ctx(), "spans", "traces", 20, 3)
            .unwrap_or_else(|error| panic!("{text} must compile: {error}"))
            .sql()
            .to_string()
    };
    let metrics = {
        let query =
            pulsus_traceql::parse(&format!("{{ {filter} }} | rate()")).expect("metrics parse");
        let routed = plan_trace_metrics_routed(
            &query,
            &MetricsParams {
                start_ns: START_NS,
                end_ns: END_NS,
                step_ms: STEP_MS,
                exemplars: None,
                floor_ns: i64::MIN,
            },
            &MetricsCtx {
                scan_budget_rows: 1_000_000_000,
                max_series: 1_000,
                distributed: false,
                skip_unavailable_shards: false,
            },
            &TABLES,
        )
        .expect("the metrics query plans");
        routed.statement().range_sql().to_string()
    };
    let narrowing = narrowing_from_query(&format!("{{ {filter} }}"), &ctx());
    let tag_values = name_values_sql(
        empty_term(),
        "spans",
        "traces",
        t_b1_window(),
        &narrowing,
        10_000,
        TAG_VALUES_MAX + 1,
    );
    [
        ("search", search(&format!("{{ {filter} }}"))),
        ("by", search(&format!("{{ }} | by({filter})"))),
        ("metrics", metrics),
        ("tag values", tag_values),
    ]
}

/// A condition compared with an attribute, again and again, is written once
/// per level: every level adds the same text.
#[test]
fn a_condition_compared_with_attributes_grows_by_one_text_per_level() {
    let attributes = [
        "span.k",
        "resource.k",
        "resource.service.name",
        "event.k",
        "link.k",
        ".k",
        "instrumentation.k",
    ];
    let mut wrong = Vec::new();
    for attribute in attributes {
        for (shape, before, after) in [
            ("equal", "", format!(" = {attribute}")),
            ("different", "", format!(" != {attribute}")),
            ("attribute first", attribute, " = ".to_string()),
        ] {
            let nested = |levels: usize| {
                (0..levels).fold("span.a = true".to_string(), |inner, _| {
                    if before.is_empty() {
                        format!("({inner}){after}")
                    } else {
                        format!("{before}{after}({inner})")
                    }
                })
            };
            let sizes = [2, 4, 6].map(|levels| statements_of(&nested(levels)));
            let [twos, fours, sixes] = &sizes;
            for (((place, two), (_, four)), (_, six)) in twos.iter().zip(fours).zip(sixes) {
                let [two, four, six] = [two, four, six].map(|text| text.len());
                if six - four > four - two + 16 {
                    wrong.push(format!("{place} {attribute} {shape}: {two}, {four}, {six}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} grow:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Only a comparison that reads the condition in two terms binds it: every
/// other one writes it in place, as before.
#[test]
fn a_condition_is_bound_only_where_it_is_read_twice() {
    let condition = "coalesce(attrs.`a`.:Int64 = 1, false)";
    for (query, times, bound) in [
        ("{ (span.a = 1) = true }", 1, false),
        ("{ (span.a = 1) = (span.b = 1) }", 1, false),
        ("{ (span.a = 1) = (!span.b) }", 1, false),
        ("{ !(span.a = 1) }", 1, false),
        ("{ (span.a = 1) = span.b }", 1, true),
        ("{ span.b != (span.a = 1) }", 1, true),
        ("{ (span.a = 1) = event.b }", 1, true),
        // No boolean is ordered, so no term reads it.
        ("{ (span.a = 1) < span.b }", 0, false),
    ] {
        let text = rendered_in(query);
        assert_eq!(text.matches(condition).count(), times, "{query}: {text}");
        let variable = ["arrayExists(b1 -> ", "arrayExists(b2 -> "];
        assert_eq!(
            variable.iter().any(|head| text.contains(head)),
            bound,
            "{query}: {text}"
        );
    }
}

/// A structural operator's filters bind the condition too, in a set test
/// (`>`) and in a walk (`>>`): wherever such a filter stands, the condition
/// stands once.
#[test]
fn a_structural_filter_writes_a_compared_condition_once() {
    let condition = "coalesce(attrs.`a`.:Int64 = 1, false)";
    for (operator, walked) in [(">", false), (">>", true)] {
        let query = format!("{{ (span.a = 1) = span.b }} {operator} {{ span.c = 1 }}");
        let statement = compile_search_of(&query).expect("served");
        let text = statement.sql();
        assert_eq!(text.contains("AS linked"), walked, "{operator}: {text}");
        let bound = text.matches("arrayExists(b1 -> ").count();
        assert!(bound > 0, "{operator}: {text}");
        assert_eq!(text.matches(condition).count(), bound, "{operator}: {text}");
    }
}

/// Issue #871: a walk links a span to its parent by the one rule for a
/// parent, in each of the search's two reads.
#[test]
fn a_climb_follows_named_parents_only() {
    let served = compile_search_of("{ .a = 1 } >> { .b = 2 }").expect("served");
    let sql = served.sql();
    let link = "toUInt32(x.2 != toFixedString('', 8) AND x.2 != x.1)";
    assert_eq!(sql.matches(link).count(), 2, "{link}\n{sql}");
    assert_eq!(sql.matches(" AS hops").count(), 2, "{sql}");
}
