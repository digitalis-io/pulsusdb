//! Every query length the TraceQL parser admits goes through a whole search,
//! metrics and tag-values request: read, checked, printed, compiled and
//! dropped.

use pulsus_read::traces::spans::predicate::PredicateCtx;
use pulsus_read::traces::spans::search::plan_statement_sliced;
use pulsus_read::traces::spans::tags::narrowing_from_query;
use pulsus_read::traces::tenant_scope::TenantTerm;
use pulsus_read::traces::window_sql::WindowSql;
use pulsus_read::traces::{MetricsCtx, MetricsParams};
use pulsus_read::{SearchParams, StatementTables, plan_search_request, plan_trace_metrics_routed};

/// What a request's thread has, less 256 KiB for the HTTP layers.
const THREAD_BYTES: usize = 1_792 * 1024;
const START_NS: i64 = 1_700_000_000_000_000_000;
const END_NS: i64 = 1_700_010_800_000_000_000;

/// Every pass of a search, a metrics and a tag-values request over
/// `search`: read, validated, printed, compiled, dropped. The length of the
/// search's statement, or `None` when the parser refuses the query.
///
/// Metrics and tag values take one filter: with `one_filter` they must hold
/// its condition, without it metrics refuse and tag values do not narrow.
fn whole_request(search: &str, one_filter: bool) -> Option<usize> {
    let query = pulsus_traceql::parse(search).ok()?;
    pulsus_traceql::validate(&query).unwrap_or_else(|error| panic!("{error:.300}"));
    assert!(!query.clone().to_string().is_empty());
    assert!(!format!("{query:?}").is_empty());
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the default tenant");
    let term = TenantTerm::of(&tenant);
    let tables = StatementTables {
        spans: "spans",
        error_spans: "error_spans",
        resources: "resources",
        traces: "traces",
        indexed: &[],
        tenant: &term,
    };
    let params = SearchParams {
        start_ns: START_NS,
        end_ns: END_NS,
        limit: 20,
        spss: 3,
    };
    let request = plan_search_request(&query, &params, &tables, 64).expect("the search plans");
    let statement = plan_statement_sliced(
        &term,
        &request,
        "spans",
        "traces",
        "resources",
        64,
        &[],
        None,
    )
    .expect("the search compiles");
    // A grouped search has no metrics form; `compare` takes the filter.
    let grouped = search
        .split_once("| by(")
        .and_then(|(_, rest)| rest.strip_suffix(')'))
        .map(filter);
    let metrics = match &grouped {
        Some(condition) => format!("{{ }} | compare({condition})"),
        None => format!("{search} | rate()"),
    };
    let metrics = pulsus_traceql::parse(&metrics).expect("metrics parse");
    pulsus_traceql::validate(&metrics).expect("the metrics query is valid");
    let routed = plan_trace_metrics_routed(
        &metrics,
        &MetricsParams {
            start_ns: START_NS,
            end_ns: END_NS,
            step_ms: 400_000,
            exemplars: None,
            floor_ns: i64::MIN,
        },
        &MetricsCtx {
            scan_budget_rows: 1_000_000_000,
            max_series: 1_000,
            distributed: false,
            skip_unavailable_shards: false,
        },
        &tables,
    );
    let measured = routed.map(|plan| plan.statement().range_sql().to_string());
    if one_filter {
        let text = measured.unwrap_or_else(|error| panic!("metrics refuse: {error:.300}"));
        assert!(holds_condition(&text), "metrics lost the condition");
    } else {
        assert!(measured.is_err(), "metrics take one filter");
    }
    let predicate = PredicateCtx {
        window: WindowSql::start_closed_end_open(START_NS, END_NS),
        spans_table: "spans",
        resources_table: "resources",
        indexed: &[],
        tenant: &term,
    };
    let narrowing = narrowing_from_query(grouped.as_deref().unwrap_or(search), &predicate);
    assert_eq!(
        holds_condition(&format!("{:?}", narrowing.predicate())),
        one_filter,
        "tag values narrow by the condition"
    );
    Some(statement.sql().len())
}

/// Whether `text` reads the attribute each shape's own chain starts with or
/// holds, and not only those of the conditions joined to it.
fn holds_condition(text: &str) -> bool {
    text.contains("`a`") || text.contains("`n`")
}

/// A name, whether the query is one filter, and the query with `count`
/// operators of the shape's own kind.
type Shape = (&'static str, bool, fn(usize) -> String);

/// 256 operators, 64 of them over an attribute and so not folded away,
/// under `count` comparisons.
fn compared_sum(count: usize) -> String {
    let sum = format!("1{}{}", " + 1".repeat(192), " + span.n".repeat(64));
    format!("{sum}{}", " = span.b".repeat(count))
}

fn negated(inner: &str, levels: usize) -> String {
    format!("{}({inner})", "!".repeat(levels))
}

fn joined(inner: &str, joins: usize) -> String {
    format!("{inner}{}", " && span.c = 1".repeat(joins))
}

fn filter(condition: &str) -> String {
    format!("{{ {condition} }}")
}

/// Everything the parser takes on one path: 63 joins, less those `outside`
/// the filter, 62 negations, `count` comparisons, 256 arithmetic operators.
fn everything(count: usize, outside: usize) -> String {
    joined(&negated(&compared_sum(count), 62), 63 - outside)
}

const SHAPES: &[Shape] = &[
    ("comparisons", true, |count| {
        filter(&format!(
            "span.a = true{}",
            " = resource.b".repeat(count - 1)
        ))
    }),
    ("comparisons of sets", true, |count| {
        filter(&format!("span.a = true{}", " != .b".repeat(count - 1)))
    }),
    ("constant sum", true, |count| {
        filter(&format!("span.a = 1{}", " + 1".repeat(count)))
    }),
    ("everything", true, |count| filter(&everything(count, 0))),
    ("everything, negated outside", true, |count| {
        filter(&negated(&joined(&compared_sum(count), 63), 62))
    }),
    ("everything, grouped", true, |count| {
        format!("{{ }} | by({})", everything(count, 0))
    }),
    // Sixty-three signs and no brackets, one more than fit round a bracket.
    ("everything, negated without brackets", true, |count| {
        let signed = format!("{}span.a{}", "!".repeat(63), " = span.b".repeat(count));
        filter(&joined(&signed, 63))
    }),
    ("everything, under joined filters", false, |count| {
        let others = " && { span.c = 1 }".repeat(12);
        format!("{}{others}", filter(&everything(count, 12)))
    }),
    ("everything, under a structural operator", false, |count| {
        format!("{} >> {{ }}", filter(&everything(count, 1)))
    }),
];

/// Lengths of 4, 8, … to 16,384 operators, 64 and 256, the limits, among
/// them. A statement at most trebles when the length doubles.
#[test]
fn every_admitted_length_goes_through_a_whole_request() {
    for &(name, one_filter, query) in SHAPES {
        std::thread::Builder::new()
            .stack_size(THREAD_BYTES)
            .spawn(move || {
                let mut admitted = Vec::new();
                let mut previous: Option<usize> = None;
                for count in (2..=14).map(|power| 1usize << power) {
                    if let Some(size) = whole_request(&query(count), one_filter) {
                        assert!(
                            previous.is_none_or(|before| size <= 3 * before),
                            "{name}: {count} operators make {size} bytes"
                        );
                        previous = Some(size);
                        admitted.push(count);
                    }
                }
                assert!(admitted.contains(&64), "{name}: {admitted:?}");
            })
            .expect("a thread starts")
            .join()
            .unwrap_or_else(|_| panic!("{name} failed"));
    }
}
