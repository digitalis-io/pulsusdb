//! Issue #914 part 3: a LogQL engine whose client withholds sends
//! nothing, and its record lists the statements each route would send
//! first, the route's own stages, and whether those statements' rows decide
//! what it sends next.

use pulsus_clickhouse::ChError;

use crate::logql::{
    Direction, EngineConfig, LogQlEngine, QueryParams, QuerySpec, ReadError, TimeBounds,
    WithheldRun,
};
use crate::metrics::pass_failure_tests::stub_client;
use crate::metrics::stub_server::{Mode, StubServer};

const T: i64 = 1_765_000_000_000_000_000;
const HOUR: i64 = 3_600_000_000_000;
/// The instant whose `offset -1h` leaves the time axis.
const OFFSET_AT_NS: i64 = i64::MAX - HOUR + 1;
const STAGE1: &str = "stage1_stream_resolution";

fn config() -> EngineConfig {
    EngineConfig {
        db: "default".to_string(),
        streams_idx: "log_streams_idx".to_string(),
        streams: "log_streams".to_string(),
        samples: "log_samples".to_string(),
        rollup_table: "log_metrics_5s".to_string(),
        patterns_table: "log_patterns".to_string(),
        rollup_res_ns: 5_000_000_000,
        scan_budget_bytes: 1 << 30,
        read_max_memory_bytes: 1 << 30,
        narrow_above_streams: 100,
        pipeline_scan_factor: 1,
        distributed: false,
        skip_unavailable_shards: false,
    }
}

pub(super) async fn engine(stub: &StubServer, withhold: bool) -> LogQlEngine {
    let client = stub_client(&[stub]).await;
    let client = if withhold { client.withhold() } else { client };
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    LogQlEngine::new(client, config(), tenant)
}

fn range() -> QueryParams {
    QueryParams {
        spec: QuerySpec::Range {
            start_ns: T - HOUR,
            end_ns: T,
            step_ns: 60_000_000_000,
        },
        limit: 100,
        direction: Direction::Backward,
    }
}

pub(super) fn instant(at_ns: i64) -> QueryParams {
    QueryParams {
        spec: QuerySpec::Instant { at_ns },
        limit: 100,
        direction: Direction::Backward,
    }
}

fn bounds() -> TimeBounds {
    TimeBounds {
        start_ns: T - HOUR,
        end_ns: T,
    }
}

fn logql(query: &str) -> pulsus_logql::Expr {
    pulsus_logql::parse(query).unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn not_sent<T: std::fmt::Debug>(what: &str, result: &Result<T, ReadError>) {
    assert!(
        matches!(result, Err(ReadError::Clickhouse(ChError::NotSent))),
        "{what}: {result:?}"
    );
}

/// The names of `run`'s stages.
fn stage_names(run: &WithheldRun) -> Vec<&'static str> {
    run.explain
        .as_ref()
        .map(|e| e.stages.iter().map(|st| st.name).collect())
        .unwrap_or_default()
}

const RATIO: &str =
    r#"sum(count_over_time({app="a",level="e"}[5m])) / sum(count_over_time({app="a"}[5m]))"#;
/// [`RATIO`]'s two operands, each its own query.
const OPERANDS: [&str; 2] = [
    r#"sum(count_over_time({app="a",level="e"}[5m]))"#,
    r#"sum(count_over_time({app="a"}[5m]))"#,
];

/// The one statement each of [`OPERANDS`] lists on its own at `p`.
async fn operand_statements(only: &LogQlEngine, params: &QueryParams) -> Vec<String> {
    let mut out = Vec::new();
    for query in OPERANDS {
        let result = only.query_explained(&logql(query), params).await;
        not_sent(query, &result);
        let run = only.take_explain_only();
        assert_eq!(run.statements.len(), 1, "{query}: {run:?}");
        out.push(run.statements[0].sql.clone());
    }
    assert_ne!(out[0], out[1], "the two operands' statements differ");
    out
}

/// An explain-only engine and a sending one over one stub, and the
/// stub's arrivals once both are built (building an engine checks the
/// connection).
async fn engines() -> (StubServer, LogQlEngine, LogQlEngine, usize) {
    let stub = StubServer::start(Mode::Code(60));
    let only = engine(&stub, true).await;
    let sending = engine(&stub, false).await;
    let a0 = stub.arrived();
    (stub, only, sending, a0)
}

/// **U1**: a log query lists stage 1, a lead; a second take is empty.
#[tokio::test(flavor = "multi_thread")]
async fn u1_a_log_query_lists_stage_1() {
    let (stub, only, _, a0) = engines().await;
    let result = only.query_explained(&logql(r#"{app="a"}"#), &range()).await;
    not_sent("U1", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 1, "U1: {run:?}");
    let explain = run.explain.as_ref().expect("U1: the explain is kept");
    assert_eq!(explain.stages[0].name, STAGE1, "U1");
    assert_eq!(explain.stages[0].sql, run.statements[0].sql, "U1");
    assert!(run.lead, "U1");
    let again = only.take_explain_only();
    assert!(
        again.statements.is_empty() && again.explain.is_none() && !again.lead,
        "U1: a second take is empty: {again:?}"
    );
    assert_eq!(stub.arrived(), a0, "U1: nothing reached the server");
}

/// **U2**: an instant sum is one final statement.
#[tokio::test(flavor = "multi_thread")]
async fn u2_an_instant_sum_is_one_final_statement() {
    let (stub, only, _, a0) = engines().await;
    let result = only
        .query_explained(
            &logql(r#"sum(count_over_time({app="a"}[5m]))"#),
            &instant(T),
        )
        .await;
    not_sent("U2", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 1, "U2: {run:?}");
    assert_eq!(stage_names(&run), ["metric_read"], "U2");
    assert!(!run.lead, "U2");
    assert_eq!(stub.arrived(), a0, "U2: nothing reached the server");
}

/// **U3**: label names, one final statement.
#[tokio::test(flavor = "multi_thread")]
async fn u3_label_names_is_one_final_statement() {
    let (stub, only, _, a0) = engines().await;
    let result = only.label_names_explained(None, bounds()).await;
    not_sent("U3", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 1, "U3: {run:?}");
    assert_eq!(stage_names(&run), ["label_names"], "U3");
    assert!(!run.lead, "U3");
    assert_eq!(stub.arrived(), a0, "U3: nothing reached the server");
}

/// **U4**: series with no selector: the activity scan, a lead.
#[tokio::test(flavor = "multi_thread")]
async fn u4_series_with_no_selector_lists_the_activity_scan() {
    let (stub, only, _, a0) = engines().await;
    let result = only.series_explained(&[], bounds()).await;
    not_sent("U4", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 1, "U4: {run:?}");
    assert_eq!(stage_names(&run), ["series_activity_filter"], "U4");
    assert!(run.lead, "U4");
    assert_eq!(stub.arrived(), a0, "U4: nothing reached the server");
}

/// **U5**: an instant ratio lists both sides' statements.
#[tokio::test(flavor = "multi_thread")]
async fn u5_an_instant_ratio_lists_both_sides() {
    let (stub, only, _, a0) = engines().await;
    let want = operand_statements(&only, &instant(T)).await;
    let result = only.query_explained(&logql(RATIO), &instant(T)).await;
    not_sent("U5", &result);
    let run = only.take_explain_only();
    let got: Vec<&str> = run.statements.iter().map(|st| st.sql.as_str()).collect();
    assert_eq!(
        got, want,
        "U5: each operand's own statement, left then right"
    );
    assert_eq!(stage_names(&run), ["metric_read", "metric_read"], "U5");
    assert!(!run.lead, "U5");
    assert_eq!(stub.arrived(), a0, "U5: nothing reached the server");
}

/// **U6**: the same ratio over a range: each side's stage 1, a lead.
#[tokio::test(flavor = "multi_thread")]
async fn u6_a_range_ratio_lists_both_sides_stage_1() {
    let (stub, only, _, a0) = engines().await;
    let want = operand_statements(&only, &range()).await;
    let result = only.query_explained(&logql(RATIO), &range()).await;
    not_sent("U6", &result);
    let run = only.take_explain_only();
    let got: Vec<&str> = run.statements.iter().map(|st| st.sql.as_str()).collect();
    assert_eq!(got, want, "U6: each operand's own stage 1, left then right");
    assert_eq!(stage_names(&run), [STAGE1, STAGE1], "U6");
    assert!(run.lead, "U6");
    assert_eq!(stub.arrived(), a0, "U6: nothing reached the server");
}

/// **U7**: an offset off the time axis reads nothing and keeps no stage.
#[tokio::test(flavor = "multi_thread")]
async fn u7_an_offset_off_the_axis_keeps_no_stage() {
    let (stub, only, _, a0) = engines().await;
    let result = only
        .query_explained(
            &logql(r#"count_over_time({app="a"}[5m] offset -1h)"#),
            &instant(OFFSET_AT_NS),
        )
        .await;
    assert!(result.is_ok(), "U7: {result:?}");
    let run = only.take_explain_only();
    assert!(run.statements.is_empty(), "U7: {run:?}");
    let explain = run.explain.as_ref().expect("U7: the explain is kept");
    assert!(explain.stages.is_empty(), "U7: {explain:?}");
    assert_eq!(stub.arrived(), a0, "U7: nothing reached the server");
}

/// **U9**: at U7's instant, the empty-domain side keeps no stage.
#[tokio::test(flavor = "multi_thread")]
async fn u9_the_empty_domain_side_keeps_no_stage() {
    let (stub, only, _, a0) = engines().await;
    let result = only
        .query_explained(
            &logql(
                r#"sum(count_over_time({app="a"}[5m] offset -1h)) / sum(count_over_time({app="a"}[5m]))"#,
            ),
            &instant(OFFSET_AT_NS),
        )
        .await;
    not_sent("U9", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 1, "U9: {run:?}");
    assert_eq!(stage_names(&run), ["metric_read"], "U9");
    assert!(!run.lead, "U9");
    assert_eq!(stub.arrived(), a0, "U9: nothing reached the server");
}

/// **U10**: a malformed variants tail answers the sending engine's
/// error, lists no statement, and keeps its explain.
#[tokio::test(flavor = "multi_thread")]
async fn u10_a_malformed_variants_tail_is_the_sending_engines_error() {
    let (stub, only, sending, a0) = engines().await;
    let bad = logql(
        r#"variants(sum_over_time({app="a"} | logfmt | unwrap v | lbl=~"(" [5m])) of ({app="a"} | logfmt [5m])"#,
    );
    let result = only.query_explained(&bad, &range()).await;
    let run = only.take_explain_only();
    assert!(run.statements.is_empty(), "U10: {run:?}");
    assert!(
        run.explain.is_some(),
        "U10: the error path keeps its explain"
    );
    let plain = sending.query_explained(&bad, &range()).await;
    assert_eq!(
        format!("{:?}", result.as_ref().map(|_| ())),
        format!("{:?}", plain.as_ref().map(|_| ())),
        "U10: the same error"
    );
    assert!(
        matches!(result, Err(ref e) if !matches!(e, ReadError::Clickhouse(_))),
        "U10: a request error: {result:?}"
    );
    assert_eq!(stub.arrived(), a0, "U10: nothing reached the server");
}

/// **U12**: the left operand is withheld and the right is a malformed
/// variants tail: the request error, with no statement listed, so the
/// answer is the plain run's `400`.
#[tokio::test(flavor = "multi_thread")]
async fn u12_a_withheld_left_and_a_malformed_right_is_the_request_error() {
    let (stub, only, _, a0) = engines().await;
    let mixed = logql(
        r#"sum(count_over_time({app="a"}[5m])) / variants(sum_over_time({app="a"} | logfmt | unwrap v | lbl=~"(" [5m])) of ({app="a"} | logfmt [5m])"#,
    );
    let result = only.query_explained(&mixed, &range()).await;
    assert!(
        matches!(result, Err(ref e) if !matches!(e, ReadError::Clickhouse(_))),
        "U12: a request error: {result:?}"
    );
    let run = only.take_explain_only();
    assert!(run.statements.is_empty(), "U12: {run:?}");
    assert_eq!(stub.arrived(), a0, "U12: nothing reached the server");
}

/// **U11**: series with two selectors lists each one's stage 1, a lead.
#[tokio::test(flavor = "multi_thread")]
async fn u11_series_with_two_selectors_lists_both() {
    let (stub, only, _, a0) = engines().await;
    let result = only
        .series_explained(&[logql(r#"{app="a"}"#), logql(r#"{app="b"}"#)], bounds())
        .await;
    not_sent("U11", &result);
    let run = only.take_explain_only();
    assert_eq!(run.statements.len(), 2, "U11: {run:?}");
    assert_eq!(stage_names(&run), [STAGE1, STAGE1], "U11");
    assert!(run.lead, "U11");
    assert_eq!(stub.arrived(), a0, "U11: nothing reached the server");
}

/// Control: U1 on an engine whose client sends raises the arrivals by 1.
#[tokio::test(flavor = "multi_thread")]
async fn a_sending_engine_sends_stage_1() {
    let (stub, _, sending, a0) = engines().await;
    let _ = sending
        .query_explained(&logql(r#"{app="a"}"#), &range())
        .await;
    assert_eq!(stub.arrived(), a0 + 1, "the ordinary run sends stage 1");
}
