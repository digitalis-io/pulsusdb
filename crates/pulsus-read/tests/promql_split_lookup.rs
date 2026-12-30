//! Issue #980 part 2: a selector the label cache cannot list looks up its
//! series in a statement of its own, then reads them as a cache hit does.
//!
//! The label cache here is never swept, so every selector misses. Each
//! request runs on an engine of its own whose statements carry a comment of
//! their own, and `system.query_log` gives the statements it sent. `T` is
//! the hour before the server's clock, read once when the fixture is
//! written (the test schema ages samples out after 7 days). Every
//! expected answer is the fixture's rule, never either route's output: the
//! samples by their formula, `rate` by the evaluator's own range function
//! over the fixture samples.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_split_lookup
//! ```

mod promql_split_fixture;
#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use promql_split_fixture::*;
use pulsus_model::FloatHistogram;
use pulsus_promql::eval::functions::eval_range_fn;
use pulsus_promql::parser::parse;
use pulsus_promql::plan::RangeFn;
use pulsus_promql::value::Sample;
use pulsus_read::logql::TooBroadReason;
use pulsus_read::{HistOrFloat, MetricQueryParams, MetricsEngine, QueryResult, ReadError};

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
    };
}

/// One answer, comparable exactly: each series' labels sorted, and every
/// point's time with its value's bits or its histogram's fields by bits.
type Exact = Vec<(Vec<(String, String)>, Vec<(i64, String)>)>;

fn float_bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

fn hist_bits(hist: &FloatHistogram) -> String {
    let bits = |x: &[f64]| {
        x.iter()
            .map(|v| format!("{:016x}", v.to_bits()))
            .collect::<Vec<_>>()
    };
    format!(
        "{:?} {} {} {} {} {} {:?} {:?} {:?} {:?} {:?}",
        hist.counter_reset_hint,
        hist.schema,
        float_bits(hist.zero_threshold),
        float_bits(hist.zero_count),
        float_bits(hist.count),
        float_bits(hist.sum),
        hist.positive_spans,
        hist.negative_spans,
        bits(&hist.positive_buckets),
        bits(&hist.negative_buckets),
        bits(&hist.custom_values),
    )
}

fn sorted(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut sorted_labels = labels.to_vec();
    sorted_labels.sort();
    sorted_labels
}

/// `result` projected exactly, in the order it was returned.
fn exact(result: &QueryResult) -> Exact {
    match result {
        QueryResult::Matrix(series_list) => series_list
            .iter()
            .map(|series| {
                (
                    sorted(&series.labels),
                    series
                        .points
                        .iter()
                        .map(|(t, v)| (*t, float_bits(*v)))
                        .collect(),
                )
            })
            .collect(),
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| (sorted(&s.labels), vec![(0, float_bits(s.value))]))
            .collect(),
        QueryResult::VectorHist(samples) => samples
            .iter()
            .map(|series| {
                let value = match &series.value {
                    HistOrFloat::Float(f) => float_bits(*f),
                    HistOrFloat::Hist(h) => hist_bits(h),
                };
                (sorted(&series.labels), vec![(0, value)])
            })
            .collect(),
        other => panic!("unexpected result shape: {other:?}"),
    }
}

fn range(start_ms: i64, end_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms,
        end_ms,
        step_ms: MINUTE,
        peer_view: None,
    }
}

fn steps(params: &MetricQueryParams) -> Vec<i64> {
    (0..=(params.end_ms - params.start_ms) / params.step_ms)
        .map(|k| params.start_ms + k * params.step_ms)
        .collect()
}

/// Pod `pod`'s samples of `m` in `org` within `(lo, hi]`.
fn m_window(start: i64, org: &str, pod: usize, lo: i64, hi: i64) -> Vec<Sample> {
    (0..N)
        .filter(|&n| at(start, n) > lo && at(start, n) <= hi)
        .map(|n| Sample::float(at(start, n), m_value(org, pod, n)))
        .collect()
}

/// `m{job="x"}` over `params` in `org`, by the fixture's rule: at each step the
/// newest sample within the 5 minute lookback, in pod order (the series'
/// labels sort by `i`).
fn want_m(t0: i64, org: &str, params: &MetricQueryParams) -> Exact {
    pods(org)
        .iter()
        .enumerate()
        .map(|(pod, instance)| {
            let labels = sorted(&pairs(&[("__name__", "m"), ("i", instance), ("job", "x")]));
            let points = steps(params)
                .into_iter()
                .filter_map(|t| {
                    m_window(t0, org, pod, t - 5 * MINUTE, t)
                        .last()
                        .map(|s| (t, float_bits(s.v)))
                })
                .collect();
            (labels, points)
        })
        .collect()
}

/// `rate(m{job="x"}[5m])` over `params` in `org`: the evaluator's own `rate`
/// over the fixture's samples in each step's window.
fn want_rate(t0: i64, org: &str, params: &MetricQueryParams) -> Exact {
    pods(org)
        .iter()
        .enumerate()
        .map(|(pod, instance)| {
            let labels = sorted(&pairs(&[("i", instance), ("job", "x")]));
            let points = steps(params)
                .into_iter()
                .filter_map(|t| {
                    let window = m_window(t0, org, pod, t - 5 * MINUTE, t);
                    eval_range_fn(RangeFn::Rate, &window, 5 * MINUTE, t - 5 * MINUTE, t, None)
                        .map(|v| (t, float_bits(v)))
                })
                .collect();
            (labels, points)
        })
        .collect()
}

/// [`QUANTILES`] over `params` in `org`: the left side's one series, `+Inf`
/// wherever `m` has a sample within the lookback.
fn want_quantiles(t0: i64, org: &str, params: &MetricQueryParams) -> Exact {
    let points = steps(params)
        .into_iter()
        .filter(|&t| !m_window(t0, org, 0, t - 5 * MINUTE, t).is_empty())
        .map(|t| (t, float_bits(f64::INFINITY)))
        .collect();
    vec![(Vec::new(), points)]
}

/// `h{job="x"}` at `T` in `org`: its last sample.
fn want_h(org: &str) -> Exact {
    let hist = pulsus_model::NativeHistogram::to_float(&h_value(org, N - 1));
    vec![(
        sorted(&pairs(&[("__name__", "h"), ("job", "x")])),
        vec![(0, hist_bits(&hist))],
    )]
}

async fn ask(
    engine: &MetricsEngine,
    org: &str,
    query: &str,
    params: &MetricQueryParams,
) -> Result<QueryResult, ReadError> {
    ask_annotated(engine, org, query, params)
        .await
        .map(|(r, _)| r)
}

/// `query`'s answer and its annotations as the API renders them, warnings then
/// infos, each in order.
async fn ask_annotated(
    engine: &MetricsEngine,
    org: &str,
    query: &str,
    params: &MetricQueryParams,
) -> Result<(QueryResult, (Vec<String>, Vec<String>)), ReadError> {
    let expr = parse(query).expect("parse");
    engine
        .query(&tenant(org), &expr, params)
        .await
        .map(|(r, a)| (r, a.as_strings(query, 1_000, 1_000)))
}

/// The annotations `query` raises over the fixture: none, but for
/// [`QUANTILES`], whose two out-of-range quantiles warn in written order.
fn want_annotations(query: &str) -> (Vec<String>, Vec<String>) {
    let warnings = if query == QUANTILES {
        QUANTILE_WARNINGS.iter().map(|w| w.to_string()).collect()
    } else {
        Vec::new()
    };
    (warnings, Vec::new())
}

/// Two selectors of `m{job="x"}`, each through its own lookup, and two
/// warnings.
const QUANTILES: &str = r#"quantile(2, m{job="x"}) or quantile(-1, m{job="x"})"#;
const QUANTILE_WARNINGS: [&str; 2] = [
    "PromQL warning: quantile value should be between 0 and 1, got 2 (1:10)",
    "PromQL warning: quantile value should be between 0 and 1, got -1 (1:37)",
];

/// **L1.** Each request over two tenants sends statement 1 and the listed
/// read, and answers the fixture's rule exactly.
#[tokio::test]
async fn a_selector_the_cache_cannot_list_reads_through_its_own_lookup() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_split_lookup_l1");
    let (admin, start) = fixture(db).await;
    let instant = MetricQueryParams {
        start_ms: start,
        end_ms: start,
        step_ms: 0,
        peer_view: None,
    };
    let mut case = 0;
    for org in ["", "t2"] {
        for params in [
            range(start - 2 * HOUR, start),
            range(start - 90 * MINUTE, start - 30 * MINUTE),
        ] {
            for (query, want, statements) in [
                (r#"m{job="x"}"#, want_m(start, org, &params), 2),
                (r#"rate(m{job="x"}[5m])"#, want_rate(start, org, &params), 2),
                // Each selector's lookup, then the two listed reads merged
                // into one statement (issue #904 part 4).
                (QUANTILES, want_quantiles(start, org, &params), 3),
            ] {
                case += 1;
                let comment = comment(db, &format!("l1_{case}"));
                let engine = engine(db, &comment, 50_000_000).await;
                let (got, annotations) = ask_annotated(&engine, org, query, &params)
                    .await
                    .unwrap_or_else(|err| panic!("{org:?} {query}: {err:?}"));
                assert_eq!(
                    exact(&got),
                    want,
                    "{org:?} {query} from {}",
                    params.start_ms
                );
                assert_eq!(
                    annotations,
                    want_annotations(query),
                    "{org:?} {query}: annotations"
                );
                let sent = initiating(&admin, &comment).await;
                assert_eq!(sent.len(), statements, "{org:?} {query}: {sent:#?}");
            }
        }
        case += 1;
        let comment = comment(db, &format!("l1_{case}"));
        let engine = engine(db, &comment, 50_000_000).await;
        let (got, annotations) = ask_annotated(&engine, org, r#"h{job="x"}"#, &instant)
            .await
            .unwrap_or_else(|err| panic!("{org:?} h: {err:?}"));
        assert_eq!(exact(&got), want_h(org), "{org:?} h");
        assert_eq!(
            annotations,
            want_annotations(r#"h{job="x"}"#),
            "{org:?} h: annotations"
        );
        let sent = initiating(&admin, &comment).await;
        assert_eq!(sent.len(), 2, "{org:?} h: {sent:#?}");
    }
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L2.** Statement 1's rows are not charged: a cap equal to the 2,400
/// samples read is served in two statements, one less is refused.
#[tokio::test]
async fn statement_one_is_not_charged_to_the_sample_cap() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_split_lookup_l2");
    let (admin, start) = fixture(db).await;
    let params = range(start - 2 * HOUR, start);
    let log_comment = comment(db, "l2_at");
    let capped_engine = engine(db, &log_comment, 2_400).await;
    let got = ask(&capped_engine, "", r#"m{job="x"}"#, &params)
        .await
        .unwrap_or_else(|err| panic!("at 2,400: {err:?}"));
    assert_eq!(exact(&got), want_m(start, "", &params));
    assert_eq!(initiating(&admin, &log_comment).await.len(), 2, "at 2,400");
    let lower_engine = engine(db, &comment(db, "l2_below"), 2_399).await;
    let got = ask(&lower_engine, "", r#"m{job="x"}"#, &params).await;
    assert!(
        matches!(
            got,
            Err(ReadError::QueryTooBroad(
                TooBroadReason::MetricSamples { .. }
            ))
        ),
        "at 2,399: {got:?}"
    );
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L3.** `count(c)` over a split selector is pushed over the lookup's
/// list (#989 step P4a-2) and charged a unit a run it sends: the count runs
/// 1, 2, 3, 2, 1 over the grid, five runs, against today's three samples. At
/// a cap of 5 it answers in two statements, the second the grouped read; at
/// 4 it is refused.
#[tokio::test]
async fn count_over_a_split_selector_is_charged_by_its_runs() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_split_lookup_l3");
    let (admin, hour_end) = fixture(db).await;
    let start = hour_end - HOUR;
    let params = MetricQueryParams {
        start_ms: start,
        end_ms: start + 240 * SCRAPE,
        step_ms: SCRAPE,
        peer_view: None,
    };
    // Series `k` is counted from `start + 15 s · k` until its sample leaves
    // the 5 minute lookback.
    let want: Exact = vec![(
        Vec::new(),
        (0..=240i64)
            .map(|j| start + j * SCRAPE)
            .filter_map(|time| {
                let present = (0..3i64)
                    .filter(|k| {
                        let sample_time = start + k * SCRAPE;
                        sample_time <= time && sample_time > time - 5 * MINUTE
                    })
                    .count();
                (present > 0).then(|| (time, float_bits(present as f64)))
            })
            .collect(),
    )];
    let log_comment = comment(db, "l3_at");
    let capped_engine = engine(db, &log_comment, 5).await;
    let got = ask(&capped_engine, "", "count(c)", &params)
        .await
        .unwrap_or_else(|err| panic!("at 5: {err:?}"));
    assert_eq!(exact(&got), want);
    // Oldest first: the lookup, then the grouped read over its list.
    let sent = initiating(&admin, &log_comment).await;
    assert_eq!(sent.len(), 2, "at 5: {sent:#?}");
    assert!(
        sent[0].contains("FROM metric_labels") && !sent[0].contains("AS grouped"),
        "at 5, the lookup first: {sent:#?}"
    );
    assert!(
        sent[1].contains("FROM ids_lhs")
            && sent[1].contains("AS grouped")
            && sent[1].contains("fingerprint IN (SELECT fp FROM ids_lhs)")
            && !sent[1].contains("toUInt8(3) AS arm"),
        "at 5, the grouped read second: {sent:#?}"
    );
    let lower_engine = engine(db, &comment(db, "l3_below"), 4).await;
    let got = ask(&lower_engine, "", "count(c)", &params).await;
    assert!(
        matches!(
            got,
            Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                cap: 4
            }))
        ),
        "at 4: {got:?}"
    );
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}
