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

fn float_bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}

fn hist_bits(h: &FloatHistogram) -> String {
    let b = |x: &[f64]| {
        x.iter()
            .map(|v| format!("{:016x}", v.to_bits()))
            .collect::<Vec<_>>()
    };
    format!(
        "{:?} {} {} {} {} {} {:?} {:?} {:?} {:?} {:?}",
        h.counter_reset_hint,
        h.schema,
        float_bits(h.zero_threshold),
        float_bits(h.zero_count),
        float_bits(h.count),
        float_bits(h.sum),
        h.positive_spans,
        h.negative_spans,
        b(&h.positive_buckets),
        b(&h.negative_buckets),
        b(&h.custom_values),
    )
}

fn sorted(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut l = labels.to_vec();
    l.sort();
    l
}

/// `r` projected exactly, in the order it was returned.
fn exact(r: &QueryResult) -> Exact {
    match r {
        QueryResult::Matrix(m) => m
            .iter()
            .map(|s| {
                (
                    sorted(&s.labels),
                    s.points.iter().map(|(t, v)| (*t, float_bits(*v))).collect(),
                )
            })
            .collect(),
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| (sorted(&s.labels), vec![(0, float_bits(s.value))]))
            .collect(),
        QueryResult::VectorHist(v) => v
            .iter()
            .map(|s| {
                let value = match &s.value {
                    HistOrFloat::Float(f) => float_bits(*f),
                    HistOrFloat::Hist(h) => hist_bits(h),
                };
                (sorted(&s.labels), vec![(0, value)])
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

fn steps(p: &MetricQueryParams) -> Vec<i64> {
    (0..=(p.end_ms - p.start_ms) / p.step_ms)
        .map(|k| p.start_ms + k * p.step_ms)
        .collect()
}

/// Pod `p`'s samples of `m` in `org` within `(lo, hi]`.
fn m_window(t: i64, org: &str, p: usize, lo: i64, hi: i64) -> Vec<Sample> {
    (0..N)
        .filter(|&n| at(t, n) > lo && at(t, n) <= hi)
        .map(|n| Sample::float(at(t, n), m_value(org, p, n)))
        .collect()
}

/// `m{job="x"}` over `p` in `org`, by the fixture's rule: at each step the
/// newest sample within the 5 minute lookback, in pod order (the series'
/// labels sort by `i`).
fn want_m(t0: i64, org: &str, p: &MetricQueryParams) -> Exact {
    pods(org)
        .iter()
        .enumerate()
        .map(|(k, i)| {
            let labels = sorted(&pairs(&[("__name__", "m"), ("i", i), ("job", "x")]));
            let points = steps(p)
                .into_iter()
                .filter_map(|t| {
                    m_window(t0, org, k, t - 5 * MINUTE, t)
                        .last()
                        .map(|s| (t, float_bits(s.v)))
                })
                .collect();
            (labels, points)
        })
        .collect()
}

/// `rate(m{job="x"}[5m])` over `p` in `org`: the evaluator's own `rate`
/// over the fixture's samples in each step's window.
fn want_rate(t0: i64, org: &str, p: &MetricQueryParams) -> Exact {
    pods(org)
        .iter()
        .enumerate()
        .map(|(k, i)| {
            let labels = sorted(&pairs(&[("i", i), ("job", "x")]));
            let points = steps(p)
                .into_iter()
                .filter_map(|t| {
                    let w = m_window(t0, org, k, t - 5 * MINUTE, t);
                    eval_range_fn(RangeFn::Rate, &w, 5 * MINUTE, t - 5 * MINUTE, t, None)
                        .map(|v| (t, float_bits(v)))
                })
                .collect();
            (labels, points)
        })
        .collect()
}

/// [`QUANTILES`] over `p` in `org`: the left side's one series, `+Inf`
/// wherever `m` has a sample within the lookback.
fn want_quantiles(t0: i64, org: &str, p: &MetricQueryParams) -> Exact {
    let points = steps(p)
        .into_iter()
        .filter(|&t| !m_window(t0, org, 0, t - 5 * MINUTE, t).is_empty())
        .map(|t| (t, float_bits(f64::INFINITY)))
        .collect();
    vec![(Vec::new(), points)]
}

/// `h{job="x"}` at `T` in `org`: its last sample.
fn want_h(org: &str) -> Exact {
    let h = pulsus_model::NativeHistogram::to_float(&h_value(org, N - 1));
    vec![(
        sorted(&pairs(&[("__name__", "h"), ("job", "x")])),
        vec![(0, hist_bits(&h))],
    )]
}

async fn ask(
    e: &MetricsEngine,
    org: &str,
    q: &str,
    p: &MetricQueryParams,
) -> Result<QueryResult, ReadError> {
    ask_annotated(e, org, q, p).await.map(|(r, _)| r)
}

/// `q`'s answer and its annotations as the API renders them, warnings then
/// infos, each in order.
async fn ask_annotated(
    e: &MetricsEngine,
    org: &str,
    q: &str,
    p: &MetricQueryParams,
) -> Result<(QueryResult, (Vec<String>, Vec<String>)), ReadError> {
    let expr = parse(q).expect("parse");
    e.query(&tenant(org), &expr, p)
        .await
        .map(|(r, a)| (r, a.as_strings(q, 1_000, 1_000)))
}

/// The annotations `q` raises over the fixture: none, but for
/// [`QUANTILES`], whose two out-of-range quantiles warn in written order.
fn want_annotations(q: &str) -> (Vec<String>, Vec<String>) {
    let warnings = if q == QUANTILES {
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
    let (admin, t) = fixture(db).await;
    let instant = MetricQueryParams {
        start_ms: t,
        end_ms: t,
        step_ms: 0,
        peer_view: None,
    };
    let mut case = 0;
    for org in ["", "t2"] {
        for p in [
            range(t - 2 * HOUR, t),
            range(t - 90 * MINUTE, t - 30 * MINUTE),
        ] {
            for (q, want, statements) in [
                (r#"m{job="x"}"#, want_m(t, org, &p), 2),
                (r#"rate(m{job="x"}[5m])"#, want_rate(t, org, &p), 2),
                // Each selector's lookup, then the two listed reads merged
                // into one statement (issue #904 part 4).
                (QUANTILES, want_quantiles(t, org, &p), 3),
            ] {
                case += 1;
                let c = comment(db, &format!("l1_{case}"));
                let e = engine(db, &c, 50_000_000).await;
                let (got, annotations) = ask_annotated(&e, org, q, &p)
                    .await
                    .unwrap_or_else(|err| panic!("{org:?} {q}: {err:?}"));
                assert_eq!(exact(&got), want, "{org:?} {q} from {}", p.start_ms);
                assert_eq!(annotations, want_annotations(q), "{org:?} {q}: annotations");
                let sent = initiating(&admin, &c).await;
                assert_eq!(sent.len(), statements, "{org:?} {q}: {sent:#?}");
            }
        }
        case += 1;
        let c = comment(db, &format!("l1_{case}"));
        let e = engine(db, &c, 50_000_000).await;
        let (got, annotations) = ask_annotated(&e, org, r#"h{job="x"}"#, &instant)
            .await
            .unwrap_or_else(|err| panic!("{org:?} h: {err:?}"));
        assert_eq!(exact(&got), want_h(org), "{org:?} h");
        assert_eq!(
            annotations,
            want_annotations(r#"h{job="x"}"#),
            "{org:?} h: annotations"
        );
        let sent = initiating(&admin, &c).await;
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
    let (admin, t) = fixture(db).await;
    let p = range(t - 2 * HOUR, t);
    let c = comment(db, "l2_at");
    let e = engine(db, &c, 2_400).await;
    let got = ask(&e, "", r#"m{job="x"}"#, &p)
        .await
        .unwrap_or_else(|err| panic!("at 2,400: {err:?}"));
    assert_eq!(exact(&got), want_m(t, "", &p));
    assert_eq!(initiating(&admin, &c).await.len(), 2, "at 2,400");
    let e = engine(db, &comment(db, "l2_below"), 2_399).await;
    let got = ask(&e, "", r#"m{job="x"}"#, &p).await;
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
    let (admin, t) = fixture(db).await;
    let start = t - HOUR;
    let p = MetricQueryParams {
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
            .filter_map(|t| {
                let n = (0..3i64)
                    .filter(|k| {
                        let s = start + k * SCRAPE;
                        s <= t && s > t - 5 * MINUTE
                    })
                    .count();
                (n > 0).then(|| (t, float_bits(n as f64)))
            })
            .collect(),
    )];
    let c = comment(db, "l3_at");
    let e = engine(db, &c, 5).await;
    let got = ask(&e, "", "count(c)", &p)
        .await
        .unwrap_or_else(|err| panic!("at 5: {err:?}"));
    assert_eq!(exact(&got), want);
    // Oldest first: the lookup, then the grouped read over its list.
    let sent = initiating(&admin, &c).await;
    assert_eq!(sent.len(), 2, "at 5: {sent:#?}");
    assert!(
        sent[0].contains("FROM metric_labels") && !sent[0].contains("AS gids"),
        "at 5, the lookup first: {sent:#?}"
    );
    assert!(
        sent[1].contains("'Array(UInt128)') AS fps")
            && sent[1].contains("AS gids")
            && sent[1].contains("fingerprint IN (fps)")
            && !sent[1].contains("toUInt8(3) AS arm"),
        "at 5, the grouped read second: {sent:#?}"
    );
    let e = engine(db, &comment(db, "l3_below"), 4).await;
    let got = ask(&e, "", "count(c)", &p).await;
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
