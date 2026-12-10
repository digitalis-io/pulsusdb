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

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{
    ACTIVITY_BUCKET_MS, CounterResetHint, FloatHistogram, LabelSet, NativeHistogram, Tenant,
};
use pulsus_promql::eval::functions::eval_range_fn;
use pulsus_promql::parser::parse;
use pulsus_promql::plan::RangeFn;
use pulsus_promql::value::Sample;
use pulsus_read::logql::TooBroadReason;
use pulsus_read::{
    HistOrFloat, LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine,
    QueryResult, ReadError,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::{HistogramPoint, MetricLandingRow, MetricPoint, SeriesRef};
use query_log_wait::settle_query_log;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const SCRAPE: i64 = 15_000;
/// The samples per series: every 15 s through two hours.
const N: i64 = 2 * HOUR / SCRAPE;
const PODS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

/// The pods of `m` in `org`: `t2` has one more, `f`, so a lookup that reads
/// the other tenant's series misses it.
fn pods(org: &str) -> &'static [&'static str] {
    if org.is_empty() {
        &PODS[..5]
    } else {
        &PODS[..]
    }
}

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1");
            return;
        }
    };
}

fn test_config(database: &str) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(19123),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(120),
        ..ChConnConfig::default()
    }
}

fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 24 * HOUR,
        cache_max_series: 200_000,
        ttl: Duration::from_secs(3_600),
        staleness_multiplier: 3,
    }
}

fn engine_config(db: &str, max_samples: u64) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples".to_string(),
        hist_samples_table: "metric_hist_samples".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        label_index_table: "metric_label_index".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: false,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 200_000,
        max_info_series: 100_000,
        max_samples,
        distributed: false,
        grouped_push: true,
    }
}

fn tenant(org: &str) -> Tenant {
    let header = (!org.is_empty()).then(|| http::HeaderValue::from_str(org).expect("header"));
    Tenant::from_header(header.as_ref(), false).expect("a tenant")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NowRow {
    t: i64,
}

async fn server_now_ms(client: &ChClient) -> i64 {
    let sql = "SELECT toInt64(toUnixTimestamp64Milli(now64(3))) AS t";
    let mut stream = client
        .query_stream::<NowRow>(sql, &QuerySettings::new())
        .await
        .expect("read the server clock");
    stream.next().await.expect("one row").expect("decode").t
}

// ------------------------------------------------------------ the fixture

/// The time of sample `n` of `m` and `h`, `n` from 0: every sample lies
/// in `(T − 2 h, T]`.
fn at(t: i64, n: i64) -> i64 {
    t - 2 * HOUR + SCRAPE * (n + 1)
}

/// The value of sample `n` of pod `p`'s `m` in `org`: 60 per minute.
fn m_value(org: &str, p: usize, n: i64) -> f64 {
    let base = if org.is_empty() { 0.0 } else { 1_000.0 };
    base + 100.0 * p as f64 + 15.0 * n as f64
}

/// Sample `n` of `h` in `org`.
fn h_value(org: &str, n: i64) -> NativeHistogram {
    let extra = if org.is_empty() { 0 } else { 1_000 };
    NativeHistogram {
        counter_reset_hint: CounterResetHint::Unknown,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: 0,
        count: (n + 1 + extra) as u64,
        sum: n as f64,
        positive_spans: vec![],
        negative_spans: vec![],
        positive_buckets: vec![],
        negative_buckets: vec![],
        custom_values: vec![],
    }
}

struct Spec {
    name: &'static str,
    labels: Vec<(String, String)>,
    org: &'static str,
    /// The value of sample `n`; `None` for a histogram series.
    value: Option<Box<dyn Fn(i64) -> f64>>,
    /// The sample times; `None` for `at(0..N)`.
    times: Option<Vec<i64>>,
}

fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
    p.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// `m{job="x", i=…}` (one more pod in `t2`) and `h{job="x"}` in both
/// tenants, and L3's three `c{g="1"}` series, one sample each, 15 s apart
/// from `T − 1 h`.
fn specs(t: i64) -> Vec<Spec> {
    let mut out = Vec::new();
    for org in ["", "t2"] {
        for (p, i) in pods(org).iter().enumerate() {
            out.push(Spec {
                name: "m",
                labels: pairs(&[("job", "x"), ("i", i)]),
                org,
                value: Some(Box::new(move |n| m_value(org, p, n))),
                times: None,
            });
        }
        out.push(Spec {
            name: "h",
            labels: pairs(&[("job", "x")]),
            org,
            value: None,
            times: None,
        });
    }
    for k in 0..3i64 {
        out.push(Spec {
            name: "c",
            labels: pairs(&[("g", "1"), ("i", &k.to_string())]),
            org: "",
            value: Some(Box::new(move |_| (k + 1) as f64)),
            times: Some(vec![t - HOUR + k * SCRAPE]),
        });
    }
    out
}

/// The fixture in a fresh database `db`; returns the bootstrap client and
/// `T`.
async fn fixture(db: &str) -> (ChClient, i64) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let t = now.div_euclid(HOUR) * HOUR - HOUR;
    let mut rows: Vec<MetricLandingRow> = Vec::new();
    for spec in specs(t) {
        let org: Arc<str> = Arc::from(spec.org);
        let (labels, _) = LabelSet::from_normalized(spec.labels.iter().cloned());
        let fingerprint = pulsus_model::series_fingerprint(spec.name, &labels);
        let name: Arc<str> = Arc::from(spec.name);
        let series = SeriesRef {
            metric_name: name.clone(),
            fingerprint,
            labels,
        };
        let times: Vec<i64> = spec
            .times
            .clone()
            .unwrap_or_else(|| (0..N).map(|n| at(t, n)).collect());
        let mut buckets: Vec<i64> = times
            .iter()
            .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
            .collect();
        buckets.dedup();
        let value_type = u8::from(spec.value.is_none());
        for &b in &buckets {
            rows.push(MetricLandingRow::series(&org, now, &series, b, value_type));
        }
        for (n, &t) in times.iter().enumerate() {
            rows.push(match &spec.value {
                Some(v) => MetricLandingRow::float_sample(
                    &org,
                    now,
                    &MetricPoint {
                        metric_name: name.clone(),
                        fingerprint,
                        unix_milli: t,
                        value: v(n as i64),
                    },
                ),
                None => MetricLandingRow::hist_sample(
                    &org,
                    now,
                    &HistogramPoint {
                        metric_name: name.clone(),
                        fingerprint,
                        unix_milli: t,
                        histogram: h_value(spec.org, n as i64),
                    },
                ),
            });
        }
    }
    client
        .insert_block_with(
            "metric_landing",
            &rows,
            &QuerySettings::landing_insert(&format!("{db}_0"), 1_048_576),
        )
        .await
        .expect("the landing insert commits");
    (bootstrap, t)
}

/// An engine over a label cache never swept, its statements under
/// `comment`.
async fn engine(db: &str, comment: &str, max_samples: u64) -> MetricsEngine {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache,
        engine_config(db, max_samples),
    )
    .with_query_log_comment(comment)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Logged {
    query: String,
}

/// The statements sent under `comment` that began a query, oldest first.
async fn initiating(admin: &ChClient, comment: &str) -> Vec<String> {
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let sql = format!(
        "SELECT query FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = admin
        .query_stream::<Logged>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").query);
    }
    out
}

fn comment(db: &str, what: &str) -> String {
    format!("{db}_{what}_{}", std::process::id())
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

/// **L3.** `count(c)` over a split selector is the raw read, charged by
/// its 3 samples: at a cap of 3 it answers in two statements, at 2 it is
/// refused. A grouped read would charge its runs, not the samples.
#[tokio::test]
async fn count_over_a_split_selector_is_charged_by_its_samples() {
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
    let e = engine(db, &c, 3).await;
    let got = ask(&e, "", "count(c)", &p)
        .await
        .unwrap_or_else(|err| panic!("at 3: {err:?}"));
    assert_eq!(exact(&got), want);
    assert_eq!(initiating(&admin, &c).await.len(), 2, "at 3");
    let e = engine(db, &comment(db, "l3_below"), 2).await;
    let got = ask(&e, "", "count(c)", &p).await;
    assert!(
        matches!(
            got,
            Err(ReadError::QueryTooBroad(
                TooBroadReason::MetricSamples { .. }
            ))
        ),
        "at 2: {got:?}"
    );
    exec(&admin, &format!("DROP DATABASE IF EXISTS {db}")).await;
}
