//! Issue #917 (H2): the memory route for instant queries, in process, over
//! a live database. Every test set is pushed through a `MetricWriter` with a
//! recent store, so every series id is the writer's own. Two engines read
//! one label cache: **R** with the memory route, **O** without. Each answer
//! goes through this server's own encoder, exactly as `run_query` sends it,
//! and the two bodies are compared byte for byte.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 ci/test-summary.sh run promql_recent_engine_live \
//!     -p pulsus-server --bin pulsusdb promql_recent_tests
//! ```

#[path = "../../../pulsus-read/tests/answers_corpus/mod.rs"]
mod answers_corpus;
#[path = "../../../pulsus-read/tests/grouped_corpus/mod.rs"]
mod grouped_corpus;
#[path = "../../../pulsus-read/tests/multi_name_corpus/mod.rs"]
mod multi_name_corpus;
#[path = "../../tests/support/promql_recent_dbs.rs"]
mod promql_recent_dbs;
#[path = "../../../pulsus-read/tests/pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_model::{STALE_NAN_BITS, Tenant};
use pulsus_read::metrics::promql_cache_peer::PeerEntries;
use pulsus_read::metrics::read_cache::{
    self, CacheKey, Header, RangeRequest, ReadCache, ReadCacheConfig, answer_range_on,
};
use pulsus_read::metrics::rollup::{Level, LevelSlot, Levels};
use pulsus_read::{
    EvalPhase, LabelCache, MetricQueryParams, MetricsEngine, Outcome, PeerEvent, RecentEvalHook,
    RecentRoute, gather_bytes,
};
use pulsus_recent::peer::{
    Call, CallResult, ManualClock, PeerClock, PeerConfig, Peers, ServedResult, client_tls,
};
use pulsus_recent::promql::{
    Committed, GatherCounts, Gathered, PromqlStore, Read, StoreConfig, Value,
};
use pulsus_write::protocols::remote_write::{
    BucketSpan, Histogram, HistogramCount, Label, Sample, TimeSeries,
};
use pulsus_write::{MetricSink, MetricWriter, MetricWriterTables};

use super::encode::{ResponseShape, query_response_annotated};
use pushed_rate_corpus::{
    anchor, cache_config, engine_config, fresh_database, now_ms, test_config,
};

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test"
            );
            return;
        }
    };
}

const NAN_BITS: u64 = 0x7FF8_0000_0000_0001;
const LOOKBACK_15S: Option<i64> = Some(15_000);

// -- what is pushed -------------------------------------------------------

/// One series to push: its name, labels, float samples as `(ms, bits)` and
/// the stamps of its native-histogram samples.
#[derive(Debug, Clone, Default)]
struct Push {
    metric: String,
    labels: Vec<(String, String)>,
    floats: Vec<(i64, u64)>,
    hists: Vec<i64>,
    /// Per histogram stamp, its count; empty: 4 at each, the shared test
    /// sets' one shape.
    hist_counts: Vec<u64>,
    /// The histograms are written by [`histogram_exact`], not
    /// [`histogram`].
    hist_exact: bool,
}

/// The shared test sets' histogram shape — buckets `[1, 2, 1]`, count 4,
/// sum 5 — scaled to `count`.
fn histogram(at_ms: i64, count: u64) -> Histogram {
    let scale = (count / 4).max(1);
    Histogram {
        count: Some(HistogramCount::Int(4 * scale)),
        sum: 5.0 * scale as f64,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: Some(HistogramCount::Int(0)),
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![scale as i64, scale as i64, -(scale as i64)],
        timestamp: at_ms,
        ..Default::default()
    }
}

/// A native histogram holding exactly `count`: schema 0, every
/// observation in the zero bucket, no other bucket, `sum` = `count`, the
/// reset hint unknown.
fn histogram_exact(at_ms: i64, count: u64) -> Histogram {
    Histogram {
        count: Some(HistogramCount::Int(count)),
        sum: count as f64,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: Some(HistogramCount::Int(count)),
        timestamp: at_ms,
        ..Default::default()
    }
}

impl Push {
    fn series(&self) -> TimeSeries {
        let mut labels: Vec<(String, String)> = self.labels.clone();
        labels.push(("__name__".to_string(), self.metric.clone()));
        labels.sort();
        TimeSeries {
            labels: labels
                .into_iter()
                .map(|(name, value)| Label { name, value })
                .collect(),
            samples: self
                .floats
                .iter()
                .map(|(at_ms, bits)| Sample {
                    value: f64::from_bits(*bits),
                    timestamp: *at_ms,
                })
                .collect(),
            histograms: self
                .hists
                .iter()
                .enumerate()
                .map(|(j, stamp)| {
                    let count = self.hist_counts.get(j).copied().unwrap_or(4);
                    if self.hist_exact {
                        histogram_exact(*stamp, count)
                    } else {
                        histogram(*stamp, count)
                    }
                })
                .collect(),
            ..Default::default()
        }
    }

    /// Only the samples stamped after `from`.
    fn after(mut self, from: i64) -> Self {
        self.floats.retain(|(t, _)| *t > from);
        let keep: Vec<bool> = self.hists.iter().map(|t| *t > from).collect();
        self.hists = self
            .hists
            .iter()
            .zip(&keep)
            .filter(|(_, k)| **k)
            .map(|(t, _)| *t)
            .collect();
        if !self.hist_counts.is_empty() {
            self.hist_counts = self
                .hist_counts
                .iter()
                .zip(&keep)
                .filter(|(_, k)| **k)
                .map(|(c, _)| *c)
                .collect();
        }
        self
    }
}

/// Every entry whose `(metric, sorted labels)` matches an earlier one gets
/// one more label `rep="<n>"`, the number of earlier matches; every
/// other entry is unchanged. The writer derives the id from name and
/// labels, so without this two such entries would become one series.
fn distinct(series: Vec<Push>) -> Vec<Push> {
    let mut seen: HashMap<(String, Vec<(String, String)>), usize> = HashMap::new();
    series
        .into_iter()
        .map(|mut one_series| {
            let mut key_labels = one_series.labels.clone();
            key_labels.sort();
            let earlier = seen
                .entry((one_series.metric.clone(), key_labels))
                .or_insert(0);
            if *earlier > 0 {
                one_series
                    .labels
                    .push(("rep".to_string(), earlier.to_string()));
            }
            *earlier += 1;
            one_series
        })
        .collect()
}

fn from_answers(fx: Vec<answers_corpus::FixtureSeries>) -> Vec<Push> {
    fx.into_iter()
        .map(|one_series| Push {
            metric: one_series.metric.to_string(),
            labels: one_series.labels,
            floats: one_series.samples,
            hists: one_series.hist_samples,
            hist_counts: Vec::new(),
            hist_exact: false,
        })
        .collect()
}

fn from_grouped(fx: Vec<grouped_corpus::Series>) -> Vec<Push> {
    fx.into_iter()
        .map(|one_series| Push {
            metric: one_series.metric,
            labels: one_series.labels,
            floats: one_series.samples,
            hists: one_series.hist_samples,
            hist_counts: Vec::new(),
            hist_exact: false,
        })
        .collect()
}

fn from_seed(fx: Vec<pushed_rate_corpus::SeedSeries>) -> Vec<Push> {
    fx.into_iter()
        .map(|one_series| Push {
            metric: one_series.metric,
            labels: one_series.labels,
            floats: one_series
                .samples
                .iter()
                .map(|(t, v)| (*t, v.to_bits()))
                .collect(),
            hists: one_series.hist,
            hist_counts: Vec::new(),
            hist_exact: false,
        })
        .collect()
}

fn lbl(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// F-50's `m`: `m{job="j<i % 5>", i="<i>"}`, counters
/// `(i + 1) * round * 0.1` at `at_ms - 40 s + 5 s * round`, `round = 0..=8`.
fn f50(at_ms: i64) -> Vec<Push> {
    (0..50)
        .map(|i| Push {
            metric: "m".to_string(),
            labels: lbl(&[
                ("job", format!("j{}", i % 5).as_str()),
                ("i", i.to_string().as_str()),
            ]),
            floats: (0..=8)
                .map(|round| {
                    (
                        at_ms - 40_000 + 5_000 * round,
                        ((i + 1) as f64 * round as f64 * 0.1).to_bits(),
                    )
                })
                .collect(),
            ..Default::default()
        })
        .collect()
}

/// C-S0: F-50's `m` and the series the E1-E30 shapes need.
fn c_s0(at_ms: i64) -> Vec<Push> {
    let stamp = |k: i64| at_ms - 40_000 + 5_000 * k;
    let mut out = f50(at_ms);
    let mut j = 0u32;
    for status in ["200", "500"] {
        for inst in 0..4 {
            j += 1;
            let resets = status == "500" && inst == 1;
            out.push(Push {
                metric: "http_requests_total".to_string(),
                labels: lbl(&[("status", status), ("instance", &format!("i{inst}"))]),
                floats: (0..=8)
                    .map(|step_index| {
                        let since_reset = if resets && step_index >= 5 {
                            step_index - 5
                        } else {
                            step_index
                        };
                        (
                            stamp(step_index),
                            (f64::from(j) * since_reset as f64 * 0.7).to_bits(),
                        )
                    })
                    .collect(),
                ..Default::default()
            });
        }
    }
    for (gauge, gname) in ["one", "two"].iter().enumerate() {
        for i in 0..3 {
            out.push(Push {
                metric: "gauge_nan".to_string(),
                labels: lbl(&[("g", gname), ("i", &i.to_string())]),
                floats: (0..=8)
                    .map(|round| {
                        let bits = if round == 8 && *gname == "two" && i == 0 {
                            NAN_BITS
                        } else if round == 8 && *gname == "one" && i == 1 {
                            (-0.0f64).to_bits()
                        } else {
                            (10.0 * gauge as f64 + i as f64 + round as f64 * 0.25).to_bits()
                        };
                        (stamp(round), bits)
                    })
                    .collect(),
                ..Default::default()
            });
        }
    }
    for job in 0..5 {
        out.push(Push {
            metric: "m_info".to_string(),
            labels: lbl(&[
                ("job", &format!("j{job}")),
                ("team", &format!("t{}", job % 2)),
            ]),
            floats: (0..=8).map(|k| (stamp(k), 1.0f64.to_bits())).collect(),
            ..Default::default()
        });
    }
    for (li, le) in ["0.1", "1", "+Inf"].iter().enumerate() {
        for inst in 0..2 {
            out.push(Push {
                metric: "h_bucket".to_string(),
                labels: lbl(&[("le", le), ("instance", &format!("i{inst}"))]),
                floats: (0..=8)
                    .map(|round| {
                        (
                            stamp(round),
                            ((li + 1) as f64 * round as f64 * (inst + 1) as f64).to_bits(),
                        )
                    })
                    .collect(),
                ..Default::default()
            });
        }
    }
    for (jn, job) in ["a", "b"].iter().enumerate() {
        out.push(Push {
            metric: "h".to_string(),
            labels: lbl(&[("job", job)]),
            hists: (0..=8).map(stamp).collect(),
            hist_counts: (0..=8)
                .map(|k| 4 * (k as u64 + 1) * (jn as u64 + 1))
                .collect(),
            ..Default::default()
        });
    }
    out.push(Push {
        metric: "stale_probe".to_string(),
        labels: lbl(&[("i", "0")]),
        floats: (0..=8)
            .map(|round| {
                let bits = if round == 8 {
                    STALE_NAN_BITS
                } else {
                    (round as f64).to_bits()
                };
                (stamp(round), bits)
            })
            .collect(),
        ..Default::default()
    });
    out
}

/// E1-E30.
const THIRTY_SHAPES: [&str; 30] = [
    "http_requests_total",
    "max by (status) (http_requests_total)",
    "min by (status) (http_requests_total)",
    "count by (status) (http_requests_total)",
    "group by (status) (http_requests_total)",
    "sum by (status) (http_requests_total)",
    "avg by (status) (http_requests_total)",
    "sum by (status) (rate(http_requests_total[30s]))",
    "sum by (status) (rate(http_requests_total[20s]))",
    "avg(irate(http_requests_total[30s]))",
    "max without (instance) (increase(http_requests_total[30s]))",
    "count(rate(http_requests_total[30s]))",
    "min(rate(http_requests_total[30s]))",
    "sum by (status) (rate(http_requests_total[30s]) - rate(http_requests_total[20s]))",
    "max by (g) (gauge_nan)",
    "min by (g) (gauge_nan)",
    "count by (g) (gauge_nan)",
    "sum(http_requests_total offset 10s)",
    "sum_over_time(gauge_nan[30s])",
    "quantile(0.9, m)",
    "topk(3, m)",
    "sort_desc(m)",
    "histogram_count(h)",
    "histogram_quantile(0.9, sum(rate(h[30s])))",
    "histogram_quantile(1.5, rate(h_bucket[30s]))",
    "m * on (job) group_left (team) m_info",
    "m_info * on (job) group_right (team) m",
    "count_over_time(http_requests_total[30s])",
    "absent(no_such_metric)",
    "m[30s]",
];

// -- the harness ----------------------------------------------------------

/// One database, its writer with a recent store, the label cache, and the
/// route R uses.
struct H2 {
    db: String,
    bootstrap: ChClient,
    admin: ChClient,
    store: Arc<PromqlStore>,
    writer: MetricWriter,
    cache: Option<Arc<LabelCache>>,
    route: Arc<RecentRoute>,
    tenant: Tenant,
    seq: AtomicU64,
    /// This run's start, in every comment, so no earlier run's statements
    /// in the query log are counted.
    run: i64,
    /// Every request sent, for the statement counts read at the end.
    sent: Mutex<Vec<Sent>>,
    /// The check hook R's engines carry, when set.
    check_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    /// The configuration R's and O's engines are built with.
    config: pulsus_read::MetricsConfig,
}

#[derive(Debug, Clone)]
struct Sent {
    query: String,
    recent: String,
    control: String,
    expect: Expect,
}

/// The defaults of `PULSUS_RECENT_REQUEST_WARN_BYTES` and
/// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
fn recent_defaults() -> (u64, u64) {
    let defaults = pulsus_config::ReaderConfig::default();
    (
        defaults.recent_request_warn_bytes.0,
        defaults.recent_request_limit_bytes.0,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    /// R 0, O at least 1.
    Served,
    /// R 0, O whatever it sent.
    ServedAnyO,
    /// R and O exactly `n`.
    Declined(u64),
    /// R and O the same count, at least 1.
    DeclinedAsO,
    /// R 0, O exactly `n`.
    ServedExactly(u64),
    /// R refused with 0 statements, O at least 1.
    Refused,
}

async fn h2(db: &pulsus_testkit::TestDb, slots: usize, started_ms: i64) -> H2 {
    let db = db.name().to_string();
    let config = engine_config(&db);
    let (bootstrap, admin) = fresh_database(&db).await;
    let store = Arc::new(PromqlStore::new(StoreConfig {
        budget_bytes: 256 << 20,
        started_ms,
    }));
    let writer = MetricWriter::new_with_recent(
        Arc::new(ChClient::new(test_config(&db)).await.expect("connect")),
        &pulsus_config::WriterConfig::default(),
        pulsus_model::ACTIVITY_BUCKET_MS,
        MetricWriterTables::metrics_default(),
        Arc::clone(&store),
    );
    let (warn, limit) = recent_defaults();
    let route = Arc::new(RecentRoute::new(
        Arc::clone(&store),
        slots,
        warn,
        limit,
        None,
    ));
    H2 {
        db,
        bootstrap,
        admin,
        store,
        writer,
        cache: None,
        route,
        tenant: Tenant::from_header(None, false).expect("the empty tenant"),
        seq: AtomicU64::new(0),
        run: now_ms(),
        sent: Mutex::new(Vec::new()),
        check_hook: None,
        config,
    }
}

/// An answer as a client receives it: whether it succeeded, and the body
/// (an error's text when it did not).
#[derive(Debug, Clone, PartialEq, Eq)]
struct Body {
    ok: bool,
    bytes: Vec<u8>,
}

impl Body {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).to_string()
    }
}

/// The outcome counts of a route, in [`Outcome::ALL`]'s order.
fn outcomes(route: &RecentRoute) -> [u64; Outcome::COUNT] {
    let mut out = [0; Outcome::COUNT];
    for (i, outcome) in Outcome::ALL.iter().enumerate() {
        out[i] = route.outcome_total(*outcome);
    }
    out
}

fn moved(
    before: &[u64; Outcome::COUNT],
    after: &[u64; Outcome::COUNT],
) -> Vec<(&'static str, u64)> {
    Outcome::ALL
        .iter()
        .enumerate()
        .filter(|(i, _)| after[*i] != before[*i])
        .map(|(i, o)| (o.label(), after[i] - before[i]))
        .collect()
}

/// Pushes `series` through `writer` as `tenant`, at most 10,000 samples a
/// request, each request required to commit.
async fn push_via(writer: &MetricWriter, tenant: &Tenant, series: &[Push]) {
    let mut chunks: Vec<&[Push]> = Vec::new();
    let (mut start, mut samples) = (0, 0);
    for (i, one_series) in series.iter().enumerate() {
        let count = one_series.floats.len() + one_series.hists.len();
        if samples + count > 10_000 && i > start {
            chunks.push(&series[start..i]);
            (start, samples) = (i, 0);
        }
        samples += count;
    }
    if start < series.len() {
        chunks.push(&series[start..]);
    }
    for chunk in chunks {
        let req = pulsus_write::WriteRequest {
            timeseries: chunk.iter().map(Push::series).collect(),
            metadata: vec![],
        };
        let parsed = pulsus_write::parse_remote_write(&req, 0).expect("the body parses");
        let wait = writer
            .admit_flush(tenant, parsed, pulsus_write::PushHeaders::default())
            .expect("the queue has room");
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("the push settles")
            .expect("the landing block commits");
    }
}

impl H2 {
    /// Pushes `series` through the writer, at most 10,000 samples a request,
    /// each request required to commit.
    async fn push(&self, series: &[Push]) {
        push_via(&self.writer, &self.tenant, series).await;
    }

    /// The label cache, refreshed once after the pushes.
    async fn settle(&mut self) {
        let cache = Arc::new(LabelCache::new(
            ChClient::new(test_config(&self.db)).await.expect("connect"),
            cache_config(&self.db),
        ));
        cache.refresh().await.expect("refresh");
        assert!(cache.is_warm());
        self.cache = Some(cache);
    }

    fn comment(&self, side: &str) -> String {
        format!(
            "{}-{}-{}-{side}",
            self.db,
            self.run,
            self.seq.fetch_add(1, Ordering::Relaxed)
        )
    }

    async fn engine(
        &self,
        recent: bool,
        lookback_ms: Option<i64>,
        comment: &str,
        hook: Option<RecentEvalHook>,
        levels: Option<Arc<LevelSlot>>,
    ) -> MetricsEngine {
        let mut engine = MetricsEngine::new(
            ChClient::new(test_config(&self.db)).await.expect("connect"),
            Arc::clone(self.cache.as_ref().expect("settled")),
            self.config.clone(),
        )
        .with_query_log_comment(comment);
        if let Some(ms) = lookback_ms {
            engine = engine.with_lookback_ms(ms);
        }
        if recent {
            engine = engine.with_recent(Arc::clone(&self.route));
            if let Some(hook) = &self.check_hook {
                engine = engine.with_recent_check_hook(Arc::clone(hook));
            }
        }
        if let Some(hook) = hook {
            engine = engine.with_recent_eval_hook(hook);
        }
        if let Some(slot) = levels {
            engine = engine.with_rollup_levels(slot);
        }
        engine
    }

    /// One request's body, as `run_query` encodes it.
    async fn ask(
        engine: &MetricsEngine,
        tenant: &Tenant,
        query: &str,
        at_ms: i64,
        limit: Option<usize>,
    ) -> Body {
        let expr = pulsus_promql::parse(query).expect("parse");
        let params = MetricQueryParams {
            start_ms: at_ms,
            end_ms: at_ms,
            step_ms: 0,
            peer_view: None,
        };
        // As the handler does, for the memory route's warning line.
        engine.set_query_text(query);
        match engine.query(tenant, &expr, &params).await {
            Ok((result, annotations)) => {
                let shape = ResponseShape {
                    ordered: pulsus_promql::expr_is_sort_root(&expr),
                    limit,
                    stats_requested: false,
                };
                let res = query_response_annotated(result, None, at_ms, query, annotations, shape);
                Body {
                    ok: true,
                    bytes: axum::body::to_bytes(res.into_body(), usize::MAX)
                        .await
                        .expect("the body")
                        .to_vec(),
                }
            }
            Err(err) => Body {
                ok: false,
                bytes: format!("{err:?}").into_bytes(),
            },
        }
    }

    /// R then O for `query` at `at_ms`; asserts their bodies are identical and
    /// returns R's body and the outcomes R's request moved.
    async fn pair(
        &self,
        query: &str,
        at_ms: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> (Body, Vec<(&'static str, u64)>) {
        self.pair_as(&self.tenant, query, at_ms, lookback_ms, limit, expect)
            .await
    }

    /// [`H2::pair`] as `tenant`.
    async fn pair_as(
        &self,
        tenant: &Tenant,
        query: &str,
        at_ms: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> (Body, Vec<(&'static str, u64)>) {
        assert!(
            now_ms() - at_ms < 300_000,
            "{query}: the test set is older than 5 minutes, past what the store vouches for"
        );
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let before = outcomes(&self.route);
        let recent = Self::ask(
            &self.engine(true, lookback_ms, &rc, None, None).await,
            tenant,
            query,
            at_ms,
            limit,
        )
        .await;
        let after = outcomes(&self.route);
        let control = Self::ask(
            &self.engine(false, lookback_ms, &oc, None, None).await,
            tenant,
            query,
            at_ms,
            limit,
        )
        .await;
        assert!(recent.ok, "{query}: R failed: {}", recent.text());
        assert!(
            recent == control,
            "{query}: R and O differ\nR: {}\nO: {}",
            recent.text(),
            control.text()
        );
        self.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            recent: rc,
            control: oc,
            expect,
        });
        (recent, moved(&before, &after))
    }

    /// **served(q)**: identical bodies, `served` +1 and nothing else moved;
    /// the statement counts are checked by [`H2::check_statements`].
    async fn served(&self, query: &str, at_ms: i64, lookback_ms: Option<i64>) -> Body {
        self.served_limit(query, at_ms, lookback_ms, None, Expect::Served)
            .await
    }

    async fn served_limit(
        &self,
        query: &str,
        at_ms: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> Body {
        let observed = self.route.request_bytes().snapshot().count;
        let (body, moved) = self.pair(query, at_ms, lookback_ms, limit, expect).await;
        assert_eq!(moved, [("served", 1)], "{query}: the outcomes moved");
        assert_eq!(
            self.route.request_bytes().snapshot().count,
            observed + 1,
            "{query}: one request-bytes observation"
        );
        body
    }

    /// **served(q)** as `tenant`; R's body.
    async fn served_as(&self, tenant: &Tenant, query: &str, at_ms: i64) -> Body {
        let (body, moved) = self
            .pair_as(tenant, query, at_ms, LOOKBACK_15S, None, Expect::Served)
            .await;
        assert_eq!(moved, [("served", 1)], "{query}: the outcomes moved");
        body
    }

    /// **declined(q, outcome, n)**: identical bodies, `outcome` +1 and
    /// nothing else; `statements` each, `None` for O's own count.
    async fn declined(
        &self,
        query: &str,
        at_ms: i64,
        lookback_ms: Option<i64>,
        outcome: Outcome,
        statements: Option<u64>,
    ) {
        let expect = statements.map_or(Expect::DeclinedAsO, Expect::Declined);
        let (_, moved) = self.pair(query, at_ms, lookback_ms, None, expect).await;
        assert_eq!(moved, [(outcome.label(), 1)], "{query}: the outcomes moved");
    }

    /// **refused(q, limit)** (addendum r2): R answers `422 execution` with
    /// the memory-limit message and sends nothing; O, the database control,
    /// answers; `over_limit` +1 and nothing else moved. Returns the warnings
    /// R's request counted.
    async fn refused(&self, query: &str, at_ms: i64, lookback_ms: Option<i64>, limit: u64) -> u64 {
        let params = MetricQueryParams {
            start_ms: at_ms,
            end_ms: at_ms,
            step_ms: 0,
            peer_view: None,
        };
        self.refused_at(query, params, lookback_ms, limit).await
    }

    /// [`H2::refused`] for an instant or range request over `params`: a range
    /// request moves the range outcomes.
    async fn refused_at(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        limit: u64,
    ) -> u64 {
        let counts = |route: &RecentRoute| {
            if params.step_ms == 0 {
                outcomes(route)
            } else {
                range_outcomes(route)
            }
        };
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let before = counts(&self.route);
        let warned = self.route.warnings_total();
        let expr = pulsus_promql::parse(query).expect("parse");
        let engine = self.engine(true, lookback_ms, &rc, None, None).await;
        engine.set_query_text(query);
        let recent = engine.query(&self.tenant, &expr, &params).await;
        let after = counts(&self.route);
        let warnings = self.route.warnings_total() - warned;
        let Err(err) = recent else {
            panic!("{query}: R answered");
        };
        let res = axum::response::IntoResponse::into_response(super::error::ApiError::Read(err));
        let status = res.status();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("the body");
        assert_eq!(status.as_u16(), 422, "{query}: R's status");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
        assert_eq!(
            json,
            serde_json::json!({
                "status": "error",
                "errorType": "execution",
                "error": format!(
                    "query needs more than {limit} bytes of memory \
                     (PULSUS_RECENT_REQUEST_LIMIT_BYTES)"
                ),
            }),
            "{query}: R's body"
        );
        assert_eq!(
            moved(&before, &after),
            [("over_limit", 1)],
            "{query}: the outcomes moved"
        );
        let control = self
            .engine(false, lookback_ms, &oc, None, None)
            .await
            .query(&self.tenant, &expr, &params)
            .await;
        assert!(control.is_ok(), "{query}: O failed: {control:?}");
        self.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            recent: rc,
            control: oc,
            expect: Expect::Refused,
        });
        warnings
    }

    /// **failed(query, params)** (issue #917, b13): R and O both fail, and the client
    /// receives the same `4xx` and the same JSON body from each; `error` +1
    /// and nothing else moved; the statements are checked as `expect` says.
    /// Returns R's JSON body.
    async fn failed(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        expect: Expect,
    ) -> serde_json::Value {
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let expr = pulsus_promql::parse(query).expect("parse");
        let before = outcomes(&self.route);
        let engine = self.engine(true, lookback_ms, &rc, None, None).await;
        engine.set_query_text(query);
        let recent = engine.query(&self.tenant, &expr, &params).await;
        let after = outcomes(&self.route);
        let control = self
            .engine(false, lookback_ms, &oc, None, None)
            .await
            .query(&self.tenant, &expr, &params)
            .await;
        let as_client = |err: pulsus_read::ReadError| async move {
            let res =
                axum::response::IntoResponse::into_response(super::error::ApiError::Read(err));
            let status = res.status();
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .expect("the body");
            let json: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
            (status, json)
        };
        let Err(recent) = recent else {
            panic!("{query}: R answered");
        };
        let Err(control) = control else {
            panic!("{query}: O answered");
        };
        let (rs, rj) = as_client(recent).await;
        let (os, oj) = as_client(control).await;
        assert_eq!(rs, os, "{query}: R's status and O's");
        assert!(rs.is_client_error(), "{query}: R's status {rs}");
        assert_eq!(rj, oj, "{query}: R's body and O's");
        assert_eq!(rj["status"], "error", "{query}: R's body {rj}");
        assert_eq!(rj["errorType"], oj["errorType"], "{query}: the error type");
        assert_eq!(
            moved(&before, &after),
            [("error", 1)],
            "{query}: the outcomes moved"
        );
        self.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            recent: rc,
            control: oc,
            expect,
        });
        rj
    }

    /// The statements each comment sent, read once the query log stops
    /// changing.
    async fn statement_counts(&self, comments: &[String]) -> HashMap<String, u64> {
        let list = comments
            .iter()
            .map(|c| format!("'{c}'"))
            .collect::<Vec<_>>()
            .join(",");
        // A statement is one `(query_id, query_start_time_microseconds)`,
        // counted by its end in any terminal state; one started with no end
        // is reported after the log settles.
        let sql = format!(
            "SELECT concat(log_comment, ' ', toString(countIf(ended AND initial)), ' ', \
             toString(countIf(started AND NOT ended))) AS s FROM (SELECT log_comment, \
             max(type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')) \
             AS ended, max(type = 'QueryStart') AS started, max(is_initial_query) AS initial \
             FROM system.query_log WHERE log_comment IN ({list}) \
             GROUP BY log_comment, query_id, query_start_time_microseconds) GROUP BY log_comment"
        );
        let mut previous: Option<HashMap<String, u64>> = None;
        for _ in 0..30 {
            self.admin
                .execute(
                    "SYSTEM FLUSH LOGS",
                    &QuerySettings::new(),
                    Idempotency::Idempotent,
                )
                .await
                .expect("flush logs");
            let rows = self
                .admin
                .query_strings(&sql, &QuerySettings::new())
                .await
                .expect("the query log");
            let parsed: Vec<(String, u64, u64)> = rows
                .iter()
                .map(|row| {
                    let mut fields = row.rsplitn(3, ' ');
                    let open: u64 = fields
                        .next()
                        .and_then(|v| v.parse().ok())
                        .expect("an open count");
                    let count: u64 = fields.next().and_then(|v| v.parse().ok()).expect("a count");
                    (fields.next().expect("a comment").to_string(), count, open)
                })
                .collect();
            let now: HashMap<String, u64> =
                parsed.iter().map(|(c, n, _)| (c.clone(), *n)).collect();
            if previous.as_ref() == Some(&now) {
                let open: Vec<&(String, u64, u64)> = parsed.iter().filter(|p| p.2 > 0).collect();
                assert!(open.is_empty(), "statements started with no end: {open:?}");
                return now;
            }
            previous = Some(now);
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        panic!("the query log never settled for {}", self.db);
    }

    /// Every request's statement count against what its assertion says.
    async fn check_statements(&self) {
        let sent = self.sent.lock().expect("sent").clone();
        assert!(!sent.is_empty(), "no request was recorded");
        let comments: Vec<String> = sent
            .iter()
            .flat_map(|s| [s.recent.clone(), s.control.clone()])
            .collect();
        let counts = self.statement_counts(&comments).await;
        let count_of = |c: &str| counts.get(c).copied().unwrap_or(0);
        for request in &sent {
            let (recent, control) = (count_of(&request.recent), count_of(&request.control));
            match request.expect {
                Expect::Served => {
                    assert_eq!(recent, 0, "{}: R sent {recent} statements", request.query);
                    assert!(control >= 1, "{}: O sent none", request.query);
                }
                Expect::ServedAnyO => {
                    assert_eq!(recent, 0, "{}: R sent {recent} statements", request.query)
                }
                Expect::Declined(want) => {
                    assert_eq!(recent, want, "{}: R's statements", request.query);
                    assert_eq!(control, want, "{}: O's statements", request.query);
                }
                Expect::DeclinedAsO => {
                    assert_eq!(
                        recent, control,
                        "{}: R sent {recent}, O sent {control}",
                        request.query
                    );
                    assert!(control >= 1, "{}: O sent none", request.query);
                }
                Expect::ServedExactly(want) => {
                    assert_eq!(recent, 0, "{}: R sent {recent} statements", request.query);
                    assert_eq!(control, want, "{}: O's statements", request.query);
                }
                Expect::Refused => {
                    assert_eq!(recent, 0, "{}: R sent {recent} statements", request.query);
                    assert!(control >= 1, "{}: O sent none", request.query);
                }
            }
        }
    }

    async fn finish(self) {
        self.check_statements().await;
        self.writer.shutdown(Duration::from_secs(5)).await;
        pushed_rate_corpus::drop_database(&self.bootstrap, &self.db).await;
    }
}

/// The modifier queries of `live_metrics_answers.rs`'s
/// `offset_and_anchor_answer_the_instant_they_name`.
fn modifier_queries(at_ms: i64) -> Vec<String> {
    let at_s = (at_ms - 30_000) / 1000;
    vec![
        format!("max(anchor_probe @ {at_s})"),
        "max(anchor_probe offset 30s)".to_string(),
        format!("sum_over_time(anchor_probe[1s] @ {at_s})"),
        "sum_over_time(anchor_probe[1s] offset 30s)".to_string(),
        "max by (status) (http_requests_total offset 1m)".to_string(),
        "min by (status) (http_requests_total offset 1m)".to_string(),
        format!("max by (status) (http_requests_total @ {at_s})"),
        format!("min by (status) (http_requests_total @ {at_s})"),
    ]
}

/// **S0a**: the answer test set's differential and modifier queries, served
/// from memory; the name-regex fan-out declines.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0a_the_answer_set_is_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0A, 4, now_ms() - 3_600_000).await;
    rig.push(&distinct(from_answers(answers_corpus::fixture(at_ms))))
        .await;
    rig.settle().await;
    let mut queries = answers_corpus::differential_queries(at_ms);
    queries.extend(modifier_queries(at_ms));
    let mut served = 0;
    for query in &queries {
        if query.contains("__name__=~") {
            rig.declined(query, at_ms, None, Outcome::Resolution, None)
                .await;
        } else {
            rig.served(query, at_ms, None).await;
            served += 1;
        }
    }
    assert_eq!(served, queries.len() - 1, "one fan-out query declines");
    rig.finish().await;
}

/// The instant queries `live_metrics_pushed_rate.rs` sends at its
/// corpora: the issue's query, the 60 covered shapes, the float edges, the
/// histogram corpora and the sample edges.
fn rate_queries() -> Vec<String> {
    use pushed_rate_corpus::{
        CPU_METRIC, EDGE_METRIC, HIST_ONLY_METRIC, ISSUE_QUERY, MIXED_METRIC, SAMPLE_EDGE_METRIC,
    };
    let mut out = vec![ISSUE_QUERY.to_string()];
    for func in ["rate", "irate", "increase"] {
        for agg in ["sum", "avg", "count", "min", "max"] {
            for grouping in ["by (mode) ", "by (cpu) ", "without (cpu) ", ""] {
                out.push(format!("{agg} {grouping}({func}({CPU_METRIC}[5m]))"));
            }
        }
    }
    for func in ["increase", "rate"] {
        for agg in ["sum", "avg", "min", "max"] {
            out.push(format!("{agg}({func}({EDGE_METRIC}[5m]))"));
        }
    }
    for metric in [MIXED_METRIC, HIST_ONLY_METRIC] {
        for agg in ["sum", "avg", "max"] {
            out.push(format!("{agg}(rate({metric}[5m]))"));
        }
    }
    for func in ["rate", "increase", "irate"] {
        for agg in ["sum", "avg", "count", "min", "max"] {
            for grouping in ["", "by (grp) "] {
                out.push(format!(
                    "{agg} {grouping}({func}({SAMPLE_EDGE_METRIC}[5m]))"
                ));
            }
        }
    }
    out
}

/// **S0b**: the pushed rate aggregates' instant queries, served from
/// memory, each equal to what the pushed statement answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0b_the_rate_sets_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let from = at_ms - 900_000;
    let mut rig = h2(&promql_recent_dbs::S0B, 4, now_ms() - 3_600_000).await;
    let (edges, repeats) = pushed_rate_corpus::sample_edge_corpus(at_ms);
    let mut fx = pushed_rate_corpus::cpu_corpus(at_ms);
    fx.extend(pushed_rate_corpus::edge_corpus(at_ms));
    fx.extend(pushed_rate_corpus::histogram_corpora(at_ms));
    fx.extend(edges);
    let fx: Vec<Push> = distinct(from_seed(fx))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    rig.push(&fx).await;
    let repeats: Vec<Push> = from_seed(repeats)
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    rig.push(&repeats).await;
    rig.settle().await;
    let queries = rate_queries();
    assert_eq!(queries.len(), 1 + 60 + 8 + 6 + 30);
    for query in &queries {
        rig.served(query, at_ms, None).await;
    }
    rig.finish().await;
}

/// **S0c**: every multi-name query declines (`resolution`), leaving today's
/// answer and statement count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0c_the_multi_name_set_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let from = at_ms - 900_000;
    let mut rig = h2(&promql_recent_dbs::S0C, 4, now_ms() - 3_600_000).await;
    let fx: Vec<Push> = distinct(from_seed(multi_name_corpus::multi_name_corpus(at_ms)))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    rig.push(&fx).await;
    rig.settle().await;
    let mut queries: Vec<&str> = multi_name_corpus::QUERIES.to_vec();
    queries.extend([
        "min({__name__=~\"node_nan_.+\"})",
        "max({__name__=~\"node_nan_.+\"})",
        "sum(rate({__name__=~\"hmix_.+\"}[5m]))",
    ]);
    for query in queries {
        rig.declined(query, at_ms, None, Outcome::Resolution, None)
            .await;
    }
    rig.finish().await;
}

/// **S0d**: the twelve grouped combinations, served from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0d_the_grouped_set_is_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0D, 4, now_ms() - 3_600_000).await;
    rig.push(&distinct(from_grouped(grouped_corpus::wide_corpus(at_ms))))
        .await;
    rig.settle().await;
    for query in grouped_corpus::twelve_queries() {
        rig.served(&query, at_ms, None).await;
    }
    rig.finish().await;
}

/// **S0e**: E1-E30, served from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0e_the_thirty_shapes_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0E, 4, now_ms() - 3_600_000).await;
    rig.push(&c_s0(at_ms)).await;
    rig.settle().await;
    for query in THIRTY_SHAPES {
        if query == "absent(no_such_metric)" {
            rig.served_limit(query, at_ms, LOOKBACK_15S, None, Expect::ServedAnyO)
                .await;
        } else {
            rig.served(query, at_ms, LOOKBACK_15S).await;
        }
    }
    rig.finish().await;
}

/// The series a vector or matrix body holds.
fn series_in(body: &Body) -> usize {
    let json: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
    json["data"]["result"]
        .as_array()
        .expect("a result array")
        .len()
}

/// **S0f**: a cutting `limit` cuts the memory route's answer where it cuts
/// today's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0f_a_cutting_limit_cuts_the_same_series() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0F, 4, now_ms() - 3_600_000).await;
    rig.push(&c_s0(at_ms)).await;
    rig.settle().await;
    for (query, limit) in [
        ("sort_desc(m)", 3),
        ("m", 7),
        ("sum by (job) (rate(m[30s]))", 2),
        ("max by (status) (http_requests_total)", 1),
        ("topk(3, m)", 2),
        ("m[30s]", 5),
    ] {
        let body = rig
            .served_limit(query, at_ms, LOOKBACK_15S, Some(limit), Expect::Served)
            .await;
        assert_eq!(series_in(&body), limit, "{query}: the series kept");
        assert!(
            body.text().contains("results truncated due to limit"),
            "{query}: {}",
            body.text()
        );
    }
    rig.finish().await;
}

/// **S9b**: an uncertain insert in a selector's window declines the request
/// (`incomplete`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s9b_an_uncertain_insert_in_the_window_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S9B, 4, now_ms() - 3_600_000).await;
    let fx: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "m".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..=8)
                .map(|k| (at_ms - 40_000 + 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    rig.push(&fx).await;
    rig.settle().await;
    rig.store.uncertain(&[Committed {
        tenant: "",
        received_ms: now_ms(),
        fingerprint: pulsus_model::Fingerprint::from_raw(1),
        name_prefix: 0,
        unix_milli: at_ms - 5_000,
        value: Value::Float(1.0f64.to_bits()),
    }]);
    rig.declined("sum(m)", at_ms, LOOKBACK_15S, Outcome::Incomplete, Some(1))
        .await;
    rig.finish().await;
}

/// A hook that holds every evaluation at `Before` until released, and
/// records what it saw.
#[derive(Default)]
struct Gate {
    state: Mutex<GateState>,
    changed: Condvar,
}

#[derive(Default)]
struct GateState {
    released: bool,
    before: usize,
    after: Vec<bool>,
}

impl Gate {
    fn hook(self: &Arc<Self>) -> RecentEvalHook {
        let gate = Arc::clone(self);
        Arc::new(move |phase| {
            let mut state = gate.state.lock().expect("gate");
            match phase {
                EvalPhase::Before => {
                    state.before += 1;
                    gate.changed.notify_all();
                    while !state.released {
                        state = gate.changed.wait(state).expect("gate");
                    }
                }
                EvalPhase::After { cancelled } => {
                    state.after.push(cancelled);
                    gate.changed.notify_all();
                }
            }
        })
    }

    fn release(&self) {
        self.state.lock().expect("gate").released = true;
        self.changed.notify_all();
    }

    async fn wait_until(&self, what: &str, done: impl Fn(&GateState) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if done(&self.state.lock().expect("gate")) {
                return;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

async fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

const S1_QUERY: &str = "sum by (job) (rate(m[30s]))";

/// **S13c** (b5): with every slot taken, a fifth request waits for one,
/// moving no outcome while it waits, and is served once the held
/// evaluations return; all five are served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13c_a_request_with_no_slot_free_waits_and_is_served() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S13C, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let rig = Arc::new(rig);
    let gate = Arc::new(Gate::default());
    let before = outcomes(&rig.route);
    let request = |hook: Option<RecentEvalHook>| {
        let rig = Arc::clone(&rig);
        tokio::spawn(async move {
            let rc = rig.comment("r");
            let engine = rig.engine(true, LOOKBACK_15S, &rc, hook, None).await;
            (
                rc,
                H2::ask(&engine, &rig.tenant, S1_QUERY, at_ms, None).await,
            )
        })
    };
    let mut held: Vec<_> = (0..4).map(|_| request(Some(gate.hook()))).collect();
    wait_for("every slot taken", || rig.route.free_slots() == 0).await;
    gate.wait_until("four evaluations held", |s| s.before == 4)
        .await;
    let fifth = request(None);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (ended, waiting) = (fifth.is_finished(), moved(&before, &outcomes(&rig.route)));
    // Released before asserting, so a failure does not leave the held
    // evaluations blocking the runtime's shutdown.
    gate.release();
    assert!(!ended, "the fifth request ended while every slot was taken");
    assert_eq!(waiting, [], "no outcome moved while the fifth waits");
    held.push(fifth);
    let oc = rig.comment("o");
    let control = H2::ask(
        &rig.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.tenant,
        S1_QUERY,
        at_ms,
        None,
    )
    .await;
    for task in held {
        let (rc, recent) = tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("the request ended")
            .expect("the request");
        assert!(
            recent == control,
            "a request's answer\nR: {}\nO: {}",
            recent.text(),
            control.text()
        );
        rig.sent.lock().expect("sent").push(Sent {
            query: S1_QUERY.to_string(),
            recent: rc,
            control: oc.clone(),
            expect: Expect::Served,
        });
    }
    assert_eq!(
        moved(&before, &outcomes(&rig.route)),
        [("served", 5)],
        "all five served"
    );
    let rig = Arc::try_unwrap(rig).ok().expect("one owner");
    rig.finish().await;
}

/// **S13g** (b5): a window below the store's bound declines (`incomplete`)
/// before the request waits for a slot: on a route with no slot at all,
/// the request still ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13g_a_window_below_the_bound_declines_without_waiting() {
    skip_unless_live!();
    let at_ms = anchor();
    // The store vouches from its start plus 60 s, which is in the future.
    let mut rig = h2(&promql_recent_dbs::S13GB, 4, now_ms() - 30_000).await;
    let (warn, limit) = recent_defaults();
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        0,
        warn,
        limit,
        None,
    ));
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    tokio::time::timeout(
        Duration::from_secs(5),
        rig.declined(S1_QUERY, at_ms, LOOKBACK_15S, Outcome::Incomplete, Some(1)),
    )
    .await
    .expect("the request ended without a slot");
    rig.finish().await;
}

/// Issue #914 (M1): an explain-only request the memory route would take
/// is a `candidate`, and the verdict counts nothing and registers nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m1_explain_only_names_a_candidate_and_counts_nothing() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::XO1, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let engine = rig
        .engine(false, LOOKBACK_15S, &rig.comment("x"), None, None)
        .await
        .explain_only();
    let (outcomes_before, metrics_before) = (
        outcomes(&rig.route),
        rig.cache.as_ref().expect("settled").metrics(),
    );
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    let answer = engine
        .query_explain_only(
            &rig.tenant,
            &pulsus_promql::parse(S1_QUERY).expect("parse"),
            &params,
            Some(&rig.route),
            false,
        )
        .await
        .expect("explained");
    assert_eq!(answer.memory, pulsus_read::Memory::Candidate);
    assert_eq!(outcomes(&rig.route), outcomes_before, "no outcome counted");
    assert_eq!(
        rig.cache.as_ref().expect("settled").metrics(),
        metrics_before,
        "no label-cache counter moved"
    );
    // No request was sent to compare, so the statement check `finish` makes
    // does not apply.
    rig.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&rig.bootstrap, &rig.db).await;
}

/// Issue #914 (M2): an explain-only request a check sends to ClickHouse
/// names the check: a selector whose metric name only the database can
/// decide declines (`resolution`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn m2_explain_only_names_the_declining_check() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::XO2, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let engine = rig
        .engine(false, LOOKBACK_15S, &rig.comment("x"), None, None)
        .await
        .explain_only();
    let before = outcomes(&rig.route);
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    let answer = engine
        .query_explain_only(
            &rig.tenant,
            &pulsus_promql::parse(r#"count({__name__=~"m|never"})"#).expect("parse"),
            &params,
            Some(&rig.route),
            false,
        )
        .await
        .expect("explained");
    assert_eq!(
        answer.memory,
        pulsus_read::Memory::Declined(Outcome::Resolution)
    );
    assert_eq!(outcomes(&rig.route), before, "no outcome counted");
    rig.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&rig.bootstrap, &rig.db).await;
}

/// **S13h** (b5): a query that will decline without reading the label
/// cache, here a selector with no single metric name, declines before it
/// waits for a slot: with every slot taken it is answered by ClickHouse at
/// once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13h_a_query_for_clickhouse_does_not_wait_for_a_slot() {
    skip_unless_live!();
    answered_with_every_slot_taken(&promql_recent_dbs::S13H, r#"count({__name__=~"m|never"})"#)
        .await;
}

/// **S13i** (b5): a regex on an ordinary label that only the database can
/// decide declines before it waits for a slot, as S13h's name does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13i_a_storage_only_regex_does_not_wait_for_a_slot() {
    skip_unless_live!();
    answered_with_every_slot_taken(&promql_recent_dbs::S13I, r#"count(m{job=~"[j\\p{L}]0"})"#)
        .await;
}

/// With all four slots held by served evaluations, `query` declines
/// (`resolution`) and ClickHouse answers it within 5 s.
async fn answered_with_every_slot_taken(db: &pulsus_testkit::TestDb, query: &str) {
    let at_ms = anchor();
    let mut rig = h2(db, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let rig = Arc::new(rig);
    let gate = Arc::new(Gate::default());
    let held: Vec<_> = (0..4)
        .map(|_| {
            let (rig, hook) = (Arc::clone(&rig), gate.hook());
            tokio::spawn(async move {
                let rc = rig.comment("r");
                let engine = rig.engine(true, LOOKBACK_15S, &rc, Some(hook), None).await;
                (
                    rc,
                    H2::ask(&engine, &rig.tenant, S1_QUERY, at_ms, None).await,
                )
            })
        })
        .collect();
    wait_for("every slot taken", || rig.route.free_slots() == 0).await;
    gate.wait_until("four evaluations held", |s| s.before == 4)
        .await;
    // Run in its own task, so a failed assertion inside it is caught and
    // the held evaluations are released below either way.
    let asked = {
        let (rig, query) = (Arc::clone(&rig), query.to_string());
        tokio::spawn(async move {
            rig.declined(&query, at_ms, LOOKBACK_15S, Outcome::Resolution, None)
                .await
        })
    };
    let answered = tokio::time::timeout(Duration::from_secs(5), asked).await;
    // Released before asserting, so a failure does not leave the held
    // evaluations blocking the runtime's shutdown.
    gate.release();
    let oc = rig.comment("o");
    let control = H2::ask(
        &rig.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.tenant,
        S1_QUERY,
        at_ms,
        None,
    )
    .await;
    for task in held {
        let (rc, recent) = task.await.expect("the request");
        assert!(recent == control, "a held request's answer");
        rig.sent.lock().expect("sent").push(Sent {
            query: S1_QUERY.to_string(),
            recent: rc,
            control: oc.clone(),
            expect: Expect::Served,
        });
    }
    answered
        .unwrap_or_else(|_| panic!("{query}: answered while every slot was taken"))
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
    let rig = Arc::try_unwrap(rig).ok().expect("one owner");
    rig.finish().await;
}

/// **S13e**: a request dropped while its evaluation waits releases its slot
/// when the evaluation stops, the cancel reaching the evaluation's
/// checkpoint; nothing is counted for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13e_a_dropped_request_releases_its_slot() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S13E, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let rig = Arc::new(rig);
    let gate = Arc::new(Gate::default());
    let before = outcomes(&rig.route);
    let task = {
        let rig = Arc::clone(&rig);
        let hook = gate.hook();
        tokio::spawn(async move {
            let rc = rig.comment("r");
            let engine = rig.engine(true, LOOKBACK_15S, &rc, Some(hook), None).await;
            H2::ask(&engine, &rig.tenant, S1_QUERY, at_ms, None).await
        })
    };
    gate.wait_until("the evaluation held", |s| s.before == 1)
        .await;
    task.abort();
    let _ = task.await;
    assert_eq!(
        rig.route.free_slots(),
        3,
        "the held evaluation keeps its slot"
    );
    gate.release();
    wait_for("the slot back", || rig.route.free_slots() == 4).await;
    gate.wait_until("the evaluation stopped", |s| s.after == [true])
        .await;
    assert_eq!(
        moved(&before, &outcomes(&rig.route)),
        [],
        "nothing counted for a dropped request"
    );
    // One pair, so the statement check reads something.
    rig.served(S1_QUERY, at_ms, LOOKBACK_15S).await;
    let rig = Arc::try_unwrap(rig).ok().expect("one owner");
    rig.finish().await;
}

/// A series committed since the label cache's last pass is not in the
/// cache's list, so a memory answer would leave it out: the request
/// declines (`resolution`) until the next pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s17_a_series_newer_than_the_cache_pass_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S17, 4, now_ms() - 3_600_000).await;
    let series = f50(at_ms);
    rig.push(&series[1..2]).await;
    rig.settle().await;
    let query = "count(rate(m[30s]))";
    rig.served(query, at_ms, LOOKBACK_15S).await;
    rig.push(&series[2..3]).await;
    rig.declined(query, at_ms, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    rig.settle().await;
    rig.served(query, at_ms, LOOKBACK_15S).await;
    rig.finish().await;
}

/// The merged series' vector counts against the request limit: 513
/// one-sample series at a 256 KiB limit hold about 340 KB once merged,
/// so the request is refused before copying.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s18_the_merged_vector_counts_against_the_limit() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S18, 4, now_ms() - 3_600_000).await;
    let limit = 256 * 1024;
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        4,
        limit,
        limit,
        None,
    ));
    let samples: Vec<Push> = (0..513)
        .map(|i| Push {
            metric: "probe_load".into(),
            labels: lbl(&[
                ("pod", format!("app-{i}").as_str()),
                ("namespace", "production"),
                ("job", "node"),
                ("region", "west"),
            ]),
            floats: vec![(at_ms, 3.0_f64.to_bits())],
            ..Default::default()
        })
        .collect();
    rig.push(&samples).await;
    rig.settle().await;
    let warned = rig
        .refused("count(probe_load)", at_ms, LOOKBACK_15S, limit)
        .await;
    assert_eq!(warned, 1, "one warning");
    rig.finish().await;
}

/// A label cache pass that read its feed one commit behind lists the old
/// series only. A memory answer from that list would leave out the series
/// the store holds; the request declines (`resolution`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s19_a_pass_over_a_lagging_feed_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S19, 4, now_ms() - 3_600_000).await;
    let series = f50(at_ms);
    rig.push(&series[1..2]).await;
    let query = "count(rate(m[30s]))";
    // The feed the cache reads: a copy of the landing table taken now,
    // so it misses the next commit.
    rig.admin
        .execute(
            "CREATE TABLE lagging_feed ENGINE = Memory AS SELECT received_ms, kind, \
             fingerprint, org_id, metric_name, unix_milli, labels FROM metric_landing",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("the lagging feed");
    let mut cfg = cache_config(&rig.db);
    cfg.landing_table = "lagging_feed".into();
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&rig.db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    rig.cache = Some(Arc::clone(&cache));
    rig.served(query, at_ms, LOOKBACK_15S).await;
    rig.push(&series[2..3]).await;
    tokio::time::sleep(Duration::from_millis(2)).await;
    cache.refresh().await.expect("a pass over the lagging feed");
    rig.declined(query, at_ms, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    rig.finish().await;
}

/// **S20** (b7): a pass that commits while the route reads lists a series
/// the resolving snapshot did not: the route resolves and reads once more,
/// and the request is served with the new series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s20_a_pass_during_resolution_is_re_resolved() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S20, 4, now_ms() - 3_600_000).await;
    let series = f50(at_ms);
    rig.push(&series[1..2]).await;
    rig.settle().await;
    let query = "count(rate(m[30s]))";
    rig.served(query, at_ms, LOOKBACK_15S).await;
    rig.push(&series[2..3]).await;
    // On its first call the resolution hook starts a full pass; the check
    // hook, on its first call, waits for the pass to end.
    let cache = Arc::clone(rig.cache.as_ref().expect("settled"));
    let pass: Arc<Mutex<Option<std::sync::mpsc::Receiver<_>>>> = Arc::new(Mutex::new(None));
    let started = Arc::new(AtomicU64::new(0));
    let rt = tokio::runtime::Handle::current();
    let resolution_hook: Arc<dyn Fn() + Send + Sync> = {
        let (pass, started) = (Arc::clone(&pass), Arc::clone(&started));
        Arc::new(move || {
            if started.fetch_add(1, Ordering::Relaxed) > 0 {
                return;
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let cache = Arc::clone(&cache);
            rt.spawn(async move {
                let _ = tx.send(cache.refresh().await);
            });
            *pass.lock().expect("pass") = Some(rx);
        })
    };
    rig.check_hook = Some({
        let pass = Arc::clone(&pass);
        Arc::new(move || {
            if let Some(rx) = pass.lock().expect("pass").take() {
                rx.recv_timeout(Duration::from_secs(30))
                    .expect("the pass ended")
                    .expect("the pass succeeded");
            }
        })
    });
    let (rc, oc) = (rig.comment("r"), rig.comment("o"));
    let before = outcomes(&rig.route);
    let recent = H2::ask(
        &rig.engine(true, LOOKBACK_15S, &rc, None, None)
            .await
            .with_recent_resolution_hook(resolution_hook),
        &rig.tenant,
        query,
        at_ms,
        None,
    )
    .await;
    let after = outcomes(&rig.route);
    rig.check_hook = None;
    assert_eq!(started.load(Ordering::Relaxed), 2, "resolved twice");
    let control = H2::ask(
        &rig.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.tenant,
        query,
        at_ms,
        None,
    )
    .await;
    assert!(
        recent == control,
        "R and O differ\nR: {}\nO: {}",
        recent.text(),
        control.text()
    );
    assert_eq!(moved(&before, &after), [("served", 1)]);
    rig.sent.lock().expect("sent").push(Sent {
        query: query.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Served,
    });
    rig.finish().await;
}

// -- H2c: three servers in process (part 2) ---------------------------------

/// The listeners' limit: the default `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
fn peer_limit() -> u64 {
    recent_defaults().1
}

/// A server of H2c besides A: its store and writer, and its listener.
struct Node {
    db: String,
    store: Arc<PromqlStore>,
    writer: MetricWriter,
    peers: Arc<Peers>,
    addr: String,
    slots: Arc<tokio::sync::Semaphore>,
    hold: Option<Arc<tokio::sync::Notify>>,
    tls: Option<Arc<rustls::ServerConfig>>,
    server: tokio::task::JoinHandle<()>,
    /// Issue #917 stage 3: the read cache its listener answers cache calls
    /// from; empty by default, so every cache call is `404`.
    read_cache: Arc<std::sync::OnceLock<Arc<ReadCache>>>,
    /// Its listener's test probe: the samples calls waiting and held, and
    /// each call's expiry.
    probe: Arc<crate::peer_api::PeerProbe>,
}

impl Node {
    async fn new(db: &str, me: &str, cfg: PeerConfig, hold: bool) -> Self {
        let store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 256 << 20,
            started_ms: now_ms() - 3_600_000,
        }));
        let writer = MetricWriter::new_with_recent(
            Arc::new(ChClient::new(test_config(db)).await.expect("connect")),
            &pulsus_config::WriterConfig::default(),
            pulsus_model::ACTIVITY_BUCKET_MS,
            MetricWriterTables::metrics_default(),
            Arc::clone(&store),
        );
        let addr = cfg
            .config_peers
            .iter()
            .find(|(n, _)| n == me)
            .map(|(_, a)| a.clone())
            .expect("this node in the list");
        let peers = Peers::new(PeerConfig {
            me: me.to_string(),
            tls: None,
            ..cfg
        });
        let mut node = Node {
            db: db.to_string(),
            store,
            writer,
            peers,
            addr,
            slots: Arc::new(tokio::sync::Semaphore::new(16)),
            hold: hold.then(|| Arc::new(tokio::sync::Notify::new())),
            tls: None,
            server: tokio::spawn(async {}),
            read_cache: Arc::new(std::sync::OnceLock::new()),
            probe: Arc::default(),
        };
        node.serve(peer_limit()).await;
        node
    }

    /// A restart: a new store (started now) and writer take the old ones'
    /// place, and the listener is bound again on the same address.
    async fn restart(&mut self) {
        self.restart_at(now_ms()).await;
    }

    /// [`Node::restart`] with the new store started at `started_ms`.
    async fn restart_at(&mut self, started_ms: i64) {
        self.store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 256 << 20,
            started_ms,
        }));
        let writer = MetricWriter::new_with_recent(
            Arc::new(ChClient::new(test_config(&self.db)).await.expect("connect")),
            &pulsus_config::WriterConfig::default(),
            pulsus_model::ACTIVITY_BUCKET_MS,
            MetricWriterTables::metrics_default(),
            Arc::clone(&self.store),
        );
        std::mem::replace(&mut self.writer, writer)
            .shutdown(Duration::from_secs(5))
            .await;
        self.serve(peer_limit()).await;
    }

    /// (Re)binds the listener with `limit`.
    async fn serve(&mut self, limit: u64) {
        self.server.abort();
        let _ = (&mut self.server).await;
        let state = crate::peer_api::PeerState {
            store: Arc::clone(&self.store),
            peers: Arc::clone(&self.peers),
            slots: Arc::clone(&self.slots),
            limit,
            hold: self.hold.clone(),
            probe: Some(Arc::clone(&self.probe)),
            read_cache: Arc::clone(&self.read_cache),
            label_cache: Arc::new(std::sync::OnceLock::new()),
        };
        self.server = crate::peer_api::bind_and_serve(&self.addr, self.tls.clone(), state)
            .await
            .expect("the listener binds");
    }
}

/// A loopback address no listener holds now.
fn free_addr() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("an ephemeral port");
    let addr = listener.local_addr().expect("its address");
    format!("127.0.0.1:{}", addr.port())
}

/// What an H2c case changes.
#[derive(Default)]
struct Opts {
    /// C waits on its hold before answering samples.
    c_hold: bool,
    /// C's build, when not `test`.
    c_build: Option<&'static str>,
    /// The listeners' TLS, and A's client TLS.
    tls: Option<(Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>)>,
    /// R's peer clock.
    clock: Option<Arc<dyn PeerClock>>,
    /// Return before A's peers are ready.
    no_wait: bool,
}

/// **H2c**: A (the H2 harness, its route with peers), and B and C, each
/// with a store, a writer over the same database and a listener.
struct H2c {
    base: H2,
    b_node: Node,
    c_node: Node,
    peers: Arc<Peers>,
    pull: tokio::task::JoinHandle<()>,
}

fn peer_list(b_addr: &str, c_addr: &str) -> Vec<(String, String)> {
    vec![
        ("a".to_string(), "127.0.0.1:1".to_string()),
        ("b".to_string(), b_addr.to_string()),
        ("c".to_string(), c_addr.to_string()),
    ]
}

async fn h2c(db: &pulsus_testkit::TestDb, opts: Opts) -> H2c {
    let mut base = h2(db, 4, now_ms() - 3_600_000).await;
    let list = peer_list(&free_addr(), &free_addr());
    let cfg = |build: &str| PeerConfig::new("", list.clone(), None, build);
    let tls_server = opts.tls.as_ref().map(|(s, _)| Arc::clone(s));
    let mut b_node = Node::new(&base.db, "b", cfg("test"), false).await;
    let mut c_node = Node::new(
        &base.db,
        "c",
        cfg(opts.c_build.unwrap_or("test")),
        opts.c_hold,
    )
    .await;
    if tls_server.is_some() {
        b_node.tls = tls_server.clone();
        c_node.tls = tls_server;
        b_node.serve(peer_limit()).await;
        c_node.serve(peer_limit()).await;
    }
    let peers = Peers::new(PeerConfig {
        me: "a".to_string(),
        tls: opts.tls.as_ref().map(|(_, c)| Arc::clone(c)),
        ..cfg("test")
    });
    let pull = peers.spawn_pull();
    if !opts.no_wait {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !peers.view().fresh(now_ms()) {
            assert!(Instant::now() < deadline, "A's peers never became ready");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // The answer tests compare answers, not latency: by default R's peer
    // deadline is on a clock nothing advances, so a debug build's slow peer
    // answer never passes it. S7b passes its own clock and moves it.
    let clock = opts
        .clock
        .unwrap_or_else(|| ManualClock::new() as Arc<dyn PeerClock>);
    let (warn, limit) = recent_defaults();
    let route = RecentRoute::new(
        Arc::clone(&base.store),
        4,
        warn,
        limit,
        Some(Arc::clone(&peers)),
    )
    .with_clock(clock);
    base.route = Arc::new(route);
    H2c {
        base,
        b_node,
        c_node,
        peers,
        pull,
    }
}

impl H2c {
    fn writer(&self, index: usize) -> &MetricWriter {
        match index {
            0 => &self.base.writer,
            1 => &self.b_node.writer,
            _ => &self.c_node.writer,
        }
    }

    /// `push_to(index, series)`: every sample through writer `index` (0 A, 1 B,
    /// 2 C).
    async fn push_to(&self, index: usize, series: &[Push]) {
        push_via(self.writer(index), &self.base.tenant, series).await;
    }

    /// `push_spread(series)`: sample `sample_index` of series `i` (floats, then
    /// histograms, numbered together) through writer `(i + sample_index) % 3`.
    async fn push_spread(&self, series: &[Push]) {
        let mut parts: [Vec<Push>; 3] = Default::default();
        for (i, one_series) in series.iter().enumerate() {
            let mut split: [Push; 3] = std::array::from_fn(|_| Push {
                metric: one_series.metric.clone(),
                labels: one_series.labels.clone(),
                hist_exact: one_series.hist_exact,
                ..Default::default()
            });
            for (sample_index, float) in one_series.floats.iter().enumerate() {
                split[(i + sample_index) % 3].floats.push(*float);
            }
            for (j, stamp) in one_series.hists.iter().enumerate() {
                let index = (i + one_series.floats.len() + j) % 3;
                split[index].hists.push(*stamp);
                if let Some(count) = one_series.hist_counts.get(j) {
                    split[index].hist_counts.push(*count);
                }
            }
            for (index, part) in split.into_iter().enumerate() {
                if !part.floats.is_empty() || !part.hists.is_empty() {
                    parts[index].push(part);
                }
            }
        }
        for (index, part) in parts.iter().enumerate() {
            self.push_to(index, part).await;
        }
    }

    /// The fingerprints the label cache lists for `metric`, ascending.
    fn ids_of(&self, metric: &str) -> Vec<pulsus_model::Fingerprint> {
        let cache = self.base.cache.as_ref().expect("settled");
        let mut ids: Vec<_> = match cache.resolve_labelled(
            &self.base.tenant,
            metric,
            &[],
            pulsus_read::DataWindow {
                start_ms: now_ms() - 600_000,
                end_ms: now_ms(),
            },
        ) {
            pulsus_read::LabelledResolution::Series { pairs, .. } => {
                pairs.into_iter().map(|(fp, _)| fp).collect()
            }
            other => panic!("{metric}: not resolved: {other:?}"),
        };
        ids.sort_unstable();
        ids
    }

    /// The counts `store` reports for one read of `ids` of `metric` over
    /// `(lo, hi]`.
    fn counts_of(
        &self,
        store: &PromqlStore,
        metric: &str,
        ids: &[pulsus_model::Fingerprint],
        lo: i64,
        hi: i64,
    ) -> GatherCounts {
        let mut out = GatherCounts::default();
        let gathered = store.gather(
            self.base.tenant.as_str(),
            now_ms(),
            &[Read {
                ids,
                name_prefix: pulsus_model::series_name_prefix(metric),
                lo,
                hi,
            }],
            |counted| {
                out = counted.clone();
                false
            },
            |_, _| std::ops::ControlFlow::Continue(()),
            |_, _, _, _| std::ops::ControlFlow::Continue(()),
        );
        assert_eq!(gathered, Gathered::Declined, "the counts were read");
        out
    }

    async fn finish(mut self) {
        self.pull.abort();
        let _ = (&mut self.pull).await;
        for node in [&mut self.b_node, &mut self.c_node] {
            if let Some(hold) = &node.hold {
                hold.notify_waiters();
            }
            node.server.abort();
            let _ = (&mut node.server).await;
            node.writer.shutdown(Duration::from_secs(5)).await;
        }
        self.base.finish().await;
    }
}

/// **S0p (a)**: part 1's S0a over three servers, every series spread so
/// each server holds a third of its samples.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_a_the_answer_set_is_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0PA, Opts::default()).await;
    rig.push_spread(&distinct(from_answers(answers_corpus::fixture(at_ms))))
        .await;
    rig.base.settle().await;
    let mut queries = answers_corpus::differential_queries(at_ms);
    queries.extend(modifier_queries(at_ms));
    for query in &queries {
        if query.contains("__name__=~") {
            rig.base
                .declined(query, at_ms, None, Outcome::Resolution, None)
                .await;
        } else {
            rig.base.served(query, at_ms, None).await;
        }
    }
    rig.finish().await;
}

/// **S0p (b)**: part 1's S0b over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_b_the_rate_sets_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let from = at_ms - 900_000;
    let mut rig = h2c(&promql_recent_dbs::S0PB, Opts::default()).await;
    let (edges, repeats) = pushed_rate_corpus::sample_edge_corpus(at_ms);
    let mut fx = pushed_rate_corpus::cpu_corpus(at_ms);
    fx.extend(pushed_rate_corpus::edge_corpus(at_ms));
    fx.extend(pushed_rate_corpus::histogram_corpora(at_ms));
    fx.extend(edges);
    let fx: Vec<Push> = distinct(from_seed(fx))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    rig.push_spread(&fx).await;
    let repeats: Vec<Push> = from_seed(repeats)
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    rig.push_spread(&repeats).await;
    rig.base.settle().await;
    for query in &rate_queries() {
        rig.base.served(query, at_ms, None).await;
    }
    rig.finish().await;
}

/// **S0p (d)**: part 1's S0d over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_d_the_grouped_set_is_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0PD, Opts::default()).await;
    rig.push_spread(&distinct(from_grouped(grouped_corpus::wide_corpus(at_ms))))
        .await;
    rig.base.settle().await;
    for query in grouped_corpus::twelve_queries() {
        rig.base.served(&query, at_ms, None).await;
    }
    rig.finish().await;
}

/// **S0p (e)**: part 1's S0e over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_e_the_thirty_shapes_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0PE, Opts::default()).await;
    rig.push_spread(&c_s0(at_ms)).await;
    rig.base.settle().await;
    for query in THIRTY_SHAPES {
        if query == "absent(no_such_metric)" {
            rig.base
                .served_limit(query, at_ms, LOOKBACK_15S, None, Expect::ServedAnyO)
                .await;
        } else {
            rig.base.served(query, at_ms, LOOKBACK_15S).await;
        }
    }
    rig.finish().await;
}

/// **S0p (f)**: part 1's S0f over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_f_a_cutting_limit_cuts_the_same_series_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0PF, Opts::default()).await;
    rig.push_spread(&c_s0(at_ms)).await;
    rig.base.settle().await;
    for (query, limit) in [
        ("sort_desc(m)", 3),
        ("m", 7),
        ("sum by (job) (rate(m[30s]))", 2),
        ("max by (status) (http_requests_total)", 1),
        ("topk(3, m)", 2),
        ("m[30s]", 5),
    ] {
        let body = rig
            .base
            .served_limit(query, at_ms, LOOKBACK_15S, Some(limit), Expect::Served)
            .await;
        assert_eq!(series_in(&body), limit, "{query}: the series kept");
    }
    rig.finish().await;
}

/// Runs the paused runtime's tasks until `done`, never letting it idle,
/// so its clock does not move (wall time, up to 10 s).
async fn drive_until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// **S7b**: the route gives up on a peer exactly 200 ms after the send, on
/// its own clock: B's completed answer is discarded and the request goes
/// to ClickHouse.
#[test]
fn s7b_a_peer_past_the_deadline_declines_at_200_ms() {
    skip_unless_live!();
    let bg = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("a runtime");
    let clock = ManualClock::new();
    let at_ms = anchor();
    let mut rig = bg.block_on(async {
        let rig = h2c(
            &promql_recent_dbs::S7B,
            Opts {
                c_hold: true,
                clock: Some(Arc::clone(&clock) as Arc<dyn PeerClock>),
                ..Opts::default()
            },
        )
        .await;
        let bx: Vec<Push> = (0..4)
            .map(|i| Push {
                metric: "bx".to_string(),
                labels: lbl(&[("i", &i.to_string())]),
                floats: vec![(at_ms - 10_000, 7.0f64.to_bits())],
                ..Default::default()
            })
            .collect();
        rig.push_to(1, &bx).await;
        let series = f50(at_ms);
        let (even, odd): (Vec<_>, Vec<_>) = series
            .into_iter()
            .enumerate()
            .partition(|(i, _)| i % 2 == 0);
        let even: Vec<Push> = even.into_iter().map(|(_, p)| p).collect();
        let odd: Vec<Push> = odd.into_iter().map(|(_, p)| p).collect();
        rig.push_to(0, &even).await;
        rig.push_to(2, &odd).await;
        rig
    });
    bg.block_on(rig.base.settle());
    let query = "sum(m) + sum(bx)";
    let events: Arc<Mutex<Vec<(PeerEvent, std::time::Instant)>>> = Arc::default();
    let hook: Arc<dyn Fn(PeerEvent) + Send + Sync> = {
        let (clock, events) = (Arc::clone(&clock), Arc::clone(&events));
        Arc::new(move |e| events.lock().expect("events").push((e, clock.now())))
    };
    let (rc, oc) = (rig.base.comment("r"), rig.base.comment("o"));
    let engine = bg
        .block_on(rig.base.engine(true, LOOKBACK_15S, &rc, None, None))
        .with_recent_peer_hook(hook);
    let before = outcomes(&rig.base.route);
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&rig);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a paused runtime");
    let tenant = rig.base.tenant.clone();
    let recent = rt.block_on(async {
        let task = tokio::spawn(async move { H2::ask(&engine, &tenant, query, at_ms, None).await });
        drive_until("the send", || {
            events
                .lock()
                .expect("events")
                .iter()
                .any(|(e, _)| *e == PeerEvent::Sent)
        })
        .await;
        drive_until("B's answer", || b_ok(&rig) > b_before).await;
        let sent = events.lock().expect("events")[0].1;
        assert_eq!(
            clock.deadlines(),
            vec![sent + Duration::from_millis(200)],
            "one deadline, at exactly 200 ms"
        );
        clock.advance(Duration::from_millis(199));
        for _ in 0..200 {
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            !events
                .lock()
                .expect("events")
                .iter()
                .any(|(e, _)| *e == PeerEvent::Abandoned),
            "abandoned before 200 ms"
        );
        assert!(!task.is_finished(), "the request ended before 200 ms");
        clock.advance(Duration::from_millis(1));
        drive_until("the request", || task.is_finished()).await;
        assert!(
            events
                .lock()
                .expect("events")
                .iter()
                .any(|(e, _)| *e == PeerEvent::Abandoned),
            "abandoned at 200 ms"
        );
        task.await.expect("the request")
    });
    let after = outcomes(&rig.base.route);
    let control = bg.block_on(async {
        H2::ask(
            &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
            &rig.base.tenant,
            query,
            at_ms,
            None,
        )
        .await
    });
    assert!(
        recent == control,
        "R and O differ\nR: {}\nO: {}",
        recent.text(),
        control.text()
    );
    assert_eq!(moved(&before, &after), [("peers", 1)]);
    assert_eq!(b_ok(&rig), b_before + 1, "B's answer was recorded ok");
    assert_eq!(
        rig.peers
            .calls_total("c", Call::Samples, CallResult::Timeout),
        1,
        "C recorded as timed out"
    );
    rig.base.sent.lock().expect("sent").push(Sent {
        query: query.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::DeclinedAsO,
    });
    rig.base.check_hook = None;
    drop(rt);
    bg.block_on(rig.finish());
}

/// A check hook that counts its calls.
fn counting_hook() -> (Arc<AtomicU64>, Arc<dyn Fn() + Send + Sync>) {
    let calls = Arc::new(AtomicU64::new(0));
    let hook: Arc<dyn Fn() + Send + Sync> = {
        let calls = Arc::clone(&calls);
        Arc::new(move || {
            calls.fetch_add(1, Ordering::Relaxed);
        })
    };
    (calls, hook)
}

/// **S13b**: the caller counts each peer's answer as it decodes it; two
/// answers together past the limit are refused before its own store is
/// read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13b_two_answers_past_the_limit_are_refused_before_the_local_read() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S13B, Opts::default()).await;
    let pushes: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "w".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..120)
                .map(|k| (at_ms - 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    let (even, odd): (Vec<_>, Vec<_>) = pushes
        .into_iter()
        .enumerate()
        .partition(|(i, _)| i % 2 == 0);
    rig.push_to(1, &even.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    rig.push_to(2, &odd.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    rig.base.settle().await;
    let ids = rig.ids_of("w");
    assert_eq!(ids.len(), 10);
    let (lo, hi) = (at_ms - 600_000, at_ms);
    let cb = rig.counts_of(&rig.b_node.store, "w", &ids, lo, hi);
    let cc = rig.counts_of(&rig.c_node.store, "w", &ids, lo, hi);
    assert_eq!(
        (cb.floats.clone(), cc.floats.clone()),
        (vec![600], vec![600])
    );
    let (b_bytes, c_bytes) = (gather_bytes(&cb), gather_bytes(&cc));
    let limit = (b_bytes + c_bytes) * 9 / 10;
    let label_bytes = 10 * (std::mem::size_of::<(String, String)>() as u64 + 2 + 1);
    let merged_pred = 1_200 * std::mem::size_of::<pulsus_promql::Sample>() as u64
        + label_bytes
        + 16 * std::mem::size_of::<pulsus_promql::FetchedSeries>() as u64;
    assert!(
        b_bytes.max(c_bytes) <= limit,
        "one answer fits: {b_bytes}, {c_bytes} of {limit}"
    );
    assert!(
        merged_pred <= limit,
        "the merged prediction fits: {merged_pred} of {limit}"
    );
    rig.base.route = Arc::new(
        RecentRoute::new(
            Arc::clone(&rig.base.store),
            4,
            limit,
            limit,
            Some(Arc::clone(&rig.peers)),
        )
        .with_clock(ManualClock::new()),
    );
    let (calls, hook) = counting_hook();
    rig.base.check_hook = Some(hook);
    let served = |n: &Node, r| n.peers.served_total(r);
    let before = [
        served(&rig.b_node, ServedResult::Ok),
        served(&rig.c_node, ServedResult::Ok),
        served(&rig.b_node, ServedResult::OverLimit),
        served(&rig.c_node, ServedResult::OverLimit),
    ];
    let warned = rig
        .base
        .refused("sum(sum_over_time(w[10m]))", at_ms, LOOKBACK_15S, limit)
        .await;
    assert_eq!(warned, 1, "one warning");
    rig.base.check_hook = None;
    assert_eq!(
        [
            served(&rig.b_node, ServedResult::Ok),
            served(&rig.c_node, ServedResult::Ok),
            served(&rig.b_node, ServedResult::OverLimit),
            served(&rig.c_node, ServedResult::OverLimit),
        ],
        [before[0] + 1, before[1] + 1, before[2], before[3]],
        "both peers answered ok"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0, "the check hook ran");
    assert!(
        rig.base.route.held_peak() <= limit,
        "the caller held {} bytes of peer rows against a {limit}-byte limit",
        rig.base.route.held_peak()
    );
    rig.finish().await;
}

/// **S13g**: a peer refuses an answer past the caller's allowance, though
/// within its own limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13g_a_peer_refuses_past_the_callers_allowance() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S13G, Opts::default()).await;
    // Ten series of 120 samples each, all on B: their rows (38,400 bytes)
    // outweigh their labels and merged slots (about 3 KB), so half of B's
    // bytes is a limit A's own read passes and B's answer exceeds.
    let pushes: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "w".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..120)
                .map(|k| (at_ms - 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    rig.push_to(1, &pushes).await;
    rig.base.settle().await;
    let ids = rig.ids_of("w");
    let b_bytes =
        gather_bytes(&rig.counts_of(&rig.b_node.store, "w", &ids, at_ms - 600_000, at_ms));
    assert_eq!(b_bytes, 1_200 * 32, "B holds every sample of w");
    assert!(b_bytes < peer_limit(), "within B's own limit");
    rig.base.route = Arc::new(
        RecentRoute::new(
            Arc::clone(&rig.base.store),
            4,
            b_bytes / 2,
            b_bytes / 2,
            Some(Arc::clone(&rig.peers)),
        )
        .with_clock(ManualClock::new()),
    );
    let before = rig.b_node.peers.served_total(ServedResult::OverLimit);
    // B counted what A would hold, past A's threshold, and says so with
    // its refusal: one warning on A.
    let warned = rig
        .base
        .refused(
            "sum(sum_over_time(w[10m]))",
            at_ms,
            LOOKBACK_15S,
            b_bytes / 2,
        )
        .await;
    assert_eq!(warned, 1, "one warning");
    assert_eq!(
        rig.b_node.peers.served_total(ServedResult::OverLimit),
        before + 1,
        "B refused by the caller's allowance"
    );
    rig.finish().await;
}

/// **S13f**: a peer refuses an answer past its own limit, though within
/// the caller's allowance; the caller answers `422`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13f_a_peer_refuses_past_its_own_limit() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S13F, Opts::default()).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let ids = rig.ids_of("m");
    let cb = rig.counts_of(&rig.b_node.store, "m", &ids, at_ms - 30_000, at_ms);
    let b_bytes = gather_bytes(&cb);
    assert!(b_bytes > 0, "B holds samples of m");
    rig.b_node.serve(b_bytes / 2).await;
    let before = rig.b_node.peers.served_total(ServedResult::OverLimit);
    // A's own count stays far below its threshold: no warning.
    let warned = rig
        .base
        .refused(S1_QUERY, at_ms, LOOKBACK_15S, recent_defaults().1)
        .await;
    assert_eq!(warned, 0, "A never passed its threshold");
    assert_eq!(
        rig.b_node.peers.served_total(ServedResult::OverLimit),
        before + 1
    );
    rig.finish().await;
}

/// **S13d**: a peer with every answer slot taken refuses; the request goes
/// to ClickHouse, and is served once a slot is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13d_a_peer_with_no_slot_free_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S13D, Opts::default()).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let held = Arc::clone(&rig.b_node.slots)
        .acquire_many_owned(16)
        .await
        .expect("B's slots");
    let before = rig.b_node.peers.served_total(ServedResult::Busy);
    rig.base
        .declined(S1_QUERY, at_ms, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    assert_eq!(
        rig.b_node.peers.served_total(ServedResult::Busy),
        before + 1
    );
    drop(held);
    rig.base.served(S1_QUERY, at_ms, LOOKBACK_15S).await;
    rig.finish().await;
}

/// **S21**: a series a peer holds that the label cache does not list
/// declines (`resolution`) until a pass lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s21_a_peer_series_the_cache_does_not_list_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S21, Opts::default()).await;
    let cv = |i: u32| Push {
        metric: "cv".to_string(),
        labels: lbl(&[("i", &i.to_string())]),
        floats: (0..=8)
            .map(|k| (at_ms - 40_000 + 5_000 * k, (k as f64).to_bits()))
            .collect(),
        ..Default::default()
    };
    rig.push_spread(&[cv(0), cv(1)]).await;
    rig.base.settle().await;
    rig.push_to(1, &[cv(2)]).await;
    rig.base
        .declined("sum(cv)", at_ms, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    rig.base
        .cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("a pass");
    rig.base.served("sum(cv)", at_ms, LOOKBACK_15S).await;
    rig.finish().await;
}

/// **S22**: unrequested ids the selector's matchers exclude do not
/// decline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s22_unrequested_ids_the_matchers_exclude_are_served() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S22, Opts::default()).await;
    let mut nm = Vec::new();
    for mode in ["idle", "user"] {
        for cpu in 0..4 {
            nm.push(Push {
                metric: "nm".to_string(),
                labels: lbl(&[("mode", mode), ("cpu", &cpu.to_string())]),
                floats: (0..=8)
                    .map(|k| (at_ms - 40_000 + 5_000 * k, (k as f64).to_bits()))
                    .collect(),
                ..Default::default()
            });
        }
    }
    rig.push_spread(&nm).await;
    rig.base.settle().await;
    let cache = rig.base.cache.as_ref().expect("settled");
    let user: Vec<pulsus_model::Fingerprint> = match cache.resolve_labelled(
        &rig.base.tenant,
        "nm",
        &[pulsus_read::LabelMatcher {
            key: "mode".to_string(),
            op: pulsus_read::MatchOp::Neq,
            value: "idle".to_string(),
        }],
        pulsus_read::DataWindow {
            start_ms: at_ms - 60_000,
            end_ms: at_ms,
        },
    ) {
        pulsus_read::LabelledResolution::Series { pairs, .. } => {
            let mut ids: Vec<_> = pairs.into_iter().map(|(fp, _)| fp).collect();
            ids.sort_unstable();
            ids
        }
        other => panic!("not resolved: {other:?}"),
    };
    assert_eq!(user.len(), 4);
    let counts = rig.counts_of(&rig.b_node.store, "nm", &user, at_ms - 15_000, at_ms);
    assert!(
        counts.unrequested[0] >= 1,
        "B holds an idle series: {counts:?}"
    );
    rig.base
        .served("sum(nm{mode!=\"idle\"})", at_ms, LOOKBACK_15S)
        .await;
    rig.finish().await;
}

/// **S23**: a series a peer holds that a pass lists between the two
/// snapshots, and the selector selects, declines: the first snapshot did
/// not resolve it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s23_a_series_listed_between_the_snapshots_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S23, Opts::default()).await;
    let series_of = |i: u32| Push {
        metric: "m".to_string(),
        labels: lbl(&[("i", &i.to_string())]),
        floats: (0..=8)
            .map(|k| (at_ms - 40_000 + 5_000 * k, (k as f64).to_bits()))
            .collect(),
        ..Default::default()
    };
    rig.push_spread(&(0..10).map(series_of).collect::<Vec<_>>())
        .await;
    rig.base.settle().await;
    rig.push_to(1, &[series_of(10)]).await;
    let cache = Arc::clone(rig.base.cache.as_ref().expect("settled"));
    let tenant = rig.base.tenant.clone();
    let rt = tokio::runtime::Handle::current();
    let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
        let (tx, rx) = std::sync::mpsc::channel();
        let pass = Arc::clone(&cache);
        rt.spawn(async move {
            let _ = tx.send(pass.refresh().await);
        });
        rx.recv_timeout(Duration::from_secs(30))
            .expect("the pass ended")
            .expect("the pass succeeded");
        let listed = match cache.resolve_labelled(
            &tenant,
            "m",
            &[pulsus_read::LabelMatcher {
                key: "i".to_string(),
                op: pulsus_read::MatchOp::Eq,
                value: "10".to_string(),
            }],
            pulsus_read::DataWindow {
                start_ms: now_ms() - 60_000,
                end_ms: now_ms(),
            },
        ) {
            pulsus_read::LabelledResolution::Series { pairs, .. } => pairs.len(),
            _ => 0,
        };
        assert_eq!(listed, 1, "the pass lists m{{i=\"10\"}}");
    });
    rig.base.check_hook = Some(hook);
    rig.base
        .declined("count(m)", at_ms, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    rig.base.check_hook = None;
    let oc = rig.base.comment("o");
    let control = H2::ask(
        &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.base.tenant,
        "count(m)",
        at_ms,
        None,
    )
    .await;
    let json: serde_json::Value = serde_json::from_slice(&control.bytes).expect("a JSON body");
    assert_eq!(json["data"]["result"][0]["value"][1], "11", "O counts 11");
    rig.finish().await;
}

/// **S25b**: a peer reporting another build is not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s25b_a_peer_with_another_build_is_not_asked() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(
        &promql_recent_dbs::S25B,
        Opts {
            c_build: Some("other"),
            no_wait: true,
            ..Opts::default()
        },
    )
    .await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let summary_ok = |h: &H2c, p: &str| h.peers.calls_total(p, Call::Members, CallResult::Ok);
    let (b0, c0) = (summary_ok(&rig, "b"), summary_ok(&rig, "c"));
    wait_for("a summary from each peer", || {
        summary_ok(&rig, "b") > b0 && summary_ok(&rig, "c") > c0
    })
    .await;
    let c_samples = |rig: &H2c| {
        CallResult::ALL
            .iter()
            .map(|r| rig.peers.calls_total("c", Call::Samples, *r))
            .sum::<u64>()
    };
    let before = c_samples(&rig);
    rig.base
        .declined(S1_QUERY, at_ms, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    assert_eq!(c_samples(&rig), before, "C was not asked");
    rig.finish().await;
}

/// **S26**: the peer calls use TLS when the API does: served with the
/// listeners' CA trusted; with the public roots only, no peer is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s26_the_peer_calls_use_tls() {
    skip_unless_live!();
    let at_ms = anchor();
    let (server, pem) = crate::tls::test_server_config();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
        roots.add(cert.expect("a certificate")).expect("a root");
    }
    let mut rig = h2c(
        &promql_recent_dbs::S26,
        Opts {
            tls: Some((server, client_tls(Some(roots)))),
            ..Opts::default()
        },
    )
    .await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    rig.base.served(S1_QUERY, at_ms, LOOKBACK_15S).await;

    let public = Peers::new(PeerConfig::new(
        "a",
        peer_list(&rig.b_node.addr, &rig.c_node.addr),
        Some(client_tls(None)),
        "test",
    ));
    let pull = public.spawn_pull();
    wait_for("a failed summary", || {
        public.calls_total("b", Call::Members, CallResult::Error) >= 1
    })
    .await;
    assert_eq!(public.calls_total("b", Call::Members, CallResult::Ok), 0);
    let (warn, limit) = recent_defaults();
    rig.base.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.base.store),
        4,
        warn,
        limit,
        Some(Arc::clone(&public)),
    ));
    rig.base
        .declined(S1_QUERY, at_ms, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    pull.abort();
    rig.finish().await;
}

/// **S27**: the tenant crosses with the request: one id and stamp held
/// under two tenants answers each tenant its own value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s27_each_tenant_reads_its_own_samples_from_a_peer() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S27, Opts::default()).await;
    let tenant = |name: &'static str| {
        Tenant::from_header(Some(&axum::http::HeaderValue::from_static(name)), false)
            .expect("a tenant")
    };
    let (t1, t2) = (tenant("t1"), tenant("t2"));
    let tn = |value: f64| {
        vec![Push {
            metric: "tn".to_string(),
            labels: lbl(&[("i", "0")]),
            floats: vec![(at_ms - 10_000, value.to_bits())],
            ..Default::default()
        }]
    };
    push_via(&rig.b_node.writer, &t1, &tn(1.0)).await;
    push_via(&rig.b_node.writer, &t2, &tn(2.0)).await;
    push_via(&rig.base.writer, &t1, &f50(at_ms)).await;
    push_via(&rig.base.writer, &t2, &f50(at_ms)).await;
    rig.base.settle().await;
    let cache = rig.base.cache.as_ref().expect("settled");
    cache.refresh_tenant(&t1).await.expect("t1's pass");
    cache.refresh_tenant(&t2).await.expect("t2's pass");
    for (tenant, want) in [(&t1, "1"), (&t2, "2")] {
        let body = rig.base.served_as(tenant, "sum(tn)", at_ms).await;
        let json: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
        assert_eq!(json["data"]["result"][0]["value"][1], want, "{tenant:?}");
    }
    rig.finish().await;
}

/// The statement count reads every terminal state: a statement that ended
/// in an exception is one statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_statement_count_includes_a_failed_statement() {
    skip_unless_live!();
    let rig = h2(&promql_recent_dbs::STMT, 4, now_ms() - 3_600_000).await;
    let comment = rig.comment("failed");
    let failed = rig
        .admin
        .query_strings(
            "SELECT toString(throwIf(number = 0)) AS s FROM numbers(1)",
            &QuerySettings::new().set("log_comment", comment.as_str()),
        )
        .await;
    assert!(failed.is_err(), "the statement fails");
    let counts = rig.statement_counts(std::slice::from_ref(&comment)).await;
    assert_eq!(
        counts.get(&comment).copied(),
        Some(1),
        "one failed statement"
    );
    rig.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&rig.bootstrap, &rig.db).await;
}

/// **S28**: a server listing only itself, holding all 18,000 series of a
/// metric, answers one of them with no matcher evaluated per held series
/// while it holds the store's lock: the work under the lock is part 1's
/// coverage walk, a lookup per listed series. The commits made meanwhile
/// are timed and printed. Their milliseconds are not asserted: in a debug
/// build on a shared machine, part 1's own walk spans the same range.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s28_a_narrow_query_on_a_large_metric_does_not_hold_up_commits() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S28, 4, now_ms() - 3_600_000).await;
    let (warn, limit) = recent_defaults();
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        4,
        warn,
        limit,
        None,
    ));
    let wide: Vec<Push> = (0..18_000)
        .map(|i| Push {
            metric: "wide".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: vec![(at_ms - 10_000, 1.0f64.to_bits())],
            ..Default::default()
        })
        .collect();
    rig.push(&wide).await;
    rig.settle().await;
    let query = "wide{i=\"1\"}";
    rig.served(query, at_ms, LOOKBACK_15S).await;

    // Commits from another thread while the narrow query runs 25 times.
    let store = Arc::clone(&rig.store);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let committer = {
        let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut took = Vec::new();
            let mut row_id: u128 = 0;
            while !stop.load(Ordering::Relaxed) {
                row_id += 1;
                let row = Committed {
                    tenant: "s28-other",
                    received_ms: now_ms(),
                    fingerprint: pulsus_model::Fingerprint::from_raw(row_id),
                    name_prefix: 0,
                    unix_milli: now_ms(),
                    value: Value::Float(1.0f64.to_bits()),
                };
                let started = Instant::now();
                store.commit(&[row]);
                took.push(started.elapsed());
                std::thread::sleep(Duration::from_micros(200));
            }
            took
        })
    };
    let lookups_before = pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed);
    let before = pulsus_read::metrics::MATCHER_EVALUATIONS.load(Ordering::Relaxed);
    for _ in 0..25 {
        let rc = rig.comment("r");
        let recent = H2::ask(
            &rig.engine(true, LOOKBACK_15S, &rc, None, None).await,
            &rig.tenant,
            query,
            at_ms,
            None,
        )
        .await;
        assert!(recent.ok, "{}", recent.text());
    }
    let evaluated = pulsus_read::metrics::MATCHER_EVALUATIONS.load(Ordering::Relaxed) - before;
    let lookups = pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed) - lookups_before;
    stop.store(true, Ordering::Relaxed);
    let mut took = committer.join().expect("the committer");
    took.sort();
    let median = took[took.len() / 2];
    let worst = *took.last().expect("a commit");
    let held_up = took
        .iter()
        .filter(|d| **d > Duration::from_millis(10))
        .count();
    eprintln!(
        "s28: {} commits, median {median:?}, worst {worst:?}, {held_up} over 10 ms; \
         {evaluated} matcher evaluations",
        took.len()
    );
    assert_eq!(
        rig.route.outcome_total(Outcome::Served),
        26,
        "every narrow query served from memory"
    );
    assert_eq!(
        evaluated, 0,
        "matchers evaluated per held id while the query ran"
    );
    // Part 1's walk: one store lookup per listed series of the metric, no
    // more.
    assert!(
        lookups <= 25 * 18_000,
        "{lookups} store lookups for 25 queries over an 18,000-series listing"
    );
    // A query that asks for every series the store holds of the metric
    // walks nothing.
    let before = pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed);
    rig.served("count(wide)", at_ms, LOOKBACK_15S).await;
    assert_eq!(
        pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed) - before,
        0,
        "store lookups for a query that asked for every held series"
    );
    rig.finish().await;
}

/// **S28b**: on three servers each holding a third of a metric's series, a
/// query asking for every series makes no coverage lookup on A: its own
/// held series are all among the ids it asked for, which include the
/// other servers' series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s28b_a_query_over_a_split_metric_makes_no_coverage_lookup() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S28B, Opts::default()).await;
    let split: Vec<Push> = (0..6_000)
        .map(|i| Push {
            metric: "split".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: vec![(at_ms - 10_000, 1.0f64.to_bits())],
            ..Default::default()
        })
        .collect();
    for index in 0..3 {
        let part: Vec<Push> = split
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 3 == index)
            .map(|(_, p)| p.clone())
            .collect();
        rig.push_to(index, &part).await;
    }
    rig.base.settle().await;
    assert_eq!(rig.base.store.series(), 2_000, "A holds a third");
    let before = pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed);
    rig.base.served("count(split)", at_ms, LOOKBACK_15S).await;
    assert_eq!(
        pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed) - before,
        0,
        "coverage lookups on A for a query that asked for every series"
    );
    rig.finish().await;
}

/// **S29**: on a server listing only itself, a label-cache pass that lists
/// nothing new, committed between the selector's resolution and the read of
/// its memory, does not decline the request: with no other server read,
/// only a pass that renumbers the series makes the resolving listing stale.
/// (With other servers, any pass declines: S30.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s29_a_pass_with_nothing_new_mid_request_is_served() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S29, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let cache = Arc::clone(rig.cache.as_ref().expect("settled"));
    let tenant = rig.tenant.clone();
    let rt = tokio::runtime::Handle::current();
    let passes = Arc::new(AtomicU64::new(0));
    let hook: Arc<dyn Fn() + Send + Sync> = {
        let passes = Arc::clone(&passes);
        Arc::new(move || {
            let (tx, rx) = std::sync::mpsc::channel();
            let pass = Arc::clone(&cache);
            rt.spawn(async move {
                let _ = tx.send(pass.refresh().await);
            });
            rx.recv_timeout(Duration::from_secs(30))
                .expect("the pass ended")
                .expect("the pass succeeded");
            let (generation, _, _) = cache.header_for_test(&tenant);
            assert!(generation > 0, "the pass committed");
            passes.fetch_add(1, Ordering::Relaxed);
        })
    };
    rig.check_hook = Some(hook);
    rig.served(S1_QUERY, at_ms, LOOKBACK_15S).await;
    rig.check_hook = None;
    assert_eq!(passes.load(Ordering::Relaxed), 1, "one pass mid-request");
    rig.finish().await;
}

/// **S30** (b7): on a clustered request, B replies, then B commits a new
/// matching series, a label-cache pass lists it, A commits a newer sample,
/// and only then does C reply, with no sample. B's reply predates both
/// commits, so the request resolves again, reads A's memory again and asks
/// B and C again; before its second reply C commits a newer sample of the
/// new series. The request is served, and holds all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s30_a_pass_after_a_peer_replied_is_re_asked() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(
        &promql_recent_dbs::S30,
        Opts {
            c_hold: true,
            ..Opts::default()
        },
    )
    .await;
    let r5 = |instance: &str, at: i64, value: f64| Push {
        metric: "r5".to_string(),
        labels: lbl(&[("i", instance)]),
        floats: vec![(at, value.to_bits())],
        ..Default::default()
    };
    rig.push_to(0, &[r5("a", at_ms - 10_000, 1.0)]).await;
    rig.push_to(1, &[r5("b", at_ms - 10_000, 1.0)]).await;
    rig.base.settle().await;
    let query = "sum(r5)";
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&rig);
    let (rc, oc) = (rig.base.comment("r"), rig.base.comment("o"));
    let before = outcomes(&rig.base.route);
    let engine = rig.base.engine(true, LOOKBACK_15S, &rc, None, None).await;
    let tenant = rig.base.tenant.clone();
    let request = tokio::spawn(async move { H2::ask(&engine, &tenant, query, at_ms, None).await });
    wait_for("B's reply", || b_ok(&rig) > b_before).await;
    // B commits a new matching series; a pass lists it; A commits a newer
    // sample of its own series. Then C replies.
    rig.push_to(1, &[r5("b2", at_ms - 10_000, 10.0)]).await;
    rig.base
        .cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("a pass");
    rig.push_to(0, &[r5("a", at_ms - 5_000, 2.0)]).await;
    // C's first call, then its second: a held call waits for one permit.
    let c_ok = |h: &H2c| h.peers.calls_total("c", Call::Samples, CallResult::Ok);
    let c_before = c_ok(&rig);
    let hold = Arc::clone(rig.c_node.hold.as_ref().expect("C is held"));
    hold.notify_one();
    wait_for("C's first reply", || c_ok(&rig) > c_before).await;
    // C's first reply held no sample. C now commits a newer sample of
    // `b2`, which only its second reply can hold: the answer depends on
    // the retry asking C again.
    rig.push_to(2, &[r5("b2", at_ms - 5_000, 20.0)]).await;
    hold.notify_one();
    let recent = tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .expect("the request");
    let after = outcomes(&rig.base.route);
    let control = H2::ask(
        &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.base.tenant,
        query,
        at_ms,
        None,
    )
    .await;
    let json: serde_json::Value = serde_json::from_slice(&control.bytes).expect("a JSON body");
    assert_eq!(
        json["data"]["result"][0]["value"][1], "23",
        "the database holds 23"
    );
    assert!(
        recent == control,
        "R and O differ\nR: {}\nO: {}",
        recent.text(),
        control.text()
    );
    assert_eq!(moved(&before, &after), [("served", 1)]);
    assert_eq!(b_ok(&rig), b_before + 2, "B replied to both attempts");
    assert_eq!(c_ok(&rig), c_before + 2, "C replied to both attempts");
    rig.base.sent.lock().expect("sent").push(Sent {
        query: query.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Served,
    });
    rig.finish().await;
}

/// **S30b** (b7): the second attempt keeps the first attempt's deadline.
/// Attempt 1 is sent at `T0`; the pass lands after B replies, and C's first
/// reply comes 150 ms later. Attempt 2's deadline is `T0 + 200 ms`, and its
/// call to C carries the 50 ms left, as an expiry 50 ms after the wall
/// time of the send. C holds that call, and the request declines (`peers`)
/// at `T0 + 200 ms`, not before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s30b_the_second_attempt_keeps_the_first_deadline() {
    skip_unless_live!();
    let at_ms = anchor();
    let clock = ManualClock::new();
    let mut rig = h2c(
        &promql_recent_dbs::S30B,
        Opts {
            c_hold: true,
            clock: Some(Arc::clone(&clock) as Arc<dyn PeerClock>),
            ..Opts::default()
        },
    )
    .await;
    let r5 = |instance: &str, at: i64, value: f64| Push {
        metric: "r5".to_string(),
        labels: lbl(&[("i", instance)]),
        floats: vec![(at, value.to_bits())],
        ..Default::default()
    };
    rig.push_to(0, &[r5("a", at_ms - 10_000, 1.0)]).await;
    rig.push_to(1, &[r5("b", at_ms - 10_000, 1.0)]).await;
    rig.base.settle().await;
    let query = "sum(r5)";
    let sends: Arc<Mutex<Vec<std::time::Instant>>> = Arc::default();
    let hook: Arc<dyn Fn(PeerEvent) + Send + Sync> = {
        let (clock, sends) = (Arc::clone(&clock), Arc::clone(&sends));
        Arc::new(move |event| {
            if event == PeerEvent::Sent {
                sends.lock().expect("sends").push(clock.now());
            }
        })
    };
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let c_ok = |h: &H2c| h.peers.calls_total("c", Call::Samples, CallResult::Ok);
    let (b_before, c_before) = (b_ok(&rig), c_ok(&rig));
    let (rc, oc) = (rig.base.comment("r"), rig.base.comment("o"));
    let before = outcomes(&rig.base.route);
    let engine = rig
        .base
        .engine(true, LOOKBACK_15S, &rc, None, None)
        .await
        .with_recent_peer_hook(hook);
    let tenant = rig.base.tenant.clone();
    let request = tokio::spawn(async move { H2::ask(&engine, &tenant, query, at_ms, None).await });
    wait_for("B's first reply", || b_ok(&rig) > b_before).await;
    let t0 = sends.lock().expect("sends")[0];
    rig.push_to(1, &[r5("b2", at_ms - 10_000, 10.0)]).await;
    rig.base
        .cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("a pass");
    clock.advance(Duration::from_millis(150));
    let held = |h: &H2c| h.c_node.probe.held.load(Ordering::SeqCst);
    wait_for("C's first call held", || held(&rig) == 1).await;
    let w_a = now_ms();
    rig.c_node.hold.as_ref().expect("C is held").notify_one();
    wait_for("C's first reply", || c_ok(&rig) > c_before).await;
    wait_for("C's second call held", || held(&rig) == 2).await;
    let w_b = now_ms();
    assert_eq!(
        clock.deadlines().last().copied(),
        Some(t0 + Duration::from_millis(200)),
        "attempt 2's deadline is the first send's"
    );
    clock.advance(Duration::from_millis(49));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !request.is_finished(),
        "the request ended before T0 + 200 ms"
    );
    clock.advance(Duration::from_millis(1));
    let recent = tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .expect("the request");
    let after = outcomes(&rig.base.route);
    assert_eq!(moved(&before, &after), [("peers", 1)]);
    let expiries = rig.c_node.probe.expiries.lock().expect("the probe").clone();
    assert_eq!(expiries.len(), 2, "C's two calls: {expiries:?}");
    let h2 = expiries[1].expect("the second call's expiry");
    assert!(
        w_a + 50 <= h2 && h2 <= w_b + 50,
        "the second call's expiry {h2} is the 50 ms left after the send, \
         between {} and {}",
        w_a + 50,
        w_b + 50
    );
    let control = H2::ask(
        &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.base.tenant,
        query,
        at_ms,
        None,
    )
    .await;
    assert!(
        recent == control,
        "R and O differ\nR: {}\nO: {}",
        recent.text(),
        control.text()
    );
    rig.base.sent.lock().expect("sent").push(Sent {
        query: query.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::DeclinedAsO,
    });
    rig.finish().await;
}

/// **S30c** (b7): a request whose own deadline comes before the 200 ms of
/// its peer calls sends that deadline: every call a peer receives carries
/// an expiry no later than the request's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s30c_a_peer_call_carries_the_request_deadline_when_it_comes_first() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S30C, Opts::default()).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let (rc, oc) = (rig.base.comment("r"), rig.base.comment("o"));
    let before = outcomes(&rig.base.route);
    // An 80 ms API timeout, set when the request arrived.
    let expiry = now_ms() + 80;
    let recent = H2::ask(
        &rig.base
            .engine(true, LOOKBACK_15S, &rc, None, None)
            .await
            .with_request_expiry(expiry),
        &rig.base.tenant,
        S1_QUERY,
        at_ms,
        None,
    )
    .await;
    let after = outcomes(&rig.base.route);
    assert_eq!(moved(&before, &after), [("served", 1)]);
    for (name, node) in [("B", &rig.b_node), ("C", &rig.c_node)] {
        let got = node.probe.expiries.lock().expect("the probe").clone();
        assert_eq!(got.len(), 1, "{name}'s calls: {got:?}");
        let sent = got[0].expect("the call's expiry");
        assert!(
            sent <= expiry,
            "{name} was sent an expiry {} ms past the request's",
            sent - expiry
        );
    }
    let control = H2::ask(
        &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.base.tenant,
        S1_QUERY,
        at_ms,
        None,
    )
    .await;
    assert!(
        recent == control,
        "R and O differ\nR: {}\nO: {}",
        recent.text(),
        control.text()
    );
    rig.base.sent.lock().expect("sent").push(Sent {
        query: S1_QUERY.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Served,
    });
    rig.finish().await;
}

/// **S31**: A reads its own memory when it sends its peer calls, not after
/// they answer. A commits a newer sample after B has replied and while C
/// is still held: the answer holds A's sample as it was at the send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s31_the_asking_server_reads_its_own_memory_at_the_send() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(
        &promql_recent_dbs::S31,
        Opts {
            c_hold: true,
            ..Opts::default()
        },
    )
    .await;
    let r6 = |instance: &str, at: i64, value: f64| Push {
        metric: "r6".to_string(),
        labels: lbl(&[("i", instance)]),
        floats: vec![(at, value.to_bits())],
        ..Default::default()
    };
    rig.push_to(0, &[r6("a", at_ms - 10_000, 1.0)]).await;
    rig.push_to(1, &[r6("b", at_ms - 10_000, 1.0)]).await;
    rig.base.settle().await;
    let query = "sum(r6)";
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&rig);
    let before = outcomes(&rig.base.route);
    let rc = rig.base.comment("r");
    let engine = rig.base.engine(true, LOOKBACK_15S, &rc, None, None).await;
    let tenant = rig.base.tenant.clone();
    let request = tokio::spawn(async move { H2::ask(&engine, &tenant, query, at_ms, None).await });
    wait_for("B's reply", || b_ok(&rig) > b_before).await;
    // After the send and B's reply, before C's: A commits a newer sample.
    rig.push_to(0, &[r6("a", at_ms - 5_000, 5.0)]).await;
    rig.c_node.hold.as_ref().expect("C is held").notify_one();
    let recent = tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .expect("the request");
    assert_eq!(moved(&before, &outcomes(&rig.base.route)), [("served", 1)]);
    let json: serde_json::Value = serde_json::from_slice(&recent.bytes).expect("a JSON body");
    assert_eq!(
        json["data"]["result"][0]["value"][1],
        "2",
        "A's sample as it was when the calls were sent: {}",
        recent.text()
    );
    // The statement check: R sent none. Any further R request would ask C
    // again, which the hold pauses with no deadline on the test's clock, so
    // the database side is asked alone.
    let oc = rig.base.comment("o");
    let control = H2::ask(
        &rig.base.engine(false, LOOKBACK_15S, &oc, None, None).await,
        &rig.base.tenant,
        query,
        at_ms,
        None,
    )
    .await;
    assert!(control.ok, "{}", control.text());
    rig.base.sent.lock().expect("sent").push(Sent {
        query: query.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::ServedAnyO,
    });
    rig.finish().await;
}

// -- stage 2: range evaluations from memory ----------------------------------

/// The range outcome counts of a route, in [`Outcome::ALL`]'s order.
fn range_outcomes(route: &RecentRoute) -> [u64; Outcome::COUNT] {
    let mut out = [0; Outcome::COUNT];
    for (i, outcome) in Outcome::ALL.iter().enumerate() {
        out[i] = route.range_outcome_total(*outcome);
    }
    out
}

/// A range request over `(start, end]` at `step`, all in milliseconds.
fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms,
        end_ms,
        step_ms,
        peer_view: None,
    }
}

/// What a range pair installs beyond the defaults: R's evaluation and
/// resolution hooks, and both engines' whole request and level slot.
#[derive(Default, Clone)]
struct RangeOpts {
    eval_hook: Option<RecentEvalHook>,
    resolution_hook: Option<Arc<dyn Fn() + Send + Sync>>,
    request: Option<MetricQueryParams>,
    levels: Option<Arc<LevelSlot>>,
}

/// A range answer encoded as `run_range_query` encodes it.
async fn encode_range(
    result: pulsus_read::logql::exec::QueryResult,
    annotations: pulsus_promql::Annotations,
    query: &str,
    params: MetricQueryParams,
) -> Vec<u8> {
    let shape = ResponseShape {
        ordered: false,
        limit: None,
        stats_requested: false,
    };
    let res = query_response_annotated(result, None, params.end_ms, query, annotations, shape);
    axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .expect("the body")
        .to_vec()
}

impl H2 {
    /// One range request's body.
    async fn ask_range(
        engine: &MetricsEngine,
        tenant: &Tenant,
        query: &str,
        whole: Option<&MetricQueryParams>,
        params: MetricQueryParams,
    ) -> Body {
        let expr = pulsus_promql::parse(query).expect("parse");
        // As the handler does, for the memory route's warning line.
        engine.set_query_text(query);
        let got = match whole {
            Some(whole) => engine
                .query_whole(tenant, &expr, &engine.compile_whole(&expr, whole), &params)
                .await
                .map(|(r, a, _)| (r, a)),
            None => engine.query(tenant, &expr, &params).await,
        };
        match got {
            Ok((result, annotations)) => Body {
                ok: true,
                bytes: encode_range(result, annotations, query, params).await,
            },
            Err(err) => Body {
                ok: false,
                bytes: format!("{err:?}").into_bytes(),
            },
        }
    }

    /// R then O for the range request `query` over `params`; asserts their
    /// bodies are identical and returns R's body and the range outcomes R's
    /// request moved. The instant outcomes do not move.
    async fn pair_range(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        opts: RangeOpts,
        expect: Expect,
    ) -> (Body, Vec<(&'static str, u64)>) {
        assert!(
            now_ms() - params.end_ms < 180_000,
            "{query}: the request ends more than 3 minutes ago"
        );
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let (before, instants) = (range_outcomes(&self.route), outcomes(&self.route));
        let mut re = self
            .engine(
                true,
                lookback_ms,
                &rc,
                opts.eval_hook.clone(),
                opts.levels.clone(),
            )
            .await;
        if let Some(hook) = &opts.resolution_hook {
            re = re.with_recent_resolution_hook(Arc::clone(hook));
        }
        let recent = Self::ask_range(
            &re,
            &self.tenant,
            query,
            opts.request.as_ref(),
            params.clone(),
        )
        .await;
        let after = range_outcomes(&self.route);
        assert_eq!(
            outcomes(&self.route),
            instants,
            "{query}: a range request moved an instant outcome"
        );
        let control = Self::ask_range(
            &self
                .engine(false, lookback_ms, &oc, None, opts.levels)
                .await,
            &self.tenant,
            query,
            opts.request.as_ref(),
            params,
        )
        .await;
        assert!(recent.ok, "{query}: R failed: {}", recent.text());
        assert!(
            recent == control,
            "{query}: R and O differ\nR: {}\nO: {}",
            recent.text(),
            control.text()
        );
        self.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            recent: rc,
            control: oc,
            expect,
        });
        (recent, moved(&before, &after))
    }

    /// **served_range(q, n)**: identical bodies, the range `served` +1 and
    /// nothing else, one request-bytes observation; R 0 statements and O
    /// exactly `statements`.
    async fn served_range(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        opts: RangeOpts,
        statements: u64,
    ) -> Body {
        self.served_range_expect(
            query,
            params,
            lookback_ms,
            opts,
            Expect::ServedExactly(statements),
        )
        .await
    }

    /// [`H2::served_range`] with R's and O's statement counts as `expect`.
    async fn served_range_expect(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        opts: RangeOpts,
        expect: Expect,
    ) -> Body {
        let observed = self.route.request_bytes().snapshot().count;
        let (body, moved) = self
            .pair_range(query, params, lookback_ms, opts, expect)
            .await;
        assert_eq!(moved, [("served", 1)], "{query}: the range outcomes moved");
        assert_eq!(
            self.route.request_bytes().snapshot().count,
            observed + 1,
            "{query}: one request-bytes observation"
        );
        body
    }

    /// **declined_range(q, outcome, n)**: identical bodies, the range
    /// `outcome` +1 and nothing else; R and O exactly `statements` statements.
    async fn declined_range(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        opts: RangeOpts,
        outcome: Outcome,
        statements: u64,
    ) -> Body {
        let (body, moved) = self
            .pair_range(
                query,
                params,
                lookback_ms,
                opts,
                Expect::Declined(statements),
            )
            .await;
        assert_eq!(
            moved,
            [(outcome.label(), 1)],
            "{query}: the range outcomes moved"
        );
        body
    }
}

/// One request of an S0r list: the query, its lookback, what R does, and
/// O's statements.
struct RangeCase {
    query: String,
    lookback_ms: Option<i64>,
    /// `None` served; otherwise the outcome it declines with.
    declined: Option<Outcome>,
    /// O's statements; `None` leaves O's count unpinned (R sends none).
    statements: Option<u64>,
}

fn case(query: impl Into<String>, lookback_ms: Option<i64>, statements: u64) -> RangeCase {
    RangeCase {
        query: query.into(),
        lookback_ms,
        declined: None,
        statements: Some(statements),
    }
}

/// S0a's requests as range requests: the fan-out declines (`resolution`).
fn s0r_a_cases(at_ms: i64) -> Vec<RangeCase> {
    let mut queries = answers_corpus::differential_queries(at_ms);
    queries.extend(modifier_queries(at_ms));
    queries
        .into_iter()
        .map(|query| {
            if query.contains("__name__=~") {
                RangeCase {
                    declined: Some(Outcome::Resolution),
                    ..case(query, None, 1)
                }
            } else {
                case(query, None, 1)
            }
        })
        .collect()
}

/// S0b's requests. The issue's query reads two selectors and sends two
/// statements (`crates/pulsus-read/tests/query_log_gates.rs:8363`); a 5-minute rate over the
/// histogram-only and the mixed series sends two today.
fn s0r_b_cases() -> Vec<RangeCase> {
    use pushed_rate_corpus::{HIST_ONLY_METRIC, ISSUE_QUERY, MIXED_METRIC};
    rate_queries()
        .into_iter()
        .map(|query| {
            let two = query == ISSUE_QUERY
                || [MIXED_METRIC, HIST_ONLY_METRIC]
                    .iter()
                    .any(|m| query.contains(&format!("(rate({m}[5m]))")));
            case(query, None, if two { 2 } else { 1 })
        })
        .collect()
}

fn s0r_d_cases() -> Vec<RangeCase> {
    grouped_corpus::twelve_queries()
        .into_iter()
        .map(|q| case(q, None, 1))
        .collect()
}

/// E1-E29 (E30, a range vector, is refused by both routes), and a
/// subquery, which is served (b10). O's statements: none for E29; one
/// for E26 and E27, whose two listed reads are one statement (issue #904
/// part 4); one for every other but E24.
///
/// E24's count is left unpinned: today's ClickHouse path for
/// `histogram_quantile` over a `sum(rate(...))` of native histograms sends
/// two statements (a pushed rate read, then a raw sample read), a
/// two-statement path that predates the memory route. Only R's outcome
/// (`served`, no statement) is asserted for it.
fn s0r_e_cases() -> Vec<RangeCase> {
    let mut out: Vec<RangeCase> = THIRTY_SHAPES
        .iter()
        .filter(|q| **q != "m[30s]")
        .map(|query| match *query {
            "histogram_quantile(0.9, sum(rate(h[30s])))" => RangeCase {
                statements: None,
                ..case(*query, LOOKBACK_15S, 0)
            },
            "absent(no_such_metric)" => case(*query, LOOKBACK_15S, 0),
            "m * on (job) group_left (team) m_info" | "m_info * on (job) group_right (team) m" => {
                case(*query, LOOKBACK_15S, 1)
            }
            _ => case(*query, LOOKBACK_15S, 1),
        })
        .collect();
    out.push(case("max_over_time(sum(m)[30s:5s])", LOOKBACK_15S, 1));
    out
}

/// Every case of `cases` as a range `(at_ms − 120 s, at_ms]` at a 15 s
/// step.
async fn run_range_cases(rig: &H2, at_ms: i64, cases: &[RangeCase]) {
    let params = range(at_ms - 120_000, at_ms, 15_000);
    for one_case in cases {
        let opts = RangeOpts::default();
        match (one_case.declined, one_case.statements) {
            (None, Some(statements)) => {
                rig.served_range(
                    &one_case.query,
                    params.clone(),
                    one_case.lookback_ms,
                    opts,
                    statements,
                )
                .await;
            }
            (None, None) => {
                rig.served_range_expect(
                    &one_case.query,
                    params.clone(),
                    one_case.lookback_ms,
                    opts,
                    Expect::ServedAnyO,
                )
                .await;
            }
            (Some(outcome), statements) => {
                let statements = statements.expect("a declined case pins its statements");
                rig.declined_range(
                    &one_case.query,
                    params.clone(),
                    one_case.lookback_ms,
                    opts,
                    outcome,
                    statements,
                )
                .await;
            }
        }
    }
}

/// The S0b fixture, pushed by `push`.
fn s0b_fixture(at_ms: i64) -> (Vec<Push>, Vec<Push>) {
    let from = at_ms - 900_000;
    let (edges, repeats) = pushed_rate_corpus::sample_edge_corpus(at_ms);
    let mut fx = pushed_rate_corpus::cpu_corpus(at_ms);
    fx.extend(pushed_rate_corpus::edge_corpus(at_ms));
    fx.extend(pushed_rate_corpus::histogram_corpora(at_ms));
    fx.extend(edges);
    let fx: Vec<Push> = distinct(from_seed(fx))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    let repeats: Vec<Push> = from_seed(repeats)
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    (fx, repeats)
}

/// **S0r (a)**: S0a's requests as range requests, served from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0r_a_the_answer_set_ranges_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0RA, 4, now_ms() - 3_600_000).await;
    rig.push(&distinct(from_answers(answers_corpus::fixture(at_ms))))
        .await;
    rig.settle().await;
    run_range_cases(&rig, at_ms, &s0r_a_cases(at_ms)).await;
    rig.finish().await;
}

/// **S0r (b)**: S0b's requests as range requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0r_b_the_rate_set_ranges_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0RB, 4, now_ms() - 3_600_000).await;
    let (fx, repeats) = s0b_fixture(at_ms);
    rig.push(&fx).await;
    rig.push(&repeats).await;
    rig.settle().await;
    run_range_cases(&rig, at_ms, &s0r_b_cases()).await;
    rig.finish().await;
}

/// **S0r (d)**: S0d's requests as range requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0r_d_the_grouped_set_ranges_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0RD, 4, now_ms() - 3_600_000).await;
    rig.push(&distinct(from_grouped(grouped_corpus::wide_corpus(at_ms))))
        .await;
    rig.settle().await;
    run_range_cases(&rig, at_ms, &s0r_d_cases()).await;
    rig.finish().await;
}

/// **S0r (e)**: E1-E29 as range requests, and a subquery declines.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0r_e_the_thirty_shape_ranges_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S0RE, 4, now_ms() - 3_600_000).await;
    rig.push(&c_s0(at_ms)).await;
    rig.settle().await;
    run_range_cases(&rig, at_ms, &s0r_e_cases()).await;
    rig.finish().await;
}

/// **S0rp (a)**: S0r (a) over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0rp_a_the_answer_set_ranges_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0RPA, Opts::default()).await;
    rig.push_spread(&distinct(from_answers(answers_corpus::fixture(at_ms))))
        .await;
    rig.base.settle().await;
    run_range_cases(&rig.base, at_ms, &s0r_a_cases(at_ms)).await;
    rig.finish().await;
}

/// **S0rp (b)**: S0r (b) over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0rp_b_the_rate_set_ranges_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0RPB, Opts::default()).await;
    let (fx, repeats) = s0b_fixture(at_ms);
    rig.push_spread(&fx).await;
    rig.push_spread(&repeats).await;
    rig.base.settle().await;
    run_range_cases(&rig.base, at_ms, &s0r_b_cases()).await;
    rig.finish().await;
}

/// **S0rp (d)**: S0r (d) over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0rp_d_the_grouped_set_ranges_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0RPD, Opts::default()).await;
    rig.push_spread(&distinct(from_grouped(grouped_corpus::wide_corpus(at_ms))))
        .await;
    rig.base.settle().await;
    run_range_cases(&rig.base, at_ms, &s0r_d_cases()).await;
    rig.finish().await;
}

/// **S0rp (e)**: S0r (e) over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0rp_e_the_thirty_shape_ranges_are_served_across_servers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S0RPE, Opts::default()).await;
    rig.push_spread(&c_s0(at_ms)).await;
    rig.base.settle().await;
    run_range_cases(&rig.base, at_ms, &s0r_e_cases()).await;
    rig.finish().await;
}

/// F-60's `m` and `h_bucket` over the 60 minutes before `at_ms`, one sample
/// every 15 s.
fn f60(at_ms: i64) -> Vec<Push> {
    let stamps = |f: &dyn Fn(i64) -> f64| -> Vec<(i64, u64)> {
        (1..=240)
            .map(|k| (at_ms - 3_600_000 + 15_000 * k, f(k).to_bits()))
            .collect()
    };
    let mut out: Vec<Push> = (0..50)
        .map(|i| Push {
            metric: "m".to_string(),
            labels: lbl(&[
                ("job", format!("j{}", i % 5).as_str()),
                ("i", i.to_string().as_str()),
            ]),
            floats: stamps(&|k| (i + 1) as f64 * k as f64 * 0.1),
            ..Default::default()
        })
        .collect();
    for (le, scale) in [("0.1", 1.0), ("1", 3.0), ("+Inf", 4.0)] {
        for i in 0..4 {
            out.push(Push {
                metric: "h_bucket".to_string(),
                labels: lbl(&[("le", le), ("i", &i.to_string())]),
                floats: stamps(&|k| scale * k as f64),
                ..Default::default()
            });
        }
    }
    out
}

const S10_QUERY: &str = "sum by (job) (rate(m[1m]))";

/// **H2r**: H2c with a read cache for each side.
struct H2r {
    cluster: H2c,
    cache_r: Arc<ReadCache>,
    cache_o: Arc<ReadCache>,
    polls: Vec<tokio::task::JoinHandle<()>>,
}

/// One side of a [`H2r::cached_pair`].
struct CachedSide {
    body: Body,
    header: Header,
    through_ms: Option<i64>,
}

/// What a [`H2r::cached_pair`] saw.
struct Cached {
    recent: CachedSide,
    control: CachedSide,
    /// The range outcomes R's request moved.
    moved: Vec<(&'static str, u64)>,
}

async fn h2r(db: &pulsus_testkit::TestDb) -> H2r {
    let cluster = h2c(db, Opts::default()).await;
    let config = ReadCacheConfig {
        budget_bytes: 64 << 20,
        tenant_share_pct: 100,
        clustered: false,
    };
    let cache_r = Arc::new(ReadCache::new(config));
    let cache_o = Arc::new(ReadCache::new(config));
    let mut polls = Vec::new();
    for cache in [&cache_r, &cache_o] {
        polls.push(read_cache::spawn_poll_loop(
            Arc::clone(cache),
            ChClient::new(test_config(&cluster.base.db))
                .await
                .expect("connect"),
            cluster.base.db.clone(),
            None,
            Arc::new(LevelSlot::new()),
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    while !(cache_r.identity_fresh() && cache_o.identity_fresh()) {
        assert!(
            Instant::now() < deadline,
            "the read caches never read the identity"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    H2r {
        cluster,
        cache_r,
        cache_o,
        polls,
    }
}

impl H2r {
    /// One side's answer through its read cache, as `run_range_query`
    /// builds it.
    async fn answer(
        &self,
        cache: &ReadCache,
        engine: &MetricsEngine,
        query: &str,
        params: MetricQueryParams,
    ) -> CachedSide {
        let base = &self.cluster.base;
        let label_cache = base.cache.as_ref().expect("settled");
        let expr = pulsus_promql::parse(query).expect("parse");
        let whole = engine.compile_whole(&expr, &params);
        let req = RangeRequest {
            key: CacheKey::new(
                base.tenant.clone(),
                query,
                &params,
                engine.lookback_ms(),
                whole.resolution_ms(),
            )
            .with_levels_id(whole.levels_id()),
            query,
            params: params.clone(),
            facts: whole.facts().expect("the plan facts"),
            retention_floor_ms: Some(i64::MIN),
            sweep_time_ms: label_cache.sweep_time_ms(&base.tenant),
        };
        // The function `run_range_query` calls, imported by name: the source
        // check of its one production call site reads this file too.
        let answer = answer_range_on(cache, engine, &base.tenant, &expr, &whole, req)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        CachedSide {
            body: Body {
                ok: true,
                bytes: encode_range(answer.result, answer.annotations, query, params).await,
            },
            header: answer.header,
            through_ms: answer.through_ms,
        }
    }

    /// R through its read cache, then O through its own; the label cache
    /// is refreshed first. Asserts the bodies are identical; `expect` is
    /// the statement count checked at the end.
    async fn cached_pair(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
        expect: Expect,
    ) -> Cached {
        let base = &self.cluster.base;
        base.cache
            .as_ref()
            .expect("settled")
            .refresh()
            .await
            .expect("refresh");
        let (rc, oc) = (base.comment("r"), base.comment("o"));
        let before = range_outcomes(&base.route);
        let re = base.engine(true, lookback_ms, &rc, None, None).await;
        let recent = self.answer(&self.cache_r, &re, query, params.clone()).await;
        let after = range_outcomes(&base.route);
        let oe = base.engine(false, lookback_ms, &oc, None, None).await;
        let control = self.answer(&self.cache_o, &oe, query, params).await;
        assert!(
            recent.body == control.body,
            "{query}: R and O differ\nR: {}\nO: {}",
            recent.body.text(),
            control.body.text()
        );
        base.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            recent: rc,
            control: oc,
            expect,
        });
        Cached {
            recent,
            control,
            moved: moved(&before, &after),
        }
    }

    /// A first request, a miss on both sides: R declines (`incomplete`),
    /// and each side sends exactly one statement.
    async fn first(&self, query: &str, params: MetricQueryParams, lookback_ms: Option<i64>) {
        let seen = self
            .cached_pair(query, params, lookback_ms, Expect::Declined(1))
            .await;
        assert_eq!(
            (seen.recent.header, seen.control.header),
            (Header::Miss, Header::Miss),
            "{query}"
        );
        assert_eq!(
            seen.moved,
            [("incomplete", 1)],
            "{query}: the range outcomes"
        );
    }

    /// A refresh: a hit on both sides, R's tail served from memory with no
    /// statement, O's with exactly one. Returns what it saw.
    async fn refresh(
        &self,
        query: &str,
        params: MetricQueryParams,
        lookback_ms: Option<i64>,
    ) -> Cached {
        let seen = self
            .cached_pair(query, params, lookback_ms, Expect::ServedExactly(1))
            .await;
        assert_eq!(
            (seen.recent.header, seen.control.header),
            (Header::Hit, Header::Hit),
            "{query}"
        );
        assert_eq!(seen.moved, [("served", 1)], "{query}: the range outcomes");
        seen
    }

    async fn finish(mut self) {
        for poll in &mut self.polls {
            poll.abort();
            let _ = poll.await;
        }
        self.cluster.finish().await;
    }
}

/// **The S10 rig**: H2r with F-60 pushed, and S10's first request sent: a
/// miss on both sides, R declining (`incomplete`). Returns the rig and the
/// request.
async fn s10_rig(db: &pulsus_testkit::TestDb) -> (H2r, MetricQueryParams) {
    let mut rig = h2r(db).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    rig.cluster.push_spread(&f60(at_ms)).await;
    rig.cluster.base.settle().await;
    let params = range(at_ms - 3_600_000, at_ms, 15_000);
    rig.first(S10_QUERY, params.clone(), None).await;
    (rig, params)
}

/// **S10, S10b**: a read cache hit's tail is answered from every server's
/// memory with no statement, and the points it keeps are those ClickHouse
/// would give; then the tail of each other shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s10_a_read_cache_tail_is_served_from_memory() {
    skip_unless_live!();
    let (rig, params) = s10_rig(&promql_recent_dbs::S10).await;
    let second = rig.refresh(S10_QUERY, params.clone(), None).await;
    tokio::time::sleep(Duration::from_secs(60)).await;
    let params = range(
        params.start_ms + 60_000,
        params.end_ms + 60_000,
        params.step_ms,
    );
    let third = rig.refresh(S10_QUERY, params.clone(), None).await;
    assert_eq!(
        third.recent.through_ms, third.control.through_ms,
        "the points kept"
    );
    assert!(
        third.recent.through_ms > second.recent.through_ms,
        "the kept points grew: {:?} after {:?}",
        third.recent.through_ms,
        second.recent.through_ms
    );
    // S10b.
    for (query, lookback) in [
        ("m", LOOKBACK_15S),
        ("max by (job) (m)", LOOKBACK_15S),
        ("rate(m[5m])", None),
        ("count_over_time(m[1m])", None),
        ("sum(m offset 1m)", LOOKBACK_15S),
        ("m > 3", LOOKBACK_15S),
        (
            "histogram_quantile(0.9, sum by (le) (rate(h_bucket[1m])))",
            None,
        ),
    ] {
        rig.first(query, params.clone(), lookback).await;
        rig.refresh(query, params.clone(), lookback).await;
    }
    rig.finish().await;
}

/// **V2-7 (e)** (issue #989 step 2.2): a range miss through the read cache
/// answered from memory decides its plan's shape once: the handler's facts
/// are carried to the memory route. On a current-thread runtime, so the
/// count, kept per thread, sees both sites.
#[tokio::test(flavor = "current_thread")]
async fn v2_7e_a_miss_served_from_memory_decides_its_shape_once() {
    skip_unless_live!();
    let rig = h2r(&promql_recent_dbs::V27E).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    rig.cluster.push_spread(&f60(at_ms)).await;
    let mut rig = rig;
    rig.cluster.base.settle().await;
    rig.cluster
        .base
        .cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("refresh");
    let params = range(at_ms - 600_000, at_ms, 15_000);
    let rc = rig.cluster.base.comment("r");
    let engine = rig.cluster.base.engine(true, None, &rc, None, None).await;
    let before = range_outcomes(&rig.cluster.base.route);
    read_cache::shape_probe::reset();
    let recent = rig
        .answer(&rig.cache_r, &engine, S10_QUERY, params.clone())
        .await;
    let shapes = read_cache::shape_probe::calls();
    let after = range_outcomes(&rig.cluster.base.route);
    // O: the same request through its own cache, from ClickHouse; the rig
    // checks R sent no statement and O at least one.
    let oc = rig.cluster.base.comment("o");
    let oe = rig.cluster.base.engine(false, None, &oc, None, None).await;
    let control = rig.answer(&rig.cache_o, &oe, S10_QUERY, params).await;
    rig.cluster.base.sent.lock().expect("sent").push(Sent {
        query: S10_QUERY.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Served,
    });
    assert_eq!(recent.header, Header::Miss, "a miss");
    assert!(recent.body == control.body, "R and O differ");
    assert_eq!(
        moved(&before, &after),
        [("served", 1)],
        "served from memory"
    );
    assert_eq!(shapes, 1, "shape decisions");
    rig.finish().await;
}

/// **S7r**: a server down within its 5 s: the tail's peer call fails, the
/// evaluation declines (`peers`) and ClickHouse answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s7r_a_peer_down_sends_the_tail_to_clickhouse() {
    skip_unless_live!();
    let (mut rig, params) = s10_rig(&promql_recent_dbs::S7R).await;
    let errors = || {
        rig.cluster
            .peers
            .calls_total("c", Call::Samples, CallResult::Error)
    };
    let before = errors();
    rig.cluster.c_node.server.abort();
    let _ = std::mem::replace(&mut rig.cluster.c_node.server, tokio::spawn(async {})).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let seen = rig
        .cached_pair(S10_QUERY, params, None, Expect::Declined(1))
        .await;
    assert_eq!(
        (seen.recent.header, seen.control.header),
        (Header::Hit, Header::Hit)
    );
    assert_eq!(seen.moved, [("peers", 1)], "the range outcomes");
    assert_eq!(errors(), before + 1, "one failed samples call to C");
    rig.finish().await;
}

/// **S8r**: a restarted server cannot vouch for the tail's window: its
/// answer is incomplete, and ClickHouse answers the tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s8r_a_restarted_peer_sends_the_tail_to_clickhouse() {
    skip_unless_live!();
    let (mut rig, params) = s10_rig(&promql_recent_dbs::S8R).await;
    rig.cluster.b_node.restart().await;
    let seen = rig
        .cached_pair(S10_QUERY, params, None, Expect::Declined(1))
        .await;
    assert_eq!(
        (seen.recent.header, seen.control.header),
        (Header::Hit, Header::Hit)
    );
    assert_eq!(seen.moved, [("incomplete", 1)], "the range outcomes");
    rig.finish().await;
}

/// **S12r**: a tail whose whole request selects a rollup level declines
/// (`rollup`), though its own span would not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s12r_a_tail_of_a_level_request_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S12R, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let levels = Arc::new(LevelSlot::new());
    levels.set(Levels {
        levels: vec![Level {
            res_ms: 60_000,
            table: "metric_samples_60s".into(),
            from_ms: 600_000,
        }],
        shards: 1,
        counter_buckets: 5,
    });
    let opts = RangeOpts {
        request: Some(range(at_ms - 1_200_000, at_ms, 15_000)),
        levels: Some(levels),
        ..RangeOpts::default()
    };
    rig.declined_range(
        "sum(rate(m[1m]))",
        range(at_ms - 120_000, at_ms, 15_000),
        None,
        opts,
        Outcome::Rollup,
        1,
    )
    .await;
    rig.finish().await;
}

/// Issue #917: the memory route's warning events, each event's fields by
/// name, captured from the futures run with [`warning_capture`]'s
/// dispatch.
#[derive(Clone, Default)]
struct WarningEvents(Arc<Mutex<Vec<std::collections::BTreeMap<String, String>>>>);

/// One event's fields.
#[derive(Default)]
struct EventFields(std::collections::BTreeMap<String, String>);

impl tracing::field::Visit for EventFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().to_string(), value.to_string());
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarningEvents {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = EventFields::default();
        event.record(&mut fields);
        fields
            .0
            .insert("level".to_string(), event.metadata().level().to_string());
        if fields.0.get("message").map(String::as_str)
            == Some("memory request past the warning threshold")
        {
            self.0.lock().expect("events").push(fields.0);
        }
    }
}

/// A dispatch that records the memory route's warning events.
fn warning_capture() -> (WarningEvents, tracing::Dispatch) {
    use tracing_subscriber::layer::SubscriberExt;
    let events = WarningEvents::default();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(events.clone()));
    (events, dispatch)
}

/// The one warning event recorded: its fields, asserted to name the
/// tenant, the query and the step, a crossing past `warn`, a peak at least
/// the crossing, and `outcome`. Returns the crossing and the peak.
fn one_warning(
    events: &WarningEvents,
    tenant: &Tenant,
    query: &str,
    step_ms: i64,
    warn: u64,
    outcome: &str,
) -> (u64, u64) {
    let got = events.0.lock().expect("events").clone();
    assert_eq!(got.len(), 1, "{query}: one warning event: {got:?}");
    let fields = &got[0];
    assert_eq!(
        fields.get("level").map(String::as_str),
        Some("WARN"),
        "level"
    );
    assert_eq!(
        fields.get("tenant").map(String::as_str),
        Some(tenant.as_str()),
        "tenant"
    );
    assert_eq!(
        fields.get("query").map(String::as_str),
        Some(query),
        "query"
    );
    assert_eq!(fields.get("step_ms"), Some(&step_ms.to_string()), "step");
    assert_eq!(
        fields.get("outcome").map(String::as_str),
        Some(outcome),
        "outcome"
    );
    let num = |name: &str| -> u64 {
        fields
            .get(name)
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("{name} in {fields:?}"))
    };
    let (crossed, peak) = (num("held_at_crossing"), num("peak_bytes"));
    assert!(crossed > warn, "crossed at {crossed}, threshold {warn}");
    assert!(peak >= crossed, "peak {peak} below the crossing {crossed}");
    (crossed, peak)
}

/// **S13r** (addendum r2): a range evaluation whose first step passes the
/// warning threshold carries on and is served from memory, with one
/// warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13r_a_range_evaluation_past_the_threshold_is_served() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S13R, 4, now_ms() - 3_600_000).await;
    let (_, limit) = recent_defaults();
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        4,
        65_536,
        limit,
        None,
    ));
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let query = format!(
        "label_replace(m, \"pad\", \"{}\", \"\", \"\")",
        "x".repeat(4_000)
    );
    let warned = rig.route.warnings_total();
    let (events, dispatch) = warning_capture();
    tracing::instrument::WithSubscriber::with_subscriber(
        rig.served_range(
            &query,
            range(at_ms - 30_000, at_ms, 1_000),
            LOOKBACK_15S,
            RangeOpts::default(),
            1,
        ),
        dispatch,
    )
    .await;
    assert_eq!(rig.route.warnings_total(), warned + 1, "one warning");
    one_warning(&events, &rig.tenant, &query, 1_000, 65_536, "served");
    assert_eq!(rig.route.last_bound().1, 31, "every step charged");
    rig.finish().await;
}

/// **S13r, last step** (addendum r2): a crossing of the warning threshold
/// on the last step is served: `m` over 17 steps is served at the default
/// settings, then asked again with the threshold one byte below what that
/// evaluation held, so only the last step's charge passes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13r_a_crossing_on_the_last_step_is_served() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S13RL, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let params = range(at_ms - 16_000, at_ms, 1_000);
    rig.served_range("m", params.clone(), LOOKBACK_15S, RangeOpts::default(), 1)
        .await;
    let (held, charges) = rig.route.last_bound();
    assert_eq!(charges, 17, "seventeen steps charged");
    let (_, limit) = recent_defaults();
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        4,
        held - 1,
        limit,
        None,
    ));
    let (events, dispatch) = warning_capture();
    tracing::instrument::WithSubscriber::with_subscriber(
        rig.served_range("m", params, LOOKBACK_15S, RangeOpts::default(), 1),
        dispatch,
    )
    .await;
    assert_eq!(rig.route.warnings_total(), 1, "one warning");
    let (crossed, _) = one_warning(&events, &rig.tenant, "m", 1_000, held - 1, "served");
    assert_eq!(crossed, held, "the crossing is the last step's count");
    assert_eq!(
        rig.route.last_bound(),
        (held, 17),
        "every step evaluated, the last one past the threshold"
    );
    rig.finish().await;
}

/// **T-R1** (addendum r1, kept by r2): `sum by (instance)` over 6,000
/// instances spread over three servers, a range of 21 steps, is served
/// from memory at the default settings, with no warning. It used to pass a
/// 32 MiB limit on the series-first route and go to the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_sum_over_6000_instances_is_served_from_memory() {
    skip_unless_live!();
    let mut rig = h2c(&promql_recent_dbs::TR1, Opts::default()).await;
    let at_ms = now_ms() - 1_000;
    for peer in 0..3 {
        let rows: Vec<Push> = (peer..6_000)
            .step_by(3)
            .map(|i| Push {
                metric: "m".into(),
                labels: vec![("instance".into(), i.to_string())],
                floats: (0..30)
                    .map(|k| (at_ms - (29 - k) * 15_000, (k as f64).to_bits()))
                    .collect(),
                ..Default::default()
            })
            .collect();
        rig.push_to(peer, &rows).await;
    }
    rig.base.settle().await;
    let warned = rig.base.route.warnings_total();
    let (_, moved) = rig
        .base
        .pair_range(
            "sum by (instance) (rate(m[5m]))",
            range(at_ms - 300_000, at_ms, 15_000),
            LOOKBACK_15S,
            RangeOpts::default(),
            Expect::ServedExactly(1),
        )
        .await;
    assert_eq!(moved, [("served", 1)], "the range outcomes moved");
    assert_eq!(rig.base.route.warnings_total(), warned, "no warning");
    rig.finish().await;
}

/// **S13r, refused** (review round 2): a range evaluation stopped by the
/// limit is answered `422` with no statement, not sent to the database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13r_a_range_evaluation_past_the_limit_is_refused() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S13RX, 4, now_ms() - 3_600_000).await;
    rig.route = Arc::new(RecentRoute::new(
        Arc::clone(&rig.store),
        4,
        65_536,
        65_536,
        None,
    ));
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let query = format!(
        "label_replace(m, \"pad\", \"{}\", \"\", \"\")",
        "x".repeat(4_000)
    );
    let warned = rig
        .refused_at(
            &query,
            range(at_ms - 30_000, at_ms, 1_000),
            LOOKBACK_15S,
            65_536,
        )
        .await;
    assert_eq!(warned, 1, "one warning");
    rig.finish().await;
}

/// **Review round 2**: with every slot of the compiled-regex table taken,
/// a new pattern is compiled for the request without being kept, and the
/// query is answered from memory: a one-slot table, two patterns, each
/// served with no statement, as the database answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_regex_table_still_answers_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::RXFULL, Opts::default()).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let cache = Arc::new(
        LabelCache::new(
            ChClient::new(test_config(&rig.base.db))
                .await
                .expect("connect"),
            cache_config(&rig.base.db),
        )
        .with_regex_capacity(1),
    );
    cache.refresh().await.expect("refresh");
    rig.base.cache = Some(cache);
    for query in [r#"sum(m{job=~"j[01]"})"#, r#"sum(m{job=~"j[12]"})"#] {
        let (_, moved) = rig
            .base
            .pair(query, at_ms, LOOKBACK_15S, None, Expect::ServedExactly(1))
            .await;
        assert_eq!(moved, [("served", 1)], "{query}: the outcomes moved");
    }
    rig.finish().await;
}

/// **Review round 2**: a matcher pattern past the regex compile ceiling is
/// refused to the client, `400` `bad_data`, with no statement: memory
/// cannot evaluate it and it is not sent to the database. The pattern is
/// one the parser compiles and only this server's estimate refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_regex_past_the_compile_ceiling_is_refused() {
    skip_unless_live!();
    refused_past_the_ceiling(&promql_recent_dbs::RXBIG, "").await;
}

/// **Final review r2**: a pattern past the compile ceiling is refused
/// `400` even when a later matcher holds a regex only the database can
/// decide, as resolution refuses it: the first matcher decides.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_regex_past_the_ceiling_is_refused_before_a_storage_only_matcher() {
    skip_unless_live!();
    refused_past_the_ceiling(&promql_recent_dbs::RXBIGS, r", i=~`[j\p{L}]0`").await;
}

/// `sum(m{job=~<a pattern past the compile ceiling><extra>})` is refused
/// `400` `bad_data` from memory, with no statement.
async fn refused_past_the_ceiling(db: &pulsus_testkit::TestDb, extra: &str) {
    let at_ms = anchor();
    let mut rig = h2(db, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let pattern = std::iter::repeat_n(r"[\x{80}-\x{10FFFF}]", 20_000)
        .collect::<Vec<_>>()
        .join("|");
    let query = format!("sum(m{{job=~`{pattern}`{extra}}})");
    let rc = rig.comment("r");
    let before = outcomes(&rig.route);
    let unsupported = || {
        rig.cache
            .as_ref()
            .expect("settled")
            .metrics()
            .miss_regex_unsupported_total
    };
    let unsupported_before = unsupported();
    let expr = pulsus_promql::parse(&query).expect("the parser compiles it");
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    let recent = rig
        .engine(true, LOOKBACK_15S, &rc, None, None)
        .await
        .query(&rig.tenant, &expr, &params)
        .await;
    let after = outcomes(&rig.route);
    let Err(err) = recent else {
        panic!("answered");
    };
    let res = axum::response::IntoResponse::into_response(super::error::ApiError::Read(err));
    assert_eq!(res.status().as_u16(), 400, "the status");
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .expect("the body");
    let json: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
    assert_eq!(json["errorType"], "bad_data", "{json}");
    assert!(
        json["error"]
            .as_str()
            .is_some_and(|e| e.contains("expression too large")),
        "{json}"
    );
    assert_eq!(moved(&before, &after), [("error", 1)], "the outcomes moved");
    assert_eq!(
        unsupported() - unsupported_before,
        1,
        "pulsus_label_cache_misses_total{{reason=\"regex_unsupported\"}}"
    );
    let counts = rig.statement_counts(std::slice::from_ref(&rc)).await;
    assert_eq!(counts.get(&rc).copied().unwrap_or(0), 0, "R's statements");
    rig.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&rig.bootstrap, &rig.db).await;
}

/// **Review round 3**: a refusal for the size counts the asking server's
/// own rows with the peer's: half of `w` on A and half on B, B refusing by
/// its own limit, and A's threshold between B's count and the two
/// together. One warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_size_refusal_counts_the_askers_rows_with_the_peers() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::RCOMB, Opts::default()).await;
    let pushes: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "w".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..120)
                .map(|k| (at_ms - 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    let (even, odd): (Vec<_>, Vec<_>) = pushes
        .into_iter()
        .enumerate()
        .partition(|(i, _)| i % 2 == 0);
    rig.push_to(0, &even.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    rig.push_to(1, &odd.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    rig.base.settle().await;
    let ids = rig.ids_of("w");
    let (lo, hi) = (at_ms - 600_000, at_ms);
    let a_rows = gather_bytes(&rig.counts_of(&rig.base.store, "w", &ids, lo, hi));
    let b_bytes = gather_bytes(&rig.counts_of(&rig.b_node.store, "w", &ids, lo, hi));
    assert!(
        a_rows > 0 && b_bytes > 0,
        "both hold rows: {a_rows}, {b_bytes}"
    );
    rig.b_node.serve(b_bytes / 2).await;
    let warn = b_bytes + a_rows / 2;
    let (_, limit) = recent_defaults();
    rig.base.route = Arc::new(
        RecentRoute::new(
            Arc::clone(&rig.base.store),
            4,
            warn,
            limit,
            Some(Arc::clone(&rig.peers)),
        )
        .with_clock(ManualClock::new()),
    );
    let warned = rig
        .base
        .refused("sum(sum_over_time(w[10m]))", at_ms, LOOKBACK_15S, limit)
        .await;
    assert_eq!(
        warned, 1,
        "B's {b_bytes} and A's {a_rows} together pass {warn}"
    );
    rig.finish().await;
}

/// The three servers of the full-table case: 12,000 series of `m`, one
/// sample each, labels `instance` and `job` (ten values), spread over the
/// servers by instance.
async fn full_table_case(db: &pulsus_testkit::TestDb) -> (H2c, i64) {
    let mut rig = h2c(db, Opts::default()).await;
    let at_ms = anchor();
    for peer in 0..3 {
        let rows: Vec<Push> = (peer..12_000)
            .step_by(3)
            .map(|i| Push {
                metric: "m".into(),
                labels: vec![
                    ("instance".into(), i.to_string()),
                    ("job".into(), format!("j{}", i % 10)),
                ],
                floats: vec![(at_ms, 1.0f64.to_bits())],
                ..Default::default()
            })
            .collect();
        rig.push_to(peer, &rows).await;
    }
    rig.base.settle().await;
    (rig, at_ms)
}

/// **Review round 3**: with the regex table full, a pattern the table does
/// not keep is compiled once per request, though every id another server
/// holds under the metric is checked against it, and the request checks each
/// id once, as one with a kept pattern does. One slot, kept by `j[01]`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pattern_the_full_table_does_not_keep_is_compiled_once() {
    skip_unless_live!();
    let (mut rig, at_ms) = full_table_case(&promql_recent_dbs::RXONCE).await;
    let cache = Arc::new(
        LabelCache::new(
            ChClient::new(test_config(&rig.base.db))
                .await
                .expect("connect"),
            cache_config(&rig.base.db),
        )
        .with_regex_capacity(1),
    );
    cache.refresh().await.expect("refresh");
    rig.base.cache = Some(cache);
    for round in 0..3 {
        for pattern in ["j[01]", "j[12]"] {
            let query = format!(r#"sum(m{{job=~"{pattern}"}})"#);
            let rc = rig.base.comment("r");
            let engine = rig.base.engine(true, LOOKBACK_15S, &rc, None, None).await;
            let compiles = pulsus_read::metrics::REGEX_COMPILES.load(Ordering::Relaxed);
            let checks = pulsus_read::metrics::MATCHER_EVALUATIONS.load(Ordering::Relaxed);
            let body = H2::ask(&engine, &rig.base.tenant, &query, at_ms, None).await;
            let compiled = pulsus_read::metrics::REGEX_COMPILES.load(Ordering::Relaxed) - compiles;
            let checked =
                pulsus_read::metrics::MATCHER_EVALUATIONS.load(Ordering::Relaxed) - checks;
            assert!(body.ok, "{query}: {}", body.text());
            assert_eq!(
                engine.recent_outcome(),
                Some(Outcome::Served),
                "{query}: from memory"
            );
            // B and C hold 8,000 of the series; the eight in ten of them that
            // A's own list does not select are checked.
            assert_eq!(checked, 6_400, "{query}, round {round}: ids checked");
            let want = u64::from(pattern == "j[12]" || round == 0);
            assert_eq!(compiled, want, "{query}, round {round}: compiles");
        }
    }
    rig.base.served("sum(m)", at_ms, LOOKBACK_15S).await;
    rig.finish().await;
}

/// **Review round 3**: a pattern past the regex compile ceiling is refused
/// to the client though an equality matcher leaves no series to test it
/// on, and the other servers' ids are then checked against it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_regex_past_the_ceiling_is_refused_with_no_series_selected() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::RXCOV, Opts::default()).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    let pattern = std::iter::repeat_n(r"[\x{80}-\x{10FFFF}]", 20_000)
        .collect::<Vec<_>>()
        .join("|");
    let query = format!("sum(m{{job=~`{pattern}`,instance=\"absent\"}})");
    let rc = rig.base.comment("r");
    let before = outcomes(&rig.base.route);
    let expr = pulsus_promql::parse(&query).expect("the parser compiles it");
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    let recent = rig
        .base
        .engine(true, LOOKBACK_15S, &rc, None, None)
        .await
        .query(&rig.base.tenant, &expr, &params)
        .await;
    let after = outcomes(&rig.base.route);
    let Err(err) = recent else {
        panic!("answered");
    };
    let res = axum::response::IntoResponse::into_response(super::error::ApiError::Read(err));
    assert_eq!(res.status().as_u16(), 400, "the status");
    assert_eq!(moved(&before, &after), [("error", 1)], "the outcomes moved");
    let counts = rig.base.statement_counts(std::slice::from_ref(&rc)).await;
    assert_eq!(counts.get(&rc).copied().unwrap_or(0), 0, "R's statements");
    rig.base.served("sum(m)", at_ms, LOOKBACK_15S).await;
    rig.finish().await;
}

/// **S16r**: a range evaluation reaching below this server's bound
/// declines (`incomplete`); one whose required window starts at the bound
/// is served, though its fetch window would not be.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s16r_a_range_below_the_bound_declines() {
    skip_unless_live!();
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    let mut rig = h2(&promql_recent_dbs::S16R, 4, at_ms - 120_000).await;
    let fx = f60(at_ms);
    let older: Vec<Push> = fx
        .iter()
        .cloned()
        .map(|mut push| {
            push.floats.retain(|(at, _)| *at <= at_ms - 60_000);
            push
        })
        .collect();
    let newer: Vec<Push> = fx.into_iter().map(|p| p.after(at_ms - 60_000)).collect();
    let storeless = MetricWriter::new_with_tables(
        Arc::new(ChClient::new(test_config(&rig.db)).await.expect("connect")),
        &pulsus_config::WriterConfig::default(),
        pulsus_model::ACTIVITY_BUCKET_MS,
        MetricWriterTables::metrics_default(),
    );
    push_via(&storeless, &rig.tenant, &older).await;
    storeless.shutdown(Duration::from_secs(5)).await;
    rig.push(&newer).await;
    rig.settle().await;
    rig.declined_range(
        S10_QUERY,
        range(at_ms - 600_000, at_ms, 15_000),
        None,
        RangeOpts::default(),
        Outcome::Incomplete,
        1,
    )
    .await;
    rig.served_range(
        "rate(m[30s])",
        range(at_ms - 30_000, at_ms, 5_000),
        None,
        RangeOpts::default(),
        1,
    )
    .await;
    rig.finish().await;
}

/// **S17r**: a cold range request whose windows reach below the bound
/// declines (`incomplete`) before any selector is resolved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s17r_a_cold_range_declines_before_resolving() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S17R, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let (calls, hook) = counting_hook();
    rig.declined_range(
        "sum(rate(m[1m]))",
        range(at_ms - 3_600_000, at_ms, 15_000),
        None,
        RangeOpts {
            resolution_hook: Some(hook),
            ..RangeOpts::default()
        },
        Outcome::Incomplete,
        1,
    )
    .await;
    assert_eq!(calls.load(Ordering::Relaxed), 0, "no resolution");
    rig.finish().await;
}

/// S18r's histograms: counts 5, 1, 2 at `at_ms − 100 s`,
/// `at_ms − 40 s`, `at_ms − 10 s`.
fn s18r_series(at_ms: i64, case: &str, stamps: &[(i64, u64)]) -> Push {
    Push {
        metric: "h".to_string(),
        labels: lbl(&[("case", case)]),
        hists: stamps.iter().map(|(dt, _)| at_ms - dt).collect(),
        hist_counts: stamps.iter().map(|(_, c)| *c).collect(),
        hist_exact: true,
        ..Default::default()
    }
}

/// **S18r**: a histogram accessor over a range selector whose memory
/// window starts later than its fetch window declines (`shape`) when a
/// source holds a native histogram for it, so the reset hint the earlier
/// sample sets reaches the answer: (a) on this server, (b) on a peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s18r_a_narrowed_histogram_accessor_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2c(&promql_recent_dbs::S18R, Opts::default()).await;
    let all = [(100_000, 5), (40_000, 1), (10_000, 2)];
    rig.push_to(0, &[s18r_series(at_ms, "a", &all)]).await;
    rig.push_to(0, &[s18r_series(at_ms, "b", &all[..1])]).await;
    rig.push_to(1, &[s18r_series(at_ms, "b", &all[1..])]).await;
    rig.base.settle().await;
    for case in ["a", "b"] {
        let body = rig
            .base
            .declined_range(
                &format!("histogram_count(sum_over_time(h{{case=\"{case}\"}}[1m]))"),
                range(at_ms - 30_000, at_ms, 15_000),
                None,
                RangeOpts::default(),
                Outcome::Shape,
                1,
            )
            .await;
        assert!(
            body.text()
                .contains("conflicting counter resets during histogram aggregation"),
            "({case}): {}",
            body.text()
        );
    }
    rig.finish().await;
}

// -- H2s: the read cache shared across servers (issue #917 stage 3) --------

/// **H2s**: H2r's caches, R's asking B and C on a miss, and a read cache
/// on B and C that their listeners answer from; F-60 pushed spread.
struct H2s {
    cached: H2r,
    cache_b: Arc<ReadCache>,
    cache_c: Arc<ReadCache>,
    /// F-60's last stamp.
    at_ms: i64,
}

async fn h2s(db: &pulsus_testkit::TestDb) -> H2s {
    let mut cluster = h2c(db, Opts::default()).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    cluster.push_spread(&f60(at_ms)).await;
    cluster.base.settle().await;
    let config = ReadCacheConfig {
        budget_bytes: 64 << 20,
        tenant_share_pct: 100,
        clustered: false,
    };
    let cache_r = Arc::new(
        ReadCache::new(config).with_peers(Arc::new(
            PeerEntries::new(
                Arc::clone(&cluster.peers),
                recent_defaults().0,
                peer_limit(),
            )
            .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        )),
    );
    let cache_o = Arc::new(ReadCache::new(config));
    let cache_b = Arc::new(ReadCache::new(config));
    let cache_c = Arc::new(ReadCache::new(config));
    let mut polls = Vec::new();
    for cache in [&cache_r, &cache_o, &cache_b, &cache_c] {
        polls.push(read_cache::spawn_poll_loop(
            Arc::clone(cache),
            ChClient::new(test_config(&cluster.base.db))
                .await
                .expect("connect"),
            cluster.base.db.clone(),
            None,
            Arc::new(LevelSlot::new()),
        ));
    }
    let _ = cluster.b_node.read_cache.set(Arc::clone(&cache_b));
    let _ = cluster.c_node.read_cache.set(Arc::clone(&cache_c));
    let deadline = Instant::now() + Duration::from_secs(60);
    while ![&cache_r, &cache_o, &cache_b, &cache_c]
        .iter()
        .all(|x| x.identity_fresh())
    {
        assert!(
            Instant::now() < deadline,
            "the read caches never read the identity"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    H2s {
        cached: H2r {
            cluster,
            cache_r,
            cache_o,
            polls,
        },
        cache_b,
        cache_c,
        at_ms,
    }
}

impl H2s {
    /// `query` over `params` through B's read cache, on an engine without the
    /// memory route, under its own comment.
    async fn fill_b(&self, query: &str, params: MetricQueryParams) -> (read_cache::Answer, String) {
        let base = &self.cached.cluster.base;
        let label_cache = base.cache.as_ref().expect("settled");
        label_cache.refresh().await.expect("refresh");
        let comment = base.comment("b");
        let engine = base.engine(false, None, &comment, None, None).await;
        let expr = pulsus_promql::parse(query).expect("parse");
        let whole = engine.compile_whole(&expr, &params);
        let req = RangeRequest {
            key: self.key(&engine, query, params.clone()),
            query,
            params: params.clone(),
            facts: whole.facts().expect("the plan facts"),
            retention_floor_ms: Some(i64::MIN),
            sweep_time_ms: label_cache.sweep_time_ms(&base.tenant),
        };
        let answer = answer_range_on(&self.cache_b, &engine, &base.tenant, &expr, &whole, req)
            .await
            .unwrap_or_else(|e| panic!("{query}: {e:?}"));
        (answer, comment)
    }

    /// The key of `query` over `params` on `engine`, as `run_range_query` builds
    /// it.
    fn key(&self, engine: &MetricsEngine, query: &str, params: MetricQueryParams) -> CacheKey {
        let expr = pulsus_promql::parse(query).expect("parse");
        let whole = engine.compile_whole(&expr, &params);
        CacheKey::new(
            self.cached.cluster.base.tenant.clone(),
            query,
            &params,
            engine.lookback_ms(),
            whole.resolution_ms(),
        )
        .with_levels_id(whole.levels_id())
    }

    /// The comments of the last [`H2r::cached_pair`]: R's, then O's.
    fn last_pair(&self) -> (String, String) {
        let sent = self.cached.cluster.base.sent.lock().expect("sent");
        let last = sent.last().expect("a pair was sent");
        (last.recent.clone(), last.control.clone())
    }

    /// The `grid_n` of each terminal initial statement `comment` sent, in
    /// start order, read once the query log stops changing.
    async fn grid_ns(&self, comment: &str) -> Vec<u64> {
        let base = &self.cached.cluster.base;
        base.statement_counts(&[comment.to_string()]).await;
        let rows = base
            .admin
            .query_strings(
                &format!(
                    "SELECT extract(query, '(\\\\d+) AS grid_n') AS s FROM system.query_log \
                     WHERE log_comment = '{comment}' AND is_initial_query AND type IN \
                     ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing') \
                     ORDER BY query_start_time_microseconds"
                ),
                &QuerySettings::new(),
            )
            .await
            .expect("the query log");
        rows.iter()
            .map(|row| {
                row.parse()
                    .unwrap_or_else(|_| panic!("{comment}: no grid_n in {row:?}"))
            })
            .collect()
    }

    /// Every cache call A made, by peer and result.
    fn cache_calls(&self) -> Vec<u64> {
        let peers = &self.cached.cluster.peers;
        ["b", "c"]
            .iter()
            .flat_map(|peer| {
                CallResult::ALL
                    .iter()
                    .map(move |r| peers.calls_total(peer, Call::Cache, *r))
            })
            .collect()
    }

    async fn finish(self) {
        self.cached.finish().await;
    }
}

/// **S11**: a miss whose entry B keeps is copied from B, and only the points
/// after it are evaluated, from memory; the next request hits locally.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s11_a_miss_copies_another_servers_kept_points() {
    skip_unless_live!();
    let rig = h2s(&promql_recent_dbs::S11).await;
    let params = range(rig.at_ms - 3_600_000, rig.at_ms, 15_000);
    let calls =
        |peer: &str, r: CallResult| rig.cached.cluster.peers.calls_total(peer, Call::Cache, r);
    // (0) a key no server keeps.
    let absent = (
        calls("b", CallResult::Absent),
        calls("c", CallResult::Absent),
    );
    let c0 = rig
        .cached
        .cached_pair(
            "sum by (job) (rate(m[5m]))",
            params.clone(),
            None,
            Expect::Declined(1),
        )
        .await;
    assert_eq!(
        (c0.recent.header, c0.control.header),
        (Header::Miss, Header::Miss),
        "(0)"
    );
    assert_eq!(
        (
            calls("b", CallResult::Absent),
            calls("c", CallResult::Absent)
        ),
        (absent.0 + 1, absent.1 + 1),
        "(0): B and C each answered 404"
    );
    assert_eq!(
        rig.cached.cache_r.snapshot().copies_total,
        0,
        "(0): no copy"
    );
    let (r0, _) = rig.last_pair();
    assert_eq!(rig.grid_ns(&r0).await, [241], "(0): R's statement");
    // (1) B fills q1.
    let (b_answer, bc) = rig.fill_b(S10_QUERY, params.clone()).await;
    assert_eq!(b_answer.header, Header::Miss, "(1)");
    let engine = rig
        .cached
        .cluster
        .base
        .engine(false, None, "s11-key", None, None)
        .await;
    let key = rig.key(&engine, S10_QUERY, params.clone());
    let c1 = rig.cache_b.kept_through(&key).expect("B keeps q1");
    assert_eq!(b_answer.through_ms, Some(c1), "(1): the kept points' end");
    assert_eq!(
        rig.cached
            .cluster
            .base
            .statement_counts(std::slice::from_ref(&bc))
            .await
            .get(&bc),
        Some(&1),
        "(1): B's statements"
    );
    // (2) R copies B's entry.
    let ok_b = calls("b", CallResult::Ok);
    let c2 = rig
        .cached
        .cached_pair(S10_QUERY, params.clone(), None, Expect::ServedExactly(1))
        .await;
    assert_eq!(
        (c2.recent.header, c2.control.header),
        (Header::Hit, Header::Miss),
        "(2)"
    );
    assert_eq!(c2.moved, [("served", 1)], "(2): R's tail from memory");
    assert_eq!(calls("b", CallResult::Ok), ok_b + 1, "(2): B's entry used");
    assert_eq!(
        rig.cached.cache_r.snapshot().copies_total,
        1,
        "(2): one copy"
    );
    assert_eq!(
        rig.cached
            .cache_r
            .lookup(&key)
            .expect("R keeps q1")
            .first_fill_ms,
        rig.cache_b.lookup(&key).expect("B keeps q1").first_fill_ms,
        "(2): the first fill travels"
    );
    // (3) R hits its own copy.
    let before = rig.cache_calls();
    let c3 = rig
        .cached
        .cached_pair(S10_QUERY, params, None, Expect::ServedExactly(1))
        .await;
    assert_eq!(
        (c3.recent.header, c3.control.header),
        (Header::Hit, Header::Hit),
        "(3)"
    );
    assert_eq!(rig.cache_calls(), before, "(3): no cache call");
    assert_eq!(
        rig.cached.cache_r.snapshot().copies_total,
        1,
        "(3): no copy"
    );
    let _ = &rig.cache_c;
    rig.finish().await;
}

/// **S11b**: a copy whose tail C, stopped, cannot serve: the tail alone
/// goes to ClickHouse.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s11b_a_copy_whose_tail_a_stopped_server_cannot_serve() {
    skip_unless_live!();
    let mut rig = h2s(&promql_recent_dbs::S11B).await;
    let params = range(rig.at_ms - 3_600_000, rig.at_ms, 15_000);
    let (b_answer, _) = rig.fill_b(S10_QUERY, params.clone()).await;
    let c1 = b_answer.through_ms.expect("B keeps q1");
    rig.cached.cluster.c_node.server.abort();
    let _ = std::mem::replace(
        &mut rig.cached.cluster.c_node.server,
        tokio::spawn(async {}),
    )
    .await;
    let ok_b = rig
        .cached
        .cluster
        .peers
        .calls_total("b", Call::Cache, CallResult::Ok);
    let seen = rig
        .cached
        .cached_pair(S10_QUERY, params, None, Expect::Declined(1))
        .await;
    assert_eq!(
        (seen.recent.header, seen.control.header),
        (Header::Hit, Header::Miss)
    );
    assert_eq!(seen.moved, [("peers", 1)], "the range outcomes");
    assert_eq!(
        rig.cached
            .cluster
            .peers
            .calls_total("b", Call::Cache, CallResult::Ok),
        ok_b + 1,
        "B's entry used"
    );
    let (rc, oc) = rig.last_pair();
    assert_eq!(
        rig.grid_ns(&rc).await,
        [((rig.at_ms - c1) / 15_000) as u64],
        "R's tail statement"
    );
    assert_eq!(rig.grid_ns(&oc).await, [241], "O's statement");
    rig.finish().await;
}

// -- #917 follow-ups, part B ----------------------------------------------

/// The instant request at `at_ms`.
fn instant(at_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    }
}

/// **S33** (b13): an evaluation error is returned from memory, as
/// ClickHouse returns it, with no statement; a plan error likewise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s33_an_evaluation_error_is_returned_without_a_statement() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S33, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    // 50 series a side, one empty match group: many-to-many.
    rig.failed("m + on() m", instant(at_ms), LOOKBACK_15S, Expect::Refused)
        .await;
    // `info()` plans only with the experimental functions on.
    let expr = pulsus_promql::parse("info(mi)").expect("parse");
    assert!(
        pulsus_promql::plan(
            &expr,
            instant(at_ms).plan_params(rig.config.experimental_functions, 15_000)
        )
        .is_err(),
        "info(mi) does not plan"
    );
    rig.failed(
        "info(mi)",
        instant(at_ms),
        LOOKBACK_15S,
        Expect::Declined(0),
    )
    .await;
    rig.finish().await;
}

/// `metric{pairs}` with value `value` at F-50's stamps.
fn at_f50_stamps(at_ms: i64, metric: &str, pairs: &[(&str, &str)], value: f64) -> Push {
    Push {
        metric: metric.to_string(),
        labels: lbl(pairs),
        floats: (0..=8)
            .map(|k| (at_ms - 40_000 + 5_000 * k, value.to_bits()))
            .collect(),
        ..Default::default()
    }
}

/// **S34** (b10): a subquery and `info()` are served from memory; an
/// `info()` past `PULSUS_PROMQL_MAX_INFO_SERIES` is refused as ClickHouse
/// refuses it, with no statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s34_a_subquery_and_info_are_served_from_memory() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S34, 4, now_ms() - 3_600_000).await;
    rig.config.experimental_functions = true;
    let mut fx = f50(at_ms);
    fx.extend([
        at_f50_stamps(at_ms, "mi", &[("job", "j0"), ("instance", "h0")], 1.0),
        at_f50_stamps(at_ms, "mi", &[("job", "j1"), ("instance", "h1")], 2.0),
        at_f50_stamps(
            at_ms,
            "target_info",
            &[("job", "j0"), ("instance", "h0"), ("team", "a")],
            1.0,
        ),
        at_f50_stamps(
            at_ms,
            "target_info",
            &[("job", "j1"), ("instance", "h1"), ("team", "b")],
            1.0,
        ),
    ]);
    rig.push(&fx).await;
    rig.settle().await;
    rig.served("max_over_time(sum(m)[30s:5s])", at_ms, LOOKBACK_15S)
        .await;
    let body = rig.served("info(mi)", at_ms, LOOKBACK_15S).await;
    let json: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
    let teams: Vec<&str> = json["data"]["result"]
        .as_array()
        .expect("a result array")
        .iter()
        .map(|s| s["metric"]["team"].as_str().expect("a team"))
        .collect();
    assert_eq!(teams.len(), 2, "info(mi): {}", body.text());
    rig.config.max_info_series = 1;
    rig.failed(
        "info(mi)",
        instant(at_ms),
        LOOKBACK_15S,
        Expect::Declined(0),
    )
    .await;
    rig.finish().await;
}

/// **S16s** (b10): a subquery widens the window it reads; one reaching
/// below a store's bound declines (`incomplete`), on this server and on
/// another, where the plain selector is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s16s_a_widened_window_below_a_bound_declines() {
    skip_unless_live!();
    let at_ms = anchor();
    let wide = "max_over_time(sum(m)[2m:15s])";
    // (a) This server's bound is `at_ms - 60 s`: `m` reads from
    // `at_ms - 15 s`, the subquery from `at_ms - 135 s`.
    let mut rig = h2(&promql_recent_dbs::S16S, 4, at_ms - 120_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    rig.served("m", at_ms, LOOKBACK_15S).await;
    rig.declined(wide, at_ms, LOOKBACK_15S, Outcome::Incomplete, None)
        .await;
    rig.finish().await;
    // (b) C's bound is `at_ms - 60 s`.
    let mut rig = h2c(&promql_recent_dbs::S16SC, Opts::default()).await;
    rig.c_node.restart_at(at_ms - 120_000).await;
    rig.push_spread(&f50(at_ms)).await;
    rig.base.settle().await;
    rig.base.served("m", at_ms, LOOKBACK_15S).await;
    rig.base
        .declined(wide, at_ms, LOOKBACK_15S, Outcome::Incomplete, None)
        .await;
    rig.finish().await;
}

/// **S36** (b7): an age-out committed while the route reads renumbers the
/// series it resolved: the route resolves and reads once more, and is
/// served with what the pass listed; an age-out in every attempt declines
/// (`resolution`) after the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s36_an_age_out_mid_request_is_re_resolved_once() {
    skip_unless_live!();
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::S36, 4, now_ms() - 3_600_000).await;
    rig.push(&f50(at_ms)).await;
    rig.settle().await;
    let cache = Arc::clone(rig.cache.as_ref().expect("settled"));
    // A second writer over the same store, for the hook.
    let extra = Arc::new(MetricWriter::new_with_recent(
        Arc::new(ChClient::new(test_config(&rig.db)).await.expect("connect")),
        &pulsus_config::WriterConfig::default(),
        pulsus_model::ACTIVITY_BUCKET_MS,
        MetricWriterTables::metrics_default(),
        Arc::clone(&rig.store),
    ));
    let rt = tokio::runtime::Handle::current();
    // (a) On its first call: a new series, a pass that lists it, and an
    // age-out.
    let calls = Arc::new(AtomicU64::new(0));
    rig.check_hook = Some({
        let (cache, extra, tenant, calls, rt) = (
            Arc::clone(&cache),
            Arc::clone(&extra),
            rig.tenant.clone(),
            Arc::clone(&calls),
            rt.clone(),
        );
        Arc::new(move || {
            if calls.fetch_add(1, Ordering::Relaxed) > 0 {
                return;
            }
            let (tx, rx) = std::sync::mpsc::channel();
            let (cache2, extra, tenant2) = (Arc::clone(&cache), Arc::clone(&extra), tenant.clone());
            rt.spawn(async move {
                let new = at_f50_stamps(at_ms, "m", &[("job", "j0"), ("i", "50")], 1.0);
                push_via(&extra, &tenant2, &[new]).await;
                let _ = tx.send(cache2.refresh().await);
            });
            rx.recv_timeout(Duration::from_secs(30))
                .expect("the pass ended")
                .expect("the pass succeeded");
            cache.count_age_out_for_test(&tenant);
        })
    });
    let body = rig.served("count(m)", at_ms, LOOKBACK_15S).await;
    let json: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
    assert_eq!(
        json["data"]["result"][0]["value"][1],
        "51",
        "{}",
        body.text()
    );
    // (b) An age-out on every call.
    let calls = Arc::new(AtomicU64::new(0));
    rig.check_hook = Some({
        let (cache, tenant, calls) = (Arc::clone(&cache), rig.tenant.clone(), Arc::clone(&calls));
        Arc::new(move || {
            calls.fetch_add(1, Ordering::Relaxed);
            cache.count_age_out_for_test(&tenant);
        })
    });
    rig.declined("count(m)", at_ms, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    assert_eq!(calls.load(Ordering::Relaxed), 2, "the check hook ran twice");
    rig.check_hook = None;
    Arc::try_unwrap(extra)
        .ok()
        .expect("one owner")
        .shutdown(Duration::from_secs(5))
        .await;
    rig.finish().await;
}

// -- H2m: membership (issue #948 part 1) -----------------------------------

/// One H2m server: its store and writer, its peers with their call loop,
/// its route over its peers, and its listener.
struct MNode {
    name: String,
    store: Arc<PromqlStore>,
    writer: MetricWriter,
    peers: Arc<Peers>,
    route: Arc<RecentRoute>,
    addr: String,
    /// Its build, `test` unless set.
    build: String,
    /// Its listener answers samples and cache calls only once released.
    hold: Option<Arc<tokio::sync::Notify>>,
    read_cache: Arc<std::sync::OnceLock<Arc<ReadCache>>>,
    server: tokio::task::JoinHandle<()>,
    pull: tokio::task::JoinHandle<()>,
}

impl MNode {
    /// `name` with `list` as its `PULSUS_PEERS`, its store started an hour
    /// ago, on test timings.
    async fn start(db: &str, name: &str, list: &[(String, String)]) -> Self {
        let store = Arc::new(PromqlStore::new(StoreConfig {
            budget_bytes: 256 << 20,
            started_ms: now_ms() - 3_600_000,
        }));
        let writer = MetricWriter::new_with_recent(
            Arc::new(ChClient::new(test_config(db)).await.expect("connect")),
            &pulsus_config::WriterConfig::default(),
            pulsus_model::ACTIVITY_BUCKET_MS,
            MetricWriterTables::metrics_default(),
            Arc::clone(&store),
        );
        let addr = list
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, a)| a.clone())
            .expect("in the list");
        let mut node = MNode {
            name: name.to_string(),
            store,
            writer,
            peers: Peers::new(PeerConfig::new(name, Vec::new(), None, "test")),
            route: Arc::new(RecentRoute::new(
                Arc::new(PromqlStore::new(StoreConfig {
                    budget_bytes: 1,
                    started_ms: 0,
                })),
                1,
                1,
                1,
                None,
            )),
            addr,
            build: "test".to_string(),
            hold: None,
            read_cache: Arc::new(std::sync::OnceLock::new()),
            server: tokio::spawn(async {}),
            pull: tokio::spawn(async {}),
        };
        node.restart_peers(list).await;
        node
    }

    /// New peers from `list`, a new incarnation, over the same store: the
    /// call loop, the route and the listener start again.
    async fn restart_peers(&mut self, list: &[(String, String)]) {
        let pull = std::mem::replace(&mut self.pull, tokio::spawn(async {}));
        pull.abort();
        let _ = pull.await;
        self.peers = Peers::new(PeerConfig {
            timings: pulsus_recent::members::Timings::for_tests(),
            store: Some(Arc::clone(&self.store)),
            ..PeerConfig::new(&self.name, list.to_vec(), None, &self.build)
        });
        let (warn, limit) = recent_defaults();
        self.route = Arc::new(
            RecentRoute::new(
                Arc::clone(&self.store),
                4,
                warn,
                limit,
                Some(Arc::clone(&self.peers)),
            )
            .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        );
        self.serve().await;
        self.pull = self.peers.spawn_pull();
    }

    /// (Re)binds the listener.
    async fn serve(&mut self) {
        self.close_listener().await;
        let state = crate::peer_api::PeerState {
            store: Arc::clone(&self.store),
            peers: Arc::clone(&self.peers),
            slots: Arc::new(tokio::sync::Semaphore::new(16)),
            limit: peer_limit(),
            hold: self.hold.clone(),
            probe: None,
            read_cache: Arc::clone(&self.read_cache),
            label_cache: Arc::new(std::sync::OnceLock::new()),
        };
        self.server = crate::peer_api::bind_and_serve(&self.addr, None, state)
            .await
            .expect("the listener binds");
    }

    /// Its listener and call loop stop.
    async fn stop(&mut self) {
        let pull = std::mem::replace(&mut self.pull, tokio::spawn(async {}));
        pull.abort();
        let _ = pull.await;
        self.close_listener().await;
    }

    /// The listener stops, and every connection it accepted has closed.
    /// Aborting the accept loop leaves each open connection served by its
    /// own task until that task shuts it down, so the asking servers'
    /// pooled HTTP/2 connections would still be answered. Each connection
    /// holds the listener's state, and with it a clone of `read_cache`.
    async fn close_listener(&mut self) {
        let server = std::mem::replace(&mut self.server, tokio::spawn(async {}));
        server.abort();
        let _ = server.await;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&self.read_cache) > 1 {
            assert!(
                Instant::now() < deadline,
                "{}: a connection to the stopped listener stayed open",
                self.name
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Accepted, and every member it asks answered recently.
    fn fresh(&self) -> bool {
        self.peers.view().fresh(now_ms())
    }

    fn asks(&self, name: &str) -> bool {
        self.peers.view().asked.iter().any(|a| a.name == name)
    }
}

/// **H2m**: the H2 harness for the database, the label cache and the
/// pairs, and servers that each run membership.
struct H2m {
    base: H2,
    nodes: Vec<MNode>,
    /// Every name's address.
    all: Vec<(String, String)>,
}

/// `names` at fresh loopback addresses.
fn m_list(names: &[&str]) -> Vec<(String, String)> {
    names.iter().map(|n| (n.to_string(), free_addr())).collect()
}

fn m_sub(all: &[(String, String)], names: &[&str]) -> Vec<(String, String)> {
    all.iter()
        .filter(|(n, _)| names.contains(&n.as_str()))
        .cloned()
        .collect()
}

/// A, B and C over `db`, each with `{a,b,c}`; returns once each is
/// accepted and every member it asks answered. D's address is kept for a
/// later join.
async fn h2m(db: &pulsus_testkit::TestDb) -> H2m {
    let base = h2(db, 4, now_ms() - 3_600_000).await;
    let all = m_list(&["a", "b", "c", "d"]);
    let abc = m_sub(&all, &["a", "b", "c"]);
    let mut nodes = Vec::new();
    for name in ["a", "b", "c"] {
        nodes.push(MNode::start(&base.db, name, &abc).await);
    }
    let mut members = H2m { base, nodes, all };
    members.wait_fresh().await;
    members
}

impl H2m {
    fn node(&self, name: &str) -> &MNode {
        self.nodes
            .iter()
            .find(|n| n.name == name)
            .unwrap_or_else(|| panic!("no node {name}"))
    }

    fn node_mut(&mut self, name: &str) -> &mut MNode {
        self.nodes
            .iter_mut()
            .find(|n| n.name == name)
            .unwrap_or_else(|| panic!("no node {name}"))
    }

    /// D with `{a,b,c,d}`.
    async fn join_d(&mut self) {
        let d_node = MNode::start(&self.base.db, "d", &self.all.clone()).await;
        self.nodes.push(d_node);
    }

    /// Until every running node is accepted and every member it asks
    /// answered (10 s).
    async fn wait_fresh(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !self.nodes.iter().all(MNode::fresh) {
            assert!(
                Instant::now() < deadline,
                "not every node became ready: {:?}",
                self.nodes
                    .iter()
                    .map(|n| (n.name.clone(), n.peers.ready_reason(now_ms())))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The pairs that follow ask on `name`'s route.
    fn on(&mut self, name: &str) {
        self.base.route = Arc::clone(&self.node(name).route);
    }

    async fn push_to(&self, name: &str, series: &[Push]) {
        push_via(&self.node(name).writer, &self.base.tenant, series).await;
    }

    async fn finish(mut self) {
        for node in &mut self.nodes {
            if let Some(hold) = &node.hold {
                hold.notify_waiters();
            }
            node.stop().await;
            node.writer.shutdown(Duration::from_secs(5)).await;
        }
        self.base.finish().await;
    }
}

/// One series `name` with one float sample `value` at `at_ms`.
fn one_sample(name: &str, at_ms: i64, value: f64) -> Vec<Push> {
    vec![Push {
        metric: name.to_string(),
        labels: lbl(&[("job", "m")]),
        floats: vec![(at_ms, value.to_bits())],
        ..Default::default()
    }]
}

/// **L1**: a join racing a write. While A has not merged D, D is unready,
/// waiting for A alone; once A lists D, D is accepted and a series pushed
/// only through D is served on A from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l1_a_join_is_listed_by_every_member_before_it_is_ready() {
    skip_unless_live!();
    let mut members = h2m(&promql_recent_dbs::L1).await;
    members.node("a").peers.freeze_map(true);
    members.join_d().await;
    wait_for("B and C list d", || {
        members.node("b").asks("d") && members.node("c").asks("d")
    })
    .await;
    wait_for("D waits for a alone", || {
        members.node("d").peers.ready_reason(now_ms()).as_deref()
            == Some("cluster: waiting for a to list this server")
    })
    .await;
    assert!(!members.node("d").peers.view().accepted, "D accepted");
    assert!(!members.node("a").asks("d"), "A lists d while frozen");
    members.node("a").peers.freeze_map(false);
    members.wait_fresh().await;
    assert!(members.node("a").asks("d"), "A asks d");
    let at_ms = now_ms() - 5_000;
    members
        .push_to("d", &one_sample("l1_d_only", at_ms, 7.0))
        .await;
    members.base.settle().await;
    members.on("a");
    let body = members.base.served("l1_d_only", at_ms, LOOKBACK_15S).await;
    assert!(
        body.text().contains("\"7\""),
        "the value pushed through D: {}",
        body.text()
    );
    members.finish().await;
}

/// **L2**: a rollout. B's list names D and C's does not; every server still
/// answers a series only D holds from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_lists_that_differ_during_a_rollout_still_serve() {
    skip_unless_live!();
    let mut members = h2m(&promql_recent_dbs::L2).await;
    members.join_d().await;
    members.wait_fresh().await;
    let abcd = members.all.clone();
    let abc = m_sub(&abcd, &["a", "b", "c"]);
    members.node_mut("b").restart_peers(&abcd).await;
    members.node_mut("c").restart_peers(&abc).await;
    members.wait_fresh().await;
    let at_ms = now_ms() - 5_000;
    members
        .push_to("d", &one_sample("l2_d_only", at_ms, 11.0))
        .await;
    members.base.settle().await;
    for name in ["a", "b", "c", "d"] {
        members.on(name);
        let body = members.base.served("l2_d_only", at_ms, LOOKBACK_15S).await;
        assert!(body.text().contains("\"11\""), "{name}: {}", body.text());
    }
    members.finish().await;
}

/// **L3**: the removal floor. Once C is removed, a window starting before
/// its `gone_ms` goes to ClickHouse, with no call to C and, for a range
/// request, no resolution; a window after it is served again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_a_removed_server_sends_earlier_windows_to_clickhouse() {
    skip_unless_live!();
    let mut members = h2m(&promql_recent_dbs::L3).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    let series: Vec<Push> = vec![Push {
        metric: "l3_c_only".to_string(),
        labels: lbl(&[("job", "m")]),
        floats: (0..20)
            .map(|k| (at_ms - 285_000 + 15_000 * k, (k as f64).to_bits()))
            .collect(),
        ..Default::default()
    }];
    members.push_to("c", &series).await;
    members.base.settle().await;
    members.on("a");
    let query = "l3_c_only";
    let five = Some(300_000);
    let params = range(at_ms - 300_000, at_ms, 15_000);
    members.base.served(query, at_ms, five).await;
    members
        .base
        .served_range(query, params.clone(), five, RangeOpts::default(), 1)
        .await;
    members.node_mut("c").stop().await;
    let a_peers = Arc::clone(&members.node("a").peers);
    // C is stopped, so A answers `409` until C has been silent for
    // `suspect_ms`, then removes it: `202` `left`. A `leaving` answer is
    // C's own, and means C still answered after it was stopped.
    let timings = pulsus_recent::members::Timings::for_tests();
    let attempt_ms = timings.suspect_ms + timings.call_timeout.as_millis() as i64;
    let deadline = Instant::now() + Duration::from_millis(10 * attempt_ms as u64);
    loop {
        let answer = a_peers.leave(Some("c")).await;
        match (answer.status, answer.body["state"].as_str()) {
            (202, Some("left")) => break,
            // B and A have not heard C for `fail_ms`: removed already.
            (404, _) if !members.node("a").asks("c") => break,
            (202, Some("leaving")) => panic!("the stopped C answered the leave: {answer:?}"),
            (409, _) => {
                assert!(Instant::now() < deadline, "C was never removed: {answer:?}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            (status, _) => panic!("leave: {status} {:?}", answer.body),
        }
    }
    let gone = a_peers
        .member("c")
        .and_then(|e| e.gone_ms)
        .expect("C, removed, has its gone_ms");
    let samples = || {
        CallResult::ALL
            .iter()
            .map(|r| a_peers.calls_total("c", Call::Samples, *r))
            .sum::<u64>()
    };
    let before = samples();
    members
        .base
        .declined(query, at_ms, five, Outcome::Incomplete, Some(1))
        .await;
    let resolved = members.node("a").route.resolutions();
    members
        .base
        .declined_range(
            query,
            params,
            five,
            RangeOpts::default(),
            Outcome::Incomplete,
            1,
        )
        .await;
    assert_eq!(
        members.node("a").route.resolutions(),
        resolved,
        "the range request resolved its selectors"
    );
    assert_eq!(samples(), before, "a samples call to the removed C");
    // A window after the floor is served again.
    let at = gone + 1_000;
    while now_ms() <= at {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    members
        .push_to("a", &one_sample("l3_a_only", at, 3.0))
        .await;
    members.base.settle().await;
    members
        .base
        .served("l3_a_only", gone + 1_500, Some(1_000))
        .await;
    assert_eq!(samples(), before, "a samples call to the removed C");
    members.finish().await;
}

/// The read cache of an H2m server, its poll running.
async fn m_cache(
    db: &str,
    peers: Option<&Arc<Peers>>,
) -> (Arc<ReadCache>, tokio::task::JoinHandle<()>) {
    let config = ReadCacheConfig {
        budget_bytes: 64 << 20,
        tenant_share_pct: 100,
        clustered: false,
    };
    let mut cache = ReadCache::new(config);
    if let Some(peers) = peers {
        cache = cache.with_peers(Arc::new(
            PeerEntries::new(Arc::clone(peers), recent_defaults().0, peer_limit())
                .with_clock(ManualClock::new() as Arc<dyn PeerClock>),
        ));
    }
    let cache = Arc::new(cache);
    let poll = read_cache::spawn_poll_loop(
        Arc::clone(&cache),
        ChClient::new(test_config(db)).await.expect("connect"),
        db.to_string(),
        None,
        Arc::new(LevelSlot::new()),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    while !cache.identity_fresh() {
        assert!(
            Instant::now() < deadline,
            "the read cache never read the identity"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (cache, poll)
}

/// `query` over `params` through `cache` on an engine without the memory route.
async fn fill(
    rig: &H2,
    cache: &ReadCache,
    query: &str,
    params: MetricQueryParams,
) -> read_cache::Answer {
    let label_cache = rig.cache.as_ref().expect("settled");
    label_cache.refresh().await.expect("refresh");
    let comment = rig.comment("fill");
    let engine = rig.engine(false, None, &comment, None, None).await;
    let expr = pulsus_promql::parse(query).expect("parse");
    let whole = engine.compile_whole(&expr, &params);
    let key = CacheKey::new(
        rig.tenant.clone(),
        query,
        &params,
        engine.lookback_ms(),
        whole.resolution_ms(),
    )
    .with_levels_id(whole.levels_id());
    let req = RangeRequest {
        key,
        query,
        params: params.clone(),
        facts: whole.facts().expect("the plan facts"),
        retention_floor_ms: Some(i64::MIN),
        sweep_time_ms: label_cache.sweep_time_ms(&rig.tenant),
    };
    answer_range_on(cache, &engine, &rig.tenant, &expr, &whole, req)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"))
}

/// **C5b**: a copy through the production listener. B is built by
/// `start_membership` with the slot `run` fills; it is the only other
/// member keeping the entry, and A copies it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c5b_a_copy_through_the_production_listener() {
    skip_unless_live!();
    let mut rig = h2(&promql_recent_dbs::C5B, 4, now_ms() - 3_600_000).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    let all = m_list(&["a", "b"]);
    let mut a_node = MNode::start(&rig.db, "a", &all).await;
    let b_config = pulsus_config::Config {
        mode: pulsus_config::Mode::All,
        peers: all.iter().map(|(n, x)| format!("{n}={x}")).collect(),
        peer_self: Some("b".to_string()),
        ..pulsus_config::Config::default()
    };
    let b_store = crate::serve::recent_store_for(&b_config).expect("the store is on");
    let b_slot: Arc<std::sync::OnceLock<Arc<ReadCache>>> = Arc::new(std::sync::OnceLock::new());
    let (b_peers, b_tasks) = crate::serve::start_membership_with(
        &b_config,
        Some(&b_store),
        None,
        None,
        Arc::new(|| true),
        &b_slot,
        &Arc::new(std::sync::OnceLock::new()),
        pulsus_recent::members::Timings::for_tests(),
        None,
    )
    .await
    .expect("binds")
    .expect("membership is on");
    // A runs B's build: a member with another build is not asked.
    a_node.build = b_peers.own().build;
    a_node.restart_peers(&all).await;
    push_via(&a_node.writer, &rig.tenant, &f60(at_ms)).await;
    rig.settle().await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !(a_node.fresh() && b_peers.view().accepted) {
        assert!(Instant::now() < deadline, "A and B never became ready");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // `run`'s path fills the slot the listener answers from.
    let (cache_b, poll_b) = m_cache(&rig.db, None).await;
    assert!(
        b_slot.set(Arc::clone(&cache_b)).is_ok(),
        "the slot was empty"
    );
    let (cache_a, poll_a) = m_cache(&rig.db, Some(&a_node.peers)).await;
    let (cache_o, poll_o) = m_cache(&rig.db, None).await;
    let params = range(at_ms - 3_600_000, at_ms, 15_000);
    let kept = fill(&rig, &cache_b, S10_QUERY, params.clone()).await;
    assert_eq!(kept.header, Header::Miss, "B keeps the entry");
    let ok = a_node.peers.calls_total("b", Call::Cache, CallResult::Ok);
    let copies = cache_a.snapshot().copies_total;
    rig.route = Arc::clone(&a_node.route);
    let rc = rig.comment("r");
    let engine = rig.engine(true, None, &rc, None, None).await;
    let expr = pulsus_promql::parse(S10_QUERY).expect("parse");
    let whole = engine.compile_whole(&expr, &params);
    let key = CacheKey::new(
        rig.tenant.clone(),
        S10_QUERY,
        &params,
        engine.lookback_ms(),
        whole.resolution_ms(),
    )
    .with_levels_id(whole.levels_id());
    let req = RangeRequest {
        key,
        query: S10_QUERY,
        params: params.clone(),
        facts: whole.facts().expect("the plan facts"),
        retention_floor_ms: Some(i64::MIN),
        sweep_time_ms: rig
            .cache
            .as_ref()
            .expect("settled")
            .sweep_time_ms(&rig.tenant),
    };
    let recent = answer_range_on(&cache_a, &engine, &rig.tenant, &expr, &whole, req)
        .await
        .expect("A answers");
    assert_eq!(recent.header, Header::Hit, "A copied the entry");
    assert_eq!(
        a_node.peers.calls_total("b", Call::Cache, CallResult::Ok),
        ok + 1,
        "A's cache call to B"
    );
    assert_eq!(
        cache_a.snapshot().copies_total,
        copies + 1,
        "A installed the copy"
    );
    let control = fill(&rig, &cache_o, S10_QUERY, params.clone()).await;
    let rb = encode_range(recent.result, recent.annotations, S10_QUERY, params.clone()).await;
    let ob = encode_range(control.result, control.annotations, S10_QUERY, params).await;
    assert!(
        rb == ob,
        "A and O differ\nA: {}\nO: {}",
        String::from_utf8_lossy(&rb),
        String::from_utf8_lossy(&ob)
    );
    for task in b_tasks.into_iter().chain([poll_a, poll_b, poll_o]) {
        task.abort();
    }
    a_node.stop().await;
    a_node.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&rig.bootstrap, &rig.db).await;
    rig.writer.shutdown(Duration::from_secs(5)).await;
}

/// A server state over `db` whose PromQL handlers answer through
/// `route` (none: from ClickHouse) and `cache`.
async fn m_state(
    rig: &H2,
    route: Option<Arc<RecentRoute>>,
    cache: Arc<ReadCache>,
) -> crate::app::AppState {
    let mut config = pulsus_config::Config::default();
    let ch = test_config(&rig.db);
    config.clickhouse.server = ch.server.clone();
    config.clickhouse.http_port = ch.http_port;
    config.clickhouse.database = rig.db.clone();
    let pool = pulsus_clickhouse::ChPool::connect(crate::chconfig::conn_config_from(&config))
        .await
        .expect("the pool");
    let label_cache = Arc::new(std::sync::OnceLock::new());
    let _ = label_cache.set(Arc::clone(rig.cache.as_ref().expect("settled")));
    let read_cache = Arc::new(std::sync::OnceLock::new());
    let _ = read_cache.set(cache);
    crate::app::AppState {
        pool: Arc::new(tokio::sync::RwLock::new(Some(Arc::new(pool)))),
        retention_days: Arc::new(std::sync::OnceLock::from(30)),
        config: Arc::new(config),
        metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
            .build_recorder()
            .handle(),
        build: crate::app::BuildInfo::from_build_env(),
        writer: Arc::new(crate::ingest::WriterSink::new(Arc::new(
            std::sync::OnceLock::new(),
        ))),
        metric_writer: Arc::new(crate::ingest::MetricWriterSink::new(Arc::new(
            std::sync::OnceLock::new(),
        ))),
        profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
            std::sync::OnceLock::new(),
        ))),
        trace_writer: Arc::new(crate::ingest::TraceWriterSink::new(Arc::new(
            std::sync::OnceLock::new(),
        ))),
        label_cache,
        rollup_levels: Arc::new(LevelSlot::new()),
        graph_target: pulsus_read::GraphTargetCache::default(),
        read_cache,
        eval_gate: Arc::new(pulsus_read::EvalGate::new(4)),
        started_at: std::time::SystemTime::now(),
        tail: Arc::new(crate::app::TailRuntime::for_tests()),
        request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
        recent: route,
    }
}

/// One request through a PromQL handler of `state`, under `comment`:
/// its status, `X-Pulsus-Recent` and `X-Pulsus-Read-Cache`, and body.
async fn via_handler(
    state: &crate::app::AppState,
    comment: &str,
    pairs: Vec<(String, String)>,
    range: bool,
) -> (u16, Option<String>, Option<String>, Vec<u8>) {
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let headers = axum::http::HeaderMap::new();
    let res = crate::request_id::scoped(comment.to_string(), async {
        if range {
            super::handlers::query_range_impl(state.clone(), &tenant, &headers, pairs, None).await
        } else {
            super::handlers::query_impl(state.clone(), &tenant, &headers, pairs, None).await
        }
    })
    .await
    .unwrap_or_else(axum::response::IntoResponse::into_response);
    let header = |name: &str| {
        res.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let (recent, cached) = (header("x-pulsus-recent"), header("x-pulsus-read-cache"));
    let status = res.status().as_u16();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .expect("the body")
        .to_vec();
    (status, recent, cached, body)
}

/// **L6**: two servers are cut apart while a new one joins on each side.
/// A sample that A takes then is in B's answer, from ClickHouse: B has not
/// stopped counting on A's memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l6_a_push_to_a_server_cut_off_during_a_join_is_in_the_answer() {
    skip_unless_live!();
    let db = &promql_recent_dbs::L6;
    let base = h2(db, 4, now_ms() - 3_600_000).await;
    let all = m_list(&["a", "b", "c", "d"]);
    let nodes = vec![
        MNode::start(&base.db, "a", &m_sub(&all, &["a", "b", "d"])).await,
        MNode::start(&base.db, "b", &m_sub(&all, &["a", "b", "c"])).await,
    ];
    let mut members = H2m { base, nodes, all };
    members.wait_fresh().await;
    members.node("a").peers.block_outbound("b");
    members.node("b").peers.block_outbound("a");
    members.node("a").peers.block_outbound("c");
    members.node("b").peers.block_outbound("d");
    for (name, near, far) in [("c", "b", ["a", "d"]), ("d", "a", ["b", "c"])] {
        let own = m_sub(&members.all, &[name]);
        members.node(near).peers.block_outbound(name);
        let joined = MNode::start(&members.base.db, name, &own).await;
        while !joined.fresh() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for other in far {
            joined.peers.block_outbound(other);
        }
        members.node(near).peers.unblock_outbound(name);
        members.nodes.push(joined);
    }
    // Twice the time after which a majority would remove A.
    let fail_ms = pulsus_recent::members::Timings::for_tests().fail_ms;
    tokio::time::sleep(Duration::from_millis(2 * fail_ms as u64)).await;
    let at = now_ms();
    members
        .push_to("a", &one_sample("l6_a_only", at, 3.0))
        .await;
    members.base.settle().await;
    members.on("b");
    let (body, moved) = members
        .base
        .pair("l6_a_only", at, Some(1_000), None, Expect::Declined(1))
        .await;
    assert_eq!(moved, [(Outcome::Peers.label(), 1)]);
    assert!(body.text().contains("l6_a_only"), "{}", body.text());
    members.finish().await;
}

/// **L5**: one view per request. The handler takes the view once; a member
/// marked `left` right after is still asked by that request, through its
/// copy and its tail, and not by the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l5_a_request_uses_the_view_its_handler_took() {
    skip_unless_live!();
    let mut members = h2m(&promql_recent_dbs::L5).await;
    let at_ms = now_ms().div_euclid(15_000) * 15_000;
    // C holds a third of every series.
    let series = f60(at_ms);
    for (i, one_series) in series.iter().enumerate() {
        members
            .push_to(["a", "b", "c"][i % 3], std::slice::from_ref(one_series))
            .await;
    }
    members.base.settle().await;
    let (cache_a, poll_a) = m_cache(&members.base.db, Some(&members.node("a").peers)).await;
    let (cache_b, poll_b) = m_cache(&members.base.db, None).await;
    let (cache_o, poll_o) = m_cache(&members.base.db, None).await;
    let _ = members.node("b").read_cache.set(Arc::clone(&cache_b));
    let state_a = m_state(
        &members.base,
        Some(Arc::clone(&members.node("a").route)),
        Arc::clone(&cache_a),
    )
    .await;
    let state_o = m_state(&members.base, None, Arc::clone(&cache_o)).await;
    // The hook: right after A's handler takes its view, C is marked left.
    {
        // C does not learn of its removal, so it does not come back.
        members.node("c").peers.freeze_map(true);
        let a_peers = Arc::clone(&members.node("a").peers);
        let hook_on = Arc::clone(&members.node("a").peers);
        hook_on.on_request_view(Arc::new(move || a_peers.force_left("c")));
    }
    let c_served = |m: &H2m, r: ServedResult| m.node("c").peers.served_total(r);
    let pair = |query: &str, at: i64| {
        vec![
            ("query".to_string(), query.to_string()),
            ("time".to_string(), format!("{}", at / 1000)),
            ("lookback_delta".to_string(), "15s".to_string()),
        ]
    };
    let range_pairs = |query: &str| {
        vec![
            ("query".to_string(), query.to_string()),
            (
                "start".to_string(),
                format!("{}", (at_ms - 3_600_000) / 1000),
            ),
            ("end".to_string(), format!("{}", at_ms / 1000)),
            ("step".to_string(), "15".to_string()),
        ]
    };
    // (i) instant: the first request still asks C, the next does not.
    let at = at_ms - 15_000;
    let ok0 = c_served(&members, ServedResult::Ok);
    let (rc, oc) = (members.base.comment("r"), members.base.comment("o"));
    let (rs, rrecent, _, rb) = via_handler(&state_a, &rc, pair(S1_QUERY, at), false).await;
    let (os, _, _, ob) = via_handler(&state_o, &oc, pair(S1_QUERY, at), false).await;
    assert_eq!((rs, os), (200, 200), "(i) first");
    assert_eq!(rrecent.as_deref(), Some("served"), "(i) first");
    assert!(rb == ob, "(i) first: A and O differ");
    assert_eq!(
        c_served(&members, ServedResult::Ok),
        ok0 + 1,
        "(i) first: C asked"
    );
    members.base.sent.lock().expect("sent").push(Sent {
        query: S1_QUERY.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Served,
    });
    let calls = |members: &H2m| {
        ServedResult::ALL
            .iter()
            .map(|r| c_served(members, *r))
            .sum::<u64>()
    };
    let before = calls(&members);
    let (rc, oc) = (members.base.comment("r"), members.base.comment("o"));
    let (rs, rrecent, _, rb) = via_handler(&state_a, &rc, pair(S1_QUERY, at), false).await;
    let (os, _, _, ob) = via_handler(&state_o, &oc, pair(S1_QUERY, at), false).await;
    assert_eq!((rs, os), (200, 200), "(i) second");
    assert_eq!(rrecent.as_deref(), Some("incomplete"), "(i) second");
    assert!(rb == ob, "(i) second: A and O differ");
    assert_eq!(calls(&members), before, "(i) second: C asked");
    members.base.sent.lock().expect("sent").push(Sent {
        query: S1_QUERY.to_string(),
        recent: rc,
        control: oc,
        expect: Expect::Declined(1),
    });
    // C back as a member for (ii).
    let all = members.all.clone();
    let abc = m_sub(&all, &["a", "b", "c"]);
    members.node_mut("c").restart_peers(&abc).await;
    members.wait_fresh().await;
    wait_for("A asks c again", || members.node("a").asks("c")).await;
    // (ii) a copy from B, held until C's cache answer is counted.
    let filled = fill(
        &members.base,
        &cache_b,
        S10_QUERY,
        range(at_ms - 3_600_000, at_ms, 15_000),
    )
    .await;
    assert_eq!(filled.header, Header::Miss, "B keeps the entry");
    let hold = Arc::new(tokio::sync::Notify::new());
    members.node_mut("b").hold = Some(Arc::clone(&hold));
    members.node_mut("b").serve().await;
    let absent0 = c_served(&members, ServedResult::Absent);
    let ok0 = c_served(&members, ServedResult::Ok);
    let copies0 = cache_a.snapshot().copies_total;
    let release = {
        let (c_peers, hold) = (Arc::clone(&members.node("c").peers), Arc::clone(&hold));
        tokio::spawn(async move {
            let until = Instant::now() + Duration::from_secs(2);
            while c_peers.served_total(ServedResult::Absent) == absent0 {
                assert!(Instant::now() < until, "(ii): C's cache call never came");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            loop {
                hold.notify_waiters();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    let (rc, oc) = (members.base.comment("r"), members.base.comment("o"));
    let (rs, _, rcache, rb) = via_handler(&state_a, &rc, range_pairs(S10_QUERY), true).await;
    let (os, _, _, ob) = via_handler(&state_o, &oc, range_pairs(S10_QUERY), true).await;
    let released = !release.is_finished();
    release.abort();
    let _ = release.await;
    assert!(released, "(ii): C's cache call never came");
    assert_eq!((rs, os), (200, 200), "(ii)");
    assert_eq!(rcache.as_deref(), Some("hit"), "(ii): A copied");
    assert!(rb == ob, "(ii): A and O differ");
    assert_eq!(
        c_served(&members, ServedResult::Absent),
        absent0 + 1,
        "(ii): the copy asked C"
    );
    assert_eq!(
        cache_a.snapshot().copies_total,
        copies0 + 1,
        "(ii): A installed the copy"
    );
    assert_eq!(
        c_served(&members, ServedResult::Ok),
        ok0 + 1,
        "(ii): the tail asked C"
    );
    let _ = (rc, oc);
    members.node_mut("b").hold = None;
    members.node_mut("b").serve().await;
    // (iii) a local hit: its tail asks C.
    members.node_mut("c").restart_peers(&abc).await;
    members.wait_fresh().await;
    wait_for("A asks c again", || members.node("a").asks("c")).await;
    let ok0 = c_served(&members, ServedResult::Ok);
    let (rc, oc) = (members.base.comment("r"), members.base.comment("o"));
    let (rs, _, rcache, rb) = via_handler(&state_a, &rc, range_pairs(S10_QUERY), true).await;
    let (os, _, _, ob) = via_handler(&state_o, &oc, range_pairs(S10_QUERY), true).await;
    assert_eq!((rs, os), (200, 200), "(iii)");
    assert_eq!(rcache.as_deref(), Some("hit"), "(iii): a local hit");
    assert!(rb == ob, "(iii): A and O differ");
    assert_eq!(
        c_served(&members, ServedResult::Ok),
        ok0 + 1,
        "(iii): the tail asked C"
    );
    let _ = (rc, oc);
    for poll in [poll_a, poll_b, poll_o] {
        poll.abort();
    }
    members.finish().await;
}

// -- issue #989 step 0, C4: the PromQL compiler baseline, from memory -------

const C4_GOLDEN: &str = include_str!("../../../pulsus-read/tests/golden/promql_compiler/c4.tsv");

/// §3.1's `m_total{job="x",i}` in `org` (`t2` with one more, `g`), 15 s
/// over the 10 minutes before `at_ms`.
fn c4_series(org: &str, at_ms: i64) -> Vec<Push> {
    let pods: &[&str] = if org.is_empty() {
        &["a", "b", "c", "d", "e", "f"]
    } else {
        &["a", "b", "c", "d", "e", "f", "g"]
    };
    let k0 = if org.is_empty() { 1 } else { 2 };
    pods.iter()
        .enumerate()
        .map(|(pod_index, pod)| Push {
            metric: "m_total".to_string(),
            labels: lbl(&[("i", pod), ("job", "x")]),
            floats: (1..=40)
                .map(|step_index| {
                    let value = (step_index * (k0 + pod_index as i64)) as f64;
                    (at_ms - 600_000 + step_index * 15_000, value.to_bits())
                })
                .collect(),
            ..Default::default()
        })
        .collect()
}

/// An instant body with its evaluation time as `T`, and its sha256.
fn c4_digest(bytes: &[u8]) -> String {
    let mut json: serde_json::Value = serde_json::from_slice(bytes).expect("a JSON body");
    if let Some(result) = json["data"]["result"].as_array_mut() {
        assert!(!result.is_empty(), "a series: {json}");
        for one_series in result {
            one_series["value"][0] = serde_json::json!("T");
        }
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(json.to_string().as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// C4's records: two queries in both tenants, each served from memory.
async fn c4_records() -> Vec<String> {
    let at_ms = anchor();
    let mut rig = h2(&promql_recent_dbs::C4, 4, now_ms() - 3_600_000).await;
    let tenant = |org: &str| {
        let header =
            (!org.is_empty()).then(|| axum::http::HeaderValue::from_str(org).expect("header"));
        Tenant::from_header(header.as_ref(), false).expect("a tenant")
    };
    for org in ["", "t2"] {
        push_via(&rig.writer, &tenant(org), &c4_series(org, at_ms)).await;
    }
    rig.settle().await;
    let cache = rig.cache.as_ref().expect("settled");
    for org in ["", "t2"] {
        cache.refresh_tenant(&tenant(org)).await.expect("a pass");
    }
    let mut out = Vec::new();
    for query in [
        r#"m_total{job="x"}"#,
        r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
    ] {
        for org in ["", "t2"] {
            // `served_as` requires the memory route to answer: `served` +1.
            let body = rig.served_as(&tenant(org), query, at_ms).await;
            out.push(format!(
                "c4\t{query}\t'{org}'\t{}\tserved",
                c4_digest(&body.bytes)
            ));
        }
    }
    rig.finish().await;
    out
}

/// **C4**: the memory route's answers and outcome are main's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn c4_the_memory_route_answers_as_main() {
    skip_unless_live!();
    let got = c4_records().await;
    let want: Vec<&str> = C4_GOLDEN.lines().collect();
    assert_eq!(got, want, "c4.tsv");
}

/// Writes `c4.tsv` from this tree's code.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "regenerates the expected file"]
async fn c4_regenerate() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let out = c4_records().await;
    std::fs::write(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../pulsus-read/tests/golden/promql_compiler/c4.tsv"
        ),
        out.join("\n") + "\n",
    )
    .expect("write c4.tsv");
}
