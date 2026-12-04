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
}

/// The shared test sets' histogram shape — buckets `[1, 2, 1]`, count 4,
/// sum 5 — scaled to `count`.
fn histogram(t: i64, count: u64) -> Histogram {
    let n = (count / 4).max(1);
    Histogram {
        count: Some(HistogramCount::Int(4 * n)),
        sum: 5.0 * n as f64,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: Some(HistogramCount::Int(0)),
        positive_spans: vec![BucketSpan {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![n as i64, n as i64, -(n as i64)],
        timestamp: t,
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
                .map(|(t, bits)| Sample {
                    value: f64::from_bits(*bits),
                    timestamp: *t,
                })
                .collect(),
            histograms: self
                .hists
                .iter()
                .enumerate()
                .map(|(j, t)| histogram(*t, self.hist_counts.get(j).copied().unwrap_or(4)))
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
/// one more label `rep="<n>"`, `n` the number of earlier matches; every
/// other entry is unchanged. The writer derives the id from name and
/// labels, so without this two such entries would become one series.
fn distinct(series: Vec<Push>) -> Vec<Push> {
    let mut seen: HashMap<(String, Vec<(String, String)>), usize> = HashMap::new();
    series
        .into_iter()
        .map(|mut s| {
            let mut key_labels = s.labels.clone();
            key_labels.sort();
            let n = seen.entry((s.metric.clone(), key_labels)).or_insert(0);
            if *n > 0 {
                s.labels.push(("rep".to_string(), n.to_string()));
            }
            *n += 1;
            s
        })
        .collect()
}

fn from_answers(fx: Vec<answers_corpus::FixtureSeries>) -> Vec<Push> {
    fx.into_iter()
        .map(|s| Push {
            metric: s.metric.to_string(),
            labels: s.labels,
            floats: s.samples,
            hists: s.hist_samples,
            hist_counts: Vec::new(),
        })
        .collect()
}

fn from_grouped(fx: Vec<grouped_corpus::Series>) -> Vec<Push> {
    fx.into_iter()
        .map(|s| Push {
            metric: s.metric,
            labels: s.labels,
            floats: s.samples,
            hists: s.hist_samples,
            hist_counts: Vec::new(),
        })
        .collect()
}

fn from_seed(fx: Vec<pushed_rate_corpus::SeedSeries>) -> Vec<Push> {
    fx.into_iter()
        .map(|s| Push {
            metric: s.metric,
            labels: s.labels,
            floats: s.samples.iter().map(|(t, v)| (*t, v.to_bits())).collect(),
            hists: s.hist,
            hist_counts: Vec::new(),
        })
        .collect()
}

fn lbl(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// F-50's `m`: `m{job="j<i % 5>", i="<i>"}`, counters `(i + 1) * k * 0.1`
/// at `t - 40 s + 5 s * k`, `k = 0..=8`.
fn f50(t: i64) -> Vec<Push> {
    (0..50)
        .map(|i| Push {
            metric: "m".to_string(),
            labels: lbl(&[
                ("job", format!("j{}", i % 5).as_str()),
                ("i", i.to_string().as_str()),
            ]),
            floats: (0..=8)
                .map(|k| {
                    (
                        t - 40_000 + 5_000 * k,
                        ((i + 1) as f64 * k as f64 * 0.1).to_bits(),
                    )
                })
                .collect(),
            ..Default::default()
        })
        .collect()
}

/// C-S0: F-50's `m` and the series the E1-E30 shapes need.
fn c_s0(t: i64) -> Vec<Push> {
    let stamp = |k: i64| t - 40_000 + 5_000 * k;
    let mut out = f50(t);
    let mut j = 0u32;
    for status in ["200", "500"] {
        for inst in 0..4 {
            j += 1;
            let resets = status == "500" && inst == 1;
            out.push(Push {
                metric: "http_requests_total".to_string(),
                labels: lbl(&[("status", status), ("instance", &format!("i{inst}"))]),
                floats: (0..=8)
                    .map(|k| {
                        let n = if resets && k >= 5 { k - 5 } else { k };
                        (stamp(k), (f64::from(j) * n as f64 * 0.7).to_bits())
                    })
                    .collect(),
                ..Default::default()
            });
        }
    }
    for (g, gname) in ["one", "two"].iter().enumerate() {
        for i in 0..3 {
            out.push(Push {
                metric: "gauge_nan".to_string(),
                labels: lbl(&[("g", gname), ("i", &i.to_string())]),
                floats: (0..=8)
                    .map(|k| {
                        let bits = if k == 8 && *gname == "two" && i == 0 {
                            NAN_BITS
                        } else if k == 8 && *gname == "one" && i == 1 {
                            (-0.0f64).to_bits()
                        } else {
                            (10.0 * g as f64 + i as f64 + k as f64 * 0.25).to_bits()
                        };
                        (stamp(k), bits)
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
                    .map(|k| {
                        (
                            stamp(k),
                            ((li + 1) as f64 * k as f64 * (inst + 1) as f64).to_bits(),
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
            .map(|k| {
                let bits = if k == 8 {
                    STALE_NAN_BITS
                } else {
                    (k as f64).to_bits()
                };
                (stamp(k), bits)
            })
            .collect(),
        ..Default::default()
    });
    out
}

/// E1-E30.
const E: [&str; 30] = [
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
}

#[derive(Debug, Clone)]
struct Sent {
    query: String,
    r: String,
    o: String,
    expect: Expect,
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
}

async fn h2(db: &pulsus_testkit::TestDb, slots: usize) -> H2 {
    let db = db.name().to_string();
    let (bootstrap, admin) = fresh_database(&db).await;
    let store = Arc::new(PromqlStore::new(StoreConfig {
        budget_bytes: 256 << 20,
        started_ms: now_ms() - 3_600_000,
    }));
    let writer = MetricWriter::new_with_recent(
        Arc::new(ChClient::new(test_config(&db)).await.expect("connect")),
        &pulsus_config::WriterConfig::default(),
        pulsus_model::ACTIVITY_BUCKET_MS,
        MetricWriterTables::metrics_default(),
        Arc::clone(&store),
    );
    let route = Arc::new(RecentRoute::new(Arc::clone(&store), slots, 16 << 20, None));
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
    for (i, o) in Outcome::ALL.iter().enumerate() {
        out[i] = route.outcome_total(*o);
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
    for (i, s) in series.iter().enumerate() {
        let n = s.floats.len() + s.hists.len();
        if samples + n > 10_000 && i > start {
            chunks.push(&series[start..i]);
            (start, samples) = (i, 0);
        }
        samples += n;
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
    ) -> MetricsEngine {
        let mut e = MetricsEngine::new(
            ChClient::new(test_config(&self.db)).await.expect("connect"),
            Arc::clone(self.cache.as_ref().expect("settled")),
            engine_config(&self.db, true),
        )
        .with_query_log_comment(comment);
        if let Some(ms) = lookback_ms {
            e = e.with_lookback_ms(ms);
        }
        if recent {
            e = e.with_recent(Arc::clone(&self.route));
            if let Some(hook) = &self.check_hook {
                e = e.with_recent_check_hook(Arc::clone(hook));
            }
        }
        if let Some(h) = hook {
            e = e.with_recent_eval_hook(h);
        }
        e
    }

    /// One request's body, as `run_query` encodes it.
    async fn ask(
        engine: &MetricsEngine,
        tenant: &Tenant,
        query: &str,
        t: i64,
        limit: Option<usize>,
    ) -> Body {
        let expr = pulsus_promql::parse(query).expect("parse");
        let p = MetricQueryParams {
            start_ms: t,
            end_ms: t,
            step_ms: 0,
        };
        match engine.query(tenant, &expr, &p).await {
            Ok((result, annotations)) => {
                let shape = ResponseShape {
                    ordered: pulsus_promql::expr_is_sort_root(&expr),
                    limit,
                    stats_requested: false,
                };
                let res = query_response_annotated(result, None, t, query, annotations, shape);
                Body {
                    ok: true,
                    bytes: axum::body::to_bytes(res.into_body(), usize::MAX)
                        .await
                        .expect("the body")
                        .to_vec(),
                }
            }
            Err(e) => Body {
                ok: false,
                bytes: format!("{e:?}").into_bytes(),
            },
        }
    }

    /// R then O for `query` at `t`; asserts their bodies are identical and
    /// returns R's body and the outcomes R's request moved.
    async fn pair(
        &self,
        query: &str,
        t: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> (Body, Vec<(&'static str, u64)>) {
        self.pair_as(&self.tenant, query, t, lookback_ms, limit, expect)
            .await
    }

    /// [`H2::pair`] as `tenant`.
    async fn pair_as(
        &self,
        tenant: &Tenant,
        query: &str,
        t: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> (Body, Vec<(&'static str, u64)>) {
        assert!(
            now_ms() - t < 300_000,
            "{query}: the test set is older than 5 minutes, past what the store vouches for"
        );
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let before = outcomes(&self.route);
        let r = Self::ask(
            &self.engine(true, lookback_ms, &rc, None).await,
            tenant,
            query,
            t,
            limit,
        )
        .await;
        let after = outcomes(&self.route);
        let o = Self::ask(
            &self.engine(false, lookback_ms, &oc, None).await,
            tenant,
            query,
            t,
            limit,
        )
        .await;
        assert!(r.ok, "{query}: R failed: {}", r.text());
        assert!(
            r == o,
            "{query}: R and O differ\nR: {}\nO: {}",
            r.text(),
            o.text()
        );
        self.sent.lock().expect("sent").push(Sent {
            query: query.to_string(),
            r: rc,
            o: oc,
            expect,
        });
        (r, moved(&before, &after))
    }

    /// **served(q)**: identical bodies, `served` +1 and nothing else moved;
    /// the statement counts are checked by [`H2::check_statements`].
    async fn served(&self, query: &str, t: i64, lookback_ms: Option<i64>) -> Body {
        self.served_limit(query, t, lookback_ms, None, Expect::Served)
            .await
    }

    async fn served_limit(
        &self,
        query: &str,
        t: i64,
        lookback_ms: Option<i64>,
        limit: Option<usize>,
        expect: Expect,
    ) -> Body {
        let observed = self.route.request_bytes().snapshot().count;
        let (body, moved) = self.pair(query, t, lookback_ms, limit, expect).await;
        assert_eq!(moved, [("served", 1)], "{query}: the outcomes moved");
        assert_eq!(
            self.route.request_bytes().snapshot().count,
            observed + 1,
            "{query}: one request-bytes observation"
        );
        body
    }

    /// **served(q)** as `tenant`; R's body.
    async fn served_as(&self, tenant: &Tenant, query: &str, t: i64) -> Body {
        let (body, moved) = self
            .pair_as(tenant, query, t, LOOKBACK_15S, None, Expect::Served)
            .await;
        assert_eq!(moved, [("served", 1)], "{query}: the outcomes moved");
        body
    }

    /// **declined(q, outcome, n)**: identical bodies, `outcome` +1 and
    /// nothing else; `n` statements each, `None` for O's own count.
    async fn declined(
        &self,
        query: &str,
        t: i64,
        lookback_ms: Option<i64>,
        outcome: Outcome,
        n: Option<u64>,
    ) {
        let expect = n.map_or(Expect::DeclinedAsO, Expect::Declined);
        let (_, moved) = self.pair(query, t, lookback_ms, None, expect).await;
        assert_eq!(moved, [(outcome.label(), 1)], "{query}: the outcomes moved");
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
                .map(|r| {
                    let mut f = r.rsplitn(3, ' ');
                    let open: u64 = f
                        .next()
                        .and_then(|v| v.parse().ok())
                        .expect("an open count");
                    let n: u64 = f.next().and_then(|v| v.parse().ok()).expect("a count");
                    (f.next().expect("a comment").to_string(), n, open)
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
            .flat_map(|s| [s.r.clone(), s.o.clone()])
            .collect();
        let counts = self.statement_counts(&comments).await;
        let n = |c: &str| counts.get(c).copied().unwrap_or(0);
        for s in &sent {
            let (r, o) = (n(&s.r), n(&s.o));
            match s.expect {
                Expect::Served => {
                    assert_eq!(r, 0, "{}: R sent {r} statements", s.query);
                    assert!(o >= 1, "{}: O sent none", s.query);
                }
                Expect::ServedAnyO => assert_eq!(r, 0, "{}: R sent {r} statements", s.query),
                Expect::Declined(want) => {
                    assert_eq!(r, want, "{}: R's statements", s.query);
                    assert_eq!(o, want, "{}: O's statements", s.query);
                }
                Expect::DeclinedAsO => {
                    assert_eq!(r, o, "{}: R sent {r}, O sent {o}", s.query);
                    assert!(o >= 1, "{}: O sent none", s.query);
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
fn modifier_queries(t: i64) -> Vec<String> {
    let at_s = (t - 30_000) / 1000;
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
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S0A, 4).await;
    h.push(&distinct(from_answers(answers_corpus::fixture(t))))
        .await;
    h.settle().await;
    let mut queries = answers_corpus::differential_queries(t);
    queries.extend(modifier_queries(t));
    let mut served = 0;
    for q in &queries {
        if q.contains("__name__=~") {
            h.declined(q, t, None, Outcome::Resolution, None).await;
        } else {
            h.served(q, t, None).await;
            served += 1;
        }
    }
    assert_eq!(served, queries.len() - 1, "one fan-out query declines");
    h.finish().await;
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
    let t = anchor();
    let from = t - 900_000;
    let mut h = h2(&promql_recent_dbs::S0B, 4).await;
    let (edges, repeats) = pushed_rate_corpus::sample_edge_corpus(t);
    let mut fx = pushed_rate_corpus::cpu_corpus(t);
    fx.extend(pushed_rate_corpus::edge_corpus(t));
    fx.extend(pushed_rate_corpus::histogram_corpora(t));
    fx.extend(edges);
    let fx: Vec<Push> = distinct(from_seed(fx))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    h.push(&fx).await;
    let repeats: Vec<Push> = from_seed(repeats)
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    h.push(&repeats).await;
    h.settle().await;
    let queries = rate_queries();
    assert_eq!(queries.len(), 1 + 60 + 8 + 6 + 30);
    for q in &queries {
        h.served(q, t, None).await;
    }
    h.finish().await;
}

/// **S0c**: every multi-name query declines (`resolution`), leaving today's
/// answer and statement count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0c_the_multi_name_set_declines() {
    skip_unless_live!();
    let t = anchor();
    let from = t - 900_000;
    let mut h = h2(&promql_recent_dbs::S0C, 4).await;
    let fx: Vec<Push> = distinct(from_seed(multi_name_corpus::multi_name_corpus(t)))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    h.push(&fx).await;
    h.settle().await;
    let mut queries: Vec<&str> = multi_name_corpus::QUERIES.to_vec();
    queries.extend([
        "min({__name__=~\"node_nan_.+\"})",
        "max({__name__=~\"node_nan_.+\"})",
        "sum(rate({__name__=~\"hmix_.+\"}[5m]))",
    ]);
    for q in queries {
        h.declined(q, t, None, Outcome::Resolution, None).await;
    }
    h.finish().await;
}

/// **S0d**: the twelve grouped combinations, served from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0d_the_grouped_set_is_served_from_memory() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S0D, 4).await;
    h.push(&distinct(from_grouped(grouped_corpus::wide_corpus(t))))
        .await;
    h.settle().await;
    for q in grouped_corpus::twelve_queries() {
        h.served(&q, t, None).await;
    }
    h.finish().await;
}

/// **S0e**: E1-E30, served from memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0e_the_thirty_shapes_are_served_from_memory() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S0E, 4).await;
    h.push(&c_s0(t)).await;
    h.settle().await;
    for q in E {
        if q == "absent(no_such_metric)" {
            h.served_limit(q, t, LOOKBACK_15S, None, Expect::ServedAnyO)
                .await;
        } else {
            h.served(q, t, LOOKBACK_15S).await;
        }
    }
    h.finish().await;
}

/// The series a vector or matrix body holds.
fn series_in(body: &Body) -> usize {
    let v: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
    v["data"]["result"]
        .as_array()
        .expect("a result array")
        .len()
}

/// **S0f**: a cutting `limit` cuts the memory route's answer where it cuts
/// today's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0f_a_cutting_limit_cuts_the_same_series() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S0F, 4).await;
    h.push(&c_s0(t)).await;
    h.settle().await;
    for (q, n) in [
        ("sort_desc(m)", 3),
        ("m", 7),
        ("sum by (job) (rate(m[30s]))", 2),
        ("max by (status) (http_requests_total)", 1),
        ("topk(3, m)", 2),
        ("m[30s]", 5),
    ] {
        let body = h
            .served_limit(q, t, LOOKBACK_15S, Some(n), Expect::Served)
            .await;
        assert_eq!(series_in(&body), n, "{q}: the series kept");
        assert!(
            body.text().contains("results truncated due to limit"),
            "{q}: {}",
            body.text()
        );
    }
    h.finish().await;
}

/// **S9b**: an uncertain insert in a selector's window declines the request
/// (`incomplete`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s9b_an_uncertain_insert_in_the_window_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S9B, 4).await;
    let fx: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "m".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..=8)
                .map(|k| (t - 40_000 + 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    h.push(&fx).await;
    h.settle().await;
    h.store.uncertain(&[Committed {
        tenant: "",
        received_ms: now_ms(),
        fingerprint: pulsus_model::Fingerprint::from_raw(1),
        name_prefix: 0,
        unix_milli: t - 5_000,
        value: Value::Float(1.0f64.to_bits()),
    }]);
    h.declined("sum(m)", t, LOOKBACK_15S, Outcome::Incomplete, Some(1))
        .await;
    h.finish().await;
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
            let mut s = gate.state.lock().expect("gate");
            match phase {
                EvalPhase::Before => {
                    s.before += 1;
                    gate.changed.notify_all();
                    while !s.released {
                        s = gate.changed.wait(s).expect("gate");
                    }
                }
                EvalPhase::After { cancelled } => {
                    s.after.push(cancelled);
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

/// **S13c**: with every slot taken, a request declines (`busy`) and is
/// answered by ClickHouse; the four holding the slots are served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13c_a_request_with_no_slot_free_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S13C, 4).await;
    h.push(&f50(t)).await;
    h.settle().await;
    let h = Arc::new(h);
    let gate = Arc::new(Gate::default());
    let before = outcomes(&h.route);
    let mut held = Vec::new();
    for _ in 0..4 {
        let h = Arc::clone(&h);
        let hook = gate.hook();
        held.push(tokio::spawn(async move {
            let rc = h.comment("r");
            let e = h.engine(true, LOOKBACK_15S, &rc, Some(hook)).await;
            (rc, H2::ask(&e, &h.tenant, S1_QUERY, t, None).await)
        }));
    }
    wait_for("every slot taken", || h.route.free_slots() == 0).await;
    gate.wait_until("four evaluations held", |s| s.before == 4)
        .await;
    h.declined(S1_QUERY, t, LOOKBACK_15S, Outcome::Busy, Some(1))
        .await;
    gate.release();
    let oc = h.comment("o");
    let o = H2::ask(
        &h.engine(false, LOOKBACK_15S, &oc, None).await,
        &h.tenant,
        S1_QUERY,
        t,
        None,
    )
    .await;
    for task in held {
        let (rc, r) = task.await.expect("the request");
        assert!(
            r == o,
            "a held request's answer\nR: {}\nO: {}",
            r.text(),
            o.text()
        );
        h.sent.lock().expect("sent").push(Sent {
            query: S1_QUERY.to_string(),
            r: rc,
            o: oc.clone(),
            expect: Expect::Served,
        });
    }
    assert_eq!(
        moved(&before, &outcomes(&h.route)),
        [("served", 4), ("busy", 1)],
        "four served, one busy"
    );
    let h = Arc::try_unwrap(h).ok().expect("one owner");
    h.finish().await;
}

/// **S13e**: a request dropped while its evaluation waits releases its slot
/// when the evaluation stops, the cancel reaching the evaluation's
/// checkpoint; nothing is counted for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13e_a_dropped_request_releases_its_slot() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S13E, 4).await;
    h.push(&f50(t)).await;
    h.settle().await;
    let h = Arc::new(h);
    let gate = Arc::new(Gate::default());
    let before = outcomes(&h.route);
    let task = {
        let h = Arc::clone(&h);
        let hook = gate.hook();
        tokio::spawn(async move {
            let rc = h.comment("r");
            let e = h.engine(true, LOOKBACK_15S, &rc, Some(hook)).await;
            H2::ask(&e, &h.tenant, S1_QUERY, t, None).await
        })
    };
    gate.wait_until("the evaluation held", |s| s.before == 1)
        .await;
    task.abort();
    let _ = task.await;
    assert_eq!(
        h.route.free_slots(),
        3,
        "the held evaluation keeps its slot"
    );
    gate.release();
    wait_for("the slot back", || h.route.free_slots() == 4).await;
    gate.wait_until("the evaluation stopped", |s| s.after == [true])
        .await;
    assert_eq!(
        moved(&before, &outcomes(&h.route)),
        [],
        "nothing counted for a dropped request"
    );
    // One pair, so the statement check reads something.
    h.served(S1_QUERY, t, LOOKBACK_15S).await;
    let h = Arc::try_unwrap(h).ok().expect("one owner");
    h.finish().await;
}

/// A series committed since the label cache's last pass is not in the
/// cache's list, so a memory answer would leave it out: the request
/// declines (`resolution`) until the next pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s17_a_series_newer_than_the_cache_pass_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S17, 4).await;
    let series = f50(t);
    h.push(&series[1..2]).await;
    h.settle().await;
    let q = "count(rate(m[30s]))";
    h.served(q, t, LOOKBACK_15S).await;
    h.push(&series[2..3]).await;
    h.declined(q, t, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    h.settle().await;
    h.served(q, t, LOOKBACK_15S).await;
    h.finish().await;
}

/// The merged series' vector counts against the request limit: 513
/// one-sample series at a 256 KiB limit hold about 340 KB once merged,
/// so the request declines before copying.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s18_the_merged_vector_counts_against_the_limit() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S18, 4).await;
    h.route = Arc::new(RecentRoute::new(Arc::clone(&h.store), 4, 256 * 1024, None));
    let samples: Vec<Push> = (0..513)
        .map(|i| Push {
            metric: "probe_load".into(),
            labels: lbl(&[
                ("pod", format!("app-{i}").as_str()),
                ("namespace", "production"),
                ("job", "node"),
                ("region", "west"),
            ]),
            floats: vec![(t, 3.0_f64.to_bits())],
            ..Default::default()
        })
        .collect();
    h.push(&samples).await;
    h.settle().await;
    h.declined(
        "count(probe_load)",
        t,
        LOOKBACK_15S,
        Outcome::OverLimitGather,
        None,
    )
    .await;
    h.finish().await;
}

/// A label cache pass that read its feed one commit behind lists the old
/// series only. A memory answer from that list would leave out the series
/// the store holds; the request declines (`resolution`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s19_a_pass_over_a_lagging_feed_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S19, 4).await;
    let series = f50(t);
    h.push(&series[1..2]).await;
    let q = "count(rate(m[30s]))";
    // The feed the cache reads: a copy of the landing table taken now,
    // so it misses the next commit.
    h.admin
        .execute(
            "CREATE TABLE lagging_feed ENGINE = Memory AS SELECT received_ms, kind, \
             fingerprint, org_id, metric_name, unix_milli, labels FROM metric_landing",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("the lagging feed");
    let mut cfg = cache_config(&h.db);
    cfg.landing_table = "lagging_feed".into();
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&h.db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    h.cache = Some(Arc::clone(&cache));
    h.served(q, t, LOOKBACK_15S).await;
    h.push(&series[2..3]).await;
    tokio::time::sleep(Duration::from_millis(2)).await;
    cache.refresh().await.expect("a pass over the lagging feed");
    h.declined(q, t, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    h.finish().await;
}

/// A pass that runs while the route reads cannot vouch for the list the
/// route resolved: the route resolves and checks against one snapshot,
/// and declines. The pass itself must succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s20_a_pass_during_resolution_cannot_vouch_for_the_old_list() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S20, 4).await;
    let series = f50(t);
    h.push(&series[1..2]).await;
    h.settle().await;
    let q = "count(rate(m[30s]))";
    h.served(q, t, LOOKBACK_15S).await;
    h.push(&series[2..3]).await;
    // After resolution, a full pass starts; the hook gives it 200 ms and
    // keeps its handle.
    let cache = Arc::clone(h.cache.as_ref().expect("settled"));
    let pass: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<_>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let rt = tokio::runtime::Handle::current();
    let hook: Arc<dyn Fn() + Send + Sync> = {
        let pass = Arc::clone(&pass);
        Arc::new(move || {
            let cache = Arc::clone(&cache);
            let handle = rt.spawn(async move { cache.refresh().await });
            *pass.lock().expect("pass") = Some(handle);
            std::thread::sleep(Duration::from_millis(200));
        })
    };
    let (rc, oc) = (h.comment("r"), h.comment("o"));
    let before = outcomes(&h.route);
    let r = H2::ask(
        &h.engine(true, LOOKBACK_15S, &rc, None)
            .await
            .with_recent_resolution_hook(hook),
        &h.tenant,
        q,
        t,
        None,
    )
    .await;
    let after = outcomes(&h.route);
    let handle = pass.lock().expect("pass").take().expect("the hook ran");
    tokio::time::timeout(Duration::from_secs(30), handle)
        .await
        .expect("the pass ended")
        .expect("the pass ran")
        .expect("the pass succeeded");
    let o = H2::ask(
        &h.engine(false, LOOKBACK_15S, &oc, None).await,
        &h.tenant,
        q,
        t,
        None,
    )
    .await;
    assert!(r == o, "R and O differ\nR: {}\nO: {}", r.text(), o.text());
    assert_eq!(moved(&before, &after), [("resolution", 1)]);
    // The pass lists the new series; the next request is served.
    h.served(q, t, LOOKBACK_15S).await;
    h.finish().await;
}

// -- H2c: three servers in process (part 2) ---------------------------------

/// The shared secret of every H2c server: 20 bytes.
const SECRET: &str = "peer-secret-01234567";
/// The listeners' limit, and R's.
const PEER_LIMIT: u64 = 32 << 20;

/// A server of H2c besides A: its store and writer, and its listener.
struct Node {
    store: Arc<PromqlStore>,
    writer: MetricWriter,
    peers: Arc<Peers>,
    addr: String,
    slots: Arc<tokio::sync::Semaphore>,
    hold: Option<Arc<tokio::sync::Notify>>,
    tls: Option<Arc<rustls::ServerConfig>>,
    server: tokio::task::JoinHandle<()>,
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
            .peers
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
            store,
            writer,
            peers,
            addr,
            slots: Arc::new(tokio::sync::Semaphore::new(16)),
            hold: hold.then(|| Arc::new(tokio::sync::Notify::new())),
            tls: None,
            server: tokio::spawn(async {}),
        };
        node.serve(PEER_LIMIT).await;
        node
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
        };
        self.server = crate::peer_api::bind_and_serve(&self.addr, self.tls.clone(), state)
            .await
            .expect("the listener binds");
    }
}

/// A loopback address no listener holds now.
fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("an ephemeral port");
    let addr = l.local_addr().expect("its address");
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
    h: H2,
    b: Node,
    c: Node,
    peers: Arc<Peers>,
    pull: tokio::task::JoinHandle<()>,
}

fn peer_list(b: &str, c: &str) -> Vec<(String, String)> {
    vec![
        ("a".to_string(), "127.0.0.1:1".to_string()),
        ("b".to_string(), b.to_string()),
        ("c".to_string(), c.to_string()),
    ]
}

async fn h2c(db: &pulsus_testkit::TestDb, opts: Opts) -> H2c {
    let mut h = h2(db, 4).await;
    let list = peer_list(&free_addr(), &free_addr());
    let cfg = |build: &str| PeerConfig {
        me: String::new(),
        peers: list.clone(),
        secret: SECRET.to_string(),
        tls: None,
        build: build.to_string(),
    };
    let tls_server = opts.tls.as_ref().map(|(s, _)| Arc::clone(s));
    let mut b = Node::new(&h.db, "b", cfg("test"), false).await;
    let mut c = Node::new(&h.db, "c", cfg(opts.c_build.unwrap_or("test")), opts.c_hold).await;
    if tls_server.is_some() {
        b.tls = tls_server.clone();
        c.tls = tls_server;
        b.serve(PEER_LIMIT).await;
        c.serve(PEER_LIMIT).await;
    }
    let peers = Peers::new(PeerConfig {
        me: "a".to_string(),
        tls: opts.tls.as_ref().map(|(_, c)| Arc::clone(c)),
        ..cfg("test")
    });
    let pull = peers.spawn_pull();
    if !opts.no_wait {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !peers.ready(now_ms()) {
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
    let route = RecentRoute::new(
        Arc::clone(&h.store),
        4,
        PEER_LIMIT,
        Some(Arc::clone(&peers)),
    )
    .with_clock(clock);
    h.route = Arc::new(route);
    H2c {
        h,
        b,
        c,
        peers,
        pull,
    }
}

impl H2c {
    fn writer(&self, w: usize) -> &MetricWriter {
        match w {
            0 => &self.h.writer,
            1 => &self.b.writer,
            _ => &self.c.writer,
        }
    }

    /// `push_to(w, series)`: every sample through writer `w` (0 A, 1 B, 2 C).
    async fn push_to(&self, w: usize, series: &[Push]) {
        push_via(self.writer(w), &self.h.tenant, series).await;
    }

    /// `push_spread(series)`: sample `k` of series `i` (floats, then
    /// histograms, numbered together) through writer `(i + k) % 3`.
    async fn push_spread(&self, series: &[Push]) {
        let mut parts: [Vec<Push>; 3] = Default::default();
        for (i, s) in series.iter().enumerate() {
            let mut split: [Push; 3] = std::array::from_fn(|_| Push {
                metric: s.metric.clone(),
                labels: s.labels.clone(),
                ..Default::default()
            });
            for (k, f) in s.floats.iter().enumerate() {
                split[(i + k) % 3].floats.push(*f);
            }
            for (j, t) in s.hists.iter().enumerate() {
                let w = (i + s.floats.len() + j) % 3;
                split[w].hists.push(*t);
                if let Some(c) = s.hist_counts.get(j) {
                    split[w].hist_counts.push(*c);
                }
            }
            for (w, p) in split.into_iter().enumerate() {
                if !p.floats.is_empty() || !p.hists.is_empty() {
                    parts[w].push(p);
                }
            }
        }
        for (w, part) in parts.iter().enumerate() {
            self.push_to(w, part).await;
        }
    }

    /// The fingerprints the label cache lists for `metric`, ascending.
    fn ids_of(&self, metric: &str) -> Vec<pulsus_model::Fingerprint> {
        let cache = self.h.cache.as_ref().expect("settled");
        let mut ids: Vec<_> = match cache.resolve_labelled(
            &self.h.tenant,
            metric,
            &[],
            pulsus_read::DataWindow {
                start_ms: now_ms() - 600_000,
                end_ms: now_ms(),
            },
        ) {
            pulsus_read::LabelledResolution::Series(pairs) => {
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
        let g = store.gather(
            self.h.tenant.as_str(),
            now_ms(),
            &[Read {
                ids,
                name_prefix: pulsus_model::series_name_prefix(metric),
                lo,
                hi,
            }],
            |c| {
                out = c.clone();
                false
            },
            |_, _| std::ops::ControlFlow::Continue(()),
            |_, _, _, _| std::ops::ControlFlow::Continue(()),
        );
        assert_eq!(g, Gathered::Declined, "the counts were read");
        out
    }

    async fn finish(mut self) {
        self.pull.abort();
        let _ = (&mut self.pull).await;
        for node in [&mut self.b, &mut self.c] {
            if let Some(hold) = &node.hold {
                hold.notify_waiters();
            }
            node.server.abort();
            let _ = (&mut node.server).await;
            node.writer.shutdown(Duration::from_secs(5)).await;
        }
        self.h.finish().await;
    }
}

/// **S0p (a)**: part 1's S0a over three servers, every series spread so
/// each server holds a third of its samples.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_a_the_answer_set_is_served_across_servers() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S0PA, Opts::default()).await;
    h.push_spread(&distinct(from_answers(answers_corpus::fixture(t))))
        .await;
    h.h.settle().await;
    let mut queries = answers_corpus::differential_queries(t);
    queries.extend(modifier_queries(t));
    for q in &queries {
        if q.contains("__name__=~") {
            h.h.declined(q, t, None, Outcome::Resolution, None).await;
        } else {
            h.h.served(q, t, None).await;
        }
    }
    h.finish().await;
}

/// **S0p (b)**: part 1's S0b over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_b_the_rate_sets_are_served_across_servers() {
    skip_unless_live!();
    let t = anchor();
    let from = t - 900_000;
    let mut h = h2c(&promql_recent_dbs::S0PB, Opts::default()).await;
    let (edges, repeats) = pushed_rate_corpus::sample_edge_corpus(t);
    let mut fx = pushed_rate_corpus::cpu_corpus(t);
    fx.extend(pushed_rate_corpus::edge_corpus(t));
    fx.extend(pushed_rate_corpus::histogram_corpora(t));
    fx.extend(edges);
    let fx: Vec<Push> = distinct(from_seed(fx))
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    h.push_spread(&fx).await;
    let repeats: Vec<Push> = from_seed(repeats)
        .into_iter()
        .map(|p| p.after(from))
        .collect();
    h.push_spread(&repeats).await;
    h.h.settle().await;
    for q in &rate_queries() {
        h.h.served(q, t, None).await;
    }
    h.finish().await;
}

/// **S0p (d)**: part 1's S0d over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_d_the_grouped_set_is_served_across_servers() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S0PD, Opts::default()).await;
    h.push_spread(&distinct(from_grouped(grouped_corpus::wide_corpus(t))))
        .await;
    h.h.settle().await;
    for q in grouped_corpus::twelve_queries() {
        h.h.served(&q, t, None).await;
    }
    h.finish().await;
}

/// **S0p (e)**: part 1's S0e over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_e_the_thirty_shapes_are_served_across_servers() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S0PE, Opts::default()).await;
    h.push_spread(&c_s0(t)).await;
    h.h.settle().await;
    for q in E {
        if q == "absent(no_such_metric)" {
            h.h.served_limit(q, t, LOOKBACK_15S, None, Expect::ServedAnyO)
                .await;
        } else {
            h.h.served(q, t, LOOKBACK_15S).await;
        }
    }
    h.finish().await;
}

/// **S0p (f)**: part 1's S0f over three servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s0p_f_a_cutting_limit_cuts_the_same_series_across_servers() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S0PF, Opts::default()).await;
    h.push_spread(&c_s0(t)).await;
    h.h.settle().await;
    for (q, n) in [
        ("sort_desc(m)", 3),
        ("m", 7),
        ("sum by (job) (rate(m[30s]))", 2),
        ("max by (status) (http_requests_total)", 1),
        ("topk(3, m)", 2),
        ("m[30s]", 5),
    ] {
        let body =
            h.h.served_limit(q, t, LOOKBACK_15S, Some(n), Expect::Served)
                .await;
        assert_eq!(series_in(&body), n, "{q}: the series kept");
    }
    h.finish().await;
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
    let t = anchor();
    let mut h = bg.block_on(async {
        let h = h2c(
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
                floats: vec![(t - 10_000, 7.0f64.to_bits())],
                ..Default::default()
            })
            .collect();
        h.push_to(1, &bx).await;
        let m = f50(t);
        let (even, odd): (Vec<_>, Vec<_>) =
            m.into_iter().enumerate().partition(|(i, _)| i % 2 == 0);
        let even: Vec<Push> = even.into_iter().map(|(_, p)| p).collect();
        let odd: Vec<Push> = odd.into_iter().map(|(_, p)| p).collect();
        h.push_to(0, &even).await;
        h.push_to(2, &odd).await;
        h
    });
    bg.block_on(h.h.settle());
    let q = "sum(m) + sum(bx)";
    let events: Arc<Mutex<Vec<(PeerEvent, std::time::Instant)>>> = Arc::default();
    let hook: Arc<dyn Fn(PeerEvent) + Send + Sync> = {
        let (clock, events) = (Arc::clone(&clock), Arc::clone(&events));
        Arc::new(move |e| events.lock().expect("events").push((e, clock.now())))
    };
    let (rc, oc) = (h.h.comment("r"), h.h.comment("o"));
    let engine = bg
        .block_on(h.h.engine(true, LOOKBACK_15S, &rc, None))
        .with_recent_peer_hook(hook);
    let before = outcomes(&h.h.route);
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&h);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a paused runtime");
    let tenant = h.h.tenant.clone();
    let r = rt.block_on(async {
        let task = tokio::spawn(async move { H2::ask(&engine, &tenant, q, t, None).await });
        drive_until("the send", || {
            events
                .lock()
                .expect("events")
                .iter()
                .any(|(e, _)| *e == PeerEvent::Sent)
        })
        .await;
        drive_until("B's answer", || b_ok(&h) > b_before).await;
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
    let after = outcomes(&h.h.route);
    let o = bg.block_on(async {
        H2::ask(
            &h.h.engine(false, LOOKBACK_15S, &oc, None).await,
            &h.h.tenant,
            q,
            t,
            None,
        )
        .await
    });
    assert!(r == o, "R and O differ\nR: {}\nO: {}", r.text(), o.text());
    assert_eq!(moved(&before, &after), [("peers", 1)]);
    assert_eq!(b_ok(&h), b_before + 1, "B's answer was recorded ok");
    assert_eq!(
        h.peers.calls_total("c", Call::Samples, CallResult::Timeout),
        1,
        "C recorded as timed out"
    );
    h.h.sent.lock().expect("sent").push(Sent {
        query: q.to_string(),
        r: rc,
        o: oc,
        expect: Expect::DeclinedAsO,
    });
    h.h.check_hook = None;
    drop(rt);
    bg.block_on(h.finish());
}

/// A check hook that counts its calls.
fn counting_hook() -> (Arc<AtomicU64>, Arc<dyn Fn() + Send + Sync>) {
    let n = Arc::new(AtomicU64::new(0));
    let hook: Arc<dyn Fn() + Send + Sync> = {
        let n = Arc::clone(&n);
        Arc::new(move || {
            n.fetch_add(1, Ordering::Relaxed);
        })
    };
    (n, hook)
}

/// **S13b**: the caller counts each peer's answer as it decodes it; two
/// answers together past the limit decline before its own store is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13b_two_answers_past_the_limit_decline_before_the_local_read() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S13B, Opts::default()).await;
    let w: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "w".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..120)
                .map(|k| (t - 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    let (even, odd): (Vec<_>, Vec<_>) = w.into_iter().enumerate().partition(|(i, _)| i % 2 == 0);
    h.push_to(1, &even.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    h.push_to(2, &odd.into_iter().map(|(_, p)| p).collect::<Vec<_>>())
        .await;
    h.h.settle().await;
    let ids = h.ids_of("w");
    assert_eq!(ids.len(), 10);
    let (lo, hi) = (t - 600_000, t);
    let cb = h.counts_of(&h.b.store, "w", &ids, lo, hi);
    let cc = h.counts_of(&h.c.store, "w", &ids, lo, hi);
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
    h.h.route = Arc::new(
        RecentRoute::new(Arc::clone(&h.h.store), 4, limit, Some(Arc::clone(&h.peers)))
            .with_clock(ManualClock::new()),
    );
    let (calls, hook) = counting_hook();
    h.h.check_hook = Some(hook);
    let served = |n: &Node, r| n.peers.served_total(r);
    let before = [
        served(&h.b, ServedResult::Ok),
        served(&h.c, ServedResult::Ok),
        served(&h.b, ServedResult::OverLimit),
        served(&h.c, ServedResult::OverLimit),
    ];
    h.h.declined(
        "sum(sum_over_time(w[10m]))",
        t,
        LOOKBACK_15S,
        Outcome::OverLimitGather,
        Some(1),
    )
    .await;
    h.h.check_hook = None;
    assert_eq!(
        [
            served(&h.b, ServedResult::Ok),
            served(&h.c, ServedResult::Ok),
            served(&h.b, ServedResult::OverLimit),
            served(&h.c, ServedResult::OverLimit),
        ],
        [before[0] + 1, before[1] + 1, before[2], before[3]],
        "both peers answered ok"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0, "the check hook ran");
    assert!(
        h.h.route.held_peak() <= limit,
        "the caller held {} bytes of peer rows against a {limit}-byte limit",
        h.h.route.held_peak()
    );
    h.finish().await;
}

/// **S13g**: a peer refuses an answer past the caller's allowance, though
/// within its own limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13g_a_peer_refuses_past_the_callers_allowance() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S13G, Opts::default()).await;
    // Ten series of 120 samples each, all on B: their rows (38,400 bytes)
    // outweigh their labels and merged slots (about 3 KB), so half of B's
    // bytes is a limit A's own read passes and B's answer exceeds.
    let w: Vec<Push> = (0..10)
        .map(|i| Push {
            metric: "w".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: (0..120)
                .map(|k| (t - 5_000 * k, (k as f64).to_bits()))
                .collect(),
            ..Default::default()
        })
        .collect();
    h.push_to(1, &w).await;
    h.h.settle().await;
    let ids = h.ids_of("w");
    let b_bytes = gather_bytes(&h.counts_of(&h.b.store, "w", &ids, t - 600_000, t));
    assert_eq!(b_bytes, 1_200 * 32, "B holds every sample of w");
    assert!(b_bytes < PEER_LIMIT, "within B's own limit");
    h.h.route = Arc::new(
        RecentRoute::new(
            Arc::clone(&h.h.store),
            4,
            b_bytes / 2,
            Some(Arc::clone(&h.peers)),
        )
        .with_clock(ManualClock::new()),
    );
    let before = h.b.peers.served_total(ServedResult::OverLimit);
    h.h.declined(
        "sum(sum_over_time(w[10m]))",
        t,
        LOOKBACK_15S,
        Outcome::OverLimitGather,
        Some(1),
    )
    .await;
    assert_eq!(
        h.b.peers.served_total(ServedResult::OverLimit),
        before + 1,
        "B refused by the caller's allowance"
    );
    h.finish().await;
}

/// **S13f**: a peer refuses an answer past its own limit, though within
/// the caller's allowance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13f_a_peer_refuses_past_its_own_limit() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S13F, Opts::default()).await;
    h.push_spread(&f50(t)).await;
    h.h.settle().await;
    let ids = h.ids_of("m");
    let cb = h.counts_of(&h.b.store, "m", &ids, t - 30_000, t);
    let b_bytes = gather_bytes(&cb);
    assert!(b_bytes > 0, "B holds samples of m");
    h.b.serve(b_bytes / 2).await;
    let before = h.b.peers.served_total(ServedResult::OverLimit);
    h.h.declined(S1_QUERY, t, LOOKBACK_15S, Outcome::OverLimitGather, Some(1))
        .await;
    assert_eq!(h.b.peers.served_total(ServedResult::OverLimit), before + 1);
    h.finish().await;
}

/// **S13d**: a peer with every answer slot taken refuses; the request goes
/// to ClickHouse, and is served once a slot is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13d_a_peer_with_no_slot_free_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S13D, Opts::default()).await;
    h.push_spread(&f50(t)).await;
    h.h.settle().await;
    let held = Arc::clone(&h.b.slots)
        .acquire_many_owned(16)
        .await
        .expect("B's slots");
    let before = h.b.peers.served_total(ServedResult::Busy);
    h.h.declined(S1_QUERY, t, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    assert_eq!(h.b.peers.served_total(ServedResult::Busy), before + 1);
    drop(held);
    h.h.served(S1_QUERY, t, LOOKBACK_15S).await;
    h.finish().await;
}

/// **S21**: a series a peer holds that the label cache does not list
/// declines (`resolution`) until a pass lists it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s21_a_peer_series_the_cache_does_not_list_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S21, Opts::default()).await;
    let cv = |i: u32| Push {
        metric: "cv".to_string(),
        labels: lbl(&[("i", &i.to_string())]),
        floats: (0..=8)
            .map(|k| (t - 40_000 + 5_000 * k, (k as f64).to_bits()))
            .collect(),
        ..Default::default()
    };
    h.push_spread(&[cv(0), cv(1)]).await;
    h.h.settle().await;
    h.push_to(1, &[cv(2)]).await;
    h.h.declined("sum(cv)", t, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    h.h.cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("a pass");
    h.h.served("sum(cv)", t, LOOKBACK_15S).await;
    h.finish().await;
}

/// **S22**: unrequested ids the selector's matchers exclude do not
/// decline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s22_unrequested_ids_the_matchers_exclude_are_served() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S22, Opts::default()).await;
    let mut nm = Vec::new();
    for mode in ["idle", "user"] {
        for cpu in 0..4 {
            nm.push(Push {
                metric: "nm".to_string(),
                labels: lbl(&[("mode", mode), ("cpu", &cpu.to_string())]),
                floats: (0..=8)
                    .map(|k| (t - 40_000 + 5_000 * k, (k as f64).to_bits()))
                    .collect(),
                ..Default::default()
            });
        }
    }
    h.push_spread(&nm).await;
    h.h.settle().await;
    let cache = h.h.cache.as_ref().expect("settled");
    let user: Vec<pulsus_model::Fingerprint> = match cache.resolve_labelled(
        &h.h.tenant,
        "nm",
        &[pulsus_read::LabelMatcher {
            key: "mode".to_string(),
            op: pulsus_read::MatchOp::Neq,
            value: "idle".to_string(),
        }],
        pulsus_read::DataWindow {
            start_ms: t - 60_000,
            end_ms: t,
        },
    ) {
        pulsus_read::LabelledResolution::Series(pairs) => {
            let mut ids: Vec<_> = pairs.into_iter().map(|(fp, _)| fp).collect();
            ids.sort_unstable();
            ids
        }
        other => panic!("not resolved: {other:?}"),
    };
    assert_eq!(user.len(), 4);
    let c = h.counts_of(&h.b.store, "nm", &user, t - 15_000, t);
    assert!(c.unrequested[0] >= 1, "B holds an idle series: {c:?}");
    h.h.served("sum(nm{mode!=\"idle\"})", t, LOOKBACK_15S).await;
    h.finish().await;
}

/// **S23**: a series a peer holds that a pass lists between the two
/// snapshots, and the selector selects, declines: the first snapshot did
/// not resolve it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s23_a_series_listed_between_the_snapshots_declines() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S23, Opts::default()).await;
    let m = |i: u32| Push {
        metric: "m".to_string(),
        labels: lbl(&[("i", &i.to_string())]),
        floats: (0..=8)
            .map(|k| (t - 40_000 + 5_000 * k, (k as f64).to_bits()))
            .collect(),
        ..Default::default()
    };
    h.push_spread(&(0..10).map(m).collect::<Vec<_>>()).await;
    h.h.settle().await;
    h.push_to(1, &[m(10)]).await;
    let cache = Arc::clone(h.h.cache.as_ref().expect("settled"));
    let tenant = h.h.tenant.clone();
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
            pulsus_read::LabelledResolution::Series(pairs) => pairs.len(),
            _ => 0,
        };
        assert_eq!(listed, 1, "the pass lists m{{i=\"10\"}}");
    });
    h.h.check_hook = Some(hook);
    h.h.declined("count(m)", t, LOOKBACK_15S, Outcome::Resolution, None)
        .await;
    h.h.check_hook = None;
    let oc = h.h.comment("o");
    let o = H2::ask(
        &h.h.engine(false, LOOKBACK_15S, &oc, None).await,
        &h.h.tenant,
        "count(m)",
        t,
        None,
    )
    .await;
    let v: serde_json::Value = serde_json::from_slice(&o.bytes).expect("a JSON body");
    assert_eq!(v["data"]["result"][0]["value"][1], "11", "O counts 11");
    h.finish().await;
}

/// **S25b**: a peer reporting another build is not asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s25b_a_peer_with_another_build_is_not_asked() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(
        &promql_recent_dbs::S25B,
        Opts {
            c_build: Some("other"),
            no_wait: true,
            ..Opts::default()
        },
    )
    .await;
    h.push_spread(&f50(t)).await;
    h.h.settle().await;
    let summary_ok = |h: &H2c, p: &str| h.peers.calls_total(p, Call::Summary, CallResult::Ok);
    let (b0, c0) = (summary_ok(&h, "b"), summary_ok(&h, "c"));
    wait_for("a summary from each peer", || {
        summary_ok(&h, "b") > b0 && summary_ok(&h, "c") > c0
    })
    .await;
    let c_samples = |h: &H2c| {
        CallResult::ALL
            .iter()
            .map(|r| h.peers.calls_total("c", Call::Samples, *r))
            .sum::<u64>()
    };
    let before = c_samples(&h);
    h.h.declined(S1_QUERY, t, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    assert_eq!(c_samples(&h), before, "C was not asked");
    h.finish().await;
}

/// **S26**: the peer calls use TLS when the API does: served with the
/// listeners' CA trusted; with the public roots only, no peer is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s26_the_peer_calls_use_tls() {
    skip_unless_live!();
    let t = anchor();
    let (server, pem) = crate::tls::test_server_config();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_pemfile::certs(&mut pem.as_bytes()) {
        roots.add(cert.expect("a certificate")).expect("a root");
    }
    let mut h = h2c(
        &promql_recent_dbs::S26,
        Opts {
            tls: Some((server, client_tls(Some(roots)))),
            ..Opts::default()
        },
    )
    .await;
    h.push_spread(&f50(t)).await;
    h.h.settle().await;
    h.h.served(S1_QUERY, t, LOOKBACK_15S).await;

    let public = Peers::new(PeerConfig {
        me: "a".to_string(),
        peers: peer_list(&h.b.addr, &h.c.addr),
        secret: SECRET.to_string(),
        tls: Some(client_tls(None)),
        build: "test".to_string(),
    });
    let pull = public.spawn_pull();
    wait_for("a failed summary", || {
        public.calls_total("b", Call::Summary, CallResult::Error) >= 1
    })
    .await;
    assert_eq!(public.calls_total("b", Call::Summary, CallResult::Ok), 0);
    h.h.route = Arc::new(RecentRoute::new(
        Arc::clone(&h.h.store),
        4,
        PEER_LIMIT,
        Some(Arc::clone(&public)),
    ));
    h.h.declined(S1_QUERY, t, LOOKBACK_15S, Outcome::Peers, Some(1))
        .await;
    pull.abort();
    h.finish().await;
}

/// **S27**: the tenant crosses with the request: one id and stamp held
/// under two tenants answers each tenant its own value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s27_each_tenant_reads_its_own_samples_from_a_peer() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S27, Opts::default()).await;
    let tenant = |name: &'static str| {
        Tenant::from_header(Some(&axum::http::HeaderValue::from_static(name)), false)
            .expect("a tenant")
    };
    let (t1, t2) = (tenant("t1"), tenant("t2"));
    let tn = |v: f64| {
        vec![Push {
            metric: "tn".to_string(),
            labels: lbl(&[("i", "0")]),
            floats: vec![(t - 10_000, v.to_bits())],
            ..Default::default()
        }]
    };
    push_via(&h.b.writer, &t1, &tn(1.0)).await;
    push_via(&h.b.writer, &t2, &tn(2.0)).await;
    push_via(&h.h.writer, &t1, &f50(t)).await;
    push_via(&h.h.writer, &t2, &f50(t)).await;
    h.h.settle().await;
    let cache = h.h.cache.as_ref().expect("settled");
    cache.refresh_tenant(&t1).await.expect("t1's pass");
    cache.refresh_tenant(&t2).await.expect("t2's pass");
    for (tenant, want) in [(&t1, "1"), (&t2, "2")] {
        let body = h.h.served_as(tenant, "sum(tn)", t).await;
        let v: serde_json::Value = serde_json::from_slice(&body.bytes).expect("a JSON body");
        assert_eq!(v["data"]["result"][0]["value"][1], want, "{tenant:?}");
    }
    h.finish().await;
}

/// The statement count reads every terminal state: a statement that ended
/// in an exception is one statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_statement_count_includes_a_failed_statement() {
    skip_unless_live!();
    let h = h2(&promql_recent_dbs::STMT, 4).await;
    let c = h.comment("failed");
    let failed = h
        .admin
        .query_strings(
            "SELECT toString(throwIf(number = 0)) AS s FROM numbers(1)",
            &QuerySettings::new().set("log_comment", c.as_str()),
        )
        .await;
    assert!(failed.is_err(), "the statement fails");
    let counts = h.statement_counts(std::slice::from_ref(&c)).await;
    assert_eq!(counts.get(&c).copied(), Some(1), "one failed statement");
    h.writer.shutdown(Duration::from_secs(5)).await;
    pushed_rate_corpus::drop_database(&h.bootstrap, &h.db).await;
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
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S28, 4).await;
    h.route = Arc::new(RecentRoute::new(Arc::clone(&h.store), 4, 32 << 20, None));
    let wide: Vec<Push> = (0..18_000)
        .map(|i| Push {
            metric: "wide".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: vec![(t - 10_000, 1.0f64.to_bits())],
            ..Default::default()
        })
        .collect();
    h.push(&wide).await;
    h.settle().await;
    let q = "wide{i=\"1\"}";
    h.served(q, t, LOOKBACK_15S).await;

    // Commits from another thread while the narrow query runs 25 times.
    let store = Arc::clone(&h.store);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let committer = {
        let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut took = Vec::new();
            let mut k: u128 = 0;
            while !stop.load(Ordering::Relaxed) {
                k += 1;
                let row = Committed {
                    tenant: "s28-other",
                    received_ms: now_ms(),
                    fingerprint: pulsus_model::Fingerprint::from_raw(k),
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
        let rc = h.comment("r");
        let r = H2::ask(
            &h.engine(true, LOOKBACK_15S, &rc, None).await,
            &h.tenant,
            q,
            t,
            None,
        )
        .await;
        assert!(r.ok, "{}", r.text());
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
        h.route.outcome_total(Outcome::Served),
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
    h.served("count(wide)", t, LOOKBACK_15S).await;
    assert_eq!(
        pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed) - before,
        0,
        "store lookups for a query that asked for every held series"
    );
    h.finish().await;
}

/// **S28b**: on three servers each holding a third of a metric's series, a
/// query asking for every series makes no coverage lookup on A: its own
/// held series are all among the ids it asked for, which include the
/// other servers' series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s28b_a_query_over_a_split_metric_makes_no_coverage_lookup() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(&promql_recent_dbs::S28B, Opts::default()).await;
    let split: Vec<Push> = (0..6_000)
        .map(|i| Push {
            metric: "split".to_string(),
            labels: lbl(&[("i", &i.to_string())]),
            floats: vec![(t - 10_000, 1.0f64.to_bits())],
            ..Default::default()
        })
        .collect();
    for w in 0..3 {
        let part: Vec<Push> = split
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 3 == w)
            .map(|(_, p)| p.clone())
            .collect();
        h.push_to(w, &part).await;
    }
    h.h.settle().await;
    assert_eq!(h.h.store.series(), 2_000, "A holds a third");
    let before = pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed);
    h.h.served("count(split)", t, LOOKBACK_15S).await;
    assert_eq!(
        pulsus_recent::promql::COVERAGE_LOOKUPS.load(Ordering::Relaxed) - before,
        0,
        "coverage lookups on A for a query that asked for every series"
    );
    h.finish().await;
}

/// **S29**: on a server listing only itself, a label-cache pass that lists
/// nothing new, committed between the selector's resolution and the read of
/// its memory, does not decline the request: with no other server read,
/// only a pass that renumbers the series makes the resolving listing stale.
/// (With other servers, any pass declines: S30.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s29_a_pass_with_nothing_new_mid_request_is_served() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2(&promql_recent_dbs::S29, 4).await;
    h.push(&f50(t)).await;
    h.settle().await;
    let cache = Arc::clone(h.cache.as_ref().expect("settled"));
    let tenant = h.tenant.clone();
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
    h.check_hook = Some(hook);
    h.served(S1_QUERY, t, LOOKBACK_15S).await;
    h.check_hook = None;
    assert_eq!(passes.load(Ordering::Relaxed), 1, "one pass mid-request");
    h.finish().await;
}

/// **S30**: on a clustered request, B replies, then B commits a new
/// matching series, a label-cache pass lists it, A commits a newer sample,
/// and only then does C reply and A read its own memory. B's reply predates
/// both commits while A's read follows them: no single moment holds that
/// sum. The pass committed between the selector's resolution and A's read,
/// so the request declines and ClickHouse answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s30_a_pass_after_a_peer_replied_declines_a_clustered_request() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(
        &promql_recent_dbs::S30,
        Opts {
            c_hold: true,
            ..Opts::default()
        },
    )
    .await;
    let r5 = |i: &str, at: i64, v: f64| Push {
        metric: "r5".to_string(),
        labels: lbl(&[("i", i)]),
        floats: vec![(at, v.to_bits())],
        ..Default::default()
    };
    h.push_to(0, &[r5("a", t - 10_000, 1.0)]).await;
    h.push_to(1, &[r5("b", t - 10_000, 1.0)]).await;
    h.h.settle().await;
    let q = "sum(r5)";
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&h);
    let (rc, oc) = (h.h.comment("r"), h.h.comment("o"));
    let before = outcomes(&h.h.route);
    let engine = h.h.engine(true, LOOKBACK_15S, &rc, None).await;
    let tenant = h.h.tenant.clone();
    let request = tokio::spawn(async move { H2::ask(&engine, &tenant, q, t, None).await });
    wait_for("B's reply", || b_ok(&h) > b_before).await;
    // B commits a new matching series; a pass lists it; A commits a newer
    // sample of its own series. Then C replies.
    h.push_to(1, &[r5("b2", t - 10_000, 10.0)]).await;
    h.h.cache
        .as_ref()
        .expect("settled")
        .refresh()
        .await
        .expect("a pass");
    h.push_to(0, &[r5("a", t - 5_000, 2.0)]).await;
    h.c.hold.as_ref().expect("C is held").notify_one();
    let r = tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .expect("the request");
    let after = outcomes(&h.h.route);
    let o = H2::ask(
        &h.h.engine(false, LOOKBACK_15S, &oc, None).await,
        &h.h.tenant,
        q,
        t,
        None,
    )
    .await;
    let v: serde_json::Value = serde_json::from_slice(&o.bytes).expect("a JSON body");
    assert_eq!(
        v["data"]["result"][0]["value"][1], "13",
        "the database holds 13"
    );
    assert!(r == o, "R and O differ\nR: {}\nO: {}", r.text(), o.text());
    assert_eq!(moved(&before, &after), [("resolution", 1)]);
    h.h.sent.lock().expect("sent").push(Sent {
        query: q.to_string(),
        r: rc,
        o: oc,
        expect: Expect::DeclinedAsO,
    });
    h.finish().await;
}

/// **S31**: A reads its own memory when it sends its peer calls, not after
/// they answer. A commits a newer sample after B has replied and while C
/// is still held: the answer holds A's sample as it was at the send.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s31_the_asking_server_reads_its_own_memory_at_the_send() {
    skip_unless_live!();
    let t = anchor();
    let mut h = h2c(
        &promql_recent_dbs::S31,
        Opts {
            c_hold: true,
            ..Opts::default()
        },
    )
    .await;
    let r6 = |i: &str, at: i64, v: f64| Push {
        metric: "r6".to_string(),
        labels: lbl(&[("i", i)]),
        floats: vec![(at, v.to_bits())],
        ..Default::default()
    };
    h.push_to(0, &[r6("a", t - 10_000, 1.0)]).await;
    h.push_to(1, &[r6("b", t - 10_000, 1.0)]).await;
    h.h.settle().await;
    let q = "sum(r6)";
    let b_ok = |h: &H2c| h.peers.calls_total("b", Call::Samples, CallResult::Ok);
    let b_before = b_ok(&h);
    let before = outcomes(&h.h.route);
    let rc = h.h.comment("r");
    let engine = h.h.engine(true, LOOKBACK_15S, &rc, None).await;
    let tenant = h.h.tenant.clone();
    let request = tokio::spawn(async move { H2::ask(&engine, &tenant, q, t, None).await });
    wait_for("B's reply", || b_ok(&h) > b_before).await;
    // After the send and B's reply, before C's: A commits a newer sample.
    h.push_to(0, &[r6("a", t - 5_000, 5.0)]).await;
    h.c.hold.as_ref().expect("C is held").notify_one();
    let r = tokio::time::timeout(Duration::from_secs(30), request)
        .await
        .expect("the request ended")
        .expect("the request");
    assert_eq!(moved(&before, &outcomes(&h.h.route)), [("served", 1)]);
    let v: serde_json::Value = serde_json::from_slice(&r.bytes).expect("a JSON body");
    assert_eq!(
        v["data"]["result"][0]["value"][1],
        "2",
        "A's sample as it was when the calls were sent: {}",
        r.text()
    );
    // The statement check: R sent none. Any further R request would ask C
    // again, which the hold pauses with no deadline on the test's clock, so
    // the database side is asked alone.
    let oc = h.h.comment("o");
    let o = H2::ask(
        &h.h.engine(false, LOOKBACK_15S, &oc, None).await,
        &h.h.tenant,
        q,
        t,
        None,
    )
    .await;
    assert!(o.ok, "{}", o.text());
    h.h.sent.lock().expect("sent").push(Sent {
        query: q.to_string(),
        r: rc,
        o: oc,
        expect: Expect::ServedAnyO,
    });
    h.finish().await;
}
