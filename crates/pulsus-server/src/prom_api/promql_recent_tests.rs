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
    EvalPhase, LabelCache, MetricQueryParams, MetricsEngine, Outcome, RecentEvalHook, RecentRoute,
};
use pulsus_recent::promql::{Committed, PromqlStore, StoreConfig, Value};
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
    let route = Arc::new(RecentRoute::new(Arc::clone(&store), slots, 16 << 20, false));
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

impl H2 {
    /// Pushes `series` through the writer, at most 10,000 samples a request,
    /// each request required to commit.
    async fn push(&self, series: &[Push]) {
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
            let wait = self
                .writer
                .admit_flush(&self.tenant, parsed, pulsus_write::PushHeaders::default())
                .expect("the queue has room");
            tokio::time::timeout(Duration::from_secs(30), wait)
                .await
                .expect("the push settles")
                .expect("the landing block commits");
        }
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
        assert!(
            now_ms() - t < 300_000,
            "{query}: the test set is older than 5 minutes, past what the store vouches for"
        );
        let (rc, oc) = (self.comment("r"), self.comment("o"));
        let before = outcomes(&self.route);
        let r = Self::ask(
            &self.engine(true, lookback_ms, &rc, None).await,
            &self.tenant,
            query,
            t,
            limit,
        )
        .await;
        let after = outcomes(&self.route);
        let o = Self::ask(
            &self.engine(false, lookback_ms, &oc, None).await,
            &self.tenant,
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
        let sql = format!(
            "SELECT concat(log_comment, ' ', toString(count())) AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND is_initial_query AND log_comment IN ({list}) \
             GROUP BY log_comment"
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
            let now: HashMap<String, u64> = rows
                .iter()
                .map(|r| {
                    let (c, n) = r.rsplit_once(' ').expect("comment count");
                    (c.to_string(), n.parse().expect("a count"))
                })
                .collect();
            if previous.as_ref() == Some(&now) {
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
    h.route = Arc::new(RecentRoute::new(Arc::clone(&h.store), 4, 256 * 1024, false));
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
