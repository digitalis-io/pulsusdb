//! Issue #912: a recent read of one metric name takes its float samples
//! from `metric_landing`, and answers what the read of `metric_samples`
//! answers.
//!
//! Every sample is seeded as a kind-0 `metric_landing` row, so the table's
//! views write the same rows on to `metric_samples`, as ingest does. Two
//! engines read one label-cache snapshot: `E_land` with the landing table
//! set and `E_samp` without it. Both decide by a fixed clock.
//!
//! The fixture, every time fixed from `A`:
//!
//! ```text
//!   node_cpu_seconds_total  128 series, 15 s, 24 h ending at A, with its
//!                           reset, gap, stale marker and repeated samples
//!   landing_edge_total      2 series at t5 - 300000, t5 - 299999, t5 - 1, t5
//!   landing_share_total     200 series, 15 s, the hour before A
//!   landing_filler_total    2,000 series, 15 s, the hour before A
//!   kind-4 rows             value 1e12 beside some of the above
//! ```
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test live_promql_recent_reads
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_model::STALE_NAN_BITS;
use pulsus_promql::parser::parse;
use pulsus_read::{LabelCache, MetricQueryParams, MetricsEngine, QueryResult};
use pushed_rate_corpus::{
    CPU_METRIC, DAY_MS, Harness, LEAD, LoggedStatement, Routed, SCRAPE_MS, SeedSeries,
    cache_config, cpu_corpus, drop_database, engine_config, fresh_database, now_ms, seed_labels,
    seed_landing, seed_landing_kind, server_marker, statements_since, test_config,
};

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

const EDGE_METRIC: &str = "landing_edge_total";
const SHARE_METRIC: &str = "landing_share_total";
const FILLER_METRIC: &str = "landing_filler_total";
const BIG: f64 = 1e12;
const HOUR_MS: i64 = 3_600_000;
const BLOCK_MS: i64 = 300_000;

/// `A`: the wall clock rounded down to the minute when the UTC hour is 3 or
/// later, else that less 4 h, so `A`'s UTC day holds at least 2 h 08 min of
/// the fixture before `A`.
fn anchor_a() -> i64 {
    let minute = now_ms().div_euclid(60_000) * 60_000;
    if minute.rem_euclid(DAY_MS) / HOUR_MS >= 3 {
        minute
    } else {
        minute - 4 * HOUR_MS
    }
}

fn labelled(
    fp: u128,
    metric: &str,
    labels: Vec<(&str, String)>,
    samples: Vec<(i64, f64)>,
) -> SeedSeries {
    SeedSeries {
        fp,
        metric: metric.to_string(),
        labels: labels
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
        samples,
        hist: Vec::new(),
    }
}

/// One sample every 15 s over the hour before `t`, the value its index.
fn last_hour(t: i64) -> Vec<(i64, f64)> {
    (0..240)
        .map(|k| (t - HOUR_MS + (k + 1) * SCRAPE_MS, k as f64))
        .collect()
}

struct Fixture {
    t: i64,
    t5: i64,
    cpu: Vec<SeedSeries>,
    edge: Vec<SeedSeries>,
    share: Vec<SeedSeries>,
    filler: Vec<SeedSeries>,
}

impl Fixture {
    fn new(t: i64) -> Self {
        let t5 = t.div_euclid(BLOCK_MS) * BLOCK_MS;
        let edge = (0..2u128)
            .map(|i| {
                labelled(
                    (0x0912_0003 << 64) | i,
                    EDGE_METRIC,
                    vec![("series", i.to_string())],
                    vec![
                        (t5 - 300_000, 1.0),
                        (t5 - 299_999, 2.0),
                        (t5 - 1, 3.0),
                        (t5, 4.0),
                    ],
                )
            })
            .collect();
        let share = (0..200u128)
            .map(|i| {
                labelled(
                    (0x0912_0001 << 64) | i,
                    SHARE_METRIC,
                    vec![
                        ("grp", if i < 120 { "a" } else { "b" }.to_string()),
                        ("i", i.to_string()),
                    ],
                    last_hour(t),
                )
            })
            .collect();
        let filler = (0..2_000u128)
            .map(|i| {
                labelled(
                    (0x0912_0002 << 64) | i,
                    FILLER_METRIC,
                    vec![("i", i.to_string())],
                    last_hour(t),
                )
            })
            .collect();
        Fixture {
            t,
            t5,
            cpu: cpu_corpus(t),
            edge,
            share,
            filler,
        }
    }

    fn floats(&self) -> Vec<SeedSeries> {
        let mut all = self.cpu.clone();
        all.extend(self.edge.iter().cloned());
        all.extend(self.share.iter().cloned());
        all.extend(self.filler.iter().cloned());
        all
    }

    /// Rows of kind 4, value `1e12`: every edge series at `t5 - 2` and every
    /// 20th `node_cpu_seconds_total` sample at its time + 1 ms. A read that
    /// does not keep to kind 0 answers differently.
    fn kind4(&self) -> Vec<SeedSeries> {
        let mut out: Vec<SeedSeries> = self
            .edge
            .iter()
            .map(|s| SeedSeries {
                samples: vec![(self.t5 - 2, BIG)],
                ..s.clone()
            })
            .collect();
        out.extend(self.cpu.iter().map(|s| {
            SeedSeries {
                samples: s
                    .samples
                    .iter()
                    .step_by(20)
                    .map(|(t, _)| (t + 1, BIG))
                    .collect(),
                ..s.clone()
            }
        }));
        out
    }

    /// The time of the first scrape of each `node_cpu_seconds_total` event:
    /// the reset (1,440), the gap (2,400-2,448), the repeats (3,000-3,240),
    /// the two resets (3,600, 3,605) and the stale marker (4,861).
    fn events(&self) -> Vec<i64> {
        let t0 = self.t - DAY_MS;
        [1_440, 2_400, 3_000, 3_600, 4_861]
            .into_iter()
            .map(|k| t0 + (k - LEAD) * SCRAPE_MS)
            .collect()
    }
}

/// A fresh database holding the fixture, and the label cache over it.
struct Seeded {
    bootstrap: ChClient,
    admin: ChClient,
    db: String,
    cache: Arc<LabelCache>,
    fx: Fixture,
}

/// `db` comes from `pulsus_testkit::test_db`, named at each test.
async fn seeded(db: String) -> Seeded {
    let fx = Fixture::new(anchor_a());
    let (bootstrap, admin) = fresh_database(&db).await;
    let floats = fx.floats();
    seed_labels(&admin, &floats, fx.t).await;
    let received = now_ms();
    seed_landing(&admin, &floats, received).await;
    seed_landing_kind(&admin, &fx.kind4(), received, 4).await;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    Seeded {
        bootstrap,
        admin,
        db,
        cache,
        fx,
    }
}

impl Seeded {
    /// `E_land` (`landing`) or `E_samp`, deciding by `clock`.
    async fn engine(&self, landing: bool, clock: i64) -> MetricsEngine {
        let mut cfg = engine_config(&self.db, true);
        if landing {
            cfg.landing_table = Some("metric_landing".to_string());
        }
        MetricsEngine::new(
            ChClient::new(test_config(&self.db)).await.expect("connect"),
            Arc::clone(&self.cache),
            cfg,
        )
        .with_clock_for_test(clock)
    }

    /// One query on one engine, and every statement it sent.
    async fn logged(
        &self,
        landing: bool,
        clock: i64,
        query: &str,
        p: &MetricQueryParams,
    ) -> (Routed, Vec<LoggedStatement>) {
        let engine = self.engine(landing, clock).await;
        let marker = server_marker(&self.admin).await;
        let routed = Harness::run(&engine, query, p).await;
        let sent = statements_since(&self.admin, &self.db, &marker).await;
        (routed, sent)
    }

    async fn finish(self) {
        drop_database(&self.bootstrap, &self.db).await;
    }
}

fn range(start_ms: i64, end_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms,
        end_ms,
        step_ms: SCRAPE_MS,
    }
}

fn instant(at: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: at,
        end_ms: at,
        step_ms: 0,
    }
}

const Q_RATE: &str = "rate(node_cpu_seconds_total[5m])";
const Q_SUM_RATE: &str = "sum by (mode) (rate(node_cpu_seconds_total[5m]))";
const Q_MAX: &str = "max by (cpu) (node_cpu_seconds_total)";
const Q_RATIO: &str = "sum by (mode) (rate(node_cpu_seconds_total{mode!=\"idle\"}[1m])) / \
                       sum by (mode) (rate(node_cpu_seconds_total[1m]))";
const Q_COUNT: &str = "count_over_time(node_cpu_seconds_total[5m])";
const Q_SHARE: &str = "rate(landing_share_total{grp=\"a\"}[5m])";

/// One query, its parameters and the clock both engines decide by.
struct Case {
    query: &'static str,
    metric: &'static str,
    params: MetricQueryParams,
    clock: i64,
    what: String,
}

/// A query, its metric, whether it is a range query, and its parameters at
/// `A`, each with its name.
type QueryAt = (
    &'static str,
    &'static str,
    bool,
    Vec<(&'static str, MetricQueryParams)>,
);

/// L1's queries: each at `R1`, `R2` or `I`, and at every event window.
fn l1_cases(fx: &Fixture) -> Vec<Case> {
    let t = fx.t;
    let r1 = range(t - 600_000, t);
    let r2 = range(t - 750_000, t - 150_000);
    let i = instant(t - 150_000);
    // (query, metric, is a range query, its parameters at `A`)
    let queries: [QueryAt; 6] = [
        (Q_RATE, CPU_METRIC, true, vec![("R1", r1), ("R2", r2)]),
        (Q_SUM_RATE, CPU_METRIC, true, vec![("R1", r1), ("R2", r2)]),
        (Q_MAX, CPU_METRIC, false, vec![("I", i)]),
        (Q_RATIO, CPU_METRIC, true, vec![("R1", r1)]),
        (Q_COUNT, CPU_METRIC, false, vec![("I", i)]),
        (Q_SHARE, SHARE_METRIC, true, vec![("R1", r1)]),
    ];
    let mut out = Vec::new();
    for (query, metric, is_range, at) in &queries {
        for (name, params) in at {
            out.push(Case {
                query,
                metric,
                params: *params,
                clock: t,
                what: format!("{query} at {name}"),
            });
        }
        for a in fx.events() {
            let params = if *is_range {
                range(a - 300_000, a + 300_000)
            } else {
                instant(a + 300_000)
            };
            out.push(Case {
                query,
                metric,
                params,
                clock: a + 600_000,
                what: format!("{query} at the event window ending {}", a + 300_000),
            });
        }
    }
    out
}

/// `sql` names `table` as a whole word after `FROM `.
fn names(sql: &str, table: &str) -> bool {
    let needle = format!("FROM {table}");
    sql.match_indices(&needle).any(|(at, _)| {
        sql[at + needle.len()..]
            .chars()
            .next()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'))
    })
}

/// The statements that read float samples.
fn data_statements(sent: &[LoggedStatement]) -> Vec<&str> {
    sent.iter()
        .map(|s| s.query.as_str())
        .filter(|q| names(q, "metric_landing") || names(q, "metric_samples"))
        .collect()
}

/// At least one data statement, and every one reads `from` and none `not`.
fn assert_route(sent: &[LoggedStatement], from: &str, not: &str, what: &str) {
    let data = data_statements(sent);
    assert!(!data.is_empty(), "{what}: no data statement in {sent:#?}");
    for q in &data {
        assert!(
            names(q, from),
            "{what}: a data statement does not read {from}: {q}"
        );
        assert!(!names(q, not), "{what}: a data statement reads {not}: {q}");
    }
}

/// **L1.** Every query answers on `E_land` what it answers on `E_samp`, and
/// each engine reads the table its route names, so neither comparison
/// passes on the other route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l1_a_recent_named_read_from_landing_answers_what_samples_answers() {
    skip_unless_live!();
    let s = seeded(pulsus_testkit::test_db("pulsus_read_it_recent_reads_l1")).await;
    for case in l1_cases(&s.fx) {
        let (land, land_sent) = s.logged(true, case.clock, case.query, &case.params).await;
        let (samp, samp_sent) = s.logged(false, case.clock, case.query, &case.params).await;
        assert_eq!(
            land.answer, samp.answer,
            "L1 {}: the answers differ",
            case.what
        );
        assert_eq!(
            land.annotations, samp.annotations,
            "L1 {}: the annotations differ",
            case.what
        );
        assert_route(
            &land_sent,
            "metric_landing",
            "metric_samples",
            &format!("L1 {} E_land", case.what),
        );
        assert_route(
            &samp_sent,
            "metric_samples",
            "metric_landing",
            &format!("L1 {} E_samp", case.what),
        );
    }
    s.finish().await;
}

/// Labels sorted, as `(key, value)`, without `__name__`.
fn key_of(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut l: Vec<(String, String)> = labels
        .iter()
        .filter(|(k, _)| k != "__name__")
        .cloned()
        .collect();
    l.sort();
    l
}

/// An instant query's answer as labels -> value.
async fn vector(
    engine: &MetricsEngine,
    query: &str,
    at: i64,
) -> BTreeMap<Vec<(String, String)>, f64> {
    let expr = parse(query).expect("parse");
    let (r, _, _) = engine
        .query_explained(
            &pulsus_model::Tenant::from_header(None, false).expect("the empty tenant"),
            &expr,
            &instant(at),
        )
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    match r {
        QueryResult::Vector(v) => v
            .into_iter()
            .map(|s| (key_of(&s.labels), s.value))
            .collect(),
        other => panic!("{query}: not a vector: {other:?}"),
    }
}

/// `count_over_time(...[5m])` at `at` for each series of `fx`, computed
/// from the fixture: the distinct `(time, value bits)` in
/// `(at - 5 min, at]` that are not the stale marker.
fn expected_counts(fx: &[SeedSeries], at: i64) -> BTreeMap<Vec<(String, String)>, f64> {
    fx.iter()
        .filter_map(|s| {
            let distinct: BTreeSet<(i64, u64)> = s
                .samples
                .iter()
                .filter(|(t, v)| *t > at - 300_000 && *t <= at && v.to_bits() != STALE_NAN_BITS)
                .map(|(t, v)| (*t, v.to_bits()))
                .collect();
            (!distinct.is_empty()).then(|| (key_of(&s.labels), distinct.len() as f64))
        })
        .collect()
}

/// **L2.** On `E_land`, `count_over_time` counts each series' samples as the
/// fixture holds them, at `I` and at every event; at the block edges the
/// row at the window's open end is out, the three after it are in, and no
/// kind-4 row is read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l2_landing_counts_each_sample_once_at_every_edge() {
    skip_unless_live!();
    let s = seeded(pulsus_testkit::test_db("pulsus_read_it_recent_reads_l2")).await;
    let mut at: Vec<(i64, i64)> = vec![(s.fx.t - 150_000, s.fx.t)];
    at.extend(
        s.fx.events()
            .into_iter()
            .map(|a| (a + 300_000, a + 600_000)),
    );
    for (when, clock) in at {
        let (_, sent) = s.logged(true, clock, Q_COUNT, &instant(when)).await;
        assert_route(
            &sent,
            "metric_landing",
            "metric_samples",
            &format!("L2 {Q_COUNT} at {when}"),
        );
        let engine = s.engine(true, clock).await;
        assert_eq!(
            vector(&engine, Q_COUNT, when).await,
            expected_counts(&s.fx.cpu, when),
            "L2 {Q_COUNT} at {when}"
        );
    }
    let t5 = s.fx.t5;
    for (query, want) in [
        ("count_over_time(landing_edge_total[5m])", 3.0),
        ("max_over_time(landing_edge_total[5m])", 4.0),
    ] {
        let (_, sent) = s.logged(true, s.fx.t, query, &instant(t5)).await;
        assert_route(
            &sent,
            "metric_landing",
            "metric_samples",
            &format!("L2 {query}"),
        );
        let engine = s.engine(true, s.fx.t).await;
        let got = vector(&engine, query, t5).await;
        assert_eq!(got.len(), 2, "L2 {query}: {got:?}");
        assert!(
            got.values().all(|v| *v == want),
            "L2 {query}: {got:?}, want {want} per series"
        );
    }
    s.finish().await;
}

/// **L3.** Every data statement of each L1 query on `E_land` reads
/// `metric_landing` with its kind, blocks and name; a selection of a tenth
/// of a name, a name holding over a tenth of the tenant, and a window
/// starting 65 minutes before the clock read `metric_samples`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l3_the_landing_read_names_kind_blocks_and_name_and_only_when_it_should() {
    skip_unless_live!();
    let s = seeded(pulsus_testkit::test_db("pulsus_read_it_recent_reads_l3")).await;
    for case in l1_cases(&s.fx) {
        let (_, sent) = s.logged(true, case.clock, case.query, &case.params).await;
        let what = format!("L3 {}", case.what);
        assert_route(&sent, "metric_landing", "metric_samples", &what);
        for q in data_statements(&sent) {
            assert!(
                q.contains("kind = 0 AND intDiv(unix_milli, 300000) BETWEEN"),
                "{what}: no kind and blocks: {q}"
            );
            assert!(
                q.contains(&format!("metric_name = '{}'", case.metric)),
                "{what}: no name: {q}"
            );
        }
    }
    let t = s.fx.t;
    for (query, params) in [
        (
            "rate(landing_share_total{i=~\"1|2|3|4|5|6|7|8|9|10\"}[5m])",
            range(t - 600_000, t),
        ),
        ("rate(landing_filler_total[5m])", range(t - 600_000, t)),
        (Q_RATE, range(t - HOUR_MS, t)),
    ] {
        let (_, sent) = s.logged(true, t, query, &params).await;
        assert_route(
            &sent,
            "metric_samples",
            "metric_landing",
            &format!("L3 {query}"),
        );
    }
    s.finish().await;
}

/// **L4.** Each L1 query sends exactly as many statements on `E_land` as on
/// `E_samp`, and one for the plain selector, the range push and the instant
/// push at `A`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l4_the_landing_route_sends_todays_statement_count() {
    skip_unless_live!();
    let s = seeded(pulsus_testkit::test_db("pulsus_read_it_recent_reads_l4")).await;
    let mut single = 0;
    for case in l1_cases(&s.fx) {
        let (_, land) = s.logged(true, case.clock, case.query, &case.params).await;
        let (_, samp) = s.logged(false, case.clock, case.query, &case.params).await;
        assert!(
            !data_statements(&land).is_empty()
                && data_statements(&land)
                    .iter()
                    .all(|q| names(q, "metric_landing")),
            "L4 {}: E_land did not read metric_landing: {land:#?}",
            case.what
        );
        assert_eq!(
            land.len(),
            samp.len(),
            "L4 {}: E_land sent {land:#?}, E_samp sent {samp:#?}",
            case.what
        );
        let at_a = case.clock == s.fx.t
            && (case.params == range(s.fx.t - 600_000, s.fx.t)
                || case.params == instant(s.fx.t - 150_000));
        if at_a && [Q_RATE, Q_SUM_RATE, Q_MAX].contains(&case.query) {
            assert_eq!(land.len(), 1, "L4 {}: {land:#?}", case.what);
            single += 1;
        }
    }
    assert_eq!(single, 3, "the three one-statement cases were checked");
    s.finish().await;
}

/// **L5.** After `metric_landing` is merged into one part, the range push of
/// the CPU chart over `R1` reads at most two 8,192-row granules for each of
/// the four 5-minute blocks its window `(t - 15 min, t]` touches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l5_the_landing_read_reads_only_the_blocks_it_names() {
    skip_unless_live!();
    let s = seeded(pulsus_testkit::test_db("pulsus_read_it_recent_reads_l5")).await;
    s.admin
        .execute(
            "OPTIMIZE TABLE metric_landing FINAL",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("merge metric_landing");
    let t = s.fx.t;
    let (_, sent) = s.logged(true, t, Q_SUM_RATE, &range(t - 600_000, t)).await;
    let read: u64 = sent.iter().map(|q| q.read_rows).sum();
    eprintln!("L5: {read} rows read in {} statement(s)", sent.len());
    assert!(
        read <= 65_536,
        "L5: {read} rows read for {Q_SUM_RATE}: {:#?}",
        sent.iter()
            .map(|q| (q.read_rows, &q.query))
            .collect::<Vec<_>>()
    );
    s.finish().await;
}
