//! Issue #983 part 1: a long-range level statement names its series once.
//!
//! On the 2-shard test cluster, one fixture (plan section 7.1) read through
//! `_dist` by an in-process engine and a pushed one:
//!
//! - L1 `every_answer_is_todays`: each answer equals today's output, the
//!   golden file `tests/golden/promql_level_ids_l1.tsv`, and the level
//!   statements of window A name their IDs once;
//! - L2 `the_sample_limit_charges_the_same_rows`: the charge, pinned;
//! - L3 `the_lookup_is_read_once`: the executed level statement of window
//!   B reads the series table once (`sum`) or twice (`sum by`);
//! - L5 `a_refresh_tail_names_its_ids_once`: a read-cache hit's one-step
//!   tail, and its charge.
//!
//! `T` is the database clock floored to the hour, minus 1 h, read once.
//! Window A, `[T − 20 h, T]`, is inside the label cache's 24 h; window B,
//! `[T − 30 h, T]`, is outside it.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1` and the 2-shard fixture:
//!
//! ```text
//! docker compose -f ci/clickhouse-cluster/compose.yaml up -d
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test promql_level_ids
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::Tenant;
use pulsus_promql::parser::parse;
use pulsus_read::logql::TooBroadReason;
use pulsus_read::metrics::read_cache::{
    CacheKey, Header, PollRead, RangeRequest, ReadCache, ReadCacheConfig, answer_range_on,
};
use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
use pulsus_read::{
    HistOrFloat, LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine,
    QueryResult, ReadError,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

const CLUSTER_NAME: &str = "pulsus_test_cluster";
const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const STEP: i64 = 1_440_000;

/// The expected answers: today's output on this fixture (plan section 7.1).
const GOLDEN: &str = include_str!("golden/promql_level_ids_l1.tsv");

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up to \
                 run this test (see crates/pulsus-read/tests/promql_level_ids.rs)"
            );
            return;
        }
    };
}

fn node_config(host_env: &str, default_host: &str, port_env: &str, db: &str) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var(host_env).unwrap_or_else(|_| default_host.to_string()),
        http_port: std::env::var(port_env)
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8123),
        database: db.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(300),
        ..ChConnConfig::default()
    }
}

fn shard1_config(db: &str) -> ChConnConfig {
    node_config(
        "PULSUS_TEST_CH_SHARD1_HOST",
        "172.28.0.11",
        "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
        db,
    )
}

fn shard2_config(db: &str) -> ChConnConfig {
    node_config(
        "PULSUS_TEST_CH_SHARD2_HOST",
        "172.28.0.12",
        "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
        db,
    )
}

fn shard1b_config(db: &str) -> ChConnConfig {
    node_config(
        "PULSUS_TEST_CH_SHARD1B_HOST",
        "172.28.0.13",
        "PULSUS_TEST_CH_SHARD1B_HTTP_PORT",
        db,
    )
}

fn engine_config(db: &str, grouped_push: bool, max_samples: u64) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples_dist".to_string(),
        hist_samples_table: "metric_hist_samples_dist".to_string(),
        series_table: "metric_series_dist".to_string(),
        labels_table: "metric_labels_dist".to_string(),
        label_index_table: "metric_label_index_dist".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars_dist".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: false,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples,
        distributed: true,
        grouped_push,
    }
}

fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing_dist".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series_dist".to_string(),
        labels_table: "metric_labels_dist".to_string(),
        window_ms: 24 * HOUR,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(3_600),
        staleness_multiplier: 3,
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
struct Text {
    #[serde(rename = "s")]
    text: String,
}

/// One string per row of `sql`'s column `s`.
async fn texts(client: &ChClient, sql: &str) -> Vec<String> {
    let mut stream = client
        .query_stream::<Text>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").text);
    }
    out
}

/// The fixture's landing statements: `derive_l1.rs`'s `d983_land`,
/// verbatim. [`land`] sends them through the cluster's tables.
fn d983_land(db: &str, end: i64) -> Vec<String> {
    let lo = end - 32 * HOUR;
    let fp = "bitOr(bitShiftLeft(toUInt128(bitShiftRight(cityHash64(metric), 32)), 96), \
              bitAnd(bitOr(bitShiftLeft(toUInt128(cityHash64(buf)), 64), toUInt128(xxHash64(buf))), \
                     toUInt128('79228162514264337593543950335')))";
    // org, metric, k, i, rise per sample, first sample index (exclusive), value type
    let series = format!(
        "CREATE TABLE {db}.d983 ENGINE = Memory AS \
         SELECT org, metric, k, i, rise, n0, vt, \
                concat('{{\"i\":\"', i, '\",\"k\":\"', k, '\"}}') AS labels, \
                concat(metric, unhex('FF'), 'i', unhex('FF'), i, unhex('FF'), 'k', unhex('FF'), k, unhex('FF')) AS buf, \
                {fp} AS fp FROM ( \
           SELECT * FROM values('org String, metric String, k String, i String, rise Float64, n0 Int64, vt UInt8', \
             ('', 'm983_total', 'a', '1', 60., 0, 0), ('', 'm983_total', 'a', '2', 6., 0, 0), ('', 'm983_total', 'b', '3', 6., 0, 0), \
             ('t2', 'm983_total', 'a', '1', 120., 0, 0), ('t2', 'm983_total', 'a', '2', 12., 0, 0), ('t2', 'm983_total', 'b', '3', 12., 0, 0), \
             ('t2', 'm983_total', 'b', '9', 30., 0, 0), \
             ('', 'h983', 'a', '1', 1., 1800, 1), ('', 'h983x', 'a', '1', 1., 1800, 1)) \
           UNION ALL SELECT org, 'm983_total', 'c', toString(10 + nn.number), 1., 1890, 0 \
             FROM (SELECT arrayJoin(['', 't2']) AS org) AS o, numbers(300) AS nn \
           UNION ALL SELECT org, 'g983', 'g', toString(1 + nn.number), 1., 0, 0 \
             FROM (SELECT arrayJoin(['', 't2']) AS org) AS o, numbers(300) AS nn)"
    );
    let regs = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         SELECT org, toInt64(toUnixTimestamp64Milli(now64(3))), 2, metric, fp, \
                toInt64({lo}) + toInt64(h.number) * {HOUR} + 1000, labels, vt \
         FROM {db}.d983, numbers(32) AS h \
         WHERE toInt64({lo}) + (toInt64(h.number) + 1) * {HOUR} > toInt64({lo}) + n0 * 60000"
    );
    let samples = format!(
        "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
         SELECT org, toInt64(toUnixTimestamp64Milli(now64(3))), 0, metric, fp, toInt64({lo}) + n * 60000, \
                rise * toFloat64(if(metric = 'm983_total' AND i = '1' AND n >= 1740, n - 1740, n)) \
         FROM {db}.d983, (SELECT toInt64(number) + 1 AS n FROM numbers(1920)) AS s \
         WHERE vt = 0 AND n > n0"
    );
    let hists = format!(
        "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                               count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                               neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
         SELECT org, fp, toInt64({lo}) + n * 60000, 0, 0., 0, toUInt64(n - n0), toFloat64(n - n0), [0], [1], [toInt64(n - n0)], [], [], [], [] \
         FROM {db}.d983, (SELECT toInt64(number) + 1 AS n FROM numbers(1920)) AS s WHERE vt = 1 AND n > n0"
    );
    vec![series, regs, samples, hists]
}

/// [`d983_land`] on the cluster: each row through the `_dist` table, so
/// every series lands on the shard its ID hashes to.
fn land(db: &str, end: i64) -> Vec<String> {
    d983_land(db, end)
        .into_iter()
        .map(|mut sql| {
            for table in ["metric_landing", "metric_hist_samples"] {
                let local = format!("INSERT INTO {db}.{table} (");
                if sql.contains(&local) {
                    sql = sql
                        .replacen(&local, &format!("INSERT INTO {db}.{table}_dist ("), 1)
                        .replacen(
                            ") SELECT",
                            ") SETTINGS insert_distributed_sync = 1 SELECT",
                            1,
                        );
                }
            }
            sql
        })
        .collect()
}

/// The first-level view's statement as an insert over `(lo, hi]`: its
/// `plan` scalar replaced by the literal interval. Run on a node, it
/// builds that node's slice when the node is its shard's builder.
fn first_level_insert(ctx: &RenderCtx, lo: i64, hi: i64) -> String {
    let head = format!("CREATE MATERIALIZED VIEW {}.metric_samples_60s_mv", ctx.db);
    let view = pulsus_schema::rendered_statements(ctx)
        .into_iter()
        .find(|s| s.starts_with(&head))
        .expect("the first level's view");
    let body = &view[view.find("AS WITH ").expect("AS WITH") + 3..];
    let start = body
        .find("(SELECT (lo, hi, lo < hi) FROM (")
        .expect("the plan scalar");
    let end = body[start..].find(") AS plan,").expect("the plan alias") + start;
    format!(
        "INSERT INTO {}.metric_samples_60s\n{}(toInt64({lo}), toInt64({hi}), true{}",
        ctx.db,
        &body[..start],
        &body[end..]
    )
}

/// Runs level `r`'s view on `node` until a run writes no run row there.
async fn until_idle_on(node: &ChClient, db: &str, level: u32) {
    let view = format!("{db}.metric_samples_{level}s_mv");
    let runs =
        format!("SELECT toString(count()) AS s FROM {db}.metric_samples_{level}s WHERE kind = 1");
    let mut before = texts(node, &runs).await;
    for _ in 0..4000 {
        for verb in ["START", "REFRESH", "WAIT", "STOP"] {
            exec(node, &format!("SYSTEM {verb} VIEW {view}")).await;
        }
        let now = texts(node, &runs).await;
        if now == before {
            return;
        }
        before = now;
    }
    panic!("level {level}s still writes run rows after 4000 runs");
}

/// The built fixture: its database, `T`, and the label cache
/// and level slot every engine reads.
struct Fixture {
    db: String,
    /// `T`.
    end: i64,
    cache: Arc<LabelCache>,
    slot: Arc<LevelSlot>,
}

impl Fixture {
    /// A client of the calling test's own. The fixture holds none: a pooled
    /// connection runs on the runtime that opened it, each test has its own
    /// runtime, and a connection shared between tests breaks under one when
    /// the other ends.
    async fn shard1(&self) -> ChClient {
        ChClient::new(shard1_config(&self.db))
            .await
            .expect("connect")
    }

    /// An engine over the fixture: pushed or in process, its sample limit,
    /// and its statements under `comment`.
    async fn engine(&self, push: bool, max_samples: u64, comment: &str) -> MetricsEngine {
        MetricsEngine::new(
            self.shard1().await,
            Arc::clone(&self.cache),
            engine_config(&self.db, push, max_samples),
        )
        .with_rollup_levels(Arc::clone(&self.slot))
        .with_query_log_comment(comment)
    }

    /// `metric`'s IDs in `org`, as a statement lists them.
    async fn list(&self, org: &str, metric: &str) -> String {
        texts(
            &self.shard1().await,
            &format!(
                "SELECT arrayStringConcat(arrayMap(x -> concat('''', toString(x), ''''), arraySort(groupArray(fp))), ', ') AS s \
                 FROM {}.d983 WHERE org = '{org}' AND metric = '{metric}'",
                self.db
            ),
        )
        .await
        .remove(0)
    }

    /// The window: A is `[T − 20 h, T]`, B `[T − 30 h, T]`, at 1440 s.
    fn window(&self, name: &str) -> MetricQueryParams {
        let back = if name == "A" { 20 * HOUR } else { 30 * HOUR };
        MetricQueryParams {
            start_ms: self.end - back,
            end_ms: self.end,
            step_ms: STEP,
            peer_view: None,
        }
    }

    /// The statements `comment` sent, in order, from the initiator's log.
    async fn sent(&self, comment: &str) -> Vec<String> {
        let shard1 = self.shard1().await;
        settle_query_log(&[&shard1], &format!("log_comment = '{comment}'"), 1).await;
        texts(
            &shard1,
            &format!(
                "SELECT query AS s FROM system.query_log \
                 WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
        )
        .await
    }
}

/// A marker of this run for its statements' comments: the wall clock in
/// microseconds, so a rerun's statements are never an earlier run's.
fn run_id() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after the epoch")
        .as_micros()
}

/// The fixture, built once for the binary's tests; dropped by the last.
static FIXTURE: tokio::sync::Mutex<(Option<Arc<Fixture>>, usize)> =
    tokio::sync::Mutex::const_new((None, 0));

/// The binary's tests that read [`FIXTURE`].
const READERS: usize = 4;

async fn fixture() -> Arc<Fixture> {
    let mut guard = FIXTURE.lock().await;
    if guard.0.is_none() {
        guard.0 = Some(Arc::new(build().await));
    }
    Arc::clone(guard.0.as_ref().expect("built"))
}

/// One test is done with [`FIXTURE`]; the last drops the database.
async fn release() {
    let mut guard = FIXTURE.lock().await;
    guard.1 += 1;
    if guard.1 == READERS
        && let Some(built) = guard.0.take()
    {
        exec(
            &built.shard1().await,
            &format!(
                "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
                built.db
            ),
        )
        .await;
    }
}

async fn build() -> Fixture {
    let db = pulsus_testkit::test_db("pulsus_read_it_promql_level_ids");
    let ctx = RenderCtx {
        db: db.clone(),
        cluster: Some(CLUSTER_NAME.to_string()),
        dist_suffix: "_dist".to_string(),
        rollup_levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS.to_vec(),
        rollup_ranges: pulsus_schema::DEFAULT_ROLLUP_RANGES.to_vec(),
        ..RenderCtx::for_tests(&db, 7)
    };
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("bootstrap");
    exec(
        &bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
    run_init(&bootstrap, &ctx)
        .await
        .expect("run_init (clustered)");
    let shard1 = ChClient::new(shard1_config(&db)).await.expect("shard1");
    let shard2 = ChClient::new(shard2_config(&db)).await.expect("shard2");
    let shard1b = ChClient::new(shard1b_config(&db)).await.expect("shard1b");
    for node in [&shard1, &shard2, &shard1b] {
        for level in &ctx.rollup_levels {
            let view = format!("{db}.metric_samples_{level}s_mv");
            exec(node, &format!("SYSTEM WAIT VIEW {view}")).await;
            exec(node, &format!("SYSTEM STOP VIEW {view}")).await;
        }
    }
    for node in [&shard1, &shard2] {
        for level in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE {db}.metric_samples_{level}s"),
            )
            .await;
        }
    }
    for node in [&shard1, &shard2, &shard1b] {
        for level in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{level}s_stage"),
            )
            .await;
        }
    }
    // T: the database clock floored to the hour, minus 1 h, read once.
    let end: i64 = texts(
        &shard1,
        &format!(
            "SELECT toString(intDiv(toUnixTimestamp64Milli(now64(3)), {HOUR}) * {HOUR} - {HOUR}) AS s"
        ),
    )
    .await
    .remove(0)
    .parse()
    .expect("T");
    for sql in land(&db, end) {
        exec(&shard1, &sql).await;
    }
    // The 60 s level over (T − 32 h, T] on both shards, then the 720 s
    // level from it, and shard 1's second replica caught up.
    let mut from = end - 32 * HOUR;
    while from < end {
        for node in [&shard1, &shard2] {
            exec(node, &first_level_insert(&ctx, from, from + HOUR)).await;
        }
        from += HOUR;
    }
    for node in [&shard1, &shard2] {
        until_idle_on(node, &db, 720).await;
    }
    for level in [60, 720] {
        exec(
            &shard1b,
            &format!("SYSTEM SYNC REPLICA {db}.metric_samples_{level}s"),
        )
        .await;
    }
    // The label cache's pass, right after the write, with a 24 h window.
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    cache
        .refresh_tenant(&tenant("t2"))
        .await
        .expect("refresh t2");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &shard1, &db, "_dist", Some(CLUSTER_NAME))
        .await
        .expect("level discovery");
    assert_eq!(slot.get().expect("levels").shards, 2);
    Fixture {
        db,
        end,
        cache,
        slot,
    }
}

/// An answer's lines as the golden file has them: per series in the order
/// returned, per point its step index, bits and value, then the
/// annotations. A point off the grid is a line of its own, which no
/// golden line matches.
fn lines(
    tag: &str,
    result: &QueryResult,
    annotations: &pulsus_promql::Annotations,
    start: i64,
) -> Vec<String> {
    let index = |at_ms: i64| {
        if (at_ms - start).rem_euclid(STEP) == 0 {
            ((at_ms - start) / STEP).to_string()
        } else {
            format!("off the grid: {at_ms}")
        }
    };
    let mut out = Vec::new();
    match result {
        QueryResult::Matrix(matrix) => {
            for series in matrix {
                let mut labels = series.labels.clone();
                labels.sort();
                for (at_ms, value) in &series.points {
                    out.push(format!(
                        "{tag}\t{labels:?}\t{}\t{:016x}\t{value:?}",
                        index(*at_ms),
                        value.to_bits()
                    ));
                }
            }
        }
        QueryResult::MatrixHist(matrix) => {
            for series in matrix {
                let mut labels = series.labels.clone();
                labels.sort();
                for (at_ms, value) in &series.points {
                    let value: &HistOrFloat = value;
                    out.push(format!("{tag}\t{labels:?}\t{}\t{value:?}", index(*at_ms)));
                }
            }
        }
        other => out.push(format!("{tag}\t{other:?}")),
    }
    out.push(format!("{tag}\tannotations\t{annotations:?}"));
    out
}

/// The golden lines of `tag`.
fn golden(tag: &str) -> Vec<String> {
    let head = format!("{tag}\t");
    GOLDEN
        .lines()
        .filter(|l| l.starts_with(&head))
        .map(str::to_string)
        .collect()
}

/// L1's queries, by the plan's numbers.
const QUERIES: [(&str, &str); 9] = [
    ("1", "sum(rate(m983_total[24m]))"),
    ("2", "sum by (k) (rate(m983_total[24m]))"),
    ("3", "avg by (k) (rate(m983_total[24m]))"),
    ("4", "count(rate(m983_total[24m]))"),
    ("5", "max(rate(m983_total[24m]))"),
    ("6", "sum(increase(m983_total[24m]))"),
    ("7", "sum(rate(g983[24m]))"),
    ("8", "sum(rate(m983_total[24m])) + sum(rate(h983[24m]))"),
    ("8h", "sum(rate(h983[24m]))"),
];

/// Every pushed and declined statement an answer's explain records.
fn pushes(explain: &pulsus_read::logql::PlanExplain) -> (usize, Vec<String>) {
    let mut pushed = 0;
    let mut declines = Vec::new();
    for stage in explain
        .stages
        .iter()
        .filter(|s| s.name == "pushed_aggregate")
    {
        if stage.sql.starts_with("declined:") {
            declines.push(stage.sql.clone());
        } else {
            pushed += 1;
        }
    }
    (pushed, declines)
}

/// **L1: every answer is today's.** Queries 1–8h, both tenants (query 8
/// and 8h for `""` alone), windows A and B, the in-process and pushed
/// engines: each response equals the golden lines, series, order, step
/// index, bits and annotations. In `query_log`, window A's level statements
/// over more than 256 series name their IDs once; the one-series `h983`
/// statement does not.
#[tokio::test(flavor = "multi_thread")]
async fn every_answer_is_todays() {
    skip_unless_live!();
    let built = fixture().await;
    let run = format!("{}_l1_{}", built.db, run_id());
    let mut failures = Vec::new();
    let h983 = built.list("", "h983").await;
    for org in ["", "t2"] {
        let te = tenant(org);
        let m983 = built.list(org, "m983_total").await;
        let g983 = built.list(org, "g983").await;
        for window in ["A", "B"] {
            let params = built.window(window);
            for (query_name, query) in QUERIES {
                if org == "t2" && query_name.starts_with('8') {
                    continue;
                }
                let tag = format!("org={org}\twin={window}\tq={query_name}");
                let want = golden(&tag);
                assert!(!want.is_empty(), "{tag}: no golden lines");
                for (route, push) in [("inproc", false), ("pushed", true)] {
                    let comment = format!(
                        "{run}_{}_{window}_{query_name}_{route}",
                        if org.is_empty() { "e" } else { org }
                    );
                    let engine = built.engine(push, 50_000_000, &comment).await;
                    let expr = parse(query).expect("parse");
                    let (result, annotations, explain) =
                        match engine.query_explained(&te, &expr, &params).await {
                            Ok(x) => x,
                            Err(err) => {
                                failures.push(format!("{tag} {route}: {err:?}"));
                                continue;
                            }
                        };
                    let got = lines(&tag, &result, &annotations, params.start_ms);
                    if got != want {
                        let first = got.iter().zip(&want).position(|(a, b)| a != b);
                        failures.push(format!(
                            "{tag} {route}: {} lines, {} golden; first difference at {first:?}: {:?} / {:?}",
                            got.len(),
                            want.len(),
                            first.and_then(|i| got.get(i)),
                            first.and_then(|i| want.get(i))
                        ));
                    }
                    let (pushed, declines) = pushes(&explain);
                    let histogram = query_name.starts_with('8');
                    let want_push = match (push, query_name) {
                        (false, _) => (0, Vec::new()),
                        (true, "8") => (2, vec!["declined: HistogramSamples".to_string()]),
                        (true, "8h") => (1, vec!["declined: HistogramSamples".to_string()]),
                        (true, _) => (1, Vec::new()),
                    };
                    if (pushed, declines.clone()) != want_push {
                        failures.push(format!(
                            "{tag} {route}: {pushed} pushed, declines {declines:?}; want {want_push:?}"
                        ));
                    }
                    if query_name == "8" {
                        let (warnings, infos) = annotations.as_strings(query, 10, 10);
                        let info = "PromQL info: incompatible sample types encountered for binary \
                                    operator \"+\": float + histogram (1:1)";
                        if !warnings.is_empty() || infos != [info] {
                            failures.push(format!(
                                "{tag} {route}: served warnings {warnings:?}, infos {infos:?}"
                            ));
                        }
                    }
                    if !push {
                        continue;
                    }
                    // The pushed level statements sent: h983's, told by its
                    // one ID in its body (after `hist_n`), listed in both
                    // windows (in B by the split lookup), and the large
                    // selector's, every other.
                    let sent: Vec<String> = built
                        .sent(&comment)
                        .await
                        .into_iter()
                        .filter(|statement| {
                            statement.contains("FROM metric_samples_720s_dist")
                                && statement.contains("AS grid_start")
                                && statement.contains("AS hist_n")
                        })
                        .collect();
                    let small_of = |statement: &&String| {
                        statement[statement.find("AS hist_n").expect("hist_n")..]
                            .contains(h983.as_str())
                    };
                    let list = if query_name == "7" { &g983 } else { &m983 };
                    let big: Vec<&String> = sent.iter().filter(|s| !small_of(s)).collect();
                    if query_name != "8h" && big.len() != 1 {
                        failures.push(format!(
                            "{tag}: {} level statements for the large selector, want 1",
                            big.len()
                        ));
                    }
                    if window == "A" {
                        for statement in &big {
                            if statement.matches("AS level_ids").count() != 1
                                || statement.matches(list.as_str()).count() != 1
                            {
                                failures.push(format!(
                                    "{tag}: the level statement has `AS level_ids` {} times and the list {} times, want 1 and 1",
                                    statement.matches("AS level_ids").count(),
                                    statement.matches(list.as_str()).count()
                                ));
                            }
                        }
                    }
                    if histogram {
                        let small: Vec<&String> = sent.iter().filter(small_of).collect();
                        if small.len() != 1 || small[0].contains("level_ids") {
                            failures.push(format!(
                                "{tag}: {} h983 statements, want 1 without `level_ids`",
                                small.len()
                            ));
                        }
                    }
                    if query_name == "8" && big.len() == 1 {
                        let cond = &big[0][..big[0].find("AS hist_n").unwrap_or(0)];
                        if cond.contains(h983.as_str()) != (window == "A") {
                            failures.push(format!(
                                "{tag}: h983's ID in the m983 statement's hist_n condition: {}, want {}",
                                cond.contains(h983.as_str()),
                                window == "A"
                            ));
                        }
                    }
                }
            }
        }
    }
    release().await;
    assert!(failures.is_empty(), "L1:\n{}", failures.join("\n"));
}

/// **L2: the sample limit charges the same rows.** Query 1, tenant `""`,
/// pushed: 53 (window A) or 78 (B) answers, one fewer refuses with the
/// sample budget's error. Passes on today by design: it pins the charge at
/// numbers fixed by the fixture.
#[tokio::test(flavor = "multi_thread")]
async fn the_sample_limit_charges_the_same_rows() {
    skip_unless_live!();
    let built = fixture().await;
    let expr = parse("sum(rate(m983_total[24m]))").expect("parse");
    let mut failures = Vec::new();
    for (window, limit) in [("A", 53u64), ("B", 78)] {
        let params = built.window(window);
        let comment = format!("{}_l2_{}_{window}", built.db, run_id());
        let ok = built.engine(true, limit, &comment).await;
        if let Err(e) = ok.query_explained(&tenant(""), &expr, &params).await {
            failures.push(format!("{window}: at {limit}: {e:?}"));
        }
        let under = built.engine(true, limit - 1, &comment).await;
        match under.query_explained(&tenant(""), &expr, &params).await {
            Err(e @ ReadError::QueryTooBroad(TooBroadReason::MetricSamples { cap }))
                if cap == limit - 1 =>
            {
                let text = format!("query would fetch more than {} samples", limit - 1);
                if !e.to_string().contains(&text) {
                    failures.push(format!("{window}: at {}: {e}", limit - 1));
                }
            }
            other => failures.push(format!(
                "{window}: at {}: {:?}, want the sample budget's error",
                limit - 1,
                other.map(|_| "an answer")
            )),
        }
    }
    release().await;
    assert!(failures.is_empty(), "L2:\n{}", failures.join("\n"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LookupRow {
    lookups: u64,
    sets: u64,
}

/// **L3: the lookup is read once.** Queries 1 and 2, window B (the Ids
/// side), pushed: the executed level statement reads `metric_series_dist`
/// once for `sum` and twice for `sum by`, and builds at most 4 and 6 sets
/// from subqueries. Today: 4 lookups.
#[tokio::test(flavor = "multi_thread")]
async fn the_lookup_is_read_once() {
    skip_unless_live!();
    let built = fixture().await;
    let params = built.window("B");
    let mut failures = Vec::new();
    for (query, lookups, sets) in [
        ("sum(rate(m983_total[24m]))", 1u64, 4u64),
        ("sum by (k) (rate(m983_total[24m]))", 2, 6),
    ] {
        let comment = format!("{}_l3_{}_{lookups}", built.db, run_id());
        let engine = built.engine(true, 50_000_000, &comment).await;
        engine
            .query_explained(&tenant(""), &parse(query).expect("parse"), &params)
            .await
            .unwrap_or_else(|err| panic!("{query}: {err:?}"));
        built.sent(&comment).await;
        let shard1 = built.shard1().await;
        let mut stream = shard1
            .query_stream::<LookupRow>(
                &format!(
                    "SELECT toUInt64(countSubstrings(query, 'FROM metric_series_dist')) AS lookups, \
                            toUInt64(ProfileEvents['SetsBuiltFromSubquery']) AS sets \
                     FROM system.query_log \
                     WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
                       AND query LIKE '%FROM metric_samples_720s_dist%'"
                ),
                &QuerySettings::new(),
            )
            .await
            .expect("query_log");
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await {
            rows.push(row.expect("decode"));
        }
        if rows.len() != 1 {
            failures.push(format!("{query}: {} level statements, want 1", rows.len()));
            continue;
        }
        if rows[0].lookups != lookups || rows[0].sets > sets {
            failures.push(format!(
                "{query}: {} lookups and {} sets from subqueries; want {lookups} and at most {sets}",
                rows[0].lookups, rows[0].sets
            ));
        }
    }
    release().await;
    assert!(failures.is_empty(), "L3:\n{}", failures.join("\n"));
}

/// **L5: a refresh's one-step tail names its IDs once.** One read cache,
/// its clock at `T + 10 min` and its 720 s watermark at `T`, shared by
/// three engines whose sample limits are 1,000,000, 3 and 2, each built
/// for the whole request (as the server's `with_request`). Query 1 over
/// window A: (1) a miss, kept through step 49; (2) a hit whose one-step
/// tail is one level statement, `1 AS grid_n`, with `level_ids` and the
/// list once each, answering as the golden lines and as (1); (3) at 2
/// samples, the tail's charge — one data row and two sentinels — refuses.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_tail_names_its_ids_once() {
    skip_unless_live!();
    let built = fixture().await;
    let end = built.end;
    let query = "sum(rate(m983_total[24m]))";
    let expr = parse(query).expect("parse");
    let params = built.window("A");
    let te = tenant("");
    let now = end + 10 * MIN;
    let cache = ReadCache::new(ReadCacheConfig {
        budget_bytes: 64 << 20,
        tenant_share_pct: 100,
        clustered: false,
    })
    .with_clock(move || now);
    cache.commit_poll(PollRead {
        lag: None,
        watermarks: Some((now - 5_000, vec![(720_000, end)])),
        shard_watermarks: Vec::new(),
        identity: (now - 5_000, vec![built.db.clone()]),
    });
    let run = format!("{}_l5_{}", built.db, run_id());
    let engine = |limit: u64, request_number: u32| {
        let comment = format!("{run}_{request_number}");
        let built = Arc::clone(&built);
        let params = params.clone();
        async move {
            (
                built
                    .engine(true, limit, &comment)
                    .await
                    .with_request(params),
                comment,
            )
        }
    };
    let request = |engine: &MetricsEngine| {
        let key = CacheKey::new(
            te.clone(),
            query,
            &params,
            engine.lookback_ms(),
            engine.resolution_ms(&params),
        )
        .with_levels_id(engine.levels_id());
        RangeRequest {
            key,
            query,
            params: params.clone(),
            facts: engine.plan_facts(&expr, &params).expect("plan facts"),
            retention_floor_ms: Some(now - 6 * 86_400_000),
            sweep_time_ms: None,
        }
    };
    let mut failures = Vec::new();

    // (1) A miss, kept through step 49.
    let (e1, _) = engine(1_000_000, 1).await;
    let first = answer_range_on(&cache, &e1, &te, &expr, request(&e1))
        .await
        .expect("request 1");
    if first.header != Header::Miss || first.through_ms != Some(end - 24 * MIN) {
        failures.push(format!(
            "request 1: {:?} through {:?}, want a miss through T − 24 min",
            first.header, first.through_ms
        ));
    }

    // (2) A hit with a one-step tail.
    let (e2, c2) = engine(3, 2).await;
    let second = answer_range_on(&cache, &e2, &te, &expr, request(&e2)).await;
    match &second {
        Err(e) => failures.push(format!("request 2: {e:?}")),
        Ok(second) => {
            if second.header != Header::Hit {
                failures.push(format!("request 2: {:?}, want a hit", second.header));
            }
            let tag = "org=\twin=A\tq=1";
            let got = lines(tag, &second.result, &second.annotations, params.start_ms);
            if got != golden(tag) {
                failures.push("request 2: not the golden lines".to_string());
            }
            if lines(tag, &first.result, &first.annotations, params.start_ms) != got {
                failures.push("request 2: not request 1's answer".to_string());
            }
        }
    }
    let list = built.list("", "m983_total").await;
    let sent = built.sent(&c2).await;
    let level: Vec<&String> = sent
        .iter()
        .filter(|s| s.contains("FROM metric_samples_720s_dist"))
        .collect();
    if level.len() != 1
        || !level[0].contains("1 AS grid_n")
        || level[0].matches("AS level_ids").count() != 1
        || level[0].matches(list.as_str()).count() != 1
    {
        failures.push(format!(
            "request 2: {} level statements; want one with `1 AS grid_n`, `AS level_ids` and the list once: {:?}",
            level.len(),
            level
                .iter()
                .map(|s| (
                    s.contains("1 AS grid_n"),
                    s.matches("AS level_ids").count(),
                    s.matches(list.as_str()).count()
                ))
                .collect::<Vec<_>>()
        ));
    }

    // (3) The tail's charge at a limit of 2.
    let (e3, _) = engine(2, 3).await;
    match answer_range_on(&cache, &e3, &te, &expr, request(&e3)).await {
        Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples { cap: 2 })) => {}
        other => failures.push(format!(
            "request 3: {:?}, want the sample budget's error at 2",
            other.map(|a| a.header)
        )),
    }
    release().await;
    assert!(failures.is_empty(), "L5:\n{}", failures.join("\n"));
}
