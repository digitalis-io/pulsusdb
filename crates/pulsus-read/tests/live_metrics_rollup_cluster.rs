//! Issue #18 and its follow-ups: reading the rollup levels on the two-shard
//! fixture. Issue #810: a routed read is one statement, each shard's series
//! answered from that shard's own newest bucket.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1` and the 2-shard fixture:
//!
//! ```text
//! docker compose -f ci/clickhouse-cluster/compose.yaml up -d
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_metrics_rollup_cluster
//! docker compose -f ci/clickhouse-cluster/compose.yaml down -v
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;
#[path = "side_by_side/mod.rs"]
mod side_by_side;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings};
use pulsus_model::Tenant;
use pulsus_promql::parser::parse;
use pulsus_read::metrics::rollup::{LevelSlot, refresh_levels};
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init_on_nodes;
use query_log_wait::settle_query_log;
use side_by_side::side_by_side;

const CLUSTER_NAME: &str = "pulsus_test_cluster";
const MIN: i64 = 60_000;
const HOUR: i64 = 3_600_000;

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

fn shard_config(
    host_env: &str,
    default_host: &str,
    port_env: &str,
    database: &str,
) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var(host_env).unwrap_or_else(|_| default_host.to_string()),
        http_port: std::env::var(port_env)
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(8123),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(120),
        ..ChConnConfig::default()
    }
}

fn shard1_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD1_HOST",
        "172.28.0.11",
        "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
        database,
    )
}

fn shard2_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD2_HOST",
        "172.28.0.12",
        "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
        database,
    )
}

fn shard1b_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD1B_HOST",
        "172.28.0.13",
        "PULSUS_TEST_CH_SHARD1B_HTTP_PORT",
        database,
    )
}

fn engine_config(db: &str) -> MetricsConfig {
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
        max_samples: 50_000_000,
        distributed: true,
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
        ttl: Duration::from_secs(60),
        staleness_multiplier: 3,
    }
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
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

/// The 2-shard fixture's database, its three nodes, and the times its
/// series are scraped over.
struct Fixture {
    db: String,
    /// The record reading it, where several share one ([`CcShared`]).
    reader: &'static str,
    ctx: RenderCtx,
    bootstrap: ChClient,
    shard1: Arc<ChClient>,
    shard2: Arc<ChClient>,
    shard1b: Arc<ChClient>,
    mid: i64,
    lo: i64,
    hi: i64,
}

/// The fixture's ID of series `s` of a metric whose IDs start at
/// `1000 + offset`: the odd ones in shard 2's slice of the ID space.
fn fp_of(offset: u32) -> String {
    format!(
        "bitOr(if(s % 2 = 0, toUInt128(0), bitShiftLeft(toUInt128(1), 127)), toUInt128({} + s))",
        1000 + offset
    )
}

/// `ctx`'s database, fresh on the three nodes, every level view stopped and
/// every level and stage emptied; returns a client on it for shard 1, shard
/// 2 and shard 1's second replica.
async fn empty_database(bootstrap: &ChClient, ctx: &RenderCtx) -> [Arc<ChClient>; 3] {
    let db = &ctx.db;
    exec(
        bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
    let connect = |config: ChConnConfig| async { ChClient::new(config).await.expect("connect") };
    let (shard1, shard2, shard1b) = tokio::join!(
        connect(shard1_config("default")),
        connect(shard2_config("default")),
        connect(shard1b_config("default")),
    );
    run_init_on_nodes(&[&shard1, &shard2, &shard1b], ctx)
        .await
        .expect("the schema on every node");
    let (shard1, shard2, shard1b) = tokio::join!(
        connect(shard1_config(db)),
        connect(shard2_config(db)),
        connect(shard1b_config(db)),
    );
    let nodes = [&shard1, &shard2, &shard1b];
    futures::future::join_all(nodes.map(|node| async move {
        for level in &ctx.rollup_levels {
            let view = format!("{db}.metric_samples_{level}s_mv");
            exec(node, &format!("SYSTEM WAIT VIEW {view}")).await;
            exec(node, &format!("SYSTEM STOP VIEW {view}")).await;
        }
    }))
    .await;
    for node in [&shard1, &shard2] {
        for level in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE {db}.metric_samples_{level}s"),
            )
            .await;
        }
    }
    // Issue #800: a stage is local to its node, so each node's is emptied.
    for node in nodes {
        for level in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{level}s_stage"),
            )
            .await;
        }
    }
    [shard1, shard2, shard1b].map(Arc::new)
}

/// `db`, fresh on the 2-shard fixture, every level view stopped and
/// every level emptied, and each metric of `metrics`, `(name, ID offset)`:
/// forty series, half in each shard's slice of the ID space, scraped every
/// 15 s for three hours, registered and landed on shard 1 — or, with
/// `sharded` (issue #18 part 2a), landed through `metric_landing_dist`,
/// each series on the shard its ID hashes to.
async fn fixture(db: String, metrics: &[(&str, u32)], sharded: bool) -> Fixture {
    // Part B's levels, 60 s first and the resolution from 60 s: the
    // 40-minute queries read the first level.
    let ctx = RenderCtx {
        db: db.clone(),
        cluster: Some(CLUSTER_NAME.to_string()),
        dist_suffix: "_dist".to_string(),
        rollup_levels: vec![60, 720, 7200, 86400],
        rollup_ranges: vec![60, 86400, 604800, 7776000],
        ..RenderCtx::for_tests(&db, 30)
    };
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("bootstrap");
    let [shard1, shard2, shard1b] = empty_database(&bootstrap, &ctx).await;

    let mid = (chrono::Utc::now().timestamp_millis() / HOUR) * HOUR - HOUR;
    let lo = mid - 2 * HOUR;
    let hi = mid + 10 * MIN;
    let (landing, settings) = if sharded {
        (
            "metric_landing_dist",
            "SETTINGS insert_distributed_sync = 1 ",
        )
    } else {
        ("metric_landing", "")
    };
    for (metric, offset) in metrics {
        let fp = fp_of(*offset);
        exec(
            &shard1,
            &format!(
                "INSERT INTO {landing} (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 {settings}SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{metric}', {fp}, toInt64({lo}) + toInt64(h) * {HOUR} + 1000, \
                        concat('{{\"s\":\"', toString(s), '\"}}'), 0 \
                 FROM (SELECT toUInt32(number) AS s FROM numbers(40)) ARRAY JOIN [0, 1, 2] AS h"
            ),
        )
        .await;
        exec(
            &shard1,
            &format!(
                "INSERT INTO {landing} (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {settings}SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{metric}', {fp}, \
                        toInt64({lo}) + toInt64(i) * 15000 + 2000, toFloat64(cityHash64(s, i) % 1000) \
                 FROM (SELECT toUInt32(a.number) AS s, b.number AS i FROM numbers(40) AS a, numbers(1, {}) AS b)",
                (hi - lo) / 15_000 - 1
            ),
        )
        .await;
    }
    Fixture {
        db,
        reader: "",
        ctx,
        bootstrap,
        shard1,
        shard2,
        shard1b,
        mid,
        lo,
        hi,
    }
}

fn skipping() -> bool {
    if should_run() {
        return false;
    }
    eprintln!(
        "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up to run \
         this test (see crates/pulsus-read/tests/live_metrics_rollup_cluster.rs)"
    );
    true
}

// --------------------------------------------- issue #579 part 4, T7 / T10b

/// The first level over `(lo, hi]` on both shards, an hour a statement,
/// then shard 1's second replica caught up, so either replica answers the
/// same rows.
async fn build_level(fixture: &Fixture) {
    build_level_to(fixture, fixture.hi).await;
}

/// [`build_level`] over `(lo, until]`.
async fn build_level_to(fixture: &Fixture, until: i64) {
    let mut from = fixture.lo;
    while from < until {
        let upto = (from + HOUR).min(until);
        let insert = first_level_insert(&fixture.ctx, from, upto);
        tokio::join!(
            exec(&fixture.shard1, &insert),
            exec(&fixture.shard2, &insert)
        );
        from = upto;
    }
    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", fixture.db),
    )
    .await;
}

/// The label cache and the level slot, read through shard 1.
async fn warm(fixture: &Fixture) -> (Arc<LabelCache>, Arc<LevelSlot>) {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        cache_config(&fixture.db),
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(
        &slot,
        &fixture.shard1,
        &fixture.db,
        "_dist",
        Some(CLUSTER_NAME),
    )
    .await
    .expect("level discovery");
    assert_eq!(slot.get().expect("levels").shards, 2);
    (cache, slot)
}

/// Issue #18 part 2c: a label cache over `fixture` that was never refreshed, so
/// every resolution falls back to SQL.
async fn cold_cache(fixture: &Fixture) -> Arc<LabelCache> {
    Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        cache_config(&fixture.db),
    ))
}

/// An engine with the levels, pushed or not.
async fn level_engine(
    fixture: &Fixture,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    push: bool,
    comment: Option<&str>,
) -> MetricsEngine {
    let mut engine = MetricsEngine::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        Arc::clone(cache),
        engine_config(&fixture.db),
    )
    .with_rollup_levels(Arc::clone(slot));
    if !push {
        engine = engine.without_push();
    }
    if let Some(c) = comment {
        engine = engine.with_query_log_comment(c);
    }
    engine
}

/// A matrix answer by labels, its points as bits.
fn cells(result: &QueryResult) -> std::collections::BTreeMap<String, Vec<(i64, u64)>> {
    match result {
        QueryResult::Matrix(series_list) => series_list
            .iter()
            .map(|series| {
                let mut labels = series.labels.clone();
                labels.sort();
                (
                    format!("{labels:?}"),
                    series
                        .points
                        .iter()
                        .map(|(t, v)| (*t, v.to_bits()))
                        .collect(),
                )
            })
            .collect(),
        other => panic!("unexpected {other:?}"),
    }
}

/// `(stage name, statement)` of every stage of `explain`.
fn stages(explain: &pulsus_read::logql::PlanExplain) -> Vec<(String, String)> {
    explain
        .stages
        .iter()
        .map(|s| (s.name.to_string(), s.sql.clone()))
        .collect()
}

/// **T7 (issue #579 part 4): a pushed level node answers on two shards.**
/// The odd series are registered on shard 1 and their level rows built by
/// shard 2, so a level read filtered by a shard-local series set misses
/// them.
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_level_node_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t7"),
        &[("m", 0)],
        false,
    )
    .await;
    build_level(&fixture).await;
    let (cache, slot) = warm(&fixture).await;
    let on = level_engine(&fixture, &cache, &slot, true, None).await;
    // Issue #18 part 2c: a label cache never refreshed, so each side is
    // resolved by SQL and its level read keeps `GLOBAL IN`.
    let cold = cold_cache(&fixture).await;
    let cold_on = level_engine(&fixture, &cold, &slot, true, None).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.mid - 30 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    for (kind, on) in [("warm", &on), ("cold", &cold_on)] {
        for (query, series) in [("sum(rate(m[5m]))", 1), ("sum by (s) (rate(m[5m]))", 40)] {
            let expr = parse(query).expect("parse");
            let (on_result, _, explain) = on
                .query_explained(&tenant, &expr, &params)
                .await
                .expect("on");
            let (off_result, _, _) = off
                .query_explained(&tenant, &expr, &params)
                .await
                .expect("off");
            let st = stages(&explain);
            assert!(
                st.iter().any(|(n, sql)| n == "pushed_aggregate"
                    && sql.contains("FROM metric_samples_60s_dist\n")),
                "{kind} {query}: no pushed statement reading the level: {st:#?}"
            );
            assert!(
                !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
                "{kind} {query}: {st:#?}"
            );
            assert_eq!(
                cells(&off_result).len(),
                series,
                "{kind} {query}: in process"
            );
            assert_eq!(
                cells(&on_result),
                cells(&off_result),
                "{kind} {query}: pushed against in process"
            );
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
}

// ------------------------------------------------ issue #18 part 2a, T24

/// A count `node` answers.
async fn count_on(node: &ChClient, sql: &str) -> u64 {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Count {
        #[serde(rename = "n")]
        count: u64,
    }
    let mut stream = node
        .query_stream::<Count>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut count = 0;
    while let Some(row) = stream.next().await {
        count = row.expect("decode").count;
    }
    count
}

/// Runs `level`'s view on `node` until a run writes no run row there:
/// the single-node suite's `until_idle`, on one node.
async fn until_idle_on(node: &ChClient, db: &str, level: u32) {
    let view = format!("{db}.metric_samples_{level}s_mv");
    let runs =
        format!("SELECT toUInt64(count()) AS n FROM {db}.metric_samples_{level}s WHERE kind = 1");
    let mut before = count_on(node, &runs).await;
    for _ in 0..4000 {
        for verb in ["START", "REFRESH", "WAIT", "STOP"] {
            exec(node, &format!("SYSTEM {verb} VIEW {view}")).await;
        }
        let now = count_on(node, &runs).await;
        if now == before {
            return;
        }
        before = now;
    }
    panic!("level {level}s still writes run rows after 4000 runs");
}

/// **T24 (issue #18 part 2a): a coarse node answers on two shards.** The
/// series land on the shard their ID hashes to; the 60 s level is built to
/// `hi − 20 min` and the 720 s level from it on both shards, so a day's
/// window reads the 720 s level of both shards (issue #810: that level
/// alone).
#[tokio::test(flavor = "multi_thread")]
async fn a_coarse_node_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t24"),
        &[("m", 0), ("n", 5000)],
        true,
    )
    .await;
    build_level_to(&fixture, fixture.hi - 20 * MIN).await;
    tokio::join!(
        until_idle_on(&fixture.shard1, &fixture.db, 720),
        until_idle_on(&fixture.shard2, &fixture.db, 720)
    );
    for level in [60, 720] {
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
    let (cache, slot) = warm(&fixture).await;
    let on = level_engine(&fixture, &cache, &slot, true, None).await;
    // Issue #18 part 2c: a label cache never refreshed, so each side is
    // resolved by SQL and its level read keeps `GLOBAL IN`.
    let cold = cold_cache(&fixture).await;
    let cold_on = level_engine(&fixture, &cold, &slot, true, None).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let end = fixture.hi.div_euclid(12 * MIN) * 12 * MIN;
    let params = MetricQueryParams {
        start_ms: end - 24 * HOUR,
        end_ms: end,
        step_ms: 12 * MIN,
        peer_view: None,
    };
    // Every failure, in order — cells against push off, the series count,
    // then the statements — asserted empty at the end, so a wrong answer is
    // reported whatever the statement text says.
    let mut failures: Vec<String> = Vec::new();
    for (kind, on) in [("warm", &on), ("cold", &cold_on)] {
        for query in [
            "sum by (s) (rate(m[12m]))",
            "sum by (s) (rate(m[12m]) + rate(n[12m]))",
        ] {
            let expr = parse(query).expect("parse");
            let (on_result, _, explain) = on
                .query_explained(&tenant, &expr, &params)
                .await
                .expect("on");
            let (off_result, _, off_explain) = off
                .query_explained(&tenant, &expr, &params)
                .await
                .expect("off");
            let (ca, cb) = (cells(&on_result), cells(&off_result));
            if ca != cb {
                let first = cb
                    .iter()
                    .find(|(k, v)| ca.get(*k) != Some(*v))
                    .map(|(k, _)| k.clone());
                failures.push(format!(
                    "{kind} {query}: cells differ from push off: {} series pushed, {} in process; first {first:?}",
                    ca.len(),
                    cb.len()
                ));
            }
            if cb.len() != 40 {
                failures.push(format!(
                    "{kind} {query}: {} series in process, want 40",
                    cb.len()
                ));
            }
            let st = stages(&explain);
            // Issue #810 (D1): the 720 s level alone, pushed and in process.
            if !st.iter().any(|(stage_name, sql)| {
                stage_name == "pushed_aggregate"
                    && sql.contains("FROM metric_samples_720s_dist\n")
                    && !sql.contains("FROM metric_samples_60s_dist\n")
                    && !sql.contains("FROM metric_samples_dist\n")
            }) {
                failures.push(format!(
                    "{kind} {query}: no pushed statement reading the 720 s level alone"
                ));
            }
            if st.iter().any(|(_, sql)| sql.starts_with("declined:")) {
                failures.push(format!("{kind} {query}: declined: {st:?}"));
            }
            let pieces: Vec<&str> = off_explain
                .stages
                .iter()
                .filter(|s| s.name == "rollup_piece")
                .filter_map(|s| s.note.as_deref())
                .collect();
            if pieces.is_empty()
                || !pieces
                    .iter()
                    .all(|n| n.starts_with("metric_samples_720s_dist."))
            {
                failures.push(format!(
                    "{kind} {query}: in process, not the 720 s level alone: {pieces:?}"
                ));
            }
        }
    }
    for (name, node) in [("shard1", &fixture.shard1), ("shard2", &fixture.shard2)] {
        let count = count_on(
            node,
            "SELECT toUInt64(count(DISTINCT fingerprint)) AS n FROM metric_samples",
        )
        .await;
        if count == 0 {
            failures.push(format!("{name} holds no raw series"));
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T24:\n{}", failures.join("\n"));
}

// ------------------------------------------------ issue #18 part 2b, T32

/// **T32 (issue #18 part 2b): a filled node answers on two shards.** T24's
/// fixture, its series on the shards their IDs hash to, the first level
/// built; a request at 30 s off the minute is filled at 60 s: its one read
/// pushes over the level (issue #810).
#[tokio::test(flavor = "multi_thread")]
async fn a_filled_node_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t32"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level(&fixture).await;
    let (cache, slot) = warm(&fixture).await;
    let on = level_engine(&fixture, &cache, &slot, true, None).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.mid - 30 * MIN + 30_000,
        end_ms: fixture.hi - 30_000,
        step_ms: 30_000,
        peer_view: None,
    };
    let query = "sum by (s) (rate(m[5m]))";
    let expr = parse(query).expect("parse");
    let (on_result, _, explain) = on
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("on");
    let (off_result, _, _) = off
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("off");
    let mut failures: Vec<String> = Vec::new();
    let (ca, cb) = (cells(&on_result), cells(&off_result));
    if ca != cb {
        failures.push(format!(
            "cells differ from push off: {} series pushed, {} in process",
            ca.len(),
            cb.len()
        ));
    }
    if cb.len() != 40 {
        failures.push(format!("{} series in process, want 40", cb.len()));
    }
    let st = stages(&explain);
    let pushed: Vec<&String> = st
        .iter()
        .filter(|(n, sql)| n == "pushed_aggregate" && !sql.starts_with("declined:"))
        .map(|(_, sql)| sql)
        .collect();
    let level = pushed
        .iter()
        .filter(|sql| {
            sql.contains("60000 AS grid_step") && sql.contains("FROM metric_samples_60s_dist\n")
        })
        .count();
    let newest = pushed
        .iter()
        .filter(|sql| sql.contains("30000 AS grid_step"))
        .count();
    // Issue #810: one read, one pushed statement on the level.
    if pushed.len() != 1 || level != 1 || newest != 0 {
        failures.push(format!(
            "{} pushed statements, {level} on the level at 60 s, {newest} at 30 s",
            pushed.len()
        ));
    }
    if st.iter().any(|(_, sql)| sql.starts_with("declined:")) {
        failures.push(format!("declined: {st:?}"));
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T32:\n{}", failures.join("\n"));
}

// ------------------------------------------------ issue #18 part 2c, T63

/// One string `node` answers.
async fn text_on(node: &ChClient, sql: &str) -> String {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Text {
        #[serde(rename = "t")]
        text: String,
    }
    let mut stream = node
        .query_stream::<Text>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = String::new();
    while let Some(row) = stream.next().await {
        out = row.expect("decode").text;
    }
    out
}

/// The hosts that ran a non-initial statement under `comment` reading
/// `table`, on every replica of the cluster.
async fn hosts_reading(fixture: &Fixture, comment: &str, table: &str) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct HostRow {
        host: String,
    }
    settle_query_log(
        &[&fixture.shard1, &fixture.shard2, &fixture.shard1b],
        &format!("log_comment = '{comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT hostname AS host FROM clusterAllReplicas('{CLUSTER_NAME}', system.query_log) \
         WHERE type = 'QueryFinish' AND NOT is_initial_query AND log_comment = '{comment}' \
           AND has(tables, '{table}')"
    );
    let mut stream = fixture
        .shard1
        .query_stream::<HostRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").host);
    }
    out
}

/// Issue #18 part 2c r20: the hosts that ran any statement under
/// `comment` whose `tables` hold `table`, initial or not. A host reading
/// its own shard's copy inside the initial query lists the local table
/// there; a remote shard part lists it in its non-initial row.
async fn hosts_reading_local(fixture: &Fixture, comment: &str, table: &str) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct HostRow {
        host: String,
    }
    settle_query_log(
        &[&fixture.shard1, &fixture.shard2, &fixture.shard1b],
        &format!("log_comment = '{comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT hostname AS host FROM clusterAllReplicas('{CLUSTER_NAME}', system.query_log) \
         WHERE type = 'QueryFinish' AND log_comment = '{comment}' AND has(tables, '{table}')"
    );
    let mut stream = fixture
        .shard1
        .query_stream::<HostRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").host);
    }
    out
}

/// **T63 (issue #18 part 2c): a lagging replica is skipped and shown.**
/// Shard 1's second replica stops fetching the 60 s level while shard 1
/// builds once more, until its copy lags 5 s or more. An engine on that
/// replica, at a 5 s limit, reads shard 1's part of the 60 s table from
/// the other replica, push on and off, answers as push off, and its level
/// loop shows the lag.
#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_replica_is_skipped_and_shown() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t63"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level_to(&fixture, fixture.mid).await;
    let table = format!("{}.metric_samples_60s", fixture.db);
    exec(&fixture.shard1b, &format!("SYSTEM STOP FETCHES {table}")).await;
    for node in [&fixture.shard1, &fixture.shard2] {
        exec(
            node,
            &first_level_insert(&fixture.ctx, fixture.mid, fixture.hi),
        )
        .await;
    }
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples_60s'",
        fixture.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&fixture.shard1b, &delay_sql)
            .await
            .parse()
            .unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(lag >= 5, "shard1b's 60 s copy lags {lag} s after a minute");
    let (h1, h1b) = (
        text_on(&fixture.shard1, "SELECT hostName() AS t").await,
        text_on(&fixture.shard1b, "SELECT hostName() AS t").await,
    );
    // An engine on the lagging replica.
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1b_config(&fixture.db))
            .await
            .expect("connect"),
        cache_config(&fixture.db),
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(
        &slot,
        &fixture.shard1b,
        &fixture.db,
        "_dist",
        Some(CLUSTER_NAME),
    )
    .await
    .expect("level discovery");
    let engine = |push: bool, comment: String| {
        let cache = Arc::clone(&cache);
        let slot = Arc::clone(&slot);
        let db = fixture.db.clone();
        async move {
            let reader = MetricsEngine::new(
                ChClient::new(shard1b_config(&db)).await.expect("connect"),
                cache,
                MetricsConfig {
                    max_replica_delay_secs: 5,
                    ..engine_config(&db)
                },
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(comment);
            if push { reader } else { reader.without_push() }
        }
    };
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = parse("sum by (s) (rate(m[5m]))").expect("parse");
    let params = MetricQueryParams {
        start_ms: fixture.mid - 30 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let mut answers = Vec::new();
    for push in [true, false] {
        let comment = format!(
            "{}_t63_{push}_{}",
            fixture.db,
            uuid::Uuid::new_v4().simple()
        );
        let reader = engine(push, comment.clone()).await;
        let (result, _) = reader.query(&tenant, &expr, &params).await.expect("query");
        answers.push(cells(&result));
        let hosts = hosts_reading(&fixture, &comment, &table).await;
        assert!(
            !hosts.contains(&h1b),
            "push {push}: the lagging replica {h1b} read {table}: {hosts:?}"
        );
        assert!(
            hosts.contains(&h1),
            "push {push}: shard 1's other replica {h1} read no {table}: {hosts:?}"
        );
    }
    assert_eq!(answers[0].len(), 40, "push off");
    assert_eq!(answers[0], answers[1], "push on against push off");
    let shown = slot.replicas().unwrap_or_default();
    assert!(
        shown
            .iter()
            .any(|r| r.host == h1b && r.table == "metric_samples_60s" && r.absolute_delay >= 5),
        "the replica slot does not show {h1b}'s lag: {shown:?}"
    );
    exec(&fixture.shard1b, &format!("SYSTEM START FETCHES {table}")).await;
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
}

/// **T67 (issue #18 part 2c r20): a two-table statement keeps the local
/// replica.** Shard 1's first replica stops fetching `metric_samples`
/// while ten more minutes of one of shard 1's series land through its
/// second replica, until the first replica's copy lags 5 s or more. An
/// engine on the first replica, push off and the label cache never
/// refreshed, reads with a label matcher. Issue #980 part 2: the selector's
/// lookup is the two-table statement, sent without the lag guard; the read
/// that follows names its series, so it carries the guard and reads shard
/// 1's part of `metric_samples` on the replica that does not lag.
#[tokio::test(flavor = "multi_thread")]
async fn a_two_table_statement_keeps_the_local_replica() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t67"),
        &[("m", 0), ("n", 5000)],
        true,
    )
    .await;
    // Series `s = 10` of `m`: an even series, in shard 1's slice.
    let fp = "toUInt128(1010)";
    let shard = text_on(
        &fixture.shard1,
        &format!(
            "SELECT toString(any(shardNum())) AS t FROM {}.metric_samples_dist \
             WHERE fingerprint = {fp}",
            fixture.db
        ),
    )
    .await;
    assert_eq!(shard, "1", "series 10 of m is on shard {shard}");
    let table = format!("{}.metric_samples", fixture.db);
    exec(&fixture.shard1, &format!("SYSTEM STOP FETCHES {table}")).await;
    exec(
        &fixture.shard1b,
        &format!(
            "INSERT INTO {}.metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SETTINGS insert_distributed_sync = 1 \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', {fp}, \
                    toInt64({}) + toInt64(i) * 15000 + 2000, toFloat64(i) \
             FROM (SELECT number AS i FROM numbers(40))",
            fixture.db, fixture.hi
        ),
    )
    .await;
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples'",
        fixture.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&fixture.shard1, &delay_sql)
            .await
            .parse()
            .unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(
        lag >= 5,
        "shard1's metric_samples lags {lag} s after a minute"
    );
    let (h1, h1b) = (
        text_on(&fixture.shard1, "SELECT hostName() AS t").await,
        text_on(&fixture.shard1b, "SELECT hostName() AS t").await,
    );
    let comment = format!("{}_t67_{}", fixture.db, uuid::Uuid::new_v4().simple());
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        cold_cache(&fixture).await,
        MetricsConfig {
            max_replica_delay_secs: 5,
            ..engine_config(&fixture.db)
        },
    )
    .without_push()
    .with_query_log_comment(&comment);
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = parse(r#"sum(rate(m{s=~"1.*"}[5m]))"#).expect("parse");
    let params = MetricQueryParams {
        start_ms: fixture.hi - 40 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let (_, _, explain) = engine
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("query");
    let resolution: Vec<String> = explain
        .stages
        .iter()
        .filter(|s| s.name == "series_resolution")
        .map(|s| s.sql.clone())
        .collect();
    assert!(
        !resolution.is_empty() && resolution.iter().all(|s| !s.starts_with("label cache:")),
        "the series resolve by SQL: {resolution:?}"
    );
    let hosts = hosts_reading_local(&fixture, &comment, &table).await;
    let lookup =
        hosts_reading_local(&fixture, &comment, &format!("{}.metric_labels", fixture.db)).await;
    exec(&fixture.shard1, &format!("SYSTEM START FETCHES {table}")).await;
    // The two-table lookup, without the guard, keeps the local replica.
    assert!(
        lookup.contains(&h1) && !lookup.contains(&h1b),
        "the lookup did not read shard 1's labels on the local replica {h1}: {lookup:?}"
    );
    assert!(
        hosts.contains(&h1b),
        "the replica that does not lag, {h1b}, read no {table}: {hosts:?}"
    );
    assert!(
        !hosts.contains(&h1),
        "the lagging local replica {h1} read {table}: {hosts:?}"
    );
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
}

/// **T-P5a-10** (issue #989 step P5a): a pushed instant selector skips a
/// lagging replica. Shard 1's first replica stops fetching `metric_samples`
/// while ten more minutes of every series land through its second. An engine
/// on the first, its label cache warm, answers each of the six ops, one
/// series a group and an instant query as the samples read in do, to the
/// newest step, reads shard 1's part on the second replica alone, and reads
/// nothing on the first.
#[tokio::test(flavor = "multi_thread")]
async fn t_p5a_10_a_pushed_instant_selector_skips_a_lagging_replica() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_p5a10"),
        &[("m", 0)],
        true,
    )
    .await;
    let cache = cold_cache(&fixture).await;
    cache.refresh().await.expect("refresh");
    let table = format!("{}.metric_samples", fixture.db);
    exec(&fixture.shard1, &format!("SYSTEM STOP FETCHES {table}")).await;
    exec(
        &fixture.shard1b,
        &format!(
            "INSERT INTO {}.metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SETTINGS insert_distributed_sync = 1 \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', {}, \
                    toInt64({}) + toInt64(i) * 15000 + 2000, toFloat64(1000 + s) \
             FROM (SELECT toUInt32(a.number) AS s, b.number AS i FROM numbers(40) AS a, numbers(40) AS b)",
            fixture.db,
            fp_of(0),
            fixture.hi
        ),
    )
    .await;
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples'",
        fixture.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&fixture.shard1, &delay_sql)
            .await
            .parse()
            .unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(lag >= 5, "shard1 lags {lag} s after a minute");
    let (lagging, current) = (
        text_on(&fixture.shard1, "SELECT hostName() AS t").await,
        text_on(&fixture.shard1b, "SELECT hostName() AS t").await,
    );
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let range = MetricQueryParams {
        start_ms: fixture.hi - 10 * MIN,
        end_ms: fixture.hi + 9 * MIN,
        step_ms: MIN,
        peer_view: None,
    };
    let instant = MetricQueryParams {
        start_ms: range.end_ms,
        step_ms: 0,
        ..range.clone()
    };
    let mut failures = Vec::new();
    for (query, params) in [
        ("sum(m)", &range),
        ("avg(m)", &range),
        ("max(m)", &range),
        ("min(m)", &range),
        ("count(m)", &range),
        ("group(m)", &range),
        ("sum by (s) (m)", &range),
        ("max by (s) (m)", &range),
        ("sum(m)", &instant),
        ("max(m)", &instant),
    ] {
        let expr = parse(query).expect("parse");
        let comment = format!("{}_p5a10_{}", fixture.db, uuid::Uuid::new_v4().simple());
        let mut answers = Vec::new();
        for push in [true, false] {
            let engine = MetricsEngine::new(
                ChClient::new(shard1_config(&fixture.db))
                    .await
                    .expect("connect"),
                Arc::clone(&cache),
                MetricsConfig {
                    max_replica_delay_secs: 5,
                    ..engine_config(&fixture.db)
                },
            );
            let engine = if push {
                engine.with_query_log_comment(&comment)
            } else {
                engine.without_push()
            };
            let (answer, _) = engine.query(&tenant, &expr, params).await.expect("query");
            answers.push(format!("{answer:?}"));
        }
        if answers[0] != answers[1] {
            failures.push(format!("{query}: the pushed answer is another"));
        }
        let hosts = hosts_reading_local(&fixture, &comment, &table).await;
        if hosts.contains(&lagging) || !hosts.contains(&current) {
            failures.push(format!(
                "{query}: {hosts:?} read it; {lagging} lags, {current} does not"
            ));
        }
        let pushed = statements(&fixture.shard1, &comment).await;
        if !matches!(&pushed[..], [one] if one.contains(" AS grid_start")) {
            failures.push(format!("{query}: sent {pushed:#?}"));
        }
    }
    exec(&fixture.shard1, &format!("SYSTEM START FETCHES {table}")).await;
    drop_database(&fixture.bootstrap, &fixture.db).await;
    assert!(failures.is_empty(), "T-P5a-10:\n{}", failures.join("\n"));
}

// ------------------------------------------------ issue #579 part 5, T17

/// Every top-level statement shard 1 ran under `comment`, finished or
/// failed, in start order.
async fn statements(node: &ChClient, comment: &str) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Logged {
        query: String,
    }
    settle_query_log(
        &[node],
        &format!("is_initial_query AND log_comment = '{comment}'"),
        1,
    )
    .await;
    let mut stream = node
        .query_stream::<Logged>(
            &format!(
                "SELECT query FROM system.query_log \
                 WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing') AND is_initial_query \
                   AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").query);
    }
    out
}

/// **T17 (issue #579 part 5): a match node answers on two shards.** T7's
/// fixture with `m` and `n`: a `group_left` match pushed over both sides'
/// level reads, with the label cache warm and never refreshed; a match
/// today's evaluator refuses takes today's route.
#[tokio::test(flavor = "multi_thread")]
async fn a_match_node_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t17"),
        &[("m", 0), ("n", 5000)],
        false,
    )
    .await;
    build_level(&fixture).await;
    let (cache, slot) = warm(&fixture).await;
    let on = level_engine(&fixture, &cache, &slot, true, None).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.mid - 30 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    // (i)
    let expr = parse("sum by (s) (rate(m[5m]) * on (s) group_left rate(n[5m]))").expect("parse");
    let (on_result, _, explain) = on
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("on");
    let (off_result, _, _) = off
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("off");
    let st = stages(&explain);
    assert!(
        st.iter().any(|(n, sql)| n == "pushed_aggregate"
            && sql.matches("FROM metric_samples_60s_dist\n").count() == 1),
        "(i): no pushed statement reading the level once: {st:#?}"
    );
    assert!(
        !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
        "(i): {st:#?}"
    );
    assert_eq!(cells(&off_result).len(), 40, "(i): in process");
    assert_eq!(
        cells(&on_result),
        cells(&off_result),
        "(i): pushed against in process"
    );
    // (i), cold (after #18 part 2c): a label cache never refreshed, so both
    // sides are resolved by SQL and filter `GLOBAL IN` their series.
    let cold = cold_cache(&fixture).await;
    let cold_on = level_engine(&fixture, &cold, &slot, true, None).await;
    let (cold_result, _, explain) = cold_on
        .query_explained(&tenant, &expr, &params)
        .await
        .expect("cold on");
    let st = stages(&explain);
    let resolution: Vec<&String> = st
        .iter()
        .filter(|(n, _)| n == "series_resolution")
        .map(|(_, sql)| sql)
        .collect();
    assert!(
        !resolution.is_empty() && resolution.iter().all(|s| !s.starts_with("label cache:")),
        "(i) cold: the series resolve by SQL: {resolution:?}"
    );
    assert!(
        st.iter().any(|(n, sql)| n == "pushed_aggregate"
            && sql.matches("FROM metric_samples_60s_dist\n").count() == 1),
        "(i) cold: no pushed statement reading the level once: {st:#?}"
    );
    assert!(
        !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
        "(i) cold: {st:#?}"
    );
    assert_eq!(cells(&cold_result).len(), 40, "(i) cold: pushed");
    assert_eq!(
        cells(&cold_result),
        cells(&off_result),
        "(i) cold: pushed against in process"
    );
    // (ii)
    let comment = format!("{}_t17_{}", fixture.db, uuid::Uuid::new_v4().simple());
    let logged = level_engine(&fixture, &cache, &slot, true, Some(&comment)).await;
    let expr = parse("sum(rate(m[5m]) + ignoring (s) rate(n[5m]))").expect("parse");
    let on_reply = logged
        .query(&tenant, &expr, &params)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    let off_reply = off
        .query(&tenant, &expr, &params)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    assert_eq!(on_reply, off_reply, "(ii): both engines");
    assert!(
        off_reply
            .as_ref()
            .is_err_and(|e| e.contains("found duplicate series for the match group {}")),
        "(ii): {off_reply:?}"
    );
    let sent = statements(&fixture.shard1, &comment).await;
    let at = sent
        .iter()
        .position(|q| q.contains(" AS grid_start") && q.contains("FROM ids_lhs"))
        .unwrap_or_else(|| panic!("(ii): no pair: {sent:#?}"));
    let fetches = sent[at + 1..]
        .iter()
        // Issue #810: today's route for a routed selector is its one
        // statement (`routed_fetch`).
        .filter(|q| {
            q.starts_with("WITH ifNull((SELECT count() FROM") && q.contains("toUInt8(0) AS arm")
        })
        .count();
    assert!(
        fetches == 2 && sent.len() == at + 3,
        "(ii): {fetches} level fetches after the pair's: {sent:#?}"
    );
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
}

/// **T-P8b-8** (issue #989 step P8b): a pair on two shards. Two metrics of
/// forty series on the shards their IDs hash to, two tenants with the same
/// labels and other values. The 720 s level is built to 48 minutes before
/// `mid`; the 60 s level to `mid` − 10 min on shard 2 and to `hi` on
/// shard 1. Each answer is the evaluator's, in order, with its annotations;
/// its last step is the earliest built time of the levels it reads; a
/// level two sides share is read once.
#[tokio::test(flavor = "multi_thread")]
async fn t_p8b_8_a_pair_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_p8b8"),
        &[],
        true,
    )
    .await;
    let scrapes = (fixture.hi - fixture.lo) / 15_000 - 1;
    for (metric, offset) in [("m", 0), ("n", 5000)] {
        let fp = fp_of(offset);
        let lo = fixture.lo;
        for insert in [
            format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 SETTINGS insert_distributed_sync = 1 SELECT org, toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{metric}', {fp}, \
                        toInt64({lo}) + toInt64(h) * {HOUR} + 1000, concat('{{\"s\":\"', toString(s), '\"}}'), 0 \
                 FROM (SELECT toUInt32(number) AS s FROM numbers(40)) ARRAY JOIN [0, 1, 2] AS h ARRAY JOIN ['', 't2'] AS org"
            ),
            format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 SETTINGS insert_distributed_sync = 1 SELECT org, toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{metric}', {fp}, \
                        toInt64({lo}) + toInt64(i) * 15000 + 2000, toFloat64(cityHash64(org, s, '{metric}', i) % 1000) \
                 FROM (SELECT toUInt32(a.number) AS s, b.number AS i FROM numbers(40) AS a, numbers(1, {scrapes}) AS b) \
                 ARRAY JOIN ['', 't2'] AS org"
            ),
        ] {
            exec(&fixture.shard1, &insert).await;
        }
    }
    let coarse = fixture.mid - 48 * MIN;
    build_level_to(&fixture, coarse).await;
    tokio::join!(
        until_idle_on(&fixture.shard1, &fixture.db, 720),
        until_idle_on(&fixture.shard2, &fixture.db, 720)
    );
    let behind = fixture.mid - 10 * MIN;
    for (node, until) in [(&fixture.shard1, fixture.hi), (&fixture.shard2, behind)] {
        exec(node, &first_level_insert(&fixture.ctx, coarse, until)).await;
    }
    for level in [60, 720] {
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
    let (cache, slot) = warm(&fixture).await;
    let cold = cold_cache(&fixture).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let fine = MetricQueryParams {
        start_ms: fixture.mid - 90 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let wide = MetricQueryParams {
        start_ms: fixture.mid - 24 * HOUR,
        end_ms: fixture.mid,
        step_ms: 12 * MIN,
        peer_view: None,
    };
    let mut failures = Vec::new();
    // The query, its grid, the reads of the 60 s and the 720 s level, the
    // last step answered, the series.
    for (query, params, reads, last, series) in [
        (
            "sum by (s) (rate(m[5m]) / rate(n[5m]))",
            &fine,
            (1, 0),
            behind,
            40,
        ),
        (
            "sum(rate(m[5m]) * on (s) group_left rate(n[5m]))",
            &fine,
            (1, 0),
            behind,
            1,
        ),
        (
            "sum by (s) (rate(m[5m]) / rate(n[10m]))",
            &fine,
            (2, 0),
            behind,
            40,
        ),
        (
            "sum by (s) (rate(m[12m]) / rate(n[5m]))",
            &wide,
            (0, 2),
            coarse,
            40,
        ),
        (
            "sum by (s) (rate(m[24m]) > bool rate(n[12m]))",
            &wide,
            (0, 2),
            coarse,
            40,
        ),
    ] {
        let expr = parse(query).expect("parse");
        for org in CC_TENANTS {
            let tenant = cc_tenant(org);
            let (want, want_notes) = off
                .query(&tenant, &expr, params)
                .await
                .expect("the evaluator");
            for (kind, labels) in [("listed", &cache), ("looked up", &cold)] {
                let what = format!("{query} {org:?} {kind}");
                let engine = level_engine(&fixture, labels, &slot, true, None).await;
                let (got, notes, explain) = engine
                    .query_explained(&tenant, &expr, params)
                    .await
                    .unwrap_or_else(|err| panic!("{what}: {err}"));
                if format!("{got:?} {notes:?}") != format!("{want:?} {want_notes:?}")
                    || cells(&got) != cells(&want)
                {
                    failures.push(format!("{what}: not the evaluator's answer"));
                }
                let answered = cells(&got);
                let newest = answered.values().filter_map(|points| points.last()).max();
                if answered.len() != series || newest.map(|point| point.0) != Some(last) {
                    failures.push(format!(
                        "{what}: {} series to {newest:?}, want {series} to {last}",
                        answered.len()
                    ));
                }
                let sent: Vec<String> = stages(&explain)
                    .into_iter()
                    .filter(|(name, _)| name == "pushed_aggregate")
                    .map(|(_, sql)| sql)
                    .collect();
                let read = |level: u32| {
                    let table = format!("FROM metric_samples_{level}s_dist\n");
                    sent.iter().map(|sql| sql.matches(&table).count()).sum()
                };
                let have: (usize, usize) = (read(60), read(720));
                if sent.len() != 1 || have != reads {
                    failures.push(format!(
                        "{what}: {} statements reading {have:?}, want 1 reading {reads:?}",
                        sent.len()
                    ));
                }
            }
        }
    }
    drop_database(&fixture.bootstrap, &fixture.db).await;
    assert!(failures.is_empty(), "T-P8b-8:\n{}", failures.join("\n"));
}

/// **T-P7b-L3** (issue #989 step P7b): a shifted node answers on two shards
/// as in process, with the label cache warm and never refreshed: a plain
/// selector and a rate at a level and raw, joins of two shifts, one side
/// pinned by `@` and carrying no built point; a match the evaluator refuses
/// is refused with its text, a pinned node's before a later step's.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7b_l3_a_shifted_node_answers_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_p7b"),
        &[("m", 0), ("n", 5000)],
        false,
    )
    .await;
    build_level_to(&fixture, fixture.hi - 2 * MIN).await;
    let (cache, slot) = warm(&fixture).await;
    let cold = cold_cache(&fixture).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.mid - 30 * MIN,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let queries = [
        "sum by (s) (rate(m[5m] offset 1h))",
        "sum by (s) (rate(m[5m] offset 90s))",
        "avg without (s) (rate(m[5m] offset -1m))",
        "sum by (s) (rate(m[5m] @ end()))",
        "sum by (s) (m offset 1h)",
        "max by (s) (m @ start())",
        "sum by (s) (rate(m[5m]) / rate(m[5m] offset 1h))",
        "sum by (s) (rate(m[5m] offset 1h) / rate(n[5m]))",
        "sum by (s) (rate(m[5m] offset 90s) * on (s) group_left rate(n[5m] offset -1m))",
        "sum by (s) (rate(m[5m] @ end()) * on (s) group_left rate(n[5m] offset 1m))",
        "sum by (s) (rate(m[5m]) / rate(n[5m] @ start()))",
        "sum by (s) (rate(m[5m] @ start()) - rate(n[5m] @ end() offset 1m))",
        "stddev(m offset 1h)",
        "stdvar without (s) (rate(m[5m] offset 90s))",
        "quantile(0.9, rate(m[5m] @ end()))",
        "quantile(0.5, rate(m[5m]) / rate(m[5m] offset 1h))",
        "sum(rate(m[5m] offset 5m) + ignoring (s) rate(n[5m]))",
        "sum(rate(m[5m]) + ignoring (s) rate(n[5m] @ end()))",
        "sum(rate(m[90s] offset 1s) + on () group_left rate(n[90s] @ end()))",
        "sum(rate(m[90s] offset 1s) + ignoring (s) rate(n[90s])) \
         + sum(rate(m[90s] @ end()) + on () rate(m[90s] @ end()))",
    ];
    let mut failures = Vec::new();
    for (state, reader) in [("warm", &cache), ("cold", &cold)] {
        let on = level_engine(&fixture, reader, &slot, true, None).await;
        for query in queries {
            let expr = parse(query).expect("parse");
            let (pushed, evaluated) = tokio::join!(
                on.query_explained(&tenant, &expr, &params),
                off.query_explained(&tenant, &expr, &params)
            );
            match (pushed, evaluated) {
                (Ok((pushed, _, explain)), Ok((evaluated, _, _))) => {
                    if cells(&evaluated).is_empty() || cells(&pushed) != cells(&evaluated) {
                        failures.push(format!(
                            "{state} {query}: {} series pushed, {} in process, not equal",
                            cells(&pushed).len(),
                            cells(&evaluated).len()
                        ));
                    }
                    let stages = stages(&explain);
                    let node = stages.iter().any(|(name, sql)| {
                        ["pushed_aggregate", "grouped_fetch"].contains(&&**name)
                            && sql.contains("AS grid_start")
                    });
                    // A grouped instant over an unlisted selector at a level
                    // is read in, shifted or not.
                    let unlisted = state == "cold" && !query.contains("rate");
                    if !node && !unlisted {
                        failures.push(format!("{state} {query}: not pushed: {stages:#?}"));
                    }
                }
                (pushed, evaluated) => {
                    let (pushed, evaluated) = (
                        pushed.map(|_| ()).map_err(|error| error.to_string()),
                        evaluated.map(|_| ()).map_err(|error| error.to_string()),
                    );
                    if pushed != evaluated {
                        failures.push(format!("{state} {query}: {pushed:?}, not {evaluated:?}"));
                    }
                }
            }
        }
    }
    // A series registered since the cache was filled: some of a name's series
    // are listed, so neither way counts it yet, read from the raw samples.
    let unseen = [CcSeries {
        metric: "m",
        index: 90,
        labels: r#"{"s":"new"}"#.to_string(),
        value_type: 0,
        first: fixture.hi - 99 * CC_SCRAPE,
        last: fixture.hi,
    }];
    cc_register(&fixture, "", &unseen).await;
    cc_land_samples(&fixture, "", &unseen, "toFloat64(n)", "1").await;
    let instant = MetricQueryParams {
        start_ms: fixture.hi,
        step_ms: 0,
        ..params
    };
    let expr = parse(r#"count(rate(m{s=~"1|new"}[5m] offset 90s))"#).expect("parse");
    for push in [true, false] {
        let engine = level_engine(&fixture, &cache, &slot, push, None).await;
        let got = engine.query(&tenant, &expr, &instant).await;
        let counted = matches!(&got, Ok((QueryResult::Vector(samples), _))
            if samples.len() == 1 && samples[0].value == 1.0);
        if !counted {
            failures.push(format!("a new series, {push}: {got:?}, want 1"));
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T-P7b-L3:\n{}", failures.join("\n"));
}

// ------------------------------------------------------ issue #810, T6 / T28

/// The fixture's `s` labels of the series whose first-level rows `node`
/// holds after `after`: its builder's slice of the ID space
/// (`schema/schema.sql`), read on `node` (`GLOBAL`).
async fn local_series(fixture: &Fixture, node: &ChClient, after: i64) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct SeriesRow {
        #[serde(rename = "s")]
        series: String,
    }
    let sql = format!(
        "SELECT DISTINCT JSONExtractString(labels, 's') AS s FROM {db}.metric_labels_dist \
         WHERE fingerprint GLOBAL IN (SELECT fingerprint FROM {db}.metric_samples_60s \
                                      WHERE kind = 0 AND t_end > {after}) \
         ORDER BY s",
        db = fixture.db
    );
    let mut stream = node
        .query_stream::<SeriesRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").series);
    }
    out
}

/// **T6 (issue #810; #836): a pushed level node is one statement on two
/// shards**, and ends at the newest bucket both shards have built: the last
/// hour is built on shard 1 only, so no step after it is answered, and the
/// steps before it are routing off's over both shards' series.
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_level_node_is_one_statement_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_6"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level_to(&fixture, fixture.hi - HOUR).await;
    exec(
        &fixture.shard1,
        &first_level_insert(&fixture.ctx, fixture.hi - HOUR, fixture.hi),
    )
    .await;
    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", fixture.db),
    )
    .await;
    let (cache, slot) = warm(&fixture).await;
    let comment = format!(
        "{}_t6_{}",
        fixture.db,
        chrono::Utc::now().timestamp_millis()
    );
    let on = level_engine(&fixture, &cache, &slot, true, Some(&comment)).await;
    let off = level_engine(&fixture, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.hi - 3 * HOUR,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let (on_result, _) = on
        .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &params)
        .await
        .expect("pushed");
    let mine = local_series(&fixture, &fixture.shard1, fixture.hi - HOUR).await;
    let (off_result, _) = off
        .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &params)
        .await
        .expect("routing off");
    let sent = statements(&fixture.shard1, &comment).await;
    let mut failures = Vec::new();
    if sent.len() != 1 {
        failures.push(format!("{} statements: {sent:#?}", sent.len()));
    }
    if mine.is_empty() || mine.len() >= 40 {
        failures.push(format!("shard 1 holds {} series", mine.len()));
    }
    let (ca, cb) = (cells(&on_result), cells(&off_result));
    let at = |by_series: &std::collections::BTreeMap<String, Vec<(i64, u64)>>, time: i64| {
        by_series.values().next().and_then(|pts| {
            pts.iter()
                .find(|(x, _)| *x == time)
                .map(|(_, v)| f64::from_bits(*v))
        })
    };
    let built = fixture.hi - HOUR;
    let mut time = built - HOUR + 6 * MIN;
    let mut compared = 0;
    while time <= fixture.hi {
        match (at(&ca, time), at(&cb, time)) {
            (None, _) if time > built => {}
            (Some(x), _) if time > built => {
                failures.push(format!("at {time}, past both shards' built point: {x}"))
            }
            (Some(x), Some(y)) if (x - y).abs() <= 1e-9 * y.abs().max(1.0) => compared += 1,
            other => failures.push(format!("at {time}: pushed and routing off {other:?}")),
        }
        time += MIN;
    }
    if compared == 0 {
        failures.push("no step compared".to_string());
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T6:\n{}", failures.join("\n"));
}

/// E2's data on `fixture`: a counter rising 1 every 15 s on forty series, half
/// on each shard; both shards' first level built to 20 minutes before the
/// end, then shard 1's to the end. Returns shard 2's built point.
async fn e2_data(fixture: &Fixture) -> i64 {
    let fp = fp_of(0);
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SETTINGS insert_distributed_sync = 1 SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'm', {fp}, \
                    toInt64({lo}) + toInt64(h) * {HOUR} + 1000, concat('{{\"s\":\"', toString(s), '\"}}'), 0 \
             FROM (SELECT toUInt32(number) AS s FROM numbers(40)) ARRAY JOIN [0, 1, 2] AS h",
            lo = fixture.lo
        ),
    )
    .await;
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SETTINGS insert_distributed_sync = 1 SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', {fp}, \
                    toInt64({lo}) + toInt64(i) * 15000 + 2000, toFloat64(i) \
             FROM (SELECT toUInt32(a.number) AS s, b.number AS i FROM numbers(40) AS a, numbers(1, {}) AS b)",
            (fixture.hi - fixture.lo) / 15_000 - 1,
            lo = fixture.lo
        ),
    )
    .await;
    let behind = fixture.hi - 20 * MIN;
    build_level_to(fixture, behind).await;
    exec(
        &fixture.shard1,
        &first_level_insert(&fixture.ctx, behind, fixture.hi),
    )
    .await;
    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", fixture.db),
    )
    .await;
    behind
}

/// **E2 (issue #836): a panel ends at the newest bucket every shard has
/// built.** A counter rising 1 every 15 s on forty series, half on each
/// shard; shard 2's level 20 minutes behind shard 1's. `sum(rate(m[5m]))`
/// over 8 h at 60 s, pushed and in process: the last step answered is shard
/// 2's built point, no step is below the steady sum, one statement each.
#[tokio::test(flavor = "multi_thread")]
async fn a_panel_ends_at_the_newest_bucket_every_shard_has_built() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t836_e2"),
        &[],
        true,
    )
    .await;
    let behind = e2_data(&fixture).await;
    let (cache, slot) = warm(&fixture).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.hi - 8 * HOUR,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let steady = 40.0 / 15.0;
    let mut failures = Vec::new();
    for push in [true, false] {
        let comment = format!(
            "{}_e2_{}_{}",
            fixture.db,
            u8::from(push),
            chrono::Utc::now().timestamp_millis()
        );
        let engine = level_engine(&fixture, &cache, &slot, push, Some(&comment)).await;
        let (result, _) = engine
            .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &params)
            .await
            .expect("the panel");
        let sent = statements(&fixture.shard1, &comment).await;
        if sent.len() != 1 {
            failures.push(format!("push {push}: {} statements", sent.len()));
        }
        let points: Vec<(i64, f64)> = cells(&result)
            .into_values()
            .next()
            .unwrap_or_default()
            .into_iter()
            .map(|(t, v)| (t, f64::from_bits(v)))
            .collect();
        let last = points.last().map(|p| p.0);
        if last != Some(behind) {
            failures.push(format!(
                "push {push}: the last step {last:?}, shard 2 built to {behind}"
            ));
        }
        for (time, value) in &points {
            if *time >= fixture.lo + 10 * MIN && *value < steady * (1.0 - 1e-9) {
                failures.push(format!(
                    "push {push}: at {time} {value}, under the steady {steady}"
                ));
            }
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "E2:\n{}", failures.join("\n"));
}

/// **U2-6 (issue #989 step 2.1): the built point is taken over every
/// shard the level list counts.** E2's fixture, then shard 2's run rows
/// deleted: with no run row on one shard the built point is the read's
/// window start, so `sum(rate(m[5m]))` over E2's grid answers no step,
/// pushed and in process, one statement each.
#[tokio::test(flavor = "multi_thread")]
async fn a_shard_with_no_run_row_answers_no_step() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_s21_u26"),
        &[],
        true,
    )
    .await;
    e2_data(&fixture).await;
    exec(
        &fixture.shard2,
        &format!(
            "ALTER TABLE {}.metric_samples_60s DELETE WHERE kind = 1 SETTINGS mutations_sync = 2",
            fixture.db
        ),
    )
    .await;
    let (cache, slot) = warm(&fixture).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.hi - 8 * HOUR,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let mut failures = Vec::new();
    for push in [true, false] {
        let comment = format!(
            "{}_u26_{}_{}",
            fixture.db,
            u8::from(push),
            chrono::Utc::now().timestamp_millis()
        );
        let engine = level_engine(&fixture, &cache, &slot, push, Some(&comment)).await;
        let (result, _) = engine
            .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &params)
            .await
            .expect("the panel");
        let sent = statements(&fixture.shard1, &comment).await;
        if sent.len() != 1 {
            failures.push(format!("push {push}: {} statements", sent.len()));
        }
        let points: usize = cells(&result).values().map(Vec::len).sum();
        if points != 0 {
            failures.push(format!("push {push}: {points} points, want none"));
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "U2-6:\n{}", failures.join("\n"));
}

/// The points of every series of `result`, `(time, value)`, in answer order.
fn pc_points(result: &QueryResult) -> Vec<(i64, u64)> {
    cells(result).into_values().flatten().collect()
}

/// **T-Pcut-2 (P3-cut): a pushed node folds the point its own scan saw.**
/// E2's data. (a) U2-6's: shard 2's run rows deleted, so its point is the
/// read's window start: `sum(rate(m[5m])) or vector(0)` pushed answers no
/// step, as in process. (b) A run row on shard 2 starting after the grid's
/// last step and before the fetch window's end (the request's end, 30 s
/// past its last step) ends at the end: `sum(rate(m[5m]))` pushed answers
/// to the grid's last step, as in process, not to shard 2's older point.
#[tokio::test(flavor = "multi_thread")]
async fn t_pcut_2_a_pushed_node_folds_the_point_its_scan_saw() {
    if skipping() {
        return;
    }
    let mut failures = Vec::new();
    for part in ["a", "b"] {
        let fixture = fixture(
            pulsus_testkit::test_db(&format!("pulsus_read_it_p3cut_t2{part}")),
            &[],
            true,
        )
        .await;
        let behind = e2_data(&fixture).await;
        let (query, params) = if part == "a" {
            exec(
                &fixture.shard2,
                &format!(
                    "ALTER TABLE {}.metric_samples_60s DELETE WHERE kind = 1 SETTINGS mutations_sync = 2",
                    fixture.db
                ),
            )
            .await;
            (
                "sum(rate(m[5m])) or vector(0)",
                MetricQueryParams {
                    start_ms: fixture.hi - 8 * HOUR,
                    end_ms: fixture.hi,
                    step_ms: MIN,
                    peer_view: None,
                },
            )
        } else {
            exec(
                &fixture.shard2,
                &format!(
                    "INSERT INTO {}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last) \
                     VALUES (1, '', 0, {}, {})",
                    fixture.db,
                    fixture.hi,
                    fixture.hi - 45_000
                ),
            )
            .await;
            (
                "sum(rate(m[5m]))",
                MetricQueryParams {
                    start_ms: fixture.hi - 8 * HOUR,
                    end_ms: fixture.hi - 30_000,
                    step_ms: MIN,
                    peer_view: None,
                },
            )
        };
        let (cache, slot) = warm(&fixture).await;
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        if part == "b" {
            // The case's premise: the pushed statement reads data to an
            // end before the run row's start, and run rows past it.
            let engine = level_engine(&fixture, &cache, &slot, true, None).await;
            let (_, _, explain) = engine
                .query_explained(&tenant, &parse(query).expect("parse"), &params)
                .await
                .expect("the explained panel");
            let sql = explain
                .stages
                .iter()
                .find(|s| s.name == "pushed_aggregate")
                .map(|s| s.sql.clone())
                .unwrap_or_default();
            let bound = |pre: &str| -> Option<i64> {
                let start = sql.find(pre)? + pre.len();
                sql[start..]
                    .split(|c: char| !c.is_ascii_digit())
                    .next()?
                    .parse()
                    .ok()
            };
            eprintln!(
                "T-Pcut-2 (b): data to {:?}, run rows from before {:?}, the run row starts {}",
                bound("AND t_end <= "),
                bound("AND t_last < "),
                fixture.hi - 45_000
            );
        }
        let mut answers = Vec::new();
        for push in [true, false] {
            let engine = level_engine(&fixture, &cache, &slot, push, None).await;
            let (result, _) = engine
                .query(&tenant, &parse(query).expect("parse"), &params)
                .await
                .expect("the panel");
            answers.push(pc_points(&result));
        }
        let last = answers[0].last().map(|(t, _)| *t);
        match part {
            "a" if !answers[0].is_empty() => failures.push(format!(
                "(a) pushed: {} points, want none",
                answers[0].len()
            )),
            "b" if last != Some(fixture.hi - MIN) => failures.push(format!(
                "(b) pushed: the last step {last:?}, want the grid's last {} (shard 2's older point {behind})",
                fixture.hi - MIN
            )),
            _ => {}
        }
        if answers[0] != answers[1] {
            failures.push(format!(
                "({part}) pushed {} points, in process {}",
                answers[0].len(),
                answers[1].len()
            ));
        }
        drop_database(&fixture.bootstrap, &fixture.db).await;
    }
    assert!(failures.is_empty(), "T-Pcut-2:\n{}", failures.join("\n"));
}

/// **T28 (issue #810): an unlisted selector reads on two shards**: a label
/// cache never refreshed, so the selector's lookup reads its series under
/// the settings a nested series read needs, then one statement reads them
/// (issue #980 part 2).
#[tokio::test(flavor = "multi_thread")]
async fn an_unlisted_selector_reads_on_two_shards() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_28"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level(&fixture).await;
    let (cache, slot) = warm(&fixture).await;
    let cold = cold_cache(&fixture).await;
    let comment = format!(
        "{}_t28_{}",
        fixture.db,
        chrono::Utc::now().timestamp_millis()
    );
    let on = level_engine(&fixture, &cold, &slot, false, Some(&comment)).await;
    let off = MetricsEngine::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        Arc::clone(&cache),
        engine_config(&fixture.db),
    )
    .without_push();
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let params = MetricQueryParams {
        start_ms: fixture.hi - 3 * HOUR,
        end_ms: fixture.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let expr = parse("max_over_time(m[1m])").expect("parse");
    let (on_result, _) = on.query(&tenant, &expr, &params).await.expect("routed");
    let (off_result, _) = off
        .query(&tenant, &expr, &params)
        .await
        .expect("routing off");
    let sent = statements(&fixture.shard1, &comment).await;
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert_eq!(sent.len(), 2, "T28: statements {sent:#?}");
    assert!(
        sent[0].starts_with("SELECT fingerprint, any(name) AS metric_name"),
        "T28: the lookup first {sent:#?}"
    );
    assert!(!cells(&off_result).is_empty(), "T28: an answer");
    assert_eq!(cells(&on_result), cells(&off_result), "T28: as routing off");
}

// ------------------------------------------- issue #810, addendum r6, T33

/// Each top-level statement `node` ran under `comment`, with its replica
/// delay setting (`""` when the statement does not carry it).
async fn delays_on(node: &ChClient, comment: &str) -> Vec<(String, String)> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Logged {
        query: String,
        delay: String,
    }
    settle_query_log(
        &[node],
        &format!("is_initial_query AND log_comment = '{comment}'"),
        1,
    )
    .await;
    let mut stream = node
        .query_stream::<Logged>(
            &format!(
                "SELECT query, Settings['max_replica_delay_for_distributed_queries'] AS delay \
                 FROM system.query_log \
                 WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push((row.query, row.delay));
    }
    out
}

/// **T33 (issue #810, addendum r6): an unlisted selector costs only its own
/// guard**, and T34, its limit. T63's lagging replica, `a` and `b` of 40
/// series each, a label cache that lists at most 5 series a selector: over
/// 3 h `a{s="1"}` is listed and `b` is not; over 30 h, past the cache's
/// 24 h window, neither is listed. Issue #980 part 2: an unlisted
/// selector's lookup reads the series tables and carries no lag guard; the
/// reads that follow name their series and carry it, and `a` answers as
/// the replica that does not lag.
#[tokio::test(flavor = "multi_thread")]
async fn an_unlisted_selector_costs_only_its_own_guard() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_33"),
        &[("a", 0), ("b", 5000)],
        true,
    )
    .await;
    build_level_to(&fixture, fixture.mid).await;
    let table = format!("{}.metric_samples_60s", fixture.db);
    exec(&fixture.shard1b, &format!("SYSTEM STOP FETCHES {table}")).await;
    for node in [&fixture.shard1, &fixture.shard2] {
        exec(
            node,
            &first_level_insert(&fixture.ctx, fixture.mid, fixture.hi),
        )
        .await;
    }
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples_60s'",
        fixture.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&fixture.shard1b, &delay_sql)
            .await
            .parse()
            .unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(lag >= 5, "shard1b's 60 s copy lags {lag} s after a minute");
    let mut cfg = cache_config(&fixture.db);
    cfg.cache_max_series = 5;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1b_config(&fixture.db))
            .await
            .expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(
        &slot,
        &fixture.shard1b,
        &fixture.db,
        "_dist",
        Some(CLUSTER_NAME),
    )
    .await
    .expect("level discovery");
    let engine = |config: ChConnConfig, comment: String| {
        let cache = Arc::clone(&cache);
        let slot = Arc::clone(&slot);
        let db = fixture.db.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(config).await.expect("connect"),
                cache,
                MetricsConfig {
                    max_replica_delay_secs: 5,
                    ..engine_config(&db)
                },
            )
            .without_push()
            .with_rollup_levels(slot)
            .with_query_log_comment(comment)
        }
    };
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let query = "last_over_time(a{s=\"1\"}[1m]) or last_over_time(b[1m])";
    let expr = parse(query).expect("parse");
    let mut failures = Vec::new();
    for (case, span) in [("T33", 3 * HOUR), ("T34", 30 * HOUR)] {
        let params = MetricQueryParams {
            start_ms: fixture.hi - span,
            end_ms: fixture.hi,
            step_ms: MIN,
            peer_view: None,
        };
        let comment = format!("{}_{case}_{}", fixture.db, uuid::Uuid::new_v4().simple());
        let reader = engine(shard1b_config(&fixture.db), comment.clone()).await;
        let (result, _) = reader.query(&tenant, &expr, &params).await.expect("query");
        let sent = delays_on(&fixture.shard1b, &comment).await;
        let (lookups, reads): (Vec<_>, Vec<_>) = sent
            .iter()
            .partition(|(q, _)| q.starts_with("SELECT fingerprint, any(name) AS metric_name"));
        let carries = |x: &Vec<&(String, String)>| x.iter().all(|(_, d)| d == "5");
        let none = |x: &Vec<&(String, String)>| x.iter().all(|(_, d)| d.is_empty());
        // T33: `b`'s lookup, then `a`'s and `b`'s reads; T34: both lookups.
        let want_lookups = if case == "T33" { 1 } else { 2 };
        if lookups.len() != want_lookups || reads.len() != 2 || !none(&lookups) || !carries(&reads)
        {
            failures.push(format!(
                "{case}: lookups {:?}, reads {:?}",
                lookups.iter().map(|(_, d)| d).collect::<Vec<_>>(),
                reads.iter().map(|(_, d)| d).collect::<Vec<_>>()
            ));
        }
        if case == "T33" {
            // `a` answers as the replica that does not lag.
            let one = parse("last_over_time(a{s=\"1\"}[1m])").expect("parse");
            let near = engine(shard1_config(&fixture.db), format!("{comment}_near")).await;
            let (want, _) = near.query(&tenant, &one, &params).await.expect("near");
            let (got, want) = (cells(&result), cells(&want));
            // Issue #836: the query ends at its reads' earliest built point;
            // `b`'s may be the lagging replica's, so `a` is compared to it.
            let cut = got
                .values()
                .filter_map(|pts| pts.last().map(|p| p.0))
                .max()
                .unwrap_or(i64::MIN);
            let want: std::collections::BTreeMap<String, Vec<(i64, u64)>> = want
                .into_iter()
                .map(|(k, v)| (k, v.into_iter().filter(|p| p.0 <= cut).collect()))
                .collect();
            if want.is_empty() || want.iter().any(|(k, v)| got.get(k) != Some(v)) {
                failures.push(format!(
                    "T33: a's rows differ from shard 1's: {:?}",
                    want.keys().collect::<Vec<_>>()
                ));
            }
        }
    }
    exec(
        &fixture.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            fixture.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T33:\n{}", failures.join("\n"));
}

// ------------------------------------------------------------- issue #931

/// 5,000 series IDs sampled from a production `metric_series`, one decimal
/// `UInt128` per line.
const PRODUCTION_FINGERPRINTS: &str =
    include_str!("../../pulsus-schema/tests/data/promql_production_fingerprints.txt");

/// The fixture's returning series: lines `0..RETURNING`, 92 %.
const RETURNING: usize = 4_600;
const DAY: i64 = 86_400_000;

/// One data row of the 60 s level, floats as bits.
#[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct Bucket {
    fingerprint: u128,
    t_end: i64,
    t_last: i64,
    last_bits: u64,
    min_bits: u64,
    max_bits: u64,
    sum_bits: u64,
    count: u32,
    inc_bits: u64,
    flags: u8,
    built_at: i64,
}

/// The 60 s rows of `(lo, hi]` from `samples` `(series, time, value
/// bits)`, which hold no NaN and no stale marker: per bucket `t_last` and
/// `last` the newest sample, `min`, `max`, `sum` and `count` over its
/// samples, and `inc` the sum of `v − p`, or `v` on a drop, `p` the
/// series' previous sample when no more than a day before.
fn expected_buckets(samples: &[(u128, i64, u64)], lo: i64, hi: i64) -> Vec<Bucket> {
    let distinct: std::collections::BTreeSet<(u128, i64, u64)> = samples.iter().copied().collect();
    let mut out: std::collections::BTreeMap<(u128, i64), Bucket> = Default::default();
    let mut prev: Option<(u128, i64, f64)> = None;
    for (fp, time, bits) in distinct {
        let value = f64::from_bits(bits);
        let previous = prev.filter(|(pf, pt, _)| *pf == fp && time - pt <= DAY);
        prev = Some((fp, time, value));
        if time <= lo || time > hi {
            continue;
        }
        let delta = match previous {
            Some((_, _, p)) if value >= p => value - p,
            Some(_) => value,
            None => 0.0,
        };
        let t_end = ((time - 1).div_euclid(MIN) + 1) * MIN;
        let bucket = out.entry((fp, t_end)).or_insert(Bucket {
            fingerprint: fp,
            t_end,
            t_last: time,
            last_bits: bits,
            min_bits: bits,
            max_bits: bits,
            sum_bits: 0f64.to_bits(),
            count: 0,
            inc_bits: 0f64.to_bits(),
            flags: 0,
            built_at: 0,
        });
        bucket.t_last = time;
        bucket.last_bits = bits;
        if value < f64::from_bits(bucket.min_bits) {
            bucket.min_bits = bits;
        }
        if value > f64::from_bits(bucket.max_bits) {
            bucket.max_bits = bits;
        }
        bucket.sum_bits = (f64::from_bits(bucket.sum_bits) + value).to_bits();
        bucket.count += 1;
        bucket.inc_bits = (f64::from_bits(bucket.inc_bits) + delta).to_bits();
    }
    out.into_values().collect()
}

/// What the statement under `comment` read on `node`.
async fn read_rows_on(node: &ChClient, comment: &str) -> (u64, u64) {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct ReadRow {
        read_rows: u64,
        ms: u64,
    }
    settle_query_log(&[node], &format!("log_comment = '{comment}'"), 1).await;
    let sql = format!(
        "SELECT read_rows, query_duration_ms AS ms FROM system.query_log \
         WHERE type = 'QueryFinish' AND log_comment = '{comment}' LIMIT 1"
    );
    let mut stream = node
        .query_stream::<ReadRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let row = stream
        .next()
        .await
        .unwrap_or_else(|| panic!("no QueryFinish row for {comment}"))
        .expect("decode");
    (row.read_rows, row.ms)
}

/// `(fingerprint, t_last, last bits, t_end)` of every last-sample row in
/// `node`'s own copy of the 60 s level.
async fn last_samples_on(node: &ChClient, db: &str) -> Vec<(u128, i64, u64, i64)> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct LastSampleRow {
        fingerprint: u128,
        t_last: i64,
        bits: u64,
        t_end: i64,
    }
    let sql = format!(
        "SELECT fingerprint, t_last, reinterpretAsUInt64(last) AS bits, t_end \
         FROM {db}.metric_samples_60s WHERE kind = 2 ORDER BY fingerprint, t_last, t_end"
    );
    let mut stream = node
        .query_stream::<LastSampleRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let last_sample = row.expect("decode");
        out.push((
            last_sample.fingerprint,
            last_sample.t_last,
            last_sample.bits,
            last_sample.t_end,
        ));
    }
    out
}

/// **Issue #931, test 3: each shard finds its returning series' last
/// samples.** The single-node suite's mass-return fixture on two shards:
/// 5,000 production series IDs at 30 s, lines 0–4,599 absent for the 30
/// minutes before the return run's `lo` `L`, a day of 60 s history in
/// each shard builder's own level for its slice, 95 one-minute runs on
/// both builders. Shard 1's builder stops fetching `metric_landing` before
/// the samples after `L` land, on shard 1's second replica alone, so its
/// builder sees them only by reading every replica. Each shard's return
/// run reads fewer than 1,000,000 rows; every 60 s row of the runs, read
/// through the distributed table, equals the samples' answer; each shard's
/// last-sample rows are exactly the returning series of its slice, and
/// shard 1's second replica holds the same.
#[tokio::test(flavor = "multi_thread")]
async fn each_shard_finds_its_returning_series_last_samples() {
    if skipping() {
        return;
    }
    let fixture = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_931"),
        &[],
        false,
    )
    .await;
    let db = fixture.db.clone();
    let fps: Vec<u128> = PRODUCTION_FINGERPRINTS
        .lines()
        .map(|l| l.trim().parse().expect("a decimal UInt128"))
        .collect();
    assert_eq!(fps.len(), 5_000);
    let half = 1u128 << 127;
    let started = chrono::Utc::now().timestamp_millis();
    let return_lo = started / MIN * MIN - 10 * MIN;
    let (gap_from, runs_from, runs_to) = (
        return_lo - 30 * MIN,
        return_lo - 90 * MIN,
        return_lo + 5 * MIN,
    );
    let value = |time_sql: &str| {
        format!(
            "toFloat64(2 * intDiv({time_sql} - {}, 30000) + i % 997)",
            runs_from - DAY - 600_000
        )
    };
    let offset = "((toInt64(i) * 6007) % 30000 + 1)";

    let tuples: Vec<String> = fps
        .iter()
        .enumerate()
        .map(|(i, fp)| format!("({i}, {fp})"))
        .collect();
    for node in [&fixture.shard1, &fixture.shard2, &fixture.shard1b] {
        exec(
            node,
            &format!("CREATE TABLE {db}.fps (i UInt32, fp UInt128) ENGINE = MergeTree ORDER BY i"),
        )
        .await;
        for chunk in tuples.chunks(1_000) {
            exec(
                node,
                &format!("INSERT INTO {db}.fps (i, fp) VALUES {}", chunk.join(", ")),
            )
            .await;
        }
    }
    let land = |cond: &str| {
        format!(
            "INSERT INTO {db}.metric_landing (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SELECT '', t + 5000, 0, '', fp, t, {} \
             FROM (SELECT i, fp, toInt64({}) + toInt64(j) * 30000 + {offset} AS t \
                   FROM {db}.fps ARRAY JOIN range({}) AS j) \
             WHERE t <= {runs_to} AND NOT (i < {RETURNING} AND t > {gap_from} AND t <= {return_lo}) AND {cond}",
            value("t"),
            runs_from - 240_000,
            (runs_to - runs_from + 240_000) / 30_000 + 1
        )
    };
    exec(&fixture.shard1, &land(&format!("t <= {return_lo}"))).await;
    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {db}.metric_landing"),
    )
    .await;
    exec(
        &fixture.shard1,
        &format!("SYSTEM STOP FETCHES {db}.metric_landing"),
    )
    .await;
    exec(&fixture.shard1b, &land(&format!("t > {return_lo}"))).await;

    for (node, slice) in [
        (&fixture.shard1, format!("fp < toUInt128('{half}')")),
        (&fixture.shard2, format!("fp >= toUInt128('{half}')")),
    ] {
        for day in (runs_from - DAY).div_euclid(DAY)..=(runs_from - 1).div_euclid(DAY) {
            exec(
                node,
                &format!(
                    "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) \
                     SELECT 0, '', fp, te, te - 30000 + o, v1, v0, v1, v0 + v1, 2, 4., 0, 0 \
                     FROM (SELECT fp, toInt64({}) + toInt64(k) * 60000 AS te, {offset} AS o, {} AS v0, {} AS v1 \
                           FROM {db}.fps ARRAY JOIN range(1, 1441) AS k WHERE {slice}) \
                     WHERE intDiv(te - 1, {DAY}) = {day}",
                    runs_from - DAY,
                    value("(te - 60000 + o)"),
                    value("(te - 30000 + o)"),
                ),
            )
            .await;
        }
    }

    let mut lo = runs_from;
    while lo < runs_to {
        for (name, node) in [("s1", &fixture.shard1), ("s2", &fixture.shard2)] {
            node.execute(
                &first_level_insert(&fixture.ctx, lo, lo + MIN),
                &QuerySettings::new().set("log_comment", format!("{db} {started} lo={lo} {name}")),
                Idempotency::NonIdempotent,
            )
            .await
            .unwrap_or_else(|err| panic!("the run from {lo} on {name}: {err}"));
        }
        lo += MIN;
    }
    let mut over = Vec::new();
    for (name, node) in [("s1", &fixture.shard1), ("s2", &fixture.shard2)] {
        let (read, ms) = read_rows_on(node, &format!("{db} {started} lo={return_lo} {name}")).await;
        println!("#931 test 3, two shards: {name}'s return run read {read} rows in {ms} ms");
        if read >= 1_000_000 {
            over.push(format!("{name}: {read} rows"));
        }
    }
    assert!(over.is_empty(), "a return run read too much: {over:?}");

    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {db}.metric_samples_60s"),
    )
    .await;
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct SampleRow {
        fingerprint: u128,
        unix_milli: i64,
        bits: u64,
    }
    let sql = format!(
        "SELECT DISTINCT fingerprint, unix_milli, reinterpretAsUInt64(value) AS bits \
         FROM clusterAllReplicas('{CLUSTER_NAME}', {db}.metric_landing) WHERE kind = 0"
    );
    let mut stream = fixture
        .shard1
        .query_stream::<SampleRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|err| panic!("{err}\n{sql}"));
    let mut samples = Vec::new();
    while let Some(row) = stream.next().await {
        let sample = row.expect("decode");
        samples.push((sample.fingerprint, sample.unix_milli, sample.bits));
    }
    let want = expected_buckets(&samples, runs_from, runs_to);
    let sql = format!(
        "SELECT fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS last_bits, \
                reinterpretAsUInt64(min) AS min_bits, reinterpretAsUInt64(max) AS max_bits, \
                reinterpretAsUInt64(sum) AS sum_bits, count, reinterpretAsUInt64(inc) AS inc_bits, flags, built_at \
         FROM {db}.metric_samples_60s_dist WHERE kind = 0 AND t_end > {runs_from} AND t_end <= {runs_to} \
         ORDER BY fingerprint, t_end"
    );
    let mut stream = fixture
        .shard1
        .query_stream::<Bucket>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|err| panic!("{err}\n{sql}"));
    let mut got = Vec::new();
    while let Some(row) = stream.next().await {
        got.push(row.expect("decode"));
    }
    assert_eq!(
        got.iter().filter(|b| b.t_end == return_lo + MIN).count(),
        5_000,
        "check A: the bucket after the return has every series"
    );
    let differ: Vec<(&Bucket, &Bucket)> = got.iter().zip(&want).filter(|(a, b)| a != b).collect();
    assert!(
        got.len() == want.len() && differ.is_empty(),
        "check A: {} rows against {}; {} differ, first {:?}",
        got.len(),
        want.len(),
        differ.len(),
        differ.first()
    );

    let returning: Vec<u128> = fps[..RETURNING].to_vec();
    for (name, node, in_slice) in [
        ("s1", &fixture.shard1, true),
        ("s2", &fixture.shard2, false),
    ] {
        let mut want: Vec<u128> = returning
            .iter()
            .copied()
            .filter(|fp| (*fp < half) == in_slice)
            .collect();
        want.sort_unstable();
        let got: Vec<u128> = last_samples_on(node, &db)
            .await
            .iter()
            .map(|x| x.0)
            .collect();
        assert_eq!(
            got, want,
            "{name}: one last-sample row per returning series of its slice"
        );
    }
    assert_eq!(
        last_samples_on(&fixture.shard1b, &db).await,
        last_samples_on(&fixture.shard1, &db).await,
        "shard 1's second replica holds the same last-sample rows"
    );

    exec(
        &fixture.shard1,
        &format!("SYSTEM START FETCHES {db}.metric_landing"),
    )
    .await;
    exec(
        &fixture.bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
}

// ----------------------------- PromQL compiler baseline (step 0, issue #989)
//
// C2: §4's cases on the 2-shard fixture, recorded from main's code. Two
// databases, the baseline's and the wide one (case 24), each built once per
// run. Every request runs twice, unexplained and explained, each under a
// comment of its own chosen before its engine is built. The answers file
// holds what a client sees; the statements file what was sent, by shape,
// tenant literal and effective settings, and the explained run's explain.
// `regenerate_compiler_baseline` (ignored) writes both files.

const CC_TENANTS: [&str; 2] = ["", "t2"];
const CC_SCRAPE: i64 = 15_000;
/// The read and lag-guard settings each statement's record keeps.
const CC_SETTINGS: [&str; 6] = [
    "max_replica_delay_for_distributed_queries",
    "fallback_to_stale_replicas_for_distributed_queries",
    "prefer_localhost_replica",
    "distributed_product_mode",
    "max_memory_usage",
    "join_algorithm",
];

fn cc_tenant(org: &str) -> Tenant {
    let header = (!org.is_empty()).then(|| http::HeaderValue::from_str(org).expect("header"));
    Tenant::from_header(header.as_ref(), false).expect("a tenant")
}

/// One float metric of §3.1: its name, label JSON per series (keys
/// sorted), the tenants it is in, and its value in SQL of `n` (the sample
/// number from 1) and `s` (the series), by tenant.
struct CcFloat {
    name: &'static str,
    labels: Vec<String>,
    /// Series only in `t2`: their indexes in `labels`.
    t2_only: Vec<usize>,
    value: [&'static str; 2],
}

fn cc_floats() -> Vec<CcFloat> {
    let pods = |job: &str, key: &str, names: &[&str]| -> Vec<String> {
        names
            .iter()
            .map(|i| format!(r#"{{"{key}":"{i}","job":"{job}"}}"#))
            .collect()
    };
    let ag = ["a", "b", "c", "d", "e", "f", "g"];
    let ad = ["a", "b", "c", "d"];
    let wide: Vec<String> = (0..300)
        .map(|i| format!(r#"{{"i":"{i}","job":"w"}}"#))
        .collect();
    vec![
        CcFloat {
            name: "m_total",
            labels: pods("x", "i", &ag),
            t2_only: vec![6],
            value: [
                "toFloat64(if(n < 400, n, n - 400) * (1 + s))",
                "toFloat64(if(n < 400, n, n - 400) * (2 + s))",
            ],
        },
        CcFloat {
            name: "n_total",
            labels: pods("x", "i", &ag),
            t2_only: vec![6],
            value: ["toFloat64(n * (3 + s))", "toFloat64(n * (5 + s))"],
        },
        CcFloat {
            name: "g",
            labels: pods("x", "i", &ad),
            t2_only: vec![],
            value: [
                "toFloat64((7 * n + s) % 50)",
                "toFloat64((11 * n + s) % 50)",
            ],
        },
        CcFloat {
            name: "w_total",
            labels: wide,
            t2_only: vec![],
            value: ["toFloat64(n * (1 + s % 4))", "toFloat64(n * (2 + s % 4))"],
        },
        CcFloat {
            name: "target_info",
            labels: pods("x", "instance", &ad),
            t2_only: vec![],
            value: ["1.", "1."],
        },
    ]
}

/// The baseline's anchor: the server's clock less 60 s, down to 1,440 s.
async fn cc_anchor(node: &ChClient) -> i64 {
    let now = count_on(
        node,
        "SELECT toUInt64(toUnixTimestamp64Milli(now64(3))) AS n",
    )
    .await as i64;
    (now - MIN).div_euclid(1_440_000) * 1_440_000
}

/// An ID for series `series_index` of `name`, the same in both tenants.
fn cc_fp(name: &str, series_index: usize) -> String {
    format!(
        "bitOr(bitShiftLeft(toUInt128(cityHash64('{name}', {series_index})), 64), toUInt128(xxHash64('{name}', {series_index})))"
    )
}

/// The fixture's database on both shards with the default levels and
/// ranges, level views stopped and levels emptied.
async fn cc_database(db: &str, end: i64) -> Fixture {
    let ctx = RenderCtx {
        db: db.to_string(),
        cluster: Some(CLUSTER_NAME.to_string()),
        dist_suffix: "_dist".to_string(),
        ..RenderCtx::for_tests(db, 30)
    };
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("bootstrap");
    let [shard1, shard2, shard1b] = empty_database(&bootstrap, &ctx).await;
    Fixture {
        db: db.to_string(),
        reader: "",
        ctx,
        bootstrap,
        shard1,
        shard2,
        shard1b,
        mid: end,
        lo: end - 6 * HOUR,
        hi: end,
    }
}

/// The 60 s level over the data, then the 720 s level, on both shards.
async fn cc_levels(fixture: &Fixture) {
    build_level_to(fixture, fixture.hi).await;
    tokio::join!(
        until_idle_on(&fixture.shard1, &fixture.db, 720),
        until_idle_on(&fixture.shard2, &fixture.db, 720)
    );
    for level in [60, 720] {
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
}

/// C2's data and both its levels, in one database for every record that only
/// reads them: loaded by the first of its `readers`, dropped with the last.
///
/// Only the data is shared; each lease opens clients of its own. Every test
/// has its own runtime, and a client's connections end with the runtime that
/// opened them, so a client kept here would fail in whichever test is still
/// running when the test that opened its connection ends.
struct CcShared {
    name: pulsus_testkit::TestDb,
    readers: usize,
    /// The loaded fixture, and how many readers have finished.
    state: tokio::sync::Mutex<(Option<Fixture>, usize)>,
}

/// [`CcShared`] at [`cc_full_anchor`]: the baseline, P3cut's `full`, T-P4e-8 and
/// T8-C.
static CC_FULL: CcShared = CcShared::new(pulsus_testkit::TestDb::new("pulsus_read_it_cc_full"), 4);

/// [`CcShared`] at [`cc_text_anchor`]: P4a and P4a2.
static CC_FULL_TEXT: CcShared = CcShared::new(
    pulsus_testkit::TestDb::new("pulsus_read_it_cc_full_text"),
    2,
);

impl CcShared {
    const fn new(name: pulsus_testkit::TestDb, readers: usize) -> Self {
        Self {
            name,
            readers,
            state: tokio::sync::Mutex::const_new((None, 0)),
        }
    }

    /// The fixture for the record `reader`, which names its comments. The
    /// first to ask loads it, ending at `end`.
    async fn lease(&self, reader: &'static str, end: i64) -> Fixture {
        let mut state = self.state.lock().await;
        if state.0.is_none() {
            let loaded = cc_database(self.name.name(), end).await;
            let rows = cc_land(&loaded).await;
            cc_check_rows(&loaded, rows).await;
            cc_levels(&loaded).await;
            state.0 = Some(loaded);
        }
        let loaded = state.0.as_ref().expect("loaded above");
        assert_eq!(loaded.hi, end, "{}: one anchor", loaded.db);
        let connect =
            |config: ChConnConfig| async { ChClient::new(config).await.expect("connect") };
        Fixture {
            db: loaded.db.clone(),
            reader,
            ctx: loaded.ctx.clone(),
            bootstrap: connect(shard1_config("default")).await,
            shard1: Arc::new(connect(shard1_config(&loaded.db)).await),
            shard2: Arc::new(connect(shard2_config(&loaded.db)).await),
            shard1b: Arc::new(connect(shard1b_config(&loaded.db)).await),
            mid: loaded.mid,
            lo: loaded.lo,
            hi: loaded.hi,
        }
    }

    /// The reader holding `lease` has finished.
    async fn release(&self, lease: &Fixture) {
        let mut state = self.state.lock().await;
        state.1 += 1;
        if state.1 == self.readers && state.0.take().is_some() {
            drop_database(&lease.bootstrap, &lease.db).await;
        }
    }
}

/// [`CC_FULL`]'s anchor, read once a binary: its readers' other databases end
/// at it too.
async fn cc_full_anchor() -> i64 {
    static ANCHOR: tokio::sync::OnceCell<i64> = tokio::sync::OnceCell::const_new();
    *ANCHOR
        .get_or_init(|| async {
            cc_anchor(
                &ChClient::new(shard1_config("default"))
                    .await
                    .expect("connect"),
            )
            .await
        })
        .await
}

const CC_DIST: &str = "SETTINGS insert_distributed_sync = 1 ";

/// The UTC hours holding a sample in `(first − 1, last]`: `(the first
/// hour's start, the count)`, as the writer registers an occupied bucket.
fn cc_hours(first: i64, last: i64) -> (i64, i64) {
    let lo = first.div_euclid(HOUR) * HOUR;
    (lo, (last.div_euclid(HOUR) * HOUR - lo) / HOUR + 1)
}

/// One series a loader lands: its index in its metric, its label JSON, its
/// value type, and its first and last sample times.
struct CcSeries {
    metric: &'static str,
    index: usize,
    labels: String,
    value_type: u8,
    first: i64,
    last: i64,
}

/// Registers every one of `series` in `org` in one statement: a row for each
/// UTC hour holding one of a series' samples.
async fn cc_register(fixture: &Fixture, org: &str, series: &[CcSeries]) {
    let rows = series
        .iter()
        .map(|entry| {
            let (from, hours) = cc_hours(entry.first, entry.last);
            format!(
                "('{}', {}, toInt64({from}), {hours}, '{}', {})",
                entry.metric,
                cc_fp(entry.metric, entry.index),
                entry.labels,
                entry.value_type
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, entry.1, entry.2, \
                    entry.3 + toInt64(hour) * {HOUR} + 1000, entry.5, entry.6 \
             FROM (SELECT arrayJoin([{rows}]) AS entry) ARRAY JOIN range(entry.4) AS hour"
        ),
    )
    .await;
}

/// Lands the samples of `series`, all of one metric, in `org` in one
/// statement: one every 15 s from a series' first sample to its last, where
/// `keep` holds, valued `value`. Both are SQL of `n`, the sample number from
/// one, and `s`, the series' index. Returns the samples landed when every
/// one is kept.
async fn cc_land_samples(
    fixture: &Fixture,
    org: &str,
    series: &[CcSeries],
    value: &str,
    keep: &str,
) -> u64 {
    let count = |entry: &CcSeries| (entry.last - entry.first) / CC_SCRAPE + 1;
    let rows = series
        .iter()
        .map(|entry| {
            format!(
                "({}, {}, toInt64({}), {})",
                entry.index,
                cc_fp(entry.metric, entry.index),
                entry.first,
                count(entry)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{}', entry.2, \
                    entry.3 + (toInt64(n) - 1) * {CC_SCRAPE}, {value} \
             FROM (SELECT entry, toUInt64(entry.1) AS s, toUInt64(number) AS n \
                   FROM (SELECT arrayJoin([{rows}]) AS entry) \
                   ARRAY JOIN range(1, entry.4 + 1) AS number) \
             WHERE {keep}",
            series[0].metric
        ),
    )
    .await;
    series.iter().map(|entry| count(entry) as u64).sum()
}

/// §3.1's test data, both tenants; returns the float sample rows landed per
/// tenant. A tenant's registrations are one statement, and each metric's
/// samples one.
async fn cc_land(fixture: &Fixture) -> [u64; 2] {
    let scrapes = 6 * HOUR / CC_SCRAPE;
    let mut rows = [0u64; 2];
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        let series = |metric, index, labels: &str, value_type, first| CcSeries {
            metric,
            index,
            labels: labels.to_string(),
            value_type,
            first,
            last: fixture.hi,
        };
        let floats: Vec<(Vec<CcSeries>, &str)> = cc_floats()
            .iter()
            .map(|metric| {
                let landed = metric
                    .labels
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| tenant_index == 1 || !metric.t2_only.contains(index))
                    .map(|(index, labels)| {
                        series(metric.name, index, labels, 0, fixture.lo + CC_SCRAPE)
                    })
                    .collect();
                (landed, metric.value[tenant_index])
            })
            .collect();
        // `edge`: one sample at `end − 30 min`.
        let labels = r#"{"job":"x"}"#;
        let edge = CcSeries {
            last: fixture.hi - 30 * MIN,
            ..series("edge", 0, labels, 0, fixture.hi - 30 * MIN)
        };
        let edge_value = if tenant_index == 0 { "7" } else { "9" };
        rows[tenant_index] +=
            cc_land_samples(fixture, org, std::slice::from_ref(&edge), edge_value, "1").await;
        for (landed, value) in &floats {
            rows[tenant_index] += cc_land_samples(fixture, org, landed, value, "1").await;
        }
        let mut registered: Vec<CcSeries> =
            floats.into_iter().flat_map(|(landed, _)| landed).collect();
        registered.push(edge);
        registered.push(series("h", 0, labels, 1, fixture.lo + CC_SCRAPE));
        cc_register(fixture, org, &registered).await;
        // `h`: the rows the memory route's histogram fixture lands
        // (`promql_recent_tests.rs`), `t2`'s count and sum × 3.
        let tenant_factor = if tenant_index == 0 { 1 } else { 3 };
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                       count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                       neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
                 {CC_DIST}SELECT '{org}', {}, toInt64({}) + toInt64(number) * {CC_SCRAPE}, 0, 0., 0, (4 + number) * {tenant_factor}, \
                        (5. + toFloat64(number)) * {tenant_factor}, [0], [3], [1, 1, -1], [], [], [], [] \
                 FROM numbers(1, {scrapes})",
                cc_fp("h", 0),
                fixture.lo
            ),
        )
        .await;
    }
    rows
}

/// The wide database's 4,000 series of `w904_land`'s shape at 60 s, both
/// tenants, `t2` values doubled; returns the sample rows per tenant.
async fn cc_land_wide(fixture: &Fixture) -> [u64; 2] {
    let scrapes = 6 * HOUR / MIN;
    let series = "SELECT toUInt32(number) AS s, \
        concat('{\"instance\":\"i', toString(s), '\",\"job\":\"api\",\"k1\":\"a', toString(s % 3), \
               '\",\"k2\":\"b', toString(s % 5), '\",\"k3\":\"c', toString(s % 7), \
               '\",\"k4\":\"d', toString(s % 11), '\",\"k5\":\"e', toString(s % 13), \
               '\",\"k6\":\"f', toString(s % 17), '\",\"k7\":\"g', toString(s % 19), \
               '\",\"k8\":\"h', toString(s % 23), '\"}') AS labels FROM numbers(4000)";
    let fp = cc_fp("w904_total", 0).replace(", 0)", ", s)");
    let mut rows = [0u64; 2];
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'w904_total', {fp}, \
                        toInt64({}) + toInt64(h.number) * {HOUR} + 1000, labels, 0 \
                 FROM ({series}) AS w, numbers({}) AS h",
                cc_hours(fixture.lo + MIN, fixture.hi).0,
                cc_hours(fixture.lo + MIN, fixture.hi).1
            ),
        )
        .await;
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'w904_total', {fp}, \
                        toInt64({}) + {MIN} * toInt64(n.number), \
                        toFloat64((n.number * (1 + s % 4)) % (500 + s % 300)) * {} \
                 FROM ({series}) AS w, numbers(1, {scrapes}) AS n",
                fixture.lo,
                tenant_index + 1
            ),
        )
        .await;
        rows[tenant_index] = 4_000 * scrapes as u64;
    }
    rows
}

/// L0: the sample rows each tenant holds are the rows landed.
async fn cc_check_rows(fixture: &Fixture, want: [u64; 2]) {
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        let got = count_on(
            &fixture.shard1,
            &format!(
                "SELECT toUInt64(count()) AS n FROM {}.metric_samples_dist WHERE org_id = '{org}'",
                fixture.db
            ),
        )
        .await;
        assert_eq!(
            got, want[tenant_index],
            "{}: tenant '{org}' sample rows",
            fixture.db
        );
    }
}

/// A label cache over `fixture` covering `window_ms`, refreshed for both
/// tenants.
async fn cc_cache(fixture: &Fixture, window_ms: i64) -> Arc<LabelCache> {
    let mut config = cache_config(&fixture.db);
    config.window_ms = window_ms;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        config,
    ));
    for org in CC_TENANTS {
        cache
            .refresh_tenant(&cc_tenant(org))
            .await
            .expect("refresh the tenant");
    }
    cache
}

/// A cache over `fixture` of `window_ms`, each tenant's one pass taken as if it
/// started at `at`.
async fn cc_cache_at(fixture: &Fixture, window_ms: i64, at: i64) -> Arc<LabelCache> {
    let mut config = cache_config(&fixture.db);
    config.window_ms = window_ms;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        config,
    ));
    for org in CC_TENANTS {
        cache
            .refresh_tenant_at_for_test(&cc_tenant(org), at)
            .await
            .expect("refresh the tenant");
    }
    cache
}

async fn cc_slot(fixture: &Fixture) -> Arc<LevelSlot> {
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(
        &slot,
        &fixture.shard1,
        &fixture.db,
        "_dist",
        Some(CLUSTER_NAME),
    )
    .await
    .expect("level discovery");
    slot
}

/// Which read a case asserts before it is recorded.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CcRoute {
    Raw,
    Level,
    Unchecked,
}

/// Which cache a case reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CcCache {
    Warm,
    Short,
}

struct CcCase {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    cache: CcCache,
    route: CcRoute,
    wide: bool,
    cfg: fn(&mut MetricsConfig),
    /// The engine's statement cap, when the case sets one (issue #989
    /// step 7).
    cap: Option<u64>,
}

fn cc_range(end: i64, span: i64, step: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: end - span,
        end_ms: end,
        step_ms: step,
        peer_view: None,
    }
}

fn cc_instant(at: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: at,
        end_ms: at,
        step_ms: 0,
        peer_view: None,
    }
}

fn cc_plain(_: &mut MetricsConfig) {}

/// §4's cases on the fixture ending at `end`. Case 20 runs case 8's query
/// at two caps from case 8's charge; case 25 is C1's.
fn cc_cases(end: i64) -> Vec<CcCase> {
    use CcCache::{Short, Warm};
    use CcRoute::{Level, Raw, Unchecked};
    let two_h = || cc_range(end, 2 * HOUR, MIN);
    let two_days = || cc_range(end, 48 * HOUR, 12 * MIN);
    let three_days = || cc_range(end, 72 * HOUR, 24 * MIN);
    let s_e = end - 30 * MIN;
    let case = |id, query, params, cache, route| CcCase {
        id,
        query,
        params,
        cache,
        route,
        wide: false,
        cfg: cc_plain,
        cap: None,
    };
    vec![
        case("1", r#"m_total{job="x"}"#, cc_instant(end), Warm, Raw),
        case("2", r#"m_total{job="x"}"#, two_h(), Warm, Raw),
        case(
            "2b",
            r#"edge{job="x"}"#,
            cc_instant(s_e + 300_000 - 1),
            Warm,
            Raw,
        ),
        case(
            "3",
            r#"m_total{job="x"} + on(i) m_total{job="x",i=~"a|b"}"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "4",
            r#"{__name__=~"m_total|g",job="x"}"#,
            two_h(),
            Warm,
            Raw,
        ),
        case("5", r#"{job="x"}"#, two_h(), Warm, Raw),
        case("6", r#"count({job="x"})"#, cc_instant(end), Warm, Raw),
        case(
            "7",
            r#"max by (i) (g{job="x"})"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        case(
            "7b",
            r#"max by (job) (g{job="x"})"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        case(
            "8",
            r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "9",
            r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
            two_h(),
            Short,
            Raw,
        ),
        case("10", "sum(rate(w_total[5m]))", two_h(), Warm, Raw),
        case(
            "11",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "12",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            two_days(),
            Warm,
            Level,
        ),
        case("13", "sum(rate(w_total[24m]))", three_days(), Warm, Level),
        case(
            "14",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            two_days(),
            Short,
            Level,
        ),
        case("15", "sum(rate(w_total[24m]))", three_days(), Short, Level),
        case("16", r#"g{job="x"}"#, two_days(), Warm, Level),
        case("17", "rate(h[5m])", two_days(), Warm, Level),
        case("18", "sum(rate(h[5m]))", two_h(), Warm, Raw),
        CcCase {
            cfg: |c| {
                c.experimental_functions = true;
                c.max_info_series = 3;
            },
            ..case(
                "19",
                r#"info(m_total{job="x"})"#,
                cc_instant(end),
                Warm,
                Unchecked,
            )
        },
        CcCase {
            cfg: |c| c.max_metric_fanout = 1,
            ..case(
                "21",
                r#"{__name__=~"m_total|g",job="x"}"#,
                two_h(),
                Warm,
                Unchecked,
            )
        },
        case(
            "22",
            r#"{__name__=~"[a--b]"}"#,
            cc_instant(end),
            Warm,
            Unchecked,
        ),
        case(
            "22b",
            r#"{__name__="m_total",__name__=~"[a--b]"}"#,
            cc_instant(end),
            Warm,
            Unchecked,
        ),
        case(
            "23",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        CcCase {
            wide: true,
            ..case(
                "24",
                "sum(rate(w904_total[5m]))",
                cc_range(end, 345 * MIN, MIN),
                Warm,
                Level,
            )
        },
        case(
            "26",
            r#"m_total{job="x"}"#,
            MetricQueryParams {
                start_ms: end - HOUR,
                end_ms: end + HOUR,
                step_ms: MIN,
                peer_view: None,
            },
            Warm,
            Raw,
        ),
        case(
            "27",
            r#"sum(rate(m_total{job="x"}[3h]))"#,
            cc_instant(end),
            Warm,
            Level,
        ),
        CcCase {
            cfg: |c| c.cache_max_series = 300,
            ..case("28", r#"sum(rate({job="w"}[5m]))"#, two_h(), Warm, Raw)
        },
        CcCase {
            cfg: |c| c.cache_max_series = 299,
            ..case("28-299", r#"sum(rate({job="w"}[5m]))"#, two_h(), Warm, Raw)
        },
        // Issue #989 step 7: raw range pushes over the cache's list, the
        // lookup kept out of window, at the cap and for a subset (part W).
        case(
            "36",
            r#"sum(rate(m_total{job="x"}[5m]))"#,
            two_h(),
            Short,
            Raw,
        ),
        case("37", "sum by (i) (rate(w_total[5m]))", two_h(), Warm, Raw),
        case(
            "38",
            r#"sum without (i) (rate(m_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "39",
            "sum without (i) (rate(w_total[5m]))",
            two_h(),
            Warm,
            Raw,
        ),
        CcCase {
            cap: Some(10_000),
            ..case("40", "sum(rate(w_total[5m]))", two_h(), Warm, Raw)
        },
        case(
            "41",
            r#"sum(rate({__name__=~"m_total|n_total",job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "42",
            r#"sum by (i) (rate(m_total{job="x"}[5m]))"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        case("43", "sum by (i) (rate(w_total[5m]))", two_h(), Short, Raw),
        case(
            "44",
            r#"sum without (i) (rate(m_total{job="x"}[5m]))"#,
            two_h(),
            Short,
            Raw,
        ),
        case(
            "37s",
            r#"sum by (i) (rate(w_total{i=~"1."}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "10s",
            r#"sum(rate(w_total{i=~"1."}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "8s",
            r#"sum by (i) (rate(m_total{job="x",i=~"a|b"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        // Issue #989 step 8: raw join sides over the cache's list, each
        // builder, a subset, a lookup, a list longer than its lookup, a
        // histogram, a level side, empty sides.
        case(
            "45",
            r#"sum by (i) (rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "46",
            r#"sum(rate(m_total{job="x"}[5m]) * on(i) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "47",
            r#"sum(rate(m_total{job="x"}[5m]) / ignoring(job) group_left rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "48",
            "sum(rate(w_total[5m]) / rate(w_total[5m]))",
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "49",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Short,
            Raw,
        ),
        CcCase {
            cfg: |c| c.cache_max_series = 299,
            ..case(
                "50",
                r#"sum(rate(w_total{i=~"1."}[5m]) / rate(w_total[5m]))"#,
                two_h(),
                Warm,
                Raw,
            )
        },
        case("51", "sum(rate(h[5m]) / rate(h[5m]))", two_h(), Warm, Raw),
        case(
            "52",
            r#"sum(rate(m_total{job="x"}[12m]) / irate(n_total{job="x"}[12m]))"#,
            two_days(),
            Warm,
            Unchecked,
        ),
        case(
            "53n",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{i="none"}[5m]))"#,
            two_h(),
            Warm,
            Unchecked,
        ),
        case(
            "53",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(absent_total[5m]))"#,
            two_h(),
            Warm,
            Unchecked,
        ),
        case(
            "54",
            r#"sum by (i) (rate(m_total{job="x"}[5m]) > bool rate(n_total{job="x"}[5m]))"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        case(
            "55",
            "sum(rate(w_total[5m]) * on(i) rate(w_total[5m]))",
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "56",
            r#"sum(rate(w_total{i=~"1."}[5m]) * on(i) rate(w_total{i=~"1."}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        case(
            "57",
            r#"sum(rate(m_total{i="none"}[5m]) / rate(n_total{i="none"}[5m]))"#,
            two_h(),
            Warm,
            Unchecked,
        ),
        case(
            "58",
            r#"sum(rate(n_total{job="x"}[5m]) * on(i) group_right rate(m_total{job="x",i=~"a|b"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
    ]
}

/// A value's bits.
fn cc_bits(value: f64) -> String {
    format!("{:016x}", value.to_bits())
}

/// A histogram's fields, floats by bits.
fn cc_hist(hist: &pulsus_model::FloatHistogram) -> String {
    let fl = |v: &[f64]| v.iter().map(|x| cc_bits(*x)).collect::<Vec<_>>().join("/");
    let sp = |spans: &[pulsus_model::Span]| {
        spans
            .iter()
            .map(|s| format!("{}+{}", s.offset, s.length))
            .collect::<Vec<_>>()
            .join("/")
    };
    format!(
        "{},{},{},{},{},{},{},{},{},{},{:?}",
        hist.schema,
        cc_bits(hist.zero_threshold),
        cc_bits(hist.zero_count),
        cc_bits(hist.count),
        cc_bits(hist.sum),
        sp(&hist.positive_spans),
        sp(&hist.negative_spans),
        fl(&hist.positive_buckets),
        fl(&hist.negative_buckets),
        fl(&hist.custom_values),
        hist.counter_reset_hint
    )
}

/// One answer as the client sees it: a line per series in returned order,
/// its labels in stored order, then each point by step index.
fn cc_series(result: &QueryResult, params: &MetricQueryParams) -> (&'static str, Vec<String>) {
    let index = |time: i64| {
        if params.step_ms == 0 {
            assert_eq!(time, params.start_ms, "an instant answer at its time");
            0
        } else {
            assert_eq!(
                (time - params.start_ms) % params.step_ms,
                0,
                "{time} on a step"
            );
            (time - params.start_ms) / params.step_ms
        }
    };
    let hof = |v: &pulsus_read::HistOrFloat| match v {
        pulsus_read::HistOrFloat::Float(f) => cc_bits(*f),
        pulsus_read::HistOrFloat::Hist(h) => cc_hist(h),
    };
    match result {
        QueryResult::Matrix(series_list) => (
            "matrix",
            series_list
                .iter()
                .map(|series| {
                    let pts: Vec<String> = series
                        .points
                        .iter()
                        .map(|(t, v)| format!("{}:{}", index(*t), cc_bits(*v)))
                        .collect();
                    format!("{:?}\t{}", series.labels, pts.join(" "))
                })
                .collect(),
        ),
        QueryResult::MatrixHist(series_list) => (
            "matrix_hist",
            series_list
                .iter()
                .map(|series| {
                    let pts: Vec<String> = series
                        .points
                        .iter()
                        .map(|(t, v)| format!("{}:{}", index(*t), hof(v)))
                        .collect();
                    format!("{:?}\t{}", series.labels, pts.join(" "))
                })
                .collect(),
        ),
        QueryResult::Vector(samples) => (
            "vector",
            samples
                .iter()
                .map(|s| format!("{:?}\t0:{}", s.labels, cc_bits(s.value)))
                .collect(),
        ),
        QueryResult::VectorHist(samples) => (
            "vector_hist",
            samples
                .iter()
                .map(|s| format!("{:?}\t0:{}", s.labels, hof(&s.value)))
                .collect(),
        ),
        QueryResult::Scalar(v) => ("scalar", vec![format!("0:{}", cc_bits(*v))]),
        QueryResult::String(s) => ("string", vec![format!("0:{s:?}")]),
        QueryResult::Streams { .. } => ("streams", vec!["a log result".to_string()]),
    }
}

/// `sql`'s shape: quoted literals as `'?'` but a tenant's, runs of `'?'`
/// joined, integers as `0`; the first 12 hex digits of its sha256 and its
/// first 80 characters.
fn cc_shape(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        let character = bytes[i] as char;
        if character == '\'' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j] != b'\'' {
                if bytes[j] == b'\\' {
                    j += 1;
                }
                j += 1;
            }
            let lit = &sql[i..(j + 1).min(bytes.len())];
            if out.ends_with("org_id = ") {
                out.push_str(lit);
            } else if !(out.ends_with("'?', ") && out.len() > 4) {
                out.push_str("'?'");
            } else {
                out.truncate(out.len() - 2);
            }
            i = j + 1;
        } else if character.is_ascii_digit()
            && !(i > 0 && ((bytes[i - 1] as char).is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
        {
            while i < bytes.len() && (bytes[i] as char).is_ascii_digit() {
                i += 1;
            }
            out.push('0');
        } else {
            out.push(character);
            i += 1;
        }
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(out.as_bytes());
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    let head: String = out.chars().take(80).collect::<String>().replace('\n', " ");
    format!("{}\t{head}", &hex[..12])
}

/// Every `org_id = '…'` text in `sql`, in order.
fn cc_tenants_in(sql: &str) -> Vec<String> {
    sql.match_indices("org_id = '")
        .map(|(i, m)| {
            let rest = &sql[i + m.len()..];
            format!("'{}'", &rest[..rest.find('\'').unwrap_or(0)])
        })
        .collect()
}

/// Every epoch-millisecond number in `[end − 100 d, end + 1 d]` in `text`
/// as `E±<offset>`.
fn cc_epochs(text: &str, end: i64) -> String {
    let mut out = String::new();
    let mut digits = String::new();
    let flush = |digits: &mut String, out: &mut String| {
        if !digits.is_empty() {
            match digits.parse::<i64>() {
                Ok(v) if (end - 100 * 24 * HOUR..=end + 24 * HOUR).contains(&v) => {
                    out.push_str(&format!("E{:+}", v - end));
                }
                _ => out.push_str(digits),
            }
            digits.clear();
        }
    };
    for character in text.chars() {
        if character.is_ascii_digit() {
            digits.push(character);
        } else {
            flush(&mut digits, &mut out);
            out.push(character);
        }
    }
    flush(&mut digits, &mut out);
    out
}

/// The terminal record of one initial statement, from shard 1's query log.
#[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Clone)]
struct CcSent {
    comment: String,
    query: String,
    /// Its settings of `CC_SETTINGS`, `name=value`, joined by commas.
    settings: String,
    /// Its start and end, in microseconds.
    start: u64,
    finish: u64,
    /// What it read, zero unless it finished.
    read_rows: u64,
    read_bytes: u64,
}

/// The statements sent under each comment, in start order.
struct CcLog(std::collections::HashMap<String, Vec<CcSent>>);

impl CcLog {
    /// The statements sent under `comment`. Zero is a count.
    fn sent(&self, comment: &str) -> &[CcSent] {
        self.0.get(comment).map_or(&[], Vec::as_slice)
    }

    /// Each statement sent under `comment`, with its kept settings.
    fn pairs(&self, comment: &str) -> Vec<(String, String)> {
        self.sent(comment)
            .iter()
            .map(|sent| (sent.query.clone(), sent.settings.clone()))
            .collect()
    }

    /// The statements sent under `comment`, each `query\tsettings`, sorted.
    fn lines(&self, comment: &str) -> Vec<String> {
        let mut lines: Vec<String> = self
            .sent(comment)
            .iter()
            .map(|sent| format!("{}\t{}", sent.query, sent.settings))
            .collect();
        lines.sort();
        lines
    }
}

/// Every initial statement sent under a comment starting `prefix`, read once
/// after every node's logs are flushed.
async fn cc_log(fixture: &Fixture, prefix: &str) -> CcLog {
    for node in [&fixture.shard1, &fixture.shard2, &fixture.shard1b] {
        exec(node, "SYSTEM FLUSH LOGS").await;
    }
    let filter = format!("is_initial_query AND startsWith(log_comment, '{prefix}')");
    settle_query_log(&[&fixture.shard1], &filter, 0).await;
    let keys = CC_SETTINGS
        .iter()
        .map(|key| format!("'{key}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT log_comment AS comment, query, \
                arrayStringConcat(arrayMap(k -> concat(k, '=', Settings[k]), \
                arraySort(arrayFilter(k -> k IN ({keys}), mapKeys(Settings)))), ',') AS settings, \
                toUInt64(toUnixTimestamp64Micro(query_start_time_microseconds)) AS start, \
                toUInt64(toUnixTimestamp64Micro(event_time_microseconds)) AS finish, \
                toUInt64(if(type = 'QueryFinish', query_log.read_rows, 0)) AS read_rows, \
                toUInt64(if(type = 'QueryFinish', query_log.read_bytes, 0)) AS read_bytes \
         FROM system.query_log \
         WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart') \
           AND {filter} \
         ORDER BY log_comment, query_start_time_microseconds"
    );
    let mut stream = fixture
        .shard1
        .query_stream::<CcSent>(&sql, &QuerySettings::new())
        .await
        .expect("query_log");
    let mut out: std::collections::HashMap<String, Vec<CcSent>> = std::collections::HashMap::new();
    while let Some(row) = stream.next().await {
        let sent = row.expect("decode");
        out.entry(sent.comment.clone()).or_default().push(sent);
    }
    CcLog(out)
}

/// How many of a record's requests run at once.
const CC_AT_ONCE: usize = 4;

/// Held shared by every record that runs requests side by side, and alone by
/// the one that reads the times of its requests' statements ([`p9_record`]).
static CC_LOAD: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// [`side_by_side`], [`CC_AT_ONCE`] at a time, beside no [`CC_LOAD`] holder
/// that must be alone.
async fn cc_side_by_side<Item: Sync, Out: Send>(
    items: &[Item],
    run: impl AsyncFn(&Item) -> Out + Sync,
) -> Vec<Out> {
    let _shared = CC_LOAD.read().await;
    side_by_side(items, CC_AT_ONCE, run).await
}

/// Each of `cases` in each tenant, in order.
fn cc_requests<Case>(cases: &[Case]) -> Vec<(&Case, &'static str)> {
    cases
        .iter()
        .flat_map(|case| CC_TENANTS.map(|org| (case, org)))
        .collect()
}

/// What this process's comments on `f` start with.
fn cc_prefix(fixture: &Fixture) -> String {
    format!(
        "{}_{}run{}_",
        fixture.db,
        fixture.reader,
        std::process::id()
    )
}

/// One run of a baseline case: its answer block, the head of its statement
/// block, and the comments its two requests' statements are read by.
struct CcRan {
    head: String,
    /// The unexplained run's charge.
    charge: Option<u64>,
    answers: String,
    statements: String,
    plain: String,
    explained: String,
}

/// One case's runs in one tenant, plain and explained.
#[allow(clippy::too_many_arguments)]
async fn cc_run(
    fixture: &Fixture,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &CcCase,
    id: &str,
    org: &str,
    end: i64,
    cfg: MetricsConfig,
) -> CcRan {
    let what = format!(
        "{}_{}",
        id.replace('-', "_"),
        if org.is_empty() { "d" } else { "t2" }
    );
    let c_plain = format!("{}{what}_plain", cc_prefix(fixture));
    let c_explained = format!("{}{what}_explained", cc_prefix(fixture));
    let mut answers = String::new();
    let mut statements = String::new();
    let cap = case.cap;
    let engine = |comment: String, cfg: MetricsConfig| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = fixture.db.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
            .with_statement_cap(cap.unwrap_or(pulsus_read::querytext::MAX_QUERY_TEXT_BYTES))
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    let plain = engine(c_plain.clone(), cfg.clone())
        .await
        .query_with_facts(&tenant, &expr, &case.params)
        .await;
    let explained = engine(c_explained.clone(), cfg)
        .await
        .query_explained(&tenant, &expr, &case.params)
        .await;
    let head = format!("case {id}\ttenant '{org}'");
    let render = |result: &QueryResult, ann: &pulsus_promql::Annotations| {
        let (variant, series) = cc_series(result, &case.params);
        (
            variant,
            series,
            format!("{:?}", ann.as_strings(case.query, 10, 10)),
        )
    };
    let charge = match &plain {
        Ok((result, ann, facts)) => {
            match case.route {
                CcRoute::Raw => assert_eq!(
                    facts.reads,
                    pulsus_read::metrics::exec::ReadMix::Unrouted,
                    "{head}: a raw read"
                ),
                CcRoute::Level => assert_ne!(
                    facts.reads,
                    pulsus_read::metrics::exec::ReadMix::Unrouted,
                    "{head}: a routed read"
                ),
                CcRoute::Unchecked => {}
            }
            let (variant, series, ann) = render(result, ann);
            answers.push_str(&format!(
                "{head}\tok\t-\t{}\t{:?}\t{}\t{variant}\t{}\n",
                facts.charged_samples,
                facts.reads,
                facts.raw,
                series.len()
            ));
            answers.push_str(&format!("{head}\tannotations\t{ann}\n"));
            for series_line in &series {
                answers.push_str(&format!("{head}\tseries\t{series_line}\n"));
            }
            Some(facts.charged_samples)
        }
        Err(e) => {
            answers.push_str(&format!("{head}\terr\t{e:?}\t-\t-\t-\t-\t-\n"));
            None
        }
    };
    // The explained run answers alike.
    match (&plain, &explained) {
        (Ok((plain_result, aa, _)), Ok((explained_result, ba, explain))) => {
            assert_eq!(
                render(plain_result, aa),
                render(explained_result, ba),
                "{head}: explained answers alike"
            );
            if case.route == CcRoute::Level {
                assert!(
                    explain.stages.iter().any(|s| s.name == "rollup_route"),
                    "{head}: a level route"
                );
            }
        }
        (Err(a), Err(b)) => {
            assert_eq!(format!("{a:?}"), format!("{b:?}"), "{head}: the same error")
        }
        (a, b) => panic!(
            "{head}: the runs differ: {:?} / {:?}",
            a.as_ref().err(),
            b.as_ref().err()
        ),
    }
    statements.push_str(&format!("=== {head}: {}\n", case.query));
    if let Ok((_, _, explain)) = &explained {
        let mut shaped = explain.clone();
        for stage in &mut shaped.stages {
            stage.sql = cc_shape(&stage.sql);
        }
        statements.push_str(&format!(
            "-- explain\n{}\n",
            cc_epochs(&format!("{shaped:#?}"), end)
        ));
    }
    CcRan {
        head,
        charge,
        answers,
        statements,
        plain: c_plain,
        explained: c_explained,
    }
}

/// `ran`'s statement block, its statements from `log`.
fn cc_statements(ran: &CcRan, log: &CcLog) -> String {
    let head = &ran.head;
    let sent = log.sent(&ran.plain);
    // Issue #989 step P2: the explained request sends the plain request's
    // statements, text and settings.
    assert_eq!(
        log.lines(&ran.plain),
        log.lines(&ran.explained),
        "{head}: the explained request sends the plain one's statements"
    );
    let mut statements = ran.statements.clone();
    statements.push_str(&format!("-- statements {}\n", sent.len()));
    // Order-independent: concurrent sends have no fixed start order.
    let mut lines: Vec<String> = sent
        .iter()
        .map(|sent| {
            format!(
                "{}\t{:?}\t{}",
                cc_shape(&sent.query),
                cc_tenants_in(&sent.query),
                sent.settings
            )
        })
        .collect();
    lines.sort();
    for line in lines {
        statements.push_str(&line);
        statements.push('\n');
    }
    statements
}

/// The baseline: both files' text, from both databases.
async fn cc_baseline() -> (String, String) {
    let wide_db = pulsus_testkit::test_db("pulsus_read_it_compiler_baseline_wide");
    // One anchor for both databases, read once.
    let end = cc_full_anchor().await;
    let (fixture, wide) = tokio::join!(CC_FULL.lease("c2_", end), async {
        let wide = cc_database(&wide_db, end).await;
        let wide_rows = cc_land_wide(&wide).await;
        cc_check_rows(&wide, wide_rows).await;
        cc_levels(&wide).await;
        wide
    });
    let (slot, wide_slot) = (cc_slot(&fixture).await, cc_slot(&wide).await);
    let warm = cc_cache(&fixture, 16 * 24 * HOUR).await;
    // The short cache's one pass as if it ran a minute after the anchor:
    // its rows, covered edge and last pass all from that time, none from
    // the clock, so cases 9, 14 and 15 record one decision whenever the
    // test runs (code review r3).
    let short = cc_cache_at(&fixture, HOUR, end + MIN).await;
    let wide_cache = cc_cache(&wide, 16 * 24 * HOUR).await;
    let cases = cc_cases(end);
    let ran = cc_side_by_side(&cc_requests(&cases), async |(case, org)| {
        let (fx, cache, slot) = if case.wide {
            (&wide, &wide_cache, &wide_slot)
        } else {
            match case.cache {
                CcCache::Warm => (&fixture, &warm, &slot),
                CcCache::Short => (&fixture, &short, &slot),
            }
        };
        if case.id == "26" {
            // The retry judges the cache at now: a pass just before.
            cache
                .refresh_tenant(&cc_tenant(org))
                .await
                .expect("refresh");
        }
        let mut cfg = engine_config(&fx.db);
        (case.cfg)(&mut cfg);
        let ran = cc_run(fx, cache, slot, case, case.id, org, end, cfg).await;
        let mut capped = Vec::new();
        if case.id == "8" {
            // Case 20: case 8 at its own charge, and one below.
            let charge = ran.charge.expect("case 8 answers");
            for (id, cap) in [("20-at", charge), ("20-below", charge.saturating_sub(1))] {
                let mut cfg = engine_config(&fixture.db);
                cfg.max_samples = cap;
                let at_cap = cc_run(fx, cache, slot, case, id, org, end, cfg).await;
                capped.push((id, *org, at_cap));
            }
        }
        (ran, capped)
    })
    .await;
    let log = cc_log(&fixture, &cc_prefix(&fixture)).await;
    let wide_log = cc_log(&wide, &cc_prefix(&wide)).await;
    let mut answers = String::new();
    let mut statements = String::new();
    for ((case, _), (ran, capped)) in cc_requests(&cases).iter().zip(&ran) {
        let log = if case.wide { &wide_log } else { &log };
        answers.push_str(&ran.answers);
        statements.push_str(&cc_statements(ran, log));
        for (id, org, at_cap) in capped {
            cc_statements(at_cap, log);
            let mut fields = at_cap.answers.lines().next().unwrap_or("").split('\t');
            let status = fields.nth(2).unwrap_or("");
            let err = if status == "err" {
                fields.next().unwrap_or("")
            } else {
                "-"
            };
            answers.push_str(&format!("case {id}\ttenant '{org}'\t{status}\t{err}\n"));
        }
    }
    CC_FULL.release(&fixture).await;
    drop_database(&wide.bootstrap, &wide.db).await;
    (answers, statements)
}

async fn drop_database(bootstrap: &ChClient, db: &str) {
    exec(
        bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
}

static CC_BASELINE: tokio::sync::OnceCell<(String, String)> = tokio::sync::OnceCell::const_new();

/// Every change a step declared to the committed answers (design.md §4):
/// `(step, case, tenant, field)`. A `c2_declared.tsv` row must name one.
const CC_DECLARED: [(&str, &str, &str, &str); 4] = [
    // Issue #989 step 1: case 24, a large listed level sum, is pushed.
    ("1", "24", "''", "charged"),
    ("1", "24", "'t2'", "charged"),
    // Issue #989 step P4a-2: case 7, one series a group, is pushed and
    // charged its runs.
    ("P4a", "7", "''", "charged"),
    ("P4a", "7", "'t2'", "charged"),
];

/// The column of each field an override may name, in a `case …\tok` line.
fn cc_field(field: &str) -> Option<usize> {
    match field {
        "charged" => Some(4),
        _ => None,
    }
}

/// The committed answers `want` with `declared`'s overrides applied: each
/// row `case, tenant, field, value, step` replaces that one field of its
/// case's `ok` line. `Err` for a row no step declared, an unknown field,
/// a case or tenant not in `want`, a value equal to the committed one, or
/// a declared change with no row.
fn cc_apply_declared(want: &str, declared: &str) -> Result<String, String> {
    let mut lines: Vec<String> = want.lines().map(str::to_string).collect();
    let mut seen = Vec::new();
    for row in declared.lines() {
        let cols: Vec<&str> = row.split('\t').collect();
        let [case, tenant, field, value, step] = cols[..] else {
            return Err(format!("not five fields: {row:?}"));
        };
        let key = (step, case, tenant, field);
        if !CC_DECLARED.contains(&key) {
            return Err(format!("no step declared {row:?}"));
        }
        if seen.contains(&key) {
            return Err(format!("twice: {row:?}"));
        }
        seen.push(key);
        let col = cc_field(field).ok_or_else(|| format!("an unknown field: {row:?}"))?;
        let head = format!("case {case}\ttenant {tenant}\tok\t");
        let line = lines
            .iter_mut()
            .find(|l| l.starts_with(&head))
            .ok_or_else(|| format!("not in the committed file: {row:?}"))?;
        let mut fields: Vec<&str> = line.split('\t').collect();
        if fields.get(col) == Some(&value) {
            return Err(format!("the committed value: {row:?}"));
        }
        if col >= fields.len() {
            return Err(format!("no field {col}: {line:?}"));
        }
        fields[col] = value;
        *line = fields.join("\t");
    }
    if let Some(missing) = CC_DECLARED.iter().find(|d| !seen.contains(d)) {
        return Err(format!("declared with no row: {missing:?}"));
    }
    let mut out = lines.join("\n");
    if want.ends_with('\n') {
        out.push('\n');
    }
    Ok(out)
}

fn cc_compare(got: &str, want: &str, file: &str) {
    // The case a differing line belongs to: the nearest record head.
    let case_of = |line_index: usize| {
        want.lines()
            .take(line_index + 1)
            .filter(|l| l.starts_with("case ") || l.starts_with("=== case "))
            .last()
            .map(|l| l.split('\t').take(2).collect::<Vec<_>>().join(" "))
            .unwrap_or_default()
    };
    for (line_index, (got_line, want_line)) in got.lines().zip(want.lines()).enumerate() {
        assert_eq!(
            got_line,
            want_line,
            "{file} line {} ({})",
            line_index + 1,
            case_of(line_index)
        );
    }
    assert_eq!(got.lines().count(), want.lines().count(), "{file} lines");
}

/// **C2a**: every answer bit, order, annotation, status, error and charge
/// is main's, and every case read the route it asserts.
#[tokio::test(flavor = "multi_thread")]
async fn compiler_baseline_answers_match_main() {
    if skipping() {
        return;
    }
    let (answers, _) = CC_BASELINE.get_or_init(cc_baseline).await;
    let want = cc_apply_declared(
        include_str!("golden/promql_compiler/c2_answers.tsv"),
        include_str!("golden/promql_compiler/c2_declared.tsv"),
    )
    .unwrap_or_else(|e| panic!("c2_declared.tsv: {e}"));
    cc_compare(answers, &want, "c2_answers.tsv");
}

/// **C2s**: every statement count, shape, tenant literal, kept setting and
/// explain entry is main's.
#[tokio::test(flavor = "multi_thread")]
async fn compiler_baseline_statements_match_main() {
    if skipping() {
        return;
    }
    let (_, statements) = CC_BASELINE.get_or_init(cc_baseline).await;
    cc_compare(
        statements,
        include_str!("golden/promql_compiler/c2_statements.tsv"),
        "c2_statements.tsv",
    );
}

/// Writes both C2 files from this tree's code.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "regenerates the expected files"]
async fn regenerate_compiler_baseline() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (answers, statements) = cc_baseline().await;
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/promql_compiler");
    std::fs::write(format!("{dir}/c2_answers.tsv"), answers).expect("write");
    std::fs::write(format!("{dir}/c2_statements.tsv"), statements).expect("write");
}

// ------------------------------- issue #989 step 1, U1-5: declared changes

/// Two `ok` lines in the committed form, and case 24's.
const CC_DECLARED_WANT: &str = "case 23\ttenant ''\tok\t-\t500\tAllRouted\tfalse\tmatrix\t1\n\
case 7\ttenant ''\tok\t-\t80\tUnrouted\tfalse\tvector\t4\n\
case 7\ttenant 't2'\tok\t-\t80\tUnrouted\tfalse\tvector\t4\n\
case 24\ttenant ''\tok\t-\t1420000\tAllRouted\tfalse\tmatrix\t1\n\
case 24\ttenant ''\tannotations\t([], [])\n\
case 24\ttenant 't2'\tok\t-\t1420000\tAllRouted\tfalse\tmatrix\t1\n";

/// **U1-5**: an override replaces only its field, in its case and tenant.
#[test]
fn u1_5_an_override_replaces_only_its_field() {
    let got = cc_apply_declared(
        CC_DECLARED_WANT,
        "24\t''\tcharged\t348\t1\n24\t't2'\tcharged\t349\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
    )
    .expect("applies");
    assert_eq!(
        got,
        CC_DECLARED_WANT
            .replacen(
                "case 24\ttenant ''\tok\t-\t1420000",
                "case 24\ttenant ''\tok\t-\t348",
                1
            )
            .replacen(
                "case 24\ttenant 't2'\tok\t-\t1420000",
                "case 24\ttenant 't2'\tok\t-\t349",
                1
            )
            .replacen(
                "case 7\ttenant ''\tok\t-\t80",
                "case 7\ttenant ''\tok\t-\t4",
                1
            )
            .replacen(
                "case 7\ttenant 't2'\tok\t-\t80",
                "case 7\ttenant 't2'\tok\t-\t4",
                1
            )
    );
}

/// **U1-5**: a row no step declared, a value equal to the committed one,
/// a case not in the committed file, and a declared change with no row
/// are each refused.
#[test]
fn u1_5_an_undeclared_or_idle_override_is_refused() {
    for (rows, why) in [
        (
            "24\t''\tcharged\t348\t2\n24\t't2'\tcharged\t348\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
            "a step that declared nothing",
        ),
        (
            "23\t''\tcharged\t9\t1\n24\t''\tcharged\t348\t1\n24\t't2'\tcharged\t348\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
            "a case its step did not declare",
        ),
        (
            "24\t''\tseries\tx\t1\n24\t't2'\tcharged\t348\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
            "a field its step did not declare",
        ),
        (
            "24\t''\tcharged\t1420000\t1\n24\t't2'\tcharged\t348\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
            "a value equal to the committed one",
        ),
        (
            "24\t't2'\tcharged\t348\t1\n7\t''\tcharged\t4\tP4a\n7\t't2'\tcharged\t4\tP4a\n",
            "a declared change with no row",
        ),
    ] {
        assert!(
            cc_apply_declared(CC_DECLARED_WANT, rows).is_err(),
            "{why} was accepted"
        );
    }
    // A case declared but missing from the committed file.
    assert!(
        cc_apply_declared(
            "case 23\ttenant ''\tok\t-\t500\tAllRouted\tfalse\tmatrix\t1\n",
            "24\t''\tcharged\t348\t1\n24\t't2'\tcharged\t348\t1\n"
        )
        .is_err(),
        "a case not in the committed file was accepted"
    );
}

// --------------------------------------------------------------- P3-cut
//
// Every pushed level node reports the built point its own scan observed.
// Two databases with C2's data: `full`, levels built to the end; `cut`,
// the 60 s level stopped 40 minutes before the end and the 720 s level
// built from it. Each case runs pushed, in both tenants; its record line
// is `db case tenant status charge statements series digest`, the digest
// the first 16 hex digits of the sha256 of the answer (series order,
// labels, value bits, annotations). The committed lines hold main's
// answer (in process for a range grid, pushed for an instant, as
// `pc_reference` runs it) and the charge and statement count of the
// plan's section 2, after the change.

/// One P3-cut case: its id, query, grid, and whether it is read as a read
/// cache tail (the whole request compiled, its last step read).
struct PcCase {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    tail: bool,
}

/// What one run of a case gave.
struct PcOut {
    status: String,
    charge: u64,
    statements: usize,
    series: usize,
    digest: String,
    stages: String,
    /// What its statements were sent under.
    comment: String,
}

/// The two databases, built once per run of the binary.
struct PcDbs {
    end: i64,
    full: Fixture,
    cut: Fixture,
}

fn pc_two_days(end: i64) -> MetricQueryParams {
    cc_range(end, 48 * HOUR, 12 * MIN)
}

/// T-Pcut-1's cases (section "cut").
fn pc_cut_cases(end: i64) -> Vec<PcCase> {
    let days = || pc_two_days(end);
    let new_case = |id, query, params, tail| PcCase {
        id,
        query,
        params,
        tail,
    };
    vec![
        new_case(
            "c12",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            days(),
            false,
        ),
        new_case(
            "c12or",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "c12n",
            r#"sum(rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "c12cnt",
            r#"count by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cwk",
            r#"sum without (i) (rate(w_total[24m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjor",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjgt",
            r#"sum(rate(m_total{job="x"}[12m]) > rate(n_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjon",
            r#"sum(rate(m_total{job="x"}[12m]) / on(i) rate(n_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjmix2",
            r#"sum(rate(m_total{job="x"}[12m]) / irate(n_total{job="x"}[5m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjmix3",
            r#"sum(irate(n_total{job="x"}[5m]) / rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjmix4",
            r#"sum(irate(n_total{job="x"}[5m]) / on(i) rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cjlvl",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[5m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "c12miss",
            r#"sum(rate(m_total{job="missing"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cee",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="nope"}[12m])) or vector(0)"#,
            days(),
            false,
        ),
        new_case(
            "cdead",
            r#"sum(rate(m_total{job="x"}[12m])) or vector(0)"#,
            cc_range(end - 12 * HOUR, 48 * HOUR, 12 * MIN),
            false,
        ),
        new_case(
            "c12tail",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            true,
        ),
        new_case(
            "c12ctail",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            days(),
            true,
        ),
        new_case(
            "c1hctail",
            r#"sum by (i) (rate(m_total{job="x"}[1h]))"#,
            days(),
            true,
        ),
        new_case(
            "cjtail",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#,
            days(),
            true,
        ),
        new_case(
            "c12p5tail",
            r#"sum(rate(m_total{job="x"}[12m]))"#,
            cc_range(end - 39 * MIN, 48 * HOUR, 5 * MIN),
            true,
        ),
    ]
}

/// T-Pcut-6's node: c12h, a level side beside a sibling that reads `h`.
const PC_C12H: &str =
    r#"sum(rate(m_total{job="x"}[12m])) + count(last_over_time(h[12m]) unless vector(0))"#;

/// T-Pcut-6's band rows: `(id, query, statement cap by tenant)`.
const PC_BAND: [(&str, &str, [u64; 2]); 3] = [
    (
        "c12band",
        r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
        [6_700, 6_900],
    ),
    ("c12hdrop", PC_C12H, [6_900, 7_100]),
    ("c12htry2", PC_C12H, [6_700, 6_900]),
];

/// T-Pcut-11's instants, at the anchor.
const PC_INSTANTS: [(&str, &str); 5] = [
    ("c27", r#"sum(rate(m_total{job="x"}[3h]))"#),
    ("c27or", r#"sum(rate(m_total{job="x"}[3h])) or vector(0)"#),
    (
        "c27miss",
        r#"sum(rate(m_total{job="x"}[3h])) or sum(rate(m_total{job="missing"}[3h]))"#,
    ),
    (
        "c27j",
        r#"sum(rate(m_total{job="x"}[3h]) / rate(n_total{job="x"}[3h]))"#,
    ),
    (
        "c27ee",
        r#"sum(rate(m_total{job="missing"}[3h])) or vector(1)"#,
    ),
];

/// The newest run-row end of `level` on each shard of `fixture`.
async fn pc_newest_run(fixture: &Fixture, level: u32) -> [i64; 2] {
    let sql = format!(
        "SELECT toUInt64(max(t_end)) AS n FROM {}.metric_samples_{level}s WHERE kind = 1",
        fixture.db
    );
    [
        count_on(&fixture.shard1, &sql).await as i64,
        count_on(&fixture.shard2, &sql).await as i64,
    ]
}

/// Both databases, their levels' newest run ends asserted.
async fn pc_databases() -> PcDbs {
    let end = cc_full_anchor().await;
    let (full, cut) = tokio::join!(CC_FULL.lease("p3cut_", end), async {
        let cut = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3cut_cut"), end).await;
        let rows = cc_land(&cut).await;
        cc_check_rows(&cut, rows).await;
        build_level_to(&cut, end - 40 * MIN).await;
        tokio::join!(
            until_idle_on(&cut.shard1, &cut.db, 720),
            until_idle_on(&cut.shard2, &cut.db, 720)
        );
        exec(
            &cut.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_720s", cut.db),
        )
        .await;
        cut
    });
    // The anchor is on the 1,440 s lattice, so the 720 s level built from
    // the 60 s level's end − 40 min ends 48 minutes before the end.
    assert_eq!(pc_newest_run(&full, 60).await, [end; 2], "full 60 s");
    assert_eq!(pc_newest_run(&full, 720).await, [end; 2], "full 720 s");
    assert_eq!(
        pc_newest_run(&cut, 60).await,
        [end - 40 * MIN; 2],
        "cut 60 s"
    );
    assert_eq!(
        pc_newest_run(&cut, 720).await,
        [end - 48 * MIN; 2],
        "cut 720 s"
    );
    PcDbs { end, full, cut }
}

/// One run of `case` on `fixture` in `org`: pushed or in process, under a
/// statement cap and a sample cap when given; with `explain`, the
/// explained run's stage names (a declined node's decline in brackets).
#[allow(clippy::too_many_arguments)]
async fn pc_run(
    fixture: &Fixture,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &PcCase,
    org: &str,
    push: bool,
    scap: Option<u64>,
    cap: Option<u64>,
    explain: bool,
) -> PcOut {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let comment = format!(
        "{}{}_{}",
        cc_prefix(fixture),
        case.id,
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&fixture.db);
    if let Some(c) = cap {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = fixture.db.clone();
        let cfg = cfg.clone();
        async move {
            let reader = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment);
            let reader = if push { reader } else { reader.without_push() };
            match scap {
                Some(c) => reader.with_statement_cap(c),
                None => reader,
            }
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    // A tail reads the whole request's last step, routed as the whole.
    let last = case.params.start_ms
        + (case.params.end_ms - case.params.start_ms) / case.params.step_ms.max(1)
            * case.params.step_ms;
    let tail_p = MetricQueryParams {
        start_ms: last,
        end_ms: last,
        step_ms: case.params.step_ms,
        peer_view: None,
    };
    let answered = if case.tail {
        let reader = engine(comment.clone()).await;
        let whole = reader.compile_whole(&expr, &case.params);
        reader.query_whole(&tenant, &expr, &whole, &tail_p).await
    } else {
        engine(comment.clone())
            .await
            .query_with_facts(&tenant, &expr, &case.params)
            .await
    };
    let params = if case.tail { &tail_p } else { &case.params };
    let (status, charge, series, digest) = match &answered {
        Ok((result, ann, facts)) => {
            use sha2::Digest;
            let (variant, series) = cc_series(result, params);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(case.query, 10, 10)
            );
            let hex: String = sha2::Sha256::digest(text.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            (
                "ok".to_string(),
                facts.charged_samples,
                series.len(),
                hex[..16].to_string(),
            )
        }
        Err(error) => {
            let error = format!("{error:?}");
            let status = match error.find("MetricSamples") {
                Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {error}"),
            };
            (status, 0, 0, "-".to_string())
        }
    };
    let mut stages = String::new();
    if explain && !case.tail {
        let (_, _, explained) = engine(format!("{comment}_e"))
            .await
            .query_explained(&tenant, &expr, params)
            .await
            .expect("the explained run answers");
        stages = explained
            .stages
            .iter()
            .map(|statement| {
                if statement.name == "pushed_aggregate" && statement.sql.starts_with("declined: ") {
                    format!("pushed_aggregate[{}]", statement.sql)
                } else {
                    statement.name.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
    }
    PcOut {
        status,
        charge,
        statements: 0,
        series,
        digest,
        stages,
        comment,
    }
}

/// One run of a P3-cut case, and the sample cap it ran at when it is
/// recorded by its status alone.
struct PcRan {
    id: &'static str,
    org: &'static str,
    cap: Option<u64>,
    out: PcOut,
}

/// The lines of `ran` on `db`, in order, each uncapped run's with its count
/// of statements in `log`, and with its stages when `stages`.
fn pc_lines(db: &str, ran: Vec<Vec<PcRan>>, log: &CcLog, stages: bool) -> String {
    let mut lines = String::new();
    for PcRan { id, org, cap, out } in ran.into_iter().flatten() {
        if let Some(cap) = cap {
            lines.push_str(&format!(
                "{db}\t{id}\t'{org}'\tmax_samples {cap}\t{}\n",
                out.status
            ));
            continue;
        }
        let out = PcOut {
            statements: log.sent(&out.comment).len(),
            ..out
        };
        lines.push_str(&pc_line(db, id, org, &out));
        if stages {
            lines.push_str(&format!("\t{}", out.stages));
        }
        lines.push('\n');
    }
    lines
}

/// One record line.
fn pc_line(db: &str, id: &str, org: &str, outcome: &PcOut) -> String {
    format!(
        "{db}\t{id}\t'{org}'\t{}\t{}\t{}\t{}\t{}",
        outcome.status, outcome.charge, outcome.statements, outcome.series, outcome.digest
    )
}

/// Which records a run writes: the subject (pushed, as the tests read
/// it), or main's reference answers (`regenerate_p3cut_lines`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum PcMode {
    Subject,
    Reference,
}

/// The three sections' records: `(cut, band, instant)`. In `Reference`
/// mode each line's series count and digest are main's reference
/// answer's (in process on a range grid, pushed on an instant), the rest
/// the pushed run's.
async fn pc_record(mode: PcMode) -> (String, String, String) {
    let dbs = pc_databases().await;
    let end = dbs.end;
    let (mut cut, mut band, mut instant) = (String::new(), String::new(), String::new());
    for (name, fixture) in [("full", &dbs.full), ("cut", &dbs.cut)] {
        let slot = cc_slot(fixture).await;
        let cache = cc_cache(fixture, 16 * 24 * HOUR).await;
        let run = async |case: &PcCase, org, push, scap, cap, explain| {
            pc_run(fixture, &cache, &slot, case, org, push, scap, cap, explain).await
        };
        // T-Pcut-1.
        let cut_ran = cc_side_by_side(&cc_requests(&pc_cut_cases(end)), async |(case, org)| {
            let ran = |cap, out| PcRan {
                id: case.id,
                org,
                cap,
                out,
            };
            let mut out = run(case, org, true, None, None, false).await;
            // r6: a one-point tail is main's statement, so its reference
            // is main pushed; a range grid's is main in process.
            if mode == PcMode::Reference && !case.tail {
                let reference = run(case, org, false, None, None, false).await;
                (out.series, out.digest) = (reference.series, reference.digest);
            }
            let mut all = vec![ran(None, out)];
            if case.id == "c12p5tail" {
                for cap in [2, 1] {
                    let out = run(case, org, true, None, Some(cap), false).await;
                    all.push(ran(Some(cap), out));
                }
            }
            all
        })
        .await;
        // T-Pcut-6.
        let band_cases = PC_BAND.map(|(id, query, scaps)| {
            let case = PcCase {
                id,
                query,
                params: pc_two_days(end),
                tail: false,
            };
            (case, scaps)
        });
        let band_ran = cc_side_by_side(&cc_requests(&band_cases), async |((case, scaps), org)| {
            let ran = |cap, out| PcRan {
                id: case.id,
                org,
                cap,
                out,
            };
            let scap = Some(scaps[usize::from(!org.is_empty())]);
            let mut out = run(case, org, true, scap, None, true).await;
            if mode == PcMode::Reference {
                let reference = run(case, org, false, scap, None, false).await;
                (out.series, out.digest) = (reference.series, reference.digest);
            }
            let caps = [out.charge, out.charge.saturating_sub(1)];
            let mut all = vec![ran(None, out)];
            for cap in caps {
                let out = run(case, org, true, scap, Some(cap), false).await;
                all.push(ran(Some(cap), out));
            }
            all
        })
        .await;
        // T-Pcut-11: main pushed is the reference, so one run each.
        let instant_cases = PC_INSTANTS.map(|(id, query)| PcCase {
            id,
            query,
            params: cc_instant(end),
            tail: false,
        });
        let instant_ran = cc_side_by_side(&cc_requests(&instant_cases), async |(case, org)| {
            vec![PcRan {
                id: case.id,
                org,
                cap: None,
                out: run(case, org, true, None, None, true).await,
            }]
        })
        .await;
        let log = cc_log(fixture, &cc_prefix(fixture)).await;
        cut.push_str(&pc_lines(name, cut_ran, &log, false));
        band.push_str(&pc_lines(name, band_ran, &log, true));
        instant.push_str(&pc_lines(name, instant_ran, &log, true));
    }
    CC_FULL.release(&dbs.full).await;
    drop_database(&dbs.cut.bootstrap, &dbs.cut.db).await;
    (cut, band, instant)
}

static PC_RECORD: tokio::sync::OnceCell<(String, String, String)> =
    tokio::sync::OnceCell::const_new();

/// T-Pcut-1's committed lines.
const PC_CUT_WANT: &str = "\
full\tc12\t''\tok\t24\t1\t6\td42682f3815f964d\n\
full\tc12\t't2'\tok\t28\t1\t7\tab6bbb65b5b2a7b3\n\
full\tc12or\t''\tok\t24\t1\t7\te891642ee76f3225\n\
full\tc12or\t't2'\tok\t28\t1\t8\ta247ee73b4e87a32\n\
full\tc12n\t''\tok\t4\t1\t1\t028c9f5b985181f1\n\
full\tc12n\t't2'\tok\t4\t1\t1\ta6b71a509fae2a28\n\
full\tc12cnt\t''\tok\t6\t1\t7\te9eec5bdcf7b75ac\n\
full\tc12cnt\t't2'\tok\t7\t1\t8\tea81aeb8903c15cd\n\
full\tcwk\t''\tok\t3\t1\t2\td972d8d29840c356\n\
full\tcwk\t't2'\tok\t3\t1\t2\tc75b5cfb5b79f819\n\
full\tcjor\t''\tok\t32\t1\t1\t1a813a631b111d40\n\
full\tcjor\t't2'\tok\t32\t1\t1\ta091f0a28705d2db\n\
full\tcjgt\t''\tok\t2\t1\t1\t4b4c49b9bff48215\n\
full\tcjgt\t't2'\tok\t2\t1\t1\t4b4c49b9bff48215\n\
full\tcjon\t''\tok\t32\t1\t1\t1a813a631b111d40\n\
full\tcjon\t't2'\tok\t32\t1\t1\ta091f0a28705d2db\n\
full\tcjmix2\t''\tok\t32\t1\t1\te91d69a18a20a137\n\
full\tcjmix2\t't2'\tok\t32\t1\t1\t82df037a1d43ab3e\n\
full\tcjmix3\t''\tok\t32\t1\t1\ta290e9a574b1aebd\n\
full\tcjmix3\t't2'\tok\t32\t1\t1\t5e170a19bf25451b\n\
full\tcjmix4\t''\tok\t32\t1\t1\ta290e9a574b1aebd\n\
full\tcjmix4\t't2'\tok\t32\t1\t1\t5e170a19bf25451b\n\
full\tcjlvl\t''\tok\t32\t1\t1\t1a813a631b111d40\n\
full\tcjlvl\t't2'\tok\t32\t1\t1\ta091f0a28705d2db\n\
full\tc12miss\t''\tok\t0\t1\t1\t4b4c49b9bff48215\n\
full\tc12miss\t't2'\tok\t0\t1\t1\t4b4c49b9bff48215\n\
full\tcee\t''\tok\t0\t2\t1\t4b4c49b9bff48215\n\
full\tcee\t't2'\tok\t0\t2\t1\t4b4c49b9bff48215\n\
full\tcdead\t''\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
full\tcdead\t't2'\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
full\tc12tail\t''\tok\t6\t1\t7\ta7524f8f0c9b1dff\n\
full\tc12tail\t't2'\tok\t7\t1\t8\t862023381da63653\n\
full\tc12ctail\t''\tok\t6\t1\t6\t1d043d616073c388\n\
full\tc12ctail\t't2'\tok\t7\t1\t7\tc4678b03571806b1\n\
full\tc1hctail\t''\tok\t6\t1\t6\tb646bad27b48201d\n\
full\tc1hctail\t't2'\tok\t7\t1\t7\ted2de753feaacbcb\n\
full\tcjtail\t''\tok\t3\t1\t1\te03a5581a8761ba4\n\
full\tcjtail\t't2'\tok\t3\t1\t1\t3dc746687db9baa6\n\
full\tc12p5tail\t''\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
full\tc12p5tail\t''\tmax_samples 2\tok\n\
full\tc12p5tail\t''\tmax_samples 1\tok\n\
full\tc12p5tail\t't2'\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
full\tc12p5tail\t't2'\tmax_samples 2\tok\n\
full\tc12p5tail\t't2'\tmax_samples 1\tok\n\
cut\tc12\t''\tok\t24\t1\t6\t3618ae8a47a76daa\n\
cut\tc12\t't2'\tok\t28\t1\t7\t4623a7d6ebab30db\n\
cut\tc12or\t''\tok\t24\t1\t7\t99cc1f8b4285ebc1\n\
cut\tc12or\t't2'\tok\t28\t1\t8\tc456315b798f92bf\n\
cut\tc12n\t''\tok\t4\t1\t1\t6e327014a6a03302\n\
cut\tc12n\t't2'\tok\t4\t1\t1\t99478f5ff8ec198e\n\
cut\tc12cnt\t''\tok\t6\t1\t7\t55529c466f9dfd66\n\
cut\tc12cnt\t't2'\tok\t7\t1\t8\t5f057bf418bb57c8\n\
cut\tcwk\t''\tok\t3\t1\t2\tf87bb97146d9bea2\n\
cut\tcwk\t't2'\tok\t3\t1\t2\t9831e869e1393445\n\
cut\tcjor\t''\tok\t28\t1\t1\tee038e363b1ce5a8\n\
cut\tcjor\t't2'\tok\t28\t1\t1\t1a0acd7fbf71d6fd\n\
cut\tcjgt\t''\tok\t2\t1\t1\tb7baa855e73839e5\n\
cut\tcjgt\t't2'\tok\t2\t1\t1\tb7baa855e73839e5\n\
cut\tcjon\t''\tok\t28\t1\t1\tee038e363b1ce5a8\n\
cut\tcjon\t't2'\tok\t28\t1\t1\t1a0acd7fbf71d6fd\n\
cut\tcjmix2\t''\tok\t28\t1\t1\tb71b7760832fa4f3\n\
cut\tcjmix2\t't2'\tok\t28\t1\t1\t052f3868d8c833ca\n\
cut\tcjmix3\t''\tok\t28\t1\t1\tee8f2796726f1e3f\n\
cut\tcjmix3\t't2'\tok\t28\t1\t1\t2bb3a6cd2b5fa655\n\
cut\tcjmix4\t''\tok\t28\t1\t1\tee8f2796726f1e3f\n\
cut\tcjmix4\t't2'\tok\t28\t1\t1\t2bb3a6cd2b5fa655\n\
cut\tcjlvl\t''\tok\t28\t1\t1\tee038e363b1ce5a8\n\
cut\tcjlvl\t't2'\tok\t28\t1\t1\t1a0acd7fbf71d6fd\n\
cut\tc12miss\t''\tok\t0\t1\t1\tb7baa855e73839e5\n\
cut\tc12miss\t't2'\tok\t0\t1\t1\tb7baa855e73839e5\n\
cut\tcee\t''\tok\t0\t2\t1\tb7baa855e73839e5\n\
cut\tcee\t't2'\tok\t0\t2\t1\tb7baa855e73839e5\n\
cut\tcdead\t''\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tcdead\t't2'\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12tail\t''\tok\t0\t1\t1\t82d43e36d0b240f5\n\
cut\tc12tail\t't2'\tok\t0\t1\t1\t82d43e36d0b240f5\n\
cut\tc12ctail\t''\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12ctail\t't2'\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tc1hctail\t''\tok\t6\t1\t6\te1001f78073c061d\n\
cut\tc1hctail\t't2'\tok\t7\t1\t7\ta7f95a04877d0c42\n\
cut\tcjtail\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tcjtail\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t''\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t''\tmax_samples 2\tok\n\
cut\tc12p5tail\t''\tmax_samples 1\tok\n\
cut\tc12p5tail\t't2'\tok\t0\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t't2'\tmax_samples 2\tok\n\
cut\tc12p5tail\t't2'\tmax_samples 1\tok\n";

/// T-Pcut-6's committed lines. Issue #989 step P8a: a node over `rate` has
/// its list as a table at every text cap, so `c12band`'s and `c12htry2`'s
/// lines are those of the default cap.
/// Issue #989 step P9: `c12hdrop`'s kept node is pushed again raw, its
/// stage last.
const PC_BAND_WANT: &str = "\
full\tc12band\t''\tok\t24\t1\t6\td42682f3815f964d\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
full\tc12band\t''\tmax_samples 24\tok\n\
full\tc12band\t''\tmax_samples 23\tMetricSamples { cap: 23 }\n\
full\tc12band\t't2'\tok\t28\t1\t7\tab6bbb65b5b2a7b3\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
full\tc12band\t't2'\tmax_samples 28\tok\n\
full\tc12band\t't2'\tmax_samples 27\tMetricSamples { cap: 27 }\n\
full\tc12hdrop\t''\tok\t1443\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
full\tc12hdrop\t''\tmax_samples 1443\tok\n\
full\tc12hdrop\t''\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
full\tc12hdrop\t't2'\tok\t1443\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
full\tc12hdrop\t't2'\tmax_samples 1443\tok\n\
full\tc12hdrop\t't2'\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
full\tc12htry2\t''\tok\t1443\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
full\tc12htry2\t''\tmax_samples 1443\tok\n\
full\tc12htry2\t''\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
full\tc12htry2\t't2'\tok\t1443\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
full\tc12htry2\t't2'\tmax_samples 1443\tok\n\
full\tc12htry2\t't2'\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
cut\tc12band\t''\tok\t24\t1\t6\t3618ae8a47a76daa\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc12band\t''\tmax_samples 24\tok\n\
cut\tc12band\t''\tmax_samples 23\tMetricSamples { cap: 23 }\n\
cut\tc12band\t't2'\tok\t28\t1\t7\t4623a7d6ebab30db\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc12band\t't2'\tmax_samples 28\tok\n\
cut\tc12band\t't2'\tmax_samples 27\tMetricSamples { cap: 27 }\n\
cut\tc12hdrop\t''\tok\t1443\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
cut\tc12hdrop\t''\tmax_samples 1443\tok\n\
cut\tc12hdrop\t''\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
cut\tc12hdrop\t't2'\tok\t1443\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
cut\tc12hdrop\t't2'\tmax_samples 1443\tok\n\
cut\tc12hdrop\t't2'\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
cut\tc12htry2\t''\tok\t1443\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
cut\tc12htry2\t''\tmax_samples 1443\tok\n\
cut\tc12htry2\t''\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
cut\tc12htry2\t't2'\tok\t1443\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: Operator],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,pushed_aggregate\n\
cut\tc12htry2\t't2'\tmax_samples 1443\tok\n\
cut\tc12htry2\t't2'\tmax_samples 1442\tMetricSamples { cap: 1442 }\n\
";

/// T-Pcut-11's committed lines.
const PC_INSTANT_WANT: &str = "\
full\tc27\t''\tok\t1\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27\t't2'\tok\t1\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27or\t''\tok\t1\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27or\t't2'\tok\t1\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27miss\t''\tok\t1\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
full\tc27miss\t't2'\tok\t1\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
full\tc27j\t''\tok\t3\t1\t1\td9c3702489b671de\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
full\tc27j\t't2'\tok\t3\t1\t1\t74da62ce6c2a69ce\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
full\tc27ee\t''\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
full\tc27ee\t't2'\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
cut\tc27\t''\tok\t1\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27\t't2'\tok\t1\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27or\t''\tok\t1\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27or\t't2'\tok\t1\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27miss\t''\tok\t1\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
cut\tc27miss\t't2'\tok\t1\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
cut\tc27j\t''\tok\t3\t1\t1\td9c3702489b671de\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc27j\t't2'\tok\t3\t1\t1\t74da62ce6c2a69ce\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc27ee\t''\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
cut\tc27ee\t't2'\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
";

/// **T-Pcut-1**: on both databases and tenants, every case answers main's
/// in-process answer, bit for bit, at the plan's charge and statement
/// count; the one-point tail c12p5tail has no point, so it is charged
/// nothing and answers at a cap of 2 and of 1.
#[tokio::test(flavor = "multi_thread")]
async fn t_pcut_1_a_pushed_level_node_reports_its_built_point() {
    if skipping() {
        return;
    }
    let (cut, _, _) = PC_RECORD.get_or_init(|| pc_record(PcMode::Subject)).await;
    cc_compare(cut, PC_CUT_WANT, "T-Pcut-1");
}

/// **T-Pcut-6**: the statement-size band, both databases and tenants:
/// route, charge, statements, explain stages, and the sample cap at the
/// charge (answered) and one below (refused); answers main's in process.
#[tokio::test(flavor = "multi_thread")]
async fn t_pcut_6_the_text_band_takes_mains_next_route() {
    if skipping() {
        return;
    }
    let (_, band, _) = PC_RECORD.get_or_init(|| pc_record(PcMode::Subject)).await;
    cc_compare(band, PC_BAND_WANT, "T-Pcut-6");
}

/// **T-Pcut-11**: an instant on a lagging level keeps main pushed's answer,
/// charge, statements and stages; no node is declined for listing no
/// series.
#[tokio::test(flavor = "multi_thread")]
async fn t_pcut_11_an_instant_keeps_mains_answer() {
    if skipping() {
        return;
    }
    let (_, _, instant) = PC_RECORD.get_or_init(|| pc_record(PcMode::Subject)).await;
    cc_compare(instant, PC_INSTANT_WANT, "T-Pcut-11");
    assert!(
        !instant.contains("NoSeriesListed"),
        "T-Pcut-11: an instant node declined for listing no series"
    );
}

/// Prints the three sections' records in `Reference` mode, to commit as
/// the expected lines once the plan's declared changes are applied.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "prints the reference lines"]
async fn regenerate_p3cut_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (cut, band, instant) = pc_record(PcMode::Reference).await;
    println!("=== cut\n{cut}=== band\n{band}=== instant\n{instant}");
}

// ===== P3b: a level node over the text cap pushed with external tables ====
//
// Issue #989 step P3b (plan-P3b): C2's fixture plus `wl_total` (300
// series, one 200-character label `p`), a `late` database holding a series
// landed after the cache's pass and before the levels were built, and a
// `lag` database whose levels stop 48 minutes before the end. Each case
// runs at the default cap, at the length of its node's own statement
// (`len`: the node does not fit, its fallbacks do) and at the caps its test
// names, both tenants. The expected lines are the base's (b3a34008), in
// `golden/promql_compiler/p3b_answers.tsv`, written by
// `regenerate_p3b_lines` on that build and never from the run under test,
// but for 7b's text and settings, which step P5a's parentheses change, and
// for the cases whose aggregate over `rate` stands by itself, which step
// P8a sends with its series beside it at every cap: their charges,
// statements and stages were recorded again there, with every answer the
// base's but `late12`'s at cap 1 (T-P3b-2b). Step P7a: `12h` asks its read in
// as an operation, whose reason is `Operator`, and `FFg`'s text has its test
// inside `identity(…)`, ten bytes more.

/// The database a P3b case reads.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum P3Db {
    Main,
    Late,
    Lag,
}

impl P3Db {
    fn name(self) -> &'static str {
        match self {
            P3Db::Main => "c2",
            P3Db::Late => "late",
            P3Db::Lag => "lag",
        }
    }
}

/// The label cache a P3b case reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum P3Cache {
    /// Every series of the window listed.
    Warm,
    /// A cache that cannot list the window: each list from a lookup.
    Short,
}

/// A statement cap a P3b case runs at.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum P3Cap {
    /// The node statement's own escaped length at the default cap.
    Len,
    One,
    /// The node's statement without the other selectors' parts (try 2),
    /// as `len` pushes it: its escaped length.
    NoOthers,
    /// The float side's fallback with the histogram part, as `len` routes
    /// it: its escaped length, so the part is dropped and the list kept.
    HistDrop,
    /// A cap a tenant.
    Fixed([u64; 2]),
    /// The least node statement's escaped length at the default cap, as
    /// this run wrote it: every node of the request is one byte too long.
    /// Measured, since a lookup's text (its hour masks) changes length
    /// with the time of day.
    Under,
    /// [`P3Cap::Under`] plus one: the least node fits.
    Over,
}

impl P3Cap {
    fn label(self) -> &'static str {
        match self {
            P3Cap::Len => "len",
            P3Cap::One => "one",
            P3Cap::NoOthers => "noothers",
            P3Cap::HistDrop => "histdrop",
            P3Cap::Fixed(_) => "fixed",
            P3Cap::Under => "under",
            P3Cap::Over => "over",
        }
    }
}

/// What a case's run at a cap is compared with.
#[derive(Clone, Copy, PartialEq, Eq)]
enum P3Want {
    /// The base at `default`: the node is the base's in-cap push.
    Default,
    /// The base at the same cap.
    Same,
}

/// The sample caps a case runs at.
#[derive(Clone, Copy)]
enum P3Budgets {
    None,
    /// T-P3b-12's: `d`, `d − 1` (`d` the base's `default` charge) and,
    /// where it differs and is at least 2, `m`, `m − 1` (`m` its `len`
    /// charge), at `default` and at `len`.
    Rule,
    /// These, a tenant, at `default` and at each other cap.
    Listed([&'static [u64]; 2]),
}

struct P3Case {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    db: P3Db,
    cache: P3Cache,
    caps: Vec<(P3Cap, P3Want)>,
    budgets: P3Budgets,
    /// A text the node's statement holds, where the request pushes another.
    node: Option<&'static str>,
}

/// What one run gave.
#[derive(Clone, Default)]
struct P3Out {
    status: String,
    charge: u64,
    statements: usize,
    series: usize,
    digest: String,
    /// The explained run's stage names, a declined node's decline in
    /// brackets.
    stages: String,
    /// Each statement sent: `T` (an external table read), `L` (a level
    /// read) or `R`, its shape's digest, and its kept settings' digest.
    sent: Vec<String>,
    /// The explained run's stages: `(name, statement, note)`.
    explained: Vec<(String, String, String)>,
    /// An explain-only run's `undetermined` entries and statements.
    explain_only: Option<(Vec<String>, Vec<String>)>,
    /// What its statements were sent under.
    comment: String,
}

impl P3Out {
    /// Fills in the statements this run sent, from `log`.
    fn read_sent(&mut self, log: &CcLog) {
        let sent = log.sent(&self.comment);
        self.statements = sent.len();
        self.sent = sent
            .iter()
            .map(|sent| {
                let kind = if sent.query.contains("FROM ids_") {
                    'T'
                } else if sent.query.contains("t_end > ") {
                    'L'
                } else {
                    'R'
                };
                let shape = cc_shape(&sent.query);
                format!("{kind}{}/{}", &shape[..12], p3_hash(&sent.settings))
            })
            .collect();
        self.sent.sort();
    }
}

/// One record: the run's key and what it gave.
struct P3Line {
    db: &'static str,
    id: &'static str,
    cap: &'static str,
    org: &'static str,
    budget: Option<u64>,
    out: P3Out,
}

impl P3Line {
    fn key(&self) -> String {
        p3_key(self.db, self.id, self.cap, self.org, self.budget)
    }

    fn text(&self) -> String {
        let outcome = &self.out;
        match self.budget {
            Some(_) => format!("{}\t{}", self.key(), outcome.status),
            None => format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                self.key(),
                outcome.status,
                outcome.charge,
                outcome.statements,
                outcome.series,
                outcome.digest,
                outcome.stages,
                outcome.sent.join(",")
            ),
        }
    }
}

fn p3_key(db: &str, id: &str, cap: &str, org: &str, budget: Option<u64>) -> String {
    let budget_text = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("{db}\t{id}\t{cap}\t'{org}'\t{budget_text}")
}

/// The committed base lines, by key; each value the line's fields after
/// the key.
fn p3_golden() -> std::collections::BTreeMap<String, Vec<String>> {
    include_str!("golden/promql_compiler/p3b_answers.tsv")
        .lines()
        .filter(|l| !l.is_empty())
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            (
                fields[..5].join("\t"),
                fields[5..].iter().map(|s| s.to_string()).collect(),
            )
        })
        .collect()
}

/// P3b's cases (plan-P3b §3, §4).
fn p3_cases(end: i64) -> Vec<P3Case> {
    use P3Cap::{Fixed, HistDrop, Len, NoOthers, One, Over, Under};
    use P3Want::{Default, Same};
    let days = || cc_range(end, 48 * HOUR, 12 * MIN);
    let three = || cc_range(end, 72 * HOUR, 24 * MIN);
    let two_h = || cc_range(end, 2 * HOUR, MIN);
    let new_case = |id, query, params, cache, caps, budgets| P3Case {
        id,
        query,
        params,
        db: P3Db::Main,
        cache,
        caps,
        budgets,
        node: None,
    };
    let at = |db, case: P3Case| P3Case { db, ..case };
    let table = || vec![(Len, Default), (One, Same)];
    let declined = || vec![(Len, Same)];
    let matrix = || vec![(Len, Default)];
    use P3Budgets::{Listed, Rule};
    use P3Cache::{Short, Warm};
    let s12 = r#"sum by (i) (rate(m_total{job="x"}[12m]))"#;
    let j12 = r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#;
    let mut cases = vec![
        // T-P3b-1, T-P3b-2 and T-P3b-3; 12 and 12j are §3.2's S and FF.
        new_case("12", s12, days(), Warm, table(), Rule),
        new_case("12j", j12, days(), Warm, table(), Rule),
        new_case("14", s12, days(), Short, table(), P3Budgets::None),
        new_case(
            "13p",
            "sum by (p) (rate(wl_total[24m]))",
            three(),
            Warm,
            table(),
            P3Budgets::None,
        ),
        // T-P3b-2: P3b declines, as the base.
        new_case(
            "13b",
            "sum by (i) (rate(w_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "13w",
            "sum without (i) (rate(w_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "13q",
            "sum without (p) (rate(wl_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "15",
            "sum(rate(w_total[24m]))",
            three(),
            Short,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "27",
            r#"sum(rate(m_total{job="x"}[3h]))"#,
            cc_instant(end),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "11",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "7b",
            r#"max by (job) (g{job="x"})"#,
            cc_instant(end),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        new_case(
            "12h",
            r#"sum(rate(m_total{job="x"}[12m])) + count(last_over_time(h[12m]) unless vector(0))"#,
            days(),
            Warm,
            vec![(Len, Same), (NoOthers, Same)],
            P3Budgets::None,
        ),
        // T-P3b-12: §3.2's rows.
        new_case(
            "FH",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(h[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "HF",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "HH",
            "sum(rate(h[12m]) / rate(h[12m]))",
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "EF",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="x"}[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "FE",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="nope"}[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "EH",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(h[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "HE",
            r#"sum(rate(h[12m]) / rate(m_total{job="nope"}[12m]))"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "EE",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="nope"}[12m]))"#,
            days(),
            Warm,
            vec![(Fixed([4_000; 2]), Same)],
            P3Budgets::None,
        ),
        new_case(
            "FFg",
            r#"sum(rate(m_total{job="x"}[12m]) > rate(n_total{job="x"}[12m])) or vector(0)"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "FFw",
            j12,
            cc_range(end - 6 * HOUR, 24 * HOUR, 24 * MIN),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "Jon",
            r#"sum(rate(m_total{job="x"}[12m]) / on(i) rate(n_total{job="x"}[12m])) or vector(0)"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "FHs",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(h[12m]))"#,
            days(),
            Short,
            matrix(),
            Rule,
        ),
        new_case(
            "HFs",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            days(),
            Short,
            matrix(),
            Rule,
        ),
        new_case("FFs", j12, days(), Short, matrix(), Rule),
        new_case("Sh", "sum(rate(h[12m]))", days(), Warm, matrix(), Rule),
        new_case(
            "Sor",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        new_case(
            "Sx",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) * 2 > 0"#,
            days(),
            Warm,
            matrix(),
            Rule,
        ),
        // T-P3b-18: beside a raw node, and beside a routed, listed selector.
        P3Case {
            node: Some("t_end > "),
            ..new_case(
                "Sraw",
                r#"sum by (i) (rate(m_total{job="x"}[12m])) + on(i) sum by (i) (irate(n_total{job="x"}[5m]))"#,
                days(),
                Warm,
                matrix(),
                Rule,
            )
        },
        new_case(
            "Sout",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) + on(i) sum by (i) (rate(n_total{job="x"}[1m]))"#,
            days(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        // T-P3b-14: the float side's fallback drops the histogram part.
        new_case(
            "HFd",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            days(),
            Warm,
            vec![(Len, Default), (HistDrop, Same)],
            P3Budgets::None,
        ),
        // T-P3b-15: the match error.
        new_case(
            "12e",
            r#"sum(rate(m_total{job="x"}[12m]) / on(job) rate(n_total{job="x"}[12m]))"#,
            days(),
            Warm,
            matrix(),
            Listed([&[359, 360, 391, 392], &[419, 420, 451, 452]]),
        ),
        // T-P3b-19: two nodes, each with a list of its own; the second alone.
        new_case(
            "Sib",
            r#"sum by (i) (rate(m_total{job="x"}[24m])) or sum(rate(w_total[24m]))"#,
            three(),
            Short,
            vec![(Under, Same)],
            Listed([&[25, 26], &[29, 30]]),
        ),
        new_case(
            "SibW",
            "sum(rate(w_total[24m]))",
            three(),
            Short,
            vec![(Under, Same), (Over, Default)],
            P3Budgets::None,
        ),
    ];
    // T-P3b-2b: list against lookup, on `late`.
    for (id, query) in [("late12", s12), ("late12j", j12)] {
        cases.push(at(
            P3Db::Late,
            new_case(id, query, days(), Warm, table(), P3Budgets::None),
        ));
    }
    // T-P3b-13: the levels stop 48 minutes before the end.
    for (id, query) in [
        ("lag12", s12),
        ("lag12j", j12),
        (
            "lag12or",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
        ),
    ] {
        cases.push(at(
            P3Db::Lag,
            new_case(id, query, days(), Warm, matrix(), P3Budgets::None),
        ));
    }
    cases
}

/// `wl_total`: 300 series of `{job="wl", p="x…x<i>"}`, `p` 200 characters,
/// on C2's grid and in both tenants; returns the sample rows per tenant.
async fn p3_land_wl(fixture: &Fixture) -> [u64; 2] {
    let scrapes = 6 * HOUR / CC_SCRAPE;
    let fp = cc_fp("wl_total", 0).replace(", 0)", ", s)");
    let labels =
        r#"concat('{"job":"wl","p":"', repeat('x', 197), leftPad(toString(s), 3, '0'), '"}')"#;
    let (from, hours) = cc_hours(fixture.lo + CC_SCRAPE, fixture.hi);
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'wl_total', {fp}, \
                        toInt64({from}) + toInt64(h.number) * {HOUR} + 1000, {labels}, 0 \
                 FROM (SELECT number AS s FROM numbers(300)) AS w, numbers({hours}) AS h"
            ),
        )
        .await;
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'wl_total', {fp}, \
                        toInt64({}) + toInt64(n) * {CC_SCRAPE}, toFloat64(n * ({} + s % 3)) \
                 FROM (SELECT number AS s FROM numbers(300)) AS w, \
                      (SELECT number AS n FROM numbers(1, {scrapes})) AS k",
                fixture.lo,
                tenant_index + 1
            ),
        )
        .await;
    }
    [300 * scrapes as u64; 2]
}

/// `late`'s series `{i="z", job="x"}` of `m_total` and `n_total`, both
/// tenants, landed after the cache's pass.
async fn p3_land_late(fixture: &Fixture) {
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        let late = |metric| CcSeries {
            metric,
            index: 7,
            labels: r#"{"i":"z","job":"x"}"#.to_string(),
            value_type: 0,
            first: fixture.lo + CC_SCRAPE,
            last: fixture.hi,
        };
        let series = [late("m_total"), late("n_total")];
        cc_register(fixture, org, &series).await;
        for (entry, value) in series.iter().zip([
            ["toFloat64(n * 13)", "toFloat64(n * 17)"],
            ["toFloat64(n * 19)", "toFloat64(n * 23)"],
        ]) {
            cc_land_samples(
                fixture,
                org,
                std::slice::from_ref(entry),
                value[tenant_index],
                "1",
            )
            .await;
        }
    }
}

/// One database and its readers.
struct P3Fx {
    fixture: Fixture,
    slot: Arc<LevelSlot>,
    warm: Arc<LabelCache>,
    short: Arc<LabelCache>,
}

/// The databases the cases read, each built once per run of the binary:
/// `main`, `late` and `lag`, in that order, `None` where no case reads it.
async fn p3_databases(need: [bool; 3]) -> (i64, [Option<P3Fx>; 3]) {
    let end = cc_anchor(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
    )
    .await;
    let readers = |fixture: Fixture,
                   warm: Option<Arc<LabelCache>>,
                   short: Option<Arc<LabelCache>>| async move {
        let slot = cc_slot(&fixture).await;
        let warm = match warm {
            Some(w) => w,
            None => cc_cache(&fixture, 16 * 24 * HOUR).await,
        };
        let short = match short {
            Some(s) => s,
            None => cc_cache_at(&fixture, HOUR, end + MIN).await,
        };
        P3Fx {
            fixture,
            slot,
            warm,
            short,
        }
    };
    // Main: C2's data and `wl_total`.
    let main = async {
        if !need[0] {
            return None;
        }
        let main = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_main"), end).await;
        let rows = cc_land(&main).await;
        let wl = p3_land_wl(&main).await;
        cc_check_rows(&main, [rows[0] + wl[0], rows[1] + wl[1]]).await;
        cc_levels(&main).await;
        Some(readers(main, None, None).await)
    };
    // Late: `z` lands after the warm cache's pass, before the levels.
    let late = async {
        if !need[1] {
            return None;
        }
        let late = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_late"), end).await;
        let rows = cc_land(&late).await;
        cc_check_rows(&late, rows).await;
        let late_warm = cc_cache(&late, 16 * 24 * HOUR).await;
        p3_land_late(&late).await;
        cc_levels(&late).await;
        let late_short = cc_cache_at(&late, HOUR, end + MIN).await;
        Some(readers(late, Some(late_warm), Some(late_short)).await)
    };
    // Lag: the 60 s level, and the 720 s level built from it, stop 48
    // minutes before the end.
    let lag = async {
        if !need[2] {
            return None;
        }
        let lag = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_lag"), end).await;
        let rows = cc_land(&lag).await;
        cc_check_rows(&lag, rows).await;
        p4b_levels_to(&lag, end - 48 * MIN).await;
        assert_eq!(
            pc_newest_run(&lag, 60).await,
            [end - 48 * MIN; 2],
            "lag 60 s"
        );
        assert_eq!(
            pc_newest_run(&lag, 720).await,
            [end - 48 * MIN; 2],
            "lag 720 s"
        );
        Some(readers(lag, None, None).await)
    };
    let (main, late, lag) = tokio::join!(main, late, lag);
    (end, [main, late, lag])
}

/// The first 12 hex digits of `text`'s sha256.
fn p3_hash(text: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(text.as_bytes())
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// One run of `query` over `params` in `org` on `fx`, pushed, under the statement
/// cap `scap` and the sample cap `budget` when given; explained too when
/// `explain`.
#[allow(clippy::too_many_arguments)]
async fn p3_run(
    fx: &P3Fx,
    cache: &Arc<LabelCache>,
    query: &str,
    params: &MetricQueryParams,
    org: &str,
    scap: Option<u64>,
    budget: Option<u64>,
    explain: bool,
    end: i64,
) -> P3Out {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let fixture = &fx.fixture;
    let comment = format!(
        "{}{}",
        cc_prefix(fixture),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&fixture.db);
    if let Some(b) = budget {
        cfg.max_samples = b;
    }
    let engine = |comment: String| {
        let (cache, slot, db, cfg) = (
            Arc::clone(cache),
            Arc::clone(&fx.slot),
            fixture.db.clone(),
            cfg.clone(),
        );
        async move {
            let reader = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment);
            match scap {
                Some(c) => reader.with_statement_cap(c),
                None => reader,
            }
        }
    };
    let expr = parse(query).expect("parses");
    let tenant = cc_tenant(org);
    let answered = engine(comment.clone())
        .await
        .query_with_facts(&tenant, &expr, params)
        .await;
    let mut out = P3Out::default();
    match &answered {
        Ok((result, ann, facts)) => {
            let (variant, series) = cc_series(result, params);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(query, 10, 10)
            );
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.series = series.len();
            out.digest = p3_hash(&text);
        }
        Err(error) => {
            let error = cc_epochs(&format!("{error:?}"), end);
            out.status = match error.find("MetricSamples") {
                Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {}", p3_hash(&error)),
            };
            out.digest = "-".to_string();
        }
    }
    out.comment = comment.clone();
    out.stages = "-".to_string();
    if explain {
        let got = match engine(format!("{comment}_e"))
            .await
            .query_explained(&tenant, &expr, params)
            .await
        {
            Ok((_, _, e)) => Some(e),
            // A request that errors after its reads (the match error): its
            // stages from an explain-only run.
            Err(_) => engine(format!("{comment}_x"))
                .await
                .explain_only()
                .query_explain_only(&tenant, &expr, params, None, false)
                .await
                .ok()
                .map(|x| x.explain),
        };
        if let Some(listed) = got {
            out.stages = listed
                .stages
                .iter()
                .map(|statement| {
                    if statement.name == "pushed_aggregate"
                        && statement.sql.starts_with("declined: ")
                    {
                        format!("pushed_aggregate[{}]", statement.sql)
                    } else {
                        statement.name.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            out.explained = listed
                .stages
                .iter()
                .map(|statement| {
                    (
                        statement.name.to_string(),
                        statement.sql.clone(),
                        statement.note.clone().unwrap_or_default(),
                    )
                })
                .collect();
        }
    }
    out
}

/// `case` on an explain-only engine under the statement cap `cap`: its
/// `undetermined` entries and its statements.
async fn p3_explain_only(
    fx: &P3Fx,
    cache: &Arc<LabelCache>,
    case: &P3Case,
    org: &str,
    cap: u64,
) -> (Vec<String>, Vec<String>) {
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(&fx.fixture.db))
            .await
            .expect("connect"),
        Arc::clone(cache),
        engine_config(&fx.fixture.db),
    )
    .with_rollup_levels(Arc::clone(&fx.slot))
    .with_statement_cap(cap)
    .explain_only();
    let got = engine
        .query_explain_only(
            &cc_tenant(org),
            &parse(case.query).expect("parses"),
            &case.params,
            None,
            false,
        )
        .await
        .expect("explain-only");
    (
        got.explain.undetermined,
        got.statements.into_iter().map(|s| s.sql).collect(),
    )
}

/// The escaped length of `text`, as the dispatcher measures it.
fn p3_escaped(text: &str) -> u64 {
    text.replace('?', "??").len() as u64
}

/// The cap `cap` stands for in tenant `tenant_index`, from the explained runs at
/// `default` and at `len`.
fn p3_cap_of(
    case: &P3Case,
    cap: P3Cap,
    tenant_index: usize,
    default: &P3Out,
    len: Option<&P3Out>,
) -> u64 {
    // The one choice of which explained statements are the case's nodes:
    // a pushed node's statement, not a decline, holding `case.node` when
    // given; each as its escaped length.
    let nodes = |outcome: &P3Out| -> Vec<u64> {
        outcome
            .explained
            .iter()
            .filter(|(name, sql, note)| {
                (name == "pushed_aggregate" || name == "grouped_fetch")
                    && !sql.starts_with("declined")
                    && case.node.is_none_or(|holds| sql.contains(holds))
                    // Issue #989 step P9: a node pushed again raw is not the
                    // case's node.
                    && note != "native histograms in the query: pushed again raw"
            })
            .map(|(_, sql, _)| p3_escaped(sql))
            .collect()
    };
    let node = |o: &P3Out| nodes(o).into_iter().max();
    let least = |outcome: &P3Out| {
        nodes(outcome)
            .into_iter()
            .min()
            .unwrap_or_else(|| panic!("{}: no node at default", case.id))
    };
    match cap {
        P3Cap::Under => least(default),
        P3Cap::Over => least(default) + 1,
        P3Cap::One => 1,
        P3Cap::Fixed(caps) => caps[tenant_index],
        P3Cap::Len => node(default).unwrap_or_else(|| panic!("{}: no node at default", case.id)),
        P3Cap::NoOthers => len
            .and_then(node)
            .unwrap_or_else(|| panic!("{}: no node at len", case.id)),
        // The longer first form of the two fallbacks: it drops the other
        // side's histogram part, and both keep their lists.
        P3Cap::HistDrop => len
            .and_then(|outcome| {
                outcome
                    .explained
                    .iter()
                    .filter(|(n, _, _)| n == "rollup_piece")
                    .map(|(_, sql, _)| p3_escaped(sql))
                    .max()
            })
            .unwrap_or_else(|| panic!("{}: no float fallback at len", case.id)),
    }
}

/// The base's `default` and `len` charges of `case` in `org`, from the
/// committed lines.
fn p3_base_charges(
    golden: &std::collections::BTreeMap<String, Vec<String>>,
    case: &P3Case,
    org: &str,
) -> (u64, Option<u64>) {
    let charge = |cap: &str| {
        golden
            .get(&p3_key(case.db.name(), case.id, cap, org, None))
            .and_then(|f| f.get(1))
            .and_then(|c| c.parse().ok())
    };
    (
        charge("default").unwrap_or_else(|| panic!("{}: no base default line", case.id)),
        charge("len"),
    )
}

/// The sample caps of T-P3b-12's rule.
fn p3_rule(default_charge: u64, len_charge: Option<u64>) -> Vec<u64> {
    let mut caps = vec![default_charge, default_charge.saturating_sub(1)];
    if let Some(m) = len_charge.filter(|m| *m != default_charge && *m >= 2) {
        caps.extend([m, m - 1]);
    }
    caps.retain(|b| *b > 0);
    caps.sort_unstable();
    caps.dedup();
    caps
}

/// Every record of every case: a line a run, and a `bytes` line for each
/// computed cap. In `Reference` mode the rule's sample caps are the run's
/// own charges; in `Subject` mode the committed base's.
async fn p3_record(mode: PcMode) -> (Vec<P3Line>, Vec<String>) {
    // `P3B_ONLY`: a comma-separated list of case ids, to run a part.
    let only: Option<Vec<String>> = std::env::var("P3B_ONLY")
        .ok()
        .map(|s| s.split(',').map(str::to_string).collect());
    let chosen = |c: &P3Case| only.as_ref().is_none_or(|o| o.iter().any(|id| id == c.id));
    let need = [P3Db::Main, P3Db::Late, P3Db::Lag]
        .map(|db| p3_cases(0).iter().any(|c| c.db == db && chosen(c)));
    let (end, dbs) = p3_databases(need).await;
    let golden = (mode == PcMode::Subject).then(p3_golden);
    let mut lines: Vec<P3Line> = Vec::new();
    let mut caps = Vec::new();
    let mut cases = p3_cases(end);
    cases.retain(|case| chosen(case));
    let ran = cc_side_by_side(&cc_requests(&cases), async |(case, org)| {
        let (mut lines, mut caps) = (Vec::new(), Vec::new());
        let tenant_index = usize::from(!org.is_empty());
        let fx = match case.db {
            P3Db::Main => &dbs[0],
            P3Db::Late => &dbs[1],
            P3Db::Lag => &dbs[2],
        }
        .as_ref()
        .expect("the case's database is built");
        let cache = match case.cache {
            P3Cache::Warm => &fx.warm,
            P3Cache::Short => &fx.short,
        };
        let db = case.db.name();
        let run = |scap, budget, explain| {
            p3_run(
                fx,
                cache,
                case.query,
                &case.params,
                org,
                scap,
                budget,
                explain,
                end,
            )
        };
        let default = run(None, None, true).await;
        let mut len_run: Option<P3Out> = None;
        let mut at: Vec<(P3Cap, u64, P3Out)> = Vec::new();
        for (cap, _) in &case.caps {
            let cap_value = p3_cap_of(case, *cap, tenant_index, &default, len_run.as_ref());
            // `Under` and `Over` are measured on the run, so their
            // lengths are no base figure.
            if matches!(cap, P3Cap::Len | P3Cap::NoOthers | P3Cap::HistDrop) {
                caps.push(format!(
                    "{db}\t{}\t{}\t'{org}'\tbytes {cap_value}",
                    case.id,
                    cap.label()
                ));
            }
            let mut outcome = run(Some(cap_value), None, true).await;
            if case.id == "12j" && *cap == P3Cap::Len {
                outcome.explain_only = Some(p3_explain_only(fx, cache, case, org, cap_value).await);
            }
            if *cap == P3Cap::Len {
                len_run = Some(outcome.clone());
            }
            at.push((*cap, cap_value, outcome));
        }
        let budgets: Vec<u64> = match case.budgets {
            P3Budgets::None => Vec::new(),
            P3Budgets::Listed(b) => b[tenant_index].to_vec(),
            P3Budgets::Rule => match &golden {
                Some(g) => {
                    let (default_charge, len_charge) = p3_base_charges(g, case, org);
                    p3_rule(default_charge, len_charge)
                }
                None => p3_rule(
                    default.charge,
                    at.iter()
                        .find(|(c, _, _)| *c == P3Cap::Len)
                        .map(|(_, _, o)| o.charge),
                ),
            },
        };
        for budget in &budgets {
            let outcome = run(None, Some(*budget), false).await;
            lines.push(P3Line {
                db,
                id: case.id,
                cap: "default",
                org,
                budget: Some(*budget),
                out: outcome,
            });
        }
        lines.push(P3Line {
            db,
            id: case.id,
            cap: "default",
            org,
            budget: None,
            out: default,
        });
        for (cap, cap_value, outcome) in at {
            for budget in &budgets {
                let outcome = run(Some(cap_value), Some(*budget), false).await;
                lines.push(P3Line {
                    db,
                    id: case.id,
                    cap: cap.label(),
                    org,
                    budget: Some(*budget),
                    out: outcome,
                });
            }
            lines.push(P3Line {
                db,
                id: case.id,
                cap: cap.label(),
                org,
                budget: None,
                out: outcome,
            });
        }
        (lines, caps)
    })
    .await;
    for (ran_lines, ran_caps) in ran {
        lines.extend(ran_lines);
        caps.extend(ran_caps);
    }
    for (db, fx) in [P3Db::Main, P3Db::Late, P3Db::Lag].iter().zip(&dbs) {
        let Some(fx) = fx else { continue };
        let log = cc_log(&fx.fixture, &cc_prefix(&fx.fixture)).await;
        for line in lines.iter_mut().filter(|line| line.db == db.name()) {
            line.out.read_sent(&log);
        }
    }
    for fx in dbs.iter().flatten() {
        drop_database(&fx.fixture.bootstrap, &fx.fixture.db).await;
    }
    (lines, caps)
}

static P3_RECORD: tokio::sync::OnceCell<(Vec<P3Line>, Vec<String>)> =
    tokio::sync::OnceCell::const_new();

async fn p3_subject() -> &'static (Vec<P3Line>, Vec<String>) {
    P3_RECORD.get_or_init(|| p3_record(PcMode::Subject)).await
}

/// Each case's runs at `default` and at the caps `sel` names for it,
/// compared with the committed base lines by what its case declares: at a
/// cap read as `Default`, each field but the sent statements equals the
/// base's `default` line (budget runs: the status); at a `Same` cap and at
/// `default`, every field equals the base's line at that cap. Every cap
/// read as `Default` equals the base's node length.
fn p3_check(sel: &[(&str, &[&str])], what: &str) {
    let named = |id: &str, cap: &str| {
        sel.iter()
            .any(|(i, caps)| *i == id && (cap == "default" || caps.contains(&cap)))
    };
    let (lines, caps) = P3_RECORD.get().expect("recorded");
    let golden = p3_golden();
    let end = 0;
    let cases = p3_cases(end);
    let mut failures = Vec::new();
    let mut seen = 0;
    for line in lines.iter().filter(|l| named(l.id, l.cap)) {
        let case = cases.iter().find(|c| c.id == line.id).expect("a case");
        let want = case
            .caps
            .iter()
            .find(|(c, _)| c.label() == line.cap)
            .map_or(P3Want::Same, |(_, w)| *w);
        let base_cap = match want {
            P3Want::Default => "default",
            P3Want::Same => line.cap,
        };
        seen += 1;
        let key = p3_key(line.db, line.id, base_cap, line.org, line.budget);
        let Some(base) = golden.get(&key) else {
            failures.push(format!("{}: no base line {key}", line.key()));
            continue;
        };
        let got = line.text();
        let got: Vec<&str> = got.split('\t').skip(5).collect();
        let compared = if line.budget.is_some() {
            1
        } else if want == P3Want::Default {
            6
        } else {
            7
        };
        let base: Vec<&str> = base.iter().map(String::as_str).take(compared).collect();
        if got[..compared.min(got.len())] != base[..] {
            failures.push(format!(
                "{}:\n  got  {:?}\n  want {:?} (base {base_cap})",
                line.key(),
                &got[..compared.min(got.len())],
                base
            ));
        }
    }
    // A cap read as `Default` is the base's node length. A cap kept at
    // `Same` only has to be over the node, and a lookup's or a raw read's
    // text varies by a few bytes with the clock, so its length is not
    // compared.
    let at_default = |id: &str, cap: &str| {
        cases.iter().any(|case| {
            case.id == id
                && case
                    .caps
                    .iter()
                    .any(|(k, w)| k.label() == cap && *w == P3Want::Default)
        })
    };
    for cap in caps.iter().filter(|c| {
        let fields: Vec<&str> = c.split('\t').collect();
        named(fields[1], fields[2]) && at_default(fields[1], fields[2])
    }) {
        let key: String = cap.rsplitn(2, '\t').last().unwrap_or("").to_string();
        let want = include_str!("golden/promql_compiler/p3b_answers.tsv")
            .lines()
            .find(|l| l.starts_with(&format!("{key}\tbytes ")));
        if want != Some(cap.as_str()) {
            failures.push(format!("cap {cap}: base {want:?}"));
        }
    }
    if seen == 0 {
        failures.push("no run compared".to_string());
    }
    assert!(failures.is_empty(), "{what}:\n{}", failures.join("\n"));
}

/// Whether `id` is left out of this run by `P3B_ONLY`.
fn p3_left_out(id: &str) -> bool {
    std::env::var("P3B_ONLY").is_ok_and(|o| !o.split(',').any(|x| x == id))
}

/// The record of `id` at `cap` in `org` (no sample cap).
fn p3_line<'a>(lines: &'a [P3Line], id: &str, cap: &str, org: &str) -> &'a P3Out {
    &lines
        .iter()
        .find(|l| l.id == id && l.cap == cap && l.org == org && l.budget.is_none())
        .unwrap_or_else(|| panic!("no record {id} {cap} '{org}'"))
        .out
}

/// The status of `id` at `cap` in `org` under the sample cap `budget`.
fn p3_budget<'a>(lines: &'a [P3Line], id: &str, cap: &str, org: &str, budget: u64) -> &'a str {
    &lines
        .iter()
        .find(|l| l.id == id && l.cap == cap && l.org == org && l.budget == Some(budget))
        .unwrap_or_else(|| panic!("no record {id} {cap} '{org}' max_samples {budget}"))
        .out
        .status
}

/// Whether an explained run declined a node for its text's length.
fn p3_too_large(outcome: &P3Out) -> bool {
    outcome
        .explained
        .iter()
        .any(|(_, sql, _)| sql == "declined: StatementTooLarge")
}

/// The pushed statements and notes of an explained run.
fn p3_pushed(outcome: &P3Out) -> Vec<(&str, &str)> {
    outcome
        .explained
        .iter()
        .filter(|(n, sql, _)| n == "pushed_aggregate" && !sql.starts_with("declined"))
        .map(|(_, sql, note)| (sql.as_str(), note.as_str()))
        .collect()
}

/// **T-P3b-1**: 12, 12j, 14 and 13p at `len`: the push at the default cap
/// (answers, charge, statements, stages), its node with its lists as
/// tables, no decline, and the note naming each table with its rows;
/// explain-only's `undetermined` holds the node's entry and no
/// selector's.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_1_a_listed_node_over_the_cap_is_pushed_with_tables() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(
        &[
            ("12", &["len"]),
            ("12j", &["len"]),
            ("14", &["len"]),
            ("13p", &["len"]),
        ],
        "T-P3b-1",
    );
    let mut failures = Vec::new();
    let one_list = "the series are sent beside the statement as an external table";
    let each_list = "P3b: the series lists are sent beside the statement as external tables";
    for (id, wording, rows) in [
        ("12", one_list, ["ids_lhs (6 rows)", "ids_lhs (7 rows)"]),
        ("14", one_list, ["ids_lhs (6 rows)", "ids_lhs (7 rows)"]),
        (
            "12j",
            each_list,
            [
                "ids_lhs (6 rows), ids_rhs (6 rows)",
                "ids_lhs (7 rows), ids_rhs (7 rows)",
            ],
        ),
        ("13p", one_list, ["ids_lhs (300 rows)"; 2]),
    ] {
        if p3_left_out(id) {
            continue;
        }
        for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
            let outcome = p3_line(lines, id, "len", org);
            let pushed = p3_pushed(outcome);
            let note = format!("{wording}: {}", rows[tenant_index]);
            if outcome.stages.contains("declined") || pushed.len() != 1 {
                failures.push(format!("{id} '{org}': stages {}", outcome.stages));
            } else if !pushed[0].0.contains("FROM ids_lhs") || pushed[0].1 != note {
                failures.push(format!("{id} '{org}': note {:?}", pushed[0].1));
            }
        }
    }
    // Explain-only, 12j at `len`.
    for org in CC_TENANTS.iter().filter(|_| !p3_left_out("12j")) {
        let outcome = p3_line(lines, "12j", "len", org);
        let (undetermined, sent) = outcome
            .explain_only
            .as_ref()
            .expect("12j's explain-only run");
        let nodes = undetermined
            .iter()
            .filter(|e| e.starts_with("node "))
            .count();
        let selectors = undetermined
            .iter()
            .filter(|e| e.starts_with("selector "))
            .count();
        let tabled = sent.iter().filter(|s| s.contains("FROM ids_lhs")).count();
        if nodes != 1 || selectors != 0 || tabled != 1 {
            failures.push(format!(
                "12j '{org}' explain-only: undetermined {undetermined:?}, {tabled} table statements"
            ));
        }
    }
    assert!(failures.is_empty(), "T-P3b-1:\n{}", failures.join("\n"));
}

/// **T-P3b-2**: at cap 1, or at `len`, a node with two sides, a raw one and
/// an instant one over no function keep the base's decline, charges and
/// answers; an aggregate over `rate` is sent with its series beside it,
/// whatever finds them and whatever its grouping.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_2_every_other_node_keeps_its_decline() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(
        &[
            ("12", &["one"]),
            ("12j", &["one"]),
            ("14", &["one"]),
            ("13p", &["one"]),
            ("13b", &["len"]),
            ("13w", &["len"]),
            ("13q", &["len"]),
            ("15", &["len"]),
            ("27", &["len"]),
            ("11", &["len"]),
            ("7b", &["len"]),
            ("12h", &["len", "noothers"]),
        ],
        "T-P3b-2",
    );
    let mut failures = Vec::new();
    for (id, cap, declined) in [
        ("12", "one", false),
        ("12j", "one", true),
        ("14", "one", false),
        ("13p", "one", false),
        ("13b", "len", false),
        ("13w", "len", false),
        ("13q", "len", false),
        ("15", "len", false),
        ("27", "len", false),
        ("11", "len", true),
        ("7b", "len", true),
        ("12h", "noothers", false),
    ] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let outcome = p3_line(lines, id, cap, org);
            let tabled = outcome.sent.iter().any(|sent| sent.starts_with('T'));
            if p3_too_large(outcome) != declined || tabled == declined {
                failures.push(format!("{id} {cap} '{org}': {}", outcome.stages));
            }
        }
    }
    assert!(failures.is_empty(), "T-P3b-2:\n{}", failures.join("\n"));
}

/// **T-P3b-2b**: on `late`, a list answers without the series landed after
/// the cache's pass and a lookup with it: at `len` the table push is the
/// base's in-cap list; at cap 1 a node with two sides is the base's lookup,
/// and an aggregate over `rate` keeps its list.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_2b_a_table_holds_the_list_not_the_lookup() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(
        &[("late12", &["len", "one"]), ("late12j", &["len", "one"])],
        "T-P3b-2b",
    );
    let mut failures = Vec::new();
    for (id, looked_up) in [("late12", false), ("late12j", true)] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let (len, one) = (
                p3_line(lines, id, "len", org),
                p3_line(lines, id, "one", org),
            );
            if (len.digest != one.digest) != looked_up || p3_too_large(one) != looked_up {
                failures.push(format!(
                    "{id} '{org}': len {} one {}",
                    len.digest, one.digest
                ));
            }
        }
    }
    assert!(failures.is_empty(), "T-P3b-2b:\n{}", failures.join("\n"));
}

/// **T-P3b-3**: the refusal moves with the charge: 12 `''` at `len` is
/// refused at 23 and answered at 24; 12j `t2` at 31 and 32.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_3_a_table_push_is_charged_as_the_in_cap_push() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    let got = [
        p3_budget(lines, "12", "len", "", 23),
        p3_budget(lines, "12", "len", "", 24),
        p3_budget(lines, "12j", "len", "t2", 31),
        p3_budget(lines, "12j", "len", "t2", 32),
    ];
    assert_eq!(
        got,
        [
            "MetricSamples { cap: 23 }",
            "ok",
            "MetricSamples { cap: 31 }",
            "ok"
        ],
        "T-P3b-3"
    );
}

/// **T-P3b-12**: §3.2's rows at `len` are the push at the default cap in both
/// tenants (status, charge, statements, stages, answers) and refused
/// where it is at each budget; EE declines at staging at a cap of 4,000.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_12_each_side_kind_is_its_in_cap_push() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    let len: &[&str] = &["len"];
    let mut sel: Vec<(&str, &[&str])> = [
        "12j", "FH", "HF", "HH", "EF", "FE", "EH", "HE", "FFg", "FFw", "Jon", "FHs", "HFs", "FFs",
        "12", "Sh", "Sor", "Sx", "Sraw",
    ]
    .into_iter()
    .map(|id| (id, len))
    .collect();
    sel.push(("EE", &["fixed"]));
    p3_check(&sel, "T-P3b-12");
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let outcome = p3_line(lines, "EE", "fixed", org);
        let stages = "pushed_aggregate[declined: NoSeriesListed],rollup_piece,rollup_piece";
        if (outcome.charge, outcome.statements) != (0, 2)
            || !outcome.stages.contains(stages)
            || outcome.series != 0
        {
            failures.push(format!(
                "EE '{org}': {}/{} {}",
                outcome.charge, outcome.statements, outcome.stages
            ));
        }
    }
    assert!(failures.is_empty(), "T-P3b-12:\n{}", failures.join("\n"));
}

/// **T-P3b-13**: with the levels 48 minutes behind, the table pushes
/// answer as the pushes at the default cap: no point after the built point,
/// `or vector(0)` included.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_13_a_table_push_is_cut_at_the_built_point() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(
        &[
            ("lag12", &["len"]),
            ("lag12j", &["len"]),
            ("lag12or", &["len"]),
        ],
        "T-P3b-13",
    );
    for id in ["lag12", "lag12j", "lag12or"] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let outcome = p3_line(lines, id, "len", org);
            assert!(
                outcome.sent.iter().any(|s| s.starts_with('T')),
                "T-P3b-13: {id} '{org}' sent no table statement: {:?}",
                outcome.sent
            );
        }
    }
}

/// **T-P3b-14**: where the float side's fallback keeps its list but drops
/// the histogram part, the node declines, as the base.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_14_a_fallback_in_a_later_form_keeps_the_decline() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(&[("HFd", &["histdrop"])], "T-P3b-14");
    for org in CC_TENANTS {
        let outcome = p3_line(lines, "HFd", "histdrop", org);
        assert!(
            p3_too_large(outcome) && !outcome.sent.iter().any(|s| s.starts_with('T')),
            "T-P3b-14 '{org}': {} {:?}",
            outcome.stages,
            outcome.sent
        );
        // Both fallbacks keep their lists: no routed read by a lookup.
        let lookups = outcome
            .explained
            .iter()
            .filter(|(n, sql, _)| n == "rollup_piece" && sql.contains("GLOBAL IN ("))
            .count();
        assert_eq!(lookups, 0, "T-P3b-14 '{org}': a fallback took its lookup");
    }
}

/// **T-P3b-15**: the match error at `len`: the table node, then its two
/// reads; refused for samples up to the band's top, the evaluator's error
/// above it.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_15_the_match_error_follows_the_in_cap_node() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(&[("12e", &["len"])], "T-P3b-15");
    let mut failures = Vec::new();
    for (org, band) in [("", [359u64, 360, 391, 392]), ("t2", [419, 420, 451, 452])] {
        let outcome = p3_line(lines, "12e", "len", org);
        if outcome.statements != 3 || !outcome.status.starts_with("err ") {
            failures.push(format!(
                "12e '{org}': {} {}",
                outcome.status, outcome.statements
            ));
        }
        for budget in &band[..3] {
            let status = p3_budget(lines, "12e", "len", org, *budget);
            if status != format!("MetricSamples {{ cap: {budget} }}") {
                failures.push(format!("12e '{org}' at {budget}: {status}"));
            }
        }
        if p3_budget(lines, "12e", "len", org, band[3]) != outcome.status {
            failures.push(format!("12e '{org}' at {}: not the match error", band[3]));
        }
    }
    assert!(failures.is_empty(), "T-P3b-15:\n{}", failures.join("\n"));
}

/// **T-P3b-18**: a level node beside a raw node, and beside a routed, listed
/// selector: each node is one statement with its own series beside it, at
/// `len` as at the default cap.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_18_a_node_beside_another_selector() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(&[("Sraw", &["len"]), ("Sout", &["len"])], "T-P3b-18");
    let mut failures = Vec::new();
    for id in ["Sraw", "Sout"] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let outcome = p3_line(lines, id, "len", org);
            let tabled = outcome.sent.iter().filter(|sent| sent.starts_with('T'));
            if tabled.count() != 2 || outcome.sent.len() != 2 {
                failures.push(format!("{id} '{org}': {:?}", outcome.sent));
            }
        }
    }
    assert!(failures.is_empty(), "T-P3b-18:\n{}", failures.join("\n"));
}

/// **T-P3b-19**: two nodes the cache cannot list, at a cap under both: each
/// looks its series up once and is sent with them beside it (26 / 30
/// charged, four statements); refused one below; the second alone is as at
/// the default cap.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_19_each_node_takes_its_own_route() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(
        &[("Sib", &["under"]), ("SibW", &["under", "over"])],
        "T-P3b-19",
    );
    let mut failures = Vec::new();
    for (org, charge) in [("", 26u64), ("t2", 30)] {
        let outcome = p3_line(lines, "Sib", "under", org);
        let sent_as = |kind: char| {
            let of_kind = outcome.sent.iter().filter(|sent| sent.starts_with(kind));
            of_kind.count()
        };
        if (outcome.status.as_str(), outcome.charge) != ("ok", charge)
            || (sent_as('R'), sent_as('T'), outcome.statements) != (2, 2, 4)
            || outcome.stages.contains("declined")
        {
            failures.push(format!(
                "Sib '{org}': {} {} stages {} sent {:?}",
                outcome.status, outcome.charge, outcome.stages, outcome.sent
            ));
        }
        let (below, at) = (
            p3_budget(lines, "Sib", "under", org, charge - 1),
            p3_budget(lines, "Sib", "under", org, charge),
        );
        if below != format!("MetricSamples {{ cap: {} }}", charge - 1) || at != "ok" {
            failures.push(format!("Sib '{org}': {below} below, {at} at the charge"));
        }
    }
    assert!(failures.is_empty(), "T-P3b-19:\n{}", failures.join("\n"));
}

/// Writes the base's P3b lines to `P3B_LINES_OUT` (run on the base build).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the base's lines"]
async fn regenerate_p3b_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (lines, caps) = p3_record(PcMode::Reference).await;
    let mut out: Vec<String> = lines.iter().map(P3Line::text).collect();
    out.extend(caps);
    let text = out.join("\n") + "\n";
    match std::env::var("P3B_LINES_OUT") {
        Ok(path) => std::fs::write(path, text).expect("write the lines"),
        Err(_) => print!("{text}"),
    }
}

// ===== P4e: the push flag removed ==========================================

/// **T-P4e-8**: the default engine pushes: `sum(rate(m_total{job="x"}[5m]))`
/// over 1 h at 60 s is one pushed statement charging 1 in both tenants, its
/// one run of points, refused at `max_samples` 0 and answered at 1.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4e_8_the_default_engine_pushes() {
    if skipping() {
        return;
    }
    let end = cc_full_anchor().await;
    let fixture = CC_FULL.lease("p4e_", end).await;
    let slot = cc_slot(&fixture).await;
    let cache = cc_cache(&fixture, 16 * 24 * HOUR).await;
    let expr = parse(r#"sum(rate(m_total{job="x"}[5m]))"#).expect("parses");
    let params = cc_range(end, HOUR, MIN);
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let tenant = cc_tenant(org);
        for (cap, answers) in [(None, true), (Some(0u64), false), (Some(1), true)] {
            let mut cfg = engine_config(&fixture.db);
            if let Some(c) = cap {
                cfg.max_samples = c;
            }
            let engine = MetricsEngine::new(
                ChClient::new(shard1_config(&fixture.db))
                    .await
                    .expect("connect"),
                Arc::clone(&cache),
                cfg,
            )
            .with_rollup_levels(Arc::clone(&slot));
            let got = engine.query_explained(&tenant, &expr, &params).await;
            match (&got, answers) {
                (Ok((_, _, explain)), true) => {
                    let pushed = explain
                        .stages
                        .iter()
                        .filter(|s| s.name == "pushed_aggregate" && !s.sql.starts_with("declined"))
                        .count();
                    if pushed != 1 {
                        failures.push(format!("'{org}' {cap:?}: {pushed} pushed statements"));
                    }
                }
                (Err(e), false) => {
                    if !format!("{e:?}").contains("MetricSamples { cap: 0 }") {
                        failures.push(format!("'{org}' {cap:?}: {e:?}"));
                    }
                }
                _ => failures.push(format!("'{org}' {cap:?}: {:?}", got.as_ref().err())),
            }
        }
        let (_, _, facts) = MetricsEngine::new(
            ChClient::new(shard1_config(&fixture.db))
                .await
                .expect("connect"),
            Arc::clone(&cache),
            engine_config(&fixture.db),
        )
        .with_rollup_levels(Arc::clone(&slot))
        .query_with_facts(&tenant, &expr, &params)
        .await
        .expect("the default answers");
        if facts.charged_samples != 1 {
            failures.push(format!("'{org}': charge {}", facts.charged_samples));
        }
    }
    CC_FULL.release(&fixture).await;
    assert!(failures.is_empty(), "T-P4e-8:\n{}", failures.join("\n"));
}

/// Issue #989 step 8 (T8-C): C2 case 11,
/// `sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))` over 2 h
/// at 60 s, at the fixed statement cap `T8C_CAP`, in both tenants: the
/// answer equals the default cap's, bit for bit; the charge, whether the
/// node is sent, and whether `max_samples = T8C_BUDGET` answers are
/// `T8C_WANT`'s.
const T8C_CAP: u64 = 12_500;
const T8C_BUDGET: u64 = 122;
/// `(tenant, charge at the cap, the node sent, answered at the budget)`.
/// Issue #989 step 8: the node is sent and charged as the node; at commit 1
/// the cap declined it (charges 6,240 and 7,280, refused at the budget).
const T8C_WANT: [(&str, u64, bool, bool); 2] = [("", 122, true, true), ("t2", 122, true, true)];

#[tokio::test(flavor = "multi_thread")]
async fn t8_c_case_11_at_a_fixed_cap() {
    if skipping() {
        return;
    }
    let end = cc_full_anchor().await;
    let fixture = CC_FULL.lease("t8c_", end).await;
    let slot = cc_slot(&fixture).await;
    let cache = cc_cache(&fixture, 16 * 24 * HOUR).await;
    let expr =
        parse(r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#).expect("parses");
    let params = cc_range(end, 2 * HOUR, MIN);
    let engine = |cap: Option<u64>, budget: Option<u64>| {
        let (cache, slot, db) = (Arc::clone(&cache), Arc::clone(&slot), fixture.db.clone());
        async move {
            let mut cfg = engine_config(&db);
            if let Some(b) = budget {
                cfg.max_samples = b;
            }
            let reader = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot);
            match cap {
                Some(c) => reader.with_statement_cap(c),
                None => reader,
            }
        }
    };
    let mut failures = Vec::new();
    for (org, charge, sent, answered) in T8C_WANT {
        let tenant = cc_tenant(org);
        let (base, _, base_facts) = engine(None, None)
            .await
            .query_with_facts(&tenant, &expr, &params)
            .await
            .expect("the default cap answers");
        let want = cc_series(&base, &params);
        if base_facts.charged_samples != 122 {
            failures.push(format!(
                "'{org}' default cap: charge {}",
                base_facts.charged_samples
            ));
        }
        let (result, _, facts) = engine(Some(T8C_CAP), None)
            .await
            .query_with_facts(&tenant, &expr, &params)
            .await
            .expect("the cap answers");
        if cc_series(&result, &params) != want {
            failures.push(format!(
                "'{org}' cap: the answer differs from the default cap's"
            ));
        }
        if facts.charged_samples != charge {
            failures.push(format!(
                "'{org}' cap: charge {}, want {charge}",
                facts.charged_samples
            ));
        }
        let (_, _, explain) = engine(Some(T8C_CAP), None)
            .await
            .query_explained(&tenant, &expr, &params)
            .await
            .expect("the cap answers");
        let pushed = explain
            .stages
            .iter()
            .any(|s| s.name == "pushed_aggregate" && !s.sql.starts_with("declined"));
        if pushed != sent {
            failures.push(format!("'{org}' cap: node sent {pushed}, want {sent}"));
        }
        let budget = engine(Some(T8C_CAP), Some(T8C_BUDGET))
            .await
            .query_with_facts(&tenant, &expr, &params)
            .await;
        match (&budget, answered) {
            (Ok((r, _, _)), true) if cc_series(r, &params) == want => {}
            (Err(e), false) if format!("{e:?}").contains("MetricSamples { cap: 122 }") => {}
            _ => failures.push(format!(
                "'{org}' cap, max_samples {T8C_BUDGET}: {:?}, want answered {answered}",
                budget.as_ref().err()
            )),
        }
    }
    CC_FULL.release(&fixture).await;
    assert!(failures.is_empty(), "T8-C:\n{}", failures.join("\n"));
}

// ----------------------------------------------------------------- P4c
//
// Issue #989 step P4c (plan-P4c): a range join whose sides are all listed
// level sides is not counted, and is pushed when its statement fits. Two
// databases with C2's data and the wide fixture (4,000 series of
// `w904_total`, ten labels each, 60 s) beside it: `wide`, levels built to
// the end; `lag`, its 60 s level built to 48 minutes before the end. Each
// case runs in both tenants; its record line is `db case tenant budget
// status charge statements series digest stages lag rows bytes`: the
// digest is the first 16 hex digits of the sha256 of the answer, `lag` each
// statement's `max_replica_delay_for_distributed_queries` (`-` where it is
// not sent), sorted, and `rows`/`bytes` the request's `read_rows` and
// `read_bytes` summed from `query_log`. The expected lines are main's, in
// `golden/promql_compiler/p4c_answers.tsv`, written by
// `regenerate_p4c_lines` on the tests-first commit's build, whose count and
// `cannot_fit` are main's, and never from the run under test.

/// The database a P4c case reads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum P4Db {
    Wide,
    Lag,
}

/// The label cache a P4c case reads: the 16-day one, or one over `hours`
/// whose one pass is taken as if a minute after the anchor.
#[derive(Clone, Copy, PartialEq, Eq)]
enum P4Cache {
    Warm,
    Over(i64),
}

struct P4Case {
    id: &'static str,
    query: &'static str,
    db: P4Db,
    cache: P4Cache,
    instant: bool,
    /// The sample caps it runs at besides none.
    budgets: &'static [u64],
}

/// What one run gave.
#[derive(Default)]
struct P4Out {
    status: String,
    charge: u64,
    statements: usize,
    series: usize,
    digest: String,
    stages: String,
    /// Each statement's lag setting, sorted.
    lag: Vec<String>,
    /// Each statement's kept settings (`CC_SETTINGS`), in sent order.
    settings: Vec<String>,
    /// The explained run's `series_resolution` stages, `cache N` for one
    /// the label cache answered with N series and `lookup` for one that
    /// names a lookup statement or says one is made inside a statement.
    resolution: Vec<String>,
    /// The request's `read_rows` and `read_bytes`, summed over its
    /// statements.
    rows: u64,
    bytes: u64,
    /// What its statements were sent under.
    comment: String,
}

impl P4Out {
    /// Fills in the statements this run sent, from `log`.
    fn read_sent(&mut self, log: &CcLog) {
        let sent = log.sent(&self.comment);
        self.statements = sent.len();
        self.settings = sent.iter().map(|sent| sent.settings.clone()).collect();
        self.lag = self
            .settings
            .iter()
            .map(|settings| {
                settings
                    .split(',')
                    .find_map(|kv| kv.strip_prefix("max_replica_delay_for_distributed_queries="))
                    .unwrap_or("-")
                    .to_string()
            })
            .collect();
        self.lag.sort();
        self.rows = sent.iter().map(|sent| sent.read_rows).sum();
        self.bytes = sent.iter().map(|sent| sent.read_bytes).sum();
    }
}

const P4_RANGE_MIN: i64 = 345;

/// P4c's cases (plan-P4c §3.1, §3.3, §3.5).
fn p4_cases() -> Vec<P4Case> {
    use P4Cache::{Over, Warm};
    use P4Db::{Lag, Wide};
    let new_case = |id, query, db, cache, instant, budgets| P4Case {
        id,
        query,
        db,
        cache,
        instant,
        budgets,
    };
    vec![
        new_case("jw", P4_JW, Wide, Warm, false, &[348, 347]),
        new_case(
            "jwb",
            "sum by (k1) (rate(w904_total[5m]) / rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case(
            "jwm",
            "sum(rate(w904_total[5m]) / on(instance) rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case(
            "jwgt",
            "sum(rate(w904_total[5m]) > rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case("jwor", P4_JWOR, Wide, Warm, false, &[]),
        new_case(
            "jwh",
            "sum(rate(w904_total[5m]) / rate(h[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case(
            "jwhs",
            "sum(rate(w904_total[5m]) / rate(w904_total[5m])) + count(last_over_time(h[5m]) unless vector(0))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case(
            "jwmix",
            "sum(rate(w904_total[5m]) / irate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case("jll", P4_JLL, Wide, Warm, false, &[348, 347]),
        new_case("jlk", P4_JLL, Wide, Over(10), false, &[]),
        new_case("jkk", P4_JLL, Wide, Over(1), false, &[]),
        new_case(
            "jlr",
            "sum(rate(w904_total[3h]) / irate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        new_case("jw", P4_JW, Lag, Warm, false, &[300, 299]),
        new_case("jwor", P4_JWOR, Lag, Warm, false, &[300, 299]),
        new_case("ilk", P4_JLL, Lag, Over(4), true, &[]),
    ]
}

const P4_JW: &str = "sum(rate(w904_total[5m]) / rate(w904_total[5m]))";
const P4_JWOR: &str = "sum(rate(w904_total[5m]) / rate(w904_total[5m])) or vector(0)";
const P4_JLL: &str = "sum(rate(w904_total[3h]) / rate(w904_total[6h]))";

/// The two databases, built once per run of the binary.
struct P4Dbs {
    end: i64,
    wide: Fixture,
    lag: Fixture,
}

/// One database, `db`: C2's data and the wide fixture, its sample rows
/// checked.
async fn p4_land(db: &str, end: i64) -> Fixture {
    let fixture = cc_database(db, end).await;
    let c2 = cc_land(&fixture).await;
    let wide = cc_land_wide(&fixture).await;
    cc_check_rows(&fixture, [c2[0] + wide[0], c2[1] + wide[1]]).await;
    // The raw samples merged into one part a partition, so a raw read's
    // `read_rows` is the same whenever the fixture is built (T-P4c-9).
    for node in [&fixture.shard1, &fixture.shard2] {
        exec(
            node,
            &format!("OPTIMIZE TABLE {}.metric_samples FINAL", fixture.db),
        )
        .await;
    }
    exec(
        &fixture.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples", fixture.db),
    )
    .await;
    fixture
}

/// The 60 s and 720 s levels of `fixture` merged into one part a partition on
/// both shards, and shard 1's second replica caught up. A level is built an
/// hour a statement and merged in the background, and the part layout moves
/// a read's rows: with the anchor across midnight, merging the levels moved
/// jwmix's `t2` read from 3,485,217 to 3,469,859 rows. Merged here, so
/// T-P4c-9's rows do not depend on how far the background merges got.
async fn p4_merge_levels(fixture: &Fixture) {
    for level in [60, 720] {
        for node in [&fixture.shard1, &fixture.shard2] {
            exec(
                node,
                &format!(
                    "OPTIMIZE TABLE {}.metric_samples_{level}s FINAL",
                    fixture.db
                ),
            )
            .await;
        }
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
}

/// P4c's anchor: C2's, down to two hours (on the 1,440 s lattice and on an
/// hour), and moved to 22:00 the day before when the fixture's six hours,
/// with the hour its first registration falls in, would cross a UTC day.
/// A day splits each table's partitions, and a read of a series split over
/// two partitions reads more rows: jwmix read 3,463,169 and 3,485,217 rows
/// (`''`, `t2`) with the anchor at 04:24, against 3,440,641 and 3,452,449
/// at 20:00. T-P4c-9 compares those rows, so they must not depend on the
/// time of day the fixture is built.
fn p4_anchor(c2: i64) -> i64 {
    let end = c2.div_euclid(2 * HOUR) * 2 * HOUR;
    let day = end.div_euclid(DAY) * DAY;
    if end - 7 * HOUR < day {
        day - 2 * HOUR
    } else {
        end
    }
}

/// Both databases, their levels' newest run ends asserted.
async fn p4_databases() -> P4Dbs {
    let end = p4_anchor(
        cc_anchor(
            &ChClient::new(shard1_config("default"))
                .await
                .expect("connect"),
        )
        .await,
    );
    let (wide, lag) = tokio::join!(
        async {
            let wide = p4_land(&pulsus_testkit::test_db("pulsus_read_it_p4c_wide"), end).await;
            cc_levels(&wide).await;
            p4_merge_levels(&wide).await;
            wide
        },
        async {
            let lag = p4_land(&pulsus_testkit::test_db("pulsus_read_it_p4c_lag"), end).await;
            p4b_levels_to(&lag, end - 48 * MIN).await;
            p4_merge_levels(&lag).await;
            lag
        }
    );
    assert_eq!(pc_newest_run(&wide, 60).await, [end; 2], "wide 60 s");
    assert_eq!(
        pc_newest_run(&lag, 60).await,
        [end - 48 * MIN; 2],
        "lag 60 s built to 48 minutes before the end"
    );
    P4Dbs { end, wide, lag }
}

/// One run of `case` in `org` under the sample cap `budget` when given;
/// without one, also its explained run's stages.
async fn p4_run(
    dbs: &P4Dbs,
    caches: &std::collections::HashMap<(bool, Option<i64>), Arc<LabelCache>>,
    slots: &[Arc<LevelSlot>; 2],
    case: &P4Case,
    org: &str,
    budget: Option<u64>,
) -> P4Out {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let lag = case.db == P4Db::Lag;
    let fixture = if lag { &dbs.lag } else { &dbs.wide };
    let slot = &slots[lag as usize];
    let cache = &caches[&(
        lag,
        match case.cache {
            P4Cache::Warm => None,
            P4Cache::Over(h) => Some(h),
        },
    )];
    let comment = format!(
        "{}{}_{}",
        cc_prefix(fixture),
        case.id,
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&fixture.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = fixture.db.clone();
        let cfg = cfg.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    let params = if case.instant {
        cc_instant(dbs.end)
    } else {
        cc_range(dbs.end, P4_RANGE_MIN * MIN, MIN)
    };
    let answered = engine(comment.clone())
        .await
        .query_with_facts(&tenant, &expr, &params)
        .await;
    let mut out = P4Out {
        comment: comment.clone(),
        ..P4Out::default()
    };
    match &answered {
        Ok((result, ann, facts)) => {
            use sha2::Digest;
            let (variant, series) = cc_series(result, &params);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(case.query, 10, 10)
            );
            let hex: String = sha2::Sha256::digest(text.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.series = series.len();
            out.digest = hex[..16].to_string();
        }
        Err(error) => {
            let error = format!("{error:?}");
            out.status = match error.find("MetricSamples") {
                Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {error}"),
            };
            out.digest = "-".to_string();
        }
    }
    if budget.is_none() {
        let (_, _, explain) = engine(format!("{comment}_e"))
            .await
            .query_explained(&tenant, &expr, &params)
            .await
            .expect("the explained run answers");
        out.stages = explain
            .stages
            .iter()
            .map(|statement| {
                if statement.name == "pushed_aggregate" && statement.sql.starts_with("declined: ") {
                    format!("pushed_aggregate[{}]", statement.sql)
                } else {
                    statement.name.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        out.resolution = explain
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|statement| {
                let text = format!(
                    "{} {}",
                    statement.sql,
                    statement.note.clone().unwrap_or_default()
                );
                match text.find("label cache: ") {
                    Some(i) => format!("cache {}", text[i + 13..].split(' ').next().unwrap_or("")),
                    None if text.contains("SELECT")
                        || text.starts_with("label lookup: made inside ") =>
                    {
                        "lookup".to_string()
                    }
                    None => "other".to_string(),
                }
            })
            .collect();
    }
    out
}

fn p4_key(db: P4Db, id: &str, org: &str, budget: Option<u64>) -> String {
    let which = match db {
        P4Db::Wide => "wide",
        P4Db::Lag => "lag",
    };
    let budget_text = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("{which}\t{id}\t'{org}'\t{budget_text}")
}

/// One record line: the key, then the run's fields.
fn p4_line(key: &str, outcome: &P4Out) -> String {
    format!(
        "{key}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        outcome.status,
        outcome.charge,
        outcome.statements,
        outcome.series,
        outcome.digest,
        outcome.stages,
        outcome.lag.join(","),
        outcome.resolution.join(","),
        outcome.rows,
        outcome.bytes
    )
}

/// Every case's runs, keyed by [`p4_key`].
async fn p4_record() -> std::collections::BTreeMap<String, P4Out> {
    let dbs = p4_databases().await;
    let slots = [cc_slot(&dbs.wide).await, cc_slot(&dbs.lag).await];
    let mut caches = std::collections::HashMap::new();
    for case in p4_cases() {
        let lag = case.db == P4Db::Lag;
        let fixture = if lag { &dbs.lag } else { &dbs.wide };
        let key = match case.cache {
            P4Cache::Warm => (lag, None),
            P4Cache::Over(h) => (lag, Some(h)),
        };
        if let std::collections::hash_map::Entry::Vacant(slot) = caches.entry(key) {
            slot.insert(match key.1 {
                None => cc_cache(fixture, 16 * 24 * HOUR).await,
                Some(h) => cc_cache_at(fixture, h * HOUR, dbs.end + MIN).await,
            });
        }
    }
    let cases = p4_cases();
    let ran = cc_side_by_side(&cc_requests(&cases), async |(case, org)| {
        let mut runs = Vec::new();
        for budget in std::iter::once(None).chain(case.budgets.iter().copied().map(Some)) {
            let out = p4_run(&dbs, &caches, &slots, case, org, budget).await;
            runs.push((case.db, p4_key(case.db, case.id, org, budget), out));
        }
        runs
    })
    .await;
    let wide_log = cc_log(&dbs.wide, &cc_prefix(&dbs.wide)).await;
    let lag_log = cc_log(&dbs.lag, &cc_prefix(&dbs.lag)).await;
    let mut out = std::collections::BTreeMap::new();
    for (db, key, mut run) in ran.into_iter().flatten() {
        run.read_sent(match db {
            P4Db::Wide => &wide_log,
            P4Db::Lag => &lag_log,
        });
        out.insert(key, run);
    }
    drop_database(&dbs.wide.bootstrap, &dbs.wide.db).await;
    drop_database(&dbs.lag.bootstrap, &dbs.lag.db).await;
    out
}

static P4_RECORD: tokio::sync::OnceCell<std::collections::BTreeMap<String, P4Out>> =
    tokio::sync::OnceCell::const_new();

async fn p4_subject() -> &'static std::collections::BTreeMap<String, P4Out> {
    P4_RECORD.get_or_init(p4_record).await
}

/// The committed main lines, by key; each value the line's fields after
/// the key.
fn p4_golden() -> std::collections::BTreeMap<String, Vec<String>> {
    include_str!("golden/promql_compiler/p4c_answers.tsv")
        .lines()
        .filter(|l| !l.is_empty())
        .map(|line| {
            let fields: Vec<&str> = line.split('\t').collect();
            (
                fields[..4].join("\t"),
                fields[4..].iter().map(|s| s.to_string()).collect(),
            )
        })
        .collect()
}

/// A golden line's fields, by name.
const P4_FIELDS: [&str; 10] = [
    "status",
    "charge",
    "statements",
    "series",
    "digest",
    "stages",
    "lag",
    "resolution",
    "rows",
    "bytes",
];

fn p4_main(key: &str, field: &str) -> String {
    let golden = p4_golden();
    let line = golden
        .get(key)
        .unwrap_or_else(|| panic!("p4c_answers.tsv holds no line {key}"));
    let field_index = P4_FIELDS.iter().position(|f| *f == field).expect("a field");
    line[field_index].clone()
}

/// The answer, as main's committed line: status, series and digest.
fn p4_answer_is_mains(key: &str, outcome: &P4Out, failures: &mut Vec<String>) {
    for (field, have) in [
        ("status", outcome.status.clone()),
        ("series", outcome.series.to_string()),
        ("digest", outcome.digest.clone()),
    ] {
        let want = p4_main(key, field);
        if have != want {
            failures.push(format!("{key}: {field} {have}, main's {want}"));
        }
    }
}

/// The run's route as main's committed line: charge, statements, stages
/// and lag settings.
fn p4_route_is_mains(key: &str, outcome: &P4Out, failures: &mut Vec<String>) {
    for (field, have) in [
        ("charge", outcome.charge.to_string()),
        ("statements", outcome.statements.to_string()),
        ("stages", outcome.stages.clone()),
        ("lag", outcome.lag.join(",")),
    ] {
        let want = p4_main(key, field);
        if have != want {
            failures.push(format!("{key}: {field} {have}, main's {want}"));
        }
    }
}

fn p4_get<'a>(rec: &'a std::collections::BTreeMap<String, P4Out>, key: &str) -> &'a P4Out {
    rec.get(key).unwrap_or_else(|| panic!("no run {key}"))
}

fn p4_report(what: &str, failures: Vec<String>) {
    assert!(failures.is_empty(), "{what}:\n{}", failures.join("\n"));
}

/// **T-P4c-1**: jw, jwb, jwm, jwgt and jwor, both tenants: main's answers;
/// the plan's §3.1 charge and one statement; no `SplitListedMembers`
/// decline; the node carries the lag guard, `distributed_product_mode`
/// and the join algorithm.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_1_a_listed_level_join_is_pushed() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for (id, charge) in [
        ("jw", 348),
        ("jwb", 1_040),
        ("jwm", 348),
        ("jwgt", 2),
        ("jwor", 348),
    ] {
        for org in CC_TENANTS {
            let key = p4_key(P4Db::Wide, id, org, None);
            let outcome = p4_get(rec, &key);
            p4_answer_is_mains(&key, outcome, &mut failures);
            if (outcome.charge, outcome.statements) != (charge, 1) {
                failures.push(format!(
                    "{key}: charge {} in {} statements, want {charge} in 1",
                    outcome.charge, outcome.statements
                ));
            }
            let pushed = outcome.stages.split(',').any(|s| s == "pushed_aggregate");
            if outcome.stages.contains("SplitListedMembers") || !pushed {
                failures.push(format!("{key}: stages {}", outcome.stages));
            }
            for want in [
                "max_replica_delay_for_distributed_queries=5",
                "distributed_product_mode=local",
                "join_algorithm=hash",
            ] {
                if !outcome
                    .settings
                    .iter()
                    .all(|s| s.split(',').any(|kv| kv == want))
                {
                    failures.push(format!("{key}: {want} missing from {:?}", outcome.settings));
                }
            }
        }
    }
    p4_report("T-P4c-1", failures);
}

/// **T-P4c-2**: jw and jll answer at a sample cap of 348 and refuse at 347.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_2_the_refusal_moves_with_the_charge() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for id in ["jw", "jll"] {
        for org in CC_TENANTS {
            for (budget, want) in [(348, "ok"), (347, "MetricSamples { cap: 347 }")] {
                let key = p4_key(P4Db::Wide, id, org, Some(budget));
                let have = &p4_get(rec, &key).status;
                if have != want {
                    failures.push(format!("{key}: {have}, want {want}"));
                }
            }
        }
    }
    p4_report("T-P4c-2", failures);
}

/// **T-P4c-7**: with the 60 s level 48 minutes behind, `jw` and `jw or
/// vector(0)` answer main's lines (no point after the built point), at a
/// sample cap of 300, and refuse at 299.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_7_a_pushed_join_is_cut_at_the_built_point() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for id in ["jw", "jwor"] {
        for org in CC_TENANTS {
            let key = p4_key(P4Db::Lag, id, org, None);
            p4_answer_is_mains(&key, p4_get(rec, &key), &mut failures);
            for (budget, want) in [(300, "ok"), (299, "MetricSamples { cap: 299 }")] {
                let key = p4_key(P4Db::Lag, id, org, Some(budget));
                let have = &p4_get(rec, &key).status;
                if have != want {
                    failures.push(format!("{key}: {have}, want {want}"));
                }
            }
        }
    }
    p4_report("T-P4c-7", failures);
}

/// **T-P4c-9**: jwmix, a raw side, keeps the count: main's decline, two
/// statements, charge 2,840,000 and answer; its `read_rows` and
/// `read_bytes` main's within the fixture's run-to-run spread (plan-P4c
/// §5: 8,640 rows; bytes within 1 %).
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_9_a_raw_side_keeps_the_count() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let key = p4_key(P4Db::Wide, "jwmix", org, None);
        let outcome = p4_get(rec, &key);
        p4_answer_is_mains(&key, outcome, &mut failures);
        p4_route_is_mains(&key, outcome, &mut failures);
        if !outcome
            .stages
            .contains("pushed_aggregate[declined: SplitListedMembers]")
            || (outcome.charge, outcome.statements) != (2_840_000, 2)
        {
            failures.push(format!(
                "{key}: {} in {} statements, stages {}",
                outcome.charge, outcome.statements, outcome.stages
            ));
        }
        let rows: u64 = p4_main(&key, "rows").parse().expect("rows");
        let bytes: u64 = p4_main(&key, "bytes").parse().expect("bytes");
        if outcome.rows.abs_diff(rows) > 8_640 || outcome.bytes.abs_diff(bytes) > bytes / 100 {
            failures.push(format!(
                "{key}: read {} rows, {} bytes; main {rows}, {bytes}",
                outcome.rows, outcome.bytes
            ));
        }
    }
    p4_report("T-P4c-9", failures);
}

/// **T-P4c-11**: native histograms in the join. jwh declines
/// `HistogramSamples` and reads its fallbacks; jwhs's kept join is pushed
/// again raw (issue #989 step P9: 1,769 in three statements). §3.3's
/// charges and statement counts, main's answers.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_11_a_histogram_takes_todays_continuation() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for (id, charge, statements) in [("jwh", 1_421_422, 3), ("jwhs", 1_769, 3)] {
        for org in CC_TENANTS {
            let key = p4_key(P4Db::Wide, id, org, None);
            let outcome = p4_get(rec, &key);
            p4_answer_is_mains(&key, outcome, &mut failures);
            if (outcome.charge, outcome.statements) != (charge, statements) {
                failures.push(format!(
                    "{key}: {} in {} statements, want {charge} in {statements}",
                    outcome.charge, outcome.statements
                ));
            }
            let hist = outcome
                .stages
                .contains("pushed_aggregate[declined: HistogramSamples]");
            if hist != (id == "jwh") || outcome.stages.contains("SplitListedMembers") {
                failures.push(format!("{key}: stages {}", outcome.stages));
            }
        }
    }
    p4_report("T-P4c-11", failures);
}

/// **T-P4c-12** (beside T-Pcut-11): an instant join on the lagging level,
/// its 6 h side a lookup, keeps main's decline, two routed reads, charge
/// 1,816,000 and answer, evaluated at the newest built bucket.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_12_an_instant_join_keeps_mains_answer() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let key = p4_key(P4Db::Lag, "ilk", org, None);
        let outcome = p4_get(rec, &key);
        let mut res = outcome.resolution.clone();
        res.sort();
        if res != ["cache 4000", "lookup"] {
            failures.push(format!(
                "{key}: series resolutions {:?}",
                outcome.resolution
            ));
        }
        p4_answer_is_mains(&key, outcome, &mut failures);
        p4_route_is_mains(&key, outcome, &mut failures);
        if !outcome
            .stages
            .contains("pushed_aggregate[declined: SplitListedMembers]")
            || (outcome.charge, outcome.statements) != (1_816_000, 2)
        {
            failures.push(format!(
                "{key}: {} in {} statements, stages {}",
                outcome.charge, outcome.statements, outcome.stages
            ));
        }
    }
    p4_report("T-P4c-12", failures);
}

/// **T-P4c-14**: the lag guard per statement (plan-P4c §3.5): jll's node
/// keeps it; jlk's listed read keeps it and its lookup read does not; jkk's
/// node, two lookups, does not; jlr's two reads keep it. jlk, jkk and jlr
/// are main's route; every answer is main's.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_14_each_statement_keeps_mains_lag_settings() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for (id, lag) in [("jll", "5"), ("jlk", "-,5"), ("jkk", "-"), ("jlr", "5,5")] {
        for org in CC_TENANTS {
            let key = p4_key(P4Db::Wide, id, org, None);
            let outcome = p4_get(rec, &key);
            p4_answer_is_mains(&key, outcome, &mut failures);
            if outcome.lag.join(",") != lag {
                failures.push(format!("{key}: lag settings {:?}, want {lag}", outcome.lag));
            }
            if id == "jll" {
                if (outcome.charge, outcome.statements) != (348, 1) {
                    failures.push(format!(
                        "{key}: {} in {} statements, want 348 in 1",
                        outcome.charge, outcome.statements
                    ));
                }
            } else {
                p4_route_is_mains(&key, outcome, &mut failures);
            }
        }
    }
    p4_report("T-P4c-14", failures);
}

/// Prints every P4c line, to commit as `p4c_answers.tsv` from the
/// tests-first commit's build (main's count and `cannot_fit`).
#[tokio::test(flavor = "multi_thread")]
#[ignore = "prints main's lines"]
async fn regenerate_p4c_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    for (key, outcome) in p4_subject().await {
        println!("P4C\t{}", p4_line(key, outcome));
    }
}

// ----------------------------------------------------------------- P4a
//
// Issue #989 step P4a-2 (plan-P4a-2): a shape B node is pushed whatever its
// series per group, and a split lookup's list is its members. C2's fixture
// at `CC_TEXT_ANCHOR` (A, the latest 05:36:00 UTC at least a minute before
// now): every engine's compile clock and both caches' pass at A + 1 min, so
// a statement's hour masks are the same literals whatever day it runs.
// `p4a_answers.tsv` holds the base's answers (written by `regenerate_p4a_lines`
// on f43133a6 with this section and the clock seam added; the tests-first
// commit's stub is not the base everywhere);
// `p4a_statements.tsv` the sent statements, their kept settings and the
// explain, each epoch-ms number in [A − 100 d, A + 1 d] written `{A±n}` and
// each quoted date `{D±k}` (`cc_text`), rendered back from the run's A.

/// A: the latest 05:36:00 UTC at least a minute before the server's clock,
/// read once a binary.
static CC_TEXT_ANCHOR: tokio::sync::OnceCell<i64> = tokio::sync::OnceCell::const_new();

async fn cc_text_anchor() -> i64 {
    *CC_TEXT_ANCHOR
        .get_or_init(|| async {
            let now = count_on(
                &ChClient::new(shard1_config("default"))
                    .await
                    .expect("connect"),
                "SELECT toUInt64(toUnixTimestamp64Milli(now64(3))) AS n",
            )
            .await as i64;
            let at = (now - MIN).div_euclid(DAY) * DAY + 5 * HOUR + 36 * MIN;
            if at <= now - MIN { at } else { at - DAY }
        })
        .await
}

/// The UTC date `days` days after 1970-01-01, `YYYY-MM-DD`.
fn cc_date(days: i64) -> String {
    // Howard Hinnant's civil-from-days.
    let shifted_days = days + 719_468;
    let era = shifted_days.div_euclid(146_097);
    let doe = shifted_days - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    format!(
        "{:04}-{:02}-{:02}",
        if month <= 2 { year + 1 } else { year },
        month,
        day
    )
}

/// `text` with each epoch-ms number in [A − 100 d, A + 1 d] written
/// `{A±n}` (n its exact offset) and each quoted date `{D±k}` (k days from
/// A's UTC date); nothing else changed.
fn cc_text(text: &str, anchor: i64) -> String {
    let day0 = anchor.div_euclid(DAY);
    let dates: std::collections::HashMap<String, i64> = (-110..=2)
        .map(|k| (format!("'{}'", cc_date(day0 + k)), k))
        .collect();
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\''
            && i + 12 <= bytes.len()
            && let Some(day_offset) = dates.get(&text[i..i + 12])
        {
            out.push_str(&format!("'{{D{day_offset:+}}}'"));
            i += 12;
            continue;
        }
        if bytes[i].is_ascii_digit()
            && !(i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
        {
            let mut j = i;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            let digits = &text[i..j];
            match digits.parse::<i64>() {
                Ok(v) if (anchor - 100 * DAY..=anchor + DAY).contains(&v) => {
                    out.push_str(&format!("{{A{:+}}}", v - anchor));
                }
                _ => out.push_str(digits),
            }
            i = j;
            continue;
        }
        let character = text[i..].chars().next().expect("a char");
        out.push(character);
        i += character.len_utf8();
    }
    out
}

/// `text`'s `{A±n}` and `{D±k}` tokens rendered from `anchor`.
fn cc_render(text: &str, anchor: i64) -> String {
    let day0 = anchor.div_euclid(DAY);
    let mut out = String::new();
    let mut rest = text;
    while let Some(brace) = rest.find('{') {
        out.push_str(&rest[..brace]);
        let tail = &rest[brace..];
        let close = tail.find('}');
        let token = close.map(|c| &tail[1..c]);
        match token {
            Some(t) if t.starts_with('A') && t[1..].parse::<i64>().is_ok() => {
                out.push_str(&(anchor + t[1..].parse::<i64>().expect("n")).to_string());
                rest = &tail[close.expect("}") + 1..];
            }
            Some(t) if t.starts_with('D') && t[1..].parse::<i64>().is_ok() => {
                out.push_str(&cc_date(day0 + t[1..].parse::<i64>().expect("k")));
                rest = &tail[close.expect("}") + 1..];
            }
            _ => {
                out.push('{');
                rest = &tail[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// One P4a case: its id, query, grid and cache.
struct P4aCase {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    short: bool,
    /// The sample caps it also runs at.
    budgets: &'static [u64],
    /// `cache_max_series` for this case, when not the engine's.
    max_series: Option<u64>,
}

/// plan-P4a-2 §A's cases (7br for T-P4a-13 only).
fn p4a_cases(anchor: i64) -> Vec<P4aCase> {
    let new_case = |id, query, params, short, budgets| P4aCase {
        id,
        query,
        params,
        short,
        budgets,
        max_series: None,
    };
    let instant = || cc_instant(anchor);
    let r2h = || cc_range(anchor, 2 * HOUR, MIN);
    let g7 = r#"max by (i) (g{job="x"})"#;
    let g7b = r#"max by (job) (g{job="x"})"#;
    let g7cb = r#"max by (i) (g{job="x"}) + on(i) m_total{job="x"}"#;
    let g6m = r#"max by (i) ({__name__=~"g|edge",job="x"})"#;
    let g6d = r#"max by (instance) ({job="x",instance=~".+"})"#;
    vec![
        new_case("6", r#"count({job="x"})"#, instant(), false, &[]),
        new_case("7", g7, instant(), false, &[3, 4, 79, 80]),
        new_case("7b", g7b, instant(), false, &[]),
        new_case("7c", r#"count by (i) (g{job="x"})"#, instant(), false, &[]),
        new_case("7g", r#"group by (i) (g{job="x"})"#, instant(), false, &[]),
        new_case("7n", r#"min by (i) (g{job="x"})"#, instant(), false, &[]),
        new_case("7r", g7, r2h(), false, &[483, 484, 1_999, 2_000]),
        new_case("7f", g7, cc_range(anchor, HOUR, 5_000), false, &[]),
        new_case("6m", g6m, instant(), false, &[]),
        new_case("6d", g6d, instant(), false, &[3, 4, 79, 80]),
        new_case("6dr", g6d, r2h(), false, &[]),
        new_case(
            "7o",
            g7b,
            cc_instant(anchor - 2 * HOUR),
            true,
            &[0, 1, 79, 80],
        ),
        new_case(
            "7io",
            g7,
            cc_instant(anchor - 2 * HOUR),
            true,
            &[3, 4, 79, 80],
        ),
        new_case(
            "7rt",
            g7,
            cc_range(anchor + HOUR, 2 * HOUR, MIN),
            false,
            &[],
        ),
        new_case(
            "7cb",
            g7cb,
            instant(),
            false,
            &[123, 124, 143, 144, 199, 200, 219, 220],
        ),
        new_case("7cbr", g7cb, r2h(), false, &[]),
        new_case(
            "6mcb",
            r#"max by (i) ({__name__=~"g|edge",job="x"}) + on(i) m_total{job="x"}"#,
            instant(),
            false,
            &[],
        ),
        new_case(
            "7nest",
            r#"count(max by (i) (g{job="x"}))"#,
            instant(),
            false,
            &[],
        ),
        new_case(
            "7bnest",
            r#"count(max by (job) (g{job="x"}))"#,
            instant(),
            false,
            &[],
        ),
        new_case("7br", g7b, r2h(), false, &[]),
    ]
}

/// What one run of a case gave.
#[derive(Default)]
struct P4aOut {
    /// `ok` or the error.
    status: String,
    charge: u64,
    /// The answer: its variant, annotations and series lines.
    answer: String,
    /// The sent statements, each `query\tsettings`, sorted.
    sent: Vec<String>,
    /// The explained run's explain, its `Debug` text.
    explain: String,
    /// The explained run's sent statements, each `query\tsettings`, sorted.
    explain_sent: Vec<String>,
    /// The explained run's first stage.
    first_stage: String,
    /// What its statements were sent under; the explained run's, with `_e`.
    comment: String,
}

/// One run of `case` in `org` on `fixture`, under the sample cap `budget` when
/// given; without one, also its explained run.
#[allow(clippy::too_many_arguments)]
async fn p4a_run(
    fixture: &Fixture,
    anchor: i64,
    warm: &Arc<LabelCache>,
    short: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &P4aCase,
    org: &str,
    budget: Option<u64>,
) -> P4aOut {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let comment = format!(
        "{}{}_{}",
        cc_prefix(fixture),
        case.id,
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let cache = if case.short { short } else { warm };
    let mut cfg = engine_config(&fixture.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    if let Some(m) = case.max_series {
        cfg.cache_max_series = m;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = fixture.db.clone();
        let cfg = cfg.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
            .with_now_ms(anchor + MIN)
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    let mut out = P4aOut {
        comment: comment.clone(),
        ..P4aOut::default()
    };
    match engine(comment.clone())
        .await
        .query_with_facts(&tenant, &expr, &case.params)
        .await
    {
        Ok((result, ann, facts)) => {
            let (variant, series) = cc_series(&result, &case.params);
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.answer = format!(
                "{variant}\n{:?}\n{}",
                ann.as_strings(case.query, 10, 10),
                series.join("\n")
            );
        }
        Err(error) => {
            let error = format!("{error:?}");
            out.status = match error.find("MetricSamples") {
                Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {error}"),
            };
        }
    }
    if budget.is_none() {
        // An explained run's error is recorded, so the case's line differs
        // rather than the record stopping.
        match engine(format!("{comment}_e"))
            .await
            .query_explained(&tenant, &expr, &case.params)
            .await
        {
            Ok((_, _, explain)) => {
                out.first_stage = explain
                    .stages
                    .first()
                    .map(|statement| {
                        format!(
                            "{}\t{}\t{}",
                            statement.name,
                            statement.sql,
                            statement.note.clone().unwrap_or_default()
                        )
                    })
                    .unwrap_or_default();
                out.explain = format!("{:#?}\n{:#?}", explain.stages, explain.plans.first());
            }
            Err(e) => out.explain = format!("the explained run: {e:?}"),
        }
    }
    out
}

fn p4a_key(id: &str, org: &str, budget: Option<u64>) -> String {
    let budget_text = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("case {id}\ttenant '{org}'\t{budget_text}")
}

/// The runs of `cases` in each tenant, uncapped and at each case's sample
/// caps, keyed by [`p4a_key`], with every run's statements, capped or not.
async fn p4a_runs(
    fixture: &Fixture,
    anchor: i64,
    cases: &[P4aCase],
    warm: &Arc<LabelCache>,
    short: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
) -> std::collections::BTreeMap<String, P4aOut> {
    let ran = cc_side_by_side(&cc_requests(cases), async |(case, org)| {
        let mut runs = Vec::new();
        for budget in std::iter::once(None).chain(case.budgets.iter().copied().map(Some)) {
            let out = p4a_run(fixture, anchor, warm, short, slot, case, org, budget).await;
            runs.push((p4a_key(case.id, org, budget), out));
        }
        runs
    })
    .await;
    let log = cc_log(fixture, &cc_prefix(fixture)).await;
    ran.into_iter()
        .flatten()
        .map(|(key, mut out)| {
            out.sent = log.lines(&out.comment);
            // The explained run sends statements too.
            out.explain_sent = log.lines(&format!("{}_e", out.comment));
            (key, out)
        })
        .collect()
}

/// Every case's runs, keyed by [`p4a_key`], and the anchor.
async fn p4a_record() -> (i64, std::collections::BTreeMap<String, P4aOut>) {
    let anchor = cc_text_anchor().await;
    let fixture = CC_FULL_TEXT.lease("p4a_", anchor).await;
    let slot = cc_slot(&fixture).await;
    let warm = cc_cache_at(&fixture, 16 * 24 * HOUR, anchor + MIN).await;
    let short = cc_cache_at(&fixture, HOUR, anchor + MIN).await;
    let out = p4a_runs(&fixture, anchor, &p4a_cases(anchor), &warm, &short, &slot).await;
    if std::env::var("P4A_KEEP").is_err() {
        CC_FULL_TEXT.release(&fixture).await;
    } else {
        eprintln!("P4A_KEEP: {} kept", fixture.db);
    }
    (anchor, out)
}

static P4A_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P4aOut>)> =
    tokio::sync::OnceCell::const_new();

async fn p4a_subject() -> &'static (i64, std::collections::BTreeMap<String, P4aOut>) {
    P4A_RECORD.get_or_init(p4a_record).await
}

/// The answers text of every case without a budget: what
/// `p4a_answers.tsv` holds.
fn p4a_answers_text(rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    let mut text = String::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        text.push_str(&format!(
            "=== {key}\t{}\n{}\n",
            outcome.status, outcome.answer
        ));
    }
    text
}

/// The statements of each of `runs`, and its explain (an uncapped run's;
/// a capped run has none), as recorded.
fn p4a_runs_text<'r>(runs: impl Iterator<Item = (&'r String, &'r P4aOut)>) -> String {
    let mut statement = String::new();
    for (key, outcome) in runs {
        statement.push_str(&format!(
            "=== {key}\n-- statements {}\n",
            outcome.sent.len()
        ));
        for st in &outcome.sent {
            statement.push_str(st);
            statement.push('\n');
        }
        statement.push_str("-- explain\n");
        statement.push_str(&outcome.explain);
        statement.push('\n');
    }
    statement
}

/// The statements and explain of every case without a budget, the
/// anchor's numbers and dates as tokens: what `p4a_statements.tsv` holds.
fn p4a_statements_text(anchor: i64, rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    cc_text(
        &p4a_runs_text(rec.iter().filter(|(k, _)| k.ends_with("\t-"))),
        anchor,
    )
}

/// The first line where two texts differ, for a failure message.
fn p4a_first_diff(got: &str, want: &str) -> Option<String> {
    for (line_index, (got_line, want_line)) in got.lines().zip(want.lines()).enumerate() {
        if got_line != want_line {
            return Some(format!(
                "line {}:\n  got  {got_line}\n  want {want_line}",
                line_index + 1
            ));
        }
    }
    (got.lines().count() != want.lines().count()).then(|| {
        format!(
            "{} lines, want {}",
            got.lines().count(),
            want.lines().count()
        )
    })
}

/// §3.1's charge and statement count after the change, a case and tenant.
fn p4a_declared(id: &str, org: &str) -> Option<(u64, usize)> {
    let t2 = org == "t2";
    Some(match id {
        "7" | "7c" | "7g" | "7n" | "7nest" | "6m" | "6d" => (4, 1),
        // P4a2: the name-less range node of one-member groups follows up.
        "6dr" => (4, 2),
        "6" | "7b" | "7bnest" => (1, 1),
        "7r" => (484, 1),
        "7f" => (964, 1),
        "7o" => (1, 2),
        "7io" => (4, 2),
        "7rt" => (244, 1),
        "7cb" | "6mcb" => (if t2 { 144 } else { 124 }, 2),
        "7cbr" => (if t2 { 3_984 } else { 3_484 }, 2),
        _ => return None,
    })
}

/// **T-P4a-2**: §A's cases, both tenants, at `CC_TEXT_ANCHOR`: the base's
/// answers; §3.1's charges and statement counts; the sent statements with
/// their settings and the explain equal `p4a_statements.tsv` rendered from
/// the run's anchor, nothing masked; 7rt's first stage the resident-list
/// retry's, before any masking.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a_2_shape_b_is_pushed_whatever_its_series() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p4a_subject().await;
    let mut failures = Vec::new();
    let answers = p4a_answers_text(rec);
    let want = include_str!("golden/promql_compiler/p4a_answers.tsv");
    if let Some(d) = p4a_first_diff(&answers, want) {
        failures.push(format!("p4a_answers.tsv: {d}"));
    }
    let raw = p4a_runs_text(rec.iter().filter(|(k, _)| k.ends_with("\t-")));
    let want = cc_render(
        include_str!("golden/promql_compiler/p4a_statements.tsv"),
        *anchor,
    );
    if let Some(d) = p4a_first_diff(&raw, &want) {
        failures.push(format!("p4a_statements.tsv rendered at {anchor}: {d}"));
    }
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let fields: Vec<&str> = key.split('\t').collect();
        let id = fields[0].trim_start_matches("case ");
        let org = fields[1].trim_start_matches("tenant ").trim_matches('\'');
        if let Some((charge, statements)) = p4a_declared(id, org)
            && (outcome.status.as_str(), outcome.charge, outcome.sent.len())
                != ("ok", charge, statements)
        {
            failures.push(format!(
                "{key}: {} {} in {} statements, want ok {charge} in {statements}",
                outcome.status,
                outcome.charge,
                outcome.sent.len()
            ));
        }
        if id == "7rt" {
            if !(outcome.first_stage.starts_with("series_resolution\t")
                && outcome
                    .first_stage
                    .contains("label cache: 4 matching series (end after now)"))
            {
                failures.push(format!("{key}: first stage {:?}", outcome.first_stage));
            }
            // The IDs of its `fps` literal: `CAST(['…', …], 'Array(UInt128)') AS fps`.
            let ids = outcome.sent.iter().find_map(|s| {
                let end = s.find("], 'Array(UInt128)') AS fps")?;
                let start = s[..end].rfind("CAST([")? + 6;
                Some(s[start..end].matches('\'').count() / 2)
            });
            if ids != Some(4) {
                failures.push(format!("{key}: {ids:?} IDs in its statement"));
            }
        }
    }
    assert!(failures.is_empty(), "T-P4a-2:\n{}", failures.join("\n"));
}

/// **T-P4a-3**: §3.2's refusals, both tenants: a case answers at a sample
/// cap at least its charge (§3.1) and refuses below it with exactly
/// `MetricSamples { cap }`.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a_3_the_refusal_moves_with_the_charge() {
    if skipping() {
        return;
    }
    let (_, rec) = p4a_subject().await;
    let mut failures = Vec::new();
    let mut seen = 0;
    for (key, outcome) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
        let fields: Vec<&str> = key.split('\t').collect();
        let id = fields[0].trim_start_matches("case ");
        let org = fields[1].trim_start_matches("tenant ").trim_matches('\'');
        let cap: u64 = fields[2]
            .trim_start_matches("max_samples ")
            .parse()
            .expect("a cap");
        let (charge, _) = p4a_declared(id, org).expect("a declared case");
        let want = if cap >= charge {
            "ok".to_string()
        } else {
            format!("MetricSamples {{ cap: {cap} }}")
        };
        seen += 1;
        if outcome.status != want {
            failures.push(format!("{key}: {}, want {want}", outcome.status));
        }
    }
    if seen != 2 * (4 + 4 + 4 + 4 + 4 + 8) {
        failures.push(format!("{seen} budget runs"));
    }
    assert!(failures.is_empty(), "T-P4a-3:\n{}", failures.join("\n"));
}

/// **T-P4a-13**: a listed range node of one-member groups reads per series
/// (7r, 7f, 7rt, 7cbr); a node of several-member groups per point (7br);
/// the name-less range node of one-member groups per point, then per
/// series over the IDs its first statement returned (6dr, P4a2). Both
/// tenants.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a_13_one_member_groups_read_per_series() {
    if skipping() {
        return;
    }
    let (_, rec) = p4a_subject().await;
    let mut failures = Vec::new();
    for (id, per_series) in [
        ("7r", true),
        ("7f", true),
        ("7rt", true),
        ("7cbr", true),
        ("6dr", false),
        ("7br", false),
    ] {
        for org in CC_TENANTS {
            let key = p4a_key(id, org, None);
            let outcome = &rec[&key];
            let grouped: Vec<&String> = outcome
                .sent
                .iter()
                .filter(|s| s.contains("AS gi_start"))
                .collect();
            let followed = id == "6dr";
            let ok = if followed {
                grouped.len() == 2
                    && grouped.iter().any(|s| s.contains("range("))
                    && grouped.iter().any(|s| {
                        s.contains("arraySort(groupArray((lo") && !s.contains("arrayJoin(range(")
                    })
            } else {
                grouped.len() == 1
                    && if per_series {
                        grouped[0].contains("arraySort(groupArray((lo")
                            && !grouped[0].contains("arrayJoin(range(")
                    } else {
                        grouped[0].contains("range(")
                    }
            };
            if !ok {
                failures.push(format!(
                    "{key}: {} grouped statements, per series wanted {per_series}",
                    grouped.len()
                ));
            }
        }
    }
    assert!(failures.is_empty(), "T-P4a-13:\n{}", failures.join("\n"));
}

/// Writes `p4a_answers.tsv` (on f43133a6 with the P4a section and the
/// clock seam added) or `p4a_statements.tsv` (on the change's) to
/// `P4A_ANSWERS_OUT` / `P4A_STATEMENTS_OUT`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P4a lines"]
async fn regenerate_p4a_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (anchor, rec) = p4a_subject().await;
    if let Ok(p) = std::env::var("P4A_ANSWERS_OUT") {
        std::fs::write(p, p4a_answers_text(rec)).expect("write the answers");
    }
    if let Ok(p) = std::env::var("P4A_STATEMENTS_OUT") {
        std::fs::write(p, p4a_statements_text(*anchor, rec)).expect("write the statements");
    }
}

// ===== P4a2 (plan-P4a2 §A): shape B nodes whose members are read inside the statement =====

/// plan-P4a2 §A's C2 cases: `w_total`'s 300 series in one job, its label
/// cache short (the split lookup runs, or is skipped where the range
/// passes the cache's hour), and the name-less 6d set.
fn p4a2_cases(anchor: i64) -> Vec<P4aCase> {
    let new_case = |id, query, params, short, budgets| P4aCase {
        id,
        query,
        params,
        short,
        budgets,
        max_series: None,
    };
    let at = || cc_instant(anchor - 2 * HOUR);
    let r1h = || cc_range(anchor - 2 * HOUR, HOUR, MIN);
    let r2h = || cc_range(anchor, 2 * HOUR, MIN);
    let g6d = r#"max by (instance) ({job="x",instance=~".+"})"#;
    let mut cases = vec![
        new_case(
            "7wo",
            "max by (job) (w_total)",
            at(),
            true,
            &[0, 1, 5_999, 6_000][..],
        ),
        new_case("7wi", "max by (i) (w_total)", at(), true, &[]),
        new_case("7wc", "count(w_total)", at(), true, &[]),
        new_case("7wg", "group by (job) (w_total)", at(), true, &[]),
        new_case("7wname", "max by (__name__) (w_total)", at(), true, &[]),
        new_case(
            "7wn",
            r#"min by (job) (w_total{i=~"1.*"})"#,
            at(),
            true,
            &[],
        ),
        new_case("7wm", r#"min by (job) (w_total{i!="5"})"#, at(), true, &[]),
        new_case("7wnest", "count(max by (job) (w_total))", at(), true, &[]),
        new_case(
            "7wr",
            "max by (job) (w_total)",
            r1h(),
            true,
            &[60, 61, 77_999, 78_000],
        ),
        new_case(
            "7wri",
            "count by (i) (w_total)",
            r1h(),
            true,
            &[299, 300, 77_999, 78_000],
        ),
        new_case(
            "7wf",
            "count by (i) (w_total)",
            cc_range(anchor - 2 * HOUR, HOUR, 1_000),
            true,
            &[],
        ),
        new_case("7wsk", "max by (job) (w_total)", r2h(), true, &[]),
        new_case("7wskc", "count(w_total)", r2h(), true, &[]),
        new_case("7wski", "count by (i) (w_total)", r2h(), true, &[]),
        new_case("6d", g6d, cc_instant(anchor), false, &[3, 4, 79, 80]),
        new_case("6dr", g6d, r2h(), false, &[]),
        new_case(
            "6drj",
            r#"max by (job) ({job="x",instance=~".+"})"#,
            r2h(),
            false,
            &[],
        ),
    ];
    // T-P4a2-3: the lookup has no series cap.
    for (id, from) in [("7wo-ms299", 0), ("7wsk-ms299", 11)] {
        let uncapped = &cases[from];
        let case = P4aCase {
            id,
            query: uncapped.query,
            params: uncapped.params.clone(),
            short: true,
            budgets: &[],
            max_series: Some(299),
        };
        cases.push(case);
    }
    cases
}

/// Every P4a2 case's runs, keyed by [`p4a_key`], and the anchor.
async fn p4a2_record() -> (i64, std::collections::BTreeMap<String, P4aOut>) {
    let anchor = cc_text_anchor().await;
    let fixture = CC_FULL_TEXT.lease("p4a2_", anchor).await;
    let slot = cc_slot(&fixture).await;
    let warm = cc_cache_at(&fixture, 16 * 24 * HOUR, anchor + MIN).await;
    let short = cc_cache_at(&fixture, HOUR, anchor + MIN).await;
    let out = p4a_runs(&fixture, anchor, &p4a2_cases(anchor), &warm, &short, &slot).await;
    if std::env::var("P4A_KEEP").is_err() {
        CC_FULL_TEXT.release(&fixture).await;
    }
    (anchor, out)
}

static P4A2_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P4aOut>)> =
    tokio::sync::OnceCell::const_new();

async fn p4a2_subject() -> &'static (i64, std::collections::BTreeMap<String, P4aOut>) {
    P4A2_RECORD.get_or_init(p4a2_record).await
}

/// plan-P4a2 §A's charge and statement count, a case (both tenants).
fn p4a2_declared(id: &str) -> Option<(u64, usize)> {
    Some(match id {
        "7wo" | "7wc" | "7wg" | "7wname" | "7wnest" | "7wm" | "7wn" | "7wo-ms299" => (1, 2),
        "7wi" => (300, 2),
        "7wr" => (61, 2),
        "7wri" | "7wf" => (300, 3),
        "7wsk" | "7wsk-ms299" => (121, 1),
        "7wskc" => (1, 1),
        "7wski" => (300, 2),
        "6d" => (4, 1),
        "6dr" => (4, 2),
        "6drj" => (1, 1),
        _ => return None,
    })
}

/// The explained run's stage names, in order (its plan's lines after them
/// left out).
fn p4a2_stage_names(explain: &str) -> Vec<String> {
    let stages = explain.split("\nSome(").next().unwrap_or(explain);
    stages
        .lines()
        .filter_map(|line| {
            line.trim()
                .strip_prefix("name: \"")
                .and_then(|r| r.strip_suffix("\","))
                .map(str::to_string)
        })
        .collect()
}

/// Every P4a2 run's statements, capped or not, and each uncapped run's
/// explain, the anchor's numbers and dates as tokens: what
/// `p4a2_statements.tsv` holds.
fn p4a2_statements_text(anchor: i64, rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    cc_text(&p4a_runs_text(rec.iter()), anchor)
}

/// [`p4a_answers_text`] with each answer past 64 KiB written as its line
/// count and the sha256 of its text: what `p4a2_answers.tsv` holds.
fn p4a2_answers_text(rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    use sha2::Digest;
    let mut text = String::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let answer = if outcome.answer.len() > 64 * 1024 {
            let digest: String = sha2::Sha256::digest(outcome.answer.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            format!("{} lines, sha256 {digest}", outcome.answer.lines().count())
        } else {
            outcome.answer.clone()
        };
        text.push_str(&format!("=== {key}\t{}\n{answer}\n", outcome.status));
    }
    text
}

/// Writes the P4a2 record's answers, statements and a per-run summary to
/// `P4A2_ANSWERS_OUT`, `P4A2_STATEMENTS_OUT`, `P4A2_SUMMARY_OUT`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P4a2 lines"]
async fn regenerate_p4a2_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (anchor, rec) = p4a2_subject().await;
    if let Ok(p) = std::env::var("P4A2_ANSWERS_OUT") {
        std::fs::write(p, p4a2_answers_text(rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P4A2_STATEMENTS_OUT") {
        std::fs::write(p, p4a2_statements_text(*anchor, rec)).expect("write");
    }
    if let Ok(path) = std::env::var("P4A2_SUMMARY_OUT") {
        let mut text = String::new();
        for (key, outcome) in rec {
            text.push_str(&format!(
                "{key}\t{}\t{}\t{}\t{:?}\n",
                outcome.status,
                outcome.charge,
                outcome.sent.len(),
                p4a2_stage_names(&outcome.explain)
            ));
        }
        std::fs::write(path, text).expect("write");
    }
}

/// **T-P4a2-1**: §A's cases, both tenants, at `CC_TEXT_ANCHOR`: the base's
/// answers (`p4a2_answers.tsv`); §A's charges and statement counts; the
/// stages; the sent statements with their settings and the explain equal
/// `p4a2_statements.tsv` rendered from the run's anchor.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a2_1_a_lookup_node_is_pushed() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p4a2_subject().await;
    let mut failures = Vec::new();
    let answers = p4a2_answers_text(rec);
    let want = include_str!("golden/promql_compiler/p4a2_answers.tsv");
    if let Some(d) = p4a_first_diff(&answers, want) {
        failures.push(format!("p4a2_answers.tsv: {d}"));
    }
    let want = cc_render(
        include_str!("golden/promql_compiler/p4a2_statements.tsv"),
        *anchor,
    );
    // Every run, capped or not (review r10 F1).
    let raw = p4a_runs_text(rec.iter());
    if let Some(d) = p4a_first_diff(&raw, &want) {
        failures.push(format!("p4a2_statements.tsv rendered at {anchor}: {d}"));
    }
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let id = key
            .split('\t')
            .next()
            .unwrap_or("")
            .trim_start_matches("case ");
        let Some((charge, statements)) = p4a2_declared(id) else {
            failures.push(format!("{key}: no declared row"));
            continue;
        };
        if (outcome.status.as_str(), outcome.charge, outcome.sent.len())
            != ("ok", charge, statements)
        {
            failures.push(format!(
                "{key}: {} {} in {} statements, want ok {charge} in {statements}",
                outcome.status,
                outcome.charge,
                outcome.sent.len()
            ));
        }
        let stages = p4a2_stage_names(&outcome.explain);
        let fetches = stages.iter().filter(|s| *s == "grouped_fetch").count();
        let follow = matches!(id, "7wri" | "7wf" | "7wski" | "6dr");
        if stages.iter().any(|s| s == "sample_fetch") || fetches != 1 + usize::from(follow) {
            failures.push(format!("{key}: stages {stages:?}"));
        }
        // The explained run sends what the plain run sends, settings included,
        // so the golden's record of the plain run stands for both.
        if outcome.explain_sent.is_empty() || outcome.explain_sent != outcome.sent {
            failures.push(format!(
                "{key}: the explained run sent {} statements, not the plain run's {}",
                outcome.explain_sent.len(),
                outcome.sent.len()
            ));
        }
        let noted = outcome
            .explain
            .matches("sent: every group has one member")
            .count();
        if noted != usize::from(follow) {
            failures.push(format!("{key}: {noted} follow-up notes"));
        }
    }
    assert!(failures.is_empty(), "T-P4a2-1:\n{}", failures.join("\n"));
}

/// **T-P4a2-2**: §3.3's caps, both tenants: answered at a cap at least the
/// charge, else exactly `MetricSamples { cap }`; an answered cap's answer
/// equals the uncapped run's; every capped run, answered or refused, sends
/// the uncapped run's statements with their settings (T-P4a2-1 also
/// compares them with the golden).
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a2_2_the_refusal_moves_with_the_charge() {
    if skipping() {
        return;
    }
    let (_, rec) = p4a2_subject().await;
    let mut failures = Vec::new();
    let mut seen = 0;
    for (key, outcome) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
        let fields: Vec<&str> = key.split('\t').collect();
        let id = fields[0].trim_start_matches("case ");
        let org = fields[1].trim_start_matches("tenant ").trim_matches('\'');
        let cap: u64 = fields[2]
            .trim_start_matches("max_samples ")
            .parse()
            .expect("a cap");
        let (charge, _) = p4a2_declared(id).expect("a declared case");
        let ok = cap >= charge;
        let want = if ok {
            "ok".to_string()
        } else {
            format!("MetricSamples {{ cap: {cap} }}")
        };
        seen += 1;
        if outcome.status != want {
            failures.push(format!("{key}: {}, want {want}", outcome.status));
        }
        let plain = &rec[&p4a_key(id, org, None)];
        if ok && outcome.answer != plain.answer {
            failures.push(format!("{key}: its answer differs from the uncapped run's"));
        }
        // A cap moves only where the request stops reading: every capped
        // run, answered or refused, sends the uncapped run's statements.
        if outcome.sent.is_empty() || outcome.sent != plain.sent {
            failures.push(format!(
                "{key}: {} statements, not the uncapped run's {} with their settings",
                outcome.sent.len(),
                plain.sent.len()
            ));
        }
    }
    if seen != 2 * 16 {
        failures.push(format!("{seen} budget runs"));
    }
    assert!(failures.is_empty(), "T-P4a2-2:\n{}", failures.join("\n"));
}

/// **T-P4a2-3**: a lookup's statement R has no series cap: 7wo and 7wsk at
/// `cache_max_series` 299 answer as at the engine's cap, pushed.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4a2_3_the_lookup_has_no_series_cap() {
    if skipping() {
        return;
    }
    let (_, rec) = p4a2_subject().await;
    let mut failures = Vec::new();
    for (capped, plain) in [("7wo-ms299", "7wo"), ("7wsk-ms299", "7wsk")] {
        for org in CC_TENANTS {
            let outcome = &rec[&p4a_key(capped, org, None)];
            let params = &rec[&p4a_key(plain, org, None)];
            let stages = p4a2_stage_names(&outcome.explain);
            if outcome.status != "ok"
                || outcome.answer != params.answer
                || !stages.iter().any(|s| s == "grouped_fetch")
                || stages.iter().any(|s| s == "sample_fetch")
            {
                failures.push(format!("{capped} '{org}': {} {stages:?}", outcome.status));
            }
        }
    }
    assert!(failures.is_empty(), "T-P4a2-3:\n{}", failures.join("\n"));
}

// ===== P2 (plan-P2 §A, §A.1, §A.2): a pushed join's matching error from its first bad step =====

/// Series `index` of `metric` with `labels`, sampled every 15 s from `first`
/// to `last`.
fn p2_series(metric: &'static str, index: usize, labels: &str, first: i64, last: i64) -> CcSeries {
    CcSeries {
        metric,
        index,
        labels: labels.to_string(),
        value_type: 0,
        first,
        last,
    }
}

/// Lands `series`, a metric's together, in both tenants: registered in one
/// statement, each metric's samples in one; value `n * (base + s)` with
/// `base` 3 in `''` and 5 in `t2`.
async fn p2_land(fixture: &Fixture, series: &[CcSeries]) {
    for (org, base) in CC_TENANTS.iter().zip([3, 5]) {
        cc_register(fixture, org, series).await;
        for metric in series.chunk_by(|left, right| left.metric == right.metric) {
            let value = format!("toFloat64(n * ({base} + s))");
            cc_land_samples(fixture, org, metric, &value, "1").await;
        }
    }
}

async fn p2_extra(fixture: &Fixture) {
    let (lo, hi) = (fixture.lo + CC_SCRAPE, fixture.hi);
    let series = [
        p2_series("pl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series("pl_total", 1, r#"{"i":"b","job":"x"}"#, hi - 90 * MIN, hi),
        p2_series("ql_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series("ql_total", 1, r#"{"i":"b","job":"x"}"#, hi - 40 * MIN, hi),
        p2_series("rl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series("sl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series(
            "sl_total",
            1,
            r#"{"i":"b","job":"x"}"#,
            hi - 80 * MIN,
            hi - 60 * MIN,
        ),
        p2_series("sl_total", 2, r#"{"i":"c","job":"x"}"#, hi - 50 * MIN, hi),
        p2_series("gl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series("gl_total", 1, r#"{"i":"z","job":"y"}"#, lo, hi),
        p2_series("pm_total", 0, r#"{"i":"a","k":"1"}"#, lo, hi),
        p2_series("pm_total", 1, r#"{"i":"b","k":"1"}"#, lo, hi),
        p2_series("pm_total", 2, r#"{"i":"c","k":"2"}"#, lo, hi),
        p2_series("qm_total", 0, r#"{"i":"x","k":"1"}"#, lo, hi),
        p2_series("qm_total", 1, r#"{"i":"y","k":"2"}"#, lo, hi),
        p2_series("qm_total", 2, r#"{"i":"z","k":"2"}"#, lo, hi),
        p2_series("qn_total", 0, r#"{"i":"u","k":"1"}"#, lo, hi),
        p2_series("qn_total", 1, r#"{"i":"v","k":"1"}"#, lo, hi),
        p2_series("qn_total", 2, r#"{"i":"y","k":"2"}"#, lo, hi),
        p2_series("qn_total", 3, r#"{"i":"z","k":"2"}"#, lo, hi),
        // The cache-gap cases' cached series.
        p2_series("ge_total", 0, r#"{"i":"z","job":"y"}"#, lo, hi),
        p2_series("gr_total", 0, r#"{"i":"z","job":"y"}"#, lo, hi),
        p2_series("gx_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi),
        p2_series("gx_total", 1, r#"{"i":"b","job":"x"}"#, hi - 40 * MIN, hi),
        p2_series("gx_total", 2, r#"{"i":"z","job":"y"}"#, lo, hi),
    ];
    p2_land(fixture, &series).await;
}

/// Written after the cache's pass: series its lists do not hold.
async fn p2_late(fixture: &Fixture) {
    let hi = fixture.hi;
    let series = [
        p2_series("gl_total", 2, r#"{"i":"b","job":"x"}"#, hi - 30 * MIN, hi),
        p2_series("ge_total", 1, r#"{"i":"a","job":"x"}"#, hi - 30 * MIN, hi),
        p2_series("gr_total", 1, r#"{"i":"a","job":"x"}"#, hi - 30 * MIN, hi),
        p2_series("gr_total", 2, r#"{"i":"b","job":"x"}"#, hi - 30 * MIN, hi),
        p2_series("gx_total", 3, r#"{"i":"c","job":"x"}"#, hi - 60 * MIN, hi),
    ];
    p2_land(fixture, &series).await;
}

/// One P2 case: its id, query, grid, cache and the read it asserts.
struct P2Case {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    cache: P2Cache,
    route: CcRoute,
}

/// Which cache a P2 case reads: the warm one; one whose window misses the
/// query's, so both sides are looked up (p1short); one admitting 299
/// series a selector, so `w_total`'s 300 are looked up (plk).
#[derive(Clone, Copy, PartialEq, Eq)]
enum P2Cache {
    Warm,
    Short,
    Capped,
}

/// plan-P2 §A and §A.1: every case, at the anchor `end`.
fn p2_cases(end: i64) -> Vec<P2Case> {
    let two_h = || cc_range(end, 2 * HOUR, MIN);
    let two_days = || cc_range(end, 48 * HOUR, 12 * MIN);
    let mk = |id: &'static str,
              query: &'static str,
              params: MetricQueryParams,
              cache: P2Cache,
              route: CcRoute| P2Case {
        id,
        query,
        params,
        cache,
        route,
    };
    use CcRoute::{Raw, Unchecked};
    use P2Cache::{Capped, Short, Warm};
    vec![
        mk(
            "p1",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1i",
            r#"sum(rate(m_total{job="x"}[5m]) / ignoring(i) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1l",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) group_left rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1r",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) group_right rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1inst",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        mk(
            "p1lvl",
            r#"sum(rate(m_total{job="x"}[12m]) / on(job) rate(n_total{job="x"}[12m]))"#,
            two_days(),
            Warm,
            Unchecked,
        ),
        mk(
            "p1by",
            r#"sum by (i) (rate(m_total{job="x"}[5m]) - on(job) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1irate",
            r#"sum(irate(m_total{job="x"}[5m]) / on(job) increase(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p2",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p2inst",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            cc_instant(end),
            Warm,
            Raw,
        ),
        mk(
            "p2c",
            r#"count(rate(m_total{job="x"}[5m]) > on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p2b",
            r#"sum(rate(m_total{job="x"}[5m]) > bool on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p2t",
            r#"sum(rate(m_total{job="x",i=~"f|g"}[5m]) / on(job) rate(n_total{job="x",i="f"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p3",
            r#"sum(rate(m_total{job="x"}[5m]) * on(job) group_left(i) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p3r",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) * on(job) group_right(i) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pl",
            r#"sum(rate(pl_total{job="x"}[5m]) / on(job) rate(ql_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "ps",
            r#"sum(rate(rl_total{job="x"}[5m]) / on(job) rate(sl_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pg",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) / on(job) rate(gl_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pg2",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) / on(job) rate(gl_total{job="x"}[5m])) + sum(rate(gl_total{job="x"}[5m]) / on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pgL",
            r#"sum(rate(gl_total{job="x"}[5m]) / on(job) rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pgLR",
            r#"sum(rate(gl_total{job="x"}[5m]) / on(job) irate(gl_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pge",
            r#"sum(rate(ge_total{job="x"}[5m]) / on() rate(m_total{job="x",i=~"a|b"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pgr",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) / on(job) rate(gr_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pgb",
            r#"sum(rate(ge_total{job="x"}[5m]) / on() rate(gr_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pgx",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) / on(job) rate(gx_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "ph",
            r#"sum(rate(h[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Unchecked,
        ),
        mk(
            "pk",
            r#"sum(rate(pm_total[5m]) / on(k) rate(qm_total[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pk2",
            r#"sum(rate(pm_total[5m]) / on(k) rate(qn_total[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pn2",
            r#"sum(rate(rl_total{job="x"}[5m]) / on(job) rate(sl_total{job="x"}[5m])) + sum(rate(pl_total{job="x"}[5m]) / on(job) rate(ql_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pw",
            r#"sum(rate(w_total{job="w"}[5m]) / on(job) rate(w_total[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "p1short",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Short,
            Raw,
        ),
        mk(
            "plk",
            r#"sum(rate(m_total{job="x",i="a"}[5m]) / on() rate(w_total[5m]))"#,
            two_h(),
            Capped,
            Raw,
        ),
        mk(
            "pok",
            r#"sum by (i) (rate(m_total{job="x"}[5m]) * on(i) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pokl",
            r#"sum(rate(m_total{job="x"}[5m]) * on(job) group_left rate(n_total{job="x",i="a"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pok2",
            r#"sum(rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x",i="a"}[5m])) + sum(rate(m_total{job="x"}[5m]) * on(i) rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            Raw,
        ),
        mk(
            "pnp",
            r#"rate(m_total{job="x"}[5m]) / on(job) rate(n_total{job="x"}[5m])"#,
            two_h(),
            Warm,
            Unchecked,
        ),
    ]
}
/// plan-P2 §A's and §A.1's statement counts after the change: `(case,
/// tenant '', tenant 't2')`.
const P2_STATEMENTS: [(&str, usize, usize); 36] = [
    ("p1", 2, 2),
    ("p1i", 2, 2),
    ("p1l", 2, 2),
    ("p1r", 2, 2),
    ("p1inst", 2, 2),
    ("p1lvl", 3, 3),
    ("p1by", 2, 2),
    ("p1irate", 2, 2),
    ("p2", 2, 2),
    ("p2inst", 2, 2),
    ("p2c", 2, 2),
    ("p2b", 2, 2),
    ("p2t", 1, 2),
    ("p3", 2, 2),
    ("p3r", 2, 2),
    ("pl", 2, 2),
    ("ps", 2, 2),
    ("pg", 4, 4),
    ("pg2", 8, 8),
    ("pgL", 4, 4),
    ("pgLR", 4, 4),
    ("pge", 3, 3),
    ("pgr", 3, 3),
    ("pgb", 0, 0),
    ("pgx", 4, 4),
    ("ph", 3, 3),
    ("pk", 2, 2),
    ("pk2", 2, 2),
    ("pn2", 4, 4),
    ("pw", 2, 2),
    ("p1short", 2, 2),
    ("plk", 2, 2),
    ("pok", 1, 1),
    ("pokl", 1, 1),
    ("pok2", 3, 3),
    ("pnp", 1, 1),
];

/// plan-P2 §A.2: each form's sample caps, run in both tenants: below the
/// node's charge `R`, at it, and at each tenant's `R + F − 1` and `R + F`.
const P2_CAPS: [(&str, &[u64]); 32] = [
    ("p1", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p1i", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p1l", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p1r", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p1inst", &[1, 2, 481, 482, 561, 562]),
    ("p1lvl", &[121, 122, 499, 500, 559, 560]),
    ("p1by", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p1irate", &[121, 122, 6361, 6362, 7401, 7402]),
    ("p2", &[121, 122, 3761, 3762, 4281, 4282]),
    ("p2inst", &[1, 2, 281, 282, 321, 322]),
    ("p2c", &[121, 122, 3761, 3762, 4281, 4282]),
    ("p2b", &[121, 122, 3761, 3762, 4281, 4282]),
    ("p2t", &[121, 122, 1681, 1682]),
    ("p3", &[121, 122, 3761, 3762, 4281, 4282]),
    ("p3r", &[121, 122, 3761, 3762, 4281, 4282]),
    ("pl", &[121, 122, 1683, 1684]),
    ("ps", &[121, 122, 1443, 1444]),
    ("pg", &[121, 122, 1161, 1162]),
    ("pg2", &[243, 244, 2323, 2324]),
    ("pgL", &[121, 122, 1161, 1162]),
    ("pgLR", &[121, 122, 1161, 1162]),
    ("pge", &[30, 31, 1070, 1071]),
    ("pgr", &[30, 31, 550, 551]),
    ("pgx", &[121, 122, 1322, 1323]),
    ("ph", &[121, 122, 3761, 3762, 4281, 4282]),
    ("pk", &[121, 122, 3241, 3242]),
    ("pk2", &[121, 122, 3761, 3762]),
    ("pn2", &[243, 244, 3127, 3128]),
    ("pw", &[121, 122, 312_121, 312_122]),
    ("pok2", &[243, 244, 3883, 3884, 4403, 4404]),
    ("p1short", &[121, 122, 6361, 6362, 7401, 7402]),
    ("plk", &[121, 122, 156_641, 156_642]),
];

/// **T-P2-C**'s fixed list, after the change: `case, cap, tenant, outcome,
/// statements`; the outcome `MetricSamples`, the matching error's kind
/// (`match:m2m`, `match:m2o`, `match:grp`) or `ok:<charge>`.
const P2_CAP_WANT: &str = "\
p1	121	''	MetricSamples	1\n\
p1	121	't2'	MetricSamples	1\n\
p1	122	''	match:m2m	2\n\
p1	122	't2'	match:m2m	2\n\
p1	6361	''	match:m2m	2\n\
p1	6361	't2'	match:m2m	2\n\
p1	6362	''	match:m2m	2\n\
p1	6362	't2'	match:m2m	2\n\
p1	7401	''	match:m2m	2\n\
p1	7401	't2'	match:m2m	2\n\
p1	7402	''	match:m2m	2\n\
p1	7402	't2'	match:m2m	2\n\
p1i	121	''	MetricSamples	1\n\
p1i	121	't2'	MetricSamples	1\n\
p1i	122	''	match:m2m	2\n\
p1i	122	't2'	match:m2m	2\n\
p1i	6361	''	match:m2m	2\n\
p1i	6361	't2'	match:m2m	2\n\
p1i	6362	''	match:m2m	2\n\
p1i	6362	't2'	match:m2m	2\n\
p1i	7401	''	match:m2m	2\n\
p1i	7401	't2'	match:m2m	2\n\
p1i	7402	''	match:m2m	2\n\
p1i	7402	't2'	match:m2m	2\n\
p1l	121	''	MetricSamples	1\n\
p1l	121	't2'	MetricSamples	1\n\
p1l	122	''	match:m2m	2\n\
p1l	122	't2'	match:m2m	2\n\
p1l	6361	''	match:m2m	2\n\
p1l	6361	't2'	match:m2m	2\n\
p1l	6362	''	match:m2m	2\n\
p1l	6362	't2'	match:m2m	2\n\
p1l	7401	''	match:m2m	2\n\
p1l	7401	't2'	match:m2m	2\n\
p1l	7402	''	match:m2m	2\n\
p1l	7402	't2'	match:m2m	2\n\
p1r	121	''	MetricSamples	1\n\
p1r	121	't2'	MetricSamples	1\n\
p1r	122	''	match:m2m	2\n\
p1r	122	't2'	match:m2m	2\n\
p1r	6361	''	match:m2m	2\n\
p1r	6361	't2'	match:m2m	2\n\
p1r	6362	''	match:m2m	2\n\
p1r	6362	't2'	match:m2m	2\n\
p1r	7401	''	match:m2m	2\n\
p1r	7401	't2'	match:m2m	2\n\
p1r	7402	''	match:m2m	2\n\
p1r	7402	't2'	match:m2m	2\n\
p1inst	1	''	MetricSamples	1\n\
p1inst	1	't2'	MetricSamples	1\n\
p1inst	2	''	match:m2m	2\n\
p1inst	2	't2'	match:m2m	2\n\
p1inst	481	''	match:m2m	2\n\
p1inst	481	't2'	match:m2m	2\n\
p1inst	482	''	match:m2m	2\n\
p1inst	482	't2'	match:m2m	2\n\
p1inst	561	''	match:m2m	2\n\
p1inst	561	't2'	match:m2m	2\n\
p1inst	562	''	match:m2m	2\n\
p1inst	562	't2'	match:m2m	2\n\
p1lvl	121	''	MetricSamples	3\n\
p1lvl	121	't2'	MetricSamples	3\n\
p1lvl	122	''	MetricSamples	3\n\
p1lvl	122	't2'	MetricSamples	3\n\
p1lvl	499	''	match:m2m	3\n\
p1lvl	499	't2'	match:m2m	3\n\
p1lvl	500	''	match:m2m	3\n\
p1lvl	500	't2'	match:m2m	3\n\
p1lvl	559	''	match:m2m	3\n\
p1lvl	559	't2'	match:m2m	3\n\
p1lvl	560	''	match:m2m	3\n\
p1lvl	560	't2'	match:m2m	3\n\
p1by	121	''	MetricSamples	1\n\
p1by	121	't2'	MetricSamples	1\n\
p1by	122	''	match:m2m	2\n\
p1by	122	't2'	match:m2m	2\n\
p1by	6361	''	match:m2m	2\n\
p1by	6361	't2'	match:m2m	2\n\
p1by	6362	''	match:m2m	2\n\
p1by	6362	't2'	match:m2m	2\n\
p1by	7401	''	match:m2m	2\n\
p1by	7401	't2'	match:m2m	2\n\
p1by	7402	''	match:m2m	2\n\
p1by	7402	't2'	match:m2m	2\n\
p1irate	121	''	MetricSamples	1\n\
p1irate	121	't2'	MetricSamples	1\n\
p1irate	122	''	match:m2m	2\n\
p1irate	122	't2'	match:m2m	2\n\
p1irate	6361	''	match:m2m	2\n\
p1irate	6361	't2'	match:m2m	2\n\
p1irate	6362	''	match:m2m	2\n\
p1irate	6362	't2'	match:m2m	2\n\
p1irate	7401	''	match:m2m	2\n\
p1irate	7401	't2'	match:m2m	2\n\
p1irate	7402	''	match:m2m	2\n\
p1irate	7402	't2'	match:m2m	2\n\
p2	121	''	MetricSamples	1\n\
p2	121	't2'	MetricSamples	1\n\
p2	122	''	match:m2o	2\n\
p2	122	't2'	match:m2o	2\n\
p2	3761	''	match:m2o	2\n\
p2	3761	't2'	match:m2o	2\n\
p2	3762	''	match:m2o	2\n\
p2	3762	't2'	match:m2o	2\n\
p2	4281	''	match:m2o	2\n\
p2	4281	't2'	match:m2o	2\n\
p2	4282	''	match:m2o	2\n\
p2	4282	't2'	match:m2o	2\n\
p2inst	1	''	MetricSamples	1\n\
p2inst	1	't2'	MetricSamples	1\n\
p2inst	2	''	match:m2o	2\n\
p2inst	2	't2'	match:m2o	2\n\
p2inst	281	''	match:m2o	2\n\
p2inst	281	't2'	match:m2o	2\n\
p2inst	282	''	match:m2o	2\n\
p2inst	282	't2'	match:m2o	2\n\
p2inst	321	''	match:m2o	2\n\
p2inst	321	't2'	match:m2o	2\n\
p2inst	322	''	match:m2o	2\n\
p2inst	322	't2'	match:m2o	2\n\
p2c	121	''	MetricSamples	1\n\
p2c	121	't2'	MetricSamples	1\n\
p2c	122	''	match:m2o	2\n\
p2c	122	't2'	match:m2o	2\n\
p2c	3761	''	match:m2o	2\n\
p2c	3761	't2'	match:m2o	2\n\
p2c	3762	''	match:m2o	2\n\
p2c	3762	't2'	match:m2o	2\n\
p2c	4281	''	match:m2o	2\n\
p2c	4281	't2'	match:m2o	2\n\
p2c	4282	''	match:m2o	2\n\
p2c	4282	't2'	match:m2o	2\n\
p2b	121	''	MetricSamples	1\n\
p2b	121	't2'	MetricSamples	1\n\
p2b	122	''	match:m2o	2\n\
p2b	122	't2'	match:m2o	2\n\
p2b	3761	''	match:m2o	2\n\
p2b	3761	't2'	match:m2o	2\n\
p2b	3762	''	match:m2o	2\n\
p2b	3762	't2'	match:m2o	2\n\
p2b	4281	''	match:m2o	2\n\
p2b	4281	't2'	match:m2o	2\n\
p2b	4282	''	match:m2o	2\n\
p2b	4282	't2'	match:m2o	2\n\
p2t	121	''	MetricSamples	1\n\
p2t	121	't2'	MetricSamples	1\n\
p2t	122	''	ok:122	1\n\
p2t	122	't2'	match:m2o	2\n\
p2t	1681	''	ok:122	1\n\
p2t	1681	't2'	match:m2o	2\n\
p2t	1682	''	ok:122	1\n\
p2t	1682	't2'	match:m2o	2\n\
p3	121	''	MetricSamples	1\n\
p3	121	't2'	MetricSamples	1\n\
p3	122	''	match:grp	2\n\
p3	122	't2'	match:grp	2\n\
p3	3761	''	match:grp	2\n\
p3	3761	't2'	match:grp	2\n\
p3	3762	''	match:grp	2\n\
p3	3762	't2'	match:grp	2\n\
p3	4281	''	match:grp	2\n\
p3	4281	't2'	match:grp	2\n\
p3	4282	''	match:grp	2\n\
p3	4282	't2'	match:grp	2\n\
p3r	121	''	MetricSamples	1\n\
p3r	121	't2'	MetricSamples	1\n\
p3r	122	''	match:grp	2\n\
p3r	122	't2'	match:grp	2\n\
p3r	3761	''	match:grp	2\n\
p3r	3761	't2'	match:grp	2\n\
p3r	3762	''	match:grp	2\n\
p3r	3762	't2'	match:grp	2\n\
p3r	4281	''	match:grp	2\n\
p3r	4281	't2'	match:grp	2\n\
p3r	4282	''	match:grp	2\n\
p3r	4282	't2'	match:grp	2\n\
pl	121	''	MetricSamples	1\n\
pl	121	't2'	MetricSamples	1\n\
pl	122	''	match:m2o	2\n\
pl	122	't2'	match:m2o	2\n\
pl	1683	''	match:m2o	2\n\
pl	1683	't2'	match:m2o	2\n\
pl	1684	''	match:m2o	2\n\
pl	1684	't2'	match:m2o	2\n\
ps	121	''	MetricSamples	1\n\
ps	121	't2'	MetricSamples	1\n\
ps	122	''	match:m2m	2\n\
ps	122	't2'	match:m2m	2\n\
ps	1443	''	match:m2m	2\n\
ps	1443	't2'	match:m2m	2\n\
ps	1444	''	match:m2m	2\n\
ps	1444	't2'	match:m2m	2\n\
pg	121	''	MetricSamples	1\n\
pg	121	't2'	MetricSamples	1\n\
pg	122	''	MetricSamples	4\n\
pg	122	't2'	MetricSamples	4\n\
pg	1161	''	MetricSamples	4\n\
pg	1161	't2'	MetricSamples	4\n\
pg	1162	''	ok:1162	4\n\
pg	1162	't2'	ok:1162	4\n\
pg2	243	''	MetricSamples	2\n\
pg2	243	't2'	MetricSamples	2\n\
pg2	244	''	MetricSamples	8\n\
pg2	244	't2'	MetricSamples	8\n\
pg2	2323	''	MetricSamples	8\n\
pg2	2323	't2'	MetricSamples	8\n\
pg2	2324	''	ok:2324	8\n\
pg2	2324	't2'	ok:2324	8\n\
pgL	121	''	MetricSamples	1\n\
pgL	121	't2'	MetricSamples	1\n\
pgL	122	''	MetricSamples	4\n\
pgL	122	't2'	MetricSamples	4\n\
pgL	1161	''	MetricSamples	4\n\
pgL	1161	't2'	MetricSamples	4\n\
pgL	1162	''	ok:1162	4\n\
pgL	1162	't2'	ok:1162	4\n\
pgLR	121	''	MetricSamples	1\n\
pgLR	121	't2'	MetricSamples	1\n\
pgLR	122	''	MetricSamples	4\n\
pgLR	122	't2'	MetricSamples	4\n\
pgLR	1161	''	MetricSamples	4\n\
pgLR	1161	't2'	MetricSamples	4\n\
pgLR	1162	''	ok:1162	4\n\
pgLR	1162	't2'	ok:1162	4\n\
pge	30	''	MetricSamples	1\n\
pge	30	't2'	MetricSamples	1\n\
pge	31	''	MetricSamples	3\n\
pge	31	't2'	MetricSamples	3\n\
pge	1070	''	MetricSamples	3\n\
pge	1070	't2'	MetricSamples	3\n\
pge	1071	''	ok:1071	3\n\
pge	1071	't2'	ok:1071	3\n\
pgr	30	''	MetricSamples	1\n\
pgr	30	't2'	MetricSamples	1\n\
pgr	31	''	MetricSamples	3\n\
pgr	31	't2'	MetricSamples	3\n\
pgr	550	''	MetricSamples	3\n\
pgr	550	't2'	MetricSamples	3\n\
pgr	551	''	ok:551	3\n\
pgr	551	't2'	ok:551	3\n\
pgx	121	''	MetricSamples	1\n\
pgx	121	't2'	MetricSamples	1\n\
pgx	122	''	MetricSamples	4\n\
pgx	122	't2'	MetricSamples	4\n\
pgx	1322	''	MetricSamples	4\n\
pgx	1322	't2'	MetricSamples	4\n\
pgx	1323	''	match:m2m	4\n\
pgx	1323	't2'	match:m2m	4\n\
ph	121	''	MetricSamples	3\n\
ph	121	't2'	MetricSamples	3\n\
ph	122	''	MetricSamples	3\n\
ph	122	't2'	MetricSamples	3\n\
ph	3761	''	match:m2m	3\n\
ph	3761	't2'	MetricSamples	3\n\
ph	3762	''	match:m2m	3\n\
ph	3762	't2'	MetricSamples	3\n\
ph	4281	''	match:m2m	3\n\
ph	4281	't2'	match:m2m	3\n\
ph	4282	''	match:m2m	3\n\
ph	4282	't2'	match:m2m	3\n\
pk	121	''	MetricSamples	1\n\
pk	121	't2'	MetricSamples	1\n\
pk	122	''	match:m2m	2\n\
pk	122	't2'	match:m2m	2\n\
pk	3241	''	match:m2m	2\n\
pk	3241	't2'	match:m2m	2\n\
pk	3242	''	match:m2m	2\n\
pk	3242	't2'	match:m2m	2\n\
pk2	121	''	MetricSamples	1\n\
pk2	121	't2'	MetricSamples	1\n\
pk2	122	''	match:m2m	2\n\
pk2	122	't2'	match:m2m	2\n\
pk2	3761	''	match:m2m	2\n\
pk2	3761	't2'	match:m2m	2\n\
pk2	3762	''	match:m2m	2\n\
pk2	3762	't2'	match:m2m	2\n\
pn2	243	''	MetricSamples	2\n\
pn2	243	't2'	MetricSamples	2\n\
pn2	244	''	match:m2o	4\n\
pn2	244	't2'	match:m2o	4\n\
pn2	3127	''	match:m2o	4\n\
pn2	3127	't2'	match:m2o	4\n\
pn2	3128	''	match:m2o	4\n\
pn2	3128	't2'	match:m2o	4\n\
pw	121	''	MetricSamples	1\n\
pw	121	't2'	MetricSamples	1\n\
pw	122	''	match:m2m	2\n\
pw	122	't2'	match:m2m	2\n\
pw	312121	''	match:m2m	2\n\
pw	312121	't2'	match:m2m	2\n\
pw	312122	''	match:m2m	2\n\
pw	312122	't2'	match:m2m	2\n\
pok2	243	''	MetricSamples	2\n\
pok2	243	't2'	MetricSamples	2\n\
pok2	244	''	match:m2o	3\n\
pok2	244	't2'	match:m2o	3\n\
pok2	3883	''	match:m2o	3\n\
pok2	3883	't2'	match:m2o	3\n\
pok2	3884	''	match:m2o	3\n\
pok2	3884	't2'	match:m2o	3\n\
pok2	4403	''	match:m2o	3\n\
pok2	4403	't2'	match:m2o	3\n\
pok2	4404	''	match:m2o	3\n\
pok2	4404	't2'	match:m2o	3\n\
p1short	121	''	MetricSamples	1\n\
p1short	121	't2'	MetricSamples	1\n\
p1short	122	''	match:m2m	2\n\
p1short	122	't2'	match:m2m	2\n\
p1short	6361	''	match:m2m	2\n\
p1short	6361	't2'	match:m2m	2\n\
p1short	6362	''	match:m2m	2\n\
p1short	6362	't2'	match:m2m	2\n\
p1short	7401	''	match:m2m	2\n\
p1short	7401	't2'	match:m2m	2\n\
p1short	7402	''	match:m2m	2\n\
p1short	7402	't2'	match:m2m	2\n\
plk	121	''	MetricSamples	1\n\
plk	121	't2'	MetricSamples	1\n\
plk	122	''	match:m2m	2\n\
plk	122	't2'	match:m2m	2\n\
plk	156641	''	match:m2m	2\n\
plk	156641	't2'	match:m2m	2\n\
plk	156642	''	match:m2m	2\n\
plk	156642	't2'	match:m2m	2\n";

/// What one P2 run gave.
#[derive(Default)]
struct P2Out {
    /// The answer's lines: its status (`ok` and the charge, or the error),
    /// annotations and series.
    answer: String,
    /// T-P2-C's outcome.
    outcome: String,
    /// The explained run's stages, `name\tdigest\thead` each; its error
    /// when it failed.
    explain: Vec<String>,
    /// The sent statements of the plain request, `query\tsettings` each,
    /// sorted; the explained request's alike.
    sent: Vec<String>,
    explain_sent: Vec<String>,
}

/// A statement's text with the anchor's numbers and dates as tokens: its
/// sha256's first 12 hex digits.
fn p2_digest(text: &str, anchor: i64) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(cc_text(text, anchor).as_bytes());
    digest.iter().take(6).map(|b| format!("{b:02x}")).collect()
}

/// Whether `query` is a matching node's verdict statement.
fn p2_is_verdict(query: &str) -> bool {
    query.contains("SELECT e1, sig, o[2].3 AS sample, o[1].3 AS duplicate")
}

/// A run's outcome as T-P2-C pins it.
fn p2_outcome(reply: &Result<(u64,), String>) -> String {
    match reply {
        Ok((charge,)) => format!("ok:{charge}"),
        Err(e) if e.contains("MetricSamples") => "MetricSamples".to_string(),
        Err(e) if e.contains("many-to-many matching not allowed") => "match:m2m".to_string(),
        Err(e) if e.contains("many-to-one matching must be explicit") => "match:m2o".to_string(),
        Err(e) if e.contains("grouping labels must ensure unique matches") => {
            "match:grp".to_string()
        }
        Err(e) => format!("err {e}"),
    }
}

/// One run of `case` in `org`, under the sample cap `budget` when given,
/// and without one also its explained run; the statements are read after
/// every run, by `comment`.
#[allow(clippy::too_many_arguments)]
async fn p2_run(
    fixture: &Fixture,
    anchor: i64,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &P2Case,
    org: &str,
    budget: Option<u64>,
    comment: &str,
) -> P2Out {
    let mut cfg = engine_config(&fixture.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = fixture.db.clone();
        let cfg = cfg.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
            .with_now_ms(anchor + MIN)
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    let head = format!("case {}\ttenant '{org}'", case.id);
    let mut out = P2Out::default();
    let plain = engine(comment.to_string())
        .await
        .query_with_facts(&tenant, &expr, &case.params)
        .await;
    let render = |reply: &QueryResult, ann: &pulsus_promql::Annotations| {
        let (variant, series) = cc_series(reply, &case.params);
        format!(
            "{variant}\n{:?}\n{}",
            ann.as_strings(case.query, 10, 10),
            series.join("\n")
        )
    };
    let result = match &plain {
        Ok((reply, ann, facts)) => {
            if case.route == CcRoute::Raw {
                assert_eq!(
                    facts.reads,
                    pulsus_read::metrics::exec::ReadMix::Unrouted,
                    "{head}: a raw read"
                );
            }
            out.answer = format!("ok\t{}\n{}", facts.charged_samples, render(reply, ann));
            Ok((facts.charged_samples,))
        }
        Err(e) => {
            out.answer = format!("err\t{e:?}");
            Err(format!("{e:?}"))
        }
    };
    out.outcome = p2_outcome(&result);
    if budget.is_some() {
        return out;
    }
    match engine(format!("{comment}_e"))
        .await
        .query_explained(&tenant, &expr, &case.params)
        .await
    {
        Ok((reply, ann, explain)) => {
            let Ok((pr, pann, _)) = &plain else {
                panic!("{head}: the explained run answers where the plain run failed")
            };
            assert_eq!(
                render(&reply, &ann),
                render(pr, pann),
                "{head}: explained alike"
            );
            out.explain = explain
                .stages
                .iter()
                .map(|statement| {
                    let text = cc_text(&statement.sql, anchor);
                    let head: String = text.chars().take(40).collect();
                    format!(
                        "{}\t{}\t{}",
                        statement.name,
                        p2_digest(&statement.sql, anchor),
                        head.replace(['\n', '\t'], " ")
                    )
                })
                .collect();
        }
        Err(error) => {
            assert_eq!(
                Err(format!("{error:?}")),
                result.map(|_| ()),
                "{head}: the explained run's error"
            );
            out.explain = vec![format!("err\t{error:?}")];
        }
    }
    out
}

fn p2_key(id: &str, org: &str, budget: Option<u64>) -> String {
    let budget_text = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("case {id}\ttenant '{org}'\t{budget_text}")
}

/// Every P2 run, keyed by [`p2_key`], and the anchor: C2's fixture plus
/// the cases' series, the late ones written after the caches' pass.
async fn p2_record() -> (i64, std::collections::BTreeMap<String, P2Out>) {
    let anchor = cc_text_anchor().await;
    let fixture = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p2"), anchor).await;
    let rows = cc_land(&fixture).await;
    cc_check_rows(&fixture, rows).await;
    p2_extra(&fixture).await;
    cc_levels(&fixture).await;
    let slot = cc_slot(&fixture).await;
    let warm = cc_cache_at(&fixture, 16 * 24 * HOUR, anchor + MIN).await;
    let short = cc_cache_at(&fixture, HOUR, anchor + MIN).await;
    let capped = {
        let mut config = cache_config(&fixture.db);
        config.window_ms = 16 * 24 * HOUR;
        config.cache_max_series = 299;
        let cache = Arc::new(LabelCache::new(
            ChClient::new(shard1_config(&fixture.db))
                .await
                .expect("connect"),
            config,
        ));
        for org in CC_TENANTS {
            cache
                .refresh_tenant_at_for_test(&cc_tenant(org), anchor + MIN)
                .await
                .expect("refresh");
        }
        cache
    };
    p2_late(&fixture).await;
    let prefix = cc_prefix(&fixture);
    let cases = p2_cases(anchor);
    let requests: Vec<(&P2Case, &str, Option<u64>)> = cc_requests(&cases)
        .into_iter()
        .flat_map(|(case, org)| {
            let budgets = P2_CAPS
                .iter()
                .find(|(id, _)| *id == case.id)
                .map_or(&[][..], |(_, b)| *b);
            std::iter::once(None)
                .chain(budgets.iter().copied().map(Some))
                .map(move |budget| (case, org, budget))
        })
        .collect();
    let ran = cc_side_by_side(&requests, async |(case, org, budget)| {
        let cache = match case.cache {
            P2Cache::Warm => &warm,
            P2Cache::Short => &short,
            P2Cache::Capped => &capped,
        };
        let key = p2_key(case.id, org, *budget);
        let comment = format!("{prefix}{}", p2_digest(&key, 0));
        let out = p2_run(&fixture, anchor, cache, &slot, case, org, *budget, &comment).await;
        (key, comment, out)
    })
    .await;
    let log = cc_log(&fixture, &prefix).await;
    let mut out = std::collections::BTreeMap::new();
    for (key, comment, mut run) in ran {
        run.sent = log.lines(&comment);
        run.explain_sent = log.lines(&format!("{comment}_e"));
        out.insert(key, run);
    }
    if std::env::var("P2_KEEP").is_err() {
        drop_database(&fixture.bootstrap, &fixture.db).await;
    } else {
        eprintln!("P2_KEEP: {} kept", fixture.db);
    }
    (anchor, out)
}

static P2_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P2Out>)> =
    tokio::sync::OnceCell::const_new();

async fn p2_subject() -> &'static (i64, std::collections::BTreeMap<String, P2Out>) {
    P2_RECORD.get_or_init(p2_record).await
}

/// What `p2_answers.tsv` holds, the runs without a cap: each answer, the
/// explained run's stages, and each sent statement's digest and settings.
fn p2_answers_text(anchor: i64, rec: &std::collections::BTreeMap<String, P2Out>) -> String {
    let mut text = String::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        text.push_str(&format!("=== {key}\n{}\n-- explain\n", outcome.answer));
        for stage in &outcome.explain {
            text.push_str(stage);
            text.push('\n');
        }
        text.push_str(&format!("-- statements {}\n", outcome.sent.len()));
        for st in &outcome.sent {
            let (query, settings) = st.rsplit_once('\t').expect("query\tsettings");
            text.push_str(&format!("{}\t{settings}\n", p2_digest(query, anchor)));
        }
    }
    text
}

/// The committed record's block for `key`: its answer, stages and sent
/// statements.
fn p2_golden(key: &str) -> (String, Vec<String>, Vec<String>) {
    let want = include_str!("golden/promql_compiler/p2_answers.tsv");
    let block = want
        .split("=== ")
        .find(|b| b.starts_with(&format!("{key}\n")))
        .unwrap_or_else(|| panic!("{key}: no committed block"));
    let body = &block[key.len() + 1..];
    let (answer, rest) = body.split_once("\n-- explain\n").expect("an explain");
    let (explain, sent) = rest.split_once("-- statements ").expect("statements");
    let sent: Vec<String> = sent.lines().skip(1).map(str::to_string).collect();
    (
        answer.to_string(),
        explain.lines().map(str::to_string).collect(),
        sent,
    )
}

/// **T-P2-C2** (plan-P2 §A, §A.1): every case, both tenants, plain and
/// explained, at `CC_TEXT_ANCHOR`: each answer or error equal to the
/// committed record's (`p2_answers.tsv`, the base's); the statements as
/// §A's and §A.1's counts; the plain and explained requests send the same
/// statements, text and settings; every statement but a verdict is one the
/// base sent for the request, by its text's digest and settings; each
/// verdict's settings as the dispatcher's rule gives them; each explain
/// the base's stages with a `match_verdict` stage after each matching
/// decline.
#[tokio::test(flavor = "multi_thread")]
async fn t_p2_c2_a_matching_error_reads_no_side() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p2_subject().await;
    let mut failures = Vec::new();
    for (id, default_count, t2) in P2_STATEMENTS {
        for (org, want_count) in [("", default_count), ("t2", t2)] {
            let key = p2_key(id, org, None);
            let outcome = rec.get(&key).unwrap_or_else(|| panic!("{key}: not run"));
            let (answer, explain, sent) = p2_golden(&key);
            if outcome.answer != answer {
                failures.push(format!(
                    "{key}: the answer\n  got  {}\n  want {answer}",
                    outcome.answer
                ));
            }
            if outcome.sent.len() != want_count {
                failures.push(format!(
                    "{key}: {} statements, want {want_count}",
                    outcome.sent.len()
                ));
            }
            if outcome.sent != outcome.explain_sent {
                failures.push(format!(
                    "{key}: the explained request sent {:?}, the plain {:?}",
                    outcome.explain_sent, outcome.sent
                ));
            }
            // Every statement but a verdict is one the base sent.
            let mut base = sent.clone();
            for st in &outcome.sent {
                let (query, settings) = st.rsplit_once('\t').expect("query\tsettings");
                if p2_is_verdict(query) {
                    for want in [
                        "distributed_product_mode=local",
                        "join_algorithm=hash",
                        "max_memory_usage=",
                    ] {
                        if !settings.contains(want) {
                            failures.push(format!("{key}: a verdict without {want}: {settings}"));
                        }
                    }
                    // The lag guard on every verdict whose sides are
                    // listed; none on a verdict that nests a lookup.
                    let lookup = matches!(id, "p1short" | "plk");
                    if settings.contains("max_replica_delay_for_distributed_queries=") == lookup {
                        failures.push(format!("{key}: a verdict's lag guard: {settings}"));
                    }
                    continue;
                }
                let line = format!("{}\t{settings}", p2_digest(query, *anchor));
                match base.iter().position(|b| *b == line) {
                    Some(i) => {
                        base.remove(i);
                    }
                    None => {
                        failures.push(format!("{key}: a statement the base did not send: {line}"))
                    }
                }
            }
            // The base's stages, a `match_verdict` after each matching
            // decline.
            let mut want_explain = Vec::new();
            for stage in &explain {
                want_explain.push(stage.clone());
                if stage.starts_with("pushed_aggregate\t")
                    && stage.ends_with("\tdeclined: MatchCardinality")
                {
                    want_explain.push("match_verdict".to_string());
                }
            }
            let got_explain: Vec<String> = outcome
                .explain
                .iter()
                .map(|statement| {
                    if statement.starts_with("match_verdict\t") {
                        "match_verdict".to_string()
                    } else {
                        statement.clone()
                    }
                })
                .collect();
            if got_explain != want_explain {
                failures.push(format!(
                    "{key}: the explain\n  got  {got_explain:?}\n  want {want_explain:?}"
                ));
            }
        }
    }
    assert!(failures.is_empty(), "T-P2-C2:\n{}", failures.join("\n"));
}

/// **T-P2-C** (plan-P2 §A.2): each form at its sample caps, both tenants:
/// the outcome and statement count of the fixed list.
#[tokio::test(flavor = "multi_thread")]
async fn t_p2_c_each_cap_band_takes_the_verdict() {
    if skipping() {
        return;
    }
    let (_, rec) = p2_subject().await;
    let mut got = String::new();
    for (id, caps) in P2_CAPS {
        for &cap in caps {
            for org in CC_TENANTS {
                let outcome = rec
                    .get(&p2_key(id, org, Some(cap)))
                    .unwrap_or_else(|| panic!("{id} {cap}: not run"));
                got.push_str(&format!(
                    "{id}\t{cap}\t'{org}'\t{}\t{}\n",
                    outcome.outcome,
                    outcome.sent.len()
                ));
            }
        }
    }
    let mut failures = Vec::new();
    for (got_line, want_line) in got.lines().zip(P2_CAP_WANT.lines()) {
        if got_line != want_line {
            failures.push(format!("  got  {got_line}\n  want {want_line}"));
        }
    }
    assert_eq!(
        got.lines().count(),
        P2_CAP_WANT.lines().count(),
        "T-P2-C: one line a run"
    );
    assert!(failures.is_empty(), "T-P2-C:\n{}", failures.join("\n"));
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P2 record"]
async fn regenerate_p2_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (anchor, rec) = p2_subject().await;
    if let Ok(p) = std::env::var("P2_ANSWERS_OUT") {
        std::fs::write(p, p2_answers_text(*anchor, rec)).expect("write");
    }
    if let Ok(path) = std::env::var("P2_CAPS_OUT") {
        let mut text = String::new();
        for (key, outcome) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
            text.push_str(&format!(
                "{key}\t{}\t{}\n",
                outcome.outcome,
                outcome.sent.len()
            ));
        }
        std::fs::write(path, text).expect("write");
    }
}

// ===== P4b (plan-P4b): a grouped query over a level-routed selector =====

/// plan-P4b §4's `gs`, both tenants (`t2` other values): four series
/// `{i="a"…"d", job="x"}` every 15 s for 6 h; `b` has a 3-minute and a
/// 20-minute gap, `c` a stale marker then 10 minutes empty, `d` 30 minutes
/// of NaN.
async fn p4b_land(fixture: &Fixture) {
    for (tenant_index, org) in CC_TENANTS.iter().enumerate() {
        let tenant_factor = if tenant_index == 0 { 13 } else { 17 };
        let series: Vec<CcSeries> = ["a", "b", "c", "d"]
            .iter()
            .enumerate()
            .map(|(index, name)| CcSeries {
                metric: "gs",
                index,
                labels: format!(r#"{{"i":"{name}","job":"x"}}"#),
                value_type: 0,
                first: fixture.lo + CC_SCRAPE,
                last: fixture.hi,
            })
            .collect();
        cc_register(fixture, org, &series).await;
        let value = format!(
            "multiIf(s = 2 AND n = 1160, reinterpretAsFloat64(toUInt64({})), \
                     s = 3 AND n >= 1240 AND n < 1360, nan, toFloat64(({tenant_factor} * n + s) % 50))",
            pulsus_model::STALE_NAN_BITS
        );
        let keep = "NOT (s = 1 AND ((n >= 840 AND n < 852) OR (n >= 1024 AND n < 1104))) \
                    AND NOT (s = 2 AND n > 1160 AND n < 1200)";
        cc_land_samples(fixture, org, &series, &value, keep).await;
    }
}

/// The 60 s level built to `until`, then the 720 s level, on both shards.
async fn p4b_levels_to(fixture: &Fixture, until: i64) {
    build_level_to(fixture, until).await;
    tokio::join!(
        until_idle_on(&fixture.shard1, &fixture.db, 720),
        until_idle_on(&fixture.shard2, &fixture.db, 720)
    );
    for level in [60, 720] {
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
}

/// One plan-P4b §4 request: its id, query, grid, whether it reads the short
/// cache, and the databases it runs on.
struct P4bCase {
    id: &'static str,
    query: &'static str,
    params: MetricQueryParams,
    short: bool,
    full: bool,
    cut: bool,
}

/// The two databases' names, as keys.
const P4B_DBS: [&str; 2] = ["full", "cut"];

/// plan-P4b §4's requests, by the sweep's ids.
fn p4b_cases(anchor: i64) -> Vec<P4bCase> {
    let new_case = |id, query, params, short, full, cut| P4bCase {
        id,
        query,
        params,
        short,
        full,
        cut,
    };
    let four_h = || cc_range(anchor, 4 * HOUR, MIN);
    let four_h_off = || MetricQueryParams {
        start_ms: anchor - 4 * HOUR + 20_000,
        end_ms: anchor,
        step_ms: 30_000,
        peer_view: None,
    };
    let two_d = || cc_range(anchor, 48 * HOUR, 12 * MIN);
    let two_d_off = || cc_range(anchor, 48 * HOUR, 5 * MIN);
    let b10 = "max by (job) (gs) or count(h)";
    vec![
        new_case("b1", "max by (i) (gs)", four_h(), false, true, true),
        new_case("b2", "max by (i) (gs)", four_h_off(), false, true, true),
        new_case(
            "b3",
            "count by (job) (gs)",
            four_h_off(),
            false,
            true,
            false,
        ),
        new_case("b4", "min by (job) (gs)", two_d(), false, true, false),
        new_case("b5", "max by (i) (gs)", two_d_off(), false, true, true),
        new_case("b6", "group by (i) (gs)", two_d_off(), false, true, false),
        new_case("b7", "count(gs)", four_h(), true, true, false),
        new_case(
            "b8",
            "max by (i) (gs) + on(i) g",
            four_h_off(),
            false,
            true,
            true,
        ),
        new_case("b9", "count(h)", four_h(), false, true, false),
        new_case("b10", b10, four_h(), false, true, false),
        new_case(
            "b11",
            "max by (job) (gs)",
            cc_instant(anchor),
            false,
            true,
            true,
        ),
        new_case(
            "b12",
            "max by (i) (gs) or vector(1)",
            four_h_off(),
            false,
            true,
            true,
        ),
        new_case("b13", "max by (job) (gs)", two_d_off(), false, true, true),
        new_case(
            "b14",
            r#"max by (i) (gs) + on(i) {__name__=~"g",job="x"}"#,
            four_h(),
            false,
            true,
            true,
        ),
        new_case("b15", b10, two_d_off(), false, true, false),
        new_case("b10s", b10, four_h(), true, true, false),
        new_case(
            "b7e",
            r#"count(gs{i="nope"}) or vector(1)"#,
            four_h_off(),
            false,
            true,
            true,
        ),
        new_case(
            "b16",
            "max by (i) (w_total)",
            two_d_off(),
            false,
            true,
            false,
        ),
        new_case("b17", "count by (i) (gs)", four_h_off(), false, true, true),
        new_case("b18", "min by (i) (gs)", two_d(), false, true, true),
        new_case(
            "b11c",
            r#"max by (job) (gs) or sum(rate(m_total{job="x"}[3h]))"#,
            cc_instant(anchor),
            false,
            true,
            true,
        ),
        new_case(
            "b11i",
            "max by (i) (gs)",
            cc_instant(anchor),
            false,
            true,
            true,
        ),
        new_case(
            "b2tail",
            "count by (job) (gs)",
            four_h_off(),
            false,
            true,
            true,
        ),
        new_case(
            "b13tail",
            "max by (job) (gs)",
            two_d_off(),
            false,
            true,
            true,
        ),
        new_case("b5tail", "max by (i) (gs)", two_d_off(), false, true, true),
        new_case(
            "b4gaptail",
            "max by (i) (gs)",
            cc_range(anchor - 96 * MIN, 48 * HOUR, 12 * MIN),
            false,
            true,
            true,
        ),
        new_case("b29", "gs or count(h)", four_h(), true, true, false),
        new_case(
            "bcc",
            "count(max by (i) (gs))",
            four_h(),
            false,
            true,
            false,
        ),
        new_case(
            "wb",
            "max by (job) (w_total)",
            two_d_off(),
            false,
            true,
            false,
        ),
        new_case(
            "wbg",
            "max by (job) (w_total) or count(gs)",
            two_d_off(),
            false,
            true,
            false,
        ),
        new_case(
            "wbi",
            "max by (i) (w_total)",
            two_d_off(),
            false,
            true,
            false,
        ),
        new_case(
            "wbig",
            "max by (i) (w_total) or count(h)",
            two_d_off(),
            false,
            true,
            false,
        ),
        new_case("b10s2", b10, four_h_off(), true, true, false),
        new_case("bg", "group by (job) (gs)", four_h(), false, true, true),
        new_case(
            "b2one",
            "count by (job) (gs)",
            MetricQueryParams {
                start_ms: anchor - 6 * MIN,
                end_ms: anchor - 6 * MIN,
                step_ms: 12 * MIN,
                peer_view: None,
            },
            false,
            true,
            true,
        ),
    ]
}

/// plan-P4b §6's pinned statement caps on `full`, a request and tenant
/// (T-P4b-8, T-P4b-9, T-P4b-12).
fn p4b_pins(id: &str, org: &str) -> &'static [u64] {
    let t2 = org == "t2";
    match (id, t2) {
        ("b1", false) => &[3_000, 3_505, 3_506, 3_600, 3_698, 3_699],
        ("b1", true) => &[3_000, 3_513, 3_514, 3_600, 3_702, 3_703],
        ("b13", false) => &[3_000, 3_700, 3_879, 3_880],
        ("b13", true) => &[3_000, 3_700, 3_883, 3_884],
        ("wbi", false) => &[30_000, 30_300, 30_301, 40_000],
        ("wbi", true) => &[30_000, 30_304, 30_305, 40_000],
        ("wb", _) => &[29_500, 40_000],
        ("wbg", false) => &[
            3_000, 3_516, 3_517, 6_100, 10_000, 16_000, 16_383, 16_384, 29_500, 29_989, 29_990,
            30_100, 30_245, 30_246, 54_000,
        ],
        ("wbg", true) => &[
            3_000, 3_520, 3_521, 6_100, 10_000, 16_000, 16_387, 16_388, 29_500, 29_993, 29_994,
            30_100, 30_249, 30_250, 54_000,
        ],
        ("wbig", false) => &[
            2_500, 3_000, 3_379, 3_380, 6_000, 10_000, 16_000, 16_246, 16_247, 30_000, 30_350,
            30_427, 30_428, 54_000,
        ],
        ("wbig", true) => &[
            2_500, 3_000, 3_383, 3_384, 6_000, 10_000, 16_000, 16_250, 16_251, 30_000, 30_350,
            30_431, 30_432, 54_000,
        ],
        ("b9", false) => &[2_500, 2_989, 2_990, 3_377, 3_378],
        ("b9", true) => &[2_500, 2_997, 2_998, 3_381, 3_382],
        ("b8", false) => &[
            3_000, 3_500, 3_600, 3_698, 3_699, 3_754, 3_760, 3_952, 3_953,
        ],
        ("b8", true) => &[
            3_000, 3_508, 3_600, 3_702, 3_703, 3_762, 3_768, 3_956, 3_957,
        ],
        ("b14", false) => &[1_402, 1_452, 1_453, 3_506, 3_698, 3_699],
        ("b14", true) => &[1_406, 1_456, 1_457, 3_514, 3_702, 3_703],
        ("b10s" | "b10s2", false) => &[
            744, 794, 795, 796, 797, 1_889, 1_890, 2_439, 2_989, 2_990, 3_183, 3_377, 3_378, 3_441,
            3_505, 3_506, 3_691, 3_877, 3_878,
        ],
        ("b10s" | "b10s2", true) => &[
            750, 800, 801, 802, 803, 1_893, 1_894, 2_445, 2_997, 2_998, 3_189, 3_381, 3_382, 3_447,
            3_513, 3_514, 3_697, 3_881, 3_882,
        ],
        ("b29", false) => &[
            744, 794, 795, 796, 797, 1_889, 1_890, 2_439, 2_989, 2_990, 3_183, 3_377, 3_378, 3_441,
            3_505, 3_506,
        ],
        ("b29", true) => &[
            750, 800, 801, 802, 803, 1_893, 1_894, 2_445, 2_997, 2_998, 3_189, 3_381, 3_382, 3_447,
            3_513, 3_514,
        ],
        _ => &[],
    }
}

/// The sample caps a request runs at beside its charge and one below
/// (T-P4b-8).
fn p4b_sample_caps(id: &str) -> &'static [u64] {
    match id {
        "b10s" => &[5_500],
        _ => &[],
    }
}

/// One run's key: database, request, tenant, statement cap, sample cap.
fn p4b_key(db: &str, id: &str, org: &str, scap: Option<u64>, cap: Option<u64>) -> String {
    let text_cap = scap.map_or("-".to_string(), |c| format!("text {c}"));
    let sample_cap = cap.map_or("-".to_string(), |c| format!("max_samples {c}"));
    format!("{db}\t{id}\ttenant '{org}'\t{text_cap}\t{sample_cap}")
}

/// What one run of a request gave.
#[derive(Default, Clone)]
struct P4bOut {
    /// `ok`, `MetricSamples { cap: n }` or the error.
    status: String,
    charge: u64,
    /// The answer: its variant, annotations and series lines.
    answer: String,
    /// Each statement sent, with its kept settings, in send order.
    sent: Vec<(String, String)>,
    /// The executed explain's stages (name, text, note), when it ran.
    stages: Option<Vec<(String, String, Option<String>)>>,
    /// The executed explain's `rollup` and `plans`, or its error.
    rollup: bool,
    plans: String,
    /// The executed explain run's statements, as `sent`.
    explained_sent: Vec<(String, String)>,
    /// Issue #989 step P9: the executed explain run's answer, as `answer`,
    /// and its status, as `status`.
    explained_answer: String,
    explained_status: String,
    /// The explain-only run: its `undetermined`, its stages (name, text),
    /// and its statements (text, the lag settings it carries), or its error.
    undetermined: Vec<String>,
    eo_stages: Vec<(String, String)>,
    eo_statements: Vec<(String, Vec<String>)>,
    eo_status: String,
    /// The statements the explain-only run sent.
    eo_sent: usize,
    /// T-P4b-10: the sent node's forms, on its requests.
    forms: Option<P4bForms>,
}

/// The three replica-lag settings (`one_table_per_access`).
const P4B_LAG: [&str; 3] = [
    "max_replica_delay_for_distributed_queries",
    "fallback_to_stale_replicas_for_distributed_queries",
    "prefer_localhost_replica",
];

/// One run's comments, by role.
struct P4bComments {
    plain: String,
    explained: Option<String>,
    only: Option<String>,
}

/// A request's database and caches.
struct P4bDb {
    fixture: Fixture,
    slot: Arc<LevelSlot>,
    warm: Arc<LabelCache>,
    short: Arc<LabelCache>,
    /// Issue #989 step P9: the user the engine connects as, when not the
    /// default (T-P9-9's, whose query log keeps every statement whole).
    user: Option<String>,
}

/// One run of `case` in `org` on `database` at statement cap `scap` and sample cap
/// `cap`; with `detail`, also its explained and explain-only runs. A tail
/// (an id ending `tail`) is one point at its parent's last step, through
/// `query_whole` and `query_explain_only_whole` with its parent's compile.
#[allow(clippy::too_many_arguments)]
async fn p4b_run(
    database: &P4bDb,
    anchor: i64,
    case: &P4bCase,
    org: &str,
    scap: Option<u64>,
    cap: Option<u64>,
    detail: bool,
    out: &mut P4bOut,
) -> P4bComments {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let comment = format!(
        "{}{}_{}",
        cc_prefix(&database.fixture),
        case.id,
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let cache = if case.short {
        &database.short
    } else {
        &database.warm
    };
    let mut cfg = engine_config(&database.fixture.db);
    if let Some(c) = cap {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(&database.slot);
        let db = database.fixture.db.clone();
        let cfg = cfg.clone();
        let user = database.user.clone();
        async move {
            let conn = match user {
                Some(user) => ChConnConfig {
                    user,
                    ..shard1_config(&db)
                },
                None => shard1_config(&db),
            };
            MetricsEngine::new(ChClient::new(conn).await.expect("connect"), cache, cfg)
                .with_rollup_levels(slot)
                .with_query_log_comment(&comment)
                .with_now_ms(anchor + MIN)
                .with_statement_cap(scap.unwrap_or(pulsus_read::querytext::MAX_QUERY_TEXT_BYTES))
        }
    };
    let expr = parse(case.query).expect("parses");
    let tenant = cc_tenant(org);
    let tail = case.id.ends_with("tail");
    let params = &case.params;
    let last = params.start_ms
        + (params.end_ms - params.start_ms) / params.step_ms.max(1) * params.step_ms;
    let tp = MetricQueryParams {
        start_ms: last,
        end_ms: last,
        step_ms: params.step_ms,
        peer_view: None,
    };
    let answered = if tail { &tp } else { params };
    let plain = {
        let reader = engine(comment.clone()).await;
        if tail {
            let whole = reader.compile_whole(&expr, params);
            reader.query_whole(&tenant, &expr, &whole, &tp).await
        } else {
            reader.query_with_facts(&tenant, &expr, params).await
        }
    };
    match plain {
        Ok((result, ann, facts)) => {
            let (variant, series) = cc_series(&result, answered);
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.answer = format!(
                "{variant}\n{:?}\n{}",
                ann.as_strings(case.query, 10, 10),
                series.join("\n")
            );
        }
        Err(error) => {
            let error = format!("{error:?}");
            out.status = match error.find("MetricSamples") {
                Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {error}"),
            };
        }
    }
    let mut comments = P4bComments {
        plain: comment.clone(),
        explained: None,
        only: None,
    };
    if !detail {
        return comments;
    }
    // A tail runs through `query_whole`, which takes no explain.
    if !tail {
        let ec = format!("{comment}_e");
        match engine(ec.clone())
            .await
            .query_explained(&tenant, &expr, params)
            .await
        {
            Ok((result, ann, explain)) => {
                let (variant, series) = cc_series(&result, answered);
                out.explained_status = "ok".to_string();
                out.explained_answer = format!(
                    "{variant}\n{:?}\n{}",
                    ann.as_strings(case.query, 10, 10),
                    series.join("\n")
                );
                out.stages = Some(
                    explain
                        .stages
                        .iter()
                        .map(|s| (s.name.to_string(), s.sql.clone(), s.note.clone()))
                        .collect(),
                );
                out.rollup = explain.rollup;
                out.plans = serde_json::to_string(&explain.plans).expect("plans");
            }
            Err(error) => {
                out.plans = format!("err {error:?}");
                let error = format!("{error:?}");
                out.explained_status = match error.find("MetricSamples") {
                    Some(i) => error[i..].split(')').next().unwrap_or("").to_string(),
                    None => format!("err {error}"),
                };
            }
        }
        comments.explained = Some(ec);
    }
    let oc = format!("{comment}_o");
    let reader = engine(oc.clone()).await.explain_only();
    let got = if tail {
        let whole = reader.compile_whole(&expr, params);
        reader
            .query_explain_only_whole(&tenant, &expr, &whole, &tp, None, false)
            .await
    } else {
        reader
            .query_explain_only(&tenant, &expr, params, None, false)
            .await
    };
    match got {
        Ok(eo) => {
            out.eo_status = "ok".to_string();
            out.undetermined = eo.explain.undetermined.clone();
            out.eo_stages = eo
                .explain
                .stages
                .iter()
                .map(|s| (s.name.to_string(), s.sql.clone()))
                .collect();
            out.eo_statements = eo
                .statements
                .iter()
                .map(|statement| {
                    let mut set: Vec<String> = statement
                        .params
                        .iter()
                        .filter(|(k, _)| P4B_LAG.contains(&k.as_str()))
                        .map(|(k, v)| format!("{k}={v}"))
                        .collect();
                    set.sort();
                    (statement.sql.clone(), set)
                })
                .collect();
        }
        Err(e) => out.eo_status = format!("err {e:?}"),
    }
    comments.only = Some(oc);
    comments
}

/// One P4b database: created, landed (C2's fixture and `gs`), levels built
/// to `until_off` before the anchor's end, slot and caches read.
async fn p4b_database(db: &str, anchor: i64, until_off: i64) -> P4bDb {
    let fixture = cc_database(db, anchor).await;
    let rows = cc_land(&fixture).await;
    cc_check_rows(&fixture, rows).await;
    p4b_land(&fixture).await;
    p4b_levels_to(&fixture, fixture.hi - until_off).await;
    let slot = cc_slot(&fixture).await;
    let warm = cc_cache_at(&fixture, 16 * 24 * HOUR, anchor + MIN).await;
    let short = cc_cache_at(&fixture, HOUR, anchor + MIN).await;
    P4bDb {
        fixture,
        slot,
        warm,
        short,
        user: None,
    }
}

/// Every P4b run, keyed by [`p4b_key`], and the anchor: each §4 request on
/// its databases, both tenants, plain, explained and explain-only, then at
/// its charge and one below; each §6 pin on `full` the same; the extra
/// sample caps of [`p4b_sample_caps`].
async fn p4b_record() -> (i64, std::collections::BTreeMap<String, P4bOut>) {
    let anchor = cc_text_anchor().await;
    let mut out = std::collections::BTreeMap::new();
    let names = [
        pulsus_testkit::test_db("pulsus_read_it_p4b_full"),
        pulsus_testkit::test_db("pulsus_read_it_p4b_cut"),
    ];
    let (full, cut) = tokio::join!(
        p4b_database(&names[0], anchor, 0),
        p4b_database(&names[1], anchor, 40 * MIN)
    );
    for (db, database) in P4B_DBS.into_iter().zip([&full, &cut]) {
        let mut cases = p4b_cases(anchor);
        cases.retain(|case| {
            (if db == "cut" { case.cut } else { case.full })
                && p4b_only().is_none_or(|only| only.iter().any(|id| id == case.id))
        });
        let ran = cc_side_by_side(&cc_requests(&cases), async |(case, org)| {
            let mut runs: Vec<(String, P4bOut, P4bComments)> = Vec::new();
            let pinned = if db == "full" {
                p4b_pins(case.id, org)
            } else {
                &[]
            };
            for scap in std::iter::once(None).chain(pinned.iter().copied().map(Some)) {
                let mut outcome = P4bOut::default();
                let run_comments =
                    p4b_run(database, anchor, case, org, scap, None, true, &mut outcome).await;
                let charge = (outcome.status == "ok").then_some(outcome.charge);
                runs.push((p4b_key(db, case.id, org, scap, None), outcome, run_comments));
                let mut caps: Vec<u64> = charge
                    .filter(|c| *c > 0)
                    .map(|c| vec![c, c - 1])
                    .unwrap_or_default();
                if scap.is_none() {
                    caps.extend(p4b_sample_caps(case.id));
                }
                caps.sort_unstable();
                caps.dedup();
                for cap in caps {
                    let mut outcome = P4bOut::default();
                    let run_comments = p4b_run(
                        database,
                        anchor,
                        case,
                        org,
                        scap,
                        Some(cap),
                        false,
                        &mut outcome,
                    )
                    .await;
                    runs.push((
                        p4b_key(db, case.id, org, scap, Some(cap)),
                        outcome,
                        run_comments,
                    ));
                }
            }
            runs
        })
        .await;
        let log = cc_log(&database.fixture, &cc_prefix(&database.fixture)).await;
        for (key, mut outcome, run_comments) in ran.into_iter().flatten() {
            outcome.sent = log.pairs(&run_comments.plain);
            if let Some(e) = &run_comments.explained {
                outcome.explained_sent = log.pairs(e);
            }
            if let Some(e) = &run_comments.only {
                outcome.eo_sent = log.sent(e).len();
            }
            let (_, id, org) = p4b_fields(&key);
            if key.ends_with("\t-\t-")
                && let Some((op, several)) = p4b_form_case(id)
                && let Some((node, _)) = outcome.sent.iter().find(|(q, _)| p4b_is_node(q))
            {
                outcome.forms = p4b_forms(&database.fixture, org, node, op, several).await;
            }
            out.insert(key, outcome);
        }
        if std::env::var("P4B_KEEP").is_err() {
            drop_database(&database.fixture.bootstrap, &database.fixture.db).await;
        } else {
            eprintln!("P4B_KEEP: {} kept", database.fixture.db);
        }
    }
    (anchor, out)
}

/// `P4B_ONLY`: the request ids a break run records (all when unset).
fn p4b_only() -> Option<Vec<String>> {
    std::env::var("P4B_ONLY")
        .ok()
        .map(|v| v.split(',').map(str::to_string).collect())
}

static P4B_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P4bOut>)> =
    tokio::sync::OnceCell::const_new();

async fn p4b_subject() -> &'static (i64, std::collections::BTreeMap<String, P4bOut>) {
    P4B_RECORD.get_or_init(p4b_record).await
}

/// A node statement: a level node's text (its arm column).
fn p4b_is_node(sql: &str) -> bool {
    sql.contains("toUInt8(if(c, 0, 5)) AS arm")
        || sql.contains("toUInt8(if(gi_start = grid_n, 0, 5)) AS arm")
}

/// Whether `sql` reads a level table (`metric_samples_<n>s_dist`).
fn p4b_reads_level(sql: &str) -> bool {
    sql.match_indices("metric_samples_").any(|(i, m)| {
        let rest = &sql[i + m.len()..];
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        digits > 0 && rest[digits..].starts_with("s_dist")
    })
}

/// A statement's kind (sweep §5): `node`, `routed list`, `routed lookup`,
/// `re-read list`, `re-read lookup`, `label lookup`, a sample read
/// (`float`, `histogram`, `paired`), the raw pushes (`raw instant push`,
/// `raw range push`), an aggregate over `rate` at a level (`level range
/// push`), or `other`.
fn p4b_kind(sql: &str) -> &'static str {
    let lookup = sql.contains("FROM metric_series_dist");
    if p4b_is_node(sql) {
        "node"
    } else if sql.starts_with("SELECT fingerprint, any(name)") || sql.contains(" AS key FROM (") {
        "label lookup"
    } else if sql.starts_with("WITH ifNull(") && sql.contains(") AS hist_n") && p4b_reads_level(sql)
    {
        if lookup {
            "routed lookup"
        } else {
            "routed list"
        }
    } else if sql.starts_with("SELECT arm, fingerprint, t, t_last") {
        if lookup {
            "re-read lookup"
        } else {
            "re-read list"
        }
    } else if sql.starts_with("(SELECT toUInt8(3) AS arm") {
        "paired"
    } else if sql.starts_with("SELECT fingerprint, unix_milli, value") {
        "float"
    } else if sql.starts_with("SELECT fingerprint, unix_milli, schema") {
        "histogram"
    } else if sql.contains("FROM ids_lhs) AS series,") {
        if p4b_reads_level(sql) {
            "level range push"
        } else {
            "raw range push"
        }
    } else if sql.contains(" AS lookback") && sql.contains(" 1 AS grid_n") {
        "raw instant push"
    } else if sql.starts_with("WITH ") && sql.contains(" AS lookback") && !p4b_reads_level(sql) {
        // Issue #989 step P9: a kept level instant pushed again raw over
        // the request's grid.
        "raw grouped push"
    } else {
        "other"
    }
}

/// A statement's `kind:length`, its length the escaped text's.
fn p4b_form(sql: &str) -> String {
    format!("{}:{}", p4b_kind(sql), sql.len())
}

/// The record's per-run lines (statements by form, settings and hash;
/// executed explain stages; explain-only list) and the distinct node
/// statements, the anchor's numbers and dates as tokens: what
/// `p4b_statements.tsv` holds.
fn p4b_statements_text(anchor: i64, rec: &std::collections::BTreeMap<String, P4bOut>) -> String {
    use sha2::Digest;
    let hash = |statement: &str| -> String {
        let rendered = cc_text(statement, anchor);
        sha2::Sha256::digest(rendered.as_bytes())
            .iter()
            .take(8)
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    let mut out = String::new();
    let mut nodes = std::collections::BTreeMap::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        out.push_str(&format!(
            "=== {key}\t{}\t{}\n",
            outcome.status, outcome.charge
        ));
        let mut sent: Vec<String> = outcome
            .sent
            .iter()
            .map(|(q, set)| format!("{}\t{}\t{set}", p4b_form(q), hash(q)))
            .collect();
        // Concurrent reads have no fixed start order.
        sent.sort();
        for line in sent {
            out.push_str(&format!("sent\t{line}\n"));
        }
        for (query, _) in &outcome.sent {
            if p4b_is_node(query) {
                nodes.insert(hash(query), cc_text(query, anchor));
            }
        }
        if let Some(stages) = &outcome.stages {
            out.push_str(&format!(
                "explain\trollup {}\tplans {}\n",
                outcome.rollup, outcome.plans
            ));
            for (name, sql, note) in stages {
                let text = if sql.is_empty() {
                    "-".to_string()
                } else if sql.contains("SELECT") {
                    format!("{}\t{}", p4b_form(sql), hash(sql))
                } else {
                    cc_text(sql, anchor)
                };
                out.push_str(&format!(
                    "stage\t{name}\t{text}\t{}\n",
                    note.as_deref()
                        .map(|n| cc_text(n, anchor))
                        .unwrap_or_default()
                ));
            }
        }
        out.push_str(&format!(
            "explain_only\t{}\tundetermined {}\tsent {}\n",
            outcome.eo_status,
            cc_text(&format!("{:?}", outcome.undetermined), anchor),
            outcome.eo_sent
        ));
        for (name, sql) in &outcome.eo_stages {
            let text = if sql.is_empty() {
                "-".to_string()
            } else if sql.contains("SELECT") {
                format!("{}\t{}", p4b_form(sql), hash(sql))
            } else {
                cc_text(sql, anchor)
            };
            out.push_str(&format!("eo_stage\t{name}\t{text}\n"));
        }
        let mut listed: Vec<String> = outcome
            .eo_statements
            .iter()
            .map(|(q, set)| format!("{}\t{}\t{}", p4b_form(q), hash(q), set.join(",")))
            .collect();
        listed.sort();
        for line in listed {
            out.push_str(&format!("eo_statement\t{line}\n"));
        }
    }
    for (node_digest, text) in nodes {
        out.push_str(&format!("=== node {node_digest}\n{text}\n"));
    }
    out
}

/// Each uncapped run's status and answer, an answer past 64 KiB as its
/// line count and the sha256 of its text: what `p4b_answers.tsv` holds
/// (main's answers; the change keeps them).
fn p4b_answers_text(rec: &std::collections::BTreeMap<String, P4bOut>) -> String {
    use sha2::Digest;
    let mut text = String::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-\t-")) {
        let answer = if outcome.answer.len() > 64 * 1024 {
            let digest: String = sha2::Sha256::digest(outcome.answer.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            format!("{} lines, sha256 {digest}", outcome.answer.lines().count())
        } else {
            outcome.answer.clone()
        };
        text.push_str(&format!("=== {key}\t{}\n{answer}\n", outcome.status));
    }
    text
}

/// A one-line summary of every run: status, charge, statements by form and
/// lag, the executed explain's stage names, the explain-only list by form
/// and its lag keys.
fn p4b_summary_text(rec: &std::collections::BTreeMap<String, P4bOut>) -> String {
    let mut text = String::new();
    for (key, outcome) in rec {
        let lag = |set: &str| {
            if set.contains("max_replica_delay_for_distributed_queries=5") {
                "lag"
            } else {
                "nolag"
            }
        };
        let sent: Vec<String> = outcome
            .sent
            .iter()
            .map(|(q, set)| format!("{}:{}", p4b_form(q), lag(set)))
            .collect();
        let stages: Vec<String> = outcome
            .stages
            .iter()
            .flatten()
            .map(|(name, sql, note)| {
                format!(
                    "{name}{}{}",
                    if sql.contains("SELECT") {
                        format!("<{}>", p4b_form(sql))
                    } else {
                        String::new()
                    },
                    note.as_deref()
                        .map(|n| format!("[{n}]"))
                        .unwrap_or_default()
                )
            })
            .collect();
        let eo: Vec<String> = outcome
            .eo_statements
            .iter()
            .map(|(q, set)| format!("{}:{}", p4b_form(q), set.len()))
            .collect();
        text.push_str(&format!(
            "{key}\t{}\t{}\t{}\t{}\t{}\teo {} {:?} sent {}\n",
            outcome.status,
            outcome.charge,
            sent.join(" "),
            stages.join(" | "),
            outcome.rollup,
            eo.join(" "),
            outcome.undetermined,
            outcome.eo_sent
        ));
    }
    text
}

/// Writes the P4b record's answers, statements and summary to
/// `P4B_ANSWERS_OUT`, `P4B_STATEMENTS_OUT` and `P4B_SUMMARY_OUT`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P4b lines"]
async fn regenerate_p4b_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (anchor, rec) = p4b_subject().await;
    if let Ok(p) = std::env::var("P4B_ANSWERS_OUT") {
        std::fs::write(p, p4b_answers_text(rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P4B_STATEMENTS_OUT") {
        std::fs::write(p, p4b_statements_text(*anchor, rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P4B_SUMMARY_OUT") {
        std::fs::write(p, p4b_summary_text(rec)).expect("write");
    }
    if let Ok(path) = std::env::var("P4B_BANDS_OUT") {
        let mut text = String::new();
        for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
            let (db, id, org) = p4b_fields(key);
            let Some(cap) = key.split('\t').nth(3).and_then(|c| c.strip_prefix("text ")) else {
                continue;
            };
            let mut forms: Vec<String> = outcome.sent.iter().map(|(q, _)| p4b_form(q)).collect();
            forms.sort();
            text.push_str(&format!(
                "    (\"{id}\", \"{org}\", {cap}, {}, \"{}\"), // {db}\n",
                outcome.charge,
                forms.join(" ")
            ));
        }
        std::fs::write(path, text).expect("write");
    }
}

/// T-P4b-10's requests: the op, and whether a group has several members.
fn p4b_form_case(id: &str) -> Option<(pulsus_read::metrics::grouped::GroupedOp, bool)> {
    use pulsus_read::metrics::grouped::GroupedOp;
    Some(match id {
        "b1" | "b5" | "b16" => (GroupedOp::Max, false),
        "b17" => (GroupedOp::Count, false),
        "b3" => (GroupedOp::Count, true),
        "b4" => (GroupedOp::Min, true),
        "b13" => (GroupedOp::Max, true),
        "bg" => (GroupedOp::Group, true),
        _ => return None,
    })
}

/// One level node row: arm, gid, gi_start, gi_end, `agg`'s bits, flags, t.
type P4bRow = (u8, u32, u32, u32, u64, u8, i64);

/// T-P4b-10's record of one sent node: whether it re-renders from the
/// inputs read back from its text, its form, its grid (start, step), its
/// rows, and (one member a group) the other form's rows.
#[derive(Clone)]
struct P4bForms {
    rerendered: bool,
    per_series: bool,
    grid: (i64, i64),
    rows: Vec<P4bRow>,
    other: Option<Vec<P4bRow>>,
}

/// The text between `start` and the next `end` after it.
fn p4b_between<'s>(text: &'s str, start: &str, end: &str) -> Option<&'s str> {
    let from = text.find(start)? + start.len();
    let upto = text[from..].find(end)? + from;
    Some(&text[from..upto])
}

/// A node statement's inputs, read back from its text: its grid, members,
/// group IDs, histogram condition, level table, window, shard expression
/// and shard count.
#[allow(clippy::type_complexity)]
fn p4b_node_inputs(
    sql: &str,
) -> Option<(
    pulsus_read::metrics::grouped::Grid,
    Vec<pulsus_model::FpLiteral>,
    Vec<u32>,
    String,
    String,
    (i64, i64),
    String,
    u32,
)> {
    let num = |start: &str, end: &str| p4b_between(sql, start, end)?.trim().parse::<i64>().ok();
    let grid = pulsus_read::metrics::grouped::Grid {
        start_ms: num("WITH ", " AS grid_start")?,
        step_ms: num("AS grid_start, ", " AS grid_step")?,
        points: num("AS grid_step, ", " AS grid_n")? as u32,
        lookback_ms: num("AS grid_n, ", " AS lookback")?,
        later_ms: Some(0),
    };
    let fps = p4b_between(sql, "CAST([", "], 'Array(UInt128)') AS fps")?
        .split(", ")
        .map(|field| {
            field
                .trim_matches('\'')
                .parse::<u128>()
                .ok()
                .map(|v| pulsus_model::Fingerprint::from_raw(v).sql_literal())
        })
        .collect::<Option<Vec<_>>>()?;
    let gids = p4b_between(sql, "AS fps,\n     CAST([", "], 'Array(UInt32)') AS gids")?
        .split(", ")
        .map(|g| g.parse::<u32>().ok())
        .collect::<Option<Vec<_>>>()?;
    let hist = p4b_between(
        sql,
        "FROM metric_hist_samples_dist WHERE ",
        ")), 0) AS hist_n",
    )?;
    let hist_parts = hist.split_once(" AND (")?.1.to_string();
    let level = p4b_between(sql, "AS row_shard\n", "\n")?
        .trim()
        .trim_start_matches("FROM ")
        .to_string();
    let shard = p4b_between(sql, "flags, toUInt32(", ") AS row_shard")?.to_string();
    let window = (
        num("AND t_end > ", " AND t_end <= ")?,
        num(" AND t_end <= ", " AND fingerprint IN (fps)")?,
    );
    let shards = num("maxMapIf([shard], [ts], fingerprint = 0).1) < ", ",")? as u32;
    Some((grid, fps, gids, hist_parts, level, window, shard, shards))
}

/// T-P4b-10 on the record's database: `sent` re-rendered from its inputs,
/// run, and (one member a group) its per-point form run beside it.
async fn p4b_forms(
    fixture: &Fixture,
    org: &str,
    sent: &str,
    op: pulsus_read::metrics::grouped::GroupedOp,
    several: bool,
) -> Option<P4bForms> {
    use pulsus_read::metrics::grouped::RunForm;
    use pulsus_read::metrics::grouped_rows::LevelRunRow;
    let (grid, fps, gids, hist_parts, level, window, shard, shards) = p4b_node_inputs(sent)?;
    let per_series = sent.contains("GROUP BY gid, c");
    let render = |form| {
        pulsus_read::metrics::render::grouped::level_runs_fetch(
            &cc_tenant(org),
            &level,
            "metric_hist_samples_dist",
            &shard,
            shards,
            &hist_parts,
            &fps,
            &gids,
            grid,
            window,
            op,
            &pulsus_read::metrics::grouped::ScalarSteps::NONE,
            form,
        )
    };
    let form = if per_series {
        RunForm::PerSeries
    } else {
        RunForm::PerPoint
    };
    let run = |sql: String| async move {
        let mut st = fixture
            .shard1
            .query_stream::<LevelRunRow>(&sql, &QuerySettings::new())
            .await
            .expect("the node statement");
        let mut rows = Vec::new();
        while let Some(row) = st.next().await {
            let row = row.expect("decode");
            rows.push((
                row.arm,
                row.gid,
                row.gi_start,
                row.gi_end,
                row.agg.to_bits(),
                row.flags,
                row.hist_n,
            ));
        }
        rows
    };
    let rows = run(sent.to_string()).await;
    let other = if several {
        None
    } else {
        Some(run(render(RunForm::PerPoint)).await)
    };
    Some(P4bForms {
        rerendered: render(form) == sent,
        per_series,
        grid: (grid.start_ms, grid.step_ms),
        rows,
        other,
    })
}

/// A golden text's blocks, each from its `=== ` line, keyed by that line's
/// first five fields (a run's key) or the whole line (a node's text).
fn p4b_blocks(text: &str) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    let mut key: Option<String> = None;
    let mut block = String::new();
    for line in text.lines() {
        if let Some(head) = line.strip_prefix("=== ") {
            if let Some(k) = key.take() {
                out.insert(k, std::mem::take(&mut block));
            }
            let fields: Vec<&str> = head.split('\t').collect();
            key = Some(if fields.len() >= 5 {
                fields[..5].join("\t")
            } else {
                head.to_string()
            });
        }
        block.push_str(line);
        block.push('\n');
    }
    if let Some(k) = key {
        out.insert(k, block);
    }
    out
}

/// `got` against the golden `want` block by block: every recorded block
/// equals the golden's of its key, each that differs named with its first
/// differing line; without `P4B_ONLY`, no golden block is missing.
fn p4b_compare(got: &str, want: &str, file: &str, failures: &mut Vec<String>) {
    let (got, want) = (p4b_blocks(got), p4b_blocks(want));
    for (key, got_block) in &got {
        match want.get(key) {
            Some(w) if w == got_block => {}
            Some(w) => failures.push(format!(
                "{file} {key}: {}",
                p4a_first_diff(got_block, w).unwrap_or_default()
            )),
            None => failures.push(format!("{file}: {key} is not in the file")),
        }
    }
    if p4b_only().is_none() {
        for key in want.keys().filter(|k| !got.contains_key(*k)) {
            failures.push(format!("{file}: {key} was not recorded"));
        }
    }
}

/// plan-P4b §4's charge and statement count after the change, a run's
/// database, request and tenant (uncapped).
fn p4b_declared(db: &str, id: &str, org: &str) -> Option<(u64, usize)> {
    let cut = db == "cut";
    let t2 = org == "t2";
    Some(match id {
        "b1" | "bcc" => (if cut { 763 } else { 904 }, 1),
        "b2" | "b12" => (if cut { 759 } else { 896 }, 1),
        "b5" | "b18" => (if cut { 103 } else { 117 }, 1),
        "b17" => (6, 1),
        "b6" | "b3" => (5, 1),
        "b16" | "wbi" => (9_000, 1),
        "b4" => (30, 1),
        "b13" => (if cut { 26 } else { 30 }, 1),
        "b7" => (5, 2),
        "b8" => (if cut { 1_575 } else { 1_868 }, 2),
        "b14" => (if cut { 4_683 } else { 4_824 }, 2),
        "b2tail" => (if cut { 0 } else { 16 }, 1),
        "b13tail" | "b5tail" => (if cut { 0 } else { 4 }, 1),
        "b4gaptail" => (4, 1),
        "b2one" | "b11" => (1, 1),
        "b11i" => (4, 1),
        // Issue #989 step P8a: its aggregate over `rate` is charged its runs.
        "b11c" => (2, 2),
        // Issue #989 step P9: a kept level instant pushed again raw
        // (plan-P9 §F).
        "b9" => (1, 2),
        "b10" => (if t2 { 240 } else { 234 }, 4),
        "b15" => (73, 4),
        "wbig" => (21_601, 4),
        "b10s" => (if t2 { 479 } else { 467 }, 6),
        "b10s2" => (if t2 { 715 } else { 712 }, 6),
        "b7e" => (0, 1),
        "b29" => (4_740, 6),
        "wb" => (30, 1),
        "bg" => (1, 1),
        "wbg" => (33, 2),
        _ => return None,
    })
}

/// The requests whose level node is kept (plan-P4b §4, the node sent and
/// not declined on `hist_n`), a database: its explained run's node stage
/// carries main's served note.
fn p4b_kept(db: &str, id: &str) -> bool {
    let both = [
        "b1", "b2", "b5", "b8", "b12", "b13", "b14", "b17", "b18", "bg",
    ];
    both.contains(&id)
        || (db == "full"
            && ["b3", "b4", "b6", "b7", "b16", "bcc", "wb", "wbg", "wbi"].contains(&id))
}

/// `key`'s fields: database, request, tenant.
fn p4b_fields(key: &str) -> (&str, &str, &str) {
    let fields: Vec<&str> = key.split('\t').collect();
    (
        fields[0],
        fields[1],
        fields[2].trim_start_matches("tenant ").trim_matches('\''),
    )
}

/// **T-P4b-1**: §4's requests on both databases, both tenants, each through
/// the entry point §4 names: main's answers (`p4b_answers.tsv`), §4's
/// charges and statement counts, every run's statements, executed explain
/// and explain-only list as `p4b_statements.tsv` holds them (each distinct
/// node statement byte for byte), the kept node's note as main's routed
/// read writes it, `rollup` set, `plans` main's.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_1_a_level_node_answers_as_main() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    p4b_compare(
        &p4b_answers_text(rec),
        include_str!("golden/promql_compiler/p4b_answers.tsv"),
        "p4b_answers.tsv",
        &mut failures,
    );
    p4b_compare(
        &p4b_statements_text(*anchor, rec),
        include_str!("golden/promql_compiler/p4b_statements.tsv"),
        "p4b_statements.tsv",
        &mut failures,
    );
    let mut seen = 0;
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-\t-")) {
        let (db, id, org) = p4b_fields(key);
        seen += 1;
        let Some((charge, statements)) = p4b_declared(db, id, org) else {
            failures.push(format!("{key}: no declared row"));
            continue;
        };
        if (outcome.status.as_str(), outcome.charge, outcome.sent.len())
            != ("ok", charge, statements)
        {
            failures.push(format!(
                "{key}: {} {} in {} statements, want ok {charge} in {statements}",
                outcome.status,
                outcome.charge,
                outcome.sent.len()
            ));
        }
        if outcome.eo_status != "ok" || outcome.eo_sent != 0 {
            failures.push(format!(
                "{key}: explain-only {} sent {}",
                outcome.eo_status, outcome.eo_sent
            ));
        }
        let Some(stages) = &outcome.stages else {
            if !id.ends_with("tail") {
                failures.push(format!("{key}: no executed explain {}", outcome.plans));
            }
            continue;
        };
        let nodes: Vec<&(String, String, Option<String>)> = stages
            .iter()
            .filter(|(n, sql, _)| n == "grouped_fetch" && p4b_is_node(sql))
            .collect();
        if p4b_kept(db, id) {
            // Main's routed note on the kept node's stage, its built point
            // the level's: full, the end; cut, the level's last bucket end
            // at or before 40 minutes before it (the 60 s level is built to
            // there, the 720 s level from it).
            let note_ok = nodes.iter().any(|(_, _, note)| {
                note.as_deref().is_some_and(|text| {
                    let res = text
                        .strip_prefix("metric_samples_")
                        .and_then(|r| r.split_once("s_dist.last served ("))
                        .and_then(|(r, _)| r.parse::<i64>().ok());
                    let built = match (db, res) {
                        ("cut", Some(r)) => (anchor - 40 * MIN).div_euclid(r * 1000) * r * 1000,
                        _ => *anchor,
                    };
                    res.is_some() && text.ends_with(&format!("], built to {built}"))
                })
            });
            if !note_ok || !outcome.rollup {
                failures.push(format!(
                    "{key}: kept node note {:?}, rollup {}",
                    nodes.iter().map(|n| &n.2).collect::<Vec<_>>(),
                    outcome.rollup
                ));
            }
            if stages
                .iter()
                .any(|(n, sql, _)| n == "rollup_piece" && sql.contains("metric_name = 'gs'"))
            {
                failures.push(format!("{key}: a routed read of the node's selector"));
            }
        }
        // `plans`: none for a routed selector, as main's.
        if outcome.plans != "[]"
            && !id.starts_with("b11")
            && !id.starts_with("b2one")
            && id != "b14"
        {
            failures.push(format!("{key}: plans {}", outcome.plans));
        }
    }
    if p4b_only().is_none() && seen != 2 * 54 {
        failures.push(format!("{seen} uncapped runs, want 108"));
    }
    assert!(failures.is_empty(), "T-P4b-1:\n{}", failures.join("\n"));
}

/// T-P5a-6's requests: a name, the query, its grid, whether the short cache
/// is used, and the statements the pushed request sends.
fn p5a_cases(anchor: i64) -> Vec<(&'static str, &'static str, MetricQueryParams, bool, usize)> {
    let raw = || cc_range(anchor, 2 * HOUR, 15_000);
    let level = || cc_range(anchor, 4 * HOUR, MIN);
    let level_off = || MetricQueryParams {
        start_ms: anchor - 4 * HOUR + 20_000,
        end_ms: anchor,
        step_ms: 30_000,
        peer_view: None,
    };
    let long = || cc_range(anchor, 48 * HOUR, 5 * MIN);
    let named = r#"avg by (job) ({job="x",i=~".+"})"#;
    vec![
        ("raw sum", "sum by (job) (gs)", raw(), false, 1),
        ("raw avg", "avg(gs)", raw(), false, 1),
        ("raw one a group", "avg by (i) (gs)", raw(), false, 1),
        ("instant", "sum(gs)", cc_instant(anchor), false, 1),
        ("level sum", "sum by (job) (gs)", level(), false, 1),
        ("level avg", "avg by (job) (gs)", level(), false, 1),
        (
            "level off the grid",
            "avg by (job) (gs)",
            level_off(),
            false,
            1,
        ),
        ("level one a group", "sum by (i) (gs)", level(), false, 1),
        ("long level", "avg(gs)", long(), false, 1),
        ("looked up raw", "avg(w_total)", raw(), true, 1),
        ("looked up level", "sum(w_total)", level(), true, 1),
        ("no name", named, raw(), false, 1),
        (
            "no name, histogram",
            r#"sum by (__name__) ({job="x"})"#,
            raw(),
            false,
            2,
        ),
        ("two nodes", "sum(gs) / sum(w_total)", level(), false, 2),
        // The second node reads the first one's series again.
        ("overlap", r#"sum(gs{i="a"}) / sum(gs)"#, raw(), false, 2),
        // The selector itself beside its sum: its read and the node name the
        // same series.
        (
            "beside its own",
            "gs / on (job) group_left sum by (job) (gs)",
            raw(),
            false,
            2,
        ),
        // Two reads beside a node, not merged for it: the same series in both.
        (
            "overlap beside",
            r#"gs{i="a"} / gs * scalar(sum(w_total))"#,
            raw(),
            false,
            3,
        ),
        (
            "inside",
            "abs(sum by (job) (gs)) * 2 or avg(w_total)",
            level(),
            false,
            2,
        ),
        ("histogram raw", "sum(h)", raw(), false, 2),
        ("histogram avg raw", "avg(h)", raw(), false, 2),
        ("histogram level", "sum(h)", level(), false, 3),
        // At most 256 series: a lookup, the listed node, the read in.
        ("histogram looked up", "sum by (i) (h)", raw(), true, 3),
        // A lookup of more than 256 series, thrown away; the members looked up
        // inside, one a group; the listed statement; the read in.
        (
            "looked up inside, histogram",
            "sum by (i) (wide)",
            raw(),
            true,
            4,
        ),
        // The same with no name and no lookup: the listed statement
        // that follows, the read in.
        (
            "no name, one a group, histogram",
            r#"sum by (__name__, i, instance) ({job="x"})"#,
            raw(),
            false,
            3,
        ),
        (
            "mixed names",
            r#"sum by (__name__) ({__name__=~"gs|h"})"#,
            raw(),
            false,
            2,
        ),
        // P6a's three, each form of statement and each kind of member. A
        // histogram is left out, and a note says so; no point where there is
        // nothing else.
        ("raw stddev", "stddev by (job) (gs)", raw(), false, 1),
        ("raw quantile", "quantile(0.9, gs)", raw(), false, 1),
        (
            "raw quantile, one a group",
            "quantile by (i) (0.5, gs)",
            raw(),
            false,
            1,
        ),
        (
            "instant quantile",
            "quantile(0.5, gs)",
            cc_instant(anchor),
            false,
            1,
        ),
        ("level stddev", "stddev by (job) (gs)", level(), false, 1),
        (
            "level quantile",
            "quantile by (job) (0.9, gs)",
            level_off(),
            false,
            1,
        ),
        ("long level stdvar", "stdvar(gs)", long(), false, 1),
        ("looked up stddev", "stddev(w_total)", raw(), true, 1),
        (
            "no name, quantile",
            r#"quantile by (job) (0.9, {job="x",i=~".+"})"#,
            raw(),
            false,
            1,
        ),
        (
            "ignored histogram quantile",
            "quantile by (i) (0.9, h)",
            raw(),
            true,
            3,
        ),
        (
            "ignored histogram level stddev",
            "stddev(h)",
            level(),
            false,
            3,
        ),
        (
            "mixed names, stddev",
            r#"stddev({__name__=~"gs|h"})"#,
            raw(),
            false,
            2,
        ),
        (
            "mixed names, quantile",
            r#"quantile(0.9, {__name__=~"gs|h"})"#,
            raw(),
            false,
            2,
        ),
        // One group of both kinds: no point, and a warning.
        ("mixed group", r#"avg({__name__=~"gs|h"})"#, raw(), false, 2),
    ]
}

/// `wide`, 300 series the caches do not hold, in both tenants with other
/// values: 299 of floats every 15 s and one of histograms, over the last
/// three hours.
async fn p5a_land_wide(fixture: &Fixture) {
    let scrapes = 3 * HOUR / CC_SCRAPE;
    let series: Vec<CcSeries> = (0..300)
        .map(|index| CcSeries {
            metric: "wide",
            index,
            labels: format!(r#"{{"i":"{index}","job":"wide"}}"#),
            value_type: u8::from(index == 0),
            first: fixture.hi - (scrapes - 1) * CC_SCRAPE,
            last: fixture.hi,
        })
        .collect();
    for (org, factor) in CC_TENANTS.iter().zip([2, 3]) {
        cc_register(fixture, org, &series).await;
        let value = format!("toFloat64((n + s) % 50) * {factor}");
        cc_land_samples(fixture, org, &series[1..], &value, "1").await;
        exec(
            &fixture.shard1,
            &format!(
                "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                       count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                       neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
                 {CC_DIST}SELECT '{org}', {}, toInt64({}) + toInt64(number) * {CC_SCRAPE}, 0, 0., 0, 4 * {factor}, \
                        5. * {factor}, [0], [3], [1, 1, -1], [], [], [], [] \
                 FROM numbers({scrapes})",
                cc_fp("wide", 0),
                series[0].first
            ),
        )
        .await;
    }
}

/// **T-P5a-6**, and P6a's three: a fold over a plain selector on the cluster, both
/// tenants (other values), raw and at a level, listed, looked up and with
/// no name, over floats, histograms and both: the pushed request answers
/// what the evaluator answers over the samples read in, to the last digit,
/// in the series' order and with its annotations, and sends the statements
/// its case names, one of them a pushed node but where the series are
/// looked up at a level, which is read in; its explain shows the node's
/// statement where there is one, and a node declined where it
/// held a histogram.
#[tokio::test(flavor = "multi_thread")]
async fn t_p5a_6_a_pushed_fold_answers_the_evaluator_on_the_cluster() {
    if skipping() {
        return;
    }
    let anchor = cc_text_anchor().await;
    let landed = p4b_database(&pulsus_testkit::test_db("pulsus_read_it_p5a"), anchor, 0).await;
    p5a_land_wide(&landed.fixture).await;
    let stamp = format!("{}_p5a_{}", landed.fixture.db, std::process::id());
    let no_point = |name: &str| name == "mixed group" || name.starts_with("ignored");
    let mut failures = Vec::new();
    let mut runs = Vec::new();
    for (number, (name, query, params, short, statements)) in
        p5a_cases(anchor).into_iter().enumerate()
    {
        let expr = parse(query).expect("parses");
        for org in CC_TENANTS {
            let comment = format!("{stamp}_{number}_{org}");
            let mut answers = Vec::new();
            for push in [true, false] {
                let cache = if short { &landed.short } else { &landed.warm };
                let engine = MetricsEngine::new(
                    ChClient::new(shard1_config(&landed.fixture.db))
                        .await
                        .expect("connect"),
                    Arc::clone(cache),
                    engine_config(&landed.fixture.db),
                )
                .with_rollup_levels(Arc::clone(&landed.slot))
                .with_now_ms(anchor + MIN);
                let engine = if push {
                    engine.with_query_log_comment(&comment)
                } else {
                    engine.without_push()
                };
                let (result, notes, explain) = engine
                    .query_explained(&cc_tenant(org), &expr, &params)
                    .await
                    .unwrap_or_else(|error| panic!("{name} '{org}' {push}: {error:?}"));
                let stages = |stage_name: &str| {
                    let named = explain
                        .stages
                        .iter()
                        .filter(|stage| stage.name == stage_name);
                    named.count()
                };
                let holds = name.contains("histogram") || name.contains("mixed");
                // Looked up inside its read, a level's selector is no node, and
                // the aggregate says so.
                let looked_up = push && name == "looked up level";
                let not_listed = explain
                    .stages
                    .iter()
                    .filter(|stage| stage.sql == "declined: SeriesNotListed");
                if not_listed.count() != usize::from(looked_up) {
                    failures.push(format!("{name} '{org}' {push}: {:?}", explain.stages));
                }
                let want = (push && !looked_up, push && holds || looked_up);
                if (stages("grouped_fetch") > 0, stages("pushed_aggregate") > 0) != want {
                    failures.push(format!("{name} '{org}' {push}: {:?}", explain.stages));
                }
                answers.push(format!("{:?}\n{result:?}", notes.as_strings(query, 10, 10)));
            }
            if answers[0] != answers[1] {
                failures.push(format!("{name} '{org}': the answers differ"));
            }
            if answers[1].contains("labels") == no_point(name) {
                failures.push(format!("{name} '{org}': {}", answers[1]));
            }
            runs.push((name, org, comment, statements, answers.swap_remove(1)));
        }
    }
    // The tenants' values differ, so an answer from the other's rows shows.
    for pair in runs.chunks(2) {
        if !no_point(pair[0].0) && pair[0].4 == pair[1].4 {
            failures.push(format!("{}: both tenants answer alike", pair[0].0));
        }
    }
    let log = cc_log(&landed.fixture, &stamp).await;
    for (name, org, comment, statements, _) in &runs {
        let sent = log.pairs(comment);
        let node = sent
            .iter()
            .find(|(sql, _)| sql.contains(" AS grid_start"))
            .map(|(_, settings)| settings.as_str());
        // Looked up at a level, no plain selector is a node: `max` neither.
        let pushed = *name != "looked up level";
        if sent.len() != *statements || node.is_some() != pushed {
            failures.push(format!(
                "{name} '{org}': {} statements, want {statements}; a node {node:?}, want {pushed}",
                sent.len()
            ));
        }
        // Listed, a node has the replica settings (the two at the server's
        // defaults are not logged), and no join's.
        let listed = [
            "raw sum",
            "raw avg",
            "raw one a group",
            "raw stddev",
            "raw quantile",
            "raw quantile, one a group",
            "level stddev",
            "level quantile",
            "instant",
            "level sum",
            "level avg",
            "overlap",
            "histogram raw",
        ];
        let want = "max_memory_usage=8589934592,max_replica_delay_for_distributed_queries=5";
        if listed.contains(name) && node != Some(want) {
            failures.push(format!("{name} '{org}': sent with {node:?}"));
        }
        // The two statements that share series: two nodes, two reads, or a
        // read (sorted first) and a node.
        let (node_list, read_list) = ("CAST(['", "fingerprint IN ('");
        let openings = match *name {
            "overlap" => [node_list; 2],
            "overlap beside" => [read_list; 2],
            "beside its own" => [read_list, node_list],
            _ => continue,
        };
        let members = |opening: &str| {
            let mut lists: Vec<Vec<&str>> = sent
                .iter()
                .filter_map(|(sql, _)| sql.split_once(opening)?.1.split_once([']', ')']))
                .map(|(list, _)| list.split(", ").map(|id| id.trim_matches('\'')).collect())
                .collect();
            lists.sort_by_key(Vec::len);
            lists
        };
        let mut lists = members(openings[0]);
        if openings[0] != openings[1] {
            lists.extend(members(openings[1]));
        }
        let fewer = if *name == "beside its own" { 4 } else { 1 };
        let shared = matches!(&lists[..], [some, all] if some.len() == fewer
            && all.len() == 4 && some.iter().all(|id| all.contains(id)));
        if !shared {
            failures.push(format!("{name} '{org}': the members {lists:?}"));
        }
    }
    drop_database(&landed.fixture.bootstrap, &landed.fixture.db).await;
    assert!(failures.is_empty(), "T-P5a-6:\n{}", failures.join("\n"));
}

/// T-P5c-8's requests: a name, the query, its grid, whether the short cache
/// is used, the statements the pushed request sends, and what the pushed
/// node's text holds.
type P5cCase = (
    &'static str,
    &'static str,
    MetricQueryParams,
    bool,
    usize,
    Option<&'static str>,
);

fn p5c_cases(anchor: i64) -> Vec<P5cCase> {
    let raw = || cc_range(anchor, 2 * HOUR, 15_000);
    let level = || cc_range(anchor, 4 * HOUR, MIN);
    let long = || cc_range(anchor, 48 * HOUR, 12 * MIN);
    vec![
        (
            "raw",
            "sum by (job) (gs * 8)",
            raw(),
            false,
            1,
            Some("(v * 8.0) AS v"),
        ),
        // P6a's three, each way a statement writes a number, and one series
        // a group.
        (
            "raw stddev",
            "stddev by (job) (gs * 8)",
            raw(),
            false,
            1,
            Some("(v * 8.0) AS v"),
        ),
        (
            "raw quantile, one a group",
            "quantile by (i) (0.9, gs / 1024)",
            raw(),
            false,
            1,
            Some("(v / 1024.0) AS v"),
        ),
        (
            "level stdvar filter",
            "stdvar by (job) (gs > 5)",
            level(),
            false,
            1,
            Some("is_hist OR fingerprint = 0 OR (v > 5.0)"),
        ),
        (
            "rate raw stddev",
            "stddev(rate(w_total[5m]) * 60)",
            raw(),
            false,
            1,
            Some("groupArray((v * 60.0))"),
        ),
        (
            "rate level keyed quantile",
            "quantile without (i) (0.9, rate(w_total[12m]) * 60)",
            level(),
            false,
            1,
            Some("(v * 60.0)"),
        ),
        (
            "histogram quantile",
            "quantile(0.9, h * 2)",
            raw(),
            false,
            2,
            Some("(v * 2.0) AS v"),
        ),
        (
            "raw filter",
            "count by (job) (gs > 25)",
            raw(),
            false,
            1,
            Some("(v > 25.0)"),
        ),
        (
            "raw one a group",
            "max by (i) (-gs)",
            raw(),
            false,
            1,
            Some("(v * (-1.0)) AS v"),
        ),
        (
            "instant",
            "sum(gs / 1024 / 1024)",
            cc_instant(anchor),
            false,
            1,
            Some("((last.1 / 1024.0) / 1024.0) AS v"),
        ),
        (
            "rate instant",
            "sum(8 / rate(w_total[5m]))",
            cc_instant(anchor),
            false,
            1,
            Some("(8.0 / v)"),
        ),
        (
            "instant filter",
            "avg(gs != 0)",
            cc_instant(anchor),
            false,
            1,
            Some("(last.1 != 0.0)"),
        ),
        (
            "level",
            "avg by (job) (gs * 0.1 + 3)",
            level(),
            false,
            1,
            Some("((v * 0.1) + 3.0) AS v"),
        ),
        (
            "level filter",
            "group by (job) (gs >= 49)",
            level(),
            false,
            1,
            Some("is_hist OR fingerprint = 0 OR (v >= 49.0)"),
        ),
        (
            "level one a group",
            "min by (i) (8 / gs)",
            level(),
            false,
            1,
            Some("(8.0 / v) AS v"),
        ),
        (
            "long level",
            "sum(gs > bool 5)",
            long(),
            false,
            1,
            Some("toFloat64(v > 5.0) AS v"),
        ),
        (
            "looked up raw",
            "avg(w_total / 3)",
            raw(),
            true,
            1,
            Some("(v / 3.0) AS v"),
        ),
        (
            "looked up level",
            "sum(w_total * 2 > 9)",
            level(),
            true,
            1,
            None,
        ),
        (
            "no name",
            r#"sum by (job) ({job="x",i=~".+"} * 0.1)"#,
            raw(),
            false,
            1,
            Some("(v * 0.1) AS v"),
        ),
        (
            "rate raw",
            "sum(rate(w_total[5m]) * 8)",
            raw(),
            false,
            1,
            Some("groupArray((v * 8.0))"),
        ),
        (
            "rate raw filter",
            "count(rate(w_total[5m]) > 0.1)",
            raw(),
            false,
            1,
            Some("WHERE (v > 0.1)"),
        ),
        (
            "rate raw looked up",
            "avg by (i) (rate(w_total[5m]) * 60)",
            raw(),
            true,
            2,
            Some("groupArray((v * 60.0))"),
        ),
        (
            "rate level",
            "sum(rate(w_total[12m]) * 8 > 0.5)",
            level(),
            false,
            1,
            Some("(v * 8.0)"),
        ),
        (
            "rate level keyed",
            "max without (i) (rate(w_total[12m]) / 3)",
            level(),
            false,
            1,
            Some("(v / 3.0)"),
        ),
        (
            "rate level keyed filter",
            "count without (job) (increase(w_total[12m]) > 40)",
            level(),
            false,
            1,
            Some("(v > 40.0)"),
        ),
        (
            "rate level looked up",
            "sum(1 / rate(w_total[12m]))",
            level(),
            true,
            2,
            Some("(1.0 / v)"),
        ),
        (
            "rate no name",
            r#"sum by (i) (rate({job="x",i=~".+"}[5m]) * 8)"#,
            raw(),
            false,
            2,
            Some("groupArray((v * 8.0))"),
        ),
        (
            "rate histogram",
            "sum(rate(h[5m]) * 8)",
            raw(),
            false,
            2,
            Some("groupArray((v * 8.0))"),
        ),
        // The members looked up inside, one a group; the listed statement
        // that follows, with the number too; the read in.
        (
            "no name, one a group, histogram",
            r#"sum by (__name__, i, instance) ({job="x"} > 3)"#,
            raw(),
            false,
            3,
            Some("(v > 3.0)"),
        ),
        // A lookup of more than 256 series before those.
        (
            "looked up inside, histogram",
            "max by (i) (wide * 2)",
            raw(),
            true,
            4,
            Some("(v * 2.0) AS v"),
        ),
        // The lookup first, the node, then the read in.
        (
            "rate looked up, histogram",
            "count(rate(h[5m]) * 8)",
            raw(),
            true,
            3,
            Some("groupArray((v * 8.0))"),
        ),
        // At most 256 series: a lookup, the listed node, the read in.
        (
            "looked up, then listed, histogram",
            "sum by (i) (h * 2)",
            raw(),
            true,
            3,
            Some("(v * 2.0) AS v"),
        ),
        // Some of a name's series: listed, as all of them are.
        (
            "rate raw, some of the series",
            r#"sum(rate(gs{i="a"}[5m]) * 8)"#,
            raw(),
            false,
            1,
            Some("groupArray((v * 8.0))"),
        ),
        // None of a name's series, at a level: an instant sends nothing.
        (
            "level instant of nothing",
            r#"sum(rate(gs{i="gone"}[8h]) * 8)"#,
            cc_instant(anchor),
            false,
            0,
            None,
        ),
        (
            "level range of nothing",
            r#"sum(rate(gs{i="gone"}[12m]) * 8)"#,
            level(),
            false,
            1,
            None,
        ),
        (
            "level range of no reading",
            r#"sum(gs{i="gone"} * 8)"#,
            level(),
            false,
            1,
            None,
        ),
        // Two reads beside the node, which are one without it.
        (
            "beside two reads",
            "sum(gs * 8) + scalar(avg(abs(w_total))) + scalar(avg(abs(gs)))",
            raw(),
            false,
            3,
            Some("(v * 8.0) AS v"),
        ),
        (
            "one number, one none",
            "sum(gs * 8) / sum(gs)",
            raw(),
            false,
            2,
            Some("(v * 8.0) AS v"),
        ),
        // Two aggregates of one selector are two nodes, each its number.
        (
            "two nodes",
            "sum(gs * 8) / sum(gs / 2)",
            raw(),
            false,
            2,
            Some("(v * 8.0) AS v"),
        ),
        (
            "outside",
            "sum(gs) * 8",
            raw(),
            false,
            1,
            Some("rank, fingerprint, v, is_hist"),
        ),
        (
            "histogram raw",
            "sum(h * 2)",
            raw(),
            false,
            2,
            Some("(v * 2.0) AS v"),
        ),
        (
            "histogram max",
            "max(h * 2)",
            raw(),
            false,
            2,
            Some("(v * 2.0) AS v"),
        ),
        (
            "histogram count",
            "count(h > 1)",
            raw(),
            false,
            2,
            Some("(v > 1.0)"),
        ),
        (
            "histogram added",
            "group(h + 1)",
            raw(),
            false,
            2,
            Some("(v + 1.0) AS v"),
        ),
        (
            "histogram level",
            "count(h / 2)",
            level(),
            false,
            3,
            Some("(v / 2.0) AS v"),
        ),
        // One of two nodes holds a histogram: both again raw, then its read.
        (
            "histogram level beside floats",
            "sum(gs * 8) + count(h * 2)",
            level(),
            false,
            5,
            None,
        ),
        (
            "mixed names",
            r#"count by (__name__) ({__name__=~"gs|h"} > 2)"#,
            raw(),
            false,
            2,
            Some("(v > 2.0)"),
        ),
        // A filter drops the histogram with its annotation; the floats stay.
        (
            "mixed group",
            r#"max({__name__=~"gs|h"} > 3)"#,
            raw(),
            false,
            2,
            Some("(v > 3.0)"),
        ),
    ]
}

/// The engine T-P5c-8 asks: over `landed`'s levels, a minute past `anchor`.
async fn p5c_engine(
    landed: &P4bDb,
    cache: &Arc<LabelCache>,
    anchor: i64,
    config: MetricsConfig,
) -> MetricsEngine {
    MetricsEngine::new(
        ChClient::new(shard1_config(&landed.fixture.db))
            .await
            .expect("connect"),
        Arc::clone(cache),
        config,
    )
    .with_rollup_levels(Arc::clone(&landed.slot))
    .with_now_ms(anchor + MIN)
}

/// One request of T-P5c-8, pushed under `comment` and read in: what the
/// evaluator answers over the samples read in, and what is wrong with the
/// pushed answer or with what either's explain says of the node.
async fn p5c_ask(
    landed: &P4bDb,
    anchor: i64,
    (name, query, params, short, ..): &P5cCase,
    org: &str,
    comment: &str,
) -> (String, Vec<String>) {
    let expr = parse(query).expect("parses");
    let cache = if *short { &landed.short } else { &landed.warm };
    let mut answers = Vec::new();
    let mut failures = Vec::new();
    for push in [true, false] {
        let engine = p5c_engine(landed, cache, anchor, engine_config(&landed.fixture.db)).await;
        let engine = if push {
            engine.with_query_log_comment(comment)
        } else {
            engine.without_push()
        };
        let (result, notes, explain) = engine
            .query_explained(&cc_tenant(org), &expr, params)
            .await
            .unwrap_or_else(|error| panic!("{name} '{org}' {push}: {error:?}"));
        let says = |text: &str| explain.stages.iter().any(|stage| stage.sql == text);
        let histogram = name.contains("histogram") || name.contains("mixed");
        // Explain says where the members are looked up.
        let looked_up = match *name {
            "no name" => "read in the pushed statement",
            "rate raw looked up" => "label lookup: ",
            _ => "",
        };
        let told = explain.stages.iter().any(|stage| {
            stage.name == "series_resolution"
                && (stage.sql.contains(looked_up)
                    || stage.note.as_deref().unwrap_or("").contains(looked_up))
        });
        if (push && !looked_up.is_empty() && !told)
            || says("declined: HistogramSamples") != (push && histogram)
            || says("declined: NoSeriesListed") != (push && name.starts_with("level range of no"))
        {
            failures.push(format!("{name} '{org}' {push}: {:?}", explain.stages));
        }
        answers.push(format!("{:?}\n{result:?}", notes.as_strings(query, 10, 10)));
    }
    if answers[0] != answers[1] {
        failures.push(format!(
            "{name} '{org}': the answers differ: {}",
            p4a_first_diff(&answers[0], &answers[1]).unwrap_or_default()
        ));
    }
    (answers.swap_remove(1), failures)
}

/// **T-P5c-8**: a number inside an aggregate on the cluster, both tenants
/// (other values), raw and at a level, listed, looked up and with no name,
/// over a plain selector and a range function, over floats, histograms and
/// both, the levels built to 40 minutes before the end: the pushed request
/// answers what the evaluator answers over the samples read in, to the last
/// digit, in the series' order and with its annotations; it sends the
/// statements its case names, the node's holding the number; and its explain
/// shows the node declined where it held a histogram.
#[tokio::test(flavor = "multi_thread")]
async fn t_p5c_8_a_number_inside_answers_the_evaluator_on_the_cluster() {
    if skipping() {
        return;
    }
    let anchor = cc_text_anchor().await;
    let landed = p4b_database(
        &pulsus_testkit::test_db("pulsus_read_it_p5c"),
        anchor,
        40 * MIN,
    )
    .await;
    p5a_land_wide(&landed.fixture).await;
    let stamp = format!("{}_p5c_{}", landed.fixture.db, std::process::id());
    let cases = p5c_cases(anchor);
    let requests = cc_requests(&cases);
    let comment = |name: &str, org: &str| format!("{stamp}_{}_{org}", name.replace(' ', "_"));
    let ran = cc_side_by_side(&requests, async |(case, org)| {
        p5c_ask(&landed, anchor, case, org, &comment(case.0, org)).await
    })
    .await;
    let mut failures: Vec<String> = ran.iter().flat_map(|run| run.1.clone()).collect();
    let answered = ran.iter().filter(|run| run.0.contains("labels")).count();
    if answered < ran.len() - 14 {
        failures.push(format!("only {answered} of {} requests answer", ran.len()));
    }
    let log = cc_log(&landed.fixture, &stamp).await;
    for ((name, _, _, _, statements, holds), org) in &requests {
        let sent = log.sent(&comment(name, org));
        // Every statement that computes the node holds its number.
        let is_node = |sql: &str| sql.contains(" AS grid_start") || sql.contains("AS grid_start,");
        let nodes: Vec<&str> = sent
            .iter()
            .map(|statement| statement.query.as_str())
            .filter(|sql| is_node(sql))
            .collect();
        let holding = |text: &str| nodes.iter().filter(|sql| sql.contains(text)).count();
        let held = holds.is_none_or(|text| match *name {
            "two nodes" => [nodes.len(), holding(text), holding("(v / 2.0) AS v")] == [2, 1, 1],
            "one number, one none" => [nodes.len(), holding(text)] == [2, 1],
            _ => !nodes.is_empty() && holding(text) == nodes.len(),
        });
        // Its series are listed, so the statement waits for a replica.
        let waits = sent
            .iter()
            .any(|statement| statement.settings.contains("max_replica_delay"));
        let settled = *name != "rate raw, some of the series" || waits;
        if sent.len() != *statements || !held || !settled {
            let texts: Vec<&str> = sent.iter().map(|one| one.query.as_str()).collect();
            failures.push(format!(
                "{name} '{org}': {} statements, want {statements} and {holds:?}:\n{}",
                sent.len(),
                texts.join("\n--\n")
            ));
        }
    }
    // A range function at a level: the counts of histogram samples and the
    // built time are charged nothing, so a filter that leaves no point is
    // answered at any cap.
    let level = cc_range(anchor, 4 * HOUR, MIN);
    for query in [
        "sum(rate(w_total[12m]) * 8 > Inf)",
        "count without (job) (increase(w_total[12m]) > Inf)",
    ] {
        let expr = parse(query).expect("parses");
        for (org, cap) in CC_TENANTS.iter().flat_map(|org| [(org, 1), (org, 0)]) {
            let mut config = engine_config(&landed.fixture.db);
            config.max_samples = cap;
            let answer = p5c_engine(&landed, &landed.warm, anchor, config)
                .await
                .query(&cc_tenant(org), &expr, &level)
                .await;
            if answer.is_err() {
                failures.push(format!("{query} '{org}' at {cap}: {answer:?}"));
            }
        }
    }
    // A series registered since the cache was filled: some of a name's
    // series are listed, so neither way counts it yet.
    let expr = parse(r#"count(rate(gs{i=~"a|e"}[5m]) * 8)"#).expect("parses");
    let unseen = [CcSeries {
        metric: "gs",
        index: 4,
        labels: r#"{"i":"e","job":"x"}"#.to_string(),
        value_type: 0,
        first: landed.fixture.hi - 99 * CC_SCRAPE,
        last: landed.fixture.hi,
    }];
    for org in CC_TENANTS {
        cc_register(&landed.fixture, org, &unseen).await;
        cc_land_samples(&landed.fixture, org, &unseen, "toFloat64(n)", "1").await;
        for push in [true, false] {
            let config = engine_config(&landed.fixture.db);
            let engine = p5c_engine(&landed, &landed.warm, anchor, config).await;
            let engine = if push { engine } else { engine.without_push() };
            let answer = engine
                .query(&cc_tenant(org), &expr, &cc_instant(anchor))
                .await;
            let counted = matches!(&answer, Ok((QueryResult::Vector(samples), _))
                if samples.len() == 1 && samples[0].value == 1.0);
            if !counted {
                failures.push(format!("a new series '{org}' {push}: {answer:?}"));
            }
        }
    }
    drop_database(&landed.fixture.bootstrap, &landed.fixture.db).await;
    assert!(failures.is_empty(), "T-P5c-8:\n{}", failures.join("\n"));
}

/// The range functions step P7a computes in the database: how each is
/// written over `RANGE`, and whether its last digits may differ.
const P7A_FUNCTIONS: [(&str, bool); 16] = [
    ("max_over_time(RANGE)", false),
    ("min_over_time(RANGE)", false),
    ("sum_over_time(RANGE)", false),
    ("count_over_time(RANGE)", false),
    ("last_over_time(RANGE)", false),
    ("present_over_time(RANGE)", false),
    ("quantile_over_time(0.9, RANGE)", false),
    ("avg_over_time(RANGE)", true),
    ("stddev_over_time(RANGE)", true),
    ("stdvar_over_time(RANGE)", true),
    ("changes(RANGE)", false),
    ("resets(RANGE)", false),
    ("idelta(RANGE)", false),
    ("delta(RANGE)", true),
    ("deriv(RANGE)", true),
    ("predict_linear(RANGE, 600)", true),
];

/// Whether two answers have the same series in the same order, the same
/// times, and values equal in every bit, or `within` of one another.
fn p7a_same(got: &QueryResult, want: &QueryResult, within: f64) -> bool {
    let close = |got: f64, want: f64| {
        got.to_bits() == want.to_bits() || within > 0.0 && (got - want).abs() <= within
    };
    match (got, want) {
        (QueryResult::Vector(got), QueryResult::Vector(want)) => {
            got.len() == want.len()
                && got
                    .iter()
                    .zip(want)
                    .all(|(got, want)| got.labels == want.labels && close(got.value, want.value))
        }
        (QueryResult::Matrix(got), QueryResult::Matrix(want)) => {
            got.len() == want.len()
                && got.iter().zip(want).all(|(got, want)| {
                    got.labels == want.labels
                        && got.points.len() == want.points.len()
                        && got
                            .points
                            .iter()
                            .zip(&want.points)
                            .all(|(got, want)| got.0 == want.0 && close(got.1, want.1))
                })
        }
        _ => false,
    }
}

/// **T-P7a-L6**: each function on the cluster, whose two shards each hold a
/// part of the series: both tenants, raw and at a level, the range and the
/// instant, listed and looked up, a number beside it, a join: the pushed
/// request answers what the evaluator answers over the samples read in, and
/// sends one statement, which holds the function, after a lookup or without.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7a_l6_each_function_answers_the_evaluator_on_the_cluster() {
    if skipping() {
        return;
    }
    let anchor = cc_text_anchor().await;
    let landed = p4b_database(
        &pulsus_testkit::test_db("pulsus_read_it_p7a"),
        anchor,
        40 * MIN,
    )
    .await;
    let stamp = format!("{}_p7a_{}", landed.fixture.db, std::process::id());
    let forms = [
        (
            "raw",
            "sum by (job) (OF)",
            "gs[5m]",
            cc_range(anchor, 2 * HOUR, 15_000),
            false,
        ),
        (
            "looked up",
            "max by (i) (OF)",
            "gs[5m]",
            cc_range(anchor, 2 * HOUR, 15_000),
            true,
        ),
        (
            "level",
            "avg by (job) (OF)",
            "gs[12m]",
            cc_range(anchor, 4 * HOUR, MIN),
            false,
        ),
        (
            "level keyed",
            "min by (i) (OF)",
            "gs[12m]",
            cc_range(anchor, 4 * HOUR, MIN),
            true,
        ),
        ("instant", "sum(OF)", "gs[8h]", cc_instant(anchor), false),
        (
            "number",
            "sum(OF * 8)",
            "gs[5m]",
            cc_range(anchor, 2 * HOUR, MIN),
            false,
        ),
        (
            "join",
            "sum by (i) (OF - rate(gs[5m]))",
            "gs[5m]",
            cc_range(anchor, 2 * HOUR, MIN),
            false,
        ),
    ];
    let cases: Vec<(String, String, bool, &MetricQueryParams, bool)> = forms
        .iter()
        .flat_map(|(form, around, range, params, short)| {
            P7A_FUNCTIONS.iter().map(move |(function, near)| {
                let query = around.replace("OF", &function.replace("RANGE", range));
                let name = function.split('(').next().expect("a name");
                (
                    format!("{form} {name}").replace(' ', "_"),
                    query,
                    *near,
                    params,
                    *short,
                )
            })
        })
        .collect();
    let requests = cc_requests(&cases);
    let comment = |name: &str, org: &str| format!("{stamp}_{name}_{org}");
    let ran = cc_side_by_side(&requests, async |((name, query, _, params, short), org)| {
        let expr = parse(query).expect("parses");
        let cache = if *short { &landed.short } else { &landed.warm };
        let config = || engine_config(&landed.fixture.db);
        let pushed = p5c_engine(&landed, cache, anchor, config())
            .await
            .with_query_log_comment(comment(name, org))
            .query(&cc_tenant(org), &expr, params)
            .await;
        let read_in = p5c_engine(&landed, cache, anchor, config())
            .await
            .without_push()
            .query(&cc_tenant(org), &expr, params)
            .await;
        (pushed, read_in)
    })
    .await;
    let log = cc_log(&landed.fixture, &stamp).await;
    let mut failures = Vec::new();
    let mut at_levels = 0;
    for (((name, query, near, _, short), org), (pushed, read_in)) in requests.iter().zip(&ran) {
        // `gs` stays under 100, so this is one part in 10^12 of the largest.
        let within = if *near { 1e-10 } else { 0.0 };
        let same = matches!((pushed, read_in), (Ok((got, told)), Ok((want, notes)))
            if p7a_same(got, want, within)
                && told.as_strings(query, 10, 10) == notes.as_strings(query, 10, 10)
                && !matches!(want, QueryResult::Matrix(series) if series.is_empty()));
        let sent = log.sent(&comment(name, org));
        let at_level = sent.iter().any(|one| one.query.contains("t_end > "));
        at_levels += usize::from(at_level);
        // Where the label cache does not list the series, they are looked up
        // first.
        let want = 1 + usize::from(*short);
        let calls = sent.iter().filter(|one| one.query.contains("ToGrid"));
        let computed = sent.len() == want && calls.count() == 1;
        if !same || !computed {
            failures.push(format!(
                "{query} '{org}': {} statements; pushed {:.300}\n read in {:.300}",
                sent.len(),
                format!("{pushed:?}"),
                format!("{read_in:?}")
            ));
        }
    }
    println!(
        "T-P7a-L6: {} requests, {at_levels} at a level",
        requests.len()
    );
    if at_levels != 36 {
        failures.push(format!("{at_levels} requests read a level"));
    }
    drop_database(&landed.fixture.bootstrap, &landed.fixture.db).await;
    assert!(failures.is_empty(), "T-P7a-L6:\n{}", failures.join("\n"));
}

/// **T-P4b-2**: every uncapped run and every §6 pin with a positive charge
/// answers at its charge, with the uncapped answer, and refuses one below
/// with exactly `MetricSamples { cap }`; b10s answers at 5,500 (T-P4b-8).
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_2_the_refusal_moves_with_the_charge() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    let mut seen = 0;
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let (db, id, org) = p4b_fields(key);
        let text = key.split('\t').nth(3).expect("the text cap");
        let scap = text
            .strip_prefix("text ")
            .map(|c| c.parse::<u64>().expect("a cap"));
        let charge = match (scap, p4b_declared(db, id, org)) {
            (None, Some((c, _))) => c,
            _ => outcome.charge,
        };
        if outcome.status != "ok" || charge == 0 {
            continue;
        }
        // Every answer, at a statement cap or not, is the uncapped run's
        // (main's, T-P4b-1).
        let main = rec
            .get(&p4b_key(db, id, org, None, None))
            .map(|m| m.answer.as_str());
        if main != Some(outcome.answer.as_str()) {
            failures.push(format!("{key}: its answer is not the uncapped run's"));
        }
        for (cap, want) in [
            (charge, "ok".to_string()),
            (
                charge - 1,
                format!("MetricSamples {{ cap: {} }}", charge - 1),
            ),
        ] {
            seen += 1;
            let ck = p4b_key(db, id, org, scap, Some(cap));
            match rec.get(&ck) {
                Some(c)
                    if c.status == want && (want != "ok" || Some(c.answer.as_str()) == main) => {}
                Some(c) => failures.push(format!("{ck}: {}, want {want}", c.status)),
                None => failures.push(format!("{ck}: not run")),
            }
        }
    }
    for org in CC_TENANTS.iter().filter(|_| p4b_only().is_none()) {
        let ck = p4b_key("full", "b10s", org, None, Some(5_500));
        if rec.get(&ck).map(|c| c.status.as_str()) != Some("ok") {
            failures.push(format!("{ck}: not answered"));
        }
    }
    if p4b_only().is_none() && seen < 2 * 100 {
        failures.push(format!("{seen} cap runs"));
    }
    assert!(failures.is_empty(), "T-P4b-2:\n{}", failures.join("\n"));
}

/// **T-P4b-3**: the level rows of the lib test (`flags` 0 to 3, `t_last`
/// 0, a stale reading) through `last_events()` on the cluster give each
/// row's `Last` events as `level_points` does: the same times, the value
/// bits on value rows, the stale events.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_3_the_statements_last_events_are_the_decoders() {
    if skipping() {
        return;
    }
    const STALE: u64 = pulsus_model::STALE_NAN_BITS;
    let rows: [(i64, i64, u64, u8); 7] = [
        (60_000, 45_000, 0x3ff8_0000_0000_0000, 0),
        (120_000, 105_000, 0x4004_0000_0000_0000, 1),
        (180_000, 165_000, 0x7ff8_0000_0000_0001, 2),
        (240_000, 225_000, 0x7ff8_0000_0000_0001, 3),
        (300_000, 0, 0, 1),
        (360_000, 0, 0, 0),
        (420_000, 405_000, STALE, 0),
    ];
    let want: [&[(i64, u64, bool)]; 7] = [
        &[(45_000, 0x3ff8_0000_0000_0000, false)],
        &[(105_000, 0x4004_0000_0000_0000, false), (120_000, 0, true)],
        &[(165_000, 0x7ff8_0000_0000_0001, false)],
        &[(225_000, 0x7ff8_0000_0000_0001, false), (240_000, 0, true)],
        &[(300_000, 0, true)],
        &[],
        &[(405_000, 0, true)],
    ];
    let values = rows
        .iter()
        .map(|(e, l, b, f)| format!("({e}, {l}, reinterpretAsFloat64(toUInt64({b})), {f})"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT arrayStringConcat(arrayMap(p -> concat(toString(p.1), ':', \
                toString(reinterpretAsUInt64(p.2)), ':', toString(p.3), ':', toString(p.4)), {}), ' ') AS ev \
         FROM (SELECT t_end, t_last, last, flags FROM values('t_end Int64, t_last Int64, last Float64, flags UInt8', {values})) \
         ORDER BY t_end",
        pulsus_read::metrics::render::routed::last_events()
    );
    let client = ChClient::new(shard1_config("default"))
        .await
        .expect("connect");
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Ev {
        ev: String,
    }
    let got: Vec<String> = match client.query_stream::<Ev>(&sql, &QuerySettings::new()).await {
        Ok(mut st) => {
            let mut decoded = Vec::new();
            while let Some(next_row) = st.next().await {
                match next_row {
                    Ok(r) => decoded.push(r.ev),
                    Err(e) => {
                        decoded.push(format!("the statement failed: {e}"));
                        break;
                    }
                }
            }
            decoded
        }
        Err(e) => vec![format!("the statement failed: {e}")],
    };
    let mut failures = Vec::new();
    if got.len() != rows.len() {
        failures.push(format!("{} rows: {got:?}", got.len()));
    }
    for ((row, want), got) in rows
        .iter()
        .zip(want)
        .zip(&got)
        .filter(|_| got.len() == rows.len())
    {
        let events: Vec<(i64, u64, bool)> = got
            .split(' ')
            .filter(|e| !e.is_empty())
            .map(|event| {
                let fields: Vec<&str> = event.split(':').collect();
                let stale = fields[2] == "1";
                // A stale event's value is never read (the statement drops it).
                let bits = if stale {
                    0
                } else {
                    fields[1].parse().expect("bits")
                };
                (fields[0].parse().expect("time"), bits, stale)
            })
            .collect();
        if events != want {
            failures.push(format!("{row:x?}: {events:x?}, want {want:x?}"));
        }
    }
    assert!(failures.is_empty(), "T-P4b-3:\n{}", failures.join("\n"));
}

/// The three lag settings with the test config's delay, as the query log
/// and the explain-only list record them.
const P4B_LAG_SET: [&str; 3] = [
    "fallback_to_stale_replicas_for_distributed_queries=1",
    "max_replica_delay_for_distributed_queries=5",
    "prefer_localhost_replica=1",
];

/// Whether a statement of `kind` keeps the lag settings (plan-P4b §6,
/// settings by kind): a routed list, a node, a listed push, a listed re-read
/// and the sample reads do; a routed lookup, a lookup re-read and a label lookup
/// carry none.
fn p4b_keeps_lag(kind: &str, sql: &str) -> Option<bool> {
    match kind {
        "node" | "routed list" | "re-read list" | "float" | "histogram" | "paired" => Some(true),
        "routed lookup" | "re-read lookup" | "label lookup" => Some(false),
        "raw range push" | "level range push" | "raw instant push" => Some(true),
        // Listed, its series are a literal set; looked up inside, they come
        // from a nested read of the series table (docs/configuration.md).
        "raw grouped push" => Some(!sql.contains("metric_series")),
        _ => None,
    }
}

/// **T-P4b-4**: every run, uncapped or at a §6 pin, both tenants: each
/// statement's kind decides its settings. In the explain-only list, a kept
/// kind carries the three lag keys with the test config's values and the
/// others none; in the query log of the plain run, a kept kind carries
/// `max_replica_delay_for_distributed_queries=5` and the others not (the
/// log records only settings that differ from the server's).
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_4_each_statement_kind_keeps_its_settings() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    let mut kinds = std::collections::BTreeMap::<&str, usize>::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        for (query, set) in &outcome.sent {
            let kind = p4b_kind(query);
            *kinds.entry(kind).or_default() += 1;
            let delay = set
                .split(',')
                .any(|s| s == "max_replica_delay_for_distributed_queries=5");
            match p4b_keeps_lag(kind, query) {
                Some(keep) if keep == delay => {}
                _ => failures.push(format!("{key}: sent {kind}:{} with {set:?}", query.len())),
            }
        }
        for (query, set) in &outcome.eo_statements {
            let kind = p4b_kind(query);
            let want: Vec<String> = match p4b_keeps_lag(kind, query) {
                Some(true) => P4B_LAG_SET.iter().map(|s| s.to_string()).collect(),
                Some(false) => Vec::new(),
                None => vec!["a known kind".to_string()],
            };
            if *set != want {
                failures.push(format!("{key}: listed {kind}:{} with {set:?}", query.len()));
            }
        }
    }
    for kind in [
        "node",
        "routed list",
        "routed lookup",
        "re-read list",
        "re-read lookup",
        "label lookup",
        "float",
        "histogram",
        "paired",
        "raw range push",
    ] {
        if p4b_only().is_none() && kinds.get(kind).copied().unwrap_or(0) == 0 {
            failures.push(format!("no {kind} statement was sent"));
        }
    }
    assert!(failures.is_empty(), "T-P4b-4:\n{}", failures.join("\n"));
}

/// **T-P4b-6**: every run, uncapped or at a §6 pin, both tenants: the
/// explain-only list sends nothing, and each statement it lists, by text
/// and settings, is one its plain run sent.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_6_explain_only_lists_what_the_run_sends() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        if outcome.eo_status != "ok" || outcome.eo_sent != 0 {
            failures.push(format!(
                "{key}: explain-only {} sent {}",
                outcome.eo_status, outcome.eo_sent
            ));
        }
        for (query, _) in &outcome.eo_statements {
            if !outcome.sent.iter().any(|(s, _)| s == query) {
                failures.push(format!(
                    "{key}: listed {} the run did not send",
                    p4b_form(query)
                ));
            }
        }
    }
    let (_, rec) = p4b_subject().await;
    for org in CC_TENANTS {
        for (id, node) in [("b13", true), ("b9", true), ("b7e", false)] {
            let key = p4b_key("full", id, org, None, None);
            let Some(outcome) = rec.get(&key) else {
                if p4b_only().is_none() {
                    failures.push(format!("{key}: not recorded"));
                }
                continue;
            };
            let names: Vec<&str> = outcome.eo_stages.iter().map(|(n, _)| n.as_str()).collect();
            let entry = if node { "node 0: " } else { "selector 0: " };
            let ok = outcome.undetermined.len() == 1
                && outcome.undetermined[0].starts_with(entry)
                && if node {
                    outcome
                        .eo_stages
                        .iter()
                        .any(|(n, sql)| n == "grouped_fetch" && p4b_is_node(sql))
                        && names.contains(&"rollup_route")
                } else {
                    names.contains(&"rollup_piece")
                        && outcome.eo_stages.iter().any(|(n, sql)| {
                            n == "pushed_aggregate" && sql == "declined: NoSeriesListed"
                        })
                };
            if !ok {
                failures.push(format!("{key}: {names:?} {:?}", outcome.undetermined));
            }
        }
    }
    assert!(failures.is_empty(), "T-P4b-6:\n{}", failures.join("\n"));
}

/// **T-P4b-8**: C21's late histogram: b10s and b10s2, both tenants, six
/// statements, the node kept then pushed again raw (issue #989 step P9:
/// the last two statements the raw pushes), §4's charges and main's
/// answers (b10s at 5,500: T-P4b-2); wbig at 30,350: five statements
/// (`w_total`'s listed raw push passes that cap, so its lookup push and
/// listed read are sent), charge 30,601, refused at 30,600; at 54,000 the
/// two nodes first, then the two raw pushes, charge 21,601.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_8_a_late_histogram_drops_the_kept_node() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let answers = p4b_blocks(include_str!("golden/promql_compiler/p4b_answers.tsv"));
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        for id in ["b10s", "b10s2"] {
            let key = p4b_key("full", id, org, None, None);
            let Some(outcome) = rec.get(&key) else {
                if p4b_only().is_none() {
                    failures.push(format!("{key}: not recorded"));
                }
                continue;
            };
            let forms: Vec<&str> = outcome.sent.iter().map(|(q, _)| p4b_kind(q)).collect();
            let nodes = forms.iter().filter(|f| **f == "node").count();
            let last_two = forms.len() == 6
                && forms[4..].iter().all(|f| *f == "raw grouped push")
                && forms[..4].iter().all(|f| *f != "raw grouped push");
            if (forms.len(), nodes, last_two) != (6, 2, true) {
                failures.push(format!("{key}: {forms:?}"));
            }
            // §4's charge, and main's answer (b10s2's grid is not the
            // level's, so a node kept past the histogram answers otherwise).
            let charge = p4b_declared("full", id, org).map(|(c, _)| c);
            let answer = format!("=== {key}\t{}\n{}\n", outcome.status, outcome.answer);
            if outcome.status != "ok"
                || Some(outcome.charge) != charge
                || answers.get(&key) != Some(&answer)
            {
                failures.push(format!(
                    "{key}: {} {}, want ok {charge:?} and main's answer",
                    outcome.status, outcome.charge
                ));
            }
        }
        let Some(outcome) = rec.get(&p4b_key("full", "wbig", org, Some(30_350), None)) else {
            if p4b_only().is_none() {
                failures.push(format!("wbig 30,350 '{org}': not recorded"));
            }
            continue;
        };
        let refused = rec
            .get(&p4b_key("full", "wbig", org, Some(30_350), Some(30_600)))
            .map(|c| c.status.as_str());
        if refused != Some("MetricSamples { cap: 30600 }") {
            failures.push(format!("wbig 30,350 '{org}' at 30,600: {refused:?}"));
        }
        if (outcome.status.as_str(), outcome.charge, outcome.sent.len()) != ("ok", 30_601, 5) {
            failures.push(format!(
                "wbig 30,350 '{org}': {} {} in {}",
                outcome.status,
                outcome.charge,
                outcome.sent.len()
            ));
        }
        let Some(outcome) = rec.get(&p4b_key("full", "wbig", org, Some(54_000), None)) else {
            continue;
        };
        let forms: Vec<&str> = outcome.sent.iter().map(|(q, _)| p4b_kind(q)).collect();
        let ok = forms.len() == 4
            && forms[..2] == ["node", "node"]
            && forms[2..].iter().all(|f| *f == "raw grouped push")
            && (outcome.status.as_str(), outcome.charge) == ("ok", 21_601);
        if !ok {
            failures.push(format!(
                "wbig 54,000 '{org}': {} {} {forms:?}",
                outcome.status, outcome.charge
            ));
        }
    }
    assert!(failures.is_empty(), "T-P4b-8:\n{}", failures.join("\n"));
}

/// plan-P4b §6's bands after the change, a pinned cap on `full`: the
/// request, tenant, cap, charge and each statement sent as `kind:length`,
/// sorted (T-P4b-9).
const P4B_BANDS: &[(&str, &str, u64, u64, &str)] = &[
    ("b1", "", 3000, 950, "routed lookup:5955"),
    ("b1", "", 3505, 950, "routed lookup:5955"),
    ("b1", "", 3506, 950, "routed list:3505"),
    ("b1", "", 3600, 950, "routed list:3505"),
    ("b1", "", 3698, 950, "routed list:3505"),
    ("b1", "", 3699, 904, "node:3698"),
    ("b1", "t2", 3000, 950, "routed lookup:5985"),
    ("b1", "t2", 3513, 950, "routed lookup:5985"),
    ("b1", "t2", 3514, 950, "routed list:3513"),
    ("b1", "t2", 3600, 950, "routed list:3513"),
    ("b1", "t2", 3702, 950, "routed list:3513"),
    ("b1", "t2", 3703, 904, "node:3702"),
    (
        "b10s",
        "",
        1889,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        1890,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        2439,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        2989,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        2990,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3183,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3377,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3378,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3441,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3505,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        3506,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s",
        "",
        3691,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s",
        "",
        3877,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s",
        "",
        3878,
        467,
        "label lookup:792 label lookup:794 node:3377 node:3877 raw grouped push:2496 raw grouped push:2897",
    ),
    (
        "b10s",
        "",
        744,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        794,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        795,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        796,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "",
        797,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s",
        "t2",
        1893,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        1894,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        2445,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        2997,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        2998,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3189,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3381,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3382,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3447,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3513,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        3514,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s",
        "t2",
        3697,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s",
        "t2",
        3881,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s",
        "t2",
        3882,
        479,
        "label lookup:798 label lookup:800 node:3381 node:3881 raw grouped push:2500 raw grouped push:2901",
    ),
    (
        "b10s",
        "t2",
        750,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        800,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        801,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        802,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s",
        "t2",
        803,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "",
        1889,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        1890,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        2439,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        2989,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        2990,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3183,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3377,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3378,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3441,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3505,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        3506,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s2",
        "",
        3691,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s2",
        "",
        3877,
        4728,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b10s2",
        "",
        3878,
        712,
        "label lookup:792 label lookup:794 node:3377 node:3877 raw grouped push:2496 raw grouped push:2897",
    ),
    (
        "b10s2",
        "",
        744,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        794,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        795,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        796,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "",
        797,
        5706,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b10s2",
        "t2",
        1893,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        1894,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        2445,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        2997,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        2998,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3189,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3381,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3382,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3447,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3513,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        3514,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s2",
        "t2",
        3697,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s2",
        "t2",
        3881,
        4728,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b10s2",
        "t2",
        3882,
        715,
        "label lookup:798 label lookup:800 node:3381 node:3881 raw grouped push:2500 raw grouped push:2901",
    ),
    (
        "b10s2",
        "t2",
        750,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        800,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        801,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        802,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b10s2",
        "t2",
        803,
        5706,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    ("b13", "", 3000, 120, "routed lookup:5951"),
    ("b13", "", 3700, 120, "routed list:3506"),
    ("b13", "", 3879, 120, "routed list:3506"),
    ("b13", "", 3880, 30, "node:3879"),
    ("b13", "t2", 3000, 120, "routed lookup:5981"),
    ("b13", "t2", 3700, 120, "routed list:3514"),
    ("b13", "t2", 3883, 120, "routed list:3514"),
    ("b13", "t2", 3884, 30, "node:3883"),
    (
        "b14",
        "",
        1402,
        4870,
        "float:396 histogram:559 routed lookup:5955",
    ),
    (
        "b14",
        "",
        1452,
        4870,
        "float:396 histogram:559 routed lookup:5955",
    ),
    ("b14", "", 1453, 4870, "paired:1452 routed lookup:5955"),
    ("b14", "", 3506, 4870, "paired:1452 routed list:3505"),
    ("b14", "", 3698, 4870, "paired:1452 routed list:3505"),
    ("b14", "", 3699, 4824, "node:3698 paired:1452"),
    (
        "b14",
        "t2",
        1406,
        4870,
        "float:398 histogram:561 routed lookup:5985",
    ),
    (
        "b14",
        "t2",
        1456,
        4870,
        "float:398 histogram:561 routed lookup:5985",
    ),
    ("b14", "t2", 1457, 4870, "paired:1456 routed lookup:5985"),
    ("b14", "t2", 3514, 4870, "paired:1456 routed list:3513"),
    ("b14", "t2", 3702, 4870, "paired:1456 routed list:3513"),
    ("b14", "t2", 3703, 4824, "node:3702 paired:1456"),
    (
        "b29",
        "",
        1889,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        1890,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        2439,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        2989,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        2990,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3183,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3377,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed list:2989 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3378,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3441,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3505,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read lookup:3714 routed lookup:5955",
    ),
    (
        "b29",
        "",
        3506,
        4740,
        "label lookup:792 label lookup:794 node:3377 raw grouped push:2496 re-read list:1889 routed list:3505",
    ),
    (
        "b29",
        "",
        744,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        794,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        795,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        796,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "",
        797,
        5719,
        "label lookup:792 label lookup:794 re-read lookup:3714 routed lookup:5949 routed lookup:5955",
    ),
    (
        "b29",
        "t2",
        1893,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        1894,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        2445,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        2997,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        2998,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3189,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3381,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed list:2997 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3382,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3447,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3513,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read lookup:3732 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        3514,
        4740,
        "label lookup:798 label lookup:800 node:3381 raw grouped push:2500 re-read list:1893 routed list:3513",
    ),
    (
        "b29",
        "t2",
        750,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        800,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        801,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        802,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b29",
        "t2",
        803,
        5719,
        "label lookup:798 label lookup:800 re-read lookup:3732 routed lookup:5979 routed lookup:5985",
    ),
    (
        "b8",
        "",
        3000,
        1914,
        "routed lookup:5949 routed lookup:5955",
    ),
    ("b8", "", 3500, 1914, "routed list:3497 routed lookup:5955"),
    ("b8", "", 3600, 1914, "routed list:3497 routed list:3505"),
    ("b8", "", 3698, 1914, "routed list:3497 routed list:3505"),
    ("b8", "", 3699, 1868, "node:3698 routed list:3497"),
    ("b8", "", 3754, 1868, "node:3698 routed list:3753"),
    ("b8", "", 3760, 1868, "node:3698 routed list:3753"),
    ("b8", "", 3952, 1868, "node:3698 routed list:3753"),
    ("b8", "", 3953, 1868, "node:3952 routed list:3753"),
    (
        "b8",
        "t2",
        3000,
        1914,
        "routed lookup:5979 routed lookup:5985",
    ),
    (
        "b8",
        "t2",
        3508,
        1914,
        "routed list:3505 routed lookup:5985",
    ),
    ("b8", "t2", 3600, 1914, "routed list:3505 routed list:3513"),
    ("b8", "t2", 3702, 1914, "routed list:3505 routed list:3513"),
    ("b8", "t2", 3703, 1868, "node:3702 routed list:3505"),
    ("b8", "t2", 3762, 1868, "node:3702 routed list:3761"),
    ("b8", "t2", 3768, 1868, "node:3702 routed list:3761"),
    ("b8", "t2", 3956, 1868, "node:3702 routed list:3761"),
    ("b8", "t2", 3957, 1868, "node:3956 routed list:3761"),
    ("b9", "", 2500, 980, "routed lookup:5949"),
    ("b9", "", 2989, 980, "routed lookup:5949"),
    ("b9", "", 2990, 980, "routed list:2989"),
    ("b9", "", 3377, 980, "routed list:2989"),
    ("b9", "", 3378, 1, "node:3377 raw grouped push:2496"),
    ("b9", "t2", 2500, 980, "routed lookup:5979"),
    ("b9", "t2", 2997, 980, "routed lookup:5979"),
    ("b9", "t2", 2998, 980, "routed list:2997"),
    ("b9", "t2", 3381, 980, "routed list:2997"),
    ("b9", "t2", 3382, 1, "node:3381 raw grouped push:2500"),
    ("wb", "", 29500, 9000, "routed lookup:5981"),
    ("wb", "", 40000, 30, "node:29989"),
    ("wb", "t2", 29500, 9000, "routed lookup:6011"),
    ("wb", "t2", 40000, 30, "node:29993"),
    ("wbg", "", 10000, 9003, "node:3516 routed lookup:6237"),
    ("wbg", "", 16000, 9003, "node:3516 routed lookup:6237"),
    ("wbg", "", 16383, 9003, "node:3516 routed lookup:6237"),
    ("wbg", "", 16384, 9003, "node:16383 routed lookup:6237"),
    ("wbg", "", 29500, 9003, "node:16383 routed lookup:6237"),
    ("wbg", "", 29989, 9003, "node:16383 routed lookup:6237"),
    ("wbg", "", 29990, 33, "node:16383 node:29989"),
    (
        "wbg",
        "",
        3000,
        9120,
        "routed lookup:5951 routed lookup:5981",
    ),
    ("wbg", "", 30100, 33, "node:16383 node:29989"),
    ("wbg", "", 30245, 33, "node:16383 node:29989"),
    ("wbg", "", 30246, 33, "node:16383 node:30245"),
    ("wbg", "", 3516, 9120, "routed list:3506 routed lookup:5981"),
    ("wbg", "", 3517, 9003, "node:3516 routed lookup:5981"),
    ("wbg", "", 54000, 33, "node:16383 node:30245"),
    ("wbg", "", 6100, 9003, "node:3516 routed lookup:5981"),
    ("wbg", "t2", 10000, 9003, "node:3520 routed lookup:6267"),
    ("wbg", "t2", 16000, 9003, "node:3520 routed lookup:6267"),
    ("wbg", "t2", 16387, 9003, "node:3520 routed lookup:6267"),
    ("wbg", "t2", 16388, 9003, "node:16387 routed lookup:6267"),
    ("wbg", "t2", 29500, 9003, "node:16387 routed lookup:6267"),
    ("wbg", "t2", 29993, 9003, "node:16387 routed lookup:6267"),
    ("wbg", "t2", 29994, 33, "node:16387 node:29993"),
    (
        "wbg",
        "t2",
        3000,
        9120,
        "routed lookup:5981 routed lookup:6011",
    ),
    ("wbg", "t2", 30100, 33, "node:16387 node:29993"),
    ("wbg", "t2", 30249, 33, "node:16387 node:29993"),
    ("wbg", "t2", 30250, 33, "node:16387 node:30249"),
    (
        "wbg",
        "t2",
        3520,
        9120,
        "routed list:3514 routed lookup:6011",
    ),
    ("wbg", "t2", 3521, 9003, "node:3520 routed lookup:6011"),
    ("wbg", "t2", 54000, 33, "node:16387 node:30249"),
    ("wbg", "t2", 6100, 9003, "node:3520 routed lookup:6011"),
    ("wbi", "", 30000, 9000, "routed lookup:5981"),
    ("wbi", "", 30300, 9000, "routed lookup:5981"),
    ("wbi", "", 30301, 9000, "node:30300"),
    ("wbi", "", 40000, 9000, "node:30300"),
    ("wbi", "t2", 30000, 9000, "routed lookup:6011"),
    ("wbi", "t2", 30304, 9000, "routed lookup:6011"),
    ("wbi", "t2", 30305, 9000, "node:30304"),
    ("wbi", "t2", 40000, 9000, "node:30304"),
    (
        "wbig",
        "",
        10000,
        432001,
        "node:3379 raw grouped push:2497 routed lookup:6108",
    ),
    (
        "wbig",
        "",
        16000,
        432001,
        "node:3379 raw grouped push:2497 routed lookup:6108",
    ),
    (
        "wbig",
        "",
        16246,
        432001,
        "node:3379 raw grouped push:2497 routed lookup:6108",
    ),
    (
        "wbig",
        "",
        16247,
        432001,
        "node:16246 raw grouped push:2497 routed lookup:6108",
    ),
    (
        "wbig",
        "",
        2500,
        442440,
        "re-read lookup:3731 routed lookup:5945 routed lookup:5981",
    ),
    (
        "wbig",
        "",
        3000,
        442440,
        "re-read lookup:3731 routed list:2990 routed lookup:5981",
    ),
    (
        "wbig",
        "",
        30000,
        432001,
        "node:16246 raw grouped push:2497 routed lookup:6108",
    ),
    (
        "wbig",
        "",
        30350,
        30601,
        "node:16246 node:30300 raw grouped push:16699 raw grouped push:2497 raw grouped push:5187",
    ),
    (
        "wbig",
        "",
        30427,
        30601,
        "node:16246 node:30300 raw grouped push:16699 raw grouped push:2497 raw grouped push:5187",
    ),
    (
        "wbig",
        "",
        30428,
        21601,
        "node:16246 node:30427 raw grouped push:16699 raw grouped push:2497 raw grouped push:5187",
    ),
    (
        "wbig",
        "",
        3379,
        442440,
        "re-read lookup:3731 routed list:2990 routed lookup:5981",
    ),
    (
        "wbig",
        "",
        3380,
        441001,
        "node:3379 raw grouped push:2497 re-read lookup:3731 routed lookup:5981",
    ),
    (
        "wbig",
        "",
        54000,
        21601,
        "node:16246 node:30427 raw grouped push:16699 raw grouped push:2497",
    ),
    (
        "wbig",
        "",
        6000,
        441001,
        "node:3379 raw grouped push:2497 re-read lookup:3731 routed lookup:5981",
    ),
    (
        "wbig",
        "t2",
        10000,
        432001,
        "node:3383 raw grouped push:2501 routed lookup:6138",
    ),
    (
        "wbig",
        "t2",
        16000,
        432001,
        "node:3383 raw grouped push:2501 routed lookup:6138",
    ),
    (
        "wbig",
        "t2",
        16250,
        432001,
        "node:3383 raw grouped push:2501 routed lookup:6138",
    ),
    (
        "wbig",
        "t2",
        16251,
        432001,
        "node:16250 raw grouped push:2501 routed lookup:6138",
    ),
    (
        "wbig",
        "t2",
        2500,
        442440,
        "re-read lookup:3749 routed lookup:5975 routed lookup:6011",
    ),
    (
        "wbig",
        "t2",
        3000,
        442440,
        "re-read lookup:3749 routed list:2998 routed lookup:6011",
    ),
    (
        "wbig",
        "t2",
        30000,
        432001,
        "node:16250 raw grouped push:2501 routed lookup:6138",
    ),
    (
        "wbig",
        "t2",
        30350,
        30601,
        "node:16250 node:30304 raw grouped push:16703 raw grouped push:2501 raw grouped push:5197",
    ),
    (
        "wbig",
        "t2",
        30431,
        30601,
        "node:16250 node:30304 raw grouped push:16703 raw grouped push:2501 raw grouped push:5197",
    ),
    (
        "wbig",
        "t2",
        30432,
        21601,
        "node:16250 node:30431 raw grouped push:16703 raw grouped push:2501 raw grouped push:5197",
    ),
    (
        "wbig",
        "t2",
        3383,
        442440,
        "re-read lookup:3749 routed list:2998 routed lookup:6011",
    ),
    (
        "wbig",
        "t2",
        3384,
        441001,
        "node:3383 raw grouped push:2501 re-read lookup:3749 routed lookup:6011",
    ),
    (
        "wbig",
        "t2",
        54000,
        21601,
        "node:16250 node:30431 raw grouped push:16703 raw grouped push:2501",
    ),
    (
        "wbig",
        "t2",
        6000,
        441001,
        "node:3383 raw grouped push:2501 re-read lookup:3749 routed lookup:6011",
    ),
];

/// Issue #989 step P9 (plan-P9 §A.2): each P4b cap band P9 moves, by its
/// first sampled cap (`None` the default): the base's charge (its
/// committed record before the change) and the change's. In every one the
/// change's charge is the lower, so at a budget equal to it the change
/// answers and the base refuses: T-P4b-9's switching row, the change
/// refused one below.
const P4B_SWITCH: &[(&str, &str, Option<u64>, u64, u64)] = &[
    ("b10", "", None, 4769, 234),
    ("b10", "t2", None, 4769, 240),
    ("b10s", "", Some(3378), 5719, 4740),
    ("b10s", "", Some(3506), 5719, 4740),
    ("b10s", "", Some(3878), 5002, 467),
    ("b10s", "t2", Some(3382), 5719, 4740),
    ("b10s", "t2", Some(3514), 5719, 4740),
    ("b10s", "t2", Some(3882), 5008, 479),
    ("b10s2", "", Some(3378), 5706, 4728),
    ("b10s2", "", Some(3506), 5706, 4728),
    ("b10s2", "", Some(3878), 4995, 712),
    ("b10s2", "t2", Some(3382), 5706, 4728),
    ("b10s2", "t2", Some(3514), 5706, 4728),
    ("b10s2", "t2", Some(3882), 5001, 715),
    ("b15", "", None, 7069, 73),
    ("b15", "t2", None, 7069, 73),
    ("b29", "", Some(3378), 5719, 4740),
    ("b29", "", Some(3506), 5719, 4740),
    ("b29", "t2", Some(3382), 5719, 4740),
    ("b29", "t2", Some(3514), 5719, 4740),
    ("b9", "", Some(3378), 980, 1),
    ("b9", "t2", Some(3382), 980, 1),
    ("wbig", "", Some(3380), 442_440, 441_001),
    ("wbig", "", Some(10_000), 433_440, 432_001),
    ("wbig", "", Some(16_000), 433_440, 432_001),
    ("wbig", "", Some(16_247), 433_440, 432_001),
    ("wbig", "", Some(30_350), 442_440, 30_601),
    ("wbig", "", Some(30_428), 433_440, 21_601),
    ("wbig", "", Some(54_000), 442_440, 21_601),
    ("wbig", "", None, 433_440, 21_601),
    ("wbig", "t2", Some(3384), 442_440, 441_001),
    ("wbig", "t2", Some(10_000), 433_440, 432_001),
    ("wbig", "t2", Some(16_000), 433_440, 432_001),
    ("wbig", "t2", Some(16_251), 433_440, 432_001),
    ("wbig", "t2", Some(30_350), 442_440, 30_601),
    ("wbig", "t2", Some(30_432), 433_440, 21_601),
    ("wbig", "t2", Some(54_000), 442_440, 21_601),
    ("wbig", "t2", None, 433_440, 21_601),
];

/// **T-P4b-9**: every pinned cap of §6, each tenant at its own caps: the
/// statements sent (kind and length; T-P4b-4 holds their settings), the
/// charge, and the explain: below the node's length its
/// `declined: StatementTooLarge` stage then the fallback's stages; above it
/// the node's `grouped_fetch`. Issue #989 step P9: each band P9 moves, at
/// the change's charge (answered; the base's charge above it, so the base
/// refuses there) and one below (refused), [`P4B_SWITCH`].
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_9_each_cap_band_takes_its_form() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    let mut seen = 0;
    for (id, org, cap, charge, forms) in P4B_BANDS {
        let key = p4b_key("full", id, org, Some(*cap), None);
        let Some(outcome) = rec.get(&key) else {
            if p4b_only().is_none() {
                failures.push(format!("{key}: not run"));
            }
            continue;
        };
        seen += 1;
        let mut got: Vec<String> = outcome.sent.iter().map(|(q, _)| p4b_form(q)).collect();
        got.sort();
        if (
            outcome.status.as_str(),
            outcome.charge,
            got.join(" ").as_str(),
        ) != ("ok", *charge, *forms)
        {
            failures.push(format!(
                "{key}: {} {} [{}], want ok {charge} [{forms}]",
                outcome.status,
                outcome.charge,
                got.join(" ")
            ));
        }
        let stages = outcome.stages.as_deref().unwrap_or_default();
        let sent_nodes = outcome.sent.iter().filter(|(q, _)| p4b_is_node(q)).count();
        let staged_nodes = stages
            .iter()
            .filter(|(n, sql, _)| n == "grouped_fetch" && p4b_is_node(sql))
            .count();
        if sent_nodes != staged_nodes {
            failures.push(format!(
                "{key}: {staged_nodes} node stages, {sent_nodes} sent"
            ));
        }
    }
    let pins: usize = p4b_cases(0)
        .iter()
        .map(|case| {
            CC_TENANTS
                .iter()
                .map(|o| p4b_pins(case.id, o).len())
                .sum::<usize>()
        })
        .sum();
    if p4b_only().is_none() && seen != pins {
        failures.push(format!("{seen} bands checked, {pins} pins"));
    }
    // Issue #989 step P9: a switching row a band, at the change's charge.
    for (id, org, scap, base, change) in P4B_SWITCH {
        if p4b_only().is_some_and(|only| !only.iter().any(|o| o == id)) {
            continue;
        }
        let key = p4b_key("full", id, org, *scap, None);
        let status = |cap: u64| {
            rec.get(&p4b_key("full", id, org, *scap, Some(cap)))
                .map(|c| c.status.clone())
        };
        let charge = rec.get(&key).map(|o| (o.status.as_str(), o.charge));
        if charge != Some(("ok", *change))
            || base <= change
            || status(*change).as_deref() != Some("ok")
            || status(change - 1) != Some(format!("MetricSamples {{ cap: {} }}", change - 1))
        {
            failures.push(format!(
                "{key}: switching row: {charge:?}, at {change} {:?}, one below {:?}; the base's {base}",
                status(*change),
                status(change - 1)
            ));
        }
    }
    assert!(failures.is_empty(), "T-P4b-9:\n{}", failures.join("\n"));
}

/// **T-P4b-12**: b13 at cap 3,700 (inside the routed list's band, below
/// the node): one `declined: StatementTooLarge` stage from the one fit
/// order, then the fallback's routed read; P3b's committed lines hold the
/// range nodes' fit order (T-P3b-1, T-P3b-12).
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_12_a_level_node_over_the_cap_declines_once() {
    if skipping() {
        return;
    }
    let (_, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let key = p4b_key("full", "b13", org, Some(3_700), None);
        let Some(outcome) = rec.get(&key) else {
            if p4b_only().is_none() {
                failures.push(format!("{key}: not recorded"));
            }
            continue;
        };
        let stages = outcome.stages.as_deref().unwrap_or_default();
        let declines: Vec<usize> = stages
            .iter()
            .enumerate()
            .filter(|(_, (n, sql, _))| n == "pushed_aggregate" && sql.starts_with("declined:"))
            .map(|(i, _)| i)
            .collect();
        let ok = declines.len() == 1
            && stages[declines[0]].1 == "declined: StatementTooLarge"
            && stages[declines[0] + 1..]
                .iter()
                .any(|(n, sql, _)| n == "rollup_piece" && p4b_kind(sql) == "routed list")
            && !stages.iter().any(|(_, sql, _)| p4b_is_node(sql));
        if !ok {
            failures.push(format!(
                "{key}: {:?}",
                stages
                    .iter()
                    .map(|(n, sql, _)| format!("{n} {}", &sql[..sql.len().min(40)]))
                    .collect::<Vec<_>>()
            ));
        }
    }
    assert!(failures.is_empty(), "T-P4b-12:\n{}", failures.join("\n"));
}

/// **T-P4b-10**: the level node's two forms on the cluster, both tenants
/// and databases ([`p4b_forms`], run by the record). One member a group
/// (b1, b5, b16, b17): sent per series, and the per-point statement
/// rendered from the same inputs returns the same rows in the same order,
/// `agg` by bits and flags. Several members (b3, b4, b13, bg): sent per
/// point, main's answer at each step the run of the node's first grid
/// point at or after it, which every such step has (bg: 1 every run). Every node
/// re-renders from its inputs byte for byte, and its run rows are its
/// charge.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4b_10_both_forms_answer_alike() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p4b_subject().await;
    let mut failures = Vec::new();
    let mut compared = 0;
    for (key, outcome) in rec.iter().filter(|(k, _)| k.ends_with("\t-\t-")) {
        let (_, id, _) = p4b_fields(key);
        let Some((_, several)) = p4b_form_case(id) else {
            continue;
        };
        compared += 1;
        let Some(forms) = &outcome.forms else {
            failures.push(format!("{key}: no node sent"));
            continue;
        };
        if !forms.rerendered {
            failures.push(format!("{key}: the sent node does not re-render"));
        }
        let runs = forms.rows.iter().filter(|r| r.0 == 5).count() as u64;
        if runs != outcome.charge {
            failures.push(format!("{key}: {runs} run rows, charge {}", outcome.charge));
        }
        if forms.per_series == several {
            failures.push(format!("{key}: per series {}", forms.per_series));
        }
        if !several {
            if forms.other.as_ref() != Some(&forms.rows) {
                failures.push(format!(
                    "{key}: the forms differ ({} and {:?} rows)",
                    forms.rows.len(),
                    forms.other.as_ref().map(Vec::len)
                ));
            }
            continue;
        }
        // One group: main's series, its points by step index.
        let params = &p4b_cases(*anchor)
            .into_iter()
            .find(|c| c.id == id)
            .expect("a case")
            .params;
        let points: std::collections::HashMap<i64, u64> = outcome
            .answer
            .lines()
            .skip(2)
            .flat_map(|l| l.split('\t').nth(1).unwrap_or("").split(' '))
            .filter_map(|pt| {
                let (step_index, bits) = pt.split_once(':')?;
                Some((
                    params.start_ms + step_index.parse::<i64>().ok()? * params.step_ms,
                    u64::from_str_radix(bits, 16).ok()?,
                ))
            })
            .collect();
        // Each of main's steps reads the node's first grid point at or
        // after it (the request's steps on the level's lattice).
        let mut matched = 0;
        for row in forms.rows.iter().filter(|r| r.0 == 5) {
            if id == "bg" && f64::from_bits(row.4) != 1.0 {
                failures.push(format!("{key}: a group run of {}", f64::from_bits(row.4)));
            }
        }
        for (time, want) in &points {
            if *time < forms.grid.0 {
                continue;
            }
            let gi = (time - forms.grid.0 + forms.grid.1 - 1).div_euclid(forms.grid.1);
            let Some(row) = forms
                .rows
                .iter()
                .find(|r| r.0 == 5 && i64::from(r.2) <= gi && gi <= i64::from(r.3))
            else {
                failures.push(format!("{key}: main's step {time} has no run"));
                continue;
            };
            matched += 1;
            if *want != row.4 {
                failures.push(format!("{key}: at {time} {:x}, main {want:x}", row.4));
            }
        }
        if matched == 0 {
            failures.push(format!("{key}: no run point on main's steps"));
        }
    }
    // b1, b5, b13, b17, bg on both databases; b3, b4, b16 on full.
    if p4b_only().is_none() && compared != 2 * (5 * 2 + 3) {
        failures.push(format!("{compared} nodes compared"));
    }
    assert!(failures.is_empty(), "T-P4b-10:\n{}", failures.join("\n"));
}

// ---------------------------------------- issue #989 step P9, T-P9-9

/// plan-P9 §A's cases: id, query, whether an instant at the anchor, and
/// the database it reads (k12 the lagging one).
const P9_CASES: [(&str, &str, bool, P4Db); 16] = [
    (
        "k1",
        r#"sum(rate(m_total{job="x"}[5m])) + count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k3",
        "sum(rate(w904_total[5m])) + count(last_over_time(h[5m]) unless vector(0))",
        false,
        P4Db::Wide,
    ),
    (
        "k5",
        "sum(rate(w904_total[5m]) / rate(w904_total[5m])) + count(last_over_time(h[5m]) unless vector(0))",
        false,
        P4Db::Wide,
    ),
    (
        "k6",
        r#"sum(rate(m_total{job="x"}[5m]) + irate(n_total{job="x"}[5m])) + count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k11",
        r#"sum(rate(m_total{job="x"}[5m]) * on(i) rate(n_total{job="x"}[5m])) + count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k12",
        r#"sum(rate(m_total{job="x"}[5m])) + count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Lag,
    ),
    (
        "k8",
        r#"sum(rate(m_total{job="x"}[5m])) + count(sum(rate(h[5m])))"#,
        false,
        P4Db::Wide,
    ),
    ("k7", "sum(rate(h[5m]))", false, P4Db::Wide),
    (
        "k9",
        r#"sum(rate(m_total{job="x"}[5m])) + count(last_over_time(h[5m]) unless vector(0))"#,
        true,
        P4Db::Wide,
    ),
    (
        "k10",
        r#"sum(rate(w904_total[5m])) + count(last_over_time(m_total{job="x"}[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k2b",
        r#"sum by (i) (rate(m_total{job="x"}[5m])) + on() group_left count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k4b",
        "sum by (k1) (rate(w904_total[5m])) + on() group_left count(last_over_time(h[5m]) unless vector(0))",
        false,
        P4Db::Wide,
    ),
    (
        "k13b",
        r#"sum by (i) (rate(m_total{job="x"}[5m])) + on() group_left sum(rate(n_total{job="x"}[5m])) + on() group_left count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    (
        "k14b",
        r#"max by (i) (g{job="x"}) + on() group_left count(last_over_time(h[5m]) unless vector(0))"#,
        false,
        P4Db::Wide,
    ),
    ("k15", "count(h)", false, P4Db::Wide),
    (
        "k16",
        r#"max by (i) (g{job="x"}) or count(h)"#,
        false,
        P4Db::Wide,
    ),
];

/// plan-P9 §A, a case's uncapped charge, statement count and lag record
/// (each statement's `max_replica_delay_for_distributed_queries`, `-`
/// when not sent, sorted), on the base and after the change, by tenant. The
/// charges after are step P8a's: an aggregate over `rate` is charged its
/// runs.
#[allow(clippy::type_complexity)]
fn p9_declared(id: &str, org: &str) -> ((u64, usize, &'static str), (u64, usize, &'static str)) {
    let t2 = org == "t2";
    match id {
        "k1" | "k12" => (
            (if t2 { 11_362 } else { 9_942 }, 3, "5,5,5"),
            (1_423, 3, "5,5,5"),
        ),
        "k3" => ((1_421_422, 3, "5,5,5"), (1_623, 3, "5,5,5")),
        "k5" => ((2_841_422, 4, "5,5,5,5"), (1_769, 3, "-,5,5")),
        "k6" => (
            (if t2 { 21_302 } else { 18_462 }, 4, "-,5,5,5"),
            (1_769, 3, "-,5,5"),
        ),
        "k11" => (
            (if t2 { 21_302 } else { 18_462 }, 4, "5,5,5,5"),
            (1_769, 3, "5,5,5"),
        ),
        "k8" => (
            (if t2 { 11_364 } else { 9_944 }, 4, "5,5,5,5"),
            (1_423, 4, "5,5,5,5"),
        ),
        "k7" => ((1_422, 2, "5,5"), (1_420, 2, "5,5")),
        "k9" => ((42, 2, "5,5"), (41, 2, "5,5")),
        "k10" => {
            let charge = if t2 { 2_833 } else { 2_478 };
            ((charge, 2, "5,5"), (charge - 302, 2, "5,5"))
        }
        "k2b" => (
            (if t2 { 11_362 } else { 9_942 }, 3, "5,5,5"),
            (if t2 { 1_441 } else { 1_438 }, 3, "5,5,5"),
        ),
        "k4b" => ((1_421_422, 3, "5,5,5"), (2_043, 3, "5,5,5")),
        "k13b" => (
            (if t2 { 21_304 } else { 18_464 }, 5, "5,5,5,5,5"),
            (if t2 { 1_442 } else { 1_439 }, 5, "5,5,5,5,5"),
        ),
        "k14b" => ((7_020, 3, "5,5,5"), (2_804, 3, "5,5,5")),
        "k15" => ((1_400, 2, "5,5"), (1, 2, "5,5")),
        "k16" => ((7_000, 4, "5,5,5,5"), (1_385, 4, "5,5,5,5")),
        other => panic!("{other}: not a P9 case"),
    }
}

/// plan-P9 §A.1's statement caps that apply to a case, by tenant, beside
/// the default: each band edge's two sides. The one edge §A's cases reach
/// is k6's raw join's text cap: at its length `L` (11,896 bytes; `t2`
/// 12,047) it declines and reads its sides by their fallbacks while the
/// level node (11,702; `t2` 12,036) fits; at `L + 1` it is sent. Every
/// other case's push is shorter than a statement the request sends first,
/// so no cap declines it alone.
fn p9_caps(id: &str, org: &str) -> &'static [u64] {
    match (id, org == "t2") {
        ("k6", false) => &[11_896, 11_897],
        ("k6", true) => &[12_047, 12_048],
        _ => &[],
    }
}

/// The query log of T-P9-9's user keeps a statement's first this many
/// bytes, above every statement the cases send (k3's push lists 4,000
/// IDs).
const P9_LOG_CUT: usize = 4_000_000;

/// T-P9-9's anchor: the latest 20:00 UTC at least a minute before the
/// server's clock. A fixed time of day, on P4c's two-hour and 1,440 s
/// lattices, its six hours and the first registration's hour inside one
/// UTC day (`p4_anchor`), so the ID statements' hour masks are the same on
/// every run.
async fn p9_anchor() -> i64 {
    let now = count_on(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
        "SELECT toUInt64(toUnixTimestamp64Milli(now64(3))) AS n",
    )
    .await as i64;
    let at = (now - MIN).div_euclid(DAY) * DAY + 20 * HOUR;
    if at <= now - MIN { at } else { at - DAY }
}

/// One P9 database: P4c's data at `anchor`, its levels built to the end, or
/// (`lag`) its 60 s level built to 48 minutes before it; the 16-day cache
/// as of a minute after `anchor`; the engine connected as `user`.
async fn p9_database(name: &str, anchor: i64, lag: bool, user: &str) -> P4bDb {
    let fixture = p4_land(name, anchor).await;
    if lag {
        build_level_to(&fixture, anchor - 48 * MIN).await;
        tokio::join!(
            until_idle_on(&fixture.shard1, &fixture.db, 720),
            until_idle_on(&fixture.shard2, &fixture.db, 720)
        );
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_720s", fixture.db),
        )
        .await;
    } else {
        cc_levels(&fixture).await;
    }
    p4_merge_levels(&fixture).await;
    for stmt in [
        format!("DROP USER IF EXISTS {user}"),
        format!(
            "CREATE USER {user} IDENTIFIED WITH no_password \
             SETTINGS log_queries_cut_to_length = {P9_LOG_CUT}"
        ),
        format!("GRANT SELECT ON {}.* TO {user}", fixture.db),
    ] {
        exec(&fixture.shard1, &stmt).await;
    }
    let slot = cc_slot(&fixture).await;
    let warm = cc_cache_at(&fixture, 16 * 24 * HOUR, anchor + MIN).await;
    P4bDb {
        fixture,
        slot,
        short: Arc::clone(&warm),
        warm,
        user: Some(user.to_string()),
    }
}

/// A request's statements by phase: a statement opens a new phase when it
/// starts after every earlier statement finished and more than 2 ms after
/// its phase's first start (the executor sends a phase's statements
/// together and the next phase only after they all return).
fn p9_phases(sent: &[CcSent]) -> Vec<Vec<(String, String)>> {
    let mut phases: Vec<Vec<(String, String)>> = Vec::new();
    let (mut first, mut last_end) = (0u64, 0u64);
    for sent in sent {
        if phases.is_empty() || (sent.start >= last_end && sent.start.saturating_sub(first) > 2_000)
        {
            phases.push(Vec::new());
            first = sent.start;
        }
        last_end = last_end.max(sent.finish);
        phases
            .last_mut()
            .expect("a phase")
            .push((sent.query.clone(), sent.settings.clone()));
    }
    phases
}

/// One T-P9-9 run: the run, and its plain and explained requests'
/// statements by phase.
struct P9Run {
    out: P4bOut,
    phases: Vec<Vec<(String, String)>>,
    explained_phases: Vec<Vec<(String, String)>>,
}

/// Every T-P9-9 run, keyed `db, id, tenant, cap`, and the anchor: each
/// case in both tenants, plain, explained and explain-only at the default
/// statement cap, at each of [`p9_caps`], at its charge (`at charge`) and
/// one below (`below charge`).
async fn p9_record() -> (i64, std::collections::BTreeMap<String, P9Run>) {
    let anchor = p9_anchor().await;
    let mut out = std::collections::BTreeMap::new();
    let names =
        ["wide", "lag"].map(|db| pulsus_testkit::test_db(&format!("pulsus_read_it_p9_{db}")));
    let users = names.each_ref().map(|name| format!("{name}_log"));
    let (wide, lagging) = tokio::join!(
        p9_database(&names[0], anchor, false, &users[0]),
        p9_database(&names[1], anchor, true, &users[1])
    );
    // The phases are read from the statements' times.
    let _alone = CC_LOAD.write().await;
    for (db, lag, database, user) in [
        ("wide", false, &wide, &users[0]),
        ("lag", true, &lagging, &users[1]),
    ] {
        let mut runs: Vec<(String, P4bOut, P4bComments)> = Vec::new();
        for (id, query, instant, which) in P9_CASES {
            if (which == P4Db::Lag) != lag {
                continue;
            }
            if p4b_only().is_some_and(|only| !only.iter().any(|o| o == id)) {
                continue;
            }
            let case = P4bCase {
                id,
                query,
                params: if instant {
                    cc_instant(anchor)
                } else {
                    cc_range(anchor, P4_RANGE_MIN * MIN, MIN)
                },
                short: false,
                full: !lag,
                cut: lag,
            };
            for org in CC_TENANTS {
                let key = |cap: &str| format!("{db}\t{id}\t'{org}'\t{cap}");
                let mut outcome = P4bOut::default();
                let run_comments =
                    p4b_run(database, anchor, &case, org, None, None, true, &mut outcome).await;
                let charge = (outcome.status == "ok").then_some(outcome.charge);
                runs.push((key("-"), outcome, run_comments));
                for scap in p9_caps(id, org) {
                    let mut outcome = P4bOut::default();
                    let run_comments = p4b_run(
                        database,
                        anchor,
                        &case,
                        org,
                        Some(*scap),
                        None,
                        true,
                        &mut outcome,
                    )
                    .await;
                    runs.push((key(&format!("text {scap}")), outcome, run_comments));
                }
                for (tag, cap) in charge
                    .filter(|c| *c > 0)
                    .map(|c| [("at charge", c), ("below charge", c - 1)])
                    .into_iter()
                    .flatten()
                {
                    let mut outcome = P4bOut::default();
                    let run_comments = p4b_run(
                        database,
                        anchor,
                        &case,
                        org,
                        None,
                        Some(cap),
                        true,
                        &mut outcome,
                    )
                    .await;
                    runs.push((key(tag), outcome, run_comments));
                }
            }
        }
        let log = cc_log(&database.fixture, &cc_prefix(&database.fixture)).await;
        for (run_key, mut outcome, run_comments) in runs {
            outcome.sent = log.pairs(&run_comments.plain);
            let explained = run_comments.explained.as_deref().unwrap_or_default();
            outcome.explained_sent = log.pairs(explained);
            if let Some(e) = &run_comments.only {
                outcome.eo_sent = log.sent(e).len();
            }
            let phases = p9_phases(log.sent(&run_comments.plain));
            let explained_phases = p9_phases(log.sent(explained));
            out.insert(
                run_key,
                P9Run {
                    out: outcome,
                    phases,
                    explained_phases,
                },
            );
        }
        exec(
            &database.fixture.shard1,
            &format!("DROP USER IF EXISTS {user}"),
        )
        .await;
        drop_database(&database.fixture.bootstrap, &database.fixture.db).await;
    }
    (anchor, out)
}

static P9_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P9Run>)> =
    tokio::sync::OnceCell::const_new();

async fn p9_subject() -> &'static (i64, std::collections::BTreeMap<String, P9Run>) {
    P9_RECORD.get_or_init(p9_record).await
}

/// A digest of `text`: the first 8 bytes of its sha256, hex.
fn p9_digest(text: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(text.as_bytes())
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The record as `p9_statements.tsv` holds it, one block a run: its
/// status, charge, series count and answer digest; each phase's statements
/// (kind, length, digest of the full text with the anchor's numbers and
/// dates as tokens, kept settings), sorted within the phase and separated
/// by `; `, phases in order; the explained run's answer digest and stages (name, text or its
/// form and digest, note), `rollup` and `plans`; the explain-only run's
/// stages and statements in order and its send count. `tag` names the
/// build the lines were recorded on.
fn p9_text(tag: &str, anchor: i64, rec: &std::collections::BTreeMap<String, P9Run>) -> String {
    let text = |sql: &str| -> String {
        if sql.is_empty() {
            "-".to_string()
        } else if sql.contains("SELECT") {
            format!("{}\t{}", p4b_form(sql), p9_digest(&cc_text(sql, anchor)))
        } else {
            cc_text(sql, anchor)
        }
    };
    let mut out = String::new();
    for (key, run) in rec {
        let outcome = &run.out;
        let series = outcome.answer.lines().count().saturating_sub(2);
        out.push_str(&format!(
            "=== {tag}\t{key}\t{}\t{}\t{series}\t{}\n",
            outcome.status,
            outcome.charge,
            p9_digest(&outcome.answer)
        ));
        for (tag, phases) in [
            ("phase", &run.phases),
            ("explain_phase", &run.explained_phases),
        ] {
            for (phase_index, phase) in phases.iter().enumerate() {
                let mut sent: Vec<String> = phase
                    .iter()
                    .map(|(q, set)| {
                        format!("{}:{}:{set}", p4b_form(q), p9_digest(&cc_text(q, anchor)))
                    })
                    .collect();
                sent.sort();
                out.push_str(&format!("{tag}\t{phase_index}\t{}\n", sent.join("; ")));
            }
        }
        out.push_str(&format!("explain_status\t{}\n", outcome.explained_status));
        let lag: Vec<String> = {
            let mut lines: Vec<String> = outcome
                .sent
                .iter()
                .map(|(_, set)| {
                    set.split(',')
                        .find_map(|kv| {
                            kv.strip_prefix("max_replica_delay_for_distributed_queries=")
                        })
                        .unwrap_or("-")
                        .to_string()
                })
                .collect();
            lines.sort();
            lines
        };
        out.push_str(&format!("lag\t{}\n", lag.join(",")));
        if let Some(stages) = &outcome.stages {
            out.push_str(&format!(
                "explain\t{}\trollup {}\tplans {}\n",
                p9_digest(&outcome.explained_answer),
                outcome.rollup,
                outcome.plans
            ));
            for (name, sql, note) in stages {
                out.push_str(&format!(
                    "stage\t{name}\t{}\t{}\n",
                    text(sql),
                    note.as_deref()
                        .map(|n| cc_text(n, anchor))
                        .unwrap_or_default()
                ));
            }
        }
        if !outcome.eo_status.is_empty() {
            out.push_str(&format!(
                "explain_only\t{}\tundetermined {}\tsent {}\n",
                outcome.eo_status,
                cc_text(&format!("{:?}", outcome.undetermined), anchor),
                outcome.eo_sent
            ));
            for (name, sql) in &outcome.eo_stages {
                out.push_str(&format!("eo_stage\t{name}\t{}\n", text(sql)));
            }
            for (query, set) in &outcome.eo_statements {
                out.push_str(&format!(
                    "eo_statement\t{}\t{}\n",
                    text(query),
                    set.join(",")
                ));
            }
        }
    }
    out
}

/// `text`'s blocks of build `tag`, by key (`db, id, tenant, cap`), each
/// without its tag.
fn p9_blocks(text: &str, tag: &str) -> std::collections::BTreeMap<String, String> {
    let head = format!("=== {tag}\t");
    let mut out = std::collections::BTreeMap::new();
    let mut key: Option<String> = None;
    let mut block = String::new();
    for line in text.lines() {
        if line.starts_with("=== ") {
            if let Some(k) = key.take() {
                out.insert(k, std::mem::take(&mut block));
            }
            block.clear();
            if let Some(rest) = line.strip_prefix(&head) {
                let fields: Vec<&str> = rest.split('\t').collect();
                key = Some(fields[..4].join("\t"));
                block.push_str(&fields[4..].join("\t"));
                block.push('\n');
            }
            continue;
        }
        if key.is_some() {
            block.push_str(line);
            block.push('\n');
        }
    }
    if let Some(k) = key {
        out.insert(k, block);
    }
    out
}

/// A block's lines starting `prefix`.
fn p9_lines<'b>(block: &'b str, prefix: &str) -> Vec<&'b str> {
    block.lines().filter(|l| l.starts_with(prefix)).collect()
}

/// What `block`'s lines starting `prefix` hold, a phase's statements each
/// apart.
fn p9_parts<'b>(block: &'b str, prefix: &str) -> Vec<&'b str> {
    p9_lines(block, prefix)
        .into_iter()
        .flat_map(|line| line.trim_start_matches(prefix).split("; "))
        .collect()
}

/// Whether `change` is `base` but for the aggregates over `rate`, which step
/// P8a writes: each is one part for one, called `other` or a raw push in the
/// base's lines; but for the explain's line for an aggregate over an
/// aggregate, which the base read in without a word; and, where step P7a asks
/// the read in as an operation (`rewritten`), but for its reason.
fn p9_alike_beside_ranges(base: &[&str], change: &[&str], rewritten: bool) -> bool {
    let mut left = base.to_vec();
    let mut ranges = 0;
    for part in change {
        let asked_of_base = if rewritten {
            part.replace("declined: Operator", "declined: RangeFunction")
        } else {
            part.to_string()
        };
        let found = left
            .iter()
            .position(|before| *before == *part || **before == asked_of_base);
        match found {
            Some(at) => drop(left.remove(at)),
            None if part.contains(" range push:") => ranges += 1,
            None if part.ends_with("pushed_aggregate\tdeclined: Aggregation") => {}
            None => return false,
        }
    }
    left.len() == ranges
        && left
            .iter()
            .all(|before| before.contains("other:") || before.contains("raw range push:"))
}

/// Writes the record's lines, tagged `P9_TAG` (`base` or `p9`), to
/// `P9_OUT`: `p9_statements.tsv` is the base's lines (recorded on step
/// 9a) then the change's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P9 lines"]
async fn regenerate_p9_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let tag = std::env::var("P9_TAG").expect("P9_TAG");
    let (anchor, rec) = p9_subject().await;
    std::fs::write(
        std::env::var("P9_OUT").expect("P9_OUT"),
        p9_text(&tag, *anchor, rec),
    )
    .expect("write");
}

/// **T-P9-9** (issue #989 step P9): plan-P9 §A's cases on P4c's two
/// databases, both tenants, at the default statement cap, at each band
/// edge that applies, and at the charge and one below, through P4b's
/// recorder, each run plain, explained and explain-only. Each run's line
/// equals the change's committed line field for field: every statement
/// the plain and the explained request sent (kind, length, digest of its
/// whole text — the query log keeps it whole, its length checked — and
/// settings) by phase, the plain and explained answers and statuses, the
/// explained stages, the explain-only listing and its send count, 0. In
/// every run the explained request's status and statements are the plain
/// request's. Against the base's committed lines (recorded on step 9a):
/// the answers, the explain-only listing and both requests' first phase
/// are the base's in every run, but for the aggregates over `rate`, whose
/// statement and charge are step P8a's, and the line the explain has gained
/// for `k8`'s outer aggregate; the charge, statement count and lag record
/// move as §A declares, both builds pinned.
#[tokio::test(flavor = "multi_thread")]
async fn t_p9_9_each_case_against_the_base() {
    if skipping() {
        return;
    }
    let (anchor, rec) = p9_subject().await;
    let golden = include_str!("golden/promql_compiler/p9_statements.tsv");
    let (base, after) = (p9_blocks(golden, "base"), p9_blocks(golden, "p9"));
    let got = p9_blocks(&p9_text("p9", *anchor, rec), "p9");
    let mut failures = Vec::new();
    // The explained request's status and statements, phase by phase, are
    // the plain request's (kind, length, digest of the whole text,
    // settings), in every run, the budget edges included.
    for (key, run) in rec {
        let lines = |phases: &[Vec<(String, String)>]| -> Vec<Vec<String>> {
            phases
                .iter()
                .map(|phase| {
                    let mut texts: Vec<String> = phase
                        .iter()
                        .map(|(q, set)| format!("{}:{}:{set}", p4b_form(q), p9_digest(q)))
                        .collect();
                    texts.sort();
                    texts
                })
                .collect()
        };
        if run.out.explained_status != run.out.status
            || lines(&run.explained_phases) != lines(&run.phases)
        {
            failures.push(format!(
                "{key}: explained {} in {:?}, plain {} in {:?}",
                run.out.explained_status,
                lines(&run.explained_phases),
                run.out.status,
                lines(&run.phases)
            ));
        }
    }
    // Every statement whole in the log.
    for (key, run) in rec {
        for (query, _) in run.out.sent.iter().chain(&run.out.explained_sent) {
            if query.len() >= P9_LOG_CUT {
                failures.push(format!("{key}: a statement cut at {} bytes", query.len()));
            }
        }
    }
    // The change's committed lines, field for field.
    for (key, got_block) in &got {
        match after.get(key) {
            Some(w) if w == got_block => {}
            Some(w) => failures.push(format!(
                "{key}: {}",
                p4a_first_diff(got_block, w).unwrap_or_default()
            )),
            None => failures.push(format!("{key}: not in the change's lines")),
        }
    }
    if p4b_only().is_none() {
        for key in after.keys().filter(|k| !got.contains_key(*k)) {
            failures.push(format!("{key}: not recorded"));
        }
    }
    // The base's lines against the change's, as §A declares.
    let mut compared = 0;
    for (key, want_block) in &after {
        let Some(base_block) = base.get(key) else {
            failures.push(format!("{key}: no base line"));
            continue;
        };
        compared += 1;
        let fields: Vec<&str> = key.split('\t').collect();
        let (id, org, cap) = (fields[1], fields[2].trim_matches('\''), fields[3]);
        let head = |block: &str| -> Vec<String> {
            block
                .lines()
                .next()
                .unwrap_or("")
                .split('\t')
                .map(str::to_string)
                .collect()
        };
        let (hb, hw) = (head(base_block), head(want_block));
        // Status, series count and answer digest: the base's (a capped
        // run at the build's own charge, or one below it, whose cap is the
        // build's own).
        let status = |h: &[String]| h[0].split(" {").next().unwrap_or("").to_string();
        if (status(&hb), &hb[2], &hb[3]) != (status(&hw), &hw[2], &hw[3]) {
            failures.push(format!("{key}: base {hb:?}, change {hw:?}"));
        }
        let rewritten = P9_CASES
            .iter()
            .any(|case| case.0 == id && case.1.contains("unless vector(0)"));
        for prefix in [
            "explain_only",
            "eo_stage",
            "eo_statement",
            "phase\t0\t",
            "explain_phase\t0\t",
        ] {
            let (before, change) = (p9_parts(base_block, prefix), p9_parts(want_block, prefix));
            if !p9_alike_beside_ranges(&before, &change, rewritten) {
                failures.push(format!(
                    "{key}: `{prefix}` lines differ from the base's: {before:?} / {change:?}"
                ));
            }
        }
        if let (Some(eb), Some(ew)) = (
            p9_lines(base_block, "explain\t").first(),
            p9_lines(want_block, "explain\t").first(),
        ) && eb.split('\t').nth(1) != ew.split('\t').nth(1)
        {
            failures.push(format!("{key}: explained answer {eb} / {ew}"));
        }
        if cap == "-" {
            let (before, change) = p9_declared(id, org);
            for (build, head_fields, block, (charge, sent_count, lag)) in [
                ("base", &hb, base_block, before),
                ("change", &hw, want_block, change),
            ] {
                let statements: usize = p9_lines(block, "phase\t")
                    .iter()
                    .map(|l| l.split('\t').nth(2).unwrap_or("").split("; ").count())
                    .sum();
                let got_lag = p9_lines(block, "lag\t")
                    .first()
                    .map(|l| l.trim_start_matches("lag\t").to_string());
                if (head_fields[1].as_str(), statements, got_lag.as_deref())
                    != (charge.to_string().as_str(), sent_count, Some(lag))
                {
                    failures.push(format!(
                        "{key}: {build} charged {} in {statements} statements, lag {got_lag:?}; \
                         §A {charge} in {sent_count}, lag {lag}",
                        head_fields[1]
                    ));
                }
            }
        }
    }
    if p4b_only().is_none() && compared != after.len() {
        failures.push(format!("{compared} of {} runs compared", after.len()));
    }
    assert!(failures.is_empty(), "T-P9-9:\n{}", failures.join("\n"));
}

// ------------------------------- issue #989 step P9, T-P9-12 and T-P9-13

/// Registers `name`'s series `s` for `s` in `series` (labels `{"<key>":
/// "<s>"}`) in `org` over `(first, last]`'s hours, and lands each of them
/// `scrapes` samples from `first` every `step`, the k-th valued 15 k: a counter
/// rising 1 a second at a 15 s step.
#[allow(clippy::too_many_arguments)]
async fn p9_land_counter(
    fixture: &Fixture,
    org: &str,
    name: &str,
    key: &str,
    series: std::ops::RangeInclusive<usize>,
    first: i64,
    step: i64,
    scrapes: i64,
) {
    let fp = cc_fp(name, 0).replace(", 0)", ", s)");
    let (from, hours) = cc_hours(first, first + (scrapes - 1) * step);
    let (lo, count) = (series.start(), series.end() - series.start() + 1);
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{name}', {fp}, \
                    toInt64({from}) + toInt64(h.number) * {HOUR} + 1000, \
                    concat('{{\"{key}\":\"', toString(s), '\"}}'), 0 \
             FROM (SELECT toUInt32({lo} + number) AS s FROM numbers({count})) AS w, numbers({hours}) AS h"
        ),
    )
    .await;
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{name}', {fp}, \
                    toInt64({first}) + toInt64(k.number) * {step}, toFloat64(k.number) * 15 \
             FROM (SELECT toUInt32({lo} + number) AS s FROM numbers({count})) AS w, numbers({scrapes}) AS k"
        ),
    )
    .await;
}

/// Registers the native-histogram metric `h` (`job="x"`) in `org` and lands
/// one sample at each of `at`.
async fn p9_land_h(fixture: &Fixture, org: &str, at: &[i64]) {
    let labels = r#"{"job":"x"}"#;
    let (first, last) = (at[0], at[at.len() - 1]);
    let series = CcSeries {
        metric: "h",
        index: 0,
        labels: labels.to_string(),
        value_type: 1,
        first,
        last,
    };
    cc_register(fixture, org, &[series]).await;
    let times = at
        .iter()
        .map(|t| t.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    exec(
        &fixture.shard1,
        &format!(
            "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                   count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                   neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
             {CC_DIST}SELECT '{org}', {}, t, 0, 0., 0, 4, 5., [0], [3], [1, 1, -1], [], [], [], [] \
             FROM (SELECT arrayJoin([{times}]) AS t)",
            cc_fp("h", 0)
        ),
    )
    .await;
}

/// An engine over `fixture` reading `cache`, with the levels of `slot` when
/// given (routing off without), its clock at `now`.
async fn p9_engine(
    fixture: &Fixture,
    cache: &Arc<LabelCache>,
    slot: Option<&Arc<LevelSlot>>,
    now: i64,
) -> MetricsEngine {
    let mut engine = MetricsEngine::new(
        ChClient::new(shard1_config(&fixture.db))
            .await
            .expect("connect"),
        Arc::clone(cache),
        engine_config(&fixture.db),
    )
    .with_now_ms(now);
    if let Some(slot) = slot {
        engine = engine.with_rollup_levels(Arc::clone(slot));
    }
    engine
}

/// `query`'s one series over `params` on `engine` in `org`: each point's time and value.
async fn p9_points(
    engine: &MetricsEngine,
    org: &str,
    query: &str,
    params: &MetricQueryParams,
) -> Result<Vec<(i64, f64)>, String> {
    let expr = parse(query).expect("parses");
    match engine.query(&cc_tenant(org), &expr, params).await {
        Ok((QueryResult::Matrix(m), _)) if m.len() == 1 => Ok(m[0].points.clone()),
        Ok((other, _)) => Err(format!("not one series: {other:?}")),
        Err(e) => Err(format!("{e:?}")),
    }
}

/// `got` against `want(step index)` at every step of `params`, bit for bit.
fn p9_against(
    what: &str,
    got: &Result<Vec<(i64, f64)>, String>,
    params: &MetricQueryParams,
    want: impl Fn(usize) -> f64,
    failures: &mut Vec<String>,
) {
    let steps = ((params.end_ms - params.start_ms) / params.step_ms + 1) as usize;
    let expected: Vec<(i64, u64)> = (0..steps)
        .map(|step_index| {
            (
                params.start_ms + step_index as i64 * params.step_ms,
                want(step_index).to_bits(),
            )
        })
        .collect();
    match got {
        Ok(points) => {
            let got: Vec<(i64, u64)> = points.iter().map(|(t, v)| (*t, v.to_bits())).collect();
            if got != expected {
                let first = expected
                    .iter()
                    .zip(&got)
                    .position(|(w, g)| w != g)
                    .unwrap_or(got.len().min(expected.len()));
                failures.push(format!(
                    "{what}: {} points, want {}; first difference at step {first}: got {:?}, want {:?}",
                    got.len(),
                    expected.len(),
                    got.get(first).map(|(t, b)| (t, f64::from_bits(*b))),
                    expected.get(first).map(|(t, b)| (t, f64::from_bits(*b)))
                ));
            }
        }
        Err(e) => failures.push(format!("{what}: {e}")),
    }
}

/// **T-P9-12** (issue #989 step P9, plan-P9 §C; sample by window in
/// `sweep-P9.md` §12): corpus J, a level join whose raw push names each
/// side by its raw-window ID statement (its cached list of 501 series is
/// over `RAW_JOIN_LISTED_AT_MOST`), so a pair landed after the cache's
/// sweep is counted, as routing off counts it. `x{i}` and `y{i}` of a pair
/// have identical samples, so each pair's ratio is exactly 1.0 when the
/// window holds at least two of its samples. Over E − 6 h … E at 60 s:
/// 502 at the 331 steps to T0 = E − 30 min (the new pair has one sample
/// at T0, no rate), 503 at the 30 after, equal to routing off bit for bit;
/// without the `h` term, 501 at every step.
#[tokio::test(flavor = "multi_thread")]
async fn t_p9_12_a_pair_landed_after_the_sweep_is_counted() {
    if skipping() {
        return;
    }
    let end = p9_anchor().await;
    let mut fixture = cc_database(
        &pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_p9j"),
        end,
    )
    .await;
    fixture.lo = end - 8 * HOUR;
    let steps: Vec<i64> = (0..=360).map(|k| end - 6 * HOUR + k * MIN).collect();
    let t0 = end - 30 * MIN;
    for org in CC_TENANTS {
        for name in ["x", "y"] {
            p9_land_counter(
                &fixture,
                org,
                name,
                "i",
                0..=500,
                end - 8 * HOUR,
                15_000,
                1_921,
            )
            .await;
        }
        p9_land_h(&fixture, org, &steps).await;
    }
    cc_levels(&fixture).await;
    let slot = cc_slot(&fixture).await;
    let cache = cc_cache_at(&fixture, 16 * 24 * HOUR, end + MIN).await;
    // The new pair lands after the cache's sweep.
    for org in CC_TENANTS {
        for name in ["x", "y"] {
            p9_land_counter(&fixture, org, name, "i", 501..=501, t0, 15_000, 121).await;
        }
    }
    let on = p9_engine(&fixture, &cache, Some(&slot), end + MIN).await;
    let off = p9_engine(&fixture, &cache, None, end + MIN).await;
    let params = cc_range(end, 6 * HOUR, MIN);
    let query = "sum(rate(x[5m]) / rate(y[5m])) + count(last_over_time(h[5m]) unless vector(0))";
    let control = "sum(rate(x[5m]) / rate(y[5m]))";
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let got = p9_points(&on, org, query, &params).await;
        let want = |k: usize| if k <= 330 { 502.0 } else { 503.0 };
        p9_against(
            &format!("'{org}' {query}"),
            &got,
            &params,
            want,
            &mut failures,
        );
        let routing_off = p9_points(&off, org, query, &params).await;
        p9_against(
            &format!("'{org}' {query}, routing off"),
            &routing_off,
            &params,
            want,
            &mut failures,
        );
        let got = p9_points(&on, org, control, &params).await;
        p9_against(
            &format!("'{org}' {control}"),
            &got,
            &params,
            |_| 501.0,
            &mut failures,
        );
    }
    drop_database(&fixture.bootstrap, &fixture.db).await;
    assert!(failures.is_empty(), "T-P9-12:\n{}", failures.join("\n"));
}

/// **T-P9-13** (issue #989 step P9, plan-P9 §C; `sweep-P9.md` §12): corpus
/// K, a range node on 2 h levels over a cold cache: its routed read names
/// `x` by the list its ID statement returned over the routed window (from
/// 09:55, so `x{s="b"}`, active in hour 08 only, is not in it; not whole),
/// and its raw push by its raw-window ID statement, which counts `b`, as
/// routing off does. Over seven days at 2 h from D 10:10: 3 at 10:10, 2 at
/// the other 84 points, equal to routing off bit for bit; without the `h`
/// term, 1 at every point the level answers (the first 84: the last
/// point's bucket ends after the query's end).
#[tokio::test(flavor = "multi_thread")]
async fn t_p9_13_a_series_before_the_routed_window_is_counted() {
    if skipping() {
        return;
    }
    let now = p9_anchor().await;
    let first_day = now.div_euclid(DAY) * DAY - 8 * DAY;
    let points: Vec<i64> = (0..=84)
        .map(|k| first_day + 10 * HOUR + 10 * MIN + k * 2 * HOUR)
        .collect();
    let last = points[points.len() - 1];
    let mut fixture = cc_database(
        &pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_p9k"),
        last,
    )
    .await;
    fixture.lo = first_day + 8 * HOUR;
    let a_first = first_day + 8 * HOUR + 10 * MIN + 15_000;
    for org in CC_TENANTS {
        p9_land_counter(
            &fixture,
            org,
            "x",
            "s",
            0..=0,
            a_first,
            15_000,
            (last - a_first) / 15_000 + 1,
        )
        .await;
        p9_land_counter(
            &fixture,
            org,
            "x",
            "s",
            1..=1,
            first_day + 8 * HOUR + 30 * MIN,
            15 * MIN,
            2,
        )
        .await;
        p9_land_h(&fixture, org, &points).await;
    }
    build_level_to(&fixture, last).await;
    for level in [720, 7200] {
        tokio::join!(
            until_idle_on(&fixture.shard1, &fixture.db, level),
            until_idle_on(&fixture.shard2, &fixture.db, level)
        );
        exec(
            &fixture.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{level}s", fixture.db),
        )
        .await;
    }
    let slot = cc_slot(&fixture).await;
    let cache = cold_cache(&fixture).await;
    let on = p9_engine(&fixture, &cache, Some(&slot), last + MIN).await;
    let off = p9_engine(&fixture, &cache, None, last + MIN).await;
    let params = MetricQueryParams {
        start_ms: points[0],
        end_ms: last,
        step_ms: 2 * HOUR,
        peer_view: None,
    };
    let query = "count(rate(x[2h])) + count(last_over_time(h[5m]) unless vector(0))";
    let control = "count(rate(x[2h]))";
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let want = |k: usize| if k == 0 { 3.0 } else { 2.0 };
        let got = p9_points(&on, org, query, &params).await;
        p9_against(
            &format!("'{org}' {query}"),
            &got,
            &params,
            want,
            &mut failures,
        );
        let routing_off = p9_points(&off, org, query, &params).await;
        p9_against(
            &format!("'{org}' {query}, routing off"),
            &routing_off,
            &params,
            want,
            &mut failures,
        );
        // The control on the level route: each step takes the 2 h bucket
        // that holds it, and the last point's bucket ends after the query's
        // end, so the level answers the first 84 points.
        let got = p9_points(&on, org, control, &params).await;
        let routed = MetricQueryParams {
            start_ms: params.start_ms,
            end_ms: last - 2 * HOUR,
            step_ms: params.step_ms,
            peer_view: None,
        };
        p9_against(
            &format!("'{org}' {control}"),
            &got,
            &routed,
            |_| 1.0,
            &mut failures,
        );
    }
    drop_database(&fixture.bootstrap, &fixture.db).await;
    assert!(failures.is_empty(), "T-P9-13:\n{}", failures.join("\n"));
}
