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
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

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
    exec(
        &bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
    run_init(&bootstrap, &ctx)
        .await
        .expect("run_init (clustered)");
    let shard1 = Arc::new(ChClient::new(shard1_config(&db)).await.expect("shard1"));
    let shard2 = Arc::new(ChClient::new(shard2_config(&db)).await.expect("shard2"));
    let shard1b = Arc::new(ChClient::new(shard1b_config(&db)).await.expect("shard1b"));
    for node in [&shard1, &shard2, &shard1b] {
        for r in &ctx.rollup_levels {
            let view = format!("{db}.metric_samples_{r}s_mv");
            exec(node, &format!("SYSTEM WAIT VIEW {view}")).await;
            exec(node, &format!("SYSTEM STOP VIEW {view}")).await;
        }
    }
    for node in [&shard1, &shard2] {
        for r in &ctx.rollup_levels {
            exec(node, &format!("TRUNCATE TABLE {db}.metric_samples_{r}s")).await;
        }
    }
    // Issue #800: a stage is local to its node, so each node's is emptied.
    for node in [&shard1, &shard2, &shard1b] {
        for r in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{r}s_stage"),
            )
            .await;
        }
    }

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
async fn build_level(f: &Fixture) {
    build_level_to(f, f.hi).await;
}

/// [`build_level`] over `(lo, until]`.
async fn build_level_to(f: &Fixture, until: i64) {
    let mut a = f.lo;
    while a < until {
        let b = (a + HOUR).min(until);
        for node in [&f.shard1, &f.shard2] {
            exec(node, &first_level_insert(&f.ctx, a, b)).await;
        }
        a = b;
    }
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", f.db),
    )
    .await;
}

/// The label cache and the level slot, read through shard 1.
async fn warm(f: &Fixture) -> (Arc<LabelCache>, Arc<LevelSlot>) {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
        cache_config(&f.db),
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &f.shard1, &f.db, "_dist", Some(CLUSTER_NAME))
        .await
        .expect("level discovery");
    assert_eq!(slot.get().expect("levels").shards, 2);
    (cache, slot)
}

/// Issue #18 part 2c: a label cache over `f` that was never refreshed, so
/// every resolution falls back to SQL.
async fn cold_cache(f: &Fixture) -> Arc<LabelCache> {
    Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
        cache_config(&f.db),
    ))
}

/// An engine with the levels, pushed or not.
async fn level_engine(
    f: &Fixture,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    push: bool,
    comment: Option<&str>,
) -> MetricsEngine {
    let mut e = MetricsEngine::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
        Arc::clone(cache),
        engine_config(&f.db),
    )
    .with_rollup_levels(Arc::clone(slot));
    if !push {
        e = e.without_push();
    }
    if let Some(c) = comment {
        e = e.with_query_log_comment(c);
    }
    e
}

/// A matrix answer by labels, its points as bits.
fn cells(r: &QueryResult) -> std::collections::BTreeMap<String, Vec<(i64, u64)>> {
    match r {
        QueryResult::Matrix(m) => m
            .iter()
            .map(|s| {
                let mut l = s.labels.clone();
                l.sort();
                (
                    format!("{l:?}"),
                    s.points.iter().map(|(t, v)| (*t, v.to_bits())).collect(),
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t7"),
        &[("m", 0)],
        false,
    )
    .await;
    build_level(&f).await;
    let (cache, slot) = warm(&f).await;
    let on = level_engine(&f, &cache, &slot, true, None).await;
    // Issue #18 part 2c: a label cache never refreshed, so each side is
    // resolved by SQL and its level read keeps `GLOBAL IN`.
    let cold = cold_cache(&f).await;
    let cold_on = level_engine(&f, &cold, &slot, true, None).await;
    let off = level_engine(&f, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.mid - 30 * MIN,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    for (kind, on) in [("warm", &on), ("cold", &cold_on)] {
        for (q, series) in [("sum(rate(m[5m]))", 1), ("sum by (s) (rate(m[5m]))", 40)] {
            let expr = parse(q).expect("parse");
            let (a, _, explain) = on.query_explained(&tenant, &expr, &p).await.expect("on");
            let (b, _, _) = off.query_explained(&tenant, &expr, &p).await.expect("off");
            let st = stages(&explain);
            assert!(
                st.iter().any(|(n, sql)| n == "pushed_aggregate"
                    && sql.contains("FROM metric_samples_60s_dist\n")),
                "{kind} {q}: no pushed statement reading the level: {st:#?}"
            );
            assert!(
                !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
                "{kind} {q}: {st:#?}"
            );
            assert_eq!(cells(&b).len(), series, "{kind} {q}: in process");
            assert_eq!(
                cells(&a),
                cells(&b),
                "{kind} {q}: pushed against in process"
            );
        }
    }
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
}

// ------------------------------------------------ issue #18 part 2a, T24

/// A count `node` answers.
async fn count_on(node: &ChClient, sql: &str) -> u64 {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct N {
        n: u64,
    }
    let mut stream = node
        .query_stream::<N>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut n = 0;
    while let Some(row) = stream.next().await {
        n = row.expect("decode").n;
    }
    n
}

/// Runs level `r`'s view on `node` until a run writes no run row there:
/// the single-node suite's `until_idle`, on one node.
async fn until_idle_on(node: &ChClient, db: &str, r: u32) {
    let view = format!("{db}.metric_samples_{r}s_mv");
    let runs =
        format!("SELECT toUInt64(count()) AS n FROM {db}.metric_samples_{r}s WHERE kind = 1");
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
    panic!("level {r}s still writes run rows after 4000 runs");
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t24"),
        &[("m", 0), ("n", 5000)],
        true,
    )
    .await;
    build_level_to(&f, f.hi - 20 * MIN).await;
    for node in [&f.shard1, &f.shard2] {
        until_idle_on(node, &f.db, 720).await;
    }
    for r in [60, 720] {
        exec(
            &f.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{r}s", f.db),
        )
        .await;
    }
    let (cache, slot) = warm(&f).await;
    let on = level_engine(&f, &cache, &slot, true, None).await;
    // Issue #18 part 2c: a label cache never refreshed, so each side is
    // resolved by SQL and its level read keeps `GLOBAL IN`.
    let cold = cold_cache(&f).await;
    let cold_on = level_engine(&f, &cold, &slot, true, None).await;
    let off = level_engine(&f, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let end = f.hi.div_euclid(12 * MIN) * 12 * MIN;
    let p = MetricQueryParams {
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
        for q in [
            "sum by (s) (rate(m[12m]))",
            "sum by (s) (rate(m[12m]) + rate(n[12m]))",
        ] {
            let expr = parse(q).expect("parse");
            let (a, _, explain) = on.query_explained(&tenant, &expr, &p).await.expect("on");
            let (b, _, off_explain) = off.query_explained(&tenant, &expr, &p).await.expect("off");
            let (ca, cb) = (cells(&a), cells(&b));
            if ca != cb {
                let first = cb
                    .iter()
                    .find(|(k, v)| ca.get(*k) != Some(*v))
                    .map(|(k, _)| k.clone());
                failures.push(format!(
                    "{kind} {q}: cells differ from push off: {} series pushed, {} in process; first {first:?}",
                    ca.len(),
                    cb.len()
                ));
            }
            if cb.len() != 40 {
                failures.push(format!(
                    "{kind} {q}: {} series in process, want 40",
                    cb.len()
                ));
            }
            let st = stages(&explain);
            // Issue #810 (D1): the 720 s level alone, pushed and in process.
            if !st.iter().any(|(n, sql)| {
                n == "pushed_aggregate"
                    && sql.contains("FROM metric_samples_720s_dist\n")
                    && !sql.contains("FROM metric_samples_60s_dist\n")
                    && !sql.contains("FROM metric_samples_dist\n")
            }) {
                failures.push(format!(
                    "{kind} {q}: no pushed statement reading the 720 s level alone"
                ));
            }
            if st.iter().any(|(_, sql)| sql.starts_with("declined:")) {
                failures.push(format!("{kind} {q}: declined: {st:?}"));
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
                    "{kind} {q}: in process, not the 720 s level alone: {pieces:?}"
                ));
            }
        }
    }
    for (name, node) in [("shard1", &f.shard1), ("shard2", &f.shard2)] {
        let n = count_on(
            node,
            "SELECT toUInt64(count(DISTINCT fingerprint)) AS n FROM metric_samples",
        )
        .await;
        if n == 0 {
            failures.push(format!("{name} holds no raw series"));
        }
    }
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t32"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level(&f).await;
    let (cache, slot) = warm(&f).await;
    let on = level_engine(&f, &cache, &slot, true, None).await;
    let off = level_engine(&f, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.mid - 30 * MIN + 30_000,
        end_ms: f.hi - 30_000,
        step_ms: 30_000,
        peer_view: None,
    };
    let q = "sum by (s) (rate(m[5m]))";
    let expr = parse(q).expect("parse");
    let (a, _, explain) = on.query_explained(&tenant, &expr, &p).await.expect("on");
    let (b, _, _) = off.query_explained(&tenant, &expr, &p).await.expect("off");
    let mut failures: Vec<String> = Vec::new();
    let (ca, cb) = (cells(&a), cells(&b));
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
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T32:\n{}", failures.join("\n"));
}

// ------------------------------------------------ issue #18 part 2c, T63

/// One string `node` answers.
async fn text_on(node: &ChClient, sql: &str) -> String {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct T {
        t: String,
    }
    let mut stream = node
        .query_stream::<T>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = String::new();
    while let Some(row) = stream.next().await {
        out = row.expect("decode").t;
    }
    out
}

/// The hosts that ran a non-initial statement under `comment` reading
/// `table`, on every replica of the cluster.
async fn hosts_reading(f: &Fixture, comment: &str, table: &str) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct H {
        host: String,
    }
    settle_query_log(
        &[&f.shard1, &f.shard2, &f.shard1b],
        &format!("log_comment = '{comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT hostname AS host FROM clusterAllReplicas('{CLUSTER_NAME}', system.query_log) \
         WHERE type = 'QueryFinish' AND NOT is_initial_query AND log_comment = '{comment}' \
           AND has(tables, '{table}')"
    );
    let mut stream = f
        .shard1
        .query_stream::<H>(&sql, &QuerySettings::new())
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
async fn hosts_reading_local(f: &Fixture, comment: &str, table: &str) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct H {
        host: String,
    }
    settle_query_log(
        &[&f.shard1, &f.shard2, &f.shard1b],
        &format!("log_comment = '{comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT hostname AS host FROM clusterAllReplicas('{CLUSTER_NAME}', system.query_log) \
         WHERE type = 'QueryFinish' AND log_comment = '{comment}' AND has(tables, '{table}')"
    );
    let mut stream = f
        .shard1
        .query_stream::<H>(&sql, &QuerySettings::new())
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t63"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level_to(&f, f.mid).await;
    let table = format!("{}.metric_samples_60s", f.db);
    exec(&f.shard1b, &format!("SYSTEM STOP FETCHES {table}")).await;
    for node in [&f.shard1, &f.shard2] {
        exec(node, &first_level_insert(&f.ctx, f.mid, f.hi)).await;
    }
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples_60s'",
        f.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&f.shard1b, &delay_sql).await.parse().unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(lag >= 5, "shard1b's 60 s copy lags {lag} s after a minute");
    let (h1, h1b) = (
        text_on(&f.shard1, "SELECT hostName() AS t").await,
        text_on(&f.shard1b, "SELECT hostName() AS t").await,
    );
    // An engine on the lagging replica.
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1b_config(&f.db)).await.expect("connect"),
        cache_config(&f.db),
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &f.shard1b, &f.db, "_dist", Some(CLUSTER_NAME))
        .await
        .expect("level discovery");
    let engine = |push: bool, comment: String| {
        let cache = Arc::clone(&cache);
        let slot = Arc::clone(&slot);
        let db = f.db.clone();
        async move {
            let e = MetricsEngine::new(
                ChClient::new(shard1b_config(&db)).await.expect("connect"),
                cache,
                MetricsConfig {
                    max_replica_delay_secs: 5,
                    ..engine_config(&db)
                },
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(comment);
            if push { e } else { e.without_push() }
        }
    };
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = parse("sum by (s) (rate(m[5m]))").expect("parse");
    let p = MetricQueryParams {
        start_ms: f.mid - 30 * MIN,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let mut answers = Vec::new();
    for push in [true, false] {
        let comment = format!("{}_t63_{push}_{}", f.db, uuid::Uuid::new_v4().simple());
        let e = engine(push, comment.clone()).await;
        let (r, _) = e.query(&tenant, &expr, &p).await.expect("query");
        answers.push(cells(&r));
        let hosts = hosts_reading(&f, &comment, &table).await;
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
    exec(&f.shard1b, &format!("SYSTEM START FETCHES {table}")).await;
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t67"),
        &[("m", 0), ("n", 5000)],
        true,
    )
    .await;
    // Series `s = 10` of `m`: an even series, in shard 1's slice.
    let fp = "toUInt128(1010)";
    let shard = text_on(
        &f.shard1,
        &format!(
            "SELECT toString(any(shardNum())) AS t FROM {}.metric_samples_dist \
             WHERE fingerprint = {fp}",
            f.db
        ),
    )
    .await;
    assert_eq!(shard, "1", "series 10 of m is on shard {shard}");
    let table = format!("{}.metric_samples", f.db);
    exec(&f.shard1, &format!("SYSTEM STOP FETCHES {table}")).await;
    exec(
        &f.shard1b,
        &format!(
            "INSERT INTO {}.metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SETTINGS insert_distributed_sync = 1 \
             SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', {fp}, \
                    toInt64({}) + toInt64(i) * 15000 + 2000, toFloat64(i) \
             FROM (SELECT number AS i FROM numbers(40))",
            f.db, f.hi
        ),
    )
    .await;
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples'",
        f.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&f.shard1, &delay_sql).await.parse().unwrap_or(0);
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
        text_on(&f.shard1, "SELECT hostName() AS t").await,
        text_on(&f.shard1b, "SELECT hostName() AS t").await,
    );
    let comment = format!("{}_t67_{}", f.db, uuid::Uuid::new_v4().simple());
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
        cold_cache(&f).await,
        MetricsConfig {
            max_replica_delay_secs: 5,
            ..engine_config(&f.db)
        },
    )
    .without_push()
    .with_query_log_comment(&comment);
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let expr = parse(r#"sum(rate(m{s=~"1.*"}[5m]))"#).expect("parse");
    let p = MetricQueryParams {
        start_ms: f.hi - 40 * MIN,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let (_, _, explain) = engine
        .query_explained(&tenant, &expr, &p)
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
    let hosts = hosts_reading_local(&f, &comment, &table).await;
    let lookup = hosts_reading_local(&f, &comment, &format!("{}.metric_labels", f.db)).await;
    exec(&f.shard1, &format!("SYSTEM START FETCHES {table}")).await;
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
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t17"),
        &[("m", 0), ("n", 5000)],
        false,
    )
    .await;
    build_level(&f).await;
    let (cache, slot) = warm(&f).await;
    let on = level_engine(&f, &cache, &slot, true, None).await;
    let off = level_engine(&f, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.mid - 30 * MIN,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    // (i)
    let expr = parse("sum by (s) (rate(m[5m]) * on (s) group_left rate(n[5m]))").expect("parse");
    let (a, _, explain) = on.query_explained(&tenant, &expr, &p).await.expect("on");
    let (b, _, _) = off.query_explained(&tenant, &expr, &p).await.expect("off");
    let st = stages(&explain);
    assert!(
        st.iter().any(|(n, sql)| n == "pushed_aggregate"
            && sql.matches("FROM metric_samples_60s_dist\n").count() == 2),
        "(i): no pushed statement reading the level twice: {st:#?}"
    );
    assert!(
        !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
        "(i): {st:#?}"
    );
    assert_eq!(cells(&b).len(), 40, "(i): in process");
    assert_eq!(cells(&a), cells(&b), "(i): pushed against in process");
    // (i), cold (after #18 part 2c): a label cache never refreshed, so both
    // sides are resolved by SQL and filter `GLOBAL IN` their series.
    let cold = cold_cache(&f).await;
    let cold_on = level_engine(&f, &cold, &slot, true, None).await;
    let (c, _, explain) = cold_on
        .query_explained(&tenant, &expr, &p)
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
            && sql.matches("FROM metric_samples_60s_dist\n").count() == 2),
        "(i) cold: no pushed statement reading the level twice: {st:#?}"
    );
    assert!(
        !st.iter().any(|(_, sql)| sql.starts_with("declined:")),
        "(i) cold: {st:#?}"
    );
    assert_eq!(cells(&c).len(), 40, "(i) cold: pushed");
    assert_eq!(cells(&c), cells(&b), "(i) cold: pushed against in process");
    // (ii)
    let comment = format!("{}_t17_{}", f.db, uuid::Uuid::new_v4().simple());
    let logged = level_engine(&f, &cache, &slot, true, Some(&comment)).await;
    let expr = parse("sum(rate(m[5m]) + ignoring (s) rate(n[5m]))").expect("parse");
    let x = logged
        .query(&tenant, &expr, &p)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    let y = off
        .query(&tenant, &expr, &p)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string());
    assert_eq!(x, y, "(ii): both engines");
    assert!(
        y.as_ref()
            .is_err_and(|e| e.contains("found duplicate series for the match group {}")),
        "(ii): {y:?}"
    );
    let sent = statements(&f.shard1, &comment).await;
    let at = sent
        .iter()
        .position(|q| q.contains("CAST([('', 'match')]"))
        .unwrap_or_else(|| panic!("(ii): no S3c: {sent:#?}"));
    let fetches = sent[at + 1..]
        .iter()
        // Issue #810: today's route for a routed selector is its one
        // statement (`routed_fetch`).
        .filter(|q| {
            q.starts_with("WITH ifNull((SELECT count() FROM") && q.contains("toUInt8(0) AS arm")
        })
        .count();
    assert!(
        fetches >= 2,
        "(ii): {fetches} level fetches after S3c: {sent:#?}"
    );
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
}

// ------------------------------------------------------ issue #810, T6 / T28

/// The fixture's `s` labels of the series whose first-level rows `node`
/// holds after `after`: its builder's slice of the ID space
/// (`schema/schema.sql`), read on `node` (`GLOBAL`).
async fn local_series(f: &Fixture, node: &ChClient, after: i64) -> Vec<String> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct S {
        s: String,
    }
    let sql = format!(
        "SELECT DISTINCT JSONExtractString(labels, 's') AS s FROM {db}.metric_labels_dist \
         WHERE fingerprint GLOBAL IN (SELECT fingerprint FROM {db}.metric_samples_60s \
                                      WHERE kind = 0 AND t_end > {after}) \
         ORDER BY s",
        db = f.db
    );
    let mut stream = node
        .query_stream::<S>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").s);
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_6"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level_to(&f, f.hi - HOUR).await;
    exec(&f.shard1, &first_level_insert(&f.ctx, f.hi - HOUR, f.hi)).await;
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", f.db),
    )
    .await;
    let (cache, slot) = warm(&f).await;
    let comment = format!("{}_t6_{}", f.db, chrono::Utc::now().timestamp_millis());
    let on = level_engine(&f, &cache, &slot, true, Some(&comment)).await;
    let off = level_engine(&f, &cache, &slot, false, None).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.hi - 3 * HOUR,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let (a, _) = on
        .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &p)
        .await
        .expect("pushed");
    let mine = local_series(&f, &f.shard1, f.hi - HOUR).await;
    let (b, _) = off
        .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &p)
        .await
        .expect("routing off");
    let sent = statements(&f.shard1, &comment).await;
    let mut failures = Vec::new();
    if sent.len() != 1 {
        failures.push(format!("{} statements: {sent:#?}", sent.len()));
    }
    if mine.is_empty() || mine.len() >= 40 {
        failures.push(format!("shard 1 holds {} series", mine.len()));
    }
    let (ca, cb) = (cells(&a), cells(&b));
    let at = |c: &std::collections::BTreeMap<String, Vec<(i64, u64)>>, t: i64| {
        c.values().next().and_then(|pts| {
            pts.iter()
                .find(|(x, _)| *x == t)
                .map(|(_, v)| f64::from_bits(*v))
        })
    };
    let built = f.hi - HOUR;
    let mut t = built - HOUR + 6 * MIN;
    let mut compared = 0;
    while t <= f.hi {
        match (at(&ca, t), at(&cb, t)) {
            (None, _) if t > built => {}
            (Some(x), _) if t > built => {
                failures.push(format!("at {t}, past both shards' built point: {x}"))
            }
            (Some(x), Some(y)) if (x - y).abs() <= 1e-9 * y.abs().max(1.0) => compared += 1,
            other => failures.push(format!("at {t}: pushed and routing off {other:?}")),
        }
        t += MIN;
    }
    if compared == 0 {
        failures.push("no step compared".to_string());
    }
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "T6:\n{}", failures.join("\n"));
}

/// E2's data on `f`: a counter rising 1 every 15 s on forty series, half
/// on each shard; both shards' first level built to 20 minutes before the
/// end, then shard 1's to the end. Returns shard 2's built point.
async fn e2_data(f: &Fixture) -> i64 {
    let fp = fp_of(0);
    exec(
        &f.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
             SETTINGS insert_distributed_sync = 1 SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'm', {fp}, \
                    toInt64({lo}) + toInt64(h) * {HOUR} + 1000, concat('{{\"s\":\"', toString(s), '\"}}'), 0 \
             FROM (SELECT toUInt32(number) AS s FROM numbers(40)) ARRAY JOIN [0, 1, 2] AS h",
            lo = f.lo
        ),
    )
    .await;
    exec(
        &f.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             SETTINGS insert_distributed_sync = 1 SELECT '', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'm', {fp}, \
                    toInt64({lo}) + toInt64(i) * 15000 + 2000, toFloat64(i) \
             FROM (SELECT toUInt32(a.number) AS s, b.number AS i FROM numbers(40) AS a, numbers(1, {}) AS b)",
            (f.hi - f.lo) / 15_000 - 1,
            lo = f.lo
        ),
    )
    .await;
    let behind = f.hi - 20 * MIN;
    build_level_to(f, behind).await;
    exec(&f.shard1, &first_level_insert(&f.ctx, behind, f.hi)).await;
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", f.db),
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t836_e2"),
        &[],
        true,
    )
    .await;
    let behind = e2_data(&f).await;
    let (cache, slot) = warm(&f).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.hi - 8 * HOUR,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let steady = 40.0 / 15.0;
    let mut failures = Vec::new();
    for push in [true, false] {
        let comment = format!(
            "{}_e2_{}_{}",
            f.db,
            u8::from(push),
            chrono::Utc::now().timestamp_millis()
        );
        let e = level_engine(&f, &cache, &slot, push, Some(&comment)).await;
        let (r, _) = e
            .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &p)
            .await
            .expect("the panel");
        let sent = statements(&f.shard1, &comment).await;
        if sent.len() != 1 {
            failures.push(format!("push {push}: {} statements", sent.len()));
        }
        let points: Vec<(i64, f64)> = cells(&r)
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
        for (t, v) in &points {
            if *t >= f.lo + 10 * MIN && *v < steady * (1.0 - 1e-9) {
                failures.push(format!(
                    "push {push}: at {t} {v}, under the steady {steady}"
                ));
            }
        }
    }
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_s21_u26"),
        &[],
        true,
    )
    .await;
    e2_data(&f).await;
    exec(
        &f.shard2,
        &format!(
            "ALTER TABLE {}.metric_samples_60s DELETE WHERE kind = 1 SETTINGS mutations_sync = 2",
            f.db
        ),
    )
    .await;
    let (cache, slot) = warm(&f).await;
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.hi - 8 * HOUR,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let mut failures = Vec::new();
    for push in [true, false] {
        let comment = format!(
            "{}_u26_{}_{}",
            f.db,
            u8::from(push),
            chrono::Utc::now().timestamp_millis()
        );
        let e = level_engine(&f, &cache, &slot, push, Some(&comment)).await;
        let (r, _) = e
            .query(&tenant, &parse("sum(rate(m[5m]))").expect("parse"), &p)
            .await
            .expect("the panel");
        let sent = statements(&f.shard1, &comment).await;
        if sent.len() != 1 {
            failures.push(format!("push {push}: {} statements", sent.len()));
        }
        let points: usize = cells(&r).values().map(Vec::len).sum();
        if points != 0 {
            failures.push(format!("push {push}: {points} points, want none"));
        }
    }
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
    assert!(failures.is_empty(), "U2-6:\n{}", failures.join("\n"));
}

/// The points of every series of `r`, `(time, value)`, in answer order.
fn pc_points(r: &QueryResult) -> Vec<(i64, u64)> {
    cells(r).into_values().flatten().collect()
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
        let f = fixture(
            pulsus_testkit::test_db(&format!("pulsus_read_it_p3cut_t2{part}")),
            &[],
            true,
        )
        .await;
        let behind = e2_data(&f).await;
        let (q, p) = if part == "a" {
            exec(
                &f.shard2,
                &format!(
                    "ALTER TABLE {}.metric_samples_60s DELETE WHERE kind = 1 SETTINGS mutations_sync = 2",
                    f.db
                ),
            )
            .await;
            (
                "sum(rate(m[5m])) or vector(0)",
                MetricQueryParams {
                    start_ms: f.hi - 8 * HOUR,
                    end_ms: f.hi,
                    step_ms: MIN,
                    peer_view: None,
                },
            )
        } else {
            exec(
                &f.shard2,
                &format!(
                    "INSERT INTO {}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last) \
                     VALUES (1, '', 0, {}, {})",
                    f.db,
                    f.hi,
                    f.hi - 45_000
                ),
            )
            .await;
            (
                "sum(rate(m[5m]))",
                MetricQueryParams {
                    start_ms: f.hi - 8 * HOUR,
                    end_ms: f.hi - 30_000,
                    step_ms: MIN,
                    peer_view: None,
                },
            )
        };
        let (cache, slot) = warm(&f).await;
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        if part == "b" {
            // The case's premise: the pushed statement reads data to an
            // end before the run row's start, and run rows past it.
            let e = level_engine(&f, &cache, &slot, true, None).await;
            let (_, _, explain) = e
                .query_explained(&tenant, &parse(q).expect("parse"), &p)
                .await
                .expect("the explained panel");
            let sql = explain
                .stages
                .iter()
                .find(|s| s.name == "pushed_aggregate")
                .map(|s| s.sql.clone())
                .unwrap_or_default();
            let bound = |pre: &str| -> Option<i64> {
                let i = sql.find(pre)? + pre.len();
                sql[i..]
                    .split(|c: char| !c.is_ascii_digit())
                    .next()?
                    .parse()
                    .ok()
            };
            eprintln!(
                "T-Pcut-2 (b): data to {:?}, run rows from before {:?}, the run row starts {}",
                bound("AND t_end <= "),
                bound("AND t_last < "),
                f.hi - 45_000
            );
        }
        let mut answers = Vec::new();
        for push in [true, false] {
            let e = level_engine(&f, &cache, &slot, push, None).await;
            let (r, _) = e
                .query(&tenant, &parse(q).expect("parse"), &p)
                .await
                .expect("the panel");
            answers.push(pc_points(&r));
        }
        let last = answers[0].last().map(|(t, _)| *t);
        match part {
            "a" if !answers[0].is_empty() => failures.push(format!(
                "(a) pushed: {} points, want none",
                answers[0].len()
            )),
            "b" if last != Some(f.hi - MIN) => failures.push(format!(
                "(b) pushed: the last step {last:?}, want the grid's last {} (shard 2's older point {behind})",
                f.hi - MIN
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
        drop_database(&f.bootstrap, &f.db).await;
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_28"),
        &[("m", 0)],
        true,
    )
    .await;
    build_level(&f).await;
    let (cache, slot) = warm(&f).await;
    let cold = cold_cache(&f).await;
    let comment = format!("{}_t28_{}", f.db, chrono::Utc::now().timestamp_millis());
    let on = level_engine(&f, &cold, &slot, false, Some(&comment)).await;
    let off = MetricsEngine::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&f.db),
    )
    .without_push();
    let tenant = Tenant::from_header(None, false).expect("the empty tenant");
    let p = MetricQueryParams {
        start_ms: f.hi - 3 * HOUR,
        end_ms: f.hi,
        step_ms: MIN,
        peer_view: None,
    };
    let expr = parse("max_over_time(m[1m])").expect("parse");
    let (a, _) = on.query(&tenant, &expr, &p).await.expect("routed");
    let (b, _) = off.query(&tenant, &expr, &p).await.expect("routing off");
    let sent = statements(&f.shard1, &comment).await;
    exec(
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
        ),
    )
    .await;
    assert_eq!(sent.len(), 2, "T28: statements {sent:#?}");
    assert!(
        sent[0].starts_with("SELECT fingerprint, any(name) AS metric_name"),
        "T28: the lookup first {sent:#?}"
    );
    assert!(!cells(&b).is_empty(), "T28: an answer");
    assert_eq!(cells(&a), cells(&b), "T28: as routing off");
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_t810_33"),
        &[("a", 0), ("b", 5000)],
        true,
    )
    .await;
    build_level_to(&f, f.mid).await;
    let table = format!("{}.metric_samples_60s", f.db);
    exec(&f.shard1b, &format!("SYSTEM STOP FETCHES {table}")).await;
    for node in [&f.shard1, &f.shard2] {
        exec(node, &first_level_insert(&f.ctx, f.mid, f.hi)).await;
    }
    let delay_sql = format!(
        "SELECT toString(absolute_delay) AS t FROM system.replicas \
         WHERE database = '{}' AND table = 'metric_samples_60s'",
        f.db
    );
    let mut lag = 0u64;
    for _ in 0..60 {
        lag = text_on(&f.shard1b, &delay_sql).await.parse().unwrap_or(0);
        if lag >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert!(lag >= 5, "shard1b's 60 s copy lags {lag} s after a minute");
    let mut cfg = cache_config(&f.db);
    cfg.cache_max_series = 5;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1b_config(&f.db)).await.expect("connect"),
        cfg,
    ));
    cache.refresh().await.expect("refresh");
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &f.shard1b, &f.db, "_dist", Some(CLUSTER_NAME))
        .await
        .expect("level discovery");
    let engine = |config: ChConnConfig, comment: String| {
        let cache = Arc::clone(&cache);
        let slot = Arc::clone(&slot);
        let db = f.db.clone();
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
    let q = "last_over_time(a{s=\"1\"}[1m]) or last_over_time(b[1m])";
    let expr = parse(q).expect("parse");
    let mut failures = Vec::new();
    for (case, span) in [("T33", 3 * HOUR), ("T34", 30 * HOUR)] {
        let p = MetricQueryParams {
            start_ms: f.hi - span,
            end_ms: f.hi,
            step_ms: MIN,
            peer_view: None,
        };
        let comment = format!("{}_{case}_{}", f.db, uuid::Uuid::new_v4().simple());
        let e = engine(shard1b_config(&f.db), comment.clone()).await;
        let (r, _) = e.query(&tenant, &expr, &p).await.expect("query");
        let sent = delays_on(&f.shard1b, &comment).await;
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
            let near = engine(shard1_config(&f.db), format!("{comment}_near")).await;
            let (want, _) = near.query(&tenant, &one, &p).await.expect("near");
            let (got, want) = (cells(&r), cells(&want));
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
        &f.bootstrap,
        &format!(
            "DROP DATABASE IF EXISTS {} ON CLUSTER '{CLUSTER_NAME}' SYNC",
            f.db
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
    for (fp, t, bits) in distinct {
        let v = f64::from_bits(bits);
        let p = prev.filter(|(pf, pt, _)| *pf == fp && t - pt <= DAY);
        prev = Some((fp, t, v));
        if t <= lo || t > hi {
            continue;
        }
        let d = match p {
            Some((_, _, p)) if v >= p => v - p,
            Some(_) => v,
            None => 0.0,
        };
        let t_end = ((t - 1).div_euclid(MIN) + 1) * MIN;
        let b = out.entry((fp, t_end)).or_insert(Bucket {
            fingerprint: fp,
            t_end,
            t_last: t,
            last_bits: bits,
            min_bits: bits,
            max_bits: bits,
            sum_bits: 0f64.to_bits(),
            count: 0,
            inc_bits: 0f64.to_bits(),
            flags: 0,
            built_at: 0,
        });
        b.t_last = t;
        b.last_bits = bits;
        if v < f64::from_bits(b.min_bits) {
            b.min_bits = bits;
        }
        if v > f64::from_bits(b.max_bits) {
            b.max_bits = bits;
        }
        b.sum_bits = (f64::from_bits(b.sum_bits) + v).to_bits();
        b.count += 1;
        b.inc_bits = (f64::from_bits(b.inc_bits) + d).to_bits();
    }
    out.into_values().collect()
}

/// What the statement under `comment` read on `node`.
async fn read_rows_on(node: &ChClient, comment: &str) -> (u64, u64) {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct R {
        read_rows: u64,
        ms: u64,
    }
    settle_query_log(&[node], &format!("log_comment = '{comment}'"), 1).await;
    let sql = format!(
        "SELECT read_rows, query_duration_ms AS ms FROM system.query_log \
         WHERE type = 'QueryFinish' AND log_comment = '{comment}' LIMIT 1"
    );
    let mut stream = node
        .query_stream::<R>(&sql, &QuerySettings::new())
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
    struct R {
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
        .query_stream::<R>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let r = row.expect("decode");
        out.push((r.fingerprint, r.t_last, r.bits, r.t_end));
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
    let f = fixture(
        pulsus_testkit::test_db("pulsus_read_it_rollup_cluster_931"),
        &[],
        false,
    )
    .await;
    let db = f.db.clone();
    let fps: Vec<u128> = PRODUCTION_FINGERPRINTS
        .lines()
        .map(|l| l.trim().parse().expect("a decimal UInt128"))
        .collect();
    assert_eq!(fps.len(), 5_000);
    let half = 1u128 << 127;
    let started = chrono::Utc::now().timestamp_millis();
    let l = started / MIN * MIN - 10 * MIN;
    let (g, r, e) = (l - 30 * MIN, l - 90 * MIN, l + 5 * MIN);
    let value = |t: &str| {
        format!(
            "toFloat64(2 * intDiv({t} - {}, 30000) + i % 997)",
            r - DAY - 600_000
        )
    };
    let offset = "((toInt64(i) * 6007) % 30000 + 1)";

    let tuples: Vec<String> = fps
        .iter()
        .enumerate()
        .map(|(i, fp)| format!("({i}, {fp})"))
        .collect();
    for node in [&f.shard1, &f.shard2, &f.shard1b] {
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
             WHERE t <= {e} AND NOT (i < {RETURNING} AND t > {g} AND t <= {l}) AND {cond}",
            value("t"),
            r - 240_000,
            (e - r + 240_000) / 30_000 + 1
        )
    };
    exec(&f.shard1, &land(&format!("t <= {l}"))).await;
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {db}.metric_landing"),
    )
    .await;
    exec(
        &f.shard1,
        &format!("SYSTEM STOP FETCHES {db}.metric_landing"),
    )
    .await;
    exec(&f.shard1b, &land(&format!("t > {l}"))).await;

    for (node, slice) in [
        (&f.shard1, format!("fp < toUInt128('{half}')")),
        (&f.shard2, format!("fp >= toUInt128('{half}')")),
    ] {
        for day in (r - DAY).div_euclid(DAY)..=(r - 1).div_euclid(DAY) {
            exec(
                node,
                &format!(
                    "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, min, max, sum, count, inc, flags, built_at) \
                     SELECT 0, '', fp, te, te - 30000 + o, v1, v0, v1, v0 + v1, 2, 4., 0, 0 \
                     FROM (SELECT fp, toInt64({}) + toInt64(k) * 60000 AS te, {offset} AS o, {} AS v0, {} AS v1 \
                           FROM {db}.fps ARRAY JOIN range(1, 1441) AS k WHERE {slice}) \
                     WHERE intDiv(te - 1, {DAY}) = {day}",
                    r - DAY,
                    value("(te - 60000 + o)"),
                    value("(te - 30000 + o)"),
                ),
            )
            .await;
        }
    }

    let mut lo = r;
    while lo < e {
        for (name, node) in [("s1", &f.shard1), ("s2", &f.shard2)] {
            node.execute(
                &first_level_insert(&f.ctx, lo, lo + MIN),
                &QuerySettings::new().set("log_comment", format!("{db} {started} lo={lo} {name}")),
                Idempotency::NonIdempotent,
            )
            .await
            .unwrap_or_else(|err| panic!("the run from {lo} on {name}: {err}"));
        }
        lo += MIN;
    }
    let mut over = Vec::new();
    for (name, node) in [("s1", &f.shard1), ("s2", &f.shard2)] {
        let (read, ms) = read_rows_on(node, &format!("{db} {started} lo={l} {name}")).await;
        println!("#931 test 3, two shards: {name}'s return run read {read} rows in {ms} ms");
        if read >= 1_000_000 {
            over.push(format!("{name}: {read} rows"));
        }
    }
    assert!(over.is_empty(), "a return run read too much: {over:?}");

    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {db}.metric_samples_60s"),
    )
    .await;
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct S {
        fingerprint: u128,
        unix_milli: i64,
        bits: u64,
    }
    let sql = format!(
        "SELECT DISTINCT fingerprint, unix_milli, reinterpretAsUInt64(value) AS bits \
         FROM clusterAllReplicas('{CLUSTER_NAME}', {db}.metric_landing) WHERE kind = 0"
    );
    let mut stream = f
        .shard1
        .query_stream::<S>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|err| panic!("{err}\n{sql}"));
    let mut samples = Vec::new();
    while let Some(row) = stream.next().await {
        let s = row.expect("decode");
        samples.push((s.fingerprint, s.unix_milli, s.bits));
    }
    let want = expected_buckets(&samples, r, e);
    let sql = format!(
        "SELECT fingerprint, t_end, t_last, reinterpretAsUInt64(last) AS last_bits, \
                reinterpretAsUInt64(min) AS min_bits, reinterpretAsUInt64(max) AS max_bits, \
                reinterpretAsUInt64(sum) AS sum_bits, count, reinterpretAsUInt64(inc) AS inc_bits, flags, built_at \
         FROM {db}.metric_samples_60s_dist WHERE kind = 0 AND t_end > {r} AND t_end <= {e} \
         ORDER BY fingerprint, t_end"
    );
    let mut stream = f
        .shard1
        .query_stream::<Bucket>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|err| panic!("{err}\n{sql}"));
    let mut got = Vec::new();
    while let Some(row) = stream.next().await {
        got.push(row.expect("decode"));
    }
    assert_eq!(
        got.iter().filter(|b| b.t_end == l + MIN).count(),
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
    for (name, node, in_slice) in [("s1", &f.shard1, true), ("s2", &f.shard2, false)] {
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
        last_samples_on(&f.shard1b, &db).await,
        last_samples_on(&f.shard1, &db).await,
        "shard 1's second replica holds the same last-sample rows"
    );

    exec(
        &f.shard1,
        &format!("SYSTEM START FETCHES {db}.metric_landing"),
    )
    .await;
    exec(
        &f.bootstrap,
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
    let w: Vec<String> = (0..300)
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
            labels: w,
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

/// An ID for series `s` of `name`, the same in both tenants.
fn cc_fp(name: &str, s: usize) -> String {
    format!(
        "bitOr(bitShiftLeft(toUInt128(cityHash64('{name}', {s})), 64), toUInt128(xxHash64('{name}', {s})))"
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
    exec(
        &bootstrap,
        &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
    )
    .await;
    run_init(&bootstrap, &ctx)
        .await
        .expect("run_init (clustered)");
    let shard1 = Arc::new(ChClient::new(shard1_config(db)).await.expect("shard1"));
    let shard2 = Arc::new(ChClient::new(shard2_config(db)).await.expect("shard2"));
    let shard1b = Arc::new(ChClient::new(shard1b_config(db)).await.expect("shard1b"));
    for node in [&shard1, &shard2, &shard1b] {
        for r in &ctx.rollup_levels {
            let view = format!("{db}.metric_samples_{r}s_mv");
            exec(node, &format!("SYSTEM WAIT VIEW {view}")).await;
            exec(node, &format!("SYSTEM STOP VIEW {view}")).await;
        }
    }
    for node in [&shard1, &shard2] {
        for r in &ctx.rollup_levels {
            exec(node, &format!("TRUNCATE TABLE {db}.metric_samples_{r}s")).await;
        }
    }
    for node in [&shard1, &shard2, &shard1b] {
        for r in &ctx.rollup_levels {
            exec(
                node,
                &format!("TRUNCATE TABLE IF EXISTS {db}.metric_samples_{r}s_stage"),
            )
            .await;
        }
    }
    Fixture {
        db: db.to_string(),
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
async fn cc_levels(f: &Fixture) {
    build_level_to(f, f.hi).await;
    for node in [&f.shard1, &f.shard2] {
        until_idle_on(node, &f.db, 720).await;
    }
    for r in [60, 720] {
        exec(
            &f.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{r}s", f.db),
        )
        .await;
    }
}

const CC_DIST: &str = "SETTINGS insert_distributed_sync = 1 ";

/// The UTC hours holding a sample in `(first − 1, last]`: `(the first
/// hour's start, the count)`, as the writer registers an occupied bucket.
fn cc_hours(first: i64, last: i64) -> (i64, i64) {
    let lo = first.div_euclid(HOUR) * HOUR;
    (lo, (last.div_euclid(HOUR) * HOUR - lo) / HOUR + 1)
}

/// Registrations of `name`'s series `s` in `org`, one per UTC hour holding
/// one of its samples, the first at `first` and the last at `last`.
#[allow(clippy::too_many_arguments)]
fn cc_register(
    org: &str,
    name: &str,
    s: usize,
    labels: &str,
    value_type: u8,
    first: i64,
    last: i64,
) -> String {
    let fp = cc_fp(name, s);
    let (from, hours) = cc_hours(first, last);
    format!(
        "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
         {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, '{name}', {fp}, \
                toInt64({from}) + toInt64(number) * {HOUR} + 1000, '{labels}', {value_type} FROM numbers({hours})"
    )
}

/// §3.1's test data, both tenants; returns the float sample rows landed per
/// tenant.
async fn cc_land(f: &Fixture) -> [u64; 2] {
    let n = 6 * HOUR / CC_SCRAPE;
    let mut rows = [0u64; 2];
    for (t, org) in CC_TENANTS.iter().enumerate() {
        for metric in cc_floats() {
            for (s, labels) in metric.labels.iter().enumerate() {
                if t == 0 && metric.t2_only.contains(&s) {
                    continue;
                }
                exec(
                    &f.shard1,
                    &cc_register(org, metric.name, s, labels, 0, f.lo + CC_SCRAPE, f.hi),
                )
                .await;
                exec(
                    &f.shard1,
                    &format!(
                        "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                         {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{}', {}, \
                                toInt64({}) + toInt64(n) * {CC_SCRAPE}, {} \
                         FROM (SELECT number AS n, {s} AS s FROM numbers(1, {n}))",
                        metric.name,
                        cc_fp(metric.name, s),
                        f.lo,
                        metric.value[t]
                    ),
                )
                .await;
                rows[t] += n as u64;
            }
        }
        // `edge`: one sample at `end − 30 min`.
        let labels = r#"{"job":"x"}"#;
        let s_e = f.hi - 30 * MIN;
        exec(&f.shard1, &cc_register(org, "edge", 0, labels, 0, s_e, s_e)).await;
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'edge', {}, {}, {}",
                cc_fp("edge", 0),
                f.hi - 30 * MIN,
                if t == 0 { 7 } else { 9 }
            ),
        )
        .await;
        rows[t] += 1;
        // `h`: the rows the memory route's histogram fixture lands
        // (`promql_recent_tests.rs`), `t2`'s count and sum × 3.
        let k = if t == 0 { 1 } else { 3 };
        exec(
            &f.shard1,
            &cc_register(org, "h", 0, labels, 1, f.lo + CC_SCRAPE, f.hi),
        )
        .await;
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_hist_samples_dist (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                                                       count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                                       neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values) \
                 {CC_DIST}SELECT '{org}', {}, toInt64({}) + toInt64(number) * {CC_SCRAPE}, 0, 0., 0, (4 + number) * {k}, \
                        (5. + toFloat64(number)) * {k}, [0], [3], [1, 1, -1], [], [], [], [] \
                 FROM numbers(1, {n})",
                cc_fp("h", 0),
                f.lo
            ),
        )
        .await;
    }
    rows
}

/// The wide database's 4,000 series of `w904_land`'s shape at 60 s, both
/// tenants, `t2` values doubled; returns the sample rows per tenant.
async fn cc_land_wide(f: &Fixture) -> [u64; 2] {
    let n = 6 * HOUR / MIN;
    let series = "SELECT toUInt32(number) AS s, \
        concat('{\"instance\":\"i', toString(s), '\",\"job\":\"api\",\"k1\":\"a', toString(s % 3), \
               '\",\"k2\":\"b', toString(s % 5), '\",\"k3\":\"c', toString(s % 7), \
               '\",\"k4\":\"d', toString(s % 11), '\",\"k5\":\"e', toString(s % 13), \
               '\",\"k6\":\"f', toString(s % 17), '\",\"k7\":\"g', toString(s % 19), \
               '\",\"k8\":\"h', toString(s % 23), '\"}') AS labels FROM numbers(4000)";
    let fp = cc_fp("w904_total", 0).replace(", 0)", ", s)");
    let mut rows = [0u64; 2];
    for (t, org) in CC_TENANTS.iter().enumerate() {
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'w904_total', {fp}, \
                        toInt64({}) + toInt64(h.number) * {HOUR} + 1000, labels, 0 \
                 FROM ({series}) AS w, numbers({}) AS h",
                cc_hours(f.lo + MIN, f.hi).0,
                cc_hours(f.lo + MIN, f.hi).1
            ),
        )
        .await;
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'w904_total', {fp}, \
                        toInt64({}) + {MIN} * toInt64(n.number), \
                        toFloat64((n.number * (1 + s % 4)) % (500 + s % 300)) * {} \
                 FROM ({series}) AS w, numbers(1, {n}) AS n",
                f.lo,
                t + 1
            ),
        )
        .await;
        rows[t] = 4_000 * n as u64;
    }
    rows
}

/// L0: the sample rows each tenant holds are the rows landed.
async fn cc_check_rows(f: &Fixture, want: [u64; 2]) {
    for (t, org) in CC_TENANTS.iter().enumerate() {
        let got = count_on(
            &f.shard1,
            &format!(
                "SELECT toUInt64(count()) AS n FROM {}.metric_samples_dist WHERE org_id = '{org}'",
                f.db
            ),
        )
        .await;
        assert_eq!(got, want[t], "{}: tenant '{org}' sample rows", f.db);
    }
}

/// A label cache over `f` covering `window_ms`, refreshed for both
/// tenants.
async fn cc_cache(f: &Fixture, window_ms: i64) -> Arc<LabelCache> {
    let mut config = cache_config(&f.db);
    config.window_ms = window_ms;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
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

/// A cache over `f` of `window_ms`, each tenant's one pass taken as if it
/// started at `at`.
async fn cc_cache_at(f: &Fixture, window_ms: i64, at: i64) -> Arc<LabelCache> {
    let mut config = cache_config(&f.db);
    config.window_ms = window_ms;
    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&f.db)).await.expect("connect"),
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

async fn cc_slot(f: &Fixture) -> Arc<LevelSlot> {
    let slot = Arc::new(LevelSlot::new());
    refresh_levels(&slot, &f.shard1, &f.db, "_dist", Some(CLUSTER_NAME))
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
    q: &'static str,
    p: MetricQueryParams,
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
    let case = |id, q, p, cache, route| CcCase {
        id,
        q,
        p,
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
fn cc_bits(v: f64) -> String {
    format!("{:016x}", v.to_bits())
}

/// A histogram's fields, floats by bits.
fn cc_hist(h: &pulsus_model::FloatHistogram) -> String {
    let fl = |v: &[f64]| v.iter().map(|x| cc_bits(*x)).collect::<Vec<_>>().join("/");
    let sp = |v: &[pulsus_model::Span]| {
        v.iter()
            .map(|s| format!("{}+{}", s.offset, s.length))
            .collect::<Vec<_>>()
            .join("/")
    };
    format!(
        "{},{},{},{},{},{},{},{},{},{},{:?}",
        h.schema,
        cc_bits(h.zero_threshold),
        cc_bits(h.zero_count),
        cc_bits(h.count),
        cc_bits(h.sum),
        sp(&h.positive_spans),
        sp(&h.negative_spans),
        fl(&h.positive_buckets),
        fl(&h.negative_buckets),
        fl(&h.custom_values),
        h.counter_reset_hint
    )
}

/// One answer as the client sees it: a line per series in returned order,
/// its labels in stored order, then each point by step index.
fn cc_series(r: &QueryResult, p: &MetricQueryParams) -> (&'static str, Vec<String>) {
    let index = |t: i64| {
        if p.step_ms == 0 {
            assert_eq!(t, p.start_ms, "an instant answer at its time");
            0
        } else {
            assert_eq!((t - p.start_ms) % p.step_ms, 0, "{t} on a step");
            (t - p.start_ms) / p.step_ms
        }
    };
    let hof = |v: &pulsus_read::HistOrFloat| match v {
        pulsus_read::HistOrFloat::Float(f) => cc_bits(*f),
        pulsus_read::HistOrFloat::Hist(h) => cc_hist(h),
    };
    match r {
        QueryResult::Matrix(m) => (
            "matrix",
            m.iter()
                .map(|s| {
                    let pts: Vec<String> = s
                        .points
                        .iter()
                        .map(|(t, v)| format!("{}:{}", index(*t), cc_bits(*v)))
                        .collect();
                    format!("{:?}\t{}", s.labels, pts.join(" "))
                })
                .collect(),
        ),
        QueryResult::MatrixHist(m) => (
            "matrix_hist",
            m.iter()
                .map(|s| {
                    let pts: Vec<String> = s
                        .points
                        .iter()
                        .map(|(t, v)| format!("{}:{}", index(*t), hof(v)))
                        .collect();
                    format!("{:?}\t{}", s.labels, pts.join(" "))
                })
                .collect(),
        ),
        QueryResult::Vector(v) => (
            "vector",
            v.iter()
                .map(|s| format!("{:?}\t0:{}", s.labels, cc_bits(s.value)))
                .collect(),
        ),
        QueryResult::VectorHist(v) => (
            "vector_hist",
            v.iter()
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
    let b = sql.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i] as char;
        if c == '\'' {
            let mut j = i + 1;
            while j < b.len() && b[j] != b'\'' {
                if b[j] == b'\\' {
                    j += 1;
                }
                j += 1;
            }
            let lit = &sql[i..(j + 1).min(b.len())];
            if out.ends_with("org_id = ") {
                out.push_str(lit);
            } else if !(out.ends_with("'?', ") && out.len() > 4) {
                out.push_str("'?'");
            } else {
                out.truncate(out.len() - 2);
            }
            i = j + 1;
        } else if c.is_ascii_digit()
            && !(i > 0 && ((b[i - 1] as char).is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            while i < b.len() && (b[i] as char).is_ascii_digit() {
                i += 1;
            }
            out.push('0');
        } else {
            out.push(c);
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
    for c in text.chars() {
        if c.is_ascii_digit() {
            digits.push(c);
        } else {
            flush(&mut digits, &mut out);
            out.push(c);
        }
    }
    flush(&mut digits, &mut out);
    out
}

/// The terminal record of every initial statement sent under `comment`, on
/// shard 1, after every node's logs are flushed: its query and the kept
/// settings. Zero is a count.
async fn cc_sent(f: &Fixture, comment: &str) -> Vec<(String, String)> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Logged {
        query: String,
        settings: String,
    }
    for node in [&f.shard1, &f.shard2, &f.shard1b] {
        exec(node, "SYSTEM FLUSH LOGS").await;
    }
    settle_query_log(
        &[&f.shard1],
        &format!("is_initial_query AND log_comment = '{comment}'"),
        0,
    )
    .await;
    let keys = CC_SETTINGS
        .iter()
        .map(|k| format!("'{k}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT query, arrayStringConcat(arrayMap(k -> concat(k, '=', Settings[k]), \
                arraySort(arrayFilter(k -> k IN ({keys}), mapKeys(Settings)))), ',') AS settings \
         FROM system.query_log \
         WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart') \
           AND is_initial_query AND log_comment = '{comment}' \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = f
        .shard1
        .query_stream::<Logged>(&sql, &QuerySettings::new())
        .await
        .expect("query_log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push((row.query, row.settings));
    }
    out
}

/// One case's records in one tenant: its answer block and its statement
/// block. Returns the unexplained run's charge.
#[allow(clippy::too_many_arguments)]
async fn cc_run(
    f: &Fixture,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &CcCase,
    id: &str,
    org: &str,
    end: i64,
    cfg: MetricsConfig,
    answers: &mut String,
    statements: &mut String,
) -> Option<u64> {
    let stamp = std::process::id();
    let what = format!(
        "{}_{}",
        id.replace('-', "_"),
        if org.is_empty() { "d" } else { "t2" }
    );
    let c_plain = format!("{}_cc_{what}_plain_{stamp}", f.db);
    let c_explained = format!("{}_cc_{what}_explained_{stamp}", f.db);
    let cap = case.cap;
    let engine = |comment: String, cfg: MetricsConfig| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = f.db.clone();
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
    let expr = parse(case.q).expect("parses");
    let t = cc_tenant(org);
    let plain = engine(c_plain.clone(), cfg.clone())
        .await
        .query_with_facts(&t, &expr, &case.p)
        .await;
    let explained = engine(c_explained.clone(), cfg)
        .await
        .query_explained(&t, &expr, &case.p)
        .await;
    let head = format!("case {id}\ttenant '{org}'");
    let render = |r: &QueryResult, ann: &pulsus_promql::Annotations| {
        let (variant, series) = cc_series(r, &case.p);
        (
            variant,
            series,
            format!("{:?}", ann.as_strings(case.q, 10, 10)),
        )
    };
    let charge = match &plain {
        Ok((r, ann, facts)) => {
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
            let (variant, series, ann) = render(r, ann);
            answers.push_str(&format!(
                "{head}\tok\t-\t{}\t{:?}\t{}\t{variant}\t{}\n",
                facts.charged_samples,
                facts.reads,
                facts.raw,
                series.len()
            ));
            answers.push_str(&format!("{head}\tannotations\t{ann}\n"));
            for s in &series {
                answers.push_str(&format!("{head}\tseries\t{s}\n"));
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
        (Ok((a, aa, _)), Ok((b, ba, explain))) => {
            assert_eq!(
                render(a, aa),
                render(b, ba),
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
    statements.push_str(&format!("=== {head}: {}\n", case.q));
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
    let sent = cc_sent(f, &c_plain).await;
    // Issue #989 step P2: the explained request sends the plain request's
    // statements, text and settings.
    let mut a = sent.clone();
    let mut b = cc_sent(f, &c_explained).await;
    a.sort();
    b.sort();
    assert_eq!(
        a, b,
        "{head}: the explained request sends the plain one's statements"
    );
    statements.push_str(&format!("-- statements {}\n", sent.len()));
    // Order-independent: concurrent sends have no fixed start order.
    let mut lines: Vec<String> = sent
        .iter()
        .map(|(q, settings)| format!("{}\t{:?}\t{settings}", cc_shape(q), cc_tenants_in(q)))
        .collect();
    lines.sort();
    for l in lines {
        statements.push_str(&l);
        statements.push('\n');
    }
    charge
}

/// The baseline: both files' text, from both databases.
async fn cc_baseline() -> (String, String) {
    let db = pulsus_testkit::test_db("pulsus_read_it_compiler_baseline");
    let wide_db = pulsus_testkit::test_db("pulsus_read_it_compiler_baseline_wide");
    // One anchor for both databases, read once.
    let end = cc_anchor(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
    )
    .await;
    let f = cc_database(&db, end).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    cc_levels(&f).await;
    let wide = cc_database(&wide_db, end).await;
    let wide_rows = cc_land_wide(&wide).await;
    cc_check_rows(&wide, wide_rows).await;
    cc_levels(&wide).await;
    let (slot, wide_slot) = (cc_slot(&f).await, cc_slot(&wide).await);
    let warm = cc_cache(&f, 16 * 24 * HOUR).await;
    // The short cache's one pass as if it ran a minute after the anchor:
    // its rows, covered edge and last pass all from that time, none from
    // the clock, so cases 9, 14 and 15 record one decision whenever the
    // test runs (code review r3).
    let short = cc_cache_at(&f, HOUR, end + MIN).await;
    let wide_cache = cc_cache(&wide, 16 * 24 * HOUR).await;
    let mut answers = String::new();
    let mut statements = String::new();
    let base = || engine_config(&f.db);
    for case in cc_cases(end) {
        for org in CC_TENANTS {
            let (fx, cache, slot) = if case.wide {
                (&wide, &wide_cache, &wide_slot)
            } else {
                match case.cache {
                    CcCache::Warm => (&f, &warm, &slot),
                    CcCache::Short => (&f, &short, &slot),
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
            let charge = cc_run(
                fx,
                cache,
                slot,
                &case,
                case.id,
                org,
                end,
                cfg,
                &mut answers,
                &mut statements,
            )
            .await;
            if case.id == "8" {
                // Case 20: case 8 at its own charge, and one below.
                let charge = charge.expect("case 8 answers");
                for (id, cap) in [("20-at", charge), ("20-below", charge.saturating_sub(1))] {
                    let mut cfg = base();
                    cfg.max_samples = cap;
                    let mut a = String::new();
                    let mut s = String::new();
                    cc_run(fx, cache, slot, &case, id, org, end, cfg, &mut a, &mut s).await;
                    let status = a
                        .lines()
                        .next()
                        .and_then(|l| l.split('\t').nth(2))
                        .unwrap_or("");
                    let err = if status == "err" {
                        a.lines()
                            .next()
                            .and_then(|l| l.split('\t').nth(3))
                            .unwrap_or("")
                            .to_string()
                    } else {
                        "-".to_string()
                    };
                    answers.push_str(&format!("case {id}\ttenant '{org}'\t{status}\t{err}\n"));
                }
            }
        }
    }
    drop_database(&f.bootstrap, &f.db).await;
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
    let case_of = |n: usize| {
        want.lines()
            .take(n + 1)
            .filter(|l| l.starts_with("case ") || l.starts_with("=== case "))
            .last()
            .map(|l| l.split('\t').take(2).collect::<Vec<_>>().join(" "))
            .unwrap_or_default()
    };
    for (n, (g, w)) in got.lines().zip(want.lines()).enumerate() {
        assert_eq!(g, w, "{file} line {} ({})", n + 1, case_of(n));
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
    q: &'static str,
    p: MetricQueryParams,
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
    let d = || pc_two_days(end);
    let c = |id, q, p, tail| PcCase { id, q, p, tail };
    vec![
        c(
            "c12",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            d(),
            false,
        ),
        c(
            "c12or",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "c12n",
            r#"sum(rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "c12cnt",
            r#"count by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cwk",
            r#"sum without (i) (rate(w_total[24m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjor",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjgt",
            r#"sum(rate(m_total{job="x"}[12m]) > rate(n_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjon",
            r#"sum(rate(m_total{job="x"}[12m]) / on(i) rate(n_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjmix2",
            r#"sum(rate(m_total{job="x"}[12m]) / irate(n_total{job="x"}[5m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjmix3",
            r#"sum(irate(n_total{job="x"}[5m]) / rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjmix4",
            r#"sum(irate(n_total{job="x"}[5m]) / on(i) rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cjlvl",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[5m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "c12miss",
            r#"sum(rate(m_total{job="missing"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cee",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="nope"}[12m])) or vector(0)"#,
            d(),
            false,
        ),
        c(
            "cdead",
            r#"sum(rate(m_total{job="x"}[12m])) or vector(0)"#,
            cc_range(end - 12 * HOUR, 48 * HOUR, 12 * MIN),
            false,
        ),
        c(
            "c12tail",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            true,
        ),
        c(
            "c12ctail",
            r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
            d(),
            true,
        ),
        c(
            "c1hctail",
            r#"sum by (i) (rate(m_total{job="x"}[1h]))"#,
            d(),
            true,
        ),
        c(
            "cjtail",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#,
            d(),
            true,
        ),
        c(
            "c12p5tail",
            r#"sum(rate(m_total{job="x"}[12m]))"#,
            cc_range(end - 39 * MIN, 48 * HOUR, 5 * MIN),
            true,
        ),
    ]
}

/// T-Pcut-6's node: c12h, a level side beside a sibling that reads `h`.
const PC_C12H: &str = r#"sum(rate(m_total{job="x"}[12m])) + count(last_over_time(h[12m]))"#;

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

/// The newest run-row end of `level` on each shard of `f`.
async fn pc_newest_run(f: &Fixture, level: u32) -> [i64; 2] {
    let sql = format!(
        "SELECT toUInt64(max(t_end)) AS n FROM {}.metric_samples_{level}s WHERE kind = 1",
        f.db
    );
    [
        count_on(&f.shard1, &sql).await as i64,
        count_on(&f.shard2, &sql).await as i64,
    ]
}

/// Both databases, their levels' newest run ends asserted.
async fn pc_databases() -> PcDbs {
    let end = cc_anchor(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
    )
    .await;
    let full = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3cut_full"), end).await;
    let rows = cc_land(&full).await;
    cc_check_rows(&full, rows).await;
    cc_levels(&full).await;
    let cut = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3cut_cut"), end).await;
    let rows = cc_land(&cut).await;
    cc_check_rows(&cut, rows).await;
    build_level_to(&cut, end - 40 * MIN).await;
    for node in [&cut.shard1, &cut.shard2] {
        until_idle_on(node, &cut.db, 720).await;
    }
    exec(
        &cut.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_720s", cut.db),
    )
    .await;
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

/// One run of `case` on `f` in `org`: pushed or in process, under a
/// statement cap and a sample cap when given; with `explain`, the
/// explained run's stage names (a declined node's decline in brackets).
#[allow(clippy::too_many_arguments)]
async fn pc_run(
    f: &Fixture,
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
        "{}_pc_{}_{}_{}",
        f.db,
        case.id,
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&f.db);
    if let Some(c) = cap {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = f.db.clone();
        let cfg = cfg.clone();
        async move {
            let e = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment);
            let e = if push { e } else { e.without_push() };
            match scap {
                Some(c) => e.with_statement_cap(c),
                None => e,
            }
        }
    };
    let expr = parse(case.q).expect("parses");
    let t = cc_tenant(org);
    // A tail reads the whole request's last step, routed as the whole.
    let last = case.p.start_ms
        + (case.p.end_ms - case.p.start_ms) / case.p.step_ms.max(1) * case.p.step_ms;
    let tail_p = MetricQueryParams {
        start_ms: last,
        end_ms: last,
        step_ms: case.p.step_ms,
        peer_view: None,
    };
    let answered = if case.tail {
        let e = engine(comment.clone()).await;
        let whole = e.compile_whole(&expr, &case.p);
        e.query_whole(&t, &expr, &whole, &tail_p).await
    } else {
        engine(comment.clone())
            .await
            .query_with_facts(&t, &expr, &case.p)
            .await
    };
    let p = if case.tail { &tail_p } else { &case.p };
    let (status, charge, series, digest) = match &answered {
        Ok((r, ann, facts)) => {
            use sha2::Digest;
            let (variant, series) = cc_series(r, p);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(case.q, 10, 10)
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
        Err(e) => {
            let e = format!("{e:?}");
            let status = match e.find("MetricSamples") {
                Some(i) => e[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {e}"),
            };
            (status, 0, 0, "-".to_string())
        }
    };
    let statements = cc_sent(f, &comment).await.len();
    let mut stages = String::new();
    if explain && !case.tail {
        let (_, _, e) = engine(format!("{comment}_e"))
            .await
            .query_explained(&t, &expr, p)
            .await
            .expect("the explained run answers");
        stages = e
            .stages
            .iter()
            .map(|s| {
                if s.name == "pushed_aggregate" && s.sql.starts_with("declined: ") {
                    format!("pushed_aggregate[{}]", s.sql)
                } else {
                    s.name.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
    }
    PcOut {
        status,
        charge,
        statements,
        series,
        digest,
        stages,
    }
}

/// One record line.
fn pc_line(db: &str, id: &str, org: &str, o: &PcOut) -> String {
    format!(
        "{db}\t{id}\t'{org}'\t{}\t{}\t{}\t{}\t{}",
        o.status, o.charge, o.statements, o.series, o.digest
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
    for (name, f) in [("full", &dbs.full), ("cut", &dbs.cut)] {
        let slot = cc_slot(f).await;
        let cache = cc_cache(f, 16 * 24 * HOUR).await;
        // T-Pcut-1.
        for case in pc_cut_cases(end) {
            for org in CC_TENANTS {
                let mut o = pc_run(f, &cache, &slot, &case, org, true, None, None, false).await;
                // r6: a one-point tail is main's statement, so its reference
                // is main pushed; a range grid's is main in process.
                if mode == PcMode::Reference && !case.tail {
                    let r = pc_run(f, &cache, &slot, &case, org, false, None, None, false).await;
                    (o.series, o.digest) = (r.series, r.digest);
                }
                cut.push_str(&pc_line(name, case.id, org, &o));
                cut.push('\n');
                if case.id == "c12p5tail" {
                    for c in [2, 1] {
                        let o =
                            pc_run(f, &cache, &slot, &case, org, true, None, Some(c), false).await;
                        cut.push_str(&format!(
                            "{name}\t{}\t'{org}'\tmax_samples {c}\t{}\n",
                            case.id, o.status
                        ));
                    }
                }
            }
        }
        // T-Pcut-6.
        for (id, q, scaps) in PC_BAND {
            let case = PcCase {
                id,
                q,
                p: pc_two_days(end),
                tail: false,
            };
            for (t, org) in CC_TENANTS.iter().enumerate() {
                let scap = Some(scaps[t]);
                let mut o = pc_run(f, &cache, &slot, &case, org, true, scap, None, true).await;
                if mode == PcMode::Reference {
                    let r = pc_run(f, &cache, &slot, &case, org, false, scap, None, false).await;
                    (o.series, o.digest) = (r.series, r.digest);
                }
                band.push_str(&format!("{}\t{}\n", pc_line(name, id, org, &o), o.stages));
                for c in [o.charge, o.charge.saturating_sub(1)] {
                    let at = pc_run(f, &cache, &slot, &case, org, true, scap, Some(c), false).await;
                    band.push_str(&format!(
                        "{name}\t{id}\t'{org}'\tmax_samples {c}\t{}\n",
                        at.status
                    ));
                }
            }
        }
        // T-Pcut-11: main pushed is the reference, so one run each.
        for (id, q) in PC_INSTANTS {
            let case = PcCase {
                id,
                q,
                p: cc_instant(end),
                tail: false,
            };
            for org in CC_TENANTS {
                let o = pc_run(f, &cache, &slot, &case, org, true, None, None, true).await;
                instant.push_str(&format!("{}\t{}\n", pc_line(name, id, org, &o), o.stages));
            }
        }
    }
    drop_database(&dbs.full.bootstrap, &dbs.full.db).await;
    drop_database(&dbs.cut.bootstrap, &dbs.cut.db).await;
    (cut, band, instant)
}

static PC_RECORD: tokio::sync::OnceCell<(String, String, String)> =
    tokio::sync::OnceCell::const_new();

/// T-Pcut-1's committed lines.
const PC_CUT_WANT: &str = "\
full\tc12\t''\tok\t182\t1\t6\td42682f3815f964d\n\
full\tc12\t't2'\tok\t212\t1\t7\tab6bbb65b5b2a7b3\n\
full\tc12or\t''\tok\t182\t1\t7\te891642ee76f3225\n\
full\tc12or\t't2'\tok\t212\t1\t8\ta247ee73b4e87a32\n\
full\tc12n\t''\tok\t32\t1\t1\t028c9f5b985181f1\n\
full\tc12n\t't2'\tok\t32\t1\t1\ta6b71a509fae2a28\n\
full\tc12cnt\t''\tok\t182\t1\t7\te9eec5bdcf7b75ac\n\
full\tc12cnt\t't2'\tok\t212\t1\t8\tea81aeb8903c15cd\n\
full\tcwk\t''\tok\t32\t1\t2\td972d8d29840c356\n\
full\tcwk\t't2'\tok\t32\t1\t2\tc75b5cfb5b79f819\n\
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
full\tcdead\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
full\tcdead\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
full\tc12tail\t''\tok\t8\t1\t7\ta7524f8f0c9b1dff\n\
full\tc12tail\t't2'\tok\t9\t1\t8\t862023381da63653\n\
full\tc12ctail\t''\tok\t8\t1\t6\t1d043d616073c388\n\
full\tc12ctail\t't2'\tok\t9\t1\t7\tc4678b03571806b1\n\
full\tc1hctail\t''\tok\t8\t1\t6\tb646bad27b48201d\n\
full\tc1hctail\t't2'\tok\t9\t1\t7\ted2de753feaacbcb\n\
full\tcjtail\t''\tok\t3\t1\t1\te03a5581a8761ba4\n\
full\tcjtail\t't2'\tok\t3\t1\t1\t3dc746687db9baa6\n\
full\tc12p5tail\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
full\tc12p5tail\t''\tmax_samples 2\tok\n\
full\tc12p5tail\t''\tmax_samples 1\tMetricSamples { cap: 1 }\n\
full\tc12p5tail\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
full\tc12p5tail\t't2'\tmax_samples 2\tok\n\
full\tc12p5tail\t't2'\tmax_samples 1\tMetricSamples { cap: 1 }\n\
cut\tc12\t''\tok\t158\t1\t6\t3618ae8a47a76daa\n\
cut\tc12\t't2'\tok\t184\t1\t7\t4623a7d6ebab30db\n\
cut\tc12or\t''\tok\t158\t1\t7\t99cc1f8b4285ebc1\n\
cut\tc12or\t't2'\tok\t184\t1\t8\tc456315b798f92bf\n\
cut\tc12n\t''\tok\t28\t1\t1\t6e327014a6a03302\n\
cut\tc12n\t't2'\tok\t28\t1\t1\t99478f5ff8ec198e\n\
cut\tc12cnt\t''\tok\t158\t1\t7\t55529c466f9dfd66\n\
cut\tc12cnt\t't2'\tok\t184\t1\t8\t5f057bf418bb57c8\n\
cut\tcwk\t''\tok\t28\t1\t2\tf87bb97146d9bea2\n\
cut\tcwk\t't2'\tok\t28\t1\t2\t9831e869e1393445\n\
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
cut\tcdead\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tcdead\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12tail\t''\tok\t2\t1\t1\t82d43e36d0b240f5\n\
cut\tc12tail\t't2'\tok\t2\t1\t1\t82d43e36d0b240f5\n\
cut\tc12ctail\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12ctail\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc1hctail\t''\tok\t8\t1\t6\te1001f78073c061d\n\
cut\tc1hctail\t't2'\tok\t9\t1\t7\ta7f95a04877d0c42\n\
cut\tcjtail\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tcjtail\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t''\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t''\tmax_samples 2\tok\n\
cut\tc12p5tail\t''\tmax_samples 1\tMetricSamples { cap: 1 }\n\
cut\tc12p5tail\t't2'\tok\t2\t1\t0\tee7c9cf4e69ae386\n\
cut\tc12p5tail\t't2'\tmax_samples 2\tok\n\
cut\tc12p5tail\t't2'\tmax_samples 1\tMetricSamples { cap: 1 }\n";

/// T-Pcut-6's committed lines. P3b (T-P3b-16): `c12band`'s node, over the
/// text cap with its fallback in its first form, is pushed with its list as
/// a table, so its lines are the in-cap push's.
const PC_BAND_WANT: &str = "\
full\tc12band\t''\tok\t182\t1\t6\td42682f3815f964d\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
full\tc12band\t''\tmax_samples 182\tok\n\
full\tc12band\t''\tmax_samples 181\tMetricSamples { cap: 181 }\n\
full\tc12band\t't2'\tok\t212\t1\t7\tab6bbb65b5b2a7b3\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
full\tc12band\t't2'\tmax_samples 212\tok\n\
full\tc12band\t't2'\tmax_samples 211\tMetricSamples { cap: 211 }\n\
full\tc12hdrop\t''\tok\t10112\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,rollup_piece\n\
full\tc12hdrop\t''\tmax_samples 10112\tok\n\
full\tc12hdrop\t''\tmax_samples 10111\tMetricSamples { cap: 10111 }\n\
full\tc12hdrop\t't2'\tok\t11552\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,rollup_piece\n\
full\tc12hdrop\t't2'\tmax_samples 11552\tok\n\
full\tc12hdrop\t't2'\tmax_samples 11551\tMetricSamples { cap: 11551 }\n\
full\tc12htry2\t''\tok\t10080\t2\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate[declined: StatementTooLarge],series_resolution,rollup_route,rollup_piece,rollup_piece\n\
full\tc12htry2\t''\tmax_samples 10080\tok\n\
full\tc12htry2\t''\tmax_samples 10079\tMetricSamples { cap: 10079 }\n\
full\tc12htry2\t't2'\tok\t11520\t2\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate[declined: StatementTooLarge],series_resolution,rollup_route,rollup_piece,rollup_piece\n\
full\tc12htry2\t't2'\tmax_samples 11520\tok\n\
full\tc12htry2\t't2'\tmax_samples 11519\tMetricSamples { cap: 11519 }\n\
cut\tc12band\t''\tok\t158\t1\t6\t3618ae8a47a76daa\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc12band\t''\tmax_samples 158\tok\n\
cut\tc12band\t''\tmax_samples 157\tMetricSamples { cap: 157 }\n\
cut\tc12band\t't2'\tok\t184\t1\t7\t4623a7d6ebab30db\trollup_lattice,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc12band\t't2'\tmax_samples 184\tok\n\
cut\tc12band\t't2'\tmax_samples 183\tMetricSamples { cap: 183 }\n\
cut\tc12hdrop\t''\tok\t10108\t3\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,rollup_piece\n\
cut\tc12hdrop\t''\tmax_samples 10108\tok\n\
cut\tc12hdrop\t''\tmax_samples 10107\tMetricSamples { cap: 10107 }\n\
cut\tc12hdrop\t't2'\tok\t11548\t3\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route,rollup_piece,rollup_piece\n\
cut\tc12hdrop\t't2'\tmax_samples 11548\tok\n\
cut\tc12hdrop\t't2'\tmax_samples 11547\tMetricSamples { cap: 11547 }\n\
cut\tc12htry2\t''\tok\t10080\t2\t1\t04f564512f285fe4\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate[declined: StatementTooLarge],series_resolution,rollup_route,rollup_piece,rollup_piece\n\
cut\tc12htry2\t''\tmax_samples 10080\tok\n\
cut\tc12htry2\t''\tmax_samples 10079\tMetricSamples { cap: 10079 }\n\
cut\tc12htry2\t't2'\tok\t11520\t2\t1\tce6c23a21b9a3e10\trollup_lattice,pushed_aggregate[declined: RangeFunction],series_resolution,rollup_route,pushed_aggregate[declined: StatementTooLarge],series_resolution,rollup_route,rollup_piece,rollup_piece\n\
cut\tc12htry2\t't2'\tmax_samples 11520\tok\n\
cut\tc12htry2\t't2'\tmax_samples 11519\tMetricSamples { cap: 11519 }\n\
";

/// T-Pcut-11's committed lines.
const PC_INSTANT_WANT: &str = "\
full\tc27\t''\tok\t3\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27\t't2'\tok\t3\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27or\t''\tok\t3\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27or\t't2'\tok\t3\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate\n\
full\tc27miss\t''\tok\t3\t1\t1\td649dc06c604ac8c\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
full\tc27miss\t't2'\tok\t3\t1\t1\tf41c105d39d7a251\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
full\tc27j\t''\tok\t3\t1\t1\td9c3702489b671de\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
full\tc27j\t't2'\tok\t3\t1\t1\t74da62ce6c2a69ce\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
full\tc27ee\t''\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
full\tc27ee\t't2'\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
cut\tc27\t''\tok\t3\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27\t't2'\tok\t3\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27or\t''\tok\t3\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27or\t't2'\tok\t3\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate\n\
cut\tc27miss\t''\tok\t3\t1\t1\t2a5affd699f06fab\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
cut\tc27miss\t't2'\tok\t3\t1\t1\t60dbb52803e6d4fa\tseries_resolution,rollup_route,pushed_aggregate,series_resolution,rollup_route\n\
cut\tc27j\t''\tok\t3\t1\t1\td9c3702489b671de\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc27j\t't2'\tok\t3\t1\t1\t74da62ce6c2a69ce\tseries_resolution,rollup_route,series_resolution,rollup_route,pushed_aggregate\n\
cut\tc27ee\t''\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
cut\tc27ee\t't2'\tok\t0\t0\t1\t0d1e9f7facc939cd\tseries_resolution,rollup_route\n\
";

/// **T-Pcut-1**: on both databases and tenants, every case answers main's
/// in-process answer, bit for bit, at the plan's charge and statement
/// count; the one-point tail c12p5tail answers at a cap of 2 and refuses
/// at 1.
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
// `regenerate_p3b_lines` on that build and never from the run under test.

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
    /// Its own test's values.
    Own,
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
    q: &'static str,
    p: MetricQueryParams,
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
        let o = &self.out;
        match self.budget {
            Some(_) => format!("{}\t{}", self.key(), o.status),
            None => format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
                self.key(),
                o.status,
                o.charge,
                o.statements,
                o.series,
                o.digest,
                o.stages,
                o.sent.join(",")
            ),
        }
    }
}

fn p3_key(db: &str, id: &str, cap: &str, org: &str, budget: Option<u64>) -> String {
    let b = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("{db}\t{id}\t{cap}\t'{org}'\t{b}")
}

/// The committed base lines, by key; each value the line's fields after
/// the key.
fn p3_golden() -> std::collections::BTreeMap<String, Vec<String>> {
    include_str!("golden/promql_compiler/p3b_answers.tsv")
        .lines()
        .filter(|l| !l.is_empty())
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (
                f[..5].join("\t"),
                f[5..].iter().map(|s| s.to_string()).collect(),
            )
        })
        .collect()
}

/// P3b's cases (plan-P3b §3, §4).
fn p3_cases(end: i64) -> Vec<P3Case> {
    use P3Cap::{Fixed, HistDrop, Len, NoOthers, One, Over, Under};
    use P3Want::{Default, Own, Same};
    let d = || cc_range(end, 48 * HOUR, 12 * MIN);
    let three = || cc_range(end, 72 * HOUR, 24 * MIN);
    let two_h = || cc_range(end, 2 * HOUR, MIN);
    let c = |id, q, p, cache, caps, budgets| P3Case {
        id,
        q,
        p,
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
        c("12", s12, d(), Warm, table(), Rule),
        c("12j", j12, d(), Warm, table(), Rule),
        c("14", s12, d(), Short, table(), P3Budgets::None),
        c(
            "13p",
            "sum by (p) (rate(wl_total[24m]))",
            three(),
            Warm,
            table(),
            P3Budgets::None,
        ),
        // T-P3b-2: P3b declines, as the base.
        c(
            "13b",
            "sum by (i) (rate(w_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "13w",
            "sum without (i) (rate(w_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "13q",
            "sum without (p) (rate(wl_total[24m]))",
            three(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "15",
            "sum(rate(w_total[24m]))",
            three(),
            Short,
            declined(),
            P3Budgets::None,
        ),
        c(
            "27",
            r#"sum(rate(m_total{job="x"}[3h]))"#,
            cc_instant(end),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "11",
            r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#,
            two_h(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "7b",
            r#"max by (job) (g{job="x"})"#,
            cc_instant(end),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        c(
            "12h",
            r#"sum(rate(m_total{job="x"}[12m])) + count(last_over_time(h[12m]))"#,
            d(),
            Warm,
            vec![(Len, Same), (NoOthers, Same)],
            P3Budgets::None,
        ),
        // T-P3b-12: §3.2's rows.
        c(
            "FH",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(h[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "HF",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "HH",
            "sum(rate(h[12m]) / rate(h[12m]))",
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "EF",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="x"}[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "FE",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="nope"}[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "EH",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(h[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "HE",
            r#"sum(rate(h[12m]) / rate(m_total{job="nope"}[12m]))"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "EE",
            r#"sum(rate(m_total{job="nope"}[12m]) / rate(n_total{job="nope"}[12m]))"#,
            d(),
            Warm,
            vec![(Fixed([4_000; 2]), Same)],
            P3Budgets::None,
        ),
        c(
            "FFg",
            r#"sum(rate(m_total{job="x"}[12m]) > rate(n_total{job="x"}[12m])) or vector(0)"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "FFw",
            j12,
            cc_range(end - 6 * HOUR, 24 * HOUR, 24 * MIN),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "Jon",
            r#"sum(rate(m_total{job="x"}[12m]) / on(i) rate(n_total{job="x"}[12m])) or vector(0)"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "FHs",
            r#"sum(rate(m_total{job="x"}[12m]) / rate(h[12m]))"#,
            d(),
            Short,
            matrix(),
            Rule,
        ),
        c(
            "HFs",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            d(),
            Short,
            matrix(),
            Rule,
        ),
        c("FFs", j12, d(), Short, matrix(), Rule),
        c("Sh", "sum(rate(h[12m]))", d(), Warm, matrix(), Rule),
        c(
            "Sor",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        c(
            "Sx",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) * 2 > 0"#,
            d(),
            Warm,
            matrix(),
            Rule,
        ),
        // T-P3b-18: beside a raw node, and beside a routed, listed selector.
        P3Case {
            node: Some("t_end > "),
            ..c(
                "Sraw",
                r#"sum by (i) (rate(m_total{job="x"}[12m])) + on(i) sum by (i) (irate(n_total{job="x"}[5m]))"#,
                d(),
                Warm,
                matrix(),
                Rule,
            )
        },
        c(
            "Sout",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) + on(i) sum by (i) (rate(n_total{job="x"}[1m]))"#,
            d(),
            Warm,
            declined(),
            P3Budgets::None,
        ),
        // T-P3b-14: the float side's fallback drops the histogram part.
        c(
            "HFd",
            r#"sum(rate(h[12m]) / rate(m_total{job="x"}[12m]))"#,
            d(),
            Warm,
            vec![(Len, Default), (HistDrop, Same)],
            P3Budgets::None,
        ),
        // T-P3b-15: the match error.
        c(
            "12e",
            r#"sum(rate(m_total{job="x"}[12m]) / on(job) rate(n_total{job="x"}[12m]))"#,
            d(),
            Warm,
            matrix(),
            Listed([&[359, 360, 391, 392], &[419, 420, 451, 452]]),
        ),
        // T-P3b-19: a listed node beside a lookup-backed one, the cap under
        // both nodes and over the listed node's fallback; the sibling alone.
        c(
            "Sib",
            r#"sum by (i) (rate(m_total{job="x"}[24m])) or sum(rate(w_total[24m]))"#,
            three(),
            Short,
            vec![(Under, Own)],
            Listed([&[9_091, 9_092], &[9_106, 9_107]]),
        ),
        c(
            "SibW",
            "sum(rate(w_total[24m]))",
            three(),
            Short,
            vec![(Under, Same), (Over, Default)],
            P3Budgets::None,
        ),
    ];
    // T-P3b-2b: list against lookup, on `late`.
    for (id, q) in [("late12", s12), ("late12j", j12)] {
        cases.push(at(
            P3Db::Late,
            c(id, q, d(), Warm, table(), P3Budgets::None),
        ));
    }
    // T-P3b-13: the levels stop 48 minutes before the end.
    for (id, q) in [
        ("lag12", s12),
        ("lag12j", j12),
        (
            "lag12or",
            r#"sum by (i) (rate(m_total{job="x"}[12m])) or vector(0)"#,
        ),
    ] {
        cases.push(at(
            P3Db::Lag,
            c(id, q, d(), Warm, matrix(), P3Budgets::None),
        ));
    }
    cases
}

/// `wl_total`: 300 series of `{job="wl", p="x…x<i>"}`, `p` 200 characters,
/// on C2's grid and in both tenants; returns the sample rows per tenant.
async fn p3_land_wl(f: &Fixture) -> [u64; 2] {
    let n = 6 * HOUR / CC_SCRAPE;
    let fp = cc_fp("wl_total", 0).replace(", 0)", ", s)");
    let labels =
        r#"concat('{"job":"wl","p":"', repeat('x', 197), leftPad(toString(s), 3, '0'), '"}')"#;
    let (from, hours) = cc_hours(f.lo + CC_SCRAPE, f.hi);
    for (t, org) in CC_TENANTS.iter().enumerate() {
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 2, 'wl_total', {fp}, \
                        toInt64({from}) + toInt64(h.number) * {HOUR} + 1000, {labels}, 0 \
                 FROM (SELECT number AS s FROM numbers(300)) AS w, numbers({hours}) AS h"
            ),
        )
        .await;
        exec(
            &f.shard1,
            &format!(
                "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                 {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, 'wl_total', {fp}, \
                        toInt64({}) + toInt64(n) * {CC_SCRAPE}, toFloat64(n * ({} + s % 3)) \
                 FROM (SELECT number AS s FROM numbers(300)) AS w, \
                      (SELECT number AS n FROM numbers(1, {n})) AS k",
                f.lo,
                t + 1
            ),
        )
        .await;
    }
    [300 * n as u64; 2]
}

/// `late`'s series `{i="z", job="x"}` of `m_total` and `n_total`, both
/// tenants, landed after the cache's pass.
async fn p3_land_late(f: &Fixture) {
    let n = 6 * HOUR / CC_SCRAPE;
    for (t, org) in CC_TENANTS.iter().enumerate() {
        for (name, val) in [
            ("m_total", ["toFloat64(n * 13)", "toFloat64(n * 17)"]),
            ("n_total", ["toFloat64(n * 19)", "toFloat64(n * 23)"]),
        ] {
            let labels = r#"{"i":"z","job":"x"}"#;
            exec(
                &f.shard1,
                &cc_register(org, name, 7, labels, 0, f.lo + CC_SCRAPE, f.hi),
            )
            .await;
            exec(
                &f.shard1,
                &format!(
                    "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
                     {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{name}', {}, \
                            toInt64({}) + toInt64(n) * {CC_SCRAPE}, {} \
                     FROM (SELECT number AS n FROM numbers(1, {n}))",
                    cc_fp(name, 7),
                    f.lo,
                    val[t]
                ),
            )
            .await;
        }
    }
}

/// One database and its readers.
struct P3Fx {
    f: Fixture,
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
    let readers = |f: Fixture, warm: Option<Arc<LabelCache>>, short: Option<Arc<LabelCache>>| async move {
        let slot = cc_slot(&f).await;
        let warm = match warm {
            Some(w) => w,
            None => cc_cache(&f, 16 * 24 * HOUR).await,
        };
        let short = match short {
            Some(s) => s,
            None => cc_cache_at(&f, HOUR, end + MIN).await,
        };
        P3Fx {
            f,
            slot,
            warm,
            short,
        }
    };
    // Main: C2's data and `wl_total`.
    let main = if need[0] {
        let main = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_main"), end).await;
        let rows = cc_land(&main).await;
        let wl = p3_land_wl(&main).await;
        cc_check_rows(&main, [rows[0] + wl[0], rows[1] + wl[1]]).await;
        cc_levels(&main).await;
        Some(readers(main, None, None).await)
    } else {
        None
    };
    // Late: `z` lands after the warm cache's pass, before the levels.
    let late = if need[1] {
        let late = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_late"), end).await;
        let rows = cc_land(&late).await;
        cc_check_rows(&late, rows).await;
        let late_warm = cc_cache(&late, 16 * 24 * HOUR).await;
        p3_land_late(&late).await;
        cc_levels(&late).await;
        let late_short = cc_cache_at(&late, HOUR, end + MIN).await;
        Some(readers(late, Some(late_warm), Some(late_short)).await)
    } else {
        None
    };
    // Lag: the 60 s level, and the 720 s level built from it, stop 48
    // minutes before the end.
    let lag = if need[2] {
        let lag = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p3b_lag"), end).await;
        let rows = cc_land(&lag).await;
        cc_check_rows(&lag, rows).await;
        build_level_to(&lag, end - 48 * MIN).await;
        for node in [&lag.shard1, &lag.shard2] {
            until_idle_on(node, &lag.db, 720).await;
        }
        for r in [60, 720] {
            exec(
                &lag.shard1b,
                &format!("SYSTEM SYNC REPLICA {}.metric_samples_{r}s", lag.db),
            )
            .await;
        }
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
    } else {
        None
    };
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

/// One run of `q` over `p` in `org` on `fx`, pushed, under the statement
/// cap `scap` and the sample cap `budget` when given; explained too when
/// `explain`.
#[allow(clippy::too_many_arguments)]
async fn p3_run(
    fx: &P3Fx,
    cache: &Arc<LabelCache>,
    q: &str,
    p: &MetricQueryParams,
    org: &str,
    scap: Option<u64>,
    budget: Option<u64>,
    explain: bool,
    end: i64,
) -> P3Out {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let f = &fx.f;
    let comment = format!(
        "{}_p3b_{}_{}",
        f.db,
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&f.db);
    if let Some(b) = budget {
        cfg.max_samples = b;
    }
    let engine = |comment: String| {
        let (cache, slot, db, cfg) = (
            Arc::clone(cache),
            Arc::clone(&fx.slot),
            f.db.clone(),
            cfg.clone(),
        );
        async move {
            let e = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment);
            match scap {
                Some(c) => e.with_statement_cap(c),
                None => e,
            }
        }
    };
    let expr = parse(q).expect("parses");
    let t = cc_tenant(org);
    let answered = engine(comment.clone())
        .await
        .query_with_facts(&t, &expr, p)
        .await;
    let mut out = P3Out::default();
    match &answered {
        Ok((r, ann, facts)) => {
            let (variant, series) = cc_series(r, p);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(q, 10, 10)
            );
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.series = series.len();
            out.digest = p3_hash(&text);
        }
        Err(e) => {
            let e = cc_epochs(&format!("{e:?}"), end);
            out.status = match e.find("MetricSamples") {
                Some(i) => e[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {}", p3_hash(&e)),
            };
            out.digest = "-".to_string();
        }
    }
    let sent = cc_sent(f, &comment).await;
    out.statements = sent.len();
    out.sent = sent
        .iter()
        .map(|(sql, settings)| {
            let kind = if sql.contains("FROM ids_") {
                'T'
            } else if sql.contains("t_end > ") {
                'L'
            } else {
                'R'
            };
            let shape = cc_shape(sql);
            format!("{kind}{}/{}", &shape[..12], p3_hash(settings))
        })
        .collect();
    out.sent.sort();
    out.stages = "-".to_string();
    if explain {
        let got = match engine(format!("{comment}_e"))
            .await
            .query_explained(&t, &expr, p)
            .await
        {
            Ok((_, _, e)) => Some(e),
            // A request that errors after its reads (the match error): its
            // stages from an explain-only run.
            Err(_) => engine(format!("{comment}_x"))
                .await
                .explain_only()
                .query_explain_only(&t, &expr, p, None, false)
                .await
                .ok()
                .map(|x| x.explain),
        };
        if let Some(e) = got {
            out.stages = e
                .stages
                .iter()
                .map(|s| {
                    if s.name == "pushed_aggregate" && s.sql.starts_with("declined: ") {
                        format!("pushed_aggregate[{}]", s.sql)
                    } else {
                        s.name.to_string()
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            out.explained = e
                .stages
                .iter()
                .map(|s| {
                    (
                        s.name.to_string(),
                        s.sql.clone(),
                        s.note.clone().unwrap_or_default(),
                    )
                })
                .collect();
        }
    }
    out
}

/// `case` on an explain-only engine under the statement cap `n`: its
/// `undetermined` entries and its statements.
async fn p3_explain_only(
    fx: &P3Fx,
    cache: &Arc<LabelCache>,
    case: &P3Case,
    org: &str,
    n: u64,
) -> (Vec<String>, Vec<String>) {
    let e = MetricsEngine::new(
        ChClient::new(shard1_config(&fx.f.db))
            .await
            .expect("connect"),
        Arc::clone(cache),
        engine_config(&fx.f.db),
    )
    .with_rollup_levels(Arc::clone(&fx.slot))
    .with_statement_cap(n)
    .explain_only();
    let got = e
        .query_explain_only(
            &cc_tenant(org),
            &parse(case.q).expect("parses"),
            &case.p,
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

/// The cap `cap` stands for in tenant `t`, from the explained runs at
/// `default` and at `len`.
fn p3_cap_of(case: &P3Case, cap: P3Cap, t: usize, default: &P3Out, len: Option<&P3Out>) -> u64 {
    // The one choice of which explained statements are the case's nodes:
    // a pushed node's statement, not a decline, holding `case.node` when
    // given; each as its escaped length.
    let nodes = |o: &P3Out| -> Vec<u64> {
        o.explained
            .iter()
            .filter(|(n, sql, _)| {
                (n == "pushed_aggregate" || n == "grouped_fetch")
                    && !sql.starts_with("declined")
                    && case.node.is_none_or(|holds| sql.contains(holds))
            })
            .map(|(_, sql, _)| p3_escaped(sql))
            .collect()
    };
    let node = |o: &P3Out| nodes(o).into_iter().max();
    let least = |o: &P3Out| {
        nodes(o)
            .into_iter()
            .min()
            .unwrap_or_else(|| panic!("{}: no node at default", case.id))
    };
    match cap {
        P3Cap::Under => least(default),
        P3Cap::Over => least(default) + 1,
        P3Cap::One => 1,
        P3Cap::Fixed(caps) => caps[t],
        P3Cap::Len => node(default).unwrap_or_else(|| panic!("{}: no node at default", case.id)),
        P3Cap::NoOthers => len
            .and_then(node)
            .unwrap_or_else(|| panic!("{}: no node at len", case.id)),
        // The longer first form of the two fallbacks: it drops the other
        // side's histogram part, and both keep their lists.
        P3Cap::HistDrop => len
            .and_then(|o| {
                o.explained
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
fn p3_rule(d: u64, m: Option<u64>) -> Vec<u64> {
    let mut b = vec![d, d.saturating_sub(1)];
    if let Some(m) = m.filter(|m| *m != d && *m >= 2) {
        b.extend([m, m - 1]);
    }
    b.retain(|b| *b > 0);
    b.sort_unstable();
    b.dedup();
    b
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
    let mut lines = Vec::new();
    let mut caps = Vec::new();
    for case in p3_cases(end).into_iter().filter(|c| chosen(c)) {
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
        for (t, org) in CC_TENANTS.iter().enumerate() {
            let run = |scap, budget, explain| {
                p3_run(fx, cache, case.q, &case.p, org, scap, budget, explain, end)
            };
            let default = run(None, None, true).await;
            let mut len_run: Option<P3Out> = None;
            let mut at: Vec<(P3Cap, u64, P3Out)> = Vec::new();
            for (cap, _) in &case.caps {
                let n = p3_cap_of(&case, *cap, t, &default, len_run.as_ref());
                // `Under` and `Over` are measured on the run, so their
                // lengths are no base figure.
                if matches!(cap, P3Cap::Len | P3Cap::NoOthers | P3Cap::HistDrop) {
                    caps.push(format!(
                        "{db}\t{}\t{}\t'{org}'\tbytes {n}",
                        case.id,
                        cap.label()
                    ));
                }
                let mut o = run(Some(n), None, true).await;
                if case.id == "12j" && *cap == P3Cap::Len {
                    o.explain_only = Some(p3_explain_only(fx, cache, &case, org, n).await);
                }
                if *cap == P3Cap::Len {
                    len_run = Some(o.clone());
                }
                at.push((*cap, n, o));
            }
            let budgets: Vec<u64> = match case.budgets {
                P3Budgets::None => Vec::new(),
                P3Budgets::Listed(b) => b[t].to_vec(),
                P3Budgets::Rule => match &golden {
                    Some(g) => {
                        let (d, m) = p3_base_charges(g, &case, org);
                        p3_rule(d, m)
                    }
                    None => p3_rule(
                        default.charge,
                        at.iter()
                            .find(|(c, _, _)| *c == P3Cap::Len)
                            .map(|(_, _, o)| o.charge),
                    ),
                },
            };
            for b in &budgets {
                let o = run(None, Some(*b), false).await;
                lines.push(P3Line {
                    db,
                    id: case.id,
                    cap: "default",
                    org,
                    budget: Some(*b),
                    out: o,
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
            for (cap, n, o) in at {
                for b in &budgets {
                    let o = run(Some(n), Some(*b), false).await;
                    lines.push(P3Line {
                        db,
                        id: case.id,
                        cap: cap.label(),
                        org,
                        budget: Some(*b),
                        out: o,
                    });
                }
                lines.push(P3Line {
                    db,
                    id: case.id,
                    cap: cap.label(),
                    org,
                    budget: None,
                    out: o,
                });
            }
        }
    }
    for fx in dbs.iter().flatten() {
        drop_database(&fx.f.bootstrap, &fx.f.db).await;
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
            P3Want::Own => continue,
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
        let n = if line.budget.is_some() {
            1
        } else if want == P3Want::Default {
            6
        } else {
            7
        };
        let base: Vec<&str> = base.iter().map(String::as_str).take(n).collect();
        if got[..n.min(got.len())] != base[..] {
            failures.push(format!(
                "{}:\n  got  {:?}\n  want {:?} (base {base_cap})",
                line.key(),
                &got[..n.min(got.len())],
                base
            ));
        }
    }
    // A cap read as `Default` is the base's node length. A cap kept at
    // `Same` only has to be over the node, and a lookup's or a raw read's
    // text varies by a few bytes with the clock, so its length is not
    // compared.
    let at_default = |id: &str, cap: &str| {
        cases.iter().any(|c| {
            c.id == id
                && c.caps
                    .iter()
                    .any(|(k, w)| k.label() == cap && *w == P3Want::Default)
        })
    };
    for cap in caps.iter().filter(|c| {
        let f: Vec<&str> = c.split('\t').collect();
        named(f[1], f[2]) && at_default(f[1], f[2])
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

/// The status of `id` at `cap` in `org` under the sample cap `b`.
fn p3_budget<'a>(lines: &'a [P3Line], id: &str, cap: &str, org: &str, b: u64) -> &'a str {
    &lines
        .iter()
        .find(|l| l.id == id && l.cap == cap && l.org == org && l.budget == Some(b))
        .unwrap_or_else(|| panic!("no record {id} {cap} '{org}' max_samples {b}"))
        .out
        .status
}

/// Whether an explained run declined a node for its text's length.
fn p3_too_large(o: &P3Out) -> bool {
    o.explained
        .iter()
        .any(|(_, sql, _)| sql == "declined: StatementTooLarge")
}

/// The pushed statements and notes of an explained run.
fn p3_pushed(o: &P3Out) -> Vec<(&str, &str)> {
    o.explained
        .iter()
        .filter(|(n, sql, _)| n == "pushed_aggregate" && !sql.starts_with("declined"))
        .map(|(_, sql, note)| (sql.as_str(), note.as_str()))
        .collect()
}

/// **T-P3b-1**: 12, 12j, 14 and 13p at `len`: the base's in-cap push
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
    for (id, holds, rows) in [
        (
            "12",
            "fingerprint IN (SELECT fp FROM ids_lhs)",
            ["ids_lhs (6 rows)", "ids_lhs (7 rows)"],
        ),
        (
            "14",
            "fingerprint IN (SELECT fp FROM ids_lhs)",
            ["ids_lhs (6 rows)", "ids_lhs (7 rows)"],
        ),
        (
            "12j",
            "fingerprint IN (SELECT fp FROM ids_lhs)",
            [
                "ids_lhs (6 rows), ids_rhs (6 rows)",
                "ids_lhs (7 rows), ids_rhs (7 rows)",
            ],
        ),
        (
            "13p",
            "(SELECT groupArray(fp) FROM ids_lhs) AS series_ids",
            ["ids_lhs (300 rows)"; 2],
        ),
    ] {
        if p3_left_out(id) {
            continue;
        }
        for (t, org) in CC_TENANTS.iter().enumerate() {
            let o = p3_line(lines, id, "len", org);
            let pushed = p3_pushed(o);
            let note = format!(
                "P3b: the series lists are sent beside the statement as external tables: {}",
                rows[t]
            );
            if o.stages.contains("declined") || pushed.len() != 1 {
                failures.push(format!("{id} '{org}': stages {}", o.stages));
            } else if !pushed[0].0.contains(holds) || pushed[0].1 != note {
                failures.push(format!("{id} '{org}': note {:?}", pushed[0].1));
            }
        }
    }
    // Explain-only, 12j at `len`.
    for org in CC_TENANTS.iter().filter(|_| !p3_left_out("12j")) {
        let o = p3_line(lines, "12j", "len", org);
        let (u, sent) = o.explain_only.as_ref().expect("12j's explain-only run");
        let nodes = u.iter().filter(|e| e.starts_with("node ")).count();
        let selectors = u.iter().filter(|e| e.starts_with("selector ")).count();
        let tabled = sent.iter().filter(|s| s.contains("FROM ids_lhs")).count();
        if nodes != 1 || selectors != 0 || tabled != 1 {
            failures.push(format!(
                "12j '{org}' explain-only: undetermined {u:?}, {tabled} table statements"
            ));
        }
    }
    assert!(failures.is_empty(), "T-P3b-1:\n{}", failures.join("\n"));
}

/// **T-P3b-2**: the same cases at cap 1, the lookup-backed, instant, raw
/// and shape-B cases at `len`, and 12h at its node's no-others length keep
/// the base's decline, charges and answers.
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
    for (id, cap) in [
        ("12", "one"),
        ("12j", "one"),
        ("14", "one"),
        ("13p", "one"),
        ("13b", "len"),
        ("13w", "len"),
        ("13q", "len"),
        ("15", "len"),
        ("27", "len"),
        ("11", "len"),
        ("7b", "len"),
        ("12h", "noothers"),
    ] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let o = p3_line(lines, id, cap, org);
            if !p3_too_large(o) || o.sent.iter().any(|s| s.starts_with('T')) {
                failures.push(format!("{id} {cap} '{org}': {}", o.stages));
            }
        }
    }
    assert!(failures.is_empty(), "T-P3b-2:\n{}", failures.join("\n"));
}

/// **T-P3b-2b**: on `late`, a list answers without the series landed after
/// the cache's pass and a lookup with it: at `len` the table push is the
/// base's in-cap list; at cap 1 the base's lookup.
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
    for id in ["late12", "late12j"] {
        if p3_left_out(id) {
            continue;
        }
        for org in CC_TENANTS {
            let (len, one) = (
                p3_line(lines, id, "len", org),
                p3_line(lines, id, "one", org),
            );
            if len.digest == one.digest || !p3_too_large(one) {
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
/// refused at 181 and answered at 182; 12j `t2` at 31 and 32.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_3_a_table_push_is_charged_as_the_in_cap_push() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    let got = [
        p3_budget(lines, "12", "len", "", 181),
        p3_budget(lines, "12", "len", "", 182),
        p3_budget(lines, "12j", "len", "t2", 31),
        p3_budget(lines, "12j", "len", "t2", 32),
    ];
    assert_eq!(
        got,
        [
            "MetricSamples { cap: 181 }",
            "ok",
            "MetricSamples { cap: 31 }",
            "ok"
        ],
        "T-P3b-3"
    );
}

/// **T-P3b-12**: §3.2's rows at `len` are the base's in-cap push in both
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
        let o = p3_line(lines, "EE", "fixed", org);
        let stages = "pushed_aggregate[declined: NoSeriesListed],rollup_piece,rollup_piece";
        if (o.charge, o.statements) != (0, 2) || !o.stages.contains(stages) || o.series != 0 {
            failures.push(format!(
                "EE '{org}': {}/{} {}",
                o.charge, o.statements, o.stages
            ));
        }
    }
    assert!(failures.is_empty(), "T-P3b-12:\n{}", failures.join("\n"));
}

/// **T-P3b-13**: with the levels 48 minutes behind, the table pushes
/// answer as the base's in-cap pushes: no point after the built point,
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
            let o = p3_line(lines, id, "len", org);
            assert!(
                o.sent.iter().any(|s| s.starts_with('T')),
                "T-P3b-13: {id} '{org}' sent no table statement: {:?}",
                o.sent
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
        let o = p3_line(lines, "HFd", "histdrop", org);
        assert!(
            p3_too_large(o) && !o.sent.iter().any(|s| s.starts_with('T')),
            "T-P3b-14 '{org}': {} {:?}",
            o.stages,
            o.sent
        );
        // Both fallbacks keep their lists: no routed read by a lookup.
        let lookups = o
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
        let o = p3_line(lines, "12e", "len", org);
        if o.statements != 3 || !o.status.starts_with("err ") {
            failures.push(format!("12e '{org}': {} {}", o.status, o.statements));
        }
        for b in &band[..3] {
            let s = p3_budget(lines, "12e", "len", org, *b);
            if s != format!("MetricSamples {{ cap: {b} }}") {
                failures.push(format!("12e '{org}' at {b}: {s}"));
            }
        }
        if p3_budget(lines, "12e", "len", org, band[3]) != o.status {
            failures.push(format!("12e '{org}' at {}: not the match error", band[3]));
        }
    }
    assert!(failures.is_empty(), "T-P3b-15:\n{}", failures.join("\n"));
}

/// **T-P3b-18**: beside a raw node the level node is pushed with its table
/// and the raw node's statement and settings are the base's; beside a
/// routed, listed selector it keeps the base's route.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_18_a_node_beside_another_selector() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(&[("Sraw", &["len"]), ("Sout", &["len"])], "T-P3b-18");
    let golden = p3_golden();
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let o = p3_line(lines, "Sraw", "len", org);
        let base = golden
            .get(&p3_key("c2", "Sraw", "default", org, None))
            .and_then(|f| f.get(6))
            .cloned()
            .unwrap_or_default();
        let raw = |sent: &mut dyn Iterator<Item = String>| {
            sent.filter(|s| s.starts_with('R')).collect::<Vec<_>>()
        };
        let got_raw = raw(&mut o.sent.iter().cloned());
        let base_raw = raw(&mut base.split(',').map(str::to_string));
        if got_raw != base_raw || got_raw.len() != 1 || !o.sent.iter().any(|s| s.starts_with('T')) {
            failures.push(format!("Sraw '{org}': {:?}, base {base}", o.sent));
        }
    }
    assert!(failures.is_empty(), "T-P3b-18:\n{}", failures.join("\n"));
}

/// **T-P3b-19**: a listed node beside a lookup-backed one, the cap under
/// both and over the listed node's fallback: the listed node is its in-cap
/// push and the sibling keeps its decline (9,092 / 9,107 charged, three
/// statements); refused one below; the sibling alone is the base's.
#[tokio::test(flavor = "multi_thread")]
async fn t_p3b_19_each_node_takes_its_own_route() {
    if skipping() {
        return;
    }
    let (lines, _) = p3_subject().await;
    p3_check(&[("Sib", &[]), ("SibW", &["under", "over"])], "T-P3b-19");
    let golden = p3_golden();
    let mut failures = Vec::new();
    for (org, charge) in [("", 9_092u64), ("t2", 9_107)] {
        let o = p3_line(lines, "Sib", "under", org);
        let base = golden
            .get(&p3_key("c2", "Sib", "under", org, None))
            .cloned()
            .unwrap_or_default();
        let base_sent: Vec<&str> = base
            .get(6)
            .map(|s| s.split(',').collect())
            .unwrap_or_default();
        let pushed = p3_pushed(o);
        let declines = o
            .stages
            .matches("pushed_aggregate[declined: StatementTooLarge]")
            .count();
        let pieces = o.stages.matches("rollup_piece").count();
        let tabled = pushed.len() == 1 && pushed[0].1.starts_with("P3b: the series lists");
        let others: Vec<&String> = o.sent.iter().filter(|s| !s.starts_with('T')).collect();
        let kept = others.iter().all(|s| base_sent.contains(&s.as_str()));
        if (o.status.as_str(), o.charge, o.statements) != ("ok", charge, 3)
            || base.get(4).map(String::as_str) != Some(o.digest.as_str())
            || declines != 1
            || pieces != 1
            || !tabled
            || others.len() != 2
            || !kept
        {
            failures.push(format!(
                "Sib '{org}': {} {}/{} {} stages {} sent {:?}, base {base:?}",
                o.status, o.charge, o.statements, o.digest, o.stages, o.sent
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
/// over 1 h at 60 s is one pushed statement charging 62 in both tenants,
/// refused at `max_samples` 61 and answered at 62.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4e_8_the_default_engine_pushes() {
    if skipping() {
        return;
    }
    let end = cc_anchor(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
    )
    .await;
    let f = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p4e"), end).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    cc_levels(&f).await;
    let slot = cc_slot(&f).await;
    let cache = cc_cache(&f, 16 * 24 * HOUR).await;
    let expr = parse(r#"sum(rate(m_total{job="x"}[5m]))"#).expect("parses");
    let p = cc_range(end, HOUR, MIN);
    let mut failures = Vec::new();
    for org in CC_TENANTS {
        let t = cc_tenant(org);
        for (cap, answers) in [(None, true), (Some(61u64), false), (Some(62), true)] {
            let mut cfg = engine_config(&f.db);
            if let Some(c) = cap {
                cfg.max_samples = c;
            }
            let e = MetricsEngine::new(
                ChClient::new(shard1_config(&f.db)).await.expect("connect"),
                Arc::clone(&cache),
                cfg,
            )
            .with_rollup_levels(Arc::clone(&slot));
            let got = e.query_explained(&t, &expr, &p).await;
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
                    if !format!("{e:?}").contains("MetricSamples { cap: 61 }") {
                        failures.push(format!("'{org}' {cap:?}: {e:?}"));
                    }
                }
                _ => failures.push(format!("'{org}' {cap:?}: {:?}", got.as_ref().err())),
            }
        }
        let (_, _, facts) = MetricsEngine::new(
            ChClient::new(shard1_config(&f.db)).await.expect("connect"),
            Arc::clone(&cache),
            engine_config(&f.db),
        )
        .with_rollup_levels(Arc::clone(&slot))
        .query_with_facts(&t, &expr, &p)
        .await
        .expect("the default answers");
        if facts.charged_samples != 62 {
            failures.push(format!("'{org}': charge {}", facts.charged_samples));
        }
    }
    drop_database(&f.bootstrap, &f.db).await;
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
    let end = cc_anchor(
        &ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
    )
    .await;
    let f = cc_database(&pulsus_testkit::test_db("pulsus_read_it_t8c"), end).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    cc_levels(&f).await;
    let slot = cc_slot(&f).await;
    let cache = cc_cache(&f, 16 * 24 * HOUR).await;
    let expr =
        parse(r#"sum(rate(m_total{job="x"}[5m]) / rate(n_total{job="x"}[5m]))"#).expect("parses");
    let p = cc_range(end, 2 * HOUR, MIN);
    let engine = |cap: Option<u64>, budget: Option<u64>| {
        let (cache, slot, db) = (Arc::clone(&cache), Arc::clone(&slot), f.db.clone());
        async move {
            let mut cfg = engine_config(&db);
            if let Some(b) = budget {
                cfg.max_samples = b;
            }
            let e = MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot);
            match cap {
                Some(c) => e.with_statement_cap(c),
                None => e,
            }
        }
    };
    let mut failures = Vec::new();
    for (org, charge, sent, answered) in T8C_WANT {
        let t = cc_tenant(org);
        let (base, _, base_facts) = engine(None, None)
            .await
            .query_with_facts(&t, &expr, &p)
            .await
            .expect("the default cap answers");
        let want = cc_series(&base, &p);
        if base_facts.charged_samples != 122 {
            failures.push(format!(
                "'{org}' default cap: charge {}",
                base_facts.charged_samples
            ));
        }
        let (r, _, facts) = engine(Some(T8C_CAP), None)
            .await
            .query_with_facts(&t, &expr, &p)
            .await
            .expect("the cap answers");
        if cc_series(&r, &p) != want {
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
            .query_explained(&t, &expr, &p)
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
            .query_with_facts(&t, &expr, &p)
            .await;
        match (&budget, answered) {
            (Ok((r, _, _)), true) if cc_series(r, &p) == want => {}
            (Err(e), false) if format!("{e:?}").contains("MetricSamples { cap: 122 }") => {}
            _ => failures.push(format!(
                "'{org}' cap, max_samples {T8C_BUDGET}: {:?}, want answered {answered}",
                budget.as_ref().err()
            )),
        }
    }
    drop_database(&f.bootstrap, &f.db).await;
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
    q: &'static str,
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
    /// names a lookup statement.
    resolution: Vec<String>,
    rows: u64,
    bytes: u64,
}

const P4_RANGE_MIN: i64 = 345;

/// P4c's cases (plan-P4c §3.1, §3.3, §3.5).
fn p4_cases() -> Vec<P4Case> {
    use P4Cache::{Over, Warm};
    use P4Db::{Lag, Wide};
    let c = |id, q, db, cache, instant, budgets| P4Case {
        id,
        q,
        db,
        cache,
        instant,
        budgets,
    };
    vec![
        c("jw", P4_JW, Wide, Warm, false, &[348, 347]),
        c(
            "jwb",
            "sum by (k1) (rate(w904_total[5m]) / rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c(
            "jwm",
            "sum(rate(w904_total[5m]) / on(instance) rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c(
            "jwgt",
            "sum(rate(w904_total[5m]) > rate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c("jwor", P4_JWOR, Wide, Warm, false, &[]),
        c(
            "jwh",
            "sum(rate(w904_total[5m]) / rate(h[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c(
            "jwhs",
            "sum(rate(w904_total[5m]) / rate(w904_total[5m])) + count(last_over_time(h[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c(
            "jwmix",
            "sum(rate(w904_total[5m]) / irate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c("jll", P4_JLL, Wide, Warm, false, &[348, 347]),
        c("jlk", P4_JLL, Wide, Over(10), false, &[]),
        c("jkk", P4_JLL, Wide, Over(1), false, &[]),
        c(
            "jlr",
            "sum(rate(w904_total[3h]) / irate(w904_total[5m]))",
            Wide,
            Warm,
            false,
            &[],
        ),
        c("jw", P4_JW, Lag, Warm, false, &[300, 299]),
        c("jwor", P4_JWOR, Lag, Warm, false, &[300, 299]),
        c("ilk", P4_JLL, Lag, Over(4), true, &[]),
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
    let f = cc_database(db, end).await;
    let c2 = cc_land(&f).await;
    let wide = cc_land_wide(&f).await;
    cc_check_rows(&f, [c2[0] + wide[0], c2[1] + wide[1]]).await;
    // The raw samples merged into one part a partition, so a raw read's
    // `read_rows` is the same whenever the fixture is built (T-P4c-9).
    for node in [&f.shard1, &f.shard2] {
        exec(
            node,
            &format!("OPTIMIZE TABLE {}.metric_samples FINAL", f.db),
        )
        .await;
    }
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples", f.db),
    )
    .await;
    f
}

/// The 60 s and 720 s levels of `f` merged into one part a partition on
/// both shards, and shard 1's second replica caught up. A level is built an
/// hour a statement and merged in the background, and the part layout moves
/// a read's rows: with the anchor across midnight, merging the levels moved
/// jwmix's `t2` read from 3,485,217 to 3,469,859 rows. Merged here, so
/// T-P4c-9's rows do not depend on how far the background merges got.
async fn p4_merge_levels(f: &Fixture) {
    for r in [60, 720] {
        for node in [&f.shard1, &f.shard2] {
            exec(
                node,
                &format!("OPTIMIZE TABLE {}.metric_samples_{r}s FINAL", f.db),
            )
            .await;
        }
        exec(
            &f.shard1b,
            &format!("SYSTEM SYNC REPLICA {}.metric_samples_{r}s", f.db),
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
    let wide = p4_land(&pulsus_testkit::test_db("pulsus_read_it_p4c_wide"), end).await;
    cc_levels(&wide).await;
    p4_merge_levels(&wide).await;
    let lag = p4_land(&pulsus_testkit::test_db("pulsus_read_it_p4c_lag"), end).await;
    build_level_to(&lag, end - 48 * MIN).await;
    for node in [&lag.shard1, &lag.shard2] {
        until_idle_on(node, &lag.db, 720).await;
    }
    exec(
        &lag.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_720s", lag.db),
    )
    .await;
    p4_merge_levels(&lag).await;
    assert_eq!(pc_newest_run(&wide, 60).await, [end; 2], "wide 60 s");
    assert_eq!(
        pc_newest_run(&lag, 60).await,
        [end - 48 * MIN; 2],
        "lag 60 s built to 48 minutes before the end"
    );
    P4Dbs { end, wide, lag }
}

/// The request's `read_rows` and `read_bytes`, summed over its statements.
async fn p4_reads(f: &Fixture, comment: &str) -> (u64, u64) {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Reads {
        rows: u64,
        bytes: u64,
    }
    let sql = format!(
        "SELECT toUInt64(sum(read_rows)) AS rows, toUInt64(sum(read_bytes)) AS bytes \
         FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}'"
    );
    let mut stream = f
        .shard1
        .query_stream::<Reads>(&sql, &QuerySettings::new())
        .await
        .expect("query_log");
    let r = stream.next().await.expect("one row").expect("decode");
    (r.rows, r.bytes)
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
    let f = if lag { &dbs.lag } else { &dbs.wide };
    let slot = &slots[lag as usize];
    let cache = &caches[&(
        lag,
        match case.cache {
            P4Cache::Warm => None,
            P4Cache::Over(h) => Some(h),
        },
    )];
    let comment = format!(
        "{}_p4c_{}_{}_{}",
        f.db,
        case.id,
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let mut cfg = engine_config(&f.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = f.db.clone();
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
    let expr = parse(case.q).expect("parses");
    let t = cc_tenant(org);
    let p = if case.instant {
        cc_instant(dbs.end)
    } else {
        cc_range(dbs.end, P4_RANGE_MIN * MIN, MIN)
    };
    let answered = engine(comment.clone())
        .await
        .query_with_facts(&t, &expr, &p)
        .await;
    let mut out = P4Out::default();
    match &answered {
        Ok((r, ann, facts)) => {
            use sha2::Digest;
            let (variant, series) = cc_series(r, &p);
            let text = format!(
                "{variant}\n{}\n{:?}",
                series.join("\n"),
                ann.as_strings(case.q, 10, 10)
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
        Err(e) => {
            let e = format!("{e:?}");
            out.status = match e.find("MetricSamples") {
                Some(i) => e[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {e}"),
            };
            out.digest = "-".to_string();
        }
    }
    let sent = cc_sent(f, &comment).await;
    out.statements = sent.len();
    out.settings = sent.iter().map(|(_, s)| s.clone()).collect();
    out.lag = out
        .settings
        .iter()
        .map(|s| {
            s.split(',')
                .find_map(|kv| kv.strip_prefix("max_replica_delay_for_distributed_queries="))
                .unwrap_or("-")
                .to_string()
        })
        .collect();
    out.lag.sort();
    (out.rows, out.bytes) = p4_reads(f, &comment).await;
    if budget.is_none() {
        let (_, _, e) = engine(format!("{comment}_e"))
            .await
            .query_explained(&t, &expr, &p)
            .await
            .expect("the explained run answers");
        out.stages = e
            .stages
            .iter()
            .map(|s| {
                if s.name == "pushed_aggregate" && s.sql.starts_with("declined: ") {
                    format!("pushed_aggregate[{}]", s.sql)
                } else {
                    s.name.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        out.resolution = e
            .stages
            .iter()
            .filter(|s| s.name == "series_resolution")
            .map(|s| {
                let text = format!("{} {}", s.sql, s.note.clone().unwrap_or_default());
                match text.find("label cache: ") {
                    Some(i) => format!("cache {}", text[i + 13..].split(' ').next().unwrap_or("")),
                    None if text.contains("SELECT") => "lookup".to_string(),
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
    let b = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("{which}\t{id}\t'{org}'\t{b}")
}

/// One record line: the key, then the run's fields.
fn p4_line(key: &str, o: &P4Out) -> String {
    format!(
        "{key}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        o.status,
        o.charge,
        o.statements,
        o.series,
        o.digest,
        o.stages,
        o.lag.join(","),
        o.resolution.join(","),
        o.rows,
        o.bytes
    )
}

/// Every case's runs, keyed by [`p4_key`].
async fn p4_record() -> std::collections::BTreeMap<String, P4Out> {
    let dbs = p4_databases().await;
    let slots = [cc_slot(&dbs.wide).await, cc_slot(&dbs.lag).await];
    let mut caches = std::collections::HashMap::new();
    for case in p4_cases() {
        let lag = case.db == P4Db::Lag;
        let f = if lag { &dbs.lag } else { &dbs.wide };
        let key = match case.cache {
            P4Cache::Warm => (lag, None),
            P4Cache::Over(h) => (lag, Some(h)),
        };
        if let std::collections::hash_map::Entry::Vacant(slot) = caches.entry(key) {
            slot.insert(match key.1 {
                None => cc_cache(f, 16 * 24 * HOUR).await,
                Some(h) => cc_cache_at(f, h * HOUR, dbs.end + MIN).await,
            });
        }
    }
    let mut out = std::collections::BTreeMap::new();
    for case in p4_cases() {
        for org in CC_TENANTS {
            let o = p4_run(&dbs, &caches, &slots, &case, org, None).await;
            out.insert(p4_key(case.db, case.id, org, None), o);
            for b in case.budgets {
                let o = p4_run(&dbs, &caches, &slots, &case, org, Some(*b)).await;
                out.insert(p4_key(case.db, case.id, org, Some(*b)), o);
            }
        }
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
        .map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            (
                f[..4].join("\t"),
                f[4..].iter().map(|s| s.to_string()).collect(),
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
    let g = p4_golden();
    let line = g
        .get(key)
        .unwrap_or_else(|| panic!("p4c_answers.tsv holds no line {key}"));
    let i = P4_FIELDS.iter().position(|f| *f == field).expect("a field");
    line[i].clone()
}

/// The answer, as main's committed line: status, series and digest.
fn p4_answer_is_mains(key: &str, o: &P4Out, failures: &mut Vec<String>) {
    for (field, have) in [
        ("status", o.status.clone()),
        ("series", o.series.to_string()),
        ("digest", o.digest.clone()),
    ] {
        let want = p4_main(key, field);
        if have != want {
            failures.push(format!("{key}: {field} {have}, main's {want}"));
        }
    }
}

/// The run's route as main's committed line: charge, statements, stages
/// and lag settings.
fn p4_route_is_mains(key: &str, o: &P4Out, failures: &mut Vec<String>) {
    for (field, have) in [
        ("charge", o.charge.to_string()),
        ("statements", o.statements.to_string()),
        ("stages", o.stages.clone()),
        ("lag", o.lag.join(",")),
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
            let o = p4_get(rec, &key);
            p4_answer_is_mains(&key, o, &mut failures);
            if (o.charge, o.statements) != (charge, 1) {
                failures.push(format!(
                    "{key}: charge {} in {} statements, want {charge} in 1",
                    o.charge, o.statements
                ));
            }
            let pushed = o.stages.split(',').any(|s| s == "pushed_aggregate");
            if o.stages.contains("SplitListedMembers") || !pushed {
                failures.push(format!("{key}: stages {}", o.stages));
            }
            for want in [
                "max_replica_delay_for_distributed_queries=5",
                "distributed_product_mode=local",
                "join_algorithm=hash",
            ] {
                if !o.settings.iter().all(|s| s.split(',').any(|kv| kv == want)) {
                    failures.push(format!("{key}: {want} missing from {:?}", o.settings));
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
            for (b, want) in [(348, "ok"), (347, "MetricSamples { cap: 347 }")] {
                let key = p4_key(P4Db::Wide, id, org, Some(b));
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
            for (b, want) in [(300, "ok"), (299, "MetricSamples { cap: 299 }")] {
                let key = p4_key(P4Db::Lag, id, org, Some(b));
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
        let o = p4_get(rec, &key);
        p4_answer_is_mains(&key, o, &mut failures);
        p4_route_is_mains(&key, o, &mut failures);
        if !o
            .stages
            .contains("pushed_aggregate[declined: SplitListedMembers]")
            || (o.charge, o.statements) != (2_840_000, 2)
        {
            failures.push(format!(
                "{key}: {} in {} statements, stages {}",
                o.charge, o.statements, o.stages
            ));
        }
        let rows: u64 = p4_main(&key, "rows").parse().expect("rows");
        let bytes: u64 = p4_main(&key, "bytes").parse().expect("bytes");
        if o.rows.abs_diff(rows) > 8_640 || o.bytes.abs_diff(bytes) > bytes / 100 {
            failures.push(format!(
                "{key}: read {} rows, {} bytes; main {rows}, {bytes}",
                o.rows, o.bytes
            ));
        }
    }
    p4_report("T-P4c-9", failures);
}

/// **T-P4c-11**: native histograms in the join. jwh declines
/// `HistogramSamples` and reads its fallbacks; jwhs's kept join is removed
/// and its sides read again raw. §3.3's charges and statement counts,
/// main's answers.
#[tokio::test(flavor = "multi_thread")]
async fn t_p4c_11_a_histogram_takes_todays_continuation() {
    if skipping() {
        return;
    }
    let rec = p4_subject().await;
    let mut failures = Vec::new();
    for (id, charge, statements) in [("jwh", 1_421_422, 3), ("jwhs", 2_841_422, 4)] {
        for org in CC_TENANTS {
            let key = p4_key(P4Db::Wide, id, org, None);
            let o = p4_get(rec, &key);
            p4_answer_is_mains(&key, o, &mut failures);
            if (o.charge, o.statements) != (charge, statements) {
                failures.push(format!(
                    "{key}: {} in {} statements, want {charge} in {statements}",
                    o.charge, o.statements
                ));
            }
            let hist = o
                .stages
                .contains("pushed_aggregate[declined: HistogramSamples]");
            if hist != (id == "jwh") || o.stages.contains("SplitListedMembers") {
                failures.push(format!("{key}: stages {}", o.stages));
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
        let o = p4_get(rec, &key);
        let mut res = o.resolution.clone();
        res.sort();
        if res != ["cache 4000", "lookup"] {
            failures.push(format!("{key}: series resolutions {:?}", o.resolution));
        }
        p4_answer_is_mains(&key, o, &mut failures);
        p4_route_is_mains(&key, o, &mut failures);
        if !o
            .stages
            .contains("pushed_aggregate[declined: SplitListedMembers]")
            || (o.charge, o.statements) != (1_816_000, 2)
        {
            failures.push(format!(
                "{key}: {} in {} statements, stages {}",
                o.charge, o.statements, o.stages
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
            let o = p4_get(rec, &key);
            p4_answer_is_mains(&key, o, &mut failures);
            if o.lag.join(",") != lag {
                failures.push(format!("{key}: lag settings {:?}, want {lag}", o.lag));
            }
            if id == "jll" {
                if (o.charge, o.statements) != (348, 1) {
                    failures.push(format!(
                        "{key}: {} in {} statements, want 348 in 1",
                        o.charge, o.statements
                    ));
                }
            } else {
                p4_route_is_mains(&key, o, &mut failures);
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
    for (key, o) in p4_subject().await {
        println!("P4C\t{}", p4_line(key, o));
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
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    format!("{:04}-{:02}-{:02}", if m <= 2 { y + 1 } else { y }, m, d)
}

/// `text` with each epoch-ms number in [A − 100 d, A + 1 d] written
/// `{A±n}` (n its exact offset) and each quoted date `{D±k}` (k days from
/// A's UTC date); nothing else changed.
fn cc_text(text: &str, a: i64) -> String {
    let day0 = a.div_euclid(DAY);
    let dates: std::collections::HashMap<String, i64> = (-110..=2)
        .map(|k| (format!("'{}'", cc_date(day0 + k)), k))
        .collect();
    let b = text.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\''
            && i + 12 <= b.len()
            && let Some(k) = dates.get(&text[i..i + 12])
        {
            out.push_str(&format!("'{{D{k:+}}}'"));
            i += 12;
            continue;
        }
        if b[i].is_ascii_digit()
            && !(i > 0 && (b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            let mut j = i;
            while j < b.len() && b[j].is_ascii_digit() {
                j += 1;
            }
            let digits = &text[i..j];
            match digits.parse::<i64>() {
                Ok(v) if (a - 100 * DAY..=a + DAY).contains(&v) => {
                    out.push_str(&format!("{{A{:+}}}", v - a));
                }
                _ => out.push_str(digits),
            }
            i = j;
            continue;
        }
        let c = text[i..].chars().next().expect("a char");
        out.push(c);
        i += c.len_utf8();
    }
    out
}

/// `text`'s `{A±n}` and `{D±k}` tokens rendered from `a`.
fn cc_render(text: &str, a: i64) -> String {
    let day0 = a.div_euclid(DAY);
    let mut out = String::new();
    let mut rest = text;
    while let Some(i) = rest.find('{') {
        out.push_str(&rest[..i]);
        let tail = &rest[i..];
        let close = tail.find('}');
        let token = close.map(|c| &tail[1..c]);
        match token {
            Some(t) if t.starts_with('A') && t[1..].parse::<i64>().is_ok() => {
                out.push_str(&(a + t[1..].parse::<i64>().expect("n")).to_string());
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
    q: &'static str,
    p: MetricQueryParams,
    short: bool,
    /// The sample caps it also runs at.
    budgets: &'static [u64],
    /// `cache_max_series` for this case, when not the engine's.
    max_series: Option<u64>,
}

/// plan-P4a-2 §A's cases (7br for T-P4a-13 only).
fn p4a_cases(a: i64) -> Vec<P4aCase> {
    let c = |id, q, p, short, budgets| P4aCase {
        id,
        q,
        p,
        short,
        budgets,
        max_series: None,
    };
    let i = || cc_instant(a);
    let r2h = || cc_range(a, 2 * HOUR, MIN);
    let g7 = r#"max by (i) (g{job="x"})"#;
    let g7b = r#"max by (job) (g{job="x"})"#;
    let g7cb = r#"max by (i) (g{job="x"}) + on(i) m_total{job="x"}"#;
    let g6m = r#"max by (i) ({__name__=~"g|edge",job="x"})"#;
    let g6d = r#"max by (instance) ({job="x",instance=~".+"})"#;
    vec![
        c("6", r#"count({job="x"})"#, i(), false, &[]),
        c("7", g7, i(), false, &[3, 4, 79, 80]),
        c("7b", g7b, i(), false, &[]),
        c("7c", r#"count by (i) (g{job="x"})"#, i(), false, &[]),
        c("7g", r#"group by (i) (g{job="x"})"#, i(), false, &[]),
        c("7n", r#"min by (i) (g{job="x"})"#, i(), false, &[]),
        c("7r", g7, r2h(), false, &[483, 484, 1_999, 2_000]),
        c("7f", g7, cc_range(a, HOUR, 5_000), false, &[]),
        c("6m", g6m, i(), false, &[]),
        c("6d", g6d, i(), false, &[3, 4, 79, 80]),
        c("6dr", g6d, r2h(), false, &[]),
        c("7o", g7b, cc_instant(a - 2 * HOUR), true, &[0, 1, 79, 80]),
        c("7io", g7, cc_instant(a - 2 * HOUR), true, &[3, 4, 79, 80]),
        c("7rt", g7, cc_range(a + HOUR, 2 * HOUR, MIN), false, &[]),
        c(
            "7cb",
            g7cb,
            i(),
            false,
            &[123, 124, 143, 144, 199, 200, 219, 220],
        ),
        c("7cbr", g7cb, r2h(), false, &[]),
        c(
            "6mcb",
            r#"max by (i) ({__name__=~"g|edge",job="x"}) + on(i) m_total{job="x"}"#,
            i(),
            false,
            &[],
        ),
        c(
            "7nest",
            r#"count(max by (i) (g{job="x"}))"#,
            i(),
            false,
            &[],
        ),
        c(
            "7bnest",
            r#"count(max by (job) (g{job="x"}))"#,
            i(),
            false,
            &[],
        ),
        c("7br", g7b, r2h(), false, &[]),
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
}

/// One run of `case` in `org` on `f`, under the sample cap `budget` when
/// given; without one, also its explained run.
#[allow(clippy::too_many_arguments)]
async fn p4a_run(
    f: &Fixture,
    a: i64,
    warm: &Arc<LabelCache>,
    short: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &P4aCase,
    org: &str,
    budget: Option<u64>,
) -> P4aOut {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let comment = format!(
        "{}_p4a_{}_{}_{}",
        f.db,
        case.id,
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    );
    let cache = if case.short { short } else { warm };
    let mut cfg = engine_config(&f.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    if let Some(m) = case.max_series {
        cfg.cache_max_series = m;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = f.db.clone();
        let cfg = cfg.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
            .with_now_ms(a + MIN)
        }
    };
    let expr = parse(case.q).expect("parses");
    let t = cc_tenant(org);
    let mut out = P4aOut::default();
    match engine(comment.clone())
        .await
        .query_with_facts(&t, &expr, &case.p)
        .await
    {
        Ok((r, ann, facts)) => {
            let (variant, series) = cc_series(&r, &case.p);
            out.status = "ok".to_string();
            out.charge = facts.charged_samples;
            out.answer = format!(
                "{variant}\n{:?}\n{}",
                ann.as_strings(case.q, 10, 10),
                series.join("\n")
            );
        }
        Err(e) => {
            let e = format!("{e:?}");
            out.status = match e.find("MetricSamples") {
                Some(i) => e[i..].split(')').next().unwrap_or("").to_string(),
                None => format!("err {e}"),
            };
        }
    }
    // Every run's statements, capped or not, with their settings.
    out.sent = cc_sent(f, &comment)
        .await
        .into_iter()
        .map(|(q, s)| format!("{q}\t{s}"))
        .collect();
    out.sent.sort();
    if budget.is_none() {
        // An explained run's error is recorded, so the case's line differs
        // rather than the record stopping.
        match engine(format!("{comment}_e"))
            .await
            .query_explained(&t, &expr, &case.p)
            .await
        {
            Ok((_, _, e)) => {
                out.first_stage = e
                    .stages
                    .first()
                    .map(|s| {
                        format!(
                            "{}\t{}\t{}",
                            s.name,
                            s.sql,
                            s.note.clone().unwrap_or_default()
                        )
                    })
                    .unwrap_or_default();
                out.explain = format!("{:#?}\n{:#?}", e.stages, e.plans.first());
            }
            Err(e) => out.explain = format!("the explained run: {e:?}"),
        }
        // The explained run sends statements too.
        out.explain_sent = cc_sent(f, &format!("{comment}_e"))
            .await
            .into_iter()
            .map(|(q, s)| format!("{q}\t{s}"))
            .collect();
        out.explain_sent.sort();
    }
    out
}

fn p4a_key(id: &str, org: &str, budget: Option<u64>) -> String {
    let b = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("case {id}\ttenant '{org}'\t{b}")
}

/// Every case's runs, keyed by [`p4a_key`], and the anchor.
async fn p4a_record() -> (i64, std::collections::BTreeMap<String, P4aOut>) {
    let a = cc_text_anchor().await;
    let f = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p4a"), a).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    cc_levels(&f).await;
    let slot = cc_slot(&f).await;
    let warm = cc_cache_at(&f, 16 * 24 * HOUR, a + MIN).await;
    let short = cc_cache_at(&f, HOUR, a + MIN).await;
    let mut out = std::collections::BTreeMap::new();
    for case in p4a_cases(a) {
        for org in CC_TENANTS {
            let o = p4a_run(&f, a, &warm, &short, &slot, &case, org, None).await;
            out.insert(p4a_key(case.id, org, None), o);
            for b in case.budgets {
                let o = p4a_run(&f, a, &warm, &short, &slot, &case, org, Some(*b)).await;
                out.insert(p4a_key(case.id, org, Some(*b)), o);
            }
        }
    }
    if std::env::var("P4A_KEEP").is_err() {
        drop_database(&f.bootstrap, &f.db).await;
    } else {
        eprintln!("P4A_KEEP: {} kept", f.db);
    }
    (a, out)
}

static P4A_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P4aOut>)> =
    tokio::sync::OnceCell::const_new();

async fn p4a_subject() -> &'static (i64, std::collections::BTreeMap<String, P4aOut>) {
    P4A_RECORD.get_or_init(p4a_record).await
}

/// The answers text of every case without a budget: what
/// `p4a_answers.tsv` holds.
fn p4a_answers_text(rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    let mut s = String::new();
    for (k, o) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        s.push_str(&format!("=== {k}\t{}\n{}\n", o.status, o.answer));
    }
    s
}

/// The statements of each of `runs`, and its explain (an uncapped run's;
/// a capped run has none), as recorded.
fn p4a_runs_text<'r>(runs: impl Iterator<Item = (&'r String, &'r P4aOut)>) -> String {
    let mut s = String::new();
    for (k, o) in runs {
        s.push_str(&format!("=== {k}\n-- statements {}\n", o.sent.len()));
        for st in &o.sent {
            s.push_str(st);
            s.push('\n');
        }
        s.push_str("-- explain\n");
        s.push_str(&o.explain);
        s.push('\n');
    }
    s
}

/// The statements and explain of every case without a budget, the
/// anchor's numbers and dates as tokens: what `p4a_statements.tsv` holds.
fn p4a_statements_text(a: i64, rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    cc_text(
        &p4a_runs_text(rec.iter().filter(|(k, _)| k.ends_with("\t-"))),
        a,
    )
}

/// The first line where two texts differ, for a failure message.
fn p4a_first_diff(got: &str, want: &str) -> Option<String> {
    for (n, (g, w)) in got.lines().zip(want.lines()).enumerate() {
        if g != w {
            return Some(format!("line {}:\n  got  {g}\n  want {w}", n + 1));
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
    let (a, rec) = p4a_subject().await;
    let mut failures = Vec::new();
    let answers = p4a_answers_text(rec);
    let want = include_str!("golden/promql_compiler/p4a_answers.tsv");
    if let Some(d) = p4a_first_diff(&answers, want) {
        failures.push(format!("p4a_answers.tsv: {d}"));
    }
    let raw = p4a_runs_text(rec.iter().filter(|(k, _)| k.ends_with("\t-")));
    let want = cc_render(
        include_str!("golden/promql_compiler/p4a_statements.tsv"),
        *a,
    );
    if let Some(d) = p4a_first_diff(&raw, &want) {
        failures.push(format!("p4a_statements.tsv rendered at {a}: {d}"));
    }
    for (k, o) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let f: Vec<&str> = k.split('\t').collect();
        let id = f[0].trim_start_matches("case ");
        let org = f[1].trim_start_matches("tenant ").trim_matches('\'');
        if let Some((charge, statements)) = p4a_declared(id, org)
            && (o.status.as_str(), o.charge, o.sent.len()) != ("ok", charge, statements)
        {
            failures.push(format!(
                "{k}: {} {} in {} statements, want ok {charge} in {statements}",
                o.status,
                o.charge,
                o.sent.len()
            ));
        }
        if id == "7rt" {
            if !(o.first_stage.starts_with("series_resolution\t")
                && o.first_stage
                    .contains("label cache: 4 matching series (end after now)"))
            {
                failures.push(format!("{k}: first stage {:?}", o.first_stage));
            }
            // The IDs of its `fps` literal: `CAST(['…', …], 'Array(UInt128)') AS fps`.
            let ids = o.sent.iter().find_map(|s| {
                let end = s.find("], 'Array(UInt128)') AS fps")?;
                let start = s[..end].rfind("CAST([")? + 6;
                Some(s[start..end].matches('\'').count() / 2)
            });
            if ids != Some(4) {
                failures.push(format!("{k}: {ids:?} IDs in its statement"));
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
    for (k, o) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
        let f: Vec<&str> = k.split('\t').collect();
        let id = f[0].trim_start_matches("case ");
        let org = f[1].trim_start_matches("tenant ").trim_matches('\'');
        let cap: u64 = f[2]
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
        if o.status != want {
            failures.push(format!("{k}: {}, want {want}", o.status));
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
            let k = p4a_key(id, org, None);
            let o = &rec[&k];
            let grouped: Vec<&String> = o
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
                    "{k}: {} grouped statements, per series wanted {per_series}",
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
    let (a, rec) = p4a_subject().await;
    if let Ok(p) = std::env::var("P4A_ANSWERS_OUT") {
        std::fs::write(p, p4a_answers_text(rec)).expect("write the answers");
    }
    if let Ok(p) = std::env::var("P4A_STATEMENTS_OUT") {
        std::fs::write(p, p4a_statements_text(*a, rec)).expect("write the statements");
    }
}

// ===== P4a2 (plan-P4a2 §A): shape B nodes whose members are read inside the statement =====

/// plan-P4a2 §A's C2 cases: `w_total`'s 300 series in one job, its label
/// cache short (the split lookup runs, or is skipped where the range
/// passes the cache's hour), and the name-less 6d set.
fn p4a2_cases(a: i64) -> Vec<P4aCase> {
    let c = |id, q, p, short, budgets| P4aCase {
        id,
        q,
        p,
        short,
        budgets,
        max_series: None,
    };
    let at = || cc_instant(a - 2 * HOUR);
    let r1h = || cc_range(a - 2 * HOUR, HOUR, MIN);
    let r2h = || cc_range(a, 2 * HOUR, MIN);
    let g6d = r#"max by (instance) ({job="x",instance=~".+"})"#;
    let mut v = vec![
        c(
            "7wo",
            "max by (job) (w_total)",
            at(),
            true,
            &[0, 1, 5_999, 6_000][..],
        ),
        c("7wi", "max by (i) (w_total)", at(), true, &[]),
        c("7wc", "count(w_total)", at(), true, &[]),
        c("7wg", "group by (job) (w_total)", at(), true, &[]),
        c("7wname", "max by (__name__) (w_total)", at(), true, &[]),
        c(
            "7wn",
            r#"min by (job) (w_total{i=~"1.*"})"#,
            at(),
            true,
            &[],
        ),
        c("7wm", r#"min by (job) (w_total{i!="5"})"#, at(), true, &[]),
        c("7wnest", "count(max by (job) (w_total))", at(), true, &[]),
        c(
            "7wr",
            "max by (job) (w_total)",
            r1h(),
            true,
            &[60, 61, 77_999, 78_000],
        ),
        c(
            "7wri",
            "count by (i) (w_total)",
            r1h(),
            true,
            &[299, 300, 77_999, 78_000],
        ),
        c(
            "7wf",
            "count by (i) (w_total)",
            cc_range(a - 2 * HOUR, HOUR, 1_000),
            true,
            &[],
        ),
        c("7wsk", "max by (job) (w_total)", r2h(), true, &[]),
        c("7wskc", "count(w_total)", r2h(), true, &[]),
        c("7wski", "count by (i) (w_total)", r2h(), true, &[]),
        c("6d", g6d, cc_instant(a), false, &[3, 4, 79, 80]),
        c("6dr", g6d, r2h(), false, &[]),
        c(
            "6drj",
            r#"max by (job) ({job="x",instance=~".+"})"#,
            r2h(),
            false,
            &[],
        ),
    ];
    // T-P4a2-3: the lookup has no series cap.
    for (id, from) in [("7wo-ms299", 0), ("7wsk-ms299", 11)] {
        let b = &v[from];
        let case = P4aCase {
            id,
            q: b.q,
            p: b.p.clone(),
            short: true,
            budgets: &[],
            max_series: Some(299),
        };
        v.push(case);
    }
    v
}

/// Every P4a2 case's runs, keyed by [`p4a_key`], and the anchor.
async fn p4a2_record() -> (i64, std::collections::BTreeMap<String, P4aOut>) {
    let a = cc_text_anchor().await;
    let f = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p4a2"), a).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    cc_levels(&f).await;
    let slot = cc_slot(&f).await;
    let warm = cc_cache_at(&f, 16 * 24 * HOUR, a + MIN).await;
    let short = cc_cache_at(&f, HOUR, a + MIN).await;
    let mut out = std::collections::BTreeMap::new();
    for case in p4a2_cases(a) {
        for org in CC_TENANTS {
            let o = p4a_run(&f, a, &warm, &short, &slot, &case, org, None).await;
            out.insert(p4a_key(case.id, org, None), o);
            for b in case.budgets {
                let o = p4a_run(&f, a, &warm, &short, &slot, &case, org, Some(*b)).await;
                out.insert(p4a_key(case.id, org, Some(*b)), o);
            }
        }
    }
    if std::env::var("P4A_KEEP").is_err() {
        drop_database(&f.bootstrap, &f.db).await;
    }
    (a, out)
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
        .filter_map(|l| {
            l.trim()
                .strip_prefix("name: \"")
                .and_then(|r| r.strip_suffix("\","))
                .map(str::to_string)
        })
        .collect()
}

/// Every P4a2 run's statements, capped or not, and each uncapped run's
/// explain, the anchor's numbers and dates as tokens: what
/// `p4a2_statements.tsv` holds.
fn p4a2_statements_text(a: i64, rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    cc_text(&p4a_runs_text(rec.iter()), a)
}

/// [`p4a_answers_text`] with each answer past 64 KiB written as its line
/// count and the sha256 of its text: what `p4a2_answers.tsv` holds.
fn p4a2_answers_text(rec: &std::collections::BTreeMap<String, P4aOut>) -> String {
    use sha2::Digest;
    let mut s = String::new();
    for (k, o) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let answer = if o.answer.len() > 64 * 1024 {
            let digest: String = sha2::Sha256::digest(o.answer.as_bytes())
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            format!("{} lines, sha256 {digest}", o.answer.lines().count())
        } else {
            o.answer.clone()
        };
        s.push_str(&format!("=== {k}\t{}\n{answer}\n", o.status));
    }
    s
}

/// Writes the P4a2 record's answers, statements and a per-run summary to
/// `P4A2_ANSWERS_OUT`, `P4A2_STATEMENTS_OUT`, `P4A2_SUMMARY_OUT`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes the P4a2 lines"]
async fn regenerate_p4a2_lines() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let (a, rec) = p4a2_subject().await;
    if let Ok(p) = std::env::var("P4A2_ANSWERS_OUT") {
        std::fs::write(p, p4a2_answers_text(rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P4A2_STATEMENTS_OUT") {
        std::fs::write(p, p4a2_statements_text(*a, rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P4A2_SUMMARY_OUT") {
        let mut s = String::new();
        for (k, o) in rec {
            s.push_str(&format!(
                "{k}\t{}\t{}\t{}\t{:?}\n",
                o.status,
                o.charge,
                o.sent.len(),
                p4a2_stage_names(&o.explain)
            ));
        }
        std::fs::write(p, s).expect("write");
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
    let (a, rec) = p4a2_subject().await;
    let mut failures = Vec::new();
    let answers = p4a2_answers_text(rec);
    let want = include_str!("golden/promql_compiler/p4a2_answers.tsv");
    if let Some(d) = p4a_first_diff(&answers, want) {
        failures.push(format!("p4a2_answers.tsv: {d}"));
    }
    let want = cc_render(
        include_str!("golden/promql_compiler/p4a2_statements.tsv"),
        *a,
    );
    // Every run, capped or not (review r10 F1).
    let raw = p4a_runs_text(rec.iter());
    if let Some(d) = p4a_first_diff(&raw, &want) {
        failures.push(format!("p4a2_statements.tsv rendered at {a}: {d}"));
    }
    for (k, o) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        let id = k
            .split('\t')
            .next()
            .unwrap_or("")
            .trim_start_matches("case ");
        let Some((charge, statements)) = p4a2_declared(id) else {
            failures.push(format!("{k}: no declared row"));
            continue;
        };
        if (o.status.as_str(), o.charge, o.sent.len()) != ("ok", charge, statements) {
            failures.push(format!(
                "{k}: {} {} in {} statements, want ok {charge} in {statements}",
                o.status,
                o.charge,
                o.sent.len()
            ));
        }
        let stages = p4a2_stage_names(&o.explain);
        let fetches = stages.iter().filter(|s| *s == "grouped_fetch").count();
        let follow = matches!(id, "7wri" | "7wf" | "7wski" | "6dr");
        if stages.iter().any(|s| s == "sample_fetch") || fetches != 1 + usize::from(follow) {
            failures.push(format!("{k}: stages {stages:?}"));
        }
        // The explained run sends what the plain run sends, settings included,
        // so the golden's record of the plain run stands for both.
        if o.explain_sent.is_empty() || o.explain_sent != o.sent {
            failures.push(format!(
                "{k}: the explained run sent {} statements, not the plain run's {}",
                o.explain_sent.len(),
                o.sent.len()
            ));
        }
        let noted = o
            .explain
            .matches("sent: every group has one member")
            .count();
        if noted != usize::from(follow) {
            failures.push(format!("{k}: {noted} follow-up notes"));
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
    for (k, o) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
        let f: Vec<&str> = k.split('\t').collect();
        let id = f[0].trim_start_matches("case ");
        let org = f[1].trim_start_matches("tenant ").trim_matches('\'');
        let cap: u64 = f[2]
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
        if o.status != want {
            failures.push(format!("{k}: {}, want {want}", o.status));
        }
        let plain = &rec[&p4a_key(id, org, None)];
        if ok && o.answer != plain.answer {
            failures.push(format!("{k}: its answer differs from the uncapped run's"));
        }
        // A cap moves only where the request stops reading: every capped
        // run, answered or refused, sends the uncapped run's statements.
        if o.sent.is_empty() || o.sent != plain.sent {
            failures.push(format!(
                "{k}: {} statements, not the uncapped run's {} with their settings",
                o.sent.len(),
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
            let o = &rec[&p4a_key(capped, org, None)];
            let p = &rec[&p4a_key(plain, org, None)];
            let stages = p4a2_stage_names(&o.explain);
            if o.status != "ok"
                || o.answer != p.answer
                || !stages.iter().any(|s| s == "grouped_fetch")
                || stages.iter().any(|s| s == "sample_fetch")
            {
                failures.push(format!("{capped} '{org}': {} {stages:?}", o.status));
            }
        }
    }
    assert!(failures.is_empty(), "T-P4a2-3:\n{}", failures.join("\n"));
}

// ===== P2 (plan-P2 §A, §A.1, §A.2): a pushed join's matching error from its first bad step =====

/// Series `s` of `name` with `labels`, sampled every 15 s over `(first − 15 s, last]`, in `org`;
/// value `n * (k + s)` with `k` 3 in `''` and 5 in `t2`.
async fn p2_series(
    f: &Fixture,
    org: &str,
    name: &str,
    s: usize,
    labels: &str,
    first: i64,
    last: i64,
) {
    exec(
        &f.shard1,
        &cc_register(org, name, s, labels, 0, first, last),
    )
    .await;
    let n = (last - first) / CC_SCRAPE + 1;
    let k = if org.is_empty() { 3 } else { 5 };
    exec(
        &f.shard1,
        &format!(
            "INSERT INTO metric_landing_dist (org_id, received_ms, kind, metric_name, fingerprint, unix_milli, value) \
             {CC_DIST}SELECT '{org}', toInt64(toUnixTimestamp64Milli(now64(3))), 0, '{name}', {}, \
                    toInt64({first}) + toInt64(n) * {CC_SCRAPE}, toFloat64((n + 1) * ({k} + {s})) \
             FROM (SELECT number AS n FROM numbers({n}))",
            cc_fp(name, s),
        ),
    )
    .await;
}

async fn p2_extra(f: &Fixture) {
    let (lo, hi) = (f.lo + CC_SCRAPE, f.hi);
    for org in CC_TENANTS {
        p2_series(f, org, "pl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        p2_series(
            f,
            org,
            "pl_total",
            1,
            r#"{"i":"b","job":"x"}"#,
            hi - 90 * MIN,
            hi,
        )
        .await;
        p2_series(f, org, "ql_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        p2_series(
            f,
            org,
            "ql_total",
            1,
            r#"{"i":"b","job":"x"}"#,
            hi - 40 * MIN,
            hi,
        )
        .await;
        p2_series(f, org, "rl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        p2_series(f, org, "sl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        p2_series(
            f,
            org,
            "sl_total",
            1,
            r#"{"i":"b","job":"x"}"#,
            hi - 80 * MIN,
            hi - 60 * MIN,
        )
        .await;
        p2_series(
            f,
            org,
            "sl_total",
            2,
            r#"{"i":"c","job":"x"}"#,
            hi - 50 * MIN,
            hi,
        )
        .await;
        p2_series(f, org, "gl_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        for (s, l) in [
            r#"{"i":"a","k":"1"}"#,
            r#"{"i":"b","k":"1"}"#,
            r#"{"i":"c","k":"2"}"#,
        ]
        .iter()
        .enumerate()
        {
            p2_series(f, org, "pm_total", s, l, lo, hi).await;
        }
        for (s, l) in [
            r#"{"i":"x","k":"1"}"#,
            r#"{"i":"y","k":"2"}"#,
            r#"{"i":"z","k":"2"}"#,
        ]
        .iter()
        .enumerate()
        {
            p2_series(f, org, "qm_total", s, l, lo, hi).await;
        }
        for (s, l) in [
            r#"{"i":"u","k":"1"}"#,
            r#"{"i":"v","k":"1"}"#,
            r#"{"i":"y","k":"2"}"#,
            r#"{"i":"z","k":"2"}"#,
        ]
        .iter()
        .enumerate()
        {
            p2_series(f, org, "qn_total", s, l, lo, hi).await;
        }
        p2_series(f, org, "gl_total", 1, r#"{"i":"z","job":"y"}"#, lo, hi).await;
        // The cache-gap cases' cached series.
        p2_series(f, org, "ge_total", 0, r#"{"i":"z","job":"y"}"#, lo, hi).await;
        p2_series(f, org, "gr_total", 0, r#"{"i":"z","job":"y"}"#, lo, hi).await;
        p2_series(f, org, "gx_total", 0, r#"{"i":"a","job":"x"}"#, lo, hi).await;
        p2_series(
            f,
            org,
            "gx_total",
            1,
            r#"{"i":"b","job":"x"}"#,
            hi - 40 * MIN,
            hi,
        )
        .await;
        p2_series(f, org, "gx_total", 2, r#"{"i":"z","job":"y"}"#, lo, hi).await;
    }
}

/// Written after the cache's pass: a series its list does not hold.
async fn p2_late(f: &Fixture) {
    for org in CC_TENANTS {
        p2_series(
            f,
            org,
            "gl_total",
            2,
            r#"{"i":"b","job":"x"}"#,
            f.hi - 30 * MIN,
            f.hi,
        )
        .await;
        // Written after the cache's pass, as `gl_total`'s `b`.
        p2_series(
            f,
            org,
            "ge_total",
            1,
            r#"{"i":"a","job":"x"}"#,
            f.hi - 30 * MIN,
            f.hi,
        )
        .await;
        p2_series(
            f,
            org,
            "gr_total",
            1,
            r#"{"i":"a","job":"x"}"#,
            f.hi - 30 * MIN,
            f.hi,
        )
        .await;
        p2_series(
            f,
            org,
            "gr_total",
            2,
            r#"{"i":"b","job":"x"}"#,
            f.hi - 30 * MIN,
            f.hi,
        )
        .await;
        p2_series(
            f,
            org,
            "gx_total",
            3,
            r#"{"i":"c","job":"x"}"#,
            f.hi - 60 * MIN,
            f.hi,
        )
        .await;
    }
}

/// One P2 case: its id, query, grid, cache and the read it asserts.
struct P2Case {
    id: &'static str,
    q: &'static str,
    p: MetricQueryParams,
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
              q: &'static str,
              p: MetricQueryParams,
              cache: P2Cache,
              route: CcRoute| P2Case {
        id,
        q,
        p,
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
fn p2_digest(text: &str, a: i64) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(cc_text(text, a).as_bytes());
    digest.iter().take(6).map(|b| format!("{b:02x}")).collect()
}

/// Whether `query` is a matching node's verdict statement.
fn p2_is_verdict(query: &str) -> bool {
    query.contains("SELECT e1, sig, o[2].3 AS sample, o[1].3 AS duplicate")
}

/// A run's outcome as T-P2-C pins it.
fn p2_outcome(r: &Result<(u64,), String>) -> String {
    match r {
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

/// Every initial statement sent under a comment starting `prefix`, after
/// every node's logs are flushed: `comment -> [(query, settings)]`, each in
/// start order.
async fn p2_sent_all(
    f: &Fixture,
    prefix: &str,
) -> std::collections::BTreeMap<String, Vec<(String, String)>> {
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct Logged {
        comment: String,
        query: String,
        settings: String,
    }
    for node in [&f.shard1, &f.shard2, &f.shard1b] {
        exec(node, "SYSTEM FLUSH LOGS").await;
    }
    let filter = format!("is_initial_query AND startsWith(log_comment, '{prefix}')");
    settle_query_log(&[&f.shard1], &filter, 0).await;
    let keys = CC_SETTINGS
        .iter()
        .map(|k| format!("'{k}'"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT log_comment AS comment, query, \
                arrayStringConcat(arrayMap(k -> concat(k, '=', Settings[k]), \
                arraySort(arrayFilter(k -> k IN ({keys}), mapKeys(Settings)))), ',') AS settings \
         FROM system.query_log \
         WHERE type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart') \
           AND {filter} \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = f
        .shard1
        .query_stream::<Logged>(&sql, &QuerySettings::new())
        .await
        .expect("query_log");
    let mut out: std::collections::BTreeMap<String, Vec<(String, String)>> =
        std::collections::BTreeMap::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.entry(row.comment)
            .or_default()
            .push((row.query, row.settings));
    }
    out
}

/// One run of `case` in `org`, under the sample cap `budget` when given,
/// and without one also its explained run; the statements are read after
/// every run, by `comment`.
#[allow(clippy::too_many_arguments)]
async fn p2_run(
    f: &Fixture,
    a: i64,
    cache: &Arc<LabelCache>,
    slot: &Arc<LevelSlot>,
    case: &P2Case,
    org: &str,
    budget: Option<u64>,
    comment: &str,
) -> P2Out {
    let mut cfg = engine_config(&f.db);
    if let Some(c) = budget {
        cfg.max_samples = c;
    }
    let engine = |comment: String| {
        let cache = Arc::clone(cache);
        let slot = Arc::clone(slot);
        let db = f.db.clone();
        let cfg = cfg.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(&comment)
            .with_now_ms(a + MIN)
        }
    };
    let expr = parse(case.q).expect("parses");
    let t = cc_tenant(org);
    let head = format!("case {}\ttenant '{org}'", case.id);
    let mut out = P2Out::default();
    let plain = engine(comment.to_string())
        .await
        .query_with_facts(&t, &expr, &case.p)
        .await;
    let render = |r: &QueryResult, ann: &pulsus_promql::Annotations| {
        let (variant, series) = cc_series(r, &case.p);
        format!(
            "{variant}\n{:?}\n{}",
            ann.as_strings(case.q, 10, 10),
            series.join("\n")
        )
    };
    let result = match &plain {
        Ok((r, ann, facts)) => {
            if case.route == CcRoute::Raw {
                assert_eq!(
                    facts.reads,
                    pulsus_read::metrics::exec::ReadMix::Unrouted,
                    "{head}: a raw read"
                );
            }
            out.answer = format!("ok\t{}\n{}", facts.charged_samples, render(r, ann));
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
        .query_explained(&t, &expr, &case.p)
        .await
    {
        Ok((r, ann, e)) => {
            let Ok((pr, pann, _)) = &plain else {
                panic!("{head}: the explained run answers where the plain run failed")
            };
            assert_eq!(
                render(&r, &ann),
                render(pr, pann),
                "{head}: explained alike"
            );
            out.explain = e
                .stages
                .iter()
                .map(|s| {
                    let text = cc_text(&s.sql, a);
                    let head: String = text.chars().take(40).collect();
                    format!(
                        "{}\t{}\t{}",
                        s.name,
                        p2_digest(&s.sql, a),
                        head.replace(['\n', '\t'], " ")
                    )
                })
                .collect();
        }
        Err(e) => {
            assert_eq!(
                Err(format!("{e:?}")),
                result.map(|_| ()),
                "{head}: the explained run's error"
            );
            out.explain = vec![format!("err\t{e:?}")];
        }
    }
    out
}

fn p2_key(id: &str, org: &str, budget: Option<u64>) -> String {
    let b = budget.map_or("-".to_string(), |b| format!("max_samples {b}"));
    format!("case {id}\ttenant '{org}'\t{b}")
}

/// Every P2 run, keyed by [`p2_key`], and the anchor: C2's fixture plus
/// the cases' series, the late ones written after the caches' pass.
async fn p2_record() -> (i64, std::collections::BTreeMap<String, P2Out>) {
    let a = cc_text_anchor().await;
    let f = cc_database(&pulsus_testkit::test_db("pulsus_read_it_p2"), a).await;
    let rows = cc_land(&f).await;
    cc_check_rows(&f, rows).await;
    p2_extra(&f).await;
    cc_levels(&f).await;
    let slot = cc_slot(&f).await;
    let warm = cc_cache_at(&f, 16 * 24 * HOUR, a + MIN).await;
    let short = cc_cache_at(&f, HOUR, a + MIN).await;
    let capped = {
        let mut config = cache_config(&f.db);
        config.window_ms = 16 * 24 * HOUR;
        config.cache_max_series = 299;
        let cache = Arc::new(LabelCache::new(
            ChClient::new(shard1_config(&f.db)).await.expect("connect"),
            config,
        ));
        for org in CC_TENANTS {
            cache
                .refresh_tenant_at_for_test(&cc_tenant(org), a + MIN)
                .await
                .expect("refresh");
        }
        cache
    };
    p2_late(&f).await;
    let prefix = format!("{}_p2_{}_", f.db, std::process::id());
    let mut runs: Vec<(String, String, P2Out)> = Vec::new();
    for case in p2_cases(a) {
        let cache = match case.cache {
            P2Cache::Warm => &warm,
            P2Cache::Short => &short,
            P2Cache::Capped => &capped,
        };
        let budgets = P2_CAPS
            .iter()
            .find(|(id, _)| *id == case.id)
            .map_or(&[][..], |(_, b)| *b);
        for org in CC_TENANTS {
            for budget in std::iter::once(None).chain(budgets.iter().copied().map(Some)) {
                let comment = format!("{prefix}{}", runs.len());
                let o = p2_run(&f, a, cache, &slot, &case, org, budget, &comment).await;
                runs.push((p2_key(case.id, org, budget), comment, o));
            }
        }
    }
    let mut sent = p2_sent_all(&f, &prefix).await;
    let mut take = |comment: &str| -> Vec<String> {
        let mut s: Vec<String> = sent
            .remove(comment)
            .unwrap_or_default()
            .into_iter()
            .map(|(q, s)| format!("{q}\t{s}"))
            .collect();
        s.sort();
        s
    };
    let mut out = std::collections::BTreeMap::new();
    for (key, comment, mut o) in runs {
        o.sent = take(&comment);
        o.explain_sent = take(&format!("{comment}_e"));
        out.insert(key, o);
    }
    if std::env::var("P2_KEEP").is_err() {
        drop_database(&f.bootstrap, &f.db).await;
    } else {
        eprintln!("P2_KEEP: {} kept", f.db);
    }
    (a, out)
}

static P2_RECORD: tokio::sync::OnceCell<(i64, std::collections::BTreeMap<String, P2Out>)> =
    tokio::sync::OnceCell::const_new();

async fn p2_subject() -> &'static (i64, std::collections::BTreeMap<String, P2Out>) {
    P2_RECORD.get_or_init(p2_record).await
}

/// What `p2_answers.tsv` holds, the runs without a cap: each answer, the
/// explained run's stages, and each sent statement's digest and settings.
fn p2_answers_text(a: i64, rec: &std::collections::BTreeMap<String, P2Out>) -> String {
    let mut s = String::new();
    for (k, o) in rec.iter().filter(|(k, _)| k.ends_with("\t-")) {
        s.push_str(&format!("=== {k}\n{}\n-- explain\n", o.answer));
        for stage in &o.explain {
            s.push_str(stage);
            s.push('\n');
        }
        s.push_str(&format!("-- statements {}\n", o.sent.len()));
        for st in &o.sent {
            let (q, settings) = st.rsplit_once('\t').expect("query\tsettings");
            s.push_str(&format!("{}\t{settings}\n", p2_digest(q, a)));
        }
    }
    s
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
    let (a, rec) = p2_subject().await;
    let mut failures = Vec::new();
    for (id, d, t2) in P2_STATEMENTS {
        for (org, want_count) in [("", d), ("t2", t2)] {
            let key = p2_key(id, org, None);
            let o = rec.get(&key).unwrap_or_else(|| panic!("{key}: not run"));
            let (answer, explain, sent) = p2_golden(&key);
            if o.answer != answer {
                failures.push(format!(
                    "{key}: the answer\n  got  {}\n  want {answer}",
                    o.answer
                ));
            }
            if o.sent.len() != want_count {
                failures.push(format!(
                    "{key}: {} statements, want {want_count}",
                    o.sent.len()
                ));
            }
            if o.sent != o.explain_sent {
                failures.push(format!(
                    "{key}: the explained request sent {:?}, the plain {:?}",
                    o.explain_sent, o.sent
                ));
            }
            // Every statement but a verdict is one the base sent.
            let mut base = sent.clone();
            for st in &o.sent {
                let (q, settings) = st.rsplit_once('\t').expect("query\tsettings");
                if p2_is_verdict(q) {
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
                let line = format!("{}\t{settings}", p2_digest(q, *a));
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
            let got_explain: Vec<String> = o
                .explain
                .iter()
                .map(|s| {
                    if s.starts_with("match_verdict\t") {
                        "match_verdict".to_string()
                    } else {
                        s.clone()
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
                let o = rec
                    .get(&p2_key(id, org, Some(cap)))
                    .unwrap_or_else(|| panic!("{id} {cap}: not run"));
                got.push_str(&format!(
                    "{id}\t{cap}\t'{org}'\t{}\t{}\n",
                    o.outcome,
                    o.sent.len()
                ));
            }
        }
    }
    let mut failures = Vec::new();
    for (g, w) in got.lines().zip(P2_CAP_WANT.lines()) {
        if g != w {
            failures.push(format!("  got  {g}\n  want {w}"));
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
    let (a, rec) = p2_subject().await;
    if let Ok(p) = std::env::var("P2_ANSWERS_OUT") {
        std::fs::write(p, p2_answers_text(*a, rec)).expect("write");
    }
    if let Ok(p) = std::env::var("P2_CAPS_OUT") {
        let mut s = String::new();
        for (k, o) in rec.iter().filter(|(k, _)| !k.ends_with("\t-")) {
            s.push_str(&format!("{k}\t{}\t{}\n", o.outcome, o.sent.len()));
        }
        std::fs::write(p, s).expect("write");
    }
}
