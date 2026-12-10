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
        grouped_push: false,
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
        MetricsConfig {
            grouped_push: push,
            ..engine_config(&f.db)
        },
    )
    .with_rollup_levels(Arc::clone(slot));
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
            MetricsEngine::new(
                ChClient::new(shard1b_config(&db)).await.expect("connect"),
                cache,
                MetricsConfig {
                    grouped_push: push,
                    max_replica_delay_secs: 5,
                    ..engine_config(&db)
                },
            )
            .with_rollup_levels(slot)
            .with_query_log_comment(comment)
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
            grouped_push: false,
            max_replica_delay_secs: 5,
            ..engine_config(&f.db)
        },
    )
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
    build_level_to(&f, behind).await;
    exec(&f.shard1, &first_level_insert(&f.ctx, behind, f.hi)).await;
    exec(
        &f.shard1b,
        &format!("SYSTEM SYNC REPLICA {}.metric_samples_60s", f.db),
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
    );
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
