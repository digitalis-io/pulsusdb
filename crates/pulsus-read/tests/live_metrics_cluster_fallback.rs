//! Issue #136: the metrics `SqlFallback` fetch's double-distributed
//! `fingerprint IN (SELECT … FROM metric_series*_dist …)` shape against a
//! real 2-shard cluster.
//!
//! Setup mirrors `pulsus-schema/tests/live_cluster.rs` (clustered
//! `run_init`, dedicated per-test database, per-shard IP/port env
//! overrides) and `live_metrics_engine.rs` (`MetricsEngine`/`LabelCache`
//! construction, the historical/out-of-window seeding pattern that forces
//! the `SqlFallback` path). Gated behind `PULSUS_TEST_CLICKHOUSE=1` and
//! requires the 2-shard fixture specifically:
//!
//! ```text
//! docker compose -f ci/clickhouse-cluster/compose.yaml up -d
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_metrics_cluster_fallback
//! docker compose -f ci/clickhouse-cluster/compose.yaml down -v
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{
    ChClient, ChConnConfig, ChError, ChProto, Idempotency, QuerySettings, Row,
};
use pulsus_model::ACTIVITY_BUCKET_MS;
use pulsus_promql::parser::parse;
use pulsus_read::metrics::render::sample::sample_fetch_subquery;
use pulsus_read::metrics::render::series::historical_series_subquery;
use pulsus_read::metrics::sample_rows::SampleRow;
use pulsus_read::{
    DataWindow, ExplainStage, LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig,
    MetricsEngine, PlanExplain, QueryResult, ReadError, Resolution, SeriesResolver,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

const CLUSTER_NAME: &str = "pulsus_test_cluster";

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job, so a lost `env:` block reddens the
/// build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up to \
                 run this test (see crates/pulsus-read/tests/live_metrics_cluster_fallback.rs \
                 for setup)"
            );
            return;
        }
    };
}

/// Same fixture-static-IP convention as `pulsus-schema/tests/live_cluster.rs`
/// (KISS directive on issue #5 — dial each shard directly by IP, never a
/// name); overridable via the identical env var names for a runtime where
/// the host cannot route to the compose network directly.
fn shard_config(
    host_env: &str,
    default_host: &str,
    port_env: &str,
    default_port: u16,
    database: &str,
) -> ChConnConfig {
    ChConnConfig {
        server: std::env::var(host_env).unwrap_or_else(|_| default_host.to_string()),
        http_port: std::env::var(port_env)
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(default_port),
        database: database.to_string(),
        proto: ChProto::Http,
        pool_size: 8,
        query_timeout: Duration::from_secs(30),
        ..ChConnConfig::default()
    }
}

fn shard1_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD1_HOST",
        "172.28.0.11",
        "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
        8123,
        database,
    )
}

fn shard2_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD2_HOST",
        "172.28.0.12",
        "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
        8123,
        database,
    )
}

fn shard1b_config(database: &str) -> ChConnConfig {
    shard_config(
        "PULSUS_TEST_CH_SHARD1B_HOST",
        "172.28.0.13",
        "PULSUS_TEST_CH_SHARD1B_HTTP_PORT",
        8123,
        database,
    )
}

fn cluster_ctx(db: &str) -> RenderCtx {
    RenderCtx {
        db: db.to_string(),
        cluster: Some(CLUSTER_NAME.to_string()),
        dist_suffix: "_dist".to_string(),
        storage_policy: None,
        retention_days: 7,
        log_rollup: Duration::from_secs(5),
        metrics_landing_retention_hours: 6,
        metrics_dedup_window: 10_000,
        log_landing_retention_hours: 6,
        log_dedup_window: 10_000,
        trace_landing_retention_hours: 6,
        trace_dedup_window: 10_000,
        profile_landing_retention_hours: 6,
        profile_dedup_window: 10_000,
        trace_indexed_attributes: Vec::new(),
        graph_job_max_rows: pulsus_schema::GRAPH_JOB_MAX_ROWS,
        rollup_levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS.to_vec(),
        rollup_ranges: pulsus_schema::DEFAULT_ROLLUP_RANGES.to_vec(),
        rollup_counter_buckets: pulsus_schema::DEFAULT_ROLLUP_COUNTER_BUCKETS,
        cold_volume: None,
        metrics_hot_days: None,
        logs_hot_days: None,
        traces_hot_days: None,
        profiles_hot_days: None,
        rollup_retention_days: Vec::new(),
        rollup_hot_days: Vec::new(),
        cost: None,
        carbon: None,
    }
}

async fn drop_database(client: &ChClient, db: &str) {
    client
        .execute(
            &format!("DROP DATABASE IF EXISTS {db} ON CLUSTER '{CLUSTER_NAME}' SYNC"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop test database on cluster");
}

/// Connects to shard1 and runs clustered `run_init` (mirrors
/// `pulsus-schema/tests/live_cluster.rs`'s own setup) — every DDL statement
/// lands on both shards via `ON CLUSTER`.
async fn init_clustered_db(db: &str) -> ChClient {
    let shard1 = ChClient::new(shard1_config("default"))
        .await
        .expect("connect shard1 (bootstrap)");
    drop_database(&shard1, db).await;
    run_init(&shard1, &cluster_ctx(db))
        .await
        .expect("run_init (clustered)");
    shard1
}

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis(),
    )
    .expect("now fits in i64")
}

/// 2 days ago, floored to the activity bucket — comfortably outside every
/// test's 24h label-cache window (forces `SqlFallback`) and safely inside
/// the schema's 7-day raw retention TTL.
fn historical_bucket() -> i64 {
    let bucket = ACTIVITY_BUCKET_MS;
    let two_days_ms = 2 * 24 * 3_600_000;
    ((now_ms() - two_days_ms) / bucket) * bucket
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedSeriesRow {
    metric_name: String,
    fingerprint: u128,
    unix_milli: i64,
    labels: String,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedSampleRow {
    org_id: String,
    fingerprint: u128,
    unix_milli: i64,
    value: f64,
}

/// Seeds `n` distinct-fingerprint series (all `job="api"`, one sample of
/// value `1.0` each) at `unix_milli`, via the `_dist` tables on a client
/// bound to `db` — a real Distributed insert, letting ClickHouse's own
/// `cityHash64(metric_name, fingerprint)` sharding decide placement (issue
/// #136 plan edge case 3: never hand-pick fingerprints against an assumed
/// hash formula).
async fn seed_dist(db: &str, metric_name: &str, fps: &[u64], unix_milli: i64) {
    let mut cfg = shard1_config(db);
    cfg.database = db.to_string();
    let data_client = ChClient::new(cfg).await.expect("connect data client");
    let series_rows: Vec<SeedSeriesRow> = fps
        .iter()
        .map(|&fp| SeedSeriesRow {
            metric_name: metric_name.to_string(),
            fingerprint: u128::from(fp),
            unix_milli,
            labels: r#"{"job":"api"}"#.to_string(),
        })
        .collect();
    let sample_rows: Vec<SeedSampleRow> = fps
        .iter()
        .map(|&fp| SeedSampleRow {
            org_id: String::new(),
            fingerprint: u128::from(fp),
            unix_milli,
            value: 1.0,
        })
        .collect();
    data_client
        .insert_block("metric_series_dist", &activity_rows(&series_rows))
        .await
        .expect("seed metric_series_dist");
    seed_labels_on_every_shard(db, &series_rows).await;
    data_client
        .insert_block("metric_samples_dist", &sample_rows)
        .await
        .expect("seed metric_samples_dist");
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    #[serde(rename = "n")]
    row_count: u64,
}

/// The LOCAL (non-`_dist`) row count of `table` on one shard, restricted
/// to the seeded fingerprint set — read directly off that shard's
/// connection, not through the Distributed layer, so it reflects only what
/// actually landed there.
async fn local_count(
    shard: &ChClient,
    db: &str,
    table: &str,
    metric_name: &str,
    fps: &[u64],
) -> u64 {
    let fp_list = fps
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    // Issue #623: the sample tables carry no metric name; the IDs alone
    // select the seeded rows there.
    let name = if table == "metric_series" {
        format!("metric_name = '{metric_name}' AND ")
    } else {
        String::new()
    };
    let sql =
        format!("SELECT count() AS n FROM {db}.{table} WHERE {name}fingerprint IN ({fp_list})");
    let mut stream = shard
        .query_stream::<CountRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query local {table} count: {e}"));
    stream
        .next()
        .await
        .expect("one row")
        .expect("decode")
        .row_count
}

/// Polls both shards (asynchronous Distributed forwarding,
/// `distributed_foreground_insert = 0` by default) until every seeded
/// fingerprint has landed somewhere in BOTH `metric_series` AND
/// `metric_samples` (code review round 1, finding 2: the two `_dist`
/// inserts forward independently — waiting on the series table alone
/// leaves a window where the positive control's sample fetch reads a
/// shard whose samples block hasn't arrived yet), and asserts both shards
/// ended up with at least one series — the plan's edge-case-3 requirement
/// that shard-locality is actually exercised, not vacuously true because
/// everything landed on one shard. The deadline is generous (60s) and
/// only ever extends a broken run — a healthy run exits on the first
/// settled poll (tail-visibility discipline: bound the start, don't bump
/// the deadline).
async fn wait_for_cross_shard_split(
    shard1: &ChClient,
    shard2: &ChClient,
    db: &str,
    metric_name: &str,
    fps: &[u64],
) -> (u64, u64) {
    let want = fps.len() as u64;
    let mut last = (0u64, 0u64, 0u64, 0u64);
    for _ in 0..240 {
        let series1 = local_count(shard1, db, "metric_series", metric_name, fps).await;
        let series2 = local_count(shard2, db, "metric_series", metric_name, fps).await;
        let samples1 = local_count(shard1, db, "metric_samples", metric_name, fps).await;
        let samples2 = local_count(shard2, db, "metric_samples", metric_name, fps).await;
        last = (series1, series2, samples1, samples2);
        if series1 + series2 == want && samples1 + samples2 == want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let (series1, series2, samples1, samples2) = last;
    assert_eq!(
        series1 + series2,
        want,
        "every seeded series row must land on exactly one shard (got shard1={series1} \
         shard2={series2}, want {want} total)"
    );
    assert_eq!(
        samples1 + samples2,
        want,
        "every seeded sample row must land on exactly one shard (got shard1={samples1} \
         shard2={samples2}, want {want} total)"
    );
    assert!(
        series1 > 0 && series2 > 0,
        "the seeded fingerprint set must split across BOTH shards to exercise shard-locality \
         (got shard1={series1} shard2={series2}) — widen the fingerprint set if this ever trips"
    );
    // Same co-sharding key on both tables, so the sample split must mirror
    // the series split exactly — a divergence here would mean the two
    // tables disagree on placement, invalidating the fix's exactness
    // argument before the query even runs.
    assert_eq!(
        (samples1, samples2),
        (series1, series2),
        "metric_samples must co-shard with metric_series under \
         cityHash64(metric_name, fingerprint)"
    );
    (series1, series2)
}

fn cache_config_dist(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing_dist".to_string(),
        feed_overlap_ms: 300_000,
        // Issue #398: the per-query ClickHouse memory ceiling; the
        // production default, so this fixture keeps today's behaviour.
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series_dist".to_string(),
        labels_table: "metric_labels_dist".to_string(),
        window_ms: 24 * 3_600_000,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(60),
        staleness_multiplier: 3,
    }
}

fn engine_config_dist(db: &str) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        // Issue #398: the per-query ClickHouse memory ceiling; the
        // production default, so this fixture keeps today's behaviour.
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
        // Issue #549: the shipped default — every suite here exercises
        // the configuration production runs.
    }
}

fn stage<'a>(explain: &'a PlanExplain, name: &str) -> &'a ExplainStage {
    explain
        .stages
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("no {name:?} stage in {:#?}", explain.stages))
}

/// AC3 (permanent root-cause pin): the production-rendered `SqlFallback`
/// fetch SQL (`historical_series_subquery` + `sample_fetch_subquery`, real
/// `_dist` table names) against the real 2-shard fixture, with DEFAULT
/// settings (no `distributed_product_mode` override) — must fail with
/// ClickHouse's `DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED` (code 288). Pinning
/// the exact code means a future 24.8 image swap that silently changed
/// analyzer semantics would flip this test loudly instead of the fix
/// quietly stopping doing anything.
#[tokio::test]
async fn fallback_fetch_sql_is_denied_by_default_on_the_cluster() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_fallback_negative");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard2 = ChClient::new(shard2_config("default"))
        .await
        .expect("connect shard2");

    let metric_name = "cluster_fallback_negative_probe";
    let fps: Vec<u64> = (1..=40).collect();
    let bucket = historical_bucket();
    seed_dist(db, metric_name, &fps, bucket).await;

    let shard1_local = ChClient::new(shard1_config("default"))
        .await
        .expect("connect shard1 (local reads)");
    wait_for_cross_shard_split(&shard1_local, &shard2, db, metric_name, &fps).await;

    // The exact production shapes (issue #136 root cause), rendered
    // against the `_dist` tables.
    let window = DataWindow {
        start_ms: bucket,
        end_ms: bucket,
    };
    let series_sql = historical_series_subquery(
        &no_tenant(),
        "metric_series_dist",
        "metric_labels_dist",
        metric_name,
        window,
        &[],
    );
    let fetch_sql = sample_fetch_subquery(
        &no_tenant(),
        "metric_samples_dist",
        &series_sql,
        bucket - 1,
        bucket,
    );

    let mut cfg = shard1_config("default");
    cfg.database = db.to_string();
    let client = ChClient::new(cfg).await.expect("connect (fallback probe)");
    let err = match client
        .query_stream::<SampleRow>(&fetch_sql, &QuerySettings::new())
        .await
    {
        Err(e) => e,
        Ok(mut stream) => match stream.next().await {
            Some(Err(e)) => e,
            Some(Ok(row)) => panic!(
                "expected the double-distributed IN to be denied, got a row instead: {row:?}"
            ),
            None => panic!(
                "expected the double-distributed IN to be denied, got an empty (no-error) result"
            ),
        },
    };
    match err {
        ChError::Server { code, message } => {
            assert_eq!(
                code, 288,
                "expected DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED (288), got code {code}: {message}"
            );
            assert!(
                message.contains("Double-distributed")
                    || message.contains("distributed_product_mode"),
                "expected the double-distributed-IN denial message, got: {message}"
            );
        }
        other => panic!("expected ChError::Server{{code: 288, ..}}, got {other:?}"),
    }

    drop_database(&shard1_bootstrap, db).await;
}

/// AC4: the real end-to-end fix. `MetricsEngine` over `_dist` tables with
/// `distributed: true` and a 24h cache window forcing `SqlFallback`
/// (`FallbackReason::OutOfWindow`) over a cross-shard-split corpus returns
/// exactly the expected result — the `distributed_product_mode='local'`
/// rewrite this issue adds is what keeps the identical query shape from
/// AC3 from being denied here. The hist fetch is implicitly proven (the
/// dual-read always dispatches it, over the SAME settings; it would 288
/// identically without the fix).
#[tokio::test]
async fn engine_returns_exact_samples_across_shards_via_the_local_product_mode_fix() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_fallback_positive");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard2 = ChClient::new(shard2_config("default"))
        .await
        .expect("connect shard2");

    let metric_name = "cluster_fallback_positive_metric";
    let fps: Vec<u64> = (1..=40).collect();
    let bucket = historical_bucket();
    seed_dist(db, metric_name, &fps, bucket).await;

    let shard1_local = ChClient::new(shard1_config("default"))
        .await
        .expect("connect shard1 (local reads)");
    wait_for_cross_shard_split(&shard1_local, &shard2, db, metric_name, &fps).await;

    let cache_client = ChClient::new(shard1_config(db))
        .await
        .expect("connect cache client");
    let engine_client = ChClient::new(shard1_config(db))
        .await
        .expect("connect engine client");
    let cache = Arc::new(LabelCache::new(cache_client, cache_config_dist(db)));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config_dist(db));
    let expr = parse(&format!("count by (job) ({metric_name})")).expect("parse");
    let params = MetricQueryParams {
        start_ms: bucket,
        end_ms: bucket,
        step_ms: 0,
        peer_view: None,
    };
    let (result, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("query_explained must succeed under the local-product-mode fix");

    // Proves the fallback path (not the cache-hit path) actually ran: the
    // selector's lookup (issue #980 part 2) nests the `_dist` series table
    // inside a `_dist` labels read, exactly the double-distributed shape
    // AC3 pins as denied without the fix.
    let resolution_stage = stage(&explain, "series_resolution");
    assert!(
        resolution_stage.sql.contains("FROM metric_labels_dist")
            && resolution_stage.sql.contains("FROM metric_series_dist"),
        "expected the lookup naming metric_series_dist, got: {}",
        resolution_stage.sql
    );
    // The lookup listed every series, so the read that follows names them.
    assert_eq!(
        resolution_stage.note.as_deref(),
        Some(format!("OutOfWindow; label lookup: {} series", fps.len()).as_str()),
        "the lookup's series count"
    );
    assert!(
        resolution_stage
            .note
            .as_deref()
            .is_some_and(|n| n.contains("OutOfWindow")),
        "expected the OutOfWindow fallback reason, got: {resolution_stage:#?}"
    );

    match result {
        QueryResult::Vector(found) => {
            assert_eq!(found.len(), 1, "one job=api group, got {found:?}");
            assert_eq!(
                found[0].labels,
                vec![("job".to_string(), "api".to_string())]
            );
            assert_eq!(
                found[0].value,
                fps.len() as f64,
                "count by (job) must count every one of the {} seeded cross-shard series",
                fps.len()
            );
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    // Issue #988: by a regex that fits the one name, over both shards too.
    let selected = r#"{__name__=~"cluster_fallback_pos.*",job="api"}"#;
    for aggregate in ["sum by (job)", "count by (job)", "max by (job)"] {
        let matched = format!("{aggregate} ({selected})");
        let plain = format!("{aggregate} ({metric_name}{{job=\"api\"}})");
        let [by_match, by_name] = [&matched, &plain].map(|query| {
            let expr = parse(query).expect("parse");
            let (engine, params) = (&engine, &params);
            async move { engine.query_explained(&no_tenant(), &expr, params).await }
        });
        let (got, _, explain) = by_match.await.expect("answers");
        assert_eq!(
            stage(&explain, "series_resolution").note.as_deref(),
            Some(format!("OutOfWindow; label lookup: {} series", fps.len()).as_str()),
            "{matched}"
        );
        let (want, ..) = by_name.await.expect("answers");
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{matched}");
    }

    drop_database(&shard1_bootstrap, db).await;
}

/// The lists of a dashboard, for a pattern on the name and hours that the
/// label cache does not hold. Each shard has a series with a name, a label
/// and a value that the other has not, so a list of one shard alone lacks
/// something.
#[tokio::test]
async fn lists_for_a_pattern_on_the_name_answer_on_the_cluster() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_name_pattern");
    let shard1_bootstrap = init_clustered_db(db).await;
    let bucket = historical_bucket();
    let of_shard = [
        ("http_errors", r#"{"disk":"d1","job":"api"}"#, 1),
        ("http_requests", r#"{"job":"web","rack":"r2"}"#, 2),
    ];
    for (cfg, (metric_name, labels, fingerprint)) in [shard1_config(db), shard2_config(db)]
        .into_iter()
        .zip(of_shard)
    {
        let shard = ChClient::new(cfg).await.expect("connect a shard");
        let series = [(metric_name, fingerprint), ("up", fingerprint + 10)].map(
            |(metric_name, fingerprint)| SeedSeriesRow {
                metric_name: metric_name.to_string(),
                fingerprint,
                unix_milli: bucket,
                labels: labels.to_string(),
            },
        );
        shard
            .insert_block("metric_series", &activity_rows(&series))
            .await
            .expect("seed a shard's series");
        shard
            .insert_block("metric_labels", &label_rows(&series))
            .await
            .expect("seed a shard's labels");
    }

    let [cache_client, engine_client] = [
        ChClient::new(shard1_config(db)),
        ChClient::new(shard1_config(db)),
    ];
    let cache = Arc::new(LabelCache::new(
        cache_client.await.expect("connect cache client"),
        cache_config_dist(db),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(
        engine_client.await.expect("connect engine client"),
        cache,
        engine_config_dist(db),
    );

    // {__name__=~"http_.*"}
    let filters = [pulsus_read::DiscoveryFilter {
        metric_name: None,
        name_matchers: vec![pulsus_read::LabelMatcher {
            key: "__name__".to_string(),
            op: pulsus_read::MatchOp::Re,
            value: "http_.*".to_string(),
        }],
        matchers: Vec::new(),
    }];
    let window = DataWindow {
        start_ms: bucket,
        end_ms: bucket,
    };
    let tenant = no_tenant();
    let labels = engine.label_names(&tenant, &filters, window, None).await;
    let names = engine.label_values(&tenant, "__name__", &filters, window, None);
    let jobs = engine.label_values(&tenant, "job", &filters, window, None);
    let lists = [
        ("labels", labels),
        ("names", names.await),
        ("values of job", jobs.await),
    ];
    let got = lists.map(|(list, answer)| (list, answer.map_err(|error| error.to_string())));
    let want = |texts: &[&str]| {
        let texts: Vec<String> = texts.iter().map(|text| text.to_string()).collect();
        Ok((texts, false))
    };
    assert_eq!(
        got,
        [
            ("labels", want(&["__name__", "disk", "job", "rack"])),
            ("names", want(&["http_errors", "http_requests"])),
            ("values of job", want(&["api", "web"])),
        ]
    );
    let series = engine.series(&tenant, &filters, window, None).await;
    let of_labels = |labels: &[(&str, &str)]| -> Vec<(String, String)> {
        let pairs = labels.iter();
        pairs
            .map(|(label, value)| (label.to_string(), value.to_string()))
            .collect()
    };
    assert_eq!(
        series.expect("the series are listed"),
        (
            vec![
                of_labels(&[("__name__", "http_errors"), ("disk", "d1"), ("job", "api")]),
                of_labels(&[
                    ("__name__", "http_requests"),
                    ("job", "web"),
                    ("rack", "r2")
                ]),
            ],
            false
        )
    );

    drop_database(&shard1_bootstrap, db).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct C1Row {
    fingerprint: u128,
    labels: String,
}

/// Runs `sql` wrapped to `fingerprint, labels` (`labels` empty where the
/// statement has none), in the order the rows arrive.
async fn c1_rows(
    client: &ChClient,
    sql: &str,
    has_labels: bool,
    settings: &QuerySettings,
) -> Result<Vec<(u128, String)>, ChError> {
    let labels = if has_labels { "toString(labels)" } else { "''" };
    let wrapped = format!(
        "SELECT toUInt128(fingerprint) AS fingerprint, {labels} AS labels FROM (\n{sql}\n)"
    )
    .replace('?', "??");
    let mut stream = client.query_stream::<C1Row>(&wrapped, settings).await?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row?;
        out.push((row.fingerprint, row.labels));
    }
    Ok(out)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct C1Name {
    metric_name: String,
}

/// Runs a names statement, in the order the rows arrive.
async fn c1_names(
    client: &ChClient,
    sql: &str,
    settings: &QuerySettings,
) -> Result<Vec<String>, ChError> {
    let sql = sql.replace('?', "??");
    let mut stream = client.query_stream::<C1Name>(&sql, settings).await?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row?.metric_name);
    }
    Ok(out)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct C1Count {
    rows: u64,
    fps: u64,
}

/// One shard's own rows of `table` for the C1 fingerprints.
async fn c1_local(shard: &ChClient, db: &str, table: &str) -> (u64, u64) {
    let sql = format!(
        "SELECT count() AS rows, uniqExact(fingerprint) AS fps FROM {db}.{table} \
         WHERE fingerprint BETWEEN 1 AND 45"
    );
    let mut stream = shard
        .query_stream::<C1Count>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("local {table}: {e}"));
    let row = stream.next().await.expect("one row").expect("decode");
    (row.rows, row.fps)
}

/// **C1 (issue #623): the label reads on a cluster are shard-local and
/// answer each series once.** Kind-2 rows go into each shard's own
/// `metric_landing`, so each shard's views write its own activity and label
/// rows, as production does: fingerprints 1-20 and 41-45 on shard 1, 21-40
/// on shard 2, and 21-25 on both. `status="500"` on 1-20, absent on 21-45,
/// `job="api"` everywhere. Over the `_dist` tables with
/// `distributed_product_mode = 'local'`, statements 1 to 3 for
/// `status!="500"` answer exactly 21-45, each once, with `{"job":"api"}`,
/// and the one name once. At default settings statement 2's nested
/// activity read is denied (288). Statement 1 alone is not: its lookup is a
/// scalar set (issue #913), and a scalar is not a distributed `IN`.
#[tokio::test]
async fn label_reads_are_shard_local_and_answer_each_series_once() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_own_labels");
    let shard1_bootstrap = init_clustered_db(db).await;
    let metric_name = "c1_metric";
    let bucket = historical_bucket();
    let labels_of = |fp: u64| {
        if fp <= 20 {
            r#"{"job":"api","status":"500"}"#
        } else {
            r#"{"job":"api"}"#
        }
    };
    let shard1_fps: Vec<u64> = (1..=20).chain(41..=45).chain(21..=25).collect();
    let shard2_fps: Vec<u64> = (21..=40).collect();
    let shard1 = ChClient::new(shard1_config(db))
        .await
        .expect("connect shard1");
    let shard2 = ChClient::new(shard2_config(db))
        .await
        .expect("connect shard2");
    for (shard, fps) in [(&shard1, &shard1_fps), (&shard2, &shard2_fps)] {
        let values = fps
            .iter()
            .map(|fp| {
                format!(
                    "({}, 2, '{metric_name}', {fp}, {bucket}, '{}', 0)",
                    now_ms(),
                    labels_of(*fp)
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        shard
            .execute(
                &format!(
                    "INSERT INTO metric_landing \
                     (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                     VALUES {values}"
                ),
                &QuerySettings::new(),
                Idempotency::NonIdempotent,
            )
            .await
            .expect("seed a shard's own metric_landing");
    }
    for (shard, want_rows, what) in [(&shard1, 30u64, "shard 1"), (&shard2, 20, "shard 2")] {
        for table in ["metric_series", "metric_labels"] {
            assert_eq!(
                c1_local(shard, db, table).await,
                (want_rows, want_rows),
                "{what}'s own {table} rows"
            );
        }
    }

    let window = DataWindow {
        start_ms: bucket,
        end_ms: bucket,
    };
    let matchers = vec![pulsus_read::LabelMatcher {
        key: "status".to_string(),
        op: pulsus_read::MatchOp::Neq,
        value: "500".to_string(),
    }];
    let named = pulsus_read::DiscoveryFilter {
        metric_name: Some(metric_name.to_string()),
        name_matchers: Vec::new(),
        matchers: matchers.clone(),
    };
    let unnamed = pulsus_read::DiscoveryFilter {
        metric_name: None,
        ..named.clone()
    };
    let (series, labels) = ("metric_series_dist", "metric_labels_dist");
    use pulsus_read::metrics::render::series;
    use pulsus_read::metrics::sql;
    let subquery =
        historical_series_subquery(&no_tenant(), series, labels, metric_name, window, &matchers);
    let resolution = series::historical_resolution_query(
        &no_tenant(),
        series,
        labels,
        metric_name,
        window,
        &matchers,
    );
    let discovery_named = sql::discovery_query(&no_tenant(), series, labels, &named, window);
    let discovery_unnamed = sql::discovery_query(&no_tenant(), series, labels, &unnamed, window);
    let names_unnamed =
        sql::discovery_distinct_names_query(&no_tenant(), series, labels, &unnamed, window);

    let want: Vec<(u128, String)> = (21..=45u128)
        .map(|fp| (fp, r#"{"job":"api"}"#.to_string()))
        .collect();
    let sorted = |mut rows: Vec<(u128, String)>| {
        rows.sort();
        rows
    };
    let local = QuerySettings::new().set("distributed_product_mode", "local");
    let mut got = c1_rows(&shard1, &subquery, false, &local)
        .await
        .unwrap_or_else(|e| panic!("historical_series_subquery: {e}\n{subquery}"));
    got.sort();
    got.dedup();
    assert_eq!(
        got.into_iter().map(|(fp, _)| fp).collect::<Vec<_>>(),
        (21..=45u128).collect::<Vec<_>>(),
        "historical_series_subquery, as a set"
    );
    for (what, sql_text, settings) in [
        ("historical_resolution_query", &resolution, &local),
        ("discovery_query named", &discovery_named, &local),
        ("discovery_query unnamed", &discovery_unnamed, &local),
    ] {
        let got = c1_rows(&shard1, sql_text, true, settings)
            .await
            .unwrap_or_else(|e| panic!("{what}: {e}\n{sql_text}"));
        assert_eq!(sorted(got), want, "{what}: 21-45, each once\n{sql_text}");
    }
    let names: Vec<String> = c1_names(&shard1, &names_unnamed, &local)
        .await
        .unwrap_or_else(|e| panic!("discovery_distinct_names_query: {e}\n{names_unnamed}"));
    assert_eq!(
        names,
        vec![metric_name.to_string()],
        "discovery_distinct_names_query: the one name, once\n{names_unnamed}"
    );
    match c1_rows(&shard1, &resolution, true, &QuerySettings::new()).await {
        Err(ChError::Server { code, .. }) => assert_eq!(code, 288, "{resolution}"),
        other => panic!(
            "the nested activity read at default settings must be denied (288), got {other:?}"
        ),
    }

    drop_database(&shard1_bootstrap, db).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeenRow {
    fingerprint: u128,
    first_seen: i64,
    last_seen: i64,
}

async fn seen_rows(client: &ChClient, sql: &str) -> Vec<(u128, i64, i64)> {
    let mut stream = client
        .query_stream::<SeenRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        out.push((row.fingerprint, row.first_seen, row.last_seen));
    }
    out
}

/// **C2 (issue #623): first and last seen span shards.** One series' kind-2
/// rows go into shard 1's `metric_landing` at hours 5 and 9 of a day and
/// into shard 2's at hours 2 and 7. Through `metric_labels_dist`,
/// `min(first_seen)` is hour 2 and `max(last_seen)` hour 9 by fingerprint,
/// before and after `OPTIMIZE FINAL` on each shard.
#[tokio::test]
async fn first_and_last_seen_span_shards() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_seen");
    let shard1_bootstrap = init_clustered_db(db).await;
    let hour_ms = ACTIVITY_BUCKET_MS;
    let day = (historical_bucket() / 86_400_000) * 86_400_000;
    let shard1 = ChClient::new(shard1_config(db))
        .await
        .expect("connect shard1");
    let shard2 = ChClient::new(shard2_config(db))
        .await
        .expect("connect shard2");
    for (shard, hours) in [(&shard1, [5i64, 9]), (&shard2, [2, 7])] {
        for hour in hours {
            shard
                .execute(
                    &format!(
                        "INSERT INTO metric_landing \
                         (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                         VALUES ({}, 2, 'c2_metric', 77, {}, '{{\"job\":\"api\"}}', 0)",
                        now_ms(),
                        day + hour * hour_ms
                    ),
                    &QuerySettings::new(),
                    Idempotency::NonIdempotent,
                )
                .await
                .expect("seed a shard's own metric_landing");
        }
    }
    let sql = "SELECT fingerprint, min(first_seen) AS first_seen, max(last_seen) AS last_seen \
               FROM metric_labels_dist WHERE fingerprint = 77 GROUP BY fingerprint";
    let want = vec![(77u128, day + 2 * hour_ms, day + 9 * hour_ms)];
    assert_eq!(seen_rows(&shard1, sql).await, want, "before the merge");
    for shard in [&shard1, &shard2] {
        shard
            .execute(
                "OPTIMIZE TABLE metric_labels FINAL",
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("merge a shard's lookup");
    }
    assert_eq!(
        seen_rows(&shard1, sql).await,
        want,
        "after OPTIMIZE FINAL on each shard"
    );

    drop_database(&shard1_bootstrap, db).await;
}

/// Issue #623: a series is an activity row in `metric_series` and its label
/// set, once, in `metric_labels`.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedActivityRow {
    org_id: String,
    day: u16,
    fingerprint: u128,
    metric_name: String,
    hours: u32,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedLabelRow {
    org_id: String,
    metric_name: String,
    fingerprint: u128,
    labels: String,
    first_seen: i64,
    last_seen: i64,
}

fn activity_rows(rows: &[SeedSeriesRow]) -> Vec<SeedActivityRow> {
    rows.iter()
        .map(|seed| SeedActivityRow {
            org_id: String::new(),
            day: seed.unix_milli.div_euclid(86_400_000) as u16,
            fingerprint: seed.fingerprint,
            metric_name: seed.metric_name.clone(),
            hours: 1u32 << (seed.unix_milli.rem_euclid(86_400_000) / 3_600_000),
        })
        .collect()
}

fn label_rows(rows: &[SeedSeriesRow]) -> Vec<SeedLabelRow> {
    rows.iter()
        .map(|seed| SeedLabelRow {
            org_id: String::new(),
            metric_name: seed.metric_name.clone(),
            fingerprint: seed.fingerprint,
            labels: seed.labels.clone(),
            first_seen: seed.unix_milli,
            last_seen: seed.unix_milli,
        })
        .collect()
}

/// The label rows go into every shard's local table. In production the
/// view writes a series' label row on the node that writes its activity
/// row; the activity rows here are placed by the routing wrapper's sharding
/// key instead, so every shard is given every label set, which is the
/// superset a shard-local read can always find its series' labels in.
async fn seed_labels_on_every_shard(db: &str, rows: &[SeedSeriesRow]) {
    let labels = label_rows(rows);
    for cfg in [shard1_config(db), shard2_config(db)] {
        let shard = ChClient::new(cfg).await.expect("connect a shard");
        shard
            .insert_block("metric_labels", &labels)
            .await
            .expect("seed metric_labels on a shard");
    }
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

// ---------------------------------------------------------------------------
// #603 follow-up: the answer pins on metrics reads, under a profile that
// would change the answer. The engine connects as a user whose own settings
// carry the profile value, so the engine's pins are what overrides it.
// ---------------------------------------------------------------------------

/// A user on shard 1 whose own settings carry `settings`.
async fn profile_user(admin: &ChClient, db: &str, suffix: &str, settings: &str) -> String {
    let user = format!("{db}_{suffix}");
    for stmt in [
        format!("DROP USER IF EXISTS {user}"),
        format!("CREATE USER {user} IDENTIFIED WITH no_password SETTINGS {settings}"),
        format!("GRANT SELECT ON {db}.* TO {user}"),
    ] {
        admin
            .execute(&stmt, &QuerySettings::new(), Idempotency::Idempotent)
            .await
            .unwrap_or_else(|e| panic!("{e}\n{stmt}"));
    }
    user
}

async fn drop_user(admin: &ChClient, user: &str) {
    admin
        .execute(
            &format!("DROP USER IF EXISTS {user}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop the profile user");
}

/// A client on shard 1, bound to `db`, as `user`.
async fn client_as(db: &str, user: &str) -> ChClient {
    ChClient::new(ChConnConfig {
        user: user.to_string(),
        ..shard1_config(db)
    })
    .await
    .expect("connect as the profile user")
}

/// The one `n` a statement answers.
async fn single_count(client: &ChClient, sql: &str) -> u64 {
    let mut stream = client
        .query_stream::<CountRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let count = stream
        .next()
        .await
        .expect("one row")
        .unwrap_or_else(|e| panic!("{e}\n{sql}"))
        .row_count;
    assert!(stream.next().await.is_none(), "one row from {sql}");
    count
}

/// The answer as `(labels, value)` pairs, for a vector.
fn vector_of(result: &QueryResult) -> Vec<(Vec<(String, String)>, f64)> {
    match result {
        QueryResult::Vector(v) => v.iter().map(|s| (s.labels.clone(), s.value)).collect(),
        other => panic!("expected Vector, got {other:?}"),
    }
}

/// **LMP.** A metrics read answers completely over split placement under a
/// profile that prunes shards by the sharding key.
#[tokio::test]
async fn a_metrics_read_answers_completely_over_split_placement_under_a_pruning_profile() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_prune");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard1 = ChClient::new(shard1_config(db))
        .await
        .expect("connect shard1");
    let shard2 = ChClient::new(shard2_config(db))
        .await
        .expect("connect shard2");
    let at_ms = now_ms();
    let series = |at: i64| {
        format!(
            "({}, 2, 'lmp_metric', 88, {at}, '{{\"job\":\"api\"}}', 0, 0)",
            now_ms()
        )
    };
    let sample = |at: i64| format!("({}, 0, 'lmp_metric', 88, {at}, '', 0, 1)", now_ms());
    for (shard, rows) in [
        (
            &shard1,
            vec![
                series(at_ms - 120_000),
                sample(at_ms - 120_000),
                sample(at_ms - 60_000),
            ],
        ),
        (
            &shard2,
            vec![series(at_ms - 120_000), sample(at_ms - 90_000)],
        ),
    ] {
        shard
            .execute(
                &format!(
                    "INSERT INTO metric_landing \
                     (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type, value) \
                     VALUES {}",
                    rows.join(", ")
                ),
                &QuerySettings::new(),
                Idempotency::NonIdempotent,
            )
            .await
            .expect("seed a shard's own metric_landing");
    }
    // F7: the placement.
    let local = "SELECT toUInt64(count()) AS n FROM metric_samples";
    assert_eq!(
        single_count(&shard1, local).await,
        2,
        "shard 1's own samples"
    );
    assert_eq!(
        single_count(&shard2, local).await,
        1,
        "shard 2's own samples"
    );

    let user = profile_user(
        &shard1_bootstrap,
        db,
        "prune",
        "optimize_skip_unused_shards = 1",
    )
    .await;
    // P5: the profile prunes on this server.
    let pruned = single_count(
        &client_as(db, &user).await,
        &format!(
            "SELECT toUInt64(count()) AS n FROM {db}.metric_samples_dist WHERE fingerprint IN (88)"
        ),
    )
    .await;
    assert!(
        pruned == 2 || pruned == 1,
        "the profile must prune to the hash owner on this server, got {pruned}"
    );

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(db))
            .await
            .expect("connect cache client"),
        cache_config_dist(db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let expr = parse("sum(count_over_time(lmp_metric[10m]))").expect("parse");
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    // C6: the default user.
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(db))
            .await
            .expect("connect engine client"),
        Arc::clone(&cache),
        engine_config_dist(db),
    );
    let (result, _) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("the control read answers");
    assert_eq!(
        vector_of(&result),
        vec![(Vec::new(), 3.0)],
        "the control reads both shards"
    );

    // G7: the profile user.
    let engine = MetricsEngine::new(
        client_as(db, &user).await,
        Arc::clone(&cache),
        engine_config_dist(db),
    );
    let (result, _) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("the read answers under the pruning profile");
    assert_eq!(
        vector_of(&result),
        vec![(Vec::new(), 3.0)],
        "G7: a metrics read must reach every shard whatever the profile says"
    );

    drop_user(&shard1_bootstrap, &user).await;
    drop_database(&shard1_bootstrap, db).await;
}

/// **LM.** With shard 2's `metric_samples` gone, a metrics read fails unless
/// the option allows a partial answer — and a profile alone does not.
#[tokio::test]
async fn a_metrics_read_with_a_shard_down_fails_unless_the_option_allows_a_partial_answer() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_down");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard2 = ChClient::new(shard2_config("default"))
        .await
        .expect("connect shard2");
    let metric_name = "cluster_down_metric";
    let fps: Vec<u64> = (1..=40).collect();
    let bucket = historical_bucket();
    seed_dist(db, metric_name, &fps, bucket).await;
    let shard1_local = ChClient::new(shard1_config("default"))
        .await
        .expect("connect shard1 (local reads)");
    wait_for_cross_shard_split(&shard1_local, &shard2, db, metric_name, &fps).await;

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(db))
            .await
            .expect("connect cache client"),
        cache_config_dist(db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let n1 = single_count(
        &shard1_local,
        &format!("SELECT toUInt64(uniqExact(fingerprint)) AS n FROM {db}.metric_samples"),
    )
    .await;
    assert!(
        0 < n1 && n1 < 40,
        "the fixture is split: shard 1 holds {n1} of 40"
    );

    // K2: shard 2 loses `metric_samples` alone.
    shard2
        .execute(
            &format!("DROP TABLE {db}.metric_samples SYNC"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop shard 2's metric_samples");
    let user = profile_user(
        &shard1_bootstrap,
        db,
        "skipdown",
        "skip_unavailable_shards = 1",
    )
    .await;

    // P2: the profile gives a silent partial answer on this server.
    let partial = single_count(
        &client_as(db, &user).await,
        &format!("SELECT toUInt64(uniqExact(fingerprint)) AS n FROM {db}.metric_samples_dist"),
    )
    .await;
    assert_eq!(
        partial, n1,
        "the profile must skip the missing table on this server"
    );

    let expr = parse(&format!("count by (job) ({metric_name})")).expect("parse");
    let params = MetricQueryParams {
        start_ms: bucket,
        end_ms: bucket,
        step_ms: 0,
        peer_view: None,
    };
    let engine_as = |client: ChClient, skip: bool| {
        MetricsEngine::new(
            client,
            Arc::clone(&cache),
            MetricsConfig {
                skip_unavailable_shards: skip,
                ..engine_config_dist(db)
            },
        )
    };

    // C3: the default user, option off.
    let control = engine_as(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        false,
    )
    .query(&no_tenant(), &expr, &params)
    .await;
    assert!(control.is_err(), "the control must fail: {control:?}");

    // G3: the profile user, option off.
    let got = engine_as(client_as(db, &user).await, false)
        .query(&no_tenant(), &expr, &params)
        .await;
    assert!(
        got.is_err(),
        "G3: with the option off the read must fail whatever the profile says, got {got:?}"
    );

    // G4: the default user, option on.
    let (result, _) = engine_as(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        true,
    )
    .query(&no_tenant(), &expr, &params)
    .await
    .expect("G4: with the option on the read answers from the other shard");
    assert_eq!(
        vector_of(&result),
        vec![(vec![("job".to_string(), "api".to_string())], n1 as f64)],
        "G4: the series whose samples are on shard 1"
    );

    drop_user(&shard1_bootstrap, &user).await;
    drop_database(&shard1_bootstrap, db).await;
}

/// The value of a one-series instant vector, or `None` when it is empty.
fn single_value(result: &QueryResult) -> Option<f64> {
    match result {
        QueryResult::Vector(v) if v.len() == 1 => Some(v[0].value),
        QueryResult::Vector(v) if v.is_empty() => None,
        other => panic!("expected a vector of at most one series, got {other:?}"),
    }
}

/// **2-L5 (issue #494 part 1b): a series' samples and its registration land
/// on one shard whichever server received them**, so the `SqlFallback` read,
/// which pairs them shard by shard, counts every sample. Block 1, the
/// registration and a sample, goes through shard 1's server; block 2, a later
/// sample alone, through shard 2's.
#[tokio::test]
async fn a_series_landed_through_two_servers_is_read_whole_by_the_fallback() {
    skip_unless_live!();
    use pulsus_write::{MetricLandingRow, MetricPoint, MetricWriterTables, SeriesRef};

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_fallback_routed");
    let shard1_bootstrap = init_clustered_db(db).await;
    let metric_name = "routed_landing_fallback_metric";
    let name: Arc<str> = Arc::from(metric_name);
    let fingerprint = pulsus_model::Fingerprint::from_raw(777);
    let at_ms = historical_bucket();
    let org: Arc<str> = Arc::from("");
    let received_ms = now_ms();
    let series = SeriesRef {
        metric_name: name.clone(),
        fingerprint,
        labels: pulsus_model::LabelSet::from_normalized([("job".to_string(), "api".to_string())]).0,
    };
    let sample = |unix_milli: i64| {
        MetricLandingRow::float_sample(
            &org,
            received_ms,
            &MetricPoint {
                metric_name: name.clone(),
                fingerprint,
                unix_milli,
                value: 1.0,
            },
        )
    };
    let block1 = vec![
        MetricLandingRow::series(&org, received_ms, &series, at_ms, 0),
        sample(at_ms),
    ];
    let block2 = vec![sample(at_ms + 15_000)];
    let table = MetricWriterTables::landing_for(Some("_dist")).landing;
    for (config, block, token) in [
        (shard1_config(db), &block1, "routed-fallback-1"),
        (shard2_config(db), &block2, "routed-fallback-2"),
    ] {
        ChClient::new(config)
            .await
            .expect("connect")
            .insert_block_with(
                &table,
                block,
                &QuerySettings::landing_insert(token, 1_048_576),
            )
            .await
            .expect("the landing insert commits");
    }
    // Each block was written on one live replica of its shard; the reads
    // below may be served by another, so every replica catches up first.
    for table in [
        "metric_samples",
        "metric_series",
        "metric_labels",
        "metric_label_index",
    ] {
        shard1_bootstrap
            .execute(
                &format!("SYSTEM SYNC REPLICA ON CLUSTER '{CLUSTER_NAME}' {db}.{table}"),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("sync {table}: {e}"));
    }

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cache_config_dist(db),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cache,
        engine_config_dist(db),
    );
    let params = MetricQueryParams {
        start_ms: at_ms + 60_000,
        end_ms: at_ms + 60_000,
        step_ms: 0,
        peer_view: None,
    };
    // The named selector resolves through `SqlFallback` (the label cache's
    // window does not reach two days back) and pairs samples with series
    // shard by shard; the name-less one resolves through the label index.
    // Both must count both samples.
    for (query, fallback) in [
        (format!("count_over_time({metric_name}[10m])"), true),
        (r#"count_over_time({job="api"}[10m])"#.to_string(), false),
    ] {
        let expr = parse(&query).expect("parse");
        let (result, _annotations, explain) = engine
            .query_explained(&no_tenant(), &expr, &params)
            .await
            .expect("the query answers");
        if fallback {
            // Issue #980 part 2: the selector's lookup reads the series
            // tables; its read names the series it found.
            let resolution = stage(&explain, "series_resolution");
            assert!(
                resolution.sql.contains("FROM metric_series_dist"),
                "{query}: the lookup: {}",
                resolution.sql
            );
            assert_eq!(
                resolution.note.as_deref(),
                Some("OutOfWindow; label lookup: 1 series"),
                "{query}: the lookup listed the series"
            );
            assert!(
                resolution
                    .note
                    .as_deref()
                    .is_some_and(|n| n.contains("OutOfWindow")),
                "{query}: the OutOfWindow reason: {resolution:#?}"
            );
        }
        assert_eq!(single_value(&result), Some(2.0), "{query}: both samples");
    }

    drop_database(&shard1_bootstrap, db).await;
}

// ---------------------------------------------------------------------------
// Issue #880: the label cache's feed over the cluster.
// ---------------------------------------------------------------------------

/// A fingerprint from `from` up whose rows the landing wrapper's key,
/// `cityHash64(fingerprint)`, sends to shard `shard` (1 or 2). The test
/// asserts the placement afterwards by reading each shard's own table.
async fn fingerprint_for_shard(client: &ChClient, shard: u64, from: u64) -> u128 {
    let count = single_count(
        client,
        &format!(
            "SELECT toUInt64(number) AS n FROM numbers({from}, 256) \
             WHERE cityHash64(toUInt128(number)) % 2 = {} LIMIT 1",
            shard - 1
        ),
    )
    .await;
    u128::from(count)
}

/// One series' registration through `metric_landing_dist`, sent on to its
/// shard before the insert returns.
async fn register_through_the_wrapper(
    db: &str,
    metric_name: &str,
    fingerprint: u128,
    labels: &str,
) {
    let now = now_ms();
    let bucket = now - now.rem_euclid(ACTIVITY_BUCKET_MS);
    let client = ChClient::new(shard1_config(db)).await.expect("connect");
    let sql = format!(
        "INSERT INTO metric_landing_dist \
         (received_ms, kind, metric_name, fingerprint, unix_milli, labels) \
         VALUES ({now}, 2, '{metric_name}', {fingerprint}, {bucket}, '{labels}')"
    );
    client
        .execute(
            &sql,
            &QuerySettings::new().set("distributed_foreground_insert", 1u64),
            Idempotency::NonIdempotent,
        )
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    shard1_bootstrap_sync(db).await;
}

/// The label text of a `{job="api"}` series.
const JOB_API: &str = r#"{"job":"api"}"#;

/// **C6 (issue #904 part 6): a pushed aggregate over a name-less selector
/// reads both shards in its one statement**, and judges the cap on the
/// series of both.
#[tokio::test]
async fn a_pushed_name_less_aggregate_over_two_shards() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_c6");
    let shard1_bootstrap = init_clustered_db(db).await;
    let at_ms = now_ms() / 60_000 * 60_000;
    let mut fps: Vec<u128> = Vec::new();
    for shard in [1u64, 2] {
        let first = fingerprint_for_shard(&shard1_bootstrap, shard, 904_600).await;
        let first_u64 = u64::try_from(first).expect("a small id");
        let second = fingerprint_for_shard(&shard1_bootstrap, shard, first_u64 + 1).await;
        fps.extend([first, second]);
    }
    let writer = ChClient::new(shard1_config(db)).await.expect("connect");
    for (nth, fp) in fps.iter().enumerate() {
        let i = nth + 1;
        register_through_the_wrapper(
            db,
            "c6_total",
            *fp,
            &format!(r#"{{"grp":"0","job":"c6","s":"{i}"}}"#),
        )
        .await;
        let sql = format!(
            "INSERT INTO metric_landing_dist \
             (received_ms, kind, metric_name, fingerprint, unix_milli, value) VALUES \
             ({now}, 0, 'c6_total', {fp}, {first_ms}, 0), ({now}, 0, 'c6_total', {fp}, {second_ms}, {value})",
            now = now_ms(),
            first_ms = at_ms - 120_000,
            second_ms = at_ms - 60_000,
            value = 60 * i
        );
        writer
            .execute(
                &sql,
                &QuerySettings::new().set("distributed_foreground_insert", 1u64),
                Idempotency::NonIdempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    }
    for table in [
        "metric_samples",
        "metric_series",
        "metric_labels",
        "metric_label_index",
    ] {
        shard1_bootstrap
            .execute(
                &format!("SYSTEM SYNC REPLICA ON CLUSTER '{CLUSTER_NAME}' {db}.{table}"),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("sync {table}: {e}"));
    }
    for (shard, config) in [(1u64, shard1_config(db)), (2, shard2_config(db))] {
        let client = ChClient::new(config).await.expect("connect");
        let held = single_count(
            &client,
            &format!(
                "SELECT toUInt64(count()) AS n FROM metric_samples WHERE fingerprint IN ({})",
                fps.iter()
                    .map(u128::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )
        .await;
        assert_eq!(held, 4, "shard {shard} holds two series' samples");
    }

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cache_config_dist(db),
    ));
    let params = MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    };
    let node = ChClient::new(shard1_config("default"))
        .await
        .expect("connect");
    // One request: its answer, and the statements it initiated.
    let (params, node, cache) = (&params, &node, &cache);
    let ask = |query: String, cap: u64| {
        let cache = Arc::clone(cache);
        async move {
            let comment = format!("{db}_c6_{}_{}", now_ms(), query.len());
            let engine = MetricsEngine::new(
                ChClient::new(shard1_config(db)).await.expect("connect"),
                cache,
                MetricsConfig {
                    cache_max_series: cap,
                    ..engine_config_dist(db)
                },
            )
            .with_query_log_comment(comment.as_str());
            let expr = parse(&query).expect("parse");
            let got = engine.query(&no_tenant(), &expr, params).await;
            settle_query_log(&[node], &format!("log_comment = '{comment}'"), 1).await;
            let sent = single_count(
                node,
                &format!(
                    "SELECT toUInt64(uniqExact(query_id)) AS n FROM system.query_log \
                     WHERE is_initial_query AND type = 'QueryFinish' \
                       AND log_comment = '{comment}'"
                ),
            )
            .await;
            // A node's series are looked up first; one over the cap sends the
            // lookup alone.
            let want = if got.is_ok() { 2 } else { 1 };
            assert_eq!(sent, want, "{query}: the request's statements");
            got.map(|(result, _)| result)
        }
    };

    let count = ask(r#"count by (grp) ({job="c6"})"#.to_string(), 50_000)
        .await
        .expect("the count answers");
    assert_eq!(
        vector_of(&count),
        vec![(vec![("grp".to_string(), "0".to_string())], 4.0)]
    );
    let sum = ask(r#"sum(rate({job="c6"}[5m]))"#.to_string(), 50_000)
        .await
        .expect("the sum answers");
    let sum = single_value(&sum).expect("one value");
    let mut parts = 0.0;
    for i in 1..=4 {
        let one = ask(format!(r#"sum(rate({{job="c6", s="{i}"}}[5m]))"#), 50_000)
            .await
            .expect("one series answers");
        let one = single_value(&one).expect("one value");
        assert!(one > 0.0, "series {i}: {one}");
        parts += one;
    }
    assert!(sum > 0.0, "{sum}");
    assert!(
        ((sum - parts) / parts).abs() <= 1e-12,
        "{sum} against the parts' {parts}"
    );
    for query in [
        r#"count by (grp) ({job="c6"})"#,
        r#"sum(rate({job="c6"}[5m]))"#,
    ] {
        match ask(query.to_string(), 3).await {
            Err(ReadError::NamelessSelectorUnresolvable { reason }) => assert!(
                reason.contains("OverCardinality { matched: 4, cap: 3 }"),
                "{query}: {reason}"
            ),
            Err(other) => panic!("{query}: expected OverCardinality, got {other:?}"),
            Ok(_) => panic!("{query}: expected OverCardinality, got an answer"),
        }
    }

    drop_database(&shard1_bootstrap, db).await;
}

/// Every replica catches up on the landing table and the lookup it fills.
async fn shard1_bootstrap_sync(db: &str) {
    let client = ChClient::new(shard1_config("default"))
        .await
        .expect("connect");
    for table in ["metric_landing", "metric_labels"] {
        client
            .execute(
                &format!("SYSTEM SYNC REPLICA ON CLUSTER '{CLUSTER_NAME}' {db}.{table}"),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("sync {table}: {e}"));
    }
}

/// How many of `fingerprint`'s landing rows a shard holds in its own table.
async fn landing_rows_on(shard: &ChClient, fingerprint: u128) -> u64 {
    single_count(
        shard,
        &format!(
            "SELECT toUInt64(count()) AS n FROM metric_landing WHERE fingerprint = {fingerprint}"
        ),
    )
    .await
}

/// The window up to `end_ms`, ten minutes long.
fn recent_window(end_ms: i64) -> DataWindow {
    DataWindow {
        start_ms: end_ms - 600_000,
        end_ms,
    }
}

/// **T9 (issue #880): the feed reads every shard.** A on shard 1, built;
/// B registered through the wrapper onto shard 2; the next pass, a feed,
/// finds B.
#[tokio::test]
async fn the_feed_reads_every_shard() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_label_feed_shards");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard1 = ChClient::new(shard1_config(db)).await.expect("connect");
    let shard2 = ChClient::new(shard2_config(db)).await.expect("connect");
    let first_id = fingerprint_for_shard(&shard1, 1, 1_000).await;
    let second_id = fingerprint_for_shard(&shard1, 2, 2_000).await;

    register_through_the_wrapper(db, "feed_shards_a", first_id, JOB_API).await;
    let cache = LabelCache::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cache_config_dist(db),
    );
    cache.refresh().await.expect("the build");

    register_through_the_wrapper(db, "feed_shards_b", second_id, JOB_API).await;
    assert_eq!(
        (
            landing_rows_on(&shard1, first_id).await,
            landing_rows_on(&shard2, first_id).await
        ),
        (1, 0),
        "A is on shard 1"
    );
    assert_eq!(
        (
            landing_rows_on(&shard1, second_id).await,
            landing_rows_on(&shard2, second_id).await
        ),
        (0, 1),
        "B is on shard 2"
    );
    let before = now_ms();
    cache.refresh().await.expect("the feed");
    match cache.resolve(&no_tenant(), "feed_shards_b", &[], recent_window(before)) {
        Resolution::Fingerprints(fps) => assert!(
            fps.contains(&pulsus_model::Fingerprint::from_raw(second_id)),
            "the feed read shard 2: {fps:?}"
        ),
        other => panic!("expected the cache to answer, got {other:?}"),
    }

    drop_database(&shard1_bootstrap, db).await;
}

/// **T11 (issue #880): a shard unreadable past the overlap loses no
/// series.** The cache connects as a user whose own settings skip an
/// unavailable shard. B lands on shard 2; three seconds later, past the
/// two-second overlap, shard 2's `metric_landing` is detached, which the
/// pinned `skip_unavailable_shards_mode` counts as an unavailable shard.
/// The pass fails and keeps its header; once the table is back, the next
/// pass reads from the old watermark and finds B.
#[tokio::test]
async fn a_shard_unreadable_past_the_overlap_loses_no_series() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_label_feed_down");
    let shard1_bootstrap = init_clustered_db(db).await;
    let shard1 = ChClient::new(shard1_config(db)).await.expect("connect");
    let shard2 = ChClient::new(shard2_config(db)).await.expect("connect");
    let first_id = fingerprint_for_shard(&shard1, 1, 3_000).await;
    let second_id = fingerprint_for_shard(&shard1, 2, 4_000).await;
    let user = profile_user(
        &shard1_bootstrap,
        db,
        "feedskip",
        "skip_unavailable_shards = 1",
    )
    .await;

    register_through_the_wrapper(db, "feed_down_a", first_id, JOB_API).await;
    let cache = LabelCache::new(
        client_as(db, &user).await,
        LabelCacheConfig {
            feed_overlap_ms: 2_000,
            ..cache_config_dist(db)
        },
    );
    cache.refresh().await.expect("the build");

    register_through_the_wrapper(db, "feed_down_b", second_id, JOB_API).await;
    assert_eq!(
        landing_rows_on(&shard2, second_id).await,
        1,
        "B is on shard 2"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    shard2
        .execute(
            &format!("DETACH TABLE {db}.metric_landing"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("detach shard 2's metric_landing");

    let header = cache.header_for_test(&no_tenant());
    let failed = cache.refresh().await;
    let header_after = cache.header_for_test(&no_tenant());
    shard2
        .execute(
            &format!("ATTACH TABLE {db}.metric_landing"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("attach shard 2's metric_landing");
    assert!(
        failed.is_err(),
        "a pass that cannot read shard 2 fails: {failed:?}"
    );
    assert_eq!(
        (header_after.0, header_after.2),
        (header.0, header.2),
        "the failed pass keeps the generation and the watermark"
    );

    let before = now_ms();
    cache
        .refresh()
        .await
        .expect("the pass after the table is back");
    assert_eq!(
        cache.resolve(&no_tenant(), "feed_down_b", &[], recent_window(before)),
        Resolution::Fingerprints(vec![pulsus_model::Fingerprint::from_raw(second_id)]),
        "the next pass read B"
    );

    drop_user(&shard1_bootstrap, &user).await;
    drop_database(&shard1_bootstrap, db).await;
}

// ---------------------------------------------------------------------------
// Issue #913: statement 1's lookup is one scalar set, computed once on the
// server that received the statement and sent to each shard as a set.
// ---------------------------------------------------------------------------

/// The C1 fixture: `c913_total`, 8 series `{k="v<s%2>", i="<s>"}` under the
/// writers' own IDs, landed through the routing wrapper, sampled every 15 s
/// over the 2 h up to the returned anchor with value `(s+1)·n` at sample `n`,
/// each registered once per hour it is sampled in. Asserts both shards hold
/// a `k="v0"` series.
async fn c913_fixture(db: &str) -> i64 {
    use pulsus_write::{MetricLandingRow, MetricPoint, MetricWriterTables, SeriesRef};

    let received_ms = now_ms();
    let at_ms = received_ms.div_euclid(60_000) * 60_000 - 120_000;
    let org: Arc<str> = Arc::from("");
    let name: Arc<str> = Arc::from("c913_total");
    let times: Vec<i64> = (0..480)
        .map(|n| at_ms - 7_200_000 + 15_000 * (n + 1))
        .collect();
    let mut buckets: Vec<i64> = times
        .iter()
        .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
        .collect();
    buckets.dedup();
    let mut rows = Vec::new();
    let mut v0 = Vec::new();
    for series_number in 0..8u64 {
        let (labels, _) = pulsus_model::LabelSet::from_normalized([
            ("i".to_string(), series_number.to_string()),
            ("k".to_string(), format!("v{}", series_number % 2)),
        ]);
        let fingerprint = pulsus_model::series_fingerprint(&name, &labels);
        if series_number % 2 == 0 {
            v0.push(format!("{fingerprint:?}"));
        }
        let series = SeriesRef {
            metric_name: name.clone(),
            fingerprint,
            labels,
        };
        for &bucket in &buckets {
            rows.push(MetricLandingRow::series(
                &org,
                received_ms,
                &series,
                bucket,
                0,
            ));
        }
        for (nth, &at) in times.iter().enumerate() {
            rows.push(MetricLandingRow::float_sample(
                &org,
                received_ms,
                &MetricPoint {
                    metric_name: name.clone(),
                    fingerprint,
                    unix_milli: at,
                    value: (series_number + 1) as f64 * nth as f64,
                },
            ));
        }
    }
    let table = MetricWriterTables::landing_for(Some("_dist")).landing;
    ChClient::new(shard1_config(db))
        .await
        .expect("connect")
        .insert_block_with(
            &table,
            &rows,
            &QuerySettings::landing_insert(&format!("{db}_c913"), 1_048_576),
        )
        .await
        .expect("the landing insert commits");
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect");
    for table in [
        "metric_samples",
        "metric_series",
        "metric_labels",
        "metric_label_index",
    ] {
        bootstrap
            .execute(
                &format!("SYSTEM SYNC REPLICA ON CLUSTER '{CLUSTER_NAME}' {db}.{table}"),
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .unwrap_or_else(|e| panic!("sync {table}: {e}"));
    }
    // `Fingerprint`'s `Debug` is `Fingerprint(<decimal>)`.
    let ids = v0
        .iter()
        .map(|shown| {
            shown
                .strip_prefix("Fingerprint(")
                .and_then(|x| x.strip_suffix(')'))
                .expect("Fingerprint(<decimal>)")
                .to_string()
        })
        .map(|d| format!("toUInt128('{d}')"))
        .collect::<Vec<_>>()
        .join(", ");
    for cfg in [shard1_config(db), shard2_config(db)] {
        let shard = ChClient::new(cfg).await.expect("connect a shard");
        let count = single_count(
            &shard,
            &format!(
                "SELECT toUInt64(count()) AS n FROM metric_series \
                 WHERE metric_name = 'c913_total' AND fingerprint IN ({ids})"
            ),
        )
        .await;
        assert!(count > 0, "every shard holds a k=\"v0\" series");
    }
    at_ms
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ShardQuery {
    initial_query_id: String,
    shard: String,
    tables: Vec<String>,
    query: String,
}

/// **C1 (issue #913).** The label matchers run once per statement: the
/// lookup, sent before the aggregate's statement (step P8a), is one query on
/// each remote shard, and no other query there matches labels.
#[tokio::test]
async fn the_label_matchers_run_once_per_shard() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_c913");
    let shard1_bootstrap = init_clustered_db(db).await;
    let at_ms = c913_fixture(db).await;

    let comment = format!("{db}_c1_{}", now_ms());
    let cold = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cache_config_dist(db),
    ));
    let engine = MetricsEngine::new(
        ChClient::new(shard1_config(db)).await.expect("connect"),
        cold,
        engine_config_dist(db),
    )
    .with_query_log_comment(comment.as_str());
    let params = MetricQueryParams {
        start_ms: at_ms - 3_600_000,
        end_ms: at_ms,
        step_ms: 60_000,
        peer_view: None,
    };
    let expr = parse(r#"sum(rate(c913_total{k="v0"}[5m]))"#).expect("parse");
    let (result, _) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("the query answers");
    let want = 16.0 / 15.0;
    match &result {
        QueryResult::Matrix(series) => {
            assert_eq!(series.len(), 1, "one series: {series:?}");
            assert_eq!(series[0].points.len(), 61, "every step: {series:?}");
            for (at, value) in &series[0].points {
                assert!(
                    (value - want).abs() <= 1e-12 * want,
                    "at {at}: {value} where {want}"
                );
            }
        }
        other => panic!("expected a matrix, got {other:?}"),
    }

    let nodes = [
        ChClient::new(shard1_config("default"))
            .await
            .expect("connect"),
        ChClient::new(shard1b_config("default"))
            .await
            .expect("connect"),
        ChClient::new(shard2_config("default"))
            .await
            .expect("connect"),
    ];
    settle_query_log(
        &nodes.iter().collect::<Vec<_>>(),
        &format!("log_comment = '{comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT initial_query_id, getMacro('shard') AS shard, tables, query \
         FROM clusterAllReplicas('{CLUSTER_NAME}', system.query_log) \
         WHERE type = 'QueryFinish' AND NOT is_initial_query AND log_comment = '{comment}'"
    );
    let mut stream = nodes[0]
        .query_stream::<ShardQuery>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    let mut shard_queries = Vec::new();
    while let Some(row) = stream.next().await {
        shard_queries.push(row.expect("decode"));
    }
    let series = format!("{db}.metric_series");
    let labels = format!("{db}.metric_labels");
    assert!(
        shard_queries.iter().any(|q| q.tables.contains(&series)),
        "the statements read remote shards: {shard_queries:#?}"
    );
    let mut per_statement_shard = std::collections::BTreeMap::new();
    for sent in &shard_queries {
        if !sent.query.contains("JSONExtractString(") {
            continue;
        }
        let mut read = sent.tables.clone();
        read.sort();
        assert_eq!(
            read,
            [labels.clone(), series.clone()],
            "the lookup reads both label tables on the shard: {sent:#?}"
        );
        *per_statement_shard
            .entry((sent.initial_query_id.clone(), sent.shard.clone()))
            .or_insert(0u32) += 1;
    }
    assert!(!per_statement_shard.is_empty(), "{shard_queries:#?}");
    for (key, times) in &per_statement_shard {
        assert!(
            *times <= 1,
            "{key:?}: the labels matched {times} times on one shard"
        );
    }

    drop_database(&shard1_bootstrap, db).await;
}

/// **C2 (issue #913, D8).** A lookup that matches nothing is an empty set
/// even under a profile that would make an aggregation over an empty set
/// answer no row, which a scalar subquery refuses.
#[tokio::test]
async fn a_profile_cannot_turn_an_empty_lookup_into_an_error() {
    skip_unless_live!();

    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_cluster_c913_empty");
    let shard1_bootstrap = init_clustered_db(db).await;
    let at_ms = c913_fixture(db).await;
    let user = profile_user(
        &shard1_bootstrap,
        db,
        "emptyset",
        "empty_result_for_aggregation_by_empty_set = 1",
    )
    .await;
    let engine = MetricsEngine::new(
        client_as(db, &user).await,
        Arc::new(LabelCache::new(
            client_as(db, &user).await,
            cache_config_dist(db),
        )),
        engine_config_dist(db),
    );
    let params = MetricQueryParams {
        start_ms: at_ms - 3_600_000,
        end_ms: at_ms,
        step_ms: 60_000,
        peer_view: None,
    };
    let expr = parse(r#"sum(rate(c913_total{k="none"}[5m]))"#).expect("parse");
    let (result, _) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("an empty lookup answers under the profile");
    match &result {
        QueryResult::Matrix(m) => assert!(m.is_empty(), "no series: {m:?}"),
        other => panic!("expected a matrix, got {other:?}"),
    }

    drop_user(&shard1_bootstrap, &user).await;
    drop_database(&shard1_bootstrap, db).await;
}
