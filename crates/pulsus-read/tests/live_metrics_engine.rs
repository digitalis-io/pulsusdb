//! Live end-to-end tests for issue #31's `MetricsEngine`, against a real
//! ClickHouse. Gated behind `PULSUS_TEST_CLICKHOUSE=1`, mirroring
//! `live_metrics_cache.rs`'s (issue #30) precedent — same seeding style
//! (direct `ChClient::insert_block`, not through `pulsus-write`), same
//! `should_run`/`skip_unless_live!` gate, same per-test throwaway database.
//!
//! Covers the ACs that need real data + real ClickHouse execution:
//! `count`/`group`'s lookback-correct fetch+evaluate path (issue #33
//! architect adjudication removed the earlier zero-ClickHouse cache-only
//! fast path — its bucket-granularity resolution could not reproduce
//! PromQL's exact 5-minute staleness lookback), the historical variant
//! routing through `metric_series`, and the ratified fetch-concurrency
//! contract (both selectors of a binop query issue their fetches before
//! either completes). Pure, DB-free coverage (exact-semantics goldens,
//! SQL-plan snapshots) lives in `pulsus-promql`'s own test suite and
//! `src/metrics/{render/sample,render/series,sql}.rs`.
//!
//! To run these:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_metrics_engine
//! podman rm -f pulsus-ch-test
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;
use query_log_wait::settle_query_log;

use std::sync::Arc;
use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::ACTIVITY_BUCKET_MS;
use pulsus_promql::DEFAULT_LOOKBACK_MS;
use pulsus_promql::parser::parse;
use pulsus_read::{
    DataWindow, DiscoveryFilter, ExplainStage, FetchProbe, LabelCache, LabelCacheConfig,
    LabelMatcher, MatchOp, MetricQueryParams, MetricsConfig, MetricsEngine, PlanExplain,
    QueryResult, ReadError, StatementProbe,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

fn stage<'a>(explain: &'a PlanExplain, name: &str) -> &'a ExplainStage {
    explain
        .stages
        .iter()
        .find(|s| s.name == name)
        .unwrap_or_else(|| panic!("no {name:?} stage in {:#?}", explain.stages))
}

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job, so a lost `env:` block reddens the
/// build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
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
        query_timeout: Duration::from_secs(30),
        ..ChConnConfig::default()
    }
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-read/tests/live_metrics_engine.rs for setup)"
            );
            return;
        }
    };
}

async fn drop_database(client: &ChClient, db: &str) {
    client
        .execute(
            &format!("DROP DATABASE IF EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop test database");
}

async fn init_db(bootstrap: &ChClient, db: &str) {
    drop_database(bootstrap, db).await;
    let params = RenderCtx::for_tests(db, 7);
    run_init(bootstrap, &params).await.expect("run_init");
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

/// M7-A5a: a `metric_hist_samples` seed row (column order matches the
/// catalog CREATE, RowBinary is positional).
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedHistRow {
    org_id: String,
    fingerprint: u128,
    unix_milli: i64,
    schema: i8,
    zero_threshold: f64,
    zero_count: u64,
    count: u64,
    sum: f64,
    pos_span_offsets: Vec<i32>,
    pos_span_lengths: Vec<u32>,
    pos_bucket_deltas: Vec<i64>,
    neg_span_offsets: Vec<i32>,
    neg_span_lengths: Vec<u32>,
    neg_bucket_deltas: Vec<i64>,
    custom_values: Vec<f64>,
}

async fn seed_hist_samples(client: &ChClient, rows: &[SeedHistRow]) {
    client
        .insert_block("metric_hist_samples", rows)
        .await
        .expect("seed metric_hist_samples");
}

async fn seed_series(client: &ChClient, rows: &[SeedSeriesRow]) {
    seed_series_rows(client, rows).await;
}

async fn seed_samples(client: &ChClient, rows: &[SeedSampleRow]) {
    client
        .insert_block("metric_samples", rows)
        .await
        .expect("seed metric_samples");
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

fn cache_config(db: &str, window_ms: i64) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        // Issue #398: the per-query ClickHouse memory ceiling; the
        // production default, so this fixture keeps today's behaviour.
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(60),
        staleness_multiplier: 3,
    }
}

fn engine_config(db: &str) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        // Issue #398: the per-query ClickHouse memory ceiling; the
        // production default, so this fixture keeps today's behaviour.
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
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
        // Issue #549: the shipped default — every suite here exercises
        // the configuration production runs.
    }
}

/// **Issue #33 architect adjudication — WITHDRAWN AC, replaced.** The old
/// version of this test proved `count by (job) (up)` was served from the
/// label cache with **zero** ClickHouse sample queries — that AC (ratified
/// on #31) is withdrawn: the differential proved live that the cache's
/// activity-*bucket* granularity (1h) cannot distinguish "had a sample
/// within the 5-minute PromQL staleness lookback" from "active somewhere
/// in an up-to-24h-old 1-hour bucket"
/// (`count(mem_usage_bytes{service="svc-0"})`: 69 counted vs. Prometheus's
/// correct 57 — 12 series silent for >5m were wrongly still counted). The
/// `cache_answerable()` fast path is deleted from the product
/// (`pulsus-promql::plan::QueryPlan`) entirely, not merely narrowed
/// further — here `count by (job) (up)` reads ClickHouse with the suite's
/// 5-minute lookback applied: pushed, inside the grouped statement (#989
/// step P4a-2); push off, by fetching `metric_samples` and evaluating (the
/// evaluator applies the lookback per step, `pulsus-promql::eval::staleness`).
///
/// This replacement proves exactly the silent-series-must-be-excluded case
/// the old cache-only path could not: two `job="api"` series, one live and
/// one silent for far longer than the 5-minute lookback, must count as
/// `1`, not `2`, on both routes: pushed, the explain trace shows
/// `grouped_fetch` (since #989 step P4a-2 a `count` is pushed whatever its
/// series per group); push off, `sample_fetch`. Never a `cache_only` stage
/// (that stage name no longer exists anywhere in this engine).
#[tokio::test]
async fn count_by_job_up_is_lookback_correct_and_excludes_a_silent_series() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_count_lookback");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 3,
                unix_milli: recent_bucket,
                labels: r#"{"job":"web"}"#.to_string(),
            },
        ],
    )
    .await;
    seed_samples(
        &client,
        &[
            // fp1 (job=api): live, sampled at the query instant itself.
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                value: 1.0,
            },
            // fp2 (job=api): its last sample is well outside the 5-minute
            // lookback — the same "active in the bucket, but not within
            // lookback of this instant" case the removed cache-only path
            // got wrong. Must be excluded from the count.
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 2,
                unix_milli: recent_bucket - (DEFAULT_LOOKBACK_MS + 60_000),
                value: 1.0,
            },
            // fp3 (job=web): live.
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 3,
                unix_milli: recent_bucket,
                value: 1.0,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let push_off_client = ChClient::new(test_config(db))
        .await
        .expect("connect (push-off engine client)");
    let expr = parse("count by (job) (up)").expect("parse");
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    // Pushed: the lookback applied in ClickHouse. Push off: the sample read
    // (the store.rs inventory's window-rendering row) and the evaluator's
    // lookback. Each must exclude fp2.
    let engines = [
        (
            MetricsEngine::new(engine_client, Arc::clone(&cache), engine_config(db)),
            "pushed_aggregate",
            "sample_fetch",
        ),
        (
            MetricsEngine::new(push_off_client, Arc::clone(&cache), engine_config(db))
                .without_push(),
            "sample_fetch",
            "pushed_aggregate",
        ),
    ];
    for (engine, route, not_route) in engines {
        let (result, _annotations, explain) = engine
            .query_explained(&no_tenant(), &expr, &params)
            .await
            .expect("query_explained");
        stage(&explain, route);
        assert!(
            explain.stages.iter().all(|s| s.name != not_route),
            "{route}: no {not_route} stage: {:#?}",
            explain.stages
        );
        assert!(
            explain.stages.iter().all(|s| s.name != "cache_only"),
            "the cache_only stage no longer exists: {:#?}",
            explain.stages
        );
        match result {
            QueryResult::Vector(samples) => {
                assert_eq!(
                    samples.len(),
                    2,
                    "{route}: expected two job groups, got {samples:?}"
                );
                assert_eq!(
                    samples[0].labels,
                    vec![("job".to_string(), "api".to_string())]
                );
                assert_eq!(
                    samples[0].value.to_bits(),
                    1.0f64.to_bits(),
                    "{route}: fp2 is silent for longer than the lookback and must be excluded"
                );
                assert_eq!(
                    samples[1].labels,
                    vec![("job".to_string(), "web".to_string())]
                );
                assert_eq!(samples[1].value.to_bits(), 1.0f64.to_bits(), "{route}");
            }
            other => panic!("{route}: expected Vector, got {other:?}"),
        }
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #37 regression, end to end against real ClickHouse: a bare
/// selector's `/api/v1/query`-equivalent (`engine.query(&expr, ...)`) must
/// carry `__name__` — the label-set propagation seam
/// (`pulsus_promql::eval` -> `pulsus_read::metrics::exec::exec.rs`'s
/// `with_metric_name`) exercised through the full fetch+evaluate path,
/// not just the aggregation the test above covers (`count by (job)`, read
/// as `grouped_fetch` pushed and `sample_fetch` push off, and correctly
/// with *no* `__name__`).
#[tokio::test]
async fn bare_selector_query_keeps_metric_name_end_to_end() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_name_keeps");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    // Bare selector: keeps __name__.
    let expr = parse("up").expect("parse");
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    match engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query")
        .0
    {
        QueryResult::Vector(samples) => {
            assert_eq!(samples.len(), 1);
            assert!(
                samples[0]
                    .labels
                    .contains(&("__name__".to_string(), "up".to_string())),
                "bare selector must keep __name__: {:?}",
                samples[0].labels
            );
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    // Aggregation over the same data: drops __name__.
    let expr = parse("sum(up)").expect("parse");
    match engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query")
        .0
    {
        QueryResult::Vector(samples) => {
            assert_eq!(samples.len(), 1);
            assert!(
                !samples[0].labels.iter().any(|(k, _)| k == "__name__"),
                "aggregation must drop __name__: {:?}",
                samples[0].labels
            );
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// AC: the historical variant of `count by (job) (up)` — a window outside
/// the cache's residency — demonstrably routes through `metric_series`
/// (not the cache-only fast path, and not a false empty). Real sample data
/// is seeded and fetched via the ordinary evaluate path, proving the
/// fallback produces a correct, non-empty count from real ClickHouse data.
#[tokio::test]
async fn count_by_job_up_historical_variant_routes_through_metric_series() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_historical");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days ago: comfortably outside the 24h cache window below, but
    // safely inside the schema's 7-day raw retention TTL (unlike a
    // timestamp right at the 7-day boundary, which risks a background TTL
    // merge dropping the row between insert and read).
    let two_days_ms = 2 * 24 * 3_600_000;
    let last_week_bucket = ((now - two_days_ms) / bucket) * bucket;

    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 4242,
            unix_milli: last_week_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 4242,
            unix_milli: last_week_bucket,
            value: 1.0,
        }],
    )
    .await;

    // 24h cache window: last week's row is well outside it, forcing the
    // `SqlFallback` path for the per-selector resolution the ordinary
    // fetch+evaluate path performs (issue #33: the cache-only fast path
    // this comment used to also mention is removed — every count/group
    // query, in-window or historical, now always resolves this way).
    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let expr = parse("count by (job) (up)").expect("parse");
    let params = MetricQueryParams {
        start_ms: last_week_bucket,
        end_ms: last_week_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let (result, _annotations) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query");
    match result {
        QueryResult::Vector(samples) => {
            assert_eq!(
                samples.len(),
                1,
                "expected the historical series to be found, got {samples:?}"
            );
            assert_eq!(
                samples[0].labels,
                vec![("job".to_string(), "api".to_string())]
            );
            assert_eq!(samples[0].value, 1.0);
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Code review round 2: `group(up offset 2d)` — `offset` stays permitted
/// on `group`'s bare-instant-selector restriction, and (every `count`/
/// `group` query always resolves through the ordinary resolve+fetch path
/// since issue #33's removal of the cache-only fast path) demonstrably
/// falls back to `metric_series` here because the offset-shifted window
/// lands outside the cache's 24h residency — even though the query's own
/// `start_ms`/`end_ms` is "now" (inside the cache window), unlike the
/// plain historical-window test above.
#[tokio::test]
async fn group_with_offset_routes_through_metric_series() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_group_offset");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let two_days_ms = 2 * 24 * 3_600_000;
    let recent_bucket = (now / bucket) * bucket;
    let two_days_ago_bucket = ((now - two_days_ms) / bucket) * bucket;

    // Only historical (2-days-ago) data exists — nothing at all "now" —
    // so a correct, non-empty result can only come from the offset
    // actually shifting the fetch window back and the fallback finding
    // the historical row via metric_series.
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 777,
            unix_milli: two_days_ago_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 777,
            unix_milli: two_days_ago_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let expr = parse("group(up offset 2d)").expect("parse");
    // The query's own window is "now" — inside the cache's residency —
    // but the `offset` shifts the *effective* fetch window back by 2
    // days, which is what forces the `metric_series` fallback.
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let (result, _annotations) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query");
    match result {
        QueryResult::Vector(samples) => {
            assert_eq!(
                samples.len(),
                1,
                "expected the offset-shifted historical series to be found via metric_series, \
                 got {samples:?}"
            );
            assert_eq!(samples[0].value, 1.0);
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #40 regression (the #33 differential repro): `count by (service)
/// (up)` over `/api/v1/query_range`-equivalent (`step_ms != 0`) must
/// return a `Matrix` (one value per step), never a `Vector` — the
/// cache-only fast path (correct only for instant queries, per the
/// architect adjudication on #40) must not be taken here, so this must
/// come back through the ordinary fetch+evaluate path, which naturally
/// produces a per-step envelope with no special-casing.
#[tokio::test]
async fn count_by_service_up_over_query_range_returns_a_matrix_not_a_vector() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_range_count_matrix");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;
    let step_ms = 60_000;
    // 3 steps, both series present at every one of them — this test proves
    // the envelope shape and per-step values are correct in the steady
    // -state case; the non-constant-count (mid-window series start) case is
    // covered at the evaluator level in `pulsus-promql`
    // (`a_range_count_with_a_mid_window_series_start_has_non_constant_per_step_counts`),
    // where the exact 5-minute-lookback boundary can be pinned without a
    // live ClickHouse round trip.
    let t0 = recent_bucket;
    let t1 = t0 + step_ms;
    let t2 = t0 + 2 * step_ms;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 10,
                unix_milli: recent_bucket,
                labels: r#"{"service":"a"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 11,
                unix_milli: recent_bucket,
                labels: r#"{"service":"b"}"#.to_string(),
            },
        ],
    )
    .await;
    seed_samples(
        &client,
        &[
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 10,
                unix_milli: t0,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 10,
                unix_milli: t1,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 10,
                unix_milli: t2,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 11,
                unix_milli: t0,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 11,
                unix_milli: t1,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 11,
                unix_milli: t2,
                value: 1.0,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let expr = parse("count by (service) (up)").expect("parse");
    let params = MetricQueryParams {
        start_ms: t0,
        end_ms: t2,
        step_ms,
        peer_view: None,
    };
    let (result, _annotations) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query");
    match result {
        QueryResult::Matrix(mut series_list) => {
            // `by (service)` splits into one group per distinct `service`
            // value — `a` and `b` each have exactly one series, so each
            // group's per-step count is a constant `1.0`.
            series_list.sort_by(|a, b| a.labels.cmp(&b.labels));
            assert_eq!(
                series_list.len(),
                2,
                "expected two service groups, got {series_list:?}"
            );
            assert_eq!(
                series_list[0].labels,
                vec![("service".to_string(), "a".to_string())]
            );
            assert_eq!(
                series_list[0].points,
                vec![(t0, 1.0), (t1, 1.0), (t2, 1.0)],
                "series `a` present at every step -> a constant per-step count of 1"
            );
            assert_eq!(
                series_list[1].labels,
                vec![("service".to_string(), "b".to_string())]
            );
            assert_eq!(
                series_list[1].points,
                vec![(t0, 1.0), (t1, 1.0), (t2, 1.0)],
                "series `b` present at every step -> a constant per-step count of 1"
            );
        }
        other => panic!("expected Matrix, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #40 routing assertions — **updated for issue #33's removal of the
/// cache-only fast path**: this used to guard that an *instant* `count
/// by(...) (up)` took the zero-ClickHouse `cache_only` path while the
/// identical selector as a *range* query took `sample_fetch`. That
/// asymmetry is gone (the architect adjudication on #33 withdrew the
/// ratified #31 zero-ClickHouse AC on differential evidence — see
/// `count_by_job_up_is_lookback_correct_and_excludes_a_silent_series`'s own
/// doc comment for the underlying bug): now both legs of the identical
/// selector always take `grouped_fetch` (since #989 step P4a-2; before it,
/// `sample_fetch`), and `cache_only` no longer exists
/// as an explain stage name anywhere in this engine — this test guards
/// exactly that routing symmetry.
#[tokio::test]
async fn count_by_service_routes_grouped_fetch_for_both_instant_and_range() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_range_count_routing");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;
    let step_ms = 60_000;
    let t0 = recent_bucket;
    let t1 = t0 + step_ms;

    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 20,
            unix_milli: recent_bucket,
            labels: r#"{"service":"a"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 20,
                unix_milli: t0,
                value: 1.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 20,
                unix_milli: t1,
                value: 1.0,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let expr = parse("count by (service) (up)").expect("parse");

    // --- instant leg: grouped_fetch, Vector ---
    let instant_params = MetricQueryParams {
        start_ms: t0,
        end_ms: t0,
        step_ms: 0,
        peer_view: None,
    };
    let (instant_result, _annotations, instant_explain) = engine
        .query_explained(&no_tenant(), &expr, &instant_params)
        .await
        .expect("instant query_explained");
    stage(&instant_explain, "pushed_aggregate");
    assert!(
        instant_explain
            .stages
            .iter()
            .all(|s| s.name != "sample_fetch"),
        "pushed, no sample read: {:#?}",
        instant_explain.stages
    );
    assert!(
        instant_explain
            .stages
            .iter()
            .all(|s| s.name != "cache_only"),
        "the cache_only stage no longer exists: {:#?}",
        instant_explain.stages
    );
    match instant_result {
        QueryResult::Vector(samples) => {
            assert_eq!(samples.len(), 1);
            assert_eq!(
                samples[0].labels,
                vec![("service".to_string(), "a".to_string())]
            );
            assert_eq!(samples[0].value.to_bits(), 1.0f64.to_bits());
        }
        other => panic!("expected Vector for the instant leg, got {other:?}"),
    }

    // --- range leg: grouped_fetch, Matrix ---
    let range_params = MetricQueryParams {
        start_ms: t0,
        end_ms: t1,
        step_ms,
        peer_view: None,
    };
    let (range_result, _annotations, range_explain) = engine
        .query_explained(&no_tenant(), &expr, &range_params)
        .await
        .expect("range query_explained");
    stage(&range_explain, "pushed_aggregate");
    assert!(
        range_explain
            .stages
            .iter()
            .all(|s| s.name != "sample_fetch"),
        "pushed, no sample read: {:#?}",
        range_explain.stages
    );
    assert!(
        range_explain.stages.iter().all(|s| s.name != "cache_only"),
        "the cache_only stage no longer exists: {:#?}",
        range_explain.stages
    );
    match range_result {
        QueryResult::Matrix(series_list) => {
            assert_eq!(series_list.len(), 1);
            assert_eq!(
                series_list[0].labels,
                vec![("service".to_string(), "a".to_string())]
            );
            let bits: Vec<(i64, u64)> = series_list[0]
                .points
                .iter()
                .map(|(t, v)| (*t, v.to_bits()))
                .collect();
            assert_eq!(bits, vec![(t0, 1.0f64.to_bits()), (t1, 1.0f64.to_bits())]);
        }
        other => panic!("expected Matrix for the range leg, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Ratified concurrency contract (issue #31 plan amendment §2): every
/// selector's fetch is issued before any of them completes. Issue #135
/// replaced the original wall-clock A/B timing comparison (flaky on
/// shared/virtualized hosts) with a deterministic mechanism assertion: a
/// [`FetchProbe`] installed via [`MetricsEngine::with_fetch_probe`] parks
/// every selector fetch at entry until released, so a `sum(foo) +
/// sum(bar)` query's two selector fetches can only both be observed
/// in-flight (`FetchProbe::in_flight() == 2`) if `query_inner`'s
/// `join_all` (`metrics/exec.rs:597-602`) processed them concurrently;
/// since issue #904 part 4 two listed reads are one statement, sent before
/// this point — under a regression to a sequential per-selector loop,
/// the second selector's fetch is never even constructed until the first
/// completes, so `in_flight` can never reach 2 and the rendezvous below
/// times out. This is a causal proof, not a timing inference: it holds
/// under any scheduler, thread count, or ClickHouse round-trip latency.
/// **Do not reintroduce a wall-clock pass/fail bound here** — the TRIALS
/// loop below is kept strictly as informational `eprintln` logging (it
/// remains useful context when investigating a real perf regression) and
/// must never grow an `assert!` again.
// Multi-threaded runtime (unlike every other test in this file): the
// informational timing phase's two fetches must be able to overlap
// CPU-bound row decode work across real OS threads, not just I/O wait on
// a single thread, to produce a representative logged comparison.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_expression_fetches_both_sides_concurrently() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_concurrency");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");
    let probe_client = ChClient::new(test_config(db))
        .await
        .expect("connect (probe client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    // Enough rows per metric that a single selector's fetch takes
    // measurable time (a few thousand samples across many series is
    // usually enough to push a single fetch into double-digit
    // milliseconds against a local test ClickHouse).
    const SERIES_PER_METRIC: u64 = 300;
    const SAMPLES_PER_SERIES: i64 = 50;

    for metric in ["foo", "bar"] {
        let mut series_rows = Vec::new();
        let mut sample_rows = Vec::new();
        for series_index in 0..SERIES_PER_METRIC {
            let fp = if metric == "foo" {
                series_index
            } else {
                100_000 + series_index
            };
            series_rows.push(SeedSeriesRow {
                metric_name: metric.to_string(),
                fingerprint: u128::from(fp),
                unix_milli: recent_bucket,
                labels: format!(r#"{{"series":"{series_index}"}}"#),
            });
            for reading in 0..SAMPLES_PER_SERIES {
                sample_rows.push(SeedSampleRow {
                    org_id: String::new(),
                    fingerprint: u128::from(fp),
                    unix_milli: recent_bucket - reading * 1_000,
                    value: reading as f64,
                });
            }
        }
        seed_series(&client, &series_rows).await;
        seed_samples(&client, &sample_rows).await;
    }

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");

    // `Arc::clone` (not a deep copy): the cache's resident snapshot is
    // shared read-only state, and both engines below need their own
    // `MetricsEngine` (each owns a distinct `ChClient`) over the same
    // resolved series.
    let engine = MetricsEngine::new(engine_client, Arc::clone(&cache), engine_config(db));
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };

    let foo_expr = parse("sum(foo)").expect("parse");
    let bar_expr = parse("sum(bar)").expect("parse");
    let both_expr = parse("sum(foo) + sum(bar)").expect("parse");

    // Warm-up: runs the *concurrent* shape first so both pooled HTTP
    // connections the two-selector query needs are already warm (TCP
    // handshake done) before either timed measurement — otherwise the
    // concurrent phase alone would pay for establishing a second
    // connection, confounding the comparison with connection setup cost
    // rather than fetch concurrency.
    engine
        .query(&no_tenant(), &both_expr, &params)
        .await
        .expect("warm-up query");

    // Several trials of each phase, comparing *medians* — a single
    // measurement on a shared CI host is noisy enough to flip the
    // comparison either way; the median is far more stable.
    const TRIALS: usize = 7;
    let mut seq_trials = Vec::with_capacity(TRIALS);
    let mut concurrent_trials = Vec::with_capacity(TRIALS);
    for _ in 0..TRIALS {
        // (A) Sequential: two independent queries, one per metric.
        let seq_start = std::time::Instant::now();
        engine
            .query(&no_tenant(), &foo_expr, &params)
            .await
            .expect("sequential foo query");
        engine
            .query(&no_tenant(), &bar_expr, &params)
            .await
            .expect("sequential bar query");
        seq_trials.push(seq_start.elapsed());

        // (B) Concurrent: one query whose two selectors fetch via `join_all`.
        let concurrent_start = std::time::Instant::now();
        engine
            .query(&no_tenant(), &both_expr, &params)
            .await
            .expect("concurrent binop query");
        concurrent_trials.push(concurrent_start.elapsed());
    }
    seq_trials.sort();
    concurrent_trials.sort();
    let seq_median = seq_trials[TRIALS / 2];
    let concurrent_median = concurrent_trials[TRIALS / 2];

    eprintln!(
        "sequential (2 queries) median: {seq_median:?} {seq_trials:?}, concurrent (1 binop \
         query) median: {concurrent_median:?} {concurrent_trials:?} (informational only — \
         issue #135; no pass/fail bound on this measurement)"
    );

    // Issue #135 mechanism assertion: a fresh `MetricsEngine` (its own
    // `ChClient`, sharing the already-warm `cache`) is built with a
    // `FetchProbe` installed. Every selector fetch this engine issues
    // parks at entry until `probe.release()`. Driving the binop query and
    // the rendezvous observer concurrently via `tokio::join!` means the
    // observer's poll loop and the query's two selector fetches interleave
    // on the same runtime: if `join_all` truly dispatches both selectors'
    // fetches before either completes, both park simultaneously and
    // `in_flight` reaches 2; under a regression to sequential per-selector
    // fetching, the second fetch is never even constructed until the
    // first completes (which cannot happen before release), so
    // `in_flight` can never exceed 1 and the 30s bound below — a liveness
    // bound, not a performance comparison — fires deterministically.
    let probe = FetchProbe::new();
    let probe_engine = MetricsEngine::new(probe_client, Arc::clone(&cache), engine_config(db))
        .with_fetch_probe(Arc::clone(&probe));

    let tenant = no_tenant();
    let (query_res, rendezvous) =
        tokio::join!(probe_engine.query(&tenant, &both_expr, &params), async {
            let seen = tokio::time::timeout(Duration::from_secs(30), async {
                while probe.in_flight() < 2 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await;
            // ALWAYS release, even on a rendezvous timeout, so a mutated
            // (sequential-fetch) engine's query still completes and fails at
            // the assertion below instead of hanging forever on a parked
            // fetch.
            probe.release();
            seen
        });
    query_res.expect("binop query under probe");
    assert!(
        rendezvous.is_ok(),
        "both selector fetches were never observed in flight simultaneously within 30s — \
         regression to sequential per-selector fetching"
    );
    assert!(
        probe.max_in_flight() >= 2,
        "expected both selector fetches to be in flight at once (max_in_flight={}), proving \
         `query_inner`'s `join_all` dispatches every selector's fetch concurrently",
        probe.max_in_flight()
    );

    drop_database(&bootstrap, db).await;
}

/// A basic end-to-end correctness check that the whole `plan -> resolve ->
/// fetch -> evaluate` pipeline produces the right numbers against real
/// ClickHouse data, for a `rate()` over real, non-trivial samples.
#[tokio::test]
async fn rate_end_to_end_against_real_samples() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_rate");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "http_requests_total".to_string(),
            fingerprint: 55,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    // Two samples just inside the `(recent_bucket - 60_000, recent_bucket]`
    // window (left-open: a sample exactly at the lower bound would be
    // excluded — mirrors `pulsus-promql`'s own
    // `evaluates_rate_over_a_matrix_selector` unit test), increasing by 60
    // over ~60s -> rate ~= 1.0/s.
    seed_samples(
        &client,
        &[
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 55,
                unix_milli: recent_bucket - 59_999,
                value: 0.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 55,
                unix_milli: recent_bucket,
                value: 60.0,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let expr = parse("rate(http_requests_total[1m])").expect("parse");
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let (result, _annotations) = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("query");
    match result {
        QueryResult::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert!((v[0].value - 1.0).abs() < 1e-6, "got {}", v[0].value);
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #65 (M6-02): the experimental-function gate at the real
/// `MetricsEngine::query` boundary (the one seam the hermetic
/// production-path composition test in `pulsus-server::chconfig` cannot
/// cover — `ChClient::new` is async/connecting). Flag off:
/// `max_of(1, 1)` is rejected by name at plan time, before any fetch.
/// Flag on: it evaluates to scalar `1` with **zero** sample fetches (the
/// plan has no selectors — no `sample_fetch` explain stage may appear).
#[tokio::test]
async fn experimental_function_gate_applies_at_the_engine_query_boundary() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_experimental_gate");
    init_db(&bootstrap, db).await;
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let off_client = ChClient::new(test_config(db))
        .await
        .expect("connect (flag-off engine client)");
    let on_client = ChClient::new(test_config(db))
        .await
        .expect("connect (flag-on engine client)");

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");

    let expr = parse("max_of(1, 1)").expect("parse");
    let params = MetricQueryParams {
        start_ms: now_ms(),
        end_ms: now_ms(),
        step_ms: 0,
        peer_view: None,
    };

    // Flag off (engine_config's default): a named rejection.
    let off_engine = MetricsEngine::new(off_client, Arc::clone(&cache), engine_config(db));
    let err = off_engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("max_of must be rejected with the flag off");
    let msg = err.to_string();
    assert!(
        msg.contains("max_of") && msg.contains("experimental"),
        "rejection must name the function and the gate, got {msg:?}"
    );

    // Flag on: scalar 1, zero sample fetches.
    let on_engine = MetricsEngine::new(
        on_client,
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            experimental_functions: true,
            ..engine_config(db)
        },
    );
    let (result, _annotations, explain) = on_engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("max_of must evaluate with the flag on");
    match result {
        QueryResult::Scalar(v) => assert_eq!(v, 1.0),
        other => panic!("expected Scalar, got {other:?}"),
    }
    assert!(
        explain.stages.iter().all(|s| s.name != "sample_fetch"),
        "max_of(1, 1) has no selectors and must fetch nothing: {:#?}",
        explain.stages
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #82 (retroactive re-review, Finding 1): the info() cardinality
/// cap on the WARM label-cache path (`LabelledResolution::Series`)
/// rejects BEFORE any sample fetch — the check runs on `pairs.len()`,
/// in-memory, before `build_chunk_sqls` is ever called. Three
/// `target_info` series over a configured cap of 2 must reject with the
/// named `InfoCardinality` error (which `prom_api::error` maps to `422
/// execution`), never attempt to fetch a single sample.
#[tokio::test]
async fn info_cardinality_cap_rejects_over_cap_before_materialization() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_info_cardinality");
    init_db(&bootstrap, db).await;
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    // Three distinct target_info series — one more than the cap below —
    // plus one base series for `info(metric)` to (never get the chance
    // to) enrich.
    let info_series: Vec<SeedSeriesRow> = (0..3u64)
        .map(|i| SeedSeriesRow {
            metric_name: "target_info".to_string(),
            fingerprint: u128::from(900_000_000_000_000_000 + i),
            unix_milli: now,
            labels: format!(r#"{{"instance":"i{i}","job":"j"}}"#),
        })
        .collect();
    seed_series(&cache_client, &info_series).await;
    let info_samples: Vec<SeedSampleRow> = info_series
        .iter()
        .map(|reading| SeedSampleRow {
            org_id: String::new(),
            fingerprint: reading.fingerprint,
            unix_milli: now,
            value: 1.0,
        })
        .collect();
    seed_samples(&cache_client, &info_samples).await;

    let base = SeedSeriesRow {
        metric_name: "metric".to_string(),
        fingerprint: 900_000_000_000_000_100,
        unix_milli: now,
        labels: r#"{"instance":"i0","job":"j"}"#.to_string(),
    };
    seed_series(&cache_client, std::slice::from_ref(&base)).await;
    seed_samples(
        &cache_client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: base.fingerprint,
            unix_milli: now,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");

    let engine = MetricsEngine::new(
        engine_client,
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            experimental_functions: true,
            max_info_series: 2,
            ..engine_config(db)
        },
    );

    let expr = parse("info(metric)").expect("parse");
    let params = MetricQueryParams {
        start_ms: now,
        end_ms: now,
        step_ms: 0,
        peer_view: None,
    };
    let err = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("3 target_info series over a cap of 2 must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("info()") && msg.contains("cardinality") && msg.contains('2'),
        "named info() cardinality rejection naming the cap, got {msg:?}"
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #82 (retroactive re-review, Finding 1) — the DEGRADED-path twin
/// of the warm-path cap test above: an out-of-cache-window query forces
/// `LabelledResolution::SqlFallback`, so the cap is enforced by the
/// `LIMIT cap+1` cardinality PROBE (`info_series_cardinality_probe`),
/// run and counted BEFORE the real (unbounded) `sample_fetch_subquery`
/// ever executes — never a post-fetch backstop.
#[tokio::test]
async fn info_cardinality_cap_rejects_over_cap_on_the_degraded_sql_fallback_path() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_info_cardinality_fallback");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days ago: outside the 24h cache window below (forcing
    // `SqlFallback`), safely inside the 7-day raw retention TTL — the
    // `count_by_job_up_historical_variant_routes_through_metric_series`
    // precedent.
    let two_days_ms = 2 * 24 * 3_600_000;
    let last_week_bucket = ((now - two_days_ms) / bucket) * bucket;

    let info_series: Vec<SeedSeriesRow> = (0..3u64)
        .map(|i| SeedSeriesRow {
            metric_name: "target_info".to_string(),
            fingerprint: u128::from(900_000_000_000_001_000 + i),
            unix_milli: last_week_bucket,
            labels: format!(r#"{{"instance":"i{i}","job":"j"}}"#),
        })
        .collect();
    seed_series(&client, &info_series).await;
    let info_samples: Vec<SeedSampleRow> = info_series
        .iter()
        .map(|reading| SeedSampleRow {
            org_id: String::new(),
            fingerprint: reading.fingerprint,
            unix_milli: last_week_bucket,
            value: 1.0,
        })
        .collect();
    seed_samples(&client, &info_samples).await;

    let base = SeedSeriesRow {
        metric_name: "metric".to_string(),
        fingerprint: 900_000_000_000_001_100,
        unix_milli: last_week_bucket,
        labels: r#"{"instance":"i0","job":"j"}"#.to_string(),
    };
    seed_series(&client, std::slice::from_ref(&base)).await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: base.fingerprint,
            unix_milli: last_week_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(
        engine_client,
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            experimental_functions: true,
            max_info_series: 2,
            ..engine_config(db)
        },
    );

    let expr = parse("info(metric)").expect("parse");
    let params = MetricQueryParams {
        start_ms: last_week_bucket,
        end_ms: last_week_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let err = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("3 target_info series over a cap of 2 must be rejected (degraded path)");
    let msg = err.to_string();
    assert!(
        msg.contains("info()") && msg.contains("cardinality") && msg.contains('2'),
        "named info() cardinality rejection naming the cap, got {msg:?}"
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #904 part 5 (L9): `info()`'s metadata selector over its series
/// cap, on the degraded path, is refused by that cap and not by the sample
/// budget: the cap is checked before any metadata sample is read. The
/// fixture of the test above, with a sample budget of 2, below the 3
/// metadata samples.
#[tokio::test]
async fn info_over_its_cap_names_the_series_cap_not_the_sample_cap() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_info_cap_before_samples");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days ago: outside the 24h cache window below (forcing
    // `SqlFallback`), safely inside the 7-day raw retention TTL — the
    // `count_by_job_up_historical_variant_routes_through_metric_series`
    // precedent.
    let two_days_ms = 2 * 24 * 3_600_000;
    let last_week_bucket = ((now - two_days_ms) / bucket) * bucket;

    let info_series: Vec<SeedSeriesRow> = (0..3u64)
        .map(|i| SeedSeriesRow {
            metric_name: "target_info".to_string(),
            fingerprint: u128::from(900_000_000_000_001_000 + i),
            unix_milli: last_week_bucket,
            labels: format!(r#"{{"instance":"i{i}","job":"j"}}"#),
        })
        .collect();
    seed_series(&client, &info_series).await;
    let info_samples: Vec<SeedSampleRow> = info_series
        .iter()
        .map(|reading| SeedSampleRow {
            org_id: String::new(),
            fingerprint: reading.fingerprint,
            unix_milli: last_week_bucket,
            value: 1.0,
        })
        .collect();
    seed_samples(&client, &info_samples).await;

    let base = SeedSeriesRow {
        metric_name: "metric".to_string(),
        fingerprint: 900_000_000_000_001_100,
        unix_milli: last_week_bucket,
        labels: r#"{"instance":"i0","job":"j"}"#.to_string(),
    };
    seed_series(&client, std::slice::from_ref(&base)).await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: base.fingerprint,
            unix_milli: last_week_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(
        engine_client,
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            experimental_functions: true,
            max_info_series: 2,
            // The metadata selector's 3 samples would pass this budget if
            // they were read before the cap is checked.
            max_samples: 2,
            ..engine_config(db)
        },
    );

    let expr = parse("info(metric)").expect("parse");
    let params = MetricQueryParams {
        start_ms: last_week_bucket,
        end_ms: last_week_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let err = engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("3 target_info series over a cap of 2 must be rejected");
    assert!(
        matches!(
            err,
            pulsus_read::ReadError::QueryTooBroad(
                pulsus_read::logql::TooBroadReason::InfoCardinality { matched: 3, cap: 2 }
            )
        ),
        "the series cap, not the sample cap: {err:?}"
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #138 AC8: the per-query evaluation sample budget
/// (`reader.promql_max_samples` → `MetricsConfig::max_samples`) fires on
/// the real read path. One series with N=5 samples, routed through the
/// degraded `SqlFallback` path (out-of-cache-window query) so the label
/// HYDRATION fetch also runs and returns rows:
///
/// - `max_samples: 4` (N−1) → the fetch's 5th drained row breaches →
///   `QueryTooBroad(MetricSamples)` naming the knob;
/// - `max_samples: 5` (N, exactly-cap) → the identical query SUCCEEDS —
///   proving both that exactly-cap admits AND that the hydration rows
///   (≥1 returned, uncharged) and the zero-row histogram read never
///   charge the budget (charging either would push 5 admitted + extra
///   over a cap of 5).
#[tokio::test]
async fn sample_budget_rejects_over_cap_fetch_and_admits_exactly_at_cap() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_sample_budget");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days ago: outside the 24h cache window below (forcing
    // `SqlFallback`, whose label hydration must NOT charge), inside the
    // 7-day raw retention — the info-cardinality fallback test's routing
    // precedent.
    let two_days_ms = 2 * 24 * 3_600_000;
    let b0 = ((now - two_days_ms) / bucket) * bucket;

    let series = SeedSeriesRow {
        metric_name: "metric".to_string(),
        fingerprint: 900_000_000_000_002_000,
        unix_milli: b0,
        labels: r#"{"instance":"i0","job":"j"}"#.to_string(),
    };
    seed_series(&client, std::slice::from_ref(&series)).await;
    // N=5 samples, 1s apart, all inside the instant query's 5m lookback
    // window ending at b0 + 4s.
    let samples: Vec<SeedSampleRow> = (0..5i64)
        .map(|i| SeedSampleRow {
            org_id: String::new(),
            fingerprint: series.fingerprint,
            unix_milli: b0 + i * 1_000,
            value: i as f64,
        })
        .collect();
    seed_samples(&client, &samples).await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let expr = parse("metric").expect("parse");
    let params = MetricQueryParams {
        start_ms: b0 + 4_000,
        end_ms: b0 + 4_000,
        step_ms: 0,
        peer_view: None,
    };

    // Cap N−1 = 4: the 5th drained sample row breaches the budget.
    let capped_engine = MetricsEngine::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (capped engine client)"),
        Arc::clone(&cache),
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            max_samples: 4,
            ..engine_config(db)
        },
    );
    let err = capped_engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("5 fetched sample rows over a budget of 4 must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("query too broad")
            && msg.contains("more than 4 samples")
            && msg.contains("reader.promql_max_samples"),
        "named sample-budget rejection naming the knob and cap, got {msg:?}"
    );

    // Cap N = 5 (exactly-cap): the identical query succeeds, and the
    // hydrated labels prove the (uncharged) hydration fetch ran.
    let at_cap_engine = MetricsEngine::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (at-cap engine client)"),
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            max_samples: 5,
            ..engine_config(db)
        },
    );
    let (result, _annotations) = at_cap_engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect("exactly-cap (5 rows, budget 5) must succeed");
    match result {
        QueryResult::Vector(vector_samples) => {
            assert_eq!(
                vector_samples.len(),
                1,
                "one series, got {vector_samples:?}"
            );
            assert_eq!(vector_samples[0].value, 4.0, "latest sample value");
            assert!(
                vector_samples[0]
                    .labels
                    .contains(&("instance".to_string(), "i0".to_string())),
                "hydrated labels must be present (hydration ran, uncharged): {:?}",
                vector_samples[0].labels
            );
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #82 code-review round ([high] over-count fix): the degraded-path
/// cardinality probe counts DISTINCT series, never per-activity-bucket
/// `metric_series` rows. `metric_series` is written once per series PER
/// activity bucket (docs/schemas.md §2.1), so 2 distinct `target_info`
/// series active across 3 buckets yield 6 raw rows — over the cap of 2
/// under the pre-fix raw-row count (`LIMIT 3` would return 3 rows → a
/// FALSE 422), but exactly 2 under `SELECT DISTINCT fingerprint` → the
/// query must SUCCEED and enrich. The genuinely-over-cap distinct count
/// is covered by the sibling degraded-path test above (3 distinct > 2 →
/// still 422).
#[tokio::test]
async fn info_cardinality_probe_counts_distinct_series_not_activity_bucket_rows() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_info_cardinality_distinct");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days ago (outside the 24h cache window → `SqlFallback`, inside
    // the 7-day retention), bucket-aligned; the range query below spans
    // buckets [b0, b0+2*bucket] so all three activity buckets fall inside
    // the probe's floored window.
    let two_days_ms = 2 * 24 * 3_600_000;
    let b0 = ((now - two_days_ms) / bucket) * bucket;
    let buckets = [b0, b0 + bucket, b0 + 2 * bucket];

    // 2 distinct target_info series × 3 activity buckets = 6 raw
    // metric_series rows in-window.
    let mut info_series: Vec<SeedSeriesRow> = Vec::new();
    let mut samples: Vec<SeedSampleRow> = Vec::new();
    for i in 0..2u64 {
        let fp = 900_000_000_000_002_000 + i;
        for &activity_bucket in &buckets {
            info_series.push(SeedSeriesRow {
                metric_name: "target_info".to_string(),
                fingerprint: u128::from(fp),
                unix_milli: activity_bucket,
                labels: format!(r#"{{"instance":"i{i}","job":"j","data":"d{i}"}}"#),
            });
            samples.push(SeedSampleRow {
                org_id: String::new(),
                fingerprint: u128::from(fp),
                unix_milli: activity_bucket,
                value: 1.0,
            });
        }
    }
    seed_series(&client, &info_series).await;

    let base_fp = 900_000_000_000_002_100;
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "metric".to_string(),
            fingerprint: base_fp,
            unix_milli: b0,
            labels: r#"{"instance":"i0","job":"j"}"#.to_string(),
        }],
    )
    .await;
    for &activity_bucket in &buckets {
        samples.push(SeedSampleRow {
            org_id: String::new(),
            fingerprint: base_fp,
            unix_milli: activity_bucket,
            value: 1.0,
        });
    }
    seed_samples(&client, &samples).await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(
        engine_client,
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            experimental_functions: true,
            max_info_series: 2,
            ..engine_config(db)
        },
    );

    // Range query spanning all three activity buckets: 6 raw rows > cap,
    // 2 distinct series == cap — must succeed and actually enrich.
    let expr = parse("info(metric)").expect("parse");
    let params = MetricQueryParams {
        start_ms: b0,
        end_ms: b0 + 2 * bucket,
        step_ms: bucket,
        peer_view: None,
    };
    let (result, _annotations) = engine.query(&no_tenant(), &expr, &params).await.expect(
        "2 distinct series across 3 activity buckets (6 raw rows) must NOT trip the cap of 2",
    );
    match result {
        QueryResult::Matrix(series_list) => {
            assert_eq!(
                series_list.len(),
                1,
                "one enriched base series, got {series_list:?}"
            );
            assert!(
                series_list[0]
                    .labels
                    .iter()
                    .any(|(k, v)| k == "data" && v == "d0"),
                "the matching info series must actually enrich: {:?}",
                series_list[0].labels
            );
        }
        other => panic!("expected Matrix, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #66 (M6-03) perf gate at the exec boundary: a query with **no
/// selector at all** (`time()`, `vector(time())`) executes through the
/// real `MetricsEngine::query_explained` with zero resolve/fetch stages —
/// no `series_resolution`, no `sample_fetch`, no ClickHouse sample I/O.
/// The plan-level selector-identity assertions live in `pulsus-promql`'s
/// own tests; this proves the same story survives the fetch layer.
#[tokio::test]
async fn time_only_query_shapes_execute_with_zero_fetch_stages() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_time_only");
    init_db(&bootstrap, db).await;
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    let eval_ms = now_ms();
    let params = MetricQueryParams {
        start_ms: eval_ms,
        end_ms: eval_ms,
        step_ms: 0,
        peer_view: None,
    };

    // time() -> the eval time in seconds, as a scalar.
    let expr = parse("time()").expect("parse");
    let (result, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("time() query");
    match result {
        QueryResult::Scalar(v) => assert_eq!(v, eval_ms as f64 / 1000.0),
        other => panic!("expected Scalar, got {other:?}"),
    }
    assert!(
        explain
            .stages
            .iter()
            .all(|s| s.name != "sample_fetch" && s.name != "series_resolution"),
        "time() has no selectors and must resolve/fetch nothing: {:#?}",
        explain.stages
    );

    // vector(time()) -> a one-element vector with the empty label set
    // (no __name__ spliced back in), same zero-fetch story.
    let expr = parse("vector(time())").expect("parse");
    let (result, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("vector(time()) query");
    match result {
        QueryResult::Vector(samples) => {
            assert_eq!(samples.len(), 1);
            assert!(
                samples[0].labels.is_empty(),
                "vector(time()) must have an empty label set: {:?}",
                samples[0].labels
            );
            assert_eq!(samples[0].value, eval_ms as f64 / 1000.0);
        }
        other => panic!("expected Vector, got {other:?}"),
    }
    assert!(
        explain
            .stages
            .iter()
            .all(|s| s.name != "sample_fetch" && s.name != "series_resolution"),
        "vector(time()) has no selectors and must resolve/fetch nothing: {:#?}",
        explain.stages
    );

    drop_database(&bootstrap, db).await;
}

/// Code review round 1, finding 5 (architect adjudication AMEND):
/// `X-Pulsus-Explain`'s `sample_fetch` stage must carry the actual
/// generated SQL, not just a table name + series count. Covers both
/// fetch paths: the cache-hit chunk path (`sample_fetch`'s
/// `PREWHERE`/`ORDER BY` shape) and the `SqlFallback` path (the nested-
/// subquery `sample_fetch_subquery` shape).
#[tokio::test]
async fn explain_carries_the_real_generated_sample_fetch_sql() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_explain");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };

    // Cache-hit chunk path: `quantile(2, up)`, which is read in, goes through the ordinary
    // per-selector fetch (every read-in query does, since issue #33 removed the
    // count/group cache-only fast path), which resolves from the (warm,
    // in-window) cache.
    let expr = parse("quantile(2, up)").expect("parse");
    let (_, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("query_explained");
    let fetch_stage = stage(&explain, "sample_fetch");
    // #835: one statement reads both sample tables.
    assert!(
        fetch_stage
            .sql
            .contains("SELECT toUInt8(3) AS arm, fingerprint, unix_milli AS t, value AS v")
            && fetch_stage.sql.contains("FROM metric_hist_samples AS hs"),
        "expected real sample_fetch SQL, got: {}",
        fetch_stage.sql
    );
    assert!(fetch_stage.sql.contains("FROM metric_samples"));
    // Issue #623: the sample tables carry no metric name; the read is the
    // resolved IDs and the window.
    assert!(!fetch_stage.sql.contains("metric_name"));
    assert!(fetch_stage.sql.contains("AND fingerprint IN ('"));
    let resolution_stage = stage(&explain, "series_resolution");
    assert!(resolution_stage.sql.contains("matching series"));

    drop_database(&bootstrap, db).await;
}

/// One logged read of `metric_samples`: its text, and the value it sent for
/// `optimize_empty_string_comparisons` (`""` when it sent none).
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LoggedSampleRead {
    query: String,
    empty_string_rewrite: String,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ExplainLine {
    explain: String,
}

/// A default-tenant sample read keeps read-in-order. The engine answers a
/// range query for the empty tenant; each statement it sent to
/// `metric_samples` is read back from `system.query_log` with the
/// `optimize_empty_string_comparisons` value it carried, and its
/// `EXPLAIN PLAN` under that value must read the table `InOrder`, and the
/// value must be `0` as sent, not a server default. Under the
/// server default the term `org_id = ''` becomes `empty(org_id)`, the read
/// type is `Default`, and the whole result is sorted before the first row.
#[tokio::test]
async fn a_default_tenant_sample_read_keeps_read_in_order() {
    use futures::StreamExt;
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_in_order");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let recent_bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    let samples: Vec<SeedSampleRow> = (0..30)
        .map(|i| SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: now - i * 60_000,
            value: 1.0,
        })
        .collect();
    seed_samples(&client, &samples).await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let params = MetricQueryParams {
        start_ms: now - 30 * 60_000,
        end_ms: now,
        step_ms: 60_000,
        peer_view: None,
    };
    // The database name repeats across runs, and the log keeps earlier
    // runs' rows: this run's statements are the ones started from here.
    let started_ms = now_ms();
    engine
        .query(
            &no_tenant(),
            &parse("rate(up[5m])").expect("parse"),
            &params,
        )
        .await
        .expect("query");

    let filter = format!(
        "has(databases, '{db}') AND has(tables, '{db}.metric_samples') AND query_kind = 'Select' \
         AND query_start_time_microseconds >= fromUnixTimestamp64Milli(toInt64({started_ms}))"
    );
    settle_query_log(&[&bootstrap], &filter, 1).await;
    let mut stream = bootstrap
        .query_stream::<LoggedSampleRead>(
            &format!(
                "SELECT query, Settings['optimize_empty_string_comparisons'] AS empty_string_rewrite \
                 FROM system.query_log \
                 WHERE type = 'QueryFinish' AND {filter} \
                 ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("query_log");
    let mut reads = Vec::new();
    while let Some(row) = stream.next().await {
        reads.push(row.expect("decode"));
    }
    assert!(!reads.is_empty(), "no read of metric_samples was logged");

    let table = format!("ReadFromMergeTree ({db}.metric_samples)");
    for read in &reads {
        let text = match read
            .query
            .rfind("\nFORMAT ")
            .or(read.query.rfind(" FORMAT "))
        {
            Some(at) => &read.query[..at],
            None => read.query.as_str(),
        };
        let mut settings = QuerySettings::new();
        if !read.empty_string_rewrite.is_empty() {
            let value: u64 = read.empty_string_rewrite.parse().expect("a number");
            settings = settings.set("optimize_empty_string_comparisons", value);
        }
        let mut lines = client
            .query_stream::<ExplainLine>(
                &format!("EXPLAIN PLAN actions = 1 {text}").replace('?', "??"),
                &settings,
            )
            .await
            .unwrap_or_else(|e| panic!("EXPLAIN failed: {e}\n{text}"));
        let mut plan = Vec::new();
        while let Some(line) = lines.next().await {
            plan.push(line.expect("decode").explain);
        }
        let at = plan
            .iter()
            .position(|l| l.contains(&table))
            .unwrap_or_else(|| panic!("no {table} in the plan:\n{}", plan.join("\n")));
        // The table node's own lines: every line after its header up to the
        // next node header, which is the only kind of line holding "──".
        let read_type = plan[at + 1..]
            .iter()
            .take_while(|l| !l.contains("──"))
            .map(|l| l.trim_start_matches(|c: char| c.is_whitespace() || "│├└─".contains(c)))
            .find(|l| l.starts_with("Read type:") || l.starts_with("ReadType:"))
            .unwrap_or_else(|| {
                panic!(
                    "no read type in the {table} node of the plan:\n{}",
                    plan.join("\n")
                )
            });
        assert!(
            read_type.ends_with("InOrder"),
            "the default-tenant sample read is not read in order \
             (optimize_empty_string_comparisons sent: {:?}): {read_type}\n{text}\n{}",
            read.empty_string_rewrite,
            plan.join("\n")
        );
        // The engine sends the value itself, not a server default that
        // happens to be the same.
        assert_eq!(
            read.empty_string_rewrite, "0",
            "the sample read did not send optimize_empty_string_comparisons = 0\n{text}"
        );
    }

    drop_database(&bootstrap, db).await;
}

/// **T5 (issue #623; #835): every fetch path reads a selector's float and
/// histogram samples in one statement.** A [`StatementProbe`] counts the
/// sample statements in flight: one. A fresh probe per path: the cache's
/// list, the fallback (a window outside the cache, over more series than a
/// lookup lists: issue #980 part 2) and the multi-metric fan-out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_fetch_path_reads_both_tables_in_one_statement() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_both_reads");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent = (now / bucket) * bucket;
    let historical = ((now - 2 * 24 * 3_600_000) / bucket) * bucket;
    let mut series = Vec::new();
    let mut samples = Vec::new();
    for (name, fp) in [("up", 1u128), ("down", 2)] {
        for at in [recent, historical] {
            series.push(SeedSeriesRow {
                metric_name: name.to_string(),
                fingerprint: fp,
                unix_milli: at,
                labels: r#"{"job":"api"}"#.to_string(),
            });
            samples.push(SeedSampleRow {
                org_id: String::new(),
                fingerprint: fp,
                unix_milli: at,
                value: 1.0,
            });
        }
    }
    // Issue #980 part 2: 257 more `up` series at `historical` alone, so the
    // lookup there lists more than 256 and the read keeps it inside.
    for extra in 0..257u128 {
        series.push(SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1_000 + extra,
            unix_milli: historical,
            labels: format!(r#"{{"job":"api","k":"{extra}"}}"#),
        });
    }
    seed_series(&client, &series).await;
    seed_samples(&client, &samples).await;

    // A 24h cache window: `historical` is outside it.
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (cache)"),
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");

    for (path, query, at) in [
        ("chunks", "up", recent),
        ("fallback", "up", historical),
        ("multi", r#"{__name__=~"up|down"}"#, recent),
    ] {
        let probe = StatementProbe::new();
        let engine = MetricsEngine::new(
            ChClient::new(test_config(db))
                .await
                .expect("connect (engine)"),
            Arc::clone(&cache),
            engine_config(db),
        )
        .with_statement_probe(Arc::clone(&probe));
        let params = MetricQueryParams {
            start_ms: at,
            end_ms: at,
            step_ms: 0,
            peer_view: None,
        };
        let (_, _, explain) = engine
            .query_explained(&no_tenant(), &parse(query).expect("parse"), &params)
            .await
            .unwrap_or_else(|e| panic!("{path}: {e}"));
        // The path taken: only the fallback's fetch nests the activity
        // read; only the fan-out resolves across metric names.
        let fetch = &stage(&explain, "sample_fetch").sql;
        let resolution = &stage(&explain, "series_resolution").sql;
        assert_eq!(
            (
                fetch.contains("FROM metric_series"),
                resolution.contains("name-less selector fan-out"),
            ),
            match path {
                "chunks" => (false, false),
                "fallback" => (true, false),
                _ => (false, true),
            },
            "{path}: {fetch}"
        );
        assert!(
            fetch.contains("UNION ALL") && fetch.contains("FROM metric_hist_samples AS hs"),
            "{path}: one statement over both tables: {fetch}"
        );
        // Issue #904 part 5: the fallback reads the series' labels in the
        // same statement (its third arm).
        if path == "fallback" {
            assert!(
                fetch.contains("toUInt8(2)"),
                "{path}: the labels arm: {fetch}"
            );
        }
        assert_eq!(
            probe.max_in_flight(),
            1,
            "{path}: one sample statement in flight"
        );
    }

    drop_database(&bootstrap, db).await;
}

/// The `SqlFallback` path's `sample_fetch` stage carries the nested-
/// subquery shape (`fingerprint IN ( <subquery> )`), not the plain
/// explicit-list shape the cache-hit path uses. Issue #980 part 2: a
/// selector takes that path past the 256 series its lookup lists.
#[tokio::test]
async fn explain_carries_the_fallback_subquery_sample_fetch_sql() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_explain_fallback");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let two_days_ms = 2 * 24 * 3_600_000;
    let historical_bucket = ((now - two_days_ms) / bucket) * bucket;

    let mut series = vec![SeedSeriesRow {
        metric_name: "up".to_string(),
        fingerprint: 1,
        unix_milli: historical_bucket,
        labels: r#"{"job":"api"}"#.to_string(),
    }];
    for fp in 0..256u128 {
        series.push(SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1_000 + fp,
            unix_milli: historical_bucket,
            labels: format!(r#"{{"job":"api","k":"{fp}"}}"#),
        });
    }
    seed_series(&client, &series).await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: historical_bucket,
            value: 1.0,
        }],
    )
    .await;

    // 24h cache window: the historical row is outside it, forcing the
    // SqlFallback path.
    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let params = MetricQueryParams {
        start_ms: historical_bucket,
        end_ms: historical_bucket,
        step_ms: 0,
        peer_view: None,
    };

    let expr = parse("quantile(2, up)").expect("parse");
    let (_, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("query_explained");
    let fetch_stage = stage(&explain, "sample_fetch");
    assert!(
        fetch_stage
            .sql
            .contains("fingerprint IN (\nSELECT fingerprint\nFROM metric_series"),
        "expected the nested-subquery sample_fetch shape, got: {}",
        fetch_stage.sql
    );
    // Never the cache-hit path's plain explicit-list shape.
    assert!(!fetch_stage.sql.contains("IN (1"));
    // The lookup listed more than 256 and was spent.
    assert!(
        explain
            .stages
            .iter()
            .any(|st| st.name == "series_resolution"
                && st.note.as_deref()
                    == Some("OutOfWindow; over 256 series: read with the lookup inside")),
        "{:?}",
        explain.stages
    );

    drop_database(&bootstrap, db).await;
}

// ---------------------------------------------------------------------
// Discovery endpoints (issue #32: label_names/label_values/series/
// metadata/tsdb_status) — the HTTP surface's data needs.
// ---------------------------------------------------------------------

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedMetadataRow {
    org_id: String,
    metric_name: String,
    metric_type: String,
    help: String,
    unit: String,
    updated_ns: i64,
}

async fn seed_metadata(client: &ChClient, rows: &[SeedMetadataRow]) {
    client
        .insert_block("metric_metadata", rows)
        .await
        .expect("seed metric_metadata");
}

/// AC: `/series`/`/labels`/`/label/{name}/values` honor `start`/`end` with
/// bucket-aware bounds and return `__name__` — and, load-bearing for the
/// #30 handoff AC, a discovery query whose window is **narrower** than the
/// resident label cache's own residency window must not leak series that
/// are outside the discovery query's own window (proven here by seeding a
/// second, cache-resident series bucketed well before the query window and
/// asserting it is absent from every discovery result).
#[tokio::test]
async fn discovery_endpoints_honor_the_query_window_and_include_name() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_discovery");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;
    // A cache-resident series bucketed 3 buckets before `recent_bucket` —
    // inside the 24h cache residency window below, but outside the
    // discovery query's own narrow [recent_bucket, recent_bucket] window.
    let older_bucket = recent_bucket - 3 * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 2,
                unix_milli: older_bucket,
                labels: r#"{"job":"stale"}"#.to_string(),
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    // Both fingerprints are cache-resident (proving the leak-check below is
    // meaningful: the cache's own superset genuinely contains the older,
    // out-of-window series).
    assert_eq!(
        cache
            .tsdb_snapshot(
                &no_tenant(),
                pulsus_read::metrics::labels::TSDB_TOP_METRIC_NAMES
            )
            .num_series,
        2
    );

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let window = DataWindow {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
    };
    let filters = vec![DiscoveryFilter {
        metric_name: Some("up".to_string()),
        name_matchers: vec![],
        matchers: vec![],
    }];

    let series = engine
        .series(&no_tenant(), &filters, window, None)
        .await
        .expect("series")
        .0;
    assert_eq!(
        series.len(),
        1,
        "the older, out-of-window series must not leak into /series: {series:?}"
    );
    assert!(series[0].contains(&("__name__".to_string(), "up".to_string())));
    assert!(series[0].contains(&("job".to_string(), "api".to_string())));

    let names = engine
        .label_names(&no_tenant(), &filters, window, None)
        .await
        .expect("label_names")
        .0;
    assert!(names.contains(&"__name__".to_string()));
    assert!(names.contains(&"job".to_string()));

    let values = engine
        .label_values(&no_tenant(), "job", &filters, window, None)
        .await
        .expect("label_values")
        .0;
    assert_eq!(values, vec!["api".to_string()]);

    let name_values = engine
        .label_values(&no_tenant(), "__name__", &filters, window, None)
        .await
        .expect("label_values(__name__)")
        .0;
    assert_eq!(name_values, vec!["up".to_string()]);

    // Widening the window to cover both buckets recovers the older series
    // too — proving the narrower result above was genuine window-filtering,
    // not a bug that always drops it.
    let wide_window = DataWindow {
        start_ms: older_bucket,
        end_ms: recent_bucket,
    };
    let wide_series = engine
        .series(&no_tenant(), &filters, wide_window, None)
        .await
        .expect("series (wide window)")
        .0;
    assert_eq!(wide_series.len(), 2);

    drop_database(&bootstrap, db).await;
}

/// Issue #280: upstream Prometheus (the metrics API's reference of
/// record, issue #283) compiles every label-matcher regex with Go's
/// `regexp` — RE2 — inside `promql/parser`, so a pattern RE2 rejects is
/// a **400 `bad_data`** there. This engine cannot reach that verdict at
/// plan time: the vendored parser compiles with the Rust `regex` crate,
/// which ACCEPTS `\p{Alphabetic}` (a Unicode property RE2 has no table
/// for) — asserted below, so the premise of this test cannot rot
/// silently. The pattern therefore reaches ClickHouse *by design* (RE2
/// is the authority — `metrics::render::series_where`'s `PromqlRe2Fallback` exemption),
/// and before this fix ClickHouse's `Code: 427 CANNOT_COMPILE_REGEXP`
/// came back as a bare `ReadError::Clickhouse` → **500 `internal`**.
///
/// Asserted on every metrics surface that renders a user matcher into
/// SQL: the three discovery reads (always SQL — `MetricsEngine::series`'s
/// own doc: never the cache fast path) and the degraded `SqlFallback`
/// sample fetch, reached with an out-of-cache-window query on the
/// `info_cardinality_cap_..._sql_fallback_path` precedent.
///
/// The control closing the test is the other half of the invariant:
/// `a{bbb}c` is the REVERSE asymmetry (RE2 accepts it; the Rust `regex`
/// crate rejects it, which is why `RegexCache` yields
/// `FallbackReason::RegexUnsupported` and routes it to SQL). It must
/// still ANSWER — the classification must not have turned the
/// RE2-authority fallback into a rejection.
/// The connected server's own `SELECT version()` string. Issue #376: a
/// leak assertion that spells a version out is a claim about every server
/// checked against one server's spelling, and goes vacuous the moment the
/// pin moves. Reading it off the server makes the checked domain equal
/// the claimed one.
async fn live_server_version(client: &ChClient) -> String {
    use futures::StreamExt;

    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct VersionRow {
        #[serde(rename = "v")]
        version: String,
    }
    let mut stream = client
        .query_stream::<VersionRow>("SELECT version() AS v", &QuerySettings::new())
        .await
        .expect("SELECT version()");
    stream
        .next()
        .await
        .expect("one row from SELECT version()")
        .expect("decode version row")
        .version
}

#[tokio::test]
async fn an_re2_rejected_matcher_regex_is_a_client_rejection_not_a_server_error() {
    skip_unless_live!();

    // RE2 has no table for this Unicode property; the Rust `regex` crate
    // does. If a future toolchain bump made `regex` reject it too, the
    // vendored parser would reject at plan time and this test would be
    // exercising nothing — so pin the premise.
    const RE2_REJECTED: &str = r"\p{Alphabetic}";
    assert!(
        regex::Regex::new(&format!("^(?:{RE2_REJECTED})$")).is_ok(),
        "premise: the Rust `regex` crate must ACCEPT {RE2_REJECTED:?}"
    );

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_re2_rejected_matcher");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    // 2 days back: outside the 24h cache window (forcing `SqlFallback` on
    // the query path), inside the 7-day raw retention TTL.
    let old_bucket = ((now - 2 * 24 * 3_600_000) / bucket) * bucket;
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: old_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: old_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let window = DataWindow {
        start_ms: old_bucket,
        end_ms: old_bucket,
    };

    // The `/api/v1/series` route verbatim: parse -> series_selector ->
    // DiscoveryFilter (`prom_api::handlers::parse_match_selectors`).
    let expr = parse(&format!(r#"up{{job=~"\{RE2_REJECTED}"}}"#)).expect(
        "the vendored parser must ACCEPT this matcher (it compiles with the Rust `regex` crate)",
    );
    let (metric_name, name_matchers, matchers) =
        pulsus_promql::series_selector(&expr).expect("series_selector");
    assert_eq!(matchers.len(), 1);
    assert_eq!(matchers[0].value, RE2_REJECTED, "matcher reaches SQL raw");
    let filters = vec![DiscoveryFilter {
        metric_name,
        name_matchers,
        matchers,
    }];

    // Issue #376: the forbidden version string is read off the CONNECTED
    // server rather than spelled out here, so this assertion follows
    // whatever server the suite runs against and survives the next
    // upgrade untouched. The hermetic half of the same claim lives in
    // `metrics::dispatch`'s unit tests, which derive it from their own
    // captured fixture.
    let server_version = live_server_version(&client).await;
    assert!(
        server_version
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_digit()),
        "premise: SELECT version() must return a version number, got {server_version:?}"
    );

    let expect_rejection = |err: ReadError, surface: &str| {
        match err {
            ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher { detail }) => {
                // ClickHouse's own framing, its RE2 wiki pointer and its
                // version banner must not reach the client body.
                for leak in ["DB::Exception", "Code: 427", "wiki/Syntax", "version "] {
                    assert!(
                        !detail.contains(leak),
                        "{surface}: {leak:?} leaked: {detail:?}"
                    );
                }
                assert!(
                    !detail.contains(server_version.as_str()),
                    "{surface}: the connected server's own version {server_version:?} leaked:                      {detail:?}"
                );
                assert!(
                    detail.contains(RE2_REJECTED),
                    "{surface}: detail must name the pattern, got {detail:?}"
                );
            }
            other => panic!("{surface}: expected InvalidRegexMatcher, got {other:?}"),
        }
    };

    expect_rejection(
        engine
            .series(&no_tenant(), &filters, window, None)
            .await
            .expect_err("series"),
        "series",
    );
    expect_rejection(
        engine
            .label_names(&no_tenant(), &filters, window, None)
            .await
            .expect_err("label_names"),
        "label_names",
    );
    expect_rejection(
        engine
            .label_values(&no_tenant(), "job", &filters, window, None)
            .await
            .expect_err("label_values"),
        "label_values",
    );

    // The sample-fetch path: an out-of-cache-window instant query routes
    // through `SqlFallback`, which renders the same matcher into SQL.
    let params = MetricQueryParams {
        start_ms: old_bucket,
        end_ms: old_bucket,
        step_ms: 0,
        peer_view: None,
    };
    expect_rejection(
        engine
            .query(&no_tenant(), &expr, &params)
            .await
            .expect_err("query"),
        "query",
    );

    // Control: RE2 accepts `a{bbb}c`, the Rust `regex` crate does not —
    // the asymmetry the SQL fallback exists to serve. It must ANSWER.
    const RE2_ACCEPTED: &str = "a{bbb}c";
    assert!(
        regex::Regex::new(&format!("^(?:{RE2_ACCEPTED})$")).is_err(),
        "premise: the Rust `regex` crate must REJECT {RE2_ACCEPTED:?}"
    );
    let control_expr = parse(&format!(r#"up{{job=~"{RE2_ACCEPTED}"}}"#)).expect("parse (control)");
    let (c_name, c_name_matchers, c_matchers) =
        pulsus_promql::series_selector(&control_expr).expect("series_selector (control)");
    let control_filters = vec![DiscoveryFilter {
        metric_name: c_name,
        name_matchers: c_name_matchers,
        matchers: c_matchers,
    }];
    let control = engine
        .series(&no_tenant(), &control_filters, window, None)
        .await
        .expect("an RE2-valid pattern must still be answered, not rejected")
        .0;
    assert!(
        control.is_empty(),
        "`a{{bbb}}c` matches no seeded job, but the query must SUCCEED: {control:?}"
    );
    engine
        .query(&no_tenant(), &control_expr, &params)
        .await
        .expect("an RE2-valid pattern must still be answered on the query path too");

    drop_database(&bootstrap, db).await;
}

/// Issue #309: #280 closed the RE2-rejected matcher only on paths that
/// reach storage. A **warm, in-window** cache resolves matchers in-process
/// via `metrics::labels`' compiled-regex cache and never asks ClickHouse,
/// so `\p{Alphabetic}` came back `200` with an empty vector — a silently
/// wrong answer where upstream Prometheus (reference of record, #283)
/// answers `400`.
///
/// The fixture is the mirror image of the #280 test above: the series is
/// seeded in the CURRENT bucket and the cache is refreshed, so
/// `cache.is_warm()` AND the query window sits inside the cache window —
/// the exact configuration that used to answer in-process.
///
/// The metric-absent case is asserted as a **differential against the
/// degraded path** and as a rejection on both: ClickHouse compiles a
/// matcher regex only when it actually evaluates `match()`, so the series
/// read tests each pattern once against a constant (issue #315), and a
/// selector naming a metric with no stored rows is a `400` too. The warm
/// cache never disagrees with the authority — which is what is pinned
/// here.
///
/// Control (the half that matters more — over-rejecting breaks valid
/// queries): `a{bbb}c`, which RE2 accepts and the Rust crate rejects, must
/// still ANSWER on the same warm cache.
#[tokio::test]
async fn a_warm_cache_does_not_answer_an_re2_rejected_matcher_in_process() {
    skip_unless_live!();

    const RE2_REJECTED: &str = r"\p{Alphabetic}";
    assert!(
        regex::Regex::new(&format!("^(?:{RE2_REJECTED})$")).is_ok(),
        "premise: the Rust `regex` crate must ACCEPT {RE2_REJECTED:?}"
    );

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_warm_cache_re2_matcher");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm(), "the defect only exists on a WARM cache");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    // In-window on both edges: the cache is authoritative here, so nothing
    // degrades to `SqlFallback` for a cold/stale/out-of-window reason.
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };

    /// The client-facing rejection every path here owes: a `400`-class
    /// `InvalidRegexMatcher` naming the user's pattern and leaking none of
    /// ClickHouse's framing. Issue #324 note: the detail must carry the
    /// pattern the USER wrote, never the `(?-s)` flag the SQL renderer
    /// prefixes — both routes render one body.
    fn expect_re2_rejection<T: std::fmt::Debug>(result: Result<T, ReadError>, surface: &str) {
        match result {
            Err(ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher { detail })) => {
                assert!(
                    detail.contains(RE2_REJECTED),
                    "{surface}: detail must name the pattern, got {detail:?}"
                );
                assert!(
                    detail.starts_with("^(?:"),
                    "{surface}: the rendered SQL flag leaked into the client body: {detail:?}"
                );
                for leak in ["DB::Exception", "Code: 427", "wiki/Syntax", "version "] {
                    assert!(
                        !detail.contains(leak),
                        "{surface}: {leak:?} leaked: {detail:?}"
                    );
                }
            }
            other => panic!("{surface}: expected InvalidRegexMatcher, got {other:?}"),
        }
    }

    let expr = parse(&format!(r#"up{{job=~"\{RE2_REJECTED}"}}"#)).expect("parse");
    expect_re2_rejection(
        engine.query(&no_tenant(), &expr, &params).await,
        "warm cache, in-process",
    );

    // The metric-absent selector: warm cache vs the degraded path must
    // agree. The degraded path is reached with a window reaching back
    // before `covered_from_ms` (the #280 test's own `SqlFallback` route).
    //
    // Issue #315 upgraded what they must agree ON. ClickHouse compiles a
    // `match()` pattern only when it evaluates it on a row, so with no
    // stored rows for this metric NOTHING compiled and both paths answered
    // an empty `200` — honest agreement with a wrong answer, since upstream
    // Prometheus answers `400`. The constant compile probe
    // (`metrics::sql::re2_compile_probe`) makes RE2 adjudicate the pattern
    // during query analysis instead, so both paths now reject.
    let absent = parse(&format!(r#"absent_metric{{job=~"\{RE2_REJECTED}"}}"#)).expect("parse");
    let degraded_params = MetricQueryParams {
        start_ms: recent_bucket - 2 * 24 * 3_600_000,
        end_ms: recent_bucket - 2 * 24 * 3_600_000,
        step_ms: 0,
        peer_view: None,
    };
    let warm = engine.query(&no_tenant(), &absent, &params).await;
    let degraded = engine.query(&no_tenant(), &absent, &degraded_params).await;
    assert_eq!(
        format!("{warm:?}"),
        format!("{degraded:?}"),
        "the warm cache must never disagree with the storage authority"
    );
    expect_re2_rejection(warm, "metric-absent, warm");
    expect_re2_rejection(degraded, "metric-absent, degraded");

    // The control that keeps the probe honest: an RE2-VALID pattern against
    // the same absent metric must still answer an empty result, not a 400.
    // Over-rejecting is the worse failure — a pattern the reference accepts
    // has to keep working.
    for pattern in ["ap.*", "api|web", "a{bbb}c", ".+"] {
        let expr = parse(&format!(r#"absent_metric{{job=~"{pattern}"}}"#)).expect("parse");
        for (label, query_params) in [("warm", &params), ("degraded", &degraded_params)] {
            engine
                .query(&no_tenant(), &expr, query_params)
                .await
                .unwrap_or_else(|e| {
                    panic!("{label}: {pattern:?} is RE2-valid and must answer, got {e:?}")
                });
        }
    }

    // Control: RE2 accepts `a{bbb}c` (a literal brace). The Rust crate
    // rejects the raw text, which is why this used to take the storage
    // round-trip; issue #317's rewrite gives it RE2's reading, so the warm
    // cache now answers it in-process. Either way it must ANSWER.
    const RE2_ACCEPTED: &str = "a{bbb}c";
    assert!(
        regex::Regex::new(&format!("^(?:{RE2_ACCEPTED})$")).is_err(),
        "premise: the Rust `regex` crate must REJECT the RAW {RE2_ACCEPTED:?}"
    );
    for pattern in [RE2_ACCEPTED, "ap.*", "api|web"] {
        let expr = parse(&format!(r#"up{{job=~"{pattern}"}}"#)).expect("parse (control)");
        engine
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{pattern}: an RE2-valid pattern must answer, got {e:?}"));
    }

    drop_database(&bootstrap, db).await;
}

/// AC: an empty `match[]` (`filters == []`) for `/labels`/
/// `/label/{name}/values` is Prometheus's own "no filter" contract —
/// every series in the window, unfiltered.
#[tokio::test]
async fn label_names_with_no_filters_covers_every_metric_in_window() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_discovery_unfiltered");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "http_requests_total".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"status":"200"}"#.to_string(),
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let window = DataWindow {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
    };

    let names = engine
        .label_names(&no_tenant(), &[], window, None)
        .await
        .expect("label_names (unfiltered)")
        .0;
    assert!(names.contains(&"__name__".to_string()));
    assert!(names.contains(&"job".to_string()));
    assert!(names.contains(&"status".to_string()));

    let metric_names = engine
        .label_values(&no_tenant(), "__name__", &[], window, None)
        .await
        .expect("label_values(__name__) (unfiltered)")
        .0;
    assert_eq!(
        metric_names,
        vec!["http_requests_total".to_string(), "up".to_string()]
    );

    drop_database(&bootstrap, db).await;
}

/// A regex matcher (`=~`) narrows a discovery filter exactly like it
/// narrows a query selector — proven against real ClickHouse `match()`.
#[tokio::test]
async fn series_applies_regex_matchers() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_discovery_regex");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "http_requests_total".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"status":"500"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "http_requests_total".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"status":"200"}"#.to_string(),
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let window = DataWindow {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
    };
    let filters = vec![DiscoveryFilter {
        metric_name: Some("http_requests_total".to_string()),
        name_matchers: vec![],
        matchers: vec![LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Re,
            value: "5..".to_string(),
        }],
    }];

    let series = engine
        .series(&no_tenant(), &filters, window, None)
        .await
        .expect("series")
        .0;
    assert_eq!(series.len(), 1);
    assert!(series[0].contains(&("status".to_string(), "500".to_string())));

    drop_database(&bootstrap, db).await;
}

/// Code-review round-1 fix (matcher-only `match[]`): a `DiscoveryFilter`
/// with `metric_name: None` — the engine-level shape
/// `pulsus_promql::series_selector` now produces for a bare-matcher
/// `match[]` selector like `{job="api"}` — must resolve across **every**
/// metric name, not just one, proven against real ClickHouse with two
/// distinct metric families sharing the same `job` label.
#[tokio::test]
async fn series_with_a_matcher_only_filter_matches_across_metric_names() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_discovery_matcher_only");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "http_requests_total".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api","code":"200"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 3,
                unix_milli: recent_bucket,
                labels: r#"{"job":"web"}"#.to_string(),
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let window = DataWindow {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
    };
    let filters = vec![DiscoveryFilter {
        metric_name: None,
        name_matchers: vec![],
        matchers: vec![LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        }],
    }];

    let series = engine
        .series(&no_tenant(), &filters, window, None)
        .await
        .expect("series")
        .0;
    let names: Vec<&str> = series
        .iter()
        .map(|pairs| {
            pairs
                .iter()
                .find(|(k, _)| k == "__name__")
                .map(|(_, v)| v.as_str())
                .expect("__name__ present")
        })
        .collect();
    assert_eq!(
        series.len(),
        2,
        "expected both up and http_requests_total: {series:?}"
    );
    assert!(names.contains(&"up"));
    assert!(names.contains(&"http_requests_total"));
    // The job="web" series must not match.
    assert!(
        !series
            .iter()
            .any(|pairs| pairs.contains(&("job".to_string(), "web".to_string())))
    );

    drop_database(&bootstrap, db).await;
}

/// AC: `metadata` reads `metric_metadata`, every distinct descriptor of a
/// name (issue #500): `up`'s two helps are two entries.
#[tokio::test]
async fn metadata_lists_each_descriptor_of_a_name() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_metadata");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    seed_metadata(
        &client,
        &[
            SeedMetadataRow {
                org_id: String::new(),
                metric_name: "up".to_string(),
                metric_type: "gauge".to_string(),
                help: "old help".to_string(),
                unit: "".to_string(),
                updated_ns: now_ms() * 1_000_000 - 1_000,
            },
            SeedMetadataRow {
                org_id: String::new(),
                metric_name: "up".to_string(),
                metric_type: "gauge".to_string(),
                help: "1 if the target is healthy".to_string(),
                unit: "".to_string(),
                updated_ns: now_ms() * 1_000_000,
            },
            SeedMetadataRow {
                org_id: String::new(),
                metric_name: "http_requests_total".to_string(),
                metric_type: "counter".to_string(),
                help: "total requests".to_string(),
                unit: "requests".to_string(),
                updated_ns: now_ms() * 1_000_000,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    let all = engine
        .metadata(&no_tenant(), None, None, None)
        .await
        .expect("metadata (all)");
    assert_eq!(all.len(), 3);
    let up_helps: Vec<&str> = all
        .iter()
        .filter(|m| m.name == "up")
        .map(|m| m.help.as_str())
        .collect();
    assert_eq!(
        up_helps,
        ["1 if the target is healthy", "old help"],
        "each descriptor of up, in help order"
    );

    let scoped = engine
        .metadata(&no_tenant(), Some("http_requests_total"), None, None)
        .await
        .expect("metadata (scoped)");
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].metric_type, "counter");
    assert_eq!(scoped[0].unit, "requests");

    let limited = engine
        .metadata(&no_tenant(), None, Some(1), None)
        .await
        .expect("metadata (limited)");
    assert_eq!(limited.len(), 1);

    drop_database(&bootstrap, db).await;
}

/// Issue #603's case, two rows for one name with the SAME `updated_ns` and
/// no field in common: since issue #500 they are two descriptors, and the
/// read serves each whole — never a tuple assembled from both.
#[tokio::test]
async fn two_descriptors_with_one_updated_ns_are_both_served_whole() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_metadata_tie");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let at = now_ms() * 1_000_000;
    seed_metadata(
        &client,
        &[
            SeedMetadataRow {
                org_id: String::new(),
                metric_name: "up".to_string(),
                metric_type: "gauge".to_string(),
                help: "help a".to_string(),
                unit: "unit_a".to_string(),
                updated_ns: at,
            },
            SeedMetadataRow {
                org_id: String::new(),
                metric_name: "up".to_string(),
                metric_type: "counter".to_string(),
                help: "help b".to_string(),
                unit: "unit_b".to_string(),
                updated_ns: at,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    let rows = engine
        .metadata(&no_tenant(), Some("up"), None, None)
        .await
        .expect("metadata (tied)");
    let got: Vec<(&str, &str, &str)> = rows
        .iter()
        .map(|m| (m.metric_type.as_str(), m.help.as_str(), m.unit.as_str()))
        .collect();
    assert_eq!(
        got,
        [
            ("counter", "help b", "unit_b"),
            ("gauge", "help a", "unit_a")
        ],
        "both descriptors, each whole"
    );

    drop_database(&bootstrap, db).await;
}

/// AC: `status/tsdb` reports `numSeries`/top cardinality. Code-review
/// round-1 fix: `numSamples` was dropped (never a real Prometheus
/// `headStats` field, and serving it required a live ClickHouse `count()`
/// over `metric_samples`, violating the zero-ClickHouse contract) — this
/// test deliberately seeds **no** `metric_samples` rows at all, proving
/// `tsdb_status` never touches that table.
#[tokio::test]
async fn tsdb_status_reports_series_counts_with_zero_sample_table_access() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_tsdb_status");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"job":"web"}"#.to_string(),
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    let status = engine
        .tsdb_status(
            &no_tenant(),
            pulsus_read::metrics::labels::TSDB_TOP_METRIC_NAMES,
        )
        .await
        .expect("tsdb_status");
    assert_eq!(status.num_series, 2);
    assert_eq!(
        status.series_count_by_metric_name,
        vec![("up".to_string(), 2)]
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #85 (M6-08c): the name-less/regex-`__name__` selector end-to-end
/// through the live engine — the round-1 review's live-reader test gap.
/// Proves, against real ClickHouse:
///   - name-regex filtering (the `other_metric` series never appears);
///   - per-series metric names in the rendered output (`__name__` spliced
///     per matched metric, not synthesized from a single spec name);
///   - a fingerprint shared across two metric names yields one series per
///     `(metric_name, fingerprint)` pair — no cross-group duplication or
///     merging;
///   - the explain trace carries exactly ONE flat `sample_fetch` whose
///     SQL is the `PREWHERE metric_name IN (…) … fingerprint IN (…)`
///     shape (one round trip, never a global scan or per-metric queries);
///   - a fan-out cap below the matched-name count fails with the named
///     query-too-broad error instead of fetching.
#[tokio::test]
async fn nameless_selector_fans_out_with_per_series_names_and_one_flat_in_set_fetch() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_nameless_fanout");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    // One label set under http_a_total and http_b_total: two series, two
    // IDs (issue #623); other_metric must be pruned by the name regex.
    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "http_a_total".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "http_b_total".to_string(),
                fingerprint: 3,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "other_metric".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
        ],
    )
    .await;
    seed_samples(
        &client,
        &[
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                value: 11.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 3,
                unix_milli: recent_bucket,
                value: 22.0,
            },
            SeedSampleRow {
                org_id: String::new(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                value: 99.0,
            },
        ],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let engine = MetricsEngine::new(engine_client, Arc::clone(&cache), engine_config(db));

    let expr = parse(r#"{__name__=~"http_.*", job="api"}"#).expect("parse");
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    let (result, _annotations, explain) = engine
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .expect("query_explained");

    // Exactly one flat IN-set fetch — never one query per metric, never
    // an unfiltered scan.
    let fetches: Vec<_> = explain
        .stages
        .iter()
        .filter(|s| s.name == "sample_fetch")
        .collect();
    assert_eq!(fetches.len(), 1, "one flat fetch: {:#?}", explain.stages);
    let sql = &fetches[0].sql;
    assert!(
        sql.contains("fingerprint IN ('1', '3')"),
        "the fetch reads exactly the regex-matched metrics' IDs: {sql}"
    );
    assert!(!sql.contains("other_metric"), "{sql}");

    match result {
        QueryResult::Vector(mut samples) => {
            samples.sort_by(|a, b| a.labels.cmp(&b.labels));
            assert_eq!(
                samples.len(),
                2,
                "one series per (metric_name, fp): {samples:?}"
            );
            let name_of = |sample: &pulsus_read::VectorSample| {
                sample
                    .labels
                    .iter()
                    .find(|(k, _)| k == "__name__")
                    .map(|(_, v)| v.clone())
                    .expect("per-series __name__ present")
            };
            let mut by_name: Vec<(String, f64)> =
                samples.iter().map(|s| (name_of(s), s.value)).collect();
            by_name.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                by_name,
                vec![
                    ("http_a_total".to_string(), 11.0),
                    ("http_b_total".to_string(), 22.0),
                ],
                "per-series names with each series' own value"
            );
            assert!(
                samples
                    .iter()
                    .all(|s| s.labels.contains(&("job".to_string(), "api".to_string())))
            );
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    // Cap below the matched-name count: the named fan-out error, before
    // any fetch.
    let capped_engine = MetricsEngine::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (capped engine client)"),
        cache,
        MetricsConfig {
            // Issue #398: the per-query ClickHouse memory ceiling; the
            // production default, so this fixture keeps today's behaviour.
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            max_metric_fanout: 1,
            ..engine_config(db)
        },
    );
    let err = capped_engine
        .query(&no_tenant(), &expr, &params)
        .await
        .expect_err("fan-out above the cap must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("query too broad") && msg.contains("fan-out cap"),
        "named metric-fan-out rejection, got {msg:?}"
    );

    drop_database(&bootstrap, db).await;
}

/// M7-A5a end-to-end against real ClickHouse: the metrics read path
/// UNCONDITIONALLY dual-reads `metric_samples` + `metric_hist_samples`,
/// merges by `unix_milli`, and decodes histogram value columns into the
/// value model. Proven by:
///  - a **float** metric queried instant returns its float value unchanged
///    (the dual-read leaves the float path byte-identical — its
///    complementary histogram read is empty), and
///  - a **histogram** metric queried instant AND range reaches the value
///    model as a histogram-valued result (`h: Some`) — observable as the
///    A5a `HistogramResultUnsupported` rejection, which is only reachable
///    if the hist row was fetched, merged, and decoded (a fetch/merge/decode
///    failure would instead yield an empty vector or a decode error).
#[tokio::test]
async fn dual_read_merges_and_decodes_histogram_samples_end_to_end() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_dual_read_hist");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    // Two series: a float `up{job="api"}` (fp 1) and a native-histogram
    // `req_seconds{job="api"}` (fp 2). Both registered in metric_series so
    // the label cache resolves them; the float goes to metric_samples, the
    // histogram to metric_hist_samples.
    seed_series(
        &client,
        &[
            SeedSeriesRow {
                metric_name: "up".to_string(),
                fingerprint: 1,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
            SeedSeriesRow {
                metric_name: "req_seconds".to_string(),
                fingerprint: 2,
                unix_milli: recent_bucket,
                labels: r#"{"job":"api"}"#.to_string(),
            },
        ],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            value: 42.0,
        }],
    )
    .await;
    seed_hist_samples(
        &client,
        &[SeedHistRow {
            org_id: String::new(),
            fingerprint: 2,
            unix_milli: recent_bucket,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 4,
            sum: 5.0,
            pos_span_offsets: vec![0],
            pos_span_lengths: vec![3],
            pos_bucket_deltas: vec![1, 1, -1],
            neg_span_offsets: vec![],
            neg_span_lengths: vec![],
            neg_bucket_deltas: vec![],
            custom_values: vec![],
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());

    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };

    // The float metric converts unchanged (dual-read's complementary hist
    // read is empty for `up`).
    let (float, _annotations) = engine
        .query(&no_tenant(), &parse("up").expect("parse"), &params)
        .await
        .expect("float query ok");
    match float {
        QueryResult::Vector(v) => {
            assert_eq!(v.len(), 1);
            assert_eq!(v[0].value, 42.0);
        }
        other => panic!("expected Vector, got {other:?}"),
    }

    // The histogram metric was fetched from metric_hist_samples, merged,
    // and decoded — reaching the value model as a histogram and (M7-A5b-i)
    // now ENCODING as `QueryResult::VectorHist` instead of the A5a
    // `HistogramResultUnsupported` reject: proves the hist row was
    // dual-read, merged, decoded, and `to_float`'d end to end.
    let (hist_instant, _annotations) = engine
        .query(&no_tenant(), &parse("req_seconds").expect("parse"), &params)
        .await
        .expect("histogram instant query ok");
    match hist_instant {
        QueryResult::VectorHist(samples) => {
            assert_eq!(samples.len(), 1);
            match &samples[0].value {
                pulsus_read::logql::HistOrFloat::Hist(hist) => {
                    assert_eq!(hist.count, 4.0);
                    assert_eq!(hist.sum, 5.0);
                    // Issue #125 (AC6): the seed row was written WITHOUT
                    // the counter_reset_hint column (SeedHistRow is the
                    // pre-#125 shape), so the read path fetched the
                    // column DEFAULT 0 and decoded it to Unknown.
                    assert_eq!(
                        hist.counter_reset_hint,
                        pulsus_model::CounterResetHint::Unknown,
                        "stored hint 0 must decode to Unknown end to end"
                    );
                }
                other => panic!("expected Hist, got {other:?}"),
            }
        }
        other => panic!("expected VectorHist, got {other:?}"),
    }

    // The matrix path is exercised independently (range query).
    let range_params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket + 60_000,
        step_ms: 60_000,
        peer_view: None,
    };
    let (hist_range, _annotations) = engine
        .query(
            &no_tenant(),
            &parse("req_seconds").expect("parse"),
            &range_params,
        )
        .await
        .expect("histogram range query ok");
    match hist_range {
        QueryResult::MatrixHist(series_list) => {
            assert_eq!(series_list.len(), 1);
            assert!(
                series_list[0]
                    .points
                    .iter()
                    .any(|(_, v)| matches!(v, pulsus_read::logql::HistOrFloat::Hist(_))),
                "range materialization carries the histogram through"
            );
        }
        other => panic!("expected MatrixHist, got {other:?}"),
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #316: a name-less (`{__name__=~"…"}`) selector had **no SQL
/// fallback** (issue #85), so an uncompilable matcher regex could
/// not reach #280's ClickHouse classifier — it surfaced as a `422
/// execution` degraded-cache error, or, when the name matchers matched
/// nothing so the label matchers were never compiled, as `200` with an
/// empty result. Upstream Prometheus compiles every matcher in its parser
/// and answers `400 bad_data` (reference of record, #283).
///
/// Pinned across the three fixtures that used to give three different
/// answers — a name matcher that matches, one that matches nothing, and a
/// window the cache cannot serve at all — plus the boundary this fix
/// deliberately does not cross: a pattern that is merely *screened*
/// (undecidable in process) is looked up, and the database says whether it is
/// valid, as for a concrete name (issue #988).
#[tokio::test]
async fn a_nameless_selector_with_an_uncompilable_matcher_is_bad_data_not_execution() {
    skip_unless_live!();

    // `[a--b]` is a backwards range `a`..`-` in RE2, which rejects it —
    // and a *difference* operator in the Rust crate, which accepts it, so
    // the vendored parser admits the query and the pattern reaches the
    // engine. Issue #317's rewrite gives the crate RE2's reading, under
    // which it no longer compiles; this is the shape that makes the
    // name-less path's verdict reference-matching rather than a guess.
    const INVALID: &str = "[a--b]";
    assert!(
        regex::Regex::new(&format!("^(?:{INVALID})$")).is_ok(),
        "premise: the RAW {INVALID:?} must compile, or the parser rejects it first"
    );
    assert!(
        pulsus_promql::parse(&format!(r#"up{{job=~"{INVALID}"}}"#)).is_ok(),
        "premise: the query must parse, or the engine never sees the matcher"
    );

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_nameless_invalid_regex");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;
    seed_series(
        &client,
        &[SeedSeriesRow {
            metric_name: "up".to_string(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            labels: r#"{"job":"api"}"#.to_string(),
        }],
    )
    .await;
    seed_samples(
        &client,
        &[SeedSampleRow {
            org_id: String::new(),
            fingerprint: 1,
            unix_milli: recent_bucket,
            value: 1.0,
        }],
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));
    let warm = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };
    // Reaches back before the cache's covered window: `Unresolvable` before
    // a single matcher is examined.
    let out_of_window = MetricQueryParams {
        start_ms: recent_bucket - 2 * 24 * 3_600_000,
        end_ms: recent_bucket - 2 * 24 * 3_600_000,
        step_ms: 0,
        peer_view: None,
    };

    fn expect_bad_data<T: std::fmt::Debug>(result: Result<T, ReadError>, case: &str) {
        match result {
            Err(ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher { detail })) => {
                assert!(
                    detail.starts_with(r"^(?:[a--b])$, error: "),
                    "{case}: detail must carry #280's shape, got {detail:?}"
                );
            }
            Err(other) => panic!("{case}: expected InvalidRegexMatcher, got {other:?}"),
            Ok(value) => panic!("{case}: an uncompilable matcher must not answer: {value:?}"),
        }
    }

    // (a) the name matcher matches a resident metric — used to be `422`.
    expect_bad_data(
        engine
            .query(
                &no_tenant(),
                &parse(&format!(r#"{{__name__=~"up.*",job=~"{INVALID}"}}"#)).expect("parse"),
                &warm,
            )
            .await,
        "name matcher matches",
    );
    // (b) the name matcher matches nothing, so the label matcher was never
    // compiled — used to be `200` with an empty result.
    expect_bad_data(
        engine
            .query(
                &no_tenant(),
                &parse(&format!(r#"{{__name__=~"nothing.*",job=~"{INVALID}"}}"#)).expect("parse"),
                &warm,
            )
            .await,
        "name matcher matches nothing",
    );
    // (c) the `__name__` regex itself, and (d) a window the cache cannot
    // serve — the check runs before the resolver, so a cold/out-of-window
    // cache cannot mask a malformed request.
    expect_bad_data(
        engine
            .query(
                &no_tenant(),
                &parse(&format!(r#"{{__name__=~"{INVALID}"}}"#)).expect("parse"),
                &warm,
            )
            .await,
        "invalid __name__ regex",
    );
    expect_bad_data(
        engine
            .query(
                &no_tenant(),
                &parse(&format!(r#"{{__name__=~"up.*",job=~"{INVALID}"}}"#)).expect("parse"),
                &out_of_window,
            )
            .await,
        "out-of-window cache",
    );
    // (e) a CONCRETE-name selector's second, regex `__name__` matcher:
    // evaluated in-process by `concrete_name_matches`, which likewise has
    // no storage path to delegate the verdict to. (The selector's ordinary
    // label matchers are untouched — those still fall back to SQL.)
    expect_bad_data(
        engine
            .query(
                &no_tenant(),
                &parse(&format!(r#"{{__name__="up",__name__=~"{INVALID}"}}"#)).expect("parse"),
                &warm,
            )
            .await,
        "concrete name with an invalid __name__ regex",
    );
    // The discovery surface reaches the same verdict for a concrete-name
    // selector's `__name__` matcher, which likewise has nothing to delegate
    // to.
    // A concrete metric name carrying a second, regex `__name__` matcher —
    // `concrete_name_matches`' own input, and the only spelling the parser
    // accepts for it.
    let expr = parse(&format!(r#"{{__name__="up",__name__=~"{INVALID}"}}"#)).expect("parse");
    let (metric_name, name_matchers, matchers) =
        pulsus_promql::series_selector(&expr).expect("series_selector");
    let filters = vec![DiscoveryFilter {
        metric_name,
        name_matchers,
        matchers,
    }];
    let window = DataWindow {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
    };
    expect_bad_data(
        engine.series(&no_tenant(), &filters, window, None).await,
        "series",
    );

    // Boundary: SCREENED is not INVALID. `\p{Alphabetic}` compiles here and
    // only RE2 can say whether it is valid: the lookup asks, and it is not.
    // `\p{Greek}` is.
    let screened = |class: &str| {
        parse(&format!(
            r#"{{__name__=~"up.*",job=~"\\p{{{class}}}*api"}}"#
        ))
        .expect("parse")
    };
    let rejected = engine
        .query(&no_tenant(), &screened("Alphabetic"), &warm)
        .await;
    assert!(
        matches!(
            &rejected,
            Err(ReadError::Promql(
                pulsus_promql::PromqlError::InvalidRegexMatcher { detail }
            )) if detail.contains("invalid character class range")
        ),
        "a screened pattern the database rejects: {rejected:?}"
    );
    engine
        .query(&no_tenant(), &screened("Greek"), &warm)
        .await
        .expect("a screened pattern the database accepts");

    // Controls: valid name-less selectors still answer.
    for selector in [r#"{__name__=~"up.*"}"#, r#"{__name__=~"up",job=~"ap.*"}"#] {
        engine
            .query(
                &no_tenant(),
                &parse(selector).expect("parse (control)"),
                &warm,
            )
            .await
            .unwrap_or_else(|e| panic!("{selector}: a valid selector must answer, got {e:?}"));
    }

    drop_database(&bootstrap, db).await;
}

// ---------------------------------------------------------------------
// Issue #278: selector-regex matcher semantics, on BOTH resolution paths.
// ---------------------------------------------------------------------

/// The nine `p278` label values, with the sample value that identifies
/// each. Chosen adversarially at the FRAGMENT level: each is a trap for
/// one Perl class as the Rust `regex` crate reads it and RE2 does not,
/// plus a brace run that is not a well-formed repetition.
///
/// ```text
///   U+00B5 MICRO SIGN            Unicode \w, NOT ASCII \w
///   U+0663 ARABIC-INDIC THREE    Unicode \d, NOT ASCII \d
///   U+00A0 NO-BREAK SPACE        Unicode \s, NOT RE2 \s
///   U+000B VERTICAL TAB          Unicode \s, NOT RE2 \s
///   a{,3}                        RE2 reads the literal text; the Rust
///                                crate rejects the pattern outright
/// ```
const P278_FIXTURE: &[(&str, f64)] = &[
    ("a\u{00B5}b", 1.0),
    ("a\u{0663}b", 2.0),
    ("a\u{00A0}b", 3.0),
    ("a\u{000B}b", 4.0),
    ("ab", 5.0),
    ("a{,3}", 6.0),
    ("awb", 7.0),
    ("a3b", 8.0),
    ("a b", 9.0),
];

/// Issue #278: the four selectors and the fifth negation, with the answers
/// captured from `prom/prometheus:v3.13.0` (image digest
/// `sha256:0e698e35e50d1ddc2d11a4a55b089fe62eb71358a5c204dfafd21bdf8ffe04b8`,
/// self-reporting revision `40af9c2cdc0eda00f3622e867a27f6359f7295f3` —
/// the commit `promqltest`'s `upstream-manifest.json` pins) over the same
/// nine-series fixture, read back through `GET /api/v1/query`, 2026-08-24.
///
/// The expectation is the `lbl` value of every series the reference
/// returned, sorted. Never our own output.
fn p278_expectations() -> Vec<(&'static str, Vec<&'static str>)> {
    vec![
        (r#"p278{lbl=~"a\\wb"}"#, vec!["a3b", "awb"]),
        (r#"p278{lbl=~"a\\db"}"#, vec!["a3b"]),
        (r#"p278{lbl=~"a\\sb"}"#, vec!["a b"]),
        (r#"p278{lbl=~"a{,3}"}"#, vec!["a{,3}"]),
        (
            r#"p278{lbl!~"a\\wb"}"#,
            vec![
                "a b",
                "a\u{000B}b",
                "a\u{00A0}b",
                "a\u{00B5}b",
                "a\u{0663}b",
                "a{,3}",
                "ab",
            ],
        ),
    ]
}

/// Issue #278 (the sibling-harness audit). The promqltest store — the
/// PromQL corpus's stand-in for this fetch layer — carried a second,
/// private implementation of matcher semantics
/// (`regex::Regex::new(&format!("^(?:{pattern})$"))`) that disagreed with
/// Prometheus AND with the production paths below. The corpus is
/// structurally unable to reach a line of this crate — `cargo tree -p
/// pulsus-promql -e normal,dev` shows no `pulsus-read` — so no corpus row
/// can gate the fetch layer's matcher semantics. This test is that gate.
///
/// It runs the SAME five selectors on BOTH resolution paths, because
/// #335's lesson is that a rule read off one layer can be overridden
/// below it:
///
/// * **cold** — the [`LabelCache`] is never refreshed, so
///   [`pulsus_read::FallbackReason::ColdCache`] routes the selector into
///   the `metric_series` sub-query and **ClickHouse's own RE2** renders
///   the matcher;
/// * **warm** — the cache is refreshed and the in-process rewrite
///   (`labels.rs:620`, `compile_user_regex_anchored(&re2_pattern_to_rust
///   (p))`) answers.
///
/// Both must produce the reference's answer, byte for byte on the `lbl`
/// value set.
#[tokio::test]
async fn selector_regex_matches_prometheus_on_cold_and_warm_resolution() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_engine_selector_regex");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");

    let now = now_ms();
    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now / bucket) * bucket;

    let series: Vec<SeedSeriesRow> = P278_FIXTURE
        .iter()
        .enumerate()
        .map(|(i, (lbl, _))| SeedSeriesRow {
            metric_name: "p278".to_string(),
            fingerprint: u128::from(i as u64 + 1),
            unix_milli: recent_bucket,
            // Built through serde_json, not a hand-written literal: the
            // fixture carries a control character and two non-ASCII
            // spaces, and the `labels` column must hold exactly what
            // `JSONExtractString` will hand back.
            labels: serde_json::json!({ "lbl": lbl }).to_string(),
        })
        .collect();
    let samples: Vec<SeedSampleRow> = P278_FIXTURE
        .iter()
        .enumerate()
        .map(|(i, (_, sample_value))| SeedSampleRow {
            org_id: String::new(),
            fingerprint: u128::from(i as u64 + 1),
            unix_milli: recent_bucket,
            value: *sample_value,
        })
        .collect();
    seed_series(&client, &series).await;
    seed_samples(&client, &samples).await;

    let params = MetricQueryParams {
        start_ms: recent_bucket,
        end_ms: recent_bucket,
        step_ms: 0,
        peer_view: None,
    };

    for warm in [false, true] {
        let leg = if warm {
            "WARM/label-cache"
        } else {
            "COLD/sql-fallback"
        };
        let cache_client = ChClient::new(test_config(db))
            .await
            .expect("connect (cache client)");
        let engine_client = ChClient::new(test_config(db))
            .await
            .expect("connect (engine client)");
        let cache = Arc::new(LabelCache::new(
            cache_client,
            cache_config(db, 24 * 3_600_000),
        ));
        if warm {
            cache.refresh().await.expect("refresh");
            assert!(cache.is_warm(), "the warm leg must resolve in-process");
        } else {
            assert!(
                !cache.is_warm(),
                "the cold leg must degrade to the metric_series sub-query, so ClickHouse's \
                 RE2 renders the matcher"
            );
        }
        let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

        for (query, want) in p278_expectations() {
            let expr = parse(query).unwrap_or_else(|e| panic!("parse {query}: {e}"));
            let (result, _annotations, explain) = engine
                .query_explained(&no_tenant(), &expr, &params)
                .await
                .unwrap_or_else(|e| panic!("[{leg}] {query}: {e}"));

            if !warm {
                // The cold leg must actually be the degraded path: the
                // matcher is in the selector's own lookup (issue #980
                // part 2), inside its `metric_series` sub-query, which is
                // what makes ClickHouse's RE2 the thing under test.
                let lookup = stage(&explain, "series_resolution");
                assert!(
                    lookup.sql.contains("\nFROM metric_series\n")
                        && lookup.sql.ends_with("\nLIMIT 257"),
                    "[{leg}] {query}: expected the lookup, got: {}",
                    lookup.sql
                );
            }

            let QueryResult::Vector(vector_samples) = result else {
                panic!("[{leg}] {query}: expected an instant vector");
            };
            let mut got: Vec<(String, f64)> = vector_samples
                .iter()
                .map(|sample| {
                    let lbl = sample
                        .labels
                        .iter()
                        .find(|(k, _)| k == "lbl")
                        .map(|(_, v)| v.clone())
                        .unwrap_or_else(|| panic!("[{leg}] {query}: a series without `lbl`"));
                    (lbl, sample.value)
                })
                .collect();
            got.sort_by(|a, b| a.0.cmp(&b.0));
            let mut want_pairs: Vec<(String, f64)> = want
                .iter()
                .map(|lbl| {
                    let value = P278_FIXTURE
                        .iter()
                        .find(|(l, _)| l == lbl)
                        .map(|(_, v)| *v)
                        .expect("every expected label is in the fixture");
                    ((*lbl).to_string(), value)
                })
                .collect();
            // Both sides sorted by the SAME comparator: the expectation is
            // the reference's series SET, not its response order (an
            // instant vector is unordered).
            want_pairs.sort_by(|a, b| a.0.cmp(&b.0));
            println!(
                "[{leg}] {query} -> {:?}",
                got.iter()
                    .map(|(l, v)| format!("{}={v}", l.escape_debug()))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                got,
                want_pairs,
                "[{leg}] {query} must answer exactly what prom/prometheus:v3.13.0 answered \
                 over this fixture. Escaped: got {:?}, want {:?}",
                got.iter()
                    .map(|(l, v)| (l.escape_debug().to_string(), *v))
                    .collect::<Vec<_>>(),
                want_pairs
                    .iter()
                    .map(|(l, v)| (l.escape_debug().to_string(), *v))
                    .collect::<Vec<_>>(),
            );
        }
    }

    drop_database(&bootstrap, db).await;
}

/// Issue #472 — the narrow `__name__` projection returns exactly what the
/// wide path returns.
///
/// `label_values("__name__", …)` now renders `SELECT DISTINCT metric_name`
/// where it used to read every series row and its `labels` blob. The
/// response is unchanged **by construction** (the two statements share one
/// rendered `WHERE`), and this is the live check of that: for every filter
/// shape the endpoint accepts, the narrow answer must equal the sorted,
/// deduplicated `__name__` set of `series(…)` — which still goes through
/// the untouched wide `discovery_series` path, so the two genuinely come
/// from different SQL.
///
/// **The corpus is adversarial on purpose.** A one-character name sorting
/// before everything; a name that is a strict PREFIX of another
/// (`http_requests_created` / `http_requests_total`) with a third sharing
/// only the fragment `http_request_`; a non-ASCII metric name and a
/// non-ASCII label value containing a `/`; an empty label value; a `+Inf`
/// label value.
///
/// **The window is deliberately NOT activity-bucket-aligned.** Both paths
/// floor their bounds to the activity bucket, and they must floor them the
/// same way — an aligned window could not tell a builder that floored
/// differently from one that did not floor at all.
///
/// The last filter (`{__name__=~"http_requests.*"}`) is the route this
/// issue must NOT touch: it takes the name-matcher path in both calls, so
/// equality there says the partition sent it to the untouched path.
///
/// **This test and `pulsus-server`'s `prom_api_live::
/// prom_api_name_values_bodies_and_narrow_dispatch_issue_472` are the two
/// that cover that claim — `live_discovery_fallback.rs` does not.** Issue
/// #472's AC9 attributed it there. Named by breaking rather than by
/// reading: routing the regex selector through the narrow builder left
/// `live_discovery_fallback` 2/2 green while the endpoint returned every
/// metric name, because that suite compares a warm engine against a cold
/// one and both took the broken path, so they still agreed. Its
/// warm-equals-cold assertion is a non-regression check of that route's own
/// semantics, which is real and still passes; it is not a check that the
/// narrow projection stayed away from it. Under the same break this test
/// failed 29/30 (the row below) and the HTTP suite 5/6.
#[tokio::test]
async fn label_values_name_equals_the_wide_discovery_paths_name_set() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_metrics_name_projection");
    init_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db))
        .await
        .expect("connect (target db)");
    let cache_client = ChClient::new(test_config(db))
        .await
        .expect("connect (cache client)");
    let engine_client = ChClient::new(test_config(db))
        .await
        .expect("connect (engine client)");

    let bucket = ACTIVITY_BUCKET_MS;
    let recent_bucket = (now_ms() / bucket) * bucket;
    let corpus: &[(&str, u64, &str)] = &[
        ("a", 1001, r#"{"job":"api"}"#),
        (
            "http_requests_total",
            2001,
            r#"{"instance":"host-1:9100","job":"api"}"#,
        ),
        (
            "http_requests_total",
            2002,
            r#"{"instance":"host-2:9100","job":"web"}"#,
        ),
        (
            "http_requests_total",
            2003,
            r#"{"instance":"host-3:9100","job":"api","zone":""}"#,
        ),
        (
            "http_requests_created",
            3001,
            r#"{"instance":"host-1:9100","job":"api"}"#,
        ),
        (
            "http_request_duration_seconds_bucket",
            4001,
            r#"{"instance":"host-1:9100","job":"api","le":"0.1"}"#,
        ),
        (
            "http_request_duration_seconds_bucket",
            4002,
            r#"{"instance":"host-1:9100","job":"api","le":"+Inf"}"#,
        ),
        (
            "node_cpu_seconds_total",
            5001,
            r#"{"cpu":"0","instance":"host-9:9100","job":"node","mode":"idle"}"#,
        ),
        (
            "node_cpu_seconds_total",
            5002,
            r#"{"cpu":"1","instance":"host-9:9100","job":"node","mode":"user"}"#,
        ),
        ("up", 6001, r#"{"instance":"host-1:9100","job":"api"}"#),
        ("up", 6002, r#"{"instance":"host-9:9100","job":"node"}"#),
        (
            "käse_temperatur_celsius",
            7001,
            r#"{"job":"küche","raum":"kühl/lager"}"#,
        ),
    ];
    seed_series(
        &client,
        &corpus
            .iter()
            .map(|(name, fp, labels)| SeedSeriesRow {
                metric_name: (*name).to_string(),
                fingerprint: u128::from(*fp),
                unix_milli: recent_bucket,
                labels: (*labels).to_string(),
            })
            .collect::<Vec<_>>(),
    )
    .await;

    let cache = Arc::new(LabelCache::new(
        cache_client,
        cache_config(db, 24 * 3_600_000),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let engine = MetricsEngine::new(engine_client, cache, engine_config(db));

    // Neither bound sits on an activity-bucket boundary.
    let window = DataWindow {
        start_ms: recent_bucket + 12_345,
        end_ms: recent_bucket + bucket - 6_789,
    };

    let eq = |key: &str, value: &str| LabelMatcher {
        key: key.to_string(),
        op: MatchOp::Eq,
        value: value.to_string(),
    };
    let cases: Vec<(&str, Vec<DiscoveryFilter>)> = vec![
        ("unfiltered", vec![DiscoveryFilter::default()]),
        (
            "{job=\"api\"}",
            vec![DiscoveryFilter {
                metric_name: None,
                name_matchers: vec![],
                matchers: vec![eq("job", "api")],
            }],
        ),
        (
            "{job=\"node\"}",
            vec![DiscoveryFilter {
                metric_name: None,
                name_matchers: vec![],
                matchers: vec![eq("job", "node")],
            }],
        ),
        (
            "{job=\"küche\"}",
            vec![DiscoveryFilter {
                metric_name: None,
                name_matchers: vec![],
                matchers: vec![eq("job", "küche")],
            }],
        ),
        (
            "up{job=\"api\"}",
            vec![DiscoveryFilter {
                metric_name: Some("up".to_string()),
                name_matchers: vec![],
                matchers: vec![eq("job", "api")],
            }],
        ),
        (
            "nosuchmetric",
            vec![DiscoveryFilter {
                metric_name: Some("nosuchmetric".to_string()),
                name_matchers: vec![],
                matchers: vec![],
            }],
        ),
        (
            "{__name__=~\"http_requests.*\"}",
            vec![DiscoveryFilter {
                metric_name: None,
                name_matchers: vec![LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Re,
                    value: "http_requests.*".to_string(),
                }],
                matchers: vec![],
            }],
        ),
        (
            "two match[]: {job=\"node\"} and {job=\"küche\"}",
            vec![
                DiscoveryFilter {
                    metric_name: None,
                    name_matchers: vec![],
                    matchers: vec![eq("job", "node")],
                },
                DiscoveryFilter {
                    metric_name: None,
                    name_matchers: vec![],
                    matchers: vec![eq("job", "küche")],
                },
            ],
        ),
    ];

    let mut answers: Vec<Vec<String>> = Vec::new();
    for (what, filters) in &cases {
        let narrow = engine
            .label_values(&no_tenant(), "__name__", filters, window, None)
            .await
            .unwrap_or_else(|e| panic!("label_values(__name__) for {what}: {e}"))
            .0;
        let wide_series = engine
            .series(&no_tenant(), filters, window, None)
            .await
            .unwrap_or_else(|e| panic!("series for {what}: {e}"))
            .0;
        let mut wide: Vec<String> = wide_series
            .iter()
            .filter_map(|pairs| {
                pairs
                    .iter()
                    .find(|(k, _)| k == "__name__")
                    .map(|(_, v)| v.clone())
            })
            .collect();
        wide.sort();
        wide.dedup();
        assert_eq!(
            narrow, wide,
            "{what}: the narrow name projection must return exactly the wide discovery \
             path's __name__ set"
        );
        answers.push(narrow);
    }

    // Non-vacuity: the cases must not all answer the same thing, or the
    // equalities above would hold for a builder that ignored its filter
    // entirely. The prefix pair is what the regex case discriminates —
    // `http_request_duration_seconds_bucket` shares the fragment
    // `http_request` and must be absent.
    assert_eq!(
        answers[0],
        vec![
            "a",
            "http_request_duration_seconds_bucket",
            "http_requests_created",
            "http_requests_total",
            "käse_temperatur_celsius",
            "node_cpu_seconds_total",
            "up",
        ]
    );
    assert_eq!(
        answers[1],
        vec![
            "a",
            "http_request_duration_seconds_bucket",
            "http_requests_created",
            "http_requests_total",
            "up",
        ]
    );
    assert_eq!(answers[2], vec!["node_cpu_seconds_total", "up"]);
    assert_eq!(answers[3], vec!["käse_temperatur_celsius"]);
    assert_eq!(answers[4], vec!["up"]);
    assert!(answers[5].is_empty());
    assert_eq!(
        answers[6],
        vec!["http_requests_created", "http_requests_total"]
    );
    assert_eq!(
        answers[7],
        vec!["käse_temperatur_celsius", "node_cpu_seconds_total", "up"]
    );

    drop_database(&bootstrap, db).await;
}

/// Issue #623: a series is two rows now — its activity in `metric_series`
/// and its own label row in `metric_labels`.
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

/// Seeds `rows` the way the two views fill the tables from one kind-2 row.
async fn seed_series_rows(client: &ChClient, rows: &[SeedSeriesRow]) {
    let activity: Vec<SeedActivityRow> = rows
        .iter()
        .map(|row| SeedActivityRow {
            org_id: String::new(),
            day: row.unix_milli.div_euclid(86_400_000) as u16,
            fingerprint: row.fingerprint,
            metric_name: row.metric_name.clone(),
            hours: 1u32 << (row.unix_milli.rem_euclid(86_400_000) / 3_600_000),
        })
        .collect();
    let labels: Vec<SeedLabelRow> = rows
        .iter()
        .map(|row| SeedLabelRow {
            org_id: String::new(),
            metric_name: row.metric_name.clone(),
            fingerprint: row.fingerprint,
            labels: row.labels.clone(),
            first_seen: row.unix_milli,
            last_seen: row.unix_milli,
        })
        .collect();
    client
        .insert_block("metric_series", &activity)
        .await
        .expect("seed metric_series");
    client
        .insert_block("metric_labels", &labels)
        .await
        .expect("seed metric_labels");
    // Issue #635: the label index and its values, as the two views write
    // them from the same kind-2 row.
    let mut index = Vec::new();
    let mut pairs: std::collections::BTreeMap<(String, String), i64> = Default::default();
    for row in rows {
        let map: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&row.labels).expect("canonical label JSON");
        for (key, value) in map {
            let seen = pairs
                .entry((key.clone(), value.clone()))
                .or_insert(row.unix_milli);
            *seen = (*seen).max(row.unix_milli);
            index.push(SeedIndexRow {
                org_id: String::new(),
                key,
                value,
                fingerprint: row.fingerprint,
                last_seen: row.unix_milli,
            });
        }
    }
    let values: Vec<SeedValueRow> = pairs
        .into_iter()
        .map(|((key, value), last_seen)| SeedValueRow {
            org_id: String::new(),
            key,
            value,
            last_seen,
        })
        .collect();
    client
        .insert_block("metric_label_index", &index)
        .await
        .expect("seed metric_label_index");
    client
        .insert_block("metric_label_values", &values)
        .await
        .expect("seed metric_label_values");
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedIndexRow {
    org_id: String,
    key: String,
    value: String,
    fingerprint: u128,
    /// Issue #496: the time the view gives a row, its sample's `unix_milli`.
    last_seen: i64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SeedValueRow {
    org_id: String,
    key: String,
    value: String,
    /// Issue #496: the latest `unix_milli` of the pair, as the view takes it.
    last_seen: i64,
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
