//! Issue #549: the grouped instant read over the **distributed** sample
//! tables, against a real 2-shard cluster.
//!
//! # What this guards, and why a CI step and not a session note
//!
//! The statement reads `metric_samples_dist` and `metric_hist_samples_dist`
//! inside ONE statement, unioned, with the fingerprint set as a literal
//! array. ClickHouse's `distributed_product_mode` refuses some shapes that
//! read a distributed table from inside another distributed read — and the
//! reason this statement is not one of them is narrower than "it avoids
//! nesting":
//!
//! ```text
//!   under the strict setting
//!     a distributed subquery inside a distributed read      REFUSED
//!     the nested form                                       REFUSED
//!     a derived-table wrapper around a distributed read     accepted, every setting
//! ```
//!
//! So it is the **literal fingerprint list** that keeps this statement out
//! of the refused forms, not the absence of nesting in general. That is a
//! property of the statement one edit could take away, which is what a
//! regression check is for.
//!
//! # What it asserts
//!
//! The pushed answer equals the unpushed answer over the same clustered
//! data, group for group and point for point, as raw bit patterns — the
//! same comparison `live_metrics_grouped.rs` makes on a single node, made
//! again where the rows arrive from two shards and are reduced at the
//! coordinator.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1` and requires the 2-shard
//! fixture specifically:
//!
//! ```text
//! docker compose -f ci/clickhouse-cluster/compose.yaml up -d
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_metrics_grouped_cluster
//! docker compose -f ci/clickhouse-cluster/compose.yaml down -v
//! ```

#[path = "pushed_rate_corpus/mod.rs"]
mod pushed_rate_corpus;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::ACTIVITY_BUCKET_MS;
use pulsus_promql::parser::parse;
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

const CLUSTER_NAME: &str = "pulsus_test_cluster";

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no cluster fixture; **panics** rather than
/// skipping when the gate is absent in a live CI job, so a lost `env:`
/// block reddens the build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with the 2-shard cluster fixture up to \
                 run this test (see this file's module doc)"
            );
            return;
        }
    };
}

/// Same fixture-static-IP convention as the other cluster suites (KISS
/// directive on issue #5 — dial each shard directly by IP, never a name);
/// overridable via the identical env var names.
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
        query_timeout: Duration::from_secs(60),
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

async fn init_clustered_db(db: &str) -> ChClient {
    let shard1 = ChClient::new(shard1_config("default"))
        .await
        .expect("connect to shard1 (bootstrap)");
    drop_database(&shard1, db).await;
    run_init(&shard1, &cluster_ctx(db)).await.expect("run_init");
    ChClient::new(shard1_config(db))
        .await
        .expect("connect to shard1")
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

fn now_ms() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis(),
    )
    .expect("now fits in i64")
}

fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing_dist".to_string(),
        feed_overlap_ms: 300_000,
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

fn engine_config(db: &str, grouped_push: bool) -> MetricsConfig {
    MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples_dist".to_string(),
        landing_table: None,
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
        grouped_push,
    }
}

const METRIC: &str = "grouped_cluster";
/// 40 series in 4 groups, 60 grid points at a one-minute step. The shard
/// key is `cityHash64(fingerprint)`, so the fingerprints
/// split across the two shards on their own; the test asserts the split
/// happened rather than assuming it.
const SERIES: u64 = 40;
const POINTS: i64 = 59;

/// A result series' labels and its points, values as raw bit patterns.
type Answer = Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>;

fn answer_of(r: QueryResult) -> Answer {
    let mut out: Answer = match r {
        QueryResult::Matrix(m) => m
            .into_iter()
            .map(|s| {
                (
                    s.labels,
                    s.points
                        .into_iter()
                        .map(|(t, v)| (t, v.to_bits()))
                        .collect(),
                )
            })
            .collect(),
        other => panic!("unexpected result shape: {other:?}"),
    };
    for (labels, _) in &mut out {
        labels.sort();
    }
    out.sort();
    out
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    n: u64,
}

/// The pushed and unpushed routes answer the same thing over two shards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_grouped_read_over_the_dist_tables_answers_what_the_shipped_route_does() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_cluster");
    let client = init_clustered_db(&db).await;

    let now = now_ms();
    let t = (now / 60_000) * 60_000;
    let start = t - POINTS * 60_000;
    let bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;

    let mut series = Vec::new();
    let mut samples = Vec::new();
    for fp in 1..=SERIES {
        let labels: BTreeMap<&str, String> = BTreeMap::from([
            (
                "status",
                ["200", "404", "500", "503"][(fp % 4) as usize].to_string(),
            ),
            ("instance", format!("i{fp}")),
        ]);
        series.push(SeedSeriesRow {
            metric_name: METRIC.to_string(),
            fingerprint: u128::from(fp),
            unix_milli: bucket,
            labels: serde_json::to_string(&labels).expect("labels json"),
        });
        for k in 0..=POINTS {
            samples.push(SeedSampleRow {
                org_id: String::new(),
                fingerprint: u128::from(fp),
                unix_milli: start + k * 60_000,
                value: fp as f64 + k as f64 * 0.5,
            });
        }
    }
    // Issue #623: the series land as kind-2 rows on the receiving node,
    // shard 1, whose views write its activity and lookup rows, as a push
    // does.
    let values = series
        .iter()
        .map(|r| {
            format!(
                "({now}, 2, '{}', {}, {}, '{}', 0)",
                r.metric_name, r.fingerprint, r.unix_milli, r.labels
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    client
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
        .expect("seed shard 1's metric_landing");
    client
        .insert_block("metric_samples_dist", &samples)
        .await
        .expect("seed metric_samples_dist");

    // The corpus really is split: the local table on shard 1 holds fewer
    // rows than the distributed wrapper. Without this the differential
    // could pass on a cluster that had quietly put everything on one node.
    //
    // **And the forwarding must settle before anything is counted.** An
    // insert into a Distributed table returns as soon as the rows are
    // queued — `distributed_foreground_insert` is `0` by default, so the
    // shards receive them asynchronously. Counting straight afterwards
    // reads a partial corpus and the failure looks like a lost row rather
    // than a race: measured here at 1,260 rows of 2,400, on a test that
    // had passed twice before, which is how this suite was found to be
    // missing the wait `live_metrics_cluster_fallback.rs` already has.
    //
    // **One deadline, taken before the loop, capping every poll and every
    // sleep by what is left of it** (review round 2). A poll count alone
    // did not bound the wait: each of the 240 requests carried the
    // client's own timeout, so a cluster that accepted connections and
    // never answered could hold this test for hours and still call it a
    // failed run.
    //
    // **A healthy run can need more than one poll**: a passing run was
    // measured taking two. The poll count is not a fault signal — only
    // the row count at the end is — so it is printed rather than
    // asserted, and a second poll is nothing to chase.
    const FORWARDING_DEADLINE: Duration = Duration::from_secs(60);
    let want = SERIES * (POINTS as u64 + 1);
    let dist_sql = format!(
        "SELECT toUInt64(count()) AS n FROM metric_samples_dist \
         WHERE fingerprint BETWEEN 1 AND {SERIES}"
    );
    let deadline = Instant::now() + FORWARDING_DEADLINE;
    let mut total = 0u64;
    let mut polls = 0u32;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        polls += 1;
        match tokio::time::timeout(left, count(&client, &dist_sql)).await {
            Ok(n) => total = n,
            // The deadline expired inside the request. Leave the loop
            // with whatever the last completed poll returned; the
            // assertion below is what reports it.
            Err(_) => break,
        }
        if total >= want {
            break;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        tokio::time::sleep(left.min(Duration::from_millis(250))).await;
    }
    eprintln!("[549] forwarding settled after {polls} poll(s): {total} of {want} rows");
    assert_eq!(
        total, want,
        "every seeded row must reach the distributed table before the corpus is read \
         ({polls} polls within {FORWARDING_DEADLINE:?})"
    );
    let local = count(
        &client,
        &format!(
            "SELECT toUInt64(count()) AS n FROM metric_samples \
             WHERE fingerprint BETWEEN 1 AND {SERIES}"
        ),
    )
    .await;
    assert!(
        local > 0 && local < total,
        "the corpus must straddle both shards: shard 1 holds {local} of {total}"
    );

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let pushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db, true),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db, false),
    );

    let params = MetricQueryParams {
        start_ms: start,
        end_ms: t,
        step_ms: 60_000,
    };
    for op in ["max", "min", "count", "group"] {
        let query = format!("{op} by (status) ({METRIC})");
        let expr = parse(&query).expect("parse");
        let (a, _) = pushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (pushed, clustered): {e:?}"));
        let (b, _) = unpushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (unpushed, clustered): {e:?}"));
        let (a, b) = (answer_of(a), answer_of(b));
        assert_eq!(a.len(), 4, "{query}: four groups");
        assert_eq!(
            a, b,
            "{query}: the pushed answer over the _dist tables differs from the shipped route's"
        );
    }

    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
}

async fn count(client: &ChClient, sql: &str) -> u64 {
    use futures::StreamExt;
    let mut stream = client
        .query_stream::<CountRow>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    stream.next().await.expect("a row").expect("decode").n
}

/// Issue #579, T7: shape A over the distributed tables, where every
/// series' samples were written to BOTH shards — alternate samples to each
/// shard's local table. The statement must see all of a series' rows, so
/// the pushed answer equals the unpushed one.
///
/// Part 3: the statement reads its series through the ID statement, which
/// on a cluster runs shard-local (`distributed_product_mode = 'local'`, as
/// the SQL route's does): each shard reads the samples of the series its
/// own activity table holds. The write path puts a series' activity row
/// on the shard its samples go to — every metric table is sharded by
/// `cityHash64(fingerprint)` — so each shard here holds the series rows
/// for the samples it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pushed_rate_over_the_dist_tables_sees_every_shards_rows() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_pushed_rate_cluster");
    let client = init_clustered_db(&db).await;
    let shard2 = ChClient::new(shard2_config(&db))
        .await
        .expect("connect to shard2");

    const METRIC_579: &str = "pushed_rate_cluster";
    const SERIES_579: u64 = 8;
    let now = now_ms();
    let t = (now / 60_000) * 60_000;
    let start = t - POINTS * 60_000;
    let bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;

    let mut series = Vec::new();
    let (mut on_shard1, mut on_shard2) = (Vec::new(), Vec::new());
    for fp in 1..=SERIES_579 {
        let labels: BTreeMap<&str, String> = BTreeMap::from([
            ("status", ["200", "500"][(fp % 2) as usize].to_string()),
            ("instance", format!("i{fp}")),
        ]);
        series.push(SeedSeriesRow {
            metric_name: METRIC_579.to_string(),
            fingerprint: u128::from(fp),
            unix_milli: bucket,
            labels: serde_json::to_string(&labels).expect("labels json"),
        });
        // A counter with one reset, its samples alternating between the
        // two shards.
        for k in 0..=(POINTS * 4) {
            let row = SeedSampleRow {
                org_id: String::new(),
                fingerprint: u128::from(fp),
                unix_milli: start - 300_000 + k * 15_000 + (fp as i64) * 37,
                value: if k < 120 {
                    k as f64 * fp as f64
                } else {
                    (k - 120) as f64
                },
            };
            if k % 2 == 0 {
                on_shard1.push(row);
            } else {
                on_shard2.push(row);
            }
        }
    }
    let values = series
        .iter()
        .map(|r| {
            format!(
                "({now}, 2, '{}', {}, {}, '{}', 0)",
                r.metric_name, r.fingerprint, r.unix_milli, r.labels
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    for (shard, which) in [(&client, "shard 1"), (&shard2, "shard 2")] {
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
            .unwrap_or_else(|e| panic!("seed {which}'s metric_landing: {e}"));
    }
    client
        .insert_block("metric_samples", &on_shard1)
        .await
        .expect("seed shard 1's metric_samples");
    shard2
        .insert_block("metric_samples", &on_shard2)
        .await
        .expect("seed shard 2's metric_samples");
    let per_shard = "SELECT toUInt64(count()) AS n FROM metric_samples WHERE fingerprint = 1";
    assert!(
        count(&client, per_shard).await > 0 && count(&shard2, per_shard).await > 0,
        "one series' samples must sit on both shards"
    );

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let pushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db, true),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db, false),
    );
    let params = MetricQueryParams {
        start_ms: start,
        end_ms: t,
        step_ms: 60_000,
    };
    for query in [
        format!("sum by (status) (rate({METRIC_579}[5m]))"),
        format!("avg by (status) (increase({METRIC_579}[5m]))"),
        format!("max(irate({METRIC_579}[5m]))"),
    ] {
        let expr = parse(&query).expect("parse");
        let (a, _, explain) = pushed
            .query_explained(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (pushed, clustered): {e:?}"));
        assert!(
            explain
                .stages
                .iter()
                .any(|s| s.name == "pushed_aggregate" && s.sql.starts_with("WITH ")),
            "{query}: the push was not taken: {:?}",
            explain.stages
        );
        let (b, _) = unpushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (unpushed, clustered): {e:?}"));
        let (a, b) = (answer_of(a), answer_of(b));
        assert!(!a.is_empty(), "{query}: an answer");
        assert_eq!(
            a, b,
            "{query}: the pushed answer over the _dist tables differs from the unpushed one"
        );
    }

    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
}

/// A `metric_landing` row of kind 0 (a sample) or 2 (a series' labels),
/// staged in a `Memory` table first: a row type must name every landing
/// column that has no default.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LandingStageRow {
    received_ms: i64,
    kind: u8,
    metric_name: String,
    fingerprint: u128,
    unix_milli: i64,
    value: f64,
    labels: String,
}

/// Inserts `rows` into `shard`'s own `metric_landing`, 100,000 at a time.
async fn seed_shard_landing(shard: &ChClient, which: &str, rows: &[LandingStageRow]) {
    let columns = "received_ms, kind, metric_name, fingerprint, unix_milli, value, labels";
    let run = |sql: String| async move {
        shard
            .execute(&sql, &QuerySettings::new(), Idempotency::NonIdempotent)
            .await
            .unwrap_or_else(|e| panic!("{which}: {sql}: {e}"));
    };
    run(
        "CREATE TABLE landing_seed (received_ms Int64, kind UInt8, metric_name String, \
         fingerprint UInt128, unix_milli Int64, value Float64, labels String) ENGINE = Memory"
            .to_string(),
    )
    .await;
    for block in rows.chunks(100_000) {
        run("TRUNCATE TABLE landing_seed".to_string()).await;
        shard
            .insert_block("landing_seed", block)
            .await
            .unwrap_or_else(|e| panic!("{which}: stage landing rows: {e}"));
        run(format!(
            "INSERT INTO metric_landing ({columns}) SELECT {columns} FROM landing_seed"
        ))
        .await;
    }
    run("DROP TABLE landing_seed".to_string()).await;
}

/// **C1 (issue #912).** Over two shards, the CPU chart's range push reads
/// `metric_landing_dist` on the landing route and answers what the read of
/// `metric_samples_dist` answers. Each series' samples land as kind-0 rows
/// on one shard, alternately, and every series' label row on both, as a
/// push lands them; `node_cpu_seconds_total` is 128 of the tenant's 1,328
/// series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_landing_read_over_the_dist_tables_answers_what_samples_does() {
    use pushed_rate_corpus::{CPU_METRIC, SCRAPE_MS, SeedSeries, anchor, cpu_corpus};
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_landing_cluster");
    let client = init_clustered_db(&db).await;
    let shard2 = ChClient::new(shard2_config(&db))
        .await
        .expect("connect to shard2");

    let t = anchor();
    let now = now_ms();
    let bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;
    let mut fx = cpu_corpus(t);
    fx.extend((0..1_200u128).map(|i| {
        SeedSeries {
            fp: (0x0912_00c1 << 64) | i,
            metric: "cpu_filler_total".to_string(),
            labels: vec![("i".to_string(), i.to_string())],
            samples: (0..240)
                .map(|k| (t - 3_600_000 + (k + 1) * SCRAPE_MS, k as f64))
                .collect(),
            hist: Vec::new(),
        }
    }));

    let series: Vec<LandingStageRow> = fx
        .iter()
        .map(|s| {
            let labels: BTreeMap<&str, &str> = s
                .labels
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            LandingStageRow {
                received_ms: now,
                kind: 2,
                metric_name: s.metric.clone(),
                fingerprint: s.fp,
                unix_milli: bucket,
                value: 0.0,
                labels: serde_json::to_string(&labels).expect("labels json"),
            }
        })
        .collect();
    let (mut on_shard1, mut on_shard2) = (series.clone(), series);
    for (n, s) in fx.iter().enumerate() {
        let rows = s.samples.iter().map(|(at, v)| LandingStageRow {
            received_ms: now,
            kind: 0,
            metric_name: s.metric.clone(),
            fingerprint: s.fp,
            unix_milli: *at,
            value: *v,
            labels: String::new(),
        });
        if n % 2 == 0 {
            on_shard1.extend(rows);
        } else {
            on_shard2.extend(rows);
        }
    }
    seed_shard_landing(&client, "shard 1", &on_shard1).await;
    seed_shard_landing(&shard2, "shard 2", &on_shard2).await;

    let cache = Arc::new(LabelCache::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let engine = |landing: bool| {
        let cache = Arc::clone(&cache);
        let db = db.clone();
        async move {
            let mut cfg = engine_config(&db, true);
            if landing {
                cfg.landing_table = Some("metric_landing_dist".to_string());
            }
            MetricsEngine::new(
                ChClient::new(shard1_config(&db)).await.expect("connect"),
                cache,
                cfg,
            )
            .with_clock_for_test(t)
        }
    };
    let land = engine(true).await;
    let samp = engine(false).await;

    let query = format!("sum by (mode) (rate({CPU_METRIC}[5m]))");
    let expr = parse(&query).expect("parse");
    let params = MetricQueryParams {
        start_ms: t - 600_000,
        end_ms: t,
        step_ms: SCRAPE_MS,
    };
    let (a, _, explain) = land
        .query_explained(&no_tenant(), &expr, &params)
        .await
        .unwrap_or_else(|e| panic!("{query} (landing, clustered): {e:?}"));
    assert!(
        explain
            .stages
            .iter()
            .any(|s| s.sql.contains("FROM metric_landing_dist")),
        "{query}: the landing route did not read metric_landing_dist: {:?}",
        explain.stages
    );
    let (b, _) = samp
        .query(&no_tenant(), &expr, &params)
        .await
        .unwrap_or_else(|e| panic!("{query} (samples, clustered): {e:?}"));
    let (a, b) = (answer_of(a), answer_of(b));
    assert_eq!(a.len(), 8, "{query}: one series per mode");
    assert_eq!(
        a, b,
        "{query}: the landing answer over the _dist tables differs from the samples answer"
    );

    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
