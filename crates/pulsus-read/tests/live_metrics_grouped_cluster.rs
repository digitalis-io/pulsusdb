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

const METRIC: &str = "grouped_cluster";
/// 40 series in 4 groups, 60 grid points at a one-minute step. The shard
/// key is `cityHash64(fingerprint)`, so the fingerprints
/// split across the two shards on their own; the test asserts the split
/// happened rather than assuming it.
const SERIES: u64 = 40;
const POINTS: i64 = 59;

/// A result series' labels and its points, values as raw bit patterns.
type Answer = Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>;

fn answer_of(result: QueryResult) -> Answer {
    let mut out: Answer = match result {
        QueryResult::Matrix(matrix) => matrix
            .into_iter()
            .map(|series| {
                (
                    series.labels,
                    series
                        .points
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

/// The series of the comparisons: a metric, its labels, and its value at the
/// start with what it rises by a minute.
fn compared_series() -> Vec<(&'static str, String, f64, f64)> {
    let mut made = Vec::new();
    for (labels, rises) in [
        ("route=/pay zone=z1 pod=a", 7_200.),
        ("route=/pay zone=z1 pod=b", 4_800.),
        ("route=/pay zone=z2 pod=c", 5_400.),
        ("route=/cart zone=z1 pod=a", 3_600.),
        ("route=/cart zone=z2 pod=c", 3_000.),
    ] {
        made.push(("routed", labels.to_string(), 1_000., rises));
    }
    for (pod, zone, failing) in [("a", "z1", 30.), ("b", "z1", 30.), ("c", "z2", 540.)] {
        for (status, rises) in [("200", 18_000.), ("500", failing)] {
            let labels = format!("status={status} pod={pod} zone={zone}");
            made.push(("requests", labels, 1_000., rises));
        }
    }
    for (at, pod) in ["p1", "p2", "p3", "p4"].into_iter().enumerate() {
        for (metric, values) in [
            ("ratio_a", [12., 4., 4., 8.]),
            ("ratio_b", [2., 2., 2., 2.]),
            ("ratio_c", [16., 16., 4., 4.]),
            ("ratio_d", [2., 2., 2., 2.]),
        ] {
            made.push((metric, format!("pod={pod}"), values[at], 0.));
        }
    }
    made
}

/// A comparison of two aggregations has the same answer on one server as on
/// two, each holding a part of its series.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_comparison_of_aggregations_is_the_same_on_one_server_and_on_two() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let start = end - POINTS * 60_000;
    let params = MetricQueryParams {
        start_ms: start + 10 * 60_000,
        end_ms: end,
        step_ms: 60_000,
        peer_view: None,
    };
    let sum = "sum by (route, zone) (rate(routed[5m]))";
    // The divisor is read otherwise, so that each side has a table of its own.
    let queries = [
        format!("compare({sum}, {sum} > 100)"),
        "compare(topk(3, rate(requests[5m])), rate(requests{zone=\"z1\"}[5m]))".to_string(),
        "compare(sum by (pod) (ratio_a / max_over_time(ratio_b[5m])), \
         sum by (pod) (ratio_c / max_over_time(ratio_d[5m])) > 5)"
            .to_string(),
    ];
    let bootstrap = ChClient::new(shard1_config("default"))
        .await
        .expect("connect (bootstrap)");
    let mut answers = Vec::new();
    for (tag, cluster) in [("one", None), ("two", Some(CLUSTER_NAME.to_string()))] {
        let db = pulsus_testkit::test_db(&format!("pulsus_read_it_compare_{tag}"));
        let suffix = if cluster.is_some() { "_dist" } else { "" };
        let ctx = RenderCtx {
            dist_suffix: suffix.to_string(),
            cluster: cluster.clone(),
            ..cluster_ctx(&db)
        };
        drop_database(&bootstrap, &db).await;
        run_init(&bootstrap, &ctx).await.expect("run_init");
        let client = ChClient::new(shard1_config(&db)).await.expect("connect");
        let at_once = QuerySettings::new().set("distributed_foreground_insert", 1);
        for (number, (metric, labels, first, rises)) in compared_series().into_iter().enumerate() {
            let id = 1_000 + number;
            let labels: BTreeMap<&str, &str> = labels
                .split_whitespace()
                .filter_map(|pair| pair.split_once('='))
                .collect();
            let labels = serde_json::to_string(&labels).expect("labels json");
            let hour = (start / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;
            for statement in [
                format!(
                    "INSERT INTO metric_landing{suffix} \
                     (received_ms, kind, metric_name, fingerprint, unix_milli, labels, value_type) \
                     SELECT {end}, 2, '{metric}', {id}, {hour} + number * {ACTIVITY_BUCKET_MS}, '{labels}', 0 \
                     FROM numbers(3)"
                ),
                format!(
                    "INSERT INTO metric_samples{suffix} (org_id, fingerprint, unix_milli, value) \
                     SELECT '', {id}, {start} + number * 60000, {first} + number * {rises} \
                     FROM numbers({})",
                    POINTS + 1
                ),
            ] {
                client
                    .execute(&statement, &at_once, Idempotency::NonIdempotent)
                    .await
                    .expect("seed a series");
            }
        }
        let held = "SELECT toUInt64(count()) AS n FROM metric_samples";
        let (held, all) = (
            count(&client, held).await,
            compared_series().len() as u64 * (POINTS as u64 + 1),
        );
        match cluster {
            None => assert_eq!(held, all, "one server holds every sample"),
            Some(_) => assert!(
                held > 0 && held < all,
                "{held} of {all} on the first server"
            ),
        }
        let tables = LabelCacheConfig {
            landing_table: format!("metric_landing{suffix}"),
            series_table: format!("metric_series{suffix}"),
            labels_table: format!("metric_labels{suffix}"),
            ..cache_config(&db)
        };
        let connection = ChClient::new(shard1_config(&db)).await.expect("connect");
        let cache = Arc::new(LabelCache::new(connection, tables));
        cache.refresh().await.expect("refresh");
        let config = engine_config(&db);
        let of_server = |table: &str| table.replace("_dist", suffix);
        let config = MetricsConfig {
            samples_table: of_server(&config.samples_table),
            hist_samples_table: of_server(&config.hist_samples_table),
            series_table: of_server(&config.series_table),
            labels_table: of_server(&config.labels_table),
            label_index_table: of_server(&config.label_index_table),
            exemplars_table: of_server(&config.exemplars_table),
            distributed: !suffix.is_empty(),
            ..config
        };
        let connection = ChClient::new(shard1_config(&db)).await.expect("connect");
        let engine = MetricsEngine::new(connection, cache, config);
        let mut of_servers = Vec::new();
        for query in &queries {
            let expr = parse(query).expect("parse");
            let answer = engine.query(&no_tenant(), &expr, &params).await;
            let (answer, _) = answer.unwrap_or_else(|e| panic!("{query}, {tag}: {e:?}"));
            of_servers.push(answer_of(answer));
        }
        answers.push(of_servers);
        drop_database(&bootstrap, &db).await;
    }
    let [one, two] = &answers[..] else {
        unreachable!("two answers");
    };
    for (query, (one, two)) in queries.iter().zip(one.iter().zip(two)) {
        assert!(!one.is_empty(), "{query}: no answer");
        let labels = |answer: &Answer| -> Vec<_> {
            answer.iter().map(|(labels, _)| labels.clone()).collect()
        };
        assert_eq!(labels(one), labels(two), "{query}");
        for ((labels, one), (_, two)) in one.iter().zip(two) {
            assert_eq!(one.len(), two.len(), "{query}: {labels:?}");
            for ((at, one), (other_at, two)) in one.iter().zip(two) {
                let (one, two) = (f64::from_bits(*one), f64::from_bits(*two));
                // A share is a part of a sum, whose order is the servers'.
                let near = at == other_at && (one - two).abs() <= 1e-12;
                assert!(near, "{query}: {labels:?} at {at}: {one}, {two}");
            }
        }
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    #[serde(rename = "n")]
    count: u64,
}

/// The pushed and unpushed routes answer the same thing over two shards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_grouped_read_over_the_dist_tables_answers_what_the_shipped_route_does() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_cluster");
    let client = init_clustered_db(&db).await;

    let now = now_ms();
    let end = (now / 60_000) * 60_000;
    let start = end - POINTS * 60_000;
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
        for point in 0..=POINTS {
            samples.push(SeedSampleRow {
                org_id: String::new(),
                fingerprint: u128::from(fp),
                unix_milli: start + point * 60_000,
                value: fp as f64 + point as f64 * 0.5,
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
        engine_config(&db),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db),
    )
    .without_push();

    let params = MetricQueryParams {
        start_ms: start,
        end_ms: end,
        step_ms: 60_000,
        peer_view: None,
    };
    for op in ["max", "min", "count", "group"] {
        let query = format!("{op} by (status) ({METRIC})");
        let expr = parse(&query).expect("parse");
        let (on_server, _) = pushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (pushed, clustered): {e:?}"));
        let (on_reader, _) = unpushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (unpushed, clustered): {e:?}"));
        let (on_server, on_reader) = (answer_of(on_server), answer_of(on_reader));
        assert_eq!(on_server.len(), 4, "{query}: four groups");
        assert_eq!(
            on_server, on_reader,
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
    stream.next().await.expect("a row").expect("decode").count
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
    let end = (now / 60_000) * 60_000;
    let start = end - POINTS * 60_000;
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
        for point in 0..=(POINTS * 4) {
            let row = SeedSampleRow {
                org_id: String::new(),
                fingerprint: u128::from(fp),
                unix_milli: start - 300_000 + point * 15_000 + (fp as i64) * 37,
                value: if point < 120 {
                    point as f64 * fp as f64
                } else {
                    (point - 120) as f64
                },
            };
            if point % 2 == 0 {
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
        engine_config(&db),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(shard1_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db),
    )
    .without_push();
    let params = MetricQueryParams {
        start_ms: start,
        end_ms: end,
        step_ms: 60_000,
        peer_view: None,
    };
    for query in [
        format!("sum by (status) (rate({METRIC_579}[5m]))"),
        format!("avg by (status) (increase({METRIC_579}[5m]))"),
        format!("max(irate({METRIC_579}[5m]))"),
    ] {
        let expr = parse(&query).expect("parse");
        let (on_server, _, explain) = pushed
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
        let (on_reader, _) = unpushed
            .query(&no_tenant(), &expr, &params)
            .await
            .unwrap_or_else(|e| panic!("{query} (unpushed, clustered): {e:?}"));
        let (on_server, on_reader) = (answer_of(on_server), answer_of(on_reader));
        assert!(!on_server.is_empty(), "{query}: an answer");
        assert_eq!(
            on_server, on_reader,
            "{query}: the pushed answer over the _dist tables differs from the unpushed one"
        );
    }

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
