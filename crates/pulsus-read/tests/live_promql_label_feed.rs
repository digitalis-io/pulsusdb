//! **T8 (issue #880): the label cache's feed.** After the start-up build
//! reads `metric_labels`, a pass reads only the registrations
//! `metric_landing` received since the last one, so a new series reaches
//! the cache without the lookup table being read again.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_promql_label_feed
//! podman rm -f pulsus-ch-test
//! ```

mod query_log_wait;

use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, Fingerprint};
use pulsus_read::{DataWindow, LabelCache, LabelCacheConfig, Resolution, SeriesResolver};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use query_log_wait::settle_query_log;

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-read/tests/live_promql_label_feed.rs for setup)"
            );
            return;
        }
    };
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
        pool_size: 4,
        query_timeout: Duration::from_secs(20),
        ..ChConnConfig::default()
    }
}

fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        window_ms: 24 * 3_600_000,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(60),
        staleness_multiplier: 3,
    }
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

async fn execute(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

/// One series' registration, as the writer lands it: a kind-2 row stamped
/// with the time it was received, at the current hour's bucket.
async fn register(client: &ChClient, metric_name: &str, fingerprint: u128, job: &str) {
    let now = now_ms();
    let bucket = now - now.rem_euclid(ACTIVITY_BUCKET_MS);
    execute(
        client,
        &format!(
            "INSERT INTO metric_landing \
             (received_ms, kind, metric_name, fingerprint, unix_milli, labels) \
             VALUES ({now}, 2, '{metric_name}', {fingerprint}, {bucket}, '{{\"job\":\"{job}\"}}')"
        ),
    )
    .await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LoggedRow {
    query: String,
    tables: Vec<String>,
}

/// **T8.**
#[tokio::test]
async fn a_new_series_reaches_the_cache_through_the_feed() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_label_feed");
    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");

    register(&client, "feed_a_metric", 101, "a").await;
    // The query log outlives the database; only this run's statements count.
    let started = now_ms();
    let cache = LabelCache::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (cache)"),
        cache_config(db),
    );
    cache.refresh().await.expect("pass 1");
    assert!(cache.is_warm());

    register(&client, "feed_b_metric", 202, "b").await;
    let before_pass_2 = now_ms();
    cache.refresh().await.expect("pass 2");

    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    let window = DataWindow {
        start_ms: before_pass_2 - 600_000,
        end_ms: before_pass_2,
    };
    assert_eq!(
        cache.resolve(&tenant, "feed_b_metric", &[], window),
        Resolution::Fingerprints(vec![Fingerprint::from_raw(202)]),
        "B reached the cache"
    );

    // A pass's ending row can reach the log after the pass has its answer,
    // so the read waits for both passes' rows before it counts them.
    let passes = format!(
        "is_initial_query \
         AND log_comment = 'background:label-cache-sweep' \
         AND has(databases, '{db}') \
         AND query_start_time_microseconds >= fromUnixTimestamp64Milli(toInt64({started}))"
    );
    settle_query_log(&[&bootstrap], &passes, 2).await;
    let sql = format!(
        "SELECT query, tables FROM system.query_log \
         WHERE type = 'QueryFinish' AND {passes} \
         ORDER BY event_time_microseconds"
    );
    let mut stream = bootstrap
        .query_stream::<LoggedRow>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut logged = Vec::new();
    while let Some(row) = stream.next().await {
        logged.push(row.expect("decode"));
    }
    assert_eq!(logged.len(), 2, "one statement per pass: {logged:#?}");
    let labels = format!("{db}.metric_labels");
    let landing = format!("{db}.metric_landing");
    assert!(
        logged[0].tables.contains(&labels),
        "pass 1 reads the lookup table: {:?}",
        logged[0]
    );
    assert!(
        logged[1].tables.contains(&landing) && !logged[1].tables.contains(&labels),
        "pass 2 reads the landing table and not the lookup table: {:?}",
        logged[1]
    );

    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct PassRow {
    result_rows: u64,
}

/// `db`, dropped and given the schema, for one test.
async fn fresh_db(bootstrap: &ChClient, db: &str) {
    execute(bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
}

/// One registration received at `received_ms`, at the current hour's bucket.
async fn register_at(client: &ChClient, metric_name: &str, fingerprint: u128, received_ms: i64) {
    let now = now_ms();
    let bucket = now - now.rem_euclid(ACTIVITY_BUCKET_MS);
    execute(
        client,
        &format!(
            "INSERT INTO metric_landing \
             (received_ms, kind, metric_name, fingerprint, unix_milli, labels) \
             VALUES ({received_ms}, 2, '{metric_name}', {fingerprint}, {bucket}, '{{\"job\":\"a\"}}')"
        ),
    )
    .await;
}

async fn wait_until(ms: i64) {
    let wait = ms - now_ms();
    if wait > 0 {
        tokio::time::sleep(Duration::from_millis(
            u64::try_from(wait).expect("positive"),
        ))
        .await;
    }
}

/// **L1 (issue #913 part 4).** A registration readable on time is returned
/// by the next pass's fresh range; one readable late is not returned by the
/// passes whose settled slice is still behind it, and is returned by the one
/// whose slice reaches it.
///
/// - Pass 1 builds, at `W1`. A is received at `W1 − 29 s`.
/// - Pass 2, at `W2 ≥ W1 + 1.5 s`: A is in its fresh range.
/// - L is received at `W2 − 298 s` and inserted now, late. Pass 3, at
///   `T3 < W2 + 2 s`: its settled slice ends at `T3 − 300 s`, before L, and
///   its fresh range starts at `W2 − 30 s`, after A and L.
/// - Pass 4, at `T4 ≥ W2 + 2.5 s`: its settled slice `[T3 − 300 s, T4 −
///   300 s)` holds L.
#[tokio::test]
async fn a_pass_returns_a_registration_in_its_fresh_range_and_once_more_in_its_settled_slice() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_label_feed_slices");
    fresh_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let started = now_ms();
    let cache = LabelCache::new(
        ChClient::new(test_config(db))
            .await
            .expect("connect (cache)"),
        cache_config(db),
    );
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    let resolve = |metric: &str| {
        let now = now_ms();
        cache.resolve(
            &tenant,
            metric,
            &[],
            DataWindow {
                start_ms: now - 600_000,
                end_ms: now,
            },
        )
    };

    cache.refresh().await.expect("pass 1, the build");
    let (_, _, w1) = cache.header_for_test(&tenant);
    register_at(&client, "slice_a_metric", 301, w1 - 29_000).await;

    wait_until(w1 + 1_500).await;
    cache.refresh().await.expect("pass 2");
    let (_, _, w2) = cache.header_for_test(&tenant);
    assert_eq!(
        resolve("slice_a_metric"),
        Resolution::Fingerprints(vec![Fingerprint::from_raw(301)]),
        "A resolves after pass 2"
    );

    register_at(&client, "slice_l_metric", 302, w2 - 298_000).await;
    cache.refresh().await.expect("pass 3");
    let (_, _, t3) = cache.header_for_test(&tenant);
    assert!(
        t3 < w2 + 2_000,
        "timing precondition: pass 3 started {} ms after pass 2, not under 2,000",
        t3 - w2
    );
    assert_ne!(
        resolve("slice_l_metric"),
        Resolution::Fingerprints(vec![Fingerprint::from_raw(302)]),
        "L does not resolve after pass 3"
    );

    wait_until(w2 + 2_500).await;
    cache.refresh().await.expect("pass 4");
    assert_eq!(
        resolve("slice_l_metric"),
        Resolution::Fingerprints(vec![Fingerprint::from_raw(302)]),
        "L resolves after pass 4"
    );

    let passes = format!(
        "is_initial_query \
         AND log_comment = 'background:label-cache-sweep' \
         AND has(databases, '{db}') \
         AND query_start_time_microseconds >= fromUnixTimestamp64Milli(toInt64({started}))"
    );
    settle_query_log(&[&bootstrap], &passes, 4).await;
    let sql = format!(
        "SELECT result_rows FROM system.query_log \
         WHERE type = 'QueryFinish' AND {passes} \
         ORDER BY event_time_microseconds"
    );
    let mut stream = bootstrap
        .query_stream::<PassRow>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut returned = Vec::new();
    while let Some(row) = stream.next().await {
        returned.push(row.expect("decode").result_rows);
    }
    assert_eq!(returned.len(), 4, "one statement per pass: {returned:?}");
    assert_eq!(
        returned[1..],
        [1, 0, 1],
        "pass 2 returns A, pass 3 nothing, pass 4 L: {returned:?}"
    );

    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CostRow {
    read_rows: u64,
    result_rows: u64,
}

/// **L2 (issue #913 part 4).** In a merged part holding a whole hour's
/// registrations, a feed reads the key range of the receipts it asks for,
/// not every registration of the hour.
#[tokio::test]
async fn a_feed_reads_only_the_key_range_of_its_receipts() {
    skip_unless_live!();

    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_label_feed_range");
    fresh_db(&bootstrap, db).await;
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = now_ms();
    let h = (now - 7_200_000) - (now - 7_200_000).rem_euclid(3_600_000);
    for (count, first, received) in [(50_000, 1, h + 60_000), (100, 50_001, h + 1_800_000)] {
        execute(
            &client,
            &format!(
                "INSERT INTO metric_landing \
                 (received_ms, kind, metric_name, fingerprint, unix_milli, labels) \
                 SELECT {received}, 2, 'range_metric', toUInt128(number + {first}), {h}, '{{\"job\":\"a\"}}' \
                 FROM numbers({count})"
            ),
        )
        .await;
    }
    execute(&client, "OPTIMIZE TABLE metric_landing FINAL").await;
    let parts = client
        .query_strings(
            &format!(
                "SELECT toString(count()) AS s FROM system.parts \
                 WHERE database = '{db}' AND table = 'metric_landing' AND active"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("count the parts");
    assert_eq!(parts, ["1"], "one active part");

    let w = h + 1_800_001;
    let t = w + 60_000;
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
    let sql = pulsus_read::metrics::sql::label_index_feed_query(
        &tenant,
        "metric_landing",
        w - 300_000,
        w - 30_000,
        t - 300_000,
    );
    let query_id = format!("{db}-l2-{now}");
    let settings = QuerySettings::new()
        .set("query_id", query_id.as_str())
        .set("use_query_condition_cache", 0u64);
    let mut stream = client
        .query_stream::<pulsus_read::metrics::RegistrationRow>(&sql, &settings)
        .await
        .expect("the feed");
    let mut returned = 0;
    while let Some(row) = stream.next().await {
        row.expect("decode");
        returned += 1;
    }
    assert_eq!(
        returned, 100,
        "the feed returns the 100 recent registrations"
    );

    settle_query_log(&[&bootstrap], &format!("query_id = '{query_id}'"), 1).await;
    let mut stream = bootstrap
        .query_stream::<CostRow>(
            &format!(
                "SELECT read_rows, result_rows FROM system.query_log \
                 WHERE type = 'QueryFinish' AND query_id = '{query_id}'"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read the query log");
    let cost = stream
        .next()
        .await
        .expect("the feed is logged")
        .expect("decode");
    assert_eq!(cost.result_rows, 100, "{cost:?}");
    assert!(
        cost.read_rows <= 16_384,
        "the feed reads at most two granules, not the hour's 50,100 registrations: {cost:?}"
    );

    execute(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}
