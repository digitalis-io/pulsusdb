//! Issue #548 check 3: **the statements the database actually received,
//! and whether the plan names them.**
//!
//! # Why this suite exists
//!
//! The statement freeze (`tests/promql_statement_freeze.rs`) is a
//! characterization of `pulsus_promql::plan` and `metrics::render::sample`.
//! It cannot see the engine calling those builders with different
//! arguments. Measured at the merge base: inserting
//!
//! ```text
//! let lower_excl = lower_excl + 1;
//! ```
//!
//! after `sel.fetch_window(..)` in `crates/pulsus-read/src/metrics/exec.rs`
//! shifts every fetch window the engine sends, and the freeze digest does
//! not move while all of `pulsus-read --lib` stays green.
//!
//! So this suite reads the statements back out of `system.query_log` and
//! compares them against text the test writes out itself:
//!
//! ```text
//!   the request                    the test's own constants
//!       |                                   |
//!       v                                   v
//!   MetricsEngine::query_explained     format!("SELECT fingerprint, ... unix_milli > {} ...",
//!       |                                      START_MS - 300_000)
//!       |  ClickHouse                         |
//!       v                                     |
//!   system.query_log.query  <--- equal? ------+
//!       |
//!       +--- tables ---- equal as a multiset? ---- plans[].parts[].name
//! ```
//!
//! **The expectation never calls `render::sample`.** The literal below is a
//! second producer of the statement text; a test that rendered its
//! expectation with the code under test would agree with any window the
//! engine chose.
//!
//! **`SYSTEM FLUSH LOGS` is not a barrier** — it flushes what has been
//! buffered, not what is still in flight — so every read here is a poll
//! that stops when the row count is UNCHANGED across two consecutive
//! reads, never when it reaches a number the test wants. A query expected
//! to send nothing reaches the same stop.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`. To run it:
//!
//! ```text
//! podman run -d --name <your-container> -p $PORT_CH:8123 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=$PORT_CH \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_metrics_plan_parts
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::ACTIVITY_BUCKET_MS;
use pulsus_promql::parser::parse;
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, PlanExplain,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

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

// ------------------------------------------------------------ the fixture
//
// Four series of one metric, fingerprints 1..4, and two of a second,
// fingerprints 5 and 6. One of the four also carries a native-histogram
// sample, so the complementary histogram read returns rows without
// adding a fifth fingerprint to any `IN` list.

const METRIC: &str = "http_requests_total";
const ERRORS: &str = "http_errors_total";
const FPS: [u64; 4] = [1, 2, 3, 4];
/// The same four, spelled the exact way a statement's set carries them
/// (issue #399): above 2^64 a bare decimal is read as `Float64` (issue
/// #498), so every builder renders `'<decimal>'` set elements and this
/// expectation does too.
const FPS_SQL: &str = "'1', '2', '3', '4'";
const ERROR_FPS_SQL: &str = "'5', '6'";
const ERROR_FPS: [u64; 2] = [5, 6];
/// One lookback, written out rather than computed.
const LOOKBACK_MS: i64 = 300_000;
/// The `[5m]` range of the two-chain query, written out.
const RANGE_MS: i64 = 300_000;

/// A concrete metric name the cache does not know. It resolves to an
/// empty fingerprint set, which renders ZERO chunks and therefore zero
/// statements — so it must contribute no plan either (code review round
/// 2). It is a different arm from [`EXCLUDED_NAME`] below: this one
/// reaches the cache and comes back empty, that one never reaches it.
const MISSING_METRIC: &str = "metric_that_does_not_exist";

/// A selector whose name matchers exclude its own concrete metric name,
/// in the one spelling the parser accepts (issue #85's duplicate
/// `__name__` matcher). One selector, no read, no plan.
const EXCLUDED_NAME: &str = "{__name__=\"up\",__name__=\"down\"}";

/// The thirteen histogram value columns, in the catalogue's own order,
/// written out here rather than read from `render::sample` — this file is the
/// second producer of the statement text.
const HIST_COLUMNS: &str = "schema, zero_threshold, zero_count, count, sum, \
     pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
     neg_span_offsets, neg_span_lengths, neg_bucket_deltas, custom_values, \
     counter_reset_hint";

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

async fn init_db(bootstrap: &ChClient, db: &str) {
    bootstrap
        .execute(
            &format!("DROP DATABASE IF EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop test database");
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

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    #[serde(rename = "n")]
    count: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct StatementRow {
    query: String,
    tables: Vec<String>,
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
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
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

async fn seed(client: &ChClient, end_ms: i64, bucket: i64) {
    let mut series = Vec::new();
    let mut samples = Vec::new();
    for (i, fp) in FPS.iter().enumerate() {
        let labels: BTreeMap<&str, String> =
            BTreeMap::from([("status", "500".to_string()), ("instance", format!("i{i}"))]);
        series.push(SeedSeriesRow {
            metric_name: METRIC.to_string(),
            fingerprint: u128::from(*fp),
            unix_milli: bucket,
            labels: serde_json::to_string(&labels).expect("labels json"),
        });
        samples.push(SeedSampleRow {
            org_id: String::new(),
            fingerprint: u128::from(*fp),
            unix_milli: end_ms,
            value: i as f64,
        });
    }
    for (i, fp) in ERROR_FPS.iter().enumerate() {
        let labels: BTreeMap<&str, String> =
            BTreeMap::from([("status", "500".to_string()), ("instance", format!("i{i}"))]);
        series.push(SeedSeriesRow {
            metric_name: ERRORS.to_string(),
            fingerprint: u128::from(*fp),
            unix_milli: bucket,
            labels: serde_json::to_string(&labels).expect("labels json"),
        });
        samples.push(SeedSampleRow {
            org_id: String::new(),
            fingerprint: u128::from(*fp),
            unix_milli: end_ms,
            value: i as f64,
        });
    }
    seed_series_rows(client, &series).await;
    client
        .insert_block("metric_samples", &samples)
        .await
        .expect("seed metric_samples");
    // One histogram sample, on a fingerprint the float read already
    // carries, so the dual read has rows on both sides and no `IN` list
    // gains a member.
    let hist = vec![SeedHistRow {
        org_id: String::new(),
        fingerprint: u128::from(FPS[1]),
        unix_milli: end_ms,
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
    }];
    client
        .insert_block("metric_hist_samples", &hist)
        .await
        .expect("seed metric_hist_samples");
}

// ------------------------------------------------------- the query log

async fn flush_logs(admin: &ChClient) {
    admin
        .execute(
            "SYSTEM FLUSH LOGS",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("flush logs");
}

async fn now_micros(admin: &ChClient) -> i64 {
    let mut stream = admin
        .query_stream::<CountRow>(
            "SELECT toUInt64(toUnixTimestamp64Micro(now64(6))) AS n",
            &QuerySettings::new(),
        )
        .await
        .expect("now64");
    i64::try_from(stream.next().await.expect("a row").expect("decode").count).expect("fits i64")
}

/// Every `Select` this database executed since `since_us`, with the
/// tables each one read.
///
/// `query_kind = 'Select'` excludes the seeding `Create` and `Insert`
/// rows, and the `system.query_log` exclusion keeps this counting
/// statement from counting itself.
async fn statements_since(admin: &ChClient, db: &str, since_us: i64) -> Vec<StatementRow> {
    let sql = format!(
        "SELECT query, tables FROM system.query_log \
         WHERE type = 'QueryFinish' \
           AND query_kind = 'Select' \
           AND has(databases, '{db}') \
           AND NOT has(tables, 'system.query_log') \
           AND toUInt64(toUnixTimestamp64Micro(event_time_microseconds)) > {since_us} \
         ORDER BY event_time_microseconds"
    );
    let mut stream = admin
        .query_stream::<StatementRow>(&sql, &QuerySettings::new())
        .await
        .expect("read the statement log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode"));
    }
    out
}

/// The statements, read until the count is **unchanged across two
/// consecutive reads**: a minimum of three polls, a cap of thirty, half a
/// second apart.
///
/// Stability, not a target count. A loop that waited until it saw the
/// number it wanted would not be an instrument, and the query expected to
/// send nothing has to reach the same stop.
async fn settled_statements(admin: &ChClient, db: &str, since_us: i64) -> Vec<StatementRow> {
    let mut previous: Option<usize> = None;
    let mut rows = Vec::new();
    for poll in 1..=30u32 {
        flush_logs(admin).await;
        rows = statements_since(admin, db, since_us).await;
        if poll >= 3 && previous == Some(rows.len()) {
            return rows;
        }
        previous = Some(rows.len());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    rows
}

/// The statement as the engine sent it, with the wire format the client
/// appends removed — the read path asks for `RowBinary`, and that suffix
/// is the transport's, not the statement's.
fn without_format_clause(query: &str) -> &str {
    match query.rfind("\nFORMAT ") {
        Some(i) => query[..i].trim_end(),
        None => query.trim_end(),
    }
}

struct Harness {
    admin: ChClient,
    db: String,
    engine: MetricsEngine,
    end_ms: i64,
}

impl Harness {
    /// The range this suite's queries run over: one hour, step 60 s.
    fn range(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms - 3_600_000,
            end_ms: self.end_ms,
            step_ms: 60_000,
            peer_view: None,
        }
    }

    async fn explained(&self, query: &str) -> PlanExplain {
        let expr = parse(query).expect("parse");
        let (_result, _ann, explain) = self
            .engine
            .query_explained(&no_tenant(), &expr, &self.range())
            .await
            .expect("query_explained");
        explain
    }

    async fn unexplained(&self, query: &str) {
        let expr = parse(query).expect("parse");
        self.engine
            .query(&no_tenant(), &expr, &self.range())
            .await
            .expect("query");
    }

    /// The grouped instant read (issue #549), written out the same way:
    /// one statement, reading BOTH sample tables in
    /// a union, returning one row per run of an unchanging answer.
    ///
    /// Written out here rather than rendered by `render::grouped`, for the
    /// reason at the top of this file: an expectation produced by the
    /// code under test agrees with whatever that code chose.
    fn grouped_read(&self, fps: &str, gids: &str, back: i64) -> String {
        let params = self.range();
        let lower = params.start_ms - back;
        let upper = params.end_ms;
        let points = (params.end_ms - params.start_ms) / params.step_ms + 1;
        format!(
            "WITH {} AS grid_start, {} AS grid_step, {points} AS grid_n, {back} AS lookback,\n\
             \x20    CAST([{fps}], 'Array(UInt128)') AS fps,\n\
             \x20    CAST([{gids}], 'Array(UInt32)') AS gids\n\
             SELECT gid, min(gi) AS gi_start, max(gi) AS gi_end, any(agg) AS agg, \
             any(flags) AS flags\n\
             FROM (\n\
             \x20 SELECT gid, gi, agg, flags,\n\
             \x20   sum(is_new) OVER (PARTITION BY gid ORDER BY gi \
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run\n\
             \x20 FROM (\n\
             \x20   SELECT gid, gi, agg, flags,\n\
             \x20     toUInt8(gi != lagInFrame(gi) OVER w + 1\n\
             \x20             OR reinterpretAsUInt64(agg) != \
             reinterpretAsUInt64(lagInFrame(agg) OVER w)\n\
             \x20             OR flags != lagInFrame(flags) OVER w) AS is_new\n\
             \x20   FROM (\n\
             \x20     SELECT gid, gi,\n\
             \x20       if(countIf(NOT is_hist AND NOT isNaN(v)) = 0, \
             argMaxIf(v, transform(fingerprint, fps, arrayEnumerate(fps), toUInt32(0)), NOT is_hist),\n\
             \x20          maxIf(v, NOT is_hist AND NOT isNaN(v))) AS agg,\n\
             \x20       toUInt8(if(countIf(NOT is_hist) > 0, 1, 0) + \
             if(countIf(is_hist) > 0, 2, 0)) AS flags\n\
             \x20     FROM (\n\
             \x20       SELECT gid, fingerprint, v, is_hist,\n\
             \x20         arrayJoin(range(\n\
             \x20           toUInt32(least(toInt64(grid_n),\n\
             \x20             if(ts <= grid_start, 0, \
             intDiv(ts - grid_start + grid_step - 1, grid_step)))),\n\
             \x20           toUInt32(least(toInt64(grid_n),\n\
             \x20             if(cover_end <= grid_start, 0, \
             intDiv(cover_end - grid_start + grid_step - 1, grid_step))))\n\
             \x20         )) AS gi\n\
             \x20       FROM (\n\
             \x20         SELECT transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid, \
             fingerprint,\n\
             \x20           ts, v, is_hist, stale,\n\
             \x20           least(leadInFrame(ts, 1, toInt64({upper}) + lookback + 1) OVER (\n\
             \x20                   PARTITION BY fingerprint ORDER BY ts, is_hist, reinterpretAsUInt64(v)\n\
             \x20                   ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING),\n\
             \x20                 ts + lookback) AS cover_end\n\
             \x20         FROM (\n\
             \x20           SELECT fingerprint, unix_milli AS ts, value AS v, \
             CAST(0, 'UInt8') AS is_hist,\n\
             \x20                  reinterpretAsUInt64(value) = 9218868437227405314 AS stale\n\
             \x20           FROM metric_samples\n\
             \x20           WHERE org_id = '' AND unix_milli > {lower} AND unix_milli <= {upper} \
             AND fingerprint IN (fps)\n\
             \x20           UNION ALL\n\
             \x20           SELECT fingerprint, unix_milli AS ts, CAST(0, 'Float64') AS v, \
             CAST(1, 'UInt8') AS is_hist,\n\
             \x20                  reinterpretAsUInt64(sum) = 9218868437227405314 AS stale\n\
             \x20           FROM metric_hist_samples\n\
             \x20           WHERE org_id = '' AND unix_milli > {lower} AND unix_milli <= {upper} \
             AND fingerprint IN (fps)\n\
             \x20         )\n\
             \x20       )\n\
             \x20       WHERE NOT stale\n\
             \x20     )\n\
             \x20     GROUP BY gi, gid\n\
             \x20   )\n\
             \x20   WINDOW w AS (PARTITION BY gid ORDER BY gi \
             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\n\
             \x20 )\n\
             )\n\
             GROUP BY gid, run\n\
             ORDER BY gid, gi_start",
            params.start_ms, params.step_ms
        )
    }

    /// Issue #904 part 4: a request's listed reads in one statement, written
    /// out by hand: the two selectors' sets over one window, as `ids0`, and
    /// the paired columns.
    fn merged_read(&self, back: i64) -> String {
        let params = self.range();
        let (lo, hi) = (params.start_ms - back, params.end_ms);
        let tuple = "Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), \
                     Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8)";
        let hs: Vec<String> = HIST_COLUMNS
            .split(", ")
            .map(|c| format!("hs.{c}"))
            .collect();
        let with = format!("WITH CAST([{FPS_SQL}, {ERROR_FPS_SQL}], 'Array(UInt128)') AS ids0");
        format!(
            "{with}\n\
             SELECT toUInt8(3) AS arm, fingerprint, \
             unix_milli AS t, value AS v, CAST([], 'Array({tuple})') AS h\n\
             FROM metric_samples\n\
             WHERE org_id = '' AND (unix_milli > {lo} AND unix_milli <= {hi} AND has(ids0, fingerprint))\n\
             ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)\n\
             UNION ALL\n\
             (SELECT toUInt8(1), hs.fingerprint AS fingerprint, \
             hs.unix_milli AS t, 0., [CAST(({}), '{tuple}')]\n\
             FROM metric_hist_samples AS hs\n\
             WHERE hs.org_id = '' AND (hs.unix_milli > {lo} AND hs.unix_milli <= {hi} AND has(ids0, hs.fingerprint))\n\
             ORDER BY hs.fingerprint, hs.unix_milli)",
            hs.join(", ")
        )
    }
}

async fn harness(db: &str) -> Harness {
    let admin = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = db.to_string();
    init_db(&admin, &db).await;
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    let now = now_ms();
    let end_ms = (now / 60_000) * 60_000;
    let bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;
    seed(&client, end_ms, bucket).await;

    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm(), "the cache must resolve from memory");
    let engine = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache,
        engine_config(&db),
    );
    Harness {
        admin,
        db,
        engine,
        end_ms,
    }
}

/// Every source the plan says its statements read, in plan order.
///
/// A part's `name` is the one source it is named for; `also_reads`
/// carries any OTHER source that same statement reads (issue #549 — the
/// grouped instant read unions `metric_samples` with
/// `metric_hist_samples` inside one statement). Both belong here,
/// because what this is compared against is the set of tables the
/// database reported reading, and the database does not care which
/// table a plan chose to name a statement after.
fn plan_part_names(explain: &PlanExplain) -> Vec<String> {
    explain
        .plans
        .iter()
        .flat_map(|p| p.parts.iter())
        .flat_map(|part| match part {
            pulsus_read::compile::plan::PartShape::Sql(s) => {
                let mut names = vec![s.name.clone()];
                names.extend(s.also_reads.iter().cloned());
                names
            }
            pulsus_read::compile::plan::PartShape::Engine(_) => Vec::new(),
        })
        .collect()
}

fn sorted(mut texts: Vec<String>) -> Vec<String> {
    texts.sort();
    texts
}

// --------------------------------------------------------------- the tests

/// Criterion 10, half one: **every statement the database received is the
/// one the test wrote out.**
///
/// Five requests, and the expectation for each is a `format!` over this
/// file's own constants — the window as `start_ms - 300_000` arithmetic,
/// the fingerprints as the fixture's own literals. Nothing here calls
/// `render::sample`.
///
/// This is the assertion the `+ 1` break on `exec.rs`'s fetch window
/// reddens and the hermetic freeze cannot.
#[tokio::test]
async fn every_statement_the_database_received_is_the_one_the_test_wrote_out() {
    skip_unless_live!();
    let harness = harness(&pulsus_testkit::test_db("pulsus_read_it_plan_parts_stmts")).await;

    // 1 — the aggregation, with the header.
    let mark = now_micros(&harness.admin).await;
    harness
        .explained(&format!("max by (status) ({METRIC}{{status=\"500\"}})"))
        .await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    let got: Vec<String> = sorted(
        rows.iter()
            .map(|r| without_format_clause(&r.query).to_string())
            .collect(),
    );
    // Issue #549: `max by (status)` over a plain instant selector is ONE
    // statement, not two — and it reads both sample tables inside that
    // one statement. The gid array is the group each fingerprint was
    // assigned in THIS process; the selector narrows to `status="500"`,
    // so the four matched series are one group and every gid is 0.
    let want = sorted(vec![harness.grouped_read(
        FPS_SQL,
        "0, 0, 0, 0",
        LOOKBACK_MS,
    )]);
    assert_eq!(got, want, "the aggregation's one grouped statement");

    // 2 — the same query WITHOUT the header sends exactly the same two
    // statements. The chain is built only under the header, and it must
    // not move a byte of what is sent.
    let mark = now_micros(&harness.admin).await;
    harness
        .unexplained(&format!("max by (status) ({METRIC}{{status=\"500\"}})"))
        .await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    let unexplained: Vec<String> = sorted(
        rows.iter()
            .map(|r| without_format_clause(&r.query).to_string())
            .collect(),
    );
    assert_eq!(unexplained, want, "the unexplained request sends the same");

    // 3 — two chains: one statement (issue #904 part 4), the two
    // selectors' listed reads in it, and the window carries the range as
    // well as the lookback.
    let mark = now_micros(&harness.admin).await;
    harness.explained(&format!(
        "rate({METRIC}{{status=\"500\"}}[5m]) / on (instance) rate({ERRORS}{{status=\"500\"}}[5m])"
    ))
    .await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    let got: Vec<String> = sorted(
        rows.iter()
            .map(|r| without_format_clause(&r.query).to_string())
            .collect(),
    );
    assert_eq!(
        got,
        vec![harness.merged_read(LOOKBACK_MS + RANGE_MS)],
        "the two chains' one statement"
    );

    // 4 — a query that sends nothing. The poll stops on stability without
    // ever seeing a row.
    let mark = now_micros(&harness.admin).await;
    let explain = harness.explained("time()").await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    assert!(
        rows.is_empty(),
        "time() sends no statement; the log holds {rows:?}"
    );
    assert!(explain.plans.is_empty(), "and it carries no plan");

    // 5 — a selector the name matchers exclude: one selector, no read.
    //
    // **Not `up{__name__="down"}`**, which the vendored parser refuses
    // before planning — `metric name must not be set twice: 'up' or
    // 'down'`, measured at this head and the same refusal the reference
    // gives. The construct the engine's `Empty` arm is written for is the
    // duplicate `__name__` matcher of issue #85: this plans with the
    // concrete name `up` and one name matcher that excludes it, so the
    // selector resolves to no read at all.
    let mark = now_micros(&harness.admin).await;
    let explain = harness.explained(EXCLUDED_NAME).await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    assert!(
        rows.is_empty(),
        "an excluded concrete name sends no statement; the log holds {rows:?}"
    );
    assert!(explain.plans.is_empty(), "and it carries no plan");

    // 6 — a concrete metric the cache does not know. The name reaches the
    // resolver, which answers with an empty fingerprint set; the chunker
    // then yields no chunk and the engine sends nothing. An explain
    // object naming two reads here would describe a read the
    // database never performed (code review round 2).
    let mark = now_micros(&harness.admin).await;
    let explain = harness.explained(MISSING_METRIC).await;
    let rows = settled_statements(&harness.admin, &harness.db, mark).await;
    assert!(
        rows.is_empty(),
        "a metric the cache does not know sends no statement; the log holds {rows:?}"
    );
    assert!(
        explain.plans.is_empty(),
        "and it carries no plan; it carried {}",
        explain.plans.len()
    );
}

/// Criterion 10, half two: **the plan's SQL parts are the statements the
/// database received.**
///
/// The multiset of `tables` from the log equals the multiset of the
/// plans' SQL part names, per request — the model's own answerability,
/// which the statement-text half above cannot make.
#[tokio::test]
async fn the_plans_sql_parts_are_the_statements_the_database_received() {
    skip_unless_live!();
    let harness = harness(&pulsus_testkit::test_db("pulsus_read_it_plan_parts_names")).await;

    let cases: [(String, usize); 6] = [
        (format!("max by (status) ({METRIC}{{status=\"500\"}})"), 1),
        (format!("{METRIC}{{status=\"500\"}}"), 1),
        (
            format!(
                "rate({METRIC}{{status=\"500\"}}[5m]) / on (instance) \
                 rate({ERRORS}{{status=\"500\"}}[5m])"
            ),
            2,
        ),
        ("time()".to_string(), 0),
        (EXCLUDED_NAME.to_string(), 0),
        // One selector, one resolver answer, an empty fingerprint set —
        // zero statements, so zero plans (code review round 2).
        (MISSING_METRIC.to_string(), 0),
    ];

    for (query, plans) in cases {
        let mark = now_micros(&harness.admin).await;
        let explain = harness.explained(&query).await;
        let rows = settled_statements(&harness.admin, &harness.db, mark).await;

        assert_eq!(
            explain.plans.len(),
            plans,
            "{query}: one plan per selector that reads"
        );
        // Issue #904 part 4: the two selectors' listed reads are one
        // statement, which the plan carries as its `combined_read` stage.
        if plans == 2 {
            assert_eq!(rows.len(), 1, "{query}: one statement received");
            let combined: Vec<&str> = explain
                .stages
                .iter()
                .filter(|s| s.name == "combined_read")
                .map(|s| s.sql.as_str())
                .collect();
            assert_eq!(
                combined,
                vec![without_format_clause(&rows[0].query)],
                "{query}: one combined_read stage, the statement received"
            );
        }
        let received: Vec<String> = sorted(
            rows.iter()
                .flat_map(|r| r.tables.iter())
                .map(|t| {
                    t.strip_prefix(&format!("{}.", harness.db))
                        .unwrap_or(t)
                        .to_string()
                })
                .collect(),
        );
        let named = sorted(plan_part_names(&explain));
        if plans != 2 {
            assert_eq!(
                received, named,
                "{query}: the tables the database read, against the plan's SQL part names"
            );
        }
        // And the shape of each plan. Two shapes now (issue #549):
        //
        // ```text
        //   unpushed   two SQL parts, the second cut on the two sources
        //              being disjoint, plus ONE engine part when there is
        //              a residual link to put in it — a bare selector has
        //              none, its whole chain being the source link
        //   pushed     ONE SQL part, naming `metric_samples` and
        //              additively naming `metric_hist_samples` as read
        //              inside the same statement; no cut, because its
        //              predicate has one source leaf, and, for these
        //              single-aggregate queries, no engine part
        // ```
        //
        // Which shape a plan has is read FROM THE PLAN, not chosen from
        // the query text: that is the property being asserted — the
        // explain surface changes when the statement or the pushed node does.
        for plan in &explain.plans {
            let json = serde_json::to_value(plan).expect("serialize");
            assert_eq!(json["parts"][0]["name"], "metric_samples", "{query}");
            assert_eq!(json["links"][0]["how"], "lowered", "{query}");
            assert_eq!(json["links"][0]["fidelity"], "wider", "{query}");
            if json["parts"][0]["also_reads"].is_array() {
                assert_eq!(
                    json["parts"][0]["also_reads"],
                    serde_json::json!(["metric_hist_samples"]),
                    "{query}"
                );
                assert_eq!(
                    plan.parts.len(),
                    1,
                    "{query}: the pushed read is one source leaf, so one part"
                );
                assert_eq!(
                    json["parts"][0]["cut"],
                    serde_json::Value::Null,
                    "{query}: one source leaf has nothing to be cut from"
                );
                assert!(
                    plan.links.iter().all(|l| l.how == "lowered"),
                    "{query}: this single-aggregate pushed chain lowers every link, so there is no engine part"
                );
                continue;
            }
            assert_eq!(json["parts"][1]["name"], "metric_hist_samples", "{query}");
            assert_eq!(
                json["parts"][1]["cut"]["why"], "disjoint_sources",
                "{query}"
            );
            if plan.links.len() > 1 {
                assert_eq!(json["parts"][2]["kind"], "engine", "{query}");
                assert_eq!(plan.parts.len(), 3, "{query}");
            } else {
                assert_eq!(
                    plan.parts.len(),
                    2,
                    "{query}: a chain whose only link lowers has no engine part"
                );
            }
        }
    }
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
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
