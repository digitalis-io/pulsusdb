//! Issue #549: the grouped instant read, against a live ClickHouse.
//!
//! # The two sides
//!
//! One fixture, one shared `Arc<LabelCache>`, two `MetricsEngine`s over
//! two clients — one with `grouped_push` on, one off — and the same query
//! asked of both:
//!
//! ```text
//!   the fixture: series identities and samples, written as literals below
//!                                |
//!                 INSERT metric_series / metric_samples / metric_hist_samples
//!                                |
//!             +------------------+------------------+
//!             |                                     |
//!   grouped_push: true                    grouped_push: false
//!   one statement                         one paired statement (chunked past the text cap)
//!   the answer arrives REDUCED            every sample arrives
//!   metrics::grouped::instant_node        pulsus_promql::evaluate
//!             |                                     |
//!             +--------> compared as f64::to_bits <-+
//!                        and as annotation text
//! ```
//!
//! Side B is not an independent oracle for PromQL — it is the route that
//! ships today, which is the whole claim: the push must answer what this
//! engine already answers, bit for bit, including NaN payloads.
//!
//! Two engines are required rather than one reconfigured, because
//! `MetricsEngine::new` takes `ChClient` by value and `ChClient` is not
//! `Clone`. They share ONE `Arc<LabelCache>`, so both resolve the same
//! series from the same snapshot and a disagreement cannot come from
//! resolution.
//!
//! # What each test carries
//!
//! | test | criterion |
//! |---|---|
//! | `the_twelve_query_and_grouping_combinations_agree_bit_for_bit` | 1, and the instrument for 6 |
//! | `the_nan_cases_answer_the_members_own_payloads` | 3 |
//! | `pushed_rows_never_exceed_twice_the_raw_rows` | 7 |
//! | `the_charge_is_*` | 10 |
//! | `a_grouped_node_is_one_statement_over_many_series` | issue #904 part 2 |
//! | `a_grouped_statement_past_the_text_cap_takes_the_sample_fetch` | issue #904 part 2 |
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`. To run it:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=$PORT_CH \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_metrics_grouped
//! ```

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, ChRow, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, Fingerprint, FpLiteral, STALE_NAN_BITS};
use pulsus_promql::DEFAULT_LOOKBACK_MS;
use pulsus_promql::parser::parse;
use pulsus_read::metrics::grouped::{Grid, GroupedOp, RangeAggOp, RunForm, ScalarSteps};
use pulsus_read::metrics::render::{grouped, sample};
use pulsus_read::{
    HistOrFloat, LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine,
    QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;

#[path = "grouped_corpus/mod.rs"]
mod grouped_corpus;

use grouped_corpus::*;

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
        query_timeout: Duration::from_secs(120),
        ..ChConnConfig::default()
    }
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

/// One `system.query_log` row of a statement this suite ran under a
/// `query_id` it composed itself.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct SentBytesRow {
    query_id: String,
    sent: u64,
}

fn hist_columns() -> pulsus_model::HistogramColumns {
    pulsus_model::HistogramColumns {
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
        counter_reset_hint: 0,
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
    }
}

// --------------------------------------------------------------- fixture

async fn seed(client: &ChClient, fx: &[Series], bucket: i64) {
    let series: Vec<SeedSeriesRow> = fx
        .iter()
        .map(|series| {
            let map: BTreeMap<&str, &str> = series
                .labels
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            SeedSeriesRow {
                metric_name: series.metric.clone(),
                fingerprint: u128::from(series.fp),
                unix_milli: bucket,
                labels: serde_json::to_string(&map).expect("labels json"),
            }
        })
        .collect();
    let samples: Vec<SeedSampleRow> = fx
        .iter()
        .flat_map(|series| {
            series
                .samples
                .iter()
                .map(move |(time, bits)| SeedSampleRow {
                    org_id: String::new(),
                    fingerprint: u128::from(series.fp),
                    unix_milli: *time,
                    value: f64::from_bits(*bits),
                })
        })
        .collect();
    seed_series_rows(client, &series).await;
    for block in samples.chunks(50_000) {
        client
            .insert_block("metric_samples", block)
            .await
            .expect("seed metric_samples");
    }
    let cols = hist_columns();
    let hist: Vec<SeedHistRow> = fx
        .iter()
        .flat_map(|series| {
            let cols = cols.clone();
            series.hist_samples.iter().map(move |time| SeedHistRow {
                org_id: String::new(),
                fingerprint: u128::from(series.fp),
                unix_milli: *time,
                schema: cols.schema,
                zero_threshold: cols.zero_threshold,
                zero_count: cols.zero_count,
                count: cols.count,
                sum: cols.sum,
                pos_span_offsets: cols.pos_span_offsets.clone(),
                pos_span_lengths: cols.pos_span_lengths.clone(),
                pos_bucket_deltas: cols.pos_bucket_deltas.clone(),
                neg_span_offsets: cols.neg_span_offsets.clone(),
                neg_span_lengths: cols.neg_span_lengths.clone(),
                neg_bucket_deltas: cols.neg_bucket_deltas.clone(),
                custom_values: cols.custom_values.clone(),
            })
        })
        .collect();
    if !hist.is_empty() {
        client
            .insert_block("metric_hist_samples", &hist)
            .await
            .expect("seed metric_hist_samples");
    }
}

// -------------------------------------------------- the comparable answer

/// A result series' labels and its points, values as `f64::to_bits` so
/// NaN compares equal to NaN and `-0.0` never equals `0.0`.
type Answer = Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>;

fn answer_of(result: QueryResult) -> Answer {
    let mut out: Answer = match result {
        QueryResult::Vector(v) => v
            .into_iter()
            .map(|s| (s.labels, vec![(0i64, s.value.to_bits())]))
            .collect(),
        QueryResult::Matrix(series_list) => series_list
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
        QueryResult::VectorHist(samples) => samples
            .into_iter()
            .map(|series| {
                let bits = match series.value {
                    HistOrFloat::Float(f) => f.to_bits(),
                    HistOrFloat::Hist(_) => panic!("no query here answers a histogram"),
                };
                (series.labels, vec![(0i64, bits)])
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

// ----------------------------------------------------------- the harness

struct Harness {
    bootstrap: ChClient,
    admin: ChClient,
    db: String,
    /// The one snapshot both engines resolve against — and the one every
    /// extra engine a charge pair builds resolves against too.
    cache: Arc<LabelCache>,
    pushed: MetricsEngine,
    unpushed: MetricsEngine,
    end_ms: i64,
}

/// `db` is already composed by `pulsus_testkit::test_db` at the call site
/// — the naming guard requires the reserved name to sit in the helper's
/// own argument list.
async fn harness(db: &str, fx: &[Series]) -> Harness {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    let db = db.to_string();
    init_db(&bootstrap, &db).await;
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    let now = now_ms();
    let end_ms = (now / 60_000) * 60_000;
    let bucket = (now / ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;
    seed(&client, fx, bucket).await;

    // ONE cache, shared by both engines: a disagreement below cannot come
    // from two different resolutions of the same selector.
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh().await.expect("refresh");
    assert!(cache.is_warm());
    let pushed = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db),
    );
    let unpushed = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&cache),
        engine_config(&db),
    )
    .without_push();
    let admin = ChClient::new(test_config(&db)).await.expect("connect");
    Harness {
        bootstrap,
        admin,
        db,
        cache,
        pushed,
        unpushed,
        end_ms,
    }
}

impl Harness {
    /// The range this suite's differential asks over: eleven grid points
    /// at a one-minute step, ending at the fixture anchor.
    fn range(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms - 600_000,
            end_ms: self.end_ms,
            step_ms: 60_000,
            peer_view: None,
        }
    }

    fn instant(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms,
            end_ms: self.end_ms,
            step_ms: 0,
            peer_view: None,
        }
    }

    /// Both routes' answers and annotations for one query.
    async fn both(
        &self,
        query: &str,
        params: &MetricQueryParams,
    ) -> ((Answer, Vec<String>), (Answer, Vec<String>)) {
        let expr = parse(query).expect("parse");
        let (pushed, ann_a) = self
            .pushed
            .query(&no_tenant(), &expr, params)
            .await
            .unwrap_or_else(|e| panic!("{query} (pushed): {e:?}"));
        let (unpushed, ann_b) = self
            .unpushed
            .query(&no_tenant(), &expr, params)
            .await
            .unwrap_or_else(|e| panic!("{query} (unpushed): {e:?}"));
        let infos = |annotations: pulsus_promql::Annotations| {
            let (mut messages, mut info_messages) = annotations.base_messages();
            messages.append(&mut info_messages);
            messages.sort();
            messages
        };
        (
            (answer_of(pushed), infos(ann_a)),
            (answer_of(unpushed), infos(ann_b)),
        )
    }

    async fn agree(&self, query: &str, params: &MetricQueryParams) -> Answer {
        let ((pa, pann), (ua, uann)) = self.both(query, params).await;
        assert_eq!(
            pa, ua,
            "{query}: the pushed answer differs from the shipped route's"
        );
        assert_eq!(pann, uann, "{query}: the annotations differ");
        pa
    }

    async fn count(&self, sql: &str) -> u64 {
        let mut stream = self
            .admin
            .query_stream::<CountRow>(sql, &QuerySettings::new())
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        stream.next().await.expect("a row").expect("decode").count
    }

    /// `count`, read after `SYSTEM FLUSH LOGS` until the figure is unchanged
    /// across two consecutive reads: a flush is not a barrier for query-log
    /// entries still in flight.
    async fn settled_count(&self, sql: &str) -> u64 {
        let mut previous = None;
        for _ in 0..30u32 {
            self.admin
                .execute(
                    "SYSTEM FLUSH LOGS",
                    &QuerySettings::new(),
                    Idempotency::Idempotent,
                )
                .await
                .expect("flush logs");
            let count = self.count(sql).await;
            if previous == Some(count) {
                return count;
            }
            previous = Some(count);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        panic!("the query log never settled for {sql}");
    }

    /// Does `sql` drain fully under a `max_rows_to_read` of `rows`, which
    /// throws when breached (issue #624, part 3d)? The pinned block size is
    /// the engine's own (`metrics::exec::metrics_read_settings`).
    ///
    /// `true` means every row arrived; `false` means the server refused,
    /// either at dispatch or mid-stream.
    async fn drains_under_rows(&self, sql: &str, rows: u64) -> bool {
        let settings = QuerySettings::new()
            .set("max_rows_to_read", rows)
            .set("read_overflow_mode", "throw")
            .set("max_block_size", 65_409u64);
        let mut stream = match self
            .admin
            .query_stream::<pulsus_read::metrics::grouped_rows::GroupedRunRow>(sql, &settings)
            .await
        {
            Ok(s) => s,
            Err(_) => return false,
        };
        while let Some(row) = stream.next().await {
            if row.is_err() {
                return false;
            }
        }
        true
    }

    /// Runs `sql` once under `query_id`, draining it, and discards the
    /// rows — the point is what the server sent, not what it said.
    async fn run_tagged<R: ChRow>(&self, sql: &str, query_id: &str) {
        let settings = QuerySettings::new()
            .set("query_id", query_id)
            .set("max_block_size", 65_409u64)
            .set("max_bytes_before_external_group_by", 0u64);
        let mut stream = self
            .admin
            .query_stream::<R>(sql, &settings)
            .await
            .unwrap_or_else(|e| panic!("{query_id}: {e:?}"));
        while let Some(row) = stream.next().await {
            row.expect("decode");
        }
    }

    /// `ProfileEvents['NetworkSendBytes']` for every `query_id` beginning
    /// with `prefix`, read once the count has stopped moving, keyed by the
    /// statement: each id is `<statement>_<run>`, and the runs fold to one
    /// key.
    ///
    /// The `query_id`s are composed through `pulsus_testkit::test_ident`,
    /// so two checkouts sharing one server cannot read each other's rows.
    ///
    /// **Exactly `expect` finish rows, one per run id**, or an error naming
    /// what differs: a second row under one id is a stale one, from an
    /// earlier run or a reused id, and would be folded into this run's
    /// figure.
    async fn sent_bytes(
        &self,
        prefix: &str,
        expect: usize,
    ) -> Result<BTreeMap<String, u64>, String> {
        let sql = format!(
            "SELECT query_id, toUInt64(ProfileEvents['NetworkSendBytes']) AS sent \
             FROM system.query_log \
             WHERE type = 'QueryFinish' AND startsWith(query_id, '{prefix}')"
        );
        let mut previous = 0usize;
        for poll in 1..=30u32 {
            self.admin
                .execute(
                    "SYSTEM FLUSH LOGS",
                    &QuerySettings::new(),
                    Idempotency::Idempotent,
                )
                .await
                .expect("flush logs");
            let mut stream = self
                .admin
                .query_stream::<SentBytesRow>(&sql, &QuerySettings::new())
                .await
                .expect("read the query log");
            let mut rows: Vec<SentBytesRow> = Vec::new();
            while let Some(r) = stream.next().await {
                rows.push(r.expect("decode"));
            }
            if rows.len() >= expect && poll >= 2 && previous == rows.len() {
                let mut per_run: BTreeMap<&str, usize> = BTreeMap::new();
                for row in &rows {
                    *per_run.entry(row.query_id.as_str()).or_default() += 1;
                }
                let repeated: Vec<(&str, usize)> =
                    per_run.into_iter().filter(|&(_, n)| n != 1).collect();
                if !repeated.is_empty() || rows.len() != expect {
                    return Err(format!(
                        "{} finish rows for {prefix}, expected {expect}, one per run id; \
                         ids with more than one: {repeated:?}",
                        rows.len()
                    ));
                }
                let mut by_id: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                for row in rows {
                    let (statement, _run) = row.query_id.rsplit_once('_').expect("a run suffix");
                    by_id
                        .entry(statement.to_string())
                        .or_default()
                        .push(row.sent);
                }
                return Ok(by_id
                    .into_iter()
                    .map(|(k, mut v)| {
                        v.sort_unstable();
                        (k, v[v.len() / 2])
                    })
                    .collect());
            }
            previous = rows.len();
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        panic!("the query log never settled on {expect} rows for {prefix}");
    }

    async fn finish(self) {
        drop_database(&self.bootstrap, &self.db).await;
    }
}

// ------------------------------------------------------ the wide corpus

/// Criterion 1, and the instrument criterion 6 names.
///
/// Every one of the twelve is asked of both engines over the same shared
/// cache, as a range query and again as an instant query, and compared as
/// raw bit patterns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_twelve_query_and_grouping_combinations_agree_bit_for_bit() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let harness = harness(
        &pulsus_testkit::test_db("pulsus_read_it_grouped_differential"),
        &wide_corpus(end_ms),
    )
    .await;

    let range = harness.range();
    let instant = harness.instant();
    let mut total_points = 0usize;
    for query in twelve_queries() {
        let answer = harness.agree(&query, &range).await;
        assert!(!answer.is_empty(), "{query}: the corpus answers nothing");
        total_points += answer.iter().map(|(_, pts)| pts.len()).sum::<usize>();
        harness.agree(&query, &instant).await;
    }
    eprintln!("[549] twelve combinations, {total_points} matrix points compared");
    harness.finish().await;
}

/// **T-P4a2-5**: the statement text of each run form is `RunForm::of`'s
/// rule. ClickHouse evaluates `sql_condition(form)` over `series_n` and
/// `groups_n` bound to five pairs; it is true exactly where `RunForm::of`
/// returns `form`, and `(0, 0)` is `PerPoint`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p4a2_5_the_run_form_condition_is_run_forms_rule() {
    if !should_run() {
        return;
    }
    let client = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    assert_eq!(RunForm::of(0, 0), RunForm::PerPoint);
    for form in [RunForm::PerPoint, RunForm::PerSeries] {
        let cond = grouped::sql_condition(form);
        for (series, groups) in [(0u64, 0u64), (1, 1), (3, 3), (3, 2), (4, 5)] {
            let sql = format!(
                "SELECT toString(toUInt8({cond})) AS s FROM (SELECT toUInt64({series}) AS series_n, toUInt64({groups}) AS groups_n)"
            );
            let got = client
                .query_strings(&sql, &QuerySettings::new())
                .await
                .expect("evaluates");
            let want = RunForm::of(series as usize, groups as usize) == form;
            assert_eq!(
                got,
                vec![u8::from(want).to_string()],
                "{form:?} ({series}, {groups}): {cond}"
            );
        }
    }
}

/// Issue #904 part 2: a pushed `min`/`max`/`count`/`group` node is ONE
/// statement over all 606 series, where it was one per 500, and answers
/// what the in-process route answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_node_is_one_statement_over_many_series() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_one");
    let harness = harness(&db, &wide_corpus(end_ms)).await;
    // A run of its own: an earlier run's statements stay in the query log.
    let comment = format!("{db}_one_{}", now_ms());
    let engine = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&harness.cache),
        engine_config(&db),
    )
    .with_query_log_comment(&comment);
    let mut asked = 0u64;
    for query in twelve_queries() {
        for params in [harness.range(), harness.instant()] {
            let expr = parse(&query).expect("parse");
            let (got, _) = engine
                .query(&no_tenant(), &expr, &params)
                .await
                .unwrap_or_else(|err| panic!("{query}: {err:?}"));
            let want = harness.agree(&query, &params).await;
            assert_eq!(answer_of(got), want, "{query}: the answer");
            asked += 1;
        }
    }
    assert_eq!(asked, 24);
    let sent = harness
        .settled_count(&format!(
            "SELECT toUInt64(count()) AS n FROM system.query_log \
             WHERE type = 'QueryFinish' AND log_comment = '{comment}'"
        ))
        .await;
    assert_eq!(sent, 24, "one statement per query, 24 queries");
    harness.finish().await;
}

/// Issue #904 part 2: a node whose one statement would pass the query text
/// cap is declined, and the selector takes the sample fetch, answering the
/// same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grouped_statement_past_the_text_cap_takes_the_sample_fetch() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_cap");
    let harness = harness(&db, &wide_corpus(end_ms)).await;
    let engine = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&harness.cache),
        engine_config(&db),
    )
    .with_statement_cap(1);
    let query = format!("max by (status) ({WIDE_METRIC})");
    let expr = parse(&query).expect("parse");
    let (got, _, explain) = engine
        .query_explained(&no_tenant(), &expr, &harness.range())
        .await
        .unwrap_or_else(|err| panic!("{query}: {err:?}"));
    assert!(
        explain
            .stages
            .iter()
            .any(|s| s.name == "grouped_push" && s.sql == "declined: StatementTooLarge"),
        "{query}: no StatementTooLarge decline: {:?}",
        explain
            .stages
            .iter()
            .map(|s| (&s.name, &s.sql))
            .collect::<Vec<_>>()
    );
    let want = harness.agree(&query, &harness.range()).await;
    assert_eq!(answer_of(got), want, "{query}: the declined node's answer");
    harness.finish().await;
}

/// Criterion 3: the NaN cases, over a corpus small enough to state every
/// expected bit pattern.
///
/// ```text
///   group   members                         max        min
///   one     NaN(10), 3, 1                   3          1
///   two     NaN(13), NaN(14)                NaN(14)    NaN(14)
///   three   1, 2, 3                         3          1
///   four    one histogram member only       dropped    dropped
/// ```
///
/// `two` answers the payload its LAST member in fold order carried — the
/// highest fingerprint — not a manufactured NaN.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_nan_cases_answer_the_members_own_payloads() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let metric = "grouped_nan";
    let mut fx = Vec::new();
    let mut add = |fp: u64, group: &str, bits: Option<u64>| {
        fx.push(Series {
            fp,
            metric: metric.to_string(),
            labels: lbl(&[("g", group)]),
            samples: bits.map(|b| vec![(end_ms, b)]).unwrap_or_default(),
            hist_samples: if bits.is_none() {
                vec![end_ms]
            } else {
                Vec::new()
            },
        });
    };
    add(10, "one", Some(nan_bits(10)));
    add(11, "one", Some(3.0f64.to_bits()));
    add(12, "one", Some(1.0f64.to_bits()));
    add(13, "two", Some(nan_bits(13)));
    add(14, "two", Some(nan_bits(14)));
    add(15, "three", Some(1.0f64.to_bits()));
    add(16, "three", Some(2.0f64.to_bits()));
    add(17, "three", Some(3.0f64.to_bits()));
    add(18, "four", None);
    add(19, "four", None);
    // Criterion 3's MIXED groups (review round 1: these passed only as a
    // throwaway measurement and were not in the suite). `five` is the
    // case the flags fold exists for — one float member and one
    // histogram member in ONE group — and `six` is a group with a single
    // histogram member and nothing else.
    add(20, "five", Some(42.0f64.to_bits()));
    add(21, "five", None);
    add(22, "six", None);

    let harness = harness(&pulsus_testkit::test_db("pulsus_read_it_grouped_nan"), &fx).await;
    let params = harness.instant();

    let expect = |rows: &[(&str, u64)]| -> Answer {
        let mut expected: Answer = rows
            .iter()
            .map(|(group, bits)| {
                (
                    vec![("g".to_string(), (*group).to_string())],
                    vec![(0i64, *bits)],
                )
            })
            .collect();
        expected.sort();
        expected
    };

    let max = harness
        .agree(&format!("max by (g) ({metric})"), &params)
        .await;
    assert_eq!(
        max,
        expect(&[
            ("one", 3.0f64.to_bits()),
            ("two", nan_bits(14)),
            ("three", 3.0f64.to_bits()),
            ("five", 42.0f64.to_bits()),
        ]),
        "max: `four` and `six` have no float member and are dropped; `five` \
         answers its ONE float member across a histogram member; `two` answers \
         its highest fingerprint's NaN payload"
    );

    let min = harness
        .agree(&format!("min by (g) ({metric})"), &params)
        .await;
    assert_eq!(
        min,
        expect(&[
            ("one", 1.0f64.to_bits()),
            ("two", nan_bits(14)),
            ("three", 1.0f64.to_bits()),
            ("five", 42.0f64.to_bits()),
        ]),
        "min: the NaN payload rule selects the LAST member in fold order for \
         min too, never the smallest; `five` answers its one float either way"
    );

    // `count` counts a histogram member rather than ignoring it, so
    // `four` is present with 2.
    let count = harness
        .agree(&format!("count by (g) ({metric})"), &params)
        .await;
    assert_eq!(
        count,
        expect(&[
            ("one", 3.0f64.to_bits()),
            ("two", 2.0f64.to_bits()),
            ("three", 3.0f64.to_bits()),
            ("four", 2.0f64.to_bits()),
            ("five", 2.0f64.to_bits()),
            ("six", 1.0f64.to_bits()),
        ]),
        "count counts a histogram member: the mixed group is 2 and the \
         histogram-only single-member group is 1"
    );

    let group = harness
        .agree(&format!("group by (g) ({metric})"), &params)
        .await;
    assert_eq!(
        group,
        expect(&[
            ("one", 1.0f64.to_bits()),
            ("two", 1.0f64.to_bits()),
            ("three", 1.0f64.to_bits()),
            ("four", 1.0f64.to_bits()),
            ("five", 1.0f64.to_bits()),
            ("six", 1.0f64.to_bits()),
        ]),
        "group is 1 for every group that has a member at all, whatever the \
         member's channel"
    );
    harness.finish().await;
}

/// T-P5a-5's members: `fold_a` and `fold_b`, twelve kinds of value in four
/// groups, each group holding both names, so that a fold in any order but
/// the evaluator's (name, then fingerprint) answers other bits. Every value
/// moves with the reading, and each series' readings are off the grid by a
/// different part of a second.
fn fold_corpus(end: i64) -> Vec<Series> {
    let start = end - 3_900_000;
    let mut out = Vec::new();
    for member in 0..48u64 {
        let metric = if member % 2 == 0 { "fold_b" } else { "fold_a" };
        let kind = member % 12;
        let value = |reading: i64| -> f64 {
            let moving = reading as f64;
            match kind {
                0 => 1e16 + moving,
                1 => 1.0 + moving * 0.1,
                2 => -1e16 + moving * 3.0,
                3 => 0.1 * (member as f64 + moving),
                4 if reading % 40 < 10 => 1.7e308,
                5 if reading % 40 < 12 => 1.7e308,
                6 if reading % 60 < 5 => f64::INFINITY,
                7 if reading % 90 < 5 => f64::NEG_INFINITY,
                8 if reading % 50 < 4 => f64::NAN,
                9 => -0.0,
                _ => moving / 3.0 - member as f64,
            }
        };
        out.push(Series {
            fp: 90_000 + (member * 31) % 97,
            metric: metric.to_string(),
            labels: lbl(&[
                ("g", ["a", "b", "c", "d"][(member / 12) as usize]),
                ("z", if kind == 9 { "zero" } else { "other" }),
                ("i", &format!("i{member}")),
            ]),
            samples: (0..=260i64)
                // Kind 10 is silent for ten minutes, past the lookback.
                .filter(|reading| kind != 10 || !(100..140).contains(reading))
                .map(|reading| {
                    let bits = match (kind, reading) {
                        // Kind 11 ends, and starts again.
                        (11, 60..=70) => STALE_NAN_BITS,
                        _ => value(reading).to_bits(),
                    };
                    (start + reading * 15_000 + (member as i64 % 7) * 137, bits)
                })
                .collect(),
            hist_samples: Vec::new(),
        });
    }
    out
}

/// **T-P5a-5**, and P6a's `stddev`, `stdvar` and `quantile`: a fold over a
/// plain selector, pushed, answers what the evaluator answers over the
/// samples read in: every group, point and float digit, the series' order
/// and the annotations; and one pushed statement was sent for each. The ops, the groupings (some leave one
/// series a group), one name, two names and none, at an instant and over
/// four grids.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p5a_5_a_pushed_fold_answers_the_evaluators_digits() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_fold");
    let reading = harness(&db, &fold_corpus(end)).await;
    let comment = format!("{db}_fold_{}", now_ms());
    let pushing = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&reading.cache),
        engine_config(&db),
    )
    .with_query_log_comment(&comment);
    let grid = |start_ms: i64, step_ms: i64| MetricQueryParams {
        start_ms,
        end_ms: end,
        step_ms,
        peer_view: None,
    };
    let grids = [
        reading.instant(),
        grid(end - 3_600_000, 15_000),
        grid(end - 3_600_000 + 3_001, 7_000),
        grid(end - 1_800_000, 60_000),
        grid(end - 300_000, 1_000),
    ];
    let mut failures = Vec::new();
    let mut asked = 0u64;
    let mut points = 0usize;
    for (op, param) in [
        ("sum", ""),
        ("avg", ""),
        ("stddev", ""),
        ("stdvar", ""),
        ("quantile", "0.9, "),
        ("quantile", "0.5, "),
        ("quantile", "0, "),
        ("quantile", "1, "),
    ] {
        for aggregate in [
            "OP(Pfold_a)",
            "OP by (g) (Pfold_a)",
            "OP without (i, z) (Pfold_a)",
            "OP by (z) (Pfold_a)",
            "OP by (i) (Pfold_a)",
            r#"OP by (g) (P{__name__=~"fold_a|fold_b"})"#,
            r#"OP by (__name__, g) (P{g=~"a|b"})"#,
            r#"OP(Pfold_a{z="zero"})"#,
            r#"OP(Pfold_a{g="none"})"#,
        ] {
            let query = aggregate
                .replace("(P", &format!("({param}"))
                .replace("OP", op);
            let expr = parse(&query).expect("parse");
            for params in &grids {
                let (pushed, pushed_notes) = pushing
                    .query(&no_tenant(), &expr, params)
                    .await
                    .unwrap_or_else(|error| panic!("{query} (pushed): {error:?}"));
                let (read_in, read_in_notes) = reading
                    .unpushed
                    .query(&no_tenant(), &expr, params)
                    .await
                    .unwrap_or_else(|error| panic!("{query} (read in): {error:?}"));
                // `Debug` writes a float's shortest digits that read back
                // to it, `-0.0` as itself and every NaN as `NaN`.
                let answers = [format!("{pushed:?}"), format!("{read_in:?}")];
                let notes = [
                    format!("{:?}", pushed_notes.base_messages()),
                    format!("{:?}", read_in_notes.base_messages()),
                ];
                if answers[0] != answers[1] || notes[0] != notes[1] {
                    failures.push(format!("{query} step {}", params.step_ms));
                }
                points += answer_of(read_in)
                    .iter()
                    .map(|(_, at)| at.len())
                    .sum::<usize>();
                // The selector that matches nothing sends nothing.
                asked += u64::from(!query.contains("none"));
            }
        }
    }
    assert!(failures.is_empty(), "T-P5a-5:\n{}", failures.join("\n"));
    assert!(points > 10_000, "only {points} points compared");
    let logged = |filter: &str| {
        format!(
            "SELECT toUInt64(count()) AS n FROM system.query_log \
             WHERE type = 'QueryFinish' AND log_comment = '{comment}'{filter}"
        )
    };
    assert_eq!(
        reading.settled_count(&logged("")).await,
        asked,
        "one statement a request"
    );
    assert_eq!(
        reading
            .count(&logged(" AND query LIKE '%AS grid_start%'"))
            .await,
        asked,
        "each a pushed node"
    );
    reading.finish().await;
}

/// T-P5c-6's queries over [`fold_corpus`], `OP` one of the six aggregations.
fn numbered_queries() -> Vec<String> {
    let mut out = Vec::new();
    for op in [
        "sum", "avg", "min", "max", "count", "group", "stddev", "stdvar", "quantile",
    ] {
        let param = if op == "quantile" { "0.9, " } else { "" };
        // Every operator, on both sides, over a whole group.
        for inside in [
            "X * 8",
            "X / 1024 / 1024",
            "8 / X",
            "-X",
            "X + 0.1 - 0.3",
            "2 - (X + 1) * 3",
            "X > 0.01",
            "0.01 < X",
            "X >= bool 1",
            "1 != bool X",
            "X == 0",
            "X != 0 != 1 != 2",
            "X != NaN",
            "X < Inf > -Inf",
            "(X > 5) * 8 <= 400",
            "X * 0",
            "X / 0 == Inf",
            "X > Inf",
        ] {
            let selector = inside.replace('X', "fold_a");
            out.push(format!("{op} by (g) ({param}{selector})"));
        }
        // One series a group, no grouping, a name kept or dropped, two names
        // (two groups of one name and dropped names are refused, by both).
        for aggregate in [
            "OP by (i) (PARAM-fold_a)",
            "OP by (i) (PARAMfold_a > 5)",
            "OP(PARAMfold_a * 3)",
            "OP without (i, z) (PARAMfold_a / 3)",
            r#"OP by (__name__) (PARAM{__name__=~"fold_a|fold_b"} * 2)"#,
            r#"OP by (__name__, g) (PARAMfold_b * 2)"#,
            r#"OP by (__name__) (PARAM{__name__=~"fold_a|fold_b"} > 2)"#,
            r#"OP by (g) (PARAM{__name__=~"fold_a|fold_b"} / 7)"#,
            r#"OP(PARAMfold_a{z="zero"} * -1)"#,
        ] {
            out.push(aggregate.replace("OP", op).replace("PARAM", param));
        }
        // Over a range function.
        for aggregate in [
            "OP by (g) (PARAMrate(fold_b[5m]) * 8)",
            "OP by (i) (PARAMincrease(fold_b[5m]) > 1)",
            "OP by (g) (PARAM1 / irate(fold_b[5m]) > bool 0)",
            "OP(PARAM-rate(fold_b[5m]) != 0)",
        ] {
            out.push(aggregate.replace("OP", op).replace("PARAM", param));
        }
    }
    // Each operator, the number on each side.
    for op in ["+", "-", "*", "/", "==", "!=", "<", "<=", ">", ">="] {
        for inside in ["X OP 3", "3 OP X", "X OP bool 3", "3 OP bool X"] {
            if inside.contains("bool") && "+-*/".contains(op) {
                continue;
            }
            let selector = inside.replace("OP", op).replace('X', "fold_a");
            out.push(format!("sum by (i) ({selector})"));
        }
    }
    // Numbers whose text must read back to the same bits.
    for number in [
        "0.1",
        "1e16",
        "1e23",
        "9007199254740993",
        "123456789.123456789",
        "1.7976931348623157e308",
        "2.2250738585072014e-308",
        "5e-324",
        "4.35",
        "0x1p-3",
        "NaN",
        "-Inf",
        "-0",
    ] {
        if parse(number).is_ok() {
            out.push(format!("sum by (i) (fold_b * {number})"));
            out.push(format!("count by (i) (fold_b != {number})"));
        }
    }
    out
}

/// **T-P5c-6**: an aggregate with numbers inside, pushed, answers what the
/// evaluator answers over the samples read in: every group, point and float
/// digit, the series' order and the annotations, at an instant and over
/// three grids; and one pushed statement was sent for each. The corpus holds
/// NaN, both infinities, both zeros, stale markers, a silent series and two
/// readings of one time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p5c_6_a_number_inside_a_pushed_aggregate_answers_the_evaluator() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_number");
    let mut corpus = fold_corpus(end);
    // Two readings of one time: the later in the stored bits' order wins,
    // whatever a number makes of them.
    corpus.push(Series {
        fp: 91_000,
        metric: "fold_a".to_string(),
        labels: lbl(&[("g", "a"), ("i", "twice")]),
        samples: (0..=260i64)
            .flat_map(|reading| {
                let at = end - 3_900_000 + reading * 15_000;
                [(at, 1.5f64.to_bits()), (at, (-2.5f64).to_bits())]
            })
            .collect(),
        hist_samples: Vec::new(),
    });
    let reading = harness(&db, &corpus).await;
    let comment = format!("{db}_number_{}", now_ms());
    let pushing = MetricsEngine::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        Arc::clone(&reading.cache),
        engine_config(&db),
    )
    .with_query_log_comment(&comment);
    let grid = |start_ms: i64, step_ms: i64| MetricQueryParams {
        start_ms,
        end_ms: end,
        step_ms,
        peer_view: None,
    };
    let grids = [
        reading.instant(),
        grid(end - 3_600_000, 60_000),
        grid(end - 1_500_000 + 3_001, 7_000),
        grid(end, 15_000),
    ];
    let mut failures = Vec::new();
    let mut asked = 0u64;
    let (mut points, mut empty, mut refused) = (0usize, 0usize, 0usize);
    for query in numbered_queries() {
        let expr = parse(&query).expect("parse");
        for params in &grids {
            let pushed = pushing.query(&no_tenant(), &expr, params).await;
            let read_in = reading.unpushed.query(&no_tenant(), &expr, params).await;
            let told = |answer: &Result<(QueryResult, pulsus_promql::Annotations), _>| {
                answer
                    .as_ref()
                    .map(|(result, notes)| format!("{:?} {result:?}", notes.base_messages()))
                    .map_err(|error: &pulsus_read::ReadError| format!("{error:?}"))
            };
            if told(&pushed) != told(&read_in) {
                failures.push(format!("{query} step {}", params.step_ms));
            }
            asked += 1;
            // Two names in two groups, dropped: one refusal, the same.
            let two_names = query.contains("by (__name__) (") && query.contains('*');
            let Ok((read_in, _)) = read_in else {
                if !two_names {
                    failures.push(format!("{query} step {}: refused", params.step_ms));
                }
                refused += 1;
                continue;
            };
            let compared: usize = answer_of(read_in).iter().map(|(_, at)| at.len()).sum();
            points += compared;
            empty += usize::from(compared == 0);
        }
    }
    assert!(failures.is_empty(), "T-P5c-6:\n{}", failures.join("\n"));
    assert!(points > 50_000, "only {points} points compared");
    assert!(empty > 10, "only {empty} requests a filter emptied");
    assert!(refused > 0, "no request was refused");
    let logged = |filter: &str| {
        format!(
            "SELECT toUInt64(count()) AS n FROM system.query_log \
             WHERE type = 'QueryFinish' AND log_comment = '{comment}'{filter}"
        )
    };
    assert_eq!(
        reading.settled_count(&logged("")).await,
        asked,
        "one statement a request"
    );
    assert_eq!(
        reading
            .count(&logged(" AND query LIKE '%AS grid_start%'"))
            .await,
        asked,
        "each a pushed node"
    );

    // The statement cap: one over the statement's own length it is sent, at
    // it the node declines and the samples are read. `count` with a number
    // is the fold, whose text is longer than `count`'s own.
    let query = "count by (g) (fold_a * 8)";
    let expr = parse(query).expect("parse");
    let capped = |cap: u64| {
        let cache = Arc::clone(&reading.cache);
        let db = db.clone();
        async move {
            MetricsEngine::new(
                ChClient::new(test_config(&db)).await.expect("connect"),
                cache,
                engine_config(&db),
            )
            .with_statement_cap(cap)
        }
    };
    let (want, _, explain) = capped(1 << 23)
        .await
        .query_explained(&no_tenant(), &expr, &grids[1])
        .await
        .expect("answers");
    let node = explain
        .stages
        .iter()
        .find(|stage| stage.name == "grouped_fetch");
    let length = node.expect("a pushed node").sql.len() as u64;
    for (cap, declined) in [(length + 1, false), (length, true)] {
        let (got, _, explain) = capped(cap)
            .await
            .query_explained(&no_tenant(), &expr, &grids[1])
            .await
            .expect("answers");
        let said = explain
            .stages
            .iter()
            .any(|stage| stage.sql == "declined: StatementTooLarge");
        assert_eq!(said, declined, "a cap of {cap} for {length} bytes");
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "a cap of {cap}");
    }
    reading.finish().await;
}

/// **T-P5c-7**: an aggregate with a number inside is charged what the
/// database returned, not the 96,400 samples read: each answers at its
/// charge and is refused one below. A filter's dropped points cost nothing;
/// one read in for a histogram is charged both reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p5c_7_a_number_inside_is_charged_what_came_back() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_number");
    let reading = harness(&db, &corpus_a(end, "charge_a", 1..401)).await;
    for (inside, charge) in [
        ("sum by (status) (charge_a * 8)", 4 * 241),
        ("max by (status) (charge_a / 1024 / 1024)", 4 * 241),
        ("count by (status) (charge_a > bool 0)", 4),
        ("sum by (status) (charge_a > Inf)", 0),
        // A range function is charged by its runs too, and the row that
        // counts histogram samples is free.
        ("sum by (status) (rate(charge_a[5m]) * 8)", 76),
        ("sum by (status) (rate(charge_a[5m]) > Inf)", 0),
    ] {
        let case = ChargeCase {
            query: inside.to_string(),
            params: corpus_a_params(end),
        };
        let got = measured_charge(&reading, &db, &case).await;
        assert_eq!(got, charge.max(1), "{inside}");
        if charge > 0 {
            assert_pair(&reading, &db, &case, charge, inside).await;
        }
    }
    reading.finish().await;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_number_hist");
    let one = Series {
        fp: 1,
        metric: "charge_h".to_string(),
        labels: lbl(&[("status", "200")]),
        samples: Vec::new(),
        hist_samples: vec![end],
    };
    let reading = harness(&db, &[one]).await;
    for op in ["sum", "max", "count"] {
        let case = ChargeCase {
            query: format!("{op}(charge_h * 2)"),
            params: MetricQueryParams {
                start_ms: end,
                end_ms: end,
                step_ms: 0,
                peer_view: None,
            },
        };
        let charge = measured_charge(&reading, &db, &case).await;
        assert_eq!(charge, 2, "{op} over a histogram");
    }
    reading.finish().await;
}

/// **T-P7a-L7** (issue #989 step P7a): a range function ClickHouse computes
/// is charged a unit for each run of equal answers a group has, answers at
/// that charge and refuses one below. The readings rise by a half each step:
/// a largest changes at each of 241 steps, a count at the first 20 (a window
/// holds 20 samples), the number of series with one at none. A pair is
/// charged its runs alike, and nothing for what it is told beside them.
#[tokio::test(flavor = "multi_thread")]
async fn t_p7a_l7_a_range_function_is_charged_what_came_back() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_range");
    let reading = harness(&db, &corpus_a(end, "charge_a", 1..401)).await;
    for (query, charge) in [
        ("sum by (status) (max_over_time(charge_a[5m]))", 4 * 241),
        ("sum by (status) (count_over_time(charge_a[5m]))", 4 * 20),
        ("count(changes(charge_a[5m]))", 1),
        ("sum by (status) (avg_over_time(charge_a[5m]) * 8)", 4 * 241),
        // The first step's window holds one sample a series: `rate` needs two.
        (
            "sum by (status) (max_over_time(charge_a[5m]) - rate(charge_a[5m]))",
            4 * 240,
        ),
    ] {
        let case = ChargeCase {
            query: query.to_string(),
            params: corpus_a_params(end),
        };
        let got = measured_charge(&reading, &db, &case).await;
        assert_eq!(got, charge, "{query}");
        if charge > 1 {
            assert_pair(&reading, &db, &case, charge, query).await;
        }
    }
    reading.finish().await;
    // Two samples in every window: a largest is one run, and a delta, which
    // is stretched to the window's ends, one a step.
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_delta");
    let samples = [(end - 20_000, 0.0), (end - 10_000, 10.0)];
    let two = Series {
        fp: 1,
        metric: "charge_d".to_string(),
        labels: lbl(&[("status", "200")]),
        samples: samples
            .map(|(at, value): (i64, f64)| (at, value.to_bits()))
            .to_vec(),
        hist_samples: Vec::new(),
    };
    let reading = harness(&db, &[two]).await;
    for (query, charge) in [
        ("sum(max_over_time(charge_d[1m]))", 1),
        ("sum(delta(charge_d[1m]))", 11),
        ("sum(predict_linear(charge_d[1m], 60))", 11),
    ] {
        let params = MetricQueryParams {
            start_ms: end - 10_000,
            end_ms: end,
            step_ms: 1_000,
            peer_view: None,
        };
        let case = ChargeCase {
            query: query.to_string(),
            params,
        };
        assert_eq!(
            measured_charge(&reading, &db, &case).await,
            charge,
            "{query}"
        );
    }
    reading.finish().await;
}

/// Criterion 2's gap, as runs: a series silent for longer than the
/// lookback leaves its group with no member, and the group's series is
/// absent for exactly those grid points on both routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gap_longer_than_the_lookback_drops_the_group_on_both_routes() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let metric = "grouped_gap";
    let start = end_ms - 3_600_000;
    // 241 grid points at 15 s. Two series in one group, both missing the
    // same 40-sample run (10 minutes, longer than the 5-minute lookback),
    // so the GROUP is absent for grid points 119..=139 — 21 of 241.
    let missing = 100..=139i64;
    let mut fx: Vec<Series> = [60u64, 61]
        .iter()
        .map(|fp| Series {
            fp: *fp,
            metric: metric.to_string(),
            labels: lbl(&[("status", "404"), ("replica", &format!("r{fp}"))]),
            samples: (0..=240i64)
                .filter(|i| !missing.contains(i))
                .map(|i| (start + i * 15_000, (i as f64).to_bits()))
                .collect(),
            hist_samples: Vec::new(),
        })
        .collect();
    // A second metric where only ONE of the two members is silent
    // (review round 1: criterion 2's count sequence was measured but not
    // committed). The group is never empty, so `max` answers at every
    // grid point while `count` drops to one over the same window — which
    // is what shows coverage is tracked per MEMBER and not per group.
    let partial = "grouped_gap_partial";
    fx.extend([70u64, 71].iter().map(|fp| {
        Series {
            fp: *fp,
            metric: partial.to_string(),
            labels: lbl(&[("status", "404"), ("replica", &format!("r{fp}"))]),
            samples: (0..=240i64)
                .filter(|i| *fp == 71 || !missing.contains(i))
                .map(|i| (start + i * 15_000, (i as f64).to_bits()))
                .collect(),
            hist_samples: Vec::new(),
        }
    }));
    let harness = harness(&pulsus_testkit::test_db("pulsus_read_it_grouped_gap"), &fx).await;
    let params = MetricQueryParams {
        start_ms: start,
        end_ms: start + 240 * 15_000,
        step_ms: 15_000,
        peer_view: None,
    };
    let max_answer = harness
        .agree(&format!("max by (status) ({metric})"), &params)
        .await;
    assert_eq!(max_answer.len(), 1, "one group");
    let present: Vec<i64> = max_answer[0]
        .1
        .iter()
        .map(|(ts, _)| (ts - start) / 15_000)
        .collect();
    let absent: Vec<i64> = (0..=240).filter(|i| !present.contains(i)).collect();
    assert_eq!(
        absent,
        (119..=139).collect::<Vec<i64>>(),
        "exactly 21 of the 241 grid points"
    );

    // The partial gap, as a count sequence. One member is silent for the
    // same window; the other is not.
    //
    // ```text
    //   grid point   0..=118   119..=139   140..=240
    //   count              2           1           2
    //   max          present     present     present
    // ```
    let count_answer = harness
        .agree(&format!("count by (status) ({partial})"), &params)
        .await;
    assert_eq!(count_answer.len(), 1, "one group");
    let counts: Vec<(i64, f64)> = count_answer[0]
        .1
        .iter()
        .map(|(ts, bits)| ((ts - start) / 15_000, f64::from_bits(*bits)))
        .collect();
    assert_eq!(
        counts.len(),
        241,
        "the group is never empty, so every point"
    );
    for (i, count) in &counts {
        let want = if (119..=139).contains(i) { 1.0 } else { 2.0 };
        assert_eq!(
            *count, want,
            "grid point {i}: one member is silent over 119..=139 and the other is not"
        );
    }
    let partial_max = harness
        .agree(&format!("max by (status) ({partial})"), &params)
        .await;
    assert_eq!(
        partial_max[0].1.len(),
        241,
        "max answers at every point, because the group always has a member"
    );
    harness.finish().await;
}

// ---------------------------------------------- criterion 7: the row bound

/// One corpus for the row-bound check: its series, and the grid the
/// statement reduces onto.
struct RowCase {
    name: &'static str,
    series: Vec<Series>,
    grid: Grid,
    /// The fetch window the engine would use for this grid.
    lower_excl_ms: i64,
    upper_incl_ms: i64,
}

fn row_cases(end_ms: i64) -> Vec<RowCase> {
    let mut cases = Vec::new();

    // Aligned: 400 series in 4 groups, 241 samples each at a 15 s scrape,
    // read at a 15 s step.
    {
        let start = end_ms - 3_600_000;
        let metric = "rows_aligned";
        let series = (0..400u64)
            .map(|i| Series {
                fp: i + 1,
                metric: metric.to_string(),
                labels: lbl(&[("status", ["200", "404", "500", "503"][(i % 4) as usize])]),
                samples: (0..=240i64)
                    .map(|k| (start + k * 15_000, (i as f64 + k as f64 * 0.5).to_bits()))
                    .collect(),
                hist_samples: Vec::new(),
            })
            .collect();
        cases.push(RowCase {
            name: "aligned, 400 series / 4 groups / 15 s step",
            series,
            grid: Grid {
                start_ms: start,
                step_ms: 15_000,
                points: 241,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            },
            lower_excl_ms: start - DEFAULT_LOOKBACK_MS,
            upper_incl_ms: start + 240 * 15_000,
        });
    }

    // Cyclic: four members per group, each scraping every 15 s but
    // STAGGERED 3.75 s apart, each arrival larger than the last — so the
    // group's answer changes at every grid point of a 3.75 s step and no
    // two neighbouring points collapse into one run. The adversarial end.
    {
        let start = end_ms - 900_000;
        let metric = "rows_cyclic";
        let series = (0..16u64)
            .map(|i| {
                let slot = i % 4;
                Series {
                    fp: i + 1,
                    metric: metric.to_string(),
                    labels: lbl(&[("status", ["200", "404", "500", "503"][(i / 4) as usize])]),
                    samples: (0..60i64)
                        .map(|reading| {
                            (
                                start + slot as i64 * 3_750 + reading * 15_000,
                                ((reading * 4 + slot as i64) as f64).to_bits(),
                            )
                        })
                        .collect(),
                    hist_samples: Vec::new(),
                }
            })
            .collect();
        cases.push(RowCase {
            name: "cyclic, four members per group, 3.75 s step",
            series,
            grid: Grid {
                start_ms: start,
                step_ms: 3_750,
                points: 241,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            },
            lower_excl_ms: start - DEFAULT_LOOKBACK_MS,
            upper_incl_ms: start + 240 * 3_750,
        });
    }

    // Expiry: 100 one-sample series in ONE group, arrivals evenly spaced
    // 15 s apart under a 300 s lookback.
    //
    // **The layout is stated because the ratio belongs to the layout, not
    // to the series and group counts** (review round 1). Under `count`
    // this corpus returns 39 rows: coverage intervals overlap twenty
    // deep, so the count climbs 1..19, sits at 20, and falls 19..1.
    // Issue #549's plan records 199 rows for "100 one-sample series in
    // one group" — a valid figure for a DIFFERENT layout of the same
    // counts, with ten arrivals in each 20-point block on alternating
    // parity, which changes the count at nearly every grid point:
    //
    // ```text
    //   layout                          count rows   pushed : raw
    //   evenly spaced 15 s apart (here)         39      0.390
    //   alternating-parity blocks              199      1.990
    // ```
    //
    // Both satisfy `pushed_rows <= 2 * raw_rows`, which is what criterion
    // 7 asserts and what neither layout can breach.
    {
        let start = end_ms - 300_000;
        let metric = "rows_expiry";
        let series = (0..100u64)
            .map(|i| Series {
                fp: i + 1,
                metric: metric.to_string(),
                labels: lbl(&[("status", "200")]),
                samples: vec![(start + (i as i64) * 15_000, ((i + 1) as f64).to_bits())],
                hist_samples: Vec::new(),
            })
            .collect();
        cases.push(RowCase {
            name: "expiry, 100 one-sample series in one group",
            series,
            grid: Grid {
                start_ms: start,
                step_ms: 15_000,
                points: 241,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            lower_excl_ms: start - 300_000,
            upper_incl_ms: start + 240 * 15_000,
        });
    }

    // Three one-sample series in one group: the smallest case where the
    // derived bound is nearly tight.
    {
        let start = end_ms - 60_000;
        let metric = "rows_three";
        let series = (0..3u64)
            .map(|i| Series {
                fp: i + 1,
                metric: metric.to_string(),
                labels: lbl(&[("status", "200")]),
                samples: vec![(start + (i as i64) * 15_000, ((i + 1) as f64).to_bits())],
                hist_samples: Vec::new(),
            })
            .collect();
        cases.push(RowCase {
            name: "three one-sample series in one group",
            series,
            grid: Grid {
                start_ms: start,
                step_ms: 15_000,
                points: 241,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            lower_excl_ms: start - 300_000,
            upper_incl_ms: start + 240 * 15_000,
        });
    }

    // One group per series, pushed (issue #989 step P4a-2: no node is
    // declined for few series a group). The bound holds on it: three
    // constant series, each its own group, each collapsing to a single
    // run.
    {
        let start = end_ms - 3_600_000;
        let metric = "rows_one_group_per_series";
        let series = (0..3u64)
            .map(|i| Series {
                fp: i + 1,
                metric: metric.to_string(),
                labels: lbl(&[("status", &format!("s{i}"))]),
                // A constant value, so the group's answer never changes
                // and the whole series is one run however many samples
                // feed it.
                samples: (0..=240i64)
                    .map(|k| (start + k * 15_000, ((i + 1) as f64).to_bits()))
                    .collect(),
                hist_samples: Vec::new(),
            })
            .collect();
        cases.push(RowCase {
            name: "one group per series, constant values (pushed)",
            series,
            grid: Grid {
                start_ms: start,
                step_ms: 15_000,
                points: 241,
                lookback_ms: 300_000,
                later_ms: Some(0),
            },
            lower_excl_ms: start - 300_000,
            upper_incl_ms: start + 240 * 15_000,
        });
    }
    cases
}

/// Criterion 7: **one assertion, and it is the derived bound.**
///
/// ```text
///   pushed_rows <= 2 * raw_rows,  on every corpus in this suite
/// ```
///
/// It follows from the structure rather than from a corpus: each sample
/// opens its coverage at one grid index and closes it at another, so it
/// can begin at most two runs. Four named worst cases have each been
/// beaten by a corpus constructed afterwards; the derived bound is the
/// only statement that survives, and it survives because it is not about
/// a corpus.
///
/// The ratios and the byte figures below are **observations, with their
/// corpora named, asserted by nothing**: they move with block framing,
/// compression, format and corpus compressibility, none of which the
/// claim is about.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pushed_rows_never_exceed_twice_the_raw_rows() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let cases = row_cases(end_ms);
    let all: Vec<Series> = cases.iter().flat_map(|c| c.series.clone()).collect();
    let harness = harness(
        &pulsus_testkit::test_db("pulsus_read_it_grouped_rowbound"),
        &all,
    )
    .await;

    eprintln!(
        "[549] corpus                                          op      pushed : raw    ratio"
    );
    for case in &cases {
        let fps: Vec<FpLiteral> = case
            .series
            .iter()
            .map(|s| Fingerprint::from_raw(u128::from(s.fp)).sql_literal())
            .collect();
        // Every series of these corpora is in one `status` group per its
        // own label, so the gid vector is the group index. Built here
        // rather than taken from `decide`, so the row count is measured
        // against a statement this test rendered.
        let mut keys: Vec<String> = Vec::new();
        let gids: Vec<u32> = case
            .series
            .iter()
            .map(|series| {
                let key = series
                    .labels
                    .iter()
                    .find(|(n, _)| n == "status")
                    .map(|(_, v)| v.clone())
                    .expect("status");
                match keys.iter().position(|x| *x == key) {
                    Some(i) => i as u32,
                    None => {
                        keys.push(key);
                        (keys.len() - 1) as u32
                    }
                }
            })
            .collect();
        let raw = harness
            .count(&format!(
                "SELECT toUInt64(count()) AS n FROM metric_samples \
                 WHERE fingerprint IN ({}) AND unix_milli > {} AND unix_milli <= {}",
                fps.iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                case.lower_excl_ms,
                case.upper_incl_ms
            ))
            .await;
        // Every operation, not one: `count` changes at an arrival AND at
        // an expiry where `max` may not, so the ratio is a property of the
        // corpus and the operation together.
        for op in [
            GroupedOp::Max,
            GroupedOp::Min,
            GroupedOp::Count,
            GroupedOp::Group,
            GroupedOp::Fold(RangeAggOp::Sum),
            GroupedOp::Fold(RangeAggOp::Avg),
        ] {
            let sql = grouped::grouped_fetch(
                &no_tenant(),
                "metric_samples",
                "metric_hist_samples",
                &fps,
                &gids,
                case.grid,
                case.lower_excl_ms,
                case.upper_incl_ms,
                op,
                &ScalarSteps::NONE,
                grouped::RunShape::of(
                    case.grid,
                    case.lower_excl_ms,
                    case.upper_incl_ms,
                    RunForm::of(gids.len(), keys.len()),
                ),
            );
            let pushed = harness
                .count(&format!("SELECT toUInt64(count()) AS n FROM (\n{sql}\n)"))
                .await;
            assert!(
                pushed <= 2 * raw,
                "{} / {op:?}: {pushed} pushed rows from {raw} raw rows breaks the derived bound",
                case.name
            );
            eprintln!(
                "[549] {:<48} {:<6} {pushed:>7} : {raw:<7} {:.3}",
                case.name,
                format!("{op:?}"),
                pushed as f64 / raw as f64
            );
        }
    }

    // The byte figures, printed and asserted by nothing: they move with
    // block framing, compression, format and corpus compressibility, none
    // of which the row bound is about. `NetworkSendBytes` is the
    // COORDINATOR's hop — what the server sent this client — plus the
    // statement text this client sent it. On a single node that is the
    // metered hop; on a cluster the shard hop carries what it carries
    // today, unchanged by this work.
    let tag = pulsus_testkit::test_ident(&format!("pulsus_read_it_grouped_bytes_{}", now_ms()));
    let mut ids: Vec<(String, String, usize)> = Vec::new();
    for (case_number, case) in cases.iter().enumerate() {
        let fps: Vec<FpLiteral> = case
            .series
            .iter()
            .map(|s| Fingerprint::from_raw(u128::from(s.fp)).sql_literal())
            .collect();
        let gids = vec![0u32; fps.len()];
        let pushed_sql = grouped::grouped_fetch(
            &no_tenant(),
            "metric_samples",
            "metric_hist_samples",
            &fps,
            &gids,
            case.grid,
            case.lower_excl_ms,
            case.upper_incl_ms,
            GroupedOp::Max,
            &ScalarSteps::NONE,
            grouped::RunShape::of(
                case.grid,
                case.lower_excl_ms,
                case.upper_incl_ms,
                RunForm::PerPoint,
            ),
        );
        let raw_sql = sample::sample_fetch(
            &no_tenant(),
            "metric_samples",
            &fps,
            case.lower_excl_ms,
            case.upper_incl_ms,
        );
        let pushed_id = format!("{tag}_{case_number}_pushed");
        for run in 0..3 {
            harness
                .run_tagged::<pulsus_read::metrics::grouped_rows::GroupedRunRow>(
                    &pushed_sql,
                    &format!("{pushed_id}_{run}"),
                )
                .await;
        }
        ids.push((pushed_id, pushed_sql.len().to_string(), 0));
        let raw_id = format!("{tag}_{case_number}_raw");
        for run in 0..3 {
            harness
                .run_tagged::<pulsus_read::metrics::SampleRow>(&raw_sql, &format!("{raw_id}_{run}"))
                .await;
        }
        ids.push((raw_id, raw_sql.len().to_string(), 0));
    }
    let sent = harness
        .sent_bytes(&tag, 3 * ids.len())
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    eprintln!(
        "[549] corpus                                          route   NetworkSendBytes + text"
    );
    for (case_number, case) in cases.iter().enumerate() {
        for kind in ["pushed", "raw"] {
            let id = format!("{tag}_{case_number}_{kind}");
            let text: usize = ids
                .iter()
                .find(|(i, _, _)| *i == id)
                .map(|(_, t, _)| t.parse().expect("len"))
                .expect("recorded");
            let bytes = sent
                .get(&id)
                .copied()
                .unwrap_or_else(|| panic!("{id}: no run of it in the query log"));
            eprintln!("[549] {:<48} {kind:<7} {}", case.name, bytes + text as u64);
        }
    }
    // A stale row: a second finish row under a run id already read, as an
    // earlier run under a fixed tag leaves. The read refuses it rather than
    // folding it into the figure.
    let stale = format!("{tag}_0_pushed_0");
    harness
        .admin
        .execute(
            "SELECT 1",
            &QuerySettings::new().set("query_id", stale.as_str()),
            // Never resent, so it leaves exactly one more finish row.
            Idempotency::NonIdempotent,
        )
        .await
        .expect("the stale statement runs");
    let refused = harness
        .sent_bytes(&tag, 3 * ids.len() + 1)
        .await
        .expect_err("a second finish row under one run id is refused");
    assert!(
        refused.contains(&format!("(\"{stale}\", 2)")),
        "the refusal names the repeated id: {refused}"
    );
    harness.finish().await;
}

// ------------------------------------------------- criterion 10: the charge

/// One charge case: a corpus, an operation, and the engine configuration
/// that reads it.
struct ChargeCase {
    query: String,
    params: MetricQueryParams,
}

/// Runs the case at `cap` and reports whether it was served.
///
/// The engine drains every statement fully before returning, so a budget
/// breach surfaces as an error from `query` rather than as a status code
/// — there is no partial answer to inspect.
async fn served_at(harness: &Harness, db: &str, case: &ChargeCase, cap: u64) -> bool {
    let engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        Arc::clone(&harness.cache),
        MetricsConfig {
            max_samples: cap,
            ..engine_config(db)
        },
    );
    let expr = parse(&case.query).expect("parse");
    match engine.query(&no_tenant(), &expr, &case.params).await {
        Ok(_) => true,
        Err(error) => {
            let msg = format!("{error:?}");
            assert!(
                msg.contains("MetricSamples"),
                "{}: the refusal must be the sample budget, got {msg}",
                case.query
            );
            false
        }
    }
}

/// Finds the exact charge by bisection over the cap: the smallest cap
/// that is served IS the charge, because a cap equal to the charge is
/// served and one less is refused.
async fn measured_charge(harness: &Harness, db: &str, case: &ChargeCase) -> u64 {
    let mut lo = 1u64;
    let mut hi = 200_000u64;
    assert!(
        served_at(harness, db, case, hi).await,
        "{}: not served even at {hi}",
        case.query
    );
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if served_at(harness, db, case, mid).await {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// The boundary pair every charge row is: the cap equal to the charge is
/// served, one less is refused.
async fn assert_pair(harness: &Harness, db: &str, case: &ChargeCase, charge: u64, label: &str) {
    assert!(
        served_at(harness, db, case, charge).await,
        "{label}: a cap of {charge} must be served"
    );
    assert!(
        !served_at(harness, db, case, charge - 1).await,
        "{label}: a cap of {} must be refused",
        charge - 1
    );
}

fn corpus_a(end_ms: i64, metric: &'static str, fps: std::ops::Range<u64>) -> Vec<Series> {
    let start = end_ms - 3_600_000;
    fps.map(|i| Series {
        fp: i,
        metric: metric.to_string(),
        // No two stored series have the same labels.
        labels: lbl(&[
            ("replica", &format!("r{i}")),
            ("status", ["200", "404", "500", "503"][(i % 4) as usize]),
        ]),
        samples: (0..=240i64)
            .map(|k| (start + k * 15_000, (i as f64 + k as f64 * 0.5).to_bits()))
            .collect(),
        hist_samples: Vec::new(),
    })
    .collect()
}

fn corpus_a_params(end_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: end_ms - 3_600_000,
        end_ms: end_ms - 3_600_000 + 240 * 15_000,
        step_ms: 15_000,
        peer_view: None,
    }
}

/// Criterion 10, corpora A and B: the two charges the plan measured
/// before this code existed.
///
/// | corpus | operation | charge |
/// |---|---|---|
/// | A — 400 fingerprints, `gid = i mod 4`, 241 samples each | `max` | 964 |
/// | B — 3 fingerprints, one group, one sample each | `count` | 5 |
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_charge_is_the_runs_this_query_materialised() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let start = end_ms - 3_600_000;
    let mut fx = corpus_a(end_ms, "charge_a", 1..401);
    for (position, i) in [0i64, 1, 2].iter().enumerate() {
        fx.push(Series {
            fp: 900 + position as u64,
            metric: "charge_b".to_string(),
            labels: lbl(&[("status", "200")]),
            samples: vec![(start + i * 15_000, ((position + 1) as f64).to_bits())],
            hist_samples: Vec::new(),
        });
    }
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_ab");
    let harness = harness(&db, &fx).await;
    let params = corpus_a_params(end_ms);

    let case_a = ChargeCase {
        query: "max by (status) (charge_a)".to_string(),
        params: params.clone(),
    };
    let charge_a = measured_charge(&harness, &db, &case_a).await;
    eprintln!("[549] corpus A, max   -> charge {charge_a}");
    assert_pair(&harness, &db, &case_a, charge_a, "corpus A / max").await;

    let case_b = ChargeCase {
        query: "count by (status) (charge_b)".to_string(),
        params: params.clone(),
    };
    let charge_b = measured_charge(&harness, &db, &case_b).await;
    eprintln!("[549] corpus B, count -> charge {charge_b}");
    assert_pair(&harness, &db, &case_b, charge_b, "corpus B / count").await;

    // The plan's own predictions, stated so a change in either direction
    // is visible rather than absorbed.
    assert_eq!(charge_a, 964, "corpus A's charge under max");
    assert_eq!(charge_b, 5, "corpus B's charge under count");
    harness.finish().await;
}

/// **T-P5a-9**, and P6a's three: a fold over a plain selector is charged the runs
/// returned, as `max` is, not the 96,400 samples read: corpus A's four
/// groups change at every one of 241 points. Each answers at its charge and
/// is refused one below. A node read in for a histogram is charged both
/// reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p5a_9_a_pushed_fold_is_charged_its_runs() {
    skip_unless_live!();
    let end = (now_ms() / 60_000) * 60_000;
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_fold");
    let reading = harness(&db, &corpus_a(end, "charge_a", 1..401)).await;
    let ops = [
        ("sum", ""),
        ("avg", ""),
        ("stddev", ""),
        ("stdvar", ""),
        ("quantile", "0.9, "),
    ];
    for (op, param) in ops {
        // The values of a group move together, so its deviation is one run.
        let points = if op.starts_with("std") { 1 } else { 241 };
        let case = ChargeCase {
            query: format!("{op} by (status) ({param}charge_a)"),
            params: corpus_a_params(end),
        };
        assert_pair(&reading, &db, &case, 4 * points, op).await;
    }
    reading.finish().await;
    // Read in for a histogram: the run it threw away and the sample.
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_hist");
    let one = Series {
        fp: 1,
        metric: "charge_h".to_string(),
        labels: lbl(&[("status", "200")]),
        samples: Vec::new(),
        hist_samples: vec![end],
    };
    let reading = harness(&db, &[one]).await;
    for (op, param) in ops {
        let case = ChargeCase {
            query: format!("{op}({param}charge_h)"),
            params: MetricQueryParams {
                start_ms: end,
                end_ms: end,
                step_ms: 0,
                peer_view: None,
            },
        };
        let charge = measured_charge(&reading, &db, &case).await;
        assert_eq!(charge, 2, "{op} over a histogram");
    }
    reading.finish().await;
}

/// Criterion 10, corpus C: corpus B with the lowest fingerprint's sample
/// replaced by the stale marker, under `max`.
///
/// A stale sample still OCCUPIES its coverage interval — it blocks the
/// earlier sample — and is then dropped, which is the reference's rule: a
/// stale marker makes the series absent rather than falling back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_charge_of_a_corpus_whose_first_sample_is_stale() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let start = end_ms - 3_600_000;
    let fx: Vec<Series> = (0..3usize)
        .map(|number| Series {
            fp: 900 + number as u64,
            metric: "charge_c".to_string(),
            labels: lbl(&[("status", "200")]),
            samples: vec![(
                start + number as i64 * 15_000,
                if number == 0 {
                    STALE_NAN_BITS
                } else {
                    ((number + 1) as f64).to_bits()
                },
            )],
            hist_samples: Vec::new(),
        })
        .collect();
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_c");
    let harness = harness(&db, &fx).await;
    let case = ChargeCase {
        query: "max by (status) (charge_c)".to_string(),
        params: corpus_a_params(end_ms),
    };
    let charge = measured_charge(&harness, &db, &case).await;
    eprintln!("[549] corpus C, max   -> charge {charge}");
    assert_pair(&harness, &db, &case, charge, "corpus C / max").await;
    // Recorded on the first run of this code. The stale sample occupies
    // grid index 0 and is then dropped, so the group is absent there and
    // the answer is two runs: fingerprint 901's value from index 1, then
    // 902's from index 2 onward.
    assert_eq!(charge, 2, "corpus C's charge under max");
    // The answer is still the shipped route's.
    harness.agree(&case.query, &case.params).await;
    harness.finish().await;
}

/// Criterion 10, corpora D and E: the charge is the runs of the node's ONE
/// statement (issue #904 part 2), however many series it reads.
///
/// ```text
///   D  501 fingerprints in one group; 1..500 carry NO samples, 501
///      carries corpus A's 241 samples
///   E  corpus A's values on 501 fingerprints
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_charge_is_one_statements_runs_whatever_the_series_count() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let start = end_ms - 3_600_000;
    let mut fx: Vec<Series> = (1..=500u64)
        .map(|fp| Series {
            fp,
            metric: "charge_d".to_string(),
            labels: lbl(&[("status", "200")]),
            samples: Vec::new(),
            hist_samples: Vec::new(),
        })
        .collect();
    fx.push(Series {
        fp: 501,
        metric: "charge_d".to_string(),
        labels: lbl(&[("status", "200")]),
        samples: (0..=240i64)
            .map(|k| (start + k * 15_000, (501.0 + k as f64 * 0.5).to_bits()))
            .collect(),
        hist_samples: Vec::new(),
    });
    // E: 501 fingerprints, all carrying samples.
    fx.extend((1..=501u64).map(|fp| {
        Series {
            fp: 1000 + fp,
            metric: "charge_ef".to_string(),
            labels: lbl(&[("status", ["200", "404", "500", "503"][(fp % 4) as usize])]),
            samples: (0..=240i64)
                .map(|k| (start + k * 15_000, (fp as f64 + k as f64 * 0.5).to_bits()))
                .collect(),
            hist_samples: Vec::new(),
        }
    }));

    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_charge_def");
    let harness = harness(&db, &fx).await;
    let params = corpus_a_params(end_ms);

    let case_d = ChargeCase {
        query: "max by (status) (charge_d)".to_string(),
        params: params.clone(),
    };
    let charge_d = measured_charge(&harness, &db, &case_d).await;
    eprintln!("[549] corpus D, max -> charge {charge_d}");
    assert_pair(&harness, &db, &case_d, charge_d, "corpus D / max").await;

    let case_e = ChargeCase {
        query: "max by (status) (charge_ef)".to_string(),
        params: params.clone(),
    };
    let charge_e = measured_charge(&harness, &db, &case_e).await;
    eprintln!("[549] corpus E, max -> charge {charge_e}");
    assert_pair(&harness, &db, &case_e, charge_e, "corpus E / max").await;

    assert_eq!(
        charge_d, 241,
        "corpus D: the 500 series without samples charge nothing"
    );
    assert_eq!(
        charge_e, 964,
        "corpus E: the runs of one statement over the 501 fingerprints"
    );
    harness.finish().await;
}

/// Criterion 10, across TWO statements: **a completed earlier statement's
/// charge answers before a later statement's failure.**
///
/// The query sends two statements. The second is made to fail by a
/// rows-read ceiling it alone breaches; the first drains and charges.
///
/// ```text
///   max_samples = the first statement's charge        -> the rows error (158)
///   max_samples = that charge - 1                     -> the BUDGET error
/// ```
///
/// The ceiling is on rows read, not memory (issue #624, part 3d): on 26.8
/// the two statements' memory peaks overlap at every thread count, while
/// the light statement reads 4,096 rows and the heavy one 100,400 at every
/// `max_threads` from 1 to 16.
///
/// # What this does NOT prove, and where that is proved instead
///
/// It does not require the charge to be taken PER ROW AS ROWS ARRIVE.
/// Measured in review round 1: moving `charge_one` out of the drain loop
/// and charging the drained length after each statement finishes leaves
/// this test green, because a statement that COMPLETED is charged the
/// same either way. Two statements cannot separate them.
///
/// The per-row property is separated by exactly one input — a single
/// statement's stream that yields rows and then fails — and is asserted
/// by `metrics::dispatch::tests`:
///
/// ```text
///   the_budget_refuses_mid_statement_before_a_later_row_fails
///   a_cap_equal_to_the_rows_admits_them_and_the_streams_error_surfaces
///   a_failed_row_is_not_charged
/// ```
///
/// Both belong: those three pin the ordering inside one drain loop; this
/// one pins that the budget is ONE object spanning the statement set,
/// against a real server, which a stand-in stream cannot show.
///
/// # The grid-cap pair is a DECISION not to test, with its reason
///
/// Criterion 10's other pair asks what answers first when a request
/// breaches both the range-grid point cap and the sample budget. There is
/// no test for it here, and that is a decision rather than an
/// impossibility:
///
/// * The point cap is enforced in the HTTP layer, before a
///   `MetricsEngine` is constructed, so on a real request nothing has
///   been charged when it fires. `pulsus-server`'s
///   `query_range_rejects_one_interval_past_the_cap_before_any_pool_check`
///   asserts the `400 bad_data` arrives before even a pool check — which
///   is the production ordering, asserted closer to the client than a
///   read-path test could.
/// * A test CAN be built that makes the budget's answer observable
///   underneath: a live engine with a tiny budget, driven past the cap
///   with the range validation removed. What it would assert is the
///   behaviour of a server that does not exist — with the validation in
///   place the budget is never reached — so it would pin an ordering no
///   request can observe, and it would go green if the cap moved behind
///   the engine, which is the change it ought to catch.
///
/// So: not built, because the pair it would assert cannot arise, and the
/// production ordering is already asserted one layer up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_budget_answers_before_a_later_statements_failure() {
    skip_unless_live!();
    let end_ms = (now_ms() / 60_000) * 60_000;
    let start = end_ms - 3_600_000;
    // The query sends TWO statements, one per node, of four hundred
    // fingerprints each. They are the same width and very different weight:
    //
    //   light   fingerprints   1..=400   ten samples each     4,000 rows
    //   heavy   fingerprints 401..=800   241 samples each    96,400 rows
    //
    // The light node's ten samples are shared across its four hundred series and
    // strictly increasing, so its group's maximum moves at ten
    // consecutive grid points and the statement returns exactly ten runs.
    let mut fx: Vec<Series> = (1..=400u64)
        .map(|fp| Series {
            fp,
            metric: "charge_prec_light".to_string(),
            labels: lbl(&[("status", "200")]),
            samples: (0..10i64)
                .map(|k| (start + k * 15_000, (k as f64).to_bits()))
                .collect(),
            hist_samples: Vec::new(),
        })
        .collect();
    fx.extend((401..=800u64).map(|fp| {
        Series {
            fp,
            metric: "charge_prec_heavy".to_string(),
            labels: lbl(&[("status", "200")]),
            samples: (0..=240i64)
                .map(|k| (start + k * 15_000, (fp as f64 + k as f64 * 0.5).to_bits()))
                .collect(),
            hist_samples: Vec::new(),
        }
    }));
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_precedence");
    let harness = harness(&db, &fx).await;
    let params = corpus_a_params(end_ms);
    let query = "max by (status) (charge_prec_light) + max by (status) (charge_prec_heavy)";
    let expr = parse(query).expect("parse");

    // The first statement's own run count, measured directly: the query
    // still sends the heavy second statement, so it cannot be read off a
    // served/refused boundary.
    let first_chunk: Vec<FpLiteral> = (1..=400u128)
        .map(|v| Fingerprint::from_raw(v).sql_literal())
        .collect();
    let sql = grouped::grouped_fetch(
        &no_tenant(),
        "metric_samples",
        "metric_hist_samples",
        &first_chunk,
        &vec![0u32; 400],
        Grid {
            start_ms: params.start_ms,
            step_ms: params.step_ms,
            points: 241,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            later_ms: Some(0),
        },
        params.start_ms - DEFAULT_LOOKBACK_MS,
        params.end_ms,
        GroupedOp::Max,
        &ScalarSteps::NONE,
        grouped::RunShape::PerPoint,
    );
    let first_charge = harness
        .count(&format!("SELECT toUInt64(count()) AS n FROM (\n{sql}\n)"))
        .await;
    assert!(
        first_charge > 1,
        "the first statement must return more than one run, or there is no cap below it to read"
    );

    // A ceiling the light statement clears and the heavy one does not.
    // **The sweep RUNS** (review round 1): it was a comment, and a table
    // nobody executes is a claim about a tree nobody checked. Each of the
    // two statements is executed alone and fully drained at each ceiling,
    // and the window the test depends on is asserted rather than
    // described.
    //
    // ```text
    //   rows read   light (4,096 read)     heavy (100,400 read)
    //     3,000     refused                refused
    //    50,000     ran                    refused      <- the test runs here
    //   200,000     ran                    ran
    // ```
    //
    // Rows, not memory (issue #624, part 3d): the memory ceiling this
    // used, 10 MiB, sat between the two statements' peaks on 26.3, and on
    // 26.8 the peaks overlap (both 12.2 MB at one thread).
    let heavy_chunk: Vec<FpLiteral> = (401..=800u128)
        .map(|v| Fingerprint::from_raw(v).sql_literal())
        .collect();
    let heavy_sql = grouped::grouped_fetch(
        &no_tenant(),
        "metric_samples",
        "metric_hist_samples",
        &heavy_chunk,
        &vec![0u32; 400],
        Grid {
            start_ms: params.start_ms,
            step_ms: params.step_ms,
            points: 241,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            later_ms: Some(0),
        },
        params.start_ms - DEFAULT_LOOKBACK_MS,
        params.end_ms,
        GroupedOp::Max,
        &ScalarSteps::NONE,
        grouped::RunShape::PerPoint,
    );
    const ROWS: u64 = 50_000;
    for (rows, light_ok, heavy_ok) in [
        (3_000u64, false, false),
        (ROWS, true, false),
        (200_000, true, true),
    ] {
        for (which, stmt, want_ok) in [("light", &sql, light_ok), ("heavy", &heavy_sql, heavy_ok)] {
            let got = harness.drains_under_rows(stmt, rows).await;
            assert_eq!(
                got,
                want_ok,
                "at a {rows}-row ceiling the {which} statement must {}",
                if want_ok { "drain" } else { "be refused" }
            );
        }
    }
    // The engine sends no rows-read limit, so it connects as a user whose
    // settings carry one. The user is dropped only here, before it is
    // created: a run leaves it behind and the next run's drop clears it.
    let user = format!("{db}_rows");
    for stmt in [
        format!("DROP USER IF EXISTS {user}"),
        format!(
            "CREATE USER {user} IDENTIFIED WITH no_password SETTINGS max_rows_to_read = {ROWS}, read_overflow_mode = 'throw'"
        ),
        format!("GRANT SELECT ON {db}.* TO {user}"),
    ] {
        harness
            .admin
            .execute(
                &stmt,
                &QuerySettings::new(),
                pulsus_clickhouse::Idempotency::Idempotent,
            )
            .await
            .expect("the row-ceiling user");
    }
    let run = |cap: u64| {
        let db = db.clone();
        let expr = expr.clone();
        let resolver = Arc::clone(&harness.cache);
        let params = params.clone();
        async move {
            let engine = MetricsEngine::new(
                ChClient::new(ChConnConfig {
                    user: format!("{db}_rows"),
                    ..test_config(&db)
                })
                .await
                .expect("connect"),
                resolver,
                MetricsConfig {
                    max_samples: cap,
                    ..engine_config(&db)
                },
            );
            engine
                .query(&no_tenant(), &expr, &params)
                .await
                .err()
                .map(|e| format!("{e:?}"))
        }
    };

    // The ceiling bites: with the budget effectively unbounded, the only
    // refusal available is the heavy statement's rows-read ceiling.
    let unbounded = run(50_000_000).await.expect("the heavy statement fails");
    assert!(
        unbounded.contains("code: 158"),
        "the row ceiling must be the thing that refuses, got {unbounded}"
    );

    let at_charge = run(first_charge).await.expect("the heavy statement fails");
    assert!(
        at_charge.contains("code: 158"),
        "at a cap equal to the first statement's charge the rows refusal surfaces, got \
         {at_charge}"
    );
    let below = run(first_charge - 1).await.expect("refused");
    assert!(
        below.contains("MetricSamples"),
        "one below, the BUDGET answers first — which also shows the FIRST statement drained \
         and charged rather than breaching the ceiling itself; got {below}"
    );
    eprintln!(
        "[549] precedence: the first statement charges {first_charge}; at {first_charge} the \
         rows error surfaces, at {} the budget error does",
        first_charge - 1
    );
    harness.finish().await;
}

/// **Issue #498 criterion 5: the grouped statement's `fps` array types as
/// `Array(UInt128)` and assigns the right group id at the boundary.**
///
/// The grouped instant read hands ClickHouse two parallel arrays and lets
/// `transform(fingerprint, fps, gids, …)` map each stored fingerprint to
/// its group. That is the one place where a wrong literal **mis-assigns a
/// group** rather than merely losing rows: a bare decimal above `2^64` is
/// read as `Float64`, two neighbouring fingerprints round onto one value,
/// and their samples are aggregated under whichever group won the
/// rounding.
///
/// So this asserts the array's type and the mapping, at `2^64+1` and
/// `2^64+2` — the pair that differs by one and rounds onto the same
/// `Float64`.
#[tokio::test]
async fn the_grouped_fps_array_types_as_uint128_and_maps_each_boundary_value() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_fp128");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    drop_database(&bootstrap, &db).await;
    init_db(&bootstrap, &db).await;
    let client = ChClient::new(test_config(&db))
        .await
        .expect("connect to db");

    // The two values a bare literal cannot separate.
    const LOW_BOUNDARY: u128 = 18_446_744_073_709_551_617;
    const NEXT_BOUNDARY: u128 = 18_446_744_073_709_551_618;

    client
        .execute(
            &format!(
                "CREATE TABLE fp128_transform (fingerprint UInt128) ENGINE = MergeTree \
                 ORDER BY fingerprint AS SELECT arrayJoin([toUInt128('{LOW_BOUNDARY}'), \
                 toUInt128('{NEXT_BOUNDARY}')]) AS fingerprint"
            ),
            &QuerySettings::new(),
            pulsus_clickhouse::Idempotency::Idempotent,
        )
        .await
        .expect("create the two-row fixture");

    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct TypeRow {
        #[serde(rename = "t")]
        type_name: String,
    }
    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct GidRow {
        fingerprint: u128,
        gid: u32,
    }

    // **The array text comes from the production renderer, not from this
    // file.** `grouped::grouped_fetch` builds its `fps` array by
    // calling `sample::render_fingerprint_array` (issue #399), so that
    // is what is executed here. A test that writes out the SQL it expects cannot
    // notice the renderer changing — with the elements hard-coded, making
    // `FpLiteral` emit a bare decimal left this test green.
    let rendered = sample::render_fingerprint_array(&[
        Fingerprint::from_raw(LOW_BOUNDARY).sql_literal(),
        Fingerprint::from_raw(NEXT_BOUNDARY).sql_literal(),
    ]);

    // It types as `Array(UInt128)`: the renderer's own `CAST`.
    let sql = format!("WITH {rendered} AS fps SELECT toTypeName(fps) AS t");
    let mut stream = client
        .query_stream::<TypeRow>(&sql, &QuerySettings::new())
        .await
        .expect("type query");
    let ty = stream
        .next()
        .await
        .expect("one row")
        .expect("decode")
        .type_name;
    drop(stream);
    assert_eq!(
        ty, "Array(UInt128)",
        "the rendered `fps` array does not type as Array(UInt128): {ty}\n  rendered: {rendered}"
    );

    // And `transform` maps each of the two to its own group id, over the
    // same rendered array.
    let sql = format!(
        "WITH {rendered} AS fps, \
         CAST([101, 102], 'Array(UInt32)') AS gids \
         SELECT fingerprint, transform(fingerprint, fps, gids, CAST(0, 'UInt32')) AS gid \
         FROM fp128_transform WHERE fingerprint IN (fps) ORDER BY fingerprint"
    );
    let mut stream = client
        .query_stream::<GidRow>(&sql, &QuerySettings::new())
        .await
        .expect("transform query");
    let mut got: Vec<(u128, u32)> = Vec::new();
    while let Some(row) = stream.next().await {
        let row = row.expect("decode");
        got.push((row.fingerprint, row.gid));
    }
    drop(stream);
    assert_eq!(
        got,
        vec![(LOW_BOUNDARY, 101), (NEXT_BOUNDARY, 102)],
        "the group ids at the 2^64 boundary are not the ones `fps`/`gids` name\n  \
         rendered: {rendered}"
    );

    // The whole grouped statement carries the same array, so the check
    // above is about the statement production sends rather than about a
    // fragment assembled here.
    let grid = Grid {
        start_ms: 1_782_907_200_000,
        step_ms: 15_000,
        points: 2,
        lookback_ms: DEFAULT_LOOKBACK_MS,
        later_ms: Some(0),
    };
    let statement = grouped::grouped_fetch(
        &no_tenant(),
        "metric_samples",
        "metric_hist_samples",
        &[
            Fingerprint::from_raw(LOW_BOUNDARY).sql_literal(),
            Fingerprint::from_raw(NEXT_BOUNDARY).sql_literal(),
        ],
        &[101, 102],
        grid,
        1_782_907_200_000,
        1_782_907_230_000,
        GroupedOp::Max,
        &ScalarSteps::NONE,
        grouped::RunShape::of(
            grid,
            1_782_907_200_000,
            1_782_907_230_000,
            RunForm::PerPoint,
        ),
    );
    assert!(
        statement.contains(&format!("{rendered} AS fps")),
        "the grouped statement does not carry the rendered array:\n{statement}"
    );

    drop_database(&bootstrap, &db).await;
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

// ------------------------------------------------ issue #579 part 3

/// T6: the group key a shape-A statement computes from a series' stored
/// label JSON is the evaluator's `group_key_of` over the same label set,
/// for present, absent and empty-valued labels under `by (a)`,
/// `by (a, b)`, `without (a)` and no grouping.
#[tokio::test]
async fn the_group_key_rule_matches_the_evaluator() {
    skip_unless_live!();
    use pulsus_promql::{Grouping, Labels, group_key_of};

    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct KeyRow {
        gkey: Vec<(String, String)>,
    }

    let client = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    let sets: [&[(&str, &str)]; 8] = [
        &[("a", "x"), ("b", "y"), ("c", "z")],
        &[("a", "x")],
        &[("b", "y")],
        &[],
        &[("a", ""), ("b", "y")],
        &[("a", "x"), ("b", "")],
        &[("a", ""), ("b", "")],
        &[("aa", "x"), ("b", "y"), ("ba", "w")],
    ];
    let groupings = [
        None,
        Some(Grouping {
            without: false,
            labels: vec!["a".to_string()],
        }),
        Some(Grouping {
            without: false,
            labels: vec!["a".to_string(), "b".to_string()],
        }),
        Some(Grouping {
            without: true,
            labels: vec!["a".to_string()],
        }),
    ];
    for set in sets {
        // The writer's canonical form: a flat object, keys sorted.
        let map: BTreeMap<&str, &str> = set.iter().copied().collect();
        let json = serde_json::to_string(&map).expect("labels json");
        let labels = Labels::new(set.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        for grouping in &groupings {
            let sql = format!(
                "SELECT {} AS gkey FROM (SELECT '{json}' AS l)",
                grouped::group_key_expression(grouping.as_ref())
            );
            let mut stream = client
                .query_stream::<KeyRow>(&sql, &QuerySettings::new())
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let got = stream.next().await.expect("one row").expect("decode").gkey;
            drop(stream);
            let (want, name) = group_key_of(&labels, Some("m"), grouping.as_ref());
            assert_eq!(name, None, "{json} {grouping:?}");
            assert_eq!(got, *want.0, "{json} {grouping:?}: {sql}");
        }
    }
}

// Part 1's group stages, each the fold the evaluator's accumulation is
// written as, kept here as the text the new stages must equal.
const SUM_FOLD: &str = r#"(arrayFold((acc, x) -> (acc.1 + x, if(isInfinite(acc.1 + x), 0., if(abs(acc.1) >= abs(x), acc.2 + ((acc.1 - (acc.1 + x)) + x), acc.2 + ((x - (acc.1 + x)) + acc.1)))), vs, CAST((0., 0.), 'Tuple(Float64, Float64)')) AS k).1 + k.2"#;
const AVG_FOLD: &str = r#"if((arrayFold((acc, x) -> if(acc.1 = 0., (1., x, 0., toUInt8(0), 0.), if(acc.4 = 1, ((acc.1 + 1.), acc.2, if(isInfinite((((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5) + (x / (acc.1 + 1.)))), 0., if(abs(((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5)) >= abs((x / (acc.1 + 1.))), ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.3) + ((((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5) - (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5) + (x / (acc.1 + 1.)))) + (x / (acc.1 + 1.))), ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.3) + (((x / (acc.1 + 1.)) - (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5) + (x / (acc.1 + 1.)))) + ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5)))), toUInt8(1), (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * acc.5) + (x / (acc.1 + 1.)))), if(NOT isInfinite((acc.2 + x)), ((acc.1 + 1.), (acc.2 + x), if(isInfinite((acc.2 + x)), 0., if(abs(acc.2) >= abs(x), acc.3 + ((acc.2 - (acc.2 + x)) + x), acc.3 + ((x - (acc.2 + x)) + acc.2))), toUInt8(0), 0.), ((acc.1 + 1.), acc.2, if(isInfinite((((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.))) + (x / (acc.1 + 1.)))), 0., if(abs(((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.)))) >= abs((x / (acc.1 + 1.))), ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.3 / ((acc.1 + 1.) - 1.))) + ((((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.))) - (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.))) + (x / (acc.1 + 1.)))) + (x / (acc.1 + 1.))), ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.3 / ((acc.1 + 1.) - 1.))) + (((x / (acc.1 + 1.)) - (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.))) + (x / (acc.1 + 1.)))) + ((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.)))))), toUInt8(1), (((((acc.1 + 1.) - 1.) / (acc.1 + 1.)) * (acc.2 / ((acc.1 + 1.) - 1.))) + (x / (acc.1 + 1.))))))), vs, CAST((0., 0., 0., 0, 0.), 'Tuple(Float64, Float64, Float64, UInt8, Float64)')) AS st).4 = 1, st.5 + st.3, st.2 / st.1 + st.3 / st.1)"#;
const MIN_FOLD: &str = r#"arrayFold((acc, x) -> if(acc > x OR isNaN(acc), x, acc), vs, nan)"#;
const MAX_FOLD: &str = r#"arrayFold((acc, x) -> if(acc < x OR isNaN(acc), x, acc), vs, nan)"#;
/// T9's generator (part 3's plan, section 5): `lists` arrays of 1 to 300
/// values — infinities, NaN one value in `nan_in`, `-0.`, `±1e308` and
/// magnitudes from 1e-20 to 1e20.
fn fold_generator(nan_in: u32, lists: u32) -> String {
    format!(
        "SELECT arrayMap(i -> multiIf(\
             cityHash64(number, i, 1) % 1000 = 0, inf, \
             cityHash64(number, i, 1) % 1000 = 1, -inf, \
             cityHash64(number, i, 1) % {nan_in} = 2, nan, \
             cityHash64(number, i, 1) % 50 = 3, -0., \
             cityHash64(number, i, 1) % 7 = 4, 1e308 * (toFloat64(cityHash64(number, i, 2) % 3) - 1.), \
             (toFloat64(cityHash64(number, i, 3) % 2000001) - 1000000.) \
               * exp10(toFloat64(cityHash64(number, i, 4) % 41) - 20.)), \
           range(1 + number % 300)) AS vs \
         FROM numbers({lists})"
    )
}

/// T9: each group stage of a shape-A statement, as
/// `grouped::range_agg_expression` renders it, answers what part 1's
/// fold answered over 100,000 generated arrays, bit for bit; a NaN answer
/// equals a NaN answer of either sign. First, the stages are the
/// element-wise forms rather than the folds.
#[tokio::test]
async fn group_stages_equal_their_folds() {
    skip_unless_live!();
    use pulsus_read::metrics::grouped::RangeAggOp;

    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct FoldRow {
        arrays: u64,
        value_diffs: u64,
        nan_answers: u64,
        inf_answers: u64,
        finite_answers: u64,
    }

    for op in [
        RangeAggOp::Sum,
        RangeAggOp::Avg,
        RangeAggOp::Min,
        RangeAggOp::Max,
    ] {
        let stage = grouped::range_agg_expression(op);
        assert!(stage.ends_with(" AS agg"), "{op:?}: {stage}");
        assert!(
            !stage.contains("arrayFold((acc, x) -> (acc.1 + x")
                && !stage.contains("arrayFold((acc, x) -> if(acc > x")
                && !stage.contains("arrayFold((acc, x) -> if(acc < x"),
            "{op:?}: the stage is still a per-element fold: {stage}"
        );
        if matches!(op, RangeAggOp::Sum | RangeAggOp::Avg) {
            assert!(stage.contains("arrayCumSum("), "{op:?}: {stage}");
        }
    }

    let client = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    for (op, fold, nan_in) in [
        (RangeAggOp::Sum, SUM_FOLD, 4_000),
        (RangeAggOp::Avg, AVG_FOLD, 400),
        (RangeAggOp::Min, MIN_FOLD, 400),
        (RangeAggOp::Max, MAX_FOLD, 400),
    ] {
        let sql = format!(
            "SELECT count() AS arrays, \
                    countIf(reinterpretAsUInt64(a) != reinterpretAsUInt64(agg) \
                            AND NOT (isNaN(a) AND isNaN(agg))) AS value_diffs, \
                    countIf(isNaN(a)) AS nan_answers, countIf(isInfinite(a)) AS inf_answers, \
                    countIf(isFinite(a)) AS finite_answers \
             FROM (SELECT vs, {fold} AS a, {} FROM ({}))",
            grouped::range_agg_expression(op),
            fold_generator(nan_in, 100_000)
        );
        let mut stream = client
            .query_stream::<FoldRow>(&sql, &QuerySettings::new())
            .await
            .unwrap_or_else(|e| panic!("{op:?}: {e}"));
        let row = stream.next().await.expect("one row").expect("decode");
        drop(stream);
        eprintln!("{op:?}: {row:?}");
        assert_eq!(row.arrays, 100_000, "{op:?}");
        assert_eq!(row.value_diffs, 0, "{op:?}: {row:?}");
    }
}

/// **T-P6a-4**: the group stages of `stddev`, `stdvar` and `quantile`, as
/// `grouped::range_agg_expression` renders them, answer what the evaluator's
/// own `aggregate` answers over the same members in the same order: 20,000
/// lists of T9's generator for each, those of an odd length brought to
/// ordinary sizes, bit for bit; a NaN answer equals a NaN answer of either
/// sign.
#[tokio::test]
async fn t_p6a_4_a_stage_answers_the_evaluators_aggregate() {
    skip_unless_live!();
    use pulsus_promql::eval::aggregation::{AggPos, aggregate};
    use pulsus_promql::{AggOp, Annotations, InstantSample, Labels};
    use pulsus_read::metrics::grouped::Phi;

    #[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
    struct Folded {
        vs: Vec<f64>,
        agg: f64,
    }

    let client = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    let mut cases = vec![
        (AggOp::Stddev, None, RangeAggOp::Stddev),
        (AggOp::Stdvar, None, RangeAggOp::Stdvar),
    ];
    for number in [0., 0.01, 0.1, 0.5, 2. / 3., 0.9, 0.95, 0.99, 1.] {
        let phi = Phi::of(number).expect("a number from 0 to 1");
        cases.push((AggOp::Quantile, Some(number), RangeAggOp::Quantile(phi)));
    }
    let mut failures = Vec::new();
    let mut seen = [0; 4];
    for (op, param, stage) in cases {
        let sql = format!(
            "SELECT vs, agg FROM (SELECT vs, {} FROM ( \
                SELECT if(length(vs) % 2 = 0, vs, \
                          arrayMap(x -> if(isFinite(x), sign(x) * log(1. + abs(x)), 1.), vs)) AS vs \
                FROM ({})))",
            grouped::range_agg_expression(stage),
            fold_generator(400, 20_000)
        );
        let mut stream = client
            .query_stream::<Folded>(&sql, &QuerySettings::new())
            .await
            .unwrap_or_else(|error| panic!("{stage:?}: {error}"));
        // Lists, then finite, infinite, NaN and negative zero answers.
        let (mut lists, mut kinds, mut differ) = (0, [0; 4], 0);
        let at = AggPos {
            expr_pos: 0,
            param_pos: 0,
            self_pos: 0,
        };
        while let Some(row) = stream.next().await {
            let row = row.expect("decode");
            let members: Vec<InstantSample> = row
                .vs
                .iter()
                .map(|value| InstantSample {
                    labels: Labels::default(),
                    metric_name: None,
                    drop_name: false,
                    t_ms: 0,
                    v: *value,
                    h: None,
                })
                .collect();
            let mut notes = Annotations::new();
            let answer = aggregate(op, &members, None, param, at, &mut notes).expect("aggregates");
            let want = answer[0].v;
            lists += 1;
            kinds[0] += usize::from(want.is_finite());
            kinds[1] += usize::from(want.is_infinite());
            kinds[2] += usize::from(want.is_nan());
            kinds[3] += usize::from(want.to_bits() == (-0.0f64).to_bits());
            let same = want.to_bits() == row.agg.to_bits() || (want.is_nan() && row.agg.is_nan());
            differ += usize::from(!same);
        }
        eprintln!("T-P6a-4 {stage:?}: {lists} lists, {kinds:?}, {differ} differ");
        if lists != 20_000 || differ > 0 || kinds[0] < 5_000 {
            failures.push(format!(
                "{stage:?}: {lists} lists, {kinds:?}, {differ} differ"
            ));
        }
        for (all, one) in seen.iter_mut().zip(kinds) {
            *all += one;
        }
    }
    if seen.contains(&0) {
        failures.push(format!("a kind of answer is missing: {seen:?}"));
    }
    assert!(failures.is_empty(), "T-P6a-4:\n{}", failures.join("\n"));
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

// ---------------------------------------------------------------- P4r

/// A `max` or `min` run row as the statement returns it.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct P4rFlagged {
    gid: u32,
    gi_start: u32,
    gi_end: u32,
    agg: f64,
    flags: u8,
}

/// A `count` or `group` run row as the statement returns it.
#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct P4rCounted {
    gid: u32,
    gi_start: u32,
    gi_end: u32,
    agg: u32,
}

/// One run row as the comparison reads it: `agg` by its bits (a count as
/// its value), `flags` 0 for `count` and `group`, which return none.
#[derive(Debug, Clone, PartialEq)]
struct P4rRun {
    gid: u32,
    gi_start: u32,
    gi_end: u32,
    bits: u64,
    flags: u8,
}

/// P4r's edge fixture (plan-P4r §3.1): 40 series, eight kinds, each in both
/// tenants (`t2`'s floats doubled), read from three hours before `end`:
/// constant stretches; 60 s readings with staleness markers; gaps longer
/// than the lookback; two NaN payloads; runs of `-0.` and `0.`;
/// histograms with histogram staleness markers; float and histogram
/// readings in one series; duplicate timestamps. Each kind is read at
/// readings spaced finer and coarser than the grids, so some readings
/// reach no chart point.
fn p4r_land(db: &str, end: i64) -> Vec<String> {
    let from = end - 3 * 3_600_000;
    let stale = "reinterpretAsFloat64(toUInt64(9218868437227405314))";
    // `s` the series (0..40), `k = s % 8` its kind, `n` the reading.
    let fp = "toUInt128(700000 + s)";
    let mut out = Vec::new();
    for (tenant_index, org) in ["", "t2"].into_iter().enumerate() {
        let factor = tenant_index + 1;
        let floats = format!(
            "INSERT INTO {db}.metric_samples (org_id, fingerprint, unix_milli, value) \
             SELECT '{org}', {fp}, ts, v FROM ( \
               SELECT s, n, s % 8 AS k, \
                 toInt64({from}) + toInt64(n) * if(k = 1, 60000, 15000) + (s % 5) * 1000 AS ts, \
                 multiIf( \
                   k = 0, toFloat64(intDiv(n, 10) * {factor}), \
                   k = 1, if(n % 7 = 3, {stale}, toFloat64(n * {factor})), \
                   k = 2, toFloat64(n % 4 * {factor}), \
                   k = 3, if(intDiv(n, 6) % 3 = 0, reinterpretAsFloat64(toUInt64(9221120237041090561)), \
                          if(intDiv(n, 6) % 3 = 1, reinterpretAsFloat64(toUInt64(9221120237041090562)), toFloat64({factor}))), \
                   k = 4, if(intDiv(n, 5) % 2 = 0, -0., 0.), \
                   k = 6, toFloat64(intDiv(n, 4) * {factor}), \
                   toFloat64((n % 3) * {factor})) AS v \
               FROM (SELECT number AS s FROM numbers(40)) AS a, (SELECT number AS n FROM numbers(720)) AS b \
               WHERE k != 5 AND NOT (k = 2 AND n % 80 >= 40) AND NOT (k = 6 AND n % 2 = 1) \
                 AND ts <= {end})"
        );
        out.push(floats);
        // Kind 7: a second reading at the same timestamp.
        out.push(format!(
            "INSERT INTO {db}.metric_samples (org_id, fingerprint, unix_milli, value) \
             SELECT '{org}', {fp}, toInt64({from}) + toInt64(n) * 15000 + (s % 5) * 1000, toFloat64(n % 3 + 10 * {factor}) \
             FROM (SELECT number AS s FROM numbers(40)) AS a, (SELECT number AS n FROM numbers(720)) AS b \
             WHERE s % 8 = 7 AND n % 9 = 0"
        ));
        // Kinds 5 and 6: histograms, kind 5 with histogram staleness markers.
        out.push(format!(
            "INSERT INTO {db}.metric_hist_samples (org_id, fingerprint, unix_milli, schema, zero_threshold, zero_count, \
                count, sum, pos_span_offsets, pos_span_lengths, pos_bucket_deltas, neg_span_offsets, \
                neg_span_lengths, neg_bucket_deltas, custom_values) \
             SELECT '{org}', {fp}, toInt64({from}) + toInt64(n) * 15000 + (s % 5) * 1000, 0, 0., 0, 4 + n, \
                if(s % 8 = 5 AND n % 11 = 4, {stale}, 5. + toFloat64(n)), [0], [3], [1, 1, -1], [], [], [], [] \
             FROM (SELECT number AS s FROM numbers(40)) AS a, (SELECT number AS n FROM numbers(720)) AS b \
             WHERE (s % 8 = 5 OR (s % 8 = 6 AND n % 2 = 1)) AND toInt64({from}) + toInt64(n) * 15000 <= {end}"
        ));
    }
    out
}

/// **T-P4r-4**: on the edge fixture, for each tenant, grid and op, the
/// per-series statement of 40 one-member groups returns the per-point
/// statement's rows: the same count and order, `gid`, `gi_start`,
/// `gi_end`, `agg` by its bits and, for `max` and `min`, `flags`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn t_p4r_4_one_member_a_group_returns_todays_rows() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_grouped_p4r");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    init_db(&bootstrap, &db).await;
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    let end = (now_ms() / 60_000) * 60_000 - 60_000;
    for sql in p4r_land(&db, end) {
        client
            .execute(&sql, &QuerySettings::new(), Idempotency::NonIdempotent)
            .await
            .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    }
    let fps: Vec<FpLiteral> = (0..40u128)
        .map(|s| Fingerprint::from_raw(700_000 + s).sql_literal())
        .collect();
    let gids: Vec<u32> = (0..40).collect();
    let grid = |start_ms: i64, step_ms: i64, points: u32| Grid {
        start_ms,
        step_ms,
        points,
        lookback_ms: DEFAULT_LOOKBACK_MS,
        later_ms: Some(0),
    };
    let grids = [
        ("1h at 15s", grid(end - 3_600_000, 15_000, 241)),
        (
            "1h at 7s, 3,001 ms off",
            grid(end - 3_600_000 + 3_001, 7_000, 514),
        ),
        ("2h at 60s", grid(end - 7_200_000, 60_000, 121)),
        ("10m at 1s", grid(end - 600_000, 1_000, 601)),
    ];
    let quantile = pulsus_read::metrics::grouped::Phi::of(0.9).expect("a quantile");
    let mut failures = Vec::new();
    let mut compared = 0;
    for (tenant_index, org) in ["", "t2"].into_iter().enumerate() {
        let tenant = if tenant_index == 0 {
            no_tenant()
        } else {
            pulsus_model::Tenant::from_header(Some(&http::HeaderValue::from_static("t2")), false)
                .expect("t2")
        };
        for (gn, one_grid) in &grids {
            let lo = one_grid.start_ms - one_grid.lookback_ms;
            let hi = one_grid.start_ms + (i64::from(one_grid.points) - 1) * one_grid.step_ms;
            for op in [
                GroupedOp::Max,
                GroupedOp::Min,
                GroupedOp::Count,
                GroupedOp::Group,
                GroupedOp::Fold(RangeAggOp::Sum),
                GroupedOp::Fold(RangeAggOp::Avg),
                GroupedOp::Fold(RangeAggOp::Stddev),
                GroupedOp::Fold(RangeAggOp::Stdvar),
                GroupedOp::Fold(RangeAggOp::Quantile(quantile)),
            ] {
                let form = RunForm::of(fps.len(), gids.len());
                let render = |form| {
                    grouped::grouped_fetch(
                        &tenant,
                        "metric_samples",
                        "metric_hist_samples",
                        &fps,
                        &gids,
                        *one_grid,
                        lo,
                        hi,
                        op,
                        &ScalarSteps::NONE,
                        grouped::RunShape::of(*one_grid, lo, hi, form),
                    )
                };
                let (per_series, per_point) = (render(form), render(RunForm::PerPoint));
                if per_series.contains("arrayJoin(range(") {
                    failures.push(format!(
                        "'{org}' {gn} {op:?}: the per-series text copies readings"
                    ));
                    continue;
                }
                // Each statement's rows as it returns them, in its own
                // order: `agg` by its bits, `flags` 0 for `count` and
                // `group`, which return none.
                let mut rows = Vec::new();
                for sql in [&per_series, &per_point] {
                    let got: Vec<P4rRun> = if op.carries_flags() {
                        let mut stream = client
                            .query_stream::<P4rFlagged>(sql, &QuerySettings::new())
                            .await
                            .unwrap_or_else(|e| panic!("{e}\n{sql}"));
                        let mut got = Vec::new();
                        while let Some(row) = stream.next().await {
                            let row = row.expect("a run row");
                            got.push(P4rRun {
                                gid: row.gid,
                                gi_start: row.gi_start,
                                gi_end: row.gi_end,
                                bits: row.agg.to_bits(),
                                flags: row.flags,
                            });
                        }
                        got
                    } else {
                        let mut stream = client
                            .query_stream::<P4rCounted>(sql, &QuerySettings::new())
                            .await
                            .unwrap_or_else(|e| panic!("{e}\n{sql}"));
                        let mut got = Vec::new();
                        while let Some(row) = stream.next().await {
                            let row = row.expect("a run row");
                            got.push(P4rRun {
                                gid: row.gid,
                                gi_start: row.gi_start,
                                gi_end: row.gi_end,
                                bits: u64::from(row.agg),
                                flags: 0,
                            });
                        }
                        got
                    };
                    rows.push(got);
                }
                compared += 1;
                if rows[0] != rows[1] {
                    let first = rows[0].iter().zip(&rows[1]).position(|(a, b)| a != b);
                    failures.push(format!(
                        "'{org}' {gn} {op:?}: {} rows against {}, first difference at {first:?}",
                        rows[0].len(),
                        rows[1].len()
                    ));
                } else if rows[0].is_empty() {
                    failures.push(format!("'{org}' {gn} {op:?}: no rows"));
                }
            }
        }
    }
    drop_database(&bootstrap, &db).await;
    assert_eq!(compared, 72, "T-P4r-4: the comparisons");
    assert!(failures.is_empty(), "T-P4r-4:\n{}", failures.join("\n"));
}
