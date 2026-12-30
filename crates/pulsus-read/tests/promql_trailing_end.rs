//! Issue #983 part 2: a request whose end trails the label cache's last
//! pass, over a selector the cache cannot list, sends no statement 1 when
//! the cache already holds more than 256 of its series in the window's
//! hours: statement 1 would return 257 rows and be thrown away.
//!
//! - L1 `every_answer_is_todays`: points, annotations and charges equal
//!   today's (`tests/golden/promql_trailing_end.tsv`);
//! - L2 `the_spent_lookup_is_not_sent`: the 300-series sum sends one
//!   statement, today's second, byte for byte;
//! - L3 `a_lookup_that_is_used_is_still_sent`: 200 and 10 series keep
//!   statement 1 and the listed read.
//!
//! `T` is the server's hour, less 1 h, read once; every sample lies in
//! `(T − 2 h, T]` and the request is `[T − 75 × 24 min, T]` at 24 min, so
//! step indexes and values are the same on every run, and the end is 1-2 h
//! behind the cache's pass.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   cargo test -p pulsus-read --test promql_trailing_end
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, LabelSet, Tenant};
use pulsus_promql::parser::parse;
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::{MetricLandingRow, MetricPoint, SeriesRef};
use query_log_wait::settle_query_log;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const SCRAPE: i64 = 15_000;
/// The samples per series: every 15 s through two hours.
const N: i64 = 2 * HOUR / SCRAPE;
const STEP: i64 = 24 * MINUTE;

/// Today's answers (plan section 5).
const GOLDEN: &str = include_str!("golden/promql_trailing_end.tsv");

static DB: pulsus_testkit::TestDb = pulsus_testkit::TestDb::new("pulsus_read_it_trailing_end");

/// The queries, by the golden file's names.
const QUERIES: [(&str, &str); 3] = [
    ("w_sum", r#"sum(rate(w{job="x"}[24m]))"#),
    ("w_plain", r#"w{job="x",i=~"1."}"#),
    ("v_sum", r#"sum(rate(v{job="x"}[24m]))"#),
];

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

/// A 24 h cache whose count tolerates 60 s × 3 behind its pass.
fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 24 * HOUR,
        cache_max_series: 200_000,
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
        cache_max_series: 200_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
    }
}

fn tenant() -> Tenant {
    Tenant::from_header(None, false).expect("the empty tenant")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NowRow {
    now_ms: i64,
}

async fn server_now_ms(client: &ChClient) -> i64 {
    let sql = "SELECT toInt64(toUnixTimestamp64Milli(now64(3))) AS now_ms";
    let mut stream = client
        .query_stream::<NowRow>(sql, &QuerySettings::new())
        .await
        .expect("read the server clock");
    stream
        .next()
        .await
        .expect("one row")
        .expect("decode")
        .now_ms
}

/// The time of sample `k`, `k` from 0: every sample lies in `(T − 2 h, T]`.
fn at(end_ms: i64, number: i64) -> i64 {
    end_ms - 2 * HOUR + SCRAPE * (number + 1)
}

/// The fixture: `w{job="x", i}` for 300 `i` and `v{job="x", i}` for 200,
/// sample `k` of series `i` worth `(i + 1) × k`, each registered in every
/// hour it has samples in; and the label cache, refreshed once.
#[derive(Clone)]
struct Corpus {
    db: String,
    end_ms: i64,
    cache: Arc<LabelCache>,
}

/// The corpus as one test reads it, over a client of that test's own. A
/// client's connections are driven by the runtime that opened them, and each
/// test has its own runtime: a client shared by the tests can send on a
/// connection another test opened, and fails when that test ends first.
struct Fixture {
    corpus: Corpus,
    client: ChClient,
}

impl std::ops::Deref for Fixture {
    type Target = Corpus;

    fn deref(&self) -> &Corpus {
        &self.corpus
    }
}

static CORPUS: tokio::sync::Mutex<(Option<Corpus>, usize)> =
    tokio::sync::Mutex::const_new((None, 0));

/// The binary's tests that read [`CORPUS`]; the last drops the database.
const READERS: usize = 3;

async fn fixture() -> Fixture {
    let mut guard = CORPUS.lock().await;
    if guard.0.is_none() {
        guard.0 = Some(build().await);
    }
    let corpus = guard.0.clone().expect("built");
    let client = ChClient::new(test_config(&corpus.db))
        .await
        .expect("connect");
    Fixture { corpus, client }
}

async fn release(fixture: &Fixture) {
    let mut guard = CORPUS.lock().await;
    guard.1 += 1;
    if guard.1 == READERS && guard.0.take().is_some() {
        exec(
            &fixture.client,
            &format!("DROP DATABASE IF EXISTS {}", fixture.db),
        )
        .await;
    }
}

async fn build() -> Corpus {
    let db = DB.name().to_string();
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(&db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let end_ms = now.div_euclid(HOUR) * HOUR - HOUR;
    let org: Arc<str> = Arc::from("");
    let mut rows = Vec::new();
    for (name, n_series) in [("w", 300usize), ("v", 200usize)] {
        let mname: Arc<str> = Arc::from(name);
        for i in 0..n_series {
            let (labels, _) = LabelSet::from_normalized(
                [("job", "x".to_string()), ("i", i.to_string())]
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v)),
            );
            let fingerprint = pulsus_model::series_fingerprint(name, &labels);
            let series = SeriesRef {
                metric_name: mname.clone(),
                fingerprint,
                labels,
            };
            let times: Vec<i64> = (0..N).map(|number| at(end_ms, number)).collect();
            let mut buckets: Vec<i64> = times
                .iter()
                .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
                .collect();
            buckets.dedup();
            for &bucket in &buckets {
                rows.push(MetricLandingRow::series(&org, now, &series, bucket, 0));
            }
            for (number, &time) in times.iter().enumerate() {
                rows.push(MetricLandingRow::float_sample(
                    &org,
                    now,
                    &MetricPoint {
                        metric_name: mname.clone(),
                        fingerprint,
                        unix_milli: time,
                        value: (i as f64 + 1.0) * number as f64,
                    },
                ));
            }
        }
    }
    client
        .insert_block_with(
            "metric_landing",
            &rows,
            &QuerySettings::landing_insert(&format!("{db}_w"), 1_048_576),
        )
        .await
        .expect("the landing insert commits");
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(&db)).await.expect("connect"),
        cache_config(&db),
    ));
    cache.refresh_tenant(&tenant()).await.expect("refresh");
    Corpus { db, end_ms, cache }
}

impl Fixture {
    fn request(&self) -> MetricQueryParams {
        MetricQueryParams {
            start_ms: self.end_ms - 75 * STEP,
            end_ms: self.end_ms,
            step_ms: STEP,
            peer_view: None,
        }
    }

    /// An engine over `cache`, pushed or in process, its statements under
    /// `comment`.
    async fn engine(&self, cache: &Arc<LabelCache>, push: bool, comment: &str) -> MetricsEngine {
        let engine = MetricsEngine::new(
            ChClient::new(test_config(&self.db)).await.expect("connect"),
            Arc::clone(cache),
            engine_config(&self.db),
        )
        .with_query_log_comment(comment);
        if push { engine } else { engine.without_push() }
    }

    /// The statements sent under `comment` that began a query, oldest
    /// first.
    async fn sent(&self, comment: &str) -> Vec<String> {
        settle_query_log(&[&self.client], &format!("log_comment = '{comment}'"), 1).await;
        #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
        struct Logged {
            query: String,
        }
        let sql = format!(
            "SELECT query FROM system.query_log \
             WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
             ORDER BY query_start_time_microseconds"
        );
        let mut stream = self
            .client
            .query_stream::<Logged>(&sql, &QuerySettings::new())
            .await
            .expect("read the query log");
        let mut out = Vec::new();
        while let Some(row) = stream.next().await {
            out.push(row.expect("decode").query);
        }
        out
    }
}

/// A marker of this run for its statements' comments.
fn run_id() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after the epoch")
        .as_micros()
}

/// An answer's lines as the golden file has them: per series in the order
/// returned, each point's step index, bits and value; a point off the grid
/// is a line no golden line matches.
fn lines(tag: &str, result: &QueryResult, start: i64) -> Vec<String> {
    let index = |t: i64| {
        if (t - start).rem_euclid(STEP) == 0 {
            ((t - start) / STEP).to_string()
        } else {
            format!("off the grid: {t}")
        }
    };
    let mut out = Vec::new();
    match result {
        QueryResult::Matrix(matrix) => {
            for series in matrix {
                for (time, value) in &series.points {
                    out.push(format!(
                        "{tag}\t{:?}\t{}\t{:016x}\t{value:?}",
                        series.labels,
                        index(*time),
                        value.to_bits()
                    ));
                }
            }
        }
        other => out.push(format!("{tag}\t{other:?}")),
    }
    out
}

fn golden(tag: &str) -> Vec<String> {
    let head = format!("{tag}\t");
    GOLDEN
        .lines()
        .filter(|l| l.starts_with(&head))
        .map(str::to_string)
        .collect()
}

/// **L1: every answer is today's.** Each query on both engines: points
/// (labels, order, step index, bits), annotations and the charge.
#[tokio::test(flavor = "multi_thread")]
async fn every_answer_is_todays() {
    skip_unless_live!();
    let reader = fixture().await;
    let request = reader.request();
    let run = run_id();
    let mut failures = Vec::new();
    for (name, query) in QUERIES {
        for (route, push) in [("pushed", true), ("inproc", false)] {
            let tag = format!("q={name}\troute={route}");
            let engine = reader
                .engine(
                    &reader.cache,
                    push,
                    &format!("{}_l1_{run}_{name}_{route}", reader.db),
                )
                .await;
            match engine
                .query_with_facts(&tenant(), &parse(query).expect("parse"), &request)
                .await
            {
                Err(err) => failures.push(format!("{tag}: {err:?}")),
                Ok((result, annotations, facts)) => {
                    let mut got = lines(&tag, &result, request.start_ms);
                    got.push(format!(
                        "{tag}\tannotations\t{:?}",
                        annotations.as_strings(query, 10, 10)
                    ));
                    got.push(format!("{tag}\tfacts\tcharged {}", facts.charged_samples));
                    let want = golden(&tag);
                    if got != want {
                        let first = got.iter().zip(&want).position(|(a, b)| a != b);
                        failures.push(format!(
                            "{tag}: {} lines, {} golden; first difference at {first:?}: {:?} / {:?}",
                            got.len(),
                            want.len(),
                            first.and_then(|i| got.get(i)),
                            first.and_then(|i| want.get(i))
                        ));
                    }
                }
            }
        }
    }
    release(&reader).await;
    assert!(failures.is_empty(), "L1:\n{}", failures.join("\n"));
}

/// **L2: the spent lookup is not sent.** The 300-series sum, in process:
/// one statement, no `LIMIT 257`, and it is the second statement today's
/// route sends in the same run for the same request, byte for byte. Today's
/// route is taken by a cache never built, which cannot count.
#[tokio::test(flavor = "multi_thread")]
async fn the_spent_lookup_is_not_sent() {
    skip_unless_live!();
    let reader = fixture().await;
    let request = reader.request();
    let run = run_id();
    let query = parse(QUERIES[0].1).expect("parse");
    let cold = Arc::new(LabelCache::new(
        ChClient::new(test_config(&reader.db))
            .await
            .expect("connect"),
        cache_config(&reader.db),
    ));
    let today_comment = format!("{}_l2_{run}_today", reader.db);
    let today = reader.engine(&cold, false, &today_comment).await;
    today
        .query(&tenant(), &query, &request)
        .await
        .expect("today's route");
    let today = reader.sent(&today_comment).await;
    let comment = format!("{}_l2_{run}", reader.db);
    let engine = reader.engine(&reader.cache, false, &comment).await;
    engine
        .query(&tenant(), &query, &request)
        .await
        .expect("the request");
    let sent = reader.sent(&comment).await;
    release(&reader).await;
    assert_eq!(today.len(), 2, "today's route: {today:#?}");
    assert!(today[0].ends_with("LIMIT 257"), "{}", today[0]);
    assert!(
        !sent.iter().any(|s| s.contains("LIMIT 257")),
        "statement 1 was sent: {sent:#?}"
    );
    assert_eq!(sent, [today[1].clone()], "the statement sent");
}

/// **L3: a lookup that is used is still sent.** The 200-series sum and
/// the 10-series selector, in process: statement 1, then the listed read.
#[tokio::test(flavor = "multi_thread")]
async fn a_lookup_that_is_used_is_still_sent() {
    skip_unless_live!();
    let reader = fixture().await;
    let request = reader.request();
    let run = run_id();
    let mut failures = Vec::new();
    for (name, query) in [QUERIES[2], QUERIES[1]] {
        let comment = format!("{}_l3_{run}_{name}", reader.db);
        let engine = reader.engine(&reader.cache, false, &comment).await;
        if let Err(err) = engine
            .query(&tenant(), &parse(query).expect("parse"), &request)
            .await
        {
            failures.push(format!("{name}: {err:?}"));
            continue;
        }
        let sent = reader.sent(&comment).await;
        if sent.len() != 2
            || !sent[0].ends_with("LIMIT 257")
            || sent[1].contains("metric_series")
            || sent[1].contains("metric_labels")
        {
            failures.push(format!(
                "{name}: {} statements, want statement 1 then the listed read: {:#?}",
                sent.len(),
                sent.iter()
                    .map(|s| s.lines().next().unwrap_or(""))
                    .collect::<Vec<_>>()
            ));
        }
    }
    release(&reader).await;
    assert!(failures.is_empty(), "L3:\n{}", failures.join("\n"));
}
