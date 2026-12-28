//! Issue #913 part 1: a statement matches its labels once.
//!
//! A PromQL statement names its series through statement 1, whose lookup —
//! the stored labels that pass the matchers — is one scalar set that
//! ClickHouse computes once per statement however many times the statement
//! nests statement 1. These tests read each request's statements back out of
//! `system.query_log` and check that the lookup is read once (L1), that a
//! lookup matching nothing answers empty (L3), and that every query shape
//! answers its closed form on the cache route and the SQL route (L2), and
//! that a small metric's statement reads its own label rows, not the granule
//! around them (L4, part 2), and that a read of a few series takes at most
//! one 2,048-row sample granule from each part it selects (L5, part 3).
//!
//! The fixture goes in through `metric_landing`, so the views write every
//! table as in production, under the writers' own series IDs. Every expected
//! answer is the closed form of the fixture's sample rule, never either
//! route's output.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=<port> \
//!   PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!   cargo test -p pulsus-read --test live_promql_series_once
//! ```

#[path = "query_log_wait/mod.rs"]
mod query_log_wait;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, CounterResetHint, LabelSet, NativeHistogram};
use pulsus_promql::parser::parse;
use pulsus_read::{
    LabelCache, LabelCacheConfig, MetricQueryParams, MetricsConfig, MetricsEngine, QueryResult,
};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::{HistogramPoint, MetricLandingRow, MetricPoint, SeriesRef};
use query_log_wait::settle_query_log;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const DAY: i64 = 86_400_000;
const SCRAPE: i64 = 15_000;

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

/// Six hours, wide enough for every query here; the wide metric's
/// registered-only series lie three days back, outside it.
fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 6 * HOUR,
        cache_max_series: 200_000,
        ttl: Duration::from_secs(3_600),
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

fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct NowRow {
    #[serde(rename = "t")]
    now_ms: i64,
}

/// The server's clock, in milliseconds.
async fn server_now_ms(client: &ChClient) -> i64 {
    let sql = "SELECT toInt64(toUnixTimestamp64Milli(now64(3))) AS t";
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

// ------------------------------------------------------------ the fixture

/// One fixture series: its name, labels, tenant, and value rule.
struct Spec {
    name: &'static str,
    labels: Vec<(String, String)>,
    org: &'static str,
    /// The value of sample `n`; `None` for a histogram series.
    value: Option<f64>,
    /// Sampled over `(T − 3 h, T]`, or registered only, three days back.
    sampled: bool,
}

fn pairs(given: &[(&str, String)]) -> Vec<(String, String)> {
    given
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// The design's section 6 series.
fn specs() -> Vec<Spec> {
    let mut out = Vec::new();
    for nth in 0..12u64 {
        let labels = pairs(&[
            ("job", "api".to_string()),
            ("k", format!("v{}", nth % 3)),
            ("i", nth.to_string()),
        ]);
        out.push(Spec {
            name: "f913_total",
            labels: labels.clone(),
            org: "",
            value: Some((nth + 1) as f64),
            sampled: true,
        });
        out.push(Spec {
            name: "f913_total",
            labels,
            org: "t2",
            value: Some(100.0),
            sampled: true,
        });
    }
    for nth in 0..6u64 {
        out.push(Spec {
            name: "f913b_total",
            labels: pairs(&[
                ("job", "api".to_string()),
                ("k", format!("v{}", nth % 3)),
                ("i", nth.to_string()),
            ]),
            org: "",
            value: Some(2.0),
            sampled: true,
        });
    }
    for nth in 0..2u64 {
        out.push(Spec {
            name: "f913_hist",
            labels: pairs(&[("job", "api".to_string()), ("i", nth.to_string())]),
            org: "",
            value: None,
            sampled: true,
        });
    }
    for nth in 0..60_004u64 {
        out.push(Spec {
            name: "f913_wide_total",
            labels: pairs(&[
                ("job", "api".to_string()),
                ("k", format!("v{}", nth % 2)),
                ("i", nth.to_string()),
            ]),
            org: "",
            value: Some((nth + 1) as f64),
            sampled: nth < 4,
        });
    }
    out
}

/// The design's section 6 fixture in a fresh database `db`; returns the
/// bootstrap client, a client over `db`, and `T`.
async fn fixture(db: &str) -> (ChClient, ChClient, i64) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let end_ms = now.div_euclid(MINUTE) * MINUTE - 2 * MINUTE;
    // Samples at `T − 3 h + 15 s · (n + 1)`, `n` from 0, up to `T`.
    let times: Vec<i64> = (0..3 * HOUR / SCRAPE)
        .map(|n| end_ms - 3 * HOUR + SCRAPE * (n + 1))
        .collect();
    let mut buckets: Vec<i64> = times
        .iter()
        .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
        .collect();
    buckets.dedup();
    let old_bucket = (end_ms - 3 * DAY).div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;

    let mut rows: Vec<MetricLandingRow> = Vec::new();
    for spec in specs() {
        let org: Arc<str> = Arc::from(spec.org);
        let (labels, _) = LabelSet::from_normalized(spec.labels.iter().cloned());
        let fingerprint = pulsus_model::series_fingerprint(spec.name, &labels);
        let name: Arc<str> = Arc::from(spec.name);
        let series = SeriesRef {
            metric_name: name.clone(),
            fingerprint,
            labels,
        };
        let value_type = u8::from(spec.value.is_none());
        if !spec.sampled {
            rows.push(MetricLandingRow::series(
                &org, now, &series, old_bucket, value_type,
            ));
            continue;
        }
        for &b in &buckets {
            rows.push(MetricLandingRow::series(&org, now, &series, b, value_type));
        }
        for (minute, &at) in times.iter().enumerate() {
            rows.push(match spec.value {
                Some(per) => MetricLandingRow::float_sample(
                    &org,
                    now,
                    &MetricPoint {
                        metric_name: name.clone(),
                        fingerprint,
                        unix_milli: at,
                        value: per * minute as f64,
                    },
                ),
                None => {
                    let i: u64 = spec.labels[1].1.parse().expect("i");
                    MetricLandingRow::hist_sample(
                        &org,
                        now,
                        &HistogramPoint {
                            metric_name: name.clone(),
                            fingerprint,
                            unix_milli: at,
                            histogram: NativeHistogram {
                                counter_reset_hint: CounterResetHint::Unknown,
                                schema: 0,
                                zero_threshold: 0.0,
                                zero_count: 0,
                                count: 10 + i,
                                sum: 0.0,
                                positive_spans: vec![],
                                negative_spans: vec![],
                                positive_buckets: vec![],
                                negative_buckets: vec![],
                                custom_values: vec![],
                            },
                        },
                    )
                }
            });
        }
    }
    for (nth_block, block) in rows.chunks(50_000).enumerate() {
        client
            .insert_block_with(
                "metric_landing",
                block,
                &QuerySettings::landing_insert(&format!("{db}_{nth_block}"), 1_048_576),
            )
            .await
            .expect("the landing insert commits");
    }
    (bootstrap, client, end_ms)
}

/// An engine over a label cache never swept (every selector takes the SQL
/// route), or over one swept once.
async fn engine(db: &str, warm: bool, comment: Option<&str>) -> MetricsEngine {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    if warm {
        cache.refresh().await.expect("refresh");
        assert!(cache.is_warm());
    }
    let mut engine = MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache,
        engine_config(db),
    );
    if let Some(c) = comment {
        engine = engine.with_query_log_comment(c);
    }
    engine
}

fn range(end_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: end_ms - HOUR,
        end_ms,
        step_ms: MINUTE,
        peer_view: None,
    }
}

fn instant(at_ms: i64) -> MetricQueryParams {
    MetricQueryParams {
        start_ms: at_ms,
        end_ms: at_ms,
        step_ms: 0,
        peer_view: None,
    }
}

async fn ask(engine: &MetricsEngine, query: &str, params: &MetricQueryParams) -> QueryResult {
    let expr = parse(query).expect("parse");
    let (result, _, _) = engine
        .query_explained(&no_tenant(), &expr, params)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e:?}"));
    result
}

/// Labels sorted, as a key.
fn key(labels: &[(String, String)]) -> Vec<(String, String)> {
    let mut sorted = labels.to_vec();
    sorted.sort();
    sorted
}

/// Labels, sorted.
type Labels = Vec<(String, String)>;
/// One expected series: its labels and its value at every step.
type Want<'a> = (&'a [(&'a str, &'a str)], f64);

/// Every series of `outcome` with its points, `(0, v)` for an instant vector.
fn series_of(outcome: &QueryResult) -> Vec<(Labels, Vec<(i64, f64)>)> {
    let mut out: Vec<_> = match outcome {
        QueryResult::Vector(v) => v
            .iter()
            .map(|s| (key(&s.labels), vec![(0, s.value)]))
            .collect(),
        QueryResult::Matrix(m) => m
            .iter()
            .map(|s| (key(&s.labels), s.points.clone()))
            .collect(),
        QueryResult::Scalar(f) => vec![(Vec::new(), vec![(0, *f)])],
        other => panic!("unexpected result shape: {other:?}"),
    };
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// `outcome` answers exactly `want` — each series by its labels, at every step of
/// `params`, each value within 1e-12 relative.
fn assert_answer(what: &str, outcome: &QueryResult, params: &MetricQueryParams, want: &[Want<'_>]) {
    let got = series_of(outcome);
    let mut want: Vec<(Labels, f64)> = want
        .iter()
        .map(|(labels, value)| {
            (
                key(&labels
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<Vec<_>>()),
                *value,
            )
        })
        .collect();
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got.iter().map(|(l, _)| l.clone()).collect::<Vec<_>>(),
        want.iter().map(|(l, _)| l.clone()).collect::<Vec<_>>(),
        "{what}: the series"
    );
    let steps = if params.step_ms == 0 {
        1
    } else {
        ((params.end_ms - params.start_ms) / params.step_ms + 1) as usize
    };
    for ((labels, points), (_, expected)) in got.iter().zip(&want) {
        assert_eq!(points.len(), steps, "{what} {labels:?}: every step");
        for (at, x) in points {
            assert!(
                (x - expected).abs() <= 1e-12 * expected.abs(),
                "{what} {labels:?} at {at}: {x} where {expected}"
            );
        }
    }
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct Logged {
    query: String,
    read_rows: u64,
}

/// The finished statements sent under `comment`, oldest first.
async fn logged(admin: &ChClient, comment: &str) -> Vec<Logged> {
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let sql = format!(
        "SELECT query, toUInt64(read_rows) AS read_rows FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = admin
        .query_stream::<Logged>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode"));
    }
    out
}

fn comment(db: &str, what: &str) -> String {
    format!("{db}_{what}_{}", std::process::id())
}

/// **L1.** Statement 1's lookup is read once per statement, however many
/// times the statement nests it. `R` is what one read of the wide metric's
/// `k="v0"` lookup costs; shape A today nests statement 1 three times, the
/// paired read twice.
#[tokio::test]
async fn a_statement_reads_its_labels_once() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_series_once_l1");
    let (bootstrap, client, end_ms) = fixture(db).await;

    let r_comment = comment(db, "r");
    client
        .execute(
            "SELECT count() FROM metric_labels WHERE org_id = '' \
             AND metric_name = 'f913_wide_total' AND JSONExtractString(labels, 'k') = 'v0'",
            &QuerySettings::new().set("log_comment", r_comment.as_str()),
            Idempotency::Idempotent,
        )
        .await
        .expect("the lookup alone");
    let own_lookup = logged(&bootstrap, &r_comment).await;
    assert_eq!(own_lookup.len(), 1, "{own_lookup:#?}");
    let lookup_rows = own_lookup[0].read_rows;
    assert!(lookup_rows > 0);

    let params = range(end_ms);
    for (what, query, heads, want) in [
        (
            "a",
            r#"sum by (k) (rate(f913_wide_total{k="v0"}[5m]))"#,
            &["SELECT fingerprint, '' AS metric_name"][..],
            &[(&[("k", "v0")][..], 4.0 / 15.0)][..],
        ),
        (
            "b",
            r#"rate(f913_wide_total{k="v0"}[5m])"#,
            // Issue #980 part 2: the cold cache's selector matches its
            // labels in its own lookup; the read names the series.
            &["SELECT fingerprint, any(name) AS metric_name"][..],
            &[
                (&[("i", "0"), ("job", "api"), ("k", "v0")][..], 1.0 / 15.0),
                (&[("i", "2"), ("job", "api"), ("k", "v0")][..], 3.0 / 15.0),
            ][..],
        ),
    ] {
        let statement_comment = comment(db, what);
        let cold = engine(db, false, Some(&statement_comment)).await;
        assert_answer(what, &ask(&cold, query, &params).await, &params, want);
        let lookups: Vec<Logged> = logged(&bootstrap, &statement_comment)
            .await
            .into_iter()
            .filter(|s| s.query.contains("JSONExtractString(labels, 'k')"))
            .collect();
        assert_eq!(
            lookups.len(),
            heads.len(),
            "{what}: the statements that match labels: {lookups:#?}"
        );
        for head in heads {
            assert!(
                lookups.iter().any(|s| s.query.starts_with(head)),
                "{what}: a statement starting {head:?}: {lookups:#?}"
            );
        }
        for one_lookup in &lookups {
            assert!(
                one_lookup.read_rows < 2 * lookup_rows,
                "{what}: {} rows read where one lookup reads {lookup_rows}: the lookup ran more \
                 than once\n{}",
                one_lookup.read_rows,
                one_lookup.query
            );
        }
    }

    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L3.** A lookup that matches nothing is an empty set, and every read
/// of it answers no series.
#[tokio::test]
async fn a_lookup_matching_nothing_answers_empty() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_series_once_l3");
    let (bootstrap, _client, end_ms) = fixture(db).await;
    let cold = engine(db, false, None).await;
    for query in [
        r#"rate(f913_total{k="none"}[5m])"#,
        r#"sum(rate(f913_total{k="none"}[5m]))"#,
    ] {
        for params in [instant(end_ms), range(end_ms)] {
            let result = ask(&cold, query, &params).await;
            assert!(
                series_of(&result).is_empty(),
                "{query} at step {}: no series, got {result:?}",
                params.step_ms
            );
        }
    }
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L2.** Every shape answers its closed form, on the cache route and the
/// SQL route, instant and range. A lookup shared across selectors it does
/// not belong to breaks (c), (d) and (j); an empty set breaks all.
#[tokio::test]
async fn every_shape_answers_its_closed_form_on_both_routes() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_series_once_l2");
    let (bootstrap, _client, end_ms) = fixture(db).await;
    let only = |value: &'static str| -> &'static [(&'static str, &'static str)] {
        match value {
            "v0" => &[("k", "v0")],
            "v1" => &[("k", "v1")],
            _ => &[("k", "v2")],
        }
    };
    let none: &[(&str, &str)] = &[];
    let api = |i: &'static str, k: &'static str| -> Vec<(&'static str, &'static str)> {
        vec![("i", i), ("job", "api"), ("k", k)]
    };
    let with_v2: Vec<Vec<(&str, &str)>> =
        ["2", "5", "8", "11"].iter().map(|i| api(i, "v2")).collect();
    let with_v0: Vec<Vec<(&str, &str)>> =
        ["0", "3", "6", "9"].iter().map(|i| api(i, "v0")).collect();
    let cases: Vec<(&str, &str, Vec<Want<'_>>)> = vec![
        (
            "a",
            r#"sum by (k) (rate(f913_total{k=~"v0|v1"}[5m]))"#,
            vec![(only("v0"), 22.0 / 15.0), (only("v1"), 26.0 / 15.0)],
        ),
        (
            "b",
            r#"rate(f913_total{k="v2"}[5m])"#,
            with_v2
                .iter()
                .zip([3.0, 6.0, 9.0, 12.0])
                .map(|(l, n)| (l.as_slice(), n / 15.0))
                .collect(),
        ),
        (
            "c",
            r#"sum(rate(f913_total{k=~"v0|v1"}[5m])) / sum(rate(f913b_total[5m]))"#,
            vec![(none, 4.0)],
        ),
        (
            "d",
            r#"sum by (k) (rate(f913_total[5m])) / on(k) group_left sum by (k) (rate(f913b_total[5m]))"#,
            vec![(only("v0"), 5.5), (only("v1"), 6.5), (only("v2"), 7.5)],
        ),
        (
            "e",
            r#"rate(f913_total{k="v0"}[5m]) / rate(f913_total[5m])"#,
            with_v0.iter().map(|l| (l.as_slice(), 1.0)).collect(),
        ),
        (
            "f",
            r#"max_over_time(sum(rate(f913_total{k=~"v0|v1"}[5m]))[30m:1m])"#,
            vec![(none, 48.0 / 15.0)],
        ),
        ("g", r#"count(f913_total{k=~"v0|v1"})"#, vec![(none, 8.0)]),
        ("h", "sum(histogram_count(f913_hist))", vec![(none, 21.0)]),
        (
            "i",
            r#"sum(rate(f913_wide_total{k="v0"}[5m]))"#,
            vec![(none, 4.0 / 15.0)],
        ),
        (
            "j",
            r#"sum(rate(f913_total{k="v0"}[5m])) / sum(rate(f913_total{k="v1"}[5m]))"#,
            vec![(none, 22.0 / 26.0)],
        ),
    ];
    for warm in [true, false] {
        let engine = engine(db, warm, None).await;
        for (what, query, want) in &cases {
            for p in [instant(end_ms), range(end_ms)] {
                let label = format!("{what} (warm {warm}, step {})", p.step_ms);
                assert_answer(&label, &ask(&engine, query, &p).await, &p, want);
            }
        }
    }
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

/// **L4 (part 2).** A small metric's statement reads its own label rows, not
/// the granule around them. One landing block, so each table holds one part:
/// `f913n_total`'s 4 series sit between two 20,000-series neighbours
/// registered three days back, so its label rows start at offset 20,000 of a
/// part of about 40,000 rows. A lookup that reads 8,192-row granules reads
/// rows 16,384–24,575 for them.
#[tokio::test]
async fn a_small_metric_reads_its_own_label_rows() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_series_once_l4");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let end_ms = now.div_euclid(MINUTE) * MINUTE - 2 * MINUTE;
    // Samples at `T − 1 h + 15 s · (n + 1)`, `n` from 0, up to `T`.
    let times: Vec<i64> = (0..HOUR / SCRAPE)
        .map(|n| end_ms - HOUR + SCRAPE * (n + 1))
        .collect();
    let mut buckets: Vec<i64> = times
        .iter()
        .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
        .collect();
    buckets.dedup();
    let old_bucket = (end_ms - 3 * DAY).div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS;

    let org: Arc<str> = Arc::from("");
    let series = |name: &'static str, nth: u64| {
        let (labels, _) = LabelSet::from_normalized(
            pairs(&[("k", format!("v{}", nth % 2)), ("i", nth.to_string())]).into_iter(),
        );
        SeriesRef {
            metric_name: Arc::from(name),
            fingerprint: pulsus_model::series_fingerprint(name, &labels),
            labels,
        }
    };
    let mut rows: Vec<MetricLandingRow> = Vec::new();
    for name in ["f913m_total", "f913o_total"] {
        for nth in 0..20_000u64 {
            rows.push(MetricLandingRow::series(
                &org,
                now,
                &series(name, nth),
                old_bucket,
                0,
            ));
        }
    }
    for nth in 0..4u64 {
        let one = series("f913n_total", nth);
        for &b in &buckets {
            rows.push(MetricLandingRow::series(&org, now, &one, b, 0));
        }
        for (minute, &at) in times.iter().enumerate() {
            rows.push(MetricLandingRow::float_sample(
                &org,
                now,
                &MetricPoint {
                    metric_name: one.metric_name.clone(),
                    fingerprint: one.fingerprint,
                    unix_milli: at,
                    value: (nth + 1) as f64 * minute as f64,
                },
            ));
        }
    }
    client
        .insert_block_with(
            "metric_landing",
            &rows,
            &QuerySettings::landing_insert(&format!("{db}_0"), 1_048_576),
        )
        .await
        .expect("the landing insert commits");

    let params = MetricQueryParams {
        start_ms: end_ms - 30 * MINUTE,
        end_ms,
        step_ms: MINUTE,
        peer_view: None,
    };
    let statement_comment = comment(db, "l4");
    let cold = engine(db, false, Some(&statement_comment)).await;
    assert_answer(
        "l4",
        &ask(&cold, r#"sum(rate(f913n_total{k=~".+"}[5m]))"#, &params).await,
        &params,
        &[(&[][..], 10.0 / 15.0)],
    );
    let lookups: Vec<Logged> = logged(&bootstrap, &statement_comment)
        .await
        .into_iter()
        .filter(|s| s.query.contains("JSONExtractString(labels, 'k')"))
        .collect();
    assert!(!lookups.is_empty(), "no statement matched labels");
    for one_lookup in &lookups {
        assert!(
            one_lookup.read_rows < 4096,
            "{} rows read for a 4-series metric: the lookup read the granule around \
             its label rows\n{}",
            one_lookup.read_rows,
            one_lookup.query
        );
    }

    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct LoggedParts {
    kind: String,
    query: String,
    read_rows: u64,
    parts: u64,
}

/// **L5 (part 3).** A read of a few series takes at most one 2,048-row
/// granule from each part it selects. Merges stopped and six landing
/// blocks, one per minute of samples, so `metric_samples` holds six parts
/// of 14,012 rows: `f913s_total`'s 3 series, 4 samples each, open every
/// part, ahead of `f913u_total`'s 14,000. A read of 8,192-row granules
/// reads 8,192 rows a part for them.
#[tokio::test]
async fn a_few_series_read_their_own_sample_rows() {
    skip_unless_live!();
    let db = &pulsus_testkit::test_db("pulsus_read_it_promql_series_once_l5");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    exec(
        &bootstrap,
        &format!("SYSTEM STOP MERGES {db}.metric_samples"),
    )
    .await;
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let end_ms = now.div_euclid(HOUR) * HOUR - HOUR;
    // Samples at `T − 360 s + 15 s · (n + 1)`, `n` from 0 to 23, up to `T`.
    let times: Vec<i64> = (0..24i64)
        .map(|n| end_ms - 6 * MINUTE + SCRAPE * (n + 1))
        .collect();
    let mut buckets: Vec<i64> = times
        .iter()
        .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
        .collect();
    buckets.dedup();

    let org: Arc<str> = Arc::from("");
    let series = |name: &'static str, nth: u64| {
        let (labels, _) = LabelSet::from_normalized(pairs(&[("i", nth.to_string())]).into_iter());
        SeriesRef {
            metric_name: Arc::from(name),
            fingerprint: pulsus_model::series_fingerprint(name, &labels),
            labels,
        }
    };
    let targets: Vec<SeriesRef> = (0..3u64).map(|s| series("f913s_total", s)).collect();
    let others: Vec<SeriesRef> = (0..14_000u64).map(|s| series("f913u_total", s)).collect();
    let highest_target = targets
        .iter()
        .map(|x| x.fingerprint)
        .max()
        .expect("targets");
    let lowest_other = others.iter().map(|x| x.fingerprint).min().expect("others");
    assert!(
        highest_target < lowest_other,
        "every target ID must sort before every other ID, so the target's rows open each \
         part: {highest_target:?} against {lowest_other:?}"
    );

    let mut blocks: Vec<Vec<MetricLandingRow>> = vec![Vec::new(); 6];
    for one in targets.iter().chain(&others) {
        for &b in &buckets {
            blocks[0].push(MetricLandingRow::series(&org, now, one, b, 0));
        }
    }
    for (nth_block, block) in blocks.iter_mut().enumerate() {
        for (nth, one) in targets.iter().enumerate() {
            for (minute, &at) in times.iter().enumerate().skip(4 * nth_block).take(4) {
                block.push(MetricLandingRow::float_sample(
                    &org,
                    now,
                    &MetricPoint {
                        metric_name: one.metric_name.clone(),
                        fingerprint: one.fingerprint,
                        unix_milli: at,
                        value: (nth + 1) as f64 * minute as f64,
                    },
                ));
            }
        }
        for one in &others {
            block.push(MetricLandingRow::float_sample(
                &org,
                now,
                &MetricPoint {
                    metric_name: one.metric_name.clone(),
                    fingerprint: one.fingerprint,
                    unix_milli: times[4 * nth_block],
                    value: 1.0,
                },
            ));
        }
    }
    for (nth_block, block) in blocks.iter().enumerate() {
        client
            .insert_block_with(
                "metric_landing",
                block,
                &QuerySettings::landing_insert(&format!("{db}_{nth_block}"), 1_048_576),
            )
            .await
            .expect("the landing insert commits");
    }

    let statement_comment = comment(db, "l5");
    let warm = engine(db, true, Some(&statement_comment)).await;
    let params = instant(end_ms);
    assert_answer(
        "l5",
        &ask(&warm, "rate(f913s_total[5m])", &params).await,
        &params,
        &[
            (&[("i", "0")][..], 1.0 / 15.0),
            (&[("i", "1")][..], 2.0 / 15.0),
            (&[("i", "2")][..], 3.0 / 15.0),
        ],
    );

    settle_query_log(
        &[&bootstrap],
        &format!("log_comment = '{statement_comment}'"),
        1,
    )
    .await;
    let sql = format!(
        "SELECT toString(type) AS kind, query, toUInt64(read_rows) AS read_rows, \
         toUInt64(ProfileEvents['SelectedParts']) AS parts FROM system.query_log \
         WHERE type != 'QueryStart' AND log_comment = '{statement_comment}' \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = bootstrap
        .query_stream::<LoggedParts>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut statements = Vec::new();
    while let Some(row) = stream.next().await {
        statements.push(row.expect("decode"));
    }
    assert_eq!(
        statements.len(),
        1,
        "one statement for the request: {statements:#?}"
    );
    let only_statement = &statements[0];
    assert_eq!(only_statement.kind, "QueryFinish", "{only_statement:#?}");
    assert!(
        only_statement.query.contains("FROM metric_samples"),
        "{}",
        only_statement.query
    );
    assert!(only_statement.parts > 0, "{only_statement:#?}");
    assert!(
        only_statement.read_rows <= 2_048 * only_statement.parts,
        "{} rows read over {} parts for 3 series: more than one 2,048-row granule a part\n{}",
        only_statement.read_rows,
        only_statement.parts,
        only_statement.query
    );

    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
}
