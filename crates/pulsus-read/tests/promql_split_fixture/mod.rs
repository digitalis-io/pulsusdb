//! The fixture, clients and configuration of the split-lookup suites
//! (issue #980): `promql_split_lookup` and `promql_future_end`.

#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_model::{ACTIVITY_BUCKET_MS, CounterResetHint, LabelSet, NativeHistogram, Tenant};
use pulsus_read::{LabelCache, LabelCacheConfig, MetricsConfig, MetricsEngine};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::{HistogramPoint, MetricLandingRow, MetricPoint, SeriesRef};

use crate::query_log_wait::settle_query_log;

pub const MINUTE: i64 = 60_000;
pub const HOUR: i64 = 3_600_000;
pub const SCRAPE: i64 = 15_000;
/// The samples per series: every 15 s through two hours.
pub const N: i64 = 2 * HOUR / SCRAPE;
pub const PODS: [&str; 6] = ["a", "b", "c", "d", "e", "f"];

/// The pods of `m` in `org`: `t2` has one more, `f`, so a lookup that reads
/// the other tenant's series misses it.
pub fn pods(org: &str) -> &'static [&'static str] {
    if org.is_empty() {
        &PODS[..5]
    } else {
        &PODS[..]
    }
}

pub fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

pub fn test_config(database: &str) -> ChConnConfig {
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

pub fn cache_config(db: &str) -> LabelCacheConfig {
    LabelCacheConfig {
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 24 * HOUR,
        cache_max_series: 200_000,
        ttl: Duration::from_secs(3_600),
        staleness_multiplier: 3,
    }
}

pub fn engine_config(db: &str, max_samples: u64) -> MetricsConfig {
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
        max_samples,
        distributed: false,
        grouped_push: true,
    }
}

pub fn tenant(org: &str) -> Tenant {
    let header = (!org.is_empty()).then(|| http::HeaderValue::from_str(org).expect("header"));
    Tenant::from_header(header.as_ref(), false).expect("a tenant")
}

pub async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct NowRow {
    pub t: i64,
}

pub async fn server_now_ms(client: &ChClient) -> i64 {
    let sql = "SELECT toInt64(toUnixTimestamp64Milli(now64(3))) AS t";
    let mut stream = client
        .query_stream::<NowRow>(sql, &QuerySettings::new())
        .await
        .expect("read the server clock");
    stream.next().await.expect("one row").expect("decode").t
}

// ------------------------------------------------------------ the fixture

/// The time of sample `n` of `m` and `h`, `n` from 0: every sample lies
/// in `(T − 2 h, T]`.
pub fn at(t: i64, n: i64) -> i64 {
    t - 2 * HOUR + SCRAPE * (n + 1)
}

/// The value of sample `n` of pod `p`'s `m` in `org`: 60 per minute.
pub fn m_value(org: &str, p: usize, n: i64) -> f64 {
    let base = if org.is_empty() { 0.0 } else { 1_000.0 };
    base + 100.0 * p as f64 + 15.0 * n as f64
}

/// Sample `n` of `h` in `org`.
pub fn h_value(org: &str, n: i64) -> NativeHistogram {
    let extra = if org.is_empty() { 0 } else { 1_000 };
    NativeHistogram {
        counter_reset_hint: CounterResetHint::Unknown,
        schema: 0,
        zero_threshold: 0.0,
        zero_count: 0,
        count: (n + 1 + extra) as u64,
        sum: n as f64,
        positive_spans: vec![],
        negative_spans: vec![],
        positive_buckets: vec![],
        negative_buckets: vec![],
        custom_values: vec![],
    }
}

pub struct Spec {
    pub name: &'static str,
    pub labels: Vec<(String, String)>,
    pub org: &'static str,
    /// The value of sample `n`; `None` for a histogram series.
    pub value: Option<Box<dyn Fn(i64) -> f64>>,
    /// The sample times; `None` for `at(0..N)`.
    pub times: Option<Vec<i64>>,
}

pub fn pairs(p: &[(&str, &str)]) -> Vec<(String, String)> {
    p.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// `m{job="x", i=…}` (one more pod in `t2`) and `h{job="x"}` in both
/// tenants, and L3's three `c{g="1"}` series, one sample each, 15 s apart
/// from `T − 1 h`.
pub fn specs(t: i64) -> Vec<Spec> {
    let mut out = Vec::new();
    for org in ["", "t2"] {
        for (p, i) in pods(org).iter().enumerate() {
            out.push(Spec {
                name: "m",
                labels: pairs(&[("job", "x"), ("i", i)]),
                org,
                value: Some(Box::new(move |n| m_value(org, p, n))),
                times: None,
            });
        }
        out.push(Spec {
            name: "h",
            labels: pairs(&[("job", "x")]),
            org,
            value: None,
            times: None,
        });
    }
    for k in 0..3i64 {
        out.push(Spec {
            name: "c",
            labels: pairs(&[("g", "1"), ("i", &k.to_string())]),
            org: "",
            value: Some(Box::new(move |_| (k + 1) as f64)),
            times: Some(vec![t - HOUR + k * SCRAPE]),
        });
    }
    out
}

/// The fixture in a fresh database `db`; returns the bootstrap client and
/// `T`.
pub async fn fixture(db: &str) -> (ChClient, i64) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    exec(&bootstrap, &format!("DROP DATABASE IF EXISTS {db}")).await;
    run_init(&bootstrap, &RenderCtx::for_tests(db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(db)).await.expect("connect");
    let now = server_now_ms(&client).await;
    let t = now.div_euclid(HOUR) * HOUR - HOUR;
    let mut rows: Vec<MetricLandingRow> = Vec::new();
    for spec in specs(t) {
        let org: Arc<str> = Arc::from(spec.org);
        let (labels, _) = LabelSet::from_normalized(spec.labels.iter().cloned());
        let fingerprint = pulsus_model::series_fingerprint(spec.name, &labels);
        let name: Arc<str> = Arc::from(spec.name);
        let series = SeriesRef {
            metric_name: name.clone(),
            fingerprint,
            labels,
        };
        let times: Vec<i64> = spec
            .times
            .clone()
            .unwrap_or_else(|| (0..N).map(|n| at(t, n)).collect());
        let mut buckets: Vec<i64> = times
            .iter()
            .map(|x| x.div_euclid(ACTIVITY_BUCKET_MS) * ACTIVITY_BUCKET_MS)
            .collect();
        buckets.dedup();
        let value_type = u8::from(spec.value.is_none());
        for &b in &buckets {
            rows.push(MetricLandingRow::series(&org, now, &series, b, value_type));
        }
        for (n, &t) in times.iter().enumerate() {
            rows.push(match &spec.value {
                Some(v) => MetricLandingRow::float_sample(
                    &org,
                    now,
                    &MetricPoint {
                        metric_name: name.clone(),
                        fingerprint,
                        unix_milli: t,
                        value: v(n as i64),
                    },
                ),
                None => MetricLandingRow::hist_sample(
                    &org,
                    now,
                    &HistogramPoint {
                        metric_name: name.clone(),
                        fingerprint,
                        unix_milli: t,
                        histogram: h_value(spec.org, n as i64),
                    },
                ),
            });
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
    (bootstrap, t)
}

/// An engine over a label cache never swept, its statements under
/// `comment`.
pub async fn engine(db: &str, comment: &str, max_samples: u64) -> MetricsEngine {
    let cache = Arc::new(LabelCache::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache_config(db),
    ));
    MetricsEngine::new(
        ChClient::new(test_config(db)).await.expect("connect"),
        cache,
        engine_config(db, max_samples),
    )
    .with_query_log_comment(comment)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct Logged {
    pub query: String,
}

/// The statements sent under `comment` that began a query, oldest first.
pub async fn initiating(admin: &ChClient, comment: &str) -> Vec<String> {
    settle_query_log(&[admin], &format!("log_comment = '{comment}'"), 1).await;
    let sql = format!(
        "SELECT query FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{comment}' \
         ORDER BY query_start_time_microseconds"
    );
    let mut stream = admin
        .query_stream::<Logged>(&sql, &QuerySettings::new())
        .await
        .expect("read the query log");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("decode").query);
    }
    out
}

pub fn comment(db: &str, what: &str) -> String {
    format!("{db}_{what}_{}", std::process::id())
}
