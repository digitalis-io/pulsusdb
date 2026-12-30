//! Issue #498 criterion 6: **every `Row` struct that carries a fingerprint
//! is exercised against the `UInt128` column it reads.**
//!
//! Widening the column is a runtime contract, not a compile-time one. The
//! vendored client validates a row type against the result set's declared
//! types, and it does so **per statement**: a struct left at `u64` fails
//! on the first row of its own statement and on no other, with
//!
//! ```text
//!   Decode("schema mismatch: … attempting to (de)serialize ClickHouse
//!           type UInt128 as u64 which is not compatible")
//! ```
//!
//! So one row per TABLE proves nothing about the other structs that read
//! the same table: this suite drives one statement per STRUCT.
//!
//! **The four boundary values** are the fingerprints, at every struct:
//!
//! ```text
//!   18446744073709551615   2^64 - 1   the last value a bare literal reads exactly
//!   18446744073709551616   2^64       the first Float64
//!   18446744073709551617   2^64 + 1   the value a bare literal loses
//!   18446744073709551618   2^64 + 2   its neighbour
//! ```
//!
//! **The inventory.** Twenty-one production `Row` structs carry a
//! `fingerprint` field — nine in `logql/rows.rs`, four in
//! `metrics/sample_rows.rs`, one in `metrics/rows.rs`, one in
//! `metrics/exec.rs` and six in `pulsus-write`'s `writer/rows.rs`. One of
//! them was private, which is why a `pub struct` search once returned one
//! fewer; it is `pub` now with that reason recorded on it.
//!
//! ```text
//!   podman: the shared instance, HTTP 18123
//!   PULSUS_TEST_CLICKHOUSE=1 PULSUS_TEST_CH_HTTP_PORT=18123 \
//!     PULSUS_TEST_CH_DATABASE_PREFIX=<yours> \
//!     cargo test -p pulsus-read --test live_fingerprint_rowbinary
//! ```

use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, ChRow, Idempotency, QuerySettings};
use pulsus_model::Fingerprint;
use pulsus_read::logql::rows as logql_rows;
use pulsus_read::metrics::exec as metrics_exec;
use pulsus_read::metrics::{rows as metrics_rows, sample_rows};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::SeriesRef;
use pulsus_write::writer::{
    LogLandingRow, LogPatternRow, LogSampleRow, LogStreamRow, MetricHistSampleRow,
    MetricLandingRow, MetricSampleRow, MetricSeriesRow,
};

/// `2^64-1`, `2^64`, `2^64+1`, `2^64+2`.
const BOUNDARY: [u128; 4] = [
    18_446_744_073_709_551_615,
    18_446_744_073_709_551_616,
    18_446_744_073_709_551_617,
    18_446_744_073_709_551_618,
];

/// The sample tables carry a delete-TTL, so the rows must be recent: a
/// fixed past instant would be dropped by the TTL before the read and the
/// suite would report an empty result rather than a width problem. Only
/// the FINGERPRINTS are pinned here; the instant is the wall clock.
fn now_ns() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits i64")
}

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test"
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

fn fingerprints() -> Vec<Fingerprint> {
    BOUNDARY
        .iter()
        .copied()
        .map(Fingerprint::from_raw)
        .collect()
}

fn fp_in_list() -> String {
    BOUNDARY
        .iter()
        .map(|v| format!("toUInt128('{v}')"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Drains `sql` through `R`, so a struct whose fingerprint field is narrow
/// fails here rather than anywhere else.
async fn read_all<R: ChRow>(client: &ChClient, what: &str, sql: &str) -> Vec<R> {
    let mut stream = client
        .query_stream::<R>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{what}: dispatch failed: {e}\nSQL:\n{sql}"));
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.unwrap_or_else(|e| panic!("{what}: row decode failed: {e}\nSQL:\n{sql}")));
    }
    out
}

/// The four boundary values came back, in ascending order, exactly once
/// each.
fn assert_the_four_boundary_values(what: &str, got: Vec<Fingerprint>) {
    assert_eq!(
        got,
        fingerprints(),
        "{what}: the fingerprints read back are not the four boundary values"
    );
}

async fn drop_database(client: &ChClient, db: &str) {
    client
        .execute(
            &format!("DROP DATABASE IF EXISTS {db}"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("drop database");
}

/// Creates the schema and writes one row per boundary value into every
/// table that carries a fingerprint, **through the writer's own `Row`
/// structs** — so the serialize direction is exercised by the structs
/// production inserts with: the two landing rows, and the metric sample
/// rows.
async fn seed(client: &ChClient, db: &str) {
    let ts_ns = now_ns();
    let ts_ms = ts_ns / 1_000_000;
    // Issue #653: the three log target tables carry a tenant column the
    // target row types do not, and production writes them through
    // `log_landing` alone (issue #603), so the log rows are landed through
    // `LogLandingRow` and the views write the targets. They are still read
    // back below through the three target structs.
    let org: std::sync::Arc<str> = std::sync::Arc::from("");
    let (labels, _) = pulsus_model::LabelSet::from_normalized([(
        "service_name".to_string(),
        "checkout".to_string(),
    )]);
    let mut landed: Vec<LogLandingRow> = Vec::new();
    for fingerprint in fingerprints() {
        landed.push(LogLandingRow::stream(
            &org,
            ts_ms,
            &pulsus_write::StreamRow {
                month: pulsus_model::Date::start_of_month_utc(ts_ns).expect("a month for now"),
                fingerprint,
                service: "checkout".to_string(),
                labels: labels.clone(),
                updated_ns: ts_ns,
            },
        ));
        landed.push(LogLandingRow::line(
            &org,
            ts_ms,
            &pulsus_write::LogRow {
                service: "checkout".to_string(),
                fingerprint,
                timestamp_ns: pulsus_model::UnixNano(ts_ns),
                severity: 0,
                body: r#"{"latency":7}"#.to_string(),
                structured_metadata: r#"{"trace_id":"abc"}"#.to_string(),
            },
        ));
        landed.push(LogLandingRow::pattern(
            &org,
            ts_ms,
            LogPatternRow {
                fingerprint,
                bucket_ns: ts_ns,
                pattern: "user <_> login".to_string(),
                level: pulsus_write::patterns::PatternLevel("unknown"),
                count: 1,
            },
        ));
    }
    let _ = db;
    client
        .insert_block("log_landing", &landed)
        .await
        .expect("insert log_landing through LogLandingRow");

    // Issue #623: a series is written as a kind-2 landing row, which the two
    // views turn into an activity row and a label row. `metric_series` has
    // no label column for `MetricSeriesRow` to be inserted into, so it is
    // read back below through the join that reassembles it.
    let series: Vec<MetricLandingRow> = fingerprints()
        .into_iter()
        .map(|fingerprint| {
            MetricLandingRow::series(
                &std::sync::Arc::<str>::from(""),
                ts_ms,
                &SeriesRef {
                    metric_name: "pulsus_probe".into(),
                    fingerprint,
                    labels: pulsus_model::LabelSet::from_normalized([(
                        "service_name".to_string(),
                        "checkout".to_string(),
                    )])
                    .0,
                },
                ts_ms,
                0,
            )
        })
        .collect();
    client
        .insert_block("metric_landing", &series)
        .await
        .expect("insert a kind-2 row per fingerprint through MetricLandingRow");

    // Issue #623: the sample tables have no `metric_name`; samples are
    // written as kind-0 and kind-1 landing rows, which the views turn into
    // sample rows. `MetricSampleRow` and `MetricHistSampleRow` are read back
    // from the landing table below.
    let samples: Vec<MetricLandingRow> = fingerprints()
        .into_iter()
        .flat_map(|fingerprint| {
            [
                MetricLandingRow::float_sample(
                    &std::sync::Arc::<str>::from(""),
                    ts_ms,
                    &pulsus_write::MetricPoint {
                        metric_name: "pulsus_probe".into(),
                        fingerprint,
                        unix_milli: ts_ms,
                        value: 1.0,
                    },
                ),
                MetricLandingRow::hist_sample(
                    &std::sync::Arc::<str>::from(""),
                    ts_ms,
                    &pulsus_write::HistogramPoint {
                        metric_name: "pulsus_probe_hist".into(),
                        fingerprint,
                        unix_milli: ts_ms,
                        histogram: pulsus_model::NativeHistogram {
                            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                            schema: 0,
                            zero_threshold: 0.0,
                            zero_count: 0,
                            count: 1,
                            sum: 1.0,
                            positive_spans: vec![pulsus_model::Span {
                                offset: 0,
                                length: 1,
                            }],
                            negative_spans: vec![],
                            positive_buckets: vec![1],
                            negative_buckets: vec![],
                            custom_values: vec![],
                        },
                    },
                ),
            ]
        })
        .collect();
    client
        .insert_block("metric_landing", &samples)
        .await
        .expect("insert a kind-0 and a kind-1 row per fingerprint through MetricLandingRow");
}

/// **The control: the client refuses a narrow field, with the message the
/// criterion names.**
///
/// Every production struct's `fingerprint` is a `Fingerprint`, and the
/// type reaches far enough that narrowing one back to `u64` is a **build**
/// failure rather than a runtime one — measured on all three tried
/// (`HistSampleRow`, `FingerprintOnlyRow`, `LogPatternRow`), each stopped
/// by `cargo` before any test ran. That is a stronger guard than this
/// suite, and it is also why the suite's own mechanism cannot be shown by
/// narrowing production code.
///
/// So the mechanism is shown on a struct this file owns: the same column,
/// the same client, a `u64` field. If this test ever stops failing, the
/// per-statement validation the whole suite rests on has gone.
#[tokio::test]
async fn a_narrow_row_field_is_refused_by_the_client() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_fp_narrow");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(&db))
        .await
        .expect("connect to db");
    seed(&client, &db).await;

    #[derive(Debug, pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize)]
    struct NarrowRow {
        fingerprint: u64,
    }

    let sql = format!(
        "SELECT fingerprint FROM log_streams WHERE fingerprint IN ({}) ORDER BY fingerprint",
        fp_in_list()
    );
    let mut stream = client
        .query_stream::<NarrowRow>(&sql, &QuerySettings::new())
        .await
        .expect("dispatch succeeds; the refusal is on the first row");
    let first = stream.next().await.expect("one row");
    let err = first.expect_err("a u64 field must be refused against a UInt128 column");
    let text = format!("{err}");
    // Measured verbatim on ClickHouse 26.3.29.7:
    //   decode: schema mismatch: While processing column NarrowRow.fingerprint:
    //   attempting to (de)serialize ClickHouse type UInt128 as u64 which is
    //   not compatible
    assert!(
        text.contains("attempting to (de)serialize ClickHouse type UInt128 as u64"),
        "the refusal does not name the two types: {text}"
    );
    drop(stream);

    drop_database(&bootstrap, &db).await;
}

/// One statement per struct, every struct in the inventory.
#[tokio::test]
async fn every_fingerprint_row_struct_round_trips_the_uint128_column() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_fp_rowbinary");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(&db))
        .await
        .expect("connect to db");

    seed(&client, &db).await;
    let fps = fp_in_list();

    // --- crates/pulsus-read/src/logql/rows.rs (9) ---------------------
    let rows: Vec<logql_rows::StreamRow> = read_all(
        &client,
        "StreamRow",
        &format!(
            "SELECT fingerprint FROM log_streams WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "StreamRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::StreamMetaRow> = read_all(
        &client,
        "StreamMetaRow",
        &format!(
            "SELECT fingerprint, service, labels FROM log_streams \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "StreamMetaRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::SampleRow> = read_all(
        &client,
        "SampleRow",
        &format!(
            "SELECT fingerprint, timestamp_ns, body, structured_metadata FROM log_samples \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "logql::rows::SampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::TailSampleRow> = read_all(
        &client,
        "TailSampleRow",
        &format!(
            "SELECT fingerprint, timestamp_ns, body, cityHash64(body) AS body_hash, \
             structured_metadata FROM log_samples WHERE fingerprint IN ({fps}) \
             ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "TailSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::MetricScanRow> = read_all(
        &client,
        "MetricScanRow",
        &format!(
            "SELECT fingerprint, timestamp_ns, body, structured_metadata FROM log_samples \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricScanRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::VolumeRow> = read_all(
        &client,
        "VolumeRow",
        &format!(
            "SELECT fingerprint, sum(length(body)) AS bytes FROM log_samples \
             WHERE fingerprint IN ({fps}) GROUP BY fingerprint ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "VolumeRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::MetricBucketRow> = read_all(
        &client,
        "MetricBucketRow",
        &format!(
            "SELECT fingerprint, intDiv(timestamp_ns, 60000000000) * 60000000000 AS step, \
             count() AS n FROM log_samples WHERE fingerprint IN ({fps}) \
             GROUP BY fingerprint, step ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricBucketRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::MetricInstantRow> = read_all(
        &client,
        "MetricInstantRow",
        &format!(
            "SELECT fingerprint, count() AS n, any(structured_metadata) AS structured_metadata \
             FROM log_samples WHERE fingerprint IN ({fps}) GROUP BY fingerprint \
             ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricInstantRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<logql_rows::MetricRangeBucketRow> = read_all(
        &client,
        "MetricRangeBucketRow",
        &format!(
            "SELECT fingerprint, timestamp_ns AS bucket_ns, count() AS n, \
             any(structured_metadata) AS structured_metadata FROM log_samples \
             WHERE fingerprint IN ({fps}) GROUP BY fingerprint, bucket_ns ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricRangeBucketRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // --- crates/pulsus-read/src/metrics/sample_rows.rs (4) ------------
    let rows: Vec<sample_rows::SampleRow> = read_all(
        &client,
        "metrics::SampleRow",
        &format!(
            "SELECT fingerprint, unix_milli, value FROM metric_samples \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "metrics::sample_rows::SampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<sample_rows::MultiSampleRow> = read_all(
        &client,
        "MultiSampleRow",
        &format!(
            "SELECT fingerprint, unix_milli, value FROM metric_samples \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MultiSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    const HIST_COLUMNS: &str = "schema, zero_threshold, zero_count, count, sum, \
                                pos_span_offsets, pos_span_lengths, pos_bucket_deltas, \
                                neg_span_offsets, neg_span_lengths, neg_bucket_deltas, \
                                custom_values, counter_reset_hint";
    let rows: Vec<sample_rows::HistSampleRow> = read_all(
        &client,
        "HistSampleRow",
        &format!(
            "SELECT fingerprint, unix_milli, {HIST_COLUMNS} FROM metric_hist_samples \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "HistSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<sample_rows::MultiHistSampleRow> = read_all(
        &client,
        "MultiHistSampleRow",
        &format!(
            "SELECT fingerprint, unix_milli, {HIST_COLUMNS} \
             FROM metric_hist_samples WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MultiHistSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // --- crates/pulsus-read/src/metrics/rows.rs (1) -------------------
    let rows: Vec<metrics_rows::SeriesRow> = read_all(
        &client,
        "SeriesRow",
        &format!(
            "SELECT fingerprint, metric_name, labels FROM metric_labels \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "SeriesRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // --- crates/pulsus-read/src/metrics/exec.rs (1, once private) -------
    let rows: Vec<metrics_exec::FingerprintOnlyRow> = read_all(
        &client,
        "FingerprintOnlyRow",
        &format!(
            "SELECT fingerprint FROM metric_series WHERE fingerprint IN ({fps}) \
             ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "FingerprintOnlyRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // --- crates/pulsus-write/src/writer/rows.rs (6) -------------------
    // `seed` wrote the log rows through `LogLandingRow` and the metric rows
    // through their own structs; reading back through all six closes the
    // deserialize direction.
    let rows: Vec<LogStreamRow> = read_all(
        &client,
        "LogStreamRow",
        &format!(
            "SELECT month, fingerprint, service, labels, updated_ns FROM log_streams \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "LogStreamRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<LogSampleRow> = read_all(
        &client,
        "LogSampleRow",
        &format!(
            "SELECT service, fingerprint, timestamp_ns, severity, body, structured_metadata \
             FROM log_samples WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "LogSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<LogPatternRow> = read_all(
        &client,
        "LogPatternRow",
        &format!(
            "SELECT fingerprint, bucket_ns, pattern, level, count FROM log_patterns \
             WHERE fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "LogPatternRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<MetricSeriesRow> = read_all(
        &client,
        "MetricSeriesRow",
        &format!(
            "SELECT metric_name, fingerprint, unix_milli, labels, value_type FROM metric_landing \
             WHERE kind = 2 AND fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricSeriesRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<MetricSampleRow> = read_all(
        &client,
        "MetricSampleRow",
        &format!(
            "SELECT metric_name, fingerprint, unix_milli, value FROM metric_landing \
             WHERE kind = 0 AND fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    let rows: Vec<MetricHistSampleRow> = read_all(
        &client,
        "MetricHistSampleRow",
        &format!(
            "SELECT metric_name, fingerprint, unix_milli, hist_schema AS schema, \
             hist_zero_threshold AS zero_threshold, hist_zero_count AS zero_count, \
             hist_count AS count, hist_sum AS sum, hist_pos_span_offsets AS pos_span_offsets, \
             hist_pos_span_lengths AS pos_span_lengths, \
             hist_pos_bucket_deltas AS pos_bucket_deltas, \
             hist_neg_span_offsets AS neg_span_offsets, \
             hist_neg_span_lengths AS neg_span_lengths, \
             hist_neg_bucket_deltas AS neg_bucket_deltas, hist_custom_values AS custom_values, \
             hist_counter_reset_hint AS counter_reset_hint FROM metric_landing \
             WHERE kind = 1 AND fingerprint IN ({fps}) ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "MetricHistSampleRow",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // The rollup table's own column, written by `log_metrics_5s_mv` from
    // the `log_samples` rows above rather than by a `Row` struct: the
    // projection must carry the width through the view.
    let rows: Vec<logql_rows::StreamRow> = read_all(
        &client,
        "log_metrics_5s (through the materialized view)",
        &format!(
            "SELECT fingerprint FROM log_metrics_5s WHERE fingerprint IN ({fps}) \
             GROUP BY fingerprint ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "log_metrics_5s.fingerprint",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    // And the label index's, written by `log_streams_idx_mv`.
    let rows: Vec<logql_rows::StreamRow> = read_all(
        &client,
        "log_streams_idx (through the materialized view)",
        &format!(
            "SELECT fingerprint FROM log_streams_idx WHERE fingerprint IN ({fps}) \
             GROUP BY fingerprint ORDER BY fingerprint"
        ),
    )
    .await;
    assert_the_four_boundary_values(
        "log_streams_idx.fingerprint",
        rows.into_iter().map(|r| r.fingerprint).collect(),
    );

    drop_database(&bootstrap, &db).await;
}

/// The read settings every engine statement carries: among them the raised
/// `max_query_size`, without which a statement of a few hundred kilobytes
/// is refused for its text before its parse tree is built.
fn read_settings() -> QuerySettings {
    pulsus_read::logql::read_query_settings(50 * 1024 * 1024 * 1024, 8 * 1024 * 1024 * 1024, false)
}

/// Drains `sql` through `R`, returning the dispatch or decode error rather
/// than panicking, so a refused statement is an assertion failure.
async fn try_read_all<R: ChRow>(
    client: &ChClient,
    sql: &str,
    settings: &QuerySettings,
) -> Result<Vec<R>, String> {
    let mut stream = client
        .query_stream::<R>(sql, settings)
        .await
        .map_err(|e| format!("dispatch: {e}"))?;
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.map_err(|e| format!("decode: {e}"))?);
    }
    Ok(out)
}

/// `count` literals `(1 << 100) + i`, disjoint from the four stored boundary
/// values.
fn far_literals(count: u128) -> Vec<pulsus_model::FpLiteral> {
    (0..count)
        .map(|i| Fingerprint::from_raw((1u128 << 100) + i).sql_literal())
        .collect()
}

#[derive(pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize, Debug)]
struct IndexRow {
    #[serde(rename = "i")]
    position: u8,
}

/// **T5 (issue #399).** The set form and the array form select exactly the
/// fingerprint they name at the `2^64` boundary, alone and with 20,000
/// further elements — past the size a list of calls can parse at.
#[tokio::test]
async fn the_set_and_array_forms_select_exactly_the_named_fingerprint() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_fp_set_forms");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(&db))
        .await
        .expect("connect to db");
    seed(&client, &db).await;
    let settings = read_settings();
    let four: Vec<pulsus_model::FpLiteral> = fingerprints()
        .into_iter()
        .map(Fingerprint::sql_literal)
        .collect();

    for extra in [0u128, 20_000] {
        let far = far_literals(extra);
        // (a) each boundary value, alone in the set or with `far` after it.
        for (boundary, literal) in four.iter().enumerate() {
            let mut set = vec![*literal];
            set.extend(far.iter().copied());
            let sql = format!(
                "SELECT DISTINCT fingerprint FROM log_streams WHERE org_id = '' \
                 AND fingerprint IN ({}) ORDER BY fingerprint",
                pulsus_model::FpSet(&set)
            );
            let streams = try_read_all::<logql_rows::StreamRow>(&client, &sql, &settings).await;
            assert!(streams.is_ok(), "set, {extra} further: {streams:?}");
            assert_eq!(
                streams
                    .unwrap()
                    .into_iter()
                    .map(|r| r.fingerprint)
                    .collect::<Vec<_>>(),
                vec![Fingerprint::from_raw(BOUNDARY[boundary])],
                "set, {extra} further: exactly the named value"
            );
        }
        // (b) a `transform` over the array maps each stored value to its
        // position, in boundary order.
        let mut array = four.clone();
        array.extend(far.iter().copied());
        let to: Vec<String> = (0..array.len())
            .map(|i| {
                if i < 4 {
                    i.to_string()
                } else {
                    "9".to_string()
                }
            })
            .collect();
        let sql = format!(
            "SELECT transform(fingerprint, {}, [{}], 9) AS i \
             FROM (SELECT DISTINCT fingerprint FROM log_streams WHERE org_id = '') \
             ORDER BY fingerprint",
            pulsus_model::FpArray(&array),
            to.join(", ")
        );
        let positions = try_read_all::<IndexRow>(&client, &sql, &settings).await;
        assert!(positions.is_ok(), "array, {extra} further: {positions:?}");
        assert_eq!(
            positions
                .unwrap()
                .into_iter()
                .map(|r| r.position)
                .collect::<Vec<_>>(),
            vec![0, 1, 2, 3],
            "array, {extra} further"
        );
    }

    drop_database(&bootstrap, &db).await;
}

/// **T6 (issue #399).** A list of `DEFAULT_NARROW_ABOVE_STREAMS` (100,000)
/// fingerprints is admitted: stage 2, the
/// flat PromQL fetch and the PromQL discovery read each carry 100,000
/// fingerprints and answer. The literals are disjoint from the stored
/// values, so each answers zero rows.
#[tokio::test]
async fn a_list_of_100000_fingerprints_is_admitted() {
    skip_unless_live!();
    let db = pulsus_testkit::test_db("pulsus_read_it_fp_at_cap");
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &RenderCtx::for_tests(&db, 7))
        .await
        .expect("run_init");
    let client = ChClient::new(test_config(&db))
        .await
        .expect("connect to db");
    seed(&client, &db).await;
    let settings = read_settings();
    let lits = far_literals(100_000);
    let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");

    let sql = pulsus_read::logql::sql::stage2(
        &tenant,
        "log_streams",
        pulsus_read::logql::sql::StreamSet::Listed(&lits),
    );
    let metas = try_read_all::<logql_rows::StreamMetaRow>(&client, &sql, &settings).await;
    assert!(metas.is_ok(), "stage2: {metas:?}");
    assert!(metas.unwrap().is_empty(), "stage2: zero rows");

    let sql = pulsus_read::metrics::render::sample::sample_fetch_multi(
        &tenant,
        "metric_samples",
        &lits,
        0,
        100,
    );
    assert!(sql.is_ok(), "sample_fetch_multi builds: {sql:?}");
    let samples =
        try_read_all::<sample_rows::MultiSampleRow>(&client, &sql.unwrap(), &settings).await;
    assert!(samples.is_ok(), "sample_fetch_multi: {samples:?}");
    assert!(samples.unwrap().is_empty(), "sample_fetch_multi: zero rows");

    let sql = pulsus_read::metrics::sql::discovery_fetch_multi(
        &tenant,
        "metric_series",
        "metric_labels",
        &["up".to_string()],
        &lits,
        pulsus_read::metrics::matcher::DataWindow {
            start_ms: 0,
            end_ms: 100,
        },
    );
    assert!(sql.is_ok(), "discovery_fetch_multi builds: {sql:?}");
    let read =
        try_read_all::<metrics_rows::SeriesRow>(&client, sql.unwrap().sql(), &settings).await;
    assert!(read.is_ok(), "discovery_fetch_multi: {read:?}");
    assert!(read.unwrap().is_empty(), "discovery_fetch_multi: zero rows");

    drop_database(&bootstrap, &db).await;
}
