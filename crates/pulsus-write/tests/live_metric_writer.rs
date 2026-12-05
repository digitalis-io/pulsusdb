//! Live end-to-end test: [`MetricWriter`] against a real ClickHouse — one
//! push is one insert of one block into `metric_landing` (issue #603), and
//! the block the server stored is what this file reads back.
//!
//! **Nothing here reads a target table.** `metric_samples`,
//! `metric_series`, `metric_metadata` and `metric_hist_samples` are
//! maintained from the landing table by materialized view; what the writer
//! claims when it answers a push is that the landing block committed, and
//! that is what these cases check. Gated behind `PULSUS_TEST_CLICKHOUSE=1`,
//! mirroring `pulsus-schema`'s `live_schema.rs`.
//!
//! To run these:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-write --test live_metric_writer
//! podman rm -f pulsus-ch-test
//! ```

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings, Row};
use pulsus_config::WriterConfig;
use pulsus_model::{ACTIVITY_BUCKET_MS, Fingerprint, LabelSet};
use pulsus_schema::RenderCtx;
use pulsus_schema_testkit::run_init;
use pulsus_write::{
    ExemplarPoint, MetricMetadata, MetricPoint, MetricSink, MetricWriter, MetricWriterTables,
    ParsedMetrics, PushHeaders, SeriesRef,
};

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
        pool_size: 4,
        query_timeout: Duration::from_secs(20),
        ..ChConnConfig::default()
    }
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
                 (see crates/pulsus-write/tests/live_metric_writer.rs for setup)"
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

fn params_for(db: &str) -> RenderCtx {
    RenderCtx::for_tests(db, 7)
}

/// A bootstrap client, a freshly initialised database, and a writer over it.
///
/// `db` is the composed name, not a bare one: every live-test object name is
/// written as `pulsus_testkit::test_db("…")` at its own call site, so two
/// checkouts sharing one ClickHouse cannot drop each other's data (issue
/// #320's naming gate reads the call site, not this helper).
async fn live_writer(db: String) -> (ChClient, String, Arc<ChClient>, MetricWriter) {
    let bootstrap = ChClient::new(test_config("default"))
        .await
        .expect("connect (bootstrap)");
    drop_database(&bootstrap, &db).await;
    run_init(&bootstrap, &params_for(&db))
        .await
        .expect("run_init");

    let client = Arc::new(
        ChClient::new(test_config(&db))
            .await
            .expect("connect (target db)"),
    );
    let writer = MetricWriter::new_with_tables(
        client.clone(),
        &WriterConfig::default(),
        ACTIVITY_BUCKET_MS,
        MetricWriterTables::metrics_default(),
    );
    (bootstrap, db, client, writer)
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct CountRow {
    n: u64,
}

async fn count(client: &ChClient, sql: &str) -> u64 {
    let mut stream = client
        .query_stream::<CountRow>(sql, &QuerySettings::new())
        .await
        .expect("query the landing table");
    stream
        .next()
        .await
        .expect("one row")
        .expect("decode CountRow")
        .n
}

/// One push of every kind lands its content block and its descriptor block
/// in the landing table (issue #494 part 1b): two inserts, so two level-0
/// parts, with the rows the writer built and one `received_ms` shared by all
/// of them.
#[tokio::test]
async fn a_push_lands_its_content_block_and_its_descriptor_block() {
    skip_unless_live!();
    let (bootstrap, db, client, writer) =
        live_writer(pulsus_testkit::test_db("pulsus_write_it_landing_block")).await;

    let (labels, _) = LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]);
    let metric_name: Arc<str> = Arc::from("http_requests_total");
    // Issue #501: inside the retention, so the exemplar reaches its table.
    let exemplar_ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("post-epoch clock")
            .as_millis(),
    )
    .expect("present-day ms fits in i64")
        - 60_000;
    let batch = ParsedMetrics {
        samples: vec![MetricPoint {
            metric_name: metric_name.clone(),
            fingerprint: Fingerprint::from_raw(42),
            unix_milli: 1_000,
            value: 1.5,
        }],
        series: vec![SeriesRef {
            metric_name: metric_name.clone(),
            fingerprint: Fingerprint::from_raw(42),
            labels,
        }],
        metadata: vec![MetricMetadata {
            metric_name: metric_name.clone(),
            metric_type: "counter".to_string(),
            help: "help text".to_string(),
            unit: String::new(),
            updated_ns: 1,
        }],
        exemplars: vec![ExemplarPoint {
            metric_name: metric_name.clone(),
            fingerprint: Fingerprint::from_raw(42),
            unix_milli: exemplar_ms,
            value: 0.25,
            trace_id: std::array::from_fn(|i| i as u8 + 1),
            span_id: std::array::from_fn(|i| i as u8 + 17),
            labels: LabelSet::from_normalized([("a".to_string(), "b".to_string())]).0,
            histogram: false,
        }],
        ..Default::default()
    };

    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("flush settles within the test timeout")
        .expect("the landing block commits");
    writer.shutdown(Duration::from_secs(5)).await;

    // One part per insert, active or merged away: the content block and the
    // descriptor block.
    let inserts = count(
        &client,
        &format!(
            "SELECT countIf(level = 0) AS n FROM system.parts \
             WHERE database = '{db}' AND table = 'metric_landing'"
        ),
    )
    .await;
    assert_eq!(inserts, 2, "the push made two inserts into metric_landing");

    // Two registrations: the sample's bucket and the exemplar's.
    for (kind, want) in [(0u8, 1u64), (1, 0), (2, 2), (3, 1), (4, 1)] {
        let got = count(
            &client,
            &format!("SELECT count() AS n FROM {db}.metric_landing WHERE kind = {kind}"),
        )
        .await;
        assert_eq!(got, want, "kind {kind} rows in the landing block");
    }
    let stored = client
        .query_strings(
            &format!(
                "SELECT concat(toString(fingerprint), ' ', toString(unix_milli), ' ', \
                 toString(value), ' ', hex(trace_id), ' ', hex(span_id), ' ', labels) AS s \
                 FROM {db}.metric_exemplars"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read metric_exemplars");
    assert_eq!(
        stored,
        vec![format!(
            "42 {exemplar_ms} 0.25 0102030405060708090A0B0C0D0E0F10 1112131415161718 {{\"a\":\"b\"}}"
        )],
        "the view copies the kind-4 row into metric_exemplars, once"
    );
    let distinct_stamps = count(
        &client,
        &format!("SELECT uniqExact(received_ms) AS n FROM {db}.metric_landing"),
    )
    .await;
    assert_eq!(
        distinct_stamps, 1,
        "every row of one push carries the same stamp, so the block lies in one partition"
    );

    drop_database(&bootstrap, &db).await;
}

/// The writer's registration gate against a live server: two samples in the
/// same activity bucket for one series land exactly one kind-2 row, through
/// the whole path including the RowBinary encoding of the canonical label
/// JSON.
#[tokio::test]
async fn same_bucket_samples_land_exactly_one_registration_row() {
    skip_unless_live!();
    let (bootstrap, db, client, writer) =
        live_writer(pulsus_testkit::test_db("pulsus_write_it_landing_series")).await;

    let (labels, _) = LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]);
    let metric_name: Arc<str> = Arc::from("http_requests_total");
    let batch = ParsedMetrics {
        samples: vec![
            MetricPoint {
                metric_name: metric_name.clone(),
                fingerprint: Fingerprint::from_raw(42),
                unix_milli: 0,
                value: 1.0,
            },
            MetricPoint {
                metric_name: metric_name.clone(),
                fingerprint: Fingerprint::from_raw(42),
                unix_milli: 60_000, // the same 1h bucket as unix_milli = 0
                value: 2.0,
            },
        ],
        series: vec![SeriesRef {
            metric_name: metric_name.clone(),
            fingerprint: Fingerprint::from_raw(42),
            labels,
        }],
        ..Default::default()
    };

    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("flush settles")
        .expect("commits");
    writer.shutdown(Duration::from_secs(5)).await;

    let registrations = count(
        &client,
        &format!(
            "SELECT count() AS n FROM {db}.metric_landing \
             WHERE kind = 2 AND metric_name = '{metric_name}'"
        ),
    )
    .await;
    assert_eq!(
        registrations, 1,
        "two same-bucket samples for one series register exactly one row"
    );

    drop_database(&bootstrap, &db).await;
}

/// A fingerprint's labels cannot change across rows by construction —
/// `metric_fingerprint` is `hash(canonical label set)` and the writer
/// renders `labels` as deterministic canonical JSON, so a label change *is*
/// a different fingerprint. Proven through the product write path: two
/// samples for one series in two different activity buckets register two
/// rows, and the two carry byte-identical `labels` text.
#[tokio::test]
async fn registration_rows_for_one_fingerprint_carry_byte_identical_labels() {
    skip_unless_live!();
    let (bootstrap, db, client, writer) =
        live_writer(pulsus_testkit::test_db("pulsus_write_it_landing_labels")).await;

    let (labels, _) = LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]);
    let metric_name: Arc<str> = Arc::from("http_requests_total");
    let bucket = ACTIVITY_BUCKET_MS;
    let batch = ParsedMetrics {
        samples: vec![
            MetricPoint {
                metric_name: metric_name.clone(),
                fingerprint: Fingerprint::from_raw(4242),
                unix_milli: 0,
                value: 1.0,
            },
            MetricPoint {
                metric_name: metric_name.clone(),
                fingerprint: Fingerprint::from_raw(4242),
                unix_milli: bucket * 5, // a distinct activity bucket
                value: 2.0,
            },
        ],
        series: vec![SeriesRef {
            metric_name: metric_name.clone(),
            fingerprint: Fingerprint::from_raw(4242),
            labels,
        }],
        ..Default::default()
    };

    let wait = writer
        .admit_flush(&no_tenant(), batch, PushHeaders::default())
        .expect("queue has room");
    tokio::time::timeout(Duration::from_secs(10), wait)
        .await
        .expect("flush settles")
        .expect("commits");
    writer.shutdown(Duration::from_secs(5)).await;

    #[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
    struct LabelsRow {
        unix_milli: i64,
        labels: String,
    }
    let sql = format!(
        "SELECT unix_milli, labels FROM {db}.metric_landing \
         WHERE kind = 2 AND metric_name = '{metric_name}' AND fingerprint = 4242 \
         ORDER BY unix_milli"
    );
    let mut stream = client
        .query_stream::<LabelsRow>(&sql, &QuerySettings::new())
        .await
        .expect("query the landing table");
    let mut rows = Vec::new();
    while let Some(row) = stream.next().await {
        rows.push(row.expect("decode LabelsRow"));
    }

    assert_eq!(
        rows.len(),
        2,
        "two distinct activity buckets register two rows"
    );
    assert_eq!(
        rows[0].labels, rows[1].labels,
        "the same fingerprint's labels must be byte-identical across every registration \
         row (labels are immutable by construction — a change would be a different \
         fingerprint)"
    );

    drop_database(&bootstrap, &db).await;
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy)]
struct LogCounts {
    ended: u64,
    pending: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
struct PartRow {
    lo: u64,
    hi: u64,
    distinct: u64,
    rows: u64,
}

#[derive(
    Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord,
)]
struct SampleTuple {
    org_id: String,
    fingerprint: u64,
    unix_milli: i64,
    bits: u64,
}

/// **3a-L1 (issue #913 part 3a).** With merges stopped on `metric_samples`,
/// eight sync pushes `p0`-`p7` of ten samples each, on distinct series,
/// admitted before any worker takes one: four `metric_landing` inserts in
/// `system.query_log`, four `metric_samples` parts, each holding exactly
/// the series of pushes `p2k` and `p2k+1` for one `k`, and the stored
/// samples, counted with their multiplicity, exactly the 80 sent.
#[tokio::test]
async fn eight_metric_pushes_admitted_together_are_four_pairs() {
    skip_unless_live!();
    let (bootstrap, db, client, writer) =
        live_writer(pulsus_testkit::test_db("pulsus_write_it_landing_batched")).await;
    client
        .execute(
            &format!("SYSTEM STOP MERGES {db}.metric_samples"),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("stop merges");

    let ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("post-epoch clock")
            .as_millis(),
    )
    .expect("present-day ms fits in i64")
        - 60_000;
    // The run's start on the server's clock: the query log keeps earlier
    // runs' rows for this database name.
    let since_us = count(
        &client,
        "SELECT toUInt64(toUnixTimestamp64Micro(now64(6))) AS n",
    )
    .await;
    let (labels, _) = LabelSet::from_normalized([("job".to_string(), "checkout".to_string())]);
    let mut expected = Vec::new();
    let mut waits = Vec::new();
    for p in 0..8u64 {
        let metric_name: Arc<str> = Arc::from(format!("batched_{p}"));
        let mut batch = ParsedMetrics::default();
        for j in 0..10u64 {
            let raw = 5_000 + 10 * p + j;
            let fingerprint = Fingerprint::from_raw(u128::from(raw));
            let value = raw as f64 + 0.25;
            batch.samples.push(MetricPoint {
                metric_name: metric_name.clone(),
                fingerprint,
                unix_milli: ms,
                value,
            });
            batch.series.push(SeriesRef {
                metric_name: metric_name.clone(),
                fingerprint,
                labels: labels.clone(),
            });
            expected.push(SampleTuple {
                org_id: String::new(),
                fingerprint: raw,
                unix_milli: ms,
                bits: value.to_bits(),
            });
        }
        waits.push(
            writer
                .admit_flush(&no_tenant(), batch, PushHeaders::default())
                .expect("queue has room"),
        );
    }
    for wait in waits {
        tokio::time::timeout(Duration::from_secs(30), wait)
            .await
            .expect("flush settles")
            .expect("commits");
    }
    writer.shutdown(Duration::from_secs(5)).await;

    // Every landing insert of the run has its ending row before it is counted.
    let filter = format!(
        "current_database = '{db}' AND startsWith(query, 'INSERT INTO `metric_landing`') \
         AND query_start_time_microseconds >= fromUnixTimestamp64Micro(toInt64({since_us}))"
    );
    let settle = format!(
        "SELECT toUInt64(countIf(e)) AS ended, toUInt64(countIf(s AND NOT e)) AS pending \
         FROM (SELECT query_id, max(type = 'QueryStart') AS s, \
                 max(type IN ('QueryFinish', 'ExceptionWhileProcessing', \
                              'ExceptionBeforeStart')) AS e \
               FROM system.query_log WHERE {filter} GROUP BY query_id)"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        client
            .execute(
                "SYSTEM FLUSH LOGS",
                &QuerySettings::new(),
                pulsus_clickhouse::Idempotency::Idempotent,
            )
            .await
            .expect("flush the logs");
        let mut stream = client
            .query_stream::<LogCounts>(&settle, &QuerySettings::new())
            .await
            .expect("read the query log");
        let counts = stream.next().await.expect("one row").expect("decode");
        drop(stream);
        if counts.ended >= 1 && counts.pending == 0 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the query log did not settle: {counts:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let inserts = count(
        &client,
        &format!(
            "SELECT toUInt64(count()) AS n FROM system.query_log \
             WHERE {filter} AND type = 'QueryFinish'"
        ),
    )
    .await;
    assert_eq!(
        inserts, 4,
        "eight pushes admitted together are four inserts"
    );

    let mut parts = Vec::new();
    let sql = format!(
        "SELECT toUInt64(min(fingerprint)) AS lo, toUInt64(max(fingerprint)) AS hi, \
                toUInt64(uniqExact(fingerprint)) AS distinct, toUInt64(count()) AS rows \
         FROM {db}.metric_samples GROUP BY _part ORDER BY lo"
    );
    let mut stream = client
        .query_stream::<PartRow>(&sql, &QuerySettings::new())
        .await
        .expect("read the parts");
    while let Some(row) = stream.next().await {
        parts.push(row.expect("decode PartRow"));
    }
    drop(stream);
    let want: Vec<PartRow> = (0..4u64)
        .map(|k| PartRow {
            lo: 5_000 + 20 * k,
            hi: 5_000 + 20 * k + 19,
            distinct: 20,
            rows: 20,
        })
        .collect();
    assert_eq!(
        parts, want,
        "four parts, each exactly the series of pushes p2k and p2k+1"
    );

    let mut stored = Vec::new();
    let sql = format!(
        "SELECT org_id, toUInt64(fingerprint) AS fingerprint, toInt64(unix_milli) AS unix_milli, \
                reinterpretAsUInt64(value) AS bits \
         FROM {db}.metric_samples"
    );
    let mut stream = client
        .query_stream::<SampleTuple>(&sql, &QuerySettings::new())
        .await
        .expect("read the samples");
    while let Some(row) = stream.next().await {
        stored.push(row.expect("decode SampleTuple"));
    }
    drop(stream);
    stored.sort();
    expected.sort();
    assert_eq!(stored, expected, "every sample stored once, as sent");

    drop_database(&bootstrap, &db).await;
}

/// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
#[allow(dead_code)]
fn no_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("no header is the empty tenant")
}
