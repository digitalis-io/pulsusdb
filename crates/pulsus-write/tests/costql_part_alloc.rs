//! Issue #1043: what a part of a bill takes of memory does not grow with its
//! lines.
//!
//! A binary of its own, for its counting `#[global_allocator]`. It stores a
//! million lines, so run it with the release build, and a ClickHouse at
//! `PULSUS_TEST_CH_HOST` and `PULSUS_TEST_CH_HTTP_PORT`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test --release -p pulsus-write \
//!     --test costql_part_alloc -- --nocapture
//! ```

#[path = "support/costql_alloc.rs"]
mod costql_alloc;

use std::fs::File;
use std::path::{Path, PathBuf};

use arrow_array::{RecordBatch, UInt64Array};
use axum::body::Body;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use pulsus_catalogue::canonical::sha256_hex;
use pulsus_catalogue::claim;
use pulsus_costql::bill;
use pulsus_costql::kind::CostQl;
use pulsus_costql::source::{Manifest, Registration};
use pulsus_delivery::catalogue::{Attempt, Import, new_batch_id};
use pulsus_delivery::create::ImportId;
use pulsus_delivery::sources::{ManifestRow, SourceRow};
use pulsus_write::ingest::delivery::places::Places;
use pulsus_write::ingest::delivery::{ArrivingPart, Destination, Intake, Limits};
use tokio::io::AsyncReadExt;
use tokio::time::Instant;

use costql_alloc::{MIB, build, connect, count_from_here, drop_database, peak_beyond, run};

const TENANT: &str = "t1";
const SOURCE: &str = "gcp-main";
const LINES: usize = 50_000;

/// A file of [`LINES`] lines, `times` over: the agent's own 69 columns.
fn write_part(path: &Path, times: usize) {
    let of_the_agent =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../pulsus-costql/tests/files/full69-1.parquet");
    let agent_file = File::open(of_the_agent).expect("the agent's file");
    let lines: RecordBatch = ParquetRecordBatchReaderBuilder::try_new(agent_file)
        .and_then(|reader| reader.build())
        .expect("a reader")
        .next()
        .expect("lines")
        .expect("lines");
    let taken: UInt64Array = (0..LINES)
        .map(|line| (line % lines.num_rows()) as u64)
        .collect();
    let columns = lines
        .columns()
        .iter()
        .map(|column| arrow_select::take::take(column, &taken, None).expect("lines"))
        .collect();
    let lines = RecordBatch::try_new(lines.schema(), columns).expect("the same columns");
    let properties = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .set_data_page_size_limit(32 << 10)
        .set_max_row_group_size(LINES)
        .build();
    let file = File::create(path).expect("create the part");
    let mut writer =
        ArrowWriter::try_new(file, lines.schema(), Some(properties)).expect("a writer");
    for _ in 0..times {
        writer.write(&lines).expect("write lines");
    }
    writer.close().expect("end the file");
}

/// The most that is allocated while the part is taken in, beyond what was
/// before it.
async fn peak_of(to: &Destination, intake: &Intake, path: &Path, lines: usize) -> usize {
    let sha256 = sha256_hex(&std::fs::read(path).expect("the part"));
    let delivery = serde_json::json!({
        "delivery_id": format!("of-{lines}"),
        "dataset": "CostAndUsage",
        "scope": ["A", "202611", "2026-11-15"],
        "correction_style": "replacement",
        "sequence": [1],
        "mapping_version": 1,
        "focus_version": "1.5",
        "format": "parquet",
        "rows_per_part": 1_000_000,
        "part_count": 1,
        "row_count": lines,
        "content_hash": "0".repeat(64),
        "control_totals": {},
    });
    let delivery = bill::delivery(delivery.to_string().as_bytes()).expect("a delivery");
    let identity = delivery.identity(TENANT, SOURCE);
    let id = format!("{identity}-1");
    let arriving = ArrivingPart {
        tenant: TENANT.to_owned(),
        id: ImportId::parse(&id).expect("an import's ID"),
        attempt: Attempt {
            identity: identity.clone(),
            attempt: 1,
            import: Import {
                source_id: SOURCE.to_owned(),
                content_hash: delivery.content_hash.clone(),
                content: String::new(),
                quarantine_reason: String::new(),
                registered: vec!["A".to_owned()],
                created_at: 1_794_819_600_000,
            },
            steps: Vec::new(),
            publications: None,
        },
        rows: delivery.rows_of(1).expect("the part"),
        delivery,
        part: 1,
        sha256,
        batch_id: new_batch_id().expect("random bits"),
        began: Instant::now(),
    };
    let file = tokio::fs::File::open(path).await.expect("the part");
    let chunks = futures::stream::unfold(file, |mut file| async {
        let mut chunk = vec![0; 64 << 10];
        match file.read(&mut chunk).await {
            Ok(0) => None,
            Ok(read) => {
                chunk.truncate(read);
                Some((Ok(chunk), file))
            }
            Err(failure) => Some((Err(failure), file)),
        }
    });
    let body = Body::from_stream(chunks);

    let began = Instant::now();
    let before = count_from_here();
    let received = intake.receive(to, arriving, body).await;
    let peak = peak_beyond(before);
    assert!(received.is_ok(), "{lines} lines: {received:?}");
    // A part with a fault is answered the same, but names no batch.
    let digests = lines * 32;
    let all_passed = format!(
        "SELECT throwIf(sum(length(digests)) != {digests}) FROM cost_import_digests \
         WHERE batch_id IN (SELECT batch_id FROM cost_import_parts WHERE identity = '{identity}')"
    );
    run(&to.client, &all_passed).await;
    eprintln!("{lines} lines: {peak} bytes, {:?}", began.elapsed());
    peak
}

/// T20.
#[tokio::test(flavor = "multi_thread")]
async fn memory_of_a_part() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    let database = pulsus_testkit::test_db("pulsus_costql_part_alloc");
    let (admin, tables) = build(&database).await;
    let to = Destination::new::<CostQl>(connect(&database).await, tables, None);
    register(&to).await;

    let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("costql-part-alloc");
    std::fs::create_dir_all(&folder).expect("a folder for the parts");
    let intake = Intake::within(
        Places::new(3, 8 << 30),
        folder.join("spool"),
        Limits::default(),
    );
    let mut peaks = Vec::new();
    for times in [1, 20] {
        let path = folder.join(format!("{times}.parquet"));
        write_part(&path, times);
        peaks.push(peak_of(&to, &intake, &path, times * LINES).await);
        std::fs::remove_file(&path).expect("remove the part");
    }
    drop_database(&admin, &database).await;
    assert!(
        peaks[1] <= peaks[0] + 8 * MIB,
        "20 times the lines took {} bytes, and once {}",
        peaks[1],
        peaks[0]
    );
}

/// The source, and the manifest by which the lines are read.
async fn register(to: &Destination) {
    let source = format!(
        r#"{{"source_id":"{SOURCE}","account_scope":["A"],"expected_coverage":{{"datasets":["CostAndUsage"],"within_hours":24}}}}"#
    );
    let source = SourceRow {
        tenant_id: TENANT.to_owned(),
        source_id: SOURCE.to_owned(),
        sha256: Registration::parse(source.as_bytes())
            .expect("a registration")
            .sha256,
        content: source,
        registered_at: 1_794_819_600_000,
        claim_id: claim::new_claim_id().expect("random bits"),
    };
    let manifest = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["export_time_us"]}"#;
    let manifest = ManifestRow {
        tenant_id: TENANT.to_owned(),
        source_id: SOURCE.to_owned(),
        mapping_version: 1,
        sha256: Manifest::parse(manifest.as_bytes())
            .expect("a manifest")
            .sha256,
        content: manifest.to_owned(),
        registered_at: 1_794_819_600_000,
        claim_id: claim::new_claim_id().expect("random bits"),
    };
    claim::claim(&to.client, &to.tables, source)
        .await
        .expect("the source");
    claim::claim(&to.client, &to.tables, manifest)
        .await
        .expect("the manifest");
}
