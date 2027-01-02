//! Issue #1043: what the check of a bill takes of memory does not grow with
//! its lines.
//!
//! A binary of its own, for its counting `#[global_allocator]`. It reads the
//! digests of twenty million lines, so run it with the release build, and a
//! ClickHouse at `PULSUS_TEST_CH_HOST` and `PULSUS_TEST_CH_HTTP_PORT`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test --release -p pulsus-write \
//!     --test costql_check_alloc -- --nocapture
//! ```

#[path = "support/costql_alloc.rs"]
mod costql_alloc;

use std::sync::Arc;
use std::time::Duration;

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::{ChClient, QuerySettings};
use pulsus_costql::bill;
use pulsus_costql::kind::CostQl;
use pulsus_delivery::catalogue::{ImportRow, PartRow, StepRow, import_attempts, parts_held};
use pulsus_delivery::create::ImportId;
use pulsus_delivery::import::ImportState;
use pulsus_write::ingest::delivery::{Checks, Committed};
use tokio::time::Instant;

use costql_alloc::{MIB, build, connect, count_from_here, drop_database, peak_beyond, run};

const TENANT: &str = "t1";
/// As many digests as one insert of a part brings.
const LINES_A_ROW: u64 = 16_384;

/// A committed bill of `parts` parts of `per_part` lines. The digest of each
/// line is 32 zero bytes.
async fn commit(
    client: &ChClient,
    tables: &CatalogueTables,
    (parts, per_part): (u64, u64),
    content_hash: &str,
) -> Committed<CostQl> {
    let content = serde_json::json!({
        "delivery_id": format!("of-{parts}"),
        "dataset": "CostAndUsage",
        "scope": ["A", "202611", "2026-11-15"],
        "correction_style": "replacement",
        "sequence": [1],
        "mapping_version": 1,
        "focus_version": "1.5",
        "format": "parquet",
        "rows_per_part": per_part,
        "part_count": parts,
        "row_count": parts * per_part,
        "content_hash": content_hash,
        "control_totals": {},
    })
    .to_string();
    let delivery = bill::delivery(content.as_bytes()).expect("a delivery");
    let id = ImportId {
        identity: delivery.identity(TENANT, "gcp-main"),
        attempt: 1,
    };
    macro_rules! put {
        ($table:literal, $row:expr) => {
            client
                .insert_block_with($table, &[$row], &QuerySettings::new())
                .await
                .expect("the row is stored")
        };
    }
    let import = ImportRow {
        tenant_id: TENANT.to_owned(),
        identity: id.identity.clone(),
        attempt: 1,
        source_id: "gcp-main".to_owned(),
        content_hash: content_hash.to_owned(),
        content,
        quarantine_reason: String::new(),
        validate_only: false,
        registered: vec!["A".to_owned()],
        created_at: 1_794_819_600_000,
        claim_id: 1,
    };
    let step = StepRow {
        tenant_id: TENANT.to_owned(),
        identity: id.identity.clone(),
        attempt: 1,
        step_number: 1,
        outcome: "committed".to_owned(),
        failures: Vec::new(),
        happened_at: 1_794_819_600_000,
        claim_id: 1,
    };
    put!("cost_imports", import);
    put!("cost_import_steps", step);
    for part in 1..=parts {
        let row = PartRow::<CostQl> {
            tenant_id: TENANT.to_owned(),
            identity: id.identity.clone(),
            attempt: 1,
            part,
            sha256: String::new(),
            bytes: 1,
            row_count: per_part,
            batch_id: (parts, part),
            summary: Vec::new(),
            faults: Vec::new(),
            faults_total: 0,
            held_at: 1_794_819_600_000,
            claim_id: 1,
        };
        put!("cost_import_parts", row);
        let before = (part - 1) * per_part;
        let digests = format!(
            "INSERT INTO cost_import_digests SELECT '{TENANT}', \
             toUUID('00000000-0000-{parts:04x}-0000-{part:012x}'), \
             {before} + number * {LINES_A_ROW} + 1, \
             repeat(char(0), 32 * least({LINES_A_ROW}, {per_part} - number * {LINES_A_ROW})), \
             now() FROM numbers(intDivOrZero({per_part} - 1, {LINES_A_ROW}) + 1) \
             SETTINGS max_threads = 1, max_block_size = 1"
        );
        run(client, &digests).await;
    }
    let attempts = import_attempts::<CostQl>(client, tables, TENANT, &id.identity).await;
    let attempt = attempts.expect("the attempts").pop().expect("the import");
    let held = parts_held(client, tables, TENANT, &id, &attempt, parts).await;
    Committed {
        tenant: TENANT.to_owned(),
        id,
        attempt,
        delivery,
        parts: held.expect("the parts"),
    }
}

/// The most that is allocated while the bill is checked, beyond what was
/// before it.
async fn peak_of(client: &ChClient, tables: &CatalogueTables, import: Committed<CostQl>) -> usize {
    let of_check = connect(&tables.database).await;
    let (identity, lines) = (import.id.identity.clone(), import.delivery.row_count);
    let began = Instant::now();
    let before = count_from_here();
    Arc::new(Checks::default()).carry_on(of_check, tables.clone(), import);
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let attempts = import_attempts::<CostQl>(client, tables, TENANT, &identity).await;
        let state = attempts.expect("the attempts")[0].state();
        if state != ImportState::Committed {
            assert_eq!(state, ImportState::Validated, "{lines} lines");
            break;
        }
        assert!(began.elapsed() < Duration::from_secs(60), "no verdict");
    }
    let peak = peak_beyond(before);
    eprintln!("{lines} lines: {peak} bytes, {:?}", began.elapsed());
    peak
}

/// T13.
#[tokio::test(flavor = "multi_thread")]
async fn memory_of_a_check() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    let database = pulsus_testkit::test_db("pulsus_costql_check_alloc");
    let (admin, tables) = build(&database).await;
    let client = connect(&database).await;
    let mut peaks = Vec::new();
    // The SHA-256 of 32 zero bytes a line, computed outside the code.
    for (size, content_hash) in [
        (
            (1, 100_000),
            "98f0d343e21e0f8f1b578a1f6c153bf605b689bc7da018716c9c08a29280ff56",
        ),
        (
            (20, 1_000_000),
            "6eb21d668a77c2f4bdea52e8951024c4ba9adcd4e6809030094fb19322736bf8",
        ),
    ] {
        let import = commit(&client, &tables, size, content_hash).await;
        peaks.push(peak_of(&client, &tables, import).await);
    }
    drop_database(&admin, &database).await;
    assert!(
        peaks[1] <= peaks[0] + 8 * MIB,
        "200 times the lines took {} bytes, and once {}",
        peaks[1],
        peaks[0]
    );
}
