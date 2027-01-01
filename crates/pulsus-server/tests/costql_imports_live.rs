//! Issue #1043: a bill is created as an import and sent in parts, through
//! the binary over one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_imports_live
//! ```

#[path = "support/costql.rs"]
mod costql;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::io::Read;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use futures::StreamExt;
use pulsus_catalogue::canonical::sha256_hex;
use pulsus_catalogue::claim::{CatalogueTables, standing};
use pulsus_clickhouse::{ChClient, ChConnConfig, QuerySettings};
use pulsus_costql::bill;
use pulsus_costql::catalogue::{ManifestRow, SourceRow, list_sources, newest_manifest};
use pulsus_costql::delivery::ImportId;
use pulsus_costql::delivery::catalogue::{
    ImportRow, NO_BATCH, PartRow, StepRow, import_attempts, new_batch_id, newest_imports, part_key,
    parts_held,
};
use pulsus_costql::errors::CostError;
use pulsus_costql::part::encode::line_columns;
use pulsus_write::ingest::costql::places::Places;
use pulsus_write::ingest::costql::{ArrivingPart, Destination, Intake, Limits};
use serde_json::json;

use costql::{
    OTHER5, PUSH5, Reply, Server, Statements, agent_file, agent_manifest, answer, delivery,
    envelope, lines_file, run, send, source, texts, view, with,
};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

/// The delivery ID the cost agent makes for [`PUSH5`].
const DELIVERY: &str = "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687";
/// Its import for `t1` and for `t2`, computed outside the code.
const OF_T1: &str = "40c89f1246805bcf90c313cc3fb2e958-1";
const OF_T2: &str = "887ff0a44532cd7d975aaec567820c35-1";

const LINES: &str = "focus_rows_CostAndUsage";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

/// A PulsusDB whose ClickHouse is at `address`, `host:port`.
fn spawn_at(port: u16, database: &ScopedDb, address: &str) -> Server {
    Server::spawn(
        port,
        &[
            ("CLICKHOUSE_SERVERS", address),
            ("CLICKHOUSE_DB", database.name()),
        ],
    )
}

fn clickhouse_address() -> String {
    format!("{}:{}", live_db::ch_host(), live_db::ch_http_port())
}

fn spawn(port: u16, database: &ScopedDb) -> Server {
    spawn_at(port, database, &clickhouse_address())
}

async fn client(database: &ScopedDb) -> ChClient {
    ChClient::new(live_db::conn_config(database.name()))
        .await
        .expect("connect to the test database")
}

fn tables(database: &ScopedDb) -> CatalogueTables {
    CatalogueTables {
        database: database.name().to_owned(),
        cluster: None,
        insert_quorum: 0,
        log_comment: None,
    }
}

/// What holds for every part of `import`, in SQL.
fn of_import(tenant: &str, import: &str) -> String {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    format!("tenant_id = '{tenant}' AND identity = '{identity}' AND attempt = {attempt}")
}

/// The one value of `expression` over `rest`, as a text.
async fn value(client: &ChClient, expression: &str, rest: &str) -> String {
    let sql = format!("SELECT toString({expression}) AS s {rest}");
    texts(client, &sql).await.concat()
}

/// The lines stored under the batches that `import`'s parts name: how many,
/// and how many different ones.
async fn lines_held(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "(count(), uniqExact(row_ordinal))",
        &format!(
            "FROM {LINES} WHERE tenant_id = '{tenant}' \
             AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held})"
        ),
    )
    .await
}

/// The rows of `import` in `cost_import_parts`.
async fn part_rows(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "count()",
        &format!("FROM cost_import_parts WHERE {held}"),
    )
    .await
}

/// The SHA-256 of the digests of `import`'s lines, in order.
async fn content_hash(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "lower(hex(SHA256(arrayStringConcat(groupArray(digests)))))",
        &format!(
            "FROM (SELECT digests FROM cost_import_digests WHERE tenant_id = '{tenant}' \
             AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held}) \
             ORDER BY first_row)"
        ),
    )
    .await
}

/// Every stored column of every line of `import` against ClickHouse's own
/// reading of the files it came in.
async fn assert_lines_are(
    client: &ChClient,
    database: &ScopedDb,
    (tenant, import): (&str, &str),
    files: &[&str],
) {
    run(client, "DROP TABLE IF EXISTS as_read").await;
    run(
        client,
        &format!(
            "CREATE TABLE as_read ENGINE = Memory AS \
             SELECT *, CAST(NULL AS Nullable(String)) AS x_AgentRule FROM {LINES} LIMIT 0"
        ),
    )
    .await;
    for file in files {
        let path = format!("/?database={database}&query=INSERT+INTO+as_read+FORMAT+Parquet");
        let mut reply = String::new();
        send(
            live_db::ch_http_port(),
            "POST",
            &path,
            &[],
            agent_file(file),
        )
        .read_to_string(&mut reply)
        .expect("ClickHouse's answer");
        assert!(reply.starts_with("HTTP/1.1 200"), "{file}: {reply}");
    }
    let columns = line_columns();
    let specified = columns[4..columns.len() - 2].join(", ");
    assert_eq!(specified.split(", ").count(), 69);
    let held = of_import(tenant, import);
    let stored = texts(
        client,
        &format!(
            "SELECT toString((extensions, {specified})) AS s FROM {LINES} \
             WHERE tenant_id = '{tenant}' AND source_id = 'gcp-main' \
             AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held}) \
             ORDER BY row_ordinal"
        ),
    )
    .await;
    let as_read = texts(
        client,
        &format!(
            "SELECT toString((if(x_AgentRule IS NULL, map(), \
             map('x_AgentRule', assumeNotNull(x_AgentRule))), {specified})) AS s \
             FROM as_read SETTINGS max_threads = 1"
        ),
    )
    .await;
    assert!(!as_read.is_empty(), "{files:?}");
    assert_eq!(stored, as_read, "{tenant}, {files:?}");
}

/// What a part's row says of its lines' sums, in units of the 12th place.
async fn totals(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "totals",
        &format!("FROM cost_import_parts WHERE {held}"),
    )
    .await
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_arrives() {
    skip_unless_live!();
    let port = 31_060;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_arrives"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    let client = client(&database).await;
    let mut sent = Statements::default();
    for tenant in ["t1", "t2"] {
        server.with_source(tenant);
    }
    assert_eq!(server.health("t1"), [("gcp-main".into(), "none".into())]);

    // §1, for t1, and for t2 other lines under the same IDs.
    let of_t1 = delivery(DELIVERY, PUSH5, 5, 1_000_000);
    let of_t2 = delivery(DELIVERY, OTHER5, 5, 1_000_000);
    for (tenant, body, import) in [("t1", &of_t1, OF_T1), ("t2", &of_t2, OF_T2)] {
        let created = sent.of(server.create(tenant, body), 201, 5, "a new create");
        assert_eq!(
            created.body,
            view(Some(import), "receiving", 1_000_000, &[], None)
        );
    }
    assert_eq!(
        server.health("t1"),
        [("gcp-main".into(), "receiving".into())]
    );
    for (tenant, import, file, hash, sums) in [
        ("t1", OF_T1, "push5-1", PUSH5, "{'USD':(11.6915,18.8915)}"),
        ("t2", OF_T2, "other5-1", OTHER5, "{'USD':(16.25,15)}"),
    ] {
        let part = server.part(tenant, import, 1, &agent_file(file));
        let part = sent.of(part, 200, 8, "a new part");
        assert_eq!(part.body, r#"{"part":1}"#);
        let shown = sent.of(server.import(tenant, import), 200, 2, "the import");
        let with_part = view(Some(import), "receiving", 1_000_000, &[1], None);
        assert_eq!(shown.body, with_part);
        assert_lines_are(&client, &database, (tenant, import), &[file]).await;
        assert_eq!(content_hash(&client, tenant, import).await, hash);
        assert_eq!(totals(&client, tenant, import).await, sums);
    }
    let again = sent.of(server.create("t1", &of_t1), 200, 2, "a repeated create");
    assert_eq!(
        again.body,
        view(Some(OF_T1), "receiving", 1_000_000, &[1], None)
    );

    // Another tenant's import.
    for reply in [
        server.import("t2", OF_T1),
        server.part("t2", OF_T1, 1, &agent_file("push5-1")),
    ] {
        let reply = sent.of(reply, 404, 1, "another tenant's import");
        assert_eq!(
            reply.body,
            envelope("not_found", &format!("no import {OF_T1}"))
        );
    }

    // Three parts, and a stop after the first.
    for (tenant, hash, files) in [("t1", PUSH5, "push5by2"), ("t2", OTHER5, "other5by2")] {
        let parts = [1, 2, 3].map(|part| format!("{files}-{part}"));
        let body = delivery("by-twos", hash, 5, 2);
        let import = import_of(&server.create(tenant, &body), 201);
        let send = |part: usize| server.part(tenant, &import, part, &agent_file(&parts[part - 1]));
        sent.of(send(1), 200, 8, "part 1");
        let again = sent.of(server.create(tenant, &body), 200, 2, "the create again");
        assert_eq!(again.body, view(Some(&import), "receiving", 2, &[1], None));
        sent.of(send(2), 200, 8, "part 2");
        sent.of(send(3), 200, 8, "part 3");
        sent.of(send(2), 200, 2, "part 2 again");
        let other = server.part(tenant, &import, 2, &agent_file(&parts[0]));
        let other = sent.of(other, 409, 2, "part 2 with other bytes");
        assert_eq!(
            other.body,
            envelope(
                "conflict",
                "IDEMPOTENCY_CONFLICT: part 2 is held with another SHA-256"
            )
        );
        let shown = sent.of(server.import(tenant, &import), 200, 2, "all three");
        assert_eq!(
            shown.body,
            view(Some(&import), "receiving", 2, &[1, 2, 3], None)
        );
        let files = parts.each_ref().map(String::as_str);
        assert_lines_are(&client, &database, (tenant, &import), &files).await;
        assert_eq!(content_hash(&client, tenant, &import).await, hash);
    }

    // Every column filled, and the sums of seven lines in four currencies.
    let all_columns = delivery("full69", &"0".repeat(64), 4, 1000);
    let all_columns = import_of(&server.create("t1", &all_columns), 201);
    let part = server.part("t1", &all_columns, 1, &agent_file("full69-1"));
    sent.of(part, 200, 8, "every column filled");
    assert_lines_are(&client, &database, ("t1", &all_columns), &["full69-1"]).await;
    let seven = delivery("totals7", &"0".repeat(64), 7, 1000);
    let seven = import_of(&server.create("t1", &seven), 201);
    let part = server.part("t1", &seven, 1, &agent_file("totals7-1"));
    sent.of(part, 200, 8, "seven lines");
    assert_eq!(
        totals(&client, "t1", &seven).await,
        "{'':(7,7),'EUR':(3.25,-1.25),\
         'JPY':(199999999999999999999999999.999999999998,2),'USD':(10.25,10.5)}"
    );

    // A part has no limit of 1 MiB; a create has.
    let large = delivery("large", &"0".repeat(64), 1, 1);
    let large = import_of(&server.create("t1", &large), 201);
    let reply = server.part("t1", &large, 1, &vec![0; 3 << 20]);
    assert_eq!(reply.status, 200, "{}", reply.body);
    let padded = with(&of_t1, json!({"delivery_id": " ".repeat(1 << 20)}));
    assert_eq!(server.create("t1", &padded).status, 413);

    let listed = sent.of(server.sources("t2"), 200, 2, "the list");
    assert!(listed.body.contains(r#""import_state":"receiving""#));
    sent.assert_sent(&client, database.name()).await;

    each_statement_gives_each_tenant_its_own(&client, &tables(&database)).await;
}

/// The ID of the import that a create with `status` answered.
fn import_of(reply: &Reply, status: u16) -> String {
    assert_eq!(reply.status, status, "{}", reply.body);
    let body: serde_json::Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    body["import_id"]
        .as_str()
        .expect("an import's ID")
        .to_owned()
}

/// The same identity, source and attempt under two tenants.
async fn each_statement_gives_each_tenant_its_own(client: &ChClient, tables: &CatalogueTables) {
    let id = ImportId {
        identity: "a".repeat(32),
        attempt: 1,
    };
    let (source_id, version) = ("gcp-same".to_owned(), 1);
    for (own, tenant) in [(3, "s1"), (4, "s2")] {
        let tenant_id = tenant.to_owned();
        let identity = id.identity.clone();
        let insert = QuerySettings::new();
        let source = SourceRow {
            tenant_id: tenant_id.clone(),
            source_id: source_id.clone(),
            sha256: tenant.to_owned(),
            content: tenant.to_owned(),
            registered_at: own,
            claim_id: own as u128,
        };
        let manifest = ManifestRow {
            tenant_id: tenant_id.clone(),
            source_id: source_id.clone(),
            mapping_version: version,
            sha256: tenant.to_owned(),
            content: tenant.to_owned(),
            registered_at: own,
            claim_id: own as u128,
        };
        let import = ImportRow {
            tenant_id: tenant_id.clone(),
            identity: identity.clone(),
            attempt: 1,
            source_id: source_id.clone(),
            content_hash: tenant.to_owned(),
            content: tenant.to_owned(),
            quarantine_reason: tenant.to_owned(),
            validate_only: false,
            created_at: own,
            claim_id: own as u128,
        };
        let step = StepRow {
            tenant_id: tenant_id.clone(),
            identity: identity.clone(),
            attempt: 1,
            step_number: 1,
            outcome: tenant.to_owned(),
            happened_at: own,
            claim_id: own as u128,
        };
        let part = PartRow {
            tenant_id,
            identity,
            attempt: 1,
            part: 1,
            sha256: tenant.to_owned(),
            bytes: 1,
            row_count: 1,
            batch_id: NO_BATCH,
            totals: Vec::new(),
            faults: Vec::new(),
            faults_total: own as u64,
            held_at: own,
            claim_id: own as u128,
        };
        macro_rules! put {
            ($table:literal, $row:expr) => {
                client
                    .insert_block_with($table, &[$row], &insert)
                    .await
                    .expect("the row is stored")
            };
        }
        put!("cost_sources", source);
        put!("cost_manifests", manifest);
        put!("cost_imports", import);
        put!("cost_import_steps", step);
        put!("cost_import_parts", part);
    }
    for (own, tenant) in [(3, "s1"), (4, "s2")] {
        let attempts = import_attempts(client, tables, tenant, &id.identity).await;
        let attempts = attempts.expect("the attempts");
        assert_eq!(attempts.len(), 1, "{tenant}");
        assert_eq!(attempts[0].import.content, tenant);
        assert_eq!(attempts[0].first_step, tenant);
        let parts = parts_held(client, tables, tenant, &id).await;
        let parts = parts.expect("the parts");
        assert_eq!(parts.len(), 1, "{tenant}");
        assert_eq!(parts[0].faults_total(), own);
        let newest = newest_manifest(client, tables, tenant, &source_id, version).await;
        assert_eq!(newest.expect("the manifest").named_manifest(), Some(tenant));
        let listed = list_sources(client, tables, tenant).await;
        let listed = listed.expect("the sources");
        assert_eq!(listed.len(), 1, "{tenant}");
        assert_eq!(listed[0].standing, (tenant.to_owned(), own as i64));
        let newest = newest_imports(client, tables, tenant).await;
        let newest = newest.expect("the newest imports");
        assert_eq!(newest.len(), 1, "{tenant}");
        assert_eq!(
            newest[0].state(),
            pulsus_costql::delivery::import::ImportState::Quarantined {
                reason: tenant.to_owned()
            }
        );

        let mut key = part_key(tenant, &id, 1);
        let part = standing::<PartRow>(client, tables, &key).await;
        let part = part.expect("the part").expect("a row").standing;
        assert_eq!(part, (tenant.to_owned(), 1, own));
        let step = standing::<StepRow>(client, tables, &key).await;
        let step = step.expect("the step").expect("a row").standing;
        assert_eq!(step, (tenant.to_owned(), own as i64));
        key.truncate(3);
        let import = standing::<ImportRow>(client, tables, &key).await;
        let import = import.expect("the import").expect("a row").standing;
        let text = || tenant.to_owned();
        assert_eq!(import, (text(), text(), text(), own as i64));
    }
}

/// T12.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_has_one_answer() {
    skip_unless_live!();
    let port = 31_061;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_creates"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    let client = client(&database).await;
    server.with_source("t1");
    server.with_source("t2");
    let other = server.register("t2", &source("gcp-theirs", 24));
    assert_eq!(other.status, 201, "{}", other.body);
    let conflict = |per_part| {
        view(
            None,
            "quarantined",
            per_part,
            &[],
            Some("sequence_conflict"),
        )
    };
    let refused = |reply: Reply, error: &str| {
        assert_eq!(reply.status, 400, "{}", reply.body);
        assert_eq!(reply.body, envelope("bad_data", error));
    };

    // C7 and C6, before anything is there.
    let first = delivery("first", PUSH5, 5, 1_000_000);
    let two_elements = with(&first, json!({"sequence": [1, 2]}));
    refused(
        server.create("t1", &two_elements),
        "sequence: must have 3 elements, the manifest's sequence_elements",
    );
    let of_two = with(&first, json!({"mapping_version": 2}));
    refused(
        server.create("t1", &of_two),
        "mapping_version: version 2 is not registered",
    );
    let import = import_of(&server.create("t1", &first), 201);
    let old = delivery("old", PUSH5, 5, 1_000_000);

    // A newer manifest, and nothing of `first` changes.
    for tenant in ["t1", "t2"] {
        let reply = server.register_manifest(tenant, "gcp-main", 3);
        assert_eq!(reply.status, 201, "{}", reply.body);
    }
    let by_thousands = with(&first, json!({"rows_per_part": 1000}));
    let again = server.create("t1", &by_thousands);
    assert_eq!(again.status, 200);
    assert_eq!(
        again.body,
        view(Some(&import), "receiving", 1_000_000, &[], None)
    );
    let changed = with(&by_thousands, json!({"content_hash": OTHER5}));
    let changed = server.create("t1", &changed);
    assert_eq!((changed.status, changed.body), (409, conflict(1000)));

    // C4, C5, and C6 below the newest.
    let stale = server.create("t1", &old);
    let stale_import = import_of(&stale, 409);
    let quarantined = view(
        Some(&stale_import),
        "quarantined",
        1_000_000,
        &[],
        Some("stale_sequence"),
    );
    assert_eq!(stale.body, quarantined);
    let again = server.create("t1", &old);
    assert_eq!((again.status, again.body), (200, quarantined));
    refused(
        server.create(
            "t1",
            &with(&old, json!({"delivery_id": "two", "mapping_version": 2})),
        ),
        "mapping_version: version 2 is not registered",
    );

    // C14 to C17: a validation registers nothing and stores no line.
    let of_nine = with(&agent_manifest(9), json!({"scope_keys": ["a", "b", "c"]}));
    let validation = with(
        &delivery("check", PUSH5, 5, 1_000_000),
        json!({"mapping_version": 9, "validate_only": true, "manifest": of_nine}),
    );
    let checked = import_of(&server.create("t1", &validation), 201);
    let renamed = with(&validation, json!({"delivery_id": "check-again"}));
    assert_eq!(import_of(&server.create("t1", &renamed), 200), checked);
    let edited = with(&of_nine, json!({"resource_id": {"unique": true}}));
    let edited = with(&validation, json!({"manifest": edited}));
    let other_hash = with(&validation, json!({"content_hash": OTHER5}));
    for of_its_own in [edited, other_hash] {
        assert_ne!(import_of(&server.create("t1", &of_its_own), 201), checked);
    }
    let part = server.part("t1", &checked, 1, &agent_file("push5-1"));
    assert_eq!(part.status, 200, "{}", part.body);
    assert_eq!(content_hash(&client, "t1", &checked).await, PUSH5);
    assert_eq!(
        totals(&client, "t1", &checked).await,
        "{'USD':(11.6915,18.8915)}"
    );
    for (rows, from) in [
        ("0", format!("FROM {LINES}")),
        (
            "0",
            "FROM cost_manifests WHERE mapping_version = 9".to_owned(),
        ),
    ] {
        assert_eq!(value(&client, "count()", &from).await, rows, "{from}");
    }
    let production = delivery("check", PUSH5, 5, 1_000_000);
    let production = with(&production, json!({"mapping_version": 3}));
    assert_ne!(import_of(&server.create("t1", &production), 201), checked);

    // C18.
    for source_id in ["gcp-none", "gcp-theirs"] {
        let reply = server.create_of("t1", source_id, &first);
        assert_eq!(reply.status, 404, "{}", reply.body);
        let error = format!("no source {source_id}");
        assert_eq!(reply.body, envelope("not_found", &error));
    }

    // The same for t2, whose `first` is its own.
    let of_t2 = with(&first, json!({"content_hash": OTHER5}));
    let of_t2 = server.create("t2", &of_t2);
    assert_ne!(import_of(&of_t2, 409), import);
}

const LONG_AGO: &str = "toDateTime64('2020-01-01 00:00:00', 3, 'UTC')";

/// Puts an import of `delivery` there as if it had been created in 2020.
async fn put_old_import(
    client: &ChClient,
    tenant: &str,
    delivery: &serde_json::Value,
    quarantine_reason: &str,
) -> String {
    let content = delivery.to_string();
    let parsed = bill::delivery(content.as_bytes()).expect("a delivery");
    let identity = parsed.identity(tenant, "gcp-main");
    run(
        client,
        &format!(
            "INSERT INTO cost_imports SELECT '{tenant}', '{identity}', 1, 'gcp-main', '{}', \
             '{content}', '{quarantine_reason}', false, {LONG_AGO}, 1",
            parsed.content_hash
        ),
    )
    .await;
    format!("{identity}-1")
}

/// T13.
#[tokio::test(flavor = "multi_thread")]
async fn an_import_expires() {
    skip_unless_live!();
    let port = 31_062;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_expires"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    let client = client(&database).await;
    server.with_source("t1");
    server.with_source("t2");
    let health = |tenant: &str| server.health(tenant)[0].1.clone();

    let waited = delivery("waited", PUSH5, 5, 1_000_000);
    let import = put_old_import(&client, "t1", &waited, "").await;
    let of_t2 = put_old_import(&client, "t2", &waited, "").await;
    let (identity, _) = import.split_once('-').expect("an import's ID");
    run(
        &client,
        &format!(
            "INSERT INTO cost_import_parts SELECT 't1', '{identity}', 1, 1, 's', 1, 5, \
             generateUUIDv4(), [], [], 0, {LONG_AGO}, 1"
        ),
    )
    .await;
    assert_eq!(health("t1"), "receiving");
    let expired = |import: &str| view(Some(import), "failed", 1_000_000, &[], Some("expired"));
    let shown = server.import("t1", &import);
    assert_eq!((shown.status, shown.body), (200, expired(&import)));
    assert_eq!(health("t1"), "failed");
    assert_eq!(health("t2"), "receiving");

    let part = server.part("t1", &import, 1, &agent_file("push5-1"));
    let text = format!("VERSION_CONFLICT: import {import} has expired; create it again");
    assert_eq!((part.status, part.body), (409, envelope("conflict", &text)));
    let second = import.replace("-1", "-2");
    let second_view = view(Some(&second), "receiving", 1_000_000, &[], None);
    for status in [201, 200] {
        let created = server.create("t1", &waited);
        assert_eq!((created.status, &created.body), (status, &second_view));
    }
    let other = with(&waited, json!({"content_hash": OTHER5}));
    assert_eq!(server.create("t1", &other).status, 409);

    // Of t2, the part is the first to find it so.
    let part = server.part("t2", &of_t2, 1, &agent_file("push5-1"));
    assert_eq!(part.status, 409, "{}", part.body);
    let shown = server.import("t2", &of_t2);
    assert_eq!((shown.status, shown.body), (200, expired(&of_t2)));

    // Twenty at once.
    let at_once = delivery("at-once", PUSH5, 5, 1_000_000);
    let first = put_old_import(&client, "t1", &at_once, "").await;
    let statuses = std::thread::scope(|scope| {
        let creates: Vec<_> = (0..20)
            .map(|_| scope.spawn(|| server.create("t1", &at_once)))
            .collect();
        let replies = creates.into_iter().map(|create| {
            let reply = create.join().expect("a create");
            assert_eq!(import_of(&reply, reply.status), first.replace("-1", "-2"));
            reply.status
        });
        let mut statuses: Vec<u16> = replies.collect();
        statuses.sort_unstable();
        statuses
    });
    assert_eq!(statuses, [[200; 19].as_slice(), &[201]].concat());

    // A newer manifest since, and an import that was quarantined.
    let stale = delivery("stale", PUSH5, 5, 1_000_000);
    let first = put_old_import(&client, "t1", &stale, "").await;
    let held_back = delivery("held-back", PUSH5, 5, 1_000_000);
    let quarantined = put_old_import(&client, "t1", &held_back, "stale_sequence").await;
    assert_eq!(server.register_manifest("t1", "gcp-main", 2).status, 201);
    let created = server.create("t1", &stale);
    let stale_view = |import: &str| {
        view(
            Some(import),
            "quarantined",
            1_000_000,
            &[],
            Some("stale_sequence"),
        )
    };
    assert_eq!(
        (created.status, created.body),
        (409, stale_view(&first.replace("-1", "-2")))
    );
    assert_eq!(health("t1"), "quarantined");
    let shown = server.import("t1", &quarantined);
    assert_eq!((shown.status, shown.body), (200, stale_view(&quarantined)));

    // Neither a validation nor a conflict is the source's newest import.
    let validation = with(
        &delivery("check", PUSH5, 5, 1_000_000),
        json!({"validate_only": true, "manifest": agent_manifest(1)}),
    );
    assert_eq!(server.create("t1", &validation).status, 201);
    assert_eq!(server.create("t1", &other).status, 409);
    assert_eq!(health("t1"), "quarantined");

    let steps = value(
        &client,
        "(count(), uniqExact((tenant_id, identity, attempt)), groupUniqArray(outcome))",
        "FROM cost_import_steps",
    )
    .await;
    assert_eq!(steps, "(4,4,['expired'])");
}

/// T16.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_refused() {
    skip_unless_live!();
    let port = 31_063;
    let port_without = 31_064;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_refused"))
        .await
        .with_cost_tables()
        .await;
    let server = spawn(port, &database);
    let client = client(&database).await;
    server.with_source("t1");
    server.with_source("t2");
    let file = agent_file("push5-1");
    let sha256 = sha256_hex(&file);

    let held = import_of(
        &server.create("t1", &delivery("held", PUSH5, 5, 1_000_000)),
        201,
    );
    let held_part = server.part("t1", &held, 1, &file);
    assert_eq!(held_part.status, 200, "{}", held_part.body);
    let new = import_of(
        &server.create("t1", &delivery("new", PUSH5, 5, 1_000_000)),
        201,
    );
    let of_t2 = import_of(
        &server.create("t2", &delivery("of-t2", PUSH5, 5, 1_000_000)),
        201,
    );
    let empty = with(
        &delivery("empty", PUSH5, 1, 1000),
        json!({"row_count": 0, "part_count": 0}),
    );
    let empty = import_of(&server.create("t1", &empty), 201);
    assert_eq!(server.register_manifest("t1", "gcp-main", 2).status, 201);
    let stale = import_of(
        &server.create("t1", &delivery("stale", PUSH5, 5, 1_000_000)),
        409,
    );

    // Each is answered although no byte of the body comes.
    let unsent =
        |import: &str, part: &str| answer(server.begin_part("t1", import, part, &file, &sha256, 0));
    let only_one = "part: must be 1 to 1";
    for (import, part, status, error_type, error) in [
        (
            of_t2.as_str(),
            "1",
            404,
            "not_found",
            format!("no import {of_t2}"),
        ),
        ("40c8-1", "1", 404, "not_found", "no import 40c8-1".into()),
        (&new, "0", 400, "bad_data", only_one.into()),
        (&new, "01", 400, "bad_data", only_one.into()),
        (&new, "2", 400, "bad_data", only_one.into()),
        (
            &empty,
            "1",
            400,
            "bad_data",
            "part: this import has no parts".into(),
        ),
        (
            &stale,
            "1",
            409,
            "conflict",
            format!("VERSION_CONFLICT: import {stale} is quarantined"),
        ),
    ] {
        let reply = unsent(import, part);
        assert_eq!(reply.status, status, "{import}, {part}: {}", reply.body);
        assert_eq!(reply.body, envelope(error_type, &error));
    }

    // Another body than the header says, on a new part and on a held one.
    let others = agent_file("other5-1");
    let is = format!(
        "X-Pulsus-Part-SHA256: the body's SHA-256 is {}",
        sha256_hex(&others)
    );
    for import in [&new, &held] {
        let reply = server.part_named("t1", import, 1, &others, &sha256);
        assert_eq!(
            (reply.status, reply.body),
            (400, envelope("bad_data", &is)),
            "{import}"
        );
    }

    // The limit of the size, as the body arrives and by its header; and a
    // folder that cannot be made.
    let folder = TestFolder::new("refused");
    let limits = Limits {
        bytes: 1 << 20,
        ..Limits::default()
    };
    let intake = |folder: PathBuf| Intake::within(Places::new(3, 8 << 30), folder, limits.clone());
    let to = destination(&database, &clickhouse_address()).await;
    let too_large = vec![0; (1 << 20) + 1];
    let in_chunks = futures::stream::iter(
        too_large
            .chunks(1 << 16)
            .map(|chunk| Ok::<_, std::io::Error>(Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>(),
    );
    for body in [Body::from(too_large.clone()), Body::from_stream(in_chunks)] {
        let refused = intake(folder.0.clone())
            .receive(&to, arriving(&to, "t1", &new, 1, &too_large).await, body)
            .await;
        assert_eq!(
            told(refused),
            "413 the part is over 1048576 bytes; send fewer rows per part"
        );
    }
    let in_the_way = folder.0.join("a-file");
    std::fs::write(&in_the_way, "").expect("a file");
    let refused = intake(in_the_way.clone())
        .receive(
            &to,
            arriving(&to, "t1", &new, 1, &file).await,
            Body::from(file.clone()),
        )
        .await;
    assert_eq!(
        told(refused),
        "503 SOURCE_UNAVAILABLE: cannot write the part to disk; send it again"
    );
    std::fs::remove_file(&in_the_way).expect("the file is removed");
    assert_eq!(folder.files(), 0);
    assert_eq!(
        std::fs::read_dir("./spool/costql").map_or(0, |files| files.count()),
        0
    );

    assert_eq!(part_rows(&client, "t1", &new).await, "0");
    assert_eq!(part_rows(&client, "t1", &held).await, "1");
    assert_eq!(content_hash(&client, "t1", &held).await, PUSH5);

    // A database without the cost tables.
    let without = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_costql_imports_it_no_tables",
    ))
    .await;
    let server = spawn(port_without, &without);
    for reply in [
        server.create("t1", &delivery("first", PUSH5, 5, 1_000_000)),
        server.import("t1", OF_T1),
        server.import("t1", "40c8-1"),
        server.part("t1", OF_T1, 1, &file),
    ] {
        assert_eq!(reply.status, 503, "{}", reply.body);
        assert_eq!(
            reply.body,
            envelope(
                "unavailable",
                "SOURCE_UNAVAILABLE: this database was built without CostQL"
            )
        );
    }
}

/// A folder of this test's own, removed with it.
struct TestFolder(PathBuf);

impl TestFolder {
    fn new(name: &str) -> Self {
        let name = format!("costql-imports-{}-{name}", std::process::id());
        let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        std::fs::create_dir_all(&folder).expect("a folder");
        TestFolder(folder)
    }

    fn files(&self) -> usize {
        std::fs::read_dir(&self.0).expect("the folder").count()
    }
}

impl Drop for TestFolder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Where an [`Intake`] of the test's own sends parts.
async fn destination(database: &ScopedDb, address: &str) -> Destination {
    let (server, port) = address.rsplit_once(':').expect("host:port");
    let client = ChClient::new(ChConnConfig {
        server: server.to_owned(),
        http_port: port.parse().expect("a port"),
        ..live_db::conn_config(database.name())
    })
    .await
    .expect("connect to the test database");
    Destination::new(client, tables(database), None)
}

/// A part as the route hands it to the intake.
async fn arriving(
    to: &Destination,
    tenant: &str,
    import: &str,
    part: u64,
    file: &[u8],
) -> ArrivingPart {
    let id = ImportId::parse(import).expect("an import's ID");
    let attempts = import_attempts(&to.client, &to.tables, tenant, &id.identity).await;
    let attempt = attempts.expect("the attempts").pop().expect("the import");
    let delivery = bill::delivery(attempt.import.content.as_bytes()).expect("the delivery");
    ArrivingPart {
        tenant: tenant.to_owned(),
        id,
        source_id: attempt.import.source_id,
        rows: delivery.rows_of(part).expect("the part"),
        delivery,
        part,
        sha256: sha256_hex(file),
        batch_id: new_batch_id().expect("random bits"),
        began: tokio::time::Instant::now(),
    }
}

/// The status and the text a part is answered.
fn told(received: Result<(), CostError>) -> String {
    match received {
        Ok(()) => "200".to_owned(),
        Err(refused) => format!("{} {}", refused.answer().status, refused.text()),
    }
}

/// T17, the faults on the way to ClickHouse: U8 to U11, U17, C10 and C19 to
/// C22. X stands behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_is_cut_off() {
    skip_unless_live!();
    let port_x = 31_065;
    let port_y = 31_066;
    let port_gone = 31_067;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_cut_off"))
        .await
        .with_cost_tables()
        .await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server_x = spawn_at(port_x, &database, &proxy.address.to_string());
    let server_y = spawn(port_y, &database);
    let client = client(&database).await;
    let hash = "0".repeat(64);
    for tenant in ["t1", "t2"] {
        server_y.with_source(tenant);
    }
    let new_import = |tenant: &str, name: &str, rows: u64| {
        let body = delivery(name, &hash, rows, 1_000_000);
        import_of(&server_y.create(tenant, &body), 201)
    };
    // X's pool closes its one server for a moment after a lost connection.
    let rest = || std::thread::sleep(Duration::from_millis(300));

    // U8: the sender hangs up halfway, of two tenants with the same import.
    let whole = lines_file("t1", 20_000, None);
    let of_t2 = lines_file("t2", 20_000, None);
    let hung_up = new_import("t1", "hung-up", 20_000);
    let hung_up_of_t2 = new_import("t2", "hung-up", 20_000);
    let sha256 = sha256_hex(&whole);
    drop(server_y.begin_part("t1", &hung_up, 1, &whole, &sha256, whole.len() / 2));
    rest();
    assert_eq!(part_rows(&client, "t1", &hung_up).await, "0");
    assert_eq!(
        value(&client, "count()", "FROM cost_import_digests").await,
        "0"
    );
    for (tenant, import, file) in [("t1", &hung_up, &whole), ("t2", &hung_up_of_t2, &of_t2)] {
        let reply = server_y.part(tenant, import, 1, file);
        assert_eq!(reply.status, 200, "{}", reply.body);
        let lines = lines_held(&client, tenant, import).await;
        assert_eq!(lines, "(20000,20000)", "{tenant}");
    }

    // U10: an insert is lost, or its answer.
    for (name, table, after, fault, stored) in [
        ("second-insert", LINES, 1, Fault::LoseInsert, "16384"),
        (
            "digests",
            "cost_import_digests",
            0,
            Fault::LoseInsert,
            "16384",
        ),
        ("answer", LINES, 0, Fault::LoseAnswer, "16384"),
    ] {
        let import = new_import("t1", name, 20_000);
        let file = lines_file(name, 20_000, None);
        proxy.lay_after(table, after, fault);
        let reply = server_x.part("t1", &import, 1, &file);
        assert_eq!(reply.status, 503, "{name}: {}", reply.body);
        assert!(
            reply.body.contains("SOURCE_UNAVAILABLE: ") && reply.body.contains("; send it again"),
            "{}",
            reply.body
        );
        proxy.wait_arrived(table);
        assert_eq!(part_rows(&client, "t1", &import).await, "0", "{name}");
        let described = format!("FROM {LINES} WHERE ChargeDescription LIKE '{name} %'");
        assert_eq!(
            value(&client, "count()", &described).await,
            stored,
            "{name}"
        );
        rest();
        let again = server_x.part("t1", &import, 1, &file);
        assert_eq!(again.status, 200, "{name}: {}", again.body);
        let lines = lines_held(&client, "t1", &import).await;
        assert_eq!(lines, "(20000,20000)", "{name}");
    }

    // U9: a PulsusDB is stopped between two inserts.
    let gone = spawn_at(port_gone, &database, &proxy.address.to_string());
    let stopped = new_import("t1", "stopped", 20_000);
    proxy.lay_after(LINES, 1, Fault::HoldBack);
    let waits = gone.begin_part("t1", &stopped, 1, &whole, &sha256, whole.len());
    proxy.wait_arrived(LINES);
    drop((waits, gone));
    let reply = server_y.part("t1", &stopped, 1, &whole);
    assert_eq!(reply.status, 200, "{}", reply.body);
    proxy.release(LINES);
    let lines = lines_held(&client, "t1", &stopped).await;
    assert_eq!(lines, "(20000,20000)");

    // U11: the claim of the part.
    let other = lines_file("other", 20_000, None);
    for (name, fault, during, status) in [
        ("claimed", Fault::LoseAnswer, None, 200),
        ("same", Fault::LoseInsert, Some(&whole), 200),
        ("other", Fault::LoseInsert, Some(&other), 409),
        ("nobody", Fault::LoseInsert, None, 503),
    ] {
        let import = new_import("t1", name, 20_000);
        let key = format!("{import}/part/1");
        proxy.lay(&key, fault);
        let reply = std::thread::scope(|scope| {
            let waits = scope.spawn(|| server_x.part("t1", &import, 1, &whole));
            if let Some(file) = during {
                proxy.wait_arrived(&key);
                let reply = server_y.part("t1", &import, 1, file);
                assert_eq!(reply.status, 200, "{name}, Y: {}", reply.body);
            }
            waits.join().expect("X's part")
        });
        assert_eq!(reply.status, status, "{name}: {}", reply.body);
        rest();
        let again = server_x.part("t1", &import, 1, &whole);
        let repeated = if status == 503 { 200 } else { status };
        assert_eq!(again.status, repeated, "{name}, again: {}", again.body);
        assert_eq!(part_rows(&client, "t1", &import).await, "1", "{name}");
        let lines = lines_held(&client, "t1", &import).await;
        assert_eq!(lines, "(20000,20000)", "{name}");
    }

    // C19 to C22: the claim of the import.
    for (name, fault, during, status) in [
        ("create-claimed", Fault::LoseAnswer, None, 201),
        ("create-same", Fault::LoseInsert, Some(hash.as_str()), 200),
        ("create-other", Fault::LoseInsert, Some(PUSH5), 409),
        ("create-nobody", Fault::LoseInsert, None, 503),
    ] {
        let body = delivery(name, &hash, 20_000, 1_000_000);
        let parsed = bill::delivery(body.to_string().as_bytes()).expect("a delivery");
        let import = format!("{}-1", parsed.identity("t1", "gcp-main"));
        proxy.lay(&import, fault);
        let read_parts = "read cost_import_parts";
        proxy.lay(read_parts, Fault::Delay);
        let reply = std::thread::scope(|scope| {
            let waits = scope.spawn(|| server_x.create("t1", &body));
            if let Some(content_hash) = during {
                proxy.wait_arrived(&import);
                let of_y = with(&body, json!({"content_hash": content_hash}));
                assert_eq!(import_of(&server_y.create("t1", &of_y), 201), import);
                let reply = server_y.part("t1", &import, 1, &whole);
                assert_eq!(reply.status, 200, "{name}, Y: {}", reply.body);
            }
            proxy.let_go(read_parts);
            waits.join().expect("X's create")
        });
        assert_eq!(reply.status, status, "{name}: {}", reply.body);
        let held: &[u64] = if status == 200 { &[1] } else { &[] };
        let stands = view(Some(&import), "receiving", 1_000_000, held, None);
        match status {
            200 | 201 => assert_eq!(reply.body, stands, "{name}"),
            409 => assert!(reply.body.contains("sequence_conflict"), "{}", reply.body),
            _ => {}
        }
        rest();
        let repeated = match status {
            201 => 200,
            503 => 201,
            _ => status,
        };
        let again = server_x.create("t1", &body);
        assert_eq!(again.status, repeated, "{name}, again: {}", again.body);
        let rows = format!("FROM cost_imports WHERE {}", of_import("t1", &import));
        assert_eq!(value(&client, "count()", &rows).await, "1", "{name}");
    }

    // U17: the import expires while the part is stored.
    let expires = new_import("t1", "expires", 20_000);
    let (identity, _) = expires.split_once('-').expect("an import's ID");
    proxy.lay(LINES, Fault::Delay);
    let waits = server_x.begin_part("t1", &expires, 1, &whole, &sha256, whole.len());
    proxy.wait_arrived(LINES);
    run(
        &client,
        &format!(
            "INSERT INTO cost_import_steps SELECT 't1', '{identity}', 1, 1, 'expired', \
             now64(3, 'UTC'), 1"
        ),
    )
    .await;
    proxy.let_go(LINES);
    let reply = answer(waits);
    assert_eq!(reply.status, 200, "{}", reply.body);
    let shown = server_y.import("t1", &expires);
    let expired = view(Some(&expires), "failed", 1_000_000, &[], Some("expired"));
    assert_eq!((shown.status, shown.body), (200, expired));

    // C10: a newer manifest while a create's insert is held back.
    let body = delivery("overtaken", &hash, 20_000, 1_000_000);
    let parsed = bill::delivery(body.to_string().as_bytes()).expect("a delivery");
    let import = format!("{}-1", parsed.identity("t1", "gcp-main"));
    proxy.lay(&import, Fault::Delay);
    let reply = std::thread::scope(|scope| {
        let waits = scope.spawn(|| server_x.create("t1", &body));
        proxy.wait_arrived(&import);
        let newer = server_y.register_manifest("t1", "gcp-main", 2);
        assert_eq!(newer.status, 201, "{}", newer.body);
        proxy.let_go(&import);
        waits.join().expect("X's create")
    });
    assert_eq!(
        (reply.status, reply.body),
        (201, view(Some(&import), "receiving", 1_000_000, &[], None))
    );
}

/// T17, rows 7, 10 and 13: how many parts are under way, and for how long.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_waits_or_runs_out_of_time() {
    skip_unless_live!();
    let port_x = 31_068;
    let port_y = 31_069;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_waits"))
        .await
        .with_cost_tables()
        .await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server_x = spawn_at(port_x, &database, &proxy.address.to_string());
    let server_y = spawn(port_y, &database);
    let client = client(&database).await;
    let hash = "0".repeat(64);
    let [of_t1, of_t2] = ["t1", "t2"].map(|tenant| {
        server_y.with_source(tenant);
        import_of(
            &server_y.create(tenant, &delivery("small", &hash, 8, 2)),
            201,
        )
    });

    // Three parts of t1 and two of t2, every insert held back.
    let small = lines_file("small", 2, None);
    let sha256 = sha256_hex(&small);
    let begin = |tenant: &str, import: &str, part: u64, sent: usize| {
        server_x.begin_part(tenant, import, part, &small, &sha256, sent)
    };
    proxy.lay_on_every(LINES, Fault::Delay);
    let mut waiting: Vec<_> = (1..=3)
        .map(|part| begin("t1", &of_t1, part, small.len()))
        .collect();
    waiting.extend((1..=2).map(|part| begin("t2", &of_t2, part, small.len())));
    proxy.wait_arrived_times(LINES, 4);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(proxy.arrived(LINES), 4, "four parts are stored at a time");
    let fourth = answer(begin("t1", &of_t1, 4, 0));
    let tenant_is_full = envelope(
        "unavailable",
        "SOURCE_UNAVAILABLE: 3 parts of this tenant are under way; send it again",
    );
    assert_eq!((fourth.status, &fourth.body), (503, &tenant_is_full));
    waiting.push(begin("t2", &of_t2, 3, small.len()));
    proxy.let_go(LINES);
    for waits in waiting {
        let reply = answer(waits);
        assert_eq!(reply.status, 200, "{}", reply.body);
    }
    for (tenant, import) in [("t1", &of_t1), ("t2", &of_t2)] {
        let lines = lines_held(&client, tenant, import).await;
        assert_eq!(lines, "(6,6)", "{tenant}");
    }

    // A part is under way until its row stands.
    let claims = delivery("claims", &hash, 8, 2);
    let claims = import_of(&server_y.create("t1", &claims), 201);
    let keys = [1, 2, 3].map(|part| format!("{claims}/part/{part}"));
    for key in &keys {
        proxy.lay(key, Fault::Delay);
    }
    let waiting = [1, 2, 3].map(|part| begin("t1", &claims, part, small.len()));
    for key in &keys {
        proxy.wait_arrived(key);
    }
    let fourth = answer(begin("t1", &claims, 4, small.len()));
    for key in &keys {
        proxy.let_go(key);
    }
    for waits in waiting {
        let reply = answer(waits);
        assert_eq!(reply.status, 200, "{}", reply.body);
    }
    assert_eq!((fourth.status, fourth.body), (503, tenant_is_full));

    // Row 10: a body that is silent, and one that comes too slowly.
    let folder = TestFolder::new("waits");
    let limits = Limits {
        silence: Duration::from_millis(600),
        arrival: Duration::from_millis(1500),
        storing: Duration::from_secs(2),
        ..Limits::default()
    };
    let places = Places::new(3, 8 << 30);
    let intake = Intake::within(places, folder.0.clone(), limits);
    let to = destination(&database, &proxy.address.to_string()).await;
    let every = |pause: Duration| {
        Body::from_stream(
            futures::stream::iter(small.clone()).then(move |byte| async move {
                tokio::time::sleep(pause).await;
                Ok::<_, std::io::Error>(Bytes::from(vec![byte]))
            }),
        )
    };
    for (pause, at_least) in [(60_000, 600), (100, 1500)] {
        let began = Instant::now();
        let sent = arriving(&to, "t1", &of_t1, 4, &small).await;
        let body = every(Duration::from_millis(pause));
        assert_eq!(
            told(intake.receive(&to, sent, body).await),
            "503 SOURCE_UNAVAILABLE: the part did not arrive in time; send it again"
        );
        let took = began.elapsed();
        assert!(
            (at_least..at_least + 1000).contains(&(took.as_millis() as u64)),
            "{pause}: {took:?}"
        );
    }
    assert_eq!(intake.places.parts_of("t1"), 0);

    // Row 13: the first of three inserts takes too long. What was begun is
    // finished, nothing else is begun, and then the place is free.
    let body = delivery("slow", &hash, 40_000, 1_000_000);
    let slow = import_of(&server_y.create("t1", &body), 201);
    let file = lines_file("slow", 40_000, None);
    proxy.lay_on_every(LINES, Fault::Delay);
    let digests = "FROM cost_import_digests";
    let digests_before = value(&client, "count()", digests).await;
    let sent = arriving(&to, "t1", &slow, 1, &file).await;
    let received = intake.receive(&to, sent, Body::from(file.clone())).await;
    assert_eq!(
        told(received),
        "503 SOURCE_UNAVAILABLE: the part was not stored in time; send it again"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        intake.places.parts_of("t1"),
        1,
        "the insert is not finished"
    );
    assert_eq!(proxy.arrived(LINES), 1);
    proxy.release(LINES);
    let deadline = Instant::now() + Duration::from_secs(10);
    while intake.places.parts_of("t1") > 0 {
        assert!(Instant::now() < deadline, "the place is not given back");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(proxy.arrived(LINES), 1, "no second insert is begun");
    assert_eq!(
        value(&client, "count()", digests).await,
        digests_before,
        "nor that of its digests"
    );
    assert_eq!(part_rows(&client, "t1", &slow).await, "0");
    assert_eq!(folder.files(), 0);
}

/// T18.
#[tokio::test(flavor = "multi_thread")]
async fn a_faulty_part_is_held() {
    skip_unless_live!();
    let port = 31_070;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_imports_it_faulty"))
        .await
        .with_cost_tables()
        .await;
    let folder = TestFolder::new("faulty");
    let log_path = folder.0.join("log");
    let log = std::fs::File::create(&log_path).expect("the log");
    let server = Server::spawn_logging_to(
        port,
        &[
            ("CLICKHOUSE_SERVERS", clickhouse_address().as_str()),
            ("CLICKHOUSE_DB", database.name()),
        ],
        log.into(),
    );
    let client = client(&database).await;
    let hash = "0".repeat(64);
    let no_batch = "00000000-0000-0000-0000-000000000000";
    for tenant in ["t1", "t2"] {
        server.with_source(tenant);
        let lines = lines_file(&format!("SecretCell-{tenant}"), 20_000, Some(19_000));
        for (name, file, fault, read) in [
            (
                "no-parquet",
                b"no Parquet file".to_vec(),
                r#"{"row_ordinal":0,"column":"","check":"format"}"#,
                0,
            ),
            (
                "one-line",
                lines,
                r#"{"row_ordinal":19000,"column":"ChargePeriodStart","check":"PRECISION_LOSS"}"#,
                20_000,
            ),
        ] {
            let body = delivery(name, &hash, 20_000, 1_000_000);
            let import = import_of(&server.create(tenant, &body), 201);
            for attempt in ["first", "again"] {
                let reply = server.part(tenant, &import, 1, &file);
                let told = (reply.status, reply.body.as_str());
                assert_eq!(told, (200, r#"{"part":1}"#), "{name}, {attempt}");
            }
            let shown = server.import(tenant, &import);
            let named = view(Some(&import), "receiving", 1_000_000, &[1], None).replace(
                r#""failures":[],"failures_total":0"#,
                &format!(r#""failures":[{fault}],"failures_total":1"#),
            );
            assert_eq!(shown.body, named, "{name}");
            let row = value(
                &client,
                "(batch_id, row_count, totals, faults_total)",
                &format!(
                    "FROM cost_import_parts WHERE {}",
                    of_import(tenant, &import)
                ),
            )
            .await;
            assert_eq!(row, format!("('{no_batch}',{read},{{}},1)"), "{name}");
            assert_eq!(lines_held(&client, tenant, &import).await, "(0,0)");

            let mut logged = String::new();
            std::fs::File::open(&log_path)
                .and_then(|mut log| log.read_to_string(&mut logged))
                .expect("the log");
            let of_part: Vec<&str> = logged
                .lines()
                .filter(|line| line.contains(&import))
                .collect();
            let [line] = of_part.as_slice() else {
                panic!("{name}: {of_part:#?}");
            };
            let mut line = (*line).to_owned();
            for code in ["\u{1b}[0m", "\u{1b}[2m", "\u{1b}[3m", "\u{1b}[32m"] {
                line = line.replace(code, "");
            }
            let (_, said) = line.split_once("INFO ").expect("its level");
            let (before, after) = said.split_once("took_ms=").expect("the time it took");
            let (took, after) = after.split_once(' ').expect("what follows");
            assert!(took.parse::<u64>().is_ok(), "{took}");
            assert_eq!(
                format!("{before}{after}"),
                format!(
                    "pulsus_write::ingest::costql::receive: a part of a bill has arrived \
                     import={import} part=1 batch={no_batch} lines={read} bytes={} faults=1",
                    file.len()
                )
            );
            assert!(!logged.contains("SecretCell"), "a cell's value is logged");
        }
    }
    // Under the import's row there is no line; 16,384 of each tenant arrived
    // before the fault.
    let count = format!("FROM {LINES}");
    assert_eq!(value(&client, "count()", &count).await, "32768");
}
