//! Issue #1146: an account's month of emissions is delivered, checked and
//! published, through the binary over one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test carbonql_publish_live
//! ```

#[path = "support/carbonql.rs"]
mod carbonql;
#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_single.rs"]
mod costql_single;
#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::io::Write;
use std::net::TcpStream;
use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use carbonql::example::{CREATE_1, LINE_3, MANIFEST_1, lines_1};
use carbonql::{
    E1_SEQUENCE, E1_TIME, E1_TOTAL, E1_TOTAL_OF_T2, Month, PER_PART, Totals, epochs_of, failed,
    kept_out, of_month, publish_sent, rows_stored, state_of, steps_of, totals_line, view,
    with_source,
};
use costql::{
    Logged, PART_SHA256, Sender, Server, Statements, answer, envelope, import_of, run, texts, with,
};
use costql_bills::{Bill, now_ms};
use costql_single::{clickhouse_address, client, spawn, spawn_at, tables};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

const ROWS: &str = "carbon_rows";
const DIGESTS: &str = "read carbon_import_digests";
const COST_DIGESTS: &str = "read cost_import_digests";
const EPOCH: &str = "read newest_epoch";
/// The import of the example for `t1`, computed outside the code.
const E1_IMPORT: &str = "51ab6025a1e1221ed0e407e1c2dac019-1";
const E3_TIME: &str = "2026-12-20T06:00:00Z";
const E3_SEQUENCE: &str = "[17,0,0,1797746400000,1]";
const NOVEMBER: &str = "2026-11";
const OCTOBER: &str = "2026-10";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

fn carbon_tables(database: &ScopedDb) -> CatalogueTables {
    CatalogueTables {
        language: "carbon",
        ..tables(database)
    }
}

fn totals<'a>(client: &'a ChClient, database: &ScopedDb) -> Totals<'a> {
    Totals {
        client,
        tables: carbon_tables(database),
        rows: ROWS,
    }
}

/// The example's create, for the sender of `factor` times its amounts.
fn e1(factor: i64) -> (Month, Value) {
    let month = Month::example(factor);
    let create = month.delivery("gcp-GB-1-2026-11-a", E1_TIME);
    (month, create)
}

/// A server over `database` whose log is read.
fn logged(port: u16, database: &ScopedDb) -> Logged {
    let address = clickhouse_address();
    let env = [
        ("CLICKHOUSE_SERVERS", address.as_str()),
        ("CLICKHOUSE_DB", database.name()),
    ];
    Logged::spawn(port, &env)
}

/// The lines that say that `import`'s account is another source's.
fn of_another_source(logged: &Logged, import: &str) -> Vec<String> {
    let mut lines = logged.lines();
    lines.retain(|line| line.contains("another source's") && line.contains(import));
    lines
}

/// It is said, and both sources are named. A request for the state may have
/// tried the publication too, and has then said it again.
fn assert_another_source(logged: &Logged, import: &str, source_id: &str, owning_source: &str) {
    let said = of_another_source(logged, import);
    let expected = format!(
        "pulsusdb::carbonql_api::imports: the account of a delivery is another source's \
         import_id={import} source_id=\"{source_id}\" owning_source=\"{owning_source}\""
    );
    let is_so = said.iter().all(|line| line.ends_with(&expected));
    assert!(is_so && !said.is_empty(), "{import}: {said:#?}");
}

/// What is logged of `import`, which has passed its check as `tenant`'s
/// first, and has been published as the tenant's first.
fn assert_logged(logged: &Logged, tenant: &str, import: &str) {
    assert_checked(logged, tenant, import, false, (3, "validated", 0));
    let sentence = "a try to publish emissions has ended";
    assert_eq!(
        logged.said_of(import, sentence, "published"),
        format!(
            "pulsus_write::ingest::carbonql::publishing: {sentence} tenant={tenant} \
             source_id=gcp-main import_id={import} epoch=1 batches=1 lines=3 lost_epochs=0 \
             outcome=published"
        )
    );
}

/// What is logged of its check: the rows, the outcome and the faults.
fn assert_checked(
    logged: &Logged,
    tenant: &str,
    import: &str,
    validate_only: bool,
    (lines, outcome, faults): (u64, &str, u64),
) {
    let sentence = "emissions have been checked";
    assert_eq!(
        logged.said_of(import, sentence, outcome),
        format!(
            "pulsus_write::ingest::carbonql::checking: {sentence} tenant={tenant} \
             source_id=gcp-main import_id={import} validate_only={validate_only} parts=1 \
             lines={lines} outcome={outcome} faults={faults}"
        )
    );
}

/// T10's database, its two servers and what is asked of them.
struct Setting<'a> {
    database: &'a ScopedDb,
    client: &'a ChClient,
    on_x: &'a Logged,
    server_y: Server,
    totals: Totals<'a>,
    sent: Statements,
}

impl Setting<'_> {
    /// The senders of emissions to X and to Y.
    fn senders(&self) -> [Sender; 2] {
        [&self.on_x.server, &self.server_y].map(Server::emissions)
    }

    /// `GB-1`'s November, of `t1` and of `t2`.
    async fn assert_totals(&self, step: &str, of_t1: &str) {
        let held = self.totals.of("t1", "GB-1", NOVEMBER).await;
        assert_eq!(held, of_t1, "{step}");
        let held = self.totals.of("t2", "GB-1", NOVEMBER).await;
        assert_eq!(held, E1_TOTAL_OF_T2, "{step}, t2");
    }

    /// Creates it, and it is kept out.
    fn is_kept_out(&mut self, step: &str, create: &Value, reason: &str, active: &str) -> String {
        let [on_x, _] = self.senders();
        let reply = self.sent.of(on_x.create("t1", create), 409, 6, step);
        let import = import_of(&reply, 409);
        let stands = kept_out(Some(&import), reason, active);
        assert_eq!(reply.body, stands, "{step}");
        assert_eq!(on_x.import("t1", &import).body, stands, "{step}");
        import
    }

    /// Creates it under an ID that another delivery has.
    fn is_another(&mut self, step: &str, create: &Value, active: &str) {
        let [on_x, _] = self.senders();
        let reply = self.sent.of(on_x.create("t1", create), 409, 2, step);
        let stands = kept_out(None, "sequence_conflict", active);
        assert_eq!(reply.body, stands, "{step}");
    }

    /// Delivers and publishes it, each request with the statements that the
    /// same request for a bill sends.
    async fn is_published(&mut self, step: &str, month: &Month, create: &Value, active: &str) {
        let [on_x, _] = self.senders();
        let reply = self.sent.of(on_x.create("t1", create), 201, 6, step);
        let import = import_of(&reply, 201);
        let receiving = view(Some(&import), "receiving", PER_PART, &[], None);
        assert_eq!(reply.body, receiving, "{step}");
        month.send_parts(on_x, "t1", &import);
        let reply = self.sent.of(on_x.commit("t1", &import), 202, 5, step);
        assert_eq!(reply.body, month.shown(&import, "committed", None, "null"));
        let (_, attempt) = import.split_once('-').expect("an import's ID");
        assert_eq!(attempt, "1", "{step}");
        self.wait_for_publication(&import).await;
        // Without rows nothing is asked of their digests, or of them.
        let of_rows = usize::from(!month.lines.is_empty());
        self.sent.of_check(&import, 3 + of_rows);
        self.sent.of_publication(&import, 6 + of_rows);
        let reply = self.sent.of(on_x.import("t1", &import), 200, 3, step);
        let published = month.shown(&import, "published", None, active);
        assert_eq!(reply.body, published, "{step}");
    }

    /// No request asks for it: one could start another try.
    async fn wait_for_publication(&self, import: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        let is_stored = |epochs: Vec<String>| epochs.iter().any(|epoch| epoch.ends_with(import));
        while !is_stored(epochs_of(self.client, self.database.name(), "t1").await) {
            assert!(Instant::now() < deadline, "{import}: no publication");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn a_month_is_published() {
    skip_unless_live!();
    let port_x = 31_056;
    let port_y = 31_057;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_month"))
        .await
        .with_carbon_tables()
        .await;
    let client = client(&database).await;
    let on_x = logged(port_x, &database);
    let mut setting = Setting {
        on_x: &on_x,
        server_y: spawn(port_y, &database),
        totals: totals(&client, &database),
        sent: Statements::default(),
        database: &database,
        client: &client,
    };
    let [sender, _] = setting.senders();
    with_source(sender, "t1", "gcp-main");
    with_source(sender, "t2", "gcp-main");
    let (of_t2, create) = e1(7);
    let of_t2 = of_t2.publish(sender, "t2", &create);

    the_example(&mut setting).await;
    assert_logged(&on_x, "t1", E1_IMPORT);
    assert_logged(&on_x, "t2", &of_t2);
    the_example_again(&mut setting).await;
    what_may_not_follow(&mut setting).await;
    a_held_id(&mut setting).await;
    another_tenant_and_a_trial(&mut setting).await;
    a_change_by_the_cloud(&mut setting).await;
    the_same_rows_later(&mut setting).await;
    months_without_rows(&mut setting).await;
    method_versions(&mut setting).await;
    differences_of_rows(&mut setting).await;
    setting
        .sent
        .assert_sent(&client, setting.database.name())
        .await;
}

/// Step 1: E1, what is stored of it, and the list.
async fn the_example(setting: &mut Setting<'_>) {
    setting.assert_totals("before", "").await;
    let (month, create) = e1(1);
    let sent: Value = serde_json::from_str(CREATE_1).expect("JSON");
    assert_eq!(create, sent);
    setting
        .is_published("1", &month, &create, E1_SEQUENCE)
        .await;
    setting.assert_totals("1", E1_TOTAL).await;
    let [sender, _] = setting.senders();
    assert!(setting.epochs().await[0].ends_with(E1_IMPORT));

    let stored = "SELECT toString(tuple(* EXCEPT (batch_id, row_id))) AS s FROM carbon_rows \
                  WHERE tenant_id = 't1' ORDER BY sub_account_id, cloud_service";
    let stored = texts(setting.client, stored).await;
    let amounts = |line: &str| {
        let (_, rest) = line.split_once(r#""amounts":"#).expect("its amounts");
        let (amounts, _) = rest.split_once(r#","delivered""#).expect("their end");
        amounts.to_owned()
    };
    let expected = [
        ("data", "BigQuery", "us-central1", "US", "[2,60,0,18]"),
        ("shop", "Cloud Storage", "europe-west1", "BE", "[1,10,2,9]"),
        (
            "shop",
            "Compute Engine",
            "europe-west1",
            "BE",
            "[2,100,20,38]",
        ),
    ];
    for ((stored, line), (sub_account, service, place, country, kilograms)) in
        stored.iter().zip(&lines_1()).zip(expected)
    {
        let row = format!(
            "('t1','2026-11-01','gcp','GB-1','{sub_account}',NULL,NULL,NULL,'{service}',\
             'region','{place}','{place}',NULL,'{country}',NULL,NULL,NULL,'2026-11-01',\
             '2026-12-01',NULL,'17',NULL,'CO2e',NULL,NULL,'data',\
             ['emissions','emissions','emissions','emissions'],['1','2','2','3'],\
             ['both','location','market','both'],{kilograms},\
             [['location','market'],['location'],['market'],['location','market']],{{}},\
             '{}','{{\"carbon_model_version\":\"17\"}}')",
            amounts(line)
        );
        assert_eq!(*stored, row);
    }
    assert_eq!(stored.len(), 3);
    let row_ids = "SELECT lower(hex(row_id)) AS s FROM carbon_rows WHERE tenant_id = 't1' \
                   ORDER BY sub_account_id, cloud_service";
    assert_eq!(
        texts(setting.client, row_ids).await,
        [
            "2f6818d14dd04352b31e3092ba0dc8cb",
            "ae1609e931adcca1c2b2ef40a781f0e2",
            "bc63989593df3c8ce9bbd0ef8833b7ff",
        ]
    );
    let publication = "SELECT toString((epoch, source_id, mapping_version, scope, sequence, \
                       identity, attempt, length(batches), row_count, provider, \
                       billing_account_id, usage_month, bases, method_version, cloud_time)) AS s \
                       FROM carbon_publications WHERE tenant_id = 't1' \
                       AND batches = (SELECT groupUniqArray(batch_id) FROM carbon_rows \
                       WHERE tenant_id = 't1') AND scope_key = reinterpretAsUInt128(reverse(\
                       substring(SHA256('[\"gcp\",\"GB-1\"]'), 1, 16))) \
                       AND arrived_at <= published_at AND published_at <= now64(3)";
    assert_eq!(
        texts(setting.client, publication).await,
        [
            "(1,'gcp-main',1,['GB-1','2026-11'],[17,0,0,1797400800000,1],\
             '51ab6025a1e1221ed0e407e1c2dac019',1,1,3,'gcp','GB-1','2026-11-01',\
             ['location','market'],'17','2026-12-16 06:00:00.000')"
        ]
    );

    let listed = setting.sent.of(sender.sources("t1"), 200, 3, "the list");
    let listed: Value = serde_json::from_str(&listed.body).expect("a JSON answer");
    let published_at = "SELECT concat(replaceOne(toString(published_at), ' ', 'T'), 'Z') AS s \
                        FROM carbon_publications WHERE tenant_id = 't1'";
    let published_at = texts(setting.client, published_at).await.concat();
    let source = &listed["sources"][0];
    assert_eq!(source["source_id"], "gcp-main");
    assert_eq!(source["manifest"]["unit"], "billing_account");
    assert_eq!(
        source["health"],
        json!({
            "import_state": "published",
            "import_id": E1_IMPORT,
            "last_publication_at": published_at,
        })
    );
}

impl Setting<'_> {
    async fn epochs(&self) -> Vec<String> {
        epochs_of(self.client, self.database.name(), "t1").await
    }
}

/// Step 2: E2, and the status from a server that has served nothing yet.
async fn the_example_again(setting: &mut Setting<'_>) {
    let [on_x, on_y] = setting.senders();
    let (month, create) = e1(1);
    let published = month.shown(E1_IMPORT, "published", None, E1_SEQUENCE);
    let files = month.files();
    let replies = [
        ("status", on_y.import("t1", E1_IMPORT), 200, 3),
        ("create", on_x.create("t1", &create), 200, 3),
        ("part", on_x.part("t1", E1_IMPORT, 1, &files[0]), 200, 2),
        ("commit", on_x.commit("t1", E1_IMPORT), 202, 3),
    ];
    let mut requests = Vec::new();
    for (name, reply, status, statements) in replies {
        let reply = setting.sent.of(reply, status, statements, name);
        let expected = match name {
            "part" => r#"{"part":1}"#,
            _ => published.as_str(),
        };
        assert_eq!(reply.body, expected, "{name}");
        requests.push(format!("'{}'", reply.query_id));
    }
    run(setting.client, "SYSTEM FLUSH LOGS query_log").await;
    let of_manifests = format!(
        "SELECT query AS s FROM system.query_log WHERE log_comment IN ({}) \
         AND has(tables, '{}.carbon_manifests')",
        requests.join(","),
        setting.database.name()
    );
    assert_eq!(
        texts(setting.client, &of_manifests).await,
        [""; 0],
        "no statement reads the manifests"
    );
    assert_eq!(rows_stored(setting.client, ROWS, "t1").await, "3");
    setting.assert_totals("2", E1_TOTAL).await;
}

/// Step 3: E4, E6 and E9.
async fn what_may_not_follow(setting: &mut Setting<'_>) {
    let older = Month::of_totals(&[("200", "70")]);
    let create = older.delivery("gcp-GB-1-2026-11-0", "2026-12-14T06:00:00Z");
    setting.is_kept_out("E4", &create, "stale_sequence", E1_SEQUENCE);
    for (name, month) in [("E6, equal", Month::example(1)), ("E6, other", older)] {
        let create = month.delivery(name, E1_TIME);
        setting.is_kept_out(name, &create, "sequence_conflict", E1_SEQUENCE);
    }
    let [sender, _] = setting.senders();
    with_source(sender, "t1", "gcp-two");
    let (_, create) = e1(1);
    let reply = sender.create_of("t1", "gcp-two", &create);
    let import = import_of(&reply, 409);
    let stands = kept_out(Some(&import), "other_source", "null");
    assert_eq!(reply.body, stands);
    assert_another_source(setting.on_x, &import, "gcp-two", "gcp-main");
    setting.assert_totals("3", E1_TOTAL).await;
}

/// Step 4: E7.
async fn a_held_id(setting: &mut Setting<'_>) {
    let (_, create) = e1(1);
    let other_rows = Month::of_totals(&[("1", "1")]).delivery("gcp-GB-1-2026-11-a", E1_TIME);
    setting.is_another("E7, other rows", &other_rows, E1_SEQUENCE);
    for (name, change, active) in [
        ("account", json!({"scope": ["GB-9", NOVEMBER]}), "null"),
        ("month", json!({"scope": ["GB-1", OCTOBER]}), "null"),
        (
            "cloud_time",
            json!({"cloud_time": "2026-12-16T06:00:01Z"}),
            E1_SEQUENCE,
        ),
        (
            "method_version",
            json!({"method_version": "18"}),
            E1_SEQUENCE,
        ),
        (
            "the text of method_version",
            json!({"method_version": "v17"}),
            E1_SEQUENCE,
        ),
        (
            "mapping_version",
            json!({"mapping_version": 2}),
            E1_SEQUENCE,
        ),
    ] {
        setting.is_another(name, &with(&create, change), active);
    }
    setting.assert_totals("4", E1_TOTAL).await;
}

/// Step 5: E16 and E17.
async fn another_tenant_and_a_trial(setting: &mut Setting<'_>) {
    let [sender, _] = setting.senders();
    with_source(sender, "t1", "gcp-only");
    let (month, create) = e1(1);
    let create = of_month(&create, "GB-7", NOVEMBER);
    let reply = sender.create_of("t2", "gcp-only", &create);
    assert_eq!(reply.status, 404);
    assert_eq!(reply.body, envelope("not_found", "no source gcp-only"));

    let manifest: Value = serde_json::from_str(MANIFEST_1).expect("JSON");
    let trial = |month: &Month, name: &str| {
        let create = month.delivery(name, E1_TIME);
        with(
            &create,
            json!({"validate_only": true, "manifest": manifest}),
        )
    };
    let rows = rows_stored(setting.client, ROWS, "t1").await;
    let good = month.send(sender, "t1", &trial(&month, "trial"));
    assert_eq!(sender.commit("t1", &good).status, 202);
    let validated = month.shown(&good, "validated", None, "null");
    assert_eq!(sender.checked("t1", &good).body, validated);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(sender.import("t1", &good).body, validated);
    // The same rows under another text of the version: a trial of its own.
    let named_otherwise = with(&trial(&month, "trial"), json!({"method_version": "v17"}));
    let other = month.send(sender, "t1", &named_otherwise);
    assert_ne!(other, good);
    assert_eq!(sender.commit("t1", &other).status, 202);
    let shown = sender.checked("t1", &other);
    assert!(shown.body.contains("version_differs"), "{}", shown.body);
    assert_eq!(sender.import("t1", &good).body, validated);
    let wrong = Month::of_lines(vec![LINE_3.replace("kgCO2e", "lbCO2e")]);
    let faulty = wrong.send(sender, "t1", &trial(&wrong, "faulty trial"));
    assert_eq!(sender.commit("t1", &faulty).status, 202);
    let shown = sender.checked("t1", &faulty);
    assert_eq!(state_of(&shown), "failed", "{}", shown.body);
    let failed = (1, "failed", 6);
    assert_checked(setting.on_x, "t1", &faulty, true, failed);
    let faulty = wrong.send(sender, "t1", &wrong.delivery("faulty", E3_TIME));
    assert_eq!(sender.commit("t1", &faulty).status, 202);
    assert_eq!(state_of(&sender.ended("t1", &faulty)), "failed");
    assert_checked(setting.on_x, "t1", &faulty, false, failed);
    // Without rows there is nothing that a publication would wait for.
    let empty = Month::of_lines(Vec::new());
    let of_nothing = empty.send(sender, "t1", &trial(&empty, "empty trial"));
    assert_eq!(sender.commit("t1", &of_nothing).status, 202);
    let validated = empty.shown(&of_nothing, "validated", None, "null");
    assert_eq!(sender.checked("t1", &of_nothing).body, validated);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(sender.import("t1", &of_nothing).body, validated);
    assert_eq!(rows_stored(setting.client, ROWS, "t1").await, rows);
    assert_eq!(setting.epochs().await.len(), 1);
    setting.assert_totals("5", E1_TOTAL).await;
}

/// What the cloud says of November from 20 December on.
fn changed() -> Month {
    Month::of_totals(&[("150", "50"), ("70", "30")])
}

const E3_TOTAL: &str = "location 220, market 80";

/// Steps 6 and 7: E3, and E4 after it.
async fn a_change_by_the_cloud(setting: &mut Setting<'_>) {
    let create = changed().delivery("gcp-GB-1-2026-11-b", E3_TIME);
    setting
        .is_published("6", &changed(), &create, E3_SEQUENCE)
        .await;
    let [sender, _] = setting.senders();
    let (month, _) = e1(1);
    let superseded = month.shown(E1_IMPORT, "superseded", None, E3_SEQUENCE);
    assert_eq!(sender.import("t1", E1_IMPORT).body, superseded);
    setting.assert_totals("6", E3_TOTAL).await;

    let older = Month::of_totals(&[("200", "70")]);
    let create = older.delivery("gcp-GB-1-2026-11-c", "2026-12-14T06:00:00Z");
    setting.is_kept_out("7", &create, "stale_sequence", E3_SEQUENCE);
    setting.assert_totals("7", E3_TOTAL).await;
}

/// Step 8: the rows have not changed, and were read again.
async fn the_same_rows_later(setting: &mut Setting<'_>) {
    const AT_21: &str = "2026-12-21T06:00:00Z";
    const SEQUENCE_21: &str = "[17,0,0,1797832800000,1]";
    let month = changed();
    let held = month.delivery("gcp-GB-1-2026-11-b", AT_21);
    setting.is_another("8, held", &held, E3_SEQUENCE);
    let later = month.delivery("gcp-GB-1-2026-11-d", AT_21);
    setting
        .is_published("8, new", &month, &later, SEQUENCE_21)
        .await;
    let again = month.delivery("gcp-GB-1-2026-11-e", AT_21);
    setting.is_kept_out("8, again", &again, "sequence_conflict", SEQUENCE_21);
    let between = month.delivery("gcp-GB-1-2026-11-f", "2026-12-20T12:00:00Z");
    setting.is_kept_out("8, between", &between, "stale_sequence", SEQUENCE_21);
    setting.assert_totals("8", E3_TOTAL).await;
}

/// Step 9: E14, and the ID of another month without rows.
async fn months_without_rows(setting: &mut Setting<'_>) {
    let empty = Month::of_lines(Vec::new());
    let create = empty.delivery("gcp-GB-3-2026-10-a", E1_TIME);
    let of_october = of_month(&create, "GB-3", OCTOBER);
    setting
        .is_published("9, October", &empty, &of_october, E1_SEQUENCE)
        .await;
    let of_september = of_month(&create, "GB-3", "2026-09");
    setting.is_another("9, the same ID", &of_september, "null");
    let of_september = with(&of_september, json!({"delivery_id": "gcp-GB-3-2026-09-a"}));
    setting
        .is_published("9, September", &empty, &of_september, E1_SEQUENCE)
        .await;
    for month in [OCTOBER, "2026-09"] {
        let total = setting.totals.of("t1", "GB-3", month).await;
        assert_eq!(total, "location 0, market 0", "{month}");
    }
    let batches = "SELECT toString((usage_month, batches, row_count)) AS s \
                   FROM carbon_publications WHERE tenant_id = 't1' \
                   AND billing_account_id = 'GB-3' ORDER BY usage_month";
    assert_eq!(
        texts(setting.client, batches).await,
        ["('2026-09-01',[],0)", "('2026-10-01',[],0)"]
    );
    setting.assert_totals("9", E3_TOTAL).await;
}

/// Step 10: E8.
async fn method_versions(setting: &mut Setting<'_>) {
    let of_version = |version: &str, location: &str, cloud_time: &str| {
        let month = Month::of_account("GB-2", NOVEMBER, version, &[(location, "0")]);
        let create = month.delivery(&format!("gcp-GB-2-{version}"), cloud_time);
        let create = of_month(&create, "GB-2", NOVEMBER);
        (month, with(&create, json!({"method_version": version})))
    };
    let of_ten = "[10,0,0,1797400800000,1]";
    let (month, create) = of_version("10", "170", E1_TIME);
    setting.is_published("10", &month, &create, of_ten).await;
    let (_, create) = of_version("9", "200", "2026-12-17T06:00:00Z");
    setting.is_kept_out("E8", &create, "stale_sequence", of_ten);
    let total = setting.totals.of("t1", "GB-2", NOVEMBER).await;
    assert_eq!(total, "location 170, market 0");
    setting.assert_totals("10", E3_TOTAL).await;
}

/// Steps 11 and 12: differences that would cancel out stay with their rows,
/// and then the month has none.
async fn differences_of_rows(setting: &mut Setting<'_>) {
    let line = |service: &str, amounts: Value| {
        let line = totals_line("GB-2", OCTOBER, Some("17"), (service, "0", "0"));
        let line: Value = serde_json::from_str(&line).expect("a row");
        with(&line, json!({"amounts": amounts})).to_string()
    };
    let amount = |scope: &str, basis: &str, value: &str| json!({"measure": "emissions", "scope": scope, "basis": basis, "value": value, "unit": "kgCO2e"});
    let on_market = |total: &str| {
        json!([
            amount("1", "both", "1"),
            amount("2", "market", "10"),
            amount("3", "both", "9"),
            amount("total", "market", total),
        ])
    };
    let month = Month::of_lines(vec![
        line("a", on_market("21")),
        line("b", on_market("19")),
        line("c", json!([amount("1", "not_applicable", "5")])),
    ]);
    let create = month.delivery("gcp-GB-2-2026-10-a", E1_TIME);
    let create = of_month(&create, "GB-2", OCTOBER);
    setting
        .is_published("11", &month, &create, E1_SEQUENCE)
        .await;
    let differences = "SELECT toString(total_differences) AS s FROM carbon_rows \
                       WHERE tenant_id = 't1' AND billing_account_id = 'GB-2' \
                       AND usage_month = '2026-10-01' ORDER BY cloud_service";
    assert_eq!(
        texts(setting.client, differences).await,
        ["{'market':1}", "{'market':-1}", "{}"]
    );
    let total = setting.totals.of("t1", "GB-2", OCTOBER).await;
    assert_eq!(total, "location 5, market 45");
    setting.assert_totals("11", E3_TOTAL).await;

    let empty = Month::of_lines(Vec::new());
    let create = empty.delivery("gcp-GB-2-2026-10-b", "2026-12-17T06:00:00Z");
    let create = of_month(&create, "GB-2", OCTOBER);
    setting
        .is_published("12", &empty, &create, "[17,0,0,1797487200000,1]")
        .await;
    let total = setting.totals.of("t1", "GB-2", OCTOBER).await;
    assert_eq!(total, "location 0, market 0");
    setting.assert_totals("12", E3_TOTAL).await;
}

/// The example's manifest with these fields.
fn manifest_with(others: Value) -> Value {
    with(&serde_json::from_str(MANIFEST_1).expect("JSON"), others)
}

/// T10a.
#[tokio::test(flavor = "multi_thread")]
async fn a_later_manifest() {
    skip_unless_live!();
    let port = 31_058;
    let database = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_carbonql_publish_it_manifest",
    ))
    .await
    .with_carbon_tables()
    .await;
    let server = spawn(port, &database);
    let sender = server.emissions();
    for (tenant, unit) in [("t1", "billing_account"), ("t2", "organisation")] {
        let reply = sender.register(tenant, r#"{"source_id":"gcp-three"}"#);
        assert_eq!(reply.status, 201, "{}", reply.body);
        let put = |version: u64, others: Value| {
            let own = json!({"mapping_version": version, "unit": unit});
            let body = with(&manifest_with(own), others).to_string();
            sender.put_manifest(tenant, "gcp-three", version, &body)
        };
        let is_refused = |others: Value, text: &str| {
            let reply = put(3, others);
            let error =
                format!("VERSION_CONFLICT: {text}, as in manifest 2; register a new source");
            assert_eq!(reply.body, envelope("conflict", &error));
            assert_eq!(reply.status, 409);
        };
        assert_eq!(put(1, json!({})).status, 201);
        assert_eq!(put(2, json!({"row_key": ["cloud_service"]})).status, 201);
        is_refused(json!({"provider": "aws"}), "provider: must stay gcp");
        is_refused(
            json!({"unit": "project"}),
            &format!("unit: must stay {unit}"),
        );
        let bases = json!({"publishes": {"bases": ["market"], "scopes_in": "one_row"}});
        assert_eq!(put(3, bases).status, 201);
    }
}

/// T10b.
#[tokio::test(flavor = "multi_thread")]
async fn a_trial_run_has_its_own_identity() {
    skip_unless_live!();
    let port = 31_059;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_trial"))
        .await
        .with_carbon_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let sender = server.emissions();
    let mut imports = Vec::new();
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        with_source(sender, tenant, "gcp-main");
        let (month, create) = e1(factor);
        let trial = |manifest: Value, delivery_id: &str| {
            let others = json!({
                "validate_only": true,
                "manifest": manifest,
                "delivery_id": delivery_id,
            });
            with(&create, others)
        };
        let own = manifest_with(json!({}));
        let first = month.send(sender, tenant, &trial(own.clone(), "trial"));
        let other_key = json!({"row_key": ["sub_account_id", "cloud_service"]});
        let second = trial(manifest_with(other_key), "trial");
        let second = month.send(sender, tenant, &second);
        assert_ne!(first, second);
        let reply = sender.create(tenant, &trial(own, "another"));
        let receiving = view(Some(&first), "receiving", PER_PART, &[1], None);
        assert_eq!((reply.status, reply.body), (200, receiving));
        for import in [&first, &second] {
            assert_eq!(sender.commit(tenant, import).status, 202);
            let validated = month.shown(import, "validated", None, "null");
            assert_eq!(sender.checked(tenant, import).body, validated);
        }
        assert_eq!(rows_stored(&client, ROWS, tenant).await, "0");
        imports.extend([first, second]);
    }
    imports.sort();
    imports.dedup();
    assert_eq!(imports.len(), 4);
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn a_faulty_month_changes_nothing() {
    skip_unless_live!();
    let port = 31_252;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_faulty"))
        .await
        .with_carbon_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let sender = server.emissions();
    let totals = totals(&client, &database);
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        with_source(sender, tenant, "gcp-main");
        let (month, create) = e1(factor);
        month.publish(sender, tenant, &create);
    }
    let lines = lines_1();
    let of =
        |lines: &[&String]| Month::of_lines(lines.iter().map(|line| (*line).clone()).collect());
    let [first, second, third] = &lines;
    let first_unit = r#","unit":"kgCO2e""#;
    let no_unit = third.replacen(first_unit, "", 1);
    let pounds = third.replacen("kgCO2e", "lbCO2e", 1);
    let list = with(
        &serde_json::from_str(third).expect("JSON"),
        json!({"part_of_month": true}),
    );
    let of_january = |month: &str| {
        let line = totals_line("GB-1", "2026-01", Some("17"), ("a", "1", "1"));
        let line: Value = serde_json::from_str(&line).expect("JSON");
        let line = with(&line, json!({"period_end": "2026-02-01"})).to_string();
        (
            Month::of_lines(vec![line]),
            json!({"scope": ["GB-1", month], "cloud_time": "2026-03-02T00:00:00Z"}),
        )
    };
    let (in_february, its_create) = of_january("2026-02");
    let none = json!({});
    type Fault<'a> = (Option<u64>, u64, &'a str, &'a str);
    let cases: [(&str, Month, Value, &[Fault<'_>]); 8] = [
        (
            "E10, no unit",
            of(&[first, second, &no_unit]),
            none.clone(),
            &[(Some(1), 3, "amounts[0].unit", "not_null")],
        ),
        (
            "E10, pounds",
            of(&[first, second, &pounds]),
            none.clone(),
            &[(Some(1), 3, "amounts[0].unit", "value")],
        ),
        (
            "E11",
            of(&[first, second, second]),
            none.clone(),
            &[(Some(1), 3, "row_key", "row_repeated")],
        ),
        (
            "E11, over two parts",
            of(&[second, third, third]).in_parts_of(2),
            none.clone(),
            &[(None, 3, "row_key", "row_repeated")],
        ),
        (
            "E12",
            of(&[second, first, third]),
            none.clone(),
            &[(Some(1), 2, "sub_account_id", "row_order")],
        ),
        (
            "E12a",
            of(&[first, second, third]),
            json!({"method_version": "18"}),
            &[
                (Some(1), 1, "method_version", "version_differs"),
                (Some(1), 2, "method_version", "version_differs"),
                (Some(1), 3, "method_version", "version_differs"),
            ],
        ),
        (
            "E15",
            in_february,
            its_create,
            &[
                (Some(1), 1, "period_start", "not_in_delivery"),
                (Some(1), 1, "period_end", "not_in_delivery"),
            ],
        ),
        (
            "E18",
            of(&[first, second, &list.to_string()]),
            none,
            &[(Some(1), 3, "part_of_month", "unknown_field")],
        ),
    ];
    for (name, month, others, faults) in &cases {
        for is_trial in [false, true] {
            let mut create = month.delivery(name, E3_TIME);
            create = with(&create, others.clone());
            if is_trial {
                let trial = json!({"validate_only": true, "manifest": manifest_with(json!({}))});
                create = with(&create, trial);
            }
            let import = month.send(sender, "t1", &create);
            assert_eq!(sender.commit("t1", &import).status, 202, "{name}");
            let shown = month.shown(&import, "failed", Some("checks"), "null");
            let ended = sender.ended("t1", &import);
            assert_eq!(ended.body, failed(&shown, faults), "{name}, {is_trial}");
            let total = totals.of("t1", "GB-1", NOVEMBER).await;
            assert_eq!(total, E1_TOTAL, "{name}");
        }
    }

    // E13, and a January that ends with its month.
    let mended = changed();
    let create = mended.delivery("mended", E3_TIME);
    let import = mended.publish(sender, "t1", &create);
    assert_eq!(
        sender.import("t1", &import).body,
        mended.shown(&import, "published", None, E3_SEQUENCE)
    );
    assert_eq!(totals.of("t1", "GB-1", NOVEMBER).await, E3_TOTAL);
    let (january, others) = of_january("2026-01");
    let create = with(&january.delivery("January", E3_TIME), others);
    january.publish(sender, "t1", &create);
    let total = totals.of("t1", "GB-1", "2026-01").await;
    assert_eq!(total, "location 1, market 1");
    let total = totals.of("t2", "GB-1", NOVEMBER).await;
    assert_eq!(total, E1_TOTAL_OF_T2);
}

/// T12.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_reading_is_refused() {
    skip_unless_live!();
    let port_x = 31_291;
    let port_y = 31_292;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_late"))
        .await
        .with_carbon_tables()
        .await;
    let client = client(&database).await;
    let on_x = logged(port_x, &database);
    let server_y = spawn(port_y, &database);
    let senders = [&on_x.server, &server_y].map(Server::emissions);
    let totals = totals(&client, &database);
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        with_source(senders[0], tenant, "gcp-main");
        with_source(senders[0], tenant, "gcp-two");
        if tenant == "t2" {
            let (month, create) = e1(factor);
            month.publish(senders[0], tenant, &create);
        }
    }

    the_cloud_names_no_time(senders[0], &totals).await;

    // E5: both are created before either is published.
    for round in 1..=10 {
        let account = format!("E5-{round}");
        let of = |kilograms: &str, name: &str, cloud_time: &str| {
            let month = Month::of_account(&account, NOVEMBER, "17", &[(kilograms, "0")]);
            let create = month.delivery(&format!("{account}-{name}"), cloud_time);
            month.send(senders[0], "t1", &of_month(&create, &account, NOVEMBER))
        };
        let older = of("200", "older", "2026-12-14T06:00:00Z");
        let newer = of("240", "newer", E1_TIME);
        let mut commits = [(senders[0], &older), (senders[1], &newer)];
        if round % 2 == 0 {
            commits.reverse();
        }
        commit_at_once(commits);
        assert_eq!(state_of(&senders[1].ended("t1", &newer)), "published");
        senders[0].ended("t1", &older);
        let ended = state_of(&senders[1].import("t1", &older));
        let is_out = ["superseded", "quarantined"].contains(&ended.as_str());
        assert!(is_out, "{round}: {ended}");
        let total = totals.of("t1", &account, NOVEMBER).await;
        assert_eq!(total, "location 240, market 0", "{round}");
    }

    // Two sources bring one account.
    for round in 1..=10 {
        let account = format!("W6-{round}");
        let month = Month::of_account(&account, NOVEMBER, "17", &[("240", "92")]);
        let create = of_month(&month.delivery(&account, E1_TIME), &account, NOVEMBER);
        let [one, two] = ["gcp-main", "gcp-two"]
            .map(|source_id| month.send_of(senders[0], "t1", source_id, &create));
        // X publishes both, so that its log has what it says.
        commit_at_once([(senders[0], &one), (senders[0], &two)]);
        let states = [&one, &two].map(|import| senders[0].ended("t1", import));
        let (out, source_id, owner) = match state_of(&states[0]).as_str() {
            "published" => (1, "gcp-two", "gcp-main"),
            _ => (0, "gcp-main", "gcp-two"),
        };
        let imports = [&one, &two];
        let reason = Some("other_source");
        assert_eq!(
            states[out].body,
            month.shown(imports[out], "quarantined", reason, "null"),
            "{round}"
        );
        assert_eq!(
            states[1 - out].body,
            month.shown(imports[1 - out], "published", None, E1_SEQUENCE),
            "{round}"
        );
        assert_another_source(&on_x, imports[out], source_id, owner);
        assert!(of_another_source(&on_x, imports[1 - out]).is_empty());
        let total = totals.of("t1", &account, NOVEMBER).await;
        assert_eq!(total, E1_TOTAL, "{round}");
    }
    let total = totals.of("t2", "GB-1", NOVEMBER).await;
    assert_eq!(total, E1_TOTAL_OF_T2);
}

/// Commits both imports of `t1`, side by side.
fn commit_at_once(commits: [(Sender, &String); 2]) {
    std::thread::scope(|scope| {
        for (sender, import) in commits {
            scope.spawn(move || assert_eq!(sender.commit("t1", import).status, 202));
        }
    });
}

/// B3's case of a cloud without a time: the sender's moment before the first
/// request counts, not that of the sending.
async fn the_cloud_names_no_time(sender: Sender, totals: &Totals<'_>) {
    let manifest = manifest_with(json!({
        "provider": "azure",
        "row_key": ["sub_account_id", "scope"],
        "publishes": {"bases": ["market"], "scopes_in": "rows"},
    }));
    let reply = sender.register("t1", r#"{"source_id":"azure-main"}"#);
    assert_eq!(reply.status, 201, "{}", reply.body);
    let reply = sender.put_manifest("t1", "azure-main", 1, &manifest.to_string());
    assert_eq!(reply.status, 201, "{}", reply.body);
    let reading = |account: &str, name: &str, cloud_time: &str, value: &str| {
        let line = json!({
            "provider": "azure",
            "billing_account_id": account,
            "sub_account_id": "s",
            "place_level": "not_given",
            "period_start": "2026-11-01",
            "period_end": "2026-12-01",
            "amounts": [{"measure": "emissions", "scope": "1", "basis": "both", "value": value, "unit": "kgCO2e"}],
            "delivered": {},
        });
        let month = Month::of_lines(vec![line.to_string()]);
        let create = month.delivery(&format!("{account}-{name}"), cloud_time);
        let mut create = of_month(&create, account, NOVEMBER);
        create
            .as_object_mut()
            .expect("an object")
            .remove("method_version");
        (month, create)
    };
    let of_y = "[0,0,0,1797505200000,1]";
    for (account, y_is_first) in [("Z-1", true), ("Z-2", false)] {
        let of_x = reading(account, "X", "2026-12-17T10:00:00Z", "0.5");
        let (month, create) = reading(account, "Y", "2026-12-17T11:00:00Z", "0.75");
        let publish = |(month, create): &(Month, Value)| {
            let import = month.send_of(sender, "t1", "azure-main", create);
            publish_sent(sender, "t1", &import)
        };
        if !y_is_first {
            publish(&of_x);
            let total = totals.of("t1", account, NOVEMBER).await;
            assert_eq!(total, "market 0.5");
        }
        let published = publish(&(month, create));
        assert!(published.body.contains(of_y), "{}", published.body);
        if y_is_first {
            let reply = sender.create_of("t1", "azure-main", &of_x.1);
            let import = import_of(&reply, 409);
            assert_eq!(reply.body, kept_out(Some(&import), "stale_sequence", of_y));
        }
        let total = totals.of("t1", account, NOVEMBER).await;
        assert_eq!(total, "market 0.75", "{account}");
    }
}

/// T13. A PulsusDB behind the proxy is stopped while ClickHouse has not yet
/// what it sent; Y takes over.
#[tokio::test(flavor = "multi_thread")]
async fn a_delivery_is_cut_off() {
    skip_unless_live!();
    let port_gone = 31_293;
    let port_y = 31_294;
    let database = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_carbonql_publish_it_cut_off",
    ))
    .await
    .with_carbon_tables()
    .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server_y = spawn(port_y, &database);
    let on_y = server_y.emissions();
    let totals = totals(&client, &database);
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        with_source(on_y, tenant, "gcp-main");
        let (month, create) = e1(factor);
        month.publish(on_y, tenant, &create);
    }
    let mut before = E1_TOTAL.to_owned();
    let stopped_at = ["rows", "part", "check", "publication", "epoch"];
    for (round, at) in (1..).zip(stopped_at) {
        let location = (240 + round).to_string();
        let month = Month::of_totals(&[("1", "1"), (&location, "91")]);
        let after = format!("location {}, market 92", 241 + round);
        let create = month.delivery(at, &format!("2026-12-{}T00:00:00Z", 16 + round));
        let import = import_of(&on_y.create("t1", &create), 201);
        let gone = spawn_at(port_gone, &database, &proxy.address.to_string());
        let on_gone = gone.emissions();
        let request = match at {
            "rows" => ROWS.to_owned(),
            "part" => format!("{import}/part/1"),
            "check" => DIGESTS.to_owned(),
            "publication" => EPOCH.to_owned(),
            _ => format!("epoch/{}", round + 1),
        };
        let file = &month.files()[0];
        let is_part = ["rows", "part"].contains(&at);
        if is_part {
            proxy.lay(&request, Fault::HoldBack);
            let sha256 = pulsus_catalogue::canonical::sha256_hex(file);
            let waits = on_gone.begin_part("t1", &import, 1, file, &sha256, file.len());
            proxy.wait_arrived(&request);
            drop((waits, gone));
            let again = on_y.create("t1", &create);
            let receiving = view(Some(&import), "receiving", PER_PART, &[], None);
            assert_eq!((again.status, again.body), (200, receiving), "{at}");
            assert_eq!(on_y.part("t1", &import, 1, file).status, 200, "{at}");
            proxy.release(&request);
            assert_eq!(totals.of("t1", "GB-1", NOVEMBER).await, before, "{at}");
            assert_eq!(on_y.commit("t1", &import).status, 202, "{at}");
        } else {
            assert_eq!(on_gone.part("t1", &import, 1, file).status, 200, "{at}");
            proxy.lay(&request, Fault::HoldBack);
            assert_eq!(on_gone.commit("t1", &import).status, 202, "{at}");
            proxy.wait_arrived(&request);
            drop(gone);
            assert_eq!(totals.of("t1", "GB-1", NOVEMBER).await, before, "{at}");
        }
        let ended = on_y.ended("t1", &import);
        assert_eq!(state_of(&ended), "published", "{at}: {}", ended.body);
        if !is_part {
            proxy.release(&request);
        }
        assert_eq!(totals.of("t1", "GB-1", NOVEMBER).await, after, "{at}");
        let epochs = epochs_of(&client, database.name(), "t1").await;
        assert_eq!(epochs.len(), round + 1, "{at}");
        let steps = steps_of(&client, database.name(), "t1", &import).await;
        assert_eq!(steps, "[(1,'committed'),(2,'validated')]", "{at}");
        before = after;
    }
    an_import_that_waited(on_y, &client, &totals).await;
    let total = totals.of("t2", "GB-1", NOVEMBER).await;
    assert_eq!(total, E1_TOTAL_OF_T2);
}

/// Puts an import of `t1`'s `gcp-main` there as if it had been created so
/// many seconds ago.
async fn put_import(client: &ChClient, create: &Value, seconds_ago: i64) -> String {
    let content = create.to_string();
    let parsed = pulsus_carbonql::terms::delivery(content.as_bytes()).expect("a delivery");
    let identity = parsed.identity("t1", "gcp-main");
    let created_at = now_ms() - seconds_ago * 1000;
    let sql = format!(
        "INSERT INTO carbon_imports SELECT 't1', '{identity}', 1, 'gcp-main', '{}', '{content}', \
         '', false, ['gcp','sub_account_id','sub_account_number','cloud_service','place'], \
         fromUnixTimestamp64Milli({created_at}, 'UTC'), 1",
        parsed.content_hash
    );
    run(client, &sql).await;
    format!("{identity}-1")
}

/// The sender comes back after 24 hours.
async fn an_import_that_waited(sender: Sender, client: &ChClient, totals: &Totals<'_>) {
    const OPEN_FOR: i64 = 24 * 60 * 60;
    let expired = |import: &str| view(Some(import), "failed", PER_PART, &[], Some("expired"));
    let of_account = |account: &str, kilograms: &str, name: &str, cloud_time: &str| {
        let month = Month::of_account(account, NOVEMBER, "17", &[(kilograms, "0")]);
        let create = month.delivery(&format!("{account}-{name}"), cloud_time);
        (month, of_month(&create, account, NOVEMBER))
    };
    let (_, create) = of_account("GB-4", "1", "nearly", E1_TIME);
    let import = put_import(client, &create, OPEN_FOR - 60).await;
    let receiving = view(Some(&import), "receiving", PER_PART, &[], None);
    assert_eq!(sender.import("t1", &import).body, receiving);

    let (month, create) = of_account("GB-4", "4", "waited", E1_TIME);
    let import = put_import(client, &create, OPEN_FOR).await;
    assert_eq!(sender.import("t1", &import).body, expired(&import));
    let second = month.publish(sender, "t1", &create);
    assert_eq!(second, import.replace("-1", "-2"));
    let total = totals.of("t1", "GB-4", NOVEMBER).await;
    assert_eq!(total, "location 4, market 0");

    let (_, create) = of_account("GB-5", "4", "waited", E1_TIME);
    let import = put_import(client, &create, OPEN_FOR).await;
    let (newer, its_create) = of_account("GB-5", "5", "newer", E3_TIME);
    newer.publish(sender, "t1", &its_create);
    let reply = sender.create("t1", &create);
    let second = import.replace("-1", "-2");
    let stands = kept_out(Some(&second), "stale_sequence", E3_SEQUENCE);
    assert_eq!((reply.status, reply.body), (409, stands));
    let total = totals.of("t1", "GB-5", NOVEMBER).await;
    assert_eq!(total, "location 5, market 0");
}

const MOST_PART_BYTES: usize = 256 << 20;

/// Begins to send a part of `length` zeros, in chunks or with its length.
fn begin_zeros(sender: Sender, import: &str, length: usize, is_chunked: bool) -> TcpStream {
    let zeros = vec![0; 1 << 20];
    let mut hash = Sha256::new();
    let mut left = length;
    while left > 0 {
        let now = left.min(zeros.len());
        hash.update(&zeros[..now]);
        left -= now;
    }
    let sha256: String = hash
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let mut stream = TcpStream::connect(("127.0.0.1", sender.port)).expect("connect to pulsusdb");
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("a read timeout");
    let framing = match is_chunked {
        true => "Transfer-Encoding: chunked".to_owned(),
        false => format!("Content-Length: {length}"),
    };
    let head = format!(
        "PUT /api/v1/carbon/imports/{import}/parts/1 HTTP/1.1\r\nHost: localhost\r\n\
         Connection: close\r\nx-scope-orgid: t1\r\n{PART_SHA256}: {sha256}\r\n{framing}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).expect("send");
    stream
}

/// Sends `length` zeros, and the end of the body if `is_chunked`.
fn send_zeros(stream: &mut TcpStream, length: usize, is_chunked: bool) {
    let zeros = vec![0; 1 << 20];
    let mut left = length;
    while left > 0 {
        let now = left.min(zeros.len());
        if is_chunked {
            write!(stream, "{now:x}\r\n").expect("send");
        }
        stream.write_all(&zeros[..now]).expect("send the body");
        if is_chunked {
            stream.write_all(b"\r\n").expect("send");
        }
        left -= now;
    }
    if is_chunked {
        stream.write_all(b"0\r\n\r\n").expect("send");
    }
}

/// T15a.
#[tokio::test(flavor = "multi_thread")]
async fn the_largest_part() {
    skip_unless_live!();
    let port = 31_295;
    let database = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_carbonql_publish_it_largest",
    ))
    .await
    .with_carbon_tables()
    .await;
    let server = spawn(port, &database);
    let sender = server.emissions();
    with_source(sender, "t1", "gcp-main");
    let month = Month::of_totals(&[("1", "1")]);
    let new_import = |name: &str| {
        let create = month.delivery(name, E1_TIME);
        import_of(&sender.create("t1", &create), 201)
    };
    for is_chunked in [false, true] {
        let import = new_import(&format!("largest, {is_chunked}"));
        let mut stream = begin_zeros(sender, &import, MOST_PART_BYTES, is_chunked);
        send_zeros(&mut stream, MOST_PART_BYTES, is_chunked);
        let reply = answer(stream);
        assert_eq!(reply.status, 200, "{}", reply.body);
        let held = view(Some(&import), "receiving", PER_PART, &[1], None);
        let held = failed(&held, &[(Some(1), 0, "", "format")]);
        assert_eq!(sender.import("t1", &import).body, held, "{is_chunked}");

        let import = new_import(&format!("too large, {is_chunked}"));
        let mut stream = begin_zeros(sender, &import, MOST_PART_BYTES + 1, is_chunked);
        if is_chunked {
            send_zeros(&mut stream, MOST_PART_BYTES + 1, is_chunked);
        }
        let reply = answer(stream);
        let error = "the part is over 268435456 bytes; send fewer rows per part";
        assert_eq!(reply.body, envelope("bad_data", error), "{is_chunked}");
        assert_eq!(reply.status, 413);
        let none_held = view(Some(&import), "receiving", PER_PART, &[], None);
        assert_eq!(sender.import("t1", &import).body, none_held);
    }
}

/// A PulsusDB behind a proxy, over a database of both languages.
async fn of_both_languages(database: ScopedDb, port: u16) -> (ScopedDb, LossyProxy, Server) {
    let database = database.with_carbon_tables().await.with_cost_tables().await;
    let proxy = LossyProxy::before(clickhouse_address());
    let server = spawn_at(port, &database, &proxy.address.to_string());
    for (tenant, _) in [("t1", 1), ("t2", 7)] {
        server.with_sequence(tenant, "gcp-main", r#""revision""#);
        with_source(server.emissions(), tenant, "gcp-main");
    }
    (database, proxy, server)
}

/// T16: the parts of bills and of emissions under way are counted together.
#[tokio::test(flavor = "multi_thread")]
async fn parts_share_their_places() {
    skip_unless_live!();
    let port = 31_296;
    let database =
        ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_places")).await;
    let (_database, proxy, server) = of_both_languages(database, port).await;
    let sender = server.emissions();
    let lines = costql_single::LINES;
    let bill = Bill::of_parts(vec![costql_bills::pounds(&["1"]).to_parquet(); 3], 1);
    let of_bills = import_of(&server.create("t1", &bill.delivery("bill", &[1])), 201);
    proxy.lay_on_every(lines, Fault::Delay);
    let waiting: Vec<TcpStream> = (1..)
        .zip(&bill.files)
        .map(|(part, file)| {
            let sha256 = pulsus_catalogue::canonical::sha256_hex(file);
            server.begin_part("t1", &of_bills, part, file, &sha256, file.len())
        })
        .collect();
    proxy.wait_arrived_times(lines, 3);
    let replies = [("t1", 1), ("t2", 7)].map(|(tenant, factor)| {
        let (month, create) = e1(factor);
        let import = import_of(&sender.create(tenant, &create), 201);
        sender.part(tenant, &import, 1, &month.files()[0])
    });
    proxy.let_go(lines);
    for waits in waiting {
        let reply = answer(waits);
        assert_eq!(reply.status, 200, "{}", reply.body);
    }
    let [of_t1, of_t2] = replies;
    let error = "SOURCE_UNAVAILABLE: 3 parts of this tenant are under way; send it again";
    assert_eq!(of_t1.body, envelope("unavailable", error));
    assert_eq!(of_t1.status, 503);
    assert_eq!((of_t2.status, of_t2.body.as_str()), (200, r#"{"part":1}"#));
}

/// T17: and so are their checks.
#[tokio::test(flavor = "multi_thread")]
async fn checks_share_their_places() {
    skip_unless_live!();
    let port = 31_297;
    let database =
        ScopedDb::fresh(pulsus_testkit::test_db("pulsus_carbonql_publish_it_checks")).await;
    let (_database, proxy, server) = of_both_languages(database, port).await;
    let sender = server.emissions();
    let bill = Bill::of_pounds(&["100"]);
    let name = "gcp-GB-1-2026-11-a";
    let first_bill = bill.send(&server, "t1", &bill.delivery(name, &[1]));
    let second = with(&bill.delivery("second", &[1]), json!({"scope": ["B"]}));
    let second_bill = bill.send(&server, "t1", &second);
    let of_t2 = bill.send(&server, "t2", &bill.delivery(name, &[1]));
    let (month, create) = e1(1);
    let emissions = month.send(sender, "t1", &create);
    assert_eq!(emissions, first_bill, "one ID in both languages");
    let other = changed();
    let create = of_month(&other.delivery("fourth", E1_TIME), "GB-1", NOVEMBER);
    let create = with(&create, json!({"cloud_time": E3_TIME}));
    let fourth = other.send(sender, "t1", &create);

    for name in [DIGESTS, COST_DIGESTS] {
        proxy.lay_on_every(name, Fault::Delay);
    }
    for import in [&first_bill, &second_bill] {
        assert_eq!(server.commit("t1", import).status, 202);
    }
    assert_eq!(sender.commit("t1", &emissions).status, 202);
    proxy.wait_arrived_times(COST_DIGESTS, 2);
    proxy.wait_arrived(DIGESTS);
    let commit = sender.commit("t1", &fourth);
    let committed = other.shown(&fourth, "committed", None, "null");
    assert_eq!((commit.status, &commit.body), (202, &committed));
    assert_eq!(server.commit("t2", &of_t2).status, 202);
    proxy.wait_arrived_times(COST_DIGESTS, 3);
    assert_eq!(sender.import("t1", &fourth).body, committed);
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(proxy.arrived(DIGESTS), 1, "the fourth is not checked");

    proxy.let_go(DIGESTS);
    assert_eq!(state_of(&sender.ended("t1", &emissions)), "published");
    assert_eq!(state_of(&sender.ended("t1", &fourth)), "published");
    assert_eq!(state_of(&server.import("t1", &first_bill)), "committed");
    proxy.let_go(COST_DIGESTS);
    for (tenant, import) in [("t1", &first_bill), ("t1", &second_bill), ("t2", &of_t2)] {
        assert_eq!(state_of(&server.ended(tenant, import)), "published");
    }
    let superseded = sender.import("t1", &emissions);
    assert_eq!(state_of(&superseded), "superseded");
}
