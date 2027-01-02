//! Issue #1043: a checked bill is published and counts, through the binary
//! over one ClickHouse server.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test costql_publish_live
//! ```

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

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use pulsus_clickhouse::ChClient;
use pulsus_costql::focus::Version;
use serde_json::{Value, json};

use costql::bill_lines::{BillLines, CHARGED, DECEMBER, Written};
use costql::{
    AGENT_ELEMENTS, Logged, Server, Statements, call, envelope, import_of, manifest, manifest_path,
    run, source, texts, view, with, with_active,
};
use costql_bills::{
    Bill, Books, DAY, IN_DECEMBER, IN_NOVEMBER, OCTOBER, Reports, at, epochs_of, now_ms, pounds,
    put_step, reports_read_their_own_bills, state_of, steps_of,
};
use costql_single::{
    LINES, clickhouse_address, client, part_rows, put_old_import, spawn, spawn_at, tables,
    wait_for_publication,
};
use live_db::ScopedDb;
use lossy_proxy::{Fault, LossyProxy};

const EPOCH: &str = "read newest_epoch";
const SCOPE: &str = "read scope_publications";
const STALE: Option<&str> = Some("stale_sequence");
const CONFLICT: Option<&str> = Some("sequence_conflict");
/// The one element of the sequences here, where a test needs no more.
const REVISION: &str = r#""revision""#;
const CHECKED_AND_REFUSED: &str = "[(1,'committed'),(2,'validated'),(3,'stale_sequence')]";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
            return;
        }
    };
}

fn reports<'a>(client: &'a ChClient, database: &ScopedDb) -> Reports<'a> {
    Reports {
        client,
        tables: tables(database),
        lines: LINES,
        settings: "",
    }
}

/// The `health` of `source_id`.
fn health(server: &Server, tenant: &str, source_id: &str) -> Value {
    let body: Value = serde_json::from_str(&server.sources(tenant).body).expect("a JSON answer");
    let sources = body["sources"].as_array().expect("the sources");
    let source = sources
        .iter()
        .find(|source| source["source_id"] == source_id)
        .expect("the source");
    source["health"].clone()
}

/// The state that the list shows for `gcp-main`.
fn listed(server: &Server, tenant: &str) -> String {
    let health = health(server, tenant, "gcp-main");
    health["import_state"].as_str().expect("a text").to_owned()
}

/// When the tenant's newest epoch was published, as an answer writes it.
async fn last_published_at(client: &ChClient, tenant: &str, source_id: &str) -> String {
    let sql = format!(
        "SELECT concat(replaceOne(toString(argMax(published_at, epoch)), ' ', 'T'), 'Z') AS s \
         FROM cost_publications WHERE tenant_id = '{tenant}' AND source_id = '{source_id}'"
    );
    texts(client, &sql).await.concat()
}

fn months(october: [&str; 2], november: [&str; 2], december: [&str; 2]) -> [[String; 2]; 3] {
    [october, november, december].map(|month| month.map(str::to_owned))
}

/// T6. `t1` has GBP 6000 of another scope and another source throughout, and
/// `t2` a bill of GBP 7 under the delivery ID and the scope of `t1`'s first.
#[tokio::test(flavor = "multi_thread")]
async fn a_bill_is_published() {
    skip_unless_live!();
    let port = 31_086;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_bills"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let reports = reports(&client, &database);
    let mut sent = Statements::default();
    for tenant in ["t1", "t2"] {
        server.with_sequence(tenant, "gcp-main", REVISION);
    }
    server.with_sequence("t1", "gcp-two", REVISION);
    let none = json!({"import_state": "none", "import_id": null, "last_publication_at": null});
    assert_eq!(health(&server, "t1", "gcp-main"), none);

    let other_scope = Bill::of_pounds(&["1000"]);
    let body = other_scope.delivery("other-scope", &[9]);
    let body = with(&body, json!({"scope": ["B", "202611"]}));
    other_scope.publish(&server, "t1", &body);
    let other_source = Bill::of_pounds(&["5000"]);
    let body = other_source.delivery("revision-1", &[9]);
    let import = other_source.send_of(&server, "t1", "gcp-two", &body);
    assert_eq!(server.commit("t1", &import).status, 202);
    assert_eq!(state_of(&server.ended("t1", &import)), "published");
    let of_two = health(&server, "t1", "gcp-two");
    let of_t2 = Bill::of_pounds(&["7"]);
    let import_of_t2 = of_t2.publish(&server, "t2", &of_t2.delivery("revision-1", &[1]));

    let all_are = async |ctx: &str, expected: [[String; 2]; 3]| {
        assert_eq!(reports.by_month(port, "t1").await, expected, "{ctx}");
        let seven = months(["", ""], ["GBP 7 1", "GBP 7.00"], ["", ""]);
        assert_eq!(reports.by_month(port, "t2").await, seven, "{ctx}, t2");
        assert_eq!(health(&server, "t1", "gcp-two"), of_two, "{ctx}");
    };
    // The bill has the same sum as the charges.
    let november = |sums: &str| {
        let (sum, _) = sums.rsplit_once(' ').expect("a number of lines");
        months(["", ""], [sums, &format!("{sum}.00")], ["", ""])
    };
    all_are("before E1", november("GBP 6000 2")).await;

    // E1, with two lines that are equal (AT02), and E2.
    let first = Bill::of_pounds(&["50", "50"]);
    let second = Bill::of_pounds(&["90"]);
    let mut imports = Vec::new();
    for (revision, bill, total) in [(1, &first, "GBP 6100 4"), (2, &second, "GBP 6090 3")] {
        let body = bill.delivery(&format!("revision-{revision}"), &[revision]);
        let created = sent.of(server.create("t1", &body), 201, 6, "a new create");
        let import = import_of(&created, 201);
        bill.send_parts(&server, "t1", &import);
        let commit = sent.of(server.commit("t1", &import), 202, 5, "the commit");
        let committed = view(Some(&import), "committed", 1_000_000, &[1], None);
        assert_eq!(commit.body, committed);
        wait_for_publication(&client, "t1", &import).await;
        sent.of_check(&import, 4);
        sent.of_publication(&import, 7);
        let active = format!("[{revision}]");
        let shown = sent.of(server.import("t1", &import), 200, 3, "the import");
        let ended = bill.shown(&import, "published", None, &active);
        assert_eq!(shown.body, ended);
        let commit = sent.of(server.commit("t1", &import), 202, 3, "a commit again");
        assert_eq!(commit.body, ended);
        sent.of(server.sources("t1"), 200, 3, "the list");
        let at = last_published_at(&client, "t1", "gcp-main").await;
        let health = health(&server, "t1", "gcp-main");
        let expected =
            json!({"import_state": "published", "import_id": import, "last_publication_at": at});
        assert_eq!(health, expected);
        assert_eq!(at.len(), 24, "{at}");
        all_are(&active, november(total)).await;
        imports.push(import);
    }
    let shown = sent.of(server.import("t1", &imports[0]), 200, 3, "the first");
    let superseded = first.shown(&imports[0], "superseded", None, "[2]");
    assert_eq!(shown.body, superseded);

    // E3 and E6, and another bill under a held ID.
    for (name, sequence, reason) in [("late", 1, STALE), ("as-high", 2, CONFLICT)] {
        let body = first.delivery(name, &[sequence]);
        let refused = sent.of(server.create("t1", &body), 409, 6, name);
        let import = import_of(&refused, 409);
        let quarantined = view(Some(&import), "quarantined", 1_000_000, &[], reason);
        let quarantined = with_active(&quarantined, "[2]");
        assert_eq!(refused.body, quarantined);
        let shown = sent.of(server.import("t1", &import), 200, 2, name);
        assert_eq!(shown.body, quarantined);
        let again = sent.of(server.create("t1", &body), 200, 2, name);
        assert_eq!(again.body, quarantined);
        let error = format!("VERSION_CONFLICT: import {import} is quarantined");
        let commit = sent.of(server.commit("t1", &import), 409, 1, name);
        assert_eq!(commit.body, envelope("conflict", &error));
        assert_eq!(listed(&server, "t1"), "quarantined");
        all_are(name, november("GBP 6090 3")).await;
    }
    let other = second.delivery("revision-1", &[1]);
    let conflict = sent.of(server.create("t1", &other), 409, 2, "a held ID");
    let quarantined = view(None, "quarantined", 1_000_000, &[], CONFLICT);
    assert_eq!(conflict.body, with_active(&quarantined, "[2]"));

    // E13.
    let empty = Bill::empty();
    let body = empty.delivery("revision-3", &[3]);
    let import = empty.send(&server, "t1", &body);
    assert_eq!(server.commit("t1", &import).status, 202);
    wait_for_publication(&client, "t1", &import).await;
    sent.of_publication(&import, 6);
    let shown = server.import("t1", &import);
    assert_eq!(shown.body, empty.shown(&import, "published", None, "[3]"));
    assert!(
        shown.body.contains(r#""control_totals":{}"#),
        "{}",
        shown.body
    );
    all_are("E13", november("GBP 6000 2")).await;

    // E15.
    let again = sent.of(server.create("t1", &body), 200, 3, "E15");
    assert_eq!(again.body, shown.body);
    let body = first.delivery("revision-1", &[1]);
    let again = sent.of(server.create("t1", &body), 200, 3, "E15");
    assert_eq!(
        again.body,
        first.shown(&imports[0], "superseded", None, "[3]")
    );
    assert_eq!(epochs_of(&client, database.name(), "t1").await.len(), 5);
    all_are("E15", november("GBP 6000 2")).await;

    // E16.
    let body = first.delivery("revision-4", &[4]);
    let import = first.send(&server, "t1", &body);
    server.with_manifest("t1", "gcp-main", 2, REVISION);
    assert_eq!(server.commit("t1", &import).status, 202);
    let ended = server.ended("t1", &import);
    assert_eq!(
        ended.body,
        first.shown(&import, "quarantined", STALE, "[3]")
    );
    assert_eq!(listed(&server, "t1"), "quarantined");
    all_are("E16", november("GBP 6000 2")).await;

    // One scope to December and back, then with a credit of 28 October.
    let eighty = Bill::of_pounds(&["80"]);
    let in_december = at(pounds(&["50"]), 1, DECEMBER + 4 * DAY, IN_DECEMBER);
    let with_credit = pounds(&["80", "-20"]).with_times(
        "ChargePeriodStart",
        &[Some(CHARGED), Some(OCTOBER + 27 * DAY)],
    );
    for (revision, bill, expected) in [
        (5, eighty.clone(), november("GBP 6080 3")),
        (
            6,
            Bill::of(&in_december),
            months(
                ["", ""],
                ["GBP 6000 2", "GBP 6000.00"],
                ["GBP 50 1", "GBP 50.00"],
            ),
        ),
        (7, eighty, november("GBP 6080 3")),
        (
            8,
            Bill::of(&with_credit),
            months(["GBP -20 1", ""], ["GBP 6080 3", "GBP 6060.00"], ["", ""]),
        ),
    ] {
        let body = bill.delivery(&format!("revision-{revision}"), &[revision]);
        let body = with(&body, json!({"mapping_version": 2}));
        bill.publish(&server, "t1", &body);
        all_are(&format!("revision {revision}"), expected).await;
    }
    sent.assert_sent(&client, database.name()).await;

    // Which bill has failed, also once another was only checked.
    let at = last_published_at(&client, "t1", "gcp-main").await;
    let of_version_2 = json!({"mapping_version": 2});
    let body = with(&first.delivery("cut-short", &[9]), of_version_2);
    let failed = cut_short(&first).send(&server, "t1", &body);
    assert_eq!(server.commit("t1", &failed).status, 202);
    assert_eq!(state_of(&server.ended("t1", &failed)), "failed");
    let listed = health(&server, "t1", "gcp-main");
    let expected =
        json!({"import_state": "failed", "import_id": failed, "last_publication_at": at});
    assert_eq!(listed, expected);
    let named = listed["import_id"].as_str().expect("an import's ID");
    let shown: Value = serde_json::from_str(&server.import("t1", named).body).expect("JSON");
    let fault = json!({"part": 1, "row_ordinal": 0, "column": "", "check": "format"});
    assert_eq!(shown["failures"], json!([fault]));
    let body = with(&first.delivery("a-trial", &[10]), only_checked(2));
    let trial = first.send(&server, "t1", &body);
    assert_eq!(server.commit("t1", &trial).status, 202);
    assert_eq!(state_of(&server.checked("t1", &trial)), "validated");
    assert_eq!(health(&server, "t1", "gcp-main"), expected);
    let of_t2 = health(&server, "t2", "gcp-main");
    assert_eq!(of_t2["import_id"], json!(import_of_t2));
}

/// The manifests of the cost agent's form: the version, a time, a count.
fn agent_sequence(version: u64, hour: u64, count: u64) -> [u64; 3] {
    [version, 1_794_736_800_000_000 + hour * 3_600_000_000, count]
}

/// The one value of `total` for `t1` in November.
async fn in_november(reports: &Reports<'_>) -> String {
    reports.billed("t1", IN_NOVEMBER).await
}

/// T7.
#[tokio::test(flavor = "multi_thread")]
async fn the_hand_cases() {
    skip_unless_live!();
    let port = 31_087;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_cases"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let reports = reports(&client, &database);
    for tenant in ["t1", "t2"] {
        server.with_sequence(tenant, "gcp-main", AGENT_ELEMENTS);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    let body = of_t2.delivery("DL17-1", &agent_sequence(1, 0, 4000));
    of_t2.publish(&server, "t2", &body);

    versions_of_a_manifest(&server).await;
    sequences_of_a_scope(&server, &reports).await;
    deliveries_that_come_twice(&server, &client, &database).await;
    faulty_bills(&server, &reports).await;
    assert_eq!(reports.billed("t2", IN_NOVEMBER).await, "GBP 7 1");
}

/// DL13, DL14 and DL15, each scope of them in a source of its own.
async fn versions_of_a_manifest(server: &Server) {
    let source_id = "gcp-versions";
    let reply = server.register("t1", &source(source_id, 24));
    assert_eq!(reply.status, 201, "{}", reply.body);
    let put = |version, elements| {
        let path = manifest_path(source_id, version);
        let headers = [("x-scope-orgid", "t1")];
        let body = manifest(version, elements);
        call(server.port, "PUT", &path, &headers, body).status
    };
    let elements = AGENT_ELEMENTS;
    assert_eq!(put(1, elements), 201);
    let bill = Bill::of_pounds(&["100"]);
    let of_version = |name: &str, version, hour| {
        let sequence = agent_sequence(version, hour, 1);
        let body = bill.delivery(name, &sequence);
        let scope = json!({"scope": ["versions"], "mapping_version": version});
        with(&body, scope)
    };
    let create = |body: &Value| server.create_of("t1", source_id, body);
    let first = bill.send_of(server, "t1", source_id, &of_version("first", 1, 0));
    assert_eq!(server.commit("t1", &first).status, 202);
    assert_eq!(state_of(&server.ended("t1", &first)), "published");
    let three = Bill::of_parts(vec![pounds(&["1"]).to_parquet(); 3], 1);
    let late = of_version("DL15", 1, 6);
    let late = with(&three.delivery("DL15", &agent_sequence(1, 6, 1)), {
        json!({"scope": late["scope"]})
    });
    let waiting = three.send_of(server, "t1", source_id, &late);

    let statuses = [
        put(1, elements),
        put(1, "\"a\",\"b\",\"c\""),
        put(2, elements),
    ];
    assert_eq!(statuses, [200, 409, 201]);
    assert_eq!(put(1, elements), 409);
    let active = "[1,1794736800000000,1]";
    let stale = create(&of_version("DL14", 1, 9));
    let import = import_of(&stale, 409);
    let quarantined = view(Some(&import), "quarantined", 1_000_000, &[], STALE);
    assert_eq!(stale.body, with_active(&quarantined, active));
    let unknown = create(&of_version("DL14-3", 3, 9));
    assert_eq!(unknown.status, 400, "{}", unknown.body);
    let error = "mapping_version: version 3 is not registered";
    assert_eq!(unknown.body, envelope("bad_data", error));

    assert_eq!(server.commit("t1", &waiting).status, 202);
    let ended = server.ended("t1", &waiting);
    let expected = three.shown(&waiting, "quarantined", STALE, active);
    assert_eq!(ended.body, expected);
    assert_eq!(state_of(&server.import("t1", &first)), "published");
}

/// DL17 to DL19, DL22, AT01, AT03 and AT41, in one scope.
async fn sequences_of_a_scope(server: &Server, reports: &Reports<'_>) {
    let base = in_november(reports).await;
    assert_eq!(base, "GBP 100 1");
    let of = |bill: &Bill, name: &str, [version, hour, count]: [u64; 3]| {
        let body = bill.delivery(name, &agent_sequence(version, hour, count));
        with(&body, json!({"mapping_version": version}))
    };
    let hundred = Bill::of_pounds(&["100"]);
    let ninety = Bill::of_pounds(&["90"]);
    hundred.publish(server, "t1", &of(&hundred, "DL17-1", [1, 0, 4000]));
    assert_eq!(in_november(reports).await, "GBP 200 2");
    let second = of(&ninety, "DL17-2", [1, 6, 4200]);
    let import = ninety.publish(server, "t1", &second);
    assert_eq!(in_november(reports).await, "GBP 190 2");

    // DL18: sent again, and under its ID something else.
    let published = server.import("t1", &import).body;
    let again = server.create("t1", &second);
    assert_eq!((again.status, &again.body), (200, &published));
    let other = with(&second, json!({"content_hash": "0".repeat(64)}));
    assert_eq!(server.create("t1", &other).status, 409);
    for is_trial in [false, true] {
        let mut wrong = with(
            &of(&ninety, "DL18", [1, 7, 4200]),
            json!({"content_hash": "1".repeat(64)}),
        );
        if is_trial {
            let trial = json!({"validate_only": true, "manifest": manifest_of(1, AGENT_ELEMENTS)});
            wrong = with(&wrong, trial);
        }
        let import = ninety.send(server, "t1", &wrong);
        assert_eq!(server.commit("t1", &import).status, 202);
        let ended = server.ended("t1", &import);
        assert_eq!(state_of(&ended), "failed");
        assert!(ended.body.contains("content_hash"), "{}", ended.body);
        assert_eq!(in_november(reports).await, "GBP 190 2");
    }

    // A second manifest; the first one's bill, and one of two elements.
    server.with_manifest("t1", "gcp-main", 2, AGENT_ELEMENTS);
    let again = server.create("t1", &second);
    assert_eq!((again.status, &again.body), (200, &published));
    let third = Bill::of_pounds(&["80"]);
    let sent = of(&third, "DL17-3", [2, 6, 4200]);
    third.publish(server, "t1", &sent);
    assert_eq!(in_november(reports).await, "GBP 180 2");
    let old = server.create("t1", &of(&ninety, "DL17-4", [1, 6, 4200]));
    assert_eq!(old.status, 409, "{}", old.body);
    assert!(old.body.contains("stale_sequence"), "{}", old.body);
    let short = with(
        &of(&third, "DL17-5", [2, 9, 1]),
        json!({"sequence": [2, 5]}),
    );
    let short = server.create("t1", &short);
    assert_eq!(short.status, 400, "{}", short.body);

    // DL19, AT03, AT41.
    let revisions = "gcp-revisions";
    server.with_sequence("t1", revisions, REVISION);
    let create = |bill: &Bill, name: &str, revision| {
        let body = bill.delivery(name, &[revision]);
        server.create_of("t1", revisions, &body)
    };
    for (bill, revision) in [(&hundred, 2), (&ninety, 3)] {
        let import = import_of(
            &create(bill, &format!("revision-{revision}"), revision),
            201,
        );
        bill.send_parts(server, "t1", &import);
        assert_eq!(server.commit("t1", &import).status, 202);
        assert_eq!(state_of(&server.ended("t1", &import)), "published");
    }
    assert_eq!(in_november(reports).await, "GBP 270 3");
    for (name, revision, reason) in [("DL19", 2, STALE), ("AT41", 3, CONFLICT)] {
        let refused = create(&hundred, name, revision);
        let import = import_of(&refused, 409);
        let quarantined = view(Some(&import), "quarantined", 1_000_000, &[], reason);
        let quarantined = with_active(&quarantined, "[3]");
        assert_eq!(refused.body, quarantined, "{name}");
        assert_eq!(server.import("t1", &import).body, quarantined, "{name}");
    }
    let resent = create(&ninety, "revision-3", 3);
    assert_eq!(
        (resent.status, state_of(&resent)),
        (200, "published".into())
    );
    let replayed = server.replay("t1", &import_of(&resent, 200));
    assert_eq!(replayed.status, 409, "{}", replayed.body);
    assert_eq!(in_november(reports).await, "GBP 270 3");

    // DL22: a trial under version 3, and the bill itself under version 2.
    let trial = with(
        &of(&third, "DL22", [3, 7, 4200]),
        json!({"validate_only": true, "manifest": manifest_of(3, AGENT_ELEMENTS)}),
    );
    let since = now_ms();
    let import = third.send(server, "t1", &trial);
    assert_eq!(server.commit("t1", &import).status, 202);
    let checked = server.checked("t1", &import);
    let validated = third.shown(&import, "validated", None, "null");
    assert_eq!(checked.body, validated);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(server.import("t1", &import).body, validated);
    // Its lines are stored nowhere: a try to publish it would only wait.
    let tries = format!(
        "SELECT toString(count()) AS s FROM system.query_log \
         WHERE log_comment = 'publication of {import}' \
         AND query_start_time_microseconds >= fromUnixTimestamp64Milli({since})"
    );
    run(reports.client, "SYSTEM FLUSH LOGS query_log").await;
    assert_eq!(texts(reports.client, &tries).await, ["0"]);
    let again = server.create("t1", &trial);
    assert_eq!((again.status, &again.body), (200, &validated));
    assert_eq!(in_november(reports).await, "GBP 270 3");
    third.publish(server, "t1", &of(&third, "DL22-2", [2, 7, 4200]));
    assert_eq!(in_november(reports).await, "GBP 270 3");
}

/// DL16, AT01, and the expired delivery of AT41.
async fn deliveries_that_come_twice(server: &Server, client: &ChClient, database: &ScopedDb) {
    let epochs = async || epochs_of(client, database.name(), "t1").await.len();
    let before = epochs().await;
    let three = Bill::of_parts(vec![pounds(&["1", "2"]).to_parquet(); 3], 2);
    let scope = json!({"scope": ["DL16"], "mapping_version": 2});
    let body = three.delivery("DL16", &agent_sequence(2, 0, 6));
    let body = with(&body, scope.clone());
    let import = import_of(&server.create("t1", &body), 201);
    let part = |number: usize| {
        let file = &three.files[number - 1];
        server.part("t1", &import, number, file).status
    };
    assert_eq!(part(1), 200);
    let again = server.create("t1", &body);
    let receiving = view(Some(&import), "receiving", 2, &[1], None);
    assert_eq!((again.status, again.body), (200, receiving));
    assert_eq!(part(2), 200);
    let early = server.commit("t1", &import);
    assert!(
        early.body.contains(r#""missing_parts":[3]"#),
        "{}",
        early.body
    );
    assert_eq!((early.status, part(2), part(3)), (409, 200, 200));
    for _ in 0..2 {
        assert_eq!(server.commit("t1", &import).status, 202);
    }
    assert_eq!(state_of(&server.ended("t1", &import)), "published");
    assert_eq!(server.commit("t1", &import).status, 202);

    // AT01: the whole of it once more.
    let again = server.create("t1", &body);
    assert_eq!((again.status, state_of(&again)), (200, "published".into()));
    assert_eq!([part(1), part(2), part(3)], [200; 3]);
    assert_eq!(server.commit("t1", &import).status, 202);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(epochs().await, before + 1);

    let waited = Bill::of_pounds(&["0"]);
    let body = waited.delivery("AT41-waited", &agent_sequence(2, 0, 1));
    let body = with(&body, json!({"scope": ["AT41"], "mapping_version": 2}));
    let first = put_old_import(client, "t1", &body, "").await;
    let expired = server.import("t1", &first);
    assert!(
        expired.body.contains(r#""reason":"expired""#),
        "{}",
        expired.body
    );
    let second = waited.publish(server, "t1", &body);
    assert_eq!(second, first.replace("-1", "-2"));
    assert_eq!(epochs().await, before + 2);
}

/// AT06, AT49 and R8b: none of them takes the place of the scope's bill.
async fn faulty_bills(server: &Server, reports: &Reports<'_>) {
    const SECOND: i64 = 1_000_000;
    let before = in_november(reports).await;
    let attribution = "IncludesRequesterAttribution";
    let source_id = "gcp-requesters";
    assert_eq!(server.register("t1", &source(source_id, 24)).status, 201);
    let declares = with(
        &manifest_of(1, AGENT_ELEMENTS),
        json!({"conditions": [attribution]}),
    );
    let path = manifest_path(source_id, 1);
    let headers = [("x-scope-orgid", "t1")];
    let reply = call(server.port, "PUT", &path, &headers, declares.to_string());
    assert_eq!(reply.status, 201, "{}", reply.body);

    let too_fine = (10_i128.pow(13) + 1).to_be_bytes().to_vec();
    let too_fine = pounds(&["1"]).with_declared(&[(
        "fixed_len_byte_array(16) BilledCost (DECIMAL(38,13))",
        Written::Fixed(vec![Some(too_fine)]),
    )]);
    let half = Written::Int64(vec![Some(CHARGED * SECOND + SECOND / 2)]);
    let half_a_second =
        pounds(&["1"]).with_declared(&[("int64 ChargePeriodStart (TIMESTAMP(MICROS,true))", half)]);
    let whole = pounds(&["1"]).to_parquet();
    let split = pounds(&["12"]).with("AllocatedMethodId", &[Some("by-hours")]);
    let requesters = pounds(&["1"])
        .with_all("CredentialId", None)
        .with_all("PrincipalId", None)
        .with("RequesterDetails", &[Some(r#"{"key":"a","value":"b"}"#)]);
    let sideways = pounds(&["1"]).with(
        "SkuPriceDetails",
        &[Some(r#"{"TokenDirection":"Sideways"}"#)],
    );
    let no_principal = pounds(&["1"])
        .with_all("CredentialId", None)
        .with_all("RequesterDetails", None);
    let unused = pounds(&["1.20"])
        .with_all("CommitmentDiscountId", Some("c"))
        .with_all("CommitmentDiscountStatus", Some("Unused"));
    let nameless = BillLines::new(Version::V1_5, 1_200).with_all("ServiceName", None);
    let main = "gcp-main";
    for (case, source_id, file, lines, fault, faults) in [
        (
            "AT06, an amount",
            main,
            too_fine.to_parquet(),
            1,
            (1, "BilledCost", "PRECISION_LOSS"),
            1,
        ),
        (
            "AT06, a time",
            main,
            half_a_second.to_parquet(),
            1,
            (1, "ChargePeriodStart", "PRECISION_LOSS"),
            1,
        ),
        (
            "AT06, cut short",
            main,
            whole[..whole.len() / 2].to_vec(),
            1,
            (0, "", "format"),
            1,
        ),
        (
            "AT06, 1,200 lines",
            main,
            nameless.to_parquet(),
            1_200,
            (1, "ServiceName", "not_null"),
            1_200,
        ),
        (
            "AT49, no service",
            main,
            split.to_parquet(),
            1,
            (1, "AllocatedServiceName", "allocated_service"),
            1,
        ),
        (
            "AT49, an object",
            source_id,
            requesters.to_parquet(),
            1,
            (1, "RequesterDetails", "json_shape"),
            1,
        ),
        (
            "AT49, sideways",
            main,
            sideways.to_parquet(),
            1,
            (1, "SkuPriceDetails", "allowed_value"),
            1,
        ),
        (
            "AT49, no column",
            source_id,
            no_principal.to_parquet(),
            1,
            (0, "PrincipalId", "conditional_column"),
            1,
        ),
        (
            "R8b",
            main,
            unused.to_parquet(),
            1,
            (1, "BilledCost", "commitment_billed"),
            1,
        ),
    ] {
        let version = if source_id == main { 2 } else { 1 };
        let any = Bill::of_pounds(&["1"]);
        let body = with(
            &any.delivery(case, &agent_sequence(version, 48, 1)),
            json!({"mapping_version": version, "row_count": lines}),
        );
        let import = import_of(&server.create_of("t1", source_id, &body), 201);
        assert_eq!(server.part("t1", &import, 1, &file).status, 200, "{case}");
        assert_eq!(server.commit("t1", &import).status, 202, "{case}");
        let ended = server.ended("t1", &import);
        let shown: Value = serde_json::from_str(&ended.body).expect("a JSON answer");
        let (row_ordinal, column, check) = fault;
        assert_eq!(
            json!([shown["state"], shown["reason"], shown["failures_total"]]),
            json!(["failed", "checks", faults]),
            "{case}"
        );
        assert_eq!(
            shown["failures"][0],
            json!({"part": 1, "row_ordinal": row_ordinal, "column": column, "check": check}),
            "{case}"
        );
        let named = shown["failures"].as_array().map(Vec::len);
        assert_eq!(named, Some(faults.min(1_000)), "{case}");
        assert_eq!(in_november(reports).await, before, "{case}");
    }
}

/// T8. X and Z stand behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_publication_is_cut_off() {
    skip_unless_live!();
    let port_x = 31_088;
    let port_y = 31_089;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_cut_off"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let behind = || spawn_at(port_x, &database, &proxy.address.to_string());
    let server_y = spawn(port_y, &database);
    let reports = reports(&client, &database);
    for tenant in ["t1", "t2"] {
        server_y.with_sequence(tenant, "gcp-main", REVISION);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(&server_y, "t2", &of_t2.delivery("revision-1", &[1]));
    let bill = |pounds: &str| Bill::of_pounds(&[pounds]);
    let hundred = bill("100");
    hundred.publish(&server_y, "t1", &hundred.delivery("revision-1", &[1]));

    // E7: its insert never reaches ClickHouse.
    let ninety = bill("90");
    let import = ninety.send(&server_y, "t1", &ninety.delivery("revision-2", &[2]));
    let server_x = behind();
    proxy.lay("epoch/2", Fault::HoldBack);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived("epoch/2");
    drop(server_x);
    assert_eq!(listed(&server_y, "t1"), "validated");
    assert_eq!(in_november(&reports).await, "GBP 100 1");
    let next = server_y.import("t1", &import);
    let validated = ninety.shown(&import, "validated", None, "null");
    assert_eq!((next.status, next.body), (200, validated));
    let ended = server_y.ended("t1", &import);
    assert_eq!(ended.body, ninety.shown(&import, "published", None, "[2]"));
    assert_eq!(listed(&server_y, "t1"), "published");
    assert_eq!(in_november(&reports).await, "GBP 90 1");

    // E8: it does, and nobody hears of it.
    let eighty = bill("80");
    let import = eighty.send(&server_y, "t1", &eighty.delivery("revision-3", &[3]));
    let server_x = behind();
    proxy.lay("epoch/3", Fault::HoldBack);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived("epoch/3");
    drop(server_x);
    proxy.release("epoch/3");
    let next = server_y.import("t1", &import);
    let published = eighty.shown(&import, "published", None, "[3]");
    assert_eq!((next.status, next.body), (200, published));
    assert_eq!(epochs_of(&client, database.name(), "t1").await.len(), 3);
    assert_eq!(in_november(&reports).await, "GBP 80 1");

    // Both publish revision 4, and revision 5 follows before X goes on.
    let seventy = bill("70");
    let import = seventy.send(&server_y, "t1", &seventy.delivery("revision-4", &[4]));
    let server_x = behind();
    proxy.lay(EPOCH, Fault::Delay);
    assert_eq!(server_x.commit("t1", &import).status, 202);
    proxy.wait_arrived(EPOCH);
    assert_eq!(state_of(&server_y.ended("t1", &import)), "published");
    let sixty = bill("60");
    sixty.publish(&server_y, "t1", &sixty.delivery("revision-5", &[5]));
    proxy.let_go(EPOCH);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(epochs_of(&client, database.name(), "t1").await.len(), 5);
    let steps = steps_of(&client, database.name(), "t1", &import).await;
    assert_eq!(steps, "[(1,'committed'),(2,'validated')]");
    let shown = server_x.import("t1", &import);
    assert_eq!(
        shown.body,
        seventy.shown(&import, "superseded", None, "[5]")
    );
    assert_eq!(in_november(&reports).await, "GBP 60 1");
    assert_eq!(reports.billed("t2", IN_NOVEMBER).await, "GBP 7 1");
}

/// T9. X stands behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn two_bills_at_once() {
    skip_unless_live!();
    let port_x = 31_090;
    let port_y = 31_091;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_at_once"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let proxy = LossyProxy::before(clickhouse_address());
    let (address, direct) = (proxy.address.to_string(), clickhouse_address());
    let logged = |port, address: &str| {
        let env = [
            ("CLICKHOUSE_SERVERS", address),
            ("CLICKHOUSE_DB", database.name()),
        ];
        Logged::spawn(port, &env)
    };
    let on_x = logged(port_x, &address);
    let on_y = logged(port_y, &direct);
    let (server_x, server_y) = (&on_x.server, &on_y.server);
    let reports = reports(&client, &database);
    for tenant in ["t1", "t2"] {
        server_y.with_sequence(tenant, "gcp-main", REVISION);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(server_y, "t2", &of_t2.delivery("E4-1", &[1]));
    let hundred = Bill::of_pounds(&["100"]);
    let ninety = Bill::of_pounds(&["90"]);
    let of_scope = |bill: &Bill, scope: &str, revision: u64| {
        let body = bill.delivery(&format!("{scope}-{revision}"), &[revision]);
        with(&body, json!({"scope": [scope]}))
    };
    let steps = async |import: &str| steps_of(&client, database.name(), "t1", import).await;
    let epochs = async || epochs_of(&client, database.name(), "t1").await;

    // E4, and what is still taken of the one that is refused.
    let first = hundred.send(server_y, "t1", &of_scope(&hundred, "E4", 1));
    ninety.publish(server_y, "t1", &of_scope(&ninety, "E4", 2));
    assert_eq!(server_y.commit("t1", &first).status, 202);
    let refused = hundred.shown(&first, "quarantined", STALE, "[2]");
    assert_eq!(server_y.ended("t1", &first).body, refused);
    assert_eq!(steps(&first).await, CHECKED_AND_REFUSED);
    let held = server_y.part("t1", &first, 1, &hundred.files[0]);
    assert_eq!((held.status, held.body.as_str()), (200, r#"{"part":1}"#));
    let other = server_y.part("t1", &first, 1, &ninety.files[0]);
    assert_eq!(other.status, 409, "{}", other.body);
    let commit = server_y.commit("t1", &first);
    assert_eq!((commit.status, commit.body), (202, refused));
    assert_eq!(in_november(&reports).await, "GBP 90 1");

    // E5.
    for round in 1..=20 {
        let scope = format!("E5-{round}");
        let one = hundred.send(server_y, "t1", &of_scope(&hundred, &scope, 1));
        let two = ninety.send(server_y, "t1", &of_scope(&ninety, &scope, 2));
        let mut commits = [(server_x, &one), (server_y, &two)];
        if round % 2 == 0 {
            commits.reverse();
        }
        std::thread::scope(|scope| {
            for (server, import) in commits {
                scope.spawn(|| assert_eq!(server.commit("t1", import).status, 202));
            }
        });
        let ended = state_of(&server_y.ended("t1", &one));
        assert!(["superseded", "quarantined", "published"].contains(&ended.as_str()));
        assert_eq!(state_of(&server_x.ended("t1", &two)), "published");
        let ended = state_of(&server_y.import("t1", &one));
        assert!(
            ["superseded", "quarantined"].contains(&ended.as_str()),
            "{ended}"
        );
        let total = format!("GBP {} {}", 90 * (round + 1), round + 1);
        assert_eq!(in_november(&reports).await, total, "{round}");
    }

    // E6a.
    let as_high = with(
        &of_scope(&hundred, "E6a", 2),
        json!({"delivery_id": "E6a-other"}),
    );
    let other = hundred.send(server_y, "t1", &as_high);
    ninety.publish(server_y, "t1", &of_scope(&ninety, "E6a", 2));
    assert_eq!(server_y.commit("t1", &other).status, 202);
    let refused = hundred.shown(&other, "quarantined", CONFLICT, "[2]");
    assert_eq!(server_y.ended("t1", &other).body, refused);

    // Revision 2 comes after X's read of the epoch, and after its decision.
    for held in ["the scope's read", "the claim"] {
        let one = hundred.send(server_y, "t1", &of_scope(&hundred, held, 1));
        let two = ninety.send(server_y, "t1", &of_scope(&ninety, held, 2));
        let name = match held {
            "the claim" => format!("epoch/{}", epochs().await.len() + 1),
            _ => SCOPE.to_owned(),
        };
        proxy.lay(&name, Fault::Delay);
        assert_eq!(server_x.commit("t1", &one).status, 202);
        proxy.wait_arrived(&name);
        assert_eq!(server_y.commit("t1", &two).status, 202);
        assert_eq!(state_of(&server_y.ended("t1", &two)), "published");
        proxy.let_go(&name);
        let refused = hundred.shown(&one, "quarantined", STALE, "[2]");
        assert_eq!(server_y.ended("t1", &one).body, refused, "{held}");
        assert_eq!(steps(&one).await, CHECKED_AND_REFUSED, "{held}");
    }

    // Thirty scopes over both servers.
    let before = epochs().await.len();
    let thirty: Vec<String> = (1..=30)
        .map(|number| {
            let scope = format!("thirty-{number}");
            ninety.send(server_y, "t1", &of_scope(&ninety, &scope, 1))
        })
        .collect();
    std::thread::scope(|scope| {
        for (import, server) in thirty.iter().zip([server_x, server_y].into_iter().cycle()) {
            scope.spawn(move || {
                assert_eq!(server.commit("t1", import).status, 202);
                assert_eq!(state_of(&server.ended("t1", import)), "published");
            });
        }
    });
    let all = epochs().await;
    assert_eq!(all.len(), before + 30);
    for (number, epoch) in (1..).zip(&all) {
        assert!(epoch.starts_with(&format!("{number} ")), "{epoch}");
    }
    for import in &thirty {
        let times = all.iter().filter(|epoch| epoch.ends_with(import.as_str()));
        assert_eq!(times.count(), 1, "{import}");
    }

    without_a_sequence(server_y, &client, &database, &reports).await;
    assert_eq!(reports.billed("t2", IN_NOVEMBER).await, "GBP 7 1");
    the_log_line_of_a_try([&on_x, &on_y], &proxy, &client, &database).await;
}

/// Of a source whose manifest names no sequence: A is created before B.
async fn without_a_sequence(
    server: &Server,
    client: &ChClient,
    database: &ScopedDb,
    reports: &Reports<'_>,
) {
    server.with_sequence("t1", "gcp-plain", "");
    let before = in_november(reports).await;
    let bills = ["100", "90"].map(|pounds| Bill::of_pounds(&[pounds]));
    let [of_a, of_b] = ["A", "B"].map(|name| (name, json!({"scope": ["plain"]})));
    let send = |bill: &Bill, (name, scope): (&str, Value)| {
        let body = with(&bill.delivery(name, &[]), scope);
        bill.send_of(server, "t1", "gcp-plain", &body)
    };
    let first = send(&bills[0], of_a);
    std::thread::sleep(Duration::from_millis(5));
    let second = send(&bills[1], of_b);
    assert_eq!(server.commit("t1", &second).status, 202);
    let ended = server.ended("t1", &second);
    assert_eq!(ended.body, bills[1].shown(&second, "published", None, "[]"));
    for (number, outcome) in [(1, "committed"), (2, "validated"), (3, "load_failed")] {
        put_step(
            client,
            &tables(database),
            &first,
            (number, outcome),
            now_ms(),
        )
        .await;
    }
    let replayed = server.replay("t1", &first);
    assert_eq!(replayed.status, 202, "{}", replayed.body);
    let refused = bills[0].shown(&first, "quarantined", STALE, "[]");
    assert_eq!(server.ended("t1", &first).body, refused);
    let after = in_november(reports).await;
    let pounds = |total: &str| -> i64 {
        let words: Vec<&str> = total.split(' ').collect();
        words[1].parse().expect("a whole amount")
    };
    assert_eq!(pounds(&after), pounds(&before) + 90);
}

/// For each of two tenants the lines of a bill that loses an epoch to a bill
/// of another scope and takes the next, of one that two servers publish, and
/// of two that fail their check.
async fn the_log_line_of_a_try(
    [on_x, on_y]: [&Logged; 2],
    proxy: &LossyProxy,
    client: &ChClient,
    database: &ScopedDb,
) {
    const CHECKED: &str = "a bill has been checked";
    const TRIED: &str = "a try to publish a bill has ended";
    let (server_x, server_y) = (&on_x.server, &on_y.server);
    for tenant in ["t1", "t2"] {
        let checked = |logged: &Logged, import: &str, validate_only: bool, lines: u64, outcome| {
            let faults = u64::from(outcome == "failed");
            assert_eq!(
                logged.said_of(import, CHECKED, outcome),
                format!(
                    "pulsus_write::ingest::costql::checking: {CHECKED} tenant={tenant} \
                     source_id=gcp-main import_id={import} validate_only={validate_only} parts=1 \
                     lines={lines} outcome={outcome} faults={faults}"
                )
            );
        };
        let tried = |logged: &Logged, import: &str, epoch: usize, lost: u64, outcome: &str| {
            assert_eq!(
                logged.said_of(import, TRIED, outcome),
                format!(
                    "pulsus_write::ingest::costql::publishing: {TRIED} tenant={tenant} \
                     source_id=gcp-main import_id={import} epoch={epoch} batches=1 lines=1 \
                     lost_epochs={lost} outcome={outcome}"
                )
            );
        };
        // X reaches for the next epoch and is held there.
        let bill = Bill::of_pounds(&["7319.42"]);
        let held_at = async |name: &str| {
            let body = with(&bill.delivery(name, &[1]), json!({"scope": [name]}));
            let import = bill.send(server_y, tenant, &body);
            let epoch = epochs_of(client, database.name(), tenant).await.len() + 1;
            let insert = format!("epoch/{epoch}");
            proxy.lay(&insert, Fault::Delay);
            assert_eq!(server_x.commit(tenant, &import).status, 202);
            proxy.wait_arrived(&insert);
            (import, epoch, insert)
        };

        let (import, epoch, insert) = held_at("logged").await;
        let other = Bill::of_pounds(&["1"]);
        let body = with(
            &other.delivery("in-between", &[1]),
            json!({"scope": ["between"]}),
        );
        other.publish(server_y, tenant, &body);
        proxy.let_go(&insert);
        wait_for_publication(client, tenant, &import).await;
        checked(on_x, &import, false, 1, "validated");
        tried(on_x, &import, epoch + 1, 1, "published");

        let (import, epoch, insert) = held_at("of-both").await;
        assert_eq!(server_y.commit(tenant, &import).status, 202);
        wait_for_publication(client, tenant, &import).await;
        proxy.let_go(&insert);
        tried(on_y, &import, epoch, 0, "published");
        tried(on_x, &import, epoch, 1, "already_published");

        let cut_short = |name: &str, others: Value| {
            let body = with(&bill.delivery(name, &[2]), others);
            let import = cut_short(&bill).send(server_x, tenant, &body);
            assert_eq!(server_x.commit(tenant, &import).status, 202);
            assert_eq!(state_of(&server_x.ended(tenant, &import)), "failed");
            import
        };
        let import = cut_short("cut-short", json!({"scope": ["logged"]}));
        checked(on_x, &import, false, 0, "failed");
        let import = cut_short("cut-short", only_checked(1));
        checked(on_x, &import, true, 0, "failed");
    }
    // No amount is logged.
    for logged in [on_x, on_y] {
        let mut lines = logged.lines();
        lines.retain(|line| line.contains("7319.42"));
        assert_eq!(lines, [""; 0]);
    }
}

/// `bill`, its one file cut short.
fn cut_short(bill: &Bill) -> Bill {
    let mut bill = bill.clone();
    let half = bill.files[0].len() / 2;
    bill.files[0].truncate(half);
    bill
}

/// What makes a delivery of this mapping version one that is only checked.
fn only_checked(version: u64) -> Value {
    let manifest: Value = serde_json::from_str(&manifest(version, REVISION)).expect("JSON");
    json!({"validate_only": true, "mapping_version": version, "manifest": manifest})
}

/// T10.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_sees_one_bill() {
    skip_unless_live!();
    const LINES_OF_A_PART: usize = 12_500;
    let port = 31_092;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_one_bill"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    for tenant in ["t1", "t2"] {
        server.with_sequence(tenant, "gcp-main", REVISION);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(&server, "t2", &of_t2.delivery("revision-1", &[1]));
    let is_over = AtomicBool::new(false);
    let reports = reports(&client, &database);
    let read = async {
        let mut totals = Vec::new();
        while !is_over.load(Ordering::Relaxed) {
            totals.push(in_november(&reports).await);
        }
        totals.push(in_november(&reports).await);
        totals
    };
    let publish = async {
        tokio::task::block_in_place(|| {
            for revision in 1..=10 {
                let amount = revision.to_string();
                let file = pounds(&vec![amount.as_str(); LINES_OF_A_PART]).to_parquet();
                let bill = Bill::of_parts(vec![file; 4], LINES_OF_A_PART as u64);
                let body = bill.delivery(&format!("revision-{revision}"), &[revision]);
                bill.publish(&server, "t1", &body);
            }
        });
        is_over.store(true, Ordering::Relaxed);
    };
    let (totals, ()) = std::thread::scope(|scope| {
        let runtime = tokio::runtime::Handle::current();
        let reading = scope.spawn({
            let runtime = runtime.clone();
            move || runtime.block_on(read)
        });
        tokio::task::block_in_place(|| runtime.block_on(publish));
        (reading.join().expect("the reports"), ())
    });
    let whole: Vec<String> = (1..=10)
        .map(|revision| format!("GBP {} 50000", 50_000 * revision))
        .collect();
    let mut newest = 0;
    for total in totals.iter().skip_while(|total| total.is_empty()) {
        let revision = whole.iter().position(|one| one == total);
        let revision = revision.unwrap_or_else(|| panic!("{total}: no bill's total"));
        assert!(revision >= newest, "{total} after {}", whole[newest]);
        newest = revision;
    }
    assert_eq!(newest, 9);
    assert!(totals.len() > 50, "{} reports", totals.len());
    assert_eq!(reports.billed("t2", IN_NOVEMBER).await, "GBP 7 1");
}

/// T10a.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_reads_its_own_bills() {
    skip_unless_live!();
    let port = 31_653;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_ranges"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let books = Books {
        tables: tables(&database),
        first: &client,
        other: &client,
    };
    let server = spawn(port, &database);
    let reports = (reports(&client, &database), server.port);
    reports_read_their_own_bills(&books, &[reports]).await;
}

/// T12: R4 and R6, and how much is read for them.
#[tokio::test(flavor = "multi_thread")]
async fn what_cannot_be_replayed() {
    skip_unless_live!();
    let port = 31_093;
    let database = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_costql_publish_it_replay"))
        .await
        .with_cost_tables()
        .await;
    let client = client(&database).await;
    let server = spawn(port, &database);
    let mut sent = Statements::default();
    for tenant in ["t1", "t2"] {
        server.with_sequence(tenant, "gcp-main", REVISION);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(&server, "t2", &of_t2.delivery("revision-1", &[1]));
    let mut refused = |import: &str, state: &str, statements| {
        let reply = sent.of(server.replay("t1", import), 409, statements, state);
        let error = format!(
            "VERSION_CONFLICT: import {import} is {state}; only a failed load can be replayed"
        );
        assert_eq!(reply.body, envelope("conflict", &error));
    };
    let bill = Bill::of_pounds(&["100"]);
    let receiving = import_of(&server.create("t1", &bill.delivery("open", &[1])), 201);
    refused(&receiving, "receiving", 1);
    let old = put_old_import(&client, "t1", &bill.delivery("old", &[1]), "").await;
    assert_eq!(server.import("t1", &old).status, 200);
    refused(&old, "failed", 1);
    let trial = json!({"validate_only": true, "manifest": manifest_of(1, REVISION)});
    let trial = with(&bill.delivery("trial", &[1]), trial);
    let trial = bill.send(&server, "t1", &trial);
    assert_eq!(server.commit("t1", &trial).status, 202);
    assert_eq!(state_of(&server.checked("t1", &trial)), "validated");
    refused(&trial, "validated", 1);
    let first = bill.publish(&server, "t1", &bill.delivery("revision-1", &[1]));
    refused(&first, "published", 2);
    bill.publish(&server, "t1", &bill.delivery("revision-2", &[2]));
    refused(&first, "superseded", 2);
    let stale = import_of(&server.create("t1", &bill.delivery("late", &[1])), 409);
    refused(&stale, "quarantined", 1);

    let unknown = format!("{}-1", "0".repeat(32));
    for (tenant, import) in [("t1", "40c8-1"), ("t1", unknown.as_str()), ("t2", &first)] {
        let reply = sent.of(server.replay(tenant, import), 404, 1, import);
        let error = format!("no import {import}");
        assert_eq!(reply.body, envelope("not_found", &error));
    }

    // R1 and R2, and no line twice.
    let late = bill.send(&server, "t1", &bill.delivery("revision-3", &[3]));
    for (number, outcome) in [(1, "committed"), (2, "validated"), (3, "load_failed")] {
        put_step(
            &client,
            &tables(&database),
            &late,
            (number, outcome),
            now_ms(),
        )
        .await;
    }
    let failed = server.import("t1", &late);
    let expected = bill.shown(&late, "failed", Some("load"), "null");
    let expected = expected.replace(r#""replay_eligible":false"#, r#""replay_eligible":true"#);
    assert_eq!(failed.body, expected);
    let replay = sent.of(server.replay("t1", &late), 202, 6, "R1");
    assert_eq!(replay.body, bill.shown(&late, "validated", None, "null"));
    wait_for_publication(&client, "t1", &late).await;
    let again = sent.of(server.replay("t1", &late), 202, 3, "R3");
    assert_eq!(again.body, bill.shown(&late, "published", None, "[3]"));
    let steps = steps_of(&client, database.name(), "t1", &late).await;
    assert_eq!(
        steps,
        "[(1,'committed'),(2,'validated'),(3,'load_failed'),(4,'replayed')]"
    );
    assert_eq!(part_rows(&client, "t1", &late).await, "1");
    sent.assert_sent(&client, database.name()).await;
}

/// A manifest of a source that is not sent by day.
fn manifest_of(version: u64, elements: &str) -> Value {
    serde_json::from_str(&manifest(version, elements)).expect("a manifest")
}
