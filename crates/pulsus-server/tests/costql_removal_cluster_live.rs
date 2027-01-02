//! Issue #1043: the lines that no report can read any more are removed on two
//! shards of three servers **A**, **B** and **C**, one of which lacks a row or
//! is behind.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/costql_removal.rs"]
mod costql_removal;

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::{ChClient, Idempotency};
use pulsus_costql::kind::CostQl;
use pulsus_delivery::catalogue::uuid_text;
use pulsus_delivery::removal::{Amounts, RemovalError, StoredBatch, remove_lines, remove_once};

use costql::{run, texts};
use costql_bills::{IN_NOVEMBER, Reports, now_ms};
use costql_cluster::{CLUSTER, Cluster, Reachable, copied};
use costql_removal::{
    GO, Import, NOON, OLD_BATCHES, OldBills, Row, Rows, STAY, Stored, batch_of, days, named,
    wait_until_removed,
};

const LINES: &str = "focus_rows_CostAndUsage";
const SHARDED_LINES: &str = "focus_rows_CostAndUsage_dist";
const PUBLICATIONS: &str = "cost_publications";
const HISTORY: [&str; 4] = [
    PUBLICATIONS,
    "cost_imports",
    "cost_import_parts",
    "cost_import_steps",
];
const ALL: Amounts = Amounts {
    page: 10_000,
    run: 100_000,
};
const AT_ONCE: Duration = Duration::ZERO;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// A database on the three servers, and a client of it on each.
struct Setting {
    cluster: Cluster,
    clients: [ChClient; 3],
}

impl Setting {
    async fn fresh(database: String) -> Setting {
        let cluster = Cluster::fresh(database).await;
        let clients = [
            cluster.client_of(&cluster.node_a, 0).await,
            cluster.client_of(&cluster.node_b, 0).await,
            cluster.client_of(&cluster.node_c, 0).await,
        ];
        Setting { cluster, clients }
    }

    fn old_bills(&self, present: i64) -> OldBills<'_> {
        OldBills {
            client: &self.clients[0],
            database: &self.cluster.database,
            lines: SHARDED_LINES,
            present,
        }
    }

    fn tables(&self) -> CatalogueTables {
        self.cluster.tables(CLUSTER, 0)
    }

    fn reports<'a>(&'a self, client: &'a ChClient, tables: CatalogueTables) -> Reports<'a> {
        Reports {
            client,
            tables,
            lines: SHARDED_LINES,
            settings: "",
        }
    }

    /// Every server's total of November.
    async fn assert_totals(&self, tenant: &str, total: &str, ctx: &str) {
        for client in &self.clients {
            let reports = self.reports(client, self.tables());
            let billed = reports.billed(tenant, IN_NOVEMBER).await;
            assert_eq!(billed, total, "{ctx}, {tenant}");
        }
    }

    /// B and C copy `tables` from A, or no longer do.
    async fn copying(&self, tables: &[&str], verb: &str) {
        for table in tables {
            for node in [&self.cluster.node_b, &self.cluster.node_c] {
                self.cluster.copying(table, node, verb).await;
            }
        }
    }

    async fn all_copied(&self, tables: &[&str]) {
        for table in tables {
            for node in self.cluster.nodes() {
                copied(&self.cluster, table, node).await;
            }
        }
    }

    /// The removals that the servers know of, together.
    async fn removals_sent(&self) -> String {
        let database = &self.cluster.database;
        let sql = format!(
            "SELECT toString(count()) AS s FROM clusterAllReplicas('{CLUSTER}', system.mutations) \
             WHERE database = '{database}'"
        );
        texts(&self.clients[0], &sql).await.concat()
    }

    async fn all_removed(&self) {
        for client in &self.clients {
            wait_until_removed(client, &self.cluster.database).await;
        }
    }

    /// Only the batches that stay are left, on every server.
    async fn assert_stay(&self, old: &OldBills<'_>, ctx: &str) {
        let stay = STAY.map(|(tenant, numbers)| (tenant.to_owned(), numbers.to_vec()));
        assert_eq!(old.left().await, BTreeMap::from(stay), "{ctx}");
        let go: Vec<String> = GO
            .iter()
            .flat_map(|(_, numbers)| numbers.iter().map(|number| format!("'{number:012x}'")))
            .collect();
        let sql = format!(
            "SELECT toString(count()) AS s FROM {}.{LINES} \
             WHERE right(toString(batch_id), 12) IN ({})",
            self.cluster.database,
            go.join(", ")
        );
        for client in &self.clients {
            assert_eq!(texts(client, &sql).await, ["0"], "{ctx}");
        }
    }
}

/// How many lists of old batches the server of `client` has read to the end.
async fn lists_read(client: &ChClient, database: &str) -> String {
    run(client, "SYSTEM FLUSH LOGS query_log").await;
    let sql = format!(
        "SELECT toString(count()) AS s FROM system.query_log \
         WHERE type = 'QueryFinish' AND is_initial_query AND event_date >= yesterday() \
         AND position(query, '{database}.{PUBLICATIONS}') > 0 \
         AND position(query, 'AS next_' || 'batches') > 0"
    );
    texts(client, &sql).await.concat()
}

/// T7.
#[tokio::test(flavor = "multi_thread")]
async fn the_newest_bill_is_known_to_one() {
    skip_unless_live!();
    let setting = Setting::fresh(pulsus_testkit::test_db("pulsus_costql_removal_cluster_it")).await;
    let cluster = &setting.cluster;
    let [_, client_b, _] = &setting.clients;
    let old = setting.old_bills(now_ms());
    let batch = |number| Stored {
        tenant: "t1",
        number,
        began: days(300.0),
        rows: Rows::None,
        salt: 0,
    };
    let of_t2 = Stored {
        tenant: "t2",
        rows: Rows::Bill {
            epoch: 1,
            scope_key: 1,
            published: days(300.0),
            import: Import {
                created: days(300.0),
                steps: &[],
            },
        },
        ..batch(1)
    };
    old.put(&of_t2).await;
    let hundred = [batch(1), batch(2), batch(3)];
    for (stored, lines) in hundred.iter().zip([40, 30, 30]) {
        old.put_lines(stored, lines).await;
    }
    old.put_lines(&batch(4), 90).await;
    old.put_publication(&hundred, 1, 1, days(300.0)).await;
    setting.all_copied(&[LINES, PUBLICATIONS]).await;
    setting.copying(&[PUBLICATIONS], "STOP").await;
    old.put_publication(&[batch(4)], 2, 1, days(200.0)).await;

    // F2a: A alone knows that GBP 90 has replaced GBP 100.
    let by_two = Amounts { page: 2, ..ALL };
    let tables = setting.tables();
    let waits = remove_once::<CostQl>(client_b, &tables, now_ms(), AT_ONCE, by_two).await;
    let waits = waits.expect("the run ends");
    assert_eq!(waits.batches, []);
    assert_eq!(waits.waiting, BTreeSet::from([("t1".to_owned(), 1)]));
    let mut lacking = BTreeSet::new();
    for client in &setting.clients[1..] {
        lacking.extend(texts(client, "SELECT hostName() AS s").await);
    }
    assert_eq!(waits.lacking, lacking);
    let without_a = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_removal_cluster_it_bc"),
        &[&cluster.node_b, &cluster.node_c],
    )
    .await;
    let without_a = setting.reports(client_b, cluster.tables(&without_a.name, 0));
    assert_eq!(without_a.billed("t1", IN_NOVEMBER).await, "GBP 100 100");

    // F2b: a report chose GBP 100, and then everybody knows.
    setting.copying(&[PUBLICATIONS], "START").await;
    setting.all_copied(&[PUBLICATIONS]).await;
    let five = Duration::from_secs(5);
    let lists_before = lists_read(client_b, &setting.cluster.database).await;
    let run_at_b = remove_once::<CostQl>(client_b, &tables, now_ms(), five, ALL);
    let report = async {
        let client = setting.cluster.client_of(&cluster.node_b, 0).await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while lists_read(&client, &setting.cluster.database).await == lists_before {
            assert!(Instant::now() < deadline, "no list was read");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let chosen_before = without_a.billed_up_to("t1", IN_NOVEMBER, 1).await;
        (chosen_before, setting.removals_sent().await)
    };
    let (removed, (chosen_before, sent)) = tokio::join!(run_at_b, report);
    assert_eq!(chosen_before, "GBP 100 100");
    assert_eq!(sent, "0", "a removal before its time");
    let removed = removed.expect("the run ends");
    assert_eq!(
        named(&removed),
        BTreeMap::from([("replaced", vec![1, 2, 3])])
    );
    assert!(removed.waiting.is_empty());
    setting.all_removed().await;
    let left = [("t1".to_owned(), vec![4]), ("t2".to_owned(), vec![1])];
    assert_eq!(old.left().await, BTreeMap::from(left));
    setting.assert_totals("t1", "GBP 90 90", "F2b").await;
    setting.assert_totals("t2", "GBP 1 1", "F2b").await;
}

/// The lines of a batch that goes: four inserts' worth, over both shards.
const MANY: u64 = 200_000;

/// The same batch with an ID by which its first lines and the next ones lie
/// on different shards.
async fn on_both_shards<'a>(old: &OldBills<'_>, stored: &Stored<'a>) -> Stored<'a> {
    for salt in 0..64 {
        let salted = Stored { salt, ..*stored };
        let batch = uuid_text(batch_of(old.present, &salted));
        let sql = format!(
            "SELECT toString(cityHash64(toUUID('{batch}'), toUInt64(0)) % 2 != \
             cityHash64(toUUID('{batch}'), toUInt64(1)) % 2) AS s"
        );
        if texts(old.client, &sql).await == ["1"] {
            return salted;
        }
    }
    panic!("no ID of 64 is on both shards");
}

/// T4's batches anew. B and C lack a row of each of four that A has: the
/// publication of 22, the part of 11, the steps of 18 and the create of 12.
async fn put_anew(setting: &Setting, old: &OldBills<'_>) {
    let database = &setting.cluster.database;
    for table in HISTORY.iter().chain([&LINES]) {
        let sql = format!("TRUNCATE TABLE {database}.{table} ON CLUSTER '{CLUSTER}' SYNC");
        run(&setting.clients[0], &sql).await;
    }
    let lacking = [
        (22, Row::Publication),
        (11, Row::Part),
        (18, Row::Steps),
        (12, Row::Create),
    ];
    let goes = |number: u64| GO.iter().any(|(_, numbers)| numbers.contains(&number));
    let mut known_to_one = Vec::new();
    for stored in &OLD_BATCHES {
        let (stored, lines) = match goes(stored.number) {
            true => (on_both_shards(old, stored).await, MANY),
            false => (*stored, 1),
        };
        old.put_lines(&stored, lines).await;
        match lacking.iter().find(|(number, _)| *number == stored.number) {
            Some((_, row)) => {
                old.put_rows_without(&stored, *row).await;
                known_to_one.push((stored, *row));
            }
            None => old.put_rows(&stored).await,
        }
    }
    setting.all_copied(&HISTORY).await;
    setting.all_copied(&[LINES]).await;
    setting.copying(&HISTORY, "STOP").await;
    for (stored, row) in &known_to_one {
        old.put_row(stored, *row).await;
    }
    let first = on_both_shards(old, &OLD_BATCHES[1]).await;
    let batch = uuid_text(batch_of(old.present, &first));
    let held = format!(
        "SELECT toString(count() > 0) AS s FROM {database}.{LINES} WHERE batch_id = '{batch}'"
    );
    for client in &setting.clients {
        assert_eq!(texts(client, &held).await, ["1"], "a shard has none");
    }
}

const TOTAL_OF_T1: &str = "GBP 3 3";
const TOTAL_OF_T2: &str = "GBP 1 1";

/// T8.
#[tokio::test(flavor = "multi_thread")]
async fn all_servers_are_asked() {
    skip_unless_live!();
    let database = pulsus_testkit::test_db("pulsus_costql_removal_cluster_it_all");
    let setting = Setting::fresh(database).await;
    let [client_a, client_b, client_c] = &setting.clients;
    let old = &setting.old_bills(NOON);
    let tables = &setting.tables();
    let expected = BTreeMap::from(GO.map(|(why, numbers)| (why, numbers.to_vec())));
    let stand = async |ctx: &str| {
        setting.all_removed().await;
        setting.assert_stay(old, ctx).await;
        setting.assert_totals("t1", TOTAL_OF_T1, ctx).await;
        setting.assert_totals("t2", TOTAL_OF_T2, ctx).await;
    };
    let remove_at = |client| remove_once::<CostQl>(client, tables, NOON, AT_ONCE, ALL);

    put_anew(&setting, old).await;
    an_address_without_a_server(&setting).await;
    let removed = remove_at(client_b).await.expect("the run ends");
    assert_eq!(named(&removed), expected, "F2");
    setting.copying(&HISTORY, "START").await;
    setting.all_copied(&HISTORY).await;
    stand("F2").await;

    // F3: C is behind with the removal, and PulsusDB starts again.
    put_anew(&setting, old).await;
    setting.copying(&HISTORY, "START").await;
    setting.all_copied(&HISTORY).await;
    let of_c = async |verb: &str| {
        for what in ["FETCHES", "REPLICATION QUEUES"] {
            let sql = format!("SYSTEM {verb} {what} {}.{LINES}", tables.database);
            run(client_c, &sql).await;
        }
    };
    of_c("STOP").await;
    remove_at(client_a).await.expect("the run ends");
    let again = remove_at(client_b).await;
    assert!(
        matches!(again, Err(RemovalError::Unfinished { .. })),
        "{again:?}"
    );
    setting.assert_totals("t1", TOTAL_OF_T1, "F3").await;
    of_c("START").await;
    stand("F3").await;

    // F4: one shard alone removes.
    put_anew(&setting, old).await;
    setting.copying(&HISTORY, "START").await;
    setting.all_copied(&HISTORY).await;
    let mut of_one_shard = Vec::new();
    for stored in &OLD_BATCHES {
        if GO
            .iter()
            .any(|(_, numbers)| numbers.contains(&stored.number))
        {
            let stored = on_both_shards(old, stored).await;
            of_one_shard.push(StoredBatch {
                tenant_id: stored.tenant.to_owned(),
                source_id: "gcp-main".to_owned(),
                batch_id: batch_of(old.present, &stored),
            });
        }
    }
    let on_one = CatalogueTables {
        cluster: None,
        ..tables.clone()
    };
    for removal in remove_lines::<CostQl>(&on_one, &of_one_shard) {
        let settings = removal.settings(&on_one);
        let sent = client_b.execute(&removal.sql, &settings, Idempotency::NonIdempotent);
        sent.await.expect("one shard removes");
    }
    setting.all_removed().await;
    setting.assert_totals("t1", TOTAL_OF_T1, "F4").await;
    let rest = remove_at(client_b).await.expect("the run ends");
    assert_eq!(named(&rest), expected, "F4");
    stand("F4").await;

    // F6: two at once.
    put_anew(&setting, old).await;
    setting.copying(&HISTORY, "START").await;
    setting.all_copied(&HISTORY).await;
    let (one, other) = tokio::join!(remove_at(client_a), remove_at(client_b));
    for run in [one, other] {
        // The second may find the removal of the first.
        match run {
            Ok(_) | Err(RemovalError::Unfinished { .. }) => {}
            Err(failure) => panic!("{failure}"),
        }
    }
    stand("F6").await;
}

/// F1: one address of a cluster that has none of its own, which only CI's
/// servers are told of: an error, and nothing is sent.
async fn an_address_without_a_server(setting: &Setting) {
    const WITH_A_DEAD_ADDRESS: &str = "pulsus_test_cluster_drop";
    let client_a = &setting.clients[0];
    let sql = format!(
        "SELECT toString(count() > 0) AS s FROM system.clusters \
         WHERE cluster = '{WITH_A_DEAD_ADDRESS}'"
    );
    if texts(client_a, &sql).await != ["1"] {
        assert!(std::env::var_os("CI").is_none(), "CI's servers know it");
        eprintln!("F1 is left out: no cluster {WITH_A_DEAD_ADDRESS}");
        return;
    }
    let tables = setting.cluster.tables(WITH_A_DEAD_ADDRESS, 0);
    let run = remove_once::<CostQl>(client_a, &tables, NOON, AT_ONCE, ALL).await;
    assert!(matches!(run, Err(RemovalError::Server(_))), "{run:?}");
    assert_eq!(setting.removals_sent().await, "0");
}
