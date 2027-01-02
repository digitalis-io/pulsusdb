//! Issue #1146: emissions on two shards of three servers **A**, **B** and
//! **C**, one of which lacks their rows.
//!
//! And issue #1148: a record of a read that one server has not copied yet.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/carbonql.rs"]
mod carbonql;
#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/costql_query.rs"]
mod costql_query;

use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;

use carbonql::{
    E1_SEQUENCE, E1_TIME, E1_TOTAL_OF_T2, Month, Totals, batches_of, epochs_of, of_month, state_of,
    steps_of, with_source,
};
use costql::{Sender, Server, texts};
use costql_bills::{Bill, IN_NOVEMBER, Reports, now_ms, put_step};
use costql_cluster::{CLUSTER, Cluster, TENANT, copied};
use costql_query::{DECEMBER, Times, get, path};

const ROWS: &str = "carbon_rows";
const ROWS_OF_ALL: &str = "carbon_rows_dist";
const NOVEMBER: &str = "2026-11";
const MINUTE_MS: i64 = 60_000;

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// A PulsusDB on A, and what each ClickHouse server answers.
struct Setting<'a> {
    cluster: &'a Cluster,
    clients: &'a [ChClient],
    on_a: &'a Server,
}

impl Setting<'_> {
    fn tables(&self) -> CatalogueTables {
        CatalogueTables {
            language: "carbon",
            ..self.cluster.tables(CLUSTER, 0)
        }
    }

    fn totals(&self) -> Vec<Totals<'_>> {
        let of_client = |client| Totals {
            client,
            tables: self.tables(),
            rows: ROWS_OF_ALL,
        };
        self.clients.iter().map(of_client).collect()
    }

    /// Every server's total of the account's November.
    async fn assert_total(&self, tenant: &str, account: &str, total: &str, ctx: &str) {
        for (i, totals) in self.totals().iter().enumerate() {
            let held = totals.of(tenant, account, NOVEMBER).await;
            assert_eq!(held, total, "{ctx}, {i}");
        }
    }

    /// Creates and sends 60 rows of 1 kg for `account`, which reach every
    /// shard.
    fn send_sixty(&self, sender: Sender, account: &str) -> (Month, String) {
        let month = Month::of_account(account, NOVEMBER, "17", &[("1", "0"); 60]);
        let create = month.delivery(account, E1_TIME);
        let create = of_month(&create, account, NOVEMBER);
        let import = month.send(sender, TENANT, &create);
        (month, import)
    }
}

/// T14.
#[tokio::test(flavor = "multi_thread")]
async fn two_shards() {
    skip_unless_live!();
    let port_a = 31_298;
    let database = pulsus_testkit::test_db("pulsus_carbonql_cluster_it");
    let cluster = Cluster::with_carbon_tables(database).await;
    let mut clients = Vec::new();
    for node in cluster.nodes() {
        clients.push(cluster.client_of(node, 0).await);
    }
    let on_a = cluster.spawn(port_a, &cluster.node_a);
    let setting = Setting {
        cluster: &cluster,
        clients: &clients,
        on_a: &on_a,
    };
    for tenant in [TENANT, "t2"] {
        with_source(on_a.emissions(), tenant, "gcp-main");
    }
    let of_t2 = Month::example(7);
    let create = of_t2.delivery("gcp-GB-1-2026-11-a", E1_TIME);
    of_t2.publish(on_a.emissions(), "t2", &create);

    a_large_month(&setting).await;
    rows_that_one_server_lacks(&setting).await;
    rows_that_stay_away(&setting).await;
    a_bill_under_the_same_id(&setting).await;
    setting
        .assert_total("t2", "GB-1", E1_TOTAL_OF_T2, "t2")
        .await;
}

/// 20,000 rows in two parts, on the shards their hashes name.
async fn a_large_month(setting: &Setting<'_>) {
    let month = Month::of_totals(&[("1", "2"); 20_000]).in_parts_of(10_000);
    let create = month.delivery("large", E1_TIME);
    month.publish(setting.on_a.emissions(), TENANT, &create);
    setting
        .assert_total(TENANT, "GB-1", "location 20000, market 40000", "large")
        .await;
    for node in setting.cluster.nodes() {
        copied(setting.cluster, ROWS, node).await;
    }
    // A and C are the first shard, B the second.
    let mut rows = Vec::new();
    for (client, shard) in setting.clients.iter().zip([0, 1, 0]) {
        let sql = format!(
            "SELECT toString((count(), uniqExact(row_id), \
             countIf(cityHash64(tenant_id, row_id) % 2 != {shard}))) AS s \
             FROM {}.{ROWS} WHERE tenant_id = '{TENANT}'",
            setting.cluster.database
        );
        let held = texts(client, &sql).await.concat();
        let held: Vec<u64> = held
            .trim_matches(['(', ')'])
            .split(',')
            .map(|number| number.parse().expect("a number"))
            .collect();
        assert_eq!((held[0], held[2]), (held[1], 0), "shard {shard}");
        rows.push(held[0]);
    }
    assert_eq!(rows[0], rows[2]);
    assert_eq!(rows[0] + rows[1], 20_000);
}

/// C does not copy the rows for a while.
async fn rows_that_one_server_lacks(setting: &Setting<'_>) {
    let cluster = setting.cluster;
    let sender = setting.on_a.emissions();
    cluster.copying(ROWS, &cluster.node_c, "STOP").await;
    let (month, import) = setting.send_sixty(sender, "GB-2");
    assert_eq!(sender.commit(TENANT, &import).status, 202);
    sender.checked(TENANT, &import);
    let validated = month.shown(&import, "validated", None, "null");
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(sender.import(TENANT, &import).body, validated);
        setting.assert_total(TENANT, "GB-2", "", "lacking").await;
    }
    // What the statement that adds says of a server without the rows.
    let database = &cluster.database;
    let batches = batches_of(&setting.clients[0], database, TENANT, &import).await;
    let [on_a, _, on_c] = setting.totals().try_into().ok().expect("three servers");
    let read = on_a.rows_read(TENANT, NOVEMBER, &batches).await;
    assert_eq!(read, 60);
    let read = on_c.rows_read(TENANT, NOVEMBER, &batches).await;
    assert!(read < 60, "{read} rows of 60");

    cluster.copying(ROWS, &cluster.node_c, "START").await;
    copied(cluster, ROWS, &cluster.node_c).await;
    let ended = sender.ended(TENANT, &import);
    let published = month.shown(&import, "published", None, E1_SEQUENCE);
    assert_eq!(ended.body, published);
    setting
        .assert_total(TENANT, "GB-2", "location 60, market 0", "copied")
        .await;
}

/// The same, eleven minutes after the check.
async fn rows_that_stay_away(setting: &Setting<'_>) {
    let cluster = setting.cluster;
    let sender = setting.on_a.emissions();
    cluster.copying(ROWS, &cluster.node_c, "STOP").await;
    let (month, import) = setting.send_sixty(sender, "GB-3");
    let checked_at = now_ms() - 11 * MINUTE_MS;
    for step in [(1, "committed"), (2, "validated")] {
        let client = &setting.clients[0];
        put_step(client, &setting.tables(), &import, step, checked_at).await;
    }
    let failed = month.shown(&import, "failed", Some("load"), "null");
    let failed = failed.replace(r#""replay_eligible":false"#, r#""replay_eligible":true"#);
    assert_eq!(sender.ended(TENANT, &import).body, failed);
    setting.assert_total(TENANT, "GB-3", "", "failed").await;

    let validated = month.shown(&import, "validated", None, "null");
    let replay = sender.replay(TENANT, &import);
    assert_eq!((replay.status, &replay.body), (202, &validated));
    setting.assert_total(TENANT, "GB-3", "", "replayed").await;
    cluster.copying(ROWS, &cluster.node_c, "START").await;
    copied(cluster, ROWS, &cluster.node_c).await;
    let ended = sender.ended(TENANT, &import);
    let published = month.shown(&import, "published", None, E1_SEQUENCE);
    assert_eq!(ended.body, published);
    let steps = "[(1,'committed'),(2,'validated'),(3,'load_failed'),(4,'replayed')]";
    for client in setting.clients {
        let held = steps_of(client, &cluster.database, TENANT, &import).await;
        assert_eq!(held, steps);
        let epochs = epochs_of(client, &cluster.database, TENANT).await;
        let of_import = epochs.iter().filter(|epoch| epoch.ends_with(&import));
        assert_eq!(of_import.count(), 1);
    }
    setting
        .assert_total(TENANT, "GB-3", "location 60, market 0", "published")
        .await;
}

/// A bill and emissions of one source and delivery ID, sent side by side.
async fn a_bill_under_the_same_id(setting: &Setting<'_>) {
    let (server, sender) = (setting.on_a, setting.on_a.emissions());
    server.with_sequence(TENANT, "gcp-main", r#""revision""#);
    let bill = Bill::of_pounds(&["100"]);
    let month = Month::of_account("GB-6", NOVEMBER, "17", &[("6", "1")]);
    let create = month.delivery("one-id", E1_TIME);
    let create = of_month(&create, "GB-6", NOVEMBER);
    let (of_bill, of_month) = std::thread::scope(|scope| {
        let of_bill = scope.spawn(|| bill.publish(server, TENANT, &bill.delivery("one-id", &[1])));
        let of_month = scope.spawn(|| month.publish(sender, TENANT, &create));
        (
            of_bill.join().expect("the bill"),
            of_month.join().expect("the emissions"),
        )
    });
    assert_eq!(of_bill, of_month, "one ID in both languages");
    assert_eq!(state_of(&server.import(TENANT, &of_bill)), "published");
    let shown = month.shown(&of_month, "published", None, E1_SEQUENCE);
    assert_eq!(sender.import(TENANT, &of_month).body, shown);
    setting
        .assert_total(TENANT, "GB-6", "location 6, market 1", "one ID")
        .await;
    for client in setting.clients {
        let reports = Reports {
            client,
            tables: setting.cluster.tables(CLUSTER, 0),
            lines: "focus_rows_CostAndUsage_dist",
            settings: "",
        };
        assert_eq!(reports.billed(TENANT, IN_NOVEMBER).await, "GBP 100 1");
    }
}

/// T10: C does not copy the publications for a while.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_is_copied() {
    skip_unless_live!();
    const PUBLICATIONS: &str = "carbon_publications";
    let port_a = 31_543;
    let port_c = 31_544;
    let database = pulsus_testkit::test_db("pulsus_carbonql_cluster_it_reads");
    let cluster = Cluster::with_carbon_tables(database).await;
    let [on_a, _on_c] = [(port_a, &cluster.node_a), (port_c, &cluster.node_c)]
        .map(|(port, node)| cluster.spawn_at(port, &node.address(), &[("PULSUS_MODE", "all")]));
    let sender = on_a.emissions();
    for tenant in [TENANT, "t2"] {
        with_source(sender, tenant, "gcp-main");
    }
    let record =
        r#"{"scope":["GB-1","2026-11"],"outcome":"denied","read_at":"2026-12-20T06:00:00Z"}"#;
    let send = || {
        sender.ask(
            TENANT,
            "POST",
            "/api/v1/carbon/sources/gcp-main/reads",
            record,
        )
    };
    // Of this tenant on each PulsusDB, and of the other on A.
    let is_told = |port: u16, tenant: &str| {
        let query = "sum by (state) (sum_over_time(carbonql:coverage[30d]))";
        let reply = get(port, tenant, &path(query, Times::At(DECEMBER)));
        assert_eq!(reply.status, 200, "{}", reply.body);
        reply.body.contains(r#""state":"denied""#)
    };
    cluster.copying(PUBLICATIONS, &cluster.node_c, "STOP").await;
    let began = Instant::now();
    let reply = send();
    let took = began.elapsed();
    assert_eq!(reply.status, 503, "{}", reply.body);
    let (least, most) = (Duration::from_secs(9), Duration::from_secs(20));
    assert!(took > least && took < most, "{took:?}");
    for (port, tenant, expected) in [
        (port_a, TENANT, true),
        (port_c, TENANT, true),
        (port_a, "t2", false),
    ] {
        assert_eq!(is_told(port, tenant), expected, "{port}, {tenant}");
    }
    cluster
        .copying(PUBLICATIONS, &cluster.node_c, "START")
        .await;
    copied(&cluster, PUBLICATIONS, &cluster.node_c).await;
    let reply = send();
    assert_eq!(reply.status, 200, "{}", reply.body);
    assert!(is_told(port_a, TENANT));
}
