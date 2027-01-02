//! Issue #1147: what the clouds emitted, asked of a PulsusDB at each of three
//! ClickHouse servers **A**, **B** and **C** of two shards, one of which may
//! lack rows or publications.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/carbonql.rs"]
mod carbonql;
#[path = "support/carbonql_store.rs"]
mod carbonql_store;
#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/costql_query.rs"]
mod costql_query;

use std::time::Duration;

use serde_json::Value;

use carbonql_store::{Delivery, LM, MORE, Store, both, more_of, row, times};
use costql::{Server, envelope, run};
use costql_cluster::{Cluster, copied};
use costql_query::{DECEMBER, Times, get, path};

const ROWS: &str = "carbon_rows";
const PUBLICATIONS: &str = "carbon_publications";
const TENANT: &str = "t1";

/// An answer: its status, and the market-based kilograms or the error.
type Found = (u16, String);

fn not_readable() -> Found {
    let text = "SOURCE_UNAVAILABLE: not every row of the figures can be read now; send it again";
    (503, envelope("unavailable", text))
}

/// How often each server is asked in a row.
const TIMES: usize = 6;

/// Of both tenants, [`TIMES`] at once and again after 8 seconds.
async fn asked(servers: &[&Server]) -> Vec<[Found; 2]> {
    let query = "sum(sum_over_time(carbonql:emissions{basis=\"market\"}[30d]))";
    let path = path(query, Times::At(DECEMBER));
    let of_tenant = |server: &Server, tenant: &str| {
        let reply = get(server.port, tenant, &path);
        let body: Value = serde_json::from_str(&reply.body).expect("JSON");
        let kilograms = body["data"]["result"][0]["value"][1].as_str();
        let found = kilograms.map_or(reply.body.clone(), str::to_owned);
        (reply.status, found)
    };
    let mut found = Vec::new();
    for wait in [0, 8] {
        tokio::time::sleep(Duration::from_secs(wait)).await;
        for server in servers {
            for _ in 0..TIMES {
                found.push([TENANT, &more_of(TENANT)].map(|tenant| of_tenant(server, tenant)));
            }
        }
    }
    found
}

/// That many kilograms, and for the second tenant seven times as many.
fn all_of(kilograms: &str) -> [Found; 2] {
    [1, MORE].map(|factor| (200, times(kilograms, factor)))
}

async fn assert_all(ctx: &str, servers: &[&Server], kilograms: &str) {
    for found in asked(servers).await {
        assert_eq!(found, all_of(kilograms), "{ctx}");
    }
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_behind() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
        return;
    }
    let port_a: u16 = 31_368;
    let port_b: u16 = 31_369;
    let port_c: u16 = 31_370;
    let name = pulsus_testkit::test_db("pulsus_carbonql_query_cluster_it");
    let cluster = Cluster::with_carbon_tables(name).await;
    let (node_a, node_b, node_c) = (&cluster.node_a, &cluster.node_b, &cluster.node_c);
    let clients = [&node_a.client, &node_b.client];
    let forty_rows = |kilograms| Delivery {
        source_id: "g",
        provider: "gcp",
        account: "G",
        month: "2026-11".to_owned(),
        bases: LM,
        method_version: "17",
        rows: vec![row("x", &[both(kilograms)]); 40],
    };
    let mut store = Store::default();
    store.of(TENANT).source("g", "gcp", LM, 21, 1);
    store.publish(&forty_rows("1"));
    store.write(&clients, &cluster.database).await;
    copied(&cluster, ROWS, node_c).await;
    for node in cluster.nodes() {
        for table in ["carbon_manifests", "carbon_imports", PUBLICATIONS] {
            copied(&cluster, table, node).await;
        }
    }
    let spawned = [(port_a, node_a), (port_b, node_b), (port_c, node_c)]
        .map(|(port, node)| cluster.spawn_at(port, &node.address(), &[("PULSUS_MODE", "all")]));
    let servers = spawned.each_ref();
    assert_all("before", &servers, "40").await;

    // C without the corrected rows: no answer that lacks some.
    cluster.copying(ROWS, node_c, "STOP").await;
    store.publish(&forty_rows("2"));
    store.write(&clients, &cluster.database).await;
    for node in cluster.nodes() {
        copied(&cluster, PUBLICATIONS, node).await;
    }
    // C first: after 5 seconds the database itself reads from another server.
    let [from_a, from_b, from_c] = servers;
    let found = asked(&[from_c, from_a, from_b]).await;
    let whole = all_of("80");
    for found in found.iter().flatten() {
        assert!(
            whole.contains(found) || *found == not_readable(),
            "{found:?}"
        );
    }
    let at_once = found[..TIMES].as_flattened();
    assert!(at_once.contains(&not_readable()), "{at_once:?}");
    cluster.copying(ROWS, node_c, "START").await;
    copied(&cluster, ROWS, node_c).await;
    // A server's lag is measured each second.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_all("copied", &servers, "80").await;

    // A and C without a publication that B has.
    for node in [node_a, node_c] {
        cluster.copying(PUBLICATIONS, node, "STOP").await;
    }
    store.publish(&forty_rows("3"));
    store
        .write(&[&node_b.client, &node_a.client], &cluster.database)
        .await;
    copied(&cluster, ROWS, node_c).await;
    assert_all("one has the publication", &servers, "120").await;
    for node in [node_a, node_c] {
        cluster.copying(PUBLICATIONS, node, "START").await;
        copied(&cluster, PUBLICATIONS, node).await;
    }
    assert_all("all have it", &servers, "120").await;

    // The second shard away: nothing listens at its address.
    let (database, table) = (&cluster.database, format!("{ROWS}_dist"));
    for sql in [
        format!("DROP TABLE {database}.{table} SYNC"),
        format!(
            "CREATE TABLE {database}.{table} AS \
             remote('127.0.0.1:9000,127.0.0.1:1', '{database}', '{ROWS}')"
        ),
    ] {
        run(&node_a.client, &sql).await;
    }
    for found in asked(&servers[..1]).await {
        assert_eq!(found, [not_readable(), not_readable()]);
    }
}
