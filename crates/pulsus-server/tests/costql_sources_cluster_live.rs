//! Issue #1043: a bill source is registered once however its claimants, the
//! servers and a lost answer meet, on two shards of three servers **A**, **B**
//! and **C**, with a PulsusDB on each. The orders are those of the table in
//! `pulsus_catalogue::claim`: who is told what, and the one row that stands.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::sync::Barrier;
use std::time::{Duration, Instant};

use pulsus_catalogue::claim::{
    self as catalogue, CatalogueRow, CatalogueTables, ClaimError, Standing,
};
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, ConsistencyConfig};
use pulsus_costql::catalogue::{ManifestRow, SourceRow, list_sources, newest_manifest};
use pulsus_costql::source::{Manifest, Registration};
use pulsus_costql::{answer, answer::Registered};
use pulsus_schema::{CostRetention, RenderCtx};

use costql::{
    Reply, SOURCES, Server, call, manifest, manifest_path, run, send, source, stored, texts,
};
use lossy_proxy::{Fault, LossyProxy};

const CLUSTER: &str = "pulsus_test_cluster";
const TENANT: &str = "t1";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// One ClickHouse server: where it listens, and a client of it.
struct Node {
    config: ChConnConfig,
    client: ChClient,
}

/// A database with the cost tables on all three servers, dropped on the way
/// in and out.
struct Cluster {
    database: String,
    node_a: Node,
    node_b: Node,
    node_c: Node,
}

impl Node {
    fn address(&self) -> String {
        format!("{}:{}", self.config.server, self.config.http_port)
    }
}

async fn connect(config: ChConnConfig) -> ChClient {
    ChClient::new(config).await.expect("connect to a server")
}

async fn node(host: &str, default_host: &str, http_from: &str) -> Node {
    let http_at = std::env::var(http_from).unwrap_or_else(|_| "8123".to_owned());
    let config = ChConnConfig {
        server: std::env::var(host).unwrap_or_else(|_| default_host.to_owned()),
        http_port: http_at.parse().expect("a port"),
        database: "default".to_owned(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(120),
        ..ChConnConfig::default()
    };
    Node {
        client: connect(config.clone()).await,
        config,
    }
}

impl Cluster {
    async fn fresh(database: String) -> Self {
        let cluster = Cluster {
            node_a: node(
                "PULSUS_TEST_CH_SHARD1_HOST",
                "172.28.0.11",
                "PULSUS_TEST_CH_SHARD1_HTTP_PORT",
            )
            .await,
            node_b: node(
                "PULSUS_TEST_CH_SHARD2_HOST",
                "172.28.0.12",
                "PULSUS_TEST_CH_SHARD2_HTTP_PORT",
            )
            .await,
            node_c: node(
                "PULSUS_TEST_CH_SHARD1B_HOST",
                "172.28.0.13",
                "PULSUS_TEST_CH_SHARD1B_HTTP_PORT",
            )
            .await,
            database,
        };
        run(&cluster.node_a.client, &cluster.drop_sql()).await;
        let params = RenderCtx {
            cluster: Some(CLUSTER.to_owned()),
            dist_suffix: "_dist".to_owned(),
            cost: Some(CostRetention {
                months: 24,
                revision_days: 90,
            }),
            ..RenderCtx::for_tests(&cluster.database, 7)
        };
        let clients = cluster.nodes().map(|node| &node.client);
        pulsus_schema_testkit::run_init_on_nodes(&clients, &params)
            .await
            .expect("build the schema on every server");
        cluster
    }

    fn drop_sql(&self) -> String {
        let database = &self.database;
        format!("DROP DATABASE IF EXISTS {database} ON CLUSTER '{CLUSTER}' SYNC")
    }

    fn nodes(&self) -> [&Node; 3] {
        [&self.node_a, &self.node_b, &self.node_c]
    }

    /// A PulsusDB on `port` whose ClickHouse is at `address`, `host:port`.
    fn spawn_at(&self, port: u16, address: &str, env: &[(&str, &str)]) -> Server {
        let of_cluster = [
            ("PULSUS_MODE", "writer"),
            ("PULSUS_CLUSTER", CLUSTER),
            ("CLICKHOUSE_SERVERS", address),
            ("CLICKHOUSE_DB", self.database.as_str()),
        ];
        Server::spawn(port, &[of_cluster.as_slice(), env].concat())
    }

    fn spawn(&self, port: u16, node: &Node) -> Server {
        self.spawn_at(port, &node.address(), &[])
    }

    /// The bodies each server holds for `source_id`.
    async fn held(&self, source_id: &str) -> [Vec<String>; 3] {
        [
            stored(&self.node_a.client, &self.database, TENANT, source_id).await,
            stored(&self.node_b.client, &self.database, TENANT, source_id).await,
            stored(&self.node_c.client, &self.database, TENANT, source_id).await,
        ]
    }

    /// One row under `source_id` on every server, and `body` its content.
    async fn assert_stands(&self, source_id: &str, body: &str) {
        let one = || vec![body.to_owned()];
        assert_eq!(
            self.held(source_id).await,
            [one(), one(), one()],
            "{source_id}"
        );
    }

    /// The contents each server holds for version `version` of a manifest.
    async fn held_manifests(&self, version: u64) -> [Vec<String>; 3] {
        let sql = format!(
            "SELECT content AS s FROM {}.cost_manifests WHERE mapping_version = {version}",
            self.database
        );
        [
            texts(&self.node_a.client, &sql).await,
            texts(&self.node_b.client, &sql).await,
            texts(&self.node_c.client, &sql).await,
        ]
    }

    /// Waits until every server holds `body`, and only that, as `version`.
    async fn wait_copied(&self, version: u64, body: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let held = self.held_manifests(version).await;
            if held.iter().all(|rows| *rows == [body]) {
                return;
            }
            assert!(Instant::now() < deadline, "manifest {version}: {held:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Stops or starts `node` copying what the other servers store in `table`.
    async fn copying(&self, table: &str, node: &Node, verb: &str) {
        let sql = format!("SYSTEM {verb} FETCHES {}.{table}", self.database);
        run(&node.client, &sql).await;
    }

    /// A client of the database on `node` that asks for `insert_quorum`, as
    /// a PulsusDB set to it does.
    async fn client_of(&self, node: &Node, insert_quorum: u64) -> ChClient {
        connect(ChConnConfig {
            database: self.database.clone(),
            consistency: ConsistencyConfig {
                insert_quorum,
                ..ConsistencyConfig::default()
            },
            ..node.config.clone()
        })
        .await
    }

    /// The tables, their servers those of `cluster`.
    fn tables(&self, cluster: &str, insert_quorum: u64) -> CatalogueTables {
        CatalogueTables {
            database: self.database.clone(),
            cluster: Some(cluster.to_owned()),
            insert_quorum,
            log_comment: None,
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let (sql, config) = (self.drop_sql(), self.node_a.config.clone());
        on_own_runtime(async move { run(&connect(config).await, &sql).await });
    }
}

/// Runs `work` to its end from a `Drop`, which cannot wait for it otherwise.
fn on_own_runtime(work: impl Future<Output = ()> + Send + 'static) {
    let ended = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
            .block_on(work);
    })
    .join();
    if ended.is_err() {
        eprintln!("a database of this suite was not dropped");
    }
}

/// Some of the three servers under a cluster name of their own: a replicated
/// database's servers are a cluster of that database's name. It stands for
/// the others being out of reach, which a test may not bring about.
struct Reachable<'a> {
    name: String,
    nodes: Vec<&'a Node>,
}

impl<'a> Reachable<'a> {
    async fn fresh(name: String, nodes: &[&'a Node]) -> Self {
        for (i, node) in nodes.iter().enumerate() {
            run(
                &node.client,
                &format!("DROP DATABASE IF EXISTS {name} SYNC"),
            )
            .await;
            let create = format!(
                "CREATE DATABASE {name} ENGINE = Replicated('/clickhouse/databases/{name}', '1', '{i}')"
            );
            run(&node.client, &create).await;
        }
        for node in nodes {
            let sql = format!(
                "SELECT toString(count()) AS s FROM system.clusters WHERE cluster = '{name}'"
            );
            let deadline = Instant::now() + Duration::from_secs(10);
            while texts(&node.client, &sql).await != [nodes.len().to_string()] {
                assert!(Instant::now() < deadline, "{name} is not their cluster");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        Reachable {
            name,
            nodes: nodes.to_vec(),
        }
    }
}

impl Drop for Reachable<'_> {
    fn drop(&mut self) {
        let sql = format!("DROP DATABASE IF EXISTS {} SYNC", self.name);
        let configs: Vec<_> = self.nodes.iter().map(|node| node.config.clone()).collect();
        on_own_runtime(async move {
            for config in configs {
                run(&connect(config).await, &sql).await;
            }
        });
    }
}

/// A registration as the routes store it.
fn row(source_id: &str, within_hours: u32) -> SourceRow {
    let content = source(source_id, within_hours);
    SourceRow {
        tenant_id: TENANT.to_owned(),
        source_id: source_id.to_owned(),
        sha256: Registration::parse(content.as_bytes())
            .expect("a registration")
            .sha256,
        content,
        registered_at: 1_794_819_600_000,
        claim_id: catalogue::new_claim_id().expect("random bits"),
    }
}

/// Version `version` of `source_id`'s manifest, as the route stores it.
fn manifest_row(source_id: &str, version: u64, content: &str) -> ManifestRow {
    ManifestRow {
        tenant_id: TENANT.to_owned(),
        source_id: source_id.to_owned(),
        mapping_version: version,
        sha256: Manifest::parse(content.as_bytes())
            .expect("a manifest")
            .sha256,
        content: content.to_owned(),
        registered_at: 1_794_819_600_000,
        claim_id: catalogue::new_claim_id().expect("random bits"),
    }
}

/// T13: orders 1a, 1b and 2.
#[tokio::test(flavor = "multi_thread")]
async fn orders_of_two_claimants() {
    skip_unless_live!();
    let port_a = 31_043;
    let port_b = 31_044;
    let port_c = 31_045;
    let cluster = Cluster::fresh(pulsus_testkit::test_db(
        "pulsus_costql_cluster_it_claimants",
    ))
    .await;
    let servers = [
        cluster.spawn(port_a, &cluster.node_a),
        cluster.spawn(port_b, &cluster.node_b),
        cluster.spawn(port_c, &cluster.node_c),
    ];
    let [on_a, on_b, on_c] = &servers;

    let first = source("one-after-another", 24);
    assert_eq!(on_a.register(TENANT, &first).status, 201);
    assert_eq!(on_b.register(TENANT, &first).status, 200);
    let other = source("one-after-another", 48);
    assert_eq!(on_c.register(TENANT, &other).status, 409);
    cluster.assert_stands("one-after-another", &first).await;

    // Order 2: 50 sources, six claimants of each at the same moment, two on
    // each server.
    for (kind, hours, told) in [
        ("other", [1, 2, 3, 4, 5, 6], [201, 409, 409, 409, 409, 409]),
        ("same", [1; 6], [200, 200, 200, 200, 200, 201]),
    ] {
        for i in 0..50 {
            let source_id = format!("{kind}-{i}");
            let bodies = hours.map(|within_hours| source(&source_id, within_hours));
            let together = Barrier::new(bodies.len());
            let statuses = std::thread::scope(|scope| {
                let claimants: Vec<_> = bodies
                    .iter()
                    .zip(servers.iter().cycle())
                    .map(|(body, server)| {
                        let together = &together;
                        scope.spawn(move || {
                            together.wait();
                            server.register(TENANT, body).status
                        })
                    })
                    .collect();
                claimants
                    .into_iter()
                    .map(|claimant| claimant.join().expect("a claimant"))
                    .collect::<Vec<u16>>()
            });
            let won = statuses.iter().position(|status| *status == 201);
            let won = won.unwrap_or_else(|| panic!("{source_id}: {statuses:?}"));
            let mut sorted = statuses.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, told, "{source_id}");
            cluster.assert_stands(&source_id, &bodies[won]).await;
        }
    }
    let count = format!(
        "SELECT toString(count()) AS s FROM {}.cost_sources WHERE source_id != 'one-after-another'",
        cluster.database
    );
    for node in cluster.nodes() {
        assert_eq!(texts(&node.client, &count).await, ["100"]);
    }
}

/// T14: orders 3a, 4, 5 and 6. X stands behind the proxy, Y does not.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_answer() {
    skip_unless_live!();
    let port_x = 31_046;
    let port_y = 31_047;
    let port_gone = 31_048;
    let cluster = Cluster::fresh(pulsus_testkit::test_db(
        "pulsus_costql_cluster_it_lost_answer",
    ))
    .await;
    let proxy = LossyProxy::before(cluster.node_a.address());
    let proxied = proxy.address.to_string();
    let server_x = cluster.spawn_at(port_x, &proxied, &[]);
    let server_y = cluster.spawn(port_y, &cluster.node_b);

    // What X is told, then what is done, then what X's repeat is told. `same`
    // and `other` are what Y sends.
    struct Order {
        source_id: &'static str,
        fault: Fault,
        /// Y registers this while X still waits, and is told 201.
        during: Option<u32>,
        first: u16,
        /// Y registers this after X was told, and is told 201.
        after: Option<u32>,
        /// The held insert goes before (`Some(true)`) or after X's repeat.
        released_before: Option<bool>,
        repeat: u16,
        /// The `within_hours` of the row that stands.
        stands: u32,
    }
    const SAME: u32 = 24;
    const OTHER: u32 = 48;
    let order = |source_id, fault, first, repeat| Order {
        source_id,
        fault,
        during: None,
        first,
        after: None,
        released_before: None,
        repeat,
        stands: SAME,
    };
    let orders = [
        order("order-3a", Fault::LoseAnswer, 201, 200),
        order("order-5a", Fault::LoseInsert, 503, 201),
        Order {
            during: Some(SAME),
            ..order("order-5b", Fault::LoseInsert, 200, 200)
        },
        Order {
            during: Some(OTHER),
            stands: OTHER,
            ..order("order-5c", Fault::LoseInsert, 409, 409)
        },
        Order {
            after: Some(SAME),
            ..order("order-5d", Fault::LoseInsert, 503, 200)
        },
        Order {
            after: Some(OTHER),
            stands: OTHER,
            ..order("order-5e", Fault::LoseInsert, 503, 409)
        },
        Order {
            released_before: Some(true),
            ..order("order-6a", Fault::HoldBack, 503, 200)
        },
        Order {
            released_before: Some(false),
            ..order("order-6b", Fault::HoldBack, 503, 201)
        },
        Order {
            after: Some(SAME),
            released_before: Some(true),
            ..order("order-6c", Fault::HoldBack, 503, 200)
        },
        Order {
            after: Some(OTHER),
            released_before: Some(true),
            stands: OTHER,
            ..order("order-6d", Fault::HoldBack, 503, 409)
        },
    ];
    let as_y = |source_id: &str, within_hours: u32| {
        let reply = server_y.register(TENANT, &source(source_id, within_hours));
        assert_eq!(reply.status, 201, "{source_id}, Y: {}", reply.body);
    };
    std::thread::scope(|scope| {
        for order in &orders {
            let (proxy, server_x, as_y) = (&proxy, &server_x, &as_y);
            // X's pool closes its one server to new inserts for a moment
            // after each lost connection, so the next order starts after it.
            let lost: fn(&LossyProxy, &str) = match order.fault {
                Fault::LoseAnswer => LossyProxy::wait_answered,
                Fault::LoseInsert | Fault::HoldBack => LossyProxy::wait_arrived,
            };
            scope.spawn(move || {
                let source_id = order.source_id;
                let body = source(source_id, SAME);
                proxy.lay(source_id, order.fault);
                let told = std::thread::scope(|waiting| {
                    let first = waiting.spawn(|| server_x.register(TENANT, &body));
                    if let Some(within_hours) = order.during {
                        proxy.wait_arrived(source_id);
                        as_y(source_id, within_hours);
                    }
                    first.join().expect("X's request")
                });
                assert_eq!(told.status, order.first, "{source_id}, X: {}", told.body);
                if let Some(within_hours) = order.after {
                    as_y(source_id, within_hours);
                }
                if order.released_before == Some(true) {
                    proxy.release(source_id);
                }
                let repeat = server_x.register(TENANT, &body);
                assert_eq!(
                    repeat.status, order.repeat,
                    "{source_id}, X's repeat: {}",
                    repeat.body
                );
                if order.released_before == Some(false) {
                    proxy.release(source_id);
                }
            });
            lost(proxy, order.source_id);
            std::thread::sleep(Duration::from_millis(100));
        }
    });
    for order in &orders {
        let body = source(order.source_id, order.stands);
        cluster.assert_stands(order.source_id, &body).await;
    }

    // Order 4: X's caller hangs up and its PulsusDB is stopped, with the
    // insert stored (4a) or lost (4b).
    for (source_id, fault, told) in [
        ("order-4a", Fault::LoseAnswer, 200),
        ("order-4b", Fault::LoseInsert, 201),
    ] {
        let gone = cluster.spawn_at(port_gone, &proxied, &[]);
        let body = source(source_id, SAME);
        proxy.lay(source_id, fault);
        let caller = send(
            port_gone,
            "POST",
            SOURCES,
            &[("x-scope-orgid", TENANT)],
            &body,
        );
        proxy.wait_arrived(source_id);
        drop((caller, gone));
        if fault == Fault::LoseAnswer {
            proxy.wait_answered(source_id);
        }
        let repeat = server_y.register(TENANT, &body);
        assert_eq!(repeat.status, told, "{source_id}: {}", repeat.body);
        let other = server_y.register(TENANT, &source(source_id, OTHER));
        assert_eq!(other.status, 409, "{source_id}: {}", other.body);
        cluster.assert_stands(source_id, &body).await;
    }
}

/// T15: orders 3b, 7 and 8, "copying stopped" in place of a server lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_lost_before_it_copied() {
    skip_unless_live!();
    let port_a = 31_049;
    let port_b = 31_050;
    let port_c = 31_051;
    let port_four = 31_052;
    let port_three = 31_053;
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_cluster_it_lost")).await;
    let (node_a, node_b, node_c) = (&cluster.node_a, &cluster.node_b, &cluster.node_c);
    let on_a = cluster.spawn(port_a, node_a);
    let on_b = cluster.spawn(port_b, node_b);
    let on_c = cluster.spawn(port_c, node_c);
    let told = |server: &Server, body: &str, status: u16, ctx: &str| {
        let reply = server.register(TENANT, body);
        assert_eq!(reply.status, status, "{ctx}: {}", reply.body);
    };

    // Orders 7a and 3b: A stores the row and nobody copies it.
    let first = source("order-7", 24);
    let other = source("order-7", 48);
    for node in [node_b, node_c] {
        cluster.copying(SourceRow::TABLE, node, "STOP").await;
    }
    told(&on_a, &first, 503, "7a, X");
    told(&on_a, &first, 503, "7a, X's repeat");
    told(&on_b, &other, 503, "7a, Y");
    // A out of reach.
    let without_a = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_cluster_it_without_a"),
        &[node_b, node_c],
    )
    .await;
    let claimed = catalogue::claim(
        &cluster.client_of(node_b, 0).await,
        &cluster.tables(&without_a.name, 0),
        row("order-7", 48),
    )
    .await;
    assert!(
        matches!(claimed, Err(ClaimError::NotOnEveryServer)),
        "7a, A out of reach: {claimed:?}"
    );
    assert_eq!(
        cluster.held("order-7").await,
        [vec![first.clone()], vec![], vec![]]
    );
    // Order 7b.
    for node in [node_b, node_c] {
        cluster.copying(SourceRow::TABLE, node, "START").await;
    }
    told(&on_b, &first, 200, "7b, same");
    told(&on_c, &other, 409, "7b, other");
    cluster.assert_stands("order-7", &first).await;

    // Orders 8b and 8c: a quorum of 4 that three servers cannot meet.
    let quorum = |port, insert_quorum| {
        let env = [("CLICKHOUSE_INSERT_QUORUM", insert_quorum)];
        cluster.spawn_at(port, &node_a.address(), &env)
    };
    let (of_four, of_three) = (quorum(port_four, "4"), quorum(port_three, "3"));
    let body = source("order-8b", 24);
    told(&of_four, &body, 503, "8b");
    told(&of_four, &body, 503, "8b, the repeat");
    assert_eq!(
        cluster.held("order-8b").await,
        [const { Vec::<String>::new() }; 3]
    );
    told(&of_three, &body, 201, "8b, enough servers");
    told(&of_four, &body, 503, "8c");
    cluster.assert_stands("order-8b", &body).await;

    // Order 8e: C goes away, and A and B are too few for the quorum of 3.
    cluster.copying(SourceRow::TABLE, node_c, "STOP").await;
    let without_c = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_cluster_it_without_c"),
        &[node_a, node_b],
    )
    .await;
    let claimed = row("order-8e", 24);
    let two_of_three = cluster.tables(&without_c.name, 3);
    for (attempt, sent) in [
        ("8e", claimed.clone()),
        ("8e, the repeat", row("order-8e", 24)),
    ] {
        let stands =
            catalogue::claim(&cluster.client_of(node_a, 3).await, &two_of_three, sent).await;
        assert!(
            matches!(stands, Err(ClaimError::NotOnEveryServer)),
            "{attempt}: {stands:?}"
        );
    }
    let held = || vec![claimed.content.clone()];
    assert_eq!(cluster.held("order-8e").await, [held(), held(), vec![]]);
    let free = row("order-8a", 24);
    let no_quorum = cluster.tables(&without_c.name, 0);
    let stands = catalogue::claim(
        &cluster.client_of(node_a, 0).await,
        &no_quorum,
        free.clone(),
    )
    .await;
    assert_eq!(stands.expect("8a"), Standing::Ours(free));

    // Orders 8d and 8f, C still not copying.
    let of_8d = source("order-8d", 24);
    told(&of_three, &of_8d, 503, "8d");
    told(&of_three, &of_8d, 503, "8f, the repeat");
    cluster.copying(SourceRow::TABLE, node_c, "START").await;
    told(&of_three, &of_8d, 200, "8f, copied");
    told(&of_three, &source("order-8d", 48), 409, "8f, other");
    cluster.assert_stands("order-8d", &of_8d).await;

    // Order 8e, C back.
    let all_three = cluster.tables(CLUSTER, 3);
    let stands = catalogue::claim(
        &cluster.client_of(node_a, 3).await,
        &all_three,
        row("order-8e", 24),
    )
    .await;
    assert_eq!(stands.expect("8e, C back"), Standing::Theirs(claimed));
}

/// Order 8g, which docs/configuration.md's Consistency declares: without a
/// write quorum A alone stores a manifest, then A goes away and B is back
/// without it. B answers from the older state, and stores nothing wrong.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_back_before_it_copied() {
    skip_unless_live!();
    let port = 31_054;
    let source_id = "order-8g";
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_cluster_it_back")).await;
    let (node_a, node_b, node_c) = (&cluster.node_a, &cluster.node_b, &cluster.node_c);
    let server = cluster.spawn(port, node_a);
    let put = |version: u64, body: &str| -> Reply {
        let path = manifest_path(source_id, version);
        call(port, "PUT", &path, &[("x-scope-orgid", TENANT)], body)
    };
    let first = manifest(1, "");
    let second = manifest(2, "");
    let third = manifest(3, "");
    let other_second = manifest(2, r#""export_time_us""#);

    let registered = server.register(TENANT, &source(source_id, 24));
    assert_eq!(registered.status, 201, "{}", registered.body);
    let put_first = put(1, &first);
    assert_eq!(put_first.status, 201, "{}", put_first.body);
    cluster.wait_copied(1, &first).await;
    for node in [node_b, node_c] {
        cluster.copying(ManifestRow::TABLE, node, "STOP").await;
    }

    let only_a = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_cluster_it_only_a"),
        &[node_a],
    )
    .await;
    let only_b = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_cluster_it_only_b"),
        &[node_b],
    )
    .await;

    // A alone acknowledges manifest 2.
    let sent = manifest_row(source_id, 2, &second);
    let on_a = catalogue::claim(
        &cluster.client_of(node_a, 0).await,
        &cluster.tables(&only_a.name, 0),
        sent.clone(),
    )
    .await;
    assert_eq!(on_a.expect("manifest 2 on A"), Standing::Ours(sent));

    // B alone knows of manifest 1 only.
    let client_b = cluster.client_of(node_b, 0).await;
    let tables_b = cluster.tables(&only_b.name, 0);
    let listed = list_sources(&client_b, &tables_b, TENANT)
        .await
        .expect("the list from B");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].mapping_versions, [1]);
    assert_eq!(listed[0].newest_manifest, first);
    let again = manifest_row(source_id, 1, &first);
    let newest = newest_manifest(&client_b, &tables_b, TENANT, source_id)
        .await
        .expect("the newest from B");
    assert!(answer::may_register_manifest(&again, &newest).is_ok());
    let standing = catalogue::claim(&client_b, &tables_b, again.clone())
        .await
        .expect("manifest 1 on B");
    assert!(
        matches!(&standing, Standing::Theirs(row) if row.content == first),
        "{standing:?}"
    );
    assert!(matches!(
        answer::register_manifest(&again, &standing),
        Ok(Registered::Again)
    ));

    // B cannot give manifest 2 a second row.
    let refused = catalogue::claim(
        &client_b,
        &tables_b,
        manifest_row(source_id, 2, &other_second),
    )
    .await;
    assert!(
        matches!(refused, Err(ClaimError::NotOnEveryServer)),
        "manifest 2 on B: {refused:?}"
    );
    assert_eq!(
        cluster.held_manifests(2).await,
        [vec![second.clone()], vec![], vec![]]
    );

    // With a quorum of 2, A alone acknowledges nothing.
    let unmet = catalogue::claim(
        &cluster.client_of(node_a, 2).await,
        &cluster.tables(&only_a.name, 2),
        manifest_row(source_id, 3, &third),
    )
    .await;
    assert!(unmet.is_err(), "manifest 3 on A: {unmet:?}");

    // A is back, and the others copy.
    for node in [node_b, node_c] {
        cluster.copying(ManifestRow::TABLE, node, "START").await;
    }
    cluster.wait_copied(2, &second).await;
    cluster.wait_copied(3, &third).await;
    let list = call(port, "GET", SOURCES, &[("x-scope-orgid", TENANT)], "");
    assert!(
        list.body.contains(r#""mapping_versions":[1,2,3]"#),
        "{}",
        list.body
    );
    for (version, body) in [(1, &first), (2, &second), (2, &other_second)] {
        let below = put(version, body);
        assert_eq!(below.status, 409, "manifest {version}: {}", below.body);
        assert!(
            below.body.contains("VERSION_CONFLICT"),
            "manifest {version}: {}",
            below.body
        );
    }
    cluster.wait_copied(2, &second).await;
}
