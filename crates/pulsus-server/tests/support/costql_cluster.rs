//! Two shards of three servers **A**, **B** and **C** for the cost routes'
//! cluster suites (issue #1043): A and C are the first shard, B the second.

#![allow(dead_code)]

use std::process::Stdio;
use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, ConsistencyConfig};
use pulsus_schema::{DeliveryRetention, RenderCtx};

use super::costql::{Reply, Server, run, stored, texts};

pub const CLUSTER: &str = "pulsus_test_cluster";
pub const TENANT: &str = "t1";

/// The fixtures are deliveries of fixed months.
const OF_FIXED_MONTHS: DeliveryRetention = DeliveryRetention {
    months: 1200,
    revision_days: 90,
};

/// One ClickHouse server: where it listens, and a client of it.
pub struct Node {
    pub config: ChConnConfig,
    pub client: ChClient,
}

/// A database with the cost tables on all three servers, dropped on the way
/// in and out.
pub struct Cluster {
    pub database: String,
    dist_suffix: &'static str,
    pub node_a: Node,
    pub node_b: Node,
    pub node_c: Node,
}

impl Node {
    pub fn address(&self) -> String {
        format!("{}:{}", self.config.server, self.config.http_port)
    }
}

pub async fn connect(config: ChConnConfig) -> ChClient {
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
    /// With the wrappers named as `_dist`.
    pub async fn fresh(database: String) -> Self {
        Self::with_suffix(database, "_dist").await
    }

    pub async fn with_suffix(database: String, dist_suffix: &'static str) -> Self {
        Self::built(database, dist_suffix, None).await
    }

    /// With the carbon tables as well (issue #1146).
    pub async fn with_carbon_tables(database: String) -> Self {
        Self::built(database, "_dist", Some(OF_FIXED_MONTHS)).await
    }

    async fn built(
        database: String,
        dist_suffix: &'static str,
        carbon: Option<DeliveryRetention>,
    ) -> Self {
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
            dist_suffix,
        };
        run(&cluster.node_a.client, &cluster.drop_sql()).await;
        let params = RenderCtx {
            cluster: Some(CLUSTER.to_owned()),
            dist_suffix: dist_suffix.to_owned(),
            cost: Some(OF_FIXED_MONTHS),
            carbon,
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

    pub fn nodes(&self) -> [&Node; 3] {
        [&self.node_a, &self.node_b, &self.node_c]
    }

    /// A PulsusDB on `port` whose ClickHouse is at `address`, `host:port`.
    pub fn spawn_at(&self, port: u16, address: &str, env: &[(&str, &str)]) -> Server {
        self.spawn_logging_to(port, address, env, Stdio::inherit())
    }

    /// The same, its log lines written to `log`.
    pub fn spawn_logging_to(
        &self,
        port: u16,
        address: &str,
        env: &[(&str, &str)],
        log: Stdio,
    ) -> Server {
        let of_cluster = [
            ("PULSUS_MODE", "writer"),
            ("PULSUS_CLUSTER", CLUSTER),
            ("CLICKHOUSE_SERVERS", address),
            ("CLICKHOUSE_DB", self.database.as_str()),
            ("PULSUS_DIST_SUFFIX", self.dist_suffix),
        ];
        Server::spawn_logging_to(port, &[of_cluster.as_slice(), env].concat(), log)
    }

    pub fn spawn(&self, port: u16, node: &Node) -> Server {
        self.spawn_at(port, &node.address(), &[])
    }

    /// The bodies each server holds for `source_id`.
    pub async fn held(&self, source_id: &str) -> [Vec<String>; 3] {
        [
            stored(&self.node_a.client, &self.database, TENANT, source_id).await,
            stored(&self.node_b.client, &self.database, TENANT, source_id).await,
            stored(&self.node_c.client, &self.database, TENANT, source_id).await,
        ]
    }

    /// One row under `source_id` on every server, and `body` its content.
    pub async fn assert_stands(&self, source_id: &str, body: &str) {
        let one = || vec![body.to_owned()];
        assert_eq!(
            self.held(source_id).await,
            [one(), one(), one()],
            "{source_id}"
        );
    }

    /// Stops or starts `node` copying what the other servers store in `table`.
    pub async fn copying(&self, table: &str, node: &Node, verb: &str) {
        let sql = format!("SYSTEM {verb} FETCHES {}.{table}", self.database);
        run(&node.client, &sql).await;
    }

    /// A client of the database on `node` that asks for `insert_quorum`, as
    /// a PulsusDB set to it does.
    pub async fn client_of(&self, node: &Node, insert_quorum: u64) -> ChClient {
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
    pub fn tables(&self, cluster: &str, insert_quorum: u64) -> CatalogueTables {
        CatalogueTables {
            database: self.database.clone(),
            language: "cost",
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

/// Waits until `node` has copied every row of `table` that it knows of.
pub async fn copied(cluster: &Cluster, table: &str, node: &Node) {
    let sql = format!("SYSTEM SYNC REPLICA {}.{table}", cluster.database);
    run(&node.client, &sql).await;
}

/// The answers of `requests`, sent side by side.
pub fn all_of<const REQUESTS: usize>(
    requests: [&(dyn Fn() -> Reply + Sync); REQUESTS],
) -> [Reply; REQUESTS] {
    std::thread::scope(|scope| {
        requests
            .map(|request| scope.spawn(request))
            .map(|waits| waits.join().expect("a request"))
    })
}

/// Of each of them: 503, and no word of what only some servers know.
pub fn assert_unknown<const REQUESTS: usize>(
    ctx: &str,
    requests: [&(dyn Fn() -> Reply + Sync); REQUESTS],
) {
    for (i, reply) in all_of(requests).into_iter().enumerate() {
        assert_eq!(reply.status, 503, "{ctx}, {i}: {}", reply.body);
        assert!(
            !reply.body.contains("expired"),
            "{ctx}, {i}: {}",
            reply.body
        );
        assert!(reply.body.ends_with(r#"send it again"}"#), "{}", reply.body);
    }
}

/// How many rows `table` has under `import`, on each server.
pub async fn rows_on_each(
    cluster: &Cluster,
    table: &str,
    tenant: &str,
    import: &str,
) -> [String; 3] {
    let (identity, _) = import.split_once('-').expect("an import's ID");
    let sql = format!(
        "SELECT toString(count()) AS s FROM {}.{table} \
         WHERE tenant_id = '{tenant}' AND identity = '{identity}'",
        cluster.database
    );
    [
        texts(&cluster.node_a.client, &sql).await.concat(),
        texts(&cluster.node_b.client, &sql).await.concat(),
        texts(&cluster.node_c.client, &sql).await.concat(),
    ]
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
pub struct Reachable<'a> {
    pub name: String,
    nodes: Vec<&'a Node>,
}

impl<'a> Reachable<'a> {
    pub async fn fresh(name: String, nodes: &[&'a Node]) -> Self {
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
