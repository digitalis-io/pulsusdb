//! Issue #1043: a bill is published on two shards of three servers **A**,
//! **B** and **C**, one of which lacks its lines or its publication.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use pulsus_clickhouse::ChClient;
use serde_json::json;

use costql::{Server, agent_manifest, run, texts, with};
use costql_bills::{
    Bill, Books, IN_NOVEMBER, Reports, epochs_of, now_ms, pounds, put_step,
    reports_read_their_own_bills, state_of, steps_of,
};
use costql_cluster::{CLUSTER, Cluster, TENANT, all_of, assert_unknown, copied};
use lossy_proxy::{Fault, LossyProxy};

const LINES: &str = "focus_rows_CostAndUsage";
const PUBLICATIONS: &str = "cost_publications";
/// The list's second read.
const NEWEST_IMPORTS: &str = "read cost_import_steps";
const MINUTE_MS: i64 = 60_000;

/// What a report that leaves out servers that lag is sent with.
const NO_LAGGING_SERVER: &str = "SETTINGS max_replica_delay_for_distributed_queries = 5, \
                                 fallback_to_stale_replicas_for_distributed_queries = 0";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// A client of the suite's database on each server.
async fn clients(cluster: &Cluster) -> Vec<ChClient> {
    let mut clients = Vec::new();
    for node in cluster.nodes() {
        clients.push(cluster.client_of(node, 0).await);
    }
    clients
}

/// The reports as each of these servers answers them.
fn reports<'a>(
    cluster: &Cluster,
    clients: &'a [ChClient],
    settings: &'static str,
) -> Vec<Reports<'a>> {
    let of_client = |client| Reports {
        client,
        tables: cluster.tables(CLUSTER, 0),
        lines: "focus_rows_CostAndUsage_dist",
        settings,
    };
    clients.iter().map(of_client).collect()
}

/// A PulsusDB on A, whose requests the proxy may hold back, and one on B,
/// whose log is kept.
struct Setting<'a> {
    cluster: &'a Cluster,
    clients: &'a [ChClient],
    on_a: Server,
    proxy_a: LossyProxy,
    on_b: Server,
    log_of_b: PathBuf,
}

impl Setting<'_> {
    /// Every server's total of November.
    async fn assert_total(&self, tenant: &str, total: &str, ctx: &str) {
        for (i, reports) in reports(self.cluster, self.clients, "").iter().enumerate() {
            let billed = reports.billed(tenant, IN_NOVEMBER).await;
            assert_eq!(billed, total, "{ctx}, {i}");
        }
    }

    /// Twelve lines of GBP `pounds`, each in a part of its own: on a shard
    /// by itself, so that each shard has some. They are stored on A and B.
    fn send_twelve(&self, amount: &str, delivery_id: &str) -> (Bill, String) {
        let bill = Bill::of_parts(vec![pounds(&[amount]).to_parquet(); 12], 1);
        let body = bill.delivery(delivery_id, &[1]);
        let body = with(&body, json!({"scope": [delivery_id]}));
        let import = bill.send(&self.on_a, TENANT, &body);
        (bill, import)
    }
}

/// T11.
#[tokio::test(flavor = "multi_thread")]
async fn every_server_has_the_lines() {
    skip_unless_live!();
    let port_a = 31_094;
    let port_b = 31_095;
    let database = pulsus_testkit::test_db("pulsus_costql_publish_cluster_it");
    let cluster = Cluster::fresh(database).await;
    let clients = clients(&cluster).await;
    let proxy_a = LossyProxy::before(cluster.node_a.address());
    let log_of_b = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("costql-publish-cluster-{}.log", std::process::id()));
    let log = std::fs::File::create(&log_of_b).expect("the log");
    let address_b = cluster.node_b.address();
    let setting = Setting {
        on_a: cluster.spawn_at(port_a, &proxy_a.address.to_string(), &[]),
        proxy_a,
        on_b: cluster.spawn_logging_to(port_b, &address_b, &[], log.into()),
        log_of_b,
        cluster: &cluster,
        clients: &clients,
    };
    for tenant in [TENANT, "t2", "t3"] {
        setting
            .on_a
            .with_sequence(tenant, "gcp-main", r#""revision""#);
    }
    let of_t2 = Bill::of_pounds(&["7"]);
    of_t2.publish(&setting.on_a, "t2", &of_t2.delivery("first", &[1]));

    lines_that_one_server_lacks(&setting).await;
    lines_that_stay_away(&setting).await;
    a_create_within_the_list(&setting);
    a_publication_that_one_server_lacks(&setting).await;
    a_publication_that_is_lost(&setting).await;
    setting.assert_total("t2", "GBP 7 1", "t2").await;
    std::fs::remove_file(&setting.log_of_b).expect("the log is removed");
}

/// E9.
async fn lines_that_one_server_lacks(setting: &Setting<'_>) {
    let cluster = setting.cluster;
    cluster.copying(LINES, &cluster.node_c, "STOP").await;
    let (bill, import) = setting.send_twelve("1", "lacking");
    assert_eq!(setting.on_a.commit(TENANT, &import).status, 202);
    setting.on_a.checked(TENANT, &import);
    let validated = bill.shown(&import, "validated", None, "null");
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(setting.on_a.import(TENANT, &import).body, validated);
        setting.assert_total(TENANT, "", "E9").await;
    }
    cluster.copying(LINES, &cluster.node_c, "START").await;
    copied(cluster, LINES, &cluster.node_c).await;
    let ended = setting.on_a.ended(TENANT, &import);
    assert_eq!(ended.body, bill.shown(&import, "published", None, "[1]"));
    setting.assert_total(TENANT, "GBP 12 12", "E9").await;
}

/// E10 and E11.
async fn lines_that_stay_away(setting: &Setting<'_>) {
    let port_later = 31_096;
    let (cluster, client_a) = (setting.cluster, &setting.clients[0]);
    let tables = cluster.tables(CLUSTER, 0);
    cluster.copying(LINES, &cluster.node_c, "STOP").await;
    let (bill, late) = setting.send_twelve("2", "eleven-minutes");
    let (_, early) = setting.send_twelve("2", "nine-minutes");
    for (import, minutes) in [(&late, 11), (&early, 9)] {
        let checked_at = now_ms() - minutes * MINUTE_MS;
        for step in [(1, "committed"), (2, "validated")] {
            put_step(client_a, &tables, import, step, checked_at).await;
        }
    }
    let later = cluster.spawn(port_later, &cluster.node_b);
    let validated = bill.shown(&late, "validated", None, "null");
    assert_eq!(later.import(TENANT, &late).body, validated);
    let still = bill.shown(&early, "validated", None, "null");
    assert_eq!(later.import(TENANT, &early).body, still);
    let failed = bill.shown(&late, "failed", Some("load"), "null");
    let failed = failed.replace(r#""replay_eligible":false"#, r#""replay_eligible":true"#);
    assert_eq!(later.ended(TENANT, &late).body, failed);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(later.import(TENANT, &early).body, still);
    setting.assert_total(TENANT, "GBP 12 12", "E10").await;

    let replays = all_of([&|| setting.on_a.replay(TENANT, &late), &|| {
        later.replay(TENANT, &late)
    }]);
    for reply in replays {
        assert_eq!((reply.status, &reply.body), (202, &validated));
    }
    cluster.copying(LINES, &cluster.node_c, "START").await;
    copied(cluster, LINES, &cluster.node_c).await;
    let of_late = bill.shown(&late, "published", None, "[1]");
    assert_eq!(later.ended(TENANT, &late).body, of_late);
    let steps = "[(1,'committed'),(2,'validated'),(3,'load_failed'),(4,'replayed')]";
    for client in setting.clients {
        let held = steps_of(client, &cluster.database, TENANT, &late).await;
        assert_eq!(held, steps);
    }
    assert_eq!(state_of(&later.ended(TENANT, &early)), "published");
    setting.assert_total(TENANT, "GBP 60 36", "E11").await;
    let lines = format!(
        "SELECT toString(count()) AS s FROM {}.{LINES}_dist WHERE tenant_id = '{TENANT}'",
        cluster.database
    );
    assert_eq!(texts(client_a, &lines).await, ["36"]);
}

/// Between the list's read of the publications and that of the imports.
fn a_create_within_the_list(setting: &Setting<'_>) {
    let (on_a, proxy_a) = (&setting.on_a, &setting.proxy_a);
    assert_eq!(on_a.health(TENANT)[0].1, "published");
    proxy_a.lay(NEWEST_IMPORTS, Fault::Delay);
    let listed = std::thread::scope(|scope| {
        let waits = scope.spawn(|| on_a.health(TENANT));
        proxy_a.wait_arrived(NEWEST_IMPORTS);
        let bill = Bill::of_pounds(&["1"]);
        let body = with(
            &bill.delivery("in-between", &[1]),
            json!({"scope": ["in-between"]}),
        );
        assert_eq!(setting.on_b.create(TENANT, &body).status, 201);
        proxy_a.let_go(NEWEST_IMPORTS);
        waits.join().expect("the list")
    });
    assert_eq!(listed[0].1, "receiving");
}

/// C does not copy the publications.
async fn a_publication_that_one_server_lacks(setting: &Setting<'_>) {
    let cluster = setting.cluster;
    let bill = Bill::of_pounds(&["100"]);
    let body = with(
        &bill.delivery("not-copied", &[1]),
        json!({"scope": ["not-copied"]}),
    );
    let import = bill.send(&setting.on_a, TENANT, &body);
    cluster.copying(PUBLICATIONS, &cluster.node_c, "STOP").await;
    assert_eq!(setting.on_a.commit(TENANT, &import).status, 202);
    stored(setting, TENANT, &import).await;
    let stored_at = Instant::now();
    setting
        .assert_total(TENANT, "GBP 160 37", "not copied")
        .await;
    let trial = with(
        &body,
        json!({
            "delivery_id": "trial",
            "validate_only": true,
            "manifest": with(&agent_manifest(1), json!({"sequence_elements": ["revision"]})),
        }),
    );
    assert_eq!(setting.on_b.create(TENANT, &trial).status, 201);
    assert_unknown(
        "the publication is not copied",
        [&|| setting.on_b.import(TENANT, &import), &|| {
            setting.on_b.sources(TENANT)
        }],
    );
    tokio::time::sleep_until((stored_at + Duration::from_secs(10)).into()).await;
    for reports in reports(cluster, setting.clients, NO_LAGGING_SERVER) {
        assert_eq!(reports.billed(TENANT, IN_NOVEMBER).await, "GBP 160 37");
    }
    cluster
        .copying(PUBLICATIONS, &cluster.node_c, "START")
        .await;
    copied(cluster, PUBLICATIONS, &cluster.node_c).await;
    let published = bill.shown(&import, "published", None, "[1]");
    assert_eq!(setting.on_b.import(TENANT, &import).body, published);
    setting.assert_total(TENANT, "GBP 160 37", "copied").await;
}

/// Waits until A or B holds the publication of `import`, for 20 s.
async fn stored(setting: &Setting<'_>, tenant: &str, import: &str) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        for client in &setting.clients[..2] {
            let epochs = epochs_of(client, &setting.cluster.database, tenant).await;
            if epochs.iter().any(|epoch| epoch.ends_with(import)) {
                return;
            }
        }
        assert!(Instant::now() < deadline, "{import}: no publication");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The statement that `docs/schemas.md` gives the operator, for `epoch` of
/// `tenant`.
fn fill_epoch(tenant: &str, epoch: u64) -> String {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/schemas.md");
    let docs = std::fs::read_to_string(docs).expect("the document");
    let (_, statement) = docs
        .split_once("-- operator: fill_epoch")
        .expect("its name");
    let (_, statement) = statement.split_once('\n').expect("its text");
    let (statement, _) = statement.split_once("```").expect("its end");
    assert!(statement.contains("('t1', 12,"), "{statement}");
    statement.replace("('t1', 12,", &format!("('{tenant}', {epoch},"))
}

/// §3.4 of the plan: epoch 2 of `t3` is taken, and its row is gone.
async fn a_publication_that_is_lost(setting: &Setting<'_>) {
    const TENANT_3: &str = "t3";
    let (cluster, on_b) = (setting.cluster, &setting.on_b);
    let [hundred, ninety, five] = ["100", "90", "5"].map(|amount| Bill::of_pounds(&[amount]));
    hundred.publish(on_b, TENANT_3, &hundred.delivery("revision-1", &[1]));
    let second = ninety.publish(on_b, TENANT_3, &ninety.delivery("revision-2", &[2]));
    setting.assert_total(TENANT_3, "GBP 90 1", "epoch 2").await;
    let delete = format!(
        "ALTER TABLE {}.{PUBLICATIONS} DELETE WHERE tenant_id = '{TENANT_3}' AND epoch = 2 \
         SETTINGS mutations_sync = 2",
        cluster.database
    );
    run(&cluster.node_a.client, &delete).await;

    let of_another = with(
        &five.delivery("another", &[1]),
        json!({"scope": ["another"]}),
    );
    let another = five.send(on_b, TENANT_3, &of_another);
    assert_eq!(on_b.commit(TENANT_3, &another).status, 202);
    on_b.checked(TENANT_3, &another);
    let waiting = |bill: &Bill, import: &str| bill.shown(import, "validated", None, "null");
    for _ in 0..3 {
        assert_eq!(
            on_b.import(TENANT_3, &second).body,
            waiting(&ninety, &second)
        );
        assert_eq!(
            on_b.import(TENANT_3, &another).body,
            waiting(&five, &another)
        );
        setting
            .assert_total(TENANT_3, "GBP 100 1", "its row is gone")
            .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let warning = "cost publication: epoch 2 of tenant t3 is taken and no server shows its row";
    let deadline = Instant::now() + Duration::from_secs(25);
    let warned = || {
        let log = std::fs::read_to_string(&setting.log_of_b).expect("the log");
        log.contains(warning)
    };
    while !warned() {
        assert!(Instant::now() < deadline, "no warning");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    run(&setting.clients[1], &fill_epoch(TENANT_3, 2)).await;
    for (bill, import, active) in [(&ninety, &second, "[2]"), (&five, &another, "[1]")] {
        let ended = on_b.ended(TENANT_3, import);
        assert_eq!(ended.body, bill.shown(import, "published", None, active));
    }
    setting
        .assert_total(TENANT_3, "GBP 95 2", "epoch 2 is filled")
        .await;
    let epochs = epochs_of(&setting.clients[2], &cluster.database, TENANT_3).await;
    assert_eq!(epochs.len(), 4);
    assert_eq!(epochs[1], "2 -0");
    let mut last = [epochs[2].as_str(), epochs[3].as_str()].map(|epoch| &epoch[2..]);
    last.sort();
    let mut imports = [second.as_str(), another.as_str()];
    imports.sort();
    assert_eq!(last, imports);
}

/// T10a, each server asked for itself; bill S lies on the first shard and
/// every other on the second.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_reads_its_own_bills() {
    skip_unless_live!();
    let database = pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_ranges");
    let cluster = Cluster::fresh(database).await;
    let clients = clients(&cluster).await;
    let books = Books {
        tables: cluster.tables(CLUSTER, 0),
        first: &clients[0],
        other: &clients[1],
    };
    reports_read_their_own_bills(&books, &reports(&cluster, &clients, "")).await;
}
