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

use pulsus_catalogue::claim::{self, CatalogueTables, Standing};
use pulsus_clickhouse::ChClient;
use pulsus_costql::publication::Dates;
use pulsus_costql::publication::PublicationRow;
use serde_json::{Value, json};

use costql::bill_lines::DECEMBER;
use costql::{Server, manifest, run, texts, with};
use costql_bills::{
    Bill, Books, DAY, IN_DECEMBER, IN_NOVEMBER, Range, Reports, at, epochs_of, now_ms, pounds,
    put_step, reports_read_their_own_bills, state_of, steps_of,
};
use costql_cluster::{CLUSTER, Cluster, Reachable, TENANT, all_of, assert_unknown, copied};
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

/// Waits until `log` has `line`, for 25 s.
async fn logged(log: &Path, line: &str) {
    let deadline = Instant::now() + Duration::from_secs(25);
    while !std::fs::read_to_string(log)
        .expect("the log")
        .contains(line)
    {
        assert!(Instant::now() < deadline, "not in the log: {line}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A new file for a server's log.
fn log_file(name: &str) -> (PathBuf, std::fs::File) {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("costql-publish-{name}-{}.log", std::process::id()));
    let file = std::fs::File::create(&path).expect("the log");
    (path, file)
}

/// The statement that `docs/schemas.md` gives the operator under this name,
/// for an epoch of `tenant`.
fn operators(name: &str, cluster: &Cluster, tenant: &str, epoch: u64) -> String {
    let docs = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/schemas.md");
    let docs = std::fs::read_to_string(docs).expect("the document");
    let (_, statement) = docs
        .split_once(&format!("-- operator: {name}\n"))
        .unwrap_or_else(|| panic!("no statement {name}"));
    let (statement, _) = statement.split_once("```").expect("its end");
    assert!(statement.contains("'t1'"), "{statement}");
    statement
        .replace("'t1'", &format!("'{tenant}'"))
        .replace("12", &epoch.to_string())
        .replace("<cluster>", CLUSTER)
        .replace("<db>", &cluster.database)
}

/// A delivery of `bill` for a scope of its own.
fn of_scope(bill: &Bill, scope: &str) -> Value {
    with(&bill.delivery(scope, &[1]), json!({"scope": [scope]}))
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
    let (log_of_b, log) = log_file("cluster");
    let address_b = cluster.node_b.address();
    let setting = Setting {
        on_a: cluster.spawn_at(port_a, &proxy_a.address.to_string(), &[]),
        proxy_a,
        on_b: cluster.spawn_logging_to(port_b, &address_b, &[], log.into()),
        log_of_b,
        cluster: &cluster,
        clients: &clients,
    };
    for tenant in [TENANT, "t2", "t3", "t4"] {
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
    an_earlier_publication_that_is_lost(&setting).await;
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
    let trial: Value = serde_json::from_str(&manifest(1, r#""revision""#)).expect("a manifest");
    let trial = with(
        &body,
        json!({
            "delivery_id": "trial",
            "validate_only": true,
            "manifest": trial,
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

/// Takes `epoch` of `tenant` from every server, as if the one that had it were
/// lost.
async fn lose(cluster: &Cluster, tenant: &str, epoch: u64) {
    let delete = format!(
        "ALTER TABLE {}.{PUBLICATIONS} DELETE WHERE tenant_id = '{tenant}' AND epoch = {epoch} \
         SETTINGS mutations_sync = 2",
        cluster.database
    );
    run(&cluster.node_a.client, &delete).await;
}

/// §3.4 of the plan: epoch 2 of `t3` is taken, and its row is gone.
async fn a_publication_that_is_lost(setting: &Setting<'_>) {
    const TENANT_3: &str = "t3";
    let (cluster, on_b) = (setting.cluster, &setting.on_b);
    let [hundred, ninety, five] = ["100", "90", "5"].map(|amount| Bill::of_pounds(&[amount]));
    hundred.publish(on_b, TENANT_3, &hundred.delivery("revision-1", &[1]));
    let second = ninety.publish(on_b, TENANT_3, &ninety.delivery("revision-2", &[2]));
    setting.assert_total(TENANT_3, "GBP 90 1", "epoch 2").await;
    lose(cluster, TENANT_3, 2).await;

    let another = five.send(on_b, TENANT_3, &of_scope(&five, "another"));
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
    logged(&setting.log_of_b, warning).await;

    let fill = operators("fill_epoch", cluster, TENANT_3, 2);
    run(&setting.clients[1], &fill).await;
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

/// Epoch 2 of `t4` is gone from every server, and epoch 3 is there.
async fn an_earlier_publication_that_is_lost(setting: &Setting<'_>) {
    const TENANT_4: &str = "t4";
    let (cluster, on_b, client_b) = (setting.cluster, &setting.on_b, &setting.clients[1]);
    let bill = Bill::empty();
    for scope in ["first", "second", "third"] {
        bill.publish(on_b, TENANT_4, &of_scope(&bill, scope));
    }
    lose(cluster, TENANT_4, 2).await;

    let import = bill.send(on_b, TENANT_4, &of_scope(&bill, "another"));
    assert_eq!(on_b.commit(TENANT_4, &import).status, 202);
    on_b.checked(TENANT_4, &import);
    for _ in 0..3 {
        let waiting = bill.shown(&import, "validated", None, "null");
        assert_eq!(on_b.import(TENANT_4, &import).body, waiting);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let warning = "cost publication: not every server has all epochs of tenant t4 up to its newest";
    logged(&setting.log_of_b, warning).await;

    let missing = operators("missing_epochs", cluster, TENANT_4, 2);
    let itself = format!(
        "SELECT concat(host_address, ':', toString(port)) AS s FROM system.clusters \
         WHERE cluster = '{CLUSTER}' AND is_local"
    );
    let itself = texts(client_b, &itself).await.concat();
    // B, and a server that is away.
    let of_two = missing.replace(
        &format!("clusterAllReplicas('{CLUSTER}', "),
        &format!("remote('{itself},127.0.0.1:1', "),
    );
    assert_ne!(of_two, missing);
    for statement in [missing, of_two] {
        let sql = format!("SELECT toString(missing) AS s FROM ({statement})");
        assert_eq!(texts(client_b, &sql).await, ["2"], "{statement}");
    }

    run(client_b, &operators("fill_epoch", cluster, TENANT_4, 2)).await;
    let ended = on_b.ended(TENANT_4, &import);
    assert_eq!(ended.body, bill.shown(&import, "published", None, "[1]"));
    let epochs = epochs_of(client_b, &cluster.database, TENANT_4).await;
    assert_eq!(epochs.last(), Some(&format!("4 {import}")));
}

/// A PulsusDB of all three servers, at A, and one that reaches B alone. Of
/// some tenants, B lacks the publication that A stored before the newest.
struct Apart<'a> {
    cluster: &'a Cluster,
    clients: Vec<ChClient>,
    on_all: Server,
    alone: Server,
    log: PathBuf,
}

const THIRD_SCOPE: &str = "third";

impl<'a> Apart<'a> {
    async fn of(
        cluster: &'a Cluster,
        only_b: &Reachable<'_>,
        [port_all, port_alone]: [u16; 2],
    ) -> Apart<'a> {
        let (log, file) = log_file(&only_b.name);
        let reached = [("PULSUS_CLUSTER", only_b.name.as_str())];
        let address_b = cluster.node_b.address();
        Apart {
            cluster,
            clients: clients(cluster).await,
            on_all: cluster.spawn(port_all, &cluster.node_a),
            alone: cluster.spawn_logging_to(port_alone, &address_b, &reached, file.into()),
            log,
        }
    }

    /// The tenant's epoch 1, and its bill of GBP 90, not committed yet.
    fn begin(&self, tenant: &str) -> (Bill, String) {
        self.on_all
            .with_sequence(tenant, "gcp-main", r#""revision""#);
        let none = Bill::empty();
        none.publish(&self.on_all, tenant, &of_scope(&none, "first"));
        let ninety = Bill::of_pounds(&["90"]);
        let delivery = ninety.delivery("revision-2", &[2]);
        let import = ninety.send(&self.on_all, tenant, &delivery);
        (ninety, import)
    }

    async fn copying(&self, verb: &str) {
        for node in [&self.cluster.node_b, &self.cluster.node_c] {
            self.cluster.copying(PUBLICATIONS, node, verb).await;
        }
    }

    /// Copying goes on, and every server has copied all there is.
    async fn together(&self) {
        self.copying("START").await;
        for node in self.cluster.nodes() {
            copied(self.cluster, PUBLICATIONS, node).await;
        }
    }

    /// Publishes `import`, which A alone then has as epoch 2, and stores
    /// epoch 3, a bill of another scope, at B.
    async fn split(&self, tenant: &str, import: &str, only_b: &Reachable<'_>) {
        assert_eq!(self.on_all.commit(tenant, import).status, 202);
        let database = &self.cluster.database;
        let deadline = Instant::now() + Duration::from_secs(20);
        let of_import = format!("2 {import}");
        while epochs_of(&self.clients[0], database, tenant).await.last() != Some(&of_import) {
            assert!(Instant::now() < deadline, "{tenant}: no epoch 2");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let tables = self.cluster.tables(&only_b.name, 0);
        store_epoch(&self.clients[1], &tables, tenant, 3).await;
    }

    /// Commits `import` at B alone: it waits, and B says why.
    async fn assert_waits(&self, tenant: &str, bill: &Bill, import: &str) {
        assert_eq!(self.alone.commit(tenant, import).status, 202);
        self.alone.checked(tenant, import);
        for _ in 0..3 {
            let waiting = bill.shown(import, "validated", None, "null");
            assert_eq!(self.alone.import(tenant, import).body, waiting);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let epochs = epochs_of(&self.clients[1], &self.cluster.database, tenant).await;
        let numbers: Vec<&str> = epochs.iter().map(|epoch| &epoch[..2]).collect();
        assert_eq!(numbers, ["1 ", "3 "], "{tenant}");
        let warning = format!(
            "cost publication: not every server has all epochs of tenant {tenant} up to its newest"
        );
        logged(&self.log, &warning).await;
    }

    async fn assert_total(&self, tenant: &str, range: Range, total: &str, ctx: &str) {
        for (i, reports) in reports(self.cluster, &self.clients, "").iter().enumerate() {
            let billed = reports.billed(tenant, range).await;
            assert_eq!(billed, total, "{ctx}, {i}");
        }
    }
}

/// Claims an epoch for a bill without lines, of a scope of its own.
async fn store_epoch(client: &ChClient, tables: &CatalogueTables, tenant: &str, epoch: u64) {
    let now = now_ms();
    let row = PublicationRow {
        tenant_id: tenant.to_owned(),
        epoch,
        source_id: "gcp-main".to_owned(),
        dataset: "CostAndUsage".to_owned(),
        scope: vec![THIRD_SCOPE.to_owned()],
        scope_key: u128::from(epoch),
        sequence: vec![1],
        mapping_version: 1,
        identity: format!("{epoch:032x}"),
        attempt: 1,
        batches: Vec::new(),
        row_count: 0,
        charged_from: Dates::NONE.charged_from,
        charged_until: Dates::NONE.charged_until,
        billed_from: Dates::NONE.billed_from,
        billed_until: Dates::NONE.billed_until,
        reported_account: String::new(),
        day_begun: 0,
        day_ended: 0,
        known_until: 0,
        caught_up: 0,
        bills: Vec::new(),
        arrived_at: now,
        published_at: now,
        claim_id: claim::new_claim_id().expect("random bits"),
    };
    let claimed = claim::claim(client, tables, row.clone()).await;
    assert_eq!(claimed.expect("a claim"), Standing::Ours(row));
}

/// Amendment 1 of the plan: a later bill of the scope is on a server that
/// does not answer, and an epoch after it is stored by one that does.
#[tokio::test(flavor = "multi_thread")]
async fn an_epoch_that_one_server_lacks() {
    skip_unless_live!();
    const TENANT_5: &str = "t5";
    let port_all = 31_097;
    let port_alone = 31_098;
    let database = pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_gap");
    let cluster = Cluster::fresh(database).await;
    let only_b = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_gap_b"),
        &[&cluster.node_b],
    )
    .await;
    let apart = Apart::of(&cluster, &only_b, [port_all, port_alone]).await;
    let (ninety, second) = apart.begin(TENANT_5);
    let none = Bill::empty();
    let first = none.send(&apart.on_all, TENANT_5, &none.delivery("revision-1", &[1]));
    apart.copying("STOP").await;
    apart.split(TENANT_5, &second, &only_b).await;
    apart.assert_waits(TENANT_5, &none, &first).await;

    apart.together().await;
    let ended = apart.on_all.ended(TENANT_5, &second);
    assert_eq!(ended.body, ninety.shown(&second, "published", None, "[2]"));
    let ended = apart.on_all.ended(TENANT_5, &first);
    let stale = none.shown(&first, "quarantined", Some("stale_sequence"), "[2]");
    assert_eq!(ended.body, stale);
    for client in &apart.clients {
        let epochs = epochs_of(client, &cluster.database, TENANT_5).await;
        assert_eq!(epochs.len(), 3);
        assert_eq!(epochs[1], format!("2 {second}"));
        assert!(epochs[2].starts_with("3 "), "{epochs:?}");
    }
    apart
        .assert_total(TENANT_5, IN_NOVEMBER, "GBP 90 1", "together")
        .await;
    std::fs::remove_file(&apart.log).expect("the log is removed");
}

/// Sends revision 3 of `bill` until its line lies on B.
async fn sent_to_b(apart: &Apart<'_>, tenant: &str, bill: &Bill) -> String {
    let database = &apart.cluster.database;
    for number in 1..=40 {
        let delivery = bill.delivery(&format!("revision-3-{number}"), &[3]);
        let import = bill.send(&apart.on_all, tenant, &delivery);
        let (identity, _) = import.split_once('-').expect("an import's ID");
        let sql = format!(
            "SELECT toString(count()) AS s FROM {database}.{LINES} \
             WHERE tenant_id = '{tenant}' AND batch_id IN (\
             SELECT batch_id FROM {database}.cost_import_parts WHERE identity = '{identity}')"
        );
        if texts(&apart.clients[1], &sql).await == ["1"] {
            return import;
        }
    }
    panic!("no line of forty bills lies on B");
}

/// `fill_epoch` was used for an epoch whose server comes back, and what
/// `docs/schemas.md` §10.3 says puts the scope right.
#[tokio::test(flavor = "multi_thread")]
async fn a_filler_used_too_early() {
    skip_unless_live!();
    const WITHDRAWN: &str = "t6";
    const MOVED: &str = "t7";
    let port_all = 31_099;
    let port_alone = 31_055;
    let database = pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_filler");
    let cluster = Cluster::fresh(database).await;
    let only_b = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_filler_b"),
        &[&cluster.node_b],
    )
    .await;
    let apart = Apart::of(&cluster, &only_b, [port_all, port_alone]).await;
    let (on_all, alone, client_b) = (&apart.on_all, &apart.alone, &apart.clients[1]);

    let none = Bill::empty();
    let in_december = [DECEMBER, DECEMBER + 31 * DAY];
    let moved = Bill::of(&at(pounds(&["110"]), 1, DECEMBER + 2 * DAY, in_december));
    let (ninety, second_withdrawn) = apart.begin(WITHDRAWN);
    let (_, second_moved) = apart.begin(MOVED);
    let withdrawal = none.send(on_all, WITHDRAWN, &none.delivery("revision-1", &[1]));
    let third = sent_to_b(&apart, MOVED, &moved).await;
    let tenants = [
        (WITHDRAWN, &second_withdrawn, &none, &withdrawal, "[1]"),
        (MOVED, &second_moved, &moved, &third, "[3]"),
    ];

    apart.copying("STOP").await;
    for (tenant, second, bill, later, active) in tenants {
        apart.split(tenant, second, &only_b).await;
        apart.assert_waits(tenant, bill, later).await;
        run(client_b, &operators("fill_epoch", &cluster, tenant, 2)).await;
        let ended = alone.ended(tenant, later);
        assert_eq!(ended.body, bill.shown(later, "published", None, active));
        let epochs = epochs_of(client_b, &cluster.database, tenant).await;
        assert_eq!(epochs.last(), Some(&format!("4 {later}")));
    }

    // A is back.
    apart.together().await;
    for (tenant, second, ..) in tenants {
        let further = none.send(on_all, tenant, &of_scope(&none, "further"));
        assert_eq!(on_all.commit(tenant, &further).status, 202);
        on_all.checked(tenant, &further);
        for _ in 0..3 {
            let waiting = none.shown(&further, "validated", None, "null");
            assert_eq!(on_all.import(tenant, &further).body, waiting);
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        run(client_b, &operators("delete_filler", &cluster, tenant, 2)).await;
        let filled = format!(
            "SELECT concat(toString(is_filler), ' ', source_id, ' ', toString(scope), ' ', \
             import_id, ' ', toString(servers)) AS s FROM ({})",
            operators("filled_epoch", &cluster, tenant, 2)
        );
        let returned = format!("0 gcp-main ['A','202611'] {second} 3");
        let deadline = Instant::now() + Duration::from_secs(20);
        while texts(client_b, &filled).await != [returned.as_str()] {
            assert!(Instant::now() < deadline, "{tenant}: the filler is there");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let ended = on_all.ended(tenant, &further);
        assert_eq!(ended.body, none.shown(&further, "published", None, "[1]"));
    }

    let assert_months = async |tenant, [november, december]: [&str; 2], ctx| {
        apart.assert_total(tenant, IN_NOVEMBER, november, ctx).await;
        apart.assert_total(tenant, IN_DECEMBER, december, ctx).await;
    };
    let before = "the filler is gone";
    assert_months(WITHDRAWN, ["GBP 90 1", ""], before).await;
    assert_months(MOVED, ["GBP 90 1", "GBP 110 1"], before).await;
    for (tenant, newest) in [(WITHDRAWN, &ninety), (MOVED, &moved)] {
        newest.publish(on_all, tenant, &newest.delivery("delivered-again", &[4]));
    }
    let after = "delivered again";
    assert_months(WITHDRAWN, ["GBP 90 1", ""], after).await;
    assert_months(MOVED, ["", "GBP 110 1"], after).await;
    std::fs::remove_file(&apart.log).expect("the log is removed");
}

/// T10a, each server asked for itself; bill S lies on the first shard and
/// every other on the second.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_reads_its_own_bills() {
    skip_unless_live!();
    let port_a: u16 = 31_654;
    let port_b: u16 = 31_655;
    let port_c: u16 = 31_656;
    let database = pulsus_testkit::test_db("pulsus_costql_publish_cluster_it_ranges");
    let cluster = Cluster::fresh(database).await;
    let clients = clients(&cluster).await;
    let books = Books {
        tables: cluster.tables(CLUSTER, 0),
        first: &clients[0],
        other: &clients[1],
    };
    let ports = [port_a, port_b, port_c];
    let servers: Vec<Server> = ports
        .iter()
        .zip(cluster.nodes())
        .map(|(port, node)| cluster.spawn_at(*port, &node.address(), &[("PULSUS_MODE", "all")]))
        .collect();
    let reports = reports(&cluster, &clients, "").into_iter();
    let reports: Vec<_> = reports.zip(ports).collect();
    reports_read_their_own_bills(&books, &reports).await;
    drop(servers);
}
