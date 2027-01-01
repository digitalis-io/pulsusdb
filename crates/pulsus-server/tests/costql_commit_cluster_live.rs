//! Issue #1043: a bill is committed and checked on two shards of three
//! servers **A**, **B** and **C**, one of which lacks some of its rows.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/lossy_proxy.rs"]
mod lossy_proxy;

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use costql::{
    OTHER5, PUSH5, Server, agent_file, delivery, import_of, lines_file, run, sums, texts, view,
    with, with_faults, with_sums,
};
use costql_cluster::{Cluster, Node, Reachable, TENANT, all_of, assert_unknown, rows_on_each};
use lossy_proxy::{Fault, LossyProxy};

const DIGESTS: &str = "read cost_import_digests";
const DIGEST_ROWS: &str = "cost_import_digests";
const NO_VERDICT: &str = "the check of a bill ended without a verdict";

/// The content hash of [`forty_thousand`], computed outside the code.
const FORTY: &str = "d700b1dbb5c6ac0cc623d2dace04ba51cef11ead657dce77c2313ce2dee1d9a0";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// A part whose digests are three rows.
fn forty_thousand() -> Vec<u8> {
    lines_file("forty", 40_000, None)
}

fn billed(delivery: &Value, sums: &str) -> Value {
    let sums: Value = serde_json::from_str(sums).expect("the sums");
    with(delivery, json!({"control_totals": sums}))
}

/// The agent's five lines for `tenant`, two a part, and their sums.
fn by_twos(tenant: &str, delivery_id: &str) -> (Value, [Vec<u8>; 3], String) {
    let (files, hash, sums) = match tenant {
        TENANT => (
            "push5by2",
            PUSH5,
            sums("USD", "11.691500000000", "18.891500000000"),
        ),
        _ => (
            "other5by2",
            OTHER5,
            sums("USD", "16.250000000000", "15.000000000000"),
        ),
    };
    let files = [1, 2, 3].map(|part| agent_file(&format!("{files}-{part}")));
    (
        billed(&delivery(delivery_id, hash, 5, 2), &sums),
        files,
        sums,
    )
}

fn send(server: &Server, tenant: &str, delivery: &Value, files: &[Vec<u8>]) -> String {
    let import = import_of(&server.create(tenant, delivery), 201);
    for (part, file) in (1..).zip(files) {
        let reply = server.part(tenant, &import, part, file);
        assert_eq!(reply.status, 200, "part {part}: {}", reply.body);
    }
    import
}

/// Waits until `node` has copied every row of `table` that it knows of.
async fn copied(cluster: &Cluster, table: &str, node: &Node) {
    let sql = format!("SYSTEM SYNC REPLICA {}.{table}", cluster.database);
    run(&node.client, &sql).await;
}

/// The steps of `import` on every server, each as number and outcome.
async fn steps_on_each(cluster: &Cluster, tenant: &str, import: &str) -> Vec<String> {
    let (identity, _) = import.split_once('-').expect("an import's ID");
    let sql = format!(
        "SELECT toString(arraySort(groupArray((step_number, outcome)))) AS s \
         FROM {}.cost_import_steps WHERE tenant_id = '{tenant}' AND identity = '{identity}'",
        cluster.database
    );
    let mut steps = Vec::new();
    for node in cluster.nodes() {
        steps.extend(texts(&node.client, &sql).await);
    }
    steps
}

fn log_has(path: &Path, text: &str) -> bool {
    let log = std::fs::read_to_string(path).expect("the log");
    log.contains(text)
}

/// T12.
#[tokio::test(flavor = "multi_thread")]
async fn a_check_on_three_servers() {
    skip_unless_live!();
    let port_a = 31_081;
    let port_b = 31_082;
    let port_c = 31_083;
    let database = pulsus_testkit::test_db("pulsus_costql_commit_cluster_it");
    let cluster = Cluster::fresh(database).await;
    let [proxy_a, proxy_b] =
        [&cluster.node_a, &cluster.node_b].map(|node| LossyProxy::before(node.address()));
    let log_path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("costql-commit-cluster-{}.log", std::process::id()));
    let log = std::fs::File::create(&log_path).expect("the log");
    let on_a = cluster.spawn_at(port_a, &proxy_a.address.to_string(), &[]);
    let on_b = cluster.spawn_at(port_b, &proxy_b.address.to_string(), &[]);
    let address_c = cluster.node_c.address();
    let on_c = cluster.spawn_logging_to(port_c, &address_c, &[], log.into());
    for tenant in [TENANT, "t2"] {
        on_a.with_source(tenant);
    }

    two_servers_check_one_import(&cluster, [(&on_a, &proxy_a), (&on_b, &proxy_b)]).await;
    digests_that_come_later(&cluster, (&on_a, &proxy_a), &on_c, &log_path).await;
    a_step_that_one_server_lacks(&cluster, &on_a, &on_b).await;
    a_server_that_answers_alone(&cluster, &on_b).await;
    std::fs::remove_file(&log_path).expect("the log is removed");
}

/// Each finds the check due before the other has ended its own.
async fn two_servers_check_one_import(cluster: &Cluster, servers: [(&Server, &LossyProxy); 2]) {
    let [(on_a, proxy_a), (on_b, proxy_b)] = servers;
    for tenant in [TENANT, "t2"] {
        let (body, files, sums) = by_twos(tenant, "two-check");
        let import = send(on_a, tenant, &body, &files);
        for (_, proxy) in &servers {
            proxy.lay(DIGESTS, Fault::Delay);
        }
        assert_eq!(on_a.commit(tenant, &import).status, 202);
        proxy_a.wait_arrived(DIGESTS);
        assert_eq!(on_b.import(tenant, &import).status, 200);
        proxy_b.wait_arrived(DIGESTS);
        assert_eq!(on_b.health(tenant)[0].1, "committed");
        for (_, proxy) in &servers {
            proxy.let_go(DIGESTS);
        }
        let checked = on_b.checked(tenant, &import);
        let validated = view(Some(&import), "validated", 2, &[1, 2, 3], None);
        let validated = with_sums(&validated, &sums);
        assert_eq!((checked.status, checked.body), (200, validated));
        assert_eq!(on_a.health(tenant)[0].1, "validated");
        // The slower of the two has had its time.
        tokio::time::sleep(Duration::from_secs(1)).await;
        let steps = steps_on_each(cluster, tenant, &import).await;
        assert_eq!(steps, ["[(1,'committed'),(2,'validated')]"; 3]);
    }
}

/// C is to check what it has no digests of, and what it has only some of.
async fn digests_that_come_later(
    cluster: &Cluster,
    (on_a, proxy_a): (&Server, &LossyProxy),
    on_c: &Server,
    log_path: &Path,
) {
    let node_c = &cluster.node_c;
    let (body, files, five_sums) = by_twos(TENANT, "no-digests");
    cluster.copying(DIGEST_ROWS, node_c, "STOP").await;
    let import = send(on_a, TENANT, &body, &files);
    assert_eq!(on_c.commit(TENANT, &import).status, 202);
    let deadline = Instant::now() + Duration::from_secs(20);
    while !log_has(log_path, NO_VERDICT) {
        assert!(
            Instant::now() < deadline,
            "the check goes on without an end"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let steps = steps_on_each(cluster, TENANT, &import).await;
    assert_eq!(steps, ["[(1,'committed')]"; 3]);
    cluster.copying(DIGEST_ROWS, node_c, "START").await;
    copied(cluster, DIGEST_ROWS, node_c).await;
    let next = on_c.import(TENANT, &import);
    let shown = |state| view(Some(&import), state, 2, &[1, 2, 3], None);
    assert_eq!((next.status, next.body), (200, shown("committed")));
    let checked = on_c.checked(TENANT, &import);
    assert_eq!(checked.body, with_sums(&shown("validated"), &five_sums));

    // Two of a part's three rows, and the third while the check waits.
    let sums = sums("USD", "40000.000000000000", "40000.000000000000");
    let body = billed(&delivery("two-of-three", FORTY, 40_000, 1_000_000), &sums);
    let import = import_of(&on_a.create(TENANT, &body), 201);
    proxy_a.lay_after(DIGEST_ROWS, 2, Fault::Delay);
    let sent = std::thread::scope(|scope| {
        let waits = scope.spawn(|| on_a.part(TENANT, &import, 1, &forty_thousand()));
        proxy_a.wait_arrived(DIGEST_ROWS);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                copied(cluster, DIGEST_ROWS, node_c).await;
                cluster.copying(DIGEST_ROWS, node_c, "STOP").await;
            });
        });
        proxy_a.let_go(DIGEST_ROWS);
        waits.join().expect("the part")
    });
    assert_eq!(sent.status, 200, "{}", sent.body);
    let in_all = format!(
        "SELECT toString(count()) AS s FROM {}.{DIGEST_ROWS}",
        cluster.database
    );
    let on_a_alone = texts(&cluster.node_a.client, &in_all).await.concat();
    let on_c_alone = texts(&node_c.client, &in_all).await.concat();
    let [of_a, of_c] = [on_a_alone, on_c_alone].map(|text| text.parse::<u64>().expect("a count"));
    assert_eq!(of_a, of_c + 1);
    std::fs::write(log_path, "").expect("the log is emptied");
    assert_eq!(on_c.commit(TENANT, &import).status, 202);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let steps = steps_on_each(cluster, TENANT, &import).await;
    assert_eq!(steps, ["[(1,'committed')]"; 3]);
    cluster.copying(DIGEST_ROWS, node_c, "START").await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while steps_on_each(cluster, TENANT, &import).await != ["[(1,'committed'),(2,'validated')]"; 3]
    {
        assert!(Instant::now() < deadline, "no verdict at the first try");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!log_has(log_path, NO_VERDICT));
    let checked = on_c.import(TENANT, &import);
    let validated = view(Some(&import), "validated", 1_000_000, &[1], None);
    assert_eq!(checked.body, with_sums(&validated, &sums));
}

/// C does not copy the steps.
async fn a_step_that_one_server_lacks(cluster: &Cluster, on_a: &Server, on_b: &Server) {
    let (body, files, sums) = by_twos(TENANT, "no-step");
    let import = send(on_a, TENANT, &body, &files);
    cluster
        .copying("cost_import_steps", &cluster.node_c, "STOP")
        .await;
    let commit = || on_a.commit(TENANT, &import);
    let show = || on_b.import(TENANT, &import);
    assert_unknown("the commit", [&commit]);
    assert_unknown("a step", [&show, &commit]);
    cluster
        .copying("cost_import_steps", &cluster.node_c, "START")
        .await;
    copied(cluster, "cost_import_steps", &cluster.node_c).await;
    let shown = |state| view(Some(&import), state, 2, &[1, 2, 3], None);
    let next = show();
    assert_eq!((next.status, next.body), (200, shown("committed")));
    let checked = on_b.checked(TENANT, &import);
    assert_eq!(checked.body, with_sums(&shown("validated"), &sums));
}

/// C alone answers, with both steps of two imports and without their part 2,
/// which A and B took in and checked.
async fn a_server_that_answers_alone(cluster: &Cluster, on_b: &Server) {
    let port_without_c = 31_084;
    let port_alone = 31_085;
    let (node_a, node_b, node_c) = (&cluster.node_a, &cluster.node_b, &cluster.node_c);
    let of_two = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_commit_cluster_it_without_c"),
        &[node_a, node_b],
    )
    .await;
    let of_one = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_commit_cluster_it_alone"),
        &[node_c],
    )
    .await;
    let among = |port, node: &Node, servers: &Reachable<'_>| {
        let servers = ("PULSUS_CLUSTER", servers.name.as_str());
        cluster.spawn_at(port, &node.address(), &[servers])
    };
    let without_c = among(port_without_c, node_a, &of_two);
    let alone = among(port_alone, node_c, &of_one);

    let (good, files, good_sums) = by_twos(TENANT, "alone-good");
    let wrong = with(
        &good,
        json!({"delivery_id": "alone-wrong", "content_hash": "1".repeat(64)}),
    );
    let imports = [&good, &wrong].map(|body| send(on_b, TENANT, body, &files[..1]));
    cluster.copying("cost_import_parts", node_c, "STOP").await;
    for import in &imports {
        for part in [2, 3] {
            let reply = without_c.part(TENANT, import, part, &files[part - 1]);
            assert_eq!(reply.status, 200, "{}", reply.body);
        }
        assert_eq!(without_c.commit(TENANT, import).status, 202);
    }
    let shown = |import: &str, state, reason| {
        let shown = view(Some(import), state, 2, &[1, 2, 3], reason);
        with_sums(&shown, &good_sums)
    };
    let validated = shown(&imports[0], "validated", None);
    let failed = shown(&imports[1], "failed", Some("checks"));
    let failed = with_faults(&failed, &[(None, 0, "", "content_hash")]);
    for (import, ended) in imports.iter().zip([&validated, &failed]) {
        assert_eq!(&without_c.checked(TENANT, import).body, ended);
    }
    copied(cluster, "cost_import_steps", node_c).await;

    let [of_good, of_wrong] = &imports;
    let lines = format!(
        "SELECT toString(count()) AS s FROM {}.focus_rows_CostAndUsage_dist",
        cluster.database
    );
    let lines_before = texts(&node_c.client, &lines).await;
    let parts = || rows_on_each(cluster, "cost_import_parts", TENANT, of_good);
    assert_eq!(parts().await, ["3", "3", "1"]);
    assert_unknown(
        "part 2 is missing",
        [
            &|| alone.import(TENANT, of_good),
            &|| alone.commit(TENANT, of_good),
            &|| alone.create(TENANT, &good),
            &|| alone.part(TENANT, of_good, 2, &files[1]),
            &|| alone.import(TENANT, of_wrong),
            &|| alone.commit(TENANT, of_wrong),
            &|| alone.create(TENANT, &wrong),
        ],
    );
    assert_eq!(parts().await, ["3", "3", "1"]);
    assert_eq!(texts(&node_c.client, &lines).await, lines_before);
    cluster.copying("cost_import_parts", node_c, "START").await;
    copied(cluster, "cost_import_parts", node_c).await;
    let answers = all_of([
        &|| alone.import(TENANT, of_good),
        &|| alone.commit(TENANT, of_good),
        &|| alone.create(TENANT, &good),
        &|| alone.import(TENANT, of_wrong),
        &|| alone.commit(TENANT, of_wrong),
        &|| alone.create(TENANT, &wrong),
    ]);
    let ends = [(200, &validated), (202, &validated), (200, &validated)];
    let ends = ends
        .into_iter()
        .chain([(200, &failed), (202, &failed), (200, &failed)]);
    for (i, (reply, (status, body))) in answers.iter().zip(ends).enumerate() {
        assert_eq!((reply.status, &reply.body), (status, body), "{i}");
    }
    assert_eq!(on_b.health(TENANT)[0].1, "failed");
}
