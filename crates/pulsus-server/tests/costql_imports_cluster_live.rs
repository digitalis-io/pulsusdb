//! Issue #1043: the parts of a bill on two shards of three servers **A**,
//! **B** and **C**, with a PulsusDB on each: where the lines go, and that
//! nobody is told of a row before every server has it.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;

use std::path::PathBuf;
use std::sync::Barrier;

use axum::body::Body;
use pulsus_catalogue::canonical::sha256_hex;
use pulsus_catalogue::claim::ClaimError;
use pulsus_clickhouse::ChClient;
use pulsus_costql::bill;
use pulsus_costql::delivery::ImportId;
use pulsus_costql::delivery::catalogue::{Uuid, import_attempts};
use pulsus_costql::errors::CostError;
use pulsus_write::ingest::costql::places::Places;
use pulsus_write::ingest::costql::{ArrivingPart, Destination, Intake, Limits};
use serde_json::json;

use costql::{PUSH5, Reply, Server, delivery, lines_file, run, source, texts, view, with};
use costql_cluster::{CLUSTER, Cluster, Reachable, TENANT};

const LINES: &str = "focus_rows_CostAndUsage";
const SUFFIX: &str = "_spread";

/// Of the lines in `cityHash64(batch_id, intDiv(row_ordinal, 65536))`'s
/// first two groups, those on the first shard and those on the second.
const ON_SHARD: &str =
    "(toUInt8(cityHash64(toUUID(s), 0) % 2), toUInt8(cityHash64(toUUID(s), 1) % 2))";

macro_rules! skip_unless_live {
    () => {
        if !pulsus_testkit::live_clickhouse_enabled() {
            eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
            return;
        }
    };
}

/// A batch whose first two groups of lines go to these shards.
async fn batch_on(client: &ChClient, shards: (u8, u8)) -> (Uuid, String) {
    let sql = format!(
        "SELECT toString(generateUUIDv4(number)) AS s FROM numbers(100) \
         WHERE {ON_SHARD} = {shards:?} LIMIT 1"
    );
    let text = texts(client, &sql).await.concat();
    let number = u128::from_str_radix(&text.replace('-', ""), 16).expect("a UUID");
    (((number >> 64) as u64, number as u64), text)
}

fn import_of(reply: &Reply, status: u16) -> String {
    assert_eq!(reply.status, status, "{}", reply.body);
    let body: serde_json::Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    body["import_id"]
        .as_str()
        .expect("an import's ID")
        .to_owned()
}

/// Two requests at the same moment; their statuses in order.
fn at_once(one: impl FnOnce() -> Reply + Send, other: impl FnOnce() -> Reply + Send) -> [u16; 2] {
    let together = Barrier::new(2);
    let mut statuses = std::thread::scope(|scope| {
        let waits = scope.spawn(|| {
            together.wait();
            one().status
        });
        together.wait();
        let other = other().status;
        [waits.join().expect("a request"), other]
    });
    statuses.sort_unstable();
    statuses
}

/// The answers of `requests`, sent side by side.
fn all_of<const REQUESTS: usize>(
    requests: [&(dyn Fn() -> Reply + Sync); REQUESTS],
) -> [Reply; REQUESTS] {
    std::thread::scope(|scope| {
        requests
            .map(|request| scope.spawn(request))
            .map(|waits| waits.join().expect("a request"))
    })
}

/// Of each of them: 503, and no word of what only some servers know.
fn assert_unknown<const REQUESTS: usize>(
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
async fn rows_on_each(cluster: &Cluster, table: &str, tenant: &str, import: &str) -> [String; 3] {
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

/// The lines under the batches that `import`'s parts name, over both shards.
async fn lines_held(cluster: &Cluster, tenant: &str, import: &str) -> String {
    let (identity, _) = import.split_once('-').expect("an import's ID");
    let database = &cluster.database;
    let batches = texts(
        &cluster.node_a.client,
        &format!(
            "SELECT toString(batch_id) AS s FROM {database}.cost_import_parts \
             WHERE tenant_id = '{tenant}' AND identity = '{identity}'"
        ),
    )
    .await;
    let sql = format!(
        "SELECT toString((count(), uniqExact(row_ordinal))) AS s FROM {database}.{LINES}{SUFFIX} \
         WHERE tenant_id = '{tenant}' AND toString(batch_id) IN {batches:?}"
    );
    let sql = sql.replace('"', "'");
    texts(&cluster.node_a.client, &sql).await.concat()
}

/// A part that is taken in without a route, its batch given.
struct Direct<'a> {
    cluster: &'a Cluster,
    /// The cluster's name that the catalogue's tables are read under.
    servers: &'a str,
    insert_quorum: u64,
}

impl Direct<'_> {
    async fn receive(&self, import: &str, file: &[u8], batch_id: Uuid) -> Result<(), CostError> {
        let Direct {
            cluster,
            servers,
            insert_quorum,
        } = *self;
        let client = cluster.client_of(&cluster.node_a, insert_quorum).await;
        let tables = cluster.tables(servers, insert_quorum);
        let to = Destination::new(client, tables, Some(SUFFIX));
        let id = ImportId::parse(import).expect("an import's ID");
        let attempts = import_attempts(&to.client, &to.tables, TENANT, &id.identity).await?;
        let attempt = &attempts.last().expect("the import").import;
        let delivery = bill::delivery(attempt.content.as_bytes()).expect("the delivery");
        let arriving = ArrivingPart {
            tenant: TENANT.to_owned(),
            id,
            source_id: attempt.source_id.clone(),
            rows: delivery.rows_of(1).expect("the part"),
            delivery,
            part: 1,
            sha256: sha256_hex(file),
            batch_id,
            began: tokio::time::Instant::now(),
        };
        let folder = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("costql-imports-cluster");
        let intake = Intake::within(Places::new(3, 8 << 30), folder, Limits::default());
        intake
            .receive(&to, arriving, Body::from(file.to_vec()))
            .await
    }
}

/// T19.
#[tokio::test(flavor = "multi_thread")]
async fn parts_on_two_shards() {
    skip_unless_live!();
    let port_a = 31_071;
    let port_b = 31_072;
    let port_c = 31_073;
    let database = pulsus_testkit::test_db("pulsus_costql_imports_cluster_it");
    let cluster = Cluster::with_suffix(database, SUFFIX).await;
    let (node_a, node_b) = (&cluster.node_a, &cluster.node_b);
    let servers = [
        cluster.spawn(port_a, &cluster.node_a),
        cluster.spawn(port_b, &cluster.node_b),
        cluster.spawn(port_c, &cluster.node_c),
    ];
    let [on_a, on_b, _] = &servers;
    let hash = "0".repeat(64);
    for tenant in [TENANT, "t2"] {
        on_a.with_source(tenant);
    }

    // 70,000 lines of each tenant, on both shards.
    let both = Direct {
        cluster: &cluster,
        servers: CLUSTER,
        insert_quorum: 0,
    };
    let body = delivery("both-shards", &hash, 70_000, 1_000_000);
    let import = import_of(&on_a.create(TENANT, &body), 201);
    let (batch, batch_text) = batch_on(&node_a.client, (0, 1)).await;
    let file = lines_file("t1", 70_000, None);
    let held = both.receive(&import, &file, batch).await;
    assert!(held.is_ok(), "{held:?}");
    let of_t2 = import_of(&on_b.create("t2", &body), 201);
    let reply = on_b.part("t2", &of_t2, 1, &lines_file("t2", 70_000, None));
    assert_eq!(reply.status, 200, "{}", reply.body);
    for (tenant, import) in [(TENANT, &import), ("t2", &of_t2)] {
        let lines = lines_held(&cluster, tenant, import).await;
        assert_eq!(lines, "(70000,70000)", "{tenant}");
    }
    for (node, held, shard) in [(node_a, "65535", 0), (node_b, "4465", 1)] {
        let sql = format!(
            "SELECT toString((count(), countIf(cityHash64(batch_id, intDiv(row_ordinal, 65536)) % 2 \
             != {shard}))) AS s FROM {}.{LINES} WHERE batch_id = '{batch_text}'",
            cluster.database
        );
        assert_eq!(texts(&node.client, &sql).await, [format!("({held},0)")]);
    }

    // C8 and C9, U6 and U7, each from two servers at the same moment.
    let small = lines_file("small", 5, None);
    let other = lines_file("other", 5, None);
    for i in 0..10 {
        let same = delivery(&format!("same-{i}"), &hash, 5, 1000);
        let create = |server: &Server, body| server.create(TENANT, body);
        let statuses = at_once(|| create(on_a, &same), || create(on_b, &same));
        assert_eq!(statuses, [200, 201], "C8, {i}");
        let two = delivery(&format!("two-{i}"), &hash, 5, 1000);
        let changed = with(&two, json!({"content_hash": PUSH5}));
        let statuses = at_once(|| create(on_a, &two), || create(on_b, &changed));
        assert_eq!(statuses, [201, 409], "C9, {i}");

        let import = import_of(&create(on_a, &same), 200);
        let part = |server: &Server, file| server.part(TENANT, &import, 1, file);
        let statuses = at_once(|| part(on_a, &small), || part(on_b, &small));
        assert_eq!(statuses, [200, 200], "U6, {i}");
        let one = || ["1", "1", "1"].map(str::to_owned);
        let rows = rows_on_each(&cluster, "cost_import_parts", TENANT, &import).await;
        assert_eq!(rows, one(), "U6, {i}");
        assert_eq!(lines_held(&cluster, TENANT, &import).await, "(5,5)");
        let more = delivery(&format!("more-{i}"), &hash, 5, 1000);
        let import = import_of(&create(on_a, &more), 201);
        let part = |server: &Server, file| server.part(TENANT, &import, 1, file);
        let statuses = at_once(|| part(on_a, &small), || part(on_b, &other));
        assert_eq!(statuses, [200, 409], "U7, {i}");
        let rows = rows_on_each(&cluster, "cost_import_parts", TENANT, &import).await;
        assert_eq!(rows, one(), "U7, {i}");
        assert_eq!(lines_held(&cluster, TENANT, &import).await, "(5,5)");
    }

    rows_that_one_server_lacks(&cluster, &servers).await;
    a_server_out_of_reach(&cluster, on_a).await;
}

/// U15, and the same of every claimed table: C does not copy it.
async fn rows_that_one_server_lacks(cluster: &Cluster, servers: &[Server; 3]) {
    let node_c = &cluster.node_c;
    let [on_a, on_b, _] = servers;
    let hash = "0".repeat(64);
    let small = lines_file("small", 5, None);

    // A part.
    let waits = delivery("waits", &hash, 5, 1000);
    let import = import_of(&on_a.create(TENANT, &waits), 201);
    cluster.copying("cost_import_parts", node_c, "STOP").await;
    let part = || on_a.part(TENANT, &import, 1, &small);
    let show = || on_b.import(TENANT, &import);
    let create = || on_b.create(TENANT, &waits);
    assert_unknown("a part", [&part]);
    assert_unknown("a part's row", [&show, &create, &part]);
    cluster.copying("cost_import_parts", node_c, "START").await;
    let [part, show, create] = all_of([&part, &show, &create]);
    assert_eq!(part.status, 200, "{}", part.body);
    let held = view(Some(&import), "receiving", 1000, &[1], None);
    assert_eq!((show.status, show.body), (200, held.clone()));
    assert_eq!((create.status, create.body), (200, held));

    // The step that says an import has expired.
    let old = delivery("old", &hash, 5, 1000);
    let content = old.to_string();
    let parsed = bill::delivery(content.as_bytes()).expect("a delivery");
    let identity = parsed.identity(TENANT, "gcp-main");
    let import = format!("{identity}-1");
    run(
        &cluster.node_a.client,
        &format!(
            "INSERT INTO {}.cost_imports SELECT '{TENANT}', '{identity}', 1, 'gcp-main', \
             '{hash}', '{content}', '', false, toDateTime64('2020-01-01 00:00:00', 3, 'UTC'), 1",
            cluster.database
        ),
    )
    .await;
    cluster.copying("cost_import_steps", node_c, "STOP").await;
    let show = || on_a.import(TENANT, &import);
    let part = || on_b.part(TENANT, &import, 1, &small);
    assert_unknown("the GET that expires it", [&show]);
    assert_unknown("a step", [&show, &part]);
    cluster.copying("cost_import_steps", node_c, "START").await;
    let [show, part] = all_of([&show, &part]);
    let expired = view(Some(&import), "failed", 1000, &[], Some("expired"));
    assert_eq!((show.status, show.body), (200, expired));
    assert_eq!(part.status, 409, "{}", part.body);

    // An import, a manifest and a source, for the list and for a create.
    let list = || on_b.sources(TENANT);
    let late = delivery("late", &hash, 5, 1000);
    let create = || on_a.create(TENANT, &late);
    cluster.copying("cost_imports", node_c, "STOP").await;
    assert_unknown("an import", [&create]);
    assert_unknown("an import's row", [&create, &list]);
    cluster.copying("cost_imports", node_c, "START").await;
    let [created, listed] = all_of([&create, &list]);
    assert_eq!((created.status, listed.status), (200, 200));

    cluster.copying("cost_manifests", node_c, "STOP").await;
    let of_two = with(
        &delivery("of-two", &hash, 5, 1000),
        json!({"mapping_version": 2}),
    );
    let register = || on_a.register_manifest(TENANT, "gcp-main", 2);
    let create = || on_b.create(TENANT, &of_two);
    assert_unknown("a manifest", [&register]);
    assert_unknown("a manifest's row", [&create, &list]);
    cluster.copying("cost_manifests", node_c, "START").await;
    let [created, listed] = all_of([&create, &list]);
    assert_eq!((created.status, listed.status), (201, 200));

    cluster.copying("cost_sources", node_c, "STOP").await;
    let register = || on_a.register(TENANT, &source("gcp-late", 24));
    let create = || on_b.create_of(TENANT, "gcp-late", &late);
    assert_unknown("a source", [&register]);
    assert_unknown("a source's row", [&create, &list]);
    cluster.copying("cost_sources", node_c, "START").await;
    let [registered, listed, created] = all_of([&register, &list, &create]);
    assert_eq!((registered.status, listed.status), (200, 200));
    // The source is there, and has no manifest yet.
    assert_eq!(created.status, 400, "{}", created.body);
}

/// U13 and U14: C is out of reach.
async fn a_server_out_of_reach(cluster: &Cluster, on_a: &Server) {
    let (node_a, node_b) = (&cluster.node_a, &cluster.node_b);
    let without_c = Reachable::fresh(
        pulsus_testkit::test_db("pulsus_costql_imports_cluster_it_without_c"),
        &[node_a, node_b],
    )
    .await;
    let small = lines_file("small", 5, None);
    let hash = "0".repeat(64);
    let (on_two, on_one) = ((0, 0), (1, 1));
    for (name, insert_quorum, shards, stored) in [
        ("no-quorum", 0, on_one, true),
        ("shard-of-two", 2, on_two, true),
        ("shard-of-one", 2, on_one, false),
    ] {
        let body = delivery(name, &hash, 5, 1000);
        let import = import_of(
            &on_a.create(TENANT, &with(&body, json!({"mapping_version": 2}))),
            201,
        );
        let direct = Direct {
            cluster,
            servers: &without_c.name,
            insert_quorum,
        };
        let (batch, _) = batch_on(&node_a.client, shards).await;
        let received = direct.receive(&import, &small, batch).await;
        let row = if stored { "1" } else { "0" };
        match received {
            Ok(()) => assert!(stored, "{name}"),
            Err(refused) => {
                assert!(!stored, "{name}: {}", refused.text());
                assert_eq!(refused.answer().status, 503, "{name}: {}", refused.text());
            }
        }
        let rows = rows_on_each(cluster, "cost_import_parts", TENANT, &import).await;
        assert_eq!(rows[..2], [row, row], "{name}");
    }

    // Two are too few for a quorum of three: the first read says so.
    let body = delivery("three", &hash, 5, 1000);
    let body = with(&body, json!({"mapping_version": 2}));
    let import = import_of(&on_a.create(TENANT, &body), 201);
    let direct = Direct {
        cluster,
        servers: &without_c.name,
        insert_quorum: 3,
    };
    let (batch, batch_text) = batch_on(&node_a.client, on_two).await;
    let refused = direct.receive(&import, &small, batch).await;
    assert!(
        matches!(
            refused,
            Err(CostError::Unavailable(ClaimError::NotOnEveryServer))
        ),
        "{refused:?}"
    );
    let sql = format!(
        "SELECT toString(count()) AS s FROM {}.{LINES}{SUFFIX} WHERE batch_id = '{batch_text}'",
        cluster.database
    );
    assert_eq!(texts(&node_a.client, &sql).await, ["0"]);
}
