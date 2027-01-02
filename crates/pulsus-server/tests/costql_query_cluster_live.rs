//! Issue #1044: what something costs, asked of a PulsusDB at each of three
//! ClickHouse servers **A**, **B** and **C** of two shards, one of which may
//! lack lines.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`; the servers are reached the way
//! `read_cache_cluster_live.rs` reaches them.

#[path = "support/costql.rs"]
mod costql;
#[path = "support/costql_bills.rs"]
mod costql_bills;
#[path = "support/costql_cluster.rs"]
mod costql_cluster;
#[path = "support/costql_days.rs"]
mod costql_days;
#[path = "support/costql_pickers.rs"]
mod costql_pickers;
#[path = "support/costql_query.rs"]
mod costql_query;
#[path = "support/costql_tags.rs"]
mod costql_tags;
#[path = "support/costql_whole_bills.rs"]
mod costql_whole_bills;

use std::time::Duration;

use costql::{Server, envelope, run, texts, with};
use costql_bills::{Bill, IN_THE_FILE, state_of, two_months};
use costql_cluster::{Cluster, Node, copied};
use costql_days::{
    Books, HOUR, OF_DECEMBER, Source, amounts, complete_until, day, four_sources, sent, shown,
    written,
};
use costql_pickers::{
    NAMES, OF_EFFECTIVE, assert_lists, in_november, labels_with, store_beside, success,
    wait_for_source,
};
use costql_query::{
    DECEMBER, FIRST_QUERY, Ledger, NOVEMBER, OF_BOTH, Times, batch, body, get, path, questions,
    rows_read, said_of,
};
use costql_tags::{TENANTS, by_name, by_owner, by_plain_team, by_team, november, of_plain_team};
use costql_whole_bills::{
    asked_of_november, asked_of_revised, correction, revised, strays, without_december,
};
use serde_json::json;

const LINES: &str = "focus_rows_CostAndUsage";
const AT: Times = Times::At(DECEMBER);

/// A PulsusDB at `node` with every role, and with these settings.
fn spawn(cluster: &Cluster, port: u16, node: &Node, env: &[(&str, &str)]) -> Server {
    let roles = [("PULSUS_MODE", "all")];
    cluster.spawn_at(port, &node.address(), &[&roles[..], env].concat())
}

/// Stores 200 lines of GBP 1 each under this batch on `node`.
async fn store_200(cluster: &Cluster, node: &Node, number: u64) {
    let sql = format!(
        "INSERT INTO {}.{LINES} (tenant_id, source_id, batch_id, row_ordinal, BillingCurrency, \
         BilledCost, EffectiveCost, ChargePeriodStart, ChargePeriodEnd, BillingPeriodStart, \
         BillingPeriodEnd) SELECT 't3', 'gcp-main', toUUID('{}'), number, 'GBP', 1, 1, \
         {NOVEMBER}, {NOVEMBER} + 3600, {NOVEMBER}, {DECEMBER} FROM numbers(200)",
        cluster.database,
        batch(number)
    );
    run(&node.client, &sql).await;
}

/// T15.
#[tokio::test(flavor = "multi_thread")]
async fn every_server_gives_the_same_money() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
        return;
    }
    let port_a: u16 = 31_282;
    let port_b: u16 = 31_283;
    let port_c: u16 = 31_284;
    let limited_port: u16 = 31_285;
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_query_cluster_it")).await;
    let ledger = Ledger {
        database: &cluster.database,
        clients: &[&cluster.node_a.client, &cluster.node_b.client],
    };
    ledger.fill().await;
    ledger.register("t3", "gcp-main", "b1").await;
    copied(&cluster, LINES, &cluster.node_c).await;
    for node in cluster.nodes() {
        for table in ["cost_sources", "cost_manifests", "cost_publications"] {
            copied(&cluster, table, node).await;
        }
    }
    let servers = [
        spawn(&cluster, port_a, &cluster.node_a, &[]),
        spawn(&cluster, port_b, &cluster.node_b, &[]),
        spawn(&cluster, port_c, &cluster.node_c, &[]),
    ];

    for question in questions() {
        let path = path(&question.query, question.times);
        for (i, server) in servers.iter().enumerate() {
            for (tenant, series) in [("t1", &question.of_t1), ("t2", &question.of_t2)] {
                let reply = get(server.port, tenant, &path);
                let said = said_of(OF_BOTH, &question.query);
                assert_eq!(
                    (reply.status, reply.body),
                    (200, body(question.basis, question.times, series, &said)),
                    "{}, {tenant}, server {i}",
                    question.ctx
                );
            }
        }
    }

    // The limit of rows counts those of all servers together.
    let first = path(FIRST_QUERY, AT);
    let whole = get(port_a, "t1", &first);
    let of_both: [u64; 2] = rows_read(&cluster.node_a.client, &whole.query_id).await;
    let rows = of_both[0].max(of_both[1]);
    for (limit, status) in [(rows, 200), (rows - 1, 422)] {
        let setting = [("PULSUS_COST_MAX_ROWS_READ", limit.to_string())];
        let setting = setting
            .each_ref()
            .map(|(name, value)| (*name, value.as_str()));
        let limited = spawn(&cluster, limited_port, &cluster.node_a, &setting);
        let reply = get(limited.port, "t1", &first);
        assert_eq!(reply.status, status, "{limit} of {rows}: {}", reply.body);
        if status == 200 {
            assert_eq!(reply.body, whole.body);
        } else {
            assert!(reply.body.contains(&format!("more than {limit} rows")));
        }
    }

    // 400 lines, one server of the first shard without its 200.
    let (node_a, node_b, node_c) = (&cluster.node_a, &cluster.node_b, &cluster.node_c);
    let dates = [NOVEMBER, NOVEMBER + 3600];
    let total = path("sum(sum_over_time(costql:effective[30d]))", AT);
    let whole_sum = |amount: &'static str| {
        let series = [("", "GBP", vec![(DECEMBER, amount)])];
        let said = said_of(&["gcp-main"], "");
        (200, body("effective", AT, &series, &said))
    };
    let asked = |server: &Server| {
        let reply = get(server.port, "t3", &total);
        (reply.status, reply.body)
    };
    cluster.copying(LINES, node_c, "STOP").await;
    store_200(&cluster, node_a, 11).await;
    store_200(&cluster, node_b, 12).await;
    let batches = [batch(11), batch(12)];
    ledger
        .publish("t3", 1, "gcp-main", 1, &batches, dates)
        .await;
    for node in cluster.nodes() {
        copied(&cluster, "cost_publications", node).await;
    }
    tokio::time::sleep(Duration::from_secs(9)).await;
    for server in &servers {
        for _ in 0..4 {
            assert_eq!(asked(server), whole_sum("400.00"));
        }
    }

    // Both servers of that shard without lines that the other has.
    cluster.copying(LINES, node_a, "STOP").await;
    store_200(&cluster, node_c, 13).await;
    store_200(&cluster, node_a, 14).await;
    let batches = [batch(11), batch(12), batch(13), batch(14)];
    ledger
        .publish("t3", 2, "gcp-main", 1, &batches, dates)
        .await;
    for node in cluster.nodes() {
        copied(&cluster, "cost_publications", node).await;
    }
    tokio::time::sleep(Duration::from_secs(9)).await;
    let not_readable = envelope(
        "unavailable",
        "SOURCE_UNAVAILABLE: not every bill line can be read now; send it again",
    );
    for server in &servers {
        assert_eq!(asked(server), (503, not_readable.clone()));
        let list = get(server.port, "t3", &in_november("labels", &[OF_EFFECTIVE]));
        assert_eq!((list.status, list.body), (503, not_readable.clone()));
    }
    for node in [node_a, node_c] {
        cluster.copying(LINES, node, "START").await;
    }
    for node in [node_a, node_c] {
        copied(&cluster, LINES, node).await;
    }
    // A server's lag is measured each second.
    tokio::time::sleep(Duration::from_secs(3)).await;
    for server in &servers {
        assert_eq!(asked(server), whole_sum("800.00"));
    }

    // A shard of which no server can be reached: nothing listens at its
    // address.
    let (database, table) = (&cluster.database, format!("{LINES}_dist"));
    for sql in [
        format!("DROP TABLE {database}.{table} SYNC"),
        format!(
            "CREATE TABLE {database}.{table} AS \
             remote('127.0.0.1:9000,127.0.0.1:1', '{database}', '{LINES}')"
        ),
    ] {
        run(&node_b.client, &sql).await;
    }
    assert_eq!(asked(&servers[1]), (503, not_readable));
}

/// T17. A publication that one server of three has.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_copy_of_a_publication() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
        return;
    }
    let port_a: u16 = 31_306;
    let port_b: u16 = 31_307;
    let port_c: u16 = 31_308;
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_query_late_it")).await;
    let clients = [&cluster.node_a.client, &cluster.node_b.client];
    let books = four_sources();
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        books
            .store(&cluster.database, &clients, tenant, factor)
            .await;
    }
    copied(&cluster, LINES, &cluster.node_c).await;
    for node in cluster.nodes() {
        for table in ["cost_sources", "cost_manifests", "cost_publications"] {
            copied(&cluster, table, node).await;
        }
    }
    for node in [&cluster.node_a, &cluster.node_c] {
        cluster.copying("cost_publications", node, "STOP").await;
    }
    let third = sent("gcp-two", "B", day(33)).of(OF_DECEMBER);
    let late = Books {
        sources: books.sources.clone(),
        deliveries: vec![third.without_lines().at(day(33) + 14 * HOUR + 600)],
    };
    let on_b = [&cluster.node_b.client];
    for tenant in ["t1", "t2"] {
        late.store_deliveries(&cluster.database, &on_b, tenant, 1, 70)
            .await;
    }
    let servers = [
        spawn(&cluster, port_a, &cluster.node_a, &[]),
        spawn(&cluster, port_b, &cluster.node_b, &[]),
        spawn(&cluster, port_c, &cluster.node_c, &[]),
    ];
    let noon = Times::At(day(33) + 12 * HOUR);
    let total = path("sum(sum_over_time(costql:effective[84h]))", noon);
    let until = (written(day(2)), written(day(32) + 14 * HOUR));
    for (i, server) in servers.iter().enumerate() {
        for (tenant, pounds, dollars) in [("t1", "59.20", "56.00"), ("t2", "414.40", "392.00")] {
            let shown = shown(&get(server.port, tenant, &total));
            let found = &complete_until(&shown)["gcp-two"];
            assert_eq!(found.as_ref(), Some(&until), "{tenant}, server {i}");
            let expected = [("GBP", pounds), ("USD", dollars)]
                .map(|(currency, amount)| (currency.to_owned(), amount.to_owned()));
            assert_eq!(
                amounts(&shown, &["currency"]),
                expected,
                "{tenant}, server {i}"
            );
        }
    }
    for node in [&cluster.node_a, &cluster.node_c] {
        cluster.copying("cost_publications", node, "START").await;
    }
}

/// T11. Whole bills, a file with lines on both shards, and a correction that
/// one server of three has.
#[tokio::test(flavor = "multi_thread")]
async fn every_server_gives_the_same_bills() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
        return;
    }
    let port_a: u16 = 31_657;
    let port_b: u16 = 31_658;
    let port_c: u16 = 31_659;
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_query_bills_c_it")).await;
    let clients = [&cluster.node_a.client, &cluster.node_b.client];
    let database = &cluster.database;
    for (tenant, factor) in [("t1", 1), ("t2", 7)] {
        without_december()
            .store(database, &clients, tenant, factor)
            .await;
    }
    for ((tenant, factor), books) in [("e1", 1), ("e2", 7)].into_iter().zip(revised()) {
        books.store(database, &clients, tenant, factor).await;
        for sql in strays(database, tenant) {
            run(clients[0], &sql).await;
        }
    }
    let all_copied = async || {
        copied(&cluster, LINES, &cluster.node_c).await;
        for node in cluster.nodes() {
            for table in ["cost_sources", "cost_manifests", "cost_publications"] {
                copied(&cluster, table, node).await;
            }
        }
    };
    all_copied().await;
    let servers = [
        spawn(&cluster, port_a, &cluster.node_a, &[]),
        spawn(&cluster, port_b, &cluster.node_b, &[]),
        spawn(&cluster, port_c, &cluster.node_c, &[]),
    ];
    for server in &servers {
        for (tenant, factor, asked) in [
            ("t1", 1, asked_of_november()),
            ("t2", 7, asked_of_november()),
            ("e1", 1, asked_of_revised(false)),
            ("e2", 7, asked_of_revised(true)),
        ] {
            for asked in asked {
                asked.assert_answered(server.port, tenant, factor);
            }
        }
    }

    // A file of twelve parts, each of which goes to one shard.
    let of_file = Source::with("aws-main", &["C", "D"], json!({}));
    let november = path(
        "sum by (billing_account) (sum_over_time(costql:invoice[30d]))",
        AT,
    );
    for (tenant, costs, expected) in [
        ("f1", ["10", "20", "30"], ["240.00", "360.00"]),
        ("f2", ["70", "140", "210"], ["1680.00", "2520.00"]),
    ] {
        let server = &servers[0];
        let registered = server.register(tenant, &of_file.registration());
        assert_eq!(registered.status, 201, "{}", registered.body);
        server.with_manifest(tenant, "aws-main", 1, r#""revision""#);
        let bill = Bill::of_parts(vec![two_months(&costs).to_parquet(); 12], 3);
        let create = with(&bill.delivery("a file", &[1]), json!({"scope": ["a file"]}));
        let import = bill.send_of(server, tenant, "aws-main", &create);
        assert_eq!(server.commit(tenant, &import).status, 202);
        assert_eq!(state_of(&server.ended(tenant, &import)), "published");
        let sql = format!(
            "SELECT toString(bills) AS s FROM {database}.cost_publications \
             WHERE tenant_id = '{tenant}'"
        );
        assert_eq!(texts(clients[0], &sql).await, [IN_THE_FILE], "{tenant}");
        all_copied().await;
        let expected = [("C", expected[0]), ("D", expected[1])]
            .map(|(account, amount)| (account.to_owned(), amount.to_owned()));
        for server in &servers {
            let shown = shown(&get(server.port, tenant, &november));
            assert_eq!(amounts(&shown, &["billing_account"]), expected, "{tenant}");
        }
    }

    // A correction that is on one server alone.
    for node in [&cluster.node_a, &cluster.node_c] {
        cluster.copying("cost_publications", node, "STOP").await;
    }
    let on_b = [&cluster.node_b.client];
    for (tenant, factor, pounds, dollars) in
        [("t1", 1, "337.00", "30.50"), ("t2", 7, "2359.00", "213.50")]
    {
        correction()
            .store_deliveries(database, &on_b, tenant, factor, 200)
            .await;
        let expected = [("A", pounds), ("C", dollars)]
            .map(|(account, amount)| (account.to_owned(), amount.to_owned()));
        for server in &servers {
            let shown = shown(&get(server.port, tenant, &november));
            assert_eq!(amounts(&shown, &["billing_account"]), expected, "{tenant}");
        }
    }
    for node in [&cluster.node_a, &cluster.node_c] {
        cluster.copying("cost_publications", node, "START").await;
    }
}

/// T12. Tags and names.
#[tokio::test(flavor = "multi_thread")]
async fn every_server_gives_the_same_tags() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live two-shard cluster");
        return;
    }
    let port_a: u16 = 31_646;
    let port_b: u16 = 31_647;
    let port_c: u16 = 31_648;
    let cluster = Cluster::fresh(pulsus_testkit::test_db("pulsus_costql_query_tags_c_it")).await;
    let database = &cluster.database;
    let clients = [&cluster.node_a.client, &cluster.node_b.client];
    for tenant in &TENANTS[..2] {
        november()
            .store(database, &clients, tenant.name, tenant.factor)
            .await;
    }
    copied(&cluster, LINES, &cluster.node_c).await;
    for node in cluster.nodes() {
        for table in ["cost_sources", "cost_manifests", "cost_publications"] {
            copied(&cluster, table, node).await;
        }
    }
    let servers = [
        spawn(&cluster, port_a, &cluster.node_a, &[]),
        spawn(&cluster, port_b, &cluster.node_b, &[]),
        spawn(&cluster, port_c, &cluster.node_c, &[]),
    ];
    for asked in [
        by_team(),
        by_owner(),
        by_name(),
        by_plain_team(),
        of_plain_team(),
    ] {
        for (i, server) in servers.iter().enumerate() {
            for tenant in &TENANTS[..2] {
                let reply = get(server.port, tenant.name, &path(&asked.query, asked.times));
                let expected = (200, asked.answer(tenant));
                let ctx = format!("{}, {}, server {i}", asked.query, tenant.name);
                assert_eq!((reply.status, reply.body), expected, "{ctx}");
            }
        }
    }

    // The pickers.
    store_beside(database, clients[0]).await;
    copied(&cluster, LINES, &cluster.node_c).await;
    // A metric, on one shard alone.
    for sql in [
        "metric_series (org_id, day, fingerprint, metric_name, hours) \
         VALUES ('t1', '2026-11-10', 1, 'up', 16777215), ('t2', '2026-11-10', 1, 'up', 16777215)",
        "metric_labels (org_id, metric_name, fingerprint, labels) \
         VALUES ('t1', 'up', 1, '{\"job\":\"api\"}'), ('t2', 'up', 1, '{\"job\":\"api\"}')",
    ] {
        run(clients[1], &format!("INSERT INTO {database}.{sql}")).await;
    }
    let of_both = r#"{__name__=~"costql:effective|up",job="api"}"#;
    let all_clients = cluster.nodes().map(|node| &node.client);
    let mut requests = Vec::new();
    for server in &servers {
        for (tenant, teams, keys) in [
            ("t1", r#"["data","pay"]"#, &["enabled", "owner", "team"][..]),
            (
                "t2",
                r#"["data","ops","pay"]"#,
                &["enabled", "note", "owner", "team"],
            ),
        ] {
            wait_for_source(server.port, tenant).await;
            for (route, matches, data, statements) in [
                (
                    "label/__name__/values",
                    &[][..],
                    NAMES.replace(']', r#","up"]"#),
                    0,
                ),
                ("labels", &[OF_EFFECTIVE], labels_with(keys), 1),
                (
                    "label/team/values",
                    &[OF_EFFECTIVE],
                    teams.replace('[', r#"["(untagged)","#),
                    1,
                ),
                (
                    "label/U__tag_3a_team/values",
                    &[OF_EFFECTIVE],
                    teams.to_owned(),
                    1,
                ),
                (
                    "label/provider/values",
                    &[OF_EFFECTIVE, "costql:invoice"],
                    r#"["AWS","Google Cloud"]"#.to_owned(),
                    2,
                ),
                ("labels", &[of_both], labels_with(&["job"]), 1),
                (
                    "series",
                    &[of_both],
                    r#"[{"__name__":"up","job":"api"}]"#.to_owned(),
                    1,
                ),
            ] {
                let path = in_november(route, matches);
                let reply = get(server.port, tenant, &path);
                let expected = (200, success(&data));
                assert_eq!((reply.status, reply.body), expected, "{tenant}, {path}");
                requests.push((reply.query_id, statements));
            }
        }
    }
    assert_lists(&all_clients, &requests).await;
}
