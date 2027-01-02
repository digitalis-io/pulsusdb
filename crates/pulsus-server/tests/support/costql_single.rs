//! What the single-server suites of a bill's import share (issue #1043):
//! their PulsusDB, their client and what they read of an import's rows.

#![allow(dead_code)]

use std::time::{Duration, Instant};

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_clickhouse::ChClient;
use pulsus_costql::bill;

use super::costql::{Server, run, texts};
use super::live_db::{self, ScopedDb};

/// The delivery ID the cost agent makes for [`PUSH5`].
pub const DELIVERY: &str = "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687";
/// Its import for `t1` and for `t2`, computed outside the code.
pub const OF_T1: &str = "40c89f1246805bcf90c313cc3fb2e958-1";
pub const OF_T2: &str = "887ff0a44532cd7d975aaec567820c35-1";

pub const LINES: &str = "focus_rows_CostAndUsage";

/// A PulsusDB whose ClickHouse is at `address`, `host:port`.
pub fn spawn_at(port: u16, database: &ScopedDb, address: &str) -> Server {
    Server::spawn(
        port,
        &[
            ("CLICKHOUSE_SERVERS", address),
            ("CLICKHOUSE_DB", database.name()),
        ],
    )
}

pub fn clickhouse_address() -> String {
    format!("{}:{}", live_db::ch_host(), live_db::ch_http_port())
}

pub fn spawn(port: u16, database: &ScopedDb) -> Server {
    spawn_at(port, database, &clickhouse_address())
}

pub async fn client(database: &ScopedDb) -> ChClient {
    ChClient::new(live_db::conn_config(database.name()))
        .await
        .expect("connect to the test database")
}

pub fn tables(database: &ScopedDb) -> CatalogueTables {
    CatalogueTables {
        database: database.name().to_owned(),
        language: "cost",
        cluster: None,
        insert_quorum: 0,
        log_comment: None,
    }
}

/// What holds for every part of `import`, in SQL.
pub fn of_import(tenant: &str, import: &str) -> String {
    let (identity, attempt) = import.split_once('-').expect("an import's ID");
    format!("tenant_id = '{tenant}' AND identity = '{identity}' AND attempt = {attempt}")
}

/// The one value of `expression` over `rest`, as a text.
pub async fn value(client: &ChClient, expression: &str, rest: &str) -> String {
    let sql = format!("SELECT toString({expression}) AS s {rest}");
    texts(client, &sql).await.concat()
}

/// The lines stored under the batches that `import`'s parts name: how many,
/// and how many different ones.
pub async fn lines_held(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "(count(), uniqExact(row_ordinal))",
        &format!(
            "FROM {LINES} WHERE tenant_id = '{tenant}' \
             AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held})"
        ),
    )
    .await
}

/// The rows of `import` in `cost_import_parts`.
pub async fn part_rows(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "count()",
        &format!("FROM cost_import_parts WHERE {held}"),
    )
    .await
}

/// The SHA-256 of the digests of `import`'s lines, in order.
pub async fn content_hash(client: &ChClient, tenant: &str, import: &str) -> String {
    let held = of_import(tenant, import);
    value(
        client,
        "lower(hex(SHA256(arrayStringConcat(groupArray(digests)))))",
        &format!(
            "FROM (SELECT digests FROM cost_import_digests WHERE tenant_id = '{tenant}' \
             AND batch_id IN (SELECT batch_id FROM cost_import_parts WHERE {held}) \
             ORDER BY first_row)"
        ),
    )
    .await
}

/// Waits until the publication of `import` is stored, for 20 s. No request
/// asks for it: one that came meanwhile could start another try.
pub async fn wait_for_publication(client: &ChClient, tenant: &str, import: &str) {
    let held = of_import(tenant, import);
    let rows = format!("FROM cost_publications WHERE {held}");
    let deadline = Instant::now() + Duration::from_secs(20);
    while value(client, "count()", &rows).await != "1" {
        assert!(Instant::now() < deadline, "{import}: no publication");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub const LONG_AGO: &str = "toDateTime64('2020-01-01 00:00:00', 3, 'UTC')";

/// Puts an import of `delivery` there as if it had been created in 2020.
pub async fn put_old_import(
    client: &ChClient,
    tenant: &str,
    delivery: &serde_json::Value,
    quarantine_reason: &str,
) -> String {
    let content = delivery.to_string();
    let parsed = bill::delivery(content.as_bytes()).expect("a delivery");
    let identity = parsed.identity(tenant, "gcp-main");
    run(
        client,
        &format!(
            "INSERT INTO cost_imports SELECT '{tenant}', '{identity}', 1, 'gcp-main', '{}', \
             '{content}', '{quarantine_reason}', false, ['A','B'], {LONG_AGO}, 1",
            parsed.content_hash
        ),
    )
    .await;
    format!("{identity}-1")
}
