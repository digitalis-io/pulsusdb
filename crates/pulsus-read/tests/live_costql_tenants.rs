//! Issue #1044: which tenants have a source of bills, as a server reads it
//! for a dashboard's pickers.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-read --test live_costql_tenants
//! ```

mod query_log_wait;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings};
use pulsus_read::languages::read_tenants;
use pulsus_schema::{DeliveryRetention, RenderCtx, rendered_statements};
use query_log_wait::settle_query_log;

async fn client(database: &str) -> ChClient {
    let config = ChConnConfig {
        server: std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_owned()),
        http_port: std::env::var("PULSUS_TEST_CH_HTTP_PORT")
            .ok()
            .and_then(|port| port.parse().ok())
            .unwrap_or(19123),
        database: database.to_owned(),
        proto: ChProto::Http,
        pool_size: 2,
        query_timeout: Duration::from_secs(20),
        ..ChConnConfig::default()
    };
    ChClient::new(config).await.expect("connect")
}

async fn run(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|error| panic!("{error}\n{sql}"));
}

/// T10b of query plan 5.
#[tokio::test]
async fn who_has_a_source() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    // The log has the statements of earlier runs too.
    let started = SystemTime::now().duration_since(UNIX_EPOCH);
    let started = started.expect("after 1970").as_micros();
    let bootstrap = client("default").await;
    let database = &pulsus_testkit::test_db("pulsus_read_it_costql_tenants");
    run(&bootstrap, &format!("DROP DATABASE IF EXISTS {database}")).await;
    run(&bootstrap, &format!("CREATE DATABASE {database}")).await;
    let client = client(database).await;
    let who = async || -> Vec<String> {
        let found = read_tenants(&client, database).await.expect("it is read");
        let of_cost = |source_table: &str| source_table == "cost_sources";
        assert!(found.iter().all(|found| of_cost(&found.source_table)));
        found.into_iter().map(|found| found.tenant_id).collect()
    };
    let sent = async |statements: u64| {
        let of_reads = format!(
            "log_comment = 'background:language-tenants' AND current_database = '{database}' \
             AND query_start_time_microseconds >= fromUnixTimestamp64Micro({started})"
        );
        settle_query_log(&[&client], &of_reads, statements).await;
        let sql = format!(
            "SELECT throwIf(uniqExact(query_id) != {statements}) FROM system.query_log \
             WHERE {of_reads}"
        );
        run(&client, &sql).await;
    };
    let nobody: [&str; 0] = [];
    assert_eq!(who().await, nobody);
    sent(1).await;

    let retention = DeliveryRetention {
        months: 1_200,
        revision_days: 90,
    };
    let params = RenderCtx {
        cost: Some(retention),
        ..RenderCtx::for_tests(database, 7)
    };
    let table = format!(" {database}.cost_sources");
    for statement in rendered_statements(&params) {
        if statement.contains(&table) {
            run(&client, &statement).await;
        }
    }
    assert_eq!(who().await, nobody);
    sent(3).await;

    for (tenant, source) in [("t1", "one"), ("t1", "two"), ("", "one")] {
        let sql = format!(
            "INSERT INTO {database}.cost_sources (tenant_id, source_id, sha256, content, \
             registered_at, claim_id) VALUES ('{tenant}', '{source}', 's', '{{}}', now(), 1)"
        );
        run(&client, &sql).await;
    }
    assert_eq!(who().await, ["", "t1"]);
    run(&bootstrap, &format!("DROP DATABASE IF EXISTS {database}")).await;
}
