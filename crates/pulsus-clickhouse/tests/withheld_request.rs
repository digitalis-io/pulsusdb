//! Issue #914 (C1): a withholding client records exactly the request it
//! would send, and sends nothing. The same statement is sent once by an
//! ordinary client and once by the same client withholding; the recorded
//! body and URL parameters equal what the stub received, in order.
//!
//! No database: the stub is a std-thread server on an ephemeral loopback port
//! (`common/stub_server.rs`).

#[path = "common/stub_server.rs"]
mod stub_server;

use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChError, ChProto, QuerySettings};
use stub_server::{Mode, StubServer};

#[tokio::test(flavor = "multi_thread")]
async fn a_withheld_statement_is_the_request_the_client_sends() {
    let stub = StubServer::start(Mode::Code(60));
    let cfg = ChConnConfig {
        server: "127.0.0.1".to_string(),
        http_port: stub.addr.port(),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 1,
        query_timeout: Duration::from_secs(5),
        ..ChConnConfig::default()
    };
    let client = ChClient::new(cfg).await.expect("connect to the stub");
    let sql = "SELECT 'a??b' AS s";
    let settings = QuerySettings::new()
        .set("log_comment", "x")
        .set("max_memory_usage", 8192);

    let sent = client.query_strings(sql, &settings).await;
    assert!(
        matches!(sent, Err(ChError::Server { code: 60, .. })),
        "the ordinary client sends: {sent:?}"
    );
    let recorded = stub.recorded();
    assert_eq!(recorded.len(), 1, "one request sent: {recorded:?}");

    let client = client.withhold();
    let arrived = stub.arrived();
    let withheld = client.query_strings(sql, &settings).await;
    assert!(
        matches!(withheld, Err(ChError::NotSent)),
        "the withholding client sends nothing: {withheld:?}"
    );
    assert_eq!(stub.arrived(), arrived, "no request reached the stub");
    assert_eq!(stub.recorded().len(), 1, "no request reached the stub");

    let statements = client.withheld();
    assert_eq!(
        statements.len(),
        1,
        "one statement withheld: {statements:?}"
    );
    assert_eq!(statements[0].sql, recorded[0].body, "the body");
    assert_eq!(
        statements[0].params,
        recorded[0].url_pairs(),
        "every URL parameter, in order"
    );
}

/// Issue #956: the slow query log adds nothing to a request it records. The
/// same read is sent with a record in scope and without one; the two
/// requests have the same body and the same URL parameters, and neither
/// carries a `query_id`: the statement is named by the id the server
/// states.
#[tokio::test(flavor = "multi_thread")]
async fn a_record_adds_nothing_to_a_sent_request() {
    use std::sync::Arc;

    use pulsus_clickhouse::request_record::{RequestRecord, scope};

    let stub = StubServer::start(Mode::Code(60));
    let cfg = ChConnConfig {
        server: "127.0.0.1".to_string(),
        http_port: stub.addr.port(),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 1,
        query_timeout: Duration::from_secs(5),
        ..ChConnConfig::default()
    };
    let client = ChClient::new(cfg).await.expect("connect to the stub");
    let sql = "SELECT 'a' AS s";
    let settings = QuerySettings::new().set("log_comment", "x");

    let off = client.query_strings(sql, &settings).await;
    assert!(
        matches!(off, Err(ChError::Server { code: 60, .. })),
        "{off:?}"
    );
    let record = Arc::new(RequestRecord::new("request".to_string()));
    let on = scope(Arc::clone(&record), client.query_strings(sql, &settings)).await;
    assert!(
        matches!(on, Err(ChError::Server { code: 60, .. })),
        "{on:?}"
    );

    let recorded = stub.recorded();
    assert_eq!(recorded.len(), 2, "two requests sent: {recorded:?}");
    assert_eq!(recorded[1].body, recorded[0].body, "the statement text");
    assert_eq!(
        recorded[1].url_pairs(),
        recorded[0].url_pairs(),
        "every URL parameter, in order"
    );
    for r in &recorded {
        assert!(
            r.url_pairs().iter().all(|(k, _)| k != "query_id"),
            "no query_id: {:?}",
            r.url_pairs()
        );
    }
    let statements = record.notes().statements;
    assert_eq!(statements.len(), 1, "{statements:?}");
    assert_eq!(
        statements[0].query_id,
        stub_server::STUB_QUERY_ID,
        "the failed statement is named by the id the server stated"
    );
}
