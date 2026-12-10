//! `run_init` against a stub server: a statement whose answer was lost is
//! sent again, and an object that resend finds is the one the lost attempt
//! made.
//!
//! On the cluster, an `ON CLUSTER` statement can outlast the client's wait
//! while its distributed task still runs on every host. The resend then
//! finds the materialized view the first attempt made, and the server
//! answers `Code: 57` (`TABLE_ALREADY_EXISTS`).

#[path = "../../pulsus-clickhouse/tests/common/stub_server.rs"]
mod stub_server;

use std::time::Duration;

use pulsus_clickhouse::{ChClient, ChConnConfig, ChError, ChProto};
use pulsus_schema::{RenderCtx, SchemaError, rendered_statements};
use pulsus_schema_testkit::run_init;
use stub_server::{Mode, Reply, StubServer};

/// The version the stub answers `SELECT version()` with.
const VERSION: &str = "26.11.11.13";

async fn client(stub: &StubServer) -> ChClient {
    ChClient::new(ChConnConfig {
        server: stub.addr.ip().to_string(),
        http_port: stub.addr.port(),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 1,
        query_timeout: Duration::from_secs(10),
        ..ChConnConfig::default()
    })
    .await
    .expect("connect the stub")
}

/// The schema's statements, and the index of its first materialized view.
fn statements() -> (RenderCtx, Vec<String>, usize) {
    let ctx = RenderCtx::for_tests("resend", 7);
    let all = rendered_statements(&ctx);
    let view = all
        .iter()
        .position(|s| s.starts_with("CREATE MATERIALIZED VIEW"))
        .expect("the schema holds a materialized view");
    (ctx, all, view)
}

/// The stub's script: the version, then `replies` for the statement at
/// `at`, every other statement answered with success.
fn script(all: &[String], at: usize, replies: &[Reply]) -> Mode {
    let mut script = vec![Reply::Strings("v", vec![VERSION.to_string()])];
    for i in 0..all.len() {
        if i == at {
            script.extend(replies.iter().cloned());
        } else {
            script.push(Reply::Empty(Vec::new()));
        }
    }
    Mode::Script(script)
}

/// A materialized view whose first send is answered `TIMEOUT_EXCEEDED`
/// (159) and whose resend is answered `TABLE_ALREADY_EXISTS` (57), the query
/// log showing the first send made it, is made: `run_init` goes on to every
/// later statement, each sent once.
#[tokio::test(flavor = "multi_thread")]
async fn a_resend_that_finds_the_view_goes_on() {
    let (ctx, all, view) = statements();
    let mut row = 1u64.to_le_bytes().to_vec();
    row.extend_from_slice(&1u64.to_le_bytes());
    let made = Reply::Rows(vec![("hosts", "UInt64"), ("made", "UInt64")], row);
    let stub = StubServer::start(script(
        &all,
        view,
        &[
            Reply::Code(159),
            Reply::Code(57),
            Reply::Empty(Vec::new()),
            made,
        ],
    ));
    let c = client(&stub).await;
    let r = run_init(&c, &ctx).await;
    assert!(
        r.is_ok(),
        "the resend found the view the lost attempt made: {r:?}"
    );
    let sent = stub.requests();
    assert_eq!(
        sent.len(),
        1 + all.len() + 3,
        "the version, every statement once, the view's resend, and the log read"
    );
    assert_eq!(
        sent[1 + view],
        sent[2 + view],
        "the view is sent twice in a row"
    );
    let first = stub.recorded()[1 + view]
        .url_pairs()
        .into_iter()
        .find(|(k, _)| k == "query_id")
        .map(|(_, v)| v)
        .expect("the view's first send carries a query_id");
    assert!(
        sent[4 + view].contains(&format!("'{first}'")),
        "the log read asks about the first send, {first}: {}",
        sent[4 + view]
    );
}

/// A materialized view that exists before its first send is an error, as
/// applying the schema to a built database is.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_found_on_its_first_send_is_an_error() {
    let (ctx, all, view) = statements();
    let stub = StubServer::start(script(&all, view, &[Reply::Code(57)]));
    let c = client(&stub).await;
    let r = run_init(&c, &ctx).await;
    assert!(
        matches!(
            r,
            Err(SchemaError::Clickhouse(ChError::Server { code: 57, .. }))
        ),
        "{r:?}"
    );
    assert_eq!(
        stub.requests().len(),
        1 + view + 1,
        "nothing after the view is sent"
    );
}

/// On a cluster, a resend answered `TABLE_ALREADY_EXISTS` goes on only once
/// the record shows an earlier attempt made the view on every node: the
/// first read finds three rows, two of them from one node and none from
/// the third; the second finds one row from each of the three.
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_view_goes_on_once_every_node_shows_it_made() {
    let mut ctx = RenderCtx::for_tests("resend", 7);
    ctx.cluster = Some("pulsus_test_cluster".to_string());
    let all = rendered_statements(&ctx);
    let view = all
        .iter()
        .position(|s| s.starts_with("CREATE MATERIALIZED VIEW"))
        .expect("the schema holds a materialized view");
    // One row per log row: the cluster's node count, and the node.
    let made = |nodes: &[&str]| {
        let mut rows = Vec::new();
        for node in nodes {
            rows.extend_from_slice(&3u64.to_le_bytes());
            rows.push(u8::try_from(node.len()).expect("a short name"));
            rows.extend_from_slice(node.as_bytes());
        }
        Reply::Rows(vec![("hosts", "UInt64"), ("node", "String")], rows)
    };
    let stub = StubServer::start(script(
        &all,
        view,
        &[
            Reply::Code(159),
            Reply::Code(57),
            Reply::Empty(Vec::new()),
            made(&["n1", "n1", "n2"]),
            Reply::Empty(Vec::new()),
            made(&["n1", "n2", "n3"]),
        ],
    ));
    let c = client(&stub).await;
    let r = run_init(&c, &ctx).await;
    assert!(r.is_ok(), "every node shows the view made: {r:?}");
    let sent = stub.requests();
    let reads: Vec<&String> = sent
        .iter()
        .filter(|q| q.contains("system.query_log"))
        .collect();
    assert_eq!(
        reads.len(),
        2,
        "two rows from one node and none from another is not enough: {reads:?}"
    );
    assert!(
        reads[0].contains("clusterAllReplicas('pulsus_test_cluster', system.query_log)"),
        "the record is read on every node: {}",
        reads[0]
    );
}
