//! Issue #990: the rows of a statement stop coming once its request is told
//! to stop, and what it sends and is sent is freed for whom it was allocated.
//! A binary of its own for that: the allocator serves the whole process.
//!
//! No database: the stub is a std-thread server on an ephemeral loopback port
//! (`common/stub_server.rs`).

#[path = "common/stub_server.rs"]
mod stub_server;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::request_memory::{self, Requests};
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, QuerySettings, id_table};
use stub_server::{Mode, Reply, StubServer};

#[global_allocator]
static ALLOCATOR: pulsus_meter::Counting = pulsus_meter::Counting;

#[derive(Debug, clickhouse::Row, serde::Serialize, serde::Deserialize)]
struct Line {
    line: String,
}

const LINES: usize = 1000;
const LINE_BYTES: usize = 100;

async fn client(stub: &StubServer) -> ChClient {
    let config = ChConnConfig {
        server: "127.0.0.1".to_string(),
        http_port: stub.addr.port(),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 1,
        query_timeout: Duration::from_secs(5),
        ..ChConnConfig::default()
    };
    ChClient::new(config).await.expect("connect to the stub")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_request_gets_no_rows_of_a_next_block() {
    // About 39 rows a block, all here after the first.
    const BLOCK: usize = 4_000;
    let all = vec!["x".repeat(LINE_BYTES); LINES];
    let blocks = Reply::Blocks("line", all, BLOCK);
    let stub = StubServer::start(Mode::Script(vec![blocks]));
    let client = client(&stub).await;
    let request = Requests::default().enter("/q", "id");
    let settings = QuerySettings::new();
    request_memory::scope(Arc::clone(&request), async {
        let rows = client.query_stream::<Line>("SELECT line", &settings);
        let mut rows = rows.await.expect("sent");
        assert!(rows.next().await.is_some());
        request.stop();
        let mut more = 0;
        while let std::task::Poll::Ready(row) = futures::poll!(rows.next()) {
            assert!(row.is_some_and(|row| row.is_ok()), "it ended");
            more += 1;
        }
        assert!(more <= BLOCK / LINE_BYTES, "{more} rows more");
        // Not only because the next block was still on its way.
        let more = tokio::time::timeout(Duration::from_millis(200), rows.next());
        assert!(more.await.is_err(), "a row of a next block");
    })
    .await;
}

/// What is left on the count of a request that sent `sql`, with a table of
/// `ids` rows if any, and read `read` rows of `answer`, and the least it counted while the rows were kept.
async fn left_by(sql: &str, ids: usize, answer: Vec<String>, read: usize) -> (i64, i64) {
    let stub = StubServer::start(Mode::Script(vec![Reply::Strings("line", answer)]));
    let client = client(&stub).await;
    let request = Requests::default().enter("/q", "id");
    let meter = request.handle();
    let settings = QuerySettings::new();
    let kept = request_memory::scope(request, async {
        let tables = match ids {
            0 => Vec::new(),
            some => {
                let rows = || (0..some).map(|id| (id as u128, 1, "a label's text, repeated"));
                vec![id_table::encode(rows).into_table("ids".into())]
            }
        };
        let rows = client.query_stream_with_tables::<Line>(sql, &settings, tables);
        let rows = rows.await.expect("sent").take(read);
        let rows: Vec<_> = rows.collect().await;
        assert!(rows.iter().all(Result::is_ok));
        // Another scope, so the thread tells what it has not told yet.
        let kept = pulsus_meter::outside(|| meter.signed());
        drop(rows);
        kept
    });
    let kept = kept.await;
    // The connection's task frees the text once it is sent.
    for _ in 0..200 {
        if meter.signed().unsigned_abs() < FEW {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    (meter.signed(), kept)
}

/// What a request may leave here: its part of a new connection.
const FEW: u64 = 64 << 10;
const MANY: usize = 4 << 20;

/// Text that does not compress, so that as much arrives as is kept.
fn noise(mut state: u32, bytes: usize) -> String {
    let mut letter = || {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        char::from(b'!' + (state >> 24) as u8 % 90)
    };
    (0..bytes).map(|_| letter()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_text_of_a_statement_leaves_nothing_once_it_is_sent() {
    let sql = format!("SELECT line -- {}", "x".repeat(MANY));
    let (left, _) = left_by(&sql, 0, vec!["one".into()], 2).await;
    assert!(left.unsigned_abs() < FEW, "{left}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_sent_with_a_statement_leaves_nothing_once_it_is_sent() {
    let ids = MANY / 40;
    let (left, _) = left_by("SELECT line FROM ids", ids, vec!["one".into()], 2).await;
    assert!(left.unsigned_abs() < FEW, "{left}");
}

/// The bytes still in the connection's hands are not the request's to free.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_dropped_half_way_leaves_nothing() {
    for seed in 0..8 {
        let answer = (1..=64).map(|part| noise(seed * 64 + part, MANY / 64));
        let (left, _) = left_by("SELECT line", 0, answer.collect(), 1).await;
        assert!(left.unsigned_abs() < FEW, "{left}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bytes_of_an_answer_are_the_connections_and_its_rows_the_requests() {
    let answer: Vec<_> = (1..=4).map(|seed| noise(seed, MANY / 4)).collect();
    let (left, kept) = left_by("SELECT line", 0, answer, 9).await;
    assert!(kept >= (MANY as u64 - FEW) as i64, "{kept}");
    assert!(left.unsigned_abs() < FEW, "{left}");
}
