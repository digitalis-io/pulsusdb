//! Issue #873, T8a and T8b: a `compare(…)` whose statement the database stops
//! because a field asked for by name holds a list or an object. The stop
//! comes before the first row or after some; either way the query gets that
//! refusal and no answer.

use super::explain_only_tests::{engine, instant};
use crate::logql::{ReadError, TooBroadReason};
use crate::metrics::stub_server::{Mode, Reply, StubServer};

const NOT_A_SINGLE_VALUE: &str = "compare() compares single values, and a field asked for by name holds a list \
     or an object. Ask for a value inside it, or write \"| json\" without names";

/// The `throwIf` of the database, and its refusal for memory.
const THROW_IF: i32 = 395;
const MEMORY: i32 = 241;

/// What the query of the thousand lines gets from a server that answers so.
async fn refusal(reply: Reply) -> ReadError {
    let stub = StubServer::start(Mode::Script(vec![reply]));
    let query = r#"compare({service="checkout"} | json [10m], status >= 500)"#;
    let answer = engine(&stub, false)
        .await
        .query(
            &pulsus_logql::parse(query).expect("parses"),
            &instant(1_767_191_400_000_000_000),
        )
        .await;
    assert_eq!(stub.requests().len(), 1, "one statement");
    answer.expect_err("no answer")
}

/// The columns of [`crate::logql::rows::CompareRow`] and the row of the
/// totals: 100 lines on one side, 900 on the other.
fn totals_then(code: i32) -> Reply {
    let columns = vec![
        ("place", "Int64"),
        ("label", "String"),
        ("value", "String"),
        ("gi", "UInt64"),
        ("selected", "UInt64"),
        ("others", "UInt64"),
    ];
    let mut row = 0i64.to_le_bytes().to_vec();
    // Two empty texts.
    row.extend_from_slice(&[0, 0]);
    for number in [0u64, 100, 900] {
        row.extend_from_slice(&number.to_le_bytes());
    }
    Reply::RowsThenException(columns, row, code)
}

fn is_out_of_memory(error: &ReadError) -> bool {
    matches!(
        error,
        ReadError::QueryTooBroad(TooBroadReason::LogqlReadMemory { .. })
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_before_the_first_row_is_the_refusal() {
    let stopped = refusal(Reply::Code(THROW_IF)).await;
    assert_eq!(stopped.to_string(), NOT_A_SINGLE_VALUE);
    let memory = refusal(Reply::Code(MEMORY)).await;
    assert!(is_out_of_memory(&memory), "{memory:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_after_some_rows_is_the_refusal() {
    let stopped = refusal(totals_then(THROW_IF)).await;
    assert_eq!(stopped.to_string(), NOT_A_SINGLE_VALUE);
    let memory = refusal(totals_then(MEMORY)).await;
    assert!(is_out_of_memory(&memory), "{memory:?}");
}
