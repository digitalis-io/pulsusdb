//! Live, issue #989 step P3a, T-P3a-3: a read carrying an ID table as an
//! external table returns the table's rows bit-exact, with the query as
//! written and with the query padded so its finished text is exactly the
//! cap of a request with tables.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`, over the two-node fixture's
//! `PULSUS_TEST_CH_SHARD1_*` endpoint. It creates nothing on the server.

#[path = "common/two_nodes.rs"]
mod two_nodes;

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pulsus_clickhouse::{ChClient, ChPool, QuerySettings, Row, TABLE_QUERY_TEXT_MAX, id_table};
use two_nodes::{base_config, shard1};

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
struct IdRow {
    fp: u128,
    rank: u64,
    labels: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn an_id_table_round_trips_bit_exact_up_to_the_cap() {
    if !pulsus_testkit::live_clickhouse_enabled() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test");
        return;
    }
    let pool = ChPool::connect(base_config(vec![shard1()]))
        .await
        .expect("connect");
    let client = ChClient::from_shared_pool(Arc::new(pool), Duration::from_secs(10));
    let want = vec![
        IdRow {
            fp: (1u128 << 100) + 5,
            rank: 1,
            labels: r#"{"i":"a"}"#.to_string(),
        },
        IdRow {
            fp: 9_100_001,
            rank: 2,
            labels: String::new(),
        },
        IdRow {
            fp: 3,
            rank: 3,
            labels: "x".repeat(200),
        },
    ];
    let sql = "SELECT fp, rank, labels FROM ids_a ORDER BY rank";
    let fill = TABLE_QUERY_TEXT_MAX - sql.len() - " /**/".len();
    let at_cap = format!("{sql} /*{}*/", "x".repeat(fill));
    assert_eq!(at_cap.len(), 131_072);
    for q in [sql.to_string(), at_cap] {
        let table = id_table::encode(|| want.iter().map(|r| (r.fp, r.rank, r.labels.as_str())))
            .into_table("ids_a".to_string());
        let got = match client
            .query_stream_with_tables::<IdRow>(&q, &QuerySettings::new(), vec![table])
            .await
        {
            Ok(mut stream) => {
                let mut rows = Vec::new();
                while let Some(row) = stream.next().await {
                    rows.push(row.map_err(|e| e.to_string()));
                }
                rows.into_iter().collect::<Result<Vec<_>, _>>()
            }
            Err(e) => Err(e.to_string()),
        };
        assert_eq!(got.as_ref(), Ok(&want), "a query of {} bytes", q.len());
    }
}
