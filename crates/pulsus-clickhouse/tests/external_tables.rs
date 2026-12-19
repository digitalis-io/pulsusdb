//! Issue #989 step P3a: a read that carries named external tables beside
//! its SQL, and a read that carries none.
//!
//! No database: the stub is a std-thread server on an ephemeral loopback
//! port (`common/stub_server.rs`), which records each request's method,
//! target, header lines and raw body.

#[path = "common/stub_server.rs"]
mod stub_server;

use std::future::poll_fn;
use std::pin::Pin;
use std::time::Duration;

use clickhouse::query::ExternalTable;
use futures::StreamExt;
use hyper::body::Body;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChError, ChProto, QuerySettings, Row, id_table};
use stub_server::{Mode, Recorded, Reply, StubServer};

#[derive(Row, serde::Serialize, serde::Deserialize, Debug)]
struct S {
    s: String,
}

fn config(stub: &StubServer) -> ChConnConfig {
    ChConnConfig {
        server: "127.0.0.1".to_string(),
        http_port: stub.addr.port(),
        database: "default".to_string(),
        proto: ChProto::Http,
        pool_size: 1,
        query_timeout: Duration::from_secs(5),
        ..ChConnConfig::default()
    }
}

async fn client(stub: &StubServer) -> ChClient {
    ChClient::new(config(stub))
        .await
        .expect("connect to the stub")
}

/// Three ID rows, the label lengths 9, 0 and 200.
fn three_rows() -> Vec<(u128, u64, String)> {
    vec![
        ((1u128 << 100) + 5, 1, r#"{"i":"a"}"#.to_string()),
        (9_100_001, 2, String::new()),
        (3, 3, "x".repeat(200)),
    ]
}

fn table(name: &str, rows: &[(u128, u64, String)]) -> ExternalTable {
    id_table::encode(|| rows.iter().map(|(fp, rank, l)| (*fp, *rank, l.as_str())))
        .into_table(name.to_string())
}

/// A statement of exactly `len` bytes: `head`, then a comment padded to
/// the length.
fn padded(head: &str, len: usize) -> String {
    let fill = len - head.len() - " /**/".len();
    let q = format!("{head} /*{}*/", "x".repeat(fill));
    assert_eq!(q.len(), len);
    q
}

fn strings(values: &[&str]) -> Reply {
    Reply::Strings("s", values.iter().map(|v| v.to_string()).collect())
}

async fn drain(client: &ChClient, sql: &str, tables: Vec<ExternalTable>) -> Vec<String> {
    let mut stream = client
        .query_stream_with_tables::<S>(sql, &QuerySettings::new(), tables)
        .await
        .expect("the read is sent");
    let mut out = Vec::new();
    while let Some(row) = stream.next().await {
        out.push(row.expect("a row").s);
    }
    out
}

/// The boundary a multipart request names in its `Content-Type`.
fn boundary(r: &Recorded) -> String {
    let ct = r.header("content-type").unwrap_or_default();
    let b = ct.strip_prefix("multipart/form-data; boundary=");
    assert!(b.is_some(), "a multipart Content-Type: {ct:?}");
    b.unwrap_or_default().to_string()
}

/// A multipart body's parts, in order: each part's `name` and its bytes.
fn parts(r: &Recorded) -> Vec<(String, Vec<u8>)> {
    let delim = format!("--{}", boundary(r)).into_bytes();
    let raw = &r.raw;
    let find = |from: usize, needle: &[u8]| {
        raw[from..]
            .windows(needle.len())
            .position(|w| w == needle)
            .map(|i| i + from)
    };
    let mut out = Vec::new();
    let mut at = find(0, &delim).expect("the first boundary");
    assert_eq!(at, 0, "the body starts at the first boundary");
    loop {
        at += delim.len();
        if raw[at..].starts_with(b"--") {
            assert_eq!(&raw[at..], b"--\r\n", "the closing line ends the body");
            return out;
        }
        let head_end = find(at, b"\r\n\r\n").expect("a part head") + 4;
        let head = String::from_utf8_lossy(&raw[at..head_end]).to_string();
        let name = head
            .split("name=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .expect("a part name")
            .to_string();
        let mut next_delim = b"\r\n".to_vec();
        next_delim.extend_from_slice(&delim);
        let end = find(head_end, &next_delim).expect("the next boundary");
        out.push((name, raw[head_end..end].to_vec()));
        at = end + 2;
    }
}

/// T-P3a-1: a request with tables is one frame per part, the table frame
/// is the encoder's own buffer, and the request parses back to the query
/// and each table, with the tables' URL pairs after today's.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_with_tables_is_one_frame_per_part_and_parses_back() {
    let rows = three_rows();
    let lhs = table("ids_lhs", &rows);
    let (lhs_ptr, lhs_len) = (lhs.data.as_ptr(), lhs.data.len());
    let rhs = table("ids_rhs", &[]);
    let mut body = clickhouse::_priv::multipart_body("SELECT 42".to_string(), vec![lhs, rhs])
        .expect("the body is built");
    let total = body.size_hint().exact().expect("an exact size hint");
    let mut remaining = total;
    let mut frames = Vec::new();
    while let Some(frame) = poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        let data = frame.expect("a frame").into_data().expect("a data frame");
        remaining -= data.len() as u64;
        assert_eq!(
            body.size_hint().exact(),
            Some(remaining),
            "the hint falls by frame {}'s length",
            frames.len()
        );
        frames.push(data);
    }
    assert_eq!(frames.len(), 7, "one frame per head, part and the close");
    assert_eq!(remaining, 0, "the hint was exact");
    let text = |i: usize| String::from_utf8_lossy(&frames[i]).to_string();
    assert!(text(0).contains("name=\"query\""), "{}", text(0));
    assert_eq!(&frames[1][..], b"SELECT 42", "the query");
    assert!(text(2).contains("name=\"ids_lhs\""), "{}", text(2));
    assert_eq!(frames[3].as_ptr(), lhs_ptr, "the encoder's buffer, moved");
    assert_eq!(frames[3].len(), lhs_len);
    assert!(text(4).contains("name=\"ids_rhs\""), "{}", text(4));
    assert!(frames[5].is_empty(), "ids_rhs has no rows");
    assert!(text(6).ends_with("--\r\n"), "{}", text(6));

    // The same tables, sent.
    let stub = StubServer::start(Mode::Script(vec![strings(&["a"]), strings(&["b"])]));
    let client = client(&stub).await;
    assert_eq!(drain(&client, "SELECT 42", Vec::new()).await, vec!["a"]);
    let lhs = table("ids_lhs", &rows);
    let lhs_bytes = lhs.data.to_vec();
    let rhs = table("ids_rhs", &[]);
    assert_eq!(drain(&client, "SELECT 42", vec![lhs, rhs]).await, vec!["b"]);
    let recorded = stub.recorded();
    assert_eq!(recorded.len(), 2, "{recorded:?}");
    let (plain, sent) = (&recorded[0], &recorded[1]);
    let b = boundary(sent);
    assert!(!b.is_empty(), "a boundary");
    assert_eq!(
        sent.header("content-length"),
        Some(sent.raw.len().to_string()),
        "Content-Length is the body's length"
    );
    let got = parts(sent);
    let names: Vec<&str> = got.iter().map(|(n, _)| n.as_str()).collect();
    assert_eq!(names, ["query", "ids_lhs", "ids_rhs"]);
    assert_eq!(got[0].1, b"SELECT 42");
    assert_eq!(got[1].1, lhs_bytes);
    assert!(got[2].1.is_empty());
    let mut want = plain.url_pairs();
    for name in ["ids_lhs", "ids_rhs"] {
        want.push((format!("{name}_structure"), id_table::STRUCTURE.to_string()));
        want.push((format!("{name}_format"), "RowBinary".to_string()));
    }
    assert_eq!(sent.url_pairs(), want, "today's pairs, then each table's");
}

/// T-P3a-4: a withheld read with a table lists exactly the URL pairs the
/// sent read carries, in order, the table's two last; it sends nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_withheld_read_with_tables_lists_the_pairs_it_would_send() {
    let stub = StubServer::start(Mode::Script(vec![strings(&["a"])]));
    let client = client(&stub).await;
    let rows = three_rows();
    let sql = "SELECT s FROM t WHERE x IN (SELECT fp FROM ids_a)";
    assert_eq!(
        drain(&client, sql, vec![table("ids_a", &rows)]).await,
        vec!["a"]
    );
    let recorded = stub.recorded();
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    let received = recorded[0].url_pairs();

    let client = client.withhold();
    let arrived = stub.arrived();
    let withheld = client
        .query_stream_with_tables::<S>(sql, &QuerySettings::new(), vec![table("ids_a", &rows)])
        .await
        .err();
    assert!(matches!(withheld, Some(ChError::NotSent)), "{withheld:?}");
    assert_eq!(stub.arrived(), arrived, "nothing reached the stub");
    let statements = client.withheld();
    assert_eq!(statements.len(), 1, "{statements:?}");
    assert_eq!(statements[0].params, received, "every pair, in order");
    let n = statements[0].params.len();
    assert!(n >= 2, "{:?}", statements[0].params);
    assert_eq!(
        statements[0].params[n - 2..],
        [
            (
                "ids_a_structure".to_string(),
                id_table::STRUCTURE.to_string()
            ),
            ("ids_a_format".to_string(), "RowBinary".to_string()),
        ],
        "the table's two pairs, last"
    );
    assert!(
        statements[0]
            .params
            .iter()
            .all(|(k, _)| !k.ends_with("_bytes")),
        "{:?}",
        statements[0].params
    );
    let sent = parts(&recorded[0]);
    assert_eq!(sent[0].0, "query");
    assert_eq!(
        statements[0].sql.as_bytes(),
        &sent[0].1[..],
        "the query part"
    );
}

/// T-P3a-5: a read without tables is the request the base sends, byte for
/// byte: the method, the target, every header line and the body, for a
/// short query and a 200,000-byte one.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_without_tables_is_the_base_request() {
    let stub = StubServer::start(Mode::Code(60));
    let client = client(&stub).await;
    let long = padded("SELECT 42", 200_000);
    for sql in ["SELECT 42", long.as_str()] {
        let r = client.query_strings(sql, &QuerySettings::new()).await;
        assert!(matches!(r, Err(ChError::Server { code: 60, .. })), "{r:?}");
    }
    let recorded = stub.recorded();
    assert_eq!(recorded.len(), 2, "{recorded:?}");
    let host = format!("127.0.0.1:{}", stub.addr.port());
    let agent = format!(
        "clickhouse-rs/0.15.1 (lv:rust/1.89.0; os:{})",
        std::env::consts::OS
    );
    for (r, sql) in recorded.iter().zip(["SELECT 42", long.as_str()]) {
        let headers = vec![
            format!("user-agent: {agent}"),
            "x-clickhouse-user: default".to_string(),
            format!("content-length: {}", sql.len()),
            format!("host: {host}"),
        ];
        assert_eq!(r.method, "POST");
        assert_eq!(
            r.target,
            "/?default_format=RowBinaryWithNamesAndTypes&database=default&compress=1\
             &max_execution_time=5.000&network_compression_method=lz4"
        );
        assert_eq!(r.headers, headers);
        assert_eq!(r.raw, sql.as_bytes(), "the body is the SQL");
    }
}

/// T-P3a-6: with tables, a finished query longer than the cap is refused
/// before anything is sent, sent or withheld; the cap is on the finished
/// text, so `??` counts once.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_too_long_for_tables_is_refused_before_sending() {
    let stub = StubServer::start(Mode::Script(vec![
        strings(&["a", "b"]),
        strings(&["c"]),
        strings(&["d"]),
    ]));
    let client = client(&stub).await;
    let withholding = ChClient::new(config(&stub))
        .await
        .expect("connect to the stub")
        .withhold();
    let rows = three_rows();
    assert_eq!(
        drain(&client, "SELECT 42", vec![table("ids_a", &rows)]).await,
        vec!["a", "b"],
        "the control read, drained"
    );

    let over = padded("SELECT 42", 131_073);
    let arrived = stub.arrived();
    let sent = client
        .query_stream_with_tables::<S>(&over, &QuerySettings::new(), vec![table("ids_a", &rows)])
        .await
        .err();
    assert!(
        matches!(sent, Some(ChError::TableQueryTooLong { len: 131_073 })),
        "{sent:?}"
    );
    assert_eq!(stub.arrived(), arrived, "nothing sent");
    let withheld = withholding
        .query_stream_with_tables::<S>(&over, &QuerySettings::new(), vec![table("ids_a", &rows)])
        .await
        .err();
    assert!(
        matches!(withheld, Some(ChError::TableQueryTooLong { len: 131_073 })),
        "{withheld:?}"
    );
    assert_eq!(stub.arrived(), arrived, "nothing sent");
    assert!(withholding.withheld().is_empty(), "nothing recorded");

    // 131,074 input bytes holding `??` twice: 131,072 finished.
    let at_cap = padded("SELECT '??', '??'", 131_074);
    assert_eq!(
        drain(&client, &at_cap, vec![table("ids_a", &rows)]).await,
        vec!["c"],
        "the finished text is at the cap, and is sent"
    );
    assert_eq!(stub.arrived(), arrived + 1, "it arrived");
    let last = stub.recorded().pop().expect("the read");
    assert_eq!(parts(&last)[0].1.len(), 131_072, "the finished query");
}

/// T-P3a-7: the multipart boundary inside the query, or inside a table's
/// bytes, is refused before anything is sent, sent or withheld.
#[tokio::test(flavor = "multi_thread")]
async fn the_boundary_inside_a_query_or_a_table_is_refused_before_sending() {
    let stub = StubServer::start(Mode::Script(vec![strings(&["a"])]));
    let client = client(&stub).await;
    let withholding = ChClient::new(config(&stub))
        .await
        .expect("connect to the stub")
        .withhold();
    let rows = three_rows();
    assert_eq!(
        drain(&client, "SELECT 42", vec![table("ids_a", &rows)]).await,
        vec!["a"]
    );
    let b = boundary(&stub.recorded()[0]);

    let in_query = format!("SELECT '{b}' AS s");
    let mut with_b = three_rows();
    with_b[1].2 = format!("label {b} label");
    let cases = [
        (in_query.clone(), vec![table("ids_a", &rows)]),
        (
            "SELECT 42".to_string(),
            vec![table("ids_a", &rows), table("ids_b", &with_b)],
        ),
    ];
    let arrived = stub.arrived();
    for (sql, tables) in cases {
        for c in [&client, &withholding] {
            let r = c
                .query_stream_with_tables::<S>(&sql, &QuerySettings::new(), tables.clone())
                .await
                .err();
            assert!(
                matches!(&r, Some(ChError::Decode(m)) if m.contains("invalid params")),
                "{r:?}"
            );
            assert_eq!(stub.arrived(), arrived, "nothing sent");
        }
    }
    assert!(withholding.withheld().is_empty(), "nothing recorded");
}
