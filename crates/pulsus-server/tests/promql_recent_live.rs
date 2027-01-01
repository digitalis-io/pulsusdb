//! Issue #917 part 1 (H1): instant queries answered from this server's
//! memory, through the binary. Two `pulsusdb` processes in mode `all` over
//! one database: **A** with `PULSUS_PEERS` naming only itself, so it keeps
//! a recent store and tries the memory route; **Z** without, so it answers
//! from ClickHouse. Pushes go to A. Each request goes to A then Z at one
//! fixed `time`, the bodies are compared byte for byte, A's
//! `pulsus_recent_requests_total` says which outcome it took, and each
//! server's statements are read from `system.query_log` by its
//! `X-Pulsus-Query-Id`.
//!
//! A's store vouches for nothing before its start plus 60 s, so a case
//! pushes only once A has been ready for 105 s, its samples stamped from
//! 40 s before the push, and asks with `lookback_delta=15s`.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test promql_recent_live \
//!     -- --test-threads 16
//! ```
//!
//! Nearly all of the run is the cases waiting for their stores to age. Each
//! has its own database, servers and ports, so with a thread for each they
//! wait together: about 6 minutes, the longest case, against 29 in turn.

#[path = "support/explain_only.rs"]
mod explain_only;
#[path = "support/live_db.rs"]
mod live_db;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

macro_rules! skip_unless_live {
    () => {
        if !should_run() {
            eprintln!(
                "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test"
            );
            return;
        }
    };
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis() as i64
}

// -- HTTP over loopback ---------------------------------------------------

struct Resp {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl Resp {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn decode_chunked(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rest = raw;
    loop {
        let Some(nl) = rest.windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let size_text = String::from_utf8_lossy(&rest[..nl]);
        let Ok(size) = usize::from_str_radix(size_text.split(';').next().unwrap_or("").trim(), 16)
        else {
            break;
        };
        rest = &rest[nl + 2..];
        if size == 0 || rest.len() < size {
            out.extend_from_slice(&rest[..size.min(rest.len())]);
            break;
        }
        out.extend_from_slice(&rest[..size]);
        rest = rest[size..].strip_prefix(b"\r\n").unwrap_or(&rest[size..]);
    }
    out
}

fn http(port: u16, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Resp {
    try_http(port, method, path, headers, body)
        .unwrap_or_else(|| panic!("{method} {path} on port {port}: no response"))
}

fn try_http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Option<Resp> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(120))).ok();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
        req.push_str(&format!("{name}: {value}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    let mut bytes = req.into_bytes();
    bytes.extend_from_slice(body);
    stream.write_all(&bytes).ok()?;
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).ok();
    let split = buf.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&buf[..split]).to_string();
    let raw = &buf[split + 4..];
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect();
    let chunked = headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("transfer-encoding") && v.eq_ignore_ascii_case("chunked")
    });
    let body = if chunked {
        decode_chunked(raw)
    } else {
        raw.to_vec()
    };
    Some(Resp {
        status,
        headers,
        body: String::from_utf8_lossy(&body).to_string(),
    })
}

fn encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn secs(ms: i64) -> String {
    format!("{}.{:03}", ms.div_euclid(1000), ms.rem_euclid(1000))
}

// -- servers --------------------------------------------------------------

struct Server {
    child: Child,
    port: u16,
    /// When `/ready` first answered 200.
    ready_ms: i64,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A's peer list: itself alone, at `peer_port`. A single entry runs
/// membership, so its listener binds that address.
fn self_only(peer_port: u16) -> [(&'static str, String); 2] {
    [
        ("PULSUS_PEERS", format!("a=127.0.0.1:{peer_port}")),
        ("PULSUS_PEER_SELF", "a".to_string()),
    ]
}

impl Server {
    fn spawn(port: u16, db: &live_db::ScopedDb, env: &[(&str, &str)]) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
        cmd.env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .env("PULSUS_MODE", "all")
            .env("PULSUS_CACHE_TTL", "1s")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
        for (name, value) in env {
            cmd.env(name, value);
        }
        let child = cmd.spawn().expect("spawn pulsusdb");
        let mut server = Server {
            child,
            port,
            ready_ms: 0,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if try_http(port, "GET", "/ready", &[], b"").map(|r| r.status) == Some(200) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "port {port}: /ready never reached 200"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        server.ready_ms = now_ms();
        server
    }

    /// A gauge or counter of `/metrics`, `0` when absent.
    fn metric(&self, name: &str) -> u64 {
        let body = http(self.port, "GET", "/metrics", &[], b"").body;
        body.lines()
            .find(|l| l.split_whitespace().next() == Some(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<f64>().ok())
            .map_or(0, |v| v as u64)
    }

    /// Every `pulsus_recent_requests_total` count, by outcome.
    fn outcomes(&self) -> Vec<(String, u64)> {
        OUTCOMES
            .iter()
            .map(|outcome| {
                (
                    outcome.to_string(),
                    self.metric(&format!(
                        "pulsus_recent_requests_total{{outcome=\"{outcome}\"}}"
                    )),
                )
            })
            .collect()
    }

    fn query(&self, query: &str, at: i64, extra: &str) -> Resp {
        let path = format!(
            "/api/v1/query?query={}&time={}&lookback_delta=15s{extra}",
            encode(query),
            secs(at)
        );
        http(self.port, "GET", &path, &[], b"")
    }
}

const OUTCOMES: [&str; 10] = [
    "served",
    "request",
    "peers",
    "shape",
    "rollup",
    "resolution",
    "incomplete",
    "busy",
    "over_limit",
    "error",
];

fn moved(before: &[(String, u64)], after: &[(String, u64)]) -> Vec<(String, u64)> {
    before
        .iter()
        .zip(after)
        .filter(|(b, a)| a.1 != b.1)
        .map(|(b, a)| (a.0.clone(), a.1 - b.1))
        .collect()
}

/// Waits until `now >= until`.
fn wait_until(until: i64) {
    let left = until - now_ms();
    if left > 0 {
        std::thread::sleep(Duration::from_millis(left as u64));
    }
}

// -- pushes ---------------------------------------------------------------

/// One float series of a remote write: its labels and its `(ms, value)`
/// samples.
type FloatSeries = (Vec<(String, String)>, Vec<(i64, f64)>);

fn remote_write(series: &[FloatSeries]) -> Vec<u8> {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries, WriteRequest};
    let req = WriteRequest {
        timeseries: series
            .iter()
            .map(|(labels, points)| TimeSeries {
                labels: labels
                    .iter()
                    .map(|(name, value)| Label {
                        name: name.clone(),
                        value: value.clone(),
                    })
                    .collect(),
                samples: points
                    .iter()
                    .map(|(time, value)| Sample {
                        value: *value,
                        timestamp: *time,
                    })
                    .collect(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .expect("snappy")
}

fn push(port: u16, body: &[u8]) {
    let response = http(
        port,
        "POST",
        "/api/v1/write",
        &[("Content-Type", "application/x-protobuf")],
        body,
    );
    assert!(
        response.status / 100 == 2,
        "push: {} {}",
        response.status,
        response.body
    );
}

fn labels(name: &str, extra: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out = vec![("__name__".to_string(), name.to_string())];
    out.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    out
}

/// One native-histogram sample at `at` with count `3 * count`.
fn push_histogram(port: u16, labels: Vec<(String, String)>, at: i64, count: u64) {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        BucketSpan, Histogram, HistogramCount, Label, TimeSeries, WriteRequest,
    };
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: labels
                .iter()
                .map(|(name, value)| Label {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
            histograms: vec![Histogram {
                count: Some(HistogramCount::Int(3 * count)),
                sum: 1.5 * count as f64,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(HistogramCount::Int(0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![count as i64, 0, 0],
                timestamp: at,
                ..Default::default()
            }],
            ..Default::default()
        }],
        ..Default::default()
    };
    let body = snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .expect("snappy");
    push(port, &body);
}

/// F-50: `m{job="j<i % 5>", i="<i>"}`, `i = 0..49`, counters
/// `(i + 1) * k * 0.1`, stamped `first + 5 s * k`, `k = 0..=last`.
fn f50(first: i64, last: i64) -> Vec<FloatSeries> {
    (0..50)
        .map(|i| {
            (
                labels(
                    "m",
                    &[
                        ("job", format!("j{}", i % 5).as_str()),
                        ("i", i.to_string().as_str()),
                    ],
                ),
                (0..=last)
                    .map(|k| (first + 5_000 * k, (i + 1) as f64 * k as f64 * 0.1))
                    .collect(),
            )
        })
        .collect()
}

/// Waits until both servers' label caches list `series` series.
fn settle(memory: &Server, plain: &Server, series: u64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (na, nz) = (
            memory.metric("pulsus_label_cache_series_count"),
            plain.metric("pulsus_label_cache_series_count"),
        );
        if na == series && nz == series {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the label caches never listed {series} series: A {na}, Z {nz}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

// -- the database ---------------------------------------------------------

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

async fn exec(connection: &ChClient, sql: &str) {
    connection
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The statements one request sent, by its `X-Pulsus-Query-Id`.
async fn statements_of(db: &str, id: &str) -> Vec<String> {
    let connection = client(db).await;
    exec(&connection, "SYSTEM FLUSH LOGS").await;
    connection
        .query_strings(
            &format!(
                "SELECT query AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{id}' \
             ORDER BY query_start_time_microseconds"
            ),
            &QuerySettings::new().set("log_comment", "t917-log"),
        )
        .await
        .expect("query_log")
}

fn query_id(response: &Resp) -> String {
    response
        .header("x-pulsus-query-id")
        .expect("an X-Pulsus-Query-Id")
        .to_string()
}

/// Stops the views of `views` and empties their tables, so nothing builds
/// a level while a case runs.
async fn stop_levels(db: &str, views: &[&str]) {
    let connection = client(db).await;
    for view in views {
        exec(&connection, &format!("SYSTEM WAIT VIEW {db}.{view}")).await;
        exec(&connection, &format!("SYSTEM STOP VIEW {db}.{view}")).await;
        let table = view.trim_end_matches("_mv");
        exec(&connection, &format!("TRUNCATE TABLE {db}.{table}")).await;
    }
}

/// Writes the 60 s level for `(from, to]` from the raw samples, 1,000 above
/// them, and one run row `(from, to]`.
async fn write_level(db: &str, from: i64, to: i64) {
    let connection = client(db).await;
    exec(
        &connection,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, \
             min, max, sum, count, inc, flags, built_at) \
             SELECT 0, org_id, fingerprint, (intDiv(unix_milli - 1, 60000) + 1) * 60000 AS te, \
             max(unix_milli), argMax(value, unix_milli) + 1000, min(value) + 1000, \
             max(value) + 1000, sum(value) + 1000, toUInt32(count()), \
             max(value) - min(value) + 1000, 0, {to} \
             FROM {db}.metric_samples WHERE unix_milli > {from} AND unix_milli <= {to} \
             GROUP BY org_id, fingerprint, te"
        ),
    )
    .await;
    exec(
        &connection,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_last, t_end) \
             VALUES (1, '', 0, {from}, {to})"
        ),
    )
    .await;
}

// -- the rig and the two assertions ---------------------------------------

struct Rig {
    memory: Server,
    plain: Server,
    db: live_db::ScopedDb,
}

/// A and Z over `db`, A with its own peer list at `a_peer_port` plus
/// `a_env`, Z with `z_env`; returns once A has been ready for 105 s.
fn rig(
    db: live_db::ScopedDb,
    a_port: u16,
    a_peer_port: u16,
    z_port: u16,
    a_env: &[(&str, &str)],
    z_env: &[(&str, &str)],
    wait_ms: i64,
) -> Rig {
    let own = self_only(a_peer_port);
    let mut env: Vec<(&str, &str)> = own.iter().map(|(k, v)| (*k, v.as_str())).collect();
    env.extend_from_slice(a_env);
    let memory = Server::spawn(a_port, &db, &env);
    let plain = Server::spawn(z_port, &db, z_env);
    wait_until(memory.ready_ms + wait_ms);
    Rig { memory, plain, db }
}

/// A and Z answer the same 200 body; A moved exactly `outcome` by 1; A sent
/// `a_sent` statements (`None`: as many as Z) and Z sent `z_sent`
/// (`None`: at least one). Returns A's body.
async fn assert_pair(
    rig: &Rig,
    query: &str,
    at: i64,
    extra: &str,
    outcome: &str,
    a_sent: Option<usize>,
    z_sent: Option<usize>,
) -> String {
    let before = rig.memory.outcomes();
    let ra = rig.memory.query(query, at, extra);
    let after = rig.memory.outcomes();
    let rz = rig.plain.query(query, at, extra);
    assert_eq!(ra.status, 200, "{query}: A {}", ra.body);
    assert_eq!(rz.status, 200, "{query}: Z {}", rz.body);
    assert!(
        ra.body == rz.body,
        "{query}: A and Z differ\nA: {}\nZ: {}",
        ra.body,
        rz.body
    );
    assert_eq!(
        moved(&before, &after),
        [(outcome.to_string(), 1)],
        "{query}: A's outcomes"
    );
    let za = statements_of(&rig.db, &query_id(&rz)).await.len();
    let aa = statements_of(&rig.db, &query_id(&ra)).await.len();
    match z_sent {
        Some(count) => assert_eq!(za, count, "{query}: Z's statements"),
        None => assert!(za >= 1, "{query}: Z sent none"),
    }
    assert_eq!(aa, a_sent.unwrap_or(za), "{query}: A's statements");
    ra.body
}

/// **served(query)**.
async fn served(rig: &Rig, query: &str, at: i64, extra: &str) -> String {
    assert_pair(rig, query, at, extra, "served", Some(0), None).await
}

/// `pulsus_recent_request_warnings_total`.
const WARNINGS: &str = "pulsus_recent_request_warnings_total";

/// **refused(query, limit)** (addendum r2): A answers `422 execution` with the
/// memory-limit message and sends no statement; Z answers; `over_limit`
/// +1 and one warning on A.
async fn refused(rig: &Rig, query: &str, at: i64, limit: u64) {
    let before = rig.memory.outcomes();
    let warned = rig.memory.metric(WARNINGS);
    let ra = rig.memory.query(query, at, "");
    let after = rig.memory.outcomes();
    let rz = rig.plain.query(query, at, "");
    assert_eq!(ra.status, 422, "{query}: A {}", ra.body);
    assert_eq!(rz.status, 200, "{query}: Z {}", rz.body);
    let body: serde_json::Value = serde_json::from_str(&ra.body).expect("a JSON body");
    assert_eq!(
        body,
        serde_json::json!({
            "status": "error",
            "errorType": "execution",
            "error": format!(
                "query needs more than {limit} bytes of memory (PULSUS_RECENT_REQUEST_LIMIT_BYTES)"
            ),
        }),
        "{query}: A's body"
    );
    assert_eq!(
        moved(&before, &after),
        [("over_limit".to_string(), 1)],
        "{query}: A's outcomes"
    );
    assert_eq!(
        rig.memory.metric(WARNINGS),
        warned + 1,
        "{query}: one warning"
    );
    let aa = statements_of(&rig.db, &query_id(&ra)).await.len();
    assert_eq!(aa, 0, "{query}: A's statements");
}

/// **declined(query, outcome, count)**; `count` `None` is Z's own count.
async fn declined(rig: &Rig, query: &str, at: i64, outcome: &str, count: Option<usize>) -> String {
    assert_pair(rig, query, at, "", outcome, count, count).await
}

/// The value of the series of `body` whose labels contain `needle`.
fn value_of(body: &str, needle: &str) -> String {
    let body_json: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    let result = body_json["data"]["result"]
        .as_array()
        .expect("a result array");
    let series = result
        .iter()
        .find(|s| s["metric"].to_string().contains(needle))
        .unwrap_or_else(|| panic!("no series with {needle} in {body}"));
    series["value"][1].as_str().expect("a value").to_string()
}

fn series_in(body: &str) -> usize {
    let body_json: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    body_json["data"]["result"]
        .as_array()
        .expect("a result array")
        .len()
}

const S1_QUERY: &str = "sum by (job) (rate(m[30s]))";
const WAIT_MS: i64 = 105_000;

/// The standard case: F-50 pushed to A at `T = now`, stamped `T - 40 s +
/// 5 s * k`, and both caches settled. Returns `T`.
fn load_f50(rig: &Rig, extra: &[FloatSeries]) -> i64 {
    let at = now_ms();
    let mut series = f50(at - 40_000, 8);
    series.extend_from_slice(extra);
    push(rig.memory.port, &remote_write(&series));
    settle(&rig.memory, &rig.plain, series.len() as u64);
    at
}

// -- the cases ------------------------------------------------------------

/// **S1**: the memory route answers what ClickHouse answers, with no
/// statement; Z sends exactly one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1_an_instant_query_is_served_from_memory() {
    skip_unless_live!();
    let a_port: u16 = 31_930;
    let a_peer_port: u16 = 31_011;
    let z_port: u16 = 31_931;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s1_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = load_f50(&rig, &[]);
    assert_pair(&rig, S1_QUERY, at, "", "served", Some(0), Some(1)).await;
    // Two plain readings paired, and the members kept: worked out in the
    // database without the memory, and by the evaluator over the memory's
    // samples with it.
    for (query, form) in [
        ("sum by (job) (100 * m / m offset 10s > 0)", "AS matched"),
        ("topk(2, m)", " AS kept,"),
    ] {
        assert_pair(&rig, query, at, "", "served", Some(0), Some(1)).await;
        let asked = rig.plain.query(query, at, "");
        let sent = statements_of(&rig.db, &query_id(&asked)).await;
        assert!(sent[0].contains(form), "{query}: {sent:?}");
    }
    // Issue #873: a comparison is worked out in the database alone, though the
    // memory has the samples of each of its arguments.
    let compared = "compare(count_over_time(m[30s]), count_over_time(m{job=\"j1\"}[30s]))";
    for query in [compared.to_string(), format!("{compared} * 1")] {
        let body = declined(&rig, &query, at, "shape", Some(1)).await;
        let selected = r#""__meta_type":"selection","job":"j1""#;
        assert_eq!(value_of(&body, selected), "1", "{query}: {body}");
    }
}

/// **S1b**: a cutting `limit` cuts the memory route's answer where it cuts
/// today's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1b_a_cutting_limit_cuts_the_same_series() {
    skip_unless_live!();
    let a_port: u16 = 31_932;
    let a_peer_port: u16 = 31_012;
    let z_port: u16 = 31_933;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s1b_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = load_f50(&rig, &[]);
    let body = served(&rig, S1_QUERY, at, "&limit=2").await;
    assert_eq!(series_in(&body), 2, "{body}");
    assert!(
        body.contains(r#""warnings":["results truncated due to limit"]"#),
        "{body}"
    );
}

/// **S2**: one sample pushed twice in two different pushes is one sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2_a_sample_pushed_twice_counts_once() {
    skip_unless_live!();
    let a_port: u16 = 31_934;
    let a_peer_port: u16 = 31_013;
    let z_port: u16 = 31_935;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s2_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = now_ms();
    for other in ["1", "2"] {
        push(
            rig.memory.port,
            &remote_write(&[
                (labels("r", &[("i", "0")]), vec![(at - 10_000, 7.0)]),
                (labels("r", &[("i", other)]), vec![(at - 10_000, 1.0)]),
            ]),
        );
    }
    settle(&rig.memory, &rig.plain, 3);
    let body = served(&rig, "count_over_time(r{i=\"0\"}[30s])", at, "").await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "1", "{body}");
}

/// **S4**: two values at one millisecond are two samples.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s4_two_values_at_one_millisecond_are_two_samples() {
    skip_unless_live!();
    let a_port: u16 = 31_936;
    let a_peer_port: u16 = 31_014;
    let z_port: u16 = 31_937;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s4_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = now_ms();
    for (value, other) in [(1.0, "1"), (2.0, "2")] {
        push(
            rig.memory.port,
            &remote_write(&[
                (labels("s", &[("i", "0")]), vec![(at - 10_000, value)]),
                (labels("s", &[("i", other)]), vec![(at - 10_000, 1.0)]),
            ]),
        );
    }
    settle(&rig.memory, &rig.plain, 3);
    let body = served(&rig, "count_over_time(s[30s])", at, "").await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "2", "{body}");
}

/// **S5**: the stale marker is held as its bits, so the series ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s5_the_stale_marker_ends_the_series() {
    skip_unless_live!();
    let a_port: u16 = 31_938;
    let a_peer_port: u16 = 31_015;
    let z_port: u16 = 31_939;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s5_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = now_ms();
    let stale: Vec<FloatSeries> = vec![(
        labels("stale_probe", &[("i", "0")]),
        (0..=8)
            .map(|step| {
                let value = if step == 8 {
                    f64::from_bits(0x7FF0_0000_0000_0002)
                } else {
                    step as f64
                };
                (at - 40_000 + 5_000 * step, value)
            })
            .collect(),
    )];
    let mut series = f50(at - 40_000, 8);
    series.extend(stale);
    push(rig.memory.port, &remote_write(&series));
    settle(&rig.memory, &rig.plain, 51);
    let body = served(&rig, "stale_probe", at, "").await;
    assert_eq!(series_in(&body), 0, "{body}");
}

/// **S6**: a float and a histogram at one millisecond read as the
/// histogram.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s6_the_histogram_wins_at_one_millisecond() {
    skip_unless_live!();
    let a_port: u16 = 31_940;
    let a_peer_port: u16 = 31_016;
    let z_port: u16 = 31_941;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s6_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = now_ms();
    push(
        rig.memory.port,
        &remote_write(&[(labels("hf", &[("i", "0")]), vec![(at - 10_000, 3.0)])]),
    );
    push_histogram(rig.memory.port, labels("hf", &[("i", "0")]), at - 10_000, 5);
    settle(&rig.memory, &rig.plain, 1);
    let body = served(&rig, "histogram_count(hf)", at, "").await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "15", "{body}");
}

/// **S12**: an instant query a rollup level serves declines (`rollup`) and
/// reads the level.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s12_a_query_a_level_serves_declines() {
    skip_unless_live!();
    let a_port: u16 = 31_942;
    let a_peer_port: u16 = 31_017;
    let z_port: u16 = 31_943;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s12_it")).await;
    live_db::drop_db(db.name()).await;
    {
        let connection = ChClient::new(live_db::conn_config("default"))
            .await
            .expect("connect");
        // One counter bucket: with the default five, `rate(m[1m])` cannot
        // read the 60 s level, and Z would answer from raw as A does.
        let ctx = pulsus_schema::RenderCtx {
            rollup_levels: vec![60],
            rollup_ranges: vec![60],
            rollup_counter_buckets: 1,
            ..pulsus_schema::RenderCtx::for_tests(db.name(), 7)
        };
        pulsus_schema_testkit::run_init(&connection, &ctx)
            .await
            .expect("build the schema with one level");
    }
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], 140_000);
    stop_levels(&rig.db, &["metric_samples_60s_mv"]).await;
    // A whole minute: a level is read only where the window ends on its
    // bucket ends.
    let at = now_ms().div_euclid(60_000) * 60_000;
    push(rig.memory.port, &remote_write(&f50(at - 110_000, 22)));
    settle(&rig.memory, &rig.plain, 50);
    write_level(&rig.db, at - 120_000, at - 60_000).await;
    let query = "sum(rate(m[1m]))";
    let before = rig.memory.outcomes();
    let ra = rig.memory.query(query, at, "");
    let after = rig.memory.outcomes();
    let rz = rig.plain.query(query, at, "");
    assert_eq!(ra.status, 200, "{}", ra.body);
    assert!(ra.body == rz.body, "A: {}\nZ: {}", ra.body, rz.body);
    assert_eq!(moved(&before, &after), [("rollup".to_string(), 1)]);
    let sa = statements_of(&rig.db, &query_id(&ra)).await;
    let sz = statements_of(&rig.db, &query_id(&rz)).await;
    assert_eq!(sa.len(), 1, "{sa:?}");
    assert_eq!(sz.len(), 1, "{sz:?}");
    assert!(sa[0].contains("metric_samples_60s"), "{}", sa[0]);
}

/// **S13a** (addendum r2): past the request limit after gathering, the
/// request is answered `422 execution`, with no statement and one
/// warning; Z answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s13a_past_the_limit_after_gathering_is_refused() {
    skip_unless_live!();
    let a_port: u16 = 31_944;
    let a_peer_port: u16 = 31_018;
    let z_port: u16 = 31_945;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s13a_it")).await;
    let rig = rig(
        db,
        a_port,
        a_peer_port,
        z_port,
        &[
            ("PULSUS_RECENT_REQUEST_WARN_BYTES", "1"),
            ("PULSUS_RECENT_REQUEST_LIMIT_BYTES", "1"),
        ],
        &[],
        WAIT_MS,
    );
    let at = load_f50(&rig, &[]);
    refused(&rig, S1_QUERY, at, 1).await;
}

/// **S13f** (addendum r2): a result past the warning threshold is served
/// from memory, with one warning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s13f_a_result_past_the_threshold_is_served() {
    skip_unless_live!();
    let a_port: u16 = 31_946;
    let a_peer_port: u16 = 31_019;
    let z_port: u16 = 31_947;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s13f_it")).await;
    let rig = rig(
        db,
        a_port,
        a_peer_port,
        z_port,
        &[("PULSUS_RECENT_REQUEST_WARN_BYTES", "65536")],
        &[],
        WAIT_MS,
    );
    let at = load_f50(&rig, &[]);
    let query = format!(
        "label_replace(m, \"pad\", \"{}\", \"\", \"\")",
        "x".repeat(4_000)
    );
    let warned = rig.memory.metric(WARNINGS);
    served(&rig, &query, at, "").await;
    assert_eq!(rig.memory.metric(WARNINGS), warned + 1, "one warning");
}

/// **S13g**: the default limit admits what S13a's refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s13g_the_default_limit_admits_the_query() {
    skip_unless_live!();
    let a_port: u16 = 31_948;
    let a_peer_port: u16 = 31_020;
    let z_port: u16 = 31_949;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s13g_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = load_f50(&rig, &[]);
    served(&rig, S1_QUERY, at, "").await;
}

/// **S14**: the memory route is not refused for `PULSUS_PROMQL_MAX_SAMPLES`:
/// Z refuses the query, A answers it as a server with the default budget
/// does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s14_the_memory_route_has_no_sample_budget() {
    skip_unless_live!();
    let a_port: u16 = 31_950;
    let a_peer_port: u16 = 31_021;
    let z_port: u16 = 31_951;
    let y_port: u16 = 31_952;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s14_it")).await;
    let small = [("PULSUS_PROMQL_MAX_SAMPLES", "10")];
    let rig = rig(db, a_port, a_peer_port, z_port, &small, &small, WAIT_MS);
    let default = Server::spawn(y_port, &rig.db, &[]);
    let at = now_ms();
    push(rig.memory.port, &remote_write(&f50(at - 40_000, 8)));
    settle(&rig.memory, &rig.plain, 50);
    settle(&rig.memory, &default, 50);
    let query = "sum_over_time(m[30s])";
    let before = rig.memory.outcomes();
    let ra = rig.memory.query(query, at, "");
    let after = rig.memory.outcomes();
    let rz = rig.plain.query(query, at, "");
    let ry = default.query(query, at, "");
    assert_eq!(rz.status, 422, "Z: {}", rz.body);
    assert!(rz.body.contains("query too broad"), "Z: {}", rz.body);
    assert_eq!(ra.status, 200, "A: {}", ra.body);
    assert!(ra.body == ry.body, "A: {}\nY: {}", ra.body, ry.body);
    assert_eq!(moved(&before, &after), [("served".to_string(), 1)]);
    assert_eq!(statements_of(&rig.db, &query_id(&ra)).await.len(), 0);
}

/// **S15**: a subquery and `info()` are served from memory (b10): A
/// answers `200` with Z's body and sends no statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s15_a_subquery_or_info_is_served() {
    skip_unless_live!();
    let a_port: u16 = 31_953;
    let a_peer_port: u16 = 31_022;
    let z_port: u16 = 31_954;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s15_it")).await;
    // `info()` is planned only with the experimental functions on.
    let exp = [("PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS", "true")];
    let rig = rig(db, a_port, a_peer_port, z_port, &exp, &exp, WAIT_MS);
    let at = load_f50(&rig, &[]);
    served(&rig, "max_over_time(sum(m)[30s:5s])", at, "").await;
    served(&rig, "info(m)", at, "").await;
}

/// **S16**: before its start plus 60 s the store vouches for nothing, so a
/// query reading that time declines (`incomplete`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s16_a_window_before_the_start_bound_declines() {
    skip_unless_live!();
    let a_port: u16 = 31_955;
    let a_peer_port: u16 = 31_023;
    let z_port: u16 = 31_956;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s16_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], 0);
    let at = now_ms();
    push(rig.plain.port, &remote_write(&f50(at - 40_000, 8)));
    settle(&rig.memory, &rig.plain, 50);
    declined(&rig, S1_QUERY, at, "incomplete", Some(1)).await;
}

// -- stage 2: range requests ----------------------------------------------

impl Server {
    /// A `query_range` request, with `extra` appended and `headers` sent.
    fn query_range(
        &self,
        query: &str,
        start: i64,
        end: i64,
        step_s: u32,
        extra: &str,
        headers: &[(&str, &str)],
    ) -> Resp {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step={step_s}{extra}",
            encode(query),
            secs(start),
            secs(end)
        );
        http(self.port, "GET", &path, headers, b"")
    }

    /// Every `pulsus_recent_range_requests_total` count, by outcome.
    fn range_outcomes(&self) -> Vec<(String, u64)> {
        OUTCOMES
            .iter()
            .map(|outcome| {
                (
                    outcome.to_string(),
                    self.metric(&format!(
                        "pulsus_recent_range_requests_total{{outcome=\"{outcome}\"}}"
                    )),
                )
            })
            .collect()
    }
}

/// The statements one request sent, by its `X-Pulsus-Query-Id`: each
/// initial statement that ended, in any terminal state, once the query log
/// stops changing.
async fn statement_count(db: &str, id: &str) -> usize {
    let connection = client(db).await;
    let sql = format!(
        "SELECT toString(count()) AS s FROM (SELECT query_id FROM system.query_log \
         WHERE log_comment = '{id}' AND is_initial_query AND type IN ('QueryFinish', \
         'ExceptionBeforeStart', 'ExceptionWhileProcessing') \
         GROUP BY query_id, query_start_time_microseconds)"
    );
    let mut previous: Option<usize> = None;
    for _ in 0..30 {
        exec(&connection, "SYSTEM FLUSH LOGS").await;
        let count: usize = connection
            .query_strings(&sql, &QuerySettings::new().set("log_comment", "t917-log"))
            .await
            .expect("query_log")
            .first()
            .and_then(|v| v.parse().ok())
            .expect("a count");
        if previous == Some(count) {
            return count;
        }
        previous = Some(count);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the query log never settled for {id}");
}

/// **Sr-http**: a range request is offered to the memory route through the
/// handler: served with no statement and `X-Pulsus-Recent: served`; with
/// `stats` or explain it is not offered, and says `request`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sr_http_a_range_request_is_served_from_memory() {
    skip_unless_live!();
    let a_port: u16 = 31_962;
    let a_peer_port: u16 = 31_024;
    let z_port: u16 = 31_963;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_srh_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let at = load_f50(&rig, &[]);
    let query = "sum by (job) (rate(m[20s]))";
    let before = rig.memory.range_outcomes();
    let ra = rig.memory.query_range(query, at - 20_000, at, 5, "", &[]);
    let after = rig.memory.range_outcomes();
    let rz = rig.plain.query_range(query, at - 20_000, at, 5, "", &[]);
    assert_eq!(ra.status, 200, "A: {}", ra.body);
    assert_eq!(rz.status, 200, "Z: {}", rz.body);
    assert!(ra.body == rz.body, "A: {}\nZ: {}", ra.body, rz.body);
    assert_eq!(ra.header("x-pulsus-recent"), Some("served"));
    assert_eq!(ra.header("x-pulsus-read-cache"), Some("bypass"));
    assert_eq!(moved(&before, &after), [("served".to_string(), 1)]);
    assert_eq!(statement_count(&rig.db, &query_id(&ra)).await, 0, "A");
    assert_eq!(statement_count(&rig.db, &query_id(&rz)).await, 1, "Z");
    for (extra, headers) in [
        ("&stats=all", &[][..]),
        ("", &[("X-Pulsus-Explain", "1")][..]),
    ] {
        let before = rig.memory.range_outcomes();
        let ra = rig
            .memory
            .query_range(query, at - 20_000, at, 5, extra, headers);
        let after = rig.memory.range_outcomes();
        let rz = rig
            .plain
            .query_range(query, at - 20_000, at, 5, extra, headers);
        assert_eq!(ra.status, 200, "A {extra} {headers:?}: {}", ra.body);
        assert_eq!(rz.status, 200, "Z {extra} {headers:?}: {}", rz.body);
        assert_eq!(
            ra.header("x-pulsus-recent"),
            Some("request"),
            "{extra} {headers:?}"
        );
        assert_eq!(
            moved(&before, &after),
            [("request".to_string(), 1)],
            "{extra} {headers:?}"
        );
        assert_eq!(statement_count(&rig.db, &query_id(&ra)).await, 1, "A");
        assert_eq!(statement_count(&rig.db, &query_id(&rz)).await, 1, "Z");
    }
    // Issue #914: explain-only on the same range names the memory route's
    // verdict and sends nothing.
    let only = [("X-Pulsus-Explain", "only")];
    let before = rig.memory.range_outcomes();
    let ro = rig.memory.query_range(query, at - 20_000, at, 5, "", &only);
    assert_eq!(
        rig.memory.range_outcomes(),
        before,
        "explain-only counts nothing"
    );
    let explained = explain_only::explain_of(ro.status, &ro.body);
    assert_eq!(explained["memory"], "candidate", "{explained}");
    assert_eq!(
        explain_only::undetermined(&explained)
            .first()
            .map(String::as_str),
        Some("memory: these statements are sent only if the memory route declines"),
        "{explained}"
    );
    assert!(!explain_only::listed(&explained).is_empty(), "{explained}");
    // A is the only member of its cluster: a miss asks no other member, so
    // the preview has no peer entry (S11-http has the multi-member case).
    assert_eq!(explained["read_cache"], "miss", "{explained}");
    assert!(
        !explain_only::undetermined(&explained)
            .iter()
            .any(|u| u == pulsus_read::metrics::read_cache::PEER_ENTRY),
        "A lists no other member: {explained}"
    );
    assert_eq!(ro.header("x-pulsus-recent"), None);
    assert_eq!(
        statement_count(&rig.db, &query_id(&ro)).await,
        0,
        "explain-only"
    );
    let ro = rig
        .memory
        .query_range(query, at - 20_000, at, 5, "&stats=all", &only);
    let explained = explain_only::explain_of(ro.status, &ro.body);
    assert_eq!(explained["memory"], "declined:request", "{explained}");
    assert!(
        !explain_only::undetermined(&explained)
            .iter()
            .any(|u| u.starts_with("memory:")),
        "{explained}"
    );
}

/// **Sr-kept**: a range request the read cache answers from kept points
/// alone evaluates nothing: no `X-Pulsus-Recent`, nothing counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sr_kept_a_fully_kept_answer_counts_nothing() {
    skip_unless_live!();
    let a_port: u16 = 31_964;
    let a_peer_port: u16 = 31_025;
    let z_port: u16 = 31_965;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_srk_it")).await;
    let rig = rig(db, a_port, a_peer_port, z_port, &[], &[], WAIT_MS);
    let t0 = load_f50(&rig, &[]);
    wait_until(t0 + 250_000);
    let first = rig.memory.query_range("m", t0 - 3_600_000, t0, 60, "", &[]);
    assert_eq!(first.status, 200, "{}", first.body);
    let before = rig.memory.range_outcomes();
    let ra = rig
        .memory
        .query_range("m", t0 - 3_600_000, t0, 60, "&stats=all", &[]);
    let after = rig.memory.range_outcomes();
    assert_eq!(ra.status, 200, "{}", ra.body);
    assert_eq!(ra.header("x-pulsus-read-cache"), Some("hit"));
    assert_eq!(ra.header("x-pulsus-recent"), None);
    assert_eq!(moved(&before, &after), [], "nothing counted");
    assert_eq!(statement_count(&rig.db, &query_id(&ra)).await, 0);
    // Issue #914: explain-only with `stats` on the covered range lists
    // nothing, as the plain request sends nothing (D13).
    let ro = rig.memory.query_range(
        "m",
        t0 - 3_600_000,
        t0,
        60,
        "&stats=all",
        &[("X-Pulsus-Explain", "only")],
    );
    let explained = explain_only::explain_of(ro.status, &ro.body);
    assert_eq!(explained["read_cache"], "covered", "{explained}");
    assert_eq!(explain_only::listed(&explained), Vec::new(), "{explained}");
}

/// **S14r**: a range evaluation from memory is not refused for
/// `PULSUS_PROMQL_MAX_SAMPLES`: Z refuses it, A answers it as a server with
/// the default budget does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s14r_a_range_from_memory_has_no_sample_budget() {
    skip_unless_live!();
    let a_port: u16 = 31_966;
    let a_peer_port: u16 = 31_026;
    let z_port: u16 = 31_967;
    let y_port: u16 = 31_968;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s14r_it")).await;
    let small = [("PULSUS_PROMQL_MAX_SAMPLES", "10")];
    let rig = rig(db, a_port, a_peer_port, z_port, &small, &small, WAIT_MS);
    let default = Server::spawn(y_port, &rig.db, &[]);
    let at = now_ms();
    push(rig.memory.port, &remote_write(&f50(at - 40_000, 8)));
    settle(&rig.memory, &rig.plain, 50);
    settle(&rig.memory, &default, 50);
    let query = "sum_over_time(m[30s])";
    let before = rig.memory.range_outcomes();
    let ra = rig.memory.query_range(query, at - 10_000, at, 5, "", &[]);
    let after = rig.memory.range_outcomes();
    let rz = rig.plain.query_range(query, at - 10_000, at, 5, "", &[]);
    let ry = default.query_range(query, at - 10_000, at, 5, "", &[]);
    assert_eq!(rz.status, 422, "Z: {}", rz.body);
    assert_eq!(ry.status, 200, "Y: {}", ry.body);
    assert_eq!(ra.status, 200, "A: {}", ra.body);
    assert!(ra.body == ry.body, "A: {}\nY: {}", ra.body, ry.body);
    assert_eq!(moved(&before, &after), [("served".to_string(), 1)]);
    assert_eq!(statement_count(&rig.db, &query_id(&rz)).await, 1, "Z");
    assert_eq!(statement_count(&rig.db, &query_id(&ry)).await, 1, "Y");
    assert_eq!(statement_count(&rig.db, &query_id(&ra)).await, 0, "A");
}
