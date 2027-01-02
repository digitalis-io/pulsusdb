//! Issue #917 part 2 (H3): instant queries answered from the memory of
//! every server `PULSUS_PEERS` lists, through the binary. Three `pulsusdb`
//! processes in mode `all` over one database, **A**, **B** and **C**, each
//! with the same three-entry `PULSUS_PEERS` and its own `PULSUS_PEER_SELF`;
//! and **Z** without `PULSUS_PEERS`, which
//! answers from ClickHouse. Each request goes to A then Z at one fixed
//! `time`, the bodies are compared byte for byte, A's
//! `pulsus_recent_requests_total` says which outcome it took, and each
//! server's statements are read from `system.query_log` by its
//! `X-Pulsus-Query-Id`.
//!
//! Each store vouches for nothing before its start plus 60 s, so a case
//! pushes only once every server has been ready for 105 s.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test promql_recent_cluster_live
//! ```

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

impl Server {
    /// [`Server::launch`], then [`Server::wait_ready`].
    fn spawn(port: u16, db: &live_db::ScopedDb, env: &[(String, String)]) -> Self {
        let mut server = Self::launch(port, db, env);
        Self::wait_ready(&mut [&mut server]);
        server
    }

    /// Starts the process and returns at once: a member of a cluster is
    /// ready only once the others list it, so a rig launches every server
    /// before it waits.
    fn launch(port: u16, db: &live_db::ScopedDb, env: &[(String, String)]) -> Self {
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
        Server {
            child,
            port,
            ready_ms: 0,
        }
    }

    /// Waits until every one of `servers` answers `/ready` 200 (60 s), and
    /// records when each first did.
    fn wait_ready(servers: &mut [&mut Server]) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while servers.iter().any(|s| s.ready_ms == 0) {
            for s in servers.iter_mut().filter(|server| server.ready_ms == 0) {
                if try_http(s.port, "GET", "/ready", &[], b"").map(|r| r.status) == Some(200) {
                    s.ready_ms = now_ms();
                }
            }
            let waiting: Vec<u16> = servers
                .iter()
                .filter(|s| s.ready_ms == 0)
                .map(|s| s.port)
                .collect();
            assert!(
                Instant::now() < deadline,
                "ports {waiting:?}: /ready never reached 200"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// A gauge or counter of `/metrics` whose labels include every pair of
    /// `labels`; `0` when absent.
    fn metric(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let body = http(self.port, "GET", "/metrics", &[], b"").body;
        body.lines()
            .filter_map(|l| l.rsplit_once(' '))
            .find(|(series, _)| {
                let (listed, rest) = series.split_once('{').unwrap_or((series, ""));
                listed == name
                    && labels
                        .iter()
                        .all(|(k, v)| rest.contains(&format!("{k}=\"{v}\"")))
            })
            .and_then(|(_, v)| v.parse::<f64>().ok())
            .map_or(0, |v| v as u64)
    }

    /// Every `pulsus_recent_requests_total` count, by outcome.
    fn outcomes(&self) -> Vec<(String, u64)> {
        OUTCOMES
            .iter()
            .map(|outcome| {
                (
                    outcome.to_string(),
                    self.metric("pulsus_recent_requests_total", &[("outcome", outcome)]),
                )
            })
            .collect()
    }

    fn query(&self, query: &str, at_ms: i64) -> Resp {
        let path = format!(
            "/api/v1/query?query={}&time={}&lookback_delta=15s",
            encode(query),
            secs(at_ms)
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

/// Waits (up to 60 s) until `done`.
fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(100));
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
                    .map(|(at_ms, value)| Sample {
                        value: *value,
                        timestamp: *at_ms,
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
    let answer = http(
        port,
        "POST",
        "/api/v1/write",
        &[("Content-Type", "application/x-protobuf")],
        body,
    );
    assert!(
        answer.status / 100 == 2,
        "push: {} {}",
        answer.status,
        answer.body
    );
}

fn labels(name: &str, extra: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out = vec![("__name__".to_string(), name.to_string())];
    out.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    out
}

/// One native-histogram sample at `at_ms` with count `3 * third`.
fn push_histogram(port: u16, labels: Vec<(String, String)>, at_ms: i64, third: u64) {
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
                count: Some(HistogramCount::Int(3 * third)),
                sum: 1.5 * third as f64,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(HistogramCount::Int(0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![third as i64, 0, 0],
                timestamp: at_ms,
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

/// Waits until every server's label cache lists `series` series.
fn settle(servers: &[&Server], series: u64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let counts: Vec<u64> = servers
            .iter()
            .map(|s| s.metric("pulsus_label_cache_series_count", &[]))
            .collect();
        if counts.iter().all(|n| *n == series) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the label caches never listed {series} series: {counts:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

// -- the rig and the two assertions ---------------------------------------

/// The seven ports of one rig: A, B and C's API and peer ports, and Z's.
struct Ports {
    api: [u16; 3],
    peer: [u16; 3],
    no_peers: u16,
}

const NAMES: [&str; 3] = ["a", "b", "c"];

struct Rig {
    servers: [Option<Server>; 3],
    no_peers: Server,
    ports: Ports,
    db: live_db::ScopedDb,
    /// Per server, its environment beyond the rig's own.
    extra: [Vec<(String, String)>; 3],
}

impl Rig {
    fn a(&self) -> &Server {
        self.servers[0].as_ref().expect("A runs")
    }

    fn server(&self, i: usize) -> &Server {
        self.servers[i].as_ref().expect("the server runs")
    }

    /// Server `i`'s environment: the three-entry peer list, its own name,
    /// then `extra`.
    fn env(ports: &Ports, i: usize, extra: &[(String, String)]) -> Vec<(String, String)> {
        let list = (0..3)
            .map(|j| format!("{}=127.0.0.1:{}", NAMES[j], ports.peer[j]))
            .collect::<Vec<_>>()
            .join(",");
        let mut env = vec![
            ("PULSUS_PEERS".to_string(), list),
            ("PULSUS_PEER_SELF".to_string(), NAMES[i].to_string()),
        ];
        for (name, value) in extra {
            env.retain(|(ek, _)| ek != name);
            env.push((name.clone(), value.clone()));
        }
        env
    }

    /// Stops server `i` and starts it again on its ports; returns once it
    /// answers `/ready`.
    fn restart(&mut self, i: usize) {
        self.servers[i] = None;
        let env = Self::env(&self.ports, i, &self.extra[i]);
        self.servers[i] = Some(Server::spawn(self.ports.api[i], &self.db, &env));
    }
}

/// A, B, C and Z over `db`, launched together; returns once every server
/// has been ready for 105 s.
fn rig(db: live_db::ScopedDb, ports: Ports, extra: [Vec<(String, String)>; 3]) -> Rig {
    let mut abc: [Server; 3] =
        std::array::from_fn(|i| Server::launch(ports.api[i], &db, &Rig::env(&ports, i, &extra[i])));
    let mut no_peers = Server::launch(ports.no_peers, &db, &[]);
    {
        let [first, second, third] = &mut abc;
        Server::wait_ready(&mut [first, second, third, &mut no_peers]);
    }
    let servers: [Option<Server>; 3] = abc.map(Some);
    let latest = servers
        .iter()
        .flatten()
        .map(|s| s.ready_ms)
        .chain([no_peers.ready_ms])
        .max()
        .expect("servers");
    wait_until(latest + WAIT_MS);
    Rig {
        servers,
        no_peers,
        ports,
        db,
        extra,
    }
}

/// A and Z answer the same 200 body; A moved exactly `outcome` by 1; A sent
/// `a_sent` statements (`None`: as many as Z) and Z sent `z_sent`
/// (`None`: at least one). Returns A's body.
async fn assert_pair(
    rig: &Rig,
    query: &str,
    at_ms: i64,
    outcome: &str,
    a_sent: Option<usize>,
    z_sent: Option<usize>,
) -> String {
    let server_a = rig.a();
    let before = server_a.outcomes();
    let ra = server_a.query(query, at_ms);
    let after = server_a.outcomes();
    let rz = rig.no_peers.query(query, at_ms);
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
    assert_eq!(
        ra.header("x-pulsus-recent"),
        Some(outcome),
        "{query}: A's X-Pulsus-Recent"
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
async fn served(rig: &Rig, query: &str, at_ms: i64) -> String {
    assert_pair(rig, query, at_ms, "served", Some(0), None).await
}

/// **served(query)**, sent as soon as A's label cache has committed a pass.
async fn served_after_pass(rig: &Rig, query: &str, at_ms: i64) -> String {
    let passes = |rig: &Rig| rig.a().metric("pulsus_label_cache_refreshes_total", &[]);
    let before = passes(rig);
    wait_for("a pass on A", || passes(rig) > before);
    served(rig, query, at_ms).await
}

/// **declined(query, outcome, count)**; `count` `None` is Z's own count.
async fn declined(
    rig: &Rig,
    query: &str,
    at_ms: i64,
    outcome: &str,
    count: Option<usize>,
) -> String {
    assert_pair(rig, query, at_ms, outcome, count, count).await
}

// -- the database ---------------------------------------------------------

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

async fn exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The statements one request sent, by its `X-Pulsus-Query-Id`: each
/// `(query_id, query_start_time_microseconds)` by its end in any terminal
/// state. A statement started with no end fails the count.
async fn statements_of(db: &str, id: &str) -> Vec<String> {
    let client = client(db).await;
    exec(&client, "SYSTEM FLUSH LOGS").await;
    let settings = QuerySettings::new().set("log_comment", "t917-log");
    let open = client
        .query_strings(
            &format!(
                "SELECT toString(count()) AS s FROM (SELECT query_id, \
                 query_start_time_microseconds FROM system.query_log \
                 WHERE log_comment = '{id}' GROUP BY query_id, query_start_time_microseconds \
                 HAVING countIf(type = 'QueryStart') > 0 AND countIf(type IN ('QueryFinish', \
                 'ExceptionBeforeStart', 'ExceptionWhileProcessing')) = 0)"
            ),
            &settings,
        )
        .await
        .expect("query_log");
    assert_eq!(open, ["0"], "{id}: statements started with no end");
    client
        .query_strings(
            &format!(
                "SELECT query AS s FROM system.query_log \
             WHERE type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing') \
             AND is_initial_query AND log_comment = '{id}' \
             ORDER BY query_start_time_microseconds"
            ),
            &settings,
        )
        .await
        .expect("query_log")
}

fn query_id(answer: &Resp) -> String {
    answer
        .header("x-pulsus-query-id")
        .expect("an X-Pulsus-Query-Id")
        .to_string()
}

/// The value of the series of `body` whose labels contain `needle`.
fn value_of(body: &str, needle: &str) -> String {
    let v: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    let result = v["data"]["result"].as_array().expect("a result array");
    let found = result
        .iter()
        .find(|s| s["metric"].to_string().contains(needle))
        .unwrap_or_else(|| panic!("no series with {needle} in {body}"));
    found["value"][1].as_str().expect("a value").to_string()
}

fn series_in(body: &str) -> usize {
    let v: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    v["data"]["result"]
        .as_array()
        .expect("a result array")
        .len()
}

const S1_QUERY: &str = "sum by (job) (rate(m[30s]))";
const WAIT_MS: i64 = 105_000;

/// F-50 stamped from `at_ms - 40 s`, series `i` pushed to server `i % 3`;
/// waits until A's and Z's caches list them.
fn load_thirds(rig: &Rig, at_ms: i64) {
    let series = f50(at_ms - 40_000, 8);
    for holder in 0..3 {
        let part: Vec<FloatSeries> = series
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 3 == holder)
            .map(|(_, s)| s.clone())
            .collect();
        push(rig.server(holder).port, &remote_write(&part));
    }
    settle(&[rig.a(), &rig.no_peers], 50);
}

fn no_extra() -> [Vec<(String, String)>; 3] {
    Default::default()
}

/// **S1p**: an instant query is answered from the memory of all three
/// servers, with no statement; Z sends exactly one. **S8b**: afterwards, a
/// server that held none of a metric when the first query ran is still
/// asked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1p_and_s8b_every_server_is_asked() {
    skip_unless_live!();
    let a_port: u16 = 31_310;
    let b_port: u16 = 31_311;
    let c_port: u16 = 31_312;
    let a_peer_port: u16 = 31_313;
    let b_peer_port: u16 = 31_314;
    let c_peer_port: u16 = 31_315;
    let z_port: u16 = 31_316;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s1p_it")).await;
    let rig = rig(db, ports, no_extra());
    let at_ms = now_ms();
    load_thirds(&rig, at_ms);
    assert_pair(&rig, S1_QUERY, at_ms, "served", Some(0), Some(1)).await;

    let ten_series = |first: i64| -> Vec<FloatSeries> {
        (0..10)
            .map(|i| {
                (
                    labels("n", &[("i", &i.to_string())]),
                    vec![(first, (i + 1) as f64)],
                )
            })
            .collect()
    };
    let t1 = now_ms();
    push(rig.server(1).port, &remote_write(&ten_series(t1 - 1_000)));
    settle(&[rig.a(), &rig.no_peers], 60);
    std::thread::sleep(Duration::from_secs(30));
    let t2 = now_ms();
    let newer: Vec<FloatSeries> = (0..10)
        .map(|i| {
            (
                labels("n", &[("i", &i.to_string())]),
                vec![(t2 - 1_000, (i + 1) as f64 * 10.0)],
            )
        })
        .collect();
    push(rig.server(2).port, &remote_write(&newer));
    let body = served(&rig, "sum(n)", t2).await;
    assert_eq!(value_of(&body, "{}"), "550", "C's samples are in: {body}");
}

/// **Sm**: the per-millisecond rule and the counter reset hold across
/// servers: rows of one series from several servers are merged in time
/// order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sm_rows_from_several_servers_merge_as_clickhouse_reads_them() {
    skip_unless_live!();
    let a_port: u16 = 31_317;
    let b_port: u16 = 31_318;
    let c_port: u16 = 31_319;
    let a_peer_port: u16 = 31_320;
    let b_peer_port: u16 = 31_321;
    let c_peer_port: u16 = 31_322;
    let z_port: u16 = 31_323;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_sm_it")).await;
    // A's label cache refreshes every 10 s, and each query waits for a
    // refresh to land first: no pass commits on A while a query runs, so a
    // pass between its two snapshots cannot decline it.
    let slow = || vec![("PULSUS_CACHE_TTL".to_string(), "10s".to_string())];
    let rig = rig(db, ports, [slow(), slow(), slow()]);
    let at_ms = now_ms();
    let at = |k: i64| at_ms - 40_000 + 5_000 * k;
    let (port_a, port_b, port_c) = (rig.server(0).port, rig.server(1).port, rig.server(2).port);
    for (port, other) in [(port_a, "1"), (port_b, "2")] {
        push(
            port,
            &remote_write(&[
                (labels("r", &[("i", "0")]), vec![(at_ms - 10_000, 7.0)]),
                (labels("r", &[("i", other)]), vec![(at_ms - 10_000, 1.0)]),
            ]),
        );
    }
    push(
        port_a,
        &remote_write(&[(
            labels("mv", &[("i", "0")]),
            (0..=4).map(|k| (at(k), (k + 1) as f64)).collect(),
        )]),
    );
    push(
        port_b,
        &remote_write(&[(
            labels("mv", &[("i", "0")]),
            (5..=8).map(|k| (at(k), (k - 4) as f64)).collect(),
        )]),
    );
    push(
        port_a,
        &remote_write(&[(labels("s", &[("i", "0")]), vec![(at_ms - 10_000, 1.0)])]),
    );
    push(
        port_c,
        &remote_write(&[(labels("s", &[("i", "0")]), vec![(at_ms - 10_000, 2.0)])]),
    );
    push(
        port_a,
        &remote_write(&[(
            labels("stale_probe", &[("i", "0")]),
            (0..=7).map(|k| (at(k), k as f64)).collect(),
        )]),
    );
    push(
        port_b,
        &remote_write(&[(
            labels("stale_probe", &[("i", "0")]),
            vec![(at(8), f64::from_bits(0x7FF0_0000_0000_0002))],
        )]),
    );
    push(
        port_a,
        &remote_write(&[(labels("hf", &[("i", "0")]), vec![(at_ms - 10_000, 3.0)])]),
    );
    push_histogram(port_b, labels("hf", &[("i", "0")]), at_ms - 10_000, 2);
    settle(&[rig.a(), &rig.no_peers], 7);

    let body = served_after_pass(&rig, "count_over_time(r{i=\"0\"}[30s])", at_ms).await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "1", "{body}");
    served_after_pass(&rig, "increase(mv[30s])", at_ms).await;
    let body = served_after_pass(&rig, "count_over_time(s[30s])", at_ms).await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "2", "{body}");
    let body = served_after_pass(&rig, "stale_probe", at_ms).await;
    assert_eq!(series_in(&body), 0, "{body}");
    let body = served_after_pass(&rig, "histogram_count(hf)", at_ms).await;
    assert_eq!(value_of(&body, "\"i\":\"0\""), "6", "{body}");
}

/// **S7**: a server that stops answering sends the next request to
/// ClickHouse at once; once its status is 5 s old, no call is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s7_a_stopped_server_declines_then_is_not_asked() {
    skip_unless_live!();
    let a_port: u16 = 31_324;
    let b_port: u16 = 31_325;
    let c_port: u16 = 31_326;
    let a_peer_port: u16 = 31_327;
    let b_peer_port: u16 = 31_328;
    let c_peer_port: u16 = 31_329;
    let z_port: u16 = 31_330;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s7_it")).await;
    let mut rig = rig(db, ports, no_extra());
    let at_ms = now_ms();
    load_thirds(&rig, at_ms);
    let errors = |rig: &Rig| {
        rig.a().metric(
            "pulsus_peer_calls_total",
            &[("peer", "c"), ("call", "samples"), ("result", "error")],
        )
    };
    let before = errors(&rig);
    rig.servers[2] = None;
    declined(&rig, S1_QUERY, at_ms, "peers", Some(1)).await;
    assert_eq!(errors(&rig), before + 1, "the call to C failed");
    std::thread::sleep(Duration::from_secs(6));
    declined(&rig, S1_QUERY, at_ms, "peers", Some(1)).await;
    assert_eq!(errors(&rig), before + 1, "C was not asked");
}

/// **S8**: a restarted server answers "incomplete" for windows before its
/// start plus 60 s; once past them, the request is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s8_a_restarted_server_vouches_only_after_its_start() {
    skip_unless_live!();
    let a_port: u16 = 31_331;
    let b_port: u16 = 31_332;
    let c_port: u16 = 31_333;
    let a_peer_port: u16 = 31_334;
    let b_peer_port: u16 = 31_335;
    let c_peer_port: u16 = 31_336;
    let z_port: u16 = 31_337;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s8_it")).await;
    let mut rig = rig(db, ports, no_extra());
    load_thirds(&rig, now_ms());
    let summaries = |rig: &Rig| {
        rig.a().metric(
            "pulsus_peer_calls_total",
            &[("peer", "b"), ("call", "members"), ("result", "ok")],
        )
    };
    rig.restart(1);
    let b_ready = rig.server(1).ready_ms;
    let s0 = summaries(&rig);
    wait_for("a members reply from the new B", || summaries(&rig) > s0);
    let at_ms = now_ms();
    push(rig.a().port, &remote_write(&f50(at_ms - 40_000, 8)));
    declined(&rig, S1_QUERY, at_ms, "incomplete", Some(1)).await;
    wait_until(b_ready + WAIT_MS);
    let at_ms = now_ms();
    push(rig.a().port, &remote_write(&f50(at_ms - 40_000, 8)));
    served(&rig, S1_QUERY, at_ms).await;
}

/// **S26** (issue #948): a server of three stops answering. Queries stay
/// right; the others remove it and answer from memory again; it comes back
/// by itself when it runs on, and is asked for the rows it held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s26_a_server_that_hangs_is_removed_and_comes_back() {
    skip_unless_live!();
    let a_port: u16 = 31_360;
    let b_port: u16 = 31_361;
    let c_port: u16 = 31_362;
    let a_peer_port: u16 = 31_363;
    let b_peer_port: u16 = 31_364;
    let c_peer_port: u16 = 31_365;
    let z_port: u16 = 31_366;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s26_it")).await;
    let rig = rig(db, ports, no_extra());
    let signal = |name: &str| {
        let sent = Command::new("kill")
            .args([name, &rig.server(2).child.id().to_string()])
            .status()
            .expect("kill runs");
        assert!(sent.success(), "kill {name}");
    };
    let held =
        |server: &Server, state: &str| server.metric("pulsus_cluster_members", &[("state", state)]);
    let first = now_ms();
    load_thirds(&rig, first);
    served(&rig, S1_QUERY, first).await;
    signal("-STOP");
    declined(&rig, S1_QUERY, first, "peers", Some(1)).await;
    // A and B can each remove C, one up to a second or so after the other,
    // and the later time counts. The query below reads back to exactly
    // `removed` plus 60 s, so `removed` is taken once both have.
    wait_for("C's removal", || {
        held(rig.a(), "left") == 1 && held(rig.server(1), "left") == 1
    });
    let removed = now_ms();
    declined(&rig, S1_QUERY, first, "incomplete", Some(1)).await;
    wait_until(removed + WAIT_MS);
    let at_ms = now_ms();
    push(rig.a().port, &remote_write(&f50(at_ms - 40_000, 8)));
    served(&rig, S1_QUERY, at_ms).await;
    signal("-CONT");
    wait_for("C's return", || {
        held(rig.a(), "active") == 3
            && try_http(rig.server(2).port, "GET", "/ready", &[], b"").map(|got| got.status)
                == Some(200)
    });
    // The first query again: a third of its samples are only in C's memory
    // and in ClickHouse.
    let asked = |rig: &Rig| {
        rig.a().metric(
            "pulsus_peer_calls_total",
            &[("peer", "c"), ("call", "samples"), ("result", "ok")],
        )
    };
    let before = asked(&rig);
    served(&rig, S1_QUERY, first).await;
    assert_eq!(asked(&rig), before + 1, "C was asked");
}

/// **S25** (issue #948, L4): a server whose peer list differs, naming a
/// server that never started, is still asked: lists need not agree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s25_a_server_with_another_peer_list_is_still_asked() {
    skip_unless_live!();
    let a_port: u16 = 31_345;
    let b_port: u16 = 31_346;
    let c_port: u16 = 31_347;
    let a_peer_port: u16 = 31_348;
    let b_peer_port: u16 = 31_349;
    let c_peer_port: u16 = 31_350;
    let z_port: u16 = 31_351;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let unserved_port: u16 = 31_352;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s25_it")).await;
    let list = format!(
        "a=127.0.0.1:{},b=127.0.0.1:{},c=127.0.0.1:{},d=127.0.0.1:{unserved_port}",
        ports.peer[0], ports.peer[1], ports.peer[2]
    );
    let rig = rig(
        db,
        ports,
        [
            Vec::new(),
            Vec::new(),
            vec![("PULSUS_PEERS".to_string(), list)],
        ],
    );
    let at_ms = now_ms();
    load_thirds(&rig, at_ms);
    served(&rig, S1_QUERY, at_ms).await;
}

/// A statement that ended in an exception is one of the request's
/// statements.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statements_of_counts_a_failed_statement() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_stmt_it")).await;
    let id = format!("t917-failed-{}", now_ms());
    let client = client(&db).await;
    let failed = client
        .query_strings(
            "SELECT toString(throwIf(number = 0)) AS s FROM numbers(1)",
            &QuerySettings::new().set("log_comment", id.as_str()),
        )
        .await;
    assert!(failed.is_err(), "the statement fails");
    assert_eq!(
        statements_of(&db, &id).await.len(),
        1,
        "one failed statement"
    );
}

/// **S11-http** (issue #917 stage 3): B copies the points A kept for a
/// range query, and evaluates only the points after them; Z, without
/// `PULSUS_PEERS`, evaluates the whole range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s11_http_a_server_copies_the_points_another_kept() {
    skip_unless_live!();
    let a_port: u16 = 31_353;
    let b_port: u16 = 31_354;
    let c_port: u16 = 31_355;
    let a_peer_port: u16 = 31_356;
    let b_peer_port: u16 = 31_357;
    let c_peer_port: u16 = 31_358;
    let z_port: u16 = 31_359;
    let ports = Ports {
        api: [a_port, b_port, c_port],
        peer: [a_peer_port, b_peer_port, c_peer_port],
        no_peers: z_port,
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_s11_it")).await;
    let rig = rig(db, ports, no_extra());
    let t0 = now_ms().div_euclid(15_000) * 15_000;
    let series = f50(t0 - 3_600_000, 720);
    for holder in 0..3 {
        let part: Vec<FloatSeries> = series
            .iter()
            .enumerate()
            .filter(|(i, _)| i % 3 == holder)
            .map(|(_, s)| s.clone())
            .collect();
        push(rig.server(holder).port, &remote_write(&part));
    }
    settle(&[rig.a(), rig.server(1), rig.server(2), &rig.no_peers], 50);
    let query = "sum by (job) (rate(m[1m]))";
    let path = format!(
        "/api/v1/query_range?query={}&start={}&end={}&step=15",
        encode(query),
        (t0 - 3_600_000) / 1000,
        t0 / 1000
    );
    let ask = |server: &Server| http(server.port, "GET", &path, &[], b"");
    let grid = |n: i64| format!("{n} AS grid_n");

    let ra = ask(rig.a());
    assert_eq!(ra.status, 200, "A: {}", ra.body);
    assert_eq!(ra.header("x-pulsus-read-cache"), Some("miss"), "A");
    let c1: i64 = ra
        .header("x-pulsus-read-cache-through")
        .expect("A kept points")
        .parse()
        .expect("milliseconds");
    let sa = statements_of(&rig.db, &query_id(&ra)).await;
    assert_eq!(sa.len(), 1, "A's statements: {sa:?}");
    assert!(sa[0].contains(&grid(241)), "A: {}", sa[0]);

    // B's own cache calls to A: A's served total also counts the label
    // cache's background polls.
    let copied_ok = |rig: &Rig| {
        rig.server(1).metric(
            "pulsus_peer_calls_total",
            &[("peer", "a"), ("call", "cache"), ("result", "ok")],
        )
    };
    let ok_before = copied_ok(&rig);
    // Issue #914: B's explain-only preview misses locally, lists the whole
    // range, and says another server may hold the points; it asks no
    // other server and copies nothing.
    let only = |server: &Server| {
        http(
            server.port,
            "GET",
            &path,
            &[("X-Pulsus-Explain", "only")],
            b"",
        )
    };
    let pb = only(rig.server(1));
    let eb = explain_only::explain_of(pb.status, &pb.body);
    assert_eq!(eb["read_cache"], "miss", "B's preview: {eb}");
    assert_eq!(
        explain_only::undetermined(&eb).last().map(String::as_str),
        Some(pulsus_read::metrics::read_cache::PEER_ENTRY),
        "B's preview: {eb}"
    );
    let lb = explain_only::listed(&eb);
    assert_eq!(lb.len(), 1, "B's preview: {eb}");
    assert!(lb[0].sql.contains(&grid(241)), "B's preview: {}", lb[0].sql);
    assert_eq!(
        statements_of(&rig.db, &query_id(&pb)).await,
        Vec::<String>::new(),
        "B's preview sent nothing"
    );
    assert_eq!(
        rig.server(1).metric("pulsus_read_cache_copies_total", &[]),
        0,
        "B's preview copied nothing"
    );
    let rb = ask(rig.server(1));
    assert_eq!(rb.status, 200, "B: {}", rb.body);
    assert_eq!(rb.header("x-pulsus-read-cache"), Some("hit"), "B");
    assert_eq!(rb.header("x-pulsus-recent"), Some("incomplete"), "B's tail");
    let sb = statements_of(&rig.db, &query_id(&rb)).await;
    assert_eq!(sb.len(), 1, "B's statements: {sb:?}");
    assert!(sb[0].contains(&grid((t0 - c1) / 15_000)), "B: {}", sb[0]);
    assert_eq!(
        rig.server(1).metric("pulsus_read_cache_copies_total", &[]),
        1,
        "B copied one entry"
    );
    assert_eq!(copied_ok(&rig), ok_before + 1, "B copied A's entry");

    // Issue #914: Z lists no other server, so its preview has no peer entry.
    let pz = only(&rig.no_peers);
    let ez = explain_only::explain_of(pz.status, &pz.body);
    assert_eq!(ez["read_cache"], "miss", "Z's preview: {ez}");
    assert!(
        !explain_only::undetermined(&ez)
            .iter()
            .any(|u| u == pulsus_read::metrics::read_cache::PEER_ENTRY),
        "Z's preview: {ez}"
    );
    let rz = ask(&rig.no_peers);
    assert_eq!(rz.status, 200, "Z: {}", rz.body);
    assert_eq!(rz.header("x-pulsus-read-cache"), Some("miss"), "Z");
    let sz = statements_of(&rig.db, &query_id(&rz)).await;
    assert_eq!(sz.len(), 1, "Z's statements: {sz:?}");
    assert!(sz[0].contains(&grid(241)), "Z: {}", sz[0]);

    assert!(
        ra.body == rz.body,
        "A and Z differ\nA: {}\nZ: {}",
        ra.body,
        rz.body
    );
    assert!(
        rb.body == rz.body,
        "B and Z differ\nB: {}\nZ: {}",
        rb.body,
        rz.body
    );
    assert_eq!(series_in(&rz.body), 5, "five series");
}
