//! Issue #956: the slow query log, through the binary. Each server runs at
//! `PULSUS_SLOW_QUERY_THRESHOLD=0s`, so every query request writes its
//! `slow_query` line; the suite reads the server's log and asserts the line
//! of one request, found by its `X-Pulsus-Query-Id`, for a PromQL range
//! request ClickHouse answers, a read-cache hit, an instant request
//! answered from memory and a LogQL range request.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test slow_query_live
//! ```

#[path = "support/live_db.rs"]
mod live_db;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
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

const CH_PORT: u16 = 31_570;
const HIT_PORT: u16 = 31_571;
const MEMORY_PORT: u16 = 31_572;
const LOGQL_PORT: u16 = 31_573;
/// The memory server's own peer listener: a single-entry peer list binds
/// its address.
const MEMORY_PEER_PORT: u16 = 31_574;
const TRACE_PORT: u16 = 31_575;
const EXPLAIN_PORT: u16 = 31_576;

/// Every `cause` label value.
const CAUSES: [&str; 8] = [
    "clickhouse",
    "eval",
    "encode",
    "client",
    "eval_slot",
    "memory_slot",
    "peers",
    "other",
];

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

    fn id(&self) -> String {
        self.header("x-pulsus-query-id")
            .expect("an X-Pulsus-Query-Id")
            .to_string()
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
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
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

fn http(port: u16, method: &str, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Resp {
    try_http(port, method, path, headers, body)
        .unwrap_or_else(|| panic!("{method} {path} on port {port}: no response"))
}

fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn secs(ms: i64) -> String {
    format!("{}.{:03}", ms.div_euclid(1000), ms.rem_euclid(1000))
}

// -- the log --------------------------------------------------------------

/// `line` without terminal colour sequences.
fn strip_ansi(line: &str) -> String {
    let mut out = String::new();
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The `key=value` fields of one log line; a quoted value is read to its
/// closing quote, with `\"` and `\\` unescaped.
fn fields(line: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let b = line.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let Some(eq) = line[i..].find('=') else { break };
        let key_start = line[..i + eq].rfind(' ').map_or(0, |s| s + 1);
        let key = line[key_start..i + eq].to_string();
        let mut j = i + eq + 1;
        let mut value: Vec<u8> = Vec::new();
        if b.get(j) == Some(&b'"') {
            j += 1;
            while j < b.len() && b[j] != b'"' {
                if b[j] == b'\\' && j + 1 < b.len() {
                    j += 1;
                }
                value.push(b[j]);
                j += 1;
            }
            j += 1;
        } else {
            while j < b.len() && b[j] != b' ' {
                value.push(b[j]);
                j += 1;
            }
        }
        out.insert(key, String::from_utf8_lossy(&value).into_owned());
        i = j;
    }
    out
}

fn num(f: &BTreeMap<String, String>, key: &str) -> u64 {
    f.get(key)
        .unwrap_or_else(|| panic!("no {key} in {f:?}"))
        .parse()
        .unwrap_or_else(|e| panic!("{key} in {f:?}: {e}"))
}

fn text<'a>(f: &'a BTreeMap<String, String>, key: &str) -> &'a str {
    f.get(key)
        .unwrap_or_else(|| panic!("no {key} in {f:?}"))
        .as_str()
}

// -- servers --------------------------------------------------------------

struct Server {
    child: Child,
    port: u16,
    /// When `/ready` first answered 200.
    ready_ms: i64,
    /// Every line the server wrote to stdout.
    log: Arc<Mutex<Vec<String>>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A server's peer list: itself alone at `peer_port`, so it keeps a
/// recent store.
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
            .env("PULSUS_SLOW_QUERY_THRESHOLD", "0s")
            .env("NO_COLOR", "1")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name())
            .stdout(Stdio::piped());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let mut child = cmd.spawn().expect("spawn pulsusdb");
        let log = Arc::new(Mutex::new(Vec::new()));
        let stdout = child.stdout.take().expect("piped stdout");
        let sink = Arc::clone(&log);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                sink.lock().unwrap().push(strip_ansi(&line));
            }
        });
        let mut server = Server {
            child,
            port,
            ready_ms: 0,
            log,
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

    /// The fields of the one `slow_query` line of the request `id`, waited
    /// for: the line is written once the response body is done.
    fn slow_line(&self, id: &str) -> BTreeMap<String, String> {
        let needle = format!("query_id={id}");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let found: Vec<String> = self
                .log
                .lock()
                .unwrap()
                .iter()
                .filter(|l| l.contains("slow_query") && l.split(' ').any(|w| w == needle))
                .cloned()
                .collect();
            if !found.is_empty() || Instant::now() > deadline {
                assert_eq!(found.len(), 1, "one slow_query line for {id}: {found:?}");
                eprintln!("{}", found[0]);
                return fields(&found[0]);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// A counter of `/metrics`, `0` when absent.
    fn metric(&self, series: &str) -> f64 {
        let body = http(self.port, "GET", "/metrics", &[], b"").body;
        body.lines()
            .find(|l| l.strip_prefix(series).is_some_and(|r| r.starts_with(' ')))
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse::<f64>().ok())
            .unwrap_or(0.0)
    }

    fn get(&self, path: &str) -> Resp {
        http(self.port, "GET", path, &[], b"")
    }
}

/// Waits until `now >= until`.
fn wait_until(until: i64) {
    let left = until - now_ms();
    if left > 0 {
        std::thread::sleep(Duration::from_millis(left as u64));
    }
}

/// `probe` until it is true, at most 60 s.
fn settle(what: &str, mut probe: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !probe() {
        assert!(Instant::now() < deadline, "{what} never settled");
        std::thread::sleep(Duration::from_millis(250));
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
                    .map(|(n, v)| Label {
                        name: n.clone(),
                        value: v.clone(),
                    })
                    .collect(),
                samples: points
                    .iter()
                    .map(|(t, v)| Sample {
                        value: *v,
                        timestamp: *t,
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

fn push(port: u16, series: &[FloatSeries]) {
    let r = http(
        port,
        "POST",
        "/api/v1/write",
        &[("Content-Type", "application/x-protobuf")],
        &remote_write(series),
    );
    assert!(r.status / 100 == 2, "push: {} {}", r.status, r.body);
}

fn labels(name: &str, extra: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out = vec![("__name__".to_string(), name.to_string())];
    out.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    out
}

/// `slow_q{job="a"}` every 15 s for 10 minutes from `t0`, and the range
/// request `sum(slow_q)` over them at a 1-minute step; returns the
/// request's path. Settled on another query, so the measured request's
/// key is new to the read cache.
fn load_range(s: &Server) -> String {
    let t0 = (now_ms() - 30 * 60_000) / 60_000 * 60_000;
    let points: Vec<(i64, f64)> = (0..=40).map(|i| (t0 + i * 15_000, i as f64)).collect();
    push(s.port, &[(labels("slow_q", &[("job", "a")]), points)]);
    let probe = format!(
        "/api/v1/query_range?query={}&start={}&end={}&step=60",
        encode("slow_q"),
        secs(t0),
        secs(t0 + 600_000)
    );
    settle("the pushed series", || {
        let r = s.get(&probe);
        r.status == 200 && r.body.contains("\"job\":\"a\"")
    });
    format!(
        "/api/v1/query_range?query={}&start={}&end={}&step=60",
        encode("sum(slow_q)"),
        secs(t0),
        secs(t0 + 600_000)
    )
}

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

/// The `log_comment` of each finished statement whose `query_id` is
/// `query_id`.
async fn finished(db: &str, query_id: &str) -> Vec<String> {
    let c = client(db).await;
    c.execute(
        "SYSTEM FLUSH LOGS",
        &QuerySettings::new(),
        Idempotency::NonIdempotent,
    )
    .await
    .expect("flush logs");
    c.query_strings(
        &format!(
            "SELECT log_comment AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND query_id = '{query_id}'"
        ),
        &QuerySettings::new(),
    )
    .await
    .expect("query_log")
}

/// The fields every line carries, checked against the request.
fn assert_common(f: &BTreeMap<String, String>, r: &Resp, route: &str) {
    assert_eq!(text(f, "route"), route, "{f:?}");
    assert_eq!(text(f, "status"), r.status.to_string(), "{f:?}");
    assert_eq!(num(f, "response_bytes"), r.body.len() as u64, "{f:?}");
    assert!(CAUSES.contains(&text(f, "cause")), "{f:?}");
    // The parts do not overlap, and with `other_ms` they make the total:
    // each is rounded down to whole milliseconds, so the sum is at most the
    // total and short of it by less than one millisecond per part; a
    // request under a millisecond has every part 0.
    let total = num(f, "total_ms");
    let ch = num(f, "ch_ms");
    assert!(ch <= total, "ClickHouse's time is within the total: {f:?}");
    let parts = [
        "ch_ms",
        "eval_ms",
        "encode_ms",
        "client_ms",
        "eval_slot_ms",
        "memory_slot_ms",
        "peers_ms",
        "other_ms",
    ];
    let sum: u64 = parts.iter().map(|k| num(f, k)).sum();
    assert!(
        sum <= total && sum + parts.len() as u64 >= total,
        "the parts and other_ms make the total ({sum} of {total}): {f:?}"
    );
}

/// Every `pulsus_slow_queries_total` count, by cause.
fn causes(s: &Server) -> Vec<(&'static str, f64)> {
    CAUSES
        .iter()
        .map(|c| {
            (
                *c,
                s.metric(&format!("pulsus_slow_queries_total{{cause=\"{c}\"}}")),
            )
        })
        .collect()
}

// -- the cases ------------------------------------------------------------

/// A PromQL range request ClickHouse answers: its line names the route,
/// tenant, query, range and step, the read-cache miss, no memory route,
/// one statement whose `query_id` is in the database's query log under the
/// request's id, the rows and bytes it returned, and the answer's size;
/// the request counts once under its cause. A request of two listed reads
/// logs its one merged statement the same way (issue #904 part 4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_request_clickhouse_answers_logs_where_its_time_went() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_ch_it")).await;
    let s = Server::spawn(CH_PORT, &db, &[]);
    let path = load_range(&s);
    let before = causes(&s);
    let r = s.get(&path);
    assert_eq!(r.status, 200, "{}", r.body);
    let id = r.id();
    let f = s.slow_line(&id);
    assert_common(&f, &r, "/api/v1/query_range");
    assert_eq!(text(&f, "tenant"), "", "{f:?}");
    assert_eq!(text(&f, "query"), "sum(slow_q)", "{f:?}");
    assert_eq!(text(&f, "range"), "10m", "{f:?}");
    assert_eq!(text(&f, "step"), "1m", "{f:?}");
    assert_eq!(text(&f, "read_cache"), "miss", "{f:?}");
    assert_eq!(r.header("x-pulsus-read-cache"), Some("miss"));
    assert_eq!(text(&f, "memory"), "-", "{f:?}");
    assert_eq!(text(&f, "peers"), "-", "{f:?}");
    assert_eq!(num(&f, "ch_statements"), 1, "{f:?}");
    // The statement's id as the server stated it.
    let qid = text(&f, "ch_query_ids").to_string();
    assert!(qid != "-" && !qid.contains(','), "{f:?}");
    assert!(num(&f, "ch_rows") > 0, "{f:?}");
    assert!(num(&f, "ch_bytes") > 0, "{f:?}");
    assert_eq!(num(&f, "series"), 1, "{f:?}");
    assert_eq!(num(&f, "points"), 11, "{f:?}");
    assert_eq!(
        finished(&db, &qid).await,
        vec![id.clone()],
        "the statement is in the query log under its id"
    );
    // The request counts once, under its cause and no other.
    let cause = text(&f, "cause");
    let after = causes(&s);
    for ((c, b), (_, a)) in before.iter().zip(&after) {
        let want = if *c == cause { 1.0 } else { 0.0 };
        assert_eq!(a - b, want, "{c}: before {before:?}, after {after:?}");
    }
    // Issue #904 part 4: two listed reads are one merged statement, read
    // row by row as it is decoded; it is timed and named as any other.
    let merged = path.replace(
        &encode("sum(slow_q)"),
        &encode("slow_q{job=\"a\"} / slow_q"),
    );
    assert_ne!(merged, path, "the merged pair's request");
    let r = s.get(&merged);
    assert_eq!(r.status, 200, "{}", r.body);
    let id = r.id();
    let f = s.slow_line(&id);
    assert_eq!(num(&f, "ch_statements"), 1, "{f:?}");
    let qid = text(&f, "ch_query_ids").to_string();
    assert!(qid != "-" && !qid.contains(','), "{f:?}");
    assert!(num(&f, "ch_rows") > 0, "{f:?}");
    assert!(num(&f, "ch_bytes") > 0, "{f:?}");
    assert_eq!(
        finished(&db, &qid).await,
        vec![id],
        "the merged statement is in the query log under its id"
    );
}

/// The same range request twice: the second is a read-cache hit, and its
/// line says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_cache_hit_logs_hit() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_hit_it")).await;
    let s = Server::spawn(HIT_PORT, &db, &[]);
    let path = load_range(&s);
    let first = s.get(&path);
    assert_eq!(first.header("x-pulsus-read-cache"), Some("miss"));
    let r = s.get(&path);
    assert_eq!(r.status, 200, "{}", r.body);
    assert_eq!(r.header("x-pulsus-read-cache"), Some("hit"));
    let f = s.slow_line(&r.id());
    assert_common(&f, &r, "/api/v1/query_range");
    assert_eq!(text(&f, "read_cache"), "hit", "{f:?}");
    assert_eq!(text(&f, "memory"), "-", "{f:?}");
    assert_eq!(num(&f, "series"), 1, "{f:?}");
    assert_eq!(num(&f, "points"), 11, "{f:?}");
}

/// An instant request answered from memory: the line says `served`, with
/// no statement, and the read cache bypassed for an instant request.
///
/// The store vouches for nothing before its start plus 60 s, so the push
/// waits until the server has been ready for 105 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_instant_request_answered_from_memory_logs_served() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_mem_it")).await;
    let peers = self_only(MEMORY_PEER_PORT);
    let env: Vec<(&str, &str)> = peers.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let s = Server::spawn(MEMORY_PORT, &db, &env);
    wait_until(s.ready_ms + 105_000);
    let t = now_ms();
    let points: Vec<(i64, f64)> = (0..=8)
        .map(|i| (t - 40_000 + i * 5_000, i as f64))
        .collect();
    push(s.port, &[(labels("slow_m", &[("job", "m")]), points)]);
    let path = format!(
        "/api/v1/query?query={}&time={}&lookback_delta=15s",
        encode("sum(slow_m)"),
        secs(t)
    );
    let mut served = None;
    settle("the memory route", || {
        let r = s.get(&path);
        let ok = r.header("x-pulsus-recent") == Some("served");
        if ok {
            served = Some(r);
        }
        ok
    });
    let r = served.expect("served from memory");
    assert_eq!(r.status, 200, "{}", r.body);
    let f = s.slow_line(&r.id());
    assert_common(&f, &r, "/api/v1/query");
    assert_eq!(text(&f, "query"), "sum(slow_m)", "{f:?}");
    assert_eq!(text(&f, "memory"), "served", "{f:?}");
    assert_eq!(text(&f, "read_cache"), "bypass(instant)", "{f:?}");
    assert_eq!(num(&f, "ch_statements"), 0, "{f:?}");
    assert_eq!(text(&f, "ch_query_ids"), "-", "{f:?}");
    assert_eq!(num(&f, "series"), 1, "{f:?}");
    assert_eq!(num(&f, "points"), 1, "{f:?}");
}

/// A LogQL range request: its line names the route, query, range and
/// step, every statement's `query_id` under the request's id, and the
/// streams and entries it answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_logql_range_request_logs_where_its_time_went() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_logql_it")).await;
    let s = Server::spawn(LOGQL_PORT, &db, &[("PULSUS_COMPAT_ENDPOINTS", "1")]);
    let t0 = (now_ms() - 10 * 60_000) / 60_000 * 60_000;
    let values: Vec<serde_json::Value> = (0..5)
        .map(|i| {
            let ns = (t0 + i * 1_000) as i128 * 1_000_000;
            serde_json::json!([ns.to_string(), format!("line {i}")])
        })
        .collect();
    let body = serde_json::to_vec(&serde_json::json!({
        "streams": [{ "stream": { "job": "slowlog" }, "values": values }]
    }))
    .unwrap();
    let pushed = http(
        s.port,
        "POST",
        "/loki/api/v1/push",
        &[("Content-Type", "application/json")],
        &body,
    );
    assert!(
        pushed.status / 100 == 2,
        "push: {} {}",
        pushed.status,
        pushed.body
    );
    let query = "{job=\"slowlog\"}";
    let path = format!(
        "/api/logs/v1/query_range?query={}&start={}&end={}&step=60s&limit=100",
        encode(query),
        t0 * 1_000_000,
        (t0 + 600_000) * 1_000_000
    );
    settle("the pushed lines", || s.get(&path).body.contains("line 4"));
    let r = s.get(&path);
    assert_eq!(r.status, 200, "{}", r.body);
    let id = r.id();
    let f = s.slow_line(&id);
    assert_common(&f, &r, "/api/logs/v1/query_range");
    assert_eq!(text(&f, "query"), query, "{f:?}");
    assert_eq!(text(&f, "range"), "10m", "{f:?}");
    assert_eq!(text(&f, "step"), "1m", "{f:?}");
    assert_eq!(text(&f, "read_cache"), "-", "{f:?}");
    assert_eq!(text(&f, "memory"), "-", "{f:?}");
    let n = num(&f, "ch_statements");
    assert!(n >= 1, "{f:?}");
    let ids: Vec<String> = text(&f, "ch_query_ids")
        .split(',')
        .map(str::to_string)
        .collect();
    assert_eq!(ids.len() as u64, n, "{f:?}");
    for qid in &ids {
        assert_eq!(
            finished(&db, qid).await,
            vec![id.clone()],
            "{qid} is in the query log under the request's id"
        );
    }
    assert_eq!(num(&f, "series"), 1, "{f:?}");
    let entries = r.body.matches("\"line ").count() as u64;
    assert!(entries > 0, "{}", r.body);
    assert_eq!(num(&f, "points"), entries, "{f:?}");
}

/// Issue #956 review r2: a trace lookup's line counts the trace it wrote,
/// one series of its spans, so its encoding is on the measured path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trace_lookup_logs_the_trace_it_wrote() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_trace_it")).await;
    let s = Server::spawn(TRACE_PORT, &db, &[]);
    let trace_id = "5a0f0e5a0f0e5a0f0e5a0f0e5a0f0e5a";
    let t0 = (now_ms() - 5 * 60_000) as i128 * 1_000_000;
    let spans: Vec<serde_json::Value> = (0..3)
        .map(|i| {
            let start = t0 + i * 1_000_000;
            serde_json::json!({
                "traceId": trace_id,
                "spanId": format!("00000000000000{:02x}", i + 1),
                "name": format!("span {i}"),
                "kind": 2,
                "startTimeUnixNano": start.to_string(),
                "endTimeUnixNano": (start + 500_000).to_string(),
            })
        })
        .collect();
    let body = serde_json::to_vec(&serde_json::json!({
        "resourceSpans": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "slow"}},
            ]},
            "scopeSpans": [{"spans": spans}],
        }]
    }))
    .unwrap();
    let pushed = http(
        s.port,
        "POST",
        "/v1/traces",
        &[("Content-Type", "application/json")],
        &body,
    );
    assert_eq!(pushed.status, 200, "push: {}", pushed.body);
    let path = format!("/api/traces/v1/trace/{trace_id}/json");
    settle("the pushed spans", || {
        let r = s.get(&path);
        r.status == 200 && r.body.matches("\"spanId\"").count() == 3
    });
    let r = s.get(&path);
    assert_eq!(r.status, 200, "{}", r.body);
    let f = s.slow_line(&r.id());
    assert_common(&f, &r, "/api/traces/v1/trace/{traceId}/json");
    assert!(num(&f, "ch_statements") >= 1, "{f:?}");
    assert_eq!(num(&f, "series"), 1, "{f:?}");
    assert_eq!(num(&f, "points"), 3, "{f:?}");
}

/// Issue #956: with the slow query log on at 0 s, an explain-only request
/// lists each statement with nothing the log adds, and is neither logged
/// nor counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_explain_only_request_adds_nothing_and_is_not_logged() {
    skip_unless_live!();
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_slow_query_explain_it")).await;
    let s = Server::spawn(EXPLAIN_PORT, &db, &[]);
    let path = load_range(&s);
    let before = causes(&s);
    let r = http(s.port, "GET", &path, &[("X-Pulsus-Explain", "only")], b"");
    assert_eq!(r.status, 200, "{}", r.body);
    let id = r.id();
    let body: serde_json::Value = serde_json::from_str(&r.body).expect("JSON");
    let statements = body["data"]["explain"]["statements"]
        .as_array()
        .unwrap_or_else(|| panic!("statements in {}", r.body));
    assert!(!statements.is_empty(), "{}", r.body);
    // The record adds nothing to a request: no statement carries a
    // `query_id`, so the listing is what a plain request sends.
    for (i, st) in statements.iter().enumerate() {
        let settings = st["settings"].as_array().expect("settings");
        assert!(
            settings.iter().all(|p| p[0] != "query_id"),
            "statement {i}: {settings:?}"
        );
    }
    std::thread::sleep(Duration::from_secs(2));
    let needle = format!("query_id={id}");
    let logged: Vec<String> = s
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|l| l.contains("slow_query") && l.split(' ').any(|w| w == needle))
        .cloned()
        .collect();
    assert_eq!(
        logged,
        Vec::<String>::new(),
        "an explain-only request is not logged"
    );
    assert_eq!(causes(&s), before, "an explain-only request is not counted");
}
