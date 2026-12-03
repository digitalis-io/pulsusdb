//! Issue #917 part 1: the gate before merge, run by hand. One server,
//! dev-shaped data: 211,541 series exported from the dev cluster, one sample
//! each every 20 s, through `/api/v1/write` in requests of 5,000 series.
//!
//! Four phases, off, on, on, off, each on a fresh database with two
//! `pulsusdb` processes over it: **A** (`PULSUS_PEERS` naming itself, every
//! other setting its default) and **Z** (no `PULSUS_PEERS`). An *off* phase
//! loads Z, an *on* phase loads A. Minutes 0-5 warm up; 5-15 (I1) load
//! only; 15-20 (I2) load with the same 600 G1-G8 requests sent at the same
//! moments in every phase, each on its own thread. After minute 20, once
//! every I2 request has returned, an *on* phase stops the load, waits for
//! both label caches to list every series, and asks each G query 20 times
//! of A then Z at one fixed time.
//!
//! The load average is sampled every 10 s for the whole run; a run where it
//! reaches 4, or whose two *off* phases' push p99 differ by more than 10 %,
//! is void. ClickHouse's CPU is read from its container's `cpu.stat`.
//!
//! Every figure is written as TSV under `PULSUS_RECENT_GATE_OUT`, the pass
//! conditions last, in `verdict.tsv`; the test fails when one fails, and
//! says `VOID` when the run is void.
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 PULSUS_RECENT_GATE_LABELS=<labels.tsv> \
//!   PULSUS_RECENT_GATE_OUT=<dir> PULSUS_RECENT_GATE_CH_CPU_STAT=<cpu.stat> \
//!   cargo test --release -p pulsus-server --test promql_recent_gate -- --ignored --nocapture
//! ```

#[path = "support/live_db.rs"]
mod live_db;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};

const TICK: Duration = Duration::from_secs(20);
/// Ticks: minute 5 is tick 15, minute 15 tick 45, minute 20 tick 60.
const I1_FROM: usize = 15;
const I2_FROM: usize = 45;
const END: usize = 60;
const PER_PUSH: usize = 5_000;
const PAIRS: usize = 20;
const BUDGET: u64 = 268_435_456;

const G: [&str; 8] = [
    "sum by (instance) (rate(node_cpu_seconds_total{mode!=\"idle\"}[1m]))",
    "sum by (instance) (increase(apiserver_request_total[5m]))",
    "histogram_quantile(0.99, sum by (le) (rate(apiserver_request_duration_seconds_bucket[5m])))",
    "up",
    "max by (namespace) (kube_pod_container_resource_requests)",
    "node_load5",
    "count(container_cpu_usage_seconds_total)",
    "avg by (instance) (node_memory_MemAvailable_bytes)",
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
    stream.set_read_timeout(Some(Duration::from_secs(300))).ok();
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

// -- the servers ----------------------------------------------------------

struct Server {
    child: Child,
    port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    fn spawn(port: u16, db: &live_db::ScopedDb, env: &[(&str, &str)]) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
        cmd.env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .env("PULSUS_MODE", "all")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn pulsusdb");
        let server = Server { child, port };
        let deadline = Instant::now() + Duration::from_secs(120);
        while try_http(port, "GET", "/ready", &[], b"").map(|r| r.status) != Some(200) {
            assert!(Instant::now() < deadline, "port {port}: /ready never 200");
            std::thread::sleep(Duration::from_millis(200));
        }
        server
    }

    fn metrics(&self) -> String {
        http(self.port, "GET", "/metrics", &[], b"").body
    }

    fn metric(&self, name: &str) -> f64 {
        metric_in(&self.metrics(), name)
    }

    /// User plus system CPU seconds so far, from `/proc/<pid>/stat`.
    fn cpu_seconds(&self) -> f64 {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.child.id()))
            .expect("the server's stat");
        let after = &stat[stat.rfind(')').expect("comm") + 2..];
        let f: Vec<&str> = after.split_whitespace().collect();
        let ticks: f64 =
            f[11].parse::<f64>().expect("utime") + f[12].parse::<f64>().expect("stime");
        // SAFETY: `sysconf` reads a constant.
        let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
        ticks / hz
    }

    /// Resident bytes, from `/proc/<pid>/status`.
    fn rss_bytes(&self) -> u64 {
        let status = std::fs::read_to_string(format!("/proc/{}/status", self.child.id()))
            .expect("the server's status");
        let kb: u64 = status
            .lines()
            .find(|l| l.starts_with("VmRSS:"))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse().ok())
            .expect("VmRSS");
        kb * 1024
    }

    fn query(&self, q: &str, t: i64) -> (Resp, f64) {
        let started = Instant::now();
        let r = http(
            self.port,
            "GET",
            &format!("/api/v1/query?query={}&time={}", encode(q), secs(t)),
            &[],
            b"",
        );
        (r, started.elapsed().as_secs_f64() * 1000.0)
    }
}

fn metric_in(body: &str, name: &str) -> f64 {
    body.lines()
        .find(|l| l.split_whitespace().next() == Some(name))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0)
}

fn query_id(r: &Resp) -> String {
    r.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("x-pulsus-query-id"))
        .map(|(_, v)| v.clone())
        .expect("an X-Pulsus-Query-Id")
}

// -- the fixture ----------------------------------------------------------

/// One series: its name and labels.
struct Series {
    name: String,
    labels: Vec<(String, String)>,
}

/// TSV's escapes undone.
fn untsv(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut it = s.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('\\') => out.push('\\'),
            Some('\'') => out.push('\''),
            Some('0') => out.push('\0'),
            Some(other) => {
                out.push('\\');
                out.push(other);
            }
            None => out.push('\\'),
        }
    }
    out
}

fn load_labels(path: &Path) -> Vec<Series> {
    let text = std::fs::read_to_string(path).expect("the labels file");
    text.lines()
        .map(|line| {
            let (name, json) = line.split_once('\t').expect("name TAB labels");
            let labels: BTreeMap<String, String> =
                serde_json::from_str(&untsv(json)).expect("labels JSON");
            Series {
                name: untsv(name),
                labels: labels.into_iter().collect(),
            }
        })
        .collect()
}

fn is_counter(name: &str) -> bool {
    ["_total", "_count", "_sum", "_bucket"]
        .iter()
        .any(|s| name.ends_with(s))
}

/// Sample `k` of series `i`.
fn value(name: &str, i: usize, k: usize) -> f64 {
    if is_counter(name) {
        (k * (1 + i % 7)) as f64
    } else {
        (50 + (i * 31 + k) % 100) as f64
    }
}

/// The push bodies' series, built once, chunked by [`PER_PUSH`]; each
/// tick sets every sample.
fn chunks(series: &[Series]) -> Vec<Vec<pulsus_write::protocols::remote_write::TimeSeries>> {
    use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries};
    series
        .chunks(PER_PUSH)
        .map(|chunk| {
            chunk
                .iter()
                .map(|s| {
                    let mut labels: Vec<(String, String)> = s.labels.clone();
                    labels.push(("__name__".to_string(), s.name.clone()));
                    labels.sort();
                    TimeSeries {
                        labels: labels
                            .into_iter()
                            .map(|(name, value)| Label { name, value })
                            .collect(),
                        samples: vec![Sample {
                            value: 0.0,
                            timestamp: 0,
                        }],
                        ..Default::default()
                    }
                })
                .collect()
        })
        .collect()
}

// -- one phase ------------------------------------------------------------

/// I2's requests: G1-G8 at second `4 j + k / 2` of the interval.
const I2_ROUNDS: u64 = 75;
const I2_REQUESTS: usize = 600;
const LOAD_LIMIT: f64 = 4.0;
const MIB32: &str = "33554432";

/// The ClickHouse container's CPU seconds so far, from its cgroup.
fn ch_cpu_seconds() -> f64 {
    let path = std::env::var("PULSUS_RECENT_GATE_CH_CPU_STAT")
        .expect("PULSUS_RECENT_GATE_CH_CPU_STAT: the ClickHouse container's cpu.stat");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    let usec: f64 = text
        .lines()
        .find_map(|l| l.strip_prefix("usage_usec "))
        .and_then(|v| v.trim().parse().ok())
        .expect("usage_usec");
    usec / 1e6
}

fn load_average() -> f64 {
    std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|t| t.split_whitespace().next()?.parse().ok())
        .expect("/proc/loadavg")
}

/// What one boundary of a phase read off the loaded server.
#[derive(Debug, Clone, Default)]
struct Snapshot {
    cpu_s: f64,
    ch_cpu_s: f64,
    rows: f64,
    registrations: f64,
    offered: u64,
    rss: u64,
    recent_bytes: f64,
    recent_series: f64,
    evictions: f64,
    /// `pulsus_recent_commit_seconds`: observations at most 5 ms, and all.
    commit_le_5ms: f64,
    commit_count: f64,
    request_bytes_count: f64,
}

fn snapshot(s: &Server, offered: u64) -> Snapshot {
    let m = s.metrics();
    Snapshot {
        cpu_s: s.cpu_seconds(),
        ch_cpu_s: ch_cpu_seconds(),
        rows: metric_in(&m, "pulsus_ingest_rows_total{table=\"metric_landing\"}"),
        registrations: metric_in(&m, "pulsus_ingest_registrations_total{signal=\"metrics\"}"),
        offered,
        rss: s.rss_bytes(),
        recent_bytes: metric_in(&m, "pulsus_recent_bytes"),
        recent_series: metric_in(&m, "pulsus_recent_series"),
        evictions: metric_in(&m, "pulsus_recent_evictions_total"),
        commit_le_5ms: metric_in(&m, "pulsus_recent_commit_seconds_bucket{le=\"0.005\"}"),
        commit_count: metric_in(&m, "pulsus_recent_commit_seconds_count"),
        request_bytes_count: metric_in(&m, "pulsus_recent_request_bytes_count"),
    }
}

/// One push: when, how long, its status.
struct PushRec {
    tick: usize,
    at_ms: i64,
    ms: f64,
    status: u16,
}

/// One scheduled I2 request.
#[derive(Clone)]
struct I2Rec {
    j: u64,
    k: usize,
    sent_ms: u64,
    status: u16,
    ms: f64,
    error: String,
}

struct Phase {
    n: usize,
    on: bool,
    pushes: Vec<PushRec>,
    /// At ticks 15, 45 and 60.
    snaps: Vec<Snapshot>,
    last_stamp: i64,
    i2: Vec<I2Rec>,
    pairs: Vec<Pair>,
}

struct Pair {
    q: usize,
    a_ok: bool,
    z_ok: bool,
    same: bool,
    served_moved: f64,
    other_moved: f64,
    bytes_observations: f64,
    bytes_within_32mib: f64,
    a_id: String,
    z_id: String,
    a_ms: f64,
    z_ms: f64,
}

fn p99(mut v: Vec<f64>) -> f64 {
    assert!(!v.is_empty(), "no pushes in the interval");
    v.sort_by(|a, b| a.total_cmp(b));
    let idx = ((v.len() as f64) * 0.99).ceil() as usize;
    v[idx.clamp(1, v.len()) - 1]
}

fn median(mut v: Vec<f64>) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

/// Every `pulsus_recent_requests_total` count but `served`, summed.
fn other_outcomes(body: &str) -> f64 {
    body.lines()
        .filter(|l| l.starts_with("pulsus_recent_requests_total{") && !l.contains("\"served\""))
        .filter_map(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        .sum()
}

/// The 600 I2 requests at `port`, on the schedule, from `start`; returns
/// once every one has returned.
fn run_i2(port: u16, start: Instant) -> Vec<I2Rec> {
    let recs = Arc::new(Mutex::new(Vec::with_capacity(I2_REQUESTS)));
    let mut handles = Vec::with_capacity(I2_REQUESTS);
    for j in 0..I2_ROUNDS {
        for (ki, q) in G.iter().enumerate() {
            let k = ki + 1;
            let at = Duration::from_millis(4_000 * j + 500 * k as u64);
            if let Some(left) = (start + at).checked_duration_since(Instant::now()) {
                std::thread::sleep(left);
            }
            let recs = Arc::clone(&recs);
            handles.push(std::thread::spawn(move || {
                let sent = Instant::now();
                let sent_ms = sent.duration_since(start).as_millis() as u64;
                let r = try_http(
                    port,
                    "GET",
                    &format!("/api/v1/query?query={}", encode(q)),
                    &[],
                    b"",
                );
                let ms = sent.elapsed().as_secs_f64() * 1000.0;
                let (status, error) = match r {
                    Some(r) if r.status == 200 => (200, String::new()),
                    Some(r) => (r.status, r.body.chars().take(200).collect()),
                    None => (0, "no response".to_string()),
                };
                recs.lock().expect("i2").push(I2Rec {
                    j,
                    k,
                    sent_ms,
                    status,
                    ms,
                    error,
                });
            }));
        }
    }
    for h in handles {
        h.join().expect("an I2 request thread");
    }
    let mut out = std::mem::take(&mut *recs.lock().expect("i2"));
    out.sort_by_key(|r| (r.j, r.k));
    out
}

async fn run_phase(n: usize, on: bool, series: &[Series], out: &Path) -> Phase {
    let a_port: u16 = 31_960;
    let z_port: u16 = 31_961;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db(&format!("pulsus_recent_gate_p{n}")))
        .await;
    let a = Server::spawn(
        a_port,
        &db,
        &[("PULSUS_PEERS", "a=127.0.0.1:1"), ("PULSUS_PEER_SELF", "a")],
    );
    let z = Server::spawn(z_port, &db, &[]);
    let loaded_to = if on { a.port } else { z.port };
    eprintln!(
        "[gate] phase {n} {}: loading port {loaded_to}",
        if on { "on" } else { "off" }
    );

    let mut bodies = chunks(series);
    let mut pushes = Vec::new();
    let mut snaps = Vec::new();
    let loaded: &Server = if on { &a } else { &z };
    let started = Instant::now();
    let mut last_stamp = 0;
    let mut i2 = Vec::new();
    std::thread::scope(|scope| {
        let mut i2_thread = None;
        let mut offered: u64 = 0;
        for tick in 0..=END {
            let due = started + TICK * tick as u32;
            if let Some(left) = due.checked_duration_since(Instant::now()) {
                std::thread::sleep(left);
            }
            if [I1_FROM, I2_FROM, END].contains(&tick) {
                snaps.push(snapshot(loaded, offered));
            }
            if tick == I2_FROM {
                i2_thread = Some(scope.spawn(move || run_i2(loaded_to, due)));
            }
            if tick == END {
                break;
            }
            let stamp = now_ms();
            last_stamp = stamp;
            let mut i = 0usize;
            for chunk in bodies.iter_mut() {
                for ts in chunk.iter_mut() {
                    let name = &series[i].name;
                    ts.samples[0].value = value(name, i, tick);
                    ts.samples[0].timestamp = stamp;
                    i += 1;
                }
                let body = {
                    use prost::Message;
                    let req = pulsus_write::protocols::remote_write::WriteRequest {
                        timeseries: std::mem::take(chunk),
                        ..Default::default()
                    };
                    let bytes = snap::raw::Encoder::new()
                        .compress_vec(&req.encode_to_vec())
                        .expect("snappy");
                    *chunk = req.timeseries;
                    bytes
                };
                let at_ms = now_ms();
                let t0 = Instant::now();
                let r = http(
                    loaded_to,
                    "POST",
                    "/api/v1/write",
                    &[("Content-Type", "application/x-protobuf")],
                    &body,
                );
                let ms = t0.elapsed().as_secs_f64() * 1000.0;
                offered += chunk.len() as u64;
                pushes.push(PushRec {
                    tick,
                    at_ms,
                    ms,
                    status: r.status,
                });
            }
        }
        // P starts only after every I2 request has returned.
        if let Some(t) = i2_thread {
            i2 = t.join().expect("the I2 schedule");
        }
    });

    let mut pairs = Vec::new();
    if on {
        settle(&a, &z, series.len() as f64);
        let t = last_stamp;
        let served = "pulsus_recent_requests_total{outcome=\"served\"}";
        let count = "pulsus_recent_request_bytes_count";
        let within = format!("pulsus_recent_request_bytes_bucket{{le=\"{MIB32}\"}}");
        for (qi, q) in G.iter().enumerate() {
            for _ in 0..PAIRS {
                let before = a.metrics();
                let (ra, a_ms) = a.query(q, t);
                let after = a.metrics();
                let (rz, z_ms) = z.query(q, t);
                pairs.push(Pair {
                    q: qi,
                    a_ok: ra.status == 200,
                    z_ok: rz.status == 200,
                    same: ra.body == rz.body,
                    served_moved: metric_in(&after, served) - metric_in(&before, served),
                    other_moved: other_outcomes(&after) - other_outcomes(&before),
                    bytes_observations: metric_in(&after, count) - metric_in(&before, count),
                    bytes_within_32mib: metric_in(&after, &within) - metric_in(&before, &within),
                    a_id: query_id(&ra),
                    z_id: query_id(&rz),
                    a_ms,
                    z_ms,
                });
                if ra.body != rz.body {
                    let dir = out.join(format!("phase{n}-differ"));
                    std::fs::create_dir_all(&dir).expect("dir");
                    std::fs::write(dir.join(format!("g{}-a.json", qi + 1)), &ra.body)
                        .expect("write");
                    std::fs::write(dir.join(format!("g{}-z.json", qi + 1)), &rz.body)
                        .expect("write");
                }
            }
        }
    }
    let phase = Phase {
        n,
        on,
        pushes,
        snaps,
        last_stamp,
        i2,
        pairs,
    };
    write_phase(&phase, &db, out).await;
    drop((a, z));
    phase
}

/// Waits until both servers' label caches list `series` series on two reads
/// 2 s apart.
fn settle(a: &Server, z: &Server, series: f64) {
    let deadline = Instant::now() + Duration::from_secs(600);
    let mut agreed = 0;
    while agreed < 2 {
        let both = a.metric("pulsus_label_cache_series_count") == series
            && z.metric("pulsus_label_cache_series_count") == series;
        agreed = if both { agreed + 1 } else { 0 };
        assert!(Instant::now() < deadline, "the label caches never settled");
        if agreed < 2 {
            std::thread::sleep(Duration::from_secs(2));
        }
    }
}

/// Per statement comment: statements, rows read, bytes read, CPU
/// microseconds — once the query log stops changing.
async fn query_log(db: &str, ids: &[String]) -> BTreeMap<String, (u64, u64, u64, u64)> {
    let c = ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect");
    let mut out = BTreeMap::new();
    for chunk in ids.chunks(200) {
        let list = chunk
            .iter()
            .map(|c| format!("'{c}'"))
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT concat(log_comment, '\t', toString(count()), '\t', toString(sum(read_rows)), '\t', \
             toString(sum(read_bytes)), '\t', \
             toString(sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds']))) AS s \
             FROM system.query_log WHERE type = 'QueryFinish' AND is_initial_query \
             AND log_comment IN ({list}) GROUP BY log_comment"
        );
        let mut previous: Option<Vec<String>> = None;
        let rows = loop {
            c.execute(
                "SYSTEM FLUSH LOGS",
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("flush logs");
            let mut rows = c
                .query_strings(&sql, &QuerySettings::new())
                .await
                .expect("the query log");
            rows.sort();
            if previous.as_ref() == Some(&rows) {
                break rows;
            }
            previous = Some(rows);
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        for r in rows {
            let f: Vec<&str> = r.split('\t').collect();
            out.insert(
                f[0].to_string(),
                (
                    f[1].parse().expect("n"),
                    f[2].parse().expect("rows"),
                    f[3].parse().expect("bytes"),
                    f[4].parse().expect("cpu"),
                ),
            );
        }
    }
    out
}

/// Phase `n`'s raw figures, and its pairs' statements, under `out`.
async fn write_phase(p: &Phase, db: &live_db::ScopedDb, out: &Path) {
    let tag = format!("phase{}-{}", p.n, if p.on { "on" } else { "off" });
    let mut s = String::from("tick\tat_ms\tpush_ms\tstatus\n");
    for r in &p.pushes {
        writeln!(s, "{}\t{}\t{:.3}\t{}", r.tick, r.at_ms, r.ms, r.status).expect("fmt");
    }
    std::fs::write(out.join(format!("{tag}-pushes.tsv")), s).expect("write");
    let mut s = String::from(
        "tick\tcpu_s\tch_cpu_s\tingest_rows\tregistrations\toffered\trss_bytes\trecent_bytes\trecent_series\tevictions\tcommit_le_5ms\tcommit_count\trequest_bytes_count\n",
    );
    for (tick, x) in [I1_FROM, I2_FROM, END].iter().zip(&p.snaps) {
        writeln!(
            s,
            "{tick}\t{:.2}\t{:.2}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            x.cpu_s,
            x.ch_cpu_s,
            x.rows,
            x.registrations,
            x.offered,
            x.rss,
            x.recent_bytes,
            x.recent_series,
            x.evictions,
            x.commit_le_5ms,
            x.commit_count,
            x.request_bytes_count
        )
        .expect("fmt");
    }
    std::fs::write(out.join(format!("{tag}-snapshots.tsv")), s).expect("write");
    let mut s = String::from("round\tg\tsent_ms\tstatus\tms\terror\n");
    for r in &p.i2 {
        writeln!(
            s,
            "{}\tG{}\t{}\t{}\t{:.3}\t{}",
            r.j, r.k, r.sent_ms, r.status, r.ms, r.error
        )
        .expect("fmt");
    }
    std::fs::write(out.join(format!("{tag}-i2-requests.tsv")), s).expect("write");
    if p.pairs.is_empty() {
        return;
    }
    let ids: Vec<String> = p
        .pairs
        .iter()
        .flat_map(|x| [x.a_id.clone(), x.z_id.clone()])
        .collect();
    let log = query_log(db.name(), &ids).await;
    let mut s = String::from(
        "g\ttime_ms\ta_ok\tz_ok\tsame_body\ta_served_moved\ta_other_moved\ta_bytes_observations\ta_bytes_within_32mib\ta_statements\tz_statements\tz_read_rows\tz_read_bytes\tz_cpu_us\ta_ms\tz_ms\n",
    );
    for x in &p.pairs {
        let a = log.get(&x.a_id).copied().unwrap_or_default();
        let z = log.get(&x.z_id).copied().unwrap_or_default();
        writeln!(
            s,
            "G{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{:.3}",
            x.q + 1,
            p.last_stamp,
            x.a_ok,
            x.z_ok,
            x.same,
            x.served_moved,
            x.other_moved,
            x.bytes_observations,
            x.bytes_within_32mib,
            a.0,
            z.0,
            z.1,
            z.2,
            z.3,
            x.a_ms,
            x.z_ms
        )
        .expect("fmt");
    }
    std::fs::write(out.join(format!("{tag}-pairs.tsv")), s).expect("write");
}

// -- the gate -------------------------------------------------------------

fn interval(p: &Phase, from: usize, to: usize) -> impl Iterator<Item = &PushRec> {
    p.pushes
        .iter()
        .filter(move |r| r.tick >= from && r.tick < to)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the gate before merge, run by hand: about 90 minutes"]
async fn the_recent_store_gate() {
    assert!(
        pulsus_testkit::live_clickhouse_enabled(),
        "the gate needs PULSUS_TEST_CLICKHOUSE=1 and a throwaway ClickHouse"
    );
    let labels = PathBuf::from(
        std::env::var("PULSUS_RECENT_GATE_LABELS").expect("PULSUS_RECENT_GATE_LABELS"),
    );
    let out =
        PathBuf::from(std::env::var("PULSUS_RECENT_GATE_OUT").expect("PULSUS_RECENT_GATE_OUT"));
    std::fs::create_dir_all(&out).expect("the output directory");
    let _ = ch_cpu_seconds();
    let series = load_labels(&labels);
    eprintln!("[gate] {} series", series.len());

    // The load average, every 10 s, for the whole run.
    let sampling = Arc::new(AtomicBool::new(true));
    let samples = Arc::new(Mutex::new(Vec::new()));
    let sampler = {
        let (sampling, samples) = (Arc::clone(&sampling), Arc::clone(&samples));
        std::thread::spawn(move || {
            while sampling.load(Ordering::Relaxed) {
                samples
                    .lock()
                    .expect("samples")
                    .push((now_ms(), load_average()));
                for _ in 0..100 {
                    if !sampling.load(Ordering::Relaxed) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        })
    };
    let mut phases = Vec::new();
    for (n, on) in [(1, false), (2, true), (3, true), (4, false)] {
        phases.push(run_phase(n, on, &series, &out).await);
    }
    sampling.store(false, Ordering::Relaxed);
    sampler.join().expect("the load sampler");
    let samples = std::mem::take(&mut *samples.lock().expect("samples"));
    let mut s = String::from("at_ms\tload1\n");
    for (at, l) in &samples {
        writeln!(s, "{at}\t{l:.2}").expect("fmt");
    }
    std::fs::write(out.join("loadavg.tsv"), s).expect("write");

    let mut verdict = String::from("condition\tfigure\tpass\n");
    let mut pass = true;
    let mut void = false;
    let mut judge = |verdict: &mut String, what: String, figure: String, ok: bool| {
        writeln!(verdict, "{what}\t{figure}\t{ok}").expect("fmt");
        pass &= ok;
    };

    // Validity, first.
    let max_load = samples.iter().map(|(_, l)| *l).fold(0.0, f64::max);
    let load_ok = max_load < LOAD_LIMIT;
    writeln!(
        verdict,
        "VALIDITY: load average below {LOAD_LIMIT} throughout\tmax {max_load:.2} over {} samples\t{load_ok}",
        samples.len()
    )
    .expect("fmt");
    void |= !load_ok;

    let mut summary = String::from(
        "phase\tmode\tinterval\tpushes\trefused\toffered\taccepted\tpush_p99_ms\tserver_cpu_s_per_min\tch_cpu_s_per_min\ttotal_cpu_s_per_min\tcommit_p99_le_5ms_share\ti2_ok\n",
    );
    let mut p99s: BTreeMap<(bool, &str), Vec<f64>> = BTreeMap::new();
    let mut totals: BTreeMap<(bool, &str), Vec<f64>> = BTreeMap::new();
    for p in &phases {
        let mode = if p.on { "on" } else { "off" };
        for (name, from, to, s0, s1, minutes) in [
            ("I1", I1_FROM, I2_FROM, 0usize, 1usize, 10.0),
            ("I2", I2_FROM, END, 1, 2, 5.0),
        ] {
            let recs: Vec<&PushRec> = interval(p, from, to).collect();
            let refused = recs.iter().filter(|r| r.status / 100 != 2).count();
            let (a, b) = (&p.snaps[s0], &p.snaps[s1]);
            let offered = b.offered - a.offered;
            let accepted = (b.rows - a.rows) - (b.registrations - a.registrations);
            let pp = p99(recs.iter().map(|r| r.ms).collect());
            let server = (b.cpu_s - a.cpu_s) / minutes;
            let ch = (b.ch_cpu_s - a.ch_cpu_s) / minutes;
            let commits = b.commit_count - a.commit_count;
            let share = if commits > 0.0 {
                (b.commit_le_5ms - a.commit_le_5ms) / commits
            } else {
                f64::NAN
            };
            let i2_ok = if name == "I2" {
                p.i2.iter().filter(|r| r.status == 200).count().to_string()
            } else {
                "-".to_string()
            };
            writeln!(
                summary,
                "{}\t{mode}\t{name}\t{}\t{refused}\t{offered}\t{accepted}\t{pp:.3}\t{server:.3}\t{ch:.3}\t{:.3}\t{share:.4}\t{i2_ok}",
                p.n,
                recs.len(),
                server + ch
            )
            .expect("fmt");
            p99s.entry((p.on, name)).or_default().push(pp);
            totals.entry((p.on, name)).or_default().push(server + ch);
            judge(
                &mut verdict,
                format!("phase {} {name}: accepted rows = offered rows", p.n),
                format!("{accepted} of {offered}"),
                accepted == offered as f64,
            );
            judge(
                &mut verdict,
                format!("phase {} {name}: no push refused", p.n),
                format!("{refused} refused"),
                refused == 0,
            );
            if p.on && name == "I1" {
                judge(
                    &mut verdict,
                    format!("phase {} I1: commit p99 <= 5 ms", p.n),
                    format!("{share:.4} of {commits} commits at most 5 ms"),
                    share >= 0.99,
                );
            }
            if name == "I2" {
                let ok = p.i2.len() == I2_REQUESTS && p.i2.iter().all(|r| r.status == 200);
                judge(
                    &mut verdict,
                    format!("phase {} I2: all {I2_REQUESTS} scheduled requests 200", p.n),
                    format!(
                        "{} returned, {} with 200",
                        p.i2.len(),
                        p.i2.iter().filter(|r| r.status == 200).count()
                    ),
                    ok,
                );
            }
        }
    }
    let mean = |v: &Vec<f64>| v.iter().sum::<f64>() / v.len() as f64;
    for name in ["I1", "I2"] {
        let off = &p99s[&(false, name)];
        let spread = off[0].max(off[1]) / off[0].min(off[1]);
        let ok = spread <= 1.10;
        writeln!(
            verdict,
            "VALIDITY: {name} off phases' push p99 within 10 %\t{:.3} ms vs {:.3} ms ({spread:.3})\t{ok}",
            off[0], off[1]
        )
        .expect("fmt");
        void |= !ok;
    }
    for name in ["I1", "I2"] {
        let (on_p, off_p) = (mean(&p99s[&(true, name)]), mean(&p99s[&(false, name)]));
        judge(
            &mut verdict,
            format!("{name}: push p99, mean on <= 1.10 x mean off"),
            format!("{on_p:.3} ms vs {off_p:.3} ms ({:.3})", on_p / off_p),
            on_p <= 1.10 * off_p,
        );
        let (on_c, off_c) = (mean(&totals[&(true, name)]), mean(&totals[&(false, name)]));
        let (limit, factor) = if name == "I1" {
            (1.10 * off_c, "1.10 x ")
        } else {
            (off_c, "")
        };
        judge(
            &mut verdict,
            format!(
                "{name}: total CPU (server + ClickHouse) s per minute, mean on <= {factor}mean off"
            ),
            format!("{on_c:.3} vs {off_c:.3} ({:.3})", on_c / off_c),
            on_c <= limit,
        );
    }
    let rss = |on: bool| {
        let v: Vec<f64> = phases
            .iter()
            .filter(|p| p.on == on)
            .map(|p| p.snaps[1].rss as f64)
            .collect();
        mean(&v)
    };
    let mut recent_bytes = Vec::new();
    for p in phases.iter().filter(|p| p.on) {
        let s = &p.snaps[1];
        recent_bytes.push(s.recent_bytes);
        judge(
            &mut verdict,
            format!(
                "phase {} minute 15: no eviction, recent bytes <= {BUDGET}",
                p.n
            ),
            format!(
                "evictions {}, bytes {}, series {}",
                s.evictions, s.recent_bytes, s.recent_series
            ),
            s.evictions == 0.0 && s.recent_bytes <= BUDGET as f64,
        );
    }
    let (rss_on, rss_off) = (rss(true), rss(false));
    let rb = mean(&recent_bytes);
    judge(
        &mut verdict,
        "RSS at minute 15: mean on - mean off <= 1.5 x recent bytes".to_string(),
        format!("{rss_on} - {rss_off} = {} vs 1.5 x {rb}", rss_on - rss_off),
        rss_on - rss_off <= 1.5 * rb,
    );
    // P.
    let mut per_g = String::from(
        "g\tz_median_rows\tz_median_bytes\tz_median_cpu_ms\tz_median_wall_ms\ta_median_wall_ms\n",
    );
    let (mut served_ok, mut bytes_ok) = (true, true);
    let (mut served_bad, mut bytes_bad) = (Vec::new(), Vec::new());
    for qi in 0..G.len() {
        let (mut rows, mut bytes, mut cpu, mut zw, mut aw) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for p in phases.iter().filter(|p| p.on) {
            let text = std::fs::read_to_string(out.join(format!("phase{}-on-pairs.tsv", p.n)))
                .expect("pairs");
            for line in text.lines().skip(1) {
                let f: Vec<&str> = line.split('\t').collect();
                if f[0] != format!("G{}", qi + 1) {
                    continue;
                }
                let served = f[2] == "true"
                    && f[3] == "true"
                    && f[4] == "true"
                    && f[5] == "1"
                    && f[6] == "0"
                    && f[9] == "0"
                    && f[10].parse::<u64>().expect("z statements") >= 1;
                if !served {
                    served_ok = false;
                    served_bad.push(format!("phase {} {}", p.n, f[0]));
                }
                if !(f[7] == "1" && f[8] == "1") {
                    bytes_ok = false;
                    bytes_bad.push(format!("phase {} {}", p.n, f[0]));
                }
                rows.push(f[11].parse::<f64>().expect("rows"));
                bytes.push(f[12].parse::<f64>().expect("bytes"));
                cpu.push(f[13].parse::<f64>().expect("cpu") / 1000.0);
                aw.push(f[14].parse::<f64>().expect("a ms"));
                zw.push(f[15].parse::<f64>().expect("z ms"));
            }
        }
        writeln!(
            per_g,
            "G{}\t{}\t{}\t{:.3}\t{:.3}\t{:.3}",
            qi + 1,
            median(rows),
            median(bytes),
            median(cpu),
            median(zw),
            median(aw)
        )
        .expect("fmt");
    }
    let tally = |bad: &Vec<String>| {
        if bad.is_empty() {
            "all 320 pairs".to_string()
        } else {
            let mut counts: BTreeMap<&String, usize> = BTreeMap::new();
            for b in bad {
                *counts.entry(b).or_default() += 1;
            }
            counts
                .iter()
                .map(|(k, v)| format!("{k} x{v}"))
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    judge(
        &mut verdict,
        "P: every A request served with 0 statements, every Z request >= 1 statement, bodies equal"
            .to_string(),
        tally(&served_bad),
        served_ok,
    );
    judge(
        &mut verdict,
        "P: every A request one request-bytes observation, at most 32 MiB".to_string(),
        tally(&bytes_bad),
        bytes_ok,
    );
    std::fs::write(out.join("summary.tsv"), &summary).expect("write");
    std::fs::write(out.join("per-query.tsv"), &per_g).expect("write");
    std::fs::write(out.join("verdict.tsv"), &verdict).expect("write");
    eprintln!("{summary}\n{per_g}\n{verdict}");
    assert!(
        !void,
        "VOID: the run failed a validity condition:\n{verdict}"
    );
    assert!(pass, "a gate condition failed:\n{verdict}");
}
