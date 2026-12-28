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
    try_http_within(port, method, path, headers, body, Duration::from_secs(300))
}

/// [`try_http`], `None` once `within` has passed since the call.
fn try_http_within(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
    within: Duration,
) -> Option<Resp> {
    let deadline = Instant::now() + within;
    let mut stream =
        TcpStream::connect_timeout(&std::net::SocketAddr::from(([127, 0, 0, 1], port)), within)
            .ok()?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    let mut bytes = req.into_bytes();
    bytes.extend_from_slice(body);
    // Each write gets what is left of the budget, so a reader that drains
    // slowly cannot stretch the call past it.
    let mut sent = 0;
    while sent < bytes.len() {
        let left = deadline.checked_duration_since(Instant::now())?;
        stream
            .set_write_timeout(Some(left.max(Duration::from_millis(1))))
            .ok();
        match stream.write(&bytes[sent..]) {
            Ok(0) => return None,
            Ok(n) => sent += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return None,
        }
    }
    let mut buf = Vec::new();
    let mut chunk = [0u8; 64 * 1024];
    loop {
        let left = deadline.checked_duration_since(Instant::now())?;
        stream
            .set_read_timeout(Some(left.max(Duration::from_millis(1))))
            .ok();
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                return None;
            }
            Err(_) => break,
        }
    }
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
    /// [`Server::launch`], then [`Server::wait_ready`].
    fn spawn(port: u16, db: &live_db::ScopedDb, env: &[(&str, &str)]) -> Self {
        let server = Self::launch(port, db, env);
        Self::wait_ready(&[&server]);
        server
    }

    /// Starts the process and returns at once: a member of a cluster is
    /// ready only once the others list it, so servers that form one are
    /// launched together before any is waited for.
    fn launch(port: u16, db: &live_db::ScopedDb, env: &[(&str, &str)]) -> Self {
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
        Server { child, port }
    }

    /// Waits until each of `servers` answers `/ready` 200. Every call, the
    /// one that answers 200 included, ends within 120 s of the wait's
    /// start.
    fn wait_ready(servers: &[&Server]) {
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut ready = vec![false; servers.len()];
        while ready.iter().any(|r| !r) {
            for (i, s) in servers.iter().enumerate() {
                if ready[i] {
                    continue;
                }
                let at = s.port;
                let left = deadline
                    .checked_duration_since(Instant::now())
                    .unwrap_or_else(|| panic!("{at}: /ready not 200 within 120 s"));
                ready[i] = try_http_within(at, "GET", "/ready", &[], b"", left).map(|r| r.status)
                    == Some(200);
                assert!(
                    Instant::now() <= deadline,
                    "{at}: /ready not 200 within 120 s"
                );
            }
            if ready.iter().any(|r| !r) {
                std::thread::sleep(Duration::from_millis(200));
            }
        }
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
/// The `pulsus_recent_request_bytes` bucket at the default
/// `PULSUS_RECENT_REQUEST_WARN_BYTES`, 128 MiB.
const WARN_BUCKET: &str = "134217728";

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
    bytes_within_warn: f64,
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
    let n = v.len();
    if n.is_multiple_of(2) {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    } else {
        v[n / 2]
    }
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
    // A single entry runs membership: its listener binds the entry. Below
    // 32768, where the ports the kernel lends to outgoing connections start.
    let a_entry = format!("a=127.0.0.1:{}", a_port - 10_000);
    let a = Server::spawn(
        a_port,
        &db,
        &[
            ("PULSUS_PEERS", a_entry.as_str()),
            ("PULSUS_PEER_SELF", "a"),
        ],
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
        let within = format!("pulsus_recent_request_bytes_bucket{{le=\"{WARN_BUCKET}\"}}");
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
                    bytes_within_warn: metric_in(&after, &within) - metric_in(&before, &within),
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
        "g\ttime_ms\ta_ok\tz_ok\tsame_body\ta_served_moved\ta_other_moved\ta_bytes_observations\ta_bytes_within_warn\ta_statements\tz_statements\tz_read_rows\tz_read_bytes\tz_cpu_us\ta_ms\tz_ms\n",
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
            x.bytes_within_warn,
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
        "P: every A request one request-bytes observation, at most 128 MiB".to_string(),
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

// -- stage 2: the read cache tail gate --------------------------------------
//
// Three servers that answer from each other's memory (A, B, C) and one
// without (Z), over one fresh database. Series `i` is pushed to server
// `i % 3`, one sample every 20 s. At minute 13, after a 60 s window with
// load only, G1-G8 fill both read caches as one-hour range requests; then
// three runs of 150 s refresh each G on A and on Z every 15 s, and a second
// load-only window follows. Every figure is written as TSV under
// `PULSUS_RECENT_GATE_OUT`, the pass conditions in `tail-verdict.tsv`.
//
// ```text
// PULSUS_TEST_CLICKHOUSE=1 PULSUS_RECENT_GATE_LABELS=<labels.tsv> \
//   PULSUS_RECENT_GATE_OUT=<dir> \
//   cargo test --release -p pulsus-server --test promql_recent_gate \
//   the_recent_tail_gate -- --ignored --nocapture
// ```

/// Load until minute 13, then the first load-only window.
const TAIL_LOAD_ONLY_S: u64 = 13 * 60;
const TAIL_QUIET_S: u64 = 60;
const TAIL_RUNS: usize = 3;
const TAIL_RUN_S: u64 = 150;
const TAIL_ROUND_S: u64 = 15;
const TAIL_ROUNDS: usize = 10;
const TAIL_RSS_AT_S: u64 = 24 * 60;
/// `n_G`: Z's statements per refresh of each G. One for every G: each
/// names one metric.
const TAIL_N_G: [u64; 8] = [1; 8];

/// The rank of a `_bucket` series' `le` among its metric's distinct `le`
/// values, ascending, `+Inf` last; `None` for any other series.
fn bucket_ranks(series: &[Series]) -> Vec<Option<usize>> {
    let le_of = |s: &Series| {
        s.labels
            .iter()
            .find(|(k, _)| k == "le")
            .map(|(_, v)| v.clone())
    };
    let bound = |le: &str| -> f64 {
        if le == "+Inf" {
            f64::INFINITY
        } else {
            le.parse().unwrap_or(f64::INFINITY)
        }
    };
    let mut per_metric: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for s in series {
        if s.name.ends_with("_bucket")
            && let Some(le) = le_of(s)
        {
            per_metric.entry(&s.name).or_default().push(le);
        }
    }
    for les in per_metric.values_mut() {
        les.sort_by(|a, b| bound(a).total_cmp(&bound(b)).then_with(|| a.cmp(b)));
        les.dedup();
    }
    series
        .iter()
        .map(|s| {
            if !s.name.ends_with("_bucket") {
                return None;
            }
            let le = le_of(s)?;
            per_metric[s.name.as_str()].iter().position(|x| *x == le)
        })
        .collect()
}

/// Sample `k` of series `i`: the stage 1 value, except that a bucket takes
/// `k · (1 + rank)`, so buckets are cumulative.
fn tail_value(s: &Series, rank: Option<usize>, i: usize, k: usize) -> f64 {
    match rank {
        Some(r) => (k * (1 + r)) as f64,
        None => value(&s.name, i, k),
    }
}

/// One load round's push to one server.
struct TailPush {
    round: usize,
    server: usize,
    at_ms: i64,
    ms: f64,
    status: u16,
}

/// What the load thread shares: the stamp of the newest round every push of
/// which returned on all three servers, and every push.
#[derive(Default)]
struct TailLoad {
    complete_stamp: std::sync::atomic::AtomicI64,
    pushes: Mutex<Vec<TailPush>>,
}

/// Pushes every round, every 20 s from `start`, until `stop`: series `i`
/// to server `i % 3`, in requests of 5,000 series, one thread per server.
fn tail_load(
    ports: [u16; 3],
    series: &[Series],
    ranks: &[Option<usize>],
    start: Instant,
    stop: &AtomicBool,
    load: &TailLoad,
) {
    use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries};
    // Per server: its series' indices, chunked, and the bodies' series.
    let mut parts: Vec<Vec<(Vec<usize>, Vec<TimeSeries>)>> = Vec::new();
    for s in 0..3 {
        let idx: Vec<usize> = (0..series.len()).filter(|i| i % 3 == s).collect();
        parts.push(
            idx.chunks(PER_PUSH)
                .map(|chunk| {
                    let ts = chunk
                        .iter()
                        .map(|&i| {
                            let mut labels = series[i].labels.clone();
                            labels.push(("__name__".to_string(), series[i].name.clone()));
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
                        .collect();
                    (chunk.to_vec(), ts)
                })
                .collect(),
        );
    }
    let mut round = 0usize;
    while !stop.load(Ordering::Relaxed) {
        let due = start + TICK * round as u32;
        while let Some(left) = due.checked_duration_since(Instant::now()) {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(left.min(Duration::from_millis(200)));
        }
        let stamp = now_ms();
        let ok = std::thread::scope(|scope| {
            let handles: Vec<_> = parts
                .iter_mut()
                .enumerate()
                .map(|(server, chunks)| {
                    let port = ports[server];
                    scope.spawn(move || {
                        let mut recs = Vec::new();
                        for (idx, ts) in chunks.iter_mut() {
                            for (j, t) in ts.iter_mut().enumerate() {
                                let i = idx[j];
                                t.samples[0].value = tail_value(&series[i], ranks[i], i, round);
                                t.samples[0].timestamp = stamp;
                            }
                            let body = {
                                use prost::Message;
                                let req = pulsus_write::protocols::remote_write::WriteRequest {
                                    timeseries: std::mem::take(ts),
                                    ..Default::default()
                                };
                                let bytes = snap::raw::Encoder::new()
                                    .compress_vec(&req.encode_to_vec())
                                    .expect("snappy");
                                *ts = req.timeseries;
                                bytes
                            };
                            let at_ms = now_ms();
                            let t0 = Instant::now();
                            let status = try_http(
                                port,
                                "POST",
                                "/api/v1/write",
                                &[("Content-Type", "application/x-protobuf")],
                                &body,
                            )
                            .map_or(0, |r| r.status);
                            recs.push(TailPush {
                                round,
                                server,
                                at_ms,
                                ms: t0.elapsed().as_secs_f64() * 1000.0,
                                status,
                            });
                        }
                        recs
                    })
                })
                .collect();
            let mut ok = true;
            for h in handles {
                let recs = h.join().expect("a push thread");
                ok &= recs.iter().all(|r| r.status / 100 == 2);
                load.pushes.lock().expect("pushes").extend(recs);
            }
            ok
        });
        if ok {
            load.complete_stamp.store(stamp, Ordering::Relaxed);
        }
        round += 1;
    }
}

/// One fill or refresh.
struct TailRec {
    run: usize,
    round: usize,
    g: usize,
    side: char,
    t_ms: i64,
    status: u16,
    read_cache: String,
    through: bool,
    recent: String,
    annotated: bool,
    digest: u64,
    id: String,
    ms: f64,
    load1: f64,
    /// A only: around the request, the byte observations, the ≤ 128 MiB
    /// bucket and the range `served` count moved by these.
    bytes_observations: f64,
    bytes_within_warn: f64,
    served_moved: f64,
    /// A only (E3): the phases of the evaluation from memory the request
    /// made, in ms: resolution and A's read, the other servers' answers,
    /// the merge, the evaluation.
    phases: Option<[f64; 4]>,
}

/// E3: the lines of A's phases file.
fn phase_lines(out: &Path) -> Vec<[f64; 4]> {
    std::fs::read_to_string(out.join("tail-a-phases.raw.tsv"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| {
            let v: Vec<f64> = l.split('\t').filter_map(|x| x.parse().ok()).collect();
            <[f64; 4]>::try_from(v).ok()
        })
        .collect()
}

fn header_of(r: &Resp, name: &str) -> Option<String> {
    r.headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.clone())
}

fn digest(body: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut h);
    h.finish()
}

/// G `g` as a one-hour range ending at `t`, on `port`; returns the
/// response and its wall milliseconds.
fn tail_query(port: u16, g: usize, t: i64) -> (Resp, f64) {
    let started = Instant::now();
    let r = http(
        port,
        "GET",
        &format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=15",
            encode(G[g]),
            secs(t - 3_600_000),
            secs(t)
        ),
        &[],
        b"",
    );
    (r, started.elapsed().as_secs_f64() * 1000.0)
}

const TAIL_SERVED: &str = "pulsus_recent_range_requests_total{outcome=\"served\"}";

/// One request of G `g` at `t` on `server` (A when `a`), recorded.
#[allow(clippy::too_many_arguments)]
fn tail_ask(
    server: &Server,
    a: bool,
    run: usize,
    round: usize,
    g: usize,
    t: i64,
    out: &Path,
    recs: &mut Vec<TailRec>,
) -> String {
    let within = format!("pulsus_recent_request_bytes_bucket{{le=\"{WARN_BUCKET}\"}}");
    let before = a.then(|| server.metrics());
    let phases_before = if a { phase_lines(out).len() } else { 0 };
    let (r, ms) = tail_query(server.port, g, t);
    let after = a.then(|| server.metrics());
    let phases = a
        .then(|| phase_lines(out))
        .filter(|l| l.len() == phases_before + 1)
        .and_then(|l| l.last().copied());
    let delta = |name: &str| match (&before, &after) {
        (Some(b), Some(x)) => metric_in(x, name) - metric_in(b, name),
        _ => 0.0,
    };
    let annotated = serde_json::from_str::<serde_json::Value>(&r.body)
        .is_ok_and(|v| v.get("warnings").is_some() || v.get("infos").is_some());
    if r.status != 200 {
        let dir = out.join("tail-errors");
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(
            dir.join(format!(
                "run{run}-round{round}-g{}-{}.txt",
                g + 1,
                if a { 'a' } else { 'z' }
            )),
            &r.body,
        )
        .expect("write");
    }
    recs.push(TailRec {
        run,
        round,
        g,
        side: if a { 'A' } else { 'Z' },
        t_ms: t,
        status: r.status,
        read_cache: header_of(&r, "x-pulsus-read-cache").unwrap_or_default(),
        through: header_of(&r, "x-pulsus-read-cache-through").is_some(),
        recent: header_of(&r, "x-pulsus-recent").unwrap_or_default(),
        annotated,
        digest: digest(&r.body),
        id: query_id(&r),
        ms,
        load1: load_average(),
        bytes_observations: delta("pulsus_recent_request_bytes_count"),
        bytes_within_warn: delta(&within),
        served_moved: delta(TAIL_SERVED),
        phases,
    });
    r.body
}

/// Per statement comment: statements, rows read, bytes read, CPU
/// microseconds and wall milliseconds, once the query log stops changing.
async fn tail_query_log(db: &str, ids: &[String]) -> BTreeMap<String, [u64; 5]> {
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
            "SELECT concat(log_comment, '\t', toString(count()), '\t', toString(sum(read_rows)), \
             '\t', toString(sum(read_bytes)), '\t', \
             toString(sum(ProfileEvents['UserTimeMicroseconds'] + ProfileEvents['SystemTimeMicroseconds'])), \
             '\t', toString(sum(query_duration_ms))) AS s \
             FROM system.query_log WHERE type IN ('QueryFinish', 'ExceptionBeforeStart', \
             'ExceptionWhileProcessing') AND is_initial_query \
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
            let n = |i: usize| f[i].parse::<u64>().expect("a figure");
            out.insert(f[0].to_string(), [n(1), n(2), n(3), n(4), n(5)]);
        }
    }
    out
}

/// The CPU seconds of each of `servers` now.
fn cpu_of(servers: &[&Server]) -> Vec<f64> {
    servers.iter().map(|s| s.cpu_seconds()).collect()
}

/// Sleeps until `at`.
fn sleep_until(at: Instant) {
    if let Some(left) = at.checked_duration_since(Instant::now()) {
        std::thread::sleep(left);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the read cache tail gate before merge, run by hand: about 30 minutes"]
async fn the_recent_tail_gate() {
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
    let series = load_labels(&labels);
    let ranks = bucket_ranks(&series);
    eprintln!("[tail gate] {} series", series.len());

    let a_port: u16 = 31_969;
    let b_port: u16 = 31_970;
    let c_port: u16 = 31_971;
    let a_peer_port: u16 = 31_972;
    let b_peer_port: u16 = 31_973;
    let c_peer_port: u16 = 31_974;
    let api = [a_port, b_port, c_port];
    let peer = [a_peer_port, b_peer_port, c_peer_port];
    let z_port: u16 = 31_975;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_gate_tail")).await;
    let list = ["a", "b", "c"]
        .iter()
        .zip(peer)
        .map(|(n, p)| format!("{n}=127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    // E3: A writes the phases of each evaluation from memory here.
    let phases_path = out.join("tail-a-phases.raw.tsv");
    let _ = std::fs::remove_file(&phases_path);
    let phases_env = phases_path.to_string_lossy().into_owned();
    let abc: Vec<Server> = ["a", "b", "c"]
        .iter()
        .zip(api)
        .map(|(name, port)| {
            let mut env = vec![("PULSUS_PEERS", list.as_str()), ("PULSUS_PEER_SELF", *name)];
            if *name == "a" {
                env.push((
                    pulsus_read::metrics::promql_recent::PHASES_ENV,
                    phases_env.as_str(),
                ));
            }
            Server::launch(port, &db, &env)
        })
        .collect();
    let z = Server::launch(z_port, &db, &[]);
    Server::wait_ready(&[&abc[0], &abc[1], &abc[2], &z]);
    let (a, b, c) = (&abc[0], &abc[1], &abc[2]);
    let all = [a, b, c, &z];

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

    let start = Instant::now();
    let stop = AtomicBool::new(false);
    let load = TailLoad::default();
    let mut recs: Vec<TailRec> = Vec::new();
    // Per window, the CPU seconds of A, B, C and Z at its ends, and its
    // seconds.
    let mut quiet: Vec<(Vec<f64>, Vec<f64>, f64)> = Vec::new();
    let mut runs: Vec<(Vec<f64>, Vec<f64>, f64)> = Vec::new();
    let mut fill_ok = true;
    let mut rss: Vec<u64> = Vec::new();
    let peer_metrics = |s: &Server| {
        let m = s.metrics();
        [
            metric_in(&m, "pulsus_peer_serve_cpu_seconds_sum"),
            metric_in(&m, "pulsus_peer_serve_cpu_seconds_count"),
            metric_in(&m, "pulsus_peer_bytes_total{direction=\"sent\"}"),
            metric_in(&m, "pulsus_peer_bytes_total{direction=\"received\"}"),
        ]
    };
    let mut peer_before = Vec::new();
    let mut peer_after = Vec::new();
    std::thread::scope(|scope| {
        let loader = scope.spawn(|| tail_load(api, &series, &ranks, start, &stop, &load));
        sleep_until(start + Duration::from_secs(TAIL_LOAD_ONLY_S));
        let q0 = cpu_of(&all);
        sleep_until(start + Duration::from_secs(TAIL_LOAD_ONLY_S + TAIL_QUIET_S));
        quiet.push((q0, cpu_of(&all), TAIL_QUIET_S as f64));
        eprintln!("[tail gate] fill");
        // The fill: G1-G8, A then Z, at the newest complete round.
        let t = load
            .complete_stamp
            .load(Ordering::Relaxed)
            .div_euclid(15_000)
            * 15_000;
        for g in 0..G.len() {
            let ab = tail_ask(a, true, 0, 0, g, t, &out, &mut recs);
            let zb = tail_ask(&z, false, 0, 0, g, t, &out, &mut recs);
            fill_ok &= ab == zb;
        }
        peer_before = abc.iter().map(peer_metrics).collect();
        let runs_from = Instant::now();
        for run in 1..=TAIL_RUNS {
            let run_start = runs_from + Duration::from_secs(TAIL_RUN_S * (run as u64 - 1));
            sleep_until(run_start);
            eprintln!("[tail gate] run {run}");
            let r0 = cpu_of(&all);
            for round in 0..TAIL_ROUNDS {
                sleep_until(run_start + Duration::from_secs(TAIL_ROUND_S * round as u64));
                let t = load
                    .complete_stamp
                    .load(Ordering::Relaxed)
                    .div_euclid(15_000)
                    * 15_000;
                for g in 0..G.len() {
                    let ab = tail_ask(a, true, run, round, g, t, &out, &mut recs);
                    let zb = tail_ask(&z, false, run, round, g, t, &out, &mut recs);
                    if ab != zb {
                        let dir = out.join("tail-differ");
                        std::fs::create_dir_all(&dir).expect("dir");
                        std::fs::write(
                            dir.join(format!("run{run}-round{round}-g{}-a.json", g + 1)),
                            &ab,
                        )
                        .expect("write");
                        std::fs::write(
                            dir.join(format!("run{run}-round{round}-g{}-z.json", g + 1)),
                            &zb,
                        )
                        .expect("write");
                    }
                }
            }
            let end = run_start + Duration::from_secs(TAIL_RUN_S);
            let late = Instant::now().saturating_duration_since(end).as_secs_f64();
            sleep_until(end);
            runs.push((r0, cpu_of(&all), TAIL_RUN_S as f64 + late));
        }
        peer_after = abc.iter().map(peer_metrics).collect();
        let q0 = cpu_of(&all);
        std::thread::sleep(Duration::from_secs(TAIL_QUIET_S));
        quiet.push((q0, cpu_of(&all), TAIL_QUIET_S as f64));
        sleep_until(start + Duration::from_secs(TAIL_RSS_AT_S));
        rss = abc.iter().map(|s| s.rss_bytes()).collect();
        stop.store(true, Ordering::Relaxed);
        loader.join().expect("the load thread");
    });
    sampling.store(false, Ordering::Relaxed);
    sampler.join().expect("the load sampler");
    let samples = std::mem::take(&mut *samples.lock().expect("samples"));

    // The statements of every request.
    let ids: Vec<String> = recs.iter().map(|r| r.id.clone()).collect();
    let log = tail_query_log(db.name(), &ids).await;
    let stmt = |id: &str| log.get(id).copied().unwrap_or_default();

    // Raw figures.
    let mut s = String::from("at_ms\tload1\n");
    for (at, l) in &samples {
        writeln!(s, "{at}\t{l:.2}").expect("fmt");
    }
    std::fs::write(out.join("tail-loadavg.tsv"), s).expect("write");
    let mut s = String::from("round\tserver\tat_ms\tpush_ms\tstatus\n");
    for p in load.pushes.lock().expect("pushes").iter() {
        writeln!(
            s,
            "{}\t{}\t{}\t{:.3}\t{}",
            p.round, p.server, p.at_ms, p.ms, p.status
        )
        .expect("fmt");
    }
    std::fs::write(out.join("tail-pushes.tsv"), s).expect("write");
    let mut s = String::from(
        "run\tround\tg\tside\tt_ms\tstatus\tread_cache\tthrough\trecent\tannotated\tdigest\tquery_id\twall_ms\tload1\tbytes_observations\tbytes_within_warn\tserved_moved\tstatements\tread_rows\tread_bytes\tch_cpu_us\tch_wall_ms\n",
    );
    for r in &recs {
        let st = stmt(&r.id);
        writeln!(
            s,
            "{}\t{}\tG{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:016x}\t{}\t{:.3}\t{:.2}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            r.run,
            r.round,
            r.g + 1,
            r.side,
            r.t_ms,
            r.status,
            r.read_cache,
            r.through,
            r.recent,
            r.annotated,
            r.digest,
            r.id,
            r.ms,
            r.load1,
            r.bytes_observations,
            r.bytes_within_warn,
            r.served_moved,
            st[0],
            st[1],
            st[2],
            st[3],
            st[4]
        )
        .expect("fmt");
    }
    std::fs::write(out.join("tail-requests.tsv"), s).expect("write");

    // The CPU per refresh.
    let names = ["A", "B", "C", "Z"];
    let q: Vec<f64> = (0..4)
        .map(|x| {
            quiet.iter().map(|(b, e, _)| e[x] - b[x]).sum::<f64>()
                / quiet.iter().map(|(_, _, s)| s).sum::<f64>()
        })
        .collect();
    let per_run = (TAIL_ROUNDS * G.len()) as f64;
    let mut cpu = String::from(
        "window\tseconds\tA_cpu_s\tB_cpu_s\tC_cpu_s\tZ_cpu_s\tm_r_s\tz_r_s\tz_ch_cpu_s\tload1_mean\n",
    );
    let load_between = |from: i64, to: i64| {
        let v: Vec<f64> = samples
            .iter()
            .filter(|(at, _)| *at >= from && *at <= to)
            .map(|(_, l)| *l)
            .collect();
        if v.is_empty() {
            f64::NAN
        } else {
            v.iter().sum::<f64>() / v.len() as f64
        }
    };
    let (mut ms, mut zs) = (Vec::new(), Vec::new());
    for (i, (b, e, secs_)) in quiet.iter().enumerate() {
        writeln!(
            cpu,
            "quiet{}\t{secs_:.1}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t-\t-\t-\t-",
            i + 1,
            e[0] - b[0],
            e[1] - b[1],
            e[2] - b[2],
            e[3] - b[3]
        )
        .expect("fmt");
    }
    for (i, (b, e, secs_)) in runs.iter().enumerate() {
        let run = i + 1;
        let m_r: f64 = (0..3)
            .map(|x| (e[x] - b[x]) - q[x] * TAIL_RUN_S as f64)
            .sum::<f64>()
            / per_run;
        let z_ch: f64 = recs
            .iter()
            .filter(|r| r.run == run && r.side == 'Z')
            .map(|r| stmt(&r.id)[3] as f64 / 1e6)
            .sum();
        let z_r = ((e[3] - b[3]) - q[3] * TAIL_RUN_S as f64) / per_run + z_ch / per_run;
        let ats: Vec<i64> = recs
            .iter()
            .filter(|r| r.run == run)
            .map(|r| r.t_ms)
            .collect();
        let lm = load_between(
            ats.iter().copied().min().unwrap_or(0),
            ats.iter().copied().max().unwrap_or(0) + 30_000,
        );
        writeln!(
            cpu,
            "run{run}\t{secs_:.1}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{m_r:.6}\t{z_r:.6}\t{z_ch:.3}\t{lm:.2}",
            e[0] - b[0],
            e[1] - b[1],
            e[2] - b[2],
            e[3] - b[3]
        )
        .expect("fmt");
        ms.push(m_r);
        zs.push(z_r);
    }
    writeln!(
        cpu,
        "quiet_rate\t-\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t-\t-\t-\t-",
        q[0], q[1], q[2], q[3]
    )
    .expect("fmt");
    std::fs::write(out.join("tail-cpu.tsv"), cpu).expect("write");

    // Per G.
    let refreshes = |side: char, g: usize, run: usize| -> Vec<&TailRec> {
        recs.iter()
            .filter(|r| r.run == run && r.side == side && r.g == g)
            .collect()
    };
    let mut per_g = String::from(
        "g\tz_median_rows\tz_median_bytes\tz_median_cpu_ms\tz_median_wall_ms\td_run1_ms\td_run2_ms\td_run3_ms\tmedian_d_ms\n",
    );
    let mut t4 = Vec::new();
    for g in 0..G.len() {
        let zr: Vec<&TailRec> = (1..=TAIL_RUNS)
            .flat_map(|run| refreshes('Z', g, run))
            .collect();
        let d: Vec<f64> = (1..=TAIL_RUNS)
            .map(|run| {
                median(refreshes('A', g, run).iter().map(|r| r.ms).collect())
                    - median(refreshes('Z', g, run).iter().map(|r| r.ms).collect())
            })
            .collect();
        let md = median(d.clone());
        writeln!(
            per_g,
            "G{}\t{}\t{}\t{:.3}\t{}\t{:.3}\t{:.3}\t{:.3}\t{md:.3}",
            g + 1,
            median(zr.iter().map(|r| stmt(&r.id)[1] as f64).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[2] as f64).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[3] as f64 / 1000.0).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[4] as f64).collect()),
            d[0],
            d[1],
            d[2]
        )
        .expect("fmt");
        t4.push((g, md));
    }
    std::fs::write(out.join("tail-per-query.tsv"), per_g).expect("write");

    // E3: where A's wall goes, over the refreshes T4 scores. Means, in ms;
    // `rest` is the wall less the four phases.
    let mut e3 = String::from(
        "g\trefreshes\twith_phases\tgather_ms\tpeers_ms\tmerge_ms\tevaluate_ms\trest_ms\twall_ms\n",
    );
    for g in 0..G.len() {
        let a: Vec<&TailRec> = (1..=TAIL_RUNS)
            .flat_map(|run| refreshes('A', g, run))
            .collect();
        // Per timed refresh: the four phases, the rest and the wall.
        let cols: Vec<[f64; 6]> = a
            .iter()
            .filter_map(|r| {
                r.phases
                    .map(|p| [p[0], p[1], p[2], p[3], r.ms - p.iter().sum::<f64>(), r.ms])
            })
            .collect();
        let mean = |i: usize| {
            if cols.is_empty() {
                f64::NAN
            } else {
                cols.iter().map(|c| c[i]).sum::<f64>() / cols.len() as f64
            }
        };
        writeln!(
            e3,
            "G{}\t{}\t{}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{:.3}\t{:.3}",
            g + 1,
            a.len(),
            cols.len(),
            mean(0),
            mean(1),
            mean(2),
            mean(3),
            mean(4),
            mean(5),
        )
        .expect("fmt");
    }
    std::fs::write(out.join("tail-phases.tsv"), e3).expect("write");
    let mut peers = String::from(
        "server\tserve_cpu_s\tserve_calls\tbytes_sent\tbytes_received\trss_at_minute_24\n",
    );
    for (i, n) in ["A", "B", "C"].iter().enumerate() {
        let (b, e) = (&peer_before[i], &peer_after[i]);
        writeln!(
            peers,
            "{n}\t{:.3}\t{}\t{}\t{}\t{}",
            e[0] - b[0],
            e[1] - b[1],
            e[2] - b[2],
            e[3] - b[3],
            rss[i]
        )
        .expect("fmt");
    }
    std::fs::write(out.join("tail-peers.tsv"), peers).expect("write");

    // The verdict.
    let mut verdict = String::from("condition\tfigure\tpass\n");
    let mut pass = true;
    let mut judge = |what: &str, figure: String, ok: bool| {
        writeln!(verdict, "{what}\t{figure}\t{ok}").expect("fmt");
        pass &= ok;
    };
    let fills: Vec<&TailRec> = recs.iter().filter(|r| r.run == 0).collect();
    let bad: Vec<String> = fills
        .iter()
        .filter(|r| {
            !(r.status == 200
                && stmt(&r.id)[0] == 1
                && r.read_cache == "miss"
                && r.through
                && !r.annotated)
        })
        .map(|r| format!("{} G{}", r.side, r.g + 1))
        .collect();
    judge(
        "T0: every fill 200, 1 statement, miss, a through header, no annotation; bodies equal",
        format!(
            "{} fills; bad: {bad:?}; bodies equal: {fill_ok}",
            fills.len()
        ),
        bad.is_empty() && fill_ok && fills.len() == 2 * G.len(),
    );
    let refreshed: Vec<&TailRec> = recs.iter().filter(|r| r.run > 0).collect();
    let bad_a: Vec<String> = refreshed
        .iter()
        .filter(|r| r.side == 'A')
        .filter(|r| {
            !(r.status == 200
                && r.read_cache == "hit"
                && r.recent == "served"
                && stmt(&r.id)[0] == 0)
        })
        .map(|r| {
            format!(
                "run{} round{} G{}: {} {} {} {}",
                r.run,
                r.round,
                r.g + 1,
                r.status,
                r.read_cache,
                r.recent,
                stmt(&r.id)[0]
            )
        })
        .collect();
    let bad_z: Vec<String> = refreshed
        .iter()
        .filter(|r| r.side == 'Z')
        .filter(|r| !(r.status == 200 && r.read_cache == "hit" && stmt(&r.id)[0] == TAIL_N_G[r.g]))
        .map(|r| {
            format!(
                "run{} round{} G{}: {} {} {}",
                r.run,
                r.round,
                r.g + 1,
                r.status,
                r.read_cache,
                stmt(&r.id)[0]
            )
        })
        .collect();
    let n_a = refreshed.iter().filter(|r| r.side == 'A').count();
    judge(
        "T1: every A refresh 200, hit, served, 0 statements; every Z refresh 200, hit, n_G statements",
        format!("{n_a} A refreshes; bad A: {bad_a:?}; bad Z: {bad_z:?}"),
        bad_a.is_empty() && bad_z.is_empty() && n_a == TAIL_RUNS * TAIL_ROUNDS * G.len(),
    );
    let mut differ = Vec::new();
    for pair in refreshed.chunks(2) {
        if pair.len() != 2 || pair[0].digest != pair[1].digest {
            differ.push(format!(
                "run{} round{} G{}",
                pair[0].run,
                pair[0].round,
                pair[0].g + 1
            ));
        }
    }
    judge(
        "T2: every pair, A's body = Z's body",
        format!("{} pairs; differ: {differ:?}", refreshed.len() / 2),
        differ.is_empty(),
    );
    let (mm, mz) = (median(ms.clone()), median(zs.clone()));
    judge(
        "T3: CPU per refresh, median m_r < median z_r",
        format!("m {ms:.6?} (median {mm:.6} s) vs z {zs:.6?} (median {mz:.6} s)"),
        mm < mz,
    );
    for (g, md) in &t4 {
        judge(
            &format!(
                "T4: G{} median over runs of (A median wall - Z median wall) <= 0",
                g + 1
            ),
            format!("{md:.3} ms"),
            *md <= 0.0,
        );
    }
    let bad_t5: Vec<String> = refreshed
        .iter()
        .filter(|r| r.side == 'A' && !(r.bytes_observations == 1.0 && r.bytes_within_warn == 1.0))
        .map(|r| format!("run{} round{} G{}", r.run, r.round, r.g + 1))
        .collect();
    let served: f64 = refreshed
        .iter()
        .filter(|r| r.side == 'A')
        .map(|r| r.served_moved)
        .sum();
    judge(
        "T5: each A refresh one byte observation at most 128 MiB; range served +240",
        format!("bad: {bad_t5:?}; served +{served}"),
        bad_t5.is_empty() && served == (TAIL_RUNS * TAIL_ROUNDS * G.len()) as f64,
    );
    let max_load = samples.iter().map(|(_, l)| *l).fold(0.0, f64::max);
    writeln!(
        verdict,
        "REPORTED: load average\tmax {max_load:.2} over {} samples\t-",
        samples.len()
    )
    .expect("fmt");
    for (i, n) in names.iter().enumerate() {
        writeln!(
            verdict,
            "REPORTED: {n} load-only CPU\t{:.4} s per s\t-",
            q[i]
        )
        .expect("fmt");
    }
    std::fs::write(out.join("tail-verdict.tsv"), &verdict).expect("write");
    eprintln!("{verdict}");
    drop(abc);
    drop(z);
    assert!(pass, "a gate condition failed:\n{verdict}");
}

// -- issue #917 stage 3: the shared read cache gates ------------------------
//
// Both reuse the tail gate's setup: A, B and C with `PULSUS_PEERS`, Z
// without, the dev labels loaded every 20 s, and a first 60 s load-only
// window at minute 13.
//
// ```text
// PULSUS_TEST_CLICKHOUSE=1 PULSUS_RECENT_GATE_LABELS=<labels.tsv> \
//   PULSUS_RECENT_GATE_OUT=<dir> \
//   cargo test --release -p pulsus-server --test promql_recent_gate \
//   <the_shared_cache_gate | the_rolling_restart_gate> -- --ignored --nocapture
// ```

const SHARE_RUNS: usize = 3;
/// The rolling restart gate: rounds before the first restart, the run's end
/// and the window of no statement, after the last restart.
const ROLL_LEAD_S: u64 = 180;
const ROLL_END_S: u64 = 22 * 60;
const ROLL_QUIET_FROM_S: u64 = 20 * 60;
const ROLL_TIMEOUT: Duration = Duration::from_secs(10);

/// Sets the load thread's stop flag when dropped, so a failure inside the
/// scope stops the load before the scope joins it.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// A series of `/metrics` whose labels include every pair of `labels`;
/// `0` when absent.
fn metric_with(body: &str, name: &str, labels: &[(&str, &str)]) -> f64 {
    body.lines()
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.rsplit_once(' '))
        .find(|(series, _)| {
            let (n, rest) = series.split_once('{').unwrap_or((series, ""));
            n == name
                && labels
                    .iter()
                    .all(|(k, v)| rest.contains(&format!("{k}=\"{v}\"")))
        })
        .and_then(|(_, v)| v.parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// `pulsus_read_cache_peer_lookup_seconds`: its count and the observations
/// at most 0.01 s.
fn lookups(body: &str) -> (f64, f64) {
    let name = "pulsus_read_cache_peer_lookup_seconds";
    let within = body
        .lines()
        .filter_map(|l| l.strip_prefix(&format!("{name}_bucket{{le=\"")))
        .filter_map(|rest| {
            let (le, v) = rest.split_once("\"} ")?;
            Some((le.parse::<f64>().ok()?, v.trim().parse::<f64>().ok()?))
        })
        .find(|(le, _)| (le - 0.01).abs() < 1e-9)
        .map_or(0.0, |(_, v)| v);
    (metric_in(body, &format!("{name}_count")), within)
}

/// A server's environment beyond the rig's own.
type Env = Vec<(String, String)>;

/// `pulsus_read_cache_peer_lookup_seconds_sum`, in seconds.
fn lookup_sum(body: &str) -> f64 {
    metric_in(body, "pulsus_read_cache_peer_lookup_seconds_sum")
}

/// The label cache's committed passes and its fallbacks to SQL over every
/// reason, and the reasons that have any.
fn label_cache_state(body: &str) -> (f64, f64, Vec<String>) {
    let mut misses = 0.0;
    let mut reasons = Vec::new();
    for l in body
        .lines()
        .filter(|l| l.starts_with("pulsus_label_cache_misses_total{"))
    {
        if let Some((series, v)) = l.rsplit_once(' ')
            && let Ok(v) = v.parse::<f64>()
        {
            misses += v;
            if v > 0.0 {
                reasons.push(format!("{series}={v}"));
            }
        }
    }
    (
        metric_in(body, "pulsus_label_cache_refreshes_total"),
        misses,
        reasons,
    )
}

/// The tail gate's servers: A, B and C with the peer list, Z without.
/// Returns them and each of A, B and C's environment.
fn share_servers(
    db: &live_db::ScopedDb,
    api: [u16; 3],
    peer: [u16; 3],
    z_port: u16,
) -> (Vec<Option<Server>>, Server, Vec<Env>) {
    let list = ["a", "b", "c"]
        .iter()
        .zip(peer)
        .map(|(n, p)| format!("{n}=127.0.0.1:{p}"))
        .collect::<Vec<_>>()
        .join(",");
    let envs: Vec<Env> = ["a", "b", "c"]
        .iter()
        .map(|name| {
            vec![
                ("PULSUS_PEERS".to_string(), list.clone()),
                ("PULSUS_PEER_SELF".to_string(), name.to_string()),
            ]
        })
        .collect();
    let abc: Vec<Server> = envs
        .iter()
        .zip(api)
        .map(|(env, port)| {
            let env: Vec<(&str, &str)> =
                env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            Server::launch(port, db, &env)
        })
        .collect();
    let z = Server::launch(z_port, db, &[]);
    Server::wait_ready(&[&abc[0], &abc[1], &abc[2], &z]);
    (abc.into_iter().map(Some).collect(), z, envs)
}

fn spawn_with(port: u16, db: &live_db::ScopedDb, env: &[(String, String)]) -> Server {
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    Server::spawn(port, db, &env)
}

/// The newest complete round's stamp, floored to 15 s.
fn round_stamp(load: &TailLoad) -> i64 {
    load.complete_stamp
        .load(Ordering::Relaxed)
        .div_euclid(15_000)
        * 15_000
}

/// One range request of `text`, `(t − 1 h, t]` at 15 s, on `port`, within
/// `within`; `None` past it.
fn range_ask(port: u16, text: &str, t: i64, within: Duration) -> (Option<Resp>, f64) {
    let started = Instant::now();
    let r = try_http_within(
        port,
        "GET",
        &format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=15",
            encode(text),
            secs(t - 3_600_000),
            secs(t)
        ),
        &[],
        b"",
        within,
    );
    (r, started.elapsed().as_secs_f64() * 1000.0)
}

/// One request of a stage 3 gate.
#[derive(Clone)]
struct ShareRec {
    run: usize,
    phase: &'static str,
    server: char,
    g: usize,
    t_ms: i64,
    status: u16,
    read_cache: String,
    recent: String,
    through: bool,
    annotated: bool,
    digest: u64,
    id: String,
    ms: f64,
}

fn share_rec(
    run: usize,
    phase: &'static str,
    server: char,
    g: usize,
    t: i64,
    r: Option<Resp>,
    ms: f64,
) -> (ShareRec, String) {
    let Some(r) = r else {
        return (
            ShareRec {
                run,
                phase,
                server,
                g,
                t_ms: t,
                status: 0,
                read_cache: String::new(),
                recent: String::new(),
                through: false,
                annotated: false,
                digest: 0,
                id: String::new(),
                ms,
            },
            String::new(),
        );
    };
    let annotated = serde_json::from_str::<serde_json::Value>(&r.body)
        .is_ok_and(|v| v.get("warnings").is_some() || v.get("infos").is_some());
    (
        ShareRec {
            run,
            phase,
            server,
            g,
            t_ms: t,
            status: r.status,
            read_cache: header_of(&r, "x-pulsus-read-cache").unwrap_or_default(),
            recent: header_of(&r, "x-pulsus-recent").unwrap_or_default(),
            through: header_of(&r, "x-pulsus-read-cache-through").is_some(),
            annotated,
            digest: digest(&r.body),
            id: header_of(&r, "x-pulsus-query-id").unwrap_or_default(),
            ms,
        },
        r.body,
    )
}

fn write_share_recs(path: &Path, recs: &[ShareRec], stmt: &dyn Fn(&str) -> [u64; 5]) {
    let mut s = String::from(
        "run\tphase\tserver\tg\tt_ms\tstatus\tread_cache\trecent\tthrough\tannotated\tdigest\tquery_id\twall_ms\tstatements\tread_rows\tread_bytes\tch_cpu_us\tch_wall_ms\n",
    );
    for r in recs {
        let st = stmt(&r.id);
        writeln!(
            s,
            "{}\t{}\t{}\tG{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:016x}\t{}\t{:.3}\t{}\t{}\t{}\t{}\t{}",
            r.run,
            r.phase,
            r.server,
            r.g + 1,
            r.t_ms,
            r.status,
            r.read_cache,
            r.recent,
            r.through,
            r.annotated,
            r.digest,
            r.id,
            r.ms,
            st[0],
            st[1],
            st[2],
            st[3],
            st[4]
        )
        .expect("fmt");
    }
    std::fs::write(path, s).expect("write");
}

/// Each TCP connection to one of `ports` seen established, by sampling the
/// kernel's table every 250 ms until `stop`: `(remote port, local port)`
/// and when it was first seen. A connection that opens and closes between
/// two samples is not seen.
fn sample_connections(ports: &[u16], stop: &AtomicBool) -> BTreeMap<(u16, u16), Instant> {
    let mut seen = BTreeMap::new();
    let number_of = |end: &str| {
        end.rsplit_once(':')
            .and_then(|(_, p)| p.parse::<u16>().ok())
    };
    while !stop.load(Ordering::Relaxed) {
        if let Ok(out) = Command::new("/usr/bin/ss")
            .args(["-tnH", "state", "established"])
            .output()
        {
            for line in String::from_utf8_lossy(&out.stdout).lines() {
                let f: Vec<&str> = line.split_whitespace().collect();
                if f.len() < 4 {
                    continue;
                }
                let (Some(local), Some(remote)) = (number_of(f[2]), number_of(f[3])) else {
                    continue;
                };
                if ports.contains(&remote) {
                    seen.entry((remote, local)).or_insert_with(Instant::now);
                }
            }
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    seen
}

/// The CPU seconds of A, B, C and Z now; a stopped server reads 0.
fn cpu_all(abc: &[Option<Server>], z: &Server) -> Vec<f64> {
    abc.iter()
        .map(|s| s.as_ref().map_or(0.0, |s| s.cpu_seconds()))
        .chain([z.cpu_seconds()])
        .collect()
}

/// **The shared cache gate** (§11): a key A filled is copied by B, which
/// evaluates only the points after it; Z evaluates every request in full.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the shared read cache gate before merge, run by hand: about 20 minutes"]
async fn the_shared_cache_gate() {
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
    let series = load_labels(&labels);
    let ranks = bucket_ranks(&series);
    eprintln!("[share gate] {} series", series.len());

    let a_port: u16 = 31_976;
    let b_port: u16 = 31_977;
    let c_port: u16 = 31_978;
    let a_peer_port: u16 = 31_979;
    let b_peer_port: u16 = 31_980;
    let c_peer_port: u16 = 31_981;
    let z_port: u16 = 31_982;
    let api = [a_port, b_port, c_port];
    let peer = [a_peer_port, b_peer_port, c_peer_port];
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_gate_share")).await;
    let (abc, z, _envs) = share_servers(&db, api, peer, z_port);
    let srv = |i: usize| abc[i].as_ref().expect("runs");

    let start = Instant::now();
    let stop = AtomicBool::new(false);
    let load = TailLoad::default();
    let mut recs: Vec<ShareRec> = Vec::new();
    let mut bodies: BTreeMap<(usize, &'static str, char, usize), String> = BTreeMap::new();
    let mut quiet: Vec<(Vec<f64>, Vec<f64>, f64)> = Vec::new();
    // Per run: (B's copy phase, Z's copy phase) as (CPU before, after, s).
    #[allow(clippy::type_complexity)]
    let mut copy_cpu: Vec<((Vec<f64>, Vec<f64>, f64), (Vec<f64>, Vec<f64>, f64))> = Vec::new();
    // Per run: B's copies around its copy phase, and its lookups around
    // its miss phase.
    let mut copies: Vec<(f64, f64)> = Vec::new();
    let mut lookup: Vec<((f64, f64), (f64, f64))> = Vec::new();
    // Per run: B's lookups around its copy phase, as (count, within 0.01 s,
    // sum s) before and after.
    #[allow(clippy::type_complexity)]
    let mut copy_lookup: Vec<((f64, f64, f64), (f64, f64, f64))> = Vec::new();
    // Per copy on B: (run, g, wall ms, lookup ms, lookups observed).
    let mut split: Vec<(usize, usize, f64, f64, f64)> = Vec::new();
    // Per run: B's instrumented copy phase as (CPU before, after, s).
    #[allow(clippy::type_complexity)]
    let mut split_cpu: Vec<(Vec<f64>, Vec<f64>, f64)> = Vec::new();
    let peer_metrics = |s: &Server| {
        let m = s.metrics();
        [
            metric_in(&m, "pulsus_peer_serve_cpu_seconds_sum"),
            metric_in(&m, "pulsus_peer_bytes_total{direction=\"sent\"}"),
            metric_in(&m, "pulsus_peer_bytes_total{direction=\"received\"}"),
            metric_in(&m, "pulsus_peer_call_seconds_sum"),
            metric_in(&m, "pulsus_peer_call_seconds_count"),
        ]
    };
    let mut peer_before = Vec::new();
    let mut peer_after = Vec::new();
    // Connections to ClickHouse and to the peer listeners, the whole gate.
    let sampling_done = AtomicBool::new(false);
    let mut conns: BTreeMap<(u16, u16), Instant> = BTreeMap::new();
    let mut runs_window = (start, start);
    std::thread::scope(|scope| {
        let loader = scope.spawn(|| tail_load(api, &series, &ranks, start, &stop, &load));
        let _stop = StopOnDrop(&stop);
        let _sampling = StopOnDrop(&sampling_done);
        let watched: Vec<u16> = [live_db::ch_http_port()].into_iter().chain(peer).collect();
        let done = &sampling_done;
        let sampler = scope.spawn(move || sample_connections(&watched, done));
        sleep_until(start + Duration::from_secs(TAIL_LOAD_ONLY_S));
        let q0 = cpu_all(&abc, &z);
        sleep_until(start + Duration::from_secs(TAIL_LOAD_ONLY_S + TAIL_QUIET_S));
        quiet.push((q0, cpu_all(&abc, &z), TAIL_QUIET_S as f64));
        peer_before = (0..3).map(|i| peer_metrics(srv(i))).collect();
        runs_window.0 = Instant::now();
        for run in 1..=SHARE_RUNS {
            eprintln!("[share gate] run {run}");
            let t = round_stamp(&load);
            let k = |g: usize| format!("{}{}", G[g], " ".repeat(run));
            let m = |g: usize| format!("{}{}", G[g], " ".repeat(run + 3));
            // One request of `text(g)` on `port`, recorded.
            let one = |phase: &'static str,
                       server: char,
                       port: u16,
                       g: usize,
                       text: &dyn Fn(usize) -> String,
                       recs: &mut Vec<ShareRec>,
                       bodies: &mut BTreeMap<(usize, &'static str, char, usize), String>|
             -> f64 {
                let (r, ms) = range_ask(port, &text(g), t, Duration::from_secs(300));
                let (rec, body) = share_rec(run, phase, server, g, t, r, ms);
                recs.push(rec);
                bodies.insert((run, phase, server, g), body);
                ms
            };
            let ask = |phase: &'static str,
                           server: char,
                           port: u16,
                           text: &dyn Fn(usize) -> String,
                           recs: &mut Vec<ShareRec>,
                           bodies: &mut BTreeMap<(usize, &'static str, char, usize), String>| {
                for g in 0..G.len() {
                    one(phase, server, port, g, text, recs, bodies);
                }
            };
            ask("fill", 'A', api[0], &k, &mut recs, &mut bodies);
            let c0 = srv(1).metric("pulsus_read_cache_copies_total");
            let lk = |body: &str| {
                let (n, w) = lookups(body);
                (n, w, lookup_sum(body))
            };
            let cl0 = lk(&srv(1).metrics());
            // The judged copy phase: queries only.
            let (b0, at) = (cpu_all(&abc, &z), Instant::now());
            ask("copy", 'B', api[1], &k, &mut recs, &mut bodies);
            let b = (b0, cpu_all(&abc, &z), at.elapsed().as_secs_f64());
            copy_lookup.push((cl0, lk(&srv(1).metrics())));
            copies.push((c0, srv(1).metric("pulsus_read_cache_copies_total")));
            let (z0, at) = (cpu_all(&abc, &z), Instant::now());
            ask("copy", 'Z', z_port, &k, &mut recs, &mut bodies);
            copy_cpu.push((b, (z0, cpu_all(&abc, &z), at.elapsed().as_secs_f64())));
            let l0 = lookups(&srv(1).metrics());
            ask("miss", 'B', api[1], &m, &mut recs, &mut bodies);
            lookup.push((l0, lookups(&srv(1).metrics())));
            ask("miss", 'Z', z_port, &m, &mut recs, &mut bodies);
            // The split, on keys of its own filled on A: B's copies one by
            // one, its lookup histogram read around each (16 metrics
            // requests), giving the lookup's share of each copy and the rest.
            let sk = |g: usize| format!("{}{}", G[g], " ".repeat(run + 6));
            ask("split-fill", 'A', api[0], &sk, &mut recs, &mut bodies);
            let (s0, at) = (cpu_all(&abc, &z), Instant::now());
            for g in 0..G.len() {
                let before = lk(&srv(1).metrics());
                let ms = one("split-copy", 'B', api[1], g, &sk, &mut recs, &mut bodies);
                let after = lk(&srv(1).metrics());
                split.push((
                    run,
                    g,
                    ms,
                    (after.2 - before.2) * 1000.0,
                    after.0 - before.0,
                ));
            }
            split_cpu.push((s0, cpu_all(&abc, &z), at.elapsed().as_secs_f64()));
        }
        peer_after = (0..3).map(|i| peer_metrics(srv(i))).collect();
        runs_window.1 = Instant::now();
        let q0 = cpu_all(&abc, &z);
        std::thread::sleep(Duration::from_secs(TAIL_QUIET_S));
        quiet.push((q0, cpu_all(&abc, &z), TAIL_QUIET_S as f64));
        stop.store(true, Ordering::Relaxed);
        loader.join().expect("the load thread");
        sampling_done.store(true, Ordering::Relaxed);
        conns = sampler.join().expect("the connection sampler");
    });

    let ids: Vec<String> = recs
        .iter()
        .map(|r| r.id.clone())
        .filter(|i| !i.is_empty())
        .collect();
    let log = tail_query_log(db.name(), &ids).await;
    let stmt = |id: &str| log.get(id).copied().unwrap_or_default();
    write_share_recs(&out.join("share-requests.tsv"), &recs, &stmt);

    // CPU: the quiet rates, then m_r and z_r per run.
    let q: Vec<f64> = (0..4)
        .map(|x| {
            quiet.iter().map(|(b, e, _)| e[x] - b[x]).sum::<f64>()
                / quiet.iter().map(|(_, _, s)| s).sum::<f64>()
        })
        .collect();
    let mut cpu = String::from(
        "run\tb_copy_s\tz_copy_s\tm_r_s\tz_r_s\tz_ch_cpu_s\td_r_s\tsplit_copy_s\tm_r_split_s\td_r_split_s\n",
    );
    let mut ds = Vec::new();
    let mut ds_split = Vec::new();
    for (i, ((bb, be, bs), (zb, ze, zs))) in copy_cpu.iter().enumerate() {
        let run = i + 1;
        let m_r: f64 = (0..3).map(|x| (be[x] - bb[x]) - q[x] * bs).sum();
        let z_ch: f64 = recs
            .iter()
            .filter(|r| r.run == run && r.phase == "copy" && r.server == 'Z')
            .map(|r| stmt(&r.id)[3] as f64 / 1e6)
            .sum();
        let z_r = (ze[3] - zb[3]) - q[3] * zs + z_ch;
        let d = m_r - z_r;
        // The same, over the instrumented copies on their own keys.
        let (sb, se, ss) = &split_cpu[i];
        let m_s: f64 = (0..3).map(|x| (se[x] - sb[x]) - q[x] * ss).sum();
        let d_s = m_s - z_r;
        writeln!(
            cpu,
            "{run}\t{bs:.3}\t{zs:.3}\t{m_r:.6}\t{z_r:.6}\t{z_ch:.6}\t{d:.6}\t{ss:.3}\t{m_s:.6}\t{d_s:.6}"
        )
        .expect("fmt");
        ds.push(d);
        ds_split.push(d_s);
    }
    writeln!(
        cpu,
        "quiet_rate\t{:.4}\t{:.4}\t{:.4}\t{:.4}\t-\t-",
        q[0], q[1], q[2], q[3]
    )
    .expect("fmt");
    std::fs::write(out.join("share-cpu.tsv"), cpu).expect("write");

    // Reported: Z's per-G statement costs, A's serve CPU, the peer bytes.
    let mut per_g =
        String::from("g\tz_median_rows\tz_median_bytes\tz_median_cpu_ms\tz_median_wall_ms\n");
    for g in 0..G.len() {
        let zr: Vec<&ShareRec> = recs
            .iter()
            .filter(|r| r.server == 'Z' && r.g == g)
            .collect();
        writeln!(
            per_g,
            "G{}\t{}\t{}\t{:.3}\t{}",
            g + 1,
            median(zr.iter().map(|r| stmt(&r.id)[1] as f64).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[2] as f64).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[3] as f64 / 1000.0).collect()),
            median(zr.iter().map(|r| stmt(&r.id)[4] as f64).collect()),
        )
        .expect("fmt");
    }
    std::fs::write(out.join("share-per-query.tsv"), per_g).expect("write");
    let mut s = String::from("run\tg\twall_ms\tlookup_ms\trest_ms\tlookups\n");
    for (run, g, wall, lk, n) in &split {
        writeln!(
            s,
            "{run}\tG{}\t{wall:.3}\t{lk:.3}\t{:.3}\t{n}",
            g + 1,
            wall - lk
        )
        .expect("fmt");
    }
    std::fs::write(out.join("share-copy-split.tsv"), s).expect("write");
    let mut s = String::from("run\tphase\tlookups\twithin_0.01s\tsum_s\n");
    for (i, ((c0, w0, s0), (c1, w1, s1))) in copy_lookup.iter().enumerate() {
        writeln!(
            s,
            "{}\tcopy\t{}\t{}\t{:.6}",
            i + 1,
            c1 - c0,
            w1 - w0,
            s1 - s0
        )
        .expect("fmt");
    }
    for (i, ((c0, w0), (c1, w1))) in lookup.iter().enumerate() {
        writeln!(s, "{}\tmiss\t{}\t{}\t-", i + 1, c1 - c0, w1 - w0).expect("fmt");
    }
    std::fs::write(out.join("share-lookup-phases.tsv"), s).expect("write");
    let mut peers = String::from("server\tserve_cpu_s\tbytes_sent\tbytes_received\n");
    for (i, n) in ["A", "B", "C"].iter().enumerate() {
        let (b, e) = (&peer_before[i], &peer_after[i]);
        writeln!(
            peers,
            "{n}\t{:.6}\t{}\t{}",
            e[0] - b[0],
            e[1] - b[1],
            e[2] - b[2]
        )
        .expect("fmt");
    }
    std::fs::write(out.join("share-peers.tsv"), peers).expect("write");
    // Reported: connections opened, and the peer calls' mean time.
    let clickhouse = live_db::ch_http_port();
    let count = |to_peer: bool, from: Instant, to: Instant| {
        conns
            .iter()
            .filter(|((remote, _), at)| {
                (*remote != clickhouse) == to_peer && **at >= from && **at <= to
            })
            .count()
    };
    let end = Instant::now();
    let mut c = String::from("to\twhole_gate\truns_window\n");
    writeln!(
        c,
        "clickhouse\t{}\t{}",
        count(false, start, end),
        count(false, runs_window.0, runs_window.1)
    )
    .expect("fmt");
    writeln!(
        c,
        "peers\t{}\t{}",
        count(true, start, end),
        count(true, runs_window.0, runs_window.1)
    )
    .expect("fmt");
    let (sum, n): (f64, f64) = (0..3)
        .map(|i| {
            (
                peer_after[i][3] - peer_before[i][3],
                peer_after[i][4] - peer_before[i][4],
            )
        })
        .fold((0.0, 0.0), |(s, k), (a, b)| (s + a, k + b));
    writeln!(
        c,
        "peer_call_mean_ms\t-\t{:.3} over {n} calls",
        if n > 0.0 { sum / n * 1000.0 } else { f64::NAN }
    )
    .expect("fmt");
    std::fs::write(out.join("share-connections.tsv"), &c).expect("write");
    eprintln!("{c}");

    // The verdict.
    let mut verdict = String::from("condition\tfigure\tpass\n");
    let mut pass = true;
    let mut judge = |what: &str, figure: String, ok: bool| {
        writeln!(verdict, "{what}\t{figure}\t{ok}").expect("fmt");
        pass &= ok;
    };
    let of = |phase: &str, server: char| -> Vec<&ShareRec> {
        recs.iter()
            .filter(|r| r.phase == phase && r.server == server)
            .collect()
    };
    let label = |r: &ShareRec| {
        format!(
            "run{} {} {} G{}: {} {} {} {}",
            r.run,
            r.phase,
            r.server,
            r.g + 1,
            r.status,
            r.read_cache,
            r.recent,
            stmt(&r.id)[0]
        )
    };
    let fills = of("fill", 'A');
    let bad: Vec<String> = fills
        .iter()
        .filter(|r| {
            !(r.status == 200
                && r.read_cache == "miss"
                && r.through
                && !r.annotated
                && stmt(&r.id)[0] == 1)
        })
        .map(|r| label(r))
        .collect();
    judge(
        "U0: every fill on A 200, miss, a through header, no annotation, 1 statement",
        format!("{} fills; bad: {bad:?}", fills.len()),
        bad.is_empty() && fills.len() == SHARE_RUNS * G.len(),
    );
    let copies_b = of("copy", 'B');
    let bad_b: Vec<String> = copies_b
        .iter()
        .filter(|r| {
            !(r.status == 200
                && r.read_cache == "hit"
                && r.recent == "served"
                && stmt(&r.id)[0] == 0)
        })
        .map(|r| label(r))
        .collect();
    let bad_full: Vec<String> = of("copy", 'Z')
        .into_iter()
        .chain(of("miss", 'Z'))
        .chain(of("miss", 'B'))
        .filter(|r| !(r.status == 200 && stmt(&r.id)[0] == TAIL_N_G[r.g]))
        .map(label)
        .collect();
    let copied: Vec<f64> = copies.iter().map(|(b, a)| a - b).collect();
    judge(
        "U1: every copy on B 200, hit, served, 0 statements, copies +8 a run; every other n_G statements",
        format!(
            "{} copies; bad B: {bad_b:?}; copies per run {copied:?}; bad full: {bad_full:?}",
            copies_b.len()
        ),
        bad_b.is_empty()
            && copies_b.len() == SHARE_RUNS * G.len()
            && copied.iter().all(|c| *c == G.len() as f64)
            && bad_full.is_empty(),
    );
    let mut differ = Vec::new();
    for run in 1..=SHARE_RUNS {
        for phase in ["copy", "miss"] {
            for g in 0..G.len() {
                let b = bodies.get(&(run, phase, 'B', g));
                let zb = bodies.get(&(run, phase, 'Z', g));
                if b.is_none() || b != zb || b.is_some_and(|b| b.is_empty()) {
                    differ.push(format!("run{run} {phase} G{}", g + 1));
                }
            }
        }
    }
    judge(
        "U2: B's body = Z's body, every copy and miss",
        format!("differ: {differ:?}"),
        differ.is_empty(),
    );
    let md = median(ds.clone());
    judge(
        "U3: median over runs of d_r = m_r - z_r < 0 (B's copies, queries only)",
        format!("d {ds:.6?} (median {md:.6} s)"),
        md < 0.0,
    );
    let added: Vec<(f64, f64)> = lookup
        .iter()
        .map(|((c0, w0), (c1, w1))| (c1 - c0, w1 - w0))
        .collect();
    let fast = added.iter().filter(|(_, w)| *w == G.len() as f64).count();
    judge(
        "U4: each miss phase adds 8 lookups; all 8 within 0.01 s in 2 of 3 runs",
        format!("(added, within 0.01 s) per run: {added:?}"),
        added.iter().all(|(c, _)| *c == G.len() as f64) && fast >= 2,
    );
    let split_copies: Vec<String> = recs
        .iter()
        .filter(|r| r.phase == "split-copy")
        .filter(|r| !(r.status == 200 && r.read_cache == "hit" && stmt(&r.id)[0] == 0))
        .map(label)
        .collect();
    writeln!(
        verdict,
        "REPORTED: d_r over the instrumented copies (16 metrics requests on B in each run)\td {ds_split:.6?} (median {:.6} s); split copies not hit with 0 statements: {split_copies:?}\t-",
        median(ds_split.clone())
    )
    .expect("fmt");
    std::fs::write(out.join("share-verdict.tsv"), &verdict).expect("write");
    eprintln!("{verdict}");
    drop(abc);
    drop(z);
    assert!(pass, "a gate condition failed:\n{verdict}");
}

/// One round of a server in the rolling restart gate.
struct RollRound {
    server: usize,
    eligible: bool,
    at_ms: i64,
    copies: (f64, f64),
    lookups: (f64, f64),
    hits: usize,
}

/// One request of the rolling restart gate and its pair on Z.
struct RollRec {
    server: usize,
    eligible: bool,
    at_ms: i64,
    rec: ShareRec,
    z: ShareRec,
    /// Around the server's request: its label cache's committed passes and
    /// SQL fallbacks moved by these, and the fallback reasons after it.
    passes_moved: f64,
    misses_moved: f64,
    miss_reasons: Vec<String>,
    /// Around the server's request: the samples and cache calls it made,
    /// by peer and result, moved by these.
    peer_calls_moved: Vec<String>,
}

/// `pulsus_peer_calls_total` of the samples and cache calls, by label set:
/// a follower's label cache calls are its own, not a request's.
fn query_peer_calls(body: &str) -> BTreeMap<String, f64> {
    body.lines()
        .filter(|l| {
            l.starts_with("pulsus_peer_calls_total{")
                && !l.contains("call=\"members\"")
                && !l.contains("call=\"labels\"")
        })
        .filter_map(|l| {
            let (series, v) = l.rsplit_once(' ')?;
            Some((series.to_string(), v.parse::<f64>().ok()?))
        })
        .collect()
}

/// One round of server `i`: G1-G8 at the newest complete round, each also
/// sent to Z, every request within 10 s.
fn roll_round(
    i: usize,
    eligible: bool,
    api: [u16; 3],
    z_port: u16,
    load: &TailLoad,
    recs: &Mutex<Vec<RollRec>>,
    rounds: &Mutex<Vec<RollRound>>,
) {
    let t = round_stamp(load);
    let at_ms = now_ms();
    let read = |port: u16| {
        try_http_within(port, "GET", "/metrics", &[], b"", ROLL_TIMEOUT).map_or((0.0, 0.0), |r| {
            (
                metric_in(&r.body, "pulsus_read_cache_copies_total"),
                lookups(&r.body).0,
            )
        })
    };
    let (c0, l0) = read(api[i]);
    let mut hits = 0;
    let labels = || {
        try_http_within(api[i], "GET", "/metrics", &[], b"", ROLL_TIMEOUT)
            .map_or(((0.0, 0.0, Vec::new()), BTreeMap::new()), |r| {
                (label_cache_state(&r.body), query_peer_calls(&r.body))
            })
    };
    for (g, text) in G.iter().enumerate() {
        let ((p0, m0, _), calls0) = labels();
        let (r, ms) = range_ask(api[i], text, t, ROLL_TIMEOUT);
        let ((p1, m1, miss_reasons), calls1) = labels();
        let peer_calls_moved: Vec<String> = calls1
            .iter()
            .filter_map(|(k, v)| {
                let d = v - calls0.get(k).copied().unwrap_or(0.0);
                (d != 0.0).then(|| format!("{k} +{d}"))
            })
            .collect();
        let (rec, _) = share_rec(0, "round", ['A', 'B', 'C'][i], g, t, r, ms);
        let (r, ms) = range_ask(z_port, text, t, ROLL_TIMEOUT);
        let (z, _) = share_rec(0, "round", 'Z', g, t, r, ms);
        hits += usize::from(rec.read_cache == "hit");
        recs.lock().expect("recs").push(RollRec {
            server: i,
            eligible,
            at_ms,
            rec,
            z,
            passes_moved: p1 - p0,
            misses_moved: m1 - m0,
            miss_reasons,
            peer_calls_moved,
        });
    }
    let (c1, l1) = read(api[i]);
    rounds.lock().expect("rounds").push(RollRound {
        server: i,
        eligible,
        at_ms,
        copies: (c0, c1),
        lookups: (l0, l1),
        hits,
    });
}

/// **The rolling restart gate** (§11.1): A, B and C refresh G1-G8 every
/// 15 s and are restarted in turn; each restarted server copies the eight
/// entries, then hits its own copies, and every answer equals Z's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the rolling restart gate before merge, run by hand on the release build: about 39 minutes"]
async fn the_rolling_restart_gate() {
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
    let series = load_labels(&labels);
    let ranks = bucket_ranks(&series);
    eprintln!("[roll gate] {} series", series.len());

    let a_port: u16 = 31_990;
    let b_port: u16 = 31_991;
    let c_port: u16 = 31_992;
    let a_peer_port: u16 = 31_993;
    let b_peer_port: u16 = 31_994;
    let c_peer_port: u16 = 31_995;
    let z_port: u16 = 31_996;
    let api = [a_port, b_port, c_port];
    let peer = [a_peer_port, b_peer_port, c_peer_port];
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_gate_roll")).await;
    let (mut abc, z, envs) = share_servers(&db, api, peer, z_port);

    let start = Instant::now();
    let stop = AtomicBool::new(false);
    let stop_rounds = AtomicBool::new(false);
    let load = TailLoad::default();
    let recs: Mutex<Vec<RollRec>> = Mutex::new(Vec::new());
    let rounds: Mutex<Vec<RollRound>> = Mutex::new(Vec::new());
    let paused: [AtomicBool; 3] = std::array::from_fn(|_| AtomicBool::new(false));
    let in_round: [Mutex<()>; 3] = std::array::from_fn(|_| Mutex::new(()));
    let mut restarts: Vec<(usize, i64)> = Vec::new();
    // Every server's peer call counters before each restart and at the end.
    let mut peer_calls = String::new();
    let mut last_restart_ms = 0i64;
    let mut failure: Option<String> = None;
    std::thread::scope(|scope| {
        let loader = scope.spawn(|| tail_load(api, &series, &ranks, start, &stop, &load));
        let _stop = StopOnDrop(&stop);
        let _stop_rounds = StopOnDrop(&stop_rounds);
        sleep_until(start + Duration::from_secs(TAIL_LOAD_ONLY_S + TAIL_QUIET_S));
        eprintln!("[roll gate] rounds");
        let rounds_from = Instant::now();
        let tickers: Vec<_> = (0..3)
            .map(|i| {
                let (load, recs, rounds) = (&load, &recs, &rounds);
                let (paused, in_round, stop_rounds) = (&paused[i], &in_round[i], &stop_rounds);
                scope.spawn(move || {
                    let mut n = 0u32;
                    while !stop_rounds.load(Ordering::Relaxed) {
                        sleep_until(rounds_from + Duration::from_secs(TAIL_ROUND_S) * n);
                        n += 1;
                        if stop_rounds.load(Ordering::Relaxed) {
                            break;
                        }
                        if paused.load(Ordering::SeqCst) {
                            continue;
                        }
                        let _round = in_round.lock().expect("round");
                        if paused.load(Ordering::SeqCst) {
                            continue;
                        }
                        roll_round(i, false, api, z_port, load, recs, rounds);
                    }
                })
            })
            .collect();
        sleep_until(rounds_from + Duration::from_secs(ROLL_LEAD_S));
        for i in 0..3 {
            eprintln!("[roll gate] restart {}", ['A', 'B', 'C'][i]);
            paused[i].store(true, Ordering::SeqCst);
            let _round = in_round[i].lock().expect("round");
            // Its peer calls so far, which the stop would lose.
            if let Some(server) = &abc[i] {
                for line in server.metrics().lines().filter(|l| {
                    l.starts_with("pulsus_peer_calls_total{")
                        || l.starts_with("pulsus_peer_call_seconds")
                }) {
                    writeln!(
                        peer_calls,
                        "{}\tbefore its restart\t{line}",
                        ['A', 'B', 'C'][i]
                    )
                    .expect("fmt");
                }
            }
            abc[i] = None;
            let at = now_ms();
            let ready = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                spawn_with(api[i], &db, &envs[i])
            }));
            let Ok(server) = ready else {
                failure = Some(format!(
                    "{}: /ready not 200 within 120 s",
                    ['A', 'B', 'C'][i]
                ));
                break;
            };
            let ready_ms = now_ms();
            abc[i] = Some(server);
            restarts.push((i, at));
            let others: Vec<&str> = ["a", "b", "c"]
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .map(|(_, n)| *n)
                .collect();
            let deadline = Instant::now() + Duration::from_secs(60);
            let eligible = loop {
                let m = abc[i].as_ref().expect("runs").metrics();
                let summaries = others.iter().all(|p| {
                    metric_with(
                        &m,
                        "pulsus_peer_calls_total",
                        &[("peer", p), ("call", "members"), ("result", "ok")],
                    ) >= 1.0
                });
                if summaries && now_ms() - ready_ms >= 10_000 {
                    break true;
                }
                if Instant::now() > deadline {
                    break false;
                }
                std::thread::sleep(Duration::from_millis(200));
            };
            if !eligible {
                failure = Some(format!(
                    "{}: never eligible within 60 s",
                    ['A', 'B', 'C'][i]
                ));
                break;
            }
            roll_round(i, true, api, z_port, &load, &recs, &rounds);
            paused[i].store(false, Ordering::SeqCst);
            // The recorded restart instant: the stop, before the new start.
            last_restart_ms = at;
        }
        if failure.is_none() {
            let until = Instant::now()
                + Duration::from_millis(
                    (last_restart_ms + ROLL_END_S as i64 * 1000 - now_ms()).max(0) as u64,
                );
            sleep_until(until);
        }
        stop_rounds.store(true, Ordering::Relaxed);
        for t in tickers {
            t.join().expect("a round thread");
        }
        stop.store(true, Ordering::Relaxed);
        loader.join().expect("the load thread");
    });

    // Reported: every peer call each server made, by call and result, and
    // their times, as each server counts them at the end of the run.
    for (i, server) in abc.iter().enumerate() {
        let Some(server) = server else { continue };
        for line in server.metrics().lines().filter(|l| {
            l.starts_with("pulsus_peer_calls_total{") || l.starts_with("pulsus_peer_call_seconds")
        }) {
            writeln!(peer_calls, "{}\tat the end\t{line}", ['A', 'B', 'C'][i]).expect("fmt");
        }
    }
    std::fs::write(out.join("roll-peer-calls.tsv"), peer_calls).expect("write");
    let recs = recs.into_inner().expect("recs");
    let rounds = rounds.into_inner().expect("rounds");
    let ids: Vec<String> = recs
        .iter()
        .flat_map(|r| [r.rec.id.clone(), r.z.id.clone()])
        .filter(|i| !i.is_empty())
        .collect();
    let log = tail_query_log(db.name(), &ids).await;
    let stmt = |id: &str| log.get(id).copied().unwrap_or_default();
    let flat: Vec<ShareRec> = recs
        .iter()
        .flat_map(|r| {
            let phase = if r.eligible { "eligible" } else { "round" };
            [
                ShareRec {
                    phase,
                    ..r.rec.clone()
                },
                ShareRec {
                    phase,
                    ..r.z.clone()
                },
            ]
        })
        .collect();
    write_share_recs(&out.join("roll-requests.tsv"), &flat, &stmt);
    let mut s = String::from(
        "server\teligible\tat_ms\tcopies_before\tcopies_after\tlookups_before\tlookups_after\thits\n",
    );
    for r in &rounds {
        writeln!(
            s,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            ['A', 'B', 'C'][r.server],
            r.eligible,
            r.at_ms,
            r.copies.0,
            r.copies.1,
            r.lookups.0,
            r.lookups.1,
            r.hits
        )
        .expect("fmt");
    }
    std::fs::write(out.join("roll-rounds.tsv"), s).expect("write");

    let mut verdict = String::from("condition\tfigure\tpass\n");
    let mut pass = true;
    let mut judge = |what: &str, figure: String, ok: bool| {
        writeln!(verdict, "{what}\t{figure}\t{ok}").expect("fmt");
        pass &= ok;
    };
    judge(
        "harness: every restart ready and eligible",
        format!("{failure:?}; restarts {restarts:?}"),
        failure.is_none() && restarts.len() == 3,
    );
    let bad: Vec<String> = recs
        .iter()
        .filter(|r| {
            !(r.rec.status == 200
                && r.z.status == 200
                && r.rec.ms <= 10_000.0
                && r.z.ms <= 10_000.0
                && r.rec.digest == r.z.digest)
        })
        .map(|r| {
            format!(
                "{} G{} at {}: {} {:.0} ms, Z {} {:.0} ms, equal {}",
                r.rec.server,
                r.rec.g + 1,
                r.at_ms,
                r.rec.status,
                r.rec.ms,
                r.z.status,
                r.z.ms,
                r.rec.digest == r.z.digest
            )
        })
        .collect();
    judge(
        "X1: every request 200 within 10 s, body = Z's",
        format!(
            "{} pairs ({} requests); bad pairs: {bad:?}",
            recs.len(),
            2 * recs.len()
        ),
        bad.is_empty() && !recs.is_empty(),
    );
    let mut x2 = Vec::new();
    let mut x2_ok = restarts.len() == 3;
    for (i, _) in &restarts {
        let elig = rounds.iter().find(|r| r.server == *i && r.eligible);
        let next = elig.and_then(|e| {
            rounds
                .iter()
                .find(|r| r.server == *i && !r.eligible && r.at_ms > e.at_ms)
        });
        let copied = elig.map(|e| e.copies.1 - e.copies.0);
        let then = next.map(|n| (n.hits, n.copies.1 - n.copies.0, n.lookups.1 - n.lookups.0));
        let ok = copied == Some(G.len() as f64) && then == Some((G.len(), 0.0, 0.0));
        x2_ok &= ok;
        x2.push(format!(
            "{}: copies {copied:?}; next round (hits, copies, lookups) {then:?}",
            ['A', 'B', 'C'][*i]
        ));
    }
    // From the recorded instant of the last restart.
    let quiet_from = last_restart_ms + ROLL_QUIET_FROM_S as i64 * 1000;
    let evidence = |r: &RollRec| {
        format!(
            "{} G{} round at {} (t {}): {} {}, {} statement(s); label passes during it {}, SQL fallbacks during it {}; peer calls during it {:?}",
            ['A', 'B', 'C'][r.server],
            r.rec.g + 1,
            r.at_ms,
            r.rec.t_ms,
            r.rec.read_cache,
            r.rec.recent,
            stmt(&r.rec.id)[0],
            r.passes_moved,
            r.misses_moved,
            r.peer_calls_moved
        )
    };
    let late: Vec<&RollRec> = recs
        .iter()
        .filter(|r| !r.eligible && r.at_ms >= quiet_from)
        .collect();
    let sent: Vec<String> = late
        .iter()
        .filter(|r| stmt(&r.rec.id)[0] != 0)
        .map(|r| evidence(r))
        .collect();
    judge(
        "X2: each restarted server copies 8, then hits 8 with no copy or lookup; from 20 min after the last restart, 0 statements",
        format!(
            "{x2:?}; {} late refreshes; with statements: {sent:?}",
            late.len()
        ),
        x2_ok && !late.is_empty() && sent.is_empty(),
    );
    // Every refresh on A, B and C whose memory route ended other than
    // `served` or `incomplete`, and what its label cache did around it.
    let other: Vec<String> = recs
        .iter()
        .filter(|r| !matches!(r.rec.recent.as_str(), "served" | "incomplete" | ""))
        .map(evidence)
        .collect();
    writeln!(
        verdict,
        "REPORTED: refreshes on A, B, C declined other than served or incomplete\t{other:?}\t-"
    )
    .expect("fmt");
    let mut s = String::from(
        "server\teligible\tround_at_ms\tt_ms\tg\tread_cache\trecent\tstatements\tlabel_passes_during\tsql_fallbacks_during\tfallback_reasons\tpeer_calls_during\n",
    );
    for r in &recs {
        writeln!(
            s,
            "{}\t{}\t{}\t{}\tG{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            ['A', 'B', 'C'][r.server],
            r.eligible,
            r.at_ms,
            r.rec.t_ms,
            r.rec.g + 1,
            r.rec.read_cache,
            r.rec.recent,
            stmt(&r.rec.id)[0],
            r.passes_moved,
            r.misses_moved,
            r.miss_reasons.join(" "),
            r.peer_calls_moved.join(" ")
        )
        .expect("fmt");
    }
    std::fs::write(out.join("roll-label-evidence.tsv"), s).expect("write");
    std::fs::write(out.join("roll-verdict.tsv"), &verdict).expect("write");
    eprintln!("{verdict}");
    drop(abc);
    drop(z);
    assert!(pass, "a gate condition failed:\n{verdict}");
}

/// The gates' HTTP helper keeps its whole budget while it uploads: a
/// reader that drains slowly cannot hold a call past its time.
#[test]
fn the_http_helper_keeps_its_budget_on_a_slow_upload() {
    let l = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("a port");
    let to = l.local_addr().expect("its address").port();
    let reader = std::thread::spawn(move || {
        let (mut s, _) = l.accept().expect("a connection");
        let mut buf = [0u8; 16 * 1024];
        while let Ok(n) = s.read(&mut buf) {
            if n == 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    });
    // 32 MiB: about 2 s to drain at this pace, far past the budget.
    let body = vec![1u8; 32 << 20];
    let budget = Duration::from_millis(80);
    let started = Instant::now();
    let got = try_http_within(to, "POST", "/", &[], &body, budget);
    let took = started.elapsed();
    assert!(
        got.is_none(),
        "no response from a reader that never answers"
    );
    assert!(
        took < budget * 5,
        "the call took {} ms against its {} ms budget",
        took.as_millis(),
        budget.as_millis()
    );
    reader.join().expect("the reader");
}

// -- the membership gate (issue #948 part 1, §9) ---------------------------

/// The membership gate's settle time after a join or a leave: the window
/// plus 2 minutes.
const MEMBER_SETTLE: Duration = Duration::from_secs(17 * 60);
/// The deadline of check (c) after a join or a leave.
const MEMBER_DEADLINE: Duration = Duration::from_secs(22 * 60);
/// The query round.
const MEMBER_ROUND: Duration = Duration::from_secs(15);
/// The admin pair every gate server has, base64 `admin:admin`.
const ADMIN_AUTH: &str = "Basic YWRtaW46YWRtaW4=";

/// `pulsus_peer_served_total` over every result.
struct ServedResultSum;

impl ServedResultSum {
    fn of(metrics: &str) -> f64 {
        ["ok", "incomplete", "over_limit", "busy", "error", "absent"]
            .iter()
            .map(|r| metric_with(metrics, "pulsus_peer_served_total", &[("result", r)]))
            .sum()
    }
}

/// One request of the membership gate and its pair on Z.
struct MemberRec {
    server: usize,
    g: usize,
    at_ms: i64,
    rec: ShareRec,
    z: ShareRec,
    /// The two bodies are equal.
    equal: bool,
}

/// Pushes every round, every 20 s from `start`, until `stop`: series `i` to
/// the `i mod k`-th of the `k` servers whose `/ready` was 200 at the last
/// check, in requests of 5,000 series. Every push is recorded with its
/// server's index.
fn balanced_load(
    ports: &[u16],
    ready: &[AtomicBool],
    series: &[Series],
    ranks: &[Option<usize>],
    start: Instant,
    stop: &AtomicBool,
    load: &TailLoad,
) {
    use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries};
    let mut round = 0usize;
    while !stop.load(Ordering::Relaxed) {
        let due = start + TICK * round as u32;
        while let Some(left) = due.checked_duration_since(Instant::now()) {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(left.min(Duration::from_millis(200)));
        }
        let up: Vec<usize> = (0..ports.len())
            .filter(|&s| ready[s].load(Ordering::SeqCst))
            .collect();
        if up.is_empty() {
            round += 1;
            continue;
        }
        let stamp = now_ms();
        let ok = std::thread::scope(|scope| {
            let handles: Vec<_> = up
                .iter()
                .enumerate()
                .map(|(j, &server)| {
                    let port = ports[server];
                    let k = up.len();
                    scope.spawn(move || {
                        let idx: Vec<usize> = (0..series.len()).filter(|i| i % k == j).collect();
                        let mut recs = Vec::new();
                        for chunk in idx.chunks(PER_PUSH) {
                            let ts: Vec<TimeSeries> = chunk
                                .iter()
                                .map(|&i| {
                                    let mut labels = series[i].labels.clone();
                                    labels.push(("__name__".to_string(), series[i].name.clone()));
                                    labels.sort();
                                    TimeSeries {
                                        labels: labels
                                            .into_iter()
                                            .map(|(name, value)| Label { name, value })
                                            .collect(),
                                        samples: vec![Sample {
                                            value: tail_value(&series[i], ranks[i], i, round),
                                            timestamp: stamp,
                                        }],
                                        ..Default::default()
                                    }
                                })
                                .collect();
                            let body = {
                                use prost::Message;
                                let req = pulsus_write::protocols::remote_write::WriteRequest {
                                    timeseries: ts,
                                    ..Default::default()
                                };
                                snap::raw::Encoder::new()
                                    .compress_vec(&req.encode_to_vec())
                                    .expect("snappy")
                            };
                            let at_ms = now_ms();
                            let t0 = Instant::now();
                            let status = try_http(
                                port,
                                "POST",
                                "/api/v1/write",
                                &[("Content-Type", "application/x-protobuf")],
                                &body,
                            )
                            .map_or(0, |r| r.status);
                            recs.push(TailPush {
                                round,
                                server,
                                at_ms,
                                ms: t0.elapsed().as_secs_f64() * 1000.0,
                                status,
                            });
                        }
                        recs
                    })
                })
                .collect();
            let mut ok = true;
            for h in handles {
                let recs = h.join().expect("a push thread");
                ok &= recs.iter().all(|r| r.status / 100 == 2);
                load.pushes.lock().expect("pushes").extend(recs);
            }
            ok
        });
        if ok {
            load.complete_stamp.store(stamp, Ordering::Relaxed);
        }
        round += 1;
    }
}

/// One cluster poll: `(state, accepted, the names it lists left)`.
fn cluster_of(port: u16) -> Option<(String, bool, Vec<String>)> {
    let r = try_http_within(
        port,
        "GET",
        "/admin/api/v1/cluster",
        &[("Authorization", ADMIN_AUTH)],
        b"",
        Duration::from_secs(5),
    )?;
    let v: serde_json::Value = serde_json::from_str(&r.body).ok()?;
    let left = v["members"]
        .as_array()?
        .iter()
        .filter(|m| m["state"] == "left")
        .filter_map(|m| m["name"].as_str().map(str::to_string))
        .collect();
    Some((
        v["state"].as_str()?.to_string(),
        v["accepted"].as_bool()?,
        left,
    ))
}

/// **The membership gate** (§9): A, B and C under load; D joins with no
/// restart; then C leaves. Every answer of a ready server equals Z's, and
/// after each step's settle time every surviving server answers every G
/// from its read cache with no statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "the membership gate before merge, run by hand on the release build: about 55 minutes"]
async fn the_membership_gate() {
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
    let series = load_labels(&labels);
    let ranks = bucket_ranks(&series);
    eprintln!("[membership gate] {} series", series.len());

    let a_port: u16 = 31_001;
    let b_port: u16 = 31_002;
    let c_port: u16 = 31_003;
    let d_port: u16 = 31_004;
    let a_peer_port: u16 = 31_005;
    let b_peer_port: u16 = 31_006;
    let c_peer_port: u16 = 31_007;
    let d_peer_port: u16 = 31_008;
    let z_port: u16 = 31_009;
    let api = [a_port, b_port, c_port, d_port];
    let peer = [a_peer_port, b_peer_port, c_peer_port, d_peer_port];
    let names = ["a", "b", "c", "d"];
    let list = |n: usize| {
        (0..n)
            .map(|i| format!("{}=127.0.0.1:{}", names[i], peer[i]))
            .collect::<Vec<_>>()
            .join(",")
    };
    let env = |i: usize, n: usize| -> Env {
        vec![
            ("PULSUS_PEERS".to_string(), list(n)),
            ("PULSUS_PEER_SELF".to_string(), names[i].to_string()),
        ]
    };
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_recent_gate_member")).await;
    // S0: A, B and C launched together; Z alone.
    let launch = |i: usize, n: usize| {
        let e = env(i, n);
        let e: Vec<(&str, &str)> = e.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        Server::launch(api[i], &db, &e)
    };
    let mut servers: Vec<Option<Server>> = vec![
        Some(launch(0, 3)),
        Some(launch(1, 3)),
        Some(launch(2, 3)),
        None,
    ];
    let z = Server::launch(z_port, &db, &[]);
    Server::wait_ready(&[
        servers[0].as_ref().expect("A"),
        servers[1].as_ref().expect("B"),
        servers[2].as_ref().expect("C"),
        &z,
    ]);
    let s0 = Instant::now();
    let ready: [AtomicBool; 4] = std::array::from_fn(|i| AtomicBool::new(i < 3));
    let stop = AtomicBool::new(false);
    let load = TailLoad::default();
    let recs: Mutex<Vec<MemberRec>> = Mutex::new(Vec::new());
    // Per server, per poll: (ms since S0, /ready status, cluster state).
    #[allow(clippy::type_complexity)]
    let polls: Mutex<Vec<(usize, u64, u16, Option<(String, bool, Vec<String>)>)>> =
        Mutex::new(Vec::new());
    let mut verdict = String::from("check\tpass\tdetail\n");
    let mut pass = true;
    let mut record = |check: &str, ok: bool, detail: String, verdict: &mut String| {
        pass &= ok;
        writeln!(verdict, "{check}\t{ok}\t{detail}").expect("fmt");
    };
    let launched_d: Mutex<Option<Instant>> = Mutex::new(None);
    let leave_at: Mutex<Option<Instant>> = Mutex::new(None);
    // (b): per server, its control query's first answer: (statements id,
    // equal to Z).
    let controls: Mutex<Vec<(usize, String, bool)>> = Mutex::new(Vec::new());
    // (d): A's, B's and C's samples calls to D at the start and the end of
    // the settled rounds after S2.
    let to_d: Mutex<Vec<(f64, f64)>> = Mutex::new(Vec::new());
    // (e): C's served counter at its baseline and 4 rounds later.
    let c_served_moved: Mutex<Option<(f64, f64)>> = Mutex::new(None);
    let c_served = |port: u16| {
        let m = http(port, "GET", "/metrics", &[], b"").body;
        ServedResultSum::of(&m)
    };
    let d_calls = |port: u16| {
        let m = http(port, "GET", "/metrics", &[], b"").body;
        metric_with(
            &m,
            "pulsus_peer_calls_total",
            &[("peer", "d"), ("call", "samples"), ("result", "ok")],
        )
    };
    let control = |i: usize| {
        let text = G[0].replace(
            "{mode!=\"idle\"}",
            &format!("{{mode!=\"idle\",instance!=\"control-{}\"}}", names[i]),
        );
        let t = round_stamp(&load);
        let (r, ms) = range_ask(api[i], &text, t, Duration::from_secs(10));
        let (rec, rb) = share_rec(0, "control", ['A', 'B', 'C', 'D'][i], 0, t, r, ms);
        let (r, _) = range_ask(z_port, &text, t, Duration::from_secs(10));
        let zb = r.map(|r| r.body).unwrap_or_default();
        controls
            .lock()
            .expect("controls")
            .push((i, rec.id, rb == zb));
    };
    std::thread::scope(|scope| {
        let _stop = StopOnDrop(&stop);
        scope.spawn(|| balanced_load(&api, &ready, &series, &ranks, s0, &stop, &load));
        // The load balancer's readiness check and the cluster polls, every 1 s.
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                for (i, port) in api.iter().enumerate() {
                    let status =
                        try_http_within(*port, "GET", "/ready", &[], b"", Duration::from_secs(2))
                            .map_or(0, |r| r.status);
                    ready[i].store(status == 200, Ordering::SeqCst);
                    let cluster = if status == 0 { None } else { cluster_of(*port) };
                    polls.lock().expect("polls").push((
                        i,
                        s0.elapsed().as_millis() as u64,
                        status,
                        cluster,
                    ));
                }
                std::thread::sleep(Duration::from_secs(1));
            }
        });
        // Every 15 s, G1-G8 on every ready server and on Z.
        scope.spawn(|| {
            let mut n = 0u32;
            while !stop.load(Ordering::Relaxed) {
                sleep_until(s0 + MEMBER_ROUND * n);
                n += 1;
                let t = round_stamp(&load);
                if t == 0 {
                    continue;
                }
                for i in 0..4 {
                    if !ready[i].load(Ordering::SeqCst) {
                        continue;
                    }
                    for (g, text) in G.iter().enumerate() {
                        let at_ms = now_ms();
                        let (r, ms) = range_ask(api[i], text, t, Duration::from_secs(10));
                        let (rec, rb) = share_rec(0, "round", ['A', 'B', 'C', 'D'][i], g, t, r, ms);
                        let (r, ms) = range_ask(z_port, text, t, Duration::from_secs(10));
                        let (zrec, zb) = share_rec(0, "round", 'Z', g, t, r, ms);
                        recs.lock().expect("recs").push(MemberRec {
                            server: i,
                            g,
                            at_ms,
                            equal: rb == zb,
                            rec,
                            z: zrec,
                        });
                    }
                }
            }
        });
        // S1: after 6 min of load, each G filled on A, B and C.
        sleep_until(s0 + Duration::from_secs(6 * 60));
        eprintln!("[membership gate] S1 seed");
        for i in 0..3 {
            for (g, text) in G.iter().enumerate() {
                let filled = loop {
                    assert!(
                        s0.elapsed() < Duration::from_secs(10 * 60),
                        "{}: G{} not filled by S0 + 10 min",
                        names[i],
                        g + 1
                    );
                    let t = round_stamp(&load);
                    let (r, _) = range_ask(api[i], text, t, Duration::from_secs(10));
                    let Some(r) = r else { continue };
                    let cache = header_of(&r, "x-pulsus-read-cache").unwrap_or_default();
                    if (cache == "miss" || cache == "hit")
                        && header_of(&r, "x-pulsus-read-cache-through").is_some()
                    {
                        let (r2, _) = range_ask(api[i], text, t, Duration::from_secs(10));
                        if r2.is_some_and(|r| {
                            header_of(&r, "x-pulsus-read-cache").as_deref() == Some("hit")
                        }) {
                            break true;
                        }
                    }
                    std::thread::sleep(Duration::from_secs(1));
                };
                assert!(filled);
            }
            control(i);
        }
        // S2: D joins; nothing else restarts.
        eprintln!("[membership gate] S2 join");
        servers[3] = Some(launch(3, 4));
        *launched_d.lock().expect("d") = Some(Instant::now());
        let d_launch = launched_d.lock().expect("d").expect("launched");
        while !ready[3].load(Ordering::SeqCst) && d_launch.elapsed() < Duration::from_secs(60) {
            std::thread::sleep(Duration::from_millis(200));
        }
        control(3);
        sleep_until(d_launch + MEMBER_SETTLE);
        let d0: Vec<f64> = (0..3).map(|i| d_calls(api[i])).collect();
        sleep_until(d_launch + MEMBER_DEADLINE);
        for (i, before) in d0.into_iter().enumerate() {
            to_d.lock().expect("d").push((before, d_calls(api[i])));
        }
        // S3: C leaves.
        eprintln!("[membership gate] S3 leave");
        let r = http(
            api[2],
            "POST",
            "/admin/api/v1/cluster/leave",
            &[
                ("Authorization", ADMIN_AUTH),
                ("Content-Type", "application/json"),
            ],
            b"{}",
        );
        assert_eq!(r.status, 202, "leave on C: {}", r.body);
        let left_at = Instant::now();
        *leave_at.lock().expect("leave") = Some(left_at);
        // (e): once every survivor reports C left, the requests then in
        // flight return, and C is asked by none of the 4 rounds after.
        let reported = |s: usize| {
            polls
                .lock()
                .expect("polls")
                .iter()
                .any(|p| p.0 == s && p.3.as_ref().is_some_and(|c| c.2.iter().any(|n| n == "c")))
        };
        while ![0usize, 1, 3].iter().all(|s| reported(*s)) && left_at.elapsed() < MEMBER_DEADLINE {
            std::thread::sleep(Duration::from_secs(1));
        }
        if left_at.elapsed() < MEMBER_DEADLINE {
            std::thread::sleep(Duration::from_secs(10));
            let base = c_served(api[2]);
            std::thread::sleep(MEMBER_ROUND * 5);
            *c_served_moved.lock().expect("e") = Some((base, c_served(api[2])));
        }
        sleep_until(left_at + MEMBER_DEADLINE);
        stop.store(true, Ordering::Relaxed);
    });
    let d_at = launched_d.lock().expect("d").expect("launched");
    let leave = leave_at.lock().expect("leave").expect("left");
    let ms_of = |at: Instant| at.duration_since(s0).as_millis() as u64;
    let recs = recs.into_inner().expect("recs");
    let polls = polls.into_inner().expect("polls");
    // (a) every request to a ready server equals Z's; every push succeeds.
    let bad: Vec<String> = recs
        .iter()
        .filter(|r| r.rec.status != 200 || r.z.status != 200 || r.rec.id.len() != 32 || !r.equal)
        .map(|r| format!("{}:G{} at {}", r.server, r.g + 1, r.at_ms))
        .collect();
    record(
        "a answers",
        bad.is_empty(),
        format!("{} of {}: {bad:?}", bad.len(), recs.len()),
        &mut verdict,
    );
    let failed_pushes = load
        .pushes
        .lock()
        .expect("pushes")
        .iter()
        .filter(|p| p.status / 100 != 2)
        .count();
    record(
        "a pushes",
        failed_pushes == 0,
        format!("{failed_pushes} failed"),
        &mut verdict,
    );
    // (c) settled: 4 consecutive rounds of hits with no statement.
    let ids: Vec<String> = recs.iter().map(|r| r.rec.id.clone()).collect();
    let stmts = tail_query_log(db.name(), &ids).await;
    let settled = |servers: &[usize], from_ms: i64, to_ms: i64| {
        let mut by_round: BTreeMap<i64, Vec<&MemberRec>> = BTreeMap::new();
        for r in recs
            .iter()
            .filter(|r| r.at_ms >= from_ms && r.at_ms <= to_ms)
        {
            by_round
                .entry(r.at_ms.div_euclid(15_000))
                .or_default()
                .push(r);
        }
        let mut run = 0;
        for (_, rs) in by_round {
            let good = servers.iter().all(|s| {
                (0..G.len()).all(|g| {
                    rs.iter().any(|r| {
                        r.server == *s
                            && r.g == g
                            && r.rec.read_cache == "hit"
                            && stmts.get(&r.rec.id).map_or(0, |x| x[0]) == 0
                    })
                })
            });
            run = if good { run + 1 } else { 0 };
            if run >= 4 {
                return true;
            }
        }
        false
    };
    let wall = |at: Instant| now_ms() - at.elapsed().as_millis() as i64;
    let after_join = wall(d_at) + MEMBER_SETTLE.as_millis() as i64;
    record(
        "c after S2",
        settled(
            &[0, 1, 2, 3],
            after_join,
            wall(d_at) + MEMBER_DEADLINE.as_millis() as i64,
        ),
        "A, B, C and D".to_string(),
        &mut verdict,
    );
    let after_leave = wall(leave) + MEMBER_SETTLE.as_millis() as i64;
    record(
        "c after S3",
        settled(
            &[0, 1, 3],
            after_leave,
            wall(leave) + MEMBER_DEADLINE.as_millis() as i64,
        ),
        "A, B and D".to_string(),
        &mut verdict,
    );
    // (f) readiness.
    let first_ready = |s: usize, from: u64| {
        polls
            .iter()
            .find(|p| p.0 == s && p.1 >= from && p.2 == 200)
            .map(|p| p.1 - from)
    };
    let d_ready = first_ready(3, ms_of(d_at));
    record(
        "f D ready",
        d_ready.is_some_and(|ms| ms <= 15_000),
        format!("{d_ready:?} ms after its launch"),
        &mut verdict,
    );
    let c_left = polls
        .iter()
        .find(|p| p.0 == 2 && p.1 >= ms_of(leave) && p.3.as_ref().is_some_and(|c| c.0 == "left"))
        .map(|p| p.1 - ms_of(leave));
    record(
        "f C left",
        c_left.is_some_and(|ms| ms <= 20_000 + 900_000 + 60_000),
        format!("{c_left:?} ms after the leave call"),
        &mut verdict,
    );
    let c_503 = polls
        .iter()
        .filter(|p| p.0 == 2 && p.1 > ms_of(leave))
        .all(|p| p.2 == 503 || p.2 == 0);
    record(
        "f C 503",
        c_503,
        "every poll after the leave".to_string(),
        &mut verdict,
    );
    let others_ok = polls
        .iter()
        .filter(|p| p.2 == 503)
        .all(|p| p.0 == 2 || (p.0 == 3 && d_ready.is_none_or(|ms| p.1 <= ms_of(d_at) + ms)));
    record(
        "f no 503",
        others_ok,
        "A, B, and D once accepted".to_string(),
        &mut verdict,
    );
    // (e) C not asked once every survivor reports it left.
    let moved = c_served_moved.into_inner().expect("e");
    record(
        "e C not asked",
        moved.is_some_and(|(a, b)| a == b),
        format!("{moved:?}"),
        &mut verdict,
    );
    // (b) controls: one statement each, equal to Z; otherwise the run is
    // void.
    let controls = controls.into_inner().expect("controls");
    let control_ids: Vec<String> = controls.iter().map(|c| c.1.clone()).collect();
    let control_stmts = tail_query_log(db.name(), &control_ids).await;
    let void = controls.len() != 4
        || controls
            .iter()
            .any(|(_, id, eq)| !eq || control_stmts.get(id).map_or(0, |x| x[0]) != 1);
    // (d) A, B and C asked D in the settled rounds after S2.
    let to_d = to_d.into_inner().expect("d");
    record(
        "d D asked",
        to_d.len() == 3 && to_d.iter().all(|(a, b)| b > a),
        format!("{to_d:?}"),
        &mut verdict,
    );
    let _ = &servers;
    if void {
        writeln!(verdict, "VOID\tcontrols\t{controls:?}").expect("fmt");
    }
    std::fs::write(out.join("membership-verdict.tsv"), &verdict).expect("write");
    eprintln!("{verdict}");
    assert!(pass, "a gate condition failed:\n{verdict}");
}
