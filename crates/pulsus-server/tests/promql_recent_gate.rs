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

/// The shared secret of the tail gate's three servers.
const TAIL_SECRET: &str = "tail-gate-secret-0123456789";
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
            let mut env = vec![
                ("PULSUS_PEERS", list.as_str()),
                ("PULSUS_PEER_SELF", *name),
                ("PULSUS_PEER_SECRET", TAIL_SECRET),
            ];
            if *name == "a" {
                env.push((
                    pulsus_read::metrics::promql_recent::PHASES_ENV,
                    phases_env.as_str(),
                ));
            }
            Server::spawn(port, &db, &env)
        })
        .collect();
    let z = Server::spawn(z_port, &db, &[]);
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
