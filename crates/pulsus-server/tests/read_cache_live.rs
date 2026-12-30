//! Issue #778 part 1: the read cache, live. Two `pulsusdb` processes in mode
//! `all` over one database: **A** with `PULSUS_READ_CACHE_BYTES=64MiB`,
//! **B** with `0`. Unless a case says otherwise, each request goes to A then
//! B, the bodies are compared byte for byte, and A's `X-Pulsus-Read-Cache`
//! header is checked; the `hit` assertions keep a comparison from passing on
//! a cache that never serves.
//!
//! Fixture: 40 series over 7 h at 5 s for tenants `a` and `b` (same names,
//! different values): 20 counters `rc_total{i}`, 20 gauges `g{i}`, with
//! `g{i="19"}` stopping 4 min 30 s before L1's start and `g{i="0"}` 60 for
//! the first hour and 40 after. It is pushed through B's `/api/v1/write`, so
//! the writer lands it as kinds 0 and 2 with its own fingerprints, which the
//! later pushes of L3, L8 and L15 must share. The level views are stopped and
//! emptied before the push; where a case needs the 60 s level its rows are
//! written straight from the raw samples, 1,000 above them, with one run row.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test read_cache_live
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

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;
const STEP: i64 = 15_000;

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
    fn cache(&self) -> &str {
        self.header("x-pulsus-read-cache").unwrap_or("")
    }
    fn through(&self) -> Option<i64> {
        self.header("x-pulsus-read-cache-through")
            .map(|v| v.parse().expect("a time in ms"))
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

/// A range request.
#[derive(Clone, Copy)]
struct Range<'a> {
    query: &'a str,
    start: i64,
    end: i64,
    step: i64,
    tenant: &'a str,
    extra: &'a str,
}

impl<'a> Range<'a> {
    fn new(query: &'a str, start: i64, end: i64, step: i64) -> Self {
        Range {
            query,
            start,
            end,
            step,
            tenant: "a",
            extra: "",
        }
    }
    fn shifted(self, by: i64) -> Self {
        Range {
            start: self.start + by,
            end: self.end + by,
            ..self
        }
    }
    fn tenant(self, tenant: &'a str) -> Self {
        Range { tenant, ..self }
    }
    fn extra(self, extra: &'a str) -> Self {
        Range { extra, ..self }
    }
    fn send(&self, port: u16) -> Resp {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step={}{}",
            encode(self.query),
            secs(self.start),
            secs(self.end),
            secs(self.step),
            self.extra
        );
        // The empty tenant is the request without the header.
        let headers: &[(&str, &str)] = if self.tenant.is_empty() {
            &[]
        } else {
            &[("X-Scope-OrgID", self.tenant)]
        };
        http(port, "GET", &path, headers, b"")
    }
}

// -- servers --------------------------------------------------------------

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
    fn spawn(port: u16, db: &live_db::ScopedDb, cache_bytes: &str, env: &[(&str, &str)]) -> Self {
        Self::spawn_bin(env!("CARGO_BIN_EXE_pulsusdb"), port, db, cache_bytes, env)
    }

    /// [`Self::spawn`] of the binary at `bin`.
    fn spawn_bin(
        bin: &str,
        port: u16,
        db: &live_db::ScopedDb,
        cache_bytes: &str,
        env: &[(&str, &str)],
    ) -> Self {
        let mut cmd = Command::new(bin);
        cmd.env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .env("PULSUS_MODE", "all")
            .env("PULSUS_CACHE_TTL", "1s")
            .env("PULSUS_READ_CACHE_BYTES", cache_bytes)
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn pulsusdb");
        let server = Server { child, port };
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if try_http(port, "GET", "/ready", &[], b"").map(|r| r.status) == Some(200) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "port {port}: /ready never reached 200"
            );
            std::thread::sleep(Duration::from_millis(200));
        }
        server
    }

    /// A counter of `/metrics`, `0` when absent.
    fn metric(&self, name: &str) -> u64 {
        let body = http(self.port, "GET", "/metrics", &[], b"").body;
        body.lines()
            .find(|l| l.split_whitespace().next() == Some(name))
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|v| v.parse::<f64>().ok())
            .map_or(0, |v| v as u64)
    }

    fn bypassed(&self, reason: &str) -> u64 {
        self.metric(&format!(
            "pulsus_read_cache_bypass_total{{reason=\"{reason}\"}}"
        ))
    }

    /// The requests that reached the cache's lookup: `hit` and `miss`, and
    /// the bypasses recorded after it (`no_fill`).
    fn lookups(&self) -> u64 {
        self.metric("pulsus_read_cache_requests_total{outcome=\"hit\"}")
            + self.metric("pulsus_read_cache_requests_total{outcome=\"miss\"}")
            + self.bypassed("no_fill")
    }

    /// Waits for the cache's poll to have run at least once more.
    fn settle_poll() {
        std::thread::sleep(Duration::from_secs(6));
    }
}

/// Sends `range` to A then B, asserts both 200 and the same body, and returns
/// A's response.
fn same(server_a: &Server, server_b: &Server, range: Range<'_>, what: &str) -> Resp {
    let ra = range.send(server_a.port);
    let rb = range.send(server_b.port);
    assert_eq!(ra.status, 200, "{what}: A {}", ra.body);
    assert_eq!(rb.status, 200, "{what}: B {}", rb.body);
    assert!(
        ra.body == rb.body,
        "{what}: A and B differ\nA: {}\nB: {}",
        cut(&ra.body),
        cut(&rb.body)
    );
    ra
}

fn cut(text: &str) -> &str {
    &text[..text.len().min(2_000)]
}

// -- the fixture ----------------------------------------------------------

/// Times of one fixture, fixed when it is loaded.
#[derive(Clone, Copy)]
struct Times {
    /// The last sample, on the 5 s grid.
    now0: i64,
    /// The first sample: `now0 − 7 h`.
    t0: i64,
}

impl Times {
    fn new() -> Self {
        let now0 = now_ms().div_euclid(5_000) * 5_000;
        Times {
            now0,
            t0: now0 - 7 * HOUR,
        }
    }
    /// L1's range: 2 h at 15 s, ending 30 min before the fixture's end.
    fn l1(&self, query: &'static str) -> Range<'static> {
        let end = (self.now0 - 30 * MINUTE).div_euclid(STEP) * STEP;
        Range::new(query, end - 2 * HOUR, end, STEP)
    }
}

/// The value of sample `sample` of series `i` of a fixture metric, by tenant.
fn value(metric: &str, tenant: &str, i: usize, sample: i64) -> f64 {
    let scale = if tenant == "b" { 2.0 } else { 1.0 };
    match metric {
        "rc_total" => scale * (i as f64 + 1.0) * sample as f64,
        "g" if i == 0 => {
            if sample < 720 {
                60.0
            } else {
                40.0
            }
        }
        _ => scale * (50.0 + i as f64 + (sample % 60) as f64 / 10.0),
    }
}

/// A remote write of float series, each `(labels, [(ms, value)])`.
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

fn push(port: u16, tenant: &str, body: &[u8]) {
    // The empty tenant is the request without the header.
    let headers: &[(&str, &str)] = if tenant.is_empty() {
        &[("Content-Type", "application/x-protobuf")]
    } else {
        &[
            ("Content-Type", "application/x-protobuf"),
            ("X-Scope-OrgID", tenant),
        ]
    };
    let response = http(port, "POST", "/api/v1/write", headers, body);
    assert!(
        response.status / 100 == 2,
        "push: {} {}",
        response.status,
        response.body
    );
}

fn labels(name: &str, extra: &[(&str, String)]) -> Vec<(String, String)> {
    let mut out = vec![("__name__".to_string(), name.to_string())];
    out.extend(extra.iter().map(|(k, v)| (k.to_string(), v.clone())));
    out
}

/// Pushes one float series through `port`.
fn push_series(port: u16, tenant: &str, labels: Vec<(String, String)>, points: Vec<(i64, f64)>) {
    for chunk in points.chunks(5_000) {
        push(
            port,
            tenant,
            &remote_write(&[(labels.clone(), chunk.to_vec())]),
        );
    }
}

/// The 40-series fixture for both tenants, through `port`.
fn load_fixture(port: u16, times: &Times, offset: f64) {
    let samples = (times.now0 - times.t0) / 5_000;
    let g19_stop = times.l1("g").start - 270_000;
    for tenant in ["a", "b"] {
        for i in 0..20 {
            for metric in ["rc_total", "g"] {
                let points: Vec<(i64, f64)> = (0..=samples)
                    .map(|k| (times.t0 + k * 5_000, value(metric, tenant, i, k) + offset))
                    .filter(|(t, _)| !(metric == "g" && i == 19 && *t > g19_stop))
                    .collect();
                push_series(
                    port,
                    tenant,
                    labels(metric, &[("i", i.to_string())]),
                    points,
                );
            }
        }
    }
}

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

async fn exec(ch: &ChClient, sql: &str) {
    ch.execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

const LEVEL_VIEWS: [&str; 4] = [
    "metric_samples_60s_mv",
    "metric_samples_720s_mv",
    "metric_samples_7200s_mv",
    "metric_samples_86400s_mv",
];

/// Stops the level views and empties their tables, so nothing builds a level
/// while a case runs.
async fn stop_levels(db: &str) {
    let ch = client(db).await;
    for view in LEVEL_VIEWS {
        exec(&ch, &format!("SYSTEM WAIT VIEW {db}.{view}")).await;
        exec(&ch, &format!("SYSTEM STOP VIEW {db}.{view}")).await;
        let table = view.trim_end_matches("_mv");
        exec(&ch, &format!("TRUNCATE TABLE {db}.{table}")).await;
    }
}

/// Writes the 60 s level for `(from, to]` from the raw samples, 1,000 above
/// them, and one run row `(from, to]`.
async fn write_level(db: &str, from: i64, to: i64) {
    let ch = client(db).await;
    exec(
        &ch,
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
        &ch,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_last, t_end) \
             VALUES (1, '', 0, {from}, {to})"
        ),
    )
    .await;
}

/// A database with the fixture, and servers A (64 MiB) and B (off).
struct Rig {
    server_a: Server,
    server_b: Server,
    times: Times,
    db: live_db::ScopedDb,
}

async fn rig(db: live_db::ScopedDb, a_port: u16, b_port: u16, env: &[(&str, &str)]) -> Rig {
    rig_retained(db, a_port, b_port, env, None).await
}

async fn rig_retained(
    db: live_db::ScopedDb,
    a_port: u16,
    b_port: u16,
    env: &[(&str, &str)],
    retention_days: Option<u32>,
) -> Rig {
    if let Some(days) = retention_days {
        live_db::state_retention(&db, days).await;
    }
    stop_levels(&db).await;
    let times = Times::new();
    let server_b = Server::spawn(b_port, &db, "0", env);
    load_fixture(server_b.port, &times, 0.0);
    let server_a = Server::spawn(a_port, &db, "64MiB", env);
    Server::settle_poll();
    Rig {
        server_a,
        server_b,
        times,
        db,
    }
}

// -- the cases ------------------------------------------------------------

/// L1 and L2: a raw range is kept, and its shifted repeat is a hit; a series
/// with no point in the new range is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l1_l2_a_shifted_repeat_is_a_hit() {
    skip_unless_live!();
    let a_port: u16 = 31_426;
    let b_port: u16 = 31_427;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l1_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let l1 = rig.times.l1("rate(rc_total[5m])");
    let first = same(&rig.server_a, &rig.server_b, l1, "L1");
    assert_eq!(first.cache(), "miss", "L1");
    let second = same(&rig.server_a, &rig.server_b, l1.shifted(MINUTE), "L2");
    assert_eq!(second.cache(), "hit", "L2");
    let gauge = rig.times.l1("g");
    let g1 = same(&rig.server_a, &rig.server_b, gauge, "L1 g");
    assert!(g1.body.contains(r#""i":"19""#), "g{{i=19}} in L1's answer");
    let g2 = same(&rig.server_a, &rig.server_b, gauge.shifted(MINUTE), "L2 g");
    assert_eq!(g2.cache(), "hit", "L2 g");
    assert!(
        !g2.body.contains(r#""i":"19""#),
        "g{{i=19}} not in L2's answer"
    );
}

/// L3: a sample sent an hour late is not in the points kept before it
/// arrived; the stated behaviour, not identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l3_late_data_is_not_in_kept_points() {
    skip_unless_live!();
    let a_port: u16 = 31_428;
    let b_port: u16 = 31_429;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l3_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let l1 = rig.times.l1("rate(rc_total[5m])");
    same(&rig.server_a, &rig.server_b, l1, "L1");
    let l2 = l1.shifted(MINUTE);
    let before = same(&rig.server_a, &rig.server_b, l2, "L2");
    assert_eq!(before.cache(), "hit", "L2");
    let c1 = before.through().expect("a kept point");
    // A counter reset an hour before L2's end, between two samples.
    let late = l2.end - HOUR + 2_500;
    push_series(
        rig.server_a.port,
        "a",
        labels("rc_total", &[("i", "0".to_string())]),
        vec![(late, 1.0)],
    );
    let ra = l2.send(rig.server_a.port);
    let rb = l2.send(rig.server_b.port);
    assert_eq!(ra.cache(), "hit");
    assert_eq!(ra.body, before.body, "A's points up to c1 are L2's");
    assert_ne!(rb.body, before.body, "B shows the late sample");
    assert!(
        c1 >= l2.end - (l2.end - l2.start) % STEP,
        "every point of L2 was kept"
    );
}

/// L4: on a process with a 300 KiB budget, an eviction lets the late
/// sample into the answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l4_eviction_lets_late_data_in() {
    skip_unless_live!();
    let a_port: u16 = 31_430;
    let b_port: u16 = 31_431;
    let c_port: u16 = 31_432;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l4_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    // The share is 100 % so that L2's entry, 20 series of 481 points, fits
    // on its own and two such entries do not.
    let server_c = Server::spawn(
        c_port,
        &rig.db,
        "300KiB",
        &[("PULSUS_READ_CACHE_TENANT_SHARE", "100")],
    );
    Server::settle_poll();
    let l2 = rig.times.l1("rate(rc_total[5m])").shifted(MINUTE);
    assert_eq!(l2.send(server_c.port).cache(), "miss", "C keeps L2");
    push_series(
        server_c.port,
        "a",
        labels("rc_total", &[("i", "0".to_string())]),
        vec![(l2.end - HOUR + 2_500, 1.0)],
    );
    let evictions = server_c.metric("pulsus_read_cache_evictions_total");
    // About the size of L2's entry, so the two pass 300 KiB.
    let other = rig.times.l1("rate(rc_total[10m])").shifted(MINUTE);
    assert_eq!(other.send(server_c.port).status, 200);
    assert!(
        server_c.metric("pulsus_read_cache_evictions_total") > evictions,
        "the other query evicted L2's entry"
    );
    let rc = l2.send(server_c.port);
    let rb = l2.send(rig.server_b.port);
    assert_eq!(rc.status, 200);
    assert!(rc.body == rb.body, "C = B after the eviction");
}

/// L5: a 6 h range at 60 s on the 60 s level; more level rows; the repeat is
/// a hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l5_new_level_rows_are_read_by_the_tail() {
    skip_unless_live!();
    let a_port: u16 = 31_433;
    let b_port: u16 = 31_434;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l5_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let t1 = (rig.times.now0 - 90 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let t2 = (rig.times.now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let from = rig.times.t0.div_euclid(MINUTE) * MINUTE;
    write_level(&rig.db, from, t1).await;
    Server::settle_poll();
    let end = now_ms().div_euclid(MINUTE) * MINUTE;
    let range = Range::new("rate(rc_total[5m])", end - 6 * HOUR, end, MINUTE);
    let first = same(&rig.server_a, &rig.server_b, range, "L5 first");
    assert_eq!(first.cache(), "miss");
    write_level(&rig.db, t1, t2).await;
    Server::settle_poll();
    let second = same(&rig.server_a, &rig.server_b, range, "L5 repeat");
    assert_eq!(second.cache(), "hit", "L5 repeat");
}

/// L29 (issue #989 step P8d): a panel of an hour's step on the 60 s level,
/// asked for twice: the second reads one step, past the level's built
/// point, and gives the answer of a server that keeps none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l29_a_tail_of_one_step_ends_where_the_level_does() {
    skip_unless_live!();
    let a_port: u16 = 31_493;
    let b_port: u16 = 31_494;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l29_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let from = rig.times.t0.div_euclid(MINUTE) * MINUTE;
    let end = now_ms().div_euclid(MINUTE) * MINUTE;
    write_level(&rig.db, from, end - 10 * MINUTE).await;
    Server::settle_poll();
    for query in ["sum(rate(rc_total[1h]))", "rate(rc_total[1h])"] {
        let panel = Range::new(query, end - 6 * HOUR, end, HOUR);
        let kept = same(&rig.server_a, &rig.server_b, panel, "L29 first");
        assert_eq!(kept.cache(), "miss", "{query}");
        assert_eq!(kept.through(), Some(end - HOUR), "{query}");
        let again = same(&rig.server_a, &rig.server_b, panel, "L29 again");
        assert_eq!(again.cache(), "hit", "{query}");
        let last = format!("[{},", end / 1_000);
        assert!(!again.body.contains(&last), "{query}: {}", again.body);
    }
}

/// L6: 6 h at 15 s, 7 s off the minute; four refreshes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l6_a_tail_is_routed_as_its_whole_request() {
    skip_unless_live!();
    let a_port: u16 = 31_435;
    let b_port: u16 = 31_436;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l6_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let t1 = (rig.times.now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    write_level(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, t1).await;
    Server::settle_poll();
    let end = now_ms().div_euclid(MINUTE) * MINUTE + 7_000;
    let range = Range::new("rate(rc_total[5m])", end - 6 * HOUR, end, STEP);
    for refresh in 0..4 {
        let resp = same(
            &rig.server_a,
            &rig.server_b,
            range.shifted(refresh * STEP),
            &format!("L6 refresh {refresh}"),
        );
        if refresh > 0 {
            assert_eq!(resp.cache(), "hit", "L6 refresh {refresh}");
        }
    }
}

/// L7: `@` is refused by the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l7_at_is_refused() {
    skip_unless_live!();
    let a_port: u16 = 31_437;
    let b_port: u16 = 31_438;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l7_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let before = rig.server_a.bypassed("shape");
    let range = rig.times.l1("rate(rc_total[5m] @ end())");
    for n in 0..2 {
        let resp = same(&rig.server_a, &rig.server_b, range, &format!("L7 {n}"));
        assert_eq!(resp.cache(), "bypass");
    }
    assert_eq!(rig.server_a.bypassed("shape"), before + 2);
}

/// L8: an on-time sample is shown by the refresh, which is a hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l8_an_on_time_sample_is_shown() {
    skip_unless_live!();
    let a_port: u16 = 31_439;
    let b_port: u16 = 31_440;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l8_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let end = now_ms().div_euclid(STEP) * STEP;
    let range = Range::new("rate(rc_total[5m])", end - 30 * MINUTE, end, STEP);
    assert_eq!(
        same(&rig.server_a, &rig.server_b, range, "L8 first").cache(),
        "miss"
    );
    let at = now_ms() - 30_000;
    for i in 0..20 {
        push_series(
            rig.server_a.port,
            "a",
            labels("rc_total", &[("i", i.to_string())]),
            vec![(at, 1.0e9)],
        );
    }
    let refresh = range.shifted(STEP);
    let resp = same(&rig.server_a, &rig.server_b, refresh, "L8 refresh");
    assert_eq!(resp.cache(), "hit");
}

/// L9: tenants do not share entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l9_tenants_do_not_share() {
    skip_unless_live!();
    let a_port: u16 = 31_441;
    let b_port: u16 = 31_442;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l9_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let l1 = rig.times.l1("rate(rc_total[5m])");
    same(&rig.server_a, &rig.server_b, l1, "L1 a");
    let hit_a = same(&rig.server_a, &rig.server_b, l1.shifted(MINUTE), "L2 a");
    // Control: tenant a's own repeat is served from its entry.
    assert_eq!(hit_a.cache(), "hit", "L2 a");
    let hit_b = same(
        &rig.server_a,
        &rig.server_b,
        l1.shifted(MINUTE).tenant("b"),
        "L2 b",
    );
    assert_ne!(hit_a.body, hit_b.body, "a and b differ");
}

/// L10: a recreated database is cleared within 10 s.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l10_a_recreated_database_is_cleared() {
    skip_unless_live!();
    let a_port: u16 = 31_443;
    let b_port: u16 = 31_444;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l10_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    // `g`, not a rate: the rebuild adds 10 to every value, so a kept answer
    // served after it differs from B's.
    let l2 = rig.times.l1("g").shifted(MINUTE);
    let before = same(&rig.server_a, &rig.server_b, l2, "L2");
    assert_eq!(before.cache(), "miss");
    // L2 put tenant `a` in use on both servers. Each must hold the tenant's
    // 40 series before the drop: the writer registers none of them again,
    // so a tenant first built after the rebuild has no series to answer.
    let deadline = Instant::now() + Duration::from_secs(10);
    while [&rig.server_a, &rig.server_b]
        .iter()
        .any(|s| s.metric("pulsus_label_cache_series_count") < 40)
    {
        assert!(
            Instant::now() < deadline,
            "a label cache did not build tenant a within 10 s"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    let clears = rig.server_a.metric("pulsus_read_cache_clears_total");
    live_db::drop_db(&rig.db).await;
    live_db::build_schema(&rig.db).await;
    stop_levels(&rig.db).await;
    load_fixture(rig.server_b.port, &rig.times, 10.0);
    let passes = |s: &Server| s.metric("pulsus_label_cache_refreshes_total");
    let (a_passes, b_passes) = (passes(&rig.server_a), passes(&rig.server_b));
    let deadline = Instant::now() + Duration::from_secs(10);
    while rig.server_a.metric("pulsus_read_cache_clears_total") <= clears {
        assert!(
            Instant::now() < deadline,
            "A's clears_total did not rise within 10 s"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    // Issue #880: each server's label cache keeps its series across the
    // rebuild, and the writer registers none of them again, so a server
    // still past its recency edge from the rebuild would read the new
    // database's empty lookup instead. Both commit a pass first.
    let deadline = Instant::now() + Duration::from_secs(10);
    while passes(&rig.server_a) <= a_passes || passes(&rig.server_b) <= b_passes {
        assert!(
            Instant::now() < deadline,
            "a label cache pass did not commit within 10 s of the rebuild"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    let after = same(&rig.server_a, &rig.server_b, l2, "L2 after the rebuild");
    assert_ne!(after.cache(), "hit", "the clear left L2's entry");
    assert!(
        after.body.contains(r#""i":"0""#),
        "L2 after the rebuild is empty"
    );
    assert_ne!(
        after.body, before.body,
        "L2 after the rebuild reads the new values"
    );
}

/// L12 (#835): an answer with an info is not kept: its repeat is read in
/// full.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l12_an_answer_with_an_info_is_not_kept() {
    skip_unless_live!();
    let a_port: u16 = 31_445;
    let b_port: u16 = 31_446;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l12_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    // `max` over native histograms and one float series of the same name
    // answers the float series and raises the info that histograms were
    // ignored.
    load_histograms(rig.server_b.port, &rig.times);
    let samples = (rig.times.now0 - rig.times.t0) / 5_000;
    push_series(
        rig.server_b.port,
        "a",
        labels("hh", &[("f", "1".to_string())]),
        (0..=samples)
            .map(|k| (rig.times.t0 + k * 5_000, k as f64))
            .collect(),
    );
    let range = rig.times.l1("max(hh)");
    let first = same(&rig.server_a, &rig.server_b, range, "L12 first");
    assert!(
        first.body.contains("ignored histogram in max aggregation"),
        "L12: the answer has an info: {}",
        cut(&first.body)
    );
    assert!(points_of(&first.body).unwrap_or(0) > 0, "L12: an answer");
    let second = same(&rig.server_a, &rig.server_b, range, "L12 second");
    assert_eq!(second.cache(), "bypass", "L12: nothing was kept");
    assert!(
        second.header("x-pulsus-read-cache-through").is_none(),
        "L12: no Through header"
    );
}

/// L13: `limit` is applied after the merge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l13_limit_is_applied_after_the_merge() {
    skip_unless_live!();
    let a_port: u16 = 31_447;
    let b_port: u16 = 31_448;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l13_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let l1 = rig.times.l1("rate(rc_total[5m])");
    same(
        &rig.server_a,
        &rig.server_b,
        l1.extra("&limit=3"),
        "L1 limit 3",
    );
    let second = same(
        &rig.server_a,
        &rig.server_b,
        l1.shifted(MINUTE).extra("&limit=5"),
        "L2 limit 5",
    );
    assert_eq!(second.cache(), "hit");
    assert!(
        second.body.contains("results truncated due to limit"),
        "L13: the truncation warning: {}",
        cut(&second.body)
    );
}

/// L27 (#835): the `stats` and `limit` notices are added to a hit from its
/// own request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l27_stats_and_limit_notices_are_added_to_a_hit() {
    skip_unless_live!();
    let a_port: u16 = 31_915;
    let b_port: u16 = 31_916;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l27_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let l1 = rig
        .times
        .l1("rate(rc_total[5m])")
        .extra("&stats=all&limit=1");
    assert_eq!(
        same(&rig.server_a, &rig.server_b, l1, "L27 first").cache(),
        "miss"
    );
    let second = same(
        &rig.server_a,
        &rig.server_b,
        l1.shifted(MINUTE),
        "L27 second",
    );
    assert_eq!(second.cache(), "hit", "L27");
    assert!(
        second.body.contains("results truncated due to limit"),
        "L27: the truncation warning: {}",
        cut(&second.body)
    );
    assert!(
        second.body.contains("no query statistics are returned"),
        "L27: the stats notice: {}",
        cut(&second.body)
    );
}

/// L14: a query reading data less than a day inside retention bypasses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l14_data_near_the_retention_floor_bypasses() {
    skip_unless_live!();
    let a_port: u16 = 31_449;
    let b_port: u16 = 31_450;
    let rig = rig_retained(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l14_it")).await,
        a_port,
        b_port,
        &[],
        Some(2),
    )
    .await;
    let before = rig.server_a.bypassed("retention");
    let end = now_ms().div_euclid(STEP) * STEP;
    let start = (end - 36 * HOUR).div_euclid(STEP) * STEP;
    let first = same(
        &rig.server_a,
        &rig.server_b,
        Range::new("rate(rc_total[5m])", start, end, MINUTE),
        "L14 first",
    );
    assert_eq!(first.cache(), "bypass");
    let start = (end - 12 * HOUR).div_euclid(STEP) * STEP;
    let second = same(
        &rig.server_a,
        &rig.server_b,
        Range::new("rate(rc_total[30h])", start, end, MINUTE),
        "L14 second",
    );
    assert_eq!(second.cache(), "bypass");
    assert_eq!(rig.server_a.bypassed("retention"), before + 2);
}

/// L15: samples pushed at each refresh's end are shown by the next.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l15_a_sample_at_the_refresh_end_is_shown() {
    skip_unless_live!();
    let a_port: u16 = 31_451;
    let b_port: u16 = 31_452;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l15_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let mut end = now_ms().div_euclid(STEP) * STEP;
    for round in 0..3 {
        let range = Range::new("rate(rc_total[5m])", end - 30 * MINUTE, end, STEP);
        let resp = same(
            &rig.server_a,
            &rig.server_b,
            range,
            &format!("L15 refresh {round}"),
        );
        if round > 0 {
            assert_eq!(resp.cache(), "hit", "L15 refresh {round}");
        }
        for i in 0..20 {
            push_series(
                rig.server_a.port,
                "a",
                labels("rc_total", &[("i", i.to_string())]),
                vec![(end, 1.0e9 + round as f64)],
            );
        }
        std::thread::sleep(Duration::from_secs(15));
        end += STEP;
    }
}

/// L16: a duration expression is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l16_a_duration_expression_is_refused() {
    skip_unless_live!();
    let a_port: u16 = 31_453;
    let b_port: u16 = 31_454;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l16_it")).await,
        a_port,
        b_port,
        &[("PULSUS_PROMQL_EXPERIMENTAL_FUNCTIONS", "true")],
    )
    .await;
    let (lookups, shape) = (rig.server_a.lookups(), rig.server_a.bypassed("shape"));
    let l1 = rig.times.l1("rate(rc_total[range() / 24])");
    for (nth, range) in [
        l1,
        l1,
        Range::new(l1.query, l1.end - 3 * HOUR, l1.end, STEP),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            same(&rig.server_a, &rig.server_b, range, &format!("L16 {nth}")).cache(),
            "bypass"
        );
    }
    assert_eq!(rig.server_a.lookups(), lookups, "A's lookups");
    assert_eq!(rig.server_a.bypassed("shape"), shape + 3);
}

/// The samples the raw read of `rate(rc_total[5m])` over `(start, end]`
/// materialises: its fetch window is `(start − 5 m − 5 m lookback, end]`.
async fn charge_of(db: &str, start: i64, end: i64) -> u64 {
    #[derive(pulsus_clickhouse::Row, serde::Deserialize, serde::Serialize)]
    struct Counted {
        #[serde(rename = "n")]
        count: u64,
    }
    let ch = client(db).await;
    let sql = format!(
        "SELECT count() AS n FROM {db}.metric_samples WHERE org_id = 'a' \
         AND unix_milli > {} AND unix_milli <= {end} AND fingerprint IN \
         (SELECT fingerprint FROM {db}.metric_labels WHERE org_id = 'a' AND metric_name = 'rc_total')",
        start - 10 * MINUTE
    );
    use futures::StreamExt;
    let mut rows = ch
        .query_stream::<Counted>(&sql, &QuerySettings::new())
        .await
        .expect("count");
    rows.next().await.expect("a row").expect("a count").count
}

/// L17 (#835): a hit is limited by the samples of its newest points: A's
/// tail is under the cap where B's whole range is over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l17_a_hit_is_limited_by_its_newest_points() {
    skip_unless_live!();
    let a_port: u16 = 31_455;
    let b_port: u16 = 31_456;
    // The cap is read from the fixture, so the servers start after it.
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l17_it")).await;
    stop_levels(&db).await;
    let times = Times::new();
    {
        let loader_port: u16 = 31_457;
        let loader = Server::spawn(loader_port, &db, "0", &[]);
        load_fixture(loader.port, &times, 0.0);
    }
    let end = now_ms().div_euclid(STEP) * STEP;
    let l1 = Range::new("rate(rc_total[5m])", end - 2 * HOUR, end, STEP);
    let charge = charge_of(&db, l1.start, l1.end).await;
    // Just above L1's charge, with room for L2's one-minute tail.
    let cap = (charge + 4_000).to_string();
    let env = [("PULSUS_PROMQL_MAX_SAMPLES", cap.as_str())];
    let server_b = Server::spawn(b_port, &db, "0", &env);
    let server_a = Server::spawn(a_port, &db, "64MiB", &env);
    Server::settle_poll();
    same(&server_a, &server_b, l1, "L1");
    assert_eq!(
        same(&server_a, &server_b, l1.shifted(MINUTE), "L2").cache(),
        "hit",
        "L2"
    );
    // 40 more series, 200 samples each, ending now.
    let now = now_ms().div_euclid(5_000) * 5_000;
    for i in 20..60 {
        push_series(
            server_a.port,
            "a",
            labels("rc_total", &[("i", i.to_string())]),
            (0..200)
                .map(|k| (now - (199 - k) * 5_000, k as f64))
                .collect(),
        );
    }
    let refresh = l1.shifted(2 * MINUTE);
    let ra = refresh.send(server_a.port);
    let rb = refresh.send(server_b.port);
    assert_eq!(rb.status, 422, "B refuses: {}", rb.body);
    assert_eq!(ra.status, 200, "A answers: {}", cut(&ra.body));
    assert_eq!(ra.cache(), "hit", "A from its kept points");
    drop(server_a);
    drop(server_b);
}

/// L28 (#835): a tail past the cap is refused with the usual error, in one
/// statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l28_a_tail_past_the_cap_is_a_422() {
    skip_unless_live!();
    let a_port: u16 = 31_917;
    let b_port: u16 = 31_918;
    // The cap is read from the fixture, so the servers start after it.
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l28_it")).await;
    stop_levels(&db).await;
    let times = Times::new();
    {
        let loader_port: u16 = 31_919;
        let loader = Server::spawn(loader_port, &db, "0", &[]);
        load_fixture(loader.port, &times, 0.0);
    }
    let l1 = times.l1("rate(rc_total[5m])");
    // Exactly L1's charge: L1 passes.
    let cap = charge_of(&db, l1.start, l1.end).await;
    let env_cap = cap.to_string();
    let env = [("PULSUS_PROMQL_MAX_SAMPLES", env_cap.as_str())];
    let server_b = Server::spawn(b_port, &db, "0", &env);
    let server_a = Server::spawn(a_port, &db, "64MiB", &env);
    Server::settle_poll();
    assert_eq!(
        same(&server_a, &server_b, l1, "L1").cache(),
        "miss",
        "L28: L1"
    );
    // New series of 200 samples, one second apart, ending at the
    // refresh's end: inside its tail's fetch window, past the cap together.
    let refresh = l1.shifted(MINUTE);
    let series = (cap + 1).div_ceil(200);
    for i in 0..series {
        push_series(
            server_a.port,
            "a",
            labels("rc_total", &[("i", (100 + i).to_string())]),
            (0..200)
                .map(|k| (refresh.end - (199 - k) * 1_000, k as f64))
                .collect(),
        );
    }
    Server::settle_poll();
    let ra = refresh.send(server_a.port);
    let rb = refresh.send(server_b.port);
    assert_eq!(rb.status, 422, "L28: B refuses: {}", cut(&rb.body));
    assert_eq!(ra.status, 422, "L28: A refuses: {}", cut(&ra.body));
    assert_eq!(ra.body, rb.body, "L28: the same refusal");
    // One read of the tail, one statement over the tail's window alone
    // (#835 addendum).
    let sent = statements_of(&db, &query_id(&ra)).await;
    assert_eq!(sent.len(), 1, "L28: A's statements {sent:#?}");
    let lower = |query: &str| {
        query
            .split("unix_milli > ")
            .nth(1)
            .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|n| n.parse::<i64>().ok())
    };
    assert!(
        sent.iter()
            .all(|q| lower(q).is_some_and(|lo| lo > refresh.end - 30 * MINUTE)),
        "L28: a statement reads more than the tail: {sent:#?}"
    );
    drop(server_a);
    drop(server_b);
}

/// The histogram fixture of L21 and L24, through `port`.
fn load_histograms(port: u16, times: &Times) {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        BucketSpan, Histogram, HistogramCount, Label, TimeSeries, WriteRequest,
    };
    let samples = (times.now0 - times.t0) / 5_000;
    // L21: a native-histogram counter `hh`.
    let hs: Vec<Histogram> = (0..=samples)
        .map(|sample| {
            let count = sample as u64;
            Histogram {
                count: Some(HistogramCount::Int(3 * count)),
                sum: 1.5 * count as f64,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(HistogramCount::Int(0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                // Absolute counts n, n, n, delta-encoded.
                positive_deltas: vec![count as i64, 0, 0],
                timestamp: times.t0 + sample * 5_000,
                ..Default::default()
            }
        })
        .collect();
    for chunk in hs.chunks(2_000) {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: "__name__".to_string(),
                    value: "hh".to_string(),
                }],
                histograms: chunk.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let body = snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .expect("snappy");
        push(port, "a", &body);
    }
    // L24: two classic histograms; `hb_bucket`'s `le="10"` bucket grows
    // slower than its `le="1"` one, so its rates are not monotonic in `le`.
    for (name, broken) in [("hb_ok_bucket", false), ("hb_bucket", true)] {
        for (j, le) in ["0.1", "1", "10", "+Inf"].into_iter().enumerate() {
            let points: Vec<(i64, f64)> = (0..=samples)
                .map(|sample| {
                    let base = (j as f64 + 1.0) * sample as f64;
                    let held = if broken && j == 2 {
                        1.5 * sample as f64
                    } else {
                        base
                    };
                    (times.t0 + sample * 5_000, held)
                })
                .collect();
            push_series(port, "a", labels(name, &[("le", le.to_string())]), points);
        }
    }
}

/// L21: native histograms are kept and merged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l21_native_histograms_are_kept() {
    skip_unless_live!();
    let a_port: u16 = 31_458;
    let b_port: u16 = 31_459;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l21_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    load_histograms(rig.server_b.port, &rig.times);
    for query in ["histogram_quantile(0.9, rate(hh[5m]))", "hh"] {
        let l1 = rig.times.l1(query);
        same(&rig.server_a, &rig.server_b, l1, &format!("L1 {query}"));
        let second = same(
            &rig.server_a,
            &rig.server_b,
            l1.shifted(MINUTE),
            &format!("L2 {query}"),
        );
        assert_eq!(second.cache(), "hit", "{query}");
    }
}

/// L22: every refused shape bypasses without a lookup.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l22_refused_shapes_never_touch_the_cache() {
    skip_unless_live!();
    let a_port: u16 = 31_465;
    let b_port: u16 = 31_466;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l22_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let (lookups, shape) = (rig.server_a.lookups(), rig.server_a.bypassed("shape"));
    for query in [
        "(g > 50) or (g + 1)",
        "rate(rc_total[5m:1m])",
        "rate(rc_total[5m] @ end())",
        "label_replace(g, \"x\", \"$1\", \"i\", \"(.*)\")",
        "stddev(g)",
        "time()",
    ] {
        for round in 0..2 {
            let resp = same(
                &rig.server_a,
                &rig.server_b,
                rig.times.l1(query),
                &format!("L22 {query} {round}"),
            );
            assert_eq!(resp.cache(), "bypass", "{query}");
        }
    }
    assert_eq!(rig.server_a.lookups(), lookups, "A's lookups");
    assert_eq!(rig.server_a.bypassed("shape"), shape + 12);
}

/// L23: `or`, whose name latch can differ by step, bypasses.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l23_or_bypasses() {
    skip_unless_live!();
    let a_port: u16 = 31_467;
    let b_port: u16 = 31_468;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l23_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    // `g{i="0"}` is 60 for the fixture's first hour and 40 after; L1 here
    // spans that change.
    let end = rig.times.t0 + HOUR + 30 * MINUTE;
    let l1 = Range::new(
        "(g > 50) or (g + 1)",
        end - 2 * HOUR + 5 * MINUTE,
        end,
        STEP,
    );
    let shape = rig.server_a.bypassed("shape");
    assert_eq!(
        same(&rig.server_a, &rig.server_b, l1, "L23 L1").cache(),
        "bypass"
    );
    assert_eq!(
        same(&rig.server_a, &rig.server_b, l1.shifted(MINUTE), "L23 L2").cache(),
        "bypass"
    );
    // Both by the gate.
    assert_eq!(rig.server_a.bypassed("shape"), shape + 2);
}

/// L24: an answer carrying the forced-monotonicity info is never kept; the
/// control without it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l24_a_forced_monotonicity_info_is_never_kept() {
    skip_unless_live!();
    let a_port: u16 = 31_469;
    let b_port: u16 = 31_470;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l24_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    load_histograms(rig.server_b.port, &rig.times);
    let ok = rig
        .times
        .l1("histogram_quantile(0.9, rate(hb_ok_bucket[5m]))");
    same(&rig.server_a, &rig.server_b, ok, "control L1");
    let second = same(
        &rig.server_a,
        &rig.server_b,
        ok.shifted(MINUTE),
        "control L2",
    );
    assert_eq!(second.cache(), "hit", "control");
    assert!(second.through().is_some(), "control: Through");
    let hb = rig.times.l1("histogram_quantile(0.9, rate(hb_bucket[5m]))");
    for (shift, query) in [hb, hb.shifted(MINUTE)].into_iter().enumerate() {
        let resp = same(&rig.server_a, &rig.server_b, query, &format!("hb {shift}"));
        assert!(resp.body.contains("\"infos\""), "hb {shift}: the info");
        assert_eq!(resp.cache(), "bypass", "hb {shift}");
        assert!(resp.through().is_none(), "hb {shift}: no Through");
    }
}

// -- addendum 6 -------------------------------------------------------------

/// One count from `sql`, sent with a `log_comment` of its own so it is not
/// counted among the statements it counts.
async fn count(ch: &ChClient, sql: &str) -> u64 {
    ch.query_strings(sql, &QuerySettings::new().set("log_comment", "l25-count"))
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .remove(0)
        .parse()
        .expect("a count")
}

async fn server_now(ch: &ChClient) -> String {
    ch.query_strings(
        "SELECT toString(now64(6)) AS s",
        &QuerySettings::new().set("log_comment", "l25-clock"),
    )
    .await
    .expect("the server clock")
    .remove(0)
}

/// L25: every statement the read cache's poll sends names its task, and no
/// background task sends an initial SELECT without a `log_comment`; the
/// label sweep and the level discovery name theirs too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l25_background_statements_name_their_task() {
    skip_unless_live!();
    let a_port: u16 = 31_475;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l25_it")).await;
    let ch = client(db.name()).await;
    let started = server_now(&ch).await;
    let _a = Server::spawn(a_port, &db, "64MiB", &[]);
    let from = server_now(&ch).await;
    std::thread::sleep(Duration::from_secs(12));
    let to = server_now(&ch).await;
    exec(&ch, "SYSTEM FLUSH LOGS").await;
    let db_name = db.name();
    let in_window = |extra: &str| {
        format!(
            "SELECT toString(count()) AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND query_kind = 'Select' AND current_database = '{db_name}' \
               AND query_start_time_microseconds > toDateTime64('{from}', 6) \
               AND query_start_time_microseconds < toDateTime64('{to}', 6) AND {extra}"
        )
    };
    let since_start = |tag: &str| {
        format!(
            "SELECT toString(count()) AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND current_database = '{db_name}' \
               AND query_start_time_microseconds > toDateTime64('{started}', 6) \
               AND log_comment = '{tag}'"
        )
    };
    let poll = count(
        &ch,
        &in_window("log_comment = 'background:read-cache-poll'"),
    )
    .await;
    let unnamed = count(
        &ch,
        &in_window("is_initial_query AND log_comment = '' AND query != 'SELECT 1'"),
    )
    .await;
    let sweep = count(&ch, &since_start("background:label-cache-sweep")).await;
    let levels = count(&ch, &since_start("background:rollup-levels")).await;
    assert!(poll >= 2, "L25: the poll's statements in 12 s: {poll}");
    assert_eq!(unnamed, 0, "L25: initial SELECTs with no log_comment");
    assert!(sweep >= 1, "L25: the label sweep's statements: {sweep}");
    assert!(
        levels >= 1,
        "L25: the level discovery's statements: {levels}"
    );
}

/// L26: an answer with no series is not kept, so a series the label cache
/// lists only later is shown in full once it does (the e2e naming
/// scenario's push and query). C's first request is made after one of its
/// label sweeps and before the next, which the sweep counter confirms; an
/// attempt that misses that window is repeated with a new series.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l26_an_empty_answer_is_not_kept() {
    skip_unless_live!();
    let b_port: u16 = 31_476;
    let c_port: u16 = 31_477;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l26_it")).await;
    stop_levels(&db).await;
    let server_b = Server::spawn(b_port, &db, "0", &[]);
    let server_c = Server::spawn(c_port, &db, "64MiB", &[("PULSUS_CACHE_TTL", "20s")]);
    let sweeps = || server_c.metric("pulsus_label_cache_refreshes_total");
    // Tenant `a`'s label cache on C is swept from its first request on.
    let warm = http(
        server_c.port,
        "GET",
        "/api/v1/query?query=rc_new_total",
        &[("X-Scope-OrgID", "a")],
        b"",
    );
    assert_eq!(warm.status, 200, "L26: C's first request for tenant a");
    let mut attempt = 0;
    let (query, start, end) = loop {
        attempt += 1;
        assert!(
            attempt <= 4,
            "L26: no attempt fell between two of C's sweeps with tenant a's cache warm"
        );
        // Just after a sweep of C.
        let before = sweeps();
        let deadline = Instant::now() + Duration::from_secs(30);
        while sweeps() == before {
            assert!(
                Instant::now() < deadline,
                "L26: C did not sweep within 30 s"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
        let swept = sweeps();
        let run = format!("l26-{attempt}");
        let end = (now_ms() - MINUTE).div_euclid(STEP) * STEP;
        let points: Vec<(i64, f64)> = (0..=44)
            .map(|k| (end - 11 * MINUTE + k * STEP, (k * 3) as f64))
            .collect();
        push_series(
            server_b.port,
            "a",
            labels(
                "rc_new_total",
                &[("run", run.clone()), ("region", "eu".to_string())],
            ),
            points,
        );
        let query = format!("sum by (region) (rate(rc_new_total{{run=\"{run}\"}}[1m]))");
        let missed = label_misses(&server_c);
        let first = Range::new(&query, end - 10 * MINUTE, end, STEP).send(server_c.port);
        assert_eq!(first.status, 200, "L26: C's first request");
        if sweeps() != swept || label_misses(&server_c) != missed {
            // C swept during the request, or its label cache did not answer
            // it: the series may be listed. Again with a new series.
            continue;
        }
        assert_eq!(
            points_of(&first.body),
            None,
            "L26: C's first answer has no series"
        );
        assert_eq!(first.cache(), "bypass", "L26: C's first header");
        break (query, end - 10 * MINUTE, end);
    };
    let range = Range::new(&query, start, end, STEP);
    let deadline = Instant::now() + Duration::from_secs(30);
    let want = loop {
        let rb = range.send(server_b.port);
        assert_eq!(rb.status, 200, "L26: B");
        if points_of(&rb.body) == Some(41) {
            break rb.body;
        }
        assert!(Instant::now() < deadline, "L26: B never answered 41 points");
        std::thread::sleep(Duration::from_millis(500));
    };
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let rc = range.send(server_c.port);
        if rc.body == want {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "L26: within 25 s C's body never equalled B's: header {}, points {:?}",
            rc.cache(),
            points_of(&rc.body)
        );
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Every request the label cache did not answer, by any reason.
fn label_misses(server: &Server) -> u64 {
    http(server.port, "GET", "/metrics", &[], b"")
        .body
        .lines()
        .filter(|l| l.starts_with("pulsus_label_cache_misses_total{"))
        .filter_map(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        .sum::<f64>() as u64
}

/// The points of a range answer's one series; `None` when it has none.
fn points_of(body: &str) -> Option<usize> {
    let parsed: serde_json::Value = serde_json::from_str(body).expect("a JSON answer");
    let result = parsed["data"]["result"].as_array().expect("a result array");
    result
        .first()
        .map(|s| s["values"].as_array().map_or(0, Vec::len))
}

// -- issue #810 -------------------------------------------------------------

/// The statements one request sent, by its `X-Pulsus-Query-Id`.
async fn statements_of(db: &str, id: &str) -> Vec<String> {
    let ch = client(db).await;
    exec(&ch, "SYSTEM FLUSH LOGS").await;
    ch.query_strings(
        &format!(
            "SELECT query AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{id}' \
             ORDER BY query_start_time_microseconds"
        ),
        &QuerySettings::new().set("log_comment", "t810-log"),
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

/// The result rows of each statement one request sent, by its
/// `X-Pulsus-Query-Id`.
async fn result_rows_of(db: &str, id: &str) -> Vec<u64> {
    let ch = client(db).await;
    exec(&ch, "SYSTEM FLUSH LOGS").await;
    ch.query_strings(
        &format!(
            "SELECT toString(result_rows) AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND is_initial_query AND log_comment = '{id}'"
        ),
        &QuerySettings::new().set("log_comment", "t810-log"),
    )
    .await
    .expect("query_log")
    .iter()
    .map(|n| n.parse().expect("a count"))
    .collect()
}

/// One native-histogram counter through `port`, a sample every 5 s over
/// `(t0, now0]`.
fn push_histogram(port: u16, tenant: &str, labels: Vec<(String, String)>, times: &Times) {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        BucketSpan, Histogram, HistogramCount, Label, TimeSeries, WriteRequest,
    };
    let samples = (times.now0 - times.t0) / 5_000;
    let hs: Vec<Histogram> = (1..=samples)
        .map(|sample| {
            let count = sample as u64;
            Histogram {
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
                timestamp: times.t0 + sample * 5_000,
                ..Default::default()
            }
        })
        .collect();
    for chunk in hs.chunks(2_000) {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: labels
                    .iter()
                    .map(|(n, v)| Label {
                        name: n.clone(),
                        value: v.clone(),
                    })
                    .collect(),
                histograms: chunk.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let body = snap::raw::Encoder::new()
            .compress_vec(&req.encode_to_vec())
            .expect("snappy");
        push(port, tenant, &body);
    }
}

/// **T20 (issue #810, D14): a routed repeat with a new info is one
/// statement.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routed_repeat_with_a_new_info_is_one_statement() {
    skip_unless_live!();
    let a_port: u16 = 31_900;
    let b_port: u16 = 31_901;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t810_20_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let samples = (rig.times.now0 - rig.times.t0) / 5_000;
    for (j, le) in ["0.5", "1", "+Inf"].into_iter().enumerate() {
        let points: Vec<(i64, f64)> = (0..=samples)
            .map(|k| (rig.times.t0 + k * 5_000, (j as f64 + 1.0) * k as f64))
            .collect();
        push_series(
            rig.server_b.port,
            "a",
            labels("h_bucket", &[("le", le.to_string())]),
            points,
        );
    }
    let t1 = (rig.times.now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    write_level(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, t1).await;
    Server::settle_poll();
    let range = Range::new(
        "histogram_quantile(0.9, sum by (le) (rate(h_bucket[5m])))",
        t1 - 4 * HOUR,
        t1,
        STEP,
    );
    let first = same(&rig.server_a, &rig.server_b, range, "T20 first");
    assert_eq!(first.cache(), "miss", "T20: the first is kept");
    assert!(first.through().is_some(), "T20: the first has a Through");
    assert!(
        !first.body.contains("\"infos\""),
        "T20: the first has no info"
    );
    // `le="0.5"` jumps after `t1`, above `le="1"`, and the level is
    // written over the jump.
    let jump: Vec<(i64, f64)> = (0..12)
        .map(|k| (t1 + 2_500 + k * 5_000, 1e9 + k as f64))
        .collect();
    push_series(
        rig.server_b.port,
        "a",
        labels("h_bucket", &[("le", "0.5".to_string())]),
        jump,
    );
    write_level(&rig.db, t1, t1 + MINUTE).await;
    Server::settle_poll();
    let second = same(
        &rig.server_a,
        &rig.server_b,
        range.shifted(MINUTE),
        "T20 repeat",
    );
    assert_eq!(second.cache(), "hit", "T20: the repeat");
    assert!(
        second.body.contains("\"infos\""),
        "T20: the info: {}",
        cut(&second.body)
    );
    let sent = statements_of(&rig.db, &query_id(&second)).await;
    assert_eq!(sent.len(), 1, "T20: the repeat's statements {sent:#?}");
}

/// **T22 (issue #810, D14): a routed hit past the sample cap is refused in
/// one statement.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_routed_hit_past_the_sample_cap_is_refused_in_one_statement() {
    skip_unless_live!();
    let a_port: u16 = 31_902;
    let b_port: u16 = 31_903;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t810_22_it")).await;
    stop_levels(&db).await;
    let times = Times::new();
    {
        let loader_port: u16 = 31_904;
        let loader = Server::spawn(loader_port, &db, "0", &[]);
        load_fixture(loader.port, &times, 0.0);
    }
    let end = now_ms().div_euclid(STEP) * STEP;
    let l1 = Range::new("rate(rc_total[5m])", end - 4 * HOUR, end, STEP);
    write_level(
        &db,
        times.t0.div_euclid(MINUTE) * MINUTE,
        end.div_euclid(MINUTE) * MINUTE,
    )
    .await;
    // The level rows L1 reads: its lattice's fetch window, the 5 m range
    // and the 5 m lookback before the first bucket end, to its last step.
    let lo = (l1.start + MINUTE - 1).div_euclid(MINUTE) * MINUTE - 10 * MINUTE;
    let charge = {
        #[derive(pulsus_clickhouse::Row, serde::Deserialize, serde::Serialize)]
        struct Counted {
            #[serde(rename = "n")]
            count: u64,
        }
        let ch = client(&db).await;
        let sql = format!(
            "SELECT count() AS n FROM {}.metric_samples_60s WHERE kind = 0 AND org_id = 'a' \
             AND t_end > {lo} AND t_end <= {} AND fingerprint IN \
             (SELECT fingerprint FROM {}.metric_labels WHERE org_id = 'a' AND metric_name = 'rc_total')",
            db.name(),
            l1.end,
            db.name()
        );
        use futures::StreamExt;
        let mut rows = ch
            .query_stream::<Counted>(&sql, &QuerySettings::new())
            .await
            .expect("count");
        rows.next().await.expect("a row").expect("a count").count
    };
    // Room for L2's tail, 20 series over about 15 buckets; the refresh's
    // tail adds the 40 new series' rows.
    let cap = (charge + 400).to_string();
    let env = [("PULSUS_PROMQL_MAX_SAMPLES", cap.as_str())];
    let server_b = Server::spawn(b_port, &db, "0", &env);
    let server_a = Server::spawn(a_port, &db, "64MiB", &env);
    Server::settle_poll();
    let first = same(&server_a, &server_b, l1, "L1");
    println!(
        "T22: charge counted {charge}, L1's result rows {:?}",
        result_rows_of(&db, &query_id(&first)).await
    );
    assert_eq!(first.cache(), "miss", "T22: L1");
    let second = same(&server_a, &server_b, l1.shifted(MINUTE), "L2");
    println!(
        "T22: L2's result rows {:?}",
        result_rows_of(&db, &query_id(&second)).await
    );
    assert_eq!(second.cache(), "hit", "T22: L2");
    // 40 more series, 200 samples each, ending now, and their level rows.
    let now = now_ms().div_euclid(5_000) * 5_000;
    for i in 20..60 {
        push_series(
            server_a.port,
            "a",
            labels("rc_total", &[("i", i.to_string())]),
            (0..200)
                .map(|k| (now - (199 - k) * 5_000, k as f64))
                .collect(),
        );
    }
    write_level(
        &db,
        end.div_euclid(MINUTE) * MINUTE,
        (now + MINUTE).div_euclid(MINUTE) * MINUTE,
    )
    .await;
    // Rows of the new series before `end` too.
    {
        let ch = client(&db).await;
        exec(
            &ch,
            &format!(
                "INSERT INTO {db_name}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, \
                 min, max, sum, count, inc, flags, built_at) \
                 SELECT 0, org_id, fingerprint, (intDiv(unix_milli - 1, 60000) + 1) * 60000 AS te, \
                 max(unix_milli), argMax(value, unix_milli), min(value), max(value), sum(value), \
                 toUInt32(count()), max(value) - min(value), 0, 0 \
                 FROM {db_name}.metric_samples WHERE unix_milli <= {end_ms} AND fingerprint IN \
                 (SELECT fingerprint FROM {db_name}.metric_labels WHERE org_id = 'a' AND metric_name = 'rc_total' \
                  AND toUInt32OrZero(JSONExtractString(labels, 'i')) >= 20) \
                 GROUP BY org_id, fingerprint, te",
                db_name = db.name(),
                end_ms = end.div_euclid(MINUTE) * MINUTE
            ),
        )
        .await;
    }
    Server::settle_poll();
    // Issue #980 part 3: the refresh ends at least 5 min after now, read
    // here before the server reads its own clock, so A's selector, a stale
    // miss ending after now, is asked again at now.
    let shift =
        (2 * MINUTE).max((now_ms() + 5 * MINUTE - l1.end).div_euclid(MINUTE) * MINUTE + MINUTE);
    let refresh = l1.shifted(shift);
    let ra = refresh.send(server_a.port);
    let rb = refresh.send(server_b.port);
    assert_eq!(rb.status, 422, "T22: B refuses: {}", rb.body);
    assert_eq!(ra.status, 200, "T22: A answers: {}", cut(&ra.body));
    assert_eq!(ra.cache(), "hit", "T22: A from its kept points");
    let sent = statements_of(&db, &query_id(&ra)).await;
    println!(
        "T22: the refresh's result rows on A {:?}",
        result_rows_of(&db, &query_id(&ra)).await
    );
    // Issue #980 part 3: the label cache, asked again at now, lists A's
    // selector: the read alone.
    assert_eq!(sent.len(), 1, "T22: A's statements {sent:#?}");
    assert!(
        !sent[0].contains("LIMIT 257"),
        "T22: A's read, no lookup {sent:#?}"
    );
    drop(server_a);
    drop(server_b);
}

/// **T23 (issue #810, D14): a query with an unrouted read is never kept.**
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_with_an_unrouted_read_is_never_kept() {
    skip_unless_live!();
    let a_port: u16 = 31_905;
    let b_port: u16 = 31_906;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t810_23_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let samples = (rig.times.now0 - rig.times.t0) / 5_000;
    let counter = |rate: f64| -> Vec<(i64, f64)> {
        (1..=samples)
            .map(|k| (rig.times.t0 + k * 5_000, rate * k as f64))
            .collect()
    };
    push_series(
        rig.server_b.port,
        "a",
        labels("a", &[("x", "f".to_string())]),
        counter(1.0),
    );
    push_histogram(
        rig.server_b.port,
        "a",
        labels("a", &[("x", "h".to_string())]),
        &rig.times,
    );
    push_series(
        rig.server_b.port,
        "a",
        labels("b", &[("x", "f".to_string())]),
        counter(2.0),
    );
    push_series(
        rig.server_b.port,
        "a",
        labels("b", &[("x", "h".to_string())]),
        counter(3.0),
    );
    let end = (rig.times.now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    write_level(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, end).await;
    Server::settle_poll();
    let range = Range::new("rate(a[5m]) + irate(b[5m])", end - 4 * HOUR, end, MINUTE);
    let first = same(&rig.server_a, &rig.server_b, range, "T23 first");
    // Both servers sweep the tenant slot their first request created.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(first.cache(), "bypass", "T23: the first is not kept");
    let ra = range.shifted(MINUTE).send(rig.server_a.port);
    let rb = range.shifted(MINUTE).send(rig.server_b.port);
    assert_eq!(
        (ra.status, rb.status),
        (200, 200),
        "T23: {} / {}",
        ra.body,
        rb.body
    );
    assert_eq!(ra.cache(), "bypass", "T23: the second");
    assert!(ra.body == rb.body, "T23: A and B differ");
    // The same reads on A and B. Each server's own label cache decides
    // whether a statement names its series by a list or by the ID
    // statement, and whether a raw read hydrates its labels by a statement
    // of its own; so the texts are compared by their first line, and the
    // label statement is left out.
    let head = |sent: Vec<String>| -> Vec<String> {
        sent.iter()
            .map(|q| q.lines().next().unwrap_or("").to_string())
            .filter(|q| !q.starts_with("SELECT fingerprint, any(name) AS metric_name"))
            .collect()
    };
    let (mut sa, mut sb) = (
        head(statements_of(&rig.db, &query_id(&ra)).await),
        head(statements_of(&rig.db, &query_id(&rb)).await),
    );
    // The reads of one request run concurrently.
    sa.sort();
    sb.sort();
    assert!(!sb.is_empty(), "T23: B's statements");
    assert_eq!(sa, sb, "T23: the second's statements on A and B");
}

// -- issue #810, addendum r6 -----------------------------------------------

/// The 60 s level for `(from, to]` from the raw samples, as a build writes
/// it (no offset), and one run row `(from, to]`.
async fn write_level_exact(db: &str, from: i64, to: i64) {
    let ch = client(db).await;
    exec(
        &ch,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_end, t_last, last, \
             min, max, sum, count, inc, flags, built_at) \
             SELECT 0, org_id, fingerprint, (intDiv(unix_milli - 1, 60000) + 1) * 60000 AS te, \
             max(unix_milli), argMax(value, unix_milli), min(value), max(value), sum(value), \
             toUInt32(count()), max(value) - min(value), 0, {to} \
             FROM {db}.metric_samples WHERE unix_milli > {from} AND unix_milli <= {to} \
             GROUP BY org_id, fingerprint, te"
        ),
    )
    .await;
    exec(
        &ch,
        &format!(
            "INSERT INTO {db}.metric_samples_60s (kind, org_id, fingerprint, t_last, t_end) \
             VALUES (1, '', 0, {from}, {to})"
        ),
    )
    .await;
}

/// One native-histogram sample of a new series `labels` at `at`.
fn push_one_histogram(port: u16, labels: Vec<(String, String)>, at: i64) {
    use prost::Message;
    use pulsus_write::protocols::remote_write::{
        BucketSpan, Histogram, HistogramCount, Label, TimeSeries, WriteRequest,
    };
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: labels
                .iter()
                .map(|(n, v)| Label {
                    name: n.clone(),
                    value: v.clone(),
                })
                .collect(),
            histograms: vec![Histogram {
                count: Some(HistogramCount::Int(3)),
                sum: 1.5,
                schema: 0,
                zero_threshold: 0.001,
                zero_count: Some(HistogramCount::Int(0)),
                positive_spans: vec![BucketSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_deltas: vec![1, 0, 0],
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
    push(port, "a", &body);
}

/// **T39 (issue #810, addendum r6): a histogram at storage keeps the entry
/// out.** `c` holds a native-histogram series inside the range: both of its
/// requests are read raw and nothing is kept; `d`, floats only, is kept and
/// its repeat is a hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_histogram_at_storage_keeps_the_entry_out() {
    skip_unless_live!();
    let a_port: u16 = 31_907;
    let b_port: u16 = 31_908;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t810_39_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let samples = (rig.times.now0 - rig.times.t0) / 5_000;
    let floats: Vec<(i64, f64)> = (1..=samples)
        .map(|k| (rig.times.t0 + k * 5_000, (k % 97) as f64))
        .collect();
    push_series(
        rig.server_b.port,
        "a",
        labels("c", &[("x", "f".to_string())]),
        floats.clone(),
    );
    push_series(
        rig.server_b.port,
        "a",
        labels("d", &[("x", "f".to_string())]),
        floats,
    );
    push_histogram(
        rig.server_b.port,
        "a",
        labels("c", &[("x", "h".to_string())]),
        &rig.times,
    );
    let end = (rig.times.now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    write_level_exact(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, end).await;
    Server::settle_poll();
    let d_range = Range::new("last_over_time(d[1m])", end - 4 * HOUR, end, MINUTE);
    assert_eq!(
        same(&rig.server_a, &rig.server_b, d_range, "T39 d").cache(),
        "miss",
        "T39: d is kept"
    );
    assert_eq!(
        same(
            &rig.server_a,
            &rig.server_b,
            d_range.shifted(MINUTE),
            "T39 d repeat"
        )
        .cache(),
        "hit",
        "T39: d's repeat"
    );
    let c_range = Range::new("last_over_time(c[1m])", end - 4 * HOUR, end, MINUTE);
    assert_eq!(
        same(&rig.server_a, &rig.server_b, c_range, "T39 c").cache(),
        "bypass",
        "T39: c is not kept"
    );
    assert_eq!(
        same(
            &rig.server_a,
            &rig.server_b,
            c_range.shifted(MINUTE),
            "T39 c repeat"
        )
        .cache(),
        "bypass",
        "T39: c's repeat"
    );
}

/// **T41 (issue #810, addendum r6): a raw-tail merge is answered but not
/// stored.** A kept answer over floats; a native-histogram sample lands in
/// the newer points; the repeat is a hit whose tail is read raw, answered as
/// the cache-off server answers, and the entry kept stays the first one; a
/// third request is again such a hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_raw_tail_merge_is_answered_but_not_stored() {
    skip_unless_live!();
    let a_port: u16 = 31_909;
    let b_port: u16 = 31_910;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t810_41_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let samples = (rig.times.now0 - rig.times.t0) / 5_000;
    let floats: Vec<(i64, f64)> = (1..=samples)
        .map(|k| (rig.times.t0 + k * 5_000, (k % 97) as f64))
        .collect();
    push_series(
        rig.server_b.port,
        "a",
        labels("x", &[("s", "f".to_string())]),
        floats,
    );
    let built_to = rig.times.now0.div_euclid(MINUTE) * MINUTE;
    write_level_exact(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, built_to).await;
    Server::settle_poll();
    let end = built_to;
    let range = Range::new("last_over_time(x[1m])", end - 4 * HOUR, end, MINUTE);
    let first = same(&rig.server_a, &rig.server_b, range, "T41 first");
    assert_eq!(first.cache(), "miss", "T41: kept");
    let kept = first.through().expect("T41: a Through");
    // In the newer points: after the kept points' windows, before the
    // repeat's end.
    push_one_histogram(
        rig.server_b.port,
        labels("x", &[("s", "h".to_string())]),
        end + 30_000,
    );
    // Visible before the repeat, so A's tail and B's read see the same
    // samples.
    let ch = client(rig.db.name()).await;
    let landed = format!(
        "SELECT toString(count()) AS s FROM {}.metric_hist_samples WHERE unix_milli = {}",
        rig.db.name(),
        end + 30_000
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    while count(&ch, &landed).await == 0 {
        assert!(Instant::now() < deadline, "T41: the histogram never landed");
        std::thread::sleep(Duration::from_millis(200));
    }
    // Both servers sweep the new series before the repeat.
    std::thread::sleep(Duration::from_secs(3));
    let second = same(
        &rig.server_a,
        &rig.server_b,
        range.shifted(MINUTE),
        "T41 repeat",
    );
    assert_eq!(second.cache(), "hit", "T41: the repeat");
    assert_eq!(second.through(), Some(kept), "T41: the merge is not stored");
    assert!(
        second.body.contains("\"h\""),
        "T41: the histogram is in the answer"
    );
    let third = same(
        &rig.server_a,
        &rig.server_b,
        range.shifted(2 * MINUTE),
        "T41 third",
    );
    assert_eq!(third.cache(), "hit", "T41: the third");
    assert_eq!(third.through(), Some(kept), "T41: still the first entry");
}

// -- issue #836 ---------------------------------------------------------------

/// The last step answered in a matrix answer, milliseconds.
fn last_step(body: &str) -> Option<i64> {
    let parsed: serde_json::Value = serde_json::from_str(body).expect("a JSON answer");
    parsed["data"]["result"]
        .as_array()
        .expect("a result array")
        .iter()
        .flat_map(|s| s["values"].as_array().cloned().unwrap_or_default())
        .filter_map(|p| p[0].as_f64())
        .map(|s| (s * 1000.0).round() as i64)
        .max()
}

/// **E4 (issue #836): the read cache keeps no point past the answer's last
/// answered step, and the next request reads the bucket built since.** An
/// 8 h routed panel, the first level built to `W`: its answer ends at `W`
/// and its kept points end at or before it; after one more bucket is built,
/// the shifted repeat is a hit that answers it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e4_the_kept_points_end_at_the_answered_steps() {
    skip_unless_live!();
    let a_port: u16 = 31_920;
    let b_port: u16 = 31_921;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_t836_e4_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let end = rig.times.now0.div_euclid(MINUTE) * MINUTE;
    let built = end - 10 * MINUTE;
    write_level(&rig.db, rig.times.t0.div_euclid(MINUTE) * MINUTE, built).await;
    Server::settle_poll();
    let panel = Range::new("rate(rc_total[5m])", end - 8 * HOUR, end, MINUTE);
    let first = same(&rig.server_a, &rig.server_b, panel, "E4 first");
    assert_eq!(first.cache(), "miss", "E4: kept");
    let answered = last_step(&first.body).expect("E4: an answer");
    assert_eq!(answered, built, "E4: the answer ends at the built bucket");
    let kept = first.through().expect("E4: a Through header");
    assert!(
        kept <= answered,
        "E4: kept to {kept}, past the last answered step {answered}"
    );
    write_level(&rig.db, built, built + MINUTE).await;
    Server::settle_poll();
    let second = same(
        &rig.server_a,
        &rig.server_b,
        panel.shifted(MINUTE),
        "E4 second",
    );
    assert_eq!(second.cache(), "hit", "E4: the repeat");
    assert_eq!(
        last_step(&second.body),
        Some(built + MINUTE),
        "E4: the bucket built since is answered"
    );
}

// -- issue #917 stage 0: the watermark poll reads from the last watermark ---

/// The two levels W2 and W3 build, with their widths.
const W_LEVELS: [(&str, i64); 2] = [
    ("metric_samples_60s", MINUTE),
    ("metric_samples_720s", 720_000),
];

/// One run row per insert, each a part of its own: merges are stopped on
/// both levels first.
async fn write_run_rows(ch: &ChClient, db: &str, table: &str, width: i64, ends: &[i64]) {
    for &end in ends {
        exec(
            ch,
            &format!(
                "INSERT INTO {db}.{table} (kind, org_id, fingerprint, t_last, t_end) \
                 VALUES (1, '', 0, {}, {end})",
                end - width
            ),
        )
        .await;
    }
}

/// The levels stopped and emptied, and their merges stopped.
async fn quiet_levels(db: &str) {
    stop_levels(db).await;
    let ch = client(db).await;
    for (t, _) in W_LEVELS {
        exec(&ch, &format!("SYSTEM STOP MERGES {db}.{t}")).await;
    }
}

/// A poll's cache, its level list, and the client it reads with.
struct PollRig {
    cache: pulsus_read::metrics::read_cache::ReadCache,
    levels: pulsus_read::metrics::rollup::LevelSlot,
    ch: ChClient,
    db: String,
}

impl PollRig {
    async fn new(db: &str) -> Self {
        let cache = pulsus_read::metrics::read_cache::ReadCache::new(
            pulsus_read::metrics::read_cache::ReadCacheConfig {
                budget_bytes: 1 << 20,
                tenant_share_pct: 50,
                clustered: false,
            },
        );
        let rig = PollRig {
            cache,
            levels: pulsus_read::metrics::rollup::LevelSlot::new(),
            ch: client(db).await,
            db: db.to_string(),
        };
        rig.discover().await;
        rig
    }

    async fn discover(&self) {
        pulsus_read::metrics::rollup::refresh_levels(&self.levels, &self.ch, &self.db, "", None)
            .await
            .expect("the levels");
    }

    /// One poll; the watermarks it recorded.
    async fn poll(&self) -> Vec<(i64, i64)> {
        let failures = self.cache.snapshot().poll_failures_total;
        pulsus_read::metrics::read_cache::poll_once(
            &self.cache,
            &self.ch,
            &self.db,
            None,
            &self.levels,
        )
        .await;
        assert_eq!(
            self.cache.snapshot().poll_failures_total,
            failures,
            "the poll failed"
        );
        self.cache.level_watermarks().expect("watermarks recorded")
    }

    /// What today's statement, every level read whole, gives: per level the
    /// least of its shards' newest run-row ends, `0` with none.
    async fn today(&self) -> Vec<(i64, i64)> {
        let lv = self.levels.get().expect("levels");
        let arms: Vec<(usize, &str, Option<i64>)> = lv
            .levels
            .iter()
            .enumerate()
            .map(|(i, l)| (i, l.table.as_str(), None))
            .collect();
        let sql = pulsus_read::metrics::read_cache::watermark_sql(&self.db, &arms, false)
            .expect("a statement");
        let rows: Vec<(usize, i64)> = self
            .ch
            .query_strings(
                &format!(
                    "SELECT concat(toString(level), ' ', toString(watermark_ms)) AS s FROM ({sql})"
                ),
                &QuerySettings::new().set("log_comment", "917-w-today"),
            )
            .await
            .expect("today's statement")
            .iter()
            .map(|row| {
                let (level, watermark) = row.split_once(' ').expect("two fields");
                (
                    level.parse().expect("level"),
                    watermark.parse().expect("watermark"),
                )
            })
            .collect();
        lv.levels
            .iter()
            .enumerate()
            .map(|(i, l)| {
                let wm = rows.iter().find(|(r, _)| *r == i).map_or(0, |(_, w)| *w);
                (l.res_ms, wm)
            })
            .collect()
    }

    /// The newest watermark statement the poll sent on this database:
    /// `(text, parts selected, marks selected)`.
    async fn last_statement(&self) -> (String, u64, u64) {
        exec(&self.ch, "SYSTEM FLUSH LOGS").await;
        let row = self
            .ch
            .query_strings(
                &format!(
                    "SELECT concat(toString(ProfileEvents['SelectedParts']), '\\t', \
                     toString(ProfileEvents['SelectedMarks']), '\\t', query) AS s \
                     FROM system.query_log WHERE type = 'QueryFinish' \
                     AND current_database = '{}' AND log_comment = 'background:read-cache-poll' \
                     AND query LIKE '%watermark_ms%' ORDER BY event_time_microseconds DESC LIMIT 1",
                    self.db
                ),
                &QuerySettings::new().set("log_comment", "917-w-log"),
            )
            .await
            .expect("query_log")
            .pop()
            .expect("a watermark statement");
        let mut fields = row.splitn(3, '\t');
        let parts = fields.next().expect("parts").parse().expect("parts");
        let marks = fields.next().expect("marks").parse().expect("marks");
        (fields.next().expect("text").to_string(), parts, marks)
    }

    /// The active parts of the two levels W2 builds.
    async fn active_parts(&self) -> u64 {
        let tables = W_LEVELS
            .iter()
            .map(|(t, _)| format!("'{t}'"))
            .collect::<Vec<_>>()
            .join(", ");
        count(
            &self.ch,
            &format!(
                "SELECT toString(count()) AS s FROM system.parts \
                 WHERE database = '{}' AND table IN ({tables}) AND active",
                self.db
            ),
        )
        .await
    }
}

/// The recorded watermark of the level of width `res`.
fn wm_of(wms: &[(i64, i64)], res: i64) -> i64 {
    wms.iter()
        .find(|(w, _)| *w == res)
        .map_or_else(|| panic!("no level {res}: {wms:?}"), |(_, m)| *m)
}

/// W2: two levels built twice. The second poll records the newer
/// watermarks, the same as today's statement, and reads only the parts that
/// reach its last watermark, one mark each; read whole, it reads one mark of
/// every active part.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w2_the_poll_reads_each_level_from_its_last_watermark() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_w2_it")).await;
    quiet_levels(db.name()).await;
    let poll_rig = PollRig::new(db.name()).await;
    let t0 = (now_ms() - 20 * HOUR).div_euclid(DAY_W) * DAY_W;
    for (table, width) in W_LEVELS {
        write_run_rows(
            &poll_rig.ch,
            db.name(),
            table,
            width,
            &[t0 + width, t0 + 2 * width, t0 + 3 * width],
        )
        .await;
    }
    let first = poll_rig.poll().await;
    assert_eq!(first, poll_rig.today().await, "W2: first poll");
    for (t, w) in W_LEVELS {
        assert_eq!(wm_of(&first, w), t0 + 3 * w, "W2: first poll, {t}");
        write_run_rows(&poll_rig.ch, db.name(), t, w, &[t0 + 4 * w]).await;
    }
    let second = poll_rig.poll().await;
    assert_eq!(second, poll_rig.today().await, "W2: second poll");
    for (t, w) in W_LEVELS {
        assert_eq!(wm_of(&second, w), t0 + 4 * w, "W2: second poll, {t}");
    }
    let (text, parts, marks) = poll_rig.last_statement().await;
    let active = poll_rig.active_parts().await;
    assert_eq!(active, 8, "W2: four parts a level");
    assert!(
        parts < active,
        "W2: the second poll selected {parts} of {active} active parts: {text}"
    );
    assert!(
        marks <= parts,
        "W2: {marks} marks over {parts} parts: {text}"
    );
}

/// A day, the partition width of a level table.
const DAY_W: i64 = 24 * HOUR;

/// W3: the database dropped and built again between polls, its levels now
/// ending before the last watermarks. Each poll records today's
/// watermarks, and the poll after the one that read the new identity reads
/// every level whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn w3_a_recreated_database_is_read_whole() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_w3_it")).await;
    quiet_levels(db.name()).await;
    let poll_rig = PollRig::new(db.name()).await;
    let t0 = (now_ms() - 20 * HOUR).div_euclid(DAY_W) * DAY_W;
    for (t, w) in W_LEVELS {
        write_run_rows(&poll_rig.ch, db.name(), t, w, &[t0 + 10 * w]).await;
    }
    let first = poll_rig.poll().await;
    assert_eq!(first, poll_rig.today().await, "W3: first poll");
    live_db::drop_db(db.name()).await;
    live_db::build_schema(db.name()).await;
    quiet_levels(db.name()).await;
    poll_rig.discover().await;
    for (t, w) in W_LEVELS {
        write_run_rows(&poll_rig.ch, db.name(), t, w, &[t0 + 2 * w]).await;
    }
    let second = poll_rig.poll().await;
    assert_eq!(
        second,
        poll_rig.today().await,
        "W3: the poll that read the new identity"
    );
    for (t, w) in W_LEVELS {
        assert_eq!(wm_of(&second, w), t0 + 2 * w, "W3: second poll, {t}");
    }
    let third = poll_rig.poll().await;
    assert_eq!(third, poll_rig.today().await, "W3: the poll after");
    let (text, _, _) = poll_rig.last_statement().await;
    assert!(
        !text.contains("t_end >="),
        "W3: the poll after the identity change reads whole: {text}"
    );
}

/// Issue #914 (L28e): an explain-only range request follows the cache's own
/// decision and changes nothing: a range the kept points cover lists no
/// statement, a hit lists the tail's statements whether or not `stats` is
/// set, and the plain request after them is still a hit that extends the
/// entry. A's label cache lists tenant `a`'s series before the first
/// request, so every tail reads the listed series in one statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn l28_explain_only_follows_the_cache() {
    use explain_only::{check_s, explain_of, listed, plain_statements, rows_of};
    skip_unless_live!();
    let a_port: u16 = 31_561;
    let b_port: u16 = 31_562;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_l28e_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let send = |range: Range<'_>, only: bool| {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step={}{}",
            encode(range.query),
            secs(range.start),
            secs(range.end),
            secs(range.step),
            range.extra
        );
        let mut headers = vec![("X-Scope-OrgID", range.tenant)];
        if only {
            headers.push(("X-Pulsus-Explain", "only"));
        }
        http(rig.server_a.port, "GET", &path, &headers, b"")
    };
    let id = |resp: &Resp| {
        resp.header("x-pulsus-query-id")
            .expect("an X-Pulsus-Query-Id")
            .to_string()
    };
    let without_comment = |listed: Vec<explain_only::Listed>| -> Vec<explain_only::Listed> {
        listed
            .into_iter()
            .map(|mut s| {
                s.settings.retain(|(k, _)| k != "log_comment");
                s
            })
            .collect()
    };

    let range = rig.times.l1("rate(rc_total[5m])");
    // 0: tenant `a` is in use on A and A's label cache lists its 20
    // `rc_total` series. Until a pass has committed for the tenant the
    // cache is cold, and the tail reads by the fallback's one statement,
    // whose text is not the listed read's. Step 3 compares texts, so the
    // cache is made warm first.
    let warm = format!(
        "/api/v1/query?query=rc_total&time={}",
        secs(range.end + STEP)
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let probe = http(
            rig.server_a.port,
            "GET",
            &warm,
            &[("X-Scope-OrgID", "a"), ("X-Pulsus-Explain", "1")],
            b"",
        );
        if probe.status == 200 && probe.body.contains("label cache: 20 matching series") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "step 0: A's label cache never listed tenant a's series: {}",
            probe.body
        );
        std::thread::sleep(Duration::from_millis(250));
    }

    // 1: the plain request is kept through c1.
    let first = send(range, false);
    assert_eq!(first.status, 200, "{}", first.body);
    assert_eq!(first.cache(), "miss", "step 1");
    let c1 = first.through().expect("a kept point");

    // 2: a range ending at c1 is covered.
    let covered = send(Range { end: c1, ..range }, true);
    let e2 = explain_of(covered.status, &covered.body);
    assert_eq!(e2["read_cache"], "covered", "step 2: {e2}");
    assert_eq!(listed(&e2), Vec::new(), "step 2");
    assert_eq!(e2["routing"], serde_json::Value::Null, "step 2");
    assert_eq!(rows_of(&rig.db, &id(&covered)).await, 0, "step 2 sent");

    // 3 and 4: one step later is a hit, with or without `stats`.
    let shifted = range.shifted(STEP);
    let hit = send(shifted, true);
    let e3 = explain_of(hit.status, &hit.body);
    assert_eq!(e3["read_cache"], "hit", "step 3: {e3}");
    let hit_stats = send(shifted.extra("&stats=all"), true);
    let e4 = explain_of(hit_stats.status, &hit_stats.body);
    assert_eq!(e4["read_cache"], "hit", "step 4: {e4}");
    assert_eq!(
        without_comment(listed(&e4)),
        without_comment(listed(&e3)),
        "step 4: the same statements as step 3"
    );

    // 5: the plain request is still a hit, and extends the entry.
    let plain = send(shifted, false);
    assert_eq!(plain.status, 200, "{}", plain.body);
    assert_eq!(plain.cache(), "hit", "step 5: the cache is as it was");
    assert!(
        plain.through().is_some_and(|t| t > c1),
        "step 5: the entry is extended past {c1}: {:?}",
        plain.through()
    );
    let sent = plain_statements(&rig.db, &id(&plain)).await;
    let listed3 = listed(&e3);
    // The cache lists the tail's series, so the plain tail is one read and
    // the preview lists it with nothing undetermined.
    assert_eq!(
        sent.len(),
        1,
        "step 5's plain tail: one read of the listed series: {sent:?}"
    );
    check_s("step 3", &listed3, &id(&hit), &sent, &id(&plain), 1);
    assert!(
        e3["stages"]
            .as_array()
            .expect("stages")
            .iter()
            .any(|st| st["sql"] == "label cache: 20 matching series"),
        "step 3: {e3}"
    );
    assert_eq!(
        explain_only::undetermined(&e3),
        Vec::<String>::new(),
        "step 3: {e3}"
    );

    // 6: once extended, the same range is covered, `stats` or not.
    let after = send(shifted.extra("&stats=all"), true);
    let e6 = explain_of(after.status, &after.body);
    assert_eq!(e6["read_cache"], "covered", "step 6: {e6}");
    assert_eq!(listed(&e6), Vec::new(), "step 6");
}

// -- issue #980 part 3: a request ending in the future ---------------------

/// The main-built `pulsusdb` the future-end cases compare with, from
/// `PULSUS_TEST_BASE_BIN`. A live run without it fails: the cases have
/// nothing to compare with.
fn base_bin() -> String {
    std::env::var("PULSUS_TEST_BASE_BIN").unwrap_or_else(|_| {
        panic!("set PULSUS_TEST_BASE_BIN to a main-built pulsusdb (CI builds one)")
    })
}

/// A database with the fixture and its histograms, and two servers over
/// it with the read cache on: A this build, B the main-built one.
async fn rig_against_base(
    db: live_db::ScopedDb,
    a_port: u16,
    b_port: u16,
    env: &[(&str, &str)],
    base: &str,
) -> Rig {
    stop_levels(&db).await;
    let times = Times::new();
    let server_b = Server::spawn_bin(base, b_port, &db, "64MiB", env);
    load_fixture(server_b.port, &times, 0.0);
    load_histograms(server_b.port, &times);
    let server_a = Server::spawn(a_port, &db, "64MiB", env);
    Server::settle_poll();
    Rig {
        server_a,
        server_b,
        times,
        db,
    }
}

/// `E`: 10 min ahead of now, on a 60 s boundary.
fn ahead() -> i64 {
    (now_ms() + 10 * MINUTE).div_euclid(MINUTE) * MINUTE
}

/// `path` sent to A and B: both statuses, and the bodies byte-equal.
fn same_get(server_a: &Server, server_b: &Server, path: &str, what: &str) -> Resp {
    let ra = http(server_a.port, "GET", path, &[("X-Scope-OrgID", "a")], b"");
    let rb = http(server_b.port, "GET", path, &[("X-Scope-OrgID", "a")], b"");
    assert_eq!(ra.status, rb.status, "{what}: A {} B {}", ra.body, rb.body);
    assert!(
        ra.body == rb.body,
        "{what}: A and B differ\nA: {}\nB: {}",
        cut(&ra.body),
        cut(&rb.body)
    );
    ra
}

/// **S1 (issue #980 part 3)**: a range ending 10 min ahead is answered as
/// the main-built server answers it, and A's repeats are read-cache hits;
/// a float and histogram sum keeps its info.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s1_a_future_end_is_served_as_main_serves_it() {
    skip_unless_live!();
    let base = base_bin();
    let a_port: u16 = 31_922;
    let b_port: u16 = 31_923;
    let rig = rig_against_base(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_s1_it")).await,
        a_port,
        b_port,
        &[],
        &base,
    )
    .await;
    let end = ahead();
    let long = Range::new(r#"rc_total{i="1"}"#, end - HOUR, end, MINUTE);
    for request_no in 1..=3 {
        let got = same(
            &rig.server_a,
            &rig.server_b,
            long,
            &format!("S1 request {request_no}"),
        );
        if request_no > 1 {
            assert_eq!(got.cache(), "hit", "S1 request {request_no}");
        }
    }
    let mixed = Range::new(
        "sum(rate(rc_total[5m])) + sum(rate(hh[5m]))",
        end - HOUR,
        end,
        MINUTE,
    );
    let got = same(&rig.server_a, &rig.server_b, mixed, "S1 mixed");
    assert!(got.body.contains("(1:1)"), "S1 mixed: {}", cut(&got.body));
}

/// **S2**: a regex-name selector ending ahead, the tenant's first request to
/// the server, is looked up (issue #988) and answers as the plain name does,
/// range and instant.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s2_a_future_regex_name_answers_as_the_plain_name() {
    skip_unless_live!();
    let a_port: u16 = 31_927;
    let b_port: u16 = 31_928;
    let rig = rig(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_s2_it")).await,
        a_port,
        b_port,
        &[],
    )
    .await;
    let end = ahead();
    let ask = |selector: &str, tail: &str| {
        let path = format!("/api/v1/{}", tail.replace("{q}", &encode(selector)));
        let got = http(
            rig.server_a.port,
            "GET",
            &path,
            &[("X-Scope-OrgID", "a")],
            b"",
        );
        assert_eq!(got.status, 200, "S2 {path}: {}", got.body);
        got.body
    };
    for (what, tail, points) in [
        (
            "range",
            format!(
                "query_range?query={{q}}&start={}&end={}&step=60",
                secs(end - HOUR),
                secs(end)
            ),
            true,
        ),
        // Ten minutes ahead of the last sample there is nothing to return.
        (
            "instant",
            format!("query?query={{q}}&time={}", secs(end)),
            false,
        ),
    ] {
        let matched = ask(r#"{__name__=~"rc_total",i="1"}"#, &tail);
        let plain = ask(r#"rc_total{i="1"}"#, &tail);
        assert_eq!(matched, plain, "S2 {what}");
        assert_eq!(
            matched.contains(r#""i":"1""#),
            points,
            "S2 {what}: {matched}"
        );
    }
}

/// **S3**: 11,000 intervals ending ahead answer, and 11,001 are refused,
/// the same on A and B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_the_point_limit_is_the_same_ahead() {
    skip_unless_live!();
    let base = base_bin();
    let a_port: u16 = 31_929;
    let b_port: u16 = 31_957;
    let rig = rig_against_base(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_s3_it")).await,
        a_port,
        b_port,
        &[],
        &base,
    )
    .await;
    let end = ahead();
    for (intervals, status) in [(11_000i64, 200u16), (11_001, 400)] {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=1",
            encode(r#"rc_total{i="1"}"#),
            secs(end - intervals * 1_000),
            secs(end)
        );
        let got = same_get(
            &rig.server_a,
            &rig.server_b,
            &path,
            &format!("S3 {intervals}"),
        );
        assert_eq!(got.status, status, "S3 {intervals}: {}", cut(&got.body));
        if status == 400 {
            assert!(got.body.contains("bad_data"), "S3: {}", got.body);
        }
    }
}

/// **S4**: discovery ending ahead, at the scan budget's limit, is
/// unchanged: `/series`, `/labels` and `/label/__name__/values` answer
/// alike on A and B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s4_discovery_ahead_is_unchanged() {
    skip_unless_live!();
    let base = base_bin();
    let a_port: u16 = 31_958;
    let b_port: u16 = 31_959;
    // `rc_total` has 20 residents per tenant.
    let rig = rig_against_base(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_s4_it")).await,
        a_port,
        b_port,
        &[("PULSUS_PROMQL_MAX_CACHE_SCAN", "19")],
        &base,
    )
    .await;
    let end = ahead();
    let start = now_ms() - 30 * MINUTE;
    let selector = encode(r#"{__name__=~"rc_.*",i="1"}"#);
    let window = format!("start={}&end={}", secs(start), secs(end));
    let series = same_get(
        &rig.server_a,
        &rig.server_b,
        &format!("/api/v1/series?match[]={selector}&{window}"),
        "S4 series",
    );
    assert_eq!(series.status, 200, "{}", series.body);
    assert!(
        series.body.contains(r#""__name__":"rc_total""#) && series.body.contains(r#""i":"1""#),
        "{}",
        series.body
    );
    let names = same_get(
        &rig.server_a,
        &rig.server_b,
        &format!("/api/v1/labels?match[]={selector}&{window}"),
        "S4 labels",
    );
    assert_eq!(names.status, 200, "{}", names.body);
    assert!(
        names.body.contains(r#""__name__""#) && names.body.contains(r#""i""#),
        "{}",
        names.body
    );
    let values = same_get(
        &rig.server_a,
        &rig.server_b,
        &format!("/api/v1/label/__name__/values?match[]={selector}&{window}"),
        "S4 values",
    );
    assert_eq!(values.status, 200, "{}", values.body);
    assert!(values.body.contains(r#""rc_total""#), "{}", values.body);
}

/// The series in a range answer's body, by their `i` label, each as its
/// `values` JSON.
fn series_by_i(body: &str) -> std::collections::BTreeMap<String, String> {
    let parsed: serde_json::Value = serde_json::from_str(body).expect("a JSON body");
    parsed["data"]["result"]
        .as_array()
        .expect("a matrix")
        .iter()
        .map(|series| {
            (
                series["metric"]["i"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
                series["values"].to_string(),
            )
        })
        .collect()
}

/// **S5 (issue #980 part 3, implementation addendum 1 r2)**: an on-time
/// series registered after the label cache's pass is missing from a
/// future-end answer the read cache keeps, and appears in full on the hit
/// after the next pass: the read cache keeps points only up to the pass
/// less its settle time, so the new series' points are all in the tail.
/// Passes come 15 min apart (`PULSUS_CACHE_TTL` 900 s), so the tolerance
/// is 45 min and a request ending 60 min ahead is a stale miss that part
/// 3 asks again at now. About 17 minutes; CI runs it in a lane of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s5_an_on_time_new_series_appears_after_the_next_pass() {
    skip_unless_live!();
    let base = base_bin();
    let a_port: u16 = 31_983;
    let b_port: u16 = 31_984;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_s5_it")).await;
    stop_levels(&db).await;
    let env = [("PULSUS_CACHE_TTL", "900s")];
    let server_b = Server::spawn_bin(&base, b_port, &db, "64MiB", &env);
    let series = |i: &str| labels("rc_new", &[("i", i.to_string())]);
    // The empty tenant, whose label cache each server builds as it starts.
    // 1: `i="0"` over the 10 minutes before A starts.
    let now0 = now_ms().div_euclid(STEP) * STEP;
    push_series(
        server_b.port,
        "",
        series("0"),
        (0..=40)
            .map(|k| (now0 - (40 - k) * STEP, k as f64))
            .collect(),
    );
    let server_a = Server::spawn(a_port, &db, "64MiB", &env);
    let passes = || server_a.metric("pulsus_label_cache_refreshes_total");
    // P0: A's pass, its `/metrics` time less the cache's age.
    let after_p0 = passes();
    assert!(after_p0 >= 1, "S5: A is ready after its first pass");
    let p0 =
        now_ms() - i64::try_from(server_a.metric("pulsus_label_cache_age_ms")).expect("an age");
    // 2: from P0 + 10 s, both series on time, every 15 s. `i="1"` starts
    // here: it registers after P0. Each sample is pushed at its time.
    let t1 = p0 + 10_000;
    let mut tick = 0i64;
    let mut push_due = |until: i64| {
        loop {
            let at = t1 + tick * STEP;
            if at > until {
                return;
            }
            let wait = at - now_ms();
            if wait > 0 {
                std::thread::sleep(Duration::from_millis(wait as u64));
            }
            push_series(
                server_a.port,
                "",
                series("0"),
                vec![(at, (41 + tick) as f64)],
            );
            push_series(server_a.port, "", series("1"), vec![(at, tick as f64)]);
            tick += 1;
        }
    };
    // 3: at P0 + 12 min, before the next pass, the future-end request R.
    push_due(p0 + 12 * MINUTE);
    assert_eq!(passes(), after_p0, "S5: no pass before P0 + 12 min");
    let now = now_ms();
    let end = (now + 60 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let range = Range::new(r#"rc_new{i=~"0|1"}"#, now - 30 * MINUTE, end, MINUTE).tenant("");
    let first = range.send(server_a.port);
    let first_b = range.send(server_b.port);
    assert_eq!(first.status, 200, "S5 first on A: {}", cut(&first.body));
    assert_eq!(first_b.status, 200, "S5 first on B: {}", cut(&first_b.body));
    assert_eq!(first.cache(), "miss", "S5 first");
    let on_a = series_by_i(&first.body);
    let on_b = series_by_i(&first_b.body);
    assert_eq!(
        on_a.keys().collect::<Vec<_>>(),
        ["0"],
        "S5 first: i=\"1\" is not yet on A's list"
    );
    assert_eq!(on_a.get("0"), on_b.get("0"), "S5 first: i=\"0\" as on B");
    // 4: the next pass, at about P0 + 15 min, pushing on time meanwhile.
    let deadline = p0 + 20 * MINUTE;
    while passes() == after_p0 {
        assert!(now_ms() < deadline, "S5: A's next pass by P0 + 20 min");
        push_due(now_ms() + 5_000);
    }
    // 5: R again; no push between A's and B's answers.
    let again = range.send(server_a.port);
    let again_b = range.send(server_b.port);
    assert_eq!(again.status, 200, "S5 again on A: {}", cut(&again.body));
    assert_eq!(again.cache(), "hit", "S5 again");
    assert!(
        series_by_i(&again.body).contains_key("1"),
        "S5 again: i=\"1\" is shown: {}",
        cut(&again.body)
    );
    assert!(
        again.body == again_b.body,
        "S5 again: A and B differ\nA: {}\nB: {}",
        cut(&again.body),
        cut(&again_b.body)
    );
    drop(server_a);
    drop(server_b);
}

// -- issue #989 step 0, C3: the PromQL compiler baseline, served -----------
//
// Each test seeds its own data: §3.1's `m_total` and `g` for tenants `''`
// and `t2`, 15 s over the 6 h before now. It records, per response, the
// status, the body's digest with every timestamp rebased to its step
// index, and the read cache's and the memory route's headers, the
// cache-through time as an offset from the request's end. The record is
// `crates/pulsus-read/tests/golden/promql_compiler/c3.tsv`;
// `regenerate_c3` (ignored) writes it.

const C3_GOLDEN: &str = include_str!("../../pulsus-read/tests/golden/promql_compiler/c3.tsv");

/// §3.1's `m_total{job="x",i}` (`t2` with one more, `g`) and `g{job="x",i}`
/// in both tenants, through `port`, 15 s over the 6 h before `now0`.
fn c3_load(port: u16, now0: i64) {
    let samples = 6 * HOUR / STEP;
    let at = |k: i64| now0 - 6 * HOUR + k * STEP;
    for (tenant_no, org) in ["", "t2"].into_iter().enumerate() {
        let pods: &[&str] = if tenant_no == 0 {
            &["a", "b", "c", "d", "e", "f"]
        } else {
            &["a", "b", "c", "d", "e", "f", "g"]
        };
        for (nth, pod) in pods.iter().enumerate() {
            let nth = nth as i64;
            let counter = |k: i64| {
                let sample = if k < 400 { k } else { k - 400 };
                (sample * (1 + tenant_no as i64 + nth)) as f64
            };
            push_series(
                port,
                org,
                labels(
                    "m_total",
                    &[("i", pod.to_string()), ("job", "x".to_string())],
                ),
                (1..=samples).map(|k| (at(k), counter(k))).collect(),
            );
            if nth < 4 {
                let mul = if tenant_no == 0 { 7 } else { 11 };
                push_series(
                    port,
                    org,
                    labels("g", &[("i", pod.to_string()), ("job", "x".to_string())]),
                    (1..=samples)
                        .map(|k| (at(k), ((mul * k + nth) % 50) as f64))
                        .collect(),
                );
            }
        }
    }
}

/// The 720 s level from the raw samples, as `write_level` writes the 60 s
/// one: values 1,000 above them, and one run row.
async fn c3_write_level_720(db: &str, from: i64, to: i64) {
    let ch = client(db).await;
    exec(
        &ch,
        &format!(
            "INSERT INTO {db}.metric_samples_720s (kind, org_id, fingerprint, t_end, t_last, last, \
             min, max, sum, count, inc, flags, built_at) \
             SELECT 0, org_id, fingerprint, (intDiv(unix_milli - 1, 720000) + 1) * 720000 AS te, \
             max(unix_milli), argMax(value, unix_milli) + 1000, min(value) + 1000, \
             max(value) + 1000, sum(value) + 1000, toUInt32(count()), \
             max(value) - min(value) + 1000, 0, {to} \
             FROM {db}.metric_samples WHERE unix_milli > {from} AND unix_milli <= {to} \
             GROUP BY org_id, fingerprint, te"
        ),
    )
    .await;
    exec(
        &ch,
        &format!(
            "INSERT INTO {db}.metric_samples_720s (kind, org_id, fingerprint, t_last, t_end) \
             VALUES (1, '', 0, {from}, {to})"
        ),
    )
    .await;
}

/// A range body with every `[t, v]` pair's `t` as its step index, and its
/// sha256.
fn c3_digest(body: &str, range: &Range<'_>) -> String {
    let mut parsed: serde_json::Value = match serde_json::from_str(body) {
        Ok(v) => v,
        Err(_) => return format!("not JSON: {body}"),
    };
    if let Some(result) = parsed["data"]["result"].as_array_mut() {
        for series in result {
            if let Some(values) = series["values"].as_array_mut() {
                for pair in values {
                    if let Some(t) = pair[0].as_f64() {
                        let ms = (t * 1000.0).round() as i64;
                        pair[0] = serde_json::json!((ms - range.start) / range.step);
                    }
                }
            }
        }
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(parsed.to_string().as_bytes());
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

/// One served response's record.
fn c3_line(test: &str, what: &str, resp: &Resp, range: &Range<'_>) -> String {
    let through = resp
        .header("x-pulsus-read-cache-through")
        .map(|v| match v.parse::<i64>() {
            Ok(ms) => format!("E{:+}", ms - range.end),
            Err(_) => v.to_string(),
        })
        .unwrap_or_else(|| "-".to_string());
    format!(
        "{test}\t{what}\t{}\t{}\tcache={}\tthrough={through}\trecent={}",
        resp.status,
        c3_digest(&resp.body, range),
        resp.header("x-pulsus-read-cache").unwrap_or("-"),
        resp.header("x-pulsus-recent").unwrap_or("-")
    )
}

/// A response must hold a series before it is recorded.
fn c3_nonempty(resp: &Resp, what: &str) {
    assert_eq!(resp.status, 200, "{what}: {}", cut(&resp.body));
    let parsed: serde_json::Value = serde_json::from_str(&resp.body).expect("JSON");
    assert!(
        parsed["data"]["result"]
            .as_array()
            .is_some_and(|r| !r.is_empty()),
        "{what}: no series: {}",
        cut(&resp.body)
    );
}

/// The lines of `test` in `C3_GOLDEN`.
fn c3_expected(test: &str) -> Vec<&'static str> {
    C3_GOLDEN
        .lines()
        .filter(|l| l.split('\t').next() == Some(test))
        .collect()
}

fn c3_check(test: &str, got: &[String]) {
    let want = c3_expected(test);
    assert_eq!(got, want.as_slice(), "{test}: c3.tsv");
}

/// A fresh database with C3's data, the levels stopped; returns it and
/// `now0`.
async fn c3_db(db: live_db::ScopedDb, loader_port: u16) -> (live_db::ScopedDb, i64) {
    stop_levels(&db).await;
    // On the 720 s grid, so the samples sit at the same offsets of every
    // request's steps and every level's buckets in every run.
    let now0 = now_ms().div_euclid(720_000) * 720_000;
    {
        let loader = Server::spawn(loader_port, &db, "0", &[]);
        c3_load(loader.port, now0);
    }
    (db, now0)
}

/// Case 2 in `''` then `t2`, then each one step later.
async fn c3_case2() -> Vec<String> {
    let a_port: u16 = 31_985;
    let loader_port: u16 = 31_986;
    let (db, now0) = c3_db(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_c3_case2_it")).await,
        loader_port,
    )
    .await;
    let server_a = Server::spawn(a_port, &db, "64MiB", &[]);
    Server::settle_poll();
    let end = (now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let mut out = Vec::new();
    for (request_no, shift) in [(1, 0), (2, MINUTE)] {
        for org in ["", "t2"] {
            let range = Range::new(r#"m_total{job="x"}"#, end - 2 * HOUR, end, MINUTE)
                .shifted(shift)
                .tenant(org);
            let resp = range.send(server_a.port);
            c3_nonempty(&resp, "case 2");
            out.push(c3_line(
                "c3_case2_both_tenants",
                &format!("request {request_no} '{org}'"),
                &resp,
                &range,
            ));
        }
    }
    out
}

/// Case 8 in `t2`, then one step later: the second answer is a hit whose
/// tail is under the cap while the whole request, re-read by B with the
/// cache off, is over it.
async fn c3_case8() -> Vec<String> {
    let a_port: u16 = 31_987;
    let b_port: u16 = 31_988;
    let loader_port: u16 = 31_989;
    let (db, now0) = c3_db(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_c3_case8_it")).await,
        loader_port,
    )
    .await;
    let end = (now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let query = r#"sum by (i) (rate(m_total{job="x"}[5m]))"#;
    let range = Range::new(query, end - 2 * HOUR, end, MINUTE).tenant("t2");
    // The whole request's charge, measured in process: the cap.
    let charge = {
        let ch = client(db.name()).await;
        let cache = std::sync::Arc::new(pulsus_read::LabelCache::new(
            client(db.name()).await,
            pulsus_read::LabelCacheConfig {
                landing_table: "metric_landing".to_string(),
                feed_overlap_ms: 300_000,
                read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
                db: db.name().to_string(),
                series_table: "metric_series".to_string(),
                labels_table: "metric_labels".to_string(),
                window_ms: 24 * HOUR,
                cache_max_series: 50_000,
                ttl: Duration::from_secs(60),
                staleness_multiplier: 3,
            },
        ));
        let t2 = pulsus_model::Tenant::from_header(
            Some(&reqwest::header::HeaderValue::from_static("t2")),
            false,
        )
        .expect("t2");
        cache.refresh_tenant(&t2).await.expect("refresh");
        let engine = pulsus_read::MetricsEngine::new(ch, cache, c3_engine_config(db.name()));
        let params = pulsus_read::MetricQueryParams {
            start_ms: range.start,
            end_ms: range.end,
            step_ms: range.step,
            peer_view: None,
        };
        let (_, _, facts) = engine
            .query_with_facts(&t2, &pulsus_promql::parse(query).expect("parses"), &params)
            .await
            .expect("case 8 answers");
        facts.charged_samples
    };
    let cap = charge.to_string();
    let env = [("PULSUS_PROMQL_MAX_SAMPLES", cap.as_str())];
    let server_b = Server::spawn(b_port, &db, "0", &env);
    let server_a = Server::spawn(a_port, &db, "64MiB", &env);
    Server::settle_poll();
    let mut out = Vec::new();
    let first = range.send(server_a.port);
    c3_nonempty(&first, "case 8 first");
    out.push(c3_line("c3_case8_tail_under_cap", "first", &first, &range));
    // More `m_total` series, before the kept boundary only: they end 40
    // minutes before it, so the whole re-read is over the cap, and the hit's
    // tail does not see them.
    for i in 0..20 {
        push_series(
            server_b.port,
            "t2",
            labels(
                "m_total",
                &[("i", format!("z{i}")), ("job", "x".to_string())],
            ),
            (0..200)
                .map(|k| (end - 90 * MINUTE + k * STEP, k as f64))
                .collect(),
        );
    }
    Server::settle_poll();
    let later = range.shifted(MINUTE);
    let hit = later.send(server_a.port);
    let whole = later.send(server_b.port);
    assert_eq!(
        whole.status,
        422,
        "case 8: B's whole re-read: {}",
        cut(&whole.body)
    );
    out.push(c3_line("c3_case8_tail_under_cap", "hit", &hit, &later));
    out.push(c3_line("c3_case8_tail_under_cap", "whole", &whole, &later));
    out
}

/// The served engine's configuration, for measuring a charge in process.
fn c3_engine_config(db: &str) -> pulsus_read::MetricsConfig {
    pulsus_read::MetricsConfig {
        max_replica_delay_secs: 5,
        skip_unavailable_shards: false,
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        db: db.to_string(),
        samples_table: "metric_samples".to_string(),
        hist_samples_table: "metric_hist_samples".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        label_index_table: "metric_label_index".to_string(),
        label_values_table: "metric_label_values".to_string(),
        exemplars_table: "metric_exemplars".to_string(),
        metadata_table: "metric_metadata".to_string(),
        experimental_functions: false,
        max_metric_fanout: 1_000,
        max_cache_scan: 200_000,
        cache_max_series: 50_000,
        max_info_series: 100_000,
        max_samples: 50_000_000,
        distributed: false,
    }
}

/// Case 12 in `''`, twice, over the 60 s and 720 s levels.
async fn c3_case12() -> Vec<String> {
    let a_port: u16 = 31_997;
    let loader_port: u16 = 31_998;
    let (db, now0) = c3_db(
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_c3_case12_it")).await,
        loader_port,
    )
    .await;
    let from = (now0 - 6 * HOUR).div_euclid(720_000) * 720_000;
    let to = (now0 - 10 * MINUTE).div_euclid(720_000) * 720_000;
    write_level(db.name(), from, to).await;
    c3_write_level_720(db.name(), from, to).await;
    let server_a = Server::spawn(a_port, &db, "64MiB", &[]);
    Server::settle_poll();
    let end = to;
    let range = Range::new(
        r#"sum by (i) (rate(m_total{job="x"}[12m]))"#,
        end - 48 * HOUR,
        end,
        12 * MINUTE,
    )
    .tenant("");
    let mut out = Vec::new();
    for request_no in 1..=2 {
        let resp = range.send(server_a.port);
        c3_nonempty(&resp, "case 12");
        out.push(c3_line(
            "c3_case12_level",
            &format!("request {request_no}"),
            &resp,
            &range,
        ));
    }
    out
}

/// Cases 21, 22 and 22b served: status, `errorType` and `error`.
async fn c3_refusals() -> Vec<String> {
    let a_port: u16 = 31_028;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_read_cache_c3_refusals_it")).await;
    stop_levels(&db).await;
    let now0 = now_ms().div_euclid(720_000) * 720_000;
    let server_a = Server::spawn(
        a_port,
        &db,
        "64MiB",
        &[("PULSUS_PROMQL_MAX_METRIC_FANOUT", "1")],
    );
    c3_load(server_a.port, now0);
    Server::settle_poll();
    let end = (now0 - 30 * MINUTE).div_euclid(MINUTE) * MINUTE;
    let mut out = Vec::new();
    for (case, query, instant) in [
        ("21", r#"{__name__=~"m_total|g",job="x"}"#, false),
        ("22", r#"{__name__=~"[a--b]"}"#, true),
        ("22b", r#"{__name__="m_total",__name__=~"[a--b]"}"#, true),
    ] {
        let path = if instant {
            format!("/api/v1/query?query={}&time={}", encode(query), secs(end))
        } else {
            format!(
                "/api/v1/query_range?query={}&start={}&end={}&step=60",
                encode(query),
                secs(end - 2 * HOUR),
                secs(end)
            )
        };
        let resp = http(server_a.port, "GET", &path, &[], b"");
        let parsed: serde_json::Value = serde_json::from_str(&resp.body).unwrap_or_default();
        out.push(format!(
            "c3_refusals\tcase {case}\t{}\t{}\t{}",
            resp.status, parsed["errorType"], parsed["error"]
        ));
    }
    out
}

/// **C3**: case 2's served bodies and headers in both tenants are main's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_case2_both_tenants() {
    skip_unless_live!();
    c3_check("c3_case2_both_tenants", &c3_case2().await);
}

/// **C3**: case 8's hit answers from its kept points and a tail under the
/// cap, where the whole re-read is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_case8_tail_under_cap() {
    skip_unless_live!();
    c3_check("c3_case8_tail_under_cap", &c3_case8().await);
}

/// **C3**: case 12 at a level, a miss then a hit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_case12_level() {
    skip_unless_live!();
    c3_check("c3_case12_level", &c3_case12().await);
}

/// **C3**: cases 21, 22 and 22b served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn c3_refusals_are_main_s() {
    skip_unless_live!();
    c3_check("c3_refusals", &c3_refusals().await);
}

/// Writes `c3.tsv` from this tree's code.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "regenerates the expected file"]
async fn regenerate_c3() {
    assert!(should_run(), "set PULSUS_TEST_CLICKHOUSE=1");
    let mut out = Vec::new();
    out.extend(c3_case2().await);
    out.extend(c3_case8().await);
    out.extend(c3_case12().await);
    out.extend(c3_refusals().await);
    std::fs::write(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../pulsus-read/tests/golden/promql_compiler/c3.tsv"
        ),
        out.join("\n") + "\n",
    )
    .expect("write c3.tsv");
}
