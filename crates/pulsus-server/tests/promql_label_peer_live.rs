//! Issue #946: the label cache shared between servers, through the binary.
//! Three `pulsusdb` processes in mode `all` over one database, **A**, **B**
//! and **C** (members `a`, `b` and `c`), each with a three-entry
//! `PULSUS_PEERS` and `PULSUS_CACHE_TTL=2s`; and **Z** without
//! `PULSUS_PEERS`, which reads ClickHouse for its own label cache. A, whose
//! name sorts first, is the source of B and C while it runs; they copy its
//! label cache and send no label cache statement.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test promql_label_peer_live
//! ```

#[path = "support/live_db.rs"]
mod live_db;

use std::collections::BTreeMap;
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
    /// [`Server::launch`], then [`Server::wait_ready`].
    fn spawn(port: u16, db: &live_db::ScopedDb, env: &[(String, String)]) -> Self {
        let server = Self::launch(port, db, env);
        Self::wait_ready(&[&server]);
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
            .env("PULSUS_CACHE_TTL", "2s")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
        for (k, v) in env {
            cmd.env(k, v);
        }
        let child = cmd.spawn().expect("spawn pulsusdb");
        Server { child, port }
    }

    /// Waits until every one of `servers` answers `/ready` 200 (60 s).
    fn wait_ready(servers: &[&Server]) {
        Self::wait_ready_within(servers, Duration::from_secs(60));
    }

    /// [`Server::wait_ready`] with its own bound.
    fn wait_ready_within(servers: &[&Server], within: Duration) {
        let deadline = Instant::now() + within;
        loop {
            let waiting: Vec<u16> = servers
                .iter()
                .filter(|s| {
                    try_http(s.port, "GET", "/ready", &[], b"").map(|r| r.status) != Some(200)
                })
                .map(|s| s.port)
                .collect();
            if waiting.is_empty() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "ports {waiting:?}: /ready never reached 200"
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// A counter of `/metrics` whose labels include every pair of `labels`;
    /// `0` when absent.
    fn metric(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let body = http(self.port, "GET", "/metrics", &[], b"").body;
        body.lines()
            .filter_map(|l| l.rsplit_once(' '))
            .find(|(series, _)| {
                let (n, rest) = series.split_once('{').unwrap_or((series, ""));
                n == name
                    && labels
                        .iter()
                        .all(|(k, v)| rest.contains(&format!("{k}=\"{v}\"")))
            })
            .and_then(|(_, v)| v.parse::<f64>().ok())
            .map_or(0, |v| v as u64)
    }

    fn refreshes(&self) -> u64 {
        self.metric("pulsus_label_cache_refreshes_total", &[])
    }

    fn copies(&self, kind: &str) -> u64 {
        self.metric("pulsus_label_cache_copies_total", &[("kind", kind)])
    }

    /// `/api/v1/status/tsdb?limit=10`, from the label cache: every metric
    /// name it lists, with its series count.
    fn tsdb(&self) -> BTreeMap<String, u64> {
        let r = http(self.port, "GET", "/api/v1/status/tsdb?limit=10", &[], b"");
        assert_eq!(r.status, 200, "status/tsdb: {}", r.body);
        let v: serde_json::Value = serde_json::from_str(&r.body).expect("a JSON body");
        v["data"]["seriesCountByMetricName"]
            .as_array()
            .expect("seriesCountByMetricName")
            .iter()
            .map(|e| {
                (
                    e["name"].as_str().expect("a name").to_string(),
                    e["value"].as_u64().expect("a count"),
                )
            })
            .collect()
    }

    /// The instant query `q` at `t`.
    fn query(&self, q: &str, t: i64) -> Resp {
        let path = format!("/api/v1/query?query={}&time={}", encode(q), secs(t));
        http(self.port, "GET", &path, &[], b"")
    }

    /// The range query `q` over the 10 minutes to `t`, at 15 s steps.
    fn query_range(&self, q: &str, t: i64) -> Resp {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=15",
            encode(q),
            secs(t - 600_000),
            secs(t)
        );
        http(self.port, "GET", &path, &[], b"")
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

fn push(port: u16, body: &[u8]) {
    let r = http(
        port,
        "POST",
        "/api/v1/write",
        &[("Content-Type", "application/x-protobuf")],
        body,
    );
    assert!(r.status / 100 == 2, "push: {} {}", r.status, r.body);
}

/// `n` series of `metric`: series `i` carries `idx="<i>"`, and its samples
/// at `t - 10 s` and `t - 5 s` both have the value `i`.
fn fixture(metric: &str, n: usize, t: i64) -> Vec<FloatSeries> {
    (0..n)
        .map(|i| {
            (
                vec![
                    ("__name__".to_string(), metric.to_string()),
                    ("idx".to_string(), i.to_string()),
                ],
                vec![(t - 10_000, i as f64), (t - 5_000, i as f64)],
            )
        })
        .collect()
}

// -- the rig --------------------------------------------------------------

const NAMES: [&str; 3] = ["a", "b", "c"];

struct Rig {
    servers: [Option<Server>; 3],
    z: Server,
    api: [u16; 3],
    peer: [u16; 3],
    db: live_db::ScopedDb,
    /// Per server, the order of its list, as indexes into [`NAMES`].
    orders: [[usize; 3]; 3],
    /// Every server's environment beyond the rig's own.
    extra: Vec<(String, String)>,
}

impl Rig {
    /// A, B, C and Z over `db`, on `base`.. `base + 6`, every server's list
    /// `a,b,c`. Each test's block is below 32,768, where Linux's ephemeral
    /// ports start, so no outgoing connection holds one.
    fn start(db: live_db::ScopedDb, base: u16) -> Rig {
        Self::start_ordered(db, base, [[0, 1, 2]; 3])
    }

    /// [`Rig::start`] with server `i`'s list in the order `orders[i]`. Every
    /// server is launched before any is waited for: a member is ready only
    /// once the others list it.
    fn start_ordered(db: live_db::ScopedDb, base: u16, orders: [[usize; 3]; 3]) -> Rig {
        Self::start_with(db, base, orders, Vec::new(), Duration::from_secs(60))
    }

    /// [`Rig::start_ordered`] with `extra` in every server's environment,
    /// Z's included, waiting up to `within` for every server to be ready.
    fn start_with(
        db: live_db::ScopedDb,
        base: u16,
        orders: [[usize; 3]; 3],
        extra: Vec<(String, String)>,
        within: Duration,
    ) -> Rig {
        let api = [base, base + 1, base + 2];
        let peer = [base + 3, base + 4, base + 5];
        let abc: [Server; 3] = std::array::from_fn(|i| {
            let mut env = Self::env(&peer, i, &orders[i]);
            env.extend(extra.iter().cloned());
            Server::launch(api[i], &db, &env)
        });
        let z = Server::launch(base + 6, &db, &extra);
        Server::wait_ready_within(&[&abc[0], &abc[1], &abc[2], &z], within);
        Rig {
            servers: abc.map(Some),
            z,
            api,
            peer,
            db,
            orders,
            extra,
        }
    }

    /// Server `i`'s environment: the three-entry list in `order`, and its
    /// own name.
    fn env(peer: &[u16; 3], i: usize, order: &[usize; 3]) -> Vec<(String, String)> {
        let list = order
            .iter()
            .map(|&j| format!("{}=127.0.0.1:{}", NAMES[j], peer[j]))
            .collect::<Vec<_>>()
            .join(",");
        vec![
            ("PULSUS_PEERS".to_string(), list),
            ("PULSUS_PEER_SELF".to_string(), NAMES[i].to_string()),
        ]
    }

    fn server(&self, i: usize) -> &Server {
        self.servers[i].as_ref().expect("the server runs")
    }

    /// Stops server `i` and starts it again on its ports; returns once it
    /// answers `/ready`.
    fn restart(&mut self, i: usize) {
        self.servers[i] = None;
        let mut env = Self::env(&self.peer, i, &self.orders[i]);
        env.extend(self.extra.iter().cloned());
        self.servers[i] = Some(Server::spawn(self.api[i], &self.db, &env));
    }

    /// Every running server, Z last.
    fn running(&self) -> Vec<&Server> {
        self.servers.iter().flatten().chain([&self.z]).collect()
    }

    /// The fixture: 300 series, `m1`, `m2` and `m3`, 100 each, pushed
    /// through B and C alternately. Returns the time the queries ask at.
    fn load(&self) -> i64 {
        let t = now_ms();
        for (k, metric) in ["m1", "m2", "m3"].iter().enumerate() {
            let series = fixture(metric, 100, t);
            for w in 0..2 {
                let part: Vec<FloatSeries> = series
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| (i + k) % 2 == w)
                    .map(|(_, s)| s.clone())
                    .collect();
                push(self.server(1 + w).port, &remote_write(&part));
            }
        }
        t
    }
}

/// `pairs(s, m)`: the instant query `metric` at `t` on `s` returns exactly
/// the series `idx` = 0..`n`, each with the value of its `idx`.
fn pairs(s: &Server, metric: &str, n: usize, t: i64) -> Result<(), String> {
    let r = s.query(metric, t);
    if r.status != 200 {
        return Err(format!("{metric} on {}: {} {}", s.port, r.status, r.body));
    }
    let v: serde_json::Value = serde_json::from_str(&r.body).expect("a JSON body");
    let mut seen = Vec::new();
    for e in v["data"]["result"].as_array().expect("a result") {
        let idx: usize = e["metric"]["idx"]
            .as_str()
            .and_then(|i| i.parse().ok())
            .ok_or_else(|| format!("no idx: {e}"))?;
        let value: f64 = e["value"][1]
            .as_str()
            .and_then(|x| x.parse().ok())
            .ok_or_else(|| format!("no value: {e}"))?;
        if value != idx as f64 {
            return Err(format!("{metric} idx {idx} on {}: value {value}", s.port));
        }
        seen.push(idx);
    }
    seen.sort_unstable();
    if seen != (0..n).collect::<Vec<_>>() {
        return Err(format!("{metric} on {}: idx {seen:?}", s.port));
    }
    Ok(())
}

/// Waits up to `within` for `check`; returns its last error otherwise.
fn within(what: &str, within: Duration, check: impl Fn() -> Result<(), String>) {
    let deadline = Instant::now() + within;
    loop {
        match check() {
            Ok(()) => return,
            Err(e) => assert!(Instant::now() < deadline, "{what}: {e}"),
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Every server of `servers` lists each `(metric, n)` of `want` in its
/// label cache, and all list the same.
fn listed(servers: &[&Server], want: &[(&str, u64)]) -> Result<(), String> {
    let lists: Vec<BTreeMap<String, u64>> = servers.iter().map(|s| s.tsdb()).collect();
    for (s, list) in servers.iter().zip(&lists) {
        for (metric, n) in want {
            if list.get(*metric) != Some(n) {
                return Err(format!("{} lists {list:?}, not {metric} at {n}", s.port));
            }
        }
    }
    if lists.windows(2).any(|w| w[0] != w[1]) {
        return Err(format!("the servers differ: {lists:?}"));
    }
    Ok(())
}

// -- the database ---------------------------------------------------------

async fn client(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect")
}

async fn exec(c: &ChClient, sql: &str) {
    c.execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `label_stmts(t1, t2)`: the label cache's builds and feeds on `db` that
/// started in `[t1, t2)`, unix seconds.
async fn label_stmts(db: &str, t1: i64, t2: i64) -> (u64, u64) {
    let c = client(db).await;
    exec(&c, "SYSTEM FLUSH LOGS").await;
    let settings = QuerySettings::new().set("log_comment", "t946-log");
    let row = c
        .query_strings(
            &format!(
                "SELECT concat(toString(countIf(query LIKE 'SELECT fingerprint, metric_name, last_seen%')), \
                 ' ', toString(countIf(query LIKE 'SELECT fingerprint, metric_name, unix_milli%'))) AS s \
                 FROM system.query_log \
                 WHERE type = 'QueryFinish' AND is_initial_query \
                 AND log_comment = 'background:label-cache-sweep' \
                 AND current_database = '{db}' \
                 AND query_start_time >= toDateTime({t1}) AND query_start_time < toDateTime({t2})"
            ),
            &settings,
        )
        .await
        .expect("query_log");
    let (builds, feeds) = row[0].split_once(' ').expect("two counts");
    (
        builds.parse().expect("builds"),
        feeds.parse().expect("feeds"),
    )
}

/// The statements one request sent, by its `X-Pulsus-Query-Id`: each
/// `(query_id, query_start_time_microseconds)` by its end in any terminal
/// state. A statement started with no end fails the count.
async fn statements_of(db: &str, id: &str) -> Vec<String> {
    let c = client(db).await;
    exec(&c, "SYSTEM FLUSH LOGS").await;
    let settings = QuerySettings::new().set("log_comment", "t946-log");
    let open = c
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
    c.query_strings(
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

fn query_id(r: &Resp) -> String {
    r.header("x-pulsus-query-id")
        .expect("an X-Pulsus-Query-Id")
        .to_string()
}

const FIXTURE: [(&str, u64); 3] = [("m1", 100), ("m2", 100), ("m3", 100)];

/// The rig with the fixture loaded and listed by every server.
fn loaded(db: live_db::ScopedDb, base: u16) -> (Rig, i64) {
    let r = Rig::start(db, base);
    let t = r.load();
    within("the fixture listed", Duration::from_secs(10), || {
        listed(&r.running(), &FIXTURE)
    });
    (r, t)
}

/// **L1**: B and C send no label cache statement and list what A lists,
/// whatever order each server's list is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn followers_send_no_label_statement_and_list_what_the_source_lists() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_label_peer_l1_it")).await;
    let copies = |r: &Rig, i: usize| r.server(i).copies("full") + r.server(i).copies("delta");
    // Each server's list in another order: A `a,b,c`, B `c,a,b`, C
    // `b,c,a`. Only the names decide the source.
    let r = Rig::start_ordered(db, 32_100, [[0, 1, 2], [2, 0, 1], [1, 2, 0]]);
    let copied = [copies(&r, 1), copies(&r, 2)];
    let t = r.load();
    within("the fixture listed", Duration::from_secs(10), || {
        listed(&r.running(), &FIXTURE)
    });
    for s in r.running() {
        for (metric, n) in FIXTURE {
            pairs(s, metric, n as usize, t).unwrap_or_else(|e| panic!("{e}"));
        }
    }

    let (a0, z0) = (r.server(0).refreshes(), r.z.refreshes());
    let t1 = now_ms().div_euclid(1000) + 1;
    std::thread::sleep(Duration::from_millis((t1 * 1000 - now_ms()).max(0) as u64));
    std::thread::sleep(Duration::from_secs(20));
    let t2 = now_ms().div_euclid(1000);
    let (da, dz) = (r.server(0).refreshes() - a0, r.z.refreshes() - z0);
    let (builds, feeds) = label_stmts(r.db.name(), t1, t2).await;
    assert!(da > 0 && dz > 0, "A and Z passed: {da}, {dz}");
    assert!(
        builds + feeds <= da + dz + 2,
        "label statements {builds} + {feeds} over 20 s; A passed {da} times, Z {dz}"
    );
    assert!(copies(&r, 1) > copied[0], "B copied");
    assert!(copies(&r, 2) > copied[1], "C copied");
}

/// **L2**: with A stopped, B reads ClickHouse itself and C copies B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_reads_clickhouse_when_its_source_is_gone() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_label_peer_l2_it")).await;
    let (mut r, _) = loaded(db, 32_110);
    let full = r.server(2).copies("full");
    r.servers[0] = None;
    let t = now_ms();
    push(r.server(2).port, &remote_write(&fixture("m4", 30, t)));
    within(
        "m4 on B and C, and C's copy of B",
        Duration::from_secs(15),
        || {
            pairs(r.server(1), "m4", 30, t)?;
            pairs(r.server(2), "m4", 30, t)?;
            listed(&[r.server(1), r.server(2), &r.z], &[("m4", 30)])?;
            match r.server(2).copies("full") - full {
                1 => Ok(()),
                n => Err(format!("C copied all of B's cache {n} times")),
            }
        },
    );
}

/// **L3**: a rolling restart builds the label cache once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rolling_restart_builds_once() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_label_peer_l3_it")).await;
    let (mut r, _) = loaded(db, 32_120);
    let from = now_ms().div_euclid(1000);
    r.restart(0);
    let t = now_ms();
    push(r.server(0).port, &remote_write(&fixture("m5", 30, t)));
    r.restart(1);
    r.restart(2);
    let to = now_ms().div_euclid(1000) + 1;
    within("m5 everywhere", Duration::from_secs(10), || {
        for s in r.running() {
            pairs(s, "m5", 30, t)?;
        }
        listed(&r.running(), &[("m5", 30)])
    });
    let (builds, _) = label_stmts(r.db.name(), from, to).await;
    assert_eq!(builds, 1, "builds over the roll");
}

/// **L4**: a request sends as many statements on a follower as on its
/// source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_sends_what_its_source_sends_per_query() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_label_peer_l4_it")).await;
    let (r, _) = loaded(db, 32_130);
    let t = now_ms();
    let q = "sum by (job) (rate(m1[1m]))";
    for range in [false, true] {
        let mut sent = Vec::new();
        for i in [0, 1] {
            let s = r.server(i);
            let resp = if range {
                s.query_range(q, t)
            } else {
                s.query(q, t)
            };
            assert_eq!(resp.status, 200, "{}", resp.body);
            sent.push(statements_of(r.db.name(), &query_id(&resp)).await);
        }
        assert_eq!(
            sent[1].len(),
            sent[0].len(),
            "range {range}: B sent {:?}, A sent {:?}",
            sent[1],
            sent[0]
        );
    }
}

/// **L5 (issue #946, addendum 5).** At the default TTL, D joins listing
/// only A, ten seconds after A's pass: it is ready within 15 s of its
/// launch, sends no build, and lists what A lists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_joining_at_the_default_ttl_is_ready_within_15_s() {
    skip_unless_live!();
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_label_peer_l5_it")).await;
    let base = 32_160;
    let ttl = vec![("PULSUS_CACHE_TTL".to_string(), "60s".to_string())];
    // Two TTLs and a minute: on the old start-up a follower waited for a
    // pass its source started after it.
    let r = Rig::start_with(
        db,
        base,
        [[0, 1, 2]; 3],
        ttl.clone(),
        Duration::from_secs(180),
    );
    let before = r.server(0).refreshes();
    r.load();
    // A's next pass lists the fixture.
    within("A's pass", Duration::from_secs(75), || {
        if r.server(0).refreshes() > before {
            listed(&[r.server(0)], &FIXTURE)
        } else {
            Err("no pass yet".to_string())
        }
    });
    std::thread::sleep(Duration::from_secs(10));

    let (d_api, d_peer) = (base + 7, base + 8);
    let mut env = vec![
        (
            "PULSUS_PEERS".to_string(),
            format!("a=127.0.0.1:{},d=127.0.0.1:{d_peer}", r.peer[0]),
        ),
        ("PULSUS_PEER_SELF".to_string(), "d".to_string()),
    ];
    env.extend(ttl);
    let from = now_ms().div_euclid(1000);
    let launched = Instant::now();
    let d = Server::launch(d_api, &r.db, &env);
    // Each probe's time is taken when it returns: a 200 that comes after
    // 15 s fails as a 503 would.
    let took = loop {
        let ready = try_http(d_api, "GET", "/ready", &[], b"").map(|x| x.status) == Some(200);
        let at = launched.elapsed();
        if ready {
            assert!(
                at <= Duration::from_secs(15),
                "D's first 200 came {at:?} after its launch"
            );
            break at;
        }
        assert!(
            at <= Duration::from_secs(15),
            "D not ready 15 s after its launch"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let to = now_ms().div_euclid(1000) + 1;
    let (builds, _) = label_stmts(r.db.name(), from, to).await;
    assert_eq!(builds, 0, "builds over D's join ({took:?})");
    assert_eq!(d.tsdb(), r.server(0).tsdb(), "D lists what A lists");
    assert_eq!(
        d.tsdb(),
        FIXTURE.iter().map(|(m, n)| (m.to_string(), *n)).collect()
    );
}
