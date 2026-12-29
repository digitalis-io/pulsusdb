//! Issue #914 part 1: `X-Pulsus-Explain: only` on `/api/v1/query` and
//! `/api/v1/query_range`, live. One `pulsusdb` process in mode `all` over
//! one database. Each explain-only request is checked against the same
//! request sent without the header (its "plain run"): the statements it
//! lists are the ones the plain run sent, read from `system.query_log` by
//! the plain run's `X-Pulsus-Query-Id` (check S), and no statement carries
//! the explain-only request's own id (L7).
//!
//! The database states one day of retention before the server starts, so
//! range requests bypass the read cache (`read_cache_live.rs` covers the
//! cache); the tables keep their rows, so the samples two days back stay.
//!
//! Fixture: `m914`, one sample every 15 s over the last 10 minutes and over
//! the 10 minutes ending 48 h ago, for tenants `ta914` (`i` 1, 2 under
//! `job="api"`, 3 and 5 under `job="web"`) and `tb914` (`i` 4 under
//! `job="api"`, 6 under `job="web"`).
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test promql_explain_only_live
//! ```

#[path = "support/explain_only.rs"]
mod explain_only;
#[path = "support/live_db.rs"]
mod live_db;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use explain_only::{check_s, explain_of, listed, plain_statements, rows_of, settled, undetermined};
use serde_json::Value;

const MINUTE: i64 = 60_000;
const HOUR: i64 = 3_600_000;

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
    fn id(&self) -> String {
        self.header("x-pulsus-query-id")
            .expect("an X-Pulsus-Query-Id")
            .to_string()
    }
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|e| panic!("{e}: {}", self.body))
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

// -- the server -----------------------------------------------------------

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
    fn spawn(port: u16, db: &live_db::ScopedDb) -> Self {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
        cmd.env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .env("PULSUS_MODE", "all")
            .env("PULSUS_CACHE_TTL", "2s")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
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
            std::thread::sleep(Duration::from_millis(100));
        }
        server
    }

    /// An instant query as `tenant`, with `headers`.
    fn query(&self, tenant: &str, promql: &str, time: i64, headers: &[(&str, &str)]) -> Resp {
        let path = format!("/api/v1/query?query={}&time={}", encode(promql), secs(time));
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", &path, &all, b"")
    }

    /// A range query as `tenant`, with `headers`.
    fn query_range(
        &self,
        tenant: &str,
        promql: &str,
        (start, end, step_s): (i64, i64, u32),
        headers: &[(&str, &str)],
    ) -> Resp {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step={step_s}",
            encode(promql),
            secs(start),
            secs(end)
        );
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", &path, &all, b"")
    }
}

impl Server {
    /// `GET path` as `tenant`, with `headers`.
    fn get(&self, tenant: &str, path: &str, headers: &[(&str, &str)]) -> Resp {
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", path, &all, b"")
    }

    /// `POST path` as `tenant` with the form `fields`, with `headers`.
    fn post_form(
        &self,
        tenant: &str,
        path: &str,
        fields: &[(&str, &str)],
        headers: &[(&str, &str)],
    ) -> Resp {
        let body: Vec<String> = fields
            .iter()
            .map(|(k, v)| format!("{}={}", encode(k), encode(v)))
            .collect();
        let mut all = vec![
            ("X-Scope-OrgID", tenant),
            ("Content-Type", "application/x-www-form-urlencoded"),
        ];
        all.extend_from_slice(headers);
        http(self.port, "POST", path, &all, body.join("&").as_bytes())
    }
}

/// `start` and `end` of `(start_ms, end_ms)`, as query parameters.
fn window_query((start, end): (i64, i64)) -> String {
    format!("start={}&end={}", secs(start), secs(end))
}

/// The UTC day of `ms`, `YYYY-MM-DD`, and its hour.
fn utc_day_hour(ms: i64) -> (String, u32) {
    use chrono::Timelike;
    let day = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms).expect("a time");
    (day.format("%Y-%m-%d").to_string(), day.hour())
}

/// The sum of `2^h` for `h` in `from..=to`.
fn hour_bits(from: u32, to: u32) -> u64 {
    (from..=to).map(|h| 1u64 << h).sum()
}

/// The note of the stage whose `sql` is `sql`.
fn stage_note(explain: &Value, sql: &str) -> Value {
    explain["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .find(|st| st["sql"] == sql)
        .unwrap_or_else(|| panic!("a stage for {sql}: {explain}"))["note"]
        .clone()
}

const STOPPED: &str = pulsus_read::metrics::exec::STOPPED_ENTRY;

const ONLY: [(&str, &str); 1] = [("X-Pulsus-Explain", "only")];
const EXPLAIN: [(&str, &str); 1] = [("X-Pulsus-Explain", "1")];

// -- the fixture ----------------------------------------------------------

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
    let reply = http(
        port,
        "POST",
        "/api/v1/write",
        &[
            ("Content-Type", "application/x-protobuf"),
            ("X-Scope-OrgID", tenant),
        ],
        body,
    );
    assert!(
        reply.status / 100 == 2,
        "push: {} {}",
        reply.status,
        reply.body
    );
}

/// The fixture's series: `(tenant, job, i)`.
const SERIES: [(&str, &str, &str); 6] = [
    ("ta914", "api", "1"),
    ("ta914", "api", "2"),
    ("ta914", "web", "3"),
    ("ta914", "web", "5"),
    ("tb914", "api", "4"),
    ("tb914", "web", "6"),
];

/// Pushes the fixture; returns the newest sample's time.
fn load_fixture(port: u16) -> i64 {
    let now0 = now_ms().div_euclid(15_000) * 15_000;
    let old0 = now0 - 48 * HOUR;
    for tenant in ["ta914", "tb914"] {
        let series: Vec<FloatSeries> = SERIES
            .iter()
            .filter(|(t, _, _)| *t == tenant)
            .map(|(_, job, i)| {
                let labels = vec![
                    ("__name__".to_string(), "m914".to_string()),
                    ("i".to_string(), i.to_string()),
                    ("job".to_string(), job.to_string()),
                ];
                let points = (0..=40)
                    .flat_map(|k| {
                        [
                            old0 - 10 * MINUTE + k * 15_000,
                            now0 - 10 * MINUTE + k * 15_000,
                        ]
                    })
                    .map(|t| (t, 1.0))
                    .collect::<Vec<_>>();
                let mut points = points;
                points.sort_by_key(|(t, _)| *t);
                (labels, points)
            })
            .collect();
        push(port, tenant, &remote_write(&series));
    }
    now0
}

/// The fingerprint of `m914{i, job}`, as its decimal text.
fn fingerprint(job: &str, i: &str) -> String {
    let labels = pulsus_model::LabelSet::from_verbatim(vec![
        ("i".to_string(), i.to_string()),
        ("job".to_string(), job.to_string()),
    ]);
    let lit = pulsus_model::series_fingerprint("m914", &labels)
        .sql_literal()
        .to_string();
    lit.trim_start_matches("toUInt128('")
        .trim_end_matches("')")
        .to_string()
}

/// The decimals of the first `fingerprint IN (…)` list of `sql`, sorted.
fn in_list(sql: &str) -> Vec<String> {
    let start = sql
        .find("fingerprint IN (")
        .unwrap_or_else(|| panic!("no fingerprint IN list: {sql}"))
        + "fingerprint IN (".len();
    let end = start + sql[start..].find(')').expect("the list ends");
    let mut out: Vec<String> = sql[start..end]
        .split(',')
        .map(|v| v.trim().trim_matches('\'').to_string())
        .filter(|v| !v.is_empty())
        .collect();
    out.sort();
    out
}

/// Waits until a plain explain of `m914{job="api"}` shows the label cache
/// listing each tenant's `api` series.
fn wait_listed(server: &Server, now: i64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for (tenant, series) in [("ta914", 2), ("tb914", 1)] {
        let want = format!("label cache: {series} matching series");
        loop {
            let reply = server.query(tenant, r#"m914{job="api"}"#, now, &EXPLAIN);
            if reply.status == 200 && reply.body.contains(&want) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{tenant}: the label cache never listed {series} series: {}",
                reply.body
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }
}

// -- the case -------------------------------------------------------------

/// L1 to L23: each explain-only answer lists the statements its plain run
/// sends first, and sends none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_only_lists_what_the_plain_run_sends_and_sends_nothing() {
    skip_unless_live!();
    let port: u16 = 31_560;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_explain_only_it")).await;
    live_db::state_retention(&db, 1).await;
    let server = Server::spawn(port, &db);
    let now = load_fixture(server.port);
    wait_listed(&server, now);
    let old = now - 48 * HOUR;
    let range = (now - 30 * MINUTE, now, 60);

    // The explain-only requests, before any of their plain runs.
    let l1 = server.query("ta914", r#"m914{job="api"}"#, now, &ONLY);
    let l2 = server.query("tb914", r#"m914{job="api"}"#, now, &ONLY);
    let l3 = server.query_range("ta914", "sum by (job) (rate(m914[5m]))", range, &ONLY);
    let l4 = server.query("ta914", r#"m914{job="api"}"#, old, &ONLY);
    let l5 = server.query("ta914", r#"{job="api"}"#, now, &ONLY);
    let l6 = server.query("ta914", "time()", now, &ONLY);
    let l10 = server.query("ta914", r#"count({job="api"})"#, now, &ONLY);
    for reply in [&l1, &l2, &l3, &l4, &l5, &l6, &l10] {
        assert_eq!(reply.header("x-pulsus-read-cache"), None, "{}", reply.body);
        assert_eq!(reply.header("x-pulsus-recent"), None, "{}", reply.body);
    }

    // L7: none of them sent a statement.
    for (what, reply) in [
        ("L1", &l1),
        ("L2", &l2),
        ("L3", &l3),
        ("L4", &l4),
        ("L5", &l5),
        ("L6", &l6),
        ("L10", &l10),
    ] {
        assert_eq!(
            rows_of(&db, &reply.id()).await,
            0,
            "{what} sent a statement"
        );
    }

    // L1.
    let e1 = explain_of(l1.status, &l1.body);
    let p1 = server.query("ta914", r#"m914{job="api"}"#, now, &[]);
    assert_eq!(p1.status, 200, "{}", p1.body);
    let plain1 = plain_statements(&db, &p1.id()).await;
    let listed1 = listed(&e1);
    check_s("L1", &listed1, &l1.id(), &plain1, &p1.id(), 1);
    assert_eq!(plain1.len(), 1, "L1's plain run");
    let mut want = vec![fingerprint("api", "1"), fingerprint("api", "2")];
    want.sort();
    assert_eq!(in_list(&listed1[0].sql), want, "L1's series");
    assert!(
        e1["stages"]
            .as_array()
            .expect("stages")
            .iter()
            .any(|st| st["sql"] == "label cache: 2 matching series"),
        "{e1}"
    );
    assert_eq!(e1["routing"]["chosen"], "raw", "{e1}");
    assert_eq!(undetermined(&e1), Vec::<String>::new());
    assert_eq!(e1["memory"], "off");

    // L2.
    let e2 = explain_of(l2.status, &l2.body);
    let p2 = server.query("tb914", r#"m914{job="api"}"#, now, &[]);
    let plain2 = plain_statements(&db, &p2.id()).await;
    let listed2 = listed(&e2);
    check_s("L2", &listed2, &l2.id(), &plain2, &p2.id(), 1);
    assert_eq!(
        in_list(&listed2[0].sql),
        [fingerprint("api", "4")],
        "L2's series"
    );
    assert!(
        listed2[0].sql.contains("org_id = 'tb914'"),
        "{}",
        listed2[0].sql
    );
    assert!(!listed2[0].sql.contains("ta914"), "{}", listed2[0].sql);

    // L3.
    let e3 = explain_of(l3.status, &l3.body);
    let p3 = server.query_range("ta914", "sum by (job) (rate(m914[5m]))", range, &[]);
    let plain3 = plain_statements(&db, &p3.id()).await;
    check_s("L3", &listed(&e3), &l3.id(), &plain3, &p3.id(), 1);
    assert_eq!(plain3.len(), 1, "L3's plain run");
    let pushed = e3["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .find(|st| st["name"] == "pushed_aggregate")
        .unwrap_or_else(|| panic!("a pushed_aggregate stage: {e3}"));
    assert!(
        !pushed["sql"].as_str().expect("sql").starts_with("declined"),
        "{e3}"
    );
    let u3 = undetermined(&e3);
    assert_eq!(u3.len(), 1, "{u3:?}");
    assert!(u3[0].starts_with("node "), "{u3:?}");
    assert_eq!(e3["read_cache"], "bypass:retention", "{e3}");

    // L4.
    let e4 = explain_of(l4.status, &l4.body);
    let p4 = server.query("ta914", r#"m914{job="api"}"#, old, &[]);
    assert_eq!(
        p4.json()["data"]["result"].as_array().map(Vec::len),
        Some(2),
        "{}",
        p4.body
    );
    let plain4 = plain_statements(&db, &p4.id()).await;
    // Issue #980 part 2: the label cache cannot list the selector, so the
    // plain run sends its lookup, then the listed read; the listing is the
    // lookup, whose rows decide the rest.
    assert_eq!(plain4.len(), 2, "L4's plain run: {plain4:?}");
    check_s("L4", &listed(&e4), &l4.id(), &plain4, &p4.id(), 1);
    assert!(listed(&e4)[0].sql.ends_with("\nLIMIT 257"), "{e4}");
    assert_eq!(
        undetermined(&e4),
        ["statements after these depend on their rows"],
        "{e4}"
    );

    // L5.
    let e5 = explain_of(l5.status, &l5.body);
    let p5 = server.query("ta914", r#"{job="api"}"#, now, &[]);
    let plain5 = plain_statements(&db, &p5.id()).await;
    assert_eq!(plain5.len(), 1, "L5's plain run: {plain5:?}");
    let listed5 = listed(&e5);
    check_s("L5", &listed5, &l5.id(), &plain5, &p5.id(), 1);
    let stage = |name: &str| {
        e5["stages"]
            .as_array()
            .expect("stages")
            .iter()
            .find(|st| st["name"] == name)
            .unwrap_or_else(|| panic!("a {name} stage: {e5}"))
            .clone()
    };
    // Issue #904 part 5: statement R is not sent; the series are read in
    // the sample statement.
    let resolution = stage("series_resolution");
    assert_eq!(
        resolution["sql"].as_str(),
        Some("label index: read in the sample statement (name-less selector, cap 50000)")
    );
    assert_eq!(resolution["note"], Value::Null);
    assert_eq!(
        stage("sample_fetch")["sql"].as_str(),
        Some(listed5[0].sql.as_str())
    );
    assert!(undetermined(&e5).is_empty(), "{e5}");

    // L6.
    let e6 = explain_of(l6.status, &l6.body);
    assert_eq!(listed(&e6).len(), 0);
    assert_eq!(undetermined(&e6), Vec::<String>::new());
    assert!(e6["routing"].is_object(), "{e6}");

    // L10: an aggregate over a name-less selector sends its lookup, then the
    // node; the listing is the lookup, whose rows decide the node.
    let e10 = explain_of(l10.status, &l10.body);
    let p10 = server.query("ta914", r#"count({job="api"})"#, now, &[]);
    assert_eq!(p10.status, 200, "{}", p10.body);
    let plain10 = plain_statements(&db, &p10.id()).await;
    assert_eq!(plain10.len(), 2, "L10's plain run: {plain10:?}");
    check_s("L10", &listed(&e10), &l10.id(), &plain10, &p10.id(), 1);
    assert!(listed(&e10)[0].sql.contains("\nLIMIT 50001"), "{e10}");
    assert_eq!(
        undetermined(&e10),
        ["statements after these depend on their rows"],
        "{e10}"
    );

    // L7's positive control: a plain run is in the query log.
    assert!(rows_of(&db, &p1.id()).await >= 1, "L1's plain run");
    let p6 = server.query("ta914", "time()", now, &[]);
    assert_eq!(rows_of(&db, &p6.id()).await, 0, "L6's plain run");

    // L8: an unseen tenant's preview registers nothing.
    let t8 = now_ms();
    let r8 = server.query("tc914", r#"m914{job="api"}"#, now, &ONLY);
    explain_of(r8.status, &r8.body);
    let p8 = server.query("td914", r#"m914{job="api"}"#, now, &[]);
    assert_eq!(p8.status, 200, "{}", p8.body);
    let sweep = |tenant: &str| {
        format!(
            "SELECT toString(count()) AS s FROM system.query_log \
             WHERE log_comment = 'background:label-cache-sweep' AND type = 'QueryStart' \
             AND query_start_time_microseconds >= fromUnixTimestamp64Milli({t8}) \
             AND position(query, '''{tenant}''') > 0"
        )
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let passes: usize = settled(&db, &sweep("td914"))
            .await
            .first()
            .and_then(|v| v.parse().ok())
            .expect("a count");
        if passes > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "no label-cache pass read td914");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let tc: usize = settled(&db, &sweep("tc914"))
        .await
        .first()
        .and_then(|v| v.parse().ok())
        .expect("a count");
    assert_eq!(tc, 0, "a pass read the previewed tenant tc914");

    // L9: an invalid query is answered as without the header.
    let bad = "rate(m914[5m]";
    let r9 = server.query("ta914", bad, now, &ONLY);
    let p9 = server.query("ta914", bad, now, &[]);
    assert_eq!((r9.status, &r9.body), (p9.status, &p9.body));

    // -- part 2: the discovery routes, each sent with `only`, then plain.
    let hour = (now - HOUR, now);
    let wq = window_query(hour);
    let (ws, we) = (secs(hour.0), secs(hour.1));
    let window_form = [("start", ws.as_str()), ("end", we.as_str())];
    // Every explain-only answer, for L17.
    let mut answered: Vec<(&str, Resp)> = Vec::new();

    // L10.
    let path10 = format!("/api/v1/labels?{wq}");
    let l10 = server.get("ta914", &path10, &ONLY);
    let e10 = explain_of(l10.status, &l10.body);
    let p10 = server.get("ta914", &path10, &[]);
    assert_eq!(p10.status, 200, "{}", p10.body);
    let plain10 = plain_statements(&db, &p10.id()).await;
    let listed10 = listed(&e10);
    check_s("L10", &listed10, &l10.id(), &plain10, &p10.id(), 1);
    assert_eq!(plain10.len(), 1, "L10's plain run: {plain10:?}");
    assert_eq!(e10["result_type"], "labels", "{e10}");
    let stages10 = e10["stages"].as_array().expect("stages");
    assert_eq!(stages10.len(), 1, "{e10}");
    assert_eq!(stages10[0]["name"], "labels", "{e10}");
    assert_eq!(stages10[0]["sql"].as_str(), Some(listed10[0].sql.as_str()));
    assert_eq!(undetermined(&e10), Vec::<String>::new());
    assert_eq!(e10["memory"], "off", "{e10}");
    assert!(listed10[0].sql.contains("'ta914'"), "{}", listed10[0].sql);
    assert!(!listed10[0].sql.contains("'tb914'"), "{}", listed10[0].sql);
    answered.push(("L10", l10));

    // L11.
    let form11 = [
        ("match[]", r#"m914{job="api"}"#),
        window_form[0],
        window_form[1],
    ];
    let l11 = server.post_form("tb914", "/api/v1/series", &form11, &ONLY);
    let e11 = explain_of(l11.status, &l11.body);
    let p11 = server.post_form("tb914", "/api/v1/series", &form11, &[]);
    assert_eq!(p11.status, 200, "{}", p11.body);
    let plain11 = plain_statements(&db, &p11.id()).await;
    let listed11 = listed(&e11);
    check_s("L11", &listed11, &l11.id(), &plain11, &p11.id(), 1);
    assert_eq!(plain11.len(), 1, "L11's plain run: {plain11:?}");
    assert!(listed11[0].sql.contains("'tb914'"), "{}", listed11[0].sql);
    assert!(!listed11[0].sql.contains("'ta914'"), "{}", listed11[0].sql);
    answered.push(("L11", l11));

    // L12.
    let path12 = format!(
        "/api/v1/label/i/values?match[]={}&{wq}",
        encode(r#"m914{job="web"}"#)
    );
    let l12 = server.get("ta914", &path12, &ONLY);
    let e12 = explain_of(l12.status, &l12.body);
    let p12 = server.get("ta914", &path12, &[]);
    assert_eq!(p12.status, 200, "{}", p12.body);
    assert_eq!(
        p12.json()["data"],
        serde_json::json!(["3", "5"]),
        "{}",
        p12.body
    );
    let plain12 = plain_statements(&db, &p12.id()).await;
    check_s("L12", &listed(&e12), &l12.id(), &plain12, &p12.id(), 1);
    assert_eq!(plain12.len(), 1, "L12's plain run: {plain12:?}");
    answered.push(("L12", l12));

    // L13.
    let by_name = format!(
        "/api/v1/series?match[]={}",
        encode(r#"{__name__=~"m914|zz914"}"#)
    );
    let path13 = format!("{by_name}&{wq}");
    let l13 = server.get("ta914", &path13, &ONLY);
    let e13 = explain_of(l13.status, &l13.body);
    let p13 = server.get("ta914", &path13, &[]);
    assert_eq!(p13.status, 200, "{}", p13.body);
    let plain13 = plain_statements(&db, &p13.id()).await;
    let listed13 = listed(&e13);
    check_s("L13", &listed13, &l13.id(), &plain13, &p13.id(), 1);
    assert_eq!(plain13.len(), 1, "L13's plain run: {plain13:?}");
    let mut want13: Vec<String> = SERIES
        .iter()
        .filter(|(tenant, _, _)| *tenant == "ta914")
        .map(|(_, job, i)| fingerprint(job, i))
        .collect();
    want13.sort();
    assert_eq!(in_list(&listed13[0].sql), want13, "L13's series");
    answered.push(("L13", l13));

    // L14: a tenant the cache does not list.
    let t14 = now_ms();
    let l14 = server.get("te914", &path13, &ONLY);
    let e14 = explain_of(l14.status, &l14.body);
    let listed14 = listed(&e14);
    assert_eq!(listed14.len(), 1, "{e14}");
    let sql14 = listed14[0].sql.clone();
    assert_eq!(
        stage_note(&e14, &sql14),
        "label cache cannot list: ColdCache",
        "{e14}"
    );
    assert_eq!(undetermined(&e14), [STOPPED], "{e14}");
    assert_eq!(sql14.matches("org_id = 'te914'").count(), 2, "{sql14}");
    assert_eq!(sql14.matches("org_id = ").count(), 2, "{sql14}");
    let ((d0, h0), (d1, h1)) = (utc_day_hour(hour.0), utc_day_hour(hour.1));
    assert!(
        sql14.contains(&format!("day BETWEEN '{d0}' AND '{d1}'")),
        "{sql14}"
    );
    if d0 == d1 {
        let day = &d0;
        let predicate = format!(
            "AND bitAnd(hours, multiIf(day = '{day}' AND day = '{day}', {}, day = '{day}', {}, \
             day = '{day}', {}, 16777215)) != 0",
            hour_bits(h0, h1),
            hour_bits(h0, 23),
            hour_bits(0, h1),
        );
        assert!(sql14.contains(&predicate), "{predicate} in {sql14}");
    }
    // On any date, the hour test keeps a row whose hours meet the window.
    let at = sql14
        .find("AND bitAnd(hours, multiIf(")
        .unwrap_or_else(|| panic!("an hour test: {sql14}"));
    let end = at + sql14[at..].find("16777215))").expect("the mask ends");
    assert!(sql14[end..].starts_with("16777215)) != 0"), "{sql14}");
    // Part 1 L8's check: the preview registered nothing.
    let pg = server.get("tg914", &path13, &[]);
    assert_eq!(pg.status, 200, "{}", pg.body);
    let sweep = |tenant: &str| {
        format!(
            "SELECT toString(count()) AS s FROM system.query_log \
             WHERE log_comment = 'background:label-cache-sweep' AND type = 'QueryStart' \
             AND query_start_time_microseconds >= fromUnixTimestamp64Milli({t14}) \
             AND position(query, '''{tenant}''') > 0"
        )
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let passes: usize = settled(&db, &sweep("tg914"))
            .await
            .first()
            .and_then(|v| v.parse().ok())
            .expect("a count");
        if passes > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "no label-cache pass read tg914");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let te: usize = settled(&db, &sweep("te914"))
        .await
        .first()
        .and_then(|v| v.parse().ok())
        .expect("a count");
    assert_eq!(te, 0, "a pass read the previewed tenant te914");
    let p14 = server.get("te914", &path13, &[]);
    assert_eq!(p14.status, 200, "{}", p14.body);
    let plain14 = plain_statements(&db, &p14.id()).await;
    check_s("L14", &listed14, &l14.id(), &plain14, &p14.id(), 1);
    answered.push(("L14", l14));

    // L15.
    let l15 = server.get("ta914", "/api/v1/metadata", &ONLY);
    let e15 = explain_of(l15.status, &l15.body);
    let p15 = server.get("ta914", "/api/v1/metadata", &[]);
    assert_eq!(p15.status, 200, "{}", p15.body);
    let plain15 = plain_statements(&db, &p15.id()).await;
    check_s("L15", &listed(&e15), &l15.id(), &plain15, &p15.id(), 1);
    assert_eq!(plain15.len(), 1, "L15's plain run: {plain15:?}");
    answered.push(("L15", l15));

    // L16.
    let path16 = format!("/api/v1/query_exemplars?query=m914&{wq}");
    let l16 = server.get("ta914", &path16, &ONLY);
    let e16 = explain_of(l16.status, &l16.body);
    let p16 = server.get("ta914", &path16, &[]);
    assert_eq!(p16.status, 200, "{}", p16.body);
    let plain16 = plain_statements(&db, &p16.id()).await;
    check_s("L16", &listed(&e16), &l16.id(), &plain16, &p16.id(), 1);
    assert_eq!(plain16.len(), 1, "L16's plain run: {plain16:?}");
    assert_eq!(undetermined(&e16), [STOPPED], "{e16}");
    answered.push(("L16", l16));

    // L18 (control): a refused route.
    let l18 = server.get("ta914", "/api/v1/status/tsdb", &ONLY);
    assert_eq!(
        (l18.status, l18.body.as_str()),
        (
            400,
            "X-Pulsus-Explain: only is not supported on /api/v1/status/tsdb"
        )
    );

    // L19 (control): a parameter error is answered as without the header.
    let path19 = format!("/api/v1/series?{wq}");
    let l19 = server.get("ta914", &path19, &ONLY);
    let p19 = server.get("ta914", &path19, &[]);
    assert_eq!(p19.status, 400, "{}", p19.body);
    assert_eq!((l19.status, &l19.body), (p19.status, &p19.body));

    // L20.
    let path20 = format!(
        "/api/v1/series?match[]={}&match[]={}&{wq}",
        encode(r#"m914{job="api"}"#),
        encode(r#"m914{job="web"}"#)
    );
    let l20 = server.get("ta914", &path20, &ONLY);
    let e20 = explain_of(l20.status, &l20.body);
    let p20 = server.get("ta914", &path20, &[]);
    assert_eq!(p20.status, 200, "{}", p20.body);
    let plain20 = plain_statements(&db, &p20.id()).await;
    check_s("L20", &listed(&e20), &l20.id(), &plain20, &p20.id(), 2);
    assert_eq!(plain20.len(), 2, "L20's plain run: {plain20:?}");
    assert_eq!(undetermined(&e20), Vec::<String>::new());
    answered.push(("L20", l20));

    // L21.
    let form21 = [
        ("match[]", r#"m914{job="web"}"#),
        window_form[0],
        window_form[1],
    ];
    let l21 = server.post_form("ta914", "/api/v1/labels", &form21, &ONLY);
    let e21 = explain_of(l21.status, &l21.body);
    let p21 = server.post_form("ta914", "/api/v1/labels", &form21, &[]);
    assert_eq!(p21.status, 200, "{}", p21.body);
    let plain21 = plain_statements(&db, &p21.id()).await;
    check_s("L21", &listed(&e21), &l21.id(), &plain21, &p21.id(), 1);
    assert_eq!(plain21.len(), 1, "L21's plain run: {plain21:?}");
    answered.push(("L21", l21));

    // L22.
    let form22 = [("query", "m914"), window_form[0], window_form[1]];
    let l22 = server.post_form("ta914", "/api/v1/query_exemplars", &form22, &ONLY);
    let e22 = explain_of(l22.status, &l22.body);
    let p22 = server.post_form("ta914", "/api/v1/query_exemplars", &form22, &[]);
    assert_eq!(p22.status, 200, "{}", p22.body);
    let plain22 = plain_statements(&db, &p22.id()).await;
    check_s("L22", &listed(&e22), &l22.id(), &plain22, &p22.id(), 1);
    assert_eq!(undetermined(&e22), [STOPPED], "{e22}");
    answered.push(("L22", l22));

    // L23: before the cache's covered window.
    let path23 = format!("{by_name}&{}", window_query((old - 10 * MINUTE, old)));
    let l23 = server.get("ta914", &path23, &ONLY);
    let e23 = explain_of(l23.status, &l23.body);
    let p23 = server.get("ta914", &path23, &[]);
    assert_eq!(p23.status, 200, "{}", p23.body);
    let plain23 = plain_statements(&db, &p23.id()).await;
    let listed23 = listed(&e23);
    check_s("L23", &listed23, &l23.id(), &plain23, &p23.id(), 1);
    assert_eq!(
        stage_note(&e23, &listed23[0].sql),
        "label cache cannot list: OutOfWindow",
        "{e23}"
    );
    assert_eq!(undetermined(&e23), [STOPPED], "{e23}");
    answered.push(("L23", l23));

    // L17: none of them sent a statement; a plain run did.
    for (what, reply) in &answered {
        explain_of(reply.status, &reply.body);
        assert_eq!(
            rows_of(&db, &reply.id()).await,
            0,
            "{what} sent a statement"
        );
    }
    assert!(rows_of(&db, &p10.id()).await >= 1, "L10's plain run");
}
