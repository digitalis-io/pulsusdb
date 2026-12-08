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
    fn query(&self, tenant: &str, q: &str, t: i64, headers: &[(&str, &str)]) -> Resp {
        let path = format!("/api/v1/query?query={}&time={}", encode(q), secs(t));
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", &path, &all, b"")
    }

    /// A range query as `tenant`, with `headers`.
    fn query_range(
        &self,
        tenant: &str,
        q: &str,
        (start, end, step_s): (i64, i64, u32),
        headers: &[(&str, &str)],
    ) -> Resp {
        let path = format!(
            "/api/v1/query_range?query={}&start={}&end={}&step={step_s}",
            encode(q),
            secs(start),
            secs(end)
        );
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", &path, &all, b"")
    }
}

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
    let r = http(
        port,
        "POST",
        "/api/v1/write",
        &[
            ("Content-Type", "application/x-protobuf"),
            ("X-Scope-OrgID", tenant),
        ],
        body,
    );
    assert!(r.status / 100 == 2, "push: {} {}", r.status, r.body);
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
fn wait_listed(s: &Server, t: i64) {
    let deadline = Instant::now() + Duration::from_secs(60);
    for (tenant, n) in [("ta914", 2), ("tb914", 1)] {
        let want = format!("label cache: {n} matching series");
        loop {
            let r = s.query(tenant, r#"m914{job="api"}"#, t, &EXPLAIN);
            if r.status == 200 && r.body.contains(&want) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{tenant}: the label cache never listed {n} series: {}",
                r.body
            );
            std::thread::sleep(Duration::from_millis(250));
        }
    }
}

// -- the case -------------------------------------------------------------

/// L1 to L9: each explain-only answer lists the statements its plain run
/// sends first, and sends none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_only_lists_what_the_plain_run_sends_and_sends_nothing() {
    skip_unless_live!();
    let port: u16 = 31_560;
    let db = live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_explain_only_it")).await;
    live_db::state_retention(&db, 1).await;
    let s = Server::spawn(port, &db);
    let t = load_fixture(s.port);
    wait_listed(&s, t);
    let old = t - 48 * HOUR;
    let range = (t - 30 * MINUTE, t, 60);

    // The explain-only requests, before any of their plain runs.
    let l1 = s.query("ta914", r#"m914{job="api"}"#, t, &ONLY);
    let l2 = s.query("tb914", r#"m914{job="api"}"#, t, &ONLY);
    let l3 = s.query_range("ta914", "sum by (job) (rate(m914[5m]))", range, &ONLY);
    let l4 = s.query("ta914", r#"m914{job="api"}"#, old, &ONLY);
    let l5 = s.query("ta914", r#"{job="api"}"#, t, &ONLY);
    let l6 = s.query("ta914", "time()", t, &ONLY);
    let l10 = s.query("ta914", r#"count({job="api"})"#, t, &ONLY);
    for r in [&l1, &l2, &l3, &l4, &l5, &l6, &l10] {
        assert_eq!(r.header("x-pulsus-read-cache"), None, "{}", r.body);
        assert_eq!(r.header("x-pulsus-recent"), None, "{}", r.body);
    }

    // L7: none of them sent a statement.
    for (what, r) in [
        ("L1", &l1),
        ("L2", &l2),
        ("L3", &l3),
        ("L4", &l4),
        ("L5", &l5),
        ("L6", &l6),
        ("L10", &l10),
    ] {
        assert_eq!(rows_of(&db, &r.id()).await, 0, "{what} sent a statement");
    }

    // L1.
    let e1 = explain_of(l1.status, &l1.body);
    let p1 = s.query("ta914", r#"m914{job="api"}"#, t, &[]);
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
    let p2 = s.query("tb914", r#"m914{job="api"}"#, t, &[]);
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
    let p3 = s.query_range("ta914", "sum by (job) (rate(m914[5m]))", range, &[]);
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
    let p4 = s.query("ta914", r#"m914{job="api"}"#, old, &[]);
    assert_eq!(
        p4.json()["data"]["result"].as_array().map(Vec::len),
        Some(2),
        "{}",
        p4.body
    );
    let plain4 = plain_statements(&db, &p4.id()).await;
    assert_eq!(plain4.len(), 1, "L4's plain run: {plain4:?}");
    check_s("L4", &listed(&e4), &l4.id(), &plain4, &p4.id(), 1);
    // Issue #904 part 5: the samples and the labels in one statement.
    assert!(listed(&e4)[0].sql.contains("toUInt8(2)"), "{e4}");
    assert!(
        e4["stages"]
            .as_array()
            .expect("stages")
            .iter()
            .any(|st| st["note"]
                .as_str()
                .is_some_and(|n| n.contains("OutOfWindow"))),
        "{e4}"
    );
    assert!(undetermined(&e4).is_empty(), "{e4}");

    // L5.
    let e5 = explain_of(l5.status, &l5.body);
    let p5 = s.query("ta914", r#"{job="api"}"#, t, &[]);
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

    // L10, issue #904 part 6: a pushed aggregate over a name-less
    // selector is one statement, statement R inside it.
    let e10 = explain_of(l10.status, &l10.body);
    let p10 = s.query("ta914", r#"count({job="api"})"#, t, &[]);
    assert_eq!(p10.status, 200, "{}", p10.body);
    let plain10 = plain_statements(&db, &p10.id()).await;
    assert_eq!(plain10.len(), 1, "L10's plain run: {plain10:?}");
    check_s("L10", &listed(&e10), &l10.id(), &plain10, &p10.id(), 1);
    let resolution = e10["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .find(|st| st["name"] == "series_resolution")
        .unwrap_or_else(|| panic!("a series_resolution stage: {e10}"))
        .clone();
    assert_eq!(
        resolution["sql"].as_str(),
        Some("label index: read in the pushed statement (name-less selector, cap 50000)"),
        "{e10}"
    );

    // L7's positive control: a plain run is in the query log.
    assert!(rows_of(&db, &p1.id()).await >= 1, "L1's plain run");
    let p6 = s.query("ta914", "time()", t, &[]);
    assert_eq!(rows_of(&db, &p6.id()).await, 0, "L6's plain run");

    // L8: an unseen tenant's preview registers nothing.
    let t8 = now_ms();
    let r8 = s.query("tc914", r#"m914{job="api"}"#, t, &ONLY);
    explain_of(r8.status, &r8.body);
    let p8 = s.query("td914", r#"m914{job="api"}"#, t, &[]);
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
        let n: usize = settled(&db, &sweep("td914"))
            .await
            .first()
            .and_then(|v| v.parse().ok())
            .expect("a count");
        if n > 0 {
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
    let r9 = s.query("ta914", bad, t, &ONLY);
    let p9 = s.query("ta914", bad, t, &[]);
    assert_eq!((r9.status, &r9.body), (p9.status, &p9.body));
}
