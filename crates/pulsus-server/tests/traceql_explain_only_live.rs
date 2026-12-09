//! Issue #914 part 4: `X-Pulsus-Explain: only` on the TraceQL routes,
//! live. One `pulsusdb` process in mode `all`, with the compatibility
//! routes on, over one database. Each explain-only request is checked
//! against the same request sent without the header (its "plain run"):
//! the statements it lists are the first ones the plain run sent, read from
//! `system.query_log` by the plain run's `X-Pulsus-Query-Id` (check S), and
//! no statement carries the explain-only request's own id (T8).
//!
//! Fixture: spans in the last 3 minutes, `ta914` three traces of service
//! `api` (two spans each), `tb914` one trace of service `web`.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test traceql_explain_only_live
//! ```

#[path = "support/explain_only.rs"]
mod explain_only;
#[path = "support/live_db.rs"]
mod live_db;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use explain_only::{check_s, explain_of, listed, plain_statements, rows_of, undetermined};
use serde_json::Value;

const STOPPED: &str = pulsus_read::metrics::exec::STOPPED_ENTRY;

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

fn now_s() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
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
            .env("PULSUS_COMPAT_ENDPOINTS", "true")
            .env("CLICKHOUSE_SERVER", live_db::ch_host())
            .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
            .env("CLICKHOUSE_DB", db.name());
        let child = cmd.spawn().expect("spawn pulsusdb");
        live_db::register_push_target(port, db.name());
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

    /// `GET path` as `tenant`, with `headers`.
    fn get(&self, tenant: &str, path: &str, headers: &[(&str, &str)]) -> Resp {
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", path, &all, b"")
    }

    /// `path` with `only`, then plain, until both are sent within one
    /// clock second (the tag reads embed the retention cutoff to the
    /// second); at most 3 tries.
    fn same_second(&self, tenant: &str, path: &str) -> (Resp, Resp) {
        for _ in 0..3 {
            let before = now_s();
            let only = self.get(tenant, path, &ONLY);
            let plain = self.get(tenant, path, &[]);
            if now_s() == before {
                return (only, plain);
            }
        }
        panic!("{path}: no pair was sent within one second");
    }
}

const ONLY: [(&str, &str); 1] = [("X-Pulsus-Explain", "only")];

// -- the fixture ----------------------------------------------------------

/// `ta914`'s three traces and `tb914`'s one: `(tenant, service, trace id)`.
const TRACES: [(&str, &str, &str); 4] = [
    ("ta914", "api", "914a0000000000000000000000000001"),
    ("ta914", "api", "914a0000000000000000000000000002"),
    ("ta914", "api", "914a0000000000000000000000000003"),
    ("tb914", "web", "914b0000000000000000000000000001"),
];

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex"))
        .collect()
}

/// Pushes the fixture as OTLP/JSON, each trace a root and a child span
/// starting `t0_ns` plus a few milliseconds, and waits until it is stored.
fn load_fixture(port: u16, t0_ns: i64) {
    for tenant in ["ta914", "tb914"] {
        let mut keys: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let resource_spans: Vec<Value> = TRACES
            .iter()
            .enumerate()
            .filter(|(_, (t, _, _))| *t == tenant)
            .map(|(k, (_, service, trace))| {
                let start = t0_ns + k as i64 * 1_000_000_000;
                let root = format!("{:016x}", 0x914_0000 + 2 * k as u64);
                let child = format!("{:016x}", 0x914_0001 + 2 * k as u64);
                keys.push((unhex(trace), unhex(&root)));
                keys.push((unhex(trace), unhex(&child)));
                let span = |id: &str, parent: Option<&str>, name: &str| {
                    let mut s = serde_json::json!({
                        "traceId": trace,
                        "spanId": id,
                        "name": name,
                        "kind": 2,
                        "startTimeUnixNano": start.to_string(),
                        "endTimeUnixNano": (start + 50_000_000).to_string(),
                        "attributes": [
                            {"key": "http.method", "value": {"stringValue": "GET"}}
                        ],
                        "status": {"code": 1},
                    });
                    if let Some(p) = parent {
                        s["parentSpanId"] = serde_json::json!(p);
                    }
                    s
                };
                serde_json::json!({
                    "resource": {"attributes": [
                        {"key": "service.name", "value": {"stringValue": service}},
                        {"key": "host.name", "value": {"stringValue": format!("{service}-host")}},
                    ]},
                    "scopeSpans": [{"spans": [
                        span(&root, None, "GET /"),
                        span(&child, Some(&root), "call"),
                    ]}],
                })
            })
            .collect();
        let body = serde_json::to_vec(&serde_json::json!({ "resourceSpans": resource_spans }))
            .expect("json");
        let r = http(
            port,
            "POST",
            "/v1/traces",
            &[
                ("Content-Type", "application/json"),
                ("X-Scope-OrgID", tenant),
            ],
            &body,
        );
        assert_eq!(r.status, 200, "push as {tenant}: {}", r.body);
        live_db::settle_pushed_spans(port, &keys, &format!("push as {tenant}"));
    }
}

/// The traces a plain search of `{}` over the last hour answers.
fn trace_count(s: &Server, tenant: &str, window: &str) -> usize {
    let path = format!("/api/traces/v1/search?q={}&{window}", encode("{}"));
    let r = s.get(tenant, &path, &[]);
    if r.status != 200 {
        return 0;
    }
    r.json()["traces"].as_array().map_or(0, Vec::len)
}

/// The names of an explain object's stages.
fn stage_names(e: &Value) -> Vec<String> {
    e["stages"]
        .as_array()
        .expect("stages")
        .iter()
        .map(|st| st["name"].as_str().expect("name").to_string())
        .collect()
}

/// The one stage of `e` is `name`, carrying the one listed statement.
fn one_stage(what: &str, e: &Value, name: &str) {
    assert_eq!(stage_names(e), [name], "{what}: {e}");
    let l = listed(e);
    assert_eq!(
        e["stages"][0]["sql"].as_str(),
        Some(l[0].sql.as_str()),
        "{what}"
    );
}

// -- the case -------------------------------------------------------------

/// T1 to T13: each explain-only answer lists the statements its plain run
/// sends first, and sends none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_only_lists_what_the_plain_run_sends_first_and_sends_nothing() {
    skip_unless_live!();
    let port: u16 = 31_925;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traceql_explain_only_it")).await;
    let s = Server::spawn(port, &db);
    let now = now_s();
    load_fixture(s.port, (now - 120) * 1_000_000_000);
    // Every request's window, computed once inside retention.
    let hour = format!("start={}&end={}", now - 3_600, now + 60);
    let deadline = Instant::now() + Duration::from_secs(60);
    while trace_count(&s, "ta914", &hour) != 3 || trace_count(&s, "tb914", &hour) != 1 {
        assert!(
            Instant::now() < deadline,
            "the fixture never became readable"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    let api = encode(r#"{resource.service.name="api"}"#);
    // Every explain-only answer, for T8.
    let mut answered: Vec<(&str, Resp)> = Vec::new();

    // T1.
    let path1 = format!("/api/traces/v1/search?q={api}&{hour}");
    let t1 = s.get("ta914", &path1, &ONLY);
    let e1 = explain_of(t1.status, &t1.body);
    let p1 = s.get("ta914", &path1, &[]);
    assert_eq!(p1.status, 200, "{}", p1.body);
    let plain1 = plain_statements(&db, &p1.id()).await;
    let listed1 = listed(&e1);
    check_s("T1", &listed1, &t1.id(), &plain1, &p1.id(), 1);
    assert_eq!(plain1.len(), 2, "T1's plain run: {plain1:?}");
    let query_id: Vec<&str> = listed1[0]
        .settings
        .iter()
        .filter(|(k, _)| k == "query_id")
        .map(|(_, v)| v.as_str())
        .collect();
    assert_eq!(query_id, [format!("{}-1", t1.id())], "T1's query_id");
    one_stage("T1", &e1, "search_slice");
    assert_eq!(undetermined(&e1), [STOPPED], "{e1}");
    assert_eq!(e1["result_type"], "traces", "{e1}");
    assert!(
        listed1[0].sql.contains("org_id = 'ta914'"),
        "{}",
        listed1[0].sql
    );
    assert!(!listed1[0].sql.contains("'tb914'"), "{}", listed1[0].sql);
    let p1_id = p1.id();
    answered.push(("T1", t1));

    // T2: the last 4 minutes, one whole-window statement.
    let path2 = format!(
        "/api/traces/v1/search?q={api}&start={}&end={now}",
        now - 240
    );
    let t2 = s.get("ta914", &path2, &ONLY);
    let e2 = explain_of(t2.status, &t2.body);
    let p2 = s.get("ta914", &path2, &[]);
    assert_eq!(p2.status, 200, "{}", p2.body);
    let plain2 = plain_statements(&db, &p2.id()).await;
    check_s("T2", &listed(&e2), &t2.id(), &plain2, &p2.id(), 1);
    assert_eq!(plain2.len(), 1, "T2's plain run: {plain2:?}");
    one_stage("T2", &e2, "search_statement");
    assert_eq!(undetermined(&e2), Vec::<String>::new(), "{e2}");
    answered.push(("T2", t2));

    // T3.
    let (t3, p3) = s.same_second("ta914", "/api/traces/v1/tags");
    let e3 = explain_of(t3.status, &t3.body);
    assert_eq!(p3.status, 200, "{}", p3.body);
    let plain3 = plain_statements(&db, &p3.id()).await;
    check_s("T3", &listed(&e3), &t3.id(), &plain3, &p3.id(), 1);
    assert_eq!(plain3.len(), 1, "T3's plain run: {plain3:?}");
    one_stage("T3", &e3, "tags");
    assert_eq!(undetermined(&e3), Vec::<String>::new(), "{e3}");
    answered.push(("T3", t3));

    // T4.
    let (t4, p4) = s.same_second("tb914", "/api/v2/search/tag/resource.service.name/values");
    let e4 = explain_of(t4.status, &t4.body);
    assert_eq!(p4.status, 200, "{}", p4.body);
    let plain4 = plain_statements(&db, &p4.id()).await;
    let listed4 = listed(&e4);
    check_s("T4", &listed4, &t4.id(), &plain4, &p4.id(), 1);
    assert_eq!(plain4.len(), 1, "T4's plain run: {plain4:?}");
    assert!(listed4[0].sql.contains("'tb914'"), "{}", listed4[0].sql);
    assert!(!listed4[0].sql.contains("'ta914'"), "{}", listed4[0].sql);
    answered.push(("T4", t4));

    // T5.
    let path5 = format!(
        "/api/traces/v1/metrics/query_range?q={}&{hour}&step=60",
        encode("{} | rate()")
    );
    let t5 = s.get("ta914", &path5, &ONLY);
    let e5 = explain_of(t5.status, &t5.body);
    let p5 = s.get("ta914", &path5, &[]);
    assert_eq!(p5.status, 200, "{}", p5.body);
    let plain5 = plain_statements(&db, &p5.id()).await;
    check_s("T5", &listed(&e5), &t5.id(), &plain5, &p5.id(), 1);
    assert_eq!(plain5.len(), 1, "T5's plain run: {plain5:?}");
    one_stage("T5", &e5, "metrics");
    answered.push(("T5", t5));

    // T6.
    let path6 = format!("/api/traces/v1/trace/{}", TRACES[0].2);
    let t6 = s.get("ta914", &path6, &ONLY);
    let e6 = explain_of(t6.status, &t6.body);
    let p6 = s.get("ta914", &path6, &[]);
    assert_eq!(p6.status, 200, "{}", p6.body);
    let plain6 = plain_statements(&db, &p6.id()).await;
    check_s("T6", &listed(&e6), &t6.id(), &plain6, &p6.id(), 1);
    assert_eq!(plain6.len(), 1, "T6's plain run: {plain6:?}");
    assert_eq!(undetermined(&e6), [STOPPED], "{e6}");
    answered.push(("T6", t6));

    // T7.
    let path7 = format!("/api/traces/v1/service_graph?{hour}");
    let t7 = s.get("ta914", &path7, &ONLY);
    let e7 = explain_of(t7.status, &t7.body);
    let p7 = s.get("ta914", &path7, &[]);
    assert_eq!(p7.status, 200, "{}", p7.body);
    let plain7 = plain_statements(&db, &p7.id()).await;
    check_s("T7", &listed(&e7), &t7.id(), &plain7, &p7.id(), 1);
    assert_eq!(plain7.len(), 1, "T7's plain run: {plain7:?}");
    assert_eq!(undetermined(&e7), Vec::<String>::new(), "{e7}");
    answered.push(("T7", t7));

    // T10 (control): a parse error is answered as without the header.
    let path10 = format!(
        "/api/traces/v1/search?q={}&{hour}",
        encode("{resource.service.name=")
    );
    let t10 = s.get("ta914", &path10, &ONLY);
    let p10 = s.get("ta914", &path10, &[]);
    assert_eq!(p10.status, 400, "{}", p10.body);
    assert_eq!((t10.status, &t10.body), (p10.status, &p10.body));

    // T11 and T12: a tag-values read answered from a bucket catalogue.
    // Each read's catalogue: the span-key one, then the resource-key one.
    for (what, tag, catalogue, other) in [
        (
            "T11",
            "span.http.method",
            "tag_bucket_values",
            "service_bucket_resources",
        ),
        (
            "T12",
            "resource.host.name",
            "service_bucket_resources",
            "tag_bucket_values",
        ),
    ] {
        let path = format!("/api/traces/v1/tag/{tag}/values?q={api}&{hour}");
        let t = s.get("ta914", &path, &ONLY);
        let e = explain_of(t.status, &t.body);
        let p = s.get("ta914", &path, &[]);
        assert_eq!(p.status, 200, "{what}: {}", p.body);
        let plain = plain_statements(&db, &p.id()).await;
        let l = listed(&e);
        check_s(what, &l, &t.id(), &plain, &p.id(), 1);
        assert!(l[0].sql.contains(catalogue), "{what}: {}", l[0].sql);
        assert!(!l[0].sql.contains(other), "{what}: {}", l[0].sql);
        assert_eq!(undetermined(&e), [STOPPED], "{what}: {e}");
        answered.push((what, t));
    }

    // T13: intrinsic tags read nothing.
    let t13 = s.get("ta914", "/api/traces/v1/tags?scope=intrinsic", &ONLY);
    let e13 = explain_of(t13.status, &t13.body);
    assert_eq!(e13["statements"], serde_json::json!([]), "{e13}");
    assert_eq!(e13["stages"], serde_json::json!([]), "{e13}");
    assert_eq!(undetermined(&e13), Vec::<String>::new(), "{e13}");
    let p13 = s.get("ta914", "/api/traces/v1/tags?scope=intrinsic", &[]);
    assert_eq!(p13.status, 200, "{}", p13.body);
    assert_eq!(
        rows_of(&db, &p13.id()).await,
        0,
        "T13's plain run sends nothing"
    );
    answered.push(("T13", t13));

    // T8: none of them sent a statement; a plain run did.
    for (what, r) in &answered {
        explain_of(r.status, &r.body);
        assert_eq!(rows_of(&db, &r.id()).await, 0, "{what} sent a statement");
    }
    assert!(rows_of(&db, &p1_id).await >= 2, "T1's plain run");
}
