//! Issue #914 part 3: `X-Pulsus-Explain: only` on the LogQL routes, live.
//! One `pulsusdb` process in mode `all`, with the `/loki/api/v1` aliases
//! on, over one database. Each explain-only request is checked against the
//! same request sent without the header (its "plain run"): the statements
//! it lists are the first ones the plain run sent, read from
//! `system.query_log` by the plain run's `X-Pulsus-Query-Id` (check S), and
//! no statement carries the explain-only request's own id (G10).
//!
//! Fixture: one line every 10 s over the last 10 minutes, for tenants
//! `la914` (`{app="api",level="info"}`, `{app="api",level="error"}`,
//! `{app="web",level="debug"}`) and `lb914` (`{app="api",level="warn"}`).
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test logql_explain_only_live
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

const SECOND_NS: i64 = 1_000_000_000;
const MINUTE_NS: i64 = 60 * SECOND_NS;
const HOUR_NS: i64 = 60 * MINUTE_NS;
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

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos() as i64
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
            .env("PULSUS_DISCOVER_LOG_LEVELS", "false")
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

const ONLY: [(&str, &str); 1] = [("X-Pulsus-Explain", "only")];

// -- the fixture ----------------------------------------------------------

/// The fixture's streams: `(tenant, app, level)`.
const STREAMS: [(&str, &str, &str); 4] = [
    ("la914", "api", "info"),
    ("la914", "api", "error"),
    ("la914", "web", "debug"),
    ("lb914", "api", "warn"),
];

/// Pushes one line every 10 s over the 10 minutes before `now`.
fn load_fixture(port: u16, now: i64) {
    for tenant in ["la914", "lb914"] {
        let streams: Vec<Value> = STREAMS
            .iter()
            .filter(|(t, _, _)| *t == tenant)
            .map(|(_, app, level)| {
                let values: Vec<Value> = (0..60)
                    .map(|k| {
                        let ns = now - 10 * MINUTE_NS + k * 10 * SECOND_NS;
                        serde_json::json!([ns.to_string(), format!("{app} {level} line {k}")])
                    })
                    .collect();
                serde_json::json!({
                    "stream": {"app": app, "level": level},
                    "values": values,
                })
            })
            .collect();
        let body = serde_json::to_vec(&serde_json::json!({ "streams": streams })).expect("json");
        let r = http(
            port,
            "POST",
            "/loki/api/v1/push",
            &[
                ("Content-Type", "application/json"),
                ("X-Scope-OrgID", tenant),
            ],
            &body,
        );
        assert!(r.status / 100 == 2, "push: {} {}", r.status, r.body);
    }
}

/// The number of streams a plain `query_range` of `{app="api"}` answers.
fn api_streams(s: &Server, tenant: &str, window: &str) -> usize {
    let path = format!(
        "/api/logs/v1/query_range?query={}&{window}",
        encode(r#"{app="api"}"#)
    );
    let r = s.get(tenant, &path, &[]);
    if r.status != 200 {
        return 0;
    }
    r.json()["data"]["result"].as_array().map_or(0, Vec::len)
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

// -- the case -------------------------------------------------------------

/// G1 to G18: each explain-only answer lists the statements its plain run
/// sends first, and sends none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_only_lists_what_the_plain_run_sends_first_and_sends_nothing() {
    skip_unless_live!();
    let port: u16 = 31_924;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_logql_explain_only_it")).await;
    let s = Server::spawn(port, &db);
    let now = now_ns();
    load_fixture(s.port, now);
    let window = format!("start={}&end={}", now - HOUR_NS, now);
    let (ws, we) = ((now - HOUR_NS).to_string(), now.to_string());
    let deadline = Instant::now() + Duration::from_secs(60);
    while api_streams(&s, "la914", &window) != 2 || api_streams(&s, "lb914", &window) != 1 {
        assert!(
            Instant::now() < deadline,
            "the fixture never became readable"
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    let q = |query: &str| encode(query);
    // Every explain-only answer, for G10.
    let mut answered: Vec<(&str, Resp)> = Vec::new();

    // G1.
    let path1 = format!(
        "/api/logs/v1/query_range?query={}&{window}",
        q(r#"{app="api"}"#)
    );
    let g1 = s.get("la914", &path1, &ONLY);
    let e1 = explain_of(g1.status, &g1.body);
    let p1 = s.get("la914", &path1, &[]);
    assert_eq!(p1.status, 200, "{}", p1.body);
    let plain1 = plain_statements(&db, &p1.id()).await;
    let listed1 = listed(&e1);
    check_s("G1", &listed1, &g1.id(), &plain1, &p1.id(), 1);
    assert_eq!(plain1.len(), 3, "G1's plain run: {plain1:?}");
    assert_eq!(e1["stages"][0]["name"], "stage1_stream_resolution", "{e1}");
    assert_eq!(
        e1["stages"][0]["sql"].as_str(),
        Some(listed1[0].sql.as_str())
    );
    assert_eq!(undetermined(&e1), [STOPPED], "{e1}");
    assert_eq!(e1["result_type"], "streams", "{e1}");
    assert!(
        listed1[0].sql.contains("org_id = 'la914'"),
        "{}",
        listed1[0].sql
    );
    assert!(!listed1[0].sql.contains("'lb914'"), "{}", listed1[0].sql);
    let p1_id = p1.id();
    answered.push(("G1", g1));

    // G2.
    let g2 = s.get("lb914", &path1, &ONLY);
    let e2 = explain_of(g2.status, &g2.body);
    let p2 = s.get("lb914", &path1, &[]);
    let plain2 = plain_statements(&db, &p2.id()).await;
    let listed2 = listed(&e2);
    check_s("G2", &listed2, &g2.id(), &plain2, &p2.id(), 1);
    assert!(listed2[0].sql.contains("'lb914'"), "{}", listed2[0].sql);
    assert!(!listed2[0].sql.contains("'la914'"), "{}", listed2[0].sql);
    answered.push(("G2", g2));

    // G3.
    let form3 = [
        ("query", r#"sum(count_over_time({app="api"}[5m]))"#),
        ("time", we.as_str()),
    ];
    let g3 = s.post_form("la914", "/loki/api/v1/query", &form3, &ONLY);
    let e3 = explain_of(g3.status, &g3.body);
    let p3 = s.post_form("la914", "/loki/api/v1/query", &form3, &[]);
    assert_eq!(p3.status, 200, "{}", p3.body);
    let plain3 = plain_statements(&db, &p3.id()).await;
    check_s("G3", &listed(&e3), &g3.id(), &plain3, &p3.id(), 1);
    assert_eq!(plain3.len(), 1, "G3's plain run: {plain3:?}");
    assert_eq!(stage_names(&e3), ["metric_read"], "{e3}");
    assert_eq!(undetermined(&e3), Vec::<String>::new(), "{e3}");
    assert_eq!(e3["result_type"], "vector", "{e3}");
    assert!(!e3["routing"].is_null(), "{e3}");
    answered.push(("G3", g3));

    // G4.
    let path4 = format!("/api/logs/v1/labels?{window}");
    let g4 = s.get("la914", &path4, &ONLY);
    let e4 = explain_of(g4.status, &g4.body);
    let p4 = s.get("la914", &path4, &[]);
    assert_eq!(p4.status, 200, "{}", p4.body);
    let plain4 = plain_statements(&db, &p4.id()).await;
    check_s("G4", &listed(&e4), &g4.id(), &plain4, &p4.id(), 1);
    assert_eq!(plain4.len(), 1, "G4's plain run: {plain4:?}");
    assert_eq!(undetermined(&e4), Vec::<String>::new(), "{e4}");
    answered.push(("G4", g4));

    // G5.
    let path5 = format!(
        "/loki/api/v1/label/level/values?query={}&{window}",
        q(r#"{app="api"}"#)
    );
    let g5 = s.get("la914", &path5, &ONLY);
    let e5 = explain_of(g5.status, &g5.body);
    let p5 = s.get("la914", &path5, &[]);
    assert_eq!(p5.status, 200, "{}", p5.body);
    let values5 = p5.json()["data"].clone();
    for (v, present) in [("info", true), ("error", true), ("debug", false)] {
        assert_eq!(
            values5.as_array().expect("data").iter().any(|x| x == v),
            present,
            "G5: {v} in {values5}"
        );
    }
    let plain5 = plain_statements(&db, &p5.id()).await;
    check_s("G5", &listed(&e5), &g5.id(), &plain5, &p5.id(), 1);
    assert_eq!(plain5.len(), 1, "G5's plain run: {plain5:?}");
    answered.push(("G5", g5));

    // G6.
    let path6 = format!(
        "/api/logs/v1/series?match[]={}&match[]={}&{window}",
        q(r#"{app="api"}"#),
        q(r#"{app="web"}"#)
    );
    let g6 = s.get("la914", &path6, &ONLY);
    let e6 = explain_of(g6.status, &g6.body);
    let p6 = s.get("la914", &path6, &[]);
    assert_eq!(p6.status, 200, "{}", p6.body);
    let plain6 = plain_statements(&db, &p6.id()).await;
    check_s("G6", &listed(&e6), &g6.id(), &plain6, &p6.id(), 2);
    assert_eq!(plain6.len(), 4, "G6's plain run: {plain6:?}");
    assert_eq!(undetermined(&e6), [STOPPED], "{e6}");
    answered.push(("G6", g6));

    // G17: a malformed variants tail is answered as without the header.
    let bad = r#"variants(sum_over_time({app="api"} | logfmt | unwrap v | lbl=~"(" [5m])) of ({app="api"} | logfmt [5m])"#;
    let path17 = format!("/api/logs/v1/query_range?query={}&{window}", q(bad));
    let g17 = s.get("la914", &path17, &ONLY);
    let p17 = s.get("la914", &path17, &[]);
    assert_eq!(p17.status, 400, "{}", p17.body);
    assert_eq!((g17.status, &g17.body), (p17.status, &p17.body));
    assert_eq!(rows_of(&db, &g17.id()).await, 0, "G17 sent a statement");

    // G18: the left operand withheld, the right a malformed variants tail:
    // answered as without the header.
    let mixed = r#"sum(count_over_time({app="api"}[5m])) / variants(sum_over_time({app="api"} | logfmt | unwrap v | lbl=~"(" [5m])) of ({app="api"} | logfmt [5m])"#;
    let path18 = format!("/api/logs/v1/query_range?query={}&{window}", q(mixed));
    let g18 = s.get("la914", &path18, &ONLY);
    let p18 = s.get("la914", &path18, &[]);
    assert_eq!(p18.status, 400, "{}", p18.body);
    assert_eq!((g18.status, &g18.body), (p18.status, &p18.body));
    assert_eq!(rows_of(&db, &g18.id()).await, 0, "G18 sent a statement");

    // G7.
    let path7 = format!(
        "/loki/api/v1/index/stats?query={}&{window}",
        q(r#"{app="api"}"#)
    );
    let g7 = s.get("la914", &path7, &ONLY);
    let e7 = explain_of(g7.status, &g7.body);
    let p7 = s.get("la914", &path7, &[]);
    assert_eq!(p7.status, 200, "{}", p7.body);
    let plain7 = plain_statements(&db, &p7.id()).await;
    check_s("G7", &listed(&e7), &g7.id(), &plain7, &p7.id(), 1);
    assert_eq!(plain7.len(), 2, "G7's plain run: {plain7:?}");
    assert_eq!(undetermined(&e7), [STOPPED], "{e7}");
    assert_eq!(e7["result_type"], "stats", "{e7}");
    answered.push(("G7", g7));

    // G8.
    let path8 = format!("/api/logs/v1/detected_labels?{window}");
    let g8 = s.get("la914", &path8, &ONLY);
    let e8 = explain_of(g8.status, &g8.body);
    let p8 = s.get("la914", &path8, &[]);
    assert_eq!(p8.status, 200, "{}", p8.body);
    let plain8 = plain_statements(&db, &p8.id()).await;
    check_s("G8", &listed(&e8), &g8.id(), &plain8, &p8.id(), 1);
    assert_eq!(plain8.len(), 1, "G8's plain run: {plain8:?}");
    answered.push(("G8", g8));

    // G9 (control): a parse error is answered as without the header.
    let path9 = format!(
        "/api/logs/v1/query_range?query={}&{window}",
        q(r#"{app="api""#)
    );
    let g9 = s.get("la914", &path9, &ONLY);
    let p9 = s.get("la914", &path9, &[]);
    assert_eq!((g9.status, &g9.body), (p9.status, &p9.body));

    // G12: an instant ratio lists both sides.
    let ratio = r#"sum(count_over_time({app="api",level="error"}[5m])) / sum(count_over_time({app="api"}[5m]))"#;
    let path12 = format!("/api/logs/v1/query?query={}&time={we}", q(ratio));
    let g12 = s.get("la914", &path12, &ONLY);
    let e12 = explain_of(g12.status, &g12.body);
    let p12 = s.get("la914", &path12, &[]);
    assert_eq!(p12.status, 200, "{}", p12.body);
    let plain12 = plain_statements(&db, &p12.id()).await;
    check_s("G12", &listed(&e12), &g12.id(), &plain12, &p12.id(), 2);
    assert_eq!(plain12.len(), 2, "G12's plain run: {plain12:?}");
    assert_eq!(undetermined(&e12), Vec::<String>::new(), "{e12}");
    answered.push(("G12", g12));

    // G13 to G16: a route whose first statement is stage 1.
    let selector = q(r#"{app="api"}"#);
    let cases: [(&str, &str, bool); 4] = [
        ("G13", "/api/logs/v1/volume", false),
        ("G14", "/loki/api/v1/patterns", false),
        ("G15", "/api/logs/v1/detected_fields", false),
        ("G16", "/loki/api/v1/detected_field/level/values", true),
    ];
    for (what, route, post) in cases {
        let (g, p) = if post {
            let form = [
                ("query", r#"{app="api"}"#),
                ("start", ws.as_str()),
                ("end", we.as_str()),
            ];
            (
                s.post_form("la914", route, &form, &ONLY),
                s.post_form("la914", route, &form, &[]),
            )
        } else {
            let path = format!("{route}?query={selector}&{window}");
            (s.get("la914", &path, &ONLY), s.get("la914", &path, &[]))
        };
        let e = explain_of(g.status, &g.body);
        assert_eq!(p.status, 200, "{what}: {}", p.body);
        let plain = plain_statements(&db, &p.id()).await;
        check_s(what, &listed(&e), &g.id(), &plain, &p.id(), 1);
        assert!(plain.len() >= 2, "{what}'s plain run: {plain:?}");
        assert_eq!(
            e["stages"][0]["name"], "stage1_stream_resolution",
            "{what}: {e}"
        );
        assert_eq!(undetermined(&e), [STOPPED], "{what}: {e}");
        answered.push((what, g));
    }

    // G10: none of them sent a statement; a plain run did.
    for (what, r) in &answered {
        explain_of(r.status, &r.body);
        assert_eq!(rows_of(&db, &r.id()).await, 0, "{what} sent a statement");
    }
    assert!(rows_of(&db, &p1_id).await >= 3, "G1's plain run");
}
