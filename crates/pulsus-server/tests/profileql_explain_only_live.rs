//! Issue #914 part 5: `X-Pulsus-Explain: only` on the profile read
//! routes, live. One `pulsusdb` process in mode `all`, with the root Connect
//! prefix on, over one database. Each explain-only request is checked
//! against the same request sent without the header (its "plain run"): the
//! statement it lists is the one the plain run sent, read from
//! `system.query_log` by the plain run's `X-Pulsus-Query-Id` (check S), and
//! no statement carries the explain-only request's own id (F7).
//!
//! Fixture: profile type `process_cpu:cpu:nanoseconds:cpu:nanoseconds`,
//! one entry 15 minutes back per series: `pa914` services `a` and `b`,
//! `pb914` service `c`.
//!
//! Gated by `PULSUS_TEST_CLICKHOUSE=1`:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test profileql_explain_only_live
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
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use serde_json::Value;

const CPU: &str = "process_cpu:cpu:nanoseconds:cpu:nanoseconds";
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 24 * HOUR_MS;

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

    /// A Connect JSON call on `path` as `tenant`, with `headers`.
    fn connect(&self, tenant: &str, path: &str, body: &str, headers: &[(&str, &str)]) -> Resp {
        let mut all = vec![
            ("X-Scope-OrgID", tenant),
            ("Content-Type", "application/json"),
        ];
        all.extend_from_slice(headers);
        http(self.port, "POST", path, &all, body.as_bytes())
    }

    /// `GET path` as `tenant`, with `headers`.
    fn get(&self, tenant: &str, path: &str, headers: &[(&str, &str)]) -> Resp {
        let mut all = vec![("X-Scope-OrgID", tenant)];
        all.extend_from_slice(headers);
        http(self.port, "GET", path, &all, b"")
    }
}

const ONLY: [(&str, &str); 1] = [("X-Pulsus-Explain", "only")];

// -- the fixture ----------------------------------------------------------

/// `(tenant, service, fingerprint)`.
const SERIES: [(&str, &str, u128); 3] = [
    ("pa914", "a", 914_001),
    ("pa914", "b", 914_002),
    ("pb914", "c", 914_003),
];

/// The landing insert: per series one kind-2 row (its labels) and one
/// kind-3 row (its entry) at `at_ms`.
fn fixture_sql(at_ms: i64, now: i64) -> String {
    let parts: Vec<&str> = CPU.split(':').collect();
    let mut values = Vec::new();
    for (org, service, fp) in SERIES {
        let ts = at_ms * 1_000_000;
        let labels = serde_json::json!({
            "__name__": parts[0],
            "__type__": parts[1],
            "__unit__": parts[2],
            "__period_type__": parts[3],
            "__period_unit__": parts[4],
            "__profile_type__": CPU,
            "__service_name__": service,
            "service_name": service,
        })
        .to_string();
        values.push(format!(
            "('{org}', {now}, 2, '{CPU}', '{service}', {fp}, {ts}, '{labels}', \
             '00000000-0000-0000-0000-000000000000', 0)"
        ));
        values.push(format!(
            "('{org}', {now}, 3, '{CPU}', '{service}', {fp}, {ts}, '', \
             '0190f5a4-1b7e-7cc0-8000-000000000001', 10)"
        ));
    }
    format!(
        "INSERT INTO profile_landing \
         (org_id, received_ms, kind, type_id, service, fingerprint, timestamp_ns, labels, \
         profile_id, value) VALUES {}",
        values.join(", ")
    )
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

/// A Connect error answer: `status` and `code`.
fn assert_error(what: &str, r: &Resp, status: u16, code: &str) {
    assert_eq!(r.status, status, "{what}: {}", r.body);
    assert_eq!(r.json()["code"], code, "{what}: {}", r.body);
}

/// Check S, as its callers call it, reads `false` as `0` for a boolean
/// setting only: a byte count listed `false` and logged `0` fails it.
#[test]
fn check_s_reads_booleans_for_boolean_settings_only() {
    let run = |key: &str| {
        let listed = [explain_only::Listed {
            sql: "SELECT 1".to_string(),
            settings: vec![
                (key.to_string(), "false".to_string()),
                ("log_comment".to_string(), "only".to_string()),
            ],
        }];
        let plain = [explain_only::Logged {
            query: "SELECT 1".to_string(),
            settings: [
                (key.to_string(), "0".to_string()),
                ("log_comment".to_string(), "plain".to_string()),
            ]
            .into_iter()
            .collect(),
        }];
        std::panic::catch_unwind(|| check_s(key, &listed, "only", &plain, "plain", 1)).is_ok()
    };
    assert!(run("query_plan_join_swap_table"), "a boolean setting");
    assert!(
        !run("max_bytes_before_external_group_by"),
        "a byte count listed false and logged 0"
    );
}

// -- the case -------------------------------------------------------------

/// F1 to F10: each explain-only answer lists the statement its plain run
/// sends, and sends none itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_only_lists_what_the_plain_run_sends_and_sends_nothing() {
    skip_unless_live!();
    let port: u16 = 31_926;
    let db =
        live_db::ScopedDb::fresh(pulsus_testkit::test_db("pulsus_profileql_explain_only_it")).await;
    let s = Server::spawn(port, &db);
    let now = now_ms();
    let client = ChClient::new(live_db::conn_config(db.name()))
        .await
        .expect("connect");
    client
        .execute(
            &fixture_sql(now - 15 * 60_000, now),
            &QuerySettings::new(),
            Idempotency::NonIdempotent,
        )
        .await
        .expect("the fixture");
    // One clock read: every pair carries the same window.
    let (w0, w1) = (now - HOUR_MS, now);
    let window = format!(r#""start":{w0},"end":{w1}"#);
    let get_window = format!("from={w0}&until={w1}");
    // Every explain-only answer, for F7: `(what, response, succeeded)`.
    let mut answered: Vec<(&str, Resp)> = Vec::new();

    // F1.
    let labels = "/api/profiles/v1/querier.v1.QuerierService/LabelNames";
    let body1 = format!("{{{window}}}");
    let f1 = s.connect("pa914", labels, &body1, &ONLY);
    let e1 = explain_of(f1.status, &f1.body);
    let p1 = s.connect("pa914", labels, &body1, &[]);
    assert_eq!(p1.status, 200, "{}", p1.body);
    let plain1 = plain_statements(&db, &p1.id()).await;
    let listed1 = listed(&e1);
    check_s("F1", &listed1, &f1.id(), &plain1, &p1.id(), 1);
    assert_eq!(plain1.len(), 1, "F1's plain run: {plain1:?}");
    one_stage("F1", &e1, "catalogue");
    assert_eq!(undetermined(&e1), Vec::<String>::new(), "{e1}");
    assert_eq!(e1["result_type"], "catalogue", "{e1}");
    assert!(
        listed1[0].sql.contains("org_id = 'pa914'"),
        "{}",
        listed1[0].sql
    );
    assert!(!listed1[0].sql.contains("'pb914'"), "{}", listed1[0].sql);
    let p1_id = p1.id();
    answered.push(("F1", f1));

    // F2.
    let path2 = format!("/api/profiles/v1/labels?{get_window}");
    let f2 = s.get("pb914", &path2, &ONLY);
    let e2 = explain_of(f2.status, &f2.body);
    let p2 = s.get("pb914", &path2, &[]);
    assert_eq!(p2.status, 200, "{}", p2.body);
    let plain2 = plain_statements(&db, &p2.id()).await;
    let listed2 = listed(&e2);
    check_s("F2", &listed2, &f2.id(), &plain2, &p2.id(), 1);
    assert_eq!(plain2.len(), 1, "F2's plain run: {plain2:?}");
    assert!(listed2[0].sql.contains("'pb914'"), "{}", listed2[0].sql);
    assert!(!listed2[0].sql.contains("'pa914'"), "{}", listed2[0].sql);
    answered.push(("F2", f2));

    // F3: the root Connect prefix.
    let merge = "/querier.v1.QuerierService/SelectMergeStacktraces";
    let body3 = format!(r#"{{"profileTypeID":"{CPU}","labelSelector":"{{}}",{window}}}"#);
    let f3 = s.connect("pa914", merge, &body3, &ONLY);
    let e3 = explain_of(f3.status, &f3.body);
    assert_eq!(f3.header("content-type"), Some("application/json"), "F3");
    let p3 = s.connect("pa914", merge, &body3, &[]);
    assert_eq!(p3.status, 200, "{}", p3.body);
    let plain3 = plain_statements(&db, &p3.id()).await;
    let listed3 = listed(&e3);
    check_s("F3", &listed3, &f3.id(), &plain3, &p3.id(), 1);
    assert_eq!(plain3.len(), 1, "F3's plain run: {plain3:?}");
    one_stage("F3", &e3, "merge");
    answered.push(("F3", f3));

    // F4.
    let path4 = format!(
        "/api/profiles/v1/render?query={}&{get_window}",
        encode(&format!(r#"{CPU}{{service_name="a"}}"#))
    );
    let f4 = s.get("pa914", &path4, &ONLY);
    let e4 = explain_of(f4.status, &f4.body);
    let p4 = s.get("pa914", &path4, &[]);
    assert_eq!(p4.status, 200, "{}", p4.body);
    let plain4 = plain_statements(&db, &p4.id()).await;
    let listed4 = listed(&e4);
    check_s("F4", &listed4, &f4.id(), &plain4, &p4.id(), 1);
    assert_eq!(plain4.len(), 1, "F4's plain run: {plain4:?}");
    one_stage("F4", &e4, "render");
    assert!(
        listed4[0].sql.contains("service = 'a'"),
        "{}",
        listed4[0].sql
    );
    answered.push(("F4", f4));

    // F5: a window before the lookback limit reads nothing.
    let body5 = format!(
        r#"{{"profileTypeID":"{CPU}","labelSelector":"{{}}","start":{},"end":{}}}"#,
        now - 9 * DAY_MS,
        now - 8 * DAY_MS
    );
    let f5 = s.connect("pa914", merge, &body5, &ONLY);
    let e5 = explain_of(f5.status, &f5.body);
    assert_eq!(e5["statements"], serde_json::json!([]), "{e5}");
    assert_eq!(e5["stages"], serde_json::json!([]), "{e5}");
    let p5 = s.connect("pa914", merge, &body5, &[]);
    assert_eq!(p5.status, 200, "{}", p5.body);
    assert_eq!(
        rows_of(&db, &p5.id()).await,
        0,
        "F5's plain run sends nothing"
    );
    answered.push(("F5", f5));

    // F6: AnalyzeQuery on both prefixes reads nothing; a decode error is
    // answered as without the header.
    for (what, path) in [
        (
            "F6",
            "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
        ),
        ("F6 root", "/querier.v1.QuerierService/AnalyzeQuery"),
    ] {
        let f = s.connect("pa914", path, "{}", &ONLY);
        let e = explain_of(f.status, &f.body);
        assert_eq!(e["statements"], serde_json::json!([]), "{what}: {e}");
        assert_eq!(e["stages"], serde_json::json!([]), "{what}: {e}");
        assert_eq!(e["result_type"], "analyze_query", "{what}: {e}");
        let p = s.connect("pa914", path, "{}", &[]);
        assert_eq!(p.status, 200, "{what}: {}", p.body);
        assert_eq!(
            rows_of(&db, &p.id()).await,
            0,
            "{what}'s plain run sends nothing"
        );
        answered.push((what, f));
        let bad = s.connect("pa914", path, "{", &ONLY);
        assert_error(what, &bad, 400, "invalid_argument");
        let bad_plain = s.connect("pa914", path, "{", &[]);
        assert_eq!((bad.status, &bad.body), (bad_plain.status, &bad_plain.body));
        answered.push((what, bad));
    }

    // F8 (control): a decode error on F1's method.
    let f8 = s.connect("pa914", labels, "{", &ONLY);
    assert_error("F8", &f8, 400, "invalid_argument");
    let p8 = s.connect("pa914", labels, "{", &[]);
    assert_eq!((f8.status, &f8.body), (p8.status, &p8.body));

    // F9: the binary codec's request is answered in JSON.
    let message = pulsus_profiles_wire::querier_v1::SelectMergeStacktracesRequest {
        profile_type_id: CPU.to_string(),
        label_selector: "{}".to_string(),
        start: w0,
        end: w1,
        ..Default::default()
    };
    let f9 = http(
        s.port,
        "POST",
        merge,
        &[
            ("X-Scope-OrgID", "pa914"),
            ("Content-Type", "application/proto"),
            ("X-Pulsus-Explain", "only"),
        ],
        &prost::Message::encode_to_vec(&message),
    );
    assert_eq!(f9.header("content-type"), Some("application/json"), "F9");
    let e9 = explain_of(f9.status, &f9.body);
    let listed9 = listed(&e9);
    assert_eq!(listed9.len(), 1, "{e9}");
    assert_eq!(listed9[0].sql, listed3[0].sql, "F9: F3's statement");
    assert_eq!(rows_of(&db, &f9.id()).await, 0, "F9 sent a statement");

    // F10 (control): a writing method is refused.
    let f10 = s.connect(
        "pa914",
        "/api/profiles/v1/settings.v1.SettingsService/Set",
        "{}",
        &ONLY,
    );
    assert_eq!(
        (f10.status, f10.body.as_str()),
        (
            400,
            "X-Pulsus-Explain: only is not supported on /api/profiles/v1/settings.v1.SettingsService/Set"
        )
    );

    // F7: the successful answers are explain envelopes; none of them, nor
    // the refused decodes, sent a statement; a plain run did.
    for (what, r) in &answered {
        if r.status == 200 {
            explain_of(r.status, &r.body);
        }
        assert_eq!(rows_of(&db, &r.id()).await, 0, "{what} sent a statement");
    }
    assert!(rows_of(&db, &p1_id).await >= 1, "F1's plain run");
}
