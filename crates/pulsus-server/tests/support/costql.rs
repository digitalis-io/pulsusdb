//! What the two suites of the cost routes share (issue #1043): one HTTP
//! exchange, a spawned server, the bodies they send and the rows they read.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};

pub const SOURCES: &str = "/api/v1/cost/sources";

pub struct Reply {
    pub status: u16,
    pub query_id: String,
    pub body: String,
}

impl Reply {
    /// The value of the answer's `registered_at`.
    pub fn registered_at(&self) -> String {
        let body: serde_json::Value = serde_json::from_str(&self.body).expect("a JSON answer");
        let at = body["registered_at"].as_str().expect("registered_at");
        chrono::DateTime::parse_from_rfc3339(at).expect("an RFC 3339 time");
        assert!(at.len() == 24 && at.ends_with('Z'), "{at}");
        at.to_owned()
    }
}

/// Sends a request and leaves the connection open for its answer.
pub fn send(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect to pulsusdb");
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .expect("a read timeout");
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    stream.write_all(request.as_bytes()).expect("send");
    stream
}

/// One exchange. The cost routes' answers carry a `Content-Length`.
pub fn call(port: u16, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> Reply {
    let mut answer = Vec::new();
    send(port, method, path, headers, body)
        .read_to_end(&mut answer)
        .expect("read the answer");
    let answer = String::from_utf8(answer).expect("a UTF-8 answer");
    let (head, body) = answer.split_once("\r\n\r\n").expect("a header block");
    let held = |wanted: &str| {
        head.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map_or("", |(_, value)| value.trim())
            .to_owned()
    };
    assert_eq!(held("transfer-encoding"), "", "{method} {path}: {head}");
    Reply {
        status: head
            .split_whitespace()
            .nth(1)
            .and_then(|status| status.parse().ok())
            .expect("a status line"),
        query_id: held("x-pulsus-query-id"),
        body: body.to_owned(),
    }
}

pub struct Server {
    child: Child,
    pub port: u16,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    /// A PulsusDB on `port`, once it is ready.
    pub fn spawn(port: u16, env: &[(&str, &str)]) -> Self {
        let child = Command::new(env!("CARGO_BIN_EXE_pulsusdb"))
            .env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .envs(env.iter().copied())
            .spawn()
            .expect("spawn pulsusdb");
        let server = Server { child, port };
        let deadline = Instant::now() + Duration::from_secs(60);
        while !server.is_ready() {
            assert!(Instant::now() < deadline, "port {port}: never ready");
            std::thread::sleep(Duration::from_millis(100));
        }
        server
    }

    fn is_ready(&self) -> bool {
        TcpStream::connect(("127.0.0.1", self.port)).is_ok()
            && call(self.port, "GET", "/ready", &[], "").status == 200
    }

    pub fn register(&self, tenant: &str, body: &str) -> Reply {
        call(
            self.port,
            "POST",
            SOURCES,
            &[("x-scope-orgid", tenant)],
            body,
        )
    }
}

/// A manifest's path.
pub fn manifest_path(source_id: &str, version: u64) -> String {
    format!("{SOURCES}/{source_id}/manifests/{version}")
}

/// A manifest of `version`, its content told apart by `elements`.
pub fn manifest(version: u64, elements: &str) -> String {
    format!(
        r#"{{"mapping_version":{version},"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":[{elements}]}}"#
    )
}

/// A registration of `source_id`, its content told apart by `within_hours`.
pub fn source(source_id: &str, within_hours: u32) -> String {
    format!(
        r#"{{"source_id":"{source_id}","account_scope":["01AB-23CD"],"expected_coverage":{{"datasets":["CostAndUsage"],"within_hours":{within_hours}}}}}"#
    )
}

pub async fn run(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::NonIdempotent)
        .await
        .unwrap_or_else(|failure| panic!("{sql}: {failure}"));
}

/// The first column of `sql`'s rows, which is to be a text named `s`.
pub async fn texts(client: &ChClient, sql: &str) -> Vec<String> {
    client
        .query_strings(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|failure| panic!("{sql}: {failure}"))
}

/// The bodies one server holds for a source: one a row.
pub async fn stored(
    client: &ChClient,
    database: &str,
    tenant: &str,
    source_id: &str,
) -> Vec<String> {
    let sql = format!(
        "SELECT content AS s FROM {database}.cost_sources \
         WHERE tenant_id = '{tenant}' AND source_id = '{source_id}'"
    );
    texts(client, &sql).await
}
