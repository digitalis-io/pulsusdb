//! What the suites of the cost routes share (issue #1043): one HTTP
//! exchange, a spawned server, the bodies they send and the rows they read.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt::Display;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use pulsus_catalogue::canonical::sha256_hex;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings};
use pulsus_costql::focus::Version;

#[path = "../../../pulsus-costql/tests/support/bill_lines.rs"]
pub mod bill_lines;
use bill_lines::{BillLines, CHARGED, Written};

pub const SOURCES: &str = "/api/v1/cost/sources";
pub const IMPORTS: &str = "/api/v1/cost/imports";
pub const PART_SHA256: &str = "x-pulsus-part-sha256";

/// The content hashes of the agent's files `push5` and `other5`, which a
/// script outside both programs computed.
pub const PUSH5: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
pub const OTHER5: &str = "4e1d23c2401c130beae0fbe34d4e22529a5c41c1732c68fcac1c2f27c9d4f5c7";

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
    body: impl AsRef<[u8]>,
) -> TcpStream {
    let body = body.as_ref();
    let mut stream = begin(port, method, path, headers, body.len());
    stream.write_all(body).expect("send the body");
    stream
}

/// Sends the head of a request whose body of `length` bytes is to follow.
pub fn begin(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    length: usize,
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
    request.push_str(&format!("Content-Length: {length}\r\n\r\n"));
    stream.write_all(request.as_bytes()).expect("send");
    stream
}

/// One exchange.
pub fn call(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: impl AsRef<[u8]>,
) -> Reply {
    answer(send(port, method, path, headers, body))
}

/// Reads an answer. The cost routes' carry a `Content-Length`.
pub fn answer(stream: TcpStream) -> Reply {
    let (reply, encoding) = read_answer(stream);
    assert_eq!(encoding, "", "{}", reply.body);
    reply
}

/// Reads the answer of a route that may send it in chunks.
pub fn streamed(stream: TcpStream) -> Reply {
    let (reply, encoding) = read_answer(stream);
    if encoding.is_empty() {
        return reply;
    }
    let mut body = String::new();
    let mut rest = reply.body.as_str();
    while let Some((size, chunk)) = rest.split_once("\r\n") {
        let size = usize::from_str_radix(size, 16).expect("the size of a chunk");
        body.push_str(&chunk[..size]);
        rest = &chunk[size..];
        rest = rest.strip_prefix("\r\n").unwrap_or(rest);
    }
    Reply { body, ..reply }
}

/// An answer as it came, and its `Transfer-Encoding`.
fn read_answer(mut stream: TcpStream) -> (Reply, String) {
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).expect("read the answer");
    let answer = String::from_utf8(answer).expect("a UTF-8 answer");
    let (head, body) = answer.split_once("\r\n\r\n").expect("a header block");
    let held = |wanted: &str| {
        head.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case(wanted))
            .map_or("", |(_, value)| value.trim())
            .to_owned()
    };
    let reply = Reply {
        status: head
            .split_whitespace()
            .nth(1)
            .and_then(|status| status.parse().ok())
            .expect("a status line"),
        query_id: held("x-pulsus-query-id"),
        body: body.to_owned(),
    };
    (reply, held("transfer-encoding"))
}

/// One program's requests to the PulsusDB on `port`, of one language.
#[derive(Clone, Copy)]
pub struct Sender {
    pub port: u16,
    language: &'static str,
}

/// A PulsusDB. It is itself the sender of bills.
pub struct Server {
    child: Child,
    bills: Sender,
}

impl std::ops::Deref for Server {
    type Target = Sender;

    fn deref(&self) -> &Sender {
        &self.bills
    }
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
        Self::spawn_logging_to(port, env, Stdio::inherit())
    }

    /// The same, its log lines written to `log`.
    pub fn spawn_logging_to(port: u16, env: &[(&str, &str)], log: Stdio) -> Self {
        let program = option_env!("CARGO_BIN_EXE_pulsusdb");
        let child = Command::new(program.expect("the tests in `tests/` have it"))
            .env("PULSUS_HOST", "127.0.0.1")
            .env("PULSUS_PORT", port.to_string())
            .envs(env.iter().copied())
            .stdout(log)
            .spawn()
            .expect("spawn pulsusdb");
        let server = Server {
            child,
            bills: Sender {
                port,
                language: "cost",
            },
        };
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

    /// The sender of emissions.
    pub fn emissions(&self) -> Sender {
        Sender {
            language: "carbon",
            ..self.bills
        }
    }

    pub fn register_manifest(&self, tenant: &str, source_id: &str, version: u64) -> Reply {
        let body = agent_manifest(version).to_string();
        self.put_manifest(tenant, source_id, version, &body)
    }

    /// Registers the source `gcp-main` and its manifest 1 for `tenant`.
    pub fn with_source(&self, tenant: &str) {
        let reply = self.register(tenant, &source("gcp-main", 24));
        assert_eq!(reply.status, 201, "{}", reply.body);
        let reply = self.register_manifest(tenant, "gcp-main", 1);
        assert_eq!(reply.status, 201, "{}", reply.body);
    }
}

impl Sender {
    fn sources_path(&self) -> String {
        format!("/api/v1/{}/sources", self.language)
    }

    fn imports_path(&self) -> String {
        format!("/api/v1/{}/imports", self.language)
    }

    /// One request without another header.
    pub fn ask(&self, tenant: &str, method: &str, path: &str, body: impl AsRef<[u8]>) -> Reply {
        call(self.port, method, path, &[("x-scope-orgid", tenant)], body)
    }

    pub fn register(&self, tenant: &str, body: &str) -> Reply {
        self.ask(tenant, "POST", &self.sources_path(), body)
    }

    /// Creates an import of `gcp-main`.
    pub fn create(&self, tenant: &str, delivery: &serde_json::Value) -> Reply {
        self.create_of(tenant, "gcp-main", delivery)
    }

    pub fn create_of(&self, tenant: &str, source_id: &str, delivery: &serde_json::Value) -> Reply {
        let path = format!("{}/{source_id}/imports", self.sources_path());
        self.ask(tenant, "POST", &path, delivery.to_string())
    }

    /// Sends a part with the SHA-256 it has.
    pub fn part(&self, tenant: &str, import: &str, part: impl Display, file: &[u8]) -> Reply {
        self.part_named(tenant, import, part, file, &sha256_hex(file))
    }

    /// Sends a part with this SHA-256.
    pub fn part_named(
        &self,
        tenant: &str,
        import: &str,
        part: impl Display,
        file: &[u8],
        sha256: &str,
    ) -> Reply {
        answer(self.begin_part(tenant, import, part, file, sha256, file.len()))
    }

    /// Sends the first `sent` bytes of a part.
    pub fn begin_part(
        &self,
        tenant: &str,
        import: &str,
        part: impl Display,
        file: &[u8],
        sha256: &str,
        sent: usize,
    ) -> TcpStream {
        let path = format!("{}/{import}/parts/{part}", self.imports_path());
        let headers = [("x-scope-orgid", tenant), (PART_SHA256, sha256)];
        let mut stream = begin(self.port, "PUT", &path, &headers, file.len());
        stream.write_all(&file[..sent]).expect("send the body");
        stream
    }

    pub fn commit(&self, tenant: &str, import: &str) -> Reply {
        let path = format!("{}/{import}/commit", self.imports_path());
        self.ask(tenant, "POST", &path, "")
    }

    /// The import once its check has ended, which is waited for 10 s.
    pub fn checked(&self, tenant: &str, import: &str) -> Reply {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let reply = self.import(tenant, import);
            let is_waiting = reply.body.contains(r#""state":"committed""#);
            if !is_waiting || Instant::now() > deadline {
                return reply;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The import once nothing more becomes of it by itself, which is waited
    /// for 30 s.
    pub fn ended(&self, tenant: &str, import: &str) -> Reply {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let reply = self.import(tenant, import);
            let is_under_way = ["committed", "validated"]
                .iter()
                .any(|state| reply.body.contains(&format!(r#""state":"{state}""#)));
            if !is_under_way || Instant::now() > deadline {
                return reply;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    pub fn import(&self, tenant: &str, import: &str) -> Reply {
        let path = format!("{}/{import}", self.imports_path());
        self.ask(tenant, "GET", &path, "")
    }

    pub fn replay(&self, tenant: &str, import: &str) -> Reply {
        let path = format!("{}/{import}/replay", self.imports_path());
        self.ask(tenant, "POST", &path, "")
    }

    pub fn put_manifest(&self, tenant: &str, source_id: &str, version: u64, body: &str) -> Reply {
        let path = format!("{}/{source_id}/manifests/{version}", self.sources_path());
        self.ask(tenant, "PUT", &path, body)
    }

    pub fn sources(&self, tenant: &str) -> Reply {
        self.ask(tenant, "GET", &self.sources_path(), "")
    }

    /// The `health.import_state` of each of the tenant's sources.
    pub fn health(&self, tenant: &str) -> Vec<(String, String)> {
        let reply = self.sources(tenant);
        assert_eq!(reply.status, 200, "{}", reply.body);
        let body: serde_json::Value = serde_json::from_str(&reply.body).expect("a JSON answer");
        let text = |value: &serde_json::Value| value.as_str().expect("a text").to_owned();
        body["sources"]
            .as_array()
            .expect("the sources")
            .iter()
            .map(|source| {
                let state = &source["health"]["import_state"];
                (text(&source["source_id"]), text(state))
            })
            .collect()
    }
}

/// A server whose log lines go to a file, which is removed with this.
pub struct Logged {
    pub server: Server,
    path: PathBuf,
}

impl Logged {
    pub fn spawn(port: u16, env: &[(&str, &str)]) -> Logged {
        // The unit tests, which build this file too, have no such directory.
        let directory = option_env!("CARGO_TARGET_TMPDIR");
        let path = directory
            .map_or_else(std::env::temp_dir, PathBuf::from)
            .join(format!("log-{port}-{}.log", std::process::id()));
        let log = std::fs::File::create(&path).expect("the log");
        Logged {
            server: Server::spawn_logging_to(port, env, log.into()),
            path,
        }
    }

    /// Its lines so far, without their colours.
    pub fn lines(&self) -> Vec<String> {
        let log = std::fs::read_to_string(&self.path).expect("the log");
        log.lines().map(plain).collect()
    }

    /// What is said with `sentence` of `import` where it ended in `outcome`,
    /// after the level and without the time that the work took. Waits for it,
    /// for 10 s. Two requests can check the same import, and then say the
    /// same; a second try to publish it ends in another outcome.
    pub fn said_of(&self, import: &str, sentence: &str, outcome: &str) -> String {
        let outcome = format!("outcome={outcome}");
        let is_of_it = |line: &String| {
            line.contains(sentence)
                && line.contains(import)
                && line.split(' ').any(|word| word == outcome)
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut lines = loop {
            let mut lines = self.lines();
            lines.retain(is_of_it);
            if !lines.is_empty() {
                break lines;
            }
            assert!(
                Instant::now() < deadline,
                "{import}: no line {sentence}, {outcome}"
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        for line in &mut lines {
            let (_, said) = line.split_once("INFO ").expect("its level");
            *line = without_the_time(said);
        }
        lines.dedup();
        assert_eq!(lines.len(), 1, "{lines:#?}");
        lines.remove(0)
    }
}

/// `line` without how long the work took, which is a number.
fn without_the_time(line: &str) -> String {
    let is_kept = |word: &&str| {
        let took = word
            .strip_prefix("took_ms=")
            .or(word.strip_prefix("milliseconds="));
        assert!(
            took.is_none_or(|took| took.parse::<u64>().is_ok()),
            "{line}"
        );
        took.is_none()
    };
    line.split(' ')
        .filter(is_kept)
        .collect::<Vec<_>>()
        .join(" ")
}

impl Drop for Logged {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// A line of a log without its colours.
pub fn plain(line: &str) -> String {
    let mut line = line.to_owned();
    for code in [
        "\u{1b}[0m",
        "\u{1b}[2m",
        "\u{1b}[3m",
        "\u{1b}[32m",
        "\u{1b}[33m",
    ] {
        line = line.replace(code, "");
    }
    line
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

/// What the numbers of the cost agent's sequences are.
pub const AGENT_ELEMENTS: &str = r#""mapping_version","export_time_us","row_count""#;

/// What its scopes name: it sends a bill by day.
pub const BY_DAY: [&str; 3] = ["BillingAccountId", "invoice_month", "ChargePeriodStart"];

/// The manifest of `version` that the cost agent sends.
pub fn agent_manifest(version: u64) -> serde_json::Value {
    let text = manifest(version, AGENT_ELEMENTS);
    let manifest: serde_json::Value = serde_json::from_str(&text).expect("a manifest");
    with(&manifest, serde_json::json!({ "scope_keys": BY_DAY }))
}

/// A registration of `source_id` for the accounts of the agent's files, its
/// content told apart by `within_hours`.
pub fn source(source_id: &str, within_hours: u32) -> String {
    format!(
        r#"{{"source_id":"{source_id}","account_scope":["A","B"],"expected_coverage":{{"datasets":["CostAndUsage"],"within_hours":{within_hours}}}}}"#
    )
}

/// The sequence of [`delivery`], as an answer shows it.
pub const SEQUENCE: &str = "[1,1794758400000000,4200]";

/// A day for each delivery, so that each has a scope of its own.
fn day_of(delivery_id: &str) -> String {
    let digits = &sha256_hex(delivery_id.as_bytes())[..8];
    let number = u32::from_str_radix(digits, 16).expect("hex digits");
    let first = chrono::NaiveDate::from_ymd_opt(2000, 1, 1).expect("a day");
    let days = chrono::Days::new(u64::from(number % 36_500));
    (first + days).to_string()
}

/// A delivery of `rows` lines, `per_part` a part, for a scope of its own.
pub fn delivery(
    delivery_id: &str,
    content_hash: &str,
    rows: u64,
    per_part: u64,
) -> serde_json::Value {
    serde_json::json!({
        "delivery_id": delivery_id,
        "dataset": "CostAndUsage",
        "scope": ["A", "202611", day_of(delivery_id)],
        "correction_style": "replacement",
        "sequence": [1, 1_794_758_400_000_000_u64, 4200],
        "mapping_version": 1,
        "focus_version": "1.5",
        "format": "parquet",
        "rows_per_part": per_part,
        "part_count": rows.div_ceil(per_part),
        "row_count": rows,
        "content_hash": content_hash,
        "control_totals": {},
        "source_read_at": "2026-11-15T16:05:00Z",
    })
}

/// `object` with the fields of `others` in place of its own.
pub fn with(object: &serde_json::Value, others: serde_json::Value) -> serde_json::Value {
    let mut changed = object.as_object().expect("an object").clone();
    changed.extend(others.as_object().expect("an object").clone());
    changed.into()
}

/// The answer to a create or a `GET` of an import without faults.
pub fn view(
    import_id: Option<&str>,
    state: &str,
    per_part: u64,
    parts_held: &[u64],
    reason: Option<&str>,
) -> String {
    let text = |text: Option<&str>| text.map_or("null".to_owned(), |text| format!("\"{text}\""));
    let parts_held = parts_held
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!(
        r#"{{"import_id":{},"state":"{state}","rows_per_part":{per_part},"parts_held":[{parts_held}],"reason":{},"active_sequence":null,"failures":[],"failures_total":0,"replay_eligible":false,"control_totals":null}}"#,
        text(import_id),
        text(reason),
    )
}

/// `shown`, an import's answer, with this `active_sequence`.
pub fn with_active(shown: &str, active: &str) -> String {
    shown.replace(
        r#""active_sequence":null"#,
        &format!(r#""active_sequence":{active}"#),
    )
}

/// The ID of the import that a create with `status` answered.
pub fn import_of(reply: &Reply, status: u16) -> String {
    assert_eq!(reply.status, status, "{}", reply.body);
    let body: serde_json::Value = serde_json::from_str(&reply.body).expect("a JSON answer");
    body["import_id"]
        .as_str()
        .expect("an import's ID")
        .to_owned()
}

/// The sums of one currency as an import shows them.
pub fn sums(currency: &str, billed: &str, effective: &str) -> String {
    format!(r#"{{"{currency}":{{"billed":"{billed}","effective":"{effective}"}}}}"#)
}

/// `shown`, the answer for an import without faults and without sums, with
/// these sums in it; `null` is none.
pub fn with_sums(shown: &str, sums: &str) -> String {
    shown.replace(
        r#""control_totals":null"#,
        &format!(r#""control_totals":{sums}"#),
    )
}

/// The same with these faults in it, each as `part, line, column, check`.
pub fn with_faults(shown: &str, faults: &[(Option<u64>, u64, &str, &str)]) -> String {
    let failures: Vec<String> = faults
        .iter()
        .map(|(part, row_ordinal, column, check)| {
            let part = part.map_or("null".to_owned(), |part| part.to_string());
            format!(
                r#"{{"part":{part},"row_ordinal":{row_ordinal},"column":"{column}","check":"{check}"}}"#
            )
        })
        .collect();
    shown.replace(
        r#""failures":[],"failures_total":0"#,
        &format!(
            r#""failures":[{}],"failures_total":{}"#,
            failures.join(","),
            failures.len()
        ),
    )
}

/// An error's answer.
pub fn envelope(error_type: &str, error: &str) -> String {
    format!(r#"{{"status":"error","errorType":"{error_type}","error":"{error}"}}"#)
}

/// A file the cost agent wrote.
pub fn agent_file(name: &str) -> Vec<u8> {
    let path = format!(
        "{}/../pulsus-costql/tests/files/{name}.parquet",
        env!("CARGO_MANIFEST_DIR")
    );
    std::fs::read(&path).unwrap_or_else(|failure| panic!("{path}: {failure}"))
}

/// A file of `lines` lines, each of USD 1 billed and described as
/// `<name> <number>`. Line `faulty` begins within a second.
pub fn lines_file(name: &str, lines: usize, faulty: Option<usize>) -> Vec<u8> {
    const SECOND: i64 = 1_000_000;
    let described: Vec<String> = (1..=lines).map(|line| format!("{name} {line}")).collect();
    let described: Vec<Option<&str>> = described.iter().map(|text| Some(text.as_str())).collect();
    let charged = (1..=lines).map(|line| match faulty == Some(line) {
        true => Some(CHARGED * SECOND + SECOND / 2),
        false => Some(CHARGED * SECOND),
    });
    let charged = Written::Int64(charged.collect());
    BillLines::new(Version::V1_5, lines)
        .with("ChargeDescription", &described)
        .with_declared(&[("int64 ChargePeriodStart (TIMESTAMP(MICROS,true))", charged)])
        .to_parquet()
}

/// How many statements on the tables of deliveries each request is to have sent.
pub struct Statements {
    sent: BTreeMap<String, usize>,
    /// Unix milliseconds. A check is named in the log by its import, which
    /// has the same ID in every run.
    since: u128,
}

impl Default for Statements {
    fn default() -> Self {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        Statements {
            sent: BTreeMap::new(),
            since: since.expect("a clock").as_millis(),
        }
    }
}

impl Statements {
    /// The check of `import` is to have sent this many.
    pub fn of_check(&mut self, import: &str, statements: usize) {
        self.sent.insert(format!("check of {import}"), statements);
    }

    /// The publication of `import` is to have sent this many.
    pub fn of_publication(&mut self, import: &str, statements: usize) {
        let named = format!("publication of {import}");
        self.sent.insert(named, statements);
    }

    /// `reply` has this status, and its request sent this many.
    pub fn of(&mut self, reply: Reply, status: u16, statements: usize, ctx: &str) -> Reply {
        assert_eq!(reply.status, status, "{ctx}: {}", reply.body);
        self.sent.insert(reply.query_id.clone(), statements);
        reply
    }

    /// Reads the log until it has what is expected, for at most 20 s.
    pub async fn assert_sent(&self, client: &ChClient, database: &str) {
        let sql = format!(
            "SELECT log_comment AS s FROM system.query_log WHERE type = 'QueryFinish' \
             AND query_start_time_microseconds >= fromUnixTimestamp64Milli({}) \
             AND query_kind IN ('Select', 'Insert') \
             AND arrayExists(name -> startsWith(name, '{database}.cost_') \
             OR startsWith(name, '{database}.focus_rows_') \
             OR startsWith(name, '{database}.carbon_'), tables)",
            self.since
        );
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            run(client, "SYSTEM FLUSH LOGS query_log").await;
            let mut counts = BTreeMap::new();
            for request in texts(client, &sql).await {
                *counts.entry(request).or_insert(0) += 1;
            }
            counts.retain(|request, _| self.sent.contains_key(request));
            if counts == self.sent || Instant::now() > deadline {
                return assert_eq!(counts, self.sent);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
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
