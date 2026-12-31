//! Issue #583 (R9): the window rule at the boundary, over HTTP against a
//! spawned `pulsusdb` and a live ClickHouse.
//!
//! One rule — `start <= ts < end` — on every **request** window. Five
//! cases pin where that is visible to a client:
//!
//! * `T-B1` a span at exactly `start` is returned;
//! * `T-B2` a span at exactly `end` is not;
//! * `T-B3` a search ending at the next UTC midnight reads one day's
//!   partitions, not two, and returns the trace whose newest span is the
//!   window's first nanosecond;
//! * `T-B6` **guard** — the service-graph window is already `[start,
//!   end)` and must stay so;
//! * `T-B8`/`T-B8t` **guards** — `compare()`'s `start`/`end` arguments
//!   are NOT a request window. They are operands of the query language,
//!   the reference defines them as `(start, end]`, and they do not move.
//!
//! ## The fixture is derived from the clock, not written as literals
//!
//! `spans` carries a delete TTL at `retention_days`, which has no default
//! and which a suite states, with `ttl_only_drop_parts =
//! 1`. Fixed calendar timestamps fall outside a seven-day window as soon as
//! this file is a week old: the rows are dropped, every case returns empty,
//! and the two cases whose expected answer is "nothing" would pass over an
//! empty table — a green run that tested nothing. So the fixture is
//! anchored on **yesterday's** UTC day start, which keeps every span and
//! every request window in the past, less than two days old, and inside
//! any retention of two days or more; and it makes this morning's midnight an
//! instant that has already passed, which `T-B3` needs.
//!
//! Both cases whose expected answer is empty carry their own non-vacuity
//! request, so an empty table cannot satisfy them.
//!
//! Issue #599 part A's cases — the service graph from per-minute edge
//! totals — are at the end of the file, with their own note on why no
//! merge, deduplication or scheduled run can pass them on wrong code.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`. Run locally:
//!
//! ```text
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test traces_api_v2_live
//! ```
//!
//! Fixed loopback ports are declared inline per test (`let port = 31_2NN;`);
//! `live_port_uniqueness.rs` checks no two suites declare the same one.

#[path = "support/live_db.rs"]
mod live_db;
#[path = "../../pulsus-read/tests/query_log_wait/mod.rs"]
mod query_log_wait;

use live_db::ScopedDb;
use query_log_wait::settle_query_log;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use futures::StreamExt;
use prost::Message;
use pulsus_clickhouse::{ChClient, Idempotency, QuerySettings, Row};

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, EntityRef, InstrumentationScope, KeyValue, KeyValueList,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link, SpanKind};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, TracesData};

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping
/// when the gate is absent in a live CI job, so a lost `env:` block reddens
/// the build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

// ---------------------------------------------------------------------
// Bare-TcpStream HTTP helper (the traces_search_live.rs idiom).
// ---------------------------------------------------------------------

struct RawResponse {
    status: u16,
    body: Vec<u8>,
    /// Lower-cased response header names and values (issue #586): the two
    /// trace routes' refusal containers are told apart by the content type
    /// and by whether `X-Content-Type-Options` is set, neither of which is
    /// visible to a reader of the body.
    headers: HashMap<String, String>,
}

impl RawResponse {
    fn json(&self, ctx: &str) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|entry| {
            panic!(
                "{ctx}: invalid JSON body: {entry}\nbody: {:?}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn dechunk(mut raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let Some(line_end) = find_subslice(raw, b"\r\n") else {
            break;
        };
        let size_str = String::from_utf8_lossy(&raw[..line_end]);
        let Ok(size) = usize::from_str_radix(size_str.trim(), 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        let data_start = line_end + 2;
        let data_end = data_start + size;
        if data_end > raw.len() {
            break;
        }
        out.extend_from_slice(&raw[data_start..data_end]);
        raw = &raw[(data_end + 2).min(raw.len())..];
    }
    out
}

fn request(
    port: u16,
    method: &str,
    path: &str,
    body: Option<(&str, &[u8])>,
    extra: &[(&str, &str)],
) -> Option<RawResponse> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(30))).ok();

    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in extra {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    let body_bytes = match body {
        Some((content_type, bytes)) => {
            head.push_str(&format!("Content-Type: {content_type}\r\n"));
            bytes
        }
        None => &[],
    };
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body_bytes.len()));

    stream.write_all(head.as_bytes()).ok()?;
    stream.write_all(body_bytes).ok()?;

    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).ok()?;

    let split_at = find_subslice(&buf, b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&buf[..split_at]).into_owned();
    let raw_body = &buf[split_at + 4..];

    let mut lines = head.lines();
    let status = lines
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse::<u16>()
        .ok()?;
    let headers: HashMap<String, String> = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
        })
        .collect();

    let body = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v == "chunked")
    {
        dechunk(raw_body)
    } else {
        raw_body.to_vec()
    };

    Some(RawResponse {
        status,
        body,
        headers,
    })
}

fn get(port: u16, path: &str, ctx: &str) -> RawResponse {
    let res = request(port, "GET", path, None, &[])
        .unwrap_or_else(|| panic!("{ctx}: request must be reachable (transport failure)"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    res
}

// ---------------------------------------------------------------------
// Process lifecycle.
// ---------------------------------------------------------------------

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_ready(port: u16, db: &ScopedDb) -> ChildGuard {
    // The binary creates no schema: without this the process logs "database
    // does not exist: build it with `schema/schema.sh`" and `/ready` never
    // reaches 200. Idempotent, so repeated spawns cost one no-op render.
    live_db::build_schema_blocking(db);
    live_db::register_push_target(port, db);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
    cmd.env("PULSUS_HOST", "127.0.0.1")
        .env("PULSUS_PORT", port.to_string())
        .env("CLICKHOUSE_SERVER", live_db::ch_host())
        .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
        .env("CLICKHOUSE_DB", db.name())
        // Issue #587: the fetch cases below read `/api/v2/traces/{id}`,
        // which is a compat alias and so is mounted only with the flag
        // on. Additive — it adds routes and changes none — so the cases
        // that predate it are unaffected.
        .env("PULSUS_COMPAT_ENDPOINTS", "true");
    let guard = ChildGuard(cmd.spawn().expect("spawn pulsusdb"));

    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if request(port, "GET", "/ready", None, &[]).is_some_and(|r| r.status == 200) {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("/ready never reached 200 within 60s");
}

// ---------------------------------------------------------------------
// Fixture B (functional-requirements.md §8.2), anchored on yesterday.
// ---------------------------------------------------------------------

const NS_PER_DAY: i64 = 86_400_000_000_000;

/// The five spans' offsets from the anchoring UTC day start — §8.2's own
/// arithmetic, with only the anchor moved off a calendar date.
const B1_OFF: i64 = 59_646_486_853_636;
const B2_OFF: i64 = 86_399_999_999_999;
const B3_OFF: i64 = 30_000_000_000;
const B4_OFF: i64 = 3_600_000_000_000;
/// The `gw` client span sits six nanoseconds before b1, so the window
/// `[b1 - 1, b1)` holds no span of the trace at all once b1 is out.
const G0_LEAD_NS: i64 = 6;

fn now_ns() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits i64")
}

/// Yesterday's UTC day start.
fn day_start_ns() -> i64 {
    (now_ns().div_euclid(NS_PER_DAY) - 1) * NS_PER_DAY
}

/// `toDate('YYYY-MM-DD')` for the UTC day a nanosecond falls in, computed
/// with `chrono` rather than with the builder under test.
fn date_literal(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let day = chrono::DateTime::from_timestamp(secs, 0).expect("a representable instant");
    format!("toDate('{}')", day.format("%Y-%m-%d"))
}

const TRACE_ID: [u8; 16] = [0xb0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01];

fn sid(last_byte: u8) -> [u8; 8] {
    let mut id = [0u8; 8];
    id[7] = last_byte;
    id
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn kv_str(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value.to_string())),
        }),
        key_strindex: 0,
    }
}

fn span(
    span_id: [u8; 8],
    parent_id: Option<[u8; 8]>,
    name: &str,
    kind: SpanKind,
    start_ns: i64,
    attrs: Vec<KeyValue>,
) -> Span {
    Span {
        trace_id: TRACE_ID.to_vec(),
        span_id: span_id.to_vec(),
        parent_span_id: parent_id.map(|p| p.to_vec()).unwrap_or_default(),
        name: name.to_string(),
        kind: kind as i32,
        start_time_unix_nano: u64::try_from(start_ns).expect("a post-epoch fixture"),
        end_time_unix_nano: u64::try_from(start_ns + 1_000_000).expect("a post-epoch fixture"),
        attributes: attrs,
        ..Default::default()
    }
}

/// One `POST /v1/traces` for one service (sync — a `200` means the rows
/// are flushed and read-visible).
fn ingest(port: u16, service: &str, spans: Vec<Span>, ctx: &str) {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", service)],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "live-scope".to_string(),
                    version: String::new(),
                    attributes: vec![],
                    dropped_attributes_count: 0,
                }),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let res = request(
        port,
        "POST",
        "/v1/traces",
        Some(("application/x-protobuf", &req.encode_to_vec())),
        &[],
    )
    .unwrap_or_else(|| panic!("{ctx}: ingest must be reachable"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: sync ingest must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    live_db::settle_pushed_spans(port, &pushed_keys(&req), ctx);
}

/// The `(trace_id, span_id)` of every span `req` carries, for
/// [`live_db::settle_pushed_spans`].
fn pushed_keys(req: &ExportTraceServiceRequest) -> Vec<(Vec<u8>, Vec<u8>)> {
    req.resource_spans
        .iter()
        .flat_map(|r| r.scope_spans.iter())
        .flat_map(|s| s.spans.iter())
        .map(|s| (s.trace_id.clone(), s.span_id.clone()))
        .collect()
}

/// Seeds fixture B: g0 under `gw`, b1-b4 under `checkout`, all in one
/// trace. Returns the day start every offset is measured from.
fn seed_fixture_b(port: u16) -> i64 {
    let day = day_start_ns();
    ingest(
        port,
        "gw",
        vec![span(
            sid(1),
            None,
            "gw.call",
            SpanKind::Client,
            day + B1_OFF - G0_LEAD_NS,
            vec![],
        )],
        "seed g0",
    );
    ingest(
        port,
        "checkout",
        vec![
            span(
                sid(2),
                Some(sid(1)),
                "op.b1",
                SpanKind::Server,
                day + B1_OFF,
                vec![],
            ),
            span(
                sid(3),
                None,
                "op.b2",
                SpanKind::Internal,
                day + B2_OFF,
                vec![],
            ),
            span(
                sid(4),
                None,
                "op.b3",
                SpanKind::Internal,
                day + B3_OFF,
                vec![kv_str("http.route", "/only-before"), kv_str("tenant", "t1")],
            ),
            span(
                sid(5),
                None,
                "op.b4",
                SpanKind::Internal,
                day + B4_OFF,
                vec![kv_str("http.route", "/inside"), kv_str("tenant", "t1")],
            ),
        ],
        "seed b1-b4",
    );
    day
}

// ---------------------------------------------------------------------
// Search-side helpers.
// ---------------------------------------------------------------------

/// Minimal percent-encoding for query-string values.
fn enc(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// The trace ids an empty-selector search over `[start_ns, end_ns)`
/// returns. Nanosecond bounds: the trace surface reads an integer of
/// magnitude >= 1e12 as nanoseconds (`traces_api/params.rs`).
fn search_ids(port: u16, start_ns: i64, end_ns: i64, ctx: &str) -> Vec<String> {
    let path = format!("/api/traces/v1/search?q=%7B%7D&start={start_ns}&end={end_ns}&limit=20");
    let res = get(port, &path, ctx);
    let json = res.json(ctx);
    json["traces"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: a traces array, got {json}"))
        .iter()
        .map(|trace| {
            trace["traceID"]
                .as_str()
                .unwrap_or_else(|| panic!("{ctx}: a traceID string, got {trace}"))
                .to_string()
        })
        .collect()
}

/// The search statement a `{}` search ran, read from the same request
/// sent with `X-Pulsus-Explain: 1`: its one `search_statement` stage
/// (issue #591 part 3).
fn statement_sql(port: u16, start_ns: i64, end_ns: i64, ctx: &str) -> String {
    let path = format!("/api/traces/v1/search?q=%7B%7D&start={start_ns}&end={end_ns}&limit=20");
    let raw = request(port, "GET", &path, None, &[("X-Pulsus-Explain", "1")])
        .unwrap_or_else(|| panic!("{ctx}: explain request must be reachable"));
    let json: serde_json::Value = serde_json::from_slice(&raw.body)
        .unwrap_or_else(|e| panic!("{ctx}: explain body is not JSON: {e}"));
    let sqls: Vec<String> = json["explain"]["stages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| s["name"] == "search_statement")
        .filter_map(|s| s["sql"].as_str().map(str::to_string))
        .collect();
    match sqls.as_slice() {
        [one] => one.clone(),
        other => panic!(
            "{ctx}: expected one search_statement stage, found {}: {json}",
            other.len()
        ),
    }
}

// ---------------------------------------------------------------------
// T-B1 / T-B2 — the two ends of the search window.
// ---------------------------------------------------------------------

/// `T-B1`: a span at exactly `start` is matched, so the trace comes back.
///
/// The window `[b1, b1 + 1)` holds exactly one nanosecond and b1 sits on
/// it. On the unchanged tree the search window renders `ts > start`, so b1
/// is dropped and the answer is empty — and the recency candidate bound
/// renders `ts_max > start`, which drops the trace before phase 2 as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_span_at_exactly_the_window_start_is_returned() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_253;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_start")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let b1 = day + B1_OFF;

    assert_eq!(
        search_ids(port, b1, b1 + 1, "T-B1"),
        vec![hex(&TRACE_ID)],
        "T-B1: a span at exactly start is inside [start, end)"
    );
}

/// `T-B2`: a span at exactly `end` is not matched, so the trace does not
/// come back.
///
/// The window `[b1 - 1, b1)` holds no span of the trace once b1 is
/// excluded: g0 is six nanoseconds earlier and the other three are hours
/// away. On the unchanged tree the window renders `ts <= end`, so b1 is
/// returned.
///
/// **Non-vacuity:** the same seeded fixture answers `T-B1`'s request with
/// the trace, so an empty table cannot satisfy this case.
#[tokio::test(flavor = "multi_thread")]
async fn a_span_at_exactly_the_window_end_is_not_returned() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_254;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_end")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let b1 = day + B1_OFF;

    assert_eq!(
        search_ids(port, b1, b1 + 1, "T-B2 non-vacuity"),
        vec![hex(&TRACE_ID)],
        "T-B2: the fixture is there — [b1, b1 + 1) returns the trace"
    );
    assert_eq!(
        search_ids(port, b1 - 1, b1, "T-B2"),
        Vec::<String>::new(),
        "T-B2: a span at exactly end is outside [start, end)"
    );
}

// ---------------------------------------------------------------------
// T-B3 — the day bound comes from the last included nanosecond.
// ---------------------------------------------------------------------

/// `T-B3`: a search ending at the next UTC midnight reads one day's
/// partitions, not two, and still answers.
///
/// (a) b2 is the trace's newest span and the window opens exactly on it.
/// On the unchanged tree `ts_max > start` drops the trace from the
/// candidate set outright, and `ts > start` would drop b2 from phase 2
/// anyway. (b) the generator's day clause names one day; on the unchanged
/// tree it is rendered from `end_ns` and names the next day as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_ending_at_midnight_reads_one_days_partitions() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_255;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_midnight")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let (b2, midnight) = (day + B2_OFF, day + NS_PER_DAY);

    assert_eq!(
        search_ids(port, b2, midnight, "T-B3(a)"),
        vec![hex(&TRACE_ID)],
        "T-B3(a): the trace whose newest span is exactly start is a candidate and an answer"
    );

    // Issue #591 part 3: `{}` is the search statement's, so the day bound
    // is read from its one explained stage.
    let sql = statement_sql(port, b2, midnight, "T-B3(b)");
    let one_day = date_literal(day);
    let column = "toDate(fromUnixTimestamp64Nano(start_ns), 'UTC')";
    assert!(
        sql.contains(&format!("{column} >= {one_day} AND {column} <= {one_day}")),
        "T-B3(b): the day bound comes from the last included nanosecond, so a window ending \
         exactly at midnight names one day:\n{sql}"
    );
}

// ---------------------------------------------------------------------
// T-B6 — guard: the service-graph window stays half-open.
// ---------------------------------------------------------------------

/// `(client, server, connectionType)` triples the service graph reports.
fn graph_edges(port: u16, start_ns: i64, end_ns: i64, ctx: &str) -> Vec<(String, String, String)> {
    let path = format!("/api/traces/v1/service_graph?start={start_ns}&end={end_ns}");
    let res = get(port, &path, ctx);
    let json = res.json(ctx);
    json["edges"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: an edges array, got {json}"))
        .iter()
        .map(|edge| {
            (
                edge["client"].as_str().unwrap_or_default().to_string(),
                edge["server"].as_str().unwrap_or_default().to_string(),
                edge["connectionType"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect()
}

/// `T-B6` **guard**: the `gw → checkout` edge is absent when its server
/// half starts at exactly `end`. Passes today and must keep passing.
///
/// It discriminates: g0 is strictly inside the window under both
/// conventions, and b1 sits at exactly `end`, so `[start, end)` excludes
/// b1 and reports no edge while `(start, end]` would report one. An edge
/// is reported only when both halves are in-window (`docs/api.md` §4.5).
///
/// **Non-vacuity:** the same fixture, one nanosecond wider, reports the
/// edge.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_graph_omits_an_edge_whose_server_half_sits_at_end() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_256;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_graph")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let b1 = day + B1_OFF;
    let edge = ("gw".to_string(), "checkout".to_string(), "rpc".to_string());

    assert!(
        graph_edges(port, b1 - G0_LEAD_NS - 1, b1 + 1, "T-B6 non-vacuity").contains(&edge),
        "T-B6: the fixture is there — with b1 inside the window the edge is reported"
    );
    assert!(
        !graph_edges(port, b1 - G0_LEAD_NS - 1, b1, "T-B6").contains(&edge),
        "T-B6: b1 sits at exactly end, so the server half is out of [start, end) and no edge \
         is reported"
    );
}

// ---------------------------------------------------------------------
// T-B8 / T-B8t — guards: compare()'s own window does not move.
// ---------------------------------------------------------------------

/// One string label of a response series, `None` when the series does not
/// carry it. A metrics label is an OTLP protojson `AnyValue`
/// (`{"stringValue": …}`).
fn series_label(series: &serde_json::Value, key: &str) -> Option<String> {
    series["labels"].as_array()?.iter().find_map(|label| {
        if label["key"].as_str()? == key {
            label["value"]["stringValue"].as_str().map(str::to_string)
        } else {
            None
        }
    })
}

/// The summed value of the `compare()` series carrying `__meta_type =
/// <meta>` and the label `<key> = <value>`, over the whole emitted grid.
/// `None` when the answer carries no such series. A sample's `value` is
/// omitted when zero (protojson default omission), which reads as 0.
fn compare_series_total(
    json: &serde_json::Value,
    meta: &str,
    key: &str,
    value: &str,
    ctx: &str,
) -> Option<f64> {
    json["series"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: a series array, got {json}"))
        .iter()
        .find(|s| {
            series_label(s, "__meta_type").as_deref() == Some(meta)
                && series_label(s, key).as_deref() == Some(value)
        })
        .map(|series| {
            series["samples"]
                .as_array()
                .map(|samples| {
                    samples
                        .iter()
                        .map(|p| p["value"].as_f64().unwrap_or(0.0))
                        .sum()
                })
                .unwrap_or(0.0)
        })
}

/// One `compare()` range query over the whole anchoring day, with the
/// selection window written out in nanoseconds.
fn compare_answer(
    port: u16,
    day: i64,
    sel_start: i64,
    sel_end: i64,
    ctx: &str,
) -> serde_json::Value {
    let query = format!(
        r#"{{span.tenant="t1"}} | compare({{span.http.route="/inside"}}, 10, {sel_start}, {sel_end})"#
    );
    let path = format!(
        "/api/traces/v1/metrics/query_range?q={}&start={}&end={}&step=3600s",
        enc(&query),
        day / 1_000_000_000,
        (day + NS_PER_DAY) / 1_000_000_000,
    );
    get(port, &path, ctx).json(ctx)
}

/// `T-B8` **guard**: `compare()`'s `start`/`end` arguments keep the
/// reference's `(start, end]`, at BOTH ends. Passes today and must keep
/// passing.
///
/// (a) b4 sits at exactly the `end` argument and counts in the
/// **selection**; (b) b4 sits at exactly the `start` argument and counts
/// in the **baseline**. A half-conversion — `>=` on the start with `<=`
/// left on the end — fails (b) while (a) stays green.
#[tokio::test(flavor = "multi_thread")]
async fn the_compare_selection_window_keeps_both_of_its_reference_ends() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_257;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_compare")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let (b3, b4) = (day + B3_OFF, day + B4_OFF);
    let route = "span.http.route";

    let span_at_end = compare_answer(port, day, b3, b4, "T-B8(a)");
    assert_eq!(
        compare_series_total(&span_at_end, "selection", route, "/inside", "T-B8(a)"),
        Some(1.0),
        "T-B8(a): b4 is at exactly the end argument, which the reference INCLUDES in the \
         selection\nbody: {span_at_end}"
    );
    assert_eq!(
        compare_series_total(&span_at_end, "baseline", route, "/inside", "T-B8(a)"),
        None,
        "T-B8(a): and it is therefore not in the baseline\nbody: {span_at_end}"
    );

    let span_at_start = compare_answer(port, day, b4, day + NS_PER_DAY, "T-B8(b)");
    assert_eq!(
        compare_series_total(&span_at_start, "baseline", route, "/inside", "T-B8(b)"),
        Some(1.0),
        "T-B8(b): b4 is at exactly the start argument, which the reference EXCLUDES from the \
         selection\nbody: {span_at_start}"
    );
    assert_eq!(
        compare_series_total(&span_at_start, "selection", route, "/inside", "T-B8(b)"),
        None,
        "T-B8(b): and it is therefore not in the selection\nbody: {span_at_start}"
    );
}

/// `T-B8t` **guard**: the selection window repartitions, it does not
/// filter, so for one attribute key `baseline_total + selection_total` is
/// the whole population whatever window is asked for. The outer filter
/// admits b3 and b4 only, so the sum is 2 for both of `T-B8`'s requests.
///
/// Neither half of `T-B8` can see a change that turned the window into a
/// filter; this one can. The two `*_total` denominators are per attribute
/// key and carry `key=nil` (`docs/api.md` §4.4), so the key is named.
#[tokio::test(flavor = "multi_thread")]
async fn the_compare_totals_cover_the_population_whatever_the_selection_window() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_258;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_totals")).await;
    let _server = spawn_ready(port, &db);
    let day = seed_fixture_b(port);
    let (b3, b4) = (day + B3_OFF, day + B4_OFF);
    let route = "span.http.route";

    for (label, sel_start, sel_end) in [("T-B8t(a)", b3, b4), ("T-B8t(b)", b4, day + NS_PER_DAY)] {
        let json = compare_answer(port, day, sel_start, sel_end, label);
        let baseline =
            compare_series_total(&json, "baseline_total", route, "nil", label).unwrap_or(0.0);
        let selection =
            compare_series_total(&json, "selection_total", route, "nil", label).unwrap_or(0.0);
        assert_eq!(
            baseline + selection,
            2.0,
            "{label}: the two totals cover the whole population the outer filter admits \
             (b3 and b4)\nbody: {json}"
        );
    }
}

// ---------------------------------------------------------------------
// Issue #586 — the push-suppression index over the trace push
// ---------------------------------------------------------------------
//
// The trace push joins issue #494's suppression index: a push the index
// recognises stores nothing.

/// `pulsusdb` with extra environment, for the cases that need the compat
/// endpoints or a short suppression window.
fn spawn_ready_with_env(port: u16, db: &ScopedDb, extra: &[(&str, &str)]) -> ChildGuard {
    // The binary creates no schema: without this the process logs "database
    // does not exist: build it with `schema/schema.sh`" and `/ready` never
    // reaches 200. Idempotent, so repeated spawns cost one no-op render.
    live_db::build_schema_blocking(db);
    live_db::register_push_target(port, db);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
    cmd.env("PULSUS_HOST", "127.0.0.1")
        .env("PULSUS_PORT", port.to_string())
        .env("CLICKHOUSE_SERVER", live_db::ch_host())
        .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
        .env("CLICKHOUSE_DB", db.name())
        // Issue #587: the fetch cases below read `/api/v2/traces/{id}`,
        // which is a compat alias and so is mounted only with the flag
        // on. Additive — it adds routes and changes none — so the cases
        // that predate it are unaffected.
        .env("PULSUS_COMPAT_ENDPOINTS", "true");
    for (name, value) in extra {
        cmd.env(name, value);
    }
    let guard = ChildGuard(cmd.spawn().expect("spawn pulsusdb"));
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if request(port, "GET", "/ready", None, &[]).is_some_and(|r| r.status == 200) {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("/ready never reached 200 within 60s");
}

/// One trace push of `spans` under `service`, with the request headers
/// given, answered raw so a case can read its status and its container.
fn push_otlp(port: u16, service: &str, spans: Vec<Span>, headers: &[(&str, &str)]) -> RawResponse {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", service)],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    request(
        port,
        "POST",
        "/v1/traces",
        Some(("application/x-protobuf", &req.encode_to_vec())),
        headers,
    )
    .expect("the OTLP trace route must be reachable")
}

/// One Zipkin v2 JSON push of `names`, one span per name.
fn push_zipkin(port: u16, names: &[&str], headers: &[(&str, &str)]) -> RawResponse {
    let base_us = day_start_ns() / 1_000 + 3_600_000_000;
    let spans: Vec<String> = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            format!(
                r#"{{"traceId":"aa00000000000000000000000000000{}","id":"{:016x}","name":"{name}","timestamp":{},"duration":1000,"localEndpoint":{{"serviceName":"checkout"}}}}"#,
                1,
                0x20 + i,
                base_us + i as i64
            )
        })
        .collect();
    let body = format!("[{}]", spans.join(","));
    request(
        port,
        "POST",
        "/api/v2/spans",
        Some(("application/json", body.as_bytes())),
        headers,
    )
    .expect("the Zipkin trace route must be reachable")
}

/// `SELECT toString(<expr>) FROM <table>` against the test database.
async fn scalar_of(db: &str, sql: &str) -> String {
    let client = pulsus_clickhouse::ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect to the test database");
    let rows = client
        .query_strings(sql, &pulsus_clickhouse::QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.into_iter().next().unwrap_or_default()
}

async fn count_of(db: &str, table_sql: &str) -> u64 {
    scalar_of(
        db,
        &format!("SELECT toString(count()) AS s FROM {table_sql}"),
    )
    .await
    .parse()
    .expect("a count")
}

/// Waits until `count_of` answers `want`, so a case can read a table after
/// a `200` without assuming the write is readable the instant it is
/// acknowledged.
async fn settle_count(db: &str, table_sql: &str, want: u64, ctx: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let got = count_of(db, table_sql).await;
        if got == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{ctx}: {table_sql} answered {got}, not {want}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// `(code, message)` out of a `google.rpc.Status` body.
fn decode_status(body: &[u8]) -> (i32, String) {
    #[derive(Clone, PartialEq, ::prost::Message)]
    struct Status {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
    }
    let decoded = Status::decode(body).expect("a google.rpc.Status body");
    (decoded.code, decoded.message)
}

fn fixture_spans(names: &[&str]) -> Vec<Span> {
    let day = day_start_ns();
    names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            span(
                sid(0x30 + i as u8),
                None,
                name,
                SpanKind::Server,
                day + 3_600_000_000_000 + i as i64,
                vec![],
            )
        })
        .collect()
}

/// **A suppressed trace push sends nothing.**
#[tokio::test(flavor = "multi_thread")]
async fn a_suppressed_trace_push_sends_nothing() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_259;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_suppress")).await;
    let _server = spawn_ready(port, &db);

    let spans = fixture_spans(&["s1", "s2", "s3"]);
    let first = push_otlp(port, "checkout", spans.clone(), &[]);
    assert_eq!(first.status, 200, "the first push is stored");
    settle_count(db.name(), "trace_landing WHERE row_kind = 0", 3, "first").await;
    let landing_rows = count_of(db.name(), "trace_landing").await;

    let second = push_otlp(port, "checkout", spans, &[]);
    assert_eq!(
        second.status, 200,
        "the suppressed push is answered the original push's outcome"
    );

    assert_eq!(
        count_of(db.name(), "trace_landing").await,
        landing_rows,
        "the landing table holds the SINGLE push's row count"
    );
    assert_eq!(
        count_of(db.name(), "spans FINAL").await,
        3,
        "and the target collapses to the body's span count"
    );
}

/// A retry **outside** the suppression window stores a second copy in the
/// landing table, and the target still collapses to the body's span count.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_outside_the_window_stores_one_copy() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_260;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_window")).await;
    let _server = spawn_ready_with_env(port, &db, &[("PULSUS_INGEST_DEDUP_WINDOW", "1s")]);

    let spans = fixture_spans(&["w1", "w2"]);
    assert_eq!(push_otlp(port, "checkout", spans.clone(), &[]).status, 200);
    settle_count(db.name(), "trace_landing WHERE row_kind = 0", 2, "first").await;

    tokio::time::sleep(Duration::from_millis(1_600)).await;
    assert_eq!(push_otlp(port, "checkout", spans, &[]).status, 200);
    settle_count(
        db.name(),
        "trace_landing WHERE row_kind = 0",
        4,
        "outside the window",
    )
    .await;

    assert_eq!(
        count_of(db.name(), "spans FINAL").await,
        2,
        "the target collapses the second copy on its own key"
    );
}

/// **Two distinct `Idempotency-Key`s store both pushes**, on each trace
/// transport.
///
/// (b) is the discriminator, and it does not turn on block deduplication:
/// each sealed landing block mints its own token.
#[tokio::test(flavor = "multi_thread")]
async fn distinct_idempotency_keys_store_both_trace_pushes() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let otlp_port = 31_261;
    let zipkin_port = 31_262;

    {
        let db =
            ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_keys_otlp")).await;
        let _server = spawn_ready(otlp_port, &db);
        let spans = fixture_spans(&["k1", "k2"]);
        for key in ["k-1", "k-2"] {
            let res = push_otlp(
                otlp_port,
                "checkout",
                spans.clone(),
                &[("idempotency-key", key)],
            );
            assert_eq!(res.status, 200, "/v1/traces: both pushes succeed");
        }
        settle_count(
            db.name(),
            "trace_landing WHERE row_kind = 0",
            4,
            "/v1/traces",
        )
        .await;
        assert_eq!(
            count_of(db.name(), "spans FINAL").await,
            2,
            "/v1/traces: the target's own collapse, not a discriminator"
        );
    }

    {
        let db = ScopedDb::fresh(pulsus_testkit::test_db(
            "pulsus_traces_api_v2_it_keys_zipkin",
        ))
        .await;
        let _server =
            spawn_ready_with_env(zipkin_port, &db, &[("PULSUS_COMPAT_ENDPOINTS", "true")]);
        for key in ["k-1", "k-2"] {
            let res = push_zipkin(zipkin_port, &["z1", "z2"], &[("idempotency-key", key)]);
            assert_eq!(res.status, 202, "/api/v2/spans: both pushes succeed");
        }
        settle_count(
            db.name(),
            "trace_landing WHERE row_kind = 0",
            4,
            "/api/v2/spans",
        )
        .await;
        assert_eq!(count_of(db.name(), "spans FINAL").await, 2);
    }
}

/// **One key carrying two different contents is refused**, in each route's
/// own container, and the refusal stores nothing.
#[tokio::test(flavor = "multi_thread")]
async fn one_key_with_two_contents_is_refused_on_each_trace_transport() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let otlp_port = 31_263;
    let zipkin_port = 31_264;
    let key = [("idempotency-key", "k-9")];

    {
        let db = ScopedDb::fresh(pulsus_testkit::test_db(
            "pulsus_traces_api_v2_it_reuse_otlp",
        ))
        .await;
        let _server = spawn_ready(otlp_port, &db);
        assert_eq!(
            push_otlp(otlp_port, "checkout", fixture_spans(&["r1", "r2"]), &key).status,
            200
        );
        settle_count(
            db.name(),
            "trace_landing WHERE row_kind = 0",
            2,
            "/v1/traces first",
        )
        .await;
        let after_first = count_of(db.name(), "trace_landing").await;

        let res = push_otlp(
            otlp_port,
            "checkout",
            fixture_spans(&["r1", "changed"]),
            &key,
        );
        assert_eq!(
            res.status, 400,
            "/v1/traces: a reused key is a client error"
        );
        assert_eq!(
            res.headers.get("content-type").map(String::as_str),
            Some("application/x-protobuf")
        );
        let (code, message) = decode_status(&res.body);
        assert_eq!(code, 3);
        assert_eq!(message, pulsus_write::KEY_REUSED_MESSAGE);
        assert_eq!(
            count_of(db.name(), "trace_landing").await,
            after_first,
            "/v1/traces: the refusal stored nothing"
        );
    }

    {
        let db = ScopedDb::fresh(pulsus_testkit::test_db(
            "pulsus_traces_api_v2_it_reuse_zipkin",
        ))
        .await;
        let _server =
            spawn_ready_with_env(zipkin_port, &db, &[("PULSUS_COMPAT_ENDPOINTS", "true")]);
        assert_eq!(push_zipkin(zipkin_port, &["r1", "r2"], &key).status, 202);
        settle_count(
            db.name(),
            "trace_landing WHERE row_kind = 0",
            2,
            "/api/v2/spans first",
        )
        .await;
        let after_first = count_of(db.name(), "trace_landing").await;

        let res = push_zipkin(zipkin_port, &["r1", "changed"], &key);
        assert_eq!(res.status, 400, "/api/v2/spans: a reused key is 400");
        assert_eq!(
            res.headers.get("content-type").map(String::as_str),
            Some("text/plain; charset=utf-8")
        );
        assert_eq!(
            res.headers.get("x-content-type-options"),
            None,
            "the post-admission container sets no sniff header"
        );
        assert_eq!(
            String::from_utf8_lossy(&res.body),
            pulsus_write::KEY_REUSED_MESSAGE,
            "the message is the whole body"
        );
        assert_ne!(res.body.last(), Some(&b'\n'), "and carries no terminator");
        assert_eq!(
            count_of(db.name(), "trace_landing").await,
            after_first,
            "/api/v2/spans: the refusal stored nothing"
        );
    }
}

// =====================================================================
// Issue #587 — the trace fetch on the span, per-trace and resource
// tables, and the provenance helpers every case here shares.
// =====================================================================

/// The fixed instant the fetch cases are anchored on, and the UTC day and
/// five-minute bucket it falls in. Engine-derived:
///
/// ```text
/// SELECT toDate(fromUnixTimestamp64Nano(1700000000000000000), 'UTC'),
///        intDiv(1700000000000000000, 300000000000)
/// -->  2023-11-14   5666666
/// ```
const ANCHOR_NS: i64 = 1_700_000_000_000_000_000;
/// See [`ANCHOR_NS`].
const ANCHOR_BUCKET: i64 = 5_666_666;
/// The five-minute bucket width the span table's leading sort key divides
/// by.
const BUCKET_NS: i64 = 300_000_000_000;

/// A fixed past instant and a delete TTL are not compatible without this.
///
/// **Every fetch case below is anchored on a CALENDAR instant** rather
/// than on the clock, because the derived values each case asserts — the
/// UTC days a push's rows file under, the buckets its spans occupy — were
/// computed from those literals and pasted. The three fetch tables carry a
/// delete TTL at the configured retention with `ttl_only_drop_parts = 1`,
/// and a part whose rows are all already expired is dropped by a
/// **background** operation, measured to happen within two seconds of the
/// insert. The case would then assert against an empty table.
///
/// `SYSTEM STOP MERGES` is what holds them, because a TTL part drop is a
/// merge. **Table-scoped, which is the whole of why no restart is needed**:
/// the scoped form resolves a storage object, so the stop is held against
/// the table and the suite's `DROP DATABASE` destroys the holder. The
/// argument-less form is server-wide and no drop undoes it.
///
/// It also gives the one case that asserts a PHYSICAL row count a stable
/// state to assert — but that is a second reason, and this one applies to
/// every case.
/// **The OLD span table is deliberately not held.** A scoped
/// `ALTER … DELETE` is executed by the merge scheduler, so stopping merges
/// on that table stops the provenance marker's own scoped delete and it
/// never finishes. It needs no hold either: the marker's job is to make
/// the trace absent from it, and a part the TTL drops first is absent too.
async fn hold_the_fetch_tables(admin: &ChClient, db: &str) {
    for table in ["spans", "traces", "resources"] {
        ch_exec(admin, &format!("SYSTEM STOP MERGES {db}.{table}")).await;
    }
}

/// A ClickHouse connection on the built-in `default` database, for the
/// `system` reads and the scoped delete the provenance markers need.
async fn ch_admin() -> ChClient {
    ChClient::new(live_db::conn_config("default"))
        .await
        .expect("connect the admin ClickHouse client")
}

/// A ClickHouse connection ON the run database.
///
/// **Re-issuing a recorded statement needs this and not the admin
/// client.** The read config carries UNQUALIFIED table names and the
/// connection carries the database, so production's own text says
/// `FROM traces` — which resolves on a connection to the run database and
/// nowhere else.
async fn ch_data(db: &str) -> ChClient {
    ChClient::new(live_db::conn_config(db))
        .await
        .expect("connect a data ClickHouse client")
}

async fn ch_exec(client: &ChClient, sql: &str) {
    client
        .execute(sql, &QuerySettings::new(), Idempotency::Idempotent)
        .await
        .unwrap_or_else(|e| panic!("statement failed: {e}\nSQL:\n{sql}"));
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy)]
struct ChCount {
    #[serde(rename = "n")]
    number: u64,
}

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone)]
struct ChText {
    #[serde(rename = "s")]
    text: String,
}

async fn ch_count(client: &ChClient, sql: &str) -> u64 {
    let mut stream = client
        .query_stream::<ChCount>(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    stream
        .next()
        .await
        .unwrap_or_else(|| panic!("no row for:\n{sql}"))
        .unwrap_or_else(|e| panic!("decode row: {e}\nSQL:\n{sql}"))
        .number
}

/// §5.0b's **P1**: the trace is stored, with the span count the case
/// expects, so a case is never about an empty table.
async fn stored_in_spans(admin: &ChClient, db: &str, hex: &str, expected_spans: u64) {
    assert_eq!(
        ch_count(
            admin,
            &format!("SELECT count() AS n FROM {db}.spans FINAL WHERE trace_id = unhex('{hex}')")
        )
        .await,
        expected_spans,
        "P1: the trace must be stored, or the case is about an empty table"
    );
}

/// §5.0b's **P2**: the answer came from **the new statements**.
///
/// The recorded text of `<prefix>-1` contains `FROM traces` — a token the
/// old point read cannot produce, since it reads the old span table and
/// never the per-trace one. `<prefix>` comes from the request's own
/// `X-Pulsus-Query-Id` response header, so the case READS the prefix
/// rather than recomputing it.
///
/// **The table name is bare and not database-qualified**: the read config
/// carries unqualified names and the connection carries the database, so
/// a qualified token would match nothing. The `query_log` row is scoped to
/// the run database instead, which is what keeps one run from reading
/// another's.
///
/// This is what covers a case that asserts the statement rather than the
/// body.
async fn the_new_statements_ran(admin: &ChClient, db: &str, prefix: &str) {
    let text = recorded_statement(admin, db, &format!("{prefix}-1"))
        .await
        .unwrap_or_else(|| panic!("P2: statement 1 must be recorded as {prefix}-1"));
    assert!(
        text.contains("FROM traces"),
        "P2: statement 1 must read the per-trace table, which the old point read cannot:\n{text}"
    );
}

/// The recorded SQL text of one statement id, after a flush and a bounded
/// wait — `query_log` is asynchronous and asserting on it without both is a
/// known flake here.
async fn recorded_statement(admin: &ChClient, db: &str, query_id: &str) -> Option<String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        ch_exec(admin, "SYSTEM FLUSH LOGS").await;
        let sql = format!(
            "SELECT query AS s FROM system.query_log \
             WHERE query_id = '{query_id}' AND type = 'QueryFinish' \
               AND current_database = '{db}' LIMIT 1"
        );
        let mut stream = admin
            .query_stream::<ChText>(&sql, &QuerySettings::new())
            .await
            .unwrap_or_else(|e| panic!("query_log read failed: {e}"));
        if let Some(row) = stream.next().await {
            return Some(row.expect("decode a query_log row").text);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// The exact set of statement ids one request issued, as a `BTreeSet`.
///
/// A count of 2 where 1 is expected is then reported as the presence of
/// the **named** row rather than as an arithmetic surprise.
async fn statement_ids(admin: &ChClient, db: &str, prefix: &str) -> BTreeSet<String> {
    settle_query_log(
        &[admin],
        &format!(
            "(query_id LIKE '{prefix}-%' OR log_comment = '{prefix}') AND current_database = '{db}'"
        ),
        1,
    )
    .await;
    let sql = format!(
        "SELECT query_id AS s FROM system.query_log \
         WHERE query_id LIKE '{prefix}-%' AND type = 'QueryFinish' \
           AND current_database = '{db}'"
    );
    let mut stream = admin
        .query_stream::<ChText>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query_log read failed: {e}"));
    let mut out = BTreeSet::new();
    while let Some(row) = stream.next().await {
        out.insert(row.expect("decode a query_log row").text);
    }
    // The first read's stream holds the admin client's connection until it
    // is dropped; shadowing it would not.
    drop(stream);
    // Issue #614: the same statements carry the prefix as `log_comment`,
    // the one rule every route returning `X-Pulsus-Query-Id` keeps.
    let sql = format!(
        "SELECT query_id AS s FROM system.query_log \
         WHERE log_comment = '{prefix}' AND type = 'QueryFinish' \
           AND current_database = '{db}'"
    );
    let mut stream = admin
        .query_stream::<ChText>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query_log read failed: {e}"));
    let mut named = BTreeSet::new();
    while let Some(row) = stream.next().await {
        named.insert(row.expect("decode a query_log row").text);
    }
    assert_eq!(
        named, out,
        "every statement of {prefix} carries it as log_comment"
    );
    out
}

/// One `POST /v1/traces`, synchronous — so a `200` means the rows are
/// flushed and read-visible — carrying exactly the `ResourceSpans` given.
fn push(port: u16, resource_spans: Vec<ResourceSpans>, ctx: &str) {
    let req = ExportTraceServiceRequest { resource_spans };
    let res = request(
        port,
        "POST",
        "/v1/traces",
        Some(("application/x-protobuf", &req.encode_to_vec())),
        &[],
    )
    .unwrap_or_else(|| panic!("{ctx}: ingest must be reachable"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: sync ingest must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    live_db::settle_pushed_spans(port, &pushed_keys(&req), ctx);
}

/// The v2 envelope's field 1, as a `TracesData`, plus the request's own
/// statement-id prefix.
///
/// The envelope is `{1: trace, 2: metrics}` written field by field, so
/// field 1 is read the same way rather than through a message type this
/// repository does not generate.
fn fetch_trace(port: u16, hex: &str, query: &str, ctx: &str) -> (TracesData, String) {
    let path = if query.is_empty() {
        format!("/api/v2/traces/{hex}")
    } else {
        format!("/api/v2/traces/{hex}?{query}")
    };
    let res = request(
        port,
        "GET",
        &path,
        None,
        &[("Accept", "application/protobuf")],
    )
    .unwrap_or_else(|| panic!("{ctx}: the fetch must be reachable"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: the v2 fetch always answers 200, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let prefix = res
        .headers
        .get("x-pulsus-query-id")
        .unwrap_or_else(|| {
            panic!(
                "{ctx}: the fetch routes must return X-Pulsus-Query-Id, got {:?}",
                res.headers
            )
        })
        .clone();
    (envelope_trace(&res.body, ctx), prefix)
}

/// Field 1 of the v2 envelope, decoded as a `TracesData`. An absent field
/// 1 is an empty trace, which is what the route answers for an unknown id.
fn envelope_trace(body: &[u8], ctx: &str) -> TracesData {
    assert!(
        body.len() >= 2 && body[0] == 0x0a,
        "{ctx}: the envelope must open with field 1, got {body:?}"
    );
    // One varint length; the fetch's bodies are well under 2^28 bytes, so
    // the loop is a plain LEB128 read.
    let mut len: usize = 0;
    let mut shift = 0;
    let mut i = 1;
    loop {
        let byte = body[i];
        len |= ((byte & 0x7f) as usize) << shift;
        i += 1;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    TracesData::decode(&body[i..i + len])
        .unwrap_or_else(|e| panic!("{ctx}: field 1 must be a TracesData: {e}"))
}

/// The span ids a fetched trace carries, as a set.
fn fetched_span_ids(data: &TracesData) -> BTreeSet<String> {
    fetched_spans(data)
        .iter()
        .map(|s| hex(&s.span_id))
        .collect()
}

/// T6 (issue #601 part 4a): a fetch returns one `ScopeSpans` per distinct
/// (resource, scope) pair its fixture writes, under one `ResourceSpans` per
/// resource, with every span once. `ctx` names the case.
fn assert_grouped(data: &TracesData, pairs: usize, spans: usize, ctx: &str) {
    let got: usize = data
        .resource_spans
        .iter()
        .map(|rs| rs.scope_spans.len())
        .sum();
    assert_eq!(
        got, pairs,
        "{ctx}: one ScopeSpans per distinct (resource, scope) pair the fixture writes"
    );
    let resources: BTreeSet<Vec<u8>> = data
        .resource_spans
        .iter()
        .map(|rs| {
            rs.resource
                .as_ref()
                .map(Message::encode_to_vec)
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        resources.len(),
        data.resource_spans.len(),
        "{ctx}: one ResourceSpans per distinct resource"
    );
    let ids: Vec<String> = fetched_spans(data)
        .iter()
        .map(|s| hex(&s.span_id))
        .collect();
    let distinct: BTreeSet<&String> = ids.iter().collect();
    assert_eq!(
        (ids.len(), distinct.len()),
        (spans, spans),
        "{ctx}: every span present once"
    );
}

/// Every span of a fetched trace, in the order the response carries them.
fn fetched_spans(data: &TracesData) -> Vec<&Span> {
    data.resource_spans
        .iter()
        .flat_map(|rs| &rs.scope_spans)
        .flat_map(|ss| &ss.spans)
        .collect()
}

/// Every `(scope, key) -> value` pair a fetched trace carries, across all
/// five attribute scopes.
///
/// **The mechanical discriminator between a reordering and a changed
/// value**: a moved line leaves this map unchanged; a changed value
/// changes it at exactly one key, and the assertion names which.
fn otlp_attr_multiset(data: &TracesData) -> BTreeMap<(String, String), Option<AnyValue>> {
    let mut out = BTreeMap::new();
    for rs in &data.resource_spans {
        if let Some(resource) = &rs.resource {
            for attribute in &resource.attributes {
                out.insert(
                    ("resource".to_string(), attribute.key.clone()),
                    attribute.value.clone(),
                );
            }
        }
        for ss in &rs.scope_spans {
            if let Some(scope) = &ss.scope {
                for attribute in &scope.attributes {
                    out.insert(
                        ("scope".to_string(), attribute.key.clone()),
                        attribute.value.clone(),
                    );
                }
            }
            for span in &ss.spans {
                for attribute in &span.attributes {
                    out.insert(
                        ("span".to_string(), attribute.key.clone()),
                        attribute.value.clone(),
                    );
                }
                for event in &span.events {
                    for attribute in &event.attributes {
                        out.insert(
                            ("event".to_string(), attribute.key.clone()),
                            attribute.value.clone(),
                        );
                    }
                }
                for link in &span.links {
                    for attribute in &link.attributes {
                        out.insert(
                            ("link".to_string(), attribute.key.clone()),
                            attribute.value.clone(),
                        );
                    }
                }
            }
        }
    }
    out
}

/// One attribute list as a map, with its length asserted against the map's
/// first — so a DUPLICATE key inside one scope is a failure rather than a
/// silent collapse.
fn attr_map(attrs: &[KeyValue], ctx: &str) -> BTreeMap<String, Option<AnyValue>> {
    let map: BTreeMap<String, Option<AnyValue>> = attrs
        .iter()
        .map(|a| (a.key.clone(), a.value.clone()))
        .collect();
    assert_eq!(
        attrs.len(),
        map.len(),
        "{ctx}: a duplicate key inside one scope, in {:?}",
        attrs.iter().map(|a| &a.key).collect::<Vec<_>>()
    );
    map
}

/// The keys of one attribute list, in the order the response carries them.
fn attr_keys(attrs: &[KeyValue]) -> Vec<String> {
    attrs.iter().map(|a| a.key.clone()).collect()
}

fn any_str(value: &str) -> Option<AnyValue> {
    Some(AnyValue {
        value: Some(Value::StringValue(value.to_string())),
    })
}

fn kv_any(key: &str, value: Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

/// A 16-byte trace id whose last byte is `last_byte`.
fn trace_id(last_byte: u8) -> [u8; 16] {
    let mut id = [0xaau8; 16];
    id[15] = last_byte;
    id
}

/// An 8-byte span id with every byte `byte`.
fn span_id_of(byte: u8) -> [u8; 8] {
    [byte; 8]
}

// ---------------------------------------------------------------------
// T-W7 — every field, an event, a link, every storable value shape, the
// zero-start arm and the any-depth kvlist arm.
// ---------------------------------------------------------------------

/// `T-W7`: **a span carrying every field round-trips as an OTLP value.**
///
/// ## Provenance
///
/// §5.0b's **P1 and P2**, through the shared helpers. **And a third,
/// independent marker is in the fixture itself**: every attribute list is
/// pushed DESCENDING by key in all five scopes and asserted ascending
/// positionally, and the old payload path preserves wire order — so that
/// half is red on the unchanged tree for a reason that depends on neither
/// marker.
///
/// ## The state this fixture produces
///
/// Derived from the storage rules, not from the push count:
///
/// | the fixture pushes | storage holds | why |
/// |---|---|---|
/// | one `ResourceSpans`, one scope, **two** spans | **2** rows in the span table | one row per span; the two share a `resource_id` and a scope, which are columns on each row |
/// | one resource, referenced by spans on **two** UTC days | **2** rows in the resource table — **one identity, two rows** | the key is `(resource_id, day)` and `day` is the UTC day of the span that referenced it, per span. The two spans start at `0` and the anchor, so their days are `1970-01-01` and `2023-11-14` |
/// | spans starting at `0` and the anchor | **two** span partitions and buckets **0** and **5666666** | the table is partitioned and bucketed on each span's OWN start |
/// | both spans in **one** push | **1** per-trace row, filed under `1970-01-01` | the view groups per insert block and files under the block's MINIMUM start day |
///
/// **So the precondition is three counts and each is a different
/// quantity**: `2` finalised spans, **`2` raw** resource rows and **`1`
/// finalised** one. Asserting the raw count and
/// the finalised count separately is what makes the case say which it
/// means — the raw count is stable because no merge can combine parts in
/// different partitions, and the finalised count is stable because `day`
/// is in neither table's sort key and cross-partition final merging is on
/// by default.
///
/// **And this fixture is the enumeration defect's own trace.** Its two
/// spans occupy buckets `0` and `5666666`, so the stored set has **two**
/// elements and the key read is two tuples — where a design that
/// enumerated every bucket between the trace's first and last span would
/// build 5,666,667 of them. `bucket_count` is `2`, far under the cap, so
/// the complete-predicate route does not fire and the fetch costs **one**
/// statement.
#[tokio::test(flavor = "multi_thread")]
async fn t_w7_a_span_with_every_field_round_trips_as_an_otlp_value() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_720;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_every_field_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x01);
    let hex32 = hex(&tid);
    let every_field = span_id_of(0x11);
    let zero_start = span_id_of(0x12);

    // --- the fixture, literally -------------------------------------
    let entity = EntityRef {
        schema_url: "https://example.invalid/ent".to_string(),
        r#type: "service".to_string(),
        id_keys: vec!["service.name".to_string()],
        description_keys: vec!["a.first".to_string()],
    };
    let kvlist = Value::KvlistValue(KeyValueList {
        values: vec![
            kv_any(
                "a",
                Value::KvlistValue(KeyValueList {
                    values: vec![
                        kv_any("deep", Value::BytesValue(vec![0x05])),
                        kv_any("ok", Value::IntValue(2)),
                    ],
                }),
            ),
            kv_any("b", Value::IntValue(1)),
        ],
    });
    let span_attrs = vec![
        // DESCENDING by key, in all five scopes.
        kv_any("s.str", Value::StringValue("v".to_string())),
        kv_any("s.kv", kvlist.clone()),
        kv_any("s.int", Value::IntValue(42)),
        kv_any("s.dbl", Value::DoubleValue(1.5)),
        kv_any("s.bool", Value::BoolValue(true)),
        kv_any("s.bin", Value::BytesValue(vec![0x01, 0x02])),
        kv_any(
            "s.arr",
            Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(Value::StringValue("a".to_string())),
                    },
                    AnyValue {
                        value: Some(Value::StringValue("b".to_string())),
                    },
                ],
            }),
        ),
    ];
    let event = Event {
        time_unix_nano: u64::try_from(ANCHOR_NS + 100_000_000).expect("post-epoch"),
        name: "ev".to_string(),
        attributes: vec![
            kv_any("e.int", Value::IntValue(7)),
            kv_any("e.bin", Value::BytesValue(vec![0x03])),
        ],
        dropped_attributes_count: 2,
    };
    let link = Link {
        trace_id: vec![0xbb; 16],
        span_id: vec![0xcc; 8],
        trace_state: "ls=1".to_string(),
        flags: 2,
        attributes: vec![
            kv_any("l.str", Value::StringValue("s".to_string())),
            kv_any("l.bool", Value::BoolValue(false)),
            kv_any("l.bin", Value::BytesValue(vec![0x04])),
        ],
        dropped_attributes_count: 4,
    };
    let main_span = Span {
        trace_id: tid.to_vec(),
        span_id: every_field.to_vec(),
        parent_span_id: vec![0x22; 8],
        name: "every-field".to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: u64::try_from(ANCHOR_NS).expect("post-epoch"),
        end_time_unix_nano: u64::try_from(ANCHOR_NS + 500_000_000).expect("post-epoch"),
        trace_state: "rojo=00f067aa0ba902b7".to_string(),
        flags: 1,
        status: Some(Status {
            code: 2,
            message: "boom".to_string(),
        }),
        attributes: span_attrs.clone(),
        dropped_attributes_count: 3,
        events: vec![event.clone()],
        dropped_events_count: 5,
        links: vec![link.clone()],
        dropped_links_count: 9,
    };
    // The zero-start arm: every other field at its default, and the
    // test's receipt time is far from zero.
    let zero_span = Span {
        trace_id: tid.to_vec(),
        span_id: zero_start.to_vec(),
        name: "zero-start".to_string(),
        start_time_unix_nano: 0,
        end_time_unix_nano: 0,
        ..Default::default()
    };
    let scope = InstrumentationScope {
        name: "live-scope".to_string(),
        version: "1.2.3".to_string(),
        attributes: vec![
            kv_any(
                "otel.scope.build",
                Value::StringValue("deadbeef".to_string()),
            ),
            kv_any("otel.scope.blob", Value::BytesValue(vec![0xde, 0xad])),
        ],
        dropped_attributes_count: 11,
    };
    let resource = Resource {
        attributes: vec![
            kv_any("z.last", Value::StringValue("zzz".to_string())),
            kv_any("service.name", Value::StringValue("checkout".to_string())),
            kv_any("a.first", Value::StringValue("aaa".to_string())),
        ],
        dropped_attributes_count: 7,
        entity_refs: vec![entity.clone()],
    };
    push(
        port,
        vec![ResourceSpans {
            resource: Some(resource.clone()),
            scope_spans: vec![ScopeSpans {
                scope: Some(scope.clone()),
                spans: vec![main_span.clone(), zero_span.clone()],
                schema_url: "https://example.invalid/scope".to_string(),
            }],
            schema_url: "https://example.invalid/res".to_string(),
        }],
        "T-W7 push",
    );

    // --- the precondition: four counts, four quantities -------------
    stored_in_spans(&admin, db.name(), &hex32, 2).await;
    let resource_counts = {
        let raw = ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.resources WHERE service = 'checkout'",
                db = db.name()
            ),
        )
        .await;
        let finalised = ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.resources FINAL WHERE service = 'checkout'",
                db = db.name()
            ),
        )
        .await;
        (raw, finalised)
    };
    assert_eq!(
        resource_counts,
        (2, 1),
        "one identity referenced on two UTC days is TWO physical rows and ONE \
         finalised identity — the two are different quantities and the case says which"
    );
    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.traces WHERE trace_id = unhex('{hex32}')",
                db = db.name()
            )
        )
        .await,
        1,
        "one push contributes one per-trace row, filed under the block's minimum day"
    );

    // --- the fetch --------------------------------------------------
    let (fetched, prefix) = fetch_trace(port, &hex32, "", "T-W7");
    the_new_statements_ran(&admin, db.name(), &prefix).await;

    // The response topology: the fixture writes one resource and one
    // scope, so both spans come back in one group.
    assert_grouped(&fetched, 1, 2, "T-W7");

    let spans = fetched_spans(&fetched);
    // The zero-start span sorts FIRST, because the canonical order leads
    // on the start time and the stored value is now zero rather than the
    // receipt time.
    assert_eq!(
        spans
            .iter()
            .map(|s| (hex(&s.span_id), s.name.clone()))
            .collect::<Vec<_>>(),
        vec![
            (hex(&zero_start), "zero-start".to_string()),
            (hex(&every_field), "every-field".to_string()),
        ],
        "the zero-start span sorts to the front"
    );
    assert_eq!(
        spans[0].start_time_unix_nano, 0,
        "a zero start round-trips as zero, not as the receipt time"
    );

    let out = spans[1];
    assert_eq!(out.trace_id, tid.to_vec());
    assert_eq!(out.parent_span_id, vec![0x22; 8], "not a root span");
    assert_eq!(out.name, "every-field");
    assert_eq!(out.kind, SpanKind::Server as i32);
    assert_eq!(out.start_time_unix_nano, ANCHOR_NS as u64);
    assert_eq!(out.end_time_unix_nano, ANCHOR_NS as u64 + 500_000_000);
    assert_eq!(out.trace_state, "rojo=00f067aa0ba902b7");
    assert_eq!(out.flags, 1);
    assert_eq!(out.dropped_attributes_count, 3);
    assert_eq!(out.dropped_events_count, 5);
    assert_eq!(out.dropped_links_count, 9);
    assert_eq!(
        out.status,
        Some(Status {
            code: 2,
            message: "boom".to_string()
        })
    );

    // --- every value shape, and its own OTLP arm --------------------
    let span_attrs_back = attr_map(&out.attributes, "T-W7 span attributes");
    assert_eq!(
        span_attrs_back.get("s.int").cloned().flatten(),
        Some(AnyValue {
            value: Some(Value::IntValue(42))
        }),
        "an Int64 is never a Double"
    );
    assert_eq!(
        span_attrs_back.get("s.dbl").cloned().flatten(),
        Some(AnyValue {
            value: Some(Value::DoubleValue(1.5))
        })
    );
    assert_eq!(
        span_attrs_back.get("s.bool").cloned().flatten(),
        Some(AnyValue {
            value: Some(Value::BoolValue(true))
        })
    );
    assert_eq!(
        span_attrs_back.get("s.str").cloned().flatten(),
        any_str("v"),
        "a one-segment stored path is ONE dotted key, not a kvlist"
    );
    assert_eq!(
        span_attrs_back.get("s.bin").cloned().flatten(),
        Some(AnyValue {
            value: Some(Value::BytesValue(vec![0x01, 0x02]))
        }),
        "a value no JSON path can hold comes back from the second carrier"
    );
    assert_eq!(
        span_attrs_back.get("s.arr").cloned().flatten(),
        Some(AnyValue {
            value: Some(Value::ArrayValue(ArrayValue {
                values: vec![
                    AnyValue {
                        value: Some(Value::StringValue("a".to_string()))
                    },
                    AnyValue {
                        value: Some(Value::StringValue("b".to_string()))
                    },
                ],
            }))
        }),
        "in that element order"
    );
    // The any-depth kvlist arm: a BYTES leaf at depth two. If the
    // write side's any-depth rule regressed, the storable leaves are
    // written as paths and the depth-two bytes leaf is DROPPED — a lost
    // value in a 200, which is what this arm sees and which no hermetic
    // reader case can.
    assert_eq!(
        span_attrs_back.get("s.kv").cloned().flatten(),
        Some(AnyValue {
            value: Some(kvlist.clone())
        }),
        "the whole kvlist, every leaf present at every depth"
    );

    // --- the resource, the scope, the event and the link ------------
    let group = &fetched.resource_spans[0];
    assert_eq!(group.schema_url, "https://example.invalid/res");
    let resource_back = group.resource.as_ref().expect("a present resource");
    assert_eq!(resource_back.dropped_attributes_count, 7);
    assert_eq!(
        resource_back.entity_refs,
        vec![entity.clone()],
        "the entity references the sender sent, which the reference drops"
    );
    let scope_spans = &group.scope_spans[0];
    assert_eq!(scope_spans.schema_url, "https://example.invalid/scope");
    let scope_back = scope_spans.scope.as_ref().expect("a present scope");
    assert_eq!(scope_back.name, "live-scope");
    assert_eq!(scope_back.version, "1.2.3");
    assert_eq!(scope_back.dropped_attributes_count, 11);

    assert_eq!(out.events.len(), 1);
    assert_eq!(out.events[0].time_unix_nano, event.time_unix_nano);
    assert_eq!(out.events[0].name, "ev");
    assert_eq!(out.events[0].dropped_attributes_count, 2);
    assert_eq!(out.links.len(), 1);
    assert_eq!(out.links[0].trace_id, vec![0xbb; 16]);
    assert_eq!(out.links[0].span_id, vec![0xcc; 8]);
    assert_eq!(out.links[0].trace_state, "ls=1");
    assert_eq!(out.links[0].flags, 2);
    assert_eq!(out.links[0].dropped_attributes_count, 4);

    // --- the five ordering assertions, each a positional sequence ---
    assert_eq!(
        attr_keys(&resource_back.attributes),
        vec!["a.first", "service.name", "z.last"],
        "the resource's keys, ascending — and the reconstructed service name is \
         sorted IN rather than placed first"
    );
    assert_eq!(
        attr_keys(&scope_back.attributes),
        vec!["otel.scope.blob", "otel.scope.build"],
        "the scope's keys, ascending across BOTH carriers"
    );
    assert_eq!(
        attr_keys(&out.attributes),
        vec![
            "s.arr", "s.bin", "s.bool", "s.dbl", "s.int", "s.kv", "s.str"
        ],
        "the span's keys, ascending"
    );
    assert_eq!(
        attr_keys(&out.events[0].attributes),
        vec!["e.bin", "e.int"],
        "the event's keys, ascending"
    );
    assert_eq!(
        attr_keys(&out.links[0].attributes),
        vec!["l.bin", "l.bool", "l.str"],
        "the link's keys, ascending"
    );

    // --- the key set came from the column, and one statement ran ----
    let text = recorded_statement(&admin, db.name(), &format!("{prefix}-1"))
        .await
        .expect("statement 1 is recorded");
    assert!(
        !text.contains("range(") && !text.contains("least("),
        "the key set is READ from the per-trace column, not computed from an extent — \
         a builder that enumerated every bucket between this trace's two spans would \
         build 5,666,667 keys:\n{text}"
    );
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix).await,
        BTreeSet::from([format!("{prefix}-1")]),
        "an indexed, readable trace whose stored set is under the cap costs ONE statement"
    );
}

// ---------------------------------------------------------------------
// The fallback, the statement count, the shared span, the reordering.
// ---------------------------------------------------------------------

/// One `ResourceSpans` carrying `service.name = service` and the spans
/// given, under a scope with no attributes — the shape most of the cases
/// below need.
fn one_resource_push(port: u16, service: &str, spans: Vec<Span>, ctx: &str) {
    push(
        port,
        vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", service)],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "live-scope".to_string(),
                    ..Default::default()
                }),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
        ctx,
    );
}

/// A plain span of `tid` with one integer attribute.
fn plain_span(tid: [u8; 16], span_id: [u8; 8], start_ns: i64) -> Span {
    Span {
        trace_id: tid.to_vec(),
        span_id: span_id.to_vec(),
        name: "op".to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: u64::try_from(start_ns).expect("post-epoch"),
        end_time_unix_nano: u64::try_from(start_ns + 1_000_000).expect("post-epoch"),
        attributes: vec![kv_any("k", Value::IntValue(1))],
        ..Default::default()
    }
}

/// **The fallback answers a trace the per-trace view has not indexed.**
///
/// ## The fixture, and why the view is DETACHED rather than dropped
///
/// `DETACH` and not `DROP`: the `ATTACH` in step 3 restores it with no
/// DDL, where a dropped view would need the schema rebuilt. It is safe to
/// detach around because nothing in the running server creates or touches
/// a view (issue #619 removed the code that did).
///
/// ## Why it needed BOTH provenance markers and had neither
///
/// The fixture manufactures the NEW path's missing index row by detaching
/// the view — but the old per-span payload row is untouched, and the old
/// point read returns the same three span ids with the same attribute and
/// the same resource. So assertion (a) was green on the unchanged tree.
/// And assertion (c)'s expected answer is EMPTY, which an empty old-path
/// answer satisfies silently — the one kind P1 cannot cover.
#[tokio::test(flavor = "multi_thread")]
async fn the_fallback_answers_a_trace_the_per_trace_view_has_not_indexed() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_721;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_fallback_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let unindexed = trace_id(0x02);
    let indexed = trace_id(0x03);
    let unindexed_hex = hex(&unindexed);
    let indexed_hex = hex(&indexed);

    // 1. detach the per-trace view, so the first push lands spans and no
    //    index row.
    ch_exec(
        &admin,
        &format!("DETACH TABLE {db}.traces_mv", db = db.name()),
    )
    .await;
    // 2. the unindexed trace: three spans, one millisecond apart.
    one_resource_push(
        port,
        "checkout",
        (1u8..=3)
            .map(|span_number| {
                plain_span(
                    unindexed,
                    span_id_of(span_number),
                    ANCHOR_NS + (span_number as i64 - 1) * 1_000_000,
                )
            })
            .collect(),
        "the unindexed push",
    );
    // 3. attach it again.
    ch_exec(
        &admin,
        &format!("ATTACH TABLE {db}.traces_mv", db = db.name()),
    )
    .await;
    // 4. the control: the same three shapes, indexed.
    one_resource_push(
        port,
        "checkout",
        (4u8..=6)
            .map(|span_number| {
                plain_span(
                    indexed,
                    span_id_of(span_number),
                    ANCHOR_NS + 10_000_000 + (span_number as i64 - 4) * 1_000_000,
                )
            })
            .collect(),
        "the indexed push",
    );

    // 5. the state, before any request. Without this the case can pass
    //    because the fixture failed to make the state.
    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.traces FINAL WHERE trace_id = unhex('{unindexed_hex}')",
                db = db.name()
            )
        )
        .await,
        0,
        "the detached view must have left NO index row for the first trace"
    );
    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.traces FINAL WHERE trace_id = unhex('{indexed_hex}')",
                db = db.name()
            )
        )
        .await,
        1,
        "and ONE for the control"
    );
    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.spans FINAL WHERE trace_id = unhex('{unindexed_hex}')",
                db = db.name()
            )
        )
        .await,
        3,
        "the spans landed either way"
    );

    // 6. P1 for both traces.
    stored_in_spans(&admin, db.name(), &unindexed_hex, 3).await;
    stored_in_spans(&admin, db.name(), &indexed_hex, 3).await;

    // (a) the unindexed trace, WITH a window.
    let window = format!(
        "start={}&end={}",
        ANCHOR_NS - 1_000_000_000,
        ANCHOR_NS + 2_000_000_000
    );
    let (fetched, prefix_a) = fetch_trace(port, &unindexed_hex, &window, "the fallback");
    the_new_statements_ran(&admin, db.name(), &prefix_a).await;
    assert_eq!(
        fetched_span_ids(&fetched),
        (1u8..=3).map(|n| hex(&span_id_of(n))).collect(),
        "(a) the fallback returns every span of the unindexed trace"
    );
    let spans = fetched_spans(&fetched);
    assert_eq!(
        attr_map(&spans[0].attributes, "(a) span attributes")
            .get("k")
            .cloned()
            .flatten(),
        Some(AnyValue {
            value: Some(Value::IntValue(1))
        })
    );
    assert_eq!(
        attr_map(
            &fetched.resource_spans[0]
                .resource
                .as_ref()
                .expect("a present resource")
                .attributes,
            "(a) resource attributes"
        )
        .get("service.name")
        .cloned()
        .flatten(),
        any_str("checkout")
    );

    // (b) the control: the indexed path answers the same shape.
    let control_window = format!(
        "start={}&end={}",
        ANCHOR_NS + 9_000_000_000 - 9_000_000_000,
        ANCHOR_NS + 2_000_000_000
    );
    let (control, prefix_b) = fetch_trace(port, &indexed_hex, &control_window, "the control");
    the_new_statements_ran(&admin, db.name(), &prefix_b).await;
    assert_eq!(
        fetched_span_ids(&control),
        (4u8..=6).map(|n| hex(&span_id_of(n))).collect(),
        "(b) the indexed path answers the same shape for the control"
    );

    // (d) the statement counts, which is what tells the two routes apart:
    // the span assertions above cannot, because both return the right
    // spans.
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix_a).await,
        BTreeSet::from([format!("{prefix_a}-1"), format!("{prefix_a}-2")]),
        "(d) the fallback costs two statements"
    );
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix_b).await,
        BTreeSet::from([format!("{prefix_b}-1")]),
        "(d) and the indexed path one"
    );
    let fallback_text = recorded_statement(&admin, db.name(), &format!("{prefix_a}-2"))
        .await
        .expect("the fallback statement is recorded");
    assert!(
        fallback_text.contains(&format!("start_ns >= {}", ANCHOR_NS - 1_000_000_000)),
        "(d) the second statement renders the REQUEST's own window, which statement 1 \
         never renders in any form:\n{fallback_text}"
    );

    // (c) the unindexed trace with NO window: the v2 empty envelope,
    // byte for byte, which is what pins the no-window decision.
    let res = request(
        port,
        "GET",
        &format!("/api/v2/traces/{unindexed_hex}"),
        None,
        &[("Accept", "application/protobuf")],
    )
    .expect("reachable");
    assert_eq!(res.status, 200, "the v2 route never answers 404");
    assert_eq!(
        res.body,
        vec![0x0a, 0x00, 0x12, 0x00],
        "(c) with no window the fetch answers the empty envelope's four bytes rather \
         than taking a trace_id-only predicate over every partition in retention"
    );
    let json = request(
        port,
        "GET",
        &format!("/api/v2/traces/{unindexed_hex}"),
        None,
        &[("Accept", "application/json")],
    )
    .expect("reachable");
    assert_eq!(
        String::from_utf8_lossy(&json.body),
        r#"{"trace":{},"metrics":{}}"#,
        "(c) and the JSON envelope's twenty-five"
    );
}

/// `T-Q1`: **one statement for an indexed fetch, two for the fallback.**
///
/// Three assertions, and none of them is arithmetic on a count:
///
/// * **the exact id set**, so a count of 2 where 1 is expected is reported
///   as the presence of the NAMED row;
/// * **the statement text of each id** — statement 1 reads the per-trace
///   table, which the old point read cannot; the fallback's renders the
///   request's own window, which statement 1 never renders in any form,
///   so "two statements were issued" is witnessed by a row whose text
///   carries a value only the fallback can produce;
/// * **the absence assertion** for the indexed case, taken twice: the id
///   is absent from the set AND a count on it is zero. The two together
///   separate "not issued" from "the log has not caught up".
#[tokio::test(flavor = "multi_thread")]
async fn t_q1_a_fetch_issues_one_statement_and_the_fallback_two() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_724;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_statements_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let indexed = trace_id(0x04);
    let unindexed = trace_id(0x05);
    let indexed_hex = hex(&indexed);
    let unindexed_hex = hex(&unindexed);

    one_resource_push(
        port,
        "checkout",
        (1u8..=3)
            .map(|span_number| {
                plain_span(
                    indexed,
                    span_id_of(span_number),
                    ANCHOR_NS + (span_number as i64 - 1) * 1_000_000,
                )
            })
            .collect(),
        "the indexed push",
    );
    ch_exec(
        &admin,
        &format!("DETACH TABLE {db}.traces_mv", db = db.name()),
    )
    .await;
    one_resource_push(
        port,
        "checkout",
        (4u8..=6)
            .map(|span_number| {
                plain_span(
                    unindexed,
                    span_id_of(span_number),
                    ANCHOR_NS + 10_000_000 + (span_number as i64 - 4) * 1_000_000,
                )
            })
            .collect(),
        "the unindexed push",
    );
    ch_exec(
        &admin,
        &format!("ATTACH TABLE {db}.traces_mv", db = db.name()),
    )
    .await;
    stored_in_spans(&admin, db.name(), &indexed_hex, 3).await;
    stored_in_spans(&admin, db.name(), &unindexed_hex, 3).await;

    // The indexed fetch: exactly one id, and the second is absent twice
    // over.
    let (_, prefix) = fetch_trace(port, &indexed_hex, "", "T-Q1 indexed");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix).await,
        BTreeSet::from([format!("{prefix}-1")])
    );
    assert_eq!(
        ch_count(
            &admin,
            &format!("SELECT count() AS n FROM system.query_log WHERE query_id = '{prefix}-2'")
        )
        .await,
        0,
        "not issued, as distinct from the log not having caught up"
    );

    // The fallback: exactly two, and the second's text carries the
    // request's own window.
    let window_start = ANCHOR_NS - 1_000_000_000;
    let (_, prefix2) = fetch_trace(
        port,
        &unindexed_hex,
        &format!("start={window_start}&end={}", ANCHOR_NS + 2_000_000_000),
        "T-Q1 fallback",
    );
    the_new_statements_ran(&admin, db.name(), &prefix2).await;
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix2).await,
        BTreeSet::from([format!("{prefix2}-1"), format!("{prefix2}-2")])
    );
    let second = recorded_statement(&admin, db.name(), &format!("{prefix2}-2"))
        .await
        .expect("the second statement is recorded");
    assert!(
        second.contains(&format!("start_ns >= {window_start}")),
        "the second statement's text must carry a value only the fallback can \
         produce:\n{second}"
    );
}

/// **A Zipkin shared span comes back as two spans, in canonical order.**
///
/// All three spans share a start, so the order is decided by `span_id`
/// then `kind` and by nothing else — a fixture with distinct starts cannot
/// see a `kind` tiebreak at all.
///
/// §5.0b's P1 and P2 apply: the assembler already keys its dedup on
/// `(span_id, kind)` and already breaks the tie on `kind`, so the old
/// payload path returns the same three spans in the same order and this
/// case is green on the unchanged tree without them.
#[tokio::test(flavor = "multi_thread")]
async fn a_zipkin_shared_span_comes_back_as_two_spans_in_canonical_order() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_725;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_shared_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x05);
    let hex32 = hex(&tid);
    let shared = span_id_of(0x77);
    let other = span_id_of(0x33);
    let mut server_side = plain_span(tid, shared, ANCHOR_NS);
    server_side.kind = SpanKind::Server as i32;
    let mut client_side = plain_span(tid, shared, ANCHOR_NS);
    client_side.kind = SpanKind::Client as i32;
    let mut third = plain_span(tid, other, ANCHOR_NS);
    third.kind = SpanKind::Server as i32;
    one_resource_push(
        port,
        "checkout",
        vec![server_side, client_side, third],
        "the shared-span push",
    );
    stored_in_spans(&admin, db.name(), &hex32, 3).await;

    let (fetched, prefix) = fetch_trace(port, &hex32, "", "the shared span");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    assert_eq!(
        fetched_spans(&fetched)
            .iter()
            .map(|s| (hex(&s.span_id), s.kind))
            .collect::<Vec<_>>(),
        vec![
            (hex(&other), SpanKind::Server as i32),
            (hex(&shared), SpanKind::Server as i32),
            (hex(&shared), SpanKind::Client as i32),
        ],
        "three spans, ordered by span id then by kind — `kind` is what keeps a shared \
         span's two sides apart, and it is the last tiebreak"
    );
}

/// **A reordered attribute key passes and a changed value fails.**
///
/// Three databases, three pushes of one trace id: two differing only in
/// the WIRE ORDER of their attribute lists, and a third differing in one
/// VALUE.
///
/// ## Why both halves needed provenance and had none
///
/// On the old payload path both responses are byte-equal to each other
/// too — the payload round-trips each sender's own bytes, and two pushes
/// with the same values in different orders produce different stored
/// payloads but the SAME response only after this change. And the
/// changed-value half differs on the old path as well. So neither
/// assertion discriminated.
#[tokio::test(flavor = "multi_thread")]
async fn a_reordered_attribute_key_passes_and_a_changed_value_fails() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port_a = 31_740;
    let port_b = 31_741;
    let port_c = 31_742;
    /// The one trace id all three databases push, named so the inner
    /// helper takes it without a parameter.
    const TRACE_ID_07: [u8; 16] = [
        0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa, 0xaa,
        0x07,
    ];
    assert_eq!(
        TRACE_ID_07,
        trace_id(0x07),
        "the constant and the builder agree"
    );
    let admin = ch_admin().await;

    /// One push into its own database, returning the fetched trace.
    ///
    /// **Takes the guard, not a name.** The per-checkout prefix comes from
    /// `pulsus_testkit::test_db` and the drop-on-entry-and-exit guard from
    /// `ScopedDb`, and the source scan that checks both reads the CALL
    /// SITE — so the pair is composed there and handed in by reference.
    async fn one(
        admin: &ChClient,
        port: u16,
        db: &ScopedDb,
        name: &str,
        attrs: (Vec<KeyValue>, Vec<KeyValue>),
    ) -> TracesData {
        let (span_attrs, resource_attrs) = attrs;
        let tid = TRACE_ID_07;
        let hex32 = &hex(&tid);
        let _server = spawn_ready(port, db);
        hold_the_fetch_tables(admin, db.name()).await;
        let mut span = plain_span(tid, span_id_of(0x01), ANCHOR_NS);
        span.attributes = span_attrs;
        push(
            port,
            vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: resource_attrs,
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "live-scope".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![span],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
            name,
        );
        stored_in_spans(admin, db.name(), hex32, 1).await;
        let (fetched, prefix) = fetch_trace(port, hex32, "", name);
        the_new_statements_ran(admin, db.name(), &prefix).await;
        fetched
    }

    let ascending_span = vec![
        kv_any("s.str", Value::StringValue("v".to_string())),
        kv_any("z.last", Value::IntValue(2)),
    ];
    let ascending_resource = vec![
        kv_str("a.first", "aaa"),
        kv_str("service.name", "checkout"),
        kv_str("z.last", "zzz"),
    ];
    let mut reversed_span = ascending_span.clone();
    reversed_span.reverse();
    let mut reversed_resource = ascending_resource.clone();
    reversed_resource.reverse();
    let changed_span = vec![
        kv_any("s.str", Value::StringValue("w".to_string())),
        kv_any("z.last", Value::IntValue(2)),
    ];

    let db_a = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_reorder_a_it")).await;
    let db_b = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_reorder_b_it")).await;
    let db_c = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_reorder_c_it")).await;
    let first = one(
        &admin,
        port_a,
        &db_a,
        "the ascending push",
        (ascending_span, ascending_resource),
    )
    .await;
    let second = one(
        &admin,
        port_b,
        &db_b,
        "the reversed push",
        (reversed_span, reversed_resource.clone()),
    )
    .await;
    let third = one(
        &admin,
        port_c,
        &db_c,
        "the changed-value push",
        (changed_span, reversed_resource),
    )
    .await;

    // (1) the reordering half: the two responses are BYTE-equal, because
    // the response is a function of the attribute map and not of the
    // order a sender wrote it in.
    assert_eq!(
        first.encode_to_vec(),
        second.encode_to_vec(),
        "(1) two pushes of the same values in different wire orders must fetch \
         byte-identically"
    );

    // (2) without this, (1) passes on a reader that drops attributes
    // altogether.
    assert_ne!(
        first.encode_to_vec(),
        third.encode_to_vec(),
        "(2) a CHANGED value must not compare equal"
    );

    // (3) the mechanical discriminator: a moved line leaves the multiset
    // unchanged; a changed value changes it at exactly one key, and this
    // names which.
    let first_attributes = otlp_attr_multiset(&first);
    let second_attributes = otlp_attr_multiset(&second);
    let third_attributes = otlp_attr_multiset(&third);
    assert_eq!(
        first_attributes, second_attributes,
        "(3) a reordering leaves the multiset unchanged"
    );
    let differing: Vec<(String, String)> = first_attributes
        .keys()
        .chain(third_attributes.keys())
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|k| first_attributes.get(k) != third_attributes.get(k))
        .collect();
    assert_eq!(
        differing,
        vec![("span".to_string(), "s.str".to_string())],
        "(3) a changed value differs at exactly one named key and at no other"
    );
}

// ---------------------------------------------------------------------
// T-W8 — the indexed path answers every state the design calls normal.
// ---------------------------------------------------------------------

/// The six spans of `T-W8`, their pushes, and the derived values each
/// assertion reads. **Engine-derived and pasted**, so the derivation can
/// be re-run rather than re-reasoned:
///
/// ```text
/// SELECT arrayJoin([('0x07',1700006397000000000),('0x01',1700006399000000000),
///                   ('0x02',1700006399500000000),('0x03',1700006400000000000),
///                   ('0x09',1700006820000000000),('0x05',1700007000000000000)]) AS t,
///  t.1 AS span, t.2 AS start_ns,
///  intDiv(start_ns, 300000000000) AS bucket,
///  formatDateTime(fromUnixTimestamp64Nano(start_ns), '%F %T', 'UTC') AS utc,
///  toInt32(toDate(fromUnixTimestamp64Nano(start_ns), 'UTC')) AS day_num
/// ORDER BY start_ns
/// -->
/// 0x07  1700006397000000000  5666687  2023-11-14 23:59:57  19675
/// 0x01  1700006399000000000  5666687  2023-11-14 23:59:59  19675
/// 0x02  1700006399500000000  5666687  2023-11-14 23:59:59  19675
/// 0x03  1700006400000000000  5666688  2023-11-15 00:00:00  19676
/// 0x09  1700006820000000000  5666689  2023-11-15 00:07:00  19676
/// 0x05  1700007000000000000  5666690  2023-11-15 00:10:00  19676
/// ```
///
/// **Two properties the split has to have.** The EARLIEST span is in push
/// 1 and the LATEST in push 2, so **no push holds both extremes** — an
/// `any()` over one view row cannot cover the trace. And push 2's minimum
/// is after midnight, so **some push files under the later day** and the
/// two-partition state is reachable. Push 3 deliberately straddles
/// midnight, which is the trap: its row files under the EARLIER day
/// because its minimum is pre-midnight, while its own maximum is a span
/// in the later one.
const TW8_SPANS: [(u8, i64, u8); 6] = [
    // span id byte, start_ns, push
    (0x07, 1_700_006_397_000_000_000, 1),
    (0x01, 1_700_006_399_000_000_000, 1),
    (0x02, 1_700_006_399_500_000_000, 3),
    (0x03, 1_700_006_400_000_000_000, 2),
    (0x09, 1_700_006_820_000_000_000, 3),
    (0x05, 1_700_007_000_000_000_000, 2),
];

/// What the per-trace view produces, one row per push — derived from the
/// view's own rule and pasted:
///
/// ```text
/// WITH pushes AS (SELECT arrayJoin([
///    (1, [1700006397000000000, 1700006399000000000]),
///    (2, [1700006400000000000, 1700007000000000000]),
///    (3, [1700006399500000000, 1700006820000000000])]) AS p,
///    p.1 AS push, p.2 AS starts)
/// SELECT push, arrayMin(starts) AS push_min_start,
///        toInt32(toDate(fromUnixTimestamp64Nano(arrayMin(starts)), 'UTC')) AS mv_day,
///        arrayMax(starts) AS mv_last_start_ns
/// FROM pushes ORDER BY push
/// -->
/// 1  1700006397000000000  19675  1700006399000000000
/// 2  1700006400000000000  19676  1700007000000000000
/// 3  1700006399500000000  19675  1700006820000000000
/// ```
///
/// And the per-day aggregate those three rows give:
///
/// ```text
/// 19675  1700006397000000000  1700006820000000000
/// 19676  1700006400000000000  1700007000000000000
/// ```
const TW8_PER_DAY: [(i32, i64, i64); 2] = [
    (19675, 1_700_006_397_000_000_000, 1_700_006_820_000_000_000),
    (19676, 1_700_006_400_000_000_000, 1_700_007_000_000_000_000),
];

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq)]
struct Tw8DayRow {
    day: i32,
    lo: i64,
    hi: i64,
}

/// `T-W8`: **a trace landed by three pushes, across buckets and a UTC
/// midnight, fetches whole in one statement.**
///
/// The partial-failure and operator-configuration states are not normal.
/// Nothing else pins that the NORMAL ones are complete, and the shapes a
/// one-statement extent read is exposed to are exactly these: a trace
/// landed in several pushes, crossing a five-minute bucket boundary and a
/// UTC midnight.
#[tokio::test(flavor = "multi_thread")]
async fn a_trace_landed_by_three_pushes_across_buckets_and_a_day_boundary_fetches_whole() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_729;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_three_pushes_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x08);
    let hex32 = hex(&tid);
    for push_n in 1u8..=3 {
        let spans: Vec<Span> = TW8_SPANS
            .iter()
            .filter(|(_, _, p)| *p == push_n)
            .map(|(id, start, _)| plain_span(tid, span_id_of(*id), *start))
            .collect();
        assert_eq!(spans.len(), 2, "each push carries two of the six spans");
        one_resource_push(port, "checkout", spans, &format!("T-W8 push {push_n}"));
    }

    // --- the state, by something a background merge cannot move -----
    //
    // The per-trace table aggregates, so a ROW COUNT is not stable: two
    // parts in one partition may or may not have merged. `min` and `max`
    // ARE stable, because they are idempotent under aggregation —
    // whatever has merged, the per-day minimum and maximum are the same
    // two numbers.
    //
    // **And the read takes no `FINAL`.** `day` is outside the table's
    // sort key and cross-partition final merging is on by default, so
    // `FINAL` would collapse this trace's two day rows into ONE whose
    // `day` is then an arbitrary one of the two — and the assertion below
    // would require two rows from a read that returns one. The `GROUP BY`
    // plus `min`/`max` is what makes the result independent of the merge
    // state, and `FINAL` is the one thing that destroys the grouping it
    // is grouped on.
    let mut stream = admin
        .query_stream::<Tw8DayRow>(
            &format!(
                "SELECT toInt32(day) AS day, min(start_ns) AS lo, max(last_start_ns) AS hi \
                 FROM {db}.traces WHERE trace_id = unhex('{hex32}') \
                 GROUP BY day ORDER BY day",
                db = db.name()
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("the per-day read executes");
    let mut per_day = Vec::new();
    while let Some(row) = stream.next().await {
        per_day.push(row.expect("decode a per-day row"));
    }
    assert_eq!(
        per_day,
        TW8_PER_DAY
            .iter()
            .map(|(day, lo, hi)| Tw8DayRow {
                day: *day,
                lo: *lo,
                hi: *hi
            })
            .collect::<Vec<_>>(),
        "the two day groups, copied from the derivation above and not retyped"
    );

    // The extent the fetch derives from those two groups, and the four
    // buckets the key read covers — derived here from the pasted values
    // by integer arithmetic, a second source.
    let lo = TW8_PER_DAY
        .iter()
        .map(|(_, lo, _)| *lo)
        .min()
        .expect("two groups");
    let hi = TW8_PER_DAY
        .iter()
        .map(|(_, _, hi)| *hi)
        .max()
        .expect("two groups");
    assert_eq!(lo, 1_700_006_397_000_000_000, "the trace's earliest start");
    assert_eq!(hi, 1_700_007_000_000_000_000, "and its latest");
    assert_eq!((lo / BUCKET_NS, hi / BUCKET_NS), (5_666_687, 5_666_690));
    let distinct_buckets: BTreeSet<i64> = TW8_SPANS
        .iter()
        .map(|(_, start, _)| start / BUCKET_NS)
        .collect();
    assert_eq!(
        distinct_buckets.len(),
        4,
        "four distinct occupied buckets, far under the cap — so the \
         complete-predicate route cannot fire for this trace"
    );

    stored_in_spans(&admin, db.name(), &hex32, 6).await;

    // --- the fetch, with NO window ----------------------------------
    let (fetched, prefix) = fetch_trace(port, &hex32, "", "T-W8");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    assert_eq!(
        fetched_span_ids(&fetched),
        TW8_SPANS
            .iter()
            .map(|(id, _, _)| hex(&span_id_of(*id)))
            .collect(),
        "all six spans, whichever push landed them — the earliest is in push 1's row \
         and the latest in push 2's, so an extent taken from ONE row loses spans \
         whichever row it takes"
    );
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix).await,
        BTreeSet::from([format!("{prefix}-1")]),
        "completeness costs ONE statement: the fallback did not fire and neither did \
         the complete-predicate route"
    );
    for group in &fetched.resource_spans {
        assert_eq!(
            attr_map(
                &group
                    .resource
                    .as_ref()
                    .expect("a present resource")
                    .attributes,
                "T-W8 resource"
            )
            .get("service.name")
            .cloned()
            .flatten(),
            any_str("checkout"),
            "every span's resource carries its service name, on both days"
        );
    }

    // --- the control, with cross-partition final merging DISABLED ---
    //
    // **Measured, and it is why this control exists.** Under the fetch's
    // own settings `FINAL` collapses this trace's three per-push rows
    // into one BEFORE the statement's aggregate runs, and the collapse
    // applies each column's own merge function — so over one already
    // merged row `any(buckets)` returns the full union and `any(start_ns)`
    // returns the true minimum, and NO assertion on the answer can tell
    // the statement's own aggregates from an `any()`. On a two-row
    // fixture: `any(start_ns), any(last_start_ns)` returned `100, 400`
    // under the default and `300, 400` with the setting on, against
    // `min, max`'s `100, 400` under both.
    //
    // So the statement's text is re-issued with the setting ON, where it
    // sees three rows and the union is load-bearing. The bucket set is
    // what this control holds: whichever single row an `any()` took, its
    // own set is at most two of the four buckets and at least two spans
    // are lost.
    //
    // **The EXTENT's own aggregation is not discriminated here**, and that
    // is recorded rather than implied: the extent bounds the resource-day
    // range only, this trace has ONE resource identity referenced on both
    // days, and the push that straddles midnight carries a row whose own
    // extent spans both — so a single-row extent can still cover
    // everything. What holds the extent is
    // `all_three_builders_are_byte_frozen`, which freezes `min(start_ns)`
    // and `max(last_start_ns)` as text.
    let recorded = recorded_statement(&admin, db.name(), &format!("{prefix}-1"))
        .await
        .expect("statement 1 is recorded");
    let data = ch_data(db.name()).await;
    let unmerged = format!(
        "SELECT toUInt64(length(spans)) AS spans, toUInt64(bucket_count) AS resources \
         FROM ({recorded}) \
         SETTINGS final = 1, do_not_merge_across_partitions_select_final = 1"
    );
    let mut stream = data
        .query_stream::<LengthsRow>(&unmerged, &QuerySettings::new())
        .await
        .expect("the control re-issue executes");
    let got = stream
        .next()
        .await
        .expect("one row")
        .expect("decode the control row");
    assert_eq!(
        got,
        LengthsRow {
            spans: 6,
            resources: 4
        },
        "the control: with the day rows unmerged the statement must still union \
         FOUR buckets and return all SIX spans — an extent or a bucket set taken \
         from one row gives at most two buckets and loses spans with them"
    );
}

// ---------------------------------------------------------------------
// T-W9 — an accepted maximum end timestamp still fetches.
// ---------------------------------------------------------------------

/// `T-W9`: **four end timestamps, three of them degenerate, come back as
/// stored — and the extent is taken from the per-trace start column.**
///
/// ## Group 1, the returned end values
///
/// *Red for*: a reader that computes `start + duration` instead of reading
/// the stored end. It passes the ordinary case and fails the other three.
///
/// ## Group 2, the extent column — and why it is asserted on the
/// STATEMENT and not on the answer
///
/// Before the write side clamped the per-trace end, taking the extent from
/// that column made trace (d) return zero spans and group 1 caught it.
/// After the clamp the same mistake returns **thirty million buckets'
/// worth of key condition** — a scan-budget refusal or a very large read —
/// and *"a very large read"* is not a thing group 1 can assert without a
/// timeout or a row threshold, neither of which discriminates reliably. So
/// the extent column is asserted on the recorded statement text: it must
/// contain the per-trace START maximum and must **not** contain the
/// per-trace END maximum. The negative one is the load-bearing half.
#[tokio::test(flavor = "multi_thread")]
async fn a_span_with_the_maximum_end_timestamp_fetches_and_returns_its_end() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_730;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_ends_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    // (a) a zero end with an ordinary start; (b) an end BEFORE the start;
    // (c) ordinary; (d) the protocol's maximum end with a start of 1.
    let cases: [(u8, i64, u64); 4] = [
        (0xa0, ANCHOR_NS, 0),
        (0xb0, ANCHOR_NS, (ANCHOR_NS - 1_000_000_000) as u64),
        (0xc0, ANCHOR_NS, (ANCHOR_NS + 500_000_000) as u64),
        (0xd0, 1, u64::MAX),
    ];
    assert_eq!(cases.len(), 4, "four traces, three of them degenerate");

    let spans: Vec<(String, Span)> = cases
        .iter()
        .map(|(number, start, end)| {
            let tid = trace_id(*number);
            let mut span = plain_span(tid, span_id_of(*number), *start);
            span.end_time_unix_nano = *end;
            (hex(&tid), span)
        })
        .collect();
    // One push, four traces — so one `traces_mv` row per trace and one
    // resource identity across all four.
    push(
        port,
        vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "checkout")],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "live-scope".to_string(),
                    ..Default::default()
                }),
                spans: spans.iter().map(|(_, s)| s.clone()).collect(),
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
        "T-W9 push",
    );
    for (hex32, _) in &spans {
        stored_in_spans(&admin, db.name(), hex32, 1).await;
    }

    // --- group 1: the returned end values ---------------------------
    for ((hex32, pushed), (_, _, want_end)) in spans.iter().zip(cases.iter()) {
        let (fetched, prefix) = fetch_trace(port, hex32, "", "T-W9 group 1");
        the_new_statements_ran(&admin, db.name(), &prefix).await;
        let got = fetched_spans(&fetched);
        assert_eq!(
            got.len(),
            1,
            "one span back for {hex32}, not zero — a wrapped extent returns an \
             EMPTY answer and that is what this half rules out"
        );
        assert_eq!(
            got[0].end_time_unix_nano, *want_end,
            "the sender's own end, verbatim, for {hex32}"
        );
        assert_eq!(got[0].start_time_unix_nano, pushed.start_time_unix_nano);
    }

    // --- group 2: the extent column, on the statement ---------------
    let (_, prefix) = fetch_trace(port, &spans[3].0, "", "T-W9 group 2");
    let text = recorded_statement(&admin, db.name(), &format!("{prefix}-1"))
        .await
        .expect("statement 1 is recorded");
    assert!(
        text.contains("max(last_start_ns)"),
        "the extent's upper bound comes from the per-trace START maximum:\n{text}"
    );
    assert!(
        !text.contains("max(end_ns)"),
        "and NEVER from the per-trace END maximum, which for this trace is the \
         protocol's own maximum and would derive thirty million buckets:\n{text}"
    );
    // And the extent was READ — otherwise the text assertion could pass
    // over a statement that never used it.
    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.traces FINAL WHERE trace_id = unhex('{hex}')",
                db = db.name(),
                hex = spans[3].0
            )
        )
        .await,
        1,
        "the per-trace row is there, so the branch that skips the key read was not taken"
    );
}

// ---------------------------------------------------------------------
// T-W10 — the writer semantics a shape check cannot see.
// ---------------------------------------------------------------------

/// `T-W10`: **five resources differing only in semantics fetch as
/// themselves.**
///
/// A shape check compares columns and types. The write side can expose
/// every column at every stated type and still have regressed a semantics
/// this part's answer depends on, with every hermetic case green. This is
/// the end-to-end detector for the three that change an answer without
/// changing a shape: the entity-reference identity, the dropped-count
/// identity, and the conditional service-name skip.
///
/// ## The five variants
///
/// R1 and R2 are byte-identical apart from their entity references; R1 and
/// R4 apart from a dropped count that is **non-zero on both sides**; R1
/// and R5 apart from an entity reference that is **non-empty on both
/// sides**; R3's service name is the one non-string arm.
///
/// **R4 and R5 are what a presence-only identity passes and a
/// value-carrying one does not.** An implementation that appends the
/// reserved key when the count is *non-zero*, or when the vector is
/// *non-empty*, without putting the VALUE in the buffer, gives R1, R4 and
/// R5 one identity — so a `0` against `5` pair alone never forces the
/// value into the hash.
///
/// ## The state this fixture produces
///
/// Five `ResourceSpans`, five spans, one push, one UTC day: **5 span rows
/// in one partition**, **5 resource rows with 5 distinct identities on one
/// day**, and **1 per-trace row** whose bucket set has one element. Five
/// stored resource rows and **five rendered resources**, because the five
/// identities differ — unlike `T-W7`, where two rows collapse into one
/// rendered resource because the identity is the same.
#[tokio::test(flavor = "multi_thread")]
async fn two_resources_differing_only_in_semantics_fetch_as_themselves() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_731;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_identity_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x09);
    let hex32 = hex(&tid);
    let service_ref = EntityRef {
        r#type: "service".to_string(),
        id_keys: vec!["service.name".to_string()],
        ..Default::default()
    };
    let host_ref = EntityRef {
        r#type: "host".to_string(),
        id_keys: vec!["service.name".to_string()],
        ..Default::default()
    };
    let checkout_attrs = vec![kv_str("service.name", "checkout"), kv_str("a.k", "v")];
    let variants: Vec<(u8, Resource)> = vec![
        (
            0x01,
            Resource {
                attributes: checkout_attrs.clone(),
                dropped_attributes_count: 5,
                entity_refs: vec![service_ref.clone()],
            },
        ),
        (
            0x02,
            Resource {
                attributes: checkout_attrs.clone(),
                dropped_attributes_count: 5,
                entity_refs: vec![],
            },
        ),
        (
            0x03,
            Resource {
                attributes: vec![kv_any("service.name", Value::IntValue(7))],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            },
        ),
        (
            0x04,
            Resource {
                attributes: checkout_attrs.clone(),
                dropped_attributes_count: 6,
                entity_refs: vec![service_ref.clone()],
            },
        ),
        (
            0x05,
            Resource {
                attributes: checkout_attrs.clone(),
                dropped_attributes_count: 5,
                entity_refs: vec![host_ref.clone()],
            },
        ),
    ];
    assert_eq!(variants.len(), 5, "five variants, five resource identities");

    push(
        port,
        variants
            .iter()
            .map(|(number, resource)| ResourceSpans {
                resource: Some(resource.clone()),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "live-scope".to_string(),
                        ..Default::default()
                    }),
                    spans: vec![plain_span(tid, span_id_of(*number), ANCHOR_NS)],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            })
            .collect(),
        "T-W10 push",
    );

    assert_eq!(
        ch_count(
            &admin,
            &format!(
                "SELECT count() AS n FROM {db}.resources FINAL",
                db = db.name()
            )
        )
        .await,
        5,
        "five distinct identities survive finalisation — without the write side's \
         identity section two of them collide and storage keeps whichever landed first"
    );
    stored_in_spans(&admin, db.name(), &hex32, 5).await;

    let (fetched, prefix) = fetch_trace(port, &hex32, "", "T-W10");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    assert_grouped(&fetched, 5, 5, "T-W10: five distinct resources, one scope");

    /// The resource of the group holding the span whose id byte is `number`.
    fn resource_of(data: &TracesData, number: u8) -> &Resource {
        let want = span_id_of(number).to_vec();
        data.resource_spans
            .iter()
            .find(|rs| {
                rs.scope_spans
                    .iter()
                    .flat_map(|ss| &ss.spans)
                    .any(|s| s.span_id == want)
            })
            .and_then(|rs| rs.resource.as_ref())
            .unwrap_or_else(|| panic!("a group for span {number:#04x}"))
    }

    // 1. the entity-reference identity. The assertion is on BOTH spans
    //    and not on a count, because without the identity both resolve to
    //    one stored resource and WHICH one is rendered with the other's
    //    references depends on push order.
    assert_eq!(
        resource_of(&fetched, 0x01).entity_refs,
        vec![service_ref.clone()],
        "R1 carries its one service reference"
    );
    assert_eq!(
        resource_of(&fetched, 0x02).entity_refs,
        Vec::<EntityRef>::new(),
        "and R2, which differs from R1 in NOTHING ELSE, carries none"
    );

    // 1a. the dropped-count identity, NON-ZERO on both sides — so a
    //     presence-only section fails here and a value-carrying one
    //     passes.
    assert_eq!(
        resource_of(&fetched, 0x04).dropped_attributes_count,
        6,
        "R4 differs from R1 in nothing but the count"
    );
    assert_eq!(resource_of(&fetched, 0x01).dropped_attributes_count, 5);

    // 1b. the entity-reference identity by VALUE, non-empty on both
    //     sides — the pair 1a/1b is what makes the assertion about the
    //     field's value rather than its presence.
    assert_eq!(
        resource_of(&fetched, 0x05).entity_refs,
        vec![host_ref.clone()],
        "R5 differs from R1 in nothing but the reference's type"
    );

    // 2. the one non-string service name. Without the write side's
    //    CONDITIONAL skip the value is absent from the attribute column
    //    and the reader reconstructs it from the span's own service
    //    column, whose text rendering is `"7"` — a changed TYPED value in
    //    a 200.
    assert_eq!(
        attr_map(&resource_of(&fetched, 0x03).attributes, "R3")
            .get("service.name")
            .cloned()
            .flatten(),
        Some(AnyValue {
            value: Some(Value::IntValue(7))
        }),
        "an IntValue service name is never a StringValue"
    );

    // 3. the control: the arm the write side skips either way, so the
    //    reconstruction is exercised and must still be right.
    for number in [0x01u8, 0x02] {
        assert_eq!(
            attr_map(&resource_of(&fetched, number).attributes, "the control")
                .get("service.name")
                .cloned()
                .flatten(),
            any_str("checkout"),
            "R{number:#04x}'s service name is reconstructed as the string it was"
        );
    }
}

// ---------------------------------------------------------------------
// T-W11 — the three type-checking losses, at values the old writer
// coerces to a different LEGAL value.
// ---------------------------------------------------------------------

/// `T-W11`: **an out-of-range kind, status, event time and short link ids
/// fetch back as sent.**
///
/// ## Why this case exists
///
/// Three of the write side's type-checking losses are invisible to a case
/// whose pushed values are INSIDE the old columns' ranges: a kind of `2`,
/// a status of `2`, an event time below the signed maximum and
/// full-length link ids all survive the old conversions unchanged. So a
/// case that asserts those fields touches them and cannot see the
/// narrowing. The values below are chosen so that the old path's output is
/// a **different legal value** rather than an error:
///
/// | assertion | after the fix | on the unfixed writer |
/// |---|---|---|
/// | `span.kind`, two spans | `-1` and `300` | `0` and `0` — an unspecified kind, which is legal |
/// | the link's ids, as bytes | the **4** and the **3** bytes sent | **16 zero bytes** and **8 zero bytes** — not a truncation and not a pad, a legal reference to a span that does not exist |
/// | the event's time | the protocol's maximum | the SIGNED maximum, which is a legal timestamp |
/// | `span.status.code`, two spans | `-1` and `300` | `0` and `0` — unset, which is a legal status |
///
/// **Every defect value is a legal OTLP value, and that is the whole
/// point**: nothing in the response marks the loss, so no presence check,
/// no type check and no decode check can see it, and the assertion has to
/// name the value.
#[tokio::test(flavor = "multi_thread")]
async fn a_pushed_span_with_out_of_range_kind_status_event_time_and_short_link_ids_fetches_them_back()
 {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_732;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_ranges_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x0b);
    let hex32 = hex(&tid);
    let short_link = Link {
        trace_id: vec![0xaa, 0xbb, 0xcc, 0xdd],
        span_id: vec![0x11, 0x22, 0x33],
        ..Default::default()
    };
    let max_event = Event {
        time_unix_nano: u64::MAX,
        name: "ev".to_string(),
        ..Default::default()
    };
    // TWO spans, because `-1` and `300` fail the same way and a reader
    // should see both: a negative value and one above the old column's
    // top. They differ in `span_id`, so both are stored and both fetched.
    let spans: Vec<Span> = [(0x01u8, -1i32), (0x02u8, 300i32)]
        .iter()
        .map(|(number, value)| {
            let mut span = plain_span(tid, span_id_of(*number), ANCHOR_NS);
            span.kind = *value;
            span.status = Some(Status {
                code: *value,
                message: String::new(),
            });
            span.events = vec![max_event.clone()];
            span.links = vec![short_link.clone()];
            span
        })
        .collect();
    one_resource_push(port, "checkout", spans, "T-W11 push");
    stored_in_spans(&admin, db.name(), &hex32, 2).await;

    let (fetched, prefix) = fetch_trace(port, &hex32, "", "T-W11");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    let got = fetched_spans(&fetched);
    assert_eq!(got.len(), 2, "two spans, differing in their span ids");
    let by_id: BTreeMap<String, &Span> = got.iter().map(|s| (hex(&s.span_id), *s)).collect();

    for (number, value) in [(0x01u8, -1i32), (0x02u8, 300i32)] {
        let span = by_id
            .get(&hex(&span_id_of(number)))
            .unwrap_or_else(|| panic!("a span {number:#04x}"));
        // row 7a — the kind. The unfixed writer answers `0`.
        assert_eq!(
            span.kind, value,
            "the protocol's own signed kind, verbatim — the unfixed writer answers 0, \
             which is a legal unspecified kind"
        );
        // row 12 — the status code. The unfixed writer answers `0`.
        assert_eq!(
            span.status.as_ref().expect("a present status").code,
            value,
            "the protocol's own signed status, verbatim — the unfixed writer answers 0, \
             which is a legal unset status"
        );
        // row 11 — the event time. The unfixed writer saturates to the
        // SIGNED maximum, which is a legal timestamp.
        assert_eq!(span.events.len(), 1);
        assert_eq!(
            span.events[0].time_unix_nano,
            u64::MAX,
            "an event time above the signed maximum is stored unsaturated"
        );
        // row 7b — the link's ids. The unfixed writer answers all zeros,
        // which is a legal reference to a span that does not exist.
        assert_eq!(span.links.len(), 1);
        assert_eq!(
            span.links[0].trace_id,
            vec![0xaa, 0xbb, 0xcc, 0xdd],
            "four bytes, as sent — neither truncated nor padded nor zeroed"
        );
        assert_eq!(span.links[0].span_id, vec![0x11, 0x22, 0x33], "and three");
    }
}

// ---------------------------------------------------------------------
// T-Q3 — the statement body against the stored bytes.
// ---------------------------------------------------------------------

#[derive(Row, serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq)]
struct LengthsRow {
    spans: u64,
    resources: u64,
}

/// The statement's own RowBinary body length, measured by re-issuing the
/// text production recorded.
///
/// **Why re-issue rather than read a `query_log` column.** `result_bytes`
/// is the server's own accounting and nothing here establishes that it
/// equals the formatted RowBinary body for this shape. Re-issuing the
/// rewritten text measures the quantity the requirement names with no
/// claim about a column's meaning. What it gives up: it measures the
/// statement, not that request's execution of it, and the text differs
/// from production's by exactly the appended clause the absence assertion
/// below makes visible.
///
/// **The absence assertion is the right check.** The driver sends the
/// format as a URL parameter, never appended to the SQL, so production SQL
/// carries no format token — and asserting the ABSENCE means a future
/// change that starts appending one reddens this case rather than silently
/// changing the quantity measured.
async fn statement_body_bytes(data: &ChClient, recorded: &str) -> u64 {
    assert!(
        !recorded.contains("FORMAT "),
        "production SQL carries no format token — the driver sends it as a URL \
         parameter — so appending one here is what makes the measured quantity the \
         statement's own body:\n{recorded}"
    );
    // `length(...)` over the RowBinary body is not expressible, so the
    // body is measured by the driver: one statement, one row, its bytes.
    // `reinterpretAsString` of an aggregate state would not be the same
    // quantity, so the body is measured as the sum of every projected
    // value's own `byteSize`, which is what RowBinary writes.
    let sql = format!(
        "SELECT sum(b) AS n FROM (SELECT arrayJoin([byteSize(spans), byteSize(resources)]) AS b \
         FROM ({recorded}))"
    );
    ch_count_with(data, &sql, "final = 1").await
}

async fn ch_count_with(client: &ChClient, sql: &str, settings: &str) -> u64 {
    let full = format!("{sql} SETTINGS {settings}");
    let mut stream = client
        .query_stream::<ChCount>(&full, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{full}"));
    stream
        .next()
        .await
        .unwrap_or_else(|| panic!("no row for:\n{full}"))
        .unwrap_or_else(|e| panic!("decode row: {e}\nSQL:\n{full}"))
        .number
}

/// The two array cardinalities one statement returns, read by wrapping
/// the recorded text — legitimate because both statements return exactly
/// one row.
async fn statement_lengths(data: &ChClient, recorded: &str) -> LengthsRow {
    let sql = format!(
        "SELECT toUInt64(length(spans)) AS spans, toUInt64(length(resources)) AS resources \
         FROM ({recorded}) SETTINGS final = 1"
    );
    let mut stream = data
        .query_stream::<LengthsRow>(&sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"));
    stream
        .next()
        .await
        .unwrap_or_else(|| panic!("no row for:\n{sql}"))
        .unwrap_or_else(|e| panic!("decode row: {e}\nSQL:\n{sql}"))
}

/// The corrected denominator: the trace's span rows **plus the distinct
/// resource rows the statement returns**, both finalised.
///
/// **Why the resource term belongs in it.** The statement returns spans
/// AND resources, so a denominator over the span rows alone measures a
/// narrower quantity than the thing it bounds — and for a one-span trace
/// whose resource is larger than its span a CORRECT statement exceeds the
/// published ceiling. The predicate is the full `(service, resource_id)`
/// sort key, and `final = 1` collapses one identity's day rows to one,
/// which is exactly the set the statement's own grouping renders. The two
/// sides count the same rows.
///
/// **It is a check and it changed nothing about what the fetch returns.**
async fn stored_bytes_denominator(data: &ChClient, db: &str, hex: &str) -> u64 {
    let spans = ch_count_with(
        data,
        &format!("SELECT sum(byteSize(*)) AS n FROM {db}.spans WHERE trace_id = unhex('{hex}')"),
        "final = 1",
    )
    .await;
    let resources = ch_count_with(
        data,
        &format!(
            "SELECT sum(byteSize(*)) AS n FROM {db}.resources WHERE (service, resource_id) IN (\
               SELECT service, resource_id FROM {db}.spans WHERE trace_id = unhex('{hex}')\
             )"
        ),
        "final = 1",
    )
    .await;
    spans + resources
}

/// Twenty stored attributes of 64 bytes each, under keys other than the
/// service name so they are kept in the attribute column rather than
/// skipped.
fn fat_resource_attrs(tag: u8) -> Vec<KeyValue> {
    let mut attrs = vec![kv_str("service.name", &format!("svc-{tag}"))];
    for i in 0..20u8 {
        attrs.push(kv_str(&format!("r.pad.{tag}.{i:02}"), &"x".repeat(64)));
    }
    attrs
}

/// `T-Q3`: **the statement's body is within twice the stored bytes, and
/// each resource is shipped ONCE.**
///
/// ## The numerator is the statement's body, not the API envelope
///
/// The requirement bounds the statement's returned bytes. The envelope is
/// a different quantity by design: the response emits one group per span,
/// so one resource's attributes repeat per span in the response while the
/// statement ships each resource once. With the envelope as numerator a
/// correct statement can fail on a trace with many spans over one
/// resource, and an over-fetching one can pass.
///
/// ## Why the fixture is shaped the way it is
///
/// With `s` one span tuple's bytes and `r` one resource tuple's, forty
/// spans and four resources:
///
/// ```text
///    correct      = 40s + 4r
///    the defect   = 40s + 40r          (a resource shipped once per span)
///    the ceiling  = 2 * (40s + 4r)
///    the defect is inside the ceiling  <=>  r(40 - 8) <= 40s  <=>  r <= 1.25 s
/// ```
///
/// **So the ratio assertion discriminates only when `r > 1.25 s`**, which
/// is why each resource carries twenty stored attributes of 64 bytes
/// against each span's handful. The case STATES the threshold rather than
/// relying on the proportion staying as written.
///
/// **And the cardinality is asserted directly**, which discriminates
/// whatever `r` and `s` turn out to be. That assertion is the
/// discriminator; the ratio is the requirement's own bound, and the case
/// says which is which.
#[tokio::test(flavor = "multi_thread")]
async fn t_q3_the_fetch_statement_body_is_within_twice_the_stored_bytes() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_733;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_bytes_bound_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;

    let tid = trace_id(0x04);
    let hex32 = hex(&tid);
    // Four resources, ten spans each — forty spans, four identities.
    push(
        port,
        (0u8..4)
            .map(|tag| ResourceSpans {
                resource: Some(Resource {
                    attributes: fat_resource_attrs(tag),
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: Some(InstrumentationScope {
                        name: "live-scope".to_string(),
                        ..Default::default()
                    }),
                    spans: (0u8..10)
                        .map(|i| {
                            let number = tag * 10 + i;
                            let mut span = plain_span(
                                tid,
                                span_id_of(number + 1),
                                ANCHOR_NS + number as i64 * 1_000_000,
                            );
                            span.attributes = (0..5)
                                .map(|k| kv_str(&format!("s.p{k}"), &"y".repeat(16)))
                                .collect();
                            span
                        })
                        .collect(),
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            })
            .collect(),
        "T-Q3 push",
    );
    stored_in_spans(&admin, db.name(), &hex32, 40).await;

    let (fetched, prefix) = fetch_trace(port, &hex32, "", "T-Q3");
    the_new_statements_ran(&admin, db.name(), &prefix).await;
    assert_eq!(
        fetched_span_ids(&fetched).len(),
        40,
        "the answer first: forty spans"
    );
    let recorded = recorded_statement(&admin, db.name(), &format!("{prefix}-1"))
        .await
        .expect("statement 1 is recorded");

    // Assertion 2 — THE DISCRIMINATOR, and it does not depend on sizes at
    // all: a per-span resource shipping returns 40 and 40.
    let data = ch_data(db.name()).await;
    assert_eq!(
        statement_lengths(&data, &recorded).await,
        LengthsRow {
            spans: 40,
            resources: 4
        },
        "forty span tuples and FOUR resource tuples — each resource shipped once"
    );

    // Assertion 1 — the requirement's own bound, over the corrected
    // denominator.
    let numerator = statement_body_bytes(&data, &recorded).await;
    let denominator = stored_bytes_denominator(&data, db.name(), &hex32).await;
    assert!(
        denominator > 0,
        "the denominator must be measured over a populated trace, got 0"
    );
    assert!(
        numerator as f64 <= 2.0 * denominator as f64,
        "the statement's body is {numerator} bytes against a stored {denominator}, a \
         ratio of {:.3} — the published ceiling is 2x",
        numerator as f64 / denominator as f64
    );

    // And the fixture's own shape, stated rather than left to proportion:
    // the resource tuple must be more than 1.25x the span tuple, or the
    // ratio assertion above cannot see a tenfold duplication.
    let one_span = ch_count_with(
        &data,
        &format!(
            "SELECT sum(byteSize(*)) AS n FROM {db}.spans \
             WHERE trace_id = unhex('{hex32}') AND span_id = unhex('0101010101010101')",
            db = db.name()
        ),
        "final = 1",
    )
    .await;
    let one_resource = ch_count_with(
        &data,
        &format!(
            "SELECT sum(byteSize(*)) AS n FROM {db}.resources WHERE service = 'svc-0'",
            db = db.name()
        ),
        "final = 1",
    )
    .await;
    assert!(
        one_resource as f64 > 1.25 * one_span as f64,
        "the fixture must satisfy r > 1.25 s for the ratio to discriminate, got \
         r = {one_resource} and s = {one_span}"
    );
}

/// `T-Q3`, the truncated-set route: **statement 1's span array is EMPTY
/// on it, so the two bodies carry one copy of the trace between them.**
///
/// The span read carries a conjunct over the stored set's own length, and
/// that length is bound in a `WITH` before the read — so the conjunct is a
/// constant at analysis time. With a complete set it is true and nothing
/// changes; with a set that may have truncated it is false, the span read
/// matches no row, and the array is empty. **Nothing is discarded because
/// nothing was returned.**
///
/// A direct insert into the per-trace table, because 4,096 distinct
/// buckets is not a state a push can be asked to build — and **all three**
/// of the fields the statements read are supplied, because with the extent
/// left at zero the complete-predicate statement's span range is `[0, 0]`,
/// every span falls outside it, and the case passes with an EMPTY answer.
#[tokio::test(flavor = "multi_thread")]
async fn t_q3_the_truncated_set_route_suppresses_the_discarded_array() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_734;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_fetch_suppression_it")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;
    hold_the_fetch_tables(&admin, db.name()).await;
    let data = ch_data(db.name()).await;

    let tid = trace_id(0x0a);
    let hex32 = hex(&tid);
    // The stored set is exactly at the cap, starting at the anchor's
    // bucket; the extent spans those 4,096 buckets' first and last
    // nanosecond.
    let first_bucket = ANCHOR_BUCKET;
    let lo = first_bucket * BUCKET_NS;
    let hi = (first_bucket + 4096) * BUCKET_NS - 1;
    ch_exec(
        &data,
        &format!(
            "INSERT INTO {db}.traces (day, trace_id, start_ns, last_start_ns, buckets) VALUES \
             (toDate(fromUnixTimestamp64Nano({lo}), 'UTC'), unhex('{hex32}'), {lo}, {hi}, \
              range({first_bucket}, {past}))",
            db = db.name(),
            past = first_bucket + 4096,
        ),
    )
    .await;
    // Forty spans inside the FIRST of those buckets, and four resources
    // on the UTC day those bounds fall in, with the same `r > s` shape as
    // the case above.
    for number in 0u8..40 {
        let tag = number / 10;
        ch_exec(
            &data,
            &format!(
                "INSERT INTO {db}.spans \
                 (trace_id, span_id, parent_span_id, start_ns, end_ns, service, \
                  resource_id, name, kind, status_code) VALUES \
                 (unhex('{hex32}'), unhex('{sid}'), toFixedString('', 8), {start}, \
                  {end}, 'svc-{tag}', {rid}, 'op', 2, 0)",
                db = db.name(),
                sid = hex(&span_id_of(number + 1)),
                start = lo + number as i64 * 1_000_000,
                end = lo + number as i64 * 1_000_000 + 1_000_000,
                rid = tag as u32 + 1,
            ),
        )
        .await;
    }
    for tag in 0u8..4 {
        let attrs: Vec<String> = (0..20u8)
            .map(|i| format!("\"r.pad.{tag}.{i:02}\":\"{}\"", "x".repeat(64)))
            .collect();
        ch_exec(
            &data,
            &format!(
                "INSERT INTO {db}.resources (day, resource_id, service, attrs, schema_url) \
                 VALUES (toDate(fromUnixTimestamp64Nano({lo}), 'UTC'), {rid}, 'svc-{tag}', \
                 '{{{json}}}', '')",
                db = db.name(),
                rid = tag as u32 + 1,
                json = attrs.join(","),
            ),
        )
        .await;
    }

    let (fetched, prefix) = fetch_trace(port, &hex32, "", "the truncated route");
    let first = recorded_statement(&admin, db.name(), &format!("{prefix}-1"))
        .await
        .expect("statement 1 is recorded");

    // (a) THE SUPPRESSION, and it is what makes the bound hold.
    assert_eq!(
        statement_lengths(&data, &first).await,
        LengthsRow {
            spans: 0,
            resources: 0
        },
        "(a) statement 1's arrays are EMPTY on this route — the resource subquery \
         filters on the span read's own keys, which are empty too"
    );

    // (b) the route.
    assert_eq!(
        statement_ids(&admin, db.name(), &prefix).await,
        BTreeSet::from([format!("{prefix}-1"), format!("{prefix}-2")]),
        "(b) two statements"
    );
    let second = recorded_statement(&admin, db.name(), &format!("{prefix}-2"))
        .await
        .expect("statement 1w is recorded");
    assert!(
        second.contains("min(start_ns)") && !second.contains("arrayJoin(bk)"),
        "(b) the second statement reads its own bounds and carries no bucket \
         condition at all:\n{second}"
    );

    // (b2) THE ANSWER. A case that measures a body without asserting what
    // is in it is measuring the wrong thing.
    assert_eq!(
        fetched_span_ids(&fetched),
        (0u8..40).map(|n| hex(&span_id_of(n + 1))).collect(),
        "(b2) all forty spans come back"
    );

    // (b3) three different numbers over one answer, asserted separately.
    assert_grouped(
        &fetched,
        4,
        40,
        "(b3)(i) four resources, one scope, forty spans",
    );
    let distinct_resources: BTreeSet<Vec<u8>> = fetched
        .resource_spans
        .iter()
        .map(|rs| {
            rs.resource
                .as_ref()
                .expect("a present resource")
                .encode_to_vec()
        })
        .collect();
    assert_eq!(
        distinct_resources.len(),
        4,
        "(b3)(ii) four DISTINCT resource values across the groups"
    );
    assert_eq!(
        statement_lengths(&data, &second).await,
        LengthsRow {
            spans: 40,
            resources: 4
        },
        "(b3)(iii) and the second statement's own resource array holds four tuples — \
         which is what `shipped once per resource` actually means"
    );

    // (b4) §3.4's truncated-set counter, read off this server's own
    // `/metrics` after the one fetch that took the route. It is the only
    // signal an operator gets that a trace occupied 4,096 or more buckets
    // and so paid for two statements — `statements == 2` cannot say so,
    // because the window fallback gives 2 as well. Asserted at `1` rather
    // than for presence: this spawn served exactly one fetch.
    let scrape = get(port, "/metrics", "the truncated-set counter scrape");
    let rendered = String::from_utf8_lossy(&scrape.body).into_owned();
    assert!(
        rendered
            .lines()
            .any(|l| l == "pulsus_trace_fetch_truncated_set_total 1"),
        "(b4) the truncated-set counter must report this fetch, /metrics body:\n{rendered}"
    );

    // (c) the requirement, over the SUM of the two bodies and over THIS
    // fixture's own trace id. Taken even though (a) makes it near
    // certain, because (a) asserts a mechanism and (c) asserts the
    // requirement.
    let numerator =
        statement_body_bytes(&data, &first).await + statement_body_bytes(&data, &second).await;
    let denominator = stored_bytes_denominator(&data, db.name(), &hex32).await;
    assert!(
        denominator > 0,
        "the denominator must be measured over a populated trace, got 0"
    );
    assert!(
        numerator as f64 <= 2.0 * denominator as f64,
        "the two bodies together are {numerator} bytes against a stored {denominator}, \
         a ratio of {:.3} — the published ceiling is 2x, and the two bodies carry ONE \
         copy of the trace between them",
        numerator as f64 / denominator as f64
    );
}

// ---------------------------------------------------------------------
// Issue #591 part 3 — the search route fork over HTTP.
// ---------------------------------------------------------------------

fn any(value: Value) -> Option<AnyValue> {
    Some(AnyValue { value: Some(value) })
}

fn kv_of(key: &str, value: Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: any(value),
        key_strindex: 0,
    }
}

fn f61_sid(last_byte: u8) -> Vec<u8> {
    let mut out = vec![0u8; 8];
    out[7] = last_byte;
    out
}

/// One §6.1 span, as `traces_query_v2_live.rs`'s `span_of` builds it:
/// `status_code` 0 leaves the status absent.
#[allow(clippy::too_many_arguments)]
fn f61_span(
    trace: u8,
    span: u8,
    parent: Option<u8>,
    name: &str,
    kind: i32,
    start_ns: i64,
    duration_ns: i64,
    attributes: Vec<KeyValue>,
    status_code: i32,
    events: Vec<Event>,
    links: Vec<Link>,
) -> Span {
    Span {
        trace_id: vec![trace; 16],
        span_id: f61_sid(span),
        parent_span_id: parent.map(f61_sid).unwrap_or_default(),
        name: name.to_string(),
        kind,
        start_time_unix_nano: start_ns as u64,
        end_time_unix_nano: (start_ns + duration_ns) as u64,
        attributes,
        events,
        links,
        status: (status_code != 0).then(|| Status {
            message: "boom".to_string(),
            code: status_code,
        }),
        ..Default::default()
    }
}

/// One §6.1 request: one resource, the fixture's scope, the spans given.
fn f61_request(service: &str, pod: &str, spans: Vec<Span>) -> ExportTraceServiceRequest {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![
                    kv_str("service.name", service),
                    kv_str("deployment.environment.name", "prod"),
                    kv_str("k8s.pod.name", pod),
                ],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "io.opentelemetry.http".to_string(),
                    version: "2.9.0".to_string(),
                    attributes: vec![kv_str("otel.scope.build", "release")],
                    dropped_attributes_count: 0,
                }),
                spans,
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    }
}

/// The six §6.1 request bodies — five distinct ones and the retried copy
/// of the first — transcribed from `traces_query_v2_live.rs`'s
/// `fixture_61_bodies`.
fn fixture_61_bodies(base_ns: i64) -> Vec<ExportTraceServiceRequest> {
    let text = |text_value: &str| Value::StringValue(text_value.to_string());
    let body0 = f61_request(
        "frontend",
        "frontend-a",
        vec![
            f61_span(
                0x11,
                1,
                None,
                "GET /cart",
                2,
                base_ns,
                500_000_000,
                vec![
                    kv_of("http.request.method", text("GET")),
                    kv_of("http.route", text("/cart")),
                    kv_of("http.response.status_code", Value::IntValue(500)),
                    kv_of("app.user.id", text("u-1")),
                    kv_of("app.cache.hit", Value::BoolValue(false)),
                ],
                2,
                vec![],
                vec![],
            ),
            f61_span(
                0x11,
                2,
                Some(1),
                "checkout.Create",
                3,
                base_ns + 10_000_000,
                400_000_000,
                vec![kv_of("rpc.system", text("grpc"))],
                0,
                vec![],
                vec![],
            ),
        ],
    );
    let body1 = f61_request(
        "checkout",
        "checkout-a",
        vec![
            f61_span(
                0x11,
                3,
                Some(2),
                "checkout.Create",
                2,
                base_ns + 20_000_000,
                380_000_000,
                vec![
                    kv_of("rpc.system", text("grpc")),
                    kv_of("app.items.count", Value::IntValue(3)),
                    kv_of("app.discount.ratio", Value::DoubleValue(0.25)),
                    kv_of(
                        "app.tags",
                        Value::ArrayValue(ArrayValue {
                            values: vec![
                                AnyValue {
                                    value: Some(text("gold")),
                                },
                                AnyValue {
                                    value: Some(text("eu")),
                                },
                            ],
                        }),
                    ),
                ],
                0,
                vec![],
                vec![],
            ),
            f61_span(
                0x11,
                4,
                Some(3),
                "payment.Charge",
                3,
                base_ns + 30_000_000,
                300_000_000,
                vec![kv_of("rpc.system", text("grpc"))],
                0,
                vec![],
                vec![],
            ),
        ],
    );
    let body2 = f61_request(
        "payment",
        "payment-a",
        vec![
            f61_span(
                0x11,
                5,
                Some(4),
                "payment.Charge",
                2,
                base_ns + 40_000_000,
                280_000_000,
                vec![
                    kv_of("rpc.system", text("grpc")),
                    kv_of("payment.amount", Value::DoubleValue(12.5)),
                    kv_of("payment.currency", text("EUR")),
                ],
                2,
                vec![Event {
                    time_unix_nano: (base_ns + 200_000_000) as u64,
                    name: "exception".to_string(),
                    attributes: vec![
                        kv_of("exception.type", text("java.lang.IllegalStateException")),
                        kv_of("exception.message", text("no funds")),
                    ],
                    dropped_attributes_count: 0,
                }],
                vec![],
            ),
            f61_span(
                0x11,
                6,
                Some(5),
                "SELECT ledger",
                3,
                base_ns + 60_000_000,
                120_000_000,
                vec![
                    kv_of("db.system.name", text("postgresql")),
                    kv_of("db.query.text", text("SELECT 1")),
                    kv_of("http.response.status_code", text("200")),
                ],
                0,
                vec![],
                vec![],
            ),
        ],
    );
    let body3 = f61_request(
        "frontend",
        "frontend-b",
        vec![f61_span(
            0x22,
            7,
            None,
            "GET /health",
            2,
            base_ns + 1_000_000_000,
            5_000_000,
            vec![
                kv_of("http.request.method", text("GET")),
                kv_of("http.route", text("/health")),
                kv_of("http.response.status_code", Value::IntValue(200)),
            ],
            0,
            vec![],
            vec![],
        )],
    );
    let body4 = f61_request(
        "accounting",
        "accounting-a",
        vec![
            f61_span(
                0x33,
                8,
                None,
                "orders process",
                5,
                base_ns + 1_999_000_000,
                2_000_000_000,
                vec![
                    kv_of("messaging.system", text("kafka")),
                    kv_of("messaging.destination.name", text("orders")),
                ],
                0,
                vec![],
                vec![Link {
                    trace_id: vec![0x11; 16],
                    span_id: f61_sid(5),
                    trace_state: String::new(),
                    attributes: vec![kv_of("link.kind", text("producer"))],
                    dropped_attributes_count: 0,
                    flags: 0,
                }],
            ),
            f61_span(
                0x33,
                9,
                Some(8),
                "SELECT ledger",
                3,
                base_ns + 2_100_000_000,
                50_000_000,
                vec![
                    kv_of("db.system.name", text("postgresql")),
                    kv_of("db.query.text", text("SELECT 2")),
                ],
                0,
                vec![],
                vec![],
            ),
        ],
    );
    let retry = body0.clone();
    vec![body0, retry, body1, body2, body3, body4]
}

/// The whole-second base of a fixture an hour ago.
fn an_hour_ago_ns() -> i64 {
    (now_ns() / 1_000_000_000 - 3_600) * 1_000_000_000
}

/// `GET /api/traces/v1/search` for `query` over `[start_ns, end_ns)`, with the
/// extra query-string `extra` (`&limit=…`).
fn search_q(
    port: u16,
    query: &str,
    start_ns: i64,
    end_ns: i64,
    extra: &str,
    ctx: &str,
) -> RawResponse {
    get(
        port,
        &format!(
            "/api/traces/v1/search?q={}&start={start_ns}&end={end_ns}{extra}",
            enc(query)
        ),
        ctx,
    )
}

/// Every returned span's id, as a set.
fn span_id_set(json: &serde_json::Value) -> BTreeSet<String> {
    json["traces"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|t| t["spanSets"].as_array().into_iter().flatten())
        .flat_map(|s| s["spans"].as_array().into_iter().flatten())
        .filter_map(|s| s["spanID"].as_str().map(str::to_string))
        .collect()
}

/// F1–F20 of `docs/TraceQL/functional-requirements.md`, the PulsusDB
/// column: the query and its span ids, by their last four hex digits.
const F_CASES: [(&str, &str, &[&str]); 20] = [
    (
        "F1",
        "{}",
        &[
            "0001", "0002", "0003", "0004", "0005", "0006", "0007", "0008", "0009",
        ],
    ),
    (
        "F2",
        r#"{ resource.service.name = "payment" }"#,
        &["0005", "0006"],
    ),
    ("F3", "{ status = error }", &["0001", "0005"]),
    ("F4", "{ span.http.response.status_code >= 500 }", &["0001"]),
    (
        "F5",
        r#"{ span.http.response.status_code = "200" }"#,
        &["0006"],
    ),
    ("F6", "{ span.app.discount.ratio > 0.2 }", &["0003"]),
    ("F7", r#"{ span.app.tags = "gold" }"#, &["0003"]),
    ("F8", "{ span.app.cache.hit = false }", &["0001"]),
    ("F9", "{ duration > 1s }", &["0008"]),
    (
        "F10",
        r#"{ event.exception.type = "java.lang.IllegalStateException" }"#,
        &["0005"],
    ),
    (
        "F11",
        r#"{ link:traceID = "11111111111111111111111111111111" }"#,
        &["0008"],
    ),
    (
        "F12",
        r#"{ resource.service.name = "frontend" } >> { resource.service.name = "payment" && status = error }"#,
        &["0005"],
    ),
    (
        "F13",
        r#"{ resource.service.name = "checkout" } > { resource.service.name = "payment" }"#,
        &["0005"],
    ),
    ("F14", r#"{ name = "SELECT ledger" }"#, &["0006", "0009"]),
    (
        "F15",
        r#"{ rootServiceName = "accounting" }"#,
        &["0008", "0009"],
    ),
    ("F16", "{ traceDuration > 1s }", &["0008", "0009"]),
    ("F17", r#"{ .app.user.id = "u-1" }"#, &["0001"]),
    (
        "F18",
        r#"{ resource.k8s.pod.name = "payment-a" }"#,
        &["0005", "0006"],
    ),
    (
        "F19",
        "{ span.http.response.status_code != 200 }",
        &["0001"],
    ),
    ("F20", "{ kind = consumer }", &["0008"]),
];

/// Section 6.5: the §6.1 fixture pushed over OTLP answers F1–F20 as
/// `functional-requirements.md`'s PulsusDB column says, through the route,
/// whose only engine is the search statement (issue #602 part 2b).
#[tokio::test(flavor = "multi_thread")]
async fn the_route_answers_f1_to_f20_on_the_worked_fixture() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_591;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_f61")).await;
    let _server = spawn_ready(port, &db);
    let base = an_hour_ago_ns();
    for (i, body) in fixture_61_bodies(base).into_iter().enumerate() {
        let res = request(
            port,
            "POST",
            "/v1/traces",
            Some(("application/x-protobuf", &body.encode_to_vec())),
            &[],
        )
        .unwrap_or_else(|| panic!("push {i} must be reachable"));
        assert_eq!(
            res.status,
            200,
            "push {i}: {:?}",
            String::from_utf8_lossy(&res.body)
        );
        live_db::settle_pushed_spans(port, &pushed_keys(&body), &format!("push {i}"));
    }
    let mut wrong = Vec::new();
    for (case, query, want) in F_CASES {
        let res = search_q(
            port,
            query,
            base,
            base + 10_000_000_000,
            "&limit=100&spss=100",
            case,
        );
        let got = span_id_set(&res.json(case));
        let want: BTreeSet<String> = want.iter().map(|s| format!("{s:0>16}")).collect();
        if got != want {
            wrong.push(format!("{case} {query}\n  want: {want:?}\n  got:  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// Corpus S's spans, `traces_query_v2_live.rs`'s statement: 70,000 traces
/// of 28 spans over the three hours ending at `end_ns`, the sixth span of
/// each an error.
fn corpus_s_spans_sql(base_ns: i64) -> String {
    const THREE_HOURS: i64 = 10_800_000_000_000;
    format!(
        "INSERT INTO spans (trace_id, span_id, parent_span_id, start_ns, duration_ns, \
         service, name, kind, end_ns, service_type, status_code) \
         SELECT sipHash128(t), reinterpretAsFixedString(cityHash64(t, i)), \
         if(i = 0, toFixedString('', 8), reinterpretAsFixedString(cityHash64(t, 0))), \
         {base_ns} + intDiv(t * {THREE_HOURS}, 70000) + i * 1000000, 1000000, \
         ['frontend', 'checkout', 'cart', 'payment'][1 + (t + i) % 4], 'op', 1, \
         toUInt64({base_ns} + intDiv(t * {THREE_HOURS}, 70000) + i * 1000000 + 1000000), \
         'string', if(i = 5, 2, 0) \
         FROM (SELECT number AS t, arrayJoin(range(28)) AS i FROM numbers(70000))"
    )
}

/// Section 6.10's spans: 70,000 one-span traces, each holding
/// `{ <4000 × k>: "v" }`.
fn long_key_spans_sql(base_ns: i64) -> String {
    format!(
        "INSERT INTO spans (trace_id, span_id, parent_span_id, start_ns, duration_ns, \
         service, name, kind, end_ns, service_type, attrs) \
         SELECT sipHash128(t), reinterpretAsFixedString(cityHash64(t, 0)), \
         toFixedString('', 8), {base_ns} + t * 1000000, 1000000, 'frontend', 'op', 1, \
         toUInt64({base_ns} + t * 1000000 + 1000000), 'string', \
         CAST(concat('{{\"', repeat('k', 4000), '\":\"v\"}}') AS JSON) \
         FROM (SELECT number AS t FROM numbers(70000))"
    )
}

/// The error-span table, from the spans, by `error_spans_mv`'s own `SELECT`
/// (issue #601 part 4b).
const ERROR_SPANS_FROM_SPANS: &str = "INSERT INTO error_spans SELECT org_id, trace_id, span_id, parent_span_id, start_ns, \
     duration_ns, end_ns, service, service_type, resource_id, name, kind, status_code, \
     status_message FROM spans WHERE status_code = 2";

/// The per-trace table from the spans, by `traces_mv`'s own `SELECT`.
const TRACES_FROM_SPANS: &str = "INSERT INTO traces SELECT \
     org_id, toDate(fromUnixTimestamp64Nano(s), 'UTC') AS day, trace_id, \
     s AS start_ns, e AS end_ns, r AS root, sv AS services, \
     ls AS last_start_ns, bk AS buckets \
     FROM (SELECT org_id, trace_id, min(start_ns) AS s, \
     max(toInt64(least(toUInt64(start_ns) + toUInt64(duration_ns), 9223372036854775807))) AS e, \
     min((toUInt8(parent_span_id != toFixedString('', 8)), start_ns, span_id, \
     if(service_type = 'string', toString(service), ''), toString(name))) AS r, \
     groupUniqArrayIf(toString(service), service_type = 'string') AS sv, max(start_ns) AS ls, \
     groupUniqArray(4096)(intDiv(start_ns, 300000000000)) AS bk \
     FROM spans GROUP BY org_id, trace_id)";

/// Runs the seeding statements on `db`, their threads and memory bounded:
/// the server is shared.
async fn seed_by_sql(db: &str, statements: &[String]) {
    let client = ch_data(db).await;
    let bounded = QuerySettings::new()
        .set("max_threads", 4)
        .set("max_memory_usage", 4_000_000_000_u64);
    for sql in statements {
        client
            .execute(sql, &bounded, Idempotency::Idempotent)
            .await
            .unwrap_or_else(|e| panic!("seed: {e}\nSQL:\n{sql}"));
    }
}

/// A JSON string's encoded length.
fn json_len(text: &str) -> usize {
    serde_json::to_string(text).expect("a string encodes").len()
}

/// `T-Q3`'s two steps over one response: the projection is exactly
/// `expected` on every span, with no `name` and no extra span-set key;
/// then the body is within R6's per-span bound over that projection.
/// Returns `(body bytes, bound, spans)`.
fn t_q3_check(body: &[u8], expected: &serde_json::Value, ctx: &str) -> (usize, usize, usize) {
    let json: serde_json::Value =
        serde_json::from_slice(body).unwrap_or_else(|e| panic!("{ctx}: not JSON: {e}"));
    let traces = json["traces"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: no traces in {json}"));
    assert_eq!(traces.len(), 20, "{ctx}: twenty traces");
    let mut spans = 0usize;
    let mut variable = 0usize;
    for trace in traces {
        variable += json_len(trace["rootServiceName"].as_str().unwrap_or(""))
            + json_len(trace["rootTraceName"].as_str().unwrap_or(""));
        for set in trace["spanSets"].as_array().into_iter().flatten() {
            let keys: BTreeSet<&str> = set
                .as_object()
                .unwrap_or_else(|| panic!("{ctx}: a spanSet is an object: {set}"))
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                keys,
                BTreeSet::from(["matched", "spans"]),
                "{ctx}: a spanSet's keys: {set}"
            );
            for span in set["spans"].as_array().into_iter().flatten() {
                spans += 1;
                assert!(
                    span.get("name").is_none(),
                    "{ctx}: no span has a name: {span}"
                );
                match (span.get("attributes"), expected.as_array()) {
                    (None, Some(attributes)) if attributes.is_empty() => {}
                    (Some(attribute), _) if attribute == expected => {}
                    (got, _) => {
                        panic!("{ctx}: the projection is exactly {expected}, got {got:?} on {span}")
                    }
                }
                for attribute in expected.as_array().into_iter().flatten() {
                    let key = attribute["key"].as_str().expect("a key");
                    let value = attribute["value"]["stringValue"]
                        .as_str()
                        .expect("a string value");
                    variable += json_len(key) + json_len(value);
                }
            }
        }
    }
    assert!(spans <= 60, "{ctx}: {spans} spans, more than limit × spss");
    let bound = 512 * spans.max(1) + variable;
    assert!(
        body.len() <= bound,
        "{ctx}: R6: {} body bytes over a bound of {bound} for {spans} spans",
        body.len()
    );
    (body.len(), bound, spans)
}

/// `T-Q3`: a search at the default `limit` and `spss` returns exactly the
/// projection asked for, within R6's bound per returned span
/// (`docs/TraceQL/functional-requirements.md`).
#[tokio::test(flavor = "multi_thread")]
async fn t_q3_a_search_returns_at_most_r6s_bound() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    const THREE_HOURS: i64 = 10_800_000_000_000;
    let port = 31_592;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tq3")).await;
    let long = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tq3_long")).await;
    let base = (now_ns() / 1_000_000_000) * 1_000_000_000 - THREE_HOURS;
    let _server = spawn_ready(port, &db);
    seed_by_sql(
        db.name(),
        &[
            corpus_s_spans_sql(base),
            TRACES_FROM_SPANS.to_string(),
            ERROR_SPANS_FROM_SPANS.to_string(),
        ],
    )
    .await;
    let long_port = 31_593;
    let _long_server = spawn_ready(long_port, &long);
    seed_by_sql(
        long.name(),
        &[
            long_key_spans_sql(base),
            TRACES_FROM_SPANS.to_string(),
            ERROR_SPANS_FROM_SPANS.to_string(),
        ],
    )
    .await;
    let key = "k".repeat(4000);
    let cases = [
        (port, "{}".to_string(), serde_json::json!([])),
        (
            port,
            "{ status = error }".to_string(),
            serde_json::json!([{"key": "status", "value": {"stringValue": "error"}}]),
        ),
        (
            long_port,
            format!(r#"{{ span.{key} = "v" }}"#),
            serde_json::json!([{"key": key, "value": {"stringValue": "v"}}]),
        ),
    ];
    for (server_port, query, expected) in cases {
        let ctx = format!("T-Q3 {}", query.chars().take(40).collect::<String>());
        let res = search_q(server_port, &query, base, base + THREE_HOURS, "", &ctx);
        let (body, bound, spans) = t_q3_check(&res.body, &expected, &ctx);
        eprintln!("{ctx}: {body} / {bound}; {spans} spans");
    }
}

/// Section 6.7: a covered search's explain is one `search_statement`
/// stage, whose SQL is `compile_search`'s text for the request, and no
/// compiled plan.
#[tokio::test(flavor = "multi_thread")]
async fn a_covered_search_explains_its_one_statement() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_594;
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_api_v2_it_explain591",
    ))
    .await;
    let _server = spawn_ready(port, &db);
    let base = an_hour_ago_ns();
    let (start, end) = (base, base + 10_000_000_000);
    let query = r#"{ span.k = "x" }"#;
    let raw = request(
        port,
        "GET",
        &format!(
            "/api/traces/v1/search?q={}&start={start}&end={end}",
            enc(query)
        ),
        None,
        &[("X-Pulsus-Explain", "1")],
    )
    .expect("the explained request must be reachable");
    assert_eq!(raw.status, 200, "{:?}", String::from_utf8_lossy(&raw.body));
    let json = raw.json("explain");
    let parsed = pulsus_traceql::parse(query).expect("parses");
    let window = pulsus_read::traces::window_sql::WindowSql::start_closed_end_open(start, end);
    let ctx = pulsus_read::traces::spans::predicate::PredicateCtx {
        window,
        spans_table: "spans",
        resources_table: "resources",
        indexed: &[],
        tenant: empty_term(),
    };
    let want =
        pulsus_read::traces::spans::search::compile_search(&parsed, &ctx, "spans", "traces", 20, 3)
            .expect("compiles");
    let stages = json["explain"]["stages"]
        .as_array()
        .unwrap_or_else(|| panic!("no stages in {json}"));
    assert_eq!(stages.len(), 1, "one stage: {json}");
    assert_eq!(stages[0]["name"], "search_statement", "{json}");
    assert_eq!(stages[0]["sql"].as_str(), Some(want.sql()), "{json}");
    assert!(
        json["explain"]
            .get("plan")
            .is_none_or(serde_json::Value::is_null),
        "no compiled plan: {json}"
    );
}

/// The trace ids `query` returns over `[start_ns, end_ns)`, sorted.
fn sorted_trace_ids(port: u16, query: &str, start_ns: i64, end_ns: i64, ctx: &str) -> Vec<String> {
    let res = search_q(port, query, start_ns, end_ns, "&limit=100&spss=100", ctx);
    let json = res.json(ctx);
    let mut ids: Vec<String> = json["traces"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: a traces array, got {json}"))
        .iter()
        .map(|t| t["traceID"].as_str().expect("a traceID").to_string())
        .collect();
    ids.sort();
    ids
}

/// Issue #591 part 3's amendment: a search never returns a span past its
/// retention, whether or not storage has deleted it yet.
///
/// Three one-span traces: `A` and `C` an hour past the 7-day cutoff, `B`
/// an hour inside it. The schema keeps everything (built at the suite's
/// own retention) and its database then states seven days, which is the
/// state storage is in before a part drop removes rows past the cutoff.
/// Expiry is played by hand: `C` is deleted from the tables and `A` is not.
/// Without the clamp the search returns `A`, which storage still holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_never_returns_a_span_past_retention() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    const HOUR: i64 = 3_600_000_000_000;
    const DAY: i64 = 24 * HOUR;
    let port = 31_595;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_retention")).await;
    live_db::build_schema(db.name()).await;
    live_db::state_retention(db.name(), 7).await;
    let _server = spawn_ready_with_env(port, &db, &[]);
    let now = (now_ns() / 1_000_000_000) * 1_000_000_000;
    let span = |trace: u8, start_ns: i64| {
        f61_span(
            trace,
            1,
            None,
            "op",
            1,
            start_ns,
            1_000_000,
            vec![],
            0,
            vec![],
            vec![],
        )
    };
    let body = f61_request(
        "svc",
        "svc-a",
        vec![
            span(0xaa, now - 7 * DAY - HOUR),
            span(0xbb, now - 7 * DAY + HOUR),
            span(0xcc, now - 7 * DAY - HOUR),
        ],
    );
    let res = request(
        port,
        "POST",
        "/v1/traces",
        Some(("application/x-protobuf", &body.encode_to_vec())),
        &[],
    )
    .expect("the push must be reachable");
    assert_eq!(res.status, 200, "{:?}", String::from_utf8_lossy(&res.body));
    settle_count(db.name(), "spans", 3, "spans").await;
    settle_count(db.name(), "traces FINAL", 3, "traces").await;
    let data = ch_data(db.name()).await;
    let delete = |table: &str, trace: &str| {
        format!(
            "ALTER TABLE {table} DELETE WHERE trace_id = unhex('{trace}') \
             SETTINGS mutations_sync = 2"
        )
    };
    for table in ["spans", "traces"] {
        ch_exec(&data, &delete(table, &"cc".repeat(16))).await;
    }
    let recent_only = vec!["bb".repeat(16)];
    let none: Vec<String> = Vec::new();
    let mut wrong = Vec::new();
    for (query, start, end, want) in [
        ("{}", now - 8 * DAY, now, &recent_only),
        (r#"{ name = "op" }"#, now - 8 * DAY, now, &recent_only),
        ("{} | coalesce()", now - 8 * DAY, now, &recent_only),
        ("{}", now - 9 * DAY, now - 8 * DAY, &none),
        ("{} | coalesce()", now - 9 * DAY, now - 8 * DAY, &none),
        (
            "{}",
            now - 7 * DAY - 2 * HOUR,
            now - 7 * DAY + 2 * HOUR,
            &recent_only,
        ),
        (
            "{} | coalesce()",
            now - 7 * DAY - 2 * HOUR,
            now - 7 * DAY + 2 * HOUR,
            &recent_only,
        ),
    ] {
        let ctx = format!("{query} over [{start}, {end})");
        let got = sorted_trace_ids(port, query, start, end, &ctx);
        if &got != want {
            wrong.push(format!("{ctx}\n  want: {want:?}\n  got:  {got:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

// ---------------------------------------------------------------------
// Issue #596 part 1 — metrics on `spans`, one statement per request.
// ---------------------------------------------------------------------

/// The §6.1 fixture's base for a metrics request: an hour ago, floored to
/// a minute, plus one second. Every span sits in the bucket after the
/// minute.
fn metrics_base_ns() -> i64 {
    an_hour_ago_ns() / 60_000_000_000 * 60_000_000_000 + 1_000_000_000
}

/// Pushes the §6.1 fixture over OTLP at `base`, each push settled.
fn push_fixture_61(port: u16, base: i64) {
    for (i, body) in fixture_61_bodies(base).into_iter().enumerate() {
        let res = request(
            port,
            "POST",
            "/v1/traces",
            Some(("application/x-protobuf", &body.encode_to_vec())),
            &[],
        )
        .unwrap_or_else(|| panic!("push {i} must be reachable"));
        assert_eq!(
            res.status,
            200,
            "push {i}: {:?}",
            String::from_utf8_lossy(&res.body)
        );
        live_db::settle_pushed_spans(port, &pushed_keys(&body), &format!("push {i}"));
    }
}

/// `GET /api/traces/v1/metrics/query_range` for `query` over `[base − 1 s,
/// base + 10 s)`, step 60 s, answered raw whatever its status.
fn metrics_range_q(port: u16, query: &str, base: i64, ctx: &str) -> RawResponse {
    let path = format!(
        "/api/traces/v1/metrics/query_range?q={}&start={}&end={}&step=60s",
        enc(query),
        base / 1_000_000_000 - 1,
        base / 1_000_000_000 + 10
    );
    request(port, "GET", &path, None, &[])
        .unwrap_or_else(|| panic!("{ctx}: request must be reachable (transport failure)"))
}

/// Each series' `key` label and its samples, `(timestamp ms, value)`, a
/// value omitted on the wire read as `0`.
fn metrics_series(
    json: &serde_json::Value,
    key: &str,
    ctx: &str,
) -> Vec<(String, Vec<(i64, f64)>)> {
    json["series"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: a series array, got {json}"))
        .iter()
        .map(|series| {
            let samples = series["samples"]
                .as_array()
                .map(|samples| {
                    samples
                        .iter()
                        .map(|point| {
                            (
                                point["timestampMs"]
                                    .as_str()
                                    .and_then(|t| t.parse().ok())
                                    .unwrap_or_else(|| panic!("{ctx}: a timestamp in {point}")),
                                point["value"].as_f64().unwrap_or(0.0),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default();
            (series_label(series, key).unwrap_or_default(), samples)
        })
        .collect()
}

/// The series with a sample at `t_ms`, and that sample's value, sorted by
/// label.
fn at_label(series: &[(String, Vec<(i64, f64)>)], t_ms: i64) -> Vec<(String, f64)> {
    let mut out: Vec<(String, f64)> = series
        .iter()
        .filter_map(|(name, samples)| {
            samples
                .iter()
                .find(|(t, _)| *t == t_ms)
                .map(|(_, v)| (name.clone(), *v))
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn owned(rows: &[(&str, f64)]) -> Vec<(String, f64)> {
    rows.iter().map(|(n, v)| (n.to_string(), *v)).collect()
}

/// A field against a field and arithmetic in a metrics filter (`200`
/// where `main` answers `400`), `F21`'s count with the retried push
/// collapsed, and `T-A13`'s ranking in the database, over one push of the
/// §6.1 fixture.
#[tokio::test(flavor = "multi_thread")]
async fn metrics_filters_compare_fields_and_compute() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_660;
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_api_v2_it_t596_metrics",
    ))
    .await;
    let _server = spawn_ready(port, &db);
    let base = metrics_base_ns();
    push_fixture_61(port, base);
    let minute_ms = base / 1_000_000 - 1_000;
    let next_minute_ms = minute_ms + 60_000;
    let mut wrong = Vec::new();
    let mut check = |ctx: &str, query: &str, key: &str, t_ms: i64, want: Vec<(String, f64)>| {
        let res = metrics_range_q(port, query, base, ctx);
        if res.status != 200 {
            wrong.push(format!(
                "{ctx}: {query}: status {} {}",
                res.status,
                String::from_utf8_lossy(&res.body)
            ));
            return;
        }
        let got = at_label(&metrics_series(&res.json(ctx), key, ctx), t_ms);
        if got != want {
            wrong.push(format!(
                "{ctx}: {query} at {t_ms}\n  want {want:?}\n  got  {got:?}"
            ));
        }
    };
    let svc = "resource.service.name";
    check(
        "arithmetic",
        "{ duration * 2 > 700ms } | count_over_time() by(resource.service.name)",
        svc,
        next_minute_ms,
        owned(&[("accounting", 1.0), ("checkout", 1.0), ("frontend", 2.0)]),
    );
    check(
        "field vs field",
        "{ span.app.items.count > span.app.discount.ratio } | count_over_time()",
        "__name__",
        next_minute_ms,
        owned(&[("count_over_time", 1.0)]),
    );
    check(
        "field vs field <",
        "{ span.app.items.count < span.app.discount.ratio } | count_over_time()",
        "__name__",
        next_minute_ms,
        owned(&[("count_over_time", 0.0)]),
    );
    check(
        "F21",
        "{} | count_over_time()",
        "__name__",
        next_minute_ms,
        owned(&[("count_over_time", 9.0)]),
    );
    let by = "{} | count_over_time() by(resource.service.name)";
    check(
        "T-A13 topk",
        &format!("{by} | topk(3)"),
        svc,
        next_minute_ms,
        owned(&[("accounting", 2.0), ("checkout", 2.0), ("frontend", 3.0)]),
    );
    check(
        "T-A13 topk, the empty label",
        &format!("{by} | topk(3)"),
        svc,
        minute_ms,
        owned(&[("accounting", 0.0), ("checkout", 0.0), ("frontend", 0.0)]),
    );
    check(
        "T-A13 bottomk",
        &format!("{by} | bottomk(3)"),
        svc,
        next_minute_ms,
        owned(&[("accounting", 2.0), ("checkout", 2.0), ("payment", 2.0)]),
    );
    check(
        "T-A13 bottomk, the empty label",
        &format!("{by} | bottomk(3)"),
        svc,
        minute_ms,
        owned(&[("accounting", 0.0), ("checkout", 0.0), ("frontend", 0.0)]),
    );
    // Issue #1095: a ranking no span reaches answers no series.
    for query in [
        "{ span:name = \"no-such-name\" } | rate() by(resource.service.name) | topk(5)",
        "{ span:name = \"no-such-name\" } | rate() by(resource.service.name, span:name) | bottomk(5)",
    ] {
        let res = metrics_range_q(port, query, base, query);
        let body = String::from_utf8_lossy(&res.body);
        let series = serde_json::from_slice::<serde_json::Value>(&res.body)
            .map(|json| json["series"].clone())
            .unwrap_or_default();
        if (res.status, &series) != (200, &serde_json::json!([])) {
            wrong.push(format!("no match: {query}: status {} {body}", res.status));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// `T-A15`'s metrics rows: a `by()` on another key, two keys, a grouped
/// quantile or histogram and a non-duration target answer `200` (issue
/// #596 part 2); on the §6.1 fixture `rate() by(span.http.route)` has one
/// series per route and one `nil` series for the spans without one.
#[tokio::test(flavor = "multi_thread")]
async fn t_a15_the_metrics_rows_answer() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_661;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_t596_ta15")).await;
    let _server = spawn_ready(port, &db);
    let base = metrics_base_ns();
    push_fixture_61(port, base);
    let mut routes = Vec::new();
    for query in [
        "{} | rate() by(span.http.route)",
        "{} | rate() by(resource.service.name, span.http.route)",
        "{} | quantile_over_time(duration, .9) by(span.http.route)",
        "{} | histogram_over_time(duration) by(span.http.route)",
        "{} | avg_over_time(span.http.request.body.size)",
    ] {
        let res = metrics_range_q(port, query, base, query);
        assert_eq!(
            res.status,
            200,
            "{query}: {}",
            String::from_utf8_lossy(&res.body)
        );
        if routes.is_empty() {
            routes = metrics_series(&res.json(query), "span.http.route", query)
                .into_iter()
                .map(|(label, _)| label)
                .collect();
        }
    }
    routes.sort();
    assert_eq!(routes, vec!["/cart", "/health", "nil"]);
}

/// `T-A15`: the seven trace-level and nested-set fields in a metrics
/// filter answer (#594 part 5). **guard**.
#[tokio::test(flavor = "multi_thread")]
async fn t_a15_the_seven_in_a_filter_answer() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_662;
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_api_v2_it_t596_seven",
    ))
    .await;
    let _server = spawn_ready(port, &db);
    let base = metrics_base_ns();
    push_fixture_61(port, base);
    for query in [
        "{ trace:duration > 1s } | rate()",
        "{ duration > trace:duration / 2 } | rate()",
        "{ nestedSetLeft > 0 } | rate()",
        "{ nestedSetParent = 1 } | rate()",
        "{ span:childCount > 1 } | rate()",
    ] {
        let res = metrics_range_q(port, query, base, query);
        assert_eq!(
            res.status,
            200,
            "{query}: {}",
            String::from_utf8_lossy(&res.body)
        );
        assert!(
            res.json(query)["series"].is_array(),
            "{query}: a series array, got {}",
            String::from_utf8_lossy(&res.body)
        );
    }
}

/// `T-X4`: the read memory ceiling bounds the metrics statement — `422`
/// naming the setting at 1 MiB, `200` at the default. **guard**.
#[tokio::test(flavor = "multi_thread")]
async fn t_x4_the_memory_ceiling_bounds_a_metrics_read() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let low_port = 31_663;
    let default_port = 31_664;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_t596_tx4")).await;
    let base = metrics_base_ns();
    let query = "{} | rate() by(resource.service.name)";
    {
        let _server = spawn_ready(default_port, &db);
        push_fixture_61(default_port, base);
        let res = metrics_range_q(default_port, query, base, "T-X4 default");
        assert_eq!(
            res.status,
            200,
            "default: {}",
            String::from_utf8_lossy(&res.body)
        );
    }
    let _server = spawn_ready_with_env(
        low_port,
        &db,
        &[("PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES", "1048576")],
    );
    let res = metrics_range_q(low_port, query, base, "T-X4 low");
    let body = String::from_utf8_lossy(&res.body).to_string();
    assert_eq!(res.status, 422, "low: {body}");
    assert!(
        body.contains("reader.traceql_read_max_memory_bytes"),
        "low: {body}"
    );
}

/// `T-X3`: the scan budget bounds a metrics read and a search read —
/// `200` at the default, `422` naming the budget at one row (issue #602
/// part 3a). **guard**.
#[tokio::test(flavor = "multi_thread")]
async fn t_x3_the_scan_budget_bounds_a_metrics_and_a_search_read() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let low_port = 31_665;
    let default_port = 31_666;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_t602_tx3")).await;
    let base = metrics_base_ns();
    let query = "{} | rate() by(resource.service.name)";
    let search = |port: u16, ctx: &str| {
        let path = format!(
            "/api/traces/v1/search?q={}&start={}&end={}",
            enc("{ }"),
            base - 1_000_000_000,
            base + 10_000_000_000
        );
        request(port, "GET", &path, None, &[])
            .unwrap_or_else(|| panic!("{ctx}: request must be reachable (transport failure)"))
    };
    {
        let _server = spawn_ready(default_port, &db);
        push_fixture_61(default_port, base);
        let res = metrics_range_q(default_port, query, base, "T-X3 default metrics");
        assert_eq!(
            res.status,
            200,
            "default metrics: {}",
            String::from_utf8_lossy(&res.body)
        );
        let res = search(default_port, "T-X3 default search");
        assert_eq!(
            res.status,
            200,
            "default search: {}",
            String::from_utf8_lossy(&res.body)
        );
    }
    let _server = spawn_ready_with_env(low_port, &db, &[("PULSUS_TRACEQL_SCAN_BUDGET_ROWS", "1")]);
    for (what, res) in [
        (
            "metrics",
            metrics_range_q(low_port, query, base, "T-X3 low metrics"),
        ),
        ("search", search(low_port, "T-X3 low search")),
    ] {
        let body = String::from_utf8_lossy(&res.body).to_string();
        assert_eq!(res.status, 422, "low {what}: {body}");
        assert!(
            body.contains("trace scan budget of 1 rows exceeded"),
            "low {what}: {body}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unnarrowed_value_list_reads_tag_values_alone() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_266;
    // Nonce'd: `system.query_log` outlives the database, so a fixed name
    // would find an earlier run's Select.
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_millis();
    let db = ScopedDb::fresh(pulsus_testkit::test_db(&format!(
        "pulsus_traces_api_v2_it_tt3_{nonce}"
    )))
    .await;
    let _server = spawn_ready(port, &db);
    let base = day_start_ns() + 3_600_000_000_000;
    let spans: Vec<Span> = (0..1_000i64)
        .map(|i| Span {
            trace_id: vec![0xd3; 16],
            span_id: (i as u64 + 1).to_be_bytes().to_vec(),
            name: "op".to_string(),
            kind: SpanKind::Server as i32,
            start_time_unix_nano: (base + i) as u64,
            end_time_unix_nano: (base + i + 1_000) as u64,
            attributes: vec![kv_str("k", &format!("v{i:04}"))],
            ..Default::default()
        })
        .collect();
    ingest(port, "cart", spans, "T-T3");
    let got = get(port, "/api/traces/v1/tag/span.k/values", "T-T3").json("T-T3");
    let want = serde_json::json!({
        "tagValues": (0..1_000).map(|i| serde_json::json!({"type": "string", "value": format!("v{i:04}")})).collect::<Vec<_>>(),
        "truncated": false,
    });
    assert_eq!(got, want);
    let deadline = Instant::now() + Duration::from_secs(30);
    let name = db.to_string();
    let admin = ChClient::new(live_db::conn_config(&name))
        .await
        .expect("connect");
    loop {
        admin
            .execute(
                "SYSTEM FLUSH LOGS",
                &QuerySettings::new(),
                Idempotency::Idempotent,
            )
            .await
            .expect("flush logs");
        let tables = scalar_of(
            &name,
            &format!(
                "SELECT toString(groupArray(arraySort(arrayMap(x -> toString(x), tables)))) AS s \
                 FROM system.query_log WHERE type = 'QueryFinish' AND query_kind = 'Select' \
                 AND current_database = '{name}' \
                 AND startsWith(query, 'SELECT DISTINCT value AS val, val_type')"
            ),
        )
        .await;
        if tables != "[]" {
            assert_eq!(tables, format!("[['{name}.tag_values']]"));
            break;
        }
        assert!(
            Instant::now() < deadline,
            "T-T3: no tag-values Select logged"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// T-T9's read half and D10 (issue #598 part 1): an instrumentation-scope
/// attribute is a name and a value; an array whose elements are all
/// strings lists each element; a key/value list is a name with no value
/// and its nested keys are not listed.
#[tokio::test(flavor = "multi_thread")]
async fn the_scope_attribute_and_composite_values_are_listed() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_267;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tt9")).await;
    let _server = spawn_ready(port, &db);
    let strs = |xs: &[&str]| {
        Value::ArrayValue(ArrayValue {
            values: xs
                .iter()
                .map(|x| AnyValue {
                    value: Some(Value::StringValue(x.to_string())),
                })
                .collect(),
        })
    };
    let kvlist = |key: &str, value: Value| {
        Value::KvlistValue(KeyValueList {
            values: vec![kv_any(key, value)],
        })
    };
    let one = Span {
        trace_id: vec![0xe9; 16],
        span_id: vec![0x91; 8],
        name: "op".to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: (day_start_ns() + 3_600_000_000_000) as u64,
        end_time_unix_nano: (day_start_ns() + 3_600_000_001_000) as u64,
        attributes: vec![
            kv_any("tags", strs(&["x", "y"])),
            kv_any("composite", kvlist("a", kvlist("b", Value::IntValue(1)))),
        ],
        ..Default::default()
    };
    push(
        port,
        vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "cart")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "lib".to_string(),
                    attributes: vec![kv_str("otel.scope.build", "release")],
                    ..Default::default()
                }),
                spans: vec![one],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
        "T-T9",
    );
    for (path, want) in [
        (
            "/api/v2/search/tags?scope=instrumentation",
            serde_json::json!({"scopes":[{"name":"instrumentation","tags":["otel.scope.build"]}]}),
        ),
        (
            "/api/v2/search/tag/instrumentation.otel.scope.build/values",
            serde_json::json!({"tagValues":[{"type":"string","value":"release"}]}),
        ),
        (
            "/api/v2/search/tags?scope=span",
            serde_json::json!({"scopes":[{"name":"span","tags":["composite","tags"]}]}),
        ),
        (
            "/api/v2/search/tag/span.tags/values",
            serde_json::json!({"tagValues":[
                {"type":"string","value":"x"},
                {"type":"string","value":"y"}
            ]}),
        ),
        (
            "/api/v2/search/tag/span.composite/values",
            serde_json::json!({"tagValues":[]}),
        ),
    ] {
        assert_eq!(get(port, path, "T-T9").json("T-T9"), want, "T-T9: {path}");
    }
}

/// T-Q3 (issue #598 part 1): the g1 tag shapes the benchmark records
/// (`fixtures/g1-tag-shapes.json`: its 48 names, 17 `resource.service.name`
/// and 58 `span.http.route` values) answer within 4 KiB on every route that
/// serves them.
#[tokio::test(flavor = "multi_thread")]
async fn the_benchmark_tag_shapes_answer_within_4_kib() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/g1-tag-shapes.json"))
            .expect("the fixture parses");
    let strings = |key: &str| -> Vec<String> {
        fixture[key]
            .as_array()
            .expect("a list")
            .iter()
            .map(|v| v.as_str().expect("a string").to_string())
            .collect()
    };
    let services = strings("resource.service.name");
    let routes = strings("span.http.route");
    let names: Vec<(String, String)> = fixture["names"]
        .as_array()
        .expect("a list")
        .iter()
        .map(|pair| {
            (
                pair[0].as_str().expect("a scope").to_string(),
                pair[1].as_str().expect("a key").to_string(),
            )
        })
        .collect();
    assert_eq!((names.len(), services.len(), routes.len()), (48, 17, 58));
    let others = |scope: &str, skip: &str| -> Vec<KeyValue> {
        names
            .iter()
            .filter(|(s, k)| s == scope && k != skip)
            .map(|(_, k)| kv_str(k, "x"))
            .collect()
    };
    let port = 31_268;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tq3_tags")).await;
    let _server = spawn_ready(port, &db);
    let base = day_start_ns() + 3_600_000_000_000;
    let mut resource_spans: Vec<ResourceSpans> = services
        .iter()
        .map(|service| {
            let mut attributes = vec![kv_str("service.name", service)];
            attributes.extend(others("resource", "service.name"));
            ResourceSpans {
                resource: Some(Resource {
                    attributes,
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: Vec::new(),
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }
        })
        .collect();
    for (i, route) in routes.iter().enumerate() {
        let mut attributes = vec![kv_str("http.route", route)];
        attributes.extend(others("span", "http.route"));
        let start = base + i as i64;
        let mut span = Span {
            trace_id: vec![0xe3; 16],
            span_id: (i as u64 + 1).to_be_bytes().to_vec(),
            name: "op".to_string(),
            kind: SpanKind::Server as i32,
            start_time_unix_nano: start as u64,
            end_time_unix_nano: (start + 1_000) as u64,
            attributes,
            ..Default::default()
        };
        if i == 0 {
            span.events = vec![Event {
                time_unix_nano: start as u64,
                name: "e".to_string(),
                attributes: others("event", ""),
                dropped_attributes_count: 0,
            }];
            span.links = vec![Link {
                trace_id: vec![0x11; 16],
                span_id: vec![0x22; 8],
                attributes: others("link", ""),
                ..Default::default()
            }];
        }
        resource_spans[i % 17].scope_spans[0].spans.push(span);
    }
    push(port, resource_spans, "T-Q3");

    let catalog_names = |body: &serde_json::Value| -> usize {
        body["scopes"]
            .as_array()
            .expect("scopes")
            .iter()
            .filter(|s| s["name"] != "intrinsic")
            .map(|s| s["tags"].as_array().expect("tags").len())
            .sum()
    };
    for path in [
        "/api/v2/search/tags",
        "/api/traces/v1/tags",
        "/api/v2/search/tags?scope=resource",
        "/api/v2/search/tag/resource.service.name/values",
        "/api/traces/v1/tag/resource.service.name/values",
        "/api/v2/search/tag/span.http.route/values",
        "/api/traces/v1/tag/span.http.route/values",
    ] {
        let res = get(port, path, "T-Q3");
        assert_eq!(res.status, 200, "T-Q3: {path}");
        assert!(
            res.body.len() <= 4_096,
            "T-Q3: {path} answered {} bytes, over 4 KiB",
            res.body.len()
        );
        let body = res.json("T-Q3");
        match path {
            "/api/v2/search/tags" => assert_eq!(catalog_names(&body), 48, "T-Q3: {path}"),
            "/api/v2/search/tag/resource.service.name/values" => assert_eq!(
                body["tagValues"].as_array().expect("values").len(),
                17,
                "T-Q3: {path}"
            ),
            "/api/v2/search/tag/span.http.route/values" => assert_eq!(
                body["tagValues"].as_array().expect("values").len(),
                58,
                "T-Q3: {path}"
            ),
            _ => {}
        }
    }
}

// ---------------------------------------------------------------------
// Issue #598 part 2: narrowed values and span names from the span store.
// ---------------------------------------------------------------------

/// The values a tag-values route answers, in order.
fn values_at(port: u16, path: &str, ctx: &str) -> Vec<String> {
    let res = get(port, path, ctx);
    assert_eq!(
        res.status,
        200,
        "{ctx}: {path} body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    res.json(ctx)["tagValues"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: {path} has no tagValues"))
        .iter()
        .map(|v| v["value"].as_str().expect("a value").to_string())
        .collect()
}

/// `(type, value)` of each value a tag-values route answers.
fn typed_values_at(port: u16, path: &str, ctx: &str) -> Vec<(String, String)> {
    let res = get(port, path, ctx);
    assert_eq!(res.status, 200, "{ctx}: {path}");
    res.json(ctx)["tagValues"]
        .as_array()
        .expect("tagValues")
        .iter()
        .map(|entry| {
            (
                entry["type"].as_str().expect("a type").to_string(),
                entry["value"].as_str().expect("a value").to_string(),
            )
        })
        .collect()
}

fn strs(xs: &[&str]) -> Vec<String> {
    xs.iter().map(|x| x.to_string()).collect()
}

/// One attribute holding `value`.
fn kv_val(key: &str, value: Value) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

/// R1 (T-T6): the span-name list keeps `[start, end)` exactly.
#[tokio::test(flavor = "multi_thread")]
async fn name_values_keep_the_window_at_every_edge() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_269;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tt6")).await;
    let _server = spawn_ready(port, &db);
    let day_s = seed_fixture_b(port) / 1_000_000_000;
    for (start, end, want) in [
        (
            day_s + 3_600,
            day_s + 86_400,
            strs(&["gw.call", "op.b1", "op.b2", "op.b4"]),
        ),
        (day_s + 3_601, day_s + 59_647, strs(&["gw.call", "op.b1"])),
        (day_s + 59_646, day_s + 59_647, strs(&["gw.call", "op.b1"])),
        (day_s + 59_647, day_s + 59_648, Vec::new()),
    ] {
        let path = format!("/api/v2/search/tag/name/values?start={start}&end={end}");
        assert_eq!(values_at(port, &path, "T-T6"), want, "T-T6: {path}");
    }
}

/// R2 (T-B7): a narrowed value list keeps the window.
#[tokio::test(flavor = "multi_thread")]
async fn a_narrowed_value_list_keeps_the_window() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_270;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_tb7")).await;
    let _server = spawn_ready(port, &db);
    let day_s = seed_fixture_b(port) / 1_000_000_000;
    let path = format!(
        "/api/v2/search/tag/span.http.route/values?q={}&start={}&end={}",
        enc(r#"{span.tenant="t1"}"#),
        day_s + 3_600,
        day_s + 86_400
    );
    assert_eq!(values_at(port, &path, "T-B7"), strs(&["/inside"]));
}

/// R3 and R12: every scope's values from the store, narrowed by any
/// conjunct the search route compiles, `||` and `!` included.
#[tokio::test(flavor = "multi_thread")]
async fn narrowed_values_read_every_scope_from_the_store() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_271;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_scopes")).await;
    let _server = spawn_ready(port, &db);
    let start_ns = day_start_ns() + 3_600_000_000_000;
    let one = |svc: &str, region: Option<&str>, build: Option<&str>, span: Span| {
        let mut attributes = vec![kv_str("service.name", svc)];
        if let Some(region) = region {
            attributes.push(kv_str("region", region));
        }
        ResourceSpans {
            resource: Some(Resource {
                attributes,
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                scope: Some(InstrumentationScope {
                    name: "lib".to_string(),
                    attributes: build
                        .map(|b| vec![kv_str("lib.build", b)])
                        .unwrap_or_default(),
                    ..Default::default()
                }),
                spans: vec![span],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }
    };
    let full = |trace: u8,
                name: &str,
                route: &str,
                tags: &[&str],
                code: i64,
                exc: &str,
                peer: &str,
                flag: bool| Span {
        trace_id: vec![trace; 16],
        span_id: vec![trace; 8],
        name: name.to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: start_ns as u64,
        end_time_unix_nano: (start_ns + 1_000_000) as u64,
        attributes: vec![
            kv_str("http.route", route),
            kv_val(
                "tags",
                Value::ArrayValue(ArrayValue {
                    values: tags
                        .iter()
                        .map(|x| AnyValue {
                            value: Some(Value::StringValue(x.to_string())),
                        })
                        .collect(),
                }),
            ),
            kv_val("code", Value::IntValue(code)),
            kv_val("flag", Value::BoolValue(flag)),
        ],
        events: vec![Event {
            time_unix_nano: start_ns as u64,
            name: "exception".to_string(),
            attributes: vec![kv_str("exception.type", exc)],
            dropped_attributes_count: 0,
        }],
        links: vec![Link {
            trace_id: vec![0x11; 16],
            span_id: vec![0x22; 8],
            attributes: vec![kv_str("peer", peer)],
            ..Default::default()
        }],
        ..Default::default()
    };
    let auth = Span {
        trace_id: vec![0xe3; 16],
        span_id: vec![0xe3; 8],
        name: "op.auth".to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: start_ns as u64,
        end_time_unix_nano: (start_ns + 1_000_000) as u64,
        attributes: vec![kv_str("http.route", "/c")],
        ..Default::default()
    };
    push(
        port,
        vec![
            one(
                "cart",
                Some("eu"),
                Some("r1"),
                full(0xe1, "op.cart", "/a", &["x", "y"], 7, "E1", "p1", true),
            ),
            one(
                "pay",
                Some("us"),
                Some("r2"),
                full(0xe2, "op.pay", "/b", &["z"], 8, "E2", "p2", false),
            ),
            one("auth", None, None, auth),
        ],
        "scopes",
    );
    let range = format!(
        "&start={}&end={}",
        start_ns / 1_000_000_000 - 60,
        start_ns / 1_000_000_000 + 60
    );
    let at = |tag: &str, query: &str| {
        values_at(
            port,
            &format!("/api/v2/search/tag/{tag}/values?q={}{range}", enc(query)),
            &format!("scopes {tag} {query}"),
        )
    };
    let cart = r#"{resource.service.name="cart"}"#;
    // Guards.
    assert_eq!(at("span.http.route", cart), strs(&["/a"]));
    assert_eq!(
        typed_values_at(
            port,
            &format!("/api/v2/search/tag/span.code/values?q={}{range}", enc(cart)),
            "scopes span.code"
        ),
        vec![("int".to_string(), "7".to_string())]
    );
    assert_eq!(at("instrumentation.lib.build", cart), strs(&["r1"]));
    assert_eq!(at("event.exception.type", cart), strs(&["E1"]));
    assert_eq!(at("link.peer", cart), strs(&["p1"]));
    assert_eq!(at("resource.region", cart), strs(&["eu"]));
    assert_eq!(at("http.route", cart), strs(&["/a"]));
    assert_eq!(
        at("resource.service.name", r#"{span.http.route="/b"}"#),
        strs(&["pay"])
    );
    assert_eq!(
        at("name", r#"{resource.service.name="pay"}"#),
        strs(&["op.pay"])
    );
    assert_eq!(
        at("span.http.route", r#"{resource.region="us"}"#),
        strs(&["/b"])
    );
    assert_eq!(
        at(
            "span.http.route",
            r#"{resource.service.name="cart" && span:childCount > 0}"#
        ),
        strs(&["/a"])
    );
    // Red on main.
    assert_eq!(at("span.tags", cart), strs(&["x", "y"]));
    assert_eq!(
        at(
            "span.http.route",
            r#"{resource.service.name="cart" || resource.service.name="pay"}"#
        ),
        strs(&["/a", "/b"])
    );
    assert_eq!(
        at("span.http.route", r#"{span.http.route!="/a"}"#),
        strs(&["/b", "/c"])
    );
    // R12: `!`, and the demand of a `!` over a value that is not a boolean.
    assert_eq!(at("span.http.route", r#"{!span.flag}"#), strs(&["/b"]));
    for query in [
        r#"{!span.http.route}"#,
        r#"{span.http.route="/zzz" && !span.http.route}"#,
    ] {
        let res = request(
            port,
            "GET",
            &format!(
                "/api/v2/search/tag/span.http.route/values?q={}{range}",
                enc(query)
            ),
            None,
            &[],
        )
        .expect("R12: reachable");
        let body = String::from_utf8_lossy(&res.body).to_string();
        assert_eq!(res.status, 400, "R12 {query}: {body}");
        assert!(
            body.contains("expression (!span.http.route) expected a boolean"),
            "R12 {query}: {body}"
        );
    }
}

/// R13: with no range, the reads cover the last 20 minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_without_a_range_reads_the_last_twenty_minutes() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_272;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_lookback")).await;
    let _server = spawn_ready(port, &db);
    let now = now_ns();
    const MIN: i64 = 60_000_000_000;
    let at = |id: u8, name: &str, route: &str, ago: i64| Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: name.to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: (now - ago) as u64,
        end_time_unix_nano: (now - ago + 1_000_000) as u64,
        attributes: vec![kv_str("http.route", route)],
        ..Default::default()
    };
    ingest(
        port,
        "cart",
        vec![
            at(0xa1, "op.older", "/older", 30 * MIN),
            at(0xa2, "op.mid", "/mid", 17 * MIN),
            at(0xa3, "op.recent", "/recent", MIN),
        ],
        "lookback",
    );
    let cart = enc(r#"{resource.service.name="cart"}"#);
    assert_eq!(
        values_at(port, "/api/v2/search/tag/name/values", "lookback"),
        strs(&["op.mid", "op.recent"])
    );
    assert_eq!(
        values_at(
            port,
            &format!("/api/v2/search/tag/span.http.route/values?q={cart}"),
            "lookback"
        ),
        strs(&["/mid", "/recent"])
    );
    let range = format!(
        "start={}&end={}",
        (now - 60 * MIN) / 1_000_000_000,
        (now + MIN) / 1_000_000_000
    );
    assert_eq!(
        values_at(
            port,
            &format!("/api/v2/search/tag/name/values?{range}"),
            "lookback"
        ),
        strs(&["op.mid", "op.older", "op.recent"])
    );
    assert_eq!(
        values_at(
            port,
            &format!("/api/v2/search/tag/span.http.route/values?q={cart}&{range}"),
            "lookback"
        ),
        strs(&["/mid", "/older", "/recent"])
    );
}

/// R15: a body whose conjuncts all drop still keeps the window.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_conjunct_keeps_the_window() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_273;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_dropped")).await;
    let _server = spawn_ready(port, &db);
    let day_s = seed_fixture_b(port) / 1_000_000_000;
    let query = enc(r#"{span:childCount > 0}"#);
    let range = format!("start={}&end={}", day_s + 3_600, day_s + 86_400);
    assert_eq!(
        values_at(
            port,
            &format!("/api/v2/search/tag/span.http.route/values?q={query}&{range}"),
            "dropped"
        ),
        strs(&["/inside"])
    );
    assert_eq!(
        values_at(
            port,
            &format!("/api/v2/search/tag/name/values?q={query}&{range}"),
            "dropped"
        ),
        strs(&["gw.call", "op.b1", "op.b2", "op.b4"])
    );
}

/// R16: a trace-level condition narrows, through the per-trace table, the
/// whole trace's duration even across a UTC midnight.
#[tokio::test(flavor = "multi_thread")]
async fn a_trace_duration_condition_narrows() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_274;
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_api_v2_it_tracelevel",
    ))
    .await;
    let _server = spawn_ready(port, &db);
    const SECOND: i64 = 1_000_000_000;
    let now = now_ns();
    let recent_ns = now - 120 * SECOND;
    // The edge trace must sit outside the no-range window, which is the
    // default lookback: take the previous UTC day while today's start is
    // within that lookback plus a minute of now.
    let lookback = i64::try_from(
        pulsus_config::ReaderConfig::default()
            .traceql_tag_lookback
            .0
            .as_nanos(),
    )
    .expect("the default lookback fits in i64 nanoseconds");
    let mut midnight = now.div_euclid(NS_PER_DAY) * NS_PER_DAY;
    if now - midnight < lookback + 60 * SECOND {
        midnight -= NS_PER_DAY;
    }
    let sp = |trace: u8,
              id: u8,
              parent: Option<u8>,
              name: &str,
              start: i64,
              dur: i64,
              route: Option<&str>| Span {
        trace_id: vec![trace; 16],
        span_id: vec![id; 8],
        parent_span_id: parent.map(|p| vec![p; 8]).unwrap_or_default(),
        name: name.to_string(),
        kind: SpanKind::Server as i32,
        start_time_unix_nano: start as u64,
        end_time_unix_nano: (start + dur) as u64,
        attributes: route
            .map(|r| vec![kv_str("http.route", r)])
            .unwrap_or_default(),
        ..Default::default()
    };
    ingest(
        port,
        "checkout",
        vec![
            sp(
                0xf1,
                1,
                None,
                "slow.root",
                recent_ns,
                1_000_000,
                Some("/slow"),
            ),
            sp(
                0xf1,
                2,
                Some(1),
                "slow.child",
                recent_ns + 2 * SECOND,
                1_000_000,
                Some("/slow"),
            ),
        ],
        "f1",
    );
    ingest(
        port,
        "cart",
        vec![sp(
            0xf2,
            1,
            None,
            "fast.root",
            recent_ns,
            10_000_000,
            Some("/fast"),
        )],
        "f2",
    );
    ingest(
        port,
        "checkout",
        vec![
            sp(
                0xf3,
                1,
                None,
                "old.root",
                now - 25 * 3_600 * SECOND,
                1_000_000,
                Some("/stale"),
            ),
            sp(
                0xf3,
                2,
                Some(1),
                "old.child",
                now - 25 * 3_600 * SECOND + 3 * SECOND,
                1_000_000,
                Some("/stale"),
            ),
        ],
        "f3",
    );
    ingest(
        port,
        "checkout",
        vec![sp(
            0xf4,
            1,
            None,
            "edge.root",
            midnight - SECOND,
            1_000_000,
            None,
        )],
        "f4 root",
    );
    ingest(
        port,
        "checkout",
        vec![sp(
            0xf4,
            2,
            Some(1),
            "edge.child",
            midnight + SECOND,
            1_000_000,
            Some("/edge"),
        )],
        "f4 child",
    );
    // The precondition: two per-trace rows, one per day.
    let name = db.to_string();
    let days = scalar_of(
        &name,
        &format!(
            "SELECT toString(groupArray(d)) AS s FROM (SELECT toString(day) AS d FROM {name}.traces \
             WHERE trace_id = unhex('{}') GROUP BY day ORDER BY day)",
            "f4".repeat(16)
        ),
    )
    .await;
    let date = |ns: i64| {
        chrono::DateTime::from_timestamp(ns.div_euclid(SECOND), 0)
            .expect("a date")
            .format("%Y-%m-%d")
            .to_string()
    };
    assert_eq!(
        days,
        format!("['{}','{}']", date(midnight - NS_PER_DAY), date(midnight))
    );
    let at = |tag: &str, query: &str, range: &str| {
        values_at(
            port,
            &format!("/api/v2/search/tag/{tag}/values?q={}{range}", enc(query)),
            &format!("tracelevel {tag} {query} {range}"),
        )
    };
    let route = "span.http.route";
    assert_eq!(at(route, "{traceDuration > 1s}", ""), strs(&["/slow"]));
    assert_eq!(at(route, "{traceDuration < 1s}", ""), strs(&["/fast"]));
    assert_eq!(
        at(route, r#"{rootName = "slow.root"}"#, ""),
        strs(&["/slow"])
    );
    assert_eq!(
        at(route, r#"{rootServiceName = "checkout"}"#, ""),
        strs(&["/slow"])
    );
    let recent = format!(
        "&start={}&end={}",
        (now - 600 * SECOND) / SECOND,
        (now + 60 * SECOND) / SECOND
    );
    assert_eq!(at(route, "{traceDuration > 1s}", &recent), strs(&["/slow"]));
    let since_b = format!(
        "&start={}&end={}",
        midnight / SECOND,
        (now + 60 * SECOND) / SECOND
    );
    assert_eq!(
        at(route, "{traceDuration > 1s}", &since_b),
        strs(&["/edge", "/slow"])
    );
    assert_eq!(
        at(route, "{traceDuration < 1s}", &since_b),
        strs(&["/fast"])
    );
    assert_eq!(
        at("name", "{traceDuration > 1s}", ""),
        strs(&["slow.child", "slow.root"])
    );
}

// =====================================================================
// Issue #599 part A — the service graph from per-minute edge totals
// =====================================================================
//
// A scheduled job in the database (`service_edges_mv`) pairs the spans of
// each finished 5-minute interval into `service_edges`, ending every run
// with a marker row; the route sums the minutes the markers cover and
// pairs the rest of the window from `spans`.
//
// **How none of a background merge, insert deduplication or a scheduled
// run can make wrong code pass** (part A §5.5):
//
// * a case that relies on duplicate span copies stops merges on `spans`
//   before its first push and keeps them stopped, and every push that
//   repeats a span carries one span no other push has, so neither the
//   writer's retry suppression nor block deduplication drops it;
// * "from totals" truncates `spans` before the request, so the answer can
//   only come from `service_edges`;
// * a case whose assertion reads a state the job could move stops the
//   view first ([`stop_edges_view`] waits until it is disabled), and a
//   case that counts runs counts them per marker, not per helper call.

const SEC: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * SEC;
const BUCKET: i64 = 5 * MINUTE;
const MILLI: i64 = 1_000_000;

fn floor_to(ns: i64, unit: i64) -> i64 {
    ns.div_euclid(unit) * unit
}

/// `L`: now − 30 min, snapped to 5 minutes (part A §5.2).
fn fixture_anchor() -> i64 {
    floor_to(now_ns() - 30 * MINUTE, BUCKET)
}

/// One edge of the route's answer.
#[derive(Debug, Clone, PartialEq)]
struct Edge {
    client: String,
    server: String,
    conn: String,
    calls: u64,
    failed: u64,
    quantiles: [f64; 3],
}

fn edge(
    client: &str,
    server: &str,
    conn: &str,
    calls: u64,
    failed: u64,
    quantiles: [f64; 3],
) -> Edge {
    Edge {
        client: client.to_string(),
        server: server.to_string(),
        conn: conn.to_string(),
        calls,
        failed,
        quantiles,
    }
}

/// The route's answer over `[start, end)`: its edges in order, `truncated`
/// and the request's statement id.
fn graph_answer(port: u16, start: i64, end: i64, ctx: &str) -> (Vec<Edge>, bool, String) {
    let path = format!("/api/traces/v1/service_graph?start={start}&end={end}");
    let res = get(port, &path, ctx);
    let json = res.json(ctx);
    let edges = json["edges"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: an edges array, got {json}"))
        .iter()
        .map(|entry| Edge {
            client: entry["client"].as_str().unwrap_or_default().to_string(),
            server: entry["server"].as_str().unwrap_or_default().to_string(),
            conn: entry["connectionType"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
            calls: entry["calls"].as_u64().unwrap_or(u64::MAX),
            failed: entry["failed"].as_u64().unwrap_or(u64::MAX),
            quantiles: [
                entry["p50Ns"].as_f64().unwrap_or(f64::NAN),
                entry["p95Ns"].as_f64().unwrap_or(f64::NAN),
                entry["p99Ns"].as_f64().unwrap_or(f64::NAN),
            ],
        })
        .collect();
    let truncated = json["truncated"]
        .as_bool()
        .unwrap_or_else(|| panic!("{ctx}: a truncated flag, got {json}"));
    let id = res
        .headers
        .get("x-pulsus-query-id")
        .cloned()
        .unwrap_or_default();
    (edges, truncated, id)
}

fn graph_edges_of(port: u16, start: i64, end: i64, ctx: &str) -> Vec<Edge> {
    graph_answer(port, start, end, ctx).0
}

/// `got` against `want`, in order. `exact` compares the quantiles exactly;
/// otherwise within 1 %, the digest's documented movement with the part
/// layout (part A L4).
fn assert_edges(got: &[Edge], want: &[Edge], exact: bool, ctx: &str) {
    let ids = |edges: &[Edge]| -> Vec<(String, String, String, u64, u64)> {
        edges
            .iter()
            .map(|edge| {
                (
                    edge.client.clone(),
                    edge.server.clone(),
                    edge.conn.clone(),
                    edge.calls,
                    edge.failed,
                )
            })
            .collect()
    };
    assert_eq!(ids(got), ids(want), "{ctx}: the edges, in order");
    for (got_edge, want_edge) in got.iter().zip(want) {
        for i in 0..3 {
            let ok = if exact {
                got_edge.quantiles[i] == want_edge.quantiles[i]
            } else {
                (got_edge.quantiles[i] - want_edge.quantiles[i]).abs()
                    <= want_edge.quantiles[i].abs() * 0.01
            };
            assert!(
                ok,
                "{ctx}: {} -> {} {} quantile {i}: got {}, want {}",
                want_edge.client,
                want_edge.server,
                want_edge.conn,
                got_edge.quantiles[i],
                want_edge.quantiles[i]
            );
        }
    }
}

/// The route's answer over `[start, end)` against `want`.
fn assert_graph(port: u16, start: i64, end: i64, want: &[Edge], exact: bool, ctx: &str) {
    assert_edges(&graph_edges_of(port, start, end, ctx), want, exact, ctx);
}

/// Fixture G's answer (part A §5.2), each call `copies` times.
fn g1_rows(copies: u64) -> Vec<Edge> {
    vec![
        edge(
            "svc-a",
            "svc-d",
            "rpc",
            20 * copies,
            0,
            [10_000_000.0, 19_000_000.0, 20_000_000.0],
        ),
        edge(
            "svc-a",
            "svc-e",
            "rpc",
            2 * copies,
            2 * copies,
            [40_000_000.0; 3],
        ),
        edge("svc-a", "svc-b", "messaging", copies, 0, [20_000_000.0; 3]),
        edge("svc-a", "svc-b", "rpc", copies, 0, [10_000_000.0; 3]),
        edge("svc-a", "svc-c", "rpc", copies, copies, [30_000_000.0; 3]),
    ]
}

/// A trace id for copy `copy` of a fixture: `group` and `number` tell its
/// traces apart.
fn g_trace(copy: u8, group: u8, number: u8) -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0] = 0x59;
    id[1] = copy;
    id[2] = group;
    id[3] = number;
    id[15] = 1;
    id
}

/// A span id for copy `copy` of a fixture.
fn g_span_id(copy: u8, role: u8, number: u8) -> [u8; 8] {
    [0x5a, copy, role, number, 0, 0, 0, 1]
}

/// One span of a service-graph fixture.
#[allow(clippy::too_many_arguments)]
fn g_span(
    trace: [u8; 16],
    id: [u8; 8],
    parent: Option<[u8; 8]>,
    kind: SpanKind,
    start_ns: i64,
    duration_ns: i64,
    error: bool,
    attrs: Vec<KeyValue>,
) -> Span {
    Span {
        trace_id: trace.to_vec(),
        span_id: id.to_vec(),
        parent_span_id: parent.map(|p| p.to_vec()).unwrap_or_default(),
        name: "op".to_string(),
        kind: kind as i32,
        start_time_unix_nano: u64::try_from(start_ns).expect("a post-epoch fixture"),
        end_time_unix_nano: u64::try_from(start_ns + duration_ns).expect("a post-epoch fixture"),
        attributes: attrs,
        status: error.then(|| Status {
            code: 2,
            message: String::new(),
        }),
        ..Default::default()
    }
}

/// Fixture G (part A §5.2) at `anchor`, copy `copy`: its eight pushes P1–P8,
/// each one service's spans, every span starting in `[anchor + 1 s, anchor + 70 s)`.
fn fixture_g(anchor: i64, copy: u8) -> Vec<(&'static str, Vec<Span>)> {
    let trace = |group: u8, number: u8| g_trace(copy, group, number);
    let span_id = |role: u8, number: u8| g_span_id(copy, role, number);
    let c1 = g_span(
        trace(1, 1),
        span_id(1, 1),
        None,
        SpanKind::Client,
        anchor + 58 * SEC,
        SEC,
        false,
        vec![],
    );
    let client_half = |i: u8| {
        g_span(
            trace(2, i),
            span_id(2, i),
            None,
            SpanKind::Client,
            anchor + 30 * SEC + i64::from(i) * 500 * MILLI,
            SEC,
            false,
            vec![],
        )
    };
    let server_half = |i: u8| {
        g_span(
            trace(2, i),
            span_id(4, i),
            Some(span_id(2, i)),
            SpanKind::Server,
            anchor + 30 * SEC + i64::from(i) * 500 * MILLI - 10 * MILLI,
            i64::from(i) * MILLI,
            false,
            vec![],
        )
    };
    let mut p1 = vec![
        c1.clone(),
        g_span(
            trace(1, 2),
            span_id(1, 2),
            None,
            SpanKind::Client,
            anchor + 10 * SEC,
            SEC,
            false,
            vec![],
        ),
        g_span(
            trace(1, 3),
            span_id(1, 3),
            None,
            SpanKind::Producer,
            anchor + 20 * SEC,
            SEC,
            false,
            vec![],
        ),
    ];
    p1.extend((1..=20).map(client_half));
    let p2 = vec![
        g_span(
            trace(1, 1),
            span_id(3, 1),
            Some(span_id(1, 1)),
            SpanKind::Server,
            anchor + 61 * SEC,
            10 * MILLI,
            false,
            vec![],
        ),
        g_span(
            trace(1, 3),
            span_id(3, 2),
            Some(span_id(1, 3)),
            SpanKind::Consumer,
            anchor + 21 * SEC,
            20 * MILLI,
            false,
            vec![],
        ),
    ];
    // The shared server span: the client's own span id, no parent.
    let p3 = vec![g_span(
        trace(1, 2),
        span_id(1, 2),
        None,
        SpanKind::Server,
        anchor + 11 * SEC,
        30 * MILLI,
        true,
        vec![kv_str("zipkin.shared", "true")],
    )];
    let p4: Vec<Span> = (1..=20).map(server_half).collect();
    let mut p5 = p4.clone();
    p5.push(g_span(
        trace(3, 1),
        span_id(5, 1),
        None,
        SpanKind::Internal,
        anchor + 5 * SEC,
        MILLI,
        false,
        vec![],
    ));
    let p6 = vec![
        c1,
        g_span(
            trace(1, 4),
            span_id(1, 4),
            None,
            SpanKind::Client,
            anchor + 40 * SEC,
            SEC,
            true,
            vec![],
        ),
        g_span(
            trace(1, 5),
            span_id(1, 5),
            None,
            SpanKind::Producer,
            anchor + 45 * SEC,
            SEC,
            false,
            vec![],
        ),
        g_span(
            trace(1, 6),
            span_id(1, 6),
            None,
            SpanKind::Client,
            anchor + 50 * SEC,
            SEC,
            false,
            vec![],
        ),
    ];
    let p7 = vec![
        g_span(
            trace(1, 4),
            span_id(6, 1),
            Some(span_id(1, 4)),
            SpanKind::Server,
            anchor + 41 * SEC,
            40 * MILLI,
            false,
            vec![],
        ),
        g_span(
            trace(1, 4),
            span_id(6, 2),
            Some(span_id(1, 4)),
            SpanKind::Server,
            anchor + 41 * SEC,
            40 * MILLI,
            false,
            vec![],
        ),
    ];
    // Cross-kind halves: a server under a producer, a consumer under a
    // client. Neither pair is an edge.
    let p8 = vec![
        g_span(
            trace(1, 5),
            span_id(7, 1),
            Some(span_id(1, 5)),
            SpanKind::Server,
            anchor + 46 * SEC,
            MILLI,
            false,
            vec![],
        ),
        g_span(
            trace(1, 6),
            span_id(7, 2),
            Some(span_id(1, 6)),
            SpanKind::Consumer,
            anchor + 51 * SEC,
            MILLI,
            false,
            vec![],
        ),
    ];
    vec![
        ("svc-a", p1),
        ("svc-b", p2),
        ("svc-c", p3),
        ("svc-d", p4),
        ("svc-d", p5),
        ("svc-a", p6),
        ("svc-e", p7),
        ("svc-f", p8),
    ]
}

/// One push carrying several services' spans, one resource each; waits
/// until `spans` holds them.
fn ingest_resources(port: u16, resources: Vec<(&str, Vec<Span>)>, ctx: &str) {
    let req = ExportTraceServiceRequest {
        resource_spans: resources
            .into_iter()
            .map(|(service, spans)| ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", service)],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            })
            .collect(),
    };
    let res = request(
        port,
        "POST",
        "/v1/traces",
        Some(("application/x-protobuf", &req.encode_to_vec())),
        &[],
    )
    .unwrap_or_else(|| panic!("{ctx}: ingest must be reachable"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: ingest must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    live_db::settle_pushed_spans(port, &pushed_keys(&req), ctx);
}

/// Fixture G at `anchor`, copy `copy`, in its eight pushes.
fn push_g(port: u16, anchor: i64, copy: u8, ctx: &str) {
    for (i, (service, spans)) in fixture_g(anchor, copy).into_iter().enumerate() {
        ingest(port, service, spans, &format!("{ctx}: P{}", i + 1));
    }
}

/// Fixture G at `anchor`, copy `copy`, in three pushes (P1–P3, P4–P5, P6–P8).
fn push_g_in_three(port: u16, anchor: i64, copy: u8, ctx: &str) {
    let mut pushes = fixture_g(anchor, copy).into_iter();
    for (index, take) in [3usize, 2, 3].into_iter().enumerate() {
        let part: Vec<(&str, Vec<Span>)> = pushes.by_ref().take(take).collect();
        ingest_resources(port, part, &format!("{ctx}: push {}", index + 1));
    }
}

/// Part A M1's data: fixture G copied into the nine buckets from
/// `anchor − 35 min` to `anchor + 5 min`, three pushes each, every copy its own ids.
fn push_m1_data(port: u16, anchor: i64, ctx: &str) {
    for j in 0..9u8 {
        let at = anchor - 35 * MINUTE + i64::from(j) * BUCKET;
        push_g_in_three(port, at, 10 + j, &format!("{ctx}: copy {j}"));
    }
}

/// A `toDateTime` literal for a whole-second instant.
fn ch_time(ns: i64) -> String {
    format!("toDateTime({}, 'UTC')", ns.div_euclid(SEC))
}

/// One string out of `sql`, whose single column is named `s`.
async fn ch_string(client: &ChClient, sql: &str) -> String {
    client
        .query_strings(sql, &QuerySettings::new())
        .await
        .unwrap_or_else(|e| panic!("query failed: {e}\nSQL:\n{sql}"))
        .into_iter()
        .next()
        .unwrap_or_default()
}

/// The service-graph totals and their job exist (issue #599): every helper
/// below starts here, so a tree without them fails at this assertion.
async fn assert_edge_job(client: &ChClient) {
    let tables = ch_count(
        client,
        "SELECT count() AS n FROM system.tables WHERE database = currentDatabase() \
         AND name IN ('service_edges', 'service_edges_mv')",
    )
    .await;
    assert_eq!(
        tables, 2,
        "the service-graph totals `service_edges` and their job `service_edges_mv` exist"
    );
}

/// The job's state in `system.view_refreshes`.
async fn view_status(client: &ChClient) -> String {
    ch_string(
        client,
        "SELECT status AS s FROM system.view_refreshes WHERE database = currentDatabase() \
         AND view = 'service_edges_mv'",
    )
    .await
}

/// `SYSTEM STOP VIEW`, then waits until the view is disabled, so no run is
/// in flight when the caller goes on.
async fn stop_edges_view(client: &ChClient) {
    assert_edge_job(client).await;
    ch_exec(client, "SYSTEM STOP VIEW service_edges_mv").await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = view_status(client).await;
        if status == "Disabled" {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the edge job did not stop: {status}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One marker row at `minute_ns`, as a run of the job writes it.
async fn insert_marker(client: &ChClient, minute_ns: i64) {
    ch_exec(
        client,
        &format!(
            "INSERT INTO service_edges SELECT '', {minute}, {minute}, '', '', '', 0, 0, \
             arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(0)]), 1",
            minute = ch_time(minute_ns)
        ),
    )
    .await;
}

/// The job stopped, its totals emptied and one marker at `marker_ns` (a
/// minute ending a bucket); the job stays stopped.
async fn reset_edges(client: &ChClient, marker_ns: i64) {
    assert_eq!(
        (marker_ns + MINUTE).rem_euclid(BUCKET),
        0,
        "a marker sits at the last minute of a bucket"
    );
    stop_edges_view(client).await;
    ch_exec(client, "TRUNCATE TABLE service_edges").await;
    insert_marker(client, marker_ns).await;
}

/// Part A §4's `start_edges`: [`reset_edges`], then the job started again.
async fn start_edges(client: &ChClient, marker_ns: i64) {
    reset_edges(client, marker_ns).await;
    ch_exec(client, "SYSTEM START VIEW service_edges_mv").await;
}

/// Every marker minute, oldest first, in nanoseconds.
async fn markers(client: &ChClient) -> Vec<i64> {
    client
        .query_strings(
            "SELECT toString(toUnixTimestamp(minute)) AS s FROM service_edges FINAL \
             WHERE conn_type = '' ORDER BY minute",
            &QuerySettings::new(),
        )
        .await
        .expect("read the markers")
        .into_iter()
        .map(|s| s.parse::<i64>().expect("a timestamp") * SEC)
        .collect()
}

/// The end of the complete prefix of markers, §3.3's `last`: the markers in
/// order from the oldest, up to the first that is not five minutes after
/// the one before it. `0` with no marker.
async fn prefix_end(client: &ChClient) -> i64 {
    let end_s = ch_string(
        client,
        "SELECT toString(toUnixTimestamp(ms[arrayFirstIndex(i -> i = length(ms) \
         OR ms[i + 1] - ms[i] != 300, arrayEnumerate(ms))])) AS s \
         FROM (SELECT arraySort(groupArray(minute)) AS ms FROM service_edges FINAL \
         WHERE conn_type = '')",
    )
    .await;
    end_s.parse::<i64>().expect("a timestamp") * SEC
}

/// One `SYSTEM REFRESH VIEW` and its `SYSTEM WAIT VIEW`.
async fn refresh_once(client: &ChClient) {
    ch_exec(client, "SYSTEM REFRESH VIEW service_edges_mv").await;
    ch_exec(client, "SYSTEM WAIT VIEW service_edges_mv").await;
}

/// Part A §4's `run_edges_until`: the job started, then one refresh at a
/// time until the complete prefix ends at `until_ns` or later. Returns
/// the number of refreshes it issued.
async fn run_edges_until(client: &ChClient, until_ns: i64) -> u32 {
    assert_edge_job(client).await;
    ch_exec(client, "SYSTEM START VIEW service_edges_mv").await;
    let mut runs = 0;
    while prefix_end(client).await < until_ns {
        assert!(
            runs < 400,
            "the edge job did not reach {until_ns} in {runs} runs"
        );
        refresh_once(client).await;
        runs += 1;
    }
    runs
}

/// [`start_edges`] then [`run_edges_until`].
async fn process_edges(client: &ChClient, marker_ns: i64, until_ns: i64) -> u32 {
    start_edges(client, marker_ns).await;
    run_edges_until(client, until_ns).await
}

/// The server's clock, in nanoseconds at whole seconds.
async fn server_now(client: &ChClient) -> i64 {
    ch_string(client, "SELECT toString(toUnixTimestamp(now())) AS s")
        .await
        .parse::<i64>()
        .expect("the server's clock")
        * SEC
}

/// The newest marker minute the job can have written now: the last minute
/// of the newest bucket at least three minutes old.
async fn newest_ready_marker(client: &ChClient) -> i64 {
    floor_to(server_now(client).await - 3 * MINUTE, BUCKET) - MINUTE
}

/// "From totals" (part A §5.2): with no spans, the answer can only come
/// from `service_edges`.
async fn drop_the_spans(client: &ChClient) {
    ch_exec(client, "TRUNCATE TABLE spans").await;
}

/// `system.query_log`'s finished statements carrying `id` as
/// `log_comment`: each one's tables.
async fn statements_of(client: &ChClient, id: &str) -> Vec<String> {
    settle_query_log(&[client], &format!("log_comment = '{id}'"), 1).await;
    client
        .query_strings(
            &format!(
                "SELECT concat(query, ' :: ', arrayStringConcat(arraySort(tables), ',')) AS s \
                 FROM system.query_log WHERE type = 'QueryFinish' AND is_initial_query \
                 AND log_comment = '{id}' ORDER BY event_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read query_log")
}

/// No `(minute, client_minute, client, server, conn_type)` twice under
/// `FINAL`.
async fn assert_no_key_twice(client: &ChClient, ctx: &str) {
    let twice = ch_count(
        client,
        "SELECT count() AS n FROM (SELECT count() AS c FROM service_edges FINAL \
         GROUP BY minute, client_minute, client, server, conn_type HAVING c > 1)",
    )
    .await;
    assert_eq!(twice, 0, "{ctx}: a key twice under FINAL");
}

/// The markers run every five minutes from `first` with no gap, the last
/// at or after `last_at_least`.
fn assert_markers_every_bucket(markers: &[i64], first: i64, last_at_least: i64, ctx: &str) {
    assert_eq!(
        markers.first().copied(),
        Some(first),
        "{ctx}: the oldest marker"
    );
    for pair in markers.windows(2) {
        assert_eq!(
            pair[1] - pair[0],
            BUCKET,
            "{ctx}: a gap in the markers: {markers:?}"
        );
    }
    assert!(
        markers.last().copied().unwrap_or(0) >= last_at_least,
        "{ctx}: the markers end before {last_at_least}: {markers:?}"
    );
}

/// G1 (T-C6, T-C7): fixture G's five edges, every field, paired from spans
/// before the job has seen it and summed from totals after; the whole
/// minutes of a window decide which totals count.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_graph_pairs_both_branches() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_400;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_g1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    ch_exec(&client, "SYSTEM STOP MERGES spans").await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "G1");

    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "G1 from spans",
    );

    process_edges(&client, anchor - 6 * MINUTE, anchor + 4 * MINUTE).await;
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "G1 from totals",
    );
    let b_rpc =
        |edge: &Edge| edge.client == "svc-a" && edge.server == "svc-b" && edge.conn == "rpc";
    for (start_ns, end_ns) in [
        (anchor, anchor + 60 * SEC),
        (anchor + 60 * SEC, anchor + 120 * SEC),
        (anchor + 59 * SEC, anchor + 300 * SEC),
        (anchor, anchor + 61 * SEC),
    ] {
        let got = graph_edges_of(port, start_ns, end_ns, "G1 minute windows");
        assert!(
            !got.iter().any(b_rpc),
            "G1: [{start_ns}, {end_ns}) cuts c1's or s1's minute, so svc-a -> svc-b rpc is not counted: {got:?}"
        );
    }
    let got = graph_edges_of(port, anchor, anchor + 120 * SEC, "G1 two minutes");
    assert_eq!(
        got.iter()
            .filter(|e| b_rpc(e))
            .map(|e| e.calls)
            .collect::<Vec<_>>(),
        vec![1],
        "G1: [L, L + 120 s) holds both minutes of c1 -> s1: {got:?}"
    );
}

/// The stepped answer over `[start, end)` as `client>server type` with its
/// `startMs calls failed p50 p95 p99` steps, in order, and `truncated`.
fn stepped_answer(port: u16, start: i64, end: i64, step: &str, ctx: &str) -> (Vec<String>, bool) {
    let path = format!("/api/traces/v1/service_graph?start={start}&end={end}&step={step}");
    let json = get(port, &path, ctx).json(ctx);
    let edges = json["edges"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: an edges array, got {json}"))
        .iter()
        .map(|entry| {
            let steps: Vec<String> = entry["steps"]
                .as_array()
                .unwrap_or_else(|| panic!("{ctx}: a steps array, got {json}"))
                .iter()
                .map(|step| {
                    format!(
                        "{} {} {} {} {} {}",
                        step["startMs"],
                        step["calls"],
                        step["failed"],
                        step["p50Ns"],
                        step["p95Ns"],
                        step["p99Ns"]
                    )
                })
                .collect();
            format!(
                "{}>{} {}: {}",
                entry["client"].as_str().unwrap_or_default(),
                entry["server"].as_str().unwrap_or_default(),
                entry["connectionType"].as_str().unwrap_or_default(),
                steps.join(", ")
            )
        })
        .collect();
    (edges, json["truncated"] == true)
}

/// GS1 (issue #870): five calls over twenty minutes, by five-minute steps:
/// paired from spans, half from totals and half from spans, and from totals
/// alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_stepped_service_graph_answers_per_step() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_029;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g870_s1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let anchor = fixture_anchor();
    let calls: [(&str, &str, i64, i64, i64, bool); 6] = [
        ("web", "checkout", 30_000, 30_500, 400, false),
        ("checkout", "payments", 10_000, 11_000, 100, false),
        // The client in the step before its server.
        ("checkout", "payments", 299_000, 301_000, 200, true),
        // The first millisecond of a step, and the last one before it.
        ("checkout", "payments", 899_000, 899_999, 150, false),
        ("checkout", "payments", 900_000, 900_000, 300, false),
        // After the window's end.
        ("checkout", "payments", 1_080_000, 1_081_000, 500, false),
    ];
    for (number, (from, to, client_ms, server_ms, latency_ms, failed)) in
        calls.into_iter().enumerate()
    {
        let number = u8::try_from(number).expect("six calls");
        let (trace, client_id) = (g_trace(0, 8, number), g_span_id(0, 1, number));
        let caller = g_span(
            trace,
            client_id,
            None,
            SpanKind::Client,
            anchor + client_ms * MILLI,
            MILLI,
            false,
            vec![],
        );
        let callee = g_span(
            trace,
            g_span_id(0, 2, number),
            Some(client_id),
            SpanKind::Server,
            anchor + server_ms * MILLI,
            latency_ms * MILLI,
            failed,
            vec![],
        );
        ingest_resources(port, vec![(from, vec![caller]), (to, vec![callee])], "GS1");
    }
    let at = |minutes: i64| (anchor + minutes * MINUTE) / MILLI;
    let step = |minutes: i64, calls: u64, failed: u64, latency_ms: i64| {
        let latency = (latency_ms * MILLI) as f64;
        format!(
            "{} {calls} {failed} {latency:?} {latency:?} {latency:?}",
            at(minutes)
        )
    };
    let edge_of = |edge: &str, steps: &[String]| format!("{edge}: {}", steps.join(", "));
    let end = anchor + 17 * MINUTE;
    for (phase, marker) in [
        ("from spans", None),
        ("half from totals", Some(9)),
        ("from totals", Some(19)),
    ] {
        if let Some(minute) = marker {
            process_edges(&client, anchor - 6 * MINUTE, anchor + minute * MINUTE).await;
            stop_edges_view(&client).await;
        }
        if phase == "from totals" {
            drop_the_spans(&client).await;
        }
        let ctx = format!("GS1 {phase}");
        let last = step(15, 1, 0, 300);
        // The second window starts inside a step that has calls: the step
        // keeps its own start. The minute it cuts is paired from spans, so
        // it is not asked once they are gone.
        let cut = (phase != "from totals").then_some(anchor + 5 * SEC);
        for start in std::iter::once(anchor).chain(cut) {
            assert_eq!(
                stepped_answer(port, start, end, "5m", &ctx),
                (
                    vec![
                        edge_of(
                            "checkout>payments rpc",
                            &[
                                step(0, 1, 0, 100),
                                step(5, 1, 1, 200),
                                step(10, 1, 0, 150),
                                last.clone()
                            ]
                        ),
                        edge_of("web>checkout rpc", &[step(0, 1, 0, 400)]),
                    ],
                    false
                ),
                "{ctx} from {start}: every call once, in its server span's step"
            );
        }
        let window = format!("/api/traces/v1/service_graph?start={anchor}&end={end}");
        assert_eq!(
            get(port, &format!("{window}&step="), &ctx).body,
            get(port, &window, &ctx).body,
            "{ctx}: an empty step is no step"
        );
        // A start inside a step: the step keeps its own start, and holds
        // only the calls of the window. No step without calls is listed.
        assert_eq!(
            stepped_answer(port, anchor + 6 * MINUTE, end, "5m", &ctx).0,
            vec![edge_of(
                "checkout>payments rpc",
                &[step(10, 1, 0, 150), last]
            )],
            "{ctx}: a cut first step"
        );
    }
}

/// GS2 (issue #870): over nine buckets of fixture G, half from totals and
/// half from spans, each edge's steps add up to the answer without a step,
/// whatever the step and the window's ends; and one step holding the whole
/// window is that answer.
#[tokio::test(flavor = "multi_thread")]
async fn the_steps_add_up_to_the_unstepped_answer() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_030;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g870_s2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_m1_data(port, anchor, "GS2");
    process_edges(&client, anchor - 26 * MINUTE, anchor - 11 * MINUTE).await;
    stop_edges_view(&client).await;
    for (start, end) in [
        (anchor - 35 * MINUTE, anchor + 10 * MINUTE),
        (anchor - 35 * MINUTE + 40 * SEC, anchor + 41 * SEC),
    ] {
        let whole = graph_edges_of(port, start, end, "GS2 whole");
        assert_eq!(whole.len(), 5, "GS2: fixture G's five edges");
        // A step that holds the whole window: one of the two has no boundary
        // in it, whatever the day.
        let holds = |hours: &i64| {
            let step_ns = hours * 60 * MINUTE;
            start / step_ns == (end - 1) / step_ns
        };
        let whole_step = [20_000, 19_000].into_iter().find(holds);
        let whole_step = format!("{}h", whole_step.expect("a step holds the window"));
        for step in ["1m", "5m", "7m", &whole_step] {
            let ctx = format!("GS2 [{start}, {end}) by {step}");
            let path = format!("/api/traces/v1/service_graph?start={start}&end={end}&step={step}");
            let json = get(port, &path, &ctx).json(&ctx);
            let summed: Vec<Edge> = json["edges"]
                .as_array()
                .expect("edges")
                .iter()
                .map(|entry| {
                    let steps = entry["steps"].as_array().expect("steps");
                    let total = |field: &str| {
                        steps
                            .iter()
                            .map(|step| step[field].as_u64().expect("a count"))
                            .sum()
                    };
                    let text = |field: &str| entry[field].as_str().unwrap_or_default().to_string();
                    let only = |field: &str| steps[0][field].as_f64().unwrap_or(f64::NAN);
                    Edge {
                        client: text("client"),
                        server: text("server"),
                        conn: text("connectionType"),
                        calls: total("calls"),
                        failed: total("failed"),
                        quantiles: [only("p50Ns"), only("p95Ns"), only("p99Ns")],
                    }
                })
                .collect();
            if step == whole_step {
                for entry in json["edges"].as_array().expect("edges") {
                    let listed = entry["steps"].as_array().expect("steps").len();
                    assert_eq!(listed, 1, "{ctx}: one step");
                }
                assert_edges(&summed, &whole, false, &ctx);
                continue;
            }
            let counts = |edges: &[Edge]| -> Vec<(String, String, String, u64, u64)> {
                edges
                    .iter()
                    .map(|entry| {
                        let names = (&entry.client, &entry.server, &entry.conn);
                        let (from, to, conn) = names;
                        (
                            from.clone(),
                            to.clone(),
                            conn.clone(),
                            entry.calls,
                            entry.failed,
                        )
                    })
                    .collect()
            };
            assert_eq!(counts(&summed), counts(&whole), "{ctx}");
            let minutes: i64 = step.trim_end_matches('m').parse().expect("minutes");
            for entry in json["edges"].as_array().expect("edges") {
                for listed in entry["steps"].as_array().expect("steps") {
                    let at = listed["startMs"].as_i64().expect("startMs");
                    assert_eq!(at % (minutes * MINUTE / MILLI), 0, "{ctx}: off the grid");
                }
            }
        }
    }
}

/// GS3 (issue #870): a day by minute keeps the 69 busiest edges: 70 edges
/// are truncated and 69 are not, and the statement reads the rows the one
/// without a step reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_day_by_minute_keeps_the_busiest_edges() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_031;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g870_s3")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let day = floor_to(now_ns(), NS_PER_DAY) - NS_PER_DAY;
    let day_start = ch_time(day);
    // Edge `n` has `n + 1` calls in each of 1,440 minutes; edge 0 only in
    // the day's last minute.
    ch_exec(
        &client,
        &format!(
            "INSERT INTO service_edges SELECT '', {day_start} + intDiv(number, 70) * 60 AS m, m, 'svc-a', \
             concat('svc-', leftPad(toString(number % 70 AS n), 2, '0')), 'rpc', n + 1, 0, \
             arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(1000)]), 1 \
             FROM numbers(100800) WHERE n > 0 OR number >= 100730"
        ),
    )
    .await;
    ch_exec(
        &client,
        &format!(
            "INSERT INTO service_edges SELECT '', {day_start} + 240 + number * 300 AS m, m, '', '', '', 0, 0, \
             arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(0)]), 1 \
             FROM numbers(288)"
        ),
    )
    .await;
    let first: Vec<String> = (1..70).rev().map(|n| format!("svc-{n:02}")).collect();
    let mut read = Vec::new();
    for (step, end, truncated) in [
        ("&step=1m", day + NS_PER_DAY, true),
        ("&step=1m", day + NS_PER_DAY - MINUTE, false),
        ("", day + NS_PER_DAY, false),
    ] {
        let ctx = format!("GS3 {step} to {end}");
        let path = format!("/api/traces/v1/service_graph?start={day}&end={end}{step}");
        let answer = get(port, &path, &ctx);
        let json = answer.json(&ctx);
        let edges = json["edges"].as_array().expect("edges");
        assert_eq!(json["truncated"], truncated, "{ctx}");
        if !step.is_empty() {
            let servers: Vec<&str> = edges
                .iter()
                .map(|entry| entry["server"].as_str().unwrap_or_default())
                .collect();
            assert_eq!(servers, first, "{ctx}: the busiest edges, in order");
            for entry in edges {
                let steps = entry["steps"].as_array().expect("steps").len() as i64;
                assert_eq!(steps, (end - day) / MINUTE, "{ctx}: a step per minute");
            }
        }
        let id = answer
            .headers
            .get("x-pulsus-query-id")
            .cloned()
            .unwrap_or_default();
        assert_eq!(
            statements_of(&client, &id).await.len(),
            1,
            "{ctx}: one statement"
        );
        read.push(
            ch_count(
                &client,
                &format!(
                    "SELECT read_rows AS n FROM system.query_log WHERE type = 'QueryFinish' \
                     AND is_initial_query AND log_comment = '{id}'"
                ),
            )
            .await,
        );
    }
    assert_eq!(read[0], read[2], "GS3: a step reads no more rows: {read:?}");

    // Half the day's rows as the budget, then 1 MiB as the memory ceiling:
    // refused with and without a step, naming the setting.
    let tight_port = 31_032;
    for (variable, value, named) in [
        (
            "PULSUS_TRACEQL_SCAN_BUDGET_ROWS",
            "50000",
            "trace scan budget of 50000 rows exceeded",
        ),
        (
            "PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES",
            "1048576",
            "reader.traceql_read_max_memory_bytes",
        ),
    ] {
        let _tight = spawn_ready_with_env(tight_port, &db, &[(variable, value)]);
        for step in ["", "&step=1m"] {
            let end = day + NS_PER_DAY;
            let path = format!("/api/traces/v1/service_graph?start={day}&end={end}{step}");
            let answer = request(tight_port, "GET", &path, None, &[]).expect("GS3: reachable");
            let body = String::from_utf8_lossy(&answer.body);
            assert_eq!(answer.status, 422, "GS3 {variable}{step}: {body}");
            assert!(body.contains(named), "GS3 {variable}{step}: {body}");
        }
    }
}

/// G2: two calls whose halves sit either side of a UTC midnight, 59.5 s
/// apart, counted from spans and from totals of four runs across the day.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_graph_takes_a_pair_across_midnight() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_401;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_g2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let midnight = floor_to(now_ns() - 30 * MINUTE, NS_PER_DAY);
    let half = |svc: &'static str, trace: u8, id: u8, parent: Option<u8>, at: i64| {
        let kind = if parent.is_some() {
            SpanKind::Server
        } else {
            SpanKind::Client
        };
        (
            svc,
            vec![g_span(
                g_trace(0, 9, trace),
                g_span_id(0, 9, id),
                parent.map(|p| g_span_id(0, 9, p)),
                kind,
                at,
                MILLI,
                false,
                vec![],
            )],
        )
    };
    for (svc, spans) in [
        half("svc-e", 1, 1, None, midnight - 58_500 * MILLI),
        half("svc-f", 1, 2, Some(1), midnight + SEC),
        half("svc-g", 2, 3, None, midnight + 58_500 * MILLI),
        half("svc-h", 2, 4, Some(3), midnight - SEC),
    ] {
        ingest(port, svc, spans, "G2");
    }
    let want = vec![
        edge("svc-e", "svc-f", "rpc", 1, 0, [MILLI as f64; 3]),
        edge("svc-g", "svc-h", "rpc", 1, 0, [MILLI as f64; 3]),
    ];
    for phase in ["from spans", "from totals"] {
        if phase == "from totals" {
            let runs = process_edges(&client, midnight - 11 * MINUTE, midnight + 9 * MINUTE).await;
            assert!(runs >= 1, "G2: the job ran");
            drop_the_spans(&client).await;
        }
        assert_graph(
            port,
            midnight - 60 * SEC,
            midnight + 60 * SEC,
            &want,
            true,
            &format!("G2 {phase}"),
        );
        assert_graph(
            port,
            midnight,
            midnight + 60 * SEC,
            &[],
            true,
            &format!("G2 {phase}, after midnight"),
        );
    }
}

/// G3: the cap. 1,001 edges answer the first 1,000 and `truncated`; 1,000
/// answer all and not `truncated`; from spans and from totals.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_graph_cap_sets_truncated() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_402;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_g3")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    let names: Vec<String> = (0..=1000).map(|i| format!("t{i:04}")).collect();
    let mut clients = Vec::new();
    let mut resources: Vec<(&str, Vec<Span>)> = Vec::new();
    for (i, name) in names.iter().enumerate() {
        let idx = u16::try_from(i).expect("1,001 traces").to_be_bytes();
        let mut trace = [0u8; 16];
        trace[0] = 0x5b;
        trace[1..3].copy_from_slice(&idx);
        trace[15] = 1;
        let cid = [0x5b, 1, idx[0], idx[1], 0, 0, 0, 1];
        let sid = [0x5b, 2, idx[0], idx[1], 0, 0, 0, 1];
        // The last edge alone sits after `L + 150 s`, so `[L, L + 150 s)`
        // holds exactly 1,000 edges.
        let at = if i == 1000 {
            anchor + 200 * SEC
        } else {
            anchor + 10 * SEC + i64::try_from(i).expect("small") * 10 * MILLI
        };
        clients.push(g_span(
            trace,
            cid,
            None,
            SpanKind::Client,
            at,
            MILLI,
            false,
            vec![],
        ));
        resources.push((
            name.as_str(),
            vec![g_span(
                trace,
                sid,
                Some(cid),
                SpanKind::Server,
                at,
                MILLI,
                false,
                vec![],
            )],
        ));
    }
    resources.push(("svc-a", clients));
    ingest_resources(port, resources, "G3");
    let first: Vec<String> = names[..1000].to_vec();
    for phase in ["from spans", "from totals"] {
        if phase == "from totals" {
            process_edges(&client, anchor - 6 * MINUTE, anchor + 4 * MINUTE).await;
            drop_the_spans(&client).await;
        }
        let (edges, truncated, _) =
            graph_answer(port, anchor, anchor + 300 * SEC, &format!("G3 {phase}"));
        assert_eq!(
            edges.iter().map(|e| e.server.clone()).collect::<Vec<_>>(),
            first,
            "G3 {phase}: the first 1,000 edges in order"
        );
        assert!(truncated, "G3 {phase}: 1,001 edges are truncated");
        let (edges, truncated, _) =
            graph_answer(port, anchor, anchor + 150 * SEC, &format!("G3 {phase}"));
        assert_eq!(edges.len(), 1000, "G3 {phase}: 1,000 edges");
        assert!(!truncated, "G3 {phase}: 1,000 edges are not truncated");
    }
}

/// G4: the request is one statement, reading `service_edges` and `spans`
/// and no other table.
#[tokio::test(flavor = "multi_thread")]
async fn the_service_graph_is_one_statement() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_403;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_g4")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "G4");
    process_edges(&client, anchor - 6 * MINUTE, anchor + 4 * MINUTE).await;
    let (edges, _, id) = graph_answer(port, anchor, anchor + 300 * SEC, "G4");
    assert_edges(&edges, &g1_rows(1), true, "G4");
    let statements = statements_of(&client, &id).await;
    assert_eq!(statements.len(), 1, "G4: one statement: {statements:?}");
    let tables = statements[0].rsplit(" :: ").next().unwrap_or_default();
    for want in ["service_edges", "spans"] {
        assert!(
            tables
                .split(',')
                .any(|t| t == format!("{}.{want}", db.name())),
            "G4: the statement reads {want}: {tables}"
        );
    }
    let others: Vec<&str> = tables
        .split(',')
        .filter(|t| {
            *t != format!("{}.service_edges", db.name()) && *t != format!("{}.spans", db.name())
        })
        .collect();
    assert!(
        others.is_empty(),
        "G4: the statement reads no other table: {others:?}"
    );
}

/// M1: the job covers every bucket once, in order, one part per run, and
/// the totals of nine buckets answer nine times fixture G.
#[tokio::test(flavor = "multi_thread")]
async fn the_edge_job_covers_every_bucket_once() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_404;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_m1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_m1_data(port, anchor, "M1");
    assert_edge_job(&client).await;
    let since = ch_string(&client, "SELECT toString(now64(6)) AS s").await;
    process_edges(&client, anchor - 36 * MINUTE, anchor + 9 * MINUTE).await;
    let newest = newest_ready_marker(&client).await;
    run_edges_until(&client, newest).await;
    stop_edges_view(&client).await;

    let markers = markers(&client).await;
    assert_markers_every_bucket(&markers, anchor - 36 * MINUTE, newest, "M1");
    ch_exec(&client, "SYSTEM FLUSH LOGS").await;
    // `TRUNCATE` logs empty covering parts as `NewPart` too; a run's part
    // always holds at least its marker.
    let parts = ch_count(
        &client,
        &format!(
            "SELECT count() AS n FROM system.part_log WHERE database = currentDatabase() \
             AND table = 'service_edges' AND event_type = 'NewPart' AND rows > 0 \
             AND event_time_microseconds >= toDateTime64('{since}', 6)"
        ),
    )
    .await;
    let log = client
        .query_strings(
            &format!(
                "SELECT concat(toString(event_time_microseconds), ' ', part_name, ' ', \
                 toString(rows)) AS s FROM system.part_log WHERE database = currentDatabase() \
                 AND table = 'service_edges' AND event_type = 'NewPart' AND rows > 0 \
                 AND event_time_microseconds >= toDateTime64('{since}', 6) \
                 ORDER BY event_time_microseconds"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read part_log");
    assert_eq!(
        parts,
        markers.len() as u64,
        "M1: one new part per marker (the test's own marker and one per run): {markers:?}, \
         parts since {since}: {log:?}"
    );
    assert_no_key_twice(&client, "M1").await;
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor - 35 * MINUTE,
        anchor + 10 * MINUTE,
        &g1_rows(9),
        false,
        "M1 from totals",
    );
}

/// M2: a job stopped for a while resumes at the bucket after its last
/// marker and skips none.
#[tokio::test(flavor = "multi_thread")]
async fn the_edge_job_catches_up_after_a_stop() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_405;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_m2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_m1_data(port, anchor, "M2");
    process_edges(&client, anchor - 36 * MINUTE, anchor - 21 * MINUTE).await;
    stop_edges_view(&client).await;
    let stopped_at = prefix_end(&client).await;
    assert!(
        stopped_at < anchor + 4 * MINUTE,
        "M2 precondition: the job stopped before L + 4 min, at {stopped_at}"
    );
    push_g_in_three(port, anchor + 5 * MINUTE, 30, "M2 extra copy");
    ch_exec(&client, "SYSTEM START VIEW service_edges_mv").await;
    run_edges_until(&client, anchor + 9 * MINUTE).await;
    stop_edges_view(&client).await;
    let markers = markers(&client).await;
    assert_markers_every_bucket(&markers, anchor - 36 * MINUTE, anchor + 9 * MINUTE, "M2");
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor - 35 * MINUTE,
        anchor + 10 * MINUTE,
        &g1_rows(10),
        false,
        "M2 from totals",
    );
}

/// M3: a run whose later rows never arrived counts once: the marker is
/// sorted last, so half a run carries no marker and the bucket is paired
/// again; a re-run replaces it.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_cut_short_counts_once() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_406;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_m3")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    // Merges stopped: a merge would replace the repeated keys before the
    // read, and a read without `FINAL` would then pass (issue #599 part A
    // §5.5).
    ch_exec(&client, "SYSTEM STOP MERGES service_edges").await;
    reset_edges(&client, anchor - 36 * MINUTE).await;
    push_m1_data(port, anchor, "M3");
    let select = ch_string(
        &client,
        "SELECT as_select AS s FROM system.tables WHERE database = currentDatabase() \
         AND name = 'service_edges_mv'",
    )
    .await;
    let rows = ch_count(&client, &format!("SELECT count() AS n FROM ({select})")).await;
    assert!(rows >= 2, "M3: a run's rows and its marker: {rows}");
    let half = rows / 2;
    for _ in 0..2 {
        ch_exec(
            &client,
            &format!("INSERT INTO service_edges SELECT * FROM ({select}) LIMIT {half}"),
        )
        .await;
        assert_eq!(
            markers(&client).await,
            vec![anchor - 36 * MINUTE],
            "M3: half a run carries no marker"
        );
    }
    run_edges_until(&client, anchor + 9 * MINUTE).await;
    stop_edges_view(&client).await;
    assert_no_key_twice(&client, "M3").await;
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor - 35 * MINUTE,
        anchor + 10 * MINUTE,
        &g1_rows(9),
        false,
        "M3 from totals",
    );
}

/// The job's statement from a render with `graph_job_max_rows` set.
fn edge_job_statement(db: &str, max_rows: u64) -> String {
    let ctx = pulsus_schema::RenderCtx {
        graph_job_max_rows: max_rows,
        ..pulsus_schema::RenderCtx::for_tests(db, 7)
    };
    let head = format!("CREATE MATERIALIZED VIEW {db}.service_edges_mv ");
    pulsus_schema::rendered_statements(&ctx)
        .into_iter()
        .find(|s| s.starts_with(&head))
        .unwrap_or_else(|| panic!("the render carries {head}"))
}

/// M4: a run over its row ceiling fails, writes nothing, and the bucket is
/// retried; with the ceiling back, the next runs cover it.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_over_its_row_cap_retries() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_407;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_m4")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    reset_edges(&client, anchor - 36 * MINUTE).await;
    push_m1_data(port, anchor, "M4");
    let capped = edge_job_statement(db.name(), 100);
    assert!(
        capped.contains("max_rows_to_read = 100,"),
        "M4: the render carries the lowered ceiling"
    );
    ch_exec(&client, "DROP VIEW service_edges_mv").await;
    ch_exec(&client, &capped).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let exception = loop {
        let exception = ch_string(
            &client,
            "SELECT exception AS s FROM system.view_refreshes WHERE database = currentDatabase() \
             AND view = 'service_edges_mv'",
        )
        .await;
        if !exception.is_empty() {
            break exception;
        }
        assert!(Instant::now() < deadline, "M4: no run failed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(
        exception.contains("Code: 158"),
        "M4: the run fails on its row ceiling: {exception}"
    );
    ch_exec(&client, "SYSTEM REFRESH VIEW service_edges_mv").await;
    let waited = client
        .execute(
            "SYSTEM WAIT VIEW service_edges_mv",
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await;
    assert!(waited.is_err(), "M4: the retried run fails too");
    assert_eq!(
        markers(&client).await,
        vec![anchor - 36 * MINUTE],
        "M4: a failed run writes no marker"
    );
    ch_exec(&client, "DROP VIEW service_edges_mv").await;
    ch_exec(
        &client,
        &edge_job_statement(db.name(), pulsus_schema::GRAPH_JOB_MAX_ROWS),
    )
    .await;
    run_edges_until(&client, anchor + 9 * MINUTE).await;
    stop_edges_view(&client).await;
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor - 35 * MINUTE,
        anchor + 10 * MINUTE,
        &g1_rows(9),
        false,
        "M4 from totals",
    );
}

/// R1: a window the job has not reached is paired from spans, under the
/// route's read ceilings and no refusal of its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_uncovered_window_is_paired_from_spans() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_408;
    let tight_port = 31_409;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_r1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "R1");
    insert_marker(&client, anchor - 61 * MINUTE).await;
    assert_graph(
        port,
        anchor - 120 * MINUTE,
        anchor + 60 * MINUTE,
        &g1_rows(1),
        true,
        "R1: a 3 h window, the job an hour behind",
    );
    let _tight = spawn_ready_with_env(
        tight_port,
        &db,
        &[("PULSUS_TRACEQL_SCAN_BUDGET_ROWS", "50")],
    );
    let path = format!(
        "/api/traces/v1/service_graph?start={}&end={}",
        anchor - 120 * MINUTE,
        anchor + 60 * MINUTE
    );
    let res = request(tight_port, "GET", &path, None, &[]).expect("R1: the route is reachable");
    assert_eq!(
        res.status,
        422,
        "R1: past the scan budget the request is refused as today: {:?}",
        String::from_utf8_lossy(&res.body)
    );
}

/// The non-empty parts `service_edges` has received, from `system.part_log`.
async fn new_parts(client: &ChClient) -> u64 {
    ch_exec(client, "SYSTEM FLUSH LOGS").await;
    ch_count(
        client,
        "SELECT count() AS n FROM system.part_log WHERE database = currentDatabase() \
         AND table = 'service_edges' AND event_type = 'NewPart' AND rows > 0",
    )
    .await
}

/// F1: a fresh deployment answers at once: its first run writes one
/// marker at the newest ready bucket, a push is paired from spans at once
/// and from totals once the job covers it.
#[tokio::test(flavor = "multi_thread")]
async fn a_fresh_deployment_answers_at_once() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_410;
    let before = now_ns();
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_f1")).await;
    let after = now_ns();
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    assert_edge_job(&client).await;
    let deadline = Instant::now() + Duration::from_secs(60);
    let first = loop {
        if let Some(marker) = markers(&client).await.first().copied() {
            break marker;
        }
        assert!(
            Instant::now() < deadline,
            "F1: the first run wrote no marker"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let at = |instant: i64| floor_to(instant - 3 * MINUTE, BUCKET) - MINUTE;
    assert!(
        first == at(before) || first == at(after),
        "F1: the first marker is at the newest ready bucket: {first}, not {} or {}",
        at(before),
        at(after)
    );
    // Caught up, a refresh writes nothing: no row, so no part. With no
    // `GROUP BY` the marker branch is an aggregate and returns one row
    // whatever its `WHERE`; its `HAVING` is what drops it.
    let mut checked = false;
    for _ in 0..3 {
        let ready = newest_ready_marker(&client).await;
        let before_parts = new_parts(&client).await;
        refresh_once(&client).await;
        let after_parts = new_parts(&client).await;
        if newest_ready_marker(&client).await != ready {
            continue;
        }
        assert_eq!(
            after_parts, before_parts,
            "F1: a refresh with no newly eligible bucket adds no part"
        );
        checked = true;
        break;
    }
    assert!(checked, "F1: no refresh landed inside one eligibility step");
    ch_exec(&client, "SYSTEM STOP MERGES spans").await;
    let anchor = floor_to(now_ns(), MINUTE) - 2 * MINUTE;
    push_g(port, anchor, 0, "F1");
    let end = now_ns();
    let start = end - 10 * MINUTE;
    assert_graph(
        port,
        start,
        end,
        &g1_rows(1),
        true,
        "F1 at once, from spans",
    );
    // The scheduled runs alone: G's last minute is `L + 1 min`.
    let deadline = Instant::now() + Duration::from_secs(15 * 60);
    while prefix_end(&client).await < anchor + MINUTE {
        assert!(
            Instant::now() < deadline,
            "F1: the job did not cover the push in 15 minutes"
        );
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    drop_the_spans(&client).await;
    assert_graph(port, start, end, &g1_rows(1), true, "F1 from totals");
}

/// F2: with no marker, the first run starts at the oldest stored day of
/// spans, so spans already stored are totalled.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_run_starts_at_the_oldest_stored_day() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_411;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_f2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "F2");
    let day = floor_to(anchor, NS_PER_DAY);
    ch_exec(&client, "SYSTEM START VIEW service_edges_mv").await;
    refresh_once(&client).await;
    assert_eq!(
        markers(&client).await.first().copied(),
        Some(day + 4 * MINUTE),
        "F2: the first run pairs the first bucket of the oldest stored day"
    );
    let runs = run_edges_until(&client, anchor + 4 * MINUTE).await;
    assert!(runs <= 290, "F2: {runs} runs");
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "F2 from totals",
    );
}

/// H1: a window before the first marker is paired from spans; one that
/// runs into the coverage takes its head from spans and its tail from
/// totals.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_before_the_first_marker_is_paired_from_spans() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_412;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_h1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "H1");
    process_edges(&client, anchor + 9 * MINUTE, anchor + 14 * MINUTE).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "H1 before the first marker",
    );
    assert_graph(
        port,
        anchor,
        anchor + 20 * MINUTE,
        &g1_rows(1),
        true,
        "H1 into the coverage",
    );
}

/// S1: the coverage read touches the markers' granules, not every row.
#[tokio::test(flavor = "multi_thread")]
async fn the_coverage_read_touches_only_the_markers() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_413;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_s1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let day = floor_to(now_ns(), NS_PER_DAY) - NS_PER_DAY;
    ch_exec(
        &client,
        &format!(
            "INSERT INTO service_edges SELECT '', {day_start} + intDiv(number, 20) * 60 AS m, m, 'svc-a', \
             concat('svc-', toString(number % 20)), 'rpc', 1, 0, \
             arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(1000)]), 1 \
             FROM numbers(28800)",
            day_start = ch_time(day)
        ),
    )
    .await;
    ch_exec(
        &client,
        &format!(
            "INSERT INTO service_edges SELECT '', {day_start} + 240 + number * 300 AS m, m, '', '', '', 0, 0, \
             arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(0)]), 1 \
             FROM numbers(288)",
            day_start = ch_time(day)
        ),
    )
    .await;
    ch_exec(&client, "OPTIMIZE TABLE service_edges FINAL").await;
    assert_eq!(
        ch_count(
            &client,
            "SELECT count() AS n FROM system.parts WHERE database = currentDatabase() \
             AND table = 'service_edges' AND active"
        )
        .await,
        1,
        "S1: one part"
    );
    let hour = day + 12 * 60 * MINUTE;
    let (edges, _, id) = graph_answer(port, hour, hour + 60 * MINUTE, "S1");
    assert_eq!(edges.len(), 20, "S1: the hour's twenty edges");
    assert!(
        edges.iter().all(|e| e.calls == 60),
        "S1: sixty calls each: {edges:?}"
    );
    // The route's own statement, measured again with the query condition
    // cache off, so a cached condition cannot lower the figure.
    settle_query_log(&[&client], &format!("log_comment = '{id}'"), 1).await;
    let statement = ch_string(
        &client,
        &format!(
            "SELECT query AS s FROM system.query_log WHERE type = 'QueryFinish' \
             AND log_comment = '{id}' AND is_initial_query"
        ),
    )
    .await;
    assert!(
        statement.contains("service_edges"),
        "S1: the route's statement: {statement}"
    );
    let measured = pulsus_testkit::test_ident(&format!("s1_{}", now_ns()));
    client
        .query_strings(
            &format!("SELECT toString(count()) AS s FROM ({statement})"),
            &QuerySettings::new()
                .set("use_query_condition_cache", 0u64)
                .set("query_id", measured.as_str()),
        )
        .await
        .expect("S1: the statement again");
    settle_query_log(&[&client], &format!("query_id = '{measured}'"), 1).await;
    let read = ch_count(
        &client,
        &format!(
            "SELECT read_rows AS n FROM system.query_log WHERE type = 'QueryFinish' \
             AND query_id = '{measured}'"
        ),
    )
    .await;
    assert!(
        read <= 8_192,
        "S1: the covered hour reads a few granules, not every row of the table: {read}"
    );
}

/// The part of `service_edges` holding the marker at `minute_ns`.
async fn part_of_marker(client: &ChClient, minute_ns: i64) -> String {
    ch_string(
        client,
        &format!(
            "SELECT _part AS s FROM service_edges WHERE conn_type = '' AND minute = {}",
            ch_time(minute_ns)
        ),
    )
    .await
}

/// P1 and J1's setup: M1's data processed with merges stopped, the job
/// stopped, and the part of the run for bucket `L − 20 min` found.
async fn processed_with_one_run_part(
    port: u16,
    client: &ChClient,
    anchor: i64,
    ctx: &str,
) -> String {
    assert_edge_job(client).await;
    ch_exec(client, "SYSTEM STOP MERGES service_edges").await;
    push_m1_data(port, anchor, ctx);
    process_edges(client, anchor - 36 * MINUTE, anchor + 9 * MINUTE).await;
    stop_edges_view(client).await;
    let part = part_of_marker(client, anchor - 16 * MINUTE).await;
    assert!(!part.is_empty(), "{ctx}: the run for L − 20 min has a part");
    part
}

/// P1: a run's part missing below newer runs' parts (a follower that
/// received the later runs first) leaves its interval paired from spans.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_earlier_run_is_paired_from_spans() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_414;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_p1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    let part = processed_with_one_run_part(port, &client, anchor, "P1").await;
    ch_exec(
        &client,
        &format!("ALTER TABLE service_edges DETACH PART '{part}'"),
    )
    .await;
    assert!(
        prefix_end(&client).await < anchor - 16 * MINUTE,
        "P1 precondition: the prefix stops before the detached run"
    );
    let window = (anchor - 35 * MINUTE, anchor + 10 * MINUTE);
    assert_graph(port, window.0, window.1, &g1_rows(9), false, "P1 detached");
    ch_exec(
        &client,
        &format!("ALTER TABLE service_edges ATTACH PART '{part}'"),
    )
    .await;
    assert_graph(port, window.0, window.1, &g1_rows(9), false, "P1 attached");
}

/// J1: the job pairs a bucket missing between markers before any later
/// one.
#[tokio::test(flavor = "multi_thread")]
async fn the_job_pairs_a_missing_bucket_first() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_415;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_j1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    let part = processed_with_one_run_part(port, &client, anchor, "J1").await;
    ch_exec(
        &client,
        &format!("ALTER TABLE service_edges DROP PART '{part}'"),
    )
    .await;
    let since = ch_string(&client, "SELECT toString(now64(6)) AS s").await;
    ch_exec(&client, "SYSTEM START VIEW service_edges_mv").await;
    refresh_once(&client).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "SYSTEM FLUSH LOGS").await;
    let first_new = ch_string(
        &client,
        &format!(
            "SELECT part_name AS s FROM system.part_log WHERE database = currentDatabase() \
             AND table = 'service_edges' AND event_type = 'NewPart' AND rows > 0 \
             AND event_time_microseconds >= toDateTime64('{since}', 6) \
             ORDER BY event_time_microseconds LIMIT 1"
        ),
    )
    .await;
    assert!(
        !first_new.is_empty(),
        "J1: a run after the drop wrote a part"
    );
    let shape = ch_string(
        &client,
        &format!(
            "SELECT concat(toString(toUnixTimestamp(minIf(minute, conn_type != ''))), ',', \
             toString(toUnixTimestamp(maxIf(minute, conn_type != ''))), ',', \
             arrayStringConcat(arrayMap(m -> toString(toUnixTimestamp(m)), \
             groupArrayIf(minute, conn_type = '')), ',')) AS s \
             FROM service_edges WHERE _part = '{first_new}'"
        ),
    )
    .await;
    let lo = (anchor - 20 * MINUTE) / SEC;
    let fields: Vec<i64> = shape
        .split(',')
        .map(|f| f.parse::<i64>().expect("a timestamp"))
        .collect();
    assert!(
        fields.len() == 3
            && fields[0] >= lo
            && fields[1] < lo + 300
            && fields[2] == (anchor - 16 * MINUTE) / SEC,
        "J1: the first run after the drop pairs [L − 20 min, L − 15 min) and marks L − 16 min: \
         {shape} (L − 20 min = {lo})"
    );
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor - 35 * MINUTE,
        anchor + 10 * MINUTE,
        &g1_rows(9),
        false,
        "J1 from totals",
    );
}

/// T1: the oldest marked bucket is read from totals, from its start.
#[tokio::test(flavor = "multi_thread")]
async fn the_oldest_marked_bucket_is_read_from_totals() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_416;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_t1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "T1");
    process_edges(&client, anchor - MINUTE, anchor + 4 * MINUTE).await;
    stop_edges_view(&client).await;
    ch_exec(
        &client,
        &format!(
            "ALTER TABLE service_edges DELETE WHERE conn_type = '' AND minute = {} \
             SETTINGS mutations_sync = 2",
            ch_time(anchor - MINUTE)
        ),
    )
    .await;
    assert_eq!(
        markers(&client).await.first().copied(),
        Some(anchor + 4 * MINUTE),
        "T1: G's own run is the oldest marker"
    );
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "T1 from totals",
    );
}

/// T2: a marker expires with its bucket's start, so it never outlives a
/// row of its run.
#[tokio::test(flavor = "multi_thread")]
async fn a_marker_expires_with_its_bucket_start() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_t2")).await;
    // This case needs a seven-day retention, not the suite's.
    live_db::drop_db(db.name()).await;
    live_db::build_schema_with_retention(db.name(), 7).await;
    let client = ch_data(&db).await;
    stop_edges_view(&client).await;
    ch_exec(&client, "TRUNCATE TABLE service_edges").await;
    let marker_ns = floor_to(now_ns(), MINUTE) - 7 * NS_PER_DAY + 3 * MINUTE;
    let digest = "arrayReduce('quantilesTDigestState(0.5, 0.95, 0.99)', [toInt64(1000)])";
    ch_exec(
        &client,
        &format!(
            "INSERT INTO service_edges VALUES \
             ('', {m0}, {m0}, '', '', '', 0, 0, {digest}, 1), \
             ('', {expired_minute}, {expired_minute}, 'svc-a', 'svc-x', 'rpc', 1, 0, {digest}, 1), \
             ('', {kept_minute}, {kept_minute}, 'svc-a', 'svc-y', 'rpc', 1, 0, {digest}, 1)",
            m0 = ch_time(marker_ns),
            expired_minute = ch_time(marker_ns - 4 * MINUTE),
            kept_minute = ch_time(marker_ns - MINUTE),
        ),
    )
    .await;
    ch_exec(&client, "OPTIMIZE TABLE service_edges FINAL").await;
    let left = client
        .query_strings(
            "SELECT concat(conn_type, ':', server) AS s FROM service_edges ORDER BY minute",
            &QuerySettings::new(),
        )
        .await
        .expect("read service_edges");
    assert_eq!(
        left,
        vec!["rpc:svc-y".to_string()],
        "T2: the marker expires with the row at its bucket's start"
    );
}

/// Z1 (L1): a half stored after its bucket is finalized is not added to
/// the totals. The server half sits in a finalized bucket; its client
/// arrives later, inside the next bucket's client margin, and that run
/// pairs only its own bucket's servers.
#[tokio::test(flavor = "multi_thread")]
async fn a_half_stored_after_its_bucket_is_finalized_is_not_counted() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_424;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_z1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    reset_edges(&client, anchor - MINUTE).await;
    ch_exec(&client, "SYSTEM STOP MERGES spans").await;
    let trace = g_trace(0, 7, 9);
    let c9 = g_span_id(0, 7, 1);
    ingest(
        port,
        "svc-k",
        vec![g_span(
            trace,
            g_span_id(0, 7, 2),
            Some(c9),
            SpanKind::Server,
            anchor + 4 * MINUTE + 50 * SEC,
            MILLI,
            false,
            vec![],
        )],
        "Z1: s9",
    );
    let select = ch_string(
        &client,
        "SELECT as_select AS s FROM system.tables WHERE database = currentDatabase() \
         AND name = 'service_edges_mv'",
    )
    .await;
    let run = format!("INSERT INTO service_edges SELECT * FROM ({select})");
    ch_exec(&client, &run).await;
    assert_eq!(
        markers(&client).await,
        vec![anchor - MINUTE, anchor + 4 * MINUTE],
        "Z1: the first run finalizes s9's bucket"
    );
    ingest(
        port,
        "svc-j",
        vec![g_span(
            trace,
            c9,
            None,
            SpanKind::Client,
            anchor + 4 * MINUTE + 40 * SEC,
            SEC,
            false,
            vec![],
        )],
        "Z1: c9, late",
    );
    ch_exec(&client, &run).await;
    assert_eq!(
        markers(&client).await,
        vec![anchor - MINUTE, anchor + 4 * MINUTE, anchor + 9 * MINUTE],
        "Z1: the second run finalizes the next bucket"
    );
    drop_the_spans(&client).await;
    let got = graph_edges_of(port, anchor, anchor + 10 * MINUTE, "Z1");
    assert!(
        !got.iter()
            .any(|e| e.client == "svc-j" && e.server == "svc-k"),
        "Z1: the late client is not added to the totals: {got:?}"
    );
}

/// KS2 (part C D6): the job reads `spans` after its scalars. Every part
/// snapshot of the run is delayed 4 s; fixture G's server halves are pushed
/// 6 s after the run starts, after the snapshot a direct `FROM spans` read
/// takes and before the one a `merge()` read takes after the watermark's
/// waits. The run's totals hold fixture G whole.
#[tokio::test(flavor = "multi_thread")]
async fn the_job_reads_spans_after_its_scalars() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_425;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_ks2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    start_edges(&client, anchor - MINUTE).await;
    stop_edges_view(&client).await;
    let mut pushes = fixture_g(anchor, 0);
    let servers: Vec<(&str, Vec<Span>)> = [1usize, 2, 3, 4, 6, 7]
        .into_iter()
        .map(|i| (pushes[i].0, std::mem::take(&mut pushes[i].1)))
        .collect();
    for i in [0usize, 5] {
        let (service, spans) = (pushes[i].0, std::mem::take(&mut pushes[i].1));
        ingest(
            port,
            service,
            spans,
            &format!("KS2: client half P{}", i + 1),
        );
    }
    let select = ch_string(
        &client,
        "SELECT as_select AS s FROM system.tables WHERE database = currentDatabase() \
         AND name = 'service_edges_mv'",
    )
    .await;
    let tag = pulsus_testkit::test_ident(&format!("ks2_{}", now_ns()));
    let run = format!(
        "INSERT INTO service_edges SELECT * FROM ({select}) \
         SETTINGS merge_tree_storage_snapshot_sleep_ms = 4000"
    );
    let runner = ch_data(db.name()).await;
    let settings = QuerySettings::new().set("log_comment", &tag);
    let started = Instant::now();
    let task = tokio::spawn(async move {
        runner
            .execute(&run, &settings, Idempotency::NonIdempotent)
            .await
    });
    tokio::time::sleep(Duration::from_secs(6).saturating_sub(started.elapsed())).await;
    let push_ctx = "KS2: the server halves";
    tokio::task::block_in_place(|| ingest_resources(port, servers, push_ctx));
    task.await
        .expect("KS2: the run's task")
        .expect("KS2: the run succeeds");
    // The run's `QueryFinish` row can reach the log after its response.
    let deadline = Instant::now() + Duration::from_secs(30);
    let offsets = loop {
        ch_exec(&client, "SYSTEM FLUSH LOGS").await;
        let offsets = ch_string(
            &client,
            &format!(
                "SELECT concat(toString(dateDiff('millisecond', r.s, p.f)), ' ', \
                    toString(r.n), ' ', toString(p.n)) AS s \
             FROM (SELECT min(query_start_time_microseconds) AS s, count() AS n \
                   FROM system.query_log WHERE type = 'QueryFinish' \
                   AND log_comment = '{tag}') AS r, \
                  (SELECT max(event_time_microseconds) AS f, count() AS n \
                   FROM system.query_log WHERE type = 'QueryFinish' \
                   AND query_kind = 'Insert' AND has(tables, '{db}.trace_landing') \
                   AND event_time_microseconds >= (SELECT min(query_start_time_microseconds) \
                       FROM system.query_log WHERE type = 'QueryFinish' \
                       AND log_comment = '{tag}')) AS p",
                db = db.name()
            ),
        )
        .await;
        if !offsets.ends_with(" 0") && offsets.split(' ').nth(1) != Some("0") {
            break offsets;
        }
        assert!(
            Instant::now() < deadline,
            "KS2: the run's and the push's log rows: {offsets}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    println!("KS2: the push's finish after the run's start, ms; runs; pushes: {offsets}");
    let parts: Vec<i64> = offsets
        .split(' ')
        .map(|x| x.parse().expect("a number"))
        .collect();
    assert!(
        parts[1] == 1 && parts[2] >= 1 && (5_000..=11_000).contains(&parts[0]),
        "KS2 precondition: the push finished between 5 s and 11 s after the run started \
         (ms, runs, pushes): {offsets}"
    );
    assert_eq!(
        markers(&client).await,
        vec![anchor - MINUTE, anchor + 4 * MINUTE],
        "KS2: the run finalized G's interval"
    );
    drop_the_spans(&client).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "KS2: G from the run's totals",
    );
}

/// W1: a bucket becomes ready three minutes after it ends, not before and
/// not much after.
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_waits_three_minutes() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_417;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_w1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let now = server_now(&client).await;
    process_edges(
        &client,
        floor_to(now, BUCKET) - 11 * MINUTE,
        newest_ready_marker(&client).await,
    )
    .await;
    for (from, to, behind) in [(160, 175, 5 * MINUTE), (185, 200, 0)] {
        let deadline = Instant::now() + Duration::from_secs(6 * 60);
        let at = loop {
            let now = server_now(&client).await;
            let into = (now - floor_to(now, BUCKET)) / SEC;
            if (from..to).contains(&into) {
                break now;
            }
            assert!(
                Instant::now() < deadline,
                "W1: never {from} s into a bucket"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        };
        refresh_once(&client).await;
        assert_eq!(
            prefix_end(&client).await + MINUTE,
            floor_to(at, BUCKET) - behind,
            "W1: {from}–{to} s into a bucket, the coverage ends {behind} ns before its start"
        );
    }
}

/// X2: a call across either edge of the coverage counts once.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_across_the_coverage_edges_is_counted_once() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_418;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_x2")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    let pair = |number: u8, server: &'static str, client_at: i64, server_at: i64| {
        let trace = g_trace(0, 8, number);
        let cid = g_span_id(0, 8, number);
        let sid = g_span_id(0, 9, number);
        [
            (
                "svc-a",
                vec![g_span(
                    trace,
                    cid,
                    None,
                    SpanKind::Client,
                    client_at,
                    MILLI,
                    false,
                    vec![],
                )],
            ),
            (
                server,
                vec![g_span(
                    trace,
                    sid,
                    Some(cid),
                    SpanKind::Server,
                    server_at,
                    MILLI,
                    false,
                    vec![],
                )],
            ),
        ]
    };
    let mut resources = Vec::new();
    resources.extend(pair(1, "svc-x", anchor - SEC, anchor + 58_500 * MILLI));
    resources.extend(pair(2, "svc-y", anchor + 10 * SEC, anchor + 15 * SEC));
    resources.extend(pair(
        3,
        "svc-z",
        anchor + 10 * MINUTE - 59 * SEC,
        anchor + 10 * MINUTE + 500 * MILLI,
    ));
    ingest_resources(port, resources, "X2");
    process_edges(&client, anchor - MINUTE, anchor + 9 * MINUTE).await;
    stop_edges_view(&client).await;
    ch_exec(
        &client,
        &format!(
            "ALTER TABLE service_edges DELETE WHERE conn_type = '' \
             AND (minute = {} OR minute > {}) SETTINGS mutations_sync = 2",
            ch_time(anchor - MINUTE),
            ch_time(anchor + 9 * MINUTE)
        ),
    )
    .await;
    assert_eq!(
        markers(&client).await,
        vec![anchor + 4 * MINUTE, anchor + 9 * MINUTE],
        "X2: the coverage is [K, K + 10 min)"
    );
    let want = vec![
        edge("svc-a", "svc-x", "rpc", 1, 0, [MILLI as f64; 3]),
        edge("svc-a", "svc-y", "rpc", 1, 0, [MILLI as f64; 3]),
        edge("svc-a", "svc-z", "rpc", 1, 0, [MILLI as f64; 3]),
    ];
    assert_graph(
        port,
        anchor - 5 * MINUTE,
        anchor + 15 * MINUTE,
        &want,
        true,
        "X2",
    );
}

/// Q1: the job's run carries its nine settings.
#[tokio::test(flavor = "multi_thread")]
async fn the_job_runs_under_its_ceilings() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_q1")).await;
    let client = ch_data(&db).await;
    assert_edge_job(&client).await;
    // The log keeps the refreshes of earlier runs over a database of this
    // name, so both reads take only those from here on.
    let since = ch_string(&client, "SELECT toString(now64(6)) AS s").await;
    refresh_once(&client).await;
    let refreshes = format!(
        "log_comment = 'refresh of {}.service_edges_mv' \
         AND query_start_time_microseconds >= toDateTime64('{since}', 6)",
        db.name()
    );
    settle_query_log(&[&client], &refreshes, 1).await;
    let names = [
        "max_threads",
        "max_memory_usage",
        "max_rows_to_read",
        "read_overflow_mode",
        "max_execution_time",
        "max_insert_threads",
        "max_insert_block_size",
        "min_insert_block_size_rows",
        "min_insert_block_size_bytes",
    ];
    let got = ch_string(
        &client,
        &format!(
            "SELECT arrayStringConcat([{}], ',') AS s FROM system.query_log \
             WHERE type = 'QueryFinish' AND {refreshes} \
             ORDER BY event_time_microseconds DESC LIMIT 1",
            names
                .iter()
                .map(|n| format!("Settings['{n}']"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    )
    .await;
    assert_eq!(
        got, "4,4294967296,60000000,throw,50,1,100000000,100000000,10000000000",
        "Q1: the run's settings, in the order {names:?}"
    );
}

/// D1: a push after a bucket is finalized changes no answer: neither the
/// job nor the read pairs a finalized bucket again.
#[tokio::test(flavor = "multi_thread")]
async fn a_push_after_processing_is_not_counted() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_419;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_d1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    ch_exec(&client, "SYSTEM STOP MERGES spans").await;
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "D1");
    process_edges(&client, anchor - 6 * MINUTE, anchor + 4 * MINUTE).await;
    let pushes = fixture_g(anchor, 0);
    let mut again = pushes[3].1.clone();
    again.push(g_span(
        g_trace(0, 3, 2),
        g_span_id(0, 5, 2),
        None,
        SpanKind::Internal,
        anchor + 6 * SEC,
        MILLI,
        false,
        vec![],
    ));
    ingest(port, "svc-d", again, "D1: P4 again");
    let mut e01 = pushes[3].1[0].clone();
    e01.end_time_unix_nano = e01.start_time_unix_nano + 99_000_000;
    ingest(port, "svc-d", vec![e01], "D1: e01 changed");
    // Past readiness: the runs the job would make now.
    run_edges_until(&client, newest_ready_marker(&client).await).await;
    refresh_once(&client).await;
    assert_graph(
        port,
        anchor,
        anchor + 300 * SEC,
        &g1_rows(1),
        true,
        "D1 with spans kept",
    );
}

/// A database a test creates beside its [`ScopedDb`], dropped on the way
/// in by the caller and here on the way out.
struct SideDb(String);

impl Drop for SideDb {
    fn drop(&mut self) {
        let name = self.0.clone();
        let _ = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build a current-thread runtime")
                .block_on(live_db::drop_db(&name));
        })
        .join();
    }
}

/// `pulsusdb` as a reader of another cluster: its own database holds only
/// the `spans` routing table, named with `suffix`, and its configured
/// cluster does not exist. No schema is built for it; its database states
/// the suite's retention, which the binary reads at startup (issue #497).
fn spawn_routed_reader(port: u16, reader: &SideDb, suffix: &str) -> ChildGuard {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
    cmd.env("PULSUS_HOST", "127.0.0.1")
        .env("PULSUS_PORT", port.to_string())
        .env("CLICKHOUSE_SERVER", live_db::ch_host())
        .env("CLICKHOUSE_HTTP_PORT", live_db::ch_http_port().to_string())
        .env("CLICKHOUSE_DB", &reader.0)
        .env("PULSUS_MODE", "reader")
        .env("PULSUS_CLUSTER", "no_such_cluster")
        .env("PULSUS_DIST_SUFFIX", suffix);
    let guard = ChildGuard(cmd.spawn().expect("spawn pulsusdb"));
    // Its metrics label cache has no tables to warm from, so `/ready`
    // stops at "label cache warming": the pool is up and the trace routes
    // serve, which is all these cases need.
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if request(port, "GET", "/ready", None, &[]).is_some_and(|r| {
            r.status == 200 || String::from_utf8_lossy(&r.body) == "label cache warming"
        }) {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("the reader's pool was not up within 60s");
}

/// The `spans` routing table of the reader database, pointing at `db` on
/// the server's own `default` cluster.
async fn route_spans(admin: &ChClient, reader: &SideDb, db: &str) {
    ch_exec(
        admin,
        &format!(
            "CREATE TABLE {reader_db}.spans_q AS {db}.spans \
             ENGINE = Distributed('default', '{db}', 'spans', cityHash64(trace_id))",
            reader_db = reader.0
        ),
    )
    .await;
}

/// The finished top-level statements of request `id` that read the routing
/// table's definition.
async fn target_lookups(client: &ChClient, id: &str) -> usize {
    statements_of(client, id)
        .await
        .iter()
        .filter(|s| s.contains("engine_full"))
        .count()
}

/// N1 (review note 1 on part A): the graph's target is read once per
/// process, not once per request: the server builds an engine per request,
/// so two route requests show it. The reader's database holds only the
/// routing table and its configured cluster does not exist, so an answer
/// at all shows the target came from the routing table's definition.
#[tokio::test(flavor = "multi_thread")]
async fn the_graph_target_is_read_once_per_process() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_420;
    let reader_port = 31_421;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_n1")).await;
    let _server = spawn_ready(port, &db);
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "N1");
    let admin = ch_admin().await;
    let reader = SideDb(format!("{}_q", db.name()));
    live_db::drop_db(&reader.0).await;
    ch_exec(
        &admin,
        &format!(
            "CREATE DATABASE {} COMMENT 'retention_days={}'",
            reader.0,
            live_db::SCHEMA_RETENTION_DAYS
        ),
    )
    .await;
    route_spans(&admin, &reader, db.name()).await;
    let _reader = spawn_routed_reader(reader_port, &reader, "_q");
    let mut lookups = Vec::new();
    for number in 1..=2 {
        let (edges, _, id) = graph_answer(
            reader_port,
            anchor,
            anchor + 300 * SEC,
            &format!("N1 request {number}"),
        );
        assert_edges(&edges, &g1_rows(1), true, &format!("N1 request {number}"));
        lookups.push(target_lookups(&admin, &id).await);
    }
    assert_eq!(
        lookups,
        vec![1, 0],
        "N1: the first request reads the target and the second reuses it"
    );
}

/// N2 (review note 2 on part A): a failed target read fails the request
/// and is read again next time; once it succeeds it is kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_target_read_is_retried() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_422;
    let reader_port = 31_423;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g599_n2")).await;
    let _server = spawn_ready(port, &db);
    let anchor = fixture_anchor();
    push_g(port, anchor, 0, "N2");
    let admin = ch_admin().await;
    let reader = SideDb(format!("{}_q", db.name()));
    live_db::drop_db(&reader.0).await;
    ch_exec(
        &admin,
        &format!(
            "CREATE DATABASE {} COMMENT 'retention_days={}'",
            reader.0,
            live_db::SCHEMA_RETENTION_DAYS
        ),
    )
    .await;
    // A routing table that routes nothing: not a `Distributed` definition.
    ch_exec(
        &admin,
        &format!("CREATE TABLE {}.spans_q AS {}.spans", reader.0, db.name()),
    )
    .await;
    let _reader = spawn_routed_reader(reader_port, &reader, "_q");
    let path = format!(
        "/api/traces/v1/service_graph?start={}&end={}",
        anchor,
        anchor + 300 * SEC
    );
    let res = request(reader_port, "GET", &path, None, &[]).expect("N2: reachable");
    assert_eq!(
        res.status,
        500,
        "N2: a definition that names no target fails the request: {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let failed_id = res
        .headers
        .get("x-pulsus-query-id")
        .cloned()
        .unwrap_or_default();
    assert_eq!(
        target_lookups(&admin, &failed_id).await,
        1,
        "N2: the failed request read the definition"
    );
    ch_exec(&admin, &format!("DROP TABLE {}.spans_q SYNC", reader.0)).await;
    route_spans(&admin, &reader, db.name()).await;
    let mut lookups = Vec::new();
    for number in 1..=2 {
        let (edges, _, id) = graph_answer(
            reader_port,
            anchor,
            anchor + 300 * SEC,
            &format!("N2 retry {number}"),
        );
        assert_edges(&edges, &g1_rows(1), true, &format!("N2 retry {number}"));
        lookups.push(target_lookups(&admin, &id).await);
    }
    assert_eq!(
        lookups,
        vec![1, 0],
        "N2: the request after the failure reads the target again, and the next reuses it"
    );
}

// ---------------------------------------------------------------------
// T-Q1 whole (issue #602 part 3c): every request of
// `docs/TraceQL/measure/api_requests.tsv` issues the statements its
// `statements` column gives, and answers the status its `route today`
// column gives.
// ---------------------------------------------------------------------

/// One routed row of `api_requests.tsv`.
struct RequestRow {
    statement: String,
    method: String,
    path: String,
    query: String,
    statements: u64,
    status: u16,
}

/// The routed rows of `api_requests.tsv`: every line that is not a `#`
/// comment and not the header, whose `method` is not `-`. A `-` row has no
/// route, so it must carry `-` in both count columns.
fn api_request_rows() -> Vec<RequestRow> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/TraceQL/measure/api_requests.tsv");
    let text = std::fs::read_to_string(&path).expect("read api_requests.tsv");
    let mut rows = Vec::new();
    let mut header_seen = false;
    for line in text.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if !header_seen {
            assert!(line.starts_with("statement\t"), "the header, got {line:?}");
            header_seen = true;
            continue;
        }
        let cols: Vec<&str> = line.split('\t').collect();
        assert_eq!(cols.len(), 6, "six columns: {line:?}");
        if cols[1] == "-" {
            assert_eq!(
                (cols[4], cols[5]),
                ("-", "-"),
                "{}: a row with no route has no count and no status",
                cols[0]
            );
            continue;
        }
        rows.push(RequestRow {
            statement: cols[0].to_string(),
            method: cols[1].to_string(),
            path: cols[2].to_string(),
            query: cols[3].to_string(),
            statements: cols[4]
                .parse()
                .unwrap_or_else(|_| panic!("{}: statements {:?}", cols[0], cols[4])),
            status: cols[5]
                .parse()
                .unwrap_or_else(|_| panic!("{}: route today {:?}", cols[0], cols[5])),
        });
    }
    rows
}

/// The parameter names a row's query string carries. A `q` value can hold
/// `&&`, `&>`, `&~` and `&<`, so the string is split on `&` only where
/// one of these follows it.
const T_Q1_PARAMS: [&str; 7] = [
    "q=",
    "start=",
    "end=",
    "limit=",
    "step=",
    "exemplars=",
    "scope=",
];

/// A row's query string with every value percent-encoded.
fn encoded_query(query: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    for (i, character) in query.char_indices() {
        if character == '&' && T_Q1_PARAMS.iter().any(|p| query[i + 1..].starts_with(p)) {
            parts.push(std::mem::take(&mut current));
        } else {
            current.push(character);
        }
    }
    parts.push(current);
    parts
        .iter()
        .map(|part| {
            let (key, value) = part
                .split_once('=')
                .unwrap_or_else(|| panic!("a parameter, got {part:?} in {query:?}"));
            format!("{key}={}", enc(value))
        })
        .collect::<Vec<_>>()
        .join("&")
}

/// The statements `system.query_log` holds for `id` on `db`: finished or
/// failed, issued by the server and not by another statement.
async fn statements_for(admin: &ChClient, db: &str, id: &str) -> u64 {
    ch_exec(admin, "SYSTEM FLUSH LOGS").await;
    ch_count(
        admin,
        &format!(
            "SELECT uniqExact(query_id) AS n FROM system.query_log \
             WHERE log_comment = '{id}' AND type != 'QueryStart' AND is_initial_query \
             AND current_database = '{db}'"
        ),
    )
    .await
}

/// `T-Q1` (issue #602 part 3c): **every routed request in
/// `docs/TraceQL/measure/api_requests.tsv` issues exactly the statements
/// its row gives, and answers the status its row gives.**
///
/// The fixture is the file's own premise: two traces of service
/// `checkout`, one of 20 spans and one of 1,000, ten minutes before the
/// window's end, so the newest five minutes of the window hold no span.
/// A search then reads that slice and the window, which is why most
/// searches are two statements; with spans in the newest slice the same
/// request could be one.
///
/// A statement is counted by the request's own `X-Pulsus-Query-Id`, which
/// the server stamps on every statement as `log_comment`. The count waits
/// for the row's figure, then reads once more, so a late statement past
/// the figure is seen.
#[tokio::test(flavor = "multi_thread")]
async fn t_q1_every_request_issues_the_statements_its_row_states() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_791;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_t_q1_rows")).await;
    let _server = spawn_ready(port, &db);
    let admin = ch_admin().await;

    let now_s = now_ns() / SEC;
    let end_s = (now_s - 3_600).div_euclid(300) * 300;
    let start_s = end_s - 600;
    let first_ns = (start_s + 60) * SEC;
    let t20: [u8; 16] = [
        0x50, 0xfb, 0x0c, 0xd9, 0x92, 0x60, 0xac, 0x2a, 0x15, 0xd0, 0xa6, 0xf2, 0x08, 0x12, 0x67,
        0x42,
    ];
    let t1000: [u8; 16] = [
        0x9e, 0x0a, 0xe9, 0x51, 0x31, 0xb5, 0xbe, 0xdb, 0xee, 0xa2, 0xc9, 0xeb, 0x52, 0x34, 0xf1,
        0xec,
    ];
    for (tid, span_count) in [(t20, 20_u64), (t1000, 1_000)] {
        let spans = (1..=span_count)
            .map(|i| plain_span(tid, i.to_be_bytes(), first_ns + (i as i64 - 1) * MILLI))
            .collect();
        one_resource_push(port, "checkout", spans, "T-Q1 fixture");
        stored_in_spans(&admin, db.name(), &hex(&tid), span_count).await;
    }
    let t20_hex = hex(&t20);
    let t1000_hex = hex(&t1000);
    let substitute = |text: &str| {
        text.replace("$T1000", &t1000_hex)
            .replace("$T20", &t20_hex)
            .replace("$S", &start_s.to_string())
            .replace("$E", &end_s.to_string())
    };

    let rows = api_request_rows();
    let mut failures: Vec<String> = Vec::new();
    for row in &rows {
        let path = substitute(&row.path);
        let target = if row.query.is_empty() {
            path
        } else {
            format!("{path}?{}", encoded_query(&substitute(&row.query)))
        };
        let res = request(port, &row.method, &target, None, &[])
            .unwrap_or_else(|| panic!("{}: reachable", row.statement));
        let Some(id) = res.headers.get("x-pulsus-query-id").cloned() else {
            failures.push(format!(
                "{}: no X-Pulsus-Query-Id (status {})",
                row.statement, res.status
            ));
            continue;
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut statements = statements_for(&admin, db.name(), &id).await;
        while statements < row.statements && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(200)).await;
            statements = statements_for(&admin, db.name(), &id).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        statements = statements_for(&admin, db.name(), &id).await;
        if res.status != row.status || statements != row.statements {
            failures.push(format!(
                "{}: status {} and {statements} statements; the row says {} and {}",
                row.statement, res.status, row.status, row.statements
            ));
        }
    }
    let at = |statements: u64| rows.iter().filter(|r| r.statements == statements).count();
    let distribution = (at(1), at(2));
    let routed = rows.len();
    assert!(
        failures.is_empty(),
        "{} of {routed} rows differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
    assert_eq!(routed, 61, "the routed rows of api_requests.tsv");
    assert_eq!(
        distribution,
        (20, 41),
        "the routed rows at one statement and at two"
    );
}

// ---------------------------------------------------------------------
// Issue #493: one key holding a scalar on one span and an array on another
// ---------------------------------------------------------------------

/// Five one-span traces in one push, so one insert holds a scalar and the
/// arrays of `span.num`: `h1` the integer 500, `h2` `[500]`, `h3` the
/// string "500", `h4` `[1, 2]`, `h5` `[]`.
fn push_array_fixture(port: u16, start_ns: i64) {
    let int = |i: i64| AnyValue {
        value: Some(Value::IntValue(i)),
    };
    let array = |values: Vec<AnyValue>| Value::ArrayValue(ArrayValue { values });
    let nums = [
        ("h1", Value::IntValue(500)),
        ("h2", array(vec![int(500)])),
        ("h3", Value::StringValue("500".to_string())),
        ("h4", array(vec![int(1), int(2)])),
        ("h5", array(vec![])),
    ];
    let spans = nums
        .into_iter()
        .enumerate()
        .map(|(i, (name, num))| {
            let number = u8::try_from(i + 1).expect("five spans");
            Span {
                trace_id: [0x49, 0x30, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, number].to_vec(),
                span_id: sid(number).to_vec(),
                name: name.to_string(),
                kind: SpanKind::Server as i32,
                start_time_unix_nano: u64::try_from(start_ns + i64::from(number))
                    .expect("post-epoch"),
                end_time_unix_nano: u64::try_from(start_ns + i64::from(number) + 1_000_000)
                    .expect("post-epoch"),
                attributes: vec![kv_val("num", num)],
                ..Default::default()
            }
        })
        .collect();
    push(
        port,
        vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "svc493")],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            ..Default::default()
        }],
        "issue #493 fixture",
    );
}

/// The status and JSON body of one GET, or the status and the body's text.
fn get_any(port: u16, path: &str) -> (u16, serde_json::Value) {
    let res = request(port, "GET", path, None, &[]).expect("the server is reachable");
    let body = serde_json::from_slice(&res.body).unwrap_or_else(|_| {
        serde_json::Value::String(String::from_utf8_lossy(&res.body).into_owned())
    });
    (res.status, body)
}

/// Each returned trace's root name with its first spanSet's attributes
/// less the key `skip`, sorted by name.
fn search_rows(body: &serde_json::Value, skip: &str) -> Vec<String> {
    let mut rows: Vec<String> = body["traces"]
        .as_array()
        .map(|ts| {
            ts.iter()
                .map(|trace| {
                    let set = &trace["spanSets"][0];
                    let attrs = if set["attributes"].is_null() {
                        &set["spans"][0]["attributes"]
                    } else {
                        &set["attributes"]
                    };
                    let kept: Vec<&serde_json::Value> = attrs
                        .as_array()
                        .map(|a| a.iter().filter(|x| x["key"] != skip).collect())
                        .unwrap_or_default();
                    format!(
                        "{} {}",
                        trace["rootTraceName"].as_str().unwrap_or("?"),
                        serde_json::json!(kept)
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    rows.sort();
    rows
}

/// Issue #493: a `by()` key, a projection and an aggregate over a key that
/// holds a scalar and arrays in one part answer, and array membership
/// reaches the search, metrics and tag-value routes.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_holding_a_scalar_and_arrays_answers_on_every_route() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_275;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_t493")).await;
    let _server = spawn_ready(port, &db);
    let start_ns = (now_ns() / 1_000_000_000 - 60) * 1_000_000_000;
    push_array_fixture(port, start_ns);
    let (start_s, end_s) = (start_ns / 1_000_000_000, start_ns / 1_000_000_000 + 120);
    let search = |query: &str| {
        get_any(
            port,
            &format!(
                "/api/traces/v1/search?q={}&start={start_s}&end={end_s}&limit=20",
                enc(query)
            ),
        )
    };
    let int = |number: &str| serde_json::json!({"intValue": number});
    let arr = |vs: Vec<serde_json::Value>| serde_json::json!({"arrayValue": {"values": vs}});
    let row = |name: &str, key: &str, v: serde_json::Value| {
        format!("{name} {}", serde_json::json!([{"key": key, "value": v}]))
    };
    let mut wrong = Vec::new();
    let mut check = |what: &str, got: (u16, Vec<String>), want: Vec<String>| {
        if got != (200, want.clone()) {
            wrong.push(format!(
                "{what}\n   expected 200 {want:?}\n   answered {got:?}"
            ));
        }
    };

    let (st, body) = search(r#"{ resource.service.name = "svc493" } | by(span.num)"#);
    check(
        "by(span.num)",
        (st, search_rows(&body, "service.name")),
        vec![
            row("h1", "by(span.num)", int("500")),
            row("h2", "by(span.num)", arr(vec![int("500")])),
            row(
                "h3",
                "by(span.num)",
                serde_json::json!({"stringValue": "500"}),
            ),
            row("h4", "by(span.num)", arr(vec![int("1"), int("2")])),
            row("h5", "by(span.num)", serde_json::json!({"arrayValue": {}})),
        ],
    );
    let (st, body) = search(r#"{ resource.service.name = "svc493" } | select(span.num)"#);
    check(
        "select(span.num)",
        (st, search_rows(&body, "service.name")),
        vec![
            row("h1", "num", int("500")),
            row("h2", "num", arr(vec![int("500")])),
            row("h3", "num", serde_json::json!({"stringValue": "500"})),
            row("h4", "num", arr(vec![int("1"), int("2")])),
            row("h5", "num", serde_json::json!({"arrayValue": {}})),
        ],
    );
    let (st, body) =
        search(r#"{ resource.service.name = "svc493" && name != "h3" } | max(span.num) > 400"#);
    check(
        "max(span.num) > 400",
        (st, search_rows(&body, "service.name")),
        vec![format!(
            "h1 {}",
            serde_json::json!([{"key": "max(span.num)", "value": int("500")}])
        )],
    );
    let (st, body) = search("{ span.num = 2 }");
    check(
        "{ span.num = 2 }",
        (st, search_rows(&body, "service.name")),
        vec![row("h4", "num", arr(vec![int("1"), int("2")]))],
    );
    let (st, body) = get_any(
        port,
        &format!(
            "/api/traces/v1/metrics/query_range?q={}&start={start_s}&end={end_s}&step=120s",
            enc("{ span.num = 500 } | count_over_time()")
        ),
    );
    let total: f64 = body["series"]
        .as_array()
        .map(|ss| {
            ss.iter()
                .flat_map(|x| x["samples"].as_array().cloned().unwrap_or_default())
                .map(|p| p["value"].as_f64().unwrap_or(0.0))
                .sum()
        })
        .unwrap_or(-1.0);
    check(
        "count_over_time of { span.num = 500 }",
        (st, vec![total.to_string()]),
        vec!["2".to_string()],
    );
    let (st, body) = get_any(
        port,
        &format!(
            "/api/v2/search/tag/span.num/values?q={}&start={start_s}&end={end_s}",
            enc("{ span.num = 2 }")
        ),
    );
    let values: Vec<String> = body["tagValues"]
        .as_array()
        .map(|vs| {
            vs.iter()
                .map(|v| format!("{} {}", v["type"], v["value"]))
                .collect()
        })
        .unwrap_or_default();
    check(
        "tag values of span.num narrowed by { span.num = 2 }",
        (st, values),
        vec![r#""int" "1""#.to_string(), r#""int" "2""#.to_string()],
    );
    assert!(
        wrong.is_empty(),
        "{} answers differ:\n\n{}",
        wrong.len(),
        wrong.join("\n\n")
    );
}

/// Six one-span traces, one resource each, `resource.service.name` stored
/// as s1 the string "a", s2 `["a","b"]`, s3 the integer 5, s4 nothing, s5
/// the boolean `true`, s6 the empty string; each resource carries
/// `env = "r2"` and each span `k`: s1 1, s2 `[1, 2]`, the rest none. s2
/// alone has `status = error` and a resource `tier = "t2"`.
fn push_service_fixture(port: u16, start_ns: i64) {
    let any = |value: Value| AnyValue { value: Some(value) };
    let array = |values: Vec<AnyValue>| Value::ArrayValue(ArrayValue { values });
    let services: [(&str, Option<Value>, Option<Value>); 6] = [
        (
            "s1",
            Some(Value::StringValue("a".to_string())),
            Some(Value::IntValue(1)),
        ),
        (
            "s2",
            Some(array(vec![
                any(Value::StringValue("a".to_string())),
                any(Value::StringValue("b".to_string())),
            ])),
            Some(array(vec![
                any(Value::IntValue(1)),
                any(Value::IntValue(2)),
            ])),
        ),
        ("s3", Some(Value::IntValue(5)), None),
        ("s4", None, None),
        ("s5", Some(Value::BoolValue(true)), None),
        ("s6", Some(Value::StringValue(String::new())), None),
    ];
    let blocks = services
        .into_iter()
        .enumerate()
        .map(|(i, (name, service, span_k))| {
            let number = u8::try_from(i + 0x11).expect("six spans");
            let mut resource = vec![kv_str("env", "r2")];
            if name == "s2" {
                resource.push(kv_str("tier", "t2"));
            }
            if let Some(service_name) = service {
                resource.push(kv_val("service.name", service_name));
            }
            ResourceSpans {
                resource: Some(Resource {
                    attributes: resource,
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: [0x49, 0x31, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, number]
                            .to_vec(),
                        span_id: sid(number).to_vec(),
                        name: name.to_string(),
                        kind: SpanKind::Server as i32,
                        start_time_unix_nano: u64::try_from(start_ns + i64::from(number))
                            .expect("post-epoch"),
                        end_time_unix_nano: u64::try_from(start_ns + i64::from(number) + 1_000_000)
                            .expect("post-epoch"),
                        attributes: span_k.map(|v| vec![kv_val("k", v)]).unwrap_or_default(),
                        // s2 is an error span, so the error-span table's
                        // read is exercised too.
                        status: (name == "s2").then(|| Status {
                            code: 2,
                            message: String::new(),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }
        })
        .collect();
    push(port, blocks, "issue #493 service fixture");
}

/// The root names a search returns, sorted.
fn root_names(body: &serde_json::Value) -> Vec<String> {
    let mut names: Vec<String> = body["traces"]
        .as_array()
        .map(|ts| {
            ts.iter()
                .map(|t| t["rootTraceName"].as_str().unwrap_or("?").to_string())
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

/// Issue #493: `resource.service.name` stored as anything but a string is
/// read from the resource row — in a condition, a `by()` key, `select()`,
/// a metrics key and a narrowed value list — and a string still from the
/// span row.
#[tokio::test(flavor = "multi_thread")]
async fn a_service_name_of_any_type_answers_on_every_route() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_276;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_v2_it_t493_svc")).await;
    let _server = spawn_ready(port, &db);
    let start_ns = (now_ns() / 1_000_000_000 - 60) * 1_000_000_000;
    push_service_fixture(port, start_ns);
    let (start_s, end_s) = (start_ns / 1_000_000_000, start_ns / 1_000_000_000 + 120);
    let search = |query: &str| {
        get_any(
            port,
            &format!(
                "/api/traces/v1/search?q={}&start={start_s}&end={end_s}&limit=20",
                enc(query)
            ),
        )
    };
    let strs = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    let mut wrong = Vec::new();
    let mut check = |what: &str, got: (u16, Vec<String>), want: Vec<String>| {
        if got != (200, want.clone()) {
            wrong.push(format!(
                "{what}\n   expected 200 {want:?}\n   answered {got:?}"
            ));
        }
    };
    for (query, want) in [
        (r#"{ resource.service.name = "a" }"#, strs(&["s1", "s2"])),
        // `!=` holds on a value of the literal's type that differs: s6's
        // "" and s2's "b" (issue #493).
        (r#"{ resource.service.name != "a" }"#, strs(&["s2", "s6"])),
        (r#"{ resource.service.name !~ "a" }"#, strs(&["s2", "s6"])),
        (r#"{ resource.service.name > "a" }"#, strs(&["s2"])),
        ("{ resource.service.name > 4 }", strs(&["s3"])),
        (r#"{ resource.service.name =~ "b" }"#, strs(&["s2"])),
        ("{ resource.service.name = 5 }", strs(&["s3"])),
        // A string, an array of strings, a boolean or a missing value
        // matches no number, `!=` included (issues #476, #493).
        ("{ resource.service.name != 5 }", strs(&[])),
        ("{ resource.service.name != 4 }", strs(&["s3"])),
        ("{ resource.service.name }", strs(&["s5"])),
        (
            "{ resource.service.name != nil }",
            strs(&["s1", "s2", "s3", "s5", "s6"]),
        ),
        (r#"{ .service.name = "b" }"#, strs(&["s2"])),
        // The error-span table holds `service`, `service_type` and
        // `resource_id`, which both halves read.
        (
            r#"{ status = error && resource.service.name = "b" }"#,
            strs(&["s2"]),
        ),
    ] {
        let (st, body) = search(query);
        check(query, (st, root_names(&body)), want);
    }
    let int = |number: &str| serde_json::json!({"intValue": number});
    let text = |text_value: &str| serde_json::json!({"stringValue": text_value});
    let arr =
        serde_json::json!({"arrayValue": {"values": [{"stringValue": "a"}, {"stringValue": "b"}]}});
    let row = |name: &str, key: &str, v: serde_json::Value| {
        format!("{name} {}", serde_json::json!([{"key": key, "value": v}]))
    };
    let (st, body) = search(r#"{ resource.env = "r2" } | by(resource.service.name)"#);
    let by_service = "by(resource.service.name)";
    check(
        "by(resource.service.name)",
        (st, search_rows(&body, "env")),
        vec![
            row("s1", by_service, text("a")),
            row("s2", by_service, arr.clone()),
            row("s3", by_service, int("5")),
            row("s4", by_service, text("nil")),
            row("s5", by_service, serde_json::json!({"boolValue": true})),
            row("s6", by_service, text("")),
        ],
    );
    let (st, body) = search(r#"{ resource.env = "r2" } | select(resource.service.name)"#);
    let selected = search_rows(&body, "env");
    check(
        "select(resource.service.name)",
        (st, selected),
        vec![
            row("s1", "service.name", text("a")),
            row("s2", "service.name", arr),
            row("s3", "service.name", int("5")),
            "s4 []".to_string(),
            row("s5", "service.name", serde_json::json!({"boolValue": true})),
            row("s6", "service.name", text("")),
        ],
    );
    let values = |path: &str, query: &str| {
        let (st, body) = get_any(
            port,
            &format!("{path}?q={}&start={start_s}&end={end_s}", enc(query)),
        );
        let mut vs: Vec<String> = body["tagValues"]
            .as_array()
            .map(|vs| {
                vs.iter()
                    .map(|value| {
                        format!(
                            "{} {}",
                            value["type"].as_str().unwrap_or(""),
                            value["value"].as_str().unwrap_or("")
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        vs.sort();
        (st, vs)
    };
    check(
        "values of resource.service.name narrowed by env",
        values(
            "/api/v2/search/tag/resource.service.name/values",
            r#"{ resource.env = "r2" }"#,
        ),
        strs(&["bool true", "int 5", "string ", "string a", "string b"]),
    );
    check(
        "values of span.k narrowed by service.name = \"b\"",
        values(
            "/api/v2/search/tag/span.k/values",
            r#"{ resource.service.name = "b" }"#,
        ),
        strs(&["int 1", "int 2"]),
    );
    check(
        "values of resource.tier narrowed by service.name = \"b\"",
        values(
            "/api/v2/search/tag/resource.tier/values",
            r#"{ resource.service.name = "b" }"#,
        ),
        strs(&["string t2"]),
    );
    let (st, body) = get_any(
        port,
        &format!(
            "/api/traces/v1/metrics/query_range?q={}&start={start_s}&end={end_s}&step=120s",
            enc(r#"{ resource.env = "r2" } | count_over_time() by(resource.service.name)"#)
        ),
    );
    let mut series: Vec<String> = body["series"]
        .as_array()
        .map(|ss| {
            ss.iter()
                .map(|series| {
                    let total: f64 = series["samples"]
                        .as_array()
                        .map(|ps| ps.iter().map(|p| p["value"].as_f64().unwrap_or(0.0)).sum())
                        .unwrap_or(0.0);
                    format!("{} {total}", series["labels"][0]["value"])
                })
                .collect()
        })
        .unwrap_or_default();
    series.sort();
    check(
        "count_over_time() by(resource.service.name)",
        (st, series),
        strs(&[
            r#"{"boolValue":true} 1"#,
            r#"{"intValue":"5"} 1"#,
            r#"{"stringValue":""} 1"#,
            r#"{"stringValue":"a"} 1"#,
            r#"{"stringValue":"nil"} 1"#,
            r#"{"stringValue":"nil"} 1"#,
        ]),
    );
    assert!(
        wrong.is_empty(),
        "{} answers differ:\n\n{}",
        wrong.len(),
        wrong.join("\n\n")
    );
}

/// The empty tenant (issue #738): every fixture here is pushed with no
/// `X-Scope-OrgID`.
#[allow(dead_code)]
fn empty_tenant() -> pulsus_model::Tenant {
    pulsus_model::Tenant::from_header(None, false).expect("the empty tenant")
}

/// [`empty_tenant`]'s term, for a statement built outside an engine.
#[allow(dead_code)]
fn empty_term() -> &'static pulsus_read::traces::tenant_scope::TenantTerm {
    static TERM: std::sync::LazyLock<pulsus_read::traces::tenant_scope::TenantTerm> =
        std::sync::LazyLock::new(|| {
            pulsus_read::traces::tenant_scope::TenantTerm::of(&empty_tenant())
        });
    &TERM
}

// ---------------------------------------------------------------------
// Issue #871: where errors start and where they are passed on
// ---------------------------------------------------------------------

/// One span of an error-origins trace: service, operation, kind, id, parent
/// id, start after the anchor in milliseconds, and whether it is an error.
type ErrorSpan = (
    &'static str,
    &'static str,
    SpanKind,
    u8,
    Option<u8>,
    i64,
    bool,
);

/// The spans of trace `number`, each under its own service.
fn error_trace(number: u8, anchor: i64, spans: &[ErrorSpan]) -> Vec<(&'static str, Vec<Span>)> {
    // The same span ids in every trace: a parent is found in its own trace.
    let id_of = |id: u8| g_span_id(1, id, 0);
    spans
        .iter()
        .map(|&(service, operation, kind, id, parent, start_ms, error)| {
            let mut stored = g_span(
                g_trace(1, 0, number),
                id_of(id),
                parent.map(id_of),
                kind,
                anchor + start_ms * MILLI,
                MILLI,
                error,
                vec![],
            );
            stored.name = operation.to_string();
            (service, vec![stored])
        })
        .collect()
}

/// The body of an error-origins request, which must be a `200`.
fn error_origins_body(port: u16, query: &str, ctx: &str) -> String {
    let answer = get(port, &format!("/api/traces/v1/error_origins?{query}"), ctx);
    String::from_utf8(answer.body).unwrap_or_else(|e| panic!("{ctx}: {e}"))
}

/// The worked example of docs/api.md §4.6: a failure passed up through three
/// services, one that is caught, one that is retried, and one whose child
/// starts after the window's end.
fn worked_example(port: u16, anchor: i64, ctx: &str) {
    use SpanKind::{Client, Server};
    const SECOND: i64 = 1_000;
    let traces: [&[ErrorSpan]; 4] = [
        &[
            (
                "frontend",
                "GET /checkout",
                Server,
                1,
                None,
                10 * SECOND,
                true,
            ),
            (
                "checkout",
                "place order",
                Server,
                2,
                Some(1),
                10 * SECOND + 5,
                true,
            ),
            (
                "checkout",
                "POST /charge",
                Client,
                3,
                Some(2),
                10 * SECOND + 10,
                true,
            ),
            (
                "payments",
                "charge",
                Server,
                4,
                Some(3),
                10 * SECOND + 15,
                true,
            ),
        ],
        &[
            (
                "checkout",
                "place order",
                Server,
                2,
                None,
                360 * SECOND,
                false,
            ),
            (
                "payments",
                "charge",
                Server,
                4,
                Some(2),
                360 * SECOND + 5,
                true,
            ),
        ],
        &[
            (
                "checkout",
                "place order",
                Server,
                2,
                None,
                420 * SECOND,
                false,
            ),
            (
                "checkout",
                "POST /charge",
                Client,
                3,
                Some(2),
                420 * SECOND + 5,
                true,
            ),
            (
                "payments",
                "charge",
                Server,
                4,
                Some(3),
                420 * SECOND + 10,
                true,
            ),
            (
                "checkout",
                "POST /charge",
                Client,
                5,
                Some(2),
                421 * SECOND,
                false,
            ),
            (
                "payments",
                "charge",
                Server,
                6,
                Some(5),
                421 * SECOND + 5,
                false,
            ),
        ],
        &[
            (
                "checkout",
                "place order",
                Server,
                2,
                None,
                1_015 * SECOND,
                true,
            ),
            (
                "payments",
                "charge",
                Server,
                4,
                Some(2),
                1_024 * SECOND,
                true,
            ),
        ],
    ];
    for (number, spans) in (0u8..).zip(traces) {
        ingest_resources(port, error_trace(number, anchor, spans), ctx);
    }
}

/// EO1 (issue #871): the worked example, whole, by operation, by kind and by
/// step; pushed twice, the same; and one statement for each request, over
/// the error-span table alone.
#[tokio::test(flavor = "multi_thread")]
async fn errors_are_counted_where_they_start_and_where_they_are_passed_on() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_033;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g871_e1")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let anchor = fixture_anchor();
    let window = format!("start={anchor}&end={}", anchor + 17 * MINUTE);
    let at = |minutes: i64| (anchor + minutes * MINUTE) / MILLI;
    let by_step = format!(
        concat!(
            r#"{{"groups":[{{"service":"payments","steps":[{{"origin":1,"propagated":0,"startMs":{zero}}},"#,
            r#"{{"origin":2,"propagated":0,"startMs":{five}}}]}},"#,
            r#"{{"service":"checkout","steps":[{{"origin":0,"propagated":2,"startMs":{zero}}},"#,
            r#"{{"origin":0,"propagated":1,"startMs":{five}}},{{"origin":0,"propagated":1,"startMs":{fifteen}}}]}},"#,
            r#"{{"service":"frontend","steps":[{{"origin":0,"propagated":1,"startMs":{zero}}}]}}],"truncated":false}}"#
        ),
        zero = at(0),
        five = at(5),
        fifteen = at(15),
    );
    let whole = concat!(
        r#"{"groups":[{"service":"payments","origin":3,"propagated":0},"#,
        r#"{"service":"checkout","origin":0,"propagated":4},"#,
        r#"{"service":"frontend","origin":0,"propagated":1}],"truncated":false}"#
    );
    let by_operation = concat!(
        r#"{"groups":[{"service":"payments","operation":"charge","origin":3,"propagated":0},"#,
        r#"{"service":"checkout","operation":"POST /charge","origin":0,"propagated":2},"#,
        r#"{"service":"checkout","operation":"place order","origin":0,"propagated":2},"#,
        r#"{"service":"frontend","operation":"GET /checkout","origin":0,"propagated":1}],"truncated":false}"#
    );
    let by_kind = concat!(
        r#"{"groups":[{"kind":"server","service":"payments","origin":3,"propagated":0},"#,
        r#"{"kind":"client","service":"checkout","origin":0,"propagated":2},"#,
        r#"{"kind":"server","service":"checkout","origin":0,"propagated":2},"#,
        r#"{"kind":"server","service":"frontend","origin":0,"propagated":1}],"truncated":false}"#
    );
    // The second push of the same spans is stored again, in parts of its own.
    ch_exec(&client, "SYSTEM STOP MERGES error_spans").await;
    for ctx in ["EO1", "EO1 pushed twice"] {
        worked_example(port, anchor, ctx);
        if ctx == "EO1 pushed twice" {
            ch_exec(&client, "INSERT INTO error_spans SELECT * FROM error_spans").await;
        }
        for (query, want) in [
            ("", whole),
            ("&by=service", whole),
            ("&by=service,operation", by_operation),
            ("&by=kind,service", by_kind),
            ("&step=5m", by_step.as_str()),
        ] {
            assert_eq!(
                error_origins_body(port, &format!("{window}{query}"), ctx),
                want,
                "{ctx} {query}"
            );
        }
    }
    // The searches docs/api.md §4.6 gives for the spans themselves, over a
    // window that holds every child.
    for (query, want) in [
        (
            "{ status = error } !< { status = error } | select(name)",
            vec!["charge"; 4],
        ),
        (
            "{ status = error } < { status = error } | select(name)",
            vec![
                "GET /checkout",
                "POST /charge",
                "POST /charge",
                "place order",
                "place order",
            ],
        ),
    ] {
        let found = search_q(port, query, anchor, anchor + 22 * MINUTE, "", "EO1").json("EO1");
        let traces = found["traces"].as_array().expect("EO1: traces");
        let spans = |trace: &serde_json::Value| -> Vec<String> {
            let spans = trace["spanSets"][0]["spans"]
                .as_array()
                .expect("EO1: spans");
            let name = |span: &serde_json::Value| span["name"].as_str().map(str::to_string);
            spans.iter().filter_map(name).collect()
        };
        let mut names: Vec<String> = traces.iter().flat_map(spans).collect();
        names.sort();
        assert_eq!(names, want, "EO1 {query}: {found}");
    }
    let answer = get(
        port,
        &format!("/api/traces/v1/error_origins?{window}&step=5m"),
        "EO1",
    );
    let id = answer.headers["x-pulsus-query-id"].clone();
    let sent = statements_of(&client, &id).await;
    assert_eq!(sent.len(), 1, "EO1: one statement: {sent:?}");
    let tables = sent[0].rsplit(" :: ").next().unwrap_or_default();
    assert_eq!(tables, format!("{}.error_spans", &*db), "EO1: one table");
}

/// EO2 (issue #871): the shapes that are not a plain chain, each a trace of
/// its own under its own service.
#[tokio::test(flavor = "multi_thread")]
async fn the_shapes_that_are_not_a_chain_have_their_stated_counts() {
    use SpanKind::{Client, Consumer, Internal, Producer, Server};
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_034;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g871_e2")).await;
    let _server = spawn_ready(port, &db);
    let anchor = fixture_anchor();
    // What each trace shows, its spans, and its service's two counts.
    let cases: [(&[ErrorSpan], &str, u64, u64); 13] = [
        // The span between two errors is not one.
        (
            &[
                ("a", "o", Server, 1, None, 0, true),
                ("a", "o", Internal, 2, Some(1), 1, false),
                ("a", "o", Client, 3, Some(2), 2, true),
            ],
            "a",
            2,
            0,
        ),
        // The parent was never stored.
        (&[("b", "o", Server, 2, Some(9), 0, true)], "b", 1, 0),
        // Its own parent.
        (&[("c", "o", Server, 1, Some(1), 0, true)], "c", 1, 0),
        // Two spans that name each other.
        (
            &[
                ("d", "o", Internal, 1, Some(2), 0, true),
                ("d", "o", Internal, 2, Some(1), 1, true),
            ],
            "d",
            0,
            2,
        ),
        // Three failed attempts and the call that gave up.
        (
            &[
                ("e", "o", Server, 1, None, 0, true),
                ("e", "o", Client, 2, Some(1), 1, true),
                ("e", "o", Client, 3, Some(1), 2, true),
                ("e", "o", Client, 4, Some(1), 3, true),
            ],
            "e",
            3,
            1,
        ),
        // A message sent well and handled badly.
        (
            &[
                ("f", "o", Producer, 1, None, 0, false),
                ("f", "o", Consumer, 2, Some(1), 60_000, true),
            ],
            "f",
            1,
            0,
        ),
        // A message whose sender and handler both failed.
        (
            &[
                ("g", "o", Producer, 1, None, 0, true),
                ("g", "o", Consumer, 2, Some(1), 1, true),
            ],
            "g",
            1,
            1,
        ),
        // The child's clock is behind its parent's.
        (
            &[
                ("h", "o", Client, 1, None, 1_000, true),
                ("h", "o", Server, 2, Some(1), 990, true),
            ],
            "h",
            1,
            1,
        ),
        // The two halves of a call under one span id.
        (
            &[
                ("i", "o", Client, 1, None, 0, true),
                ("i", "o", Server, 1, None, 1, true),
            ],
            "i",
            1,
            1,
        ),
        // A child that starts just inside, and one just past, what is read
        // after the window's end.
        (
            &[
                ("j", "o", Server, 1, None, 599_000, true),
                ("j", "o", Server, 2, Some(1), 899_999, true),
                ("j", "o", Server, 3, None, 599_500, true),
                ("j", "o", Server, 4, Some(3), 900_000, true),
            ],
            "j",
            1,
            1,
        ),
        // The parent in one five minutes and the child in the next.
        (
            &[
                ("k", "o", Server, 1, None, 299_000, true),
                ("k", "o", Server, 2, Some(1), 301_000, true),
            ],
            "k",
            1,
            1,
        ),
        // The child's clock is behind, and it starts in the five minutes
        // before its parent's.
        (
            &[
                ("l", "o", Client, 1, None, 300_010, true),
                ("l", "o", Server, 2, Some(1), 299_990, true),
            ],
            "l",
            1,
            1,
        ),
        // The caller gave up on a call that its server finished well.
        (
            &[
                ("m", "o", Client, 1, None, 0, true),
                ("m", "o", Server, 2, Some(1), 1, false),
            ],
            "m",
            1,
            0,
        ),
    ];
    for (number, (spans, ..)) in (0u8..).zip(&cases) {
        ingest_resources(port, error_trace(number, anchor, spans), "EO2");
    }
    let window = format!("start={anchor}&end={}", anchor + 10 * MINUTE);
    let json: serde_json::Value =
        serde_json::from_str(&error_origins_body(port, &window, "EO2")).expect("EO2: JSON");
    let mut got: Vec<(String, u64, u64)> = json["groups"]
        .as_array()
        .expect("EO2: groups")
        .iter()
        .map(|group| {
            let count = |field: &str| group[field].as_u64().expect("a count");
            let service = group["service"].as_str().expect("a service").to_string();
            (service, count("origin"), count("propagated"))
        })
        .collect();
    got.sort();
    let want: Vec<(String, u64, u64)> = cases
        .iter()
        .map(|(_, service, origin, propagated)| (service.to_string(), *origin, *propagated))
        .collect();
    assert_eq!(got, want, "EO2");
    // Asked for in two halves, the same spans count the same but for `l`.
    let half = anchor + 5 * MINUTE;
    let total = |window: String| -> (u64, u64) {
        let json: serde_json::Value =
            serde_json::from_str(&error_origins_body(port, &window, "EO2")).expect("EO2: JSON");
        let sum = |field: &str| {
            let groups = json["groups"].as_array().expect("EO2: groups");
            groups
                .iter()
                .map(|group| group[field].as_u64().expect("a count"))
                .sum()
        };
        (sum("origin"), sum("propagated"))
    };
    let first = total(format!("start={anchor}&end={half}"));
    let second = total(format!("start={half}&end={}", anchor + 10 * MINUTE));
    assert_eq!(
        (first.0 + second.0, first.1 + second.1),
        (16, 8),
        "EO2: two halves: the parent of `l` is an origin in the second"
    );
    // A parent that arrives before its child is an origin until it comes.
    let (parent, child) = (
        ("x", "o", Client, 1, None, 0, true),
        ("y", "o", Server, 2, Some(1), 1, true),
    );
    let by_service = format!("{window}&by=service");
    for (span, wanted) in [
        (parent, r#"{"service":"x","origin":1,"propagated":0}"#),
        (child, r#"{"service":"x","origin":0,"propagated":1}"#),
    ] {
        ingest_resources(port, error_trace(99, anchor, &[span]), "EO2 late");
        let body = error_origins_body(port, &by_service, "EO2 late");
        assert!(body.contains(wanted), "EO2 late: {body}");
    }
}

/// EO3 (issue #871): the caps and the two ceilings.
#[tokio::test(flavor = "multi_thread")]
async fn the_error_origins_answer_is_capped_and_its_read_is_bounded() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_035;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_v2_it_g871_e3")).await;
    let _server = spawn_ready(port, &db);
    let client = ch_data(&db).await;
    let day = floor_to(now_ns(), NS_PER_DAY) - NS_PER_DAY;
    // Service `n` of 70 has one error a minute for the day's first `720 + n`
    // minutes, under 1,001 operations in all.
    ch_exec(
        &client,
        &format!(
            "INSERT INTO error_spans (org_id, trace_id, span_id, parent_span_id, start_ns, duration_ns, \
             end_ns, service, service_type, name, kind, status_code) \
             SELECT '', reinterpretAsFixedString(toUInt128(number + 1)), \
             reinterpretAsFixedString(toUInt64(number + 1)), toFixedString('', 8), \
             {day} + (intDiv(number, 70) AS minute) * 60000000000 AS at, 1, toUInt64(at + 1), \
             concat('svc-', leftPad(toString(number % 70 AS n), 2, '0')), 'string', \
             concat('op-', leftPad(toString(number % 1001), 4, '0')), 2, 2 \
             FROM numbers(100800) WHERE minute < 720 + n"
        ),
    )
    .await;
    let services = |json: &serde_json::Value| -> Vec<String> {
        let groups = json["groups"].as_array().expect("EO3: groups");
        let name =
            |group: &serde_json::Value| group["service"].as_str().unwrap_or_default().to_string();
        groups.iter().map(name).collect()
    };
    let end = day + NS_PER_DAY;
    for (query, first, last, count, truncated) in [
        // 1,440 steps: 69 groups of the 70.
        ("&step=1m", "svc-69", "svc-01", 69, true),
        // 288 steps: 347 groups would fit.
        ("&step=5m", "svc-69", "svc-00", 70, false),
        ("&by=operation", "", "", 1_000, true),
    ] {
        let ctx = format!("EO3 {query}");
        let body = error_origins_body(port, &format!("start={day}&end={end}{query}"), &ctx);
        let json: serde_json::Value = serde_json::from_str(&body).expect("EO3: JSON");
        let listed = services(&json);
        assert_eq!(
            (
                listed[0].as_str(),
                listed[listed.len() - 1].as_str(),
                listed.len()
            ),
            (first, last, count),
            "{ctx}"
        );
        assert_eq!(json["truncated"], truncated, "{ctx}");
    }
    let tight_port = 31_036;
    for (variable, value, named) in [
        (
            "PULSUS_TRACEQL_SCAN_BUDGET_ROWS",
            "10000",
            "trace scan budget of 10000 rows exceeded",
        ),
        (
            "PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES",
            "1048576",
            "reader.traceql_read_max_memory_bytes",
        ),
    ] {
        let _tight = spawn_ready_with_env(tight_port, &db, &[(variable, value)]);
        let path = format!("/api/traces/v1/error_origins?start={day}&end={end}");
        let answer = request(tight_port, "GET", &path, None, &[]).expect("EO3: reachable");
        let body = String::from_utf8_lossy(&answer.body);
        assert_eq!(answer.status, 422, "EO3 {variable}: {body}");
        assert!(body.contains(named), "EO3 {variable}: {body}");
    }
}
