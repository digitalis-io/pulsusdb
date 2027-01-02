//! Issue #36: the live exhaustive API conformance matrix. Expands
//! `support::manifest::route_manifest()` (every `Mounted` `RouteSpec`) ×
//! case-classes into HTTP requests against five real `pulsusdb` spawns —
//! one per mode/auth/compat permutation the plan pins (v2 finding 3) —
//! over loopback (bare `TcpStream` HTTP/1.1, the same idiom
//! `live_server.rs`/`prom_api_live.rs`/`logs_api_live.rs` already use — no
//! new HTTP-client dependency).
//!
//! **No seeded data.** Every assertion here is status/envelope/headers-only
//! (architect plan: "no PromQL/LogQL correctness assertions — conformance
//! asserts status/envelope/headers only"), and every read handler this
//! matrix drives returns a well-formed `200` with an empty result set
//! against a freshly built (`live_db`), empty database — `/ready`
//! reaching `200` already implies the pool (and, in reader-enabled modes,
//! the label cache **and** the writer/metric-writer slots — `serve.rs`
//! constructs the writer(s) *before* publishing the pool slot) are live,
//! so no cache-warm poll or ClickHouse seed is needed anywhere below.
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`, same podman/docker harness as
//! the other live suites:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test api_conformance
//! podman rm -f pulsus-ch-test
//! ```
//!
//! Runtime budget: 6 process spawns (each dominated by ClickHouse schema
//! reconcile, a handful of seconds) plus a few hundred cheap loopback
//! requests (the sixth spawn also seeds two tiny rows directly) — comfortably
//! inside the single-digit-minute budget the architect plan documents.
//! Fixed loopback ports are declared inline per test (`let port = 31_1NN;`).
//! That no two live tests anywhere declare the same one is not a
//! convention re-derived by hand any more — `live_port_uniqueness.rs`
//! (hermetic) enumerates every declaration under `crates/*/tests` and
//! fails if two collide.
//!
//! **`query_too_broad` (422) live coverage** (code-review round-1 finding):
//! `ScanBudgetBytes` (`reader.logql_scan_budget_bytes`, configurable via
//! `PULSUS_LOGQL_SCAN_BUDGET_BYTES`, default 50 GiB) is the LogQL trigger
//! reachable by configuration; no LogQL query is refused for its stream
//! count (issue #1025). The sixth spawn below sets that budget to `1` byte
//! and seeds two minimal rows — any read exceeds 1 byte, tripping
//! ClickHouse's `code 307 TOO_MANY_BYTES` ->
//! `ReadError::QueryTooBroad(ScanBudgetBytes)` -> the documented `422`
//! taxonomy row (this matrix asserts status/envelope only, never internal
//! correctness).

#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/manifest.rs"]
mod manifest;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use prost::Message;
use pulsus_clickhouse::{ChClient, ChConnConfig, ChProto, Idempotency, QuerySettings};

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::profiles::v1development::{
    ExportProfilesServiceRequest, ExportProfilesServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

use manifest::{
    CaseClass, ExpectedError, Gate, Method, NosniffRule, PlainTextWriter, RouteSpec, RouteStatus,
    Surface, route_manifest,
};

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job, so a lost `env:` block reddens the
/// build instead of reporting green (issue #320).
/// The 25 names the `intrinsic` scope serves against ANY database,
/// empty or not (issue #475): the static vocabulary is unconditional by
/// design, so an empty store still returns it.
///
/// A LITERAL typed into this suite, deliberately a second independent
/// copy of the one in `traces_api::intrinsics`'s unit test — a wrong
/// list has to be typed wrong twice. The cost is that a legitimate
/// change to the served list edits two places.
const INTRINSIC_NAMES: [&str; 25] = [
    "duration",
    "event:name",
    "event:timeSinceStart",
    "instrumentation:name",
    "instrumentation:version",
    "kind",
    "link:spanID",
    "link:traceID",
    "name",
    "rootName",
    "rootServiceName",
    "span:duration",
    "span:id",
    "span:kind",
    "span:name",
    "span:parentID",
    "span:status",
    "span:statusMessage",
    "status",
    "statusMessage",
    "trace:duration",
    "trace:id",
    "trace:rootName",
    "trace:rootService",
    "traceDuration",
];

/// The `scopes` value both scoped tag-names routes return against an
/// empty database.
fn empty_db_scopes() -> serde_json::Value {
    serde_json::json!([{"name": "intrinsic", "tags": INTRINSIC_NAMES}])
}

fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

fn ch_host() -> String {
    std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string())
}

fn ch_http_port() -> String {
    std::env::var("PULSUS_TEST_CH_HTTP_PORT").unwrap_or_else(|_| "19123".to_string())
}

fn ch_http_port_num() -> u16 {
    ch_http_port()
        .parse()
        .expect("PULSUS_TEST_CH_HTTP_PORT is a valid u16")
}

// ---------------------------------------------------------------------
// Bare-`TcpStream` HTTP/1.1 helper (extends `logs_api_live.rs`'s own
// idiom to arbitrary methods/headers/raw bodies + gzip request/response).
// ---------------------------------------------------------------------

struct RawResponse {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl RawResponse {
    fn content_type(&self) -> Option<&str> {
        self.header("content-type")
    }

    /// `name` must be lowercase — the parser lowercases every key as it
    /// builds the map.
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    /// `ctx` is the caller's full matrix-cell identifier (round-10
    /// finding: a malformed-envelope failure must name the exact cell,
    /// not just say "invalid JSON body").
    fn json(&self, ctx: &str) -> serde_json::Value {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|e| panic!("{ctx}: invalid JSON body: {e}\nbody: {:?}", self.body))
    }

    /// Token-matches `accept` in the (comma-joined) `Vary` header — never a
    /// substring check, since `accept-encoding` (the compression layer's
    /// own `Vary` contribution) contains `accept` as a substring but is a
    /// distinct token.
    fn has_vary_accept(&self) -> bool {
        self.headers
            .get("vary")
            .map(|v| {
                v.split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("accept"))
            })
            .unwrap_or(false)
    }
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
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

/// Issues one raw HTTP/1.1 request over loopback for `req` (`manifest::Req`
/// — method/path/query/headers/content-type/body already fully built by
/// the caller/`CaseClass::build`) and returns the exact response bytes,
/// dechunked and gzip-decoded when the server negotiated it.
fn raw_request(port: u16, req: &manifest::Req) -> Option<RawResponse> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();

    let target = if req.query.is_empty() {
        req.path.clone()
    } else {
        format!("{}?{}", req.path, req.query)
    };
    let mut head = format!(
        "{} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n",
        req.method
    );
    if let Some(ct) = req.content_type {
        head.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    for (name, value) in &req.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", req.body.len()));

    stream.write_all(head.as_bytes()).ok()?;
    stream.write_all(&req.body).ok()?;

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
    // Comma-join duplicate field lines (RFC 9110 §5.3) rather than
    // last-wins: a negotiating-route response may carry two `Vary` lines
    // (the handler's `accept` plus the compression layer's
    // `accept-encoding`), and both must survive for a token-based match.
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        let Some((name, raw_value)) = line.split_once(':') else {
            continue;
        };
        let key = name.trim().to_ascii_lowercase();
        let value = raw_value.trim().to_string();
        headers
            .entry(key)
            .and_modify(|existing| {
                existing.push_str(", ");
                existing.push_str(&value);
            })
            .or_insert(value);
    }

    let dechunked = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v == "chunked")
    {
        dechunk(raw_body)
    } else {
        raw_body.to_vec()
    };

    let body = if headers.get("content-encoding").is_some_and(|v| v == "gzip") {
        let mut decoded = Vec::new();
        GzDecoder::new(&dechunked[..])
            .read_to_end(&mut decoded)
            .ok()?;
        decoded
    } else {
        dechunked
    };

    Some(RawResponse {
        status,
        headers,
        body,
    })
}

/// `ctx` is the caller's full matrix-cell identifier (round-11 finding: a
/// transport failure — connection refused, read timeout — must name the
/// exact cell, not just the path).
fn get(port: u16, path: &str, ctx: &str) -> RawResponse {
    raw_request(port, &manifest::Req::new("GET", path.to_string()))
        .unwrap_or_else(|| panic!("{ctx}: request must be reachable (transport failure)"))
}

// ---------------------------------------------------------------------
// Process lifecycle
// ---------------------------------------------------------------------

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spawn_ready(port: u16, db: &str, extra_env: &[(&str, &str)]) -> ChildGuard {
    // The binary creates no schema: without this the process logs "database
    // does not exist: build it with `schema/schema.sh`" and `/ready` never
    // reaches 200. Idempotent, so repeated spawns cost one no-op render.
    //
    // **Seven days of retention, unlike every other suite here**, because this
    // one's "empty DB must return an empty traces array" assertions rest on
    // the delete-TTL dropping its own 2023-stamped fixtures.
    // `live_db::build_schema_with_retention` says what that means.
    live_db::build_schema_blocking_with_retention(db, 7);
    let mut command = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
    command
        .env("PULSUS_HOST", "127.0.0.1")
        .env("PULSUS_PORT", port.to_string())
        .env("CLICKHOUSE_SERVER", ch_host())
        .env("CLICKHOUSE_HTTP_PORT", ch_http_port())
        .env("CLICKHOUSE_DB", db);
    for (key, value) in extra_env {
        command.env(key, value);
    }
    let child = command.spawn().expect("spawn pulsusdb");
    let guard = ChildGuard(child);

    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if get_maybe(port, "/ready").is_some_and(|r| r.status == 200) {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("/ready never reached 200 within 60s (port {port}, db {db})");
}

fn get_maybe(port: u16, path: &str) -> Option<RawResponse> {
    raw_request(port, &manifest::Req::new("GET", path.to_string()))
}

// ---------------------------------------------------------------------
// Ingest body builders (mirror `pulsus-write/src/ingest/http.rs`'s own
// test fixtures — no lib-exported "valid request" helper exists there, so
// this crate builds its own minimal ones from the public OTLP/
// `pulsus_write::WriteRequest` types).
// ---------------------------------------------------------------------

fn valid_otlp_logs_body() -> Vec<u8> {
    let record = LogRecord {
        time_unix_nano: 1_700_000_000_000_000_000,
        body: Some(AnyValue {
            value: Some(Value::StringValue("conformance".to_string())),
        }),
        ..Default::default()
    };
    let req = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![record],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    req.encode_to_vec()
}

fn valid_otlp_metrics_body() -> Vec<u8> {
    let req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: "conformance_metric".to_string(),
                    description: String::new(),
                    unit: String::new(),
                    metadata: vec![],
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![],
                            start_time_unix_nano: 0,
                            time_unix_nano: 1_700_000_000_000_000_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(number_data_point::Value::AsDouble(1.0)),
                        }],
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    req.encode_to_vec()
}

fn valid_otlp_traces_body() -> Vec<u8> {
    let span = Span {
        trace_id: vec![1; 16],
        span_id: vec![2; 8],
        name: "conformance-span".to_string(),
        start_time_unix_nano: 1_700_000_000_000_000_000,
        end_time_unix_nano: 1_700_000_001_000_000_000,
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![span],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    req.encode_to_vec()
}

/// The OTLP profiles route's valid request: the design's example, one CPU
/// profile of two samples timed now.
fn valid_otlp_profiles_request() -> ExportProfilesServiceRequest {
    use opentelemetry_proto::tonic::common::v1::KeyValue;
    use opentelemetry_proto::tonic::profiles::v1development::{
        Function, KeyValueAndUnit, Line, Link, Location, Mapping, Profile, ProfilesDictionary,
        ResourceProfiles, Sample, ScopeProfiles, Stack, ValueType,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_nanos() as u64;
    let line = |function_index| Location {
        lines: vec![Line {
            function_index,
            ..Line::default()
        }],
        ..Location::default()
    };
    let kv = |key: &str, value: &str| KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value.to_string())),
        }),
        ..KeyValue::default()
    };
    ExportProfilesServiceRequest {
        dictionary: Some(ProfilesDictionary {
            string_table: [
                "",
                "samples",
                "count",
                "cpu",
                "nanoseconds",
                "main.work",
                "runtime.mallocgc",
            ]
            .map(String::from)
            .to_vec(),
            mapping_table: vec![Mapping::default()],
            function_table: vec![
                Function::default(),
                Function {
                    name_strindex: 5,
                    ..Function::default()
                },
                Function {
                    name_strindex: 6,
                    ..Function::default()
                },
            ],
            location_table: vec![Location::default(), line(1), line(2)],
            stack_table: vec![
                Stack::default(),
                Stack {
                    location_indices: vec![1],
                },
                Stack {
                    location_indices: vec![2, 1],
                },
            ],
            link_table: vec![
                Link::default(),
                Link {
                    trace_id: vec![0xaa; 16],
                    span_id: vec![1, 2, 3, 4, 5, 6, 7, 8],
                },
            ],
            attribute_table: vec![KeyValueAndUnit::default()],
        }),
        resource_profiles: vec![ResourceProfiles {
            resource: Some(Resource {
                attributes: vec![kv("service.name", "checkout"), kv("host.name", "h1")],
                ..Resource::default()
            }),
            scope_profiles: vec![ScopeProfiles {
                profiles: vec![Profile {
                    sample_type: Some(ValueType {
                        type_strindex: 1,
                        unit_strindex: 2,
                    }),
                    period_type: Some(ValueType {
                        type_strindex: 3,
                        unit_strindex: 4,
                    }),
                    period: 10_000_000,
                    time_unix_nano: now_ns,
                    duration_nano: 10_000_000_000,
                    samples: vec![
                        Sample {
                            stack_index: 1,
                            values: vec![3],
                            ..Sample::default()
                        },
                        Sample {
                            stack_index: 2,
                            values: vec![1],
                            link_index: 1,
                            ..Sample::default()
                        },
                    ],
                    ..Profile::default()
                }],
                ..ScopeProfiles::default()
            }],
            ..ResourceProfiles::default()
        }],
    }
}

fn valid_otlp_profiles_body() -> Vec<u8> {
    valid_otlp_profiles_request().encode_to_vec()
}

// OTLP/JSON (proto3-JSON) bodies for the content-negotiation cells (issue
// #76). The SAME logical `Export*ServiceRequest` as the protobuf builders
// above, serialized through `opentelemetry-proto`'s `with-serde` impls (hex
// IDs, camelCase, string timestamps) — sent with `Content-Type:
// application/json`, they select the JSON decode fork in `ingest/http.rs`.
fn valid_otlp_logs_json_body() -> Vec<u8> {
    let record = LogRecord {
        time_unix_nano: 1_700_000_000_000_000_000,
        body: Some(AnyValue {
            value: Some(Value::StringValue("conformance".to_string())),
        }),
        ..Default::default()
    };
    let req = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![record],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    serde_json::to_vec(&req).expect("serialize OTLP/JSON logs body")
}

fn valid_otlp_metrics_json_body() -> Vec<u8> {
    let req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: "conformance_metric".to_string(),
                    description: String::new(),
                    unit: String::new(),
                    metadata: vec![],
                    data: Some(metric::Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![],
                            start_time_unix_nano: 0,
                            time_unix_nano: 1_700_000_000_000_000_000,
                            exemplars: vec![],
                            flags: 0,
                            value: Some(number_data_point::Value::AsDouble(1.0)),
                        }],
                    })),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    serde_json::to_vec(&req).expect("serialize OTLP/JSON metrics body")
}

fn valid_otlp_traces_json_body() -> Vec<u8> {
    let span = Span {
        trace_id: vec![1; 16],
        span_id: vec![2; 8],
        name: "conformance-span".to_string(),
        start_time_unix_nano: 1_700_000_000_000_000_000,
        end_time_unix_nano: 1_700_000_001_000_000_000,
        ..Default::default()
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![span],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    serde_json::to_vec(&req).expect("serialize OTLP/JSON traces body")
}

fn valid_otlp_profiles_json_body() -> Vec<u8> {
    serde_json::to_vec(&valid_otlp_profiles_request()).expect("serialize OTLP/JSON profiles body")
}

fn valid_remote_write_body() -> Vec<u8> {
    use pulsus_write::protocols::remote_write::{Label, Sample, TimeSeries, WriteRequest};
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![Label {
                name: "__name__".to_string(),
                value: "conformance_up".to_string(),
            }],
            samples: vec![Sample {
                value: 1.0,
                timestamp: 1_700_000_000_000,
            }],
            histograms: vec![],
            exemplars: vec![],
        }],
        metadata: vec![],
    };
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .expect("snappy-compress a valid WriteRequest")
}

/// A valid snappy-protobuf Loki `PushRequest` body (issue #77): one stream
/// `{service_name="checkout"}` with one entry — the agent-default wire form
/// (`Content-Type: application/x-protobuf`, implicit snappy, no
/// `Content-Encoding`).
fn valid_loki_push_body() -> Vec<u8> {
    use pulsus_write::protocols::loki_push::{EntryAdapter, PushRequest, StreamAdapter, Timestamp};
    let req = PushRequest {
        streams: vec![StreamAdapter {
            labels: r#"{service_name="checkout"}"#.to_string(),
            entries: vec![EntryAdapter {
                timestamp: Some(Timestamp {
                    seconds: 1_700_000_000,
                    nanos: 0,
                }),
                line: "conformance".to_string(),
                structured_metadata: Vec::new(),
            }],
        }],
    };
    snap::raw::Encoder::new()
        .compress_vec(&req.encode_to_vec())
        .expect("snappy-compress a valid Loki PushRequest")
}

/// A valid Zipkin v2 JSON span array (issue #75): one span with a 64-bit
/// trace id and micros timing — the wire form a Zipkin agent POSTs to
/// `/api/v2/spans`. Deliberately carries NO `localEndpoint`/`tags` (so it
/// indexes zero attributes) and uses the same 2023 era as
/// [`valid_otlp_traces_body`] — the empty-DB read assertions in the full
/// conformance matrix ingest this on the success path and must still see an
/// empty tags catalog / empty search window afterwards (the OTLP traces
/// body is attribute-less for the same reason).
fn valid_zipkin_body() -> Vec<u8> {
    br#"[{"traceId":"0000000000000001","id":"0000000000000002","name":"conformance","timestamp":1700000000000000,"duration":1000}]"#
        .to_vec()
}

/// The profile push routes' valid request (issue #817), `None` for every
/// other path: on the Connect route an `application/proto` `PushRequest`
/// carrying one series and one pprof profile timed now; on the three
/// `/ingest` paths that profile as the whole body, `format=pprof`.
fn profile_ingest_request(path: &str) -> Option<manifest::Req> {
    use pulsus_profiles_wire::google_v1::{Function, Line, Location, Profile, Sample, ValueType};
    use pulsus_profiles_wire::push_v1::{PushRequest, RawProfileSeries, RawSample};
    use pulsus_profiles_wire::types_v1::LabelPair;

    if !matches!(
        path,
        "/push.v1.PusherService/Push" | "/ingest" | "/pyroscope/ingest" | "/api/profiles/v1/ingest"
    ) {
        return None;
    }
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_nanos() as i64;
    let profile = Profile {
        sample_type: vec![ValueType { r#type: 1, unit: 2 }],
        sample: vec![Sample {
            location_id: vec![1],
            value: vec![1],
            label: Vec::new(),
        }],
        location: vec![Location {
            id: 1,
            line: vec![Line {
                function_id: 1,
                line: 1,
            }],
            ..Location::default()
        }],
        function: vec![Function {
            id: 1,
            name: 3,
            filename: 4,
            ..Function::default()
        }],
        string_table: ["", "samples", "count", "main", "main.go"]
            .map(String::from)
            .to_vec(),
        time_nanos: now_ns,
        ..Profile::default()
    }
    .encode_to_vec();
    let mut req = manifest::Req::new("POST", path);
    if path == "/push.v1.PusherService/Push" {
        req.content_type = Some("application/proto");
        req.body = PushRequest {
            series: vec![RawProfileSeries {
                labels: vec![
                    LabelPair {
                        name: "__name__".to_string(),
                        value: "process_cpu".to_string(),
                    },
                    LabelPair {
                        name: "service_name".to_string(),
                        value: "conformance".to_string(),
                    },
                ],
                samples: vec![RawSample {
                    raw_profile: profile,
                    id: String::new(),
                }],
                annotations: Vec::new(),
            }],
        }
        .encode_to_vec();
    } else {
        req.query = "name=app&format=pprof".to_string();
        req.content_type = Some("application/octet-stream");
        req.body = profile;
    }
    Some(req)
}

/// The ingest handlers' hand-rolled `google.rpc.Status { code, message }`
/// protobuf (mirrors `pulsus-write/src/ingest/http.rs`'s private `Status`
/// type — not exported, so this test binary defines its own decode-only
/// copy of the exact same wire shape).
#[derive(Clone, PartialEq, ::prost::Message)]
struct Status {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

// ---------------------------------------------------------------------
// Path resolution + generic request construction
// ---------------------------------------------------------------------

/// Resolves an axum route template's `{param}` placeholders to a concrete
/// value — content-agnostic (no seeded data assumed), just enough to make
/// the path syntactically dispatchable.
fn resolve_path(path: &str) -> String {
    // `{traceId}` must resolve to a *valid, absent* 32-hex id (issue #55
    // verification finding: the old 8-char `abcd1234` placeholder is
    // invalid under the 16-or-32-hex rule and would 400 on the mounted
    // route instead of exercising the absent-trace 404 oracle).
    path.replace("{name}", "env")
        .replace("{traceId}", manifest::ABSENT_TRACE_ID)
        .replace("{tag}", "service.name")
        .replace("{kind}", "logs")
        .replace("{source_id}", "gcp-main")
        .replace("{mapping_version}", "1")
        .replace("{import_id}", "40c89f1246805bcf90c313cc3fb2e958-1")
        .replace("{part}", "1")
}

fn undocumented_method(spec: &RouteSpec) -> &'static str {
    // No `RouteSpec` in the manifest documents `DELETE` — a safe universal
    // choice for the "one undocumented method -> 405" case-class.
    debug_assert!(!spec.methods.contains(&Method::Delete));
    "DELETE"
}

/// Issue #830: the tenant the stats routes are asked for, which no cell
/// pushes to.
const STATS_TENANT: &str = "conformance-stats";

/// Builds the "valid" request for `spec`'s success-status assertion:
/// `GET` with `base_query` as the query string, `POST` with `base_query`
/// as an `application/x-www-form-urlencoded` body — `Surface::Ingest`
/// routes are never routed through this (see `assert_ingest_family`).
fn valid_request(spec: &RouteSpec, method: Method) -> manifest::Req {
    assert_ne!(
        spec.surface,
        Surface::Ingest,
        "ingest routes build their own bodies"
    );
    let mut req = manifest::Req::new(method.as_str(), resolve_path(spec.path));
    // Issue #830: the stats answer every profile the tenant holds, and the
    // ingest cells of the same spawn push profiles as the empty tenant, so
    // the stats are asked for a tenant nothing pushes to: on it the answer
    // is exactly `{}`.
    // Issue #831: likewise `List` of the ad hoc uploads, which the
    // `Upload` cells store under the empty tenant.
    if spec.path.ends_with("/GetProfileStats")
        || spec.path == "/api/profiles/v1/stats"
        || spec
            .path
            .ends_with("/adhocprofiles.v1.AdHocProfileService/List")
    {
        req.headers
            .push(("x-scope-orgid", STATS_TENANT.to_string()));
    }
    if spec.surface == Surface::ProfilesConnect {
        // Issue #821: a Connect call's request is a JSON body.
        req.content_type = Some("application/json");
        req.body = spec.base_query.as_bytes().to_vec();
        return req;
    }
    if let Surface::DeliveryApi(_) = spec.surface {
        // Where a path is also sent to, its base request is the body.
        if spec.methods == [Method::Get] {
            req.query = spec.base_query.to_string();
        } else if method != Method::Get {
            req.content_type = Some("application/json");
            req.body = spec.base_query.as_bytes().to_vec();
        }
        // A part is its bytes, and its SHA-256 as a header.
        if spec.path.ends_with("/parts/{part}") {
            req.content_type = None;
            req.headers.push(("x-pulsus-part-sha256", "0".repeat(64)));
        }
        return req;
    }
    match method {
        Method::Get => req.query = spec.base_query.to_string(),
        Method::Post => {
            req.content_type = Some("application/x-www-form-urlencoded");
            req.body = spec.base_query.as_bytes().to_vec();
        }
        _ => panic!("unexpected documented method {method:?} on {}", spec.path),
    }
    req
}

/// The concrete JSON type each query endpoint's success `data` field
/// carries (docs/api.md §2/§3's own response shapes): `query`/`query_range`
/// wrap an object (`{"resultType","result",...}`), the discovery routes
/// return bare arrays, `/metadata` and every `/status/*` route return
/// objects. Round-7 finding (medium): `data: null` (or the wrong JSON
/// type) must fail the cell, not merely "data key present".
fn expected_data_is_array(path: &str) -> bool {
    let last = path.rsplit('/').next().unwrap_or(path);
    // `patterns` (M7-C3, issue #171): the Loki-interop
    // `{"status":"success","data":[...]}` envelope carries a bare array.
    matches!(
        last,
        "labels" | "values" | "series" | "query_exemplars" | "patterns"
    )
}

fn assert_success_envelope(spec: &RouteSpec, res: &RawResponse, ctx: &str) {
    match (spec.surface, spec.path) {
        (Surface::OpsPublic, "/metrics") => {
            // Content-type is unconditional (`ops::metrics_handler` sets it
            // regardless of what `state.metrics.render()` produces); body
            // *content* is not asserted here beyond that — writer-only mode
            // never bridges the label cache's counters in (nothing else is
            // recorded either yet), so an empty body is a genuine, correct
            // `/metrics` response in that mode, not an envelope defect.
            assert_eq!(
                res.content_type(),
                Some("text/plain; version=0.0.4"),
                "{ctx}: /metrics content-type"
            );
        }
        (Surface::OpsPublic, _) => {
            // "/ready": a 200 is a bare `StatusCode::OK.into_response()`
            // (`ops.rs`) — empty body, no Content-Type (round-7 finding:
            // explicit body/header assertion, not status-only).
            assert_eq!(res.status, 200, "{ctx}: /ready status");
            assert!(
                res.body.is_empty(),
                "{ctx}: a 200 /ready body must be empty, got {:?}",
                String::from_utf8_lossy(&res.body)
            );
            assert!(
                res.content_type().is_none(),
                "{ctx}: a 200 /ready must carry no Content-Type header, got {:?}",
                res.content_type()
            );
        }
        (Surface::OpsAuthed, "/config") => {
            assert_eq!(
                res.content_type(),
                Some("text/plain; charset=utf-8"),
                "{ctx}: /config content-type (docs/api.md correction: not YAML media type)"
            );
            assert!(
                !res.body.is_empty(),
                "{ctx}: /config body must be non-empty"
            );
        }
        (Surface::OpsAuthed, _) => {
            // "/buildinfo": every documented field must be a populated
            // (non-null, non-empty) string (round-7 finding: presence
            // alone accepted `null`).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: /buildinfo content-type"
            );
            let json = res.json(ctx);
            for field in ["version", "revision", "builtAt", "rustc"] {
                assert!(
                    json.get(field)
                        .and_then(|v| v.as_str())
                        .is_some_and(|s| !s.is_empty()),
                    "{ctx}: {field:?} must be a non-empty string, body {json}"
                );
            }
        }
        (Surface::LogsQuery, _) | (Surface::PromApi, _) => {
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: query envelope content-type"
            );
            let json = res.json(ctx);
            assert_eq!(json["status"], "success", "{ctx}: envelope status field");
            let data = json
                .get("data")
                .unwrap_or_else(|| panic!("{ctx}: envelope must carry data, body {json}"));
            // Round-7 finding (medium): `data` must be the endpoint's
            // actual documented JSON type — `null` (or a mismatched type)
            // fails the cell.
            if expected_data_is_array(spec.path) {
                assert!(
                    data.is_array(),
                    "{ctx}: data must be a JSON array, got {data}"
                );
            } else {
                assert!(
                    data.is_object(),
                    "{ctx}: data must be a JSON object, got {data}"
                );
            }
        }
        (Surface::ProfilesQuery, _) if spec.path == "/api/profiles/v1/export" => {
            // Issue #828: the export answers the gzip of the empty
            // `Profile`, which is no bytes.
            assert_eq!(
                res.content_type(),
                Some("application/octet-stream"),
                "{ctx}: export content-type"
            );
            let mut plain = Vec::new();
            GzDecoder::new(&res.body[..])
                .read_to_end(&mut plain)
                .unwrap_or_else(|e| panic!("{ctx}: the export body is not gzip: {e}"));
            assert!(plain.is_empty(), "{ctx}: export body {plain:?}");
        }
        (Surface::ProfilesQuery, _) | (Surface::ProfilesConnect, _) => {
            // Issue #821: the base window ends before the lookback floor, so
            // the method's response message is empty and nothing is read.
            // Issue #823: the merge paths answer the empty flame graph, as
            // the reference answers an empty window. Issue #827: the diff
            // paths answer the empty diff. Issue #829: the render routes answer
            // the empty flamebearer, and `label-values` reads the last hour.
            // Issue #830: the settings, stats and analysis paths answer `{}`,
            // a `Set` its setting, and the two services not served `501`.
            assert_eq!(
                res.content_type(),
                Some("application/json"),
                "{ctx}: profiles content-type"
            );
            const EMPTY_FLAME_GRAPH: &str =
                r#"{"names":["total"],"levels":[{"values":["0","0","0","0"]}]}"#;
            // Issue #831: an upload answers its id, time and flame graph;
            // the zero id is not found by `Get` or `Diff`; `List` of a tenant
            // with no upload is `{}`.
            if spec
                .path
                .ends_with("/adhocprofiles.v1.AdHocProfileService/Upload")
            {
                let mut got: serde_json::Value = serde_json::from_slice(&res.body)
                    .unwrap_or_else(|e| panic!("{ctx}: the upload answer is not JSON: {e}"));
                let id = got["id"].as_str().unwrap_or_default().to_string();
                assert_eq!(id.len(), 36, "{ctx}: the upload's id: {got}");
                assert!(
                    got["uploadedAt"]
                        .as_str()
                        .is_some_and(|t| t.parse::<i64>().is_ok()),
                    "{ctx}: uploadedAt: {got}"
                );
                let fields = got.as_object_mut().expect("an object");
                fields.remove("id");
                fields.remove("uploadedAt");
                assert_eq!(
                    got,
                    serde_json::json!({
                        "name": "c.txt",
                        "profileType": "c.txt",
                        "profileTypes": ["c.txt"],
                        "flamebearerProfile": manifest::PROFILES_ADHOC_UPLOAD_FLAMEBEARER,
                    }),
                    "{ctx}: profiles body"
                );
                return;
            }
            let zero = "00000000-0000-0000-0000-000000000000";
            let expected = if spec
                .path
                .ends_with("/adhocprofiles.v1.AdHocProfileService/Get")
            {
                format!(r#"{{"code":"not_found","message":"profile {zero} not found"}}"#)
            } else if spec
                .path
                .ends_with("/adhocprofiles.v1.AdHocProfileService/Diff")
            {
                format!(r#"{{"code":"not_found","message":"left profile {zero} not found"}}"#)
            } else if spec.path.ends_with("/SelectMergeStacktraces") {
                format!(r#"{{"flamegraph":{EMPTY_FLAME_GRAPH}}}"#)
            } else if spec.path.ends_with("/Diff") {
                r#"{"flamegraph":{"names":["total"],"levels":[{"values":["0","0","0","0","0","0","0"]}]}}"#
                    .to_string()
            } else if spec.path == "/api/profiles/v1/merge" {
                EMPTY_FLAME_GRAPH.to_string()
            } else if spec.path.ends_with("/render") {
                // Issue #829: the empty flamebearer, and the request's own
                // window's timeline at 15 s: 990 s to 3,990 s, 200 zeros.
                let zeros = vec!["0"; 200].join(",");
                format!(
                    r#"{{"version":1,"flamebearer":{{"names":["total"],"levels":[[0,0,0,0]],"numTicks":0,"maxSelf":0}},"metadata":{{"format":"single","spyName":"","sampleRate":1000000000,"units":"samples","name":"cpu"}},"timeline":{{"startTime":990,"samples":[{zeros}],"durationDelta":15,"watermarks":null}},"groups":null,"heatmap":null}}"#
                ) + "\n"
            } else if spec.path.ends_with("/render-diff") {
                concat!(
                    r#"{"version":1,"flamebearer":{"names":["total"],"levels":[[0,0,0,0,0,0,0]],"numTicks":0,"maxSelf":0},"metadata":{"format":"double","spyName":"","sampleRate":1000000000,"units":"samples","name":"cpu"},"timeline":null,"groups":null,"heatmap":null}"#,
                    "\n"
                )
                .to_string()
            } else if spec.path.ends_with("/label-values") {
                // Issue #829: the last hour of an empty database.
                "null\n".to_string()
            } else if spec.path.ends_with("/settings.v1.SettingsService/Set") {
                // Issue #830: the setting as stored.
                manifest::PROFILES_SETTINGS_SET_BODY.to_string()
            } else if spec.path.contains("/settings.v1.RecordingRulesService/") {
                // Issue #830: not served.
                r#"{"code":"unimplemented","message":"recording rules are not served"}"#.to_string()
            } else if spec.path.contains("/vcs.v1.VCSService/") {
                r#"{"code":"unimplemented","message":"GitHub integration is not configured"}"#
                    .to_string()
            } else {
                "{}".to_string()
            };
            assert_eq!(
                String::from_utf8_lossy(&res.body),
                expected,
                "{ctx}: profiles body"
            );
        }
        (Surface::LogsTail, _) => {
            // The pinned bare-GET `WebSocketUpgrade` rejection (issue
            // #74; `Surface::LogsTail`'s doc comment — pinned empirically
            // by `logs_api/tail.rs`'s own unit test): exact plain-text
            // body. The mounting oracle: an unmounted path is an EMPTY
            // 404 instead.
            assert_eq!(
                res.content_type(),
                Some("text/plain; charset=utf-8"),
                "{ctx}: tail bare-GET rejection content-type"
            );
            assert_eq!(
                res.body,
                b"Connection header did not include 'upgrade'",
                "{ctx}: tail bare-GET rejection body, got {:?}",
                String::from_utf8_lossy(&res.body)
            );
        }
        (Surface::LogsStats, _) => {
            // Issue #74, docs/api.md §2.5: the bare stats object — no
            // status/data envelope. Against this suite's empty databases
            // every counter is exactly 0 (the mounting oracle).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: stats content-type"
            );
            let json = res.json(ctx);
            for field in ["streams", "chunks", "entries", "bytes"] {
                assert_eq!(
                    json[field], 0,
                    "{ctx}: empty-DB stats must be zeroed, body {json}"
                );
            }
            assert!(
                json.get("status").is_none(),
                "{ctx}: stats is the bare object, never the status envelope, body {json}"
            );
        }
        (Surface::LogsDetectedLabels, _) => {
            // Issue #170, docs/api.md §2.6.2: the bare reference wire
            // shape — exact empty-DB JSON equality is the mounting
            // oracle (an unmounted path would be an empty 404 instead).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: detected_labels content-type"
            );
            assert_eq!(
                res.json(ctx),
                serde_json::json!({ "detectedLabels": [] }),
                "{ctx}: exact empty-DB detected_labels body"
            );
        }
        (Surface::LogsDetectedFields, _) => {
            // Issues #170/#258, docs/api.md §2.6.3: against an empty
            // database the exact body is the reference's bare `{}` — no
            // `fields`, no `limit` (only assigned when fields exist), no
            // `pulsus_partial`.
            //
            // This is a SHAPE assertion, NOT the mounting oracle: `{}` is
            // not handler-identifying. Mounting is proven twice over —
            // `assert_full_route_matrix` asserts the exact documented
            // success STATUS before this runs (an unmounted path is an
            // empty 404), and
            // `assert_detected_fields_handler_identity` drives the same
            // route to an `explain` payload only this handler can
            // produce.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: detected_fields content-type"
            );
            assert_eq!(
                res.json(ctx),
                serde_json::json!({}),
                "{ctx}: exact empty-DB detected_fields body"
            );
        }
        (Surface::LogsDetectedFieldValues, _) => {
            // Issue #482, docs/api.md §2.6.5: against an empty database
            // the exact body is the bare `{}` — no `values`, no `limit`
            // (only emitted alongside a populated `values`), no
            // `pulsus_partial`.
            //
            // A SHAPE assertion, not the mounting oracle, for the same
            // reason `/detected_fields` gives: mounting is proven by the
            // documented success STATUS above and by
            // `assert_detected_field_values_handler_identity` below.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: detected_field_values content-type"
            );
            assert_eq!(
                res.json(ctx),
                serde_json::json!({}),
                "{ctx}: exact empty-DB detected_field_values body"
            );
        }
        (Surface::TracesFetch, _) => {
            // Against this suite's empty databases the documented outcome
            // of a well-formed fetch is the mounted-but-absent `404 trace
            // not found` plain-text body (issue #384) — the mounting
            // oracle (`Surface::TracesFetch`'s doc comment): an unmounted
            // path would return axum's *empty* 404 instead, so this arm
            // fails on a silently un-mounted route. Errors on this
            // surface never switch representation under `Accept`.
            assert_case_envelope(
                res,
                &ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
                ctx,
            );
        }
        (Surface::TracesFetchV2, _) => {
            // Issue #474: the v2 envelope answers an absent trace `200`
            // with a present-but-empty trace, never `404`. Against this
            // suite's empty databases that IS the well-formed outcome, and
            // the exact 25-byte JSON body is the mounting oracle — an
            // unmounted path returns axum's empty `404`. The bytes are the
            // reference's own; `trace` present with no `resourceSpans`,
            // `metrics` present and empty.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: v2 fetch envelope content-type"
            );
            assert_eq!(
                String::from_utf8_lossy(&res.body),
                r#"{"trace":{},"metrics":{}}"#,
                "{ctx}: the absent-trace v2 JSON envelope is the reference's exact 25 bytes"
            );
        }
        (Surface::TracesSearch, _) => {
            // Issue #57: success is the documented docs/api.md §4.2
            // envelope, not the `{"status","data"}` query envelope.
            // Against this suite's empty databases the well-formed
            // match-all search returns the empty envelope — the mounting
            // oracle (an unmounted path would 404 instead of 200).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: search envelope content-type"
            );
            let json = res.json(ctx);
            assert_eq!(
                json["traces"],
                serde_json::json!([]),
                "{ctx}: empty DB must return an empty traces array, body {json}"
            );
            // Issue #464: the WHOLE block, not three keys of it.
            // `metrics` is `tempopb.SearchMetrics`
            // (`pkg/tempopb/tempo.proto:164-172` @ v3.0.2) and nothing
            // else — Grafana's Tempo datasource rejects the entire
            // response over one unknown field
            // (`pkg/tempo/search.go:95`), so a per-key assertion cannot
            // express the contract. An empty result is a COMPLETE result,
            // so `completedJobs` is present.
            assert_eq!(
                json["metrics"],
                serde_json::json!({"completedJobs": 1, "totalJobs": 1}),
                "{ctx}: metrics must be exactly the tempopb.SearchMetrics jobs pair, body {json}"
            );
        }
        (Surface::TracesMetrics, path) => {
            // Issue #182: success is the Tempo-native `{series, metrics}`
            // body (docs/api.md §4.4), replacing the Prometheus query
            // envelope (these endpoints are Tempo-datasource-only). Against
            // this suite's empty databases the well-formed match-all
            // request is the mounting oracle: `query_range` → the DENSE
            // one-series grid asserted below (issue #477); `query` →
            // exactly one `__name__`-labelled series carrying a SCALAR
            // `value` and no `samples` array (issue #464 wave 2: the
            // instant route returns `tempopb.QueryInstantResponse`,
            // `pkg/tempopb/tempo.proto:346-355` @ v3.0.2), whose zero
            // `value` is omitted entirely (protojson default-omission) —
            // a `uniqExact` with no `GROUP BY` always returns one row.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: metrics envelope content-type"
            );
            let json = res.json(ctx);
            assert!(
                json["metrics"].is_object(),
                "{ctx}: Tempo-native body carries a metrics object, body {json}"
            );
            if path.ends_with("/query_range") {
                // Issue #477: `TRACES_METRICS_BASE_QUERY` is `{} | rate()`,
                // an UNGROUPED counting shape, and those are DENSE by
                // construction — one `__name__` series carrying every
                // bucket on the axis, each zero value omitted (protojson
                // default-omission), so a bucket arrives as a bare
                // `timestampMs`. The reference builds that series without
                // observing a single span
                // (`UngroupedAggregator.Series()`,
                // `pkg/traceql/engine_metrics.go:925-935` @ v3.0.2, returns
                // the one series unconditionally from `innerAgg.Samples()`,
                // which is already the full interval vector).
                //
                // Against an EMPTY database the reference instead answers
                // `{"series":[]}`, because with no tenant instance no
                // evaluator ever runs to build it
                // (`withInstance`, `modules/livestore/live_store.go:934-937`
                // @ v3.0.2, returns the zero-value response), and the
                // frontend combiner only ever creates a series from an
                // input series (`SimpleAggregator.Combine`,
                // `engine_metrics.go:1626-1660`). That is a storage-topology
                // condition, invisible from the query, so PulsusDB answers
                // the same grid either way — a deliberate divergence
                // recorded as `traceql-metrics-zero-fill-without-a-block`
                // in docs/benchmarks/traces-differential-ledger.md and
                // gated at the engine level by
                // `crates/pulsus-read/tests/traces_query_v2_live.rs`'s
                // `an_empty_window`.
                // This is that contract at the HTTP boundary.
                //
                // The expected grid is arithmetic on the literals in
                // `TRACES_METRICS_BASE_QUERY` (`start=1700000100`,
                // `end=1700003700`, `step=60`), not a value the server
                // produced: 61 right-closed bucket labels from
                // `1700000100000` to `1700003700000` inclusive.
                let expected_samples: Vec<serde_json::Value> = (0..=60)
                    .map(|i| {
                        let ts = (1_700_000_100_000_i64 + i * 60_000).to_string();
                        serde_json::json!({ "timestampMs": ts })
                    })
                    .collect();
                assert_eq!(
                    json["series"],
                    serde_json::json!([{
                        "labels": [{"key": "__name__", "value": {"stringValue": "rate"}}],
                        "samples": expected_samples,
                    }]),
                    "{ctx}: empty DB must return the dense ungrouped rate grid, body {json}"
                );
            } else {
                let series = json["series"]
                    .as_array()
                    .unwrap_or_else(|| panic!("{ctx}: series must be an array: {json}"));
                assert_eq!(
                    series.len(),
                    1,
                    "{ctx}: an instant metrics query always returns one series, body {json}"
                );
                assert!(
                    series[0].get("samples").is_none(),
                    "{ctx}: an instant series carries no samples array, body {json}"
                );
                // The zero value is omitted (protojson default-omission).
                assert!(
                    series[0].get("value").is_none(),
                    "{ctx}: empty DB instant value is zero → omitted, body {json}"
                );
            }
        }
        (Surface::TracesGraph, _) => {
            // Issue #173: success is the documented docs/api.md §4.5 native
            // envelope, not the Prometheus query envelope. Against this
            // suite's empty databases a well-formed request returns exactly
            // `{"edges":[],"truncated":false}` — the mounting oracle (an
            // unmounted path would 404 instead of 200).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: service-graph envelope content-type"
            );
            assert_eq!(
                res.json(ctx),
                serde_json::json!({ "edges": [], "truncated": false }),
                "{ctx}: exact empty-DB service-graph body"
            );
        }
        (Surface::TracesErrorOrigins, _) => {
            assert_eq!(
                res.json(ctx),
                serde_json::json!({ "groups": [], "truncated": false }),
                "{ctx}: exact empty-DB error-origins body"
            );
        }
        (Surface::TracesTags, path) => {
            // Issue #58: success is the documented docs/api.md §4.3
            // native envelope; the mounting oracle is the exact body
            // (an unmounted path would 404 instead). Against this
            // suite's empty databases the VALUES route returns an empty
            // array, while the NAMES route returns the static
            // `intrinsic` scope and nothing else (issue #475): the
            // vocabulary is unconditional, so it does not depend on the
            // store holding spans. For the values route this cell runs
            // with the manifest's NON-TRIVIAL `base_query` `q=` —
            // proving accept-and-ignore (a 400 here is the
            // adjudicated-away rejection behavior).
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: tags envelope content-type"
            );
            let json = res.json(ctx);
            if path.ends_with("/values") {
                assert_eq!(
                    json["tagValues"],
                    serde_json::json!([]),
                    "{ctx}: empty DB must return an empty tagValues array, body {json}"
                );
            } else {
                assert_eq!(
                    json["scopes"],
                    empty_db_scopes(),
                    "{ctx}: empty DB must return the static intrinsic scope, body {json}"
                );
            }
            assert_eq!(
                json["truncated"], false,
                "{ctx}: an empty result set is never truncated, body {json}"
            );
        }
        (Surface::TracesTagsV2, path) => {
            // Issue #61: the v2 aliases are the native §4.3 shapes MINUS
            // the PulsusDB-only `truncated` field (Tempo v2 wire-shape
            // conformance). The empty-DB body is the mounting oracle —
            // an empty `tagValues` on the values route, the static
            // `intrinsic` scope on the names route (issue #475) — and
            // the `truncated` ABSENCE is the reshaping oracle (a pure
            // binding onto the native handler would carry it). The
            // seeded non-empty shape proof lives in `traces_tags_live.rs`.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: v2 tags alias envelope content-type"
            );
            let json = res.json(ctx);
            if path.ends_with("/values") {
                assert_eq!(
                    json["tagValues"],
                    serde_json::json!([]),
                    "{ctx}: empty DB must return an empty tagValues array, body {json}"
                );
            } else {
                assert_eq!(
                    json["scopes"],
                    empty_db_scopes(),
                    "{ctx}: empty DB must return the static intrinsic scope, body {json}"
                );
            }
            assert!(
                json.get("truncated").is_none(),
                "{ctx}: the v2 alias must drop the native `truncated` field, body {json}"
            );
        }
        (Surface::TracesTagsV1, path) => {
            // Issue #61: Tempo's legacy v1 FLAT shapes — bare-string
            // arrays, no scopes, no types, no `truncated`. Empty-DB flat
            // empty envelope 200 is the mounting oracle. The empty
            // `tagNames` is also what pins the v1 flat route OUT of the
            // static intrinsic list (issue #475): the two scoped routes
            // above return 25 names against the same empty database, so
            // this cell fails if the injection reaches this route.
            // Seeded non-empty flat-vs-typed proof in
            // `traces_tags_live.rs`.
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: v1 tags alias envelope content-type"
            );
            let json = res.json(ctx);
            if path.ends_with("/values") {
                assert_eq!(
                    json["tagValues"],
                    serde_json::json!([]),
                    "{ctx}: empty DB must return an empty flat tagValues array, body {json}"
                );
            } else {
                assert_eq!(
                    json["tagNames"],
                    serde_json::json!([]),
                    "{ctx}: empty DB must return an empty flat tagNames array, body {json}"
                );
                assert!(
                    json.get("scopes").is_none(),
                    "{ctx}: the v1 flat shape has no scopes key, body {json}"
                );
            }
            assert!(
                json.get("truncated").is_none(),
                "{ctx}: the v1 flat shape has no truncated key, body {json}"
            );
        }
        (Surface::Echo, _) => {
            // Issue #61: the constant echo — exact body, exact
            // content-type (axum's `&'static str` response).
            //
            // These four bytes pin a KNOWN DIVERGENCE, not parity.
            // Tempo answers `echo\n` and sets
            // `X-Content-Type-Options: nosniff`, because its handler is
            // `http.Error(w, "echo", http.StatusOK)`
            // (`cmd/tempo/app/modules.go:846-850` @ tempo v3.0.2
            // `0c4b926d`) and Go's `http.Error` writes through
            // `fmt.Fprintln` after setting the sniff header. Issue #405
            // closed that as an accepted divergence on 2026-08-11 —
            // nothing branches on a trailing newline or a sniff header
            // over a four-byte constant — and this assertion is
            // deliberately left asserting OUR bytes. Do not "fix" it
            // towards the reference without reopening #405; see
            // docs/api.md §8.1's `/api/echo` bullet.
            assert_eq!(
                res.content_type(),
                Some("text/plain; charset=utf-8"),
                "{ctx}: echo content-type"
            );
            assert_eq!(
                res.body,
                b"echo",
                "{ctx}: echo body must be the exact constant, got {:?}",
                String::from_utf8_lossy(&res.body)
            );
        }
        (Surface::Ingest, _) => {
            unreachable!("{ctx}: ingest routes assert via assert_ingest_family")
        }
        (Surface::DeliveryApi(language), _) => {
            // Issues #1043 and #1146: this suite's databases are built
            // without the languages' settings. What a built one answers is
            // `costql_sources_live.rs` and `carbonql_publish_live.rs`.
            let unbuilt = format!("this database was built without {language}");
            assert_eq!(
                res.json(ctx),
                serde_json::json!({
                    "status": "error",
                    "errorType": "unavailable",
                    "error": format!("SOURCE_UNAVAILABLE: {unbuilt}"),
                }),
                "{ctx}: the answer without the tables"
            );
        }
        (Surface::OtlpGrpc, _) => {
            unreachable!("{ctx}: gRPC routes assert via assert_otlp_grpc_route")
        }
        (Surface::Admin, path) => {
            // Issue #746: every admin response carries both headers and no
            // CORS header; the content type follows the route's kind.
            assert_eq!(
                res.headers
                    .get("content-security-policy")
                    .map(String::as_str),
                Some("default-src 'self'"),
                "{ctx}: admin content-security-policy"
            );
            assert_eq!(
                res.headers.get("cache-control").map(String::as_str),
                Some("no-store"),
                "{ctx}: admin cache-control"
            );
            if path == "/admin/admin.css" {
                assert_eq!(res.content_type(), Some("text/css"), "{ctx}: content-type");
            } else if path == "/admin/setup/file" {
                assert_eq!(
                    res.content_type(),
                    Some("text/plain; charset=utf-8"),
                    "{ctx}: content-type"
                );
                assert!(
                    res.headers
                        .get("content-disposition")
                        .is_some_and(|v| v.starts_with("attachment")),
                    "{ctx}: an attachment"
                );
            } else if path.starts_with("/admin/api/v1/") {
                assert_eq!(
                    res.content_type(),
                    Some("application/json"),
                    "{ctx}: content-type"
                );
                let json = res.json(ctx);
                assert!(
                    json.is_object(),
                    "{ctx}: body must be an object, got {json}"
                );
            } else {
                assert_eq!(
                    res.content_type(),
                    Some("text/html; charset=utf-8"),
                    "{ctx}: content-type"
                );
                assert!(
                    String::from_utf8_lossy(&res.body).starts_with("<!DOCTYPE html>"),
                    "{ctx}: body must be an HTML page"
                );
            }
        }
    }
}

fn assert_case_envelope(res: &RawResponse, expect: &ExpectedError, ctx: &str) {
    match expect {
        ExpectedError::Json { error_type } => {
            assert!(
                res.content_type()
                    .is_some_and(|ct| ct.starts_with("application/json")),
                "{ctx}: expected a JSON error envelope, content-type was {:?}",
                res.content_type()
            );
            let json = res.json(ctx);
            assert_eq!(json["status"], "error", "{ctx}");
            assert_eq!(json["errorType"], *error_type, "{ctx}: body {json}");
            assert!(
                json.get("error")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| !s.is_empty()),
                "{ctx}: `error` message must be a non-empty string, body {json}"
            );
            // Issue #384: this variant is `prom_api`'s alone now, and
            // upstream Prometheus's envelope is exactly three fields
            // (`respondError`, `web/api/v1/api.go:2200-2230` vendored @
            // grafana/loki v3.7.4). `position` is never one of them, on
            // ANY case — so the absence is asserted unconditionally
            // rather than through a per-case knob that could be set
            // wrong.
            assert!(
                json.get("position").is_none(),
                "{ctx}: the Prometheus envelope has no `position` field, body {json}"
            );
        }
        ExpectedError::Otlp { code } => {
            assert_eq!(
                res.content_type(),
                Some("application/x-protobuf"),
                "{ctx}: OTLP error content-type"
            );
            let status = Status::decode(res.body.as_slice())
                .unwrap_or_else(|e| panic!("{ctx}: invalid google.rpc.Status protobuf: {e}"));
            assert_eq!(status.code, *code, "{ctx}: google.rpc.Status.code");
            assert!(
                !status.message.is_empty(),
                "{ctx}: message must be non-empty"
            );
        }
        ExpectedError::PlainText(writer) => {
            assert_eq!(
                res.content_type(),
                Some("text/plain; charset=utf-8"),
                "{ctx}: plain-text error content-type"
            );
            assert!(
                !res.body.is_empty(),
                "{ctx}: plain-text error body must be non-empty"
            );
            // Issue #264: the body is the bare message, never a JSON
            // envelope. Without this the arm would pass on a JSON body
            // that merely carried the wrong `Content-Type`, and it is the
            // only thing standing between a re-introduced envelope and a
            // green matrix on the whole LogQL error surface. It holds for
            // every plain-text family, not just LogQL's.
            assert!(
                serde_json::from_slice::<serde_json::Value>(&res.body).is_err(),
                "{ctx}: a plain-text error body must not parse as JSON, got {:?}",
                String::from_utf8_lossy(&res.body)
            );
            // `nosniff` is one of TWO independent per-writer axes, not a
            // corollary of the terminator: the two Loki writers agree on
            // it (Go's `http.Error` sets it and so does `WriteError`,
            // pkg/util/server/error.go:49 @ loki v3.7.4) and Tempo's
            // frontend sets no header at all. Asserting it only for the
            // query family is what let our own push responder omit it
            // unnoticed (#264 round 1); asserting only its PRESENCE would
            // now let the traces surface emit a header Tempo never emits
            // (#384). Issue #385 removed the third "no rule at all" value:
            // the two writer-side receivers that carried it turned out to
            // agree with each other and with Go's `http.Error`, so both
            // now assert PRESENT.
            match writer.nosniff_rule() {
                NosniffRule::Present => assert_eq!(
                    res.header("x-content-type-options"),
                    Some("nosniff"),
                    "{ctx}: this writer's reference sets nosniff"
                ),
                NosniffRule::Absent => assert_eq!(
                    res.header("x-content-type-options"),
                    None,
                    "{ctx}: this writer's reference sets NO headers at all \
                     (modules/frontend/handler.go:113-116 @ tempo v3.0.2) — nosniff \
                     must be absent"
                ),
            }
            // The trailing byte, the second axis: `fmt.Fprint` vs
            // `fmt.Fprintln` vs a copied body. See
            // `manifest::PlainTextWriter`.
            match writer {
                PlainTextWriter::LogqlWriteError => assert!(
                    !res.body.ends_with(b"\n"),
                    "{ctx}: the reference's `fmt.Fprint` writes no trailing newline \
                     (pkg/util/server/error.go:51 @ loki v3.7.4), got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
                // Issue #374: `http.Error` -> `fmt.Fprintln`
                // (pkg/loghttp/push/push.go:606-608 @ loki v3.7.4). Exactly
                // one `\n`, so a doubled terminator fails too.
                PlainTextWriter::LokiPushHttpError => assert!(
                    res.body.ends_with(b"\n") && !res.body.ends_with(b"\n\n"),
                    "{ctx}: this endpoint's writer is `fmt.Fprintln` — the body ends \
                     in exactly one newline, got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
                // Issue #384: the frontend copies the response body with
                // `io.Copy` (modules/frontend/handler.go:116 @ tempo
                // v3.0.2) and appends nothing. Shared with
                // `LogqlWriteError` — this axis does NOT separate the two,
                // which is why the `nosniff` arm above has to.
                PlainTextWriter::TempoFrontendResponse => assert!(
                    !res.body.ends_with(b"\n"),
                    "{ctx}: Tempo's frontend appends no terminator, got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
                // Issue #385: `http.Error` -> `fmt.Fprintln` on BOTH
                // writer-side receivers. Prometheus routes every status
                // through one such call
                // (`exp/api/remote/remote_api.go:611` @ client_golang/exp
                // `3537b20ac86b`); Tempo's Zipkin receiver routes every
                // PRE-admission rejection through one
                // (`receiver/zipkinreceiver/trace_receiver.go:236` @ tempo
                // v3.0.2), which is all these cells reach. Exactly one
                // `\n`, so a doubled terminator fails too.
                //
                // Two arms, not one: the rules coincide today and the
                // references do not, and the post-admission Zipkin writer
                // — `nosniff` absent, no terminator — already disagrees.
                // It is unreachable here (it needs a failing sink) and is
                // pinned hermetically in `pulsus-write`.
                PlainTextWriter::PromRemoteWriteHttpError => assert!(
                    res.body.ends_with(b"\n") && !res.body.ends_with(b"\n\n"),
                    "{ctx}: the reference writes every remote-write error through one \
                     `http.Error` -> `fmt.Fprintln` — the body ends in exactly one \
                     newline, got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
                PlainTextWriter::ZipkinDecodeHttpError => assert!(
                    res.body.ends_with(b"\n") && !res.body.ends_with(b"\n\n"),
                    "{ctx}: the reference `http.Error`s every pre-admission Zipkin \
                     rejection — the body ends in exactly one newline, got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
                PlainTextWriter::OtlpProfilesHttpError => assert!(
                    res.body.ends_with(b"\n") && !res.body.ends_with(b"\n\n"),
                    "{ctx}: the reference `http.Error`s an OTLP profiles body that \
                     does not decode — the body ends in exactly one newline, got {:?}",
                    String::from_utf8_lossy(&res.body)
                ),
            }
        }
    }
}

/// Review round-1 finding (high): every 404 cell pins axum's actual
/// not-found response shape — empty body, no `Content-Type` — not just the
/// status code (verified empirically: `curl` against a real spawn shows
/// `content-length: 0` and no `content-type` header on every unmatched
/// path). Round-2 finding (medium): the `Content-Type` *absence* is now
/// asserted explicitly, not just implied by the body being empty.
fn assert_404_empty(res: &RawResponse, ctx: &str) {
    assert_eq!(res.status, 404, "{ctx}: status");
    assert!(
        res.body.is_empty(),
        "{ctx}: axum's not-found body must be empty, got {:?}",
        res.body
    );
    assert!(
        res.content_type().is_none(),
        "{ctx}: a 404 response must carry no Content-Type header, got {:?}",
        res.content_type()
    );
}

/// Axum's `MethodRouter` `Allow` header value for a route mounted on
/// exactly `methods` — verified empirically (`GET,HEAD` for a GET-only
/// route, `GET,HEAD,POST` for GET+POST, bare `POST` for POST-only; `HEAD`
/// is always synthesized alongside `GET`, never alongside any other
/// method). Every `RouteSpec.methods` in this manifest is one of exactly
/// those three shapes.
fn expected_allow(methods: &[Method]) -> String {
    let mut parts: Vec<&str> = Vec::new();
    if methods.contains(&Method::Get) {
        parts.push("GET");
        parts.push("HEAD");
    }
    for method in [Method::Post, Method::Put, Method::Delete, Method::Patch] {
        if methods.contains(&method) {
            parts.push(method.as_str());
        }
    }
    parts.join(",")
}

/// Review round-1 finding (high): every 405 cell pins the `Allow` header
/// axum's `MethodRouter` sets, plus the same empty-body shape as 404.
/// Round-2 finding (medium): pins the *exact* expected method set derived
/// from the manifest (`expected_allow`), not just "non-empty", and asserts
/// `Content-Type` absence too (verified empirically alongside the other
/// two).
fn assert_405_with_allow(res: &RawResponse, ctx: &str, methods: &[Method]) {
    assert_eq!(res.status, 405, "{ctx}: status");
    assert!(
        res.body.is_empty(),
        "{ctx}: a 405 body must be empty, got {:?}",
        res.body
    );
    assert!(
        res.content_type().is_none(),
        "{ctx}: a 405 response must carry no Content-Type header, got {:?}",
        res.content_type()
    );
    let expected = expected_allow(methods);
    assert_eq!(
        res.headers.get("allow").map(String::as_str),
        Some(expected.as_str()),
        "{ctx}: Allow header must name exactly the documented methods"
    );
}

/// Review round-1 finding (high): the auth perimeter's failure envelope —
/// pinned exactly (`middleware::BasicAuth::validate`'s own response:
/// `Body::from("unauthorized")`, `WWW-Authenticate: Basic`, no
/// `Content-Type`), not just the `401` status. Round-2 finding (medium):
/// the `Content-Type` absence is now asserted explicitly too.
fn assert_401_unauthorized(res: &RawResponse, ctx: &str) {
    assert_eq!(res.status, 401, "{ctx}: status");
    assert_eq!(
        res.headers.get("www-authenticate").map(String::as_str),
        Some("Basic"),
        "{ctx}: WWW-Authenticate header"
    );
    assert!(
        res.content_type().is_none(),
        "{ctx}: a 401 response must carry no Content-Type header, got {:?}",
        res.content_type()
    );
    assert_eq!(
        res.body,
        b"unauthorized",
        "{ctx}: unauthenticated body must be the exact pinned text, got {:?}",
        String::from_utf8_lossy(&res.body)
    );
}

/// Method conformance + routing + invalid-param cases + success envelope
/// for one `Surface::{OpsPublic,OpsAuthed,LogsQuery,PromApi}` `RouteSpec`
/// (every documented method reaches the exact documented success status;
/// one undocumented method is `405`; a sibling nonexistent path is `404`;
/// every `CaseClass` in `spec.cases` reaches its exact `(status, envelope)`).
/// `spawn` names the server permutation (AC/round-9 finding: every cell
/// failure names the exact `[spawn] METHOD path case=...` cell).
fn assert_full_route_matrix(port: u16, spec: &RouteSpec, spawn: &str) {
    for &method in spec.methods {
        let ctx = format!(
            "[{spawn}] {} {} case=documented-method-success",
            method.as_str(),
            spec.path
        );
        let req = valid_request(spec, method);
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status,
            spec.success_status,
            "{ctx}: status (body: {:?})",
            String::from_utf8_lossy(&res.body)
        );
        assert_success_envelope(spec, &res, &ctx);
    }

    let ctx = format!(
        "[{spawn}] {} {} case=undocumented-method-405",
        undocumented_method(spec),
        spec.path
    );
    let undocumented = manifest::Req::new(undocumented_method(spec), resolve_path(spec.path));
    let res =
        raw_request(port, &undocumented).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_405_with_allow(&res, &ctx, spec.methods);

    let ctx = format!("[{spawn}] GET {} case=sibling-nonexistent-404", spec.path);
    // Issues #830 and #1043: a template that ends in a parameter takes any
    // last segment, so its sibling differs in the segment before it.
    let last = spec.path.rsplit_once('/');
    let sibling = match last.filter(|(_, last)| last.starts_with('{')) {
        Some((head, _)) => format!("{}-conformance-nonexistent/env", resolve_path(head)),
        None => format!("{}-conformance-nonexistent", resolve_path(spec.path)),
    };
    let res = get(port, &sibling, &ctx);
    assert_404_empty(&res, &ctx);

    if spec.surface == Surface::LogsDetectedFields {
        assert_detected_fields_handler_identity(port, spec, spawn);
    }
    if spec.surface == Surface::LogsDetectedFieldValues {
        assert_detected_field_values_handler_identity(port, spec, spawn);
    }

    for case in spec.cases {
        run_case(port, spec, case, spawn);
    }
}

/// The `/detected_fields` MOUNTING ORACLE (issue #258).
///
/// Until #258 the oracle was the empty-DB body `{"fields":[],"limit":N}`
/// — recognisable, but a divergence from the reference, and a test that
/// depends on the divergent shape blocks fixing it. The reference's
/// zero-field body is bare `{}`, which identifies nothing, so the oracle
/// moved to a signal that does not live in the field list at all: with
/// `X-Pulsus-Explain: 1` the handler answers with the additive `explain`
/// object, whose `result_type` is the literal `detected_fields` that
/// `logs_api::detected::detected_fields_impl` alone passes to
/// `PlanExplain::new`. A route that is unmounted (empty 404), bound to
/// another handler, or stubbed out to return a bare `{}` all fail here.
///
/// The other spawns keep the exact documented success status as their
/// mounting proof — which is what actually distinguished a mounted route
/// from an empty 404 all along; the body equality never added mounting
/// information, only shape.
fn assert_detected_fields_handler_identity(port: u16, spec: &RouteSpec, spawn: &str) {
    let ctx = format!(
        "[{spawn}] GET {} case=mounting-oracle-explain-fingerprint",
        spec.path
    );
    let mut req = manifest::Req::new("GET", resolve_path(spec.path));
    req.query = spec.base_query.to_string();
    req.headers.push(("x-pulsus-explain", "1".to_string()));
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        spec.success_status,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    let json = res.json(&ctx);
    assert_eq!(
        json["explain"]["result_type"], "detected_fields",
        "{ctx}: only the detected_fields handler stamps this result_type, body {json}"
    );
}

/// The `/detected_field/{name}/values` MOUNTING ORACLE (issue #482), the
/// `/detected_fields` idiom applied to the neighbouring route: its
/// empty-database body is the same bare `{}`, which identifies no
/// handler, so mounting is proven from the `X-Pulsus-Explain` fingerprint
/// instead. `detected_field_values` is the literal only
/// `LogQlEngine::detected_field_values_explained` passes to
/// `PlanExplain::new`, so a route mounted onto `detected::detected_fields`
/// answers `detected_fields` here and fails.
fn assert_detected_field_values_handler_identity(port: u16, spec: &RouteSpec, spawn: &str) {
    let ctx = format!(
        "[{spawn}] GET {} case=mounting-oracle-explain-fingerprint",
        spec.path
    );
    let mut req = manifest::Req::new("GET", resolve_path(spec.path));
    req.query = spec.base_query.to_string();
    req.headers.push(("x-pulsus-explain", "1".to_string()));
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        spec.success_status,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    let json = res.json(&ctx);
    assert_eq!(
        json["explain"]["result_type"], "detected_field_values",
        "{ctx}: only the detected_field_values handler stamps this result_type, body {json}"
    );
}

/// The dedicated trace-fetch matrix (issue #55; `Surface::TracesFetch` is
/// special-cased at the dispatch site exactly as `Surface::Ingest` is):
/// the generic [`assert_full_route_matrix`] is incompatible with a
/// trailing-`{param}` route — its sibling-404 check appends a suffix to
/// the resolved path, which here merely *mutates the param* and hits the
/// same route as a 400, not axum's empty 404. The sibling here is proven
/// by appending an extra `/segment` instead, making the path genuinely
/// unrouted. Cells (plan v2/v3, container updated by issue #384): absent
/// 32-hex → 404 `trace not found` plain text; 16-hex short id → 404
/// (accepted, not 400); protobuf / x-protobuf `Accept` on absent → still
/// the 404 plain-text body (errors never switch to protobuf; for the
/// `/json` route this also proves the suffix ignores `Accept`); `POST` →
/// 405 `Allow: GET,HEAD`; extra-segment sibling → empty 404; plus the
/// manifest's `CaseClass`es (malformed hex → 400).
fn assert_traces_fetch_route(port: u16, spec: &RouteSpec, spawn: &str) {
    // Issue #384: the fetch route's errors are Tempo's frontend
    // container, not a JSON envelope. The mounting oracle is unchanged —
    // the body stays NON-EMPTY (`trace not found`) where axum's unrouted
    // 404 is empty; see `Surface::TracesFetch`'s doc for why that stays a
    // named residual against Tempo's own empty 404.
    let absent_404 = ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse);
    let path = resolve_path(spec.path);

    // The negotiating route (`trace_by_id`) carries `Vary: accept` on
    // every response it returns (issue #55 follow-up); the `/json` route
    // (`trace_by_id_json`) never consults `Accept`, so it never does.
    let negotiating = !spec.path.ends_with("/json");
    let assert_vary = |res: &RawResponse, ctx: &str| {
        if negotiating {
            assert!(res.has_vary_accept(), "{ctx}: must Vary: accept");
        } else {
            assert!(!res.has_vary_accept(), "{ctx}: /json never Vary: accept");
        }
    };

    for &method in spec.methods {
        let ctx = format!(
            "[{spawn}] {} {} case=documented-method-absent-404",
            method.as_str(),
            spec.path
        );
        let req = manifest::Req::new(method.as_str(), path.clone());
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status,
            spec.success_status,
            "{ctx}: status (body: {:?})",
            String::from_utf8_lossy(&res.body)
        );
        assert_success_envelope(spec, &res, &ctx);
        assert_vary(&res, &ctx);
    }

    // A 16-hex short id is *accepted* (left-padded to 32) and absent — 404
    // with the envelope, never a 400.
    let ctx = format!("[{spawn}] GET {} case=short-16-hex-absent-404", spec.path);
    let short_path = path.replace(manifest::ABSENT_TRACE_ID, "feedfacefeedface");
    let res = get(port, &short_path, &ctx);
    assert_eq!(
        res.status,
        404,
        "{ctx}: a 16-hex id must be accepted and resolve to absent, got {} (body: {:?})",
        res.status,
        String::from_utf8_lossy(&res.body)
    );
    assert_case_envelope(&res, &absent_404, &ctx);
    assert_vary(&res, &ctx);

    // Errors never switch representation: a protobuf-flavoured `Accept`
    // (both the canonical name and the x- request-side alias) still gets
    // the 404 plain-text body. The PROPERTY is the one #55 pinned — an
    // error never re-encodes under `Accept` — only its container changed
    // with issue #384. On the `/json` route this doubles as the "/json
    // ignores Accept" error-path cell.
    for accept in ["application/protobuf", "application/x-protobuf"] {
        let ctx = format!(
            "[{spawn}] GET {} case=absent-404-stays-plain-text accept={accept}",
            spec.path
        );
        let mut req = manifest::Req::new("GET", path.clone());
        req.headers.push(("accept", accept.to_string()));
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(res.status, 404, "{ctx}: status");
        assert_case_envelope(&res, &absent_404, &ctx);
        assert_vary(&res, &ctx);
    }

    // Inline malformed-hex 400 cell (issue #55 follow-up; deliberately not
    // routed through the manifest's shared `malformed_hex` `CaseClass` /
    // `run_case` — those are shared with routes this fix does not touch).
    let ctx = format!("[{spawn}] GET {} case=malformed-hex-400-vary", spec.path);
    let malformed_path = path.replace(
        manifest::ABSENT_TRACE_ID,
        "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
    );
    let res = get(port, &malformed_path, &ctx);
    assert_eq!(res.status, 400, "{ctx}: status");
    assert_vary(&res, &ctx);

    let ctx = format!("[{spawn}] POST {} case=undocumented-method-405", spec.path);
    let post = manifest::Req::new("POST", path.clone());
    let res = raw_request(port, &post).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_405_with_allow(&res, &ctx, spec.methods);
    assert!(
        !res.has_vary_accept(),
        "{ctx}: axum-generated 405 must not carry the handler's Vary"
    );

    let ctx = format!("[{spawn}] GET {} case=extra-segment-sibling-404", spec.path);
    let sibling = format!("{path}/conformance-nonexistent");
    let res = get(port, &sibling, &ctx);
    assert_404_empty(&res, &ctx);
    assert!(
        !res.has_vary_accept(),
        "{ctx}: axum-generated sibling-404 must not carry the handler's Vary"
    );

    for case in spec.cases {
        run_case(port, spec, case, spawn);
    }
}

/// The v2 fetch alias (issue #474). Same dedicated shape as
/// [`assert_traces_fetch_route`] and for the same reason — the generic
/// matrix's sibling-404 suffix trick mutates the trailing `{traceId}`
/// param rather than producing an unrouted path — but every absent-trace
/// cell here expects `200` with an envelope, not `404`. Cells: absent
/// 32-hex → `200` with the exact 25-byte JSON envelope (the mounting
/// oracle, via [`assert_success_envelope`]); absent 32-hex under
/// `Accept: application/protobuf` → `200` with exactly `0a 00 12 00`;
/// 16-hex short id → the same `200` (accepted, left-padded, not `400`);
/// `Accept: text/plain` → `406` with the plain-text body; malformed hex →
/// `400`; `POST` → `405 Allow: GET,HEAD` with no `Vary`; extra-segment
/// sibling → empty `404` with no `Vary`; plus the manifest's
/// `CaseClass`es.
fn assert_traces_fetch_v2_route(port: u16, spec: &RouteSpec, spawn: &str) {
    let path = resolve_path(spec.path);

    // Every response `trace_by_id_v2` itself returns carries `Vary:
    // accept`; the two axum-generated ones below must not.
    let assert_vary = |res: &RawResponse, ctx: &str| {
        assert!(res.has_vary_accept(), "{ctx}: must Vary: accept");
    };

    for &method in spec.methods {
        let ctx = format!(
            "[{spawn}] {} {} case=documented-method-absent-200-envelope",
            method.as_str(),
            spec.path
        );
        let req = manifest::Req::new(method.as_str(), path.clone());
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status,
            spec.success_status,
            "{ctx}: status (body: {:?})",
            String::from_utf8_lossy(&res.body)
        );
        assert_success_envelope(spec, &res, &ctx);
        assert_vary(&res, &ctx);
    }

    // The protobuf representation of the same absent trace: the four bytes
    // the reference answers — a length-zero field 1 and a length-zero
    // field 2. An envelope that omitted field 1 would be two bytes, and
    // one that omitted both would be zero.
    for accept in ["application/protobuf", "application/x-protobuf"] {
        let ctx = format!(
            "[{spawn}] GET {} case=absent-200-protobuf-four-bytes accept={accept}",
            spec.path
        );
        let mut req = manifest::Req::new("GET", path.clone());
        req.headers.push(("accept", accept.to_string()));
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(res.status, 200, "{ctx}: status");
        assert_eq!(
            res.content_type(),
            Some("application/protobuf"),
            "{ctx}: content-type"
        );
        assert_eq!(
            res.body,
            vec![0x0a, 0x00, 0x12, 0x00],
            "{ctx}: the absent-trace envelope is exactly `0a 00 12 00`"
        );
        assert_vary(&res, &ctx);
    }

    // A 16-hex short id is accepted (left-padded to 32) and absent — the
    // same 200 envelope, never a 400.
    let ctx = format!("[{spawn}] GET {} case=short-16-hex-absent-200", spec.path);
    let short_path = path.replace(manifest::ABSENT_TRACE_ID, "feedfacefeedface");
    let res = get(port, &short_path, &ctx);
    assert_eq!(
        res.status,
        200,
        "{ctx}: a 16-hex id must be accepted and resolve to the empty envelope, got {} (body: {:?})",
        res.status,
        String::from_utf8_lossy(&res.body)
    );
    assert_success_envelope(spec, &res, &ctx);
    assert_vary(&res, &ctx);

    // Negotiation is §4.1's, unchanged: no acceptable representation is a
    // 406 with the plain-text body, not a JSON fallback.
    let ctx = format!("[{spawn}] GET {} case=unacceptable-accept-406", spec.path);
    let mut req = manifest::Req::new("GET", path.clone());
    req.headers.push(("accept", "text/plain".to_string()));
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(res.status, 406, "{ctx}: status");
    assert_case_envelope(
        &res,
        &ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
        &ctx,
    );
    assert_vary(&res, &ctx);

    let ctx = format!("[{spawn}] GET {} case=malformed-hex-400-vary", spec.path);
    let malformed_path = path.replace(
        manifest::ABSENT_TRACE_ID,
        "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",
    );
    let res = get(port, &malformed_path, &ctx);
    assert_eq!(res.status, 400, "{ctx}: status");
    assert_vary(&res, &ctx);

    let ctx = format!("[{spawn}] POST {} case=undocumented-method-405", spec.path);
    let post = manifest::Req::new("POST", path.clone());
    let res = raw_request(port, &post).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_405_with_allow(&res, &ctx, spec.methods);
    assert!(
        !res.has_vary_accept(),
        "{ctx}: axum-generated 405 must not carry the handler's Vary"
    );

    // The `/json` suffix is deliberately not mounted on v2, so the suffix
    // path is the extra-segment sibling: an unrouted, empty 404.
    let ctx = format!(
        "[{spawn}] GET {} case=json-suffix-not-mounted-404",
        spec.path
    );
    let suffix = format!("{path}/json");
    let res = get(port, &suffix, &ctx);
    assert_404_empty(&res, &ctx);
    assert!(
        !res.has_vary_accept(),
        "{ctx}: axum-generated sibling-404 must not carry the handler's Vary"
    );

    for case in spec.cases {
        run_case(port, spec, case, spawn);
    }
}

/// Attempts a WebSocket handshake (`Connection: Upgrade` — the one shape
/// [`raw_request`]'s hardcoded `Connection: close` cannot express) and
/// returns the HTTP response. On `101` the body is empty and the still-
/// open stream is returned (dropping it closes the connection); on any
/// other status the (content-length-framed) error body is read fully.
fn ws_attempt(port: u16, target: &str, ctx: &str) -> (RawResponse, Option<TcpStream>) {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .unwrap_or_else(|e| panic!("{ctx}: connect failed: {e}"));
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .expect("set read timeout");
    let head = format!(
        "GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
    );
    stream
        .write_all(head.as_bytes())
        .unwrap_or_else(|e| panic!("{ctx}: write failed: {e}"));

    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    while find_subslice(&buf, b"\r\n\r\n").is_none() {
        let count = stream.read(&mut chunk).unwrap_or(0);
        if count == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..count]);
    }
    let split_at = find_subslice(&buf, b"\r\n\r\n")
        .unwrap_or_else(|| panic!("{ctx}: no response-header terminator"));
    let head_text = String::from_utf8_lossy(&buf[..split_at]).into_owned();
    let mut lines = head_text.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or_else(|| panic!("{ctx}: unparsable status line"));
    let headers: HashMap<String, String> = lines
        .filter_map(|line| {
            let (name, value) = line.split_once(':')?;
            Some((name.trim().to_ascii_lowercase(), value.trim().to_string()))
        })
        .collect();

    if status == 101 {
        return (
            RawResponse {
                status,
                headers,
                body: Vec::new(),
            },
            Some(stream),
        );
    }
    let mut body = buf[split_at + 4..].to_vec();
    if let Some(len) = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
    {
        while body.len() < len {
            let count = stream.read(&mut chunk).unwrap_or(0);
            if count == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..count]);
        }
        body.truncate(len);
    }
    (
        RawResponse {
            status,
            headers,
            body,
        },
        None,
    )
}

/// The dedicated live-tail WebSocket matrix (issue #74;
/// `Surface::LogsTail` is special-cased at the dispatch site exactly as
/// `Surface::Ingest`/`TracesFetch` are — the generic matrix's
/// `Connection: close` requests cannot perform an upgrade handshake):
/// bare GET → the empirically-pinned 400 rejection (mounting oracle);
/// real handshake + valid selector → `101`; handshake + missing/metric
/// query → the 400 bare `text/plain` body BEFORE any upgrade; `POST` → 405
/// `Allow: GET,HEAD`; sibling nonexistent path → empty 404. Streaming
/// content is `logs_tail_live.rs`'s job; slot exhaustion (429) gets its
/// own spawn below.
fn assert_tail_route(port: u16, spec: &RouteSpec, spawn: &str) {
    let path = resolve_path(spec.path);

    // Bare GET (no upgrade headers): the pinned rejection.
    let ctx = format!("[{spawn}] GET {} case=bare-get-pinned-rejection", spec.path);
    let mut req = manifest::Req::new("GET", path.clone());
    req.query = spec.base_query.to_string();
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        spec.success_status,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    assert_success_envelope(spec, &res, &ctx);

    // Real handshake with a valid selector: 101 Switching Protocols.
    let ctx = format!("[{spawn}] GET {} case=handshake-101", spec.path);
    let (res, stream) = ws_attempt(port, &format!("{path}?{}", spec.base_query), &ctx);
    assert_eq!(res.status, 101, "{ctx}: status");
    assert!(stream.is_some(), "{ctx}: upgraded stream returned");
    drop(stream); // closing the TCP stream ends the tail connection

    // Handshake with a MISSING query: rejected 400 (bare `text/plain`
    // body, issue #264) before any upgrade — the response is plain HTTP,
    // never a 101. The reference rejects the same way, through
    // `serverutil.WriteError` (`pkg/querier/tail/http.go:35 @ v3.7.4`).
    let ctx = format!(
        "[{spawn}] GET {} case=handshake-missing-query-400",
        spec.path
    );
    let (res, stream) = ws_attempt(port, &path, &ctx);
    assert!(stream.is_none(), "{ctx}: must not upgrade");
    assert_eq!(res.status, 400, "{ctx}: status");
    assert_case_envelope(
        &res,
        &ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
        &ctx,
    );

    // Handshake with a METRIC query: same pre-upgrade 400.
    let ctx = format!(
        "[{spawn}] GET {} case=handshake-metric-query-400",
        spec.path
    );
    let metric_q = "query=count_over_time(%7Bservice_name%3D%22checkout%22%7D%5B1h%5D)";
    let (res, stream) = ws_attempt(port, &format!("{path}?{metric_q}"), &ctx);
    assert!(stream.is_none(), "{ctx}: must not upgrade");
    assert_eq!(res.status, 400, "{ctx}: status");
    assert_case_envelope(
        &res,
        &ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
        &ctx,
    );

    let ctx = format!("[{spawn}] POST {} case=undocumented-method-405", spec.path);
    let post = manifest::Req::new("POST", path.clone());
    let res = raw_request(port, &post).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_405_with_allow(&res, &ctx, spec.methods);

    let ctx = format!("[{spawn}] GET {} case=sibling-nonexistent-404", spec.path);
    let sibling = format!("{path}-conformance-nonexistent");
    let res = get(port, &sibling, &ctx);
    assert_404_empty(&res, &ctx);
}

fn run_case(port: u16, spec: &RouteSpec, case: &CaseClass, spawn: &str) {
    let mut req = manifest::Req::new(spec.methods[0].as_str(), resolve_path(spec.path));
    (case.build)(&mut req);
    let ctx = format!("[{spawn}] {} {} case={}", req.method, spec.path, case.name);
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        case.expect_status,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    assert_case_envelope(&res, &case.expect, &ctx);
}

/// The success-outcome envelope for one of the three `Surface::Ingest`
/// routes (v3/v4 per-outcome split: remote-write's empty-body/no-
/// `Content-Type` success shape is structurally distinct from OTLP's
/// `Export*ServiceResponse` protobuf) — shared by [`assert_ingest_route`]'s
/// full async-header matrix and [`all_mode_auth_on_perimeter`]'s
/// valid-credentials cell. `ctx` is the caller's full cell identifier
/// (round-9 finding: failures name the exact cell, including header/
/// credential variant, not just the path).
fn assert_ingest_success_envelope(spec: &RouteSpec, res: &RawResponse, ctx: &str) {
    // The profile push routes (issue #817): an empty body, with the
    // Connect route naming the request's media type and the `/ingest`
    // paths no `Content-Type` at all.
    if profile_ingest_request(spec.path).is_some() {
        let want = (spec.path == "/push.v1.PusherService/Push").then_some("application/proto");
        assert_eq!(
            res.content_type(),
            want,
            "{ctx}: a profile push success's Content-Type"
        );
        assert!(
            res.body.is_empty(),
            "{ctx}: a profile push success must have an empty body"
        );
        return;
    }
    // The empty-body family (remote-write `/api/v1/write` + the Loki push
    // receiver `/loki/api/v1/push` at 204, issue #77; the Zipkin v2 JSON
    // receiver `/api/v2/spans` + `/tempo/spans` at 202, issue #75): the sync
    // success carries no Content-Type and an empty body, whatever its exact
    // 2xx status.
    if matches!(spec.success_status, 202 | 204) {
        assert!(
            res.content_type().is_none(),
            "{ctx}: an empty-body ingest success must carry no Content-Type header"
        );
        assert!(
            res.body.is_empty(),
            "{ctx}: an empty-body ingest success must have an empty body"
        );
        return;
    }
    assert_eq!(
        res.content_type(),
        Some("application/x-protobuf"),
        "{ctx}: OTLP success content-type"
    );
    if spec.path == "/v1/logs" {
        ExportLogsServiceResponse::decode(res.body.as_slice()).unwrap_or_else(|e| {
            panic!("{ctx}: success body must decode as ExportLogsServiceResponse: {e}")
        });
    } else if spec.path == "/v1/traces" {
        ExportTraceServiceResponse::decode(res.body.as_slice()).unwrap_or_else(|e| {
            panic!("{ctx}: success body must decode as ExportTraceServiceResponse: {e}")
        });
    } else if spec.path == "/v1development/profiles" {
        ExportProfilesServiceResponse::decode(res.body.as_slice()).unwrap_or_else(|e| {
            panic!("{ctx}: success body must decode as ExportProfilesServiceResponse: {e}")
        });
    } else {
        ExportMetricsServiceResponse::decode(res.body.as_slice()).unwrap_or_else(|e| {
            panic!("{ctx}: success body must decode as ExportMetricsServiceResponse: {e}")
        });
    }
}

/// Issue #816: one gRPC call to an OTLP gRPC export path, sent over
/// HTTP/1.1 — an empty message under an invalid tenant, so the handler
/// refuses it before reading anything.
fn grpc_request(path: &str) -> manifest::Req {
    let mut req = manifest::Req::new("POST", path);
    req.content_type = Some("application/grpc");
    req.headers.push(("x-scope-orgid", "a|b".to_string()));
    req.body = vec![0, 0, 0, 0, 0];
    req
}

/// Issue #816: the gRPC export path is mounted and answers the handler's
/// refusal as a trailers-only `INVALID_ARGUMENT`, which HTTP/1.1 carries in
/// the headers.
fn assert_otlp_grpc_route(port: u16, spec: &RouteSpec, spawn: &str) {
    let ctx = format!("[{spawn}] POST {} case=grpc-invalid-tenant", spec.path);
    let res = raw_request(port, &grpc_request(spec.path))
        .unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(res.status, 200, "{ctx}: status");
    assert_eq!(res.header("grpc-status"), Some("3"), "{ctx}: grpc-status");
}

/// The authentication refusal: the pinned `401` everywhere except the gRPC
/// export paths, which answer `UNAUTHENTICATED` as a gRPC server does
/// (issue #816).
fn assert_auth_refusal(spec: &RouteSpec, res: &RawResponse, ctx: &str) {
    if spec.surface == Surface::OtlpGrpc {
        assert_eq!(res.status, 200, "{ctx}: status");
        assert_eq!(res.header("grpc-status"), Some("16"), "{ctx}: grpc-status");
    } else {
        assert_401_unauthorized(res, ctx);
    }
}

/// The three `Surface::Ingest` routes' full matrix: `X-Pulsus-Async` ∈
/// {absent, `0`, `1`} against the documented exact sync/async status per
/// route (plan v2 finding 2, restored/pinned), the per-outcome envelope
/// split (plan v3/v4: OTLP success = `Export*ServiceResponse` protobuf,
/// OTLP error = `google.rpc.Status` protobuf; remote-write success = empty
/// body with **no** `Content-Type` header, remote-write error =
/// `text/plain; charset=utf-8`), a sibling-404, an undocumented-method-405,
/// and every `CaseClass` in the manifest.
fn assert_ingest_route(port: u16, spec: &RouteSpec, spawn: &str) {
    if spec.surface == Surface::OtlpGrpc {
        return assert_otlp_grpc_route(port, spec, spawn);
    }
    let is_remote_write = spec.path == "/api/v1/write";
    // The empty-body family: remote-write and the Loki push receiver (204,
    // issue #77) plus the Zipkin v2 JSON receiver (202, issue #75) — all
    // distinguished from the OTLP routes' `200` + `Export*ServiceResponse`
    // protobuf by an empty-body success at their documented 2xx status
    // (`spec.success_status` drives the sync cells; async always 202).
    let is_empty_body = matches!(spec.success_status, 202 | 204);
    let body_for = |path: &str| -> Vec<u8> {
        match path {
            "/v1/logs" => valid_otlp_logs_body(),
            "/v1/metrics" => valid_otlp_metrics_body(),
            "/v1/traces" => valid_otlp_traces_body(),
            "/v1development/profiles" => valid_otlp_profiles_body(),
            "/api/v1/write" => valid_remote_write_body(),
            "/loki/api/v1/push" => valid_loki_push_body(),
            "/api/v2/spans" | "/tempo/spans" => valid_zipkin_body(),
            other => panic!("no valid-body builder registered for ingest route {other}"),
        }
    };

    let sync = spec.success_status;
    let is_profile = profile_ingest_request(spec.path).is_some();
    let async_cases: &[(Option<&str>, u16)] = if spec.path == "/push.v1.PusherService/Push" {
        // A Connect client treats any status but `200` as an error.
        &[(None, 200), (Some("0"), 200), (Some("1"), 200)]
    } else if is_empty_body {
        &[(None, sync), (Some("0"), sync), (Some("1"), 202)]
    } else {
        &[(None, 200), (Some("0"), 200), (Some("1"), 202)]
    };
    for (header, expect_status) in async_cases {
        let ctx = format!(
            "[{spawn}] POST {} case=success x-pulsus-async={}",
            spec.path,
            header.unwrap_or("<absent>")
        );
        let mut req = match profile_ingest_request(spec.path) {
            Some(req) => req,
            None => {
                let mut req = manifest::Req::new("POST", spec.path);
                // Review round-1 finding (medium): send the documented
                // request headers (docs/api.md §1.1-1.2) on the success
                // path, not just an unlabeled body — `Content-Type:
                // application/x-protobuf` for OTLP, plus `Content-Encoding:
                // snappy` for remote-write.
                req.content_type = Some("application/x-protobuf");
                if is_remote_write {
                    req.headers.push(("content-encoding", "snappy".to_string()));
                }
                req.body = body_for(spec.path);
                req
            }
        };
        if let Some(value) = header {
            req.headers.push(("x-pulsus-async", value.to_string()));
        }
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(res.status, *expect_status, "{ctx}: status");
        assert_ingest_success_envelope(spec, &res, &ctx);
    }

    // OTLP content-negotiation, OTLP-only (issue #76 — the conformance FLIP
    // of #36's deferred "reject-or-ignore under application/json" question).
    // `ingest/http.rs` now forks on `Content-Type`: `application/json` selects
    // the OTLP/JSON decode path, everything else stays protobuf. Two pinned
    // cells replace the prior "Content-Type ignored, protobuf-under-json → 200"
    // assertion the #36 adjudication explicitly deferred here:
    //   (a) a valid OTLP/JSON body + `application/json` → the ordinary success
    //       envelope (JSON is a first-class second encoding);
    //   (b) a protobuf body + `application/json` → 400 / google.rpc.Status.code
    //       == 3 (now undecodable as JSON — negotiation is real, not ignored).
    //
    // Skipped for the empty-body family: remote-write ignores Content-Type
    // entirely (its own always-snappy path), the Loki push receiver (issue
    // #77) negotiates on it with its own JSON grammar, and the Zipkin v2 JSON
    // receiver (issue #75) always decodes JSON (Content-Type is not a fork
    // discriminator) — all pinned by the `ingest/http.rs` handler tests +
    // `LOKI_PUSH_CASES`/`ZIPKIN_CASES` instead.
    if !is_empty_body && !is_profile {
        let json_body_for = |path: &str| -> Vec<u8> {
            match path {
                "/v1/logs" => valid_otlp_logs_json_body(),
                "/v1/metrics" => valid_otlp_metrics_json_body(),
                "/v1/traces" => valid_otlp_traces_json_body(),
                "/v1development/profiles" => valid_otlp_profiles_json_body(),
                other => panic!("no OTLP/JSON body builder registered for ingest route {other}"),
            }
        };

        // (a) valid OTLP/JSON body under application/json → success.
        let ctx = format!(
            "[{spawn}] POST {} case=otlp-json-body-negotiated-success",
            spec.path
        );
        let mut req = manifest::Req::new("POST", spec.path);
        req.content_type = Some("application/json");
        req.body = json_body_for(spec.path);
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status, spec.success_status,
            "{ctx}: a valid OTLP/JSON body under Content-Type: application/json must succeed"
        );
        assert_ingest_success_envelope(spec, &res, &ctx);

        // (b) protobuf body under application/json → 400 / code 3 (the flip:
        // content negotiation now routes it to the JSON decoder, which rejects
        // it — this exact body used to be pinned as a 200).
        let ctx = format!(
            "[{spawn}] POST {} case=protobuf-body-under-json-now-400",
            spec.path
        );
        let mut req = manifest::Req::new("POST", spec.path);
        req.content_type = Some("application/json");
        req.body = body_for(spec.path);
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status, 400,
            "{ctx}: a protobuf body under Content-Type: application/json is now undecodable-as-JSON \
             (the #76 conformance flip)"
        );
        if spec.path == "/v1development/profiles" {
            // The reference's plain text for a JSON body that does not decode.
            assert_eq!(
                res.content_type(),
                Some("text/plain; charset=utf-8"),
                "{ctx}: error content-type"
            );
            assert_eq!(
                String::from_utf8_lossy(&res.body),
                "Failed to parse JSON request\n",
                "{ctx}"
            );
        } else {
            assert_eq!(
                res.content_type(),
                Some("application/x-protobuf"),
                "{ctx}: OTLP error content-type"
            );
            let status = Status::decode(res.body.as_slice())
                .unwrap_or_else(|e| panic!("{ctx}: invalid google.rpc.Status protobuf: {e}"));
            assert_eq!(
                status.code, 3,
                "{ctx}: google.rpc.Status.code (INVALID_ARGUMENT)"
            );
        }
    }

    let ctx = format!(
        "[{spawn}] {} {} case=undocumented-method-405",
        undocumented_method(spec),
        spec.path
    );
    let undocumented = manifest::Req::new(undocumented_method(spec), spec.path.to_string());
    let res =
        raw_request(port, &undocumented).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_405_with_allow(&res, &ctx, spec.methods);

    let ctx = format!("[{spawn}] GET {} case=sibling-nonexistent-404", spec.path);
    let sibling = format!("{}-conformance-nonexistent", spec.path);
    let res = get(port, &sibling, &ctx);
    assert_404_empty(&res, &ctx);

    for case in spec.cases {
        run_case(port, spec, case, spawn);
    }
}

/// `Accept-Encoding: identity` vs `gzip` byte-identity (edge case 4): the
/// global `CompressionLayer` must never alter decoded bytes. Run against a
/// representative subset (one JSON ops route, `/metrics`, one
/// `LogsQuery` route, one `PromApi` route) — every mounted route's body is
/// encoded through the exact same global layer, so this is not a per-route
/// property; the plan calls for "at least one JSON and one `/metrics`
/// body".
fn assert_gzip_identity(port: u16, path: &str, query: &str, spawn: &str) {
    // Round-10 finding (medium): the full `[spawn] METHOD path case
    // variant` cell identifier, per leg.
    let ctx_id = format!("[{spawn}] GET {path} case=gzip-identity leg=identity");
    let ctx_gz = format!("[{spawn}] GET {path} case=gzip-identity leg=gzip");
    let mut req = manifest::Req::new("GET", path.to_string());
    req.query = query.to_string();
    // Round-8 finding (medium): the identity leg requests `identity`
    // explicitly and asserts no Content-Encoding came back — an
    // always-gzip server (unsolicited compression) now fails this leg
    // rather than being transparently decoded and passing.
    req.headers
        .push(("accept-encoding", "identity".to_string()));
    let identity = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx_id}: must be reachable"));
    assert!(
        !identity.headers.contains_key("content-encoding"),
        "{ctx_id}: must carry no Content-Encoding header, got {:?}",
        identity.headers.get("content-encoding")
    );
    req.headers.pop();
    req.headers.push(("accept-encoding", "gzip".to_string()));
    let gz = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx_gz}: must be reachable"));
    assert_eq!(
        gz.headers.get("content-encoding").map(String::as_str),
        Some("gzip"),
        "{ctx_gz}: must actually negotiate gzip for this assertion to be meaningful"
    );
    // Round-7 finding (medium): status + Content-Type equality, not just
    // body identity — gzip negotiation must never change either.
    assert_eq!(identity.status, 200, "{ctx_id}: status");
    assert_eq!(
        gz.status, identity.status,
        "{ctx_gz}: status must equal the identity leg's"
    );
    assert_eq!(
        gz.content_type(),
        identity.content_type(),
        "{ctx_gz}: Content-Type must equal the identity leg's"
    );
    assert_eq!(
        gz.body, identity.body,
        "{ctx_gz}: gzip-decoded body must be byte-identical to the identity response"
    );
}

/// `/metrics`'s own gzip-identity leg. **Two scrapes, but nothing is
/// compared BETWEEN them** (issue #447).
///
/// `assert_gzip_identity`'s shape — scrape identity, scrape gzip, require
/// the two decoded bodies to be equal — cannot work here, because
/// `ops::metrics_handler` bridges the label cache's *live* counters and
/// gauges into the response on every single scrape (`ops.rs`'s own doc
/// comment). `pulsus_label_cache_age_ms` moves between two back-to-back
/// requests by design, and so, per the exporter's label-set registration
/// order, can the ordering of the labelled
/// `pulsus_label_cache_misses_total{reason=...}` series. Filtering the one
/// gauge name out and sorting the lines was the previous shape, and it is
/// fragile by construction: ANY second value that starts moving fails it.
/// It flaked on PR #446, on a change touching no metrics code.
///
/// **The flake was only ever in the body comparison, so only the body
/// comparison changes.** The headers of two scrapes do not race, so both
/// legs keep their own header cells, each asserted against its own
/// response and never against the other's:
///
/// * the identity leg carries NO `Content-Encoding` — a per-route cell,
///   and the matrix exists precisely to catch a route that stops going
///   through the global `CompressionLayer` (`middleware.rs:26`), which is
///   something the other routes' passing legs cannot show;
/// * the gzip leg negotiates gzip and says so;
/// * status and Content-Type on both.
///
/// The body equality then comes from ONE response gzipped locally rather
/// than from the two scrapes, which is what removes the race and with it
/// the need for any filter. That still reaches the compression layer:
/// `raw_request`'s `GzDecoder` checks the gzip stream's trailing CRC32 and
/// ISIZE, so corruption on the wire fails the gzip leg outright rather
/// than quietly, and the round trip proves this body — exposition text,
/// far more repetitive than the JSON the other routes return — survives
/// deflate byte-for-byte.
fn assert_gzip_identity_metrics(port: u16, spawn: &str) {
    // Round-10 finding (medium): full cell identifiers, per leg.
    let ctx_id = format!("[{spawn}] GET /metrics case=gzip-identity leg=identity");
    let ctx_gz = format!("[{spawn}] GET /metrics case=gzip-identity leg=gzip");
    let mut req = manifest::Req::new("GET", "/metrics".to_string());
    // Round-8 finding (medium): explicit `identity` + Content-Encoding
    // absence, same as `assert_gzip_identity`. Its BODY is deliberately
    // never read — that comparison is what raced.
    req.headers
        .push(("accept-encoding", "identity".to_string()));
    let identity = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx_id}: must be reachable"));
    assert!(
        !identity.headers.contains_key("content-encoding"),
        "{ctx_id}: must carry no Content-Encoding header, got {:?}",
        identity.headers.get("content-encoding")
    );
    // Round-7 finding (medium): status + Content-Type, not just the body.
    assert_eq!(identity.status, 200, "{ctx_id}: status");
    assert_eq!(
        identity.content_type(),
        Some("text/plain; version=0.0.4"),
        "{ctx_id}: Content-Type (`ops.rs:129`)"
    );

    req.headers.pop();
    req.headers.push(("accept-encoding", "gzip".to_string()));
    let gz = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx_gz}: must be reachable"));
    assert_eq!(
        gz.headers.get("content-encoding").map(String::as_str),
        Some("gzip"),
        "{ctx_gz}: must actually negotiate gzip for this assertion to be meaningful"
    );
    assert_eq!(gz.status, 200, "{ctx_gz}: status");
    assert_eq!(
        gz.content_type(),
        Some("text/plain; version=0.0.4"),
        "{ctx_gz}: Content-Type under gzip negotiation (`ops.rs:129`)"
    );

    // ONE body, round-tripped: no second scrape enters this assertion.
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(&gz.body)
        .unwrap_or_else(|e| panic!("{ctx_gz}: gzip encode: {e}"));
    let recompressed = encoder
        .finish()
        .unwrap_or_else(|e| panic!("{ctx_gz}: gzip finish: {e}"));
    let mut round_tripped = Vec::new();
    GzDecoder::new(&recompressed[..])
        .read_to_end(&mut round_tripped)
        .unwrap_or_else(|e| panic!("{ctx_gz}: gzip decode: {e}"));
    assert_eq!(
        round_tripped, gz.body,
        "{ctx_gz}: the scraped body must survive a gzip round trip byte-for-byte"
    );
}

fn base64_encode(input: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied();
        let b2 = chunk.get(2).copied();
        let number =
            (u32::from(b0) << 16) | (u32::from(b1.unwrap_or(0)) << 8) | u32::from(b2.unwrap_or(0));
        out.push(CHARS[((number >> 18) & 0x3F) as usize] as char);
        out.push(CHARS[((number >> 12) & 0x3F) as usize] as char);
        out.push(if b1.is_some() {
            CHARS[((number >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if b2.is_some() {
            CHARS[(number & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

// ---------------------------------------------------------------------
// Spawn 1: mode=all, auth off, compat on — the full mounted surface.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn all_mode_auth_off_compat_on_full_matrix() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_180;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_full");
    let _guard = spawn_ready(port, db, &[("PULSUS_COMPAT_ENDPOINTS", "true")]);

    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted {
            continue;
        }
        match spec.surface {
            Surface::Ingest => assert_ingest_route(port, spec, "spawn=all,auth=off,compat=on"),
            Surface::OtlpGrpc => assert_otlp_grpc_route(port, spec, "spawn=all,auth=off,compat=on"),
            Surface::TracesFetch => {
                assert_traces_fetch_route(port, spec, "spawn=all,auth=off,compat=on")
            }
            Surface::TracesFetchV2 => {
                assert_traces_fetch_v2_route(port, spec, "spawn=all,auth=off,compat=on")
            }
            Surface::LogsTail => assert_tail_route(port, spec, "spawn=all,auth=off,compat=on"),
            // Issue #746: the admin variables are unset in this spawn, so
            // the default pair opens the admin routes.
            Surface::Admin => {
                assert_default_admin_pair(port, spec, "spawn=all,auth=off,compat=on", &[])
            }
            _ => assert_full_route_matrix(port, spec, "spawn=all,auth=off,compat=on"),
        }
    }

    let spawn = "spawn=all,auth=off,compat=on";
    assert_gzip_identity(port, "/buildinfo", "", spawn);
    assert_gzip_identity(
        port,
        "/api/logs/v1/query_range",
        "query=%7Bservice_name%3D%22checkout%22%7D",
        spawn,
    );
    assert_gzip_identity(port, "/api/v1/query", "query=up", spawn);
    assert_gzip_identity_metrics(port, spawn);
    assert_no_request_was_miscounted(port, spawn);
}

/// Issue #990: of all requests of this spawn, none ended with memory left on
/// its count, or with more freed for it than it allocated.
fn assert_no_request_was_miscounted(port: u16, spawn: &str) {
    // A tail's work ends a moment after its client has left, and the check
    // tells the count at least every 100 ms.
    std::thread::sleep(Duration::from_secs(2));
    let ctx = format!("[{spawn}] miscounted requests");
    let answer = get(port, "/metrics", &ctx);
    let text = String::from_utf8_lossy(&answer.body);
    let told = |name: &str| text.lines().find_map(|line| line.strip_prefix(name));
    let miscounted = told("pulsus_memory_miscounted_requests_total ");
    let most = told("pulsus_memory_most_miscounted_bytes ");
    assert_eq!(
        miscounted,
        Some("0"),
        "{ctx}, the furthest by {most:?} bytes"
    );
}

// ---------------------------------------------------------------------
// Spawn 2: mode=all, auth on — the 401 perimeter.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn all_mode_auth_on_perimeter() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_181;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_auth");
    let _guard = spawn_ready(
        port,
        db,
        &[
            ("PULSUS_COMPAT_ENDPOINTS", "true"),
            ("PULSUS_AUTH_USER", "alice"),
            ("PULSUS_AUTH_PASSWORD", "hunter2"),
        ],
    );

    let valid = format!("Basic {}", base64_encode(b"alice:hunter2"));
    let invalid = format!("Basic {}", base64_encode(b"alice:wrong"));

    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted {
            continue;
        }
        let method = spec.methods[0];
        let is_ingest = spec.surface == Surface::Ingest;
        let mut req = if spec.surface == Surface::OtlpGrpc {
            grpc_request(spec.path)
        } else if let Some(request) = profile_ingest_request(spec.path) {
            request
        } else if is_ingest {
            let mut request = manifest::Req::new("POST", spec.path);
            request.content_type = Some("application/x-protobuf");
            if spec.path == "/api/v1/write" {
                request
                    .headers
                    .push(("content-encoding", "snappy".to_string()));
            }
            request.body = match spec.path {
                "/v1/logs" => valid_otlp_logs_body(),
                "/v1/metrics" => valid_otlp_metrics_body(),
                "/v1/traces" => valid_otlp_traces_body(),
                "/v1development/profiles" => valid_otlp_profiles_body(),
                "/api/v1/write" => valid_remote_write_body(),
                "/loki/api/v1/push" => valid_loki_push_body(),
                "/api/v2/spans" | "/tempo/spans" => valid_zipkin_body(),
                other => panic!("no valid-body builder for {other}"),
            };
            request
        } else {
            valid_request(spec, method)
        };

        // No credentials: `/ready`/`/metrics` (OpsPublic) never gate on
        // auth (exact documented success status, not just "not 401");
        // every other mounted route (including data-plane routes that are
        // otherwise unreachable under other spawns) is exactly `401` with
        // the pinned auth-failure envelope — the perimeter never leaks
        // path existence.
        let spawn = "spawn=all,auth=on,compat=on";
        // Issue #746: the admin variables are unset in this spawn, so the
        // default pair, and not the data-plane pair, opens an admin route.
        if spec.surface == Surface::Admin {
            assert_default_admin_pair(port, spec, spawn, &[&valid, &invalid]);
            continue;
        }
        let ctx = format!(
            "[{spawn}] {} {} case=auth creds=none",
            req.method, spec.path
        );
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        if spec.surface == Surface::OpsPublic {
            assert_eq!(
                res.status, spec.success_status,
                "{ctx}: ops-public must never require auth"
            );
            assert_success_envelope(spec, &res, &ctx);
            continue;
        }
        assert_auth_refusal(spec, &res, &ctx);

        let ctx = format!(
            "[{spawn}] {} {} case=auth creds=wrong",
            req.method, spec.path
        );
        req.headers.push(("authorization", invalid.clone()));
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_auth_refusal(spec, &res, &ctx);

        let ctx = format!(
            "[{spawn}] {} {} case=auth creds=valid",
            req.method, spec.path
        );
        req.headers.pop();
        req.headers.push(("authorization", valid.clone()));
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status,
            spec.success_status,
            "{ctx}: valid credentials must reach the exact documented success status (body: {:?})",
            String::from_utf8_lossy(&res.body)
        );
        if spec.surface == Surface::OtlpGrpc {
            assert_eq!(res.header("grpc-status"), Some("3"), "{ctx}: grpc-status");
        } else if is_ingest {
            assert_ingest_success_envelope(spec, &res, &ctx);
        } else {
            assert_success_envelope(spec, &res, &ctx);
        }
    }

    // Perimeter uniformity (edge case 2): an unauthenticated request to a
    // totally nonexistent path is indistinguishable from one to a real
    // (but not-yet-authenticated) path — both carry the exact same `401`
    // envelope, never a path-existence oracle via 404-before-401.
    let ctx = "[spawn=all,auth=on,compat=on] GET /totally-bogus-conformance-path case=auth \
               creds=none (perimeter uniformity)";
    let res = get(port, "/totally-bogus-conformance-path", ctx);
    assert_401_unauthorized(&res, ctx);
}

// ---------------------------------------------------------------------
// Spawn 2b (issue #746, B14): both pairs set — the admin pair opens every
// admin route and nothing else; the data-plane pair opens no admin route.
// ---------------------------------------------------------------------

/// The admin JSON API's `401`: the JSON error body, `application/json`,
/// `WWW-Authenticate: Basic`.
fn assert_401_admin_json(res: &RawResponse, ctx: &str) {
    assert_eq!(res.status, 401, "{ctx}: status");
    assert_eq!(
        res.headers.get("www-authenticate").map(String::as_str),
        Some("Basic"),
        "{ctx}: WWW-Authenticate header"
    );
    assert_eq!(
        res.content_type(),
        Some("application/json"),
        "{ctx}: content-type"
    );
    assert_eq!(
        String::from_utf8_lossy(&res.body),
        r#"{"errors":[{"field":null,"message":"unauthorized"}]}"#,
        "{ctx}: body"
    );
}

/// Issue #746 (owner, 2026-10-28): with neither admin variable set an admin
/// route is mounted behind the default pair `admin` / `admin`. No
/// credentials, and each of `others`, get the admin `401`; the default pair
/// reaches the documented success status.
fn assert_default_admin_pair(port: u16, spec: &RouteSpec, spawn: &str, others: &[&String]) {
    let is_api = spec.path.starts_with("/admin/api/v1/");
    let method = spec.methods[0].as_str();
    let mut refused: Vec<(&str, Option<&String>)> = vec![("none", None)];
    refused.extend(others.iter().map(|c| ("other", Some(*c))));
    for (label, creds) in refused {
        let ctx = format!(
            "[{spawn}] {method} {} case=admin-default creds={label}",
            spec.path
        );
        let mut req = admin_request(spec);
        if let Some(value) = creds {
            req.headers.push(("authorization", value.clone()));
        }
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        if is_api {
            assert_401_admin_json(&res, &ctx);
        } else {
            assert_401_unauthorized(&res, &ctx);
        }
    }
    let ctx = format!(
        "[{spawn}] {method} {} case=admin-default creds=admin:admin",
        spec.path
    );
    let mut req = admin_request(spec);
    req.headers.push((
        "authorization",
        format!("Basic {}", base64_encode(b"admin:admin")),
    ));
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        spec.success_status,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    assert_success_envelope(spec, &res, &ctx);
}

/// The valid request for an admin route: its first method, with
/// `base_query` as a form body, or as a JSON body on the API.
fn admin_request(spec: &RouteSpec) -> manifest::Req {
    let method = spec.methods[0];
    let mut req = valid_request(spec, method);
    if method == Method::Post && spec.path.starts_with("/admin/api/v1/") {
        req.content_type = Some("application/json");
    }
    req
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_pair_gates_every_admin_route() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_137;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_admin");
    let _guard = spawn_ready(
        port,
        db,
        &[
            ("PULSUS_AUTH_USER", "alice"),
            ("PULSUS_AUTH_PASSWORD", "hunter2"),
            ("PULSUS_ADMIN_USER", "root"),
            ("PULSUS_ADMIN_PASSWORD", "toor"),
        ],
    );
    let spawn = "spawn=all,auth=on,admin=on";
    let data_plane = format!("Basic {}", base64_encode(b"alice:hunter2"));
    let admin = format!("Basic {}", base64_encode(b"root:toor"));

    let mut admin_routes = 0;
    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted || spec.gate != Gate::AdminPair {
            continue;
        }
        admin_routes += 1;
        let is_api = spec.path.starts_with("/admin/api/v1/");
        let method = spec.methods[0].as_str();
        for (label, creds) in [("none", None), ("data-plane", Some(&data_plane))] {
            let ctx = format!("[{spawn}] {method} {} case=admin creds={label}", spec.path);
            let mut req = admin_request(spec);
            if let Some(value) = creds {
                req.headers.push(("authorization", value.clone()));
            }
            let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
            if is_api {
                assert_401_admin_json(&res, &ctx);
            } else {
                assert_401_unauthorized(&res, &ctx);
            }
        }
        let ctx = format!("[{spawn}] {method} {} case=admin creds=admin", spec.path);
        let mut req = admin_request(spec);
        req.headers.push(("authorization", admin.clone()));
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_eq!(
            res.status,
            spec.success_status,
            "{ctx}: status (body: {:?})",
            String::from_utf8_lossy(&res.body)
        );
        assert_success_envelope(spec, &res, &ctx);
    }
    assert_eq!(admin_routes, 13, "the manifest's admin routes");

    // The admin pair opens nothing else.
    let ctx = format!("[{spawn}] GET /config case=admin creds=admin");
    let mut req = manifest::Req::new("GET", "/config");
    req.headers.push(("authorization", admin.clone()));
    let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_401_unauthorized(&res, &ctx);
}

// ---------------------------------------------------------------------
// Spawn 3: mode=all, compat off — `/loki/*` 404s.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn all_mode_compat_off_alias_404() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_182;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_compat_off");
    let _guard = spawn_ready(port, db, &[]); // PULSUS_COMPAT_ENDPOINTS unset => false.

    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted
            || !matches!(spec.gate, Gate::CompatAndReader | Gate::CompatAndWriter)
        {
            continue;
        }
        // The push receiver (issue #77) is POST-only: probe it with POST so
        // its 404 proves the route is genuinely absent (flag off), not a
        // method mismatch on a mounted route.
        if spec.surface == Surface::Ingest {
            let ctx = format!(
                "[spawn=all,auth=off,compat=off] POST {} case=compat-flag-off-404",
                spec.path
            );
            let req = profile_ingest_request(spec.path).unwrap_or_else(|| {
                let mut req = manifest::Req::new("POST", spec.path);
                req.content_type = Some("application/x-protobuf");
                req.body = valid_loki_push_body();
                req
            });
            let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
            assert_404_empty(&res, &ctx);
            continue;
        }
        let ctx = format!(
            "[spawn=all,auth=off,compat=off] GET {} case=compat-flag-off-404",
            spec.path
        );
        let res = get(port, &resolve_path(spec.path), &ctx);
        assert_404_empty(&res, &ctx);
    }
}

// ---------------------------------------------------------------------
// Spawn 4: mode=writer, compat flag ON — every ReaderMode/CompatAndReader
// route still 404s (pins that the compat flag alone never mounts aliases
// without Reader mode); ops + ingest stay live.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn writer_only_mode_reader_routes_404() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_183;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_writer_only");
    // Review round-3 finding (medium): `PULSUS_COMPAT_ENDPOINTS=true` here
    // too, not just mode=writer — pins the actual gating interaction
    // (verified by reading `compat.rs::apply_aliases`: it checks
    // `modes::mounted(cfg).contains(&Subsystem::Reader)` unconditionally,
    // *in addition to* the flag, so the alias never mounts writer-side
    // regardless of the flag) rather than only ever exercising the
    // flag-off case, which would miss a regression that mounted aliases
    // whenever the flag is true, independent of mode.
    let _guard = spawn_ready(
        port,
        db,
        &[
            ("PULSUS_MODE", "writer"),
            ("PULSUS_COMPAT_ENDPOINTS", "true"),
        ],
    );

    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted {
            continue;
        }
        let spawn = "spawn=writer-only,compat=on";
        match spec.gate {
            Gate::ReaderMode | Gate::CompatAndReader => {
                let ctx = format!("[{spawn}] GET {} case=out-of-mode-404", spec.path);
                let res = get(port, &resolve_path(spec.path), &ctx);
                assert_404_empty(&res, &ctx);
            }
            Gate::Always => {
                let ctx = format!("[{spawn}] GET {} case=ops-stays-live", spec.path);
                let res = get(port, &resolve_path(spec.path), &ctx);
                assert_eq!(
                    res.status, spec.success_status,
                    "{ctx}: ops routes must stay live at their exact documented status in \
                     writer-only mode"
                );
                assert_success_envelope(spec, &res, &ctx);
            }
            Gate::WriterMode if matches!(spec.surface, Surface::DeliveryApi(_)) => {
                assert_full_route_matrix(port, spec, spawn)
            }
            Gate::WriterMode => assert_ingest_route(port, spec, spawn),
            // Issue #77: writer role + compat flag ON is exactly the
            // condition that mounts the Loki push receiver — the POSITIVE
            // assertion that distinguishes `CompatAndWriter` from
            // `CompatAndReader` (which stays 404 here, no Reader role).
            Gate::CompatAndWriter => assert_ingest_route(port, spec, spawn),
            // Issue #746: the admin variables are unset in this spawn.
            Gate::AdminPair => assert_default_admin_pair(port, spec, spawn, &[]),
        }
    }
}

// ---------------------------------------------------------------------
// Spawn 5: mode=reader — every WriterMode (ingest) route 404s; ops +
// reader routes stay live.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn reader_only_mode_writer_routes_404() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_184;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_reader_only");
    let _guard = spawn_ready(port, db, &[("PULSUS_MODE", "reader")]);

    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted {
            continue;
        }
        let spawn = "spawn=reader-only";
        match spec.gate {
            Gate::WriterMode if spec.surface == Surface::OtlpGrpc => {
                let ctx = format!("[{spawn}] POST {} case=out-of-mode-404", spec.path);
                let res = raw_request(port, &grpc_request(spec.path))
                    .unwrap_or_else(|| panic!("{ctx}: must be reachable"));
                assert_404_empty(&res, &ctx);
            }
            Gate::WriterMode if matches!(spec.surface, Surface::DeliveryApi(_)) => {
                for &method in spec.methods {
                    let ctx = format!(
                        "[{spawn}] {} {} case=out-of-mode-404",
                        method.as_str(),
                        spec.path
                    );
                    let res = raw_request(port, &valid_request(spec, method))
                        .unwrap_or_else(|| panic!("{ctx}: must be reachable"));
                    assert_404_empty(&res, &ctx);
                }
            }
            Gate::WriterMode if profile_ingest_request(spec.path).is_some() => {
                let ctx = format!("[{spawn}] POST {} case=out-of-mode-404", spec.path);
                let req = profile_ingest_request(spec.path).expect("a profile route");
                let res =
                    raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
                assert_404_empty(&res, &ctx);
            }
            Gate::WriterMode => {
                let ctx = format!("[{spawn}] POST {} case=out-of-mode-404", spec.path);
                let mut req = manifest::Req::new("POST", spec.path);
                req.content_type = Some("application/x-protobuf");
                if spec.path == "/api/v1/write" {
                    req.headers.push(("content-encoding", "snappy".to_string()));
                }
                req.body = match spec.path {
                    "/v1/logs" => valid_otlp_logs_body(),
                    "/v1/metrics" => valid_otlp_metrics_body(),
                    "/v1/traces" => valid_otlp_traces_body(),
                    "/v1development/profiles" => valid_otlp_profiles_body(),
                    "/api/v1/write" => valid_remote_write_body(),
                    other => panic!("no valid-body builder for {other}"),
                };
                let res =
                    raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
                assert_404_empty(&res, &ctx);
            }
            Gate::Always => {
                let ctx = format!("[{spawn}] GET {} case=ops-stays-live", spec.path);
                let res = get(port, &resolve_path(spec.path), &ctx);
                assert_eq!(
                    res.status, spec.success_status,
                    "{ctx}: ops routes must stay live at their exact documented status in \
                     reader-only mode"
                );
                assert_success_envelope(spec, &res, &ctx);
            }
            // `CompatAndReader` needs `PULSUS_COMPAT_ENDPOINTS=true` too
            // (unset here, matches `Config::default()`) — covered by
            // `all_mode_compat_off_alias_404`'s flag-only isolation and
            // `writer_only_mode_reader_routes_404`'s mode-only isolation;
            // skip here to avoid asserting two conflated preconditions in
            // one spawn.
            Gate::CompatAndReader => {}
            // Likewise `CompatAndWriter` (issue #77): compat is off in this
            // spawn AND the Writer role is absent, so both preconditions
            // fail at once — the isolated proofs live in
            // `reader_only_mode_compat_on_writer_compat_route_404` (flag on,
            // Writer role still absent) and spawn 3 (flag off).
            Gate::CompatAndWriter => {}
            // Issue #746: the admin variables are unset in this spawn.
            Gate::AdminPair => assert_default_admin_pair(port, spec, spawn, &[]),
            Gate::ReaderMode => {
                let method = spec.methods[0];
                let ctx = format!(
                    "[{spawn}] {} {} case=in-mode-success",
                    method.as_str(),
                    spec.path
                );
                let req = valid_request(spec, method);
                let res =
                    raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
                assert_eq!(
                    res.status, spec.success_status,
                    "{ctx}: must reach its documented success status in reader-only mode"
                );
                assert_success_envelope(spec, &res, &ctx);
            }
        }
    }
}

// ---------------------------------------------------------------------
// Spawn 5b (issue #77 delta 3): mode=reader + compat flag ON — the Loki
// push receiver (`CompatAndWriter`) STILL 404s. The dedicated negative that
// isolates the writer-role requirement: unlike spawn 5 (flag off) and spawn
// 3 (flag off, all-mode), here the flag IS on, so a 404 proves the flag
// alone never mounts the writer-side push route without the Writer role —
// completing the "mounted iff (Writer role AND compat flag)" matrix
// alongside spawn 4's positive mount.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn reader_only_mode_compat_on_writer_compat_route_404() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_188;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_reader_compat_on");
    let _guard = spawn_ready(
        port,
        db,
        &[
            ("PULSUS_MODE", "reader"),
            ("PULSUS_COMPAT_ENDPOINTS", "true"),
        ],
    );

    let mut any = false;
    for spec in route_manifest() {
        if spec.status != RouteStatus::Mounted || spec.gate != Gate::CompatAndWriter {
            continue;
        }
        any = true;
        let ctx = format!(
            "[spawn=reader-only,compat=on] POST {} case=writer-role-absent-404",
            spec.path
        );
        let mut req = manifest::Req::new("POST", spec.path);
        req.content_type = Some("application/x-protobuf");
        req.body = valid_loki_push_body();
        let res = raw_request(port, &req).unwrap_or_else(|| panic!("{ctx}: must be reachable"));
        assert_404_empty(&res, &ctx);
    }
    assert!(
        any,
        "manifest must carry at least one Gate::CompatAndWriter route for this spawn to isolate"
    );
}

// ---------------------------------------------------------------------
// Spawn 6: PULSUS_LOGQL_SCAN_BUDGET_BYTES=1 — the live `422
// query_too_broad` case (code-review round-1 finding: `scan_budget_bytes`
// is configurable — see this module's doc comment).
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn logql_scan_budget_query_too_broad_live_case() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_185;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_query_too_broad");
    let _guard = spawn_ready(port, db, &[("PULSUS_LOGQL_SCAN_BUDGET_BYTES", "1")]);

    // Minimal seed (one stream, one sample — mirrors `logs_api_live.rs`'s
    // own direct-`ChClient`-insert idiom, trimmed to the smallest amount
    // that still exercises a real ClickHouse read): any actual row read
    // exceeds the 1-byte budget above.
    let client = ChClient::new(ChConnConfig {
        server: ch_host(),
        http_port: ch_http_port_num(),
        database: db.to_string(),
        proto: ChProto::Http,
        pool_size: 4,
        query_timeout: Duration::from_secs(20),
        ..ChConnConfig::default()
    })
    .await
    .expect("connect data client");

    let now_ns = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("now fits in i64 nanoseconds");

    // Issue #603: the fixture seeds `log_landing`, not the targets. Every
    // logs table this request reads through — `log_streams_idx` for stage 1
    // and `log_samples` for the samples read — is maintained by materialized
    // view off the landing table now, so an insert into a target directly
    // leaves the index the request resolves through empty. Kind 1 is the
    // stream registration (`log_streams` + `log_streams_idx`), kind 0 the
    // line (`log_samples` + the rollup).
    client
        .execute(
            &format!(
                "INSERT INTO {db}.log_landing \
                 (received_ms, kind, service, fingerprint, timestamp_ns, severity, body, \
                  structured_metadata, month, labels, updated_ns, pattern, pattern_count) \
                 VALUES (intDiv({now_ns}, 1000000), 1, 'checkout', 1, 0, 0, '', '', \
                 toStartOfMonth(fromUnixTimestamp64Nano(toInt64({now_ns}))), \
                 '{{\"service_name\":\"checkout\"}}', 0, '', 0), \
                 (intDiv({now_ns}, 1000000), 0, 'checkout', 1, {now_ns}, 0, 'hello', '', \
                 toDate(0), '', 0, '', 0)"
            ),
            &QuerySettings::new(),
            Idempotency::Idempotent,
        )
        .await
        .expect("seed log_landing");

    let res = get(
        port,
        "/api/logs/v1/query_range?query=%7Bservice_name%3D%22checkout%22%7D",
        "[spawn=all,scan-budget=1B] GET /api/logs/v1/query_range case=query_too_broad-422",
    );
    assert_eq!(
        res.status,
        422,
        "[spawn=all,scan-budget=1B] GET /api/logs/v1/query_range case=query_too_broad-422: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    // Issue #264: the LogQL surface's 422 is a bare `text/plain` body
    // like every other error on it — the status carries the whole
    // classification now.
    assert_case_envelope(
        &res,
        &ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
        "[spawn=all,scan-budget=1B] GET /api/logs/v1/query_range case=query_too_broad-422",
    );
}

// ---------------------------------------------------------------------
// Issue #74 (M6-11): tail slot exhaustion — with
// PULSUS_TAIL_MAX_CONNECTIONS=1, one held tail connection makes the next
// handshake a pre-upgrade `429`, and releasing the
// slot (closing the first connection) restores a `101`.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn tail_slot_exhaustion_returns_429_before_the_upgrade() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_187;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_tail_slots");
    let _guard = spawn_ready(port, db, &[("PULSUS_TAIL_MAX_CONNECTIONS", "1")]);

    let target = "/api/logs/v1/tail?query=%7Bservice_name%3D%22checkout%22%7D";
    let spawn = "spawn=all,tail-slots=1";

    let ctx = format!("[{spawn}] GET /api/logs/v1/tail case=first-connection-101");
    let (res, held) = ws_attempt(port, target, &ctx);
    assert_eq!(res.status, 101, "{ctx}: status");
    let held = held.unwrap_or_else(|| panic!("{ctx}: upgraded stream"));

    let ctx = format!("[{spawn}] GET /api/logs/v1/tail case=slot-exhausted-429");
    let (res, stream) = ws_attempt(port, target, &ctx);
    assert!(stream.is_none(), "{ctx}: must not upgrade");
    assert_eq!(
        res.status,
        429,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    assert_case_envelope(
        &res,
        &ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
        &ctx,
    );

    // Releasing the held connection frees its owned permit: the next
    // handshake upgrades again (bounded retry — permit release runs
    // asynchronously after the socket drops).
    drop(held);
    let ctx = format!("[{spawn}] GET /api/logs/v1/tail case=slot-released-101");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (res, stream) = ws_attempt(port, target, &ctx);
        if res.status == 101 {
            drop(stream);
            break;
        }
        assert_eq!(
            res.status, 429,
            "{ctx}: only 429 is expected while the slot drains"
        );
        assert!(
            Instant::now() < deadline,
            "{ctx}: the slot must be released once the connection closes"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

// ---------------------------------------------------------------------
// Issue #86 (M6-08d, plan v2 Δ5): the `resultType:"string"` matrix-audit
// row — a top-level PromQL string-literal query on the LIVE /api/v1/query
// route renders the Prometheus string envelope byte-exactly (the request's
// own `time` param stamped as the result timestamp). Zero seed data
// needed: a string query plans with no selectors and touches no tables.
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn prom_query_string_literal_renders_result_type_string_live_case() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_186;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_string_result");
    let _guard = spawn_ready(port, db, &[]);

    let ctx = "[spawn=all] GET /api/v1/query case=string-literal-200";
    let res = get(port, "/api/v1/query?query=%22conformance%22&time=123", ctx);
    assert_eq!(
        res.status,
        200,
        "{ctx}: status (body: {:?})",
        String::from_utf8_lossy(&res.body)
    );
    assert!(
        res.content_type()
            .is_some_and(|ct| ct.starts_with("application/json")),
        "{ctx}: content-type, got {:?}",
        res.content_type()
    );
    assert_eq!(
        String::from_utf8_lossy(&res.body),
        r#"{"status":"success","data":{"resultType":"string","result":[123,"conformance"]}}"#,
        "{ctx}: byte-exact string envelope"
    );
}

// ---------------------------------------------------------------------
// Issue #502: the §8.1 alias bullet said the opposite of what this suite
// asserts, live, on the same four paths.
//
// `Surface::TracesMetrics`'s arm above has asserted the Tempo-native
// `{series, metrics}` body on `/api/metrics/*` since #182, and passed
// every run, while `docs/api.md` §8.1 told a reader the aliases serve a
// Prometheus matrix/vector envelope. Both were green because nothing
// joined them. The two tests below are the join: one reads the bullet,
// one measures the aliases against the canonical routes.
// ---------------------------------------------------------------------

/// The §8.1 **Metrics envelope** bullet. Hermetic — a document read, no
/// spawn — so it runs in the plain workspace test job as well as here.
///
/// Two scopes, because they catch different edits. The bullet line itself
/// must not carry the words at all; the whole document must not carry the
/// **claim**, which is a longer phrase because §4.4 legitimately uses the
/// short one to record that the native body *replaced* a matrix/vector
/// envelope. Asserting the short phrase document-wide would demand the
/// deletion of a true sentence.
#[test]
fn the_alias_bullet_matches_the_body_the_aliases_serve() {
    let api = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/api.md"),
    )
    .expect("read docs/api.md");

    let bullet = api
        .lines()
        .find(|l| l.starts_with("- **Metrics envelope:**"))
        .expect("docs/api.md §8.1 must carry a `Metrics envelope` bullet");

    assert_eq!(
        bullet.matches("matrix/vector envelope").count(),
        0,
        "docs/api.md §8.1's alias bullet must not claim a matrix/vector envelope; \
         §4.4 and this suite's Surface::TracesMetrics arm both say otherwise. Bullet: {bullet:?}"
    );
    assert_eq!(
        api.matches("aliases serve the native Prometheus matrix/vector envelope")
            .count(),
        0,
        "docs/api.md must not carry the retired alias-envelope claim anywhere"
    );
    // The corrected bullet's own content, so a deletion is a failure too
    // rather than a vacuous pass.
    for needle in [
        "byte-identical to `/api/traces/v1/metrics/*` for the same request",
        "`{series, metrics}`",
    ] {
        assert!(
            bullet.contains(needle),
            "docs/api.md §8.1's alias bullet must state {needle:?}. Bullet: {bullet:?}"
        );
    }
}

/// The measurement behind that bullet: each of the four `/api/metrics/*`
/// aliases answers **the same bytes** as the canonical
/// `/api/traces/v1/metrics/*` route it binds.
///
/// Against this suite's empty databases, as everywhere in this file. That
/// is enough to fail if an alias stopped being a pure binding — a
/// different handler answers a different envelope on an empty store just
/// as it does on a full one — and it is not a claim about a populated
/// store.
///
/// The rejecting path is in the comparison on purpose: a binding that only
/// ever answered `200` could be a stub that ignores its query.
#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_aliases_are_byte_identical_to_the_native_routes() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }
    let port = 31_222;
    let db = &pulsus_testkit::test_db("pulsus_api_conformance_it_alias_bytes");
    let _guard = spawn_ready(port, db, &[("PULSUS_COMPAT_ENDPOINTS", "true")]);

    let queries = [
        ("range", manifest::TRACES_METRICS_BASE_QUERY),
        (
            "instant",
            "q=%7B%7D%20%7C%20count_over_time()&start=1700000100&end=1700003700",
        ),
        // `traceql-metrics-fractional-ms-step-rejected`: a 400 the alias
        // must reproduce byte for byte, body included — on `query_range`;
        // the instant route reads no `step` and answers it (issue #601
        // part 2).
        (
            "fractional-step-400",
            "q=%7B%7D%20%7C%20rate()&start=1700000100&end=1700003700&step=1.5ms",
        ),
    ];

    for (leaf, canonical) in [
        ("query_range", "/api/traces/v1/metrics/query_range"),
        ("query", "/api/traces/v1/metrics/query"),
    ] {
        for (case, query) in &queries {
            // The instant query string is the one that belongs to the
            // instant route; the range one carries `step`, which the
            // instant route ignores. Both are run on both routes so the
            // comparison is over the same request, whatever the route
            // does with it.
            let ctx = format!("[alias-identity] {canonical} case={case}");
            let canonical_res = get(port, &format!("{canonical}?{query}"), &ctx);

            for alias in [
                format!("/api/metrics/{leaf}"),
                format!("/tempo/api/metrics/{leaf}"),
            ] {
                let ctx = format!("[alias-identity] {alias} case={case}");
                let alias_res = get(port, &format!("{alias}?{query}"), &ctx);
                assert_eq!(
                    alias_res.status, canonical_res.status,
                    "{ctx}: {alias} must be a pure binding of {canonical} — status"
                );
                assert_eq!(
                    alias_res.content_type(),
                    canonical_res.content_type(),
                    "{ctx}: {alias} must be a pure binding of {canonical} — Content-Type"
                );
                assert_eq!(
                    String::from_utf8_lossy(&alias_res.body),
                    String::from_utf8_lossy(&canonical_res.body),
                    "{ctx}: {alias} must be a pure binding of {canonical} — body bytes"
                );
            }

            if *case == "fractional-step-400" && leaf == "query_range" {
                assert_eq!(
                    canonical_res.status,
                    400,
                    "{ctx}: the fractional-millisecond step is a 400 on both, body {:?}",
                    String::from_utf8_lossy(&canonical_res.body)
                );
            } else {
                assert_eq!(
                    canonical_res.status,
                    200,
                    "{ctx}: status, body {:?}",
                    String::from_utf8_lossy(&canonical_res.body)
                );
                // The envelope the bullet used to deny.
                let json = canonical_res.json(&ctx);
                assert!(
                    json.get("series").is_some() && json["metrics"].is_object(),
                    "{ctx}: the aliases serve §4.4's native {{series, metrics}} body, got {json}"
                );
                assert!(
                    json.get("status").is_none() && json.get("data").is_none(),
                    "{ctx}: never the Prometheus query envelope, got {json}"
                );
            }
        }
    }
}
