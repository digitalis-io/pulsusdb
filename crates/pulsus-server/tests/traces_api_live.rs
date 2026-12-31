//! Live end-to-end tests for `/api/traces/v1/trace/{traceId}[/json]`
//! (issue #55, AC5): spawns the real `pulsusdb` binary against a live
//! ClickHouse (same harness as `prom_api_live.rs`), seeds traces through
//! the *product* ingest path (`POST /v1/traces`, sync), then drives the
//! fetch surface over loopback HTTP — default/`Accept`-negotiated/forced
//! representations, the 406 mapping on a real successful trace, absent/
//! malformed ids, at-least-once dedup, the 16-hex short-id resolution,
//! and byte-identical JSON across permuted insert orders.
//!
//! Issue #61 (T9) adds the seeded byte-identity proof for the eight
//! pure-binding Tempo query aliases
//! (`tempo_query_aliases_are_byte_identical_to_native_on_seeded_data`):
//! alias vs native status + `Content-Type` + body bytes on real traces —
//! negotiated-JSON, protobuf, and forced-JSON trace bodies plus
//! non-empty search/metrics bodies. The spawns set
//! `PULSUS_COMPAT_ENDPOINTS=true` (aliases mounted; native behavior is
//! unaffected — build-time route merging only).
//!
//! Gated behind `PULSUS_TEST_CLICKHOUSE=1`. Run locally:
//!
//! ```text
//! podman run -d --rm --name pulsus-ch-test -p 19123:8123 -p 19000:9000 \
//!     clickhouse/clickhouse-server:26.11.11.13
//! PULSUS_TEST_CLICKHOUSE=1 cargo test -p pulsus-server --test traces_api_live
//! podman rm -f pulsus-ch-test
//! ```
//!
//! Fixed loopback ports are declared inline per test (`let port = 31_1NN;`).
//! That no two live tests anywhere declare the same one is not a
//! convention re-derived by hand any more — `live_port_uniqueness.rs`
//! (hermetic) enumerates every declaration under `crates/*/tests` and
//! fails if two collide.

#[path = "support/live_db.rs"]
mod live_db;
#[path = "support/wire_capture.rs"]
mod wire_capture;

use live_db::ScopedDb;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use futures::StreamExt;
use prost::Message;
use pulsus_clickhouse::{ChClient, QuerySettings, Row};

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::span::SpanKind;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, TracesData};

/// `true` when the gated half of this suite should run. Skips cleanly on a
/// developer machine with no container; **panics** rather than skipping when
/// the gate is absent in a live CI job, so a lost `env:` block reddens the
/// build instead of reporting green (issue #320).
fn should_run() -> bool {
    pulsus_testkit::live_clickhouse_enabled()
}

const PORT: u16 = 31_190;
/// The issue #61 alias byte-identity suite's own spawn (both tests in
/// this binary may run concurrently — distinct ports, distinct
/// throwaway databases).
const ALIAS_PORT: u16 = 31_191;
/// The issue #75 Zipkin shared-span round-trip suite's own spawn.
const ZIPKIN_PORT: u16 = 31_192;
/// The issue #237 ns→seconds wire-byte suite's own spawn.
const ULP_PORT: u16 = 31_193;
/// The issue #458 span-duration wire-field suite's own spawn.
const SPAN_DURATION_PORT: u16 = 31_208;
/// The issue #464 trace-envelope wire suite's own spawn.
const TRACE_ENVELOPE_PORT: u16 = 31_209;
/// The issue #473 search wire-domain suite's own spawn. `31_211` was
/// free when this suite was written and was taken by
/// `logs_api_live.rs` before it merged; `live_port_uniqueness.rs` is
/// what caught the collision and named this replacement.
const WIRE_DOMAIN_PORT: u16 = 31_214;
/// The issue #474 absent-submessage wire suite's own spawn. `31_211` (the
/// plan's first choice) was taken by `logs_api_live.rs` before this
/// branched; `live_port_uniqueness.rs` is what settles it.
const NULLABLE_WIRE_PORT: u16 = 31_215;
/// The issue #477 range-vs-instant cap-probe suite's own spawn. It runs
/// the binary with a cap 1000x below default, so it needs its own port
/// and its own throwaway database or it changes what every other suite in
/// this file sees.
///
/// `31_220` was this suite's first choice and collided with issue #479's
/// `the_matched_span_projection_follows_the_reference_rule`, which took
/// the same value on a branch that merged first: two textually clean
/// branches, one port. `live_port_uniqueness.rs` is what caught it and is
/// what settles it.
const CAP_PROBE_PORT: u16 = 31_221;

/// Issue #502's truncation-signal suite. It needs THREE spawns over ONE
/// store and ONE throwaway database, differing in nothing but their
/// listener port and `PULSUS_TRACEQL_MAX_CANDIDATES`, because that ceiling
/// is process configuration: the plan takes it from the reader config
/// (`crates/pulsus-server/src/traces_api/search.rs:84`) and no search
/// request parameter carries it. Three ceilings rather than two is what
/// makes the trace count TRACK the ceiling — the criterion's own doc
/// comment says why, and names the break that establishes it.
///
/// The suffix is the CEILING each process runs with, not an ordinal:
/// `_ONE` is `1`, `_TWO` is `2`, `_HIGH` is `1000`.
const CEILING_HIGH_PORT: u16 = 31_225;
const CEILING_ONE_PORT: u16 = 31_226;
const CEILING_TWO_PORT: u16 = 31_227;
/// Issue #614: T10, every trace read names its statements.
const REQUEST_ID_PORT: u16 = 31_265;
/// `a_fetch_groups_spans_by_resource` (issue #601 part 4a).
const GROUPED_PORT: u16 = 31_602;
/// `a_trace_of_several_blocks_is_answered_whole` (issue #1120).
const LARGE_TRACE_PORT: u16 = 31_603;

/// Retention for the issue #474 spawn only. The fixture's timestamps are
/// FROZEN at 2023-11-14 so its captured bytes can be committed, and the
/// delete-TTL the schema declares is
/// `min(s + retention_days * 86400, 4294967295)` (docs/schemas.md §4.1) —
/// under a 7-day retention that expiry is in the past, ClickHouse drops
/// the part, and all four fetches answer `404` for a reason that has
/// nothing to do with this issue. 3650 days puts it a decade out. Not a
/// schema-identity input (`crates/pulsus-schema/src/render.rs` substitutes
/// a sentinel for `{{retention_days}}` in the identity DDL), so a
/// non-default value on this one throwaway database disturbs nothing.
const FIXTURE_RETENTION_DAYS: u32 = 3650;

/// The fixture's `startTimeUnixNano`, frozen — the same value every probe
/// in `tests/fixtures/trace_nullable_wire/capture.json` carries.
const FIXTURE_START_NS: u64 = 1_700_000_000_000_000_000;

// ---------------------------------------------------------------------
// Bare-`TcpStream` HTTP/1.1 helper (the `api_conformance.rs` idiom,
// trimmed to what this suite needs: arbitrary method/headers/raw body,
// dechunked byte-exact responses; no gzip is ever negotiated here).
// ---------------------------------------------------------------------

struct RawResponse {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl RawResponse {
    fn content_type(&self) -> Option<&str> {
        self.headers.get("content-type").map(String::as_str)
    }

    fn json(&self, ctx: &str) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "{ctx}: invalid JSON body: {error}\nbody: {:?}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

/// Issue #587: the 32-lowercase-hex statement-id prefix the fetch routes
/// return, asserted off a response over loopback HTTP.
///
/// **It is asserted on the ERROR responses, not only the `200`.**
/// docs/api.md §4.1 says every response from these routes carries it, and
/// an operator chasing a `404` or a `500` through `system.query_log` needs
/// that request's own prefix more than a successful caller does. A header
/// that appears only when the request worked is one a test cannot rely on
/// either.
fn assert_query_id(res: &RawResponse, ctx: &str) {
    let got = res
        .headers
        .get("x-pulsus-query-id")
        .unwrap_or_else(|| panic!("{ctx}: no X-Pulsus-Query-Id, headers {:?}", res.headers));
    assert_eq!(got.len(), 32, "{ctx}: prefix width, got {got:?}");
    assert!(
        got.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{ctx}: prefix is not 32 lowercase hex chars, got {got:?}"
    );
}

/// Token-matches `accept` in the (comma-joined) `Vary` header — never a
/// substring check, since `accept-encoding` (the compression layer's own
/// `Vary` contribution) contains `accept` as a substring but is a distinct
/// token.
fn has_vary_accept(res: &RawResponse) -> bool {
    res.headers
        .get("vary")
        .map(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("accept"))
        })
        .unwrap_or(false)
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

mod wire_literal {
    /// A reference-captured wire rendering (issue #237), bytes flavour.
    /// Nothing textual or numeric leaves this module: every exit is a
    /// predicate or the opaque `WireProbe`. There is no `value()`, no
    /// `tokens()`, and no raw-text accessor, conversion, deref or
    /// formatting impl of any spelling, so a bare
    /// `find_subslice(&body, lit)` does not COMPILE — the captured text
    /// has no accidental landing site. This whole
    /// block is byte-frozen by the `metrics_response.rs` scanner (Rule
    /// C, upward-extended span); it invokes no macro and does not depend
    /// on `find_subslice` (its search is its own, inside the frozen
    /// span).
    pub(crate) struct WireLiteral(&'static str);

    /// Raw HTTP body bytes handed to the single search path. Built only
    /// from a caller body or `WireLiteral::surrounded_by`; no reader.
    pub(crate) struct WireProbe(Vec<u8>);

    impl WireProbe {
        pub(crate) fn body(bytes: &[u8]) -> Self {
            Self(bytes.to_vec())
        }
    }

    impl WireLiteral {
        pub(crate) const fn new(text: &'static str) -> Self {
            Self(text)
        }

        /// True iff the captured text is EXACTLY what the locked encoder
        /// emits for `want`: it parses bit-identically to `want` AND
        /// `serde_json::to_string(&want)` reproduces it.
        pub(crate) fn denotes(&self, want: f64) -> bool {
            let parses = match self.0.parse::<f64>() {
                Ok(v) => v.to_bits() == want.to_bits(),
                Err(_) => false,
            };
            let renders = match serde_json::to_string(&want) {
                Ok(s) => s == self.0,
                Err(_) => false,
            };
            parses && renders
        }

        /// The rendering as the `}`-closed JSON value token (a
        /// `Sample.value` is last in its object).
        fn closed(&self) -> Vec<u8> {
            let mut t = Vec::new();
            t.extend_from_slice(b"\"value\":");
            t.extend_from_slice(self.0.as_bytes());
            t.push(b'}');
            t
        }

        /// The rendering as the `,`-separated JSON value token (an
        /// `Exemplar.value` precedes `timestampMs`).
        fn separated(&self) -> Vec<u8> {
            let mut t = Vec::new();
            t.extend_from_slice(b"\"value\":");
            t.extend_from_slice(self.0.as_bytes());
            t.push(b',');
            t
        }

        fn appears(token: &[u8], body: &[u8]) -> bool {
            if token.is_empty() || body.len() < token.len() {
                return false;
            }
            body.windows(token.len()).any(|w| w == token)
        }

        /// The ONLY search: true iff the rendering appears as a
        /// DELIMITED JSON value token. Never bare — one captured
        /// rendering is a prefix of another (see the #237 table), so a
        /// bare byte check is wrong in BOTH directions.
        pub(crate) fn occurs_in(&self, probe: &WireProbe) -> bool {
            Self::appears(&self.closed(), &probe.0) || Self::appears(&self.separated(), &probe.0)
        }

        /// This rendering wrapped in caller-chosen text, as a probe —
        /// the delimiter-sensitivity control runs through the same
        /// `occurs_in` the body assertions use.
        pub(crate) fn surrounded_by(&self, left: &str, right: &str) -> WireProbe {
            let mut t = Vec::new();
            t.extend_from_slice(left.as_bytes());
            t.extend_from_slice(self.0.as_bytes());
            t.extend_from_slice(right.as_bytes());
            WireProbe(t)
        }
    }
}

use self::wire_literal::{WireLiteral, WireProbe};

/// Reference-captured ns→seconds renderings (issue #237).
/// `grafana/tempo:3.0.2@sha256:cda87c21…`, probed 2026-07-26.
/// `(ns, seconds value, captured rendering, two-rounding rendering)`.
/// One copy per site by design — the `metrics_response.rs` scanner's
/// Rule A cross-checks this copy against its own, cell for cell.
const REFERENCE_DURATION_SECONDS: &[(i64, f64, WireLiteral, WireLiteral)] = &[
    // ≤16-digit group: 1 ULP apart; pinned by the reference's own
    // comparison operator (`>= L` matches, `> L` does not).
    (
        1_118_000_000,
        1.118,
        WireLiteral::new("1.118"),
        WireLiteral::new("1.1179999999999999"),
    ),
    (
        1_122_000_000,
        1.122,
        WireLiteral::new("1.122"),
        WireLiteral::new("1.1219999999999999"),
    ),
    (
        1_128_000_000,
        1.128,
        WireLiteral::new("1.128"),
        WireLiteral::new("1.1280000000000001"),
    ),
    (
        1_235_000_000,
        1.235,
        WireLiteral::new("1.235"),
        WireLiteral::new("1.2349999999999999"),
    ),
    (
        31_952_000_000,
        31.952,
        WireLiteral::new("31.952"),
        WireLiteral::new("31.951999999999998"),
    ),
    (
        1_000_064_438,
        1.000064438,
        WireLiteral::new("1.000064438"),
        WireLiteral::new("1.0000644379999999"),
    ),
    // 17-significant-digit group: the formatter-independent RAW-WIRE
    // discriminators (#237 round 3). `ns > 2^53`, so the `int64->f64`
    // cast is lossy and the two-rounding value is the correctly rounded
    // one — the reference emitting the single-rounding value positively
    // identifies a cast-first form.
    (
        18_014_398_509_482_025,
        18_014_398.509_482_022,
        WireLiteral::new("18014398.509482022"),
        WireLiteral::new("18014398.509482026"),
    ),
    (
        18_014_398_509_482_035,
        18_014_398.509_482_037,
        WireLiteral::new("18014398.509482037"),
        WireLiteral::new("18014398.509482034"),
    ),
    (
        18_014_398_509_482_017,
        18_014_398.509_482_015,
        WireLiteral::new("18014398.509482015"),
        WireLiteral::new("18014398.50948202"),
    ),
    (
        1_088_608_058_291_172_412,
        1_088_608_058.291_172_3,
        WireLiteral::new("1088608058.2911723"),
        WireLiteral::new("1088608058.2911725"),
    ),
    (
        10_000_000_000_000_005,
        10_000_000.000_000_004,
        WireLiteral::new("10000000.000000004"),
        WireLiteral::new("10000000.000000006"),
    ),
    (
        10_000_000_000_000_015,
        10_000_000.000_000_017,
        WireLiteral::new("10000000.000000017"),
        WireLiteral::new("10000000.000000015"),
    ),
];

/// Exactly representable under both rounding forms — gross-scaling
/// controls, asserted at bit level only (their wire text is #263's
/// integral-double question, deliberately not asserted).
const REFERENCE_DURATION_CONTROLS: &[(i64, f64)] = &[
    (500_000_000, 0.5),
    (1_500_000_000, 1.5),
    (2_000_000_000, 2.0),
];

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
    headers: &[(&str, &str)],
    body: Option<(&str, &[u8])>,
) -> Option<RawResponse> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();

    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    for (name, value) in headers {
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
    // Comma-join duplicate field lines (RFC 9110 §5.3) rather than
    // last-wins: the response may legitimately carry two `Vary` lines
    // (the handler's `accept` plus the compression layer's
    // `accept-encoding`), and both must survive for a token-based match.
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        let Some((field_name, field_value)) = line.split_once(':') else {
            continue;
        };
        let key = field_name.trim().to_ascii_lowercase();
        let value = field_value.trim().to_string();
        headers
            .entry(key)
            .and_modify(|existing| {
                existing.push_str(", ");
                existing.push_str(&value);
            })
            .or_insert(value);
    }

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
        headers,
        body,
    })
}

fn get(port: u16, path: &str, headers: &[(&str, &str)], ctx: &str) -> RawResponse {
    request(port, "GET", path, headers, None)
        .unwrap_or_else(|| panic!("{ctx}: request must be reachable (transport failure)"))
}

// ---------------------------------------------------------------------
// Process lifecycle + OTLP seeding through the product ingest path.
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
    spawn_ready_with_env(port, db, &[])
}

/// [`spawn_ready`] plus extra environment variables for the one suite that
/// needs them (issue #474's frozen fixture needs a retention that covers
/// its 2023 timestamps).
///
/// **`&ScopedDb`, not `&str` (issue #523 review round 1).** The name of the
/// database this server writes to has to come from a guard that drops it
/// on entry and on exit, and the type is what makes that so: a test cannot
/// hand a bare `pulsus_testkit::test_db(…)` here, because `String` is not
/// `ScopedDb` and `ScopedDb`'s only constructor is `ScopedDb::fresh`, which
/// does the entry drop and installs the exit drop. Before this the
/// parameter was `&str`, all ten tests happened to pass a guard, and
/// replacing one with a bare name compiled and passed — measured by the
/// review, which is why the signature changed rather than a comment being
/// added.
fn spawn_ready_with_env(port: u16, db: &ScopedDb, extra_env: &[(&str, &str)]) -> ChildGuard {
    // The binary creates no schema: without this the process logs "database
    // does not exist: build it with `schema/schema.sh`" and `/ready` never
    // reaches 200. Idempotent, so repeated spawns cost one no-op render.
    live_db::build_schema_blocking(db);
    live_db::register_push_target(port, db);
    let mut command = Command::new(env!("CARGO_BIN_EXE_pulsusdb"));
    let command = command
        .env("PULSUS_HOST", "127.0.0.1")
        .env("PULSUS_PORT", port.to_string())
        .env(
            "CLICKHOUSE_SERVER",
            std::env::var("PULSUS_TEST_CH_HOST").unwrap_or_else(|_| "localhost".to_string()),
        )
        .env(
            "CLICKHOUSE_HTTP_PORT",
            std::env::var("PULSUS_TEST_CH_HTTP_PORT").unwrap_or_else(|_| "19123".to_string()),
        )
        .env("CLICKHOUSE_DB", db.name())
        // Issue #61 (T9): mount the Tempo compat aliases — needed by the
        // alias byte-identity suite; a no-op for the native assertions
        // (router-build-time merging only, no per-request behavior).
        .env("PULSUS_COMPAT_ENDPOINTS", "true");
    for (name, value) in extra_env {
        command.env(name, value);
    }
    let child = command.spawn().expect("spawn pulsusdb");
    let guard = ChildGuard(child);

    // A few `503`s before the first `200` are the expected shape and not
    // a fault: the process answers on the port as soon as it binds, and
    // `/ready` stays `503` until the ClickHouse pool is up and the schema
    // has been initialised (`logs_api/handlers.rs:33`). This loop simply
    // does not count them. A probe written by hand rather than through
    // this helper sees them and should ignore every response before the
    // first `200`. Measured against ClickHouse 26.3 on 18123 with a debug
    // build, polling `/ready` every 100 ms from `curl` on a fresh
    // database: 3, 3, 3, 3 non-`200` polls over four cold starts.
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if request(port, "GET", "/ready", &[], None).is_some_and(|r| r.status == 200) {
            return guard;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!("/ready never reached 200 within 60s");
}

fn kv(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value.to_string())),
        }),
        key_strindex: 0,
    }
}

fn span(trace_id: [u8; 16], span_id: [u8; 8], name: &str, start_ns: u64) -> Span {
    Span {
        trace_id: trace_id.to_vec(),
        span_id: span_id.to_vec(),
        name: name.to_string(),
        start_time_unix_nano: start_ns,
        end_time_unix_nano: start_ns + 1_000_000,
        ..Default::default()
    }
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

/// Seeds `spans` through `POST /v1/traces` (sync — no `X-Pulsus-Async`
/// header, so a `200` means the landing insert committed; the helper then
/// waits for the rows in the landing-fed tables,
/// [`live_db::settle_pushed_spans`]), with
/// the fixed resource (`service.name=checkout`) and scope (`live-scope`)
/// context every fetch assertion below checks for.
fn ingest(port: u16, spans: Vec<Span>, ctx: &str) {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv("service.name", "checkout")],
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
        &[],
        Some(("application/x-protobuf", &req.encode_to_vec())),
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

/// [`ingest`] with the resource's `service.name` supplied by the caller —
/// the issue #477 cap-probe suite needs four distinct services in one
/// database, and `ingest` hard-codes `checkout`. Everything else matches
/// it, so the only difference between a trace seeded here and one seeded
/// there is the field under test.
fn ingest_as(port: u16, service: &str, spans: Vec<Span>, ctx: &str) {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![kv("service.name", service)],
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
        &[],
        Some(("application/x-protobuf", &req.encode_to_vec())),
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

/// Seeds `spans` through `POST /v1/traces` with a resource carrying **no
/// attributes at all** — so no `service.name` reaches the store and the
/// trace's `rootServiceName` is the empty string (issue #473). Everything
/// else matches [`ingest`]; the scope context is identical, so the only
/// difference between a trace seeded here and one seeded there is the
/// field under test.
fn ingest_rootless(port: u16, spans: Vec<Span>, ctx: &str) {
    let req = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(Resource {
                attributes: vec![],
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
        &[],
        Some(("application/x-protobuf", &req.encode_to_vec())),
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

// ---------------------------------------------------------------------
// Fetch-side assertion helpers.
// ---------------------------------------------------------------------

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn fetch_path(hex_id: &str) -> String {
    format!("/api/traces/v1/trace/{hex_id}")
}

fn spans_of(data: &TracesData) -> Vec<&Span> {
    data.resource_spans
        .iter()
        .flat_map(|rs| &rs.scope_spans)
        .flat_map(|ss| &ss.spans)
        .collect()
}

/// Every `ResourceSpans` must carry the seeded resource attr and scope
/// name (v2 test-gap closure: full OTLP resource/scope reconstruction,
/// per span, not just span ids).
fn assert_context_preserved(data: &TracesData, ctx: &str) {
    assert!(!data.resource_spans.is_empty(), "{ctx}: no resource spans");
    for rs in &data.resource_spans {
        let resource = rs.resource.as_ref().unwrap_or_else(|| {
            panic!("{ctx}: a ResourceSpans lost its resource");
        });
        assert!(
            resource
                .attributes
                .iter()
                .any(|attribute| attribute.key == "service.name"
                    && attribute.value
                        == Some(AnyValue {
                            value: Some(Value::StringValue("checkout".to_string()))
                        })),
            "{ctx}: service.name=checkout resource attr must survive per span"
        );
        for ss in &rs.scope_spans {
            let scope = ss
                .scope
                .as_ref()
                .unwrap_or_else(|| panic!("{ctx}: a ScopeSpans lost its scope"));
            assert_eq!(scope.name, "live-scope", "{ctx}: scope name per span");
        }
    }
}

/// Issue #384: every §4 error is Tempo's frontend container over the real
/// wire — `text/plain; charset=utf-8`, **no** `X-Content-Type-Options`, no
/// trailing newline, and not JSON — carrying the message and nothing else.
/// Returns the body so the caller can assert the message with a LITERAL
/// needle (the #237 Rule D shape: a derived needle in a substring search
/// over a wire body is exactly what that guard forbids).
///
/// `nosniff`'s absence is the property that separates this container from
/// `logs_api`'s (`pkg/util/server/error.go:49 @ loki v3.7.4` sets it;
/// Tempo's frontend sets no headers at all,
/// `modules/frontend/handler.go:113-116 @ tempo v3.0.2`). Reusing the
/// LogQL responder would pass every other assertion here.
fn assert_error_body(res: &RawResponse, status: u16, ctx: &str) -> String {
    let body = String::from_utf8_lossy(&res.body).into_owned();
    assert_eq!(res.status, status, "{ctx}: status (body: {body:?})");
    assert_eq!(
        res.content_type(),
        Some("text/plain; charset=utf-8"),
        "{ctx}: error content type"
    );
    assert_eq!(
        res.headers.get("x-content-type-options"),
        None,
        "{ctx}: Tempo's frontend emits no nosniff"
    );
    assert!(
        !res.body.ends_with(b"\n"),
        "{ctx}: no trailing newline, got {body:?}"
    );
    assert!(
        serde_json::from_slice::<serde_json::Value>(&res.body).is_err(),
        "{ctx}: the body must not parse as JSON, got {body:?}"
    );
    body
}

// ---------------------------------------------------------------------
// The suite (one spawn, one throwaway database).
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn trace_fetch_serves_negotiated_representations_against_real_clickhouse() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_live")).await;
    let _guard = spawn_ready(PORT, &db);

    // -- Seed trace A: 3 spans, start times chosen so canonical output
    // order (startTimeUnixNano, spanId) differs from insert order.
    let trace_a = [0xaa; 16];
    let a_hex = hex(&trace_a);
    let s1 = span(trace_a, [1; 8], "span-one", 3_000_000_000_000_000_300);
    let s2 = span(trace_a, [2; 8], "span-two", 3_000_000_000_000_000_100);
    let s3 = span(trace_a, [3; 8], "span-three", 3_000_000_000_000_000_200);
    ingest(
        PORT,
        vec![s1.clone(), s2.clone(), s3.clone()],
        "seed trace A",
    );

    // -- Default representation: 200 application/json, protojson decodes,
    // spans in canonical order, context preserved.
    let ctx = "GET trace A (default)";
    let res = get(PORT, &fetch_path(&a_hex), &[], ctx);
    assert_eq!(res.status, 200, "{ctx}");
    assert_eq!(res.content_type(), Some("application/json"), "{ctx}");
    assert!(
        has_vary_accept(&res),
        "{ctx}: negotiating route must Vary: accept"
    );
    let default_json_body = res.body.clone();
    let decoded: TracesData = serde_json::from_slice(&res.body)
        .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize as TracesData: {e}"));
    let spans = spans_of(&decoded);
    assert_eq!(spans.len(), 3, "{ctx}: span count");
    assert_eq!(
        spans.iter().map(|s| s.span_id.clone()).collect::<Vec<_>>(),
        vec![vec![2u8; 8], vec![3u8; 8], vec![1u8; 8]],
        "{ctx}: canonical (startTimeUnixNano, spanId) order"
    );
    assert_context_preserved(&decoded, ctx);
    // Protojson shape spot-checks (hex ids, camelCase, u64-as-string).
    let json = res.json(ctx);
    let first = &json["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
    assert_eq!(first["traceId"], a_hex.as_str(), "{ctx}: hex traceId");
    assert_eq!(
        first["startTimeUnixNano"], "3000000000000000100",
        "{ctx}: u64-as-string"
    );

    // -- /json suffix: byte-identical to the default JSON.
    let ctx = "GET trace A /json";
    let res = get(PORT, &format!("{}/json", fetch_path(&a_hex)), &[], ctx);
    assert_eq!(res.status, 200, "{ctx}");
    assert_eq!(res.content_type(), Some("application/json"), "{ctx}");
    assert_eq!(res.body, default_json_body, "{ctx}: byte-identical JSON");
    assert!(
        !has_vary_accept(&res),
        "{ctx}: the forcing route never consults Accept, so no Vary: accept"
    );

    // -- /json with a protobuf Accept: still JSON (forcing ignores Accept).
    let ctx = "GET trace A /json with Accept: application/protobuf";
    let res = get(
        PORT,
        &format!("{}/json", fetch_path(&a_hex)),
        &[("accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}");
    assert_eq!(res.content_type(), Some("application/json"), "{ctx}");
    assert_eq!(res.body, default_json_body, "{ctx}: byte-identical JSON");
    assert!(!has_vary_accept(&res), "{ctx}: still no Vary: accept");

    // -- Accept: application/protobuf and the x-protobuf request alias:
    // 200 application/protobuf, prost-decodes to the same spans.
    for accept in ["application/protobuf", "application/x-protobuf"] {
        let ctx = format!("GET trace A with Accept: {accept}");
        let res = get(PORT, &fetch_path(&a_hex), &[("accept", accept)], &ctx);
        assert_eq!(res.status, 200, "{ctx}");
        assert_eq!(
            res.content_type(),
            Some("application/protobuf"),
            "{ctx}: response content-type is always application/protobuf, never x-protobuf"
        );
        assert!(
            has_vary_accept(&res),
            "{ctx}: negotiating route must Vary: accept"
        );
        let decoded = TracesData::decode(res.body.as_slice())
            .unwrap_or_else(|e| panic!("{ctx}: body must prost-decode as TracesData: {e}"));
        let spans = spans_of(&decoded);
        assert_eq!(spans.len(), 3, "{ctx}: span count");
        assert_eq!(
            spans.iter().map(|s| s.span_id.clone()).collect::<Vec<_>>(),
            vec![vec![2u8; 8], vec![3u8; 8], vec![1u8; 8]],
            "{ctx}: same canonical order as JSON"
        );
        assert_context_preserved(&decoded, &ctx);
    }

    // -- 406 over HTTP on the *seeded* trace (plan v3 §3: the mapping is
    // exercised on the success path, not only error paths).
    let ctx = "GET trace A with Accept: text/plain";
    let res = get(PORT, &fetch_path(&a_hex), &[("accept", "text/plain")], ctx);
    let body = assert_error_body(&res, 406, ctx);
    assert!(
        body.contains("no acceptable representation"),
        "{ctx}: {body:?}"
    );
    assert!(has_vary_accept(&res), "{ctx}: 406 must Vary: accept");
    assert_query_id(&res, ctx);

    // -- Absent + malformed ids.
    let ctx = "GET absent trace";
    let res = get(PORT, &fetch_path(&"ee".repeat(16)), &[], ctx);
    let body = assert_error_body(&res, 404, ctx);
    assert!(body.contains("trace not found"), "{ctx}: {body:?}");
    assert!(has_vary_accept(&res), "{ctx}: 404 must Vary: accept");
    // The not-found response, over HTTP: this is the one the hermetic
    // handler case cannot reach, because a 404 needs a pool and a read
    // that found nothing.
    assert_query_id(&res, ctx);

    let ctx = "GET malformed trace id";
    let res = get(PORT, &fetch_path("zzzz"), &[], ctx);
    let body = assert_error_body(&res, 400, ctx);
    assert!(
        body.contains("expected hex characters only"),
        "{ctx}: {body:?}"
    );
    assert!(has_vary_accept(&res), "{ctx}: 400 must Vary: accept");
    assert_query_id(&res, ctx);

    // -- A malformed LONE request bound: the window is read on this route
    // too, and a bound the caller supplied is parsed whether or not its
    // partner arrived (docs/api.md §4.1).
    let ctx = "GET with a malformed lone start";
    let res = get(
        PORT,
        &format!("{}?start=yesterday", fetch_path(&a_hex)),
        &[],
        ctx,
    );
    let body = assert_error_body(&res, 400, ctx);
    assert!(body.contains("invalid timestamp"), "{ctx}: {body:?}");
    assert_query_id(&res, ctx);

    // -- Dedup: ingest the same span twice, fetch returns it once.
    let trace_b = [0xbb; 16];
    let b_hex = hex(&trace_b);
    let dup = span(trace_b, [9; 8], "span-dup", 3_000_000_000_000_001_000);
    ingest(PORT, vec![dup.clone()], "seed trace B (first copy)");
    ingest(PORT, vec![dup], "seed trace B (replay)");
    let ctx = "GET trace B after duplicate ingest";
    let res = get(PORT, &fetch_path(&b_hex), &[], ctx);
    assert_eq!(res.status, 200, "{ctx}");
    let decoded: TracesData = serde_json::from_slice(&res.body)
        .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize: {e}"));
    assert_eq!(
        spans_of(&decoded).len(),
        1,
        "{ctx}: at-least-once replays dedup to one span"
    );

    // -- 16-hex short id: resolves a stored trace whose high 8 bytes are
    // zero (left-padding contract).
    let mut trace_c = [0u8; 16];
    trace_c[8..].copy_from_slice(&[0xcc; 8]);
    ingest(
        PORT,
        vec![span(
            trace_c,
            [7; 8],
            "span-short",
            3_000_000_000_000_002_000,
        )],
        "seed trace C",
    );
    let ctx = "GET trace C by 16-hex short id";
    let res = get(PORT, &fetch_path(&"cc".repeat(8)), &[], ctx);
    assert_eq!(res.status, 200, "{ctx}: short id must resolve");
    let decoded: TracesData = serde_json::from_slice(&res.body)
        .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize: {e}"));
    let spans = spans_of(&decoded);
    assert_eq!(spans.len(), 1, "{ctx}");
    assert_eq!(spans[0].span_id, vec![7u8; 8], "{ctx}");

    // -- Permuted insert orders produce byte-identical JSON (plan v3 §2):
    // two traces, identical except for their ids, ingested span-by-span in
    // different orders; after substituting the trace-id hex, the JSON
    // renderings must be byte-identical (canonical output ordering).
    let trace_d = [0xd1; 16];
    let trace_e = [0xd2; 16];
    let starts = [
        3_000_000_000_000_003_300u64,
        3_000_000_000_000_003_100,
        3_000_000_000_000_003_200,
    ];
    let ids: [[u8; 8]; 3] = [[0x11; 8], [0x12; 8], [0x13; 8]];
    // Trace D: insert order s1, s2, s3 (separate POSTs — real distinct
    // inserts, not one batch).
    for i in [0usize, 1, 2] {
        ingest(
            PORT,
            vec![span(trace_d, ids[i], &format!("perm-{i}"), starts[i])],
            "seed trace D",
        );
    }
    // Trace E: same spans, reversed insert order.
    for i in [2usize, 1, 0] {
        ingest(
            PORT,
            vec![span(trace_e, ids[i], &format!("perm-{i}"), starts[i])],
            "seed trace E",
        );
    }
    let ctx = "GET traces D/E (insert-order permutation)";
    let answer_d = get(PORT, &fetch_path(&hex(&trace_d)), &[], ctx);
    let answer_e = get(PORT, &fetch_path(&hex(&trace_e)), &[], ctx);
    assert_eq!(answer_d.status, 200, "{ctx}: D");
    assert_eq!(answer_e.status, 200, "{ctx}: E");
    let e_body = String::from_utf8(answer_e.body).expect("JSON is UTF-8");
    let e_as_d = e_body.replace(&hex(&trace_e), &hex(&trace_d));
    assert_eq!(
        String::from_utf8(answer_d.body).expect("JSON is UTF-8"),
        e_as_d,
        "{ctx}: byte-identical JSON across permuted insert orders (modulo the trace id)"
    );
}

// ---------------------------------------------------------------------
// Issue #61 (T9) AC2: the eight pure-binding Tempo aliases are
// byte-identical to their native twins on SEEDED data.
// ---------------------------------------------------------------------

/// One alias/native pair under identical request headers: status,
/// `Content-Type`, and body BYTES must be equal. Returns the alias
/// response so the caller can additionally prove the shared body is a
/// non-trivial success (the empty-DB conformance matrix can only ever
/// compare 404/empty envelopes — this is the seeded proof).
fn assert_alias_native_identity(
    port: u16,
    alias: &str,
    native: &str,
    headers: &[(&str, &str)],
    ctx: &str,
) -> RawResponse {
    let alias_answer = get(port, alias, headers, &format!("{ctx}: alias {alias}"));
    let native_answer = get(port, native, headers, &format!("{ctx}: native {native}"));
    assert_eq!(
        alias_answer.status, native_answer.status,
        "{ctx}: alias {alias} status must equal native {native}"
    );
    assert_eq!(
        alias_answer.content_type(),
        native_answer.content_type(),
        "{ctx}: alias {alias} Content-Type must equal native {native}"
    );
    assert_eq!(
        alias_answer.body, native_answer.body,
        "{ctx}: alias {alias} body bytes must be identical to native {native}"
    );
    alias_answer
}

#[tokio::test(flavor = "multi_thread")]
async fn tempo_query_aliases_are_byte_identical_to_native_on_seeded_data() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let port = ALIAS_PORT;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_compat_it_live")).await;
    let _guard = spawn_ready(port, &db);

    // Seed one trace: 2 spans, start times chosen so canonical output
    // order differs from insert order (a real, non-trivial body). Window
    // math below is in unix SECONDS (magnitude < 10^12).
    let trace_f = [0xf5; 16];
    let f_hex = hex(&trace_f);
    let s1 = span(trace_f, [1; 8], "alias-one", 3_100_000_000_000_000_200);
    let s2 = span(trace_f, [2; 8], "alias-two", 3_100_000_000_000_000_100);
    ingest(port, vec![s1, s2], "seed trace F");

    let native_fetch = fetch_path(&f_hex);

    // -- Routes 1 + 3 (trace-by-ID, negotiating handler): default Accept
    // (negotiated JSON) and Accept: application/protobuf, both on a real
    // 200 trace body — not the 404 envelope.
    let mut default_json_body = Vec::new();
    for alias_prefix in ["/api/traces", "/tempo/api/traces"] {
        let alias_fetch = format!("{alias_prefix}/{f_hex}");

        let ctx = format!("{alias_fetch} default (negotiated JSON)");
        let res = assert_alias_native_identity(port, &alias_fetch, &native_fetch, &[], &ctx);
        assert_eq!(res.status, 200, "{ctx}");
        assert_eq!(res.content_type(), Some("application/json"), "{ctx}");
        assert!(
            has_vary_accept(&res),
            "{ctx}: negotiating alias must Vary: accept"
        );
        let decoded: TracesData = serde_json::from_slice(&res.body)
            .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize: {e}"));
        assert_eq!(spans_of(&decoded).len(), 2, "{ctx}: non-empty seeded body");
        default_json_body = res.body;

        let ctx = format!("{alias_fetch} Accept: application/protobuf");
        let res = assert_alias_native_identity(
            port,
            &alias_fetch,
            &native_fetch,
            &[("accept", "application/protobuf")],
            &ctx,
        );
        assert_eq!(res.status, 200, "{ctx}");
        assert_eq!(res.content_type(), Some("application/protobuf"), "{ctx}");
        assert!(
            has_vary_accept(&res),
            "{ctx}: negotiating alias must Vary: accept"
        );
        let decoded = TracesData::decode(res.body.as_slice())
            .unwrap_or_else(|e| panic!("{ctx}: body must prost-decode as TracesData: {e}"));
        assert_eq!(spans_of(&decoded).len(), 2, "{ctx}: non-empty seeded body");
    }

    // -- Route 2 (trace-by-ID /json, forcing handler): sent WITH a
    // protobuf Accept — a miswired alias (bound to the negotiating
    // handler) would return protobuf; the forcing handler ignores Accept
    // and returns the exact default protojson bytes.
    let ctx = "/api/traces/{traceId}/json with Accept: application/protobuf (forcing proof)";
    let res = assert_alias_native_identity(
        port,
        &format!("/api/traces/{f_hex}/json"),
        &format!("{native_fetch}/json"),
        &[("accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}");
    assert_eq!(
        res.content_type(),
        Some("application/json"),
        "{ctx}: the /json alias must bind the forcing handler, not the negotiating one"
    );
    assert_eq!(
        res.body, default_json_body,
        "{ctx}: forced JSON is the same protojson bytes as the default representation"
    );

    // -- Route 4 (search): a seeded match-all window returning a
    // non-empty `traces` array.
    let window = "start=3099999000&end=3100001000";
    let search_query = format!("?q=%7B%7D&{window}");
    let ctx = "/api/search seeded match-all";
    let res = assert_alias_native_identity(
        port,
        &format!("/api/search{search_query}"),
        &format!("/api/traces/v1/search{search_query}"),
        &[],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}");
    let json = res.json(ctx);
    assert_eq!(
        json["traces"].as_array().map(Vec::len),
        Some(1),
        "{ctx}: the seeded trace must be returned, body {json}"
    );

    // -- Routes 7-10 (TraceQL metrics, both prefixes): seeded range +
    // instant windows returning the **Tempo-native** `{series, metrics}`
    // body (issue #182 replaced the Prometheus matrix/vector envelope on
    // the traces metrics endpoints — docs/api.md §4.4; these endpoints are
    // Tempo-datasource-only). The alias-vs-native byte-identity is checked
    // by `assert_alias_native_identity` (shape-agnostic); here we assert
    // the new shape on both sides.
    let metrics_query = format!("?q=%7B%7D%20%7C%20rate()&{window}&step=60");
    for alias_prefix in ["/api/metrics", "/tempo/api/metrics"] {
        let ctx = format!("{alias_prefix}/query_range seeded");
        let res = assert_alias_native_identity(
            port,
            &format!("{alias_prefix}/query_range{metrics_query}"),
            &format!("/api/traces/v1/metrics/query_range{metrics_query}"),
            &[],
            &ctx,
        );
        assert_eq!(res.status, 200, "{ctx}");
        let json = res.json(&ctx);
        assert!(
            json["series"].as_array().is_some_and(|s| !s.is_empty()),
            "{ctx}: the seeded window must produce a non-empty Tempo-native series set, body {json}"
        );

        let ctx = format!("{alias_prefix}/query seeded");
        let res = assert_alias_native_identity(
            port,
            &format!("{alias_prefix}/query{metrics_query}"),
            &format!("/api/traces/v1/metrics/query{metrics_query}"),
            &[],
            &ctx,
        );
        assert_eq!(res.status, 200, "{ctx}");
        let json = res.json(&ctx);
        // Guard non-emptiness BEFORE indexing (issue #61 pattern): the
        // instant form carries a SCALAR `value` per series and no
        // `samples` array at all (issue #464 wave 2 —
        // `tempopb.InstantSeries`, `pkg/tempopb/tempo.proto:346-355` @
        // v3.0.2).
        assert!(
            json["series"].as_array().is_some_and(|s| !s.is_empty()),
            "{ctx}: the seeded window must produce a non-empty instant series, body {json}"
        );
        assert!(
            json["series"][0].get("samples").is_none(),
            "{ctx}: an instant series carries no samples array — the retired range shape is              rejected outright by the datasource's strict decoder, body {json}"
        );
        // The Tempo-native `value` is a JSON number (omitted at zero); the
        // seeded window guarantees a strictly positive rate.
        let value = json["series"][0]["value"].as_f64().unwrap_or_else(|| {
            panic!("{ctx}: the instant series value must be a number, body {json}")
        });
        assert!(
            value.is_finite() && value > 0.0,
            "{ctx}: the seeded window must count real spans (finite positive rate), got \
             {value}, body {json}"
        );
    }
}

/// Issue #75 (the adjudicated Q1 shared-span correctness gate): a Zipkin v2
/// JSON shared RPC span — the SAME `(traceId, id)` reported from both ends
/// with different `kind` (CLIENT vs SERVER) — round-trips end-to-end
/// through the real product path: `POST /api/v2/spans` (the Zipkin compat
/// receiver) -> adapt to OTLP -> `TraceWriter` -> ClickHouse -> trace-by-ID
/// assembly. The gate is that **both** sides come back: `GET
/// /api/traces/v1/trace/{id}` returns two spans (SERVER + CLIENT), proving
/// the `(span_id, kind)` de-dup key keeps them distinct, and TraceQL search
/// finds the trace.
#[tokio::test]
async fn zipkin_shared_span_trace_by_id_returns_both_the_server_and_client_sides() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_api_it_zipkin_shared",
    ))
    .await;
    let _guard = spawn_ready(ZIPKIN_PORT, &db);

    // Recent timestamp so the 7-day delete-TTL never drops the part; micros
    // on the wire, seconds for the search window.
    let now_secs = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs(),
    )
    .expect("fits i64");
    let ts_micros = now_secs * 1_000_000;

    // A 128-bit trace id (verbatim) + one span id, reported from both RPC
    // ends: CLIENT (frontend) and shared SERVER (backend).
    let trace_hex = "0102030405060708090a0b0c0d0e0f10";
    let body = format!(
        r#"[
          {{"traceId":"{trace_hex}","id":"00000000000000aa",
            "name":"rpc","kind":"CLIENT","timestamp":{ts_micros},"duration":2000,
            "localEndpoint":{{"serviceName":"frontend"}}}},
          {{"traceId":"{trace_hex}","id":"00000000000000aa",
            "name":"rpc","kind":"SERVER","timestamp":{ts_micros},"duration":1800,"shared":true,
            "localEndpoint":{{"serviceName":"backend"}}}}
        ]"#
    );

    let ctx = "POST /api/v2/spans (Zipkin shared pair)";
    let res = request(
        ZIPKIN_PORT,
        "POST",
        "/api/v2/spans",
        &[],
        Some(("application/json", body.as_bytes())),
    )
    .unwrap_or_else(|| panic!("{ctx}: must be reachable"));
    assert_eq!(
        res.status,
        202,
        "{ctx}: Zipkin success is 202 Accepted, body {:?}",
        String::from_utf8_lossy(&res.body)
    );

    // Trace-by-ID returns BOTH sides — the correctness gate. A `202` does
    // not make the landing-fed tables hold the push yet (issue #624, part
    // 3d), so the read is repeated every 200 ms, for at most 10 s, until it
    // answers both sides; the assertions below then run unchanged.
    let ctx = "GET trace-by-ID (shared span)";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let res = loop {
        let res = get(ZIPKIN_PORT, &fetch_path(trace_hex), &[], ctx);
        let both = res.status == 200
            && serde_json::from_slice::<TracesData>(&res.body)
                .is_ok_and(|decoded| spans_of(&decoded).len() == 2);
        if both || std::time::Instant::now() >= deadline {
            break res;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    assert_eq!(
        res.status,
        200,
        "{ctx}: body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let decoded: TracesData = serde_json::from_slice(&res.body)
        .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize as TracesData: {e}"));
    let spans = spans_of(&decoded);
    assert_eq!(
        spans.len(),
        2,
        "{ctx}: both the SERVER and CLIENT sides of the shared span must be returned"
    );
    // Same span id on both, distinct kind (SERVER=2, CLIENT=3).
    assert_eq!(
        spans[0].span_id, spans[1].span_id,
        "{ctx}: the two sides share one span_id"
    );
    let mut kinds: Vec<i32> = spans.iter().map(|s| s.kind).collect();
    kinds.sort_unstable();
    assert_eq!(
        kinds,
        vec![SpanKind::Server as i32, SpanKind::Client as i32],
        "{ctx}: the two sides are SERVER and CLIENT"
    );

    // TraceQL search sees the trace too.
    let window = format!("start={}&end={}", now_secs - 10, now_secs + 10);
    let ctx = "TraceQL search (shared span)";
    let res = get(
        ZIPKIN_PORT,
        &format!("/api/traces/v1/search?q=%7B%7D&{window}"),
        &[],
        ctx,
    );
    assert_eq!(
        res.status,
        200,
        "{ctx}: body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let json = res.json(ctx);
    assert!(
        json["traces"]
            .as_array()
            .is_some_and(|t| t.iter().any(|tr| tr["traceID"] == trace_hex)),
        "{ctx}: the shared-span trace must appear in search results, body {json}"
    );
}

/// T7 (issue #601 part 4a): **a fetch groups its spans by resource.**
/// Three spans pushed in two `ResourceSpans` — two under `checkout`, one
/// under `payment`, all three in one scope — come back as two
/// `ResourceSpans`, in protobuf and in JSON alike.
#[tokio::test]
async fn a_fetch_groups_spans_by_resource() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_grouped")).await;
    let _guard = spawn_ready(GROUPED_PORT, &db);

    let now_ns = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits u64");
    let trace = [0x6a; 16];
    let trace_hex = hex(&trace);
    let group = |service: &str, spans: Vec<Span>| ResourceSpans {
        resource: Some(Resource {
            attributes: vec![kv("service.name", service)],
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
    };
    let req = ExportTraceServiceRequest {
        resource_spans: vec![
            group(
                "checkout",
                vec![
                    span(trace, [1; 8], "one", now_ns),
                    span(trace, [3; 8], "three", now_ns + 2_000_000),
                ],
            ),
            group(
                "payment",
                vec![span(trace, [2; 8], "two", now_ns + 1_000_000)],
            ),
        ],
    };
    let ctx = "push the grouped trace";
    let res = request(
        GROUPED_PORT,
        "POST",
        "/v1/traces",
        &[],
        Some(("application/x-protobuf", &req.encode_to_vec())),
    )
    .unwrap_or_else(|| panic!("{ctx}: ingest must be reachable"));
    assert_eq!(res.status, 200, "{ctx}");
    live_db::settle_pushed_spans(GROUPED_PORT, &pushed_keys(&req), ctx);

    let shape = |data: &TracesData| -> Vec<Vec<Vec<u8>>> {
        data.resource_spans
            .iter()
            .map(|rs| {
                rs.scope_spans
                    .iter()
                    .flat_map(|ss| &ss.spans)
                    .map(|s| s.span_id.clone())
                    .collect()
            })
            .collect()
    };
    let want = vec![vec![vec![1u8; 8], vec![3u8; 8]], vec![vec![2u8; 8]]];

    let ctx = "GET the grouped trace (protobuf)";
    let res = get(
        GROUPED_PORT,
        &fetch_path(&trace_hex),
        &[("accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}");
    let protobuf = TracesData::decode(res.body.as_slice())
        .unwrap_or_else(|e| panic!("{ctx}: body must prost-decode as TracesData: {e}"));
    assert_eq!(
        shape(&protobuf),
        want,
        "{ctx}: two ResourceSpans, checkout's two spans then payment's one"
    );

    let ctx = "GET the grouped trace (JSON)";
    let res = get(GROUPED_PORT, &fetch_path(&trace_hex), &[], ctx);
    assert_eq!(res.status, 200, "{ctx}");
    let json: TracesData = serde_json::from_slice(&res.body)
        .unwrap_or_else(|e| panic!("{ctx}: protojson must deserialize as TracesData: {e}"));
    assert_eq!(shape(&json), want, "{ctx}: the same two ResourceSpans");
}

/// Extracts the instant series' scalar numeric token
/// (`…"labels":[…],"value":<tok>`) from a raw metrics body and parses it
/// with the std (correctly rounded) parser. Deliberately NOT
/// `res.json()[…].as_f64()`: serde_json's default float parse is
/// best-effort (the `float_roundtrip` feature is off workspace-wide) and
/// mis-decodes some 17-significant-digit tokens by 1 ULP — the decoded
/// assertion would then fire on a byte-correct body (issue #237; observed
/// live on the 1_088_608_058_291_172_412 ns width).
///
/// Issue #464 wave 2 moved the anchor from `"samples":[` to the
/// `],"value":` that closes the series' own `labels` array — the instant
/// body has no `samples` key. The anchor is unambiguous: a LABEL's value
/// is `"value":{`, always preceded by a quote or a comma and never by
/// `]`, and the only other `]` followed by a key is the top-level
/// `],"metrics":`.
fn decoded_instant_sample_bits(body: &[u8], ctx: &str) -> u64 {
    let value_start = find_subslice(body, b"],\"value\":")
        .unwrap_or_else(|| panic!("{ctx}: the instant series carries a scalar value"));
    let rest = &body[value_start..];
    let tail = &rest[10..];
    let end = tail
        .iter()
        .position(|b| *b == b'}' || *b == b',')
        .unwrap_or_else(|| panic!("{ctx}: the value token terminates"));
    let tok = std::str::from_utf8(&tail[..end]).unwrap_or_else(|e| panic!("{ctx}: utf8: {e}"));
    tok.parse::<f64>()
        .unwrap_or_else(|e| panic!("{ctx}: numeric value token: {e}"))
        .to_bits()
}

/// Issue #237 (Tier-1, scale-invariant): a seeded span's duration reaches
/// the HTTP wire as the exact bytes the reference emits for the same
/// width. Widths are derived-first — `1500ms`/`2s` are exactly
/// representable under both rounding forms and prove nothing; the six
/// 17-significant-digit widths (`ns > 2^53`, up to 12 599 days) are the
/// formatter-independent discriminators captured from the pinned
/// reference container (`grafana/tempo:3.0.2@sha256:cda87c21…`,
/// 2026-07-26). Very long spans are valid fixtures: `duration_ns` is
/// `Int64`, ingest does not clamp below `i64::MAX`, and the metrics
/// window predicate filters on span START only.
#[tokio::test(flavor = "multi_thread")]
async fn duration_seconds_reach_the_wire_exactly_as_the_reference_emits_them() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_ulp_it_live")).await;
    let _guard = spawn_ready(ULP_PORT, &db);

    // One single-span service per width (12 discriminating + 3 controls),
    // one `ResourceSpans` per service, one sync protobuf POST /v1/traces.
    // The file's `ingest()`/`span()` helpers hardcode `checkout`/1 ms, so
    // the fixture is built locally. Span start is the file's existing
    // fixture instant; end = start + width.
    let mut widths: Vec<(String, i64, f64)> = Vec::new();
    for (i, (ns, want, _, _)) in REFERENCE_DURATION_SECONDS.iter().enumerate() {
        widths.push((format!("ulp-w{i}"), *ns, *want));
    }
    for (i, (ns, want)) in REFERENCE_DURATION_CONTROLS.iter().enumerate() {
        widths.push((format!("ulp-c{i}"), *ns, *want));
    }
    let start_ns: u64 = 3_100_000_000_000_000_200;
    let resource_spans: Vec<ResourceSpans> = widths
        .iter()
        .enumerate()
        .map(|(i, (svc, ns, _))| {
            let seq = u8::try_from(i + 1).expect("small fixture");
            let mut sp = span([seq; 16], [seq; 8], "ulp-span", start_ns);
            sp.end_time_unix_nano = start_ns + u64::try_from(*ns).expect("positive width");
            ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv("service.name", svc)],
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
                    spans: vec![sp],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }
        })
        .collect();
    let req = ExportTraceServiceRequest { resource_spans };
    let ctx = "seed ULP widths";
    let res = request(
        ULP_PORT,
        "POST",
        "/v1/traces",
        &[],
        Some(("application/x-protobuf", &req.encode_to_vec())),
    )
    .unwrap_or_else(|| panic!("{ctx}: ingest must be reachable"));
    assert_eq!(
        res.status,
        200,
        "{ctx}: sync ingest must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    live_db::settle_pushed_spans(ULP_PORT, &pushed_keys(&req), ctx);

    // Window math in unix SECONDS (magnitude < 10^12), the file's
    // existing fixture idiom; the instant query returns one series with
    // one sample per service.
    for (i, (svc, ns, want)) in widths.iter().enumerate() {
        let query = format!(
            "%7B%20resource.service.name%20%3D%20%22{svc}%22%20%7D%20%7C%20max_over_time(duration)"
        );
        let path = format!(
            "/api/traces/v1/metrics/query?q={query}&start=3099999000&end=3100001000&step=60"
        );
        let ctx = format!("ULP width {ns} ns ({svc})");
        let res = get(ULP_PORT, &path, &[], &ctx);
        assert_eq!(
            res.status,
            200,
            "{ctx}: body {:?}",
            String::from_utf8_lossy(&res.body)
        );
        if i < REFERENCE_DURATION_SECONDS.len() {
            let (_, _, s_lit, t_lit) = &REFERENCE_DURATION_SECONDS[i];
            let probe = WireProbe::body(&res.body);
            assert!(s_lit.denotes(*want), "{ctx}: transcription");
            assert!(s_lit.occurs_in(&probe), "{ctx}: captured bytes on the wire");
            assert!(!t_lit.occurs_in(&probe), "{ctx}: two-rounding bytes");
        }
        // Decoded bit-equality for all 15 widths (controls included),
        // via the correctly rounded std parser on the raw value token.
        assert_eq!(
            decoded_instant_sample_bits(&res.body, &ctx),
            want.to_bits(),
            "{ctx}: decoded bits"
        );
    }
}

/// Issue #237 guard leg (e) for the bytes copy: `occurs_in` is
/// delimiter-sensitive, exercised through the SAME function the live
/// body assertions use, with needles built from the module's own
/// `surrounded_by` (derived text only). Hermetic — needs no ClickHouse
/// and rides the workspace test step on every PR.
#[test]
fn wire_literal_occurs_in_is_delimiter_sensitive() {
    // Hermetic, but it lives in a gated binary: without this the guard
    // would be per-suite-entry, and `--test <suite> <this test>` would
    // still exit 0 in a live CI job with the gate missing (issue #320).
    pulsus_testkit::require_live_gate(pulsus_testkit::CLICKHOUSE_GATE);
    for (ns, want, s_lit, t_lit) in REFERENCE_DURATION_SECONDS {
        assert!(s_lit.denotes(*want), "{ns}: transcription");
        for lit in [s_lit, t_lit] {
            let outside = lit.surrounded_by("prefix", "suffix");
            assert!(!lit.occurs_in(&outside), "{ns}");
            let closed = lit.surrounded_by("{\"value\":", "}");
            assert!(lit.occurs_in(&closed), "{ns}");
            let inside = lit.surrounded_by("{\"value\":", ",\"timestampMs\":\"1\"}");
            assert!(lit.occurs_in(&inside), "{ns}");
        }
    }
}

/// Issue #458 defect A, at the wire: a span summary carries
/// `durationNanos` as the reference's protojson `uint64` — a JSON
/// **string** of nanoseconds (`pkg/tempopb/tempo.proto:160`,
/// `pkg/traceql/engine.go:311` @ v3.0.2) — and carries no `durationMs`
/// anywhere inside `spanSets`. The trace level carries `durationMs`
/// (`pkg/tempopb/tempo.proto:139`) when it is non-zero, so the absence
/// check is scoped to the `spanSets` sub-object rather than the whole
/// body, and the trace level's own disposition is asserted separately per
/// width.
///
/// Three widths, each present for a different reason.
///
/// **`0` is the width that matters most, and it was missing.** protojson
/// omits a default-valued scalar, so a zero-width span comes back from the
/// reference with **no `durationNanos` key at all** — captured against
/// `grafana/tempo@sha256:aa8df8d0…`:
/// `{"spanID":"…","name":"fresh-w0","startTimeUnixNano":"…"}`. A
/// default-valued field is exactly where a hand-written encoder and a
/// protojson encoder part company, because emitting the zero is the
/// natural thing to write and is wrong. This suite shipped for one review
/// round without it, and the unit test beside it pinned our own
/// `"durationNanos":"0"`, so both were green against a false contract.
///
/// `9007199254740993` (2^53 + 1) and `545000` are the widths a
/// `durationMs` field destroys: a JSON number rounds the first to `…992`
/// and a millisecond integer is a different unit entirely — since issue
/// #473 that trace's `durationMs` saturates at the wire field's 32-bit
/// maximum, `4294967295`, because 9007199254 ms is outside it. The
/// second renders `0` as milliseconds.
///
/// Every needle below is a **delimited** byte literal spelled inline —
/// `"durationNanos":"<digits>"`, closing quote included — so
/// `9007199254740992` cannot satisfy the 2^53 + 1 assertion and a longer
/// digit string cannot satisfy the `545000` one. Spelling them inline
/// rather than building them from a variable is also what keeps the
/// issue #237 wire-literal scanner (`metrics_response.rs`, Rule D) able
/// to see that the search is guarded.
#[tokio::test(flavor = "multi_thread")]
async fn span_summaries_carry_duration_nanos_as_a_protojson_string_on_the_wire() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let port = SPAN_DURATION_PORT;
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_span_duration_it_live",
    ))
    .await;
    let _guard = spawn_ready(port, &db);

    // The file's fixture instant; window math below is in unix SECONDS.
    let start_ns: u64 = 3_100_000_000_000_000_200;
    // ONE SINGLE-SPAN TRACE PER WIDTH — the shape the reference captures
    // used. Sharing one trace id would make every trace's root the widest
    // span, so the trace-level assertions below would all be about that
    // one width and the sub-millisecond case could not be tested at all.
    //
    // **This corpus is a deliberate CONTROL and must stay single-span**
    // (issue #464). Its subject is the per-width millisecond-omission
    // boundary and the `uint32`-wrap divergence, and a second span would
    // change the width under test. It therefore cannot discriminate the
    // trace's envelope from the root span's window — under a single-span
    // trace the two are the same number. The test that does discriminate
    // them is
    // `the_trace_level_start_and_duration_are_the_trace_envelope_on_the_wire`,
    // below.
    let spans = vec![
        {
            let mut sp = span([0xa1; 16], [0x04; 8], "huge", start_ns);
            sp.end_time_unix_nano = start_ns + 9_007_199_254_740_993;
            sp
        },
        {
            let mut sp = span([0xa2; 16], [0x05; 8], "tiny", start_ns);
            sp.end_time_unix_nano = start_ns + 545_000;
            sp
        },
        {
            // Zero width: `end == start`. Ingest's `resolve_duration_ns`
            // stores `0`, and the reference emits no `durationNanos` for
            // it.
            let mut sp = span([0xa3; 16], [0x06; 8], "instant", start_ns);
            sp.end_time_unix_nano = start_ns;
            sp
        },
    ];
    ingest(port, spans, "seed issue #458 span durations");

    // -- 2^53 + 1 ns: a JSON number would round it, and the trace-level
    // millisecond field is a different unit AND a narrower domain —
    // 9007199254 ms is above the wire `uint32`, so it saturates
    // (issue #473). The span's own nanoseconds are exact regardless.
    let (body, span_sets) =
        span_duration_probe(port, "huge", &"a1".repeat(16), Some(4_294_967_295));
    let sets = span_sets.as_bytes();
    assert!(
        find_subslice(&body, b"\"durationNanos\":\"9007199254740993\"").is_some(),
        "the raw body must carry the exact delimited field token, got {:?}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        find_subslice(sets, b"\"durationNanos\":\"9007199254740993\"").is_some(),
        "the field must sit inside spanSets: {span_sets}"
    );
    assert!(
        find_subslice(sets, b"durationMs").is_none(),
        "no span summary may carry durationMs: {span_sets}"
    );

    // -- 545 000 ns: sub-millisecond. The span keeps its exact nanoseconds
    // and the TRACE level omits `durationMs` entirely, because 545 000 ns
    // is 0 ms and protojson drops a default-valued uint32. This is the
    // width that shows the trace-level rule is about MILLISECONDS, not
    // about a zero-width trace.
    let (body, span_sets) = span_duration_probe(port, "tiny", &"a2".repeat(16), None);
    let sets = span_sets.as_bytes();
    assert!(
        find_subslice(&body, b"\"durationNanos\":\"545000\"").is_some(),
        "the raw body must carry the exact delimited field token, got {:?}",
        String::from_utf8_lossy(&body)
    );
    assert!(
        find_subslice(sets, b"\"durationNanos\":\"545000\"").is_some(),
        "the field must sit inside spanSets: {span_sets}"
    );
    assert!(
        find_subslice(sets, b"durationMs").is_none(),
        "no span summary may carry durationMs: {span_sets}"
    );

    // -- 0 ns: the field is ABSENT, not `"0"`. Asserted three ways so the
    // gate cannot be satisfied by a rename or by a different rendering of
    // the same zero.
    let (_body, span_sets) = span_duration_probe(port, "instant", &"a3".repeat(16), None);
    let sets = span_sets.as_bytes();
    assert!(
        find_subslice(sets, b"durationNanos").is_none(),
        "protojson omits a default-valued uint64: a zero-width span carries NO durationNanos \
         key, which is what the reference returns for it: {span_sets}"
    );
    assert!(
        find_subslice(sets, b"durationMs").is_none(),
        "no span summary may carry durationMs either: {span_sets}"
    );
    assert!(
        find_subslice(sets, b"\"name\":\"instant\"").is_some(),
        "the zero-width span itself must still be returned — an absent FIELD is not an absent \
         SPAN: {span_sets}"
    );
}

/// Searches for one seeded span by name and returns `(raw response bytes,
/// the re-encoded `spanSets` sub-object)`. The trace level legitimately
/// may carry `durationMs`, so the absence check its callers run has to be
/// scoped to `spanSets` rather than to the whole body. `trace_duration_ms`
/// is the trace level's expected disposition: `Some(ms)` when the field
/// must be present with that value, `None` when the millisecond count is
/// zero and the field must be absent.
fn span_duration_probe(
    port: u16,
    name: &str,
    trace_hex: &str,
    trace_duration_ms: Option<i64>,
) -> (Vec<u8>, String) {
    let query = format!("%7B%20name%20%3D%20%22{name}%22%20%7D");
    let path = format!("/api/traces/v1/search?q={query}&start=3099999000&end=3100001000&limit=5");
    let ctx = format!("search {name}");
    let res = get(port, &path, &[], &ctx);
    assert_eq!(
        res.status,
        200,
        "{ctx}: body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let json = res.json(&ctx);
    let all = json["traces"]
        .as_array()
        .unwrap_or_else(|| panic!("{ctx}: traces array, body {json}"));
    // Selected by TRACE ID, not by position or by count. The throwaway
    // database is keyed on the suite name, so a re-run of this test on the
    // same ClickHouse finds the previous run's traces too; picking by id
    // makes the assertions below deterministic under that accumulation
    // instead of depending on the store being empty.
    let traces: Vec<&serde_json::Value> = all
        .iter()
        .filter(|t| t["traceID"].as_str() == Some(trace_hex))
        .collect();
    assert_eq!(
        traces.len(),
        1,
        "{ctx}: exactly one trace with id {trace_hex}, body {json}"
    );
    // The TRACE level keeps `durationMs`, in MILLISECONDS, under the same
    // protojson omission rule (issue #458 review round 2): present when
    // the millisecond count is non-zero, absent when it is — which
    // includes every SUB-MILLISECOND trace, not only a zero-width one.
    match trace_duration_ms {
        Some(want) => assert_eq!(
            traces[0]["durationMs"].as_i64(),
            Some(want),
            "{ctx}: the trace level must carry durationMs = {want}, body {json}"
        ),
        None => assert!(
            traces[0].get("durationMs").is_none(),
            "{ctx}: a sub-millisecond trace rounds to 0 ms, and the reference omits a \
             default-valued uint32 — the key must be ABSENT, body {json}"
        ),
    }
    let span_sets = serde_json::to_string(&traces[0]["spanSets"])
        .unwrap_or_else(|e| panic!("{ctx}: re-encode spanSets: {e}"));
    (res.body, span_sets)
}

/// Issue #473 at the wire: every integer the search response emits lies
/// inside the domain of the wire field it lands in, and an empty root
/// service renders the reference's own literal marker.
///
/// **Why the whole body, byte for byte.** A strict protobuf-JSON client
/// decodes this body with no per-field recovery: it returns on the first
/// out-of-domain number and the caller gets that error instead of
/// results, so one bad trace discards every trace of the response.
/// Nothing in this repository can run that decoder — there is no Go step
/// and it is not vendored — so what is gated here is the property one
/// layer up: the exact bytes, including the values, the key sets and the
/// keys that must be ABSENT.
///
/// **The four seeded widths are chosen to discriminate, not to be
/// comfortable.**
///
/// * `wd-over` is `4294967296000000` ns — exactly `4294967296` ms, one
///   past the wire field's 32-bit maximum. It is the boundary itself.
/// * `wd-edge` is one nanosecond less and is the control: `4294967295`
///   ms is IN domain and must not move.
/// * `wd-i64max` is a far larger width that must produce the **same**
///   `durationMs` as `wd-over`. Two different inputs, one output, is what
///   saturation means; a wrapping renderer answers `0` and `2148491558`
///   for this pair, and the unclamped `i64` this route used to emit
///   answers `4294967296` and `6123372036854`. Its span's own
///   `durationNanos` stays exact at `9223372036854775807`, because that
///   field is 64-bit unsigned and nothing about it saturates — the case a
///   blanket "clamp everything to 32 bits" fix gets wrong.
/// * `wd-rootless` carries a resource with no attributes, so its
///   `rootServiceName` is empty and renders the marker. The other three
///   bodies carry `"rootServiceName":"checkout"` and so fail together if
///   the substitution is ever made unconditional.
///
/// The NEGATIVE half of the projection has no live coverage and cannot
/// have any: all three mounted write routes funnel through
/// `otlp_traces::resolve_duration_ns`, which clamps `end == 0` and
/// `end < start` to `0`, and the trace envelope is folded with
/// `saturating_add`. It is gated hermetically in
/// `crates/pulsus-server/src/traces_api/search_response.rs`
/// (`negative_widths_and_starts_render_inside_the_wire_domain`), and this
/// sentence is here so nobody reads this suite as covering it.
#[tokio::test(flavor = "multi_thread")]
async fn search_response_integers_stay_inside_their_wire_domain_on_the_wire() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let port = WIRE_DOMAIN_PORT;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_wire_domain_it_live")).await;
    let _guard = spawn_ready(port, &db);

    // The file's fixture instant; window math below is in unix SECONDS.
    const START_NS: u64 = 3_100_000_000_000_000_200;
    // One single-span trace per width: sharing a trace id would make every
    // trace's envelope the widest span's, and three of the four widths
    // could not be tested at all.
    let mut spans = Vec::new();
    for (trace_byte, span_byte, name, end_ns) in [
        (0xa4u8, 0x11u8, "wd-over", 3_104_294_967_296_000_200u64),
        (0xa5, 0x12, "wd-edge", 3_104_294_967_296_000_199),
        // `end - start` overflows an `i64`, so ingest saturates the stored
        // width at `i64::MAX` — which is what makes this the far-larger
        // second input of the saturation pair.
        (0xa6, 0x13, "wd-i64max", 15_000_000_000_000_000_000),
    ] {
        let mut sp = span([trace_byte; 16], [span_byte; 8], name, START_NS);
        sp.end_time_unix_nano = end_ns;
        spans.push(sp);
    }
    ingest(port, spans, "seed issue #473 wire domains");

    // Its own push: the resource carries NO attributes, which is what
    // leaves `rootServiceName` empty.
    let mut rootless = span([0xa7; 16], [0x14; 8], "wd-rootless", START_NS);
    rootless.end_time_unix_nano = 3_100_000_000_042_000_200;
    ingest_rootless(port, vec![rootless], "seed issue #473 rootless trace");

    // (span name, the whole response body). Key order is `serde_json`'s:
    // the workspace does not enable `preserve_order`, so object keys come
    // out sorted.
    let expected: [(&str, &str); 4] = [
        (
            "wd-over",
            r#"{"metrics":{"completedJobs":1,"totalJobs":1},"traces":[{"durationMs":4294967295,"rootServiceName":"checkout","rootTraceName":"wd-over","spanSets":[{"matched":1,"spans":[{"durationNanos":"4294967296000000","name":"wd-over","spanID":"1111111111111111","startTimeUnixNano":"3100000000000000200"}]}],"startTimeUnixNano":"3100000000000000200","traceID":"a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4"}]}"#,
        ),
        (
            "wd-edge",
            r#"{"metrics":{"completedJobs":1,"totalJobs":1},"traces":[{"durationMs":4294967295,"rootServiceName":"checkout","rootTraceName":"wd-edge","spanSets":[{"matched":1,"spans":[{"durationNanos":"4294967295999999","name":"wd-edge","spanID":"1212121212121212","startTimeUnixNano":"3100000000000000200"}]}],"startTimeUnixNano":"3100000000000000200","traceID":"a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5"}]}"#,
        ),
        (
            "wd-i64max",
            r#"{"metrics":{"completedJobs":1,"totalJobs":1},"traces":[{"durationMs":4294967295,"rootServiceName":"checkout","rootTraceName":"wd-i64max","spanSets":[{"matched":1,"spans":[{"durationNanos":"9223372036854775807","name":"wd-i64max","spanID":"1313131313131313","startTimeUnixNano":"3100000000000000200"}]}],"startTimeUnixNano":"3100000000000000200","traceID":"a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6a6"}]}"#,
        ),
        (
            "wd-rootless",
            r#"{"metrics":{"completedJobs":1,"totalJobs":1},"traces":[{"durationMs":42,"rootServiceName":"<root span not yet received>","rootTraceName":"wd-rootless","spanSets":[{"matched":1,"spans":[{"durationNanos":"42000000","name":"wd-rootless","spanID":"1414141414141414","startTimeUnixNano":"3100000000000000200"}]}],"startTimeUnixNano":"3100000000000000200","traceID":"a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7"}]}"#,
        ),
    ];

    let mut bodies: HashMap<&str, Vec<u8>> = HashMap::new();
    for (name, want) in expected {
        let query = format!("%7B%20name%20%3D%20%22{name}%22%20%7D");
        let path =
            format!("/api/traces/v1/search?q={query}&start=3099999000&end=3100001000&limit=5");
        let ctx = format!("wire domain {name}");
        let res = get(port, &path, &[], &ctx);
        assert_eq!(
            res.status,
            200,
            "{ctx}: body {:?}",
            String::from_utf8_lossy(&res.body)
        );
        assert_eq!(
            String::from_utf8_lossy(&res.body),
            want,
            "{ctx}: the whole response body, byte for byte"
        );
        bodies.insert(name, res.body);
    }

    // The discriminating tokens again, each spelled INLINE as a delimited
    // byte string, so a failure names the property that moved rather than
    // only reporting that two long bodies differ — and so the issue #237
    // wire-literal scanner (`metrics_response.rs`, Rule D) can see that
    // every raw-byte search in this file is guarded by a literal needle.
    // Delimited on both sides: `4294967295` is a prefix of
    // `4294967295999999`, and a bare digit needle could not tell the
    // saturated trace field from the exact span one.
    let over = bodies.get("wd-over").expect("wd-over body");
    assert!(
        find_subslice(over, b"\"durationMs\":4294967295").is_some(),
        "the boundary width must SATURATE at the wire uint32 maximum, got {:?}",
        String::from_utf8_lossy(over)
    );
    let edge = bodies.get("wd-edge").expect("wd-edge body");
    assert!(
        find_subslice(edge, b"\"durationMs\":4294967295").is_some(),
        "one nanosecond below the boundary is IN domain and must not move, got {:?}",
        String::from_utf8_lossy(edge)
    );
    let i64max = bodies.get("wd-i64max").expect("wd-i64max body");
    assert!(
        find_subslice(i64max, b"\"durationMs\":4294967295").is_some(),
        "a far larger width must saturate to the SAME number as the boundary one — two \
         different inputs, one output, is what saturation means, got {:?}",
        String::from_utf8_lossy(i64max)
    );
    assert!(
        find_subslice(i64max, b"\"durationNanos\":\"9223372036854775807\"").is_some(),
        "the span's own width is 64-bit unsigned on the wire and nothing about it saturates, \
         got {:?}",
        String::from_utf8_lossy(i64max)
    );
    // Short binding name on purpose: the issue #237 scanner (Rule D)
    // reads one masked line at a time and treats a call whose needle
    // rustfmt wrapped onto the next line as unguarded, so the needle and
    // its haystack have to fit rustfmt's 60-column call-argument budget.
    let rs = bodies.get("wd-rootless").expect("wd-rootless body");
    assert!(
        find_subslice(rs, b"\"rootServiceName\":\"<root span not yet received>\"").is_some(),
        "an empty root service renders the reference's literal marker, unescaped, got {:?}",
        String::from_utf8_lossy(rs)
    );

    // The marker must NOT appear on the three traces that have a service.
    // Asserted here rather than only through the three bodies above so the
    // failure names the rule rather than a diff.
    for name in ["wd-over", "wd-edge", "wd-i64max"] {
        let query = format!("%7B%20name%20%3D%20%22{name}%22%20%7D");
        let path =
            format!("/api/traces/v1/search?q={query}&start=3099999000&end=3100001000&limit=5");
        let ctx = format!("wire domain marker scope {name}");
        let res = get(port, &path, &[], &ctx);
        assert!(
            find_subslice(&res.body, b"\"rootServiceName\":\"checkout\"").is_some(),
            "{ctx}: a present root service is never substituted, got {:?}",
            String::from_utf8_lossy(&res.body)
        );
    }
}

/// Issue #464 at the wire: a trace's `startTimeUnixNano` and `durationMs`
/// are the TRACE's envelope — the earliest span start of the whole trace,
/// and `max(span end) - min(span start)` in integer milliseconds — not the
/// root span's own window. The reference fills both from the spanset
/// (`pkg/traceql/engine.go:294-295` @ v3.0.2), whose writer computes
/// `traceStart` and `traceEnd - traceStart` over every span
/// (`tempodb/encoding/vparquet4/schema.go:558-560`).
///
/// The corpus is adversarial **by construction, and that is asserted
/// before any value is compared**: a root that starts five seconds after
/// its own child, a later child that extends the trace, a child that
/// starts inside the root and ends after it, and a single-span control
/// where the root IS the trace. Three of the four answer differently under
/// the two rules; the fourth agrees under both and is kept as the control.
///
/// This is the end-to-end leg: the corpus goes in through the product
/// ingest path (`POST /v1/traces`, sync) and comes back out of the real
/// search route, so it covers the engine's fold, the retained context and
/// the renderer together rather than any one of them alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_trace_level_start_and_duration_are_the_trace_envelope_on_the_wire() {
    if !should_run() {
        eprintln!(
            "skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse to run this test \
             (see crates/pulsus-server/tests/traces_api_live.rs for setup)"
        );
        return;
    }

    let port = TRACE_ENVELOPE_PORT;
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_envelope_it_live")).await;
    let _guard = spawn_ready(port, &db);

    // The file's fixture instant; window math below is in unix SECONDS.
    const BASE_NS: u64 = 3_100_000_000_000_000_000;

    // (tag / root span name, trace id byte, root start offset, root width,
    //  optional child (start offset, width), expected trace start offset,
    //  expected durationMs).
    struct Case {
        tag: &'static str,
        id: u8,
        root_start_off: u64,
        root_dur: u64,
        child: Option<(u64, u64)>,
        trace_start_off: u64,
        duration_ms: i64,
    }
    let cases = [
        Case {
            // The root starts AFTER its own child (clock skew).
            tag: "env-skew",
            id: 0xe1,
            root_start_off: 5_000_000_000,
            root_dur: 42_000_000,
            child: Some((0, 545_000)),
            trace_start_off: 0,
            duration_ms: 5042,
        },
        Case {
            // A later child extends the trace past the root's end.
            tag: "env-late-child",
            id: 0xe2,
            root_start_off: 0,
            root_dur: 42_000_000,
            child: Some((1_000_000_000, 545_000)),
            trace_start_off: 0,
            duration_ms: 1000,
        },
        Case {
            // A child starts inside the root and ends after it.
            tag: "env-overrun",
            id: 0xe3,
            root_start_off: 0,
            root_dur: 10_000_000,
            child: Some((5_000_000, 30_000_000)),
            trace_start_off: 0,
            duration_ms: 35,
        },
        Case {
            // The control: one span, so the root IS the trace and both
            // rules agree. Kept deliberately — it pins that the envelope
            // rule does not move the ordinary single-span answer.
            tag: "env-only",
            id: 0xe4,
            root_start_off: 0,
            root_dur: 2_500_000_000,
            child: None,
            trace_start_off: 0,
            duration_ms: 2500,
        },
    ];

    // The corpus relation, asserted BEFORE anything is seeded or
    // compared: a narrowed corpus fails here, on the relation, rather
    // than passing under both rules.
    assert!(
        cases.iter().any(|c| c.root_start_off > c.trace_start_off),
        "the corpus must carry a trace whose ROOT starts after the trace does"
    );
    assert!(
        cases
            .iter()
            .filter(|c| c.root_dur != (c.duration_ms as u64) * 1_000_000)
            .count()
            >= 2,
        "the corpus must carry at least two traces whose ROOT width differs from the trace's"
    );

    for case in &cases {
        let trace_id = [case.id; 16];
        let mut spans = Vec::new();
        let root_start = BASE_NS + case.root_start_off;
        let mut root = span(trace_id, [0x01; 8], case.tag, root_start);
        root.end_time_unix_nano = root_start + case.root_dur;
        spans.push(root);
        if let Some((child_off, child_dur)) = case.child {
            let child_start = BASE_NS + child_off;
            let mut child = span(
                trace_id,
                [0x02; 8],
                &format!("{}-child", case.tag),
                child_start,
            );
            child.parent_span_id = vec![0x01; 8];
            child.end_time_unix_nano = child_start + child_dur;
            spans.push(child);
        }
        ingest(port, spans, "seed issue #464 trace envelope");
    }

    for case in &cases {
        let ctx = format!("envelope {}", case.tag);
        let trace_hex = hex(&[case.id; 16]);
        let query = format!("%7B%20name%20%3D%20%22{}%22%20%7D", case.tag);
        let path =
            format!("/api/traces/v1/search?q={query}&start=3099999000&end=3100001000&limit=5");
        let res = get(port, &path, &[], &ctx);
        assert_eq!(
            res.status,
            200,
            "{ctx}: body {:?}",
            String::from_utf8_lossy(&res.body)
        );
        let json = res.json(&ctx);
        let all = json["traces"]
            .as_array()
            .unwrap_or_else(|| panic!("{ctx}: traces array, body {json}"));
        // Selected by TRACE ID, not by position: the throwaway database
        // is keyed on the suite name, so a re-run on the same ClickHouse
        // finds the previous run's traces too.
        let traces: Vec<&serde_json::Value> = all
            .iter()
            .filter(|t| t["traceID"].as_str() == Some(trace_hex.as_str()))
            .collect();
        assert_eq!(
            traces.len(),
            1,
            "{ctx}: exactly one trace with id {trace_hex}, body {json}"
        );
        let trace = traces[0];

        // The ROOT's metadata is still the root span's — the envelope
        // rule moves the two time fields and nothing else.
        assert_eq!(
            trace["rootTraceName"].as_str(),
            Some(case.tag),
            "{ctx}: rootTraceName stays the ROOT SPAN's, body {json}"
        );
        assert_eq!(
            trace["startTimeUnixNano"].as_str(),
            Some((BASE_NS + case.trace_start_off).to_string().as_str()),
            "{ctx}: startTimeUnixNano is the EARLIEST span of the trace, not the root's start, \
             body {json}"
        );
        assert_eq!(
            trace["durationMs"].as_i64(),
            Some(case.duration_ms),
            "{ctx}: durationMs is max(span end) - min(span start) in MILLISECONDS, not the root \
             span's width, body {json}"
        );
    }
}

// ---------------------------------------------------------------------
// Issue #474: absent nullable submessages, and the v2 fetch envelope.
// ---------------------------------------------------------------------

#[derive(Row, serde::Serialize, serde::Deserialize, Debug)]
struct SpanCountRow {
    #[serde(rename = "n")]
    count: u64,
}

/// Wall-clock seconds, for the TTL arithmetic guard below.
fn now_s() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after the epoch")
        .as_secs()
}

/// Issue #474, the PulsusDB leg. Pushes the committed capture's exact
/// `ExportTraceServiceRequest` bytes through the product ingest path, then
/// asserts, over the wire:
///
/// * **Part 1** — each of the four probes' `GET /api/traces/{id}` protobuf
///   body is byte-equal to what the pinned reference build answers for the
///   same trace (the capture's own strings, replayed against the reference
///   by `trace_nullable_wire_differential.rs`). T1/T2/T4 move because the
///   fill materialises what the sender left absent; **T3 must not move** —
///   it carries a non-default status, and an implementation that assigned
///   the default instead of filling only `None` answers 117 bytes there
///   instead of 125.
/// * **Part 2** — `GET /api/v2/traces/{absent}` is `200` with exactly
///   `0a 00 12 00` (protobuf) and exactly `{"trace":{},"metrics":{}}`
///   (JSON), and a populated v2 fetch is field 1 byte-equal to the
///   reference's field 1 followed by exactly `12 00`.
/// * The v1 absent-trace `404 trace not found` is unchanged.
///
/// The push uses `request` directly rather than the `ingest` helper: that
/// helper injects a fixed resource and scope, which would destroy the very
/// absences this fixture exists to carry.
#[tokio::test(flavor = "multi_thread")]
async fn absent_submessages_are_materialized_present_and_empty_on_the_wire() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 (see module docs)");
        return;
    }

    // Hermetic arithmetic guard, before anything is spawned: the frozen
    // fixture must sit comfortably inside the retention this spawn sets,
    // or the rows are dropped by the delete-TTL and every assertion below
    // fails for a reason unrelated to the fill.
    let expiry_s = FIXTURE_START_NS / 1_000_000_000 + u64::from(FIXTURE_RETENTION_DAYS) * 86_400;
    assert!(
        expiry_s > now_s() + 365 * 86_400,
        "the frozen fixture's TTL expiry ({expiry_s}) is less than a year away — raise \
         FIXTURE_RETENTION_DAYS (the delete-TTL saturates at 4294967295, docs/schemas.md §4.1)"
    );

    let capture = wire_capture::load();
    // A re-run against a server still holding the previous run's rows must
    // not be able to make the count assertion pass or fail for the wrong
    // reason. The guard drops on entry AND on exit, including the panicking
    // exit, so no arm of this test can leave the rows behind (issue #523).
    let db = ScopedDb::fresh(pulsus_testkit::test_db(
        "pulsus_traces_nullable_wire_it_live",
    ))
    .await;
    live_db::build_schema_blocking_with_retention(&db, FIXTURE_RETENTION_DAYS);
    let _guard = spawn_ready_with_env(NULLABLE_WIRE_PORT, &db, &[]);

    let push_body = wire_capture::from_hex(&capture.push_body_hex);
    let res = request(
        NULLABLE_WIRE_PORT,
        "POST",
        "/v1/traces",
        &[],
        Some(("application/x-protobuf", &push_body)),
    )
    .expect("push must be reachable");
    assert_eq!(
        res.status,
        200,
        "sync push must succeed, body {:?}",
        String::from_utf8_lossy(&res.body)
    );
    let pushed = ExportTraceServiceRequest::decode(&push_body[..]).expect("an OTLP request");
    live_db::settle_pushed_spans(
        NULLABLE_WIRE_PORT,
        &pushed_keys(&pushed),
        "the captured push",
    );

    // The rows survived retention. A sync `200` means they are flushed and
    // read-visible, so a count of 0 here is the delete-TTL, not a race.
    let client = ChClient::new(live_db::conn_config(&db))
        .await
        .expect("connect to count stored spans");
    let mut stored = 0u64;
    {
        let mut stream = client
            .query_stream::<SpanCountRow>(
                &format!("SELECT count() AS n FROM {db}.spans"),
                &QuerySettings::new(),
            )
            .await
            .expect("count spans");
        while let Some(row) = stream.next().await {
            stored = row.expect("decode count row").count;
        }
    }
    assert_eq!(
        stored, 4,
        "the four fixture spans must be inside retention — a count of 0 here is the delete-TTL \
         dropping the frozen 2023 fixture, not a defect in the fill (the schema keeps \
         {FIXTURE_RETENTION_DAYS} days)"
    );

    // -- Part 1: the four probes over the v1 fetch route -----------------
    for probe in &capture.probes {
        let ctx = format!("[#474] probe {} ({})", probe.name, probe.absent);
        let path = format!("/api/traces/{}", probe.trace_id);
        let res = get(
            NULLABLE_WIRE_PORT,
            &path,
            &[("Accept", "application/protobuf")],
            &ctx,
        );
        assert_eq!(
            res.status,
            200,
            "{ctx}: status (body {:?})",
            String::from_utf8_lossy(&res.body)
        );
        assert_eq!(
            res.content_type(),
            Some("application/protobuf"),
            "{ctx}: content-type"
        );
        assert_eq!(
            wire_capture::to_hex(&res.body),
            probe.v1_protobuf_hex,
            "{ctx}: the protobuf body must be byte-equal to the pinned reference build's answer"
        );
        assert!(has_vary_accept(&res), "{ctx}: must Vary: accept");
    }

    // -- Part 2: the v2 envelope -----------------------------------------
    let absent_path = format!("/api/v2/traces/{}", capture.absent_trace_id);

    let ctx = "[#474] v2 absent protobuf";
    let res = get(
        NULLABLE_WIRE_PORT,
        &absent_path,
        &[("Accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}: an absent trace is 200, never 404");
    assert_eq!(
        res.content_type(),
        Some("application/protobuf"),
        "{ctx}: content-type"
    );
    assert_eq!(
        res.headers.get("content-length").map(String::as_str),
        Some("4"),
        "{ctx}: content-length"
    );
    assert_eq!(
        wire_capture::to_hex(&res.body),
        capture.v2_absent_protobuf_hex,
        "{ctx}: the envelope must carry a length-zero field 1 AND a length-zero field 2"
    );
    assert!(has_vary_accept(&res), "{ctx}: must Vary: accept");

    let ctx = "[#474] v2 absent JSON";
    let res = get(
        NULLABLE_WIRE_PORT,
        &absent_path,
        &[("Accept", "application/json")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}: status");
    assert_eq!(
        res.content_type(),
        Some("application/json"),
        "{ctx}: content-type"
    );
    assert_eq!(
        String::from_utf8_lossy(&res.body),
        capture.v2_absent_json,
        "{ctx}: the `trace` key must be present and empty, not skipped and not `resourceSpans: []`"
    );
    assert!(has_vary_accept(&res), "{ctx}: must Vary: accept");

    // Populated: field 1 byte-equal to the reference's, then exactly the
    // two constant bytes of our own always-empty metrics block. The
    // reference's field 2 is never compared (its counter is not stable —
    // ledger row `traces-v2-fetch-metrics-not-populated`).
    let probe = capture.probe("T1");
    let expected_field1 = wire_capture::from_hex(
        probe
            .v2_trace_field_hex
            .as_deref()
            .expect("T1 carries a v2 trace field in the capture"),
    );
    let ctx = "[#474] v2 populated";
    let res = get(
        NULLABLE_WIRE_PORT,
        &format!("/api/v2/traces/{}", probe.trace_id),
        &[("Accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 200, "{ctx}: status");
    let mut expected = vec![0x0a, 0x5c];
    expected.extend_from_slice(&expected_field1);
    expected.extend_from_slice(&[0x12, 0x00]);
    assert_eq!(
        wire_capture::to_hex(&res.body),
        wire_capture::to_hex(&expected),
        "{ctx}: field 1 must equal the reference's field 1 and the tail must be exactly `1200`"
    );

    // -- The v1 absent-trace 404 must not move ----------------------------
    let ctx = "[#474] v1 absent 404 unchanged";
    let res = get(
        NULLABLE_WIRE_PORT,
        &format!("/api/traces/{}", capture.absent_trace_id),
        &[("Accept", "application/protobuf")],
        ctx,
    );
    assert_eq!(res.status, 404, "{ctx}: status");
    assert_eq!(
        res.content_type(),
        Some("text/plain; charset=utf-8"),
        "{ctx}: content-type"
    );
    assert_eq!(
        String::from_utf8_lossy(&res.body),
        "trace not found",
        "{ctx}: the v1 body is this surface's only live mounting oracle"
    );
}

/// AC8(iv-c) (issue #477): the range route rejects with `422` a group the
/// instant route serves with `200`.
///
/// **Both routes agreed at `2f78c53`**, on the previous metrics SQL, which
/// went with its probes in #602 part 3a. Measured there over four window
/// configurations: `enforce_series_cap` read ONE accessor off the plan, so
/// the two routes executed the same probe string and no request pair,
/// identical but for the route, could return different statuses for a cap
/// reason. What could be told apart at base was the two WINDOWS — the same
/// query at the same cap, one step wider, returned `422` where the narrow
/// one returned `200` — and after that change the window was the only thing
/// separating `range_probe_sql` from `instant_probe_sql` (both went, #602
/// part 3a); the metrics statement caps each form over its own window. So
/// the pair below is exactly that difference, moved from the request into
/// the code.
///
/// Two time-disjoint fixed windows, one spawn, one database. Fixed FUTURE
/// timestamps rather than clock-derived ones — the idiom already in this
/// file — so the corpus is deterministic and sits past the delete TTL by
/// construction rather than by luck. `past_window`'s clock margin was the
/// rule of a suite that went with the previous metrics SQL (#602 part 3a)
/// and existed against the reference's end clamp; this test never contacts the
/// reference and takes no bound from the clock.
///
/// **Run procedure, because it is not obvious and it costs an hour when it
/// bites.** Point the spawn at a ClickHouse at or above the minimum
/// supported version. A serving process pointed at an older one does not
/// exit: the reconnect loop does not branch on error kind, so it retries
/// the permanently unsatisfiable version refusal on the transient path
/// forever (0.5, 1, 2, 4, 8, 16, then 30 s indefinitely) and `/ready`
/// answers `503` for the life of the process. `schema/schema.sh` is the surface
/// that exits nonzero with the refusal text. And a readiness poll started
/// with the process is connection-refused (`curl` prints `000`, exit 7)
/// until the listener binds; that is the process still starting, not a
/// failure.
#[tokio::test(flavor = "multi_thread")]
async fn the_range_route_rejects_a_group_the_instant_route_serves() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    // A re-run against a server still holding the previous run's rows must
    // not be able to make the cap assertions pass or fail for the wrong
    // reason. The guard drops on entry AND on exit (issue #523): before it,
    // this test dropped only on entry and left its rows resident between
    // runs.
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_cap")).await;
    let _child = spawn_ready_with_env(CAP_PROBE_PORT, &db, &[("PULSUS_TRACEQL_MAX_SERIES", "1")]);

    // E: `cap-b` sits at exactly `aE`, which the half-open instant window
    // excludes and the right-closed range window includes.
    const E_START: u64 = 3_099_999_000;
    const E_END: u64 = 3_099_999_300;
    // L: `cap-d` sits in the leading step `(aS - 60, aS)`, which the range
    // window reads and the instant window does not.
    const L_START: u64 = 3_100_002_000;
    const L_END: u64 = 3_100_002_300;
    const NS: u64 = 1_000_000_000;

    for (service, id, at_s) in [
        ("cap-a", 0xa1u8, E_START + 30),
        ("cap-b", 0xb2, E_END),
        ("cap-c", 0xc3, L_START + 30),
        ("cap-d", 0xd4, L_START - 30),
    ] {
        let mut trace_id = [0u8; 16];
        trace_id[15] = id;
        let mut span_id = [0u8; 8];
        span_id[7] = id;
        ingest_as(
            CAP_PROBE_PORT,
            service,
            vec![span(trace_id, span_id, "op", at_s * NS)],
            service,
        );
    }

    const CAP_BODY: &str = "query too broad: trace metrics by() resolved at least 2 series, exceeding the \
         1-series cap";
    let expression = "q=%7B%7D%20%7C%20count_over_time%28%29%20by%28resource.service.name%29";

    for (name, start_s, end_s, served) in [
        ("E: a group at exactly aE", E_START, E_END, "cap-a"),
        ("L: a group in the leading step", L_START, L_END, "cap-c"),
    ] {
        let query = format!("?{expression}&start={start_s}&end={end_s}&step=60");

        let ctx = format!("{name} — range route");
        let res = get(
            CAP_PROBE_PORT,
            &format!("/api/traces/v1/metrics/query_range{query}"),
            &[],
            &ctx,
        );
        let body = assert_error_body(&res, 422, &ctx);
        assert_eq!(body, CAP_BODY, "{ctx}");

        // Control, SAME query string, same cap, same window: the instant
        // route serves it, because the instant probe sees one group. A
        // single shared probe cannot satisfy both halves — which is why
        // this pair, and not the `422` on its own, is the assertion.
        let ctx = format!("{name} — instant route control");
        let res = get(
            CAP_PROBE_PORT,
            &format!("/api/traces/v1/metrics/query{query}"),
            &[],
            &ctx,
        );
        assert_eq!(
            res.status,
            200,
            "{ctx}: a rejection here means the two probes are one probe, body {:?}",
            String::from_utf8_lossy(&res.body)
        );
        let json = res.json(&ctx);
        assert_eq!(
            json["series"].as_array().map(Vec::len),
            Some(1),
            "{ctx}: exactly the in-window group, body {json}"
        );
        assert_eq!(
            json["series"][0]["labels"][0]["key"].as_str(),
            Some("resource.service.name"),
            "{ctx}: body {json}"
        );
        assert_eq!(
            json["series"][0]["labels"][0]["value"]["stringValue"].as_str(),
            Some(served),
            "{ctx}: body {json}"
        );
        assert!(
            json["series"][0].get("samples").is_none(),
            "{ctx}: the instant body shape is untouched by this issue, body {json}"
        );
    }
}

/// Issue #502, issue #602 part 2b: **the candidate ceiling does not bound a
/// search.** The route's only engine is the search statement, which has no
/// candidate phase, so `PULSUS_TRACEQL_MAX_CANDIDATES` neither truncates
/// the answer nor marks it incomplete, and the request `limit` alone
/// decides the trace count:
///
/// ```text
///   ceiling=1     limit=10  ->  3 traces, {"completedJobs":1,"totalJobs":1}
///   ceiling=2     limit=10  ->  3 traces, {"completedJobs":1,"totalJobs":1}
///   ceiling=1000  limit=10  ->  3 traces, {"completedJobs":1,"totalJobs":1}
///   ceiling=1000  limit=1   ->  1 trace,  {"completedJobs":1,"totalJobs":1}
/// ```
///
/// Timestamps are FIXED and in the future, the idiom this file already
/// uses: the corpus spans and the search window are both literals
/// (`START_S`/`END_S`, 2068-04-01), and the test body makes no wall-clock
/// call at all, so there is no second anchor for the first to drift
/// against.
#[tokio::test(flavor = "multi_thread")]
async fn the_candidate_ceiling_does_not_bound_a_search() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    // The trace COUNT is the assertion, so a re-run must not find the
    // previous run's rows. The guard drops on entry AND on exit, including
    // the panicking exit (issue #523).
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_ceiling")).await;

    const NS: u64 = 1_000_000_000;
    const START_S: u64 = 3_100_500_000;
    const END_S: u64 = 3_100_500_300;

    let high = spawn_ready_with_env(
        CEILING_HIGH_PORT,
        &db,
        &[("PULSUS_TRACEQL_MAX_CANDIDATES", "1000")],
    );
    for (service, id, at_s) in [
        ("ceil-a", 0xa1u8, START_S + 30),
        ("ceil-b", 0xb2, START_S + 60),
        ("ceil-c", 0xc3, START_S + 90),
    ] {
        let mut trace_id = [0u8; 16];
        trace_id[15] = id;
        let mut span_id = [0u8; 8];
        span_id[7] = id;
        ingest_as(
            CEILING_HIGH_PORT,
            service,
            vec![span(trace_id, span_id, "op", at_s * NS)],
            service,
        );
    }
    let one = spawn_ready_with_env(
        CEILING_ONE_PORT,
        &db,
        &[("PULSUS_TRACEQL_MAX_CANDIDATES", "1")],
    );
    let two = spawn_ready_with_env(
        CEILING_TWO_PORT,
        &db,
        &[("PULSUS_TRACEQL_MAX_CANDIDATES", "2")],
    );

    let complete = serde_json::json!({"completedJobs": 1, "totalJobs": 1});

    for (name, port, limit, want_traces, want_metrics) in [
        ("ceiling=1 limit=10", CEILING_ONE_PORT, 10, 3, &complete),
        ("ceiling=2 limit=10", CEILING_TWO_PORT, 10, 3, &complete),
        ("ceiling=1000 limit=10", CEILING_HIGH_PORT, 10, 3, &complete),
        ("ceiling=1000 limit=1", CEILING_HIGH_PORT, 1, 1, &complete),
    ] {
        let ctx = format!("[#502] {name}");
        let path =
            format!("/api/traces/v1/search?q=%7B%7D&start={START_S}&end={END_S}&limit={limit}");
        let res = get(port, &path, &[], &ctx);
        assert_eq!(
            res.status,
            200,
            "{ctx}: status, body {:?}",
            String::from_utf8_lossy(&res.body)
        );
        let json = res.json(&ctx);
        assert_eq!(
            json["traces"].as_array().map(Vec::len),
            Some(want_traces),
            "{ctx}: trace count, body {json}"
        );
        assert_eq!(
            json["metrics"], *want_metrics,
            "{ctx}: the ceiling must not mark the search incomplete, body {json}"
        );
        // Issue #464 retired the invented wire field; no shape of this
        // request may bring it back.
        assert!(
            find_subslice(&res.body, b"\"partial\"").is_none(),
            "{ctx}: the response must carry no `partial` field, body {:?}",
            String::from_utf8_lossy(&res.body)
        );
    }

    drop(two);
    drop(one);
    drop(high);
}

/// Finished statements in `system.query_log` matching `cond`.
async fn finished(client: &ChClient, cond: &str) -> u64 {
    let mut stream = client
        .query_stream::<SpanCountRow>(
            &format!(
                "SELECT count() AS n FROM system.query_log WHERE type = 'QueryFinish' AND {cond}"
            ),
            &QuerySettings::new(),
        )
        .await
        .expect("read query_log");
    let mut statements = 0;
    while let Some(row) = stream.next().await {
        statements = row.expect("decode count row").count;
    }
    statements
}

/// **T10 (issue #614): every trace read names its statements.** One span
/// seeded now; search, tags, tag values, a metrics range and the service
/// graph over the last ten minutes each answer `200` with an
/// `X-Pulsus-Query-Id` of their own, at least one finished statement
/// carries that id as `log_comment`, and exactly those statements are the
/// ones numbered `<id>-<n>`.
#[tokio::test(flavor = "multi_thread")]
async fn every_trace_read_route_names_its_statements_with_the_request_id() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_reqid")).await;
    let _server = spawn_ready(REQUEST_ID_PORT, &db);
    let now_s = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after 1970")
        .as_secs();
    ingest(
        REQUEST_ID_PORT,
        vec![span(
            [0x61; 16],
            [0x62; 8],
            "op",
            (now_s - 60) * 1_000_000_000,
        )],
        "T10 seed",
    );
    let (start, end) = (now_s - 600, now_s + 60);
    let paths = [
        format!(
            "/api/traces/v1/search?q=%7B%20resource.service.name%20%3D%20%22checkout%22%20%7D\
             &start={start}&end={end}"
        ),
        format!("/api/traces/v1/tags?start={start}&end={end}"),
        format!("/api/traces/v1/tag/service.name/values?start={start}&end={end}"),
        format!(
            "/api/traces/v1/metrics/query_range?q=%7B%7D%20%7C%20rate%28%29\
             &start={start}&end={end}&step=60s"
        ),
        format!("/api/traces/v1/service_graph?start={start}&end={end}"),
    ];
    let mut seen: Vec<(String, String)> = Vec::new();
    for path in paths {
        let res = get(REQUEST_ID_PORT, &path, &[], &path);
        assert_eq!(
            res.status,
            200,
            "T10: {path}: {}",
            String::from_utf8_lossy(&res.body)
        );
        assert_query_id(&res, &path);
        let id = res.headers["x-pulsus-query-id"].clone();
        assert!(
            seen.iter().all(|(_, o)| *o != id),
            "T10: {path} repeats {id}"
        );
        seen.push((path, id));
    }
    let client = ChClient::new(live_db::conn_config(&db))
        .await
        .expect("connect");
    client
        .execute(
            "SYSTEM FLUSH LOGS",
            &QuerySettings::new(),
            pulsus_clickhouse::Idempotency::Idempotent,
        )
        .await
        .expect("flush logs");
    for (path, id) in &seen {
        let named = finished(&client, &format!("log_comment = '{id}'")).await;
        let numbered = finished(&client, &format!("query_id LIKE '{id}-%'")).await;
        assert!(named >= 1, "T10: {path}: no statement carries {id}");
        assert_eq!(named, numbered, "T10: {path}: named and numbered differ");
    }
}

/// Issue #1120: ClickHouse sends a trace as one row in blocks of 1 MiB, and
/// a block may end inside an attribute's value. 4,000 spans of three
/// attributes and one span whose `note` is longer than a block come back
/// whole from every route that returns a trace.
#[tokio::test(flavor = "multi_thread")]
async fn a_trace_of_several_blocks_is_answered_whole() {
    if !should_run() {
        eprintln!("skipping: set PULSUS_TEST_CLICKHOUSE=1 with a live ClickHouse");
        return;
    }
    let db = ScopedDb::fresh(pulsus_testkit::test_db("pulsus_traces_api_it_large")).await;
    let _server = spawn_ready(LARGE_TRACE_PORT, &db);
    let trace = [0x11; 16];
    let start_ns = (now_s() - 60) * 1_000_000_000;
    let mut sent: Vec<Span> = (1..=4_000u64)
        .map(|number| Span {
            attributes: vec![
                kv("http.method", "GET"),
                kv("http.route", &format!("/orders/{number}")),
                kv("note", &format!("{number:08}").repeat(25)),
            ],
            ..span(trace, number.to_be_bytes(), "op", start_ns + number)
        })
        .collect();
    sent.push(Span {
        attributes: vec![kv("note", &"long note, ".repeat(100_000))],
        ..span(trace, 4_001u64.to_be_bytes(), "op", start_ns + 4_001)
    });
    for (push, spans) in sent.chunks(2_001).enumerate() {
        ingest(LARGE_TRACE_PORT, spans.to_vec(), &format!("push {push}"));
    }

    let as_sent = |spans: Vec<&Span>| -> Vec<(Vec<u8>, Vec<KeyValue>)> {
        let mut by_id: Vec<_> = spans
            .into_iter()
            .map(|span| {
                let mut attributes = span.attributes.clone();
                attributes.sort_by(|one, other| one.key.cmp(&other.key));
                (span.span_id.clone(), attributes)
            })
            .collect();
        by_id.sort_by(|one, other| one.0.cmp(&other.0));
        by_id
    };
    let expected = as_sent(sent.iter().collect());
    let trace_hex = hex(&trace);
    for path in [
        fetch_path(&trace_hex),
        format!("{}/json", fetch_path(&trace_hex)),
        format!("/api/traces/{trace_hex}"),
        format!("/api/v2/traces/{trace_hex}"),
    ] {
        let response = get(
            LARGE_TRACE_PORT,
            &path,
            &[("accept", "application/json")],
            &path,
        );
        assert_eq!(
            response.status,
            200,
            "{path}: {}",
            String::from_utf8_lossy(&response.body[..response.body.len().min(300)])
        );
        let mut body = response.json(&path);
        if path.starts_with("/api/v2/") {
            body = body["trace"].take();
        }
        let answer: TracesData = serde_json::from_value(body)
            .unwrap_or_else(|error| panic!("{path}: not a trace: {error}"));
        let answered = as_sent(spans_of(&answer));
        assert_eq!(answered.len(), expected.len(), "{path}: spans");
        for (got, want) in answered.iter().zip(&expected) {
            assert!(got == want, "{path}: span {} differs", hex(&want.0));
        }
    }
}
