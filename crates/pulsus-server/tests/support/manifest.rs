//! The single source of truth for issue #36's exhaustive API conformance
//! matrix: every mounted route, its HTTP method matrix, its mode/flag
//! gate, its documented-vs-planned status, and a representative set of
//! invalid-param cases with the exact error shape the architect plan pins
//! — the `(status, errorType)` JSON envelope on `prom_api`, and
//! `text/plain` on the LogQL surface (issue #264), the traces surface
//! (issue #384) and the ingest families. "Plain text" is not one
//! contract: see [`PlainTextWriter`], whose writers differ on two
//! INDEPENDENT axes (the trailing byte, and `nosniff`).
//!
//! Shared by both test binaries via `#[path = "support/manifest.rs"] mod
//! manifest;` (a `tests/` subdirectory, so cargo never builds this file as
//! its own test binary — matches the architect plan's file layout):
//! `route_inventory.rs` compares [`route_manifest`]'s `Mounted` set against
//! a hermetic source-scan of the router modules and checks the docs-gap
//! (no ClickHouse, `ci` job); `api_conformance.rs` expands
//! [`route_manifest`] × case-classes into live HTTP requests against a
//! spawned `pulsusdb` (`schema-it` job).
//!
//! This module is intentionally hand-authored data, not derived from the
//! router at runtime (axum has no route-introspection API, per the
//! architect plan) — `route_inventory.rs`'s source scan is what keeps it
//! from silently drifting out of sync with `src/**`.

#![allow(dead_code)]

// ---------------------------------------------------------------------
// Core types
// ---------------------------------------------------------------------

/// An HTTP method as it appears in a `.route(path, get(...).post(...))`
/// chain. Deliberately a closed set matching this codebase's router style
/// (`get`/`post`/`put`/`delete`/`patch`) — the drift guard hard-fails on
/// any other verb it finds in source (see `route_inventory.rs`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Method {
    Get,
    Post,
    Put,
    Delete,
    Patch,
}

impl Method {
    pub fn as_str(self) -> &'static str {
        match self {
            Method::Get => "GET",
            Method::Post => "POST",
            Method::Put => "PUT",
            Method::Delete => "DELETE",
            Method::Patch => "PATCH",
        }
    }

    /// Maps a router-chain verb identifier (`"get"`, `"post"`, ...) to its
    /// [`Method`] — the drift guard's method-chain parser uses this;
    /// `None` on anything else (a signal to hard-fail, not to skip).
    pub fn from_chain_ident(ident: &str) -> Option<Method> {
        match ident {
            "get" => Some(Method::Get),
            "post" => Some(Method::Post),
            // Issue #901: `POST` with a refused push logged.
            "crate::refused_push::post" => Some(Method::Post),
            "put" => Some(Method::Put),
            "delete" => Some(Method::Delete),
            "patch" => Some(Method::Patch),
            _ => None,
        }
    }
}

/// Which handler family a route belongs to — drives which envelope/
/// content-type assertions `api_conformance.rs` applies to its success and
/// error responses (v2/v3/v4 plan deltas: OTLP protobuf, remote-write
/// empty/plain-text, JSON query envelopes are three structurally distinct
/// families, never assumed to share one shape).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    /// `/ready`, `/metrics` — always unauthenticated, never gated by mode.
    OpsPublic,
    /// `/config`, `/buildinfo` — authed (when configured), never gated by
    /// mode.
    OpsAuthed,
    /// `/v1/logs`, `/v1/metrics`, `/v1/traces` (OTLP protobuf),
    /// `/api/v1/write` (remote-write) — two structurally distinct envelope
    /// families (three OTLP `Export*ServiceResponse` types + remote-write's
    /// empty-body shape); `api_conformance.rs` dispatches on the concrete
    /// path, not just this variant.
    Ingest,
    /// `/api/logs/v1/*` and its `/loki/api/v1/*` alias — a JSON success
    /// envelope (`{"status","data",...}`), but a BARE `text/plain` error
    /// body: the message and nothing else, matching the reference's
    /// `WriteError` (`pkg/util/server/error.go:46-52 @ v3.7.4`, issue
    /// #264).
    LogsQuery,
    /// `GET /api/logs/v1/tail` and its `/loki/api/v1/tail` alias (issue
    /// #74) — a WebSocket route. The generic matrix cannot drive it (a
    /// full upgrade handshake never fits `Connection: close` HTTP), so
    /// it is special-cased at the dispatch site (`assert_tail_route`)
    /// exactly as `Surface::Ingest`/`TracesFetch` are. Mounting oracle,
    /// empirically pinned by
    /// `logs_api/tail.rs::bare_get_without_upgrade_headers_is_the_pinned_rejection_status`:
    /// a bare GET (no upgrade headers) returns axum's `400` plain-text
    /// `WebSocketUpgrade` rejection ("Connection header did not include
    /// 'upgrade'") — an unmounted path returns the EMPTY 404 instead.
    /// `success_status` carries that pinned 400. Param/shape errors are
    /// the LogsQuery bare `text/plain` body, asserted with real upgrade
    /// headers in `assert_tail_route`; slot exhaustion is `429` (its own
    /// dedicated spawn).
    LogsTail,
    /// `GET /api/logs/v1/stats` and its `/loki/api/v1/index/stats` alias
    /// (issue #74, docs/api.md §2.5) — success is the bare
    /// `{"streams","chunks","entries","bytes"}` object (no status/data
    /// envelope); against this suite's empty databases every field is 0
    /// — the mounting oracle. Errors are the LogsQuery bare `text/plain`
    /// body.
    LogsStats,
    /// `GET|POST /api/logs/v1/detected_labels` and its
    /// `/loki/api/v1/detected_labels` alias (issue #170, docs/api.md
    /// §2.6) — success is the bare `{"detectedLabels":[...]}` object (the
    /// reference wire shape, no status/data envelope); against this
    /// suite's empty databases the exact body is `{"detectedLabels":[]}`
    /// — the mounting oracle. Errors are the LogsQuery bare `text/plain`
    /// body (including for a pipeline in `query`, which the matchers-only
    /// parse rejects).
    LogsDetectedLabels,
    /// `GET|POST /api/logs/v1/detected_fields` and its
    /// `/loki/api/v1/detected_fields` alias (issue #170, docs/api.md
    /// §2.6) — success is the bare `{"fields":[...],"limit":N}` object;
    /// against this suite's empty databases the exact body is the
    /// reference's bare `{}` (issue #258: `fields` is `omitempty` and
    /// `limit` is only assigned when fields exist; the additive
    /// `pulsus_partial` key is absent on complete results). That body is
    /// NOT the mounting oracle — `{}` identifies no handler — so
    /// `api_conformance::assert_detected_fields_handler_identity` proves
    /// mounting from the `X-Pulsus-Explain` fingerprint instead. Errors
    /// are the LogsQuery bare `text/plain` body.
    LogsDetectedFields,
    /// `GET|POST /api/logs/v1/detected_field/{name}/values` and its
    /// `/loki/api/v1/detected_field/{name}/values` alias (issue #482,
    /// docs/api.md §2.6.5) — success is the bare
    /// `{"limit":N,"values":[...]}` object; against this suite's empty
    /// databases the exact body is the bare `{}`, the same empty shape
    /// `/detected_fields` uses (`values` is only ever emitted alongside
    /// `limit`, and neither appears when nothing was found). That body is
    /// NOT the mounting oracle — `{}` identifies no handler — so
    /// `api_conformance::assert_detected_field_values_handler_identity`
    /// proves mounting from the `X-Pulsus-Explain` fingerprint instead.
    /// Errors are the LogsQuery bare `text/plain` body.
    LogsDetectedFieldValues,
    /// `/api/v1/*` — the Prometheus HTTP API JSON query envelope
    /// (`{"status","errorType","error"}`, no `position`). The one query
    /// surface that keeps a JSON error envelope, because upstream
    /// Prometheus writes one — see [`ExpectedError::Json`].
    PromApi,
    /// `/api/traces/v1/trace/{traceId}[/json]` (issue #55) — success is an
    /// OTLP `TracesData` body (JSON or protobuf by `Accept`); errors are
    /// always the bare `text/plain` body of
    /// [`PlainTextWriter::TempoFrontendResponse`] (issue #384), whatever
    /// the `Accept`. Against the conformance suite's empty databases the
    /// "success" of a well-formed request is the mounted-but-absent `404`
    /// `trace not found` — which doubles as the mounting oracle (an
    /// unmounted path returns axum's *empty* 404 instead). That body being
    /// NON-EMPTY is a named residual divergence: Tempo answers an absent
    /// trace with no body and no `Content-Type` at all, and matching it
    /// would leave this surface with no live mounting oracle
    /// (`route_inventory` is a hermetic SOURCE scan and proves nothing
    /// about a running spawn). See docs/api.md §4.1 and
    /// `traces-absent-trace-404-body` in
    /// docs/benchmarks/traces-differential-ledger.md. Asserted by the
    /// dedicated `assert_traces_fetch_route` (the generic matrix's
    /// sibling-404 suffix trick would mutate the trailing `{traceId}` param
    /// into a 400, not an unrouted 404).
    TracesFetch,
    /// `GET /api/v2/traces/{traceId}` (issue #474) — the same point read
    /// as [`TracesFetch`], wrapped in the v2 envelope
    /// (`traces_api/fetch_v2.rs`). The one behavioural difference is the
    /// whole reason the route exists: an absent trace is `200` with a
    /// present-but-empty trace, not `404`. Against this suite's empty
    /// databases the "success" of a well-formed request is therefore a
    /// `200` whose protobuf body is exactly `0a 00 12 00` and whose JSON
    /// body is exactly `{"trace":{},"metrics":{}}` — that non-empty body
    /// is the mounting oracle (an unmounted path returns axum's empty
    /// `404`). Errors are the bare `text/plain` body of
    /// [`PlainTextWriter::TempoFrontendResponse`], as on the v1 twin.
    /// Asserted by the dedicated `assert_traces_fetch_v2_route` for the
    /// same reason `TracesFetch` needs one: the generic matrix's
    /// sibling-404 suffix trick mutates the trailing `{traceId}` param
    /// into a 400, not an unrouted 404.
    TracesFetchV2,
    /// `GET /api/traces/v1/search` (issue #57) — success is the
    /// documented docs/api.md §4.2 envelope
    /// (`{"traces":[...],"metrics":{"completedJobs","totalJobs"}}` —
    /// `metrics` is `tempopb.SearchMetrics` and nothing else, issue
    /// #464), not the `{"status","data"}` query envelope; against this suite's empty
    /// databases a well-formed request returns the empty envelope 200,
    /// which doubles as the mounting oracle. Errors are the bare
    /// `text/plain` body of [`PlainTextWriter::TempoFrontendResponse`]
    /// (issue #384); a TraceQL parse error's byte offset travels inside
    /// the message.
    TracesSearch,
    /// `GET /api/traces/v1/metrics/{query_range,query}` (issue #59/#182,
    /// docs/api.md §4.4) — success is the **Tempo-native** `{series,
    /// metrics}` body (issue #182 replaced the Prometheus query envelope;
    /// these endpoints are Tempo-datasource-only). Against this suite's
    /// empty databases a well-formed request is the mounting oracle:
    /// `query_range` → 200 with ONE `__name__`-labelled series carrying
    /// every bucket on the axis and no `value` on any of them: the base
    /// query is `{} | rate()`, an ungrouped counting shape, and those are
    /// dense by construction (issue #477). Answering that grid rather than
    /// `{"series":[]}` when nothing at all is stored is a deliberate
    /// divergence — `traceql-metrics-zero-fill-without-a-block` in
    /// docs/benchmarks/traces-differential-ledger.md. `query` → 200 with
    /// exactly one `__name__`-labelled series carrying a SCALAR `value` and
    /// no `samples` array (issue #464 wave 2: the instant route returns
    /// `tempopb.QueryInstantResponse`, `pkg/tempopb/tempo.proto:346-355` @
    /// v3.0.2), whose zero `value` is omitted entirely (protojson
    /// default-omission; a `uniqExact` with no `GROUP BY` always returns
    /// one row). Errors are the bare
    /// `text/plain` body of [`PlainTextWriter::TempoFrontendResponse`]
    /// (issue #384); a TraceQL parse error's byte offset travels inside
    /// the message; on the range route more than 10,000 steps is the
    /// reference's 400 (issue #596 part 1), and on the instant route the
    /// static point-cap rejection is a 422 (the bounded-response
    /// contract).
    TracesMetrics,
    /// `GET /api/traces/v1/service_graph` (issue #173, M7-E1, docs/api.md
    /// §4.5) — success is the documented native envelope
    /// `{"edges":[...],"truncated":<bool>}` (NOT the Prometheus query
    /// envelope: `Surface::TracesMetrics` is not reused). Against this
    /// suite's empty databases a well-formed request returns exactly
    /// `{"edges":[],"truncated":false}` with 200 — the mounting oracle (an
    /// unmounted path would 404 instead). Errors are the bare `text/plain`
    /// body of [`PlainTextWriter::TempoFrontendResponse`] (issue #384),
    /// never carrying a byte offset. This is a PulsusDB-native surface
    /// with no Tempo-compat alias (the interop reference has no
    /// service-graph HTTP endpoint) — it takes the §4 container because it
    /// is a §4 route, written by the same responder.
    TracesGraph,
    /// `GET /api/traces/v1/error_origins` (issue #871, docs/api.md §4.6): an
    /// empty database answers the empty envelope.
    TracesErrorOrigins,
    /// `GET /api/traces/v1/tags` and `/api/traces/v1/tag/{tag}/values`
    /// (issue #58, docs/api.md §4.3) — success is the documented native
    /// envelope (`{"scopes":[...],"truncated":...}` /
    /// `{"tagValues":[...],"truncated":...}`); against this suite's empty
    /// databases a well-formed request returns 200 with an empty
    /// `tagValues` on the values route and the static `intrinsic` scope
    /// alone on the names route (issue #475 — the vocabulary is
    /// unconditional, never gated on store contents) — the mounting
    /// oracle. The values route's `base_query` carries a
    /// NON-TRIVIAL `q=` on purpose: `q` is adjudicated accept-and-ignore
    /// (superset semantics), so the cell proves a 200, never a 400.
    /// Unlike `TracesFetch`, the middle `{tag}` param with a trailing
    /// static `/values` is compatible with the generic matrix (the
    /// sibling-404 suffix yields a genuinely unrouted path). Errors are
    /// the bare `text/plain` body of
    /// [`PlainTextWriter::TempoFrontendResponse`] (issue #384), never
    /// carrying a byte offset.
    TracesTags,
    /// The T9 v2 Tempo tag-discovery aliases `/api/v2/search/tags` and
    /// `/api/v2/search/tag/{tag}/values` (issue #61, docs/api.md §8.1) —
    /// reshaping, not pure bindings: the native §4.3 scoped/typed shapes
    /// MINUS the PulsusDB-only top-level `truncated` field (Tempo's v2
    /// wire has no equivalent). Against this suite's empty databases a
    /// well-formed request returns 200 with NO `truncated` key —
    /// `{"tagValues":[]}` on the values route, and the static
    /// `intrinsic` scope alone on the names route (issue #475) — the
    /// mounting oracle. Errors are native-identical (shared param
    /// parsing and the same #384 responder), never carrying a byte
    /// offset. The seeded non-empty wire-shape proof lives in
    /// `traces_tags_live.rs`.
    TracesTagsV2,
    /// The T9 v1 Tempo tag-discovery aliases `/api/search/tags` and
    /// `/api/search/tag/{tag}/values` (issue #61, docs/api.md §8.1) —
    /// Tempo's legacy flat shapes: `{"tagNames":[<bare strings>]}` /
    /// `{"tagValues":[<bare strings>]}` (scope, value types, and
    /// `truncated` all projected away server-side). Empty-DB mounting
    /// oracle: the flat empty envelope 200, with neither a `scopes` nor
    /// a `truncated` key — load-bearing since issue #475: an unscoped
    /// listing on this route carries the catalog keys ONLY, never the
    /// static intrinsic names the two scoped routes return against the
    /// same empty database. Errors native-identical (the same #384
    /// responder), never carrying a byte offset. Seeded proof in
    /// `traces_tags_live.rs`.
    TracesTagsV1,
    /// `GET /api/echo` (issue #61) — Tempo's constant liveness echo:
    /// `200` with the exact body `echo` (`text/plain; charset=utf-8`,
    /// axum's `&'static str` response), no I/O, no pool. The body text
    /// is the mounting oracle; the route has no error cases.
    Echo,
    /// `/admin/…` (issue #746) — always mounted, behind the admin pair, HTML
    /// or JSON.
    Admin,
    /// The profiles query API's `GET` routes (issue #821, docs/api.md
    /// §5): `types`, `labels`, `label/{name}/values` and `series`, `merge`
    /// (#823), `select_series` (#824), `render`, `render-diff` and
    /// `label-values` (#829), native and at their three compat paths, and
    /// `stats` (#830). Success
    /// is the method's JSON response message; against this suite's empty
    /// databases the base window ends before the lookback floor, so the
    /// body is `{}` and nothing is read, except the render routes' answers
    /// (`api_conformance.rs`). Errors are the Connect JSON body
    /// `{"code","message"}`.
    ProfilesQuery,
    /// The profiles query API's Connect paths (issue #821): the methods at
    /// `/querier.v1.QuerierService/<M>` (compat) and
    /// `/api/profiles/v1/querier.v1.QuerierService/<M>` (native), `POST`
    /// only, and issue #830's settings service and the two unimplemented
    /// services, each a `{name}` template answering `501`, and issue #831's
    /// ad hoc upload service. The base request
    /// is a JSON body; success and errors as [`Surface::ProfilesQuery`].
    ProfilesConnect,
    /// The four OTLP gRPC `Export` paths (issue #816, docs/api.md §1.1),
    /// `POST` only: the `/v1/*` export handlers behind a unary gRPC shim.
    /// Exercised over HTTP/2 by `otlp_grpc.rs` and `serve.rs`'s tests; the
    /// conformance matrix sends one gRPC frame over HTTP/1.1 and reads the
    /// trailers-only answer from the headers.
    OtlpGrpc,
    /// The routes by which a source delivers (issues #1043, #1146,
    /// docs/api.md §11 and §12), of the language named: JSON in, JSON out, the
    /// PromQL error envelope, and the login asked for by the handlers. The
    /// conformance databases are built without the languages' settings, so
    /// the answer that shows a route is mounted is its `503` saying so.
    DeliveryApi(&'static str),
}

/// Mode/flag gating (issue #36 plan v2 finding 3): mirrors
/// `pulsus_server::modes::mounted`'s subsystem matrix plus the compat
/// flag, so the live matrix can assert exact 404s in writer-only/
/// reader-only spawns and compat-flag-off spawns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// Ops routes — mounted in every mode, flag-independent.
    Always,
    /// Mounted only when the Reader subsystem is mounted (`all`, `reader`).
    ReaderMode,
    /// Mounted only when the Writer subsystem is mounted (`all`, `writer`).
    WriterMode,
    /// Mounted only when `PULSUS_COMPAT_ENDPOINTS=true` **and** the Reader
    /// subsystem is mounted.
    CompatAndReader,
    /// Mounted only when `PULSUS_COMPAT_ENDPOINTS=true` **and** the Writer
    /// subsystem is mounted (issue #77 — the first writer-side compat gate,
    /// `compat.rs::apply_aliases`'s writer branch). Distinct from
    /// [`Gate::CompatAndReader`]: the flag alone never mounts a
    /// `CompatAndWriter` route without the Writer role.
    CompatAndWriter,
    /// Always mounted, behind the admin pair `PULSUS_ADMIN_USER` /
    /// `PULSUS_ADMIN_PASSWORD`, `admin` / `admin` by default (issue #746).
    AdminPair,
}

/// Whether a manifest entry is actually mounted today (drift-guarded,
/// live-tested) or merely documented for a future milestone (excluded from
/// both — plan v1/v4: "Planned entries don't fail the guard").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteStatus {
    Mounted,
    Planned { milestone: &'static str },
}

/// The `/loki/api/v1` §8.1 alias table's prefix — a per-table constant
/// (plan v4 finding 2: pinned explicitly, never derived by stripping a
/// segment off the table's first entry, which breaks for irregular rows
/// like the M7 `/loki/api/v1/index/volume` one).
pub const LOKI_V1: &str = "/loki/api/v1";

/// How the docs-gap check (`route_inventory.rs`) proves a `Mounted`
/// route's path is documented in `docs/api.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocRef {
    /// `path` must appear verbatim somewhere in `docs/api.md` (every
    /// non-§8 route: §1-§7 always spell the full path out, so a plain
    /// substring search is correct and was not among the review findings
    /// — only §8's abbreviated table rows needed special handling).
    Verbatim,
    /// The §8.1 compat-alias table row: documented either as the full
    /// reconstructed path (`LOKI_V1` + `suffix`, the row's first entry) or
    /// as a backtick-quoted bare `suffix` (the row's subsequent shorthand
    /// entries) — scoped to that one row's own line, never a whole-
    /// document search (plan v2/v3 review findings: recurring segments
    /// like `values`/`series` appear in *other* §8 rows too).
    LokiAliasSuffix { suffix: &'static str },
    /// `Planned` surfaces only: excluded from the docs-gap hard-fail
    /// entirely (plan v1/v4: "Planned entries don't fail the guard") — the
    /// M4-M8 compat/receiver/traces/profiles/rules tables use enough
    /// row-specific shorthand (§8.2's Zipkin/Datadog/Elastic/InfluxDB
    /// receivers, §4-§6's per-signal param tables) that reconstructing
    /// every row generically is out of scope for a check whose only AC is
    /// "every **mounted** route is documented" (drift guard) — a `Planned`
    /// row's own doc text is reviewed the ordinary way, by the architect/
    /// reviewer loop that ships its issue, not by this guard.
    Skip,
}

// ---------------------------------------------------------------------
// Case classes (the "invalid-param classes" column of the matrix)
// ---------------------------------------------------------------------

/// One live HTTP request under construction: `api_conformance.rs` seeds
/// `method`/`path` from the owning [`RouteSpec`], then a [`CaseClass`]'s
/// `build` fn mutates whatever it needs (query string, headers, body,
/// even the method, e.g. the ingest routes' single documented `POST`
/// still needs `req.method` settable for symmetry with future multi-
/// method cases).
#[derive(Debug, Clone)]
pub struct Req {
    pub method: &'static str,
    pub path: String,
    /// Raw query string, no leading `?`; empty = none.
    pub query: String,
    pub headers: Vec<(&'static str, String)>,
    pub content_type: Option<&'static str>,
    pub body: Vec<u8>,
}

impl Req {
    pub fn new(method: &'static str, path: impl Into<String>) -> Self {
        Req {
            method,
            path: path.into(),
            query: String::new(),
            headers: Vec::new(),
            content_type: None,
            body: Vec::new(),
        }
    }
}

/// The exact error shape a [`CaseClass`] expects — one variant per
/// response family (plan v3/v4 deltas: OTLP `google.rpc.Status` protobuf,
/// remote-write plain text, and the JSON query envelope are never
/// conflated).
#[derive(Debug, Clone, Copy)]
pub enum ExpectedError {
    /// `prom_api`'s `{"status":"error","errorType","error"}` envelope, and
    /// ONLY `prom_api`'s: upstream Prometheus writes its API errors as
    /// `application/json` (`respondError`, `web/api/v1/api.go:2200-2230`
    /// vendored @ grafana/loki v3.7.4), so this surface keeps a JSON
    /// envelope where the other two have none. Issue #264 moved the LogQL
    /// surface off this variant and issue #384 moved the traces surface
    /// off it, both onto [`ExpectedError::PlainText`].
    ///
    /// There is no `has_position` knob: this envelope has exactly three
    /// fields and `position` is never one of them. `api_conformance`
    /// asserts its ABSENCE unconditionally, on every case.
    Json { error_type: &'static str },
    /// The ingest handlers' hand-rolled `google.rpc.Status { code, message }`
    /// protobuf error body (OTLP `/v1/logs`, `/v1/metrics`, `/v1/traces`).
    Otlp { code: i32 },
    /// A `text/plain; charset=utf-8` error body, non-empty and not JSON —
    /// asserted for every variant. The payload names WHICH writer produced
    /// it, which decides the two REFERENCE-derived rules on top of that
    /// (`nosniff`, and the trailing byte) — see [`PlainTextWriter`].
    PlainText(PlainTextWriter),
}

/// Which plain-text error writer a route's error body comes from.
///
/// **The writers differ on TWO independent axes**, and reading them as one
/// axis is how a real divergence hides.
///
/// - Loki's two — `WriteError` for the LogQL query surface (issue #264)
///   and `push.HTTPError` for `/loki/api/v1/push` (issue #374) — are both
///   built on Go's `http.Error` container: same `Content-Type`, same
///   `X-Content-Type-Options: nosniff`, differing only in that one ends
///   with `fmt.Fprint` (no terminator) and the other with `fmt.Fprintln`
///   (one `\n`). An earlier revision of this enum asserted `nosniff` for
///   the query family only, which made our push responder's MISSING
///   `nosniff` look like a property the families legitimately disagreed
///   about. They do not.
/// - Tempo's user-facing query frontend (issue #384) agrees with
///   `WriteError` on the content type AND on the terminator, and differs
///   on `nosniff`: it sets **no headers at all**. So the terminator, which
///   separates the two Loki writers, does NOT separate Tempo's from
///   Loki's — and `nosniff`, which the two Loki writers share, is exactly
///   what separates them. Sharing one expectation across the LogQL and
///   traces surfaces would make us emit a header Tempo never emits, and
///   every hermetic check would stay green.
///
/// Anything a writer's reference decides is asserted — presence AND
/// absence. See [`PlainTextWriter::nosniff_rule`].
#[derive(Debug, Clone, Copy)]
pub enum PlainTextWriter {
    /// The LogQL query surface (§2), since issue #264 — Loki's
    /// `WriteError` (`pkg/util/server/error.go:46-52 @ loki v3.7.4`): two
    /// headers, then `fmt.Fprint(w, err.Error())`. Asserted: `nosniff`
    /// PRESENT and **no** trailing newline.
    LogqlWriteError,
    /// `/loki/api/v1/push` (§8.2), issue #374 — the reference binds ONE
    /// error writer for that endpoint, `push.HTTPError` -> `http.Error`
    /// -> `fmt.Fprintln` (`pkg/distributor/http.go:27-30` and
    /// `pkg/loghttp/push/push.go:606-608 @ loki v3.7.4`). Asserted:
    /// `nosniff` PRESENT (Go's `http.Error` sets it, exactly as
    /// `WriteError` does) and **exactly one** trailing `\n`.
    LokiPushHttpError,
    /// The traces query surface (§4) and its §8.1 aliases, since issue
    /// #384 — Tempo's query FRONTEND, which serves every user-facing
    /// `/api/*` query route (`cmd/tempo/app/modules.go:500-512 @ tempo
    /// v3.0.2`). Its 4xx rejections are `*http.Response` values with a nil
    /// `Header` map (`httpInvalidRequest`,
    /// `modules/frontend/metrics_query_range_handler.go:266-272`), copied
    /// out verbatim by `modules/frontend/handler.go:113-116` — so Go
    /// sniffs the content type and nothing sets a header or appends a
    /// terminator. Asserted: `nosniff` ABSENT and **no** trailing newline.
    ///
    /// NOT [`PlainTextWriter::LogqlWriteError`]: the two agree on every
    /// property this enum asserts EXCEPT `nosniff`, which is why the
    /// traces cases may not borrow that variant.
    ///
    /// (Tempo's `http.Error` sites in `modules/querier/http.go` do set
    /// `nosniff` and do append an LF, but they are registered only under
    /// `path.Join(api.PathPrefixQuerier, …)` — `modules.go:438-459`,
    /// `pkg/api/http.go:67` — an internal path, not this surface's
    /// reference.)
    TempoFrontendResponse,
    /// `/api/v1/write` (Prometheus remote write) — the reference binds ONE
    /// writer for the whole endpoint at EVERY status:
    /// `http.Error(w, storeErr.Error(), writeResponse.statusCode)`
    /// (`exp/api/remote/remote_api.go:611` @ client_golang/exp
    /// `3537b20ac86b`, the module prometheus v3.13.0 pins at `go.mod:67`),
    /// reached by the decode, media-type, size and 5xx branches alike.
    /// Asserted: `nosniff` PRESENT and **exactly one** trailing `\n`.
    PromRemoteWriteHttpError,
    /// `/api/v2/spans`, PRE-admission rejections only — Tempo's OTel
    /// Zipkin receiver `http.Error`s every decode failure
    /// (`receiver/zipkinreceiver/trace_receiver.go:236 @ tempo v3.0.2`),
    /// and `confighttp`'s decompressor refuses an unsupported
    /// `Content-Encoding` one layer below it through the same call
    /// (`config/confighttp/compression.go:280,285-288`). Asserted:
    /// `nosniff` PRESENT and **exactly one** trailing `\n`.
    ///
    /// Identical rules to [`PlainTextWriter::PromRemoteWriteHttpError`]
    /// today, and deliberately a SEPARATE variant anyway (issue #385,
    /// task-manager ruling Q1): **two rules that agree are not one rule.**
    /// Collapsing them would encode a claim — that these two references
    /// will go on agreeing — which this very issue disproved for the
    /// POST-admission family, where Prometheus keeps `http.Error` at 5xx
    /// and Tempo's Zipkin receiver switches to a bare `w.Write`. The next
    /// divergence would then propagate silently into whichever endpoint
    /// nobody was thinking about.
    ///
    /// That post-admission writer is **unreachable from this matrix**: it
    /// needs a failing sink, and these cases drive a real spawn against a
    /// real ClickHouse. Its rule — `nosniff` ABSENT, no terminator — has
    /// no live coverage at all and is pinned only by `pulsus-write`'s
    /// hermetic
    /// `zipkin_sink_error_container_omits_nosniff_and_terminator`.
    ZipkinDecodeHttpError,
    /// `/v1development/profiles`, a body that does not decode — the
    /// reference's OTLP profiles handler writes it through `http.Error`
    /// (`pkg/ingester/otlp/ingest_handler.go:190-200`). Asserted: `nosniff`
    /// PRESENT and **exactly one** trailing `\n`. Every other refusal on
    /// that route is [`ExpectedError::Otlp`].
    OtlpProfilesHttpError,
}

/// What a writer's reference says about `X-Content-Type-Options`.
///
/// **Two-valued since issue #385.** It was three-valued, with an
/// `Unasserted` arm for "two references share one responder and disagree,
/// so no rule can be derived". That reading was wrong: measured against
/// both references, they AGREE on every pre-admission rejection, and the
/// shared responder was simply missing two properties both of them set.
///
/// The distinction the three-valued shape drew is still real and is why
/// this is an enum rather than a `sets_nosniff() -> bool`: [`Absent`] is a
/// RULE the reference gives us and must be asserted, and collapsing it
/// into a `false` that also means "no rule" is the conflation that
/// produced issue #264's round-one finding — an assertion dropped on a
/// property the writers actually shared, which hid a genuinely missing
/// header. But no writer needs "no rule" any more, so it is removed
/// rather than deprecated — a kept-but-unused variant is a claim that
/// some writer still has no derivable rule, and none does.
///
/// That removal is enforced by the compiler, though NOT by the dead-code
/// lint, which is worth writing down because the obvious guess is wrong.
/// Measured on this tree: re-adding `Unasserted` fails
/// `cargo test -p pulsus-server --tests --no-run` with `E0004
/// non-exhaustive patterns: NosniffRule::Unasserted not covered` from
/// `api_conformance.rs`'s `match writer.nosniff_rule()` — a hard error,
/// so `RUSTFLAGS: -D warnings` (`.github/workflows/ci.yml:30`) is not
/// what catches it. Re-adding it *with* a match arm compiles clean under
/// `-D warnings`: an unconstructed variant of a `pub` enum in a test
/// support module does not trip `dead_code`. The gate is the exhaustive
/// match, and it lives in a test target the hermetic build still has to
/// COMPILE even though the suite itself is live-gated.
///
/// [`Absent`]: NosniffRule::Absent
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NosniffRule {
    /// The reference sets the header; assert it is present.
    Present,
    /// The reference sets no header; assert it is absent.
    Absent,
}

impl PlainTextWriter {
    /// What this writer's reference decides about
    /// `X-Content-Type-Options: nosniff`.
    ///
    /// Deliberately NOT keyed off the same distinction as the trailing
    /// byte — see [`PlainTextWriter`]'s doc for the two axes.
    pub fn nosniff_rule(self) -> NosniffRule {
        match self {
            // Go's `http.Error` and Loki's `WriteError` both set it — and
            // so, for their pre-admission rejections, do Prometheus's
            // remote-write receiver and Tempo's Zipkin receiver, which
            // route every one of them through `http.Error` too. Four
            // writers, three references, one shared property; they are
            // listed separately because agreeing is not being the same.
            PlainTextWriter::LogqlWriteError
            | PlainTextWriter::LokiPushHttpError
            | PlainTextWriter::PromRemoteWriteHttpError
            | PlainTextWriter::ZipkinDecodeHttpError
            | PlainTextWriter::OtlpProfilesHttpError => NosniffRule::Present,
            // Tempo's frontend sets no headers at all.
            PlainTextWriter::TempoFrontendResponse => NosniffRule::Absent,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CaseClass {
    pub name: &'static str,
    pub build: fn(&mut Req),
    pub expect_status: u16,
    pub expect: ExpectedError,
}

// -- case builders -----------------------------------------------------

/// Minimal percent-encoding for the handful of characters this module's
/// case builders actually embed in a query string (`{`, `}`, `"`, `=`,
/// `~`, space) — not a general-purpose encoder (mirrors the server's own
/// `percent_decode`'s "just enough" scope).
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

fn logs_missing_query(req: &mut Req) {
    req.query.clear();
}

fn logs_malformed_logql(req: &mut Req) {
    // "{" — unterminated selector (mirrors `logs_api/handlers.rs`'s own
    // unit test fixture for this exact shape).
    req.query = "query=%7B".to_string();
}

fn logs_limit_over_cap(req: &mut Req) {
    req.query = format!("query={}&limit=5001", enc(r#"{service_name="x"}"#));
}

/// **Issue #406 rewrote this class.** It used to send `application/json`
/// and expect a `400`; the reference answers that `200`, reading the
/// request from its URL query and never looking at the body, so expecting
/// a `400` here was asserting a defect. The refusal that survives is a
/// `Content-Type` that cannot be PARSED — `application/` has an empty
/// subtype, which is `400 mime: expected token after slash` upstream
/// (`mime.ParseMediaType` errors, `ParseForm` propagates it, and
/// `NewPrepopulateMiddleware` renders it before any handler runs) and a
/// `400 malformed 'Content-Type' header` here. Both container-measured
/// 2026-08-10 on all ten POST routes.
///
/// The `200` half cannot live in this list: a [`CaseClass`] carries an
/// [`ExpectedError`] and describes error responses only. It is pinned by
/// `logs_api/mod.rs`'s
/// `a_post_content_type_gates_the_body_not_the_request` and, against a
/// seeded store, by `logs_api_live.rs`'s
/// `a_json_content_type_post_is_served_from_the_url_query`.
fn logs_malformed_content_type(req: &mut Req) {
    req.method = "POST";
    req.content_type = Some("application/");
    req.body = b"{}".to_vec();
}

const LOGS_QUERY_LIKE_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "limit_over_cap",
        build: logs_limit_over_cap,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_content_type",
        build: logs_malformed_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

/// Issue #482: `/labels` and `/label/{name}/values` now parse `query=` as
/// an optional matchers-only selector, so a malformed one is a `400` on
/// both — it was a silent `200` with the full label set before.
const LOGS_LABELS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "pipeline_in_query_rejected",
        build: logs_detected_labels_pipeline_in_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_content_type",
        build: logs_malformed_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

// -- logs stats (issue #74, docs/api.md §2.5) ---------------------------

fn logs_stats_metric_query(req: &mut Req) {
    // A metric query has no stream statistics — explicit 400.
    req.query = format!(
        "query={}",
        enc(r#"count_over_time({service_name="checkout"}[1h])"#)
    );
}

fn logs_stats_parser_pipeline(req: &mut Req) {
    // Parsers/formats/label filters have no pushdown aggregation shape —
    // explicit 400, never a silent over-count.
    req.query = format!("query={}", enc(r#"{service_name="checkout"} | logfmt"#));
}

const LOGS_STATS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "metric_query_rejected",
        build: logs_stats_metric_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "parser_pipeline_rejected",
        build: logs_stats_parser_pipeline,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

// -- logs volume (issue #169, docs/api.md §2.6) --------------------------

fn logs_volume_pipeline(req: &mut Req) {
    // Unlike /stats, even a LINE FILTER is rejected on /volume: the
    // rollup is body-content-blind and volume has no raw fallback.
    req.query = format!("query={}", enc(r#"{service_name="checkout"} |= "err""#));
}

fn logs_volume_invalid_aggregate_by(req: &mut Req) {
    req.query = format!(
        "query={}&aggregateBy=both",
        enc(r#"{service_name="checkout"}"#)
    );
}

fn logs_volume_limit_too_large(req: &mut Req) {
    req.query = format!("query={}&limit=5001", enc(r#"{service_name="checkout"}"#));
}

fn logs_volume_too_many_target_labels(req: &mut Req) {
    // 33 distinct labels — one past the documented MAX_TARGET_LABELS=32
    // post-dedupe cap (issue #169 plan v2), rejected in pure param
    // parsing before any matcher injection.
    let labels = (0..33)
        .map(|i| format!("l{i}"))
        .collect::<Vec<_>>()
        .join(",");
    req.query = format!(
        "query={}&targetLabels={labels}",
        enc(r#"{service_name="checkout"}"#)
    );
}

const LOGS_VOLUME_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "metric_query_rejected",
        build: logs_stats_metric_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "pipeline_rejected",
        build: logs_volume_pipeline,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "invalid_aggregate_by",
        build: logs_volume_invalid_aggregate_by,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "limit_too_large",
        build: logs_volume_limit_too_large,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "target_labels_too_many",
        build: logs_volume_too_many_target_labels,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

// -- logs patterns (M7-C3, issue #171, docs/api.md §2.6) ----------------

fn logs_patterns_pipeline(req: &mut Req) {
    // Like /volume, even a LINE FILTER is rejected on /patterns: the stored
    // templates are body-content-blind and patterns has no raw fallback.
    req.query = format!("query={}", enc(r#"{service_name="checkout"} |= "err""#));
}

fn logs_patterns_bad_step(req: &mut Req) {
    req.query = format!("query={}&step=0", enc(r#"{service_name="checkout"}"#));
}

const LOGS_PATTERNS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "metric_query_rejected",
        build: logs_stats_metric_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "pipeline_rejected",
        build: logs_patterns_pipeline,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "bad_step",
        build: logs_patterns_bad_step,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

// -- logs detected labels/fields (issue #170, docs/api.md §2.6) ----------

fn logs_detected_labels_pipeline_in_query(req: &mut Req) {
    // detected_labels' `query` is matchers-only (`parse_selector`): a
    // pipeline is a parse error WITH a position, before any pool work.
    req.query = format!("query={}", enc(r#"{service_name="checkout"} |= "err""#));
}

fn logs_detected_fields_line_limit_zero(req: &mut Req) {
    req.query = format!("query={}&line_limit=0", enc(r#"{service_name="checkout"}"#));
}

/// Issue #253: the field-name `limit` has no ceiling, so a large value is
/// a `200` on both stores now (this case runs against a live pool). The
/// reject that survives is `limit=0` — the reference answers
/// `400 limit must be a positive value` (measured, `grafana/loki:3.7.4`).
fn logs_detected_fields_field_limit_zero(req: &mut Req) {
    req.query = format!("query={}&limit=0", enc(r#"{service_name="checkout"}"#));
}

const LOGS_DETECTED_LABELS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "pipeline_in_query_rejected",
        build: logs_detected_labels_pipeline_in_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_content_type",
        build: logs_malformed_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

const LOGS_DETECTED_FIELDS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "metric_query_rejected",
        build: logs_stats_metric_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "line_limit_zero",
        build: logs_detected_fields_line_limit_zero,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "field_limit_zero",
        build: logs_detected_fields_field_limit_zero,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_content_type",
        build: logs_malformed_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

/// Issue #482: `/detected_field/{name}/values` reuses `/detected_fields`'
/// parameter handling verbatim, so it reuses its reject classes verbatim
/// too — `limit=0` caps the VALUE set here rather than the field set, but
/// the parser and the message are the same one.
const LOGS_DETECTED_FIELD_VALUES_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: logs_missing_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_logql",
        build: logs_malformed_logql,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "metric_query_rejected",
        build: logs_stats_metric_query,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "line_limit_zero",
        build: logs_detected_fields_line_limit_zero,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "field_limit_zero",
        build: logs_detected_fields_field_limit_zero,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
    CaseClass {
        name: "malformed_content_type",
        build: logs_malformed_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
    },
];

/// Issue #406 Part A deleted this list's `missing_match` class: a
/// `/series` request with no `match[]` is now a `200` over every series in
/// the window, exactly as the reference answers it
/// (`MatchForSeriesRequest(nil)` returns no error,
/// `pkg/logql/matchers.go:13-26` @ v3.7.4 `b318f282`). Re-asserting the
/// old `400` here would re-assert the defect; the `200` itself is pinned
/// by `logs_api/mod.rs`'s
/// `series_without_match_answers_every_series_in_the_window` and, against
/// a seeded store, by `logs_api_live.rs`.
const LOGS_SERIES_CASES: &[CaseClass] = &[CaseClass {
    name: "malformed_content_type",
    build: logs_malformed_content_type,
    expect_status: 400,
    expect: ExpectedError::PlainText(PlainTextWriter::LogqlWriteError),
}];

fn prom_missing_query(req: &mut Req) {
    req.query.clear();
}

fn prom_malformed_promql(req: &mut Req) {
    req.query = "query=up%7B".to_string();
}

fn prom_missing_start(req: &mut Req) {
    req.query = "query=up&end=100&step=10".to_string();
}

fn prom_points_cap_exceeded(req: &mut Req) {
    // `parse_time` reads a plain integer as unix **seconds**; one STEP
    // INTERVAL past the 11,000-interval resolution cap — `(11001-0)/1 ==
    // 11001` (mirrors `prom_api/handlers.rs`'s own unit test fixture for
    // this exact shape). Issue #471 M3 moved this from `end=11000`, which
    // the corrected predicate serves.
    req.query = "query=up&start=0&end=11001&step=1".to_string();
}

fn prom_wrong_content_type(req: &mut Req) {
    req.method = "POST";
    req.content_type = Some("application/json");
    req.body = b"{}".to_vec();
}

fn prom_series_missing_match(req: &mut Req) {
    req.query.clear();
}

/// `422 execution`: a non-vector-selector `match[]` value — the remaining
/// out-of-subset-construct limitation of the discovery surface
/// (`pulsus_promql::series_selector`'s "match[] selector must be a bare
/// vector selector" -> `PromqlError::Unsupported`, via
/// `prom_api/handlers.rs::parse_match_selectors`), reachable **without**
/// any pool/seed data (fails before `engine_for` is ever called) — stands
/// in for the "over-broad/unsupported selector" case-class the issue body
/// asks for on the metrics surface (see `api_conformance.rs`'s module doc
/// for why the LogQL `query_too_broad` analog is not live-tested here).
///
/// Retargeted from `match[]={__name__=~"up.*"}` by issue #89: regex/
/// negated `__name__` discovery is supported, and its runtime outcome is
/// label-cache-state-dependent (warm -> 200, and since issue #96 a
/// degraded/cold cache -> 200 too, via the bounded `metric_series` probe
/// fallback — only the fan-out-cap breach is a named `422`), which is not a
/// hermetically assertable conformance pin — that behavior is covered by
/// the seeded `prom_api_live.rs` cases and `pulsus-read`'s
/// `live_discovery_fallback.rs` instead. `sum(up)` keeps this case-class
/// deterministic and pool-independent. Note an `or`-matcher selector would
/// NOT do: it is `PromqlError::Parse` -> `400 bad_data`, a different
/// case-class.
fn prom_series_non_selector_unsupported(req: &mut Req) {
    req.query = format!("match%5B%5D={}", enc("sum(up)"));
}

const PROM_QUERY_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: prom_missing_query,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "malformed_promql",
        build: prom_malformed_promql,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "wrong_content_type",
        build: prom_wrong_content_type,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
];

const PROM_QUERY_RANGE_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_query",
        build: prom_missing_query,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "missing_start",
        build: prom_missing_start,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "points_cap_exceeded",
        build: prom_points_cap_exceeded,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "wrong_content_type",
        build: prom_wrong_content_type,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
];

const PROM_LABELS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "non_selector_unsupported",
        build: prom_series_non_selector_unsupported,
        expect_status: 422,
        expect: ExpectedError::Json {
            error_type: "execution",
        },
    },
    CaseClass {
        name: "wrong_content_type",
        build: prom_wrong_content_type,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
];

const PROM_SERIES_CASES: &[CaseClass] = &[
    CaseClass {
        name: "missing_match",
        build: prom_series_missing_match,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
    CaseClass {
        name: "non_selector_unsupported",
        build: prom_series_non_selector_unsupported,
        expect_status: 422,
        expect: ExpectedError::Json {
            error_type: "execution",
        },
    },
    CaseClass {
        name: "wrong_content_type",
        build: prom_wrong_content_type,
        expect_status: 400,
        expect: ExpectedError::Json {
            error_type: "bad_data",
        },
    },
];

fn otlp_malformed_body(req: &mut Req) {
    req.body = b"not a protobuf message".to_vec();
}

fn otlp_wrong_content_encoding(req: &mut Req) {
    req.headers.push(("content-encoding", "br".to_string()));
}

// OTLP content negotiation (`Content-Type`) is **not** a `CaseClass` here:
// the two negotiation cells need a signal-specific valid body
// (`ExportLogsServiceRequest` vs `…Metrics…` vs `…Trace…`) which a single
// shared `CaseClass::build` fn can't express (it has no way to know which of
// `/v1/logs`/`/v1/metrics`/`/v1/traces` it is building for). They are modeled
// as direct assertions in `api_conformance.rs::assert_ingest_route` instead.
//
// History: #36 (round 7 adjudication,
// https://github.com/pulsusiq/pulsusdb/issues/36#issuecomment-4978613793)
// pinned the then-reality that the handlers did NOT inspect `Content-Type` —
// a valid protobuf body labeled `application/json` still returned `200` — and
// explicitly DEFERRED the "reject-or-ignore under application/json" question
// to a follow-up. Issue #76 IS that follow-up: `ingest/http.rs` now forks on
// `Content-Type`, so `application/json` selects the OTLP/JSON decode path.
// `assert_ingest_route` was flipped in the same change to pin the new reality —
// (a) valid OTLP/JSON body + `application/json` → success; (b) protobuf body +
// `application/json` → 400/code 3. The `otlp_undecodable_with_correct_content_type`
// case below is unaffected (it sends the documented `application/x-protobuf`).

/// Case-class 6's "undecodable body" cell, with the *correct* documented
/// `Content-Type: application/x-protobuf` header set (unlike
/// `malformed_body`, which sends no header at all) — proves the header
/// alone never saves a genuinely undecodable body.
fn otlp_undecodable_with_correct_content_type(req: &mut Req) {
    req.content_type = Some("application/x-protobuf");
    req.body = b"not a protobuf message".to_vec();
}

const OTLP_INGEST_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_body",
        build: otlp_malformed_body,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "unsupported_content_encoding",
        build: otlp_wrong_content_encoding,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "undecodable_body_correct_content_type",
        build: otlp_undecodable_with_correct_content_type,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
];

/// A valid-protobuf `/v1/traces` body, ~1 MiB on the wire, whose resource ×
/// span fan-out estimates past `otlp_traces::MAX_EXPANDED_BYTES` (each
/// span's stored payload re-carries the whole 1 MiB resource) — the
/// parser's expansion budget must reject it wholesale as the structural
/// 400/code-3 class (issue #54 code-review [high] fix). Traces-specific by
/// construction, hence in [`OTLP_TRACES_INGEST_CASES`] only.
fn otlp_traces_expansion_budget_body(req: &mut Req) {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;

    let resource = Resource {
        attributes: vec![KeyValue {
            key: "big.attr".to_string(),
            value: Some(AnyValue {
                value: Some(Value::StringValue("v".repeat(1024 * 1024))),
            }),
            key_strindex: 0,
        }],
        dropped_attributes_count: 0,
        entity_refs: vec![],
    };
    let span_count = pulsus_write::protocols::otlp_traces::MAX_EXPANDED_BYTES / (1024 * 1024) + 2;
    let body = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(resource),
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: (0..span_count)
                    .map(|_| Span {
                        trace_id: vec![1; 16],
                        span_id: vec![2; 8],
                        name: "conformance-fan-out".to_string(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_001_000_000_000,
                        ..Default::default()
                    })
                    .collect(),
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    req.content_type = Some("application/x-protobuf");
    req.body = body.encode_to_vec();
}

/// [`OTLP_INGEST_CASES`] ⊕ the traces-only expansion-budget cell (a
/// `const`-slice concat is not expressible on stable, so the three shared
/// entries are repeated verbatim). Only `/v1/traces` references this list —
/// the logs/metrics parsers have no expansion budget (their outputs are
/// ~1:1 with wire records; see issue #54's implementation notes for the
/// metrics-path follow-up).
const OTLP_TRACES_INGEST_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_body",
        build: otlp_malformed_body,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "unsupported_content_encoding",
        build: otlp_wrong_content_encoding,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "undecodable_body_correct_content_type",
        build: otlp_undecodable_with_correct_content_type,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "expansion_budget_exceeded",
        build: otlp_traces_expansion_budget_body,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
];

/// `/v1development/profiles`: [`OTLP_TRACES_INGEST_CASES`]' first three
/// cases. A body that does not decode answers the reference's plain text;
/// an unsupported `Content-Encoding` keeps the OTLP envelope.
const OTLP_PROFILES_INGEST_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_body",
        build: otlp_malformed_body,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::OtlpProfilesHttpError),
    },
    CaseClass {
        name: "unsupported_content_encoding",
        build: otlp_wrong_content_encoding,
        expect_status: 400,
        expect: ExpectedError::Otlp { code: 3 },
    },
    CaseClass {
        name: "undecodable_body_correct_content_type",
        build: otlp_undecodable_with_correct_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::OtlpProfilesHttpError),
    },
];

/// The valid-but-absent 32-hex trace id every `{traceId}` placeholder
/// resolves to (issue #55 verification finding: the old 8-char `abcd1234`
/// placeholder is invalid under the 16-or-32-hex rule and would 400 on the
/// now-mounted route instead of exercising the absent-trace 404). No test
/// database ever ingests this id; the malformed case below mutates it back
/// out of the resolved path.
pub const ABSENT_TRACE_ID: &str = "feedfacefeedfacefeedfacefeedface";

/// Mutates the resolved `{traceId}` into a same-length non-hex id — still
/// one path segment, so it routes to the same handler and must be rejected
/// as `400 bad_data` (not the absent-trace 404).
fn traces_malformed_hex(req: &mut Req) {
    req.path = req
        .path
        .replace(ABSENT_TRACE_ID, "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz");
}

const TRACE_FETCH_CASES: &[CaseClass] = &[CaseClass {
    name: "malformed_hex",
    build: traces_malformed_hex,
    expect_status: 400,
    expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
}];

// -- traces search (issue #57, docs/api.md §4.2) -----------------------

/// The base query every search case mutates from: match-all `q={}` over
/// a fixed 1h window (both required params present).
pub const TRACES_SEARCH_BASE_QUERY: &str = "q=%7B%7D&start=1700000000&end=1700003600";

fn traces_search_malformed_q(req: &mut Req) {
    // "{" — unterminated spanset: a positioned TraceQL parse error.
    req.query = "q=%7B&start=1700000000&end=1700003600".to_string();
}

fn traces_search_bad_start(req: &mut Req) {
    req.query = "q=%7B%7D&start=notanumber&end=1700003600".to_string();
}

fn traces_search_bad_limit(req: &mut Req) {
    req.query = format!("{TRACES_SEARCH_BASE_QUERY}&limit=abc");
}

fn traces_search_bad_spss(req: &mut Req) {
    req.query = format!("{TRACES_SEARCH_BASE_QUERY}&spss=abc");
}

fn traces_search_malformed_tags(req: &mut Req) {
    // A bare key with no `=` violates the documented logfmt grammar.
    req.query = "tags=barekey&start=1700000000&end=1700003600".to_string();
}

fn traces_search_q_plus_legacy(req: &mut Req) {
    // `q` and the legacy params are mutually exclusive — explicit 400,
    // never silent precedence (task-manager ratification on plan v2).
    req.query = format!("{TRACES_SEARCH_BASE_QUERY}&tags=a%3Db");
}

const TRACES_SEARCH_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_q",
        build: traces_search_malformed_q,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "bad_start",
        build: traces_search_bad_start,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "bad_limit",
        build: traces_search_bad_limit,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "bad_spss",
        build: traces_search_bad_spss,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "malformed_tags_logfmt",
        build: traces_search_malformed_tags,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "q_plus_legacy_conflict",
        build: traces_search_q_plus_legacy,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
];

// -- traces metrics (issue #59, docs/api.md §4.4) -----------------------

/// The base query every metrics case mutates from: match-all
/// `q={} | rate()` over a fixed, step-ALIGNED 1h window. Deliberately
/// starts at 1700000100, not the other surfaces' 1700000000: the ingest
/// matrix (which runs earlier in the manifest walk) stores a fixture
/// span at exactly t=1700000000, and metrics' outward epoch snap +
/// left-closed `>=` bound (docs/api.md §4.4) would pull a 1700000000
/// start back over it — the empty-envelope mounting oracle needs a
/// window with no stored spans.
pub const TRACES_METRICS_BASE_QUERY: &str =
    "q=%7B%7D%20%7C%20rate()&start=1700000100&end=1700003700&step=60";

fn traces_metrics_malformed_q(req: &mut Req) {
    // "{" — unterminated spanset: a positioned TraceQL parse error.
    req.query = "q=%7B&start=1700000000&end=1700003600".to_string();
}

fn traces_metrics_inverted_range(req: &mut Req) {
    // No window is no longer a fault — it is the last hour (issue #601
    // part 2) — so the window case is an inverted one, a 400 on both
    // routes.
    req.query = "q=%7B%7D%20%7C%20rate()&start=1700003600&end=1700000000".to_string();
}

fn traces_metrics_bad_step(req: &mut Req) {
    // Issue #477 (d) replaced the whole-SECOND step contract with a whole
    // MILLISECOND one, so `500ms` — this case's literal until then — is now
    // a 200. The class this case exists for is unchanged: a step that is
    // not a whole number of milliseconds at any magnitude is a 400
    // (`parse_step_ms`, crates/pulsus-server/src/traces_api/params.rs).
    // `1.5ms` is the smallest spelling of that, and it is a deliberate
    // divergence — the reference answers 200 to it above its own
    // `range/10000` floor, ledgered as
    // `traceql-metrics-fractional-ms-step-rejected`. Range route only: the
    // instant route reads no `step` (issue #601 part 2).
    req.query = "q=%7B%7D%20%7C%20rate()&start=1700000000&end=1700003600&step=1.5ms".to_string();
}

fn traces_metrics_missing_stage(req: &mut Req) {
    // A plain search query on the metrics surface: parses, but the
    // metrics planner requires exactly one metric stage.
    req.query = "q=%7B%7D&start=1700000000&end=1700003600".to_string();
}

fn traces_metrics_point_cap(req: &mut Req) {
    // 1,000,000 one-second buckets: the reference's step limit (issue
    // #596 part 1), more than 10,000 steps is its 400, `step of 1s is too
    // small, minimum step for given range is 1m40s`. Range route only: the
    // instant route reads no `step`, so its point cap cannot be reached.
    req.query = "q=%7B%7D%20%7C%20rate()&start=1700000000&end=1701000000&step=1".to_string();
}

/// The three cases both metrics routes share, then the route's own.
macro_rules! traces_metrics_cases {
    ($($own:expr),*) => {
        &[
            CaseClass {
                name: "malformed_q",
                build: traces_metrics_malformed_q,
                expect_status: 400,
                expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
            },
            CaseClass {
                name: "inverted_range",
                build: traces_metrics_inverted_range,
                expect_status: 400,
                expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
            },
            CaseClass {
                name: "missing_metric_stage",
                build: traces_metrics_missing_stage,
                expect_status: 400,
                expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
            },
            $($own,)*
        ]
    };
}

/// `query_range`: a step that is not a whole millisecond, and 1,000,000
/// steps, refused by the reference's step limit — each a `400`.
const TRACES_METRICS_RANGE_CASES: &[CaseClass] = traces_metrics_cases!(
    CaseClass {
        name: "bad_step",
        build: traces_metrics_bad_step,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "step_too_small_400",
        build: traces_metrics_point_cap,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    }
);

/// `query`: the shared cases alone — the instant route reads no `step`.
const TRACES_METRICS_INSTANT_CASES: &[CaseClass] = traces_metrics_cases!();

// -- traces service graph (issue #173, docs/api.md §4.5) ----------------

/// The base query the service-graph success cell mutates from: a fixed
/// absolute 1h window (both required bounds present, no `q`, no `step`).
pub const TRACES_GRAPH_BASE_QUERY: &str = "start=1700000000&end=1700003600";

fn traces_graph_inverted_range(req: &mut Req) {
    // `end <= start` — explicit 400, never a silently empty window.
    req.query = "start=1700003600&end=1700000000".to_string();
}

fn traces_graph_bad_since(req: &mut Req) {
    // `since` is read when `start` is absent (the §4.4 window rule) and is
    // a duration; anything else is an explicit 400. No window, and `since`
    // beside `start`/`end`, are no longer faults (issue #601 part 2).
    req.query = "since=soon".to_string();
}

fn traces_graph_bad_step(req: &mut Req) {
    // Issue #870: the stored totals are per minute.
    req.query.push_str("&step=90s");
}

const TRACES_GRAPH_CASES: &[CaseClass] = &[
    CaseClass {
        name: "bad_step",
        build: traces_graph_bad_step,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "inverted_range",
        build: traces_graph_inverted_range,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "bad_since",
        build: traces_graph_bad_since,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
];

// -- traces error origins (issue #871, docs/api.md §4.6) -----------------

fn traces_error_origins_bad_by(req: &mut Req) {
    req.query.push_str("&by=resource");
}

/// The service graph's window and step, and `by`.
const TRACES_ERROR_ORIGINS_CASES: &[CaseClass] = &[
    TRACES_GRAPH_CASES[0],
    TRACES_GRAPH_CASES[1],
    TRACES_GRAPH_CASES[2],
    CaseClass {
        name: "bad_by",
        build: traces_error_origins_bad_by,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
];

// -- traces tags (issue #58, docs/api.md §4.3) --------------------------

/// The non-trivial `q=` the values route's `base_query` carries —
/// `{span.x="y"}`, URL-encoded.
///
/// **What this cell proves changed with issue #478.** It used to assert
/// accept-and-ignore; `q` now NARROWS the value read on the native and v2
/// routes. What the cell still proves — and it is the property this
/// matrix is for — is that a `q` never turns into a `400`: the response is
/// a well-formed `200` envelope against this suite's empty database
/// whether the query narrows or not. The narrowed answers themselves are
/// asserted in `traces_tag_values_narrow_live.rs`, and the
/// unparseable-`q` tolerance in `traces_api::tags`'s own route test.
pub const TRACES_TAG_VALUES_BASE_QUERY: &str = "q=%7Bspan.x%3D%22y%22%7D";

fn traces_tags_bogus_scope(req: &mut Req) {
    // `scope` is a closed, case-sensitive keyword set — the five
    // attribute scopes, plus `intrinsic`, `trace`, `none` and the empty
    // string (issue #475). Anything else is an explicit 400, never
    // silently widened to "all scopes" (adjudication 4).
    req.query = "scope=bogus".to_string();
}

/// Issue #478: a `start` with no `end` — one of the three range FAULTS
/// that are a `400` on all six §4.3 routes. Driven through this matrix
/// rather than only through the live tag suite because the matrix is what
/// crosses the fault with every mounted route, including the four
/// aliases.
fn traces_half_range(req: &mut Req) {
    req.query = "start=1700000000".to_string();
}

const TRACES_TAGS_CASES: &[CaseClass] = &[
    CaseClass {
        name: "unsupported_scope",
        build: traces_tags_bogus_scope,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "half_range",
        build: traces_half_range,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
];

fn traces_tag_values_empty_key(req: &mut Req) {
    // `resource.` — a scope prefix with an empty key: still one path
    // segment, routes to the same handler, rejected as 400.
    req.path = req.path.replace("service.name", "resource.");
    req.query.clear();
}

const TRACES_TAG_VALUES_CASES: &[CaseClass] = &[
    CaseClass {
        name: "empty_key",
        build: traces_tag_values_empty_key,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
    CaseClass {
        name: "half_range",
        build: traces_half_range,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::TempoFrontendResponse),
    },
];

fn rw_bad_snappy(req: &mut Req) {
    req.body = b"\xFF\xFF\xFF not snappy".to_vec();
}

const REMOTE_WRITE_CASES: &[CaseClass] = &[CaseClass {
    name: "bad_snappy",
    build: rw_bad_snappy,
    expect_status: 400,
    expect: ExpectedError::PlainText(PlainTextWriter::PromRemoteWriteHttpError),
}];

// -- Loki push (issue #77, docs/api.md §8.2) ----------------------------
// Oracle-pinned against grafana/loki:3.4.2 (provenance +
// probe matrix: `crates/pulsus-write/tests/fixtures/loki-push/README.md`):
// success is 204 empty both encodings; malformed / undecodable / unsupported
// Content-Type all default to the protobuf path and 400 plain-text. The
// success/async/backpressure/oversize cells are exercised in
// `assert_ingest_route` and the `ingest/http.rs` handler-test matrix; these
// generic cases cover the two 400 plain-text rows the round-2 review demanded
// as distinct: a genuinely undecodable body, and a truly unsupported
// Content-Type (distinct from "JSON body under protobuf negotiation").

/// A raw (non-snappy) body under the default protobuf negotiation — the
/// snappy decode fails (oracle: `snappy: corrupt input` -> 400 plain-text),
/// the Loki analog of `rw_bad_snappy`.
fn loki_bad_snappy(req: &mut Req) {
    req.content_type = Some("application/x-protobuf");
    req.body = b"\xFF\xFF\xFF not snappy".to_vec();
}

/// A genuinely UNSUPPORTED Content-Type (`text/plain`) carrying a
/// non-protobuf body (issue #77 round-2 adjudication item 1): negotiation
/// defaults the unrecognized type to the protobuf path, so the non-snappy
/// body fails decode -> 400 plain-text. Distinct from `loki_bad_snappy`'s
/// documented-protobuf-header malformed-payload row.
fn loki_unsupported_content_type(req: &mut Req) {
    req.content_type = Some("text/plain");
    req.body =
        br#"{"streams":[{"stream":{"a":"b"},"values":[["1700000000000000000","x"]]}]}"#.to_vec();
}

const LOKI_PUSH_CASES: &[CaseClass] = &[
    CaseClass {
        name: "bad_snappy",
        build: loki_bad_snappy,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LokiPushHttpError),
    },
    CaseClass {
        name: "unsupported_content_type",
        build: loki_unsupported_content_type,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::LokiPushHttpError),
    },
];

// -- Zipkin v2 JSON receiver (issue #75, docs/api.md §8.2) --------------
// Oracle-pinned against openzipkin/zipkin:3 (`POST /api/v2/spans`): success
// is an empty 202 (both sync and async — the Zipkin oracle answers 202
// Accepted regardless of the async header, unlike Loki's 204 or OTLP's 200
// sync); a malformed span array is a whole-request 400 plain-text (Zipkin
// has no partial-success channel), and an unsupported `Content-Encoding` is
// likewise a 400. The success/async cells are exercised in
// `assert_ingest_route`; these generic cases cover the two 400 plain-text
// rows.
//
// The error-SHAPE oracle for those two rows is not openzipkin (issue
// #385): our reference stack is Loki/Prometheus/Tempo, and Tempo accepts
// Zipkin through the OTel Collector's Zipkin receiver. Measured on the
// CI-pinned `grafana/tempo` v3.0.2 image, both of these classes — a
// malformed body and an unsupported `Content-Encoding` — answer 400 in
// Go's `http.Error` container. Hence `ZipkinDecodeHttpError`, whose doc
// carries the citations.

/// A body that is not a decodable Zipkin v2 JSON span array — a
/// whole-request `ZipkinDecode` 400 plain-text (oracle: 400 "Expected a
/// JSON_V2 encoded list").
fn zipkin_malformed_json(req: &mut Req) {
    req.content_type = Some("application/json");
    req.body = b"not a json span array".to_vec();
}

/// An unsupported `Content-Encoding` (`br`) — the decompression seam
/// rejects it as a whole-request 400 plain-text, exactly like the other
/// writer-side receivers.
fn zipkin_unsupported_content_encoding(req: &mut Req) {
    req.content_type = Some("application/json");
    req.headers.push(("content-encoding", "br".to_string()));
    req.body = br#"[{"traceId":"0000000000000001","id":"0000000000000002"}]"#.to_vec();
}

const ZIPKIN_CASES: &[CaseClass] = &[
    CaseClass {
        name: "malformed_json",
        build: zipkin_malformed_json,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::ZipkinDecodeHttpError),
    },
    CaseClass {
        name: "unsupported_content_encoding",
        build: zipkin_unsupported_content_encoding,
        expect_status: 400,
        expect: ExpectedError::PlainText(PlainTextWriter::ZipkinDecodeHttpError),
    },
];

// ---------------------------------------------------------------------
// RouteSpec — the manifest itself
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub struct RouteSpec {
    /// The axum route template exactly as `.route(...)` registers it
    /// (e.g. `/api/v1/label/{name}/values`).
    pub path: &'static str,
    /// The documented method matrix. Drives the `api_conformance` method
    /// case class and the `Allow` header assertion — and **nothing in the
    /// docs**. `docs/api.md`'s `GET|POST` headings are NOT checked against
    /// this list (`route_inventory::every_mounted_route_is_documented_in_docs_api_md`
    /// resolves a path token only), so adding a method here does not make
    /// a stale heading fail; move the heading by hand and read it back.
    pub methods: &'static [Method],
    pub surface: Surface,
    pub gate: Gate,
    pub status: RouteStatus,
    pub doc_ref: DocRef,
    /// The exact documented success status for the first-listed method
    /// against a ready (pool + cache warm, empty-result-set-is-still-
    /// success) server — the "method conformance" case-class's expected
    /// status (plan v2 AC: "no non-404/non-405 placeholders").
    pub success_status: u16,
    /// A valid GET query string (no leading `?`) — or, for a `POST`-only
    /// documented route, a valid `application/x-www-form-urlencoded` body
    /// — reaching `success_status` against an empty-but-live database. The
    /// admin JSON API's `POST` routes take it as their JSON body.
    /// Unused (empty) for `Surface::Ingest`, whose bodies are protobuf/
    /// snappy and built directly in `api_conformance.rs`.
    pub base_query: &'static str,
    pub cases: &'static [CaseClass],
}

/// The issue #746 example (`pulsus_setup::example_pairs`) as a form body,
/// with `file=schema.env` for the download route.
const SETUP_FILE_FORM: &str = "cluster=pulsus_cluster&cores=32&database=pulsus&disk_gib=2048&hosts=ch1%0Ach2%0Ach3%0Ach4%0Ach5%0Ach6&keepers=kp1%0Akp2%0Akp3&l1_from=3600&l1_local=365&l1_width=60&l2_from=86400&l2_local=365&l2_width=720&l3_from=604800&l3_local=365&l3_width=7200&l4_from=7776000&l4_local=365&l4_width=86400&local_path=%2Fvar%2Flib%2Fclickhouse%2F&memory_gib=128&raw_local_days=7&raw_remote_days=90&remote_url=https%3A%2F%2Fbucket.example%2Fpulsus%2F&replicas=3&shards=2&tls_ca=%2Fetc%2Fch%2Fca.crt&tls_cert=%2Fetc%2Fch%2Fserver.crt&tls_key=%2Fetc%2Fch%2Fserver.key&file=schema.env";

/// The same example as the setup API's JSON object.
const SETUP_JSON: &str = r#"{"cluster":"pulsus_cluster","cores":"32","database":"pulsus","disk_gib":"2048","hosts":"ch1\nch2\nch3\nch4\nch5\nch6","keepers":"kp1\nkp2\nkp3","l1_from":"3600","l1_local":"365","l1_width":"60","l2_from":"86400","l2_local":"365","l2_width":"720","l3_from":"604800","l3_local":"365","l3_width":"7200","l4_from":"7776000","l4_local":"365","l4_width":"86400","local_path":"/var/lib/clickhouse/","memory_gib":"128","raw_local_days":"7","raw_remote_days":"90","remote_url":"https://bucket.example/pulsus/","replicas":"3","shards":"2","tls_ca":"/etc/ch/ca.crt","tls_cert":"/etc/ch/server.crt","tls_key":"/etc/ch/server.key"}"#;

/// Issue #821: the profiles `GET` routes' base window, 1,000 s to 4,000 s
/// after the epoch — before the lookback floor, so the answer is `{}` with
/// no statement sent.
const PROFILES_GET_BASE_QUERY: &str = "from=1000&until=4000";

/// Issue #821: the same window as a Connect JSON body, in milliseconds.
const PROFILES_CONNECT_BASE_BODY: &str = r#"{"start":"1000","end":"4000"}"#;

/// Issue #1043: a source's registration and a manifest, as JSON bodies.
const COST_SOURCE_BODY: &str = r#"{"source_id":"gcp-main","account_scope":["01AB-23CD"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}"#;
const COST_MANIFEST_BODY: &str = r#"{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}"#;

/// Issue #1043: a delivery's create.
const COST_IMPORT_BODY: &str = r#"{"delivery_id":"d1","dataset":"CostAndUsage","scope":["A"],"correction_style":"replacement","sequence":[1,2,3],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":1000,"part_count":1,"row_count":5,"content_hash":"d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e","control_totals":{}}"#;

/// Issue #1146: a registration, a manifest and a create of emissions.
const CARBON_SOURCE_BODY: &str = r#"{"source_id":"gcp-main"}"#;
const CARBON_MANIFEST_BODY: &str = r#"{"mapping_version":1,"provider":"gcp","unit":"billing_account","row_key":["sub_account_id","sub_account_number","cloud_service","place"],"publishes":{"bases":["location","market"],"scopes_in":"one_row"},"published_by_day":21}"#;
const CARBON_IMPORT_BODY: &str = r#"{"delivery_id":"gcp-GB-1-2026-11-a","scope":["GB-1","2026-11"],"cloud_time":"2026-12-16T06:00:00Z","read_at":"2026-12-16T06:05:00Z","method_version":"17","mapping_version":1,"format":"ndjson","rows_per_part":100000,"part_count":1,"row_count":3,"content_hash":"1aee646b741de88098845b2a2e0bba75358e051733a7ae32d345a053fa7cd56b"}"#;

/// Issue #1148: a read of a month that was refused by the cloud.
const CARBON_READ_BODY: &str =
    r#"{"scope":["GB-1","2026-11"],"outcome":"denied","read_at":"2026-12-20T06:00:00Z"}"#;

/// Issue #829: `render`'s base request: a type, the empty selector and the
/// same window, in seconds.
const PROFILES_RENDER_BASE_QUERY: &str =
    "query=process_cpu:cpu:nanoseconds:cpu:nanoseconds%7B%7D&from=1000&until=4000";

/// Issue #829: that request on both sides of `render-diff`.
const PROFILES_RENDER_DIFF_BASE_QUERY: &str = "leftQuery=process_cpu:cpu:nanoseconds:cpu:nanoseconds%7B%7D&leftFrom=1000&leftUntil=4000&rightQuery=process_cpu:cpu:nanoseconds:cpu:nanoseconds%7B%7D&rightFrom=1000&rightUntil=4000";

/// Issue #829: `label-values`'s base request, which reads the last hour.
const PROFILES_LABEL_VALUES_BASE_QUERY: &str = "label=pod";

/// Issue #830: the body of a Connect call that needs no field.
const PROFILES_EMPTY_BODY: &str = "{}";

/// Issue #830: a settings `Set` of `conformance` at a fixed time, which
/// the answer echoes.
pub const PROFILES_SETTINGS_SET_BODY: &str =
    r#"{"setting":{"name":"conformance","value":"v","modifiedAt":"1"}}"#;

/// Issue #831: an ad hoc upload of the collapsed file `a 1`.
const PROFILES_ADHOC_UPLOAD_BODY: &str = r#"{"name":"c.txt","profile":"YSAxCg=="}"#;

/// Issue #831: that upload's flame graph.
pub const PROFILES_ADHOC_UPLOAD_FLAMEBEARER: &str = r#"{"version":1,"flamebearer":{"names":["total","a"],"levels":[[0,1,0,0],[0,1,1,1]],"numTicks":1,"maxSelf":1},"metadata":{"format":"single","spyName":"unknown","sampleRate":100,"units":"","name":"c.txt"},"timeline":null,"groups":{},"heatmap":null}"#;

/// Issue #831: `Get` of an id no upload has.
const PROFILES_ADHOC_GET_BODY: &str = r#"{"id":"00000000-0000-0000-0000-000000000000"}"#;

/// Issue #831: `Diff` of that id with itself.
const PROFILES_ADHOC_DIFF_BODY: &str = r#"{"leftId":"00000000-0000-0000-0000-000000000000","rightId":"00000000-0000-0000-0000-000000000000"}"#;

/// Issue #830: a settings `Delete` of `conformance`.
const PROFILES_SETTINGS_DELETE_BODY: &str = r#"{"name":"conformance"}"#;

/// Issue #827: that window on both sides of a `Diff`.
const PROFILES_DIFF_BASE_BODY: &str =
    r#"{"left":{"start":"1000","end":"4000"},"right":{"start":"1000","end":"4000"}}"#;

/// Issue #825: the same window for `SelectHeatmap`, with a step and a query
/// type: its step is checked before its window.
const PROFILES_HEATMAP_BASE_BODY: &str =
    r#"{"start":"1000","end":"4000","step":15,"queryType":"HEATMAP_QUERY_TYPE_INDIVIDUAL"}"#;

static MANIFEST: &[RouteSpec] = &[
    // -- Ops (always mounted, mode/flag independent) --------------------
    RouteSpec {
        path: "/ready",
        methods: &[Method::Get],
        surface: Surface::OpsPublic,
        gate: Gate::Always,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/metrics",
        methods: &[Method::Get],
        surface: Surface::OpsPublic,
        gate: Gate::Always,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/config",
        methods: &[Method::Get],
        surface: Surface::OpsAuthed,
        gate: Gate::Always,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/buildinfo",
        methods: &[Method::Get],
        surface: Surface::OpsAuthed,
        gate: Gate::Always,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    // -- Admin (issue #746: always mounted, behind the admin pair) -----
    RouteSpec {
        path: "/admin/",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/database",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/config",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/admin.css",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/status",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/database",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/config",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/setup",
        methods: &[Method::Get, Method::Post],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/setup/file",
        methods: &[Method::Post],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: SETUP_FILE_FORM,
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/setup/validate",
        methods: &[Method::Post],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: SETUP_JSON,
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/setup/bundle",
        methods: &[Method::Post],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: SETUP_JSON,
        cases: &[],
    },
    // Issue #948: the member map and a leave. The conformance spawns run
    // no membership (no `PULSUS_PEERS`), where both answer `404` with a
    // JSON body.
    RouteSpec {
        path: "/admin/api/v1/cluster",
        methods: &[Method::Get],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/admin/api/v1/cluster/leave",
        methods: &[Method::Post],
        surface: Surface::Admin,
        gate: Gate::AdminPair,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "{}",
        cases: &[],
    },
    // -- Ingest (WriterMode) ---------------------------------------------
    RouteSpec {
        path: "/v1/logs",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: OTLP_INGEST_CASES,
    },
    RouteSpec {
        path: "/v1/metrics",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: OTLP_INGEST_CASES,
    },
    RouteSpec {
        path: "/v1/traces",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: OTLP_TRACES_INGEST_CASES,
    },
    RouteSpec {
        path: "/v1development/profiles",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: OTLP_PROFILES_INGEST_CASES,
    },
    RouteSpec {
        path: "/api/v1/write",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 204,
        base_query: "",
        cases: REMOTE_WRITE_CASES,
    },
    // -- Bills (issue #1043, docs/api.md §11) -----------------------------
    RouteSpec {
        path: "/api/v1/cost/sources",
        methods: &[Method::Get, Method::Post],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: COST_SOURCE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/sources/{source_id}/manifests/{mapping_version}",
        methods: &[Method::Put],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: COST_MANIFEST_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/sources/{source_id}/imports",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: COST_IMPORT_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/imports/{import_id}",
        methods: &[Method::Get],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/imports/{import_id}/commit",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/imports/{import_id}/parts/{part}",
        methods: &[Method::Put],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/cost/imports/{import_id}/replay",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CostQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    // -- Emissions (issue #1146, docs/api.md §12) --------------------------
    RouteSpec {
        path: "/api/v1/carbon/sources",
        methods: &[Method::Get, Method::Post],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: CARBON_SOURCE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/sources/{source_id}/manifests/{mapping_version}",
        methods: &[Method::Put],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: CARBON_MANIFEST_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/sources/{source_id}/imports",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: CARBON_IMPORT_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/sources/{source_id}/reads",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: CARBON_READ_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/sources/{source_id}/held",
        methods: &[Method::Get],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "from=2026-10&to=2026-11",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/imports/{import_id}",
        methods: &[Method::Get],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/imports/{import_id}/commit",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/imports/{import_id}/parts/{part}",
        methods: &[Method::Put],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/carbon/imports/{import_id}/replay",
        methods: &[Method::Post],
        surface: Surface::DeliveryApi("CarbonQL"),
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 503,
        base_query: "",
        cases: &[],
    },
    // Issue #817: the reference's `/ingest`, served for pprof bodies, at its
    // native path. Success is `200` with an empty body.
    RouteSpec {
        path: "/api/profiles/v1/ingest",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    // -- Logs query, native (ReaderMode) ----------------------------------
    RouteSpec {
        path: "/api/logs/v1/query_range",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_QUERY_LIKE_CASES,
    },
    RouteSpec {
        path: "/api/logs/v1/query",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=count_over_time%28%7Bservice_name%3D%22checkout%22%7D%5B1h%5D%29",
        cases: LOGS_QUERY_LIKE_CASES,
    },
    RouteSpec {
        path: "/api/logs/v1/labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: LOGS_LABELS_CASES,
    },
    RouteSpec {
        path: "/api/logs/v1/label/{name}/values",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: LOGS_LABELS_CASES,
    },
    RouteSpec {
        path: "/api/logs/v1/series",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "match%5B%5D=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_SERIES_CASES,
    },
    // -- Logs tail + stats, native (ReaderMode, issue #74) ----------------
    // Tail's `success_status` is the empirically-pinned 400 a bare GET
    // (no upgrade headers) receives from axum's `WebSocketUpgrade`
    // extractor — the mounting oracle (`Surface::LogsTail`'s doc
    // comment); the real handshake/error matrix lives in
    // `assert_tail_route` + `logs_tail_live.rs`.
    RouteSpec {
        path: "/api/logs/v1/tail",
        methods: &[Method::Get],
        surface: Surface::LogsTail,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 400,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: &[],
    },
    RouteSpec {
        path: "/api/logs/v1/stats",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsStats,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_STATS_CASES,
    },
    // -- Logs volume, native (ReaderMode, issue #169, docs/api.md §2.6) --
    // `Surface::LogsQuery`: success is the standard §2.2 vector envelope
    // (`data` is an object — `expected_data_is_array` does not match
    // `volume`), which the empty-DB matrix asserts as
    // `{"resultType":"vector","result":[]}` via the generic
    // data-is-object check.
    RouteSpec {
        path: "/api/logs/v1/volume",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_VOLUME_CASES,
    },
    // -- Logs patterns, native (ReaderMode, M7-C3 issue #171, docs/api.md
    //    §2.6). `Surface::LogsQuery` with a `data` ARRAY (the Loki-interop
    //    `{"status":"success","data":[...]}` envelope — `expected_data_is_array`
    //    matches `patterns`), which the empty-DB matrix asserts as `[]`.
    RouteSpec {
        path: "/api/logs/v1/patterns",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_PATTERNS_CASES,
    },
    // -- Logs detected labels/fields, native (ReaderMode, issue #170,
    //    docs/api.md §2.6). GET|POST form-encoded (the /labels+/series
    //    precedent). detected_labels' empty base_query is the UNSCOPED
    //    form (a valid request); detected_fields requires `query`.
    RouteSpec {
        path: "/api/logs/v1/detected_labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedLabels,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: LOGS_DETECTED_LABELS_CASES,
    },
    RouteSpec {
        path: "/api/logs/v1/detected_fields",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedFields,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_DETECTED_FIELDS_CASES,
    },
    // Issue #482: the third route in `mount_detected_routes`. `{name}` is
    // not trailing, so the generic matrix's sibling-404 suffix lands on a
    // genuinely unrouted path (the `/label/{name}/values` precedent) and
    // this route needs no dedicated dispatch.
    RouteSpec {
        path: "/api/logs/v1/detected_field/{name}/values",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedFieldValues,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_DETECTED_FIELD_VALUES_CASES,
    },
    // -- Logs query, `/loki/api/v1` compat alias (CompatAndReader) -------
    RouteSpec {
        path: "/loki/api/v1/query_range",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::LokiAliasSuffix {
            suffix: "/query_range",
        },
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        // Review round-1 finding (medium): the alias is a pure route
        // binding onto the native handler (docs/api.md §8.1) — reusing the
        // native route's exact `CaseClass` list (not an empty one) means an
        // alias accidentally wired to the wrong handler still fails this
        // matrix, not just a byte-identity smoke test.
        cases: LOGS_QUERY_LIKE_CASES,
    },
    RouteSpec {
        path: "/loki/api/v1/query",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::LokiAliasSuffix { suffix: "/query" },
        success_status: 200,
        base_query: "query=count_over_time%28%7Bservice_name%3D%22checkout%22%7D%5B1h%5D%29",
        cases: LOGS_QUERY_LIKE_CASES,
    },
    RouteSpec {
        path: "/loki/api/v1/labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::LokiAliasSuffix { suffix: "/labels" },
        success_status: 200,
        base_query: "",
        cases: LOGS_LABELS_CASES,
    },
    RouteSpec {
        path: "/loki/api/v1/label/{name}/values",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::LokiAliasSuffix {
            suffix: "/label/{name}/values",
        },
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/loki/api/v1/series",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::LokiAliasSuffix { suffix: "/series" },
        success_status: 200,
        base_query: "match%5B%5D=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_SERIES_CASES,
    },
    // -- Logs tail + stats, M6 compat aliases (CompatAndReader, #74) -----
    // `DocRef::Verbatim`, not `LokiAliasSuffix`: the §8.1 M6 row spells
    // both alias paths out in full (and `LokiAliasSuffix` is scoped to
    // the M1 row's line). Note the stats alias is `/index/stats` — NOT a
    // prefix swap of the native `/stats`.
    RouteSpec {
        path: "/loki/api/v1/tail",
        methods: &[Method::Get],
        surface: Surface::LogsTail,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 400,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: &[],
    },
    RouteSpec {
        path: "/loki/api/v1/index/stats",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsStats,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_STATS_CASES,
    },
    // -- Logs volume, M7 compat alias (CompatAndReader, issue #169) ------
    // `DocRef::Verbatim`: the §8.1 M7 volume row spells the alias path
    // out in full — and like `/index/stats`, `/index/volume` is NOT a
    // prefix swap of the native `/volume`.
    RouteSpec {
        path: "/loki/api/v1/index/volume",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_VOLUME_CASES,
    },
    // -- Logs detected labels/fields, M7 compat aliases (CompatAndReader,
    //    issue #170). Pure prefix swaps of the native paths (unlike
    //    `/index/stats`/`/index/volume`), mounted via the shared
    //    `mount_detected_routes` helper; reusing the native routes' exact
    //    `CaseClass` lists (the #36 alias pattern — an alias wired to the
    //    wrong handler fails this matrix, not just a byte-identity smoke
    //    test). `DocRef::Verbatim`: the §8.1 M7 row spells both alias
    //    paths out in full.
    RouteSpec {
        path: "/loki/api/v1/detected_labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedLabels,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: LOGS_DETECTED_LABELS_CASES,
    },
    RouteSpec {
        path: "/loki/api/v1/detected_fields",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedFields,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_DETECTED_FIELDS_CASES,
    },
    RouteSpec {
        path: "/loki/api/v1/detected_field/{name}/values",
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsDetectedFieldValues,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_DETECTED_FIELD_VALUES_CASES,
    },
    // -- Logs patterns, M7 compat alias (CompatAndReader, M7-C3 #171) -----
    // A pure prefix swap of the native `/patterns` (docs/api.md §8.1's M7
    // patterns row spells the alias path out in full — `DocRef::Verbatim`,
    // matching the volume/detected M7 rows; the `LokiAliasSuffix` form is
    // scoped to the M1 alias row only). Reuses the native `CaseClass` list.
    RouteSpec {
        path: "/loki/api/v1/patterns",
        // Issue #406 Part B2: the reference registers this route
        // `Methods("GET","POST")` (`pkg/loki/modules.go:687-694`, `:1361-1374`
        // @ v3.7.4 `b318f282`) and answered a form POST 200 where we
        // answered 405 — measured 2026-08-10.
        methods: &[Method::Get, Method::Post],
        surface: Surface::LogsQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=%7Bservice_name%3D%22checkout%22%7D",
        cases: LOGS_PATTERNS_CASES,
    },
    // -- Loki push receiver, `/loki/api/v1` compat alias (CompatAndWriter,
    //    issue #77) -------------------------------------------------------
    // The first WRITER-side compat surface (docs/api.md §8.2): a foreign-
    // format decoder feeding the existing log-storage path, not a route
    // binding onto a native handler. `success_status` is 204 (empty-body,
    // both encodings — oracle-pinned against grafana/loki:3.4.2), so
    // `assert_ingest_route` treats it in the empty-204 family alongside
    // `/api/v1/write`. `DocRef::Verbatim`: the §8.2 table spells the full
    // path out.
    RouteSpec {
        path: "/loki/api/v1/push",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 204,
        base_query: "",
        cases: LOKI_PUSH_CASES,
    },
    // -- Zipkin v2 JSON receiver, `/api/v2/spans` + `/tempo/spans`
    //    (CompatAndWriter, issue #75) ---------------------------------------
    // The second writer-side compat surface (docs/api.md §8.2): a Zipkin v2
    // JSON decoder adapting each span to OTLP and feeding the existing
    // trace-storage path. Both documented paths bind to the same handler.
    // `success_status` is 202 (empty-body, both sync and async — oracle-
    // pinned against openzipkin/zipkin:3), so `assert_ingest_route` treats
    // them in the empty-body family with 202 sync cells. `DocRef::Verbatim`:
    // the §8.2 table spells both paths out.
    RouteSpec {
        path: "/api/v2/spans",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 202,
        base_query: "",
        cases: ZIPKIN_CASES,
    },
    RouteSpec {
        path: "/tempo/spans",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 202,
        base_query: "",
        cases: ZIPKIN_CASES,
    },
    // -- Profile push receivers (CompatAndWriter, issue #817) -------------
    // The reference's Connect push route and its `/ingest` at both of its
    // paths. Success is `200` on all three.
    RouteSpec {
        path: "/push.v1.PusherService/Push",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/ingest",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/pyroscope/ingest",
        methods: &[Method::Post],
        surface: Surface::Ingest,
        gate: Gate::CompatAndWriter,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    // -- Prom API (ReaderMode, no compat aliases) ------------------------
    RouteSpec {
        path: "/api/v1/query",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=up",
        cases: PROM_QUERY_CASES,
    },
    RouteSpec {
        path: "/api/v1/query_range",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        // Exactly at the 11,000-step-interval resolution cap
        // (`(11000-0)/1 == 11000`, 11,001 grid points) — proven by
        // `prom_api/handlers.rs`'s own
        // `query_range_at_exactly_the_cap_passes_param_validation`. Issue
        // #471 M3 moved this from `end=10999`, which after the fix is
        // 10,999 intervals: it still answers `200`, so the fixture would
        // have kept passing while claiming a boundary it no longer sat on.
        base_query: "query=up&start=0&end=11000&step=1",
        cases: PROM_QUERY_RANGE_CASES,
    },
    RouteSpec {
        path: "/api/v1/labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: PROM_LABELS_CASES,
    },
    RouteSpec {
        path: "/api/v1/label/{name}/values",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/series",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "match%5B%5D=up",
        cases: PROM_SERIES_CASES,
    },
    RouteSpec {
        path: "/api/v1/metadata",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/query_exemplars",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "query=up",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/status/buildinfo",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/status/config",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/status/flags",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/status/runtimeinfo",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/status/tsdb",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    // -- Traces fetch (ReaderMode, issue #55) -----------------------------
    // `success_status` is 404: against this suite's empty databases a
    // well-formed absent-id fetch's documented outcome is the
    // mounted-but-absent `not_found` JSON envelope (`Surface::TracesFetch`'s
    // doc comment — it doubles as the mounting oracle).
    RouteSpec {
        path: "/api/traces/v1/trace/{traceId}",
        methods: &[Method::Get],
        surface: Surface::TracesFetch,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    RouteSpec {
        path: "/api/traces/v1/trace/{traceId}/json",
        methods: &[Method::Get],
        surface: Surface::TracesFetch,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    // -- Traces search (ReaderMode, issue #57) ---------------------------
    // `success_status` is 200: against this suite's empty databases a
    // well-formed match-all search returns the documented empty envelope
    // (`{"traces":[],"metrics":{...}}`) — the mounting oracle
    // (`Surface::TracesSearch`'s doc comment).
    RouteSpec {
        path: "/api/traces/v1/search",
        methods: &[Method::Get],
        surface: Surface::TracesSearch,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_SEARCH_BASE_QUERY,
        cases: TRACES_SEARCH_CASES,
    },
    // -- Traces tags (ReaderMode, issue #58) ------------------------------
    // `success_status` is 200: against this suite's empty databases both
    // discovery routes return the documented empty envelope — the
    // mounting oracle (`Surface::TracesTags`'s doc comment).
    RouteSpec {
        path: "/api/traces/v1/tags",
        methods: &[Method::Get],
        surface: Surface::TracesTags,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: TRACES_TAGS_CASES,
    },
    RouteSpec {
        path: "/api/traces/v1/tag/{tag}/values",
        methods: &[Method::Get],
        surface: Surface::TracesTags,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_TAG_VALUES_BASE_QUERY,
        cases: TRACES_TAG_VALUES_CASES,
    },
    // -- Traces metrics (ReaderMode, issue #59) ---------------------------
    // `success_status` is 200: against this suite's empty databases a
    // well-formed match-all metrics query returns the documented
    // Tempo-native envelope — the mounting oracle
    // (`Surface::TracesMetrics`'s doc comment, which carries the two
    // shapes: a DENSE one-series grid on `query_range` (issue #477) and a
    // single scalar-valued series on `query`).
    RouteSpec {
        path: "/api/traces/v1/metrics/query_range",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_RANGE_CASES,
    },
    RouteSpec {
        path: "/api/traces/v1/metrics/query",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_INSTANT_CASES,
    },
    // -- Traces service graph (ReaderMode, issue #173, M7-E1) -------------
    // `success_status` is 200: against this suite's empty databases a
    // well-formed request returns the documented empty envelope
    // `{"edges":[],"truncated":false}` — the mounting oracle
    // (`Surface::TracesGraph`'s doc comment). PulsusDB-native, no Tempo
    // alias, so there is no `CompatAndReader` twin row for it.
    RouteSpec {
        path: "/api/traces/v1/service_graph",
        methods: &[Method::Get],
        surface: Surface::TracesGraph,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_GRAPH_BASE_QUERY,
        cases: TRACES_GRAPH_CASES,
    },
    // -- Traces error origins (ReaderMode, issue #871) --------------------
    // As the service graph: PulsusDB-native, and an empty database answers
    // `{"groups":[],"truncated":false}`.
    RouteSpec {
        path: "/api/traces/v1/error_origins",
        methods: &[Method::Get],
        surface: Surface::TracesErrorOrigins,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_GRAPH_BASE_QUERY,
        cases: TRACES_ERROR_ORIGINS_CASES,
    },
    // -- Tempo compat aliases (CompatAndReader, issue #61) ----------------
    // 14 routes, all GET, all mounted iff `PULSUS_COMPAT_ENDPOINTS=true`
    // AND Reader is mounted (the M1 Loki precedent). Eight are pure route
    // bindings onto the native traces handlers — reusing the native
    // surface, `success_status`, `base_query`, and exact `CaseClass` list
    // (the #36 alias pattern: an alias wired to the wrong handler fails
    // this matrix, not just a byte-identity smoke test); byte-identity on
    // seeded data is proven in `traces_api_live.rs`. Four reshape to
    // Tempo's v1 flat / v2 (no `truncated`) tag shapes (own surfaces);
    // `/api/echo` is a constant. The fourteenth, `/api/v2/traces/{traceId}`
    // (issue #474), is neither: it reuses the native point read but wraps
    // it in its own envelope and answers 200-with-an-empty-trace where the
    // v1 twin answers 404, so it carries its own surface.
    RouteSpec {
        path: "/api/traces/{traceId}",
        methods: &[Method::Get],
        surface: Surface::TracesFetch,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    RouteSpec {
        path: "/api/traces/{traceId}/json",
        methods: &[Method::Get],
        surface: Surface::TracesFetch,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    RouteSpec {
        path: "/tempo/api/traces/{traceId}",
        methods: &[Method::Get],
        surface: Surface::TracesFetch,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    RouteSpec {
        path: "/api/v2/traces/{traceId}",
        methods: &[Method::Get],
        surface: Surface::TracesFetchV2,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: TRACE_FETCH_CASES,
    },
    RouteSpec {
        path: "/api/search",
        methods: &[Method::Get],
        surface: Surface::TracesSearch,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_SEARCH_BASE_QUERY,
        cases: TRACES_SEARCH_CASES,
    },
    RouteSpec {
        path: "/api/v2/search/tags",
        methods: &[Method::Get],
        surface: Surface::TracesTagsV2,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: TRACES_TAGS_CASES,
    },
    RouteSpec {
        path: "/api/v2/search/tag/{tag}/values",
        methods: &[Method::Get],
        surface: Surface::TracesTagsV2,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_TAG_VALUES_BASE_QUERY,
        cases: TRACES_TAG_VALUES_CASES,
    },
    RouteSpec {
        path: "/api/search/tags",
        methods: &[Method::Get],
        surface: Surface::TracesTagsV1,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: TRACES_TAGS_CASES,
    },
    RouteSpec {
        path: "/api/search/tag/{tag}/values",
        methods: &[Method::Get],
        surface: Surface::TracesTagsV1,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_TAG_VALUES_BASE_QUERY,
        cases: TRACES_TAG_VALUES_CASES,
    },
    RouteSpec {
        path: "/api/echo",
        methods: &[Method::Get],
        surface: Surface::Echo,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/metrics/query_range",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_RANGE_CASES,
    },
    RouteSpec {
        path: "/api/metrics/query",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_INSTANT_CASES,
    },
    RouteSpec {
        path: "/tempo/api/metrics/query_range",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_RANGE_CASES,
    },
    RouteSpec {
        path: "/tempo/api/metrics/query",
        methods: &[Method::Get],
        surface: Surface::TracesMetrics,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: TRACES_METRICS_BASE_QUERY,
        cases: TRACES_METRICS_INSTANT_CASES,
    },
    // -- Profiles query API (issue #821, docs/api.md §5) ------------------
    RouteSpec {
        path: "/api/profiles/v1/types",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/labels",
        methods: &[Method::Get, Method::Post],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/label/{name}/values",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/series",
        methods: &[Method::Get, Method::Post],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/Series",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/ProfileTypes",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/LabelNames",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/LabelValues",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/Series",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    // -- Profiles merged flame graph (issue #823, docs/api.md §5) --------
    RouteSpec {
        path: "/api/profiles/v1/merge",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/SelectMergeStacktraces",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    // -- Profiles pprof export (issue #828, docs/api.md §5) ---------------
    RouteSpec {
        path: "/api/profiles/v1/export",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/SelectMergeProfile",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    // -- Profiles time series (issue #824, docs/api.md §5) ---------------
    RouteSpec {
        path: "/api/profiles/v1/select_series",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_GET_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/SelectSeries",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_CONNECT_BASE_BODY,
        cases: &[],
    },
    // -- Profiles diff (issue #827, docs/api.md §5) ---------------------
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/Diff",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_DIFF_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/Diff",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_DIFF_BASE_BODY,
        cases: &[],
    },
    // -- Profiles heatmap (issue #825, docs/api.md §5) -------------------
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_HEATMAP_BASE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/SelectHeatmap",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_HEATMAP_BASE_BODY,
        cases: &[],
    },
    // -- Profiles render routes (issue #829, docs/api.md §5) ------------
    RouteSpec {
        path: "/api/profiles/v1/render",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/render-diff",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_DIFF_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/label-values",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_LABEL_VALUES_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/pyroscope/render",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/pyroscope/render-diff",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_DIFF_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/pyroscope/label-values",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_LABEL_VALUES_BASE_QUERY,
        cases: &[],
    },
    // Issue #832: the compat paths under the native prefix, where the
    // profiles datasource sends them, mounted without the compat flag.
    RouteSpec {
        path: "/api/profiles/v1/pyroscope/render",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/pyroscope/render-diff",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_RENDER_DIFF_BASE_QUERY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/pyroscope/label-values",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_LABEL_VALUES_BASE_QUERY,
        cases: &[],
    },
    // -- Profiles settings, stats and query analysis (issue #830,
    // docs/api.md §5). The settings rows are in this order on purpose:
    // both `Get`s answer `{}` before either `Set` stores, both `Set`s write
    // the same time, and both `Delete`s come last.
    RouteSpec {
        path: "/api/profiles/v1/settings.v1.SettingsService/Get",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/settings.v1.SettingsService/Get",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/settings.v1.SettingsService/Set",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_SETTINGS_SET_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/settings.v1.SettingsService/Set",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_SETTINGS_SET_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/settings.v1.SettingsService/Delete",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_SETTINGS_DELETE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/settings.v1.SettingsService/Delete",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_SETTINGS_DELETE_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/GetProfileStats",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/stats",
        methods: &[Method::Get],
        surface: Surface::ProfilesQuery,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/querier.v1.QuerierService/AnalyzeQuery",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 501,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/settings.v1.RecordingRulesService/{name}",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 501,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/vcs.v1.VCSService/{name}",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 501,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/vcs.v1.VCSService/{name}",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 501,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    // -- Profiles ad hoc uploads (issue #831, docs/api.md §5): `Get` and
    // `Diff` of the zero id answer `404`.
    RouteSpec {
        path: "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_ADHOC_UPLOAD_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/adhocprofiles.v1.AdHocProfileService/Upload",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_ADHOC_UPLOAD_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: PROFILES_ADHOC_GET_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/adhocprofiles.v1.AdHocProfileService/Get",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: PROFILES_ADHOC_GET_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/adhocprofiles.v1.AdHocProfileService/List",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: PROFILES_EMPTY_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::ReaderMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: PROFILES_ADHOC_DIFF_BODY,
        cases: &[],
    },
    RouteSpec {
        path: "/adhocprofiles.v1.AdHocProfileService/Diff",
        methods: &[Method::Post],
        surface: Surface::ProfilesConnect,
        gate: Gate::CompatAndReader,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 404,
        base_query: PROFILES_ADHOC_DIFF_BODY,
        cases: &[],
    },
    // -- OTLP over gRPC (issue #816, docs/api.md §1.1) -------------------
    RouteSpec {
        path: "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
        methods: &[Method::Post],
        surface: Surface::OtlpGrpc,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
        methods: &[Method::Post],
        surface: Surface::OtlpGrpc,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
        methods: &[Method::Post],
        surface: Surface::OtlpGrpc,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
        methods: &[Method::Post],
        surface: Surface::OtlpGrpc,
        gate: Gate::WriterMode,
        status: RouteStatus::Mounted,
        doc_ref: DocRef::Verbatim,
        success_status: 200,
        base_query: "",
        cases: &[],
    },
    // -- Planned (documented, not yet mounted) ---------------------------
    // Representative, not exhaustive (deviation, see issue #36 implementation
    // notes): every M4-M8 §4-§8 row is out of scope for a guard whose only
    // AC is "every *mounted* route is documented" — these entries exist for
    // the endpoint inventory's own documentation value and are excluded
    // from both the drift guard (never `Mounted`) and the docs-gap check
    // (`DocRef::Skip`).
    // Issue #171 (M7-C3): the former Planned `/patterns` row flips to Mounted
    // and moves up into the native logs section above; the compat alias joins
    // the `/loki/api/v1` block. (The detected_labels/detected_fields rows
    // flipped similarly in #170.)
    RouteSpec {
        path: "/api/rules/v1/{kind}",
        methods: &[Method::Get, Method::Post],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Planned { milestone: "M7" },
        doc_ref: DocRef::Skip,
        success_status: 0,
        base_query: "",
        cases: &[],
    },
    RouteSpec {
        path: "/api/v1/rules",
        methods: &[Method::Get],
        surface: Surface::PromApi,
        gate: Gate::ReaderMode,
        status: RouteStatus::Planned { milestone: "M7" },
        doc_ref: DocRef::Skip,
        success_status: 0,
        base_query: "",
        cases: &[],
    },
];

pub fn route_manifest() -> &'static [RouteSpec] {
    MANIFEST
}

// ---------------------------------------------------------------------
// Pinned function bodies (issue #36, task-manager adjudication round 5)
// ---------------------------------------------------------------------

/// Function names this scanner treats as "route-mounting helpers" — a
/// function that is not itself `.merge(`/`.nest(`/`.nest_service(`-based
/// composition, but that a composing function calls to have it register a
/// whole family of routes (`mount_log_query_routes`, docs/api.md §2 — the
/// shared five-route method matrix `logs_api::router`/`compat_router` both
/// delegate to). Pinned explicitly here, by name, rather than derived by
/// a "does this function take a `Router` and register routes" heuristic
/// scan — that heuristic would itself be exactly the kind of semantic
/// inference round 1-4 kept losing to (task-manager adjudication, issue
/// #36 round 5).
/// Issue #170 adds `mount_detected_routes` (the detected_labels/fields
/// family, docs/api.md §2.6 — same `&format!("{prefix}...")` shape,
/// called for both the native and `/loki/api/v1` prefixes).
pub const ROUTE_MOUNTING_HELPERS: &[&str] = &["mount_log_query_routes", "mount_detected_routes"];

/// Issue #990: the one helper that mounts its routes from a list of paths: its
/// file, its name and the list's, which `route_inventory.rs` reads.
pub const LIST_MOUNTING_HELPER: (&str, &str, &str) = (
    "crates/pulsus-server/src/traces_api/mod.rs",
    "mount_by_accept",
    "BY_ACCEPT",
);

/// Functions pinned by NAME rather than by a body token (issue #474). The
/// pair is `(workspace-relative file, function name)`; the file half is
/// load-bearing, because `encode_protobuf` also exists in `assemble.rs`
/// and only the v2 envelope encoder is pinned here.
///
/// `traces_api/fetch_v2.rs::encode_protobuf` writes the two envelope
/// fields directly, with no message type, no `Option`, and no branch.
/// That shape is not observable in the bytes it emits: an envelope whose
/// fields are `Option` and are populated `Some(<default>)` produces the
/// same 4 bytes empty and the same 96 bytes populated, so no wire
/// witness can separate the two. Pinning the body text is what separates
/// them.
pub const EXPLICITLY_PINNED_FUNCTIONS: &[(&str, &str)] = &[
    (LIST_MOUNTING_HELPER.0, LIST_MOUNTING_HELPER.1),
    (
        "crates/pulsus-server/src/traces_api/fetch_v2.rs",
        "encode_protobuf",
    ),
    // Issue #587: the three fetch handlers' shared bodies. Each now reads
    // a request window, takes the statement-id prefix its caller minted,
    // reports the one degraded state a fetch can detect, and reports which
    // route answered — four things a route's own signature does not show.
    // Pinning the bodies is what makes a parameter or a report reaching a
    // fetch handler a snapshot change rather than a silent one.
    //
    // Re-derived in the 2026-10-03 review round: the query-id header moved
    // OUT of these bodies to the three wrappers, so it is attached to the
    // errors as well as the `200` (docs/api.md §4.1), and the route report
    // came in. The header's absence from the pinned text is the point —
    // putting it back into either `200` tuple is what this snapshot now
    // refuses.
    (
        "crates/pulsus-server/src/traces_api/handlers.rs",
        "trace_by_id_impl",
    ),
    (
        "crates/pulsus-server/src/traces_api/handlers.rs",
        "trace_by_id_v2_impl",
    ),
];

/// One pinned function whose *entire body* is exact-pinned — round-5
/// finding: per-call-site pinning (round 4) collapsed distinct call sites
/// with identical text onto one set entry, hiding a second, textually-
/// identical `.merge(...)` added under a different match arm (a real
/// mode-gating change). Pinning the *whole function body* instead makes
/// occurrence count, match-arm placement, and every other control-flow
/// detail part of the pinned text by construction: two merges where there
/// used to be one is a different body, full stop, regardless of whether
/// the two calls read identically in isolation.
///
/// `body` is the function's body text (strictly between its braces),
/// whitespace-normalized (`route_inventory.rs`'s `normalize_whitespace` —
/// a pure reformat never trips the guard, any real content change does).
/// Every non-test function in either scanned tree whose body contains a
/// `.merge(`/`.nest(`/`.nest_service(`/`.fallback(`/
/// `.method_not_allowed_fallback(` token, or a call to a
/// [`ROUTE_MOUNTING_HELPERS`] name, needs an entry here — as does every
/// `(file, function)` pair listed in [`EXPLICITLY_PINNED_FUNCTIONS`],
/// which is the third selector: a function pinned for what its body text
/// must NOT become rather than for a token it contains. Re-derive it
/// (and reconcile [`route_manifest`] alongside it) whenever
/// `every_pinned_function_body_matches_the_snapshot_exactly` reports a
/// drift. Any edit to one of these few load-bearing functions — even one
/// that only adds a second, textually-identical composition call under a
/// different branch — forces this re-derivation; that is the guard doing
/// its job, not a false positive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PinnedFunctionBody {
    /// Workspace-relative path, e.g. `crates/pulsus-server/src/app.rs`.
    pub file: &'static str,
    pub function: &'static str,
    pub body: &'static str,
}

static PINNED_FUNCTION_BODIES: &[PinnedFunctionBody] = &[
    // Issue #917 part 2: the peer listener, on its own port; its two calls
    // are dispatched by one handler and are not routes of the API router.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/peer_api.rs",
        function: "router",
        body: "axum::Router::new().fallback(dispatch).with_state(state)",
    },
    // Re-pinned for issue #803 (both fetch handlers): the fetch is one read
    // request through `with_engine`, which builds the prefixed engine.
    // Re-pinned for issue #956: the trace is written by `write_trace`, counted and timed.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/traces_api/handlers.rs",
        function: "trace_by_id_impl",
        body: "let tenant = tenant.map_err(ApiError::Tenant)?; let hex32 = params::parse_trace_id(raw_trace_id)?; let window = params::parse_fetch_window(raw_query)?; let hex = &hex32; let fetched = with_engine(&state, &tenant, Some(stmt_prefix), |engine| async move {Ok(engine.fetch_by_id(hex, window).await?)}).await?; report_fetch_route(fetched.route); if fetched.spans.is_empty() {return Err(ApiError::NotFound);} let data = AssembledTrace::from_fetched(&trace_id_bytes(&hex32), fetched)?; report_missing_resources(&state, data.missing_resources()); let wants = match negotiate_headers {None => Wants::Json, Some(headers) => negotiate::negotiate_from_headers(headers)?,}; let (content_type, body) = write_trace(&data, wants, assemble::encode_json, assemble::encode_protobuf)?; Ok((StatusCode::OK, [(header::CONTENT_TYPE, content_type.to_string())], body).into_response())",
    },
    PinnedFunctionBody {
        file: LIST_MOUNTING_HELPER.0,
        function: LIST_MOUNTING_HELPER.1,
        body: "for (path, _, methods) in BY_ACCEPT.iter().filter(|(_, of, _)| *of == surface) {router = router.route(path, methods());} router",
    },
    // Re-pinned for issue #956: the trace is written by `write_trace`, counted and timed.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/traces_api/handlers.rs",
        function: "trace_by_id_v2_impl",
        body: "let tenant = tenant.map_err(ApiError::Tenant)?; let hex32 = params::parse_trace_id(raw_trace_id)?; let window = params::parse_fetch_window(raw_query)?; let hex = &hex32; let fetched = with_engine(&state, &tenant, Some(stmt_prefix), |engine| async move {Ok(engine.fetch_by_id(hex, window).await?)}).await?; report_fetch_route(fetched.route); let trace = if fetched.spans.is_empty() {AssembledTrace::empty()} else {AssembledTrace::from_fetched(&trace_id_bytes(&hex32), fetched)?}; report_missing_resources(&state, trace.missing_resources()); let wants = negotiate::negotiate_from_headers(negotiate_headers)?; let (content_type, body) = write_trace(&trace, wants, fetch_v2::encode_json, fetch_v2::encode_protobuf)?; Ok((StatusCode::OK, [(header::CONTENT_TYPE, content_type.to_string())], body).into_response())",
    },
    // Issue #1146: the routes of every language's deliveries, around one
    // `Checks` and one `Intake`.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/delivery_api/mod.rs",
        function: "router",
        body: "costql_api::router().merge(carbonql_api::router()).layer(middleware::timeout_layer(config)).merge(costql_api::upload_router()).merge(carbonql_api::upload_router()).layer(Extension(Arc::new(Checks::default()))).layer(Extension(Arc::new(Intake::new(config))))",
    },
    // Re-pinned for issue #838: the request-metrics layer joins the outer router layer.
    // Re-pinned for issue #914: the explain-only refusal joins as a route layer.
    // Re-pinned for issue #956: the slow query log wraps the authenticated routes.
    // Re-pinned for issue #990: `Vary` on every answer of the routes that answer by `Accept`.
    // Re-pinned for issues #1043 and #1146: the routes of deliveries, outside the login layer.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/app.rs",
        function: "build_router",
        body: "let mut authed = ops::ops_authed_router().merge(modes::mount_subsystems(Router::new(), config)); authed = compat::apply_aliases(authed, config); authed = authed.route_layer(axum::middleware::from_fn(middleware::explain_only_gate)); authed = authed.layer(middleware::timeout_layer(config)); if let Some(auth) = middleware::auth_layer(config) {authed = authed.layer(auth);} if modes::mounted(config).contains(&modes::Subsystem::Writer) {authed = crate::delivery_api::router(config).merge(authed);} authed = authed.layer(axum::middleware::from_fn(crate::traces_api::vary_by_accept)); authed = crate::slow_query::apply(authed, config.slow_query_threshold.map(|t| t.0)); authed = authed.layer(axum::middleware::from_fn(crate::request_id::stamp)); let router = outer_layers(ops::ops_public_router().route_layer(axum::middleware::from_fn(middleware::explain_only_gate)).merge(authed), config, Some(state.request_metrics))?; let router = crate::admin::router(config, Some(state.request_metrics)).merge(router); Ok(router.with_state(state))",
    },
    // Issue #746 part B: the admin UI's router, merged ahead of the
    // data-plane router in `build_router`. Re-pinned when it became always
    // mounted (both bodies).
    // Re-pinned for issue #838: the request-metrics layer joins the outer router layer.
    // Re-pinned for issue #914: the explain-only refusal joins as a route layer.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/admin/mod.rs",
        function: "router",
        body: "let page_auth = crate::middleware::admin_auth_layer(config, false); let api_auth = crate::middleware::admin_auth_layer(config, true); let pages = Router::new().route(\"/admin/\", get(pages::status)).route(\"/admin/database\", get(pages::database)).route(\"/admin/config\", get(pages::config)).route(\"/admin/setup\", get(setup::form).post(setup::submit)).route(\"/admin/setup/file\", post(setup::file)).route(\"/admin/admin.css\", get(pages::css)).route_layer(axum::middleware::from_fn(crate::middleware::explain_only_gate)).layer(page_auth); let api = Router::new().route(\"/admin/api/v1/status\", get(api::status)).route(\"/admin/api/v1/database\", get(api::database)).route(\"/admin/api/v1/config\", get(api::config)).route(\"/admin/api/v1/setup/validate\", post(api::setup_validate)).route(\"/admin/api/v1/setup/bundle\", post(api::setup_bundle)).route(\"/admin/api/v1/cluster\", get(api::cluster)).route(\"/admin/api/v1/cluster/leave\", post(api::cluster_leave)).route_layer(axum::middleware::from_fn(crate::middleware::explain_only_gate)).layer(api_auth); let router = pages.merge(api).layer(axum::middleware::from_fn(headers)).layer(axum::middleware::from_fn(crate::request_id::stamp)); match metrics {Some(t) => router.layer(tower::ServiceBuilder::new().layer(crate::request_metrics::RequestMetricsLayer::new(t)).layer(crate::middleware::trace_layer())), None => router.layer(crate::middleware::trace_layer()),}",
    },
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/modes.rs",
        function: "mount_subsystems",
        body: "let mut router = router; for subsystem in mounted(cfg) {router = match subsystem {Subsystem::Writer => router.merge(writer_router()), Subsystem::Reader => router.merge(reader_router()), Subsystem::Ruler => router.merge(ruler_router()),};} router",
    },
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/compat.rs",
        function: "apply_aliases",
        // Re-pinned for issue #817: the profile push receivers' merge joins
        // the Writer-gated branch. Re-pinned for issue #821: the profiles
        // Connect paths join the Reader block. (Previously re-pinned for
        // issue #75's Zipkin receiver, #77's Loki push mount, and #61's Tempo
        // trace-alias merge in the Reader block.)
        // Re-pinned for issue #990: the reads behind the memory guard, the
        // echo and the profile routes that store something beside it.
        body: "if !cfg.compat_endpoints {return router;} let mut router = router; if modes::mounted(cfg).contains(&Subsystem::Reader) {let reads = crate::logs_api::compat_router().merge(crate::traces_api::compat_router()).merge(crate::profiles_api::compat_router()); router = router.merge(crate::memory_limit::guard(reads)).merge(crate::traces_api::echo_router()).merge(crate::profiles_api::compat_writes());} if modes::mounted(cfg).contains(&Subsystem::Writer) {router = router.merge(crate::ingest::loki_push_compat_router()); router = router.merge(crate::ingest::zipkin_compat_router()); router = router.merge(crate::ingest::profiles_compat_router());} router",
    },
    // Re-pinned for issue #990: the reads behind the memory guard, the profile
    // routes that store something beside it.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/subsystems.rs",
        function: "reader_router",
        body: "let reads = crate::logs_api::router().merge(crate::prom_api::router()).merge(crate::traces_api::router()).merge(crate::profiles_api::router()); crate::memory_limit::guard(reads).merge(crate::profiles_api::writes())",
    },
    // Re-pinned for issue #406 Part B2: `/stats`, `/volume` and
    // `/patterns` gained a `POST` binding on both surfaces. (Previously
    // re-pinned for #170's `mount_detected_routes` finish, #169's
    // `/volume` + `/index/volume` explicit mounts, and #74's tail + stats
    // mounts.)
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/logs_api/mod.rs",
        function: "router",
        body: "let router = mount_log_query_routes(Router::new(), \"/api/logs/v1\").route(\"/api/logs/v1/tail\", get(tail::tail)).route(\"/api/logs/v1/stats\", get(stats::stats).post(stats::stats_post)).route(\"/api/logs/v1/volume\", get(volume::volume).post(volume::volume_post)).route(\"/api/logs/v1/patterns\", get(patterns::patterns).post(patterns::patterns_post)); mount_detected_routes(router, \"/api/logs/v1\")",
    },
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/logs_api/mod.rs",
        function: "compat_router",
        body: "let router = mount_log_query_routes(Router::new(), \"/loki/api/v1\").route(\"/loki/api/v1/tail\", get(tail::tail)).route(\"/loki/api/v1/index/stats\", get(stats::stats).post(stats::stats_post)).route(\"/loki/api/v1/index/volume\", get(volume::volume).post(volume::volume_post)).route(\"/loki/api/v1/patterns\", get(patterns::patterns).post(patterns::patterns_post)); mount_detected_routes(router, \"/loki/api/v1\")",
    },
    // NOT a router-composition function — this is the Loki-push `PushRequest`'s
    // hand-written `prost::Message::merge` (issue #115 round 2), which routes the
    // raw merge entry point through the aggregate-bounded twin. Its body contains
    // a `bounded.merge(buf)` call, so the textual `.merge(` scan pins it here even
    // though it mounts no routes; re-derive if that decode-bounds body changes.
    // Re-derived for issue #115 round 3: the error-path restoration (assign the
    // twin's streams back on both Ok and Err rather than early-`?`) changed the
    // last three statements of this body.
    // Re-derived for issue #168: the twin now additionally seeds `decoded_bytes`
    // with the shared `decoded_push_request_bytes` re-sum (decode-time byte
    // budget), which hoisted the `std::mem::take` into a `let streams` binding.
    PinnedFunctionBody {
        file: "crates/pulsus-write/src/protocols/loki_push.rs",
        function: "merge",
        body: "let streams = std::mem::take(&mut self.streams); let mut bounded = BoundedPushRequest {total_entries: streams.iter().map(|s| s.entries.len()).sum(), decoded_bytes: decoded_push_request_bytes(&streams), streams,}; let result = bounded.merge(buf); self.streams = bounded.streams; result",
    },
    // NOT a router-composition function — this is the remote-write
    // `WriteRequest`'s hand-written `prost::Message::merge` (issue #115 track 3,
    // finding #62), which routes the raw merge entry point through the
    // aggregate-bounded `BoundedWriteRequest` twin. Its body contains a
    // `bounded.merge(buf)` call, so the textual `.merge(` scan pins it here even
    // though it mounts no routes; re-derive if that decode-bounds body changes.
    // (The `merge_length_delimited` sibling needs no pin: its body's
    // `bounded.merge_length_delimited(buf)` does not contain the `.merge(`
    // scanner token.)
    // Re-derived for issue #140: the inline aggregate re-sum seeding was
    // hoisted into `BoundedWriteRequest::seeded_from` so the histogram
    // span/bucket aggregates are re-summed alongside labels/samples on both
    // raw merge entry points.
    PinnedFunctionBody {
        file: "crates/pulsus-write/src/protocols/remote_write.rs",
        function: "merge",
        body: "let mut bounded = BoundedWriteRequest::seeded_from(std::mem::take(&mut self.timeseries), std::mem::take(&mut self.metadata)); let result = bounded.merge(buf); self.timeseries = bounded.timeseries; self.metadata = bounded.metadata; result",
    },
    // Issue #474: pinned by NAME (`EXPLICITLY_PINNED_FUNCTIONS`), not by a
    // body token — this function composes no routes. The v2 fetch
    // envelope's two fields are written directly, with no message type, no
    // `Option` and no branch; an `Option`-typed envelope populated
    // `Some(<default>)` emits identical bytes on every input, so the body
    // text is the only thing that separates the two shapes.
    PinnedFunctionBody {
        file: "crates/pulsus-server/src/traces_api/fetch_v2.rs",
        function: "encode_protobuf",
        body: "let trace_bytes = trace.as_traces_data().encode_to_vec(); let mut out = Vec::with_capacity(trace_bytes.len() + 8); prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, &mut out); prost::encoding::encode_varint(trace_bytes.len() as u64, &mut out); out.extend_from_slice(&trace_bytes); out.extend_from_slice(&[0x12, 0x00]); out",
    },
];

pub fn pinned_function_bodies() -> &'static [PinnedFunctionBody] {
    PINNED_FUNCTION_BODIES
}
