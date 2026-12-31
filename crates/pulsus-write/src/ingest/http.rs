//! The `POST /v1/logs`, `POST /v1/metrics`, `POST /v1/traces`, and
//! `POST /api/v1/write` axum handlers (docs/api.md §1.1-1.2): decompress ->
//! prost-decode -> `otlp_logs::parse`/`otlp_metrics::parse`/
//! `otlp_traces::parse_landing`/`remote_write::parse` -> hand rows to a
//! [`LogSink`]/[`MetricSink`]/[`TraceSink`] -> render the response. A thin
//! layer over the pure parsers — no batching, no ClickHouse writes
//! (architect plan, "out of scope"). [`ingest_metrics`]/[`metrics`] (issue
//! #27) and [`ingest_traces`]/[`traces`] (issue #54) reuse every piece of
//! [`ingest`]/[`logs`]'s (issue #8/#15) machinery below — capped body
//! reads, decompression, `google.rpc.Status` error rendering,
//! classification, and the sync/async admission branch — the only
//! signal-specific additions are [`decode_metrics_request`]/
//! [`decode_traces_request`] and [`export_metrics_response`]/
//! [`export_traces_response`]. [`ingest_remote_write`] (issue #28) reuses
//! the same capped-body-read/classification/sync-async-admission shape but
//! renders remote-write-shaped responses instead (empty `204`/`202`,
//! plain-text errors — see its own doc comment for why it cannot reuse
//! [`export_metrics_response`]/[`status_response`]).
//!
//! [`ingest`]/[`ingest_metrics`]/[`ingest_remote_write`] are the
//! state-agnostic cores (issue #15 architect plan): `&dyn LogSink`/
//! `&dyn MetricSink` rather than a generic `State<Arc<S>>` extractor,
//! because `pulsus-server`'s concrete sinks (`WriterSink`/
//! `MetricWriterSink`, each wrapping an async-filled writer slot) cannot
//! implement `FromRef<AppState>` through an `Arc` — `Arc` is not
//! `#[fundamental]`, so `Arc<WriterSink>: FromRef<AppState>` is an
//! orphan-rule violation from this crate's side. A `&dyn LogSink`/
//! `&dyn MetricSink` core sidesteps the state-type gymnastics entirely:
//! the server's own thin `axum::extract::State<AppState>` handler pulls
//! its sink out of `AppState` and calls straight into [`ingest`]/
//! [`ingest_metrics`]/[`ingest_remote_write`]. [`logs`]/[`metrics`] (this
//! crate's own generic-`State` mount points, used by its own tests and any
//! caller with a concrete, `FromRef`-able sink type) are now one-line
//! delegates to them; [`ingest_remote_write`] has no such generic-`State`
//! wrapper (no test or caller has needed one yet).

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use http_body_util::BodyExt;
use prost::Message;

use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceResponse;
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};

use crate::error::LogsIngestError;
use crate::ingest::decompress::{self, Encoding};
use crate::ingest::metrics::MetricSink;
use crate::ingest::profiles::ProfileSink;
use crate::ingest::traces::ParsedTraceLanding;
use crate::ingest::traces::TraceSink;
use crate::ingest::{
    AdmitRefusal, KEY_REUSED_MESSAGE, LogSink, PushHeaders, RefusedPush, push_too_large_message,
    push_too_many_days_message,
};
use crate::protocols::otlp_logs::LogIngestSettings;
use crate::protocols::otlp_metrics::MetricIngestSettings;
use crate::protocols::{
    loki_push, otlp_logs, otlp_metrics, otlp_profiles, otlp_traces, profile_model, remote_write,
    zipkin,
};

/// `X-Pulsus-Async` request header (docs/api.md "Request headers"): `1`
/// selects async-mode (enqueue, `202`); absent or any other value selects
/// sync-mode (confirm flush, `200`) — this handler has no `Config` to read
/// a configured default from (out of scope, architect plan: "sync/async
/// flush confirmation beyond reading `X-Pulsus-Async`"), so sync is the
/// hardcoded default for a missing header.
const ASYNC_HEADER: &str = "x-pulsus-async";

/// `Idempotency-Key` (issue #494): a client that must have two identical
/// bodies stored separately says so with two different values here. Absent,
/// a push is identified by its own content.
const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";

/// `Retry-Attempt` (issue #494): the attempt number, `1` upward. It is
/// never a suppression key — it only labels the duplicate counter with
/// whether the client declared the retry.
const RETRY_ATTEMPT_HEADER: &str = "retry-attempt";

const PROTOBUF_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/x-protobuf");

/// Hand-rolled minimal `google.rpc.Status` (architect plan amendment 2):
/// just `code`/`message` at their real `google.rpc.Status` field tags (1,
/// 2) — no `details`, which this receiver never needs. The whole-request
/// error body for every failure class this handler returns (400/429/503).
// `::prost::Message`'s derive macro generates its own `Debug` impl (the
// generated OTLP message types below follow the same pattern), so `Debug`
// is not in this derive list.
#[derive(Clone, PartialEq, ::prost::Message)]
struct Status {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// `POST /v1/logs`: decompress, decode, parse, admit, respond — the
/// state-agnostic core every mount point (this crate's own [`logs`],
/// `pulsus-server`'s `ingest_logs`) delegates to.
///
/// Extracts `Body` rather than `Bytes` (plan amendment 3, code review
/// finding): the `Bytes` extractor engages axum's `DefaultBodyLimit` (2 MiB
/// default) and rejects an over-limit body with a plain `413` before this
/// handler ever runs, which pre-empts the documented 64 MiB decompressed-
/// size cap and its `OversizeBody -> 400/code=3` OTLP error mapping.
/// `Body` bypasses `DefaultBodyLimit` entirely, so [`read_capped_body`]
/// becomes the sole bound — no `DefaultBodyLimit::disable()` layer needed.
pub async fn ingest(
    sink: &dyn LogSink,
    headers: HeaderMap,
    body: Body,
    settings: LogIngestSettings,
) -> Response {
    // Issue #653: the tenant first; an invalid one stores nothing.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return status_response(StatusCode::BAD_REQUEST, 3, err.to_string()),
    };
    let now_ns = now_unix_nanos();

    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        Err(err) => return error_response(err),
    };

    let request = match decode_request(&headers, &body) {
        Ok(request) => request,
        Err(err) => return error_response(err),
    };

    // Fallible since the `AnyValue` recursion-depth guard (finding #54): a
    // maliciously deep body/attribute tree is a whole-request 400/`code = 3`
    // reject, the same classification a decode failure gets. `ingest` returns
    // `Response` (not `Result`), so this matches rather than `?`-propagates.
    let parsed = match otlp_logs::parse(&request, now_ns, settings) {
        Ok(parsed) => parsed,
        Err(err) => return error_response(err),
    };
    let rejected = parsed.rejected;
    let rejected_message = parsed.rejected_message.clone();
    // Stream-local label-bound failures (issue #374). Upstream reports them
    // through the gRPC status, not through OTLP partial success — its
    // `OTLPPushHandler` shares the distributor's validation path and its
    // `push.OTLPError` writer turns the accumulated `400` into a
    // `google.rpc.Status` (`pkg/distributor/http.go:28-33 @ v3.7.4`) — and the
    // streams that passed are written first, as on the Loki-push path.
    // Cloned, not taken (issue #494): the writer needs to see that this
    // parse carried stream-local failures, because a request whose admitted
    // subset is not the whole request is never claimed.
    let stream_errors = parsed.stream_errors.clone();
    // "Return early if none of the streams contained entries"
    // (`pkg/distributor/distributor.go:786-789 @ v3.7.4`).
    if !stream_errors.is_empty() && parsed.rows.is_empty() && parsed.streams.is_empty() {
        return status_response(
            StatusCode::BAD_REQUEST,
            3,
            group_stream_errors(stream_errors),
        );
    }
    // Issue #901: what the answer reports refused — the streams when there
    // are any, since the answer is then their `400`, else the records.
    let refused = if !stream_errors.is_empty() {
        Some(refused_streams(&headers, &stream_errors, &parsed))
    } else if rejected > 0 {
        Some(refused_push(
            &headers,
            ("logs", "log records"),
            rejected,
            otlp_log_record_count(&request),
            rejected_message.as_deref(),
        ))
    } else {
        None
    };
    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, parsed, push) {
            Ok(()) if stream_errors.is_empty() => with_refused(
                export_response(StatusCode::ACCEPTED, rejected, rejected_message),
                refused,
            ),
            Ok(()) => with_refused(
                status_response(
                    StatusCode::BAD_REQUEST,
                    3,
                    group_stream_errors(stream_errors),
                ),
                refused,
            ),
            Err(refusal) => otlp_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, parsed, push) {
        Ok(wait) => match wait.await {
            Ok(()) if stream_errors.is_empty() => with_refused(
                export_response(StatusCode::OK, rejected, rejected_message),
                refused,
            ),
            Ok(()) => with_refused(
                status_response(
                    StatusCode::BAD_REQUEST,
                    3,
                    group_stream_errors(stream_errors),
                ),
                refused,
            ),
            Err(err) => error_response(err),
        },
        Err(refusal) => otlp_refusal_response(refusal),
    }
}

/// This crate's own generic-`State` mount point: `S` is the concrete
/// [`LogSink`] the caller mounts this handler with via
/// `axum::routing::post(logs::<S>).with_state(Arc::new(sink))`. A one-line
/// delegate to [`ingest`] — see this module's doc comment for why
/// `pulsus-server` cannot reuse this generic form and mounts [`ingest`]
/// directly instead.
pub async fn logs<S>(State(sink): State<Arc<S>>, headers: HeaderMap, body: Body) -> Response
where
    S: LogSink + 'static,
{
    // This crate's own generic mount point carries no `Config`; it uses the
    // defaults (level discovery on, the reference's own default), exactly as
    // `metrics` below passes `MetricIngestSettings::default()`. The server
    // threads the configured settings through `pulsus_write::ingest`.
    ingest(sink.as_ref(), headers, body, LogIngestSettings::default()).await
}

/// `POST /v1/metrics` (issue #27): the metrics analog of [`ingest`] —
/// identical decompress/decode/parse/admit/respond shape, reusing every
/// shared helper below verbatim. See this module's doc comment for why
/// `pulsus-server` mounts this `&dyn MetricSink` core directly rather than
/// [`metrics`]'s generic-`State` form.
pub async fn ingest_metrics(
    sink: &dyn MetricSink,
    headers: HeaderMap,
    body: Body,
    settings: MetricIngestSettings,
) -> Response {
    // Issue #635 part 4: the tenant first; an invalid one stores nothing.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return status_response(StatusCode::BAD_REQUEST, 3, err.to_string()),
    };
    let now_ns = now_unix_nanos();

    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        Err(err) => return error_response(err),
    };

    let request = match decode_metrics_request(&headers, &body) {
        Ok(request) => request,
        Err(err) => return error_response(err),
    };

    // Fallible, unlike the logs parse: the metrics parser's expansion
    // budget (`otlp_metrics::MAX_EXPANDED_BYTES`, a structural whole-request
    // bound, issue #62) and its name/label normalization rejections (issue
    // #461) surface here as the same 400/`code = 3` classification a decode
    // failure gets. `settings` carries the exponential-histogram storage
    // path (issue #120) and the OTLP translation knobs (issue #461).
    let parsed = match otlp_metrics::parse(&request, now_ns, settings) {
        Ok(parsed) => parsed,
        Err(err) => return error_response(err),
    };
    let rejected = parsed.rejected;
    let rejected_message = parsed.rejected_message.clone();
    // Issue #901.
    let refused = (rejected > 0).then(|| {
        refused_push(
            &headers,
            ("metrics", "data points"),
            rejected,
            otlp_data_point_count(&request),
            rejected_message.as_deref(),
        )
    });

    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, parsed, push) {
            Ok(()) => with_refused(
                export_metrics_response(StatusCode::ACCEPTED, rejected, rejected_message),
                refused,
            ),
            Err(refusal) => otlp_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, parsed, push) {
        Ok(wait) => match wait.await {
            Ok(()) => with_refused(
                export_metrics_response(StatusCode::OK, rejected, rejected_message),
                refused,
            ),
            Err(err) => error_response(err),
        },
        Err(refusal) => otlp_refusal_response(refusal),
    }
}

/// This crate's own generic-`State` mount point for [`ingest_metrics`] —
/// mirrors [`logs`] exactly.
pub async fn metrics<S>(State(sink): State<Arc<S>>, headers: HeaderMap, body: Body) -> Response
where
    S: MetricSink + 'static,
{
    // This crate's own generic mount point carries no `Config`; it uses the
    // defaults (`Classic` exponential histograms, the reference's OTLP
    // translation defaults). The server threads the configured settings
    // through `pulsus_write::ingest_metrics` directly.
    ingest_metrics(
        sink.as_ref(),
        headers,
        body,
        MetricIngestSettings::default(),
    )
    .await
}

/// `POST /v1/traces` (issue #54): the traces analog of [`ingest`] —
/// identical decompress/decode/parse/admit/respond shape, reusing every
/// shared helper below verbatim. See this module's doc comment for why
/// `pulsus-server` mounts this `&dyn TraceSink` core directly rather than
/// [`traces`]'s generic-`State` form.
pub async fn ingest_traces(sink: &dyn TraceSink, headers: HeaderMap, body: Body) -> Response {
    // Issue #738: the tenant first; an invalid one stores nothing.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return status_response(StatusCode::BAD_REQUEST, 3, err.to_string()),
    };
    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        Err(err) => return error_response(err),
    };

    let request = match decode_traces_request(&headers, &body) {
        Ok(request) => request,
        Err(err) => return error_response(err),
    };

    // Fallible, unlike the logs/metrics parses: the AnyValue depth guard,
    // the expansion budget (`otlp_traces::MAX_EXPANDED_BYTES`) and the
    // stored-path count are whole-request bounds and surface here as the
    // same 400/`code = 3` classification a decode failure gets.
    let landing = match otlp_traces::parse_landing(&request) {
        Ok(landing) => landing,
        Err(err) => return error_response(err),
    };
    let rejected = landing.rejected;
    let rejected_message = landing.rejected_message.clone();
    // Issue #901.
    let refused = (rejected > 0).then(|| {
        refused_push(
            &headers,
            ("traces", "spans"),
            rejected,
            otlp_span_count(&request),
            rejected_message.as_deref(),
        )
    });
    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, landing, push) {
            Ok(()) => with_refused(
                export_traces_response(StatusCode::ACCEPTED, rejected, rejected_message),
                refused,
            ),
            Err(refusal) => otlp_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, landing, push) {
        Ok(wait) => match wait.await {
            Ok(()) => with_refused(
                export_traces_response(StatusCode::OK, rejected, rejected_message),
                refused,
            ),
            Err(err) => error_response(err),
        },
        Err(refusal) => otlp_refusal_response(refusal),
    }
}

/// `POST /v1development/profiles` (docs/api.md §1.1): OTLP profiles,
/// development version 1, as protobuf or OTLP/JSON. The tenant, then the
/// version header, then the body under `max_body_bytes` as read and as
/// decompressed (`0` is no cap), then decode, conversion and the profile
/// model; every check finishes before admission, so a push is admitted whole
/// or not at all.
///
/// The answers are the other OTLP routes', with three of the reference's: a
/// body over the cap is `413` and one that does not decode `400`, both in
/// the reference's plain text ([`go_http_error_response`]); success is the
/// empty `ExportProfilesServiceResponse` whatever the request's encoding.
pub async fn ingest_otlp_profiles(
    sink: &dyn ProfileSink,
    headers: HeaderMap,
    body: Body,
    max_body_bytes: u64,
) -> Response {
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return status_response(StatusCode::BAD_REQUEST, 3, err.to_string()),
    };
    let header_less = match profiles_version(&headers) {
        Ok(header_less) => header_less,
        Err(message) => return status_response(StatusCode::BAD_REQUEST, 3, message),
    };
    let cap = match max_body_bytes {
        0 => usize::MAX,
        n => usize::try_from(n).unwrap_or(usize::MAX),
    };
    let body = match read_capped_body(body, cap).await {
        Ok(body) => body,
        Err(LogsIngestError::OversizeBody { .. }) => {
            return profiles_too_large("profile payload size exceeds limit", max_body_bytes);
        }
        Err(err) => return error_response(err),
    };
    let encoding = match content_encoding(&headers) {
        Ok(encoding) => encoding,
        Err(err) => return error_response(err),
    };
    let bytes = match decompress::decompress_capped(encoding, &body, cap) {
        Ok(bytes) => bytes,
        Err(LogsIngestError::OversizeBody { .. }) => {
            return profiles_too_large(
                "uncompressed profile payload size exceeds limit",
                max_body_bytes,
            );
        }
        Err(err) => return error_response(err),
    };
    drop(body);

    let decoded = if is_json_content_type(&headers) {
        otlp_profiles::decode_json(&bytes, header_less)
    } else {
        otlp_profiles::decode(&bytes, header_less)
    };
    let request = match decoded {
        Ok(request) => request,
        Err(LogsIngestError::Decode(_)) => {
            return go_http_error_response(
                StatusCode::BAD_REQUEST,
                "Failed to parse protobuf request\n".to_string(),
            );
        }
        Err(LogsIngestError::DecodeJson(_)) => {
            return go_http_error_response(
                StatusCode::BAD_REQUEST,
                "Failed to parse JSON request\n".to_string(),
            );
        }
        Err(err) => return error_response(err),
    };
    drop(bytes);

    let inputs = match otlp_profiles::to_inputs(&request, header_less) {
        Ok(inputs) => inputs,
        Err(refusal) => return error_response(LogsIngestError::ProfilesRequest(refusal.message)),
    };
    drop(request);
    let accepted = if is_async(&headers) {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    // A request with no samples stores nothing and is a success.
    if inputs.is_empty() {
        return export_profiles_response(accepted);
    }
    let landing = match profile_model::parse_profiles(inputs, now_unix_nanos() / 1_000_000) {
        Ok(landing) => landing,
        Err(refusal) => return error_response(LogsIngestError::ProfilesRequest(refusal.message)),
    };
    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, landing, push) {
            Ok(()) => export_profiles_response(accepted),
            Err(refusal) => otlp_refusal_response(refusal),
        };
    }
    match sink.admit_flush(&tenant, landing, push) {
        Ok(wait) => match wait.await {
            Ok(()) => export_profiles_response(accepted),
            Err(err) => error_response(err),
        },
        Err(refusal) => otlp_refusal_response(refusal),
    }
}

/// `OTLP-Profiles-Development-Version`: the OTLP profiles development version
/// the sender writes.
const PROFILES_VERSION_HEADER: &str = "otlp-profiles-development-version";

/// Reads [`PROFILES_VERSION_HEADER`]: `Ok(true)` when it is absent (the
/// request is read as version 1, with the stricter checks), `Ok(false)` for
/// version 1, else the refusal's message.
fn profiles_version(headers: &HeaderMap) -> Result<bool, String> {
    let mut values = headers.get_all(PROFILES_VERSION_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(true);
    };
    let more = values.count();
    if more > 0 {
        return Err(format!(
            "OTLP-Profiles-Development-Version must be sent once; it was sent {} times",
            more + 1
        ));
    }
    let raw = value.as_bytes();
    let blank = |b: &u8| *b == b' ' || *b == b'\t';
    let start = raw.iter().position(|b| !blank(b)).unwrap_or(raw.len());
    let end = raw.iter().rposition(|b| !blank(b)).map_or(start, |i| i + 1);
    let trimmed = &raw[start..end];
    let text = String::from_utf8_lossy(trimmed);
    let well_formed = trimmed.first().is_some_and(|b| (b'1'..=b'9').contains(b))
        && trimmed.iter().all(u8::is_ascii_digit);
    if !well_formed {
        return Err(format!(
            "malformed OTLP-Profiles-Development-Version \"{text}\": a positive integer without \
             leading zeros is required"
        ));
    }
    if trimmed != b"1" {
        return Err(format!(
            "unsupported OTLP-Profiles-Development-Version {text}: this server reads version 1"
        ));
    }
    Ok(false)
}

/// A profiles body over the cap: `413`, the reference's plain text.
fn profiles_too_large(what: &str, max_body_bytes: u64) -> Response {
    go_http_error_response(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("{what} of {}\n", humanize_bytes(max_body_bytes)),
    )
}

/// A byte count as the reference's byte humanizer writes it: SI units, one
/// decimal below 10 and none from 10 (`268435456` is `268 MB`, `1000` is
/// `1.0 kB`), and a count below 10 in bytes.
pub fn humanize_bytes(bytes: u64) -> String {
    const SIZES: [&str; 7] = ["B", "kB", "MB", "GB", "TB", "PB", "EB"];
    if bytes < 10 {
        return format!("{bytes} B");
    }
    let base = 1000f64;
    let exponent = ((bytes as f64).ln() / base.ln()).floor();
    let suffix = SIZES[(exponent as usize).min(SIZES.len() - 1)];
    let val = ((bytes as f64) / base.powf(exponent) * 10.0 + 0.5).floor() / 10.0;
    if val < 10.0 {
        format!("{val:.1} {suffix}")
    } else {
        format!("{val:.0} {suffix}")
    }
}

/// This crate's own generic-`State` mount point for [`ingest_traces`] —
/// mirrors [`logs`]/[`metrics`] exactly.
pub async fn traces<S>(State(sink): State<Arc<S>>, headers: HeaderMap, body: Body) -> Response
where
    S: TraceSink + 'static,
{
    ingest_traces(sink.as_ref(), headers, body).await
}

/// `POST /api/v1/write` (issue #28, docs/api.md §1.2): Prometheus
/// remote-write's `prompb.WriteRequest`. Structurally the same decompress/
/// decode/parse/admit/respond shape as [`ingest`]/[`ingest_metrics`], with
/// two deliberate differences (architect plan):
///
/// 1. **Decompression is unconditional block-snappy**, never dispatched on
///    `Content-Encoding` — the RW spec and Prometheus's own
///    `remote.DecodeWriteRequest` always `snappy.Decode` the body
///    regardless of (and typically alongside) an explicit `Content-
///    Encoding: snappy` header, so this handler never calls
///    [`content_encoding`] and never returns `UnsupportedEncoding`.
/// 2. **Responses are remote-write-shaped, not OTLP protobuf**: an empty
///    `204`/`202` on success (never [`export_metrics_response`]'s OTLP
///    partial-success message — remote-write has no partial-success
///    envelope, so a per-series drop only surfaces via the writer's
///    `rejected_total` metric and the server's refused-push log line
///    (issue #901), never in the response body) and a
///    plain-text `400`/`429`/`500` on error (never [`status_response`]'s
///    `google.rpc.Status` protobuf — a real Prometheus/collector sender
///    must not have to guess whether an error body is protobuf or text).
pub async fn ingest_remote_write(
    sink: &dyn MetricSink,
    headers: HeaderMap,
    body: Body,
) -> Response {
    // Issue #635 part 4: the tenant first; an invalid one stores nothing.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return go_http_error_response(StatusCode::BAD_REQUEST, format!("{err}\n")),
    };
    let now_ns = now_unix_nanos();

    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        Err(err) => return remote_write_error_response(&err),
    };

    let request = match decode_remote_write_request(&body) {
        Ok(request) => request,
        Err(err) => return remote_write_error_response(&err),
    };

    // Fallible, unlike the logs parse: the remote-write parser's expansion
    // budget (`remote_write::MAX_EXPANDED_BYTES`, a structural whole-request
    // bound, issue #62) surfaces here as the same plain-text 400 a decode
    // failure gets.
    let parsed = match remote_write::parse(&request, now_ns) {
        Ok(parsed) => parsed,
        Err(err) => return remote_write_error_response(&err),
    };
    // Issue #901: the answer is empty, so the log line is the only place
    // the reason appears.
    let refused = (parsed.rejected > 0).then(|| {
        refused_push(
            &headers,
            ("metrics", "samples"),
            parsed.rejected,
            remote_write_sample_count(&request),
            parsed.rejected_message.as_deref(),
        )
    });

    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, parsed, push) {
            Ok(()) => with_refused(rw_success_response(StatusCode::ACCEPTED), refused),
            Err(refusal) => remote_write_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, parsed, push) {
        Ok(wait) => match wait.await {
            Ok(()) => with_refused(rw_success_response(StatusCode::NO_CONTENT), refused),
            Err(err) => remote_write_error_response(&err),
        },
        Err(refusal) => remote_write_refusal_response(refusal),
    }
}

/// `POST /loki/api/v1/push` (issue #77, docs/api.md §8.2): the flag-gated
/// Loki log push receiver. A **decoder** feeding the *existing* log-storage
/// path — no new read path, no schema change — so it is the structural
/// analog of [`ingest_remote_write`] (empty `204`/`202` success, plain-text
/// errors, the shared 64 MiB [`read_capped_body`] cap), but with a
/// content-negotiated body and the OTLP-log admission unit ([`ParsedLogs`]):
///
/// - **Both encodings** (task-manager Q2 adjudication, oracle-pinned against
///   grafana/loki 3.4.2): `Content-Type` containing `application/json` →
///   the JSON path (honoring `Content-Encoding`, since a Loki JSON body may
///   be gzip); anything else or absent → the protobuf path, which — like
///   [`decode_remote_write_request`] and Loki's own server — **always
///   block-snappy-decompresses** (a Loki agent sends
///   `application/x-protobuf` with a snappy body and no `Content-Encoding`).
///   Uncompressed protobuf is therefore unsupported, exactly as upstream.
/// - **All-or-nothing** (Loki has no partial-success channel): a malformed
///   body / label string / timestamp is a whole-request `LokiDecode` 400,
///   never a per-entry drop — `parsed.rejected` is always 0 here.
/// - **Structured metadata accept-and-drop** (task-manager Q1): parsed only
///   as far as prost's byte-skip (the tag is undeclared), never stored —
///   `log_samples` has no per-entry column (docs/api.md §8.2, follow-up
///   filed).
///
/// Response codes are oracle-pinned where Loki has an equivalent (204
/// success both encodings, 400 plain-text malformed/oversize, 422 for a push
/// carrying no streams at all — issue #374,
/// `pkg/distributor/distributor.go:579-581 @ v3.7.4`) and PulsusDB-contract
/// where it does not (202 async, 429 backpressure) — see the issue #77 v2
/// response matrix.
pub async fn ingest_loki_push(
    sink: &dyn LogSink,
    headers: HeaderMap,
    body: Body,
    settings: LogIngestSettings,
) -> Response {
    // Issue #653: the tenant first; an invalid one stores nothing.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => {
            return loki_plain_text_response(StatusCode::BAD_REQUEST, format!("{err}\n"));
        }
    };
    let now_ns = now_unix_nanos();

    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        // Reuses the signal-neutral empty-`204` success shape (the `rw_*`
        // helpers) — Loki and remote-write share that exactly — but its own
        // LF-terminated error body; see [`loki_error_response`].
        Err(err) => return loki_error_response(&err),
    };

    let parsed = match decode_loki_push(&headers, &body, now_ns, settings) {
        Ok(parsed) => parsed,
        Err(err) => return loki_error_response(&err),
    };
    // Stream-local label-bound failures (issue #374): the streams that passed
    // are still admitted, and the `400` is answered after they are — see
    // [`group_stream_errors`].
    // Cloned, not taken (issue #494) — see [`ingest`] for why the writer
    // must still see them.
    let stream_errors = parsed.stream_errors.clone();
    // "Return early if none of the streams contained entries"
    // (`pkg/distributor/distributor.go:786-789 @ v3.7.4`): when every stream
    // in the request failed there is nothing to write, so the sink is not
    // touched at all.
    if !stream_errors.is_empty() && parsed.rows.is_empty() && parsed.streams.is_empty() {
        return loki_stream_errors_response(stream_errors);
    }
    // Issue #901.
    let refused =
        (!stream_errors.is_empty()).then(|| refused_streams(&headers, &stream_errors, &parsed));
    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, parsed, push) {
            Ok(()) if stream_errors.is_empty() => rw_success_response(StatusCode::ACCEPTED),
            Ok(()) => with_refused(loki_stream_errors_response(stream_errors), refused),
            Err(refusal) => loki_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, parsed, push) {
        Ok(wait) => match wait.await {
            Ok(()) if stream_errors.is_empty() => rw_success_response(StatusCode::NO_CONTENT),
            Ok(()) => with_refused(loki_stream_errors_response(stream_errors), refused),
            Err(err) => loki_error_response(&err),
        },
        Err(refusal) => loki_refusal_response(refusal),
    }
}

/// `/loki/api/v1/push`'s stream-local validation `400`: the grouped messages
/// with [`loki_error_response`]'s LF terminator.
///
/// Same reason, same writer. The reference binds ONE error writer for the
/// whole endpoint — `pushHandler(w, r, push.ParseLokiRequest, push.HTTPError,
/// …)` (`pkg/distributor/http.go:27-30 @ v3.7.4`) — and a label-bound breach
/// leaves `PushWithResolver` as an `httpgrpc` error that the same handler
/// hands to that writer (`http.go:161-171`), i.e. to `http.Error` ->
/// `fmt.Fprintln` (`pkg/loghttp/push/push.go:606-608 @ v3.7.4`). The
/// terminator is pinned by
/// `tests::loki_over_long_label_value_is_400_with_the_reference_message`.
///
/// The OTLP path deliberately does NOT go through here — its body is a
/// `google.rpc.Status` protobuf written by `push.OTLPError`, which has no
/// terminator (`pkg/distributor/http.go:32-33 @ v3.7.4`).
fn loki_stream_errors_response(errors: Vec<String>) -> Response {
    loki_plain_text_response(
        StatusCode::BAD_REQUEST,
        format!("{}\n", group_stream_errors(errors)),
    )
}

/// The `/loki/api/v1/push` error container: `text/plain; charset=utf-8`
/// **and** `X-Content-Type-Options: nosniff`.
///
/// Both headers come from the same place the LF does. `push.HTTPError` is
/// `http.Error(w, errorStr, code)` (`pkg/loghttp/push/push.go:606-608 @
/// v3.7.4`), and Go's `http.Error` sets *both* headers before
/// `fmt.Fprintln`. So the reference's two Loki writers — this one and the
/// query surface's `WriteError` (`pkg/util/server/error.go:46-52 @
/// v3.7.4`, issue #264) — **agree on the headers** and differ only in the
/// terminator.
///
/// Pinned by test, not by this comment: `tests::
/// every_loki_push_error_carries_content_type_and_nosniff` covers all
/// three responders that reach here, and the live wire leg is
/// `api_conformance`'s `PlainTextWriter::LokiPushHttpError` arm.
///
/// Deliberately NOT [`go_http_error_response`], which composes a
/// byte-identical container for `/api/v1/write` and for `/api/v2/spans`'s
/// pre-admission rejections. Two writers whose rules coincide are still
/// two rules: this one answers to Loki, that one to Prometheus and Tempo,
/// and a change to either reference must not propagate silently into the
/// other's endpoint. Refactoring the two onto one helper was explicitly
/// out of scope for issue #385, which existed to UNDO exactly that kind of
/// coupling.
fn loki_plain_text_response(status: StatusCode, message: String) -> Response {
    let mut response = plain_text_response(status, message);
    response
        .headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, NOSNIFF);
    response
}

/// `/loki/api/v1/push`'s whole-request error response: [`classify`]'s status
/// with an LF-terminated body in [`loki_plain_text_response`]'s container
/// (`text/plain; charset=utf-8` + `nosniff`).
///
/// The terminator is the reference's, not a stylistic choice. Its push
/// receiver binds one error writer for the whole endpoint —
/// `pushHandler(w, r, push.ParseLokiRequest, push.HTTPError, …)`
/// (`pkg/distributor/http.go:27-30 @ v3.7.4`) — and `HTTPError` is
/// `http.Error(w, errorStr, code)` (`pkg/loghttp/push/push.go:606-608 @
/// v3.7.4`), whose last act is `fmt.Fprintln(w, error)`: every error body
/// this endpoint writes therefore ends in `\n`. Measured on
/// `grafana/loki:3.7.4`, an inadmissible structured-metadata name returns
/// the 20 bytes `label name is empty\n`, and a malformed JSON body ends in
/// `\n` too.
///
/// Deliberately not shared with [`remote_write_error_response`] or
/// [`zipkin_decode_error_response`], which reach the same three properties
/// through [`go_http_error_response`] because THEIR references also build
/// on Go's `http.Error` — a coincidence of rules, not one rule (see
/// [`loki_plain_text_response`]). The OTLP receiver has no terminator at
/// all — its body is a `google.rpc.Status` protobuf, where the message is a
/// length-delimited field (see [`LogsIngestError::InvalidLabelName`]).
fn loki_error_response(err: &LogsIngestError) -> Response {
    let (status, _code) = classify(err);
    loki_plain_text_response(status, format!("{err}\n"))
}

/// `/loki/api/v1/push`'s sink-backpressure response — [`loki_error_response`]'s
/// terminator applies here too, since the reference writes its rate-limit
/// rejection through the very same `HTTPError`.
fn loki_backpressure_response() -> Response {
    loki_plain_text_response(
        StatusCode::TOO_MANY_REQUESTS,
        "sink is applying backpressure: buffers are full\n".to_string(),
    )
}

/// Renders accumulated stream-local validation failures the way the reference
/// renders them into the `400` body: `util.GroupedErrors.Error()`
/// (`pkg/util/errors.go:105-131 @ v3.7.4`) groups identical messages, joins
/// distinct groups with `"; "`, and prefixes `"N errors like: "` to each group
/// as soon as there is more than one group or more than one occurrence. A lone
/// failure — the only case a single-stream push can produce, and the one
/// clients actually see — is therefore the bare message.
///
/// Group order is first-seen here and Go map iteration order upstream, i.e.
/// deliberately randomized there; a multi-failure body is not byte-reproducible
/// upstream at all, so there is nothing to match beyond the format.
fn group_stream_errors(errors: Vec<String>) -> String {
    let mut order: Vec<String> = Vec::new();
    let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for message in errors {
        match counts.entry(message.clone()) {
            std::collections::hash_map::Entry::Occupied(mut slot) => *slot.get_mut() += 1,
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(1);
                order.push(message);
            }
        }
    }
    let unique = order.len();
    let mut out = String::new();
    for (i, message) in order.iter().enumerate() {
        if i > 0 {
            out.push_str("; ");
        }
        let n = counts[message];
        if unique > 1 || n > 1 {
            out.push_str(&format!("{n} errors like: "));
        }
        out.push_str(message);
    }
    out
}

/// Content-negotiates and decodes a Loki push body into [`ParsedLogs`]. See
/// [`ingest_loki_push`]'s doc comment for the negotiation rule; the two
/// paths funnel through `loki_push::parse_json`/`parse_protobuf`, both of
/// which route labels through the identical `LabelSet::from_normalized` +
/// `stream_fingerprint` seam `otlp_logs::parse` uses.
fn decode_loki_push(
    headers: &HeaderMap,
    body: &[u8],
    now_ns: i64,
    settings: LogIngestSettings,
) -> Result<otlp_logs::ParsedLogs, LogsIngestError> {
    if is_json_content_type(headers) {
        let encoding = content_encoding(headers)?;
        let decompressed = decompress::decompress(encoding, body)?;
        loki_push::parse_json(&decompressed, now_ns, settings.discovery())
    } else {
        let decompressed = decompress::decompress(Encoding::Snappy, body)?;
        let request = loki_push::decode_protobuf(&decompressed)?;
        loki_push::parse_protobuf(&request, now_ns, settings.discovery())
    }
}

/// `POST /api/v2/spans` (+ `/tempo/spans`) (issue #75, docs/api.md §8.2):
/// the flag-gated Zipkin v2 JSON trace receiver. A **decoder + model
/// adapter** feeding the *existing* trace-storage path — it decodes the
/// Zipkin span array, adapts each span into one self-contained OTLP
/// `ResourceSpans` (`zipkin::to_otlp`), and hands the batch to the same
/// `otlp_traces::parse_landing` the native `/v1/traces` receiver uses (so
/// the id/attr/expansion contracts and the whole read path are
/// byte-identical). Structurally the analog of [`ingest_loki_push`]
/// (empty-body success, plain-text errors, the shared 64 MiB
/// [`read_capped_body`] cap), with two Zipkin-specific choices:
///
/// - **Success is 202 Accepted both sync and async** (oracle-pinned to
///   OpenZipkin's `POST /api/v2/spans`, which answers 202 on accept), unlike
///   the OTLP 200-sync / Loki 204-sync conventions — each compat endpoint
///   matches ITS oracle.
/// - **v2 JSON only, all-or-nothing** (Zipkin has no partial-success
///   channel): the body is always decoded as a Zipkin v2 JSON span array
///   (`Content-Type` is not a fork discriminator — v2 JSON is the sole
///   supported encoding; v1/protobuf/thrift are out of scope), decompressed
///   per `Content-Encoding` for gzip; a malformed array or any span with a
///   bad id/timestamp is a whole-request `ZipkinDecode` 400 plain-text.
///   Any per-span rejection surfaced by `otlp_traces::parse_landing` (an
///   out-of-`Date`-range timestamp, issue #8) is likewise promoted to a
///   whole-request 400 in [`decode_zipkin`], so no partially-accepted batch
///   is ever admitted here.
pub async fn ingest_zipkin(sink: &dyn TraceSink, headers: HeaderMap, body: Body) -> Response {
    // Issue #738: the tenant first, refused as a decode failure is: `400`,
    // plain text.
    let tenant = match pulsus_model::tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(err) => return go_http_error_response(StatusCode::BAD_REQUEST, format!("{err}\n")),
    };
    // Pre-admission: the reference `http.Error`s the capped body read and
    // the decode alike, so both take `zipkin_decode_error_response`. Past
    // admission it switches writers — see `zipkin_sink_error_response`.
    let body = match read_capped_body(body, decompress::MAX_DECOMPRESSED_BYTES).await {
        Ok(body) => body,
        Err(err) => return zipkin_decode_error_response(&err),
    };

    let landing = match decode_zipkin(&headers, &body) {
        Ok(landing) => landing,
        Err(err) => return zipkin_decode_error_response(&err),
    };
    let push = push_headers(&headers);

    if is_async(&headers) {
        return match sink.admit(&tenant, landing, push) {
            Ok(()) => rw_success_response(StatusCode::ACCEPTED),
            Err(refusal) => zipkin_refusal_response(refusal),
        };
    }

    match sink.admit_flush(&tenant, landing, push) {
        Ok(wait) => match wait.await {
            // 202 (not 200) on sync success too — the Zipkin oracle answers
            // 202 Accepted regardless of the async header.
            Ok(()) => rw_success_response(StatusCode::ACCEPTED),
            Err(err) => zipkin_sink_error_response(&err),
        },
        Err(refusal) => zipkin_refusal_response(refusal),
    }
}

/// Decompresses (honoring `Content-Encoding` for gzip), decodes the Zipkin
/// v2 JSON span array, adapts it to OTLP, and runs the shared
/// `otlp_traces::parse_landing`. See [`ingest_zipkin`] for why `Content-Type` is
/// not consulted.
///
/// **All-or-nothing promotion (issue #8):** the landing decode keeps
/// per-span partial-success for the native `/v1/traces` path, but Zipkin has
/// no partial-success channel — a span the decode rejects (e.g. a timestamp
/// whose UTC day is outside the admitted day domain) must fail the WHOLE
/// request rather than be silently dropped. So any `landing.rejected > 0` is
/// promoted here to a whole-request
/// [`LogsIngestError::ZipkinDecode`] (400/code 3) before returning — no batch
/// is admitted, since [`ingest_zipkin`] only admits on `Ok`.
fn decode_zipkin(headers: &HeaderMap, body: &[u8]) -> Result<ParsedTraceLanding, LogsIngestError> {
    let encoding = content_encoding(headers)?;
    let decompressed = decompress::decompress(encoding, body)?;
    let spans = zipkin::decode(&decompressed)?;
    let request = zipkin::to_otlp(spans)?;
    let landing = otlp_traces::parse_landing(&request)?;
    if landing.rejected > 0 {
        return Err(LogsIngestError::ZipkinDecode(
            landing
                .rejected_message
                .unwrap_or_else(|| "a span was rejected during parsing".to_string()),
        ));
    }
    Ok(landing)
}

/// `true` when the request's `Content-Type` selects a JSON body — the Loki
/// JSON push path (issue #77) and the OTLP/JSON encoding on `/v1/logs`,
/// `/v1/metrics`, `/v1/traces` (issue #76) share this one predicate (contains
/// `application/json`, case-insensitively — a real client sends
/// `application/json` or `application/json; charset=utf-8`). Anything else, or
/// an absent header, selects the protobuf path (the agent default;
/// `application/x-protobuf` for OTLP, snappy-protobuf for Loki).
fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_ascii_lowercase().contains("application/json"))
}

/// Issue #901: the [`RefusedPush`] for a `signal` push that refused
/// `refused` of its `total` items, counted in `unit`, the first for
/// `reason`. Called only when something was refused.
fn refused_push(
    headers: &HeaderMap,
    (signal, unit): (&'static str, &'static str),
    refused: u64,
    total: u64,
    reason: Option<&str>,
) -> RefusedPush {
    let value = |name| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    RefusedPush {
        signal,
        unit,
        refused,
        total,
        reason: reason.unwrap_or_default().to_string(),
        user_agent: value(header::USER_AGENT),
        forwarded_for: value(header::HeaderName::from_static("x-forwarded-for")),
    }
}

/// Issue #901: the [`RefusedPush`] for a log push whose `stream_errors`
/// streams were refused. The push's streams are those plus the distinct
/// streams it stored.
fn refused_streams(
    headers: &HeaderMap,
    stream_errors: &[String],
    parsed: &otlp_logs::ParsedLogs,
) -> RefusedPush {
    let stored: std::collections::HashSet<_> =
        parsed.streams.iter().map(|s| s.fingerprint).collect();
    let refused = stream_errors.len() as u64;
    refused_push(
        headers,
        ("logs", "streams"),
        refused,
        refused + stored.len() as u64,
        stream_errors.first().map(String::as_str),
    )
}

/// `response` with `refused` in its extensions, for the server's
/// refused-push layer (issue #901). Never part of what the client receives.
fn with_refused(mut response: Response, refused: Option<RefusedPush>) -> Response {
    if let Some(refused) = refused {
        response.extensions_mut().insert(refused);
    }
    response
}

/// The log records an OTLP logs request carries.
fn otlp_log_record_count(request: &ExportLogsServiceRequest) -> u64 {
    request
        .resource_logs
        .iter()
        .flat_map(|r| &r.scope_logs)
        .map(|s| s.log_records.len() as u64)
        .sum()
}

/// The data points an OTLP metrics request carries, over every metric type.
fn otlp_data_point_count(request: &ExportMetricsServiceRequest) -> u64 {
    use opentelemetry_proto::tonic::metrics::v1::metric::Data;
    request
        .resource_metrics
        .iter()
        .flat_map(|r| &r.scope_metrics)
        .flat_map(|s| &s.metrics)
        .map(|metric| match &metric.data {
            Some(Data::Gauge(d)) => d.data_points.len(),
            Some(Data::Sum(d)) => d.data_points.len(),
            Some(Data::Histogram(d)) => d.data_points.len(),
            Some(Data::ExponentialHistogram(d)) => d.data_points.len(),
            Some(Data::Summary(d)) => d.data_points.len(),
            None => 0,
        } as u64)
        .sum()
}

/// The spans an OTLP traces request carries.
fn otlp_span_count(request: &ExportTraceServiceRequest) -> u64 {
    request
        .resource_spans
        .iter()
        .flat_map(|r| &r.scope_spans)
        .map(|s| s.spans.len() as u64)
        .sum()
}

/// The samples and native histograms a remote-write request carries — the
/// two things its `rejected` counts.
fn remote_write_sample_count(request: &remote_write::WriteRequest) -> u64 {
    request
        .timeseries
        .iter()
        .map(|ts| (ts.samples.len() + ts.histograms.len()) as u64)
        .sum()
}

/// Reads issue #494's two push-identity headers. Header reads only — every
/// decision about what they mean lives in the writer.
pub(super) fn push_headers(headers: &HeaderMap) -> PushHeaders {
    let value = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    PushHeaders::from_values(value(IDEMPOTENCY_KEY_HEADER), value(RETRY_ATTEMPT_HEADER))
}

/// `true` when `X-Pulsus-Async: 1` selects async-mode admission.
pub(super) fn is_async(headers: &HeaderMap) -> bool {
    headers
        .get(ASYNC_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim() == "1")
        .unwrap_or(false)
}

/// Reads `body` to completion, frame-by-frame, rejecting anything whose
/// running length would exceed `cap` before it is fully buffered (plan
/// amendment 3) rather than allocating an unbounded buffer first — mirrors
/// [`decompress::read_capped`]'s bounded-read pattern, one layer further
/// out. `cap` bounds the raw, pre-decompress *encoded* body length; it
/// reuses [`decompress::MAX_DECOMPRESSED_BYTES`]'s value for convenience,
/// but is a distinct guard with its own purpose — an OOM/DoS bound on how
/// much compressed-but-unparsed wire data this handler will buffer, not a
/// derived consequence of the decompressed cap. The two are independent:
/// a pathological payload whose *encoded* size exceeds `cap` is rejected
/// here (400/code=3) even if its *decompressed* size would have fit under
/// the inner per-encoding decompressed cap (in [`decode_request`]) — e.g.
/// an incompressible payload just over 64 MiB on the wire. A frame read
/// failure (e.g. the client disconnects mid-upload) is not attributable to
/// the payload's shape, so it maps to `BodyRead`, a failure that may pass,
/// not an oversize/malformed-payload class.
pub(super) async fn read_capped_body(
    mut body: Body,
    cap: usize,
) -> Result<Vec<u8>, LogsIngestError> {
    let mut out = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|source| LogsIngestError::BodyRead(source.to_string()))?;
        let Ok(data) = frame.into_data() else {
            // A trailers frame, not data — OTLP/HTTP requests carry none;
            // skip rather than treat as an error.
            continue;
        };
        if out.len() + data.len() > cap {
            return Err(LogsIngestError::OversizeBody { limit: cap });
        }
        out.extend_from_slice(&data);
    }
    Ok(out)
}

/// Reads `Content-Encoding` (defaulting to `identity` when absent or
/// empty), decompresses, and prost-decodes the request body.
fn decode_request(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ExportLogsServiceRequest, LogsIngestError> {
    let encoding = content_encoding(headers)?;
    let decompressed = decompress::decompress(encoding, body)?;
    if is_json_content_type(headers) {
        otlp_logs::decode_json(&decompressed)
    } else {
        otlp_logs::decode(&decompressed)
    }
}

/// Reads `Content-Encoding` (defaulting to `identity` when absent or
/// empty), decompresses, and prost-decodes the request body — the
/// metrics analog of [`decode_request`].
fn decode_metrics_request(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ExportMetricsServiceRequest, LogsIngestError> {
    let encoding = content_encoding(headers)?;
    let decompressed = decompress::decompress(encoding, body)?;
    if is_json_content_type(headers) {
        otlp_metrics::decode_json(&decompressed)
    } else {
        otlp_metrics::decode(&decompressed)
    }
}

/// Reads `Content-Encoding` (defaulting to `identity` when absent or
/// empty), decompresses, and prost-decodes the request body — the traces
/// analog of [`decode_request`].
fn decode_traces_request(
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ExportTraceServiceRequest, LogsIngestError> {
    let encoding = content_encoding(headers)?;
    let decompressed = decompress::decompress(encoding, body)?;
    if is_json_content_type(headers) {
        otlp_traces::decode_json(&decompressed)
    } else {
        otlp_traces::decode(&decompressed)
    }
}

/// Decompresses (always block-snappy — see [`ingest_remote_write`]'s doc
/// comment for why `Content-Encoding` is never consulted) and prost-decodes
/// the request body.
fn decode_remote_write_request(body: &[u8]) -> Result<remote_write::WriteRequest, LogsIngestError> {
    let decompressed = decompress::decompress(Encoding::Snappy, body)?;
    remote_write::decode(&decompressed)
}

fn content_encoding(headers: &HeaderMap) -> Result<Encoding, LogsIngestError> {
    let Some(value) = headers.get(header::CONTENT_ENCODING) else {
        return Ok(Encoding::Identity);
    };
    let value = value.to_str().map_err(|_| {
        LogsIngestError::UnsupportedEncoding("<non-UTF-8 Content-Encoding value>".to_string())
    })?;
    if value.trim().is_empty() {
        Ok(Encoding::Identity)
    } else {
        Encoding::from_header_value(value)
    }
}

/// Wall-clock now, nanoseconds since the Unix epoch — the handler-
/// injected `now_ns` argument to the otherwise-pure `otlp_logs::parse`
/// (architect plan: `parse` stays deterministic in its arguments; only the
/// handler touches the clock). `SystemTime::now()` predating the Unix
/// epoch is a broken-clock scenario, not one that happens on any deployed
/// system; it degrades to `0` rather than panicking.
fn now_unix_nanos() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_nanos()).unwrap_or(i64::MAX)
}

/// Maps a whole-request [`LogsIngestError`] to its `(HTTP status,
/// google.rpc.Status.code)` pair (architect plan amendment 2): malformed
/// protobuf / failed decompression / oversize body -> 400 / `code = 3`
/// (`INVALID_ARGUMENT`); anything else (not attributable to the request
/// payload) -> 500 / `code = 13` (`INTERNAL`).
fn classify(err: &LogsIngestError) -> (StatusCode, i32) {
    match err {
        LogsIngestError::UnsupportedEncoding(_)
        | LogsIngestError::Decompress { .. }
        | LogsIngestError::OversizeBody { .. }
        | LogsIngestError::OversizeMessage { .. }
        | LogsIngestError::LokiDecode(_)
        // 400 on BOTH transports, which is what the reference answers on its
        // OTLP receiver and a deliberate divergence from the `500` its
        // Loki-push receiver answers for the identical input (issue #259) —
        // the rationale, with the reference line numbers, is on the variant.
        | LogsIngestError::InvalidLabelName(_)
        // Same class, same rationale, on the OTLP metrics receiver
        // (issue #461) — see `LogsIngestError::InvalidMetricName`.
        | LogsIngestError::InvalidMetricName(_)
        | LogsIngestError::ZipkinDecode(_)
        | LogsIngestError::ProfilesRequest(_)
        | LogsIngestError::Decode(_)
        | LogsIngestError::DecodeJson(_) => (StatusCode::BAD_REQUEST, 3),
        // A push with no streams is `422`, not `400` (issue #374): the
        // reference classifies it away from the malformed-payload family
        // (`pkg/distributor/distributor.go:580-581 @ v3.7.4`, measured `422`
        // on both receivers of `grafana/loki@sha256:87f0a067…`). The
        // `google.rpc.Status.code` stays `3` — upstream's `OTLPError` writer
        // omits the field entirely on every error it writes
        // (`grpcstatus.New(0, errorStr)`, `pkg/loghttp/push/push.go:571-581 @
        // v3.7.4`), which is a pre-existing, request-wide difference from our
        // OTLP error bodies rather than anything specific to this status.
        LogsIngestError::MissingStreams => (StatusCode::UNPROCESSABLE_ENTITY, 3),
        LogsIngestError::BodyRead(_) | LogsIngestError::FlushFailed(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, 13)
        }
    }
}

/// [`classify`] for the four OTLP routes, HTTP and gRPC alike: a failure the
/// push did not cause may pass, and OTLP clients resend after `503`, not
/// `500` (issue #1107).
fn classify_otlp(err: &LogsIngestError) -> (StatusCode, i32) {
    match classify(err) {
        (StatusCode::INTERNAL_SERVER_ERROR, _) => (StatusCode::SERVICE_UNAVAILABLE, 14),
        refusal => refusal,
    }
}

fn error_response(err: LogsIngestError) -> Response {
    let (status, code) = classify_otlp(&err);
    status_response(status, code, err.to_string())
}

/// Sink backpressure -> 429 / `code = 8` (`RESOURCE_EXHAUSTED`, architect
/// plan amendment 2). Not routed through [`classify`]: `Backpressure`
/// originates from the sink seam, not from parsing the request, so it is
/// not a variant of `LogsIngestError`.
/// Issue #494: the three refusals the suppression index adds, answered in
/// the OTLP receivers' own error container. Two are the same `429` the
/// queue's backpressure gets — nothing was stored either way, and the
/// client's retry is answered normally; the third is a client error.
fn otlp_refusal_response(refusal: AdmitRefusal) -> Response {
    match refusal {
        AdmitRefusal::Backpressure | AdmitRefusal::DedupShed | AdmitRefusal::DedupWaitShed => {
            backpressure_response()
        }
        AdmitRefusal::KeyReused => {
            status_response(StatusCode::BAD_REQUEST, 3, KEY_REUSED_MESSAGE.to_string())
        }
        AdmitRefusal::PushTooLarge {
            rows,
            row_limit,
            bytes,
            byte_limit,
        } => status_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            8,
            push_too_large_message(rows, row_limit, bytes, byte_limit),
        ),
        AdmitRefusal::PushTooManyDays { days, day_limit } => status_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            8,
            push_too_many_days_message(days, day_limit),
        ),
    }
}

/// `/api/v2/spans`'s (and `/tempo/spans`') form of [`otlp_refusal_response`]
/// (issue #586). **Every `AdmitRefusal` is raised at the sink**, so on this
/// endpoint every arm takes the **post**-admission container —
/// [`plain_text_response`], with no `X-Content-Type-Options` and no
/// terminator — which is this endpoint's rule: it is split by stage, not by
/// status ([`zipkin_backpressure_response`]).
///
/// Separate from [`otlp_refusal_response`] because the two routes do not
/// answer alike: that one writes a `google.rpc.Status` protobuf, and sending
/// the Zipkin route's clients a protobuf body on a text endpoint is what this
/// mapper exists to prevent.
fn zipkin_refusal_response(refusal: AdmitRefusal) -> Response {
    match refusal {
        AdmitRefusal::Backpressure | AdmitRefusal::DedupShed | AdmitRefusal::DedupWaitShed => {
            zipkin_backpressure_response()
        }
        AdmitRefusal::KeyReused => {
            plain_text_response(StatusCode::BAD_REQUEST, KEY_REUSED_MESSAGE.to_string())
        }
        AdmitRefusal::PushTooLarge {
            rows,
            row_limit,
            bytes,
            byte_limit,
        } => plain_text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            push_too_large_message(rows, row_limit, bytes, byte_limit),
        ),
        AdmitRefusal::PushTooManyDays { days, day_limit } => plain_text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            push_too_many_days_message(days, day_limit),
        ),
    }
}

/// The remote-write receiver's form of [`otlp_refusal_response`] — one
/// plain-text error writer at every status, never a protobuf body.
fn remote_write_refusal_response(refusal: AdmitRefusal) -> Response {
    match refusal {
        AdmitRefusal::Backpressure | AdmitRefusal::DedupShed | AdmitRefusal::DedupWaitShed => {
            remote_write_backpressure_response()
        }
        AdmitRefusal::KeyReused => {
            go_http_error_response(StatusCode::BAD_REQUEST, format!("{KEY_REUSED_MESSAGE}\n"))
        }
        AdmitRefusal::PushTooLarge {
            rows,
            row_limit,
            bytes,
            byte_limit,
        } => go_http_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "{}\n",
                push_too_large_message(rows, row_limit, bytes, byte_limit)
            ),
        ),
        AdmitRefusal::PushTooManyDays { days, day_limit } => go_http_error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("{}\n", push_too_many_days_message(days, day_limit)),
        ),
    }
}

/// The Loki push receiver's form of [`otlp_refusal_response`].
fn loki_refusal_response(refusal: AdmitRefusal) -> Response {
    match refusal {
        AdmitRefusal::Backpressure | AdmitRefusal::DedupShed | AdmitRefusal::DedupWaitShed => {
            loki_backpressure_response()
        }
        AdmitRefusal::KeyReused => {
            loki_plain_text_response(StatusCode::BAD_REQUEST, format!("{KEY_REUSED_MESSAGE}\n"))
        }
        // Issue #603: the logs writer refuses a push whose charge exceeds
        // `PULSUS_BATCH_BYTES`, so this arm is reached on this endpoint —
        // `a_push_too_large_is_413_on_both_log_transports` drives it over a
        // real `LogWriter`. It answers the same way the metric transports do.
        AdmitRefusal::PushTooLarge {
            rows,
            row_limit,
            bytes,
            byte_limit,
        } => loki_plain_text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "{}\n",
                push_too_large_message(rows, row_limit, bytes, byte_limit)
            ),
        ),
        AdmitRefusal::PushTooManyDays { days, day_limit } => loki_plain_text_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("{}\n", push_too_many_days_message(days, day_limit)),
        ),
    }
}

fn backpressure_response() -> Response {
    status_response(
        StatusCode::TOO_MANY_REQUESTS,
        8,
        "sink is applying backpressure: buffers are full".to_string(),
    )
}

fn status_response(status: StatusCode, code: i32, message: String) -> Response {
    let body = Status { code, message }.encode_to_vec();
    protobuf_response(status, body)
}

/// Success/accepted response body: an `ExportLogsServiceResponse` carrying
/// `partial_success` iff any records were rejected (architect plan: 200
/// with OTLP partial-success message when applicable). Used for both the
/// sync `200` and the async `202` paths — `parse` already ran (and knows
/// `rejected`) before either admission call, so both report it.
fn export_response(
    status: StatusCode,
    rejected: u64,
    rejected_message: Option<String>,
) -> Response {
    let partial_success = (rejected > 0).then(|| ExportLogsPartialSuccess {
        // `rejected` cannot realistically exceed `i64::MAX` (bounded by
        // one request's record count); saturate rather than panic on a
        // pathological/malicious count instead of an infallible cast.
        rejected_log_records: i64::try_from(rejected).unwrap_or(i64::MAX),
        error_message: rejected_message.unwrap_or_default(),
    });
    let body = ExportLogsServiceResponse { partial_success }.encode_to_vec();
    protobuf_response(status, body)
}

/// Success/accepted response body for `/v1/metrics` — the metrics analog
/// of [`export_response`], carrying `partial_success.rejected_data_points`
/// (the OTLP metrics partial-success field name) instead of
/// `rejected_log_records`.
fn export_metrics_response(
    status: StatusCode,
    rejected: u64,
    rejected_message: Option<String>,
) -> Response {
    let partial_success = (rejected > 0).then(|| ExportMetricsPartialSuccess {
        rejected_data_points: i64::try_from(rejected).unwrap_or(i64::MAX),
        error_message: rejected_message.unwrap_or_default(),
    });
    let body = ExportMetricsServiceResponse { partial_success }.encode_to_vec();
    protobuf_response(status, body)
}

/// Success/accepted response body for `/v1/traces` — the traces analog of
/// [`export_response`], carrying `partial_success.rejected_spans` (the
/// OTLP traces partial-success field name).
fn export_traces_response(
    status: StatusCode,
    rejected: u64,
    rejected_message: Option<String>,
) -> Response {
    let partial_success = (rejected > 0).then(|| ExportTracePartialSuccess {
        rejected_spans: i64::try_from(rejected).unwrap_or(i64::MAX),
        error_message: rejected_message.unwrap_or_default(),
    });
    let body = ExportTraceServiceResponse { partial_success }.encode_to_vec();
    protobuf_response(status, body)
}

/// Success/accepted response body for `/v1development/profiles`: the empty
/// `ExportProfilesServiceResponse`. A push is refused whole or stored whole,
/// so `partial_success` is never set.
fn export_profiles_response(status: StatusCode) -> Response {
    let body = ExportProfilesServiceResponse {
        partial_success: None,
    }
    .encode_to_vec();
    protobuf_response(status, body)
}

fn protobuf_response(status: StatusCode, body: Vec<u8>) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, PROTOBUF_CONTENT_TYPE);
    response
}

const PLAIN_TEXT_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("text/plain; charset=utf-8");

/// `X-Content-Type-Options: nosniff` — set by Go's `http.Error`, and so by
/// every reference writer built on it. Two helpers insert it, one per
/// reference: [`loki_plain_text_response`] (Loki's `push.HTTPError`) and
/// [`go_http_error_response`] (Prometheus remote write, and Tempo's Zipkin
/// receiver before admission). They are deliberately not merged — see
/// [`go_http_error_response`].
const NOSNIFF: HeaderValue = HeaderValue::from_static("nosniff");

/// `/api/v1/write`'s empty-body success/accepted response (architect plan:
/// remote-write has no partial-success envelope, so `rejected` never
/// appears here — only via the writer's `rejected_total` metric/log).
fn rw_success_response(status: StatusCode) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

/// The container Go's `http.Error` produces, and therefore the container
/// BOTH writer-side references produce for every **pre-admission**
/// rejection: [`plain_text_response`]'s `text/plain; charset=utf-8`, plus
/// `X-Content-Type-Options: nosniff` and a single LF terminator.
///
/// **Prometheus remote write** binds ONE writer to the whole endpoint at
/// every status. The handler Prometheus mounts is
/// `remoteapi.NewWriteHandler` (`storage/remote/write_handler.go:81 @
/// v3.13.0`) from `github.com/prometheus/client_golang/exp`, pinned at
/// `3537b20ac86b` (`go.mod:67`), and every error it writes — decode, media
/// type, size, and 5xx alike — leaves through the single call
/// `http.Error(w, storeErr.Error(), writeResponse.statusCode)`
/// (`exp/api/remote/remote_api.go:611`, reached from `:467,474,479,486,491,
/// 499,571,583,590` and from the 5xx branch at `:605-610`). Measured on
/// `prom/prometheus:v3.13.0` across five error classes (non-snappy body,
/// valid snappy carrying garbage protobuf, out-of-bounds timestamp,
/// out-of-order sample, wrong media type): all five `text/plain;
/// charset=utf-8` + `nosniff` + exactly one LF.
///
/// **Tempo's OTel Zipkin receiver** writes the same container for every
/// PRE-admission rejection: `http.Error(w, err.Error(),
/// http.StatusBadRequest)` (`receiver/zipkinreceiver/trace_receiver.go:236
/// @ tempo v3.0.2 0c4b926d`), plus the `Content-Encoding` rejection one
/// layer below it, which `confighttp`'s decompressor refuses before the
/// receiver ever runs (`config/confighttp/compression.go:280`, written
/// through `defaultErrorHandler` -> `http.Error` at `:285-288`). Measured
/// on the CI-pinned `grafana/tempo` v3.0.2 image across eleven decode
/// probes: the same three properties every time.
///
/// So the two references AGREE here, and issue #385's premise — that they
/// could not agree, so one writer could not serve both — was false for
/// this stage. The boundary that is real is **stage, not endpoint**: they
/// diverge only after admission, where Prometheus keeps this container and
/// Tempo's Zipkin receiver switches to a bare `w.Write`. See
/// [`zipkin_sink_error_response`].
///
/// Deliberately NOT shared with [`loki_plain_text_response`], which
/// composes a byte-identical container for `/loki/api/v1/push` (issue
/// #374). Two writers whose rules coincide today are still two rules:
/// they answer to different references, and coupling them through one
/// helper is what made this endpoint pair a divergence in the first place.
fn go_http_error_response(status: StatusCode, message: String) -> Response {
    let mut response = plain_text_response(status, message);
    response
        .headers_mut()
        .insert(header::X_CONTENT_TYPE_OPTIONS, NOSNIFF);
    response
}

/// `/api/v1/write`'s ONLY error writer, at every status — matching the
/// reference's single `http.Error` exit ([`go_http_error_response`]).
/// Never [`status_response`]'s `google.rpc.Status` protobuf (architect
/// plan edge case 3): a remote-write sender must not have to guess whether
/// an error body is protobuf or text.
///
/// The body's terminator is the reference's, not a style choice: the last
/// act of Go's `http.Error` is `fmt.Fprintln(w, error)`.
///
/// Pinned by `tests::remote_write_error_container_is_go_http_error`, and
/// live by `api_conformance`'s `PlainTextWriter::PromRemoteWriteHttpError`
/// arm.
fn remote_write_error_response(err: &LogsIngestError) -> Response {
    let (status, _code) = classify(err);
    go_http_error_response(status, format!("{err}\n"))
}

/// `/api/v1/write`'s sink-backpressure response. Same container as every
/// other error this endpoint writes, because the reference has exactly
/// one; `Retry-After` is deliberately NOT set, because the reference
/// handler never sets it (`TooManyRequests` and `Retry-After` occur in
/// `remote_api.go` only on the CLIENT side, `:384-385` — source-derived,
/// since an absence cannot be captured).
///
/// The rule below is CANONICAL here and copied verbatim into docs/api.md
/// §1.2; `crates/pulsus-write/tests/backpressure_divergence_recorded.rs`
/// compares the two byte for byte. Edit it here, then copy it there — and
/// do not use trailing-space Markdown hard breaks, which editors and
/// `rustfmt` trim.
///
/// <!-- copied-rule:rw-backpressure:start -->
/// Sink backpressure answers **`429`** with a plain-text body. The reference has no
/// `429` on this endpoint at all — Prometheus's remote-write receiver does not rate-limit,
/// and every error it writes goes through one `http.Error` call
/// (`exp/api/remote/remote_api.go:611` @ client_golang/exp `3537b20ac86b`, the module
/// `prometheus` v3.13.0 pins at `go.mod:67`). A **default-configured** Prometheus sender
/// treats `429` as non-recoverable and **drops** the batch, where it would retry a `5xx`
/// indefinitely (`storage/remote/client.go:321-324` @ v3.13.0; `retry_on_http_429` is
/// absent from `DefaultQueueConfig` and so defaults to false). That data loss is
/// deliberate and is what backpressure asks for: shedding load is the designed response
/// to a rate-limit signal, and answering `5xx` instead would tell the sender we are broken
/// and make it retry into a queue we are already failing to drain. Senders that prefer to
/// retry set `retry_on_http_429: true`, which flips exactly this branch. `Retry-After` is
/// never sent, matching the reference, which never sets it either.
/// <!-- copied-rule:rw-backpressure:end -->
///
/// Ledgered as a divergence? No — the owner ruled that this one is
/// recorded as prose in docs/api.md §1.2 rather than in a new metrics
/// differential ledger, of which there is none (ruling v2, issue #385).
/// Whether `429` or `5xx` is the right answer under load is with the
/// owner; this documents current behaviour.
fn remote_write_backpressure_response() -> Response {
    go_http_error_response(
        StatusCode::TOO_MANY_REQUESTS,
        "sink is applying backpressure: buffers are full\n".to_string(),
    )
}

/// `/api/v2/spans`'s PRE-admission error writer — the capped body read and
/// the decode, i.e. everything the reference answers through its
/// `http.Error` exit (`trace_receiver.go:236 @ tempo v3.0.2`, and
/// `confighttp/compression.go:280,285-288` for the `Content-Encoding`
/// refusal one layer below it).
///
/// Separate from [`remote_write_error_response`] even though the two
/// compose the identical container: different references, and the next
/// divergence must not propagate silently into the endpoint nobody was
/// thinking about. The post-admission half of THIS endpoint already
/// differs — [`zipkin_sink_error_response`].
///
/// Pinned by `tests::zipkin_decode_error_container_is_go_http_error`, and
/// live by `api_conformance`'s `PlainTextWriter::ZipkinDecodeHttpError`
/// arm.
fn zipkin_decode_error_response(err: &LogsIngestError) -> Response {
    let (status, _code) = classify(err);
    go_http_error_response(status, format!("{err}\n"))
}

/// `/api/v2/spans`'s POST-admission sink-failure writer. Deliberately NOT
/// [`go_http_error_response`]: past admission the reference leaves this
/// branch to a bare `w.WriteHeader` + `w.Write` with no header set and no
/// terminator (`receiver/zipkinreceiver/trace_receiver.go:255-262 @ tempo
/// v3.0.2`, the constants at `:38-39`), so Go sniffs the content type,
/// `nosniff` is ABSENT and the body does NOT end in `\n`. Measured on the
/// CI-pinned image with `ingestion.rate_limit_bytes: 1000`, 3/3 identical
/// reps: `500`, `text/plain; charset=utf-8`, no `nosniff`, body
/// `"Internal Server Error"`, last byte `0x22`.
///
/// The reference's literal 23-byte body is NOT copied. It is valid JSON,
/// which would break `api_conformance`'s "a plain-text error body never
/// parses as JSON" invariant, and error prose is not matched by standing
/// rule. The CONTAINER is the reference's; the message is ours.
///
/// The reference reaches a `400 "Bad Request"` here only for a permanent
/// consumer error, and Tempo produces none — `consumererror.NewPermanent`
/// appears nowhere in Tempo outside `vendor/`. Three consumer-error
/// classes were attempted against the container and none reached it (rate
/// limit `500` 3/3; `max_bytes_per_trace` and `max_traces_per_user` both
/// async `202`), so this endpoint has two observable error shapes, not
/// three.
///
/// Pinned by
/// `tests::zipkin_sink_error_container_omits_nosniff_and_terminator`.
/// It has NO live coverage: `api_conformance` drives a real spawn against
/// a real ClickHouse and cannot make the sink fail, so every one of its
/// Zipkin cells (`ZIPKIN_CASES`' two, on each of `/api/v2/spans` and
/// `/tempo/spans`) lands on [`zipkin_decode_error_response`] instead.
fn zipkin_sink_error_response(err: &LogsIngestError) -> Response {
    let (status, _code) = classify(err);
    plain_text_response(status, err.to_string())
}

/// `/api/v2/spans`'s sink-backpressure response: `429` in
/// [`zipkin_sink_error_response`]'s container, not `http.Error`'s —
/// backpressure is refused at the sink, i.e. post-admission, so it takes
/// the post-admission shape.
///
/// The `429` itself is a deliberate divergence: the reference has no `429`
/// on this endpoint at all and answers its ingestion rate-limit rejection
/// `500`. Ledgered as `zipkin-backpressure-429-not-500` in
/// docs/benchmarks/traces-differential-ledger.md, whose entry is canonical
/// for the docs/api.md §8.2 statement.
fn zipkin_backpressure_response() -> Response {
    plain_text_response(
        StatusCode::TOO_MANY_REQUESTS,
        "sink is applying backpressure: buffers are full".to_string(),
    )
}

fn plain_text_response(status: StatusCode, message: String) -> Response {
    let mut response = Response::new(Body::from(message));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, PLAIN_TEXT_CONTENT_TYPE);
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::Router;
    use axum::routing::post;
    use std::sync::Mutex;
    use tower::ServiceExt;

    use crate::ingest::FlushWait;
    use crate::protocols::otlp_logs::ParsedLogs;
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

    /// A [`LogSink`] test double whose `admit`/`admit_flush` outcome is
    /// fixed at construction and whose admitted batches are recorded for
    /// inspection.
    struct MockSink {
        outcome: Outcome,
        admitted: Mutex<Vec<ParsedLogs>>,
        /// Issue #494: the push-identity headers each admission carried, so
        /// a test can assert what the handler read off the request.
        pushes: Mutex<Vec<PushHeaders>>,
    }

    #[derive(Clone)]
    enum Outcome {
        Admit,
        Backpressure,
        FlushFails,
        /// Issue #494: the sink refused because the request's
        /// `Idempotency-Key` had already carried different content.
        KeyReused,
        /// Issue #603: the push does not fit one block, so it is refused
        /// whole rather than split.
        PushTooLarge,
    }

    impl Outcome {
        fn refusal(&self) -> Option<AdmitRefusal> {
            match self {
                Outcome::Admit | Outcome::FlushFails => None,
                Outcome::Backpressure => Some(AdmitRefusal::Backpressure),
                Outcome::KeyReused => Some(AdmitRefusal::KeyReused),
                Outcome::PushTooLarge => Some(PUSH_TOO_LARGE),
            }
        }
    }

    /// The refusal both metric transports are driven with below: test 3's
    /// five-row, 178-byte push at a five-row ceiling.
    const PUSH_TOO_LARGE: AdmitRefusal = AdmitRefusal::PushTooLarge {
        rows: 5,
        row_limit: 5,
        bytes: 178,
        byte_limit: 16_777_216,
    };

    impl MockSink {
        fn new(outcome: Outcome) -> Arc<MockSink> {
            Arc::new(MockSink {
                outcome,
                admitted: Mutex::new(Vec::new()),
                pushes: Mutex::new(Vec::new()),
            })
        }
    }

    impl LogSink for MockSink {
        fn admit(
            &self,
            _tenant: &pulsus_model::Tenant,
            batch: ParsedLogs,
            push: PushHeaders,
        ) -> Result<(), AdmitRefusal> {
            self.admitted.lock().unwrap().push(batch);
            self.pushes.lock().unwrap().push(push);
            match self.outcome.refusal() {
                None => Ok(()),
                Some(refusal) => Err(refusal),
            }
        }

        fn admit_flush(
            &self,
            _tenant: &pulsus_model::Tenant,
            batch: ParsedLogs,
            push: PushHeaders,
        ) -> Result<FlushWait, AdmitRefusal> {
            self.admitted.lock().unwrap().push(batch);
            self.pushes.lock().unwrap().push(push);
            match self.outcome {
                Outcome::Admit => Ok(FlushWait::new(async { Ok(()) })),
                Outcome::FlushFails => Ok(FlushWait::new(async {
                    Err(LogsIngestError::FlushFailed("writer shut down".to_string()))
                })),
                Outcome::Backpressure => Err(AdmitRefusal::Backpressure),
                Outcome::KeyReused => Err(AdmitRefusal::KeyReused),
                Outcome::PushTooLarge => Err(PUSH_TOO_LARGE),
            }
        }
    }

    fn router(sink: Arc<MockSink>) -> Router {
        Router::new()
            .route("/v1/logs", post(logs::<MockSink>))
            .with_state(sink)
    }

    fn valid_request_body() -> Vec<u8> {
        let record = LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000,
            body: Some(AnyValue {
                value: Some(Value::StringValue("hello".to_string())),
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

    async fn post_body(router: Router, body: Vec<u8>, headers: &[(&str, &str)]) -> Response {
        let mut builder = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/logs");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let request = builder.body(Body::from(body)).unwrap();
        router.oneshot(request).await.unwrap()
    }

    #[tokio::test]
    async fn sync_mode_admits_via_admit_flush_and_returns_200() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    /// Request `Content-Type` handling (code review follow-up, issue #15):
    /// this handler decodes every request body as protobuf unconditionally
    /// — it keys decompression off `Content-Encoding` only ([`content_encoding`]),
    /// never inspects the request's `Content-Type` at all. An explicit
    /// `content-type: application/x-protobuf` header (what a real OTLP/HTTP
    /// exporter — including the collector's `otlphttp` re-export after
    /// translating an operator's OTLP/JSON push — actually sends) must
    /// therefore admit identically to no header being present at all, which
    /// this pins byte-for-byte. The JSON-in/protobuf-out half of "protobuf
    /// accepted, JSON via collector translation" is exercised end-to-end by
    /// `pulsus-e2e`'s `logs_roundtrip` scenario, which pushes OTLP/JSON into
    /// a real collector and asserts the protobuf re-export this handler
    /// receives round-trips correctly.
    #[tokio::test]
    async fn an_explicit_protobuf_content_type_header_admits_identically_to_no_header() {
        let body = valid_request_body();

        let sink_with_header = MockSink::new(Outcome::Admit);
        let with_header = post_body(
            router(sink_with_header.clone()),
            body.clone(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;

        let sink_without_header = MockSink::new(Outcome::Admit);
        let without_header = post_body(router(sink_without_header.clone()), body, &[]).await;

        assert_eq!(with_header.status(), StatusCode::OK);
        assert_eq!(with_header.status(), without_header.status());
        assert_eq!(sink_with_header.admitted.lock().unwrap().len(), 1);
        assert_eq!(sink_without_header.admitted.lock().unwrap().len(), 1);
    }

    /// OTLP/JSON (proto3-JSON) encoding of [`valid_request_body`]'s exact
    /// logical payload — used by the content-negotiation tests (issue #76).
    fn valid_json_request_body() -> Vec<u8> {
        let record = LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000,
            body: Some(AnyValue {
                value: Some(Value::StringValue("hello".to_string())),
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

    /// Issue #76 dispatch (a): a valid OTLP/JSON body under `Content-Type:
    /// application/json` selects the JSON decode fork and admits exactly once.
    #[tokio::test]
    async fn json_content_type_admits_a_valid_otlp_json_body() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink.clone()),
            valid_json_request_body(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    /// Issue #76 dispatch (b): a protobuf body under `Content-Type:
    /// application/json` is routed to the JSON decoder (content negotiation is
    /// real, not ignored) and rejected 400/code 3 — the conformance flip.
    #[tokio::test]
    async fn json_content_type_rejects_a_protobuf_body_with_400_code_3() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink.clone()),
            valid_request_body(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert_eq!(sink.admitted.lock().unwrap().len(), 0);
    }

    /// Issue #76 dispatch (c): a JSON body with NO / non-JSON Content-Type is
    /// decoded as protobuf (protobuf stays the default) and therefore 400s —
    /// proving the fork keys strictly on `application/json`.
    #[tokio::test]
    async fn absent_content_type_decodes_json_body_as_protobuf_and_400s() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), valid_json_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert_eq!(sink.admitted.lock().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn async_mode_admits_via_admit_and_returns_202() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink.clone()),
            valid_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn async_header_value_zero_stays_sync() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink),
            valid_request_body(),
            &[("x-pulsus-async", "0")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn malformed_body_returns_400_with_status_code_3() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink), b"not a protobuf message".to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn unsupported_content_encoding_returns_400_with_status_code_3() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink),
            valid_request_body(),
            &[("content-encoding", "br")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn sink_backpressure_returns_429_with_status_code_8() {
        let sink = MockSink::new(Outcome::Backpressure);
        let res = post_body(router(sink), valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
    }

    #[tokio::test]
    async fn async_mode_sink_backpressure_also_returns_429_with_status_code_8() {
        let sink = MockSink::new(Outcome::Backpressure);
        let res = post_body(
            router(sink),
            valid_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
    }

    /// Issue #494, criterion 11: a reused `Idempotency-Key` carrying
    /// different content is a CLIENT error on the OTLP logs receiver — its
    /// own container, `400` with `google.rpc.Status.code = 3`, not the
    /// `429` the two byte-bound refusals share.
    #[tokio::test]
    async fn a_reused_idempotency_key_returns_400_with_status_code_3() {
        let sink = MockSink::new(Outcome::KeyReused);
        let res = post_body(router(sink), valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(
            status.message.contains("Idempotency-Key"),
            "the message names the header: {:?}",
            status.message
        );
    }

    /// The same refusal in async mode: the header is read before the mode
    /// is, so `X-Pulsus-Async: 1` does not turn a client error into a `202`.
    #[tokio::test]
    async fn async_mode_reused_idempotency_key_also_returns_400() {
        let sink = MockSink::new(Outcome::KeyReused);
        let res = post_body(
            router(sink),
            valid_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(decode_status_body(res).await.code, 3);
    }

    /// And the two headers reach the sink verbatim — the handler reads
    /// them and decides nothing.
    #[tokio::test]
    async fn the_push_identity_headers_reach_the_sink() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(
            router(sink.clone()),
            valid_request_body(),
            &[("idempotency-key", " k-7 "), ("retry-attempt", "2")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        let pushes = sink.pushes.lock().unwrap();
        assert_eq!(pushes.len(), 1);
        assert_eq!(
            pushes[0].idempotency_key.as_deref(),
            Some("k-7"),
            "the key is trimmed and passed through"
        );
        assert!(pushes[0].declared_retry);
    }

    /// Absent, neither header invents a value.
    #[tokio::test]
    async fn no_push_identity_headers_means_no_key_and_no_declared_retry() {
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        let pushes = sink.pushes.lock().unwrap();
        assert_eq!(pushes[0].idempotency_key, None);
        assert!(!pushes[0].declared_retry);
    }

    /// Issue #1107: the body stops arriving part way.
    #[tokio::test]
    async fn an_unreadable_body_returns_503_with_status_code_14() {
        let sink = MockSink::new(Outcome::Admit);
        let frames = futures::stream::iter([
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"\n")),
            Err(std::io::Error::other("connection reset")),
        ]);
        let request = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/logs")
            .body(Body::from_stream(frames))
            .unwrap();
        let res = router(sink.clone()).oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(res.headers().get("retry-after").is_none());
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 14);
        assert!(sink.pushes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn flush_failure_returns_503_with_status_code_14_and_no_retry_after() {
        let sink = MockSink::new(Outcome::FlushFails);
        let res = post_body(router(sink), valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(res.headers().get("retry-after").is_none());
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 14);
        assert_eq!(status.message, "flush did not complete: writer shut down");
    }

    /// Builds a valid, `identity`-encoded `ExportLogsServiceRequest` whose
    /// encoded size is `target_len` bytes, padded via a single log record's
    /// string body — used to exercise sizes axum's 2 MiB `DefaultBodyLimit`
    /// would reject if the handler still extracted `Bytes` (plan amendment
    /// 3, code review finding).
    fn request_body_of_len(target_len: usize) -> Vec<u8> {
        let mut record = LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000,
            body: Some(AnyValue {
                value: Some(Value::StringValue(String::new())),
            }),
            ..Default::default()
        };
        let req = |record: LogRecord| ExportLogsServiceRequest {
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
        let base_len = req(record.clone()).encode_to_vec().len();
        let padding = target_len.saturating_sub(base_len);
        record.body = Some(AnyValue {
            value: Some(Value::StringValue("a".repeat(padding))),
        });
        let body = req(record).encode_to_vec();
        assert!(body.len() >= target_len, "padding undershot target_len");
        body
    }

    #[tokio::test]
    async fn body_above_axum_default_limit_but_within_the_cap_is_accepted() {
        // axum 0.8's `DefaultBodyLimit` default is 2 MiB; this body sits
        // comfortably above that and well under the 64 MiB decompressed
        // cap. A `Bytes`-extracting handler would reject this with a plain
        // `413` before ever running (the code-review finding this test
        // guards against); `Body` extraction must accept it.
        let target_len = 3 * 1024 * 1024;
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), request_body_of_len(target_len), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    /// Issue #374 at the wire, OTLP logs transport: the same bound, reached
    /// from a resource attribute, is a whole-request `400` / `code = 3` —
    /// **not** a per-record partial success — and the sink is never admitted
    /// to. Upstream reaches the identical validator from `/otlp/v1/logs`
    /// (`pkg/distributor/http.go:32 @ v3.7.4`), so this is the OTLP twin of
    /// `loki_over_long_label_value_is_400_with_the_reference_message`.
    #[tokio::test]
    async fn logs_over_long_resource_attribute_value_returns_400_with_status_code_3() {
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::resource::v1::Resource;

        let value = "b".repeat(2049);
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "k8s.pod.name".to_string(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue(value.clone())),
                        }),
                        key_strindex: 0,
                    }],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        body: Some(AnyValue {
                            value: Some(Value::StringValue("hello".to_string())),
                        }),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        // The rendered set carries the synthesized `service_name` (issue
        // #379), because the reference validates its `streamLabels` map after
        // writing the slot into it. Measured on stock
        // `grafana/loki@sha256:87f0a067…` at `/otlp/v1/logs`: `400 stream
        // '{k8s_pod_name="b…", service_name="unknown_service"}' has label
        // value too long: 'b…'`.
        assert_eq!(
            status.message,
            format!(
                "stream '{{k8s_pod_name=\"{value}\", service_name=\"unknown_service\"}}' \
                 has label value too long: '{value}'"
            )
        );
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    /// Issue #259, OTLP half: an inadmissible resource-attribute key is a
    /// `400` / `code = 3` here, which is what `grafana/loki:3.7.4` answers
    /// for the same body on `/otlp/v1/logs` (measured: `400`, body
    /// `\x12&symbolizer lookup: label name is empty`). The message string
    /// asserted below is byte-identical to those measured bytes; `code = 3`
    /// is ours — the reference leaves the field unset (`push.go:571-582 @
    /// v3.7.4`), a receiver-wide PulsusDB contract predating this issue.
    /// Nothing reaches the sink.
    #[tokio::test]
    async fn otlp_inadmissible_attribute_key_returns_400_with_status_code_3() {
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                    attributes: vec![opentelemetry_proto::tonic::common::v1::KeyValue {
                        key: String::new(),
                        value: Some(AnyValue {
                            value: Some(Value::StringValue("v".to_string())),
                        }),
                        key_strindex: 0,
                    }],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        body: Some(AnyValue {
                            value: Some(Value::StringValue("hello".to_string())),
                        }),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), request.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert_eq!(status.message, "symbolizer lookup: label name is empty");
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    /// Issue #259 re-review: the same at a log RECORD's attributes, whose
    /// values issue #109's placement discards — so before this check the
    /// identical body was a `200` here and a `400` on `grafana/loki:3.7.4`
    /// (measured at the wire, body
    /// `\x12&symbolizer lookup: label name is empty`). Nothing reaches the
    /// sink: it is the whole-request class, exactly as for a resource key.
    #[tokio::test]
    async fn otlp_inadmissible_record_attribute_key_returns_400_with_status_code_3() {
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        body: Some(AnyValue {
                            value: Some(Value::StringValue("hello".to_string())),
                        }),
                        attributes: vec![opentelemetry_proto::tonic::common::v1::KeyValue {
                            key: String::new(),
                            value: Some(AnyValue {
                                value: Some(Value::StringValue("v".to_string())),
                            }),
                            key_strindex: 0,
                        }],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), request.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert_eq!(status.message, "symbolizer lookup: label name is empty");
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn body_over_the_64_mib_cap_returns_400_with_status_code_3() {
        // Raw length alone exceeds `MAX_DECOMPRESSED_BYTES`; `read_capped_body`
        // must reject it before `decode_request` (and thus `otlp_logs::decode`)
        // ever runs, proving the OversizeBody -> 400/code=3 OTLP contract now
        // covers the HTTP path (not axum's `413`).
        let body = vec![0u8; decompress::MAX_DECOMPRESSED_BYTES + 1024];
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink), body, &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn success_response_reports_partial_success_when_records_were_rejected() {
        let record_bad = LogRecord {
            time_unix_nano: u64::MAX,
            body: Some(AnyValue {
                value: Some(Value::StringValue("bad".to_string())),
            }),
            ..Default::default()
        };
        let record_good = LogRecord {
            time_unix_nano: 1_700_000_000_000_000_000,
            body: Some(AnyValue {
                value: Some(Value::StringValue("good".to_string())),
            }),
            ..Default::default()
        };
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: None,
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![record_bad, record_good],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let response = ExportLogsServiceResponse::decode(bytes.as_ref()).unwrap();
        let partial = response.partial_success.expect("partial success is set");
        assert_eq!(partial.rejected_log_records, 1);
        assert!(!partial.error_message.is_empty());
    }

    async fn decode_status_body(res: Response) -> Status {
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "application/x-protobuf"
        );
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        Status::decode(bytes.as_ref()).unwrap()
    }

    // -- `/v1/metrics` (issue #27) ---------------------------------------
    // Mirrors the `/v1/logs` test suite above exactly — same shared
    // helpers (`read_capped_body`, `content_encoding`, `classify`,
    // `error_response`, `backpressure_response`, `protobuf_response`),
    // only the sink/request/response types differ.

    use crate::ingest::metrics::ParsedMetrics;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    };

    struct MockMetricSink {
        outcome: Outcome,
        admitted: Mutex<Vec<ParsedMetrics>>,
        /// Issue #494, as on [`MockSink`].
        pushes: Mutex<Vec<PushHeaders>>,
    }

    impl MockMetricSink {
        fn new(outcome: Outcome) -> Arc<MockMetricSink> {
            Arc::new(MockMetricSink {
                outcome,
                admitted: Mutex::new(Vec::new()),
                pushes: Mutex::new(Vec::new()),
            })
        }
    }

    impl MetricSink for MockMetricSink {
        fn admit(
            &self,
            _tenant: &pulsus_model::Tenant,
            batch: ParsedMetrics,
            push: PushHeaders,
        ) -> Result<(), AdmitRefusal> {
            self.admitted.lock().unwrap().push(batch);
            self.pushes.lock().unwrap().push(push);
            match self.outcome.refusal() {
                None => Ok(()),
                Some(refusal) => Err(refusal),
            }
        }

        fn admit_flush(
            &self,
            _tenant: &pulsus_model::Tenant,
            batch: ParsedMetrics,
            push: PushHeaders,
        ) -> Result<FlushWait, AdmitRefusal> {
            self.admitted.lock().unwrap().push(batch);
            self.pushes.lock().unwrap().push(push);
            match self.outcome {
                Outcome::Admit => Ok(FlushWait::new(async { Ok(()) })),
                Outcome::FlushFails => Ok(FlushWait::new(async {
                    Err(LogsIngestError::FlushFailed("writer shut down".to_string()))
                })),
                Outcome::Backpressure => Err(AdmitRefusal::Backpressure),
                Outcome::KeyReused => Err(AdmitRefusal::KeyReused),
                Outcome::PushTooLarge => Err(PUSH_TOO_LARGE),
            }
        }
    }

    fn metrics_router(sink: Arc<MockMetricSink>) -> Router {
        Router::new()
            .route("/v1/metrics", post(metrics::<MockMetricSink>))
            .with_state(sink)
    }

    /// [`post_body`]'s `/v1/metrics` counterpart — that helper hardcodes
    /// `/v1/logs`, so this suite posts to its own path rather than
    /// generalizing a shared helper only two call sites would use
    /// differently.
    async fn post_metrics_body(
        router: Router,
        body: Vec<u8>,
        headers: &[(&str, &str)],
    ) -> Response {
        let mut builder = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/metrics");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let request = builder.body(Body::from(body)).unwrap();
        router.oneshot(request).await.unwrap()
    }

    fn valid_metrics_request_body() -> Vec<u8> {
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "up".to_string(),
                        description: String::new(),
                        unit: String::new(),
                        metadata: vec![],
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![
                                opentelemetry_proto::tonic::metrics::v1::NumberDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    exemplars: vec![],
                                    flags: 0,
                                    value: Some(number_data_point::Value::AsDouble(1.0)),
                                },
                            ],
                        })),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        req.encode_to_vec()
    }

    #[tokio::test]
    async fn metrics_sync_mode_admits_via_admit_flush_and_returns_200() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(
            metrics_router(sink.clone()),
            valid_metrics_request_body(),
            &[],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn metrics_async_mode_admits_via_admit_and_returns_202() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(
            metrics_router(sink.clone()),
            valid_metrics_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn metrics_malformed_body_returns_400_with_status_code_3() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(
            metrics_router(sink),
            b"not a protobuf message".to_vec(),
            &[],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn metrics_sink_backpressure_returns_429_with_status_code_8() {
        let sink = MockMetricSink::new(Outcome::Backpressure);
        let res = post_metrics_body(metrics_router(sink), valid_metrics_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
    }

    /// Issue #494, criterion 11 on the OTLP metrics receiver.
    #[tokio::test]
    async fn metrics_reused_idempotency_key_returns_400_with_status_code_3() {
        let sink = MockMetricSink::new(Outcome::KeyReused);
        let res = post_metrics_body(metrics_router(sink), valid_metrics_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(status.message.contains("Idempotency-Key"));
    }

    #[tokio::test]
    async fn metrics_flush_failure_returns_503_with_status_code_14_and_no_retry_after() {
        let sink = MockMetricSink::new(Outcome::FlushFails);
        let res = post_metrics_body(metrics_router(sink), valid_metrics_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(res.headers().get("retry-after").is_none());
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 14);
        assert_eq!(status.message, "flush did not complete: writer shut down");
    }

    /// Issue #62, at the route level: a body well inside the 64 MiB cap
    /// whose base × data-point fan-out exceeds
    /// `otlp_metrics::MAX_EXPANDED_BYTES` is a whole-request 400/code 3 (the
    /// structural-oversize class), and the sink is never admitted to.
    #[tokio::test]
    async fn metrics_expansion_budget_overflow_returns_400_with_status_code_3() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
        use opentelemetry_proto::tonic::metrics::v1::NumberDataPoint;
        use opentelemetry_proto::tonic::resource::v1::Resource;

        // One ~1 MiB `service.name` becomes the `job` label that every data
        // point's LabelSet clones (issue #461), so the per-sample charge
        // (~1 MiB) trips the 256 MiB budget within a few hundred of the
        // many data points. Derived from the constant so a budget retune
        // cannot silently weaken this.
        let big_value = "v".repeat(1024 * 1024);
        let resource = Resource {
            attributes: vec![KeyValue {
                key: "service.name".to_string(),
                value: Some(AnyValue {
                    value: Some(Value::StringValue(big_value)),
                }),
                key_strindex: 0,
            }],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let dp_count = otlp_metrics::MAX_EXPANDED_BYTES / (1024 * 1024) + 2;
        let data_points: Vec<NumberDataPoint> = (0..dp_count)
            .map(|i| NumberDataPoint {
                attributes: vec![],
                start_time_unix_nano: 0,
                time_unix_nano: 1_700_000_000_000_000_000,
                exemplars: vec![],
                flags: 0,
                value: Some(number_data_point::Value::AsDouble(i as f64)),
            })
            .collect();
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(resource),
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "cpu".to_string(),
                        description: String::new(),
                        unit: String::new(),
                        metadata: vec![],
                        data: Some(metric::Data::Gauge(Gauge { data_points })),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(metrics_router(sink.clone()), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(
            sink.admitted.lock().unwrap().is_empty(),
            "an over-budget request must never reach the sink (no partial write)"
        );
    }

    #[tokio::test]
    async fn metrics_success_response_reports_partial_success_when_points_were_rejected() {
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "up".to_string(),
                        description: String::new(),
                        unit: String::new(),
                        metadata: vec![],
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![
                                // Zero timestamp: rejected (partial success).
                                opentelemetry_proto::tonic::metrics::v1::NumberDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 0,
                                    exemplars: vec![],
                                    flags: 0,
                                    value: Some(number_data_point::Value::AsDouble(1.0)),
                                },
                                opentelemetry_proto::tonic::metrics::v1::NumberDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: 1_700_000_000_000_000_000,
                                    exemplars: vec![],
                                    flags: 0,
                                    value: Some(number_data_point::Value::AsDouble(2.0)),
                                },
                            ],
                        })),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(metrics_router(sink), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let response = ExportMetricsServiceResponse::decode(bytes.as_ref()).unwrap();
        let partial = response.partial_success.expect("partial success is set");
        assert_eq!(partial.rejected_data_points, 1);
        assert!(!partial.error_message.is_empty());
    }

    /// Issues #126/#137: a data point whose day falls outside the supported
    /// storage range (day 49_710 = 2106-02-07, one day past the last UTC day
    /// fully inside the 32-bit DateTime domain the metric delete-TTL
    /// evaluates in) is rejected as partial success, exactly like the
    /// zero-timestamp case above — and the admitted batch reaching the sink
    /// carries no sample for it.
    #[tokio::test]
    async fn metrics_far_future_data_point_is_rejected_and_never_reaches_the_admitted_batch() {
        // The first nanosecond of day 49_710 (2106-02-07 00:00:00 UTC).
        let far_future_ns: u64 = 4_294_944_000_000_000_000;
        let req = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "up".to_string(),
                        description: String::new(),
                        unit: String::new(),
                        metadata: vec![],
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![
                                opentelemetry_proto::tonic::metrics::v1::NumberDataPoint {
                                    attributes: vec![],
                                    start_time_unix_nano: 0,
                                    time_unix_nano: far_future_ns,
                                    exemplars: vec![],
                                    flags: 0,
                                    value: Some(number_data_point::Value::AsDouble(1.0)),
                                },
                            ],
                        })),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = post_metrics_body(metrics_router(sink.clone()), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let response = ExportMetricsServiceResponse::decode(bytes.as_ref()).unwrap();
        let partial = response.partial_success.expect("partial success is set");
        assert_eq!(partial.rejected_data_points, 1);

        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert!(
            admitted[0].samples.is_empty(),
            "the far-future sample must never reach the admitted batch"
        );
    }

    // -- OTLP/JSON decode surfacing (issue #103, docs/decisions/0004 P6) -----
    // The vendored serde flatten oneofs used to SWALLOW a malformed inner field
    // to `None`, so a bad OTLP/JSON metric returned 202 with the metric silently
    // dropped instead of the 400 it deserves. These end-to-end tests prove the
    // decode error now reaches the handler (400/code 3), that spec-valid sparse
    // points and canonical string-encoded `asInt` still ingest (202), and that
    // decode never regresses to a silent drop.

    const JSON_CT: (&str, &str) = ("content-type", "application/json");

    #[tokio::test]
    async fn metrics_json_malformed_exphist_value_returns_400_with_status_code_3() {
        // A bad `count` deep inside the exphist data subtree used to collapse
        // `Metric.data` to `None` (Ok -> 202, metric dropped). It must now be a
        // named 400 (mirrors `metrics_malformed_body_returns_400_with_status_code_3`).
        let sink = MockMetricSink::new(Outcome::Admit);
        let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"m","exponentialHistogram":{"dataPoints":[{"count":"nope"}]}}]}]}]}"#
            .to_vec();
        let res = post_metrics_body(metrics_router(sink.clone()), body, &[JSON_CT]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        // Nothing admitted — the malformed body never reached the sink.
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn metrics_json_multiple_data_oneof_members_returns_400() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"m","gauge":{"dataPoints":[]},"sum":{"dataPoints":[]}}]}]}]}"#
            .to_vec();
        let res = post_metrics_body(metrics_router(sink), body, &[JSON_CT]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn metrics_json_sparse_exphist_point_is_accepted() {
        // proto3-JSON omits default-valued fields; P6's `serde(default)` lets a
        // sparse-but-valid exphist point decode (was a spurious 400 once decode
        // errors became visible). Async mode => 202.
        let sink = MockMetricSink::new(Outcome::Admit);
        let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"eh","exponentialHistogram":{"aggregationTemporality":2,
             "dataPoints":[{"timeUnixNano":"1700000000000000000","count":"0"}]}}]}]}]}"#
            .to_vec();
        let res = post_metrics_body(
            metrics_router(sink.clone()),
            body,
            &[JSON_CT, ("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn metrics_json_string_encoded_int_counter_ingests() {
        // Canonical OTLP/JSON string-encodes `asInt`; because decode is
        // whole-request atomic, a number-only decoder would 400 the whole batch.
        // The batch must be accepted (202) and the counter admitted as a sample.
        let sink = MockMetricSink::new(Outcome::Admit);
        let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[
            {"name":"requests_total","sum":{"aggregationTemporality":2,"isMonotonic":true,
             "dataPoints":[{"timeUnixNano":"1700000000000000000","asInt":"42"}]}}]}]}]}"#
            .to_vec();
        let res = post_metrics_body(
            metrics_router(sink.clone()),
            body,
            &[JSON_CT, ("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        // The string-encoded counter is queryable: it decoded to a sample with
        // the value 42, not silently dropped.
        let batch = &admitted[0];
        assert_eq!(batch.rejected, 0, "no data point should be rejected");
        assert_eq!(batch.samples.len(), 1, "the asInt counter must ingest");
        assert_eq!(batch.samples[0].value, 42.0);
    }

    #[tokio::test]
    async fn metrics_json_malformed_value_oneofs_return_400() {
        // `Metric.data` (above) is the master swallow site; these are the
        // three sibling `serde(flatten)` oneofs on the metrics decode surface
        // — `NumberDataPoint.value`, `Exemplar.value`, `AnyValue.value` — each
        // of which already errors on a malformed inner value at the serde
        // layer (`otlp_json_vendor_patch.rs`). This proves the same holds at
        // the HTTP endpoint: 400/code 3, nothing admitted.
        let cases: &[(&str, &[u8])] = &[
            // NumberDataPoint.value: asDouble given a JSON object.
            (
                "ndp_asdouble_object",
                br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":{"bad":1}}]}}]}]}]}"#,
            ),
            // NumberDataPoint.value: asInt given a non-integer string (distinct
            // from the valid string form asserted at :1525).
            (
                "ndp_asint_nonnumeric",
                br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asInt":"abc"}]}}]}]}]}"#,
            ),
            // NumberDataPoint.value: asInt given a JSON object.
            (
                "ndp_asint_object",
                br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asInt":{}}]}}]}]}]}"#,
            ),
            // Exemplar.value: asDouble given a JSON object.
            (
                "exemplar_asdouble_object",
                br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":1.0,"exemplars":[{"asDouble":{"bad":1}}]}]}}]}]}]}"#,
            ),
            // AnyValue.value: a resource attribute's doubleValue given a JSON
            // object. Deserialized by the whole-request decode, so the
            // vendored visitor's error propagates to the same 400.
            (
                "anyvalue_doublevalue_object",
                br#"{"resourceMetrics":[{"resource":{"attributes":[{"key":"k","value":{"doubleValue":{"bad":1}}}]},"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":1.0}]}}]}]}]}"#,
            ),
        ];
        for (label, body) in cases {
            let sink = MockMetricSink::new(Outcome::Admit);
            let res =
                post_metrics_body(metrics_router(sink.clone()), body.to_vec(), &[JSON_CT]).await;
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{label}");
            let status = decode_status_body(res).await;
            assert_eq!(status.code, 3, "{label}");
            assert!(
                sink.admitted.lock().unwrap().is_empty(),
                "{label}: nothing admitted"
            );
        }
    }

    // -- `/v1/traces` (issue #54) ------------------------------------------
    // Mirrors the `/v1/logs`/`/v1/metrics` suites above exactly — same
    // shared helpers, only the sink/request/response types differ.

    use crate::ingest::traces::TraceSink;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

    struct MockTraceSink {
        outcome: Outcome,
        admitted: Mutex<Vec<ParsedTraceLanding>>,
        /// Issue #586: the push-identity headers each admission carried, so
        /// a test can assert what the handler read off the request. The
        /// shape [`MockSink`] already has.
        pushes: Mutex<Vec<PushHeaders>>,
    }

    impl MockTraceSink {
        fn new(outcome: Outcome) -> Arc<MockTraceSink> {
            Arc::new(MockTraceSink {
                outcome,
                admitted: Mutex::new(Vec::new()),
                pushes: Mutex::new(Vec::new()),
            })
        }
    }

    impl TraceSink for MockTraceSink {
        fn admit(
            &self,
            _tenant: &pulsus_model::Tenant,
            landing: ParsedTraceLanding,
            push: PushHeaders,
        ) -> Result<(), AdmitRefusal> {
            self.admitted.lock().unwrap().push(landing);
            self.pushes.lock().unwrap().push(push);
            // Issue #586: the trace sink now has a suppression index and
            // the two per-push ceilings, so it returns the refusal rather
            // than answering `Ok(())` to a refusal outcome.
            match self.outcome.refusal() {
                Some(refusal) => Err(refusal),
                None => Ok(()),
            }
        }

        fn admit_flush(
            &self,
            _tenant: &pulsus_model::Tenant,
            landing: ParsedTraceLanding,
            push: PushHeaders,
        ) -> Result<FlushWait, AdmitRefusal> {
            self.admitted.lock().unwrap().push(landing);
            self.pushes.lock().unwrap().push(push);
            if let Some(refusal) = self.outcome.refusal() {
                return Err(refusal);
            }
            match self.outcome {
                Outcome::FlushFails => Ok(FlushWait::new(async {
                    Err(LogsIngestError::FlushFailed("writer shut down".to_string()))
                })),
                _ => Ok(FlushWait::new(async { Ok(()) })),
            }
        }
    }

    fn traces_router(sink: Arc<MockTraceSink>) -> Router {
        Router::new()
            .route("/v1/traces", post(traces::<MockTraceSink>))
            .with_state(sink)
    }

    /// [`post_body`]'s `/v1/traces` counterpart (same rationale as
    /// [`post_metrics_body`]'s).
    async fn post_traces_body(router: Router, body: Vec<u8>, headers: &[(&str, &str)]) -> Response {
        let mut builder = axum::http::Request::builder()
            .method("POST")
            .uri("/v1/traces");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let request = builder.body(Body::from(body)).unwrap();
        router.oneshot(request).await.unwrap()
    }

    fn trace_span(trace_id: Vec<u8>, span_id: Vec<u8>) -> Span {
        Span {
            trace_id,
            span_id,
            name: "op-a".to_string(),
            start_time_unix_nano: 1_700_000_000_000_000_000,
            end_time_unix_nano: 1_700_000_001_000_000_000,
            ..Default::default()
        }
    }

    fn traces_request(spans: Vec<Span>) -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: None,
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans,
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    fn valid_traces_request_body() -> Vec<u8> {
        traces_request(vec![trace_span(vec![1; 16], vec![2; 8])]).encode_to_vec()
    }

    #[tokio::test]
    async fn traces_sync_mode_admits_via_admit_flush_and_returns_200() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(
            traces_router(sink.clone()),
            valid_traces_request_body(),
            &[],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn traces_async_header_value_zero_stays_sync() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(
            traces_router(sink.clone()),
            valid_traces_request_body(),
            &[("x-pulsus-async", "0")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn traces_async_mode_admits_via_admit_and_returns_202() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(
            traces_router(sink.clone()),
            valid_traces_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn traces_malformed_body_returns_400_with_status_code_3() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res =
            post_traces_body(traces_router(sink), b"not a protobuf message".to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    #[tokio::test]
    async fn traces_unsupported_content_encoding_returns_400_with_status_code_3() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(
            traces_router(sink),
            valid_traces_request_body(),
            &[("content-encoding", "br")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    /// Issue #54 code-review [high] fix, at the route level: a body well
    /// inside the 64 MiB cap whose resource × span fan-out exceeds
    /// `otlp_traces::MAX_EXPANDED_BYTES` is a whole-request 400/code 3
    /// (the structural-oversize class), and the sink is never admitted to.
    #[tokio::test]
    async fn traces_expansion_budget_overflow_returns_400_with_status_code_3() {
        use opentelemetry_proto::tonic::common::v1::any_value::Value;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
        use opentelemetry_proto::tonic::resource::v1::Resource;

        let big_value = "v".repeat(1024 * 1024); // 1 MiB resource attr value
        let resource = Resource {
            attributes: vec![KeyValue {
                key: "big.attr".to_string(),
                value: Some(AnyValue {
                    value: Some(Value::StringValue(big_value)),
                }),
                key_strindex: 0,
            }],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        };
        let span_count = crate::protocols::otlp_traces::MAX_EXPANDED_BYTES / (1024 * 1024) + 2;
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(resource),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: (0..span_count)
                        .map(|_| trace_span(vec![1; 16], vec![2; 8]))
                        .collect(),
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };

        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(traces_router(sink.clone()), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(
            sink.admitted.lock().unwrap().is_empty(),
            "an over-budget request must never reach the sink (no partial write)"
        );
    }

    #[tokio::test]
    async fn traces_body_over_the_64_mib_cap_returns_400_with_status_code_3() {
        let body = vec![0u8; decompress::MAX_DECOMPRESSED_BYTES + 1024];
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(traces_router(sink), body, &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
    }

    /// AC-15 (finding #54 scalar backstop): a *structurally valid* single-span
    /// request — one resource_span / scope_span / span / attribute, under every
    /// element cap — whose lone `AnyValue.bytes_value` scalar ALONE exceeds
    /// `MAX_DECOMPRESSED_BYTES`. `read_capped_body` must reject the raw encoded
    /// body on the `OversizeBody` path (400 / `code = 3`) BEFORE
    /// `decode_traces_request`/`parse_landing` ever runs, so the oversized scalar never
    /// materializes into the vendored struct and no row is admitted. This is
    /// the pre-decode backstop for scalar `bytes`/`string` fields (which carry
    /// no per-field cap of their own — they are bounded by the shared body cap).
    #[tokio::test]
    async fn traces_giant_scalar_bytes_value_is_rejected_pre_decode_by_the_body_cap() {
        use opentelemetry_proto::tonic::common::v1::KeyValue;

        let mut span = trace_span(vec![1; 16], vec![2; 8]);
        span.attributes = vec![KeyValue {
            key: "blob".to_string(),
            value: Some(AnyValue {
                value: Some(Value::BytesValue(vec![
                    0u8;
                    decompress::MAX_DECOMPRESSED_BYTES
                        + 1
                ])),
            }),
            key_strindex: 0,
        }];
        let body = traces_request(vec![span]).encode_to_vec();
        assert!(
            body.len() > decompress::MAX_DECOMPRESSED_BYTES,
            "the single scalar must push the raw body past the 64 MiB cap"
        );

        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(traces_router(sink.clone()), body, &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(
            sink.admitted.lock().unwrap().is_empty(),
            "rejected pre-decode: the oversized scalar never reached the sink"
        );
    }

    #[tokio::test]
    async fn traces_sink_backpressure_returns_429_with_status_code_8() {
        let sink = MockTraceSink::new(Outcome::Backpressure);
        let res = post_traces_body(traces_router(sink), valid_traces_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
    }

    #[tokio::test]
    async fn traces_async_mode_sink_backpressure_also_returns_429_with_status_code_8() {
        let sink = MockTraceSink::new(Outcome::Backpressure);
        let res = post_traces_body(
            traces_router(sink),
            valid_traces_request_body(),
            &[("x-pulsus-async", "1")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
    }

    #[tokio::test]
    async fn traces_flush_failure_returns_503_with_status_code_14_and_no_retry_after() {
        let sink = MockTraceSink::new(Outcome::FlushFails);
        let res = post_traces_body(traces_router(sink), valid_traces_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(res.headers().get("retry-after").is_none());
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 14);
        assert_eq!(status.message, "flush did not complete: writer shut down");
    }

    #[tokio::test]
    async fn traces_success_response_reports_partial_success_when_spans_were_rejected() {
        // One bad span (15-byte trace_id) alongside one valid span.
        let req = traces_request(vec![
            trace_span(vec![1; 15], vec![2; 8]),
            trace_span(vec![1; 16], vec![2; 8]),
        ]);
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = post_traces_body(traces_router(sink), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let response = ExportTraceServiceResponse::decode(bytes.as_ref()).unwrap();
        let partial = response.partial_success.expect("partial success is set");
        assert_eq!(partial.rejected_spans, 1);
        assert!(!partial.error_message.is_empty());
    }

    // -- `/api/v2/spans` Zipkin all-or-nothing (issue #8) -----------------

    /// Issue #8 (deferred Zipkin reject): a Zipkin span whose `timestamp`
    /// (microseconds) resolves to a UTC day outside the ClickHouse `Date`
    /// range (`70_000` days ⇒ `start_of_day_utc` returns `None`) is a per-span
    /// rejection inside `otlp_traces::parse_landing`. Because Zipkin is
    /// all-or-nothing, `decode_zipkin` must promote that `landing.rejected > 0` to a
    /// whole-request [`LogsIngestError::ZipkinDecode`] (400/code 3) — NOT a
    /// silent partial drop. The `Err` structurally precludes admission
    /// ([`ingest_zipkin`] admits only on `Ok`).
    #[test]
    fn zipkin_out_of_date_range_timestamp_rejects_the_whole_request() {
        // 70_000 days in microseconds — well past 2149-06-06 (day 65535).
        let far_future_micros: i64 = 70_000 * 86_400_000_000;
        let body = format!(
            r#"[{{"traceId":"0000000000000001","id":"0000000000000002","timestamp":{far_future_micros}}}]"#
        );
        let err = decode_zipkin(&HeaderMap::new(), body.as_bytes())
            .expect_err("out-of-Date-range span must reject the whole request");
        assert!(
            matches!(err, LogsIngestError::ZipkinDecode(_)),
            "expected a whole-request ZipkinDecode, got {err:?}"
        );
    }

    /// Issue #131 (mirrors the day-70_000 test above): a Zipkin span whose
    /// `timestamp` resolves to day 49_710 (2106-02-07) — inside the `Date`
    /// range but past `Date::LAST_DATETIME_SAFE_DAY`, so its trace-TTL
    /// input would exceed the 32-bit DateTime domain — is a per-span
    /// rejection inside `otlp_traces::parse_landing`, which `decode_zipkin`
    /// promotes to a whole-request 400 (`LogsIngestError::ZipkinDecode`).
    /// Before the DateTime-safe gate this request was admitted (202).
    #[test]
    fn zipkin_datetime_unsafe_day_timestamp_rejects_the_whole_request() {
        // The first microsecond of day 49_710 (2106-02-07 00:00:00 UTC).
        let first_unsafe_micros: i64 = 49_710 * 86_400_000_000;
        let body = format!(
            r#"[{{"traceId":"0000000000000001","id":"0000000000000002","timestamp":{first_unsafe_micros}}}]"#
        );
        let err = decode_zipkin(&HeaderMap::new(), body.as_bytes())
            .expect_err("DateTime-unsafe-day span must reject the whole request");
        assert!(
            matches!(err, LogsIngestError::ZipkinDecode(_)),
            "expected a whole-request ZipkinDecode, got {err:?}"
        );
    }

    /// Positive (no false reject): an in-range Zipkin span decodes, adapts,
    /// and parses with `rejected == 0` — the #8 promotion does not fire on
    /// legitimate traffic.
    #[test]
    fn zipkin_in_range_timestamp_parses_without_rejection() {
        let body = br#"[{"traceId":"0000000000000001","id":"0000000000000002","timestamp":1700000000000000}]"#;
        let landing = decode_zipkin(&HeaderMap::new(), body).expect("in-range span parses");
        assert_eq!(landing.rejected, 0);
        assert_eq!(landing.spans.len(), 1);
    }

    // -- `/api/v1/write` (issue #28) --------------------------------------
    // No generic-`State` router mount point exists for `ingest_remote_write`
    // (see this module's doc comment) — these tests call the
    // `&dyn MetricSink` core directly with hand-built `HeaderMap`/`Body`
    // values rather than routing through an `axum::Router`, since no path-
    // dispatch logic lives at this layer (that is `pulsus-server`'s
    // `subsystems.rs`, covered by its own route-presence test). Reuses
    // [`MockMetricSink`] — the same sink trait, no new mock needed.

    use crate::protocols::remote_write::{Label, Sample, TimeSeries, WriteRequest};

    fn snappy_compress(data: &[u8]) -> Vec<u8> {
        snap::raw::Encoder::new().compress_vec(data).unwrap()
    }

    /// Encodes+compresses a minimal, well-formed `WriteRequest` — the
    /// `/api/v1/write` analog of [`valid_metrics_request_body`].
    fn valid_remote_write_body() -> Vec<u8> {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: "__name__".to_string(),
                    value: "up".to_string(),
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
        snappy_compress(&req.encode_to_vec())
    }

    async fn call_remote_write(
        sink: &MockMetricSink,
        body: Vec<u8>,
        headers: &[(&str, &str)],
    ) -> Response {
        let mut header_map = HeaderMap::new();
        for (name, value) in headers {
            header_map.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        ingest_remote_write(sink, header_map, Body::from(body)).await
    }

    async fn plain_text_body(res: Response) -> String {
        assert_eq!(
            res.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/plain; charset=utf-8"
        );
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn remote_write_sync_mode_admits_via_admit_flush_and_returns_204_with_empty_body() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(bytes.is_empty(), "204 success must carry no body");
    }

    #[tokio::test]
    async fn remote_write_async_mode_admits_via_admit_and_returns_202() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res =
            call_remote_write(&sink, valid_remote_write_body(), &[("x-pulsus-async", "1")]).await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    /// Architect plan: decompression is unconditional block-snappy,
    /// `Content-Encoding` is never consulted — a bogus/absent header must
    /// admit identically to no header at all.
    #[tokio::test]
    async fn remote_write_content_encoding_header_is_ignored_snappy_is_unconditional() {
        let sink_with_bogus_header = MockMetricSink::new(Outcome::Admit);
        let with_header = call_remote_write(
            &sink_with_bogus_header,
            valid_remote_write_body(),
            &[("content-encoding", "identity")],
        )
        .await;
        assert_eq!(with_header.status(), StatusCode::NO_CONTENT);

        let sink_without_header = MockMetricSink::new(Outcome::Admit);
        let without_header =
            call_remote_write(&sink_without_header, valid_remote_write_body(), &[]).await;
        assert_eq!(without_header.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn remote_write_malformed_snappy_returns_400_plain_text() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, b"\xFF\xFF\xFF not snappy".to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = plain_text_body(res).await;
        assert!(!body.is_empty());
    }

    #[tokio::test]
    async fn remote_write_malformed_protobuf_after_valid_snappy_returns_400_plain_text() {
        let sink = MockMetricSink::new(Outcome::Admit);
        let body = snappy_compress(b"not a valid WriteRequest protobuf \xFF\xFF");
        let res = call_remote_write(&sink, body, &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn remote_write_sink_backpressure_returns_429_plain_text() {
        let sink = MockMetricSink::new(Outcome::Backpressure);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        let body = plain_text_body(res).await;
        assert!(body.contains("backpressure"));
    }

    #[tokio::test]
    async fn remote_write_async_mode_sink_backpressure_also_returns_429_plain_text() {
        let sink = MockMetricSink::new(Outcome::Backpressure);
        let res =
            call_remote_write(&sink, valid_remote_write_body(), &[("x-pulsus-async", "1")]).await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    /// Issue #494, criterion 11 on the remote-write receiver: the same
    /// refusal, in THAT endpoint's single plain-text error container —
    /// never the `google.rpc.Status` protobuf, which a Prometheus sender
    /// would have to guess at.
    #[tokio::test]
    async fn remote_write_reused_idempotency_key_returns_400_plain_text() {
        let sink = MockMetricSink::new(Outcome::KeyReused);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = plain_text_body(res).await;
        assert!(body.contains("Idempotency-Key"), "{body:?}");
        assert!(body.ends_with('\n'), "the endpoint's terminator: {body:?}");
    }

    /// Issue #603: a push that does not fit one block is `413` on **both**
    /// metric transports, each in its own body shape, carrying the message
    /// rendered from the push's own four numbers. A refusal mapped to the
    /// queue's `429` would tell a client to retry a push that can never fit.
    #[tokio::test]
    async fn a_push_too_large_is_413_on_both_metric_transports() {
        let want = push_too_large_message(5, 5, 178, 16_777_216);

        // The OTLP receiver: a `google.rpc.Status` protobuf.
        let sink = MockMetricSink::new(Outcome::PushTooLarge);
        let res = post_metrics_body(metrics_router(sink), valid_metrics_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
        assert_eq!(status.message, want);

        // The remote-write receiver: one plain-text error writer, with the
        // endpoint's own terminator and its nosniff header.
        let sink = MockMetricSink::new(Outcome::PushTooLarge);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            res.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        let body = plain_text_body(res).await;
        assert_eq!(body, format!("{want}\n"));
    }

    #[tokio::test]
    async fn remote_write_flush_failure_returns_500_plain_text() {
        let sink = MockMetricSink::new(Outcome::FlushFails);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = plain_text_body(res).await;
        assert!(!body.is_empty());
    }

    /// Issue #62 (Δ1): a snappy-prompb body well inside the 64 MiB cap
    /// carrying more than the admissible ~4.2M-sample ceiling — ~4.3M
    /// minimal 2-byte samples (`value`/`timestamp` both proto3 defaults,
    /// ≈ 8 MiB on the wire) spread across the fewest series the per-series
    /// cap allows — trips `remote_write::MAX_EXPANDED_BYTES` and is a
    /// whole-request plain-text 400; the sink is never admitted to (proving
    /// the abort fires before the ~33.5M-sample-class output materializes).
    /// Sample count derives from the constants so a retune cannot silently
    /// weaken it.
    #[tokio::test]
    async fn remote_write_expansion_budget_overflow_returns_400() {
        use crate::protocols::remote_write::{MAX_EXPANDED_BYTES, MAX_SAMPLES_PER_SERIES};

        // `MAX_EXPANDED_BYTES / 64` is the sample ceiling (SAMPLE_ROW_OVERHEAD
        // = 64); one extra full series guarantees the budget trips.
        let total = MAX_EXPANDED_BYTES / 64 + MAX_SAMPLES_PER_SERIES;
        let series_count = total.div_ceil(MAX_SAMPLES_PER_SERIES);
        let timeseries: Vec<TimeSeries> = (0..series_count)
            .map(|series| TimeSeries {
                labels: vec![Label {
                    name: "__name__".to_string(),
                    value: format!("m{series}"),
                }],
                samples: vec![
                    Sample {
                        value: 0.0,
                        timestamp: 0,
                    };
                    MAX_SAMPLES_PER_SERIES
                ],
                histograms: vec![],
                exemplars: vec![],
            })
            .collect();
        let req = WriteRequest {
            timeseries,
            metadata: vec![],
        };
        let body = snappy_compress(&req.encode_to_vec());

        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, body, &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let text = plain_text_body(res).await;
        assert!(!text.is_empty());
        assert!(
            sink.admitted.lock().unwrap().is_empty(),
            "an over-budget request must never reach the sink (no partial write)"
        );
    }

    /// Architect plan reject boundary: a series missing `__name__` is
    /// dropped (semantic, per-series), never a whole-request `400` — the
    /// request still succeeds with `204`, only the writer's
    /// `rejected_total` metric/log sees it (no partial-success envelope in
    /// the response).
    #[tokio::test]
    async fn remote_write_missing_name_label_still_returns_204_body_still_admitted() {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: "job".to_string(),
                    value: "checkout".to_string(),
                }],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1,
                }],
                histograms: vec![],
                exemplars: vec![],
            }],
            metadata: vec![],
        };
        let body = snappy_compress(&req.encode_to_vec());
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, body, &[]).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].rejected, 1);
        assert!(admitted[0].samples.is_empty());
    }

    /// Issues #126/#137: same reject-boundary contract as the
    /// missing-`__name__` case above, but for a sample whose day falls
    /// outside the supported storage range (day 49_710 = 2106-02-07, one day
    /// past the last UTC day fully inside the 32-bit DateTime domain the
    /// metric delete-TTL evaluates in) — a per-sample drop, still a `204`,
    /// and nothing reaches `metric_samples` because the admitted batch
    /// carries no sample for it.
    #[tokio::test]
    async fn remote_write_far_future_timestamp_still_returns_204_sample_never_admitted() {
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: "__name__".to_string(),
                    value: "up".to_string(),
                }],
                samples: vec![Sample {
                    value: 1.0,
                    // The first millisecond of day 49_710 (2106-02-07).
                    timestamp: 4_294_944_000_000,
                }],
                histograms: vec![],
                exemplars: vec![],
            }],
            metadata: vec![],
        };
        let body = snappy_compress(&req.encode_to_vec());
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, body, &[]).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].rejected, 1);
        assert!(admitted[0].samples.is_empty());
    }

    // -- `/loki/api/v1/push` (issue #77) ----------------------------------
    // The oracle-pinned response matrix (issue #77 v2 delta 4, probed against
    // grafana/loki 3.4.2): success 204 both encodings, 202 async
    // (PulsusDB), malformed/oversize 400 plain-text, backpressure 429
    // (PulsusDB). Reuses `MockSink` (the `LogSink` double) and the
    // remote-write `snappy_compress`/`plain_text_body` helpers.

    use crate::protocols::loki_push::{
        EntryAdapter, LabelPairAdapter, PushRequest, StreamAdapter, Timestamp,
    };

    fn valid_loki_protobuf_body() -> Vec<u8> {
        let req = PushRequest {
            streams: vec![StreamAdapter {
                labels: r#"{service_name="checkout", env="prod"}"#.to_string(),
                entries: vec![EntryAdapter {
                    timestamp: Some(Timestamp {
                        seconds: 1_700_000_000,
                        nanos: 0,
                    }),
                    line: "hello".to_string(),
                    structured_metadata: Vec::new(),
                }],
            }],
        };
        snappy_compress(&req.encode_to_vec())
    }

    fn valid_loki_json_body() -> Vec<u8> {
        br#"{"streams":[{"stream":{"service_name":"checkout","env":"prod"},
            "values":[["1700000000000000000","hello"]]}]}"#
            .to_vec()
    }

    async fn call_loki(sink: &MockSink, body: Vec<u8>, headers: &[(&str, &str)]) -> Response {
        let mut header_map = HeaderMap::new();
        for (name, value) in headers {
            header_map.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        // Issue #483: discovery OFF — this module's assertions are about
        // response codes and admission, and the stored strings its mock sink
        // records predate ingest-time level detection.
        ingest_loki_push(
            sink,
            header_map,
            Body::from(body),
            LogIngestSettings {
                discover_log_levels: false,
            },
        )
        .await
    }

    /// **T15.** A push that does not fit one block is `413` on **both** log
    /// transports, each in its own body shape, carrying the message rendered
    /// from the push's own four numbers.
    ///
    /// **Over the production `LogWriter`, not over the scriptable sink.** The
    /// logs mock sink already returns that refusal and both logs error
    /// containers already map it, so a twin of the metrics case's shape would
    /// pass before this change and assert nothing. The observation point is the
    /// WRITER's refusal reaching the wire, which is what did not exist: until
    /// issue #603 the logs path had no per-push byte ceiling at all, and
    /// `loki_refusal_response`'s own comment said nothing on that endpoint
    /// constructs the variant.
    ///
    /// The numbers are not written down: the case reads them off the refusal
    /// the writer itself produced and renders the same message the handler
    /// does, so a change to the charge moves both sides together while a
    /// change to the *rendering* moves only one.
    #[tokio::test]
    async fn a_push_too_large_is_413_on_both_log_transports() {
        use crate::writer::{LogWriter, WriterTables};

        /// Counts what reaches it, so the refusing writer can be asserted to
        /// have queued nothing.
        #[derive(Default)]
        struct CountingInserter(std::sync::atomic::AtomicUsize);
        impl crate::writer::BlockInserter<crate::writer::LogLandingRow> for CountingInserter {
            fn insert<'a>(
                &'a self,
                _table: &'a str,
                _rows: &'a [crate::writer::LogLandingRow],
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<(), pulsus_clickhouse::ChError>>
                        + Send
                        + 'a,
                >,
            > {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(()) })
            }
        }

        fn writer_at(batch_bytes: u64) -> (Arc<LogWriter>, Arc<CountingInserter>) {
            let mut runtime =
                crate::writer::WriterRuntime::from_config(&pulsus_config::WriterConfig {
                    batch_bytes: pulsus_config::ByteSize(batch_bytes),
                    log_patterns: false,
                    ingest_dedup: false,
                    ..Default::default()
                });
            runtime.spool_dir = std::env::temp_dir().join(format!(
                "pulsus-http-413-{}-{}",
                std::process::id(),
                batch_bytes
            ));
            let inserter = Arc::new(CountingInserter::default());
            (
                Arc::new(LogWriter::with_landing_inserter_and_runtime(
                    inserter.clone(),
                    runtime,
                    WriterTables::logs_default(),
                )),
                inserter,
            )
        }

        // One byte of ceiling: every non-empty push's charge exceeds it, and
        // one block's own fixed overhead exceeds it on its own.
        let (writer, refused_inserts) = writer_at(1);

        // The OTLP-logs endpoint: a `google.rpc.Status` protobuf.
        let router = Router::new()
            .route("/v1/logs", post(logs::<LogWriter>))
            .with_state(writer.clone());
        let res = post_body(router, valid_request_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 8);
        assert!(
            status.message.starts_with("push does not fit one block: "),
            "the writer's own refusal must reach the wire: {:?}",
            status.message
        );
        assert!(
            status.message.contains("(limit 1)"),
            "and must name the ceiling it met: {:?}",
            status.message
        );

        // The compatibility push endpoint: one plain-text error writer, with
        // that endpoint's own terminator.
        let res = ingest_loki_push(
            writer.as_ref(),
            HeaderMap::new(),
            Body::from(valid_loki_protobuf_body()),
            LogIngestSettings {
                discover_log_levels: false,
            },
        )
        .await;
        assert_eq!(res.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            res.headers().get(header::X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        let body = plain_text_body(res).await;
        assert!(
            body.starts_with("push does not fit one block: ") && body.ends_with('\n'),
            "the endpoint's own body shape and terminator: {body:?}"
        );
        assert!(body.contains("(limit 1)"), "{body:?}");

        assert_eq!(
            refused_inserts.0.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a refused push must queue nothing"
        );

        // A roomy ceiling admits the identical bodies, so the refusals above
        // are the ceiling's and not the fixture's.
        let (roomy, _) = writer_at(16 * 1024 * 1024);
        let router = Router::new()
            .route("/v1/logs", post(logs::<LogWriter>))
            .with_state(roomy.clone());
        assert_ne!(
            post_body(router, valid_request_body(), &[]).await.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "the same body must be admitted under a roomy ceiling"
        );

        writer.shutdown(std::time::Duration::from_millis(10)).await;
        roomy.shutdown(std::time::Duration::from_millis(10)).await;
    }

    #[tokio::test]
    async fn loki_protobuf_default_sync_returns_204_empty() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            valid_loki_protobuf_body(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert!(res.headers().get(header::CONTENT_TYPE).is_none());
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(bytes.is_empty(), "204 success must carry no body");
    }

    #[tokio::test]
    async fn loki_protobuf_absent_content_type_defaults_to_protobuf_204() {
        // A Loki agent sends a snappy protobuf body with no Content-Type;
        // negotiation defaults non-JSON to the protobuf path.
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(&sink, valid_loki_protobuf_body(), &[]).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn loki_json_sync_returns_204() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            valid_loki_json_body(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].rows.len(), 1);
        assert_eq!(admitted[0].rows[0].service, "checkout");
    }

    #[tokio::test]
    async fn loki_async_mode_returns_202_empty() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            valid_loki_protobuf_body(),
            &[
                ("content-type", "application/x-protobuf"),
                ("x-pulsus-async", "1"),
            ],
        )
        .await;
        assert_eq!(res.status(), StatusCode::ACCEPTED);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn loki_json_body_sent_as_protobuf_is_400_plain_text() {
        // Oracle (loki 3.4.2): "snappy: corrupt input" -> 400. A raw JSON
        // body under `application/x-protobuf` fails the mandatory snappy
        // decompress.
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            valid_loki_json_body(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(!plain_text_body(res).await.is_empty());
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn loki_unsupported_content_type_defaults_to_protobuf_and_400s() {
        // Oracle (loki 3.4.2): an unrecognized Content-Type (`text/plain`)
        // carrying a non-protobuf body defaults to the protobuf path and
        // fails snappy decode -> 400 plain-text.
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            valid_loki_json_body(),
            &[("content-type", "text/plain")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(!plain_text_body(res).await.is_empty());
    }

    #[tokio::test]
    async fn loki_malformed_json_is_400_plain_text() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            b"{not json".to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(!plain_text_body(res).await.is_empty());
    }

    #[tokio::test]
    async fn loki_bad_label_string_is_400_plain_text() {
        let req = PushRequest {
            streams: vec![StreamAdapter {
                labels: "not a label set".to_string(),
                entries: vec![EntryAdapter {
                    timestamp: Some(Timestamp {
                        seconds: 1,
                        nanos: 0,
                    }),
                    line: "x".to_string(),
                    structured_metadata: Vec::new(),
                }],
            }],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            snappy_compress(&req.encode_to_vec()),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(!plain_text_body(res).await.is_empty());
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    /// Issue #264 review finding 1: `/loki/api/v1/push` sets BOTH headers
    /// Go's `http.Error` sets — `Content-Type: text/plain; charset=utf-8`
    /// **and** `X-Content-Type-Options: nosniff` — not just the first.
    ///
    /// The two Loki writers differ only in the terminator; they agree on
    /// the headers (`push.HTTPError` -> `http.Error`,
    /// `pkg/loghttp/push/push.go:606-608 @ v3.7.4`, vs `WriteError`,
    /// `pkg/util/server/error.go:46-52 @ v3.7.4`). Covers all three
    /// responders — whole-request ([`loki_error_response`]), stream-local
    /// ([`loki_stream_errors_response`]) and backpressure
    /// ([`loki_backpressure_response`]) — because they are three call
    /// sites and a fix to one is not a fix to the others.
    #[tokio::test]
    async fn every_loki_push_error_carries_content_type_and_nosniff() {
        fn container_of(res: &Response) -> (Option<String>, Option<String>) {
            let headers = res.headers();
            let get = |n: &str| {
                headers
                    .get(n)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_ascii_lowercase)
            };
            (get("content-type"), get("x-content-type-options"))
        }

        // Whole-request: an undecodable body.
        let sink = MockSink::new(Outcome::Admit);
        let whole = call_loki(
            &sink,
            b"\xff\xff\xff not snappy".to_vec(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(whole.status(), StatusCode::BAD_REQUEST);

        // Stream-local: an over-long label value on the only stream.
        let value = "b".repeat(2049);
        let sink2 = MockSink::new(Outcome::Admit);
        let stream_local = call_loki(
            &sink2,
            format!(
                r#"{{"streams":[{{"stream":{{"app":"{value}"}},"values":[["1700000000000000000","x"]]}}]}}"#
            )
            .into_bytes(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(stream_local.status(), StatusCode::BAD_REQUEST);

        // Backpressure.
        let sink3 = MockSink::new(Outcome::Backpressure);
        let backpressure = call_loki(
            &sink3,
            br#"{"streams":[{"stream":{"a":"b"},"values":[["1700000000000000000","x"]]}]}"#
                .to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(backpressure.status(), StatusCode::TOO_MANY_REQUESTS);

        for (label, res) in [
            ("whole-request", whole),
            ("stream-local", stream_local),
            ("backpressure", backpressure),
        ] {
            let (ct, nosniff) = container_of(&res);
            assert_eq!(
                ct.as_deref(),
                Some("text/plain; charset=utf-8"),
                "{label}: content-type"
            );
            assert_eq!(
                nosniff.as_deref(),
                Some("nosniff"),
                "{label}: the reference's http.Error sets X-Content-Type-Options"
            );
        }
    }

    /// Issue #374 at the wire, Loki-push transport: an over-long label value
    /// is a `400` whose plain-text body is the reference's message verbatim
    /// (measured on stock `grafana/loki@sha256:87f0a067…`, which answers
    /// `400 stream '{app="bbb…", service_name="bbb…"}' has label value too
    /// long: 'bbb…'` — the over-long value is copied verbatim into the
    /// discovered `service_name` before the bounds run, issue #379), and the
    /// sink is never admitted to.
    #[tokio::test]
    async fn loki_over_long_label_value_is_400_with_the_reference_message() {
        let value = "b".repeat(2049);
        let body = format!(
            r#"{{"streams":[{{"stream":{{"app":"{value}"}},"values":[["1700000000000000000","x"]]}}]}}"#
        );
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            body.into_bytes(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            plain_text_body(res).await,
            format!(
                "stream '{{app=\"{value}\", service_name=\"{value}\"}}' \
                 has label value too long: '{value}'\n"
            ),
            "the reference LF-terminates every error body on this endpoint"
        );
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn loki_over_wide_stream_is_400_with_the_reference_message() {
        let labels = (0..16)
            .map(|i| format!(r#""l{i}":"v""#))
            .collect::<Vec<_>>()
            .join(",");
        let body = format!(
            r#"{{"streams":[{{"stream":{{{labels}}},"values":[["1700000000000000000","x"]]}}]}}"#
        );
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            body.into_bytes(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(
            plain_text_body(res)
                .await
                .ends_with("' has 16 label names; limit 15\n")
        );
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    /// Issue #374 at the wire: the reference writes the streams that passed
    /// and answers `400` afterwards (`pkg/distributor/distributor.go:645-655,
    /// 780-790, 929 @ v3.7.4`), so a client does not lose the good half of a
    /// mixed batch — which matters because a well-behaved shipper does not
    /// retry a `400`.
    #[tokio::test]
    async fn loki_mixed_batch_admits_the_good_streams_and_still_answers_400() {
        let body = format!(
            r#"{{"streams":[
                {{"stream":{{"app":"good"}},"values":[["1700000000000000000","a"]]}},
                {{"stream":{{"app":"{}"}},"values":[["1700000000000000000","b"]]}}
            ]}}"#,
            "b".repeat(2049)
        );
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            body.into_bytes(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        assert!(
            plain_text_body(res)
                .await
                .contains("has label value too long")
        );
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].rows.len(), 1);
        assert_eq!(admitted[0].streams.len(), 1);
        assert_eq!(admitted[0].streams[0].labels.get("app"), Some("good"));
    }

    /// The OTLP twin: same partial write, reported through the gRPC status
    /// rather than through OTLP partial success, exactly as upstream's
    /// `OTLPPushHandler` does (it shares the distributor's validation path,
    /// `pkg/distributor/http.go:28-33 @ v3.7.4`).
    #[tokio::test]
    async fn logs_mixed_batch_admits_the_good_resources_and_still_answers_400() {
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::resource::v1::Resource;

        let resource = |value: String| ResourceLogs {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "k8s.pod.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue(value)),
                    }),
                    key_strindex: 0,
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            }),
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![LogRecord {
                    time_unix_nano: 1_700_000_000_000_000_000,
                    body: Some(AnyValue {
                        value: Some(Value::StringValue("hello".to_string())),
                    }),
                    ..Default::default()
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        };
        let req = ExportLogsServiceRequest {
            resource_logs: vec![resource("good".to_string()), resource("b".repeat(2049))],
        };
        let sink = MockSink::new(Outcome::Admit);
        let res = post_body(router(sink.clone()), req.encode_to_vec(), &[]).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let status = decode_status_body(res).await;
        assert_eq!(status.code, 3);
        assert!(status.message.contains("has label value too long"));
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].rows.len(), 1);
        assert_eq!(
            admitted[0].streams[0].labels.get("k8s_pod_name"),
            Some("good")
        );
    }

    /// Issue #374 at the wire, Loki-push transport: a push carrying no
    /// streams is `422`, not an empty success. Measured on
    /// `grafana/loki@sha256:87f0a067…`: `{"streams":[]}` answers
    /// `422 error at least one valid stream is required for ingestion`
    /// (`pkg/distributor/distributor.go:579-581 @ v3.7.4`).
    #[tokio::test]
    async fn loki_push_with_no_streams_is_422_with_the_reference_message() {
        for body in [&br#"{"streams":[]}"#[..], &br#"{}"#[..]] {
            let sink = MockSink::new(Outcome::Admit);
            let res = call_loki(
                &sink,
                body.to_vec(),
                &[("content-type", "application/json")],
            )
            .await;
            assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(
                plain_text_body(res).await,
                "error at least one valid stream is required for ingestion\n"
            );
            assert!(sink.admitted.lock().unwrap().is_empty());
        }
    }

    /// The protobuf half of the same rule: an empty (but well-formed)
    /// `logproto.PushRequest` is the same `422`, charged at
    /// `decode_protobuf`'s shared `validate_bounds` seam.
    #[tokio::test]
    async fn loki_protobuf_push_with_no_streams_is_422() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            snappy_compress(&[]),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            plain_text_body(res).await,
            "error at least one valid stream is required for ingestion\n"
        );
        assert!(sink.admitted.lock().unwrap().is_empty());
    }

    /// The discriminating neighbour: a stream that carries labels but no
    /// entries IS a stream, so it is `204` — `len(req.Streams)` counts it and
    /// only the per-stream loop skips it (`distributor.go:639-641 @ v3.7.4`).
    /// Measured `204` on the same container. Without this case the `422`
    /// above would also pass an implementation that rejected on "no rows".
    #[tokio::test]
    async fn loki_push_with_an_entry_less_stream_is_still_accepted() {
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            br#"{"streams":[{"stream":{"app":"a"},"values":[]}]}"#.to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
    }

    /// The OTLP twin: `otlpToLokiPushRequest` returns an empty push request
    /// when `ld.LogRecordCount() == 0` (`pkg/loghttp/push/otlp.go:144-146 @
    /// v3.7.4`), which the distributor then refuses with the same `422`.
    /// Every shape of "no records" measures `422` on the container, so all
    /// four are here. The `google.rpc.Status.code` stays `3`, our OTLP error
    /// convention (upstream omits the field on every OTLP error body). One
    /// PulsusDB-only bound outranks this `422` and is not in these four: an
    /// over-deep `AnyValue` is rejected during decode, so a record-less body
    /// that also breaches `MAX_ANYVALUE_DEPTH` is a `400` here — ledger
    /// residual 6, pinned by
    /// `otlp_logs::tests::the_depth_cap_outranks_the_stream_less_check`.
    #[tokio::test]
    async fn logs_request_with_no_log_records_is_422_with_the_reference_message() {
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::resource::v1::Resource;

        let resource = || {
            Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("probe".to_string())),
                    }),
                    key_strindex: 0,
                }],
                dropped_attributes_count: 0,
                entity_refs: vec![],
            })
        };
        let requests = [
            ExportLogsServiceRequest {
                resource_logs: vec![],
            },
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: resource(),
                    scope_logs: vec![],
                    schema_url: String::new(),
                }],
            },
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs {
                    resource: resource(),
                    scope_logs: vec![ScopeLogs {
                        scope: None,
                        log_records: vec![],
                        schema_url: String::new(),
                    }],
                    schema_url: String::new(),
                }],
            },
        ];
        for req in requests {
            let sink = MockSink::new(Outcome::Admit);
            let res = post_body(router(sink.clone()), req.encode_to_vec(), &[]).await;
            assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let status = decode_status_body(res).await;
            assert_eq!(status.code, 3);
            assert_eq!(
                status.message,
                "error at least one valid stream is required for ingestion"
            );
            assert!(sink.admitted.lock().unwrap().is_empty());
        }
    }

    /// Ledger residual 6, measured at the layer a client meets. A record-less
    /// body that ALSO nests a resource attribute past `MAX_ANYVALUE_DEPTH` is
    /// `400`, not the `422` above: both transports charge the depth cap during
    /// decode, so the stream count is never reached. The reference has no
    /// depth cap and answers `422` for this body — measured on
    /// `grafana/loki@sha256:87f0a067…`, harness cases
    /// `otlp/record-less-over-deep-attr` and `otlppb/…`. Pre-existing (the
    /// same `400` comes out of the branch point `5969a94`); the docs state
    /// the order rather than matching it, and this is what makes that
    /// statement falsifiable at the wire. The at-cap request is the
    /// discriminator: identical shape one level shallower, and it *is* the
    /// `422`, so neither assertion can pass merely because the body is
    /// record-less.
    #[tokio::test]
    async fn a_record_less_over_deep_request_is_400_not_the_stream_less_422() {
        use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValue};
        use opentelemetry_proto::tonic::resource::v1::Resource;

        let nested = |levels: usize| {
            let mut value = AnyValue {
                value: Some(Value::StringValue("leaf".to_string())),
            };
            for _ in 1..levels {
                value = AnyValue {
                    value: Some(Value::ArrayValue(ArrayValue {
                        values: vec![value],
                    })),
                };
            }
            value
        };
        // A JSON spelling of the same tree, so the JSON deserializer's own
        // depth accounting is exercised rather than the protobuf pre-scan's.
        let nested_json = |levels: usize| {
            let mut value = r#"{"stringValue":"leaf"}"#.to_string();
            for _ in 1..levels {
                value = format!(r#"{{"arrayValue":{{"values":[{value}]}}}}"#);
            }
            format!(
                r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"deep","value":{value}}}]}},"scopeLogs":[{{"logRecords":[]}}]}}]}}"#
            )
            .into_bytes()
        };
        let request = |levels: usize| ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![KeyValue {
                        key: "deep".to_string(),
                        value: Some(nested(levels)),
                        key_strindex: 0,
                    }],
                    dropped_attributes_count: 0,
                    entity_refs: vec![],
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        };
        let cap = crate::protocols::otlp_depth::MAX_ANYVALUE_DEPTH;
        let json = [("content-type", "application/json")];
        for (body, headers) in [
            (request(cap + 1).encode_to_vec(), &[][..]),
            (nested_json(cap + 1), &json[..]),
        ] {
            let sink = MockSink::new(Outcome::Admit);
            let res = post_body(router(sink.clone()), body, headers).await;
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            let status = decode_status_body(res).await;
            assert!(
                status.message.contains("depth"),
                "the depth cap answers, not MissingStreams: {}",
                status.message
            );
            assert!(sink.admitted.lock().unwrap().is_empty());
        }
        // One level shallower: the same record-less shape reaches the `422`.
        for (body, headers) in [
            (request(cap).encode_to_vec(), &[][..]),
            (nested_json(cap), &json[..]),
        ] {
            let sink = MockSink::new(Outcome::Admit);
            let res = post_body(router(sink.clone()), body, headers).await;
            assert_eq!(res.status(), StatusCode::UNPROCESSABLE_ENTITY);
            assert_eq!(
                decode_status_body(res).await.message,
                "error at least one valid stream is required for ingestion"
            );
        }
    }

    /// `util.GroupedErrors.Error()` (`pkg/util/errors.go:111-131 @ v3.7.4`):
    /// a lone failure is the bare message, and anything else is prefixed with
    /// its occurrence count and joined with `"; "`.
    #[test]
    fn stream_errors_are_grouped_the_way_the_reference_groups_them() {
        assert_eq!(group_stream_errors(vec!["one".to_string()]), "one");
        assert_eq!(
            group_stream_errors(vec!["one".to_string(), "one".to_string()]),
            "2 errors like: one"
        );
        assert_eq!(
            group_stream_errors(vec![
                "one".to_string(),
                "two".to_string(),
                "one".to_string()
            ]),
            "2 errors like: one; 1 errors like: two"
        );
    }

    /// Issue #259, at the WIRE rather than at `parse`: an inadmissible
    /// structured-metadata name is a `400` whose body is byte-identical to
    /// the reference's — trailing `\n` included, since its push receiver
    /// writes every error through `http.Error` (`fmt.Fprintln`). Asserted as
    /// exact bytes, not `.trim()`ed, because the terminator is the point.
    ///
    /// This is a DELIBERATE, measured divergence in the status only.
    /// `grafana/loki:3.7.4` answers `500 label name is empty` on this very
    /// body (hand-encoded snappy/protobuf and JSON alike) because the error
    /// escapes its validation closure carrying no gRPC status
    /// (`pkg/distributor/distributor.go:703-706 @ v3.7.4` ->
    /// `pkg/distributor/http.go:170-180`, the status-less `else` branch),
    /// while answering `400 symbolizer lookup: label name is empty` for the
    /// identical condition on its own OTLP receiver
    /// (`pkg/loghttp/push/otlp.go:611-614`). We answer `400` on both: the
    /// input is client-controlled and no retry can succeed, and `5xx` is the
    /// class log agents retry. See `LogsIngestError::InvalidLabelName` and
    /// docs/api.md §8.2.
    #[tokio::test]
    async fn loki_inadmissible_structured_metadata_name_is_400_on_both_encodings() {
        for (body, content_type) in [
            (
                snappy_compress(
                    &PushRequest {
                        streams: vec![StreamAdapter {
                            labels: r#"{a="b"}"#.to_string(),
                            entries: vec![EntryAdapter {
                                timestamp: Some(Timestamp {
                                    seconds: 1_700_000_000,
                                    nanos: 0,
                                }),
                                line: "hello".to_string(),
                                structured_metadata: vec![LabelPairAdapter {
                                    name: String::new(),
                                    value: String::new(),
                                }],
                            }],
                        }],
                    }
                    .encode_to_vec(),
                ),
                "application/x-protobuf",
            ),
            (
                br#"{"streams":[{"stream":{"a":"b"},
                    "values":[["1700000000000000000","hello",{"":""}]]}]}"#
                    .to_vec(),
                "application/json",
            ),
        ] {
            let sink = MockSink::new(Outcome::Admit);
            let res = call_loki(&sink, body, &[("content-type", content_type)]).await;
            assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{content_type}");
            let body = plain_text_body(res).await;
            assert_eq!(body, "label name is empty\n", "{content_type}");
            assert_eq!(
                body.as_bytes(),
                b"label name is empty\n",
                "{content_type}: the 20 bytes measured on grafana/loki:3.7.4"
            );
            assert!(sink.admitted.lock().unwrap().is_empty(), "{content_type}");
        }
    }

    #[tokio::test]
    async fn loki_structured_metadata_is_accepted_and_dropped_204() {
        // A JSON `values` entry with a trailing structured-metadata object:
        // accepted (never an error), the metadata dropped.
        let body = br#"{"streams":[{"stream":{"a":"b"},
            "values":[["1700000000000000000","hello",{"trace_id":"abc"}]]}]}"#
            .to_vec();
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(&sink, body, &[("content-type", "application/json")]).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        let admitted = sink.admitted.lock().unwrap();
        assert_eq!(admitted[0].rows.len(), 1);
        assert_eq!(admitted[0].rows[0].body, "hello");
    }

    #[tokio::test]
    async fn loki_sink_backpressure_returns_429_plain_text() {
        let sink = MockSink::new(Outcome::Backpressure);
        let res = call_loki(
            &sink,
            valid_loki_protobuf_body(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(!plain_text_body(res).await.is_empty());
    }

    /// Issue #494, criterion 11 on the Loki push receiver.
    #[tokio::test]
    async fn loki_reused_idempotency_key_returns_400_plain_text() {
        let sink = MockSink::new(Outcome::KeyReused);
        let res = call_loki(
            &sink,
            valid_loki_protobuf_body(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let body = plain_text_body(res).await;
        assert!(body.contains("Idempotency-Key"), "{body:?}");
        assert!(body.ends_with('\n'), "the endpoint's terminator: {body:?}");
    }

    /// The LF terminator belongs to the ENDPOINT, not to one error variant:
    /// the reference binds a single `push.HTTPError` writer for the whole
    /// push receiver (`pkg/distributor/http.go:27-30 @ v3.7.4`), so every
    /// error body it writes ends in `\n`. Measured on `grafana/loki:3.7.4`
    /// across four unrelated error classes, all LF-terminated: a truncated
    /// JSON body (`400`), a body with no valid stream (`422`), a duplicate
    /// stream label name over hand-encoded snappy/protobuf (`400`), and an
    /// inadmissible structured-metadata name (`500`).
    ///
    /// This walks one error of each class THIS handler can produce — decode,
    /// oversize, backpressure, flush failure, inadmissible name, the
    /// stream-less `422`, and the stream-local label-bound `400` in both its
    /// forms (nothing written, and written-then-refused) — so a future error
    /// path cannot quietly drop the terminator. The last three are issue
    /// #374's and go through [`loki_stream_errors_response`] rather than
    /// [`loki_error_response`], which is exactly why they are listed: they are
    /// the bodies a per-variant terminator would have missed. The
    /// inadmissible-name case additionally has its exact bytes pinned by
    /// `loki_inadmissible_structured_metadata_name_is_400_on_both_encodings`
    /// — that is the one message whose text is the reference's — but a
    /// separate test cannot make an enumeration complete, so the body is
    /// carried HERE too rather than counted from over there.
    ///
    /// Why that list is all of them. Every error answer in
    /// [`ingest_loki_push`] leaves through one of exactly three functions:
    /// [`loki_error_response`] (the capped body read, the decode — which is
    /// where both the inadmissible name and the stream-less `422` are
    /// charged — and the flush failure), [`loki_stream_errors_response`], and
    /// [`loki_backpressure_response`]. The cases below reach all three. The
    /// two async-mode arms (`X-Pulsus-Async: 1`) answer through the same two
    /// of those functions as the sync twins listed here, so they cannot carry
    /// a different terminator; that closes the enumeration.
    #[tokio::test]
    async fn every_loki_push_error_body_is_lf_terminated() {
        let oversize = vec![0u8; decompress::MAX_DECOMPRESSED_BYTES + 1024];
        let cases: Vec<(&str, Outcome, Vec<u8>, &str)> = vec![
            (
                "malformed json",
                Outcome::Admit,
                b"{".to_vec(),
                "application/json",
            ),
            (
                "json body under protobuf",
                Outcome::Admit,
                valid_loki_json_body(),
                "application/x-protobuf",
            ),
            (
                "over the 64 MiB cap",
                Outcome::Admit,
                oversize,
                "application/json",
            ),
            (
                "sink backpressure",
                Outcome::Backpressure,
                valid_loki_json_body(),
                "application/json",
            ),
            (
                "flush failure",
                Outcome::FlushFails,
                valid_loki_json_body(),
                "application/json",
            ),
            // Issue #259's: an empty structured-metadata name, the one body
            // whose exact bytes are the reference's.
            (
                "inadmissible structured-metadata name",
                Outcome::Admit,
                br#"{"streams":[{"stream":{"a":"b"},
                    "values":[["1700000000000000000","hello",{"":""}]]}]}"#
                    .to_vec(),
                "application/json",
            ),
            // Issue #374's three: the stream-less 422 and the stream-local
            // 400, once with nothing to write and once written-then-refused.
            (
                "no streams at all",
                Outcome::Admit,
                br#"{"streams":[]}"#.to_vec(),
                "application/json",
            ),
            (
                "every stream breaches a label bound",
                Outcome::Admit,
                format!(
                    r#"{{"streams":[{{"stream":{{"app":"{}"}},"values":[["1700000000000000000","x"]]}}]}}"#,
                    "b".repeat(2049)
                )
                .into_bytes(),
                "application/json",
            ),
            (
                "one stream breaches, the other is written",
                Outcome::Admit,
                format!(
                    r#"{{"streams":[
                        {{"stream":{{"app":"good"}},"values":[["1700000000000000000","a"]]}},
                        {{"stream":{{"app":"{}"}},"values":[["1700000000000000000","b"]]}}
                    ]}}"#,
                    "b".repeat(2049)
                )
                .into_bytes(),
                "application/json",
            ),
        ];
        for (case, outcome, body, content_type) in cases {
            let sink = MockSink::new(outcome);
            let res = call_loki(&sink, body, &[("content-type", content_type)]).await;
            assert!(
                res.status().is_client_error() || res.status().is_server_error(),
                "{case}"
            );
            let text = plain_text_body(res).await;
            assert!(
                text.ends_with('\n'),
                "{case}: body {text:?} must end with LF"
            );
            assert!(
                !text.trim_end_matches('\n').is_empty(),
                "{case}: body must carry a message, not just the terminator"
            );
            assert!(
                !text.trim_end_matches('\n').contains('\n'),
                "{case}: exactly one LF, at the end"
            );
        }
    }

    #[tokio::test]
    async fn loki_flush_failure_returns_500_plain_text() {
        let sink = MockSink::new(Outcome::FlushFails);
        let res = call_loki(
            &sink,
            valid_loki_protobuf_body(),
            &[("content-type", "application/x-protobuf")],
        )
        .await;
        assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(!plain_text_body(res).await.is_empty());
    }

    /// Gzip-encoded JSON is honored on the JSON path (`Content-Encoding`
    /// respected there, unlike the always-snappy protobuf path).
    #[tokio::test]
    async fn loki_gzip_encoded_json_is_decoded_and_admitted() {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&valid_loki_json_body()).unwrap();
        let gz = encoder.finish().unwrap();
        let sink = MockSink::new(Outcome::Admit);
        let res = call_loki(
            &sink,
            gz,
            &[
                ("content-type", "application/json"),
                ("content-encoding", "gzip"),
            ],
        )
        .await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(sink.admitted.lock().unwrap().len(), 1);
    }
    // -- issue #385: the error CONTAINERS, per stage -----------------------
    // Both writer-side references write every PRE-admission rejection
    // through Go's `http.Error` and agree on all three properties asserted
    // here; they part company after admission, where Prometheus keeps that
    // container and Tempo's Zipkin receiver switches to a bare `w.Write`.
    // So the two endpoints are split by STAGE, and these three tests are
    // one per container.
    //
    // They are the hermetic evidence for the whole change:
    // `api_conformance`'s live cells reach only the 400 decode family (a
    // real spawn against a real ClickHouse cannot make the sink fail), so
    // the post-admission rule has no live coverage at all.

    /// `/api/v2/spans`'s [`call_remote_write`] counterpart: drives the
    /// handler core directly with a hand-built `HeaderMap`/`Body`, for the
    /// same reason (no generic-`State` router mount point exists here).
    async fn call_zipkin(
        sink: &MockTraceSink,
        body: Vec<u8>,
        headers: &[(&str, &str)],
    ) -> Response {
        let mut header_map = HeaderMap::new();
        for (name, value) in headers {
            header_map.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        ingest_zipkin(sink, header_map, Body::from(body)).await
    }

    /// Asserts Go's `http.Error` container: the exact content type, the
    /// `nosniff` header, and a body ending in EXACTLY one `\n` (a doubled
    /// terminator fails too — `fmt.Fprintln` writes one).
    async fn assert_go_http_error_container(
        res: Response,
        status: StatusCode,
        ctx: &str,
    ) -> String {
        assert_eq!(res.status(), status, "{ctx}: status");
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .map(|v| v.as_bytes()),
            Some(b"text/plain; charset=utf-8".as_slice()),
            "{ctx}: content type"
        );
        assert_eq!(
            res.headers()
                .get(header::X_CONTENT_TYPE_OPTIONS)
                .map(|v| v.as_bytes()),
            Some(b"nosniff".as_slice()),
            "{ctx}: Go's `http.Error` sets nosniff before writing the body"
        );
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(
            bytes.ends_with(b"\n") && !bytes.ends_with(b"\n\n"),
            "{ctx}: `http.Error`'s last act is `fmt.Fprintln` — exactly one trailing \
             newline, got {:?}",
            String::from_utf8_lossy(&bytes)
        );
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// A `WriteRequest` body whose per-label heap floor alone overshoots
    /// `remote_write::MAX_EXPANDED_BYTES`, so `remote_write::parse` — not
    /// the decode, and not the count caps — is what rejects it.
    ///
    /// Mirrors `remote_write::tests::expansion_budget_rejects_near_empty_
    /// label_fan_out`'s construction, which asserts `validate_bounds`
    /// ADMITS this shape. Every label is `("", "")`, so the wire form stays
    /// a few MiB (well under the 64 MiB body cap) while the estimate is
    /// carried entirely by the floor.
    ///
    /// `LABEL_FLOOR` mirrors `remote_write`'s private `LABEL_ROW_OVERHEAD`.
    /// A retune cannot make this silently vacuous: the caller asserts the
    /// body names the expansion-budget field, so too small a fan-out fails
    /// loudly rather than admitting.
    fn expansion_budget_tripping_remote_write_body() -> Vec<u8> {
        const LABEL_FLOOR: usize = 128;
        let num_series = remote_write::MAX_EXPANDED_BYTES
            / (LABEL_FLOOR * remote_write::MAX_LABELS_PER_SERIES)
            + 2;
        let empty = Label {
            name: String::new(),
            value: String::new(),
        };
        let req = WriteRequest {
            timeseries: (0..num_series)
                .map(|_| TimeSeries {
                    labels: vec![empty.clone(); remote_write::MAX_LABELS_PER_SERIES],
                    samples: vec![],
                    histograms: vec![],
                    exemplars: vec![],
                })
                .collect(),
            metadata: vec![],
        };
        snappy_compress(&req.encode_to_vec())
    }

    /// AC1 (issue #385): `/api/v1/write` writes EVERY error in Go's
    /// `http.Error` container, at every status — because the reference
    /// does. Prometheus mounts `remoteapi.NewWriteHandler`
    /// (`storage/remote/write_handler.go:81 @ v3.13.0`) and every error it
    /// answers, decode through 5xx, leaves through the single call
    /// `http.Error(w, storeErr.Error(), writeResponse.statusCode)`
    /// (`exp/api/remote/remote_api.go:611` @ client_golang/exp
    /// `3537b20ac86b`, the module that handler's version pins at
    /// `go.mod:67`). Measured on `prom/prometheus:v3.13.0` across five
    /// error classes: `text/plain; charset=utf-8`, `nosniff`, one LF, every
    /// time.
    ///
    /// The five cases below are every error EXIT this handler has — the
    /// capped body read, the decode, the parse, the flush failure, and
    /// backpressure in both modes — not five samples of them, so a new
    /// error path cannot quietly leave through a different container.
    #[tokio::test]
    async fn remote_write_error_container_is_go_http_error() {
        // Body read/cap and decode share one exit and one status; the
        // non-snappy body drives the decode.
        let sink = MockMetricSink::new(Outcome::Admit);
        let res = call_remote_write(&sink, b"\xFF\xFF\xFF not snappy".to_vec(), &[]).await;
        assert_go_http_error_container(res, StatusCode::BAD_REQUEST, "bad snappy").await;

        let sink = MockMetricSink::new(Outcome::Admit);
        let res =
            call_remote_write(&sink, expansion_budget_tripping_remote_write_body(), &[]).await;
        let body =
            assert_go_http_error_container(res, StatusCode::BAD_REQUEST, "parse rejection").await;
        assert!(
            body.contains("expanded metric row bytes (estimated)"),
            "the parse-rejection case must be rejected by `remote_write::parse`'s expansion \
             budget, not by the decode or the count caps — got {body:?}"
        );

        let sink = MockMetricSink::new(Outcome::FlushFails);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_go_http_error_container(res, StatusCode::INTERNAL_SERVER_ERROR, "flush failure")
            .await;

        let sink = MockMetricSink::new(Outcome::Backpressure);
        let res = call_remote_write(&sink, valid_remote_write_body(), &[]).await;
        assert_go_http_error_container(res, StatusCode::TOO_MANY_REQUESTS, "backpressure, sync")
            .await;

        let sink = MockMetricSink::new(Outcome::Backpressure);
        let res =
            call_remote_write(&sink, valid_remote_write_body(), &[("x-pulsus-async", "1")]).await;
        assert_go_http_error_container(res, StatusCode::TOO_MANY_REQUESTS, "backpressure, async")
            .await;
    }

    /// AC2 (issue #385): `/api/v2/spans`'s PRE-admission rejections take
    /// the same container, because Tempo's OTel Zipkin receiver
    /// `http.Error`s them too — the decode at
    /// `receiver/zipkinreceiver/trace_receiver.go:236 @ tempo v3.0.2`, and
    /// the `Content-Encoding` refusal one layer below it at
    /// `config/confighttp/compression.go:280,285-288`, where `confighttp`'s
    /// decompressor rejects the request before the receiver runs.
    ///
    /// That second one is the reason this rule is container-measured and
    /// not read off the source: `processBodyIfNecessary`
    /// (`trace_receiver.go:172-183`) ends in `default: return req.Body`,
    /// which alone says an unknown `Content-Encoding` passes through and
    /// succeeds. The container answers `400 unsupported Content-Encoding:
    /// br\n`.
    ///
    /// Both of this handler's pre-admission exits are driven: the capped
    /// body read and the decode.
    #[tokio::test]
    async fn zipkin_decode_error_container_is_go_http_error() {
        let sink = MockTraceSink::new(Outcome::Admit);
        let res = call_zipkin(
            &sink,
            vec![0u8; decompress::MAX_DECOMPRESSED_BYTES + 1024],
            &[("content-type", "application/json")],
        )
        .await;
        assert_go_http_error_container(res, StatusCode::BAD_REQUEST, "over the 64 MiB cap").await;

        let sink = MockTraceSink::new(Outcome::Admit);
        let res = call_zipkin(
            &sink,
            b"not a json span array".to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_go_http_error_container(res, StatusCode::BAD_REQUEST, "malformed span array").await;
    }

    /// AC3 (issue #385): `/api/v2/spans` changes container AFTER admission,
    /// because the reference does. Past the decode, its receiver leaves the
    /// consumer failure to a bare `w.WriteHeader` + `w.Write` with no
    /// header set and no terminator
    /// (`receiver/zipkinreceiver/trace_receiver.go:255-262 @ tempo v3.0.2`,
    /// constants at `:38-39`), so Go sniffs the content type, `nosniff` is
    /// ABSENT and the body does not end in `\n`. Measured on the CI-pinned
    /// image with `ingestion.rate_limit_bytes: 1000`, 3/3 identical reps:
    /// `500`, `text/plain; charset=utf-8`, no `nosniff`, body
    /// `"Internal Server Error"`, last byte `0x22`.
    ///
    /// The `429`s are ours, not the reference's — it has no `429` on this
    /// endpoint at all and answers its rate-limit rejection `500`. That is
    /// a deliberate divergence, ledgered as
    /// `zipkin-backpressure-429-not-500`; the CONTAINER is still the
    /// reference's, since backpressure is refused at the sink and so is
    /// post-admission.
    ///
    /// This is the ONLY coverage of the post-admission rule:
    /// `api_conformance` drives a real spawn against a real ClickHouse and
    /// cannot make the sink fail, so all three of its Zipkin cells land on
    /// the decode writer.
    #[tokio::test]
    async fn zipkin_sink_error_container_omits_nosniff_and_terminator() {
        async fn assert_bare_writer_container(res: Response, status: StatusCode, ctx: &str) {
            assert_eq!(res.status(), status, "{ctx}: status");
            assert_eq!(
                res.headers()
                    .get(header::CONTENT_TYPE)
                    .map(|v| v.as_bytes()),
                Some(b"text/plain; charset=utf-8".as_slice()),
                "{ctx}: content type"
            );
            assert_eq!(
                res.headers().get(header::X_CONTENT_TYPE_OPTIONS),
                None,
                "{ctx}: past admission the reference sets NO header at all — nosniff must \
                 be absent"
            );
            let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(
                !bytes.is_empty() && !bytes.ends_with(b"\n"),
                "{ctx}: the reference's bare `w.Write` appends no terminator, got {:?}",
                String::from_utf8_lossy(&bytes)
            );
        }

        let valid = br#"[{"traceId":"0000000000000001","id":"0000000000000002","timestamp":1700000000000000}]"#;

        let sink = MockTraceSink::new(Outcome::FlushFails);
        let res = call_zipkin(
            &sink,
            valid.to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_bare_writer_container(res, StatusCode::INTERNAL_SERVER_ERROR, "flush failure").await;

        let sink = MockTraceSink::new(Outcome::Backpressure);
        let res = call_zipkin(
            &sink,
            valid.to_vec(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_bare_writer_container(res, StatusCode::TOO_MANY_REQUESTS, "backpressure, sync")
            .await;

        let sink = MockTraceSink::new(Outcome::Backpressure);
        let res = call_zipkin(
            &sink,
            valid.to_vec(),
            &[
                ("content-type", "application/json"),
                ("x-pulsus-async", "1"),
            ],
        )
        .await;
        assert_bare_writer_container(res, StatusCode::TOO_MANY_REQUESTS, "backpressure, async")
            .await;
    }
    // -- issue #586: the trace routes' own refusal containers ------------

    /// The six `AdmitRefusal` values the trace sink can raise. **An array,
    /// not a completeness gate**: a seventh variant is caught by the
    /// compiler on the four mappers, which match with no catch-all.
    fn trace_refusals() -> [AdmitRefusal; 6] {
        [
            AdmitRefusal::Backpressure,
            AdmitRefusal::DedupShed,
            AdmitRefusal::DedupWaitShed,
            AdmitRefusal::KeyReused,
            AdmitRefusal::PushTooLarge {
                rows: 5,
                row_limit: 5,
                bytes: 178,
                byte_limit: 16_777_216,
            },
            AdmitRefusal::PushTooManyDays {
                days: 101,
                day_limit: 100,
            },
        ]
    }

    /// The `(status, code, message)` §6.2's table gives for one refusal,
    /// each message taken from its own function rather than retyped.
    fn expected_refusal(refusal: AdmitRefusal) -> (StatusCode, i32, String) {
        match refusal {
            AdmitRefusal::Backpressure | AdmitRefusal::DedupShed | AdmitRefusal::DedupWaitShed => (
                StatusCode::TOO_MANY_REQUESTS,
                8,
                "sink is applying backpressure: buffers are full".to_string(),
            ),
            AdmitRefusal::KeyReused => (StatusCode::BAD_REQUEST, 3, KEY_REUSED_MESSAGE.to_string()),
            AdmitRefusal::PushTooLarge {
                rows,
                row_limit,
                bytes,
                byte_limit,
            } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                8,
                push_too_large_message(rows, row_limit, bytes, byte_limit),
            ),
            AdmitRefusal::PushTooManyDays { days, day_limit } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                8,
                push_too_many_days_message(days, day_limit),
            ),
        }
    }

    /// `/v1/traces` answers every refusal in the OTLP receivers' own
    /// container: the status of §6.2's table, `application/x-protobuf`, **no**
    /// `X-Content-Type-Options`, and a `google.rpc.Status` body whose `code`
    /// and `message` are that row's.
    ///
    /// There is no terminator assertion: a protobuf body has no text
    /// terminator.
    #[tokio::test]
    async fn every_trace_refusal_is_the_otlp_status_container() {
        for refusal in trace_refusals() {
            let ctx = format!("{refusal:?}");
            let (want_status, want_code, want_message) = expected_refusal(refusal);
            let res = otlp_refusal_response(refusal);
            assert_eq!(res.status(), want_status, "{ctx}: status");
            assert_eq!(
                res.headers()
                    .get(header::CONTENT_TYPE)
                    .map(|v| v.as_bytes()),
                Some(b"application/x-protobuf".as_slice()),
                "{ctx}: content type"
            );
            assert_eq!(
                res.headers().get(header::X_CONTENT_TYPE_OPTIONS),
                None,
                "{ctx}: `protobuf_response` sets only the content type"
            );
            let status = decode_status_body(res).await;
            assert_eq!(status.code, want_code, "{ctx}: google.rpc.Status.code");
            assert_eq!(status.message, want_message, "{ctx}: message");
        }
    }

    /// Asserts `/api/v2/spans`'s POST-admission container, all four
    /// properties together. Each of them catches a different wrong writer:
    /// `go_http_error_response` sets the sniff header and appends one `\n`,
    /// `status_response` sets the protobuf content type, and a status-only
    /// case passes all three.
    async fn assert_zipkin_refusal_container(
        res: Response,
        status: StatusCode,
        message: &str,
        ctx: &str,
    ) {
        assert_eq!(res.status(), status, "{ctx}: status");
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .map(|v| v.as_bytes()),
            Some(b"text/plain; charset=utf-8".as_slice()),
            "{ctx}: content type"
        );
        assert_eq!(
            res.headers().get(header::X_CONTENT_TYPE_OPTIONS),
            None,
            "{ctx}: the post-admission container sets no sniff header"
        );
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&bytes),
            message,
            "{ctx}: the message is the whole body"
        );
        assert_ne!(
            bytes.last(),
            Some(&b'\n'),
            "{ctx}: and carries no terminator"
        );
    }

    /// `/api/v2/spans` answers every refusal in **its own** bare writer's
    /// container, not the OTLP receivers' protobuf one.
    #[tokio::test]
    async fn every_zipkin_refusal_is_the_bare_writer_container() {
        for refusal in trace_refusals() {
            let ctx = format!("{refusal:?}");
            let (want_status, _code, want_message) = expected_refusal(refusal);
            assert_zipkin_refusal_container(
                zipkin_refusal_response(refusal),
                want_status,
                &want_message,
                &ctx,
            )
            .await;
        }
    }

    /// **Each trace route renders its own refusal container**, through its
    /// own handler and in both admission modes — `admit` and `admit_flush`
    /// are two call sites per handler, and a handler can render one of them
    /// through the wrong mapper.
    #[tokio::test]
    async fn each_trace_route_renders_its_own_refusal_container() {
        let zipkin_body =
            br#"[{"traceId":"0000000000000001","id":"0000000000000002","timestamp":1700000000000000}]"#;
        for async_mode in [false, true] {
            let mode = if async_mode { "async" } else { "sync" };
            let mut otlp_headers: Vec<(&str, &str)> = Vec::new();
            if async_mode {
                otlp_headers.push(("x-pulsus-async", "1"));
            }

            let sink = MockTraceSink::new(Outcome::KeyReused);
            let res = post_traces_body(
                traces_router(sink),
                valid_traces_request_body(),
                &otlp_headers,
            )
            .await;
            assert_eq!(
                res.status(),
                StatusCode::BAD_REQUEST,
                "/v1/traces {mode}: status"
            );
            assert_eq!(
                res.headers()
                    .get(header::CONTENT_TYPE)
                    .map(|v| v.as_bytes()),
                Some(b"application/x-protobuf".as_slice()),
                "/v1/traces {mode}: the OTLP route keeps its protobuf container"
            );
            assert_eq!(decode_status_body(res).await.code, 3);

            let mut zipkin_headers: Vec<(&str, &str)> = vec![("content-type", "application/json")];
            if async_mode {
                zipkin_headers.push(("x-pulsus-async", "1"));
            }
            let sink = MockTraceSink::new(Outcome::KeyReused);
            let res = call_zipkin(&sink, zipkin_body.to_vec(), &zipkin_headers).await;
            assert_zipkin_refusal_container(
                res,
                StatusCode::BAD_REQUEST,
                KEY_REUSED_MESSAGE,
                &format!("/api/v2/spans {mode}"),
            )
            .await;
        }
    }

    /// The two push-identity headers reach the trace sink verbatim, on
    /// `/v1/traces`, in both admission modes.
    ///
    /// **A handler that forwards a default answers a client success over a
    /// push it never stored**, which is why this is asserted on the pair
    /// rather than on a status: under a default two bodies carrying
    /// identical content under different keys resolve to one identity, and
    /// the second is suppressed before either path's insert.
    #[tokio::test]
    async fn the_push_identity_headers_reach_the_trace_sink() {
        for async_mode in [false, true] {
            let mode = if async_mode { "async" } else { "sync" };
            for (with_headers, want_key, want_retry) in
                [(true, Some("k-7"), true), (false, None, false)]
            {
                let mut headers: Vec<(&str, &str)> = Vec::new();
                if with_headers {
                    headers.push(("idempotency-key", " k-7 "));
                    headers.push(("retry-attempt", "2"));
                }
                if async_mode {
                    headers.push(("x-pulsus-async", "1"));
                }
                let sink = MockTraceSink::new(Outcome::Admit);
                let res = post_traces_body(
                    traces_router(sink.clone()),
                    valid_traces_request_body(),
                    &headers,
                )
                .await;
                assert!(res.status().is_success(), "{mode}: the push is admitted");
                let pushes = sink.pushes.lock().unwrap();
                assert_eq!(pushes.len(), 1, "{mode}: one recorded admission");
                assert_eq!(
                    pushes[0].idempotency_key.as_deref(),
                    want_key,
                    "{mode}: the key is trimmed and passed through"
                );
                assert_eq!(pushes[0].declared_retry, want_retry, "{mode}: the flag");
            }
        }
    }

    /// The same on the Zipkin receiver — **the route a sweep for
    /// `push_headers` call sites misses**, because `ingest_zipkin` reaches
    /// the sink through `decode_zipkin` rather than through a shared parse.
    #[tokio::test]
    async fn the_push_identity_headers_reach_the_zipkin_sink() {
        let body =
            br#"[{"traceId":"0000000000000001","id":"0000000000000002","timestamp":1700000000000000}]"#;
        for async_mode in [false, true] {
            let mode = if async_mode { "async" } else { "sync" };
            for (with_headers, want_key, want_retry) in
                [(true, Some("k-7"), true), (false, None, false)]
            {
                let mut headers: Vec<(&str, &str)> = vec![("content-type", "application/json")];
                if with_headers {
                    headers.push(("idempotency-key", " k-7 "));
                    headers.push(("retry-attempt", "2"));
                }
                if async_mode {
                    headers.push(("x-pulsus-async", "1"));
                }
                let sink = MockTraceSink::new(Outcome::Admit);
                let res = call_zipkin(&sink, body.to_vec(), &headers).await;
                assert_eq!(
                    res.status(),
                    StatusCode::ACCEPTED,
                    "{mode}: the Zipkin receiver answers 202"
                );
                let pushes = sink.pushes.lock().unwrap();
                assert_eq!(pushes.len(), 1, "{mode}: one recorded admission");
                assert_eq!(
                    pushes[0].idempotency_key.as_deref(),
                    want_key,
                    "{mode}: the key is trimmed and passed through"
                );
                assert_eq!(pushes[0].declared_retry, want_retry, "{mode}: the flag");
            }
        }
    }
}
