//! Per-layer middleware builders (issue #6 architect plan + amendment).
//! Each builder is small and independently testable; `app::build_router`
//! decides *where* every layer is applied (the amendment's F1/F2 split —
//! public ops sit outside both auth and the generic timeout).

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderValue, Request, Response, StatusCode, header};
use tower_http::classify::{ServerErrorsAsFailures, SharedClassifier};
use tower_http::compression::CompressionLayer;
use tower_http::cors::{Any, CorsLayer};
use tower_http::trace::TraceLayer;
use tower_http::validate_request::{ValidateRequest, ValidateRequestHeaderLayer};

use pulsus_config::Config;

use crate::serve::ServeError;

/// Opens the span of a request.
type OpenSpan = fn(&Request<Body>) -> tracing::Span;

/// Request/response tracing span for every route it wraps (applied
/// globally in `app::build_router`, including 404s). Of the address it has
/// the path alone: a query can hold what nobody else may read.
pub(crate) fn trace_layer() -> TraceLayer<SharedClassifier<ServerErrorsAsFailures>, OpenSpan> {
    TraceLayer::new_for_http().make_span_with(|request| {
        tracing::debug_span!(
            "request",
            method = %request.method(),
            path = %request.uri().path(),
            version = ?request.version(),
        )
    })
}

/// Gzip response level (issue #795): level 7 of 9, on the `zlib-rs` backend.
pub(crate) const RESPONSE_GZIP_LEVEL: i32 = 7;

/// Gzip response compression (applied globally), at [`RESPONSE_GZIP_LEVEL`].
pub(crate) fn compression_layer() -> CompressionLayer {
    CompressionLayer::new().quality(tower_http::CompressionLevel::Precise(RESPONSE_GZIP_LEVEL))
}

/// `Access-Control-Allow-Origin` per `PULSUS_CORS_ORIGIN` (applied
/// globally). `*` maps to [`Any`]; a concrete origin is validated as an
/// HTTP header value here — an invalid `PULSUS_CORS_ORIGIN` must fail
/// startup with a clear error, never panic mid-request (architect plan
/// edge case).
pub(crate) fn cors_layer(config: &Config) -> Result<CorsLayer, ServeError> {
    let layer = CorsLayer::new().allow_methods(Any).allow_headers(Any);
    let layer = if config.cors_origin == "*" {
        layer.allow_origin(Any)
    } else {
        let origin = HeaderValue::from_str(&config.cors_origin)
            .map_err(|_| ServeError::InvalidCorsOrigin(config.cors_origin.clone()))?;
        layer.allow_origin(origin)
    };
    Ok(layer)
}

/// The HTTP push routes, whose deadline is a bare `503` (issue #1107):
/// clients resend a push after `503` and most drop it after `408`. Read by
/// [`deadline_class`] and by `tests/deadline_partition.rs`, which
/// source-scans this constant and cross-checks it against the route
/// manifest in both directions.
///
/// `/api/v1/write` is why `/api/v1/` cannot be a bare prefix test (issue
/// #471 M2): it is remote-write **ingest**, not a query surface, and a
/// query-shaped JSON error envelope would be wrong on it.
pub(crate) const DEADLINE_PUSH_PATHS: &[&str] = &[
    "/v1/logs",
    "/v1/metrics",
    "/v1/traces",
    "/v1development/profiles",
    "/api/v1/write",
    "/loki/api/v1/push",
    "/api/v2/spans",
    "/tempo/spans",
    "/push.v1.PusherService/Push",
    "/ingest",
    "/pyroscope/ingest",
    "/api/profiles/v1/ingest",
];

/// Issue #821: the profiles Connect paths, named one by one (#823 adds
/// `SelectMergeStacktraces`'s two, #824 `SelectSeries`'s two, #827
/// `Diff`'s two, #825 `SelectHeatmap`'s two, #828 `SelectMergeProfile`'s
/// two, #830 the settings service's six, `GetProfileStats`' and
/// `AnalyzeQuery`'s two each, and the two unimplemented services' four
/// `{name}` templates, one segment, #831 the ad hoc service's eight). They
/// answer a deadline with the reference's Connect error; another path under
/// either service prefix keeps the class it had. Source-scanned by
/// `tests/deadline_partition.rs` and compared with the route manifest.
pub(crate) const DEADLINE_CONNECT_PATHS: &[&str] = &[
    "/querier.v1.QuerierService/ProfileTypes",
    "/querier.v1.QuerierService/LabelNames",
    "/querier.v1.QuerierService/LabelValues",
    "/querier.v1.QuerierService/Series",
    "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
    "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
    "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
    "/api/profiles/v1/querier.v1.QuerierService/Series",
    "/querier.v1.QuerierService/SelectMergeStacktraces",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
    "/querier.v1.QuerierService/SelectSeries",
    "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
    "/querier.v1.QuerierService/Diff",
    "/api/profiles/v1/querier.v1.QuerierService/Diff",
    "/querier.v1.QuerierService/SelectHeatmap",
    "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
    "/querier.v1.QuerierService/SelectMergeProfile",
    "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
    "/settings.v1.SettingsService/Get",
    "/api/profiles/v1/settings.v1.SettingsService/Get",
    "/settings.v1.SettingsService/Set",
    "/api/profiles/v1/settings.v1.SettingsService/Set",
    "/settings.v1.SettingsService/Delete",
    "/api/profiles/v1/settings.v1.SettingsService/Delete",
    "/querier.v1.QuerierService/GetProfileStats",
    "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
    "/querier.v1.QuerierService/AnalyzeQuery",
    "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
    "/settings.v1.RecordingRulesService/{name}",
    "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
    "/vcs.v1.VCSService/{name}",
    "/api/profiles/v1/vcs.v1.VCSService/{name}",
    "/adhocprofiles.v1.AdHocProfileService/Upload",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
    "/adhocprofiles.v1.AdHocProfileService/Get",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
    "/adhocprofiles.v1.AdHocProfileService/List",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
    "/adhocprofiles.v1.AdHocProfileService/Diff",
    "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
];

/// Issue #816: the four OTLP gRPC export paths. They answer a deadline
/// with a trailers-only `DEADLINE_EXCEEDED` ([`DeadlineClass::Grpc`]).
/// Source-scanned by `tests/deadline_partition.rs` and compared with the
/// route manifest.
pub(crate) const DEADLINE_GRPC_PATHS: &[&str] = &[
    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
    "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
];

/// Issue #821: the profiles `GET` routes, `{name}` one path segment (#823
/// adds `/merge`, #824 `/select_series`, #828 `/export`, #829 the three
/// render routes and their compat paths, #830 `/stats`, #832 the compat
/// paths under `/api/profiles/v1`).
/// They answer a deadline as the reference's HTTP read handlers answer one
/// ([`DeadlineClass::ProfilesHttp`]). Source-scanned like
/// [`DEADLINE_CONNECT_PATHS`].
pub(crate) const DEADLINE_PROFILES_HTTP_PATHS: &[&str] = &[
    "/api/profiles/v1/types",
    "/api/profiles/v1/labels",
    "/api/profiles/v1/label/{name}/values",
    "/api/profiles/v1/series",
    "/api/profiles/v1/merge",
    "/api/profiles/v1/select_series",
    "/api/profiles/v1/export",
    "/api/profiles/v1/render",
    "/api/profiles/v1/render-diff",
    "/api/profiles/v1/label-values",
    "/pyroscope/render",
    "/pyroscope/render-diff",
    "/pyroscope/label-values",
    "/api/profiles/v1/stats",
    "/api/profiles/v1/pyroscope/render",
    "/api/profiles/v1/pyroscope/render-diff",
    "/api/profiles/v1/pyroscope/label-values",
];

/// `path` matches `template`, whose one `{name}` is a non-empty segment.
fn matches_template(template: &str, path: &str) -> bool {
    match template.split_once("{name}") {
        None => template == path,
        Some((head, tail)) => path
            .strip_prefix(head)
            .and_then(|rest| rest.strip_suffix(tail))
            .is_some_and(|name| !name.is_empty() && !name.contains('/')),
    }
}

/// How a request-deadline breach is answered on a given path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadlineClass {
    /// `503` + the three-field JSON error envelope (`prom_api`'s).
    PromApiEnvelope,
    /// The bare `408`: status only, no headers, empty body — byte-identical
    /// to what `tower_http`'s `Timeout` built before issue #471 M2
    /// (`tower-http-0.6.11/src/timeout/service.rs:144-146`:
    /// `Response::new(B::default())` plus a status, nothing else).
    Bare,
    /// The bare `503` of the push routes (issue #1107): status only, as
    /// [`Self::Bare`] is.
    Push,
    /// `504` + the Connect `deadline_exceeded` body (issue #821): the
    /// reference's answer on the profiles Connect paths.
    Connect,
    /// `200` + a trailers-only `DEADLINE_EXCEEDED` (issue #816): the OTLP
    /// gRPC export paths, where the exporter retries that code and reads a
    /// bare `408` as `UNKNOWN`, which it does not retry.
    Grpc,
    /// `504` + the same body with a trailing newline and
    /// `X-Content-Type-Options: nosniff` (issue #821): the reference's HTTP
    /// read handlers write a deadline through `httputil.Error`
    /// (`pkg/querier/http.go:50,59`), which answers `504` with its deadline
    /// message (`pkg/util/http/error.go:80-82`) through `ErrorWithStatus`
    /// (`:44-58`), a `json.Encoder` that ends the body with `\n`.
    ProfilesHttp,
}

/// A response with `status`, no headers and an empty body.
fn status_only(status: StatusCode) -> Response<Body> {
    let mut res = Response::new(Body::default());
    *res.status_mut() = status;
    res
}

/// Total over the `/api/v1/` prefix by construction (issue #471 M2): a
/// query route added later cannot land on the wrong side, and the only way
/// to get a bare answer under that prefix is to be named in
/// [`DEADLINE_PUSH_PATHS`]. Everything outside `/api/v1/` other than the
/// paths named in [`DEADLINE_PUSH_PATHS`], [`DEADLINE_GRPC_PATHS`],
/// [`DEADLINE_CONNECT_PATHS`] and [`DEADLINE_PROFILES_HTTP_PATHS`] — the
/// LogQL and TraceQL query surfaces and their compat aliases, the ops
/// routes — is [`DeadlineClass::Bare`] by construction; those surfaces
/// write bare `text/plain` error bodies by decision (issue #264) and must
/// stay byte-identical.
///
/// Cheap: one `starts_with` plus at most `DEADLINE_PUSH_PATHS.len()`
/// string compares, no allocation.
pub(crate) fn deadline_class(path: &str) -> DeadlineClass {
    if DEADLINE_GRPC_PATHS.contains(&path) {
        return DeadlineClass::Grpc;
    }
    if DEADLINE_CONNECT_PATHS
        .iter()
        .any(|t| matches_template(t, path))
    {
        return DeadlineClass::Connect;
    }
    if DEADLINE_PROFILES_HTTP_PATHS
        .iter()
        .any(|t| matches_template(t, path))
    {
        return DeadlineClass::ProfilesHttp;
    }
    if DEADLINE_PUSH_PATHS.contains(&path) {
        return DeadlineClass::Push;
    }
    if path.starts_with("/api/v1/") {
        DeadlineClass::PromApiEnvelope
    } else {
        DeadlineClass::Bare
    }
}

/// The hard per-request deadline for data-plane routes plus `/config` and
/// `/buildinfo` — never `/ready`/`/metrics` (amendment F2, applied by
/// `app::build_router`'s composition, not by this function). The same
/// `PULSUS_QUERY_TIMEOUT` also drives ClickHouse's `max_execution_time`, so
/// client and server never split-brain on which side gives up first.
///
/// Issue #471 M2 replaced the `tower_http::timeout` layer this server
/// used before with
/// [`RequestDeadlineLayer`]. The third-party layer answered every path a
/// bare `408` with an empty body and no `Content-Type`, which falls outside
/// the status set a client parses a body for, so a slow query rendered as
/// an error box with nothing in it. The replacement answers by path
/// ([`deadline_class`]): the PromQL query surface `503` + the JSON envelope,
/// a push a bare `503`, the LogQL and TraceQL query surfaces the
/// byte-identical bare `408` — a **path test**, not a router-structural
/// change: applying a layer to `prom_api::router()` alone would leave this
/// one still wrapping those routes at the same duration, so two deadlines
/// would race and the observed status would be nondeterministic.
///
/// The call expression in `app::build_router` is unchanged; only this
/// function's return type moves.
pub(crate) fn timeout_layer(config: &Config) -> RequestDeadlineLayer {
    RequestDeadlineLayer {
        timeout: config.query_timeout.0,
    }
}

/// [`tower::Layer`] for [`RequestDeadline`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestDeadlineLayer {
    timeout: Duration,
}

impl<S> tower::Layer<S> for RequestDeadlineLayer {
    type Service = RequestDeadline<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RequestDeadline {
            inner,
            timeout: self.timeout,
        }
    }
}

/// Issue #917: when a request's server deadline passes, in unix
/// milliseconds: set by [`RequestDeadline`] as the request enters, before
/// its body is read, so a handler's expiry is fixed at entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestDeadlineAt(pub(crate) i64);

/// The per-request deadline service (issue #471 M2).
#[derive(Debug, Clone)]
pub(crate) struct RequestDeadline<S> {
    inner: S,
    timeout: Duration,
}

impl<S> tower::Service<Request<Body>> for RequestDeadline<S>
where
    S: tower::Service<Request<Body>, Response = Response<Body>, Error = std::convert::Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<Body>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: Request<Body>) -> Self::Future {
        let class = deadline_class(req.uri().path());
        let timeout = self.timeout;
        // Issue #917: the deadline as the request enters, before its body is
        // read, for a handler's expiry.
        let entered_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        req.extensions_mut().insert(RequestDeadlineAt(
            entered_ms.saturating_add(i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX)),
        ));
        // The standard tower ready-service swap: `poll_ready` was called
        // on `self.inner`, so the readiness belongs to *that* value and the
        // clone must be the one left behind, never the one driven.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let call = inner.call(req);
        Box::pin(async move {
            let mut call = Box::pin(call);
            let mut sleep = Box::pin(tokio::time::sleep(timeout));
            std::future::poll_fn(move |cx| {
                // **The deadline is polled BEFORE the inner service, and
                // the order is load-bearing.** All four
                // `PULSUS_QUERY_TIMEOUT`-fed clocks carry the same
                // duration — this layer, the ClickHouse stream deadline,
                // the pool-permit wait and ClickHouse's own
                // `max_execution_time` — so at the deadline the inner
                // future is often ready with its OWN timeout error in the
                // same timer tick. Whichever is polled first wins.
                //
                // `tower_http`'s `Timeout` polled its sleep first
                // (`tower-http-0.6.11/src/timeout/service.rs:143-147`),
                // so this layer's answer won those ties before issue
                // #471. Using `tokio::time::timeout` here instead — which
                // polls the value first — flipped that, and it was
                // measured doing so: a stalled `/api/logs/v1/labels`
                // answered `504` + `clickhouse: timeout: query_stream
                // exceeded 3s` where it had answered the bare `408`. The
                // LogQL and TraceQL surfaces must stay byte-identical
                // (issue #264), so the ordering is reproduced exactly.
                //
                // Pinned deterministically by
                // `tests::the_deadline_wins_a_tie_against_an_inner_timeout_of_the_same_duration`:
                // invert these two polls and it fails `left: 504, right:
                // 408`, every run.
                if sleep.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(Ok(match class {
                        DeadlineClass::PromApiEnvelope => {
                            crate::prom_api::deadline_response(timeout)
                        }
                        DeadlineClass::Connect => crate::profiles_api::connect::deadline_response(),
                        DeadlineClass::ProfilesHttp => {
                            crate::profiles_api::connect::http_deadline_response()
                        }
                        DeadlineClass::Grpc => crate::grpc::deadline_response(),
                        DeadlineClass::Bare => status_only(StatusCode::REQUEST_TIMEOUT),
                        DeadlineClass::Push => status_only(StatusCode::SERVICE_UNAVAILABLE),
                    }));
                }
                call.as_mut().poll(cx)
            })
            .await
        })
    }
}

/// HTTP Basic auth wrapping the data-plane + `/config`/`/buildinfo` group
/// only (amendment F1, applied by `app::build_router`) — `None` unless both
/// `PULSUS_AUTH_USER` and `PULSUS_AUTH_PASSWORD` are set. Built on
/// `ValidateRequestHeaderLayer::custom` rather than tower-http's own
/// `::basic` constructor, which has been deprecated since tower-http 0.6.7.
pub(crate) fn auth_layer(config: &Config) -> Option<ValidateRequestHeaderLayer<BasicAuth>> {
    Some(ValidateRequestHeaderLayer::custom(BasicAuth {
        expected: expected_login(config)?,
        json: false,
    }))
}

/// The `Authorization` value of the configured login; `None` when none is
/// configured.
fn expected_login(config: &Config) -> Option<String> {
    let user = config.auth_user.as_deref()?;
    let password = config.auth_password.as_ref()?;
    let credentials = format!("{user}:{}", password.expose());
    Some(format!("Basic {}", base64_encode(credentials.as_bytes())))
}

/// Issue #1043: what [`auth_layer`] answers a request with `headers`, for a
/// router that has to answer a wrong method first; `None` lets it pass.
pub(crate) fn login_refusal(
    config: &Config,
    headers: &axum::http::HeaderMap,
) -> Option<Response<Body>> {
    refuse_other_login(&expected_login(config)?, headers)
}

/// `401` unless `headers` carry exactly the `expected` login.
fn refuse_other_login(expected: &str, headers: &axum::http::HeaderMap) -> Option<Response<Body>> {
    let matches = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == expected);
    if matches {
        return None;
    }
    let mut refusal = Response::new(Body::from("unauthorized"));
    *refusal.status_mut() = StatusCode::UNAUTHORIZED;
    refusal
        .headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Basic"));
    Some(refusal)
}

/// HTTP Basic auth for the admin UI (issue #746): the pair
/// `PULSUS_ADMIN_USER` / `PULSUS_ADMIN_PASSWORD`, each half `admin` unless
/// set (`Config::admin_pair`). `json` selects
/// the JSON `401` body the admin API answers with.
pub(crate) fn admin_auth_layer(
    config: &Config,
    json: bool,
) -> ValidateRequestHeaderLayer<BasicAuth> {
    let (user, password) = config.admin_pair();
    let credentials = format!("{user}:{password}");
    let expected = format!("Basic {}", base64_encode(credentials.as_bytes()));
    ValidateRequestHeaderLayer::custom(BasicAuth { expected, json })
}

/// Validates the `Authorization` header against a precomputed `Basic
/// <base64>` value computed once at layer-build time. A plain string
/// comparison (not constant-time) is judged acceptable for this
/// operator-facing M0 auth gate; hardening against timing side-channels is
/// out of scope here.
#[derive(Clone)]
pub(crate) struct BasicAuth {
    expected: String,
    /// The refusal's body: `{"errors":[…]}` as `application/json` when
    /// set (the admin API), the plain `unauthorized` otherwise.
    json: bool,
}

impl<B> ValidateRequest<B> for BasicAuth {
    type ResponseBody = Body;

    fn validate(&mut self, request: &mut Request<B>) -> Result<(), Response<Self::ResponseBody>> {
        let Some(mut refusal) = refuse_other_login(&self.expected, request.headers()) else {
            return Ok(());
        };
        // Issue #816: a gRPC export is refused as a gRPC server refuses it.
        // A client that decodes the body before the HTTP status (tonic)
        // would read this `401`'s text body as a broken frame.
        if DEADLINE_GRPC_PATHS.contains(&request.uri().path()) {
            return Err(crate::grpc::unauthenticated_response());
        }
        if self.json {
            *refusal.body_mut() =
                Body::from(r#"{"errors":[{"field":null,"message":"unauthorized"}]}"#);
            refusal.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            );
        }
        Err(refusal)
    }
}

/// Minimal RFC 4648 standard base64 encoder (with padding), used only to
/// build the expected `Authorization: Basic <...>` value at startup.
/// Hand-rolled to avoid a new dependency: tower-http's own basic-auth
/// helper pulls in the `base64` crate transitively but does not re-export
/// it. `pub(crate)` so `app`'s full-router auth-matrix test can compute the
/// same expected header value without duplicating this logic.
pub(crate) fn base64_encode(input: &[u8]) -> String {
    const CHARS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0];
        let b1 = chunk.get(1).copied();
        let b2 = chunk.get(2).copied();
        let bits =
            (u32::from(b0) << 16) | (u32::from(b1.unwrap_or(0)) << 8) | u32::from(b2.unwrap_or(0));
        out.push(CHARS[((bits >> 18) & 0x3F) as usize] as char);
        out.push(CHARS[((bits >> 12) & 0x3F) as usize] as char);
        out.push(if b1.is_some() {
            CHARS[((bits >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if b2.is_some() {
            CHARS[(bits & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Issue #914: what `X-Pulsus-Explain` asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExplainMode {
    /// No explain.
    Off,
    /// `1`: the answer and its explain object.
    On,
    /// `only`: the statements the request would send, none sent.
    Only,
}

/// Issue #914: the request's [`ExplainMode`]: `Only` when any
/// `X-Pulsus-Explain` value is exactly `only`, else `On` when the first is
/// exactly `1`, else `Off`.
pub(crate) fn explain_mode(headers: &axum::http::HeaderMap) -> ExplainMode {
    const NAME: &str = "x-pulsus-explain";
    if headers
        .get_all(NAME)
        .iter()
        .any(|v| v.as_bytes() == b"only")
    {
        return ExplainMode::Only;
    }
    match headers.get(NAME) {
        Some(v) if v.as_bytes() == b"1" => ExplainMode::On,
        _ => ExplainMode::Off,
    }
}

/// Issue #914: how a route listed for `X-Pulsus-Explain: only` withholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Withholding {
    /// The handler builds the answer itself (part 1).
    Handler,
    /// The surface's `with_engine` withholds and `crate::explain_only::answer`
    /// answers; the name is the route's stage name.
    Engine(&'static str),
}

/// Issue #914: one listed route: its pattern, its method, how it withholds.
pub(crate) type ExplainOnlyRoute = (&'static str, axum::http::Method, Withholding);

/// Issue #914: each surface's listed routes.
const EXPLAIN_ONLY_SURFACES: [&[ExplainOnlyRoute]; 4] = [
    crate::prom_api::EXPLAIN_ONLY_ROUTES,
    crate::logs_api::EXPLAIN_ONLY_ROUTES,
    crate::traces_api::EXPLAIN_ONLY_ROUTES,
    crate::profiles_api::EXPLAIN_ONLY_ROUTES,
];

/// Issue #914: how `pattern` withholds under `method`, `None` when refused.
pub(crate) fn explain_only_route(
    pattern: &str,
    method: &axum::http::Method,
) -> Option<Withholding> {
    EXPLAIN_ONLY_SURFACES
        .iter()
        .flat_map(|s| s.iter())
        .find(|(p, m, _)| *p == pattern && m == method)
        .map(|(_, _, w)| *w)
}

/// Issue #914: the `400` of `X-Pulsus-Explain: only` on a route that does
/// not answer it.
pub(crate) fn explain_only_refusal(
    pattern: Option<&axum::extract::MatchedPath>,
    uri: &axum::http::Uri,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let route = pattern.map_or(uri.path(), axum::extract::MatchedPath::as_str);
    let body = format!("X-Pulsus-Explain: only is not supported on {route}");
    (StatusCode::BAD_REQUEST, body).into_response()
}

/// Issue #914: refuses `X-Pulsus-Explain: only` with `400` on every route
/// [`explain_only_route`] does not list, and answers a route whose engine
/// withholds through [`crate::explain_only::answer`]. A route layer: it
/// runs after routing, so it reads the matched route pattern, and inside
/// the authentication of the router it is installed on.
pub(crate) async fn explain_only_gate(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if explain_mode(req.headers()) == ExplainMode::Only {
        let pattern = req.extensions().get::<axum::extract::MatchedPath>();
        match pattern.and_then(|pattern| explain_only_route(pattern.as_str(), req.method())) {
            None => return explain_only_refusal(pattern, req.uri()),
            Some(Withholding::Handler) => {}
            Some(Withholding::Engine(name)) => {
                return crate::explain_only::answer(name, next.run(req)).await;
            }
        }
    }
    next.run(req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulsus_config::Secret;

    #[test]
    fn base64_encode_matches_the_rfc_7617_worked_example() {
        assert_eq!(
            base64_encode(b"Aladdin:open sesame"),
            "QWxhZGRpbjpvcGVuIHNlc2FtZQ=="
        );
    }

    #[test]
    fn base64_encode_pads_single_and_double_byte_remainders() {
        assert_eq!(base64_encode(b"a"), "YQ==");
        assert_eq!(base64_encode(b"ab"), "YWI=");
        assert_eq!(base64_encode(b"abc"), "YWJj");
    }

    #[test]
    fn auth_layer_is_none_when_neither_credential_is_set() {
        assert!(auth_layer(&Config::default()).is_none());
    }

    #[test]
    fn auth_layer_is_none_when_only_the_user_is_set() {
        let cfg = Config {
            auth_user: Some("alice".to_string()),
            ..Config::default()
        };
        assert!(auth_layer(&cfg).is_none());
    }

    #[test]
    fn auth_layer_is_some_when_both_credentials_are_set() {
        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        };
        assert!(auth_layer(&cfg).is_some());
    }

    #[test]
    fn cors_layer_accepts_the_wildcard_default() {
        assert!(cors_layer(&Config::default()).is_ok());
    }

    #[test]
    fn cors_layer_accepts_a_concrete_origin() {
        let cfg = Config {
            cors_origin: "https://example.com".to_string(),
            ..Config::default()
        };
        assert!(cors_layer(&cfg).is_ok());
    }

    #[test]
    fn cors_layer_rejects_an_invalid_header_value() {
        let cfg = Config {
            cors_origin: "not\na valid header value".to_string(),
            ..Config::default()
        };
        let err = cors_layer(&cfg).expect_err("newline is not a valid HeaderValue byte");
        assert!(matches!(err, ServeError::InvalidCorsOrigin(_)));
    }

    /// Issue #471 M2: `RequestDeadlineLayer` is ours, so the configured
    /// duration is directly assertable. Before M2 this test could only
    /// prove the builder constructed, because `tower_http`'s layer did not
    /// expose its duration.
    #[test]
    fn timeout_layer_uses_the_configured_query_timeout() {
        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(std::time::Duration::from_millis(1)),
            ..Config::default()
        };
        // `RequestDeadlineLayer`'s field is private to this module and
        // `mod tests` is its child, so the wiring is read directly rather
        // than through an accessor that production would never call.
        assert_eq!(
            timeout_layer(&cfg).timeout,
            std::time::Duration::from_millis(1)
        );
    }

    /// Issue #471 M2, criterion 4. The partition over concrete paths — the
    /// twelve mounted PromQL query routes get the envelope, the push routes
    /// a bare `503`, and the other query surfaces keep the bare `408`.
    #[test]
    fn deadline_class_partitions_every_mounted_api_v1_path() {
        for path in [
            "/api/v1/query",
            "/api/v1/query_range",
            "/api/v1/labels",
            "/api/v1/label/job/values",
            "/api/v1/series",
            "/api/v1/metadata",
            "/api/v1/query_exemplars",
            "/api/v1/status/buildinfo",
            "/api/v1/status/config",
            "/api/v1/status/flags",
            "/api/v1/status/runtimeinfo",
            "/api/v1/status/tsdb",
            "/api/v1/carbon/sources",
            "/api/v1/carbon/sources/gcp-main/manifests/1",
            "/api/v1/carbon/sources/gcp-main/imports",
            "/api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1",
            "/api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1/commit",
            "/api/v1/carbon/imports/51ab6025a1e1221ed0e407e1c2dac019-1/replay",
            "/api/v1/cost/sources",
            "/api/v1/cost/sources/gcp-main/manifests/1",
            "/api/v1/cost/sources/gcp-main/imports",
            "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1",
            "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1/commit",
            "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1/replay",
        ] {
            assert_eq!(
                deadline_class(path),
                DeadlineClass::PromApiEnvelope,
                "{path} must get the PromQL error envelope"
            );
        }
        // `/api/v1/write` is the case a bare prefix test would get wrong.
        for path in DEADLINE_PUSH_PATHS {
            assert_eq!(deadline_class(path), DeadlineClass::Push, "{path}");
        }
        for path in [
            "/api/logs/v1/labels",
            "/loki/api/v1/labels",
            "/api/traces/v1/traces/x",
            "/config",
            "/buildinfo",
            "/ready",
            "/metrics",
        ] {
            assert_eq!(
                deadline_class(path),
                DeadlineClass::Bare,
                "{path} must keep the bare 408"
            );
        }
    }

    /// C6 (issue #821, #823, #824, #827, #825, #828, #829, #830, #831, #832):
    /// the thirty-six Connect paths and the four unimplemented services'
    /// methods answer a deadline as a Connect error, the seventeen `GET`
    /// paths (`{name}` as `env`) as the reference's HTTP handlers do.
    #[test]
    fn c6_the_profiles_query_paths_answer_a_connect_deadline() {
        for path in [
            "/querier.v1.QuerierService/ProfileTypes",
            "/querier.v1.QuerierService/LabelNames",
            "/querier.v1.QuerierService/LabelValues",
            "/querier.v1.QuerierService/Series",
            "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
            "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
            "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
            "/api/profiles/v1/querier.v1.QuerierService/Series",
            "/querier.v1.QuerierService/SelectMergeStacktraces",
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
            "/querier.v1.QuerierService/SelectSeries",
            "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
            "/querier.v1.QuerierService/Diff",
            "/api/profiles/v1/querier.v1.QuerierService/Diff",
            "/querier.v1.QuerierService/SelectHeatmap",
            "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
            "/querier.v1.QuerierService/SelectMergeProfile",
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
            "/settings.v1.SettingsService/Get",
            "/settings.v1.SettingsService/Set",
            "/settings.v1.SettingsService/Delete",
            "/api/profiles/v1/settings.v1.SettingsService/Get",
            "/api/profiles/v1/settings.v1.SettingsService/Set",
            "/api/profiles/v1/settings.v1.SettingsService/Delete",
            "/querier.v1.QuerierService/GetProfileStats",
            "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
            "/querier.v1.QuerierService/AnalyzeQuery",
            "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
            "/settings.v1.RecordingRulesService/ListRecordingRules",
            "/api/profiles/v1/settings.v1.RecordingRulesService/UpsertRecordingRule",
            "/vcs.v1.VCSService/GithubApp",
            "/api/profiles/v1/vcs.v1.VCSService/GetFile",
            "/adhocprofiles.v1.AdHocProfileService/Upload",
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
            "/adhocprofiles.v1.AdHocProfileService/Get",
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
            "/adhocprofiles.v1.AdHocProfileService/List",
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
            "/adhocprofiles.v1.AdHocProfileService/Diff",
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
        ] {
            assert_eq!(deadline_class(path), DeadlineClass::Connect, "{path}");
        }
        for path in [
            "/api/profiles/v1/types",
            "/api/profiles/v1/labels",
            "/api/profiles/v1/label/env/values",
            "/api/profiles/v1/series",
            "/api/profiles/v1/merge",
            "/api/profiles/v1/select_series",
            "/api/profiles/v1/export",
            "/api/profiles/v1/render",
            "/api/profiles/v1/render-diff",
            "/api/profiles/v1/label-values",
            "/pyroscope/render",
            "/pyroscope/render-diff",
            "/pyroscope/label-values",
            "/api/profiles/v1/stats",
            "/api/profiles/v1/pyroscope/render",
            "/api/profiles/v1/pyroscope/render-diff",
            "/api/profiles/v1/pyroscope/label-values",
        ] {
            assert_eq!(deadline_class(path), DeadlineClass::ProfilesHttp, "{path}");
        }
    }

    /// Issue #821 review note 1: the class names the Connect paths
    /// exactly. Another method under either service prefix, and a deeper
    /// path under the values route, keep the class they had.
    #[test]
    fn an_unrelated_path_under_a_profiles_prefix_keeps_its_class() {
        for path in [
            "/querier.v1.QuerierService/LabelNamesX",
            "/api/profiles/v1/querier.v1.QuerierService/",
            "/api/profiles/v1/render/x",
            "/api/profiles/v1/label/a/b/values",
            "/api/profiles/v1/label//values",
            "/settings.v1.SettingsService/GetX",
            "/vcs.v1.VCSService/",
            "/vcs.v1.VCSService/a/b",
        ] {
            assert_eq!(deadline_class(path), DeadlineClass::Bare, "{path}");
        }
    }

    /// C6: a stalled Connect call answers `504` with the reference's
    /// Connect body.
    #[tokio::test]
    async fn c6_a_stalled_connect_call_answers_the_deadline_body() {
        use axum::body::Body;
        use axum::routing::post;
        use std::time::Duration;
        use tower::ServiceExt;

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(1)),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route(
                "/querier.v1.QuerierService/LabelNames",
                post(std::future::pending::<&'static str>),
            )
            .layer(timeout_layer(&cfg));
        let request = Request::builder()
            .method("POST")
            .uri("/querier.v1.QuerierService/LabelNames")
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            concat!(
                r#"{"code":"deadline_exceeded","message":"request timed out, decrease the "#,
                r#"duration of the request or add more label matchers (prefer exact match "#,
                r#"over regex match) to reduce the amount of data processed"}"#
            )
        );
    }

    /// Issue #816: a stalled OTLP gRPC export answers `DEADLINE_EXCEEDED`,
    /// which the exporter retries, not the bare `408` it reads as `UNKNOWN`.
    #[tokio::test]
    async fn a_stalled_grpc_export_answers_deadline_exceeded() {
        use axum::body::Body;
        use axum::routing::post;
        use std::time::Duration;
        use tower::ServiceExt;

        const PATH: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";
        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(1)),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route(PATH, post(std::future::pending::<&'static str>))
            .layer(timeout_layer(&cfg));
        let request = Request::builder()
            .method("POST")
            .uri(PATH)
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        let header = |name: &str| {
            res.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(header("content-type").as_deref(), Some("application/grpc"));
        assert_eq!(header("grpc-status").as_deref(), Some("4"));
        assert_eq!(header("grpc-message").as_deref(), Some("deadline exceeded"));
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(body.is_empty(), "{body:?}");
    }

    /// Issue #821: a stalled profiles `GET` route answers `504` with the
    /// reference's HTTP handler body: `nosniff` and a trailing newline.
    #[tokio::test]
    async fn a_stalled_profiles_get_route_answers_the_http_deadline_body() {
        use axum::body::Body;
        use axum::routing::get;
        use std::time::Duration;
        use tower::ServiceExt;

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(1)),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route(
                "/api/profiles/v1/label/{name}/values",
                get(std::future::pending::<&'static str>),
            )
            .layer(timeout_layer(&cfg));
        let request = Request::builder()
            .uri("/api/profiles/v1/label/env/values")
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::GATEWAY_TIMEOUT);
        let header_value = |name| res.headers().get(name).and_then(|v| v.to_str().ok());
        assert_eq!(header_value(header::CONTENT_TYPE), Some("application/json"));
        assert_eq!(
            header_value(header::X_CONTENT_TYPE_OPTIONS),
            Some("nosniff")
        );
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(body.to_vec()).unwrap(),
            concat!(
                r#"{"code":"deadline_exceeded","message":"request timed out, decrease the "#,
                r#"duration of the request or add more label matchers (prefer exact match "#,
                r#"over regex match) to reduce the amount of data processed"}"#,
                "\n"
            )
        );
    }

    #[tokio::test]
    async fn cors_layer_echoes_the_configured_origin_header() {
        use axum::body::Body;
        use axum::routing::get;
        use tower::ServiceExt;

        let cfg = Config {
            cors_origin: "https://example.com".to_string(),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route("/x", get(|| async { "ok" }))
            .layer(cors_layer(&cfg).unwrap());
        let request = Request::builder()
            .uri("/x")
            .header(header::ORIGIN, "https://example.com")
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "https://example.com"
        );
    }

    /// Issue #471 M2 renamed this from
    /// `timeout_layer_returns_408_for_a_handler_slower_than_the_deadline`.
    /// The old name asserted a contract that is no longer universal: the
    /// route here is `/slow`, which is not under `/api/v1/`, so it keeps
    /// the bare `408` — and the test stayed green through a change that
    /// made its name false. The name now says which class it holds for,
    /// and its sibling below covers the other class.
    #[tokio::test]
    async fn the_deadline_returns_the_bare_408_on_a_path_outside_the_prom_surface() {
        use axum::body::Body;
        use axum::routing::get;
        use std::time::Duration;
        use tower::ServiceExt;

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(20)),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route(
                "/slow",
                get(|| async {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    "too slow"
                }),
            )
            .layer(timeout_layer(&cfg));
        let request = Request::builder().uri("/slow").body(Body::empty()).unwrap();
        let res = router.oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::REQUEST_TIMEOUT);
    }

    /// Issue #471 M2, criterion 5. The two classes, driven through a real
    /// router of never-completing handlers.
    ///
    /// At 50 ms the two duration renderings coincide, so this test alone
    /// would not catch `HumanDuration`'s `Display` being used — that is
    /// what `error::tests::deadline_producer_messages_are_the_two_pinned_literals`
    /// carries, with its discriminating `120s` case.
    #[tokio::test]
    async fn the_deadline_answers_the_prom_surface_with_the_error_envelope() {
        use axum::body::Body;
        use axum::routing::{get, post};
        use std::time::Duration;
        use tower::ServiceExt;

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(50)),
            ..Config::default()
        };
        fn router(cfg: &Config) -> axum::Router {
            axum::Router::new()
                .route("/api/v1/query", get(std::future::pending::<&'static str>))
                .route(
                    "/api/v1/status/tsdb",
                    get(std::future::pending::<&'static str>),
                )
                .route("/api/v1/write", post(std::future::pending::<&'static str>))
                .route(
                    "/api/logs/v1/labels",
                    get(std::future::pending::<&'static str>),
                )
                .layer(timeout_layer(cfg))
        }

        async fn drive(cfg: &Config, method: &str, uri: &str) -> Response<Body> {
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            router(cfg).oneshot(request).await.unwrap()
        }

        let envelope = concat!(
            r#"{"status":"error","errorType":"timeout","#,
            r#""error":"request exceeded the server deadline of 50ms (PULSUS_QUERY_TIMEOUT)"}"#
        );

        for path in ["/api/v1/query", "/api/v1/status/tsdb"] {
            let res = drive(&cfg, "GET", path).await;
            assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE, "{path}");
            assert_eq!(
                res.headers().get(header::CONTENT_TYPE).unwrap(),
                "application/json",
                "{path}"
            );
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            // `/api/v1/status/tsdb` gets the IDENTICAL body — this is what
            // pins the message saying *request*, not *query*.
            assert_eq!(String::from_utf8_lossy(&body), envelope, "{path}");
        }

        for (method, path, want) in [
            ("POST", "/api/v1/write", StatusCode::SERVICE_UNAVAILABLE),
            ("GET", "/api/logs/v1/labels", StatusCode::REQUEST_TIMEOUT),
        ] {
            let res = drive(&cfg, method, path).await;
            assert_eq!(res.status(), want, "{path}");
            // Byte-identical to what the pre-#471 `tower_http` layer
            // produced through the same router: the layer itself sets no
            // headers (`Response::new(B::default())` plus a status), and
            // axum's routing adds `content-length: 0` on top — measured
            // identical for both layers. The load-bearing half is the
            // ABSENCE of `Content-Type`, which is what kept this response
            // out of the set a client parses a body for.
            assert_eq!(
                res.headers()
                    .iter()
                    .map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap().to_string()))
                    .collect::<Vec<_>>(),
                vec![("content-length".to_string(), "0".to_string())],
                "{path}: the bare answer's header set"
            );
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            assert!(body.is_empty(), "{path}: a bare answer has an empty body");
        }
    }

    /// Issue #471 M2, review round 1. **The timer-first poll order in
    /// [`RequestDeadline::call`] is a compatibility contract, and this is
    /// the check that stops a refactor silently restoring value-first
    /// ordering** (which is what `tokio::time::timeout` does, and what
    /// the first draft of that function used).
    ///
    /// **Why it is deterministic without a stalled backend.** The race is
    /// between two timers *inside this process*. Both are armed in the
    /// same first poll — the layer's `sleep`, then the handler's when the
    /// inner service first runs — and both carry the same duration,
    /// because in production every `PULSUS_QUERY_TIMEOUT`-fed clock does.
    /// Under a paused clock, advancing by exactly that duration makes
    /// both ready in one tick, so the poll order alone decides the
    /// answer. Measured, with the polls inverted: `504` carrying the
    /// handler's own `inner deadline` body, where the bare `408` is
    /// required.
    ///
    /// Both classes are driven, because one tie decides both: the LogQL
    /// path must stay byte-identical (issue #264) and the PromQL path
    /// must answer its own envelope — neither may leak the inner error.
    ///
    /// The live `prom_deadline_live` leg observes the same property
    /// against a real stalled backend, but only wins the race about half
    /// the time; **this test is the deterministic one.**
    /// Issue #917: the server deadline a handler reads is the one set when
    /// the request entered: a handler that starts 66 ms late, as one whose
    /// POST body arrives late does, still reads entry + 150 ms.
    #[tokio::test]
    async fn the_server_deadline_is_fixed_when_the_request_enters() {
        use axum::body::Body;
        use axum::routing::get;
        use std::time::Duration;
        use tower::ServiceExt;

        async fn read_late(at: Option<axum::Extension<RequestDeadlineAt>>) -> String {
            tokio::time::sleep(Duration::from_millis(66)).await;
            at.map_or_else(|| "none".to_string(), |a| a.0.0.to_string())
        }
        let wall = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as i64)
        };
        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(150)),
            ..Config::default()
        };
        let router: axum::Router = axum::Router::new()
            .route("/api/v1/query", get(read_late))
            .layer(timeout_layer(&cfg));
        let before = wall();
        let res = router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/query")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let after = wall();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body).to_string();
        assert_ne!(text, "none", "no deadline reached the handler");
        let at: i64 = text.parse().expect("a deadline");
        assert!(
            before + 150 <= at && at + 66 <= after + 150,
            "the deadline {at} was not set at entry: entry window {before}..{after}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_deadline_wins_a_tie_against_an_inner_timeout_of_the_same_duration() {
        use axum::body::Body;
        use axum::routing::get;
        use std::time::Duration;
        use tower::ServiceExt;

        const DEADLINE: Duration = Duration::from_secs(3);

        /// A handler whose OWN deadline is the layer's duration, and whose
        /// expiry is shaped like the ones production really produces — a
        /// `504` carrying a body naming the layer beneath.
        async fn inner_deadline() -> Response<Body> {
            tokio::time::sleep(DEADLINE).await;
            let mut res = Response::new(Body::from("inner deadline"));
            *res.status_mut() = StatusCode::GATEWAY_TIMEOUT;
            res
        }

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(DEADLINE),
            ..Config::default()
        };

        let prom_envelope = concat!(
            r#"{"status":"error","errorType":"timeout","#,
            r#""error":"request exceeded the server deadline of 3s (PULSUS_QUERY_TIMEOUT)"}"#
        );
        for (path, want_status, want_body) in [
            ("/api/logs/v1/labels", StatusCode::REQUEST_TIMEOUT, ""),
            (
                "/api/v1/query",
                StatusCode::SERVICE_UNAVAILABLE,
                prom_envelope,
            ),
        ] {
            let router: axum::Router = axum::Router::new()
                .route("/api/logs/v1/labels", get(inner_deadline))
                .route("/api/v1/query", get(inner_deadline))
                .layer(timeout_layer(&cfg));
            let request = Request::builder().uri(path).body(Body::empty()).unwrap();
            let mut call = Box::pin(router.oneshot(request));

            // The first poll arms BOTH timers. `poll!` rather than
            // `.await` so the paused clock cannot auto-advance before
            // they are armed — the same trap that made the
            // strictly-shorter guard test unable to fail.
            assert!(
                futures::poll!(call.as_mut()).is_pending(),
                "{path}: the first poll must arm both timers"
            );
            tokio::time::advance(DEADLINE).await;

            let res = call.await.expect("the inner service is infallible");
            assert_eq!(
                res.status(),
                want_status,
                "{path}: the inner timeout won the tie, so the poll order has been inverted"
            );
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .expect("body");
            assert_eq!(String::from_utf8_lossy(&body), want_body, "{path}");
        }
    }

    /// G1's and G2's body: 944,438 bytes of small JSON objects.
    fn gzip_test_body() -> String {
        (0..40_000)
            .map(|i: u64| format!("{{\"t\":{i},\"v\":\"{}\"}}", i * 7919 % 100_000))
            .collect::<Vec<_>>()
            .join(",")
    }

    /// **G1 (issue #795): responses are gzipped at level 7.** One fixed
    /// body through the product layer, an explicit level-7 layer and the
    /// default layer: the product bytes are the level-7 bytes, and not the
    /// default's.
    #[tokio::test]
    async fn responses_are_gzipped_at_level_seven() {
        use axum::body::{Body, to_bytes};
        use axum::routing::get;
        use tower::ServiceExt;
        use tower_http::CompressionLevel;

        async fn gzipped(layer: CompressionLayer) -> Vec<u8> {
            let body = gzip_test_body();
            let router: axum::Router = axum::Router::new()
                .route("/x", get(move || async move { body }))
                .layer(layer);
            let request = Request::builder()
                .uri("/x")
                .header(header::ACCEPT_ENCODING, "gzip")
                .body(Body::empty())
                .unwrap();
            let res = router.oneshot(request).await.unwrap();
            assert_eq!(
                res.headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|v| v.to_str().ok()),
                Some("gzip"),
                "the response is gzip-encoded"
            );
            to_bytes(res.into_body(), usize::MAX)
                .await
                .expect("body")
                .to_vec()
        }

        let product = gzipped(compression_layer()).await;
        let level_seven =
            gzipped(CompressionLayer::new().quality(CompressionLevel::Precise(7))).await;
        let default = gzipped(CompressionLayer::new()).await;
        assert!(product == level_seven, "the product layer gzips at level 7");
        assert!(
            product != default,
            "the product layer is not the default level"
        );
    }

    /// **G2 (issue #795): gzip runs on the `zlib-rs` backend.** G1's body
    /// through `flate2` at level 7 gives `zlib-rs`'s length, not
    /// `miniz_oxide`'s.
    #[test]
    fn gzip_runs_on_the_zlib_rs_backend() {
        use std::io::Write;

        let body = gzip_test_body();
        assert_eq!(body.len(), 944_438, "G1's body");
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(7));
        encoder.write_all(body.as_bytes()).expect("write");
        let out = encoder.finish().expect("finish");
        assert_eq!(
            out.len(),
            229_359,
            "level 7 gives 229,359 bytes on zlib-rs 0.6.8 and 238,988 on miniz_oxide; \
             a zlib-rs update in Cargo.lock may move the first figure"
        );
    }

    /// U3 (issue #914): `only` anywhere among the values is `Only`; else
    /// the first value exactly `1` is `On`; anything else is `Off`.
    #[test]
    fn explain_mode_reads_the_header_values() {
        fn mode(values: &[&str]) -> ExplainMode {
            let mut headers = axum::http::HeaderMap::new();
            for value in values {
                headers.append(
                    "x-pulsus-explain",
                    HeaderValue::from_str(value).expect("value"),
                );
            }
            explain_mode(&headers)
        }
        let got = [
            mode(&[]),
            mode(&["1"]),
            mode(&["only"]),
            mode(&["0"]),
            mode(&["ONLY"]),
            mode(&["1", "only"]),
        ];
        assert_eq!(
            got,
            [
                ExplainMode::Off,
                ExplainMode::On,
                ExplainMode::Only,
                ExplainMode::Off,
                ExplainMode::Off,
                ExplainMode::Only,
            ]
        );
    }

    /// **A6 (issue #914)**: how a pattern and method withhold.
    #[test]
    fn a_listed_route_names_how_it_withholds() {
        use axum::http::Method;
        assert_eq!(
            explain_only_route("/api/v1/labels", &Method::GET),
            Some(Withholding::Engine("labels"))
        );
        assert_eq!(
            explain_only_route("/api/v1/query", &Method::POST),
            Some(Withholding::Handler)
        );
        assert_eq!(
            explain_only_route("/api/v1/label/{name}/values", &Method::POST),
            None
        );
        assert_eq!(
            explain_only_route("/api/v1/status/tsdb", &Method::GET),
            None
        );
    }
}
