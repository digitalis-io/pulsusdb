//! Shared application state and router assembly (issue #6 architect plan +
//! the F1/F2 amendment). [`build_router`] is the single place the amended
//! composition order is encoded — see its doc comment for the exact layer
//! ordering.

use std::sync::{Arc, OnceLock};

use axum::Router;
use metrics_exporter_prometheus::PrometheusHandle;
use pulsus_clickhouse::ChPool;
use pulsus_config::Config;
use pulsus_read::LabelCache;
use serde::Serialize;
use tokio::sync::RwLock;

use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};
use crate::middleware;
use crate::ops;
use crate::serve::ServeError;
use crate::{compat, modes};

/// Shared, cheaply-`Clone`able application state handed to every handler via
/// `axum::extract::State`. `pool` starts `None` and is filled in exactly
/// once by the background reconnect loop (`serve::spawn_reconnect_loop`) —
/// `tokio::sync::RwLock` because `/ready` reads it on every probe while it
/// is written at most once per process lifetime (reads vastly dominate
/// writes). `writer`/`metric_writer`/`trace_writer` mirror the same
/// "async-filled, read constantly" shape via their own inner `OnceLock`
/// (issue #15/#27/#54 architect plans): the `WriterSink`/
/// `MetricWriterSink`/`TraceWriterSink` themselves are constructed eagerly
/// (cheap — each is just an empty slot handle), only the `LogWriter`/
/// `MetricWriter`/`TraceWriter` they wrap arrive later. `label_cache`
/// (issue #30) is the same async-filled `OnceLock` shape directly (no
/// trait-adapting sink wrapper needed — nothing implements a `LabelCache`
/// trait the way `WriterSink` implements `LogSink`): `.get()` is `None`
/// until the reconnect loop constructs it, and permanently `None` in
/// writer-only mode (the loop never fills it there). `started_at` (issue #32)
/// is set exactly once, at process startup, before the router is even
/// built — unlike `pool`/`writer`/`label_cache` it needs no
/// `RwLock`/`OnceLock` indirection, since its value is known and fixed
/// from the very first instant `AppState` exists.
#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) pool: Arc<RwLock<Option<Arc<ChPool>>>>,
    /// Issue #497: the retention the database states, read at startup and
    /// set before `pool` publishes. `None` until then; a route that needs it
    /// answers `503`, as it does without the pool.
    pub(crate) retention_days: Arc<OnceLock<u32>>,
    pub(crate) config: Arc<Config>,
    pub(crate) metrics: PrometheusHandle,
    pub(crate) build: BuildInfo,
    pub(crate) writer: Arc<WriterSink>,
    pub(crate) metric_writer: Arc<MetricWriterSink>,
    pub(crate) trace_writer: Arc<TraceWriterSink>,
    pub(crate) profile_writer: Arc<crate::ingest::ProfileWriterSink>,
    pub(crate) label_cache: Arc<OnceLock<Arc<LabelCache>>>,
    /// Issue #18 part B: the rollup levels the database holds, refreshed
    /// every 60 s by the level loop; empty until its first discovery.
    pub(crate) rollup_levels: Arc<pulsus_read::metrics::rollup::LevelSlot>,
    /// Issue #101: the process-wide eval-concurrency permit gating the read
    /// path's one CPU-bound PromQL offload. Lives here (not in
    /// `MetricsEngine`) because the engine is rebuilt per request via
    /// `engine_for`→`chconfig::metrics_engine`, so an engine-local gate
    /// would reset every query and bound nothing.
    /// Issue #599: the clustered service graph's target, read once per
    /// process. Lives here for `eval_gate`'s reason: `engine_for` builds a
    /// `TraceEngine` per request, so an engine-local cache would read the
    /// target on every request.
    pub(crate) graph_target: pulsus_read::GraphTargetCache,
    /// Issue #778: the per-process read cache of range answers; set at startup on the
    /// reader and `all` roles when its budget is above 0 and, on glibc, the allocator took
    /// its settings. With another C library nothing is set and the cache is built.
    pub(crate) read_cache: Arc<OnceLock<Arc<pulsus_read::metrics::read_cache::ReadCache>>>,
    pub(crate) eval_gate: Arc<pulsus_read::EvalGate>,
    pub(crate) started_at: std::time::SystemTime,
    /// The live-tail runtime bundle (issue #74): the process shutdown
    /// signal every tail loop races its awaits against, plus the
    /// connection-slot semaphore. One bundled field so the ~12
    /// `AppState` constructors stay a one-line change.
    pub(crate) tail: Arc<TailRuntime>,
    /// Issue #838: this process's request counts and durations per route,
    /// rendered onto `/metrics`.
    pub(crate) request_metrics: &'static crate::request_metrics::RequestMetrics,
    /// Issue #917: the memory route for instant queries, when this process
    /// keeps a recent store (`serve::recent_store_for`); `None` sends every
    /// query to ClickHouse.
    pub(crate) recent: Option<Arc<pulsus_read::RecentRoute>>,
}

/// The live-tail runtime (issue #74): `shutdown` is the process-wide
/// `watch` signal `serve::run` fires from its graceful-shutdown future —
/// tail loops break on it BEFORE `axum::serve` waits on in-flight
/// connections, so a long-lived WebSocket can never wedge the shutdown
/// ordering. `slots` caps concurrent tail connections
/// (`reader.tail_max_connections`); a connection acquires an OWNED permit
/// pre-upgrade (`429` on exhaustion) and holds it for the socket's
/// lifetime.
pub(crate) struct TailRuntime {
    pub(crate) shutdown: tokio::sync::watch::Receiver<bool>,
    pub(crate) slots: Arc<tokio::sync::Semaphore>,
    /// Keeps `for_tests`'s never-signaled sender alive — a dropped
    /// sender reads as cancellation (`watch::Receiver::changed` errors),
    /// which would end every test tail loop instantly. `None` in
    /// production: `serve::run`'s shutdown future owns the real sender.
    _test_shutdown_tx: Option<tokio::sync::watch::Sender<bool>>,
}

impl AppState {
    /// Issue #497: the retention the database states, or `None` before the
    /// startup check has read it.
    pub(crate) fn retention_days(&self) -> Option<u32> {
        self.retention_days.get().copied()
    }
}

impl TailRuntime {
    pub(crate) fn new(
        shutdown: tokio::sync::watch::Receiver<bool>,
        max_connections: usize,
    ) -> Self {
        TailRuntime {
            shutdown,
            slots: Arc::new(tokio::sync::Semaphore::new(max_connections)),
            _test_shutdown_tx: None,
        }
    }

    /// A never-signaled shutdown channel + the default connection cap —
    /// the one-liner every `test_state()` constructor uses. `cfg(test)`:
    /// the production binary never constructs it (only in-crate unit
    /// tests do), and an ungated helper would be dead code there.
    #[cfg(test)]
    pub(crate) fn for_tests() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        TailRuntime {
            shutdown: rx,
            slots: Arc::new(tokio::sync::Semaphore::new(
                pulsus_config::Config::default().reader.tail_max_connections,
            )),
            _test_shutdown_tx: Some(tx),
        }
    }
}

/// `/buildinfo` payload (docs/api.md §7): `{"version","revision","builtAt","rustc"}`.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct BuildInfo {
    pub(crate) version: String,
    pub(crate) revision: String,
    #[serde(rename = "builtAt")]
    pub(crate) built_at: String,
    pub(crate) rustc: String,
}

impl BuildInfo {
    /// Reads the four build-time constants embedded by `build.rs`: the four
    /// `PULSUS_*` build-script env vars. `version`/`revision` default to
    /// `CARGO_PKG_VERSION`/the local git SHA for dev builds, but are
    /// overridden by the release workflow's `PULSUS_BUILD_VERSION`/
    /// `PULSUS_BUILD_REVISION` build-args (issue #23) so a published
    /// image's `/buildinfo` matches its tag and `github.sha` exactly.
    pub(crate) fn from_build_env() -> Self {
        BuildInfo {
            version: env!("PULSUS_VERSION").to_string(),
            revision: env!("PULSUS_GIT_SHA").to_string(),
            built_at: env!("PULSUS_BUILT_AT").to_string(),
            rustc: env!("PULSUS_RUSTC").to_string(),
        }
    }
}

/// Assembles the full router for one process: ops (public + authed) +
/// mounted subsystems + compat aliases, then every middleware layer in the
/// amended composition order (architect plan amendment, F1/F2):
///
/// 1. `authed` = authed ops (`/config`, `/buildinfo`) + mounted subsystems + compat aliases.
/// 2. `authed.layer(timeout).layer(auth)` — auth wraps (is outside) the
///    timeout, so an unauthenticated request never even starts the clock.
/// 3. `public ops (/ready, /metrics).merge(authed)` — public ops sit
///    outside both auth and the generic timeout entirely.
/// 4. Global layers on the merged whole, CORS outermost: trace →
///    compression → CORS (auth/timeout are never global).
/// 5. `admin::router` merged outside all of that (issue #746): its own
///    authentication, the admin pair (`admin` / `admin` unless set), and no
///    CORS layer.
pub(crate) fn build_router(state: AppState, config: &Config) -> Result<Router, ServeError> {
    let mut authed = ops::ops_authed_router().merge(modes::mount_subsystems(Router::new(), config));
    authed = compat::apply_aliases(authed, config);
    // Issue #914: `X-Pulsus-Explain: only` is refused on every route not
    // built for it, after routing and inside the authentication below.
    authed = authed.route_layer(axum::middleware::from_fn(middleware::explain_only_gate));

    // The generic per-request deadline. `/ready`/`/metrics` never pass
    // through this stack at all (amendment F2), so its timeout response —
    // chosen by the path (`middleware::deadline_class`, issue #471 M2) — can
    // never race the readiness `503` contract.
    authed = authed.layer(middleware::timeout_layer(config));

    if let Some(auth) = middleware::auth_layer(config) {
        authed = authed.layer(auth);
    }

    // Issue #1043: the cost routes, outside the login layer, which would
    // answer a method they do not have `401` before `405`; each of their
    // handlers asks for the login itself. They come first so the merge keeps
    // the login in front of an unknown path.
    if modes::mounted(config).contains(&modes::Subsystem::Writer) {
        authed = crate::costql_api::router()
            .layer(middleware::timeout_layer(config))
            .merge(crate::costql_api::upload_router(config))
            .merge(authed);
    }

    // Issue #990: on the deadline's answer, the refusals and the handlers'
    // own alike.
    authed = authed.layer(axum::middleware::from_fn(crate::traces_api::vary_by_accept));

    // Issue #956: the slow query log, outside the deadline so a request it
    // ends is still logged, and inside the request id, which its statements'
    // `query_id`s are numbered under.
    authed = crate::slow_query::apply(authed, config.slow_query_threshold.map(|t| t.0));

    // Issue #614: outside the deadline and the authentication layer, so
    // their `503`, `408` and `401` carry the request's id as well.
    authed = authed.layer(axum::middleware::from_fn(crate::request_id::stamp));

    let router = outer_layers(
        ops::ops_public_router()
            .route_layer(axum::middleware::from_fn(middleware::explain_only_gate))
            .merge(authed),
        config,
        Some(state.request_metrics),
    )?;

    // Issue #746: the admin router, outside the CORS layer. `admin` comes
    // first so the merge keeps the data-plane router's fallback, behind its
    // authentication and CORS layers, for every unmatched path.
    let router = crate::admin::router(config, Some(state.request_metrics)).merge(router);

    Ok(router.with_state(state))
}

/// The data plane's global layers: trace → compression → CORS, CORS
/// outermost, and (issue #838) the request-metrics layer outside CORS in
/// CORS's own router layer. `None` exists only so the allocation test can
/// measure the same path without the metrics layer; production passes
/// `Some`.
pub(crate) fn outer_layers(
    router: Router<AppState>,
    config: &Config,
    metrics: Option<&'static crate::request_metrics::RequestMetrics>,
) -> Result<Router<AppState>, ServeError> {
    let router = router
        .layer(middleware::trace_layer())
        .layer(middleware::compression_layer())
        // Issue #956: outside compression, so the slow query log counts
        // compressing an answer as writing it.
        .layer(crate::slow_query::CompressionClock);
    Ok(match metrics {
        Some(t) => router.layer(
            tower::ServiceBuilder::new()
                .layer(crate::request_metrics::RequestMetricsLayer::new(t))
                .layer(middleware::cors_layer(config)?),
        ),
        None => router.layer(middleware::cors_layer(config)?),
    })
}

/// TEST SEAM (issue #948): a state with no pool whose memory route asks
/// through `peers`.
#[cfg(test)]
pub(crate) fn test_state_with_recent(peers: &Arc<pulsus_recent::peer::Peers>) -> AppState {
    let store = Arc::new(pulsus_recent::promql::PromqlStore::new(
        pulsus_recent::promql::StoreConfig {
            budget_bytes: 1 << 20,
            started_ms: 0,
        },
    ));
    AppState {
        pool: Arc::new(RwLock::new(None)),
        retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
        config: Arc::new(Config::default()),
        metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
            .build_recorder()
            .handle(),
        build: BuildInfo::from_build_env(),
        writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
        metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
        profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
            std::sync::OnceLock::new(),
        ))),
        trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
        label_cache: Arc::new(std::sync::OnceLock::new()),
        rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
        graph_target: pulsus_read::GraphTargetCache::default(),
        read_cache: Default::default(),
        eval_gate: Arc::new(pulsus_read::EvalGate::new(
            pulsus_config::Config::default()
                .reader
                .query_eval_concurrency,
        )),
        started_at: std::time::SystemTime::now(),
        tail: std::sync::Arc::new(crate::app::TailRuntime::for_tests()),
        request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
        recent: Some(Arc::new(pulsus_read::RecentRoute::new(
            store,
            4,
            1 << 20,
            1 << 20,
            Some(Arc::clone(peers)),
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;

    fn test_state() -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(Config::default()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(std::sync::OnceLock::new()))),
            label_cache: Arc::new(std::sync::OnceLock::new()),
            rollup_levels: Arc::new(pulsus_read::metrics::rollup::LevelSlot::new()),
            graph_target: pulsus_read::GraphTargetCache::default(),
            read_cache: Default::default(),
            eval_gate: Arc::new(pulsus_read::EvalGate::new(
                pulsus_config::Config::default()
                    .reader
                    .query_eval_concurrency,
            )),
            started_at: std::time::SystemTime::now(),
            tail: std::sync::Arc::new(crate::app::TailRuntime::for_tests()),
            request_metrics: crate::request_metrics::RequestMetrics::leak_new(),
            recent: None,
        }
    }

    /// Issue #133: the tail connection cap still fires at the maximum
    /// config-accepted `reader.tail_max_connections` — `TailRuntime`
    /// construction at the ceiling must not panic (tokio
    /// `Semaphore::MAX_PERMITS`), exactly `ceiling` slots are admitted,
    /// and the next acquisition is denied (the pre-upgrade 429 guard
    /// fires at the accepted max). Synchronous permit probes only.
    #[test]
    fn tail_slots_at_the_max_accepted_connections_cap_deny_the_next_permit() {
        let ceiling = pulsus_config::TAIL_MAX_CONNECTIONS_CEILING;
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let runtime = TailRuntime::new(rx, ceiling);
        let held = runtime
            .slots
            .try_acquire_many(u32::try_from(ceiling).expect("ceiling fits u32"))
            .expect("the ceiling-slot semaphore must admit exactly ceiling permits");
        assert!(
            runtime.slots.try_acquire().is_err(),
            "the ceiling+1-th tail connection must be denied (429) at the accepted max"
        );
        drop(held);
        assert_eq!(runtime.slots.available_permits(), ceiling);
    }

    #[test]
    fn build_info_from_build_env_has_four_non_empty_fields() {
        let build = BuildInfo::from_build_env();
        assert!(!build.version.is_empty());
        assert!(!build.revision.is_empty());
        assert!(!build.built_at.is_empty());
        assert!(!build.rustc.is_empty());
    }

    #[test]
    fn build_router_succeeds_for_the_default_config() {
        assert!(build_router(test_state(), &Config::default()).is_ok());
    }

    #[test]
    fn build_router_rejects_an_invalid_cors_origin() {
        let cfg = Config {
            cors_origin: "not\na header value".to_string(),
            ..Config::default()
        };
        assert!(build_router(test_state(), &cfg).is_err());
    }

    /// Issue #816: a gRPC export without credentials is refused as a gRPC
    /// server refuses it: `200`, `application/grpc`, `grpc-status: 16`. A
    /// client that reads the HTTP status and content type first (the Go
    /// client) and one that reads the gRPC status (tonic, see
    /// `serve::tests::grpc::h2c_without_credentials_is_unauthenticated`)
    /// both see `UNAUTHENTICATED`.
    #[tokio::test]
    async fn a_grpc_export_without_credentials_is_unauthenticated() {
        use axum::body::Body;
        use axum::http::Request;
        use pulsus_config::Secret;
        use tower::ServiceExt;

        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        };
        let router = build_router(test_state(), &cfg).expect("router builds");
        for path in crate::middleware::DEADLINE_GRPC_PATHS {
            let request = Request::builder()
                .method("POST")
                .uri(*path)
                .header("content-type", "application/grpc")
                .body(Body::from(vec![0u8, 0, 0, 0, 0]))
                .unwrap();
            let res = router.clone().oneshot(request).await.unwrap();
            let header = |name: &str| {
                res.headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
            };
            // The status-first read: a non-200 status or a non-gRPC content
            // type is mapped from the HTTP status; only then is
            // `grpc-status` read.
            let is_grpc =
                header("content-type").is_some_and(|ct| ct.starts_with("application/grpc"));
            let status_first = if res.status() != StatusCode::OK || !is_grpc {
                crate::grpc::grpc_code(res.status())
            } else {
                header("grpc-status")
                    .and_then(|c| c.parse().ok())
                    .unwrap_or(2)
            };
            assert_eq!(status_first, 16, "{path}: status-first read");
            assert_eq!(res.status(), StatusCode::OK, "{path}");
            assert!(is_grpc, "{path}: content type");
            assert_eq!(header("grpc-status").as_deref(), Some("16"), "{path}");
            assert_eq!(
                header("grpc-message").as_deref(),
                Some("unauthorized"),
                "{path}"
            );
        }
    }

    /// Issue #816: every other path keeps the plain `401`.
    #[tokio::test]
    async fn a_non_grpc_path_without_credentials_keeps_the_plain_401() {
        use axum::body::Body;
        use axum::http::Request;
        use pulsus_config::Secret;
        use tower::ServiceExt;

        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        };
        let router = build_router(test_state(), &cfg).expect("router builds");
        let request = Request::builder()
            .method("POST")
            .uri("/v1/logs")
            .header("content-type", "application/x-protobuf")
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            res.headers()
                .get("www-authenticate")
                .and_then(|v| v.to_str().ok()),
            Some("Basic")
        );
        assert!(res.headers().get("grpc-status").is_none());
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(&body[..], b"unauthorized");
    }

    /// The amendment's load-bearing ops auth matrix: `/ready` and
    /// `/metrics` must stay reachable with no credentials at all (probes
    /// and scrapers), while `/config` and `/buildinfo` require the
    /// configured Basic credentials — wrong or missing credentials on the
    /// authed pair are rejected, right credentials pass.
    #[tokio::test]
    async fn ops_auth_matrix_exempts_ready_and_metrics_but_gates_config_and_buildinfo() {
        use axum::body::Body;
        use axum::http::Request;
        use pulsus_config::Secret;
        use tower::ServiceExt;

        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        };
        let router = build_router(test_state(), &cfg).expect("router builds");
        let valid = format!("Basic {}", middleware::base64_encode(b"alice:hunter2"));
        let invalid = format!("Basic {}", middleware::base64_encode(b"alice:wrong"));

        async fn status(router: &Router, path: &str, auth: Option<&str>) -> StatusCode {
            let mut builder = Request::builder().uri(path).method("GET");
            if let Some(value) = auth {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            let request = builder.body(Body::empty()).unwrap();
            router.clone().oneshot(request).await.unwrap().status()
        }

        // Auth-exempt: reachable with zero credentials (pool is `None` in
        // `test_state`, so `/ready` is 503, not 401 — the point is that it
        // is never gated by auth).
        assert_eq!(
            status(&router, "/ready", None).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(status(&router, "/metrics", None).await, StatusCode::OK);

        // Gated: missing/wrong credentials are 401, right credentials 200.
        assert_eq!(
            status(&router, "/config", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&router, "/buildinfo", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&router, "/config", Some(&invalid)).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&router, "/config", Some(&valid)).await,
            StatusCode::OK
        );
        assert_eq!(
            status(&router, "/buildinfo", Some(&valid)).await,
            StatusCode::OK
        );
    }

    /// One read route per signal: PromQL, LogQL, TraceQL search (issue
    /// #614), each with parameters it accepts, the search over the last
    /// ten minutes.
    fn one_route_per_signal() -> [String; 3] {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("after 1970")
            .as_secs();
        [
            "/api/v1/query?query=up".to_string(),
            "/api/logs/v1/query_range?query=%7Bapp%3D%22a%22%7D".to_string(),
            format!(
                "/api/traces/v1/search?q=%7B%20.a%20%3D%20%22b%22%20%7D&start={}&end={now}",
                now - 600
            ),
        ]
    }

    /// The routes whose response lacks a 32-lowercase-hex
    /// `X-Pulsus-Query-Id`, so a failure names every signal at once.
    fn without_request_id(seen: &[(String, axum::http::HeaderMap)]) -> Vec<String> {
        seen.iter()
            .filter(|(_, headers)| {
                !headers
                    .get(crate::request_id::QUERY_ID_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|id| {
                        id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                    })
            })
            .map(|(path, _)| path.clone())
            .collect()
    }

    /// **Issue #614: the authentication layer's `401` names its request**
    /// on every signal — the layer that mints the id wraps it.
    #[tokio::test]
    async fn an_authentication_refusal_carries_the_request_id_on_every_signal() {
        use axum::body::Body;
        use axum::http::Request;
        use pulsus_config::Secret;
        use tower::ServiceExt;

        let cfg = Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        };
        let router = build_router(test_state(), &cfg).expect("router builds");
        let mut seen = Vec::new();
        for path in one_route_per_signal() {
            let request = Request::builder().uri(&path).body(Body::empty()).unwrap();
            let res = router.clone().oneshot(request).await.unwrap();
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{path}");
            seen.push((path, res.headers().clone()));
        }
        assert_eq!(without_request_id(&seen), Vec::<String>::new());
    }

    /// **Issue #614: the request deadline's answer names its request** on
    /// every signal: `503` and the error envelope on PromQL, the bare `408`
    /// on logs and traces. The test holds the pool's write lock, so every
    /// handler waits at its first step, the pool read, until the 50 ms
    /// deadline answers instead.
    #[tokio::test]
    async fn a_request_deadline_answer_carries_the_request_id_on_every_signal() {
        use axum::body::Body;
        use axum::http::Request;
        use std::time::Duration;
        use tower::ServiceExt;

        let cfg = Config {
            query_timeout: pulsus_config::HumanDuration(Duration::from_millis(50)),
            ..Config::default()
        };
        let state = test_state();
        let pool = state.pool.clone();
        let router = build_router(state, &cfg).expect("router builds");
        let _held = pool.write().await;
        let mut seen = Vec::new();
        for (path, want) in one_route_per_signal().into_iter().zip([
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::REQUEST_TIMEOUT,
        ]) {
            let request = Request::builder().uri(&path).body(Body::empty()).unwrap();
            let res = router.clone().oneshot(request).await.unwrap();
            assert_eq!(res.status(), want, "{path}");
            seen.push((path, res.headers().clone()));
        }
        assert_eq!(without_request_id(&seen), Vec::<String>::new());
    }

    /// With no `PULSUS_AUTH_USER`/`PULSUS_AUTH_PASSWORD` configured, every
    /// ops endpoint is reachable without credentials.
    #[tokio::test]
    async fn ops_endpoints_are_all_open_when_auth_is_unset() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        let router = build_router(test_state(), &Config::default()).expect("router builds");
        for path in ["/metrics", "/config", "/buildinfo"] {
            let request = Request::builder().uri(path).body(Body::empty()).unwrap();
            let res = router.clone().oneshot(request).await.unwrap();
            assert_ne!(
                res.status(),
                StatusCode::UNAUTHORIZED,
                "{path} must not require auth when unset"
            );
        }
    }

    /// The `/loki/api/v1/*` M1 compat surface (issue #14, docs/api.md
    /// §8.1) through the full `build_router` composition — not just
    /// `compat::apply_aliases` in isolation. Mirrors the ops auth matrix's
    /// style: one router build, several status assertions. No auth
    /// configured here (`Config::default()`), so this exercises only the
    /// flag/mode gating; auth-enabled behaviour is covered separately by
    /// `loki_compat_aliases_401_at_the_perimeter_then_404_like_any_unmounted_path_once_authenticated`.
    #[tokio::test]
    async fn loki_compat_aliases_are_gated_on_the_flag_and_the_reader_subsystem() {
        use axum::body::Body;
        use axum::http::{Method, Request, StatusCode};
        use pulsus_config::Mode;
        use tower::ServiceExt;

        async fn status(router: &Router, method: Method, path: &str) -> StatusCode {
            let request = Request::builder()
                .uri(path)
                .method(method)
                .body(Body::empty())
                .unwrap();
            router.clone().oneshot(request).await.unwrap().status()
        }

        // Default config: `compat_endpoints=false` -> the alias surface is
        // entirely absent, same as any other unmounted path.
        let default_cfg = Config::default();
        let default_router =
            build_router(test_state(), &default_cfg).expect("router builds (flag off)");
        assert_eq!(
            status(&default_router, Method::GET, "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );

        // `compat_endpoints=true`, default `Mode::All` (Reader mounted):
        // the alias is present — reachable, so *not* 404 (503, no pool in
        // `test_state`) — and its method matrix matches native exactly.
        // The method probe is `/tail`: `label/{name}/values` gained `POST`
        // in issue #406 Part B2, while `/tail` stays GET-only because its
        // upstream POST registration is nominal (a POST cannot carry a
        // WebSocket handshake).
        let enabled_cfg = Config {
            compat_endpoints: true,
            ..Config::default()
        };
        let enabled_router =
            build_router(test_state(), &enabled_cfg).expect("router builds (flag on, all mode)");
        assert_ne!(
            status(&enabled_router, Method::GET, "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            status(&enabled_router, Method::POST, "/loki/api/v1/tail").await,
            StatusCode::METHOD_NOT_ALLOWED
        );
        // …and the route that DID gain POST is reachable on the alias too.
        assert_ne!(
            status(
                &enabled_router,
                Method::POST,
                "/loki/api/v1/label/env/values"
            )
            .await,
            StatusCode::METHOD_NOT_ALLOWED
        );

        // `compat_endpoints=true` but `Mode::Writer` (Reader not mounted):
        // the mode invariant — the alias must 404 exactly where native
        // `/api/logs/v1/labels` does in writer-only mode.
        let writer_only_cfg = Config {
            compat_endpoints: true,
            mode: Mode::Writer,
            ..Config::default()
        };
        let writer_only_router = build_router(test_state(), &writer_only_cfg)
            .expect("router builds (flag on, writer-only mode)");
        assert_eq!(
            status(&writer_only_router, Method::GET, "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );
    }

    /// G1 and G2: the three profile compat push routes mount with the flag
    /// and the Writer subsystem; `/api/profiles/v1/ingest` mounts with the
    /// Writer subsystem alone.
    #[tokio::test]
    async fn profile_push_routes_are_gated_on_the_flag_and_the_writer_subsystem() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use pulsus_config::Mode;
        use tower::ServiceExt;

        const COMPAT: [&str; 3] = [
            "/push.v1.PusherService/Push",
            "/ingest",
            "/pyroscope/ingest",
        ];
        const NATIVE: &str = "/api/profiles/v1/ingest";

        async fn status(router: &Router, path: &str) -> StatusCode {
            let request = Request::builder()
                .uri(path)
                .method("POST")
                .body(Body::empty())
                .unwrap();
            router.clone().oneshot(request).await.unwrap().status()
        }
        let router_for = |compat_endpoints: bool, mode: Mode| {
            let cfg = Config {
                compat_endpoints,
                mode,
                ..Config::default()
            };
            build_router(test_state(), &cfg).expect("router builds")
        };

        // G1: flag off, `Mode::All`.
        let router = router_for(false, Mode::All);
        for path in COMPAT {
            assert_eq!(
                status(&router, path).await,
                StatusCode::NOT_FOUND,
                "{path}, flag off"
            );
        }
        assert_ne!(
            status(&router, NATIVE).await,
            StatusCode::NOT_FOUND,
            "{NATIVE}, flag off"
        );

        // G2: flag on, the writer; then the reader.
        let router = router_for(true, Mode::Writer);
        for path in COMPAT.into_iter().chain([NATIVE]) {
            assert_ne!(
                status(&router, path).await,
                StatusCode::NOT_FOUND,
                "{path}, writer"
            );
        }
        let router = router_for(true, Mode::Reader);
        for path in COMPAT.into_iter().chain([NATIVE]) {
            assert_eq!(
                status(&router, path).await,
                StatusCode::NOT_FOUND,
                "{path}, reader"
            );
        }
    }

    /// Architect adjudication on issue #14's code review (auth-vs-404
    /// finding: REJECTED as a defect, test-gap accepted — no production
    /// change). With auth configured, the alias surface is **not**
    /// special-cased: a flag-off (or writer-only-mode) `/loki/*` path is
    /// byte-identical, at every layer, to a native-unmounted path and to a
    /// totally bogus path — 401 to an unauthenticated caller (the perimeter
    /// deliberately never leaks which paths exist before authenticating),
    /// 404 to an authenticated one (once past the perimeter, unmounted is
    /// unmounted). Mirrors `ops_auth_matrix_exempts_ready_and_metrics_but_gates_config_and_buildinfo`'s
    /// idiom — `build_router` is the only place the auth layer composes,
    /// so `compat::apply_aliases` alone (this module's other loki test,
    /// and `compat.rs`'s own tests) cannot exercise this.
    #[tokio::test]
    async fn loki_compat_aliases_401_at_the_perimeter_then_404_like_any_unmounted_path_once_authenticated()
     {
        use axum::body::Body;
        use axum::http::Request;
        use pulsus_config::{Mode, Secret};
        use tower::ServiceExt;

        async fn status(router: &Router, path: &str, auth: Option<&str>) -> StatusCode {
            let mut builder = Request::builder().uri(path).method("GET");
            if let Some(value) = auth {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            let request = builder.body(Body::empty()).unwrap();
            router.clone().oneshot(request).await.unwrap().status()
        }

        let valid = format!("Basic {}", middleware::base64_encode(b"alice:hunter2"));
        let auth_creds = |extra: Config| Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..extra
        };

        // Auth enabled + valid creds + flag off -> 404, exactly like the
        // native-unmounted `/api/logs/v1/nope` and a totally bogus path.
        let flag_off_cfg = auth_creds(Config {
            compat_endpoints: false,
            ..Config::default()
        });
        let flag_off_router =
            build_router(test_state(), &flag_off_cfg).expect("router builds (auth on, flag off)");
        assert_eq!(
            status(&flag_off_router, "/loki/api/v1/query", Some(&valid)).await,
            StatusCode::NOT_FOUND
        );

        // Auth enabled + valid creds + flag on but `Mode::Writer` -> 404
        // (the mode invariant holds under auth too).
        let writer_only_cfg = auth_creds(Config {
            compat_endpoints: true,
            mode: Mode::Writer,
            ..Config::default()
        });
        let writer_only_router = build_router(test_state(), &writer_only_cfg)
            .expect("router builds (auth on, flag on, writer-only mode)");
        assert_eq!(
            status(&writer_only_router, "/loki/api/v1/query", Some(&valid)).await,
            StatusCode::NOT_FOUND
        );

        // Perimeter parity: with no credentials at all, a flag-off alias
        // and a totally bogus path are indistinguishable — both 401. An
        // unauthenticated caller learns nothing about which paths exist.
        assert_eq!(
            status(&flag_off_router, "/loki/api/v1/query", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status(&flag_off_router, "/totally-bogus", None).await,
            StatusCode::UNAUTHORIZED
        );
    }

    /// docs/api.md §8.3 (issue #480): what the trace datasource's
    /// Save & Test request, `GET /api/echo`, gets through the whole
    /// `build_router` composition, under each setting §8.3 names.
    #[tokio::test]
    async fn the_trace_datasource_save_and_test_request_answers_as_section_8_3_says() {
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use pulsus_config::{Mode, Secret};
        use tower::ServiceExt;

        async fn echo(cfg: &Config, auth: Option<&str>) -> (StatusCode, Vec<u8>) {
            let router = build_router(test_state(), cfg).expect("router builds");
            let mut builder = Request::builder().uri("/api/echo").method("GET");
            if let Some(value) = auth {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            let res = router
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = res.status();
            let body = to_bytes(res.into_body(), 1024).await.unwrap().to_vec();
            (status, body)
        }
        let on = |extra: Config| Config {
            compat_endpoints: true,
            ..extra
        };

        // The built-in default: the flag is off, so the request is 404.
        assert_eq!(
            echo(&Config::default(), None).await.0,
            StatusCode::NOT_FOUND
        );
        // The flag on, in a process that serves reads: 200 `echo`.
        for mode in [Mode::All, Mode::Reader] {
            let cfg = on(Config {
                mode,
                ..Config::default()
            });
            assert_eq!(
                echo(&cfg, None).await,
                (StatusCode::OK, b"echo".to_vec()),
                "{mode:?}"
            );
        }
        // The flag on, in a writer-only process: 404.
        let writer = on(Config {
            mode: Mode::Writer,
            ..Config::default()
        });
        assert_eq!(echo(&writer, None).await.0, StatusCode::NOT_FOUND);
        // Basic authentication configured: 401 without the pair, 200 with it.
        let authed = on(Config {
            auth_user: Some("alice".to_string()),
            auth_password: Some(Secret::new("hunter2")),
            ..Config::default()
        });
        let valid = format!("Basic {}", middleware::base64_encode(b"alice:hunter2"));
        assert_eq!(echo(&authed, None).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(
            echo(&authed, Some(&valid)).await,
            (StatusCode::OK, b"echo".to_vec())
        );
    }

    // ---- issue #746 part B: the admin pair ----

    /// `Basic <base64(user:password)>`.
    fn basic(pair: &str) -> String {
        format!("Basic {}", middleware::base64_encode(pair.as_bytes()))
    }

    /// The configuration carrying the admin pair `a`/`b` and/or the
    /// data-plane pair `q`/`r`.
    fn pairs(data_plane: bool, admin: bool) -> Config {
        use pulsus_config::Secret;
        let mut cfg = Config::default();
        if data_plane {
            cfg.auth_user = Some("q".to_string());
            cfg.auth_password = Some(Secret::new("r"));
        }
        if admin {
            cfg.admin_user = Some("a".to_string());
            cfg.admin_password = Some(Secret::new("b"));
        }
        cfg
    }

    fn admin_router(cfg: &Config) -> Router {
        let mut state = test_state();
        state.config = Arc::new(cfg.clone());
        build_router(state, cfg).expect("router builds")
    }

    async fn send(
        router: &Router,
        method: &str,
        path: &str,
        auth: Option<&str>,
        origin: bool,
    ) -> axum::response::Response {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        let mut builder = Request::builder().uri(path).method(method);
        if let Some(value) = auth {
            builder = builder.header(axum::http::header::AUTHORIZATION, value);
        }
        if origin {
            builder = builder.header(axum::http::header::ORIGIN, "https://x.example");
        }
        let request = builder.body(Body::empty()).unwrap();
        router.clone().oneshot(request).await.unwrap()
    }

    async fn status_of(router: &Router, path: &str, auth: Option<&str>) -> StatusCode {
        send(router, "GET", path, auth, false).await.status()
    }

    /// B3: each pair opens its own routes and nothing else.
    #[tokio::test]
    async fn admin_pair_and_data_plane_pair_each_open_only_their_own_routes() {
        let router = admin_router(&pairs(true, true));
        let admin = basic("a:b");
        let data = basic("q:r");
        let cells = [
            ("/admin/", None, StatusCode::UNAUTHORIZED),
            ("/admin/", Some(&admin), StatusCode::OK),
            ("/admin/", Some(&data), StatusCode::UNAUTHORIZED),
            ("/config", None, StatusCode::UNAUTHORIZED),
            ("/config", Some(&admin), StatusCode::UNAUTHORIZED),
            ("/config", Some(&data), StatusCode::OK),
            ("/api/v1/labels", None, StatusCode::UNAUTHORIZED),
            ("/api/v1/labels", Some(&admin), StatusCode::UNAUTHORIZED),
        ];
        for (path, auth, want) in cells {
            assert_eq!(
                status_of(&router, path, auth.map(String::as_str)).await,
                want,
                "{path} with {auth:?}"
            );
        }
        assert_ne!(
            status_of(&router, "/api/v1/labels", Some(&data)).await,
            StatusCode::UNAUTHORIZED,
            "/api/v1/labels with the data-plane pair"
        );
    }

    /// B4 (owner, 2026-10-28): the admin routes are always mounted. With
    /// neither admin variable set the default pair `admin` / `admin` opens
    /// them and nothing else does, the data-plane pair included.
    #[tokio::test]
    async fn admin_routes_are_mounted_with_the_default_admin_pair() {
        let none = admin_router(&pairs(false, false));
        assert_eq!(
            status_of(&none, "/admin/", None).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            status_of(&none, "/admin/", Some(&basic("admin:admin"))).await,
            StatusCode::OK
        );

        let data_only = admin_router(&pairs(true, false));
        for auth in [None, Some(basic("q:wrong")), Some(basic("q:r"))] {
            assert_eq!(
                status_of(&data_only, "/admin/", auth.as_deref()).await,
                StatusCode::UNAUTHORIZED,
                "{auth:?}"
            );
        }
        assert_eq!(
            status_of(&data_only, "/admin/", Some(&basic("admin:admin"))).await,
            StatusCode::OK
        );

        // A configuration built with either admin field absent or empty
        // still mounts the admin routes behind that half's default.
        for (user, password) in [(None, None), (Some(""), Some("")), (None, Some("b"))] {
            let mut cfg = pairs(false, false);
            cfg.admin_user = user.map(str::to_string);
            cfg.admin_password = password.map(pulsus_config::Secret::new);
            let pair = format!(
                "admin:{}",
                password.filter(|p| !p.is_empty()).unwrap_or("admin")
            );
            assert_eq!(
                status_of(&admin_router(&cfg), "/admin/", Some(&basic(&pair))).await,
                StatusCode::OK,
                "{user:?} {password:?}"
            );
        }

        let admin_only = admin_router(&pairs(false, true));
        assert_eq!(
            status_of(&admin_only, "/admin/", Some(&basic("a:b"))).await,
            StatusCode::OK
        );
    }

    /// B8: admin responses carry no CORS header and both admin headers, on
    /// success and refusal alike; `/ready` keeps its CORS header. The
    /// page `401` is the data-plane check's plain one, which sets no
    /// content type.
    #[tokio::test]
    async fn admin_responses_carry_their_headers_and_no_cors_header() {
        let router = admin_router(&pairs(false, true));
        let admin = basic("a:b");
        let cells: [(&str, Option<&str>, StatusCode, Option<&str>); 5] = [
            (
                "/admin/",
                Some(&admin),
                StatusCode::OK,
                Some("text/html; charset=utf-8"),
            ),
            (
                "/admin/admin.css",
                Some(&admin),
                StatusCode::OK,
                Some("text/css"),
            ),
            ("/admin/", None, StatusCode::UNAUTHORIZED, None),
            (
                "/admin/api/v1/status",
                Some(&admin),
                StatusCode::OK,
                Some("application/json"),
            ),
            (
                "/admin/api/v1/status",
                None,
                StatusCode::UNAUTHORIZED,
                Some("application/json"),
            ),
        ];
        for (path, auth, status, content_type) in cells {
            let res = send(&router, "GET", path, auth, true).await;
            let headers = res.headers();
            let ctx = format!("{path} with {auth:?}");
            assert_eq!(res.status(), status, "{ctx}");
            assert!(
                headers.get("access-control-allow-origin").is_none(),
                "{ctx}: no CORS header"
            );
            assert_eq!(
                headers
                    .get("content-security-policy")
                    .and_then(|v| v.to_str().ok()),
                Some("default-src 'self'"),
                "{ctx}"
            );
            assert_eq!(
                headers.get("cache-control").and_then(|v| v.to_str().ok()),
                Some("no-store"),
                "{ctx}"
            );
            assert_eq!(
                headers.get("content-type").and_then(|v| v.to_str().ok()),
                content_type,
                "{ctx}"
            );
        }
        let ready = send(&router, "GET", "/ready", None, true).await;
        assert!(
            ready.headers().get("access-control-allow-origin").is_some(),
            "/ready keeps its CORS header"
        );
    }

    /// B18: an unmatched path keeps the data-plane router's fallback, behind
    /// its authentication and CORS layers, whichever pairs are set.
    #[tokio::test]
    async fn unmatched_paths_keep_the_data_plane_fallback_under_every_pair_setting() {
        let admin = basic("a:b");
        let data = basic("q:r");
        let unauthorized = StatusCode::UNAUTHORIZED;
        let not_found = StatusCode::NOT_FOUND;
        // (data-plane pair, admin pair, [no header, q:r, a:b]).
        let settings = [
            (false, false, [not_found, not_found, not_found]),
            (true, false, [unauthorized, not_found, unauthorized]),
            (false, true, [not_found, not_found, not_found]),
            (true, true, [unauthorized, not_found, unauthorized]),
        ];
        for (data_plane, admin_pair, want) in settings {
            let router = admin_router(&pairs(data_plane, admin_pair));
            let ctx = format!("data-plane pair {data_plane}, admin pair {admin_pair}");
            for path in ["/no-such-path", "/admin/no-such-path"] {
                let got = [
                    status_of(&router, path, None).await,
                    status_of(&router, path, Some(&data)).await,
                    status_of(&router, path, Some(&admin)).await,
                ];
                assert_eq!(got, want, "{ctx}: GET {path}");
            }
            let res = send(&router, "OPTIONS", "/no-such-path", None, true).await;
            assert_eq!(res.status(), StatusCode::OK, "{ctx}: OPTIONS");
            assert!(
                res.headers().get("access-control-allow-origin").is_some(),
                "{ctx}: OPTIONS carries the CORS header"
            );
            let mounted = status_of(&router, "/admin/", Some(&admin)).await;
            if admin_pair {
                assert_eq!(mounted, StatusCode::OK, "{ctx}: GET /admin/ with a:b");
            }
        }
    }

    /// Issue #838 T5: with every route mounted, the `route` values are
    /// exactly the templates plus `unmatched`, whatever paths are sent.
    #[tokio::test]
    async fn every_mounted_template_is_its_own_route_value_and_nothing_else() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;

        use crate::request_metrics::{ROUTE_TEMPLATES, UNMATCHED};

        let state = test_state();
        let metrics = state.request_metrics;
        let cfg = Config {
            compat_endpoints: true,
            ..Config::default()
        };
        let router = build_router(state, &cfg).expect("router builds");
        let filled = |template: &str| -> String {
            let mut out = String::new();
            let mut in_param = false;
            for letter in template.chars() {
                match letter {
                    '{' => in_param = true,
                    '}' => {
                        in_param = false;
                        out.push('x');
                    }
                    _ if !in_param => out.push(letter),
                    _ => {}
                }
            }
            out
        };
        let paths: Vec<String> = ROUTE_TEMPLATES
            .iter()
            .map(|t| filled(t))
            .chain(["/zz/1", "/zz/2", "/api/v1/x"].map(String::from))
            .collect();
        for path in &paths {
            let request = Request::builder().uri(path).body(Body::empty()).unwrap();
            let sent = async {
                let res = router.clone().oneshot(request).await.unwrap();
                axum::body::to_bytes(res.into_body(), usize::MAX).await.ok();
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), sent)
                .await
                .unwrap_or_else(|_| panic!("GET {path} did not finish in 5 s"));
        }
        let mut text = String::new();
        metrics.render_into(&mut text);
        let seen: std::collections::BTreeSet<&str> = text
            .lines()
            .filter_map(|l| l.strip_prefix("pulsus_http_requests_total{route=\""))
            .map(|rest| &rest[..rest.find('"').expect("closing quote")])
            .collect();
        let expected: std::collections::BTreeSet<&str> =
            ROUTE_TEMPLATES.iter().copied().chain([UNMATCHED]).collect();
        assert_eq!(expected.len(), 155);
        assert_eq!(seen, expected, "{text}");
    }

    /// Issue #838 T16: the allocations the metrics layer adds per request,
    /// measured on this thread with the test build's counting allocator.
    #[test]
    fn the_metrics_layer_costs_the_stated_allocations() {
        use axum::body::{Body, Bytes};
        use axum::http::Request;
        use axum::routing::get;
        use tower::ServiceExt;

        use crate::request_metrics::RequestMetrics;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let fixture = || {
            Router::<AppState>::new()
                .route("/ready", get(|| async { "ok" }))
                .route(
                    "/s",
                    get(|| async {
                        let chunks = [&b"a"[..], &b"b"[..], &b"c"[..]]
                            .map(|c| Ok::<_, std::convert::Infallible>(Bytes::from_static(c)));
                        Body::from_stream(futures::stream::iter(chunks))
                    }),
                )
        };
        let data_plane = |metrics: Option<&'static RequestMetrics>| {
            outer_layers(fixture(), &Config::default(), metrics)
                .unwrap()
                .with_state(test_state())
        };
        let admin = |metrics: Option<&'static RequestMetrics>| {
            crate::admin::router(&Config::default(), metrics).with_state(test_state())
        };
        let get_ready = || Request::get("/ready").body(Body::empty()).unwrap();
        let preflight = || {
            Request::options("/ready")
                .header("Origin", "http://a.test")
                .header("Access-Control-Request-Method", "GET")
                .body(Body::empty())
                .unwrap()
        };
        let get_stream = || Request::get("/s").body(Body::empty()).unwrap();
        let get_css = || {
            Request::get("/admin/admin.css")
                .body(Body::empty())
                .unwrap()
        };

        async fn one(router: &Router, req: Request<Body>) -> StatusCode {
            let res = router.clone().oneshot(req).await.unwrap();
            let status = res.status();
            axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            status
        }
        // Ten requests, each measured on its own, counted as ten times the
        // fewest allocations any of them made. The admin stack's request id
        // is hex text of random bits, and its formatting costs one more
        // allocation on some requests (23 of 400 in one measurement), which
        // a single count over all ten would include.
        let count = |router: &Router, make: &dyn Fn() -> Request<Body>| -> u64 {
            for _ in 0..3 {
                rt.block_on(one(router, make()));
            }
            let fewest = (0..10)
                .map(|_| {
                    let (status, allocations, _peak) =
                        crate::probe_alloc::measure(|| rt.block_on(one(router, make())));
                    assert!(!status.is_server_error(), "{status}");
                    allocations
                })
                .min()
                .expect("ten requests");
            10 * fewest
        };

        let metrics = RequestMetrics::leak_new();
        type Build<'a> = &'a dyn Fn(Option<&'static RequestMetrics>) -> Router;
        type Make<'a> = &'a dyn Fn() -> Request<Body>;
        let shapes: [(&str, Build, Make, i64); 4] = [
            ("GET /ready", &data_plane, &get_ready, 10),
            ("OPTIONS /ready (preflight)", &data_plane, &preflight, 10),
            ("GET /s (streamed)", &data_plane, &get_stream, 10),
            ("GET /admin/admin.css (401)", &admin, &get_css, 0),
        ];
        let mut measured = Vec::new();
        let mut expected = Vec::new();
        for (name, build, make, stated) in shapes {
            let with = count(&build(Some(metrics)), make);
            let without = count(&build(None), make);
            eprintln!(
                "{name}: with {with}, without {without}, difference {}",
                with as i64 - without as i64
            );
            measured.push((name, with as i64 - without as i64));
            expected.push((name, stated));
        }
        assert_eq!(measured, expected);
    }

    /// #833: a method a profiles route does not serve is `405` with an
    /// empty body, on native and Connect paths alike (`docs/api.md`).
    #[tokio::test]
    async fn a_method_a_profiles_route_does_not_serve_is_405_with_an_empty_body() {
        use axum::body::{Body, to_bytes};
        use axum::http::{Method, Request, StatusCode};
        use tower::ServiceExt;

        let cfg = Config {
            compat_endpoints: true,
            ..Config::default()
        };
        // The answer `docs/api.md`'s conventions state, which this test pins.
        let docs =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/api.md"))
                .expect("read docs/api.md");
        assert!(
            docs.contains("and a method a path does not serve is `405` with an empty body."),
            "docs/api.md no longer states the profiles routes' 405 as an empty body"
        );
        let router = build_router(test_state(), &cfg).expect("router builds");
        for (method, path) in [
            (Method::POST, "/api/profiles/v1/types"),
            (Method::DELETE, "/api/profiles/v1/merge"),
            (
                Method::GET,
                "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
            ),
            (
                Method::GET,
                "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
            ),
            (
                Method::GET,
                "/querier.v1.QuerierService/SelectMergeStacktraces",
            ),
        ] {
            let request = Request::builder()
                .method(method.clone())
                .uri(path)
                .body(Body::empty())
                .unwrap();
            let res = router.clone().oneshot(request).await.unwrap();
            assert_eq!(
                res.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path}"
            );
            let body = to_bytes(res.into_body(), 1 << 16).await.unwrap();
            assert!(body.is_empty(), "{method} {path} answered a body: {body:?}");
        }
    }

    /// Issue #990, the whole router: a query stopped for memory while it
    /// waits for the database answers `422`. The deadline is outside that:
    /// one that has passed as well is the answer, as it is before every
    /// other error of the query.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_query_answers_422_unless_its_deadline_has_passed() {
        use crate::peer_api::stub_server::{Mode, StubServer};
        use axum::body::Body;
        use axum::http::Request;
        use std::time::Duration;
        use tower::ServiceExt;
        let stub = StubServer::start(Mode::Silent);
        let by_accept = |answer: &axum::response::Response| {
            let vary = answer.headers().get_all("vary");
            vary.iter().any(|value| value == "accept")
        };
        const ID: &str = "0af7651916cd43dd8448eb211c80319c";
        let label = "/api/logs/v1/label/{id}/values";
        let routes = [
            (label, false),
            ("/api/traces/v1/trace/{id}", true),
            ("/api/traces/{id}", true),
            ("/tempo/api/traces/{id}", true),
            ("/api/v2/traces/{id}", true),
            ("/api/traces/v1/trace/{id}/json", false),
            ("/api/traces/{id}/json", false),
        ];
        let cases = routes.iter().flat_map(|one| [(one, 422), (one, 408)]);
        for (&(route, negotiates), want) in cases {
            let (deadline, wait) = match want {
                422 => (Duration::from_secs(30), Duration::ZERO),
                _ => (Duration::from_millis(200), Duration::from_millis(300)),
            };
            let pool = pulsus_clickhouse::ChPool::connect(pulsus_clickhouse::ChConnConfig {
                endpoints: vec![pulsus_clickhouse::ChEndpoint {
                    host: "127.0.0.1".to_string(),
                    http_port: stub.addr.port(),
                    zone: None,
                }],
                database: "default".to_string(),
                pool_size: 1,
                query_timeout: Duration::from_secs(30),
                ..pulsus_clickhouse::ChConnConfig::default()
            })
            .await
            .expect("a pool over the stub");
            let state = test_state();
            *state.pool.write().await = Some(Arc::new(pool));
            let config = Config {
                query_timeout: pulsus_config::HumanDuration(deadline),
                compat_endpoints: true,
                ..Config::default()
            };
            let router = build_router(state, &config).expect("the router");
            let path = route.replace("{id}", ID);
            let request = Request::builder().uri(&path).body(Body::empty()).unwrap();
            let mut call = Box::pin(router.oneshot(request));
            while crate::memory_limit::stop_running(&path) == 0 {
                assert!(futures::poll!(&mut call).is_pending(), "{route}");
            }
            // Nobody polls meanwhile: both are due at the next poll.
            std::thread::sleep(wait);
            let answer = call.await.expect("answered");
            assert_eq!(answer.status().as_u16(), want, "{route}");
            assert_eq!(by_accept(&answer), negotiates, "{route} {want}");
        }
        // A wrong method is answered the same whatever `Accept` says.
        let config = Config {
            compat_endpoints: true,
            ..Config::default()
        };
        let router = build_router(test_state(), &config).expect("the router");
        for (route, _) in routes.iter().filter(|(_, negotiates)| *negotiates) {
            let path = route.replace("{id}", ID);
            let answer = send(&router, "POST", &path, None, false).await;
            assert_eq!(answer.status(), StatusCode::METHOD_NOT_ALLOWED, "{route}");
            assert!(!by_accept(&answer), "{route}");
        }
        let path = format!("/api/traces/v1/trace/{ID}");
        let locked = admin_router(&pairs(true, false));
        let answer = send(&locked, "GET", &path, None, false).await;
        assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(answer.headers()["vary"], "accept");
    }

    /// U4 (issue #914): `X-Pulsus-Explain: only` is refused `400` on every
    /// route that cannot withhold its statements yet, after authentication.
    #[tokio::test]
    async fn explain_only_is_refused_on_every_route_not_built_for_it() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        let router = admin_router(&pairs(true, true));
        let data = basic("q:r");
        let admin = basic("a:b");
        async fn only(
            router: &Router,
            method: &str,
            path: &str,
            auth: Option<&str>,
        ) -> (StatusCode, String) {
            let mut builder = Request::builder()
                .uri(path)
                .method(method)
                .header("x-pulsus-explain", "only");
            if let Some(value) = auth {
                builder = builder.header(axum::http::header::AUTHORIZATION, value);
            }
            if method == "POST" {
                builder = builder.header(
                    axum::http::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded",
                );
            }
            let res = router
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = res.status();
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .expect("body");
            (status, String::from_utf8_lossy(&body).to_string())
        }
        let refused = |pattern: &str| {
            (
                StatusCode::BAD_REQUEST,
                format!("X-Pulsus-Explain: only is not supported on {pattern}"),
            )
        };
        // `(method, path, credentials, (status, body))`.
        type Cell<'a> = (&'a str, &'a str, Option<&'a str>, (StatusCode, String));
        let cells: [Cell<'_>; 10] = [
            (
                "GET",
                "/api/v1/status/tsdb",
                Some(&data),
                refused("/api/v1/status/tsdb"),
            ),
            (
                "POST",
                "/api/profiles/v1/settings.v1.RecordingRulesService/x",
                Some(&data),
                refused("/api/profiles/v1/settings.v1.RecordingRulesService/{name}"),
            ),
            // A listed route reaches its handler: no pool, so `503`.
            (
                "GET",
                "/api/v1/labels",
                Some(&data),
                (StatusCode::SERVICE_UNAVAILABLE, String::new()),
            ),
            ("GET", "/ready", None, refused("/ready")),
            ("GET", "/metrics", None, refused("/metrics")),
            (
                "GET",
                "/admin/",
                None,
                (StatusCode::UNAUTHORIZED, String::new()),
            ),
            ("GET", "/admin/", Some(&admin), refused("/admin/")),
            (
                "GET",
                "/admin/api/v1/status",
                None,
                (StatusCode::UNAUTHORIZED, String::new()),
            ),
            (
                "GET",
                "/admin/api/v1/status",
                Some(&admin),
                refused("/admin/api/v1/status"),
            ),
            (
                "GET",
                "/api/v1/labels",
                None,
                (StatusCode::UNAUTHORIZED, String::new()),
            ),
        ];
        for (method, path, auth, (want_status, want_body)) in cells {
            let (status, body) = only(&router, method, path, auth).await;
            assert_eq!(status, want_status, "{method} {path} with {auth:?}: {body}");
            if want_status == StatusCode::BAD_REQUEST {
                assert_eq!(body, want_body, "{method} {path}");
            } else {
                assert!(
                    !body.starts_with("X-Pulsus-Explain: only is not supported"),
                    "{method} {path}: {body}"
                );
            }
        }
    }

    /// A8 (issue #914): every listed explain-only route is mounted, and
    /// the gate lets an explain-only request through to it.
    #[tokio::test]
    async fn every_explain_only_route_is_mounted() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        let mut cfg = pairs(true, true);
        cfg.compat_endpoints = true;
        let router = admin_router(&cfg);
        let data = basic("q:r");
        let lists: [&[crate::middleware::ExplainOnlyRoute]; 4] = [
            crate::prom_api::EXPLAIN_ONLY_ROUTES,
            crate::logs_api::EXPLAIN_ONLY_ROUTES,
            crate::traces_api::EXPLAIN_ONLY_ROUTES,
            crate::profiles_api::EXPLAIN_ONLY_ROUTES,
        ];
        for (pattern, method, _) in lists.iter().flat_map(|l| l.iter()) {
            // `{x}` becomes `x`.
            let path = pattern.replace(['{', '}'], "");
            let mut builder = Request::builder()
                .uri(path.as_str())
                .method(method.clone())
                .header("x-pulsus-explain", "only")
                .header(axum::http::header::AUTHORIZATION, data.as_str());
            if method == axum::http::Method::POST {
                builder = builder.header(
                    axum::http::header::CONTENT_TYPE,
                    "application/x-www-form-urlencoded",
                );
            }
            let res = router
                .clone()
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = res.status();
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .expect("body");
            let body = String::from_utf8_lossy(&body);
            assert!(
                status != StatusCode::NOT_FOUND && status != StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path}: {status}"
            );
            assert!(
                !body.starts_with("X-Pulsus-Explain: only is not supported"),
                "{method} {path}: {body}"
            );
        }
    }
}
