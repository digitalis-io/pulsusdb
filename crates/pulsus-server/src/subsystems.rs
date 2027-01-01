//! Stub subsystem routers (issue #6 M0 scaffold). Contract for later
//! issues: relocate each function's body into `pulsus-write`, `pulsus-read`,
//! and `pulsus-ruler` respectively, keeping the `fn() -> Router<AppState>`
//! signature so `modes.rs` never has to change when the real handlers land.

use axum::Router;
use axum::routing::post;

use crate::app::AppState;

/// Ingestion APIs (OTLP, Prometheus remote write, native profile ingest).
/// `POST /v1/logs` (issue #15), `POST /v1/metrics` (issue #27),
/// `POST /v1/traces` (issue #54), `POST /v1development/profiles` (OTLP
/// profiles), `POST /api/v1/write` (issue #28, docs/api.md §1.1-1.2) and
/// `POST /api/profiles/v1/ingest` (issue #817, §1.3) are wired, and so
/// are the four OTLP gRPC `Export` paths (issue #816, §1.1), each the
/// matching `/v1/*` handler behind `grpc.rs`'s unary shim; the
/// remaining signals' ingest routes
/// are still empty until their own issues land. `/api/v1/write` coexists
/// with the PromQL query surface's `/api/v1/query*` routes (mounted
/// separately by `reader_router`) because `mount_subsystems` merges
/// distinct full paths — no nest/overlap.
pub(crate) fn writer_router() -> Router<AppState> {
    // Issue #901: a push with refused items is logged, on every route that
    // can store part of a push.
    let log = crate::refused_push::leaked();
    Router::new()
        .route(
            "/v1/logs",
            crate::refused_push::post(log, crate::ingest::ingest_logs),
        )
        .route(
            "/v1/metrics",
            crate::refused_push::post(log, crate::ingest::ingest_metrics),
        )
        .route(
            "/v1/traces",
            crate::refused_push::post(log, crate::ingest::ingest_traces),
        )
        .route(
            "/v1development/profiles",
            post(crate::ingest::ingest_otlp_profiles),
        )
        .route(
            "/api/v1/write",
            crate::refused_push::post(log, crate::ingest::ingest_remote_write),
        )
        .route(
            "/api/profiles/v1/ingest",
            post(crate::ingest::ingest_profile_legacy),
        )
        .route(
            "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
            crate::refused_push::post(log, crate::grpc::export_logs),
        )
        .route(
            "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
            crate::refused_push::post(log, crate::grpc::export_metrics),
        )
        .route(
            "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
            crate::refused_push::post(log, crate::grpc::export_traces),
        )
        .route(
            "/opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
            post(crate::grpc::export_profiles),
        )
}

/// Query APIs (`/api/logs/v1`, `/api/v1`, `/api/traces/v1`, `/api/profiles/v1`).
/// `/api/logs/v1` is wired (issue #13); `/api/v1` (the standard Prometheus
/// HTTP API — PulsusDB's *native* metrics surface, issue #32) is wired
/// too; `/api/traces/v1`'s trace-by-ID fetch is wired (issue #55, search/
/// tags/metrics land with their own M4 issues); `/api/profiles/v1` serves
/// the profiles query API's catalogue methods (issue #821).
pub(crate) fn reader_router() -> Router<AppState> {
    let reads = crate::logs_api::router()
        .merge(crate::prom_api::router())
        .merge(crate::traces_api::router())
        .merge(crate::profiles_api::router());
    crate::memory_limit::guard(reads).merge(crate::profiles_api::writes())
}

/// Rules API (`/api/rules/v1`). Empty until pulsus-ruler lands its handlers.
pub(crate) fn ruler_router() -> Router<AppState> {
    Router::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stub_routers_construct_without_panicking() {
        let _ = writer_router();
        let _ = reader_router();
        let _ = ruler_router();
    }

    /// Issue #28 edge case 6: `/api/v1/write` (writer, POST) must coexist
    /// with the reader subsystem's future `/api/v1/query*` (PromQL, GET)
    /// mount point — `Router::merge` panics at router-build time on an
    /// actual path collision, so `writer_router().merge(reader_router())`
    /// succeeding (as it does today, and as `app::build_router`'s own
    /// tests exercise for the full `Mode::All` composition) is itself the
    /// guard; this test additionally pins that the route is present and
    /// reachable via POST, not merely that construction doesn't panic.
    #[tokio::test]
    async fn writer_router_exposes_post_api_v1_write() {
        use std::sync::{Arc, OnceLock};

        use axum::body::Body;
        use axum::http::{Method, Request, StatusCode};
        use pulsus_config::Config;
        use tokio::sync::RwLock;
        use tower::ServiceExt;

        use crate::app::{AppState, BuildInfo};
        use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

        let state = AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(Config::default()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: BuildInfo::from_build_env(),
            writer: Arc::new(WriterSink::new(Arc::new(OnceLock::new()))),
            metric_writer: Arc::new(MetricWriterSink::new(Arc::new(OnceLock::new()))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(TraceWriterSink::new(Arc::new(OnceLock::new()))),
            label_cache: Arc::new(OnceLock::new()),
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
        };
        let router = writer_router().with_state(state);
        let request = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/write")
            .body(Body::empty())
            .unwrap();
        let res = router.oneshot(request).await.unwrap();
        // An empty body is not valid snappy, so this actually 400s inside
        // `ingest_remote_write` before ever reaching the (empty) metric
        // writer slot — the point of this test is only that the route is
        // mounted at all (never `404`), not the exact error status.
        assert_ne!(res.status(), StatusCode::NOT_FOUND);
    }
}
