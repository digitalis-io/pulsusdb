//! `PULSUS_COMPAT_ENDPOINTS` mounting contract (docs/api.md §8).
//! [`apply_aliases`] is the extension point later issues push more
//! `(alias, native)` surfaces into, gated on `cfg.compat_endpoints`. The
//! M1 log-query aliases (`/loki/api/v1/*`) and the M4 Tempo trace-query
//! aliases (issue #61, docs/api.md §8.1) ship here — see
//! `logs_api/mod.rs`'s / `traces_api/mod.rs`'s module docs for why each
//! route list itself lives there, not in this file.

use axum::Router;
use pulsus_config::Config;

use crate::app::AppState;
use crate::modes::{self, Subsystem};

/// Mounts every enabled compatibility alias onto `router`.
///
/// The M1 log-query aliases and the M4 Tempo trace-query aliases (issue
/// #61) mount iff `cfg.compat_endpoints` **and** the Reader subsystem is
/// mounted (`modes::mounted`) — mirroring native exactly, so
/// `/loki/api/v1/*` and the Tempo alias paths 404 wherever their native
/// twins do (e.g. writer-only mode). Gating is router-build-time only: no
/// per-request flag check.
pub(crate) fn apply_aliases(router: Router<AppState>, cfg: &Config) -> Router<AppState> {
    if !cfg.compat_endpoints {
        return router;
    }
    let mut router = router;
    if modes::mounted(cfg).contains(&Subsystem::Reader) {
        let reads = crate::logs_api::compat_router()
            .merge(crate::traces_api::compat_router())
            .merge(crate::profiles_api::compat_router());
        router = router
            .merge(crate::memory_limit::guard(reads))
            .merge(crate::traces_api::echo_router())
            .merge(crate::profiles_api::compat_writes());
    }
    // The §8.2 WRITER-side compat receivers — the Loki push receiver
    // (issue #77), the Zipkin v2 JSON trace receiver (issue #75) and the
    // profile push receivers (issue #817) — mount
    // iff the flag is on (guarded by the early return above) AND the Writer
    // subsystem is mounted — never on the Reader compat flag alone
    // (`Gate::CompatAndWriter`). Kept a separate block from the Reader one so
    // each surface 404s exactly where its native twin does.
    if modes::mounted(cfg).contains(&Subsystem::Writer) {
        router = router.merge(crate::ingest::loki_push_compat_router());
        router = router.merge(crate::ingest::zipkin_compat_router());
        router = router.merge(crate::ingest::profiles_compat_router());
    }
    router
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use pulsus_config::Mode;
    use tokio::sync::RwLock;
    use tower::ServiceExt;

    /// Minimal `AppState` for router-shape assertions (mirrors `app.rs`'s
    /// own `test_state`): no live pool, so a mounted-but-unauthenticated
    /// handler reaches "no pool" (503), never 404 — exactly what
    /// distinguishes "route absent" from "route present but unready" here.
    fn test_state() -> AppState {
        AppState {
            pool: Arc::new(RwLock::new(None)),
            retention_days: std::sync::Arc::new(std::sync::OnceLock::from(7)),
            config: Arc::new(Config::default()),
            metrics: metrics_exporter_prometheus::PrometheusBuilder::new()
                .build_recorder()
                .handle(),
            build: crate::app::BuildInfo::from_build_env(),
            writer: Arc::new(crate::ingest::WriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            metric_writer: Arc::new(crate::ingest::MetricWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            profile_writer: Arc::new(crate::ingest::ProfileWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
            trace_writer: Arc::new(crate::ingest::TraceWriterSink::new(Arc::new(
                std::sync::OnceLock::new(),
            ))),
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

    async fn status(router: Router<AppState>, path: &str) -> StatusCode {
        let request = Request::builder()
            .uri(path)
            .body(Body::empty())
            .expect("build request");
        router
            .with_state(test_state())
            .oneshot(request)
            .await
            .expect("router does not fail the request")
            .status()
    }

    #[tokio::test]
    async fn flag_off_leaves_the_compat_surfaces_unmounted() {
        let cfg = Config {
            compat_endpoints: false,
            ..Config::default()
        };
        let router = apply_aliases(Router::new(), &cfg);
        assert_eq!(
            status(router.clone(), "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(status(router, "/api/search").await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn flag_on_with_reader_mounted_mounts_the_compat_surfaces() {
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::All,
            ..Config::default()
        };
        let router = apply_aliases(Router::new(), &cfg);
        assert_ne!(
            status(router.clone(), "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );
        assert_ne!(status(router, "/api/search").await, StatusCode::NOT_FOUND);
    }

    /// Loki push (issue #77) `Gate::CompatAndWriter` isolation at the
    /// router-build level: a POST probe distinguishes mounted (405 —
    /// method-mismatch on a real route; the route is POST-only and this
    /// helper's default matters little, but a mounted POST route reaches its
    /// handler) from unmounted (404). Three cases prove mount iff (Writer
    /// role AND compat flag): flag-on + writer mounts; flag-on + reader-only
    /// 404s (flag alone never mounts writer-side); flag-off + all-mode 404s.
    async fn push_status(cfg: &Config) -> StatusCode {
        let router = apply_aliases(Router::new(), cfg);
        let request = Request::builder()
            .method("POST")
            .uri("/loki/api/v1/push")
            .body(Body::empty())
            .expect("build request");
        router
            .with_state(test_state())
            .oneshot(request)
            .await
            .expect("router does not fail the request")
            .status()
    }

    #[tokio::test]
    async fn loki_push_mounts_with_flag_on_and_writer_subsystem() {
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::Writer,
            ..Config::default()
        };
        assert_ne!(push_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn loki_push_404s_with_flag_on_but_reader_only_mode() {
        // The flag alone never mounts the writer-side push route: reader-only
        // mode has no Writer subsystem, so the route stays absent even with
        // compat on — proving `CompatAndWriter`, never on the flag alone.
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::Reader,
            ..Config::default()
        };
        assert_eq!(push_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn loki_push_404s_with_flag_off_even_in_all_mode() {
        let cfg = Config {
            compat_endpoints: false,
            mode: Mode::All,
            ..Config::default()
        };
        assert_eq!(push_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    /// The Zipkin v2 JSON receiver (issue #75) shares the Loki push
    /// receiver's `Gate::CompatAndWriter` isolation — a POST probe on one of
    /// its two paths distinguishes mounted (not 404) from unmounted (404).
    async fn zipkin_status(cfg: &Config) -> StatusCode {
        let router = apply_aliases(Router::new(), cfg);
        let request = Request::builder()
            .method("POST")
            .uri("/api/v2/spans")
            .body(Body::empty())
            .expect("build request");
        router
            .with_state(test_state())
            .oneshot(request)
            .await
            .expect("router does not fail the request")
            .status()
    }

    #[tokio::test]
    async fn zipkin_mounts_with_flag_on_and_writer_subsystem() {
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::Writer,
            ..Config::default()
        };
        assert_ne!(zipkin_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn zipkin_404s_with_flag_on_but_reader_only_mode() {
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::Reader,
            ..Config::default()
        };
        assert_eq!(zipkin_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn zipkin_404s_with_flag_off_even_in_all_mode() {
        let cfg = Config {
            compat_endpoints: false,
            mode: Mode::All,
            ..Config::default()
        };
        assert_eq!(zipkin_status(&cfg).await, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn flag_on_but_writer_only_mode_leaves_the_compat_surfaces_unmounted() {
        // Mode invariant: the alias must 404 exactly where native does —
        // writer-only mode never mounts the Reader subsystem, so the
        // compat surfaces must not appear either, even with the flag on.
        let cfg = Config {
            compat_endpoints: true,
            mode: Mode::Writer,
            ..Config::default()
        };
        let router = apply_aliases(Router::new(), &cfg);
        assert_eq!(
            status(router.clone(), "/loki/api/v1/labels").await,
            StatusCode::NOT_FOUND
        );
        assert_eq!(status(router, "/api/search").await, StatusCode::NOT_FOUND);
    }

    /// Every route a query runs on can be ended, and none that stores
    /// something. The paths are written out, not read from a list.
    #[tokio::test]
    async fn every_query_route_is_guarded_and_no_route_that_stores() {
        let app = crate::subsystems::reader_router();
        let app = apply_aliases(
            app,
            &Config {
                compat_endpoints: true,
                ..Config::default()
            },
        );
        let app = app.with_state(test_state());
        let guarded = async |method: &str, path: &str| {
            let request = Request::builder().method(method).uri(path);
            let request = request.body(Body::empty()).unwrap();
            let answer = app.clone().oneshot(request).await.unwrap();
            assert_ne!(answer.status(), StatusCode::NOT_FOUND, "{path}");
            assert_ne!(answer.status(), StatusCode::METHOD_NOT_ALLOWED, "{path}");
            answer
                .extensions()
                .get::<crate::memory_limit::Guarded>()
                .is_some()
        };
        for path in [
            "/api/v1/query",
            "/api/v1/query_range",
            "/api/v1/series",
            "/api/v1/labels",
            "/api/v1/label/job/values",
            "/api/logs/v1/query",
            "/api/logs/v1/query_range",
            "/loki/api/v1/query",
            "/loki/api/v1/query_range",
            "/api/logs/v1/tail",
            "/loki/api/v1/tail",
            "/api/traces/v1/search",
            "/api/search",
            "/api/traces/v1/metrics/query_range",
            "/api/metrics/query_range",
            "/api/traces/v1/trace/0af7651916cd43dd8448eb211c80319c",
            "/api/traces/0af7651916cd43dd8448eb211c80319c",
            "/api/profiles/v1/render",
            "/api/profiles/v1/merge",
            "/pyroscope/render",
        ] {
            assert!(guarded("GET", path).await, "{path}");
        }
        assert!(!guarded("GET", "/api/echo").await, "it reads nothing");
        for prefix in ["/api/profiles/v1", ""] {
            for path in [
                "querier.v1.QuerierService/SelectSeries",
                "querier.v1.QuerierService/SelectMergeStacktraces",
                "settings.v1.SettingsService/Get",
                "adhocprofiles.v1.AdHocProfileService/Get",
            ] {
                let path = format!("{prefix}/{path}");
                assert!(guarded("POST", &path).await, "{path}");
            }
            for path in [
                "settings.v1.SettingsService/Set",
                "settings.v1.SettingsService/Delete",
                "adhocprofiles.v1.AdHocProfileService/Upload",
            ] {
                let path = format!("{prefix}/{path}");
                assert!(!guarded("POST", &path).await, "{path}");
            }
        }
    }
}
