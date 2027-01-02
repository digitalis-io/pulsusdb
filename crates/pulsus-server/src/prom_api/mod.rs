//! `/api/v1/*` — the standard Prometheus HTTP API (issue #32, docs/api.md
//! §3). This **is** PulsusDB's native metrics API — there are no compat
//! aliases here (M2 decomposition: `PULSUS_COMPAT_ENDPOINTS` never touches
//! this module). Thin handlers (`handlers.rs`): parse params (`params.rs`)
//! → parse PromQL (`pulsus-promql`) → dispatch to `MetricsEngine`
//! (`pulsus-read`) → encode the envelope (`encode.rs`, `error.rs`). All
//! planning/SQL/execution stays in `pulsus-read`/`pulsus-promql` — this
//! module only ever talks to them through `MetricsEngine`'s public
//! methods.
//!
//! Structurally mirrors `logs_api/` (`params.rs`/`error.rs`/`encode.rs`/
//! `handlers.rs` split; one shared GET+POST param core over
//! `Vec<(String,String)>`; a streaming `unfold`-based encoder), but is
//! **fully self-contained** — no shared helpers with `logs_api`, even
//! where the shapes are near-identical (architect plan: coders may be
//! editing `logs_api/` concurrently; a dedupe follow-up is tracked
//! separately, out of scope for this issue). Two things are deliberately
//! *not* copied from `logs_api` because Prometheus's wire contract
//! differs: the error envelope has no `position` field (`error.rs`), and
//! float/timestamp formatting reproduces Go `strconv`/`jsonutil` exactly,
//! not Rust `Display` (`encode.rs`).
//!
//! Out of scope (architect plan): tier/rollup routing and any
//! `exactness != "raw-exact"` value (M3); PromQL parsing/planning/
//! evaluation itself, the #30 cache internals (consumed, not built here);
//! native histograms, real exemplar data, `/api/v1/write` (#28),
//! `/api/v1/rules` (M7).

// `pub(crate)`: the TraceQL metrics endpoints (`traces_api::metrics`,
// issue #59) reuse `encode::query_response` — their responses are the
// same Prometheus matrix/vector envelope byte-for-byte.
pub(crate) mod encode;
mod engine;
mod error;
mod handlers;
pub(crate) mod params;

pub(crate) use error::envelope_response;

use axum::Router;
use axum::routing::get;

use crate::app::AppState;

/// Mounts the full `/api/v1` route/method matrix (docs/api.md §3): `GET|POST`
/// on `query`/`query_range`/`labels`/`series`/`query_exemplars`,
/// `GET`-only on `label/{name}/values`/`metadata`/`status/*`. Any other
/// method on a mounted path is a 405; any method on an unmounted path
/// (writer-only mode) is a 404 — reader-router-only mount, exactly like
/// `logs_api::router`.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/query",
            get(handlers::query).post(handlers::query_post),
        )
        .route(
            "/api/v1/query_range",
            get(handlers::query_range).post(handlers::query_range_post),
        )
        .route(
            "/api/v1/labels",
            get(handlers::labels).post(handlers::labels_post),
        )
        .route("/api/v1/label/{name}/values", get(handlers::label_values))
        .route(
            "/api/v1/series",
            get(handlers::series).post(handlers::series_post),
        )
        .route("/api/v1/metadata", get(handlers::metadata))
        .route(
            "/api/v1/query_exemplars",
            get(handlers::query_exemplars).post(handlers::query_exemplars_post),
        )
        .route("/api/v1/status/buildinfo", get(handlers::status_buildinfo))
        .route("/api/v1/status/config", get(handlers::status_config))
        .route("/api/v1/status/flags", get(handlers::status_flags))
        .route(
            "/api/v1/status/runtimeinfo",
            get(handlers::status_runtimeinfo),
        )
        .route("/api/v1/status/tsdb", get(handlers::status_tsdb))
}

/// Issue #914: the routes of this surface that answer
/// `X-Pulsus-Explain: only`, one row per method.
pub(crate) const EXPLAIN_ONLY_ROUTES: &[crate::middleware::ExplainOnlyRoute] = {
    use crate::middleware::Withholding::{Engine, Handler};
    use axum::http::Method;
    &[
        ("/api/v1/query", Method::GET, Handler),
        ("/api/v1/query", Method::POST, Handler),
        ("/api/v1/query_range", Method::GET, Handler),
        ("/api/v1/query_range", Method::POST, Handler),
        ("/api/v1/labels", Method::GET, Engine("labels")),
        ("/api/v1/labels", Method::POST, Engine("labels")),
        (
            "/api/v1/label/{name}/values",
            Method::GET,
            Engine("label_values"),
        ),
        ("/api/v1/series", Method::GET, Engine("series")),
        ("/api/v1/series", Method::POST, Engine("series")),
        ("/api/v1/metadata", Method::GET, Engine("metadata")),
        ("/api/v1/query_exemplars", Method::GET, Engine("exemplars")),
        ("/api/v1/query_exemplars", Method::POST, Engine("exemplars")),
    ]
};

/// The one seam `middleware::RequestDeadline` uses to answer a
/// request-deadline breach on the PromQL query surface (issue #471 M2):
/// `503` with `Content-Type: application/json` and the same three-field
/// error envelope every other error on this surface carries.
///
/// `error` stays a private module — this keeps the envelope's shape in one
/// place rather than letting the middleware hand-build a body that would
/// then be free to drift from `ApiError`'s.
pub(crate) fn deadline_response(budget: std::time::Duration) -> axum::response::Response {
    use axum::response::IntoResponse;
    error::ApiError::Deadline(error::DeadlineProducer::ServerRequest(budget)).into_response()
}

/// Issue #990.
pub(crate) fn memory_response(message: String) -> axum::response::Response {
    use axum::response::IntoResponse;
    error::ApiError::Memory(message).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn router_constructs_without_panicking() {
        let _ = router();
    }

    /// **A10 (issue #914)**: the listed routes are exactly these.
    #[test]
    fn explain_only_routes_are_exactly_these() {
        use crate::middleware::Withholding::{self, Engine, Handler};
        use axum::http::Method;
        let want: [(Method, &str, Withholding); 12] = [
            (Method::GET, "/api/v1/query", Handler),
            (Method::POST, "/api/v1/query", Handler),
            (Method::GET, "/api/v1/query_range", Handler),
            (Method::POST, "/api/v1/query_range", Handler),
            (Method::GET, "/api/v1/labels", Engine("labels")),
            (Method::POST, "/api/v1/labels", Engine("labels")),
            (
                Method::GET,
                "/api/v1/label/{name}/values",
                Engine("label_values"),
            ),
            (Method::GET, "/api/v1/series", Engine("series")),
            (Method::POST, "/api/v1/series", Engine("series")),
            (Method::GET, "/api/v1/metadata", Engine("metadata")),
            (Method::GET, "/api/v1/query_exemplars", Engine("exemplars")),
            (Method::POST, "/api/v1/query_exemplars", Engine("exemplars")),
        ];
        let mut got: Vec<String> = EXPLAIN_ONLY_ROUTES
            .iter()
            .map(|(p, m, w)| format!("{m} {p} {w:?}"))
            .collect();
        got.sort();
        let mut expected: Vec<String> = want
            .iter()
            .map(|(m, p, w)| format!("{m} {p} {w:?}"))
            .collect();
        expected.sort();
        assert_eq!(got, expected);
        for (method, path, weight) in &want {
            assert_eq!(
                crate::middleware::explain_only_route(path, method),
                Some(*weight),
                "{method} {path}"
            );
        }
    }
}

// Issue #917: the memory route's in-process suite. Declared last: a body-less
// `#[cfg(test)] mod` ahead of `router()` would read, to the route inventory's
// scan, as a test block running to the next brace.
#[cfg(test)]
mod promql_recent_tests;

/// Issue #1147: what depends on the time of a request about emissions.
#[cfg(test)]
mod carbonql_clock_tests;
