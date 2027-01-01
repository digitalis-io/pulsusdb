//! `/api/traces/v1` — the M4 trace-by-ID fetch endpoints (issue #55,
//! docs/api.md §4.1). Thin handlers (`handlers.rs`): parse the hex trace
//! id (`params.rs`) → point-read via `TraceEngine` (`pulsus-read`) →
//! decode/dedup/merge/encode the OTLP `TracesData` (`assemble.rs`) →
//! negotiate the representation (`negotiate.rs`) → render errors as the
//! reference's bare `text/plain` body (`error.rs`, issue #384). All SQL/execution stays in `pulsus-read` — this module
//! only ever talks to it through `TraceEngine`'s public methods; all OTLP
//! shaping stays here so `pulsus-read` stays OTLP-agnostic (task-manager
//! adjudication on issue #55).
//!
//! `/api/traces/v1/search` (issue #57, docs/api.md §4.2) lives here too:
//! `search.rs` (handler), `params.rs` (search params), `legacy.rs`
//! (logfmt → TraceQL), `search_response.rs` (documented JSON shaping) —
//! planning/execution stay in `pulsus-read::traces`.
//!
//! The §4.3 tag-discovery routes (issue #58) follow the same split:
//! `tags.rs` (handlers), `tags_response.rs` (documented JSON shaping +
//! the stored type) — served from `tag_names`, `tag_values`,
//! `tag_bucket_values`, `service_bucket_resources` and `spans` via
//! `TraceEngine` (`tags.rs` says which read answers what).
//!
//! The §4.4 TraceQL metrics routes (issue #59) live in `metrics.rs`:
//! thin handlers over `pulsus-read`'s metrics planner/engine, encoding
//! through the shared `prom_api::encode` Prometheus matrix/vector
//! envelope.
//!
//! The §4.5 service-graph route (issue #173, M7-E1) lives in `graph.rs`: a
//! thin handler over `pulsus-read`'s `service_graph` statement over
//! `service_edges` and `spans`, shaping the native
//! `{"edges":[...],"truncated":...}` JSON envelope. No Tempo-compat alias.
//!
//! The §8.1 Tempo compat aliases (issue #61, T9) ship here too:
//! [`compat_router`] binds the eight pure aliases onto these same
//! handlers and the reshaping/constant ones onto `compat.rs`;
//! `crate::compat::apply_aliases` decides *whether* it gets merged
//! (`PULSUS_COMPAT_ENDPOINTS` + Reader-mode gating — the M1 Loki
//! precedent, see `logs_api/mod.rs`).

mod assemble;
mod compat;
mod engine;
mod error;
mod error_origins;
mod fetch_v2;
mod graph;
mod handlers;
mod intrinsics;
mod legacy;
mod metrics;
mod metrics_response;
mod negotiate;
mod params;
mod querytext;
mod search;
mod search_response;
mod tags;
mod tags_response;

use axum::Router;
use axum::routing::{MethodRouter, get};

use crate::app::AppState;

/// The native `/api/traces/v1` surface (docs/api.md §4.1-§4.4):
/// `GET`-only on all routes; the `/json` sibling forces the JSON
/// representation. `.route`-only composition — like `writer_router`, this
/// is not a pinned body in the #36 manifest.
pub(crate) fn router() -> Router<AppState> {
    mount_by_accept(Router::new(), Surface::Native)
        .route(
            "/api/traces/v1/trace/{traceId}/json",
            get(handlers::trace_by_id_json),
        )
        .route("/api/traces/v1/search", get(search::search))
        .route("/api/traces/v1/tags", get(tags::tags))
        .route("/api/traces/v1/tag/{tag}/values", get(tags::tag_values))
        .route(
            "/api/traces/v1/metrics/query_range",
            get(metrics::metrics_query_range),
        )
        .route("/api/traces/v1/metrics/query", get(metrics::metrics_query))
        // Service graph (M7-E1, issue #173): a PulsusDB-native surface with
        // NO Tempo-compat alias (the interop reference has no service-graph
        // HTTP endpoint), so it joins `router()` only, never `compat_router`.
        .route("/api/traces/v1/service_graph", get(graph::service_graph))
        // Issue #871: PulsusDB's own, as the service graph is.
        .route(
            "/api/traces/v1/error_origins",
            get(error_origins::error_origins),
        )
}

/// Where a route is mounted: under its own path, or as an alias.
#[derive(Clone, Copy, PartialEq)]
enum Surface {
    Native,
    Compat,
}

/// A path, where it is mounted, and its method and handler.
type ByAccept = (&'static str, Surface, fn() -> MethodRouter<AppState>);

/// The routes that serve a trace as JSON or protobuf by `Accept`.
/// They are mounted from here and [`vary_by_accept`] reads it: `route_inventory`
/// allows no other route whose path is not written at its `.route(`.
const BY_ACCEPT: &[ByAccept] = &[
    ("/api/traces/v1/trace/{traceId}", Surface::Native, || {
        get(handlers::trace_by_id)
    }),
    ("/api/traces/{traceId}", Surface::Compat, || {
        get(handlers::trace_by_id)
    }),
    ("/tempo/api/traces/{traceId}", Surface::Compat, || {
        get(handlers::trace_by_id)
    }),
    ("/api/v2/traces/{traceId}", Surface::Compat, || {
        get(handlers::trace_by_id_v2)
    }),
];

/// `router` with the routes of [`BY_ACCEPT`] that belong to `surface`.
fn mount_by_accept(mut router: Router<AppState>, surface: Surface) -> Router<AppState> {
    for (path, _, methods) in BY_ACCEPT.iter().filter(|(_, of, _)| *of == surface) {
        router = router.route(path, methods());
    }
    router
}

/// `Vary: accept` on every answer, whichever layer makes it, of a route in
/// [`BY_ACCEPT`]: outside the deadline and the authentication (issue #990).
/// Not on a 405, which is the same whatever `Accept` says.
pub(crate) async fn vary_by_accept(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let route = req.extensions().get::<axum::extract::MatchedPath>();
    let negotiates =
        route.is_some_and(|route| BY_ACCEPT.iter().any(|(path, ..)| *path == route.as_str()));
    let mut answer = next.run(req).await;
    if negotiates && answer.status() != axum::http::StatusCode::METHOD_NOT_ALLOWED {
        let accept = axum::http::HeaderValue::from_static("accept");
        answer
            .headers_mut()
            .insert(axum::http::header::VARY, accept);
    }
    answer
}

/// Issue #914: the routes of this surface that answer
/// `X-Pulsus-Explain: only`, native and compatibility, all `GET`; not
/// `/api/echo`, which reads nothing.
pub(crate) const EXPLAIN_ONLY_ROUTES: &[crate::middleware::ExplainOnlyRoute] = {
    use crate::middleware::Withholding::Engine;
    use axum::http::Method;
    &[
        (
            "/api/traces/v1/trace/{traceId}",
            Method::GET,
            Engine("trace"),
        ),
        (
            "/api/traces/v1/trace/{traceId}/json",
            Method::GET,
            Engine("trace"),
        ),
        ("/api/traces/v1/search", Method::GET, Engine("search")),
        ("/api/traces/v1/tags", Method::GET, Engine("tags")),
        (
            "/api/traces/v1/tag/{tag}/values",
            Method::GET,
            Engine("tag_values"),
        ),
        (
            "/api/traces/v1/metrics/query_range",
            Method::GET,
            Engine("metrics"),
        ),
        (
            "/api/traces/v1/metrics/query",
            Method::GET,
            Engine("metrics"),
        ),
        (
            "/api/traces/v1/service_graph",
            Method::GET,
            Engine("service_graph"),
        ),
        (
            "/api/traces/v1/error_origins",
            Method::GET,
            Engine("error_origins"),
        ),
        ("/api/traces/{traceId}", Method::GET, Engine("trace")),
        ("/api/traces/{traceId}/json", Method::GET, Engine("trace")),
        ("/tempo/api/traces/{traceId}", Method::GET, Engine("trace")),
        ("/api/v2/traces/{traceId}", Method::GET, Engine("trace")),
        ("/api/search", Method::GET, Engine("search")),
        ("/api/search/tags", Method::GET, Engine("tags")),
        ("/api/v2/search/tags", Method::GET, Engine("tags")),
        (
            "/api/search/tag/{tag}/values",
            Method::GET,
            Engine("tag_values"),
        ),
        (
            "/api/v2/search/tag/{tag}/values",
            Method::GET,
            Engine("tag_values"),
        ),
        ("/api/metrics/query_range", Method::GET, Engine("metrics")),
        ("/api/metrics/query", Method::GET, Engine("metrics")),
        (
            "/tempo/api/metrics/query_range",
            Method::GET,
            Engine("metrics"),
        ),
        ("/tempo/api/metrics/query", Method::GET, Engine("metrics")),
    ]
};

/// The Tempo-compat alias surface (docs/api.md §8.1, issue #61) — 14
/// `GET` routes, all literal paths (so the #36 drift guard extracts them
/// directly; no mount helper, no pinning needed). Eight are pure route
/// bindings onto the native handlers (byte-identical responses by
/// construction — same fn, same plan); the four tag-discovery aliases
/// reshape to Tempo's v1 flat / v2 (no `truncated`) wire shapes
/// (`compat.rs`); `/api/echo` is a constant. The fourteenth,
/// `/api/v2/traces/{traceId}` (issue #474), carries its own envelope
/// (`fetch_v2.rs`) and answers `200` with an empty trace where its v1
/// twin answers `404`. Mounting this router at all
/// is `crate::compat::apply_aliases`'s job (flag + Reader-mode gated);
/// this fn just builds the route set. The alias `/api/traces/{traceId}`
/// coexists with native `/api/traces/v1/...`: the literal `v1` segment
/// wins over the `{traceId}` param (docs/api.md §8.1's routing note).
pub(crate) fn compat_router() -> Router<AppState> {
    mount_by_accept(Router::new(), Surface::Compat)
        .route(
            "/api/traces/{traceId}/json",
            get(handlers::trace_by_id_json),
        )
        .route("/api/search", get(search::search))
        .route("/api/search/tags", get(compat::tags_v1))
        .route("/api/search/tag/{tag}/values", get(compat::tag_values_v1))
        .route("/api/v2/search/tags", get(compat::tags_v2))
        .route(
            "/api/v2/search/tag/{tag}/values",
            get(compat::tag_values_v2),
        )
        .route(
            "/api/metrics/query_range",
            get(metrics::metrics_query_range),
        )
        .route("/api/metrics/query", get(metrics::metrics_query))
        .route(
            "/tempo/api/metrics/query_range",
            get(metrics::metrics_query_range),
        )
        .route("/tempo/api/metrics/query", get(metrics::metrics_query))
}

/// The compatibility echo: it reads nothing, so it is not behind the memory
/// guard as [`compat_router`] is.
pub(crate) fn echo_router() -> Router<AppState> {
    Router::new().route("/api/echo", get(compat::echo))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #990: the routes that answer by `Accept` are mounted from
    /// [`BY_ACCEPT`], which the header is read from as well; no route is
    /// mounted beside it with a handler that negotiates.
    #[test]
    fn a_route_that_negotiates_is_declared_once() {
        let of = |surface| {
            let rows = BY_ACCEPT.iter().filter(move |(_, of, _)| *of == surface);
            rows.map(|(path, ..)| *path).collect::<Vec<_>>()
        };
        let source = include_str!("mod.rs");
        let code = source.split("#[cfg(test)]").next().unwrap();
        let handlers = ["handlers::trace_by_id)", "handlers::trace_by_id_v2)"];
        let named = handlers.map(|handler| code.matches(handler).count());
        assert_eq!(named.iter().sum::<usize>(), BY_ACCEPT.len());
        assert_eq!(of(Surface::Native), ["/api/traces/v1/trace/{traceId}"]);
        let aliases = [
            "/api/traces/{traceId}",
            "/tempo/api/traces/{traceId}",
            "/api/v2/traces/{traceId}",
        ];
        assert_eq!(of(Surface::Compat), aliases);
    }

    #[test]
    fn router_constructs_without_panicking() {
        let _ = router();
    }

    /// Issue #914 part 4: the routes that answer `X-Pulsus-Explain: only`,
    /// and each one's stage name.
    const LISTED: [(&str, &str); 22] = [
        ("/api/traces/v1/trace/{traceId}", "trace"),
        ("/api/traces/v1/trace/{traceId}/json", "trace"),
        ("/api/traces/v1/search", "search"),
        ("/api/traces/v1/tags", "tags"),
        ("/api/traces/v1/tag/{tag}/values", "tag_values"),
        ("/api/traces/v1/metrics/query_range", "metrics"),
        ("/api/traces/v1/metrics/query", "metrics"),
        ("/api/traces/v1/service_graph", "service_graph"),
        ("/api/traces/v1/error_origins", "error_origins"),
        ("/api/traces/{traceId}", "trace"),
        ("/api/traces/{traceId}/json", "trace"),
        ("/tempo/api/traces/{traceId}", "trace"),
        ("/api/v2/traces/{traceId}", "trace"),
        ("/api/search", "search"),
        ("/api/search/tags", "tags"),
        ("/api/v2/search/tags", "tags"),
        ("/api/search/tag/{tag}/values", "tag_values"),
        ("/api/v2/search/tag/{tag}/values", "tag_values"),
        ("/api/metrics/query_range", "metrics"),
        ("/api/metrics/query", "metrics"),
        ("/tempo/api/metrics/query_range", "metrics"),
        ("/tempo/api/metrics/query", "metrics"),
    ];

    /// **U7 (issue #914 part 4)**: the listed routes are exactly these, all
    /// `GET`; `/api/echo` is not listed.
    #[test]
    fn explain_only_routes_are_exactly_these() {
        use crate::middleware::Withholding;
        use axum::http::Method;
        let mut want: Vec<String> = Vec::new();
        for (pattern, name) in LISTED {
            want.push(format!("GET {pattern} {:?}", Withholding::Engine(name)));
            assert_eq!(
                crate::middleware::explain_only_route(pattern, &Method::GET),
                Some(Withholding::Engine(name)),
                "GET {pattern}"
            );
        }
        want.sort();
        let mut got: Vec<String> = EXPLAIN_ONLY_ROUTES
            .iter()
            .map(|(p, m, w)| format!("{m} {p} {w:?}"))
            .collect();
        got.sort();
        assert_eq!(got, want);
        assert_eq!(
            crate::middleware::explain_only_route("/api/echo", &Method::GET),
            None
        );
    }

    /// **U8 (issue #914 part 4)**: every listed route, sent with
    /// `X-Pulsus-Explain: only` through the whole router to a server whose
    /// pool reaches a stub that counts every request on arrival, answers
    /// the explain envelope and sends nothing, the pool's own connection
    /// check included in the count from before the requests. Control: one
    /// plain request reaches the stub.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_explain_only_request_sends_nothing_on_any_listed_route() {
        use crate::peer_api::stub_server::{Mode, StubServer};
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        let stub = StubServer::start(Mode::Code(60));
        let pool = pulsus_clickhouse::ChPool::connect(pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: stub.addr.port(),
                zone: None,
            }],
            database: "default".to_string(),
            pool_size: 4,
            query_timeout: std::time::Duration::from_secs(30),
            ..pulsus_clickhouse::ChConnConfig::default()
        })
        .await
        .expect("a pool over the stub");
        let peers = pulsus_recent::peer::Peers::new(pulsus_recent::peer::PeerConfig::new(
            "a",
            vec![("a".to_string(), "127.0.0.1:1".to_string())],
            None,
            "test",
        ));
        let state = crate::app::test_state_with_recent(&peers);
        *state.pool.write().await = Some(std::sync::Arc::new(pool));
        let mut config = (*state.config).clone();
        config.compat_endpoints = true;
        let router = crate::app::build_router(state, &config).expect("the router");
        let now = 1_765_000_000i64;
        let window = format!("start={}&end={now}", now - 3_600);
        let send = |path: String, only: bool| {
            let router = router.clone();
            async move {
                let mut req = Request::get(path.as_str());
                if only {
                    req = req.header("x-pulsus-explain", "only");
                }
                let res = router
                    .oneshot(req.body(Body::empty()).expect("a request"))
                    .await
                    .expect("a response");
                let status = res.status();
                let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                    .await
                    .expect("the body");
                (status, String::from_utf8_lossy(&body).to_string())
            }
        };
        let before = stub.arrived();
        for (pattern, name) in LISTED {
            let path = pattern
                .replace("{traceId}", "0123456789abcdef0123456789abcdef")
                .replace("{tag}", "resource.service.name");
            let query = match name {
                "search" => format!("q=%7B%7D&{window}"),
                "metrics" => format!("q=%7B%7D%20%7C%20rate%28%29&{window}&step=60"),
                "service_graph" | "error_origins" => window.clone(),
                _ => String::new(),
            };
            let (status, body) = send(format!("{path}?{query}"), true).await;
            assert_eq!(status, axum::http::StatusCode::OK, "{path}: {body}");
            assert!(
                body.starts_with(r#"{"status":"success","data":{"resultType":"explain""#),
                "{path}: {body}"
            );
        }
        assert_eq!(
            stub.arrived(),
            before,
            "an explain-only request reached the stub"
        );
        let _ = send("/api/traces/v1/tags".to_string(), false).await;
        assert!(
            stub.arrived() > before,
            "the plain request reaches the stub"
        );
    }

    /// Guards the alias/native route-overlap edge case (issue #61 plan
    /// risk 1): `/api/traces/{traceId}` vs `/api/traces/v1/trace/...`
    /// must coexist — a matchit conflict would panic at construction.
    #[test]
    fn compat_router_constructs_without_panicking() {
        let _ = compat_router();
    }

    #[test]
    fn native_and_compat_routers_merge_without_conflicts() {
        let _ = router().merge(compat_router());
    }
}
