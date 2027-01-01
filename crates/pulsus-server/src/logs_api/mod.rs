//! `/api/logs/v1` — the five M1 core LogQL query endpoints (issue #13,
//! docs/api.md §2). Thin handlers (`handlers.rs`): parse params
//! (`params.rs`) → parse LogQL (`pulsus-logql`) → dispatch to `LogQlEngine`
//! (`pulsus-read`) → encode the envelope (`encode.rs`, `error.rs`). All
//! planning/SQL/execution stays in `pulsus-read` — this module only ever
//! talks to it through `LogQlEngine`'s public methods.
//!
//! The `/loki/api/v1/*` M1 query aliases (docs/api.md §8.1) ship **here**:
//! [`mount_log_query_routes`] is the single source of truth for the five
//! routes' method matrix, shared by [`router`] (native) and
//! [`compat_router`] (alias) so the two surfaces cannot drift apart.
//! `compat.rs` only decides *whether* [`compat_router`] gets merged in
//! (flag + mode gating) — it never duplicates the route list itself.
//!
//! Issue #74 (M6-11) adds `/tail` (WebSocket, §2.4) and `/stats` (§2.5)
//! plus their `/loki/api/v1/{tail,index/stats}` aliases. Issue #169 (M7)
//! adds the first drilldown endpoint, `/volume` (§2.6), with its
//! `/loki/api/v1/index/volume` alias. Neither alias suffix is a prefix
//! swap of its native path (`/index/stats` vs `/stats`, `/index/volume`
//! vs `/volume`), so those routes mount explicitly below rather than
//! through [`mount_log_query_routes`]. Issue #170 (M7) adds
//! `/detected_labels` + `/detected_fields` (§2.6) — both aliases ARE pure
//! prefix swaps, mounted via [`mount_detected_routes`] on both surfaces.
//! Issue #171 (M7-C3) adds `/patterns` (§2.6) with its `/loki/api/v1/patterns`
//! alias (also a pure prefix swap, mounted explicitly on both surfaces).

mod detected;
mod encode;
mod engine;
pub(crate) mod error;
mod handlers;
pub(crate) mod params;
mod patterns;
mod stats;
mod tail;
mod volume;

use axum::Router;
use axum::routing::get;
use pulsus_logql::{Expr, LogExpr};

use crate::app::AppState;

/// Mounts the five log-query routes under `prefix` (no trailing slash),
/// e.g. `/api/logs/v1` (native) or `/loki/api/v1` (compat alias, issue #14).
/// Full method matrix, pinned identically for both surfaces: `GET|POST` on
/// `/query_range` and `/query` (issue #13 architect plan amendment 3 §2,
/// ratified by task-manager, reversing amendment 1's M1 GET-only deferral
/// for those two) and `GET|POST` on `/labels` and `/series` (pinned
/// `GET|POST` from amendment 1 onward, per api.md §2.3). `label/{name}/values`
/// joined them in issue #406 Part B2 — the reference registers it
/// `Methods("GET","POST")` (`pkg/loki/modules.go:687`, `:1365` @ v3.7.4
/// `b318f282`) and answered a form POST `200` where we answered `405`.
/// Any other method on a mounted path is a 405; any method on an unmounted
/// path (alias off, or writer-only mode) is a 404.
fn mount_log_query_routes(router: Router<AppState>, prefix: &str) -> Router<AppState> {
    router
        .route(
            &format!("{prefix}/query_range"),
            get(handlers::query_range).post(handlers::query_range_post),
        )
        .route(
            &format!("{prefix}/query"),
            get(handlers::query).post(handlers::query_post),
        )
        .route(
            &format!("{prefix}/labels"),
            get(handlers::labels_get).post(handlers::labels_post),
        )
        .route(
            &format!("{prefix}/label/{{name}}/values"),
            get(handlers::label_values).post(handlers::label_values_post),
        )
        .route(
            &format!("{prefix}/series"),
            get(handlers::series_get).post(handlers::series_post),
        )
}

/// Mounts the two detected-labels/fields drilldown routes under `prefix`
/// (issue #170, docs/api.md §2.6): `GET|POST` form-encoded on both (the
/// `/labels`/`/series` precedent). Unlike `/index/stats`/`/index/volume`,
/// both `/loki/api/v1` aliases ARE pure prefix swaps, so one helper
/// serves both surfaces — the same cannot-drift-apart rationale as
/// [`mount_log_query_routes`].
fn mount_detected_routes(router: Router<AppState>, prefix: &str) -> Router<AppState> {
    router
        .route(
            &format!("{prefix}/detected_labels"),
            get(detected::detected_labels).post(detected::detected_labels_post),
        )
        .route(
            &format!("{prefix}/detected_fields"),
            get(detected::detected_fields).post(detected::detected_fields_post),
        )
        .route(
            &format!("{prefix}/detected_field/{{name}}/values"),
            get(detected::detected_field_values).post(detected::detected_field_values_post),
        )
}

/// `query=` as an OPTIONAL matchers-only selector — the ONE parse-and-
/// shape seam shared by `/labels`, `/label/{name}/values` and
/// `/detected_labels` (issue #482), so the three cannot drift in what
/// they accept or in the error text they emit. `None` and `Some("")` are
/// both the unscoped form (§2's present-but-empty rule).
///
/// Callers must run this BEFORE `parse_bounds_ordered`: a request bad in
/// both ways must answer the selector error, or the cross-endpoint
/// identity fails on exactly that input.
pub(crate) fn parse_optional_selector(
    pairs: &[(String, String)],
) -> Result<Option<Expr>, error::ApiError> {
    match params::get(pairs, "query") {
        None | Some("") => Ok(None),
        Some(q) => Ok(Some(Expr::Log(LogExpr {
            selector: pulsus_logql::parse_selector(q)?,
            pipeline: Vec::new(),
        }))),
    }
}

/// Parses a LogQL query and admits its iterative walks (issue #272).
///
/// **ORDER IS LOAD-BEARING.** #279's 131,072-byte query-text cap lives
/// INSIDE `parse` (`pulsus-logql`'s `limits.rs`, reached from
/// `parser.rs`) and answers 400 with the reference's verbatim
/// message. Admission therefore runs only on input `parse` has ACCEPTED,
/// so its 422 can never pre-empt that 400.
///
/// Every accepted query is `< MAX_QUERY_BYTES` and the walk threshold is
/// above `2 x` that, so the refusal below is **execution-dead** through
/// this function (AC 6 clauses 3b/3c prove it: an exhaustive
/// monotonicity sweep plus a `const` endpoint relation). It is kept, not
/// deleted, because it is the runtime half of the L1-L5 memory argument
/// and because a future caller that does not go through `parse` must
/// still be refused rather than abort.
pub(crate) fn parse_logql(query: &str) -> Result<pulsus_logql::Expr, error::ApiError> {
    let expr = pulsus_logql::parse(query)?;
    pulsus_read::logql::admit_logql_walk(query)
        .map_err(pulsus_read::logql::ReadError::QueryTooBroad)?;
    Ok(expr)
}

/// The native `/api/logs/v1` surface (docs/api.md §2.1-2.6): the five
/// query routes via [`mount_log_query_routes`], the two detected
/// drilldown routes via [`mount_detected_routes`] (issue #170), plus
/// `/tail` (WebSocket, issue #74), `/stats`, `/volume` (issue #169) and
/// `/patterns` (issue #171) mounted explicitly. Issue #406 Part B2 added
/// `POST` to the last three (the reference registers all of them
/// `Methods("GET","POST")`, `pkg/loki/modules.go:690-692` @ v3.7.4
/// `b318f282`); `/tail` stays `GET`-only, because its upstream `POST`
/// registration is nominal — a POST cannot carry a WebSocket handshake and
/// the reference answers `400`, measured 2026-08-10.
pub(crate) fn router() -> Router<AppState> {
    let router = mount_log_query_routes(Router::new(), "/api/logs/v1")
        .route("/api/logs/v1/tail", get(tail::tail))
        .route(
            "/api/logs/v1/stats",
            get(stats::stats).post(stats::stats_post),
        )
        .route(
            "/api/logs/v1/volume",
            get(volume::volume).post(volume::volume_post),
        )
        .route(
            "/api/logs/v1/patterns",
            get(patterns::patterns).post(patterns::patterns_post),
        );
    mount_detected_routes(router, "/api/logs/v1")
}

/// Issue #914: the routes of this surface that answer
/// `X-Pulsus-Explain: only`, native and alias, `GET` and `POST`; not the
/// live tail.
pub(crate) const EXPLAIN_ONLY_ROUTES: &[crate::middleware::ExplainOnlyRoute] = {
    use crate::middleware::Withholding::Engine;
    use axum::http::Method;
    &[
        (
            "/api/logs/v1/query_range",
            Method::GET,
            Engine("query_range"),
        ),
        (
            "/api/logs/v1/query_range",
            Method::POST,
            Engine("query_range"),
        ),
        ("/api/logs/v1/query", Method::GET, Engine("query")),
        ("/api/logs/v1/query", Method::POST, Engine("query")),
        ("/api/logs/v1/labels", Method::GET, Engine("labels")),
        ("/api/logs/v1/labels", Method::POST, Engine("labels")),
        (
            "/api/logs/v1/label/{name}/values",
            Method::GET,
            Engine("label_values"),
        ),
        (
            "/api/logs/v1/label/{name}/values",
            Method::POST,
            Engine("label_values"),
        ),
        ("/api/logs/v1/series", Method::GET, Engine("series")),
        ("/api/logs/v1/series", Method::POST, Engine("series")),
        ("/api/logs/v1/stats", Method::GET, Engine("stats")),
        ("/api/logs/v1/stats", Method::POST, Engine("stats")),
        ("/api/logs/v1/volume", Method::GET, Engine("volume")),
        ("/api/logs/v1/volume", Method::POST, Engine("volume")),
        ("/api/logs/v1/patterns", Method::GET, Engine("patterns")),
        ("/api/logs/v1/patterns", Method::POST, Engine("patterns")),
        (
            "/api/logs/v1/detected_labels",
            Method::GET,
            Engine("detected_labels"),
        ),
        (
            "/api/logs/v1/detected_labels",
            Method::POST,
            Engine("detected_labels"),
        ),
        (
            "/api/logs/v1/detected_fields",
            Method::GET,
            Engine("detected_fields"),
        ),
        (
            "/api/logs/v1/detected_fields",
            Method::POST,
            Engine("detected_fields"),
        ),
        (
            "/api/logs/v1/detected_field/{name}/values",
            Method::GET,
            Engine("detected_field_values"),
        ),
        (
            "/api/logs/v1/detected_field/{name}/values",
            Method::POST,
            Engine("detected_field_values"),
        ),
        (
            "/loki/api/v1/query_range",
            Method::GET,
            Engine("query_range"),
        ),
        (
            "/loki/api/v1/query_range",
            Method::POST,
            Engine("query_range"),
        ),
        ("/loki/api/v1/query", Method::GET, Engine("query")),
        ("/loki/api/v1/query", Method::POST, Engine("query")),
        ("/loki/api/v1/labels", Method::GET, Engine("labels")),
        ("/loki/api/v1/labels", Method::POST, Engine("labels")),
        (
            "/loki/api/v1/label/{name}/values",
            Method::GET,
            Engine("label_values"),
        ),
        (
            "/loki/api/v1/label/{name}/values",
            Method::POST,
            Engine("label_values"),
        ),
        ("/loki/api/v1/series", Method::GET, Engine("series")),
        ("/loki/api/v1/series", Method::POST, Engine("series")),
        ("/loki/api/v1/index/stats", Method::GET, Engine("stats")),
        ("/loki/api/v1/index/stats", Method::POST, Engine("stats")),
        ("/loki/api/v1/index/volume", Method::GET, Engine("volume")),
        ("/loki/api/v1/index/volume", Method::POST, Engine("volume")),
        ("/loki/api/v1/patterns", Method::GET, Engine("patterns")),
        ("/loki/api/v1/patterns", Method::POST, Engine("patterns")),
        (
            "/loki/api/v1/detected_labels",
            Method::GET,
            Engine("detected_labels"),
        ),
        (
            "/loki/api/v1/detected_labels",
            Method::POST,
            Engine("detected_labels"),
        ),
        (
            "/loki/api/v1/detected_fields",
            Method::GET,
            Engine("detected_fields"),
        ),
        (
            "/loki/api/v1/detected_fields",
            Method::POST,
            Engine("detected_fields"),
        ),
        (
            "/loki/api/v1/detected_field/{name}/values",
            Method::GET,
            Engine("detected_field_values"),
        ),
        (
            "/loki/api/v1/detected_field/{name}/values",
            Method::POST,
            Engine("detected_field_values"),
        ),
    ]
};

/// The `/loki/api/v1/*` compat alias surface (docs/api.md §8.1, issue #14).
/// Same handler fns, same method matrix as [`router`] — responses are
/// byte-identical to native, including `X-Pulsus-Explain` passthrough,
/// because the two surfaces are pure route bindings onto the same handlers.
/// Mounting this router at all is `compat.rs`'s job (flag + Reader-mode
/// gated); this fn just builds the route set.
pub(crate) fn compat_router() -> Router<AppState> {
    let router = mount_log_query_routes(Router::new(), "/loki/api/v1")
        // Issue #74: the M6 aliases. `/index/stats` is deliberately NOT
        // derived from the native `/stats` path — the alias suffix is not
        // a prefix swap (docs/api.md §8.1's M6 row). Issue #169: the M7
        // `/index/volume` alias follows the same irregular-suffix rule.
        .route("/loki/api/v1/tail", get(tail::tail))
        .route(
            "/loki/api/v1/index/stats",
            get(stats::stats).post(stats::stats_post),
        )
        .route(
            "/loki/api/v1/index/volume",
            get(volume::volume).post(volume::volume_post),
        )
        // Issue #171: `/loki/api/v1/patterns` IS a pure prefix swap of the
        // native `/patterns` (docs/api.md §8.1's M7 row), unlike the irregular
        // `/index/stats`/`/index/volume` aliases.
        .route(
            "/loki/api/v1/patterns",
            get(patterns::patterns).post(patterns::patterns_post),
        );
    mount_detected_routes(router, "/loki/api/v1")
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use pulsus_config::Config;
    use std::sync::Arc;
    use tokio::sync::RwLock;
    use tower::ServiceExt;

    use crate::app::BuildInfo;
    use crate::ingest::{MetricWriterSink, TraceWriterSink, WriterSink};

    #[test]
    fn router_constructs_without_panicking() {
        let _ = router();
    }

    /// **U8 (issue #914 part 3)**: the listed routes are exactly these, each
    /// on `GET` and `POST`; the live tail is not listed.
    #[test]
    fn explain_only_routes_are_exactly_these() {
        use crate::middleware::Withholding;
        use axum::http::Method;
        const PATTERNS: [(&str, &str); 22] = [
            ("/api/logs/v1/query_range", "query_range"),
            ("/api/logs/v1/query", "query"),
            ("/api/logs/v1/labels", "labels"),
            ("/api/logs/v1/label/{name}/values", "label_values"),
            ("/api/logs/v1/series", "series"),
            ("/api/logs/v1/stats", "stats"),
            ("/api/logs/v1/volume", "volume"),
            ("/api/logs/v1/patterns", "patterns"),
            ("/api/logs/v1/detected_labels", "detected_labels"),
            ("/api/logs/v1/detected_fields", "detected_fields"),
            (
                "/api/logs/v1/detected_field/{name}/values",
                "detected_field_values",
            ),
            ("/loki/api/v1/query_range", "query_range"),
            ("/loki/api/v1/query", "query"),
            ("/loki/api/v1/labels", "labels"),
            ("/loki/api/v1/label/{name}/values", "label_values"),
            ("/loki/api/v1/series", "series"),
            ("/loki/api/v1/index/stats", "stats"),
            ("/loki/api/v1/index/volume", "volume"),
            ("/loki/api/v1/patterns", "patterns"),
            ("/loki/api/v1/detected_labels", "detected_labels"),
            ("/loki/api/v1/detected_fields", "detected_fields"),
            (
                "/loki/api/v1/detected_field/{name}/values",
                "detected_field_values",
            ),
        ];
        let mut want: Vec<String> = Vec::new();
        for (pattern, name) in PATTERNS {
            for method in [Method::GET, Method::POST] {
                want.push(format!(
                    "{method} {pattern} {:?}",
                    Withholding::Engine(name)
                ));
                assert_eq!(
                    crate::middleware::explain_only_route(pattern, &method),
                    Some(Withholding::Engine(name)),
                    "{method} {pattern}"
                );
            }
        }
        want.sort();
        let mut got: Vec<String> = EXPLAIN_ONLY_ROUTES
            .iter()
            .map(|(p, m, w)| format!("{m} {p} {w:?}"))
            .collect();
        got.sort();
        assert_eq!(got.len(), 44);
        assert_eq!(got, want);
        for tail in ["/api/logs/v1/tail", "/loki/api/v1/tail"] {
            assert_eq!(
                crate::middleware::explain_only_route(tail, &Method::GET),
                None,
                "{tail}"
            );
        }
    }

    /// **U13 (issue #914 part 3)**: every listed route, `GET` and `POST`,
    /// sent with `X-Pulsus-Explain: only` through the whole router to a
    /// server whose pool reaches a stub that counts every request on
    /// arrival, answers the explain envelope and sends nothing, counted
    /// from after the pool's connection check. Control: one plain request
    /// reaches the stub.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_explain_only_request_sends_nothing_on_any_listed_route() {
        use crate::peer_api::stub_server::{Mode, StubServer};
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
        *state.pool.write().await = Some(Arc::new(pool));
        let mut config = (*state.config).clone();
        config.compat_endpoints = true;
        let router = crate::app::build_router(state, &config).expect("the router");
        let now: i64 = 1_765_000_000_000_000_000;
        let (start, end) = ((now - 3_600_000_000_000).to_string(), now.to_string());
        let send = |method: &'static str, path: String, form: String, only: bool| {
            let router = router.clone();
            async move {
                let mut req = Request::builder().method(method);
                let body = if method == "POST" {
                    req = req
                        .uri(path.as_str())
                        .header("content-type", "application/x-www-form-urlencoded");
                    Body::from(form)
                } else {
                    req = req.uri(format!("{path}?{form}"));
                    Body::empty()
                };
                if only {
                    req = req.header("x-pulsus-explain", "only");
                }
                let res = router
                    .oneshot(req.body(body).expect("a request"))
                    .await
                    .expect("a response");
                let status = res.status();
                let bytes = to_bytes(res.into_body(), usize::MAX)
                    .await
                    .expect("the body");
                (status, String::from_utf8_lossy(&bytes).to_string())
            }
        };
        let selector = "%7Bapp%3D%22a%22%7D";
        let before = stub.arrived();
        for (pattern, method, w) in EXPLAIN_ONLY_ROUTES {
            let crate::middleware::Withholding::Engine(name) = w else {
                panic!("{pattern}: {w:?}");
            };
            let path = pattern.replace("{name}", "level");
            let window = format!("start={start}&end={end}");
            let form = match *name {
                "query" => {
                    format!("query=sum%28count_over_time%28{selector}%5B5m%5D%29%29&time={end}")
                }
                "series" => format!("match%5B%5D={selector}&{window}"),
                "labels" | "label_values" | "detected_labels" => window,
                _ => format!("query={selector}&{window}"),
            };
            let method = if *method == axum::http::Method::POST {
                "POST"
            } else {
                "GET"
            };
            let (status, body) = send(method, path.clone(), form, true).await;
            assert_eq!(status, StatusCode::OK, "{method} {path}: {body}");
            assert!(
                body.starts_with(r#"{"status":"success","data":{"resultType":"explain""#),
                "{method} {path}: {body}"
            );
        }
        assert_eq!(
            stub.arrived(),
            before,
            "an explain-only request reached the stub"
        );
        let window = format!("start={start}&end={end}");
        let _ = send("GET", "/api/logs/v1/labels".to_string(), window, false).await;
        assert!(
            stub.arrived() > before,
            "the plain request reaches the stub"
        );
    }

    #[test]
    fn compat_router_constructs_without_panicking() {
        let _ = compat_router();
    }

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

    /// One routed request against a POOLLESS state; returns status + body
    /// bytes so alias and native responses can be compared byte-for-byte.
    async fn routed(router: Router<AppState>, req: Request<Body>) -> (StatusCode, Vec<u8>) {
        let res = router
            .with_state(test_state())
            .oneshot(req)
            .await
            .expect("router does not fail the request");
        let status = res.status();
        let bytes = to_bytes(res.into_body(), usize::MAX).await.expect("body");
        (status, bytes.to_vec())
    }

    fn get_req(uri: &str) -> Request<Body> {
        Request::builder()
            .uri(uri)
            .body(Body::empty())
            .expect("build request")
    }

    fn form_post(uri: &str, form: String) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from(form))
            .expect("build request")
    }

    // -- Issue #391: present-but-empty scalar params are absent ones -----

    /// One row of the empty-vs-absent identity table: a mounted route, a
    /// base query string that does NOT already carry `param` (first-wins
    /// would otherwise mask the empty value), and the scalar parameter
    /// under test.
    #[derive(Debug)]
    struct EmptyParamCase {
        path: &'static str,
        base: &'static str,
        param: &'static str,
    }

    /// Every scalar parameter every mounted `/api/logs/v1` handler reads
    /// through `params::get`, except `/tail`'s `delay_for`
    /// ([`TAIL_ONLY_PARAMS`]). Completeness is a checked claim, not a hand
    /// list — see `the_empty_param_table_covers_every_parameter_the_handlers_read`.
    ///
    /// Selectors are percent-encoded because these are query strings.
    const EMPTY_PARAM_CASES: &[EmptyParamCase] = &[
        // /query_range
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "direction",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "step",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: SELECTOR_QUERY,
            param: "since",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query_range",
            base: "",
            param: "query",
        },
        // /query
        EmptyParamCase {
            path: "/api/logs/v1/query",
            base: SELECTOR_QUERY,
            param: "limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query",
            base: SELECTOR_QUERY,
            param: "direction",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query",
            base: SELECTOR_QUERY,
            param: "time",
        },
        EmptyParamCase {
            path: "/api/logs/v1/query",
            base: "",
            param: "query",
        },
        // /labels
        EmptyParamCase {
            path: "/api/logs/v1/labels",
            base: "",
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/labels",
            base: "",
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/labels",
            base: "",
            param: "since",
        },
        // /label/{name}/values
        EmptyParamCase {
            path: "/api/logs/v1/label/env/values",
            base: "",
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/label/env/values",
            base: "",
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/label/env/values",
            base: "",
            param: "since",
        },
        // /series — `match[]` present so `start`/`end` are actually reached.
        EmptyParamCase {
            path: "/api/logs/v1/series",
            base: SELECTOR_MATCH,
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/series",
            base: SELECTOR_MATCH,
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/series",
            base: SELECTOR_MATCH,
            param: "since",
        },
        // /stats
        EmptyParamCase {
            path: "/api/logs/v1/stats",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/stats",
            base: SELECTOR_QUERY,
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/stats",
            base: SELECTOR_QUERY,
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/stats",
            base: SELECTOR_QUERY,
            param: "since",
        },
        // /volume
        EmptyParamCase {
            path: "/api/logs/v1/volume",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/volume",
            base: SELECTOR_QUERY,
            param: "limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/volume",
            base: SELECTOR_QUERY,
            param: "aggregateBy",
        },
        EmptyParamCase {
            path: "/api/logs/v1/volume",
            base: SELECTOR_QUERY,
            param: "targetLabels",
        },
        EmptyParamCase {
            path: "/api/logs/v1/volume",
            base: SELECTOR_QUERY,
            param: "since",
        },
        // /patterns
        EmptyParamCase {
            path: "/api/logs/v1/patterns",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/patterns",
            base: SELECTOR_QUERY,
            param: "step",
        },
        EmptyParamCase {
            path: "/api/logs/v1/patterns",
            base: SELECTOR_QUERY,
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/patterns",
            base: SELECTOR_QUERY,
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/patterns",
            base: SELECTOR_QUERY,
            param: "since",
        },
        // /detected_labels — `query` is optional here.
        EmptyParamCase {
            path: "/api/logs/v1/detected_labels",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_labels",
            base: "",
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_labels",
            base: "",
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_labels",
            base: "",
            param: "since",
        },
        // /detected_fields
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "line_limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "field_limit",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "start",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "end",
        },
        EmptyParamCase {
            path: "/api/logs/v1/detected_fields",
            base: SELECTOR_QUERY,
            param: "since",
        },
        // /detected_field/{name}/values (issue #482) — the same parameter
        // set as /detected_fields.
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "line_limit",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "limit",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "field_limit",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "start",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "end",
        },
        EmptyParamCase {
            path: DETECTED_FIELD_VALUES,
            base: SELECTOR_QUERY,
            param: "since",
        },
        // /labels and /label/{name}/values gained `query` in issue #482.
        EmptyParamCase {
            path: "/api/logs/v1/labels",
            base: "",
            param: "query",
        },
        EmptyParamCase {
            path: "/api/logs/v1/label/env/values",
            base: "",
            param: "query",
        },
    ];

    /// The issue #482 route, with `{name}` resolved — every routed table
    /// below names it.
    const DETECTED_FIELD_VALUES: &str = "/api/logs/v1/detected_field/level/values";

    /// `query={env="prod"}` percent-encoded — a bare stream selector, so
    /// it is accepted by every route in the table including `/volume` and
    /// `/patterns`, which reject any pipeline stage.
    const SELECTOR_QUERY: &str = "query=%7Benv%3D%22prod%22%7D";
    /// The same selector as a repeated `match[]`, for `/series`.
    const SELECTOR_MATCH: &str = "match%5B%5D=%7Benv%3D%22prod%22%7D";

    /// The scalar parameters read through `params::get` that
    /// [`EMPTY_PARAM_CASES`] cannot carry, because `/tail` is the only
    /// route that reads them and `/tail` cannot ride the routed table:
    /// axum's `WebSocketUpgrade` extractor rejects a plain `GET` before
    /// the handler body runs, so a routed probe of `/tail` measures
    /// axum's rejection and never our parsing — identically for every
    /// parameter, including one we got wrong. They are gated directly on
    /// `parse_tail_params` instead, by `tail.rs`'s
    /// `empty_tail_params_default_exactly_as_absent_ones`.
    ///
    /// **This list is CHECKED, not maintained by hand.**
    /// `the_empty_param_table_covers_every_parameter_the_handlers_read`
    /// asserts it equals, exactly, the parameters `tail.rs`'s production
    /// region reads through `params::get(` and no other `logs_api`
    /// production region reads. Both halves of that are load-bearing:
    ///
    /// * A name here that `tail.rs` does not read would be a free pass —
    ///   the union below would absorb a parameter genuinely missing from
    ///   [`EMPTY_PARAM_CASES`] and the guard would stay green while
    ///   exactly what it exists to catch happened.
    /// * A name `tail.rs` reads but another handler reads too (`query`,
    ///   `limit`, `start`) must NOT be exempted: a routed row can reach
    ///   it, so it belongs in the table, and listing it here would let
    ///   the union mask its removal from the table in the same way.
    const TAIL_ONLY_PARAMS: &[&str] = &["delay_for"];

    /// The `/api/logs/v1` paths mounted with a `POST` binding
    /// ([`mount_log_query_routes`], [`mount_detected_routes`]) — the rows
    /// of [`EMPTY_PARAM_CASES`] that also run through `form_post`, where
    /// the same pairs arrive as an `application/x-www-form-urlencoded`
    /// body through `handlers::read_form_pairs` rather than as a query
    /// string.
    const POST_PATHS: &[&str] = &[
        "/api/logs/v1/query_range",
        "/api/logs/v1/query",
        "/api/logs/v1/labels",
        "/api/logs/v1/label/env/values",
        "/api/logs/v1/series",
        "/api/logs/v1/detected_labels",
        "/api/logs/v1/detected_fields",
        DETECTED_FIELD_VALUES,
        // Issue #406 Part B2: these four gained `POST` with the same
        // form-decode core, so the #391 identity has to hold on them too.
        "/api/logs/v1/stats",
        "/api/logs/v1/volume",
        "/api/logs/v1/patterns",
    ];

    fn with_empty(base: &str, param: &str) -> String {
        if base.is_empty() {
            format!("{param}=")
        } else {
            format!("{base}&{param}=")
        }
    }

    fn uri(path: &str, query: &str) -> String {
        if query.is_empty() {
            path.to_string()
        } else {
            format!("{path}?{query}")
        }
    }

    /// **Issue #391, the identity — routed, over every scalar parameter.**
    ///
    /// A present-but-empty scalar parameter answers exactly as an absent
    /// one: same status, byte-identical body. That is Go's `r.Form.Get`,
    /// which returns `""` for an absent key and for an empty one alike and
    /// so cannot distinguish them; every parse helper behind it defaults
    /// on `""` (`pkg/loghttp/params.go:152-159` @ v3.7.4 `b318f282`).
    ///
    /// Against the POOLLESS `test_state()`, so a request that gets past
    /// parsing lands on `engine_for`'s `503` — the discriminating rows
    /// (`limit`, `direction`, `step`, `start`, `end`, `time`,
    /// `aggregateBy`) were `400` before this issue and are `503` after,
    /// and the `query` rows keep their `400` but move to the absent
    /// path's body. The non-discriminating rows (`targetLabels`,
    /// `line_limit`, `/detected_fields`' `limit`/`field_limit`) are pins:
    /// they already collapsed, and this stops them regressing.
    #[tokio::test]
    async fn an_empty_scalar_param_answers_exactly_as_an_absent_one() {
        for case in EMPTY_PARAM_CASES {
            let empty = with_empty(case.base, case.param);

            let (absent_status, absent_body) =
                routed(router(), get_req(&uri(case.path, case.base))).await;
            let (empty_status, empty_body) =
                routed(router(), get_req(&uri(case.path, &empty))).await;
            assert_eq!(
                empty_status,
                absent_status,
                "GET {} with `{}=` must answer as the absent parameter does\nempty: {}\nabsent: {}",
                case.path,
                case.param,
                String::from_utf8_lossy(&empty_body),
                String::from_utf8_lossy(&absent_body),
            );
            assert_eq!(
                empty_body,
                absent_body,
                "GET {} with `{}=` must answer BYTE-identically to the absent parameter\nempty: \
                 {}\nabsent: {}",
                case.path,
                case.param,
                String::from_utf8_lossy(&empty_body),
                String::from_utf8_lossy(&absent_body),
            );

            if !POST_PATHS.contains(&case.path) {
                continue;
            }
            let (absent_status, absent_body) =
                routed(router(), form_post(case.path, case.base.to_string())).await;
            let (empty_status, empty_body) =
                routed(router(), form_post(case.path, empty.clone())).await;
            assert_eq!(
                empty_status,
                absent_status,
                "POST {} with `{}=` must answer as the absent parameter does\nempty: {}\nabsent: \
                 {}",
                case.path,
                case.param,
                String::from_utf8_lossy(&empty_body),
                String::from_utf8_lossy(&absent_body),
            );
            assert_eq!(
                empty_body,
                absent_body,
                "POST {} with `{}=` must answer BYTE-identically to the absent parameter\nempty: \
                 {}\nabsent: {}",
                case.path,
                case.param,
                String::from_utf8_lossy(&empty_body),
                String::from_utf8_lossy(&absent_body),
            );
        }
    }

    /// **Issue #482, the cross-endpoint identity.** `/labels` and
    /// `/label/{name}/values` gained `query=` as an optional
    /// matchers-only selector, and they must answer a bad one exactly as
    /// `/detected_labels` — which has accepted the same parameter, with
    /// the same parser and the same error family, since issue #170.
    ///
    /// The pin is the IDENTITY, not the literal text: our parse-error
    /// wording is already ours rather than the reference's on
    /// `/detected_labels`, so pinning the two new endpoints to a string
    /// we do not match elsewhere would pin the wrong property. What must
    /// hold is that all three answer the same input the same way, which
    /// is what having one `parse_optional_selector` seam buys.
    ///
    /// Against the POOLLESS `test_state()`: all four inputs are rejected
    /// before pool acquisition, so no database is involved. The
    /// selector parse runs BEFORE `parse_bounds_ordered` on all three, so
    /// a request bad in both ways answers the selector error — that
    /// ordering is what the `since=bogus` companion row checks.
    #[tokio::test]
    async fn a_bad_query_selector_answers_identically_on_all_three_discovery_routes() {
        // Raw, then percent-encoded: a truncated matcher, a pipeline
        // stage (rejected because these routes are matchers-only), a bare
        // brace, and a metric expression.
        let inputs: &[&str] = &[
            "%7Bbroken",
            "%7Bapp%3D%22frontend%22%7D%20%7C%3D%20%60x%60",
            "%7B",
            "count_over_time%28%7Bapp%3D%22a%22%7D%5B1h%5D%29",
        ];
        const BOUNDS: &str = "start=1786342706000000000&end=1786346306000000000";
        for input in inputs {
            let suffix = format!("query={input}&{BOUNDS}");
            let (ref_status, ref_body) = routed(
                router(),
                get_req(&format!("/api/logs/v1/detected_labels?{suffix}")),
            )
            .await;
            assert_eq!(
                ref_status,
                StatusCode::BAD_REQUEST,
                "the reference row itself must be a 400 for query={input}, else the identity \
                 below asserts nothing: {}",
                String::from_utf8_lossy(&ref_body)
            );
            assert!(
                !ref_body.is_empty(),
                "the reference row's body must be non-empty for query={input}"
            );
            for path in ["/api/logs/v1/labels", "/api/logs/v1/label/env/values"] {
                let (status, body) = routed(router(), get_req(&format!("{path}?{suffix}"))).await;
                assert_eq!(
                    status,
                    ref_status,
                    "GET {path} with query={input} must answer as /detected_labels does: {}",
                    String::from_utf8_lossy(&body)
                );
                assert_eq!(
                    body,
                    ref_body,
                    "GET {path} with query={input} must answer BYTE-identically to \
                     /detected_labels\nours: {}\ndetected_labels: {}",
                    String::from_utf8_lossy(&body),
                    String::from_utf8_lossy(&ref_body),
                );
            }
        }

        // The ordering half: a request bad in BOTH ways answers the
        // SELECTOR error, not the bounds one — on all three routes.
        let both_bad = "query=%7Bbroken&since=bogus";
        let (ref_status, ref_body) = routed(
            router(),
            get_req(&format!("/api/logs/v1/detected_labels?{both_bad}")),
        )
        .await;
        assert_eq!(ref_status, StatusCode::BAD_REQUEST);
        assert!(
            String::from_utf8_lossy(&ref_body).starts_with("unexpected end of query"),
            "the selector error must win over the `since` one: {}",
            String::from_utf8_lossy(&ref_body)
        );
        for path in ["/api/logs/v1/labels", "/api/logs/v1/label/env/values"] {
            let (status, body) = routed(router(), get_req(&format!("{path}?{both_bad}"))).await;
            assert_eq!(status, ref_status, "GET {path} both-bad status");
            assert_eq!(body, ref_body, "GET {path} both-bad body");
        }
    }

    /// Every string literal passed to `needle` in `src`, taken from the
    /// call's own argument list (bounded at the closing `)`), so a call
    /// shape this scanner cannot read is a PANIC rather than a silent
    /// miss.
    fn param_literals(src: &str, needle: &str) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let mut rest = src;
        while let Some(i) = rest.find(needle) {
            rest = &rest[i + needle.len()..];
            let close = rest
                .find(')')
                .unwrap_or_else(|| panic!("a `{needle}` call must close its argument list"));
            let args = &rest[..close];
            let open_quote = args
                .find('"')
                .unwrap_or_else(|| panic!("a `{needle}` call must name its parameter literally"));
            let after = &args[open_quote + 1..];
            let end_quote = after
                .find('"')
                .unwrap_or_else(|| panic!("a `{needle}` parameter literal must terminate"));
            out.insert(after[..end_quote].to_string());
            rest = &rest[close..];
        }
        out
    }

    /// **Issue #391, the completeness guard.** The identity table above is
    /// only as good as its coverage, so coverage is checked rather than
    /// claimed: every parameter any `logs_api` handler reads through
    /// `params::get` must appear in [`EMPTY_PARAM_CASES`] or in
    /// [`TAIL_ONLY_PARAMS`], and the only parameter read through
    /// `params::get_all` must be `match[]`. A new parameter added to any
    /// handler reddens this test until it is classified into one seam or
    /// the other — which is the point, because the two seams behave
    /// DIFFERENTLY (see
    /// `an_empty_repeated_match_is_a_value_not_an_absence`).
    ///
    /// **The exemption is derived from the same scan, not trusted.**
    /// [`TAIL_ONLY_PARAMS`] is asserted equal to the parameters `tail.rs`
    /// reads and no other production region reads, BEFORE it is unioned
    /// into the classified set. Without that, a stale or speculative name
    /// there would absorb a parameter genuinely missing from
    /// [`EMPTY_PARAM_CASES`] and this test would stay green through
    /// exactly the failure it exists to catch (task-manager ruling on
    /// #391, 2026-08-09).
    ///
    /// **What this test cannot see:** a parameter the reference reads and
    /// we never read at all. `since`, `interval`, `regexp` and `shards`
    /// are read by `pkg/loghttp` @ v3.7.4 on routes we mount and appear
    /// nowhere in our source, so no scan of our source can surface them.
    /// They are absence gaps rather than empty-vs-absent ones, are
    /// enumerated from the reference's handlers in issue #391's plan, and
    /// are filed separately.
    #[test]
    fn the_empty_param_table_covers_every_parameter_the_handlers_read() {
        type Params = std::collections::BTreeSet<String>;
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logs_api");
        let mut scalar = Params::new();
        let mut repeated = Params::new();
        // Kept per-file so the `/tail` exemption below can be DERIVED from
        // the scan rather than trusted.
        let mut tail_scalar = Params::new();
        let mut non_tail_scalar = Params::new();
        let mut scanned = 0usize;
        for entry in std::fs::read_dir(&dir).expect("the logs_api source directory") {
            let path = entry.expect("dir entry").path();
            if path.extension().is_none_or(|x| x != "rs") {
                continue;
            }
            let is_tail = path.file_name().is_some_and(|n| n == "tail.rs");
            let src = std::fs::read_to_string(&path).expect("source");
            // Production region only — the same `#[cfg(test)]` split
            // `no_request_path_calls_the_logql_parser_directly` uses.
            let production = match src.find("\n#[cfg(test)]\nmod tests {") {
                Some(i) => &src[..i],
                None => &src[..],
            };
            let file_scalar = param_literals(production, "params::get(");
            if is_tail {
                tail_scalar.extend(file_scalar.iter().cloned());
            } else {
                non_tail_scalar.extend(file_scalar.iter().cloned());
            }
            scalar.extend(file_scalar);
            repeated.extend(param_literals(production, "params::get_all("));
            scanned += 1;
        }
        assert!(scanned >= 9, "the scan found only {scanned} source files");
        assert!(
            !tail_scalar.is_empty(),
            "the scan never found tail.rs — the exemption below would be vacuous"
        );

        // The exemption, derived: what `tail.rs` reads that NO routed
        // handler reads. A name `tail.rs` does not read at all would be a
        // free pass; a name another handler also reads can ride the routed
        // table and must not be exempted. Either way the union below would
        // otherwise absorb a parameter missing from EMPTY_PARAM_CASES.
        let derived_tail_only: Params = tail_scalar.difference(&non_tail_scalar).cloned().collect();
        let declared_tail_only: Params = TAIL_ONLY_PARAMS.iter().map(|p| p.to_string()).collect();
        assert_eq!(
            declared_tail_only, derived_tail_only,
            "TAIL_ONLY_PARAMS must be exactly the parameters tail.rs reads through `params::get(` \
             and no routed handler reads — each one gated by tail.rs's \
             `empty_tail_params_default_exactly_as_absent_ones`"
        );

        let mut classified: Params = EMPTY_PARAM_CASES
            .iter()
            .map(|c| c.param.to_string())
            .collect();
        classified.extend(derived_tail_only);
        assert_eq!(
            scalar, classified,
            "every parameter read through `params::get` must be classified: in \
             EMPTY_PARAM_CASES, or in TAIL_ONLY_PARAMS with its own gate in tail.rs"
        );

        // Issue #406 Part A: `/series` now reads BOTH repeated keys the
        // reference reads — `match` and `match[]` (`pkg/loghttp/series.go:23-25`
        // @ v3.7.4 `b318f282`). Neither collapses empty into absent.
        let expected_repeated: Params = ["match".to_string(), "match[]".to_string()]
            .into_iter()
            .collect();
        assert_eq!(
            repeated, expected_repeated,
            "`params::get_all` is the NON-collapsing seam (issue #391); a new repeated parameter \
             needs its own decision, not this table's"
        );
    }

    /// **Issue #391, the pin on the fix SHAPE.** The reference collapses
    /// empty into absent at the SCALAR seam only. Repeated parameters go
    /// through `r.Form[...]` (`pkg/loghttp/params.go:79-81`,
    /// `pkg/loghttp/series.go:23-25` @ v3.7.4 `b318f282`), which keeps
    /// `""` as a value — measured against `grafana/loki:3.7.4` on
    /// 2026-08-09, `/loki/api/v1/series?match[]=` is a `400`
    /// `parse error : syntax error: unexpected $end` while `/series` with
    /// no `match[]` at all is a `200`. Ours is the same `400` from the
    /// same seam with our own parser's prose (the message text is below
    /// the parity bar, owner ruling on #253); the body asserted below is
    /// PulsusDB's, measured 2026-08-09.
    ///
    /// So `params::get_all` deliberately does NOT collapse, and the two
    /// answers must stay different. This test passes both before and
    /// after the change by design: it is not evidence of the fix, it is
    /// the guard that fails if the collapse is over-applied to `get_all`,
    /// which would look like a completion rather than a regression.
    ///
    /// (Issue #406 Part A closed the other half: an ABSENT `match[]` is
    /// now the reference's `200` over every series, which against the
    /// poolless `test_state()` surfaces as the engine `503`. The two
    /// answers still differ, and now differ by status class.)
    #[tokio::test]
    async fn an_empty_repeated_match_is_a_value_not_an_absence() {
        let (empty_status, empty_body) =
            routed(router(), get_req("/api/logs/v1/series?match%5B%5D=")).await;
        let (absent_status, absent_body) = routed(router(), get_req("/api/logs/v1/series")).await;
        assert_eq!(empty_status, StatusCode::BAD_REQUEST);
        assert_eq!(
            absent_status,
            StatusCode::SERVICE_UNAVAILABLE,
            "an absent `match[]` reaches the engine (issue #406 Part A)"
        );
        let empty_text = String::from_utf8_lossy(&empty_body).into_owned();
        assert!(
            !empty_text.contains("missing required parameter"),
            "an EMPTY `match[]` is a value, not an absence, got {empty_text:?}"
        );
        assert_eq!(
            empty_text, "unexpected end of query at byte 0: expected '{'",
            "an empty `match[]` reaches the selector parser"
        );
        assert_ne!(empty_body, absent_body);
    }

    // -- Issue #406 --------------------------------------------------------

    /// **Part A, the routed half.** `/series` with no `match[]` no longer
    /// short-circuits on a missing parameter: it reaches the engine, which
    /// against the poolless `test_state()` is a `503`. Pre-change: `400`
    /// `missing required parameter 'match[]': at least one selector is
    /// required`, container-measured against `grafana/loki:3.7.4` as a
    /// `200` over all three seeded series on 2026-08-10.
    ///
    /// The `{}` and `{ }` spellings ride the same branch (the reference's
    /// lone-`{}` collapse), and both alias surfaces answer identically.
    #[tokio::test]
    async fn series_without_match_answers_every_series_in_the_window() {
        for query in ["", "?match%5B%5D=%7B%7D", "?match%5B%5D=%7B%20%7D"] {
            let (status, body) =
                routed(router(), get_req(&format!("/api/logs/v1/series{query}"))).await;
            let text = String::from_utf8_lossy(&body).into_owned();
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "GET /series{query} must reach the engine, got {text:?}"
            );
            assert!(
                !text.contains("missing required parameter"),
                "GET /series{query} must not be MissingMatch, got {text:?}"
            );
        }
        // A `{}` alongside a real selector is NOT a collapse — the
        // reference answers `400 0 matchers in group: {}` there, and ours
        // is the same status from our own parser.
        let (status, _body) = routed(
            router(),
            get_req("/api/logs/v1/series?match%5B%5D=%7B%7D&match%5B%5D=%7Bapp%3D%22a%22%7D"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    /// **Part B2.** The four routes that were `GET`-only answer a form
    /// `POST` exactly as the equivalent `GET` — same status, byte-identical
    /// body — on both the native and the `/loki/api/v1` alias surface.
    /// Pre-change: `405` on all eight bindings. `/tail` stays out, on the
    /// measurement that its upstream `POST` registration is nominal (a POST
    /// cannot carry a WebSocket handshake; the reference answers `400`).
    #[tokio::test]
    async fn the_get_only_routes_now_accept_a_form_post() {
        let native = [
            ("/api/logs/v1/stats", SELECTOR_QUERY),
            ("/api/logs/v1/volume", SELECTOR_QUERY),
            ("/api/logs/v1/patterns", SELECTOR_QUERY),
            ("/api/logs/v1/label/env/values", ""),
        ];
        let alias = [
            ("/loki/api/v1/index/stats", SELECTOR_QUERY),
            ("/loki/api/v1/index/volume", SELECTOR_QUERY),
            ("/loki/api/v1/patterns", SELECTOR_QUERY),
            ("/loki/api/v1/label/env/values", ""),
        ];
        for (make, rows) in [
            (router as fn() -> Router<AppState>, native),
            (compat_router as fn() -> Router<AppState>, alias),
        ] {
            for (path, base) in rows {
                let (get_status, get_body) = routed(make(), get_req(&uri(path, base))).await;
                let (post_status, post_body) =
                    routed(make(), form_post(path, base.to_string())).await;
                assert_ne!(
                    post_status,
                    StatusCode::METHOD_NOT_ALLOWED,
                    "POST {path} must be mounted"
                );
                assert_eq!(post_status, get_status, "POST {path} vs GET {path}");
                assert_eq!(
                    post_body, get_body,
                    "POST {path} must answer byte-identically to GET {path}"
                );
            }
        }
        // `/tail` stays GET-only.
        let (status, _body) = routed(
            router(),
            form_post("/api/logs/v1/tail", SELECTOR_QUERY.to_string()),
        )
        .await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    /// **Part B1, the routed table.** A `POST` reads the URL query
    /// alongside the body, in the reference's order: the body's pairs
    /// first, the URL's appended (Go's `ParseForm`). Three rows per POST
    /// route, each one a different failure if the merge is wrong:
    ///
    /// * **URL-only** must equal the GET with the same query string —
    ///   fails on `ff0fb09`, where the URL was dropped entirely.
    /// * **body `limit=` + URL `limit=5`** must equal the parameter being
    ///   absent, NOT `5` — passes today and fails under the plausible
    ///   "fall back to the URL when the body value is empty" spelling.
    ///   Container-measured: the reference serves 100 there, not 5.
    /// * **repeated `match[]` split across the two carriers** must union —
    ///   the reference returns BOTH series.
    #[tokio::test]
    async fn a_post_reads_url_query_parameters_alongside_the_body() {
        for path in POST_PATHS {
            let base = post_base_query(path);
            // (a) URL-only POST == the equivalent GET.
            let (get_status, get_body) = routed(router(), get_req(&uri(path, base))).await;
            let (post_status, post_body) =
                routed(router(), form_post(&uri(path, base), String::new())).await;
            assert_eq!(
                post_status,
                get_status,
                "POST {path} with everything in the URL must answer as the GET does: {}",
                String::from_utf8_lossy(&post_body)
            );
            assert_eq!(
                post_body, get_body,
                "POST {path} with everything in the URL must answer byte-identically to GET"
            );

            // (b) an empty body value is the BODY's value and wins, so the
            // URL's `limit=5` is not consulted.
            let with_url_limit = if base.is_empty() {
                format!("{path}?limit=5")
            } else {
                format!("{path}?{base}&limit=5")
            };
            let (empty_status, empty_body) = routed(
                router(),
                form_post(&with_url_limit, format!("{base}&limit=")),
            )
            .await;
            let (absent_status, absent_body) =
                routed(router(), form_post(path, base.to_string())).await;
            assert_eq!(
                empty_status, absent_status,
                "POST {path} body `limit=` must not fall back to the URL's `limit=5`"
            );
            assert_eq!(empty_body, absent_body, "POST {path}");
        }

        // (c) the repeated seam unions across carriers. Both selectors
        // parse, so the request reaches the engine (503, poolless) rather
        // than a parse 400 — and a body-only merge would answer the same,
        // so the discriminating half is the URL-only `match[]` above.
        let (status, body) = routed(
            router(),
            form_post(
                "/api/logs/v1/series?match%5B%5D=%7Bapp%3D%22b%22%7D",
                "match%5B%5D=%7Bapp%3D%22a%22%7D".to_string(),
            ),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "both carriers' selectors must parse: {}",
            String::from_utf8_lossy(&body)
        );
        // A malformed selector arriving ONLY through the URL must still be
        // seen — the direct proof that the URL half is parsed at all.
        let (status, _body) = routed(
            router(),
            form_post(
                "/api/logs/v1/series?match%5B%5D=%7B",
                "match%5B%5D=%7Bapp%3D%22a%22%7D".to_string(),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    /// A minimal valid query string for `path`, for the POST-merge table.
    fn post_base_query(path: &str) -> &'static str {
        if path.ends_with("/series") {
            SELECTOR_MATCH
        } else if path == DETECTED_FIELD_VALUES {
            // Issue #482: this path also ends `/values`, but unlike
            // `/label/{name}/values` it REQUIRES `query`. Matched before
            // the suffix arm below, or the POST-merge table would send it
            // an empty query and expect a non-400.
            SELECTOR_QUERY
        } else if path.ends_with("/labels")
            || path.ends_with("/values")
            || path.ends_with("/detected_labels")
        {
            ""
        } else {
            SELECTOR_QUERY
        }
    }

    /// A POST with an arbitrary `Content-Type`, or none at all when
    /// `content_type` is `None` — which [`form_post`] cannot express,
    /// since it always sets the form type.
    fn post_with_content_type(
        uri: &str,
        content_type: Option<&str>,
        form: String,
    ) -> Request<Body> {
        post_with_content_type_body(uri, content_type, Body::from(form))
    }

    /// [`post_with_content_type`] over an arbitrary [`Body`] — for the
    /// never-ending stream that pins the header-before-body ordering.
    fn post_with_content_type_body(
        uri: &str,
        content_type: Option<&str>,
        body: Body,
    ) -> Request<Body> {
        let mut builder = Request::builder().method("POST").uri(uri);
        if let Some(value) = content_type {
            builder = builder.header("content-type", value);
        }
        builder.body(body).expect("build request")
    }

    /// A body that is a `400` **if it is read at all** — so "the body was
    /// ignored" is observable hermetically, without a store. `since` is
    /// read on every logs route except `/query`, which reads `time`
    /// instead; both reject an unparseable value.
    fn poison_body(path: &str) -> &'static str {
        if path.ends_with("/query") {
            "time=bogus"
        } else {
            "since=bogus"
        }
    }

    /// **Issue #406: a POST's `Content-Type` decides whether the BODY is
    /// read, and never whether the REQUEST is served.** Routed, over every
    /// POST path, with every parameter in the URL and a **poisoned** body —
    /// one that is a `400` if it is read and invisible if it is not.
    ///
    /// Container-measured 2026-08-10 against `grafana/loki:3.7.4`
    /// (`b318f282`) and a `pulsusdb`, both holding the same 160-entry
    /// corpus, on all ten of these routes: `application/json` and an
    /// absent header are `200` upstream, where PulsusDB answered `400
    /// request body must be application/x-www-form-urlencoded, got
    /// "application/json"`. Plenty of HTTP clients send `application/json`
    /// by default, so that refused working clients.
    ///
    /// **Each leg fails a different wrong fix**, which is why the control
    /// and the refusal are in the same test as the widening:
    ///
    /// * *Control* — the form type, same poisoned body, must be a `400`.
    ///   Without it the "invisible body" legs would pass against a body
    ///   that was never poisonous, and the test would assert nothing.
    /// * *Widening* — `application/json`, `text/plain` and an absent
    ///   header must answer **byte-identically to the GET**. Fails before
    ///   this change (all three were `400`), and fails under a fix that
    ///   accepts the request but still parses the body.
    /// * *Refusal* — `application/` must stay a `400`, and one that names
    ///   the HEADER rather than the poison. The reference refuses it too
    ///   (its `ParseForm` returns `mime.ParseMediaType`'s error, which
    ///   `NewPrepopulateMiddleware` renders as `400 mime: expected token
    ///   after slash`), and it was a `400` here before this change only
    ///   because we refused everything non-form. A fix that simply drops
    ///   the gate turns it into a `200` and trades one divergence for
    ///   another.
    #[tokio::test]
    async fn a_post_content_type_gates_the_body_not_the_request() {
        for path in POST_PATHS {
            let base = post_base_query(path);
            let poison = poison_body(path).to_string();
            let target = uri(path, base);
            let (get_status, get_body) = routed(router(), get_req(&target)).await;

            // Control: read as a form, the poison lands and refuses.
            let (control_status, control_body) =
                routed(router(), form_post(&target, poison.clone())).await;
            assert_eq!(
                control_status,
                StatusCode::BAD_REQUEST,
                "POST {path}: the poisoned body must refuse when it IS read, else the \
                 ignored-body rows below assert nothing: {}",
                String::from_utf8_lossy(&control_body)
            );

            // Widening: a well-formed non-form type — and no type at all —
            // makes the body invisible and changes nothing else.
            for content_type in [None, Some("application/json"), Some("text/plain")] {
                let (status, body) = routed(
                    router(),
                    post_with_content_type(&target, content_type, poison.clone()),
                )
                .await;
                assert_eq!(
                    status,
                    get_status,
                    "POST {path} with Content-Type {content_type:?} must answer as the GET \
                     does, with its body unread: {}",
                    String::from_utf8_lossy(&body)
                );
                assert_eq!(
                    body, get_body,
                    "POST {path} with Content-Type {content_type:?} must answer \
                     byte-identically to GET {path}"
                );
            }

            // Refusal: a Content-Type that cannot be PARSED is still a 400,
            // and for the header's own reason rather than the poison's.
            let (status, body) = routed(
                router(),
                post_with_content_type(&target, Some("application/"), poison.clone()),
            )
            .await;
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "POST {path} with a malformed Content-Type must stay a 400"
            );
            let text = String::from_utf8_lossy(&body);
            assert!(
                text.contains("malformed 'Content-Type' header"),
                "POST {path} must refuse for the HEADER, not for the poisoned body: {text}"
            );
        }
    }

    /// **The answer must arrive without waiting for the body** (issue
    /// #406, review round 2). Every row above sends a COMPLETE body, so
    /// none of them can see the defect this pins: the handlers used to
    /// extract `Bytes`, which buffers the whole upload before the handler
    /// runs, so a request answerable from its URL alone still paid for a
    /// body it then discarded.
    ///
    /// The body here **never ends**. It is a stream that yields nothing
    /// and never signals completion, so anything that awaits it hangs
    /// forever; the test therefore states its claim as a `timeout` around
    /// the handler, and a hang is a failure rather than a wedged suite.
    ///
    /// Measured against `grafana/loki:3.7.4` (`b318f282`) 2026-08-10 with
    /// `Content-Length: 100000` and seven bytes actually sent: `200` in
    /// under 10 ms under `application/json`, under `text/plain` and under
    /// no `Content-Type`, and `400` just as promptly for `application/`.
    /// PulsusDB answered none of those four before this change — it sat
    /// waiting for the rest of the upload on every one.
    ///
    /// **The control is the last row**, and it is what stops this test
    /// passing vacuously: under the form type the body IS the request, so
    /// the same never-ending stream must NOT produce an answer. A "fix"
    /// that simply stopped reading bodies would satisfy every other row
    /// and fail that one.
    #[tokio::test]
    async fn a_post_answers_from_the_url_without_waiting_for_the_body() {
        use std::time::Duration;

        // A body that never yields and never ends.
        fn endless_body() -> Body {
            Body::from_stream(futures::stream::pending::<
                Result<axum::body::Bytes, std::io::Error>,
            >())
        }

        let target = uri("/api/logs/v1/query_range", SELECTOR_QUERY);

        // Answerable from the URL: the body is never polled, so the
        // response goes out while the client is still sending.
        for content_type in [None, Some("application/json"), Some("text/plain")] {
            let request = post_with_content_type_body(&target, content_type, endless_body());
            let answered =
                tokio::time::timeout(Duration::from_secs(5), routed(router(), request)).await;
            let (status, _body) = answered.unwrap_or_else(|_| {
                panic!(
                    "POST with Content-Type {content_type:?} must answer WITHOUT waiting for \
                     the body; it is decided by the URL alone"
                )
            });
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "Content-Type {content_type:?} must reach the engine (poolless: 503)"
            );
        }

        // A malformed Content-Type is refused from the header alone, so it
        // must not wait either.
        let request = post_with_content_type_body(&target, Some("application/"), endless_body());
        let answered =
            tokio::time::timeout(Duration::from_secs(5), routed(router(), request)).await;
        let (status, _body) = answered
            .unwrap_or_else(|_| panic!("a malformed Content-Type must refuse without the body"));
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // CONTROL: under the form type the body IS the request, so the
        // same endless stream must NOT be answered. Without this row, a
        // handler that never read any body would pass everything above.
        let request = post_with_content_type_body(
            &target,
            Some("application/x-www-form-urlencoded"),
            endless_body(),
        );
        let answered =
            tokio::time::timeout(Duration::from_secs(2), routed(router(), request)).await;
        assert!(
            answered.is_err(),
            "a form POST must still WAIT for its body — otherwise this test would pass \
             against a handler that simply never reads one"
        );
    }

    /// **The `end < start` table, both positives and negatives.** The
    /// reference refuses a reversed window on seven of the nine routes and
    /// deliberately serves it on `/query` and `/patterns` — an exemption
    /// nobody tests is where the next defect hides, so both negatives are
    /// rows here. Container-measured on both stores 2026-08-10 (issue #406
    /// adjacent finding 7, folded in by ruling v2).
    ///
    /// **Each exemption carries a CONTROL, because "serves a reversed
    /// window" means nothing from a route that cannot answer at all.**
    /// Re-measured 2026-08-10 after review, on one `grafana/loki:3.7.4`
    /// and one PulsusDB holding the same 160-entry corpus:
    ///
    /// * `/patterns` — control first: the same window the RIGHT way round
    ///   answers `200` on **both** stores with the same pattern
    ///   (`GET /api/users <_> took <_>`) over the same fifteen 10s buckets
    ///   at the same counts. Only then the reversal: `200` with
    ///   `"data":[]` on both, while `/query_range` reversed on those very
    ///   same stores is `400` — so the reversal is what is being measured.
    /// * `/query` — control: an instant query answers `200` with a real
    ///   vector on both (same timestamp, same value `"101"`). Reversed
    ///   `start`/`end`: still `200` with a real vector, because `/query`
    ///   never reads them — it evaluates at `time`. The exemption is
    ///   structural, not an artefact.
    ///
    /// **The reference needs `pattern_ingester: {enabled: true}` before
    /// `/patterns` can be measured at all, and `ci/logql/config.yaml` does
    /// not set it.** Without it `SingleTenantQuerier.Patterns` returns
    /// `httpgrpc.Errorf(http.StatusNotFound, "")` on the nil
    /// `patternQuerier` (`pkg/querier/querier.go:810-816 @ v3.7.4
    /// b318f282`) while the route itself is still registered
    /// (`pkg/loki/modules.go:694`, `:1367`) — so the right-way-round
    /// window 404s and the reversed one can still answer `200`, which
    /// looks exactly like a measurement and is not one. A reviewer hit
    /// precisely that. The config used here is `deploy/e2e/loki.yaml`'s
    /// shape plus `pattern_ingester.enabled: true`, the same fix issues
    /// #296 and #391 needed.
    ///
    /// The reference has no `end < start` check on either route in source
    /// either: `ParsePatternsQuery` (`pkg/loghttp/patterns.go:9-38`) never
    /// compares the bounds, and `ParseInstantQuery` has no range to
    /// compare. The measurement and the source agree.
    ///
    /// Against the poolless `test_state()` the refusal is a `400` and
    /// everything else is the engine `503`, so the two outcomes are
    /// distinguishable without a database.
    #[tokio::test]
    async fn end_before_start_is_refused_on_exactly_the_reference_routes() {
        // A window whose `end` precedes its `start` by one hour. Both are
        // 19-digit nanosecond literals, so Part D's length rule cannot
        // change what they mean.
        const START: &str = "1786342706000000000";
        const END: &str = "1786339106000000000";
        // (path, base query, refuses?)
        let cases: &[(&str, &str, bool)] = &[
            ("/api/logs/v1/query_range", SELECTOR_QUERY, true),
            ("/api/logs/v1/labels", "", true),
            // The tenth row (issue #406 rulings v3): upstream this is the
            // SAME handler as `/labels` — `ParseLabelQuery` sets
            // `Values: ok` from the path variable and
            // `SingleTenantQuerier.Label` validates the range before
            // branching on it. Measured `400` there against our `200`.
            ("/api/logs/v1/label/env/values", "", true),
            ("/api/logs/v1/series", SELECTOR_MATCH, true),
            ("/api/logs/v1/stats", SELECTOR_QUERY, true),
            ("/api/logs/v1/volume", SELECTOR_QUERY, true),
            ("/api/logs/v1/detected_labels", "", true),
            ("/api/logs/v1/detected_fields", SELECTOR_QUERY, true),
            (DETECTED_FIELD_VALUES, SELECTOR_QUERY, true),
            // The two the reference deliberately does NOT check, each
            // backed by the control in this test's doc comment (a
            // right-way-round window serving identically on both stores)
            // rather than by a bare "it answered 200".
            ("/api/logs/v1/query", SELECTOR_QUERY, false),
            ("/api/logs/v1/patterns", SELECTOR_QUERY, false),
        ];
        for &(path, base, refuses) in cases {
            let query = if base.is_empty() {
                format!("start={START}&end={END}")
            } else {
                format!("{base}&start={START}&end={END}")
            };
            let (status, body) = routed(router(), get_req(&uri(path, &query))).await;
            let text = String::from_utf8_lossy(&body).into_owned();
            if refuses {
                assert_eq!(
                    status,
                    StatusCode::BAD_REQUEST,
                    "GET {path} with `end` before `start` must be a 400, got {text:?}"
                );
                assert_eq!(
                    text, "invalid time range: 'end' precedes 'start'",
                    "GET {path}"
                );
            } else {
                assert_eq!(
                    status,
                    StatusCode::SERVICE_UNAVAILABLE,
                    "GET {path} is a reference EXEMPTION and must still be served, got {text:?}"
                );
            }
        }

        // `end == start` is served everywhere: every reference call site
        // spells `End.Before(Start)`, despite the message's "or equal".
        let (status, body) = routed(
            router(),
            get_req(&uri(
                "/api/logs/v1/query_range",
                &format!("{SELECTOR_QUERY}&start={START}&end={START}"),
            )),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "`end == start` is served: {}",
            String::from_utf8_lossy(&body)
        );
    }

    /// **Part D, routed.** The ten-digit unix-SECONDS spelling of a window
    /// and its nineteen-digit nanosecond spelling are the same request:
    /// same status, byte-identical body, on every route that reads
    /// `start`/`end`.
    ///
    /// **What the per-route table can and cannot see.** Against the
    /// poolless `test_state()` most of these rows land on the engine `503`
    /// whatever the window is, so the table alone would stay green with
    /// `parse_ts` reverted — it is a REGRESSION PIN, not the proof. The
    /// discriminating row is the last one, `step=1ns`: a 3,600-**second**
    /// window at a one-nanosecond step is far past the 11,000-point
    /// resolution fence and is a `400` from request parsing, while the
    /// same digits read as 3,600 **nanoseconds** are 3,600 points and sail
    /// through to the `503`. That row differs before the change and agrees
    /// after it, so this test fails on `ff0fb09` for the reason it is
    /// about. The parse itself is gated by `params.rs`'s
    /// `parse_ts_follows_the_references_length_and_fraction_rules`, the
    /// masking by `a_six_year_seconds_window_reaches_the_span_cap`, and
    /// the end-to-end answer by `logs_api_live.rs` against a seeded store.
    #[tokio::test]
    async fn a_seconds_window_and_the_same_window_in_nanoseconds_answer_identically() {
        const START_S: &str = "1786342706";
        const END_S: &str = "1786346306";
        const START_NS: &str = "1786342706000000000";
        const END_NS: &str = "1786346306000000000";
        let routes: &[(&str, &str)] = &[
            ("/api/logs/v1/query_range", SELECTOR_QUERY),
            ("/api/logs/v1/labels", ""),
            ("/api/logs/v1/label/env/values", ""),
            ("/api/logs/v1/series", SELECTOR_MATCH),
            ("/api/logs/v1/stats", SELECTOR_QUERY),
            ("/api/logs/v1/volume", SELECTOR_QUERY),
            ("/api/logs/v1/patterns", SELECTOR_QUERY),
            ("/api/logs/v1/detected_labels", ""),
            ("/api/logs/v1/detected_fields", SELECTOR_QUERY),
            (DETECTED_FIELD_VALUES, SELECTOR_QUERY),
        ];
        for &(path, base) in routes {
            let build = |start: &str, end: &str| {
                let with_base = if base.is_empty() {
                    format!("start={start}&end={end}")
                } else {
                    format!("{base}&start={start}&end={end}")
                };
                uri(path, &with_base)
            };
            let (secs_status, secs_body) = routed(router(), get_req(&build(START_S, END_S))).await;
            let (nanos_status, nanos_body) =
                routed(router(), get_req(&build(START_NS, END_NS))).await;
            assert_eq!(
                secs_status,
                nanos_status,
                "GET {path}: seconds and nanoseconds must be the same request\nseconds: {}\nnanos: \
                 {}",
                String::from_utf8_lossy(&secs_body),
                String::from_utf8_lossy(&nanos_body),
            );
            assert_eq!(secs_body, nanos_body, "GET {path}");
        }

        // `/query`'s `time` rides the same parser.
        let (secs_status, secs_body) = routed(
            router(),
            get_req(&uri(
                "/api/logs/v1/query",
                &format!("{SELECTOR_QUERY}&time={START_S}"),
            )),
        )
        .await;
        let (nanos_status, nanos_body) = routed(
            router(),
            get_req(&uri(
                "/api/logs/v1/query",
                &format!("{SELECTOR_QUERY}&time={START_NS}"),
            )),
        )
        .await;
        assert_eq!(secs_status, nanos_status);
        assert_eq!(secs_body, nanos_body);

        // The discriminating row (see the doc comment): a one-nanosecond
        // step makes the WIDTH of the parsed window observable without a
        // pool. Both spellings must now be the same 400.
        let step_probe = |start: &str, end: &str| {
            uri(
                "/api/logs/v1/query_range",
                &format!("{SELECTOR_QUERY}&start={start}&end={end}&step=1ns"),
            )
        };
        let (secs_status, secs_body) = routed(router(), get_req(&step_probe(START_S, END_S))).await;
        let (nanos_status, nanos_body) =
            routed(router(), get_req(&step_probe(START_NS, END_NS))).await;
        assert_eq!(
            secs_status,
            StatusCode::BAD_REQUEST,
            "a 3600-SECOND window at a 1ns step is far past the 11,000-point fence, so the \
             seconds spelling must be refused exactly as the nanosecond one is: {}",
            String::from_utf8_lossy(&secs_body)
        );
        assert_eq!(nanos_status, secs_status);
        assert_eq!(secs_body, nanos_body);
    }

    /// **Part D's second failure mode, and the worst of the three: an
    /// error describing a query nobody wrote.** A `start` in seconds with
    /// an `end` in nanoseconds used to compute a 1,786,343,164,213,657,294
    /// ns — fifty-six year — span and refuse it with the span cap, naming
    /// a window the user never asked for. The reference serves it. After
    /// Part D the two bounds land on the same scale and the request is
    /// served (poolless: `503`).
    #[tokio::test]
    async fn a_mixed_seconds_and_nanoseconds_window_no_longer_reports_a_fifty_six_year_span() {
        for (start, end) in [
            ("1786342706", "1786346306000000000"),
            ("1786342706000000000", "1786346306"),
        ] {
            let (status, body) = routed(
                router(),
                get_req(&uri(
                    "/api/logs/v1/query_range",
                    &format!("{SELECTOR_QUERY}&start={start}&end={end}"),
                )),
            )
            .await;
            let text = String::from_utf8_lossy(&body).into_owned();
            assert!(
                !text.contains("outside the supported range"),
                "start={start}&end={end} must not invent a span the client never sent: {text:?}"
            );
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "start={start}&end={end}: {text:?}"
            );
        }
    }

    /// **What Part D masks, pinned as a pair.** A seconds-valued window
    /// used to collapse to microseconds, so the 5-year span cap
    /// (`MAX_QUERY_SPAN_NS`) never fired on it and a six-year request was
    /// a `200`. Without this criterion, the identity test above could pass
    /// on windows that are empty on both sides while the cap stays
    /// unexercised. The two spellings must produce the same `400` **byte
    /// for byte** — same span figure, same message.
    #[tokio::test]
    async fn a_six_year_seconds_window_reaches_the_span_cap() {
        // Six 365-day years, in seconds and in nanoseconds.
        const START_S: i64 = 1_500_000_000;
        const SIX_YEARS_S: i64 = 6 * 365 * 24 * 3_600;
        let end_s = START_S + SIX_YEARS_S;
        let secs = format!("{SELECTOR_QUERY}&start={START_S}&end={end_s}");
        let nanos = format!(
            "{SELECTOR_QUERY}&start={}&end={}",
            START_S * 1_000_000_000,
            end_s * 1_000_000_000
        );
        let (secs_status, secs_body) =
            routed(router(), get_req(&uri("/api/logs/v1/query_range", &secs))).await;
        let (nanos_status, nanos_body) =
            routed(router(), get_req(&uri("/api/logs/v1/query_range", &nanos))).await;
        assert_eq!(
            secs_status,
            StatusCode::BAD_REQUEST,
            "a six-year window in SECONDS must reach the span cap: {}",
            String::from_utf8_lossy(&secs_body)
        );
        assert_eq!(nanos_status, secs_status);
        assert_eq!(
            secs_body, nanos_body,
            "the cap's 400 must be byte-identical in both encodings"
        );
        let text = String::from_utf8_lossy(&secs_body).into_owned();
        assert!(
            text.contains("189216000000000000") && text.contains("157680000000000000"),
            "the cap message names the requested span and the cap: {text:?}"
        );
    }

    /// **Part C, routed.** `since` is read on every route that carries a
    /// `start`/`end` pair and rejected rather than ignored: `since=bogus`
    /// moves from a silent `200` to a `400`. `/query` is the reference's
    /// exemption (it has only `time`) and is asserted as such.
    #[tokio::test]
    async fn since_is_read_on_every_bounded_route_and_ignored_on_the_instant_one() {
        let bounded: &[(&str, &str)] = &[
            ("/api/logs/v1/query_range", SELECTOR_QUERY),
            ("/api/logs/v1/labels", ""),
            ("/api/logs/v1/label/env/values", ""),
            ("/api/logs/v1/series", SELECTOR_MATCH),
            ("/api/logs/v1/stats", SELECTOR_QUERY),
            ("/api/logs/v1/volume", SELECTOR_QUERY),
            ("/api/logs/v1/patterns", SELECTOR_QUERY),
            ("/api/logs/v1/detected_labels", ""),
            ("/api/logs/v1/detected_fields", SELECTOR_QUERY),
            (DETECTED_FIELD_VALUES, SELECTOR_QUERY),
        ];
        for &(path, base) in bounded {
            let with_base = if base.is_empty() {
                "since=bogus".to_string()
            } else {
                format!("{base}&since=bogus")
            };
            let (status, body) = routed(router(), get_req(&uri(path, &with_base))).await;
            let text = String::from_utf8_lossy(&body).into_owned();
            assert_eq!(
                status,
                StatusCode::BAD_REQUEST,
                "GET {path}?since=bogus must be a 400, got {text:?}"
            );
            assert_eq!(
                text, "could not parse 'since' parameter \"bogus\": expected a duration literal",
                "GET {path}"
            );
        }

        // `/query` never reads it (the reference's one exemption).
        let (status, _body) = routed(
            router(),
            get_req(&uri(
                "/api/logs/v1/query",
                &format!("{SELECTOR_QUERY}&since=bogus"),
            )),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Issue #279 (AC5): the `/loki/api/v1` alias surface rejects an
    /// over-cap query (exactly 131,072 bytes — `MAX_QUERY_BYTES`, the
    /// reference's `maxInputSize`) identically to the native paths, for
    /// both alias shapes.
    ///
    /// The pure-prefix-swap shape (`query_range`) carries the genuine
    /// over-cap query via POST form body through BOTH routed surfaces.
    /// A GET cannot carry it at all: `http::Uri` caps a URI at 65,534
    /// bytes (`InvalidUri(TooLong)`), under half the 131,072-byte LogQL
    /// cap — so for the GET-only irregular-suffix shape (`/index/stats`
    /// vs `/stats`) the routed probe pins alias/native byte-identity of
    /// the parse-rejection surface (same handler fn, same parse seam),
    /// and the over-cap rejection of that same handler is pinned directly
    /// in `stats.rs`'s
    /// `stats_rejects_an_over_cap_query_400_before_the_pool_check`.
    ///
    /// That GET ceiling is a divergence at a public surface (the
    /// reference serves such GETs) and is recorded as
    /// `get-request-target-uri-bound` in
    /// docs/benchmarks/logs-differential-ledger.md — over a socket it
    /// surfaces as hyper's `414 URI Too Long`, before routing.
    /// Issue #272 AC 6 — the drift guard. Every request path must reach
    /// the parser through [`parse_logql`], so the walk admission cannot
    /// be bypassed by a new handler that calls the parser directly. The
    /// two allowlisted shapes are `parse_selector` (a selector is not a
    /// full query) and the `#[cfg(test)]` probe in `handlers.rs`.
    #[test]
    fn no_request_path_calls_the_logql_parser_directly() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logs_api");
        let mut offenders: Vec<String> = Vec::new();
        for entry in std::fs::read_dir(&dir).expect("the logs_api source directory") {
            let path = entry.expect("dir entry").path();
            if path.extension().is_none_or(|x| x != "rs") {
                continue;
            }
            let name = path
                .file_name()
                .expect("file name")
                .to_string_lossy()
                .into_owned();
            let src = std::fs::read_to_string(&path).expect("source");
            // `mod.rs` declares the seam itself; the test region of
            // `handlers.rs` carries an allowlisted probe.
            let production = match src.find("\n#[cfg(test)]\nmod tests {") {
                Some(i) => &src[..i],
                None => &src[..],
            };
            for (i, line) in production.lines().enumerate() {
                if line.contains("pulsus_logql::parse(") && name != "mod.rs" {
                    offenders.push(format!("{name}:{}", i + 1));
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "these request paths bypass `parse_logql` (issue #272 memory L5 Leg A): {offenders:?}"
        );
    }

    /// Issue #272 AC 6 clause 3d — the ordering at the wire.
    ///
    /// `parse_logql` parses BEFORE it admits, so #279's 400
    /// wins and our 422 can never pre-empt the reference's answer. The
    /// guard is the MODEL relation, independent of `admit_logql_walk`
    /// (clause 3a owns the implementation half), so the two clauses catch
    /// different failures.
    ///
    /// POST, because the GET target-URI ceiling is an already-ledgered
    /// divergence (`get-request-target-uri-bound`, see the module test
    /// above).
    #[tokio::test]
    async fn an_over_cap_query_answers_the_references_400_not_our_422() {
        let query = "a".repeat(4 * pulsus_logql::MAX_QUERY_BYTES);
        assert!(
            pulsus_read::logql::walk_transient_bound(query.len() as u64)
                > pulsus_read::logql::MAX_LOGQL_WALK_TRANSIENT_BYTES,
            "probe must sit above the walk threshold, or this test cannot observe the ordering"
        );
        let (status, body) = routed(
            router(),
            form_post("/api/logs/v1/query_range", format!("query={query}")),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Issue #264: the bare `text/plain` body, byte-exact.
        assert_eq!(body, b"input size too long (524288 > 131072)");
    }

    #[tokio::test]
    async fn alias_surfaces_reject_an_over_cap_query_identically_to_native() {
        // Pure prefix swap, genuine over-cap payload via POST.
        let form = format!(r#"query={{app="{}"}}"#, "a".repeat(131_072 - 8));
        let (native_status, native_body) = routed(
            router(),
            form_post("/api/logs/v1/query_range", form.clone()),
        )
        .await;
        let (alias_status, alias_body) = routed(
            compat_router(),
            form_post("/loki/api/v1/query_range", form.clone()),
        )
        .await;
        assert_eq!(native_status, StatusCode::BAD_REQUEST);
        assert_eq!(alias_status, native_status);
        assert_eq!(
            alias_body, native_body,
            "alias and native over-cap rejection bodies must be byte-identical"
        );
        assert_eq!(alias_body, b"input size too long (131072 > 131072)");

        // Irregular suffix (`/index/stats`), GET-only: the routed halves
        // prove both bindings reach the same parse seam (byte-identical
        // parse rejection); the over-cap behaviour of that handler is
        // pinned in stats.rs (see doc comment).
        let (native_status, native_body) =
            routed(router(), get_req("/api/logs/v1/stats?query=%7B")).await;
        let (alias_status, alias_body) = routed(
            compat_router(),
            get_req("/loki/api/v1/index/stats?query=%7B"),
        )
        .await;
        assert_eq!(native_status, StatusCode::BAD_REQUEST);
        assert_eq!(alias_status, native_status);
        assert_eq!(
            alias_body, native_body,
            "alias and native parse-rejection bodies must be byte-identical"
        );
    }
}
