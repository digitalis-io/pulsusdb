//! The profiles query API (issue #821, docs/api.md §5): profile types,
//! label names, label values and series, each one handler bound at three
//! paths — the compat Connect path `/querier.v1.QuerierService/<M>`, the
//! native Connect path `/api/profiles/v1/querier.v1.QuerierService/<M>`,
//! and the native `GET` route. Every request sends one statement over the
//! series table, or none when its window ends before the lookback floor.
//! Issue #823: `SelectMergeStacktraces`, the merged flame graph, at the two
//! Connect paths and `GET /api/profiles/v1/merge`, in one statement.
//! Issue #824: `SelectSeries`, the time series of profile totals, at the two
//! Connect paths and `GET /api/profiles/v1/select_series`, in one statement.
//! Issue #827: `Diff`, the diff of two selections, at the two Connect paths
//! only, in one statement.
//! Issue #825: `SelectHeatmap`, the heatmap of profile and span totals, at
//! the two Connect paths, in one statement.
//! Issue #828: `SelectMergeProfile`, the merged profile as pprof, at the two
//! Connect paths and `GET /api/profiles/v1/export`, in one statement.
//! Issue #829: `GET /api/profiles/v1/render`, `/render-diff` and
//! `/label-values`, and their compat paths `/pyroscope/render`,
//! `/pyroscope/render-diff` and `/pyroscope/label-values`, each in one
//! statement; `SelectMergeStacktraces` with `PROFILE_FORMAT_TREE`.
//! Issue #832: the three compat paths also under the native prefix,
//! `/api/profiles/v1/pyroscope/{render,render-diff,label-values}`, where the
//! profiles datasource sends them.
//! Issue #830: the exploration app's `settings.v1.SettingsService/{Get,Set,
//! Delete}`, `GetProfileStats` (and `GET /api/profiles/v1/stats`) and
//! `AnalyzeQuery` at the two Connect surfaces, one statement each and none
//! for `AnalyzeQuery`; `settings.v1.RecordingRulesService/*` and
//! `vcs.v1.VCSService/*` answer `unimplemented`.
//! Issue #831: the ad hoc uploads, `adhocprofiles.v1.AdHocProfileService/
//! {Upload,Get,List,Diff}`, at the two Connect surfaces, one statement each.

mod adhoc;
mod app;
pub(crate) mod connect;
mod diff;
mod engine;
mod heatmap;
mod merge;
mod pprof;
mod render;
pub(crate) mod routes;
mod series;

use axum::Router;
use axum::routing::{get, post};

use crate::app::AppState;

/// The native surface: the Connect paths under `/api/profiles/v1` and the
/// `GET` routes. `.route`-only with literal paths.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
            post(routes::profile_types),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
            post(routes::label_names),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
            post(routes::label_values),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/Series",
            post(routes::series),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
            post(merge::select_merge_stacktraces),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
            post(series::select_series),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/Diff",
            post(diff::diff),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
            post(heatmap::select_heatmap),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
            post(pprof::select_merge_profile),
        )
        .route(
            "/api/profiles/v1/settings.v1.SettingsService/Get",
            post(app::settings_get),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
            post(app::profile_stats),
        )
        .route(
            "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
            post(app::analyze_query),
        )
        .route(
            "/api/profiles/v1/settings.v1.RecordingRulesService/{name}",
            post(app::recording_rules),
        )
        .route("/api/profiles/v1/vcs.v1.VCSService/{name}", post(app::vcs))
        .route(
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
            post(adhoc::get),
        )
        .route(
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
            post(adhoc::list),
        )
        .route(
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
            post(adhoc::diff),
        )
        .route("/api/profiles/v1/stats", get(app::stats_get))
        .route("/api/profiles/v1/types", get(routes::types_get))
        .route(
            "/api/profiles/v1/labels",
            get(routes::labels_get).post(routes::labels_get),
        )
        .route(
            "/api/profiles/v1/label/{name}/values",
            get(routes::label_values_get),
        )
        .route(
            "/api/profiles/v1/series",
            get(routes::series_get).post(routes::series_get),
        )
        .route("/api/profiles/v1/merge", get(merge::merge_get))
        .route(
            "/api/profiles/v1/select_series",
            get(series::select_series_get),
        )
        .route("/api/profiles/v1/export", get(pprof::export_get))
        .route("/api/profiles/v1/render", get(render::render_get))
        .route("/api/profiles/v1/render-diff", get(render::render_diff_get))
        .route(
            "/api/profiles/v1/label-values",
            get(render::label_values_get),
        )
        .route("/api/profiles/v1/pyroscope/render", get(render::render_get))
        .route(
            "/api/profiles/v1/pyroscope/render-diff",
            get(render::render_diff_get),
        )
        .route(
            "/api/profiles/v1/pyroscope/label-values",
            get(render::label_values_get),
        )
}

/// Issue #990: the native routes that store something, apart from
/// [`router`]: a short memory never ends one of them.
pub(crate) fn writes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/profiles/v1/settings.v1.SettingsService/Set",
            post(app::settings_set),
        )
        .route(
            "/api/profiles/v1/settings.v1.SettingsService/Delete",
            post(app::settings_delete),
        )
        .route(
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
            post(adhoc::upload),
        )
}

/// [`writes`] at the root, beside [`compat_router`].
pub(crate) fn compat_writes() -> Router<AppState> {
    Router::new()
        .route("/settings.v1.SettingsService/Set", post(app::settings_set))
        .route(
            "/settings.v1.SettingsService/Delete",
            post(app::settings_delete),
        )
        .route(
            "/adhocprofiles.v1.AdHocProfileService/Upload",
            post(adhoc::upload),
        )
}

/// Issue #914: the routes of this surface that answer
/// `X-Pulsus-Explain: only`.
pub(crate) const EXPLAIN_ONLY_ROUTES: &[crate::middleware::ExplainOnlyRoute] = {
    use crate::middleware::Withholding::Engine;
    use axum::http::Method;
    &[
        (
            "/api/profiles/v1/querier.v1.QuerierService/ProfileTypes",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/LabelNames",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/LabelValues",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/Series",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeStacktraces",
            Method::POST,
            Engine("merge"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/SelectSeries",
            Method::POST,
            Engine("select_series"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/Diff",
            Method::POST,
            Engine("diff"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/SelectHeatmap",
            Method::POST,
            Engine("heatmap"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/SelectMergeProfile",
            Method::POST,
            Engine("pprof"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/GetProfileStats",
            Method::POST,
            Engine("stats"),
        ),
        (
            "/api/profiles/v1/settings.v1.SettingsService/Get",
            Method::POST,
            Engine("settings"),
        ),
        (
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Get",
            Method::POST,
            Engine("adhoc"),
        ),
        (
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Diff",
            Method::POST,
            Engine("adhoc"),
        ),
        (
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/List",
            Method::POST,
            Engine("uploads"),
        ),
        (
            "/api/profiles/v1/querier.v1.QuerierService/AnalyzeQuery",
            Method::POST,
            Engine("analyze_query"),
        ),
        (
            "/querier.v1.QuerierService/ProfileTypes",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/querier.v1.QuerierService/LabelNames",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/querier.v1.QuerierService/LabelValues",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/querier.v1.QuerierService/Series",
            Method::POST,
            Engine("catalogue"),
        ),
        (
            "/querier.v1.QuerierService/SelectMergeStacktraces",
            Method::POST,
            Engine("merge"),
        ),
        (
            "/querier.v1.QuerierService/SelectSeries",
            Method::POST,
            Engine("select_series"),
        ),
        (
            "/querier.v1.QuerierService/Diff",
            Method::POST,
            Engine("diff"),
        ),
        (
            "/querier.v1.QuerierService/SelectHeatmap",
            Method::POST,
            Engine("heatmap"),
        ),
        (
            "/querier.v1.QuerierService/SelectMergeProfile",
            Method::POST,
            Engine("pprof"),
        ),
        (
            "/querier.v1.QuerierService/GetProfileStats",
            Method::POST,
            Engine("stats"),
        ),
        (
            "/settings.v1.SettingsService/Get",
            Method::POST,
            Engine("settings"),
        ),
        (
            "/adhocprofiles.v1.AdHocProfileService/Get",
            Method::POST,
            Engine("adhoc"),
        ),
        (
            "/adhocprofiles.v1.AdHocProfileService/Diff",
            Method::POST,
            Engine("adhoc"),
        ),
        (
            "/adhocprofiles.v1.AdHocProfileService/List",
            Method::POST,
            Engine("uploads"),
        ),
        (
            "/querier.v1.QuerierService/AnalyzeQuery",
            Method::POST,
            Engine("analyze_query"),
        ),
        ("/api/profiles/v1/types", Method::GET, Engine("catalogue")),
        (
            "/api/profiles/v1/label/{name}/values",
            Method::GET,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/label-values",
            Method::GET,
            Engine("catalogue"),
        ),
        (
            "/api/profiles/v1/pyroscope/label-values",
            Method::GET,
            Engine("catalogue"),
        ),
        ("/pyroscope/label-values", Method::GET, Engine("catalogue")),
        ("/api/profiles/v1/labels", Method::GET, Engine("catalogue")),
        ("/api/profiles/v1/labels", Method::POST, Engine("catalogue")),
        ("/api/profiles/v1/series", Method::GET, Engine("catalogue")),
        ("/api/profiles/v1/series", Method::POST, Engine("catalogue")),
        ("/api/profiles/v1/merge", Method::GET, Engine("merge")),
        (
            "/api/profiles/v1/select_series",
            Method::GET,
            Engine("select_series"),
        ),
        ("/api/profiles/v1/export", Method::GET, Engine("pprof")),
        ("/api/profiles/v1/render", Method::GET, Engine("render")),
        (
            "/api/profiles/v1/pyroscope/render",
            Method::GET,
            Engine("render"),
        ),
        ("/pyroscope/render", Method::GET, Engine("render")),
        ("/api/profiles/v1/render-diff", Method::GET, Engine("diff")),
        (
            "/api/profiles/v1/pyroscope/render-diff",
            Method::GET,
            Engine("diff"),
        ),
        ("/pyroscope/render-diff", Method::GET, Engine("diff")),
        ("/api/profiles/v1/stats", Method::GET, Engine("stats")),
    ]
};

/// The compat surface: the Connect paths at the root, and the render
/// routes under `/pyroscope`. Mounting it is `crate::compat::apply_aliases`'s
/// job.
pub(crate) fn compat_router() -> Router<AppState> {
    Router::new()
        .route(
            "/querier.v1.QuerierService/ProfileTypes",
            post(routes::profile_types),
        )
        .route(
            "/querier.v1.QuerierService/LabelNames",
            post(routes::label_names),
        )
        .route(
            "/querier.v1.QuerierService/LabelValues",
            post(routes::label_values),
        )
        .route("/querier.v1.QuerierService/Series", post(routes::series))
        .route(
            "/querier.v1.QuerierService/SelectMergeStacktraces",
            post(merge::select_merge_stacktraces),
        )
        .route(
            "/querier.v1.QuerierService/SelectSeries",
            post(series::select_series),
        )
        .route("/querier.v1.QuerierService/Diff", post(diff::diff))
        .route(
            "/querier.v1.QuerierService/SelectHeatmap",
            post(heatmap::select_heatmap),
        )
        .route(
            "/querier.v1.QuerierService/SelectMergeProfile",
            post(pprof::select_merge_profile),
        )
        .route("/settings.v1.SettingsService/Get", post(app::settings_get))
        .route(
            "/querier.v1.QuerierService/GetProfileStats",
            post(app::profile_stats),
        )
        .route(
            "/querier.v1.QuerierService/AnalyzeQuery",
            post(app::analyze_query),
        )
        .route(
            "/settings.v1.RecordingRulesService/{name}",
            post(app::recording_rules),
        )
        .route("/vcs.v1.VCSService/{name}", post(app::vcs))
        .route(
            "/adhocprofiles.v1.AdHocProfileService/Get",
            post(adhoc::get),
        )
        .route(
            "/adhocprofiles.v1.AdHocProfileService/List",
            post(adhoc::list),
        )
        .route(
            "/adhocprofiles.v1.AdHocProfileService/Diff",
            post(adhoc::diff),
        )
        .route("/pyroscope/render", get(render::render_get))
        .route("/pyroscope/render-diff", get(render::render_diff_get))
        .route("/pyroscope/label-values", get(render::label_values_get))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_and_compat_routers_merge_without_conflicts() {
        let _ = router().merge(compat_router());
    }

    /// Issue #914 part 5: the Connect methods that answer
    /// `X-Pulsus-Explain: only`, `POST` on both prefixes, and each one's
    /// stage name.
    const METHODS: [(&str, &str); 15] = [
        ("querier.v1.QuerierService/ProfileTypes", "catalogue"),
        ("querier.v1.QuerierService/LabelNames", "catalogue"),
        ("querier.v1.QuerierService/LabelValues", "catalogue"),
        ("querier.v1.QuerierService/Series", "catalogue"),
        ("querier.v1.QuerierService/SelectMergeStacktraces", "merge"),
        ("querier.v1.QuerierService/SelectSeries", "select_series"),
        ("querier.v1.QuerierService/Diff", "diff"),
        ("querier.v1.QuerierService/SelectHeatmap", "heatmap"),
        ("querier.v1.QuerierService/SelectMergeProfile", "pprof"),
        ("querier.v1.QuerierService/GetProfileStats", "stats"),
        ("settings.v1.SettingsService/Get", "settings"),
        ("adhocprofiles.v1.AdHocProfileService/Get", "adhoc"),
        ("adhocprofiles.v1.AdHocProfileService/Diff", "adhoc"),
        ("adhocprofiles.v1.AdHocProfileService/List", "uploads"),
        ("querier.v1.QuerierService/AnalyzeQuery", "analyze_query"),
    ];

    /// Issue #914 part 5: the HTTP routes that answer it:
    /// `(method, pattern, name)`.
    const ROUTES: [(&str, &str, &str); 19] = [
        ("GET", "/api/profiles/v1/types", "catalogue"),
        ("GET", "/api/profiles/v1/label/{name}/values", "catalogue"),
        ("GET", "/api/profiles/v1/label-values", "catalogue"),
        (
            "GET",
            "/api/profiles/v1/pyroscope/label-values",
            "catalogue",
        ),
        ("GET", "/pyroscope/label-values", "catalogue"),
        ("GET", "/api/profiles/v1/labels", "catalogue"),
        ("POST", "/api/profiles/v1/labels", "catalogue"),
        ("GET", "/api/profiles/v1/series", "catalogue"),
        ("POST", "/api/profiles/v1/series", "catalogue"),
        ("GET", "/api/profiles/v1/merge", "merge"),
        ("GET", "/api/profiles/v1/select_series", "select_series"),
        ("GET", "/api/profiles/v1/export", "pprof"),
        ("GET", "/api/profiles/v1/render", "render"),
        ("GET", "/api/profiles/v1/pyroscope/render", "render"),
        ("GET", "/pyroscope/render", "render"),
        ("GET", "/api/profiles/v1/render-diff", "diff"),
        ("GET", "/api/profiles/v1/pyroscope/render-diff", "diff"),
        ("GET", "/pyroscope/render-diff", "diff"),
        ("GET", "/api/profiles/v1/stats", "stats"),
    ];

    /// Every listed `(method, pattern, name)`: the 15 Connect methods on
    /// both prefixes and the 19 routes, 49 rows.
    fn listed() -> Vec<(&'static str, String, &'static str)> {
        let mut out = Vec::new();
        for (m, name) in METHODS {
            for prefix in ["/api/profiles/v1/", "/"] {
                out.push(("POST", format!("{prefix}{m}"), name));
            }
        }
        for (method, pattern, name) in ROUTES {
            out.push((method, pattern.to_string(), name));
        }
        out
    }

    /// **U2 (issue #914 part 5)**: the listed routes are exactly these;
    /// the writing and unimplemented methods are not listed.
    #[test]
    fn explain_only_routes_are_exactly_these() {
        use crate::middleware::Withholding;
        use axum::http::Method;
        let mut want: Vec<String> = Vec::new();
        for (method, pattern, name) in listed() {
            let verb: Method = method.parse().expect("a method");
            want.push(format!("{verb} {pattern} {:?}", Withholding::Engine(name)));
            assert_eq!(
                crate::middleware::explain_only_route(&pattern, &verb),
                Some(Withholding::Engine(name)),
                "{verb} {pattern}"
            );
        }
        want.sort();
        assert_eq!(want.len(), 49);
        let mut got: Vec<String> = EXPLAIN_ONLY_ROUTES
            .iter()
            .map(|(p, m, w)| format!("{m} {p} {w:?}"))
            .collect();
        got.sort();
        assert_eq!(got, want);
        for refused in [
            "/api/profiles/v1/settings.v1.SettingsService/Set",
            "/api/profiles/v1/adhocprofiles.v1.AdHocProfileService/Upload",
        ] {
            assert_eq!(
                crate::middleware::explain_only_route(refused, &Method::POST),
                None,
                "{refused}"
            );
        }
    }

    /// **U3 (issue #914 part 5)**: every listed route, sent with
    /// `X-Pulsus-Explain: only` through the whole router to a server whose
    /// pool reaches a stub that counts every request on arrival, answers
    /// the explain envelope and sends nothing, counted from after the
    /// pool's connection check. Control: one plain request reaches the
    /// stub.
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
        // A window inside the lookback: the last hour before the test's
        // clock, in milliseconds and seconds.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis() as i64;
        let (from_ms, until_ms) = (now_ms - 3_600_000, now_ms);
        let cpu = "process_cpu:cpu:nanoseconds:cpu:nanoseconds";
        const ADHOC_ID: &str = "0190f5a4-1b7e-7cc0-8000-000000000001";
        let query = format!("{cpu}%7B%7D");
        let select = serde_json::json!({
            "profileTypeID": cpu,
            "labelSelector": "{}",
            "start": from_ms,
            "end": until_ms,
        });
        let body_for = |name: &str, method: &str| -> serde_json::Value {
            let window = serde_json::json!({"start": from_ms, "end": until_ms});
            match (name, method.rsplit('/').next().unwrap_or("")) {
                ("catalogue", "LabelValues") => serde_json::json!({
                    "name": "service_name", "start": from_ms, "end": until_ms
                }),
                ("catalogue", _) => window,
                ("merge" | "pprof", _) => select.clone(),
                ("select_series", _) => {
                    let mut b = select.clone();
                    b["step"] = serde_json::json!(15);
                    b
                }
                ("heatmap", _) => {
                    let mut b = select.clone();
                    b["step"] = serde_json::json!(15);
                    b["queryType"] = serde_json::json!(1);
                    b
                }
                ("diff", _) => serde_json::json!({"left": select, "right": select}),
                ("adhoc", "Get") => serde_json::json!({"id": ADHOC_ID}),
                ("adhoc", _) => serde_json::json!({"leftId": ADHOC_ID, "rightId": ADHOC_ID}),
                _ => serde_json::json!({}),
            }
        };
        let query_for = |name: &str, pattern: &str| -> String {
            let window = format!("from={from_ms}&until={until_ms}");
            match name {
                "catalogue" if pattern.ends_with("label-values") => {
                    format!("label=service_name&query={query}&{window}")
                }
                "catalogue" if pattern.ends_with("/series") => {
                    format!("match%5B%5D={query}&{window}")
                }
                "catalogue" => window,
                "diff" => format!(
                    "leftQuery={query}&leftFrom={from_ms}&leftUntil={until_ms}\
                     &rightQuery={query}&rightFrom={from_ms}&rightUntil={until_ms}"
                ),
                "select_series" => format!("query={query}&step=15&{window}"),
                "stats" => String::new(),
                _ => format!("query={query}&{window}"),
            }
        };
        let send = |method: &'static str, path: String, body: String, only: bool| {
            let router = router.clone();
            async move {
                let mut req = Request::builder().method(method).uri(path.as_str());
                if method == "POST" && path.contains("Service/") {
                    req = req.header("content-type", "application/json");
                } else if method == "POST" {
                    req = req.header("content-type", "application/x-www-form-urlencoded");
                }
                if only {
                    req = req.header("x-pulsus-explain", "only");
                }
                let res = router
                    .oneshot(req.body(Body::from(body)).expect("a request"))
                    .await
                    .expect("a response");
                let status = res.status();
                let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
                    .await
                    .expect("the body");
                (status, String::from_utf8_lossy(&bytes).to_string())
            }
        };
        let before = stub.arrived();
        let mut failed: Vec<String> = Vec::new();
        for (method, pattern, name) in listed() {
            let path = pattern.replace("{name}", "service_name");
            let (path, body) = if method == "POST" && pattern.contains("Service/") {
                (path, body_for(name, &pattern).to_string())
            } else if method == "POST" {
                (path, query_for(name, &pattern))
            } else {
                (
                    format!("{path}?{}", query_for(name, &pattern)),
                    String::new(),
                )
            };
            let at = stub.arrived();
            let (status, text) = send(method, path.clone(), body.clone(), true).await;
            assert_eq!(stub.arrived(), at, "{method} {path} reached the stub");
            // Every route lists its one statement, but AnalyzeQuery, which
            // reads nothing; the statement is the one the plain request
            // sends.
            let listed: Option<Vec<String>> = serde_json::from_str::<serde_json::Value>(&text)
                .ok()
                .and_then(|v| {
                    v["data"]["explain"]["statements"].as_array().map(|a| {
                        a.iter()
                            .map(|st| st["sql"].as_str().unwrap_or_default().to_string())
                            .collect()
                    })
                });
            // Every request the plain one made, as it arrived: untrimmed,
            // and `SELECT 1` included.
            let sent_before = stub.every_request().len();
            let _ = send(method, path.clone(), body, false).await;
            let sent: Vec<String> = stub.every_request()[sent_before..]
                .iter()
                .map(|r| r.text())
                .collect();
            if status != axum::http::StatusCode::OK
                || !text.starts_with(r#"{"status":"success","data":{"resultType":"explain""#)
                || listed.as_ref() != Some(&sent)
                || sent.len() != usize::from(name != "analyze_query")
            {
                failed.push(format!(
                    "{method} {path}: {status} {text}; the plain request sent {sent:?}"
                ));
            }
        }
        assert_eq!(
            failed,
            Vec::<String>::new(),
            "not the plain request's statement"
        );
        assert!(stub.arrived() > before, "the plain requests reach the stub");
    }
}
