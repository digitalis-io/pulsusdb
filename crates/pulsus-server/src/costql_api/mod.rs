//! The cost API (issue #1043, docs/api.md): a bill source and its manifests
//! are registered and listed, and a bill arrives in parts, is committed,
//! checked and published. Mounted where the writer is.
//!
//! The handlers are those of every delivery ([`crate::delivery_api`]). Each
//! asks for the login itself: these routes stand outside the login layer, so
//! that a method a path does not have is answered `405` first.

use std::sync::Arc;

use axum::routing::{get, post, put};
use axum::{Extension, Router};
use pulsus_config::Config;
use pulsus_costql::kind::CostQl;
use pulsus_write::ingest::delivery::{Checks, Intake};

use crate::app::AppState;
use crate::delivery_api::{imports, sources};

/// `.route`-only with literal paths.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/cost/sources",
            get(sources::list::<CostQl>).post(sources::register::<CostQl>),
        )
        .route(
            "/api/v1/cost/sources/{source_id}/manifests/{mapping_version}",
            put(sources::register_manifest::<CostQl>),
        )
        .route(
            "/api/v1/cost/sources/{source_id}/imports",
            post(imports::create::<CostQl>),
        )
        .route(
            "/api/v1/cost/imports/{import_id}",
            get(imports::show::<CostQl>),
        )
        .route(
            "/api/v1/cost/imports/{import_id}/commit",
            post(imports::commit::<CostQl>),
        )
        .route(
            "/api/v1/cost/imports/{import_id}/replay",
            post(imports::replay::<CostQl>),
        )
        .layer(Extension(Arc::new(Checks::default())))
}

/// The one cost route without a request deadline: a part may take longer to
/// arrive. Its own limits are the intake's.
pub(crate) fn upload_router(config: &Config) -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/cost/imports/{import_id}/parts/{part}",
            put(imports::send_part::<CostQl>),
        )
        .layer(Extension(Arc::new(Intake::new(config))))
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode, header};
    use pulsus_config::Config;
    use tower::ServiceExt;

    const SOURCES: &str = "/api/v1/cost/sources";
    const MANIFEST: &str = "/api/v1/cost/sources/gcp-main/manifests/1";
    const NOT_UTF8: &str = "/api/v1/cost/sources/%FF/manifests/1";
    const IMPORTS: &str = "/api/v1/cost/sources/gcp-main/imports";
    const IMPORT: &str = "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1";
    const PART: &str = "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1/parts/1";
    const COMMIT: &str = "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1/commit";
    const REPLAY: &str = "/api/v1/cost/imports/40c89f1246805bcf90c313cc3fb2e958-1/replay";
    const PART_SHA256: &str = "x-pulsus-part-sha256";
    const SHA256: &str = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e";
    /// `alice:hunter2`.
    const LOGIN: (&str, &str) = ("authorization", "Basic YWxpY2U6aHVudGVyMg==");

    /// A router whose login is `alice`'s and which has no database.
    fn router() -> axum::Router {
        let peers = pulsus_recent::peer::Peers::new(pulsus_recent::peer::PeerConfig::new(
            "a",
            vec![("a".to_owned(), "127.0.0.1:1".to_owned())],
            None,
            "test",
        ));
        let config = Config {
            auth_user: Some("alice".to_owned()),
            auth_password: Some(pulsus_config::Secret::new("hunter2".to_owned())),
            ..Config::default()
        };
        let mut state = crate::app::test_state_with_recent(&peers);
        state.config = std::sync::Arc::new(config.clone());
        crate::app::build_router(state, &config).expect("the router")
    }

    struct Answer {
        status: StatusCode,
        allow: Option<String>,
        authenticate: Option<String>,
        body: String,
    }

    async fn ask(method: &str, path: &str, headers: &[(&str, &str)], body: String) -> Answer {
        let mut request = Request::builder().method(method).uri(path);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = router()
            .oneshot(request.body(Body::from(body)).expect("a request"))
            .await
            .expect("an answer");
        let held = |name: header::HeaderName| {
            let value = response.headers().get(name)?;
            Some(value.to_str().expect("text").to_owned())
        };
        let (allow, authenticate) = (held(header::ALLOW), held(header::WWW_AUTHENTICATE));
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the body");
        Answer {
            status,
            allow,
            authenticate,
            body: String::from_utf8(bytes.to_vec()).expect("UTF-8"),
        }
    }

    /// The body of an error: the PromQL envelope.
    fn envelope(error: &str) -> String {
        format!(r#"{{"status":"error","errorType":"bad_data","error":"{error}"}}"#)
    }

    /// T9: docs/api.md §11's order of refusals.
    #[tokio::test]
    async fn the_order_of_refusals() {
        for (method, path, allow) in [
            ("DELETE", SOURCES, "GET,HEAD,POST"),
            ("GET", MANIFEST, "PUT"),
            ("GET", IMPORTS, "POST"),
            ("POST", PART, "PUT"),
            ("POST", IMPORT, "GET,HEAD"),
            ("GET", COMMIT, "POST"),
            ("GET", REPLAY, "POST"),
        ] {
            let answer = ask(method, path, &[], String::new()).await;
            let ctx = format!("{method} {path}");
            assert_eq!(answer.status, StatusCode::METHOD_NOT_ALLOWED, "{ctx}");
            assert_eq!(answer.allow.as_deref(), Some(allow), "{ctx}");
            assert_eq!(answer.body, "", "{ctx}");
        }

        let explain_only = ("x-pulsus-explain", "only");
        for (method, path, headers) in [
            ("POST", SOURCES, [].as_slice()),
            ("GET", SOURCES, &[]),
            ("PUT", MANIFEST, &[]),
            ("POST", SOURCES, &[explain_only]),
            ("POST", IMPORTS, &[]),
            ("PUT", PART, &[]),
            ("PUT", PART, &[explain_only]),
            ("GET", IMPORT, &[]),
            ("POST", COMMIT, &[]),
            ("POST", COMMIT, &[explain_only]),
            ("POST", REPLAY, &[]),
            ("POST", REPLAY, &[explain_only]),
            ("GET", "/api/v1/cost/nothing", &[]),
        ] {
            let answer = ask(method, path, headers, String::new()).await;
            let ctx = format!("{method} {path} {headers:?} without a login");
            assert_eq!(answer.status, StatusCode::UNAUTHORIZED, "{ctx}");
            assert_eq!(answer.body, "unauthorized", "{ctx}");
            assert_eq!(answer.authenticate.as_deref(), Some("Basic"), "{ctx}");
        }

        // A body of 1 MiB and one byte that would be accepted but for its size.
        let source = r#"{"source_id":"gcp-main","account_scope":["a"],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}"#;
        let padded = |size: usize| format!("{source}{}", " ".repeat(size - source.len()));
        let tenant_error = envelope("invalid X-Scope-OrgID");
        let hash_error = envelope("X-Pulsus-Part-SHA256: must be 64 lowercase hex digits");
        let upper_case = SHA256.to_uppercase();
        let explained = |path: &str| format!("X-Pulsus-Explain: only is not supported on {path}");
        let twice = [LOGIN, ("x-scope-orgid", "t1"), ("x-scope-orgid", "t2")];
        for (method, path, headers, body, status, text) in [
            (
                "POST",
                SOURCES,
                [LOGIN, explain_only].as_slice(),
                String::new(),
                400,
                "X-Pulsus-Explain: only is not supported on /api/v1/cost/sources".to_owned(),
            ),
            (
                "POST",
                SOURCES,
                &twice,
                String::new(),
                400,
                tenant_error.clone(),
            ),
            (
                "PUT",
                MANIFEST,
                &[LOGIN, ("x-scope-orgid", "")],
                String::new(),
                400,
                tenant_error.clone(),
            ),
            // The tenant before the body's size.
            (
                "POST",
                SOURCES,
                &twice,
                padded((1 << 20) + 1),
                400,
                tenant_error.clone(),
            ),
            (
                "POST",
                SOURCES,
                &[LOGIN],
                padded((1 << 20) + 1),
                413,
                envelope("the body is over 1 MiB"),
            ),
            // The body's size before what the path names.
            (
                "PUT",
                NOT_UTF8,
                &[LOGIN],
                padded((1 << 20) + 1),
                413,
                envelope("the body is over 1 MiB"),
            ),
            (
                "PUT",
                NOT_UTF8,
                &[LOGIN],
                "{}".to_owned(),
                400,
                envelope("path: must be UTF-8"),
            ),
            (
                "POST",
                SOURCES,
                &[LOGIN],
                "{}".to_owned(),
                400,
                envelope("source_id: is required"),
            ),
            (
                "PUT",
                MANIFEST,
                &[LOGIN],
                "[]".to_owned(),
                400,
                envelope("body: must be a JSON object"),
            ),
            // Of two refusals, the route's own mode before the tenant.
            (
                "POST",
                IMPORTS,
                &[LOGIN, explain_only, ("x-scope-orgid", "")],
                String::new(),
                400,
                explained("/api/v1/cost/sources/{source_id}/imports"),
            ),
            (
                "PUT",
                PART,
                &[LOGIN, explain_only, ("x-scope-orgid", "")],
                String::new(),
                400,
                explained("/api/v1/cost/imports/{import_id}/parts/{part}"),
            ),
            (
                "GET",
                IMPORT,
                &[LOGIN, explain_only, ("x-scope-orgid", "")],
                String::new(),
                400,
                explained("/api/v1/cost/imports/{import_id}"),
            ),
            (
                "GET",
                IMPORT,
                &twice,
                String::new(),
                400,
                tenant_error.clone(),
            ),
            // A commit: the same order, and a body of any size is not read.
            (
                "POST",
                COMMIT,
                &[LOGIN, explain_only, ("x-scope-orgid", "")],
                padded((1 << 20) + 1),
                400,
                explained("/api/v1/cost/imports/{import_id}/commit"),
            ),
            (
                "POST",
                COMMIT,
                &twice,
                padded((1 << 20) + 1),
                400,
                tenant_error.clone(),
            ),
            // A replay: as a commit.
            (
                "POST",
                REPLAY,
                &[LOGIN, explain_only, ("x-scope-orgid", "")],
                padded((1 << 20) + 1),
                400,
                explained("/api/v1/cost/imports/{import_id}/replay"),
            ),
            (
                "POST",
                REPLAY,
                &twice,
                padded((1 << 20) + 1),
                400,
                tenant_error.clone(),
            ),
            (
                "POST",
                "/api/v1/cost/imports/%FF/replay",
                &[LOGIN],
                String::new(),
                400,
                envelope("path: must be UTF-8"),
            ),
            (
                "POST",
                "/api/v1/cost/imports/%FF/commit",
                &[LOGIN],
                String::new(),
                400,
                envelope("path: must be UTF-8"),
            ),
            (
                "POST",
                IMPORTS,
                &[LOGIN],
                padded((1 << 20) + 1),
                413,
                envelope("the body is over 1 MiB"),
            ),
            (
                "POST",
                IMPORTS,
                &[LOGIN],
                "{}".to_owned(),
                400,
                envelope("delivery_id: is required"),
            ),
            // A part's header: after the tenant, before the database.
            (
                "PUT",
                PART,
                &[LOGIN, ("x-scope-orgid", "")],
                String::new(),
                400,
                tenant_error.clone(),
            ),
            (
                "PUT",
                PART,
                &[LOGIN],
                String::new(),
                400,
                hash_error.clone(),
            ),
            (
                "PUT",
                PART,
                &[LOGIN, (PART_SHA256, SHA256), (PART_SHA256, SHA256)],
                String::new(),
                400,
                hash_error.clone(),
            ),
            (
                "PUT",
                PART,
                &[LOGIN, (PART_SHA256, &upper_case)],
                String::new(),
                400,
                hash_error.clone(),
            ),
            (
                "PUT",
                PART,
                &[LOGIN, (PART_SHA256, &SHA256[1..])],
                String::new(),
                400,
                hash_error,
            ),
        ] {
            let answer = ask(method, path, headers, body).await;
            let ctx = format!("{method} {path} {headers:?}");
            assert_eq!(answer.status.as_u16(), status, "{ctx}: {}", answer.body);
            assert_eq!(answer.body, text, "{ctx}");
        }

        // Of 1 MiB exactly, the body passes: only the database is missing.
        let answer = ask("POST", SOURCES, &[LOGIN], padded(1 << 20)).await;
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);

        // And so it is for a `GET`, a commit, a replay and a part whose header is good.
        for (method, path) in [
            ("GET", IMPORT),
            ("POST", COMMIT),
            ("POST", REPLAY),
            ("PUT", PART),
        ] {
            let headers = [LOGIN, (PART_SHA256, SHA256)];
            let answer = ask(method, path, &headers, String::new()).await;
            assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
        }

        let answer = ask("GET", "/api/v1/cost/nothing", &[LOGIN], String::new()).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND);
        assert_eq!(answer.body, "");
    }
}
