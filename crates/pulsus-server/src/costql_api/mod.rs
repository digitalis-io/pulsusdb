//! The cost API (issue #1043, docs/api.md): a bill source and its manifests
//! are registered and listed. Mounted where the writer is.
//!
//! Every handler takes a [`request::CostRequest`], which is where the login
//! is asked for: these routes stand outside the login layer, so that a
//! method a path does not have is answered `405` first.

mod request;
mod sources;

use axum::Router;
use axum::routing::{get, put};

use crate::app::AppState;

/// `.route`-only with literal paths.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/cost/sources",
            get(sources::list).post(sources::register),
        )
        .route(
            "/api/v1/cost/sources/{source_id}/manifests/{mapping_version}",
            put(sources::register_manifest),
        )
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
                tenant_error,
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
        ] {
            let answer = ask(method, path, headers, body).await;
            let ctx = format!("{method} {path} {headers:?}");
            assert_eq!(answer.status.as_u16(), status, "{ctx}: {}", answer.body);
            assert_eq!(answer.body, text, "{ctx}");
        }

        // Of 1 MiB exactly, the body passes: only the database is missing.
        let answer = ask("POST", SOURCES, &[LOGIN], padded(1 << 20)).await;
        assert_eq!(answer.status, StatusCode::SERVICE_UNAVAILABLE);

        let answer = ask("GET", "/api/v1/cost/nothing", &[LOGIN], String::new()).await;
        assert_eq!(answer.status, StatusCode::NOT_FOUND);
        assert_eq!(answer.body, "");
    }
}
