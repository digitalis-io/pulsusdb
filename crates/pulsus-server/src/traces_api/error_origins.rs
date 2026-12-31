//! `GET /api/traces/v1/error_origins` (issue #871). Stubs: the route is not
//! mounted, and nothing is parsed or written.

use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use pulsus_read::{ErrorOrigins, ErrorOriginsRequest, ErrorOriginsRow, GraphWindow};

use crate::app::AppState;

async fn error_origins(_: State<AppState>, _: HeaderMap, _: RawQuery) -> Response {
    StatusCode::NOT_FOUND.into_response()
}

#[derive(Serialize)]
struct Body;

impl Body {
    fn of(_request: &ErrorOriginsRequest, _found: &ErrorOrigins) -> Self {
        Self
    }
}

#[cfg(test)]
mod tests {
    use super::super::error::testutil::error_body;
    use super::*;
    use pulsus_read::{ErrorGroup, GraphStep};

    fn row(by: &[&str], steps: &[(i64, u64, u64)]) -> ErrorOriginsRow {
        ErrorOriginsRow {
            by: by.iter().map(|value| value.to_string()).collect(),
            steps: steps.to_vec(),
        }
    }

    /// The body, byte for byte: without a step, with one, and empty.
    #[test]
    fn the_body_is_the_documented_one() {
        let request = |step_ns: i64| ErrorOriginsRequest {
            window: GraphWindow {
                start_ns: 0,
                end_ns: 1,
            },
            step: GraphStep::from_ns(step_ns),
            by: vec![ErrorGroup::Service, ErrorGroup::Operation],
        };
        let body = |step_ns: i64, groups: Vec<ErrorOriginsRow>, truncated: bool| {
            let found = ErrorOrigins { groups, truncated };
            serde_json::to_string(&Body::of(&request(step_ns), &found)).expect("serializes")
        };
        assert_eq!(
            body(0, vec![row(&["payments", "charge"], &[(0, 412, 3)])], true),
            concat!(
                r#"{"groups":[{"service":"payments","operation":"charge","#,
                r#""origin":412,"propagated":3}],"truncated":true}"#
            )
        );
        let steps = [(1_700_000_100_000, 1, 0), (1_700_000_700_000, 0, 2)];
        assert_eq!(
            body(60_000_000_000, vec![row(&["pay\"s", ""], &steps)], false),
            concat!(
                r#"{"groups":[{"service":"pay\"s","operation":"","steps":["#,
                r#"{"origin":1,"propagated":0,"startMs":1700000100000},"#,
                r#"{"origin":0,"propagated":2,"startMs":1700000700000}"#,
                r#"]}],"truncated":false}"#
            )
        );
        assert_eq!(body(0, vec![], false), r#"{"groups":[],"truncated":false}"#);
    }

    async fn run(query: &str) -> (StatusCode, String) {
        let state = State(super::super::graph::tests::test_state());
        let raw = RawQuery(Some(query.to_string()));
        error_body(error_origins(state, HeaderMap::new(), raw).await).await
    }

    /// Every fault is a `400` before the pool: the window's, then the
    /// step's, then `by`'s. A well-formed request stops at `503`.
    #[tokio::test]
    async fn a_fault_in_the_request_is_400_with_its_message() {
        let day = "start=1700000000&end=1700172800";
        for (query, want) in [
            (
                "start=200&end=100&step=abc&by=x".to_string(),
                "invalid range: end (100) must be greater than start (200)",
            ),
            (
                format!("{day}&step=1m&by=x"),
                "step of 1m0s is too small, minimum step for given range is 2m0s",
            ),
            (
                format!("{day}&by=resource"),
                "invalid 'by' \"resource\": expected service, operation or kind, \
                 or several separated by commas, each once",
            ),
            (
                format!("{day}&by=service,service"),
                "invalid 'by' \"service,service\": expected service, operation or kind, \
                 or several separated by commas, each once",
            ),
        ] {
            let (status, body) = run(&query).await;
            assert_eq!((status, body.as_str()), (StatusCode::BAD_REQUEST, want));
        }
        for query in ["", "by=kind,service&step=5m"] {
            assert_eq!(run(query).await.0, StatusCode::SERVICE_UNAVAILABLE);
        }
    }
}
