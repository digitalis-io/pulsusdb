//! `GET /api/traces/v1/error_origins` (issue #871; docs/api.md §4.6): parse
//! the window, `step` and `by` before the pool, run the engine's one
//! statement, and write the counts. PulsusDB's own: the reference has no
//! such route, so there is no compatibility alias.

use axum::Json;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::ser::{SerializeMap, Serializer};

use pulsus_model::{Tenant, tenant_from_headers};
use pulsus_read::{ErrorOrigins, ErrorOriginsRequest, ErrorOriginsRow, GraphWindow};

use crate::app::AppState;

use super::engine::with_engine;
use super::error::ApiError;
use super::params;

/// `GET /api/traces/v1/error_origins`.
pub(crate) async fn error_origins(
    State(state): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw): RawQuery,
) -> Response {
    // Issue #738: the tenant first, before any parameter is read.
    let tenant = match tenant_from_headers(&headers) {
        Ok(tenant) => tenant,
        Err(e) => return ApiError::Tenant(e).into_response(),
    };
    match answer(state, tenant, raw.as_deref().unwrap_or("")).await {
        Ok(res) => res,
        Err(e) => e.into_response(),
    }
}

async fn answer(state: AppState, tenant: Tenant, raw: &str) -> Result<Response, ApiError> {
    let now_ns = super::tags::now_unix_nanos();
    let window = params::parse_graph_params(raw, now_ns)?;
    let by = params::parse_error_groups(raw)?;
    let retention_days = state.retention_days().ok_or(ApiError::PoolUnavailable)?;
    let request = ErrorOriginsRequest {
        // docs/api.md §4, "Retention": the window starts at the cutoff.
        window: GraphWindow {
            start_ns: params::floored_start(
                window.start_ns,
                window.end_ns,
                params::retention_floor_ns(retention_days, now_ns),
            ),
            end_ns: window.end_ns,
        },
        step: window.step,
        by,
    };
    let asked = &request;
    let found = with_engine(&state, &tenant, None, |engine| async move {
        Ok(engine.error_origins(asked).await?)
    })
    .await?;
    Ok((StatusCode::OK, Json(Body::of(asked, &found))).into_response())
}

/// The answer, written straight to the body: its steps can number 100,000.
#[derive(Serialize)]
struct Body<'a> {
    groups: Vec<Group<'a>>,
    truncated: bool,
}

impl<'a> Body<'a> {
    fn of(request: &'a ErrorOriginsRequest, found: &'a ErrorOrigins) -> Self {
        Self {
            groups: found
                .groups
                .iter()
                .map(|row| Group { request, row })
                .collect(),
            truncated: found.truncated,
        }
    }
}

/// One group: a field for each name in `by`, then its counts, or its steps.
struct Group<'a> {
    request: &'a ErrorOriginsRequest,
    row: &'a ErrorOriginsRow,
}

#[derive(Serialize)]
struct Step {
    origin: u64,
    propagated: u64,
    #[serde(rename = "startMs")]
    start_ms: i64,
}

impl Serialize for Group<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut fields = serializer.serialize_map(None)?;
        for (group, value) in self.request.by.iter().zip(&self.row.by) {
            fields.serialize_entry(group.name(), value)?;
        }
        if self.request.step.is_some() {
            fields.serialize_entry("steps", &Steps(&self.row.steps))?;
        } else if let [(_, origin, propagated)] = self.row.steps.as_slice() {
            fields.serialize_entry("origin", origin)?;
            fields.serialize_entry("propagated", propagated)?;
        }
        fields.end()
    }
}

struct Steps<'a>(&'a [(i64, u64, u64)]);

impl Serialize for Steps<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|&(start_ms, origin, propagated)| Step {
            origin,
            propagated,
            start_ms,
        }))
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
