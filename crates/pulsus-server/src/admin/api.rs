//! The admin JSON API, `/admin/api/v1/…`: the same view values the pages
//! render.

use std::collections::BTreeMap;

use axum::Json;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use pulsus_setup::{Inputs, Validated};
use serde_json::json;

use super::views::{self, DatabaseView, StatusView};
use crate::app::AppState;

pub(crate) async fn status(State(state): State<AppState>) -> Json<StatusView> {
    Json(StatusView::build(&state).await)
}

pub(crate) async fn database(State(state): State<AppState>) -> Json<DatabaseView> {
    Json(DatabaseView::build(&state).await)
}

pub(crate) async fn config(State(state): State<AppState>) -> Response {
    match views::config_json(&state.config) {
        Ok(value) => Json(value).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "failed to render configuration");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "errors": [{"field": null, "message": "failed to render configuration"}]
                })),
            )
                .into_response()
        }
    }
}

/// The setup API's body: a JSON object of form fields to strings, read by
/// the same `Inputs::from_pairs` and `validate` as the form. A body that is
/// not such an object is `400`; refused inputs are `422`. Accepted inputs
/// answer with `warnings`, `[]` when there are none.
fn setup_validated(body: &[u8]) -> Result<Validated, Box<Response>> {
    let pairs: BTreeMap<String, String> = serde_json::from_slice(body).map_err(|failure| {
        Box::new(
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"errors": [{"field": null, "message": failure.to_string()}]})),
            )
                .into_response(),
        )
    })?;
    pulsus_setup::validate(&Inputs::from_pairs(pairs)).map_err(|errors| {
        Box::new(
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "errors": errors })),
            )
                .into_response(),
        )
    })
}

pub(crate) async fn setup_validate(body: Bytes) -> Response {
    match setup_validated(&body) {
        Ok(v) => Json(json!({ "totals": v.totals(), "warnings": v.warnings })).into_response(),
        Err(res) => *res,
    }
}

pub(crate) async fn setup_bundle(body: Bytes) -> Response {
    match setup_validated(&body) {
        Ok(validated) => {
            let files: Vec<serde_json::Value> = pulsus_setup::bundle(&validated)
                .into_iter()
                .map(|file| {
                    let destination = pulsus_setup::destination_label(&validated, &file.path);
                    json!({ "path": file.path, "destination": destination, "content": file.content })
                })
                .collect();
            Json(json!({ "totals": validated.totals(), "warnings": validated.warnings, "files": files }))
                .into_response()
        }
        Err(res) => *res,
    }
}

/// Issue #948: `404` when this server runs no membership.
fn membership_off() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({"errors": [{"field": null, "message": "membership is off"}]})),
    )
        .into_response()
}

/// `GET /admin/api/v1/cluster`: this server's member map.
pub(crate) async fn cluster(State(state): State<AppState>) -> Response {
    let Some(peers) = state.recent.as_ref().and_then(|r| r.peers()) else {
        return membership_off();
    };
    Json(peers.cluster(peers.now_ms())).into_response()
}

/// `POST /admin/api/v1/cluster/leave` with `{"name"?: string}`: this server
/// leaves, or another member is asked to leave or, stopped, removed.
pub(crate) async fn cluster_leave(State(state): State<AppState>, body: Bytes) -> Response {
    let Some(peers) = state.recent.as_ref().and_then(|r| r.peers()) else {
        return membership_off();
    };
    // An unknown field is refused before anything changes: a misspelt
    // `name` must not make this server leave.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Leave {
        name: Option<String>,
    }
    let leave: Leave = if body.iter().all(u8::is_ascii_whitespace) {
        Leave { name: None }
    } else {
        match serde_json::from_slice(&body) {
            Ok(l) => l,
            Err(failure) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"errors": [{"field": null, "message": failure.to_string()}]})),
                )
                    .into_response();
            }
        }
    };
    let answer = peers.leave(leave.name.as_deref()).await;
    crate::peer_api::json_answer(answer.status, answer.body)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use pulsus_config::Config;
    use pulsus_recent::members::State;
    use pulsus_recent::peer::{PeerConfig, Peers};
    use tower::ServiceExt;

    /// The admin router of a server whose membership is on.
    fn admin(peers: &Arc<Peers>) -> axum::Router {
        crate::admin::router(&Config::default(), None)
            .with_state(crate::app::test_state_with_recent(peers))
    }

    fn peers() -> Arc<Peers> {
        Peers::new(PeerConfig::new(
            "a",
            vec![("a".to_string(), "127.0.0.1:1".to_string())],
            None,
            "test",
        ))
    }

    /// `admin:admin`.
    const PAIR: &str = "Basic YWRtaW46YWRtaW4=";

    async fn call(app: axum::Router, req: Request<Body>) -> (StatusCode, serde_json::Value) {
        let res = app.oneshot(req).await.expect("a response");
        let status = res.status();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("the body");
        (status, serde_json::from_slice(&body).expect("a JSON body"))
    }

    fn leave(body: &str) -> Request<Body> {
        Request::post("/admin/api/v1/cluster/leave")
            .header(header::AUTHORIZATION, PAIR)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .expect("a request")
    }

    /// With membership on, `GET /admin/api/v1/cluster` answers the map.
    #[tokio::test]
    async fn the_cluster_view_answers_with_membership_on() {
        let membership = peers();
        let req = Request::get("/admin/api/v1/cluster")
            .header(header::AUTHORIZATION, PAIR)
            .body(Body::empty())
            .expect("a request");
        let (status, json) = call(admin(&membership), req).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        assert_eq!(json["self"], "a", "{json}");
        assert_eq!(json["state"], "active", "{json}");
        assert_eq!(json["members"][0]["name"], "a", "{json}");
    }

    /// A leave with an unknown field is `400`, and this server does not
    /// leave; `{}` makes it leave.
    #[tokio::test]
    async fn a_leave_with_an_unknown_field_changes_nothing() {
        let membership = peers();
        let (status, json) = call(admin(&membership), leave(r#"{"member":"c"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(
            membership.own().state,
            State::Active,
            "left on a misspelt field"
        );
        let (status, json) = call(admin(&membership), leave("{}")).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{json}");
        assert_eq!(json["state"], "leaving", "{json}");
        assert_eq!(membership.own().state, State::Leaving, "this server leaves");
    }
}
