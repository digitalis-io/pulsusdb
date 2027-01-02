//! The carbon API (issue #1146, docs/api.md): a source of emissions and its
//! manifests are registered and listed, and a month of an account arrives in
//! parts, is committed, checked and published. Mounted as the cost API is
//! ([`crate::costql_api`]), with the same handlers.

use axum::Router;

use crate::app::AppState;

// Not mounted yet.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
}

pub(crate) fn upload_router() -> Router<AppState> {
    Router::new()
}
