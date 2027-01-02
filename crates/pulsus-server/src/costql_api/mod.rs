//! The cost API (issue #1043, docs/api.md): a bill source and its manifests
//! are registered and listed, and a bill arrives in parts, is committed,
//! checked and published. Mounted where the writer is.
//!
//! The handlers are those of every delivery ([`crate::delivery_api`]). Each
//! asks for the login itself: these routes stand outside the login layer, so
//! that a method a path does not have is answered `405` first.

use axum::Router;
use axum::routing::{get, post, put};
use pulsus_costql::kind::CostQl;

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
}

/// The one cost route without a request deadline: a part may take longer to
/// arrive. Its own limits are the intake's.
pub(crate) fn upload_router() -> Router<AppState> {
    Router::new().route(
        "/api/v1/cost/imports/{import_id}/parts/{part}",
        put(imports::send_part::<CostQl>),
    )
}
