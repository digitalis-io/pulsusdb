//! The carbon API (issue #1146, docs/api.md): a source of emissions and its
//! manifests are registered and listed, and a month of an account arrives in
//! parts, is committed, checked and published. Mounted as the cost API is
//! ([`crate::costql_api`]), with the same handlers.

use axum::Router;
use axum::routing::{get, post, put};
use pulsus_carbonql::kind::CarbonQl;

use crate::app::AppState;
use crate::delivery_api::{imports, sources};

/// `.route`-only with literal paths.
pub(crate) fn router() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/carbon/sources",
            get(sources::list::<CarbonQl>).post(sources::register::<CarbonQl>),
        )
        .route(
            "/api/v1/carbon/sources/{source_id}/manifests/{mapping_version}",
            put(sources::register_manifest::<CarbonQl>),
        )
        .route(
            "/api/v1/carbon/sources/{source_id}/imports",
            post(imports::create::<CarbonQl>),
        )
        .route(
            "/api/v1/carbon/imports/{import_id}",
            get(imports::show::<CarbonQl>),
        )
        .route(
            "/api/v1/carbon/imports/{import_id}/commit",
            post(imports::commit::<CarbonQl>),
        )
        .route(
            "/api/v1/carbon/imports/{import_id}/replay",
            post(imports::replay::<CarbonQl>),
        )
}

/// The one carbon route without a request deadline: a part may take longer to
/// arrive. Its own limits are the intake's.
pub(crate) fn upload_router() -> Router<AppState> {
    Router::new().route(
        "/api/v1/carbon/imports/{import_id}/parts/{part}",
        put(imports::send_part::<CarbonQl>),
    )
}
