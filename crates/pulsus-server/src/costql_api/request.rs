//! What every cost handler starts from, and how each refusal is answered.

use axum::RequestExt;
use axum::body::Bytes;
use axum::extract::{FromRequest, MatchedPath, RawPathParams, Request};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use pulsus_clickhouse::ChClient;
use pulsus_costql::catalogue::{CatalogueTables, ClaimError};
use pulsus_costql::errors::CostError;
use pulsus_costql::source::Refusal;
use pulsus_model::Tenant;

use crate::app::AppState;
use crate::{chconfig, middleware, prom_api, request_id};

/// The largest body a cost route reads.
const MAX_BODY_BYTES: usize = 1 << 20;

/// A request that has passed what all cost routes refuse, in this order: the
/// login, `X-Pulsus-Explain: only`, the tenant, the body's size, a path that
/// is not UTF-8.
pub(super) struct CostRequest {
    pub(super) tenant: Tenant,
    pub(super) body: Bytes,
    path: Vec<(String, String)>,
}

impl CostRequest {
    /// The path's segment `name`; empty when the route has none of it.
    pub(super) fn path(&self, name: &str) -> &str {
        self.path
            .iter()
            .find(|(segment, _)| segment == name)
            .map_or("", |(_, value)| value)
    }
}

impl FromRequest<AppState> for CostRequest {
    type Rejection = Response;

    async fn from_request(mut request: Request, state: &AppState) -> Result<Self, Response> {
        if let Some(refusal) = middleware::login_refusal(&state.config, request.headers()) {
            return Err(refusal);
        }
        if middleware::explain_mode(request.headers()) == middleware::ExplainMode::Only {
            let pattern = request.extensions().get::<MatchedPath>();
            return Err(middleware::explain_only_refusal(pattern, request.uri()));
        }
        let refused = |reason: CostError| Refused(reason).into_response();
        let tenant = pulsus_model::tenant_from_headers(request.headers())
            .map_err(|failure| refused(failure.into()))?;
        let segments = request.extract_parts::<RawPathParams>().await;
        let body = axum::body::to_bytes(request.into_body(), MAX_BODY_BYTES)
            .await
            .map_err(|_| refused(CostError::BodyTooLarge))?;
        let path = segments
            .map_err(|_| refused(Refusal::new("path", "must be UTF-8").into()))?
            .iter()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect();
        Ok(CostRequest { tenant, body, path })
    }
}

/// The catalogue as one request reaches it.
pub(super) struct Storage {
    pub(super) client: ChClient,
    pub(super) tables: CatalogueTables,
}

/// The one way from a request to ClickHouse: a client bound to one server.
pub(super) async fn storage(state: &AppState) -> Result<Storage, CostError> {
    let pool = state.pool.read().await.clone().ok_or(CostError::NotReady)?;
    let config = &state.config;
    let client = ChClient::from_shared_pool(pool, config.query_timeout.0)
        .with_consistency(chconfig::consistency_from(config))
        .map_err(ClaimError::from)?;
    Ok(Storage {
        client,
        tables: CatalogueTables {
            database: config.clickhouse.database.clone(),
            cluster: config.cluster.clone(),
            insert_quorum: config.clickhouse.insert_quorum,
            log_comment: request_id::current(),
        },
    })
}

/// A refusal as a response: the PromQL error envelope.
pub(super) struct Refused(CostError);

impl<Reason: Into<CostError>> From<Reason> for Refused {
    fn from(reason: Reason) -> Self {
        Refused(reason.into())
    }
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        if let CostError::Unavailable(ClaimError::TwoRows { table, key }) = &self.0 {
            tracing::error!(table, key, "two cost registrations stand under one key");
        }
        let answer = self.0.answer();
        let status =
            StatusCode::from_u16(answer.status).expect("the table of answers holds HTTP statuses");
        prom_api::envelope_response(status, answer.error_type, self.0.text())
    }
}
