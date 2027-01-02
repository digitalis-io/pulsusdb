//! What every cost handler starts from, and how each refusal is answered.

use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, MatchedPath, RawPathParams, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::{Json, RequestPartsExt};
use serde::Serialize;

use pulsus_catalogue::claim::{CatalogueTables, ClaimError};
use pulsus_clickhouse::ChClient;
use pulsus_costql::errors::CostError;
use pulsus_costql::fields::Refusal;
use pulsus_model::Tenant;

use crate::app::AppState;
use crate::{chconfig, middleware, prom_api, request_id};

/// The largest body a cost route reads.
const MAX_BODY_BYTES: usize = 1 << 20;

/// A request that has passed what all cost routes refuse, in this order: the
/// login, `X-Pulsus-Explain: only`, the tenant, a path that is not UTF-8.
/// Its body is not touched.
pub(super) struct CostCaller {
    pub(super) tenant: Tenant,
    path: Vec<(String, String)>,
}

impl CostCaller {
    /// The path's segment `name`; empty when the route has none of it.
    pub(super) fn path(&self, name: &str) -> &str {
        self.path
            .iter()
            .find(|(segment, _)| segment == name)
            .map_or("", |(_, value)| value)
    }
}

/// The tenant of a request that may be answered at all.
#[allow(clippy::result_large_err)] // The refusal is the response itself.
fn admitted(parts: &Parts, state: &AppState) -> Result<Tenant, Response> {
    if let Some(refusal) = middleware::login_refusal(&state.config, &parts.headers) {
        return Err(refusal);
    }
    if middleware::explain_mode(&parts.headers) == middleware::ExplainMode::Only {
        let pattern = parts.extensions.get::<MatchedPath>();
        return Err(middleware::explain_only_refusal(pattern, &parts.uri));
    }
    pulsus_model::tenant_from_headers(&parts.headers)
        .map_err(|failure| Refused(failure.into()).into_response())
}

/// `tenant` with the path it asked for.
async fn caller(tenant: Tenant, parts: &mut Parts) -> Result<CostCaller, Response> {
    let segments = parts
        .extract::<RawPathParams>()
        .await
        .map_err(|_| Refused(Refusal::new("path", "must be UTF-8").into()).into_response())?;
    let path = segments
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    Ok(CostCaller { tenant, path })
}

impl FromRequestParts<AppState> for CostCaller {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Response> {
        let tenant = admitted(parts, state)?;
        caller(tenant, parts).await
    }
}

/// A caller with a JSON body of at most 1 MiB, whose size is asked before
/// what the path names.
pub(super) struct CostRequest {
    pub(super) caller: CostCaller,
    pub(super) body: Bytes,
}

impl CostRequest {
    /// The body as it was sent: JSON, so UTF-8.
    pub(super) fn content(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

impl FromRequest<AppState> for CostRequest {
    type Rejection = Response;

    async fn from_request(request: Request, state: &AppState) -> Result<Self, Response> {
        let (mut parts, body) = request.into_parts();
        let tenant = admitted(&parts, state)?;
        let body = axum::body::to_bytes(body, MAX_BODY_BYTES)
            .await
            .map_err(|_| Refused(CostError::BodyTooLarge).into_response())?;
        let caller = caller(tenant, &mut parts).await?;
        Ok(CostRequest { caller, body })
    }
}

/// Unix milliseconds.
pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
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
            language: "cost",
            cluster: config.cluster.clone(),
            insert_quorum: config.clickhouse.insert_quorum,
            log_comment: request_id::current(),
        },
    })
}

/// A status `pulsus_costql` decided on.
pub(super) fn http_status(status: u16) -> StatusCode {
    StatusCode::from_u16(status).expect("only HTTP statuses are decided on")
}

/// The PromQL error envelope with the parts that a commit misses.
#[derive(Serialize)]
struct PartsMissing<'a> {
    status: &'static str,
    #[serde(rename = "errorType")]
    error_type: &'static str,
    error: String,
    missing_parts: &'a [u64],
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
        let status = http_status(answer.status);
        match self.0.missing_parts() {
            None => prom_api::envelope_response(status, answer.error_type, self.0.text()),
            Some(missing_parts) => {
                let body = PartsMissing {
                    status: "error",
                    error_type: answer.error_type,
                    error: self.0.text(),
                    missing_parts,
                };
                (status, Json(body)).into_response()
            }
        }
    }
}
