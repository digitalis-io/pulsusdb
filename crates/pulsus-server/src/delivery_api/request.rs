//! What every handler of a delivery starts from, and how each refusal is answered.

use std::marker::PhantomData;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, MatchedPath, RawPathParams, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use axum::{Json, RequestPartsExt};
use serde::Serialize;

use pulsus_catalogue::claim::{CatalogueTables, ClaimError};
use pulsus_clickhouse::{ChClient, ChError, ChPool};
use pulsus_config::Config;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::fields::Refusal;
use pulsus_delivery::kind::DataKind;
use pulsus_delivery::log::Event;
use pulsus_model::Tenant;

use crate::app::AppState;
use crate::{chconfig, middleware, prom_api, request_id};

/// The largest JSON body that is read.
const MAX_BODY_BYTES: usize = 1 << 20;

/// A request that has passed what all these routes refuse, in this order: the
/// login, `X-Pulsus-Explain: only`, the tenant, a path that is not UTF-8.
/// Its body is not touched.
pub(crate) struct Caller {
    pub(super) tenant: Tenant,
    path: Vec<(String, String)>,
}

impl Caller {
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
    pulsus_model::tenant_from_headers(&parts.headers).map_err(|failure| refusal(failure.into()))
}

/// `tenant` with the path it asked for.
async fn caller(tenant: Tenant, parts: &mut Parts) -> Result<Caller, Response> {
    let segments = parts
        .extract::<RawPathParams>()
        .await
        .map_err(|_| refusal(Refusal::new("path", "must be UTF-8").into()))?;
    let path = segments
        .iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    Ok(Caller { tenant, path })
}

impl FromRequestParts<AppState> for Caller {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Response> {
        let tenant = admitted(parts, state)?;
        caller(tenant, parts).await
    }
}

/// A caller with a JSON body of at most 1 MiB, whose size is asked before
/// what the path names.
pub(crate) struct JsonRequest {
    pub(super) caller: Caller,
    pub(super) body: Bytes,
}

impl JsonRequest {
    /// The body as it was sent: JSON, so UTF-8.
    pub(super) fn content(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

impl FromRequest<AppState> for JsonRequest {
    type Rejection = Response;

    async fn from_request(request: Request, state: &AppState) -> Result<Self, Response> {
        let (mut parts, body) = request.into_parts();
        let tenant = admitted(&parts, state)?;
        let body = axum::body::to_bytes(body, MAX_BODY_BYTES)
            .await
            .map_err(|_| refusal(DeliveryError::BodyTooLarge))?;
        let caller = caller(tenant, &mut parts).await?;
        Ok(JsonRequest { caller, body })
    }
}

/// Unix milliseconds.
pub(super) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as i64)
}

/// The catalogue of one kind as a request or a task of this process reaches
/// it.
pub(crate) struct Storage {
    pub(crate) client: ChClient,
    pub(crate) tables: CatalogueTables,
}

/// The one way from a request to ClickHouse: a client bound to one server.
pub(super) async fn storage<Kind: DataKind>(state: &AppState) -> Result<Storage, DeliveryError> {
    let pool = state.pool.read().await.clone();
    let pool = pool.ok_or(DeliveryError::NotReady)?;
    let storage = storage_over::<Kind>(pool, &state.config, request_id::current());
    Ok(storage.map_err(ClaimError::from)?)
}

/// A client over `pool`, bound to one server, whose statements carry
/// `log_comment`.
pub(crate) fn storage_over<Kind: DataKind>(
    pool: Arc<ChPool>,
    config: &Config,
    log_comment: Option<String>,
) -> Result<Storage, ChError> {
    let client = ChClient::from_shared_pool(pool, config.query_timeout.0)
        .with_consistency(chconfig::consistency_from(config))?;
    Ok(Storage {
        client,
        tables: CatalogueTables {
            database: config.clickhouse.database.clone(),
            language: Kind::LANGUAGE,
            cluster: config.cluster.clone(),
            insert_quorum: config.clickhouse.insert_quorum,
            log_comment,
        },
    })
}

/// A status that an [`pulsus_delivery::errors::ErrorAnswer`] has.
pub(crate) fn http_status(status: u16) -> StatusCode {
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

/// Why a route of `Kind` refuses a request.
pub(crate) struct Refused<Kind> {
    error: DeliveryError,
    kind: PhantomData<Kind>,
}

impl<Kind, Reason: Into<DeliveryError>> From<Reason> for Refused<Kind> {
    fn from(reason: Reason) -> Self {
        Refused {
            error: reason.into(),
            kind: PhantomData,
        }
    }
}

impl<Kind: DataKind> IntoResponse for Refused<Kind> {
    fn into_response(self) -> Response {
        let error = self.error.of_kind::<Kind>();
        if let DeliveryError::Unavailable(ClaimError::TwoRows { table, key }) = &error {
            Kind::log(Event::TwoRows { table, key });
        }
        refusal(error)
    }
}

/// A refusal as a response: the PromQL error envelope.
fn refusal(error: DeliveryError) -> Response {
    let answer = error.answer();
    let status = http_status(answer.status);
    match error.missing_parts() {
        None => prom_api::envelope_response(status, answer.error_type, error.text()),
        Some(missing_parts) => {
            let body = PartsMissing {
                status: "error",
                error_type: answer.error_type,
                error: error.text(),
                missing_parts,
            };
            (status, Json(body)).into_response()
        }
    }
}
