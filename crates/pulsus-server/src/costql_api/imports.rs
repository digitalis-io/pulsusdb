//! The handlers of a delivery: its create, its parts, and how it stands.
//! What each is answered is decided in `pulsus_costql::delivery`.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::Serialize;
use tokio::time::Instant;

use pulsus_catalogue::claim::{self, Standing};
use pulsus_costql::bill;
use pulsus_costql::catalogue::newest_manifest;
use pulsus_costql::delivery::answer::{
    CreateImport, PART_SHA256, Registered, create_import, created_status, may_send_part,
    part_sha256,
};
use pulsus_costql::delivery::catalogue::{
    Attempt, ImportRow, expire_if_due, import_attempts, new_batch_id, parts_held,
};
use pulsus_costql::delivery::import::ImportView;
use pulsus_costql::delivery::{Delivery, ImportId};
use pulsus_costql::errors::CostError;
use pulsus_write::ingest::costql::{ArrivingPart, Destination, Intake};

use crate::app::AppState;
use crate::chconfig;

use super::request::{CostCaller, CostRequest, Refused, Storage, http_status, now_ms, storage};

/// `POST /api/v1/cost/sources/{source_id}/imports`.
pub(super) async fn create(
    State(state): State<AppState>,
    request: CostRequest,
) -> Result<Response, Refused> {
    let delivery = bill::delivery(&request.body)?;
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: request.caller.tenant.as_str().to_owned(),
    };
    let source_id = request.caller.path("source_id");
    let (status, view) = imports
        .create(&delivery, source_id, request.content())
        .await?;
    Ok((status, Json(view)).into_response())
}

/// `GET /api/v1/cost/imports/{import_id}`.
pub(super) async fn show(
    State(state): State<AppState>,
    caller: CostCaller,
) -> Result<Response, Refused> {
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, attempt) = imports.named(caller.path("import_id")).await?;
    Ok(Json(imports.view(&id, &attempt).await?).into_response())
}

/// `PUT /api/v1/cost/imports/{import_id}/parts/{part}`.
pub(super) async fn send_part(
    State(state): State<AppState>,
    Extension(intake): Extension<Arc<Intake>>,
    caller: CostCaller,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Refused> {
    let began = Instant::now();
    let sent: Vec<&[u8]> = headers
        .get_all(PART_SHA256)
        .iter()
        .map(|value| value.as_bytes())
        .collect();
    let sha256 = part_sha256(&sent)?;
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = stored_delivery(&attempt)?;
    let (part, rows) = may_send_part(&id, &attempt.state(), &delivery, caller.path("part"))?;
    let Imports { storage, tenant } = imports;
    let to = Destination::new(
        storage.client,
        storage.tables,
        chconfig::landing_suffix(&state.config),
    );
    let arriving = ArrivingPart {
        tenant,
        id,
        source_id: attempt.import.source_id,
        delivery,
        part,
        rows,
        sha256,
        batch_id: new_batch_id()?,
        began,
    };
    intake.receive(&to, arriving, body).await?;
    Ok(Json(HeldPart { part }).into_response())
}

#[derive(Serialize)]
struct HeldPart {
    part: u64,
}

/// The imports of one tenant, as one request reaches them.
struct Imports {
    storage: Storage,
    tenant: String,
}

impl Imports {
    async fn create(
        &self,
        delivery: &Delivery,
        source_id: &str,
        content: String,
    ) -> Result<(StatusCode, ImportView), CostError> {
        let Storage { client, tables } = &self.storage;
        let identity = delivery.identity(&self.tenant, source_id);
        let id = |attempt| ImportId {
            identity: identity.clone(),
            attempt,
        };
        let mut newest = self.attempts(&identity).await?.pop();
        let mut registered: Option<Registered> = None;
        loop {
            if let Some(newest) = &mut newest {
                self.expire(&identity, newest).await?;
            }
            match create_import(delivery, source_id, newest.as_ref(), registered.as_ref())? {
                CreateImport::Conflict => {
                    let view = ImportView::conflict(delivery.rows_per_part);
                    return Ok((StatusCode::CONFLICT, view));
                }
                CreateImport::Again(held) => {
                    let view = self.view(&id(held.attempt), held).await?;
                    return Ok((StatusCode::OK, view));
                }
                CreateImport::LookUp => {
                    let version = delivery.mapping_version;
                    let found =
                        newest_manifest(client, tables, &self.tenant, source_id, version).await?;
                    registered = Some(bill::registered(&found)?);
                }
                CreateImport::Claim {
                    attempt,
                    quarantine_reason,
                } => {
                    let row = ImportRow {
                        tenant_id: self.tenant.clone(),
                        identity: identity.clone(),
                        attempt,
                        source_id: source_id.to_owned(),
                        content_hash: delivery.content_hash.clone(),
                        content: content.clone(),
                        quarantine_reason: quarantine_reason.to_owned(),
                        validate_only: delivery.validates.is_some(),
                        created_at: now_ms(),
                        claim_id: claim::new_claim_id()?,
                    };
                    match claim::claim(client, tables, row).await? {
                        Standing::Ours(row) => {
                            let created = Attempt::created(row);
                            let state = created.state();
                            let view = ImportView::of(
                                &id(attempt),
                                delivery.rows_per_part,
                                &state,
                                Vec::new(),
                            );
                            return Ok((http_status(created_status(&state)), view));
                        }
                        // Another's stands: this create is its repeat, or
                        // another delivery under its ID.
                        Standing::Theirs(_) => {
                            newest = self.attempts(&identity).await?.pop();
                        }
                    }
                }
            }
        }
    }

    /// The import that `text` names.
    async fn named(&self, text: &str) -> Result<(ImportId, Attempt), CostError> {
        let none = || CostError::NoImport(text.to_owned());
        // Also for what names none: a database without these tables says so.
        let id = ImportId::parse(text);
        let identity = id.as_ref().map_or(text, |id| &id.identity);
        let attempts = self.attempts(identity).await?;
        let id = id.ok_or_else(none)?;
        let mut attempt = attempts
            .into_iter()
            .find(|attempt| attempt.attempt == id.attempt)
            .ok_or_else(none)?;
        self.expire(&id.identity, &mut attempt).await?;
        Ok((id, attempt))
    }

    async fn attempts(&self, identity: &str) -> Result<Vec<Attempt>, CostError> {
        let Storage { client, tables } = &self.storage;
        Ok(import_attempts(client, tables, &self.tenant, identity).await?)
    }

    async fn expire(&self, identity: &str, attempt: &mut Attempt) -> Result<(), CostError> {
        let Storage { client, tables } = &self.storage;
        expire_if_due(client, tables, &self.tenant, identity, attempt, now_ms()).await?;
        Ok(())
    }

    async fn view(&self, id: &ImportId, attempt: &Attempt) -> Result<ImportView, CostError> {
        let Storage { client, tables } = &self.storage;
        let state = attempt.state();
        let parts = match state.is_receiving() {
            true => parts_held(client, tables, &self.tenant, id).await?,
            false => Vec::new(),
        };
        let rows_per_part = stored_delivery(attempt)?.rows_per_part;
        Ok(ImportView::of(id, rows_per_part, &state, parts))
    }
}

/// The create of an import that stands: its body was accepted once.
fn stored_delivery(attempt: &Attempt) -> Result<Delivery, CostError> {
    bill::delivery(attempt.import.content.as_bytes()).map_err(CostError::not_readable)
}
