//! The handlers of a delivery: its create, its parts, its commit, its replay,
//! and how it stands.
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
    CommitImport, CreateImport, PART_SHA256, Registered, ReplayImport, Sent, commit_import,
    create_import, created_status, may_send_part, part_sha256, replay_import,
};
use pulsus_costql::delivery::catalogue::{
    Attempt, HeldPart, ImportRow, expire_if_due, import_attempts, new_batch_id, parts_held,
    take_step,
};
use pulsus_costql::delivery::import::{COMMIT_STEP, COMMITTED, ImportView, Quarantine, REPLAYED};
use pulsus_costql::delivery::publications::{Publication, scope_publications};
use pulsus_costql::delivery::{Delivery, ImportId};
use pulsus_costql::errors::CostError;
use pulsus_write::ingest::costql::{ArrivingPart, Checks, Committed, Destination, Intake};

use crate::app::AppState;
use crate::chconfig;

use super::request::{CostCaller, CostRequest, Refused, Storage, http_status, now_ms, storage};

/// `POST /api/v1/cost/sources/{source_id}/imports`.
pub(super) async fn create(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    request: CostRequest,
) -> Result<Response, Refused> {
    let delivery = bill::delivery(&request.body)?;
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: request.caller.tenant.as_str().to_owned(),
    };
    let source_id = request.caller.path("source_id");
    let (status, view) = imports
        .create(&checks, delivery, source_id, request.content())
        .await?;
    Ok((status, Json(view)).into_response())
}

/// `GET /api/v1/cost/imports/{import_id}`.
pub(super) async fn show(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: CostCaller,
) -> Result<Response, Refused> {
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, attempt) = imports.named(caller.path("import_id")).await?;
    let view = imports.stands(&checks, id, attempt).await?;
    Ok(Json(view).into_response())
}

/// `POST /api/v1/cost/imports/{import_id}/commit`.
pub(super) async fn commit(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: CostCaller,
) -> Result<Response, Refused> {
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, mut attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = stored_delivery(&attempt)?;
    let mut held: Option<Vec<HeldPart>> = None;
    loop {
        match commit_import(&id, attempt.state(), &delivery, held.as_deref())? {
            CommitImport::ReadParts => {
                held = Some(imports.parts(&id, &attempt, &delivery).await?);
            }
            CommitImport::Claim => {
                let step = (COMMIT_STEP, COMMITTED);
                imports.take_step(&id, &mut attempt, step).await?;
            }
            CommitImport::Stands => break,
        }
    }
    imports.read_scope_if_shown(&mut attempt, &delivery).await?;
    let view = imports.shown(&checks, id, attempt, delivery, held.unwrap_or_default());
    Ok((StatusCode::ACCEPTED, Json(view)).into_response())
}

/// `POST /api/v1/cost/imports/{import_id}/replay`.
pub(super) async fn replay(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: CostCaller,
) -> Result<Response, Refused> {
    let imports = Imports {
        storage: storage(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, mut attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = stored_delivery(&attempt)?;
    // What its own rows refuse waits for no publication.
    if attempt.depends_on_scope(&delivery) {
        imports.read_scope_if_shown(&mut attempt, &delivery).await?;
    }
    match replay_import(&id, &attempt)? {
        ReplayImport::Claim { step } => {
            let step = (step, REPLAYED);
            imports.take_step(&id, &mut attempt, step).await?;
        }
        ReplayImport::Stands => {}
    }
    let view = imports.stands(&checks, id, attempt).await?;
    Ok((StatusCode::ACCEPTED, Json(view)).into_response())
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
    let (part, rows) = may_send_part(&id, attempt.state(), &delivery, caller.path("part"))?;
    let Imports { storage, tenant } = imports;
    let to = Destination::new(
        storage.client,
        storage.tables,
        chconfig::landing_suffix(&state.config),
    );
    let arriving = ArrivingPart {
        tenant,
        id,
        attempt,
        delivery,
        part,
        rows,
        sha256,
        batch_id: new_batch_id()?,
        began,
    };
    intake.receive(&to, arriving, body).await?;
    Ok(Json(PartIsHeld { part }).into_response())
}

#[derive(Serialize)]
struct PartIsHeld {
    part: u64,
}

/// The imports of one tenant, as one request reaches them.
struct Imports {
    storage: Storage,
    tenant: String,
}

impl Imports {
    async fn create(
        self,
        checks: &Arc<Checks>,
        delivery: Delivery,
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
        let mut scope: Option<Vec<Publication>> = None;
        let created_at = now_ms();
        let sent = Sent {
            delivery: &delivery,
            source_id,
            identity: &identity,
            created_at,
        };
        loop {
            if let Some(newest) = &mut newest {
                self.expire(&identity, newest).await?;
            }
            match create_import(
                &sent,
                newest.as_ref(),
                registered.as_ref(),
                scope.as_deref(),
            )? {
                CreateImport::Conflict => {
                    let scope = self.scope(source_id, &delivery).await?;
                    let view = ImportView::conflict(delivery.rows_per_part, &scope);
                    return Ok((StatusCode::CONFLICT, view));
                }
                CreateImport::Again(held) => {
                    let held = held.clone();
                    let view = self.stands(checks, id(held.attempt), held).await?;
                    return Ok((StatusCode::OK, view));
                }
                CreateImport::LookUp => {
                    let version = delivery.mapping_version;
                    let found =
                        newest_manifest(client, tables, &self.tenant, source_id, version).await?;
                    registered = Some(bill::registered(&found)?);
                }
                CreateImport::ReadScope => {
                    scope = Some(self.scope(source_id, &delivery).await?);
                }
                CreateImport::Claim {
                    attempt,
                    quarantine,
                    account_scope,
                } => {
                    let quarantine_reason = quarantine.map_or("", Quarantine::reason);
                    let row = ImportRow {
                        tenant_id: self.tenant.clone(),
                        identity: identity.clone(),
                        attempt,
                        source_id: source_id.to_owned(),
                        content_hash: delivery.content_hash.clone(),
                        content: content.clone(),
                        quarantine_reason: quarantine_reason.to_owned(),
                        validate_only: delivery.validates.is_some(),
                        account_scope: account_scope.to_vec(),
                        created_at,
                        claim_id: claim::new_claim_id()?,
                    };
                    match claim::claim(client, tables, row).await? {
                        Standing::Ours(row) => {
                            let created = Attempt {
                                publications: scope,
                                ..Attempt::created(row)
                            };
                            let status = http_status(created_status(created.state()));
                            let view = ImportView::of(&id(attempt), &delivery, &created, &[]);
                            return Ok((status, view));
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

    async fn take_step(
        &self,
        id: &ImportId,
        attempt: &mut Attempt,
        (number, outcome): (u32, &str),
    ) -> Result<(), CostError> {
        let Storage { client, tables } = &self.storage;
        let step = (number, outcome, Vec::new());
        let (tenant, identity) = (&self.tenant, &id.identity);
        take_step(client, tables, tenant, identity, attempt, step, now_ms()).await?;
        Ok(())
    }

    /// Every publication of the delivery's scope, the newest first.
    async fn scope(
        &self,
        source_id: &str,
        delivery: &Delivery,
    ) -> Result<Vec<Publication>, CostError> {
        let Storage { client, tables } = &self.storage;
        let scope_key = delivery.scope_key(source_id);
        Ok(scope_publications(client, tables, &self.tenant, scope_key, &[]).await?)
    }

    /// Reads the publications of its scope, unless `attempt` has them or is
    /// shown without them.
    async fn read_scope_if_shown(
        &self,
        attempt: &mut Attempt,
        delivery: &Delivery,
    ) -> Result<(), CostError> {
        if attempt.publications.is_none() && attempt.is_shown_with_scope(delivery) {
            let scope = self.scope(&attempt.import.source_id, delivery).await?;
            attempt.publications = Some(scope);
        }
        Ok(())
    }

    /// The parts that `attempt` shows.
    async fn parts(
        &self,
        id: &ImportId,
        attempt: &Attempt,
        delivery: &Delivery,
    ) -> Result<Vec<HeldPart>, CostError> {
        if !attempt.state().has_parts() {
            return Ok(Vec::new());
        }
        let Storage { client, tables } = &self.storage;
        let (tenant, part_count) = (&self.tenant, delivery.part_count);
        Ok(parts_held(client, tables, tenant, id, attempt, part_count).await?)
    }

    /// The answer of a request that shows an import.
    async fn stands(
        self,
        checks: &Arc<Checks>,
        id: ImportId,
        mut attempt: Attempt,
    ) -> Result<ImportView, CostError> {
        let delivery = stored_delivery(&attempt)?;
        self.read_scope_if_shown(&mut attempt, &delivery).await?;
        let parts = self.parts(&id, &attempt, &delivery).await?;
        Ok(self.shown(checks, id, attempt, delivery, parts))
    }

    /// The view of an import, whose check or publication is started if it is
    /// due.
    fn shown(
        self,
        checks: &Arc<Checks>,
        id: ImportId,
        attempt: Attempt,
        delivery: Delivery,
        parts: Vec<HeldPart>,
    ) -> ImportView {
        let view = ImportView::of(&id, &delivery, &attempt, &parts);
        let Storage { client, tables } = self.storage;
        let import = Committed {
            tenant: self.tenant,
            id,
            attempt,
            delivery,
            parts,
        };
        checks.carry_on(client, tables, import);
        view
    }
}

/// The create of an import that stands: its body was accepted once.
fn stored_delivery(attempt: &Attempt) -> Result<Delivery, CostError> {
    bill::delivery(attempt.import.content.as_bytes()).map_err(CostError::not_readable)
}
