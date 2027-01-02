//! The handlers of a delivery: its create, its parts, its commit, its replay,
//! and how it stands.
//! What each is answered is decided in [`pulsus_delivery::answer`].

use std::marker::PhantomData;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde::Serialize;
use tokio::time::Instant;

use pulsus_catalogue::claim::{self, Standing};
use pulsus_delivery::answer::{
    CommitImport, CreateImport, PART_SHA256, Registered, ReplayImport, Sent, commit_import,
    create_import, created_status, may_send_part, part_sha256, replay_import,
};
use pulsus_delivery::catalogue::{
    Attempt, HeldPart, ImportRow, expire_if_due, import_attempts, new_batch_id, parts_held,
    take_step,
};
use pulsus_delivery::create::{Delivery, ImportId};
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::import::{COMMIT_STEP, COMMITTED, ImportView, Quarantine, REPLAYED};
use pulsus_delivery::kind::DataKind;
use pulsus_delivery::log::Event;
use pulsus_delivery::publications::scope_publications;
use pulsus_delivery::publish::of_scope;
use pulsus_delivery::sources::newest_manifest;
use pulsus_write::ingest::delivery::{ArrivingPart, Checks, Committed, Destination, Intake};

use crate::app::AppState;
use crate::chconfig;

use super::request::{Caller, JsonRequest, Refused, Storage, http_status, now_ms, storage};

/// `POST /api/v1/{language}/sources/{source_id}/imports`.
pub(crate) async fn create<Kind: DataKind>(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    request: JsonRequest,
) -> Result<Response, Refused<Kind>> {
    let delivery = Delivery::<Kind>::parse(&request.body)?;
    let imports = Imports::<Kind> {
        kind: PhantomData,
        storage: storage::<Kind>(&state).await?,
        tenant: request.caller.tenant.as_str().to_owned(),
    };
    let source_id = request.caller.path("source_id");
    let (status, view) = imports
        .create(&checks, delivery, source_id, request.content())
        .await?;
    Ok((status, Json(view)).into_response())
}

/// `GET /api/v1/{language}/imports/{import_id}`.
pub(crate) async fn show<Kind: DataKind>(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: Caller,
) -> Result<Response, Refused<Kind>> {
    let imports = Imports::<Kind> {
        kind: PhantomData,
        storage: storage::<Kind>(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, attempt) = imports.named(caller.path("import_id")).await?;
    let view = imports.stands(&checks, id, attempt).await?;
    Ok(Json(view).into_response())
}

/// `POST /api/v1/{language}/imports/{import_id}/commit`.
pub(crate) async fn commit<Kind: DataKind>(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: Caller,
) -> Result<Response, Refused<Kind>> {
    let imports = Imports::<Kind> {
        kind: PhantomData,
        storage: storage::<Kind>(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, mut attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = attempt.delivery()?;
    let mut held: Option<Vec<HeldPart<Kind>>> = None;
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

/// `POST /api/v1/{language}/imports/{import_id}/replay`.
pub(crate) async fn replay<Kind: DataKind>(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    caller: Caller,
) -> Result<Response, Refused<Kind>> {
    let imports = Imports::<Kind> {
        kind: PhantomData,
        storage: storage::<Kind>(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, mut attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = attempt.delivery()?;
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

/// `PUT /api/v1/{language}/imports/{import_id}/parts/{part}`.
pub(crate) async fn send_part<Kind: DataKind>(
    State(state): State<AppState>,
    Extension(intake): Extension<Arc<Intake>>,
    caller: Caller,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, Refused<Kind>> {
    let began = Instant::now();
    let sent: Vec<&[u8]> = headers
        .get_all(PART_SHA256)
        .iter()
        .map(|value| value.as_bytes())
        .collect();
    let sha256 = part_sha256(&sent)?;
    let imports = Imports::<Kind> {
        kind: PhantomData,
        storage: storage::<Kind>(&state).await?,
        tenant: caller.tenant.as_str().to_owned(),
    };
    let (id, attempt) = imports.named(caller.path("import_id")).await?;
    let delivery = attempt.delivery()?;
    let (part, rows) = may_send_part(&id, attempt.state(), &delivery, caller.path("part"))?;
    let Imports {
        storage, tenant, ..
    } = imports;
    let to = Destination::new::<Kind>(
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
struct Imports<Kind> {
    kind: PhantomData<Kind>,
    storage: Storage,
    tenant: String,
}

impl<Kind: DataKind> Imports<Kind> {
    async fn create(
        self,
        checks: &Arc<Checks>,
        delivery: Delivery<Kind>,
        source_id: &str,
        content: String,
    ) -> Result<(StatusCode, ImportView<Kind>), DeliveryError> {
        let Storage { client, tables } = &self.storage;
        let identity = delivery.identity(&self.tenant, source_id);
        let id = |attempt| ImportId {
            identity: identity.clone(),
            attempt,
        };
        let mut newest = self.attempts(&identity).await?.pop();
        let mut registered: Option<Registered<Kind>> = None;
        let mut under_key: Option<Vec<Kind::Publication>> = None;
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
                under_key.as_deref(),
            )? {
                CreateImport::Conflict => {
                    // What stands under the ID, and its scope with it.
                    let registered = newest.map(|held| held.import.registered);
                    let registered = registered.unwrap_or_default();
                    let under_key = self.under_key(source_id, &delivery, &registered).await?;
                    let scope = of_scope(&under_key, source_id, &delivery);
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
                    registered = Some(Registered::read(&found)?);
                }
                CreateImport::ReadScope => {
                    let kept = registered.as_ref().map(|source| source.kept(&delivery));
                    let kept = kept.unwrap_or_default();
                    under_key = Some(self.under_key(source_id, &delivery, &kept).await?);
                }
                CreateImport::Claim {
                    attempt,
                    quarantine,
                    registered,
                } => {
                    let why = quarantine.as_ref().map(|kept_out| kept_out.why);
                    let quarantine_reason = why.map_or("", Quarantine::reason);
                    let row = ImportRow {
                        tenant_id: self.tenant.clone(),
                        identity: identity.clone(),
                        attempt,
                        source_id: source_id.to_owned(),
                        content_hash: delivery.content_hash.clone(),
                        content: content.clone(),
                        quarantine_reason: quarantine_reason.to_owned(),
                        validate_only: delivery.validates.is_some(),
                        registered,
                        created_at,
                        claim_id: claim::new_claim_id()?,
                    };
                    match claim::claim(client, tables, row).await? {
                        Standing::Ours(row) => {
                            if let Some(kept_out) = &quarantine {
                                Kind::log(Event::KeptOut {
                                    import: &id(attempt),
                                    source_id,
                                    kept_out,
                                });
                            }
                            let mut created = Attempt::created(row);
                            if let Some(under_key) = &under_key {
                                created.place_among(&delivery, under_key);
                            }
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
    async fn named(&self, text: &str) -> Result<(ImportId, Attempt<Kind>), DeliveryError> {
        let none = || DeliveryError::NoImport(text.to_owned());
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

    async fn attempts(&self, identity: &str) -> Result<Vec<Attempt<Kind>>, DeliveryError> {
        let Storage { client, tables } = &self.storage;
        Ok(import_attempts(client, tables, &self.tenant, identity).await?)
    }

    async fn expire(
        &self,
        identity: &str,
        attempt: &mut Attempt<Kind>,
    ) -> Result<(), DeliveryError> {
        let Storage { client, tables } = &self.storage;
        expire_if_due(client, tables, &self.tenant, identity, attempt, now_ms()).await?;
        Ok(())
    }

    async fn take_step(
        &self,
        id: &ImportId,
        attempt: &mut Attempt<Kind>,
        (number, outcome): (u32, &str),
    ) -> Result<(), DeliveryError> {
        let Storage { client, tables } = &self.storage;
        let step = (number, outcome, Vec::new());
        let (tenant, identity) = (&self.tenant, &id.identity);
        take_step(client, tables, tenant, identity, attempt, step, now_ms()).await?;
        Ok(())
    }

    /// Every publication under the delivery's scope key, the newest first.
    /// `registered` is what is kept of its source.
    async fn under_key(
        &self,
        source_id: &str,
        delivery: &Delivery<Kind>,
        registered: &[String],
    ) -> Result<Vec<Kind::Publication>, DeliveryError> {
        let Storage { client, tables } = &self.storage;
        let scope_key = Kind::scope_key(source_id, delivery, registered);
        let sought = Default::default();
        let under_key =
            scope_publications::<Kind>(client, tables, &self.tenant, scope_key, &sought, &[]);
        Ok(under_key.await?)
    }

    /// Reads the publications of its scope, unless `attempt` has them or is
    /// shown without them.
    async fn read_scope_if_shown(
        &self,
        attempt: &mut Attempt<Kind>,
        delivery: &Delivery<Kind>,
    ) -> Result<(), DeliveryError> {
        if attempt.publications.is_none() && attempt.is_shown_with_scope(delivery) {
            let import = &attempt.import;
            let under_key = self.under_key(&import.source_id, delivery, &import.registered);
            let under_key = under_key.await?;
            attempt.place_among(delivery, &under_key);
        }
        Ok(())
    }

    /// The parts that `attempt` shows.
    async fn parts(
        &self,
        id: &ImportId,
        attempt: &Attempt<Kind>,
        delivery: &Delivery<Kind>,
    ) -> Result<Vec<HeldPart<Kind>>, DeliveryError> {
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
        mut attempt: Attempt<Kind>,
    ) -> Result<ImportView<Kind>, DeliveryError> {
        let delivery = attempt.delivery()?;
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
        attempt: Attempt<Kind>,
        delivery: Delivery<Kind>,
        parts: Vec<HeldPart<Kind>>,
    ) -> ImportView<Kind> {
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
