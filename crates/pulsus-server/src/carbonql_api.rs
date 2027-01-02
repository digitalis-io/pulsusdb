//! The carbon API (issue #1146, docs/api.md): a source of emissions and its
//! manifests are registered and listed, and a month of an account arrives in
//! parts, is committed, checked and published. Mounted as the cost API is
//! ([`crate::costql_api`]), with the same handlers. Of emissions alone, a
//! source also says what became of a read that made no delivery, and asks what
//! is held of it (issue #1148).

use std::sync::Arc;
use std::time::Instant;

use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Extension, Json, Router};
use pulsus_carbonql::kind::CarbonQl;
use pulsus_carbonql::log;
use pulsus_carbonql::publication::{MonthHeld, months_held_statement};
use pulsus_carbonql::reading::{MayRecord, ReadRecord, Recorded, Source, may_record, months_asked};
use pulsus_carbonql::terms::Month;
use pulsus_catalogue::claim::{self, CatalogueTables, ClaimError, read_once};
use pulsus_clickhouse::ChClient;
use pulsus_delivery::errors::DeliveryError;
use pulsus_delivery::publications::{NewestEpoch, scope_publications};
use pulsus_delivery::publish::Epoch;
use pulsus_delivery::sources::newest_manifest;
use pulsus_write::ingest::delivery::{Checks, Decision, Try};
use serde::Serialize;

use crate::app::AppState;
use crate::delivery_api::request::{
    Caller, JsonRequest, Refused, Storage, http_status, now_ms, storage,
};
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
        .route("/api/v1/carbon/sources/{source_id}/reads", post(record))
        .route("/api/v1/carbon/sources/{source_id}/held", get(held))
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

// --- A read that made no delivery ---

/// `POST /api/v1/carbon/sources/{source_id}/reads`.
async fn record(
    State(state): State<AppState>,
    Extension(checks): Extension<Arc<Checks>>,
    request: JsonRequest,
) -> Result<Response, Refused<CarbonQl>> {
    let record = ReadRecord::parse(&request.body)?;
    let arrived_at = now_ms();
    record.against(arrived_at)?;
    let Storage { client, tables } = storage::<CarbonQl>(&state).await?;
    let recording = Recording {
        client: &client,
        tables: &tables,
        tenant: request.caller.tenant.as_str(),
        record: &record,
        arrived_at,
    };
    let source_id = request.caller.path("source_id");
    let (decided, answer) = recording.run(&checks, source_id).await?;
    Ok((http_status(decided.status()), Json(answer)).into_response())
}

/// One record on its way to its row.
struct Recording<'a> {
    client: &'a ChClient,
    tables: &'a CatalogueTables,
    tenant: &'a str,
    record: &'a ReadRecord,
    arrived_at: i64,
}

impl Recording<'_> {
    async fn run(
        &self,
        checks: &Checks,
        source_id: &str,
    ) -> Result<(MayRecord, Recorded), DeliveryError> {
        let Recording {
            client,
            tables,
            tenant,
            record,
            ..
        } = *self;
        let version = record.mapping_version();
        let found = newest_manifest(client, tables, tenant, source_id, version).await?;
        let source = &Source::of(source_id, &found, record)?;
        let scope_key = record.scope_key(source);
        let mut this_try = Try::default();
        let decide = |newest: NewestEpoch| self.decide(source, scope_key, newest);
        let claimed = checks.claim_epoch::<CarbonQl, _, _>(
            client,
            tables,
            tenant,
            scope_key,
            &mut this_try,
            decide,
        );
        let answer = claimed.await?.ok_or_else(|| {
            let text = "other emissions of the tenant are being published";
            DeliveryError::NotNow(text.to_owned())
        })?;
        if answer.0 == MayRecord::New {
            log::recorded(tenant, source_id, record, this_try.epoch);
        }
        Ok(answer)
    }

    /// What the account has now makes of the record.
    async fn decide(
        &self,
        source: &Source,
        scope_key: u128,
        newest: NewestEpoch,
    ) -> Result<Decision<Row, (MayRecord, Recorded)>, ClaimError> {
        let (tenant, record) = (self.tenant, self.record);
        let sought = record.sought();
        let of_account = scope_publications::<CarbonQl>(
            self.client,
            self.tables,
            tenant,
            scope_key,
            &sought,
            &newest.scope_epochs,
        );
        let of_account = of_account.await?;
        let decided = may_record(source, &of_account, record);
        let claims = match decided {
            MayRecord::New => {
                let epoch = Epoch {
                    number: newest.next(),
                    published_at: now_ms().max(newest.newest_published_at),
                    claim_id: claim::new_claim_id()?,
                };
                Some(record.row(tenant, source, self.arrived_at, epoch))
            }
            MayRecord::Again | MayRecord::Refused(_) => None,
        };
        let recorded = Recorded::of(decided, source, &of_account, record);
        Ok(Decision {
            claims,
            answer: (decided, recorded),
        })
    }
}

type Row = pulsus_carbonql::publication::PublicationRow;

// --- What is held ---

/// `GET /api/v1/carbon/sources/{source_id}/held?from=2026-10&to=2026-11`.
async fn held(
    State(state): State<AppState>,
    caller: Caller,
    Query(asked): Query<Vec<(String, String)>>,
) -> Result<Response, Refused<CarbonQl>> {
    let months = months_asked(&asked)?;
    let Storage { client, tables } = storage::<CarbonQl>(&state).await?;
    let (tenant, source_id) = (caller.tenant.as_str(), caller.path("source_id"));
    let found = newest_manifest(&client, &tables, tenant, source_id, 0).await?;
    if found.registration().is_none() {
        return Err(DeliveryError::NoSource(source_id.to_owned()).into());
    }
    let statement = months_held_statement(&tables, tenant, source_id, months);
    let deadline = Instant::now() + state.config.query_timeout.0;
    let held = read_once::<MonthHeld>(&client, &tables, &statement, deadline).await?;
    let held = held.ok_or_else(|| {
        DeliveryError::NotNow("what is held could not be read in time".to_owned())
    })?;
    let held = held.into_iter().map(Held::of).collect();
    Ok(Json(HeldMonths { held }).into_response())
}

#[derive(Serialize)]
struct HeldMonths {
    held: Vec<Held>,
}

/// An account's month, as its sender asks for it.
#[derive(Serialize)]
struct Held {
    scope: [String; 2],
    sequence: Option<Vec<u64>>,
    content_hash: Option<String>,
    last_read: LastRead,
}

#[derive(Serialize)]
struct LastRead {
    outcome: String,
    read_at: String,
    reason: Option<String>,
}

impl Held {
    fn of(month: MonthHeld) -> Held {
        let (outcome, read_at, reason) = month.last_read;
        let is_held = !month.held_sequence.is_empty();
        Held {
            scope: [month.billing_account_id, Month::name_of(month.usage_month)],
            sequence: is_held.then_some(month.held_sequence),
            content_hash: is_held.then_some(month.held_hash),
            last_read: LastRead {
                outcome,
                read_at: sources::rfc3339(read_at),
                reason: Some(reason).filter(|reason| !reason.is_empty()),
            },
        }
    }
}
