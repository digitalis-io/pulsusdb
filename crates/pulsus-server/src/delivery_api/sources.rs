//! The three handlers: each checks what was sent, claims or reads, and
//! answers.

use std::collections::HashMap;

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use pulsus_catalogue::claim::{self, CatalogueTables, Standing};
use pulsus_delivery::answer::stored_manifest;
use pulsus_delivery::catalogue::{NewestImport, newest_imports};
use pulsus_delivery::errors::{DeliveryError, not_readable};
use pulsus_delivery::fields::{MAX_WHOLE_NUMBER, Refusal, SentFields, WHOLE_NUMBER_RULE};
use pulsus_delivery::kind::{DataKind, SourceManifest, SourceRegistration};
use pulsus_delivery::publications::{SourcePublication, source_publications};
use pulsus_delivery::register::{self, Registered};
use pulsus_delivery::secrets::claim_secret;
use pulsus_delivery::sources::{self, ListedSource, ManifestRow, SOURCE_ID_RULE, SourceRow};

use crate::app::AppState;

use super::request::{Caller, JsonRequest, Refused, Storage, now_ms, storage};

/// `POST /api/v1/{language}/sources`.
pub(crate) async fn register<Kind: DataKind>(
    State(state): State<AppState>,
    request: JsonRequest,
) -> Result<Response, Refused<Kind>> {
    let registration = Kind::registration(&request.body)?;
    let sent = SourceRow {
        tenant_id: request.caller.tenant.as_str().to_owned(),
        source_id: registration.source_id().to_owned(),
        sha256: registration.sha256().to_owned(),
        content: request.content(),
        registered_at: now_ms(),
        claim_id: claim::new_claim_id()?,
    };
    let Storage { client, tables } = storage::<Kind>(&state).await?;
    // A tenant with a source has the secret that masks its data.
    claim_secret(&client, &tables, &sent.tenant_id).await?;
    let standing = claim::claim(&client, &tables, sent.clone()).await?;
    let registered = register::register_source(&sent, &standing)?;
    let (Standing::Ours(row) | Standing::Theirs(row)) = standing;
    let body = RegisteredSource::read::<Kind>(&row.content, row.registered_at)?;
    Ok((status(registered), Json(body)).into_response())
}

/// `GET /api/v1/{language}/sources`.
pub(crate) async fn list<Kind: DataKind>(
    State(state): State<AppState>,
    caller: Caller,
) -> Result<Response, Refused<Kind>> {
    let Storage { client, tables } = storage::<Kind>(&state).await?;
    let tenant = caller.tenant.as_str();
    let listed = sources::list_sources(&client, &tables, tenant).await?;
    // The publications before the imports: one that is created in between is
    // then another than the one that they name.
    let published: HashMap<String, SourcePublication> =
        source_publications(&client, &tables, tenant)
            .await?
            .into_iter()
            .map(|published| (published.source_id.clone(), published))
            .collect();
    let newest: HashMap<String, NewestImport> = newest_imports(&client, &tables, tenant)
        .await?
        .into_iter()
        .map(|import| (import.source_id.clone(), import))
        .collect();
    let sources = listed
        .into_iter()
        .map(|source| {
            let health = Health::read::<Kind>(
                newest.get(&source.source_id),
                published.get(&source.source_id),
            );
            Source::read::<Kind>(source, health)
        })
        .collect::<Result<Vec<Source>, DeliveryError>>()?;
    Ok(Json(Sources { sources }).into_response())
}

/// `PUT /api/v1/{language}/sources/{source_id}/manifests/{mapping_version}`.
pub(crate) async fn register_manifest<Kind: DataKind>(
    State(state): State<AppState>,
    request: JsonRequest,
) -> Result<Response, Refused<Kind>> {
    let source_id = request.caller.path("source_id").to_owned();
    if !pulsus_model::is_identifier(source_id.as_bytes()) {
        return Err(Refusal::new("source_id", SOURCE_ID_RULE).into());
    }
    let mapping_version = path_version(request.caller.path("mapping_version"))?;
    let manifest = Kind::manifest(&request.body)?;
    if manifest.mapping_version() != mapping_version {
        let must = format!("must be the path's, {mapping_version}");
        return Err(Refusal::new("mapping_version", must).into());
    }
    let sent = ManifestRow {
        tenant_id: request.caller.tenant.as_str().to_owned(),
        source_id,
        mapping_version,
        sha256: manifest.sha256().to_owned(),
        content: request.content(),
        registered_at: now_ms(),
        claim_id: claim::new_claim_id()?,
    };
    let Storage { client, tables } = storage::<Kind>(&state).await?;
    let registered = claim_manifest::<Kind>(&client, &tables, sent, &manifest).await?;
    Ok((
        status(registered),
        Json(RegisteredManifest { mapping_version }),
    )
        .into_response())
}

async fn claim_manifest<Kind: DataKind>(
    client: &pulsus_clickhouse::ChClient,
    tables: &CatalogueTables,
    sent: ManifestRow,
    manifest: &Kind::Manifest,
) -> Result<Registered, DeliveryError> {
    let newest = sources::newest_manifest(
        client,
        tables,
        &sent.tenant_id,
        &sent.source_id,
        sent.mapping_version,
    )
    .await?;
    register::may_register_manifest(&sent, &newest)?;
    register::keeps_meaning::<Kind>(manifest, &newest)?;
    let standing = claim::claim(client, tables, sent.clone()).await?;
    register::register_manifest(&sent, &standing)
}

/// The version a path names, written as the number is.
fn path_version(text: &str) -> Result<u64, Refusal> {
    text.parse::<u64>()
        .ok()
        .filter(|version| *version <= MAX_WHOLE_NUMBER && version.to_string() == text)
        .ok_or_else(|| Refusal::new("mapping_version", WHOLE_NUMBER_RULE))
}

fn status(registered: Registered) -> StatusCode {
    match registered {
        Registered::New => StatusCode::CREATED,
        Registered::Again => StatusCode::OK,
    }
}

// --- The answers' bodies ---

/// What a source's registration is answered.
#[derive(Serialize)]
struct RegisteredSource {
    #[serde(flatten)]
    registration: SentFields,
    registered_at: String,
}

impl RegisteredSource {
    /// From a stored row.
    fn read<Kind: DataKind>(content: &str, registered_at: i64) -> Result<Self, DeliveryError> {
        let registration = Kind::registration(content.as_bytes()).map_err(not_readable)?;
        Ok(RegisteredSource {
            registration: registration.fields().clone(),
            registered_at: rfc3339(registered_at),
        })
    }
}

#[derive(Serialize)]
struct RegisteredManifest {
    mapping_version: u64,
}

#[derive(Serialize)]
struct Sources {
    sources: Vec<Source>,
}

#[derive(Serialize)]
struct Source {
    #[serde(flatten)]
    registered: RegisteredSource,
    mapping_versions: Vec<u64>,
    /// The newest.
    manifest: Option<SentFields>,
    health: Health,
}

impl Source {
    fn read<Kind: DataKind>(listed: ListedSource, health: Health) -> Result<Self, DeliveryError> {
        let (content, registered_at) = listed.standing;
        let manifest = match listed.newest_manifest.as_str() {
            "" => None,
            content => Some(stored_manifest::<Kind>(content)?.fields().clone()),
        };
        Ok(Source {
            registered: RegisteredSource::read::<Kind>(&content, registered_at)?,
            mapping_versions: listed.mapping_versions,
            manifest,
            health,
        })
    }
}

/// How a source's deliveries fare.
#[derive(Serialize)]
struct Health {
    import_state: &'static str,
    import_id: Option<String>,
    last_publication_at: Option<String>,
}

impl Health {
    /// From its newest import and its last publication, where it has them.
    fn read<Kind: DataKind>(
        newest: Option<&NewestImport>,
        published: Option<&SourcePublication>,
    ) -> Self {
        Health {
            import_state: newest.map_or("none", |import| import.state::<Kind>(published).name()),
            import_id: newest.map(|import| import.import_id().to_string()),
            last_publication_at: published.map(|published| rfc3339(published.last_publication_at)),
        }
    }
}

/// A time in Unix milliseconds, as an answer writes it.
fn rfc3339(milliseconds: i64) -> String {
    chrono::DateTime::from_timestamp_millis(milliseconds)
        .unwrap_or_default()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
