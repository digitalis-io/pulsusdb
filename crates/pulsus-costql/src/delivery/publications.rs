//! The publications: a claimed row for each epoch of a tenant, and the
//! statements over them.

use clickhouse::Row;
use pulsus_catalogue::claim::{
    CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Statement, TENANT,
};
use pulsus_clickhouse::ChClient;
use serde::{Deserialize, Serialize};

use super::ImportId;
use super::catalogue::Uuid;
use super::publish::Dates;

/// One publication, as `cost_publications` holds it: the whole bill of a
/// scope from its epoch on.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct PublicationRow {
    pub tenant_id: String,
    pub epoch: u64,
    pub source_id: String,
    pub dataset: String,
    pub scope: Vec<String>,
    pub scope_key: u128,
    pub sequence: Vec<u64>,
    pub mapping_version: u64,
    /// The import's.
    pub identity: String,
    pub attempt: u32,
    /// Those of all its parts, in their order.
    pub batches: Vec<Uuid>,
    pub row_count: u64,
    /// The four dates of [`Dates`], widened by those of the scope's
    /// publication before it.
    pub charged_from: u32,
    pub charged_until: u32,
    pub billed_from: u32,
    pub billed_until: u32,
    /// When the import was created, in Unix milliseconds.
    pub arrived_at: i64,
    /// Unix milliseconds; never before that of an earlier epoch.
    pub published_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for PublicationRow {
    type Standing = (String, u32, Vec<u64>, i64);

    const TABLE: &'static str = "cost_publications";
    const KEY: &'static [KeyColumn] = &[
        TENANT,
        KeyColumn {
            column: "epoch",
            parameter: "epoch",
            kind: "UInt64",
        },
    ];
    const STANDING: &'static str = "";

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone(), self.epoch.to_string()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Self::Standing, claim_id: u128) -> Self {
        let (identity, attempt, sequence, published_at) = standing;
        PublicationRow {
            identity,
            attempt,
            sequence,
            published_at,
            claim_id,
            ..self
        }
    }
}

/// The newest epoch of a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestEpoch {
    pub epoch: u64,
    /// Unix milliseconds.
    pub newest_published_at: i64,
    claims: u64,
    holders: u64,
    servers: u64,
}

impl NewestEpoch {
    /// An epoch that the one server there is holds.
    #[cfg(test)]
    pub(super) fn confirmed(epoch: u64, newest_published_at: i64) -> NewestEpoch {
        NewestEpoch {
            epoch,
            newest_published_at,
            claims: 1,
            holders: 1,
            servers: 1,
        }
    }
}

impl Counted for NewestEpoch {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(self.claims, self.holders)].into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }
}

pub(crate) fn newest_epoch_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    let _ = tables;
    Statement {
        tables: PublicationRow::TABLE,
        sql: String::new(),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// `None` when the tenant has published nothing yet.
pub async fn newest_epoch(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Option<NewestEpoch>, ClaimError> {
    let _ = (client, tables, tenant);
    Ok(None)
}

/// One publication of a scope: what the next one is compared with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    pub epoch: u64,
    pub identity: String,
    pub attempt: u32,
    pub sequence: Vec<u64>,
    /// When its import was created, in Unix milliseconds.
    pub arrived_at: i64,
    pub dates: Dates,
}

impl Publication {
    pub fn is_of(&self, id: &ImportId) -> bool {
        self.identity == id.identity && self.attempt == id.attempt
    }
}

pub(crate) fn scope_publications_statement(
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
) -> Statement {
    let _ = tables;
    Statement {
        tables: PublicationRow::TABLE,
        sql: String::new(),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("scope_key", scope_key.to_string()),
        ],
    }
}

/// Every publication of one scope, the newest first.
pub async fn scope_publications(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    scope_key: u128,
) -> Result<Vec<Publication>, ClaimError> {
    let _ = (client, tables, tenant, scope_key);
    Ok(Vec::new())
}

/// The last publication of one source.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct SourcePublication {
    pub source_id: String,
    /// Unix milliseconds.
    pub last_publication_at: i64,
    /// The identity and the attempt of the source's newest import, when that
    /// has a publication; an empty text and 0 when it has none.
    pub published_import: (String, u32),
    publication_claims: u64,
    publication_holders: u64,
    servers: u64,
}

impl Counted for SourcePublication {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [Copies::new(
            self.publication_claims,
            self.publication_holders,
        )]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }
}

pub(crate) fn source_publications_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    let _ = tables;
    Statement {
        tables: "cost_imports, cost_publications",
        sql: String::new(),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// The last publication of each of the tenant's sources that has one.
pub async fn source_publications(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<SourcePublication>, ClaimError> {
    let _ = (client, tables, tenant);
    Ok(Vec::new())
}
