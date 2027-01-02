//! The claimed rows of the sources and their manifests, and the statements
//! over them. How a row is claimed and read is `pulsus_catalogue::claim`'s.

use clickhouse::Row;
use pulsus_catalogue::claim::{
    CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Statement, TENANT,
    confirmed,
};
use pulsus_clickhouse::{ChClient, ChError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::fields::{Place, Refusal};

/// The key column of a source.
pub const SOURCE: KeyColumn = KeyColumn {
    column: "source_id",
    parameter: "source_id",
    kind: "String",
};

/// What `pulsus_model::is_identifier` asks of a source's ID.
pub const SOURCE_ID_RULE: &str = "must be 1 to 150 letters, digits, '_', '.' or '-'";

/// The check of a registration's `source_id`.
pub fn source_id(value: &Value, place: &Place<'_>) -> Result<(), Refusal> {
    match value.as_str() {
        Some(text) if pulsus_model::is_identifier(text.as_bytes()) => Ok(()),
        _ => place.refuse(SOURCE_ID_RULE),
    }
}

const MAPPING_VERSION: KeyColumn = KeyColumn {
    column: "mapping_version",
    parameter: "mapping_version",
    kind: "UInt64",
};

/// What stands of a registration: its `sha256`, `content` and `registered_at`.
type Registered = (String, String, i64);

/// A source's registration, as `sources` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct SourceRow {
    pub tenant_id: String,
    pub source_id: String,
    /// Of the content's canonical form.
    pub sha256: String,
    /// The body as it was sent.
    pub content: String,
    /// Unix milliseconds.
    pub registered_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for SourceRow {
    type Standing = Registered;

    const TABLE: &'static str = "sources";
    const STANDING: &'static str = "sha256, content, registered_at";
    const KEY: &'static [KeyColumn] = &[TENANT, SOURCE];

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone(), self.source_id.clone()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Registered, claim_id: u128) -> Self {
        let (sha256, content, registered_at) = standing;
        SourceRow {
            sha256,
            content,
            registered_at,
            claim_id,
            ..self
        }
    }
}

/// One version of a source's manifest, as `manifests` holds it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ManifestRow {
    pub tenant_id: String,
    pub source_id: String,
    pub mapping_version: u64,
    /// Of the content's canonical form.
    pub sha256: String,
    /// The body as it was sent.
    pub content: String,
    /// Unix milliseconds.
    pub registered_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for ManifestRow {
    type Standing = Registered;

    const TABLE: &'static str = "manifests";
    const STANDING: &'static str = "sha256, content, registered_at";
    const KEY: &'static [KeyColumn] = &[TENANT, SOURCE, MAPPING_VERSION];

    fn key_values(&self) -> Vec<String> {
        vec![
            self.tenant_id.clone(),
            self.source_id.clone(),
            self.mapping_version.to_string(),
        ]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: Registered, claim_id: u128) -> Self {
        let (sha256, content, registered_at) = standing;
        ManifestRow {
            sha256,
            content,
            registered_at,
            claim_id,
            ..self
        }
    }
}

/// A source, the newest of its manifests, and the one that was asked for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestManifest {
    /// The source's `content`; empty when there is no such source.
    pub registration: String,
    pub source_claims: u64,
    pub source_holders: u64,
    /// How many versions are registered.
    pub versions: u64,
    /// 0 when there is none.
    pub newest: u64,
    /// The `content` of that version; empty when there is none.
    pub newest_content: String,
    /// 1 when the version asked for is.
    pub registered: u8,
    /// Its `content`; empty when it is not registered.
    pub manifest: String,
    pub manifest_claims: u64,
    pub manifest_holders: u64,
    pub servers: u64,
}

impl NewestManifest {
    /// The `content` of the source's registration.
    pub fn registration(&self) -> Option<&str> {
        (self.source_claims > 0).then_some(self.registration.as_str())
    }

    /// The `content` of the version asked for.
    pub fn named_manifest(&self) -> Option<&str> {
        (self.registered > 0).then_some(self.manifest.as_str())
    }

    pub fn newest_version(&self) -> Option<u64> {
        (self.versions > 0).then_some(self.newest)
    }
}

impl Counted for NewestManifest {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.source_claims, self.source_holders),
            Copies::new(self.manifest_claims, self.manifest_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        self.source_claims >= earlier.source_claims
            && self.versions >= earlier.versions
            && self.newest >= earlier.newest
            && self.registered >= earlier.registered
    }
}

const MANIFEST_NEWEST: &str = "\
SELECT registration, source_claims, source_holders, versions, newest, newest_content, registered, manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT any(content) AS registration, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:{language}_sources} WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}) AS source
CROSS JOIN (SELECT count() AS versions, max(mapping_version) AS newest, argMax(content, mapping_version) AS newest_content,
                   countIf(mapping_version = {mapping_version:UInt64}) > 0 AS registered,
                   anyIf(content, mapping_version = {mapping_version:UInt64}) AS manifest, max(claims) AS manifest_claims, min(holders) AS manifest_holders
            FROM (SELECT mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                  FROM {all_servers:{language}_manifests}
                  WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} GROUP BY mapping_version)) AS manifests";

pub fn newest_manifest_statement(
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    mapping_version: u64,
) -> Statement {
    Statement {
        tables: tables.render("{language}_sources, {language}_manifests"),
        sql: tables.render(MANIFEST_NEWEST),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (SOURCE.parameter, source_id.to_owned()),
            (MAPPING_VERSION.parameter, mapping_version.to_string()),
        ],
    }
}

pub async fn newest_manifest(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    mapping_version: u64,
) -> Result<NewestManifest, ClaimError> {
    let statement = newest_manifest_statement(tables, tenant, source_id, mapping_version);
    let answers = confirmed(client, tables, &statement).await?;
    answers.into_iter().next().ok_or_else(|| {
        ClaimError::Server(ChError::Decode("the statement answered no row".to_owned()))
    })
}

/// One source of a tenant, with its manifests.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ListedSource {
    pub source_id: String,
    /// The registration's `content` and `registered_at`.
    pub standing: (String, i64),
    source_claims: u64,
    source_holders: u64,
    pub mapping_versions: Vec<u64>,
    /// The newest manifest's `content`; empty when there is none.
    pub newest_manifest: String,
    manifest_claims: u64,
    manifest_holders: u64,
    servers: u64,
}

impl Counted for ListedSource {
    fn rows(&self) -> impl Iterator<Item = Copies> {
        [
            Copies::new(self.source_claims, self.source_holders),
            Copies::new(self.manifest_claims, self.manifest_holders),
        ]
        .into_iter()
    }

    fn servers(&self) -> u64 {
        self.servers
    }

    fn covers(&self, earlier: &Self) -> bool {
        let mut versions = earlier.mapping_versions.iter();
        self.source_id == earlier.source_id
            && versions.all(|version| self.mapping_versions.contains(version))
    }
}

const SOURCE_LIST: &str = "\
SELECT source_id, standing, source_claims, source_holders, mapping_versions, newest_manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT source_id, any((content, registered_at)) AS standing, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:{language}_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, arraySort(groupArray(mapping_version)) AS mapping_versions, argMax(content, mapping_version) AS newest_manifest,
                  max(claims) AS manifest_claims, min(holders) AS manifest_holders
           FROM (SELECT source_id, mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:{language}_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id, mapping_version)
           GROUP BY source_id) AS versions
    USING (source_id)
ORDER BY source_id";

pub fn source_list_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    Statement {
        tables: tables.render("{language}_sources, {language}_manifests"),
        sql: tables.render(SOURCE_LIST),
        parameters: vec![(TENANT.parameter, tenant.to_owned())],
    }
}

/// The tenant's sources, by `source_id`.
pub async fn list_sources(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<ListedSource>, ClaimError> {
    confirmed(client, tables, &source_list_statement(tables, tenant)).await
}

#[cfg(test)]
mod tests {
    use pulsus_catalogue::claim::Readings;

    use super::*;

    /// A source and its manifests, as the one of three servers that had all
    /// of them answered before it went away.
    #[test]
    fn a_manifest_that_was_seen_is_not_forgotten() {
        let newest = |versions: &[u64], holders, servers| NewestManifest {
            registration: String::new(),
            source_claims: 1,
            source_holders: servers,
            versions: versions.len() as u64,
            newest: versions.iter().copied().max().unwrap_or(0),
            newest_content: String::new(),
            registered: u8::from(versions.contains(&2)),
            manifest: String::new(),
            manifest_claims: 1,
            manifest_holders: holders,
            servers,
        };
        let listed = |versions: &[u64], holders, servers| ListedSource {
            source_id: "gcp-main".to_owned(),
            standing: (String::new(), 0),
            source_claims: 1,
            source_holders: servers,
            mapping_versions: versions.to_vec(),
            newest_manifest: String::new(),
            manifest_claims: 1,
            manifest_holders: holders,
            servers,
        };
        for (later, is_told) in [(&[1][..], false), (&[1, 2], true), (&[1, 2, 3], true)] {
            let mut readings = Readings::new(2);
            assert_eq!(readings.take(vec![newest(&[1, 2], 1, 3)], |_| true), None);
            let told = readings.take(vec![newest(later, 2, 2)], |_| true);
            assert_eq!(told.is_some(), is_told, "newest of {later:?}");

            let mut readings = Readings::new(2);
            assert_eq!(readings.take(vec![listed(&[1, 2], 1, 3)], |_| true), None);
            let told = readings.take(vec![listed(later, 2, 2)], |_| true);
            assert_eq!(told.is_some(), is_told, "list of {later:?}");
        }
    }
}
