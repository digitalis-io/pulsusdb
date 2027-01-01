//! The cost catalogue: small tables whose every row is written once and
//! stands for good, and the statements over them.
//!
//! # A claim
//!
//! Several servers may register one key at the same moment, and an insert's
//! answer may be lost. [`claim`] makes one of them win and tells each which
//! row stands:
//!
//! 1. Read the key's row from every server. Found: go to 3.
//! 2. Insert ours, with the key as its deduplication token: ClickHouse
//!    stores only the first insert under a token, over all servers. Whatever
//!    the insert is answered, go to 3.
//! 3. Read until every server that answers holds one and the same row, and
//!    at least the configured write quorum of them do. Our `claim_id`: we
//!    won. Another: that row stands.

#![allow(dead_code, unused_variables)]

use clickhouse::Row;
use pulsus_clickhouse::{ChClient, ChError, ChRow};
use serde::{Deserialize, Serialize};

/// Where the catalogue's tables are, and how a statement reaches all of
/// their copies.
#[derive(Debug, Clone)]
pub struct CatalogueTables {
    pub database: String,
    /// The cluster whose every server holds a copy; `None` on a single node.
    pub cluster: Option<String>,
    /// The write quorum the inserts are sent with; 0 for none.
    pub insert_quorum: u64,
    /// What each statement carries as its `log_comment`: the request's ID.
    pub log_comment: Option<String>,
}

/// One column of a claimed row's key: its name, and the query parameter and
/// type it is compared with.
pub struct KeyColumn {
    pub column: &'static str,
    pub parameter: &'static str,
    pub kind: &'static str,
}

const TENANT: KeyColumn = KeyColumn {
    column: "tenant_id",
    parameter: "tenant",
    kind: "String",
};

const SOURCE: KeyColumn = KeyColumn {
    column: "source_id",
    parameter: "source_id",
    kind: "String",
};

/// A kind of row that is claimed. Beside its key, each has `sha256`,
/// `content`, `registered_at` and `claim_id`.
pub trait CatalogueRow: ChRow {
    const TABLE: &'static str;
    /// Its key, the tenant first.
    const KEY: &'static [KeyColumn];

    /// The key's values, in the order of [`Self::KEY`].
    fn key_values(&self) -> Vec<String>;

    fn claim_id(&self) -> u128;

    /// The row that stands under this row's key.
    fn with_standing(self, standing: StandingContent, claim_id: u128) -> Self;

    /// What names the key in an insert's deduplication token. No value of a
    /// key can hold a `/`.
    fn token(&self) -> String {
        String::new()
    }

    /// The query parameters that name the key.
    fn key_parameters(&self) -> Vec<(&'static str, String)> {
        Vec::new()
    }
}

/// A standing row's `sha256`, `content` and `registered_at`.
pub type StandingContent = (String, String, i64);

/// A source's registration, as `cost_sources` holds it.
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
    const TABLE: &'static str = "cost_sources";
    const KEY: &'static [KeyColumn] = &[TENANT, SOURCE];

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone(), self.source_id.clone()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, standing: StandingContent, claim_id: u128) -> Self {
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

/// One version of a source's manifest, as `cost_manifests` holds it.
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
    const TABLE: &'static str = "cost_manifests";
    const KEY: &'static [KeyColumn] = &[
        TENANT,
        SOURCE,
        KeyColumn {
            column: "mapping_version",
            parameter: "mapping_version",
            kind: "UInt64",
        },
    ];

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

    fn with_standing(self, standing: StandingContent, claim_id: u128) -> Self {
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

/// The row that stands after a claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Standing<Row> {
    /// The one this claim sent.
    Ours(Row),
    /// One that was there, or came first.
    Theirs(Row),
}

/// Why a claim does not know what stands. The same claim may be made again.
#[derive(Debug, thiserror::Error)]
pub enum ClaimError {
    #[error("the registration is not yet on every server")]
    NotOnEveryServer,
    /// Never written by this code; were they found, neither is chosen.
    #[error("two registrations stand under one key")]
    TwoRows { table: &'static str, key: String },
    #[error("{0}")]
    Server(#[from] ChError),
}

/// An ID for a new claim: 128 random bits.
pub fn new_claim_id() -> Result<u128, ClaimError> {
    let half = || {
        getrandom::u64()
            .map(u128::from)
            .map_err(|failure| ClaimError::Server(ChError::Io(format!("random bits: {failure}"))))
    };
    Ok((half()? << 64) | half()?)
}

/// Claims `row`'s key: see the module's text.
pub async fn claim<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: Row,
) -> Result<Standing<Row>, ClaimError> {
    Err(ClaimError::NotOnEveryServer)
}

/// Steps 2 and 3 of a claim: what a request does that read "no row".
pub async fn store<Row: CatalogueRow>(
    client: &ChClient,
    tables: &CatalogueTables,
    row: Row,
) -> Result<Standing<Row>, ClaimError> {
    Err(ClaimError::NotOnEveryServer)
}

/// What all servers hold under one key.
#[derive(Debug, Row, Serialize, Deserialize)]
struct StandingRead {
    claims: u64,
    standing_claim: u128,
    standing: StandingContent,
    holders: u64,
    servers: u64,
}

impl StandingRead {
    /// One and the same row on every server that answers, and on as many as
    /// the write quorum asks for.
    fn is_settled(&self, insert_quorum: u64) -> bool {
        false
    }
}

/// The claim's read: who holds what under one key.
fn standing_sql<Row: CatalogueRow>(tables: &CatalogueTables) -> String {
    String::new()
}

/// Whether a source is registered, and the newest of its manifests.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct NewestManifest {
    pub source_exists: bool,
    pub any_version: bool,
    /// 0 when there is none.
    pub newest: u64,
}

pub async fn newest_manifest(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
) -> Result<NewestManifest, ClaimError> {
    Err(ClaimError::NotOnEveryServer)
}

fn newest_manifest_sql(tables: &CatalogueTables) -> String {
    String::new()
}

/// One source of a tenant, with its manifests.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct ListedSource {
    pub source_id: String,
    /// The registration's `content` and `registered_at`.
    pub standing: (String, i64),
    pub mapping_versions: Vec<u64>,
    /// The newest manifest's `content`; empty when there is none.
    pub newest_manifest: String,
}

/// The tenant's sources, by `source_id`.
pub async fn list_sources(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<Vec<ListedSource>, ClaimError> {
    Err(ClaimError::NotOnEveryServer)
}

fn source_list_sql(tables: &CatalogueTables) -> String {
    String::new()
}

#[cfg(test)]
mod tests {
    use clickhouse::Row as _;

    use super::*;

    fn source() -> SourceRow {
        SourceRow {
            tenant_id: "t1".to_owned(),
            source_id: "gcp-main".to_owned(),
            sha256: "s".to_owned(),
            content: "{}".to_owned(),
            registered_at: 1,
            claim_id: 2,
        }
    }

    fn manifest() -> ManifestRow {
        ManifestRow {
            tenant_id: "t1".to_owned(),
            source_id: "gcp-main".to_owned(),
            mapping_version: 1,
            sha256: "s".to_owned(),
            content: "{}".to_owned(),
            registered_at: 1,
            claim_id: 2,
        }
    }

    /// The column names `schema/schema.sql` declares for `table`, in order.
    fn declared_columns(table: &str) -> Vec<String> {
        let vars = [
            ("PULSUS_RETENTION_DAYS", "7"),
            ("PULSUS_COST_RETENTION_MONTHS", "24"),
            ("PULSUS_COST_REVISION_RETENTION_DAYS", "90"),
        ]
        .into();
        let ctx = pulsus_schema::ctx_from_vars(&vars, None).expect("the variables are valid");
        let head = format!("CREATE TABLE IF NOT EXISTS pulsus.{table}\n");
        let statement = pulsus_schema::rendered_statements(&ctx)
            .into_iter()
            .find(|statement| statement.starts_with(&head))
            .unwrap_or_default();
        statement
            .lines()
            .skip(2)
            .take_while(|line| *line != ")")
            .filter_map(|line| line.split_whitespace().next())
            .map(str::to_owned)
            .collect()
    }

    /// T6.
    #[test]
    fn the_statements() {
        let single = CatalogueTables {
            database: "pulsus".to_owned(),
            cluster: None,
            insert_quorum: 0,
            log_comment: None,
        };
        let cluster = CatalogueTables {
            cluster: Some("prod".to_owned()),
            ..single.clone()
        };
        let in_plan = |text: &str, forms: [&str; 3]| {
            let [sources, manifests, servers] = forms;
            text.replace("<cost_sources>", sources)
                .replace("<cost_manifests>", manifests)
                .replace("<servers>", servers)
        };
        for (tables, forms) in [
            (
                single,
                [
                    "pulsus.cost_sources",
                    "pulsus.cost_manifests",
                    "toUInt64(1)",
                ],
            ),
            (
                cluster,
                [
                    "clusterAllReplicas('prod', pulsus.cost_sources)",
                    "clusterAllReplicas('prod', pulsus.cost_manifests)",
                    "assumeNotNull((SELECT count() FROM clusterAllReplicas('prod', system.one)))",
                ],
            ),
        ] {
            let source_standing = "\
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((sha256, content, registered_at)) AS standing,
       uniqExact(hostName()) AS holders, <servers> AS servers
FROM <cost_sources>
WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}";
            let manifest_standing = "\
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((sha256, content, registered_at)) AS standing,
       uniqExact(hostName()) AS holders, <servers> AS servers
FROM <cost_manifests>
WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} AND mapping_version = {mapping_version:UInt64}";
            let manifest_newest = "\
SELECT toBool(assumeNotNull((SELECT count() FROM <cost_sources>
        WHERE tenant_id = {tenant:String} AND source_id = {source_id:String})) > 0) AS source_exists,
       toBool(count() > 0) AS any_version, max(mapping_version) AS newest
FROM <cost_manifests>
WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}";
            let source_list = "\
SELECT source_id, any((content, registered_at)) AS standing, any(mapping_versions) AS mapping_versions, any(newest_manifest) AS newest_manifest
FROM <cost_sources> AS sources
LEFT JOIN (SELECT source_id, arraySort(groupUniqArray(mapping_version)) AS mapping_versions, argMax(content, mapping_version) AS newest_manifest
           FROM <cost_manifests> WHERE tenant_id = {tenant:String} GROUP BY source_id) AS versions
    USING (source_id)
WHERE tenant_id = {tenant:String}
GROUP BY source_id
ORDER BY source_id";
            for (built, planned) in [
                (standing_sql::<SourceRow>(&tables), source_standing),
                (standing_sql::<ManifestRow>(&tables), manifest_standing),
                (newest_manifest_sql(&tables), manifest_newest),
                (source_list_sql(&tables), source_list),
            ] {
                assert_eq!(built, in_plan(planned, forms));
                assert!(!built.contains("t1") && !built.contains("gcp-main"));
            }
        }

        assert_eq!(source().token(), "t1/gcp-main");
        assert_eq!(manifest().token(), "t1/gcp-main/1");
        let parameters = |given: &[(&str, &str)]| -> Vec<(String, String)> {
            given
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect()
        };
        let sent = |row: Vec<(&'static str, String)>| -> Vec<(String, String)> {
            row.into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect()
        };
        assert_eq!(
            sent(source().key_parameters()),
            parameters(&[("tenant", "t1"), ("source_id", "gcp-main")])
        );
        assert_eq!(
            sent(manifest().key_parameters()),
            parameters(&[
                ("tenant", "t1"),
                ("source_id", "gcp-main"),
                ("mapping_version", "1")
            ])
        );

        assert_eq!(SourceRow::COLUMN_NAMES, declared_columns("cost_sources"));
        assert_eq!(
            ManifestRow::COLUMN_NAMES,
            declared_columns("cost_manifests")
        );
    }

    /// Step 3's condition, each part of it by itself.
    #[test]
    fn a_row_stands_when_every_server_and_the_quorum_hold_it() {
        let read = |claims, holders, servers| StandingRead {
            claims,
            standing_claim: 1,
            standing: (String::new(), String::new(), 0),
            holders,
            servers,
        };
        for (read, quorum, settled) in [
            (read(1, 3, 3), 0, true),
            (read(1, 3, 3), 3, true),
            (read(1, 2, 3), 0, false),
            (read(1, 2, 2), 3, false),
            (read(0, 0, 3), 0, false),
            (read(2, 3, 3), 0, false),
        ] {
            assert_eq!(
                read.is_settled(quorum),
                settled,
                "{read:?}, quorum {quorum}"
            );
        }
    }
}
