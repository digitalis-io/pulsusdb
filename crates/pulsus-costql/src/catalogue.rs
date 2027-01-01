//! The cost tables whose every row is claimed, and the statements over them.
//! How a row is claimed and read is `pulsus_catalogue::claim`'s.

use clickhouse::Row;
use pulsus_catalogue::claim::{
    CatalogueRow, CatalogueTables, ClaimError, KeyColumn, StandingContent, read, read_one,
};
use pulsus_clickhouse::ChClient;
use serde::{Deserialize, Serialize};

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
    let parameters = [
        (TENANT.parameter, tenant.to_owned()),
        (SOURCE.parameter, source_id.to_owned()),
    ];
    read_one(client, tables, &newest_manifest_sql(tables), &parameters).await
}

fn newest_manifest_sql(tables: &CatalogueTables) -> String {
    format!(
        "SELECT toBool(assumeNotNull((SELECT count() FROM {sources}\n        \
         WHERE tenant_id = {{tenant:String}} AND source_id = {{source_id:String}})) > 0) AS source_exists,\n       \
         toBool(count() > 0) AS any_version, max(mapping_version) AS newest\n\
         FROM {manifests}\n\
         WHERE tenant_id = {{tenant:String}} AND source_id = {{source_id:String}}",
        sources = tables.on_all_servers(SourceRow::TABLE),
        manifests = tables.on_all_servers(ManifestRow::TABLE),
    )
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
    let parameters = [(TENANT.parameter, tenant.to_owned())];
    read(client, tables, &source_list_sql(tables), &parameters).await
}

fn source_list_sql(tables: &CatalogueTables) -> String {
    format!(
        "SELECT source_id, any((content, registered_at)) AS standing, \
         any(mapping_versions) AS mapping_versions, any(newest_manifest) AS newest_manifest\n\
         FROM {sources} AS sources\n\
         LEFT JOIN (SELECT source_id, arraySort(groupUniqArray(mapping_version)) AS mapping_versions, \
         argMax(content, mapping_version) AS newest_manifest\n           \
         FROM {manifests} WHERE tenant_id = {{tenant:String}} GROUP BY source_id) AS versions\n    \
         USING (source_id)\n\
         WHERE tenant_id = {{tenant:String}}\n\
         GROUP BY source_id\n\
         ORDER BY source_id",
        sources = tables.on_all_servers(SourceRow::TABLE),
        manifests = tables.on_all_servers(ManifestRow::TABLE),
    )
}

#[cfg(test)]
mod tests {
    use clickhouse::Row as _;
    use pulsus_catalogue::claim::standing_sql;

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
}
