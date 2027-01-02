//! The secret with which a tenant's personal data is masked, as
//! `masking_secrets` holds it: claimed once, and then it never changes.

use clickhouse::Row;
use pulsus_catalogue::claim::{self, CatalogueRow, CatalogueTables, ClaimError, KeyColumn, TENANT};
use pulsus_clickhouse::ChClient;
use serde::{Deserialize, Serialize};

/// It is no `Debug`, so that no log can have the secret.
#[derive(Clone, Row, Serialize, Deserialize)]
pub struct SecretRow {
    pub tenant_id: String,
    pub secret: String,
    pub claim_id: u128,
}

impl CatalogueRow for SecretRow {
    type Standing = (String,);

    const TABLE: &'static str = "masking_secrets";
    const KEY: &'static [KeyColumn] = &[TENANT];
    const STANDING: &'static str = "secret,";

    fn key_values(&self) -> Vec<String> {
        vec![self.tenant_id.clone()]
    }

    fn claim_id(&self) -> u128 {
        self.claim_id
    }

    fn with_standing(self, (secret,): (String,), claim_id: u128) -> Self {
        SecretRow {
            secret,
            claim_id,
            ..self
        }
    }

    /// One for all languages: a person has the same token in each.
    fn table(_: &CatalogueTables) -> String {
        Self::TABLE.to_owned()
    }

    /// A tenant can have no name, and an empty token keeps nothing apart.
    fn token(&self) -> String {
        format!("masking_secret/{}", self.tenant_id)
    }
}

/// A secret for a tenant that has none: 32 random bytes, as hex digits.
pub fn new_secret() -> Result<String, ClaimError> {
    let half = claim::new_claim_id;
    Ok(format!("{:032x}{:032x}", half()?, half()?))
}

/// Gives `tenant` a secret unless it has one.
pub async fn claim_secret(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
) -> Result<(), ClaimError> {
    let row = SecretRow {
        tenant_id: tenant.to_owned(),
        secret: new_secret()?,
        claim_id: claim::new_claim_id()?,
    };
    claim::claim(client, tables, row).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pulsus_catalogue::claim::standing_statement;

    use super::*;

    /// T7: one table for every language, and a token that keeps the tenant
    /// without a name apart too.
    #[test]
    fn the_claim_of_a_secret() {
        const READ: &str = "\
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((secret,)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {table}
WHERE tenant_id = {tenant:String}";
        for (cluster, table, servers) in [
            (None, "pulsus.masking_secrets", "toUInt64(1)"),
            (
                Some("prod".to_owned()),
                "clusterAllReplicas('prod', pulsus.masking_secrets)",
                "assumeNotNull((SELECT count() FROM clusterAllReplicas('prod', system.one)))",
            ),
        ] {
            for language in ["cost", "carbon"] {
                let tables = CatalogueTables {
                    database: "pulsus".to_owned(),
                    language,
                    cluster: cluster.clone(),
                    insert_quorum: 0,
                    log_comment: None,
                };
                let statement = standing_statement::<SecretRow>(&tables, &["t1".to_owned()]);
                let expected = READ.replace("{servers}", servers).replace("{table}", table);
                assert_eq!(statement.sql, expected);
                assert_eq!(statement.parameters, [("tenant", "t1".to_owned())]);
            }
        }

        let token = |tenant: &str| {
            let row = SecretRow {
                tenant_id: tenant.to_owned(),
                secret: "s".to_owned(),
                claim_id: 1,
            };
            row.token()
        };
        assert_eq!(token("t1"), "masking_secret/t1");
        assert_eq!(token(""), "masking_secret/");
    }

    #[test]
    fn a_secret() {
        let two = [new_secret(), new_secret()].map(|secret| secret.expect("random bits"));
        for secret in &two {
            let is_digit = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');
            assert!(
                secret.len() == 64 && secret.bytes().all(is_digit),
                "{secret}"
            );
        }
        assert_ne!(two[0], two[1]);
    }
}
