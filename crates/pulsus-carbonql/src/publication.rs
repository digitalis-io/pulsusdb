//! The publication of an account's month: what its row holds, and whether it
//! may follow another.

use clickhouse::Row;
use pulsus_catalogue::claim::{CatalogueRow, CatalogueTables, KeyColumn, Statement, TENANT};
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{HeldPart, Uuid, uuid_text};
use pulsus_delivery::create::Delivery;
use pulsus_delivery::import::Quarantine;
use pulsus_delivery::kind::{DataKind, EarlierPublication, LinesOfShard};
use pulsus_delivery::publications;
use pulsus_delivery::publish::{Candidate, Contender, Epoch, KeptOut, Ready, may_follow, of_scope};
use serde::{Deserialize, Serialize};

use crate::encode::ROWS_TABLE;
use crate::kind::CarbonQl;
use crate::terms::account;

/// The account is another source's.
pub const OTHER_SOURCE: &str = "other_source";

/// How many rows of a delivery the servers of one shard hold.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct RowsHeld {
    pub shard: String,
    /// On the server that has the fewest, and the most.
    pub fewest: u64,
    pub most: u64,
}

impl LinesOfShard for RowsHeld {
    /// A publication says nothing of where its rows lie.
    type Extent = ();

    fn fewest(&self) -> u64 {
        self.fewest
    }

    fn most(&self) -> u64 {
        self.most
    }

    fn extent(_: &[RowsHeld]) {}
}

const ROWS_HELD: &str = "\
SELECT shard, min(held) AS fewest, max(held) AS most
FROM (SELECT shard, host, sum(row_count) AS held
      FROM (SELECT {shard} AS shard, hostName() AS host, toUInt64(0) AS row_count FROM {every_server}
            UNION ALL
            SELECT {shard} AS shard, hostName() AS host, count() AS row_count
            FROM {all_servers:carbon_rows}
            WHERE tenant_id = {tenant:String} AND usage_month = {usage_month:Date} AND batch_id IN {batches:Array(UUID)}
            GROUP BY shard, host)
      GROUP BY shard, host)
GROUP BY shard
ORDER BY shard";

/// By shard, how many rows of these batches its servers have ([`RowsHeld`]).
pub(crate) fn rows_held_statement(
    tables: &CatalogueTables,
    tenant: &str,
    delivery: &Delivery<CarbonQl>,
    batches: &[Uuid],
) -> Statement {
    let batches = batches
        .iter()
        .map(|batch| format!("'{}'", uuid_text(*batch)));
    let batches = batches.collect::<Vec<_>>().join(",");
    Statement {
        tables: ROWS_TABLE.to_owned(),
        sql: tables.render(ROWS_HELD),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("usage_month", format!("{}-01", delivery.scope[1])),
            ("batches", format!("[{batches}]")),
        ],
    }
}

/// One publication, as `carbon_publications` holds it: all that an account's
/// month is from its epoch on.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct PublicationRow {
    pub tenant_id: String,
    pub epoch: u64,
    pub source_id: String,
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
    pub provider: String,
    pub billing_account_id: String,
    /// The month's first day, as days since 1970.
    pub usage_month: u16,
    /// Those of its manifest: without rows the month is 0 kg on each.
    pub bases: Vec<String>,
    /// Empty when the cloud names none.
    pub method_version: String,
    /// The times are in Unix milliseconds.
    pub cloud_time: i64,
    /// When the import was created.
    pub arrived_at: i64,
    /// Never before that of an earlier epoch.
    pub published_at: i64,
    pub claim_id: u128,
}

impl CatalogueRow for PublicationRow {
    type Standing = (String, u32, Vec<u64>, i64);

    const TABLE: &'static str = publications::TABLE;
    const KEY: &'static [KeyColumn] = publications::KEY;
    const STANDING: &'static str = "identity, attempt, sequence, published_at";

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

    fn token(&self) -> String {
        publications::token(&self.tenant_id, self.epoch)
    }
}

/// One publication of an account: what the next one is compared with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publication {
    pub epoch: u64,
    pub identity: String,
    pub attempt: u32,
    pub sequence: Vec<u64>,
    /// When its import was created, in Unix milliseconds.
    pub arrived_at: i64,
    pub source_id: String,
    /// The account and the month.
    pub scope: Vec<String>,
}

impl EarlierPublication for Publication {
    type Read = (String, u32, Vec<u64>, i64, String, Vec<String>);

    const COLUMNS: &'static str = "identity, attempt, sequence, arrived_at, source_id, scope";

    fn of(epoch: u64, read: Self::Read) -> Publication {
        let (identity, attempt, sequence, arrived_at, source_id, scope) = read;
        Publication {
            epoch,
            identity,
            attempt,
            sequence,
            arrived_at,
            source_id,
            scope,
        }
    }

    fn identity(&self) -> &str {
        &self.identity
    }

    fn attempt(&self) -> u32 {
        self.attempt
    }

    fn sequence(&self) -> &[u64] {
        &self.sequence
    }
}

impl Publication {
    fn candidate(&self) -> Candidate<'_> {
        Candidate {
            // The last of its sequence.
            mapping_version: self.sequence.last().copied().unwrap_or_default(),
            sequence: &self.sequence,
            created_at: self.arrived_at,
            identity: &self.identity,
            attempt: self.attempt,
        }
    }
}

/// Whether `import` may become its month's. `of_account` are all publications
/// of its account, the newest first: the source of the newest has the account.
pub(crate) fn may_publish(
    newest_version: Option<u64>,
    of_account: &[Publication],
    import: &Contender<'_, CarbonQl>,
) -> Result<(), KeptOut> {
    let candidate = import.candidate();
    may_follow(newest_version, None, &candidate)?;
    if let Some(newest) = of_account.first()
        && newest.source_id != import.source_id
    {
        return Err(KeptOut {
            why: Quarantine::Own(OTHER_SOURCE),
            by_source: Some(newest.source_id.clone()),
        });
    }
    let of_month = of_scope(of_account, import.source_id, import.delivery);
    let active = of_month.first().map(Publication::candidate);
    may_follow(newest_version, active.as_ref(), &candidate)?;
    Ok(())
}

pub(crate) fn row(
    month: &Ready<'_, CarbonQl>,
    source: &Registered<CarbonQl>,
    epoch: Epoch,
) -> PublicationRow {
    let delivery = month.delivery;
    let manifest = source.named.as_ref();
    PublicationRow {
        tenant_id: month.tenant.to_owned(),
        epoch: epoch.number,
        source_id: month.source_id.to_owned(),
        scope: delivery.scope.clone(),
        scope_key: CarbonQl::scope_key(month.source_id, delivery, month.registered),
        sequence: delivery.sequence.clone(),
        mapping_version: delivery.mapping_version,
        identity: month.id.identity.clone(),
        attempt: month.id.attempt,
        batches: month.parts.iter().map(HeldPart::batch_id).collect(),
        row_count: month.parts.iter().map(HeldPart::row_count).sum(),
        provider: month.registered.first().cloned().unwrap_or_default(),
        billing_account_id: account(delivery).to_owned(),
        usage_month: delivery.own.month.first,
        bases: manifest.map_or_else(Vec::new, |manifest| manifest.publishes.bases.clone()),
        method_version: delivery.own.method_version.clone().unwrap_or_default(),
        cloud_time: delivery.own.cloud_time,
        arrived_at: month.created_at,
        published_at: epoch.published_at,
        claim_id: epoch.claim_id,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::terms;
    use crate::testing::{CREATE_1, with};

    /// T9.
    #[test]
    fn which_delivery_may_follow() {
        const TIME: u64 = 1_797_400_800_000;
        let publication = |source_id: &str, month: &str, sequence: [u64; 5]| Publication {
            epoch: 1,
            identity: "another".to_owned(),
            attempt: 1,
            sequence: sequence.to_vec(),
            arrived_at: 0,
            source_id: source_id.to_owned(),
            scope: vec!["GB-1".to_owned(), month.to_owned()],
        };
        let create = with(CREATE_1, json!({})).to_string();
        let delivery = terms::delivery(create.as_bytes()).expect("a create");
        let told = |newest_version, of_account: &[Publication]| {
            let import = Contender {
                source_id: "gcp-main",
                delivery: &delivery,
                created_at: 1,
                identity: "this",
                attempt: 1,
            };
            let kept_out = may_publish(Some(newest_version), of_account, &import).err();
            kept_out.map(|kept_out| (kept_out.why.reason(), kept_out.by_source))
        };
        let earlier = publication("gcp-main", "2026-11", [17, 0, 0, TIME - 1, 1]);
        let equal = publication("gcp-main", "2026-11", [17, 0, 0, TIME, 1]);
        let later = publication("gcp-main", "2026-11", [17, 0, 0, TIME + 1, 1]);
        let of_two = |month| publication("gcp-two", month, [17, 0, 0, TIME + 1, 1]);
        let stale = Some(("stale_sequence", None));
        let conflict = Some(("sequence_conflict", None));
        let other = Some(("other_source", Some("gcp-two".to_owned())));
        for (ctx, newest_version, of_account, expected) in [
            ("no publication", 1, vec![], None),
            ("a newer manifest", 2, vec![], stale.clone()),
            (
                "that before another source",
                2,
                vec![of_two("2026-11")],
                stale.clone(),
            ),
            ("another source", 1, vec![of_two("2026-11")], other.clone()),
            (
                "another source, in October alone",
                1,
                vec![of_two("2026-10")],
                other.clone(),
            ),
            (
                "that before the month's own",
                1,
                vec![of_two("2026-10"), later.clone()],
                other,
            ),
            (
                "the account came back",
                1,
                vec![earlier.clone(), of_two("2026-11")],
                None,
            ),
            ("a later one", 1, vec![later.clone()], stale.clone()),
            ("an equal one", 1, vec![equal], conflict),
            ("an earlier one", 1, vec![earlier], None),
            (
                "a later one of October",
                1,
                vec![publication("gcp-main", "2026-10", [18, 0, 0, TIME, 1])],
                None,
            ),
            (
                "a later one below October's",
                1,
                vec![
                    publication("gcp-main", "2026-10", [1, 0, 0, TIME, 1]),
                    later,
                ],
                stale,
            ),
        ] {
            assert_eq!(told(newest_version, &of_account), expected, "{ctx}");
        }

        // The account of another provider has another key.
        let key = |provider: &str| {
            let registered = [provider, "place"].map(str::to_owned);
            CarbonQl::scope_key("gcp-main", &delivery, &registered)
        };
        let of_gcp = pulsus_delivery::create::key_of(&json!(["gcp", "GB-1"]));
        assert_eq!(key("gcp"), of_gcp);
        assert_ne!(key("aws"), of_gcp);
    }
}
