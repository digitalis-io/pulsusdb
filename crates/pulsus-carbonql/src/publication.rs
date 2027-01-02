//! The publication of an account's month: what its row holds, and whether it
//! may follow another.

use clickhouse::Row;
use pulsus_catalogue::claim::{CatalogueRow, CatalogueTables, KeyColumn, Statement, TENANT};
use pulsus_delivery::answer::Registered;
use pulsus_delivery::catalogue::{HeldPart, Uuid, uuid_text};
use pulsus_delivery::create::{Delivery, key_of};
use pulsus_delivery::import::Quarantine;
use pulsus_delivery::kind::{DataKind, EarlierPublication, LinesOfShard, SameScope};
use pulsus_delivery::publications;
use pulsus_delivery::publish::{Candidate, Contender, Epoch, KeptOut, Ready, may_follow};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::encode::ROWS_TABLE;
use crate::kind::CarbonQl;
use crate::outcomes::{DELIVERED, ORDER_OF_READS};
use crate::reader::{self, Project};
use crate::terms::{Month, account};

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
    /// What became of the read: [`DELIVERED`], or an outcome of its table.
    pub outcome: String,
    /// When the read began, by its sender's clock.
    pub read_at: i64,
    /// Why it failed, as its sender wrote it.
    pub reason: String,
    /// That of the delivery, or of the content that is confirmed.
    pub content_hash: String,
    /// Those that its rows name.
    pub sub_accounts: Vec<Project>,
    /// When the import was created, or the record came.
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

/// One row of an account, a delivery's or a read's: what the next one is
/// compared with.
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
    pub outcome: String,
    /// Unix milliseconds.
    pub read_at: i64,
    pub content_hash: String,
    pub reason: String,
}

/// The read that a record is a repeat of, if its row is there.
#[derive(Debug, Default)]
pub struct Sought {
    /// Empty: none is looked for.
    pub outcome: &'static str,
    /// Unix milliseconds.
    pub read_at: i64,
}

/// All deliveries; of the confirmations only the newest of each source and
/// month, for the order; and the read that is sought. The seventh value is the
/// outcome, the eighth `read_at`. So what is answered does not grow with the
/// reads that are recorded.
const OF_ACCOUNT: &str = "\
SELECT epoch, publication, claims, holders, {servers} AS servers
FROM (SELECT epoch, any(({columns})) AS publication,
             uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders,
             max(if(notEmpty(publication.3), epoch, 0)) OVER (PARTITION BY publication.5, publication.6) AS newest_in_order
      FROM {all_servers:{language}_publications}
      WHERE tenant_id = {tenant:String} AND scope_key = {scope_key:UInt128}
      GROUP BY epoch)
WHERE publication.7 = 'delivered' OR epoch = newest_in_order
   OR (publication.7 = {outcome:String} AND publication.8 = fromUnixTimestamp64Milli({read_at:Int64}, 'UTC'))
ORDER BY epoch DESC";

impl EarlierPublication for Publication {
    type Read = (
        String,
        u32,
        Vec<u64>,
        i64,
        String,
        Vec<String>,
        String,
        i64,
        String,
        String,
    );

    const COLUMNS: &'static str = "identity, attempt, sequence, arrived_at, source_id, scope, \
                                   outcome, read_at, content_hash, reason";

    const OF_SCOPE: &'static str = OF_ACCOUNT;

    type Sought = Sought;

    fn parameters(sought: &Sought) -> Vec<(&'static str, String)> {
        vec![
            ("outcome", sought.outcome.to_owned()),
            ("read_at", sought.read_at.to_string()),
        ]
    }

    fn of(epoch: u64, read: Self::Read) -> Publication {
        let (identity, attempt, sequence, arrived_at, source_id, scope, ..) = read;
        let (.., outcome, read_at, content_hash, reason) = read;
        Publication {
            epoch,
            identity,
            attempt,
            sequence,
            arrived_at,
            source_id,
            scope,
            outcome,
            read_at,
            content_hash,
            reason,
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
    pub(crate) fn is_delivery(&self) -> bool {
        self.outcome == DELIVERED
    }

    /// Whether it is of this source and of this account's month.
    pub(crate) fn is_of(&self, source_id: &str, scope: &[String]) -> bool {
        self.source_id == source_id && self.scope == scope
    }

    pub(crate) fn candidate(&self) -> Candidate<'_> {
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

/// The source that has an account: that of its newest delivery, whatever the
/// month. A record of a read makes none the owner. `of_account` are the rows of
/// the account, the newest first.
pub(crate) fn owner(of_account: &[Publication]) -> Option<&str> {
    let newest = of_account.iter().find(|row| row.is_delivery())?;
    Some(&newest.source_id)
}

/// The newest row of a source's month that has a sequence, a delivery's or an
/// `unchanged`: what the next one has to come after.
pub(crate) fn newest_in_order<'a>(
    of_account: &'a [Publication],
    source_id: &str,
    scope: &[String],
) -> Option<&'a Publication> {
    let mut rows = of_account.iter();
    rows.find(|row| same_scope(row, source_id, scope) != SameScope::No)
}

/// What `row`, one of an account, is to a delivery of `source_id`. Nothing
/// else decides which rows the next delivery has to come after.
pub(crate) fn same_scope(row: &Publication, source_id: &str, scope: &[String]) -> SameScope {
    match () {
        () if !row.is_of(source_id, scope) => SameScope::No,
        () if row.is_delivery() => SameScope::Delivery,
        () if !row.sequence.is_empty() => SameScope::OrderOnly,
        () => SameScope::No,
    }
}

/// By what the rows of an account are found.
pub(crate) fn scope_key_of(provider: Option<&String>, account: &str) -> u128 {
    key_of(&json!([provider, account]))
}

/// Whether `import` may become its month's. `of_account` are the rows of its
/// account, the newest first.
pub(crate) fn may_publish(
    newest_version: Option<u64>,
    of_account: &[Publication],
    import: &Contender<'_, CarbonQl>,
) -> Result<(), KeptOut> {
    let candidate = import.candidate();
    may_follow(newest_version, None, &candidate)?;
    if let Some(owner) = owner(of_account)
        && owner != import.source_id
    {
        return Err(KeptOut {
            why: Quarantine::Own(OTHER_SOURCE),
            by_source: Some(owner.to_owned()),
        });
    }
    let newest = newest_in_order(of_account, import.source_id, &import.delivery.scope);
    let active = newest.map(Publication::candidate);
    may_follow(newest_version, active.as_ref(), &candidate)?;
    Ok(())
}

// --- What is held ---

/// What a source has sent of an account's month, and the last read of it.
#[derive(Debug, Clone, PartialEq, Eq, Row, Serialize, Deserialize)]
pub struct MonthHeld {
    pub billing_account_id: String,
    /// The month's first day, as days since 1970.
    pub usage_month: u16,
    /// Of the source's newest delivery or confirmation; empty without one.
    pub held_sequence: Vec<u64>,
    /// Of the content which that stands for.
    pub held_hash: String,
    /// Whichever source sent it: its outcome, its time in Unix milliseconds,
    /// and the sender's reason.
    pub last_read: (String, i64, String),
}

const MONTHS_HELD: &str = "\
SELECT billing_account_id, usage_month,
       argMaxIf(sequence, epoch, notEmpty(sequence) AND source_id = {source_id:String}) AS held_sequence,
       argMaxIf(content_hash, epoch, notEmpty(sequence) AND source_id = {source_id:String}) AS held_hash,
       argMax((outcome, toUnixTimestamp64Milli(read_at), reason), ({order_of_reads})) AS last_read
FROM {all_servers:carbon_publications}
WHERE tenant_id = {tenant:String} AND outcome != '' AND usage_month BETWEEN {first:Date} AND {last:Date}
GROUP BY provider, billing_account_id, usage_month
HAVING countIf(source_id = {source_id:String}) > 0
ORDER BY billing_account_id, usage_month
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// The months from `first` to `last` of which `source_id` has sent anything,
/// by account and then by month. Servers that are behind do no harm: what is
/// told is a help, and decides nothing.
pub fn months_held_statement(
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    [first, last]: [Month; 2],
) -> Statement {
    Statement {
        tables: tables.table(publications::TABLE),
        sql: tables.render(&MONTHS_HELD.replace("{order_of_reads}", ORDER_OF_READS)),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("source_id", source_id.to_owned()),
            ("first", first.first_day()),
            ("last", last.first_day()),
        ],
    }
}

// --- The row of a delivery ---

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
        outcome: DELIVERED.to_owned(),
        read_at: delivery.own.read_at,
        reason: String::new(),
        content_hash: delivery.content_hash.clone(),
        sub_accounts: reader::sub_accounts(month.parts.iter().map(HeldPart::summary)),
        arrived_at: month.created_at,
        published_at: epoch.published_at,
        claim_id: epoch.claim_id,
    }
}

#[cfg(test)]
mod tests {
    use pulsus_delivery::publish::of_scope;
    use serde_json::json;

    use super::*;
    use crate::outcomes::UNCHANGED;
    use crate::terms;
    use crate::testing::{CREATE_1, with};

    /// T3: the five rows of the delayed read, and what an import shows beside
    /// the rows that are no delivery.
    #[test]
    fn an_unchanged_moves_the_order() {
        const DAY: u64 = 24 * 60 * 60 * 1000;
        const ON_14: u64 = 1_797_228_000_000;
        let create = with(CREATE_1, json!({"delivery_id": "b"})).to_string();
        let delivery = terms::delivery(create.as_bytes()).expect("a create");
        let on = |day: u64| vec![17, 0, 0, ON_14 + (day - 14) * DAY, 1];
        let row = |epoch: u64, outcome: &str, day: Option<u64>| Publication {
            epoch,
            identity: match outcome {
                DELIVERED => format!("import {epoch}"),
                _ => String::new(),
            },
            attempt: u32::from(outcome == DELIVERED),
            sequence: day.map(on).unwrap_or_default(),
            arrived_at: 0,
            source_id: "gcp-main".to_owned(),
            scope: delivery.scope.clone(),
            outcome: outcome.to_owned(),
            read_at: 0,
            content_hash: String::new(),
            reason: String::new(),
        };
        let told = |of_account: &[Publication], day: u64| {
            let delivery = Delivery {
                sequence: on(day),
                ..delivery.clone()
            };
            let import = Contender {
                source_id: "gcp-main",
                delivery: &delivery,
                created_at: 1,
                identity: "this",
                attempt: 1,
            };
            let kept_out = may_publish(Some(1), of_account, &import).err();
            kept_out.map(|kept_out| kept_out.why.reason())
        };
        let forty = row(1, DELIVERED, Some(14));
        let on_16 = row(2, UNCHANGED, Some(16));
        let on_18 = row(3, UNCHANGED, Some(18));
        let denied = row(4, "denied", None);
        let stale = Some("stale_sequence");
        let of_16 = [on_16.clone(), forty.clone()];
        let of_18 = [denied.clone(), on_18, on_16.clone(), forty.clone()];
        assert_eq!(told(std::slice::from_ref(&forty), 15), None);
        assert_eq!(told(&of_16, 15), stale);
        assert_eq!(told(&of_16, 17), None);
        assert_eq!(told(&of_18, 17), stale);
        assert_eq!(told(&of_18, 18), Some("sequence_conflict"));
        assert_eq!(told(&of_18, 19), None);

        // Another source's record takes the account from nobody.
        let of_two = |outcome: &str| Publication {
            source_id: "gcp-two".to_owned(),
            ..row(5, outcome, None)
        };
        assert_eq!(told(&[of_two("denied"), forty.clone()], 15), None);
        assert_eq!(owner(&[of_two("denied"), forty.clone()]), Some("gcp-main"));
        assert_eq!(owner(&[denied.clone(), of_two(DELIVERED)]), Some("gcp-two"));
        assert_eq!(owner(std::slice::from_ref(&denied)), None);

        let scope = |of_account: &[Publication]| {
            let scope = of_scope(of_account, "gcp-main", &delivery);
            let epochs = scope.deliveries.iter().map(|row| row.epoch).collect();
            (epochs, scope.newest.map(|row| row.epoch))
        };
        let rows = [of_two("denied"), denied.clone(), on_16, forty.clone()];
        assert_eq!(scope(&rows), (vec![1], Some(2)), "still published");
        let fifty = row(6, DELIVERED, Some(17));
        assert_eq!(scope(&[fifty, forty]), (vec![6, 1], Some(6)), "superseded");
        assert_eq!(scope(&[denied]), (vec![], None));
    }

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
            outcome: DELIVERED.to_owned(),
            read_at: 0,
            content_hash: String::new(),
            reason: String::new(),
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
