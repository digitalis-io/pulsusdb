//! The cost tables whose every row is claimed, and the statements over them.
//! How a row is claimed and read is `pulsus_catalogue::claim`'s.

use std::time::Instant;

use clickhouse::Row;
use pulsus_catalogue::claim::{
    CatalogueRow, CatalogueTables, ClaimError, Copies, Counted, KeyColumn, Statement, TENANT,
    confirmed, read_once,
};
use pulsus_clickhouse::{ChClient, ChError};
use serde::{Deserialize, Serialize};

use crate::delivery::catalogue::{Uuid, uuid_text};
use crate::delivery::publications::PublicationRow;
use crate::delivery::publish::LinesHeld;
use crate::part::encode::LINE_TABLE;
use crate::part::line::date;

const SOURCE: KeyColumn = KeyColumn {
    column: "source_id",
    parameter: "source_id",
    kind: "String",
};

const MAPPING_VERSION: KeyColumn = KeyColumn {
    column: "mapping_version",
    parameter: "mapping_version",
    kind: "UInt64",
};

/// What stands of a registration: its `sha256`, `content` and `registered_at`.
type Registered = (String, String, i64);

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
    type Standing = Registered;

    const TABLE: &'static str = "cost_sources";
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
    type Standing = Registered;

    const TABLE: &'static str = "cost_manifests";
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
    pub(crate) registration: String,
    pub(crate) source_claims: u64,
    pub(crate) source_holders: u64,
    /// How many versions are registered.
    pub(crate) versions: u64,
    /// 0 when there is none.
    pub(crate) newest: u64,
    /// 1 when the version asked for is.
    pub(crate) registered: u8,
    /// Its `content`; empty when it is not registered.
    pub(crate) manifest: String,
    pub(crate) manifest_claims: u64,
    pub(crate) manifest_holders: u64,
    pub(crate) servers: u64,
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
SELECT registration, source_claims, source_holders, versions, newest, registered, manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT any(content) AS registration, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}) AS source
CROSS JOIN (SELECT count() AS versions, max(mapping_version) AS newest, countIf(mapping_version = {mapping_version:UInt64}) > 0 AS registered,
                   anyIf(content, mapping_version = {mapping_version:UInt64}) AS manifest, max(claims) AS manifest_claims, min(holders) AS manifest_holders
            FROM (SELECT mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                  FROM {all_servers:cost_manifests}
                  WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} GROUP BY mapping_version)) AS manifests";

fn newest_manifest_statement(
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    mapping_version: u64,
) -> Statement {
    Statement {
        tables: "cost_sources, cost_manifests",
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
      FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, arraySort(groupArray(mapping_version)) AS mapping_versions, argMax(content, mapping_version) AS newest_manifest,
                  max(claims) AS manifest_claims, min(holders) AS manifest_holders
           FROM (SELECT source_id, mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id, mapping_version)
           GROUP BY source_id) AS versions
    USING (source_id)
ORDER BY source_id";

fn source_list_statement(tables: &CatalogueTables, tenant: &str) -> Statement {
    Statement {
        tables: "cost_sources, cost_manifests",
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

const LINES_HELD: &str = "\
SELECT shard, min(held) AS fewest, max(held) AS most, min(first_charge) AS charged_from, max(last_charge) AS charged_until,
       min(first_bill) AS billed_from, max(last_bill) AS billed_until
FROM (SELECT shard, host, sum(line_count) AS held, min(charge_start) AS first_charge, max(charge_end) AS last_charge,
             min(bill_start) AS first_bill, max(bill_end) AS last_bill
      FROM (SELECT {shard} AS shard, hostName() AS host, toUInt64(0) AS line_count,
                   toDateTime(4294967295, 'UTC') AS charge_start, toDateTime(0, 'UTC') AS charge_end,
                   toDateTime(4294967295, 'UTC') AS bill_start, toDateTime(0, 'UTC') AS bill_end FROM {every_server}
            UNION ALL
            SELECT {shard} AS shard, hostName() AS host, count() AS line_count,
                   min(ChargePeriodStart) AS charge_start,
                   max(greatest(ifNull(ChargePeriodEnd, ChargePeriodStart), ChargePeriodStart + 1)) AS charge_end,
                   min(BillingPeriodStart) AS bill_start,
                   max(greatest(ifNull(BillingPeriodEnd, BillingPeriodStart), BillingPeriodStart + 1)) AS bill_end
            FROM {all_servers:focus_rows_CostAndUsage}
            WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} AND batch_id IN {batches:Array(UUID)}
            GROUP BY shard, host)
      GROUP BY shard, host)
GROUP BY shard
ORDER BY shard";

fn lines_held_statement(
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    batches: &[Uuid],
) -> Statement {
    let batches = batches
        .iter()
        .map(|batch| format!("'{}'", uuid_text(*batch)));
    Statement {
        tables: LINE_TABLE,
        sql: tables.render(LINES_HELD),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            (SOURCE.parameter, source_id.to_owned()),
            (
                "batches",
                format!("[{}]", batches.collect::<Vec<_>>().join(",")),
            ),
        ],
    }
}

/// By shard, how many lines of these batches its servers have. `None` when
/// no answer came in time.
pub async fn lines_held(
    client: &ChClient,
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    batches: &[Uuid],
    deadline: Instant,
) -> Result<Option<Vec<LinesHeld>>, ClaimError> {
    let statement = lines_held_statement(tables, tenant, source_id, batches);
    read_once(client, tables, &statement, deadline).await
}

/// The dates by which a report picks the bills it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateBasis {
    /// Those of the charges.
    Charges,
    /// Those of the billing periods.
    Bills,
}

impl DateBasis {
    /// What the names of its two columns begin with.
    fn columns(self) -> &'static str {
        match self {
            DateBasis::Charges => "charged",
            DateBasis::Bills => "billed",
        }
    }
}

/// What a report reads: one tenant's lines of a dataset, between two times in
/// Unix seconds, the second one not in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span<'a> {
    pub tenant: &'a str,
    pub dataset: &'a str,
    pub from: u32,
    pub until: u32,
    /// The last publication that it reads.
    pub epoch: u64,
}

impl Span<'_> {
    fn parameters(&self) -> Vec<(&'static str, String)> {
        vec![
            (TENANT.parameter, self.tenant.to_owned()),
            ("dataset", self.dataset.to_owned()),
            ("epoch", self.epoch.to_string()),
            ("from", date_time(self.from)),
            ("until", date_time(self.until)),
        ]
    }
}

/// Unix seconds as the text of a DateTime.
pub(crate) fn date_time(seconds: u32) -> String {
    let (year, month, day) = date(seconds / 86_400);
    let (hour, minute, second) = (seconds / 3600 % 24, seconds / 60 % 60, seconds % 60);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
}

const SOURCES_REPORTED: &str = "\
WITH arrayFilter(account -> 1{accounts}, JSONExtract(registration, 'account_scope', 'Array(String)')) AS accounts,
     if(for_all, 1, length(accounts)) AS wanted,
     arrayFilter((day, same_day) -> day = same_day, deliveries, arrayResize(arraySlice(deliveries, wanted), length(deliveries), 0)) AS days,
     arrayFirstIndex((day, place) -> day != days[1] + (place - 1) * 86400, days, arrayEnumerate(days)) AS gap_place
SELECT source_id, registration, manifest, last_epoch, known_until,
       if(empty(days), 0, days[1]) AS first_reported,
       if(empty(days), 0, toUInt32(days[if(gap_place = 0, length(days) + 1, gap_place) - 1] + 86400)) AS reported_to,
       if(gap_place = 0, 0, days[gap_place]) AS next_reported,
       kept_from, if(has(caught_up, ''), [], arraySort(arrayExcept(accounts, caught_up))) AS awaited, slowest
FROM (SELECT source_id, any(content) AS registration FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, argMax(content, mapping_version) AS manifest FROM {all_servers:cost_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests USING (source_id)
LEFT JOIN (
    SELECT source_id, max(newest_epoch) AS last_epoch, minIf(known, asked) AS known_until, max(account = '') AS for_all, groupArrayIf(account, caught) AS caught_up,
           arraySort(arrayFlatten(groupArrayIf(account_days, asked))) AS deliveries,
           if(maxIf(known, asked) = known_until, [], arraySort(arrayMap(feed -> feed.1, arrayFilter(feed -> feed.2 = known_until, groupArrayIf((account, known), asked))))) AS slowest
    FROM (SELECT source_id, reported_account AS account, account = '' OR (1{accounts}) AS asked, max(epoch) AS newest_epoch, max(caught_up) AS caught, toUnixTimestamp(max(publications.known_until)) AS known,
                 arrayIntersect(groupUniqArrayIf(toUnixTimestamp(day_begun), toUnixTimestamp(day_begun) != 0),
                                groupUniqArrayIf(toUnixTimestamp(day_ended), toUnixTimestamp(day_ended) != 0)) AS account_days
          FROM {all_servers:cost_publications} AS publications
          WHERE tenant_id = {tenant:String} AND dataset = {dataset:String}
          GROUP BY source_id, account) AS feeds
    GROUP BY source_id) AS reports USING (source_id)
CROSS JOIN (SELECT toUnixTimestamp(toDateTime(toStartOfMonth(now('UTC')), 'UTC') - toIntervalMonth(toUInt32(extract(comment, 'cost_retention_months=([0-9]+)')) - 1)) AS kept_from
            FROM system.tables WHERE database = {database:String} AND name = 'cost_sources') AS kept
WHERE 1{patterns}
ORDER BY source_id
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// How far each source of a tenant has reported. `accounts` are conditions on
/// `account`, which leave the other accounts out, and `patterns` are those
/// that ClickHouse has to compile.
pub fn sources_reported(
    tables: &CatalogueTables,
    tenant: &str,
    dataset: &str,
    accounts: &str,
    patterns: &str,
) -> Statement {
    let sql = tables.render(SOURCES_REPORTED);
    Statement {
        tables: "cost_sources, cost_manifests, cost_publications",
        sql: sql
            .replace("{accounts}", accounts)
            .replace("{patterns}", patterns),
        parameters: vec![
            (TENANT.parameter, tenant.to_owned()),
            ("dataset", dataset.to_owned()),
            ("database", tables.database.clone()),
        ],
    }
}

const PUBLISHED_BATCHES: &str = "\
SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM (SELECT any(source_id) AS source_id, argMax(batches, epoch) AS newest_batches
      FROM {all_servers:cost_publications}
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND {dates}_from < {until:DateTime('UTC')} AND {dates}_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// The batches of each scope's newest bill, of the bills that can have a line
/// in `span`. Every report reads its lines by these.
pub fn published_batches(tables: &CatalogueTables, basis: DateBasis, span: &Span<'_>) -> Statement {
    let sql = tables.render(PUBLISHED_BATCHES);
    Statement {
        tables: PublicationRow::TABLE,
        sql: sql.replace("{dates}", basis.columns()),
        parameters: span.parameters(),
    }
}

const BILLED: &str = "\
SELECT BillingCurrency, sum(BilledCost) AS billed, count() AS line_count
FROM {lines}
WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
  AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}
GROUP BY BillingCurrency
ORDER BY BillingCurrency";

/// By currency, what was billed for the charges that start in `span`.
/// `lines` is the line table, on a cluster the distributed one.
pub fn billed(tables: &CatalogueTables, lines: &str, span: &Span<'_>) -> Statement {
    report(tables, BILLED, DateBasis::Charges, lines, span)
}

const INVOICED: &str = "\
SELECT BillingCurrency, sum(BilledCost) AS billed, count() AS line_count
FROM {lines}
WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches})
  AND 2 * (least(BillingPeriodEnd, {until:DateTime('UTC')}) - greatest(BillingPeriodStart, {from:DateTime('UTC')}))
      + (BillingPeriodStart >= {from:DateTime('UTC')}) > BillingPeriodEnd - BillingPeriodStart
GROUP BY BillingCurrency
ORDER BY BillingCurrency";

/// By currency, the sums of the bills that have most of their period in
/// `span`.
pub fn invoiced(tables: &CatalogueTables, lines: &str, span: &Span<'_>) -> Statement {
    report(tables, INVOICED, DateBasis::Bills, lines, span)
}

/// `text` over the lines of [`published_batches`].
fn report(
    tables: &CatalogueTables,
    text: &str,
    basis: DateBasis,
    lines: &str,
    span: &Span<'_>,
) -> Statement {
    let batches = published_batches(tables, basis, span);
    let sql = text
        .replace("{lines}", &format!("{}.{lines}", tables.database))
        .replace("{published_batches}", &batches.sql);
    Statement { sql, ..batches }
}

#[cfg(test)]
mod tests {
    use clickhouse::Row as _;
    use pulsus_catalogue::claim::{Readings, standing_statement};

    use super::*;
    use crate::delivery::ImportId;
    use crate::delivery::catalogue::{
        DigestRow, ImportRow, PartRow, StepRow, attempts_statement, digests_statement,
        newest_statement, parts_statement,
    };
    use crate::delivery::publications::{
        PublicationRow, newest_epoch_statement, scope_publications_statement,
        source_publications_statement,
    };
    use crate::part::encode::line_columns;

    type Parameters = Vec<(&'static str, &'static str)>;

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

    /// T10: the statements of `tests/files/statements.sql`, for one server
    /// and for a cluster.
    #[test]
    fn the_statements() {
        let planned: Vec<(&str, &str)> = include_str!("../tests/files/statements.sql")
            .split("-- stmt: ")
            .filter_map(|statement| statement.split_once('\n'))
            .collect();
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
        let id = ImportId {
            identity: "40c89f1246805bcf90c313cc3fb2e958".to_owned(),
            attempt: 1,
        };
        let import = ImportRow {
            tenant_id: "t1".to_owned(),
            identity: id.identity.clone(),
            attempt: 1,
            source_id: "gcp-main".to_owned(),
            content_hash: "h".to_owned(),
            content: "{}".to_owned(),
            quarantine_reason: String::new(),
            validate_only: false,
            account_scope: Vec::new(),
            created_at: 1,
            claim_id: 2,
        };
        let step = StepRow {
            tenant_id: "t1".to_owned(),
            identity: id.identity.clone(),
            attempt: 1,
            step_number: 1,
            outcome: "expired".to_owned(),
            failures: Vec::new(),
            happened_at: 1,
            claim_id: 2,
        };
        let part = PartRow {
            tenant_id: "t1".to_owned(),
            identity: id.identity.clone(),
            attempt: 1,
            part: 1,
            sha256: "s".to_owned(),
            bytes: 1,
            row_count: 1,
            batch_id: (1, 2),
            totals: Vec::new(),
            faults: Vec::new(),
            faults_total: 0,
            held_at: 1,
            claim_id: 2,
        };

        let publication = PublicationRow {
            tenant_id: "t1".to_owned(),
            epoch: 12,
            source_id: "gcp-main".to_owned(),
            dataset: "CostAndUsage".to_owned(),
            scope: vec!["A".to_owned()],
            scope_key: 7,
            sequence: vec![1],
            mapping_version: 1,
            identity: id.identity.clone(),
            attempt: 1,
            batches: vec![(1, 2)],
            row_count: 1,
            charged_from: 1,
            charged_until: 2,
            billed_from: 3,
            billed_until: 4,
            arrived_at: 1,
            published_at: 2,
            claim_id: 2,
        };
        let batch = (0x0123_4567_89ab_4cde, 0x8f01_2345_6789_abcd);
        let span = Span {
            tenant: "t1",
            dataset: "CostAndUsage",
            from: 0,
            until: 1_796_083_200,
            epoch: 12,
        };
        let text_of = |name: &str| {
            let mut planned = planned.iter();
            planned
                .find(|(other, _)| *other == name)
                .expect("it is there")
                .1
        };

        for (tables, server_count, every_server, shard, lines) in [
            (
                single,
                "toUInt64(1)",
                "system.one",
                "'1'",
                "focus_rows_CostAndUsage",
            ),
            (
                cluster,
                "assumeNotNull((SELECT count() FROM clusterAllReplicas('prod', system.one)))",
                "clusterAllReplicas('prod', system.one)",
                "getMacro('shard')",
                "focus_rows_CostAndUsage_dist",
            ),
        ] {
            let in_plan = |planned: &str| {
                let mut text = planned.trim_end().to_owned();
                let batches = text_of("published_batches").trim_end();
                for dates in ["charged", "billed"] {
                    let batches = batches.replace("{dates}", dates);
                    text = text.replace(&format!("{{published_batches:{dates}}}"), &batches);
                }
                let mut text = text
                    .replace("{dates}", "charged")
                    .replace("{accounts}", " AND account != 'B'")
                    .replace("{patterns}", " AND 2")
                    .replace("{servers}", server_count)
                    .replace("{every_server}", every_server)
                    .replace("{shard}", shard)
                    .replace("{lines}", &format!("pulsus.{lines}"));
                for table in [
                    "cost_sources",
                    "cost_manifests",
                    "cost_imports",
                    "cost_import_steps",
                    "cost_import_parts",
                    "cost_publications",
                    "focus_rows_CostAndUsage",
                ] {
                    let reached = match &tables.cluster {
                        Some(_) => format!("clusterAllReplicas('prod', pulsus.{table})"),
                        None => format!("pulsus.{table}"),
                    };
                    text = text.replace(&format!("{{all_servers:{table}}}"), &reached);
                }
                text.replace("{table:cost_import_digests}", "pulsus.cost_import_digests")
            };
            let tenant = ("tenant", "t1");
            let source_id = ("source_id", "gcp-main");
            let version = ("mapping_version", "1");
            let identity = ("identity", "40c89f1246805bcf90c313cc3fb2e958");
            let attempt = ("attempt", "1");
            let of_span = [
                tenant,
                ("dataset", "CostAndUsage"),
                ("epoch", "12"),
                ("from", "1970-01-01 00:00:00"),
                ("until", "2026-12-01 00:00:00"),
            ];
            let built: Vec<(&str, Statement, Parameters)> = vec![
                (
                    "source_standing",
                    standing_statement::<SourceRow>(&tables, &source().key_values()),
                    vec![tenant, source_id],
                ),
                (
                    "manifest_standing",
                    standing_statement::<ManifestRow>(&tables, &manifest().key_values()),
                    vec![tenant, source_id, version],
                ),
                (
                    "import_attempts",
                    attempts_statement(&tables, "t1", &id.identity),
                    vec![tenant, identity],
                ),
                (
                    "parts_held",
                    parts_statement(&tables, "t1", &id),
                    vec![tenant, identity, attempt],
                ),
                (
                    "part_digests",
                    digests_statement(&tables, "t1", batch),
                    vec![tenant, ("batch", "01234567-89ab-4cde-8f01-23456789abcd")],
                ),
                (
                    "manifest_newest",
                    newest_manifest_statement(&tables, "t1", "gcp-main", 1),
                    vec![tenant, source_id, version],
                ),
                (
                    "import_standing",
                    standing_statement::<ImportRow>(&tables, &import.key_values()),
                    vec![tenant, identity, attempt],
                ),
                (
                    "step_standing",
                    standing_statement::<StepRow>(&tables, &step.key_values()),
                    vec![tenant, identity, attempt, ("step_number", "1")],
                ),
                (
                    "part_standing",
                    standing_statement::<PartRow>(&tables, &part.key_values()),
                    vec![tenant, identity, attempt, ("part", "1")],
                ),
                (
                    "source_list",
                    source_list_statement(&tables, "t1"),
                    vec![tenant],
                ),
                (
                    "newest_imports",
                    newest_statement(&tables, "t1"),
                    vec![tenant],
                ),
                (
                    "newest_epoch",
                    newest_epoch_statement(&tables, "t1", 7),
                    vec![tenant, ("scope_key", "7")],
                ),
                (
                    "scope_publications",
                    scope_publications_statement(&tables, "t1", 7),
                    vec![tenant, ("scope_key", "7")],
                ),
                (
                    "publication_standing",
                    standing_statement::<PublicationRow>(&tables, &publication.key_values()),
                    vec![tenant, ("epoch", "12")],
                ),
                (
                    "lines_held",
                    lines_held_statement(&tables, "t1", "gcp-main", &[batch, (1, 2)]),
                    vec![
                        tenant,
                        source_id,
                        (
                            "batches",
                            "['01234567-89ab-4cde-8f01-23456789abcd',\
                             '00000000-0000-0001-0000-000000000002']",
                        ),
                    ],
                ),
                (
                    "source_publications",
                    source_publications_statement(&tables, "t1"),
                    vec![tenant],
                ),
                (
                    "sources_reported",
                    sources_reported(
                        &tables,
                        "t1",
                        "CostAndUsage",
                        " AND account != 'B'",
                        " AND 2",
                    ),
                    vec![tenant, ("dataset", "CostAndUsage"), ("database", "pulsus")],
                ),
                (
                    "published_batches",
                    published_batches(&tables, DateBasis::Charges, &span),
                    of_span.to_vec(),
                ),
                ("billed", billed(&tables, lines, &span), of_span.to_vec()),
                (
                    "invoiced",
                    invoiced(&tables, lines, &span),
                    of_span.to_vec(),
                ),
            ];
            assert_eq!(
                built.iter().map(|(name, ..)| *name).collect::<Vec<_>>(),
                planned.iter().map(|(name, _)| *name).collect::<Vec<_>>()
            );
            for ((name, statement, parameters), (_, text)) in built.iter().zip(&planned) {
                assert_eq!(statement.sql, in_plan(text), "{name}");
                let sent: Vec<(&str, &str)> = statement
                    .parameters
                    .iter()
                    .map(|(name, value)| (*name, value.as_str()))
                    .collect();
                assert_eq!(&sent, parameters, "{name}");
            }
        }

        let import_token = "t1/40c89f1246805bcf90c313cc3fb2e958-1";
        for (token, expected) in [
            (source().token(), "t1/gcp-main".to_owned()),
            (manifest().token(), "t1/gcp-main/1".to_owned()),
            (import.token(), import_token.to_owned()),
            (step.token(), format!("{import_token}/step/1")),
            (part.token(), format!("{import_token}/part/1")),
            (publication.token(), "t1/epoch/12".to_owned()),
        ] {
            assert_eq!(token, expected);
        }

        for (sent, table) in [
            (SourceRow::COLUMN_NAMES, "cost_sources"),
            (ManifestRow::COLUMN_NAMES, "cost_manifests"),
            (ImportRow::COLUMN_NAMES, "cost_imports"),
            (StepRow::COLUMN_NAMES, "cost_import_steps"),
            (PartRow::COLUMN_NAMES, "cost_import_parts"),
            (DigestRow::COLUMN_NAMES, "cost_import_digests"),
            (PublicationRow::COLUMN_NAMES, "cost_publications"),
            (line_columns().as_slice(), LINE_TABLE),
        ] {
            let mut declared = declared_columns(table);
            declared.retain(|name| name != "INDEX");
            assert_eq!(sent, declared, "{table}");
        }
    }
}
