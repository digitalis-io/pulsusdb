//! The statements over the lines of bills, and over the publications by which
//! a report picks them.

use pulsus_catalogue::claim::{CatalogueTables, Statement, TENANT};

use pulsus_delivery::catalogue::{Uuid, uuid_text};
use pulsus_delivery::publications;
use pulsus_delivery::sources::SOURCE;

use crate::part::encode::LINE_TABLE;
use crate::part::line::date;

const LINES_HELD: &str = "\
SELECT shard, min(held) AS fewest, max(held) AS most, min(first_charge) AS charged_from, max(last_charge) AS charged_until,
       min(first_bill) AS billed_from, max(last_bill) AS billed_until,
       arraySort(groupUniqArrayArray(host_bills)) AS bills
FROM (SELECT shard, host, sum(line_count) AS held, min(charge_start) AS first_charge, max(charge_end) AS last_charge,
             min(bill_start) AS first_bill, max(bill_end) AS last_bill,
             groupUniqArrayArray(line_bills) AS host_bills
      FROM (SELECT {shard} AS shard, hostName() AS host, toUInt64(0) AS line_count,
                   toDateTime(4294967295, 'UTC') AS charge_start, toDateTime(0, 'UTC') AS charge_end,
                   toDateTime(4294967295, 'UTC') AS bill_start, toDateTime(0, 'UTC') AS bill_end,
                   CAST([], 'Array(Tuple(String, DateTime(\\'UTC\\'), DateTime(\\'UTC\\')))') AS line_bills FROM {every_server}
            UNION ALL
            SELECT {shard} AS shard, hostName() AS host, count() AS line_count,
                   min(ChargePeriodStart) AS charge_start,
                   max(greatest(ifNull(ChargePeriodEnd, ChargePeriodStart), ChargePeriodStart + 1)) AS charge_end,
                   min(BillingPeriodStart) AS bill_start,
                   max(greatest(ifNull(BillingPeriodEnd, BillingPeriodStart), BillingPeriodStart + 1)) AS bill_end,
                   groupUniqArray((ifNull(BillingAccountId, ''), BillingPeriodStart, assumeNotNull(BillingPeriodEnd))) AS line_bills
            FROM {all_servers:focus_rows_CostAndUsage}
            WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} AND batch_id IN {batches:Array(UUID)}
            GROUP BY shard, host)
      GROUP BY shard, host)
GROUP BY shard
ORDER BY shard";

/// By shard, how many lines of these batches its servers have
/// ([`crate::publication::LinesHeld`]).
pub(crate) fn lines_held_statement(
    tables: &CatalogueTables,
    tenant: &str,
    source_id: &str,
    batches: &[Uuid],
) -> Statement {
    let batches = batches
        .iter()
        .map(|batch| format!("'{}'", uuid_text(*batch)));
    Statement {
        tables: LINE_TABLE.to_owned(),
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

/// The column of a publication that tells one scope from another.
pub(crate) const SCOPE: &str = "scope_key";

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
FROM (SELECT source_id, any(content) AS registration FROM {all_servers:{language}_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, argMax(content, mapping_version) AS manifest FROM {all_servers:{language}_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests USING (source_id)
LEFT JOIN (
    SELECT source_id, max(newest_epoch) AS last_epoch, minIf(known, asked) AS known_until, max(account = '') AS for_all, groupArrayIf(account, caught) AS caught_up,
           arraySort(arrayFlatten(groupArrayIf(account_days, asked))) AS deliveries,
           if(maxIf(known, asked) = known_until, [], arraySort(arrayMap(feed -> feed.1, arrayFilter(feed -> feed.2 = known_until, groupArrayIf((account, known), asked))))) AS slowest
    FROM (SELECT source_id, reported_account AS account, account = '' OR (1{accounts}) AS asked, max(epoch) AS newest_epoch, max(caught_up) AS caught, toUnixTimestamp(max(publications.known_until)) AS known,
                 arrayIntersect(groupUniqArrayIf(toUnixTimestamp(day_begun), toUnixTimestamp(day_begun) != 0),
                                groupUniqArrayIf(toUnixTimestamp(day_ended), toUnixTimestamp(day_ended) != 0)) AS account_days
          FROM {all_servers:{language}_publications} AS publications
          WHERE tenant_id = {tenant:String} AND dataset = {dataset:String}
          GROUP BY source_id, account) AS feeds
    GROUP BY source_id) AS reports USING (source_id)
CROSS JOIN (SELECT toUnixTimestamp(toDateTime(toStartOfMonth(now('UTC')), 'UTC') - toIntervalMonth(toUInt32(extract(comment, 'cost_retention_months=([0-9]+)')) - 1)) AS kept_from
            FROM system.tables WHERE database = {database:String} AND name = '{language}_sources') AS kept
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
        tables: tables.render("{language}_sources, {language}_manifests, {language}_publications"),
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

/// The newest delivery of each scope, and one column of its publication: the
/// one place that says which deliveries count. Its dates can be wider than
/// its lines, never narrower.
const NEWEST_DELIVERIES: &str = "\
SELECT any(source_id) AS source_id, argMax({column}, epoch) AS newest_{column}
      FROM {all_servers:{language}_publications}
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND {dates}_from < {until:DateTime('UTC')} AND {dates}_until > {from:DateTime('UTC')}
      GROUP BY {scope}";

/// `text` over `column` of the newest deliveries that can have a line in
/// `span`.
fn of_newest(
    tables: &CatalogueTables,
    text: &str,
    column: &str,
    basis: DateBasis,
    span: &Span<'_>,
) -> Statement {
    let newest = NEWEST_DELIVERIES
        .replace("{column}", column)
        .replace("{dates}", basis.columns())
        .replace("{scope}", SCOPE);
    Statement {
        tables: tables.table(publications::TABLE),
        sql: tables.render(&text.replace("{newest_deliveries}", &newest)),
        parameters: span.parameters(),
    }
}

const PUBLISHED_BATCHES: &str = "\
SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM ({newest_deliveries})
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// The batches of each scope's newest bill, of the bills that can have a line
/// in `span`. Every report reads its lines by these.
pub fn published_batches(tables: &CatalogueTables, basis: DateBasis, span: &Span<'_>) -> Statement {
    of_newest(tables, PUBLISHED_BATCHES, "batches", basis, span)
}

const BILLS_REPORTED: &str = "\
SELECT source_id, bill.1 AS account, toUnixTimestamp(bill.2) AS starts, toUnixTimestamp(bill.3) AS ends
FROM ({newest_deliveries})
ARRAY JOIN newest_bills AS bill
WHERE starts < toUnixTimestamp({until:DateTime('UTC')}) AND ends > toUnixTimestamp({from:DateTime('UTC')})
GROUP BY source_id, bill
ORDER BY source_id, bill
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// The bills that meet `span`, by source, account and beginning.
pub fn bills_reported(tables: &CatalogueTables, span: &Span<'_>) -> Statement {
    of_newest(tables, BILLS_REPORTED, "bills", DateBasis::Bills, span)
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
    use pulsus_catalogue::claim::{CatalogueRow as _, standing_statement};

    use super::*;
    use crate::kind::CostQl;
    use crate::part::encode::line_columns;
    use crate::publication::PublicationRow;
    use pulsus_delivery::catalogue::{
        DigestRow, ImportRow, PartRow, StepRow, attempts_statement, digests_statement,
        newest_statement, parts_statement,
    };
    use pulsus_delivery::create::ImportId;
    use pulsus_delivery::publications::{
        newest_epoch_statement, scope_publications_statement, source_publications_statement,
    };
    use pulsus_delivery::removal::{
        Page, StoredBatch, end_of_page, judged_batches, remove_lines, unfinished_removals,
    };
    use pulsus_delivery::secrets::SecretRow;
    use pulsus_delivery::sources::{
        ManifestRow, SourceRow, newest_manifest_statement, source_list_statement,
    };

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

    /// T10: the statements of `tests/files/statements.sql`, for one server
    /// and for a cluster.
    #[test]
    fn the_statements() {
        let planned: Vec<(&str, &str)> = include_str!("../tests/files/statements.sql")
            .split("-- stmt: ")
            .flat_map(|statement| statement.split("-- part: "))
            .filter_map(|statement| statement.split_once('\n'))
            .collect();
        let single = on_one_server();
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
            registered: Vec::new(),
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
        let part = PartRow::<CostQl> {
            tenant_id: "t1".to_owned(),
            identity: id.identity.clone(),
            attempt: 1,
            part: 1,
            sha256: "s".to_owned(),
            bytes: 1,
            row_count: 1,
            batch_id: (1, 2),
            summary: Vec::new(),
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
            bills: Vec::new(),
            reported_account: "A".to_owned(),
            day_begun: 5,
            day_ended: 6,
            known_until: 7,
            caught_up: 1,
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
        let page = Page {
            after: StoredBatch {
                tenant_id: "t1".to_owned(),
                source_id: "gcp-main".to_owned(),
                batch_id: batch,
            },
            length: 10_000,
        };
        let old = [stored("t1", batch), stored("o'neill\\", (1, 2))];
        let text_of = |name: &str| {
            let mut planned = planned.iter();
            planned
                .find(|(other, _)| *other == name)
                .expect("it is there")
                .1
        };

        for (tables, server_count, every_server, shard, lines, of_removal) in [
            (
                single,
                "toUInt64(1)",
                "system.one",
                "'1'",
                "focus_rows_CostAndUsage",
                [
                    "system.mutations",
                    "pulsus.focus_rows_CostAndUsage",
                    "pulsus.focus_rows_CostAndUsage",
                ],
            ),
            (
                cluster,
                "assumeNotNull((SELECT count() FROM clusterAllReplicas('prod', system.one)))",
                "clusterAllReplicas('prod', system.one)",
                "getMacro('shard')",
                "focus_rows_CostAndUsage_dist",
                [
                    "clusterAllReplicas('prod', system.mutations)",
                    "cluster('prod', pulsus.focus_rows_CostAndUsage)",
                    "pulsus.focus_rows_CostAndUsage ON CLUSTER 'prod'",
                ],
            ),
        ] {
            let [mutations, stored_lines, removed_from] = of_removal;
            let in_plan = |planned: &str| {
                let mut text = planned.trim_end().to_owned();
                let batches = text_of("published_batches").trim_end();
                for dates in ["charged", "billed"] {
                    let batches = batches.replace("{dates}", dates);
                    text = text.replace(&format!("{{published_batches:{dates}}}"), &batches);
                }
                let mut text = text
                    .replace("{stored_batches}", text_of("stored_batches").trim_end())
                    .replace("{language}", "cost")
                    .replace("{scope}", "scope_key")
                    .replace("{all_servers_system:mutations}", mutations)
                    .replace("{line_table}{on_cluster}", removed_from)
                    .replace(
                        "FROM {lines}\n WHERE",
                        &format!("FROM {stored_lines}\n WHERE"),
                    )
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
            let database = ("database", "pulsus");
            let of_page = [
                ("after_tenant", "t1"),
                ("after_source", "gcp-main"),
                ("after_batch", "01234567-89ab-4cde-8f01-23456789abcd"),
                ("page", "10000"),
            ];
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
                    standing_statement::<PartRow<CostQl>>(&tables, &part.key_values()),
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
                    scope_publications_statement::<CostQl>(&tables, "t1", 7),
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
                (
                    "bills_reported",
                    bills_reported(&tables, &span),
                    of_span.to_vec(),
                ),
                ("billed", billed(&tables, lines, &span), of_span.to_vec()),
                (
                    "unfinished_removals",
                    unfinished_removals::<CostQl>(&tables),
                    vec![database, ("line_table_name", "focus_rows_CostAndUsage")],
                ),
                (
                    "judged_batches",
                    judged_batches::<CostQl>(&tables, 1_797_336_000_007, &page),
                    [
                        vec![database, ("now", "1797336000.007")],
                        of_page.to_vec(),
                        vec![
                            (
                                "ends",
                                "['expired','failed','stale_sequence','sequence_conflict']",
                            ),
                            ("open_for", "5184000000"),
                        ],
                    ]
                    .concat(),
                ),
                (
                    "end_of_page",
                    end_of_page::<CostQl>(&tables, &page),
                    of_page.to_vec(),
                ),
                (
                    "remove_lines",
                    remove_lines::<CostQl>(&tables, &old).remove(0),
                    vec![(
                        "removed",
                        "[('t1','01234567-89ab-4cde-8f01-23456789abcd'),\
                         ('o\\'neill\\\\','00000000-0000-0001-0000-000000000002')]",
                    )],
                ),
            ];
            // A part is sent within others alone.
            let sent = planned.iter().filter(|(name, _)| *name != "stored_batches");
            let sent: Vec<_> = sent.collect();
            assert_eq!(
                built.iter().map(|(name, ..)| *name).collect::<Vec<_>>(),
                sent.iter().map(|(name, _)| *name).collect::<Vec<_>>()
            );
            for ((name, statement, parameters), (_, text)) in built.iter().zip(&sent) {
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
            (PartRow::<CostQl>::COLUMN_NAMES, "cost_import_parts"),
            (DigestRow::COLUMN_NAMES, "cost_import_digests"),
            (PublicationRow::COLUMN_NAMES, "cost_publications"),
            (line_columns().as_slice(), LINE_TABLE),
            (SecretRow::COLUMN_NAMES, "masking_secrets"),
        ] {
            let mut declared = declared_columns(table);
            declared.retain(|name| name != "INDEX");
            assert_eq!(sent, declared, "{table}");
        }
    }

    fn stored(tenant: &str, batch_id: Uuid) -> StoredBatch {
        StoredBatch {
            tenant_id: tenant.to_owned(),
            source_id: "gcp-main".to_owned(),
            batch_id,
        }
    }

    /// T3 of the fifth part.
    #[test]
    fn a_thousand_batches_a_removal() {
        let batches: Vec<StoredBatch> =
            (1..=2500).map(|number| stored("t1", (7, number))).collect();
        let removals = remove_lines::<CostQl>(&on_one_server(), &batches);
        let named = |removal: &Statement| removal.parameters[0].1.matches("'t1'").count();
        assert_eq!(
            removals.iter().map(named).collect::<Vec<_>>(),
            [1000, 1000, 500]
        );
        let last = format!("'{}'", uuid_text((7, 2500)));
        assert!(removals[2].parameters[0].1.contains(&last));
        assert_eq!(remove_lines::<CostQl>(&on_one_server(), &[]), []);
    }

    fn on_one_server() -> CatalogueTables {
        CatalogueTables {
            database: "pulsus".to_owned(),
            language: "cost",
            cluster: None,
            insert_quorum: 0,
            log_comment: None,
        }
    }
}
