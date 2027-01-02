//! A question's two statements: their text and their parameters. Only here is
//! a tenant written into a question.

use pulsus_catalogue::claim::CatalogueTables;
use pulsus_delivery::kind::DataKind;
use pulsus_language::statement::Statement;

use super::month::Month;
use super::question::{Chosen, Times};
use super::registry::Column;
use crate::kind::CarbonQl;
use crate::outcomes::ORDER_OF_READS;

/// Where emissions are stored, and the most that is answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CarbonTables {
    pub database: String,
    /// The cluster whose every server holds the publications.
    pub cluster: Option<String>,
    /// The table of the rows, on a cluster the distributed one.
    pub rows: String,
    /// `PULSUS_CARBON_MAX_SERIES`.
    pub most_series: u64,
    /// Whether the database had none of the tables when the server started. A
    /// question that sends a statement is told so by its answer.
    pub are_missing: bool,
}

impl CarbonTables {
    fn catalogue(&self) -> CatalogueTables {
        CatalogueTables {
            database: self.database.clone(),
            language: CarbonQl::LANGUAGE,
            cluster: self.cluster.clone(),
            insert_quorum: 0,
            log_comment: None,
        }
    }
}

/// Who asks, and where.
#[derive(Debug, Clone, Copy)]
pub struct Asking<'a> {
    pub tenant: &'a str,
    pub tables: &'a CarbonTables,
}

/// One row a source: its newest manifest, its deliveries that count, the
/// imports it began, the accounts of which it ever said that a read went
/// wrong, and the last read of each account's month, where that went wrong.
/// Servers that are behind do no harm, as every other one is asked too.
const DELIVERIES_FOUND: &str = "\
SELECT source_id, manifest, published, begun, reported, reads
FROM (SELECT source_id, argMax(content, mapping_version) AS manifest
 FROM {all_servers:carbon_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests
LEFT JOIN (
SELECT source_id, groupArray((provider, billing_account_id, first_month, all_bases, months, named)) AS published
FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, toYYYYMM(min(usage_month)) AS first_month, groupUniqArrayArray(newest.2) AS all_bases,
  groupArrayIf((toYYYYMM(usage_month), newest.1, newest.2, newest.3), usage_month BETWEEN {first:Date} AND {last:Date}) AS months,
  arraySort(groupUniqArrayArray(newest.3)) AS named
 FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, usage_month, argMax((epoch, bases, if({by_sub_account:Bool}, sub_accounts, [])), epoch) AS newest
  FROM {all_servers:carbon_publications}
  WHERE tenant_id = {tenant:String} AND outcome = 'delivered'
  GROUP BY provider, billing_account_id, usage_month)
 GROUP BY provider, billing_account_id)
GROUP BY source_id) AS publications USING (source_id)
LEFT JOIN (
SELECT source_id, groupArray((account, month, read_at)) AS begun
FROM (WITH toUInt32(replaceOne(JSONExtractString(content, 'scope', 2), '-', '')) AS named_month
 SELECT source_id, JSONExtractString(content, 'scope', 1) AS account, if(named_month BETWEEN toYYYYMM({first:Date}) AND toYYYYMM({last:Date}), named_month, 0) AS month,
  toUnixTimestamp64Milli(max(parseDateTime64BestEffortOrZero(JSONExtractString(content, 'read_at'), 3, 'UTC'))) AS read_at
 FROM {all_servers:carbon_imports}
 WHERE tenant_id = {tenant:String} AND NOT validate_only AND quarantine_reason = ''
 GROUP BY source_id, account, month)
GROUP BY source_id) AS imports USING (source_id)
LEFT JOIN (
SELECT source_id, groupUniqArray((provider, billing_account_id)) AS reported
FROM {all_servers:carbon_publications}
WHERE tenant_id = {tenant:String} AND outcome NOT IN ('', 'delivered', 'unchanged')
GROUP BY source_id) AS reports USING (source_id)
LEFT JOIN (
SELECT last_read.6 AS source_id, groupArray((provider, billing_account_id, month, last_read.4, last_read.5, toUnixTimestamp64Milli(last_read.1), toUnixTimestamp64Milli(since))) AS reads
FROM (SELECT provider, billing_account_id, toYYYYMM(usage_month) AS month,
  arraySort(groupUniqArray(({order_of_reads}, outcome, reason, source_id))) AS seen,
  seen[-1] AS last_read, seen[arrayLastIndex(one -> one.4 != last_read.4, seen) + 1].1 AS since
 FROM {all_servers:carbon_publications}
 WHERE tenant_id = {tenant:String} AND outcome != '' AND usage_month BETWEEN {first:Date} AND {last:Date}
 GROUP BY provider, billing_account_id, month)
WHERE NOT last_read.2
GROUP BY source_id) AS records USING (source_id)
ORDER BY source_id
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0";

/// The sums of the deliveries `{epochs}` and how many of their rows were read.
/// `whole` is 0 for a series of a basis, and 1 for all of the basis with what
/// there is to remark; of basis `''` it counts each row once. Rows are first
/// added up by `shape`, which has all but their kilograms.
const KILOGRAMS: &str = "\
WITH counted AS (
SELECT DISTINCT epoch, provider, billing_account_id, usage_month, bases, batches, row_count, method_version
FROM {all_servers:carbon_publications}
WHERE tenant_id = {tenant:String} AND epoch IN (SELECT toUInt64(arrayJoin(splitByChar(',', '{epochs}'))))
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0),
toDecimal256(0, 12) AS no_kg, CAST(map() AS Map(String, Decimal(76, 12))) AS none_differ
SELECT whole, basis, CAST(if(whole = 1, [], [{labels}]) AS Array(String)) AS labels, toString(sum(kg)) AS total_kg, arraySort(groupUniqArrayIf(toYYYYMM(usage_month), figures > 0)) AS months,
 toString(sum(label_kg)) AS by_label_kg, toString(sum(short_kg)) AS over_20_years_kg, toString(sum(co2_kg)) AS labelled_co2_kg, sum(below_0) AS negatives,
 arraySort(groupUniqArrayArray(methods)) AS method_versions, arraySort(groupUniqArrayArray(scopes)) AS provider_scopes, arraySort(groupUniqArrayIf(provider, label_kg != 0)) AS label_providers,
 arraySort(groupUniqArrayIf(provider, co2_kg != 0)) AS co2_providers, arraySort(groupUniqArrayIf(provider, below_0 > 0)) AS negative_providers,
 arraySort(groupArrayIf((provider, billing_account_id, toYYYYMM(usage_month)), whole = 1 AND expected > 0 AND figures = 0 AND asked_rows > 0)) AS without_figure,
 arraySort(groupArrayIf((provider, billing_account_id, toYYYYMM(usage_month)), whole = 1 AND figures > 0 AND with_figure < due)) AS in_part,
 arraySort(arrayMap(entry -> (entry.1, toString(entry.2)), CAST(sumMap(differences) AS Array(Tuple(String, Decimal(76, 12)))))) AS total_differences,
 sum(read) AS rows_read, sum(stored) AS rows_stored, sum(delivery) AS deliveries, arraySort(groupUniqArrayIf(provider, spent > 0)) AS spend_providers
FROM (
 SELECT grouping(row_labels) AS whole, basis, usage_month, provider, billing_account_id, row_labels, sum(kg) AS kg, sum(label_kg) AS label_kg, sum(short_kg) AS short_kg, sum(co2_kg) AS co2_kg,
  sum(below_0) AS below_0, groupUniqArrayArray(methods) AS methods, groupUniqArrayArray(scopes) AS scopes, sum(spent) AS spent, sum(figures) AS figures, sum(expected) AS expected, sum(with_figure) AS with_figure,
  sum(sum(lasting_rows)) OVER (PARTITION BY grouping(row_labels), usage_month, provider, billing_account_id) AS due,
  sum(sum(passing_rows)) OVER (PARTITION BY grouping(row_labels), usage_month, provider, billing_account_id) AS asked_rows,
  sumMap(differences) AS differences, sum(read) AS read, sum(stored) AS stored, sum(delivery) AS delivery
 FROM (
  SELECT usage_month, provider, billing_account_id, arrayJoin(if(nth = 1, arrayPushFront(counts_on, ''), counts_on)) AS basis, CAST(if(basis = '', [], []) AS Array(String)) AS row_labels,
   if(over_100_years, toDecimal256(amount_kg, 12), no_kg) AS kg, if(basis = 'market' AND market_from = 'label', kg, no_kg) AS label_kg,
   if(over_100_years, no_kg, toDecimal256(amount_kg, 12)) AS short_kg, if(gas = 'CO2', kg, no_kg) AS co2_kg, if(over_100_years AND negative, passing, 0) AS below_0,
   if(over_100_years AND passing > 0, [(toString(provider), version)], []) AS methods, if(over_100_years AND passing > 0, [(toString(provider), scope, version)], []) AS scopes, if(over_100_years AND calculated = 'spend', passing, 0) AS spent,
   if(over_100_years AND basis NOT IN ('', 'not_stated'), passing, 0) AS figures, toUInt64(0) AS expected,
   if(over_100_years AND nth = arrayFirstIndex(bases -> has(bases, basis), all_counts_on), passing, 0) AS with_figure, if(over_100_years AND basis = '', passing, 0) AS lasting_rows,
   if(basis = '', passing, 0) AS passing_rows,
   if(basis = '' AND over_100_years, mapApply((name, kg) -> (toString(name), toDecimal256(kg, 12)), mapFilter((name, kg) -> has({asked:Array(Tuple(String, Date))}, (toString(name), usage_month)), differing)), none_differ) AS differences,
   if(basis = '', rows, 0) AS read, toUInt64(0) AS stored, toUInt64(0) AS delivery
  FROM (
   WITH JSONExtract(shape, 'Tuple(Array(String), Array(String), Array(String), Array(Array(String)), Array(UInt8), String, String, UInt16, String, String)') AS parts
   SELECT *, parts.2 AS scopes_of_row, parts.5 AS below, parts.6 AS market_from, parts.7 AS gas, parts.8 != 20 AS over_100_years, parts.9 AS version, parts.10 AS calculated, arrayResize(sums, length(parts.1)) AS kgs,
    arrayMap((measure, scope, amount_basis, total_on) -> multiIf(measure != 'emissions', [], amount_basis = 'not_stated', ['not_stated'], total_on), parts.1, parts.2, parts.3, parts.4) AS all_counts_on
   FROM (
    SELECT batch_id, shape, sumForEachIf(`amounts.kg`, true) AS sums,
     countIf(true) AS passing, count() AS rows, sumMapIf(mapApply((name, kg) -> (name, abs(kg)), mapFilter((name, kg) -> abs(kg) > 0.002, total_differences)), notEmpty(total_differences) AND true) AS differing
    FROM {carbon_rows}
    WHERE tenant_id = {tenant:String} AND usage_month IN {months:Array(Date)} AND batch_id GLOBAL IN (SELECT arrayJoin(batches) FROM counted)
    GROUP BY batch_id, shape) AS lines
   INNER JOIN (SELECT arrayJoin(batches) AS batch_id, usage_month, provider, billing_account_id FROM counted) AS whose USING (batch_id))
  ARRAY JOIN scopes_of_row AS scope, kgs AS amount_kg, below AS negative, all_counts_on AS counts_on, arrayEnumerate(kgs) AS nth
  UNION ALL
  SELECT usage_month, provider, billing_account_id, arrayJoin(arrayPushFront(bases, '')) AS basis, CAST([] AS Array(String)), no_kg, no_kg, no_kg, no_kg,
   toUInt64(0), if(row_count = 0 AND true, [(toString(provider), toString(method_version))], []), [], toUInt64(0), toUInt64(row_count = 0 AND basis != '' AND true), toUInt64(basis != ''), toUInt64(0), toUInt64(0), toUInt64(0),
   none_differ, toUInt64(0), if(basis = '', row_count, 0), toUInt64(basis = '')
  FROM counted)
 WHERE basis IN ('', 'not_stated') OR has({asked:Array(Tuple(String, Date))}, (basis, usage_month))
 GROUP BY GROUPING SETS ((basis, usage_month, provider, billing_account_id), (basis, usage_month, provider, billing_account_id, row_labels)))
GROUP BY whole, basis, labels
HAVING whole = 1 OR sum(figures) > 0
LIMIT {row_limit:UInt64}";

/// Who has delivered what, with the sub-accounts that the deliveries name if
/// the question is `by_sub_account`.
pub fn deliveries_found(times: &Times, by_sub_account: bool, asking: &Asking<'_>) -> Statement {
    let (first, last) = times.bounds();
    let text = DELIVERIES_FOUND.replace("{order_of_reads}", ORDER_OF_READS);
    Statement {
        sql: asking.tables.catalogue().render(&text),
        parameters: vec![
            ("tenant".to_owned(), asking.tenant.to_owned()),
            ("first".to_owned(), first.date()),
            ("last".to_owned(), last.date()),
            ("by_sub_account".to_owned(), by_sub_account.to_string()),
        ],
    }
}

/// The figures of `chosen` by `labels`, for an answer with `bases` bases.
pub fn kilograms(
    chosen: &Chosen,
    labels: &[&Column],
    bases: usize,
    asking: &Asking<'_>,
) -> Statement {
    let tables = asking.tables;
    // Numbers of the first statement. As a parameter, ClickHouse takes only a
    // few thousand of them.
    let epochs: Vec<String> = chosen.epochs.iter().map(u64::to_string).collect();
    let labels: Vec<&str> = labels.iter().map(|column| column.text).collect();
    let sql = tables
        .catalogue()
        .render(KILOGRAMS)
        .replace(
            "{carbon_rows}",
            &format!("{}.{}", tables.database, tables.rows),
        )
        .replace("{epochs}", &epochs.join(","))
        .replace("{labels}", &labels.join(", "));
    let mut months: Vec<Month> = chosen.asked.iter().map(|(_, month)| *month).collect();
    months.sort_unstable();
    months.dedup();
    let months: Vec<String> = months
        .iter()
        .map(|month| format!("'{}'", month.date()))
        .collect();
    let asked = chosen.asked.iter();
    let asked: Vec<String> = asked
        .map(|(basis, month)| format!("('{basis}','{}')", month.date()))
        .collect();
    // Beside the series there is a row for each basis, one for kilograms
    // without a basis and one for the rows read. So one series too many is
    // still seen.
    let most_rows = tables.most_series + bases as u64 + 3;
    Statement {
        sql,
        parameters: vec![
            ("tenant".to_owned(), asking.tenant.to_owned()),
            ("months".to_owned(), format!("[{}]", months.join(","))),
            ("asked".to_owned(), format!("[{}]", asked.join(","))),
            ("row_limit".to_owned(), most_rows.to_string()),
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::question::Times;
    use crate::query::registry::{BILLING_ACCOUNT, PROVIDER, USAGE_MONTH};
    use crate::query::testing::{BOTH_BASES, question, source, times};

    const FOUND: &str = include_str!("../../tests/files/deliveries_found.sql");
    const ADDED: &str = include_str!("../../tests/files/kilograms.sql");

    fn single() -> CarbonTables {
        CarbonTables {
            database: "pulsus".to_owned(),
            cluster: None,
            rows: "carbon_rows".to_owned(),
            most_series: 10_000,
            are_missing: false,
        }
    }

    fn cluster() -> CarbonTables {
        CarbonTables {
            cluster: Some("prod".to_owned()),
            rows: "carbon_rows_dist".to_owned(),
            ..single()
        }
    }

    /// The text for one server as it is for a cluster.
    fn on_cluster(text: &str) -> String {
        let mut text = text.replace(
            "FROM pulsus.carbon_rows\n",
            "FROM pulsus.carbon_rows_dist\n",
        );
        for table in ["publications", "manifests", "imports"] {
            let on_all = format!("clusterAllReplicas('prod', pulsus.carbon_{table})");
            text = text.replace(&format!("pulsus.carbon_{table}"), &on_all);
        }
        text
    }

    fn sent(parameters: &[(String, String)]) -> Vec<(&str, &str)> {
        let pairs = parameters.iter();
        pairs.map(|(name, value)| (&name[..], &value[..])).collect()
    }

    fn of_year() -> Times {
        times("2026-10-01", "2026-12-01", "2026-12-28")
    }

    /// T4.
    #[test]
    fn the_two_texts() {
        let tenant = r"'\{x}";
        let (single, cluster) = (single(), cluster());
        let of = |tables| Asking { tenant, tables };
        let times = of_year();
        let found = deliveries_found(&times, false, &of(&single));
        assert_eq!(found.sql, FOUND.trim_end());
        assert_eq!(
            sent(&found.parameters),
            [
                ("tenant", tenant),
                ("first", "2026-10-01"),
                ("last", "2026-11-01"),
                ("by_sub_account", "false"),
            ]
        );
        let found = deliveries_found(&times, true, &of(&cluster));
        assert_eq!(found.sql, on_cluster(FOUND.trim_end()));
        assert_eq!(found.parameters[3].1, "true");

        // The epochs are 202610 and 202611, and market has the first alone.
        let row = source("gcp", BOTH_BASES, 21)
            .with(tenant, &[202_610], BOTH_BASES)
            .with(tenant, &[202_611], &["location"]);
        let question = question(&times, &[row]);
        let chosen = question.chosen();
        let all = [&PROVIDER, &BILLING_ACCOUNT, &USAGE_MONTH];
        let bases = question.bases.len();
        let added = kilograms(&chosen, &all, bases, &of(&single));
        let expected = ADDED.trim_end().replace("'7,12'", "'202610,202611'");
        assert_eq!(added.sql, expected);
        let parameters = [
            ("tenant", tenant),
            ("months", "['2026-10-01','2026-11-01']"),
            (
                "asked",
                "[('location','2026-10-01'),('location','2026-11-01'),('market','2026-10-01')]",
            ),
            ("row_limit", "10005"),
        ];
        assert_eq!(sent(&added.parameters), parameters);
        let without = kilograms(&chosen, &[], bases, &of(&cluster));
        let three = "[provider, billing_account_id, formatDateTime(usage_month, '%Y-%m')]";
        assert!(expected.contains(three));
        assert_eq!(without.sql, on_cluster(&expected.replace(three, "[]")));
        assert_eq!(sent(&without.parameters), parameters);
    }
}
