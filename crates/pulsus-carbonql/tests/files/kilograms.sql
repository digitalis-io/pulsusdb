WITH counted AS (
SELECT DISTINCT epoch, provider, billing_account_id, usage_month, bases, batches, row_count, method_version
FROM pulsus.carbon_publications
WHERE tenant_id = {tenant:String} AND epoch IN (SELECT toUInt64(arrayJoin(splitByChar(',', '7,12'))))
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0),
toDecimal256(0, 12) AS no_kg, CAST(map() AS Map(String, Decimal(76, 12))) AS none_differ
SELECT whole, basis, CAST(if(whole = 1, [], [provider, billing_account_id, formatDateTime(usage_month, '%Y-%m')]) AS Array(String)) AS labels, toString(sum(kg)) AS total_kg, arraySort(groupUniqArrayIf(toYYYYMM(usage_month), figures > 0)) AS months,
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
    FROM pulsus.carbon_rows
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
LIMIT {row_limit:UInt64}
