SELECT source_id, manifest, published, begun, reported, reads
FROM (SELECT source_id, argMax(content, mapping_version) AS manifest
 FROM pulsus.carbon_manifests WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests
LEFT JOIN (
SELECT source_id, groupArray((provider, billing_account_id, first_month, all_bases, months, named)) AS published
FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, toYYYYMM(min(usage_month)) AS first_month, groupUniqArrayArray(newest.2) AS all_bases,
  groupArrayIf((toYYYYMM(usage_month), newest.1, newest.2, newest.3), usage_month BETWEEN {first:Date} AND {last:Date}) AS months,
  arraySort(groupUniqArrayArray(newest.3)) AS named
 FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, usage_month, argMax((epoch, bases, if({by_sub_account:Bool}, sub_accounts, [])), epoch) AS newest
  FROM pulsus.carbon_publications
  WHERE tenant_id = {tenant:String} AND outcome = 'delivered'
  GROUP BY provider, billing_account_id, usage_month)
 GROUP BY provider, billing_account_id)
GROUP BY source_id) AS publications USING (source_id)
LEFT JOIN (
SELECT source_id, groupArray((account, month, read_at)) AS begun
FROM (WITH toUInt32(replaceOne(JSONExtractString(content, 'scope', 2), '-', '')) AS named_month
 SELECT source_id, JSONExtractString(content, 'scope', 1) AS account, if(named_month BETWEEN toYYYYMM({first:Date}) AND toYYYYMM({last:Date}), named_month, 0) AS month,
  toUnixTimestamp64Milli(max(parseDateTime64BestEffortOrZero(JSONExtractString(content, 'read_at'), 3, 'UTC'))) AS read_at
 FROM pulsus.carbon_imports
 WHERE tenant_id = {tenant:String} AND NOT validate_only AND quarantine_reason = ''
 GROUP BY source_id, account, month)
GROUP BY source_id) AS imports USING (source_id)
LEFT JOIN (
SELECT source_id, groupUniqArray((provider, billing_account_id)) AS reported
FROM pulsus.carbon_publications
WHERE tenant_id = {tenant:String} AND outcome NOT IN ('', 'delivered', 'unchanged')
GROUP BY source_id) AS reports USING (source_id)
LEFT JOIN (
SELECT last_read.6 AS source_id, groupArray((provider, billing_account_id, month, last_read.4, last_read.5, toUnixTimestamp64Milli(last_read.1), toUnixTimestamp64Milli(since))) AS reads
FROM (SELECT provider, billing_account_id, toYYYYMM(usage_month) AS month,
  arraySort(groupUniqArray((read_at, outcome IN ('delivered', 'unchanged'), epoch, outcome, reason, source_id))) AS seen,
  seen[-1] AS last_read, seen[arrayLastIndex(one -> one.4 != last_read.4, seen) + 1].1 AS since
 FROM pulsus.carbon_publications
 WHERE tenant_id = {tenant:String} AND outcome != '' AND usage_month BETWEEN {first:Date} AND {last:Date}
 GROUP BY provider, billing_account_id, month)
WHERE NOT last_read.2
GROUP BY source_id) AS records USING (source_id)
ORDER BY source_id
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0
