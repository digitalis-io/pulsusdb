SELECT source_id, manifest, published, begun
FROM (SELECT source_id, argMax(content, mapping_version) AS manifest
 FROM pulsus.carbon_manifests WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests
LEFT JOIN (
SELECT source_id, groupArray((provider, billing_account_id, first_month, all_bases, months)) AS published
FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, toYYYYMM(min(usage_month)) AS first_month, groupUniqArrayArray(newest.2) AS all_bases,
  groupArrayIf((toYYYYMM(usage_month), newest.1, newest.2), usage_month BETWEEN {first:Date} AND {last:Date}) AS months
 FROM (SELECT any(source_id) AS source_id, provider, billing_account_id, usage_month, argMax((epoch, bases), epoch) AS newest
  FROM pulsus.carbon_publications
  WHERE tenant_id = {tenant:String} AND usage_month > '1970-01-01'
  GROUP BY provider, billing_account_id, usage_month)
 GROUP BY provider, billing_account_id)
GROUP BY source_id) AS publications USING (source_id)
LEFT JOIN (
WITH toUInt32(replaceOne(JSONExtractString(content, 'scope', 2), '-', '')) AS month
SELECT source_id, groupUniqArray((JSONExtractString(content, 'scope', 1), if(month BETWEEN toYYYYMM({first:Date}) AND toYYYYMM({last:Date}), month, 0))) AS begun
FROM pulsus.carbon_imports
WHERE tenant_id = {tenant:String} AND NOT validate_only AND quarantine_reason = ''
GROUP BY source_id) AS imports USING (source_id)
ORDER BY source_id
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0
