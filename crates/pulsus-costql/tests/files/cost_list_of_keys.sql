SELECT entry
FROM (SELECT arrayFilter(pair -> pair.2 != '', [(1, arrayJoin(JSONExtractKeys(ifNull(Tags, ''))))]) AS entry
      FROM pulsus.focus_rows_CostAndUsage
      WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN (SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM (SELECT any(source_id) AS source_id, argMax(batches, epoch) AS newest_batches
      FROM pulsus.cost_publications
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND charged_from < {until:DateTime('UTC')} AND charged_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0)
        AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}
      GROUP BY entry)
WHERE notEmpty(entry)
ORDER BY entry
LIMIT {list_limit:UInt64}
