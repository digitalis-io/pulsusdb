SELECT labels, if(missing = 0, [(toUInt64(0), assumeNotNull(toString(total)))], []) AS points, if(missing > 0, toUInt64(0), NULL) AS first_lacking
FROM (SELECT [ifNull(BillingCurrency, ''), ifNull(BillingCurrency, ''), transform((toUnixTimestamp(BillingPeriodStart), toUnixTimestamp(assumeNotNull(BillingPeriodEnd))), {periods:Array(Tuple(UInt32, UInt32))}, {months:Array(String)}, '')] AS labels, sum(toDecimal256(BilledCost, 12)) AS total, countIf(isNull(BilledCost)) AS missing
      FROM pulsus.focus_rows_CostAndUsage
      WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN (SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM (SELECT any(source_id) AS source_id, argMax(batches, epoch) AS newest_batches
      FROM pulsus.cost_publications
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND billed_from < {until:DateTime('UTC')} AND billed_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0)
        AND BillingPeriodStart >= {from:DateTime('UTC')} AND BillingPeriodStart < {until:DateTime('UTC')}
        AND (toUnixTimestamp(BillingPeriodStart), toUnixTimestamp(assumeNotNull(BillingPeriodEnd))) IN ({periods:Array(Tuple(UInt32, UInt32))})
      GROUP BY labels)
LIMIT {series_limit:UInt64}
