SELECT RegionId, BillingCurrency, 'billed' AS cost_source,
       toFloat64(sum(EffectiveCost * if(ChargePeriodEnd = ChargePeriodStart, toDecimal64(1, 0),
           toDecimal64(dateDiff('second', greatest(ChargePeriodStart, toDateTime('2026-06-01 00:00:00','UTC')), least(ChargePeriodEnd, toDateTime('2026-07-01 00:00:00','UTC'))), 0))
           / if(ChargePeriodEnd = ChargePeriodStart, toDecimal64(1, 0), toDecimal64(dateDiff('second', ChargePeriodStart, ChargePeriodEnd), 0)))) AS value
FROM cost_usage
WHERE org_id = 't7' AND cost_source = 'billed' AND (source_provider, BillingAccountId, BillingPeriodStart, delivery_id) IN (SELECT source_provider, BillingAccountId, BillingPeriodStart, delivery_id FROM cost_current FINAL WHERE org_id = 't7' AND current = 1) AND ServiceName = 'Virtual Machines'
  AND ChargePeriodStart < toDateTime('2026-07-01 00:00:00','UTC')
  AND (ChargePeriodEnd > toDateTime('2026-06-01 00:00:00','UTC') OR (ChargePeriodEnd = ChargePeriodStart AND ChargePeriodStart >= toDateTime('2026-06-01 00:00:00','UTC')))
GROUP BY RegionId, BillingCurrency
ORDER BY RegionId
