INSERT INTO cost_usage (org_id, source_provider, focus_version, delivery_id, cost_source, BilledCost, EffectiveCost, ListCost, ContractedCost, BillingAccountId, BillingCurrency, BillingPeriodStart, BillingPeriodEnd, ChargeCategory, ChargePeriodStart, ChargePeriodEnd, ResourceId, ResourceName, ServiceName, ServiceProviderName, RegionId, alloc_labels)
SELECT '', 'P', '1.2', 'dev1', cs.1, c, c, c, c, 'acct-0', 'USD', toDateTime('2026-12-01 00:00:00','UTC'), toDateTime('2027-01-01 00:00:00','UTC'), 'Usage',
       t, t + 3600, concat('vm-node-', toString(n)), concat('node-', toString(n)), 'Compute', 'P', 'region-1', cs.2
FROM (
  SELECT n, toDateTime(1796302800, 'UTC') - 3600 * (h + 1) AS t, toDecimal128(0.5 + n / 10, 12) AS nodecost,
         arrayJoin(arrayConcat([('billed', map(), toDecimal128(1, 12))],
            arrayMap(p -> ('allocated', map('node', concat('node-', toString(n)), 'namespace', ['checkout','search','payments','catalog','auth'][1 + (n*10+p) % 5],
                                            'workload', concat(['checkout','search','payments','catalog','auth'][1 + (n*10+p) % 5], '-wl'),
                                            'pod', concat(['checkout','search','payments','catalog','auth'][1 + (n*10+p) % 5], '-', toString(n), '-', toString(p))), toDecimal128(0.08, 12)), range(10)),
            [('allocated', map('node', concat('node-', toString(n)), 'namespace', '', 'workload', 'idle', 'pod', ''), toDecimal128(0.2, 12))])) AS x,
         (x.1, x.2) AS cs, nodecost * x.3 AS c
  FROM (SELECT number AS n FROM numbers(6)) AS a CROSS JOIN (SELECT number AS h FROM numbers(48)) AS b
)
