SELECT entry
FROM (WITH key -> translate(key, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ !"#$%&\'()*+,-./:;<=>?@[\\]^`{|}~', 'abcdefghijklmnopqrstuvwxyz________________________________') AS fold,
                 key -> if(match(fold(key), '^[a-z][a-z0-9_]*$') AND fold(key) NOT IN ('provider', 'billing_account', 'sub_account', 'sub_account_name', 'region', 'service_category', 'cloud_service', 'charge_category', 'resource_id', 'zone', 'resource_type', 'charge_class', 'service_subcategory', 'host_provider', 'invoice_issuer', 'sku_id', 'sku_price_id', 'commitment_discount_id', 'commitment_discount_status', 'commitment_discount_type', 'currency', 'billing_currency', 'cost_basis', 'cost_origin', 'cost_kind', 'billing_month', 'billing_period_start', 'charge_month', 'charge_period_start', 'charge_period_end'), fold(key), concat('tag:', key)) AS label_of
            SELECT arrayFilter(pair -> pair.2 != '', [(1, arrayJoin(arrayMap(key -> label_of(key), arrayFilter(key -> key != '', JSONExtractKeys(ifNull(Tags, ''))))))]) AS entry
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
