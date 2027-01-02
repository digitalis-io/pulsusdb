WITH point >= {reported_from_other:UInt32} AND point < {reported_until_other:UInt32} AS is_reported
SELECT labels, groupArrayIf((point, assumeNotNull(toString(amount))), missing = 0 AND is_reported) AS points, minOrNullIf(point, missing > 0 AND is_reported) AS first_lacking
FROM (SELECT labels, arrayJoin(range(first_point, last_point + 1)) AS point, sum(part_amount) AS amount, sum(part_missing) AS missing
      FROM (WITH toUnixTimestamp(ChargePeriodStart) * 1000 AS start_ms,
                 raw -> multiIf(startsWith(raw, '"'), JSONExtractString(concat('[', raw, ']'), 1), raw = 'null' OR substring(raw, 1, 1) IN ('{', '['), '', raw) AS tag_value,
                 raw -> multiIf(raw IN ('', 'null', '""'), '', startsWith(raw, '"'), 'string', raw IN ('true', 'false'), 'bool', startsWith(raw, '{'), 'object', startsWith(raw, '['), 'array', 'number') AS tag_type,
                 raw -> multiIf(isNull(Tags), 'unknown', raw = '', 'absent', raw = 'null', 'null', raw = '""', 'empty', 'value') AS tag_state,
                 key -> translate(key, 'ABCDEFGHIJKLMNOPQRSTUVWXYZ !"#$%&\'()*+,-./:;<=>?@[\\]^`{|}~', 'abcdefghijklmnopqrstuvwxyz________________________________') AS fold,
                 arrayFirst(text -> text != '', arrayMap(tag -> tag_value(tag.2), arraySort(arrayFilter(tag -> fold(tag.1) = {plain_0:String}, JSONExtractKeysAndValuesRaw(ifNull(Tags, '')))))) AS plain_text_0,
                 if(plain_text_0 = '', '(untagged)', plain_text_0) AS plain_0
            SELECT [plain_0, ifNull(BillingCurrency, ''), ifNull(BillingCurrency, '')] AS labels,
                   toUInt32(if(start_ms < {first_end:Int64}, 0, intDiv(start_ms - {first_end:Int64}, {step:Int64}) + 1)) AS first_point,
                   toUInt32(least({last:Int64}, intDiv(start_ms + {range:Int64} - {first_end:Int64}, {step:Int64}))) AS last_point,
                   sum(toDecimal256(EffectiveCost, 12)) AS part_amount, countIf(isNull(EffectiveCost)) AS part_missing
            FROM pulsus.focus_rows_CostAndUsage
            WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN (SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM (SELECT any(source_id) AS source_id, argMax(batches, epoch) AS newest_batches
      FROM pulsus.cost_publications
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND charged_from < {until:DateTime('UTC')} AND charged_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0)
              AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}
            GROUP BY labels, first_point, last_point)
      GROUP BY labels, point)
GROUP BY labels
LIMIT {series_limit:UInt64}
