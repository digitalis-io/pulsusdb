WITH point >= {reported_from_other:UInt32} AND point < {reported_until_other:UInt32} AS is_reported
SELECT labels, groupArrayIf((point, assumeNotNull(toString(amount))), missing = 0 AND is_reported) AS points, minOrNullIf(point, missing > 0 AND is_reported) AS first_lacking
FROM (SELECT labels, arrayJoin(range(first_point, last_point + 1)) AS point, sum(part_amount) AS amount, sum(part_missing) AS missing
      FROM (WITH toUnixTimestamp(ChargePeriodStart) * 1000 AS start_ms,
                 (SELECT substring(any(secret), 1 + throwIf(count() = 0, 'no masking secret')) FROM pulsus.masking_secrets WHERE tenant_id = {tenant:String}) AS masking_secret,
                 text -> if(position(text, '@') = 0 AND position(text, '+') = 0, text, arrayStringConcat(arrayMap(
                     (before, found) -> concat(before, if(found = '', '', concat('[masked:', substring(hex(SHA256(concat(masking_secret, found))), 1, 16), ']'))),
                     splitByRegexp('(?:[A-Za-z0-9._%+\'-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)|(?:\\+[0-9](?:[ .()-]{0,2}[0-9]){7,14}(?:@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)?)', text), arrayPushBack(extractAll(text, concat('(', '(?:[A-Za-z0-9._%+\'-]+@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)|(?:\\+[0-9](?:[ .()-]{0,2}[0-9]){7,14}(?:@[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)?)', ')')), '')))) AS mask,
                 raw -> multiIf(startsWith(raw, '"'), mask(JSONExtractString(concat('[', raw, ']'), 1)), raw = 'null' OR substring(raw, 1, 1) IN ('{', '['), '', raw) AS tag_value,
                 raw -> multiIf(raw IN ('', 'null', '""'), '', startsWith(raw, '"'), 'string', raw IN ('true', 'false'), 'bool', startsWith(raw, '{'), 'object', startsWith(raw, '['), 'array', 'number') AS tag_type,
                 raw -> multiIf(isNull(Tags), 'unknown', raw = '', 'absent', raw = 'null', 'null', raw = '""', 'empty', 'value') AS tag_state,
                 JSONExtractRaw(ifNull(Tags, ''), {tag_0:String}) AS tag_0
            SELECT [tag_value(tag_0), tag_type(tag_0), tag_state(tag_0), ifNull(BillingCurrency, ''), ifNull(BillingCurrency, '')] AS labels,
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
