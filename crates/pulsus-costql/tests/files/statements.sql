-- stmt: source_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((sha256, content, registered_at)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_sources}
WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}

-- stmt: manifest_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((sha256, content, registered_at)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_manifests}
WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} AND mapping_version = {mapping_version:UInt64}

-- stmt: import_attempts
SELECT attempt, import, import_claims, import_holders, steps, steps_claims, steps_holders, {servers} AS servers
FROM (SELECT attempt, any((source_id, content_hash, content, quarantine_reason, registered, created_at)) AS import,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt) AS imports
LEFT JOIN (SELECT attempt, arraySort(groupArray((step_number, outcome, faults, recorded_at))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT attempt, step_number, any(outcome) AS outcome, any(failures) AS faults, any(happened_at) AS recorded_at,
                        uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_import_steps}
                 WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt, step_number)
           GROUP BY attempt) AS step_rows
    USING (attempt)
ORDER BY attempt

-- stmt: parts_held
SELECT part, any((row_count, batch_id, summary, faults, faults_total)) AS held,
       uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_import_parts}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32}
GROUP BY part
ORDER BY part

-- stmt: part_digests
SELECT first_row, digests
FROM {table:cost_import_digests}
WHERE tenant_id = {tenant:String} AND batch_id = {batch:UUID}
ORDER BY first_row
SETTINGS max_threads = 1, max_block_size = 1

-- stmt: manifest_newest
SELECT registration, source_claims, source_holders, versions, newest, newest_content, registered, manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT any(content) AS registration, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}) AS source
CROSS JOIN (SELECT count() AS versions, max(mapping_version) AS newest, argMax(content, mapping_version) AS newest_content,
                   countIf(mapping_version = {mapping_version:UInt64}) > 0 AS registered,
                   anyIf(content, mapping_version = {mapping_version:UInt64}) AS manifest, max(claims) AS manifest_claims, min(holders) AS manifest_holders
            FROM (SELECT mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                  FROM {all_servers:cost_manifests}
                  WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} GROUP BY mapping_version)) AS manifests

-- stmt: import_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((content_hash, content, quarantine_reason, created_at)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_imports}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32}

-- stmt: step_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((outcome, failures, happened_at)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_import_steps}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32} AND step_number = {step_number:UInt32}

-- stmt: part_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((sha256, row_count, faults_total)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_import_parts}
WHERE tenant_id = {tenant:String} AND identity = {identity:String} AND attempt = {attempt:UInt32} AND part = {part:UInt64}

-- stmt: source_list
SELECT source_id, standing, source_claims, source_holders, mapping_versions, newest_manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT source_id, any((content, registered_at)) AS standing, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, arraySort(groupArray(mapping_version)) AS mapping_versions, argMax(content, mapping_version) AS newest_manifest,
                  max(claims) AS manifest_claims, min(holders) AS manifest_holders
           FROM (SELECT source_id, mapping_version, any(content) AS content, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id, mapping_version)
           GROUP BY source_id) AS versions
    USING (source_id)
ORDER BY source_id

-- stmt: newest_imports
WITH newest AS (SELECT source_id, max((created_at, identity, attempt)) AS place
                FROM {all_servers:cost_imports} WHERE tenant_id = {tenant:String} AND NOT validate_only GROUP BY source_id)
SELECT source_id, place, quarantine_reason, import_claims, import_holders, steps, steps_claims, steps_holders, {servers} AS servers
FROM (SELECT source_id, identity, attempt, (any(created_at), identity, attempt) AS place, any(quarantine_reason) AS quarantine_reason,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)
      GROUP BY source_id, identity, attempt) AS imports
LEFT JOIN (SELECT identity, attempt, arraySort(groupArray((step_number, outcome))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT identity, attempt, step_number, any(outcome) AS outcome, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_import_steps}
                 WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)
                 GROUP BY identity, attempt, step_number)
           GROUP BY identity, attempt) AS step_rows
    USING (identity, attempt)
ORDER BY source_id

-- stmt: newest_epoch
SELECT max(newest) AS epoch, max(latest) AS newest_published_at, arrayReverseSort(groupUniqArrayArray(of_scope)) AS scope_epochs,
       toUInt64(multiIf(epoch = 0, 0, max(held) > epoch, 2, 1)) AS claims, countEqual(groupArray(held), epoch) AS holders, {servers} AS servers
FROM (SELECT hostName() AS host, max(epoch) AS newest, max(published_at) AS latest, count() AS held,
             groupArrayIf(epoch, scope_key = {scope_key:UInt128} AND identity != '') AS of_scope
      FROM {all_servers:cost_publications}
      WHERE tenant_id = {tenant:String}
      GROUP BY host)

-- stmt: scope_publications
SELECT epoch, any((identity, attempt, mapping_version, sequence, arrived_at, charged_from, charged_until, billed_from, billed_until)) AS publication,
       uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_publications}
WHERE tenant_id = {tenant:String} AND scope_key = {scope_key:UInt128}
GROUP BY epoch
ORDER BY epoch DESC

-- stmt: publication_standing
SELECT uniqExact(claim_id) AS claims, min(claim_id) AS standing_claim, any((identity, attempt, sequence, published_at)) AS standing,
       uniqExact(hostName()) AS holders, {servers} AS servers
FROM {all_servers:cost_publications}
WHERE tenant_id = {tenant:String} AND epoch = {epoch:UInt64}

-- stmt: lines_held
SELECT shard, min(held) AS fewest, max(held) AS most, min(first_charge) AS charged_from, max(last_charge) AS charged_until,
       min(first_bill) AS billed_from, max(last_bill) AS billed_until,
       arraySort(groupUniqArrayArray(host_bills)) AS bills
FROM (SELECT shard, host, sum(line_count) AS held, min(charge_start) AS first_charge, max(charge_end) AS last_charge,
             min(bill_start) AS first_bill, max(bill_end) AS last_bill,
             groupUniqArrayArray(line_bills) AS host_bills
      FROM (SELECT {shard} AS shard, hostName() AS host, toUInt64(0) AS line_count,
                   toDateTime(4294967295, 'UTC') AS charge_start, toDateTime(0, 'UTC') AS charge_end,
                   toDateTime(4294967295, 'UTC') AS bill_start, toDateTime(0, 'UTC') AS bill_end,
                   CAST([], 'Array(Tuple(String, DateTime(\'UTC\'), DateTime(\'UTC\')))') AS line_bills FROM {every_server}
            UNION ALL
            SELECT {shard} AS shard, hostName() AS host, count() AS line_count,
                   min(ChargePeriodStart) AS charge_start,
                   max(greatest(ifNull(ChargePeriodEnd, ChargePeriodStart), ChargePeriodStart + 1)) AS charge_end,
                   min(BillingPeriodStart) AS bill_start,
                   max(greatest(ifNull(BillingPeriodEnd, BillingPeriodStart), BillingPeriodStart + 1)) AS bill_end,
                   groupUniqArray((ifNull(BillingAccountId, ''), BillingPeriodStart, assumeNotNull(BillingPeriodEnd))) AS line_bills
            FROM {all_servers:focus_rows_CostAndUsage}
            WHERE tenant_id = {tenant:String} AND source_id = {source_id:String} AND batch_id IN {batches:Array(UUID)}
            GROUP BY shard, host)
      GROUP BY shard, host)
GROUP BY shard
ORDER BY shard

-- stmt: source_publications
WITH newest AS (SELECT source_id, max((created_at, identity, attempt)) AS place
                FROM {all_servers:cost_imports} WHERE tenant_id = {tenant:String} AND NOT validate_only GROUP BY source_id),
     last AS (SELECT max(epoch) AS last_epoch FROM {all_servers:cost_publications} WHERE tenant_id = {tenant:String} AND identity != '' GROUP BY source_id)
SELECT source_id, last_epoch, last_publication_at, place, published_epoch, published_import, publication_claims, publication_holders, {servers} AS servers
FROM (SELECT source_id, max(epoch) AS last_epoch, max(published) AS last_publication_at,
             maxIf(epoch, is_newest) AS published_epoch, anyIf(import, is_newest) AS published_import,
             max(claims) AS publication_claims, min(holders) AS publication_holders
      FROM (SELECT source_id, epoch, any(published_at) AS published, any((identity, attempt)) AS import, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders,
                   max((identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest)) AS is_newest
            FROM {all_servers:cost_publications}
            WHERE tenant_id = {tenant:String}
              AND (epoch GLOBAL IN (SELECT last_epoch FROM last) OR (identity, attempt) GLOBAL IN (SELECT place.2, place.3 FROM newest))
            GROUP BY source_id, epoch)
      GROUP BY source_id) AS publications
LEFT JOIN newest USING (source_id)
ORDER BY source_id

-- stmt: sources_reported
WITH arrayFilter(account -> 1{accounts}, JSONExtract(registration, 'account_scope', 'Array(String)')) AS accounts,
     if(for_all, 1, length(accounts)) AS wanted,
     arrayFilter((day, same_day) -> day = same_day, deliveries, arrayResize(arraySlice(deliveries, wanted), length(deliveries), 0)) AS days,
     arrayFirstIndex((day, place) -> day != days[1] + (place - 1) * 86400, days, arrayEnumerate(days)) AS gap_place
SELECT source_id, registration, manifest, last_epoch, known_until,
       if(empty(days), 0, days[1]) AS first_reported,
       if(empty(days), 0, toUInt32(days[if(gap_place = 0, length(days) + 1, gap_place) - 1] + 86400)) AS reported_to,
       if(gap_place = 0, 0, days[gap_place]) AS next_reported,
       kept_from, if(has(caught_up, ''), [], arraySort(arrayExcept(accounts, caught_up))) AS awaited, slowest
FROM (SELECT source_id, any(content) AS registration FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS sources
LEFT JOIN (SELECT source_id, argMax(content, mapping_version) AS manifest FROM {all_servers:cost_manifests} WHERE tenant_id = {tenant:String} GROUP BY source_id) AS manifests USING (source_id)
LEFT JOIN (
    SELECT source_id, max(newest_epoch) AS last_epoch, minIf(known, asked) AS known_until, max(account = '') AS for_all, groupArrayIf(account, caught) AS caught_up,
           arraySort(arrayFlatten(groupArrayIf(account_days, asked))) AS deliveries,
           if(maxIf(known, asked) = known_until, [], arraySort(arrayMap(feed -> feed.1, arrayFilter(feed -> feed.2 = known_until, groupArrayIf((account, known), asked))))) AS slowest
    FROM (SELECT source_id, reported_account AS account, account = '' OR (1{accounts}) AS asked, max(epoch) AS newest_epoch, max(caught_up) AS caught, toUnixTimestamp(max(publications.known_until)) AS known,
                 arrayIntersect(groupUniqArrayIf(toUnixTimestamp(day_begun), toUnixTimestamp(day_begun) != 0),
                                groupUniqArrayIf(toUnixTimestamp(day_ended), toUnixTimestamp(day_ended) != 0)) AS account_days
          FROM {all_servers:cost_publications} AS publications
          WHERE tenant_id = {tenant:String} AND dataset = {dataset:String}
          GROUP BY source_id, account) AS feeds
    GROUP BY source_id) AS reports USING (source_id)
CROSS JOIN (SELECT toUnixTimestamp(toDateTime(toStartOfMonth(now('UTC')), 'UTC') - toIntervalMonth(toUInt32(extract(comment, 'cost_retention_months=([0-9]+)')) - 1)) AS kept_from
            FROM system.tables WHERE database = {database:String} AND name = 'cost_sources') AS kept
WHERE 1{patterns}
ORDER BY source_id
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0

-- stmt: published_batches
SELECT source_id, arrayJoin(newest_batches) AS batch_id
FROM (SELECT any(source_id) AS source_id, argMax(batches, epoch) AS newest_batches
      FROM {all_servers:cost_publications}
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND {dates}_from < {until:DateTime('UTC')} AND {dates}_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0

-- stmt: bills_reported
SELECT source_id, bill.1 AS account, toUnixTimestamp(bill.2) AS starts, toUnixTimestamp(bill.3) AS ends
FROM (SELECT any(source_id) AS source_id, argMax(bills, epoch) AS newest_bills
      FROM {all_servers:cost_publications}
      WHERE tenant_id = {tenant:String} AND dataset = {dataset:String} AND epoch <= {epoch:UInt64}
        AND billed_from < {until:DateTime('UTC')} AND billed_until > {from:DateTime('UTC')}
      GROUP BY scope_key)
ARRAY JOIN newest_bills AS bill
WHERE starts < toUnixTimestamp({until:DateTime('UTC')}) AND ends > toUnixTimestamp({from:DateTime('UTC')})
GROUP BY source_id, bill
ORDER BY source_id, bill
SETTINGS skip_unavailable_shards = 1, max_replica_delay_for_distributed_queries = 0

-- stmt: billed
SELECT BillingCurrency, sum(BilledCost) AS billed, count() AS line_count
FROM {lines}
WHERE tenant_id = {tenant:String} AND (source_id, batch_id) GLOBAL IN ({published_batches:charged})
  AND ChargePeriodStart >= {from:DateTime('UTC')} AND ChargePeriodStart < {until:DateTime('UTC')}
GROUP BY BillingCurrency
ORDER BY BillingCurrency

-- stmt: unfinished_removals
SELECT count() AS unfinished, max(latest_fail_reason) AS reason
FROM {all_servers_system:mutations}
WHERE database = {database:String} AND table = {line_table_name:String} AND NOT is_done

-- part: stored_batches
SELECT DISTINCT tenant_id, source_id, batch_id FROM {lines}
 WHERE tenant_id >= {after_tenant:String} AND (tenant_id > {after_tenant:String}
       OR source_id >= {after_source:String} AND (source_id > {after_source:String} OR batch_id > {after_batch:UUID}))
 ORDER BY tenant_id, source_id, batch_id LIMIT {page:UInt64}

-- stmt: judged_batches
WITH
    (SELECT toUInt32(extract(comment, '{language}_revision_retention_days=([0-9]+)'))
      FROM system.tables WHERE database = {database:String} AND name = '{language}_sources') AS kept_days,
    least(now64(3, 'UTC'), {now:DateTime64(3, 'UTC')}) - INTERVAL 1 DAY AS settled,
    (SELECT groupArray((tenant_id, source_id, batch_id))
      FROM ({stored_batches})) AS next_batches,
    (SELECT groupArray(hostName()) FROM {every_server}) AS servers,
    page AS (SELECT arrayJoin(next_batches) AS stored, stored.1 AS tenant_id, stored.2 AS source_id, stored.3 AS batch_id),
    own AS (SELECT DISTINCT tenant_id, {scope}, epoch, batch_id FROM {all_servers:{language}_publications} ARRAY JOIN batches AS batch_id
      WHERE (tenant_id, batch_id) GLOBAL IN (SELECT tenant_id, batch_id FROM page)),
    following AS (SELECT tenant_id, batch_id, min(later.epoch) AS next_epoch
        FROM (SELECT tenant_id, {scope}, epoch FROM {all_servers:{language}_publications}
        WHERE (tenant_id, {scope}) GLOBAL IN (SELECT tenant_id, {scope} FROM own)) AS later
        INNER JOIN own USING (tenant_id, {scope})
        WHERE later.epoch > own.epoch GROUP BY tenant_id, batch_id),
    settled_epochs AS (SELECT tenant_id, epoch AS next_epoch, true AS is_settled, arrayFilter(server -> NOT has(groupUniqArray(hostName()), server), servers) AS lacking
        FROM {all_servers:{language}_publications}
        WHERE (tenant_id, epoch) GLOBAL IN (SELECT tenant_id, next_epoch FROM following)
        GROUP BY tenant_id, epoch HAVING max(published_at) <= settled - toIntervalDay(kept_days)),
    bills AS (SELECT tenant_id, batch_id, epoch, is_settled AND empty(lacking) AS is_over, lacking
      FROM (SELECT own.tenant_id AS tenant_id, own.batch_id AS batch_id, own.epoch AS epoch, next_epoch FROM own LEFT JOIN following USING (tenant_id, batch_id)) AS bills_read
      LEFT JOIN settled_epochs USING (tenant_id, next_epoch)),
    held AS (SELECT DISTINCT tenant_id, identity, attempt, batch_id FROM {all_servers:{language}_import_parts}
      WHERE (tenant_id, batch_id) GLOBAL IN (SELECT tenant_id, batch_id FROM page)),
    ended AS (SELECT tenant_id, identity, attempt
      FROM (SELECT tenant_id, identity, attempt, min(created_at) AS opened_at FROM {all_servers:{language}_imports}
        WHERE (tenant_id, identity, attempt) GLOBAL IN (SELECT tenant_id, identity, attempt FROM held) GROUP BY tenant_id, identity, attempt) AS imports
      LEFT JOIN (SELECT tenant_id, identity, attempt, count() AS steps, minIf(happened_at, outcome IN {ends:Array(String)}) AS ended_at
        FROM {all_servers:{language}_import_steps}
        WHERE (tenant_id, identity, attempt) GLOBAL IN (SELECT tenant_id, identity, attempt FROM held) GROUP BY tenant_id, identity, attempt) AS taken
        USING (tenant_id, identity, attempt)
      WHERE if(steps = 0, opened_at + toIntervalMillisecond({open_for:UInt64}), if(ended_at > 0, ended_at, settled + INTERVAL 1 DAY)) <= settled),
    judged AS (SELECT tenant_id, batch_id, max(is_bill) AS is_published, maxIf(is_over, is_bill) AS is_replaced, maxIf(is_over, NOT is_bill) AS has_ended, count() AS named, groupUniqArrayArray(lacking) AS lacking, max(epoch) AS epoch
      FROM (SELECT tenant_id, batch_id, true AS is_bill, is_over, lacking, epoch FROM bills
        UNION ALL SELECT tenant_id, batch_id, false, (tenant_id, identity, attempt) IN ended, [], 0 FROM held)
      GROUP BY tenant_id, batch_id)
SELECT tenant_id, source_id, batch_id,
      multiIf(is_published, multiIf(is_replaced, 'replaced', notEmpty(lacking), 'waiting', ''), named > 0, if(has_ended, 'never_published', ''),
      UUIDv7ToDateTime(batch_id) <= settled, 'abandoned', '') AS why, lacking, epoch
FROM page
LEFT JOIN judged USING (tenant_id, batch_id)
ORDER BY tenant_id, source_id, batch_id
SETTINGS max_threads = 2, max_memory_usage = 4294967296

-- stmt: end_of_page
SELECT count() AS batches, max((tenant_id, source_id, batch_id)) AS last
FROM ({stored_batches})

-- stmt: remove_lines
ALTER TABLE {line_table}{on_cluster} DELETE WHERE (tenant_id, batch_id) IN {removed:Array(Tuple(String, UUID))}
