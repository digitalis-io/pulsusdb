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
FROM (SELECT attempt, any((source_id, content_hash, content, quarantine_reason, account_scope, created_at)) AS import,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt) AS imports
LEFT JOIN (SELECT attempt, arraySort(groupArray((step_number, outcome, faults))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT attempt, step_number, any(outcome) AS outcome, any(failures) AS faults,
                        uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_import_steps}
                 WHERE tenant_id = {tenant:String} AND identity = {identity:String} GROUP BY attempt, step_number)
           GROUP BY attempt) AS step_rows
    USING (attempt)
ORDER BY attempt

-- stmt: parts_held
SELECT part, any((row_count, batch_id, totals, faults, faults_total)) AS held,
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
SELECT registration, source_claims, source_holders, versions, newest, registered, manifest, manifest_claims, manifest_holders, {servers} AS servers
FROM (SELECT any(content) AS registration, uniqExact(claim_id) AS source_claims, uniqExact(hostName()) AS source_holders
      FROM {all_servers:cost_sources} WHERE tenant_id = {tenant:String} AND source_id = {source_id:String}) AS source
CROSS JOIN (SELECT count() AS versions, max(mapping_version) AS newest, countIf(mapping_version = {mapping_version:UInt64}) > 0 AS registered,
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
WITH newest AS (SELECT argMax((identity, attempt), (created_at, identity, attempt)) AS newest_key
                FROM {all_servers:cost_imports} WHERE tenant_id = {tenant:String} AND NOT validate_only GROUP BY source_id)
SELECT source_id, place, quarantine_reason, import_claims, import_holders, steps, steps_claims, steps_holders, {servers} AS servers
FROM (SELECT source_id, identity, attempt, (any(created_at), identity, attempt) AS place, any(quarantine_reason) AS quarantine_reason,
             uniqExact(claim_id) AS import_claims, uniqExact(hostName()) AS import_holders
      FROM {all_servers:cost_imports}
      WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT newest_key.1, newest_key.2 FROM newest)
      GROUP BY source_id, identity, attempt) AS imports
LEFT JOIN (SELECT identity, attempt, arraySort(groupArray((step_number, outcome))) AS steps, max(claims) AS steps_claims, min(holders) AS steps_holders
           FROM (SELECT identity, attempt, step_number, any(outcome) AS outcome, uniqExact(claim_id) AS claims, uniqExact(hostName()) AS holders
                 FROM {all_servers:cost_import_steps}
                 WHERE tenant_id = {tenant:String} AND (identity, attempt) GLOBAL IN (SELECT newest_key.1, newest_key.2 FROM newest)
                 GROUP BY identity, attempt, step_number)
           GROUP BY identity, attempt) AS step_rows
    USING (identity, attempt)
ORDER BY source_id
