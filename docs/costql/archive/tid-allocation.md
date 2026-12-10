Archived 2026-12-07: replaced by the CostQL functional design (wiki `costql-functional-design`).

# CostQL technical design: the resource map, allocation and the hourly timer

**Design only. Nothing in this document is built.** Part of #923 (epic #921), one of three documents under
[`technical-design.md`](technical-design.md), which holds the shared decisions (T1 to T26), the owner's
decisions on #923 and the parts list. The high-level design ([`design.md`](design.md), "the HLD") binds
it; the owner's decision Q7 ("Q1-Q8 - yes to all", 2026-12-03, recorded in the index §2) sets how late
telemetry is found.

Every SQL statement below carries a label such as `[A7]`, and every PromQL query a label such as `[P3]`.
Each was run, as shown with its placeholders filled, on a single node and on a two-shard cluster of
ClickHouse 26.8.21.10, the PromQL queries through the binary built from `9ec030c5`, over allocation
metrics pushed through its `/v1/metrics` (§6); the runs and their answers are in
[`measure/alloc/`](../measure/alloc/). Placeholders: `{{db}}`, `{t}` the tenant, `{dist}` the `_dist`
suffix on a cluster and nothing on one node.

## 1. The resource map

This document owns `cost_resource_map`; on a cluster it is one replica set across all nodes (T1, Q2).

```sql
-- [A1]
CREATE TABLE IF NOT EXISTS {{db}}.cost_resource_map{{on_cluster}}
(
    org_id LowCardinality(String),
    ResourceId String CODEC(ZSTD(1)),
    origin LowCardinality(String),
    map_rule LowCardinality(String),
    labels Map(LowCardinality(String), String) CODEC(ZSTD(1)),
    presence_metric LowCardinality(String),
    presence_fingerprints Array(UInt128) CODEC(ZSTD(1)),
    first_seen DateTime('UTC'),
    last_seen DateTime('UTC'),
    deleted UInt8,
    updated_at DateTime64(3, 'UTC')
)
--@single  ENGINE = ReplacingMergeTree(updated_at)
--@cluster ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/all/{{db}}.cost_resource_map', '{replica}', updated_at)
ORDER BY (org_id, ResourceId, origin)
TTL last_seen + toIntervalMonth({{cost_retention_months}})
SETTINGS old_parts_lifetime = 60, index_granularity = 8192{{storage_policy_local}};
```

`origin` is `auto` (the map builder) or `manual` (the API). A resource has a row only once a rule matched
it or an operator entered it (T22); an unmatched resource reads `map_rule` empty through the left join of
[`tid-language.md`](tid-language.md) §4. Every read of the map uses `[A2]`, which prefers a live manual
row; its outputs have names of their own, so no aggregate reads another's output.

```sql
-- [A2] the map of a tenant
SELECT ResourceId,
       argMax(labels, (origin = 'manual', updated_at)) AS map_labels,
       argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule,
       argMax(origin, (origin = 'manual', updated_at)) AS chosen_origin,
       argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
FROM {{db}}.cost_resource_map FINAL
WHERE org_id = {t} AND deleted = 0
GROUP BY ResourceId
```

The `GET /api/cost/v1/resource_map` route answers `{"resources":[{"resource_id","origin","map_rule","labels"}]}`
from `[A2]`'s `ResourceId`, `chosen_origin`, `chosen_rule`, `map_labels`.

### 1.1 The map builder

The map builder runs in every delivery attempt after admission ([`tid-ingest.md`](tid-ingest.md) §2), over
the distinct `ResourceId` and `ResourceName` of the attempt's stage rows, and in every hourly timer run
over the billed resources of open billing periods that have no automatic row. It reads telemetry through
the collector's `MetricsEngine` (`crates/pulsus-read/src/metrics/exec.rs:558`), with instant queries at the
latest charge period end it covers, `w` the window back to the earliest charge period start, at most 32
days. The first rule that matches a resource wins.

| `map_rule` | query | a resource matches when | labels it gains | `presence_metric` |
|---|---|---|---|---|
| `provider_id` | `[P1]` | a series' `provider_id` equals `ResourceId` or ends with `/` followed by it | `node` | `kube_node_info` |
| `node` | `[P1]` | `ResourceName` or `ResourceId` equals a series' `node` or `internal_ip`, or `system_uuid` ignoring case | `node` | `kube_node_info` |
| `host` | `[P2]` | `ResourceName` equals a series' `nodename` | `instance` | `node_uname_info` |
| a configured rule | `last_over_time(<metric>[w])` | `ResourceId` or `ResourceName`, as configured, equals the series' value of the rule's label | the configured labels | the rule's metric |
| `manual` | — | an operator's row | as given | as given |

| # | PromQL |
|---|---|
| P1 | `last_over_time(kube_node_info[{w}])` |
| P2 | `last_over_time(node_uname_info[{w}])` |

A match writes `[A3]`: the rule, the labels, and as `presence_fingerprints` the
`series_fingerprint(presence_metric, labels)` (`crates/pulsus-model/src/fingerprint.rs:181`) of every
series that matched. A row is written only when the rule, labels or fingerprints differ from the
resource's current row.

```sql
-- [A3] a match
INSERT INTO {{db}}.cost_resource_map (org_id, ResourceId, origin, map_rule, labels, presence_metric, presence_fingerprints, first_seen, last_seen, deleted, updated_at)
VALUES ({t}, {resource}, 'auto', {rule}, {labels}, {presence metric}, {fingerprints}, {first seen}, {last seen}, 0, now64(3))
```

`PUT /api/cost/v1/resource_map` writes `[A4]` per entry, and `DELETE /api/cost/v1/resource_map/{id}`
writes `[A5]`; both answer `204`.

```sql
-- [A4] a manual entry
INSERT INTO {{db}}.cost_resource_map (org_id, ResourceId, origin, map_rule, labels, presence_metric, presence_fingerprints, first_seen, last_seen, deleted, updated_at)
VALUES ({t}, {resource}, 'manual', 'manual', {labels}, '', [], now(), now(), 0, now64(3))
```

```sql
-- [A5] a manual entry deleted
INSERT INTO {{db}}.cost_resource_map (org_id, ResourceId, origin, map_rule, labels, presence_metric, presence_fingerprints, first_seen, last_seen, deleted, updated_at)
VALUES ({t}, {resource}, 'manual', 'manual', map(), '', [], now(), now(), 1, now64(3))
```

## 2. What the allocator reads

For each scope being published, the allocator takes the stage's billed rows whose resource's map labels
include `node`, and the hours their charge periods cover, and sends seven range queries through the
`MetricsEngine`, one point at each of those hours' ends, `{nodes}` the nodes' names as an alternation:

| # | PromQL |
|---|---|
| P3 | `sum by (node, namespace, pod) (max by (node, namespace, pod, container) (avg_over_time(kube_pod_container_resource_requests{resource="cpu", node=~"{nodes}"}[1h])))` |
| P4 | `sum by (node, namespace, pod) (max by (node, namespace, pod, container) (avg_over_time(kube_pod_container_resource_requests{resource="memory", node=~"{nodes}"}[1h])))` |
| P5 | `sum by (node, namespace, pod) (max by (node, namespace, pod, container) (rate(container_cpu_usage_seconds_total{container!="", node=~"{nodes}"}[1h])))` |
| P6 | `sum by (node, namespace, pod) (max by (node, namespace, pod, container) (avg_over_time(container_memory_working_set_bytes{container!="", node=~"{nodes}"}[1h])))` |
| P7 | `max by (node, resource) (avg_over_time(kube_node_status_capacity{resource=~"cpu\|memory", node=~"{nodes}"}[1h]))` |
| P8 | `max by (namespace, pod, owner_kind, owner_name) (last_over_time(kube_pod_owner[1h]))` |
| P9 | `max by (namespace, replicaset, owner_kind, owner_name) (last_over_time(kube_replicaset_owner[1h]))` |

The inner `max by (…, container)` keeps one value where a pair of scraper replicas sends the same
series under a label naming the replica, as fixture N does (§5). A pod's workload is its owner, followed one step
through `kube_replicaset_owner` when the owner is a ReplicaSet; a pod with no owner is its own workload,
kind `Pod`.

## 3. The rows it writes

For node `n`, hour `h`, pod `p`, `c` the tenant's CPU weight (D22, default 0.5):

```text
w(p) = c × max(cpu request, cpu use) / cpu capacity + (1 − c) × max(memory request, memory use) / memory capacity
if Σ w > 1: every w is divided by Σ w
idle = 1 − Σ w
```

An hour with no capacity series for its node is all idle. Each billed row of `n` is apportioned in two
steps, each in integer units of 10⁻¹² with a remainder, so the parts sum exactly to the whole: first to
the hours of its charge period by time (D11), the last hour taking the remainder; then each hour's amount
to one allocated row per pod with `w(p) > 0` and one idle row, the idle row taking the remainder.
PulsusDB sends, per billed resource and charge period, the period's seconds, its hours with their
seconds, and per hour the entries (hour, seconds, last hour or not, labels, `w(p)`, idle or not).
`[A6]` writes them all in one insert from the stage's billed rows, so every column comes from the billed
row:

| columns | in an allocated row | why |
|---|---|---|
| `BilledCost`, `EffectiveCost`, `ListCost`, `ContractedCost`, `PricingCurrencyEffectiveCost`, `ConsumedQuantity`, `PricingQuantity`, `CommitmentDiscountQuantity` | the hour's share of the billed value, then the pod's share of that, each cut to 12 decimals, the remainders as above; null stays null | amounts and quantities are what is shared out |
| `ChargePeriodStart`, `ChargePeriodEnd` | the hour | an allocation is per hour (D11) |
| `cost_source`, `delivery_id`, `received_at`, `alloc_labels` | `allocated`; the publishing attempt's; now; `node`, `namespace`, `pod`, `workload`, `workload_kind` (the idle row: `node`, `workload = 'idle'`) | they say what the row is |
| every other column: `ResourceId`, `ResourceName`, `RegionId`, `Tags`, `x_columns`, the unit prices, the units, the commitment and SKU columns | the billed row's value | a pod's share is the same resource, charge and price; only the amount differs |

No column is left null that the billed row fills. The allocated rows go into the stage beside the bill
and are published with it in one swap.

```sql
-- [A6] the allocated rows of a scope's billed rows; {splits} one entry per billed resource and charge period
INSERT INTO {{db}}.cost_usage_stage
SELECT b.* REPLACE (
    'allocated' AS cost_source,
    '{attempt}' AS delivery_id,
    now64(3) AS received_at,
    sp.1 AS ChargePeriodStart,
    sp.1 + toIntervalHour(1) AS ChargePeriodEnd,
    sp.4 AS alloc_labels,
    if(sp.6, if(sp.3, b.BilledCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.BilledCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.BilledCost * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.BilledCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.BilledCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.BilledCost * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.BilledCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.BilledCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.BilledCost * sp.2 / v.secs, 12)) * sp.5, 12)) AS BilledCost,
    if(sp.6, if(sp.3, b.EffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.EffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.EffectiveCost * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.EffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.EffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.EffectiveCost * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.EffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.EffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.EffectiveCost * sp.2 / v.secs, 12)) * sp.5, 12)) AS EffectiveCost,
    if(sp.6, if(sp.3, b.ListCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ListCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ListCost * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.ListCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ListCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ListCost * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.ListCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ListCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ListCost * sp.2 / v.secs, 12)) * sp.5, 12)) AS ListCost,
    if(sp.6, if(sp.3, b.ContractedCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ContractedCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ContractedCost * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.ContractedCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ContractedCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ContractedCost * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.ContractedCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ContractedCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ContractedCost * sp.2 / v.secs, 12)) * sp.5, 12)) AS ContractedCost,
    if(sp.6, if(sp.3, b.PricingCurrencyEffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingCurrencyEffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingCurrencyEffectiveCost * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.PricingCurrencyEffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingCurrencyEffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingCurrencyEffectiveCost * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.PricingCurrencyEffectiveCost - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingCurrencyEffectiveCost, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingCurrencyEffectiveCost * sp.2 / v.secs, 12)) * sp.5, 12)) AS PricingCurrencyEffectiveCost,
    if(sp.6, if(sp.3, b.ConsumedQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ConsumedQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ConsumedQuantity * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.ConsumedQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ConsumedQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ConsumedQuantity * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.ConsumedQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.ConsumedQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.ConsumedQuantity * sp.2 / v.secs, 12)) * sp.5, 12)) AS ConsumedQuantity,
    if(sp.6, if(sp.3, b.PricingQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingQuantity * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.PricingQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingQuantity * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.PricingQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.PricingQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.PricingQuantity * sp.2 / v.secs, 12)) * sp.5, 12)) AS PricingQuantity,
    if(sp.6, if(sp.3, b.CommitmentDiscountQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.CommitmentDiscountQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.CommitmentDiscountQuantity * sp.2 / v.secs, 12))
             - arraySum(arrayMap(x -> toDecimal128(ifNull(if(sp.3, b.CommitmentDiscountQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.CommitmentDiscountQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.CommitmentDiscountQuantity * sp.2 / v.secs, 12)), 0) * x.5, 12), arrayFilter(x -> x.1 = sp.1 AND NOT x.6, v.shares))),
       toDecimal128(if(sp.3, b.CommitmentDiscountQuantity - arraySum(arrayMap(h -> toDecimal128(ifNull(b.CommitmentDiscountQuantity, 0) * h.2 / v.secs, 12), arrayFilter(h -> h.1 != sp.1, v.hours))), toDecimal128(b.CommitmentDiscountQuantity * sp.2 / v.secs, 12)) * sp.5, 12)) AS CommitmentDiscountQuantity
)
FROM {{db}}.cost_usage_stage AS b
INNER JOIN (SELECT * FROM VALUES('ResourceId String, cs DateTime(\'UTC\'), ce DateTime(\'UTC\'), secs UInt32, hours Array(Tuple(DateTime(\'UTC\'), UInt32)), shares Array(Tuple(DateTime(\'UTC\'), UInt32, Bool, Map(String, String), Decimal(38, 12), Bool))', {splits})) AS v
        ON b.ResourceId = v.ResourceId AND b.ChargePeriodStart = v.cs AND b.ChargePeriodEnd = v.ce
ARRAY JOIN v.shares AS sp
WHERE (b.org_id, b.source_provider, b.BillingAccountId, b.BillingPeriodStart) = ({scope}) AND b.cost_source = 'billed'
```

## 4. The hourly timer

Once an hour, in the collector role, on one pinned endpoint: drop that endpoint's stage partitions whose
newest part is a day old; run the map builder over unmatched resources; then find the scopes to
re-publish with `[A7]` to `[A10]`, and re-publish each once through [`tid-ingest.md`](tid-ingest.md) §6,
whose first step drops the scope's stage partition: the stage is filled by `[A11]`, the bill copied, and
the allocation recomputed. With nothing to re-publish the timer writes nothing.

```sql
-- [A7] every scope's record (tid-ingest.md §5)
SELECT org_id, source_provider, BillingAccountId, BillingPeriodStart, owner_source, lease_holder, lease_until, published_at, weights_hash
FROM {{db}}.cost_scope_owners
ORDER BY org_id, source_provider, BillingAccountId, BillingPeriodStart, version DESC, _block_number ASC
LIMIT 1 BY org_id, source_provider, BillingAccountId, BillingPeriodStart
```

```sql
-- [A8] late telemetry: allocation samples received after {since} (milliseconds) for an hour that had ended; a
-- sample at an hour's end belongs to the hour it ends, as the allocator's [1h] ranges read it
SELECT l.org_id AS org_id,
       if(l.metric_name IN ('kube_pod_owner', 'kube_replicaset_owner'), 'namespace', 'node') AS key,
       JSONExtractString(m.labels, key) AS value,
       toDateTime(intDiv(l.hour_ms, 1000), 'UTC') AS hour,
       max(l.received) AS received_ms
FROM (SELECT org_id, metric_name, fingerprint, intDiv(unix_milli - 1, 3600000) * 3600000 AS hour_ms, max(received_ms) AS received
      FROM {{db}}.metric_landing{dist}
      WHERE kind = 0 AND received_ms > {since}
        AND metric_name IN ('kube_pod_container_resource_requests', 'container_cpu_usage_seconds_total', 'container_memory_working_set_bytes',
                            'kube_node_status_capacity', 'kube_pod_owner', 'kube_replicaset_owner')
        AND intDiv(unix_milli - 1, 3600000) < intDiv(received_ms, 3600000)
      GROUP BY org_id, metric_name, fingerprint, hour_ms) AS l
GLOBAL INNER JOIN (SELECT org_id, fingerprint, any(labels) AS labels FROM {{db}}.metric_labels{dist}
                   WHERE metric_name IN ('kube_pod_container_resource_requests', 'container_cpu_usage_seconds_total', 'container_memory_working_set_bytes',
                                         'kube_node_status_capacity', 'kube_pod_owner', 'kube_replicaset_owner')
                   GROUP BY org_id, fingerprint) AS m ON l.org_id = m.org_id AND l.fingerprint = m.fingerprint
GROUP BY org_id, key, value, hour
```

```sql
-- [A9] the scopes of the current and previous billing periods holding a row of an affected node or namespace in an
-- affected hour; {late} is [A8]'s rows, {oldest} the previous billing period's start
SELECT DISTINCT c.org_id, c.source_provider, c.BillingAccountId, c.BillingPeriodStart, l.received_ms
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT org_id, ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels
           FROM {{db}}.cost_resource_map FINAL WHERE deleted = 0 GROUP BY org_id, ResourceId) AS m
       ON c.org_id = m.org_id AND c.ResourceId = m.ResourceId
INNER JOIN (SELECT * FROM VALUES('org_id String, key String, value String, hour DateTime(\'UTC\'), received_ms Int64', {late})) AS l
       ON c.org_id = l.org_id
WHERE c.BillingPeriodStart >= {oldest}
  AND c.ChargePeriodStart < l.hour + toIntervalHour(1) AND c.ChargePeriodEnd > l.hour
  AND ((l.key = 'node' AND if(c.cost_source = 'allocated', c.alloc_labels['node'], m.map_labels['node']) = l.value)
       OR (l.key = 'namespace' AND c.cost_source = 'allocated' AND c.alloc_labels['namespace'] = l.value))
```

```sql
-- [A10] the scopes holding a resource whose map row changed after {since}
SELECT c.org_id, c.source_provider, c.BillingAccountId, c.BillingPeriodStart, min(toUnixTimestamp64Milli(m.updated_at)) AS changed_ms
FROM {{db}}.cost_usage AS c
INNER JOIN (SELECT org_id, ResourceId, updated_at FROM {{db}}.cost_resource_map
            WHERE updated_at > fromUnixTimestamp64Milli({since}, 'UTC')) AS m
        ON c.org_id = m.org_id AND c.ResourceId = m.ResourceId
WHERE c.cost_source = 'billed'
GROUP BY c.org_id, c.source_provider, c.BillingAccountId, c.BillingPeriodStart
```

```sql
-- [A11] the stage of a re-published scope: its bill, copied
INSERT INTO {{db}}.cost_usage_stage
SELECT * FROM {{db}}.cost_usage
WHERE (org_id, source_provider, BillingAccountId, BillingPeriodStart) = ({scope}) AND cost_source = 'billed'
```

A scope is re-published when `[A9]` names it with a `received_ms` after its record's `published_at`, when
`[A10]` names it, or when its `weights_hash` differs from the tenant's weights (the current and previous
billing periods only, T14). **Pending scopes are kept.** A scope whose lease another attempt holds is
skipped this run, and the timer's `{since}` for the next run is then the smallest trigger time among the
skipped scopes, less one: `[A9]`'s `received_ms` for late samples, `[A10]`'s `changed_ms` for a map
change. The next run reads those samples and changes again. With no scope skipped it is this run's start. `metric_landing` keeps a sample for `PULSUS_METRICS_LANDING_RETENTION_HOURS` (default 6); a
run whose `{since}` is older than that, the first after a start included, re-publishes every scope of the
current and previous billing periods once (Q7).

## 5. Tests

Each test is written first and fails before its part. Fixtures are written by test code: **fixture N** is
HLD §9's node `n1` (4 cores, 8 GiB) billed 24.00 USD for 2026-11-10 12:00 to 13:00, with pods `a`
(`checkout-api`, requests 2 cores and 4 GiB, uses 1 core and 2 GiB) and `b` (`checkout-worker`, 1 core and
2 GiB, uses 0.5 core and 1 GiB), every series sent twice with a scraper-replica label 0 and 1, pushed
through `/v1/metrics`. **Fixture N2** is N with `a` requesting 2 cores and 1 GiB and `b` 1 core and 4 GiB.

| id | file | setup | assertion | expected | fails without the part because |
|---|---|---|---|---|---|
| M1 | `crates/pulsus-costql/tests/live_costql_map.rs` | three billed nodes, two with `kube_node_info` | map rows; `[A2]` | two `node` rows with their presence fingerprints; the third resource absent | no builder |
| M2 | same | ingest's O3 and O4 again, Y's rows naming a resource the builder would match | `cost_resource_map` | unchanged | the map is written before admission |
| M3 | same | an automatic row; a manual row for it; the manual row deleted | `GET /api/cost/v1/resource_map` after each | `auto`; `manual`; `auto` | a manual row does not win, or a deletion hides the automatic row |
| A1 | `crates/pulsus-costql/tests/live_costql_allocate.rs` | N with weights 0.5 and 0.8; N2 with the same two | allocated rows by pod; their sum against the bill | N: a 12.00, b 6.00, idle 6.00 under both; N2: 9.00, 9.00, 6.00 at 0.5 and 10.80, 7.20, 6.00 at 0.8; each equal to 24.00 | split by pod count (12, 12, 0); a fixed weight (N2 equal under both); replicas doubled |
| A2 | same | N published; a re-delivery at 20.00; a hook stops the attempt after the bill is staged, again after the allocation is staged, and after the swap; a reader reads the split at each stop and polls throughout | the reads at the stops; the set of split states seen | 24.00 with 12/6/6 at the first two stops, 20.00 with 10/5/5 at the third; exactly those two states seen | the allocation is published apart from the bill, or the re-delivery is not published |
| A3 | same | a node whose first bill is this delivery | its allocated rows' sum | its cost | allocation runs before matching: 0 |
| A4 | same | N's bill as one row for a whole day, 2026-11-10 00:00 to 2026-11-11 00:00, 24.00, the pods' series for the whole day | every allocated row's (start, end, workload, `EffectiveCost`, `BilledCost`); both columns' sums by workload and per bill | each row equal to the one worked by §3's rule, each hour its own interval, the last hour's remainder included: 72 rows; exactly `checkout-api` 12, `checkout-worker` 6, `idle` 6; then a bill of 10 over seven hours: exactly 10 | a daily bill is not split by hour, or a weight is rounded before the hour's amount is taken |
| A5 | same | A4 published | `sum(EffectiveCost)` over `cost_usage_focus`; over `cost_usage` | 24.00; 48.00 | the view does not leave out the allocated rows |
| A6 | same | N's billed row with `ResourceName` `n1`, `RegionId` `r1`, `Tags` `{team: x}`, `ConsumedQuantity` 1 | each allocated row's columns | the three carried; `ConsumedQuantity` 0.5, 0.25, 0.25 | the insert drops or does not split a column |
| R1 | `crates/pulsus-costql/tests/live_costql_timer.rs` | a scope published; then a manual map row for its resource | after one timer run, then a second | republished once; the second writes nothing (no insert in `query_log`) | no timer, or it rewrites every hour |
| R2 | same | N published with pod `b`'s samples for 12:00 to 13:00 missing; then those samples pushed | allocated rows of that hour after the next timer run | b 6.00 present, idle 6.00 | late telemetry is not found |
| R3 | same | N published; `kube_pod_owner` of `a` pushed late with a new owner | after the next run | `a`'s workload the new owner | owner metrics are not read for late data |
| R4 | same | as R2 with the scope's lease held by another attempt during the run; then the lease released | after the run, then the next | unchanged; then b present | a skipped scope's late samples are lost |
| R5 | same | a scope's lease held by another attempt during a run; a manual map row for its resource written before that run; then the lease released | after that run, then the next | unchanged; then republished once | a skipped map change is lost |

## 6. Measurement record

[`measure/alloc/`](../measure/alloc/) holds `run_alloc.py`, which reads this document, runs every `[An]` and
`[Pn]` on each layout as written, the PromQL through PulsusDB, allocates the hour 2026-12-03 12:00 to 13:00
of a 24.00 USD bill for node `n1` from the `[P3]`–`[P9]` answers with §3's rule, and writes each answer
against its hand-worked value (`answers-*.txt`): two `kube_node_info` series; the map row, a manual row
winning and its deletion restoring the automatic one; requests 2 and 1 cores, 4 and 2 GiB; use 1 and 0.5
cores, 2 and 1 GiB; capacity 4 cores and 8 GiB; the owners; the late samples naming `n1` and `checkout`;
the fixture's scope found by `[A9]` and `[A10]`; and the stage holding the bill 24 and the rows
`checkout-api` 12, `checkout-worker` 6, `idle` 6, each with the bill's `ResourceName`, `RegionId` and
`Tags` and its share of `ConsumedQuantity` (0.5, 0.25, 0.25); a daily bill of 24 and a bill of 10 over seven hours,
each allocated row's (start, end, workload, `EffectiveCost`, `BilledCost`) equal to the one worked in integers of 10⁻¹² by §3's
rule, the last hour's remainder included: 72 rows summing by workload to exactly 12, 6 and 6, and 21
rows summing to exactly 10, in both columns. The pods'
series are constant, so each hour's weights are the measured hour's. The runner fails on any answer that
differs.

## 7. Parts

| part | issue | builds | needs | accepted by |
|---|---|---|---|---|
| 3.1 | #926 | `cost_resource_map` (§1), the map builder, the resource-map routes | ingest 1.3, language 2.2 | M1–M3 |
| 4.1 | #927 | the allocator (§2, §3) inside publishing; the per-tenant weights | 3.1 | A1–A6 |
| 4.2 | #927 | the hourly timer (§4) | 4.1 | R1–R5 |
| 4.3 | #927 | the acceptance question on dev, as HLD §8 and §9 describe it, with the figures written into #927 | 4.2 | HLD §9, stage 4 |

## 8. What this document cannot see

- The allocation metrics are synthetic: one node, two pods, one scraper pair; no cluster's own exporters
  were read.
- The map builder's configured rules and the `host` rule ran against no matching series.
- Allocation over many nodes and hours was not timed.
