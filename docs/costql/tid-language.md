# CostQL technical design: the language

**Design only. Nothing in this document is built.** Part of #923 (epic #921), one of three documents under
[`technical-design.md`](technical-design.md), which holds the shared decisions (T1 to T26), the owner's
decisions on #923 and the parts list. This document covers CostQL's semantics, the SQL each example
compiles to, statement counts, and D9. The high-level design ([`design.md`](design.md), "the
HLD") and its decisions bind it; the owner's decision Q8 on #923 (`technical-design.md` §2), as he
revised it, sets one statement for every query, but two for a query mixing cost and metrics on a cluster;
D30 takes the window from the request.

Every SQL statement below carries a label such as `[L5]`. Each was run, as shown with its placeholders
filled, on a single node and on a two-shard cluster of ClickHouse 26.8.21.10, over the tables of
[`tid-ingest.md`](tid-ingest.md) §1 and [`tid-allocation.md`](tid-allocation.md); the runs and each answer
against its hand-worked value are in [`measure/lang/`](measure/lang/) (§10). Placeholders: `{{db}}` the
database, `{t}` the tenant, `{S}` and `{E}` an instant leaf's window `(S, E]`, `{W}` the wall clock,
`{gs}`, `{step}`, `{n}` and `{r}` a range leaf's first point, step, point count and range; every instant and
length is in integer milliseconds, as the planner holds them (`PlanParams`, `crates/pulsus-promql/src/plan.rs:42`), `{dist}` the
`_dist` suffix on a cluster and nothing on one node.

## 1. What a cost series is

The four names `billed_cost`, `effective_cost`, `list_cost`, `contracted_cost` (D23) read `BilledCost`,
`EffectiveCost`, `ListCost`, `ContractedCost`, null amounts adding nothing. A cost series' labels are
every label of §4 with a value. `BillingCurrency` and `cost_source` (`billed`, the default; `estimated`;
`allocated`) are always present (D12).

## 2. The time window comes from the request

CostQL adds nothing to the grammar. The window comes from the request a dashboard or API caller sends
(D30): its `time`, or its `start`, `end` and `step`. A cost selector takes a range, `sum_over_time(c[r])`,
and its window at each evaluation time `t` is `(t − r, t]`, as for any range selector; the query writes
`r` as the client's range or interval variable, which the client fills from the same request.

| request | `t`, and the window of `sum_over_time(c[r])` | how `r` is written |
|---|---|---|
| `/api/v1/query?time=T`, the client's range `R` ending at `T` | `t = T`; `(T − R, T]` | `[$__range]`, the client's range variable, sent as `[R]` |
| `/api/v1/query_range?start&end&step`, a chart | every point `t_k = start + k × step`; `(t_k − r, t_k]`, as in any PromQL range query: the first point covers the `r` before `start` | `[$__interval]`, the client's interval variable: the windows tile the range only when the client sends the same value as the step and as the range |

`@ e` and `offset o` are valid PromQL and work on cost selectors: `offset o` moves each window back by `o`,
and `@ e` pins it to `(e − o − r, e − o]`, read once and reused at every step; no example relies on them.
A row counts by the share of its charge period inside the window (D11), the overlap and the charge period
both in milliseconds, so a request time such as `…12:00:00.500` loses nothing; a row whose charge period
has no length counts whole if its instant lies in the window.

| month-end report for November 2026, UTC | the request | the query | exact for |
|---|---|---|---|
| the calendar month | instant, the range 2026-11-01 to 2026-12-01: `time=2026-12-01T00:00:00Z`, `[$__range]` sent as `[30d]` | `sum_over_time(effective_cost[$__range])` | **the month's cost** (D11). A point charge at exactly 2026-12-01 00:00 counts here, one at 2026-11-01 00:00 in October: the window is `(S, E]`, the calendar `[S, E)` |
| the November invoice | instant, the range 2026-10-01 to 2027-01-01: `time=2027-01-01T00:00:00Z`, `[$__range]` sent as `[92d]` | `sum_over_time(billed_cost{BillingPeriodStart="2026-11-01T00:00:00Z"}[$__range])` | **the invoice**, if the range holds every charge period of the billing period's rows, as for fixture F. The matcher does not widen the window: over November alone, USD 230, not 250 |
| the month's daily chart | range, first point 2026-11-02 00:00, last 2026-12-01 00:00, 1 d step, `[$__interval]` sent as `[1d]` | `sum_over_time(effective_cost[$__interval])` | each day's cost, exactly, `(Nov 1, Nov 2]` to `(Nov 30, Dec 1]`; a first point at Nov 1 would cover Oct 31 |

Outside CostQL, the November invoice is also one direct-SQL sum: `BilledCost` over `cost_usage_focus` (billed rows only) for the tenant and `BillingPeriodStart = '2026-11-01 00:00:00'`, grouped by `BillingAccountId` and `BillingCurrency`; it needs no window.

## 3. Planning

A **cost selector** is a vector selector whose metric name is exactly one of the four, bare or as one
`__name__` equality; it is never read from the metric tables. A **cost leaf** is the node the database
answers for it (T9); its window is §2's.

| where `sum_over_time(c[r])` stands | leaf kind | the leaf part returns | pushed at |
|---|---|---|---|
| `sum[ by/without (…)] (…)` | sum | the aggregation's groups, the sum of each | the aggregation node |
| `group[ by/without (…)] (…)` | group | the aggregation's groups, value 1 | the aggregation node |
| anywhere else: under `topk`, `max`, `count` or another aggregation, a binary operator, or alone | series | one series per distinct whole label set (§4), map labels included, the sum of each | the `CostInput` node |

| refused with `400` | message |
|---|---|
| `c` without a range, in an instant or a range query (D31) | `a cost series needs a range: sum_over_time(<name>[$__range]), or [$__interval] in a chart` |
| another function over `c[r]` | `<function> is not defined for a cost series; use sum_over_time` |
| `c` inside a subquery | `subqueries are not supported on a cost series` |

`QueryPlan` (`crates/pulsus-promql/src/plan.rs:1003`) gains `cost_leaves: Vec<CostLeaf>`, each with its node
position, kind, amount, matchers (all but `cost_source`), the sources its `cost_source` matchers accept
(none: `billed` only), its range `r`, its `@` and `offset` and, for sum and group, its rewritten grouping. A leaf with `@` is read once, its window ending at `e − o`, the
one point serving every step; otherwise an instant query reads one point, `gi` 0, and a range query its grid, starting at
`start − o`. Every cost selector plans to a new `PlanExpr::CostInput { leaf, self_pos }` and adds no
`SelectorSpec`. **The rewrite of HLD §7.4**: every aggregation whose input holds a cost selector groups
`by (L ∪ {BillingCurrency, cost_source})`, or `without (L ∖ {BillingCurrency, cost_source})`, or
`by (BillingCurrency, cost_source)` when it had no grouping. A `sort` or `sort_desc` over cost is marked; a
binary node with cost on exactly one side records which. The read cache's `shape_allowed`
(`crates/pulsus-read/src/metrics/read_cache.rs:1337`) refuses a plan with a cost leaf (T11).

## 4. Labels and matchers in SQL

`c` is the `cost_usage` row; `m` the map subquery of [`tid-allocation.md`](tid-allocation.md) §1 (output
columns `map_labels`, `chosen_rule`), left-joined on `ResourceId` whenever a matcher or the grouping names
`map_rule` or a non-FOCUS label, and **always for a series leaf**, whose whole label set includes the map's
labels; `tel` is `if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)`.

| label name | value expression |
|---|---|
| a FOCUS string column of [`tid-ingest.md`](tid-ingest.md) §1 but the four JSON detail columns | `ifNull(toString(c.<column>), '')` |
| `ServiceProviderName` | `toString(c.service_provider_name)` |
| `BillingPeriodStart`, `BillingPeriodEnd` | `formatDateTime(c.<column>, '%Y-%m-%dT%H:%i:%SZ', 'UTC')` |
| `cost_source` | `toString(c.cost_source)`; `'estimated'` in an estimate part |
| `map_rule` | `ifNull(m.chosen_rule, '')` |
| any other name `n` | `multiIf(mapContains(tel, n), tel[n], mapContains(c.x_columns, n), c.x_columns[n], c.Tags[n])` |

A name is read, first match winning, as a FOCUS column, a CostQL label, a telemetry label, an `x_` column,
then a tag; an empty value is an absent label. A series leaf's whole label set is the map
`mapUpdate(mapUpdate(mapUpdate(c.Tags, c.x_columns), tel), map(<every name above>))`, empty values
dropped (`[L10]`). Matchers render through `predicate` (`crates/pulsus-read/src/metrics/series_where.rs:630`)
with a new `MatcherTarget::Expr` holding the value expression, so `=~` and `!~` use the one regular-
expression rendering the metric reads use. An equality on `BillingPeriodStart` whose value parses as a
UTC instant renders as `c.BillingPeriodStart = toDateTime('<instant>', 'UTC')`, which the sort key
prunes (`[L2]`). A `cost_source` matcher chooses the parts a leaf reads.

## 5. The cost statement

Every cost leaf of a query is one `SELECT` part per source kind (billed and allocated together; estimated
apart, §6), all joined by `UNION ALL` into one statement. Each part returns:

| column | type | meaning |
|---|---|---|
| `leaf` | `UInt16` | the leaf's index |
| `gid` | `Array(Tuple(String, String))` | the group's labels (a series leaf: the whole label set), sorted by name, empty values left out |
| `gi` | `UInt32` | the grid index: `0` for an instant query or a leaf with `@`; `k` for the point `start + k × step` |
| `agg` | `Nullable(Float64)` | the group's sum, converted once from `Decimal(38, 12)`; `1` for a group leaf |
| `open` | `Array(Tuple(String, UInt32))` | (provider, `YYYYMM`) of each billing period read whose end is after `{W}` |

`crates/pulsus-read/src/costql/exec.rs` turns each leaf's rows into a `PushedNode`
(`crates/pulsus-promql/src/value.rs:349`) installed at the leaf's position, read by the evaluator's `pushed`
(`crates/pulsus-promql/src/eval/mod.rs:4139`) for an aggregation and by the new `CostInput` arm for a series
leaf. The amount is multiplied by the overlap before the division: both are `Decimal(…, 0)`, and dividing
them first would truncate the share.

## 6. Estimated cost

A leaf whose sources include `estimated` adds an estimate part (D14, T12): each billed row of a mapped
resource's last billed hour, in a billing period still open at `{W}`, repeated for every whole hour after
it, before `{W}` and the period's end, in which a presence series of the map row was active
(`metric_series`' hour bits), at that row's hourly rate. A group leaf's estimate part has value 1. `[L5]`
and `[L12]` show it.

## 7. Mixed queries: one statement on one node, two on a cluster

A query mixing cost and metrics is one statement on a single node and two on a cluster (#923's Q8 as
revised, §11). A query of cost alone or of metrics alone is one statement on both.

| layout | statements | what they are |
|---|---|---|
| single node | 1 | the cost parts and the metric parts, each padded to one row type and tagged by a first column `part`, joined by `UNION ALL` (`[L7]`, `[L8]`, `[L13]`) |
| cluster (the read path uses the `_dist` tables) | 2 | the cost statement: `[L14]` for E7 and E10 is `[L7]`'s part 0 sent alone, `[L15]` for E8 `[L8]`'s; the metric parts in one statement, a single part sent as `main` sends it (E7, E8), several joined by `UNION ALL` as above (`[L16]` for E10). The two are sent at once on the pinned endpoint |

| the metric part `main` would send | as a part |
|---|---|
| pushed aggregate statements (one per aggregate node, #904), rows `gid`, `gi`, `agg` | `leaf` 0, `open` empty |
| a sample fetch: the samples statement (`arm`, `fingerprint`, `t`, `v`, `h`) and the series-labels statement (`fingerprint`, `metric_name`, `labels`) | each a part, the row padded with the other parts' columns at their defaults |

The engine splits the rows by `part` and treats each part as the answer of the statement it replaces;
`{metric part}`, `{main samples}` and `{main labels}` are those statements (§10). Measured (`answers-*.txt`), on both layouts: `[L13]` returned the cost
row and exactly the rows the two `main` statements return alone; `[L14]`, `[L15]` and `[L16]` returned
exactly the rows of their parts in `[L7]`, `[L8]` and `[L13]`.

## 8. Evaluation

| piece | change |
|---|---|
| `crates/pulsus-promql/src/eval/binop.rs` | with cost on one side, `BillingCurrency` and `cost_source` are left out of matching and the result takes them from the cost side (HLD §7.2); cost against cost matches on them |
| `crates/pulsus-promql/src/eval/labels.rs`, `sort_vector` (line 282) | a marked sort orders by `BillingCurrency`, `cost_source`, then value |
| `crates/pulsus-promql/src/annotations.rs`, `info_at` (line 256) | one info per distinct `open` entry: `billing period YYYY-MM for provider P is open; figures may change` (D16) |

## 9. Statements per query, and the SQL of each example

```mermaid
flowchart LR
    Q["/api/v1/query or query_range"] --> P["parse"]
    P --> PL["plan: cost leaves, ranges, @ and offset, groupings"]
    PL --> CS["the cost parts"]
    PL -- "pushed metric aggregates" --> MA["their statements"]
    PL -- "a sample fetch" --> MF["the samples and labels statements"]
    CS --> L{"layout"}
    MA --> L
    MF --> L
    L -- "single node, or cost only, or metrics only" --> ONE["one statement, UNION ALL by part"]
    L -- "cluster, cost and metrics mixed" --> TWO["two statements: the cost parts; the metric parts"]
    ONE --> CH[("ClickHouse")]
    TWO --> CH
    CH --> EV["evaluator: binary operators, topk, sort, annotations"]
```

*Figure 1. A query is one statement, except a query mixing cost and metrics on a cluster, which is two:
the cost parts, and the metric parts `main` would have sent, pushed aggregates and sample fetches alike.*

E7, E8 and E10 are one statement on one node, two on a cluster; the others one on both. Answers are
hand-worked over §10's fixtures.

| example | statement | answer checked |
|---|---|---|
| E1 `sum by (RegionId) (sum_over_time(effective_cost{ServiceName="Virtual Machines"}[$__range]))`, November | `[L1]` | fixture F: USD 200, EUR 10 |
| E2 `sum by (BillingAccountId) (sum_over_time(billed_cost{BillingPeriodStart="2026-11-01T00:00:00Z"}[$__range]))`, the November invoice, range 2026-10-01 to 2027-01-01 | `[L2]` | USD 250, EUR 10; with the range November, USD 230, EUR 10 |
| E3 `sum(sum_over_time(list_cost[$__range])) - sum(sum_over_time(effective_cost[$__range]))` | `[L3]`, two leaves | each leaf USD 200, EUR 10 |
| E4 `sum by (ServiceName) (sum_over_time(effective_cost[$__interval]))`, a range from 2026-11-10 at a 1 d step | `[L4]` | USD 180, EUR 10 at 2026-11-11 only |
| E5 `sum by (cost_source) (sum_over_time(effective_cost{cost_source=~"billed\|estimated"}[$__range]))`, month to date: range 2026-12-01 to 2026-12-03 14:30 | `[L5]` | billed 20, estimated 8 |
| E6 `topk(5, sum by (namespace, workload) (sum_over_time(effective_cost{cost_source="allocated"}[$__range])))` | `[L6]` | fixture N: 12, 6, idle 6 |
| E7 `sum(sum_over_time(effective_cost{cost_source="allocated", namespace="checkout"}[$__range])) / sum(increase(http_requests_total{namespace="checkout"}[$__range])) * 1000` | `[L7]`; cluster `[L14]` and `{metric part}` | cost 17.28, requests 19,094,400 |
| E8 `sum by (node) (sum_over_time(effective_cost[$__interval])) / (sum by (node) (max by (node, namespace, pod, container) (increase(container_cpu_usage_seconds_total{container!=""}[$__interval]))) / 3600)`, a range query at a 1 h step | `[L8]`; cluster `[L15]` and `{metric part}` | 168 cost rows, node-0 0.5 a step, n1 0.6667 at 1 h and 30 min; metric rows those of the metric part alone. E8 assumes one CPU counter per container, as the default exporter gives; per-CPU counters, or a container's ID changing within an interval, need the parts summed or the ID kept |
| E9 `sum by (ResourceId, ServiceName) (sum_over_time(effective_cost{map_rule=""}[$__range]))` | `[L9]` | the one unmapped node |
| HLD §2 step 3, `topk(5, sum_over_time(effective_cost{cost_source="allocated", namespace="checkout"}[$__range]))` | `[L10]`, a series leaf | pods a 12, b 6, each with the map-only `cluster` |
| HLD §2 step 3, `group by (pod) (sum_over_time(effective_cost{…, workload="checkout-api", node="n1"}[$__range]))` | `[L11]`, a group leaf | pod a, value 1 |
| `group by (cost_source) (sum_over_time(effective_cost{cost_source="estimated"}[$__range]))`, range 2026-12-01 to 2026-12-03 14:30 | `[L12]` | estimated, value 1 |
| E10 `sum(sum_over_time(effective_cost{cost_source="allocated", namespace="checkout"}[$__range])) / on() max_over_time(http_requests_total{pod="checkout-web-0"}[$__range])` | `[L13]`; cluster `[L14]` and `[L16]` | §7 |

Where a row names no range, the request is an instant query over November 2026 (`time=2026-12-01T00:00:00Z`,
`[$__range]` sent as `[30d]`). E7, E8 and E10 ran over the D9 data (§11), E7 and E10 over the range
2026-12-02 13:00 to 2026-12-03 13:00, E7's metric part the one the binary sent for `[24h]`; E8 at 1 h steps
to 2026-12-03 13:00. `{S}` and `{E}` are the requested range's ends.

```sql
-- [L1] E1
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('RegionId', ifNull(toString(c.RegionId), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ServiceName = 'Virtual Machines'
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L2] E2: the BillingPeriodStart matcher, the window 2026-10-01 to 2027-01-01
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingAccountId', ifNull(toString(c.BillingAccountId), '')), ('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.BilledCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.BillingPeriodStart = toDateTime('2026-11-01 00:00:00', 'UTC')
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L3] E3: two leaves
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.ListCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
UNION ALL
SELECT toUInt16(1) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L4] E4: a range query; {gs} the first point, {step}, {n} points, {r} the range, in milliseconds
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('ServiceName', ifNull(toString(c.ServiceName), '')), ('cost_source', toString(c.cost_source))])) AS gid,
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000 AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {gs}) / {step})))),
                         toUInt32(least({n}, greatest(0, toInt64(ceil((ce + {r} - {gs}) / {step}))))))) AS gi,
         {gs} + gi * {step} AS t,
         if(ce = cs, toInt64(cs > t - {r} AND cs <= t), least(ce, t) - greatest(cs, t - {r})) AS overlap,
         c.EffectiveCost * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS op
  FROM {{db}}.cost_usage AS c
  WHERE c.org_id = {t} AND c.cost_source IN ('billed')
    AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({gs} + ({n} - 1) * {step}, 'UTC') AND c.ChargePeriodEnd >= fromUnixTimestamp64Milli({gs} - {r}, 'UTC')
)
WHERE overlap > 0
GROUP BY gid, gi
```

```sql
-- [L5] E5: the billed part and the estimate part
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
UNION ALL
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArray(op) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(r.BillingCurrency), '')), ('cost_source', 'estimated')])) AS gid, toUInt32(0) AS gi,
         r.EffectiveCost * toDecimal64(least(toInt64(toUnixTimestamp(h)) * 1000 + 3600000, {E}) - greatest(toInt64(toUnixTimestamp(h)) * 1000, {S}), 0)
           / toDecimal64(toInt64(toUnixTimestamp(r.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(r.ChargePeriodStart)) * 1000, 0) AS part,
         (toString(r.source_provider), toYYYYMM(r.BillingPeriodStart)) AS op
  FROM (
    SELECT c.*, a.active AS active
    FROM {{db}}.cost_usage AS c
    INNER JOIN (SELECT ResourceId, max(ChargePeriodEnd) AS last_end FROM {{db}}.cost_usage
                WHERE org_id = {t} AND cost_source = 'billed' AND BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')
                GROUP BY ResourceId) AS e ON c.ResourceId = e.ResourceId
    INNER JOIN (SELECT p.ResourceId AS ResourceId, groupUniqArray(toDateTime(s.day, 'UTC') + toIntervalHour(bit)) AS active
                FROM (SELECT fingerprint, day, hours FROM {{db}}.metric_series{dist}
                      WHERE org_id = {t} AND day >= toDate(fromUnixTimestamp64Milli({S}, 'UTC'))
                        AND fingerprint IN (SELECT arrayJoin(map_fps) FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId))) AS s
                INNER JOIN (SELECT ResourceId, arrayJoin(map_fps) AS fp FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId)) AS p ON s.fingerprint = p.fp
                ARRAY JOIN range(24) AS bit
                WHERE bitTest(s.hours, bit)
                GROUP BY ResourceId) AS a ON c.ResourceId = a.ResourceId
    WHERE c.org_id = {t} AND c.cost_source = 'billed' AND c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')
      AND c.ChargePeriodEnd = e.last_end AND c.ChargePeriodEnd > c.ChargePeriodStart
  ) AS r
  ARRAY JOIN arrayFilter(x -> x >= r.ChargePeriodEnd
                                AND toInt64(toUnixTimestamp(x)) * 1000 + 3600000 <= least(toInt64(toUnixTimestamp(r.BillingPeriodEnd)) * 1000, {W})
                                AND toInt64(toUnixTimestamp(x)) * 1000 < {E} AND toInt64(toUnixTimestamp(x)) * 1000 + 3600000 > {S}, r.active) AS h
)
GROUP BY gid, gi
```

```sql
-- [L6] E6: the sum leaf under topk; topk runs in the evaluator
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('namespace', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace'])), ('workload', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'workload'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['workload'], mapContains(c.x_columns, 'workload'), c.x_columns['workload'], c.Tags['workload']))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L7] E7 on one node: the cost part and the pushed metric aggregate in one statement
SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open FROM (
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
)
UNION ALL
SELECT toUInt8(1) AS part, toUInt16(0) AS leaf, gid, gi, agg, CAST([], 'Array(Tuple(String, UInt32))') AS open FROM (
{metric part}
)
```

```sql
-- [L8] E8 on one node: likewise, on a range grid
SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open FROM (
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('node', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'node'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['node'], mapContains(c.x_columns, 'node'), c.x_columns['node'], c.Tags['node']))])) AS gid,
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000 AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {gs}) / {step})))),
                         toUInt32(least({n}, greatest(0, toInt64(ceil((ce + {r} - {gs}) / {step}))))))) AS gi,
         {gs} + gi * {step} AS t,
         if(ce = cs, toInt64(cs > t - {r} AND cs <= t), least(ce, t) - greatest(cs, t - {r})) AS overlap,
         c.EffectiveCost * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS op
  FROM {{db}}.cost_usage AS c
  LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
  WHERE c.org_id = {t} AND c.cost_source IN ('billed')
    AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({gs} + ({n} - 1) * {step}, 'UTC') AND c.ChargePeriodEnd >= fromUnixTimestamp64Milli({gs} - {r}, 'UTC')
)
WHERE overlap > 0
GROUP BY gid, gi
)
UNION ALL
SELECT toUInt8(1) AS part, toUInt16(0) AS leaf, gid, gi, agg, CAST([], 'Array(Tuple(String, UInt32))') AS open FROM (
{metric part}
)
```

```sql
-- [L9] E9: the map join; an unmapped resource has an empty map_rule
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('ResourceId', ifNull(toString(c.ResourceId), '')), ('ServiceName', ifNull(toString(c.ServiceName), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND ifNull(m.chosen_rule, '') = ''
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L10] a series leaf: the whole label set, the map joined
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', arrayZip(mapKeys(lset), mapValues(lset)))) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(part)) AS agg,
       groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT mapUpdate(mapUpdate(mapUpdate(c.Tags, c.x_columns), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)), map('AllocatedMethodId', ifNull(toString(c.AllocatedMethodId), ''), 'AllocatedResourceId', ifNull(toString(c.AllocatedResourceId), ''), 'AllocatedResourceName', ifNull(toString(c.AllocatedResourceName), ''), 'AvailabilityZone', ifNull(toString(c.AvailabilityZone), ''), 'BillingAccountId', ifNull(toString(c.BillingAccountId), ''), 'BillingAccountName', ifNull(toString(c.BillingAccountName), ''), 'BillingAccountType', ifNull(toString(c.BillingAccountType), ''), 'BillingCurrency', ifNull(toString(c.BillingCurrency), ''), 'CapacityReservationId', ifNull(toString(c.CapacityReservationId), ''), 'CapacityReservationStatus', ifNull(toString(c.CapacityReservationStatus), ''), 'ChargeCategory', ifNull(toString(c.ChargeCategory), ''), 'ChargeClass', ifNull(toString(c.ChargeClass), ''), 'ChargeDescription', ifNull(toString(c.ChargeDescription), ''), 'ChargeFrequency', ifNull(toString(c.ChargeFrequency), ''), 'CommitmentDiscountCategory', ifNull(toString(c.CommitmentDiscountCategory), ''), 'CommitmentDiscountId', ifNull(toString(c.CommitmentDiscountId), ''), 'CommitmentDiscountName', ifNull(toString(c.CommitmentDiscountName), ''), 'CommitmentDiscountStatus', ifNull(toString(c.CommitmentDiscountStatus), ''), 'CommitmentDiscountType', ifNull(toString(c.CommitmentDiscountType), ''), 'CommitmentDiscountUnit', ifNull(toString(c.CommitmentDiscountUnit), ''), 'ConsumedUnit', ifNull(toString(c.ConsumedUnit), ''), 'HostProviderName', ifNull(toString(c.HostProviderName), ''), 'InvoiceDetailId', ifNull(toString(c.InvoiceDetailId), ''), 'InvoiceId', ifNull(toString(c.InvoiceId), ''), 'InvoiceIssuerName', ifNull(toString(c.InvoiceIssuerName), ''), 'PricingCategory', ifNull(toString(c.PricingCategory), ''), 'PricingCurrency', ifNull(toString(c.PricingCurrency), ''), 'PricingUnit', ifNull(toString(c.PricingUnit), ''), 'ProviderName', ifNull(toString(c.ProviderName), ''), 'PublisherName', ifNull(toString(c.PublisherName), ''), 'RegionId', ifNull(toString(c.RegionId), ''), 'RegionName', ifNull(toString(c.RegionName), ''), 'ResourceId', ifNull(toString(c.ResourceId), ''), 'ResourceName', ifNull(toString(c.ResourceName), ''), 'ResourceType', ifNull(toString(c.ResourceType), ''), 'ServiceCategory', ifNull(toString(c.ServiceCategory), ''), 'ServiceName', ifNull(toString(c.ServiceName), ''), 'ServiceSubcategory', ifNull(toString(c.ServiceSubcategory), ''), 'SkuId', ifNull(toString(c.SkuId), ''), 'SkuMeter', ifNull(toString(c.SkuMeter), ''), 'SkuPriceId', ifNull(toString(c.SkuPriceId), ''), 'SubAccountId', ifNull(toString(c.SubAccountId), ''), 'SubAccountName', ifNull(toString(c.SubAccountName), ''), 'SubAccountType', ifNull(toString(c.SubAccountType), ''), 'ServiceProviderName', toString(c.service_provider_name), 'BillingPeriodStart', formatDateTime(c.BillingPeriodStart, '%Y-%m-%dT%H:%i:%SZ', 'UTC'), 'BillingPeriodEnd', formatDateTime(c.BillingPeriodEnd, '%Y-%m-%dT%H:%i:%SZ', 'UTC'), 'cost_source', toString(c.cost_source), 'map_rule', ifNull(m.chosen_rule, ''))) AS lset,
         c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS op
  FROM {{db}}.cost_usage AS c
  LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
  WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
    AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
)
GROUP BY gid, gi
```

```sql
-- [L11] a group leaf
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('pod', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'pod'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['pod'], mapContains(c.x_columns, 'pod'), c.x_columns['pod'], c.Tags['pod']))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(1) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout' AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'workload'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['workload'], mapContains(c.x_columns, 'workload'), c.x_columns['workload'], c.Tags['workload']) = 'checkout-api' AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'node'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['node'], mapContains(c.x_columns, 'node'), c.x_columns['node'], c.Tags['node']) = 'n1'
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
```

```sql
-- [L12] an estimate part of a group leaf
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(1) AS agg, groupUniqArray(op) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(r.BillingCurrency), '')), ('cost_source', 'estimated')])) AS gid, toUInt32(0) AS gi,
         r.EffectiveCost * toDecimal64(least(toInt64(toUnixTimestamp(h)) * 1000 + 3600000, {E}) - greatest(toInt64(toUnixTimestamp(h)) * 1000, {S}), 0)
           / toDecimal64(toInt64(toUnixTimestamp(r.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(r.ChargePeriodStart)) * 1000, 0) AS part,
         (toString(r.source_provider), toYYYYMM(r.BillingPeriodStart)) AS op
  FROM (
    SELECT c.*, a.active AS active
    FROM {{db}}.cost_usage AS c
    INNER JOIN (SELECT ResourceId, max(ChargePeriodEnd) AS last_end FROM {{db}}.cost_usage
                WHERE org_id = {t} AND cost_source = 'billed' AND BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')
                GROUP BY ResourceId) AS e ON c.ResourceId = e.ResourceId
    INNER JOIN (SELECT p.ResourceId AS ResourceId, groupUniqArray(toDateTime(s.day, 'UTC') + toIntervalHour(bit)) AS active
                FROM (SELECT fingerprint, day, hours FROM {{db}}.metric_series{dist}
                      WHERE org_id = {t} AND day >= toDate(fromUnixTimestamp64Milli({S}, 'UTC'))
                        AND fingerprint IN (SELECT arrayJoin(map_fps) FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId))) AS s
                INNER JOIN (SELECT ResourceId, arrayJoin(map_fps) AS fp FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId)) AS p ON s.fingerprint = p.fp
                ARRAY JOIN range(24) AS bit
                WHERE bitTest(s.hours, bit)
                GROUP BY ResourceId) AS a ON c.ResourceId = a.ResourceId
    WHERE c.org_id = {t} AND c.cost_source = 'billed' AND c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')
      AND c.ChargePeriodEnd = e.last_end AND c.ChargePeriodEnd > c.ChargePeriodStart
  ) AS r
  ARRAY JOIN arrayFilter(x -> x >= r.ChargePeriodEnd
                                AND toInt64(toUnixTimestamp(x)) * 1000 + 3600000 <= least(toInt64(toUnixTimestamp(r.BillingPeriodEnd)) * 1000, {W})
                                AND toInt64(toUnixTimestamp(x)) * 1000 < {E} AND toInt64(toUnixTimestamp(x)) * 1000 + 3600000 > {S}, r.active) AS h
)
GROUP BY gid, gi
```

```sql
-- [L13] E10 on one node: the cost part and a sample fetch in one statement
SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open, toUInt8(0) AS arm, toUInt128(0) AS fingerprint, toInt64(0) AS t, toFloat64(0) AS v, CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))') AS h, '' AS metric_name, '' AS labels
FROM (
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, least(toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000, {E}) - greatest(toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000, {S})), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) * 1000 - toInt64(toUnixTimestamp(c.ChargePeriodStart)) * 1000), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > fromUnixTimestamp64Milli({W}, 'UTC')) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
  AND c.ChargePeriodStart <= fromUnixTimestamp64Milli({E}, 'UTC') AND c.ChargePeriodEnd > fromUnixTimestamp64Milli({S}, 'UTC') AND (c.ChargePeriodStart < fromUnixTimestamp64Milli({E}, 'UTC') OR c.ChargePeriodEnd = c.ChargePeriodStart)
GROUP BY gid, gi
)
UNION ALL
SELECT toUInt8(1), toUInt16(0), CAST([], 'Array(Tuple(String, String))'), toUInt32(0), CAST(NULL, 'Nullable(Float64)'), CAST([], 'Array(Tuple(String, UInt32))'), arm, fingerprint, t, v, h, '', ''
FROM (
{main samples}
)
UNION ALL
SELECT toUInt8(2), toUInt16(0), CAST([], 'Array(Tuple(String, String))'), toUInt32(0), CAST(NULL, 'Nullable(Float64)'), CAST([], 'Array(Tuple(String, UInt32))'), toUInt8(0), fingerprint, toInt64(0), toFloat64(0), CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))'), metric_name, labels
FROM (
{main labels}
)
```


```sql
-- [L16] E10 on a cluster: the metric statement, the sample fetch's two parts
SELECT toUInt8(1) AS part, arm, fingerprint, t, v, h, '' AS metric_name, '' AS labels
FROM (
{main samples}
)
UNION ALL
SELECT toUInt8(2), toUInt8(0), fingerprint, toInt64(0), toFloat64(0), CAST([], 'Array(Tuple(Int8, Float64, UInt64, UInt64, Float64, Array(Int32), Array(UInt32), Array(Int64), Array(Int32), Array(UInt32), Array(Int64), Array(Float64), UInt8))'), metric_name, labels
FROM (
{main labels}
)
```

## 10. Measurement record

[`measure/lang/`](measure/lang/) holds `langsql.py`, which renders the blocks above, and `run_language.py`,
which writes the fixtures below (each insert with its own deduplication token), runs every `[Ln]` as
written on each layout, and writes `statements-*.txt` and `answers-*.txt` (each answer against its
hand-worked value, `EQUAL` on every line on both layouts); it stops on any difference or unrun statement.

| fixture | tenant | rows |
|---|---|---|
| F | `t1` | HLD §9's fixture F after deliveries 1 to 3: USD 100, 110, 40 (n4, 2026-11-30 12:00 to 2026-12-01 12:00), EUR 10, all 2026-11-10 unless stated; December's −30 |
| N | `tN` | one billed node `vm-n1` 24.00, mapped to `node` `n1` and `cluster` `c1` (a label only the map gives); allocated rows `checkout-api` 12, `checkout-worker` 6, `idle` 6 |
| map | `tm` | three billed nodes at 1.00, two with a map row |
| estimate | `est` | `vmE` billed 2.00 an hour from 2026-12-03 00:00 to 10:00, a map row whose presence series has hour bits 0 to 13 set |
| D9 | `''` | the D19 bills (`technical-design.md` §4.1), six nodes billed hourly with 3,168 allocated rows, and 48 hours of metrics pushed through PulsusDB's `/v1/metrics` |
| point charges | `tp` | point charges of 1 at 2026-11-01 00:00 and 2 at 2026-12-01 00:00; with F, `….500` windows checked against sums worked in milliseconds, and November's daily chart |
| E10's selector | `''` | a second `http_requests_total` series, `pod` `checkout-web-0` in namespace `other`, 24 hourly points: `[L13]` and `[L16]` must read it |
| E8's quotient | `''` | node `n1` billed 24.00 over E8's day, its pods' CPU counters from two scraper replicas (1.5 cores); `[L8]` and the published metric part at 1 h, and at 30 min by its grid header |

`{metric part}` for `[L7]` and `[L8]`, and the two statements for `[L13]`, are what a PulsusDB binary sent
for the metric half of E7, E8 and E10, from `system.query_log`: E7's and E10's built from `9ec030c5`
(`measure/sql/metric-e7-*.sql`, `measure/lang/e10-main-*.sql`), E8's from `a47e5d81`
(`measure/sql/metric-e8-single.sql`, `metric-e8-cluster.sql`). The runner checks
`[L8]`'s metric rows and `[L13]`'s sample and label rows against those statements sent alone.

## 11. D9: one statement or several, on the owner's measure

D9 compares, for E7 and E8, the form `several` (the cost statement, then the metric statement, as
`main` would send them, matched by the engine) with `union` (`[L7]`, `[L8]`: one statement). Each ran
through `measure/pclient`, a client built on the vendored ClickHouse client PulsusDB uses (LZ4-compressed
answers, RowBinary), which decodes and matches the rows as the engine does and times its own CPU: 31
rounds after 3 unrecorded ones, the forms' order rotated each round. Every figure is the median over the
rounds of the sum over every node's `system.query_log` of the round's queries, initial and secondary
(`measure/lang/d9/`, query ids `d9r3-<example>-<layout>-<form>-r<round>-s<statement>`). The statements were
measured with their windows in seconds; the millisecond form reads the same rows into the same groups.

| measure | counter |
|---|---|
| disk read | `ReadBufferFromFileDescriptorReadBytes` (`OSReadBytes` in the files) |
| CPU, both components | ClickHouse `UserTimeMicroseconds + SystemTimeMicroseconds` on every node, plus PulsusDB's CPU decoding and matching |
| network | `NetworkSendBytes` on every node (answers and between nodes, compressed), plus the statement bytes |

| example, layout | form | queries a round, every node | disk read, bytes | ClickHouse CPU, ms (quartiles) | PulsusDB CPU, ms | CPU both, ms | `NetworkSendBytes` | statement bytes | network both, bytes |
|---|---|---|---|---|---|---|---|---|---|
| E7, single node | several | 2 | 400,173 | 195 (189–213) | 0.41 | 196 | 1,948 | 9,040 | 10,988 |
| E7, single node | union | 1 | 400,173 | 201 (196–237) | 0.23 | 201 | 1,062 | 9,232 | 10,294 |
| E7, cluster | several | 6 | 420,029 | 276 (272–286) | 0.44 | 276 | 130,721 | 9,085 | 139,806 |
| E7, cluster | union | 5 | 420,029 | 360 (348–393) | 0.24 | 360 | 129,818 | 9,277 | 139,095 |
| E8, single node | several | 2 | 1,375,722 | 242 (236–249) | 0.54 | 243 | 5,533 | 9,228 | 14,761 |
| E8, single node | union | 1 | 1,375,722 | 250 (246–253) | 0.42 | 250 | 4,711 | 9,420 | 14,131 |
| E8, cluster | several | 6 | 1,411,813 | 365 (337–428) | 0.69 | 366 | 481,436 | 9,273 | 490,709 |
| E8, cluster | union | 5 | 1,411,813 | 460 (429–538) | 0.45 | 460 | 480,556 | 9,465 | 490,021 |

`OSReadBytes` was 0 in every round: the page cache held the data. Disk read is equal between the forms. `union` moves 630 to 710 fewer bytes in all (a smaller answer).
On one node `union`'s ClickHouse CPU median is 3 % (E7) and 3 % (E8) above `several`'s, within its quartiles for E7 and just above its upper quartile for E8 (250 ms against 249 ms). **On the cluster `union`
used 85 ms (E7) and 94 ms (E8) more ClickHouse CPU, about 30 %, with the quartiles apart**; the extra is
in the initial query, which runs the cost part and the metric part's initial side together
(`d9r3-e7-cluster-union-r5-s1`, 367 ms, against 128 ms and 141 ms for the two statements of `several`).
The owner revised #923's Q8 on this figure ("yes 2 statements", 2026-12-03): two statements on a cluster, one
on a single node (T10, §7). E8 was measured in its earlier form, `rate` in place of `increase … / 3600`
(`measure/sql/metric-e8-rate-*.sql`); both read the same counter over the same steps (inferred).

## 12. Tests

Each test is written first and fails before its part, over §10's fixtures and [`tid-ingest.md`](tid-ingest.md)
§11's, written by test code. "Statements" counts `system.query_log` entries for the request's query id.

| id | file | setup | assertion | expected | fails without the part because |
|---|---|---|---|---|---|
| Q1 | `crates/pulsus-read/tests/live_costql_query.rs` | F; point charges of 1 at 2026-11-01 00:00 and 2 at 2026-12-01 00:00 in another tenant | over F, `sum(sum_over_time(effective_cost[$__range]))` with the range November, then December, then 1 d ending 2026-11-10T12:00:00.500Z; `[$__interval]` from 2026-11-10T00:00:00.500Z at a 1 d step; E2's matcher, range November; `sum(sum_over_time(effective_cost[$__range] @ end() offset 31d))` with `[$__range]` sent as `[30d]`, instant at `time=2027-01-01T00:00:00Z` and a range query ending there; `sum(effective_cost)`, instant and range; a query with `during`; over the point charges, November | each answer | USD 200, EUR 10; USD 20; USD 90.001041666666, EUR 5.00005787037; each point the day before it, to the millisecond; USD 230, EUR 10; USD 200, EUR 10 at every step; `400` naming the range, both; `400`, a parse error; USD 2 | the request's range is not the window, `@` or `offset` is refused or read at `e`, seconds replace milliseconds, or a matcher ignores the window |
| Q2 | `crates/pulsus-promql/tests/costql_plan.rs` | each refusal of §3; `sum by (x)`, `sum without (BillingCurrency)`, `sum`, `group by (pod)`, `topk(5, …)` over `sum_over_time(c[$__range])`, with and without `@` and `offset` | message; leaf kind; rewritten grouping; the leaf's range, `@` and `offset` | §3's tables | no rules |
| Q3 | `crates/pulsus-read/tests/live_costql_query.rs` | F, then the 1.4 shape | E1 to E4 through `/api/v1/query` and `query_range` | §9's answers; statements 1 each | no cost statement |
| Q4 | same | E1 on F | the answer against SQL written by the test over `cost_usage_focus` | equal | — |
| Q5 | same | §10's map fixture; E9 | resources; statements | `vm-3` only; 1 | no map join |
| Q6 | same | N; `http_requests_total{namespace="checkout"}` pushed to increase by 4,000 over November; E7 | value and labels; statements, each layout | 18 ÷ 4,000 × 1,000 = 4.5 (the idle row has no `namespace`), `BillingCurrency="USD"`, `cost_source="allocated"`; 1 on one node, 2 on a cluster | the mixed statements, the per-layout form, or §8's label rule is wrong |
| Q7 | same | rows giving `ServiceName` groups USD A 200, USD B 5, EUR C 100; `sort_desc(sum by (ServiceName) (…))` | order | USD A 200, USD B 5, EUR C 100 | sort by value only puts EUR C 100 second |
| Q8 | same | a query whose window reads a billing period still open | `infos` | the D16 message | no annotation |
| Q9 | same | N with its map row, pods' CPU counters 1.5 cores used, each series sent by two scraper replicas; E8 ending 2026-11-10T12:00:00Z at a 1 h step, then at a 30 min step | value for `node="n1"`; statements, each layout | 1.00 ÷ 1.5 = 0.6667 at both steps; 1 on one node, 2 on a cluster | the mixed path or per-layout form is wrong, or E8 divides by cores (0.3333 at 30 min) or sums both replicas (0.3333) |
| Q10 | same | N with its map row (`node` `n1`, `cluster` `c1`); HLD §2 step 3 with `S` = `checkout`: the `topk`, then the `group by (pod)` for (`checkout-api`, `n1`) | the series' labels and values; the pods; statements | (`checkout-api`, `n1`) 12.00 and (`checkout-worker`, `n1`) 6.00, each series carrying `cluster="c1"`; `a`, value 1; 1 each | a series leaf drops the map's labels, or a group leaf is refused |
| Q11 | same | N; `http_requests_total{pod="checkout-web-0"}` pushed rising to 1,000 by 2026-11-10T23:00:00Z; E10 at 2026-11-11T00:00:00Z | value; statements, each layout; on a cluster, each statement's result columns and the tables it reads (`system.query_log.tables`, `system.one` allowed) | 18 ÷ 1,000 = 0.018; 1 on one node; on a cluster 2: one returns the cost row's columns (`leaf`, `gid`, `gi`, `agg`, `open`) and reads `cost_usage` and `cost_resource_map` only; the other returns a `part` column whose values are exactly {1, 2} and reads only metric tables | a sample fetch is sent apart, or a cluster splits the parts another way |
| Q12 | same | fixture F delivered as 1.2 into `t1` and as 1.4 into `t3` (ingest P4); `sum by (ServiceProviderName) (sum_over_time(effective_cost[$__range]))` for each | the label's value; `focus_version` of the rows read | `"Prövider Ltd. "` in both; `1.2` and `1.4` | the CostQL label is not the view's column for one version |
| E1t | `crates/pulsus-read/tests/live_costql_estimate.rs` | §10's estimate fixture; E5 at 14:30; then a bill for 10:00 to 11:00; then `group by (cost_source) (…)` | E5's two values; statements; the group | billed 20.00, estimated 8.00, 1; then 22.00 and 6.00; `estimated` with value 1 | no estimate part, a second statement, an estimate overlapping the bill, or a group estimate summed |

## 13. Parts

| part | issue | builds | needs | accepted by |
|---|---|---|---|---|
| 2.2 | #925 | cost leaves, refusals and the grouping rewrite (§3); labels and matchers with the map join (§4); the cost statement and its pushed nodes (§5); the read-cache refusal; windows from the request, `@` and `offset` (§2) | ingest 1.1 | Q1–Q5, Q12 |
| 2.3 | #925 | mixed queries, one statement on one node and two on a cluster (§7); evaluation (§8) | 2.2 | Q6–Q11 |
| 3.2 | #926 | the estimate part (§6) | allocation 3.1 | E1t |

## 14. What this document cannot see

- D9 ran on one machine; between-node bytes crossed a local network.
- The metric statements are `main`'s at `9ec030c5` (E8's at `a47e5d81`); a later change changes the padded parts.
- Fixtures are small; no cost statement was timed at a large tenant's size.
