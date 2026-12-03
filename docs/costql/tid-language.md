# CostQL technical design: the language

**Design only. Nothing in this document is built.** Part of #923 (epic #921), one of three documents under
[`technical-design.md`](technical-design.md), which holds the shared decisions (T1 to T25), the owner's
decisions on #923 and the parts list. This document covers the CostQL grammar and semantics, the SQL
each example compiles to, statement counts, and D9. The high-level design ([`design.md`](design.md), "the
HLD") and its decisions bind it; the owner's decision Q8, as he revised it, sets one statement for every
query, but two for a query mixing cost and metrics on a cluster.

Every SQL statement below carries a label such as `[L5]`. Each was run, as shown with its placeholders
filled, on a single node and on a two-shard cluster of ClickHouse 26.8.21.10, over the tables of
[`tid-ingest.md`](tid-ingest.md) §1 and [`tid-allocation.md`](tid-allocation.md); the runs and each answer
against its hand-worked value are in [`measure/lang/`](measure/lang/) (§10). Placeholders: `{{db}}` the
database, `{t}` the tenant, `{S}` and `{E}` the window, `{W}` the request's wall clock, `{dist}` the
`_dist` suffix on a cluster and nothing on one node.

## 1. What a cost series is

The four names `billed_cost`, `effective_cost`, `list_cost`, `contracted_cost` (D23) read `BilledCost`,
`EffectiveCost`, `ListCost`, `ContractedCost`, null amounts adding nothing. A cost series' labels are
every label of §4 with a value. `BillingCurrency` and `cost_source` (`billed`, the default; `estimated`;
`allocated`) are always present (D12).

## 2. Grammar: patch G5 to the vendored parser

| piece | change |
|---|---|
| `token.rs`, `KEYWORDS` (line 38) | `("during", T_DURING)` and `("period", T_PERIOD)`. Both stay usable as metric and label names through the `metric_identifier` and `maybe_label` arms, as `smoothed` and `anchored` are (`PATCHES.md` §1) |
| `promql.y`, `start` (line 226) | its type becomes `Result<ParsedQuery, String>`; two arms `expr DURING period_spec` and `expr DURING period_spec EOF` |
| `promql.y`, new | `period_spec -> IDENTIFIER \| IDENTIFIER LEFT_PAREN STRING RIGHT_PAREN` |
| `promql.y`, `offset_duration_expr` and `duration_expr` | `PERIOD LEFT_PAREN RIGHT_PAREN` gives `DurationExpr::Period`, beside `STEP` and `RANGE` |
| `ast.rs` | `pub struct ParsedQuery { pub expr: Expr, pub during: Option<PeriodSpec> }`; `pub enum PeriodSpec { ThisMonth, LastMonth, Month(i32, u32), ThisBillingPeriod, LastBillingPeriod, BillingPeriod(i32, u32) }`; `DurationExpr::Period`, displayed `period()` |
| `parse.rs` | `pub fn parse_query(&str) -> Result<ParsedQuery, String>`. `parse` keeps its signature and refuses a query with `during`: `during is accepted only by the query endpoints` |
| `crates/pulsus-promql/src/parser.rs` | `parse_query`, with the depth cap `parse` applies |

`period_spec` accepts `this_month`, `last_month`, `this_billing_period`, `last_billing_period`, and
`month("YYYY-MM")` or `billing_period("YYYY-MM")` with a month from 1 to 12; anything else is the parse
error `unknown period <text>: expected this_month, last_month, month("YYYY-MM"), this_billing_period,
last_billing_period or billing_period("YYYY-MM")`.

**Resolution.** `/api/v1/query` resolves the period against its `time` parameter `T` (default now), in
UTC (D17): `this_month` is the month holding `T`, `last_month` the one before, and likewise the billing
forms. The window starts at the month's first instant `S` and ends at `E = min(T, the next month's first
instant)`; the query is evaluated once, at `E`. `period()` is `E − S` in seconds, resolved where
`range()` is (`DurationExpr::Range`, `crates/pulsus-promql/src/plan.rs:1842`). `/api/v1/query_range` with `during` is a `400`.


## 3. Planning

A **cost selector** is a vector selector whose metric name is exactly one of the four, bare or as one
`__name__` equality; it is never read from the metric tables. A **cost leaf** is the node the database
answers for it (T9); its window, per evaluation time `t`, is the period `[S, E)` under `during`, and
`(t − r, t]` for `sum_over_time(c[r])`.

| where `c` stands, `x` being `c` or `sum_over_time(c[r])` | leaf kind | the leaf part returns | pushed at |
|---|---|---|---|
| `sum[ by/without (…)] (x)` | sum | the aggregation's groups, the sum of each | the aggregation node |
| `group[ by/without (…)] (x)` | group | the aggregation's groups, value 1 | the aggregation node |
| anywhere else: under `topk`, `max`, `count` or another aggregation, a binary operator, or alone | series | one series per distinct whole label set (§4), map labels included, the sum of each | the `CostInput` node |

| refused with `400` | message |
|---|---|
| `c` with neither a range nor `during` | `a cost series needs a range or a period: sum_over_time(<name>[<range>]) or during` |
| another function over `c[r]` | `<function> is not defined for a cost series; use sum_over_time` |
| `offset` or `@` on `c`, or `c` inside a subquery | `offset, @ and subqueries are not supported on a cost series` |
| `period()` without `during` | `period() needs during` |

`QueryPlan` (`crates/pulsus-promql/src/plan.rs:975`) gains `period: Option<PeriodWindow>` and
`cost_leaves: Vec<CostLeaf>`, each with its node position, kind, amount, matchers (all but `cost_source`),
the sources its `cost_source` matchers accept (none: `billed` only), its range (`None` for a period) and,
for sum and group, its grouping after the rewrite. Every cost selector plans to a new
`PlanExpr::CostInput { leaf, self_pos }` and adds no `SelectorSpec`. **The rewrite of HLD §7.4**: every
aggregation whose input holds a cost selector groups `by (L ∪ {BillingCurrency, cost_source})`, or
`without (L ∖ {BillingCurrency, cost_source})`, or `by (BillingCurrency, cost_source)` when it had no
grouping. A `sort` or `sort_desc` over cost is marked; a binary node with cost on exactly one side records
which. The read cache's `shape_allowed` (`crates/pulsus-read/src/metrics/read_cache.rs:1196`) refuses a
plan with a cost leaf (T11).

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
expression rendering the metric reads use. A `cost_source` matcher chooses the parts a leaf reads.

## 5. The cost statement

Every cost leaf of a query is one `SELECT` part per source kind (billed and allocated together; estimated
apart, §6), all joined by `UNION ALL` into one statement. Each part returns:

| column | type | meaning |
|---|---|---|
| `leaf` | `UInt16` | the leaf's index |
| `gid` | `Array(Tuple(String, String))` | the group's labels (a series leaf: the whole label set), sorted by name, empty values left out |
| `gi` | `UInt32` | the grid index: `0` under `during`; `k` for the point `start + k × step` |
| `agg` | `Nullable(Float64)` | the group's sum, converted once from `Decimal(38, 12)`; `1` for a group leaf |
| `open` | `Array(Tuple(String, UInt32))` | (provider, `YYYYMM`) of each billing period read whose end is after `{W}` |

`crates/pulsus-read/src/costql/exec.rs` turns each leaf's rows into a `PushedNode`
(`crates/pulsus-promql/src/value.rs:349`) installed at the leaf's position, read by the evaluator's `pushed`
(`crates/pulsus-promql/src/eval/mod.rs:3916`) for an aggregation and by the new `CostInput` arm for a series
leaf. The amount is multiplied by the overlap before the division: both are `Decimal(…, 0)`, and dividing
them first would truncate the share. `open` becomes the D16 info annotation.

## 6. Estimated cost

A leaf whose sources include `estimated` adds an estimate part (D14, T12): each billed row of a mapped
resource's last billed hour, in a billing period still open at `{W}`, repeated for every whole hour after
it, before `{W}` and the period's end, in which a presence series of the map row was active
(`metric_series`' hour bits), at that row's hourly rate. A group leaf's estimate part has value 1. `[L5]`
and `[L12]` show it.

## 7. Mixed queries: one statement on one node, two on a cluster

A query mixing cost and metrics is one statement on a single node (Q8) and two on a cluster (the
owner's revision of Q8, after D9 measured the one statement at about 30 % more ClickHouse CPU there,
§11). A query of cost alone or of metrics alone is one statement on both.

| layout | statements | what they are |
|---|---|---|
| single node | 1 | the cost parts and the metric parts, each padded to one row type and tagged by a first column `part`, joined by `UNION ALL` (`[L7]`, `[L8]`, `[L13]`) |
| cluster (the read path uses the `_dist` tables) | 2 | the cost statement (`[L14]` for E7 and E10, `[L15]` for E8); the metric parts in one statement, a single part sent as `main` sends it (E7, E8), several joined by `UNION ALL` as above (`[L16]` for E10). The two are sent at once on the pinned endpoint |

| the metric part `main` would send | as a part |
|---|---|
| pushed aggregate statements (one per aggregate node, #904), rows `gid`, `gi`, `agg` | `leaf` 0, `open` empty |
| a sample fetch: the samples statement (`arm`, `fingerprint`, `t`, `v`, `h`) and the series-labels statement (`fingerprint`, `metric_name`, `labels`) | each a part, the row padded with the other parts' columns at their defaults |

The engine splits the rows by `part` and treats each part as the answer of the statement it replaces;
`{metric part}`, `{main samples}` and `{main labels}` are those statements as the binary built from
`9ec030c5` sent them for the written selectors (`measure/sql/metric-e7-*.sql`, `metric-e8-*.sql`,
`measure/lang/e10-main-*.sql`). Measured (`answers-*.txt`), on both layouts: `[L13]` returned the cost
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
    Q["/api/v1/query or query_range"] --> P["parse_query"]
    P --> PL["plan: cost leaves, groupings, period"]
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

E1 to E6, E9 and the leaf examples are one statement on both layouts; E7, E8 and E10 are one on a
single node and two on a cluster. The fixtures (§10) give each a hand-worked answer.

| example | statement | answer checked |
|---|---|---|
| E1 `sum by (RegionId) (effective_cost{ServiceName="Virtual Machines"}) during month("2026-11")` | `[L1]` | fixture F: USD 200, EUR 10 |
| E2 `sum by (BillingAccountId) (billed_cost) during billing_period("2026-11")` | `[L2]` | USD 250, EUR 10 |
| E3 `sum(list_cost) - sum(effective_cost) during month("2026-11")` | `[L3]`, two leaves | each leaf USD 200, EUR 10 |
| E4 `sum by (ServiceName) (sum_over_time(effective_cost[1d]))`, a range from 2026-11-10 at 1 d | `[L4]` | USD 180, EUR 10 at 2026-11-11 only |
| E5 `sum by (cost_source) (effective_cost{cost_source=~"billed\|estimated"}) during this_month`, at 2026-12-03 14:30 | `[L5]` | billed 20, estimated 8 |
| E6 `topk(5, sum by (namespace, workload) (effective_cost{cost_source="allocated"})) during month("2026-11")` | `[L6]` | fixture N: 12, 6, idle 6 |
| E7 `sum(effective_cost{cost_source="allocated", namespace="checkout"}) / sum(increase(http_requests_total{namespace="checkout"}[period()])) * 1000 during last_month` | `[L7]`; cluster `[L14]` and `{metric part}` | cost 17.28, requests 19,094,400 |
| E8 `sum by (node) (sum_over_time(effective_cost[1h])) / sum by (node) (rate(container_cpu_usage_seconds_total{container!=""}[1h]))` | `[L8]`; cluster `[L15]` and `{metric part}` | 144 cost and 145 metric rows; node-0 0.5 a step |
| E9 `sum by (ResourceId, ServiceName) (effective_cost{map_rule=""}) during month("2026-11")` | `[L9]` | the one unmapped node |
| HLD §2 step 3, `topk(5, effective_cost{cost_source="allocated", namespace="checkout"})` | `[L10]`, a series leaf | pods a 12, b 6, each with the map's `cluster` |
| HLD §2 step 3, `group by (pod) (effective_cost{…, workload="checkout-api", node="n1"})` | `[L11]`, a group leaf | pod a, value 1 |
| `group by (cost_source) (effective_cost{cost_source="estimated"}) during this_month` | `[L12]` | estimated, value 1 |
| E10 `sum(sum_over_time(effective_cost{cost_source="allocated", namespace="checkout"}[24h])) / on() max_over_time(http_requests_total{pod="checkout-web-0"}[24h])` | `[L13]`; cluster `[L14]` and `[L16]` | §7 |

E7, E8 and E10 ran over the D9 data (§11), their window the 24 hours to 2026-12-03 13:00 standing in for
a month.

```sql
-- [L1] E1
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('RegionId', ifNull(toString(c.RegionId), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ServiceName = 'Virtual Machines'
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
```

```sql
-- [L2] E2: a billing period selects whole rows by BillingPeriodStart (D13)
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingAccountId', ifNull(toString(c.BillingAccountId), '')), ('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.BilledCost)) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.BillingPeriodStart >= {S} AND c.BillingPeriodStart < {E}
GROUP BY gid, gi
```

```sql
-- [L3] E3: two leaves
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.ListCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
UNION ALL
SELECT toUInt16(1) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
```

```sql
-- [L4] E4: a range query; {gs} the first point, {step}, {n} points, {r} the range, in seconds
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('ServiceName', ifNull(toString(c.ServiceName), '')), ('cost_source', toString(c.cost_source))])) AS gid,
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {gs}) / {step})))),
                         toUInt32(least({n}, greatest(0, toInt64(ceil((ce + {r} - {gs}) / {step}))))))) AS gi,
         {gs} + gi * {step} AS t,
         if(ce = cs, toInt64(cs > t - {r} AND cs <= t), least(ce, t) - greatest(cs, t - {r})) AS overlap,
         c.EffectiveCost * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS op
  FROM {{db}}.cost_usage AS c
  WHERE c.org_id = {t} AND c.cost_source IN ('billed')
    AND c.ChargePeriodStart <= toDateTime({gs} + ({n} - 1) * {step}, 'UTC') AND c.ChargePeriodEnd >= toDateTime({gs} - {r}, 'UTC')
)
WHERE overlap > 0
GROUP BY gid, gi
```

```sql
-- [L5] E5: the billed part and the estimate part
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
UNION ALL
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArray(op) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(r.BillingCurrency), '')), ('cost_source', 'estimated')])) AS gid, toUInt32(0) AS gi,
         r.EffectiveCost * toDecimal64(least(h + 3600, {E}) - greatest(h, {S}), 0) / toDecimal64(dateDiff('second', r.ChargePeriodStart, r.ChargePeriodEnd), 0) AS part,
         (toString(r.source_provider), toYYYYMM(r.BillingPeriodStart)) AS op
  FROM (
    SELECT c.*, a.active AS active
    FROM {{db}}.cost_usage AS c
    INNER JOIN (SELECT ResourceId, max(ChargePeriodEnd) AS last_end FROM {{db}}.cost_usage
                WHERE org_id = {t} AND cost_source = 'billed' AND BillingPeriodEnd > {W}
                GROUP BY ResourceId) AS e ON c.ResourceId = e.ResourceId
    INNER JOIN (SELECT p.ResourceId AS ResourceId, groupUniqArray(toDateTime(s.day, 'UTC') + toIntervalHour(bit)) AS active
                FROM (SELECT fingerprint, day, hours FROM {{db}}.metric_series{dist}
                      WHERE org_id = {t} AND day >= toDate({S})
                        AND fingerprint IN (SELECT arrayJoin(map_fps) FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId))) AS s
                INNER JOIN (SELECT ResourceId, arrayJoin(map_fps) AS fp FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId)) AS p ON s.fingerprint = p.fp
                ARRAY JOIN range(24) AS bit
                WHERE bitTest(s.hours, bit)
                GROUP BY ResourceId) AS a ON c.ResourceId = a.ResourceId
    WHERE c.org_id = {t} AND c.cost_source = 'billed' AND c.BillingPeriodEnd > {W}
      AND c.ChargePeriodEnd = e.last_end AND c.ChargePeriodEnd > c.ChargePeriodStart
  ) AS r
  ARRAY JOIN arrayFilter(x -> x >= r.ChargePeriodEnd AND x + 3600 <= least(r.BillingPeriodEnd, {W}) AND x < {E} AND x + 3600 > {S}, r.active) AS h
)
GROUP BY gid, gi
```

```sql
-- [L6] E6: the sum leaf under topk; topk runs in the evaluator
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('namespace', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace'])), ('workload', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'workload'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['workload'], mapContains(c.x_columns, 'workload'), c.x_columns['workload'], c.Tags['workload']))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
```

```sql
-- [L7] E7 on one node: the cost part and the pushed metric aggregate in one statement
SELECT toUInt8(0) AS part, leaf, gid, gi, agg, open FROM (
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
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
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {gs}) / {step})))),
                         toUInt32(least({n}, greatest(0, toInt64(ceil((ce + {r} - {gs}) / {step}))))))) AS gi,
         {gs} + gi * {step} AS t,
         if(ce = cs, toInt64(cs > t - {r} AND cs <= t), least(ce, t) - greatest(cs, t - {r})) AS overlap,
         c.EffectiveCost * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS op
  FROM {{db}}.cost_usage AS c
  LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
  WHERE c.org_id = {t} AND c.cost_source IN ('billed')
    AND c.ChargePeriodStart <= toDateTime({gs} + ({n} - 1) * {step}, 'UTC') AND c.ChargePeriodEnd >= toDateTime({gs} - {r}, 'UTC')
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
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('billed')
  AND ifNull(m.chosen_rule, '') = ''
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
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
         c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS op
  FROM {{db}}.cost_usage AS c
  LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
  WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
    AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
)
GROUP BY gid, gi
```

```sql
-- [L11] a group leaf
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('pod', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'pod'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['pod'], mapContains(c.x_columns, 'pod'), c.x_columns['pod'], c.Tags['pod']))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(1) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout' AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'workload'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['workload'], mapContains(c.x_columns, 'workload'), c.x_columns['workload'], c.Tags['workload']) = 'checkout-api' AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'node'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['node'], mapContains(c.x_columns, 'node'), c.x_columns['node'], c.Tags['node']) = 'n1'
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
```

```sql
-- [L12] an estimate part of a group leaf
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(1) AS agg, groupUniqArray(op) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(r.BillingCurrency), '')), ('cost_source', 'estimated')])) AS gid, toUInt32(0) AS gi,
         r.EffectiveCost * toDecimal64(least(h + 3600, {E}) - greatest(h, {S}), 0) / toDecimal64(dateDiff('second', r.ChargePeriodStart, r.ChargePeriodEnd), 0) AS part,
         (toString(r.source_provider), toYYYYMM(r.BillingPeriodStart)) AS op
  FROM (
    SELECT c.*, a.active AS active
    FROM {{db}}.cost_usage AS c
    INNER JOIN (SELECT ResourceId, max(ChargePeriodEnd) AS last_end FROM {{db}}.cost_usage
                WHERE org_id = {t} AND cost_source = 'billed' AND BillingPeriodEnd > {W}
                GROUP BY ResourceId) AS e ON c.ResourceId = e.ResourceId
    INNER JOIN (SELECT p.ResourceId AS ResourceId, groupUniqArray(toDateTime(s.day, 'UTC') + toIntervalHour(bit)) AS active
                FROM (SELECT fingerprint, day, hours FROM {{db}}.metric_series{dist}
                      WHERE org_id = {t} AND day >= toDate({S})
                        AND fingerprint IN (SELECT arrayJoin(map_fps) FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId))) AS s
                INNER JOIN (SELECT ResourceId, arrayJoin(map_fps) AS fp FROM (SELECT ResourceId, argMax(presence_fingerprints, (origin = 'manual', updated_at)) AS map_fps
                                                                      FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId)) AS p ON s.fingerprint = p.fp
                ARRAY JOIN range(24) AS bit
                WHERE bitTest(s.hours, bit)
                GROUP BY ResourceId) AS a ON c.ResourceId = a.ResourceId
    WHERE c.org_id = {t} AND c.cost_source = 'billed' AND c.BillingPeriodEnd > {W}
      AND c.ChargePeriodEnd = e.last_end AND c.ChargePeriodEnd > c.ChargePeriodStart
  ) AS r
  ARRAY JOIN arrayFilter(x -> x >= r.ChargePeriodEnd AND x + 3600 <= least(r.BillingPeriodEnd, {W}) AND x < {E} AND x + 3600 > {S}, r.active) AS h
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
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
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
-- [L14] E7 and E10 on a cluster: the cost statement
SELECT toUInt16(0) AS leaf,
       arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source))])) AS gid,
       toUInt32(0) AS gi,
       toFloat64(sum(c.EffectiveCost * toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', greatest(c.ChargePeriodStart, {S}), least(c.ChargePeriodEnd, {E}))), 0)
             / toDecimal64(if(c.ChargePeriodEnd = c.ChargePeriodStart, 1, dateDiff('second', c.ChargePeriodStart, c.ChargePeriodEnd)), 0))) AS agg,
       groupUniqArrayIf((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS open
FROM {{db}}.cost_usage AS c
LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
WHERE c.org_id = {t} AND c.cost_source IN ('allocated')
  AND multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'namespace'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['namespace'], mapContains(c.x_columns, 'namespace'), c.x_columns['namespace'], c.Tags['namespace']) = 'checkout'
  AND c.ChargePeriodStart < {E} AND (c.ChargePeriodEnd > {S} OR (c.ChargePeriodEnd = c.ChargePeriodStart AND c.ChargePeriodStart >= {S}))
GROUP BY gid, gi
```

```sql
-- [L15] E8 on a cluster: the cost statement
SELECT toUInt16(0) AS leaf, gid, gi, toFloat64(sum(part)) AS agg, groupUniqArrayIf(op.1, op.2) AS open
FROM (
  SELECT arraySort(arrayFilter(x -> x.2 != '', [('BillingCurrency', ifNull(toString(c.BillingCurrency), '')), ('cost_source', toString(c.cost_source)), ('node', multiIf(mapContains(if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels), 'node'), if(c.cost_source = 'allocated', mapUpdate(m.map_labels, c.alloc_labels), m.map_labels)['node'], mapContains(c.x_columns, 'node'), c.x_columns['node'], c.Tags['node']))])) AS gid,
         toInt64(toUnixTimestamp(c.ChargePeriodStart)) AS cs, toInt64(toUnixTimestamp(c.ChargePeriodEnd)) AS ce,
         arrayJoin(range(toUInt32(greatest(0, toInt64(floor((cs - {gs}) / {step})))),
                         toUInt32(least({n}, greatest(0, toInt64(ceil((ce + {r} - {gs}) / {step}))))))) AS gi,
         {gs} + gi * {step} AS t,
         if(ce = cs, toInt64(cs > t - {r} AND cs <= t), least(ce, t) - greatest(cs, t - {r})) AS overlap,
         c.EffectiveCost * toDecimal64(overlap, 0) / toDecimal64(if(ce = cs, 1, ce - cs), 0) AS part,
         ((toString(c.source_provider), toYYYYMM(c.BillingPeriodStart)), c.BillingPeriodEnd > {W}) AS op
  FROM {{db}}.cost_usage AS c
  LEFT JOIN (SELECT ResourceId, argMax(labels, (origin = 'manual', updated_at)) AS map_labels, argMax(map_rule, (origin = 'manual', updated_at)) AS chosen_rule
             FROM {{db}}.cost_resource_map FINAL WHERE org_id = {t} AND deleted = 0 GROUP BY ResourceId) AS m ON c.ResourceId = m.ResourceId
  WHERE c.org_id = {t} AND c.cost_source IN ('billed')
    AND c.ChargePeriodStart <= toDateTime({gs} + ({n} - 1) * {step}, 'UTC') AND c.ChargePeriodEnd >= toDateTime({gs} - {r}, 'UTC')
)
WHERE overlap > 0
GROUP BY gid, gi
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

[`measure/lang/`](measure/lang/) holds `langsql.py`, which renders this document's statements (the blocks
above are its output), and `run_language.py`, which reads this document, writes the fixtures below with
plain inserts, runs every `[Ln]` as written with its placeholders filled on each layout, and writes
`statements-*.txt` (every statement and its result) and `answers-*.txt` (each answer against its
hand-worked value, `EQUAL` on every line on both layouts). It stops on any difference or unrun
statement, and every fixture insert carries its own deduplication token, so no fixture is dropped as a
repeat.

| fixture | tenant | rows |
|---|---|---|
| F | `t1` | HLD §9's fixture F after deliveries 1 to 3: USD 100, 110, 40 (n4, 2026-11-30 12:00 to 2026-12-01 12:00), EUR 10, all 2026-11-10 unless stated; December's −30 |
| N | `tN` | one billed node `vm-n1` 24.00, mapped to `node` `n1` and `cluster` `c1` (a label only the map gives); allocated rows `checkout-api` 12, `checkout-worker` 6, `idle` 6 |
| map | `tm` | three billed nodes at 1.00, two with a map row |
| estimate | `est` | `vmE` billed 2.00 an hour from 2026-12-03 00:00 to 10:00, a map row whose presence series has hour bits 0 to 13 set |
| D9 | `''` | the D19 bills (`technical-design.md` §4.1), six nodes billed hourly with 3,168 allocated rows, and 48 hours of metrics pushed through PulsusDB's `/v1/metrics` |
| E10's selector | `''` | a second `http_requests_total` series with `pod` `checkout-web-0` in namespace `other`, 24 hourly points in E10's window, pushed through `/v1/metrics`: `[L13]` and `[L16]` must read it, since E10 names only the pod |

`{metric part}` for `[L7]` and `[L8]`, and the two statements for `[L13]`, are what the binary built
from `9ec030c5` sent for the metric half of E7, E8 and E10, taken from `system.query_log`
(`measure/sql/metric-e7-*.sql`, `metric-e8-*.sql`, `measure/lang/e10-main-*.sql`). The runner checks
`[L8]`'s metric rows and `[L13]`'s sample and label rows against those statements sent alone.

## 11. D9: one statement or several, on the owner's measure

D9 compares, for E7 and E8, the form `several` (the cost statement, then the metric statement, as
`main` would send them, matched by the engine) with `union` (`[L7]`, `[L8]`: one statement). Each ran
through `measure/pclient`, a client built on the vendored ClickHouse client PulsusDB uses (LZ4-compressed
answers, RowBinary), which decodes and matches the rows as the engine does and times its own CPU: 31
rounds after 3 unrecorded ones, the forms' order rotated each round. Every figure is the median over the
rounds of the sum over every node's `system.query_log` of the round's queries, initial and secondary
(`measure/lang/d9/`, query ids `d9r3-<example>-<layout>-<form>-r<round>-s<statement>`).

| measure | counter |
|---|---|
| disk read | `ReadBufferFromFileDescriptorReadBytes` (`OSReadBytes`, from the device, in the files) |
| CPU, both components | ClickHouse `UserTimeMicroseconds + SystemTimeMicroseconds` on every node, plus PulsusDB's own CPU decoding and matching the answers |
| network | `NetworkSendBytes` on every node (answers to PulsusDB and between nodes, compressed as sent), plus the statement bytes PulsusDB sends |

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

`OSReadBytes` was 0 in every round: the page cache held the data, so disk read is the bytes read from
files. Disk read is equal between the forms. `union` moves 630 to 710 fewer bytes in all (a smaller answer).
On one node `union`'s ClickHouse CPU median is 3 % (E7) and 3 % (E8) above `several`'s, within its quartiles for E7 and just above its upper quartile for E8 (250 ms against 249 ms). **On the cluster `union`
used 85 ms (E7) and 94 ms (E8) more ClickHouse CPU, about 30 %, with the quartiles apart**; the extra is
in the initial query, which runs the cost part and the metric part's initial side together
(`d9r3-e7-cluster-union-r5-s1`, 367 ms, against 128 ms and 141 ms for the two statements of `several`).
The owner revised Q8 on this figure ("yes 2 statements", 2026-12-03): on a cluster a mixed query is
sent as two statements; on one node, where one statement used 3 % more, within the quartiles for E7
and 1 ms above the upper quartile for E8, it stays one (T10, §7).

## 12. Tests

Each test is written first and fails before its part. Fixtures are §10's, written by test code; the
ingest fixtures F and the 1.4 shape are [`tid-ingest.md`](tid-ingest.md) §11's. "Statements" is the
number of statements `system.query_log` records for the request's query id.

| id | file | setup | assertion | expected | fails without the part because |
|---|---|---|---|---|---|
| Q1 | `crates/pulsus-promql/tests/costql_parse.rs` | each period form, each error of §2, `during` and `period` as metric names | parse result | §2 | no grammar |
| Q2 | `crates/pulsus-promql/tests/costql_plan.rs` | each refusal of §3; `sum by (x)`, `sum without (BillingCurrency)`, `sum`, `group by (pod)`, `topk(5, c)` | message; leaf kind; rewritten grouping | §3's tables | no rules |
| Q3 | `crates/pulsus-read/tests/live_costql_query.rs` | F, then the 1.4 shape | E1 to E4 through `/api/v1/query` and `query_range` | §9's answers; statements 1 each | no cost statement |
| Q4 | same | E1 on F | the answer against SQL written by the test over `cost_usage_focus` | equal | — |
| Q5 | same | §10's map fixture; E9 | resources; statements | `vm-3` only; 1 | no map join |
| Q6 | same | N; `http_requests_total{namespace="checkout"}` pushed to increase by 4,000 over November; E7 with `month("2026-11")` | value and labels; statements, each layout | 18 ÷ 4,000 × 1,000 = 4.5 (the idle row has no `namespace`), `BillingCurrency="USD"`, `cost_source="allocated"`; 1 on one node, 2 on a cluster | the mixed statements, the per-layout form, or §8's label rule is wrong |
| Q7 | same | rows giving `ServiceName` groups USD A 200, USD B 5, EUR C 100; `sort_desc(sum by (ServiceName) (…))` | order | USD A 200, USD B 5, EUR C 100 | sort by value only puts EUR C 100 second |
| Q8 | same | a query over an open period | `infos` | the D16 message | no annotation |
| Q9 | same | N with its map row, pods' CPU counters 1.5 cores used; E8 at 2026-11-10T12:00:00Z | value for `node="n1"`; statements, each layout | 1.00 ÷ 1.5 = 0.6667; 1 on one node, 2 on a cluster | the mixed path or the per-layout form is wrong |
| Q10 | same | N with its map row (`node` `n1`, `cluster` `c1`); HLD §2 step 3 with `S` = `checkout`, `month("2026-11")`: the `topk`, then the `group by (pod)` for (`checkout-api`, `n1`) | the series' labels and values; the pods; statements | (`checkout-api`, `n1`) 12.00 and (`checkout-worker`, `n1`) 6.00, each series carrying `cluster="c1"`; `a`, value 1; 1 each | a series leaf drops the map's labels, or a group leaf is refused |
| Q11 | same | N; `http_requests_total{pod="checkout-web-0"}` pushed rising to 1,000 by 2026-11-10T23:00:00Z; E10 at 2026-11-11T00:00:00Z | value; statements, each layout; on a cluster, each statement's result columns and the tables it reads (`system.query_log.tables`, `system.one` allowed) | 18 ÷ 1,000 = 0.018; 1 on one node; on a cluster 2: one returns the cost row's columns (`leaf`, `gid`, `gi`, `agg`, `open`) and reads `cost_usage` and `cost_resource_map` only; the other returns a `part` column whose values are exactly {1, 2} and reads only metric tables | a sample fetch is sent apart, or a cluster splits the parts another way |
| Q12 | same | fixture F delivered as 1.2 into `t1` and as 1.4 into `t3` (ingest P4); `sum by (ServiceProviderName) (effective_cost) during month("2026-11")` for each | the label's value; `focus_version` of the rows read | `"Prövider Ltd. "` in both; `1.2` and `1.4` | the CostQL label is not the view's column for one version |
| E1t | `crates/pulsus-read/tests/live_costql_estimate.rs` | §10's estimate fixture; E5 with `month("2026-12")` at 14:30; then a bill for 10:00 to 11:00; then `group by (cost_source) (…)` | E5's two values; statements; the group | billed 20.00, estimated 8.00, 1; then 22.00 and 6.00; `estimated` with value 1 | no estimate part, a second statement, an estimate overlapping the bill, or a group estimate summed |

## 13. Parts

| part | issue | builds | needs | accepted by |
|---|---|---|---|---|
| 2.1 | #925 | grammar patch G5 and `parse_query`, period resolution (§2) | — | Q1 |
| 2.2 | #925 | cost leaves, refusals and the grouping rewrite (§3); labels and matchers with the map join (§4); the cost statement and its pushed nodes (§5); the read-cache refusal | ingest 1.1, 2.1 | Q2–Q5, Q12 |
| 2.3 | #925 | mixed queries, one statement on one node and two on a cluster (§7); evaluation (§8) | 2.2 | Q6–Q11 |
| 3.2 | #926 | the estimate part (§6) | allocation 3.1 | E1t |

## 14. What this document cannot see

- D9 ran on one machine with containers sharing its disk and CPU; between-node bytes crossed a local
  network, not a data centre's.
- The metric statements are `main`'s at `9ec030c5`; a later change to them changes the padded parts.
- Fixtures are small; no cost statement was timed at a large tenant's row count beyond D19's bills.
