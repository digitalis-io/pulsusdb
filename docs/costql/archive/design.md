Archived 2026-12-07: replaced by the CostQL functional design (wiki `costql-functional-design`).

# CostQL: high-level design

**Design only. Nothing in this document is built.** Issue #922, part of the epic #921. The technical
design that follows it is #923; the parts that build it are #924 to #927.

CostQL is the cost query language for FOCUS data. FOCUS is the FinOps Open Cost and Usage
Specification. PulsusDB stores cloud and SaaS bills as a fifth signal beside metrics, logs, traces and
profiles, and CostQL reads them inside the PromQL engine, so one expression can mix cost and metrics.

This document is for deciding whether the approach is right. It names tables, components and query
shapes; column types, statements and settings are #923's.

> **The name.** "CostQL" is a working name. A name and trademark search is needed before it is used in
> public. None has been done.

## 1. Decisions

"Owner" marks a decision the owner took on #921, and "owner, 2026-12-03" one he took on this
document's open questions, in his words. The others are this design's, and the owner can reverse any of
them.

| # | decision | by | section |
|---|---|---|---|
| D1 | Cost is a fifth signal, with its own tables and ingest, queried through the PromQL engine | owner | §3 |
| D2 | The data model is FOCUS 1.4 Cost and Usage: one wide table that keeps FOCUS's column names. Billing Period, Contract Commitment and Invoice Detail wait until a use needs them | owner | §4 |
| D3 | `org_id` is the first column of every cost table. The tenant is set at ingest. A per-tenant routing rule decides how one provider bill is split across tenants: whole bill, by sub-account, or by tag | owner | §5 |
| D4 | `Tags` is a key/value map; a valueless tag's value is `"true"`. The provider's `x_` columns are a second map | owner | §4 |
| D5 | Money is a decimal. Results are split by `BillingCurrency`. No currency conversion in the first version | owner | §7 |
| D6 | An overwrite delivery replaces one **scope**, a (tenant, provider, billing account, billing period), in one step, and touches no other tenant. An append delivery inserts its rows, reversing rows included. Every row records its delivery | owner | §6 |
| D7 | Sort order: tenant, billing period, service, resource id, charge period start | owner | §4 |
| D8 | A per-tenant resource map links a provider resource id to the telemetry labels of the same thing | owner | §4 |
| D9 | CostQL is built inside the PromQL engine: cost and metrics combine in one query. A query that mixes cost and metrics is sent in whichever form does less total work, not the faster one: one statement or several. Work is measured three ways, all compared for E7 and E8 by #923: disk bytes read; CPU, in PulsusDB and in ClickHouse together; and network bytes, between the database nodes and from the database to PulsusDB. If several statements do less work, that is a recorded exception to the one-statement rule for these queries | owner (#921); owner, 2026-12-03: "this generally does not need to be super fast, whatever is more efficient" | §7.4 |
| D10 | Store raw: `cost_usage` has every Cost and Usage column of FOCUS 1.0 to 1.4, the deprecated and removed ones included (`ProviderName`, `PublisherName`), each holding exactly what the file said. Exports of 1.0 to 1.4 are accepted | owner, 2026-12-03: "our storage is not focus"; "what I mean is we should store raw - so we have to have all the columns that are deprecated - is that gonna be a problem?"; "yes go with raw storage" (Q5) | §4 |
| D11 | A row's cost is spread evenly over its charge period. A time window takes the share of the row it overlaps | design | §7.3 |
| D12 | Every cost series carries `BillingCurrency` and `cost_source`. Every aggregation, ranking included, works within each (`BillingCurrency`, `cost_source`) group. Cost matched with metrics matches without them, and the result keeps the cost side's | design | §7.2 |
| D13 | A cost window selects rows by charge period, each by its share (D11). A billing period is selected by the `BillingPeriodStart` label | design; owner, 2026-12-04 (D30) | §7.3 |
| D14 | Estimated cost covers only the hours after a resource's last billed hour, at that resource's billed rate, so an estimate and a bill never count the same hour. A resource never billed has no estimate. Estimated cost is kept | design; owner, 2026-12-03: "keep it" (Q11) | §6.3 |
| D15 | Allocated cost is stored as rows of `cost_usage` in the bill's own scope, computed from the delivery's rows before they are published, after the resource map has been brought up to date from those same rows, so a bill and its allocation become visible in the same step. Direct SQL and FOCUS exports read the billed-only view `cost_usage_focus` | design; owner, 2026-12-03: "agreed" (Q3) | §6.1 |
| D16 | A response that includes a billing period still open carries an info annotation saying so | design | §6.3 |
| D17 | `BillingPeriodStart` and `BillingPeriodEnd` read as UTC instants; a window's bounds are absolute instants | design | §7.3 |
| D18 | A push writes only to the tenant in its own `X-Scope-OrgID`. Routing applies only to a bill source the operator configured | design | §5 |
| D19 | Each scope is one partition, swapped with `REPLACE PARTITION`. #923 measures start-up and merge time at about 7,200 partitions; if that is poor, partitions become per billing period and a small table names each scope's current delivery, which every query filters through | owner, 2026-12-03: "agreed" (Q6) | §3 |
| D20 | The export collector is a role of the PulsusDB binary, beside writer and reader | owner, 2026-12-03: "we will need ingestion in pulsusdb" (Q1) | §3 |
| D21 | FOCUS only. A provider that does not export FOCUS is not supported: no price lists, no converters from other bill formats | owner, 2026-12-03: "We focus on FOCUS - ignore the rest" (Q2) | §8 |
| D22 | A node's cost is divided by each pod's larger of request and use, CPU and memory weighted equally by default and settable per tenant; the unclaimed rest is an `idle` row | owner, 2026-12-03: "agreed" (Q4) | §4 |
| D23 | Four explicit cost names; no `cost` alias | owner, 2026-12-03: "explicit names" (Q8) | §7.1 |
| D24 | The saving from one size smaller is estimated as cost × (1 − needed ÷ provisioned) and marked estimated | owner, 2026-12-03: "agreed" (Q9) | §2 |
| D25 | Calendar-aligned steps (one value per month on a chart) come later; a range query's step stays a fixed length | owner, 2026-12-03: "yes later" (Q10) | §7.3 |
| D26 | Every row records the FOCUS version of its export in `focus_version`, taken from the export's metadata (`FocusVersion`) or, where the export has none, from the source's configuration or the push request. A file with no version anywhere is stored raw like any other, with `focus_version = 'unknown'`. The computed columns of §4.1 depend only on which columns hold values, so they apply to such rows unchanged. One reading does depend on the version: a stored `ChargeClass = 'Correction'` is kept exactly as written, but for an `unknown` row which of the historical definitions it follows (§4.1) cannot be known | design, following D10 | §4 |
| D27 | Differences between versions are resolved when read, by computed columns that take no storage. CostQL labels, the allocator, the map builder and `cost_usage_focus` read the computed columns, never the raw ones they replace; the map builder and the allocator, which read a delivery's rows before they are staged or inserted, apply the same expressions to those rows, for an overwrite and an append alike | design, following D10 | §4.1 |
| D28 | The provider in a scope (D6) is the export's provider, recorded per row in `source_provider` from the source's configuration or the push request, not a row's `ServiceProviderName`: one bill carries rows of many service providers, for example marketplace sellers, and that column's meaning changed in 1.3 (§4.1) | design | §4 |
| D29 | Each scope has exactly one owning source, recorded in `cost_scope_owners` against the full scope: tenant, provider, billing account and billing period, the partition key (D19, D28). The configured bill source or named push source whose delivery first reaches a free scope becomes its owner. Before its first write, a delivery's ownership is checked for every scope it would change, a scope it would empty included; if any belongs to another source, the whole delivery is refused, with an error naming the owner, and nothing is written: no rows, no ownership, no map rows. This holds for collection and push alike. An owner's overwrite must be its complete snapshot of the scope (D6). Moving a scope to another source is an operator action that rewrites that scope's row in `cost_scope_owners`, the one record admission reads | design | §5 |
| D30 | The time window comes from the request: the `time`, or the `start`, `end` and `step`, that the dashboard or API caller sends. A cost selector's range is written as the client's range or interval variable, which the client fills from the same request; no query hard-codes a window. `@` and `offset` stay valid PromQL. CostQL has no `during`, no period names and no `period()`; a billing period is the `BillingPeriodStart` label | owner, 2026-12-04: "like the time range must be defined in the query, not 'billing period'"; then "yes" to dropping `during`, the period forms and `period()`; then, of an example with a fixed `@` and range: "I thought I made clear we don't do time ranges this way - it doesn't work with the promql time ranges" | §7.3 |
| D31 | A cost selector without a range is refused, in instant and range queries alike; `sum_over_time(c[r])` is the one form | design (T26 of the technical design) | §7.2 |

## 2. The acceptance question, end to end

> "Which infrastructure of this service is costing the most, and is it over-provisioned?"

The future MCP service answers it by sending a few queries and combining the results. Each cost, metric
or log query is one statement; a query mixing cost and metrics is sent in the form that does less work
(D9).

| step | what is asked | signal | example query | today | new, and stage |
|---|---|---|---|---|---|
| 1 | What does service S run on? | metrics: pod to node and pod to workload | `count by (node) (kube_pod_info{namespace="S"})` | yes | — |
| 2 | What does each of those things cost? | cost, through the resource map | `sum by (node) (sum_over_time(effective_cost{map_rule!=""}[$__range]))` | no | cost table and ingest (1); map (3) |
| 3 | What is S's share of the shared nodes, and which of its workloads cost most? | cost allocated from metrics | `topk(5, sum by (workload, node) (sum_over_time(effective_cost{cost_source="allocated", namespace="S"}[$__range])))` names the costly pairs (W, N); then, for each pair, `group by (pod) (sum_over_time(effective_cost{cost_source="allocated", namespace="S", workload="W", node="N"}[$__range]))` lists P, the pods of W that ran on N, as the allocator resolved their owner | inputs only | allocation (4) |
| 4 | For each pair (W, N): how much of what W's pods on N ask for do they use at their peak, and how full is N? | metrics: requests and limits against use, CPU and memory, for that pair, over weeks | with `P` written as the exact list `pod=~"p1\|p2\|…"` from step 3: `sum(kube_pod_container_resource_requests{namespace="S", node="N", pod=~"P", resource="cpu"})` and the same for `kube_pod_container_resource_limits`, against `max_over_time(sum(rate(container_cpu_usage_seconds_total{namespace="S", node="N", pod=~"P", container!=""}[5m]))[$__range:5m])`; the same for memory against `container_memory_working_set_bytes`. For N: `kube_node_status_capacity{node="N"}` against `max_over_time(sum(rate(container_cpu_usage_seconds_total{node="N", container!=""}[5m]))[$__range:5m])` | yes | — |
| 5 | Are W's pods on N under strain? | metrics and logs | with the same `node="N", pod=~"P"` on every selector that carries those labels: out-of-memory kills, `sum(increase(container_oom_events_total{namespace="S", node="N", pod=~"P"}[$__range]))`; throttling per container, `sum by (pod, container) (increase(container_cpu_cfs_throttled_periods_total{namespace="S", node="N", pod=~"P"}[$__range])) / sum by (pod, container) (increase(container_cpu_cfs_periods_total{namespace="S", node="N", pod=~"P"}[$__range]))`; latency, `histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{namespace="S", pod=~"P"}[5m])))` over the requested range (P already lies on N); errors from the request counters' status label; LogQL `sum(count_over_time({namespace="S", pod=~"P"} \|~ "(?i)out of memory\|oomkilled" [$__range]))` | yes | — |
| 6 | What does S pay per core it uses? | cost and metrics in one expression | `sum(sum_over_time(effective_cost{cost_source="allocated", namespace="S"}[$__range])) / sum(rate(container_cpu_usage_seconds_total{namespace="S", container!=""}[$__range]))` | no | CostQL (2) |

The answer the epic asks for reads: "The database is 54% of checkout's infrastructure cost and averages
11% CPU; one size smaller saves about $1,400 a month with no sign of strain." Steps 2, 3 and 6 give the
first half, steps 4 and 5 the second. The saving needs the price of the smaller size, which a Cost and
Usage row does not carry; it is estimated as D24 says.

### 2.1 The telemetry half, measured on the dev cluster

Read-only SQL over `metric_labels` and `metric_samples`, tenant `''`, on 2026-12-03 at about 10:30 UTC.
CPU requested is each request series' last value in the hour, summed, so a pod that ended inside the
hour still counts. CPU used is each container usage counter's largest minus smallest value in the hour,
divided by 3,600 seconds, so a counter reset inside the hour would distort it. Memory requested and
limited are the last values in the hour, summed; memory used is each container's working set, last value
and largest value in the hour, summed. The 24-hour figures are each counter's largest minus smallest
value over 24 hours, summed. Memory figures were read at about 10:49 UTC.

| what | figure |
|---|---|
| Kubernetes nodes in `kube_node_info` | 6 |
| of those, with a `provider_id` label | 0; every one has `node`, `internal_ip` and `system_uuid` |
| CPU capacity, all nodes | 52 cores |
| CPU requested, all pods, last hour | 28.29 cores (54% of capacity) |
| CPU used, all containers, last hour | about 1.37 cores (5% of requested) |
| pod resource request series, all namespaces | 2,758 |
| one namespace, "S" here: CPU requested / used, last hour | 2.7 / about 0.13 cores (5%) |
| S: memory requested / limited / working set, last hour | 4.25 / 19 / 2.03 GiB (48% of requested); largest in the hour 2.04 GiB |
| S: container restarts, last hour, 17 series | 0 |
| S: out-of-memory events, last 24 hours, 41 series | 0 |
| S: CPU periods throttled, last 24 hours | 1,023 of 6,684,624 (0.015%); which containers they fall on was not read |
| S: latency and request series present | `http_request_duration_seconds_bucket` (150 series) and `http_requests_total` (17); not read |
| log streams with `namespace` and `pod` labels, since 2026-11-01 | 8,264 |

For S, over one hour, CPU use is about a twentieth of what S requests and memory use about half. In 24
hours there were no out-of-memory events, but S was throttled: few periods overall, and if they fall on
one container, that container is at its CPU limit at moments. These windows are too short to size
anything: step 4 reads the peak over 30 days, and step 5 adds which containers are throttled, latency
and errors, none of which was read here. And they are namespace-wide: a namespace using little on
average can hold one costly workload at its limit, which is why steps 4 and 5 ask per workload W and
node N. What the telemetry cannot say at all is what any of it costs. **No cost figure here is measured:**
there is no cost data anywhere yet, and the dev cluster's provider is not on FOCUS's list of data
generators (§8). The money figures in this document are the epic's illustration or test values.

```mermaid
sequenceDiagram
    actor U as User
    participant M as MCP service
    participant Q as Query API
    participant P as PromQL engine with CostQL
    participant L as LogQL engine
    participant C as ClickHouse
    U->>M: Which infrastructure of S costs most, and is it over-provisioned?
    M->>Q: CostQL queries: S's costliest workloads and nodes, last month, and each pair's pods
    Q->>P: query
    P->>C: one statement per query, over cost_usage
    C-->>M: cost per workload and node, per currency, marked allocated, and pod lists
    M->>Q: PromQL queries, per costly workload and its node: CPU and memory requested, limited and used, peak over 30 days
    Q->>P: queries
    P->>C: one statement per query, over the metric tables
    C-->>M: requested, limited and used
    M->>Q: PromQL queries, per costly workload and its node: out-of-memory kills, throttling per container, latency, errors
    Q->>P: queries
    P->>C: one statement per query, over the metric tables
    C-->>M: strain figures
    M->>Q: LogQL query: out-of-memory log lines of those pods
    Q->>L: query
    L->>C: one statement over the log tables
    C-->>M: line counts
    M->>Q: CostQL: S's cost per used core
    Q->>P: query
    P->>C: one statement or several, whichever does less work
    C-->>M: cost per core, per currency
    M-->>U: the costliest items, their use against requests, and any strain
```

*Figure 1. The MCP service answers the acceptance question in five steps: a set of cost queries that
name the costliest workloads, their nodes and their pods on those nodes; a set of metric queries on
those pods' and nodes' use against requests, limits and capacity; a set of metric queries on those
pods' strain; and one cost query mixed with metrics, all through the PromQL engine with CostQL; and one
log query through the LogQL engine. Each query is one statement to ClickHouse, except that the mixed
query is sent in whichever form does less work (D9); §7.4 says where `main` stands. Replies pass back through the engine and the query API; the
diagram draws them straight to the MCP service.*

## 3. Components and data flow

```mermaid
flowchart LR
    EXP["Provider FOCUS exports"] --> COL["Export collector (new)"]
    PUSH["Client pushing a FOCUS file"] --> W["Cost writer (new)"]
    COL --> W
    W -- "1. the delivery's rows" --> MB["Map builder (new)"]
    TEL[("metric, log and trace tables (existing)")] --> MB
    MB --> RM[("cost_resource_map")]
    W -- "2. the delivery's rows" --> AL["Allocator (new)"]
    RM --> AL
    TEL --> AL
    AL -- "allocated rows" --> W
    W -- "3a. overwrite: stage bill and allocated rows, swap the scope" --> CU[("cost_usage")]
    W -- "3b. append: one insert of bill and allocated rows" --> CU
    W --> CD[("cost_deliveries")]
    CU --> FV[("cost_usage_focus view: billed rows only")]
    FV --> SQL["Direct SQL and FOCUS exports"]
    CU --> ENG["PromQL engine with CostQL (extended)"]
    RM --> ENG
    TEL --> ENG
    TEL --> LQ["LogQL engine (existing)"]
    ENG --> API["Query API (existing)"]
    LQ --> API
    API --> MCP["MCP service (future)"]
```

*Figure 2. Provider exports reach the cost writer through the export collector, or a client pushes a
file to it. For each delivery the writer first gives its rows to the map builder, which matches their
resources to telemetry into `cost_resource_map`, then to the allocator, which divides node cost across
workloads using the map and the telemetry and returns allocated rows. An overwrite is then staged, bill
and allocated rows together, and its scope swapped into `cost_usage`; an append is one insert of both.
The writer records the delivery in `cost_deliveries`. The view `cost_usage_focus` shows only billed rows,
for direct SQL and FOCUS exports. The PromQL engine with CostQL reads `cost_usage`, the map and the
telemetry; the query API serves it and the LogQL engine to the MCP service.*

| component | new or existing | does |
|---|---|---|
| Export collector | new; a role of the PulsusDB binary (D20) | reads a provider's export files on a schedule, applies the source's routing rule, and hands each delivery to the writer |
| Push endpoint | new | accepts a FOCUS file for the tenant in `X-Scope-OrgID`, naming the push source it comes from (D29) |
| Cost writer | new | checks the file against the FOCUS version it declares, writes every column of it raw as the file has it (D10), converting nothing, and writes it as an overwrite or an append (§6); the 1.4 shape exists only in reads, through the computed columns and `cost_usage_focus` (D27) |
| Map builder | new | matches each `ResourceId` of a delivery to telemetry labels before the delivery is published, and once an hour re-publishes the scopes that gained matches or late telemetry (§6.1), per tenant |
| Allocator | new | divides each node's cost in a delivery across the workloads on it, by their requests and use (D22), and returns the rows to the writer |
| PromQL engine with CostQL | extended | parses, plans and answers CostQL (§7.4) |
| Query API | existing | `/api/v1/query` and `/api/v1/query_range`; CostQL needs no new route |
| LogQL engine | existing | step 5's log check |

**How the engine is meant to be used, and what this does differently.** PulsusDB's telemetry follows
the ordinary ClickHouse write shape: insert into one landing table and let views fill the rest
(`docs/ingest-one-source-table.md`). A bill is different. It arrives as whole snapshots of a billing
period, and a snapshot must replace the last one in one step. The engine's ordinary way to replace a set
of rows in one step is to write them to a staging table and run `ALTER TABLE … REPLACE PARTITION … FROM`
it, which the engine's documentation calls atomic. So the cost tables have no landing table and no
insert views. Each scope (D6) is its own partition, so that one `REPLACE PARTITION` swaps exactly one
scope (D19). That goes against the engine's advice: its documentation says not to partition by a client
identifier and to put the identifier first in the sort order instead, and this partition key starts
with the tenant. The owner chose it knowing that, with a measurement in #923 and a fallback.

## 4. Data model

| table | holds | partition | sort order | written by |
|---|---|---|---|---|
| `cost_usage` | one row per FOCUS Cost and Usage row, and one allocated row per hour, node, workload and pod (D15): every Cost and Usage column of FOCUS 1.0 to 1.4 under FOCUS's names, raw (67: 1.4's 65 plus `ProviderName` and `PublisherName`), plus `org_id`, `source_provider`, `focus_version`, `delivery_id`, `cost_source`, the `x_columns` map, the computed columns of §4.1, and for allocated rows the workload's telemetry labels | (`org_id`, `source_provider`, `BillingAccountId`, `BillingPeriodStart`) (D19, D28) | (`org_id`, `BillingPeriodStart`, `ServiceName`, `ResourceId`, `ChargePeriodStart`) | cost writer, with the allocator's rows |
| `cost_deliveries` | one row per delivery and tenant: source, mechanism, FOCUS version, billing period, file names, row count, state, time received | by month received | (`org_id`, `delivery_id`) | cost writer |
| `cost_scope_owners` | one row per scope: (`org_id`, `source_provider`, `BillingAccountId`, `BillingPeriodStart`), its owning source, since when, and who last changed it (D29) | none | (`org_id`, `source_provider`, `BillingAccountId`, `BillingPeriodStart`) | cost writer on a first delivery; the operator on a transfer |
| `cost_resource_map` | one row per tenant and billed resource: the telemetry labels that identify it, the rule that matched, first and last seen | none | (`org_id`, `ResourceId`) | map builder |
| `cost_usage_focus` | a view over `cost_usage` with `cost_source = 'billed'`, in the FOCUS 1.4 shape: 1.4's 65 columns under 1.4's names, those with a computed column (§4.1) taken from it, plus `focus_version` so a reader can tell which columns an older export could not fill | — | — | nothing; it is a view |

Rules that apply to the tables:

- **FOCUS columns keep FOCUS's names and meaning.** PulsusDB's own columns are lower case with
  underscores (`org_id`, `delivery_id`, `x_columns`), so no FOCUS column, present or future, can clash
  with one.
- **`Tags` and `AllocatedTags` are `Map(String, String)`.** A tag sent as JSON `true` is stored as
  `"true"`. **`x_columns` is a `Map(String, String)`** keyed by the provider's full column name,
  `x_` included; any other column a file carries that is no FOCUS 1.0 to 1.4 column goes there too,
  under its own name, so nothing in a file is lost.
- **The table is raw, about 67 columns wide (D10).** A column an export's version lacks is empty, which
  compresses to almost nothing, and a read touches only the columns it names.
- **The four cost amounts and the quantities are decimals.** The type is #923's.
- **On a cluster, all rows of one scope live on one shard**, so the swap of §6 happens on one shard.
- **Direct SQL reads `cost_usage_focus`, never `cost_usage`.** `cost_usage` holds allocated rows beside
  the bill, so an unfiltered sum over it counts a node's cost twice: a 24.00 bill and its 24.00 of
  allocations sum to 48.00. The view, and every FOCUS export PulsusDB offers, read billed rows only. The
  user documentation says so where it documents the tables.
- **An allocated row** carries the node, the namespace, the workload and the pod, the pod's owner resolved
  through `kube_pod_owner` and, for a ReplicaSet, `kube_replicaset_owner` (both present on dev), so a
  workload's pods are known by owner rather than by name. It carries the node's four cost amounts times the pod's share, with an idle row
  for the unclaimed rest, and `cost_source = 'allocated'`; a bill row carries `'billed'`. A selector reads
  `billed` unless asked otherwise (§7.1), so allocated rows never add to a bill's total.
- **Estimated cost has no table.** It is computed when it is read (§6.3).
- **Later:** the Billing Period, Contract Commitment and Invoice Detail datasets; budgets; forecasts.

### 4.1 What changed between FOCUS versions, and how a read normalises it

Compared on 2026-12-03 from the Cost and Usage column definitions in the FOCUS specification's
repository at tags `v1.0` to `v1.4`, and the FOCUS site's pages and changelogs. **No column's data type
changed between 1.0 and 1.4, and no column's set of allowed non-null values changed.** Whether a column
may be null changed for two columns (row "may be null" below). What did change:

| change | versions | normalised as | exact? |
|---|---|---|---|
| `ProviderName` removed; the site says `ServiceProviderName` was "introduced as a replacement for the removed ProviderName column" | `ProviderName` in 1.0 to 1.3 (deprecated in 1.3), `ServiceProviderName` from 1.3 | computed `service_provider_name` = `ServiceProviderName` if set, else `ProviderName`; the label and view column `ServiceProviderName` read it. The raw `ProviderName` and `PublisherName` stay labels under their own names, so a user can always see the value the file carried | exact for direct purchases, which most rows are. Note: for a 1.2 marketplace or managed-service purchase, `ProviderName` is the marketplace operator or the managed service provider (1.2 appendix "Origination of cost data"), not the seller that `ServiceProviderName` names from 1.3; the row does not say which kind of purchase it is, so such a row's `ServiceProviderName` label shows the operator |
| `PublisherName` removed, no replacement named | 1.0 to 1.3 (deprecated in 1.3) | none; kept raw, not in the view | — |
| `HostProviderName` added | from 1.3 | none | cannot be filled for older exports |
| six more columns added in 1.3 (eight with `HostProviderName` and `ServiceProviderName`), two in 1.4, and more in 1.1 and 1.2 (counts in §8) | — | none; empty for older exports | cannot be filled |
| `ChargeClass`'s one value, `Correction`, means a correction to charges invoiced in previous billing periods (1.0), to a previously invoiced billing period (1.1 to 1.3), to a previously closed billing period (1.4) | all | none; same value | the row cannot tell which meaning applied |
| may be null: `PricingCurrency` and `PricingCurrencyEffectiveCost` may be null in 1.2 and 1.3, not in 1.4 | 1.2, 1.3 | none; a null stays null, also in the view | no rule in the specification fills them |
| reclassifications with no effect on values: `ConsumedUnit` from metric to dimension (1.1); `InvoiceId` from recommended to conditional (1.4); the column type wording of `AllocatedMethodDetails` and `ContractApplied` (1.4) | — | none needed | — |

The resource map is what lets cost meet telemetry. A billed `ResourceId` names the provider's resource;
the map gives the labels that resource has in metrics and logs:

| billed resource | matched by | telemetry labels it gains |
|---|---|---|
| a Kubernetes node's VM | `kube_node_info`'s `provider_id`, when the cluster sets it | `node` |
| a VM with no `provider_id` | `ResourceName` or `ResourceId` equal to a node's name, internal IP or system UUID | `node` |
| a VM running a node exporter | `ResourceName` equal to the exporter's host name | `instance` |
| a managed database | its id or name in an exporter's label, by a per-provider rule | that exporter's labels |
| a manual entry | the operator, through an API in #923 | as given |

A resource no rule matches stays in every answer. It has no telemetry labels and an empty `map_rule`,
so `{map_rule=""}` lists it (§7.5, E9). On the dev cluster today only the second row could match nodes:
no node has a `provider_id` (§2.1).

## 5. Multi-tenancy

| how the rows arrive | their tenant |
|---|---|
| a push | the request's `X-Scope-OrgID`, under the rule metrics, logs and traces use (`docs/architecture.md` §2.4). No routing |
| a configured bill source, rule "whole bill" | the source's tenant |
| a configured bill source, rule "by sub-account" | the tenant the rule names for the row's `SubAccountId`; any other row goes to the source's tenant |
| a configured bill source, rule "by tag" | the tenant the rule names for the row's value of one tag key; any other row goes to the source's tenant |

**One source owns each scope (D29).** Two sources writing the same scope would each replace the other's
rows on overwrite: for example two exports of different sub-accounts of one billing account. So each scope
has one owner, recorded in `cost_scope_owners` against the full scope; the first source to deliver to a
free scope becomes its owner. Before anything is written, every scope a delivery would change, one it
would empty included, is checked against that record, and a delivery that touches any scope owned by
another source is refused whole, by the collector and the push endpoint alike, with an error naming the
owner. A second
export of one billing account is configured as one source covering the whole account, or routed by
sub-account from that one source.

No row is dropped by routing. A row with no matching rule goes to the source's own tenant, so the bill
owner can see what was not routed.

```mermaid
flowchart LR
    BILL["Bill from provider P, billing account A, November"] --> RULE{"Routing rule of the source: by sub-account"}
    RULE -- "SubAccountId s1" --> T1["Scope: tenant t1, P, A, November"]
    RULE -- "SubAccountId s2" --> T2["Scope: tenant t2, P, A, November"]
    RULE -- "any other sub-account" --> T0["Scope: tenant t0, the source's own, P, A, November"]
    PUSHED["File pushed with X-Scope-OrgID t3"] --> T3["Scope: tenant t3, P, A, November"]
```

*Figure 3. A configured source's routing rule sends each row of one bill to a tenant by its sub-account,
and every row the rule does not name to the source's own tenant; each tenant's rows form that tenant's
scope for the provider, billing account and billing period. A pushed file goes only to the tenant
in its header.*

What a delivery can change, and what it cannot:

- A delivery changes only scopes of tenants its source routes to, or of the pushing tenant.
- When a re-delivered bill routes no rows to a tenant that had some before, that tenant's scope is
  replaced with an empty one, so stale rows do not survive a routing change.
- Each tenant's scope is swapped on its own. Two tenants of one bill can be one delivery apart for a
  moment; each still sees a whole bill, and no query reads two tenants.
- Cost and telemetry are joined only within one tenant. A bill must be routed to the tenant whose
  telemetry it is about.

## 6. Corrections and late data

### 6.1 The two delivery mechanisms

FOCUS 1.4 names two delivery mechanisms and three correction styles (FOCUS 1.4 §4.1 and §4.8). A
provider may use overwrite for an open billing period and append for a closed one.

| delivery | FOCUS correction style | written as | a reader sees |
|---|---|---|---|
| overwrite | Replacement | each tenant's scope is replaced in one step, by `REPLACE PARTITION` from a staging table (D19) | the previous snapshot whole, then the new snapshot whole (one replica case aside, §6.2) |
| append | Delta or Ledger | the rows are inserted into their scope; reversing rows carry the opposite sign and sum away as inserted | the scope with the new rows added |

Every row carries its `delivery_id`. Each source states its mechanism per billing period state, because
FOCUS before 1.4 does not require a provider to state one, and 1.4 states it in documentation rather
than in the file. An overwrite of a scope replaces everything in it, appended rows included, as
FOCUS 1.4 §4.8 requires of an overwrite.

**A bill and its allocation change together.** Before a delivery is published, the map builder matches
its resources to telemetry, reading the delivery's rows through the computed expressions of §4.1 as
every later reader does, for an overwrite and an append alike, and writes any new matches to `cost_resource_map`; then the allocator
computes the allocated rows from the delivery's rows and that map, and they are staged beside the bill,
so the one swap that publishes a bill publishes its allocation (D15). The map is brought up to date
first because a new node's first bill is also the first time its `ResourceId` is seen; allocating
before matching would leave that node's cost unallocated. Map rows are written before the swap, not
with it: a match states a fact about a resource and its telemetry, not about the delivery, so if the
same `ResourceId` is already in a published bill it gains its telemetry labels a little early, and they
are right; if the delivery fails, the match stays and is still right. A reader mid-correction sees the
previous bill with the previous allocation, then the new bill with the new allocation, never one with
the other. An append delivery's allocated rows go in
the same insert as its bill rows. Late changes are re-published by the map
builder's hourly timer: once an hour it collects the scopes where telemetry for a billed hour arrived,
the map gained a match for a published resource, or the allocation rule changed since the scope was
last published, and stages and swaps each of them once (bill rows copied, allocation recomputed). So a
scope is re-published at most once an hour however many changes arrive; when nothing changed, the timer
writes nothing. Until then readers see the allocation as last published.

**An empty scope.** When a re-delivered bill leaves a tenant no rows (§5), there is nothing to stage, and
the engine refuses `REPLACE PARTITION` from an empty source by default
(`allow_replace_partition_from_empty_source`). The writer empties that scope
with `ALTER TABLE … DROP PARTITION`, which is one step as well.

### 6.2 What an observer sees when one part lands and another does not

| what fails | what is stored | what a reader sees | what happens next |
|---|---|---|---|
| the staging insert, part way | a partial staging table; the live scope unchanged | the previous snapshot | the delivery is marked failed and retried whole |
| the process stops after tenant t1's swap and before t2's | t1 new, t2 old | each tenant a whole bill: t1 new, t2 previous | the delivery is retried; swapping t1 again with the same rows changes nothing |
| a replica has not applied a swap yet | that replica holds the previous rows of the scope | a read on that replica sees the previous snapshot whole | the replica applies the swap |
| a replica applying a swap already holds some but not all of the new parts, for example after a restart part way (the cause is inferred; the engine's source logs this case as "REPLACE PARTITION will not be atomic") | that replica has some new parts beside the old | a read on that replica in that moment can see part of each snapshot | the replica finishes the swap; no other replica is affected. This is the one case where a reader can see half a restatement; it needs a replica interrupted during a swap, so the design accepts it rather than adding a read-side check |
| an append insert times out and is retried | the rows once: the insert carries a token of the delivery and file, which the engine deduplicates, and a delivery already marked applied in `cost_deliveries` is not inserted again | the rows once | — |
| `cost_deliveries` is not updated after a swap | the swap stands | the new snapshot | the delivery shows "staged" and is retried; the retry is a no-op swap |

Readers never read `cost_deliveries` to get a right answer, so a failure there costs provenance only.

### 6.3 While a billing period is open

- A query sees the last overwrite applied for the period, plus every append since. A later delivery can
  move a figure up or down.
- A provider's bill lags its usage. The size of the lag is the provider's and is not measured here.
- `cost_source="estimated"` fills that lag for mapped resources that have a bill: the resource's last
  billed hourly cost times each hour after its last billed hour in which its telemetry was present. It
  reads only FOCUS rows and telemetry. A resource never billed has no estimate (D21). The estimate starts
  after the last billed hour, so when the next delivery bills an hour, the estimate for that hour goes
  away (D14).
- A response whose rows include a billing period with `BillingPeriodEnd` after now carries an info
  annotation, for example `billing period 2026-12 for provider P is open; figures may change`. It is
  worked out from the rows the statement read; nothing extra is read.
- Late usage for a closed period arrives, under FOCUS, as rows with `ChargeClass = "Correction"` in a
  later billing period. A window over the old month includes them; a `BillingPeriodStart` filter on the
  old period does not (D13). Figure 4 shows both.

```mermaid
sequenceDiagram
    participant PR as Provider P
    participant W as Cost writer
    participant N as Scope t1, P, A, November
    participant D as Scope t1, P, A, December
    participant R as Reader of tenant t1
    PR->>W: Delivery 1, overwrite of November, 300 USD
    W->>N: stage delivery 1, then replace in one step
    R->>N: November billing period
    N-->>R: 300 USD
    PR->>W: Delivery 2, overwrite of November, 250 USD and 10 EUR
    W->>N: stage delivery 2
    R->>N: November billing period, during staging
    N-->>R: 300 USD, still delivery 1 whole
    W->>N: replace in one step
    R->>N: November billing period
    N-->>R: 250 USD and 10 EUR
    PR->>W: Delivery 3, append in the December billing period, a November correction of -30 USD
    W->>D: insert
    R->>N: November billing period
    N-->>R: 250 USD and 10 EUR, unchanged
    R->>N: calendar November, which also reads D
    N-->>R: 200 USD and 10 EUR
```

*Figure 4. Tenant t1's November billing period is overwritten twice and then corrected by an append in
December. A reader sees delivery 1 whole until delivery 2's swap, then delivery 2 whole. The correction
changes calendar November and leaves the November billing period as delivered. The figures are fixture
F's (§9).*

## 7. CostQL

### 7.1 What a cost series is

| name | FOCUS column it sums |
|---|---|
| `billed_cost` | `BilledCost`: what is invoiced |
| `effective_cost` | `EffectiveCost`: billed cost with commitment purchases spread over their use |
| `list_cost` | `ListCost`: at public list prices |
| `contracted_cost` | `ContractedCost`: at the prices negotiated in a contract |

These four names are reserved in every tenant: a metric with one of them cannot be read. The epic's
`cost{…}` is spelt `effective_cost{…}` here (D23).

A cost series' labels are every FOCUS 1.4 dimension column that has a value, under its 1.4 name and read
through its computed column where §4.1 gives one (`ServiceName`, `RegionId`, `ServiceProviderName`, …);
the raw `ProviderName` and `PublisherName`, where a file has them, under their own names; every tag under its key, every `x_` column under its
name, the telemetry labels the resource map adds and `map_rule`, the map rule that matched (§4), and two
labels CostQL sets:

| label | values | meaning |
|---|---|---|
| `BillingCurrency` | the row's currency | amounts in different currencies are never added |
| `cost_source` | `billed` (default), `estimated`, `allocated` | where the figure comes from: the provider's bill, PulsusDB's estimate (§6.3), or PulsusDB's allocation of the bill (§4) |

A selector with no `cost_source` matcher reads `billed` only, so no figure is an estimate unless it was
asked for. A tag whose key is a FOCUS column name is read as the FOCUS column. A tag key that is not a
plain label name is written in quotes, as PromQL allows for UTF-8 label names: `{"team.name"="pay"}`.

### 7.2 Rules that differ from PromQL

| rule | why |
|---|---|
| every aggregation over cost series groups by `BillingCurrency` and `cost_source` as if both were in its `by`, and drops them from any `without`. This includes `topk`, `bottomk`, `limitk`, `quantile`, `min`, `max` and `count_values`: a ranking ranks within each (currency, source) group | D5; a sum never mixes dollars with euros or a bill with an estimate, and a ranking never puts euros beside dollars as if comparable |
| `sort` and `sort_desc` over cost series order by `BillingCurrency`, then `cost_source`, then value | an ordered list never interleaves currencies |
| a cost name needs a range: `sum_over_time(effective_cost[$__range])`; a bare selector is a `400` (D31). `@` and `offset` move its window as for any selector | an amount has no "latest value" |
| `sum_over_time` is the only function a cost range selector takes; any other is a `400` | the other `_over_time` functions have no meaning for amounts |
| cost against metrics: the two cost labels take no part in matching and are copied to the result from the cost side | cost per request needs no `ignoring(…)`; the result still says its currency and source |
| cost against cost: the two labels take part in matching | two currencies or two sources never combine |

### 7.3 Time windows

The window comes from the request (D30): the time range a dashboard or API caller sends. At each
evaluation time `t`, `sum_over_time(effective_cost[r])` reads `(t − r, t]`, `t` being the request's
`time`, or each step of a range query. Examples write `r` as the client's range variable, `[$__range]`,
which the client replaces with the length of the range it requests, sending the range's end as `time`;
a chart is a range query whose `r` is the client's interval variable, `[$__interval]`, sent with the same
value as the step, so the steps' windows tile the range. A point at `t` covers `(t − step, t]`, as in any
PromQL range query: a daily breakdown of exactly `(S, E]` requests its first point at `S + step` and its
last at `E`. `@` and `offset` are valid PromQL and work on cost
selectors, but no example relies on them. A billing period is a label: `billed_cost{BillingPeriodStart=
"2026-11-01T00:00:00Z"}` over a requested range holding every charge period of those rows gives the
November invoice, and so does summing `BilledCost` by `BillingPeriodStart` over `cost_usage_focus` in SQL.

The share of a row in a window is its amount times the length of the overlap divided by the length of
its charge period. A row whose charge period has no length counts whole if its instant lies in the
window.

### 7.4 Where it plugs in

| layer | today | CostQL adds |
|---|---|---|
| parser: `vendor/promql-parser/src/parser/promql.y` | postfix modifiers in the `anchored_expr` and `smoothed_expr` productions; duration functions `start()`, `end()`, `step()`, `range()` | nothing: ranges, `@` and `offset` are PromQL's own |
| planner: `crates/pulsus-promql/src/plan.rs` | `SelectorSpec`, one per selector, in `QueryPlan` | a selector whose source is the cost tables, with its range, `@` and `offset`; the cost rules of §7.2, applied when planning: every aggregation whose input holds a cost selector gets `BillingCurrency` and `cost_source` added to its `Grouping` (`by`), or removed from it (`without`), or a `by` of the two where it had none; a `sort` or `sort_desc` over cost is marked to order by the two labels first |
| reader: `crates/pulsus-read/src/metrics/exec.rs` and `grouped_sql.rs` | `MetricsEngine` sends the statements; `join_aggregate_fetch` already writes one statement that reads two selectors and matches them | a cost part of the statement over `cost_usage` and `cost_resource_map`, with the share of §7.3 computed in it |
| evaluator: `crates/pulsus-promql/src/eval` | every PromQL function and operator; an aggregation with no grouping is one anonymous group (`group_key` in `eval/aggregation.rs`) | aggregation unchanged, because the planner has already rewritten the grouping and the pushed statement reads the same `Grouping`; `sort_vector` in `eval/labels.rs`, which today orders by value only, is changed to order a marked sort by `BillingCurrency`, then `cost_source`, then value; the cost labels' matching rule in binary operators |
| annotations: `crates/pulsus-promql/src/annotations.rs` | the response's `warnings` and `infos` | the open-period info of §6.3 |
| tenant: `crates/pulsus-model/src/tenant.rs` | `Tenant`, the validated `X-Scope-OrgID` | nothing: every cost read carries `org_id = <tenant>`, as metric, log and trace reads do |

New modules and test files are named `costql`, as the other languages' are named after them.

**Statements per query.** A CostQL query over cost alone is one statement. A query mixing cost and
metrics is one statement on a single node and two on a cluster, the cost part and the metric parts
apart, as D9's measurement led the owner to decide (`technical-design.md`, Q8 revised).

### 7.5 Example queries

E1 to E6 and E9 are one statement each; E7 and E8 are one on a single node and two on a cluster. Every
result is split by `BillingCurrency` and `cost_source`. E4 and E8 are range queries; the others are instant
queries at the end of the requested range.

| # | query | answers |
|---|---|---|
| E1 | `sum by (RegionId) (sum_over_time(effective_cost{ServiceName="Virtual Machines"}[$__range]))` | the epic's example, with FOCUS's label names: one compute service's effective cost per region over the requested range |
| E2 | `sum by (BillingAccountId) (sum_over_time(billed_cost{BillingPeriodStart="2026-11-01T00:00:00Z"}[$__range]))` | what each billing account's November billing period invoices, for a requested range holding its charges |
| E3 | `sum(sum_over_time(list_cost[$__range])) - sum(sum_over_time(effective_cost[$__range]))` | what discounts and commitments saved against list prices over the requested range |
| E4 | `sum by (ServiceName) (sum_over_time(effective_cost[$__interval]))`, a range query at a one-day step, `[$__interval]` sent as `[1d]` | the daily cost trend per service |
| E5 | `sum by (cost_source) (sum_over_time(effective_cost{cost_source=~"billed\|estimated"}[$__range]))`, the range requested from the month's start to now | month to date: the bill so far, and the estimate for hours not billed yet, with the open-period info |
| E6 | `topk(5, sum by (namespace, workload) (sum_over_time(effective_cost{cost_source="allocated"}[$__range])))` | the five workloads that cost most in each billing currency: with two currencies, up to ten series, five per currency |
| E7 | `sum(sum_over_time(effective_cost{cost_source="allocated", namespace="checkout"}[$__range])) / sum(increase(http_requests_total{namespace="checkout"}[$__range])) * 1000` | the epic's cost per 1,000 requests, both sides over the same window |
| E8 | `sum by (node) (sum_over_time(effective_cost[$__interval])) / (sum by (node) (max by (node, namespace, pod, container) (increase(container_cpu_usage_seconds_total{container!=""}[$__interval]))) / 3600)`, a range query | each node's cost per used core-hour: the interval's cost over the core-hours used in it (`increase` of the CPU-seconds counter ÷ 3,600), the same at any resolution; `max by (…, container)` keeps one value per container where two scraper replicas send the same series. It assumes one CPU counter per container, as the default exporter gives; if counters are split per CPU, or a container restarts under a new container ID within an interval, it takes one part: sum the per-CPU parts, or keep the container ID |
| E9 | `sum by (ResourceId, ServiceName) (sum_over_time(effective_cost{map_rule=""}[$__range]))` | the billed resources the map did not match, with their cost |

E1's statement, in outline (#923 writes the exact text and the pruning on `BillingPeriodStart`):

```sql
SELECT RegionId, BillingCurrency, 'billed' AS cost_source,
       sum(EffectiveCost * if(ChargePeriodEnd = ChargePeriodStart, 1,
           dateDiff('second', greatest(ChargePeriodStart, {start}), least(ChargePeriodEnd, {end}))
           / dateDiff('second', ChargePeriodStart, ChargePeriodEnd))) AS value
FROM cost_usage
WHERE org_id = {tenant}
  AND cost_source = 'billed'
  AND ServiceName = 'Virtual Machines'
  AND ChargePeriodStart <= {end} AND ChargePeriodEnd > {start}
  AND (ChargePeriodStart < {end} OR ChargePeriodEnd = ChargePeriodStart)
GROUP BY RegionId, BillingCurrency
```

## 8. Ingest sources

**No provider exports FOCUS 1.4 today.** The FOCUS site's list of data generators, read on 2026-12-03,
names 19, and the latest version each supports is:

| FOCUS version | generators |
|---|---|
| 1.4 | none |
| 1.3 | 6, among them a European cloud provider, two data-warehouse and data-platform services, a database service and a web-hosting platform |
| 1.2 | 8, among them the three largest public clouds, three other cloud providers and an in-memory database service |
| 1.0 | 5: three cloud providers, an edge network and a GPU cloud |

So the writer accepts 1.0 to 1.4 and stores each file raw (D10); differences are normalised when read
(§4.1). Of 1.4's 65 columns an older export cannot fill: 1.0, 23; 1.1, 16; 1.2, 9; 1.3, 2, counting
`ServiceProviderName` as filled from `ProviderName` through the computed column.

| how a bill arrives | collected by |
|---|---|
| export files a provider writes to object storage on a schedule | the export collector, reading the source's bucket or container |
| a provider that offers FOCUS only as a table in its own data warehouse (inferred for one provider; #923 checks each) | the export collector, through that warehouse's export to files |
| anything that can produce a FOCUS file | the push endpoint |

**A provider that does not export FOCUS is not supported (D21).** The dev cluster's provider is one: it
is not in the list above (§11). The acceptance test (#927) still runs on dev, because it needs only a
FOCUS file:

1. A FOCUS 1.4 file for the dev cluster's nodes is generated from the provider's published hourly
   prices and the hours each node was present in telemetry, and pushed into a test tenant. The test
   names it a generated bill; its figures are list prices, not an invoice.
2. The resource map matches the file's resources to nodes by name (§4).
3. The acceptance question is asked of that tenant, and every stage after ingest runs as it would on a
   provider's own bill.

Ingest's two-provider test (#924) uses the FOCUS project's published sample data, which is FOCUS 1.0
and so also tests the version mapping, and any provider sample export #923 can obtain.

## 9. Stages and acceptance tests

Fixture F is shared by stages 1 and 2. Tenant `t1`, provider `P`, billing account `A`; amounts are
`EffectiveCost`, in USD unless marked.

| delivery | mechanism, billing period | rows (resource, charge period, amount) |
|---|---|---|
| 1 | overwrite, 2026-11 | n1, Nov 10 00:00 to Nov 11 00:00, 100; n2, same day, 120; n3, same day, 80 |
| 2 | overwrite, 2026-11 | n1 and n2 on delivery 1's day, 100 and 110; n4, Nov 30 12:00 to Dec 1 12:00, 40; n1, Nov 10 to 11, 10 EUR. n3 is omitted |
| 3 | append, 2026-12 | n2, Nov 10 to 11, -30, `ChargeClass = "Correction"` |
| — | tenant `t2`, overwrite, 2026-11 | n9, Nov 10 to 11, 70 |

Expected values, each worked out by hand from this table, and what a wrong build answers instead:

| query, after deliveries 1 to 3 | expected | a build that … answers |
|---|---|---|
| `sum(sum_over_time(effective_cost{BillingPeriodStart="2026-11-01T00:00:00Z"}[$__range]))`, tenant t1, range 2026-10-01 to 2027-01-01 | 250 USD; 10 EUR | appends delivery 2 to delivery 1: 550 USD. Mixes currencies: 260 |
| `sum(sum_over_time(effective_cost[$__range]))`, t1, range November | 200 USD (100 + 110 + 20 + -30); 10 EUR | counts n4 whole: 220. Selects by billing period: 250 |
| `sum(sum_over_time(effective_cost{BillingPeriodStart="2026-12-01T00:00:00Z"}[$__range]))`, t1, range 2026-11-01 to 2027-02-01 | -30 USD | — |
| `sum(sum_over_time(effective_cost[$__range]))`, t1, range December | 20 USD (n4's second half) | counts n4 whole in November: 0 |
| the first query, tenant t2 | 70 USD | lets t1's deliveries touch t2: anything else |
| the first query, repeated while delivery 2 is applied | 300 USD or 250 USD, nothing else | swaps in pieces: another figure |

| stage | issue | delivers | accepted when |
|---|---|---|---|
| 0 | #922, #923 | this design; the technical design | both merged; it waits on no open question |
| 1 | #924 | `cost_usage`, `cost_deliveries` and `cost_scope_owners`, single node and cluster; the writer, the push endpoint, the export collector; routing; FOCUS 1.0 to 1.4 | fixture F's rows load and read back with these totals by direct SQL; the swap test above sees only 300 or 250; the published 1.0 sample and a second provider's file load; fixture F's whole delivery sequence (deliveries 1 to 3 and tenant t2's) run twice, once written as FOCUS 1.2 files into tenants t1 and t2 and once as FOCUS 1.4 files into two other tenants, gives the hand-worked answer to every row of the expected-values table in both; in the 1.2 files every row carries `ProviderName` `"Prövider Ltd. "` (non-ASCII, trailing space) and `PublisherName` the same, and no `ServiceProviderName`, while the 1.4 files carry `ServiceProviderName` `"Prövider Ltd. "`: the `ServiceProviderName` label reads `"Prövider Ltd. "` in both (the direct-purchase fallback), and the raw `ProviderName` and `PublisherName` of the 1.2 rows read back byte for byte as written, empty in the 1.4 rows; `focus_version` reads `1.2` and `1.4`; a file with a column in no FOCUS version keeps it in `x_columns`; a file with no version anywhere loads, with `focus_version = 'unknown'`; a second source delivering to a scope another source owns is refused and the owner's rows are unchanged; one delivery from source B routed to two scopes, one free and one owned by source A, is refused whole: neither scope's rows change, and `cost_scope_owners` is unchanged (the free scope stays unowned); the same holds when the owned scope is one the delivery would empty |
| 2 | #925 | CostQL: the four names, the labels and rules of §7, windows from the query, mixing with metrics | every row of the expected-values table, through `/api/v1/query`; E1 equals a hand-written SQL sum over the same rows; E7 over F plus a request counter with a known increase equals the hand-worked figure; the query log shows one statement for each of E1 to E6 and E9, and for E7 and E8 one on a single node and two on a cluster |
| 3 | #926 | `cost_resource_map` and the map builder; estimated cost | three billed nodes, two with telemetry: two matched and one listed by E9. A node billed up to 10:00 at 2.00 an hour and present in telemetry until 14:00: estimate 8.00; after a delivery bills 10:00 to 11:00 at the same 2.00, estimate 6.00 and billed plus estimated unchanged. Both refusal cases of stage 1 again, with the free scope's rows carrying a resource that would add a row to `cost_resource_map` if admitted: the map is unchanged |
| 4 | #927 | the allocator, allocated rows and `cost_usage_focus` | a node of 4 cores and 8 GiB costing 24.00 for a day, with pod a requesting 2 cores and 4 GiB and pod b 1 core and 2 GiB, each using less than it requested: a 12.00, b 6.00, idle 6.00, summing to 24.00 under any CPU and memory weighting (a build that splits by pod count answers 12.00, 12.00 and 0). A re-delivery that changes the node's cost to 20.00: a reader polling during it sees 24.00 with a 12.00/6.00/6.00 split, or 20.00 with 10.00/5.00/5.00, never one bill with the other's split. A node whose first bill is this delivery is matched and allocated in the same publication (its allocated rows sum to its cost, not 0). `sum(EffectiveCost)` over `cost_usage_focus` returns 24.00 (a build without the view's filter: 48.00). Then the acceptance question answered on dev as §8 describes, with the measured figures written into the issue |
| later | — | forecasts, waste and savings estimates, budgets, anomaly detection | — |

## 10. Risks and open questions

No open questions remain. All were decided on 2026-12-03 and are recorded in §1: Q1 (D20), Q2 (D21),
Q3 (D15), Q4 (D22), Q5 (D10), Q6 (D19), Q7 (D9), Q8 (D23), Q9 (D24), Q10 (D25), Q11 (D14).

Risks, each owned by #923:

- **Resource ids differ by provider.** A provider's `ResourceId` can be an id, a name or a full resource
  path. The map needs a rule per provider, and E9 shows what no rule matched.
- **The FOCUS OpenTelemetry conventions.** The FOCUS project opened a registry for `focus.*`
  OpenTelemetry attributes in 2026-10; it had no conventions registered on 2026-12-03. When it does, the
  map should read them rather than a PulsusDB invention.
- **What the FOCUS site says on 2026-12-03 will change.** §8's table is a reading on that date.

## 11. What this design cannot see

- How each provider delivers (overwrite or append, how often, how late) is not read from the providers
  here; #923 reads each provider's documentation.
- The dev provider was identified from one host's hardware vendor; the Kubernetes nodes were not checked.
