Archived 2026-12-07: replaced by the CostQL functional design (wiki `costql-functional-design`).

# CostQL: technical design

**Design only. Nothing in these documents is built.** Issue #923, part of the epic #921. The technical
design turns the high-level design, [`design.md`](design.md) ("the HLD"), into tables, statements, code
locations, tests and parts. The HLD's decisions D1 to D29 bind it; where #923's text differs, the HLD wins.

## 1. The documents

The owner decided on 2026-12-03 to split it (§2, S1). Each document is reviewed and passed on its own,
fits under 60 KB, and has every SQL statement it shows run, on a single node and on a two-shard cluster,
before review.

| document | covers | owns the tables | status |
|---|---|---|---|
| [`tid-ingest.md`](tid-ingest.md) | files, attempts, retries, ownership, overwrite and append, push, collection, the stage and publication | `cost_usage`, `cost_usage_stage`, `cost_deliveries`, `cost_scope_owners`, the view `cost_usage_focus` | written; every statement run (`measure/ingest/`) |
| [`tid-language.md`](tid-language.md) | CostQL's semantics and time windows, the SQL for each example, estimated cost, statement counts, D9 | none | written; every statement run (`measure/lang/`) |
| [`tid-allocation.md`](tid-allocation.md) | the resource map, allocation and the hourly timer | `cost_resource_map` | written; every statement run (`measure/alloc/`) |

## 2. The owner's decisions on #923

Taken on 2026-12-03, and W1 and W2 on 2026-12-04, in his words.

| # | decision | the owner's words |
|---|---|---|
| S1 | Split #923 into three design documents (bill ingest; the CostQL language; allocation), each reviewed and passed on its own, each fitting one comment, with every SQL statement run against a test server before review | "923 - yes" |
| Q1 | One partition per scope (D19's measurement; §4.1) | "Q1-Q8 - yes to all" |
| Q2 | Every node holds every scope (T1): an approved departure from `design.md:233`, which puts a scope on one shard | as Q1 |
| Q3 | `PULSUS_COST_RETENTION_MONTHS` is required, with no default (T15) | as Q1 |
| Q4 | Repository documents; each part's plan fits one comment | as Q1 |
| Q5 | Collection reads each file twice, so admission comes before any write (T24) | as Q1 |
| Q6 | The FOCUS 1.0 sample, and the provider's example file, are committed as adapted copies, provider names replaced, licence notices kept | as Q1 |
| Q7 | Late telemetry is found by reading `metric_landing` (`tid-allocation.md`) | as Q1 |
| Q8 | One statement for every query, a query mixing cost and metrics included; revised in the next row | as Q1 |
| Q8, revised | A query mixing cost and metrics is two statements on a cluster, the cost and the metric parts apart, after D9 measured one statement at about 30 % more ClickHouse CPU there; it stays one statement on a single node, where one statement used 3 % more, within the quartiles for E7 and 1 ms above the upper quartile for E8. A recorded exception to the one-statement rule (T10) | "yes 2 statements" (2026-12-03) |
| Q9 | A file that breaks its FOCUS version's non-null rules is stored as given; the broken rows are counted per delivery and reported (T20) | "CostQL Q9 - yes A" |
| W1 (2026-12-04) | The time window comes from the query: the selector's `[range]`, the request's `time`, `start`, `end` and `step`, and `@` and `offset`, which cost selectors now accept. `during`, the period names (`this_month`, `last_month`, `month()`, the billing-period forms) and `period()` are dropped; a billing period is the `BillingPeriodStart` label. HLD D30; `tid-language.md` §2 | "like the time range must be defined in the query, not 'billing period'"; then "yes" to dropping them |
| W2 (2026-12-04) | The window comes from the request a dashboard or API caller sends; no query hard-codes it. Examples write the range as the client's range variable (`[$__range]`, instant queries) or interval variable (`[$__interval]`, charts, equal to the step); `@` and `offset` stay valid but no example uses them. HLD D30; `tid-language.md` §2 | of an example with a fixed `@` and range: "I thought I made clear we don't do time ranges this way - it doesn't work with the promql time ranges" |

## 3. Decisions this design takes

| T1 | On a cluster every cost table is one replica set across all nodes (`/clickhouse/tables/all/`), with no `_dist` wrapper; this departs from `design.md:233` (one scope on one shard) | owner's decision Q2 | ingest §1 |
| T2 | One partition per scope (D19); the fallback is not taken | owner's decision Q1; at 7,200 partitions start-up was about 6 s slower and no merge ran (§4) | §4 |
| T3 | `cost_usage` and `cost_usage_stage` carry `auto_statistics_types = ''` | with 26.8's automatic statistics the E1 statement took 141 s on its first run and 1.35–3.55 s after; without them 0.12–0.29 s (§4) | §4 |
| T4 | ClickHouse parses every file: a pushed body through `input()`, a collected file through a ClickHouse object-storage table function | no file parser and no object-store client in PulsusDB | ingest §4 |
| T5 | After admission each file is parsed once, straight into the `cost_usage_stage` partitions of every covered scope taking something new, every file before the first swap, and each scope is published by `REPLACE PARTITION` (overwrite), `ATTACH PARTITION … FROM` (append) or `DROP PARTITION` (an emptied scope); there is no landing table | the HLD's staging (HLD §3) | ingest §6 |
| T6 | `cost_scope_owners` holds, per scope, the owner (D29) and a publication lease, as append-only versions changed by a compare-and-set on ClickHouse's insert deduplication token, quorum inserts and sequentially consistent read-backs on a cluster; the holder is the attempt id | one winner per race (ingest §5) | ingest §5 |
| T7 | Every statement of one attempt goes to one ClickHouse endpoint | the stage is local to a node | ingest §2 |
| T8 | `PULSUS_MODE=collector` is a new role and `all` includes it. The push endpoint, collection, the map builder, the allocator and the hourly timer run there | the allocator reads telemetry through the PromQL engine, which the writer role does not have | ingest §8 |
| T9 | A cost selector is answered in the database. Under `sum` or `group`, through `sum_over_time`, the statement returns the aggregation's groups; anywhere else it returns one series per distinct label set, and the evaluator does the rest | the database adds the rows; other aggregations, such as HLD §2's `group by (pod)` and `topk`, still work | language |
| T10 | Every query is one statement, but a query mixing cost and metrics on a cluster is two: the cost statement and the metric statement (owner's decision Q8 as revised) | D9 on a cluster: one statement used about 30 % more ClickHouse CPU, disk equal; on one node 3 % more, within the quartiles for E7 and 1 ms above the upper quartile for E8 (`tid-language.md` §11) | language §7 |
| T11 | The PromQL read cache never answers a plan that holds a cost selector | cost rows are not in it | language |
| T12 | Estimated cost (D14) counts the hours a mapped resource's presence series was active, from `metric_series`' hour bits, inside the resource's open billing period only | presence per hour without reading samples; an estimate stops at the period's end | language §6 |
| T13 | The allocator reads telemetry through the PromQL engine: seven range queries per publication, deduplicating scraper pairs with `max by (…, container)` | a pair of scraper replicas sends each series twice under a label naming the replica (`tid-allocation.md` §2) | allocation |
| T14 | The hourly timer re-publishes a scope when a sample of an allocation metric for one of its billed hours arrived after its publication, when the map gained a match for one of its resources, or when the tenant's weights changed; a weight change re-publishes the current and previous billing periods only | late telemetry is found in `metric_landing` by receipt time, so every late sample is acted on within an hour; older periods keep the allocation they were published with | allocation |
| T15 | `PULSUS_COST_RETENTION_MONTHS` is required by `schema/schema.sh`, with no default | owner's decision Q3; retention has no default (#497) | ingest §1 |
| T16 | Amounts, quantities and unit prices are `Decimal(38, 12)`. A statement sums in decimal and converts each group's total to `Float64` once | sums are exact, so fixture answers are exact; 26 integer digits | ingest §1, language |
| T17 | A column FOCUS allows null in any version 1.0 to 1.4 is `Nullable`, and so are the four costs; an empty field and the word `NULL` read as null; values keep their spaces | a historical null stays null (HLD §4.1); D10 | ingest §1, §4 |
| T18 | A delivery refused for ownership writes no row of any table: admission runs before the parse. Two first deliveries racing over the same scopes can leave a claim row and its give-back row | D29 | ingest §2, §5 |
| T19 | A push is one file of the pushing tenant, any number of scopes; PulsusDB spools it to find its scopes before admission | HLD §5, D29 | ingest §3, §8 |
| T20 | Ingest refuses only what the table cannot hold or a read cannot place; the declared version's non-null rules are counted per delivery and reported, the rows stored as given | the published 1.0 sample breaks 1.0's rule in 7 rows; owner's decision Q9 | ingest §4 |
| T21 | `cost_usage_focus` carries `org_id` beside 1.4's 65 columns and `focus_version` | direct SQL must be able to name the tenant | ingest §1 |
| T22 | `cost_resource_map` holds a row only for a resource a rule matched, or an operator entered | an unmatched resource reads `map_rule` empty through the left join, so E9 is unchanged and the map stays small | allocation |
| T23 | No PulsusDB code computes D24's saving; the caller computes it from the answers of HLD §2's steps 3 and 4 | D24 is arithmetic over two answers | allocation |
| T24 | Collection reads each file twice: once for its scopes before admission, once to parse it | owner's decision Q5 | ingest §3 |
| T25 | Each attempt has its own id, carried by its rows. An overwrite is skipped only when it is the scope's current content; an append parses only file revisions not yet delivered to the scope | a retry publishes nothing twice; returning to an earlier snapshot publishes it; a file added to a closed group is appended alone | ingest §6 |
| T26 | A cost selector without a range is refused, in instant and range queries alike; `sum_over_time(c[r])` is the one form (HLD D31) | PromQL gives a bare selector no window, and an instant request carries no range to lend it; reading it as `(t − step, t]` in a range query would make one expression mean a different thing on each endpoint. With `r` the client's interval variable, a chart's windows already tile its range: no double count, no gap | language §3 |

## 4. Measurements shared by the documents

Taken on 2026-12-03 on ClickHouse 26.8.21.10, on a single node and on a cluster of two shards with one
replica each, as [`measure/README.md`](../measure/README.md) describes. The bills are synthetic: 7,200
scopes (100 tenants, one provider, three accounts, 24 months) of 2,190 rows each: 15,768,000 rows at
load, and 15,840,000 after one append of 10 rows into every scope.

### 4.1 D19: one partition per scope at 7,200 scopes

A is this design (one partition per scope). B is D19's fallback: one partition per month and a
current-delivery table that every query filters through. Both took the same rows and then one append of
10 rows into every scope. Single node:

| figure | A | B | file |
|---|---|---|---|
| load, 24 inserts of 300 scopes | 120.7 s | 34.7 s | `measure/results/d19-single-{a,b}-load.txt` |
| append, 24 inserts of 300 scopes | 43.4 s | 0.8 s | same |
| active parts, partitions | 14,400, 7,200 | 48, 24 | same |
| compressed bytes per row | 28.82 | 23.49 | same |
| merges in the two minutes after the last insert | none | none | `measure/results/d19-single-{a,b}-merges.txt` |
| start to `/ping`, 3 runs | 2,256–2,905 ms | 1,733–3,747 ms | `measure/results/d19-single-a-restart.txt`, `measure/results/d19-single-b-restart-alone.txt` |
| start to the first answered `count()`, 3 runs | 8,355–9,141 ms | 1,820–3,919 ms | same |
| resident memory after the third start | 1.12 GB | 0.94 GB | same |
| E1's statement (`measure/sql/e1_outline.sql`; B with its current-delivery filter), 5 runs: duration | 122–286 ms | 15–36 ms | `measure/results/d19-single-{a,b}-e1.txt`, the last five rows |
| the same: ClickHouse user CPU | 149–264 ms | 22–47 ms | same |
| the same: rows read | 6,600 | 25,592 | same |
| one overwrite of one scope (stage table, 2,190 rows, `REPLACE PARTITION`), 10 runs | 136–447 ms | — | `measure/results/d19-single-a-deliver.txt` |

On the cluster, with A replicated to both nodes (`measure/results/d19-cluster-a-*.txt`): the load took 282.9 s and the
append 213.7 s, each insert of 300 scopes making 300 replicated parts; both nodes then held 14,400 parts
in 7,200 partitions. One overwrite of one scope took 170–1,221 ms, and the other node returned its rows
463–1,924 ms after it. The second node started to its first answered `count()` in 5,344–10,073 ms.

**What the owner decided on (Q1, T2).** Start-up is about 6 s slower at 7,200 partitions, no merge ran, and a delivery
takes 0.14–0.45 s on one node and 0.17–1.22 s on the cluster, so the start-up and merge measures D19
names are not poor. What A does cost is CPU per statement: E1's used 149–264 ms against B's 22–47 ms, most
of it, by the profile of an earlier run, in choosing among the table's 14,400 parts (inferred). That cost
grows with the number of parts; at the common size, one tenant with three accounts over 24 months, the
table has 72 partitions.

**Automatic statistics (T3).** The same E1 statement on A built with 26.8's default automatic
statistics, 7,200 parts, took 141 s on its first run after the load and 1.35 to 3.55 s on the next four,
1.29 to 3.46 s of each in `LoadedStatisticsMicroseconds` (`measure/results/d19-single-stats-e1.txt`, the last five rows);
A without them took 0.12 to 0.29 s.

### 4.2 Storage

A stored 28.82 compressed bytes per synthetic row. Every node holds every cost table (T1), so a bill of
`R` rows takes about `28.82 × R` bytes on each node: a million rows a month for 24 months is about
0.69 GB per node (inferred from the synthetic rows).

## 5. Parts

Four issues (#924 to #927) become ten parts, each its own plan of one comment or less, review, branch
and pull request within its issue. A part is accepted by its document's tests passing on both layouts.

| part | issue | builds | document |
|---|---|---|---|
| 1.1 | #924 | the tables and view, `PULSUS_COST_RETENTION_MONTHS`, the schema tests | ingest §12 |
| 1.2 | #924 | `crates/pulsus-costql`: attempts, covered scopes, parsing, the scope record, publishing | ingest §12 |
| 1.3 | #924 | the collector role, push, collection, `CostConfig` | ingest §12 |
| 2.2 | #925 | cost leaves, labels and matchers with the map join, the cost statement, the read-cache refusal | language §13 |
| 2.3 | #925 | mixed queries, one statement on a single node and two on a cluster (T10), the label rule, the marked sort, the info annotation | language §13 |
| 3.1 | #926 | the map builder and the resource-map routes | allocation §7 |
| 3.2 | #926 | estimated cost | language §13 |
| 4.1 | #927 | the allocator inside publishing; per-tenant weights | allocation §7 |
| 4.2 | #927 | the hourly timer | allocation §7 |
| 4.3 | #927 | the acceptance question on dev (HLD §8, §9); D24's saving computed by the caller (T23) | allocation §7 |
