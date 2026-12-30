# Charges, limits, refusals, and the process budget

Two different quantities bound a PromQL request:

| quantity | unit | scope | purpose |
|---|---|---|---|
| **charge** | rows: samples, runs, group-steps | one request | the user-facing `MetricSamples` limit, `PULSUS_PROMQL_MAX_SAMPLES` (default 50,000,000) |
| **budget** (target, step P1) | bytes held | the whole reader process | the process's protection: a request that would exceed it is refused, not answered by an abort |

## 1. Charges today

`SampleBudget` (`metrics/exec.rs:477`) is a per-request counter. `charge_one` admits the row while fewer than `cap` rows are admitted, else returns `MetricSamples { cap }` (`exec.rs:502`). Exactly `cap` charges succeed. Rows are charged **as they drain**, so a refusal happens at the row that crosses the cap, mid-statement.

| statement | charged rows (today) | where |
|---|---|---|
| listed, lookup, fan-out and index reads | every sample row; label rows (arm 2) and the count row (arm 4) never | `exec.rs:3396` (`read_labelled`) and the dispatcher's drain, `dispatch.rs:590` |
| the merged listed read | each row once per read that holds it, so a series held by two reads costs two | `exec.rs:3514` |
| a routed read | arms 0, 1 and 3, except run rows (ID 0) | `exec.rs:4160` |
| the raw re-read of a routed selector | arms 1 and 3 | `exec.rs:4123` |
| pushed range, join, grouped | every returned row, sentinels included; for statement R inside, `MemCharge` and `RangeCharge` (`exec.rs:6689`, `:6784`) | `exec.rs:6725`–`6831` |
| a lookup statement | none | `fetch_series_rows` passes no budget |

**Target (step 5).** Each `Statement` carries a `ChargeRule` set by its shape, and one drain applies it. The seven call sites above become one.

## 2. Limits and refusals

| limit | setting | refusal | stage |
|---|---|---|---|
| samples | `max_samples` | `422` `MetricSamples` | drain |
| `info()` series | `max_info_series` | `422` `InfoCardinality` | S (listed), drain (statement count row) |
| metric names in a fan-out | `max_metric_fanout` | `422` `MetricFanout` | S |
| cache entries scanned by a fan-out | `max_cache_scan` | `422` `CacheScan` | S |
| series of a name-less selector | `cache_max_series` | `422` `NamelessSelectorUnresolvable` | drain |
| statement text | 8 MiB (`MAX_QUERY_TEXT_BYTES`, `querytext.rs:54`) | today a decline to another route; target: external data (P3) | render |
| ClickHouse memory per statement | `PULSUS_PROMQL_READ_MAX_MEMORY_BYTES` as `max_memory_usage` | `422 execution` (code 241, `dispatch.rs:169`) | ClickHouse |

**Order.** Stage S's refusals are raised after its lookup phase, first in selector order. Drain refusals come at the row that crosses the limit. Target steps keep this order. Where a step cannot (P2, the matching error), it declares the change.

## 3. The process budget (target, step P1, issue #990)

### 3.1 Why a per-request row count is not enough

On dev, one request for `histogram_quantile(0.99, sum by (le) (rate(apiserver_request_duration_seconds_bucket[5m])))` over 20 h at 120 s read 25,059,531 level rows (2.46 GB) into the reader:
- the push was declined (`SplitListedMembers`, `exec.rs:3812`);
- 25 million rows is under the 50,000,000 cap;
- the process was killed at its 2.2 GB memory limit.

Three gaps:
- the cap is in rows, not bytes;
- each request has its own allowance (`SampleBudget::new` per evaluation, `exec.rs:1244`);
- the evaluator's own allocations are not counted (a subquery's inner grid, `pulsus-promql/src/eval/mod.rs:1132`).

### 3.2 Design

One **process-wide pool of held bytes**. Its size defaults to half the reader's memory limit (its cgroup limit when set), with a setting to override it. Every PromQL request draws from it:

| when | charge | arithmetic |
|---|---|---|
| before dispatch, when the plan knows the size | the estimate | `Σ over listed selectors: series × ⌈window ÷ scrape⌉ × 24 bytes`, where 24 bytes is one decoded float sample. If it does not fit what the pool has free, `422 execution` before any statement is sent |
| while draining | each row at its decoded size: a float sample 24 bytes, a histogram sample its arrays, a label row its text | at the existing drain sites |
| while evaluating | each step's materialised points, at the evaluator's step granularity | a counter passed to `evaluate_cancellable` |
| at the end of the request | all of it | released |

Past the pool, the request is refused with `422 execution` and its charges are released, so other requests keep working.

**Granularity, stated.** Scratch inside one evaluator step (one aggregation's temporary vector) is not counted; it is bounded by one step's points. This follows the owner's rule that memory is counted at the evaluator's step granularity, never per allocation (2026-12-05).

### 3.3 What the pool bounds

Under invariant I7, PulsusDB holds only:
- the answer of a query that does not aggregate;
- pushed statements' outputs (one row per group per step);
- the named residue.

The residue is: F6 (a pushed node's own native histograms), `count_values`, subqueries, `info()`, `by (__name__)` over a range function, `fill`, set-operator joins, grid overflow, and aggregates over other functions. The pool bounds all three, so a dashboard cannot exhaust the reader through any of them.

## 4. Invariants

- **C-1.** A charge is decided by the statement's `ChargeRule`, never by the call site.
- **C-2.** A node's charge is the same however its statements are split ([slicing.md](slicing.md)).
- **C-3.** The pool's held bytes return to zero when a request ends, whether it succeeds, is refused, or is cancelled.
