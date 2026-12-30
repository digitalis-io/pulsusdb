# Decisions and alternatives rejected

Each row: the decision, the alternatives considered, why they lost, and the evidence. "Owner" marks a decision the project owner made.

## 1. Structure

| decision | alternatives rejected | why |
|---|---|---|
| A physical plan value (`CompiledQuery`) with one writer per field | keep decisions as locals of one function | one decision, "does the label cache know this selector", is read in nine places today, each taking the miss or the list by where it sits (`metrics/exec.rs:1571`, `:2111`, …). Issue #980 part 3 needed eight design rounds to find every reader |
| decisions made once, by stages in a fixed order | a rule-based optimiser of rewrites iterated to a fixed point | this path's decisions come from runtime facts (the label cache, the levels, series counts) and none enables another, so a fixed point adds iteration with nothing to iterate. The useful part of such optimisers, must-run checks before emit, is adopted ([contracts.md](contracts.md)) |
| two named views of a selector's series, `naming` and `basis` | one view, replaced in place by the lookup | the replaced view changed what charge-relevant decisions saw, which moved charges; `main` keeps a side map of originals to undo it (`exec.rs:1576`) |
| a PromQL plan, with `Statement` keeping the fields of the shared compile core's `Part` | make the shared language-independent core (`pulsus-read/src/compile/`) PromQL's plan now | the core is shaped for linear pipelines; PromQL needs trees of pushed nodes and continuations. Proposed to the owner as a later move; LogQL keeps its own compiler by owner decision (2026-09-14) |

## 2. Where work runs

| decision | alternatives rejected | why |
|---|---|---|
| **Owner (2026-12-11): "pulsusdb shouldn't be processing that data."** Aggregates are reduced in ClickHouse; no decline falls back to reading series in | read in under a byte budget | the API-latency panel read 25 M rows and killed the reader |
| an over-limit pushed node is split into time slices, all in ClickHouse | read in; refuse | slices stay in ClickHouse and are exact for the shapes in [slicing.md](slicing.md) §3; a refusal is kept only for shapes not proven |
| a list over the text cap is sent as an external-data table | a fresh lookup instead of the list | a lookup can see a series the cache does not yet list, which changes membership |
| ClickHouse's `timeSeries*ToGrid` functions for range functions where bit-equal. **Owner (2026-12-11):** the `allow_experimental_ts_to_grid_aggregate_function` setting may be enabled, per statement | write our own window SQL for every function; avoid experimental functions | they cover `deriv`, `predict_linear`, `*_over_time` and others. Bit-equality is still required, per function, on both tenants |
| `stddev`, `stdvar` pushed with the evaluator's algorithm in SQL | `stddevPop`, `varPop` | their summation order is ClickHouse's, not the evaluator's |

## 3. SQL

| decision | alternatives rejected | why |
|---|---|---|
| inline up to 256 listed series, one array above | always the array; always inline | below 130 series no form is reliably faster; above 256 every measured list gained 1.38× or more (#983) |
| a typed render boundary | a typed expression tree for all SQL | 10,000 lines must keep every byte through the restructure; the boundary covers the two defect classes (tenant, series set) |
| PREWHERE left to ClickHouse | write PREWHERE | ClickHouse 26.11 already moves key predicates: dev's `EXPLAIN` shows `Prewhere filter column: empty(org_id) AND fingerprint IN (…)` |
| count AST nodes from what the statement contains | count 5 + labels per member | a literal array of any length is one AST node: the full pushed statement for 20,940 series parses at 1,295 nodes, against a 50,000 limit, and a probe holding only a 20,940-element array parses under a 1,000-node limit |

## 4. Memory

| decision | alternatives rejected | why |
|---|---|---|
| one process-wide pool, charged at the evaluator's step granularity | per-allocation reservation | **owner (2026-12-05):** count memory at step granularity; accept stated scratch overshoot |
| a per-request sample cap kept as the user-facing limit | remove it | it is a documented client-visible limit with its own error |

## 5. Measurement

| decision | why |
|---|---|
| performance verdicts on dev's ClickHouse directly, with row, time and memory limits | owner: measure on the dev cluster. One measurement sent through dev's reader killed it, so no reader request may read bulk data |
| expected values for every test from running `main` | a value written by hand is a second implementation that can share the first one's mistake |
