# Glossary

| term | meaning |
|---|---|
| **arm** | where a selector reads: `Raw` (the sample tables) or `Level(route)` (a rollup level table) (`metrics/grouped.rs:276`) |
| **basis** | the view of a selector's series at first ask, before any lookup or retry; read by the histogram scope, the grouped instant decision and the `info()` cap |
| **build marker / run row** | a level row with `kind = 1` and `fingerprint = 0` recording how far a shard has built; stored under tenant `''` for every tenant |
| **built point** | the newest bucket every shard has built; no step after it is answered |
| **candidate** | an aggregate node that could be pushed, decided from the plan's shape alone (`grouped.rs:427`) |
| **charge** | rows counted against the per-request sample limit |
| **continuation** | a decision a statement's rows make about what is sent next (F6 fallback, match fallback, D9 re-read, built point) |
| **D9** | the rule that one native histogram in a routed query makes the whole query evaluate as with routing off (`exec.rs:2532`) |
| **decline** | a candidate not pushed, with a named reason (`DeclineReason`, `grouped.rs:162`; `NodeDecline`, `grouped.rs:378`) |
| **F6** | the fallback when a pushed node's own window holds native-histogram samples (`exec.rs:2425`) |
| **fan-out** | resolving a selector without one metric name to the metric names that match it, from the label cache |
| **form** | how a statement names its series: inline, array, lookup, external, legacy |
| **label cache** | the per-tenant in-memory index of series and labels, swept every 60 s, from which most selectors are listed |
| **lattice** | reading a range request at a level's bucket ends, each step taking the bucket that holds it |
| **level** | a rollup table of per-bucket `last`, `min`, `max`, `sum`, `count` and `inc` per series (60 s, 720 s, 7,200 s, 86,400 s by default) |
| **listed** | a selector whose series IDs and labels are known before its read (from the cache, at now, or from a lookup) |
| **logical plan** | `pulsus_promql::QueryPlan`: the expression tree and selector list |
| **lookup** | the SQL that finds a selector's series: the activity table for the window's hours, the label table for the matchers |
| **lowering** | turning a node of the logical plan into a statement shape |
| **memory route** | answering a recent request from the readers' in-memory store and their peers, with no statement |
| **naming** | the view of a selector's series that SQL names |
| **phase** | a set of statements sent together; the next phase starts when it has drained |
| **physical plan** | `CompiledQuery`: the logical plan plus every decision needed to send statements |
| **process budget** | bytes held by all PromQL requests on a reader (target) |
| **pushed** | evaluated in ClickHouse: the statement returns the aggregate, not its inputs |
| **rank** | a series' position in the evaluator's order (metric name, then fingerprint), which fixes the fold order of pushed sums |
| **read cache** | the reader's cache of whole answers, which turns a repeated range request into a tail |
| **residue** | shapes that still evaluate in PulsusDB, under the process budget |
| **shape A / B / C** | pushed range aggregate / pushed grouped instant aggregate / pushed join of two range aggregates |
| **slice** | one of `K` statements covering consecutive steps of a node's grid (target) |
| **soundness** | a rewrite is sound when its output equals the unrewritten form's, bit for bit, for every input |
| **split lookup** | a lookup sent as its own statement so the read can name the series it returns |
| **statement R** | the label-index read of a selector with no metric name and no `__name__` matcher |
| **tail** | the steps of a range request after the read cache's kept points |
