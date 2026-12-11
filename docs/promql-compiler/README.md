# The PromQL compiler: architecture

This folder describes how PulsusDB turns a PromQL request into ClickHouse statements and an answer. It covers two things:
- **current** behaviour on `main`, where every statement about it cites `file:line`;
- the **target** architecture of issue #989, where every part not yet built is marked with the step that builds it.

Read this page first. Each stage then has its own page, from its inputs and outputs down to its SQL.

| page | subject |
|---|---|
| [ir.md](ir.md) | the compiled plan: the intermediate representation every stage reads and writes |
| [stage-route.md](stage-route.md) | stage R: the source (memory, read cache, raw, rollup level) and the level per selector |
| [stage-series.md](stage-series.md) | stage S: series resolution, `naming` and `basis` |
| [stage-shape.md](stage-shape.md) | stage P: which statement shape each node and selector lowers to, with its SQL |
| [naming-and-tenancy.md](naming-and-tenancy.md) | the two renderers every statement goes through |
| [charges-and-budget.md](charges-and-budget.md) | charges, limits, refusals, and the process-wide budget |
| [execution-and-explain.md](execution-and-explain.md) | phase ordering, continuations, explain and explain-only |
| [slicing.md](slicing.md) | time slices for an over-limit pushed node, and when they are exact |
| [contracts.md](contracts.md) | the checks a plan must pass before each dispatch, and the render boundary |
| [decisions.md](decisions.md) | decisions taken and alternatives rejected |
| [glossary.md](glossary.md) | terms |

## 1. The pipeline

```mermaid
flowchart TD
    Q["PromQL text + grid<br/>(start, end, step)"] --> P["parse<br/>pulsus-promql parser"]
    P --> PL["logical plan<br/>pulsus_promql::plan"]
    PL --> RC{"read cache<br/>(range requests)"}
    RC -- "covered" --> ANS
    RC -- "hit: evaluate the tail only" --> C
    RC -- "miss / bypass" --> C
    C["compile: the plan IR"] --> R["stage R<br/>source and level"]
    R -- "memory route candidate" --> MEM["memory route<br/>recent store + peers"]
    MEM -- "declined" --> S
    MEM -- "answered" --> EV
    R -- "storage" --> S["stage S<br/>series resolution"]
    LC[("label cache<br/>per tenant, swept every 60 s")] -.-> S
    LC -.-> MEM
    S -- "lookup phase" --> CH1[("ClickHouse")]
    CH1 --> S
    S --> SH["stage P<br/>statement shapes"]
    SH --> CG["charges, limits"]
    CG --> RN["render<br/>tenancy + naming renderers"]
    RN --> CK["contract checks"]
    CK --> X["dispatch: phases"]
    X --> CH2[("ClickHouse<br/>_dist tables")]
    CH2 --> D["decode + charge rows"]
    D -- "continuation needed" --> X
    D --> EV["evaluate<br/>pulsus_promql evaluator"]
    EV --> ANS["encode the response<br/>(+ store in read cache)"]
```

Where each box lives today:

| box | today on `main` | target |
|---|---|---|
| parse, logical plan | `pulsus-promql/src/parser.rs:31`, `pulsus-promql/src/plan.rs:1205` | unchanged |
| read cache | the server picks the grid: `pulsus-server/src/prom_api/handlers.rs:751` calls `read_cache::answer_range_on` (`pulsus-read/src/metrics/read_cache.rs:1822`) | unchanged; it hands the whole-request compile to storage (step 2) |
| memory route | tried first inside `query_inner_facts` (`metrics/exec.rs:1225`), with its own planning and routing (`promql_recent.rs:948`, `:1098`) | reads stage R's decision; no second plan (step 2) |
| stages R, S, P, charges | interleaved in one function, `read_selectors` (`exec.rs:1498`–`2559`) | one stage each, writing fields of the plan IR (steps 2–5) |
| render | builders in `sql.rs`, `sample_sql.rs`, `grouped_sql.rs`, `rollup.rs`, called from each branch | one render module with a typed boundary (step 6) |
| contract checks | none | before each phase (step 6) |
| dispatch | `MetricsDispatch` (`dispatch.rs:345`); phases interleaved with decisions | the executor runs the plan's phases (step 9) |
| evaluate | `evaluate_offloaded` (`exec.rs:6361`) over `pulsus_promql::evaluate_cancellable` (`pulsus-promql/src/eval/mod.rs:392`) | unchanged |

*All paths in this folder are relative to `crates/` unless they start with `docs/` or `ci/`. Line numbers are at `main` eb38385e.*

## 2. Phase ordering

The compiler is staged. Each stage owns its decisions and writes them into the plan IR. Later stages read them and may not re-derive them.

```mermaid
flowchart LR
    W["compile_whole<br/>(once per request)"] --> R["R: route"]
    R --> CAND["candidates:<br/>pushable nodes"]
    CAND --> S1["S.decide<br/>(label cache)"]
    S1 --> S2["S.lookups<br/>(phase L: SQL)"]
    S2 --> S3["S.finalize"]
    S3 --> P["P: shapes"]
    P --> CH["charges + limits"]
    CH --> RN["render"]
    RN --> K["checks"]
    K --> E["execute phases<br/>R, then continuations"]
    E --> X["explain from the plan"]
```

Why the order is fixed:
- **R before S.** Resolution uses each selector's read window, and that window depends on the level route (an instant query read at a level starts its window one build delay earlier: `exec.rs:1521`).
- **Candidates before S.** Whether a raw selector belongs to a pushed range or join node decides whether its lookup stays inside the statement (`exec.rs:3095`). The candidate set is structural and needs no resolution (`grouped.rs:427`).
- **S before P.** Whether an instant aggregate pushes depends on the series per group (`grouped.rs:1162`). Which naming form a statement uses depends on the resolution.
- **Lookups are a phase of S, not of execution.** Their rows finish `naming`, which every later stage reads.

## 3. Invariants

These hold for every compiled plan in the target design. The page named after each one checks or relies on it.

| # | invariant | owner |
|---|---|---|
| I1 | Every request is planned once (`pulsus_promql::plan` runs once per evaluated grid). The routing-off plan is a clone taken before rounding | [ir.md](ir.md) |
| I2 | Each decision has exactly one writer stage. A field written by stage X is read-only to every later stage | [ir.md](ir.md) |
| I3 | A selector's series set has two named views: `naming` (what SQL names) and `basis` (what charge-relevant decisions judge on). Every consumer reads exactly one of them | [stage-series.md](stage-series.md) |
| I4 | Every metrics-table read carries the plan's tenant predicate. The only exception is the level build-marker disjunct, checked separately | [naming-and-tenancy.md](naming-and-tenancy.md), [contracts.md](contracts.md) |
| I5 | Every sample, histogram and level read carries its window predicate | [contracts.md](contracts.md) |
| I6 | SQL text is produced only inside the render module, and the dispatcher accepts only a rendered `Statement` | [contracts.md](contracts.md) |
| I7 | An aggregate's input is reduced in ClickHouse. PulsusDB holds only a non-aggregating answer, pushed outputs and the named residue, all under the process budget | [charges-and-budget.md](charges-and-budget.md) |
| I8 | A rewrite that changes how an answer is computed (a new pushed shape, slicing) is sound only if it is bit-equal to the in-process evaluator on both tenants. Last-bit drift is accepted only for rollup `sum` and `inc` addition order (#800) | [stage-shape.md](stage-shape.md), [slicing.md](slicing.md) |
| I9 | Charges and refusals of a node are the unsliced statement's, however many statements run it | [slicing.md](slicing.md) |
| I10 | `now` is read once per compile; every "after now" test reads the plan's `now_ms` | [ir.md](ir.md) |

## 4. Status: what is on `main`, and what each step builds

| step | builds | status |
|---|---|---|
| 0 | the step 0 test data that pins today's answers, charges and statements (`metrics/compiler_corpus_tests.rs`, the C2 and C3 tests) | **on main** (#991) |
| 1 | a large listed level aggregate is pushed (`SplitListedMembers` no longer counts members it does not write) | planned |
| P1 | the process-wide budget (#990) | planned |
| P2 | the matching error built from the pushed statement's sentinel | planned |
| 2 | compile once; stage R; candidates; `now_ms` | planned |
| 3 | stage S with `naming` and `basis` | planned |
| 4 | stage P | planned |
| 5 | charges and limits from the plan | planned |
| 6 | the render module, tenancy and naming renderers, contract checks | planned |
| P3 | a list over the text cap sent as an external-data table | planned |
| P4 | grouped instant aggregates always pushed; level-arm instant aggregates; joins' member count; the `grouped_push` setting removed | planned |
| 7 | #988: raw pushed aggregates name listed series by the naming rule | planned |
| 8 | join sides name their IDs by the rule | planned |
| 9 | the executor runs the plan's phases and continuations | planned |
| P9 | the query-wide histogram re-read pushed instead of read in | planned |
| 10 | explain generated from the plan | planned |
| P5–P7 | new pushed shapes: `sum`/`avg` over selectors, arithmetic inside aggregates, `topk`-family, range functions, `offset`/`@` | planned |
| P8 | time slices for over-limit pushed nodes | planned |

Everything this folder describes as **target** is planned until its step's row says otherwise. Sections describing current behaviour say "today" and cite `main`.

## 5. Running example

One dashboard panel recurs through every page:

```promql
avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[2m]))
```

It runs over 6 h at a 60 s step, and on the dev cluster the label cache lists 130 series for it. A 6 h span selects the 60 s level (switch points `pulsus-schema/src/render.rs:130`). But a `rate` over 2 m covers fewer than the five 60 s buckets a counter needs on that level (`render.rs:134`), so the selector's arm is raw. The aggregate is pushed as a raw shape A statement. [stage-shape.md](stage-shape.md) shows its statement today and after step 7.
