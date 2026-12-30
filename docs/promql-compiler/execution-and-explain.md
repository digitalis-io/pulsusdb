# Execution phases, continuations, and explain

## 1. Phase ordering

A request's statements run in phases. A phase's statements are sent together and run concurrently, and a phase begins only when the previous one has drained.

```mermaid
sequenceDiagram
    participant E as executor
    participant CH as ClickHouse
    participant EV as evaluator
    Note over E: phase L — the lookups of stage S
    E->>CH: lookup statements (concurrent)
    CH-->>E: rows → naming finalized
    Note over E: phase R — the reads and pushed nodes
    E->>CH: merged listed read, if any (first)
    CH-->>E: rows charged per read
    E->>CH: every other read and pushed node (concurrent)
    CH-->>E: rows charged per ChargeRule
    Note over E: continuations decided by those rows
    E->>CH: fallback reads / raw re-reads (concurrent)
    CH-->>E: rows charged
    E->>EV: SeriesData + pushed node answers
    EV-->>E: QueryResult, annotations
```

**Today.**
- Phase L is `split_lookups` (`metrics/exec.rs:3074`; sent together at `:3223`).
- Phase R sends the merged listed read first (`exec.rs:2324`), then every fetch and pushed node together (`join(join_all(fetches), join_all(pushes))`, `exec.rs:2342`).
- The continuations follow in the same function (`exec.rs:2386`–`2556`).
- Evaluation is offloaded to the blocking pool behind the process eval gate (`evaluate_offloaded`, `exec.rs:6361`).

**Target (step 9).** The executor runs the plan's `phases` and nothing else. Every decision it acts on is a field of the plan or a continuation on a statement (IR-6).

## 2. Continuations

A continuation is a decision a statement's rows make about what is sent next.

| continuation | trigger | today | target |
|---|---|---|---|
| **F6 fallback** | a pushed node's own histogram sentinel counts native-histogram samples | node discarded; its selectors' fallback reads sent; `declined: HistogramSamples` (`exec.rs:2425`) | unchanged: residue under the budget |
| **match fallback** | a join's match sentinel row | node discarded; both sides read so the evaluator raises the matching error (`exec.rs:2436`, `:2495`) | step P2: the sentinel row carries the first offending step and the two conflicting label sets, and the reader builds the error with the evaluator's own constructor; nothing is read |
| **D9 raw re-read** | any statement of a routed query counts a native histogram | the query is evaluated with routing off; level rows read again raw; kept level nodes discarded and their sides read raw (`exec.rs:2532`–`2556`) | step P9: a kept pushed node is pushed again on the raw route; only non-aggregated selectors are read raw |
| **built point** | a routed piece's run rows | no step after the newest bucket every shard has built is answered (`exec.rs:2362`, `answered_through`, `:5667`) | unchanged |

Continuations are resolved before anything is published. A node whose continuation fails, fails the request.

## 3. Explain

`X-Pulsus-Explain: 1` returns a `PlanExplain` (`logql/explain.rs:34`) with the answer: result type, exactness, routing decision, ordered stages `(name, sql, note)`, plans, and `undetermined` entries.

| stage name | written when |
|---|---|
| `series_resolution` | each selector's resolution or lookup |
| `rollup_lattice`, `rollup_route` | stage R's lattice and level |
| `sample_fetch`, `hist_sample_fetch`, `combined_read` | raw reads; the merged read |
| `grouped_fetch`, `grouped_push` | shape B, or its decline |
| `pushed_aggregate` | shapes A and C, or `declined: <reason>` |
| `rollup_piece` | a routed read's statement, with its served range and built point |

**Today** stages are pushed from 35 places inside the decisions. The compile core's plan model is rebuilt by a second walk under the header (`compile::plan_shapes`, `exec.rs:2277`).

**Target (step 10)** renders explain from the plan in one function, in today's order, byte-identical to main by the step 0 test data.

## 4. Explain-only

`X-Pulsus-Explain: only` lists what a request **would** send first, sending nothing: `query_explain_only` (`exec.rs:880`) on a dispatcher that withholds statements (`dispatch.rs:387`, `:402`). It stops at the first dispatch the run would attempt:
- the lookups, when there are any;
- otherwise every statement of phase R together.

Each statement whose rows decide what follows adds an `undetermined` entry (`exec.rs:708`, `:712`, `:717`). The target keeps this exactly: the executor stops before phase L if it has statements, else before phase R.

## 5. Invariants

- **E-1.** A statement is sent only after the contract checks for its phase pass ([contracts.md](contracts.md)).
- **E-2.** A phase starts only when every statement of the previous phase has drained, or the request has failed.
- **E-3.** No result is published until every continuation of every node has resolved.
