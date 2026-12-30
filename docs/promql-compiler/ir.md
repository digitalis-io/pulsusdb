# The compiled plan (the IR)

The PromQL compiler has two intermediate representations:
- **the logical plan**, `pulsus_promql::QueryPlan` (`pulsus-promql/src/plan.rs:1007`): the expression tree and its selector list, each selector a `SelectorSpec` (`plan.rs:90`) with its range, offset, `@` and fetch window (`plan.rs:233`). It is target-independent and today's evaluator consumes it.
- **the physical plan**, `CompiledQuery` (target, step 2): the logical plan plus every decision needed to produce ClickHouse statements, which source and level each selector reads, how its series are named, which nodes are pushed, what each statement charges and what its rows decide next.

Today the physical plan does not exist as a value. Its decisions are local variables of `read_selectors` (`metrics/exec.rs:1498`–`2559`), and some are made twice (stage pages list each case). This page defines the target value.

## 1. Types

```rust
/// One per evaluated grid. Built once (I1); every field has one writer stage (I2).
struct CompiledQuery {
    tenant: Tenant,                 // the only tenant source (naming-and-tenancy.md)
    now_ms: i64,                    // read once (I10); writer: compile
    whole: WholeRequest,            // writer: compile_whole
    grid: Grid,                     // the evaluated grid; a read-cache tail's or the request's
    plan: QueryPlan,                // writer: compile; pulsus_promql::plan, once
    raw_plan: QueryPlan,            // a clone of `plan` before range rounding (the routing-off view)
    route: Route,                   // writer: stage R
    candidates: Vec<Candidate>,     // writer: stage R (structural push candidates)
    selectors: Vec<SelectorPlan>,   // index = SelectorId
    nodes: Vec<NodePlan>,           // pushed nodes, by plan position; writer: stage P
    phases: Vec<Phase>,             // writer: stage P + render; read by the executor
    limits: Limits,                 // writer: compile (config read once)
}

/// Facts about the whole request, shared by the read cache's key and the
/// storage read, so both see one plan and one level configuration.
struct WholeRequest { grid: Grid, plan_facts: PlanFacts, levels: Option<Arc<Levels>>, width_ms: Option<i64> }

struct SelectorPlan {
    window: (i64, i64),             // (lo, hi] on `grid`; writer: stage R
    raw_window: (i64, i64),         // (lo, hi] on `raw_plan`
    arm: Arm,                       // Raw | Level(Route); writer: stage R
    series: SeriesPlan,             // writer: stage S
    read: Read,                     // Own(ShapeId) | InNode(pos) | Empty(NoSeries); writer: stage P
}

struct SeriesPlan { naming: Naming, basis: Basis, note: ResolutionNote }

enum Naming {
    Listed { pairs: Vec<(Fingerprint, LabelSet)>, from: Listing }, // Cache | CacheAtNow | Lookup
    Lookup { ids_sql: String, inside: Inside },  // the statement nests the lookup; Inside = why
    Groups(Vec<MetricSeriesGroup>),              // name-less, from the cache's fan-out
    Index { r_sql: String, cap: u64 },           // name-less with no __name__ matcher: label index
    None(NoSeries),                              // the name matchers exclude the name; no groups; zero listed
}

/// The resolution at first ask, before any lookup statement or retry.
enum Basis { Listed(Arc<[(Fingerprint, LabelSet)]>), Miss(FallbackReason) }

struct Statement {
    sql: String,                    // constructible only inside the render module (I6)
    form: Form,                     // the naming form actually rendered: Inline | Array | Lookup | Legacy | External
    labels_from: LabelSource,       // List | Rows | Groups
    settings: QuerySettings,        // effective, after the dispatcher's lag-guard scoping
    charge: ChargeRule,             // which rows charge the sample budget
    decoder: Decoder,               // the row type and how rows become series or runs
    then: Vec<Continuation>,        // what this statement's rows may decide next
}

enum Phase { Lookups(Vec<Statement>), Reads(Vec<Statement>), Continuation(ContinuationId) }
```

## 2. Writers, readers, and what each field replaces

| field | writer | readers | today (`main`) |
|---|---|---|---|
| `plan` | compile | all | `pulsus_promql::plan` at `exec.rs:1252`; again at `:1259` (`raw_plan`); again by the memory route (`promql_recent.rs:911`, `:1279`); again for the cache's facts (`exec.rs:1058`) |
| `whole.levels`, `width_ms` | compile_whole | R, read cache key | slot read at `exec.rs:1245`, width at `:1262`; the cache key reads them again (`exec.rs:1046`, `:1021`; `handlers.rs:566`) |
| `route` | R | S, P, memory route | `exec.rs:1262`–`1291`; the memory route re-derives the routing to decline (`promql_recent.rs:958`–`972`) |
| `selectors[i].arm` | R | S, P | computed at `exec.rs:1293`, again at `:1516` (inside `read_selectors`), and `rollup::route` re-run by `routed_series` (`exec.rs:6124`) |
| `candidates` | R | S, P | `grouped::node_verdicts` (`grouped.rs:427`, called at `exec.rs:1538`) |
| `series.naming` / `basis` | S | P, render, charges | a `Vec<Option<LabelledResolution>>` (`exec.rs:1546`) mutated in place by `split_lookups` (`exec.rs:3074`), with the original misses kept in a side map (`originals`, `exec.rs:1576`) |
| `selectors[i].read`, `nodes` | P | render, executor | `SelectorFetchPlan` (`exec.rs:6061`) and `PendingPush` (`exec.rs:5999`) built inside the loop |
| `Statement.charge` | P | executor | chosen per call site: `fetch_rows_charging` closures, `MemCharge`, `RangeCharge` (stage pages cite each) |
| `Statement.settings` | render | executor, explain | `metrics_read_settings` or `series_read_settings` (`exec.rs:5274`, `:5335`) chosen per call site, then scoped by the dispatcher (`dispatch.rs:280`) |

## 3. Invariants of the IR

- **IR-1 (single writer).** Each field above has one writer stage. A later stage that needs a different value adds a field; it never overwrites one. This is what removes the class of defect where one consumer reads the resolution before a lookup replaced it and another after (`exec.rs:1571` builds the histogram scope from the first resolution; `exec.rs:2111` judges the grouped instant push on the miss; the rest read the replaced value).
- **IR-2 (closed series views).** `naming` and `basis` are the only two views of a selector's series. [stage-series.md](stage-series.md) lists which consumer reads which; there is no third reading.
- **IR-3 (one plan).** `plan` and `raw_plan` come from one `pulsus_promql::plan` call. `raw_plan` is a clone taken before `round_counter_range` (`rollup.rs:438`) and lattice rounding mutate the selectors (`exec.rs:1279`).
- **IR-4 (one clock).** `now_ms` is captured by compile. Today `split_lookups` reads the wall clock for #987's retry (`exec.rs:3109`, `refresh::now_unix_ms`), so a test cannot fix it.
- **IR-5 (statement provenance).** Every `Statement` records the naming form it was rendered in and its label source. Decoding and re-reads use the record, never a re-derivation. Today a listed routed read past the text cap renders by lookup and decodes labels from rows (`rollup.rs:695`, `by_ids`), and its re-read inherits that through `Again` (`exec.rs:4224`).
- **IR-6 (continuations are data).** What a statement's rows may trigger (the F6 fallback, the match error, the D9 re-read, the built point) is a `Continuation` on the statement, not control flow in the executor. [execution-and-explain.md](execution-and-explain.md).

## 4. Lowering

```mermaid
flowchart LR
    A["Expr"] -->|"pulsus_promql::plan"| B["QueryPlan<br/>(logical)"]
    B -->|"compile_whole + R"| C["routes, arms,<br/>candidates"]
    C -->|"S"| D["SeriesPlan per selector"]
    D -->|"P"| E["NodePlan, Read per selector"]
    E -->|"charges"| F["ChargeRule per statement"]
    F -->|"render"| G["Statement[] in Phases"]
    G -->|"checks"| H["dispatchable plan"]
```

Lowering is total: every selector ends in exactly one `Read`, and every candidate node ends pushed or declined with a named reason. A declined node's selectors take their own reads. Under invariant I7, a decline that would read bulk data in has a database form ([stage-shape.md](stage-shape.md) §5), or it is in the named residue under the budget ([charges-and-budget.md](charges-and-budget.md)).
