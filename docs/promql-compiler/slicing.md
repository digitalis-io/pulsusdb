# Time slices for an over-limit pushed node (target, step P8)

**Status:** planned; nothing on this page exists on `main`.

## 1. The problem

A pushed node's statement can need more memory than ClickHouse allows one statement. Measured on dev with dev's own pushed statement for `sum by (le) (rate(apiserver_request_duration_seconds_bucket[5m]))` (20,940 series, 601 steps on the 60 s level):
- one statement peaked at 3.07 GB;
- it was refused at a 3 GB `max_memory_usage` in 2 of 3 runs.

Today the same node is declined before it is sent (`SplitListedMembers`, `metrics/exec.rs:3812`), and the reader aggregates 25 million rows itself. Invariant I7 forbids that. If the statement does not fit, the work still stays in ClickHouse.

## 2. Geometry

The request grid is `t_j = s + j·Δ` for `j ∈ [0, N)`. A slicing is a partition of `[0, N)` into `K` consecutive intervals `[a_k, b_k)`, sized `⌈N/K⌉` or `⌊N/K⌋`. Slice `k` is the node's statement rendered by its own builder from the plan, with:
- `grid_start = s + a_k·Δ`, `grid_n = b_k − a_k`;
- for each operand, a read window from its compiled selector:
  `(t_{a_k} − offset − r − lookback, t_{b_k − 1} − offset]`, with `@` pinned to the request's absolute time;
- the gi values of its rows rebased by `a_k` before decoding.

**Everything else is the whole request's, not the slice's:**
- range mode: the built cut applies when the request has more than one point (`exec.rs:3940` checks the statement's own points today, which a one-point final slice would fail);
- the level, the lattice and range rounding;
- the built point, computed once (§4).

## 3. Exactness: when a slice equals its part of the unsliced statement

A rewrite is sound when, for every step `j`, the sliced output's value bits, group key and presence equal the unsliced statement's. By shape:

| shape | sound? | argument |
|---|---|---|
| raw `rate`, `irate`, `increase` (shape A raw) | yes | step `j`'s value is a function of the raw samples in `(t_j − r, t_j]` alone. The slice's read window contains every such window for its steps, left-open, so resets inside a window that crosses the cut are seen |
| instant-selector values (shape B) | yes, after run merging | step `j`'s value is the last sample in `(t_j − lookback, t_j]`, stale markers included. Runs crossing a cut are merged before decoding (§5) |
| level `Last` reads | yes | each step takes its bucket's stored value |
| level `rate`, `increase` | **not in general** | the counter is reconstructed from the first numeric bucket of the read window, accumulating stored increments: `c = arrayCumSum(…)` in `level_steps` (`grouped_sql.rs:1214`). The extrapolation reads its first value, `y_f`. A slice that starts later restarts the reconstruction: a different `y_f`, and different floating-point partial sums |
| range functions, `topk`-family (planned P6, P7) | yes | window-local by definition |
| joins, vector arithmetic | not sliced | sentinel and membership across slices not proven |

### 3.1 Making level counters exact: the carried seed

Slices of a level counter node run **in order**. Slice `k` returns, besides its data, one extra row per series: the reconstruction state at slice `k+1`'s read start, meaning the cumulative value `c` and the previous element that `level_steps` reads (`P`). Slice `k+1` starts its fold from those values instead of from its first bucket.

Because `arrayCumSum` is a left fold, continuing it from the exact partial sum gives the same sequence of partial sums, bit for bit, as the unsliced statement. So `y_f`, `y_l` and every difference are unchanged.

Cost: no parallelism for these nodes.

### 3.2 Evidence so far

On dev, the blkio panel (4,162 series, level 60 s, `sum(rate(…[5m]))`) in 4 slices matched the unsliced statement on all 601 steps, bit for bit. That panel had no reset crossing a cut, so it does not prove §3.1. The step's corpus cases include resets before and across each cut, and both tenants.

## 4. The built point

Each shard writes build markers. A level statement takes the newest bucket every shard has built from them and answers no step after it (`built_point`, `rollup.rs:72`; inside pushed statements, `grouped_sql.rs:1218`). Each slice would otherwise compute its own built point from its own window.

The target computes it once: from the first slice's run rows, or a dedicated scalar over the full window's run rows. It passes the value to every slice as a literal, so every slice cuts at the same step the unsliced statement would.

## 5. Decoding, charges and errors

```mermaid
flowchart LR
    S1["slice 1 rows"] --> RB["rebase gi by a_k"]
    S2["slice 2 rows"] --> RB
    SK["slice K rows"] --> RB
    RB --> M["merge: runs across cuts,<br/>sentinels to one logical row"]
    M --> CHG["charge as the unsliced drain would"]
    CHG --> DEC["the node's existing decoder, once"]
    DEC --> EV["evaluator"]
```

- **One decoder.** The node's existing decoder (`grouped.rs:931`, `:1319`) receives the rebased rows once. It merges by group key and orders globally, so a series that disappears in one slice and returns in another is one series, and an annotation is produced once.
- **Logical sentinels.** The histogram-count and `hist_n` rows of all slices become the one row the unsliced statement returns. Read windows overlap, so the combined count is used only as zero or non-zero, which is how the F6 and D9 decisions use it (`exec.rs:2425`, `:2532`). The match sentinel is resolved across all slices before anything is published.
- **Charges equal the unsliced statement's.**
  - Slices' rows are held uncharged against the sample cap, counted against the process budget, until all slices finish.
  - The merged logical result is then charged as one drain would charge it.
  - Example: 2 data rows and 1 histogram-count row cost 3 unsliced. Two one-step slices return 4 rows, but the logical result is 3 rows, so they cost 3, and refuse at a cap of 2, not 3.
- **All or nothing.** Any slice's error fails the node. No partial answer is published.

## 6. When to slice

- **Planned.** The plan knows listed series × grid points. Measured: 220–250 bytes per series-step of statement memory on the 60 s level. When the estimate passes a per-statement budget set from the reader's `max_memory_usage`, `K = ⌈estimate ÷ budget⌉`. The budget is never set below what fits, so slicing never replaces a statement that would have run.
- **Reactive.** When the size is unknown (lookup naming), one statement is sent. On a memory refusal (code 241) its charges are released and the node is re-sent once as `K = 8` slices.

**Cost, measured on dev:**

| panel | unsliced | sliced | rows read |
|---|---|---|---|
| blkio | 435 MiB, 1 statement | 4 slices at 149–186 MiB | 2.3× |
| API latency | 3.07 GB, refused 2 of 3 | 8 slices at 486–670 MiB, all succeeded | 4.9× |

Rows read rise because one granule of the 60 s level holds hours of one series, so a slice's time bound prunes little. That cost is accepted only where the alternative is a refusal.
