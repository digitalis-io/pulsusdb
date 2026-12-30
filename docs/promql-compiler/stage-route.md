# Stage R: source and level

Stage R decides, once per request, **where each selector's data comes from**: the memory route (recent samples held by the readers), a rollup level, or raw samples. A range request may first be cut by the read cache to a tail. Stage R also records the pushable-node candidates, which stage S needs ([README.md](README.md) §2).

## 1. Inputs and outputs

| in | out (plan fields) |
|---|---|
| the logical plan; the evaluated grid; the whole request (for a read-cache tail); the levels snapshot (`Arc<Levels>`, refreshed every 60 s by `spawn_level_loop`, `metrics/rollup.rs:347`–`350`); the memory route's configuration | `route.memory`, `whole.width_ms`, `route.lattice`, `route.read_params`, `selectors[i].arm`, `selectors[i].window`, `route.instant_lead`, `candidates` |

## 2. Decisions owned here, and nowhere else

| decision | rule (today, cited) |
|---|---|
| **width** of a range request | the largest level whose switch point is at most the **whole** request's span: `resolution_for_span` (`rollup.rs:397`), on the whole request so a read-cache tail reads the level its full request reads (`exec.rs:1262`) |
| **width** of an instant request | the largest level whose switch point is at most the smallest selector range (`instant_resolution`, `rollup.rs:413`) |
| **lattice** | a range request whose width serves its selectors at bucket ends reads at them: `lattice_with` (`rollup.rs:506`, called `exec.rs:1268`). A lattice with an unfilled end (`until_ms`) reads at the bucket ends and fills each step from its bucket (`read_filled`, `exec.rs:1456`) |
| **range rounding** | a counter range on a level is rounded so it covers the level's minimum buckets (`round_counter_range`, `rollup.rs:438`; five buckets under 720 s, `pulsus-schema/src/render.rs:134`). `written_range_ms` keeps the range asked |
| **arm** per selector | `Level(route)` when the selector is eligible (`rollup::eligible`, `rollup.rs:616`) and a level of at most the width fits its window (`rollup::route`, `rollup.rs:560`); else `Raw` (`arm_of`, `exec.rs:5792`) |
| **instant lead** | an instant request read at a level starts its window one build delay earlier, so it can be evaluated as of the newest bucket built (`exec.rs:1521`) |
| **memory route** | a candidate only when no level serves the request (a routed request declines with outcome `Rollup`, `promql_recent.rs:958`–`972`) and memory covers each selector's window (`promql_recent.rs:1015`) |
| **candidates** | which aggregate nodes could push and which selectors each would own, from the plan's shape alone (`grouped::node_verdicts`, `grouped.rs:427`) |

**Today these are made more than once:**
- arms at `exec.rs:1293` and again at `:1516`;
- `routed_series` re-runs `rollup::route` (`exec.rs:6124`; its own comment calls the second result "unreachable" at `exec.rs:2067`);
- the memory route re-derives the width (`promql_recent.rs:968`).

The target computes each once (step 2).

## 3. Invariants

- **R-1.** The width is a function of the whole request, never of a tail. So a cached panel and its refresh read the same level (#810 D14).
- **R-2.** A selector's arm and its window are computed together, from the same parameters. The window is `fetch_window(params)` (`pulsus-promql/src/plan.rs:233`) less the instant lead when the arm is a level.
- **R-3.** The memory route reads `route`; it never plans or routes again.
- **R-4.** `candidates` is structural: no label cache, no SQL. Stage S reads it; stage P confirms or declines each candidate after resolution.

## 4. Failure modes

| case | what happens |
|---|---|
| no levels discovered yet (`LevelSlot` empty) | every arm is `Raw` |
| a level not built to the request's end | the level statement reads run rows and cuts steps after the newest bucket every shard has built (`built_point`, `rollup.rs:72`; the cut, `exec.rs:1445` for routed reads, inside the statement for pushed level nodes, `grouped_sql.rs:1218`) |
| a native histogram anywhere in a routed query | the query is evaluated as with routing off (D9, `exec.rs:2532`); see [execution-and-explain.md](execution-and-explain.md) |
| the memory route declines (incomplete coverage, resolution, peers) | the request takes storage; the outcome is recorded for the `x-pulsus-recent` header |

## 5. What a routed read sends

`node_load1{job="node"}` over 48 h at 12 min. The arm is `Level(metric_samples_720s_dist, use Last)`. This is the statement as captured on the dev cluster, with the ID list shortened:

```sql
WITH ifNull((SELECT count() FROM metric_hist_samples_dist WHERE org_id = ''
      AND ((fingerprint IN ('<24 IDs>') AND unix_milli > 1796753520000 AND unix_milli <= 1796926620000))), 0) AS hist_n
SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels, shard FROM (
  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, t_last, last, min, max, sum, count, inc, flags, …, toUInt32(_shard_num) AS shard
  FROM metric_samples_720s_dist
  WHERE kind = 0 AND org_id = '' AND t_end > 1796753940000 AND t_end <= 1796926620000 AND fingerprint IN ('<24 IDs>') AND hist_n = 0
     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND t_end > 1796753940000 AND t_last < 1796926620000 AND hist_n = 0
  UNION ALL  -- arm 3: raw floats, read only when hist_n > 0
  UNION ALL  -- arm 1: raw native histograms, read only when hist_n > 0
  UNION ALL  -- arm 4: hist_n itself
)
ORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)
```

Why this shape is right for ClickHouse 26.11:
- **One statement, both outcomes.** `hist_n` is a scalar computed once. If it is zero, the raw arms read nothing (their `hist_n > 0` conjunct is a constant false after scalar substitution). If it is not, the level arm reads nothing. The decision "is this query raw?" costs no second round trip.
- **Key pruning.** The level table is ordered by `(org_id, fingerprint, t_end)` (dev's `system.tables`). The fingerprint list becomes a set the primary key prunes on (`fingerprint in N-element set` in `EXPLAIN indexes = 1`).
- **The built point travels with the data.** The `kind = 1 … fingerprint = 0` rows are each shard's build markers. They are stored under tenant `''` for every tenant and carry no tenant data, which is the one exception to I4. The reader takes the newest bucket every shard has built from them (`built_point`, `rollup.rs:72`) and answers no step after it.

## 6. Target notes

Stage R in the target also takes the levels snapshot once per request (`whole.levels`) and shares it with the read cache's key, so the key and the read cannot see different level sets (step 2).
