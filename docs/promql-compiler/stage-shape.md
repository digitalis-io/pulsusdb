# Stage P: statement shapes

Stage P lowers each selector and each candidate node to exactly one **shape**: the kind of statement that reads it. Whether ClickHouse or PulsusDB reduces the data is decided here.

## 1. Inputs and outputs

| in | out |
|---|---|
| `candidates` and `arm` (stage R), `naming` and `basis` (stage S), the grid, `limits` | `selectors[i].read` (`Own(shape)`, `InNode(pos)`, `Empty`), `nodes` (pushed nodes with their sides), and for each declined candidate its named reason |

## 2. The shapes

| shape | PromQL it answers | statement | today's builder |
|---|---|---|---|
| **listed raw read** | a plain selector the cache or a lookup listed | float and histogram samples of the listed IDs, one paired statement | `paired_fetch` (`sample_sql.rs:199`) via `listed_statements` (`exec.rs:6548`) |
| **merged listed read** | 2–64 listed raw reads in one request, no pushed node | one statement over every read's IDs | `paired_fetch_merged` (`sample_sql.rs:347`) via `merged_listed_read` (`exec.rs:6478`) |
| **lookup raw read** | a plain selector the cache cannot list | samples and labels in one statement, the lookup inside | `labelled_paired_fetch` (`sample_sql.rs:278`) |
| **fan-out read** | `{__name__=~"…"}` | the IDs of every matching metric | `multi_statements` (`exec.rs:6601`) |
| **index read** | `{job="x"}` (no name, no `__name__` matcher) | statement R inside the sample read | `labelled_paired_fetch` over `nameless_ids_query` (`sql.rs:344`) |
| **routed read** | a selector on a level arm | level rows, or raw rows when `hist_n > 0` | `rollup::routed_fetch` (`rollup.rs:676`) |
| **B: grouped instant** | `min`, `max`, `count`, `group` over a plain selector | one row per run of equal values per group | `grouped_fetch` (`grouped_sql.rs:129`) |
| **A raw: range aggregate** | `sum`, `avg`, `min`, `max`, `count` of `rate`, `irate`, `increase` | one row per group per step | `range_aggregate_fetch` (`grouped_sql.rs:574`) |
| **A level** | the same, on a level arm | one row per group per step, from level rows | `level_aggregate_fetch` (`grouped_sql.rs:1485`) |
| **C: join** | an aggregate over `rate(a) op rate(b)`, default matching | one row per group per step | `join_aggregate_fetch` (`grouped_sql.rs:1775`) |
| **C: match** | the same with `on`, `ignoring`, `group_*` | as above, plus a match sentinel | `match_aggregate_fetch` (`grouped_sql.rs:1587`) |

Pushed shapes (B, A, C) return the aggregate. Read shapes return series for the evaluator. Under I7 a read shape appears only for a non-aggregating selector, or for an aggregate in the named residue.

## 3. A pushed raw aggregate: the running example

`avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[2m]))`, 6 h at 60 s, 130 listed series. **Today** (`range_aggregate_text`, `grouped_sql.rs:606`) the statement nests the series lookup three times, although the cache listed the series (#988). The sample read, as captured on dev:

```sql
WITH 1796905020000 AS grid_start, 60000 AS grid_step, 361 AS grid_n, 120000 AS range_ms
SELECT gid, gi, agg FROM ( … the evaluator's avg fold, in rank order …
  FROM ( SELECT gid, gi, arraySort((x, r) -> r, groupArray(v), groupArray(rank)) AS vs FROM (
    … per series per step: first and last sample of the window, resets, the evaluator's extrapolation …
      SELECT fingerprint, arraySort(arrayZip(groupArray(unix_milli), arrayMap(v -> reinterpretAsUInt64(v), groupArray(value)))) AS raw
      FROM metric_samples_dist
      WHERE org_id = '' AND unix_milli > 1796904900000 AND unix_milli <= 1796926620000
        AND fingerprint IN ( <the series lookup: metric_series_dist + metric_labels_dist> )
        AND reinterpretAsUInt64(value) != 9218868437227405314
      GROUP BY fingerprint
    … INNER JOIN ( <members: rank and group key, over the lookup again> ) AS m USING (fingerprint) …
UNION ALL
SELECT CAST([('', '')], 'Array(Tuple(String, String))') AS gid, toUInt32(0) AS gi,
  toFloat64((SELECT count() FROM metric_hist_samples_dist WHERE org_id = '' AND … AND fingerprint IN ( <the lookup a third time> ))) AS agg
ORDER BY gid, gi
```

**After step 7**, the listed series are named inline: the IDs appear in the read, the members and the histogram count, with no lookup. On dev's ClickHouse (7 interleaved runs, dev load 7.1–9.1):

| | wall ms (median) | rows read | CPU ms | answer |
|---|---|---|---|---|
| today | 366 | 1,010,292 | 526 | md5 06e7f9a64bb4 |
| step 7's form | 270 | 901,122 | 414 | md5 06e7f9a64bb4 |

### Why the pushed statement is exact (soundness)

The statement reproduces the evaluator's arithmetic, not an approximation of it:
- **Same samples.** Values are compared as raw bits (`reinterpretAsUInt64`). Stale markers are dropped by their bit pattern.
- **Same windows.** Each step's window is `(t − r, t]`, with the evaluator's extrapolation.
- **Same fold order.** The group's values are sorted by `rank`, the evaluator's series order: metric name, then fingerprint (`members`, `grouped_sql.rs:1353`). They are folded with the evaluator's compensated sum (the `terms` expression above), so `sum` and `avg` give the same bits.
- **Pinned.** The test data pins this equality, step 0 (`metrics/compiler_corpus_tests.rs`).

### Why it is good for ClickHouse 26.11

- One statement per node. The result is one row per group per step (361 rows for one group), not 130 series × 1,440 samples.
- The sample read prunes on the `(org_id, fingerprint, unix_milli)` key with the ID set (`EXPLAIN indexes = 1`: 438 of 370,217 granules for these 130 IDs on dev).
- `max_bytes_before_external_group_by = 0` and the reader's `max_memory_usage` bound the statement (`metrics_read_settings`, `exec.rs:5274`).

## 4. A pushed level aggregate

`sum by (namespace) (rate(container_cpu_usage_seconds_total[24m]))` over 72 h. The arm is the 720 s level. More than 128 series are held, so the lookup stays inside, and it is written **once**, as `level_ids` (#983):

```sql
WITH 1796667840000 AS grid_start, 720000 AS grid_step, 361 AS grid_n,
     (SELECT groupUniqArray(fingerprint) FROM ( <the lookup> )) AS level_ids,
     ifNull((SELECT count() FROM metric_hist_samples_dist WHERE org_id = ''
             AND ((fingerprint IN (SELECT arrayJoin(level_ids)) AND unix_milli > … AND unix_milli <= …))), 0) AS hist_n
SELECT gid, gi, agg FROM ( … the same fold …
  FROM metric_samples_720s_dist
  WHERE kind = 0 AND org_id = '' AND t_end > … AND t_end <= … AND fingerprint GLOBAL IN (SELECT arrayJoin(level_ids)) AND hist_n = 0
     OR kind = 1 AND org_id = '' AND fingerprint = 0 AND … AND hist_n = 0 …
```

On a level, each series' counter is reconstructed from the first numeric bucket of the read window by accumulating the stored increments (`level_steps`, `grouped_sql.rs:1214`). [slicing.md](slicing.md) depends on that.

## 5. The decline inventory, and where each becomes a database form

Every decline that today reads series into PulsusDB, with its disposition in the target. Step numbers are those of [README.md](README.md) §4.

| decline | today | target | step |
|---|---|---|---|
| `SplitListedMembers` | `exec.rs:3812`: counts 5 + labels per listed member against 50,000 AST nodes. A literal array parses as **one** AST node however long (dev's full 20,940-series statement: 1,295 nodes) | pushed (level range nodes; joins in P4) | 1, P4 |
| `StatementTooLarge` | `exec.rs:2728`, `:3749` | the list sent beside the statement as an external-data table (`fp UInt128, rank UInt64, labels String`), membership kept | P3 |
| `TooFewSeriesPerGroup`, `ResolutionNotFingerprints` | `grouped.rs:1162`, `:780` | pushed; `naming` supplies the list | P4 |
| level-arm grouped instant | the routed read, `exec.rs:2090` | a level shape B | P4 |
| `MatchCardinality` | sides read in so the evaluator raises the error (`exec.rs:2436`, `:2495`) | the error built from the sentinel row | P2 |
| D9 (a histogram anywhere) | kept level nodes discarded, sides read raw (`exec.rs:2532`) | the node pushed again on the raw route | P9 |
| `Aggregation`, `RangeFunction`, `Selector` (offset, `@`) | not candidates (`grouped.rs:543`–`720`) | new shapes, each bit-equal to the evaluator | P5–P7 |
| F6, `count_values`, subqueries, `info()`, `by (__name__)`, `fill`, grid overflow, other functions | read in | residue under the budget ([charges-and-budget.md](charges-and-budget.md)) | — |

**Soundness rule for every new shape (I8).** A shape is enabled only when test cases in both tenants show its output bit-equal to the in-process evaluator's: ordered labels, value bits, histogram fields and annotations. A shape that fails stays in the residue.
