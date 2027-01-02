> **Stale on the PromQL push.** Since issue #18 parts 2a and 2b, a pushed aggregate reads any rollup level, with the finer levels and raw samples where a level does not cover, and a request filled from a level decides its nodes in each of its reads as an unfilled request does, and every statement of a pushed range aggregate, over one function or two of them matched, skips a lagging replica as any statement that reads one table per access does (`PULSUS_PROMQL_MAX_REPLICA_DELAY`), while one that finds its series in another table, such as a series lookup, keeps the server's replica choice. Since issue #579 part 5, an aggregate over a vector match with `on`, `ignoring`, `group_left` or `group_right` also runs in ClickHouse. Passages below that say the push reads only the 60 s level, that a coarser route declines its node, that a filled request pushes no node, or that only one-to-one matches, or only the shapes they list, are pushed, are out of date. Current behaviour: the pushed aggregate, `docs/api.md` §3.6. Since issue #810 part 1, a routed selector reads only its route's level for its float series, in one statement with, when needed, its labels; a query whose selectors read at a level have a native-histogram sample in their range is read raw, which can take more statements; a pushed node sends one statement of its own and counts no series (issue #904 part 3), after a lookup where the label cache does not list its series, while a query of several nodes, or one read raw for native histograms, sends more; no coverage statement, no finer level, no raw float samples. §3 and the overlay passages of §1 are replaced by §3 below.

# PromQL rollups: reading the levels

**Built.** Part A (#742), part B (#744) and the follow-up that chooses the resolution by the query's time range (issue #18) are on `main`; every statement about code below is true of `main` with that follow-up. Tiering (#743 part A) and a level's own retention and move age (#743 part B) are on main.

The user's account of the same rule is `docs/api.md` §3.6 (`Rollup levels`, `docs/api.md:1399`).

## 1. What a rollup answer is

The read path hands the engine pseudo-samples built from the level's rows, in time order (§3). The engine evaluates the function unchanged. What a selector's consumer reads is recorded on it by a pass after planning (`assign_rollup_use`, `crates/pulsus-promql/src/plan.rs:1662`):

| `RollupUse` | consumer |
|---|---|
| `Last` | an instant selector (so also `timestamp`), `last_over_time`, `present_over_time`, `absent_over_time` |
| `Max`, `Min`, `Sum`, `Avg` | `max_over_time`, `min_over_time`, `sum_over_time`, `avg_over_time` |
| `Counter` | `rate`, `increase` |
| none | every other function: the selector reads raw |

The points each level row gives (`level_points`, `crates/pulsus-read/src/metrics/rollup.rs:1152`; `counter`, `crates/pulsus-read/src/metrics/rollup.rs:1170`):

| `RollupUse` | points from one level row |
|---|---|
| `Last` | `(t_last, last)` when `t_last > 0`; then `(t_end, stale marker)` when `flags & 1` |
| `Max`, `Min` | `(t_end, max)` or `(t_end, min)` when `count > 0`; else `(t_end, last)` when `flags & 2`, every value being NaN and `last` the last of them, its payload kept; else none |
| `Sum`, `Avg` | `(t_end, NaN)` when `flags & 2`; else `(t_end, sum)` or `(t_end, sum / count)` when `count > 0`; else none |
| `Counter` | a counter `c` that never resets: the first row's `last`, then plus each later row's `inc`; the point `(t_last, c)`. At levels of 720 s and more, also `(t_end − res + 1, c′)` before it, one millisecond after the bucket's start, `c′` the counter before the row (issue #863), or `last − inc` for the first row. A row with `t_last = 0` gives no point and still adds its `inc`; a row whose `last` is NaN gives `(t_last, last)`, adds its `inc` and leaves `p` |

Stale markers and NaN read as raw for the bit-equal functions: a routed `Last` selector is evaluated only at bucket ends (§2), so a stale marker's exact time inside its bucket never decides an answer, and a marker placed at `t_end` gives what raw gives there; range functions drop markers, so only the last non-stale sample matters to them.

### 1.1 Distance from raw, measured on the engine

`each_served_function_is_within_its_distance_at_<level>s`, one test per level over `b2_level` (`crates/pulsus-read/tests/live_metrics_rollup.rs:1282`): corpus D, 260 series over 8 days at a 15 s scrape, built at every level of the five-level set `5,60,720,7200,86400`; each function sent with routing on and off; per level `res`, step `res`, over the last day at 60 s, the last 3 days at 720 s and all 8 days at 7200 s and 86400 s; `rate`, `increase` over `5 × res`, the others over `res` and `5 × res`. `d = |a − b| / |b|` (`|a|` when `b = 0`; 1 when only one answer is present); p99 by nearest rank. Output: `measure/results/live-metrics-rollup.txt`. Run before the levels followed the query's time range and before the 5 s default, so each level was reached by its step; the windows a level serves are the same bucket-end windows today.

Bit-equal at every level and on every series kind: `max_over_time`, `min_over_time`, `last_over_time`, `present_over_time`, `absent_over_time`, `timestamp` and the bare selector. `sum_over_time` and `avg_over_time` differed by at most 2.39e-13 (addition order).

`rate` and `increase` gave the same figures, p99 (maximum in brackets), beside the bound the test holds them to:

| counters | 60 s, `[5m]` | 720 s, `[1h]` | 7200 s, `[10h]` | 86400 s, `[5d]` |
|---|---|---|---|---|
| normal (100 series) | 0.0110 (0.0558); bound 0.0218 | 0.00415 (0.00420); bound 0.00828 | 0.000413 (0.000418); bound 0.000826 | 0.0000345 (0.0000348); bound 0.0000684 |
| reset every second sample (20) | 0.000573 (0.000573); bound 0.2 | 0.00400 (0.00401); bound 0.00826 | 0.000399 (0.000416); bound 0.000822 | 0.0000346 (0.0000346); bound 0.0000686 |
| stopping (20) | 0.0179 (1.0); bound 0.0218 | 0.0850 (0.524); bound 0.141 | 0.0996 (0.101); bound 1.0 | 0.0515 (0.0515); bound 1.0 |
| missing 30 % of scrapes (20) | 0.0693 (0.198); bound 0.42 | 0.0138 (0.0138); bound 0.049 | 0.00131 (0.00131); bound 0.00494 | 0.000109 (0.000109); bound 0.000368 |

The bounds are the published figures of `docs/api.md` §3.6: twice the larger of the Python port's p99 (`measure/partB-ports/bounds.py`) and the earlier design measurement, rounded up. The test's bound for `avg_over_time` on gauges (0.0057 at 60 s, 0.0214 above) is wider than what corpus D gives, because each corpus D series has its own phase inside a scrape interval and no sample sits on a bucket edge. With every sample on an edge, jitter moves samples between buckets, and `avg_over_time`'s p99 measured 0.358 at 60 s, 0.595 at 720 s, 0.0557 at 7200 s and 0.0246 at 86400 s; output not kept.

**Two other differences, both in `docs/api.md` §3.6.** From the 720 s level and coarser, a `rate` or `increase` window holding one sample of a counter has a value where raw has none, when a level row serves that sample: the row's start point and its sample are two points. A step between two samples more than 24 hours apart is counted by no level (the predecessor rule of `building.md` §3.1): a counter sampled at 23:59:30 and next at 00:00:00 a day later reads `increase(x[5d])` 0 from the 86400 s level at that midnight, where raw reads 45. `stale_and_nan_read_as_raw` (`crates/pulsus-read/tests/live_metrics_rollup.rs:1800`) asserts that counter's routed and raw values at every level exactly: absent at 60 s on both routes, 0 routed and absent raw at 720 s and 7200 s, 0 routed and 45 raw at 86400 s.

**Why the start point is one per row.** One start point per window, at `max(bucket start, lo) + 1`, against one per row: equal p99 and maximum on normal and sparse counters at 720 s and 7200 s; on stopping counters per row is closer, p99 0.0704 against 0.125 at 720 s and a 15 s scrape, 0.0634 against 0.118 at a 60 s scrape, equal at 7200 s (`measure/partB-ports/startpoints.txt`).

#### Port: counters, and the rejected last-only rule

`rate`, relative difference from the raw answer, p99. 100 counters resetting every 500–799 samples ("normal") and 20 resetting every second sample ("fast reset"), 14 days; window `5 × res`, except 60 s for the 5 s level. Beside each figure, the rejected rule of reading each bucket's `last` only. Script and output: `measure/counter_distance.py`, `measure/results/counter_15s.txt`, `measure/results/counter_60s.txt`.

| level, range | 15 s scrape, normal | 15 s, fast reset | 60 s scrape, normal | 60 s, fast reset |
|---|---|---|---|---|
| 5 s, 1 m | exact (last-only: exact) | exact | exact | exact |
| 60 s, 5 m | 1.07 % (last-only 14.2 %) | 9.98 % (last-only 100 %) | p99 0, worst 30.1 % (last-only 33.3 %) | exact |
| 720 s, 1 h | 0.414 % (last-only 23.6 %) | 0.413 % (last-only 100 %) | 1.67 % (last-only 19.5 %) | 1.69 % (last-only 100 %) |
| 7200 s, 10 h | 0.0413 % (last-only 84.9 %) | 0.0411 % | 0.165 % (last-only 28.0 %) | 0.166 % |
| 86400 s, 5 d | 0.0034 % (last-only 100 %) | 0.0034 % | 0.0137 % (last-only 90.7 %) | 0.0138 % |

The port places one start point per window, at its first row (`inc+start`); the read places one per row, which measured the same on these counters. The start point is used only from 720 s (§1). At 5 s and 60 s it overstated by up to a scrape interval: p99 33 % at 5 s (15 s scrape) and 22 % at 60 s (60 s scrape). Without it those levels are as above.

#### Port: gauges

60 s and 720 s levels, windows aligned as §2 requires, 4,000 series over one day, level rows built before `flags` and the stale-marker rules of `building.md` §3.1. Script and output: `measure/gauge_distance.py`, `measure/results/gauge_15s.txt`, `measure/results/gauge_60s.txt`.

| function | 15 s scrape | 60 s scrape |
|---|---|---|
| `last_over_time`, instant selector, `max_over_time`, `min_over_time` | exact in every window | exact in every window |
| `sum_over_time` | addition order only, at most 3.06e-14 | exact at 60 s; at most 1.29e-15 at 720 s |
| `avg_over_time` | a mean of bucket means: p99 0.29 % at 60 s, 1.07 % at 720 s | exact at 60 s; at most 2.46e-15 at 720 s |

The 7200 s and 86400 s levels were not measured for gauges in the port; the 5 s level is measured by B2 on corpus E. `last`, `max` and `min` compose exactly up the chain, so they are exact on windows ending on bucket ends, which is every window the grid evaluates; `sum` differs from raw only in the order of addition, within 1e-12.

### 1.2 Kept on raw

| function | why |
|---|---|
| `irate`, `delta`, `resets` | measured from the 720 s level, 15 s scrape: `irate` p99 81 %, `delta` median 94 %, `resets` missed in 774 of 11,600 windows (`measure/results/gauge_15s.txt`) |
| `idelta`, `changes`, `count_over_time`, `quantile_over_time`, `stddev_over_time`, `stdvar_over_time`, `mad_over_time`, `first_over_time`, `ts_of_*`, `deriv`, `predict_linear`, `double_exponential_smoothing` | no column carries what they read. Not measured |
| native-histogram samples | the levels hold floats; a query whose routed selectors have a native-histogram sample in their ranges is read raw and evaluated as with routing off (owner, 2026-11-11) |

## 2. Choosing the level

The binary reads the levels at start and then every 60 s (`spawn_level_loop`, `LEVEL_REFRESH`, `crates/pulsus-read/src/metrics/rollup.rs:347`), and, clustered, the shard count; a failed read keeps the last good list, and nothing routes before the first success (`refresh_levels`, `crates/pulsus-read/src/metrics/rollup.rs:317`). Each level's width, switch point and the counter bucket count come from the comment the schema build wrote (`building.md` §2.2; `discovery_sql`, `crates/pulsus-read/src/metrics/rollup.rs:192`); the counter bucket count is the first row's:

```sql
SELECT name, toUInt32(extract(comment, 'rollup_res_ms=(\\d+)')) AS res_ms,
       toUInt64(extract(comment, 'rollup_from_ms=(\\d+)')) AS from_ms,
       toUInt32(extract(comment, 'counter_buckets=(\\d+)')) AS counter_buckets
FROM system.tables
WHERE database = {db} AND startsWith(comment, 'rollup_res_ms=') AND engine != 'Distributed'
ORDER BY res_ms
```
```sql
SELECT toUInt32(uniqExact(shard_num)) AS shards FROM system.clusters WHERE cluster = {cluster}
```

| # | rule |
|---|---|
| R1 | **Resolution.** For a range query, `res` is the largest level whose switch point is at most `end − start`, the widest level any selector may read; below the smallest level's, every selector reads raw. Defaults: levels 60, 720, 7200 and 86400 s, switch points 3 h, 16 h, 7 d and 90 d (`resolution`, `crates/pulsus-read/src/metrics/rollup.rs:390`) |
| R2 | **Grid.** The request's own times; when they are not bucket ends, the query is evaluated at the bucket ends and each step takes the bucket that holds it, up to `⌈t_last / L⌉ × L`; every fetch window ends at `t_last` less `offset`, so the steps after the last whole bucket take what is stored up to `t_last`; a query whose routed selectors have a native-histogram sample in their ranges is read and evaluated raw (`hist_n`, `crates/pulsus-read/src/metrics/render/routed.rs`) (`lattice`, `crates/pulsus-read/src/metrics/rollup.rs`; the step loop of `evaluate_with`, `crates/pulsus-promql/src/eval/mod.rs:601`) |
| R2a | **Rounding.** At the request's own steps: in a range query, a selector that is eligible, is read by `rate` or `increase` and has no level under `route` is rounded. Of the levels of width at most `res` whose time fits (G2): the largest `w` with `⌈r / w⌉ ≥ min_buckets(w)` (R2b) is read over `⌈r / w⌉ × w`; else `min_buckets(w) × w` of the smallest; else raw, unchanged. The rounded selector then routes under the unchanged `route` (`round_counter_range`, `crates/pulsus-read/src/metrics/rollup.rs:434`). A rounded `increase` is answered as `increase(x[r']) × r / r'`, floats and native histograms alike, and a rounded `rate` is not scaled, so `increase` stays `rate × r`. A rounded selector marks the answer `exactness: "rollup"`, even when only raw served it. The range asked is kept as `written_range_ms` |
| R2b | **Bucket-end range.** At the bucket ends a selector with range `r` is read over `n × L`, `n = max(⌈r / L⌉, min_buckets)`, never shorter than asked; `min_buckets` is `counter_buckets` for `rate` and `increase` at a level under 720 s and one otherwise, in `fits`, `round_counter_range` and here (`lattice_range`, `crates/pulsus-read/src/metrics/rollup.rs:509`; `min_buckets`, `crates/pulsus-read/src/metrics/rollup.rs:489`). `increase` and `sum_over_time` are scaled back to `r` |
| R3 | **Per selector**, the level read is the largest of width at most `res` that passes G1 to G3; none means raw (`route`, `crates/pulsus-read/src/metrics/rollup.rs:618`). G2 decides per selector whether the grid's times are a level's bucket ends |
| R4 | **Any resolution.** The route is decided before the pushdown (`routed_series`, `crates/pulsus-read/src/metrics/exec.rs`). A selector under a pushed `sum`, `avg`, `count`, `min`, `max`, `group`, `stddev`, `stdvar`, `quantile` (a constant parameter from 0 to 1), `topk`, `bottomk` or `limitk` (a constant number of members) over `rate`, `increase` or a function of `GRID_FNS` that a level serves (`crates/pulsus-read/src/metrics/grouped.rs`), alone or in a match with another or with a plain selector (issues #579 parts 4 and 5, #989), whose route is a level, is not read by this route: its node runs in the database over the route level's rows in one statement, falling back to this route. Its `offset` or `@` is the statement's grid (`grid_of`, `crates/pulsus-read/src/metrics/grouped.rs`). How a selector's series were found does not matter (`eligible`, `crates/pulsus-read/src/metrics/rollup.rs`): one the label cache could not answer reads its series and labels in its one statement (§3) |
| R5 | **Instant query** (`step = 0`): `res` is the largest level whose switch point is at most the smallest selector range, a selector without a range counting 0; G2 applies to its time, and nothing is rounded (`instant_resolution`, `crates/pulsus-read/src/metrics/rollup.rs`) |
| R6 | **Setup only.** The levels, switch points and counter bucket count are set when the schema is built, validated by `schema/schema.sh` and `pulsus_schema` with the same messages (`building.md` §1.2), and stored in each level table's comment; the binary reads them from there and has no setting for them |

| guard | rule (`fits`, `crates/pulsus-read/src/metrics/rollup.rs:651`; `excluded`, `crates/pulsus-read/src/metrics/rollup.rs:672`) |
|---|---|
| G1 range | a range function's range is a whole multiple of the width and at least one width, `counter_buckets` widths for `rate` and `increase` at a level under 720 s; otherwise a finer level that meets it, else raw. So `rate(x[1h])` at a 1 h step on 30 days reads the 720 s level, five 12-minute buckets, and `rate(x[5m])` reads the 60 s level |
| G2 time | the window's end, the grid time minus `offset` (or the `@` time minus `offset`), is a bucket end of the level; otherwise a finer level whose width divides it, else raw. `x offset 90s` on a 7-day query reads raw at the default levels: its window ends fall 30 s past a minute |
| G3 kind | `rollup_use` is set (§1); not in a subquery, `anchored` or `smoothed`, `info()`'s selector, or under a histogram-statistics function; the selector names its metric and carries no `__name__` matcher beside the name |

The published distances (§1.1, `docs/api.md` §3.6) were measured at `counter_buckets` = 5 and hold for that value.

## 3. The routed statement

Issue #810 part 1. A data row read is a built bucket (`building.md` §2.3); time not built gives no value. One statement per routed selector (`routed_fetch`, `crates/pulsus-read/src/metrics/render/routed.rs`), `{S}` the cache's list or the ID statement:

```sql
WITH ifNull((SELECT count() FROM {hist} WHERE org_id = {tenant} AND ({HIST_WHERE})), 0) AS hist_n
SELECT arm, fingerprint, t, t_last, last, min, max, sum, count, inc, flags, h, labels FROM (
  SELECT toUInt8(0) AS arm, fingerprint, t_end AS t, … FROM {route level table}
  WHERE kind = 0 AND org_id = {tenant} AND t_end > {lo} AND t_end <= {hi} AND {S} AND hist_n = 0
  UNION ALL  -- arm 3: raw floats over (rlo, rhi], with hist_n > 0
  UNION ALL  -- arm 1: raw native histograms over (rlo, rhi], with hist_n > 0
  UNION ALL  -- arm 2: the series' labels, when the cache could not list them
  UNION ALL  -- arm 4: hist_n
)
ORDER BY arm, fingerprint, t, reinterpretAsUInt64(last)
```

| rule | |
|---|---|
| `(lo, hi]` | the selector's fetch window, `hi` at `t_last` less `offset` |
| `(rlo, rhi]` | the selector's window in the routing-off plan |
| `{HIST_WHERE}` | the `OR` of `fingerprint IN ({S}) AND unix_milli > {rlo} AND unix_milli <= {rhi}` for the statement's own selector, and the same by the cache's list for each other routed selector the cache lists; the others are left out of a statement they would take past the query text cap |
| `hist_n > 0` | the statement returns raw samples, and the query is evaluated as with routing off: a read that returned level rows is read again raw, one statement of the raw arms alone a selector; a pushed node whose own sides hold no native-histogram sample is pushed again raw in the routing-off request's form, or read again raw when its count over its own sides alone found one; a pushed node whose own sides hold one falls back, but a `count`, `group`, `min` or `max` of a plain metric is pushed again raw |
| settings | `series_read_settings` for every routed statement |
| budget | the level and raw rows are charged; the labels and `hist_n` rows are not |
| history before a level's first run, and any bucket never built | no value from the level |

A pushed range function over a level (`fold_statement`, `crates/pulsus-read/src/metrics/render/stages.rs`) reads the route's level alone: `rate` and `increase` the counter's columns, any other the one column its use names, a value a bucket (`LevelSample`, `crates/pulsus-read/src/metrics/rollup.rs`), as an unpushed one does. Its series are numbered in this process and sent as a table beside the statement; for a match of two selectors the table also gives each series the number of its matched pair and its side, and the statement joins the two results by that number (issue #989); its reply is one row a group, the group's number and its points in step order, which the reader joins into runs of equal steps and charges one unit each. Its own histogram count and `hist_n`, when there are any, come as rows under number 0 and are not charged, and so does the time the level is built to where the windows move with the steps; a node with one window ends it there inside the statement (`level_start`, `crates/pulsus-read/src/metrics/render/grouped.rs`). A node whose windows move with the steps and that lists no series sends no such statement: its selector is read as an unpushed one, and that statement tells how far the level is built; one whose sides have series and no match does send it.

### 3.1 Rows read

The same B2 run recorded `read_rows` of both routes per query (`measure/results/live-metrics-rollup.txt`). For the normal counters' `rate` and the gauges' `avg_over_time`:

| level | `rate(c_normal[5 × res])`: routed / raw | `avg_over_time(g[res])`: routed / raw |
|---|---:|---:|
| 60 s, 1 day | 151,552 / 1,163,264 | 157,696 / 1,156,608 |
| 720 s, 3 days | 37,888 / 2,326,528 | 50,140 / 2,316,800 |
| 7200 s, 8 days | 588,863 / 4,653,056 | 24,936 / 4,645,376 |
| 86400 s, 8 days | 10,280 / 4,653,056 | 1,305 / 2,896,896 |

Measured before issue #810: the routed reads then included the finer levels and raw after each level's watermark.

## 4. How users see the levels

### 4.1 The user documentation

`docs/api.md` §3.6 states §2's rule in users' terms, the table of §1, the distances of §1.1, freshness, and the largest level each query range may read with the defaults; that table is there, not here.

### 4.2 From a running server

`GET /api/v1/status/runtimeinfo` carries `rollupLevels`: the discovered levels in duration form, smallest first (`rollup_levels`, `crates/pulsus-server/src/prom_api/encode.rs:1210`; `status_runtimeinfo`, `crates/pulsus-server/src/prom_api/handlers.rs:1147`). `["1m","12m","2h","1d"]` for the default; `[]` when none are built and before the first discovery.

| candidate | verdict |
|---|---|
| `runtimeinfo` | chosen: it already reports a fact the binary reads from the database, `storageRetention`, and clients that do not know the new field ignore it |
| `status/flags` | not chosen: it is the map of the binary's own flags, and the levels are not a flag of the binary |
| `status/config` | not chosen: it is the binary's configuration file, and the levels are not in it |
| a new endpoint | not chosen: one more path to document where an existing one fits |

### 4.3 Explain

With `X-Pulsus-Explain: 1`, a routed selector has:

| stage | note |
|---|---|
| `rollup_route` | `<table>, use <RollupUse>, step <s>, range <r>`, and ` (asked <written>)` after the range when it was rounded (`route_note`, `crates/pulsus-read/src/metrics/explain.rs:632`) |
| `rollup_piece` | the selector's one statement and `<table>.<column> served (lo, hi]`, or `native histograms: read raw (rlo, rhi]` |

`exactness` is `"rollup"` when the query's steps take the value of the bucket that holds them (R2), when a selector's range was rounded (R2a), or when a selector is read at a level, whatever rows it returned; a query read raw for native histograms is `"raw-exact"`, as with routing off (`exactness: if explain.rollup`, `crates/pulsus-server/src/prom_api/encode.rs:401`).

## 5. What this evidence cannot see

| gap | status |
|---|---|
| clustered reads (§3) | each shard's series answer from its own newest bucket, but a node of one window, and a panel, end at the newest bucket every shard has built; `a_pushed_level_node_is_one_statement_on_two_shards` |
| §1.1's distances come from one synthetic corpus at a 15 s scrape, and corpus E at 5 s for the 5 s level, phases off the bucket edges | the edge case is the measured `avg_over_time` figure above; other scrape intervals were measured only in the ports |
| an ordinary NaN in a counter: raw `rate` reads NaN when the window's first or last value is NaN, the level reads a number | stated in `docs/api.md` §3.6; not measured |
| the cost of a routed query at production size | §3.1 is corpus D only |
