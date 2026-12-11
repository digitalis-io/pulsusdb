# Stage S: series resolution

Stage S decides, once per selector, **which series the selector reads and how the SQL names them**. It is the only stage that reads the label cache or sends a series lookup.

## 1. Inputs and outputs

| in | out |
|---|---|
| each selector's metric name, matchers and window (from stage R); `candidates` (from stage R); `now_ms`; the label cache's per-tenant index | `selectors[i].series = SeriesPlan { naming, basis, note }`; the lookup phase's statements; refusals, recorded in selector order |

## 2. The two views of a selector's series

A selector's series set is known in one of five ways. `naming` records which:

| `Naming` | when (today, cited) | SQL form (see [naming-and-tenancy.md](naming-and-tenancy.md)) |
|---|---|---|
| `Listed { from: Cache }` | the label cache answers for the window: inside its covered edge and its freshness bound (`LabelledResolution::Series`, `labels.rs:203`) | the IDs, inline or as an array |
| `Listed { from: CacheAtNow }` | #987: a `StaleCache` miss whose window ends after now, asked again at now (`exec.rs:3133`, `resident_list_upto`, `labels.rs:1956`) | as above |
| `Listed { from: Lookup }` | the split lookup statement returned 1–256 rows (`exec.rs:3267`–`3269`) | as above |
| `Lookup { inside }` | the cache cannot list it and the lookup stays inside the read, for a reason in `inside` | the lookup nested in the statement |
| `Groups` | a selector with no single metric name, resolved by the cache's name fan-out (`resolve_multi`, `exec.rs:2968`) | the IDs, inline |
| `Index` | no metric name and no `__name__` matcher: statement R over the label index, inside the read (`resolves_through_the_label_index`, `exec.rs:6299`) | statement R nested |
| `None` | the name matchers exclude the concrete name, no group matched, or zero listed | no statement |

`basis` is the resolution **at first ask**, before any lookup statement and before #987's second ask. It is `Listed(members)` or `Miss(FallbackReason)`. `FallbackReason` (`labels.rs:102`) is `ColdCache`, `StaleCache { age_ms }`, `OutOfWindow`, `OverCardinality`, `RegexUnsupported` or `RegexTooLarge`.

**Which view each consumer reads.** This table is the whole contract (invariant I3). Today each consumer picks a view by where it sits in `read_selectors`, as cited:

| consumer | reads | today |
|---|---|---|
| histogram scope (other routed selectors' native-histogram condition) | `basis` | built before the split lookup, from the first resolution (`exec.rs:1571`, `:5739`) |
| grouped instant push decision | `basis` (its members per group) | `originals`, the saved miss (`exec.rs:2111`); a miss declines with `ResolutionNotFingerprints` (`grouped.rs:780`) |
| `info()` cap on a listed read | `basis` | the resolution (`exec.rs:1903`); `info()` is never split (`exec.rs:3121`) |
| every SQL renderer; zero-series skips; level members; `SplitListedMembers` | `naming` | the resolution after the split |
| explain `series_resolution` | `note` | `exec.rs:1910`–`1937` |

## 3. Three passes

```mermaid
sequenceDiagram
    participant S as stage S
    participant LC as label cache
    participant CH as ClickHouse
    S->>LC: resolve(selector, window) per selector
    LC-->>S: Series(pairs) | SqlFallback(reason)
    Note over S: decide: Listed / Lookup{inside} / pending lookup / refusal (recorded)
    S->>CH: lookup statements, together (phase L)
    CH-->>S: rows per pending selector
    Note over S: finalize: 1–256 rows → Listed{from: Lookup}; 0, >256, error → Lookup{inside}
    Note over S: raise the first recorded refusal in selector order
```

**Decide.** For each selector the cache cannot list, the split-lookup rules run in this order (today `split_lookups`, `exec.rs:3074`):

| rule | result | today |
|---|---|---|
| `info()` selector | `Lookup{inside: Info}` | `exec.rs:3121` |
| raw side of a candidate pushed range or join node | `Lookup{inside: PushedRaw}` | `exec.rs:3125` |
| a `StaleCache` miss ending after `now_ms`, listed at now within 10,000 candidates and min(`cache_max_series`, 256) matches | `Listed{from: CacheAtNow}` | `exec.rs:3133` |
| more than 128 series held | `Lookup{inside: OverHeld}` | `exec.rs:3180` (`SPLIT_LOOKUP_MAX_HELD`, `:696`) |
| more than 256 resident in the window's hours | `Lookup{inside: OverHours}` | `exec.rs:3198` |
| otherwise | a pending lookup statement | `split_lookup_query`, `exec.rs:661` |

**Lookups.** Every pending lookup is sent together (`exec.rs:3223`). This is phase L of the execution ([execution-and-explain.md](execution-and-explain.md)).

**Finalize.**
- 1–256 rows → `Listed{from: Lookup}`.
- 0 rows, more than 256, or a failed statement → the miss stands as `Lookup{inside}`, with today's explain note.
- Then the first recorded refusal, in selector order, is raised.

## 4. The lookup statement

`sum by (instance) (rate(node_cpu_seconds_total{mode="user",job="node"}[12m]))` over 48 h runs past the cache's 24 h window, so it is a miss (`OutOfWindow`). Its lookup, as captured on the dev cluster:

```sql
SELECT fingerprint, any(name) AS metric_name, any(label_text) AS labels
FROM (
  SELECT fingerprint, metric_name AS name, labels AS label_text
  FROM metric_labels_dist
  WHERE org_id = ''
    AND metric_name IN ('node_cpu_seconds_total')
    AND fingerprint IN (
SELECT fingerprint
FROM metric_series_dist
WHERE org_id = ''
  AND day BETWEEN '2026-12-08' AND '2026-12-10'
  AND bitAnd(hours, multiIf(day = '2026-12-08' AND day = '2026-12-10', 0, day = '2026-12-08', 16515072, day = '2026-12-10', 524287, 16777215)) != 0
  AND fingerprint IN (
    SELECT arrayJoin((SELECT groupUniqArray(fingerprint) FROM (
      SELECT fingerprint FROM metric_labels_dist
      WHERE org_id = '' AND metric_name = 'node_cpu_seconds_total'
        AND JSONExtractString(labels, 'mode') = 'user'
        AND JSONExtractString(labels, 'job') = 'node'
    ))) AS fingerprint
  )
    )
)
GROUP BY fingerprint
ORDER BY metric_name, fingerprint
LIMIT 257
```

It returned 122 series, so the selector became `Listed{from: Lookup}` and the level aggregate named them inline.

Why this shape:
- **Matchers run once.** The innermost read is a scalar set over the label table, keyed `(org_id, metric_name, fingerprint)`, so the label matchers are evaluated once per series.
- **The window is exact to the hour.** The activity table `metric_series` holds one row per series per day with a 24-bit hour mask; the `day BETWEEN` prunes by partition, and the mask selects exactly the window's hours.
- **`LIMIT 257`.** One row past the cap tells "more than 256" from "exactly 256" without counting.

## 5. Refusals owned here

| refusal | condition | today |
|---|---|---|
| `400 bad_data` (`InvalidRegexMatcher`) | an uncompilable matcher, judged by the database's RE2 rules | `exec.rs:3009`, `:1881` |
| `422` `NamelessSelectorUnresolvable` | the cache cannot resolve a name-less selector | `exec.rs:3016` |
| `422` `MetricFanout` | more metric names than `max_metric_fanout` | `exec.rs:3021` |
| `422` `CacheScan` | the name fan-out scanned more than `max_cache_scan` entries | `exec.rs:3027` |
| `422` `InfoCardinality` | an `info()` selector lists more than `max_info_series` | `exec.rs:1903` |

All of them are raised after the lookup phase, in selector order, as today.

## 6. Invariants

- **S-1.** Stage S is the only reader of the label cache for a storage request (the memory route reads it for its own route, under its own snapshot, `promql_recent.rs:1098`).
- **S-2.** `basis` is never written after decide. `naming` is written by decide and, for a pending lookup, by finalize; never later.
- **S-3.** Every selector ends with exactly one `naming`.
- **S-4.** Refusals keep today's order: after phase L, first in selector order.
