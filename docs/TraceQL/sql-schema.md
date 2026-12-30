# TraceQL storage: the tables, the SQL, and what each costs

**Where this document compares with *today's* engine, it means the previous trace search engine, which issue #602 part 2c-2b deleted — its test binaries, goldens and benches in part 2c-2b-1, its code and the unit tests inside it in part 2c-2b-2 — and the previous trace metrics and service-graph SQL, which #602 part 3a deleted; §5.2–§5.3 are the search route's design.** **Parts of this document describe the schema controller, the migration catalogue and the TTL rotation, which no longer exist. The schema is now `schema/schema.sql`, built by `schema/schema.sh`; the binary creates no schema, and retention is the TTL each table is created with.** **Since #597 §5.6's `compare()` statement is served with each value's type taken from its column and `topN` per key and side; `crates/pulsus-read/src/traces/spans/metrics.rs` is authoritative.** **Since #599 §5.7's service graph is per-minute totals from a refreshable view over the minutes it has finalized plus a bounded grouped scan of the calls not wholly inside them, not a self-join; a half stored after its interval became eligible can be in neither (`docs/api.md` §4.5); `schema/schema.sql` and `crates/pulsus-read/src/traces/spans/graph.rs` are authoritative.** **Since #600 part 3 a `sum`/`min`/`max`/`avg_over_time` exemplar carries its span's own target value — `argMax((trace_id, start_ns, <the target's value>), (duration_ns, span_id))` — and that is its `value`, not the series' sample (`docs/api.md` §4.4); the exemplar tuples written below predate it.** Companion to `docs/TraceQL/functional-requirements.md` (requirements, data, **Since #601 part 4b the trace store holds seven tables, not five, and the counts, targets, storage figures and statement contracts below predate it, except the clustering and sharding-key passages, which name the new tables.** `tag_bucket_values` holds each 5-minute bucket's span-attribute values per service and key, storing at most 101 distinct `(value, type)` pairs: up to 100 answer exactly, and a 101st marks the bucket overflowed. It answers a values read for a `span.<key>` whose `q` is a single filter of exactly one `resource.service.name` equality; when a whole bucket of the window is overflowed, the request is answered by the span read in a second statement — the one exception this part adds to one statement per request. `error_spans` holds the error spans' non-attribute columns; it answers a single-filter, non-structural search or non-`compare()` metrics query with a top-level `status = error` that reads only `status`, `statusMessage`, `kind`, `name`, `duration`, `span:id`, `trace:id`, `resource.service.name`, `traceDuration`, `rootName` or `rootServiceName`. Measured on g1: the store is 43.89 B/span over the seven tables (`tag_bucket_values` 0.734, `error_spans` 0.245), and between replicas an error span's columns cross once more in `error_spans`, 0.253 B/span (0.63% of the span stream), while `tag_bucket_values` replicates to every node. The current statements are `docs/api.md` §4.2 and §4.3 and `schema/schema.sql`. **Since #601 part 4c the trace store holds eight tables: `service_bucket_resources` records which resources each service's spans used in each 5-minute bucket, and answers a values read for a `resource.<key>` whose `q` is exactly one `resource.service.name` equality over the whole window (0.0019 B/span on g1, replicated to every node). A statement that keeps one row per span identity computes every value it reads from those rows inside that step, and a metrics `by()` on a resource attribute reads a label computed once per resource.** **Since #601 part 4a only a statement that reads the nested-set numbering runs with `final = 1`; where this document says every read carries it, that predates it, and how a span stored more than once is read is `docs/api.md` §1.0.** **The tag catalogs `tag_names` and `tag_values` are no longer time-less: each row carries `last_start_ns`, expires with the spans, and is listed only while a span carrying it is within retention (docs/configuration.md §7, docs/api.md §4.3).**
benchmark, test cases) and `docs/TraceQL/server-implementation.md` (write path
and compiler). Every number was produced by a script in `docs/TraceQL/measure/`
on ClickHouse 26.3.29.7 limited to 4 CPUs and 6 GB, over corpus g1 — 2,000,064
spans, 70,413 traces, three hours, 24 services — in the run of 2026-09-23 that
wrote `measure/results/`. Revisions of this document made after that run compare
its counted claims against the tree and against `results/`; they do not
re-measure the corpus, and `measure/README.md` says what that separation is. Where the reference is quoted it
is the pinned build `grafana/tempo:3.0.2@sha256:cda87c21…`
(`deploy/e2e/compose.single.yaml:158`) on the same machine, the same corpus and
the same 4 CPUs and 6 GB.

Storage is **single-tier**: local disks, replicated the way ClickHouse
replicates anything. The object-storage requirements were withdrawn by the owner
on 2026-09-22 (`functional-requirements.md` §2), so there is no hot/cold split
and no offload path here.

---

## 1. Five tables

```
     spans        one row per span, everything the span carries
       key: (5-min bucket, trace_id, start_ns, span_id, kind)   granule 2048
       partition: the UTC day of start_ns
       attrs: a JSON column - one stored subcolumn per attribute key, typed

     resources    one row per DISTINCT resource per day; spans carry a 128-bit id
       key: (service, resource_id)      service.name is dropped from attrs ONLY
                                        when its value is a non-empty string;
                                        spans.service_type names its arm

     traces       one row per (day, trace): extent, last start, root, services,
                  and the trace's own distinct 5-minute span buckets  granule 1024
       key: trace_id

     tag_names    one row per distinct (scope, key)          48 rows for g1
     tag_values   one row per distinct (scope, key, value, type)   304,070 rows
       both time-less and without a TTL, which is what docs/api.md 4.3 requires
```

No attribute-value index, no payload blob, no edge ledger, no recency table, no
error table, no re-sorted projections. `spans` carries three skip indexes,
`bloom_filter(0.01)` over `service`, `name` and `resource_id`; §9 prices them.

The DDL is `measure/schema.sql`, which is what every measurement ran against;
the staging table it builds from is `measure/staging.sql`, loaded by
`measure/load_staging.sh`. Clustered, each table becomes its `Replicated*`
engine with the macros the schema controller already renders, sharded by
`cityHash64(trace_id)` so a trace is whole on one shard.

### 1.1 Why each part of the sort key is there

```
   intDiv(start_ns, 300000000000)   every read is time-bounded; 5 minutes is
          the time bucket           fine enough that an hour window over-reads
                                    at most 5 minutes at each end, and a trace
                                    stays inside one bucket (measured: 1.0003
                                    buckets per trace)
   trace_id                         a trace's spans are contiguous, so a fetch,
                                    a hydration and a per-trace evaluation are
                                    key reads rather than scans
   start_ns, span_id, kind          a stable order inside a trace, and the rest
                                    of the ReplacingMergeTree key: a retried
                                    span collapses, a Zipkin shared span (one
                                    id, two kinds) does not
```

`service` is deliberately **not** in the key. It was measured there — it prunes
a service-scoped read to that service's granules — and §5.8 gives both sides
with numbers; the trace-centric reads won, because their penalty grows with the
number of services in the deployment while the service prune's benefit does not
extend to anything else.

## 2. What it costs to store

Measured after one merge per table (`system.parts`, `system.columns`):

| table | rows | bytes on disk | bytes per span |
|---|---:|---:|---:|
| `spans` | 2,000,064 | 79,696,928 | 39.847 |
| `traces` | 70,413 | 3,536,708 | 1.768 |
| `tag_values` | 304,070 | 1,691,983 | 0.846 |
| `resources` | 68 | 6,524 | 0.003 |
| `tag_names` | 48 | 1,190 | 0.001 |
| **total** | 2,374,663 | **84,933,333** | **42.465** |

These figures were measured with no `CODEC` clause on `resources`, `tag_names`,
`tag_values` or `traces.day`; the shipped migrations give those fifteen columns
`CODEC(ZSTD(1))`, so the four non-span rows and the total price the measured
schema rather than the shipped one. The `spans` rows and the ratio below are
unchanged by that.

Non-span tables are **6.570%** of the span table. Against today's six tables on
the same bodies: 1,508,935,285 bytes, 754.44 per span (753.79 after a full
merge). Against the reference's three active blocks: 209,324,594 bytes, 104.66
per span.

The span table, column by column (compressed bytes per span):

| column | B/span | column | B/span |
|---|---:|---|---:|
| `attrs` (5.45 values per span) | 10.871 | `trace_id` | 0.596 |
| `span_id` | 8.004 | `service` | 0.430 |
| `end_ns` | 4.704 | `kind` | 0.412 |
| `parent_span_id` | 4.015 | `scope_name` | 0.190 |
| `start_ns` | 3.674 | `links` | 0.039 |
| `duration_ns` | 3.595 | everything else | < 0.02 |
| `resource_id` | 1.495 | | |
| `name` | 0.937 | | |
| `events` | 0.678 | | |

`span_id` is 8 random bytes and does not compress; it is the largest irreducible
cost, which is the sign the rest is near the floor. **`end_ns` is the second
largest addition issue #587 made** — absolute nanoseconds under
`CODEC(Delta, ZSTD(1))`, where `duration_ns` holds a small difference under
`T64` — and `kind` went from 0.252 to 0.412 when it widened from a byte to the
protocol's own signed integer. The table compresses **6.405×** (254.1 B/span
uncompressed → 39.68); today's tables 4.53×.

### 2.1 The model, so a reader can substitute their own workload

Let `A` be span attributes per span, `R` resource attributes per resource, `k`
spans per trace, `d` distinct resources per day, `V` distinct attribute values
in retention.

| dimension | expression | g1 |
|---|---|---|
| span row, fixed part | ids, times (start **and** end), name, kind, status, resource id ≈ 28 B/span | 28.1 |
| span attributes | ≈ `A` × 1.99 B — one typed subcolumn per key over a sorted run | 10.87 |
| events and links | their own attributes at the same rate | 0.72 |
| resources | 1.49 B/span for the id, plus `d` × `R` per day — **not** × spans | 1.49 + 0.003 |
| per-trace index | ≈ 50.2 B per trace ⇒ 50.2/`k` per span | 1.77 |
| tag catalogs | ≈ `V` × 5.6 B, and one row per distinct key | 0.85 |
| **total** | ≈ 28.1 + 1.99·`A` + 50.2/`k` + 5.6·`V`/spans | **42.465** |

`A` moves the total; `V` is the one term that grows with cardinality rather than
volume, and it is the price of the time-less value catalog `docs/api.md` §4.3
requires. Today's layout charges the same attribute about 24 B/span/value
(493 B/span for 20.4 values), because it stores it three times and carries
`trace_id`, `span_id`, `timestamp_ns` and `duration_ns` beside each copy.

**Where the value catalog is not bounded.** `tag_values` grows with distinct
values, exactly as today's `trace_tag_catalog` does, and neither has a
cardinality bound — a key whose values are unique per span grows it linearly.
That is today's shipped behaviour and today's shipped risk; the design does not
change it, and the case is listed as future work rather than claimed solved.

## 3. How an attribute is stored

### 3.1 One stored subcolumn per key, typed

`attrs` is ClickHouse's `JSON` type: each key becomes its own subcolumn and each
value keeps its OTLP type (`Int64`, `Float64`, `Bool`, `String`, `Array(...)`).
A filter on one key reads that key's subcolumn and nothing else.

A key is written with `.` escaped, because ClickHouse reads a dot as nesting:

```
   OTLP key                   stored path            read as
   http.response.status_code  http%2Eresponse%2E…    attrs.`http%2Eresponse%2Estatus_code`
   a.b   (a dotted key)       a%2Eb                  distinct from the nested object {"a":{"b":…}}
   a%2Eb (a literal percent)  a%252Eb                distinct from a.b
```

ClickHouse's own escape (`json_type_escape_dots_in_keys = 1`) is **not**
injective: `a%2Eb` and `a.b` both become `a%2Eb`, and the second insert fails
with `Duplicate path found during parsing JSON object`. The write path therefore
escapes `%` as `%25` first; the compiler renders the same two substitutions, and
the reader reverses them (`tqd_unescape` in `measure/schema.sql`).

### 3.2 Typed comparison, and the rule that nearly went wrong

```sql
-- { span.http.response.status_code >= 500 }
coalesce(attrs.`http%2Eresponse%2Estatus_code`.:Int64   >= 500, false)
OR coalesce(attrs.`http%2Eresponse%2Estatus_code`.:Float64 >= 500, false)
```

**`coalesce` is load-bearing.** A missing variant reads NULL and `NOT NULL` is
NULL, so the obvious rendering of `!=` — `NOT (x = 200 OR y = 200)` — returned
**0 rows** where the correct answer is 1,737,881. Every compiled comparison
wraps each typed read in `coalesce(…, false)` and expresses negation over the
result; `T-A1` pins it.

### 3.3 What JSON cannot hold, and where it goes instead

Measured against 26.3.29.7 by inserting each case:

| value | text JSON | this design |
|---|---|---|
| duplicate key in one span | insert **fails** | the write path keeps the first value, which is the scope-precedence rule already documented |
| `NaN`, `±Inf`, `1e400` | insert **fails** | written through RowBinary's **binary** JSON encoding, which carries a typed `Float64`; verified: a stored `+Inf` answers `> 500` with 1 |
| empty object | the key disappears | goes to `attrs_other` |
| bytes value, an array with no JSON rendering | not representable | `attrs_other`, a string holding the OTLP `AnyValue` for those keys only |
| nested object | becomes nested paths of its own | kept, and distinct from the escaped dotted key — **while every leaf at every depth is storable as a JSON path**; one leaf that is not sends the whole attribute to `attrs_other` under its own key (issue #587) |

`attrs_other` is empty for every span in g1 and costs 1,081 bytes in total,
which is what a constant column costs on this corpus — the same figure as
every other all-default column of the amended table.

## 4. Reads never double-count a retried span

The span table is a `ReplacingMergeTree` whose key ends in `span_id, kind`, and
every read carries `final = 1`.

- A retry inside **one** insert block collapses on the spot: the fixture's
  duplicated body stores 9 rows, not 11.
- A retry in a **later** block collapses at the next merge; `final = 1` makes
  the answer exact before that merge. Measured with 1% of spans duplicated in an
  unmerged part: `rate() by service` answers 2,020,027 rows without it and
  2,000,064 with it, at 41 ms against 68 ms over twelve runs each.
- Once the part is merged the setting costs nothing measurable: twenty
  alternating pairs on a single active part gave equal medians (32 ms each way).

## 5. The SQL each query shape compiles to

Generated by `measure/make_sql.py` into `measure/sql/`. Those are the shapes the
benchmark times; for the statement **every** query in the repository's TraceQL
corpus compiles to, see `docs/TraceQL/query-catalogue.md` and the two files per
served query in `measure/catalogue-sql/` — the statement the route issues and
the membership query the catalogue's answer column comes from. Measurements are the
median of five warm and three cold runs (`results/g1-new-design.tsv`);
"returned" is the RowBinary body, which is what crosses to PulsusDB.

### 5.1 One window rule, rendered three ways from one value

```sql
WHERE start_ns >= 1790084801000000000 AND start_ns < 1790095601000000000
  AND intDiv(start_ns, 300000000000) BETWEEN 5966949 AND 5966985
```

The rule is `start <= ts < end` (owner decision, 2026-09-22), and it holds
wherever a **request** window selects spans: search, the store-backed tag reads,
the metrics evaluation window and both halves of the service graph. Three of
those are already half-open in the tree and change nothing;
`functional-requirements.md` §4.1 is the inventory, one row per window, read off
the code, and it also says which windows are **not** covered by the rule: the
per-step range selector inside a metrics query and `compare()`'s own
`start`/`end` arguments both keep the right-closed instants the query language
defines for them. The
**row bound**, the **bucket bound** and the day-partition bound are rendered from one value —
the last nanosecond the window includes, `end - 1` — because when they are
rendered separately one can be narrower than the other and answers lose rows
silently; the existing `window_sql` module exists for exactly that reason and
gains a third rendering.

The bucket bound is not redundant: ClickHouse does **not** derive a key
condition on `intDiv(start_ns, …)` from a condition on `start_ns`. Measured on
this table: **980 of 980** granules without it, **26 of 980** with it.

### 5.2 Search: one statement, three reads

```sql
WITH
    1790084801000000000 AS s, 1790095601000000000 AS e,
    (SELECT (groupArray(trace_id), groupArray(keys))
     FROM (SELECT trace_id, max(start_ns) AS last,
                  groupUniqArray(intDiv(start_ns, 300000000000)) AS keys
           FROM spans
           WHERE start_ns >= s AND start_ns < e
             AND intDiv(start_ns, 300000000000) BETWEEN 5966949 AND 5966985
             AND (service = 'checkout')
           GROUP BY trace_id
           ORDER BY last DESC, trace_id ASC
           LIMIT 20)) AS top                                  -- (1) the answer's traces
SELECT m.trace_id, t.root_service, t.root_name, t.start_ns, t.end_ns - t.start_ns,
       m.last, m.matched, m.spans
FROM (SELECT trace_id, max(start_ns) AS last, count() AS matched,
             arraySlice(arraySort(x -> (x.2, x.1),
                        groupArray((span_id, start_ns, duration_ns, service))), 1, 3) AS spans
      FROM spans
      WHERE (intDiv(start_ns, 300000000000), trace_id) IN                      -- (2) exact keys
            (SELECT arrayJoin(arrayFlatten(arrayMap((t, ks) -> arrayMap(k -> (k, t), ks),
                                                     top.1, top.2))))
        AND start_ns >= s AND start_ns < e
        AND intDiv(start_ns, 300000000000) BETWEEN 5966949 AND 5966985
        AND (service = 'checkout')
      GROUP BY trace_id) AS m
LEFT JOIN (SELECT trace_id, min(start_ns) AS start_ns, max(end_ns) AS end_ns,
                  min(root) AS r,
                  if(r.1 = 0, if(length(r.4) <= 8192, r.4, substringUTF8(r.4, 1, 2048)), '') AS root_service,
                  if(r.1 = 0, if(length(r.5) <= 8192, r.5, substringUTF8(r.5, 1, 2048)), '') AS root_name
           FROM traces WHERE trace_id IN (SELECT arrayJoin(top.1)) GROUP BY trace_id) AS t  -- (3)
      USING trace_id
ORDER BY m.last DESC, m.trace_id ASC
```

- **The top-K is computed once**, as a scalar subquery. Written as an ordinary
  CTE it ran twice — 4,098,432 rows read against 2,098,370 — because ClickHouse
  inlines CTEs and only a scalar is computed once.
- **The detail read is by key**, so the spans of twenty traces are fetched
  without touching the window again.
- **The answer is final**: one row per trace with the root, the extent, the
  matched count and the capped spanset. 3,118 bytes for twenty traces.

**Every `|` stage is one fold** (issue #602 part 2a,
`crates/pulsus-read/src/traces/spans/fold.rs`). With a later filter, a `by()`
or an aggregate, the detail read, and the top-K when a stage decides survival,
read the span rows in three levels: **fine groups** by `trace_id` and every key
the segment writes, each holding its aggregates' partials; the **merged** level,
where each aggregate is merged over its prefix group (`trace_id` and the keys
written before it) by a window function, and a group's survival is the AND of
its passes; and the **trace**, whose `matched` and spans are the union of the
surviving groups. A `coalesce()` after an aggregate ends a segment: its span rows
are handed on through `ARRAY JOIN`, each marked with whether its group survived.
The detail read of `{ } | by(name) | count() > 2`:

```sql
FROM (SELECT trace_id, max(g_last) AS last, sumIf(n_end, alive) AS matched,
             arraySlice(arraySort(x -> (x.2, x.1), arrayFlatten(groupArrayIf(g_spans, alive))), 1, 3) AS spans,
             arrayMap(x -> (x.2, x.3, x.4), arraySort(x -> x.1,
                      groupArrayIf((g_order, g_attrs, n_end, g_spans), alive))) AS groups
      FROM (SELECT trace_id, g_last, n_end, g_spans, tuple(o0) AS g_order,
                   [(k0, t0), (toString(mn0), 'Int64')] AS g_attrs,
                   n_end > 0 AND (mn0 > 0 AND (toFloat64(mn0)) > toFloat64('2.0')) AS alive
            FROM (SELECT *, n0 AS mn0, fp0 AS o0                          -- merged
                  FROM (SELECT trace_id, toString(name) AS k0, '' AS t0,  -- fine
                               countIf(true) AS n_end, countIf(true) AS n0,
                               maxIf(start_ns, true) AS g_last, countIf(true) AS nb0,
                               minIf((start_ns, span_id), true) AS fp0,
                               arraySlice(arraySort(x -> (x.2, x.1),
                                          groupArrayIf((span_id, start_ns, duration_ns, service, <projection>), true)), 1, 3) AS g_spans
                        FROM spans
                        WHERE <the same three reads>
                        GROUP BY trace_id, k0, t0)))
      GROUP BY trace_id) AS m
```

`true` is the condition alive at each stage: the selector ANDed with the
filters written before it. An intrinsic key's `t<j>` is `''`; an attribute key's
is its stored type.

```text
{} | by(span.a) on the catalogue fixture, trace 1111…

  span …0001   a = 1     stored Int64      ->  ('1', 'int',    1 span)
  span …0003   a = 1.0   stored Float64    ->  ('1', 'double', 1 span)

  the label alone: one group of two spans, and no arm to render it in
```

**`<the group field>` is rendered as TEXT beside its STORED TYPE** —
`toString(…) AS k<j>, <the type> AS t<j>`, both in the `GROUP BY`. Two rules
meet there:

* An attribute read is a `Dynamic` value and ClickHouse refuses those as
  grouping keys outright (code 44, *"Data types Variant/Dynamic are not allowed
  in GROUP BY keys"*), so a statement that groups on the bare read does not run
  at all.
* `docs/api.md` §4.2 renders an attribute group key **in the arm the sender
  stored it as**, and an integer `1` and a double `1.0` have the same text. A
  statement that groups on the label alone therefore merges two groups the API
  keeps apart, and leaves the response layer no way to choose the arm. The
  catalogue fixture has exactly that pair on one trace, and the statement
  answers `('1', 'int', 1 span)` and `('1', 'double', 1 span)`.

The type column is for an **attribute** key only: an intrinsic's type follows
from the intrinsic, and `resource.service.name` is always a string, so for those
the group is the label alone.

This is not a detail. Review round 5 found the catalogue rendering the bare
read, so **every** `by(<an attribute>)` search — a shape §3.2 documents as served
— was a statement the database rejected, and no corpus query groups by an
attribute, so nothing noticed. `measure/catalogue-extra.tsv` now carries the four
queries that reach the rule.

The cost table below was measured on `measure/sql/c05_by_attribute.sql`, which
casts the label and does **not** read the type; that statement and its figures
are unchanged. What the type column adds is one read of `dynamicType(attrs.k)` —
the discriminator ClickHouse already reads to answer `attrs.k` at all — and one
more `GROUP BY` key over a short string. That is an argument from what the two
statements read, not a second measurement.

Three more rules are in that shape, and each is one a simpler statement gets
wrong: the groups come back in **first-appearance order**, which is
`min((start_ns, span_id))` per group, nested under the groups of the keys written before it, and not the group value's own order; a span
**lacking the key is in the one `nil` group**, as `docs/api.md` §4.2 and today's engine place it; and the top-K
that chooses the twenty traces is still per trace, not per group, so a trace with
many groups does not crowd out another trace. `| coalesce()` drops the keys again.

Five of these are rows of `measure/perturbations.tsv` — first-appearance order,
the missing-key rule, the label's rendering, the stored type beside it and
`coalesce()` — each with a query that tells a wrong rule from the right one. The top-K is not a row and cannot be:
for a `by()` with no aggregate after it, the subquery that chooses the twenty
traces is the same one the ungrouped statement issues, and the group key does
not appear in it at all, so there is nothing there to change.

| search shape | rows read | returned | warm | cold | reference |
|---|---:|---:|---:|---:|---:|
| `{}` | 2,045,122 | 3,001 | 62 ms | 75 | 9 ms |
| a service | 2,048,194 | 3,118 | 36 | 56 | 10 |
| a service and `status = error` | 2,060,229 | 2,287 | 33 | 60 | 36 |
| `span.http.response.status_code >= 500` | 2,040,002 | 2,557 | 47 | 68 | 19 |
| `duration > 2s && kind = server` | 2,054,417 | 2,151 | 36 | 66 | 18 |
| a regex on `span.http.route` | 2,043,074 | 2,638 | 46 | 74 | 9 |
| `span.app.user.id = "u-10013"` | 2,012,354 | 546 | **44** | 67 | 139 |
| an event attribute | 2,045,122 | 2,428 | 43 | 55 | 13 |
| `select()` across scopes | 2,045,122 | 3,699 | 36 | 62 | 12 |
| `\| count() > 5` | 2,053,314 | 3,543 | 43 | 58 | 13 |
| arithmetic on two attributes | 2,038,978 | 2,239 | 50 | 63 | — |
| a field-against-field comparison | 2,047,170 | 2,490 | 55 | 63 | — |
| an aggregate over a projected value | 2,045,122 | 3,426 | 67 | 72 | — |
| `\| by(span.rpc.method)` | 3,073,217 | 4,926 | 90 | 148 | — |
| trace-level intrinsics | 1,246,002 | 2,962 | 78 | 168 | 26 |
| an unscoped and a resource attribute | 2,050,650 | 2,615 | 113 | 145 | 19 |

### 5.3 Broad searches read the newest slice first

A search over a window longer than 5 minutes (`server-implementation.md` §3.5) runs the §5.2
statement with its top-K bounded to the newest slice of the window. Against §5.2's statement for the same window,
exactly three things differ: the top-K's three window clauses name the slice; a
second scalar `tb` is added, each chosen trace's buckets in the window read from
`traces`; the detail read's key line concatenates `tb`. The first sliced
statement of a 7-day `{}`:

```sql
WITH (SELECT (groupArray(trace_id), groupArray(keys))
      FROM (SELECT trace_id, max(start_ns) AS last,
                   groupUniqArray(intDiv(start_ns, 300000000000)) AS keys
            FROM spans
            WHERE start_ns >= 1791550342000000000 AND start_ns < 1791550642000000000
              AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1791550342000000000, 300000000000) AND intDiv(1791550641999999999, 300000000000)
              AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-10-09') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-10-09')
              AND (true)
            GROUP BY trace_id
            ORDER BY last DESC, trace_id ASC
            LIMIT 20)) AS top,
     (SELECT arrayFlatten(groupArray(arrayMap(k -> (k, trace_id), arrayFilter(k -> k BETWEEN intDiv(1790945842000000000, 300000000000) AND intDiv(1791550641999999999, 300000000000), bk))))
      FROM (SELECT trace_id, groupUniqArrayArray(buckets) AS bk
            FROM traces
            WHERE day >= toDate(fromUnixTimestamp64Nano(1790859442000000000), 'UTC') AND day <= toDate(fromUnixTimestamp64Nano(1791637041999999999), 'UTC') AND trace_id IN (SELECT arrayJoin(top.1))
            GROUP BY trace_id)) AS tb
SELECT m.trace_id AS trace_id, t.root_service AS root_service, t.root_name AS root_name,
       t.start_ns AS start_ns, t.end_ns - t.start_ns AS duration_ns,
       m.last AS last, m.matched AS matched, m.spans AS spans
FROM (SELECT trace_id, max(start_ns) AS last, count() AS matched,
             arraySlice(arraySort(x -> (x.2, x.1),
                        groupArray((span_id, start_ns, duration_ns, service, CAST([], 'Array(Tuple(UInt8, String, String))')))), 1, 3) AS spans
      FROM spans
      WHERE (intDiv(start_ns, 300000000000), trace_id) IN
            (SELECT arrayJoin(arrayConcat(arrayFlatten(arrayMap((t, ks) -> arrayMap(k -> (k, t), ks), top.1, top.2)), tb)))
        AND start_ns >= 1790945842000000000 AND start_ns < 1791550642000000000
        AND intDiv(start_ns, 300000000000) BETWEEN intDiv(1790945842000000000, 300000000000) AND intDiv(1791550641999999999, 300000000000)
        AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') >= toDate('2026-10-02') AND toDate(fromUnixTimestamp64Nano(start_ns), 'UTC') <= toDate('2026-10-09')
        AND (true)
      GROUP BY trace_id) AS m
LEFT JOIN (SELECT trace_id, min(start_ns) AS start_ns, max(end_ns) AS end_ns,
                  min(root) AS r, if(r.1 = 0, if(length(r.4) <= 8192, r.4, substringUTF8(r.4, 1, 2048)), '') AS root_service, if(r.1 = 0, if(length(r.5) <= 8192, r.5, substringUTF8(r.5, 1, 2048)), '') AS root_name
           FROM traces
           WHERE trace_id IN (SELECT arrayJoin(top.1))
           GROUP BY trace_id) AS t USING trace_id
ORDER BY last DESC, trace_id ASC
```

Measured over 7 days — 112,003,751 spans, 3,943,128 traces, one merged part per
day, the three skip indexes of §2 on — with `final = 1` and
`do_not_merge_across_partitions_select_final = 1`; each figure is the median of
three runs after one discarded, from `system.query_log`, as rows read / MB read /
MiB peak / ms. Every pair's answer matched byte for byte.

| filter, 7 days | one statement | newest-slice-first |
|---|---|---|
| `{}` | 112,193,428 / 2,704 / 1,318 / 1,150 | 1 statement: 440,144 / 23.3 / 6.9 / 64 |
| `resource.service.name = "frontend"` | 112,193,428 / 2,928 / 1,314 / 1,358 | 1: 440,144 / 23.5 / 7.1 / 86 |
| `status = error` | 112,190,121 / 2,709 / 197 / 1,199 | 1: 436,837 / 23.2 / 7.2 / 170 |
| `span.http.request.method = "GET"` | 112,193,428 / 4,667 / 1,150 / 2,106 | 1: 440,144 / 25.3 / 7.2 / 232 |
| `resource.k8s.pod.name = "email-7d9f8b-00002"` | 112,184,550 / 4,496 / 139 / 1,214 | 1: 437,136 / 25.0 / 7.7 / 194 |
| `span.app.request.id` (1 span) | 112,013,993 / 6,384 / 7 / 2,100 | 2: 112,100,622 / 6,389 / 44 / 1,922 |
| `span.app.user.id = "u-10013"` (2,016 spans) | 112,210,601 / 4,838 / 22 / 1,738 | 2: 112,297,230 / 4,842 / 44 / 1,862 |
| `resource.service.name = "cron-reaper"` | 1,216,994 / 43 / 44 / 119 | 2: 1,216,997 / 43 / 44 / 151 |

`tb` reads the `traces` days from the day before the window to the day after, as
the statement's other per-trace reads do (issue #602 part 2a).

**A later filter, an aggregate or a spanset tree reads the slice's candidates**
(issue #602 part 2a). Whether such a trace survives depends on spans the slice
may not hold, so the top-K is §5.2's fold over every window span of the
**candidates**, the traces with a selector span in the slice:

```sql
(SELECT (groupArray(trace_id), groupArray(keys))
 FROM (SELECT trace_id, groupUniqArray(intDiv(start_ns, 300000000000)) AS keys
       FROM spans WHERE <the slice's three clauses> AND (<selector>) GROUP BY trace_id)) AS cand,
(SELECT arrayFlatten(groupArray(arrayMap(k -> (k, trace_id), arrayFilter(k -> <within the window>, bk))))
 FROM (SELECT trace_id, groupUniqArrayArray(buckets) AS bk FROM traces
       WHERE <the days tb reads> AND trace_id IN (SELECT arrayJoin(cand.1)) GROUP BY trace_id)) AS cand_keys,
```

The fold reads `(intDiv(start_ns, 300000000000), trace_id) IN` the candidates'
slice buckets and `cand_keys`, and its `HAVING` keeps a survivor only when its
order key, its newest selector span, lies in the slice (`last >= <the slice's
first nanosecond>`). Without that bound a candidate whose only slice span is a
tree leaf under a failed `&&` survives on an older span and ranks ahead of a
newer trace the slice did not reach. The detail read reads the returned traces'
window buckets.

`server-implementation.md` §3.5 states which statements are sliced, the rule the
loop applies after each slice, and the statement bound.

### 5.4 Trace by id

```sql
WITH (SELECT (count(), min(start_ns), max(last_start_ns),
              groupUniqArrayArray(4096)(buckets))
      FROM traces
      WHERE trace_id = toFixedString(unhex('…'), 16)) AS ext,
     ifNull(ext.1, 0)  AS idx_rows,
     ifNull(ext.2, 0)  AS ext_lo,
     ifNull(ext.3, 0)  AS ext_hi,
     ifNull(ext.4, []) AS bk,
     (SELECT (groupArray((span_id, parent_span_id, start_ns, end_ns, service,
                          resource_id, name, kind, status_code, status_message,
                          trace_state, flags, scope_name, scope_version, scope_attrs,
                          attrs, attrs_other, dropped_attrs, events, dropped_events,
                          links, dropped_links,
                          scope_schema_url, scope_dropped_attrs, scope_attrs_other)),
              groupUniqArray((service, resource_id)))
      FROM spans
      WHERE (intDiv(start_ns, 300000000000), trace_id) IN
            (SELECT (k, toFixedString(unhex('…'), 16))
             FROM (SELECT arrayJoin(bk) AS k))
        AND length(bk) < 4096) AS sp
SELECT idx_rows               AS index_rows,
       toUInt32(length(bk))   AS bucket_count,
       sp.1                   AS spans,
       (SELECT groupArray((resource_id, attrs, attrs_other, dropped_attrs,
                           schema_url, entity_refs))
        FROM (SELECT resource_id,
                     any(attrs) AS attrs, any(attrs_other) AS attrs_other,
                     any(dropped_attrs) AS dropped_attrs, any(schema_url) AS schema_url,
                     any(entity_refs) AS entity_refs
              FROM resources
              WHERE day >= toDate(fromUnixTimestamp64Nano(ext_lo), 'UTC') AND day <= toDate(fromUnixTimestamp64Nano(ext_hi), 'UTC')
                AND (service, resource_id) IN (SELECT arrayJoin(sp.2))
              GROUP BY resource_id)) AS resources
```

One statement, one row: the spans and the distinct resources they point at, so a
resource crosses the wire once rather than once per span.

**Seven properties of it, each stated because each replaced something.**

1. **Each table is read ONCE.** R7 forbids a read path reading a column twice
   in one statement, and the span read is a **scalar** carrying the span array
   **and** the distinct `(service, resource_id)` pairs of the very same rows —
   so the resource subquery filters on a materialised array and reads no span.
2. **The key set is READ from `traces.buckets`, never computed.** `arrayJoin(bk)`
   is the buckets the trace actually occupies, measured at 1.0003 per trace
   (§2), where deriving `range(first, last + 1)` from the extent enumerates
   every bucket between them: for a trace with one unset-timestamp span and one
   ordinary one that is 5,666,667 keys and 45,333,344 bytes of intermediate, for
   an answer of two keys and 16 bytes.
3. **The extent comes from `start_ns` extrema, never from an end.** A span's
   bucket is a function of its start alone, and `max(end_ns)` for a trace whose
   sender sent the protocol's maximum end derives thirty million buckets.
4. **`toUInt32(length(bk))`, not the bare `length`**, which returns `UInt64`:
   the value's domain is `0..=4096` and the cast is what keeps the reported type
   and the reader's row type from drifting apart.
5. **`groupUniqArrayArray(4096)` caps the OUTER union**, because a trace
   straddling midnight has several per-trace rows and each is capped per row:
   measured, a truncated row unioned with one further bucket is `4097`.
6. **`AND length(bk) < 4096` empties this statement's span array on the
   complete-predicate route**, so the two bodies carry one copy of the trace
   between them. It avoids a duplicate and returns nothing less: delete the
   conjunct and the response is byte-identical.
7. **The resource day bound carries an explicit `'UTC'`.** `resources.day` is
   written by the writer, in Rust, with no timezone in the computation, so a
   bare conversion selects the wrong partition for a trace near a day boundary
   and returns spans whose resources carry no attributes.

**The complete-predicate statement**, issued only when `bucket_count >= 4096`,
reads its own bounds off `traces` and carries **no bucket condition at all** —
an incomplete key set excludes rows, and a wrong answer is worse than a slow
one. Its partition clause is byte identical to the span table's own
`PARTITION BY` expression, or the prune is lost.

**The figures this section carried are withdrawn, not re-measured** (issue
#587). The statement's shape and its projection both changed — one span read
instead of two, a read key set instead of a derived one, 25 span columns instead
of 22 and 6 resource columns instead of 5 — so the rows-read, returned-bytes and
latency figures measured against the previous shape are properties of a
statement that no longer exists. `measure/run_all.sh` re-measures them against
the regenerated `sql/b01_trace_by_id_20.sql` and `sql/b02_trace_by_id_1000.sql`,
and this section states no figure until it has.

**What transfers and what does not, stated rather than left.** The previous
read-row counts are an **upper bound** on this statement's and nothing more: it
reads the span table once where the previous shape read it twice, so it reads no
more and probably fewer — argued from the shape, not measured. The returned-byte
and latency figures transfer in neither direction. The reference comparison
(`measure/fetch_compare_design.py`, `results/g1-fetch-compare.tsv`) reads the
regenerated statement file, so it re-measures with no code change of its own;
what it recorded about the reference's own variance between sessions — 53 and
102 ms in one run, 61 and 112 in the one before, 66 and 121 before that — is a
property of the reference and is unaffected.

### 5.5 Tags, and the contract they must keep

`docs/api.md` §4.3 is authoritative and unchanged: name discovery is **time-less**
(`start`/`end` accepted and ignored, entries may outlive span retention), an
**unnarrowed** value lookup is a catalog read, a **narrowed** one reads the store,
`name` is the one intrinsic whose values come from the store bounded by the
window, and every other intrinsic answers from a static vocabulary without
reading anything.

```sql
-- names, by scope: the time-less catalog
SELECT scope, key FROM tag_names FINAL
WHERE scope IN ('span','resource','event','link','instrumentation')
ORDER BY scope, key LIMIT 10001

-- values for one key, unnarrowed: the time-less catalog, typed per value
SELECT value, val_type FROM tag_values FINAL
WHERE scope = 'span' AND key = 'http.route' ORDER BY value LIMIT 1001

-- values narrowed by a query: the store, bounded by the window
SELECT toString(v) AS value, dynamicType(v) AS type
FROM (SELECT attrs.`k8s%2Epod%2Ename` AS v FROM resources
      WHERE … resource_id IN (SELECT DISTINCT resource_id FROM spans WHERE <window> AND service = 'cart'))
GROUP BY value, type ORDER BY value

-- the `name` intrinsic: the store, bounded by the window
SELECT DISTINCT name FROM spans WHERE <window> ORDER BY name LIMIT 1001
```

| shape | rows read | returned | warm | cold | reference |
|---|---:|---:|---:|---:|---:|
| names, five scopes | 48 | 1,123 | **1 ms** | 2 | 4 ms |
| values for one key, unnarrowed | 8,192 | 1,445 | **2 ms** | 4 | 3 ms |
| values narrowed by a query | 2,000,132 | 100 | **24 ms** | 36 | 30 ms |
| `name` values, window-bounded | 2,000,064 | 6,547 | **15 ms** | 22 | — |

Scanning the span table for names instead — `distinctJSONPaths(attrs)` over the
window — reads 741,332,805 bytes and takes 336 ms, which is why the catalog
exists. The catalogs cost 1,190 and 1,691,983 bytes for the whole corpus, and
they carry **all five API scopes**: on g1, 28 span names, 15 resource, 4 event,
1 link, and the instrumentation names of whatever scope attributes a sender
sends (the corpus sends none; the fixture sends one, `otel.scope.build`).

**The window applies to the store-backed reads only.** Names and unnarrowed
values are time-less, by `docs/api.md` §4.3. The two reads that do touch the
store — a `q`-narrowed value list and the `name` intrinsic — use §5.1's rule,
`[start, end)`, at nanosecond precision rather than the day widening the API
document describes today; that sentence is one of the edits
`functional-requirements.md` §4.1 lists, and `T-B7` is its boundary case.

The reference answered the unnarrowed values query with an **empty list** while
reporting 3,621,235 bytes inspected, and its span-scope name list omits four
keys the corpus contains (`http.request.method`, `http.route`, `server.address`,
`url.path`); this design returns the complete lists, which is what the contract
says.

### 5.6 Metrics

```sql
SELECT series, groupArray((t, v)) AS points
FROM (SELECT service AS series,
             (intDiv(start_ns - 1, 60000000000) + 1) * 60000 AS t,   -- right-closed step label
             count() AS v
      FROM spans
      WHERE start_ns >= <snapped start> AND start_ns < <snapped end>
        AND intDiv(start_ns, 300000000000) BETWEEN 5966949 AND 5966985
      GROUP BY series, t ORDER BY t)
GROUP BY series ORDER BY series
```

One row per series, not one per point, and with `with(exemplars=…)` one exemplar
per bucket per series in the same pass —
`argMax((trace_id, span_id, duration_ns), (duration_ns, span_id))`, so the
exemplar is the bucket's longest span and the span id breaks a tie, which makes
the answer the same on every run. `with(sample=…)` and every other hint change
no read at all: the shipped planner accepts them and returns the exact superset
(`crates/pulsus-read/src/traces/metrics_plan.rs:656`).

Grouping by a **resource** attribute
aggregates by `resource_id` first and joins the small resource table afterwards,
so the group key is resolved once per resource rather than once per span.
Exemplars come from the same pass (`argMax` over the bucket), `topk`/`bottomk`
order the finished series inside the same statement, and `compare()` produces the
two attribute distributions in one statement.

| metrics shape | rows read | returned | warm | cold | reference | today |
|---|---:|---:|---:|---:|---:|---:|
| `rate() by (resource.service.name)` | 2,000,064 | 46,120 | **38 ms** | 44 | 249 ms | 181 ms |
| `quantile_over_time(…) by (span.http.route)` | 2,000,064 | 28,578 | **40** | 56 | 190 | `400` |
| `count_over_time() by (…)` over errors | 2,000,064 | 37,264 | **17** | 27 | 62 | 52 |
| `histogram_over_time(duration)` | 2,000,064 | 38,843 | **26** | 37 | 163 | 125 |
| instant `avg_over_time by (name)` | 2,000,064 | 2,346 | **27** | 45 | 210 | `400` |
| `rate() by (resource.k8s.pod.name)` | 2,000,132 | 185,352 | **44** | 46 | 445 | `400` |
| with exemplars | 2,000,064 | 235,706 | 90 | 91 | — | — |
| `topk(3)` over the series | 2,000,064 | 8,140 | 42 | 53 | — | — |
| `compare()` | 20,071,121 | 34,950 | **1,191** | 1,428 | 1,229 ms¹ | — |

¹ The median of three calls of the same query against the pinned reference
build, which returned 412 series in 311,470 bytes. Today's engine serves
`compare()` too; this run did not time it, so that cell is empty rather than
guessed.

`compare()` is the one shape that reads every attribute of every span — it is a
distribution over all of them by definition — and it is the slowest statement in
the set at **1,191 ms**. The row count says why: 20,071,121 rows for 2,000,064
spans, because each span contributes one row per attribute it carries in each of
the five scopes plus one per intrinsic. The earlier statement in this file read
2,000,064 and answered in 478 ms; it also answered wrongly, counting a shared
resource once instead of once per span and reporting five keys instead of
fifteen.

Three properties of that statement are worth stating, because a simpler one
fails each (`measure/make_sql.py`, the `compare` function, and the five checks
of `measure/edge_checks.sh`):

- it counts **spans**. A resource is shared by many spans, and each span is in
  the selection or the baseline on its own account; grouping the resource
  attributes by `resource_id` puts a shared resource wholly on one side.
  Measured on a resource under one selection span and two baseline spans: 1 and
  2, where grouping by resource gave 1 and 0.
- its key universe is **every attribute the span exposes** — span, resource,
  instrumentation-scope, event and link — plus the intrinsics the reference
  reports: `name`, `kind`, `status`, `statusMessage`, `instrumentation:name`,
  `instrumentation:version`, `trace:rootName`, `trace:rootService`,
  `event:name`, `link:traceId`, `link:spanId`. `kind` and `status` render as the
  keywords the API returns, not as the stored codes. The reference walks the
  same set (`tempodb/encoding/vparquet4/block_traceql.go:107-125` @ v3.0.2) and
  skips duration-typed values and six intrinsics
  (`pkg/traceql/engine_metrics_compare.go:143-159`). **PulsusDB also omits
  `span:id`**, which the reference includes: it is unique per span, so it can
  only return `topN` arbitrary spans — the reference's own reason for the six it
  skips is that "the cardinality isn't useful". Ledger row and `docs/api.md`
  entry.
- `topN` is applied **in the statement**, per key and per side, before any cap.
  A global `LIMIT` after the counts drops whole keys, and no response layer can
  put back a row the statement never returned.

All three are checked on the catalogue fixture as well as at corpus scale, by a
**pair** of comparisons in `measure/catalogue-extra.tsv`. `compare_both_sides`
selects the spans carrying `.b = 2`: its selection and baseline are both
non-empty, and a resource carried by spans on both sides is counted 9 against 6.
`compare_selection_scopes` selects `.a = 1` instead, which is where the fixture's
events, links and instrumentation attributes are — in the first query those three
scopes appear on the baseline only, and in the second on the selection only, so
between them **every scope appears on both sides** and a rule that put one
scope's rows on the wrong side cannot hide in a scope that only ever has one.
`measure/perturbations.tsv` drops the resource scope, renders the stored codes
instead of the keywords, counts a resource once instead of once per span,
replaces the per-key `topN` with one cap, and forces every event row to the
baseline — each on one side at a time, each of which the comparison now
reports. Until round 5 the catalogue's own
comparison statement was a reduced one on both sides: span attributes and three
intrinsics, with a single global `LIMIT`, so two reduced answers agreed and
established nothing about the statement above.

A value carries its stored type, because a value is counted per type: integer
`1` and double `1.0` render as the same text and are two values.

**What `quantile_over_time` returns, and to what precision.** The aggregate is
`quantilesTDigest`, whose ClickHouse return type is **`Float32`** — measured,
not assumed:

```
SELECT toTypeName(quantilesTDigest(0.9)(v)[1]) FROM (SELECT toInt64(1) AS v)
-> Float32
```

A duration in nanoseconds therefore comes back with about seven significant
digits. The table below is the step between representable values at each
magnitude — the largest error the return type can introduce, before t-digest's
own approximation:

| the duration | Float32 step | as a share |
|---|---:|---:|
| 1 ms (10⁶ ns) | 0.0625 ns | 6·10⁻⁸ |
| 1 s (10⁹ ns) | 64 ns | 6·10⁻⁸ |
| 1 h (3.6·10¹² ns) | 262,144 ns | 7·10⁻⁸ |

That is far inside what a latency panel reads, and it is what the shipped code
already returns (`crates/pulsus-read/src/traces/metrics_sql.rs:994`), so it
stays. It is written down because it is the one place in the read path where a
stored `Int64` comes back through a narrower type: the statements wrap the
result in `toFloat64` so the value's own digits are printed rather than
`Float32`'s shortest spelling of them, which recovers no precision and hides
none.

### 5.7 The service graph

An edge is `(client, server, connectionType)`, the window is `[start, end)` like
the metrics routes, and the statement asks for one row more than the documented
1,000-edge cap so the response can set `truncated`:

```sql
SELECT c.service AS client, s.service AS server,
       if(c.kind = 3, 'rpc', 'messaging') AS connection_type,
       count() AS calls,
       countIf(s.status_code = 2 OR c.status_code = 2) AS failed,
       CAST(quantilesTDigest(0.5, 0.95, 0.99)(s.duration_ns) AS Array(Float64)) AS quantiles_ns
FROM (SELECT trace_id, span_id, service, status_code, kind
      FROM spans WHERE <window> AND kind IN (3, 4)) AS c
INNER JOIN (SELECT trace_id, parent_span_id, service, status_code, duration_ns, kind
            FROM spans WHERE <window> AND kind IN (2, 5)) AS s
      ON s.trace_id = c.trace_id AND s.parent_span_id = c.span_id
WHERE (c.kind = 3 AND s.kind = 2) OR (c.kind = 4 AND s.kind = 5)
GROUP BY client, server, connection_type
ORDER BY calls DESC, client ASC, server ASC, connection_type ASC
LIMIT 1001
```

195 ms warm, 1,233 bytes returned, against today's 323 ms over a 22.49 B/span
ledger this design deletes.

**A Zipkin shared span carries both halves under one span id**, so the statement
has a second join branch: the ordinary branch pairs a server span to its parent,
the shared branch pairs it to the client span with the **same** id, selected by
``coalesce(attrs.`zipkin%2Eshared`.:Bool, false)``. Measured on one ordinary
pair and one shared pair (`measure/shared_span_edges.sh`): two rpc edges,
`svc-a → svc-b` and `svc-a → svc-c`, one call each — the single-branch form
returns only the first. `T-C6` is that case; `T-C7` is the rpc/messaging pair
that must not merge.

### 5.8 Structural operators: all fifteen forms

Five operators — child `>`, parent `<`, sibling `~`, descendant `>>`, ancestor
`<<` — each in three modifiers: plain, negated `!`, and union `&` (which returns
both sides of every holding pair). Each has a statement in `measure/sql/`, run
on the corpus with `A = { resource.service.name = "frontend" }` and
`B = { resource.service.name = "payment" && status = error }`:

| form | statement | rows read | warm |
|---|---|---:|---:|
| `>` / `!>` / `&>` | `st01` / `st02` / `st03` | 2,000,064 each | 74 / 77 / 73 ms |
| `<` / `!<` / `&<` | `st04` / `st05` / `st06` | 2,000,064 each | 80 / 68 / 68 ms |
| `~` / `!~` / `&~` | `st07` / `st08` / `st09` | 2,000,064 each | 106 / 108 / 97 ms |
| `>>` / `!>>` / `&>>` | `st10` / `st11` / `st12` | 9.9M / 10.3M / 14.0M | 994 / 965 / 1,325 ms |
| `<<` / `!<<` / `&<<` | `st13` / `st14` / `st15` | 6.6M / 6.9M / 8.8M | 594 / 612 / 874 ms |

The three non-transitive operators need only the spans matching either side,
grouped by trace: the relation is a set test inside the group. The two
transitive ones walk the chains of parents. **The rows and times of `st10`–`st15`
are the earlier, recursive design's**, which read the candidate traces' spans
again at every parent link, and so are those of `measure/sql/s09_descendant.sql`,
the same relation as `st10` with the spanset projection and the per-trace header
(396 ms). The statement sent today is below.

**Sliced, a structural search reads only its candidates' keys** (issue #602
part 2b). The OR of its filters picks the newest slice's candidates, and every
relation, `&&` and climb inside the membership reads only the
`(intDiv(start_ns, 300000000000), trace_id)` keys those candidates hold in the
window (§5.3), so a trace's membership is decided over all its spans in the
window. Unsliced, the whole-window statement reads the window. The detail read,
sliced or not, decides the same membership over the returned traces alone:
its relations also carry `trace_id IN (SELECT arrayJoin(top.1))` (issue #1094).

**The literal answers of all fifteen forms on the worked fixture** are produced
by `measure/fixture/structural_answers.py` and committed at
`results/fixture-structural.tsv`; they are the expected values of test case
`T-A9`.

**A search holding `>>` or `<<` is one walk per trace, without recursion**
(issue #1094, `crates/pulsus-read/src/traces/spans/climb.rs`):

1. find the traces that can answer;
2. read those traces' spans, one row per span id;
3. build one array per trace, sorted by span id, each span's parent as an index
   into it, and beside it one array of flags for each filter;
4. for each operator, read its two sides' arrays of flags and add a third.

So a filter is written a fixed number of times, whatever the length of the
chain, and each operator adds one step:

```sql
-- { kind = server } >> { kind = client } ~ { status = error }
(status_code = 2) AND (trace_id, span_id) IN (
  SELECT trace_id, arrayJoin(arrayFilter((id, m) -> m != 0, ids, r2))
  FROM (SELECT *, <f3 where beside r1, else 0> AS r2        -- ~
        FROM (SELECT *, <f2 where below f1, else 0> AS r1   -- >>
              FROM (SELECT trace_id, nodes, ids, hops, <f1>, <f2>, <f3>
                    FROM (… groupArray((span_id, parent, f1, f2, f3)) AS nodes
                          FROM (SELECT trace_id, span_id, max(parent_span_id) AS parent,
                                       if(countIf(kind = 2) > 0, 1, 0)        AS f1,
                                       if(countIf(kind = 3) > 0, 2, 0)        AS f2,
                                       if(countIf(status_code = 2) > 0, 4, 0) AS f3
                                FROM spans WHERE <tenant, scope and window>
                                  AND trace_id IN (SELECT trace_id FROM spans
                                                   WHERE <tenant, scope and window>
                                                   GROUP BY trace_id HAVING <need>)
                                GROUP BY trace_id, span_id)
                          GROUP BY trace_id SETTINGS max_block_size = 256)))))
```

| operator | for each span of the trace | rounds |
|---|---|---|
| `>>`, `<<` | is a left span above it, or below it? Every span takes over what the span it points at knows, so the reach doubles each round | `ceil(log2(spans + 1))`, or none when the trace lacks a side |
| `>`, `<` | the same, one link, no depth limit | 1 |
| `~` | one sort by parent: a left span other than itself under the same parent | none |
| `&&` | in either side, if the trace holds a span of both | none |
| `\|\|` | in either side | none |

A plain operator keeps the right spans that are related, `!` those that are
not, and `&` adds the related left spans.

**`need`, the traces that can answer.** A filter needs a span that matches it; a
plain or `&` operator and `&&` need both their sides; `||` needs either; `!`
needs its right side only, and still evaluates the left one, so that a filter
there that cannot be evaluated is refused.

**The bit of each filter.** Two halves of one call can be stored under one span
id. The walk sees the id once, so each filter's flag is a bit of its own, 1, 2,
4 and on, and a step passes the bits on. The outer condition then keeps a row
only when the row meets a filter whose bit is set. With one such filter the
condition is the plain set test above; with several (`&`, `&&`, `||`) it is

```sql
arrayExists(b -> (trace_id, span_id, b) IN (<walk, one row per id and bit>),
            [if(<filter 1>, 1, 0), if(<filter 2>, 2, 0)])
```

A parent that is the all-zero id or the span itself is no link; a parent not
stored in the window is a link the chain ends at. A span id stored more than
once is one node with the larger parent id, which matters only when the copies
disagree. A `||` at the top is split first, and each side is a condition of its
own.

**A search without `>>` or `<<` keeps its set tests while these write at most 12
filters in all**, each counted as often as it is written; a `||` of filters is
one filter. Beyond that it is a walk too: two `~` in a row, three `&>`, twelve
`>`. A set test holds the set tests of its sides, and ClickHouse reads such a
nesting in a time that doubles with each level, which neither a time limit nor a
kill ends.

**A search with a structural operator joins its spansets with at most 16
operators.** More is a `400` before anything is sent.

Each walk names `spans` 6 times, whatever its operators and the depth of its
traces, and each naming reads the window's rows at most once; the newest slice's
candidates are one read more, and a filter that reads spans itself adds its own.
The walk's memory grows with the spans of the traces it reads, about 0.2 to
0.4 KB a span and a flag of at most four bytes for each filter and operator, and
not with their depth.

**The bound is a number of parent links.** Each node carries the links to where
its chain ends and, for `>>`, the links to its nearest seed. `throwIf` refuses
inside the statement, and the reader answers `422 query_too_broad`:

- `{A} >> {B}` refuses when a B span's chain is deeper than
  `PULSUS_TRACEQL_MAX_DEPTH` links and has no A span within them;
- `{A} << {B}` refuses when an A span's chain is deeper than that, since every
  span of the chain is wanted.

A trace that lacks a span of a side the search needs is not walked, so it is
not refused: `({a} >> {b}) >> {c}` refuses a deep chain only in a trace with a
`{c}`.

The check and the match are added in one expression. As two conditions the
database evaluated the match first and skipped the check.

After the last round a chain that ended points at nothing, and one that runs
into a loop still points at a span. That is how a loop, of any length, is
answered and not refused.

| trace | `{A} >> {B}` answers |
|---|---|
| 65 spans, the leaf exactly 64 links below the A root | the leaf |
| 66 spans, the leaf 65 links below | `422` |
| the same 66-span chain with an A span 1 link above the leaf | the leaf |
| two spans that are each other's parent, one A and one B | the B span |

`measure/edge_checks.sh` records the earlier, recursive statement on
`measure/fixture/make_edge_fixture.py`; it counted unresolved chains in a row of
their own, which the statement above does not have.

**The union modifier's partner set is relation-specific**, and one expression
for all three relations is wrong. Union returns both sides of every pair the
relation holds for, so:

    A > B  (child)    the partner of a hit is its PARENT among the A spans
    A < B  (parent)   the partners are the A spans whose parent is the hit
    A ~ B  (sibling)  the partners are the other A children of the hit's parent

Measured on `ee06` of the edge fixture — `P → A2 → B1 → A1` beside
`P → P2 → {A3, B2}`:

| form | the answer | one partner expression for all three gave |
|---|---|---|
| `A &> B` | `A2, B1` | `A1, A2, B1` — A1 is a child of the hit, not its parent |
| `A &< B` | `A1, B1` | `A1, A2, B1` |
| `A &~ B` | `A3, B2` | `B2` — the sibling partner was never added |

**A trace with no A span at all still answers the negated forms.** The
reference evaluates `!>>` with an empty left operand and `falseForAll`, so
every B span qualifies (`pkg/traceql/ast_execute.go:114-119` and
`tempodb/encoding/vparquet4/block_traceql.go:296-325` @ v3.0.2). The candidate
restriction is therefore relation-dependent: the plain and union forms need a
span of each side in the trace, the negated forms only a B span. Trace `ee07`
of the edge fixture holds B spans and no A span, and `edge_checks.sh` asserts it
is returned by `!>`, `!<`, `!~`, `!>>` and `!<<` and by none of the others.

**Each round is a sort, never a lookup through a captured array.** The lookup
form was measured on the earlier design and rejected: 2,721 ms and 840 MB
against 162 ms and 7.3 MB, because ClickHouse replicates a captured array once
per element inside a lambda, making `indexOf(ids, parent)` quadratic in the
spans of a trace. The numbering of §5.9 sorts for the same reason.

### 5.9 Nested-set numbering

`nestedSetLeft`, `nestedSetRight` and `nestedSetParent` are computed by a walk
of the trace, in the retained entry/exit convention — one counter incremented on
entry and on exit, so n spans occupy 1..2n:

```
   dfs position r, depth d, subtree size s
   left   = 2 * r - 1 - d
   right  = left + 2 * s - 1
   parent = the parent's left, and -1 at a root
```

`r` is the order of each span's root path, and `s` is the number of spans whose
path has this span's path as a prefix.

**The rule is the reference's** (issue #594 part 2), read in its source:

| shape | the reference | the statement |
|---|---|---|
| roots | spans with an empty parent id, toured in order | the same |
| the tour | `left` on the way down, `right` on the way up, one counter from 1; `parent` = the parent's `left`, `-1` at a root | the same |
| an orphan (parent id not stored) and its subtree | not numbered: `left = right = parent = 0` | the same |
| a cycle, and spans hanging off it | not numbered | the same |
| no parentless span in the trace | nothing numbered | the same |
| sibling and root order | the order of the stored block | `(start_ns, span_id)` — `docs/api.md` §4.2, ledger row `traceql-nestedset-sibling-order` |
| the spans numbered | the whole trace | the trace's spans in its `traces` buckets dated from the day before the window to the day after — whole, whichever slice the read reads |

Verified against a tree whose answer is written out by hand
(`measure/nested_set_check.sh`):

| span | left | right | parent |
|---|---:|---:|---:|
| root | 1 | 8 | −1 |
| A | 2 | 5 | 1 |
| C (under A) | 3 | 4 | 2 |
| B | 6 | 7 | 1 |

and on the corpus: the 1,000-span trace numbers 1..**2,000** with 1,000 distinct
left values and one root (`c14`); the 20-span trace 1..**40** (`c15`).

#### What the query path does, and what it does not

The search statement numbers per trace without recursion
(`crates/pulsus-read/src/traces/spans/numbering.rs`), every lookup a sort and a
fill over the trace's arrays:

| level | computes |
|---|---|
| innermost | `s` per trace, its spans as `(span_id, parent_span_id, start_ns)` in `(start_ns, span_id)` order, over the rows of the read's `nested_keys`, grouped in blocks of 256 traces |
| `pidx` | each span's parent's index in `s`, 0 when the parent id is not stored, by one sort of `(key, type, index)` and a reverse fill; then 0 for every span whose parent id is empty, so no root binds to a span whose own id is all zero bytes |
| `grp` | the sibling group: the parent's index; `0` for a span with an empty parent id; `-i` for any other span with no stored parent, so it has no siblings |
| `qg`, `q`, `nsib`, `fc` | the spans sorted by `(grp, index)`, each span's next sibling and first child |
| `tour` | events `1..n` enter, `n+1..2n` exit, `2n+1` the end, `2n+2` a dead end. Enter goes to the first child, else its own exit; exit to the next sibling, else the parent's exit, else the end (a span with an empty parent id) or the dead end. `arrayFold` doubles `(next, distance)` `ceil(log2(2n + 2))` times; each doubling is one sort and a fill |
| `lft`, `rgt`, `par` | a span is numbered when its enter event reaches the end; `left = m2 − distance(enter) + 1`, `right = m2 − distance(exit) + 1`, `m2` = 2 × the numbered spans; `parent` the parent's `left`, `-1` with no parent; all three 0 when not numbered |

Run on all of g1 (2,000,064 spans, 70,413 traces; `final = 1`,
`do_not_merge_across_partitions_select_final = 1`, `max_block_size = 4096`), it
reads 2,070,478 rows, 82.3 MB, in 253–254 MiB, numbers every span, and an
independent Python numbering of the same rows gives the same totals; on 300
random traces per seed with orphans, cycles, self-parents and equal starts,
seeds 1–5, 65,530 spans, the two agree on every `(left, right, parent)`. A
recursive CTE numbering the same window was killed by the server's memory
ceiling at 5.04 GiB after 2 m 12 s.

The top read binds `nested_keys` to `trace_keys`: the traces whose span starts
reach the slice it reads (§5.3), each with all its `traces` rows in those days.
The detail read binds it to `detail_keys`, the returned traces' pairs. Every
statement binds both; an unsliced one numbers the window's traces. The slice loop keeps doubling for it past the
density stop, until a slice fills or reaches the window. The innermost
`GROUP BY` carries `max_block_size = 256`: the 2,105 traces of g1's newest
5-minute slice number in 9.3 MiB, against 17.2 in one block. A
`nestedSetParent` comparison true for `-1` alone is `parent_span_id` empty and
reads no numbering.

**The catalogue does not number.** Its three nested-set query pairs in
`measure/catalogue-sql/` predate the reference's rule: `nestedSetParent < 0` is
the root test the statement also uses, and `nestedSetLeft > 0` and
`nestedSetRight >= 1` read `true`, which the rule gives only to numbered spans.
Corpus g1 holds no orphan and no cycle — every one of its 2,000,064 spans is
numbered — so the catalogue's answers are the statement's there. Six other files
there carry a recursive CTE — `structural_shl`, `structural_shr` and
`structural_precedence`, each with its membership twin — where the recursion is
the earlier form of the climb of §5.8 and not a numbering.


## 6. Retention

One `ALTER TABLE … DROP PARTITION` per table per day. No `ALTER … DELETE`, no row
rewrite, nothing to merge. Measured on a day holding 2,000,064 spans
(`measure/retention.sh`):

```
before: 1 part, 2,000,064 rows, 69,152,282 bytes
drop:   0.068 s
after:  0 parts, 0 rows; 0 mutations scheduled; 0 merges running
```

`spans`, `resources` and `traces` are partitioned by day. Each drops a part
once its last row has expired: a span at its start + retention, a resource row
at the end of its day + retention, and a per-trace row at the end of its latest
span's UTC day + retention (issue #496). A span inside retention therefore always
finds both rows; `tag_names` and `tag_values` lose a row at the end of the UTC
day of the latest span carrying it + retention, and a catalog read lists it only
while that span is inside retention.

## 7. Clustered

| table | sharding key | why |
|---|---|---|
| `spans`, `traces` | `cityHash64(trace_id)` | a trace is whole on one shard, so per-trace grouping and the structural climb complete shard-locally and the fetch needs no cross-shard assembly. **Not a claim that only that shard is contacted**: whether a prune confines the fetch's statements is unmeasured by owner decision of 2026-10-02 (`docs/schemas.md` §7) |
| `resources`, `tag_names`, `tag_values` | replicated to every shard | tiny, and read by every shard's join or dropdown |

A search's first pass aggregates per shard and the coordinator merges twenty
rows per shard; the detail read and the per-trace lookup are shard-local because
they are keyed by `trace_id`. `distributed_product_mode = 'local'` is injected
for the `IN` subqueries exactly as the current reader does. Replication moves
one compressed copy of each part to each further replica: measured **34.965
bytes per span** fetched by the second replica (`measure/replication_bytes.sh`)
against **34.923** stored — 1.0012×, the excess being part metadata rather than
a second copy of any column. **Both figures are at the pre-#587 row shape**:
the stored side is now **39.675** B/span compressed, re-measured over the
amended `spans`, and the fetched side needs two replicas and so has not been
re-measured — `T-W4` is what takes it.

## 8. The layouts that were measured, and why this one

All six alternatives are built by `measure/layouts.sql` from the same staging
table, so only the layout differs, and `measure/run_all.sh` benchmarks each of
them — and the shipped one — on the five shapes that discriminate
(`results/layout-comparison.tsv`). Warm medians of five repetitions, one
unmeasured first.

**Every B/span figure in this table is at the pre-#587 row shape**, the shipped
one included: the comparison was run before the amended `spans` existed, and
the shipped column's own figure is now 39.847 (§2). The **ordering** is what
this section decides and the amendment moves every row by the same columns, so
the decision stands; the figures are left as they were measured rather than
mixed with a later run.


| layout | B/span | fetch, 20 spans | fetch, 1,000 spans | service-scoped quantiles | instant by name | narrowed tag values |
|---|---:|---:|---:|---:|---:|---:|
| **this design**: trace first, granule 2048 | **34.965** | **32 ms** | **44** | 38 | 29 | 26 |
| trace first, granule 8192 | 34.578 | 35 | 40 | 41 | 22 | 25 |
| trace first, granule 1024 | 35.096 | 32 | 36 | 42 | 22 | 30 |
| trace first, granule 512 | 35.404 | 29 | 35 | 44 | 30 | 28 |
| service first, granule 8192 | 33.244 | 60 | 94 | **30** | **19** | **15** |
| resources inline (no resource id) | 46.488 | n/a | n/a | 40 | 27 | n/a |
| the same rows under LZ4 | 57.552 | 25 | 33 | 34 | 21 | 21 |

The four `n/a` cells are recorded with the server's own message in
`results/layout-comparison.tsv`: the resources-inline table carries only the
columns the resource question needs, so the two fetch shapes, which project the
whole span row, and the narrowed tag read, which joins the resource table, have
nothing to run against.

- **Trace first beats service first on every trace-centric read** — the 20-span
  fetch is 32 ms against 60, and the 1,000-span fetch 44 against 94 — and
  service first beats it on service-scoped reads by about 1.3 to 1.5×. The service prune's advantage grows with
  the number of services (24 in g1); the fetch penalty does not shrink, and the
  fetch is the shape R10 is measured on against the reference. This design takes
  the fetch.
- **Granule 2048** is the knee: 512 buys 3 ms on the small fetch for 1.3% more
  storage and four times the primary-key memory (93,872 bytes against 23,528 on
  this corpus), and costs 6 ms on the service-scoped quantiles.
- **LZ4 instead of ZSTD** on the same rows is 57.552 B/span against 34.965 — 65%
  more storage for 3 to 7 ms on a read. That is not a storage option; it prices
  the insert hop, where the client compresses a RowBinary block with LZ4 by
  default.
- **Resources inline** costs 46.488 B/span against 34.965: the `resource` column
  alone is 13.991 B/span where the 128-bit `resource_id` is 1.495, and it answers
  the resource-scoped shapes no faster (40 ms against 38).

## 9. Where one requirement is traded against another

| trade | measured cost | why this side |
|---|---|---|
| trace_id before service in the sort key | service-scoped metrics 42 ms instead of 27 | the fetch, the hydration and the structural climb are key reads instead of scans; R10 is measured on the fetch |
| `final = 1` on every read | 68 ms against 41 while a retried part is unmerged; nothing once merged | a retried push must not be counted twice |
| three bloom skip indexes and no attribute-value index | 0.134 B/span and 0.09–0.13 µs/span per part build; an attribute equality still reads the window, 112.0M rows at 7 days | an absent or rare service, name or resource attribute reads 2–2,512,098 rows instead of 112.0M; an attribute-value index needs its key named in advance (1.256 B/span for one key) or costs 8.8–12.8 µs/span per build and reads 50 GB for a common value |
| a time-less value catalog | 0.846 B/span, and it grows with distinct values | `docs/api.md` §4.3 requires an unnarrowed value lookup to be a catalog read |
| 5-minute buckets in the key | an hour window may over-read 5 minutes at each end | a trace stays inside one bucket, so per-trace work stays local |
