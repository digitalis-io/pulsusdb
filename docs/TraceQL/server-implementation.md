# TraceQL in the PulsusDB server: write path, compiler, and what changes

**Parts of this document describe the previous trace search engine, which issue #602 part 2c-2b deleted — its test binaries, goldens and benches in part 2c-2b-1, its code and the unit tests inside it in part 2c-2b-2 — and the previous trace metrics and service-graph SQL, which #602 part 3a deleted; the search route's design is `docs/TraceQL/sql-schema.md` §5.2–§5.3.** **Parts of this document describe the schema controller, the migration catalogue and the TTL rotation, which no longer exist. The schema is now `schema/schema.sql`, built by `schema/schema.sh`; the binary creates no schema, and retention is the TTL each table is created with.** **Since #597 `compare()` is answered by the metrics statement (`crates/pulsus-read/src/traces/spans/metrics.rs`).** **Since #600 part 3 a `sum`/`min`/`max`/`avg_over_time` exemplar carries its span's own target value — `argMax((trace_id, start_ns, <the target's value>), (duration_ns, span_id))` — and that is its `value`, not the series' sample (`docs/api.md` §4.4); the exemplar tuples written below predate it.** **Since #601 part 4a a search that is one filter with no pipeline stage, whose conditions compare only `traceDuration`, `rootName` or `rootServiceName` to literals under `&&`, `||` and `!`, and which is false for a trace with no `traces` row (so not `!(rootName = "x")`), is one statement that picks its traces from `traces`, and the fetch groups spans by resource and scope.** Third of three, with `docs/TraceQL/functional-requirements.md` (requirements, **Since #601 part 4b the trace store holds seven tables, not five, and the counts, targets, storage figures and statement contracts below predate it, except the clustering and sharding-key passages, which name the new tables.** `tag_bucket_values` holds each 5-minute bucket's span-attribute values per service and key, storing at most 101 distinct `(value, type)` pairs: up to 100 answer exactly, and a 101st marks the bucket overflowed. It answers a values read for a `span.<key>` whose `q` is a single filter of exactly one `resource.service.name` equality; when a whole bucket of the window is overflowed, the request is answered by the span read in a second statement — the one exception this part adds to one statement per request. `error_spans` holds the error spans' non-attribute columns; it answers a single-filter, non-structural search or non-`compare()` metrics query with a top-level `status = error` that reads only `status`, `statusMessage`, `kind`, `name`, `duration`, `span:id`, `trace:id`, `resource.service.name`, `traceDuration`, `rootName` or `rootServiceName`. Measured on g1: the store is 43.89 B/span over the seven tables (`tag_bucket_values` 0.734, `error_spans` 0.245), and between replicas an error span's columns cross once more in `error_spans`, 0.253 B/span (0.63% of the span stream), while `tag_bucket_values` replicates to every node. The current statements are `docs/api.md` §4.2 and §4.3 and `schema/schema.sql`. **Since #601 part 4c the trace store holds eight tables: `service_bucket_resources` records which resources each service's spans used in each 5-minute bucket, and answers a values read for a `resource.<key>` whose `q` is exactly one `resource.service.name` equality over the whole window (0.0019 B/span on g1, replicated to every node). A statement that keeps one row per span identity computes every value it reads from those rows inside that step, and a metrics `by()` on a resource attribute reads a label computed once per resource.** **Since #601 part 4a only a statement that reads the nested-set numbering runs with `final = 1`; where this document says every read carries it, that predates it, and how a span stored more than once is read is `docs/api.md` §1.0.** **The tag catalogs `tag_names` and `tag_values` are no longer time-less: each row carries `last_start_ns`, expires with the spans, and is listed only while a span carrying it is within retention (docs/configuration.md §7, docs/api.md §4.3).**
data, benchmark, test cases) and `docs/TraceQL/sql-schema.md` (tables, SQL,
measurements). This one says what PulsusDB does, what ClickHouse does, which
accepted query construct compiles to what, and which files change. **Stale in §3.5** (issue #602 part 3c, measured by `T-Q1`): a tag-value request whose `q` does not narrow to one scope is one statement, not two; and an aggregate, `by()` or `nestedSetParent` search is sliced like any other. `measure/api_requests.tsv` holds the counts. **Stale in §2.5:** `replay_trace_window` and `pulsusdb rebuild-traces` are removed. The landing worker still resends an uncertain insert under the same token; once those resends end, no manual repair remains for a target a failed view left short.

---

## 1. What runs where

```
   OTLP / Zipkin                 PulsusDB                         ClickHouse
   -------------                 --------                         ----------
   POST /v1/traces  -->  decode, validate, bound            +--> spans      one row per span
                         resource -> 128-bit id, cached     |    resources  one row per resource per day
                         attributes -> typed JSON paths     |    traces     a view fills it
                         catalog rows behind a cache -------+    tag_names, tag_values

   GET /api/traces/v1/...
                    -->  parse (unchanged)
                         compile to ONE statement --------->     filter, group, top-K, aggregate,
                         shape the JSON  <-----------------      quantiles, structural evaluation,
                                                                 exemplars, per-trace evaluation
```

PulsusDB evaluates nothing per span on the read path. Storage is single-tier on
local disks: the object-storage requirements were withdrawn by the owner on
2026-09-22, so there is no tiering component, no cold owner and no cutover.

## 2. The write path

### 2.1 One span, one row

| OTLP | stored |
|---|---|
| `trace_id`, `span_id`, `parent_span_id` | `FixedString(16)`/`FixedString(8)`, raw bytes |
| start and end | `start_ns` **verbatim, zero included**; `end_ns` verbatim; `duration_ns = end − start`, clamped to `0` for an unset or inverted end and saturated at `i64::MAX` |
| `name`, `kind`, `status.code`, `status.message` | columns. `kind` and `status.code` are stored as the protocol's own **signed 32-bit** values, not narrowed |
| `trace_state`, `flags`, the four dropped counts | columns |
| span attributes | `attrs`, one typed JSON path per key |
| events, links | arrays of tuples, each with its own `attrs` **and its own `attrs_other`**; an event's time is stored **unsigned**, and a link's two ids are the bytes the sender sent, whatever their length |
| scope name, version, attributes, schema url, dropped count | six columns: `scope_name`, `scope_version`, `scope_attrs`, `scope_attrs_other`, `scope_schema_url`, `scope_dropped_attrs` |
| resource attributes and entity references | a 128-bit `resource_id` over **all three** `Resource` fields and the schema url, plus one row in `resources` carrying `entity_refs` |
| the service name | the `spans.service` column, and removed from the resource's attributes **only when its value is a non-empty string** — the one arm that column carries losslessly. Every other arm stays in `resources.attrs` as the typed value it was. A string value, empty or not, is a catalog entry like any other resource key (#598 part 1); the catalog rows of other arms are not specified. `spans.service_type` names the arm the value arrived as, so the span row alone tells an empty string from an absent key (issue #589) |

There is no payload blob: a fetch rebuilds the OTLP message from the columns.
That is where today's 58.12 B/span of payload goes.

**Fidelity.** Everything OTLP carries is stored. Two things are not preserved
byte for byte, and neither is part of the OTLP data model: **attribute order**
(attributes are a map; the JSON column returns keys sorted, as the reference's
own dedicated columns do) and a **duplicate key inside one span** (the first
value is kept, which is the rule `docs/api.md` §4.2 already states, and which
ClickHouse requires — two identical paths in one JSON value are refused).
`T-W7` compares a round trip as an OTLP value.

### 2.2 Resources and catalogs

`resource_id` is `pulsus_model::compose128` over **four** inputs — the
resource's encoded attributes, its schema url, its `dropped_attributes_count`
and its `entity_refs` — `cityHash64` in the high half, `xxHash64` with seed
0 in the low half, the composition issue #498 settled on for stream and series
identity, for the same reason. Not a third hash primitive: with one
composition, a change to either primitive moves every identity and one set of
golden vectors catches it. **`Resource` has exactly three fields and the
schema url is the fourth input, so the four are all of them** — the two
issue #587 added are appended **conditionally**, the entity references iff
non-empty and the dropped count iff non-zero, so a resource carrying
neither keeps the identity it had and the golden vectors do not churn. The writer keeps no map of what it has
already written: a push lands the distinct `(resource_id, day)` and
`(scope, key[, value, type])` tuples of its own spans, and each target
collapses the repeats on its own key. On g1: 68 resource rows, 48 name rows, 304,070
value rows, against 2,000,064 spans — unchanged by issue #587, whose two new
identity inputs are both at their proto3 default across that corpus.

### 2.3 Attributes: paths, types, and the binary encoding

- **Path**: `%` → `%25`, then `.` → `%2E`, applied by the writer and by the
  compiler, so `a.b` and a literal `a%2Eb` stay distinct (`sql-schema.md` §3.1).
- **Type**: the OTLP `AnyValue` kind picks the stored variant, so TraceQL's type
  rules fall out of the storage instead of being re-implemented above it.
- **Encoding**: RowBinary's **binary** JSON form — a count, then
  `(path, type tag, value)` — not text. Text cannot carry `NaN` or `±Inf`, the
  binary form skips server-side parsing, and a stored `+Inf` answers `> 500`
  with 1.
- **What JSON cannot hold** — a bytes value, an empty object, an array with no
  JSON rendering — goes to `attrs_other`, a string holding the OTLP `AnyValue`
  for those keys only. Each value is still stored exactly once.

### 2.4 A retried push is stored once

Three layers: the writer's suppression window (`PULSUS_INGEST_DEDUP`, issue
#494, extended to traces — a change of scope, not of mechanism); the
`ReplacingMergeTree` key ending in `span_id, kind`, which collapses a repeat in
the same block immediately and a later one at the next merge; and `final = 1` on
every read, which makes the answer exact in between. Today's trace path has none
of the three: the same 40 retried bodies stored 19,669 extra span rows.

### 2.5 The view

`traces_mv` aggregates each insert block into one row per `(day, trace)`. It
performs no join and no lookup, so it adds no read to the write path. A failing
view fails the insert, as today's derived tables do (`T-W6`).

**What that gives, and no more.** The insert fails, and the throwing view's own
target holds nothing — measured over 300 trials of one throwing view on one
source table. **It does not make the five targets whole together**: the
fan-out from the committed block to the targets is not a transaction, and in
the same 300 trials three healthy sibling views committed in 28, 25 and 32 of
them. So "a span is never stored without its index row" is not claimed here
and `T-W6` does not assert it: the sibling counts are recorded, and asserting
`spans` is empty would fail about a tenth of the time.

**And the sender is told `200`.** The route's answer is the old path's: a
failed landing view is counted and spooled and changes no status code
(`crates/pulsus-write/src/writer/trace_landing.rs`'s own note on the block
carrying no waiter), and a byte-identical retry inside the deduplication
window is suppressed from any committed target
(`crates/pulsus-write/src/writer/push_dedup.rs`'s claim-from-any-committed
rule), so the gap persists. **What repairs it is a manual replay**:
`replay_trace_window` re-drives the landing window through all five targets
and converges, bounded by `PULSUS_TRACE_LANDING_RETENTION_HOURS`
(`crates/pulsus-schema/src/replay.rs`). **Nothing invokes it.** No component
detects an incomplete target, so an operator who does not already know a
push was partial has nothing that tells them. **This paragraph is true
until #602**, which deletes the old path and so moves the acknowledgement
to this one; whoever writes #602 has to revisit it.

### 2.6 What the write path costs

| | today | this design |
|---|---:|---:|
| rows written per span | 22.64 | 1.187 |
| bytes on disk per span | 754.44 | 42.465 |
| bytes per span on the insert hop (LZ4, measured at the pre-#587 row shape) | — | 57.58 |
| bytes per span fetched by each further replica (measured at the pre-#587 row shape) | 754 | **34.965** |

The first two rows are re-measured over the amended `spans` (issue #587). The
last two are not: both need a second server — the LZ4 figure an alternative
layout built by `measure/layouts.sql`, the replication figure two replicas —
and they are left at the shape they were measured over rather than mixed with
a later run. `T-W4` is what re-measures the replication figure.

## 3. The compiler

### 3.1 The window

One rule, `start <= ts < end`, on every **request** window (owner decision,
2026-09-22). `functional-requirements.md` §4.1 is the inventory and names the
exemptions: an instant set the query text itself names — `compare()`'s
`start`/`end` arguments, a range selector's `[5m]` — is defined by the query
language and keeps the reference's definition.
The row bound, the bucket bound and the day-partition bound are rendered from
one value — the last nanosecond the window includes — in one place, the existing
`window_sql` module, which exists because rendering them separately loses rows
silently. The bucket bound is required: ClickHouse does not derive it, and
without it a windowed read touches every granule (980/980 against 26/980).

### 3.2 Every accepted construct, and the SQL it compiles to

The vocabulary is `crates/pulsus-traceql/src/ast.rs` — 21 intrinsics, 5
structural operators × 3 modifiers, 8 pipeline stages, 8 metric functions, 2
second-stage operators, 5 aggregate operators — and `docs/api.md` §4.2–§4.4.
"Statement" names a file in `measure/sql/` that runs and is timed. Every rule in
this table is also applied to the whole corpus in
`docs/TraceQL/query-catalogue.md`: of the 141 queries the parser and the
validator accept, the API serves **139** and refuses **2** at plan time (#649's run), and
each of the 138 the design renderer's run served has its own two statements — the one the route issues and the
membership query — both run, both answers checked against an independent
interpreter. The corpus belongs to the parser and covers the grammar, so **12 rules
in this table have no corpus query that reaches them**; those 12 queries
are `measure/catalogue-extra.tsv`, each named with the rule it decides, and they
are run and checked the same way. **4 of the 12 are the row below on
`| by(<field>)`**: no corpus query groups by an attribute, and the statement that
shape produced did not run at all.

The two refusals are `duration_unitless` and
`pipeline_spanset_operation` (`by_expression_key`, the third, is served since #649); the rows below that read `400` are why, and
`measure/planner_dispositions.tsv` is the shipped planner's own answer for all
141, captured by the probe `measure/README.md` prints. The **today**
column says what the shipped API does with the construct, so nothing is enabled
or lost by accident: `served` must keep working, `400` must keep refusing.

| construct | today | compiles to | statement |
|---|---|---|---|
| `span.k = "s"`, `!=`, `=~`, `!~` | served | the key's typed subcolumn, each typed read inside `coalesce(…, false)`; regex anchored `^(?:…)$` | `s07`, fixture F5/F19 |
| `span.k <op> <number>` | served | the `Int64` **and** `Float64` variants, both coalesced | `s04` |
| `span.k = true` / `false` | served | the `Bool` variant | fixture F8 |
| `span.k <op> <literal>` on an array value | served | the typed array subcolumns of the literal's type, any element: ``has(attrs.`k`.:`Array(Nullable(String))`, 'v')`` for a string `=`, ``has(…`Array(Nullable(Bool))`…)`` for a boolean, ``has`` over the `Int64` and `Float64` arrays for a number `=`, ``arrayExists(ae -> coalesce(ae <op> N, false), …)`` for the ordered and regex operators and for a number past 64 bits and for `!=`; `!=` and `!~` hold where an element of the literal's type differs, never on a missing value or another type; a `status` or `kind` keyword against an attribute is `false` (issue #493) | fixture F7, `catalogue-extra.tsv` `array_*` |
| `{ span.k }` — a bare field, **truthiness** | served | ``coalesce(attrs.`k`.:Bool = true, false)`` — the value must *be* true, which is not presence | `c16` |
| `{ span.k != nil }` — presence | served | ``dynamicType(attrs.`k`) != 'None'`` | `c17` |
| `{ span.k = nil }` — absence | served | ``dynamicType(attrs.`k`) = 'None'`` | `c18` |
| `resource.k <op> v` | served | `resource_id IN (SELECT resource_id FROM resources WHERE …)` | fixture F18, `t03` |
| `event.k`, `link.k` | served | ``arrayExists`` over ``events.attrs.`k``` / ``links.attrs.`k``` | `s11`, fixture F10/F11 |
| `instrumentation.k` | served | ``scope_attrs.`k``` | same rule as `span.k`; the fifth catalog scope is `T-T9` |
| unscoped `.k` | served | a `multiIf` chain, span → resource → event → link → instrumentation | `s15`, fixture F17 |
| `name`, `kind`, `status`, `statusMessage`, `duration` | served | the column of that name | `s05`, `s06`, fixture F3/F9/F20 |
| `span:id`, `span:parentID` | served | `span_id` / `parent_span_id` | column comparison on the raw bytes |
| `trace:id` | served | `trace_id`, the sort key's second column | key read |
| `trace:duration`, `trace:rootName`, `trace:rootService` | served | one scalar per statement over `traces` rows dated from the day before the window to the day after, an array of the matching traces per leaf, each span tested by `trace_id IN` that array; as an operand, `transform(trace_id, …)` into one scalar per value over the traces reaching the slice the top read reads; as a `by()` key, a scalar over the returned traces | `s14`, fixture F15/F16 |
| `span:childCount` | served | a `(trace_id, parent_span_id)` count over the window's buckets and the trace's buckets outside them, each span tested by `(trace_id, span_id)` `IN` the passing groups — `NOT IN` the failing ones when a span with no child passes; as a `by()` key, a scalar over the returned traces' buckets; as an operand, the read's spans joined to their child counts (#594 part 4) | `c06` |
| `nestedSetLeft`, `nestedSetRight`, `nestedSetParent` compared with a number | served in every statement | the reference's numbering, computed per trace in the statement without recursion (`sql-schema.md` §5.9): each newest slice's top read numbers the traces reaching that slice, the detail read the returned traces, and the newest-slice loop keeps doubling until a slice fills; a `nestedSetParent` comparison true for −1 alone is `parent_span_id` empty, with no numbering, served everywhere; as a `by()` key, a scalar over the returned traces' buckets; as an operand, the read's spans joined to their numbers | `t_a22_a_nested_set_number_is_the_references`, `the_two_numberings_agree_on_well_formed_traces` |
| `instrumentation:name`, `instrumentation:version` | served | the `scope_name` / `scope_version` columns, which the span row carries and the tag catalog records under the `instrumentation` scope | `t01`, `T-T9` |
| `event:name`, `event:timeSinceStart` | served | the events array; `timeSinceStart` is `event.time_ns − start_ns` | array predicate |
| `link:spanID`, `link:traceID` | served | the links array | fixture F11 |
| arithmetic `+ - * / % ^`, unary `-` | served | SQL arithmetic over the typed reads, at the parser's precedence | `c01` |
| a comparison whose right side is a field | served | both sides typed reads in one predicate | `c02`, `c04` |
| `&&`, `\|\|`, `!`, parentheses | served | SQL boolean over the same predicates | every search statement |
| static keywords (`true`, `false`, `ok`/`error`/`unset`, the six kinds, `minInt`, `maxInt`) | served | literals | fixture F3/F20 |
| `{A} > {B}`, `< `, `~`, each plain, `!` and `&` | served | one grouped pass over the spans matching either side; the relation is a set test inside the group | `st01`–`st09` |
| `{A} >> {B}`, `<<`, each plain, `!` and `&` | served | one pass per trace, without recursion (`sql-schema.md` §5.8): the traces that can answer, one array of spans each, and rounds that double how far every span has walked. Every other operator in the same part of the search is a step of the same walk, a `\|\|` at the top splitting a search into parts. A condition without `>>` or `<<` whose set tests would write more than 12 filters is a walk too. A chain deeper than `PULSUS_TRACEQL_MAX_DEPTH` parent links raises inside the statement and answers `422`, whether or not anything matched | `t_a10_t_a11_a_climb_past_the_bound_answers_422`, `a_transitive_operator_answers_as_today` |
| `\| count()`, `sum`, `avg`, `min`, `max` as a spanset filter | served | the fold (`sql-schema.md` §5.2): each aggregate's partials per fine group, merged over its prefix group, a group surviving by its pass (#602 part 2a) | `s13`, `c03` |
| `\| select(...)` | served | extra projected slots in the spanset tuple | `s12` |
| a `{...}` filter as a **later** pipeline element | served | the fold: a condition ANDed into every stage written after it (#602 part 2a) | `c19` |
| `\| by(<field>)` in a **search** pipeline — an intrinsic or an attribute | served | a key of the fold's fine groups (#602 part 2a), **rendered as text beside its stored type**: an attribute read is a `Dynamic` value, which ClickHouse refuses as a `GROUP BY` key (code 44), and the label alone would merge an integer `1` with a double `1.0`, which `docs/api.md` §4.2 renders in different arms. An intrinsic key and `resource.service.name` carry no type column — the type follows from the query. One spanset per group, in **first-appearance order**, and a span lacking the key in the one `nil` group, as `docs/api.md` §4.2 and today's engine place it (`sql-schema.md` §5.2). Attribute keys included: `search_plan.rs:2014-2024` plans any `Field`, and `plan_group_key` has an `Field::Attribute` arm at `:2360` | `c05`, and `by_span_attribute` / `by_attribute_types` / `by_missing_attribute` / `by_name_order` in `measure/catalogue-extra.tsv` |
| `\| by(<expression>)` in a search pipeline — `by(.b + .c)` | served | a key of the fold's fine groups, its value the expression over the values a plain key reads: arithmetic its number, `false` when it has none, a comparison or boolean the filter predicate's answer (#649, `docs/api.md` §4.2) | the corpus's `by_expression_key` |
| `\| coalesce()` | served | the fold: ends a segment and drops its keys; after an aggregate, each span is handed on marked with whether its group survived (#602 part 2a) | the `c05` statement without its group key |
| `rate`, `count_over_time`, `sum/min/max/avg_over_time`, `quantile_over_time`, `histogram_over_time` | served | one time-bucketed `GROUP BY`, one row per series | `m01`–`m05` |
| a metrics filter: a field against a field, arithmetic, an absence check (`{ span.http.route = span.url.path } \| rate()`) | served | the span predicate compiler's predicate in the metrics statement's span read, one statement per request (#596 part 1) | `traceql-metrics-filter-residual-refusals`, `metrics_filters_compare_fields_and_compute` |
| a metrics filter on any of the seven, a literal comparison or an operand | served (#594 part 5) | the search statement's per-trace scalar, child-count read and numbering, bound in a WITH on the span read over the statement's window | `the_seven_filter_metrics`, `traceql-metrics-filter-residual-refusals` |
| exemplars (default on; hint, then parameter, then 100; ceiling 100) | served | `argMax((trace_id, start_ns, duration_ns), (duration_ns, span_id))` inside the same pass: per bucket and series its longest span, the larger span id on a tie; only beside a sample in the answer; over the budget, an even stride over the candidates in bucket order, then series order, so at most the budget leaves the database | `c09`, `exemplars_thin_in_bucket_order` |
| `\| topk(n)`, `\| bottomk(n)` | served | inside the same statement, per timestamp, after the comparison: `row_number()` over every series, a count, rate, quantile or histogram with its empty buckets as `0` (`WITH FILL`), an `*_over_time` aggregation with its occupied buckets only; ties by label ascending | `c10`, `ranking_is_per_timestamp_with_zeros` |
| `\| compare({...}[, topN[, start, end]])` | served | one pass producing per-`(scope, key, value, type)` counts for each side, **counted per span**, over span, resource, instrumentation-scope, event and link attributes and the intrinsics the reference reports (`name`, `kind`, `status`, `statusMessage`, `instrumentation:name`, `instrumentation:version`, `trace:rootName`, `trace:rootService`, `event:name`, `link:traceId`, `link:spanId`), with `kind` and `status` rendered as the keywords the API returns. `topN` (default 10) is applied **in the statement**, per key and per side, before any cap. Two things stay with the response layer, and neither can lose a stored count: the fixed 25-key well-known set `docs/api.md` §4.4 requires, for keys **absent** from the data, which emit `key=nil`; and the `*_total` denominators. `span:id` is deliberately omitted — see the ledger row below | `c08`, and the five literal counts of `T-A14` |
| a trailing metrics-result comparison (`… > 5`) | served | a `WHERE` on each series' samples, before the ranking; an empty bucket's `0` passes or fails it as any value does | `the_trailing_comparison` |
| `with(...)` hints | served | parsed as today; `exemplars` sets the budget, `sample` returns the exact superset, no other hint changes a read | — |
| a `duration` intrinsic compared with a bare number — `{ duration > 100 }` | **`400`** | not compiled. `duration` takes a duration literal; the refusal is `crates/pulsus-read/src/traces/filter.rs:1705-1710`. The parser accepts the query, so it sits under `accept/` in the corpus and the route answers `400` all the same | the corpus's `duration_unitless` |
| a structural or cross-spanset operation used as a `\|` **stage** — `{ .a = 1 } \| { .b = 2 } > { .c = 3 }` | **`400`** | not compiled. The stage must be one `{ … }` filter; the refusal is `crates/pulsus-read/src/traces/search_plan.rs:1949-1960` and ledger row `traceql-midpipeline-spanset-operation-unsupported`. A single filter as a later stage IS served, one row above | `T-A15` |
| `by(<key>)` in a **metrics** query, any key, up to five (four with a quantile or histogram); grouped quantile and histogram | served (#596 part 2) | each key `(text, type)` in one key array per series, a typed label (`intValue`, `doubleValue`, `boolValue`, `stringValue`; a duration as Go text), a missing value dropped or, for the twelve well-known keys and an array, `nil`; the per-trace values through one `LEFT JOIN` of `traces`, the nested-set numbers through one of the numbering, `span:childCount` through one of child counts per parent | `every_key_labels_as_the_reference`, `missing_values_follow_the_reference`; `m02`, `m05`, `m06` |
| a non-duration aggregation target | served for an attribute and `span:childCount` (#596 part 2); any other intrinsic **`400`** (D8) | its `Int64` or `Float64` value, unscaled, a span with neither not counted; a quantile and a histogram read the integers only (D7). The reference has no single unit for the other intrinsics | `attribute_targets`, `child_counts_are_direct_children` |

### 3.3 A search

The three reads of `sql-schema.md` §5.2, with the top-K as a **scalar** subquery
so it is computed once: written as an ordinary CTE it ran twice, 4,098,432 rows
against 2,098,370.

Every search statement and every fetch carries `final = 1` with
`do_not_merge_across_partitions_select_final = 1`: on `traces` and `resources`,
whose partition key is not in their sorting key, a `FINAL` that merges across
partitions defers partition pruning until after it, so a `day` bound prunes
nothing and filters rows merged from several days by an arbitrary one, and a
resource seen on two days was lost on its earlier day.

### 3.4 Trace by id, tags, metrics, service graph

`sql-schema.md` §5.4–§5.7. The tag routes keep `docs/api.md` §4.3 exactly: names
are time-less from `tag_names`, an unnarrowed value lookup reads `tag_values`, a
narrowed one reads the store, `name` values are window-bounded, and the other
intrinsics answer from the static vocabulary without reading anything.

### 3.5 Where one statement is not possible

| case | statements | why |
|---|---:|---|
| a search, over a window longer than 5 minutes | 1 to `⌈log₂ ⌈window / 5 min⌉⌉ + 1` | `sql-schema.md` §5.3. A later filter, an aggregate or a spanset tree reads the slice's candidates over the window, so a trace survives by all its spans (#602 part 2a). A structural search's candidates are the traces its filters keep in the slice, and its relations read only their keys (#602 part 2b, `sql-schema.md` §5.8). Statement i reads the newest `5 · 2^(i−1)` minutes and returns n traces: n ≥ limit answers; otherwise, with k = ⌈window / slice⌉, n · k ≥ 2 · limit doubles the slice and anything less issues the whole-window statement, as does a slice reaching the window; a search whose nested-set comparison reads the numbering does not take that stop, and doubles until a slice fills or reaches the window (#594 part 2). At 7 days `{}` reads 440,144 rows against 112,193,428; a filter matching one span costs 2 statements and 86,629 rows more |
| a trace fetch for a trace not yet in the per-trace table | 2 | the fallback reads the span table over the request's window instead of the trace's extent. It answers a trace whose span rows are present and whose per-trace row is not: the fan-out from one committed block to the five targets is not a transaction (§2.5), and on a cluster a replica may hold one and not the other. There is no flush interval between them — both are views of the same `trace_landing` insert |
| a trace fetch whose stored bucket set reaches its 4,096-element cap | 2 | about fourteen days of continuous five-minute activity under one trace id, so the set may be incomplete — and an incomplete key set EXCLUDES rows, which is a wrong answer and not a slow one. The second statement reads the trace's own date partitions with no bucket condition at all. Against a measured mean of 1.0003 buckets per trace (`sql-schema.md` §2), and how often it fires is not established |
| a tag-value request whose `q` does not narrow to one scope | 2 | one statement per scope read, merged by the reader, because the scopes live in different columns |

Everything else — every search shape in the benchmark, every metrics shape, both
tag catalogs, the fetch, the service graph, every construct in §3.2 — is one
statement. `T-Q1` counts them from `system.query_log` and fails if any request
exceeds the number in this table.

## 4. Budgets and protections

Unchanged in kind, re-pointed at the new statements: the per-query scan-row and
result-byte budgets, `max_bytes_before_external_group_by` on the grouping
passes, the `IN`-set bounds on the key sets, the 256 MiB request expansion
bound, the attribute nesting depth limit, and the admitted timestamp domain
(1970-01-01 … 2106-02-06, which the daily partition and the TTL both depend on).
A breach is the same `422 query_too_broad`, or the same ingest `400`, as today.

Each protection's literal bound, so `T-X1`–`T-X5` can be written without a
decision: the request expansion ceiling is a fixed **256 MiB** (268,435,456
bytes, `400` with `google.rpc.Status` code 3); attribute nesting is
**`MAX_ANYVALUE_DEPTH = 32`** (`crates/pulsus-write/src/protocols/otlp_depth.rs:47`,
`400`); the scan budget is `PULSUS_TRACEQL_SCAN_BUDGET_ROWS` (default
50,000,000, `422 query_too_broad`); the read memory ceiling is
`PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES` (default 8,589,934,592, `422`); and the
admitted timestamp domain is 1970-01-01 … 2106-02-06 (per-span rejection).

The new shapes add one bound of their own: **`PULSUS_TRACEQL_MAX_DEPTH`**,
default 64, the parent links past which `>>` and `<<` refuse a chain. The
statement walks every chain to its end, in the traces that can answer, and
raises on one deeper than the bound,
which answers `422` even when nothing matched; a cycle is answered, not refused
(`sql-schema.md` §5.8, `T-A10`/`T-A11`). The key set built from the per-trace table is bounded by the
candidate cap, as the slice loop is bounded by its statement count.

## 5. Cross-zone traffic

Per span, at replication factor 2, one shard:

```
   client --620 B--> PulsusDB --57.6 B--> ClickHouse --34.97 B--> the other replica
   (OTLP, g1)                 (LZ4 RowBinary)          (the compressed part, measured)
                                                       merges are local: 0
```

- 620 B/span is g1's OTLP/JSON on the wire (1,239,967,396 bytes for 2,000,064
  spans); protobuf is smaller.
- 57.552 B/span is the same rows under LZ4 (`l_lz4` in `measure/layouts.sql`);
  the client compresses inserts with LZ4 by default
  (`vendor/clickhouse/src/compression/mod.rs:41-45`).
- 34.965 B/span is what replica 2 actually fetched, read from its
  `system.part_log` (`measure/replication_bytes.sh`), against 34.923 stored —
  1.0012×, the excess being part metadata rather than a second copy of a column.
  Today's engine ships 754 B/span, because it writes 22.6 rows per span.
  **Both figures are at the pre-#587 row shape**: the stored side is now 39.675
  B/span compressed, and the fetched side needs two replicas, so `T-W4` is what
  re-measures it.
- On the read path what crosses is the answer: 546–4,926 bytes for a search,
  2,346–185,352 for a metrics range query, one row for a fetch. A clustered
  search returns twenty rows per shard to the coordinator, not spans.

## 6. What is kept, replaced, deleted

Every count below is read at one named revision of this repository —
`5500145d`, recorded in `measure/source-revision.txt` — and not from a working
copy. That is the state "today" means throughout these documents: six trace
tables, the corpus loaded through the server at that revision, the directories
as they stand there. `measure/claims_check.py` reads them there with `git show`
and `git ls-tree`, so the same clone gives the same number whether or not it has
pulled since.

### Kept — these define correctness and do not move

| path | lines | why |
|---|---:|---|
| `crates/pulsus-traceql/src/` (8 files) | 8,696 | the language: lexer, parser, AST, validation, durations, errors |
| `crates/pulsus-server/src/traces_api/` (18 files) | 13,223 | routes, parameters, negotiation, error envelope, response shaping |
| `crates/pulsus-traceql/tests/` (396 files) | — | conformance vectors, the accept surface, the comparison tests against the running reference, the query corpora |
| `docs/api.md` §4, §8 | — | the API contract, including the §4.3 tag contract, does not change |

`traces_api/assemble.rs` is the one kept file that changes internally: it builds
the OTLP response from columns instead of decoding stored payloads, and it puts
the service name back into the resource it renders. Its output, and every golden
that pins it, stays the same.

### Replaced

| path | lines | by what |
|---|---:|---|
| `crates/pulsus-read/src/traces/` (18 files) | 34,876 | the compiler of §3: one statement per shape. The two-phase candidate engine, the per-leaf generators and the client-side evaluator (`search_eval.rs`, 7,559 lines) go with it |
| `crates/pulsus-write/src/writer/trace.rs`, `ingest/traces.rs` | 680 | the row builder of §2: one row per span, no payload, no attribute rows, plus the resource and catalog caches |
| `crates/pulsus-write/src/protocols/otlp_traces.rs` | 2,622 | kept as a decoder; the part that renders payload blobs and attribute rows becomes the typed-path encoder |
| `crates/pulsus-write/src/writer/rows.rs` | — | `TraceSpanRow`/`TraceAttrRow` become the single new span row plus the resource and catalog rows |
| `crates/pulsus-write/src/writer/mod.rs`, `table.rs`, `config.rs`, `metrics.rs`, `backfill.rs` | — | the trace writer's table list, its two-generation flush and its per-table metrics collapse to one span table plus three small ones; the attrs backfill path disappears with the index |
| the trace half of `crates/pulsus-schema/src/catalog.rs` (38 trace migrations) and its 4 trace materialized views | — | five `CREATE TABLE`s and one view. No data migration: nothing has shipped |
| `crates/pulsus-schema/src/controller.rs` | — | the trace TTL alterations it emits now name the new tables, and the time-less catalogs are excluded from TTL |
| `crates/pulsus-schema/src/render.rs` | — | the `_dist` wrapper rendering follows the new table set and sharding keys |
| `crates/pulsus-server/src/chconfig.rs` | — | the trace table names it supplies |
| `crates/pulsus-server/src/ops.rs` | — | per-table operational metrics follow the new table set |
| `crates/pulsus-model/src/time.rs` | — | its comments describe the old trace-table timestamp needs; the admitted domain rule stays, the wording follows |

**The replaced migration set, exactly.** Every `Migration` in `MIGRATIONS` whose
`name` is a trace table, and every `MvDef` in `MVS` whose name is one — at
`5500145d`, 38 and 4:

```
  MIGRATIONS   ids 16 .. 20  and  31 .. 63        38 records, and no other id in
                                                  either run belongs to another family
                 of those, ids 18 and 41          trace_tag_catalog   family: None
                 the other 36                     family: Some(Family::Traces)
  MVS          trace_tag_catalog_mv   trace_edges_mv
               trace_recent_mv        trace_error_spans_mv
```

Do not key the set on `family: Some(Family::Traces)`. Thirty-six of the
thirty-eight carry it; `trace_tag_catalog`'s two, ids 18 and 41, carry
`family: None`, and a change that replaces only the trace family leaves those
two behind while deleting the table they manage. `measure/claims_check.py`
derives both counts by parsing the two arrays and keying on the name, which is
the set this table means.

### Deleted

`trace_attrs_idx`; `trace_tag_catalog` and its view (replaced by the two
catalogs, which keep the same contract); `trace_edges` and its view;
`trace_recent` and its view; `trace_error_spans` and its view; on the span
table, the `payload` column, the five attribute arrays, the alignment
constraint, the three projections (`service_time`, `name_time`,
`span_name_day`), the `idx_duration` skip index, and the `_dist` twins of all of
them.

That is 493.43 + 22.49 + 1.14 + 0.93 + 0.19 bytes per span of tables, plus
58.12 of payload, about 90 of arrays and 63.6 of projections inside the span
table.

## 7. Risks, and what would show this wrong

| risk | what it would look like | what to measure |
|---|---|---|
| far more distinct attribute keys than g1's 48 | the JSON column spills past `max_dynamic_paths` (1,024 per part) into shared data, and a filter on a rare key stops being a single subcolumn read | bytes read for a key filter as the key count grows; the setting is per table. The 1,024 is measured, not quoted: `measure/json_paths_default.sh` offers one part 2,000 distinct paths and reads back 1,024 kept and 976 pushed to shared data, with a column declared `JSON(max_dynamic_paths=8)` in the same result reading 8 |
| a key whose values are unique per span | `tag_values` grows linearly with spans — the same unbounded growth today's `trace_tag_catalog` has | rows in `tag_values` per span; a per-key cap is the fix, and it is future work, not claimed here |
| very wide traces (10⁴–10⁵ spans) | the memory of a `>>` or `<<` grows with the spans of the traces that can answer, about 0.2 to 0.4 KB a span, whatever their depth | the descendant query on such a corpus. On 5 traces of 100,000 spans it peaked at 123 to 156 MB; `PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES` is the backstop |
| `compare()` on a wide attribute space | 1,191 ms here against the reference's 1,229, reading 20,071,121 rows for 2,000,064 spans — one row per attribute per span, which is what the shape means | its cost as attributes per span grows |
| `by(<expression>)` | it answers `400` (`search_plan.rs:2013-2020`) where the reference groups by the expression's value — a gap against the reference, not a correctness decision | closed by #649; none of the twenty tasks serves it |
| `final = 1` under a heavy insert rate | read latency rising with unmerged parts | the 41 → 68 ms measurement of `sql-schema.md` §4 is its shape; merge settings are the lever |

**What would falsify the storage claim**: a corpus where this layout stores more
than 45 bytes per span, or where the index tables exceed 10% of the span table.
The model in `sql-schema.md` §2.1 predicts 23.2 + 1.99·A + 41.5/k + 5.6·V/spans
bytes per span; a corpus with 20 span attributes per span and 10 spans per trace
should land near 70 B/span, and if it lands near 200 the model is wrong.

## 8. Order of work

The coder writes the test cases of `functional-requirements.md` §8 first, runs
them red against the unchanged tree, and then:

1. the five `CREATE TABLE`s and the view, replacing the 38 trace migrations and
   the 4 trace materialized views named in §6 by id and by name;
2. the write path: typed paths, resource ids and caches, the binary JSON
   encoding, catalog writes, retry suppression extended to traces;
3. the trace fetch, which is the smallest read and exercises the whole row;
4. the compiler: the window renderer, then §3.2's table, top to bottom;
5. structural operators, trace-level intrinsics and the nested-set numbering;
6. the tag routes against the §4.3 contract;
7. delete the old tables, the old compiler and the old evaluator.

Steps 3 to 6 are also checked by tests that already exist: the conformance
corpora, the accept surface, and the comparison tests against the running
reference.
