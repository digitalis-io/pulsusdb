# TraceQL storage and query: functional requirements

**Parts of this document describe the previous trace search engine, which issue #602 part 2c-2b deleted — its test binaries, goldens and benches in part 2c-2b-1, its code and the unit tests inside it in part 2c-2b-2 — and the previous trace metrics and service-graph SQL, which #602 part 3a deleted; the search route's design is `docs/TraceQL/sql-schema.md` §5.2–§5.3.** **Parts of this document describe the schema controller, the migration catalogue and the TTL rotation, which no longer exist. The schema is now `schema/schema.sql`, built by `schema/schema.sh`; the binary creates no schema, and retention is the TTL each table is created with.** **Since #600 `T-C8` and `T-Q2`'s whole-catalogue form are the `traceql-catalogue` CI job and, on the two-shard cluster, `traceql-catalogue-cluster`, comparing whole answers rather than statement rows, and `T-C9` is a unit test of the search route, where `reject/empty` is no query.** This document says what the trace store must do, in numbers a review can check. **Since #601 part 4b the trace store holds seven tables, not five, and the counts, targets, storage figures and statement contracts below predate it, except the clustering and sharding-key passages, which name the new tables.** `tag_bucket_values` holds each 5-minute bucket's span-attribute values per service and key, storing at most 101 distinct `(value, type)` pairs: up to 100 answer exactly, and a 101st marks the bucket overflowed. It answers a values read for a `span.<key>` whose `q` is a single filter of exactly one `resource.service.name` equality; when a whole bucket of the window is overflowed, the request is answered by the span read in a second statement — the one exception this part adds to one statement per request. `error_spans` holds the error spans' non-attribute columns; it answers a single-filter, non-structural search or non-`compare()` metrics query with a top-level `status = error` that reads only `status`, `statusMessage`, `kind`, `name`, `duration`, `span:id`, `trace:id`, `resource.service.name`, `traceDuration`, `rootName` or `rootServiceName`. Measured on g1: the store is 43.89 B/span over the seven tables (`tag_bucket_values` 0.734, `error_spans` 0.245), and between replicas an error span's columns cross once more in `error_spans`, 0.253 B/span (0.63% of the span stream), while `tag_bucket_values` replicates to every node. The current statements are `docs/api.md` §4.2 and §4.3 and `schema/schema.sql`. **Since #601 part 4c the trace store holds eight tables: `service_bucket_resources` records which resources each service's spans used in each 5-minute bucket, and answers a values read for a `resource.<key>` whose `q` is exactly one `resource.service.name` equality over the whole window (0.0019 B/span on g1, replicated to every node). A statement that keeps one row per span identity computes every value it reads from those rows inside that step, and a metrics `by()` on a resource attribute reads a label computed once per resource.** **Since #602 part 3c `T-Q1` (§8.3) is whole: it counts the statements carrying the request's `X-Pulsus-Query-Id` as `log_comment`, not `query_id` prefixes, and expects exactly the `statements` column of `measure/api_requests.tsv` — 20 requests at 1 and 41 at 2, not 1 for all but the four of `server-implementation.md` §3.5.** **Since #601 part 4a only a statement that reads the nested-set numbering runs with `final = 1`; where this document says every read carries it, that predates it, and how a span stored more than once is read is `docs/api.md` §1.0.**
It is the first of the 7 documents under `docs/TraceQL/`:

| document | subject |
|---|---|
| `docs/TraceQL/functional-requirements.md` | the requirements, the data, the queries, the benchmark, the test cases |
| `docs/TraceQL/sql-schema.md` | the tables, the SQL each query compiles to, the measurements |
| `docs/TraceQL/server-implementation.md` | the write path, the compiler, what is kept, replaced, deleted |
| `docs/TraceQL/query-catalogue.md` | **every query in the repository's TraceQL corpus**: 139 the API serves, each with the statement the route issues, the membership statement and its literal answer, and 49 it refuses — 47 at parse or validation, 2 at plan time — each with its status and reason |
| `docs/TraceQL/query-catalogue-accepted.md` | generated: the served queries, one row each |
| `docs/TraceQL/query-catalogue-refused.md` | generated: the refusals, one row each |
| `docs/TraceQL/measure/README.md` | the scripts, the order to run them in, what a second run reproduces, and what is checked about the numbers above |

Every figure was produced by a script committed under `docs/TraceQL/measure/`,
against ClickHouse 26.3.29.7 and against the pinned reference build
`grafana/tempo:3.0.2@sha256:cda87c21…` (`deploy/e2e/compose.single.yaml:158`),
both limited to 4 CPUs and 6 GB on one machine. Raw outputs are in
`docs/TraceQL/measure/results/`; `measure/README.md` gives the order to run them
in, from a clean checkout.

**Which figures are current, and which are carried forward.** Every corpus-scale
figure in these documents comes from the run of 2026-09-23 that wrote `results/`.
Revisions made after that run re-derive the counted claims against the tree with
`measure/claims_check.py` and re-run the catalogue over its fixture; they do
**not** re-measure the corpus. `measure/README.md`, under "What this revision
re-derived, and what it carries forward", says which is which. A figure whose
producer is `run_all.sh` is as old as the last `run_all.sh`. §6.3's table and its
bytes come from the `traceql-reference-bench` run that wrote `measure/bench/`,
dated there.

---

## 1. Why the store is being rebuilt

Six trace tables ship today: `trace_spans`, `trace_attrs_idx`,
`trace_tag_catalog`, `trace_edges`, `trace_recent`, `trace_error_spans`. Each
arrived with an issue that needed a faster path, and each stored another copy of
data already stored.

Measured on corpus `g1` (§4), loaded through the PulsusDB server at `5500145d`
and through the reference, from the same 4,073 OTLP request bodies:

| store | bytes on disk | bytes per span | rows written per span |
|---|---:|---:|---:|
| PulsusDB today, six tables | 1,508,935,285 | **754.44** | 22.64 |
| the reference, three active blocks | 209,324,594 | 104.66 | — |
| this design, five tables | 84,933,333 | **42.465** | 1.187 |

Today's bytes, per span: the attribute index 493.43, the span table 236.27 (the
OTLP payload blob 58.12, the five attribute arrays about 90, two re-sorted
projections 63.6), the service-graph ledger 22.49, the tag catalog 1.14, the
recency table 0.93, the error table 0.19. An attribute value is stored **three
times** — in the payload blob, in the span row's arrays, and as a row of the
attribute index — and a fourth time, deduplicated, in the tag catalog.

Three query shapes on today's server, same corpus, same machine
(`results/g1-today.tsv`). These three were measured when the corpus was first
built and are carried forward twice over: the 2026-09-23 run had no server of
the old design to re-measure them against, and no run since has measured
anything at corpus scale. Their input is `measure/baseline/g1-today.tsv`, which
carries its own date and command:

| query | response time | statements per request | rows read |
|---|---:|---:|---:|
| `{ rootServiceName = "loadgen" && traceDuration > 2s }` | 75,369 ms | 3,685.5 | 731,880,713 |
| `{ … } >> { … }` (descendant) | 5,069 ms | 185.8 | 36,223,690 |
| `{ resource.service.name = "payment" && status = error }` | 496 ms | 22.0 | 3,921,164 |

`| rate() by (span.http.route)` — any grouping key that is not the service name
— answered `400` when this was written; it is served since #596 part 2.

## 2. Two decisions taken by the owner while this was being written

**Object storage is out of scope (2026-09-22).** Two requirements were withdrawn
by the owner and are recorded here so a later reader does not think they were
missed:

> "we need to be able to leverage object store offloading of data"
> "once files are offloaded to object storage, it is no longer replicated like
> it would be while being hosted on clickhouse with replication factor"

The design is therefore single-tier: span data lives on local disks and is
replicated the way ClickHouse replicates anything. There is no hot/cold split,
no object-storage volume, no per-shard cold owner and no cutover protocol — and
so no place for the double-counting a copy-then-drop cutover would have had to
prevent. §3 keeps what the measurement established before the withdrawal.

**The search window matches the reference at both ends (2026-09-22).** The rule
is `start <= ts < end`, on every read path. §5.5 states it and tests it.

## 3. What was established about object storage before the requirement was withdrawn

Measured on two ClickHouse 26.3.29.7 replicas of one shard sharing a keeper,
over an S3-compatible store (`measure/offload.sh`), on a table whose parts are
79,007,851 bytes per replica. Kept because it cost real work and the next person
should not repeat it:

| mechanism | copies in the store | evidence |
|---|---:|---|
| replicated table on an S3 disk, zero-copy off | **2** | 98 objects, 158,020,906 bytes |
| the same, zero-copy on | 1 | 50 objects, 79,010,454 bytes |
| local hot volume with `TTL … TO VOLUME`, zero-copy off / on | **2** / 1 | 78,646,696 / 39,323,348 bytes after the day's drop |
| replicated table on a `plain_rewritable` disk | **2** | two disjoint 84,278,977-byte object sets, one per replica |
| the shared-storage engine | — | `Code: 56 … Unknown table engine SharedMergeTree` |

`allow_remote_fs_zero_copy_replication` is tier `Experimental` in 26.3.29.7 and
its description is *"Don't use this setting in production, because it is not
ready."*; with it on, `FREEZE`, `DETACH` and `FETCH PARTITION` answer `Code: 344`
(`disable_*_for_zero_copy_replication`, default 1). A single-copy tier would
therefore have needed either that setting or one server per shard owning the
data — which is where the withdrawn requirement stood when it was withdrawn.

## 4. What the design must do

Each requirement gives the number, and the command or test that can return the
other answer. "g1" is the corpus of §5.

These requirements bound what the implementation does. Each is a
**measurement**, and none of them is a licence to return less than a request is
entitled to: where a check and the behaviour disagree, the check is what moves
unless the behaviour is independently wrong. Cross-zone cost is addressed in the
layout and the statements, not by trimming a response.

| # | requirement | the check that could fail |
|---|---|---|
| R1 | **A value is stored once.** A span attribute is stored once per span, in `spans.attrs`; a resource attribute once per distinct resource per day, in `resources.attrs`; an event or link attribute inside its own event or link. No payload blob, no attribute index, no per-span copy anywhere. The two catalogs and the per-trace table are indexes: each holds one row per **distinct** key, value or trace, never one per span, and together they stay inside R2. | `T-S1`/`T-S2`: a query over `system.columns` and over `resources` that fails if any column outside the list holds attribute values, and if any resource row repeats the service name **as a non-empty string**. Measured: 68 resource rows, **0** carrying `service.name` — g1's senders all send a non-empty string, so the figure holds; the **rule** is now conditional (issue #587 row 6) and the value is stored once either way, in one place or the other, never both |
| R2 | **≤ 45 bytes per span on disk** for the whole store, and the non-span tables **≤ 10%** of the span table. | `T-S3`: measured **42.465 B/span**, index overhead **6.570%** |
| R3 | **Compression ratio ≥ 6×** on the span table. | `T-S4`: measured **6.405×** (254.1 → 39.675 B/span); today 4.53×. Issue #587's widenings cost 0.572× of the ratio and the bound is not relaxed |
| R4 | **One statement per API request**, except the four cases `server-implementation.md` §3.5 names, each with its count and reason. | `T-Q1`: a live test that issues each API request and counts rows in `system.query_log` for that request's `query_id` prefix; it fails if the count exceeds the number the case table gives. Today's counts, for contrast: 2.2 to 3,685.5 |
| R5 | **The database does the work.** Every statement returns final answer rows: filtering, grouping, top-K, aggregation, quantiles, histogram bucketing, structural evaluation, exemplar selection and per-trace evaluation all run in ClickHouse. | `T-Q2`: for each statement in `measure/sql/`, the test asserts the reader performs no per-span work — the row count returned is the answer's own size (≤ `limit` traces, ≤ series × points), not a span count |
| R6 | **Bytes returned**: for a search, ≤ 512 bytes per returned span (counting an empty answer as one), plus the bytes of the projected keys and values returned with each span, of each returned span-set's group keys and values, and of each returned trace's root service and root name, as encoded in the body; a large request is bounded by the 64 MiB result ceiling and the 256 MiB retention budget, past which it is refused with 422 (docs/api.md §4.2); ≤ 24 bytes per point per series for a metrics range query; ≤ 4 KB for tag names or values; for a trace fetch, **≤ 2× the uncompressed stored bytes of that trace's rows**, which is the denominator `T-Q3` computes with `byteSize`. | `T-Q3`: measured 162.8–397.1 B per returned span, all bytes included (17 shapes on g1, two on corpus S), and 86,916 B against a bound of 90,620 for 20 spans each returning a 4,000-byte key, default limit and spss; 10.3–19.8 B per point; 100–1,445 B for tags. **The two fetch figures are withdrawn** (issue #587): the statement's shape and its projection both changed, so 11,699 B against 11,708 and 335,128 against 589,696 priced a statement that no longer exists. **And the denominator is corrected**, because the statement returns spans AND resources while the denominator counted span rows alone — a narrower quantity than the thing it bounds, which for a one-span trace whose resource is larger than its span a CORRECT statement exceeds. It is now `sum(byteSize(*))` over that trace's `spans` rows **plus** `sum(byteSize(*))` over the `resources` rows those spans reference by the full `(service, resource_id)` key, both with `final = 1` — the expression `measure/run_all.sh` runs and `results/r6-denominators.tsv` records. The bound stays 2× and the fetch is untouched: a budget measures what the code does and does not decide what it returns. The limit this ships with: the per-trace **logical** resource term is unmeasured, so how far the corrected denominator loosens the bound in practice is not established, only that it loosens it |
| R7 | **A span crosses a zone once per further replica**, and no read path reads a column twice in one statement. | `T-W4`: `measure/replication_bytes.sh` reads replica 2's `system.part_log`; it fails if the bytes fetched per span exceed the stored part bytes per span by more than **5%** — one compressed copy and its part metadata, never a second copy. Measured **34.965 B/span** fetched against **34.923** stored, which is 1.0012× — **both at the pre-#587 row shape**; the stored side is now 39.675 B/span compressed and the fetched side needs two replicas, so this case is what re-measures it |
| R8 | **Retention is a partition drop**: one `ALTER TABLE … DROP PARTITION` per table per day, no `ALTER … DELETE`, no row rewrite, and no merge scheduled by it. | `T-R1`: `measure/retention.sh` — measured **0.068 s** for a day of 2,000,064 spans, 0 mutations, 0 merges |
| R9 | **One window rule**: `start <= ts < end` wherever a **request** window selects spans, with the day-partition bound and the bucket bound rendered from the same last-included nanosecond. **One** window changes here (search); the store-backed tag reads change at **#598**; the metrics evaluation window and both halves of the service graph are already half-open and must stay so; `compare()`'s `start`/`end` arguments join the exempt list beside the metrics range selector's own `(aS − step, aE]` instants, on §4.1's line — neither is a request window. §4.1 is the whole inventory, read off the code. | `T-B1`–`T-B8`: `measure/boundary.sh`, one case per changed window and one regression case for the **three** that do not change |
| R10 | **Faster than the reference**, warm, interleaved, on the same machine and data, for every shape except the search class §6.3 names. | `T-P1`: `measure/fetch_compare.py` and `measure/http_bench.py`; measured below |
| R11 | **Exact answers.** A retried push is counted once; structural and trace-level queries evaluate over the whole trace; typed comparisons do not cross types. | `T-C1`–`T-C6`: the 18 corpus filters and the fixture |
| R12 | **The protections survive the replacement**: the 256 MiB request expansion bound, the attribute nesting depth limit, the scan-row and result-byte budgets, the admitted timestamp domain, and the recursive-climb depth bound. | `T-X1`–`T-X5`: one case per protection sending the breaching input and asserting the status and body |

### 4.1 Every window, and what the decision changes

The owner's decision (2026-09-22) is one rule for every window a **request**
uses to select spans: `start <= ts < end`. This table is read off the code, one
row per window, with the file and lines that decide it. Three of the eight are
already half-open, so the decision costs them nothing; saying so is the point of
the table, because "make them all consistent" applied to the wrong three would
move answers nobody asked to move.

**A fourth row is right-closed and STAYS right-closed.** `compare()`'s
`start`/`end` arguments are operands of the query language, not a request's
window: what they select is what the reference defines them to select, and the
parity mandate governs them. They take the same exemption as the per-step range
selector, and for the same reason.

| window | today, and where it is decided | under the rule | the edit |
|---|---|---|---|
| search span selection | `ts > start AND ts <= end` — `crates/pulsus-read/src/traces/search_sql.rs:106-124` | `[start, end)` | `search_sql.rs:124` takes `WindowSql::start_closed_end_open`; `docs/api.md` §4.2. Every `golden/traces_search/*.sql` moves |
| service graph, both halves | **already `[start, end)`** — `crates/pulsus-read/src/traces/graph_sql.rs:65-67` | unchanged | none. The graph half of `T-B5` is the regression half: that assertion holds before the change and must hold after, so the case fails if the graph is "tidied" into the search convention. `T-B6` is the guard that covers the same window end to end |
| metrics evaluation window | **already `[start, end)`** — `crates/pulsus-read/src/traces/metrics_sql.rs:86-114` | unchanged | none |
| the per-step range selector inside a metrics query | the instants `(aS − step, aE]`, rendered as `[aS − step + 1, aE + 1)` — `crates/pulsus-read/src/traces/metrics_plan.rs:368-377` | unchanged, and **out of scope** | none. This is not the request's window: it is what a range selector means in the query language, the same right-closed instant set Prometheus and the reference define, and it is computed from the already-half-open request window. Changing it would move every metrics value by one step edge |
| `compare()`'s `start`/`end` arguments | `ts > start AND ts <= end` — `metrics_sql.rs:1324-1334`, `docs/api.md` §4.4 | unchanged, and **out of scope** | none. These are operands of the query language, not a request's window: the reference defines them as right-closed (`pkg/traceql/engine_metrics_compare.go:98-110` @ v3.0.2, `spanStartTime > start && <= end`) and the parity mandate governs them, so there is no divergence and no ledger row. `T-B8` is the guard that keeps both ends where they are |
| tag **values**, the store-backed reads (`q`-narrowed values, and the `name` intrinsic) | the window is **widened to every UTC day it touches** — `docs/api.md` §4.3 | `[start, end)` at nanosecond precision, with the day partition pruned from the same last-included nanosecond | `docs/api.md` §4.3's "widened to every UTC day" sentence, and the tag-value read — made at **#598**, not at #583. The row bound takes the read off the day-grain projection and onto one row per span, and #598 is where that statement's cost is measured; `T-B7` and `T-T6` move with it |
| tag **names** | `start`/`end` are accepted and ignored — `docs/api.md` §4.3 | unchanged — a name is not a span selection. The read takes the retention floor instead: a name is listed while a span carrying it started less than `N` days before the request or later (issue #496) | none |
| trace by id | no window: the per-trace extent locates the spans | unchanged | none |

One more place renders a window, and it is in this branch rather than in the
product: the statements `measure/make_sql.py` generates. Three of them derived
the day-partition bound from the window's `end` where the file's own rule says
the last included nanosecond, `end - 1`; that is corrected here, and every
generated statement now renders the row bound, the bucket bound and the day
bound from the same value.

Three of the rows are behaviour a client can see, and each gets its own case
with literal values in §8: the search boundary at both ends (`T-B1`, `T-B2`),
and a tag value that exists only before the window opens on the window's first
day (`T-B7`, which moves to **#598** with the read it asserts). `T-B8` — a span
at exactly `compare()`'s `end` — is a **guard** on behaviour that is staying,
not a change a client sees.

### R1 stated precisely

A value may be stored once per **distinct thing it describes**, not once per span
that mentions it:

- a **span** attribute: once per span;
- a **resource** attribute: once per distinct resource per day. The span row
  carries a 128-bit `resource_id` (1.49 B/span compressed) instead. On g1 the 68
  distinct resources cost 6,524 bytes in total, against 27,983,608 bytes —
  13.99 B/span — when the same attributes sit inline on every span (measured on
  `l_resource_inline`, `measure/layouts.sql`);
- the **service name** is stored once, as the `spans.service` column, and is
  **removed** from `resources.attrs` **when its value is a non-empty string** —
  the one `AnyValue` arm that column carries losslessly. Every other arm stays
  in `resources.attrs` as the typed value it was, and the span column carries
  its text rendering beside it (issue #587 row 6); the reader puts it back into
  the resource it renders. Verified: 0 of 68 resource rows carry a
  `service.name` path, g1's senders all sending a non-empty string;
- a **derived** row is allowed if it is an index and stays inside R2: the
  per-trace table (1.46 B/span), the tag-name catalog (48 rows) and the
  tag-value catalog (304,070 rows, 0.846 B/span — one row per distinct
  `(scope, key, value, type)`, which `docs/api.md` §4.3 requires to exist; each
  row carries the latest start of a span carrying it, and expires at the end of
  that UTC day plus the retention, issue #496).

## 5. The data, stated as parameters

Corpus **g1** — `measure/gen_corpus.py`, seed 20260922, which emits both the
OTLP/JSON request bodies and the storage rows from one seeded stream, so both
stores receive the same spans.

| parameter | g1 | what it stands for |
|---|---:|---|
| spans | 2,000,064 | three hours of one shop-like system |
| traces | 70,413 | 28.4 spans per trace on average |
| spans in the largest trace | 1,000 | 60% of traces are 3–10 spans, 1% are 200–1,000 |
| services | 24, 4 pods each | 68 distinct resources |
| span attributes per span | 5.45 | HTTP, gRPC, database, messaging and business keys |
| resource attributes per span | 15 | including `k8s.pod.name`, `cloud.availability_zone` |
| distinct values of the widest key | 50,000 (`app.user.id`) | a high-cardinality attribute |
| attribute types present | string, int, double, bool, string array | every OTLP scalar kind; bytes and key-value lists are covered by `sql-schema.md` §3.3 |
| events | 70,716 | exception events carry a 25-frame stack trace |
| links | 1,963 | a consumer span linking a producer in another trace |
| error spans | 13,436 (0.67%) | `status = error` |
| clock skew | ±20 ms per service instance | children may start before their parent |
| retried pushes | 40 bodies, 19,669 spans (`dup_bodies`, `dup_spans` in `results/corpus-summary.json`) | the same bytes sent twice. A store that keeps both copies ends up with 2,019,733 spans where this design has 2,000,064; `measure/run_all.sh` requires the reference to report exactly that number before it measures anything, so a reference that still holds an earlier run's spans stops the run instead of being compared |
| OTLP bytes | 1,239,967,396 | 4,073 request bodies |

Two shapes the corpus contains on purpose, because they break naive designs: a
1,000-span trace, and traces whose spans arrive in several bodies, one per
service, minutes apart — so a trace is never whole in one insert.

## 6. The queries, and the answers they must give

### 6.1 The worked fixture — literal data, literal answers

`measure/fixture/make_fixture.py` writes three traces, nine spans, six request
bodies, one of which is **sent twice**.

```
trace 1 (…1111)                                   trace 2 (…2222)   trace 3 (…3333)
  …0001 frontend  GET /cart      SERVER  error      …0007 frontend    …0008 accounting  CONSUMER  2 s
    http.request.method="GET"  (string)               GET /health       link -> trace 1, span …0005
    http.response.status_code=500  (int)               status 200       …0009 accounting  SELECT ledger
    app.user.id="u-1"          app.cache.hit=false
    …0002 frontend  checkout.Create  CLIENT
      …0003 checkout  checkout.Create  SERVER
        app.items.count=3 (int)  app.discount.ratio=0.25 (double)  app.tags=["gold","eu"]
        …0004 checkout  payment.Charge  CLIENT
          …0005 payment  payment.Charge  SERVER  error
            event "exception": exception.type="java.lang.IllegalStateException"
            …0006 payment  SELECT ledger  CLIENT
              db.system.name="postgresql"   http.response.status_code="200"  (STRING, not int)
```

Answers from both stores (`measure/fixture/fixture_answers.py`,
`results/fixture-answers.tsv`, measured before issue #493 moved F19 to the
reference's answer). The one marked differs, and it is the correct answer:

| # | query | the answer (span ids) | the reference |
|---|---|---|---|
| F1 | `{}` | all nine spans, newest trace first | same |
| F2 | `{ resource.service.name = "payment" }` | `…0005, …0006` | same |
| F3 | `{ status = error }` | `…0001, …0005` | same |
| F4 | `{ span.http.response.status_code >= 500 }` | `…0001` — the int 500; **not** `…0006`, whose value is the string `"200"` | same |
| F5 | `{ span.http.response.status_code = "200" }` | `…0006` | same |
| F6 | `{ span.app.discount.ratio > 0.2 }` | `…0003` | same |
| F7 | `{ span.app.tags = "gold" }` (array membership) | `…0003` | same |
| F8 | `{ span.app.cache.hit = false }` | `…0001` | same |
| F9 | `{ duration > 1s }` | `…0008` | same |
| F10 | `{ event.exception.type = "java.lang.IllegalStateException" }` | `…0005` | same |
| F11 | `{ link:traceID = "111…1" }` | `…0008` | same |
| F12 | `{ …frontend } >> { …payment && status = error }` | `…0005` | same |
| F13 | `{ …checkout } > { …payment }` | `…0005` | same |
| F14 | `{ name = "SELECT ledger" }` | `…0006, …0009` | same |
| F15 | `{ rootServiceName = "accounting" }` | `…0008, …0009` | same |
| F16 | `{ traceDuration > 1s }` | `…0008, …0009` | same |
| F17 | `{ .app.user.id = "u-1" }` (unscoped) | `…0001` | same |
| F18 | `{ resource.k8s.pod.name = "payment-a" }` | `…0005, …0006` | same |
| F19 | `{ span.http.response.status_code != 200 }` | `…0001` — the int 500; not the string `"200"` of `…0006`, nor a span lacking the key | same |
| F20 | `{ kind = consumer }` | `…0008` | same |
| F21 | `{} \| count_over_time()` over the window | **9** | **11** |
| B1 | a span whose timestamp is exactly `start` | returned (**1**) | start is inclusive |
| B2 | a span whose timestamp is exactly `end` | not returned (**0**) | end is exclusive |
| B3 | the same span, window one nanosecond wider | returned (**1**) | — |

- **F21, the retried push.** The body carrying `…0001` and `…0002` was sent
  twice; the reference stores and counts both copies, so a panel reads 11 where
  9 were sent. This design stores the span once (the repeat collapses on the
  sorting key) and every read carries `final = 1`. At corpus scale: the
  reference counts 113,201 `checkout` spans against the corpus's 112,701, and
  the 40 retried bodies hold exactly 500 `checkout` spans.
### 6.2 Answers must equal the corpus, not the other store

`measure/agreement.py` counts, for eighteen filters, what each store reports;
`measure/ground_truth.py` counts the same eighteen in the corpus file. **This
design equals the corpus on all eighteen** (`results/g1-agreement.tsv`), including
`{ checkout } > { payment }` at 8,596 and the descendant query at 178. The
reference is higher on every ordinary filter by its retried copies and lower on
the two structural counts (7,905 and 168 in this run, 7,855 and 166 in the
first); its own search returns those traces when asked for them directly, so the
cause was not established and is recorded as unexplained.

### 6.3 The benchmark

**The definition.** One corpus g1, generated at the run's own time
(`measure/gen_corpus.py`, 2,000,000 spans asked), into both stores from the same
bodies, on one CI runner (the `traceql-reference-bench` workflow): ClickHouse and
the reference each in a container limited to `--cpus 4 --memory 6g`, PulsusDB a
release build beside them, both read over their shipped HTTP routes. Each query
runs once unmeasured on each store, then five times on each, the two stores
**alternating** which goes first; the median per store is reported
(`measure/http_bench.py`, `paired`). The trace fetch does the same 21 times each
(`measure/fetch_compare.py`), because the reference's fetch time varies between
sessions. A shape any of whose calls is not a `200` fails the run. The
requirement is warm to warm; no cold figure is measured. **The two trace-by-id
rows are recorded, not compared**: the reference ran here on local disk, which
is not its production storage, and the owner has accepted PulsusDB's fetch
latency, so neither median passes or fails the run.

**The rule.** Warm median below the reference's for every shape except the two
trace-by-id rows, which are recorded and not compared (above), and except searches
whose filter matches a large share of the window, where the reference returns
the first twenty traces it finds and stops while this design returns the twenty
**newest** — a stricter answer, and the one `docs/api.md` §4.2 requires.

The run of 2026-10-21 (12:01 UTC) on 9c42c43e, `measure/bench/` (`verdict.tsv`,
and `run.txt` for the corpus, the two traces and the runner):

| shape | PulsusDB, warm median | the reference, warm median | state |
|---|---:|---:|---|
| trace by id, 20 spans (interleaved, 21 reps) | 38 ms | 23 ms | recorded² |
| trace by id, 1,000 spans, the corpus's largest (interleaved, 21 reps) | 80 ms | 35 ms | recorded² |
| `{ } \| rate() by (resource.service.name)` | 332.7 ms | 359.6 ms | below |
| `quantile_over_time(duration, …) by (span.http.route)` | 141.6 ms | 279.4 ms | below |
| `{ status = error } \| count_over_time() by (…service.name)` | 28.9 ms | 90.9 ms | below |
| `histogram_over_time(duration)` | 178.5 ms | 227.7 ms | below |
| instant `avg_over_time(duration) by (name)` | 127.0 ms | 289.0 ms | below |
| `{ } \| rate() by (resource.k8s.pod.name)` | 372.9 ms | 593.9 ms | below |
| tag names, span scope | 4.7 ms | 5.6 ms | below |
| tag values for one key | 6.1 ms | 773.7 ms | below |
| tag values narrowed by a query | 18.2 ms | 47.1 ms | below |
| `{ span.app.user.id = "u-10013" }` | 59.3 ms | 184.7 ms | below |
| `{ rootServiceName = … && traceDuration > 2s }` | 97.6 ms | 35.3 ms | exempt¹ |
| `\| compare({ status = error })` | 1,232.5 ms | 1,746.0 ms | below |
| the service graph | 468.1 ms | no endpoint | no counterpart |

11 compared, every one below; 2 recorded; 1 exempt; 1 with no counterpart; 0 refused.

¹ A search, so it falls in the exempt class: the reference stops at the first twenty traces.
² Recorded, not compared: the reference ran on local disk, not its production
storage, and the owner accepted the fetch's latency.

In the design run of 2026-09-23, carried forward: **Why the tag catalogs
exist**, in the same units: answering the same two questions by scanning the span table costs **392 ms** for the span-scope names
(`t01`) and **44 ms** for one key's values (`t02`), against 2 ms from the
catalogs. Those two statements are in the suite for that comparison, not as the
design's tag path.

In the design run of 2026-09-23, carried forward: **The exempt class, measured** (`results/comparison.tsv`,
`results/g1-new-design-sliced.tsv`, by `measure/search_sliced.py`, a loop that
continues past an empty slice): `{}` 62 ms whole-window, **34 ms** sliced in 2
statements, against the reference's 9 ms; a service search 36/31 against 10;
`status_code >= 500` 47/32 against 19; `select()` 36/32 against 12. The rare
point filter `{ span.app.user.id = "u-10013" }` is 44 ms whole-window and 116 ms
sliced over 6 statements. The rule PulsusDB applies is
`server-implementation.md` §3.5's. g1's corpus window has no span in its newest
five minutes (`measure/gen_corpus.py:249` places no trace start in the last
600 s), so under that rule every sliceable g1 search reads one empty slice, then
the window.

In the design run of 2026-09-23, carried forward: The reference's own answer to `{}` is not the newest twenty, and is not the same
answer twice: in three consecutive calls it returned **none** of the corpus's
newest twenty traces, and the twenty it did return ranked 52,635th to 68,876th
by recency in the first call, 16,583rd to 51,614th in the second, and
52,635th to 68,876th in the third (`measure/broad_search_check.py`,
`results/g1-broad-search-check.tsv`). That is what the exception buys: this
design returns the twenty newest, every time.

**Bytes returned**, in this run: a search 2,088–15,757 bytes here against
4,122–34,770 from the reference; a 180-step metrics query 142,598–670,268 against 143,329–675,076.

### 6.4 The whole corpus, not a selection

The benchmark set below is chosen for cost. **Correctness is answered over the
repository's own corpus instead**: all 188 queries of
`crates/pulsus-traceql/tests/corpus/` are catalogued in
`docs/TraceQL/query-catalogue.md`.

| | |
|---|---:|
| the parser and the validator accept | 141 |
| of those, the API refuses at plan time (`400`) | **2** |
| the API serves | **139** |
| whose route statement's answer equals the independent check | **139** |
| whose membership answer equals the independent check | **139** |
| the parser or the validator refuses (`400`) | 47 |

The two the planner refuses are
`{ duration > 100 }` and `{ .a = 1 } \| { .b = 2 } && { .c = 3 }`; the storage
answers both, and the refusals are the shipped planner's, which this design
does not change. The counts are #649's run of `measure/catalogue.sh`, which serves `{ .a = 1 } \| by(.b + .c)`. `docs/TraceQL/query-catalogue.md` names each with its refusal
site.

**The catalogue fixture is built so that a wrong statement gives a different
answer from a right one, and that is checked rather than claimed.**
`measure/perturbations.tsv` lists one rule per row — a status code, the scope
order an unscoped read uses, the climb's depth bound, the child relation, the
spanset cap, the log2 bucket, `compare()`'s type key, the exemplar's choice,
and so on. `measure/perturb_check.py` changes each one **on one side only**, in
a scratch copy, runs the whole catalogue against it, and requires the comparison
to go red. `results/perturbations.tsv` is the run.

Two things fall out of it, and neither is visible from an agreement count:

- **the two sides are independent.** A rule changed in the renderer and the same
  rule changed in the interpreter each produce a disagreement, because the only
  thing the two share is the parser.
- **the rules the corpus cannot tell apart are named.** A row marked
  `not_discriminated` is a rule no corpus query exercises on any fixture — for
  example `topk` against `bottomk`, which the corpus asks for only where the
  fixture has one series. Those rows are listed in
  `docs/TraceQL/query-catalogue.md` with the reason, rather than counted as
  passing.

Five of the fixture's eight traces exist for the same purpose: a chain
alternating the two sides of a structural operator, a sibling pair under a
parent of neither side, a descendant three links below its nearest matching
ancestor, a span whose parent is not stored, a two-span cycle, a resource
carrying a key its own span carries with a different value, and an orphan that
starts before its trace's root. Adding the first set
moved three catalogue answers — a pipeline stage after a structural operator
was dropped and a sibling union re-added its own hit, both defects, and the root
test missed the orphan and the cycle, which is the reference's rule (#594 part 2).
`measure/fixture/make_edge_fixture.py` carries the same shapes at corpus scale
for the generated statements, with 28 expected answers written down in
`measure/edge_checks.sh`.

### 6.5 The query set

Search: `{}`; a service; a service and `status = error`; an integer attribute
`>= 500`; `duration > 2s && kind = server`; a database attribute with a span
name; a regex on a route; a high-cardinality equality; a descendant relation; a
child relation; an event attribute; `select()` across scopes; `| count() > 5`;
two trace-level intrinsics; an unscoped attribute with a resource attribute;
arithmetic on two attributes; a field-against-field comparison; an aggregate
over a projected value; an intrinsic against an attribute; `| by()` on an
attribute; `span:childCount`; nested-set depth.
Tags: names by scope (catalog); values for one key (catalog); values narrowed by
a query; values for the `name` intrinsic (window-bounded).
Metrics: `rate() by` service; `quantile_over_time … by` a span attribute;
`count_over_time() by` service over errors; `histogram_over_time(duration)`; an
instant `avg_over_time by (name)`; `rate() by` a resource attribute; exemplars;
`topk`; `compare()`.
Fetch: a 20-span and a 1,000-span trace. Service graph: the whole window.

## 7. The API surface this design covers

From `crates/pulsus-server/src/traces_api/mod.rs` (native and compat routers) and
the reference's `pkg/api/http.go:69-86` @ grafana/tempo v3.0.2 (`0c4b926d`).

| route | what it answers | covered by |
|---|---|---|
| `GET /api/traces/v1/trace/{id}` (+ `/json`, compat `/api/traces/{id}`, `/tempo/api/traces/{id}`) | the whole trace as OTLP | `sql-schema.md` §5.4 |
| `GET /api/v2/traces/{id}` (compat) | the same, v2 envelope | the same statement |
| `GET /api/traces/v1/search` (compat `/api/search`) | TraceQL search: every accepted filter, pipeline and structural form | `sql-schema.md` §5.2–5.3, `server-implementation.md` §3.2–3.4 |
| `GET /api/traces/v1/tags`, `/api/v2/search/tags` | tag names by scope | `sql-schema.md` §5.5 |
| `GET /api/traces/v1/tag/{tag}/values`, `/api/v2/search/tag/{tag}/values` | tag values, narrowed or not, and the static vocabularies | `sql-schema.md` §5.5 |
| `GET /api/traces/v1/metrics/query_range`, `/api/traces/v1/metrics/query` (+ compat) | TraceQL metrics, with exemplars, `topk`/`bottomk` and `compare()` | `sql-schema.md` §5.6 |
| `GET /api/traces/v1/service_graph` | the PulsusDB-native service graph | `sql-schema.md` §5.7 |
| `GET /api/echo` (compat) | a constant; no storage | unchanged |
| `POST /v1/traces`; `POST /api/v2/spans`, `/tempo/spans` (compat) | ingest | `server-implementation.md` §2 |

The reference additionally serves `/api/mcp`, `/api/status/buildinfo`,
`/status/usage-stats` and a gRPC streaming search; PulsusDB does not serve the
first three from trace storage, and the streaming service is out of scope here,
as it is today.

## 8. Test cases

**75 cases**: 6 schema and storage plus 2 retention (§8.1), 8 window
(§8.2), 4 statement-count and pushdown plus 24 compiler constructs (§8.3), 9 tag
(§8.4), 7 write path (§8.5), 5 protection (§8.6), and 10 corpus-scale (§8.7), the
last two of those being the whole corpus catalogue. The count is the number of
`T-` rows in this section, and every id is distinct.

The coder writes them first and runs them against the unchanged tree, with empty
stubs where a type or function does not exist yet, so that a case which is meant
to fail fails on an assertion rather than on a compile error. **Each case is one
of two kinds**, and the kind says what that first run must show:

| kind | on the unchanged tree | why it is here |
|---|---|---|
| **new** (58 cases) | **fails**, on an assertion | it asserts behaviour this change introduces |
| **guard** (17 cases) | **passes**, and must still pass afterwards | it asserts behaviour that is staying exactly as it is, so that the change cannot move it by accident |

The 17 guards are `T-B6`, `T-B8`, `T-A15`, `T-T1`, `T-T2`, `T-T4`, `T-T5`,
`T-T7`, `T-T8`, `T-C3`, `T-C4`, `T-C9`, `T-X1`, `T-X2`, `T-X3`, `T-X4` and
`T-X5`. Every other case is new. `T-B5` is **not** a guard even though part of
it is: it compiles five reads and asserts one window form for all of them, and
the graph and metrics windows already have that form while the search one does
not, so the case fails as a whole. Its row says which two are the regression
half.

`T-B8` is a guard rather than a new case because `compare()`'s selection window
does not move (§4.1), and `T-B7` is owned by **#598** with the read it asserts.
Neither changes the 75-case total or the 8-window count above: one changes kind
and one changes owning task.

**The first run settles this, not this document.** The coder pastes the run
against the unchanged tree. A `new` case that passes, or a `guard` case that
fails, is a defect in this table: the coder reports that row and the table is
corrected. No test is rewritten to make the split come out right.

Files
follow the tree's homes: schema tests in `crates/pulsus-schema/tests/live_traces_v2.rs`,
write-path tests in `crates/pulsus-write/tests/trace_rows_v2.rs`, compiler tests
in `crates/pulsus-read/tests/traces_compile_v2.rs`, live query tests in
`crates/pulsus-read/tests/traces_query_v2_live.rs`, API tests in
`crates/pulsus-server/tests/traces_api_v2_live.rs`. Every case gives one literal
input and one expected result; none of them leaves a choice to the coder.

### 8.1 Schema and storage

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-S1` | apply the schema | the set of columns whose type holds attribute values, from `system.columns`, **over all six write-path tables** | exactly **sixteen**: `spans.attrs`, `.scope_attrs`, `.attrs_other`, `.scope_attrs_other`, the `attrs` inside `spans.events` and `spans.links`, `resources.attrs`, `.attrs_other`, `tag_values.value`, and the seven `trace_landing` columns of the same kinds — `.attrs`, `.scope_attrs`, `.attrs_other`, `.scope_attrs_other`, `.events`, `.links`, `.tag_value`. **`resources.entity_refs` and `trace_landing.entity_refs` are deliberately not in the set**: an `EntityRef` carries attribute **keys**, which must exist in the resource's own attributes, and no attribute value — entity references are a separate field category, stored in their own column and covered by the resource identity | `trace_attrs_idx.val`, `trace_spans.payload` and `trace_spans.attr_val` also hold them |
| `T-S2` | ingest three spans whose resources carry `service.name` as `"checkout"`, as `""` and as `IntValue(7)` | `countIf` over `resources` for a `service%2Ename` path, its stored type, and `spans.service` | **0** resource rows for the non-empty string; the **typed stored value** for the other two — an empty `String` path and an `Int64` path — and `spans.service` carrying `checkout`, `""` and `7`. The two string arms produce the `(resource, service.name)` name row and a `string` value row (#598 part 1); the catalog rows of any other arm are not specified | the resource JSON carries it until the writer strips it |
| `T-S3` | load corpus g1 | total bytes / 2,000,064, and non-span bytes / span bytes, **over the five retained tables and not `trace_landing`** — that table has its own per-row ceiling, which `crates/pulsus-schema/tests/live_traces_v2.rs` holds | ≤ 45 B/span and ≤ 10% (measured 42.465 and 6.570%) | today 754.44 B/span |
| `T-S4` | load corpus g1 | `sum(data_uncompressed_bytes)/sum(data_compressed_bytes)` on `spans`, **and the amended column list from `system.columns` in the same step**, so the figure cannot be taken over a `spans` that is missing issue #587's columns | ≥ 6 (measured **6.405**), and `end_ns UInt64`, `scope_attrs_other String`, `status_code Int32` present | today 4.53 |
| `T-S5` | apply the schema | `system.columns.compression_codec` for every column of `spans`, `traces`, `resources`, `tag_names` and `tag_values` — **51** columns, issue #587 having added four to `spans`, two to `traces` and one to `resources`, and issue #589 one to `spans` | none empty | fifteen are empty in the form the design was measured over (`measure/schema.sql`): `resources.day`, `.resource_id`, `.service`, `.attrs`, `.attrs_other`, `.dropped_attrs`, `.schema_url`, `.entity_refs`, `tag_names.scope`, `.key`, `tag_values.scope`, `.key`, `.value`, `.val_type` and `traces.day` |
| `T-S5b` | apply the schema | `system.columns.compression_codec` per column of those same five tables, ordered by table and declaration position | the declared codec of each, in the server's own spelling: `CODEC(ZSTD(1))` on 47, `CODEC(Delta(8), ZSTD(1))` on `spans.start_ns`, `spans.end_ns` and `traces.last_start_ns`, and `CODEC(T64, ZSTD(1))` on `spans.duration_ns` | the same fifteen report the empty string |
| `T-S6` | apply the schema twice to one database | the second application, and the columns after it | it fails at the first materialized view, and no column moved: the file holds only `CREATE` statements, and `schema/schema.sh` drops the database before applying it | the migration set is new |
| `T-R1` | load two days, `ALTER TABLE spans DROP PARTITION` the older | elapsed, `system.mutations`, `system.merges`, remaining rows | the day is gone, 0 mutations, 0 merges, the other day intact (measured 0.068 s for 2,000,064 spans) | the table does not exist |
| `T-R2` | a span on 2106-02-06 | the rendered TTL expression | the clamped form, no overflow past 2106-02-06 | new DDL |
| `T-R3` | apply the schema with a retention of one day; every second of 2026-10-01 .. 2026-10-07, and one block per minute of 2026-10-04 whose latest span is up to three days later | `(min, max, count)` of the resource row's TTL minus its span's, and of the per-trace row's TTL minus its latest span's, in seconds, from the stored TTL expressions | `(1,86400,604800)` and `(60,86400,6220800)`: the per-trace row is due at the end of its latest span's UTC day (issue #496) | `(-86399,0,604800)` and `(-345480,0,6220800)` |
| `T-R4` | a retention of one day; `Y` = yesterday's UTC midnight; one landing block: span `a1` of `aa` at `Y + 1 day - 1 ns`, `b1` of `bb` at `Y - 1 ns`, `c1` and `c2` of `cc` at `Y - 12 h` and `Y + 1 day - 2 ns`, resource rows 101 and 103 under `Y`'s day and 102 and 103 under the day before, each with `k = "r"`; wait until no part is wholly past its TTL | the fetch of `aa`, `cc` and `bb`; the resource rows read without `FINAL`; `{ resource.k = "r" }` over `[Y - 1 day, now + 1 s)` | `a1` with 101, `c2` with 103, `bb` empty; `(101, Y)` and `(103, Y)`; `a1` and `c2` | every fetch empty, no resource row, no match |

### 8.2 The window rule

Every case here uses one fixture, `B`, so the coder writes it once: four spans
in one trace `b0000000000000000000000000000001`, service `checkout`, in the UTC
day 2026-09-22.

| span | id | start (ns) | what it is for |
|---|---|---|---|
| b1 | `…0001` | `1790094846486853636` | the search boundary, both ends |
| b2 | `…0002` | `1790121599999999999` | `23:59:59.999999999`, the last nanosecond of the day |
| b3 | `…0003` | `1790035230000000000` | `00:00:30`, before the tag-value window opens |
| b4 | `…0004` | `1790038800000000000` | `01:00:00`, inside it |

b3 carries `span.http.route = "/only-before"`, b4 carries
`span.http.route = "/inside"`, and both carry `span.tenant = "t1"`.

A `start` or `end` whose magnitude is at least 1e12 is read as nanoseconds and
anything smaller as seconds (`crates/pulsus-server/src/traces_api/params.rs:229-249`),
which is why some requests below carry nanoseconds and some seconds.

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-B1` | fixture B | `GET /api/search?q={}&start=1790094846486853636&end=1790094846486853637` (nanoseconds) | b1 is returned | the search window renders `ts > start`, so a span at exactly `start` is dropped |
| `T-B2` | fixture B | the same search with `start=1790094846486853635&end=1790094846486853636` | b1 is **not** returned | the search window renders `ts <= end`, so a span at exactly `end` is returned |
| `T-B3` | fixture B | search `start=1790121599999999999&end=1790121600000000000` (to the next midnight) | b2 is returned, and the statement's `WHERE` carries `day >= toDate(…1790121599999999999…) AND day <= toDate(…1790121600000000000 - 1…)`, both resolving to `2026-09-22` | the day bound is rendered from `end` rather than from the last included nanosecond, so it reads `2026-09-23` as well |
| `T-B4` | any search window | the emitted SQL text | contains `intDiv(start_ns, 300000000000) BETWEEN 5966982 AND 5966982` for the `T-B1` window — the bucket bound rendered from `start` and from `end - 1` | the compiler emits no bucket bound at all, so the sort key's leading column cannot prune |
| `T-B5` | compile one search, one trace fetch, one tag-value read, one metrics range query and one service-graph request | every time clause in the emitted SQL | all of the form `start_ns >= <s> AND start_ns < <e>` | search and the store-backed tag read use other conventions. **This case is a regression case for the graph and the metrics window**: both are already half-open (`graph_sql.rs:65-67`, `metrics_sql.rs:86-114`), so those two assertions pass before the change and must keep passing after it |
| `T-B6` | fixture B, plus a client span at `1790094846486853630` in service `gw` whose child server span is b1 | `GET /api/traces/v1/service_graph?start=1790094846486853630&end=1790094846486853636` | the `gw → checkout` edge is **absent**, because b1 starts at exactly `end` | **guard**: passes today — the graph window is already `[start, end)` (`crates/pulsus-read/src/traces/graph_sql.rs:65-67`, `WindowSql::start_closed_end_open`). It is here so that making the four conventions one does not quietly widen the graph |
| `T-B7` | fixture B | `GET /api/v2/search/tag/span.http.route/values?q={span.tenant="t1"}&start=1790038800&end=1790121600` (seconds, so the window opens at `01:00:00`) | the values are exactly `["/inside"]`: `/only-before` is **not** returned | the store-backed read is widened to every UTC day the window touches, so b3's value comes back although b3 is an hour before the window opens. **Made to pass at #598**, with the read it asserts |
| `T-B8` | fixture B | two requests. **(a)** `GET /api/metrics/query_range?q={span.tenant="t1"} \| compare({span.http.route="/inside"}, 10, 1790035230000000000, 1790038800000000000)&start=1790035200&end=1790121600&step=3600s` — b4 at exactly the `end` argument; **(b)** the same with `compare({span.http.route="/inside"}, 10, 1790038800000000000, 1790121600000000000)` — b4 at exactly the `start` argument | **(a)** b4 counts in the **selection**: the series `__meta_type="selection"` carries `span.http.route="/inside"` with 1 and the `baseline` side does not. **(b)** it counts in the **baseline** and not in the selection | **guard**: passes today, both halves, and must still pass — `compare()`'s selection window is the reference's `(start, end]` and does not move (§4.1). Pinning both ends is what a half-conversion fails: `>=` on the start with `<=` left on the end keeps (a) green and breaks (b) |

### 8.3 The compiler

Statement counts and pushdown:

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-Q1` | every request in `measure/api_requests.tsv` — one line per statement in `measure/sql/`, with its method, path, literal query string and the count it may issue. 60 of the 65 statements name a route, and one further row is a request with no statement of its own (the unscoped tag-value read, which is §3.5's third case); the five without a route say in that file why — two are cost comparisons of the same query, and three are the numbering the query path does not run. **What makes the count observable at all** (issue #587): a server-issued statement had no `query_id` a caller could predict. The fetch routes now mint one 32-hex prefix per request, stamp every statement they issue with `<prefix>-<n>` counting from 1 at the read path's single choke point, and return the prefix in an `X-Pulsus-Query-Id` response header — so the case READS the prefix and then reads that request's own rows | rows in `system.query_log` whose `query_id` carries the request's prefix | the `statements` column of that file: 1 for every request but the four of `server-implementation.md` §3.5 | today 2.2–3,685.5 per request |
| `T-Q2` | `{ status = error }` over 2,000,064 spans | rows the reader receives from ClickHouse | ≤ `limit` rows | today hydrates 32 traces per batch and evaluates spans in Rust |
| `T-Q2b` | `{ resource.service.name = "checkout" && nestedSetLeft > 5 }` over the same corpus | the statements issued, and the rows returned | one statement, at most `limit` rows (`settled_statements`, as `T-Q2`) | the numbering is new |
| `T-Q3` | each benchmark shape | response bytes, and for a fetch `sum(byteSize(*))` over that trace's `spans` rows **plus** its distinct `resources` rows, both with `final = 1`. **Two steps on the numerator** (issue #587): the statement's text is read out of `system.query_log` for the request's own stamped id, its **absence of a `FORMAT` token** is asserted — the driver sends the format as a URL parameter, so a change that started appending one would silently change the quantity measured — and ` FORMAT RowBinary` is appended before the body is measured | within R6. **The two recorded fetch ratios are withdrawn** with the statement they priced; `measure/run_all.sh` re-measures them | no statement to measure |

One case per accepted construct. Each names the query, the fixture and the
answer; `measure/sql/<file>.sql` is the statement it must compile to.

| case | query (on the fixture of §6.1) | expected | statement |
|---|---|---|---|
| `T-A1` | `{ span.http.response.status_code != 200 }` | `…0001` | every typed read wrapped in `coalesce(…, false)` |
| `T-A2` | `{ span.http.response.status_code >= 500 }`, `{ … = "200" }`, `{ … = 200 }` | `…0001`; `…0006`; none | `s04` |
| `T-A3` | a span with `a.b = 1` and another with a nested `a: {b: 1}`; `{ span.a.b = 1 }` | only the dotted one | path escaping |
| `T-A4` | an attribute literally named `a%2Eb` | stored path `a%252Eb`; the key read back is `a%2Eb` | the `%`-first escape |
| `T-A5` | one span carrying `k="first"` and `k="second"` | stored value `first`; the insert succeeds | ClickHouse refuses a duplicate JSON path |
| `T-A6` | attributes `+Inf`, `-Inf`, `NaN`; `{ .k > 500 }` | stored as `Float64`; `+Inf` matches | text JSON cannot parse them |
| `T-A7` | the fixture of §6.1, whose span `…0003` is the only one carrying two numeric attributes (`span.app.items.count` = int 3, `span.app.discount.ratio` = double 0.25): `{ span.app.items.count + span.app.discount.ratio > 3 }`, and the field-against-field `{ span.app.items.count > span.app.discount.ratio }` | the span ids each returns, and the statement count | each returns exactly **`…0003`** — 3 + 0.25 is 3.25, and 3 > 0.25 — and each is **one** statement. Every other span lacks one or both keys, and each typed read sits inside `coalesce(…, false)`, so it is false rather than null (measured on that fixture) | `c01`, `c02` |
| `T-A8` | `GET /api/traces/v1/search?q={ resource.service.name = "checkout" } \| by(span.rpc.method)` — a **search** pipeline, which serves attribute group keys today (`crates/pulsus-read/src/traces/search_plan.rs:2014-2024` and `:2360`) | one spanset per **distinct (value, stored type) pair**, groups in first-appearance order, a span lacking the key in the one `nil` group, as `docs/api.md` §4.2 and today's engine place it, and one statement in `system.query_log` | the groups of `measure/sql/c05_by_attribute.sql` on g1, and `statements = 1`. The type is part of the group because `docs/api.md` §4.2 renders an attribute by-key in the arm the sender stored it as, so an integer `1` and a double `1.0` carry the same label and are two groups: the catalogue fixture has that pair on one trace and the statement answers `('1', 'int')` and `('1', 'double')` (`by_attribute_types` in `measure/catalogue-extra.tsv`). **Grouping inside a metrics query is a different surface, served since #596 part 2** — that is `T-A15` |
| `T-A9` | the fifteen structural forms with `A = { resource.service.name = "checkout" }`, `B = { resource.service.name = "payment" }` | `>`: `…0005`; `!>`: `…0006`; `&>`: `…0004, …0005`; `<`: none; `!<`: `…0005, …0006`; `&<`: none; `~`: none; `!~`: `…0005, …0006`; `&~`: none; `>>`: `…0005, …0006`; `!>>`: none; `&>>`: `…0003, …0004, …0005, …0006`; `<<`: none; `!<<`: `…0005, …0006`; `&<<`: none | `st01`–`st15`; the answers are produced by `measure/fixture/structural_answers.py` and committed at `results/fixture-structural.tsv`. **This fixture does not separate the three union partner rules** — its answers are the same under a wrong rule and a right one — which is what `T-A9b` is for |
| `T-A9b` | fixture E's `ee06…`: `P → A2 → B1 → A1` beside `P → P2 → {A3, B2}`, with A = `resource.service.name = "frontend"` and B = `resource.service.name = "payment" && status = error` | the spans each union form returns | `&>` → `A2, B1`; `&<` → `A1, B1`; `&~` → `A3, B2`; and the three plain forms → `B1`, `B1`, `B2` | one partner expression for all three relations answered `A1, A2, B1`, `A1, A2, B1` and `B2` — measured, and the reason `measure/edge_checks.sh` exists |
| `T-A10` | fixture E's two chains, which sit either side of the bound: `ee03…` is 65 spans, so its leaf is exactly `PULSUS_TRACEQL_MAX_DEPTH` = 64 parent links below the root; `ee04…` is 66 spans, one link further. The root matches A, the leaf matches B; `{A} >> {B}` | which leaf matches, and the overflow row | `ee03`'s leaf **matches** with `unresolved = 0` for it; `ee04`'s leaf does **not** match and the statement's `overflow` row carries a non-zero `unresolved`, which the route turns into **`422 query_too_broad`** — never a `200` with an empty spanset | `measure/edge_checks.sh` checks `st10_descendant_plain` and its overflow count; the previous statement followed 65 links and matched `ee04` too |
| `T-A11` | fixture E's `ee05…`: two spans that are each other's parent, one matching A and one matching B; `{A} >> {B}` | termination, and the overflow row | the statement terminates, and the `overflow` row carries `unresolved > 0`. **And with nothing else in the database it still does**: `edge_checks.sh` loads the over-bound chain alone into its own database and asserts 0 match rows and `unresolved = 1`, because a count carried as a column of the matches disappears with the last match — measured, the previous statement returned no rows at all there | `measure/edge_checks.sh`, checks `deep_no_match` and `deep_overflow` |
| `T-A12` | `{ } \| rate() by (resource.service.name)` with exemplars | one exemplar per bucket per series, each naming a `(trace:id, span:id)` that exists | `c09` |
| `T-A13` | the fixture of §6.1, whose nine spans are three `frontend`, two `checkout`, two `payment` and two `accounting`: `GET /api/metrics/query_range?q={ } \| count_over_time() by (resource.service.name) \| topk(3)&start=<fixture start, seconds>&end=<start + 10>&step=60s` | which series carry a sample at each timestamp, and its value — every timestamp asserted, the empty one before the fixture's included | at the fixture's timestamp exactly three: `frontend` **3**, `accounting` **2**, `checkout` **2**. `payment` also has 2 and is **absent** — the three largest values at that timestamp are chosen in ClickHouse and the tie at 2 is broken by the label ascending. At the empty timestamp every service counts `0`, and the three kept are `accounting`, `checkout` and `frontend`, by label. The same query with `bottomk(3)` returns `accounting`, `checkout` and `payment` at the fixture's timestamp, and drops `frontend`: that pair is what tells the two orders apart, and a single-series fixture cannot (measured on that fixture); at the empty timestamp it keeps `accounting`, `checkout` and `frontend`, each `0` (issue #596 part 1: ranking is per timestamp, empty buckets included). `count_over_time()` rather than `rate()` so the expected values are counts and not a per-second division by the step | `c10` |
| `T-A14` | fixture E — `measure/fixture/make_edge_fixture.py`, whose trace `ee07…` is one resource `k8s.pod.name = "pod-x"` under one selection span and two baseline spans — and the statement `measure/sql/c08_compare.sql` for `{ resource.service.name = "payment" } \| compare({ status = error })` | the selection and baseline counts of five rows, and the key set | `resource k8s.pod.name=pod-x` → **1 / 2** (a resource shared across the two sides is counted per span, not per resource: the previous statement answered 1 / 0); `intrinsic statusMessage=boom` → 1 / 0; `intrinsic kind=server` → 6 / 2, the keyword rather than the stored code; `event name=exception` → 1 / 0; `link spanId=0000000000000009` → 1 / 0. The key set carries all five attribute scopes and the eleven intrinsics of `server-implementation.md` §3.2, and does **not** carry `span:id` | `measure/edge_checks.sh` runs exactly these five and writes `results/edge-checks.tsv`; the previous statement reported five keys in total |
| `T-A15` | one request per row of `server-implementation.md` §3.2 whose **"today"** column reads `400`. On `/api/metrics/query_range`: `{} \| rate() by(span.http.route)`, `{} \| rate() by(resource.service.name, span.http.route)`, `{} \| quantile_over_time(duration, .9) by(span.http.route)`, `{} \| histogram_over_time(duration) by(span.http.route)`, `{} \| avg_over_time(span.http.request.body.size)` — these five answer `200` since #596 part 2 (`t_a15_the_metrics_rows_answer`: on the §6.1 fixture `rate() by(span.http.route)` is three series, `/cart`, `/health` and `nil`). `{ trace:duration > 1s } \| rate()`, `{ duration > trace:duration / 2 } \| rate()`, `{ nestedSetLeft > 0 } \| rate()`, `{ nestedSetParent = 1 } \| rate()`, `{ span:childCount > 1 } \| rate()` answer `200` since #594 part 5 (`t_a15_the_seven_in_a_filter_answer`). On `/api/traces/v1/search`: `{ .a = 1 } \| { .b = 2 } > { .c = 3 }` and `{ .a = 1 } \| { .b = 2 } && { .c = 3 }` | the HTTP status and the response envelope | the ten metrics requests `200`; the two searches `400` and the §4 error envelope. **guard** for the two searches: they answer `400` — the two search stages at `crates/pulsus-read/src/traces/search_plan.rs:1949-1960` — so the case must keep passing. **The message text is not asserted** — this project matches status and envelope, never wording | the table marks them, and nothing must enable them by accident |
| `T-A16` | `{ span.app.cache.hit }` (truthiness) | only spans whose value **is** `true`; a `false` value does not match | `c16` |
| `T-A17` | `{ span.app.tags != nil }` (presence) | spans carrying the key, whatever the value | `c17` |
| `T-A18` | `{ span.app.tags = nil }` (absence) | spans not carrying the key | `c18` |
| `T-A19` | `{ resource.service.name = "checkout" } \| count() > 5 \| { status = error }` (a filter as a later pipeline element) | one statement: the aggregate becomes the first pass's `HAVING`, the later filter a predicate of the detail pass | `c19` |
| `T-A20` | `{ span:childCount > 3 }`, and `nestedSetLeft`/`nestedSetRight`/`nestedSetParent` on the fixture tree root→A→C, root→B | childCount from the parent aggregate; the numbering `root 1/8/-1`, `A 2/5/1`, `C 3/4/2`, `B 6/7/1`, and for a 1,000-span trace a maximum right of exactly 2,000 | `c06`, `c14`, `c15`, verified by `measure/nested_set_check.sh` |
| `T-A21` | `{ nestedSetParent < 0 }` | the statement text | `parent_span_id` empty, no numbering and no recursive CTE (`a_root_comparison_reads_no_numbering`) | a statement that numbered the window recursively was killed by the server's memory ceiling after 2 m 12 s |
| `T-A22` | the same query over fixture NS of `crates/pulsus-read/tests/traces_query_v2_live.rs`, which holds an orphan (`e1…05`, whose parent is not stored) with a child, a cycle beside a root (`e2`), a pure cycle (`e5`) and a root before the window (`c1`) | which spans are returned | exactly `b2:02, b2:01, e2:04, e1:01, a1:01` — the reference's rule: no orphan, no cycle member, and not `c1:02`, whose parent is stored | today's engine returned the orphan, a promoted cycle member and `c1:02` |
| `T-A23` | the numbers of the same fixture | `left/right/parent` per span | every span of a cycle or of an orphan's subtree is `0/0/0`; the rest as the reference numbers them (`t_a22_a_nested_set_number_is_the_references`) | today's engine promoted a cycle member to a root |

### 8.4 Tags

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-T1` | a span inside retention and older than the window asked for | `/tags?start&end` | the name is listed; the window is ignored | **guard**: passes today — `start`/`end` are parsed and ignored (`parse_tags_params`, `crates/pulsus-server/src/traces_api/params.rs:1001-1022`), and a windowed catalog would not list it |
| `T-T2` | a span that started `N` days or more before the request, its part not yet dropped, and no later span carrying the name | `/tags` and `/tag/{k}/values` | neither the name nor the value is listed | issue #496: the catalog reads keep `last_start_ns >= ` the retention floor (`tag_names_sql`, `crates/pulsus-read/src/traces/spans/tags.rs:88-100`), and a catalog row expires at the end of its `last_start_ns` UTC day plus `N` (`schema/schema.sql:434`) |
| `T-T3` | one key with 1,000 values | `/tag/{k}/values` with no `q` | answered from `tag_values`; the plan reads no span table | a scan is 336 ms against 1 ms |
| `T-T4` | `q={resource.service.name="cart"}` | the value list and the plan | only that service's values; reads `spans` | **guard**: passes today — `q` narrowing already reads the span store: `crates/pulsus-read/src/traces/tags_sql.rs:254-271` @ bf2c95bd (`span_name_values_sql`) puts the narrowing clauses in the `WHERE` over the span table, and `:283-313` @ bf2c95bd (`attr_values_narrowed_sql`) narrows with `(trace_id, span_id) IN (SELECT … FROM <spans> …)`. It must survive the replacement |
| `T-T5` | `k` as int 8080 in one span and string `"8080"` in another | the two entries | two entries, `int` and `string`, same text | **guard**: passes today — the shipped catalog already carries `val_type` per value (`crates/pulsus-schema/src/catalog.rs:862-870`, migration 41) |
| `T-T6` | names in and outside the window for `/tag/name/values` | the value list | only the in-window names, on the `[start, end)` rule of §4.1 | today the read is day-widened |
| `T-T7` | `/tag/status/values` | the response and the statement count | the three keywords typed `keyword`, zero statements | **guard**: passes today — the static vocabulary reads nothing, and must keep doing so. `crates/pulsus-server/src/traces_api/tags.rs:142-165` sends every intrinsic but `name` to `TagValueSource::Vocabulary`; `:234-237` answers those from `ValuesSource::Static` without asking the engine at all, which is why the statement count is zero; `crates/pulsus-server/src/traces_api/intrinsics.rs:61-63` produces the list. **The three values are `"ok"`, `"error"` and `"unset"` at `crates/pulsus-traceql/src/ast.rs:858-864`** (`StatusValue::as_str`), gathered into `INTRINSIC_STATUS_VALUES` by the `const` block at `:952-960`, which computes the list from the enum rather than transcribing it. **`keyword` is applied at `crates/pulsus-server/src/traces_api/tags_response.rs:179`**, where a `Static` answer renders every value with `KEYWORD_TYPE` (`intrinsics.rs:34`) |
| `T-T8` | 10,001 names and 1,001 values | the responses | capped at 10,000 and 1,000, `truncated: true` | **guard**: passes today — the caps are the API's and must not move with the catalogs. `crates/pulsus-read/src/traces/exec.rs:74` is `TAG_NAMES_MAX = 10_000`, read at `:1095` as `LIMIT cap + 1` and truncated with its flag at `:1112-1114`. `:79` is `TAG_VALUES_MAX = 1_000`, read the same way at `:1166`, `:1570` and `:1594`, and truncated in **both** value paths: `:1240-1241` for the span-name values and **`:1239-1240` for the attribute values**, each setting `truncated` from the pre-truncation length |
| `T-T9` | a scope attribute `otel.scope.build = "release"` | `/tags?scope=instrumentation` and `/tag/instrumentation.otel.scope.build/values` | the name and the value are listed | the catalog write must cover the fifth scope, as `measure/schema.sql` now does |

### 8.5 The write path

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-W1` | the fixture's six bodies, one sent twice, in one insert block | `count()` and `count() FINAL` | 9 and 9 | today stores 11 |
| `T-W2` | the same body in two separate inserts | `count() FINAL` before any merge | 9 | no dedup key today |
| `T-W3` | one span id with kinds 2 and 3 (a shared span) | rows after `FINAL` | 2 | `kind` must be in the sorting key |
| `T-W4` | insert the corpus into replica 1, `SYSTEM SYNC REPLICA` on replica 2 | replica 2's `part_log` fetched bytes / 2,000,064, against the active part bytes per span | within 5% — measured **34.965** fetched against **34.923** stored, 1.0012×, **both at the pre-#587 row shape**. The excess is part metadata and checksums, not a second copy of a column; a ratio near 2 would be one. The **ratio** is what this case asserts, and it is a property of the fan-out rather than of the row width | — |
| `T-W5` | 1,000 spans of one resource in one day | rows in `resources` | 1 | the writer cache is new |
| `T-W6` | break the per-trace view, then insert | the insert, the throwing view's target, and the healthy siblings | the insert fails and `traces` is empty; the siblings' counts are **recorded and asserted against nothing** — the fan-out is not a transaction, and a measurement over 300 trials found healthy siblings committing in 28, 25 and 32 of them, so an assertion that `spans` is empty would fail about a tenth of the time | matches today's behaviour and must be kept |
| `T-W7` | a span carrying every field, an event, a link, and all five value types | fetch it back and compare as an OTLP value | equal; attribute order is not significant | today compares against the payload blob |

### 8.6 Protections

Each names the literal breach and the configured bound it breaches.

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-X1` | `POST /v1/traces` carrying `N` spans, each with one string attribute whose value is 1,048,576 ASCII bytes, for `N` = 248, 249, … 264. The ceiling is `MAX_EXPANDED_BYTES` = 4 × `MAX_DECOMPRESSED_BYTES` = 268,435,456 bytes and the test is `>` (`crates/pulsus-write/src/protocols/otlp_traces.rs:135` @ d60a960d and `:287`), and the charge is the attribute's **wire** length plus the per-span row overhead — so the flip is near 256 spans but not at a number this document can compute, which is why the case sweeps | for each `N`: the status, and the row count in `spans` afterwards | there is exactly one `N*` in the sweep with `200` at `N* - 1` and `400` at `N*`; every `N` above `N*` also gives `400`, with `google.rpc.Status` code 3 and no rows stored; every `N` below gives `200`. The test records `N*` | **guard**: passes today — the ceiling and the sweep's monotone flip are today's behaviour (`crates/pulsus-write/src/protocols/otlp_traces.rs:135` @ d60a960d, `MAX_EXPANDED_BYTES`, and the `>` test in `charge_budget` at `:285-289`). It is here because the charge has to keep covering a row shape that changes, and `N*` is recorded on both runs; `N*` itself may move |
| `T-X2` | one attribute whose `AnyValue` nests 33 levels, against `MAX_ANYVALUE_DEPTH = 32` (`crates/pulsus-write/src/protocols/otlp_depth.rs:47`) | status | `400`, as today | **guard**: passes today — the depth limit is the decoder's: `crates/pulsus-write/src/protocols/otlp_depth.rs:47` is `MAX_ANYVALUE_DEPTH = 32` and `:132-139` is the check that returns the oversize error the moment a child would pass it. The new JSON path writer must not reach past it |
| `T-X3` | `PULSUS_TRACEQL_SCAN_BUDGET_ROWS = 1000`, then `{}` over the 2,000,064-span corpus | status and body | `422 query_too_broad` | **guard**: passes today — the budget is `max_rows_to_read` with `read_overflow_mode = throw` (`crates/pulsus-read/src/traces/exec.rs:230-233` and `:3311-3313` @ 1cdb3e5e), and code 158 maps to `422` (`:685-689`); it must stay attached when the statements are replaced |
| `T-X4` | `PULSUS_TRACEQL_READ_MAX_MEMORY_BYTES = 1048576`, then the **served** metrics query `{ } \| rate() by (resource.service.name)` over the fixture of §6.1; then the same query at the shipped default | the status and body of each | `422 query_too_broad` naming `reader.traceql_read_max_memory_bytes` at the low ceiling, and `200` at the default. Measured: at a 1 MiB ceiling a single-part scan of a 34-row table already asks ClickHouse for 1.17 MiB and raises code 241, so the breach does not depend on how large the corpus is | **guard**: passes today — `metrics_settings` is built on `search_settings`, which carries `max_memory_usage` (`crates/pulsus-read/src/traces/exec.rs:1428-1447` and `:1776-1781`), and `map_trace_metrics_error` hands code 241 to `map_trace_read_error` (`crates/pulsus-read/src/traces/exec.rs:587-598` and `:687-718`), which is `TraceReadMemory` → `422`. **The query has to be one the planner serves**: this case used to name `by (resource.k8s.pod.name)`, which was a plan-time `400` (`metrics_plan.rs:1123-1142` @ bf195076) until #596 part 2, so no ceiling could be reached then and the case could not pass |
| `T-X5` | one span at `2106-02-07T00:00:00Z` and one at `2106-02-06T23:59:59Z` | ingest result for each | the first rejected, the second stored | **guard**: passes today — the admitted domain is the writer's (`crates/pulsus-write/src/protocols/otlp_traces.rs:484-495` @ d60a960d, the last UTC day fully inside the storage range), and the new partition and TTL depend on it |

### 8.7 Correctness at corpus scale

| case | setup (literal) | assertion | expected | on the unchanged tree |
|---|---|---|---|---|
| `T-C1` | corpus g1 | each of the eighteen filters of §6.2 against `ground_truth.py` | equal on all eighteen | the compiler is new |
| `T-C2` | the fixture | the trace and span ids for **F1 through F21 and B1 through B3** — all twenty-four rows of §6.1 | §6.1's table | same |
| `T-C3` | a trace with five matching spans, `spss=3` | `matched` and the spanset length | 5 and 3 | **guard**: passes today — the `spss` contract is `docs/api.md` §4.2's: `crates/pulsus-read/src/traces/search_eval.rs:3238` caps each spanset's spans at `spss`, and `:3246-3250` reports `matched` from the uncapped `set.spans.len()`. It must survive |
| `T-C4` | two traces whose newest matched spans share a timestamp | the order | newest first, `trace_id` ascending | **guard**: passes today — the ordering contract is unchanged: `impl Ord for HeapEntry` at `crates/pulsus-read/src/traces/exec.rs:927-936` @ 1cdb3e5e compares the sort key reversed and breaks a tie on ascending trace id |
| `T-C5` | one trace `c5000000000000000000000000000001`: a root span in service `loadgen`, name `GET /cart`, at `1790035200000000000` lasting 1 s, and a child in service `cart` at `1790038800000000000` lasting 2 s — 1 h 0 m 2 s of trace extent. The request window is `start=1790038800&end=1790042400` (seconds), which contains the child and not the root | `trace:duration` and `trace:rootService` on the returned trace, and the query `{ trace:rootService = "loadgen" && trace:duration > 1h }` | `3602000000000` ns and `loadgen`; the query returns the trace | both values come from the per-trace table, which aggregates the whole trace rather than the part inside the window; a window-only computation gives 2 s and `cart` |
| `T-C6` | one ordinary pair (client `c1` svc-a → server `s1` svc-b, parent `c1`) and one **shared** pair (client `c2` svc-a and a server span with the **same id** `c2`, svc-c, carrying `zipkin.shared`) | the service-graph edges | two rpc edges, `svc-a → svc-b` and `svc-a → svc-c`, one call each | the single-branch join misses the shared pair; measured by `measure/shared_span_edges.sh` |
| `T-C7` | one rpc pair and one messaging pair between the same two services | the edges | two edges differing only in `connectionType` | today's statement grouped them together |
| `T-P1` | both stores, same corpus, interleaved | warm medians per shape | below the reference for every shape outside §6.3's exempt class | the `traceql-reference-bench` workflow, dispatched; `measure/bench/verdict.tsv` |
| `T-C8` | every query in `crates/pulsus-traceql/tests/corpus/accept/` and `grafana/` that the API serves (139 of 141; the other two are `T-C9`'s), **and the 12 of `measure/catalogue-extra.tsv`** — the queries no corpus query's rule reaches, among them the attribute group key whose statement the database rejected | for each: the statement the route issues runs and its rows equal the independent interpreter's, and the membership statement does too | **139 of 139 and 12 of 12** on both comparisons, as `docs/TraceQL/query-catalogue.md` records, which counts the rows of that file rather than repeating a number | the compiler is new; `measure/catalogue.py` is the runner |
| `T-C9` | every query the API refuses: the 47 of `reject/`, `unsupported/` and `validate_reject/`, and the two of `accept/` the planner refuses — `{ duration > 100 }` and `{ .a = 1 } \| { .b = 2 } && { .c = 3 }` | the status and body | `400` and `docs/api.md` §4's envelope for all 49, with the message the corpus's golden pins for the 47 | **guard**: passes today — the parser, the validator and the planner do not change, and all 49 refusals must survive (`{ .a = 1 } \| by(.b + .c)`, the third before #649, is served since). The two plan-time sites are `crates/pulsus-read/src/traces/search_plan.rs:1949-1960` (a stage that is not one filter) and `crates/pulsus-read/src/traces/filter.rs:1705-1710` (`duration` against a bare number); `measure/planner_dispositions.tsv` is the shipped planner's own answer for every one of them |

## 9. What stays exactly as it is

The parser, the API handlers and their response shapes, the error envelope, the
comparison tests against the running reference and the TraceQL conformance
corpora define correctness and are not part of this change. The semantics that
belong to the compiler rather than to storage are carried over unchanged:
attribute scope precedence, `!=` matching a missing key, the `spss` selection
rule, the ordering contract, the tag contract of `docs/api.md` §4.3, and the
response envelopes. The semantics that do change are these, and §4.1 is the inventory for the first:

- **The window bound**, by the owner's decision of 2026-09-22: `start <= ts <
  end` wherever a **request** window selects spans. The search window moves
  first (`WindowSql::start_open_end_closed` at
  `crates/pulsus-read/src/traces/search_sql.rs:124` is replaced by the half-open
  constructor the metrics routes already use), and `docs/api.md` §4.2 states the
  bound. The store-backed tag-value reads move at **#598**, where the statement
  the row bound sends them to is measured, so `docs/api.md` §4.3's
  "widened to every UTC day" sentence is that task's to change. The metrics
  evaluation window and both halves of the service graph are already half-open
  and are not touched.
  **There is no ledger row to correct for the search window**: searching all 72
  rows of `docs/benchmarks/traces-differential-ledger.md` for the bound finds
  none, so the difference was never recorded as a divergence — it is being
  removed before it ever was. `compare()`'s window is **not moved at all**: it
  is an operand of the query language, the reference defines it as right-closed
  (`pkg/traceql/engine_metrics_compare.go:98-110` @ v3.0.2), and the parity
  mandate keeps it there — so `docs/api.md` §4.4 is unchanged and no ledger row
  is added.
- **`compare()` omits `span:id`** from its key universe, which the reference
  includes. A span id is unique per span, so grouping by it can only return
  `topN` arbitrary spans; the reference's own reason for the six intrinsics it
  skips — "the cardinality isn't useful" — applies to it exactly. A ledger row
  and a `docs/api.md` §4.4 entry, with `sql-schema.md` §5.6 for the reasoning.

## 10. Open questions

None. The object-storage requirements were withdrawn (§2) and the window bound
was decided (§2, R9).
