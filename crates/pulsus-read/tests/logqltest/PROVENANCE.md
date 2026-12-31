# logqltest corpus — provenance & capture procedure

The `logqltest` corpus (issue #220) is a promqltest-style set of LogQL
`.test` files replayed **hermetically** by `tests/logqltest_corpus.rs`
against the pure value evaluator in `pulsus-read` — no container at test
time. Every expected value is **bit-exact** (`f64::to_bits`, no tolerance —
the #218 lesson): a one-ULP perturbation reddens the runner
(`a_perturbed_expected_value_reddens_the_runner`).

## Replay coverage: separate figures, never one (issue #352 step 3)

<!-- corpus-counts: none (provenance-replay-coverage) -->

The live replay leg (`logqltest_replay.rs`) is built. It takes each
reachable case's `load` to the digest-pinned reference and compares the
answer against the committed expectation, so a capture that goes STALE is
caught rather than trusted forever.

**A replay validates the VALUE, not the provenance** — it reads the
marker only to decide which rows it may compare. That statement above the
marker table still holds and is now load-bearing in code.

| figure | means | where the number lives |
|---|---|---|
| `captured` | directives claiming container capture | `CAPTURED`, `logqltest_provenance.rs` |
| `PROVENANCE_PERMITS` | rows the markers ALLOW a replay to compare | `logqltest_replay.rs` |
| `REACHABLE` | rows a live replay can PHYSICALLY compare | `logqltest_replay.rs` |

### Counts live on the constants, and nowhere else

Each of those constants is asserted against a figure recomputed from the
corpus, so it cannot go stale silently. A copy in prose cannot be, and
issue #248 shipped a stale copy in round after round — the table's old
`today` column, then the sentence that explained why the column went,
then a delta restated in the gap enumeration below and again on
`CAPTURED`'s own doc comment. Each was corrected as a number; the class
outlived every correction.

**So the rule is mechanical, and the region you are reading is inside
it.** Between a `corpus-counts: none` marker and its `corpus-counts: end`,
prose may carry **no digit and no number word at all** — not a count
spelled out (`nine`, `twenty-one`, `zero`), not a per-issue delta, and
not an ordinary English `one` or `two` either. The rule used to be
"no number word in front of a counting noun", and reviewers kept finding
the next word it did not know; the ban is now flat, which removes the
counting-noun list entirely. **What the ban COVERS is stated exactly, and
it is not everything:** digits, the standard spelling of every cardinal
below `10^21` (complete — the check derives it from a speller), and a
hand-written list of variant spellings (`nought`, `naught`, `aught`,
`nil`, `zilch`). It is **not** closed against archaic or dialect forms,
nor against words that name an exact quantity but are ordinary function
words — `ought`, `none`, `both`, `a` are deliberately left out, because a
guard that reddens on `we ought to` gets switched off. Saying "closed"
here was wrong already and review found `nought` the next round.
Name the reason, point at the constant.
`check_f_marked_regions_state_no_corpus_count`
(`logqltest_provenance.rs`) fails on any, and when a figure really moves,
the recomputing assertion prints its new value.

**Each marker names its region**, as `corpus-counts: none (<id>)` with the
same id repeated on its `corpus-counts: end`, and every id is listed in
that check's `NO_COUNT_REQUIRED`. So the check fails BY NAME when a region
is deleted, renamed, un-named, duplicated or emptied — the earlier version
listed file names instead, and this file carries regions in separate
sections, so deleting the earlier pair left the file in the set and the
check stayed green. Adding a region means adding its id to that list; the
marker line's own tail is scanned like any other prose.

`PROVENANCE_PERMITS` was called `REPLAYABLE` until the live leg existed,
and that name was wrong: most of those rows can never be reached. The
same conflation this issue opened with, a level further in. The gap is
enumerated by reason, not absorbed; the per-reason breakdown is
`UNREACHABLE_BY_REASON`, recomputed and asserted beside the reasons:

- **absolute-timestamp (template corpus).** The `t1`-`t6` samples carry a
  fixed 2026-07-27 timestamp. They cannot be time-shifted (the expected
  value is a function of the timestamp — `t5_time.test` is rows of
  exactly that and nothing else) and cannot be pushed as-is (outside the
  reference's ingestion window, `INGESTION_WINDOW`). **This is the single
  largest lever on reachability — asserted, not asserted-in-prose:
  `the_template_corpus_is_the_largest_unreachable_bucket` — and it is
  blocked by the CORPUS, not the harness:** unblocking it means
  re-capturing those files against RELATIVE time, which is corpus work
  with its own capture procedure and review.
- **metric query.** The first slice replays log (streams) queries only,
  so `b18_range_agg_grouping.test`'s executed grouped range aggregations
  (issue #344) and `b20_nested_ip.test`'s post-`unwrap` and
  `count_over_time` rows (issue #248) land here rather than in the
  coverage.
- **range/matrix.** Needs the step grid replayed too — `b18`'s
  sliding-path rows, which include the cross-stream `StableHash` tie.

### The properties of the reference that shaped the leg, each measured

**It serves only the last few hours.** A push older than that returns
`204` and is then invisible — a success that answers nothing, which reads
exactly like a replay finding a mismatch. The measured table is in
`INGESTION_WINDOW`, and `the_placement_fits_the_measured_served_horizon`
asserts the slice's placement stays inside it arithmetically.

**It injects `detected_level`** when `discover_log_levels` is on, which it
is in `ci/logql/config.yaml`. The corpus was captured with it off, so the
label is stripped before comparison — the leg's ONLY normalisation, named
at the constant. The better fix is `discover_log_levels: false` in that
config, which would also unblock the config-delta files that need exactly
that setting (`b12_error_pair_model`, `b14_detected_fields`; their share
of the exclusion is in `EXCLUDED_BY_PROVENANCE`); it is deliberately not
done from inside this leg, because that config is shared with the syntax
and json-key legs. **Follow-up, with both legs re-verified.**

### The container must be fresh

A repeat run pushes the same corpus labels at overlapping absolute times,
so the reference sees a single stream and merges the entries; no window can
separate them. The leg checks for a prior run and fails with instructions
rather than reporting the stale lines as corpus mismatches. CI always
starts a fresh container, which is why an unchecked assumption here would
have held in CI and misled every local run.

<!-- corpus-counts: end (provenance-replay-coverage) -->

## Pinned reference

- **Container (capture only):** `grafana/loki:3.7.4`.
- **Semantics of record:** the Go checkout at `/home/hayato/git/loki @ v3.7.4`
  (`pkg/logql/`).
- Instant metric queries are **semantically identical** to the reference
  (`docs/features.md`), so their goldens are bit-exact against the container.
  One exception: the ratified same-nanosecond **same-stream** `tie_rank`
  residual applies to instant queries too (issue #344) and no committed
  instant capture contains such a tie, so the captures hold — a NEW one
  with two samples of a single stream at one nanosecond would not.
- **Range queries (issue #227)** now evaluate Loki's **sliding** windows
  bit-exactly, so `eval range from <T0> to <T1> step <S>` is in scope. Two
  capture disciplines:
  - **Integer-exact reducers** (count / bytes / sum-of-small-ints / min /
    max / first / last / clean-division rate / absent): the sliding-window
    result is integer-exact in f64 and **hand-derived** against
    `pkg/logql/range_vector.go`'s `batchRangeVectorIterator` (half-open
    `(t-range, t]`, popBack/load, start-anchored grid, empty-window gap) —
    Loki-exact by construction, no container needed. `b9_range_sliding.test`.
  - **Float-drift-sensitive class-C folds** and **cross-stream StableHash
    same-nanosecond tie** cases MUST be captured from the container (their
    bit pattern depends on Loki's exact fold/heap order) — these live in the
    env-gated live `schema-it` differential, NOT this hermetic file. The one
    ratified divergence (same-ns SAME-stream `tie_rank` order) is documented
    in `docs/features.md` / the differential ledger.

## `.test` DSL

```
# comment
load
  {env="prod", service_name="svc-json"} service=svc-json   # stream: labels [+ service scope]
  0s   {"status":500,"method":"GET"}                        # <offset> <body>
  5s   {"status":200,"method":"POST"}

eval instant at 60s {service_name="svc-json"} | json | status = "500"
  {env="prod", service_name="svc-json", status="500", method="GET"} 0s {"status":500,"method":"GET"}

eval instant at 60s count_over_time({service_name="svc-json"} | json | status = "500" [30m])
  {env="prod", service_name="svc-json", status="500", method="GET"} 2

clear
```

- **Directives** (column 0, blank-line separated): `clear`, `load`,
  `eval instant at <T> <query>`, `eval_ordered instant at <T> <query>`
  (sort/sort_desc — ordered compare), `eval_fail instant at <T> <query>`
  (followed by `msg: <substring>`).
- **Stream header:** `{labelset} [service=<name>]`. Without `service=` the
  `service_name` label supplies it. **Sample line:** `<offset> <body>`
  (offset is a duration from T0).
- **Streams expected line:** `{labelset} <ts> <line>` (compared as a SET;
  label order is irrelevant, the runner sorts).
- **Metric expected line:** `{labelset} <value>` (exact f64). A bare
  scalar result is a single bare `<value>` line. Ordered evals compare the
  vector positionally.
- **Warning line (issue #277):** `warning: <text>` inside an
  `eval`/`eval_ordered` block, one per expected response warning. The set
  is compared for EXACT equality **including order**, because the
  reference renders its warning set byte-lexicographically, so a case that
  pins two warnings pins their sequence. A block with no `warning:` line
  asserts the query emitted **none** — every pre-#277 case therefore
  asserts silence. `warning:` on an `eval_fail` is a grammar error (that
  verb owns `msg:`/`msg_exact:`, and a query that errors serves no
  envelope to carry a warning).
- **Dataset == query scope:** an eval replays every loaded line through the
  query pipeline (the stream selector is pushed to SQL in the real engine and
  is not re-applied here). Author each `load`…`clear` section so its streams
  are exactly the scope the query selects; use `clear` to switch service.

## Capturing a NEW case's expected value (the ONLY reason to touch the container)

This is done **once** per case, offline; CI runs only the hermetic runner.

1. Start the pinned reference (digest-pinned to `grafana/loki:3.7.4`):

   ```
   podman run --rm -p 3100:3100 grafana/loki:3.7.4
   ```

   **`approx_topk` capture delta (issue #221):** the bare container above
   returns 500 `approx_topk is not enabled. See -limits.shard_aggregations`
   for EVERY `approx_topk` query. Capturing `b10_approx_topk.test` requires
   mounting a config (`-v <cfg>:/etc/loki/local-config.yaml:ro
   -config.file=/etc/loki/local-config.yaml`) that adds BOTH of these to the
   default config:

   ```yaml
   limits_config:
     shard_aggregations:
       - approx_topk
   frontend:
     encoding: protobuf
   ```

   The `limits_config` entry enables the construct; the protobuf frontend
   encoding makes the frontend ship the serialized query PLAN downstream —
   without it the `approx_topk` rewrite's internal `__count_min_sketch__`
   subquery is re-parsed from its string form by the querier and every
   query 400s with `parse error at line 1, col 1: syntax error: unexpected
   IDENTIFIER` (loki `pkg/loki/config_compat.go` documents the coupling).
   If ingestion fails on a tight disk, add `--tmpfs /loki:rw,size=512m`.

   **`variants` capture delta (issue #221):** capturing `b13_variants.test`
   additionally requires `limits_config.enable_multi_variant_queries: true`
   — the bare container returns 400 `multi variant queries are disabled
   for this instance` for EVERY `variants(...) of (...)` query (verified
   on both the v3.7.4 capture image and the then-v3.7.3 differential
   oracle image; the oracle has since been re-pinned to this same v3.7.4
   image, so the two are now one). One config serves every capture: `ci/logql/config.yaml`
   carries all three deltas. Transcription: the container attaches
   `detected_level`/`detected_level_extracted` labels to variants results
   that PulsusDB's label model has no analogue for — DROP them from
   expected label sets (values are unaffected).

2. Push the `load` dataset at the exact timestamps. For an `eval instant at
   T`, an entry written at offset `Δ` uses wall-clock `now - (T - Δ)` so the
   sample lands `Δ` before the query instant (Loki keys entries by
   nanosecond timestamp):

   ```
   curl -s -H 'Content-Type: application/json' http://localhost:3100/loki/api/v1/push \
     -d '{"streams":[{"stream":{"service_name":"svc-json"},
                      "values":[["<ts_ns>","<body>"]]}]}'
   ```

3. Run the query at `T` and read the exact value back:

   ```
   # metric (instant vector): resultType "vector", read result[].value[1]
   curl -s 'http://localhost:3100/loki/api/v1/query' \
     --data-urlencode 'query=count_over_time({service_name="svc-json"} | json | status = "500" [30m])' \
     --data-urlencode 'time=<T_ns>'

   # streams: resultType "streams", read result[].stream (labels) + values ([ts, line])
   ```

4. Paste the value **verbatim** as the expected line. For a float, write the
   shortest round-tripping decimal (Rust's `{}` form of the captured `f64`);
   the runner parses it back to the identical bits. Record the container
   digest / date in the `.test` file's header comment if the value is
   non-obvious. The `rate_counter` rows are not captures: they carry
   `divergence(rate-counter-window-anchored)` and a value derived by hand
   in that ledger entry's arithmetic (issue #624, part 4).

## `b15_wide_aggregation.test` — the issue #236 high-cardinality capture

- **Image:** `grafana/loki:3.7.4`, digest
  `sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`,
  **default single-binary config** (no `ci/logql/config.yaml` deltas — none
  of these constructs needs one). Captured 2026-07-30.
- **Dataset:** 507 lines / 501 distinct `| logfmt` `id` groups on one
  stream, spread 100 ms apart so a sliding range eval sees a different
  subset at each grid point; `bucket = id % 5` supplies a
  low-cardinality grouping label.
- **Anchoring:** the DSL's `at 60s` was mapped to a wall clock instant on
  an exact 30 s boundary. That matters only for the `eval range` case:
  Loki's `/query_range` grid is anchored on absolute time, so an
  unaligned anchor puts the container's grid points between the DSL's and
  the captured values do not correspond to any DSL instant. (Observed
  before the alignment: 485/322/22 where the aligned capture gives
  507/201.)
- **Boundary verified, not assumed:** the same dataset was captured at
  **499, 500 and 501** groups. Everything is served at 499 and 500; the
  rejections begin at exactly 501.

### The `topk(3, …)` row is BLOCKED, not captured

Plan v14 AC 4 lists `topk(3, …)` among the cases to capture as SERVED.
**The reference rejects it at 501 groups** — HTTP 400, the same
`maximum number of series (500) reached…` body as the `eval_fail` rows.
It is therefore absent from the file rather than captured from a
narrower dataset: a row asserting provenance it does not have is worse
than a missing row (the #240 discipline).

Measured at exactly 501 inner groups on the pinned image:

| served (200) | rejected (400) |
|---|---|
| `sum`, `count`, `min`, `max`, `avg` (bare and `by(bucket)`), `sum by (bucket)`, `sum(sum by (id) (…))` | `topk(k)`, `bottomk(k)`, `stddev`, `stdvar`, `sort`, `sum by (id)`, the bare leaf, `sum(topk(600, …))`, `count(topk(3, …))` |

The split is **shardability**: Loki's frontend rewrites the associative
aggregations into per-shard sub-queries, so the wide inner vector never
materialises in one evaluator; the others materialise it and trip
`max_query_series` on that intermediate. `sum(sum by (id) (…))` being
served while bare `sum by (id)` is rejected is the same mechanism, and it
is the case plan v14 AC 11 exists for.

**This contradicts plan v14 §1's live probe**, which recorded
`stddev(…)`, `topk(3, …)`, `approx_topk(3, …)` and `sum(topk(600, …))`
as 200 over 600 groups. Registered as a divergence in
`docs/benchmarks/logs-differential-ledger.md` (issue #236 entry (f)).

## Batch 0 seed provenance

Batch 0 ports the **instant-eval subset** of the 39 differential cases in
`test/fixtures/logs/differential.json`. The differential harness stores no
literal expected values (it is a live store-vs-store set comparison over a
seeded dataset); the seed here uses small **controlled** datasets whose exact
results are:

- **Streams cases** — deterministic pipeline output, already pinned
  byte-exact by `logql_pipeline_golden.rs` and validated against the
  reference by the differential harness (labels, lines, `__error__` /
  `__error_details__` strings).
- **Metric reducer / vector-agg / matching cases** — hand-derived from
  integer counts and exactly-representable durations (`250ms = 0.25s`), so
  every division/sum is a single exact IEEE operation.
- **`rate_counter` cases** — the datasets are ported; the values are
  `divergence(rate-counter-window-anchored)`, derived from F4's arithmetic
  (issue #624, part 4: extrapolated in seconds to the window's edges) in
  `logql_metric_agg_golden.rs`, not captures. The duplicate-timestamp row
  is `divergence(unwrap-same-nanosecond-value-order)`: its samples fold in
  value order.

Instant-eval values are stable 3.4.2 → 3.7.4 (verified: only cosmetic
range-vector reducer changes), so no re-capture was needed for the seed.

**Deferred to later batches / out of scope** (7 of 39): the 5 `metric_*range`
cases (superseded by issue #227 — range queries are now Loki-exact sliding
windows, covered by `b9_range_sliding.test` and the `eval range` directive);
`scope_structured_metadata`
(needed per-entry structured-metadata modelling, which the DSL did not
have — **no longer deferred**: issue #249 added the `sm{...}` token and
`b25_structured_metadata.test`, see §"Issue #249" below);
`fetch_until_limit_paged` (keyset paging / result-limit — an exec/SQL concern,
not the pure value path).

## Issue #230 — template-engine corpus (`t1…t6_*.test`)

<!-- corpus-counts: none (provenance-template-corpus) -->

The `t*` files pin the `line_format`/`label_format` template engine —
`eval` rows across the whole set, plus the `eval_fail` reject-parity
cases, which are all in `t1` — every value AND execution-error string
captured verbatim from `grafana/loki:3.7.4`, never hand-authored. (Count
them with `grep -ac '^eval ' / '^eval_fail'` per file rather than reading
a figure here: this paragraph used to carry the inventory, and an even
earlier version of it mixed both directive kinds into a single number
without saying so. The `-a` is load-bearing — `t5_time.test` trips GNU
grep's binary heuristic, and without it the command prints NOTHING for
that file, which reads exactly like an empty corpus. `docs/features.md`
and the logs differential ledger do quote this corpus's size, and
`check_f_quoted_template_corpus_counts_match_the_corpus` recomputes it
from the files rather than trusting either.)

<!-- corpus-counts: end (provenance-template-corpus) -->

**Toolchain of record:**
the pinned image's binary is built with **go1.26.5** (`go version -m`
on the extracted binary) — semantics citations against an older local
Go tree are advisory only; on any disagreement the container capture
wins. Capture deltas from the base procedure above:

1. **Stock-environment precondition (load-bearing).** Run the container
   with **no `TZ`** and **no host zoneinfo mounted**, so Go's
   `initLocal` degenerates `Local` to the all-nil "UTC" form — the
   `t5` zone goldens (`Location` prints, `%d` struct dumps, MarshalBinary
   offsets) depend on it. The hermetic runner mirrors this by pinning
   `CompiledPipeline::with_template_env(TemplateEnv::default())`.
2. **Disable ingest-side level detection.** The stock config must gain
   `limits_config: { discover_log_levels: false }` (mounted like the
   `approx_topk` delta above) — otherwise the distributor injects a
   `detected_level` stream label into every captured labelset that the
   hermetic store would not reproduce.
3. **Capture through `query_range`.** v3.7.4 rejects instant queries on
   log selectors ("log queries are not supported as an instant query
   type"); capture with `/loki/api/v1/query_range` over a window
   covering the pushed entries. The `.test` replays as `eval instant`
   (the hermetic runner applies no window).
4. **Absolute-ns `load` offsets.** Entries are pushed at wall-clock ns
   and the `.test` records those exact stamps
   (`1785119131123456789ns`-style), so `__timestamp__` goldens replay
   hermetically at the captured instants.
5. **Representable outputs only.** A stream expected line cannot carry
   newlines, a leading `#`, leading/trailing whitespace, or be empty —
   templates whose output has any of these render into `label_format`
   values (escaped) or are bracketed (`[{{ … }}]`). The capture driver
   hard-fails on unrepresentable output instead of quietly mangling it.
6. **Exclusion classes stay out of the corpus.** The pinned-address and
   tzdata-table printf cells (ledger `template-pinned-address-cells` /
   `template-tzdata-table-cells`) and the rust-regex compile-error
   wordings are gated hermetically in `tests/logql_template_engine.rs`;
   a grep-gate there proves no `t*` golden contains a pinned-address
   token. `cargo run -p xtask -- template-audit` re-derives the
   address-cell evidence (dual-container diff + address-token scan) on
   any reference bump.
7. **`eval_fail` msg lines** follow the `b8_reject_parity` convention:
   the substring is of PULSUSDB's reject `Display` (whose inner text is
   the Go parse error verbatim); the capture proved the container 400s
   the same query before emitting each case.

## Issue #240 — error-body identity and rejection-status probes

The corpus rows whose produced error is a `ReadError::PipelineInvalid`
stringification AND whose committed prose claims reference-body identity are
pinned **byte-exactly** (`msg_exact:`, gated both directions by
`tests/logqltest_provenance.rs` checks A/B). Sources: `wave0 <date>` is a
fresh capture against the pinned `grafana/loki:3.7.4` container (the
`ci/logql/config.yaml` capture config — `shard_aggregations`, protobuf
frontend encoding, `enable_multi_variant_queries`); a `probe:` URL must
resolve to a published comment showing the capture. A row that can be
neither captured nor URL-cited is **BLOCKED** — reported to the
task-manager, never invented and never substituted from a different
query's capture. Three rows qualify (B1–B3); the fourth candidate is
blocked:

**B4 — BLOCKED (issue #240 AC10, reported).** The candidate row
(`b13_variants.test`,
`variants(sum_over_time({service_name="rj"}[5m])) of ({service_name="rj"}[5m])`)
has NO applicable reference capture: probing that exact query against the
pinned v3.7.4 container returns a 500 nil-pointer panic (`runtime error:
invalid memory address or nil pointer dereference` — exactly as the
b13 ledger entry records), so no reference body for the variants form
exists. The non-variants probe (`sum_over_time({service_name="rj"}[5m])`
→ `parse error : invalid aggregation sum_over_time without unwrap`)
captures a DIFFERENT query and must not be substituted as B4's
provenance. The corpus row therefore stays on a substring `msg:` gate
and claims no reference-derived byte identity.

Capture commands (2026-07-27, container digest per §Pinned reference; push
the row's `load` dataset first, exactly as §2 above):

```
# B1/B2: the two vector-matching runtime errors (HTTP 500 on the
# reference — the ledgered matching-error-status divergence):
curl -sw '\n%{http_code}\n' 'http://localhost:3100/loki/api/v1/query' \
  --data-urlencode 'query=sum by (method, status) (count_over_time({service_name="svc-json"} | json [30m])) / on(status) sum by (status) (count_over_time({service_name="svc-json"} | json [30m]))' \
  --data-urlencode 'time=<T_ns>'
# -> multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)  [500]
#    (B2: the same with `/ on(status) group_left sum by (method, status) (...)`
#     -> found duplicate series on the right hand-side;many-to-many matching
#        not allowed: matching labels must be unique on one side  [500])
# B3: any approx_topk on query_range:
#  -> count min sketches are only supported on instant queries  [500]
# B4 (BLOCKED — see above): the variants-form probe itself:
curl -sw '\n%{http_code}\n' 'http://localhost:3100/loki/api/v1/query' \
  --data-urlencode 'query=variants(sum_over_time({service_name="rj"}[5m])) of ({service_name="rj"}[5m])' \
  --data-urlencode 'time=<T_ns>'
# -> runtime error: invalid memory address or nil pointer dereference  [500]
#    (a nil panic, not a body — no applicable capture exists, so B4 has
#     no pulsus-240-bodies row and the corpus row stays on `msg:`)
```

```pulsus-240-bodies
| id | corpus-file | source | value |
| B1 | differential_vector_matching.test | wave0 2026-07-27 | multiple matches for labels: many-to-one matching must be explicit (group_left/group_right) |
| B2 | differential_vector_matching.test | wave0 2026-07-27 | found duplicate series on the right hand-side;many-to-many matching not allowed: matching labels must be unique on one side |
| B3 | b10_approx_topk.test | wave0 2026-07-27 | count min sketches are only supported on instant queries |
```

Rejection-status probes (issue #240 AC7(h) — the reference's status for an
uncompilable pushed-down regex is PROBED, not assumed; both 400, so the
plan-time rejection ships). Captured 2026-07-27; the same probes on the
other route each also returned 400 (`|~ "("` on `index/stats` is refused
earlier with `only label matchers are supported`, still 400):

```pulsus-240-status
| id | query | surface | reference-status |
| S1 | {service_name="svc-json"} \|~ "(" | /loki/api/v1/query_range | 400 |
| S2 | {app=~"("} | /loki/api/v1/index/stats | 400 |
```

Query-text-cap boundary capture (issue #279 AC9 — the source-derived
boundary is CONFIRMED on the wire: `maxInputSize = 131072`,
`pkg/logql/syntax/parser.go:42`, compared `>=` at `:86`, so the bound is
an exclusive maximum and the longest accepted query is 131,071 bytes).
Captured 2026-07-29 against `grafana/loki:3.7.4`
(`sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`),
`curl --data-urlencode query@<file>` (POST form) on `/loki/api/v1/query`;
query text built as `count_over_time({app="a…a"}[1m])` padded to the exact
byte length (and, corroborating, the bare-selector shape `{app="a…a"}`).
The 400 body is exactly 51 bytes with **no trailing newline** (`od -c`
verified), and the headers were `Content-Type: text/plain; charset=utf-8`
+ `X-Content-Type-Options: nosniff`. PulsusDB served that body inside a
JSON envelope at the time of this capture; issue #264 has since switched
the LogQL surface to the same bare `text/plain` container, so the headers
and body recorded here are now PulsusDB's too.

```pulsus-279-cap
| id | query-bytes | shape | surface | reference-status | body |
| C1 | 131071 | count_over_time(...[1m]) | /loki/api/v1/query | 200 | {"status":"success",...} (empty vector) |
| C2 | 131072 | count_over_time(...[1m]) | /loki/api/v1/query | 400 | parse error : input size too long (131072 > 131072) |
| C3 | 131071 | bare selector | /loki/api/v1/query | 400 | log queries are not supported as an instant query type, ... (parser ACCEPTED the text; the rejection is the instant-log-query type check downstream of parse) |
| C4 | 131072 | bare selector | /loki/api/v1/query | 400 | parse error : input size too long (131072 > 131072) |
```

## Issue #248 — nested `ip()` corpus (`b20_nested_ip.test`)

- **Image:** `grafana/loki:3.7.4`, digest
  `sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`.
  Identity read from the RUNNING process (`/loki/api/v1/status/buildinfo`
  → `{"version":"3.7.4","revision":"b318f282",...}`), not from a header.
  Captured 2026-08-05 in one run. Every row was re-run against a freshly
  started container on 2026-08-06 and re-produced its committed value; the
  seven METRIC rows were re-run separately on a clean container, because
  the live replay leg is streams-only and so does not cover them.
- **Config:** `ci/logql/config.yaml` plus `discover_log_levels: false`, the
  §230 step-2 delta — without it the distributor injects a
  `detected_level` stream label the hermetic store does not reproduce.
  The file's header therefore does NOT declare a config requirement and it
  is NOT in `CONFIG_DELTA_FILES`: the delta changes only that injected
  label, which the live replay leg strips before comparing, so a replay
  against the CI oracle (which has level discovery on) stays conclusive.
  Contrast `b12`/`b14`, where the injected level changes the answer.
- **Streams captured through `query_range`** (v3.7.4 rejects instant log
  queries), metric rows through `query`; the `.test` replays both as
  `eval instant`, per §230 step 3.
- **What is captured:** the accept/reject disposition AND every value, in
  the same run — including the reference's own 400 bodies
  (`parse error : stage '| addr=ip("nope")' : ip: invalid pattern:
  "nope"`). As elsewhere, an `eval_fail` row's `msg:` gate gates
  PulsusDB's own Display, not that body.
- **The rule is read from the source, not inferred from the captures**:
  `NewIPLabelFilter` cannot fail (`pkg/logql/log/ip.go:94-103 @ v3.7.4`)
  and `PatternError()` has exactly one caller,
  `LabelFilterExpr.Stage()` (`pkg/logql/syntax/ast.go:801-809 @ v3.7.4`).
  The post-`unwrap` rows exist because the source says
  `ReduceAndLabelFilter` bypasses that call
  (`pkg/logql/syntax/extractor.go:76,187 @ v3.7.4`) — a case no amount of
  probing the nesting forms would have suggested looking for. The file
  covers both sites because the grammar has only two: `git grep -n
  labelFilter v3.7.4 -- pkg/logql/syntax/syntax.y` returns nine lines —
  the `%type` declaration (58), the production itself (302, 307-311), and
  two uses, 221 (a pipeline stage) and 160 (a post-`unwrap` filter).

## Issue #244 — `/detected_fields` corpus (`b14_detected_fields.test`)

### The `eval detected` directive

```
eval detected at <T> [line_limit=<N>] [field_limit=<N>] {selector} [| pipeline]
  <label> <type> <cardinality> <parsers>
```

- Only the plain `eval` verb (`eval_ordered detected` / `eval_fail
  detected` are grammar errors, file-fatal). `<T>` is a duration offset;
  the runner is hermetic and applies no time bounds, so `<T>` is grammar
  symmetry with the other evals.
- `line_limit=` / `field_limit=` default to 100 / 1000 (the server's
  `DEFAULT_LINE_LIMIT`/`DEFAULT_FIELD_LIMIT`, the reference's defaults).
  A repeated key, non-numeric value, `0`, or a value `> 5000` is a
  grammar error. That `1` to `5000` is this grammar's own rule, not the
  server's `reader.logql_max_entries_limit`: a larger `line_limit` is
  tested at the HTTP handler, which checks that it is admitted and not
  the sample it returns. The query must start with `{`.
- One expected line per field, in the engine's label-sorted order,
  compared as an ORDERED list: exactly four whitespace-delimited tokens;
  `<parsers>` is `-` (no attribution) or a comma-separated list of
  `json`/`logfmt` in encounter order.
- **Selector scoping:** matchers are NOT applied — the section's loaded
  streams ARE the query scope (the real engine resolves matchers in
  stage-1 SQL, which the hermetic runner never executes); only the
  pipeline runs. A runner unit test locks this so it cannot be silently
  "fixed" into matcher filtering.
- A duplicate loaded timestamp anywhere in the section is a grammar
  error (rule A2 below); `retention_capped == true` is a case failure
  ("retention capped — a corpus case must not depend on the byte
  budget"), so no corpus expectation can be budget-dependent. The probe
  runs the PRODUCTION `MAX_DETECTED_FIELD_BYTES`.

Replay steps (the runner's `evaluate_detected`):

| step | operation | applies matchers? |
|---|---|---|
| a | `parse(query)`; a metric expression is a case failure with the engine's own text | — |
| b | `CompiledPipeline::compile`; a compile error is a case failure | — |
| c | flatten EVERY loaded stream's samples to `(fingerprint, timestamp_ns, body)` | **no** |
| d | duplicate-timestamp validation over the whole unfiltered sequence → grammar error | **no** |
| e | sort NEWEST-first by `timestamp_ns` DESC, ties `(fingerprint, body)` ASC | — |
| f | `probe.add_stream(fp, &base)` for EVERY loaded stream | **no** |
| g | feed in the order of (e); `feed_row` applies the `matched >= line_limit` gate | — |
| h | `probe.finish()`; `retention_capped == true` is a case failure | — |

Ordering justification: the engine's stage-3 `ORDER BY timestamp_ns
DESC` under `Direction::Backward`, matching the reference's
`Direction: logproto.BACKWARD` (`detected_fields.go:201`).

### Authoring rules

- **A0** — author each section so its loaded streams are exactly the
  scope its eval selects (the DSL's dataset == scope contract).
- **A1** — one stream per section unless the outcome is
  order-insensitive.
- **A2** — distinct timestamps across every loaded sample
  (grammar-enforced).
- **A3** — the `field_limit` case introduces each field on a DIFFERENT
  entry: the reference iterates Go maps per entry, so which fields
  survive `limit` is random when one entry carries more keys than the
  limit — a same-entry case must not be added.
- **A4** — label-sorted expected blocks; transcribe the captured fields
  as a set (the reference's order is Go map order); drop the reference's
  `jsonPath` key. (#254 has since implemented `jsonPath`; the corpus's
  field grammar is four whitespace-delimited tokens and carries no fifth
  column, so widening it to compare paths needs a fresh capture. Path
  parity is pinned hermetically in `logql/detected.rs`'s
  `json_path_*` tests and on the wire by `logs_detected_live.rs`.)
- **A5** — a case disagreeing for any reason other than the registered
  cardinality divergence is DROPPED AND FILED, never worked around.

### Reference citations (the #244 plan §0 block)

Pinned reference: `grafana/loki` v3.7.4, tag `v3.7.4` = commit
`b318f2829f0ae2094ab3a1e90780450e9e4b03be`; container
`grafana/loki:3.7.4`. `pkg/querier/queryrange/detected_fields.go` at
that SHA (482 lines):

| symbol | line | what it establishes |
|---|---|---|
| `parsedFields{sketch *hyperloglog.Sketch, …}` | `:226-231` | per-field state is a sketch; **no value bytes are retained** |
| `newParsedFields` → `hyperloglog.New()` | `:233-240` | the sketch constructor |
| `Insert(value)` → `p.sketch.Insert([]byte(value))` | `:242-244` | values are hashed and dropped |
| `Estimate() uint64` | `:246-248` | wire `Cardinality` is an **estimate**, consumed at `:69` |
| `parseDetectedFields` | `:282-360` | per-**entry** `map[string][]string`, dropped per entry; Go map order |
| `detectType := true` per (entry, key) | `:346-355` | type re-detected **per entry**, last processed wins |
| `Direction: logproto.BACKWARD, Limit: req.GetLineLimit()` | `:201-202` | the downstream sample is the **newest** `line_limit` entries |
| `validateMaxEntriesLimits` | `:189` | `line_limit` validated against `max_entries_limit_per_query` (default 5000) |
| `parseDetectedFieldValues` … `if len(values) >= int(limit) { break }` | `:134`, `:143` | the separate `/detected_field/{name}/values` path truncates silently; PulsusDB does not mount it |

`vendor/github.com/axiomhq/hyperloglog/hyperloglog.go`: `New()` `:27` →
`New14()` `:30` → `NewSketch(14, true)` `:46` — **p14, starts sparse**;
`Insert` `:148`; `Estimate` `:161`. The reference retains **no**
distinct values on `/detected_fields` — no per-field cap, no global cap,
no truncation signal, because there is nothing to truncate. Recorded
live probe (issue #244 §0): 200 × 64 KiB values at `line_limit=100` /
`5000` returns HTTP 200 with body `{}` — silently empty (the
querier↔ingester 4 MiB gRPC message cap); the reference's large-set
response is its ordinary zero-field response, not an error surface.

### Corpus capture procedure and transcript (2026-07-29)

Container: `grafana/loki:3.7.4` started with `ci/logql/config.yaml`
plus one delta — `limits_config.discover_log_levels: false` (matches
PulsusDB's model: no `detected_level` injection; the same setting every
prior detected-fields capture used). Push each case's `load` dataset at
`now - (T - Δ)` wall-clock timestamps (the §"Capturing a NEW case"
procedure), then:

```
GET /loki/api/v1/detected_fields?query=<selector>&start=<now-1h>&end=<now>[&line_limit=N][&limit=N]
```

Captured responses as a **NORMALIZED TRANSCRIPTION — not verbatim**.
The complete set of normalizations applied to each response body:

1. **Envelope unwrapped** — the body is `{"fields":[…],"limit":N}`; the
   `fields` array is transcribed inline and the envelope's own `limit`
   is recorded as the trailing `limit=N`.
2. **Object keys sorted alphabetically**, not kept in the response's own
   key order (hence `cardinality` first).
3. **`jsonPath` omitted** (A4) — the corpus grammar has no column for
   it; #254 implemented the key, but re-widening the grammar needs a
   fresh capture.
4. **Fields transcribed as a SET** (A4) — the line order carries NO
   information, the reference's is Go map order (visible in C1, where
   `uid` precedes `lvl`).

Nothing else is altered: every label, type, parser list and cardinality
below is the captured value. The request side is likewise abbreviated to
the case id, selector and non-default params — the full request is the
URL template above.

```pulsus-244-detected-capture
C1 {app="c1"} (defaults)      -> [{"cardinality":3,"label":"uid","parsers":["json"],"type":"string"},{"cardinality":2,"label":"lvl","parsers":["json"],"type":"string"}] limit=1000
C2 {app="c2"} line_limit=2    -> [{"cardinality":1,"label":"uid","parsers":["json"],"type":"string"}] limit=1000
C3 {app="c3"} limit=2         -> [{"cardinality":2,"label":"alpha","parsers":["json"],"type":"int"},{"cardinality":2,"label":"beta","parsers":["json"],"type":"string"}] limit=2
C4 {app="c4"} limit=2         -> [{"cardinality":1,"label":"a_new","parsers":["json"],"type":"string"},{"cardinality":1,"label":"b_mid","parsers":["json"],"type":"string"}] limit=2
C5 {app="c5"} (defaults)      -> [{"cardinality":2,"label":"v","parsers":["json","logfmt"],"type":"string"}] limit=1000
C6 {app="c6"} (defaults)      -> [{"cardinality":1,"label":"k","parsers":["json"],"type":"string"}] limit=1000
```

Every captured cardinality is <= 100 and every one of them is the
container's own answer, replayed against ours — so these rows are pure
hard-gated parity, not divergences, by capture rather than by argument.
(An earlier wording justified them with "first divergence N = 5328",
which is the `v{i}` family's threshold and not a universal one — see the
`detected-cardinality-exact-not-estimated` ledger entry, corrected by
issue #261.)

### Sketch-estimate capture procedure and transcript (2026-07-29)

`crates/pulsus-read/tests/golden/detected_cardinality/reference_divergence.tsv`
was captured by a THROWAWAY Go program placed inside the reference
checkout at `b318f2829f0ae2094ab3a1e90780450e9e4b03be` (so it links the
VENDORED `github.com/axiomhq/hyperloglog` at exactly the pinned
revision), run with `GOFLAGS=-mod=vendor`, then deleted — the checkout
verified byte-clean afterwards (`git status --porcelain` empty). Per
`n`, a fresh `hyperloglog.New()` sketch receives `Insert("v0")` …
`Insert("v{n-1}")` and reports `Estimate()`:

```pulsus-244-sketch-capture
5327  -> 5327   (exact; the last agreeing point)
5328  -> 5327   (first divergence — sparse-key collision "v2888"/"v5327", key 52686402)
7708  -> 7719   (first dense n for this family)
8192  -> 8230
10000 -> 10049
20000 -> 20155
50000 -> 49894
```

All five pre-committed additional points disagree, so all are kept
(the keep-iff-disagrees rule); the `5328` row is mandatory.

**Read the `n <= 5327` sentence in that TSV's header inside its own
context.** It is scoped by the sentence before it — the values are
`"v0"`…`"v{n-1}"` — and for that family it is correct (re-verified
2026-08-08 by scanning `n = 1…5400` fresh-sketch-per-`n`: the first
`Estimate() != n` is `n = 5328`). It is **not** a statement about other
value families, and the copies of it that had lost that scope are
corrected by issue #261 — see the next section.

### `/detected_labels` sketch capture (issue #261, 2026-08-08)

`crates/pulsus-read/tests/golden/detected_labels_cardinality/reference_divergence.tsv`.
Two instruments, in this order — the library is validated against an
**already-committed artifact** before it is used to explain anything new:

1. **Library.** The vendored `github.com/axiomhq/hyperloglog` v0.2.6 was
   copied out of the reference checkout at
   `b318f2829f0ae2094ab3a1e90780450e9e4b03be` (with its two vendored
   dependencies, `dgryski/go-metro` and `kamstrup/intmap`, and a
   hand-written `vendor/modules.txt` reproducing that checkout's
   version lines) into a throwaway module **outside** the checkout, so
   the reference tree was never written to (`git -C <loki> status
   --porcelain` empty before and after). Driven exactly as
   `newParsedLabels` drives it — `New()`, `Insert([]byte(v))`,
   `Estimate()` — fresh sketch per `n`. It reproduces the committed
   `#244` transcript above **exactly** (5327→5327, 5328→5327,
   7708→7719, 8192→8230, 10000→10049, 20000→20155, 50000→49894);
   only then was it used for anything else.
2. **Container.** `docker.io/grafana/loki:3.7.4`, digest
   `sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`,
   single binary on the filesystem store (tsdb/v13), `limits_config`
   overriding `max_global_streams_per_user: 0`,
   `max_streams_per_user: 0`, `discover_log_levels: false`,
   `split_queries_by_interval: 0`. Each fixture is ONE stream per
   distinct value, ONE entry each, all at one timestamp, tagged with a
   per-fixture `app` label; read back with
   `GET /loki/api/v1/detected_labels?query={app="<fixture>"}&start=<t-1h>&end=<t+1h>`.
   Three reps per fixture, identical answers each time.

Columns: `family`, `n`, the reference's `cardinality`, the instrument,
the note. **This block is parsed**, not just read:
`crates/pulsus-read/tests/detected_labels_cardinality.rs` requires every
disagreeing row here to appear in the TSV with the same numbers and the
same instrument, and every agreeing row to appear in the TSV's header as
a last-agreeing witness and NOT as a row.

```pulsus-261-detected-labels-capture
pod-	7707	7707	container	last agreeing witness; the sketch is still sparse
pod-	7708	7640	container	this family's sparse -> dense flip
svc-	4532	4532	container	last agreeing witness
svc-	4533	4532	container	sparse-key collision, BELOW the v{i} family's 5328
instance-	7708	7720	library	the same n as the pod- row, a different answer
10.42.0.	7708	7700	library	the same n again, a third answer
```

**Two instrument hazards, both hit while measuring:**

- **`Estimate()` mutates the sketch.** In sparse mode it calls
  `mergeSparse()`, which drains `tmpSet` and therefore delays the
  `maybeToNormal()` check (`hyperloglog.go:76-83`, `:161-165`). Scanning
  incrementally — one sketch, `Estimate()` after every insert — reports
  `pod-`'s first divergence at **8192** (→ 8193), where the correct
  fresh-sketch-per-`n` answer is **7708** (→ 7640). Only
  fresh-sketch-per-`n` is valid; any future re-capture must do the same.
  **8192 is not a coincidence and is worth knowing on its own:** sparse
  mode returns `uint64(linearCount(2^25, 2^25 - count))`
  (`hyperloglog.go:161-165`, `utils.go:31-34`), which truncates back to
  `count` for every `count < 8192` and first misses at `count = 8192`,
  where it returns 8193. Re-derived from those lines directly. An
  incremental scan keeps the sketch sparse for longer (that is the
  hazard), so what it actually finds is the linear counter's own ceiling
  rather than the family's divergence point.
- **Insertion order is not fixed by the reference.** The ingester
  returns each label's values from a Go map (`ingester.go:1710-1717`),
  so the querier inserts them in an unspecified order. Checked
  explicitly: inserting each family's values in lexicographic order
  instead of numeric changes none of the values above, and the three
  container reps agreed. So the captured numbers are not order
  artifacts — but a future capture at a different `n` should re-check
  rather than assume.

## Provenance markers (issue #352)

Every `eval`/`eval_fail` directive in `corpus/` carries a provenance
marker: a `# provenance:` line at the top of the file (the file default)
or immediately above a directive (a row override). `check_e_*` in
`crates/pulsus-read/tests/logqltest_provenance.rs` enforces it.

| marker | meaning |
|---|---|
| `captured` | the expectation was taken from the pinned reference container |
| `derived` | hand-derived from documented semantics, not captured |
| `divergence(<ledger-id>)` | a PINNED divergence; the row records what PulsusDB does *instead of* the reference, and must never be re-captured. The id must name a `### \`id\`` heading in `docs/benchmarks/logs-differential-ledger.md` |
| `ported(<source>)` | carried over from another fixture that has its own live comparison |

### What a marker is, and what no mechanism can check

**A replay validates the VALUE, not the provenance.** This is the point
to hold on to, because it is easy to read a green replay leg as "the
capture claims have been checked". It cannot be:

- a **hand-authored value that happens to be correct passes** any replay;
- a **genuine capture that has gone stale fails** one.

"This was captured from the reference rather than hand-authored" is a
fact about what happened at capture time. Nothing we can build
re-establishes it. Issue #352's two known instances sit on opposite sides
of that line: the *never true* one was a PROVENANCE failure caught only
incidentally, because its value was also wrong — had the false capture
been accidentally right, nothing would have flagged it — while the *went
stale* one is a pure value failure, which is the class a replay owns.

So the marker does the one checkable thing: it makes each row's claim
explicit and counted, so an unmarked row cannot enter the corpus
unnoticed. **`unmarked` is asserted at zero, not reported** — a census of
what we have cannot detect what nobody marked, so it has to be a gate. A
new corpus file lands unmarked and the check fails. That default exists
because the defect reproduced itself while being described: the issue was
filed at "26 of 31 files" and was "27 of 32" by the time it was picked
up, a new file having arrived carrying an unchecked claim.

### Counts

**Deliberately not restated here.** The per-class directive counts —
`captured`, `derived`, `divergence(...)`, `ported(...)`, `unmarked`, and
the total — are pinned as constants in
`crates/pulsus-read/tests/logqltest_provenance.rs` (`check_e_*`), which
derives them from this corpus and asserts them. A second copy in this
document could only ever drift from that one, and a mechanism to detect
the drift would be apparatus guarding apparatus. Read the constants.

The figure that carries meaning rather than scale is **`unmarked`, which
is asserted at zero** — a new corpus file lands unmarked and the check
fails.

### Replayable is NOT the same number as captured

A live replay leg (issue #352 step 2) reads these markers to decide what
it may compare. It does not verify them.

**`captured` and `replayable` are different figures and must never be
read as one** — the marker says where a value came from, not whether a
replay can check it. Both are pinned in
`crates/pulsus-read/tests/logqltest_replay.rs` (`REPLAYABLE`,
`UNREPLAYED_BY_REASON`), asserted against the classification, with an
example row per reason.

The gap between them is not a shortfall. Every excluded row falls into
one of five classes, each a decision:

- **config-delta file** — the capture needed a container config the CI
  oracle does not run (`b12`/`b14` need `discover_log_levels: false`,
  which `ci/logql/config.yaml` does not carry), so a replay there is
  inconclusive.
- **our-error-text (`eval_fail`)** — the expectation is PulsusDB's error
  text, not a reference value; the reference's rejection is pinned by the
  registry disposition and the status-only differential.
- **`ported(...)`** — not a capture claim; covered by the source
  fixture's own live comparison.
- **`divergence(...)`** — records what PulsusDB does INSTEAD of the
  reference, so replay and comparator would be one source and a "fix"
  would erase the divergence.
- **`derived`** — not a capture claim.

**`REPLAYABLE` is an upper bound, not a measurement.** A known class sits
inside it: rows the reference cannot reproduce against itself (Go
map-order in its own output, same-timestamp tie order, `approx_topk`
above its retention cap), where the corpus pins a deterministic choice
the reference does not make. Nothing marks them and no list exists —
fabricating one would be worse than saying there is none, since a wrong
exclusion list reads exactly like a right one. The replay should surface
them as flapping failures and they should be marked from that evidence.

## Issue #249 — structured metadata on the METRIC path (`b25_structured_metadata.test`)

- **Image:** `grafana/loki:3.7.4`. Identity read from the RUNNING process
  (`/loki/api/v1/status/buildinfo` →
  `{"version":"3.7.4","revision":"b318f282","branch":"release-3.7.x","buildUser":"root@buildkitsandbox","buildDate":"2026-07-22T03:46:58Z"}`),
  not from a header. Captured 2026-08-11 in ONE run against a
  freshly-created container: an earlier run against a container that
  already held the fixture doubled every count, which is exactly the
  contamination this note exists to make visible.
- **Config:** all-in-one filesystem mode, `allow_structured_metadata: true`,
  **`discover_log_levels: false`** — non-optional: with the default the
  distributor attaches a `detected_level` structured-metadata entry to
  every entry, which would appear in every merged label set below and make
  every value here wrong in the same direction. Also
  `split_queries_by_interval: 0` (issue #301), so the query frontend
  evaluates the range request as asked rather than a step-aligned rewrite
  of it.
- **`CONFIG_DELTA_FILES`:** `b25` IS a config-delta file. Unlike `b20`,
  where the injected level only adds a label the replay strips, here the
  injected `detected_level` is *structured metadata* and this file's whole
  subject is what structured metadata does to the label set — so the
  injection changes the ANSWER, as it does for `b12`/`b14`.
- **Base timestamp:** `1786440799000000000`. Every offset in the `.test`
  file is relative to it; the raw bodies below carry the absolute stamps.

### The push payload

One `POST /loki/api/v1/push`, `Content-Type: application/json`. Entries
carrying metadata use the three-element form `[ts, line, {k: v}]`; the
metadata-free entry uses `[ts, line]`.

| stream | entries (offset, line, structured metadata) |
|---|---|
| `{app="x", fp="1", service_name="sm"}` | `+10s "alpha" {"n":"10","trace":"a"}`; `+20s "beta" {"n":"20","trace":"bb"}`; `+30s "gamma"` (none) |
| `{app="y", fp="2", service_name="sm"}` | `+40s "delta" {"app":"SMVAL","trace":"a"}` |
| `{fp="3", service_name="sm2"}` | `+10s "trace=z q=7" {"trace":"a"}` |
| `{fp="4", service_name="sm3"}` | `+10s "boomline" {"__error__":"boom"}` |
| `{fp="5", service_name="sm4"}` | `+10s "detline" {"__error_details__":"det"}` |

### Per case: the query, the grid, the status and the RAW response body

Read by the capture script and pasted verbatim; the `stats` block is
elided (it carries timings, which are not values).

| case | query | grid | status |
|---|---|---|---|
| `sm-filter-eq` | `count_over_time({service_name="sm"} | trace="a" [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","trace":"a"},"value":[1786440859,"1"]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"value":[1786440859,"1"]}]}}` |
| `sm-filter-neq` | `count_over_time({service_name="sm"} | trace!="a" [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","trace":"bb"},"value":[1786440859,"1"]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"value":[1786440859,"1"]}]}}` |
| `sm-filter-re` | `count_over_time({service_name="sm"} | trace=~"a.*" [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","trace":"a"},"value":[1786440859,"1"]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"value":[1786440859,"1"]}]}}` |
| `sm-filter-nre` | `count_over_time({service_name="sm"} | trace!~"a.*" [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","trace":"bb"},"value":[1786440859,"1"]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"value":[1786440859,"1"]}]}}` |
| `sm-filter-num` | `count_over_time({service_name="sm"} | n > 15 [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","trace":"bb"},"value":[1786440859,"1"]}]}}` |
| `sm-by` | `sum by (trace) (count_over_time({service_name="sm"}[5m]))` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"trace":"a"},"values":[[1786440829,"1"],[1786440859,"2"]]},{"metric":{"trace":"bb"},"values":[[1786440829,"1"],[1786440859,"1"]]}]}}` |
| `sm-without` | `sum without (trace) (count_over_time({service_name="sm"}[5m]))` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm"},"values":[[1786440859,"1"]]}]}}` |
| `sm-line-format-label` | `count_over_time({service_name="sm"} | line_format "t={{.trace}}" | logfmt [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","t":"a","trace":"a"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","t":"bb","trace":"bb"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","t":"a","trace":"a"},"values":[[1786440859,"1"]]}]}}` |
| `sm-line-format-bytes` | `bytes_over_time({service_name="sm"} | line_format "{{.trace}}" [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","trace":"a"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","trace":"bb"},"values":[[1786440829,"2"],[1786440859,"2"]]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"values":[[1786440829,"0"],[1786440859,"0"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"values":[[1786440859,"1"]]}]}}` |
| `sm-label-format-src` | `count_over_time({service_name="sm"} | label_format t=trace [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","t":"a"},"value":[1786440859,"1"]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","t":"bb"},"value":[1786440859,"1"]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"value":[1786440859,"1"]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","t":"a"},"value":[1786440859,"1"]}]}}` |
| `sm-label-format-dst` | `count_over_time({service_name="sm"} | label_format t=trace | label_format trace="z" [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","t":"a","trace":"z"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","t":"bb","trace":"z"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm","trace":"z"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","t":"a","trace":"z"},"values":[[1786440859,"1"]]}]}}` |
| `sm-unwrap` | `sum_over_time({service_name="sm"} | unwrap n [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","service_name":"sm","trace":"a"},"values":[[1786440829,"10"],[1786440859,"10"]]},{"metric":{"app":"x","fp":"1","service_name":"sm","trace":"bb"},"values":[[1786440829,"20"],[1786440859,"20"]]}]}}` |
| `sm-unwrap-by` | `quantile_over_time(0.5, {service_name="sm"} | unwrap n [5m]) by (trace)` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"trace":"a"},"values":[[1786440829,"10"],[1786440859,"10"]]},{"metric":{"trace":"bb"},"values":[[1786440829,"20"],[1786440859,"20"]]}]}}` |
| `sm-drop` | `count_over_time({service_name="sm"} | drop n [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm","trace":"a"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm","trace":"bb"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"values":[[1786440859,"1"]]}]}}` |
| `sm-keep` | `count_over_time({service_name="sm"} | keep trace [5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"trace":"a"},"values":[[1786440829,"1"],[1786440859,"2"]]},{"metric":{"trace":"bb"},"values":[[1786440829,"1"],[1786440859,"1"]]}]}}` |
| `sm-bare` | `count_over_time({service_name="sm"}[5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"x","fp":"1","n":"10","service_name":"sm","trace":"a"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","n":"20","service_name":"sm","trace":"bb"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"x","fp":"1","service_name":"sm"},"values":[[1786440829,"1"],[1786440859,"1"]]},{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"values":[[1786440859,"1"]]}]}}` |
| `sm-by-empty` | `sum by () (count_over_time({service_name="sm"}[5m]))` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1786440829,"3"],[1786440859,"4"]]}]}}` |
| `sm-absent` | `absent_over_time({service_name="sm"}[5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"service_name":"sm"},"values":[[1786440799,"1"]]}]}}` |
| `sm-collide-stream` | `count_over_time({app="y"}[5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"y","app_extracted":"SMVAL","fp":"2","service_name":"sm","trace":"a"},"values":[[1786440859,"1"]]}]}}` |
| `sm-collide-parser` | `count_over_time({service_name="sm2"} | logfmt [5m])` | instant at +60s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"fp":"3","q":"7","service_name":"sm2","trace":"a","trace_extracted":"z"},"value":[1786440859,"1"]}]}}` |
| `sm-reserved-err` | `count_over_time({service_name="sm3"}[5m])` | instant at +60s | 400 |
|  |  |  | `pipeline error: 'boom' for series: '{__error__="boom", fp="4", service_name="sm3"}'.
Use a label filter to intentionally skip this error. (e.g | __error__!="boom").
To skip all potential errors you can match empty errors.(e.g __error__="")
The label filter can also be specified after unwrap. (e.g | unwrap latency | __error__="" )` |
| `sm-reserved-details` | `count_over_time({service_name="sm4"}[5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"fp":"5","service_name":"sm4"},"values":[[1786440829,"1"],[1786440859,"1"]]}]}}` |
| `sm-selector-not-index` | `count_over_time({trace="a"}[5m])` | range +0s..+60s step 30s | 200 |
|  |  |  | `{"status":"success","data":{"resultType":"matrix","result":[]}}` |

Three further captures, taken in the same session against the same
container and the same fixture:

| case | query | grid | status | result |
|---|---|---|---|---|
| `ac6-count-instant` | `count_over_time({service_name="sm"}[5m])` | instant at +60s | 200 | `{app="x",fp="1",n="10",service_name="sm",trace="a"} 1`; `{app="x",fp="1",n="20",service_name="sm",trace="bb"} 1`; `{app="x",fp="1",service_name="sm"} 1`; `{app="y",app_extracted="SMVAL",fp="2",service_name="sm",trace="a"} 1` |
| `ac6-rate-instant` | `rate({service_name="sm"}[5m])` | instant at +60s | 200 | the same four label sets, each `0.0033333333333333335` |
| `ac6-bytes-instant` | `bytes_over_time({service_name="sm"}[5m])` | instant at +60s | 200 | `…n="10"…` 5; `…n="20"…` 4; `{app="x",fp="1",service_name="sm"}` 5; `…app_extracted="SMVAL"…` 5 |
| `sm-reserved-err-range` | `count_over_time({service_name="sm3"}[5m])` | range +0s..+60s step 30s | 400 | `pipeline error: 'boom' for series: '{__error__="boom", fp="4", service_name="sm3"}'.` … |
| `sm-collide-stream-alone` | `count_over_time({service_name="sm"} \| app_extracted="SMVAL" [5m])` | range +0s..+60s step 30s | 200 | `{app="y",app_extracted="SMVAL",fp="2",service_name="sm",trace="a"}` at +60s = 1 |

The three `ac6-*` rows are NOT in the `.test` file: they are the
bare-instant shape, which plans `client == None` and so takes the
SQL-pushdown path, which `logqltest`'s runner cannot hold (`eval_leaf`
refuses a plan with no client aggregation). They are asserted instead by
`pushdown_and_client_agree_with_the_reference_on_metadata_series`
(`src/logql/exec/pushdown_instant.rs`), which compares the pushdown re-grouping against
BOTH these captured values and `run_client_agg_rows` — so joint wrongness
of the two internal paths cannot pass.

### Two cases the DSL cannot express, and where they went instead

- **`sm-reserved-err`** is captured at instant (400) and again at range
  (400, byte-identical body). The `.test` file uses the RANGE form,
  because the instant form plans to the pushdown path the runner refuses.
  The pushdown path's own copy is
  `a_metadata_error_fails_the_pushdown_query_too` (`src/logql/exec/pushdown_instant.rs`).
- **`sm-selector-not-index`** — that a metadata key in the STREAM SELECTOR
  matches no stream — is NOT in the corpus. `logqltest`'s store feeds every
  loaded row to the leaf and never applies the selector (`eval_leaf`), so
  a "matches nothing" case there would pass for the wrong reason. It is
  asserted at the layer that actually decides it,
  `a_structured_metadata_key_in_the_selector_resolves_against_the_stream_index`
  (`tests/sql_snapshots.rs`), against the stage-1 SQL. The reference's own
  answer — an empty matrix for `count_over_time({trace="a"}[5m])` over
  this fixture — is in the table above.

### `scope_structured_metadata` is no longer deferred

The Batch-0 deferral (below, §"Deferred to later batches") named
`scope_structured_metadata` as needing "per-entry structured-metadata
modelling, not yet in the DSL". The DSL now has it: an `sm{...}` token
after a sample's offset, parsed by the same `parse_labelset` the stream
header uses and rendered by the same `labels_to_json`. See
`the_sm_dsl_token_round_trips_and_sm_braces_escape_a_literal_body`.

## Issue #277 — the per-variant series cap (`b21_variant_series_cap.test`)

- **Image:** `grafana/loki:3.7.4`, digest
  `sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`.
  Identity read from the RUNNING process
  (`/loki/api/v1/status/buildinfo` →
  `{"version":"3.7.4","revision":"b318f282","branch":"release-3.7.x",...}`),
  not from a header. Captured 2026-08-12 against a freshly-created
  container on a private port.
- **Config delta:** `limits_config.enable_multi_variant_queries: true`
  (`ci/logql/config.yaml`, the same file `b10`/`b13` use) — the bare
  container 400s every `variants(...)` query with `multi variant queries
  are disabled for this instance`. `b21_variant_series_cap.test` is
  therefore in `CONFIG_DELTA_FILES` and no row of it is replayed live.
- **Dataset:** one stream `{service_name="v277"}`, 501 lines `id=<N>`,
  100 ms apart, id `N` at DSL offset `(N+1)*100ms` (so id 0 at `100ms`,
  id 500 at `50100ms`). Every line is inside the `[1m]` window at the
  `at 60s` instant.
- **Anchoring:** DSL `at 60s` was mapped to a wall clock instant on an
  exact 60 s boundary, so the container's `/query_range` grid points
  coincide with the DSL's — the `b15` anchoring rule, and it is what makes
  the range cases' captured points correspond to DSL offsets at all.
- **Reaching a group count:** by filtering the **COMMON** range,
  `{service_name="v277"} | logfmt | id < N [1m]`. A bare variant's own
  selector and filters are dead syntax (`b13_variants.test` case 3), so
  filtering inside a variant changes nothing.
- **Query shape:** variant 0 is `sum by (id) (count_over_time(C))` — one
  series per surviving group, so it is the variant that walks the cap —
  and variant 1 is `sum(count_over_time(C))`, exactly one series, so it is
  the variant that survives a skip.

### Generated, never transcribed

Every expectation in the file was written by a script that reads the
container's JSON response and renders corpus lines from it (the
"generate the literal from the bytes" rule). The label sets drop
`detected_level`/`detected_level_extracted`, which PulsusDB's label model
has no analogue for; values are unaffected.

### The measured boundary

| grid | 498 | 499 | 500 | 501 |
|---|---|---|---|---|
| instant | served | served | served | **variant 0 skipped + warning** |
| range, `from 60s to 120s step 30s` | served | served | **variant 0 skipped + warning** | variant 0 skipped + warning |
| range, `from 60s to 60s step 30s` (single point) | — | served | served | variant 0 skipped + warning |

The skipped variant is removed **entirely**, never truncated, and the
status is **200** on every skip. The message is
`maximum of series (500) reached for variant (0)` — note *"maximum of
series"*, which is **not** the plain query's *"maximum number of
series"*.

**The single-step row is a correction to the plan's wording**, which said
the reference skips at range-500 "at a single step as well as many". It
does not: measured on this dataset a single-point grid serves 500. That is
exactly what the missing `!ok` guard predicts —
`multiVariantVectorsToSeries` (`pkg/logql/engine.go:474-508 @ v3.7.4
b318f282`) tests `len(sm[variantLabel]) >= maxSeries` **before** looking up
whether the incoming point's series already exists, so the delete can only
fire when a later grid point revisits an already-counted series. Its own
sibling `vectorsToSeriesWithLimit` (`:440-471`) has that guard.

PulsusDB applies `> 500` uniformly, so it serves the range-500 case the
reference drops (case 8). See
`docs/benchmarks/logs-differential-ledger.md` entry (d).

### The root-only rule, and the pair that pins it

Corpus cases 3 and 10 differ **only** by a trailing `+ 1` and land on
opposite verdicts:

- case 3, `variants(…) of (…)` at 500 common groups → **200**, 501 result
  series across two variants, no warning;
- case 10, the identical expression `+ 1` → **400**
  `maximum number of series (500) reached for a single query; consider
  reducing query cardinality by adding more specific stream selectors,
  reducing the time range, or aggregating results with functions like
  sum(), count() or topk()`.

Both captured. The cause is in the reference's own dispatch: it
type-switches on the **root** expression (`pkg/logql/engine.go:321-322 @
v3.7.4 b318f282`, "A VariantsExpr is a specific type of SampleExpr, so
make sure this case is evaluated first") into `evalVariants` →
`JoinMultiVariantSampleVector`, which caps per variant; every other root
goes to `JoinSampleVector` and its plain cap.

## Issue #278 — the pushed-down line filters (`b26_line_filter_pushdown.test`)

### What changed in the runner, and what the DSL contract now says

Before this issue the runner compiled a query's pipeline with
`CompiledPipeline::compile` and evaluated that. The planner splits a
pipeline's line filters in two — a filter that precedes the first
line-REWRITING stage and carries no `ip(…)` alternative is rendered into
stage-3 SQL by `plan::compile_line_filters`, and `compile` then returns
`Ok(None)` for exactly those (`pipeline.rs:1032-1037`) so the engine does
not evaluate them twice. The runner executes no SQL, so those filters
were **not applied at all**: a row `{x="y"} |= "foo"` returned every
loaded line and passed, because its expectation had been captured through
the same hole.

**The contract now.** Every leg — streams, metric and `detected` — calls
`plan()` first and evaluates the PLANNED pipeline, compiled through the
one seam `compile_for_corpus` → `CompiledPipeline::compile_client_side`,
which keeps the pushed filters. The seam then compares the compiled
line-filter count against the stage list it was handed and fails loudly
if they differ, because an elided filter produces no error of its own.

**Unchanged:** the stream SELECTOR is still not re-applied. The real
engine resolves matchers in stage-1 SQL, which this runner does not
execute, so "dataset == query scope" still holds and every section must
still load exactly what its query selects.

**What this models, and what it does not.** The engine's answer is
`stage-3 SQL predicate ∘ client pipeline`; the runner's is `client
pipeline with every filter`. Those agree on the rows selected only
insofar as ClickHouse's `position`/`match` and the Rust `LineMatcher`
agree. A dialect divergence between the two is **invisible to this
corpus by construction** and is owned by `re2_screen_differential.rs`,
`logql_regex_accept_matrix.rs` and the regex-dialect doc (#336/#369). A
green corpus must not be read as covering it.

### The one leg that is refused rather than answered

`VariantArena::build` compiles the variants COMMON pipeline itself
(`variants.rs`), with the pushdown active — correct in production, where
stage-3 SQL applies those filters, and wrong here. That call is below the
runner's reach, so a `variants(...)` whose COMMON range carries a
pushable line filter is now a **loud refusal naming issue #278**, in the
idiom of `reject_metadata_for_label_leg`. It is a named DSL limitation,
not coverage: the pushed-common case stays uncovered hermetically,
exactly as `b13_variants.test`'s W11/W12 notes already recorded, and the
refusal makes that boundary loud instead of silent. Cover it on the live
path.

### Zero committed rows moved — and why that is not "this was harmless"

Measured over the whole corpus: no committed expectation changed under
the fixed chain. The reason is not luck. Three committed files document
authors inserting `| decolorize`, or a label filter on the variants
common side, **specifically to defeat the pushdown** so the runner would
evaluate the filter at all — `b24_string_escapes.test`,
`b1_parsers_filters.test` and `b13_variants.test`, each quoted in
`b26`'s own header and pinned by
`logqltest_corpus.rs::the_pushdown_corpus_names_the_rows_written_around_the_defect`.
The workaround was still spreading week by week while the count of rows
on the pushed path stayed at zero. The corpus was clean because people
kept stepping around a hole, which is precisely why the gate had to exist
before anyone stopped.

### Capture transcript (2026-08-13)

- **Image:** `grafana/loki:3.7.4`, digest
  `sha256:87f0a067673756a3cede1bcbf0c74875f7df9b09fddb53e399d0c576f756cfcc`,
  container `pulsus-c278-loki` on a private port. Identity read from the
  RUNNING process, not from a header:

  ```
  $ curl -s http://localhost:13278/loki/api/v1/status/buildinfo
  {"version":"3.7.4","revision":"b318f282","branch":"release-3.7.x",
   "buildUser":"root@buildkitsandbox","buildDate":"2026-07-22T03:46:58Z",...}
  ```

- **Config delta:** none of its own. Booted on `ci/logql/config.yaml`,
  the same file the CI oracle runs, so `b26_line_filter_pushdown.test` is
  **not** in `CONFIG_DELTA_FILES` and every row of it is replayed live.
- **Generated, never transcribed.** A throwaway probe parsed the
  committed `.test` file with the corpus's OWN parser
  (`logqltest::runner::parse_file`), pushed each section's `load` at the
  offsets that file spells, and rendered the expected lines from the
  container's response bytes. So the pushed bodies cannot drift from what
  is committed, and no expected line was typed by hand.
- **Query shape mirrors the replay leg exactly** —
  `/loki/api/v1/query_range` with `start` at the slot, `end` at
  `slot + span + 1`, `limit=5000`, `direction=forward`, and
  `detected_level` stripped — i.e. `logqltest_replay.rs`'s `query_case`,
  so the nightly leg reproduces what was captured rather than something
  adjacent to it. Each section was pushed into its own 40 s slot behind
  its own sentinel stream, the same barrier the replay leg uses.

### The eight rows, and what each discriminates

| row | shape | discriminates |
|---|---|---|
| P1 | `\|= "…"` | contains, pushed |
| P2 | `!= "…"` | not-contains, pushed |
| P3 | `\|~ "…"` | regex, pushed |
| P4 | `!~ "…"` | not-regex, pushed |
| P5 | `\|= "a" or "b"` | a pushable `or` group (no `ip` alternative) |
| P6 | `\|= "…" \| json` | a parser does not rewrite the line, so the filter still pushes |
| P7 | `\|= "…" \|= ip("…")` | the SPLIT: one filter to SQL, one client-side |
| P8 | `\|= "…" \| line_format "…" \|= "…"` | the other SPLIT: pushed head, post-rewrite tail |

Every section loads at least one line its filter excludes — asserted
mechanically by
`logqltest_corpus.rs::every_pushdown_corpus_row_excludes_at_least_one_loaded_line`,
because a row whose filter excludes nothing is exactly the row that
passed on the blind path and measured nothing.

### The replay slot budget this file spent (the fixed-slot scheme, retired)

**This section is a record of a mechanism that no longer exists, kept in
the past tense rather than deleted.** The ceiling described below was hit
twice, and that record is the argument for having removed it; the section
that follows describes what replaced it. Its capacity figures are the
retired scheme's and are no longer counted against any constant.

Eight reachable rows pushed `SLOT_SECS * REACHABLE` past `FIRST_SLOT_AGE`,
and `SLOT_SECS`'s lower bound (`2 × the widest reachable case`) was
already exactly spent, so `FIRST_SLOT_AGE` had to move. It did, and the
cost was the nightly leg's own wall-clock headroom before the OLDEST slot
aged out of `INGESTION_WINDOW` mid-run. That failure mode used to surface
as "N of the replayed rows disagree with the reference", sending the
reader after captures that are fine; it is now named at the point of
failure by an end-of-run re-query of slot 0's sentinel, opening
`PRECONDITION FAILURE, NOT A CORPUS FAILURE` — the one part of this
paragraph that survives unchanged. What remained free was
`REMAINING_SLOTS`, recomputed from the three constants and asserted, not
stated.

**And the budget those slots come out of was re-measured, because this
issue was the first to spend it.** `INGESTION_WINDOW` was measured on a
ladder that steps from 2.5 h straight to 3 h, and the constant took the
3 h end; the wall is actually between 9640 s and 9700 s. Measured on a
FRESH container from the pinned digest and `ci/logql/config.yaml`, one
push carrying every age, queried ten seconds later:

| age at push | 9000 | 9240 | 9300 | 9360 | 9500 | 9600 | 9640 | 9700 | 9800 |
|---|---|---|---|---|---|---|---|---|---|
| served | yes | yes | yes | yes | yes | yes | yes | **no** | no |

It behaves as a fixed age rather than a moving absolute time: an entry
pushed at age 9600 s stopped being served between 30 s and 60 s of wall
clock, while one at 9000 s was still served after 421 s. So an entry
placed at age `A` survives roughly `SERVED_HORIZON - A` seconds, and
`SERVED_HORIZON` is committed as 9600 s — below the last age measured
served, i.e. a floor on the wall rather than an estimate of it.

The consequence is worth stating plainly for whoever grows the corpus
next: **free slots and run margin are the same resource.** The ceiling is
`MAX_REACHABLE_ROWS`, computed in `logqltest_replay.rs` as
`(SERVED_HORIZON - SLOT_SECS - RUN_MARGIN) / SLOT_SECS`, and checked at
compile time against `REACHABLE` rather than written down. The leg
occupied 231/234 of it — **98.7% occupied, three rows from the wall.**

That is not `SERVED_HORIZON / SLOT_SECS`, which is 240 slots and ignores
both the slot the oldest case occupies and the wall clock the run needs
after placing it. This paragraph said 240 slots when the horizon work
first landed, which reads as 96% occupancy and invites someone to add
rows into space that does not exist; #278's round-1 review caught the
figure and round 2 caught that its replacement was still TYPED. Every
capacity figure quoted above WAS counted against the constants that
produced it, by
`logqltest_replay.rs::the_quoted_capacity_figures_are_counted_so_a_stale_one_cannot_compile`,
which reads this file as well as its own source. Those constants are gone
and these figures are now history, so that test no longer counts them; it
counts the successor scheme's, named in the next section.

The remaining lever was `SLOT_SECS`, bounded below by twice the widest
reachable case and exactly spent — so, the paragraph concluded, the next
addition that did not fit needed a narrower widest case, not a larger
`FIRST_SLOT_AGE`.

**Three rows from the wall was three rows from the wall.** Issue #388's
sixteen reachable rows landed on top of these eight and the merged tree
did not compile: `REACHABLE` came out at 247 against a ceiling of 234,
thirteen over, with `cargo build --tests -p pulsus-read` reporting the
compile-time ceiling assertion first and the `234_usize - 247_usize`
underflow in `REMAINING_SLOTS` second. Both fire; the ordering is stated
here because a previous account of it had them the other way round. That
is what the next section replaced, and the conclusion quoted just above
is the sentence it falsified: rows were never the scarce resource.

### The replay placement, and why the fixed slot went (issue #388)

**How `REACHABLE` reached 247, since `logqltest_replay.rs` may not spell
it out.** The merge base had 223. Issue #278 added 8 reachable rows and
issue #388 added 16, and the two shares are disjoint — different corpus
files, different rows — so the merged figure is `223 + 8 + 16 = 247`.
That is the whole reason the rebase conflict could not be resolved by
picking a side: either parent alone gives a figure that is wrong by the
other's contribution and looks entirely plausible.

Sixteen more reachable rows arrived and there was nothing left to give:
the fixed slot could not shrink and the ceiling was three rows away, so
what changed was the UNIT the budget is kept in. **The scarce resource is
seconds of corpus span, not rows.**

Each reachable case now takes its own sample span plus a gap of
`max(MIN_GAP_SECS, that span)`, laid out end to end by
`logqltest_replay.rs::place`. A single-entry case — 146 of the 247 are
one — costs `MIN_GAP_SECS` and nothing more, where the fixed slot billed
it at the widest case's rate. Measured over the corpus: the cases' own
spans sum to 885 s and their gaps to 4940 s, so the placement occupies
5825 s of a 9400 s budget (`SERVED_HORIZON - RUN_MARGIN - MIN_GAP_SECS`),
with 3575 s free at that merge.

Issue #507 moved it: `b27_logfmt_token_scan.test` and
`b28_reserved_names.test` add single-entry streams cases, and the
`b23_json_raw_read.test` rows that became divergences left the slice.
Issue #1116 moved it again, with the signed-number cases of
`b1_parsers_filters.test`. The
placement now occupies **7478/9400 s**, i.e. **79.6% occupied**, with 1922 s
free — about **96 more zero-span rows** before anything has to be
narrowed (`cargo test -p pulsus-read --test logqltest_replay the_placement
-- --nocapture` prints the line).

Three things follow, and each is a check rather than a sentence:

* **`FIRST_SLOT_AGE` is no longer a lever.** It is derived from
  `PLACED_SPAN_SECS`, and the layout test asserts it equals the total
  `place()` MEASURES over the live corpus — not merely the constant
  beside it, which a hand-typed age would also satisfy. The oldest
  entry's survival budget is `SERVED_HORIZON - FIRST_SLOT_AGE` = **3775
  s**, against 240 s under the previous setting and 0 s at the value this
  issue's own branch had reached before the rebase reverted it.
* **The separation floor is carried over unweakened.** The retired rule
  was `2 × widest ≤ SLOT_SECS`; with `SLOT_SECS = 2 × MIN_GAP_SECS` that
  is exactly `widest ≤ MIN_GAP_SECS`, which the layout test asserts from
  the corpus. Per case the realised gap is `max(MIN_GAP_SECS, span)`,
  which is at least the case's own span again.
* **The budget that is CHECKED and the timestamps that are PUSHED come
  from one function.** `place()` has exactly two callers — the layout
  test and the live leg — where the fixed slot had two separate
  expressions that agreed only by inspection. The live leg also asserts
  the total against `PLACED_SPAN_SECS` before it pushes anything, because
  the layout test is a different test and may not have run.

`PLACED_SPAN_SECS` is a committed measurement of a walked corpus, exactly
as `REACHABLE` is: any corpus edit that moves a load span reddens the
layout test with the new figure in the message. Commit what the test
prints. Never edit a corpus row to make the constant match.

### The `bNN` prefix, and why nothing was renamed (issue #388)

Issue #388's two files are `b25_pattern_expr_reject.test` and
`b26_json_expr.test`, and both prefixes were already in use. Neither file
was renamed. The `bNN` prefix is a human batch label with **no machine
meaning** — discovery is `read_dir` plus a sort on the full file name and
nothing parses the prefix — and duplicates are already normal: six
families duplicate on disk today. The rule, the current list and the test
that recomputes it from disk live in `corpus/README.md`.
