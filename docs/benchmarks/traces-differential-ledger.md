# Traces differential divergence ledger

**Parts of this document describe the previous trace search engine, which issue #602 part 2c-2b deleted — its test binaries, goldens and benches in part 2c-2b-1, its code and the unit tests inside it in part 2c-2b-2 — and the previous trace metrics and service-graph SQL, which #602 part 3a deleted; the search route's design is `docs/TraceQL/sql-schema.md` §5.2–§5.3.** **Parts of this document describe the schema controller, the migration catalogue and the TTL rotation, which no longer exist. The schema is now `schema/schema.sql`, built by `schema/schema.sh`; the binary creates no schema, and retention is the TTL each table is created with.** **Since #600 part 3 a projected `event`/`link` value is the last element its condition admits (`docs/api.md` §4.2); `traceql-attribute-resolves-to-one-element` below predates that and still governs the condition, the aggregates and `by()`.** The M4 traces differential (`e2e/src/traces.rs`, issue #60) gates every **Since #601 part 4b the trace store holds seven tables, not five, and the counts, targets, storage figures and statement contracts below predate it, except the clustering and sharding-key passages, which name the new tables.** `tag_bucket_values` holds each 5-minute bucket's span-attribute values per service and key, storing at most 101 distinct `(value, type)` pairs: up to 100 answer exactly, and a 101st marks the bucket overflowed. It answers a values read for a `span.<key>` whose `q` is a single filter of exactly one `resource.service.name` equality; when a whole bucket of the window is overflowed, the request is answered by the span read in a second statement — the one exception this part adds to one statement per request. `error_spans` holds the error spans' non-attribute columns; it answers a single-filter, non-structural search or non-`compare()` metrics query with a top-level `status = error` that reads only `status`, `statusMessage`, `kind`, `name`, `duration`, `span:id`, `trace:id`, `resource.service.name`, `traceDuration`, `rootName` or `rootServiceName`. Measured on g1: the store is 43.89 B/span over the seven tables (`tag_bucket_values` 0.734, `error_spans` 0.245), and between replicas an error span's columns cross once more in `error_spans`, 0.253 B/span (0.63% of the span stream), while `tag_bucket_values` replicates to every node. The current statements are `docs/api.md` §4.2 and §4.3 and `schema/schema.sql`. **Since #601 part 4c the trace store holds eight tables: `service_bucket_resources` records which resources each service's spans used in each 5-minute bucket, and answers a values read for a `resource.<key>` whose `q` is exactly one `resource.service.name` equality over the whole window (0.0019 B/span on g1, replicated to every node). A statement that keeps one row per span identity computes every value it reads from those rows inside that step, and a metrics `by()` on a resource attribute reads a label computed once per resource.**
corpus-computable TraceQL case in
`test/fixtures/traces/differential.json` against both the corpus's
by-construction expectation and the pinned reference Tempo
(`grafana/tempo:3.0.2`, digest-pinned in
`deploy/e2e/compose.single.yaml`). **The exclusion list starts empty.**

A case moves from `mode: "gated"` to `mode: "informational"` only via
the #33 triage discipline:

1. an **observed live divergence** (a failed gated run with its dumped
   repro artifact from `target/e2e-artifacts/traces-diff/`),
2. triaged **fix-our-bug vs ratify-documented-difference**, and
3. recorded here as an entry whose id the fixture case's `ledger` field
   references (a hermetic unit test in `e2e/src/traces.rs` enforces the
   fixture↔ledger link both ways).

Entries are append-only; re-gating a case removes its `ledger` reference
but keeps the entry for history.

A few of these entries are not "we chose differently" but "Tempo is wrong
here" — the swapped `^` operands, the three readers of a span's events,
the wrapping `durationMs`. Those are indexed and explained, against the
v3.0.2 source, in docs/reference-defects-we-do-not-copy.md. The evidence
stays in this file; that one only explains and points back.

## Entries

### 2026-07-16-negation-matches-missing-key

- **Case:** `neg_attr_missing_key` — `{ resource.run_id = "{R}" &&
  resource.env != "prod" }`, where a deterministic subset of the corpus
  (`trace_idx % 5 == 4`) carries no `env` resource attribute at all.
- **Observed divergence (live run, 2026-07-16):** gated run against
  `grafana/tempo:3.0.2` failed with
  `tempo_vs_corpus`: expected 14 traces, PulsusDB returned all 14, Tempo
  returned 10 — missing exactly the 4 traces whose resources lack the
  `env` key (repro artifact
  `traces-diff/single/search-mismatch-5e98104cd2edb55c.json`; query
  `{ resource.run_id = "e2e-traces-diff-2a977e5fd55b1e36" &&
  resource.env != "prod" }`).
- **Triage:** ratify-documented-difference, not a PulsusDB bug.
  PulsusDB's behavior is the committed contract — docs/api.md §4.2:
  "`!=`/`!~` on an attribute match spans **lacking the key entirely** as
  well as spans whose value differs" (the negation rule ratified on
  issue #57 and exercised by the frozen part-(a) golden
  `negated_attr.sql`). Tempo's TraceQL evaluates a comparison against a
  missing attribute as non-matching, so its `!=` excludes absent-key
  spans. Both stores agree on `!=`/`!~` whenever every span carries the
  key (`neg_attr_key_on_all` / `neg_regex_key_on_all` remain GATED and
  pass three-way).
- **Superseded on 2026-10-23 (issue #493).** Owner decision: `!=` and
  `!~` never match a span lacking the key (`docs/api.md` §4.2), the
  reference's answer above. `neg_attr_missing_key` is gated again
  (`test/fixtures/traces/differential.json`).
- **Disposition (before #493):** `neg_attr_missing_key` moved to
  `mode: "informational"`. PulsusDB stays hard-gated against the
  corpus expectation under our documented rule (a PulsusDB regression
  on this case still fails the scenario); only the Tempo comparison is
  reported as an informational artifact.

### `traceql-validate-re2-unknown-residual` (issues #328, #336)

- **What:** the #328 semantic validator's regex check
  (`pulsus_traceql::validate` → `pulsus_re2::re2_verdict`) is
  three-valued, and `Unknown` is ACCEPTED — deciding "RE2 rejects this"
  in-process needs an RE2-syntax parser this codebase deliberately does
  not have (the root fix is **#336**; closing #336 retires this row).
- **The `Unknown` surface, enumerated from the code** (fix round 1: the
  first version of this row listed three probed classes; the honest
  enumeration is every `Unknown` return site in
  `crates/pulsus-re2/src/lib.rs`, pinned representative-by-site by
  `every_unknown_return_site_has_a_named_class_representative` and
  covered vector-by-class in `validate-vectors.json`). Per class, the
  PINNED REFERENCE's verdict
  (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58
  700aa96880653c3d8f7`, measured on the validation-only shadow route):
  - **`lookaround`** (`(?=`, `(?!`, `(?<=`, `(?<!`) — reference **400**
    on all four (vectors `rx-u7`–`rx-u10`). The commonest member of the
    residual by far.
  - **`unicode-property`** (`\p`/`\P`, bare or inside a class) —
    verdict varies BY MEMBER, and **#400 Stage 2 split the class along
    exactly that line**: properties in RE2's fixed 202-name table are
    200 and stay `Unknown` (`\p{L}`, `rx-u17`); the rest are 400 and are
    now DECIDED in-process, so `rx-u4` and `rx-u16`
    (`\p{Alphabetic}` bare and in class position) moved
    `pulsus: accept → reject` and left the residual. The class survives
    on its in-table half alone.
  - **`trailing-backslash`** (`a\`) — reference **400** (`rx-u11`;
    jointly rejected in fact — the Rust crate rejects it too — but the
    scan defers before compiling, by design; deciding it is #336's).
  - **`nonportable-group-head`** (`(?x`, `(?u`, `(?#`, …) — reference
    **400**. **#400 Stage 2 decided the `{u, x, R}` flag members**, so
    `rx-u18` (`(?x)a b`) and `rx-u19` (`(?u:a)`) moved
    `pulsus: accept → reject`; the class survives on `rx-u20`
    (`(?#c)a`), which is a comment group and not a flag run — the
    Rust crate refuses it too, so it was already agreement everywhere
    but here.
  - **`compiled-too-big`** (`regex::Error::CompiledTooBig` — the Rust
    crate's compiled-size budget, which is not RE2's; per-member the
    verdict depends on the two engines' budgets) — the measured member
    is a reference **400** (`rx-u23`).
  - **RETIRED by #400 Stage 2 — three classes, every member decided.**
    `over-max-repeat` (`{n}` above `kMaxRepeat = 1000`, `rx-u5`),
    `repetition-of-repetition` (`a**`, `a{2}{3}`, `a*??`,
    `rx-u6`/`rx-u21`/`rx-u22`) and `rust-only-escape` (`\u`, `\U`,
    `rx-u12`/`rx-u13`) were each a reference **400** in every member,
    and `pulsus_re2::re2_definitely_rejects` — which `re2_verdict` now
    consults before the scan — decides all of them. They are gone from
    `UNKNOWN_CLASSES` in `validate_corpus.rs`; their vectors remain, as
    reject/reject rows carrying no `unknown_class` and no `divergence`.
    **Ten vectors moved in all, every one toward parity**: each already
    recorded `tempo: reject, tempo_status: 400`, and
    `every_vector_reproduces_its_recorded_pulsus_verdict` now asserts
    that direction from a committed id list, so a move the other way is
    RED rather than merely reviewable.
  - **Agreement classes** — `Unknown` here AND accepted by the
    reference, so no consumer-visible divergence: `named-group`
    (`(?P<n>`, `(?<n>` — plan v3 wrongly listed this as rejected;
    re-measured 200, `rx-u3`), `literal-quoting` (`\Q…\E`, `rx-u1`),
    `octal-escape` (`rx-u2`), `boundary-escape` (`\<`/`\>`/`\b{…}` —
    the reference reads them as literals/boundary-plus-braces and
    accepts, `rx-u14`/`rx-u15`; the MEANING differs, which is the
    screen's original subject and precisely why they defer).
- **The residual SHRANK without this row's mechanism changing** (#400
  Stage 2). `check_regex` is untouched: it still rejects exactly when
  `re2_verdict` says `Rejects` and still accepts `Unknown`. What moved
  is `re2_verdict`, which consults a reject-only pre-check built from
  the REFERENCE's own parser before the scan. Closing #336 still retires
  this row; Stage 2 removed three of its classes and half of two more.
- **Which paths the residual reaches:** on search's `q=` and on the
  metrics query parameter the expression is planned and EXECUTED, so
  ClickHouse's RE2 rejects the diverging members at execution
  (`Code: 427` → #280's classifier → `400`) and only the error's origin
  and timing differ from the reference. On search's shadow `query=`,
  which is validated and never executed, **nothing catches them**: the
  request is a `200` where the reference is a `400` — for every
  reference-400 class above, lookarounds included.
- **Gates:** `pulsus-traceql/tests/validate_corpus.rs` asserts this row
  id and the vectors reference each other both ways and that every
  class above carries a vector;
  `tempo_differential.rs::validate_vectors_match_the_live_reference`
  re-measures every vector against the pinned digest, fail-closed.

### `traceql-validate-nil-spelling-conflation` (issue #328) — **RETIRED by #335 Stage B**

- **Retired 2026-08-03.** The row's own exit condition was "the fix rides
  whenever the AST next changes shape", and the Stage B grammar collapse
  is that change: `= nil` / `!= nil` now fold to a single `Exists { field,
  negated }` node carrying the polarity as a flag, so `{ name = nil }` and
  `{ !(name != nil) }` are DIFFERENT ASTs and the validator can tell them
  apart. Re-measured against the same pinned digest after the collapse:
  `{ name = nil }` 400 / reject, `{ !(name != nil) }` 200 / accept,
  `{ name != nil }` 200 / accept, `{ .a = nil }` 200 / accept,
  `{ !(.a != nil) }` 200 / accept,
  `{ !(resource.service.name != nil) }` 200 / accept — six for six.
  The over-rejection is gone; no divergence remains to record.
- **Gate:** `validate::tests::the_nil_spellings_are_no_longer_conflated`
  now pins the DISTINCTION (both the AST inequality and both verdicts), so
  a regression to the conflated shape fails rather than quietly restoring
  the divergence this row described. The `nil-d1`/`nil-d2` vectors were
  re-recorded with the matching verdicts in the same change.

The original entry, kept for the trail:

- **What:** the parser normalizes `x = nil` to `Not(Exists(x))` — and
  the double-negation spelling `!(x != nil)` produces the SAME node, so
  the two are indistinguishable to the AST-based validator. Measured at
  the pinned digest: `{ name = nil }` is a `400` (`intrinsics cannot be
  nil`) and `{ !(name != nil) }` is a `200`. PulsusDB rejects BOTH
  (vectors `nil-d1`/`nil-d2`: `tempo: accept`, `pulsus: reject`) — the
  canonical `= nil` rejection matches the reference, and the exotic
  double-negation spelling is over-rejected as the price.
- **Why deliberate (for now):** distinguishing the spellings needs a
  parser/AST change (a dedicated nil-comparison node), which churns the
  frozen corpus goldens and sits outside #328's file list; plan v1's
  premise that `Not(Exists(intrinsic))` "can only come from `= nil`"
  was measured false during implementation. Recorded here rather than
  silently absorbed; the fix rides whenever the AST next changes shape.
- **Gates:** the same vectors↔ledger link as above;
  `validate::tests::the_nil_double_negation_spelling_is_conflated_and_rejected`
  pins the conflation itself, so the row cannot outlive the AST that
  causes it.

### `traceql-pow-integer-operand-swap` (issue #335 Stage B; source located #351)

- **Where a reader meets it in the reference's source** (added on #351,
  after the v3.0.2 tree was read directly): `pkg/traceql/ast_execute.go`
  defines `intPow(base, exp int)` at `:940-942` and CALLS it as
  `intPow(rhsN, lhsN)` at `:486` (and again in the array-element path at
  `:741`) for `lhs ^ rhs` — the arguments are transposed at the call
  site, not in the helper. The float catch-all at `:652` is
  `math.Pow(lhs.Float(), rhs.Float())`, in the correct order, which is
  exactly why the condition below is load-bearing: the two paths
  disagree, and the literal's spelling picks the path. The measurements
  came first; this citation explains why they look the way they do and
  generalises past the inputs that were probed.

- **Reference behaviour (measured, `grafana/tempo@sha256:aa8df8d0…`,
  v3.0.2):** the `^` operator **swaps its operands on the INTEGER path**.
  Measured, with the folded constant read from the reference's own
  type-error message:

  | query | reference | `lhs^rhs` would be |
  |---|---|---|
  | `2 ^ 10` | 100 | 1024 |
  | `10 ^ 2` | 1024 | 100 |
  | `2 ^ 3` | 9 | 8 |
  | `5 ^ 0` | 0 | 1 |
  | `0 ^ 5` | 1 | 0 |
  | `2 ^ -1` | 1 | 0.5 |

- **The condition is load-bearing — this is NOT a blanket swap.** One
  float operand takes a correct path:

  | query | reference |
  |---|---|
  | `3 ^ 4` | **64** (swapped) |
  | `3.0 ^ 4` | **81.0** (correct) |
  | `2 ^ 10` | 100 (swapped) |
  | `2.0 ^ 10`, `2 ^ 10.0`, `2.0 ^ 10.0` | 1024.0 (correct) |
  | `4 ^ 0.5` | 2.0 (correct) |

  The same mathematical operands give opposite results, decided by the
  literal's spelling. Anyone writing "the reference's `^` swaps its
  operands" without the condition states something false for
  `2.0 ^ 10`, so the row would read as wrong and take the ledger's
  credibility with it.

- **PulsusDB behaviour:** `lhs ^ rhs` on every path. `2 ^ 10` is 1024.

- **Why deliberate:** this is a defect, not a convention. A result that
  depends on whether the user typed `3` or `3.0` cannot be relied on, and
  a user writing `2 ^ 10` means 1024. Under the standing mandate we match
  the reference except where it is wrong.

- **Consequence, stated plainly because it looks like a regression:**
  `{ .a = 2 ^ 3 ^ 2 }` is **512** for PulsusDB and **64** for the
  reference. Grouping AGREES — both are right-associative (established
  structurally; see `FieldOp::is_right_assoc`). Only the operator
  diverges.

  The merged #335 audit previously made PulsusDB answer 64 by making `^`
  **left**-associative with a correct operator: `(2^3)^2` = 8² = 64. The
  reference reaches 64 by right grouping with a swapped operator:
  `2^(3^2)` = `2^8` → 8² = 64. **Two independent errors cancelled for
  that one input.** Fixing the grammar without copying the defect
  necessarily breaks the agreement, and the agreement was never evidence
  of a shared model — a single value can only ever pin a value. That
  finding is not a criticism of the audit: seeing it took a three-term
  structural probe plus a characterisation of the operator, neither of
  which a single-value comparison can motivate.

### `traceql-event-link-operand-any-match` (issue #351)

**Owner ruling, 2026-08-05.** The row exists so the next reader can
re-decide from the evidence rather than re-derive it.

- **What PulsusDB does.** When a span-event or span-link intrinsic
  (`event:name`, `event:timeSinceStart`, `link:spanID`, `link:traceID`)
  is compared against another FIELD, the span matches if **any** of its
  events (or links) satisfies the comparison; `!=` matches only when
  **every** one does, so a span with no events at all satisfies it. Six
  probes: `{ .a = event:name }` and the three other intrinsics, plus the
  two reverse-order spellings.

- **What the reference does.** It answers the same queries from the
  **FIRST event only**. Measured against the pinned container
  (`grafana/tempo@sha256:aa8df8d0…`, v3.0.2) with a discriminating
  fixture — one positive example cannot tell "any" from "first" from
  "all", so the fixture varies WHICH event matches:

  | events on the span | `.a` holds | reference | PulsusDB |
  |---|---|---|---|
  | `evX, evY, evZ` | `evZ` (last) | no match | **match** |
  | `evP, evQ, evR` | `evP` (first) | **match** | **match** |
  | `ev1, evM, ev2` | `evM` (middle) | no match | **match** |
  | `ev7, ev8` | `evNope` | no match | no match |

  Each of those event names is individually queryable there
  (`{ event:name = "evZ" }` returns its span), so the data is fully
  indexed and present; the field-vs-field form simply consults the first
  entry. Stable across three runs.

  The negated form was measured on the same store and agrees with that
  reading from the other side: `{ .a != event:name }` returns the
  `evZ`-last and `evM`-middle spans there (their FIRST event differs, so
  the reference keeps them) and not the `evP`-first span. Ours excludes
  all three, because in each of them SOME event matches. Two independent
  confirmations of the same divergence, in opposite directions.

  **One edge the reference and PulsusDB already agree on, and the scope of
  that reading:** its `!=` also returns spans with NO events at all
  (measured — the link-only spans in the same fixture come back), which is
  the empty-set rule we implement. **That was measured for the
  FIELD-VS-FIELD form only** (`{ .a != event:name }`). For the
  attribute-versus-literal form the reference does NOT return the
  no-events span — see the two rows below — so this sentence must not be
  read wider than the form it was taken on. Within the field-vs-field
  form the disagreement is confined to spans that HAVE events and where
  the matching one is not the first.

- **Two readings recorded by issue #557, which are measurements and not
  changes.** The attribute-versus-literal negation over an event
  collection differs from the reference in two directions at once, and
  for two different reasons. Our answers are frozen live by
  `an_event_or_link_condition_matches_any_element_in_both_directions`
  (`crates/pulsus-server/tests/traces_search_live.rs`); the reference
  column is the round-1 and round-2 reviews' runs against the pinned
  container. The fixture is three spans: one whose three events carry
  `code = c1 / c2 / c3`, one whose three events are named `evX / evY /
  evZ` and carry no `code`, and one with no events at all.

  | query | PulsusDB | the reference | why they differ |
  |---|---|---|---|
  | `{ event.code = "c1" }`, `= "c2"`, `= "c3"` | the three-event span each time | the same | agree |
  | `{ event.code != "c3" }` | the evX/evY/evZ span and the no-`code` span | the c1/c2/c3 span | ALL-match against any-differs |
  | `{ event.code != "zz" }` | all three spans | the c1/c2/c3 span | our absent-key rule (`2026-07-16-negation-matches-missing-key`), reaching the event scope |

  **Superseded on 2026-10-23 (issue #493):** the owner decided to follow
  the reference here — against a literal, `!=` and `!~` on an event or
  link field match a span with any element that differs, and no span
  without one (`traceql-array-element-rule`). The 2026-09-18 decision below
  is the record it replaced; the field-versus-field rows above keep the
  all-match rule.

  **Ruled on 2026-09-18: today's answer stands, and the BASIS is what
  changed.** `!=` and `!~` on an event or link attribute are all-match — a
  span is returned only when none of its events satisfies the positive
  condition, and a span carrying no such key is returned.

  ```text
    span emits three events
      event.level = "info"     connection acquired
      event.level = "warn"     slow query
      event.level = "error"    query failed

    { event.level != "error" }
      ours       span not returned   -- it errored
      reference  span returned       -- "info" and "warn" are not "error"
  ```

  Under the reference's reading a span that errored comes back when the
  query asked for spans that did not, and any span with two or more events
  always carries something that differs — which makes it impossible to
  filter out spans holding a particular event. That is the ordinary use of
  a negated condition, so we are correct here and the reference is not.

  The 2026-08-05 ruling said all-match was the reference's own designed
  multi-value rule. Measurement at the pinned digest shows it is not, for
  the **attribute-versus-literal** form: the rule cited there is the
  reference's ARRAY rule, and its event/link attribute path does not apply
  it. **The correction is scoped to that form** — the field-versus-field
  entry `traceql-event-link-operand-any-match` above keeps its measured
  rows and its own no-events sentence, because the reference behaves
  differently there.

  The second row's basis is unchanged: it is our absent-key rule
  (`2026-07-16-negation-matches-missing-key`) reaching the event scope,
  and the reference does not return spans with no events in this form.

- **One reading withdrawn.** An earlier revision recorded that the
  reference answers `{ event:timeSinceStart > 0 }` with nothing on this
  route. It was the FIXTURE, not the route: the corpus carried default
  event timestamps, and the same spans re-pushed with event times after
  the span's start bring back the four event-bearing spans. Every
  event-bearing fixture this repository adds now sets `time_unix_nano`
  after the span's start.

- **The reference's own behaviour VARIES BY ROUTE, which is why this is
  not a contract to copy.** Three readers of the same span disagree, and
  each is reachable from user queries:

  | route | which event | citation (v3.0.2) |
  |---|---|---|
  | pushdown / fetch conditions (`{ event:name = "evZ" }`) | **any** | the parquet condition iterator matches any event row — measured: the span whose LAST event is `evZ` is returned |
  | `AttributeFor` (the field-vs-field path) | **first** | `tempodb/encoding/vparquet4/block_traceql.go:128-152` — `find` returns the first entry whose attribute matches; reached for intrinsics at `:227-241`; one entry per event is appended at `:3683-3691` |
  | `AllAttributes` (response projection) | **last** | `tempodb/encoding/vparquet4/block_traceql.go:65-104` — a `map[Attribute]Static`, so the last write wins |

  The first-event answer is a property of a linear first-match scan over
  a flat per-event list, not a designed rule. It is also indefensible on
  its own terms from the user's side: adding an OLDER event to a span
  would change whether it matches, though the event asked about did not
  change.

- **Ours is the reference's own DESIGNED multi-value rule.**
  `pkg/traceql/ast_execute.go:535-627` @ v3.0.2 compares a scalar against
  an array elementwise: `matchAll` is set for `OpNotEqual`/`OpNotRegex`
  and the result is `matchCount == elemCount`, otherwise `matchCount > 0`.
  We implement that arithmetic exactly, which is where three of our
  edge-case answers come from — an empty set satisfies `!=`
  (`0 == 0`), a cross-type element makes `!=` false rather than true,
  and an absent scalar operand never matches (issue #183's rule,
  unchanged).

- **The migration copying the reference would require.** Not
  implementable on this storage without a breaking schema change plus a
  rebuild of stored data:

  - event/link rows in `trace_attrs_idx` carry the **span's**
    `timestamp_ns`, with no event ordinal
    (`crates/pulsus-write/src/protocols/otlp_traces.rs`, the span-event
    and span-link fan-out);
  - the table is a `ReplacingMergeTree` ordered by
    `(key, val, scope, timestamp_ns, trace_id, span_id)`, so two events
    with the SAME name on one span collapse into one row — the ordering
    information is destroyed by construction, not merely unrecorded;
  - so "first event" needs a new indexed ordinal column (migration +
    write-path change + backfill of existing data), or a per-span
    payload decode in the Phase-2 hot loop.

  Paying that to reproduce a self-inconsistent artefact was judged the
  wrong trade for a query shape that is rare next to the literal form
  `{ event:name = "timeout" }`, which is common and already agrees.

- **Where it is enforced.** `filter::LeafEval::EventSetCompare` +
  `search_eval::eval_event_set_compare` (the rule), the hermetic
  `an_event_set_comparison_matches_any_event_not_the_first` /
  `an_event_set_negation_is_all_match_and_an_empty_set_satisfies_it`
  (the fixture table above, span for span), and the live
  `event_and_link_comparisons_match_any_event_over_real_clickhouse`,
  which runs the co-load against a real ClickHouse — the hermetic tests
  cannot execute the per-batch value read the semantics depend on. On the search route since issue #602 part 2b the rule is the search statement's (`crates/pulsus-read/src/traces/spans/predicate.rs`), pinned on the route by the live test above and by `traces_query_v2_live.rs`'s `the_ledger_search_claims_hold_on_the_route`.

- **Accept-surface effect:** the six probes move `reject → accept` on
  the wire axis. The reference's own verdict is unchanged (it always
  accepted them), so the matrix's ORACLE column is untouched; only what
  we return differs, and only for multi-event spans.

### `2026-08-05-traceql-quantile-over-time-tdigest` (issue #252)

- **What differs.** The reference computes `quantile_over_time` from its
  internal log2 histogram: `Log2QuantileWithBucket`
  (`pkg/traceql/engine_metrics.go:2058-2120 @ v3.0.2`) counts through the
  per-interval bucket tallies until it has `ceil(p × total)` samples and
  returns the **bucket label** it stopped on, interpolating exponentially
  between adjacent OCCUPIED buckets when the count lands mid-bucket. The
  answer is therefore one of at most ~64 values, and it rounds up.
  PulsusDB computes `quantilesTDigest` over the replay-deduped raw
  `duration_ns` (`traces::metrics_sql::metrics_quantile_range_sql`, the
  #173 TDigest precedent).

  `histogram_over_time` is **not** part of this divergence: as of #252 it
  matches the reference exactly — same power-of-two `__bucket` labels,
  same per-bucket tallies, only occupied buckets emitted, never
  cumulative.

- **Why ours ships** (owner ruling 2026-08-05, measured on
  `grafana/tempo:3.0.2@sha256:cda87c21…`; the capture is committed at
  `crates/pulsus-read/tests/fixtures/log2_reference_capture.json`).
  Three corpora of 20 spans each, every span 280 ms / 300 ms / 520 ms
  respectively. All three lie in `(2^28, 2^29]`, so all three occupy the
  single bucket `2^29 ns = 0.536870912 s`, and the reference returns
  **byte-identical output for all three**:

  ```
  p=0.5   0.3796250624970063
  p=0.9   0.5009182730924541
  p=0.99  0.536870912
  p=1.0   0.536870912
  histogram_over_time(duration) -> {"__bucket": 0.536870912} = 20
  ```

  - **Their estimator is a function of the OCCUPIED BUCKET, not of the
    durations in it.** 280, 300 and 520 ms are indistinguishable at every
    `p` — even `p=0.5`, which is an interpolated value rather than a
    bucket label. This is the row's load-bearing claim; it is measured,
    and the AC3b oracle test is what keeps it checkable.
  - **Thresholds.** A true p99 of 300 ms is reported as 536.87 ms, 79%
    high, tripping a 500 ms alert the real data never crosses. The bias
    is one-directional.
  - **Trends.** 280 ms → 520 ms is an 86% rise that the reference reports
    as the same bytes on both days. Buckets double in width, so the
    slower the service the blinder it gets; the worst-case overstatement
    is ~2× and grows in absolute terms.

- **Not an internal inconsistency.** Both values are consistent with the
  same histogram — theirs is an *upper bound* within the occupied bucket,
  ours a *sharper value* inside it. Because `histogram_over_time` is
  byte-matched, a client can still reconstruct their bound from our
  buckets; what it additionally gets is a percentile that moves when the
  data moves.

- **This upholds the 2026-07-26 ruling, it does not reverse it.** What
  changed since then is only the implementation cost: the log2 tally is
  now computed anyway for `histogram_over_time`, so matching would be
  free. Cost was never that ruling's stated reason, and free is not a
  reason to report a worse number.

- **Scope.** `quantile_over_time` VALUES only. The wire shape (`p=<q>`
  label, `doubleValue`, sample encoding) is unchanged and remains
  matched; `histogram_over_time` is matched exactly.

- **Where it is enforced.** `crates/pulsus-read/tests/traces_log2_reference.rs`
  replays the committed capture through a test-only port of
  `Log2QuantileWithBucket` (a characterisation oracle, explicitly not a
  code path) and reproduces every captured reference quantile — exactly
  on the discrete branches, within a relative error of 1e-12 on the
  interpolation (observed worst case 1.8e-16); both required mutants
  (`max_samples ± 1`, neighbour `idx-1 → idx-2`) fail that assertion.
  `traces_metrics_live.rs::log2_histogram_membership_and_the_sub_two_ns_guard`
  pins our own side against real ClickHouse: over 20 identical 300 ms
  spans every quantile is exactly `0.3`, and over 520 ms spans exactly
  `0.52` — the pair the reference cannot distinguish. User-facing
  write-up: docs/api.md §4.4.1.

### `2026-08-05-traceql-histogram-series-order` (issue #252)

- **What differs.** `histogram_over_time` series ORDER, and nothing else.
  PulsusDB emits them **ascending by bucket**. The reference emits them
  in lexicographic order of a *rendering* of the bucket label.

- **The mechanism, so nobody re-derives it wrongly.** `sortResponse`
  (`modules/frontend/combiner/metrics_query_range.go:245-266 @ v3.0.2`)
  compares `Label.Value.String()`. That `Value` is a protobuf `AnyValue`
  whose `String()` is `proto.CompactTextString`
  (`pkg/tempopb/common/v1/common.pb.go:46 @ v3.0.2`); gogo's text writer
  ends at `fmt.Fprint(w, v.Interface())` for a scalar
  (`vendor/github.com/gogo/protobuf/proto/text.go`, the `default:` arm of
  `writeAny`), i.e. Go's `%v` for a `float64`, i.e.
  `strconv.FormatFloat(v, 'g', -1, 64)`. So the sort key is Go's `%g` —
  **not** the protojson text of the response body, and not the value.

- **Measured on the pinned container** (`grafana/tempo:3.0.2@sha256:cda87c21…`,
  capture corpus `mixladder`). Four spans, at 1 µs, 16 µs, 1 ms and 1 s:

  ```
  __bucket 0.001048576   (1 ms)
  __bucket 0.000001024   (1 µs)
  __bucket 1.073741824   (1 s)
  __bucket 0.000016384   (16 µs)
  ```

  Not ascending, not descending, not the order of its own JSON body
  (which renders `2^10 ns` as `0.000001024`, sorting it first). It needs
  nothing exotic to appear: the `mix16k` corpus is a 16 µs span beside a
  1 ms span — the reference returns the 1 ms bucket first, because `%g`
  writes `2^14 ns` as `1.6384e-05`.

- **Why ours ships** (owner ruling, 2026-08-05, to the question "what
  would users expect to see"). The reference's order is a **determinism
  device, not a semantic one** — it exists so two runs agree, and it
  conveys nothing a client could rely on. A histogram is drawn
  smallest-bucket-first everywhere a user has seen one, so ascending by
  bucket is the correct answer to the same question. This is the same
  ruling shape as the percentile row above: match the reference where it
  is right, be correct where it is not, record the difference.

- **Consequence: series order only.** The bucket rule, membership,
  tallies and non-cumulativity are matched to the reference (that half of
  #252 is a Tier-1 parity gate). Precisely: **label VALUES, tallies,
  counts and membership are identical; the ORDER of the array differs**,
  and — separately and independently of this row — the label TEXT differs
  for the four buckets `2^10 .. 2^13 ns`, where `serde_json`/ryu writes
  `1.024e-6` and protojson writes `0.000001024` (same `f64`, same parse;
  recorded, not filed). A client that reads the `__bucket` label — which
  is how the series is identified — is unaffected by the order; only one
  indexing the array positionally would be, and the reference's own
  positions are not meaningful to index by.

- **Where it is enforced.**
  `crates/pulsus-read/tests/traces_log2_reference.rs::we_emit_ascending_by_bucket_and_the_reference_order_is_pinned_beside_it`
  asserts our ascending order for every captured corpus AND pins the
  reference's order as an **explicit expected `bucket_ns` sequence per
  corpus** (`REFERENCE_EMITTED_ORDER`), not as a property restated from
  the capture — so a change on their side fails, which is the only thing
  that makes this row checkable. A second table
  (`IF_SORTED_ON_THE_REFERENCE_WIRE_TEXT`) pins, also as sequences, the
  order its own JSON body would have given, which differs for `mix1024`,
  `mix16k` and `mixladder` — the evidence that the sort key is
  `AnyValue.String()` and not the response text. Both tables are checked
  for membership against the capture, so a corpus cannot be added or
  dropped unpinned. Production:
  `traces::exec::sort_histogram_series_by_bucket_ascending`. User-facing
  write-up: docs/api.md §4.4.1.

### `traces-absent-trace-404-body` (issue #384)

- **What:** `GET /api/traces/v1/trace/{traceId}` for a trace that is not
  stored answers `404` with the body `trace not found` under
  `Content-Type: text/plain; charset=utf-8`. The reference answers `404`
  with **no body at all and no `Content-Type` header** — measured on the
  CI-pinned oracle (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf5516
  9bb8d135852ad58700aa96880653c3d8f7`, the digest at
  `.github/workflows/ci.yml:483`), on `/api/traces/{id}` for a valid,
  absent 32-hex id. Every other §4 error body matches the reference's
  container exactly; this one row is about the body being EMPTY, not
  about the envelope #384 removed.

- **Why we do not match it.** `api_conformance`'s fetch surface has no
  other live mounting oracle. Against that suite's empty databases the
  documented outcome of a well-formed fetch IS the absent-trace `404`, so
  a mounted-but-absent response and axum's unrouted `404` are told apart
  by exactly one thing: our body is non-empty and axum's is not
  (`assert_404_empty`). Making ours empty makes a silently unmounted
  `/api/traces/v1/trace/{traceId}` indistinguishable from a working one,
  in every mode-gated spawn the suite runs.

  `route_inventory` does **not** stand in for that, and this was checked
  rather than assumed: that guard is hermetic and starts no server — no
  spawn, no socket, no request anywhere in the file. It scans the router
  **source text** for `.route(` registrations and compares the extracted
  `(method, path)` set against the manifest, pins the composition
  functions' bodies, and checks `docs/api.md` mentions each mounted path.
  So it proves the route is registered in the tree and documented; it
  cannot observe that a running `pulsusdb`, under a given
  reader/writer/compat gating, actually serves that path from the traces
  handler rather than from axum's fallback. That is the property the live
  oracle exists for.

- **Consumer impact.** A client distinguishes "absent" from "unrouted" by
  the `404` status, which is identical on both sides; ours additionally
  carries a human-readable reason. Nothing in the Grafana Tempo
  datasource's path branches on the body of a `404`.

- **Where it is enforced.** `api_conformance`'s
  `assert_traces_fetch_route` (the `documented-method-absent-404`,
  `short-16-hex-absent-404` and `absent-404-stays-plain-text` cells) and
  `traces_api_live::assert_error_body`. User-facing write-up:
  docs/api.md §4.1.

- **Retiring this row** means giving the fetch surface a live mounting
  oracle that does not read the body — the `405 Allow: GET,HEAD` cell and
  the `Vary: accept` header on the `404` are both candidates — and then
  emptying the body.

### `zipkin-backpressure-429-not-500` (issue #385)

- **What:** `POST /api/v2/spans` answers sink backpressure `429` with a plain-text
  body. The reference answers its nearest equivalent — the distributor's ingestion
  rate-limit rejection — `500`, with the 23-byte body `"Internal Server Error"`, no
  `X-Content-Type-Options` and no trailing newline. Measured on the CI-pinned oracle
  (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`,
  the digest at `.github/workflows/ci.yml:483`) with
  `overrides.defaults.ingestion.rate_limit_bytes: 1000`, 3/3 identical reps.
  There is no `429` anywhere on that endpoint: its handler has exactly two error
  exits, `http.Error` for decode failures and a bare `w.Write` for consumer failures
  (`receiver/zipkinreceiver/trace_receiver.go:236` and `:255-262` @ tempo v3.0.2
  `0c4b926d`), and the consumer exit is `500` for every error Tempo produces.

- **Why we do not match it.** `500` tells a sender *we are broken*; `429` tells it
  *slow down*. Those call for different sender behaviour, and collapsing them destroys
  information the sender can act on in exchange for matching a code that misdescribes
  what happened — the FULL PARITY MANDATE's "except where they are wrong" clause.
  `429`-on-backpressure is already the documented cross-receiver PulsusDB contract
  (docs/api.md §8.2 states it for this receiver and for `/loki/api/v1/push`), so
  keeping it preserves an existing commitment rather than inventing one.

- **Consumer impact.** None for the sender we can read: the OpenTelemetry Collector's
  Zipkin exporter closes the response body without reading it and treats every
  non-2xx identically (`exporter/zipkinexporter/zipkin.go:94-97` @ tempo v3.0.2), so
  `429` and `500` are the same event to it. Other Zipkin senders (Brave,
  `zipkin-reporter-java`, `zipkin-go`'s HTTP reporter) are not checked out here and
  are not claimed.

- **Where it is enforced.** `pulsus-write`'s
  `zipkin_sink_error_container_omits_nosniff_and_terminator` (status `429` and the
  container) and `backpressure_divergence_is_recorded` (the docs copy). User-facing
  write-up: docs/api.md §8.2.

- **Retiring this row** means deciding that matching a status code matters more than
  describing the condition — which would also have to retire the identical `429` on
  `/loki/api/v1/push` and the OTLP receivers, since the contract is cross-receiver.

The user-facing statement of this divergence is CANONICAL below and
copied verbatim into docs/api.md §8.2;
`crates/pulsus-write/tests/backpressure_divergence_recorded.rs` compares
the two byte for byte, so edit it here and copy it there. Wrapping and
interior spacing are part of the comparison.

<!-- copied-rule:zipkin-backpressure:start -->
and sink backpressure is **429** plain-text — a **deliberate divergence** from the
reference, which answers its ingestion rate-limit rejection **500** with the body
`"Internal Server Error"` (measured on the pinned `grafana/tempo` v3.0.2 image; its
Zipkin receiver has no `429` path at all). `500` would tell a sender we are broken
when we are asking it to slow down, so we keep `429`; recorded as
`zipkin-backpressure-429-not-500` in docs/benchmarks/traces-differential-ledger.md.
<!-- copied-rule:zipkin-backpressure:end -->
### `traceql-spanset-by-multi-key-withdrawn` (issue #335 Stage D2) — **an accept REMOVED to restore parity**

- **What was withdrawn.** PulsusDB parsed **and served** a comma-separated
  spanset grouping stage — `{ … } | by(.b, .c)` — planning a multi-key
  `SpansetStage::By` and returning `200` with grouped results. The
  reference **parse-rejects** it: `groupOperation` is
  `BY OPEN_PARENS fieldExpression CLOSE_PARENS`
  (`pkg/traceql/expr.y:177-179` @ Tempo v3.0.2), which carries no `COMMA`,
  and `fieldExpression` has none either. Measured at the pinned digest
  (`grafana/tempo@sha256:aa8df8d0…`, `/status/version` → v3.0.2, revision
  `0c4b926d0`): `400 parse error at line 1, col 19: syntax error:
  unexpected ,`.

- **Why an accept was deleted rather than ledgered as a permissive
  divergence.** This is the only shape in the whole accept-surface audit
  where a user gets a **wrong-looking `200` here and a `400` there**. Every
  other divergence is an error on one side, which a user notices
  immediately; this one works, so the user builds on it, and the query is
  then not portable to the system PulsusDB claims compatibility with. A
  rejection is honest; an answer nobody else will give is a trap. The cost
  is zero — PulsusDB has never shipped, so no deployment depends on it.

- **Witnessed by a probe that now REJECTS**, not by one that passes: the
  accept-surface probe `{ .a = 1 } | by(.b, .c)` moved `accept → reject`
  on both the parse and the wire axis and now AGREES with the reference,
  and `reject/by_multi_key` pins the positioned parse error. That is the
  same shape as `traceql-validate-nil-spelling-conflation`'s closure —
  the check is that the divergence is gone, in the direction it was gone
  in.

- **The same change widened the production in the other direction**, which
  is why it is one stage rather than two: the single operand became a full
  field expression, so `by(.b + .c)`, `by(-.b)`, `by(!.b)`, `by((.b))` and
  `by(.b = 1)` now parse, as they always have at the reference. Four of
  those five are still a clean planner `400` here — a grouping key must
  resolve to one per-span value — recorded as class D16's `wire_status:
  "open"` with its note, and each of those probes names issue 335.
  Since #649 all four are served and D16 is closed on the wire as well
  (`traceql-by-expression-key`).

- **Nothing served moved.** `crates/pulsus-read/tests/golden_sql_freeze.rs`
  (`PINNED_SQL_CORPUS`, 69 frozen goldens) is unchanged, and
  `crates/pulsus-read/tests/traces_by_key_plan_freeze.rs` — pinned in
  Stage D0, *before* this change, over **all nineteen** served by-key
  kinds — re-derives every plan byte-identically. The frozen SQL corpus
  alone would have been corroboration over three of the nineteen.

- **Where it is enforced.** `parser::tests::the_spanset_by_takes_one_key_and_that_key_is_a_field_expression`,
  the `reject/by_multi_key` corpus case, and the accept-surface matrix's
  D16 rows. User-facing write-up: docs/api.md §4.2.

### `traceql-metrics-filter-residual-refusals` (issue #458, part 1) — **a GAP record, not a divergence**

- **What.** The metrics filter compiler (`render_expr` in
  `crates/pulsus-read/src/traces/metrics_sql.rs`) refuses constructs the
  reference serves. Enumerated from the **reference's** behaviour rather
  than from our source — a list derived from our own refusals cannot see
  one we should have and do not — and re-verified live against
  `grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`
  (the digest `.github/workflows/ci.yml` pins), started with
  `ci/tempo/tempo-compare.yaml` unmodified, on
  `GET /api/metrics/query_range?q=…&start=<now-3600>&end=<now>&step=60s`
  against an empty store.

- **Why the reference serves all of them.** There is no metrics-specific
  filter guard in the reference at all: `Compile`
  (`pkg/traceql/engine.go:31-48` @ v3.0.2) validates the pipeline
  identically whether or not a `MetricsPipeline` is present, and
  `CompileMetricsQueryRange` reuses `expr.Pipeline.evaluate` as its
  second-pass filter. So every refusal below is a **gap**, not a
  divergence in judgement.

- **Closed by issue #458 part 1** (this issue, still open): the `nestedSetParent`
  root/non-root family — the query a live Grafana sent us — and bare
  attribute truthiness.

- **Closed by issue #596 part 1**: five witnesses are served —
  `{ .a = .b }`, `{ .a + 1 > 2 }`, `{ 2 > .a }`, `{ nestedSetParent = -1 }`
  and `{ .a = nil }`, each `| rate()`. A metrics filter is now compiled by
  the span predicate compiler and answered by one statement on the span
  table, so a field against a field, arithmetic and an absence check are
  read from the span's own row.

- **Closed by issue #594 part 5**: `{ nestedSetParent != -1 }`,
  `{ nestedSetParent < 2 }`, `{ nestedSetParent = 5 }`,
  `{ nestedSetLeft > 1 }`, `{ nestedSetLeft > 0 }`,
  `{ nestedSetRight < 100 }` and `{ trace:duration > 1s }`, each
  `| rate()`, are served: the statement binds the search statement's
  per-trace scalar, child counts and numbering.

- **Closed by issue #602 part 2a**: `{ !.a } | rate()` is served. The
  statement carries the negation's demand, so a value it finds that is
  not a boolean answers `400` with the demand's text, where the reference
  answers `500`.

- **Closed by issue #764**: `{ name != nil } | rate()` is served, as is
  every existence check on an intrinsic (`traceql-intrinsic-presence`).
  The residual is empty.

- **Where it is enforced.** `crates/pulsus-read/tests/fixtures/metrics_filter_accept.json`
  carries one probe per witness with both sides' verdicts and the exact
  bodies; `crates/pulsus-read/tests/traces_metrics_filter_accept.rs`
  re-derives our column from the tree and the reference's from the pinned
  container. `crates/pulsus-read/tests/traces_metrics_ledger.rs` asserts
  that the class ids in this table and the fixture's divergent probes are
  **the same set**, both directions.

### `traceql-metrics-nestedsetparent-root-window` (issue #458) — **a temporary split between our own two routes**

- **The measurement, with route and window.** Trace `cc…cc`, service
  `orphan`: root `0300000000000001` at `T`, child `0300000000000002` at
  `T + 300s`. Route
  `GET /api/search?q={nestedSetParent<0 && resource.service.name="orphan"}&start=<T+100>&end=<T+400>&limit=10`
  — a window that **excludes the root** — against
  `grafana/tempo@sha256:aa8df8d0…` and against PulsusDB at `4193be6`.
  The reference returns `{"traces":[], …}`. Our **search** route returns
  the child, `spanID 0300000000000002`.

- **Which side is right: the reference.** Its root sentinel comes from the
  stored `ParentSpanID`
  (`tempodb/encoding/vparquet4/nested_set_model.go:11-12,57` @ v3.0.2),
  not from the query window. A span with a parent is not a root just
  because its parent fell outside the window. Our `compute_nested_set`
  (`crates/pulsus-read/src/traces/search_eval.rs`) treats a span whose
  parent is not in the hydrated window as a forest root.

- **Which of our surfaces is right: the metrics route, after issue #458.**
  Its lowering is `parent_id = <all-zero>` — the reference's own `IsRoot`
  identity — so on the metrics route the same window answers the
  reference's way. The search route is wrong here.

- **The open class this belongs to.** The window-clipping fixture class of
  `crates/pulsus-read/tests/nestedset_value_differential.rs`, which fails
  by design today and is #185-closeout work; docs/features.md already
  records that the suite is env-gated and that no workflow supplies its
  gate.

- **The split is temporary, and it closes on the SEARCH side.** It ends by
  the search route converging on the reference — **never** by the metrics
  route regressing to match search. A new surface should be correct even
  while an old one is not; the reverse rule would spread every existing
  defect to everything built after it.

- **Where it is enforced.** `crates/pulsus-read/tests/traces_metrics_ledger.rs`
  asserts each of the five facts above individually, so the entry cannot
  be satisfied by existing.

- **Closed on the search route** (issue #594 part 2): the search statement
  answers the measurement's query the reference's way — its root test is
  `parent_span_id` empty — so the split no longer exists for this query.

- **Every other `nestedSetParent` comparison on the metrics route** (issue
  #594 part 5) reads the numbering: `>= 1`, `= 0` and `!= 0` give an orphan
  and its subtree `0`, where the previous planner's has-a-parent lowering
  counted them as non-roots.

### `traceql-nestedset-sibling-order` (issue #594) — **siblings in start order, not in the reference's stored order**

- **What.** `nestedSetLeft`, `nestedSetRight` and `nestedSetParent` tour a
  span's children, and a trace's roots, in `(start_ns, span_id)` order. The
  reference tours them in the order of its stored block: as pushed for a trace
  stored from one push, and after a combine by resource, then scope, then
  `(start, span id)` within a scope, with merged batches appended — read in
  the reference's source.
- **Which side is right: the reference**, by the parity mandate.
- **Why it is not matched.** Neither the push order nor a trace's combine
  history is stored here, and the reference's own numbers change when a block is
  combined again.
- **Effect.** Where the two orders differ, `left` and `right` of the later
  subtrees, and `parent` of their children, differ. The rule for which spans are
  numbered — the reference's — is the same on both sides.

### `traceql-differential-legs-skip-green-on-a-missing-endpoint` (issue #458) — **CLOSED against every accidental form; a deliberate bypass is still possible (issue #523)**

- **What.** Reference-facing differential suites that read the URL of the
  container they compare against with a bare `std::env::var` and take a
  skip arm when it is absent. Three were fixed one at a time:

  | suite | endpoint variables | fixed in |
  |---|---|---|
  | `crates/pulsus-read/tests/traces_search_grouping_differential.rs` | `PULSUSDB_GROUPING_DIFF_URL`, `PULSUSDB_GROUPING_OTLP_URL` | issue #492 part 3 |
  | `crates/pulsus-read/tests/compare_value_differential.rs` | `PULSUSDB_COMPARE_DIFF_URL`, `PULSUSDB_COMPARE_OTLP_URL` | issue #523 |
  | `crates/pulsus-read/tests/nestedset_value_differential.rs` | `PULSUSDB_NESTEDSET_DIFF_URL`, `PULSUSDB_NESTEDSET_OTLP_URL` | issue #523 |

  A code review of #523 then found **sixteen more** live differential
  suites carrying the identical shape — none broken on the day, because
  every checked-in step supplied its address, but each one green having
  compared nothing the moment a step lost its `env:` block. Fixing
  sixteen more instances would have left the class open, so the read and
  the fail-closed decision were merged into one function:

  ```rust
  let Some(base) = pulsus_testkit::live_endpoint("PULSUSDB_X_URL") else {
      return;                      // developer machine: a clean skip
  };                               // live CI job: panics before returning
  ```

  `live_endpoint` panics when the variable is absent inside a CI job that
  is not in `pulsus_testkit::HERMETIC_CI_JOBS`, returns `None` on a
  machine with no `GITHUB_JOB`, and otherwise returns the address. Every
  reference-facing suite in the workspace now makes that one call.

- **What keeps it closed, and how far.** Two hermetic checks in
  `crates/pulsus-testkit/tests/gated_suite_inventory.rs`, both in the
  workspace lane, both scanning `.rs` files under `crates/*/tests`
  recursively.

  | check | what it refuses |
  |---|---|
  | `no_test_source_reads_an_endpoint_variable_directly` | the name written inside an `env::var`/`env::var_os` call |
  | `every_endpoint_name_written_in_a_test_source_is_routed_through_a_gate` | a complete `PULSUSDB_*` name written anywhere in a file that does not also hand it to a gate entry point |

  Both breaks, run against the whole five-test binary at this revision, on
  `crates/pulsus-logql/tests/case_folding.rs:874`:

  | break | `Summary` line | exit |
  |---|---|---|
  | the bare read restored — `env::var("PULSUSDB_LOGQL_DIFF_URL")` | `5 tests run: 3 passed, 2 failed, 0 skipped` | 100 |
  | the constant form — `const ENDPOINT_VAR: &str = "…"; env::var(ENDPOINT_VAR)` | `5 tests run: 4 passed, 1 failed, 0 skipped` | 100 |

  The second row's **`4 passed`, not 3, is the load-bearing figure**: it
  says the first check stayed green and the second one is doing the work.
  That is why the second check exists — the first is dead for the constant
  form, measured at the revision before it was added, when the binary held
  four tests and all four passed. Naming a constant is ordinary style
  rather than sabotage, so the check had to reach it; it does so by going
  to the other end, where the name may be WRITTEN, so a constant holding
  the name has nowhere to live.

  **What the pair does not reach.** Stated as one rule with measured
  instances, rather than a list that grows an entry per review. Property
  (5) sees exactly one thing: *a complete `PULSUSDB_*` name, spelled as a
  string literal, in the same file that reads it, with every character
  after the prefix an ASCII capital, digit or underscore.* Anything that
  stops the name being that is invisible. Each of these left every test in
  the binary green — `5 tests run: 5 passed, 0 skipped`, exit 0:

  - assembled at run time — `["PULSUS", "DB_X_URL"].concat()`, `format!`;
  - assembled at compile time — `concat!`;
  - produced by a macro expansion — `stringify!(PULSUSDB_X_URL)` inside a
    `macro_rules!`;
  - defined outside `crates/*/tests` and imported;
  - not all upper case — `const V: &str = "PULSUSDB_X_Url";`. The halves
    differ here: the same name read DIRECTLY is still caught, by the first
    check, which puts no case constraint on the name
    (`5 tests run: 4 passed, 1 failed`, exit 100).

  Two more, of a different kind:

  - a file that keeps its routed call and also reads the same name some
    other way.

  **Line comments are skipped, in both directions.** Until issue #523
  review round 4 they were scanned like code, which was wrong twice over:

  | comment form | before round 4 | after |
  |---|---|---|
  | a comment showing `live_endpoint("NAME")`, with a constant read of the same name below it | counted as routing evidence, so the read was excused — `5 tests run: 5 passed`, exit 0 | the read is caught — `5 tests run: 4 passed, 1 failed`, exit 100 |
  | a name written ONLY in a comment, in a file with no read and no routed call | the file was accused — `5 tests run: 4 passed, 1 failed`, exit 100 | not accused — `5 tests run: 5 passed`, exit 0 |

  The two breaks that must keep working are unchanged by it: the bare read
  is still `5 tests run: 3 passed, 2 failed`, exit 100, and the constant
  form still `5 tests run: 4 passed, 1 failed`, exit 100.

  A previous revision of this row claimed the second could not happen. It
  was false, and it is the one that matters: naming these variables in a
  comment is the house style — **69 comment mentions across 30 files: 35
  backticked, 34 bare.** (A previous revision said all 69 were backticked.
  That too was a measurement and was wrong; the census command is at
  `is_in_line_comment` in the check's source.) Neither form is a string
  literal, so neither trips the check today. The distance to tripping is
  punctuation: one editor writing `"PULSUSDB_X_URL"` instead of
  `` `PULSUSDB_X_URL` `` in a file that does not route that name would have
  reddened the build for nothing, and the repair a person reaches for then
  is an exemption, which is how a check like this dies.

  **Recognising a comment is string-aware** (round 5). The first version
  asked only whether `//` appeared earlier on the line, which is wrong
  inside a string — and the damage was not confined to the safe direction,
  because it hid the ROUTING EVIDENCE too:

  Eight probes, each run against the whole five-test binary under all three
  versions of the predicate in one sitting, so the columns are comparable —
  **scanned** (comments read as code, before round 4), **naive**
  (`line.contains("//")`, round 4), **aware** (string-aware, round 5).
  `p`/`f` are `passed`/`failed` out of `5 tests run`, then the exit code:

  | probe | scanned | naive | aware |
  |---|---|---|---|
  | a name only in a comment, not routed in that file | 4p 1f, 100 | 5p, 0 | 5p, 0 |
  | a comment showing the routed form, with a constant read below it | 5p, 0 | 4p 1f, 100 | 4p 1f, 100 |
  | the bare read restored | 3p 2f, 100 | 3p 2f, 100 | 3p 2f, 100 |
  | the constant form | 4p 1f, 100 | 4p 1f, 100 | 4p 1f, 100 |
  | a ROUTED call after `"http://example/x"` on the same line | 5p, 0 | 4p 1f, 100 | 5p, 0 |
  | an UNROUTED name after `"http://example/x"` on the same line | 4p 1f, 100 | 5p, 0 | 4p 1f, 100 |
  | a name inside a `/* … */` block comment | 4p 1f, 100 | 4p 1f, 100 | 4p 1f, 100 |
  | no probe at all — the control | 5p, 0 | 5p, 0 | 5p, 0 |

  Read the columns, not the rows. **`aware` differs from `scanned` on
  exactly the two rows about a real comment and agrees with it everywhere
  else**, which is the property wanted: a real comment is ignored, code
  that merely looks like one is not. `naive` is the odd column — it buys
  the first two rows at the price of the fifth, and the fifth is ordinary
  code. The sixth row is the round-4 note's "safe direction" residual;
  `aware` removes that too, rather than only removing the accusation.

  Neither change moved a verdict in this tree: 0 of the 46 complete name
  literals in scope sit in a comment position, and over every position the
  two properties inspect the naive and the string-aware rules **disagree in
  0 places**. Four residuals remain, because this is a walk and not a
  lexer, each counted at the positions the check inspects: a `'"'` char
  literal, a raw string, a string spanning source lines, and a `/* … */`
  block comment — **0 instances of each**. Only the block comment can be
  built out of constructs the tree has, and it is probed: the same name
  inside `/* … */` IS reported, `5 tests run: 4 passed, 1 failed`,
  exit 100.

  And the scope, part of the claim rather than a weakness: only
  `PULSUSDB_`-prefixed names, only `.rs` under `crates/*/tests`. `xtask/`
  and `e2e/` name no `PULSUSDB_*` variable at all today
  (`git grep -n 'PULSUSDB_' -- e2e xtask` returns nothing).

  So the claim is: **closed against every form written without the intent
  to bypass it**, not closed against a deliberate one. A `macro_rules!`
  that stringifies an endpoint name is in the same class as
  `std::mem::forget` on a database guard — not something anyone reaches
  for by accident, and following either would mean a parser. Both checks
  carry floors — on `live_endpoint` call sites and on routed names — so a
  tree with the calls deleted does not satisfy them by absence.

- **Why it mattered.** Each suite also checks `PULSUS_TEST_CLICKHOUSE`,
  which IS fail-closed. So with the ClickHouse gate still set and only the
  URL variables dropped from a `schema-it` step, the suite printed a skip
  notice and the step reported **green having compared nothing** — the
  issue #320 failure, inside the legs whose whole purpose is to compare
  against the reference. The guard that would have caught it was never
  reached, because the bare `env::var` returned first.

- **Measured on both remaining suites, before and after (issue #523).**
  Same invocation each time, endpoint variables removed from the
  environment, `PULSUS_TEST_CLICKHOUSE=1 GITHUB_JOB=schema-it` set:

  ```text
  env -u PULSUSDB_COMPARE_DIFF_URL -u PULSUSDB_COMPARE_OTLP_URL \
      PULSUS_TEST_CLICKHOUSE=1 GITHUB_JOB=schema-it \
      cargo nextest run -p pulsus-read --test compare_value_differential
  ```

  | suite | at `d542869b` | with the fix |
  |---|---|---|
  | `compare_value_differential` | `2 tests run: 2 passed, 0 skipped`, exit 0 | `2 tests run: 1 passed, 1 failed`, exit 100 |
  | `nestedset_value_differential` | `1 test run: 1 passed, 0 skipped`, exit 0 | `1 test run: 0 passed, 1 failed`, exit 100 |

  The failure message names the variable and the job:
  `PULSUSDB_COMPARE_DIFF_URL is not set, but this is CI job "schema-it",
  which exists to provide the live dependency …`.

  The same two invocations with `GITHUB_JOB` **unset** — a developer
  machine with no reference container — still report
  `2 tests run: 2 passed` and `1 test run: 1 passed`, exit 0. The guard
  fires on the wiring failure, not on the absence of a container.

- **What the nested-set guard does today.** It is latent. No workflow
  supplies that suite's two variables (`crates/pulsus-read/tests/warning_inventory.rs`
  asserts the closed set of files that may name them), and the `ci` job is
  in `HERMETIC_CI_JOBS`, so the aggregate `--workspace` run still skips.
  Measured with `GITHUB_JOB=ci` and no URLs: `1 test run: 1 passed`,
  exit 0. It fires the moment a step in a live job runs the suite without
  its `env:` block.

### `traceql-attribute-resolves-to-one-element` (issue #537) — **shipped for the condition and the fused value; the reference disagrees with itself here**

- **What.** A span may carry the same attribute key more than once, and may
  carry it at more than one scope. TraceQL has to say which value the span
  *has*. PulsusDB's rule, settled in `docs/traceql-schema-migration.md` §4 Q1:
  **the first stored element within the highest-precedence scope that is
  present**, taking scopes in the order span → resource → event → link →
  instrumentation. One value per span per attribute, and **every** operation
  uses it — the filter, the negation, `select()`, `avg()` and a `by()` key.

- **Status, by route: shipped on the search route AND on the metrics routes.**
  Issue [#559](https://github.com/digitalis-io/pulsusdb/issues/559) moved the
  metrics filter onto the span row, so `/api/traces/v1/metrics/query_range`,
  `/api/traces/v1/metrics/query` and the search route's `| by()` cardinality
  preflight now answer a duplicated key the same way a search does. Until then
  the metrics filter lowered an attribute condition to
  `(trace_id, span_id) [NOT] IN (SELECT … FROM trace_attrs_idx …)`, which
  matches a span when **any** of its attribute rows matches — so a search and a
  metric disagreed about which spans matched one filter. Measured on the
  eight-span fixture below, six of eight conditions moved:

  | the span's stored attributes | the query, as `\| count_over_time()` | before #559 | after |
  |---|---|---|---|
  | eight spans, three of them carrying `span.k` | `{ span.k = "x" }` | `3` | `2` |
  | the same eight | `{ span.k != "x" }` | `5` | `6` |
  | the same eight | `{ .k = "x" }` | `4` | `3` |
  | the same eight | `{ span.n = 400 }` | `2` | `1` |
  | the same eight | `{ span.n >= 400 }` | `2` | `1` |
  | the same eight | `{ span.n != 400 }` | `6` | `7` |

  The two that do **not** move are `{ span.k = "" }` and `{ span.n = 0 }`, both
  `0` on either lowering: they are what keeps the `<locator> != 0` guard
  honest, because element `0` of a `String` array reads `''` and
  `ifNull(attr_num[0], 0)` reads `0`. Frozen live by
  `a_metrics_attribute_condition_tests_the_element_the_span_resolves_to`
  (`crates/pulsus-server/tests/traces_search_live.rs`), which asserts each row
  on BOTH routes against one window. Issue #493 moved the two `!=` rows to
  `1` and `0`: a span lacking the key, or holding `n` as a string, matches
  no `!=`.

- **What issue #559 cost, and it is a cost rather than a wash.** The
  `service_time` projection holds 14 named columns and not the attribute
  arrays (migration id 45, `crates/pulsus-schema/src/catalog.rs:986-995`), so a
  metrics filter carrying an attribute condition can no longer be served from
  it. Measured on a 2,000,000-span corpus — 8 attributes per span, 50
  services with `checkout` 1 in 50, `http.status_code = 500` on 1 span in 100,
  ClickHouse 26.3.29.7 at `max_block_size = 65409`,
  `use_query_condition_cache = 0`, `optimize_move_to_prewhere = 1`,
  rebuilt by `docs/benchmarks/issue559-metrics-filter-bytes.sh`'s corpus rules —
  `/api/traces/v1/metrics/query_range` with
  `{ resource.service.name = "checkout" } | rate()` reads
  `ReadFromMergeTree (service_time)` at `Granules: 7/245`, 57,344 rows and
  1,892,563 bytes; adding `&& span.http.status_code >= 500` to the same filter
  reads `ReadFromMergeTree (trace_spans)` at `245/245`, 2,000,000 rows and
  290,003,920 bytes, with `query_log.projections` empty. **Granule and byte
  counts are layout-specific**; what the gate asserts is the identity of the
  table read. Whether the attribute arrays
  should get a service-sorted path of their own is with the owner and is not
  scheduled. The guarding test names itself here so it cannot be deleted
  quietly:

  ```
  guarding-test: metrics_attribute_filter_projection_loss_is_recorded
  guarding-file: crates/pulsus-read/tests/traces_metrics_explain.rs
  ```

- **One refusal went away with it.** Before #559 a metrics attribute condition
  matching more spans than the semi-join's `max_bytes_in_set` allowed was
  `Code: 191` → `TooBroadReason::TraceMetricsSetRows` → HTTP 422 on
  `/api/traces/v1/metrics/query_range`; measured, 524,288 matching spans
  answered and 524,289 did not. The span-row form builds no set, so both
  answer. The constants, the 191 mapping and the 422 wording are unchanged and
  still reachable through the narrowed tag-values read, which keeps its own
  `IN` set.

- **Status, by operation: shipped for all of them.** Issue #557 shipped the
  rule for the phase-2 CONDITION and for the value a matching condition
  projects (issue #479's fused value); issue
  [#558](https://github.com/digitalis-io/pulsusdb/issues/558) shipped it for
  the independent value reads — `select()`, the aggregates and a `by()` key.
  Every one of them reads the element `arrayFirstIndex` over the span row's
  `(attr_key, attr_scope)` arrays lands on, and the value, its numeric
  reading and its stored kind all come from that one element.

  **The answer this moved**, measured both ways: a span storing
  `span.dup = 7` then `span.dup = 5` renders `7` under `select(span.dup)`,
  is returned by `{ } | avg(span.dup) > 6`, and produces the single group
  `7` under `by(span.dup)`. All four answered `5` before, because the value
  read took `any(val)` / `any(val_num)` over a `GROUP BY` — arbitrary, and
  not stable across merges. A span storing `span.n = "abc"` then
  `span.n = 5` renders `{"stringValue":"abc"}` and is **not** returned by
  `{ } | avg(span.n) > 0`: the element the rule resolves to has no numeric
  value, where the old numeric read filtered on `isNotNull(val_num)` and so
  saw the second element while the text read could see the first.

- **The arity carve-out, which the rule above does not state on its own.**
  `span`, `resource` and `instrumentation` are maps: one entry per key per
  span, and a repeat is a sender bug we resolve deterministically. `event` and
  `link` are not — a span carries one `exception.type` per EVENT and one
  `spanID` per LINK — so a condition on those two scopes matches when **any**
  element matches, and the reader's single inversion turns that into the
  all-match rule the owner's 2026-08-05 ruling already settled for the
  field-vs-field form (`traceql-event-link-operand-any-match` below). The
  answers are frozen live by
  `an_event_or_link_condition_matches_any_element_in_both_directions` and the
  shipped `event_and_link_comparisons_match_any_event_over_real_clickhouse`
  (`crates/pulsus-server/tests/traces_search_live.rs`), the latter including
  `regex-all-match-excludes-the-span-with-a-matching-event`.

- **Why that rule, before looking at the reference.** Four alternatives were
  eliminated on what they cost a reader: an arbitrary choice (the pre-#557
  `any()` over a `GROUP BY`) cannot be reproduced twice; refusing the query
  lets one malformed span empty a dashboard; returning every value changes the
  type of every attribute read from one value to a set; and "last" would make
  the search answer disagree with what the stored payload shows first. Of the
  two deterministic candidates, first-within-the-resolved-scope is the one that
  makes the search answer, the projected value and the rendered payload name
  the same value.

- **Where the reference stands, both halves.** Its value path agrees:
  `AttributeFor` scans a scope's slice and returns at the first match
  (`tempodb/encoding/vparquet4/block_traceql.go:128-151 @ v3.0.2`), and its
  unscoped chain takes span, then resource, then event, then link, then
  instrumentation (`:249-280`, whose own comment says the order exists to give
  span precedence). Its **condition** path does not: `createAttributeIterator`
  (`:2981`) builds per-type predicates over the attribute rows and joins the
  matching ones, so a pushed-down condition accepts a span because a **later**
  duplicate matched. On a span that repeats a key the reference therefore
  filters by one rule and renders by another. **We do not copy that.**

- **What changed, and it is a change against our own shipped answer.** Before
  #557 PulsusDB's phase-2 membership read was a set: a span was in it if any of
  its attribute rows matched. Measured on an eight-span fixture (26.3.29.7),
  three rows move, of two kinds:

  | the span's stored attributes | the query | before #557 | after |
  |---|---|---|---|
  | `span.k = 'y'` then `span.k = 'x'` | `{ span.k = "x" }` | matches | does not match — the span's `k` is `y` |
  | the same span | `{ span.k != "x" }` | does not match | matches |
  | `resource.k = 'x'`, `span.k = 'y'` | `{ .k = "x" }` | matches | does not match — `.k` resolves to `y` |

  Counted as fixture rows the answer moves on, three; counted as kinds of
  shape, two, the third being the first kind seen through a negation. All three
  are frozen live by
  `an_attribute_condition_tests_the_element_the_span_resolves_to`
  (`crates/pulsus-server/tests/traces_search_live.rs`).

- **Which differential cases this affects: none, and here is why.** The corpus
  in `e2e/src/traces_corpus.rs` attaches `run_id`, `env` and `region` at
  resource scope and `http.status_code`, `cache_hit`, `sample_ratio` and
  `tier` at span scope — **disjoint key sets** — and no generated span carries
  one key twice. So no case in `test/fixtures/traces/differential.json` can
  separate the two rules, including the two unscoped cases
  (`{ resource.run_id = "{R}" && .tier = "gold" }` and its spanset variant),
  and **no case needs an exemption or a mode change**.

- **The corpus's own oracle moved with the engine.** `unscoped_str`
  (`e2e/src/traces_corpus.rs`) resolved an unscoped key **resource first, then
  span**, which is the opposite of the precedence above; issue #557 makes it
  span-first and adds
  `an_unscoped_key_resolves_to_the_span_scope_when_both_scopes_carry_it`, which
  builds the one span that can separate the two rules. No committed case
  expectation moves, because the key sets are disjoint — adding a span that
  carries one key at two scopes is what would make the order observable.

- **The correction this entry used to carry, made.**
  `crates/pulsus-read/src/traces/search_eval.rs`'s
  `dual_scope_membership_satisfies_an_unscoped_negation_correctly` builds its
  `BatchAttrs` BY HAND, so it tests the evaluator and not how the set is
  computed. **Its assertion does not move**; its doc comment does, and says the
  unscoped chain resolves to one element, span scope first.

### `traceql-unscoped-attribute-scope-reach` (issues #557, #558) — **we are wider than the reference, deliberately**

- **What an unscoped condition reaches.** `{ .k = "x" }` resolves through the
  five attribute scopes in precedence order — span, resource, event, link,
  instrumentation — and takes the first one PRESENT. The reference's filter
  reaches **two**: `categorizeConditions` routes an `AttributeScopeNone`
  condition onto the span list and the resource list and onto no other
  (`tempodb/encoding/vparquet4/block_traceql.go:1643-1646 @ v3.0.2`). Its VALUE
  reader takes all five (`:249-280`), so the reference is inconsistent with
  itself across its own two paths, in the same way the entry above records for
  duplicate keys.

- **Never a writer-reserved intrinsic scope.** `event:name`,
  `event:timeSinceStart`, `link:spanID` and `link:traceID` are stored under the
  dedicated `event:intrinsic` / `link:intrinsic` discriminators, and the
  unscoped chain names the five ATTRIBUTE scopes only. So a span whose one
  event is named `evQ` does not match `{ .name = "evQ" }`, and does match
  `{ event:name = "evQ" }`. **This is a change of ours against our own
  pre-#557 answer**: the unscoped probe had no scope clause at all, so it
  reached every scope the writer emits, reserved ones included.

- **Issue #558 extends the same chain to the unscoped VALUE reads**, and that
  is an answer change the issue body does not name. `{ } | select(.name)` on a
  span whose only stored `name` element sits at `event:intrinsic` returns the
  trace with **no** `name` entry; before, it rendered
  `{"key":"name","value":{"stringValue":"evQ"}}`, because the old value read
  rendered no scope clause and `any()` reached every scope the key appeared at.
  Measured both ways, and asserted by
  `an_unscoped_value_read_skips_the_reserved_intrinsic_scopes`
  (`crates/pulsus-server/tests/traces_search_live.rs`). The condition and the
  value read now walk the same five-scope chain, so a value and a condition on
  one unscoped name resolve to the same element.

- **The evidence, measured on our side.** One span carrying one key at each of
  the five attribute scopes, plus one event named `evQ`, ingested through
  `POST /v1/traces` and queried through `GET /api/traces/v1/search` —
  `an_unscoped_condition_reaches_five_attribute_scopes_and_no_intrinsic_one`
  (`crates/pulsus-server/tests/traces_search_live.rs`):

  | query | PulsusDB | the reference |
  |---|---|---|
  | `{ .ronly = "r" }` (resource scope only) | **the span** | the span — resource is one of its two |
  | `{ .code = "c3" }` (event scope only) | **the span** | nothing — the condition never reaches the event list |
  | `{ .lk = "l2" }` (link scope only) | **the span** | nothing — same reason |
  | `{ .ionly = "i" }` (instrumentation scope only) | **the span** | nothing — same reason |
  | `{ instrumentation.ionly = "i" }` (the scoped form) | **the span** | the span — a SCOPED condition is routed to its own list |
  | `{ .name = "evQ" }` (the event's own name) | **nothing** | nothing |

  The PulsusDB column is measured by the test named above. **The reference
  column is read from its source, not measured by me**: the routing at
  `:1643-1646` is what decides it, and nothing downstream can add a scope the
  condition was never routed to.

- **The two reasons we are wider.** First, what an unscoped attribute MEANS:
  `.k` asks for "the attribute `k`, wherever this span carries it", and a span
  whose only `k` sits at instrumentation scope has a `k`. Second, our own tag
  route already advertises five scopes (`docs/api.md:1105`), so a user who
  discovers a key through the tag API and then filters on it unscoped would
  otherwise find nothing.

- **Issue #596 part 2 extends the chain to metrics `by()` keys and targets.**
  `{} | count_over_time() by(.ls)`, on a span whose `ls` sits on its link and
  two spans whose `ls` sits on their scope, answers `lk-ls` 1, `sc-ls` 2 and
  `nil` for the rest; `{} | avg_over_time(.num)` reads the span's `num`, else
  its resource's, and so on through the five. The reference, reading two
  scopes, would label those spans `nil`. Asserted by
  `unscoped_keys_follow_the_five_scopes`
  (`crates/pulsus-read/tests/traces_query_v2_live.rs`).

### `traceql-compare-topn-tie-order` (issue #460) — **a deliberate refinement: our tie order is deterministic where the reference's is arbitrary**

- **What.** `compare(f[, topN[, start, end]])` keeps, per attribute and per
  side, that side's `topN` values ranked by the sum of their counts over
  the window. When two values have the **same** sum, which of them
  survives is not defined by the reference: `topN.get` sorts with
  `sort.Slice` (`pkg/traceql/engine_metrics_compare.go:548-563`, the `sort.Slice` at `:557-559`, @ v3.0.2),
  which is explicitly not a stable sort, so equal-sum entries come out in
  an order that depends on the input permutation and on Go's pivot
  choices. PulsusDB breaks the tie by **ascending value string, then stored type** (issue #597), so our
  answer is the same on every run and on every machine.

- **Measured, twice, on the reference.** Two corpora built for issue #460
  with all counts equal:

  | corpus | `topN` | reference survivors |
  |---|---|---|
  | 14 values, 1 span each | 2 | `i0`, `i1` |
  | 12 values, 1 span each | 10 | everything except `m05` and `m09` |

  Neither set is derivable from the values or the counts. There is nothing
  here to match.

- **Why this is a refinement and not a divergence to fix.** Matching an
  unstable sort would mean reproducing Go's `pdqsort` pivot selection,
  which is an implementation detail with no specification and no wire
  contract. Determinism is strictly more useful to a dashboard: the same
  query twice gives the same bars.

- **Consumer impact.** A user comparing two systems on a corpus where
  several values tie at the topN boundary can see a different *subset* of
  equal-count values. The **cardinality** is the same on both systems, the
  totals are the same, and every value above the boundary is the same. In
  Grafana Traces Drilldown's Comparison tab, `computeHighestDifference`
  ranks attributes on the largest |Selection − Baseline| across their
  rows, so an exchanged pair of equal-count values leaves the ordering
  unchanged.

- **How it is gated.** `crates/pulsus-read/src/traces/exec.rs`'s
  `the_topn_keep_is_cardinality_only_under_a_tie` asserts
  `n_kept == min(top_n, distinct)` and that our kept set does not depend
  on input order — and asserts **nothing** about which member survives.
  The live differential
  (`crates/pulsus-read/tests/compare_arity_differential.rs`) uses a fixture
  where every value has a **distinct** count, so tie order never enters a
  parity assertion.

### `traceql-search-metrics-completed-jobs` (issue #464) — **a repurposing, not a new field**

**Since issue #602 part 3c there is no truncated branch: a search is answered whole or refused, and every answer carries `completedJobs`/`totalJobs` as `1`/`1`. The `0`/`1` case below describes the code before it.**

- **What.** On `GET /api/traces/v1/search` and its `GET /api/search`
  alias, the `metrics` block carries `completedJobs`/`totalJobs` as `1`/`1`
  on a complete result and `0`/`1` on a truncated one, with the zero
  `completedJobs` **omitted** the way protojson omits a default-valued
  scalar. PulsusDB runs one search plan, so those are the only two values
  the pair ever takes. The reference reports real shard-job counts there,
  and also populates `inspectedBytes` on every response plus
  `totalBlocks`/`totalBlockBytes` once backend blocks exist. Measured on
  the pinned container (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`,
  this repo's `ci/tempo/tempo-compare.yaml` unmodified), same corpus, two
  store states:

  | store state | reference `metrics`, verbatim |
  |---|---|
  | fresh push, live-store only | `{"inspectedBytes":"21443","completedJobs":3,"totalJobs":3}` |
  | later, a completed block exists | `{"inspectedBytes":"21443","totalBlocks":1,"completedJobs":1,"totalJobs":1,"totalBlockBytes":"31127"}` |

  Ours, both branches: `{"completedJobs":1,"totalJobs":1}` and
  `{"totalJobs":1}`.

- **Why.** `tempopb.SearchResponse` has **no partiality field**.
  `PartialStatus` (`pkg/tempopb/tempo.proto:383-386` @ v3.0.2) is on
  `TraceByIDResponse`, `QueryRangeResponse` and `QueryInstantResponse`, and
  deliberately not on `SearchResponse`, so the jobs pair is the only
  incompleteness signal this route carries
  (`modules/frontend/combiner/response_metrics.go:19-38`,
  `modules/frontend/combiner/search.go:126-135`). Our previous answer —
  an invented `metrics.partial` — was worse than a repurposing: Grafana's
  Tempo datasource decodes a search response with `jsonpb.Unmarshal`
  (`pkg/tempo/search.go:95` @ `v13.1.5-11-g3c7375b`), unknown fields
  rejected, so one invented key returned an error instead of results.

  The two signals are not equivalent in kind. Ours is **exact and
  deterministic**: it is `true` for exactly the three partiality sources
  the engine records. The reference's is **racy and one-sided** — measured
  over 10 repetitions each, a 12-hour window over 5 traces, `limit=1`
  (truncated) gave `completedJobs < totalJobs` in 6 of 10 reps and equality
  in 4, while `limit=20` (complete) gave equality in 10 of 10. So on the
  reference, inequality implies "stopped early" and equality implies
  nothing.

- **What a consumer sees, named to the route.** On the **default Traces
  frame** of `GET /api/search` a truncated result shows no indicator at
  all, on either system: the datasource builds that frame from
  `response.Traces` alone (`pkg/tempo/search.go:178-281`) and reads no
  field of the metrics block. The **visible** exception is raw table mode,
  which is an ordinary `/api/search` screen — `tableType: raw` is routed
  from the same HTTP response (`search.go:104-121`) into
  `transformRawSearchResponse`, whose `json.MarshalIndent(response)`
  (`:508-519`) puts the literal `{"completedJobs":1,"totalJobs":1}` or
  `{"totalJobs":1}` into the "Raw response" cell. The **streaming** search
  path renders the pair as a progress gauge (`src/streaming.ts:289-320`),
  but PulsusDB mounts no streaming search route
  (`crates/pulsus-server/src/traces_api/mod.rs:103-130`), so that reading is
  unreachable for us.

- **What a consumer loses.** A client reading the pair as "shards
  outstanding" over-reads our `{"totalJobs":1}` when the truncation was a
  single trace's spanset overflow rather than an unfinished shard. The
  divergence is one-directional: we never report completeness we do not
  have.

- **How it is gated.** `crates/pulsus-server/src/traces_api/search_response.rs`'s
  `the_metrics_block_is_one_completed_job`
  and `every_metrics_key_is_a_tempopb_search_metrics_field` pin the whole
  object and the key set;
  `crates/pulsus-server/tests/traces_search_live.rs` asserts the real wire
  bytes against `test/fixtures/traces/search_metrics.json`, and
  `e2e/src/traces.rs` feeds the same two committed blocks to the
  differential's validity gate.

### `traceql-metrics-instant-empty-window-series` (issue #464, part 2) — **an empty answer, spelled two ways, on `GET /api/metrics/query`**

- **Route.** `GET /api/metrics/query` (and its `/api/traces/v1/metrics/query`
  and `/tempo/api/metrics/query` spellings) — the **instant** form only. The
  range form is a different message and is not described by this row.

- **What.** For a TraceQL metrics query whose window matches no spans, the
  two systems disagree in two separate ways, and only one of them is
  semantic. Measured 2026-08-29 against the pinned reference
  (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`,
  the digest `.github/workflows/ci.yml:651` pins, run with this repo's
  `ci/tempo/tempo-compare.yaml` unmodified) and against PulsusDB at
  `820e138`, same OTLP/JSON corpus pushed to both — 10 spans
  `resource.service.name="w2a"` and 4 `"w2b"` — with the filter
  `{resource.service.name="nope-w2"}`, which matches nothing:

  | `q` | reference | PulsusDB |
  |---|---|---|
  | `\| count_over_time()` | `{"series":[{"labels":[{"key":"__name__","value":{"stringValue":"count_over_time"}}]}],"metrics":{"completedJobs":1,"totalJobs":1}}` | **byte-identical** |
  | `\| rate()` | one `__name__="rate"` series, `value` omitted | **byte-identical** |
  | `\| count_over_time() by (resource.service.name)` | `{"metrics":{"completedJobs":1,"totalJobs":1}}` | `{"series":[],"metrics":{…}}` |
  | `\| max_over_time(duration)` | `{"metrics":{"completedJobs":1,"totalJobs":1}}` | one `__name__="max_over_time"` series, `value` omitted |
  | `\| quantile_over_time(duration, 0.5)` | `{"metrics":{"completedJobs":1,"totalJobs":1}}` | one `p=0.5` series, `value` omitted |
  | `\| histogram_over_time(duration)` | `{"metrics":{"completedJobs":1,"totalJobs":1}}` | `{"series":[],"metrics":{…}}` |

  Against a store with **no spans at all** the reference answers every one
  of the six with `{"metrics":{"completedJobs":1,"totalJobs":1}}`, including
  the ungrouped `count_over_time()`/`rate()` on which the two agree once any
  span exists; PulsusDB's six answers are unchanged from the table above.

- **Two mechanisms, deliberately recorded together and not split.**

  1. **Shape — `"series":[]` versus an absent `series` key.** protojson
     omits an empty repeated field, so the reference emits no `series` key;
     `serde` emits `"series":[]`. Both strict-decode as
     `tempopb.QueryInstantResponse` to zero series (verified with
     `jsonpb.Unmarshal` against the reference checkout's generated
     `tempopb`), so no client can tell them apart after decoding. This is
     the same mechanism as the range route's existing `"series":[]`, which
     `crates/pulsus-server/tests/api_conformance.rs` pins — it is one
     cross-route mechanism, and closing it on the instant route alone would
     create an asymmetry between our own two routes.
  2. **Semantics — a zero where the reference reports no-data.** For an
     ungrouped **aggregation** or **quantile** over an empty window we emit
     one series whose zero `value` is protojson-omitted, where the reference
     emits no series. Our `PlanKind::Agg` instant arm folds an absent row to
     `0.0` (`crates/pulsus-read/src/traces/exec.rs:1581-1594` @ bf195076, "an empty
     aggregate window is a 0-valued sample"), and the reference drops a
     series with no samples
     (`modules/frontend/metrics_query_handler.go:193-196` @ v3.0.2). This is
     the half a consumer can act on wrongly.

- **What a consumer sees.** An alert rule reading
  `max_over_time(duration)` through Grafana's Tempo datasource — which
  reaches this route by construction under Unified Alerting
  (`src/traceql/TempoQueryBuilderOptions.tsx:39,49-51` @ `v13.2.0`) —
  receives a series carrying a numeric zero from PulsusDB where Tempo
  returns no series. A rule written as "alert when the value drops below X"
  therefore fires on our no-data where it would stay silent on Tempo's.
  The reverse never happens: we never withhold a series the reference
  emits. `docs/api.md` §4.4 states the rule for readers in as many words —
  an absent `value` is a numeric zero, never no-data, and an empty `series`
  list is the only no-data signal — and
  `crates/pulsus-read/tests/traces_metrics_sql.rs`'s
  `shipped_metrics_shapes_and_limits_are_documented` pins that sentence.

- **Disposition.** Recorded, **not fixed**, and pre-existing: before issue #464 part 2
  the same series came back carrying a `samples[]` array, so part 2 changed
  the envelope and nothing about which series exist or what they hold.
  Whether either half becomes an issue is deferred — mechanism 1 should be
  settled as one cross-route change alongside the range route's identical
  `"series":[]`, not on this route alone.

### `traceql-parse-error-body-differs-by-route` (issue #464, part 2) — **a reference-side fact, recorded so the next comparison uses the right endpoint**

- **Route.** Three of them, which is the entire point of the row.

- **What.** The reference does not have *one* malformed-query body. For the
  same query `q=%7B` (a bare `{`), measured 2026-08-29 against the pinned
  container named in the entry above, all three answering `400`:

  | route | reference body, verbatim |
  |---|---|
  | `GET /api/metrics/query` | `compiling query: parse error at line 1, col 2: syntax error: unexpected $end` |
  | `GET /api/metrics/query_range` | `parse error at line 1, col 2: syntax error: unexpected $end` |
  | `GET /api/search` | `invalid TraceQL query: parse error at line 1, col 2: syntax error: unexpected $end` |

  Same parser, same message tail, three different prefixes: one, none, and a
  third.

- **Why this is a ledger row rather than a note.** A recorded claim of the
  form "the reference's parse-error body is X" is true on one of these
  routes and false on the other two, and the next person to check it will
  reach for whichever endpoint they happen to try — so the claim goes stale
  invisibly, without anything failing. The row therefore names the route in
  the row itself. It was found exactly that way: a plan cell carried the
  `/api/search` prefix against the `/api/metrics/query` row.

- **PulsusDB's side, unchanged.** We answer `400` with
  `content-type: text/plain; charset=utf-8` and our own message —
  `unexpected end of query at byte 1: expected a field, a literal, or '('`
  — on all three routes, carrying the byte offset the reference does not
  (`docs/api.md` §4.2, issue #384). Nothing here is a behaviour change and
  nothing is proposed: the row exists so that the *next* comparison is made
  against the right endpoint.

### `traceql-search-duration-ms-saturates-not-wraps` (issue #473) — **a value divergence at four wire fields, one operation**

- **Route.** `GET /api/traces/v1/search` and its `GET /api/search` alias —
  the only route that renders these fields
  (`crates/pulsus-server/src/traces_api/search.rs` is the sole caller of
  `search_response::render`). The trace-fetch route re-emits stored OTLP
  and is not described by this row.

- **What.** The response's `durationMs` is `uint32` on the wire
  (`TraceSearchMetadata.durationMs`, `pkg/tempopb/tempo.proto:139` @
  v3.0.2) and the reference fills it with an unchecked
  `uint32(spanset.DurationNanos / 1_000_000)`
  (`pkg/traceql/engine.go:295`), so a trace longer than ~49.7 days
  **wraps**. PulsusDB **saturates**: below `0` renders `0`, above
  `4294967295` renders `4294967295`. Two captured inputs, one output:

  | trace width | reference | PulsusDB |
  |---|---|---|
  | 2^53 + 1 ns (`9007199254740993`) | `417264662` | `4294967295` |
  | `i64::MAX` ns (`9223372036854775807`) | `2077252342` | `4294967295` |

  Ours is the **same number for both inputs**; the reference's two values
  differ. That is the whole discriminator: a wrapping renderer and a
  saturating one agree on every width at or below the boundary and can
  only be told apart by a pair like this one. The captured reference
  values live in
  `crates/pulsus-server/src/traces_api/search_response.rs`
  (`every_trace_width_renders_the_reference_captured_trace_object`) and
  are never edited to match us.

  The same operation covers the other three integers the response
  carries — `startTimeUnixNano` at the trace level and at the span level,
  and a span's `durationNanos`, all `uint64` on the wire
  (`pkg/tempopb/tempo.proto:138,159,160` @ v3.0.2). For those the upper
  clamp is inert (every `i64` fits a `u64`), so saturation there is
  exactly "below `0` renders `0`". A negative is reachable only from a
  write that bypassed `pulsus-write`; the projection exists so that such
  a value cannot render a minus-signed protojson string.

- **Why saturation and not the reference's wrap.** Saturation is
  monotonic and preserves a lower bound; wrapping does not. A 60-day
  trace wrapped is `889032704` ms — 10.3 days, an ordinary-looking
  duration a reader cannot distinguish from a genuinely short trace.
  Saturated it is `4294967295` ms — 49.7 days, visibly extreme, and a
  true lower bound. A consumer can act on "at least 49.7 days"; there is
  nothing to do with a plausible-looking number that is simply wrong.
  This is the same shape, for the same reason, as
  `detected-fields-limit-saturates-not-wraps` in
  `docs/benchmarks/logs-differential-ledger.md` — which is what makes it
  a rule rather than an ad-hoc call.

- **What a consumer sees, named at the client.** For a trace wider than
  ~49.7 days, the Duration column of a search result shows 49.7 days
  where the reference shows a shorter, plausible number. **Neither is the
  true duration.** For every other trace the two agree exactly. The
  reason this divergence is worth having at all is the other half of the
  change: a strict protobuf-JSON client decodes the search body with no
  per-field recovery, so a single out-of-domain integer returns an error
  instead of results and **one bad trace discards every trace of that
  response**. Before this change, a store containing one such trace made
  every search whose window matched it fail with an error where the
  results table should be — intermittent, data-dependent, and naming
  neither the field nor the trace.

- **How it is gated.**
  `crates/pulsus-server/src/traces_api/search_response.rs`:
  `duration_ms_saturates_into_the_wire_uint32_domain` (the boundary and
  the two-input identity),
  `every_trace_width_renders_the_reference_captured_trace_object` (the
  captured pair: the reference's values differ, ours are equal and equal
  to the maximum), and
  `every_integer_the_response_emits_lies_in_its_wire_domain` (the
  response-wide walk).
  `crates/pulsus-server/tests/traces_api_live.rs`:
  `search_response_integers_stay_inside_their_wire_domain_on_the_wire`
  asserts the wire bytes on the real route for the boundary width, the
  width one nanosecond below it, and an `i64::MAX` width.

- **Not referenced from `test/fixtures/traces/differential.json`, and it
  cannot be.** The search differential compares trace-ID **sets** only
  (`e2e/src/traces.rs`), so no fixture case can express a field-value
  divergence; a fixture entry that cannot carry the claim is not a record
  of it. `traceql-search-metrics-completed-jobs` above is the precedent
  for a ledger entry with no fixture case, and the fixture-to-ledger test
  (`informational_cases_are_recorded_in_the_committed_ledger`) constrains
  only the other direction. Adding a value-comparison axis to the
  differential is its own piece of work with its own measurement.

- **Also recorded here, out of scope and not fixed:**
  `crates/pulsus-read/src/traces/search_sql.rs` computes
  `max(timestamp_ns + duration_ns) AS trace_end_ns` in ClickHouse
  `Int64`, which wraps silently rather than erroring. That column feeds
  the `traceDuration` **intrinsic**, not the rendered `durationMs`, so it
  cannot reach this response — but `{ traceDuration > 1h }` would
  evaluate a negative width for a trace whose end overflows. Different
  surface, different rule; noted so the next person on that code finds it.

### `traces-v2-fetch-metrics-not-populated` (issue #474)

- **What:** `GET /api/v2/traces/{traceId}` returns an envelope whose
  field 2 (`metrics`) PulsusDB always emits present and at its default,
  encoding as the two bytes `12 00`. The reference populates it with a
  byte counter. Measured on the CI-pinned oracle
  (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad5870
  0aa96880653c3d8f7`, the digest at `.github/workflows/ci.yml:651`),
  booted on this repository's own `ci/tempo/tempo-compare.yaml`.

- **Why this is an exclusion and not a frozen value.** The reference's
  own number is not stable, and — this is the part that matters — it does
  not vary per request either. It moves in **plateaus**: several adjacent
  fetches of the same trace, with no ingest in between, return the
  identical value, and a later fetch returns a different one. Values
  observed across three machines and three runs, all on the same single
  trace: `1204089baf03`, `120408b2de01` (twice, on two machines),
  `120408c8f906`, `120408acb60a`, `120408969b05`, `120408e4bc03`.
  **Two adjacent fetches agreeing therefore proves nothing about
  stability** — a check that sampled the value twice and saw agreement
  would have concluded, wrongly, that it could be frozen. The plateau, not
  the spread, is why the field is excluded from comparison rather than
  pinned.

- **What a consumer sees.** The Grafana Tempo datasource reads this block
  only to report bytes inspected for a trace fetch; PulsusDB has no
  equivalent read-accounting to report, so the number is zero rather than
  wrong. The block is **present and empty**, never absent — the
  datasource dereferences it without a nil check, which is the whole
  subject of issue #474.

- **How it is gated.** Every v2 comparison in the suite compares field 1
  (the trace) byte-for-byte and asserts our field 2 is exactly `12 00`;
  the reference's field 2 is **never** compared.
  `crates/pulsus-server/tests/trace_nullable_wire_differential.rs`
  (`the_committed_capture_matches_the_live_reference`) parses field 1 out
  of the reference's envelope and drops the rest;
  `crates/pulsus-server/tests/traces_api_live.rs`
  (`absent_submessages_are_materialized_present_and_empty_on_the_wire`)
  asserts our own whole body, tail included.

- **Precedent.** `traceql-search-metrics-completed-jobs` above already
  omits the same class of counter on the search surface, for the same
  reason.

### `traces-v2-fetch-get-only` (issue #474)

- **What:** `POST /api/v2/traces/{traceId}` is `405` with
  `Allow: GET,HEAD` for PulsusDB. The reference answers `200` with the
  same envelope a `GET` returns — measured on the same pinned oracle:
  `POST /api/v2/traces/<absent id>` → `200`, `Content-Length: 25`, body
  `{"trace":{},"metrics":{}}`. Its v1 twin, by contrast, answers `404` for
  the same `POST`, so the reference routes the verb on both routes and the
  difference between them is only the empty-trace status.

- **Why we do not match it.** The whole Tempo-compat alias surface is
  `GET`-only, and `api_conformance` already pins `405 Allow: GET,HEAD` on
  the v1 twin. Matching the reference here would make one route of
  fourteen answer a verb its thirteen siblings refuse, for no consumer:
  the datasource issues `GET` on trace-by-ID, and no named client sends
  `POST` to this path.

- **What a consumer sees.** Nothing, unless it sends a verb no known
  client sends. A caller that did would get `405` with an `Allow` header
  naming the verbs that work, rather than a body.

- **How it is gated.** `crates/pulsus-server/tests/api_conformance.rs`,
  `assert_traces_fetch_v2_route`'s `undocumented-method-405` cell, which
  also asserts the router-generated `405` carries no `Vary: accept`.

### `traces-fetch-json-emits-proto3-defaults` (issue #474) — **a representation difference on two named routes, recorded because nothing recorded it**

- **The routes.** `GET /api/traces/v1/trace/{traceId}`, its three aliases
  (`/api/traces/{traceId}`, `/api/traces/{traceId}/json`,
  `/tempo/api/traces/{traceId}`), and `GET /api/v2/traces/{traceId}` —
  in every case under `Accept: application/json`, and on the `/json`
  suffix route unconditionally. **The protobuf representation of all of
  these is unaffected**: it is byte-identical to the reference's, which
  is what issue #474 changed and what the wire tests gate.

- **What:** our JSON emits proto3 default values; the reference omits
  them. Measured on the CI-pinned oracle
  (`grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad5870
  0aa96880653c3d8f7`, the digest at `.github/workflows/ci.yml:651`) and
  on a `pulsusdb` spawn, both fed the identical four-span fixture in
  `crates/pulsus-server/tests/fixtures/trace_nullable_wire/capture.json`.
  For the probe whose sender omitted `status` entirely, the span object
  reads:

  | | reference | PulsusDB |
  |---|---|---|
  | `status` | `{}` | `{"message":"","code":0}` |
  | `traceState`, `parentSpanId`, `flags` | omitted | `""`, `""`, `0` |
  | `attributes`, `events`, `links` | omitted | `[]`, `[]`, `[]` |
  | `droppedAttributesCount`, `droppedEventsCount`, `droppedLinksCount` | omitted | `0`, `0`, `0` |
  | `schemaUrl` (both levels) | omitted | `""` |
  | `resource`, `scope` | `{}` | every field spelled out at its default |

  Three further differences on the same bodies, measured at the same
  time and recorded here so a future JSON comparison uses the right
  expectations rather than rediscovering them: ids are **base64** on the
  reference and **hex** for us (`"uwAAAAAAAAE="` vs `"bb00000000000001"`);
  `kind` is the **enum name** on the reference and the **number** for us
  (`"SPAN_KIND_INTERNAL"` vs `1`), and likewise `status.code`
  (`"STATUS_CODE_ERROR"` vs `2` on the probe whose sender set a real
  status); and on the **v1** route only, the reference's top-level key is
  `batches` where ours is `resourceSpans` — on the **v2** route the
  reference uses `resourceSpans`, the same as ours. That last one is why
  this row names the route for every claim: the reference answers the
  same trace with two different key names depending on which of its own
  routes you ask.

- **Why we do not match it.** No consumer branches on the difference: a
  client decoding either body reads the same values, because an omitted
  proto3 field and a field present at its default are the same value by
  definition. The bar here is consumer impact, not byte identity.
  Matching would mean changing the JSON representation of the whole §4.1
  trace-fetch surface — the ids, the enums, the omission rule, and the v1
  top-level key — which moves an established response shape for every
  existing consumer of that route. That is a separate piece of work with
  its own measurement, and issue #474 put it out of scope explicitly.

- **What issue #474 did and did not change here.** Default emission is
  **pre-existing**, and that is checkable rather than asserted: the
  fields above that #474 never touches — `traceState`, `flags`,
  `droppedAttributesCount`, `schemaUrl` — are emitted at their defaults
  on the same bodies. (`kind` is deliberately NOT in that list: the
  fixture sets it to `1` and the proto3 default is `0`, so a body
  carrying `kind` shows a field with a value, not a default being
  emitted. Its numeric-versus-enum-name difference is real and is
  recorded above.) What #474 changed is three keys that
  previously serialised as JSON `null` (`resource`, `scope`, `status`,
  measured directly on an unfilled `TracesData`) and now serialise as
  default-valued objects. **`null` was further from the reference's `{}`
  than the default-valued object is**, so the change moves this
  representation toward the reference on those three keys while leaving
  the omission rule itself untouched.

- **Not documented before this row, and the prior claim was wrong.** An
  earlier draft of `docs/api.md` §8.1 justified our populated JSON body
  by citing "§4.1's OTLP protojson convention (hex ids, no default
  omission)". §4.1 documents the hex ids, the camelCase keys and the
  64-bit-integers-as-strings rule; **it has never documented a
  default-emission rule**, and the repository documents us *following*
  protojson default omission elsewhere (a zero sample `value`, a zero
  `completedJobs` — `docs/api.md` §4.4 and §4.2). The citation was
  circular: the only text in the tree saying "no default omission" was
  the §8.1 sentence doing the citing. §4.1 now states the actual
  behaviour and points here.

- **How it is gated.** Nothing gates the populated JSON body against the
  reference, and that is deliberate rather than an omission: there is no
  captured reference JSON to compare against, because this row exists to
  say the two are not comparable. What **is** gated is the part that must
  match — the absent-trace v2 JSON body, byte-exact at 25 bytes, in
  `crates/pulsus-server/tests/trace_nullable_wire_differential.rs`
  (against the live reference) and in
  `crates/pulsus-server/tests/api_conformance.rs`
  (`assert_traces_fetch_v2_route`, against a live spawn) — and our own
  populated JSON shape, in
  `crates/pulsus-server/src/traces_api/fetch_v2.rs`
  (`the_populated_json_envelope_nests_resource_spans_under_trace`), which
  asserts the `status` object this row describes so a change to the
  serializer reddens rather than passing silently.

### `traceql-intrinsic-scope-unserved-names` (issue #475) — **four intrinsics we deliberately do not offer as tags**

- **Route.** `GET /api/traces/v1/tags`, `GET /api/v2/search/tags` and
  `GET /api/search/tags` — the `intrinsic` scope's tag list. The two
  values routes are **unaffected** and the row says so explicitly:
  `GET /api/v2/search/tag/nestedSetLeft/values` (and its native twin)
  answers `200 {"tagValues":[]}`, because an intrinsic absent from the
  served NAME list is still an intrinsic for a value LOOKUP.

- **What.** `pulsus_traceql::Intrinsic` has 21 variants
  (`crates/pulsus-traceql/src/ast.rs`). Four of them carry an explicitly
  EMPTY spelling list and are therefore absent from the served scope:
  `span:childCount`, `nestedSetParent`, `nestedSetLeft`,
  `nestedSetRight`. The remaining 17 contribute 25 spellings (8 variants
  with two spellings, 9 with one), which is the served list.

- **Why they are absent.** They are query-time structural properties of a
  span, not tags a user picks from a dropdown; offering them would put
  values in an autocomplete that no value lookup can ever populate. The
  list of 25 was measured equal, byte for byte, to the pinned reference
  build's own `intrinsic` scope during planning on 2026-08-30 (issue
  #475), so this is a decision recorded against our own vocabulary rather
  than a divergence from the reference's.

- **What is gated.** `crates/pulsus-server/src/traces_api/intrinsics.rs`
  pins the 25 names as a literal and asserts the four empty slices;
  `crates/pulsus-traceql/src/ast.rs` asserts that both discovery matches
  have NO wildcard arm, so a variant added later cannot go silently
  unserved — it fails to compile until someone chooses.

### `traceql-tag-discovery-ordering` (issue #475) — **ours is deterministic where the reference's varies between requests**

- **Route.** `GET /api/v2/search/tags` (the `scopes` order) and
  `GET /api/v2/search/tag/{tag}/values` (the value order). The native
  twins are identical to the aliases by construction.

- **What was measured.** During planning on 2026-08-30 against the pinned
  reference build, three requests to the SAME process over the SAME
  corpus that select the same scope set — unscoped, `?scope=none`,
  `?scope=` — returned three different scope orders, and four consecutive
  `status` value requests returned three different value orders.

- **Ours.** The `intrinsic` scope first, then the catalog scopes in
  `(scope, key)` ascending order; values ascending for a catalog read and
  in grammar order for the two closed keyword sets. Deterministic on
  every request.

- **Disposition.** A deliberate refinement, no code proposed. A client
  that depends on the order gets a stable answer from us and an unstable
  one from the reference, so any future comparison of these bodies must
  compare SETS, not sequences.

### `traceql-intrinsic-shadows-attribute-lookup` (issue #475) — **a bare intrinsic spelling wins over an attribute of the same name**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values` **only** — explicitly NOT
  `GET /api/search/tag/{tag}/values`, which keeps the attribute-only
  reading (see `traceql-v1-tag-values-statics-unimplemented`).

- **What.** On those two routes a `{tag}` that is an intrinsic spelling is
  answered from the static vocabulary and the catalog is not read. So in
  a store holding a user attribute keyed `status`, `.../tag/status/values`
  answers `ok`/`error`/`unset`, not that attribute's values. The attribute
  remains reachable by its scoped spelling: `.../tag/span.status/values`
  answers `degraded` on the same store.

- **Why this is the right shape.** The alternative — union the static list
  with a catalog read — leaves the collision in place: the dropdown then
  offers both the keywords and whatever a same-named attribute happens to
  hold, which is the wrong-values case the issue exists to remove. The
  reference does not read its store for these keys at all.

- **Gated by.** `crates/pulsus-server/tests/traces_tags_live.rs`
  (`intrinsic_discovery_answers_from_the_vocabulary_and_reads_no_trace_table`)
  on a corpus that carries the colliding `status` attribute, so the two
  behaviours give different bytes.

### `traceql-v1-tag-values-statics-unimplemented` (issue #475) — **the v1 flat values route serves no static values, matching the reference**

- **Route.** `GET /api/search/tag/{tag}/values`. The row also states the
  other half: `GET /api/v2/search/tag/{tag}/values` answers the same two
  keys from our statics.

- **What was measured.** During planning on 2026-08-30 against the pinned
  reference build, on a store seeded with a user attribute keyed
  `status`: `/api/search/tag/status.code/values` →
  `{"tagValues":["error","ok","unset"]}` and
  `/api/search/tag/error/values` → `{"tagValues":["true"]}` (its own v1
  static map), while `/api/search/tag/status/values` →
  `{"tagValues":["degraded"]}` — its store read, not a static.

- **Ours.** `GET /api/search/tag/status/values` → `{"tagValues":["degraded"]}`
  — the same store-read answer. We implement none of the reference's v1
  static map (`status.code`, `error`), and no client of ours reads status
  values off the v1 route.

- **Extended by issue #478.** The same row now also covers `name`: the
  native and v2 routes answer it from `trace_spans`, and the v1 flat
  route keeps its attribute-only reading, so `GET /api/search/tag/name/values`
  answers `{"tagValues":[]}` on a corpus with no attribute keyed `name`
  where the reference answers with its span names. Measured on the
  captured corpus. The v1 route also ignores `q`, on both sides.

- **Cases.** `Q-AQ`, `Q-AR`.

- **Disposition.** No code. The split is deliberate parity: a v1 lookup
  conflates an intrinsic with an attribute of the same name, which is
  exactly the defect removed on v2.

### `traceql-intrinsic-values-empty-pending-span-names` (issue #475) — **an open-valued intrinsic answers empty where the reference answers from its store**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`.

- **What.** For an intrinsic with no closed value set — `duration`,
  `rootName`, `span:id`, every one except `name`, `status` and `kind` —
  we answer `200 {"tagValues":[]}`. Measured during planning on
  2026-08-30, the pinned reference build answers
  `/api/v2/search/tag/name/values` with the three **span** names its
  store holds.

- **`name` left this row in issue #478**, which is the work the last
  bullet below anticipated: it is served from `trace_spans` on the native
  and v2 routes, through a day-grain projection, and the remaining
  open-valued intrinsics are unchanged. The row stays for them.

- **Why empty rather than a store read.** Before issue #475 that lookup
  fell through to a bare-key catalog read, which answered with span
  EVENT names (the catalog carries one `event:intrinsic`/`name` row per
  span event) — a syntactically valid query against a real intrinsic,
  populated with values from the wrong thing, and occasionally matching
  by coincidence when an event and a span share a name. An empty list is
  legible; that was not.

- **What remains.** The other open-valued intrinsics. Each would need its
  own read and its own index story — `span:id` and `duration` in
  particular enumerate values that are not a discoverable set — so this
  row is the placeholder for that decision, not a permanent one.

### `traceql-v1-flat-tag-names-order` (issue #475) — **catalog order, not sorted**

- **Route.** `GET /api/search/tags`.

- **What.** Our flat `tagNames` are the distinct keys in catalog
  `(scope, key)` order, deduplicated on first occurrence. Measured during
  planning on 2026-08-30, the pinned reference build returns the same SET
  sorted ascending. Pre-existing, unchanged by issue #475; recorded
  because the two are byte-different and a future comparison must compare
  sets.

### `traceql-v1-flat-empty-value-dropped` (issue #475) — **we emit the empty string, the reference omits the element**

- **Route.** `GET /api/search/tag/{tag}/values`.

- **What.** For an attribute whose stored value is the empty string, our
  v1 flat body is `{"tagValues":[""]}`; measured during planning on
  2026-08-30, the reference returns `{"tagValues":[]}`.

- **Note the asymmetry with the typed routes, which issue #475 changed.**
  On the native and v2 typed routes an empty value now omits the `value`
  key (`{"type":"string"}`), the canonical protobuf JSON mapping for a
  default-valued scalar. The v1 flat projection has no key to omit — the
  element is the value — so matching the reference there would mean
  dropping the element, which changes the list length. Not done, not
  proposed; recorded so the difference between the two shapes is not read
  as an oversight in one of them.

### `traceql-v2-bare-attribute-key-accepted` (issue #475) — **we accept a bare non-intrinsic key where the reference rejects it**

- **Route.** `GET /api/v2/search/tag/{tag}/values`. The native twin
  (`GET /api/traces/v1/tag/{tag}/values`) has no reference counterpart,
  and this row does not imply one.

- **What.** `GET /api/v2/search/tag/spanID/values` answers `200` with the
  matching attribute values from the five attribute scopes. Measured
  during planning on 2026-08-30, the pinned reference build answers `400`
  (`please provide a valid tagName: …`) for every bare key that is not an
  intrinsic spelling, and likewise rejects a `trace.`-prefixed key, which
  we treat as an ordinary bare key.

- **Disposition.** A documented superset, unchanged by issue #475. Our
  acceptance is strictly more permissive, so no client that works against
  the reference breaks against us.

### `traceql-tag-routes-metrics-object-absent` (issue #475) — **the reference's tag bodies carry a `metrics` object we do not emit**

- **Route.** Measured on three: `GET /api/v2/search/tags`,
  `GET /api/search/tags` and `GET /api/v2/search/tag/{tag}/values`. **Not
  captured on `GET /api/search/tag/{tag}/values`** — stated rather than
  assumed.

- **What.** Measured during planning on 2026-08-30, the pinned reference
  build's tag bodies carry a trailing `"metrics":{...}` (for example
  `{"scopes":[],"metrics":{"inspectedBytes":"18694"}}`), present even when
  the answer is empty. Ours carry no such key on any tag route.

- **Disposition.** Docs-only, no code. Recorded separately from
  `traceql-intrinsic-scope-on-empty-store`, which cross-references it, so
  the two are not read as one difference.

### `traceql-intrinsic-scope-on-empty-store` (issue #475) — **a reference-side fact, recorded because our contract would have gone wrong silently**

- **Route.** `GET /api/v2/search/tags?scope=intrinsic` and the unscoped
  `GET /api/v2/search/tags`, against a store holding no spans.

- **What was measured.** During plan review on 2026-08-30, against an
  EMPTY store, the pinned reference build returned `200` with `scopes` =
  one entry named `intrinsic` carrying the 25 names, and answered the
  unscoped route with the same intrinsic-only body; `?scope=resource` and
  `?scope=span` each returned `{"scopes":[],"metrics":{}}`, and
  `/api/v2/search/tag/name/values` returned `{"tagValues":[],"metrics":{}}`.

- **Ours.** The same 25 names in the same order, without the `metrics`
  object — whose absence is the separate row
  `traceql-tag-routes-metrics-object-absent` above.

- **Why the row exists.** Our static lists are unconditional by design, so
  an empty store still returns them. That was our own contract before this
  measurement and would have become wrong, with nothing failing to say so,
  if the reference had gated its list on store contents. It does not.
  **No code change.** The empty-database cells in
  `crates/pulsus-server/tests/api_conformance.rs` are what hold our half.

### `traceql-untyped-intrinsic-cross-type-operand` (issue #476) — **a cross-type `=`/`!=` on an untyped intrinsic**

- **Route.** `GET /api/search`, and the same leaf on
  `GET /api/metrics/query_range`.

- **Queries.** `{instrumentation:name=5}`, `{instrumentation:version=5}`
  and the `!=` forms. The reference's `impliedType` has no arm for either
  intrinsic, so its own validator accepts them.

- **Three measured answers** (captured during planning on 2026-08-31
  against the pinned reference build):
  - the reference, on a store holding a block in range: **`500`**, with a
    store-internal message;
  - the same reference, on a time range selecting no block: `200`
    `{"traces":[]}`;
  - PulsusDB: `200` with no matching span.

- **Chosen: ours.** The reference's own validator accepts the query, and a
  `500` for something a server has just validated is not behaviour to
  reproduce. It is also the answer the surrounding language already gives:
  a cross-type comparison resolves to "no match" for every other operator
  here, so our previous `400` was the outlier, not the `200`.

- **Disposition.** Ratify-documented-difference. No fixture case references
  this entry — the divergence is in a status code the differential corpus
  does not exercise, and it is recorded so the next reader does not treat
  the reference's `500` as the target.

### `traceql-tag-values-q-lenient-parse-not-reproduced` (issue #478) — **an unparseable `q` widens here and sometimes narrows there**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`.

- **What.** Both sides answer `200` to a `q` that is well-formed input
  and does not parse as TraceQL — that much is parity, and it is the
  load-bearing half: the query editor sends the whole half-typed
  expression as `q` on every distinct prefix a user types through, so a
  `400` there would break autocomplete for input the client cannot avoid
  sending. (Two classes ARE rejected on our side below the interpretation
  layer, by the HTTP transport, and neither is a shape an editor emits:
  raw invalid UTF-8 in the request target is `400`, and a `q` past the
  64 KiB request-target bound is refused `414`/`431`. Both are bounded and measured in
  `crates/pulsus-read/src/traces/spans/tags.rs`' module doc and pinned
  by `the_q_tolerance_stops_at_input_that_is_not_well_formed`; the
  reference was not probed for either, so no parity claim is made about
  them.) What differs is the ANSWER. We drop the
  whole unparseable `q` and return the unnarrowed list. Measured on the
  captured corpus, the reference sometimes returns a NARROWED list
  instead — it recovers complete condition groups from the incomplete
  text and applies them, and once returned an EMPTY list for a prefix we
  answer in full.

- **Cases.** `Q-I`, `Q-J`, `Q-L`, `Q-M`. (`Q-K` and the fourteen other
  malformed shapes agree: both sides answer the full list.)

- **Disposition.** Ratify-documented-difference. Reproducing the
  reference's incomplete-matcher recovery would mean a second, lenient
  parser beside the real one, whose disagreements with the real one are
  exactly the bugs a query language cannot afford. Widening is always a
  superset of the correct answer for a prefix that is still being typed,
  which is the direction a dropdown can absorb.

- **Gated by.** `crates/pulsus-server/tests/trace_tag_values_differential.rs`
  (the oracle leg replays the reference side) and
  `crates/pulsus-server/tests/traces_tag_values_narrow_live.rs` (ours).

### `traceql-tag-values-q-partial-pushdown` (issue #478) — **conjuncts are compiled whole; only those not testable on one span drop**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`.

- **What.** Each conjunct on the root filter's `&&` spine is compiled
  whole, so a `||` subtree, a `!` and a negated condition narrow the
  value read. A trace-level condition (`traceDuration`, `rootName`,
  `rootServiceName`) narrows through the per-trace table. Dropped are a
  structural root (`{a} >> {b}`), a pipeline stage, a conjunct on
  `span:childCount`, the nested-set numbering or a per-trace operand
  value, and conjuncts past the eighth — every drop widens, because a
  conjunction with a conjunct removed matches a superset.

- **Cases.** none: `Q-W` now agrees.

- **Disposition.** Ratify-documented-difference, with room to close. The
  rule that makes it safe is structural rather than case-by-case: a term
  is only ever taken from the `&&` spine, so no drop can narrow.

- **Gated by.** `crates/pulsus-read/src/traces/spans/tags.rs`' unit
  tests for the drop rules, plus the two legs above.

### `traceql-tag-values-unscoped-attr-narrows-here` (issue #478) — **the unscoped `.attr` form narrows for us and does not there**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`.

- **What.** `q={.http.method="GET"}` is an unscoped attribute condition.
  We push it as an index probe with no `scope` predicate, so it matches
  the key in every attribute scope and the answer narrows. Measured, the
  reference returns the unnarrowed list for the same query on the same
  corpus.

- **Cases.** `Q-X`.

- **Disposition.** Ratify-documented-difference. Narrowing is what the
  dropdown is for and the unscoped form is the one the editor emits when
  a user types a bare key; answering it unnarrowed would be the defect
  this issue exists to remove.

### `traceql-tag-values-requested-tag-condition-applied` (issue #478) — **a condition on the tag being listed applies here**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`.

- **What.** When `q` carries a condition on the very tag whose values are
  being listed — `/tag/name/values?q={name="pay"}` — we apply it like any
  other conjunct, so the answer is the values that satisfy it (none, for
  a name no span carries). Measured, the reference ECHOES the requested
  condition's operand instead: it answered `["pay"]` for a corpus holding
  no span of that name, and answered the unnarrowed list for the regex
  form `{name=~".*charge.*"}` where we answer the two matching names.

- **Cases.** `Q-Y`, `Q-Z`.

- **Disposition.** Ratify-documented-difference. Offering a value no span
  carries is a dropdown entry that matches nothing when picked.

### `traceql-tag-values-window-is-day-granular` (issue #478) — **RETIRED by #598 part 2: the window is `[start, end)`**

- **Retired 2026-10-17.** The values route's store reads now use `[start, end)` at nanosecond precision, so `Q-AZ` answers `[]`, as the reference does. The text below is kept as the record.

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`, for the reads that touch the
  span tables — the span-`name` values and any `q`-narrowed values. An
  unnarrowed attribute-value read is still the time-less catalog read and
  ignores the window entirely.

- **What.** A supplied `start`/`end` is widened to the UTC days it
  touches, and an absent one resolves to `reader.traceql_tag_lookback`
  (24 h). A sub-day window therefore answers over its whole day here. The
  sharpest instance is a zero-width range (`start == end`): the reference
  answers `[]`, we answer the values of the UTC DAY that instant falls
  in. The case is issued at the corpus's own span instant, so the day it
  resolves to is the corpus's day at every wall clock — placing it
  anywhere else makes the recorded answer depend on the hour the suite
  runs at, which is measured: a probe an hour before the corpus answers
  `[]` between 00:01:00 and 01:01:00 UTC and the corpus's ten values the
  rest of the day, because only then do the two sit either side of a UTC
  midnight.

- **Why day-granular.** A sub-day `timestamp_ns` predicate prunes nothing
  on `trace_spans` — the sorting key is `(trace_id, timestamp_ns)`, so
  with `trace_id` unconstrained the second key column cannot prune — and
  it would defeat the `span_name_day` projection, whose own key is the
  day expression. So the finer predicate costs the same and buys a
  narrower answer only by accident of where a day boundary falls.

- **Cases.** `Q-AZ`.

- **Disposition.** Ratify-documented-difference. Over-reporting inside a
  day is the safe direction for a dropdown: a value that exists is
  offered.

### `traceql-tag-values-span-name-byte-cap` (issue #478) — **an over-long span name is reported capped**

- **Route.** `GET /api/traces/v1/tag/{tag}/values` and
  `GET /api/v2/search/tag/{tag}/values`, for `name`/`span:name`.

- **What.** A span name longer than 8,192 bytes is reported as its first
  2,048 code points — the same byte cap every other string column on this
  surface carries, so one cap rule covers the search results and the tag
  values. Measured on a 9,000-character name, the reference returns the
  whole name.

- **Cases.** `T-CAP`.

- **Disposition.** Ratify-documented-difference. The cap is the shipped
  rule for string columns on this surface; exempting one read would make
  the same name render two lengths in one product.

### `traceql-tag-values-range-error-text` (issue #478) — **same status and content type on a range fault, our own wording**

- **Route.** All six §4.3 routes: `GET /api/traces/v1/tags`,
  `GET /api/v2/search/tags`, `GET /api/search/tags`,
  `GET /api/traces/v1/tag/{tag}/values`,
  `GET /api/v2/search/tag/{tag}/values` and
  `GET /api/search/tag/{tag}/values`.

- **What.** A malformed timestamp, a half-supplied range and an inverted
  range are `400 text/plain; charset=utf-8` on both sides — measured, on
  every one of the reference's four tag routes. The BODY text is ours: it
  follows the §4.2 range grammar this product already ships, where the
  reference's ends in its runtime's own integer-parse error for one shape
  and names a configured maximum-window-width setting for another. The
  reference's bodies are deliberately not quoted in the fixture; the
  status and the content type are what is asserted against it.

- **Also.** We have no maximum-window-width rule, so a window wider than
  the reference's configured maximum is answered here and rejected
  there. The bound that exists instead is the reader row budget
  (`reader.traceql_scan_budget_rows`), which is a `422 query_too_broad`.

- **Cases.** `/api/search/tag/name/values|half_end`, `/api/search/tag/name/values|half_start`, `/api/search/tag/name/values|inverted`, `/api/search/tag/name/values|malformed_end`, `/api/search/tag/name/values|malformed_start`, `/api/search/tag/name/values|zero_end`, `/api/search/tag/name/values|zero_start`, `/api/search/tags|half_end`, `/api/search/tags|half_start`, `/api/search/tags|inverted`, `/api/search/tags|malformed_end`, `/api/search/tags|malformed_start`, `/api/search/tags|zero_end`, `/api/search/tags|zero_start`, `/api/v2/search/tag/name/values|half_end`, `/api/v2/search/tag/name/values|half_start`, `/api/v2/search/tag/name/values|inverted`, `/api/v2/search/tag/name/values|malformed_end`, `/api/v2/search/tag/name/values|malformed_start`, `/api/v2/search/tag/name/values|zero_end`, `/api/v2/search/tag/name/values|zero_start`, `/api/v2/search/tags|half_end`, `/api/v2/search/tags|half_start`, `/api/v2/search/tags|inverted`, `/api/v2/search/tags|malformed_end`, `/api/v2/search/tags|malformed_start`, `/api/v2/search/tags|zero_end`, `/api/v2/search/tags|zero_start`.

- **Disposition.** Ratify-documented-difference. Matching the status is
  what a client can act on; reproducing another runtime's parse-error
  text is not parity, it is imitation.

### `traceql-tag-values-narrowed-set-complete-here` (issue #478) — **the reference under-reports a narrowed value list; we return the complete set**

- **Route.** `GET /api/v2/search/tag/{tag}/values`.

- **What was measured.** On the captured corpus, with the same window:
  `/api/v2/search/tag/span.http.status_code/values?q={resource.service.name="pay"}`
  returned `[201]` from the reference, while its own
  `/api/v2/search/tag/name/values` for the SAME condition listed the span
  named `a`, and `/api/v2/search/tag/span.http.status_code/values?q={name="a"}`
  returned `[200]`. So a value the condition matches was absent from the
  narrowed list. The same shape appeared for the `checkout` service (only
  `500`, with `200` missing) and did not appear for `cart`. Reproduced on
  two independent container runs.

- **Ours.** Both values, `200` and `201`: the narrowed read is a `DISTINCT`
  over the values on the matching spans, so it cannot omit a value
  that set carries.

- **Cases.** `Q-AM`.

- **Disposition.** Deliberate divergence — the reference is wrong here.
  A dropdown that omits a value present on a matching span sends the user
  to a query that returns nothing. **The mechanism behind the reference's
  omission was not established**, only the observation; recorded so the
  next reader does not treat its answer as the target.

### `traceql-matched-span-attribute-order` (issue #479)

- **What:** the ORDER of a matched span's projected `attributes` array on
  `GET /api/traces/v1/search` and its `/api/search` alias. PulsusDB emits
  the projection groups in a deterministic first-appearance order — filter
  order, then leaf pre-order, then `select()` order. The reference's order
  is not stable.
- **Observed:** the same five-attribute query issued six consecutive times
  against the pinned reference returned six DISTINCT key orders
  (`['city','http.method','ratio','user.id','deployment.environment']`,
  `['deployment.environment','ratio','user.id','city','http.method']`,
  `['http.method','ratio','user.id','deployment.environment','city']`,
  `['user.id','deployment.environment','ratio','city','http.method']`,
  `['ratio','user.id','city','deployment.environment','http.method']`,
  `['ratio','user.id','http.method','deployment.environment','city']`).
  Six draws show the order is not fixed; nothing more is claimed from six
  draws.
- **Triage:** ratify-documented-difference. An unordered map has no order
  to reproduce, and inventing one would be copying an artefact rather than
  a rule. Determinism is strictly better for a consumer and for our own
  byte-exact response goldens.
- **Disposition:** parity on this mechanism is compared as a MULTISET, on
  both routes — `crates/pulsus-read/tests/traces_search_projection_differential.rs`
  sorts both sides before comparing, so a reordering passes by design and
  an added or dropped key fails.

### `traceql-matched-span-negated-attribute-value-absent` (issue #479)

- **What:** a NEGATED attribute condition (`!=`, `!~`, or any leaf under
  `!` / `= nil`) projects no attribute on
  `GET /api/traces/v1/search` or its `/api/search` alias. The reference
  emits the matched span's stored value.
- **Observed:** `{span.http.method != "GET"}` — the reference returns the
  `POST` and `DELETE` spans each carrying
  `attributes:[{"key":"http.method","value":{"stringValue":"…"}}]`;
  PulsusDB returns the same two spans with no `attributes` key.
- **Triage:** gap, deliberately deferred. A negated leaf knows only that
  the span is NOT in the probe's result set, so the value is not in hand:
  supplying it needs a second, key-only value read whose cost was measured
  at 4.3x–70x the membership read's bytes plus one serial round trip per
  batch per key. The query-performance mandate is why this is deferred to a later change and
  not an omission.
- **Disposition:** remaining work on issue #479. Our answer (absent) is
  pinned live by
  `crates/pulsus-server/tests/traces_search_live.rs::the_matched_span_projection_follows_the_reference_rule`
  so later work has a diff to move rather than a silent change.

### `traceql-matched-span-multi-field-leaf-not-projected` (issue #479)

- **What:** a condition that does not filter on exactly one field projects
  no attribute on `GET /api/traces/v1/search` or its `/api/search` alias:
  field-vs-field (`{.a = .b}`), cross-attribute arithmetic that did not
  push down (`{.a + .b > 5}`), boolean-vs-boolean (`{.a = .b = .c}`),
  boolean truthiness under `!` (`{!.a}`), event/link SET comparisons
  (`{.a = event:name}`), trace-context leaves (`{traceDuration > 1s}`,
  `{rootName = …}`, `{span:childCount > 0}`), folded constants
  (`{"x" = "y"}`), and a `by()` key.
- **Observed:** the trace-context class agrees with the reference today —
  four of its five operands are among the seven envelope fields the
  reference never projects either, and `span:childCount` is not collected
  by the reference in EITHER position (`{span:childCount>0}` returns no
  spans there, and `| select(span:childCount)` returns a span with no
  `attributes` key at all). The other classes are not characterised
  against the reference on this mechanism.
- **Triage:** gap for the multi-field classes, agreement for the
  trace-context one. There is no single field to key an entry by when a
  leaf names two, and picking one would be an invention.
- **Disposition:** remaining work on issue #479. Pinned hermetically by
  a unit test of the previous search engine, deleted with it by #602 part 2c-2b-2,
  which asserts the planner builds no projection source for each shape and
  carries a positive control so "nothing" is the shape's doing. On the search route since issue #602 part 2b: `traces_compile_v2.rs`'s `a_multi_field_condition_projects_nothing_on_the_statement`.

### `traceql-matched-span-nil-condition-instance-state` (issue #479)

- **What:** whether the reference's answer to an ABSENCE condition
  (`{ .a = nil }`) on `GET /api/traces/v1/search` and its `/api/search`
  alias depends on which attribute KEYS the instance has ever ingested,
  rather than only on the spans in the queried window. Recorded because a
  differential whose oracle answers from instance-wide state, not from the
  corpus under test, has no stable pin — and because it was seen once.
- **Reported once, during the first round of this issue's code review.** On ONE
  reference instance carrying two corpora pushed by two different legs,
  `{ .a = nil }` answered no spans on an isolated run and, after a second
  corpus introduced the key `a`, answered with the `a`-absent spans
  carrying `a` at a nil value. The corpus and instance that produced it no
  longer exist.
- **Not reproduced, in six controlled configurations.** Each ran against a
  FRESH pinned reference instance started for that run alone, with one
  variable changed and everything else — the queried spans, the window,
  the request — held identical
  (a throwaway probe: one OTLP/JSON push over the HTTP receiver, then the
  query read from the search route after the corpus became visible to
  `{}`):

  | # | how the key `a` entered the instance | `{}` | `{ .a = nil }` |
  |---|---|---|---|
  | 1 | never | 1 span | `NO-SPANS` |
  | 2 | a SECOND trace, a later push | 2 spans | `NO-SPANS` |
  | 3 | a second trace in the SAME push (A/B control: run without it) | 1 / 2 spans | `NO-SPANS` both |
  | 4 | a sibling span of the SAME trace, `intValue` | 2 spans | `NO-SPANS` |
  | 5 | a sibling span of the SAME trace, `stringValue` | 2 spans | `NO-SPANS` |
  | 6 | a RESOURCE attribute of a later push / a re-push of an EXISTING span id | 4 / 3 spans | `NO-SPANS` |

  In rows 2 and 4–6 the key was demonstrably resident: the same instance
  answered `{ .a != nil }` with the carrying span and its value
  (`cafe000000000009[a={"stringValue": "R"}]`,
  `cafe000000000001[a={"intValue": "3"}]`). So the non-reproduction is not
  "the key never arrived".
- **Replaying the original sequence does not reproduce it either, and
  cannot settle it.** The second code review round rebuilt the first round's probe
  harness from that round's transcript — the reconstruction's git blob
  hash matches the original byte for byte — and ran the ORIGINAL suite
  order rather than a controlled isolation: the comparison leg, then the
  projection leg on one instance, then the harness. The case still read
  `NO-SPANS` on the reference. **The replay is not a same-window
  comparison**, and that is the point worth recording: the harness's read
  modes carry the first round's HARD-CODED timestamps, while the run that pushes
  the corpus anchors it at `now - 90s`. Those fixed windows no longer
  cover the spans the same invocation just pushed, so the read half
  quietly returns nothing whatever the catalog holds — the mixed-TTL
  failure this project has hit before, where the pinned half stays green
  and the data half sees an empty range. Re-read directly over the
  CURRENT window with the key `a` resident, the case still returned no
  spans. So: replaying those windows is not evidence either way, and
  nobody should spend a seventh attempt on it.
- **Status:** UNEXPLAINED, and deliberately left so. The observation is
  kept because it was made; the mechanism is not established, and six
  attempts built to produce it did not. What would settle it is the exact
  two-corpus instance it was seen on, which is why the isolation below
  matters more than the diagnosis.
- **Why no pin this issue adds can move under it.**
  `crates/pulsus-read/tests/traces_search_projection_differential.rs` now
  refuses to run against a reference instance holding any trace over the
  widest window that instance will accept OR any tag key at all, so its
  oracle's key catalog is exactly its own corpus — and every probe behind
  that refusal is fail-closed, so an unreadable instance is a failure and
  not an empty one. Independently, the registry contains exactly ONE `nil`
  case, `{ span.http.method != nil }` — PRESENCE, on a key the corpus
  itself defines — which
  `pulsus_read::traces::search_plan::tests::the_live_differential_registry_is_well_formed`
  asserts by counting the typed case queries, and none in the live pin
  `crates/pulsus-server/tests/traces_search_live.rs::the_matched_span_projection_follows_the_reference_rule`.
  The one pinned expectation that asserts EMPTINESS,
  `{ name = "GET /pay" && span.zzz = "nope" }`, was measured against an
  instance whose catalog DOES hold `zzz` at another value and still
  answered `NO-SPANS`, while `{ span.zzz = "something-else" }` returned
  the carrying span — so that pin is value-driven, not catalog-driven.
- **Disposition:** no action on this issue. The wider question — whether
  other differential suites hold pins that depend on instance state — is
  separate work and is scheduled elsewhere; this row deliberately does not
  sweep them.
### `traceql-metrics-fractional-ms-step-rejected` (issue #477) — **a step that is not a whole number of milliseconds is a `400` here**

- **Route.** `GET /api/traces/v1/metrics/query_range` (and its datasource
  aliases). Not the instant route: `step` is read there too, but the
  instant form evaluates one bucket over the whole window, so the value
  never reaches a grid.

- **What was measured.** On a 35-second window the reference derives a
  minimum step of `range/10000` = 3.5 ms and answers `200` for every step
  at or above it, fractional milliseconds included: `3.5ms`, `4ms`,
  `10.5ms`, `100.25ms`. Below the floor it answers `400` naming the
  minimum (`1ms`, `1.5ms`, `3.4ms`, and `1500us`/`1500000ns`/`0.0015s`,
  which all normalise to 1.5 ms). A 3.5 ms grid renders there with label
  spacing `[3,4,3,4]` ms.

- **Ours.** Every whole-millisecond step is accepted — `500ms`, `100ms`,
  `3ms`, `1.5s`, `1500ms`, `0.5s`, `.5s`, `+30s`, `2.5s`, `1m30s`,
  `1s500ms`, `1h30m` — and anything that is not a whole millisecond, at
  any magnitude, is a `400`. `100.25ms` is far above one millisecond and
  is still rejected, which is why the bound is stated as "not a whole
  number of milliseconds" and not as "sub-millisecond". We also carry no
  `range/10000` floor: what bounds a small step here is the interval cap
  (`MAX_METRICS_POINTS` = 11000, a `422`), which is a different bound with
  a different status and is recorded separately in docs/api.md §4.4.

- **Disposition.** Deliberate divergence. The reference's own wire form is
  lossy for a fractional-millisecond grid — `timestampMs` is an integer
  millisecond field, so a nanosecond grid truncates onto it and the label
  spacing stops being uniform. Emulating that would mean shipping a grid
  whose labels do not describe its own buckets. Rejecting is the honest
  answer, and the value a Step box produces is a whole millisecond in
  every case a datasource generates.

### `traceql-metrics-end-cutoff-unadopted` (issue #477) — **the reference clamps a window ending near `now`; we do not**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **What was measured.** A window whose whole extent is newer than the
  reference's own cutoff comes back `400 end must be greater than start`:
  `start=now-10&end=now&step=5s` does, while `start=now-900&end=now` does
  not. The reference reports a 30-second cutoff, and the exact offset at
  which the transition happens is **not a fixed point** — four back-to-back
  sweeps put it at 25→26, 26→27, 27→28 and 29→30 seconds, because the
  client's `now` and the server's differ by a sub-second amount that
  varies per run and the aligned end is a step multiple.

- **Ours.** No cutoff and no clamp: a window ending at `now` is served,
  and an inverted window is the only `400` in this family.

- **Disposition.** Not adopted. The clamp exists to hide a store's own
  ingest visibility lag behind an empty answer; ours answers what it has.
  No criterion anywhere in this repository reads the transition offset —
  the live fixtures take a fixed 60-second margin chosen against the
  reported 30-second cutoff, not against any measured transition, so a
  fifth sweep giving 24 or 30 changes nothing.

### `traceql-metrics-density-by-function` (issue #477) — **MATCHED: which range functions emit every bucket, and which stay sparse**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **What was measured.** Over one window with interior *and* edge empty
  buckets, on one corpus: `count_over_time`, `rate`, `quantile_over_time`,
  `histogram_over_time` and every series of a `compare({…})` come back
  with a sample in **every** bucket of the grid; `sum_over_time`,
  `min_over_time` and `avg_over_time` come back with a sample only where
  data exists. Density follows the FUNCTION, not the query.

- **Grouping does not change it, measured on the by-key we serve.**
  Re-measured 2026-09-01 on both sides over the same shape of corpus —
  two services, each occupying two of nine `10s` buckets, disjoint, all
  spans pushed at once well inside the reference's ingest-visibility
  budget. `{} | count_over_time() by(resource.service.name)` and
  `{} | rate() by(resource.service.name)` return **two series of ten
  samples with two carrying a value** on both systems;
  `{} | sum_over_time(duration) by(resource.service.name)` and
  `{} | avg_over_time(duration) by(resource.service.name)` return **two
  series of two samples, both carrying a value** on both systems. The
  ungrouped controls in the same run: `count_over_time` ten samples /
  four values, `sum_over_time` four samples / four values, identically on
  both.

  This row previously listed two `by(name)` shapes among what was
  measured. Those are a reference-only measurement — **our side answers
  `400`** — so they were a parity claim over a query we refuse, and they
  have moved out of this row into
  `traceql-metrics-by-key-restricted-to-service-name` below, which
  carries both sides and the refusal body.

- **Ours.** The same split, by construction: densification runs at the
  framing boundary over the count, quantile, histogram and compare shapes
  and is never applied to the value aggregations.

- **Disposition.** Matched, and recorded **so nobody "fixes" the value
  aggregations into density.** They are already correct. A blanket fill
  would have created four fresh divergences at once, and this row exists
  because the sparse half looks like the bug.

### `traceql-metrics-by-key-restricted-to-service-name` (issues #477, #182) — **the reference groups a metric by any per-span key; we serve one**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **Closed by issue #596 part 2.** We serve every key, up to five, each a
  typed label with the reference's rule for a missing value; `by(name)`
  answers one series per name, as the reference does
  (`every_key_labels_as_the_reference`,
  `crates/pulsus-read/tests/traces_query_v2_live.rs`). What follows is the
  record of the restriction, kept rather than deleted.

- **What was measured (2026-09-01, both sides, same corpus shape).** Two
  services with two operation names, four spans, a nine-bucket `10s`
  window. The reference answers `{} | count_over_time() by(name)` with
  **two series** labelled `name=opA` / `name=opB`, ten samples each and
  two carrying a value, and `{} | sum_over_time(duration) by(name)` with
  two series of two samples each — the same per-function density its
  `by(resource.service.name)` answers have.

- **Ours.** Both are a clean `400`, body verbatim:

  ```text
  type mismatch: by() currently supports grouping by resource.service.name only (issue #182); attribute grouping keys route to a follow-up
  ```

  `by(resource.service.name)` is served and matches the reference sample
  for sample (the row above). The refusal is the planner's — the by-key
  resolver accepts exactly that one spelling
  (`crates/pulsus-read/src/traces/metrics_plan.rs`, the
  `PlanError::TypeMismatch` arm), and `TypeMismatch` maps to `400` at
  `crates/pulsus-server/src/traces_api/error.rs`.

- **Where this came from.** The `traceql-metrics-density-by-function`
  row above was headed MATCHED and listed `count_over_time by(name)` and
  `sum_over_time by(name)` among what had been measured, on both sides.
  Only the reference half of that could have been measured. The queries
  are recorded here instead, with our half measured too.

- **Disposition.** Deliberate, and **temporary**: widening the metrics
  `by()` key set is issue #182's, not issue #477's, and it is a `400`
  rather than a silent flat answer precisely so a client cannot mistake
  an ungrouped result for a grouped one. Recorded here because the
  density row above asserted parity on these two queries while we were
  refusing them — a ledger row that claims a match on a query we answer
  `400` to is the exact failure the ledger exists to prevent. When #182
  widens the key set, the two shapes move back into the density row with
  a fresh measurement, and this row is retired rather than deleted.
  (#596 part 2 widened it; the density row keeps its one measured grouped
  shape until the two are measured again on both sides.)

### `traceql-metrics-ungrouped-attribute-sum` (issue #596 part 2) — **an ungrouped `sum_over_time` over an attribute answers the sum**

- **Route.** `GET /api/traces/v1/metrics/query` and `query_range`.

- **What was measured (2026-10-15, the pinned reference, fixture RF of
  the plan for #596 part 2).** Three spans hold `n`: `5` and `7` as
  integers and `2.5` as a double; one span holds `f = 1.5`. The reference
  answers ungrouped `{} | sum_over_time(span.n)` with **2.5** and
  `{} | sum_over_time(span.f)` with **no series**, while its own
  `avg_over_time(span.n)` is 4.833 over the same three values and its
  grouped `sum_over_time(span.f) by(name)` is `root` 1.5.

- **Ours.** The sum, **14.5**, and `1.5` for `span.f` — the same values
  `avg` and the grouped form imply (`attribute_targets`,
  `crates/pulsus-read/tests/traces_query_v2_live.rs`).

- **Cause, and a string or a boolean** (issue #493 part 2, measured
  2026-10-23 on the pinned reference). Its running sum takes a later
  non-number as `NaN` and keeps it (`pkg/traceql/engine_metrics_functions.go:5-16`,
  a value read by `FloatizeAttribute`, `engine_metrics.go:2130-2141`): a
  span holding `num` as the int `500` pushed before one holding the string
  `"x"`, grouped `by(resource.case)`, has no series there and `500` here;
  pushed string first, `500` on both. `min`, `max` and `avg_over_time`
  agree on both for every stored type.

- **Integer past 2^53 in `histogram_over_time`.** The reference buckets the
  integer as a double: `9007199254740993` is bucket `9007199254740992`
  there and `18014398509481984` here, the power of two above the value.

- **Disposition.** Deliberate: the reference's ungrouped sum disagrees with
  its own grouped sum and average over the same spans.

### `traceql-metrics-attribute-quantile-below-2` (issue #493 part 2) — **an attribute quantile counts an integer below 2; the reference drops it**

- **Route.** `GET /api/traces/v1/metrics/query` and `query_range`.

- **Measured** (2026-10-23, the pinned reference, one instance; one trace per
  case, a root without the key and two children holding `num`;
  `{ resource.service.name = "ref493p2" } | quantile_over_time(span.num, .5) by(resource.case)`,
  one 300 s step):

  | children | reference | PulsusDB |
  |---|---|---|
  | `-2`, `-4` | no series | `-4` |
  | int `1`, `2.5` (either order) | no series | `1` |
  | `3`, `5` | `4` | `3` |

  The third row's values differ by the estimator
  (`2026-08-05-traceql-quantile-over-time-tdigest`); the first two differ in
  which spans are counted.

- **Cause.** The reference buckets an integer by its log2 and returns no bucket
  below 2 (`pkg/traceql/ast_metrics.go:198-200`).

- **Disposition.** Deliberate: entry 39 of
  `docs/reference-defects-we-do-not-copy.md`. Pinned by
  `an_attribute_quantile_counts_every_integer` in
  `crates/pulsus-read/tests/traces_query_v2_live.rs`.

### `traceql-metrics-intrinsic-target-refused` (issue #596 part 2) — **an intrinsic target other than `duration` and `span:childCount` stays `400`**

- **Route.** `GET /api/traces/v1/metrics/query` and `query_range`.

- **What was measured (2026-10-15, the pinned reference, fixture RF).**
  The reference answers `{} | sum_over_time(trace:duration)` with
  `15000000000` — nanoseconds — where
  `{} | quantile_over_time(trace:duration, .5)` is `3.25…` — seconds.

- **Ours.** `400`, the previous planner's refusal, for every intrinsic
  target but `duration` and `span:childCount` (`nestedSetLeft`,
  `trace:duration` and the rest; `child_counts_are_direct_children` and
  the unit test `compare_and_intrinsic_targets_stay_on_todays_planner`).

- **Disposition.** A documented limit: the reference gives these targets no
  single unit, so there is no answer of its to match.

### `traceql-metrics-child-count-counted` (issue #596 part 2) — **`span:childCount` as a metrics key or target answers the counts; the reference answers no series**

- **Route.** `GET /api/traces/v1/metrics/query` and `query_range`.

- **What was measured (2026-10-15, the pinned reference, fixture RF).**
  `{} | count_over_time() by(span:childCount)` and
  `sum/avg/min/max_over_time(span:childCount)` answer **no series**.

- **Ours.** The span's direct children, `0` for a leaf, children outside
  the window counted, as the search statement counts them: `intValue 0` 2,
  `1` 2, `2` 1 on RF, and `avg_over_time(span:childCount)` 0.8
  (`child_counts_are_direct_children`).

- **A filter** (issue #594 part 5) counts the same way. The reference's
  default block format refuses a `span:childCount` condition (source read,
  not run on this route). Entry 34 of
  `docs/reference-defects-we-do-not-copy.md`.

- **Disposition.** Deliberate: the reference's empty answer is a defect, and
  the owner's standing rule is to fix one rather than copy it.

### `traceql-metrics-zero-fill-without-a-block` (issue #477) — **INTRODUCED HERE: we zero-fill a no-match range answer even with nothing stored**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **What was measured.** The reference's zero-filled no-match answer
  depends on a block covering the window existing. With an in-window
  control span that the query's predicate does not match, a no-match
  `{…} | rate()` returns one series carrying every bucket with the value
  omitted. With **no** block at all it returns `{"series":[]}`. Both cases
  were measured on our own tree at `2f78c53` too, and it answered
  `{"series":[]}` to **both** — so before this change the divergence was
  in the other half only.

- **Ours, after this change.** The zero-filled series in **both** cases:
  the fill is computed from the window and the step, which are known
  without reading a row, so there is nothing for a block's presence to
  change. That is a NEW divergence, introduced deliberately by issue #477
  and stated here rather than discovered later.

- **Disposition.** Deliberate divergence, and the one worth having: the
  block-presence case is invisible from the query, so a client cannot tell
  which of the two answers it should have got. Answering the same grid
  either way is what makes an absent `value` mean zero on this route
  unconditionally. Every live fixture that means to test the no-match case
  inserts an in-window control span the predicate does not match, and says
  so, because without it the reference constructs the other case and the
  comparison is against the wrong thing.

### `traceql-metrics-exemplar-count-not-a-parity-surface` (issue #477) — **we match the exemplar bound, unit and precedence, deliberately not the count**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **What was measured.** The reference's exemplar count is a sampler's
  output, not a function of the requested budget. Sweeping the request
  parameter over a four-bucket corpus gave `1 2 2 4 4 2 2 5 4 4 4 7 7 7 7`
  for budgets `1 2 3 4 5 6 7 8 10 11 12 20 50 100 1000` — non-monotonic in
  every run — and the hint sweep did **not** reproduce between two runs of
  the same corpus (hint 4 returned 3 once and 2 the next time; the pair
  `(hint 8, param 1)` returned 5 then 4). Three properties did hold in all
  29 measured cases across both runs: `count <= budget`; the budget is a
  TOTAL, not per bucket (`exemplars=1` over four occupied buckets returns
  exactly one exemplar, where per-bucket semantics return four); and
  `count(hint=H, param=P) == count(hint=H alone)` for every pair tried,
  even where the individual counts differed between runs.

- **Ours.** The bound, the unit and the precedence, and nothing about the
  count. Exemplars attach by default at a total budget of 100, the
  `with()` hint wins over the `exemplars` parameter which wins over the
  default, and the collected per-bucket samples are thinned to the total
  by an even stride.

- **Disposition.** Deliberate. Asserting an exact count against this
  reference would make a **correct** implementation fail, and would fail
  differently on a re-run of the same corpus. The three properties above
  are what a client can act on and are what our gates assert. **The
  sampler's own rule is not characterised** — it is repeatable within a
  run, bounded by the budget, non-monotonic in it, and not stable across
  runs, and that is where the investigation stopped.

### `traceql-metrics-quantile-exemplar-placement-domain` (issue #477) — **an exemplar is placed against the quantiles of its OWN bucket, which are the values the series draws there**

- **Route.** `GET /api/traces/v1/metrics/query_range` (and its datasource
  aliases), `quantile_over_time` only. Not the instant route: it attaches
  no exemplars.

- **What the reference does — and why it is wrong here.** A
  `quantile_over_time` answer is one series per requested `p`, and an
  exemplar belongs to exactly one of them. The reference pools every
  interval's bucket counts into ONE distribution and takes the requested
  quantiles of that pooled distribution once per response
  (`aggregatedBuckets` / `quantileValues`,
  `pkg/traceql/engine_metrics.go:1933-1962 @ v3.0.2`), while the value
  each `p=` series carries is computed **per interval** from that
  interval's own buckets (`:1993`). Placement compares the exemplar
  against the pooled array (`:1996-2001`). **So it chooses which series an
  exemplar belongs to using numbers it never draws.** There is no reading
  of "attach the exemplar to the nearest series" under which the
  comparison basis should be values that are not that series' values.
  The placement function is unfinished rather than designed as well: its
  own doc comment promises a `-1` "doesn't fit any quantile reasonably
  well" return and "reasonable bucket validation" (`:2010-2012`), and the
  body implements neither — the `buckets` argument is dead past an
  emptiness check and the nearest index is always returned
  (`:2013-2031`).

- **Ours.** The same nearest-value rule and the same lowest-index
  tie-break, against the **per-bucket** quantile values: the numbers
  already in the response, which are the numbers the panel draws this
  exemplar beside. The exemplar's value is the sampled span's own duration
  in seconds, as the reference's is.

- **Where the two visibly differ.** Wherever load varies across the
  window, so that a span's rank inside its own bucket differs from its
  rank in the pooled window. Constructed case, and the one gated below: a
  window of two occupied buckets, the first holding many spans of `1-10 ms`
  and the second many spans of `100-200 ms`, queried for `p=0.5` and
  `p=0.99`. The `p=0.5` series draws about `5 ms` at the first bucket and
  about `150 ms` at the second — it is a per-interval value, it moves. A
  `150 ms` span in the second bucket is nearest that bucket's `p=0.5`, the
  line it is drawn on, so we put it there. Pooled, the first bucket's
  spans dominate the median, so the pooled `p=0.5` sits inside `1-10 ms`
  and the pooled `p=0.99` near `200 ms`: `|150 - 200| = 50 ms` beats
  `|150 - 5| = 145 ms`, and the reference hangs that exemplar on the
  `p=0.99` line — whose value at that timestamp is `200 ms`, not `150`.
  The gap is bounded only by how far apart the buckets are. Placement
  only: the set of series, their labels, their samples and the exemplar
  count are unaffected.

- **The sparse-window case, so it is not read as a defect.** With one span
  in a bucket, every quantile of that bucket equals that span's duration —
  every candidate ties and the tie-break puts the exemplar on the lowest
  `p`, while the pooled rule would spread the same spans across `p`
  values. That is a property of degenerate input: one observation has no
  spread, so there is no nearest series to find. It is gated in that exact
  shape by
  `crates/pulsus-read/tests/traces_metrics_live.rs::quantile_exemplars_are_placed_against_their_own_buckets_quantiles`.

- **Disposition.** Deliberate divergence — the reference is wrong here.
  This follows from `2026-08-05-traceql-quantile-over-time-tdigest` (issue
  #252) rather than deciding anything new: our `p=` values are already
  computed by a different estimator from the reference's, so an exemplar
  placed against the reference's pooled targets would be placed against
  numbers that are neither its bucket's nor ours. Coherence with the
  values we actually draw is what that ruling leaves as the only
  meaningful rule. The property is gated against our own rule — nearest by
  the drawn value at the exemplar's own bucket, ties to the lowest `p` —
  on a non-uniform corpus in
  `crates/pulsus-read/tests/traces_metrics_live.rs::every_quantile_exemplar_sits_on_the_series_nearest_it_at_its_own_bucket`.

### `traceql-metrics-exemplars-total-budget` (issue #477) — **`with(exemplars=N)` now means N for the whole response**

- **Route.** `GET /api/traces/v1/metrics/query_range`.

- **What changed here, and it is a behaviour change for existing users.**
  `with(exemplars=N)` used to mean N exemplars **per bucket**; it now
  means N for the whole response, matching what the reference's budget
  does. At a 182-point grid `with(exemplars=2)` therefore goes from up to
  364 exemplars to at most 2. A deployment relying on the old reading gets
  fewer exemplars after this change, and that is discoverable here rather
  than only from a graph.

- **Why the unit had to move with the default.** Issue #477 turns
  exemplars on by default, as the reference does, and the default budget
  is 100. Per-bucket, at the 11 001-point grid cap, that is 1.1 million
  exemplars in one response. There is no reading of a default of 100 under
  which that is the intended meaning, so total is the only unit the
  default is coherent in. That the reference treats its hint and its
  request parameter as the same budget is confirmation, not the reason.

- **Disposition.** Deliberate, adjudicated on issue #477, and documented
  in docs/api.md §4.4 where the precedence rule is stated.

### `traceql-nested-by-composite-series-cap` (issue #492 item 2) — **two `by()` stages are capped on the composite key tuple, and a query that answered `200` can now answer `422`**

- **Route.** `GET /api/traces/v1/search` (and its `/api/search` alias), for
  the shape **`by(.a) | by(.b)`** — any query carrying two or more `| by()`
  stages.

- **What changed here, and it is a behaviour change for existing users.**
  The distinct-group cap (`reader.traceql_max_series`, default 1000) used
  to be charged on the tuples the LAST `by()` stage resolved, because the
  second stage rebuilt its groups from the flat matched set and the first
  stage's keys were thrown away. Since issue #492 item 2 the second stage
  **sub-divides** the first stage's spanSets, so the cap is charged on the
  **accumulated** `(.a, .b)` tuple the response actually retains. A query
  with two `by()` stages over a high product cardinality can therefore
  answer **`422 query_too_broad`** (`TraceSearchSeriesCap`) where it
  answered `200` before. Nothing else about the cap moves: same limit,
  same error class, same HTTP status, and a single `by()` charges exactly
  what it charged before (the tuple is reserved at
  `prefix.len() + keys.len()`, which is `keys.len()` when the prefix is
  empty).

- **The numbers, measured on the corpus the test uses.** On C-ORD2 — one
  trace, four spans with cross-cutting keys `(a, server)`, `(a, client)`,
  `(b, server)`, `(b, server)` — `{ } | by(name) | by(kind)` observes:

  | accounting | distinct tuples | which |
  |---|---|---|
  | stage-local (before) | **4** | `[a]`, `[b]`, `[server]`, `[client]` |
  | composite (now) | **5** | `[a]`, `[b]`, `[a,server]`, `[a,client]`, `[b,server]` |

  **`max_series = 4` is the only cap that separates the two rules**: at 4
  the old rule returns `Ok` and the new one refuses with
  `TraceSearchSeriesCap { count: 5, cap: 4 }`; any cap ≤ 3 refuses under
  both and any cap ≥ 5 accepts under both. Pinned, with that reasoning in
  its own doc comment, by
  `crates/pulsus-read/src/traces/search_eval.rs::tests::nested_by_charges_the_composite_tuple_not_the_stage_local_one`,
  which also asserts that `max_series = 5` still answers `Ok` — so the
  criterion cannot be satisfied by refusing everything.

- **The search statement (issue #602 part 2a).** A search the statement
  answers counts the distinct `by()` value tuples of the spansets its
  response carries: the composite tuple of the last segment's keys, and
  not the prefixes the previous engine also counts. A `by() | coalesce()`
  carries no spanset attributes and counts nothing, and a group a later
  stage drops counts nothing. Pinned by
  `crates/pulsus-read/tests/traces_query_v2_live.rs::search_routed_keeps_the_group_cap`.

- **Why this direction.** The alternative is an unbounded retained set:
  the composite tuples are what the response holds, so charging the last
  stage's keys alone bounds something the engine does not keep. A refusal
  the caller can see beats a memory ceiling they cannot. Adjudicated on
  issue #492.

- **Disposition.** Deliberate. Documented in docs/api.md §4.2 (the `by()`
  series-cap paragraph).

### `traceql-select-before-by-nil-group-key` (issue #492 item 2) — **the reference groups every span under `nil` when a `select()` precedes the `by()`; we group correctly**

- **Route.** `GET /api/search` on the reference; `GET /api/traces/v1/search`
  here. Query:
  `{ resource.service.name = "grp492" } | select(name) | by(name)`.

- **The reference's answer, captured 2026-09-04** against
  `grafana/tempo@sha256:aa8df8d069f77b82e978464daf55169bb8d135852ad58700aa96880653c3d8f7`
  (the digest `.github/workflows/ci.yml` pins), started for this run with
  `ci/tempo/tempo-compare.yaml` unmodified, corpus C-ORD1 (four spans:
  three named `a`, one named `b`) pushed over its OTLP/JSON receiver:
  `200`, **one** spanSet, its attribute
  `{"key":"by(name)","value":{"stringValue":"nil"}}`, `matched` 4, all
  four spans in it — **and the same response prints each span's own
  `name` as `a`, `a`, `a`, `b`**. Written the other way round
  (`| by(name) | select(name)`) the same instance answers two spanSets,
  `a` over spans 1–3 and `b` over span 4.

- **Our answer, and we keep it.** Two spanSets, `by(name)=a` over spans
  1–3 and `by(name)=b` over span 4 — the same answer we give without the
  `select()`, which is what our documented `by()` semantics say
  (docs/api.md §4.2). Measured on this tree through the evaluator on the
  same corpus.

- **Why it is a defect there rather than a different choice.** In the
  reference a `select()` switches every LATER pipeline element to the
  second pass (`Pipeline.extractConditions`, `pkg/traceql/ast.go:198-215`
  @ v3.0.2), and the second-pass columns are read only AFTER the pipeline
  has been evaluated — the fetch builds the first-pass iterator, wraps it
  in the bridge that calls the pipeline, and creates the second-pass
  iterator around that (`fetch`,
  `tempodb/encoding/vparquet4/block_traceql.go:1600-1615` @ v3.0.2). So
  the grouping executes its key expression against a span whose key has
  not been read (`GroupOperation.evaluate`,
  `pkg/traceql/ast_execute.go:14-55`) and every span lands in one
  `nil` group. Indexed as entry 23 of
  docs/reference-defects-we-do-not-copy.md (tests A and D).

- **Disposition.** Not copied, no code change: our answer was already the
  documented one. Recorded so the difference is not read as our bug.

### `traceql-midpipeline-spanset-filter-unsupported` (issue #492) — **WITHDRAWN: item 9 closed the gap, and the row's own account of it was wrong**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias — the
  refusal was the same handler on both paths.

- **What it recorded (original text, kept).** The reference's pipeline
  grammar admits a `{...}` spanset expression as an element in ANY
  position; ours admitted only an identifier-led stage. So a filter
  written after another stage was a `400` here and a `200` there:

  ```
  { resource.service.name = "grp492" } | by(name) | { name = "b" }
  ```

  Our exact body (`400`, `text/plain; charset=utf-8`, no trailing
  newline, no `invalid TraceQL query: ` prefix on this route):

  ```
  unexpected '{' at byte 50: expected a pipeline stage (count, sum, avg, min, max, select, by, or coalesce)
  ```

  Our `Query` carried ONE `spanset: SpansetExpr` plus a
  `Vec<PipelineStage>` and `parse_pipeline_stage` accepted only an
  identifier-led stage, so the shape could not be represented at all.

- **One sentence of the original was WRONG, and it contradicted a later
  sentence of the same row.** The row said that written the other way
  round (`| { name = "b" } | by(name)`) both systems answer the same
  result, "because our parser folds a leading second filter into the
  spanset expression". **There is no fold, and there never was.** Both
  spellings were the same `400`, which is what the row's own later
  sentence said (`{a} | {b}` is still the same `400`). Measured on this
  tree at `3081019b` by calling `pulsus_traceql::parse` directly — the
  filter-first spelling failed at **byte 39** and the grouping-first one at
  **byte 50**, which is the same error at the two different offsets, not a
  fold and a refusal:

  ```
  { resource.service.name = "grp492" } | { name = "b" } | by(name)
    unexpected '{' at byte 39: expected a pipeline stage (count, sum, avg, min, max, select, by, or coalesce)
  { resource.service.name = "grp492" } | by(name) | { name = "b" }
    unexpected '{' at byte 50: expected a pipeline stage (count, sum, avg, min, max, select, by, or coalesce)
  ```

  `parse` calls `parse_spanset_expr`, then loops on `Pipe` into
  `parse_pipeline_stage`; `|` is `TokenKind::Pipe` and never enters the
  `&&`/`||` climb. The same held at `d0a410d0`, the last commit before
  issue #492 item 2 merged, so the sentence was wrong when written rather
  than having aged.

- **What closed it.** Issue #492 item 9 added `PipelineStage::Filter`, a
  parser path for a `{`-led (or `(`-led) element, a planner that plans
  more than one filter, and an ordered evaluator stage. Both spellings now
  answer `200` with one spanSet, `by(name) = "b"`, `matched 2`, spans
  `02 04` — measured **2026-09-07** against an instance of the pinned
  reference build started for this work, on one trace
  `4929…a1`, service `grp492`, four spans `01 a`, `02 b`, `03 a`,
  `04 b`:

  ```
  { resource.service.name = "grp492" } | { name = "b" } | by(name)
    200  [by(name) = "b"]  matched 2  spans 02 04
  { resource.service.name = "grp492" } | by(name) | { name = "b" }
    200  [by(name) = "b"]  matched 2  spans 02 04
  ```

  Our own answers are the same, and both spellings are live parity
  fixtures (`midpipe_filter_then_by`, `midpipe_by_then_filter` in
  `crates/pulsus-read/tests/traces_search_grouping_differential.rs`).

- **Disposition.** **Withdrawn, not deleted**, so the next reader does not
  re-derive the reasoning — and so the wrong sentence stays visible as a
  correction rather than disappearing. Three narrower rows survive it, all
  below: the mid-pipeline spanset OPERATION, the `{...}` stage on the
  metrics routes, and the reference's empty answer for `select()` before a
  mid-pipeline filter.

### `traceql-midpipeline-spanset-operation-unsupported` (issue #492 item 9) — **we refuse a shape the reference answers**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias.

- **What.** The reference's pipeline element is a full spanset
  EXPRESSION, not a single filter, so an operation between spansets is
  legal after a `|`. We parse it — the parser must not answer a semantic
  question — and refuse it at plan time.

  ```
  { resource.service.name = "grp492" } | { name = "b" } && { name = "a" }
  ```

- **Reference.** `200`, one spanSet with no attributes, `matched 4`,
  spans `01 03 02 04` — the union of both operands. Measured
  **2026-09-07** against an instance of the pinned reference build
  started for this work, on the four-span `a b a b` fixture above.

- **Ours.** `400`, `text/plain; charset=utf-8`, no trailing newline, and
  **no `invalid TraceQL query: ` prefix on THIS refusal** — which is a fact
  about the refusal, not about the route. The route prefixes its parse and
  validate refusals (`ApiError::QueryText`,
  `crates/pulsus-server/src/traces_api/querytext.rs:185,194`, matching the
  reference's own middleware wrapping at
  `modules/frontend/pipeline/async_query_validator_middleware.go:51,54`
  @ v3.0.2)
  and does not prefix a plan refusal (`ApiError::Plan`,
  `crates/pulsus-server/src/traces_api/error.rs:307`). Both were measured
  on 2026-09-08 against a server on this branch: the body below came back
  unprefixed from `/api/traces/v1/search`, while
  `{ resource.service.name = "grp492" } | { 1 }` came back from the same
  route as `invalid TraceQL query: span filter field expressions must
  resolve to a boolean: { 1 }`. Body verbatim:

  ```
  type mismatch: ({ name = "b" } && { name = "a" }) is not executable as a pipeline stage: a `|` stage must be a single { ... } filter, not a cross-spanset or structural operation
  ```

  The parenthesised rendering with double-quoted string values is
  `SpansetExpr`'s own `Display`.

- **Triage.** Recorded gap, not a judgement. Executing it means evaluating
  a cross-spanset algebra per surviving spanSet at each pipeline
  position, which is a second evaluator, not a wider filter. Pinned by
  `traces::search_plan::tests::a_mid_pipeline_spanset_operation_is_a_clean_400`,
  which asserts this body byte for byte. On the search route since issue #602 part 2b the same body comes from the search statement's compiler, pinned by `traces_compile_v2.rs`'s `compile_search_refuses_with_the_previous_planners_texts`.

- **Disposition.** Refused cleanly, never silently answered from the left
  operand alone. Closing it is separate work.

### `traceql-midpipeline-filter-before-metrics-stage-unsupported` (issue #492 item 9) — **the `{...}` stage is search-only**

- **Routes.** `GET /api/traces/v1/metrics/query_range` and
  `GET /api/traces/v1/metrics/query`.

- **What.** A `{...}` pipeline element before a metrics function. The
  reference applies it and computes the metric over what survives.

  ```
  { resource.service.name = "grp492" } | { name = "b" } | rate()
  ```

- **Reference.** `200`. On the four-span `a b a b` fixture, one non-zero
  sample: `rate = 0.03333333333333333`. The same query WITHOUT the filter
  gives `0.06666666666666667` — which is how this row shows the filter is
  applied rather than ignored. Measured **2026-09-07**,
  `step=60s`, against an instance of the pinned reference build started
  for this work.

- **Ours.** `400`, `text/plain; charset=utf-8`. Body verbatim:

  ```
  type mismatch: a metrics query takes one metrics function stage and at most one topk()/bottomk() second stage; aggregate filters, select(), and { ... } spanset filters are search-only
  ```

  Before item 9 this query was a PARSER `400`; it is now a planner `400`.
  The status did not move — the body did, and this row is what records
  that. Pinned by
  `traces::metrics_plan::tests::the_metrics_refusal_names_the_mid_pipeline_spanset_filter`.

- **Disposition.** Refused cleanly. The search route serves the stage; the
  metrics routes do not.

### `traceql-select-before-midpipeline-filter-empty` (issue #492 item 9) — **the reference returns nothing; we return the filtered result**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias.

- **What.** With a `select()` immediately after the leading filter and a
  `{...}` stage after it, the reference returns no traces for a filter
  that compares a field. We return the filtered result.

- **The six measured spellings, and the row claims nothing beyond them.**
  All six against an instance of the pinned reference build started for
  this work, on the four-span `a b a b` fixture, **2026-09-07**, with
  `spss=100` on every request (without it the per-spanSet summary cap
  returns three of four spans and the numbers are not comparable). `{svc}`
  is `{ resource.service.name = "grp492" }`.

  | spelling | reference |
  |---|---|
  | `{svc} \| select(.tag) \| { name = "b" }` | `200`, no traces |
  | `{svc} \| select(name) \| { name = "b" }` | `200`, no traces |
  | `{svc} \| select(.tag) \| { .tag = "x" }` | `200`, no traces |
  | `{svc} \| select(.tag) \| { true }` | `200`, spans `01 02 03 04` |
  | `{svc} \| { name = "b" } \| select(.tag) \| { name = "b" }` | `200`, spans `02 04` |
  | `{svc} \| by(name) \| select(.tag) \| { name = "b" }` | `200`, `[by(name) = "b"]`, spans `02 04` |

- **Ours**, for the first spelling: `200`, one spanSet, spans `02 04`.
  Pinned hermetically in
  `traces::search_eval::tests::the_mid_pipeline_filter_composes_with_every_neighbouring_stage`. On the search route since issue #602 part 2b: `traces_query_v2_live.rs`'s `the_ledger_search_claims_hold_on_the_route`, which answers spans `02 04` for the first two spellings.

- **What the six rule out.** That `select()` always empties (row 4
  answers); that it depends on which field is selected (rows 1 and 2 both
  empty, one an attribute and one an intrinsic); and that it persists
  across an intervening filter (row 5) or an intervening grouping
  (row 6).

- **What the six do NOT cover, and this row claims none of it.** Other
  comparison operators, other field types, other selector shapes, other
  intervening stages, more than one selected field, more than one trace,
  and the mechanism. None of these was measured. **This row is a record of
  six observations, not a rule.**

- **Triage.** Not copied. Our `select()` is a projection registered once,
  so the filter that follows it sees the same spans it would have seen
  without it. This is **not** an entry in
  `docs/reference-defects-we-do-not-copy.md`: that file admits a
  behaviour only on its four stated tests, and none of them was
  established here, because no mechanism was diagnosed.

- **Disposition.** Recorded. Reproducing the empty answer would mean
  making `select()` change which spans a later stage sees, which nothing
  in the reference's stated intent asks for.

### `traceql-error-body-unary-not-parenthesises-its-operand` (issue #492 item 9, code review round 1) — **same refusal, different rendering of the quoted expression**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias — the
  refusal is the same handler on both paths, and both were measured.

- **What.** When `validate` refuses a `!` whose operand has an illegal
  type, the `400` body quotes the offending expression. The reference
  prints the operand **bare** when it is a static or an attribute; we
  always wrap it in parentheses. Status, content type and message text are
  the same; only the quoted expression differs.

  Measured **2026-09-08**, the same three queries on both sides: here to
  `/api/traces/v1/search` **and** to the `/api/search` alias, which
  returned byte-identical bodies on every query in this row and the next;
  there to `/api/search` on an instance of the pinned reference build
  started for this work. Every line below is a `400` on both sides with
  `content-type: text/plain; charset=utf-8` and no trailing newline
  (`curl … | xxd` on the two rows of the first spelling). `{svc}` is
  `{ resource.service.name = "grp492" }`.

  | query | reference body, verbatim | our body, verbatim |
  |---|---|---|
  | `{svc} \| { !1 }` | `invalid TraceQL query: illegal operation for the given type: !1` | `invalid TraceQL query: illegal operation for the given type: !(1)` |
  | `{svc} \| { !-1 }` | `invalid TraceQL query: illegal operation for the given type: !-1` | `invalid TraceQL query: illegal operation for the given type: !(-1)` |
  | `{svc} \| { !(1 + 1) }` | `invalid TraceQL query: illegal operation for the given type: !2` | `invalid TraceQL query: illegal operation for the given type: !((1 + 1))` |

  **The third line carries a SECOND difference and this row does not claim
  it:** the reference folds `1 + 1` to the static `2` before rendering,
  where we keep the expression. It is in the table because it is also the
  clearest view of ours wrapping twice — once for the arithmetic, once for
  the `!`.

- **The rule on each side, so the row is not just three examples.** The
  reference renders a unary operation as `op.String() + wrapElement(e)`
  (`pkg/traceql/ast_stringer.go:233-243` @ v3.0.2), and `wrapElement`
  parenthesises everything that is **not** a `Static` and **not** an
  `Attribute` (`ast_stringer.go:245-255`); the message is built at
  `pkg/traceql/ast_validate.go:295`. Ours renders the whole
  `FieldExpr::Unary` through its own `Display`
  (`crates/pulsus-traceql/src/validate.rs:570`), and that `Display` writes
  `!({expr})` for every operand without exception
  (`crates/pulsus-traceql/src/ast.rs:387`).

- **Where else it shows.** The same two bodies come back from
  `GET /api/traces/v1/metrics/query_range` — ours
  `invalid TraceQL query: illegal operation for the given type: !(1)`, the
  reference's `/api/metrics/query_range`
  `compiling query: illegal operation for the given type: !1`, measured in
  the same run. The *prefix* difference there is not this row's subject and
  is already recorded, by route, in
  `traceql-parse-error-body-differs-by-route` above.

- **Triage.** Recorded, **not fixed**, and deliberately not fixed here.
  `FieldExpr`'s `Display` is the renderer for every field expression in
  this engine — corpus round-trip goldens, SQL goldens and several pinned
  `400` bodies all read it — so aligning it with `wrapElement` is a change
  to how every construct renders, not a change to the mid-pipeline filter.
  Neither issue #492 item 9's plan nor its code review examined it. The
  scheduling decision is the task-manager's, on issue #492.

- **Disposition.** No code change. The refusal, the status, the content
  type and the prefix already match; the divergence is confined to the
  rendering of the quoted expression.

- **Why the id is not `traceql-validate-…`.** That prefix is reserved:
  `crates/pulsus-traceql/tests/validate_corpus.rs`'s
  `every_divergence_is_ledgered_and_every_ledger_row_is_witnessed` requires
  every live `### \`traceql-validate-` row to be named as a `divergence`
  by at least one vector of `tests/conformance/validate-vectors.json`, and
  a vector's `divergence` field means the two sides reach different
  VERDICTS. Both sides reject these queries; only the body differs, so a
  witness vector there would record a verdict divergence that does not
  exist. The `…-error-body-…` prefix follows
  `traceql-parse-error-body-differs-by-route` above, which is a body row
  for the same reason. Measured: naming this row
  `traceql-validate-unary-not-parenthesises-its-operand` fails that suite
  with `ledger row "…" is witnessed by no vector`.

### `traceql-error-body-binary-does-not-parenthesise-its-operands` (issue #492 item 9, code review round 1) — **the mirror of the row above, in the other direction**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias — the
  refusal is the same handler on both paths, and both were measured.

- **What.** When `validate` refuses a binary operation whose operands have
  mismatched types, the `400` body quotes the expression. The reference
  parenthesises an operand that is itself an operation; we render every
  operand bare unless its own `Display` adds parentheses. Same status,
  content type and message text; the quoted expression differs.

  Measured **2026-09-08**, the same run and the same two instances as the
  row above. Every line is a `400` on both sides.

  | query | reference body tail, verbatim | our body tail, verbatim |
  |---|---|---|
  | `{svc} \| { .a = nil && 1 }` | `binary operations must operate on the same type: (.a = nil) && 1` | `binary operations must operate on the same type: .a = nil && 1` |
  | `{svc} \| { 1 && .a = nil }` | `binary operations must operate on the same type: 1 && (.a = nil)` | `binary operations must operate on the same type: 1 && .a = nil` |
  | `{svc} \| { (1 = 1) && 2 }` | `binary operations must operate on the same type: true && 2` | `binary operations must operate on the same type: 1 = 1 && 2` |

  Both bodies carry the route's `invalid TraceQL query: ` prefix ahead of
  the tail shown, on both sides. **The third line carries the same second
  difference as the row above** — the reference folds `1 = 1` to the static
  `true` — and this row does not claim it.

  **Two controls, where the two sides agree**, so the row is not read as
  "we never parenthesise":

  | query | both sides |
  |---|---|
  | `{svc} \| { name = 1 }` | `binary operations must operate on the same type: name = 1` |
  | `{svc} \| { .a + 1 = true }` | `binary operations must operate on the same type: (.a + 1) = true` |

  The second control is an agreement reached by two different rules: the
  reference wraps `.a + 1` because it is neither a static nor an
  attribute, and we wrap it because `Display` parenthesises arithmetic.

- **The rule on each side.** The reference renders the whole operation as
  `wrapElement(lhs) + " " + op + " " + wrapElement(rhs)`
  (`pkg/traceql/ast_stringer.go:229-231` @ v3.0.2), with `wrapElement`
  parenthesising everything that is not a `Static` or an `Attribute`
  (`:245-255`); the message is built at
  `pkg/traceql/ast_validate.go:214`. Ours builds the text from the two
  operands separately — `format!("{lhs} {op} {rhs}")`,
  `crates/pulsus-traceql/src/validate.rs:575` — so no wrapping rule is
  applied at all: whatever parentheses appear come from each operand's own
  `Display` (`crates/pulsus-traceql/src/ast.rs:373-415`), which
  parenthesises `&&`/`||` and arithmetic at their own top level and leaves
  comparisons and the `nil` forms bare.

- **Where else it shows.** `GET /api/traces/v1/metrics/query_range` gives
  ours `invalid TraceQL query: binary operations must operate on the same
  type: .a = nil && 1` against the reference's `/api/metrics/query_range`
  `compiling query: binary operations must operate on the same type:
  (.a = nil) && 1`, measured in the same run. The prefix difference is
  `traceql-parse-error-body-differs-by-route`'s, not this row's.

- **A third difference was measured in the same run and has its own row
  below.** String statics are backticked by the reference and
  double-quoted here — `traceql-error-body-string-static-quoting-differs`.
  String spellings are kept out of both tables above so that no line here
  differs in two ways at once: `{svc} | { !"x" }`, for one, carries the
  quoting AND the parenthesisation, which is why it is evidence for
  neither table.

- **Triage.** Recorded, **not fixed**, for the reason the row above gives:
  the renderer is shared by every construct, and neither item 9's plan nor
  its code review examined it.

- **Disposition.** No code change.

### `traceql-error-body-string-static-quoting-differs` (issue #492 item 9, code review round 2) — **the same refusal, with the quoted string spelled differently**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias — the
  refusal is the same handler on both paths, and both were measured.

- **What.** When `validate` refuses an expression, the `400` body quotes
  it. A STRING static inside that expression is wrapped in **backticks**
  by the reference and in **double quotes** here. Status, content type and
  message text are the same; only the string's spelling differs.

  Measured **2026-09-08**, our server on this branch against an instance
  of the pinned reference build started for this work; here to
  `/api/traces/v1/search` **and** to the `/api/search` alias, which
  returned byte-identical bodies on every query in this row; there to
  `/api/search`. Every line is a `400` on both sides with
  `content-type: text/plain; charset=utf-8`. `{svc}` is
  `{ resource.service.name = "p9f2" }`.

  **Each line below differs in ONE way.** Both operands are statics, and
  neither side parenthesises a static, so the two parenthesisation rows
  above do not reach these bodies.

  | query | reference body tail, verbatim | our body tail, verbatim |
  |---|---|---|
  | `{svc} \| { "x" = 1 }` | ``binary operations must operate on the same type: `x` = 1`` | `binary operations must operate on the same type: "x" = 1` |
  | `{svc} \| { 1 = "x" }` | ``binary operations must operate on the same type: 1 = `x` `` | `binary operations must operate on the same type: 1 = "x"` |
  | ``{svc} \| { `x` = 1 }`` | ``binary operations must operate on the same type: `x` = 1`` | `binary operations must operate on the same type: "x" = 1` |

  Both bodies carry the route's `invalid TraceQL query: ` prefix ahead of
  the tail shown, on both sides; all six responses were 79 bytes. **The
  third line is written with backticks on both sides**, and each side
  still answers in its own spelling — so this is a re-rendering of the
  parsed value, not an echo of the text the caller sent.

  **Three controls, where the two sides agree byte for byte**, so the row
  is not read as "our statics all render differently":

  | query | both sides |
  |---|---|
  | `{svc} \| { true = 1 }` | `binary operations must operate on the same type: true = 1` |
  | `{svc} \| { 1s = true }` | `binary operations must operate on the same type: 1s = true` |
  | `{svc} \| { name = 1 }` | `binary operations must operate on the same type: name = 1` |

- **The escaping differs with the delimiter, and that is the same rule.**
  Measured in the same run:

  | query | reference body tail | our body tail |
  |---|---|---|
  | `{svc} \| { "a\"b" = 1 }` | ``binary operations must operate on the same type: `a"b` = 1`` (81 bytes) | `binary operations must operate on the same type: "a\"b" = 1` (82 bytes) |
  | ``{svc} \| { "a`b" = 1 }`` | ``binary operations must operate on the same type: `a`b` = 1`` | ``binary operations must operate on the same type: "a`b" = 1`` |

  The reference escapes nothing inside its backticks, so the second line's
  reference body **cannot be read back by the reference**: sent
  ``{svc} | { `a`b` = 1 }``, it answers `400`
  `invalid TraceQL query: parse error at line 1, col 43: syntax error: unexpected IDENTIFIER`
  (we answer `400 unterminated string starting at byte 43`). Ours escapes
  its own delimiter, so our rendering re-parses — the first line's query
  IS our rendering of that value, and it reached the type check.

- **The same difference appears in a unary body, and that body is NOT
  this row's evidence:** `{svc} | { !"x" }` gives
  `` illegal operation for the given type: !`x` `` there and
  `illegal operation for the given type: !("x")` here — the quoting and
  the parenthesisation of
  `traceql-error-body-unary-not-parenthesises-its-operand`, two
  differences in one body.

- **The rule on each side.** The reference renders a static with
  `Static.String()`, which is `EncodeToString(true)`; its `TypeString`
  arm returns the raw bytes between backticks and escapes nothing
  (`pkg/traceql/ast_stringer.go:83-84` and `:101-108` @ v3.0.2). Statics
  are also the case `wrapElement` returns unwrapped (`:245-255`), which is
  why these lines carry no parenthesisation difference. Ours renders
  `Value::String` through `quote`
  (`crates/pulsus-traceql/src/ast.rs:823` and `:1410-1425`): a
  double-quoted literal escaping `\`, `"`, `\n`, `\t` and `\r`, which is
  the spelling the corpus round-trip goldens read back. The message text
  itself is built in `validate` — `:560` for the binary form and `:555`
  for the unary one (`crates/pulsus-traceql/src/validate.rs`) — from an
  already-rendered expression, so neither line chooses the quoting.

- **Where else it shows.** `GET /api/traces/v1/metrics/query_range` gives
  ours `invalid TraceQL query: binary operations must operate on the same
  type: "x" = 1` against the reference's `/api/metrics/query_range`
  ``compiling query: binary operations must operate on the same type: `x` = 1``,
  measured in the same run. The *prefix* difference there is not this
  row's subject and is already recorded, by route, in
  `traceql-parse-error-body-differs-by-route` above.

- **Triage.** Recorded, **not fixed**. `Value`'s `Display` is the renderer
  for every string in this engine — corpus round-trip goldens, SQL
  goldens and pinned `400` bodies all read it — so backticking it is a
  change to how every rendered string appears, not a change to this
  message. This is the third of the three rendering rows; the
  task-manager's ruling of 2026-09-08 on issue #492 sends all three to
  one scheduled renderer change with one review.

- **Disposition.** No code change. The refusal, the status, the content
  type and the prefix already match; the divergence is confined to the
  spelling of a string static inside the quoted expression.

- **Why the id is not `traceql-validate-…`.** For the reason
  `traceql-error-body-unary-not-parenthesises-its-operand` states above:
  that prefix is reserved for rows where the two sides reach different
  VERDICTS, and both sides reject every query here.

### `traceql-spanset-aggregate-precedes-grouping` — **WITHDRAWN: the ordered pipeline fold retired it (issues #510, #492 item 2)**

- **What it recorded.** That our aggregate ran over the whole trace's
  matched spans BEFORE the grouping was applied, so every group's
  `count()` entry carried the trace total and no group could be dropped by
  a comparison written after a `by()`. The attribute's key, arm and
  position were the reference's; the value was not.

- **The measurement that retired it.** Issue #492 item 2 made the pipeline
  one ordered fold, and this row's own three fixtures — which fail if the
  two sides ever AGREE — are what said so. One trace, spans `01`/`02`
  named `alpha` and `03` named `beta`, both sides on the same OTLP bytes:

  | query | before | after, and the reference |
  |---|---|---|
  | `\| by(name) \| count() > 1` | TWO span sets, `count()=intValue=3` in each | ONE span set, `by(name)=stringValue=alpha,count()=intValue=2`, `m2`, spans `01,02` |
  | `\| by(name) \| count() > 1 \| coalesce()` | one flat span set, `m3`, spans `01,02,03` | one flat span set, `m2`, spans `01,02` |

  and on the stacked corpus — `01`/`02`/`03` named `a` with status
  ok/error/error, `04` named `b` status ok — for
  `| by(name) | count() > 0 | by(status)` the three span sets' `count()`
  values were `4`/`4`/`4` here and are now `3`/`3`/`1`, which is the
  reference's.

- **Disposition.** **Withdrawn, not deleted**, so the next reader does not
  re-derive the reasoning. `by_then_count`, `by_then_count_then_coalesce`
  and `by_agg_by` in
  `crates/pulsus-read/tests/traces_search_grouping_differential.rs` are
  parity fixtures again, carrying the reference's own literals as OUR
  required answer.

### `traceql-spanset-aggregate-double-lexical-form` (issue #510) — **the same `f64` in the same arm, spelled differently**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias.

- **What.** A `doubleValue` that our encoder and the reference's agree on
  as an `f64` is rendered with different TEXT. Ours writes a trailing
  `.0` on an integral value where the reference writes none, and the two
  encoders switch to exponent form at different magnitudes.

- **Observed.** `avg(.n)` over `3`, `5`, `7` comes back
  `{"doubleValue":5}` on the reference and `{"doubleValue":5.0}` here;
  `1e+16` against `10000000000000000` and `1e-6` against `0.000001` are
  the same pair of differences at the band edges. Every one of them
  parses to the same `f64` and decodes into the same field of the same
  wire arm.

- **Triage.** Ratify-documented-difference. This is a JSON number
  encoder's formatting, not a value; a strict decoder puts both in the
  same field. **Falsified by** a client that compares response bytes, or
  one that refuses a JSON number in exponent form; none is known.

- **Disposition.** No code change. The live differential compares the
  parsed value and the ARM rather than the bytes
  (`pulsus_read::wire_arm` renders `5.0_f64` as `5`), which is what keeps
  this difference from failing a leg that is about typing.

### `traceql-spanset-aggregate-mixed-type-attribute` (issue #510) — **the reference's `sum`/`avg` depend on which span arrived first; ours do not**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias.

- **What.** With two spans carrying ONE attribute key at two different
  stored types, the reference's running sum keeps the FIRST contributor's
  type and silently drops every later value of another type, while its
  mean divides that partial sum by the count of ALL contributors. The
  same two values therefore give it four different answers depending on
  arrival order. We sum every numeric contributor.

- **Observed**, two traces holding the identical values `int 2` and
  `double 3.5`, differing only in which span was pushed first, and
  measured on a SEPARATE reference instance per order (one order cannot
  show order dependence):

  | push order | reference `sum(.v)` | reference `avg(.v)` | PulsusDB `sum(.v)` | PulsusDB `avg(.v)` |
  |---|---|---|---|---|
  | `int 2`, then `double 3.5` | `{"intValue":"2"}` | `{"doubleValue":1}` | `{"doubleValue":5.5}` | `{"doubleValue":2.75}` |
  | `double 3.5`, then `int 2` | `{"doubleValue":3.5}` | `{"doubleValue":1.75}` | `{"doubleValue":5.5}` | `{"doubleValue":2.75}` |

- **Triage.** The reference is WRONG here and we do not copy it — indexed
  and explained as entry 24 of `docs/reference-defects-we-do-not-copy.md`
  (tests **C** and **D**: a contributor is discarded with no error, and
  no reading of "sum" supports omitting an operand).

- **A string or a boolean beside a number** (issue #493 part 2, measured
  2026-10-23 on one instance, int `500` then the string `"x"`, then the
  reverse push): the reference's `sum` is `500` and `avg` `250`; pushed
  string first, both are the string, which meets no numeric threshold.
  Here `sum` is `500` and `avg` `500` in both orders. An int `5` then the
  boolean `true`: `avg` `2.5` there and `5` here. A string or a boolean is
  not a number (`traceql-spanset-aggregate-typed-values`).
  Pinned by the fixture `avg_attr_string_beside_int`.

- **Disposition.** No arithmetic change. Exercised in BOTH orders by
  `crates/pulsus-read/tests/traces_search_grouping_differential.rs`
  fixtures `mixed_type_int_first_sum`, `mixed_type_float_first_sum`,
  `mixed_type_int_first_avg` and `mixed_type_float_first_avg`; the
  hermetic
  `every_pinned_divergence_names_its_ledger_row_and_the_pair_is_complete`
  in the same file fails if either order is dropped, because a single
  order cannot show the defect.

### `traceql-spanset-aggregate-string-attribute-contributes` — **WITHDRAWN: an aggregate reads the stored type (issue #493 part 2)**

- **What it recorded, withdrawn by issue #493 part 2.** That a string whose text reads as a number
  (`"8080"`) contributed to `min`/`max`/`sum`/`avg(.attr)` here and not on
  the reference.

- **The measurement that retired it.** The fixture `sum_attr_numeric_string`
  in `crates/pulsus-read/tests/traces_search_grouping_differential.rs`,
  span `01` holding the string `"8080"`: `| sum(.sn) > 0` returns no span
  set on both systems, where this side returned
  `sum(.sn)=doubleValue=8080`. What remains of the string's place in an
  aggregate is `traceql-spanset-aggregate-typed-values`.

### `traceql-attribute-aggregate-float64-precision` — **WITHDRAWN: an aggregate reads the stored integer (issue #493 part 2)**

- **What it recorded, withdrawn by issue #493 part 2.** That an attribute aggregate computed in `Float64`,
  so an integer past 2^53 was one digit out.

- **The measurement that retired it.** The fixtures `max_attr_beyond_2_53`,
  `sum_attr_beyond_2_53` and `avg_attr_beyond_2_53`, spans holding
  `9007199254740993` and `-5`, answered alike by both systems:

  | query | before, here | after, and the reference |
  |---|---|---|
  | `\| max(.big) > 0` | `{"intValue":"9007199254740992"}` | `{"intValue":"9007199254740993"}` |
  | `\| sum(.big) > 0` | `9007199254740987` | `{"intValue":"9007199254740988"}` |
  | `\| avg(.big) > 0` | `4503599627370493.5` | `{"doubleValue":4503599627370494}` |

### `traceql-spanset-aggregate-typed-values` (issue #493 part 2) — **an aggregate reads each value in its stored type; seven answers differ**

- **Route.** `GET /api/traces/v1/search` and its `/api/search` alias.

- **Measured** (2026-10-23, the pinned reference, one instance, OTLP/JSON
  pushed once; one trace per row, a root without the key and two
  children holding `num` in push order; `{ resource.service.name = … } |`
  before each query):

  | children | query | reference | PulsusDB |
  |---|---|---|---|
  | `9007199254740993`, `1` | `max(span.num) > 9007199254740992` | no trace | `{"intValue":"9007199254740993"}` |
  | `9007199254740993`, `1` (A); `9007199254740992`, `1` (B) | `max(span.num)` against `9007199254740993` under `=`; `!=`; `<`; `<=`; `>`; `>=` | A; B; none; A B; none; A B | A; B; B; A B; none; A |
  | `-2`, `-4` | `avg(span.num) > 0`; `< 0` | `{"doubleValue":9223372036854776000}`; no trace | no trace; `{"doubleValue":-3}` |
  | `-9223372036854775808`, `-1` | `avg(span.num) != 0` | `{"doubleValue":4611686018427388000}` | `{"doubleValue":-4611686018427388000}` |
  | `-1.5`, `-2.5`, both push orders | `min(span.num) != 0`; `max` | `-1.5`; `-2.5` | `-2.5`; `-1.5` |
  | `NaN`, int `5`, both push orders | `min(span.num) != 0`; `max` | `NaN`; `{"intValue":"5"}` | `{"intValue":"5"}`; `NaN` |
  | int `2`, double `2.0`; double `2.0`, int `2` | `max(span.num) > 0` | `{"intValue":"2"}`; `{"doubleValue":2}` | `{"intValue":"2"}` both |

- **Cause.** The reference compares an aggregate with its threshold as two
  doubles under `<`, `<=`, `>`, `>=` (`pkg/traceql/ast_execute.go:829-836`)
  and two integers exactly under `=` (`ast_execute.go:837-838`,
  `ast.go:833-836`); it divides an integer sum read as unsigned
  (`ast.go:1100-1103`); its `max` keeps the first of two equal values
  (`ast_execute.go:294`); it orders two doubles by their bits read as a
  signed integer (`ast.go:924-925`), so a `NaN` ranks above every double
  and two negative doubles in reverse, while an integer and a double
  compare as numbers, a `NaN` below every number (`ast.go:902-903`).

- **Agree** on the same instance: a `NaN` beside a double (`min` the
  double, `max` `NaN`); `+Inf` beside `-Inf` (`min` `-Inf`, `max` `+Inf`,
  `sum` and `avg` `NaN`); `+Inf` beside `1.5` (`sum`, `avg` `+Inf`); every
  double `NaN` (`NaN` under all four); an integer `sum` wrapping at the
  64-bit boundary (`9223372036854775807` and `1` sum to
  `-9223372036854775808`, `-9223372036854775808` and `-1` to
  `9223372036854775807`), and the mean above it (`4611686018427388000`).

- **Disposition.** Deliberate. An integer compares exactly, as a condition
  compares it; the mean of `-2` and `-4` is `-3`, and a mean reads the
  total before the wrap; two doubles compare as numbers, and a `NaN` ranks
  above every number whatever the other values' type; the storage keeps
  no push order, so a tie reports the integer. Pinned by
  `a_search_aggregate_reads_each_value_in_its_stored_type` in
  `crates/pulsus-read/tests/traces_query_v2_live.rs`.

### `traceql-spanset-stacked-by-last-key-wins` — **WITHDRAWN before it was ever committed (issue #510)**

- **What it would have said.** That two stacked `by()` stages group by the
  LAST key on our side where the reference nests, and that the difference
  was a divergence we accepted.

- **Why it is not here.** It was measured, and the measurement made it a
  DEFECT rather than a difference. On one trace — spans `01`/`02`/`03`
  named `a` with status ok/error/error and `04` named `b` status ok —
  `{…} | by(name) | count() > 0 | by(status)` returns **three** span sets
  from the reference, one per distinct `(name, status)` pair, and returned
  **two** here, one per `status`. So the answer was partitioned wrongly,
  not merely labelled differently, and it is fixed: a `by()` stage
  EXTENDS the active grouping key list and a `coalesce()` clears it. The
  mechanism that ships is issue #492 item 2's ordered fold — each `by()`
  SUB-DIVIDES the span sets it is handed, at its written position — which
  reaches the same partition and, unlike partitioning once at the end of
  the pipeline, also gives the right answer when an aggregate sits
  between the two grouping stages.

- **Disposition.** No row. Recorded as a withdrawal, with the measurement
  that retired it, so the reasoning is not re-derived from scratch by the
  next reader. The corrected behaviour is pinned by the `by_agg_by`
  fixture, whose group SET and key ORDER are the reference's.

### `traceql-pushed-aggregate-reaches-older-traces` (issue #492 part 4) — **a spanset aggregate compiled into the generator changes which traces a truncated search returns, and whether it says it was truncated**

- **No request reaches this since issue #602 part 2b**: the route's only engine is the search
  statement, which has no generator. The entry describes the previous search engine, which part 2c
  deletes.

- **Route.** `GET /api/traces/v1/search` (and its `/api/search` alias), for a
  query whose pipeline is a single spanset aggregate — `min(duration)`,
  `max(duration)` or `count()` — over a selector that is exactly one
  attribute-equality condition. Nothing else: every other shape renders the
  statement it rendered before.

- **What changed, and it is a behaviour change for existing users.** The
  aggregate used to contribute no SQL. The phase-1 candidate generator
  returned the traces the SELECTOR matched, ranked newest-first and capped at
  `reader.traceql_max_candidates`, and our own process then hydrated them a
  batch at a time and dropped the ones the aggregate refused. Since part 4
  the generator statement carries a `HAVING`, so the cap is charged against
  the traces that PASS the aggregate. Two consequences follow, and both are
  visible to a client:

  1. a query can return traces it did not return before — the qualifying
     traces older than the cap's cut-off were previously never reached;
  2. a query can stop reporting itself incomplete — no bound engaged, so
     `metrics` goes from `{"totalJobs":1}` to
     `{"completedJobs":1,"totalJobs":1}`.

- **The numbers, measured on the corpus the test seeds.** 1,000 traces of two
  spans each; one span per trace carries `http.method = GET` and lasts 1.5 s
  in the 333 traces with the OLDEST timestamps and 0.5 s in the other 667;
  the second span is 5 s and carries no attribute. The qualifying traces are
  deliberately the oldest, because a corpus where they are also the newest
  cannot tell the two paths apart. With `reader.traceql_max_candidates = 400`
  and `{ span.http.method = "GET" } | max(duration) > 1s`:

  | | generator rows | traces returned | `metrics` |
  |---|---|---|---|
  | before | 401 (the `cap + 1` probe fired, so truncated) | **0** | `{"totalJobs":1}` |
  | after | 333 | **20** | `{"completedJobs":1,"totalJobs":1}` |

  Both halves are run by
  `crates/pulsus-read/tests/traces_search_pushdown_live.rs::a_broad_selector_with_a_selective_aggregate_completes_where_it_used_to_truncate`,
  which executes the same statement with its `HAVING` line removed to
  reproduce the "before" row rather than quoting it.

- **The edge this does not close.** Hydration is capped at
  `MAX_SPANS_PER_TRACE` (10,000) spans per trace in the window, so for a
  trace above that cap the database aggregates the whole set while the
  evaluator aggregates a truncated one, and the pushed statement can admit a
  trace the evaluator then drops. It needs more than 10,000 in-window spans in
  ONE trace, and `exec::group_hydrated_rows` already marks exactly that trace
  overflowed, so the response already omits `metrics.completedJobs`. No code
  guards it: a guard would need the span count before the read, which is the
  read the pushdown exists to avoid.

- **Why this direction.** Returning the traces that qualify is the answer the
  query asked for. The old behaviour returned an empty answer for a query
  whose data contained 333 matches, and marked it incomplete — which is
  truthful but useless. Both directions of change here make the answer
  strictly closer to the unbounded one.

- **Disposition.** Deliberate. Documented in docs/api.md §4.2 (the partial
  results paragraph) and docs/schemas.md §4.2 (clause (a) of the partiality
  list).

### `traceql-aggregate-pushdown-is-a-superset` (issue #492 part 5) — **part 4 shipped a pushdown that returns FEWER traces than the query matches for twelve of eighteen cells; part 5 refuses those twelve and the six that remain return a superset phase 2 re-filters**

- **Route.** `GET /api/traces/v1/search` (and its `/api/search` alias). The
  aggregate stage of a TraceQL pipeline, at its written position.

- **What was wrong, plainly.** This is not a hardening and not a tightening.
  At `ddb48c96` — part 4 as merged — a spanset aggregate compiled into the
  phase-1 generator's `HAVING` for all six comparison operators of `count()`,
  `min(duration)` and `max(duration)`. For twelve of those eighteen
  (aggregate, operator) cells the statement returns fewer traces than the
  query matches, and phase 2 cannot put a lost trace back: the aggregate
  filters the span-set list in place, and an empty list ends the trace.

- **The mechanism, in one containment.** Write `R` for the generator
  statement's rows and `D` for the spans the evaluator aggregates. Every span
  in `D` is the survivor of one or more rows of `R` carrying the same
  `span_id` — the hydration read keeps the FIRST row per `span_id` in
  `(trace_id, timestamp_ns, span_id)` order — and the selector is then applied
  to that survivor.

  ```text
     generator rows R  ─────────────────────►  one row per delivery
          │  first-row-per-span_id, then the selector
          ▼
     evaluator spans D ─────────────────────►  R ⊇ D,  ALWAYS
  ```

  `min` over a superset reads LOW; `max` and `uniqExact` read HIGH. A HIGH
  reading under `>` or `>=` ADMITS a trace phase 2 then drops; under `<`,
  `<=`, `=` or `!=` it LOSES one. A LOW reading is the mirror image.

  ```text
    aggregate      reads   safe operators   fragment (ungrouped)
    count()        HIGH    >   >=           uniqExact(span_id) <op> <t>
    max(duration)  HIGH    >   >=           max(duration_ns)   <op> <t>
    min(duration)  LOW     <   <=           min(duration_ns)   <op> <t>
  ```

- **Corpus U, and both answers.** Seven traces on ClickHouse 26.3,
  `service = 'svc'`, `name = 'op'`, every span row also carrying
  `http.method = 'GET'`. A span id listed twice is TWO rows for one
  `(trace_id, span_id)` at different `timestamp_ns` — a re-send whose second
  delivery disagrees with the first.

  ```text
    trace  rows                                    what disagrees  deduped spans
    …0001  S1 1s          S2 5s                    nothing         1s, 5s
    …0002  S1 3s                                   nothing         3s
    …0003  S1 3s          S2 3s      S3 3s         nothing         3s, 3s, 3s
    …000a  S1 5s (first)  S1 1s                    duration        5s
    …000b  S1 1s (first)  S1 5s                    duration        1s
    …000d  S1 5s (first)  S1 1s      S2 3s         duration        5s, 3s
    …000e  S1 3s svc=other (first)   S1 3s svc     the SELECTOR    3s (S1 dropped)
                           S2 3s svc
  ```

  Two of the twelve, with the answer at `ddb48c96` and the answer part 5
  gives — both are this engine's own numbers over the same rows, the second
  being what the same query returns with nothing pushed:

  ```text
    { span.http.method = "GET" } | max(duration) < 2s
      ddb48c96   200, traces: []
      part 5     200, traces: [ …000b ]

    { span.http.method = "GET" } | count() < 10001     (corpus U-cap: one trace, 10 002 matched spans)
      ddb48c96   200, traces: []
      part 5     200, traces: [ …0001 ]
  ```

  `count()` is not exempt, and the witness is the hydration cap rather than a
  re-delivery: `hydration_sql` carries `LIMIT MAX_SPANS_PER_TRACE + 1 BY
  trace_id` (10,000), so a trace with 10,002 matched spans is evaluated on
  10,000 of them while `uniqExact(span_id)` counts all 10,002. On corpus U
  alone all four anti-monotone `count()` cells agree, which is exactly the
  shape an exemption hides in.

- **What the six that survive do.** They return a SUPERSET, and phase 2
  removes the extra traces — `exec::group_hydrated_rows` then the pipeline
  fold. Measured on corpus U: `{ span.http.method = "GET" } | max(duration) >
  2s` answers six traces and its statement returns SEVEN candidate rows,
  `…000b` being admitted by the statement and removed by phase 2. A criterion
  comparing only answers cannot see that, which is why the candidate rows are
  asserted separately.

  Consequently `AggregateLower::fidelity` is `Fidelity::Wider` for every
  pushed aggregate, grouped or not, and `parts[*].yields` on the explain
  surface reads `"candidates"` where it read `"exact"`. Part 4's
  `Fidelity::Equivalent` asserted `orig ⟺ sql`, whose contract is *the
  evaluator must not re-filter*; the seven-against-six count above is the
  counterexample.

- **The grouped arm is the same six cells**, with `V = mapValues(<agg>Map(map(<key>, <arg>)))`
  and the trace-level question asked by `arrayMax(V)` / `arrayMin(V)`. The
  grouped map assigns a repeated `span_id` to BOTH of its keys before
  deduplication, so on a trace with two span ids, four rows and the names
  swapped the map reads 2 for every group while the evaluator, which
  deduplicates first, reads 1 for each — and `count() < 2` would lose the
  trace. That witness is run in
  `traces_search_pushdown_live.rs::the_grouped_cells_return_a_superset_and_a_replay_moves_neither_side`,
  which renders the fragment `count() < 2` WOULD have produced and shows the
  loss.

- **What cannot produce the divergence.** A byte-identical at-least-once
  redelivery moves neither side, in any of the eighteen cells: the aggregate
  is over distinct span ids, and the duplicated rows carry the same key and
  the same value. That is what licenses pushing at all, and it is measured
  rather than argued — the same suite runs every cell against a corpus
  written twice with merges stopped.

- **What the twelve refused cells cost.** They send the bare generator,
  byte-identical to what the same query planned before part 4 merged: same
  table, same `PREWHERE`, same granules, no `HAVING`, no extra statement and
  no extra round trip. What is given up is pruning that produced a wrong
  answer. Measured on corpus U, `min(duration) > 2s` goes from 3 candidate
  traces to 7 — all seven of which the selector matches. The magnitude is a
  property of the data and routes to #25.

  **No weaker implication is pushed in their place.** `by(name) |
  max(duration) < 2s` does imply `min(duration_ns) < 2s`, and three other
  cells have similar weaker forms; each is a different implication needing its
  own proof and its own witness, and none of them is the query this work
  exists for. A deliberate omission, not an oversight.

- **The read side does not move.** `EXPLAIN indexes = 1` is byte-identical
  across the bare statement, the ungrouped pushed one and the grouped one for
  the same selector: a `HAVING` line neither adds nor removes a granule. Held
  to a check by
  `traces_search_explain.rs`'s `the_pushdown_keeps_the_generators_index_selection`,
  with a narrowed time predicate as the positive control so the identity
  cannot be vacuous.

- **Disposition.** A defect, fixed. Documented in docs/schemas.md §4.2 (the
  phase-1/phase-2 contract and the partiality rule) and docs/query-to-sql.md
  §2.7 (the clause table).

### `traceql-pushed-aggregate-generator-memory` (issue #492 part 4) — **the pushdown enlarges the phase-1 grouping state, so the ceiling that already bounds it bites on smaller selectors**

- **No request reaches this since issue #602 part 2b**: the route's only engine is the search
  statement, which has no generator. The entry describes the previous search engine, which part 2c
  deletes.

- **Route.** `GET /api/traces/v1/search` (and its `/api/search` alias), same
  shape as the row above.

- **What changed.** The phase-1 generator already carried a memory ceiling —
  `max_memory_usage = reader.traceql_generator_max_memory_bytes` (default
  536,870,912) with `max_bytes_before_external_group_by = 0`, so it throws
  rather than spilling; server code 241 maps to
  `TooBroadReason::TraceGeneratorMemory` and a `422`. A pushed aggregate adds
  per-group aggregation state to that same `GROUP BY trace_id`, so the same
  selector can breach the ceiling where it did not before. No new setting, no
  new reason, no new status code.

- **The numbers, in BYTES and with their corpus.** The group count that trips
  the ceiling is a property of the data and of which aggregate was pushed, so
  no group-count ceiling is quoted anywhere. Peak `memory_usage` from
  `system.query_log`, ClickHouse 26.3, one query per row,
  `max_bytes_before_external_group_by = 0`, no ceiling applied:

  | corpus | pushed `HAVING` | peak bytes | B/group |
  |---|---|---|---|
  | 1,000,000 groups, 1 row each | none | 193,310,747 | 193 |
  | 1,000,000 groups, 1 row each | `max(duration_ns) > 1000000000` | 241,806,811 | 242 |
  | 1,000,000 groups, 1 row each | `uniqExact(span_id) > 0` | 533,993,666 | 534 |
  | 500,000 groups, 1 row each | `uniqExact(span_id) > 0` | 228,250,943 | 457 |
  | 2,000,000 groups, 2 rows each | `uniqExact(span_id) > 0` | 1,392,219,367 | 696 |

  At the shipped default ceiling those per-group costs put the refusal point
  somewhere between roughly 0.8M and 2.8M groups **on these corpora**; no
  other corpus was measured and no claim is made about any other. On a
  1,300,000-group corpus at the shipped default, three repetitions each,
  `{ span.http.method = "GET" }` and
  `{ span.http.method = "GET" } | max(duration) > 1s` both answer `200` while
  `{ span.http.method = "GET" } | count() > 0` answers `422` — so "pushing
  makes it refuse" is wrong, and that pair is the counter-example.

- **Why the mechanism ruled in `5479441796` was declined.** That ruling
  adopted `max_rows_to_group_by` with `group_by_overflow_mode = 'throw'`
  because nothing was thought to bound the grouping. The premise was wrong —
  the memory ceiling above already bounds it and already refuses — and the
  adopted mechanism carries the defect the same option table rejected option
  C for: **its refusal point moves with `max_threads`**, so one query text and
  one corpus give two answers on two nodes. Re-measured on ClickHouse 26.3
  over a 4,000,000-row / 2,000,000-group corpus with the same statement:

  ```text
                                                          threads=1            threads=8
  max_rows_to_group_by = 100000,  overflow_mode = throw   Code: 158 (refuses)  Code: 158 (refuses)
  max_rows_to_group_by = 1000000, overflow_mode = throw   Code: 158 (refuses)  200, 100001 rows
  max_rows_to_group_by = 2000000, overflow_mode = throw   200, 100001 rows     200, 100001 rows

  max_memory_usage = 536870912, external_group_by = 0     Code: 241 (refuses)  Code: 241 (refuses)
                                            threads=16    Code: 241 (refuses)
  ```

  The shipped mechanism gives one answer; the ruled one gives two. Adjudicated
  on issue #492 (`5556416192`), which amended the earlier ruling rather than
  dropping it: **on a breach, refuse — never truncate and never spill** stands
  unchanged; only the mechanism that refuses is the shipped one.

- **Issue #492 part 5: the extra state no longer narrows what is answerable,
  and one shipped expectation is WITHDRAWN.** Part 5 adds a fallback. When the
  pushed statement raises code 241 the reader releases the failed attempt's
  byte charge, records a `phase1_candidate_generator_fallback` explain entry,
  and re-runs the SAME generator with no `HAVING` —
  `SearchPlan::generator_fallback_sql()`, which is byte-identical to the
  statement the same selector sends with nothing pushed. Measured over 9,425
  planned queries at the base tree: `generator_sqls[0]` for
  `{selector} | <any pipeline>` equals `generator_sqls[0]` for `{selector}`
  alone in every case where nothing is pushed, with no exceptions, and differs
  in every case where something is. So a query that answers `200` without the
  pushdown answers `200` with it, and `422` is returned only where the bare
  statement breaches too.

  **The withdrawn expectation.**
  `traces_search_pushdown_live.rs::the_pushed_aggregate_outgrows_the_generator_memory_ceiling_and_refuses`
  asserted `422` for `{ span.http.method = "GET" } | count() > 0` on the
  1,000,000-group corpus at the 320 MiB ceiling. Its own sibling proved the
  bare statement answers under that ceiling, so the `422` was a query we could
  answer correctly and chose not to — and close to the ceiling the outcome
  moves with `max_threads`, so it was a refusal that shows up on one node and
  not another. Part 5 replaces it with
  `…::the_pushed_aggregate_outgrows_the_ceiling_and_the_fallback_answers`,
  which asserts `200`, twenty traces and the fallback explain entry, and adds
  `…::a_ceiling_below_the_bare_statements_own_peak_still_refuses` at 16 MiB,
  where BOTH statements breach and the `422` is the only available answer.

  Part 5 also multiplies the group count when a `by()` key precedes the
  aggregate: the statement then holds one aggregation state per
  (trace × distinct key value) rather than one per trace. Measured on a
  2,000,000-row / 100,000-trace corpus with 25 distinct names, three
  repetitions, `max_bytes_before_external_group_by = 0`: the bare generator
  106,756,719–138,471,480 bytes; `+ HAVING uniqExact(span_id) > 2`
  301,170,603–301,170,779; `+ HAVING max(duration_ns) > 1000000000`
  134,892,350–141,108,639; the grouped `arrayMax(mapValues(uniqExactMap(…)))`
  form 326,679,663–327,842,515; the grouped `maxMap` form
  188,724,766–192,919,095. The fallback bounds the consequence, and the cost
  of reaching it is one refused attempt: at a 300,000,000-byte ceiling the
  refused attempt read 540,672 rows in 47–48 ms before raising 241, and the
  fallback then cost the bare statement's 1,007,616 rows in 57–59 ms.

  **A `by(duration)` key on a `trace_spans` generator is the one most likely
  to reach the fallback**: its map holds one entry per distinct duration per
  trace, where `by(name)` and `by(resource.service.name)` hold one per
  distinct `LowCardinality` value. It is admitted because its two readings are
  injective and therefore induce the same partition, not because it is cheap.

  **`count()` instead of `uniqExact(span_id)`: considered and not taken.**
  Under part 5's containment rule a plain `count()` would also be sound for
  `>`/`>=` — phase 2 re-filters — and it is cheaper: 245,425,630–246,135,553
  bytes against 522,962,961–529,777,420 on the grouped form. It is not
  adopted, because `count()` makes the CANDIDATE set move under a
  byte-identical replay, which
  `duplicate_index_rows_do_not_move_a_pushed_min_max_or_count` exists to
  prevent, and it would move the committed numbers in this row.

- **What holds the "already bounded" claim to a check.** Prose has no failure
  mode, so two tests carry it.
  `crates/pulsus-read/tests/traces_search_pushdown_live.rs::a_ceiling_below_the_bare_statements_own_peak_still_refuses`
  runs the refusal against a 1,000,000-group corpus at a 16 MiB ceiling and
  asserts it for the bare selector as well as for the pushed one — which is
  what makes the boundary honest rather than a repeat of the withdrawn
  expectation. `…::the_pushed_aggregate_outgrows_the_ceiling_and_the_fallback_answers`
  and `…::the_same_corpus_without_the_pushed_aggregate_answers_two_hundred`
  are the pair above it, at the 320 MiB ceiling.
  `traces::exec::tests::generator_settings_pin_the_memory_ceiling_and_throw_not_spill`
  asserts `max_bytes_before_external_group_by` is `"0"` and not merely
  present: with a non-zero value the same statement spills and answers a slow
  `200`, which is the silent widening the ruling existed to prevent, and the
  presence-only form of that assertion did not notice.

- **Disposition.** Deliberate. Documented in docs/api.md §4.2 (the `422` row
  of the error table).

### `trace-push-too-many-utc-dates-413` (issue #586) — **a push whose spans span more than a hundred UTC dates is refused**

- **What:** `POST /v1/traces` and `POST /api/v2/spans` (with its `/tempo/spans`
  alias) answer **`413`** for a push whose spans fall on more than `100` distinct
  UTC dates. `100` dates is admitted and `101` is refused. The message names the
  push's own count and the limit:

  ```
  push covers too many UTC dates for one block: 101 dates (limit 100)
  ```

  On `/v1/traces` it is a `google.rpc.Status` with `code = 8`; on the Zipkin
  receiver it is that same text as the whole plain-text body, in that endpoint's
  post-admission container (docs/api.md §8.2). Both are deliberate.

- **What the reference does:** accepts the push. Its receivers have no ceiling on
  the span of dates one request may cover — there is no equivalent code on either
  endpoint — so any such request stores.

- **Why we do not match it.** A trace push is stored as one `INSERT` of one block
  into one landing table, and `spans`, `traces` and `resources` are partitioned by
  UTC day: one materialized view's insert therefore produces one part per day the
  push's spans fall in, and ClickHouse refuses a block above
  `max_partitions_per_insert_block` — `100`, the server's own default, which this
  build pins so the gate and the engine cannot disagree about the same limit.
  Without the gate such a push is admitted, stored by the path that answers the
  client, and answered `200` while its landing insert fails: the spans and the
  resources are then absent from the new tables with nobody told, which is the
  silent-loss shape this project treats as the worst kind of defect. The `413`
  turns that into a refusal the sender can act on.

- **Consumer impact.** It needs a sender that batches spans across more than a
  hundred calendar days in **one** request. A live collector does not: it batches
  by time and by size over spans it has just received. What reaches it is a backfill
  or a replay of historical data sent in one request, which has to be split — and a
  `413` naming the count and the limit says exactly how. Nothing splits for it,
  because a split push is not one block.

- **Where it is pinned.** `a_push_spanning_more_than_a_hundred_dates_is_refused` in
  `crates/pulsus-write/tests/trace_landing.rs`, once per trace transport, over both
  sides of the boundary and over both write paths' stores.

### `traces-fetch-attribute-order-not-preserved` (issue #587) — **a fetched span's attributes come back ascending by key, not in the order the sender wrote them**

- **What:** `GET /api/traces/v1/trace/{traceId}`, `GET /api/traces/v1/trace/{traceId}/json`,
  their three compat aliases (`/api/traces/{traceId}`, `/api/traces/{traceId}/json`,
  `/tempo/api/traces/{traceId}`) and `GET /api/v2/traces/{traceId}` return attributes
  **ascending by key** in **all five scopes** — a span's, a resource's, an instrumentation
  scope's, an event's and a link's. The order the sender put them on the wire is not
  stored and is not reproduced, in any of the five. A duplicate key inside one scope keeps
  its first value and the rest are not stored, which is the rule `docs/api.md` §4.2 already
  states. Everything else about the response is unchanged: the same spans, the same
  values, the same types and the same canonical span order. **Two byte comparisons are
  distinguished here, because running them together is how this bullet goes wrong**: the
  bytes equal **the sender's own encoding** only for a trace whose senders wrote every
  scope's attributes in ascending key order, and they equal **the reference's encoding**
  only where the reference's reconstruction order happens to be ascending too — which the
  bullet below says it is not. **The sender's order is irrelevant to the second
  comparison**, and `docs/api.md` §4.1 withdraws the byte claim against the reference
  rather than conditioning it.

- **What the reference does:** returns attributes in the order its own columnar reader
  produces them, which is the order of its dedicated and generic attribute columns rather
  than the sender's wire order. It preserves no sender order either; the two orders simply
  need not agree.

- **Why we do not match it.** A span's attributes are stored as one ClickHouse `JSON`
  column, one typed subcolumn per key, which is what makes a filter on one key a single
  subcolumn read and what brings the span table to its measured bytes per span. A column
  of subcolumns has no element ordinal to carry a sender's order, and storing one would be
  a second copy of every key. OTLP's `KeyValue` list is a map — the data model gives order
  no meaning — so nothing is lost that the model admits exists. The reader sorts rather
  than emitting the column's own order, because what a merge does to a part's path order
  is not a question this tree can answer, and trusting it would make `docs/api.md` §4.1's
  byte-determinism sentence false the first time a merge changed one.

- **Consumer impact.** It needs a consumer that reads a span's attributes positionally
  rather than by key. No OTLP consumer does: the generated bindings expose a repeated
  `KeyValue` and every reader looks a key up. The one observable effect is on a byte
  comparison of two fetch responses for data pushed with the keys in different orders —
  which now compare equal, where before they compared unequal.

- **Where it is pinned.** `a_reordered_attribute_key_passes_and_a_changed_value_fails` and
  `t_w7_a_span_with_every_field_round_trips_as_an_otlp_value` in
  `crates/pulsus-server/tests/traces_api_v2_live.rs` — the second asserts the returned
  sequence of all five scopes positionally; the byte-frozen reference comparison that must
  stay byte-equal through the change is
  `crates/pulsus-server/tests/trace_nullable_wire_differential.rs`.

### `traces-fetch-returns-resource-entity-references` (issue #587) — **a fetched resource carries the entity references the sender sent, where the reference omits them**

- **What:** the same seven routes return `ResourceSpans.resource.entityRefs` as the sender
  sent it. Two resources differing only in their entity references are two stored
  resources with two identities, not one.

- **What the reference does:** drops them. A scan of its storage layer and query package
  for the field name at the pinned version returns nothing — the field has no column in
  its schema and no arm in its proto-to-row or row-to-proto conversion, so a sender that
  sends entity references gets a resource back without them.

- **Why we do not match it.** `Resource.entity_refs` is field 3 of the message
  (`vendor/opentelemetry-proto/src/proto/tonic/opentelemetry.proto.resource.v1.rs:25`),
  and the trace path's own fidelity claim is that everything OTLP carries is stored
  (`docs/TraceQL/server-implementation.md` §2). The old payload path round-tripped them,
  so dropping them would have been a regression introduced by moving the fetch to columns,
  and matching the reference here would mean matching it in losing data a sender sent. The
  field is marked `[Development]` in the proto, which is why no sender in this
  repository's fixtures populates it and why the cost is one almost-always-empty column on
  the smallest table in the design.

- **Consumer impact.** It needs a sender that populates the field, a development-stage
  feature no instrumentation library emits by default. The one observable effect is on a
  byte comparison against the reference for such a trace: **a trace that carries entity
  references returns a field the reference does not return at all**, so the two responses
  differ in content and not only in layout. **No byte-equality claim is made here, in
  either direction.** `docs/api.md` §4.1's reference-byte sentence is **withdrawn** by the
  same change rather than qualified: attribute reconstruction alone can change the bytes
  of a trace with **no** entity references, so *"it holds whenever entity references are
  absent"* would be false. **The entity-reference difference is the only thing this entry
  claims**; the ordering difference is `traces-fetch-attribute-order-not-preserved`'s.

- **Where it is pinned.** `W-6` in `crates/pulsus-write/tests/trace_landing.rs` for the
  column and the identity — the write part's case — and
  `t_w7_a_span_with_every_field_round_trips_as_an_otlp_value` in
  `crates/pulsus-server/tests/traces_api_v2_live.rs` for the fetched value.

### `traceql-field-compare-type-gate` (issue #589) — **four field-against-field answers that differ from the reference by decision**

Applies to the span-scope predicate compiler (`crates/pulsus-read/src/traces/spans/predicate.rs`, `field_terms`), which no route calls until #590.

- **An integer against a float is compared exactly.** The reference converts both to float64 for every
  operator (`pkg/traceql/ast_execute.go:630-656`, `pkg/traceql/ast.go:840-842` at the pinned tag), so
  `9007199254740993` and `9007199254740992.0` are equal there and not here. This is a deliberate
  divergence on correctness: where the reference rounds and the exact answer can be computed, it is.
- **An ordered comparison of two integers, or of a duration with an integer, is exact above 2^53.** The
  reference's ordered comparison is float64 (`ast_execute.go:630-650`), so two values that differ only past
  2^53 compare equal there. For a duration that is past 2^53 ns, about 104 days.
- **A scalar `!=` an empty array matches nothing.** The reference's `!=` against an array requires every
  element to differ, which an empty array satisfies. Here the array must also be non-empty, because a typed
  array subcolumn reads `[]` on every row whose value is not that array: without the check, `!=` against an
  array arm would match every span that does not hold one.
- **Two arrays compared match nothing.** The reference fails the whole query, "array operators must consist
  of a scalar and an array operand" (`ast_execute.go:553-555`). One span holding two arrays would otherwise
  empty every result of the query.

Read from the reference's source, not measured against it.

### `traceql-arithmetic-exact` (issue #589) — **arithmetic answers that differ from the reference by decision**

Applies to the span-scope predicate compiler (`crates/pulsus-read/src/traces/spans/predicate.rs`, `arith_tuple`), which no route calls until #590, and, since #649, to a `by()` key's arithmetic.

- **Integer arithmetic is exact within 256-bit integers, and a result outside them has no value.** The
  reference's integer `+ - *` wrap at 2^63; here `9223372036854775807 + 1 > 0` is true, and `2 ^ 255` matches
  nothing.
- **Integer `^` is exact, in the written order.** The reference computes it through float64 with its operands
  swapped (`traceql-pow-integer-operand-swap`); here `3 ^ 39` is 4052555153018976267.
- **An integer divided by zero, or taken modulo zero, does not match** (owner decision, 2026-10-06). The
  reference fails the query.
- **An integer literal is exact from −2^127 to 2^128 − 1 and refused outside it.** The reference reads an integer
  literal as a 64-bit `int`, so one past 2^63 − 1 is a parse error there.
- **A duration in arithmetic stays an integer of nanoseconds**, except that `/` with a duration operand divides
  as float64, as the reference's does. The reference computes every duration operation as float64, so results
  past 2^53 ns differ.
- **An array operand in arithmetic does not match.** The reference fails the query.
- **Unary `-` over a value that is not a number does not match.** The reference fails the query.
- **A predicate holds at most 64 arithmetic operations.** More are refused with a `400`; the reference has no
  such limit.

Read from the reference's source, not measured against it.

### `traceql-event-link-set-operands` (issue #589) — **event, link and unscoped operands in a field-against-field comparison**

Applies to the span-scope predicate compiler (`crates/pulsus-read/src/traces/spans/predicate.rs`, `set_compare`), which no route calls until #590.

- **An `event.` or `link.` attribute is the set of elements holding the key, compared by any element; `!=` by
  every element.** This is the rule `traceql-event-link-operand-any-match` records for the four event and link
  intrinsics, applied to attributes. The reference reads the first element holding the key.
- **Two sets are compared pair by pair**: any pair, and for `!=` every pair, so `!=` holds when either set is empty.
  The reference compares the first element of each.
- **`.k` holding its value in event or link scope is that scope's set.** The reference reads the first element.
- **`.k` held in no scope matches no comparison, `!=` included**; an `event.` or `link.` set with no element
  holding the key satisfies `!=`.
- **Arithmetic over event, link and unscoped operands ranges over their elements**: every combination of one
  element from each operand, any combination for `=` and the ordered operators, every one for `!=`. The reference
  computes once, from the first element of each.
- **`!F` over an event, link or unscoped attribute is each element's negation**, compared the same way, except that
  `!=` needs the set to hold the key: a span holding it in no element does not match.
- **A comparison holds at most two event, link or unscoped operands**; more are refused with a `400`. The reference
  has no such limit.

Read from the reference's source, not measured against it.

### `traceql-search-statement-refusals` (issue #602 part 2b) — **three query shapes the previous engine answered are now `400`, and one refusal reads differently**

Applies to `GET /api/traces/v1/search` and its alias, which plan with the search statement's compiler alone
since issue #602 part 2b.

- **`{ !-.a }` and `{ -!.a }`** answer `400 type mismatch: an arithmetic expression is not a predicate`. The
  previous engine answered `200`.
- **A comparison holding one event, link or unscoped field twice beside arithmetic** — `{ .k + 1 > .k }`,
  `{ event.k * event.k > 5 }`, `{ link.lk - link.lk != 0 }` — answers `400 unsupported field: projecting .k
  from two occurrences of an event, link or unscoped field in one comparison is not supported by the search
  statement`, naming its own field. The previous engine answered `200`.
- **`{ !instrumentation:name }` and `{ !instrumentation:version }`** stay `400`; the text is now
  `type mismatch: expression (!instrumentation:name) expected a boolean`, where it was `type mismatch:
  existence checks are only supported on attributes`.

Measured by planning every search query of the acceptance surface and the census grid with both planners.

### `traceql-literal-first-parent-comparison-answers-nothing-there` (issue #602 part 2c-2a) — **the reference answers `{ -1 < nestedSetParent }` with no span; we answer every non-root span**

Applies to `GET /api/traces/v1/search` and its alias.

- **What.** `{ -1 < nestedSetParent }` means `nestedSetParent > -1`, which every span with a parent satisfies. On
  the matched-span projection differential's corpus (four spans, one root), the reference returned no span and
  PulsusDB returned the three non-root spans. In the same run the reference answered
  `{ -1 = nestedSetParent }` with the root, as PulsusDB does, so the literal on the left is read there for `=`.
- **Measured** on 2026-10-17 against an instance of the pinned reference build started for this work, with the
  projection differential's corpus and a temporary registry row; our side at `915d310e` plus #602 part 2c-1's
  projection change.
- **Ours** is pinned by `traces_query_v2_live.rs`'s `the_ledger_search_claims_hold_on_the_route`, which answers
  `{ resource.service.name = "grp492" && -1 < nestedSetParent }` with spans `02 03 04` of its four.
- **Not established:** the reference's mechanism. The comparison was not located in its source, so this is a
  recorded observation and not an entry of `docs/reference-defects-we-do-not-copy.md`, which lists it under the
  claims it deliberately does not make.

### `traceql-search-response-values-against-the-reference` (issue #601 part 1) — **the search response's values, read against the reference's source**

| value | the reference | here | disposition |
|---|---|---|---|
| projected `event:timeSinceStart` | Go's duration text in `stringValue` (`pkg/traceql/engine.go:399-405`) | the same since #601 part 1; `intValue` nanoseconds before | fixed; projection case `41_event_time_since_start` |
| an array of two or more elements, projected or a `by()` value | `arrayValue`, each element in its own arm (`engine.go:412-471`) | the same since #601 part 1; its JSON text in `stringValue` before | fixed; `projected_string_array`, `projected_int_array`, `by_string_array` |
| an array of one element | its element (`encoding/vparquet4/block_traceql.go:3595-3605`) | an `arrayValue` of one | divergence, `array_one_element_by`; reference-defects §37 |
| an empty array | no value: not projected, grouped `nil` (`block_traceql.go:66-105`) | `{"arrayValue":{}}`, its own group | divergence, `array_empty_by`; reference-defects §37 |
| `traceID`, `trace:id`, `link:traceID` | leading zeros trimmed (`pkg/util/traceid.go:31-41`); `left_pad_trace_ids` restores them in `traceID` only | 32 characters everywhere | divergence; one spelling across every PulsusDB route |
| `serviceStats`, the singular `spanSet` | emitted (`engine.go:296-306`, `:351`) | not emitted | divergence; the trace datasource reads `spanSets` and never `serviceStats` |
| an attribute string over 2048 bytes | cut at ingest (`modules/distributor/distributor.go:677-698`, `:789-817`) | stored whole, cut at 8192 bytes in the search response | divergence; `docs/api.md` §4.2 |

### `traceql-request-parameters-against-the-reference` (issue #601 part 2) — **request parameters read against the reference's source**

| parameter | the reference | here | disposition |
|---|---|---|---|
| a search with no `start` and `end` | searches its in-memory stores | `400` | divergence: no stored-window counterpart; the trace datasource sends both |
| a search or tag window over 168 h; a metrics window over 24 h | `400` at its defaults | answered within the read budgets | divergence |
| `minDuration`/`maxDuration` | cut to whole milliseconds; a negative value wraps | exact nanoseconds; a negative value is `400` | divergence |
| tag `maxStaleValues` | an early stop after N values already seen | ignored | divergence: the early stop can under-report |
| a span past retention that storage still holds | shown until its block is deleted | not returned by a windowed read | divergence |

### `traceql-array-element-rule` (issue #493) — **a condition against a literal holds on a value of the literal's type, any element of an array; `!=` and `!~` included**

Applies to every condition against a literal, at every scope and on every route (`crates/pulsus-read/src/traces/spans/predicate.rs`, `leaf_parts`), and to the four event and link intrinsics against a literal. Every operator, `!=` and `!~` included, holds when the value is held at the literal's type, as a scalar or as an array of that type, and some element satisfies it; a missing value, another type, an empty or a mixed array matches nothing. Owner decision, 2026-10-23: "go with that reference's rule". It replaced `2026-07-16-negation-matches-missing-key` and the 2026-09-18 decision in `traceql-event-link-operand-any-match`.

**Measured on 2026-10-23** against the pinned reference image (the digest `deploy/e2e/compose.single.yaml` names), one OTLP push to each side, `GET /api/search?q=<query>&start&end&limit=50`; the answer is the root span names. One span per trace, `span.k` as named; `missing` has no `k`.

| query | the reference | here |
|---|---|---|
| `{ span.k = 1 }` | int1 one1 ints11 ints12 | the same |
| `{ span.k != 1 }`, `{ .k != 1 }` | ints12 ints23 | the same |
| `{ span.k = "a" }`, `=~ "a"` | strA strsAA strsAB | the same |
| `{ span.k != "a" }`, `!~ "a"` | str1 strsAB strsBC | the same |
| `{ event.e != 4 }` (events `[3,4]`; `4` and `5`; `4`; none) | the first two | the same |
| `{ event:name != "a" }` (events `a b`; `a`; `a a`; none) | the first, and every span with an event not named `a` | the same |
| `{ span.f > 1 }` (`f` = 1.5, `[1.5, 2.5]`) | none | both |
| `{ span.k != nil }` | every span holding `k` but empty and mixed | the same and empty |
| `{ span.kw = error }`, `!= error`, at span, event and link | none | none |

int1 = 1, one1 = `[1]`, ints11 = `[1,1]`, ints12 = `[1,2]`, ints23 = `[2,3]`, str1 = "1", strA = "a", strsAA = `["a","a"]`, strsAB = `["a","b"]`, strsBC = `["b","c"]`, empty = `[]`, mixed = `["a",1]`.

Why the reference answers so, at the pinned tag:

- The literal's type picks one typed value column, `string`, `int`, `float` or `bool` (`tempodb/encoding/vparquet4/block_traceql.go:3039-3067`), and the scan keeps only the value rows that satisfy the operator (`:3071-3101`). A span lacking the key, or holding it in another type, never reaches a predicate, under `!=` too.
- The kept rows are the value the engine sees (`:3595-3613`), and the engine evaluates the filter again over it (`pkg/traceql/engine.go:100-105`). Its array rule says `!=` and `!~` are "'not in' / 'match none': must check all elements" (`pkg/traceql/ast_execute.go:583-584`, `:621-622`), but only the elements that differ are left to check, so it answers "any element differs".
- An integer literal reads the `int` column alone, so a double never compares with it; the engine's own rule compares the two as numbers (`ast_execute.go:630-656`).

| difference | here | basis |
|---|---|---|
| an integer literal against a double, a double literal or a duration against an integer | compared as numbers, as the scalar arms already were | the reference engine's own numeric rule |
| a one-element array | compared as an array of one: the same answer under every operator | `docs/reference-defects-we-do-not-copy.md` §37 |
| `min`/`max`/`sum`/`avg()` over a span holding an array | the array is skipped | an array is not a number; the reference's value depends on order (`pkg/traceql/ast.go:901-927`, `:1084-1098`) |
| `link:spanID` against a literal; links lk_12 `…01`, `…02`, lk_1 `…01`, lk_x and lk_xy `…0abc` | `= "0000000000000001"` lk_1 lk_12; `= "0000000000000002"`, `=~ "0+2"` lk_12; `!= "0000000000000001"`, `!~ "0+1"` lk_12 lk_x lk_xy | the reference answers both `=` and the `=~` with no span, `!=` with lk_x lk_xy and `!~` with every span, links or none; it matches no link id under `=`, so its answers follow no element rule and the event intrinsics' rule is applied |

`resource.service.name` stored as anything but a string is read from the resource row, in its own type, as any resource attribute. The reference keeps a string `service.name` in a dedicated column (`tempodb/encoding/vparquet4/schema.go:394-433`) where a missing or non-string value reads as `""`; measured on the same day, it answers `{ resource.service.name = "" }` with every span whose service.name is missing, an integer, a boolean or an array, `!= nil` with the missing one too, and `{ resource.service.name = "a" }` without the span holding `["a","b"]`. Here `= ""` matches a stored empty string only, `!= nil` a stored value, and the array is read by element.

### `traceql-by-expression-key` (issue #649) — **a `by()` key over a field expression, where it differs from the reference by decision**

Applies to `GET /api/traces/v1/search` and its alias (`crates/pulsus-read/src/traces/spans/by_key.rs`). Measured 2026-10-23 against the pinned reference image over the fixture of `a_by_expression_groups_as_the_reference_does` (`crates/pulsus-read/tests/traces_query_v2_live.rs`); the parity half is the `by_expr_*` fixtures of `crates/pulsus-read/tests/traces_search_grouping_differential.rs`.

| key | here | the reference |
|---|---|---|
| an integer `/` or `%` by zero; `-` over a missing or non-number operand; an array operand in arithmetic | `{"boolValue":false}` for that span | the whole query fails, `500` (entry 38 of `docs/reference-defects-we-do-not-copy.md`) |
| an integer result outside 64 bits | `{"boolValue":false}` | wraps at 2^63 |
| integer `^` | exact, written order: `2 ^ 3` is 8; a negative exponent is a double, `2 ^ -1` is 0.5 | operands swapped: 9, and an integer always (entry 16) |
| `!` over a missing attribute | `{"boolValue":false}` | the whole query fails |
| `= nil` | `true` for every span lacking the key | `true` for some spans lacking it, not others |
| an integer literal compared with a double attribute (`by(span.f > 0)`) | compared as numbers | `false` (`traceql-array-element-rule`) |
| `span:childCount` in a key | its count | no trace (entry 34) |
| a literal-only subtree that is not arithmetic (`by(span.b && (1 > 2))`), or a float `^` of literals | rendered unfolded in the label | folded |

### `traceql-intrinsic-presence` (issue #764) — **an existence check on an intrinsic is true for every span that can hold it**

- **Route.** `GET /api/traces/v1/search` and `/api/search`, the metrics
  routes, and `q` on the tag-values routes.
- **What.** `X != nil` holds for every span on every intrinsic but the four
  event and link ones, and on `event:name` and `event:timeSinceStart` for a
  span with an event, on `link:spanID` and `link:traceID` for a span with a
  link. `X = nil` on any intrinsic is `400` on both sides' search and
  metrics routes.
- **Measured** on the pinned reference, a four-span corpus holding an empty
  name, an unset status, an empty scope, a trace with no root and an event
  with an empty name: the same spans on the search and metrics routes, and
  the same projection, for all twenty intrinsics other than
  `span:childCount`.
- **The one divergence.** `span:childCount != nil` matches every span here
  and none there (entry 34 of `docs/reference-defects-we-do-not-copy.md`).
- **Gated by.** `an_intrinsic_presence_answers_on_every_route` in
  `crates/pulsus-read/tests/traces_query_v2_live.rs`,
  `intrinsic_presence_counts_match_the_reference` in
  `crates/pulsus-read/tests/traces_metrics_filter_differential.rs`, and
  cases 43 to 62 of `crates/pulsus-read/tests/projection_cases/mod.rs`.

### `traceql-negation-of-a-filtered-condition` (issue #764) — **the reference's `!` over a condition its store filters drops every span on search and is ignored on metrics**

- **Route.** `GET /api/traces/v1/search` and `/api/search`, the metrics
  routes, and `q` on the tag-values routes.
- **What.** On a four-span corpus, `{ !(status = error) }` matches three
  spans here; the reference's search route returns none and its metrics
  count is 1, the span the operand matches. `{ !(event:name != nil) }`:
  two spans here, none and a count of 2 there. Tag values with
  `q={ !(link:spanID != nil) }` list the names of the spans without a link
  here and of the span with one there.
- **Disposition.** Not copied: entry 40 of
  `docs/reference-defects-we-do-not-copy.md`.
- **Gated by.** `an_intrinsic_presence_answers_on_every_route`, parts (b)
  and (d).
