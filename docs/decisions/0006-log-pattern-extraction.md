# ADR 0006: Log-pattern extraction (deterministic token-class templating)

> **Stale on landing placement and on the metrics token.** On a cluster every landing table is
> written through its wrapper, `<landing table><PULSUS_DIST_SUFFIX>` (`log_landing_dist` at the
> default suffix): `log_landing` and `trace_landing` keyed on `cityHash64(received_ms)`, so a log or
> trace push and the writer's resends of it reach one shard; `metric_landing` keyed on
> `cityHash64(fingerprint)`, so a metrics push's content insert is one block per shard its series
> select, its descriptor insert one more block on fingerprint `0`'s shard, and all of a series' rows sit
> on the shard every metrics table's wrapper names. A metrics push's samples, series and exemplars
> carry an `insert_deduplication_token` derived from its tenant and content when they travel alone in
> their batch, and a token minted for the batch when they share it with another push's; its
> descriptors go in an insert of their own under a minted token. Every landing insert pins
> `distributed_foreground_insert`, `insert_shard_id`, `skip_unavailable_shards`,
> `prefer_localhost_replica` and `timeout_overflow_mode`. Passages below that say a landing table has
> no wrapper, that a push is placed by the connection, or that every metrics block carries a minted
> token, are out of date. Current behaviour: `schema/schema.sql`,
> `QuerySettings::landing_insert` (`crates/pulsus-clickhouse/src/settings.rs`), `metric_landing_token`
> (`crates/pulsus-write/src/writer/push_dedup.rs`), and `docs/configuration.md`'s
> connection-spreading section.

Status: **Accepted** (2026-07-22). Since `/patterns` answers by level, a pattern is also keyed by its line's level, which this record predates; `docs/api.md` §2.6.4 is current.
Issue: [#171](https://github.com/digitalis-io/pulsusdb/issues/171)

## Context

M7-C3 ships log patterns: a "group these lines by shape" drilldown
(`GET /api/logs/v1/patterns`, [api.md §2.6](../api.md)). The design spike had to
settle three questions: how a pattern is extracted, where the extraction runs,
and how the results are stored so the read stays blazingly fast and the
aggregation stays correct across a distributed, retrying ingest path.

## Decision

**D1. Extraction is deterministic, stateless token-class templating — NOT a
drain-style online clusterer.** [`extract_template`](../../crates/pulsus-write/src/patterns.rs)
is a pure function `body -> template`: the same line always yields the same
template, on every shard/replica and across retries. Rules (frozen by golden
unit tests): examine only the first 1 KiB of the body (a longer body ends the
template in `<_>`); tokens are maximal non-whitespace runs joined by single
spaces (runs collapse — normalized, not round-trip matchable); leading/trailing
wrapper punctuation `(){}[]"',;` stays literal; a `key=value`/`key:value` core
keeps `key` + separator literal and classifies only the value; a fragment
becomes `<_>` iff it contains an ASCII digit or exceeds 64 bytes; caps of 64
tokens / 512 template bytes with truncation at a token boundary plus a trailing
`<_>`.

Rejected: a drain prefix-tree clusterer. Its per-stream mutable state makes the
template identity depend on arrival order / node / restart, so two shards emit
*different* templates for identical lines — which breaks mergeable aggregation
and idempotent re-inserts, exactly where the ingest-throughput mandate forbids
per-line surprises. The trade-off accepted is coarser clustering (a digit-free
variable word stays literal); because identity is the stored template string, a
read-time secondary merge can refine it later without touching stored rows.

**D2. Storage is a fourth Logs-family table, and the aggregate is formed in Rust
at ingest — NOT per-line rows.** Extraction is Rust and not SQL, so no view can
compute the template; per-line rows would double `log_samples` write volume.
`LogWriter::admit_batch` aggregates each request batch into
`(fingerprint, bucket_ns, template) -> count` before the block is sealed, so row
volume is ~ distinct templates per stream per 10s bucket per batch. **What
carries those rows to the table is a view** (issue #603): the aggregate lands as
one kind-2 row per `(fingerprint, bucket, template)` in `log_landing`, inside the
same block as the lines it was extracted from, and `log_patterns_mv` copies it
through — aliasing the landed `pattern_count` back to the target's `count`, and
reading the bucket floor off the landed `timestamp_ns`. The decision this revises
is the ROUTE the rows take, not where the aggregate is computed: that is still
Rust, still at admission, still before anything is sent. The
[`log_patterns`](../schemas.md) table is an `AggregatingMergeTree` with `count
SimpleAggregateFunction(sum, UInt64)`, **`ORDER BY (fingerprint, bucket_ns,
pattern)`** (bucket_ns before pattern, so a bounded time range prunes at the PK
level inside each fingerprint's key range — proven by a live `EXPLAIN
indexes=1` gate), daily partitions, and the same delete-TTL as `log_samples`.
The 10s ingest bucket is a code constant (`PATTERN_BUCKET_NS`), so the table is
checksum-gated like every other structural table. Its `_dist` wrapper is what
reads fan out over; **it is not what writes reach it** (issue #603). The writer
inserts into `log_landing` under its bare name, so a pattern row is placed on
whichever shard took the push rather than by `cityHash64(fingerprint)`, and one
fingerprint's pattern rows can sit on several shards. The `/patterns` read
tolerates that — it is a `GROUP BY` whose partial states merge at the initiator
([schemas.md §7](../schemas.md)).

**D3. Exactly-once framing.** The writer never auto-replays a block that could
have committed: a post-send retryable failure is downgraded to `InsertUncertain`
and spooled audit-only, never re-inserted. So `sum` inflation is impossible
within the writer's own machinery. A client-level re-send after a 5xx/timeout
ack no longer inflates either, when it reaches the writer that accepted the
original inside `PULSUS_INGEST_DEDUP_WINDOW`: issue #494 suppresses it before
the insert. A re-send that reaches a **different** writer process still
inflates, at `log_metrics` parity — the identical event class. Pattern counts
are therefore **exact on the clean path and on a same-writer re-send, and
best-effort-approximate under a cross-writer one** (the cited live fidelity
test builds a new `LogWriter` per admit, so its two admits are the
cross-writer case, and it cross-checks both tables inflating by the same
factor). **The patterns-flush exclusion is gone** (issue #603): patterns ride the lines'
own block, so there is no separate `log_patterns` insert left to fail on its own
and nothing to exclude from the durability ack. A push either lands its block —
lines, registration and pattern aggregates together — or lands none of it. What
remains is the fan-out residual every target of `log_landing` shares: a view that
throws while the server processes the insert leaves it unrecorded which targets
kept the block's rows ([schemas.md §4.1](../schemas.md)).

**D4. Memory bound — a fixed per-request ceiling.** The per-batch aggregation
map is charged into the reserve-before-materialize gate as
`reserve = Σ template_bound(row) + AGG_BASE_OVERHEAD (1024 B)
+ min(distinct, MAX_DISTINCT_PATTERNS_PER_BATCH) × (PATTERN_ROW_OVERHEAD (256 B)
+ LOG_LANDING_ROW_SLOT_BYTES)`. The last term is issue #603's: the queue now
holds a landing row per capped pattern rather than a `LogPatternRow`, so both the
expression and the fixed ceiling it derives are larger than the figure this
record first carried — `LOG_LANDING_ROW_SLOT_BYTES` is `size_of::<LogLandingRow>()`,
read from the type rather than written down, so the ceiling follows the row.
A hard cap of `MAX_DISTINCT_PATTERNS_PER_BATCH = 10_000` still makes the
aggregation buffer a **fixed ceiling**, independent of any hashbrown modeling: at the cap, a row whose template is not already present is dropped
from pattern accounting only (the log line is untouched), counted in
`patterns_dropped_total`, in deterministic parse order — an under-count folded
into D3's approximate semantics. A dealloc-aware live-peak allocator gate asserts
the measured aggregation peak never exceeds the charged reservation.

**D5. Read shape.** Stage-1 fingerprint resolution (selector only — line filters
are rejected, the bodies are gone), then ONE pushed-down aggregate over
`log_patterns` with no hydration: `fingerprint IN` engages the PK prefix, daily
partitions prune the window, and the aggregation + top-1000 + `step`-rebucketing
all execute in ClickHouse. `step` is floored to the 10s bucket; the
`(end-start)/step` grid is capped at 11,000. The response is the Loki-interop
envelope, ordered total-count desc then pattern asc (a PulsusDB determinism pin).

**Kill-switch.** `PULSUS_LOG_PATTERNS` (default `true`): disabled ⇒ zero
extraction and zero `log_patterns` appends; the read endpoint stays mounted and
serves empty data.

## Consequences

- Counts are mergeable and idempotent under the writer's own retries;
  client-level re-sends are documented best-effort-approximate at `log_metrics`
  parity, not silent corruption.
- Clustering is coarser than a drain clusterer, deliberately, in exchange for
  distributed-correct identity that a read-time merge can later refine.
- The write path pays a bounded, reservation-gated ≈ 2.44 MiB aggregation
  ceiling per in-flight request; a pathological >10k-distinct-template request
  is a bounded under-count, never an OOM.
