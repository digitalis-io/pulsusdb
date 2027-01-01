//! The byte-charge model: how many bytes an aggregation is allowed to
//! retain, and how each retained structure is priced.
//!
//! Pure arithmetic over sizes — the `MAX_*` admission caps, [`AggCaps`],
//! the allocator size-class model ([`alloc_block_bytes`],
//! [`grown_alloc_bytes`]), the per-structure pricing helpers
//! ([`group_entry_bytes`], [`map_entry_bytes`], [`label_set_bytes`],
//! [`rendered_labels_json_len`]) and the charge/discharge pairs the
//! stateful aggregators call before they allocate.
//!
//! **Two disciplines govern every seam priced here, and a new cap owes
//! both** — see docs/architecture.md §5.6. *Charge before you allocate:*
//! no allocation whose size a caller can influence happens before it is
//! charged against a budget that can refuse it. *Rule out meaning before
//! you refuse for resources:* a rejection the system can determine
//! WITHOUT allocating must be evaluated before any reservation that
//! could refuse first, or the client is told the wrong thing about their
//! own request. §5.6 carries the (P)/(A) classifying test that makes the
//! second one applicable rather than aspirational.
//!
//! **Units (issue #312).** Every cap here is denominated in RETAINED
//! bytes — the heap a structure occupies, priced through
//! [`alloc_block_bytes`] — while the guarantee a streams client can
//! observe reaches them as WIRE bytes (`stats.bytes`), and the ratio is
//! about two because [`alloc_block_bytes`] doubles, so
//! [`MAX_STREAMS_RESULT_BYTES`] = 1 GiB retained is a ~512 MiB wire
//! ceiling and issue #312's "response bytes" wording and this constant
//! are both correct in their own units.

use super::error::{ReadError, TooBroadReason};
use pulsus_logql::RangeAggOp;
use std::borrow::Cow;
use std::collections::HashMap;

use super::agg::{InstantSeries, LabelSet, VectorAccum};
use super::client_agg::{BucketAcc, MutGroup, WinSample};
use super::exec::{MatrixSeries, QueryResult};
use super::fold::KSel;

/// The exact-quantile retention cap: `quantile_over_time` is the one
/// reducer whose state grows with surviving rows (every value is kept
/// for the interpolation sort) rather than with `buckets x series`.
/// Past this many retained values (~32 MB of f64) the query aborts as
/// `QueryTooBroad(QuantileValues)` — complete-or-error, never OOM
/// (review round 1, finding 1's quantile bound).
pub const MAX_QUANTILE_VALUES: u64 = 4_000_000;

/// The `rate_counter` retention cap (M8-LQ3, code review rounds 2/3):
/// like `quantile_over_time`, the reset walk is order-dependent, so every
/// unwrapped `(ts, value)` sample is retained per bucket until `finish`.
/// A dense range query retains one point per scanned sample, growing the
/// combined per-bucket vectors without bound. Past this many retained
/// points the query aborts as `QueryTooBroad(CounterValues)` —
/// complete-or-error, never OOM and never a silently truncated increase.
/// Bounds only the retained points; the reset-aware rate value is
/// unchanged below the cap. Same ceiling as [`MAX_QUANTILE_VALUES`] (the
/// shared "reducer state grows with surviving rows" class).
///
/// The `push_rows` charge (`counter_values += 1`) is a TRUE bound on the
/// combined retention: [`bucket_of`] maps each scanned row to exactly one
/// step bucket and `push_rows` performs exactly one `Counter` push per
/// charged row — overlapping range windows (`step < range`) do NOT
/// re-retain a sample, since the raw scan delivers each stored sample
/// once and the buckets partition it. So `Σ retained points ==
/// counter_values` (pinned by
/// `rate_counter_cap_bounds_total_retained_points_across_overlapping_buckets`).
pub const MAX_COUNTER_VALUES: u64 = 4_000_000;

/// The reference's `querier.max-query-series` (grafana/loki v3.7.4,
/// `pkg/validation/limits.go:373`, default 500): the number of distinct
/// series a metric query may **RETURN**.
///
/// Enforced on the **FINAL result of the whole expression**
/// (`pkg/logql/engine.go:538` instant / first step, `:588` distinct
/// series accumulated across steps; frontend duplicate at
/// `pkg/querier/queryrange/limits.go:518`) — **never** on scanned groups,
/// inner-aggregation groups or binary operands — **that is the LIMIT's
/// documented meaning, and it is what PulsusDB implements.**
///
/// **What the reference actually does, captured at 501 groups** (the
/// `b15_wide_aggregation.test` capture, boundary confirmed at 499 / 500 /
/// 501): it serves `sum`, `count`, `min`, `max`, `avg`,
/// `sum by (<low-cardinality>)` and `sum(sum by (id) (...))`, and it
/// REJECTS `topk(k)`, `bottomk(k)`, `stddev`, `stdvar`, `sort`,
/// `sum by (id)`, the bare leaf and `sum(topk(600, ...))` — the last of
/// these even though its result is one series. The split is
/// SHARDABILITY, not result size: the reference's frontend rewrites the
/// associative aggregations into per-shard sub-queries so the wide inner
/// vector never materialises, while the others materialise it and trip
/// the cap on that intermediate. PulsusDB applies the limit to the final
/// result only and therefore SERVES the non-shardable ones — an
/// over-acceptance registered as ledger entry `#236 (f)`, in the
/// direction that matters: PulsusDB rejects nothing the reference
/// serves. Exactly 500 served; 501 refused untagged, cut to 500 if tagged.
///
/// **Read by [`result_series_breach`] and by nothing else** (issue #236's
/// normative property; the reader moved there from `ensure_result_series`
/// in issue #277, which needs the breach as a VALUE on the per-variant
/// skip path rather than as an error it would have to destructure).
/// Applying it to an intermediate would reject on a *proxy* rather than
/// on the resource consumed: an outer `sum` over an inner `sum by (id)`
/// collapses 501+ inner groups to ONE final series, which the reference
/// serves. Intermediate aggregation state is bounded by BYTES
/// ([`MAX_CLIENT_AGG_GROUP_BYTES`]) and POINTS
/// ([`MAX_METRIC_RESULT_POINTS`]) — and by nothing else.
pub const MAX_QUERY_SERIES: u64 = 500;

/// `Some(cap)` when `result` breaches [`MAX_QUERY_SERIES`], `None`
/// otherwise — **the single reader of that constant** (issue #236's
/// normative property, moved here intact by issue #277).
///
/// Counts TOP-LEVEL series: one per `Vector`/`VectorHist` sample and one
/// per `Matrix`/`MatrixHist` series (the reference counts distinct series,
/// not points — `engine.go:588` accumulates a set across steps, and a
/// PulsusDB matrix already holds one entry per distinct series). `Streams`
/// is a log query (bounded by `max_entries_limit_per_query` instead),
/// and `Scalar`/`String` carry no series, so all three pass.
///
/// `> cap` is the reference's own test (`engine.go:538`), so exactly 500
/// is served. Issue #277 applies the SAME `>` on the per-variant path, at
/// instant and at range alike — see
/// [`variants`](super::variants)'s skip-and-warn body and ledger entry
/// `(d)` for why the reference's own range path stops one earlier.
///
/// Returning the breach as a value rather than an error is what lets the
/// variants path skip-and-warn without destructuring a [`ReadError`].
pub fn result_series_breach(result: &QueryResult) -> Option<u64> {
    let series = match result {
        QueryResult::Vector(v) => v.len() as u64,
        QueryResult::Matrix(m) => m.len() as u64,
        QueryResult::VectorHist(v) => v.len() as u64,
        QueryResult::MatrixHist(m) => m.len() as u64,
        QueryResult::Streams { .. }
        | QueryResult::Scalar(_)
        | QueryResult::String(_)
        | QueryResult::Exact(_) => {
            return None;
        }
    };
    if series > MAX_QUERY_SERIES {
        Some(MAX_QUERY_SERIES)
    } else {
        None
    }
}

/// The untagged refusal of a **final** result over [`MAX_QUERY_SERIES`]:
/// [`result_series_breach`] as an error. The engine calls `cap_result_series`.
///
/// `pub` so the conformance runner (`tests/logqltest/runner.rs`) applies
/// the identical gate on its own `Expr::Metric` arm and corpus
/// `eval_fail` cases can pin the reference's body. Exporting the FUNCTIONS
/// keeps [`MAX_QUERY_SERIES`] read in exactly one place.
pub fn ensure_result_series(result: &QueryResult) -> Result<(), ReadError> {
    match result_series_breach(result) {
        Some(cap) => Err(ReadError::QueryTooBroad(TooBroadReason::MetricSeries {
            cap,
        })),
        None => Ok(()),
    }
}

/// Every per-query retention cap in ONE place (issue #221), so the
/// `variants(...)` fan-out path can divide them all at a single auditable
/// point. [`AggCaps::DEFAULT`] is today's six constants verbatim;
/// [`AggCaps::divided`] is what a variants query hands each of its `n`
/// sub-states, so the SUM over sub-states is exactly `DEFAULT` for every
/// field and the query's total retention bound is INDEPENDENT of the
/// variant count. Both aggregation states carry one `caps: AggCaps` field
/// in place of the former `group_bytes_cap`/`retention_cap` fields and
/// inline constant reads — the single-extractor path constructs with
/// `DEFAULT`, so its behaviour and every error value are byte-identical.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AggCaps {
    pub group_bytes: u64,
    pub retention_points: u64,
    pub quantile_values: u64,
    pub counter_values: u64,
    pub collision_members: u64,
    pub collision_bytes: u64,
    /// Issue #236: fixed-width RESULT point-slots — emitted grid points
    /// and the fold's dense per-group slots — an ADMISSION counter, see
    /// [`charge_result_points`].
    pub result_points: u64,
}

impl AggCaps {
    pub(crate) const DEFAULT: AggCaps = AggCaps {
        group_bytes: MAX_CLIENT_AGG_GROUP_BYTES,
        retention_points: MAX_RETAINED_WINDOW_POINTS,
        quantile_values: MAX_QUANTILE_VALUES,
        counter_values: MAX_COUNTER_VALUES,
        collision_members: MAX_TS_COLLISION_GROUP,
        collision_bytes: MAX_TS_COLLISION_GROUP_BYTES,
        result_points: MAX_METRIC_RESULT_POINTS,
    };

    /// The per-sub-state caps for a `variants(...)` query with that many
    /// sub-states. PLAIN integer division — a `max(1)` floor would break
    /// the sum property and let the emitted-points term scale with N; the
    /// derived backstop [`super::plan::MAX_VARIANT_SUB_STATES`] (`==
    /// min_field()`) is what keeps every divided field ≥ 1. `sub_states` is in
    /// `1..=MAX_VARIANT_SUB_STATES` at every call site.
    pub(crate) fn divided(self, sub_states: u64) -> AggCaps {
        AggCaps {
            group_bytes: self.group_bytes / sub_states,
            retention_points: self.retention_points / sub_states,
            quantile_values: self.quantile_values / sub_states,
            counter_values: self.counter_values / sub_states,
            collision_members: self.collision_members / sub_states,
            collision_bytes: self.collision_bytes / sub_states,
            result_points: self.result_points / sub_states,
        }
    }

    /// The smallest field — the point past which `divided(n)` would floor
    /// a cap to 0. [`super::plan::MAX_VARIANT_SUB_STATES`] is DERIVED from
    /// this (not chosen), so it moves with the caps.
    pub(crate) const fn min_field(self) -> u64 {
        let mut min = self.group_bytes;
        if self.retention_points < min {
            min = self.retention_points;
        }
        if self.quantile_values < min {
            min = self.quantile_values;
        }
        if self.counter_values < min {
            min = self.counter_values;
        }
        if self.collision_members < min {
            min = self.collision_members;
        }
        if self.collision_bytes < min {
            min = self.collision_bytes;
        }
        if self.result_points < min {
            min = self.result_points;
        }
        min
    }
}

/// Cap on the transient full-body buffer that ranks one consecutive
/// same-`(fingerprint, timestamp_ns)` collision group (issue #227). A
/// same-nanosecond, same-stream run larger than this is
/// pathological/adversarial, never real data; exceeding it is a clean
/// `QueryTooBroad(TsCollisionGroup)`, never an OOM. A documented constant
/// (the `DEFAULT_NARROW_ABOVE_STREAMS` precedent).
pub const MAX_TS_COLLISION_GROUP: u64 = 10_000;

/// Byte ceiling on the staged same-`(fingerprint, timestamp_ns)` collision
/// group (issue #227 review rounds 3 + 4, finding 1).
///
/// The member-COUNT cap alone is not a memory bound: 10 000 multi-megabyte
/// members are terabytes of RAM while staying inside the byte-scan budget.
///
/// > **Bound proof (re-derived for EVERY reducer class, round 4).**
/// > 1. [`RangeSlideState::stage_member`] is the ONLY place a per-member
/// >    allocation is pushed into `coll` — no reducer class has another
/// >    path, and it is called exactly once per surviving row.
/// > 2. It charges [`RangeSlideState::member_stage_bytes`] BEFORE allocating.
/// >    That figure is an UPPER BOUND covering **every** per-member
/// >    allocation: the body clone (class C + first/last), the rendered
/// >    label JSON — sized EXACTLY by [`rendered_labels_json_len`], so the
/// >    `\u00xx` six-for-one escape expansion is charged — and the cloned
/// >    `LabelSet` with each of its owned strings (any label-mutating
/// >    pipeline; charged for ALL classes, including the integer class A that
/// >    stages no body), each through [`alloc_block_bytes`] /
/// >    [`grown_alloc_bytes`] so container growth and the allocator's
/// >    size-class rounding (round 7) are covered. Classes that allocate
/// >    nothing extra charge only the `CollMember` slot.
/// > 3. The staging is refused unless
/// >    `coll_bytes + charge <= MAX_TS_COLLISION_GROUP_BYTES`, so the
/// >    breaching allocation is never performed; on success `coll_bytes`
/// >    grows by exactly the charge.
/// > 4. `flush_collision` empties `coll` and resets `coll_bytes` together at
/// >    every `(fingerprint, timestamp_ns)` boundary, so exactly one group is
/// >    staged at a time and the counter can neither leak nor double-count
/// >    across groups (including when a group straddles a fetch chunk: the
/// >    straddling group is simply never flushed between chunks, so its
/// >    charge accumulates continuously in the same counter).
/// >
/// > Therefore `actual staged heap bytes <= coll_bytes <=
/// > MAX_TS_COLLISION_GROUP_BYTES` **at all times, for every reducer class,
/// > any body/label size and any density**. A breach is a clean
/// > `TsCollisionGroup` error — never a truncated group, so the `tie_rank`
/// > order is never silently partial.
/// >
/// > **What survives a flush.** `Vec::clear` DROPS every element (bodies,
/// > rendered JSON and cloned label sets are freed) but keeps `coll`'s own
/// > element buffer. That spare capacity is bounded by the largest group
/// > ever staged, whose slot charge (`VEC_GROWTH_FACTOR ×
/// > size_of::<CollMember>()` per member) was itself inside the cap — so
/// > the residual buffer is `<= MAX_TS_COLLISION_GROUP_BYTES` too, and no
/// > content bytes survive.
///
/// 8 MiB staged for one nanosecond in one stream is far beyond real data
/// (real groups are size 1), so nothing servable is rejected.
pub const MAX_TS_COLLISION_GROUP_BYTES: u64 = 8 * 1024 * 1024;

/// The floor one owned heap allocation costs however short its payload is:
/// `RawVec`'s `min_non_zero_cap` is 8 for byte-sized elements, every
/// mainstream allocator has a smallest size class / minimum chunk of ≤ 32
/// bytes, and glibc's minimum chunk is exactly 32 (issue #227 review
/// round 5, finding 1). The floor keeps [`alloc_block_bytes`] a bound
/// independent of whichever `ToString`/`clone` capacity specialization the
/// standard library happens to use.
pub(in crate::logql) const MIN_ALLOC_BYTES: u64 = 32;

/// A conservative, provable UPPER BOUND on the heap block a real allocator
/// RETAINS for one **exactly reserved** allocation of `content` payload
/// bytes (`String::clone`, `str::to_owned`, `collect` from a `TrustedLen`
/// iterator — all reserve exactly the final length in ONE allocation).
///
/// Issue #227 review round 7, finding 2: charging the request size itself
/// (`content.max(32)`) was NOT an upper bound — allocators round a request
/// up to a size class, so a 33-byte string can retain a 48- or 64-byte
/// block and adversarial label strings undercounted staging and
/// query-lifetime group memory by a constant factor. The model here is a
/// documented over-approximation, `2·content` floored at
/// [`MIN_ALLOC_BYTES`], NOT any specific allocator's class table. Why
/// `2·content` dominates every mainstream allocator's retained block
/// (header/metadata included) for a `content`-byte request:
///
/// - **Size-class allocators with out-of-band metadata** (jemalloc,
///   mimalloc, tcmalloc, snmalloc): no mainstream class grid is coarser
///   than powers of two, so `class(n) ≤ next_pow2(n) ≤ 2n` for every
///   `n ≥ 1`, and the smallest classes sit under the 32-byte floor.
/// - **Inline-header, 16-byte-binned allocators** (glibc malloc): chunk =
///   `align16(n + 8)` with a 32-byte minimum — `≤ n + 23 ≤ 2n` for
///   `n ≥ 23`, and `≤ 32` (the floor) for `n ≤ 23`.
/// - **Page-rounded huge allocations** (mmap past the ~128 KiB
///   threshold): `n + header + 4 KiB page slack ≤ 2n` at those sizes.
///
/// Over-charging is the safe direction (a breach is a clean 422, never an
/// OOM); the factor halves no real workload's headroom — the caps'
/// margins are orders of magnitude above real label/body sizes.
pub(crate) const fn alloc_block_bytes(content: u64) -> u64 {
    // `const`-compatible spelling of `content.saturating_mul(2)
    // .max(MIN_ALLOC_BYTES)` (`Ord::max` is not const): needed so
    // [`MAX_FEEDER_SCRATCH_BYTES`] derives from the SAME rounding model at
    // compile time (issue #244) — one scheme, no const twin to drift.
    let doubled = content.saturating_mul(2);
    if doubled > MIN_ALLOC_BYTES {
        doubled
    } else {
        MIN_ALLOC_BYTES
    }
}

/// An upper bound on the heap bytes a **geometrically grown** buffer of
/// `content` final payload bytes occupies at its peak, allocator rounding
/// included. `RawVec::grow_amortized` sets `cap = max(2·cap_old,
/// required)`, and `cap_old < required <= content` at the last growth, so
/// at the realloc peak two blocks are live: the new buffer (request
/// `≤ 2·content`, retained `≤ alloc_block_bytes(2·content) ≤
/// 2·alloc_block_bytes(content)`) and the old buffer (request
/// `< content`, retained `≤ alloc_block_bytes(content)`) — `3·
/// alloc_block_bytes(content)` dominates the sum for every input (review
/// round 7, finding 2: the previous `3·content` covered the request
/// bytes but not the allocator's per-block rounding).
pub(crate) fn grown_alloc_bytes(content: u64) -> u64 {
    alloc_block_bytes(content).saturating_mul(3)
}

/// The exact number of bytes [`push_json_string`] appends for `s` — the two
/// quotes plus the escaped body — computed WITHOUT allocating so the
/// collision-group charge can size the rendered JSON *before* it is built
/// (issue #227 review round 5, finding 1: charging the content once
/// under-counted the `\u00xx` six-for-one expansion of a C0 control byte).
/// [`rendered_labels_json_len_matches_the_renderer_byte_for_byte`] pins this
/// against the renderer itself, so the two cannot drift.
fn json_string_len(text: &str) -> u64 {
    let mut bytes: u64 = 2; // the enclosing quotes
    for character in text.chars() {
        bytes = bytes.saturating_add(match character {
            '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0C}' => 2,
            c if (c as u32) < 0x20 => 6, // `\u00xx`
            c => c.len_utf8() as u64,
        });
    }
    bytes
}

/// The exact byte length [`render_labels_json_sorted`] will produce for
/// `sorted_labels` (`{"k":"v",...}`), computed without allocating.
pub(in crate::logql) fn rendered_labels_json_len(
    sorted_labels: &[(Cow<'_, str>, Cow<'_, str>)],
) -> u64 {
    let mut bytes: u64 = 2; // `{` and `}`
    for (i, (key, value)) in sorted_labels.iter().enumerate() {
        if i > 0 {
            bytes = bytes.saturating_add(1); // `,`
        }
        bytes = bytes
            .saturating_add(json_string_len(key))
            .saturating_add(1) // `:`
            .saturating_add(json_string_len(value));
    }
    bytes
}

/// The sliding-window **concurrent** retained-point cap (issue #227):
/// charge-on-load / discharge-on-evict across every retained window entry
/// (non-mutating deque + mutating cells). The invariant `retained ≤ cap`
/// holds at all times, so process memory is bounded to ≈ `cap × entry
/// width` regardless of `[range]`/step/density — the charge is per-load, so
/// it trips as the FIRST oversized window fills, DURING the scan, before
/// RSS grows. Generalizes the instant path's per-reducer
/// [`MAX_QUANTILE_VALUES`]/[`MAX_COUNTER_VALUES`] total-retention proofs
/// into one concurrent invariant. Same 4M magnitude, set generously so
/// nothing Loki reliably serves is rejected (see the cap-generosity corpus
/// case).
///
/// **Unit and byte relationship.** One point is one [`WinSample`]. Actual
/// process bytes are `retained × size_of::<WinSample>()` scaled by the
/// container's allocator growth slack (a `VecDeque`/`Vec` holds up to ~2×
/// its length, plus the old buffer during a realloc) — i.e. `O(cap)`, with
/// no axis that scales with `[range]`, step, cardinality or density. Any
/// per-emit scratch a reducer needs on top of the window is charged
/// per-sample up front by [`retention_points_per_sample`], so it is inside
/// the same bound.
pub const MAX_RETAINED_WINDOW_POINTS: u64 = 4_000_000;

/// **The one retention gate.** Every sliding-path allocation that scales
/// with scanned data is sized in retention POINTS, checked against the cap,
/// and accounted HERE — *before* the allocation is performed (issue #227
/// review round 5, finding 2: the charge sites used to be scattered, and
/// three of them charged AFTER inserting, so the breaching allocation was
/// made before the cap could refuse it). Every caller on the sliding path
/// funnels through this function and [`discharge_retention`], so the
/// "size → check the cap → allocate" rule has exactly one implementation.
///
/// `saturating_add` cannot mask a breach: saturation only ever makes the
/// sum LARGER, so the comparison still rejects.
pub(in crate::logql) fn charge_retention(
    retained: &mut u64,
    points: u64,
    cap: u64,
) -> Result<(), ReadError> {
    let next = retained.saturating_add(points);
    if next > cap {
        return Err(ReadError::QueryTooBroad(TooBroadReason::MetricRetention {
            count: next,
            cap,
        }));
    }
    *retained = next;
    Ok(())
}

/// Releases a charge made by [`charge_retention`], called as the charged
/// memory is freed (eviction, series close, cell consumption). Saturating
/// for panic-proofing only — the charge/discharge pairing is exact, which
/// `finish`'s `retained == 0` post-condition asserts.
pub(in crate::logql) fn discharge_retention(retained: &mut u64, points: u64) {
    *retained = retained.saturating_sub(points);
}

/// Retention points charged per retained sample, in [`WinSample`] units.
///
/// Most reducers re-reduce over a BORROW of the live window and allocate
/// nothing per emit, so one retained sample costs exactly one point.
/// `quantile_over_time` is the sole exception: its reduction must SORT the
/// values, and it cannot sort the window itself (the deque's ascending-`ts`
/// order is what eviction depends on), so it materializes a `Vec<f64>` copy
/// of the LIVE window at every grid point.
///
/// That copy is charged up front, at load, rather than at the emit that
/// makes it — which is what keeps the rule "the cap approves an allocation
/// before it happens" true for a copy taken deep inside a non-fallible
/// reduce. **Bound:** the copy is `8 × W` bytes for a live window of `W`
/// samples (`collect` from a `TrustedLen` iterator reserves exactly `W`),
/// while the extra point charges `size_of::<WinSample>()` = 32 bytes per
/// sample — 4× headroom, so the charge dominates the copy for every window
/// size and every allocator slack.
pub(in crate::logql) fn retention_points_per_sample(op: RangeAggOp) -> u64 {
    match op {
        RangeAggOp::QuantileOverTime => 2,
        _ => 1,
    }
}

/// The **query-lifetime** byte cap on the label-mutating client-aggregation
/// path's distinct output-group state (issue #227 review round 6): each
/// first-seen group MOVES its rendered JSON key and cloned final `LabelSet`
/// into the group map, where they live until finish — bytes charged against
/// NEITHER the collision-group cap (whose counter resets when the group
/// flushes) nor the retention cap (denominated in fixed-width points). The
/// group COUNT used to be bounded too, but multi-MiB extracted label sets
/// were a real memory hazard at any count; this cap bounds their BYTES,
/// charged through [`charge_group_bytes`] BEFORE the insertion that
/// retains each entry and released as finish consumes it.
///
/// **Since issue #236 this is the ONLY bound on the group axis.** The
/// mid-scan group-count cap is deleted (it rejected queries the reference
/// serves — see [`MAX_QUERY_SERIES`]), so every row of the table below
/// that used to lean on a count now leans on bytes or on the grid.
/// Raised 64 MiB → 256 MiB with that deletion (owner ruling O1): the
/// count cap used to keep the group axis small, and the byte cap now
/// carries the whole load.
///
/// **The query-lifetime container audit** (round 6 — earlier sweeps covered
/// the per-sample/per-window dimension; this is the per-QUERY one). Every
/// container that lives for the whole evaluation, and what bounds its bytes:
///
/// | container | bytes bounded by |
/// |---|---|
/// | `RangeSlideState::groups` keys + `MutGroup::labels` | **charged here** (before insertion; released as `finish_in_place` consumes each entry) |
/// | `ClientAggState::label_groups` keys + `LabelSet`s | **charged here** (same helpers, same discipline) |
/// | `MutGroup::int_cells`/`pt_cells`, `FpSlide::win`, `BucketAcc` retention | [`MAX_RETAINED_WINDOW_POINTS`] / [`MAX_QUANTILE_VALUES`] / [`MAX_COUNTER_VALUES`], charge-before-insert |
/// | `base_labels` / `hashes` (both states) | built once from the stage-2 hydration read, which is scan-budget-capped (`max_bytes_to_read`) and holds the streams `resolve_streams` kept (issue #1025); never grown per row |
/// | `ClientAggState::fp_groups` (non-mutating instant) | **charged here** since issue #236 P1 ([`FP_GROUP_SLOT`]), inside the existing `contains_key` probe — before #236 this arm was count-gated only and its bytes were never charged |
/// | non-mutating output labels (`FpSlide::labels`, `series_out`) | **charged here** since issue #236 P2 ([`SERIES_OUT_SLOT`]), before the `labels` clone; discharged at the slider's no-points drop or as `finish_in_place` releases the vector |
/// | emitted points (`FpSlide::points`, `series_out`, fan-out `points`) | fixed-width `(i64, f64)`, charged against [`MAX_METRIC_RESULT_POINTS`] — the former `series × grid` product leaned on the deleted count cap |
/// | `present_cover` / `present` | grid-sized (≤ [`MAX_CLIENT_AGG_BUCKETS`] + 2 entries) |
/// | `absent_labels` | cloned from the parsed query text — bounded by request size |
/// | `coll` staging | NOT query-lifetime: one group at a time, ≤ [`MAX_TS_COLLISION_GROUP_BYTES`] |
/// | `approx_topk` sketch + retention (`cms::CountMinSketch`, `cms::Retention`) | compile-time constants — the 13-row table on `approx_topk_instant`, peak ≤ 7 360 882 B, no input-scaled term (issue #221) |
/// | variants: `VariantArena::{pipelines,slot}` + `VariantsAggState::{subs,sub_charged}` buffers | **charged** as ONE [`variant_driver_buffer_bytes`] term before the first is allocated (N ≥ 2) |
/// | variants: each arena entry (a distinct non-empty unwrap tail) | **charged** ([`variant_pipeline_entry_bytes`]) before `extended_with`; the regex PROGRAMS are `Arc`-shared, only cache pools are new |
/// | variants: each extra sub-state's boxed slot / `base_labels`(+`hashes`) snapshot (C table share + H payload) / range `absent_labels` clone / absent `present_cover` | **charged** ([`variant_state_bytes`]) before construction; sub-state 0 charges 0 (a 1-variant query is admitted exactly when the plain query is) |
/// | variants: `MetricNode::Variants::variants` vec + each `VariantSpec`'s tail/absent/grouping clones (incl. the CREATED `by (__variant__)` grouping and the pushed-into `Grouping::labels` realloc) | **charged at PLAN time** ([`variant_spec_bytes`] + the spec-vector buffer) into the SAME counter the arena continues (`spec_bytes`) — one budget, never two |
/// | variants: per-sub-state growing state (`groups`/retention/collision/quantile/counter) | [`AggCaps::divided`]`(n)` — the per-field SUM over sub-states is exactly the single-query bound above |
/// | post-aggregation selection/grouping keys (`select_k_*`/`group_*`'s `HashMap<LabelSet, _>` owned `group_key` copies) | **charged against [`super::post_agg::MAX_POST_AGG_BYTES`]**, not this cap: `apply_vector_aggs_capped` measures the stage input and `Ledger::acquire`s BEFORE converting or grouping (`post_agg.rs:3093-3136`), so a refused chain builds no map; the four maps are `select_k_range`/`select_k_instant`/`group_range`/`group_instant` (`post_agg.rs:820`/`:871`/`:1064`/`:1122`). Measured-and-margined, not a worst-case proof — see that constant's own doc (`post_agg.rs:1357-1362`). `approx_topk` is exempt structurally (`grouping == None` ⇒ a single empty key). **Gate:** `a_flat_or_accumulation_is_refused_rather_than_grown` (`crates/pulsus-read/tests/logql_post_agg_witness.rs`) drives the widest composed operand this cap has to refuse and asserts the refusal happens DURING accumulation, not after it |
/// | the SQL-pushdown instant path's re-grouping map + its output `Vec<InstantSeries>` (issue #249) | **charged** ([`group_entry_bytes`] with [`PUSHDOWN_INSTANT_SLOT`]) before the map retains a group, against THIS cap — the same counter and the same named 422 the client paths use, so a query's refusal surface does not depend on how it routed |
/// | the SQL-aggregated RANGE path's `by_fp` bucket map + its `Vec<RangeSeries>` (issue #257) | **REMOVED, not bounded** (issue #241): `run_metric_inner`'s `client.is_none() && step_ns.is_some()` arm was structurally unreachable — `metric_plan` forces `client = Some(..)` for every `QuerySpec::Range` (`plan.rs`, the `|| is_range` disjunct) — so it is refused as an internal error instead of charged. Recorded as a row so a later reader finds the disposition rather than re-deriving it as an uncharged container |
///
/// **Value: 256 MiB, raised from 64 MiB by issue #236 (owner ruling O1).**
/// With the group-COUNT cap deleted this became the only bound on the
/// group axis, so it had to admit the high-cardinality shapes #236 exists
/// to serve. At the stated 6-pair label model that is ≈ 80 321 admitted
/// groups — 3.4× the pre-#236 figure and comfortably above the issue's
/// reported 20 505-group probe shape. The residual, stated rather than
/// hidden: above ≈ 80 321 groups PulsusDB still refuses where the
/// reference serves. That is a bounded divergence, not a fix — the real
/// fix is a step-ordered evaluator (#250). O2 (1 GiB) was rejected
/// because per-query ceilings do not compose across concurrent queries;
/// O4 (operator-configurable) routes to #25.
///
/// **Issue #374's write-time label bounds DO NOT REACH the query-time
/// label set** — recorded here, beside the caps that do bound it, because
/// it was an open question in both directions and the answer is *no*.
/// `MAX_LABEL_NAMES_PER_STREAM` / `MAX_LABEL_NAME_BYTES` /
/// `MAX_LABEL_VALUE_BYTES`
/// (`crates/pulsus-write/src/protocols/log_label_limits.rs:206`, `:213`,
/// `:220`) are charged on a pushed stream's labels at ingest. That
/// module's own *"What these bounds do not cover: a stored label can
/// exceed them"* section (`:130` onwards) states that a STORED, indexed
/// label can already exceed all three on the OTLP path; and a query-time
/// label set additionally comes from pipeline extraction (`| json`,
/// `| logfmt`, `| pattern`, `line_format`/`label_format`) and from
/// `label_replace`, none of which those bounds ever see. So the query
/// path's label bytes are bounded by the caps in this module and by
/// nothing upstream of them.
pub const MAX_CLIENT_AGG_GROUP_BYTES: u64 = 256 * 1024 * 1024;

/// The cap on emitted points, fold cells and fold slots — one counter
/// each, charged before allocation (issue #236).
///
/// DERIVED, not chosen: a result the reference will serve carries at most
/// [`MAX_QUERY_SERIES`] series, and each holds at most
/// [`MAX_ADMITTED_GRID_POINTS`] points, so every counter's provable
/// maximum for a servable result is `500 × 22 002 = 11 001 000`. The
/// shipped value is the next round figure above it, so no servable result
/// is ever refused by this cap.
///
/// It replaces the structural `series × grid` product that the deleted
/// group-count cap used to supply. Unlike that product it does not reject
/// on a group COUNT, so a wide scan collapsing to a narrow result passes
/// it untouched.
pub const MAX_METRIC_RESULT_POINTS: u64 = 12_000_000;

/// **The one group-byte gate FUNCTION — N counters** (round 6; the
/// counter count made explicit by issue #260): every query-lifetime
/// group-map insertion is sized by [`group_entry_bytes`], checked against
/// the cap, and accounted HERE — *before* the insertion that retains the
/// entry, so the map never holds a refused group. `saturating_add` cannot
/// mask a breach (saturation only grows the sum).
///
/// "One gate" is a statement about the FUNCTION, never about the counter:
/// a leaf can hold [`LEAF_COUNTERS`]`.group_bytes` independent counters
/// against this cap at once, so the bytes the cap proves are the SUM over
/// them — see the [`CounterPlurality`] table and
/// [`MAX_LEAF_RETAINED_BYTES`].
pub(in crate::logql) fn charge_group_bytes(
    charged: &mut u64,
    bytes: u64,
    cap: u64,
) -> Result<(), ReadError> {
    let next = charged.saturating_add(bytes);
    if next > cap {
        return Err(ReadError::QueryTooBroad(
            TooBroadReason::MetricGroupLabelBytes { bytes: next, cap },
        ));
    }
    *charged = next;
    Ok(())
}

/// **The one result-point gate FUNCTION — N counters** (issue #236; the
/// counter count made explicit by issue #260): every fixed-width point
/// slot a metric evaluation will RETAIN is reserved here, against
/// [`MAX_METRIC_RESULT_POINTS`], *before* the allocation that holds it.
/// A leaf holds [`LEAF_COUNTERS`]`.result_points` of them at once, at
/// DIFFERENT slot widths ([`RESULT_POINT_SLOT_BYTES`]) — see
/// [`MAX_LEAF_RETAINED_BYTES`].
///
/// An ADMISSION counter, not a concurrent-retention one — there is no
/// discharge, because the slots it reserves hold the RESULT and live
/// until the result is returned. `charge_retention`'s counters return to
/// zero at finish; this one asserts a charge IDENTITY instead (the tests
/// pin `charged == series x (kmax + 1)`).
///
/// **Charged `O(1)` per output series and per fold group, never per
/// point.** Each reservation is the grid's full width (`kmax + 1`), which
/// is both an exact upper bound on what one series can emit and the
/// model [`MAX_METRIC_RESULT_POINTS`] is derived from
/// (`MAX_QUERY_SERIES x MAX_ADMITTED_GRID_POINTS`) — so the gate and the
/// constant speak the same units, and the read path gains no per-point
/// work.
///
/// `saturating_add` cannot mask a breach (saturation only grows the sum)
/// but keeps a pathological reservation from wrapping the comparison.
pub(in crate::logql) fn charge_result_points(
    charged: &mut u64,
    points: u64,
    cap: u64,
) -> Result<(), ReadError> {
    let next = charged.saturating_add(points);
    if next > cap {
        return Err(ReadError::QueryTooBroad(
            TooBroadReason::MetricResultPoints { count: next, cap },
        ));
    }
    *charged = next;
    Ok(())
}

/// Releases a [`charge_group_bytes`] charge as finish consumes the entry it
/// paid for. Saturating for panic-proofing only — the pairing is exact
/// (charge and discharge run [`group_entry_bytes`] over the SAME unmodified
/// key/labels), which the finish `group_bytes == 0` post-conditions assert.
pub(in crate::logql) fn discharge_group_bytes(charged: &mut u64, bytes: u64) {
    *charged = charged.saturating_sub(bytes);
}

/// The map-entry slot the sliding path's group charge sizes (`groups`).
pub(in crate::logql) const MUT_GROUP_SLOT: usize = size_of::<(String, MutGroup)>();

/// The map-entry slot the instant path's group charge sizes
/// (`label_groups`).
pub(in crate::logql) const INSTANT_GROUP_SLOT: usize = size_of::<(String, (LabelSet, BucketAcc))>();

/// The map-entry slot the non-mutating instant path's group charge sizes
/// (`fp_groups`) — issue #236 P1. The key is a [`pulsus_model::Fingerprint`],
/// not a rendered string, so the charge passes an empty key to
/// [`group_entry_bytes`] and the `LabelSet` term prices the hydrated
/// `base_labels` value the group stands for.
pub(in crate::logql) const FP_GROUP_SLOT: usize =
    size_of::<(pulsus_model::Fingerprint, BucketAcc)>();

/// The map-entry slot a FOLD group occupies. Both fold maps are keyed by
/// the `LabelSet` the grouping projects; the value differs per fold, so
/// the larger of the two is charged (over-charging is the safe
/// direction, and one constant keeps the two sites speaking one
/// vocabulary).
pub(in crate::logql) const FOLD_GROUP_SLOT: usize = {
    let reduce = size_of::<(LabelSet, Vec<VectorAccum>)>();
    let select = size_of::<(LabelSet, Vec<KSel>)>();
    if reduce > select { reduce } else { select }
};

/// A `Vec` element sized through the map-entry helper — issue #236 P2.
/// `series_out` is a `Vec`, not a map, so this is a deliberate
/// OVER-charge: both leaf paths then speak ONE vocabulary
/// ([`group_entry_bytes`]) and the derivation has a single term to reason
/// about instead of two.
pub(in crate::logql) const SERIES_OUT_SLOT: usize = size_of::<MatrixSeries>();

/// The SQL-pushdown instant path's per-group slot (issue #249). Prices BOTH
/// live containers in one term because both are live while the re-grouping
/// map drains into the result vector: the map entry
/// (`(rendered key, LabelSet, u64)`) AND the [`InstantSeries`] element the
/// group becomes. The over-charge is the safe direction and keeps ONE sizing
/// vocabulary ([`group_entry_bytes`]) — the [`SERIES_OUT_SLOT`] precedent.
pub(in crate::logql) const PUSHDOWN_INSTANT_SLOT: usize =
    size_of::<(String, InstantSeries)>() + size_of::<InstantSeries>();

/// The SQL-pushdown BUCKETED RANGE path's per-SERIES slot (issue #507,
/// W2), the [`PUSHDOWN_INSTANT_SLOT`] precedent. Prices both live
/// containers in one term, because both are live while the re-grouping map
/// drains into the result vector: the map entry (`(rendered key, LabelSet,
/// point map)`) AND the [`MatrixSeries`] element the group becomes.
pub(in crate::logql) const PUSHDOWN_RANGE_SLOT: usize =
    size_of::<(String, (LabelSet, HashMap<i64, u64>))>() + size_of::<MatrixSeries>();

/// One retained GRID POINT on that path: the point map's `(i64, u64)`
/// entry and the `(i64, f64)` it becomes in the emitted series. Charged
/// through [`map_entry_bytes`], the same table-share model the group
/// charge uses — the point map is a `HashMap` for exactly that reason.
///
/// The point COUNT is bounded before any of this runs: every range request
/// passes `window::ensure_grid_resolution` at the HTTP boundary, so a
/// served grid holds at most [`MAX_ADMITTED_GRID_POINTS`] points.
pub(in crate::logql) const PUSHDOWN_RANGE_POINT_SLOT: usize =
    size_of::<(i64, u64)>() + size_of::<(i64, f64)>();

/// The bucketed range path's per-SERIES slot (issue #624): the map entry
/// (`(rendered key, LabelSet, dense slot vector)`) AND the [`MatrixSeries`]
/// element the group becomes, the [`PUSHDOWN_RANGE_SLOT`] arrangement. The
/// slot vector's contents are not priced here: they are the series' grid
/// points, reserved through [`charge_result_points`], and each slot is no
/// wider than the point slot that counter prices (asserted below).
///
/// [`PUSHDOWN_RANGE_SLOT`] and [`PUSHDOWN_RANGE_POINT_SLOT`] stay for the
/// unwrapped fold and for the bucketed fold's sparse arm at a range equal to
/// the step, both of which charge per point.
pub(in crate::logql) const PUSHDOWN_RANGE_DENSE_SLOT: usize =
    size_of::<(String, (LabelSet, Vec<Option<u64>>))>() + size_of::<MatrixSeries>();

/// A dense slot is priced as one emitted point (issue #624), so it must be no
/// wider than the point slot [`MAX_LEAF_RETAINED_BYTES`] prices for it.
const _: () = assert!(size_of::<Option<u64>>() as u64 <= RESULT_POINT_SLOT_BYTES[0]);

/// The staged fold (issue #624, part 2) charges a label-routed series
/// today's route's per-label-set slot, so its own map entry must fit it.
const _: () = assert!(
    size_of::<(String, super::exec::DenseSeries)>() <= MUT_GROUP_SLOT,
    "a staged label-routed series must fit the slot it is charged"
);

/// And a fingerprint-routed series today's route's per-fingerprint slot.
const _: () = assert!(
    size_of::<(pulsus_model::Fingerprint, Vec<Option<u64>>)>() <= SERIES_OUT_SLOT,
    "a staged fingerprint-routed series must fit the slot it is charged"
);

/// A provable UPPER BOUND on the query-lifetime heap bytes ONE distinct
/// output group's map entry retains: the rendered-JSON key, the cloned
/// `LabelSet` (each owned string plus the element buffer), and the entry's
/// share of the map table itself. Reuses the round-5
/// [`RangeSlideState::member_stage_bytes`] sizing vocabulary
/// ([`alloc_block_bytes`] / [`grown_alloc_bytes`] / [`MIN_ALLOC_BYTES`]) —
/// one scheme, not two. Over-charging is safe; under-charging is the bug.
///
/// **Per allocation** (each retained block charged through the round-7
/// allocator-rounding model, [`alloc_block_bytes`]):
/// - **rendered key** — produced by [`render_labels_json_sorted`], whose
///   pre-size (`2 + Σ(k+v+6)`) is ≤ `len + 1` (each pair renders at least
///   its raw bytes plus the `"":"",` scaffolding, minus the final comma),
///   and whose geometric growth ends below `2·len`; by charge time
///   rendering has returned, so the LIVE request is ≤ `2·len`, retained
///   ≤ `alloc_block_bytes(2·len)` — dominated by
///   [`grown_alloc_bytes`]`(len) = 3·alloc_block_bytes(len)` for every
///   input.
/// - **each owned label `String`** — `Cow::to_string` reserves exactly the
///   length (or the generic path's `min_non_zero_cap = 8`); both requests
///   are inside [`alloc_block_bytes`]'s size-class-rounded bound.
/// - **`LabelSet` element buffer** — `collect` from a `TrustedLen` iterator
///   reserves exactly `pairs`; charged via [`alloc_block_bytes`] (an empty
///   set allocates nothing — the 32-byte floor is pure margin).
/// - **the map entry's table share** — hashbrown keeps at most ~3.43
///   bucket-slots live per entry at peak (7/8 load factor, power-of-two
///   doubling with the old table still mapped during a resize), each
///   `slot_bytes + 1` control byte wide; with each table block retained at
///   ≤ 2× its request (the [`alloc_block_bytes`] model) that peak is
///   ≤ ~6.86 slots per entry — `8×` dominates it for every entry count,
///   and the flat pad covers the table's fixed control-group padding
///   (also ≤ 2×-rounded) many times over. (`MAP_GROWTH_FACTOR = 8` is a
///   LOAD-FACTOR argument and holds for any entry count — issue #236
///   deleted the group-count cap that used to be quoted here as an
///   additional structural bound, and the bound is unaffected.)
///
/// Saturating arithmetic throughout — a hostile label set can only make
/// the charge LARGER, the safe direction.
pub(in crate::logql) fn group_entry_bytes(key: &str, labels: &LabelSet, slot_bytes: usize) -> u64 {
    map_entry_bytes(slot_bytes)
        .saturating_add(grown_alloc_bytes(key.len() as u64))
        .saturating_add(label_set_bytes(labels))
}

/// One map entry's TABLE share: the slot plus its control byte at the
/// growth factor, plus the flat pad. Extracted VERBATIM from
/// [`group_entry_bytes`]'s map-table arithmetic (issue #221) so the
/// variants `meta`-snapshot charge and the group charge share ONE sizing
/// scheme — `group_entry_bytes`'s output is byte-identical to the
/// pre-extraction form (pinned by its existing unit tests).
pub(crate) fn map_entry_bytes(slot_bytes: usize) -> u64 {
    /// See the map-table bullet above: 8 slots per entry dominates the
    /// ~3.43-slot live peak of a 7/8-load, doubling hash table with every
    /// block retained at ≤ 2× its request (review round 7, finding 2).
    const MAP_GROWTH_FACTOR: u64 = 8;
    /// Flat per-entry margin dominating the table's fixed control-group
    /// padding/alignment (≤ 2×-rounded) on every table the series cap
    /// permits.
    const MAP_FIXED_PAD: u64 = 128;

    (slot_bytes as u64)
        .saturating_add(1)
        .saturating_mul(MAP_GROWTH_FACTOR)
        .saturating_add(MAP_FIXED_PAD)
}

/// A cloned [`LabelSet`]'s retained heap: one owned `String` per key and
/// per value (each ≤ [`alloc_block_bytes`]'s size-class-rounded bound)
/// plus the exactly-reserved element buffer. Extracted from
/// [`group_entry_bytes`] (issue #221) so the variants charges reuse the
/// existing vocabulary — one scheme, not two.
pub(crate) fn label_set_bytes(labels: &LabelSet) -> u64 {
    let mut bytes: u64 = 0;
    for (key, value) in labels {
        bytes = bytes
            .saturating_add(alloc_block_bytes(key.len() as u64))
            .saturating_add(alloc_block_bytes(value.len() as u64));
    }
    let elems = (labels.len() as u64).saturating_mul(size_of::<(String, String)>() as u64);
    bytes.saturating_add(alloc_block_bytes(elems))
}

// =====================================================================
// Issue #260 — the COMPOSED bound.
//
// Each gate above is "the one gate" in the sense that a whole class of
// allocation passes through a single FUNCTION. It is not one COUNTER:
// one metric leaf can hold several independent counters against the SAME
// cap at the same time, so the bytes a cap actually proves are the SUM
// over its live counters, not the cap. The pluralities are small and
// fixed, and the owner ruled 2026-08-01 that the counters stay separate
// — sharing one pot would save ~0.8 GB of ~1.8 GB, the same operational
// band, at the price of rejecting the `sum by (many-names)`
// high-cardinality shape #236 deliberately enabled. So the deliverable
// is the honest total, DERIVED from the caps and the slot widths rather
// than written down.
//
// **What holds this together, split by WHO holds it** — stated this way
// because two review rounds faulted a claim that ran ahead of its
// mechanism.
//
// **The compiler holds** that every [`AggCaps`] axis has a multiplicity
// AND a term in the sum. `AggCaps` is, by its #221 contract, every
// per-query retention cap in one place; [`CounterPlurality`] mirrors its
// fields, and BOTH are destructured with explicit field lists in
// [`leaf_retained_bytes`] itself and in
// `the_plurality_table_mirrors_every_agg_caps_axis`. Adding an axis is a
// build failure in the derivation, not a silently missing term (review
// round 2, finding 2: the previous version enumerated the axes but
// field-ACCESSED them in the arithmetic, so a new one could pass every
// table and still be absent from the total).
//
// **The censuses are TRIPWIRES, not proofs.** They are lexical, so a
// destructured or aliased cap read, or a qualified call, evades them:
//   * `every_cap_read_is_enumerated` — every production `caps.<field>`
//     read, with the counter it enforces. This is what catches a counter
//     charged INLINE rather than through a gate function — the shape
//     that hid `quantile_values`/`counter_values` in round 1.
//   * `every_charge_counter_is_enumerated` — the four gate functions'
//     first arguments, naming the counter EXPRESSION behind each.
//
// **Nothing here holds** that a declared multiplicity is the true one,
// or that a retained structure governed by NO cap is accounted for. The
// residual list on [`MAX_LEAF_RETAINED_BYTES`] names the known ones.
// =====================================================================

/// How many LIVE counters enforce each cap inside ONE metric leaf
/// (issue #260). One field per [`AggCaps`] axis, in the same order.
///
/// | cap | live counters | max live at once |
/// |---|---|---|
/// | [`MAX_CLIENT_AGG_GROUP_BYTES`] | `ClientAggState::group_bytes` (instant) **XOR** `RangeSlideState::group_bytes` (range) — the two arms of `MetricAggState` — **XOR** `PushdownInstantGroups::charged` (issue #249), which runs only when `client == None` and is therefore mutually exclusive with BOTH `MetricAggState` arms and with the variants path; plus `ReduceFold::group_bytes` **XOR** `SelectFold::group_bytes` (the two arms of `VectorAggFold`), whose cap is fed from the slider's own `caps.group_bytes` at `attach_fold`; plus `VariantsAggState::charged` against [`super::variants::MAX_VARIANT_FANOUT_STATE_BYTES`] (`== AggCaps::DEFAULT.group_bytes`), whose sub-states are `AggCaps::divided(n)` and never take a fold | **2** — `{slider, fold}` on the folded range path, `{fan-out, Σ sub-states}` on the variants path |
/// | [`MAX_RETAINED_WINDOW_POINTS`] | `RangeSlideState::retained` | **1** |
/// | [`MAX_QUANTILE_VALUES`] | `ClientAggState::quantile_values` — the instant path's `BucketAcc::Values(Vec<f64>)` retention. (The RANGE path's `quantile_over_time` retention is charged into `RangeSlideState::retained` instead, at [`retention_points_per_sample`] = 2, so it is inside the retention term, not this one.) | **1** |
/// | [`MAX_COUNTER_VALUES`] | `ClientAggState::counter_values` — the instant path's `BucketAcc::Counter(Vec<(i64, f64)>)` retention; the range path's is likewise inside the retention term | **1** |
/// | [`MAX_TS_COLLISION_GROUP`] | `RangeSlideState`'s staged member COUNT — a count cap whose members' BYTES are charged into `coll_bytes` in the same guard, so it contributes no bytes of its own (see [`leaf_retained_bytes`]) | **1** |
/// | [`MAX_TS_COLLISION_GROUP_BYTES`] | `RangeSlideState::coll_bytes` | **1** |
/// | [`MAX_METRIC_RESULT_POINTS`] | `RangeSlideState::result_points`; `ReduceFold::slots` **XOR** `SelectFold::slots` | **2**, at the two DIFFERENT widths in [`RESULT_POINT_SLOT_BYTES`] |
///
/// The instant and range arms of `MetricAggState` are mutually
/// exclusive, so several of these rows can never be live together. The
/// bound SUMS them anyway: a max-over-arms figure would be smaller but
/// would depend on an arm analysis a future change could silently
/// invalidate, and over-stating a memory ceiling is the safe direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::logql) struct CounterPlurality {
    pub group_bytes: u64,
    pub retention_points: u64,
    pub quantile_values: u64,
    pub counter_values: u64,
    pub collision_members: u64,
    pub collision_bytes: u64,
    pub result_points: u64,
}

/// The multiplicity table above, as the value [`MAX_LEAF_RETAINED_BYTES`]
/// consumes.
pub(in crate::logql) const LEAF_COUNTERS: CounterPlurality = CounterPlurality {
    group_bytes: 2,
    retention_points: 1,
    quantile_values: 1,
    counter_values: 1,
    collision_members: 1,
    collision_bytes: 1,
    result_points: 2,
};

/// The fixed slot width each [`charge_result_points`] counter reserves,
/// one entry per counter in [`LEAF_COUNTERS`]`.result_points`. The two
/// counters price DIFFERENT things — the slider reserves emitted
/// `(timestamp, value)` grid points, the fold reserves dense accumulator
/// slots — so the composed bound sums the terms rather than multiplying
/// one of them by the count.
pub(in crate::logql) const RESULT_POINT_SLOT_BYTES: [u64; 2] = [
    // `RangeSlideState::result_points` / `FpSlide::points` / `series_out`.
    size_of::<(i64, f64)>() as u64,
    // `ReduceFold::slots` (a `VectorAccum`) XOR `SelectFold::slots` (a
    // `KSel`) — the wider of the two, since only one can be live.
    fold_slot_bytes(),
];

/// One [`MAX_RETAINED_WINDOW_POINTS`] point is one [`WinSample`].
pub(in crate::logql) const RETENTION_POINT_BYTES: u64 = size_of::<WinSample>() as u64;

/// One [`MAX_QUANTILE_VALUES`] value is one `f64` in the
/// `BucketAcc::Values` vector.
pub(in crate::logql) const QUANTILE_VALUE_BYTES: u64 = size_of::<f64>() as u64;

/// One [`MAX_COUNTER_VALUES`] value is one `(timestamp, value)` pair in
/// the `BucketAcc::Counter` vector.
pub(in crate::logql) const COUNTER_VALUE_BYTES: u64 = size_of::<(i64, f64)>() as u64;

/// A staged collision MEMBER's own contribution to the bound: NONE.
/// Every member is sized by `RangeSlideState::member_stage_bytes` and
/// refused unless it fits `coll_bytes` in the SAME guard, so the
/// [`MAX_TS_COLLISION_GROUP`] count cap admits no byte the
/// [`MAX_TS_COLLISION_GROUP_BYTES`] term has not already priced.
///
/// Named and multiplied through rather than omitted: the axis stays
/// visibly accounted for in [`leaf_retained_bytes`], and a future change
/// that gives members memory of their own has one place to land.
pub(in crate::logql) const COLLISION_MEMBER_BYTES: u64 = 0;

/// The wider of the two [`VectorAggFold`] arms' slot types
/// ([`super::agg::VectorAccum`] / [`super::fold::KSel`]). `Ord::max` is
/// not `const`, so the comparison is spelled out — the same shape
/// [`FOLD_GROUP_SLOT`] uses.
///
/// [`VectorAggFold`]: super::fold::VectorAggFold
const fn fold_slot_bytes() -> u64 {
    let reduce = size_of::<VectorAccum>() as u64;
    let select = size_of::<KSel>() as u64;
    if reduce > select { reduce } else { select }
}

/// The array and the declared multiplicity are the SAME number, checked
/// at compile time: adding a result-point counter without pricing its
/// slot (or the reverse) fails the build rather than silently changing
/// the bound by one term.
const _: () = assert!(
    RESULT_POINT_SLOT_BYTES.len() as u64 == LEAF_COUNTERS.result_points,
    "every result-point counter needs exactly one slot width"
);

/// The variants fan-out counter shares the group-byte cap's value, which
/// is what makes it a second counter against ONE ceiling rather than a
/// ceiling of its own — the premise the `group_bytes: 2` row rests on.
const _: () = assert!(
    super::variants::MAX_VARIANT_FANOUT_STATE_BYTES <= MAX_CLIENT_AGG_GROUP_BYTES,
    "the variants fan-out counter must not exceed the group-byte ceiling it composes with"
);

/// **The widest query-lifetime retained bytes ONE metric leaf's shipped
/// ceilings prove** (issue #260) — the honest total, not any single cap.
///
/// Derived, never written down: one term per [`AggCaps`] axis, each
/// `multiplicity × cap` with the fixed-width slot terms priced through
/// this module's own [`alloc_block_bytes`] 2× allocator-rounding model,
/// exactly as the charge sites price the allocations they gate.
///
/// ```text
/// group bytes      2 × 268,435,456                        =   536,870,912
/// window retention alloc(4e6 × WinSample = 32)            =   256,000,000
/// quantile values  alloc(4e6 × f64 = 8)                   =    64,000,000
/// counter values   alloc(4e6 × (i64, f64) = 16)           =   128,000,000
/// collision members                    (bytes: see below) =             0
/// collision stage  1 × 8,388,608                          =     8,388,608
/// result slots     alloc(12e6×16) + alloc(12e6×24)        =   960,000,000
///                                                           -------------
///                                                           1,953,259,520  (1.819 GiB)
/// ```
///
/// **Scope of the claim.** This is a sum over the ENUMERATED counters —
/// the [`CounterPlurality`] table, which mirrors every [`AggCaps`] axis
/// (compiler-pinned) and whose per-axis multiplicity is census-pinned
/// against production source. A retained structure governed by NO cap is
/// outside it by construction.
///
/// **Known residuals, stated rather than hidden:** accumulated leaf
/// RESULTS across a binary chain are charged by nothing (#285);
/// post-aggregation selection/grouping keys
/// are charged, but against [`super::post_agg::MAX_POST_AGG_BYTES`]
/// rather than into this sum (`post_agg.rs:3093-3136`), so they are
/// outside this bound by SCOPE, not uncharged; a streams response's
/// accumulated entries are charged against
/// [`MAX_STREAMS_RESULT_BYTES`], the second [`ResultBudgets`] term,
/// rather than into this metric-leaf sum; and process RSS is still
/// `N ×` this under concurrency, which #245's closure ruled an
/// operational concern rather than a per-query bound.
///
/// **The SQL path is no longer one of those residuals (issue #241).**
/// #257 named `run_metric_inner`'s SQL-aggregated RANGE arm as an
/// uncharged accumulation. That arm could not run — `metric_plan` forces
/// `client = Some(..)` for every `QuerySpec::Range` (`plan.rs`'s
/// `metric_plan`, the `|| is_range` disjunct), and
/// it already did on the day #257 was filed — so it is REMOVED rather
/// than charged, which is #257's discharge and the audit row above
/// records it. The SQL-pushdown INSTANT arm that remains IS charged
/// ([`PUSHDOWN_INSTANT_SLOT`]).
///
/// **How the post-aggregation cap bounds, stated exactly, because an
/// earlier revision of this paragraph implied a global admission
/// ceiling.** [`super::post_agg::MAX_POST_AGG_BYTES`] is charged **per
/// binary/aggregation NODE** — `combine_binary` and `apply_vector_aggs`
/// each open their own counter — and what it bounds is **bytes, not
/// series count**. There is **no term-count bound** on a flat
/// `a or b or …` chain: the query-text cap (`MAX_QUERY_BYTES`,
/// `crates/pulsus-logql/src/limits.rs`) is the only structural limit, and the
/// per-node byte cap is the only memory one — it refuses DURING the
/// accumulation rather than after it, which is what the gate named in the
/// post-aggregation audit row above drives. A figure describing one
/// leaf's output ceiling is exactly that, one leaf's; it is not a bound
/// on what an enclosing aggregation can be presented with, and the
/// per-query multiplication ACROSS nodes is #245's disclosed residual,
/// which no mechanism here closes.
pub const MAX_LEAF_RETAINED_BYTES: u64 = leaf_retained_bytes();

/// Every per-query RESULT budget ([`ResultBudgets`] — the metric leaf
/// plus, since issue #312, the streams result) plus ONE row's per-row
/// output budgets: the whole per-query retained-byte figure (issue
/// #260).
///
/// Those budgets are per-ROW since #260 moved the template budget's
/// lifetime off the individual render (whose output the caller RETAINS,
/// so a per-render budget bounded one buffer while the number of live
/// buffers was bounded only by the query-text cap). One row is live at a
/// time on the metric path; the per-row OUTPUTS accumulate into a
/// streams result across up to the entries limit, which #260 deliberately
/// did not close and [`MAX_STREAMS_RESULT_BYTES`] now does.
///
/// **The row term is a TABLE, and the enumeration behind it is a
/// convention** (issue #287 review rounds 1 and 2, finding 2). #260
/// wrote this as `+ MAX_TEMPLATE_RENDER_BYTES` — a free-standing addend
/// with nothing enumerating it — so #287's second per-row ledger was
/// written, reviewed and committed without appearing here. That was a
/// weakness in #260's mechanism and not merely an omission in #287:
/// #260's derivation was complete over the `AggCaps` axes and over
/// NOTHING ELSE, while its published claim covered the whole per-query
/// figure.
///
/// [`RowBudgets`] replaces the addend with a destructured table, which
/// is a real improvement and is NOT a proof. Round 2 was explicit that
/// a third chain of exhaustive matches would not become one, and the
/// honest sentence is preferred to a fourth: see [`RowBudgets`] for the
/// three routes around it that still compile, and for what closing them
/// would actually take.
pub const MAX_QUERY_RETAINED_BYTES: u64 = result_retained_bytes() + row_retained_bytes();

/// Every PER-ROW output budget, one field each, in
/// [`super::pipeline::RowBudget`] order.
///
/// A struct rather than a sum expression so the total can DESTRUCTURE
/// it: adding a FIELD here without adding its term to
/// [`row_retained_bytes`] is a build failure.
///
/// **What the compiler holds — exactly this and no more:** every field
/// of this struct is a term of [`row_retained_bytes`], and every
/// [`super::pipeline::RowBudget`] variant resolves to one of these
/// fields ([`row_budget_ceiling`] is an exhaustive `match`, so a new
/// variant will not compile until it is given an answer).
///
/// **What it does NOT hold.** Three routes reach a shipped per-row
/// ledger that is absent from the total, and all three compile:
///
/// 1. a new `RowBudget` variant answered with `0` here;
/// 2. a new `RowBudget` variant answered with an EXISTING field;
/// 3. a new ledger that reuses an existing variant, or that reports its
///    breach through some type other than
///    [`super::pipeline::RowBudgetExceeded`] altogether.
///
/// Route 2 is the one a careless author actually takes — reaching for
/// the nearest plausible ceiling rather than inventing a field — and it
/// COMPILES, verified by mutant rather than assumed. So the enumeration
/// of per-row ledgers is a CONVENTION with a compiler-checked back half,
/// exactly as `AggCaps` is a convention ("every per-query retention cap
/// in one place") with a compiler-checked back half. The published
/// figure is sound for the ledgers listed and says nothing about a
/// ledger nobody listed.
///
/// Routes 1 and 2 do leave a LEXICAL trace — a variant with no field of
/// its own — and `tests/logql_row_budget_enumeration.rs` trips on it by
/// counting variants against fields and requiring the `match` arms to
/// answer with distinct fields. That is a tripwire of exactly the kind
/// #260 already uses beside the `AggCaps` censuses, not a proof: it
/// reads source text, and route 3 leaves no text to read.
///
/// **What would make it complete**, recorded so the next attempt does
/// not start from another chain: the enumeration has to come from where
/// a ledger is CONSTRUCTED, not from where its error is named. A
/// per-row ledger would have to be unconstructable except as one
/// generic type whose sole constructor reads its ceiling out of this
/// table — the sealed-leaf shape `template::retained` already uses for
/// render output, applied to the ledgers themselves. That closes routes
/// 1 and 3 by making the alternatives unrepresentable; route 2 is a
/// semantic choice no mechanism can see. It is a cross-cutting refactor
/// of both existing ledgers, including the sealed template module, and
/// is deliberately not attempted inside this issue.
#[derive(Debug)]
pub struct RowBudgets {
    /// `line_format`/`label_format` render output (issues #230/#260).
    pub template_render: u64,
    /// `| json` full-flatten label keys (issue #287).
    pub json_flatten_keys: u64,
}

/// The shipped ceilings, read from the constants the ledgers are
/// actually constructed with.
pub const ROW_BUDGETS: RowBudgets = RowBudgets {
    template_render: super::template::MAX_TEMPLATE_RENDER_BYTES,
    json_flatten_keys: super::pipeline::MAX_JSON_FLATTEN_KEY_BYTES,
};

/// The ceiling a [`super::pipeline::RowBudget`] variant reports, read
/// out of a DESTRUCTURED [`RowBudgets`] through an exhaustive `match`.
///
/// This forces a new variant to be given an ANSWER. It does not force
/// that answer to be a new field — see [`RowBudgets`] for the routes
/// that leaves open.
pub(in crate::logql) const fn row_budget_ceiling(budget: super::pipeline::RowBudget) -> u64 {
    let RowBudgets {
        template_render,
        json_flatten_keys,
    } = ROW_BUDGETS;
    match budget {
        super::pipeline::RowBudget::TemplateRender => template_render,
        super::pipeline::RowBudget::JsonFlattenKeys => json_flatten_keys,
    }
}

/// ONE row's per-row output budgets, summed over a DESTRUCTURED
/// [`RowBudgets`] so a listed field cannot be left out of the total.
///
/// The terms ADD rather than share: a single row can hold a full
/// template-render output and a full `| json` key expansion at the same
/// time (`{…} | json | line_format …` does exactly that), and the two
/// ledgers refuse independently.
///
/// ```text
/// template render   64 MiB =  67,108,864
/// json flatten keys 64 MiB =  67,108,864
///                            -----------
///                             134,217,728
/// ```
const fn row_retained_bytes() -> u64 {
    let RowBudgets {
        template_render,
        json_flatten_keys,
    } = ROW_BUDGETS;
    template_render + json_flatten_keys
}

/// Each listed [`RowBudgets`] field is the ceiling its
/// [`super::pipeline::RowBudget`] variant reports, so the summed table
/// and the enum cannot drift apart for the variants that exist.
const _: () = assert!(
    row_budget_ceiling(super::pipeline::RowBudget::TemplateRender)
        + row_budget_ceiling(super::pipeline::RowBudget::JsonFlattenKeys)
        == row_retained_bytes(),
    "every RowBudget variant's ceiling must be a term of the per-row total"
);

/// [`MAX_LEAF_RETAINED_BYTES`]'s terms — one per [`AggCaps`] axis, in
/// `AggCaps` order. A `const fn` so the total moves with any cap, any
/// multiplicity and any slot width; there is no second place holding the
/// number.
///
/// **Both operand sets are DESTRUCTURED** (review round 2, finding 2),
/// not field-accessed: adding an axis to [`AggCaps`] fails to compile
/// HERE, in the derivation, as well as in the plurality table. Before
/// this, a new axis could pass both tables and both censuses and still
/// be absent from the sum — the enumeration was complete, and the
/// arithmetic over it was not. Reading the caps out of
/// [`AggCaps::DEFAULT`] rather than the `MAX_*` constants also ties the
/// bound to the values the states are actually handed.
const fn leaf_retained_bytes() -> u64 {
    let AggCaps {
        group_bytes: group_bytes_cap,
        retention_points: retention_points_cap,
        quantile_values: quantile_values_cap,
        counter_values: counter_values_cap,
        collision_members: collision_members_cap,
        collision_bytes: collision_bytes_cap,
        result_points: result_points_cap,
    } = AggCaps::DEFAULT;
    let CounterPlurality {
        group_bytes: group_bytes_n,
        retention_points: retention_points_n,
        quantile_values: quantile_values_n,
        counter_values: counter_values_n,
        collision_members: collision_members_n,
        collision_bytes: collision_bytes_n,
        result_points: result_points_n,
    } = LEAF_COUNTERS;

    // Group bytes are already a BYTE cap, so the multiplicity multiplies
    // it directly; no slot model applies.
    let group_bytes = group_bytes_n * group_bytes_cap;

    // Retention is a POINT cap in `WinSample` units.
    let retention =
        retention_points_n * alloc_block_bytes(retention_points_cap * RETENTION_POINT_BYTES);

    // The two instant-path reducers whose state grows with surviving
    // rows, charged INLINE rather than through a gate function — the
    // pair review round 1 found missing from this sum.
    let quantile =
        quantile_values_n * alloc_block_bytes(quantile_values_cap * QUANTILE_VALUE_BYTES);
    let counter = counter_values_n * alloc_block_bytes(counter_values_cap * COUNTER_VALUE_BYTES);

    // The collision member COUNT contributes no bytes of its own — see
    // [`COLLISION_MEMBER_BYTES`]. `saturating_mul` (not `*`) because a
    // literal-zero product is a lint, and because it is this module's
    // idiom everywhere else. The cap is READ so that the axis cannot be
    // silently dropped from the destructure.
    let collision_members = collision_members_n
        .saturating_mul(COLLISION_MEMBER_BYTES)
        .saturating_mul(if collision_members_cap > 0 { 1 } else { 0 });

    // The collision stage is a byte cap on ONE staged group at a time.
    let collision_bytes = collision_bytes_n * collision_bytes_cap;

    // Result points are a SLOT cap, and the two counters reserve slots of
    // different widths — one `alloc_block_bytes` term each. The
    // multiplicity is the array's length (a compile-time assertion above
    // pins the two equal), so a third width is a third term.
    let mut result_points = 0u64;
    let mut i = 0;
    while i < RESULT_POINT_SLOT_BYTES.len() {
        result_points += alloc_block_bytes(result_points_cap * RESULT_POINT_SLOT_BYTES[i]);
        i += 1;
    }
    let _ = result_points_n;

    group_bytes
        + retention
        + quantile
        + counter
        + collision_members
        + collision_bytes
        + result_points
}

// =====================================================================
// Issue #312 — the STREAMS retention ledger.
//
// Every other cap in this module bounds a METRIC evaluation. A streams
// response reached none of them: `reader.logql_max_entries_limit` (5 000
// by default) bounds ENTRIES, and bytes per entry are bounded only by the
// 64 MiB decompressed ingest cap (`pulsus-write/src/ingest/decompress.rs:16`),
// so at that default the figures were 5 000 x 64 MiB = 320 GiB staged on
// the non-dropping path and 50 000 x 64 MiB = 3.1 TiB for one page of the
// dropping path. This ledger closes that, and the paths that used to stage
// a whole response were rewritten to stream rather than merely priced.
// =====================================================================

/// The per-query ceiling on the bytes a STREAMS query retains at its
/// peak — staged rows AND the assembled result (issue #312).
///
/// **Derived under PEAK accounting**, with `STREAM_ENTRY_SLOT` = 32,
/// [`STREAM_GROUP_SLOT`] = 128, [`STAGED_ROW_SLOT`] = 64,
/// [`map_entry_bytes`]`(128)` = 1 160 and
/// [`super::exec::STREAM_FEED_CHUNK_BYTES`] = 8 388 608:
///
/// ```text
/// #  shape                                            entries        groups   staging peak         total   vs 1 GiB
/// A  5 000 entries, 64 KiB lines, 5 000 streams,
///    1 KiB labels_json                            655 520 000    36 680 000      8 519 776   700 719 776   admitted (65.3%)
/// B  5 000 entries, 100 KiB lines, 1 stream,
///    64 B labels_json                           1 024 160 000         1 576      8 593 504 1 032 755 080   admitted (96.2%)
/// C  ONE maximal ingestible line (64 MiB body)    134 217 760         1 576    134 217 824   268 437 160   admitted (25.0%)
/// D  5 000 entries, 100 KiB lines, 5 000 streams,
///    2 KiB labels_json                          1 024 160 000    67 400 000      8 593 504 1 100 153 504   REFUSED  (102.5%)
/// ```
///
/// The group column moved with issue #498: the identity is 16 bytes, so
/// [`STREAM_GROUP_SLOT`] went 112 -> 128 and each group costs 128 bytes
/// more. The entry and staging columns are untouched — the widening is
/// per STREAM, not per row.
///
/// Row C is the property that matters most: no single stored row is ever
/// unreturnable. Row B's wire size is 512 000 000 B — about 125x the
/// largest streams response the reference could actually serve in the
/// round-1 capture (4 102 651 B), so nothing the reference serves is
/// refused here. Row D is included because a cap whose refusal boundary
/// is not written down is a cap nobody can review; it is asserted as a
/// refusal.
///
/// Wide-label results are charged up to **3x** their true retained
/// footprint, because a group's `labels_json` is priced with
/// [`grown_alloc_bytes`] (the `with_capacity` estimate in
/// `render_labels_json_sorted` can under-reserve when `push_json_string`
/// escapes, so the buffer may grow). Their effective ceiling is
/// therefore roughly **357,913,941 B (~341 MiB)** rather than 1 GiB —
/// still about 87x the largest streams response the reference could
/// serve in the round-1 capture. Over-charging refuses a query;
/// under-charging exhausts the server, which is the failure this cap
/// exists to prevent.
///
/// **This cap does NOT bound the ENCODED body.** A rendered stream item
/// is at most `3 x` its charged bytes — derived and pinned by
/// `logs_api/encode.rs::the_encoder_body_factor_matches_what_the_renderer_produces`,
/// recorded with its reproducing input in
/// `docs/benchmarks/logs-differential-ledger.md`'s
/// `streams-result-budget` entry. That factor is a property of the
/// OUTPUT BYTES, not of the encoder's buffering; the peak HEAP beneath
/// it is the ledger entry's separate, measured figure.
///
/// A constant, not a knob, following [`super::template::MAX_TEMPLATE_RENDER_BYTES`]
/// / [`MAX_CLIENT_AGG_GROUP_BYTES`] / [`super::post_agg::MAX_POST_AGG_BYTES`];
/// operator tuning routes to #25.
pub const MAX_STREAMS_RESULT_BYTES: u64 = 1024 * 1024 * 1024;

/// One retained streams entry's fixed slot: `(timestamp_ns, line)`.
pub(in crate::logql) const STREAM_ENTRY_SLOT: usize = size_of::<(i64, String)>();

/// EVERYTHING one entry's [`super::exec::EntryCategories`] retains
/// (issue #463): every key and every value through
/// [`alloc_block_bytes`], both `Vec` spines through
/// [`grown_alloc_bytes`], plus the struct's own inline size.
///
/// **Destructured, not field-accessed** — the [`ResultBudgets`] idiom: a
/// new field on `EntryCategories` without a term here is a BUILD FAILURE,
/// not a silent under-charge.
pub(in crate::logql) fn entry_category_bytes(cats: &super::exec::EntryCategories) -> u64 {
    let super::exec::EntryCategories {
        structured_metadata,
        parsed,
    } = cats;
    let pairs = |labels: &Vec<(String, String)>| -> u64 {
        let content: u64 = labels
            .iter()
            .map(|(key, val)| {
                alloc_block_bytes(key.len() as u64)
                    .saturating_add(alloc_block_bytes(val.len() as u64))
            })
            .fold(0u64, u64::saturating_add);
        // The spine: `v.len()` slots of `(String, String)`, grown
        // geometrically like every other retained buffer here.
        content.saturating_add(grown_alloc_bytes(
            (labels.len() * size_of::<(String, String)>()) as u64,
        ))
    };
    pairs(structured_metadata)
        .saturating_add(pairs(parsed))
        .saturating_add(size_of::<super::exec::EntryCategories>() as u64)
}

/// The map-entry slot ONE output stream occupies. The transform path
/// keys by fingerprint and the fan-out path by the rendered label set,
/// so the LARGER of the two shapes is charged — the [`FOLD_GROUP_SLOT`]
/// precedent (one constant, over-charge the smaller shape).
pub(in crate::logql) const STREAM_GROUP_SLOT: usize = {
    let by_fp = size_of::<(pulsus_model::Fingerprint, super::exec::StreamResult)>();
    let by_labels = size_of::<(String, super::detected_probe::FanOutGroup)>();
    if by_fp > by_labels { by_fp } else { by_labels }
};

/// One STAGED [`super::rows::SampleRow`]'s fixed slot — the row struct
/// itself, beside the body and structured-metadata blocks it owns.
pub(in crate::logql) const STAGED_ROW_SLOT: usize = size_of::<super::rows::SampleRow>();

/// EVERYTHING one staged [`super::rows::SampleRow`] retains: the body
/// block, the structured-metadata block AND the slot.
///
/// Charging the body alone was measured to under-price a CONFORMING
/// push by **65.4x** — 200 rows of 1 KiB bodies carrying 65 012 B of
/// structured metadata each (inside the ingest ceiling
/// `MAX_STRUCTURED_METADATA_BYTES_PER_ENTRY` = 64 KiB) retain
/// 27 188 850 B where a line-only charge prices 416 000 B, and the
/// factor is set by the caller, not by anything we bound.
pub(in crate::logql) fn staged_row_bytes(body_len: usize, sm_len: usize) -> u64 {
    alloc_block_bytes(body_len as u64)
        .saturating_add(alloc_block_bytes(sm_len as u64))
        .saturating_add(STAGED_ROW_SLOT as u64)
}

/// One query's streams retention ledger (issue #312).
///
/// `charged` is the RESULT term and is never discharged — the retained
/// bytes ARE the result (the [`super::exec::PushdownInstantGroups`]
/// `charged` precedent). `staged` is the transient term: rows held
/// between one feed and the next, released by [`Self::discharge_staged`]
/// when their container is fed and dropped. Admission tests the SUM, so
/// the ledger measures PEAK SIMULTANEOUS RETENTION rather than either
/// half alone.
#[derive(Debug)]
pub struct StreamsResultBudget {
    charged: u64,
    staged: u64,
    cap: u64,
}

impl StreamsResultBudget {
    /// The shipped ceiling.
    pub fn new() -> Self {
        Self::with_cap(MAX_STREAMS_RESULT_BYTES)
    }

    /// A test-visible ceiling; production sites never call this.
    pub fn with_cap(cap: u64) -> Self {
        Self {
            charged: 0,
            staged: 0,
            cap,
        }
    }

    /// Result bytes charged so far — equal to the returned result's
    /// footprint once every staged charge has been released.
    pub fn charged(&self) -> u64 {
        self.charged
    }

    /// Staged bytes outstanding right now.
    pub fn staged(&self) -> u64 {
        self.staged
    }

    pub fn cap(&self) -> u64 {
        self.cap
    }

    /// The admission test both charge paths share: `saturating_add` then
    /// `peak > cap` (the [`charge_group_bytes`] shape — saturation only
    /// grows the sum, so it cannot mask a breach).
    fn admit(&mut self, result_bytes: u64, staged_bytes: u64) -> Result<(), ReadError> {
        let next_charged = self.charged.saturating_add(result_bytes);
        let next_staged = self.staged.saturating_add(staged_bytes);
        let peak = next_charged.saturating_add(next_staged);
        if peak > self.cap {
            return Err(ReadError::QueryTooBroad(
                TooBroadReason::StreamsResultBytes {
                    bytes: peak,
                    cap: self.cap,
                },
            ));
        }
        self.charged = next_charged;
        self.staged = next_staged;
        Ok(())
    }

    /// Charges ONE retained entry: `alloc_block_bytes(line_len) +
    /// STREAM_ENTRY_SLOT + category_bytes`. Called BEFORE the `String`
    /// holding `line_len` bytes is allocated or moved in.
    ///
    /// `category_bytes` is [`entry_category_bytes`] of the entry's
    /// [`super::exec::EntryCategories`] and is `0` on every
    /// non-categorised entry (issue #463) — so the plain path's charge is
    /// bit-identical to what it was before that issue. It is not
    /// optional: the categorised wire shape retains two owned pair
    /// vectors per entry, and a renderer that emits bytes the budget did
    /// not charge is exactly how the 1 GiB retention cap stops bounding
    /// the result.
    pub fn charge_entry(&mut self, line_len: usize, category_bytes: u64) -> Result<(), ReadError> {
        let bytes = alloc_block_bytes(line_len as u64)
            .saturating_add(STREAM_ENTRY_SLOT as u64)
            .saturating_add(category_bytes);
        self.admit(bytes, 0)
    }

    /// Charges ONE new output stream: `map_entry_bytes(STREAM_GROUP_SLOT)`
    /// plus `grown_alloc_bytes(labels_json)` plus
    /// `alloc_block_bytes(service)`. Called BEFORE the map insertion and
    /// before either string is cloned.
    pub fn charge_group(&mut self, labels_json: &str, service: &str) -> Result<(), ReadError> {
        let bytes = map_entry_bytes(STREAM_GROUP_SLOT)
            .saturating_add(grown_alloc_bytes(labels_json.len() as u64))
            .saturating_add(alloc_block_bytes(service.len() as u64));
        self.admit(bytes, 0)
    }

    /// Charges EVERYTHING one staged row retains — see
    /// [`staged_row_bytes`]. Called BEFORE the row is pushed.
    pub fn charge_staged_row(&mut self, body_len: usize, sm_len: usize) -> Result<(), ReadError> {
        self.admit(0, staged_row_bytes(body_len, sm_len))
    }

    /// Releases every outstanding staged charge — its container has been
    /// fed and dropped.
    pub fn discharge_staged(&mut self) {
        self.staged = 0;
    }
}

impl Default for StreamsResultBudget {
    fn default() -> Self {
        Self::new()
    }
}

/// Every per-query RESULT budget, one field each — the [`RowBudgets`]
/// shape, for the same reason: a struct rather than a sum expression so
/// [`result_retained_bytes`] can DESTRUCTURE it, and adding a field
/// without adding its term is a build failure.
#[derive(Debug)]
pub struct ResultBudgets {
    /// One metric leaf's enumerated retention (issue #260).
    pub metric_leaf: u64,
    /// One streams response's peak retention (issue #312).
    pub streams_result: u64,
}

/// The shipped ceilings, read from the constants the ledgers are
/// actually constructed with.
pub const RESULT_BUDGETS: ResultBudgets = ResultBudgets {
    metric_leaf: MAX_LEAF_RETAINED_BYTES,
    streams_result: MAX_STREAMS_RESULT_BYTES,
};

/// The per-query RESULT budgets, summed over a DESTRUCTURED
/// [`ResultBudgets`].
///
/// Deliberately LOOSE: `Plan::Streams` and `Plan::Metric` are mutually
/// exclusive so no single query holds both terms, but proving that
/// disjointness is a new claim and over-charging is the safe direction.
///
/// ```text
/// metric leaf     1,953,259,520
/// streams result  1,073,741,824
///                 -------------
///                 3,027,001,344
/// ```
const fn result_retained_bytes() -> u64 {
    let ResultBudgets {
        metric_leaf,
        streams_result,
    } = RESULT_BUDGETS;
    metric_leaf + streams_result
}

/// [`ensure_result_series`] for a request that may be served partially
/// (issue #605). `opts.partial_at_series_cap` is set for a request tagged
/// as the logs drilldown app's; [`PartialOrder`] says which series it
/// keeps.
pub(crate) fn cap_result_series(
    result: QueryResult,
    opts: super::params::ResponseOptions,
    expr: &pulsus_logql::Expr,
    params: &super::params::QueryParams,
    warnings: &mut super::warnings::Warnings,
) -> Result<QueryResult, ReadError> {
    let order = if matches!(params.spec, super::params::QuerySpec::Instant { .. }) {
        if super::order::sorted_order_reaches_the_wire(expr) {
            PartialOrder::AsGiven
        } else {
            PartialOrder::Labels
        }
    } else {
        match super::order::range_step_order(expr) {
            Some(dir) => PartialOrder::StepMajor(dir),
            None => PartialOrder::Labels,
        }
    };
    truncate_or_refuse(result, opts.partial_at_series_cap, order, warnings)
}

/// Which [`MAX_QUERY_SERIES`] series a partial result keeps (issue #605).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialOrder {
    /// No order is defined. A vector keeps its first by label set. A
    /// matrix admits series by the first step each has a point at, as the
    /// reference does, and by label set within a step, where the
    /// reference's order is a map walk.
    Labels,
    /// The first as given: an instant vector whose order a terminal sort
    /// set, which the response keeps.
    AsGiven,
    /// The reference's admission order for a range result under an
    /// ungrouped root sort: by the first step a series has a point at, then
    /// by its value there in the sort's direction, NaN last, then by label
    /// set — `post_agg::sort_instant`'s order within one step
    /// (`pkg/logql/engine.go:575-584` @ v3.7.4).
    StepMajor(super::order::SortDir),
}

/// Below the cap, or when `partial` is false, exactly
/// [`ensure_result_series`]. Over the cap with `partial` set, the first
/// [`MAX_QUERY_SERIES`] series by `order`, and the reference's
/// partial-results warning.
///
/// **A matrix stops where the reference stops.** The reference walks the
/// steps admitting new series; at the first step where a new series would
/// pass the cap it keeps that step's points for the series it holds and
/// evaluates no later step (`pkg/logql/engine.go:536-591` @ v3.7.4). That
/// step is the first step of the first series left out, so every kept
/// series is cut after it.
///
/// **Allocates nothing.** The selection is `select_nth_unstable_by`, which
/// works in place, followed by `truncate`. The result is already held,
/// and the cap check has already counted it, so there is no new
/// input-scaled allocation to charge (`docs/architecture.md` §5.6). The
/// encoder's own label sort then runs over at most the cap.
pub fn truncate_or_refuse(
    result: QueryResult,
    partial: bool,
    order: PartialOrder,
    warnings: &mut super::warnings::Warnings,
) -> Result<QueryResult, ReadError> {
    let Some(cap) = result_series_breach(&result) else {
        return Ok(result);
    };
    let refuse = || {
        Err(ReadError::QueryTooBroad(TooBroadReason::MetricSeries {
            cap,
        }))
    };
    if !partial {
        return refuse();
    }
    let keep = cap as usize;
    let result = match result {
        QueryResult::Vector(mut samples) => {
            if order != PartialOrder::AsGiven {
                samples.select_nth_unstable_by(keep, |a, b| a.labels.cmp(&b.labels));
            }
            samples.truncate(keep);
            QueryResult::Vector(samples)
        }
        QueryResult::Matrix(mut matrix) => {
            let dir = match order {
                PartialOrder::StepMajor(dir) => Some(dir),
                PartialOrder::Labels | PartialOrder::AsGiven => None,
            };
            matrix.select_nth_unstable_by(keep, |a, b| step_major_cmp(a, b, dir));
            // `m[keep]` is the least series left out: its first step is
            // where the reference stops.
            let stop = matrix[keep].points.first().map(|&(t, _)| t);
            matrix.truncate(keep);
            if let Some(stop) = stop {
                for series in &mut matrix {
                    let until_stop = series.points.partition_point(|&(t, _)| t <= stop);
                    series.points.truncate(until_stop);
                }
            }
            QueryResult::Matrix(matrix)
        }
        // Histogram shapes are metrics-only; the LogQL engine never
        // produces them.
        _ => return refuse(),
    };
    warnings.add(super::warnings::series_cap_partial_warning(cap));
    Ok(result)
}

/// A matrix's admission order: by first step, then, under a sort
/// (`Some(dir)`), by value there in its direction with NaN last, then by
/// label set. A series with no point sorts last.
fn step_major_cmp(
    left: &MatrixSeries,
    right: &MatrixSeries,
    dir: Option<super::order::SortDir>,
) -> std::cmp::Ordering {
    let first = |s: &MatrixSeries| s.points.first().copied();
    match (first(left), first(right)) {
        (None, None) => left.labels.cmp(&right.labels),
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (Some(_), None) => std::cmp::Ordering::Less,
        (Some((ta, va)), Some((tb, vb))) => ta
            .cmp(&tb)
            .then_with(|| match dir {
                None => std::cmp::Ordering::Equal,
                Some(_) => va.is_nan().cmp(&vb.is_nan()),
            })
            .then_with(|| {
                if dir.is_none() || va.is_nan() {
                    std::cmp::Ordering::Equal
                } else if dir == Some(super::order::SortDir::Desc) {
                    vb.total_cmp(&va)
                } else {
                    va.total_cmp(&vb)
                }
            })
            .then_with(|| left.labels.cmp(&right.labels)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logql::cms;
    use crate::logql::labels::render_labels_json_sorted;
    use crate::logql::plan;

    use super::super::agg::InstantSeries;
    use super::super::exec::VectorSample;
    use super::super::warnings::Warnings;

    /// Issue #227 review round 7, finding 2: the per-allocation charge is
    /// a PROVABLE upper bound on the block a real allocator retains, not
    /// just on the request size — a 33-byte request can retain a 48/64-
    /// byte block under size-class rounding. Pins [`alloc_block_bytes`]
    /// against an independent worst-of-mainstream retained-block model at
    /// sizes straddling every class boundary up to 1 MiB:
    /// `max(next_pow2(n), align16(n + 8), 32)` — powers of two are the
    /// coarsest mainstream class grid (jemalloc/mimalloc/tcmalloc are all
    /// finer), and `align16(n + 8)` is glibc's inline-header chunk. The
    /// boundary cases (33, 65, 129, ...) FAIL if the 2× rounding is
    /// removed (a request-size charge of `n.max(32)` sits strictly below
    /// the model there) — asserted explicitly so the test is provably
    /// non-vacuous.
    /// Issue #221 AC 17: the `approx_topk` 13-row accounting is a
    /// compile-time constant — the layout sizes, the capacity constants
    /// and the row arithmetic are all pinned, and the total recomputed
    /// through the codebase's own allocator model
    /// ([`alloc_block_bytes`]/[`grown_alloc_bytes`]) must stay within the
    /// documented 7_360_882-byte ceiling. Asserts the COMPUTED ceiling,
    /// never a measured allocation count (the alloc-bound-test lesson: a
    /// process-global counter flakes on stray allocations).
    #[test]
    fn approx_topk_accounting_total_is_a_compile_time_constant() {
        // Layout pins — a struct-layout change invalidates rows 5/7/12.
        assert_eq!(std::mem::size_of::<cms::SeriesKey>(), 16);
        assert_eq!(std::mem::size_of::<(u32, cms::SeriesKey)>(), 24);
        assert_eq!(std::mem::size_of::<InstantSeries>(), 32);
        // Capacity constants (the `with_capacity(R)` reservations).
        assert_eq!(cms::CMS_WIDTH, 27_183);
        assert_eq!(cms::CMS_DEPTH, 7);
        assert_eq!(cms::CMS_MAX_LABELS, 10_000);
        let label_slots = cms::CMS_MAX_LABELS as u64 + 1; // transient post-push size

        // Row 4: the exact `vec![0.0; W*D]` counter grid.
        let grid = u64::from(cms::CMS_DEPTH) * u64::from(cms::CMS_WIDTH) * 8;
        assert_eq!(grid, 1_522_248);
        // Row 6: hashbrown's `with_capacity(R)` table — `R*8/7` rounded
        // to the next power of two buckets, 8 B per u64 slot + 1 ctrl
        // byte per bucket + 16 trailing ctrl bytes.
        let buckets = (label_slots * 8).div_ceil(7).next_power_of_two();
        let observed = buckets * 8 + buckets + 16;
        assert_eq!(observed, 147_472);

        // The 13 rows (1-3 are the zero-allocation in-place/streaming
        // rows), each pinned to the doc-table figure on
        // `approx_topk_instant`.
        let rows: [(u64, u64); 10] = [
            (alloc_block_bytes(grid), 3_044_496),           // 4: CMS grid
            (alloc_block_bytes(24 * label_slots), 480_048), // 5: retention heap
            (alloc_block_bytes(observed), 294_944),         // 6: observed set
            (alloc_block_bytes(32 * label_slots), 640_064), // 7: retained output
            (1_024, 1_024),                                 // 8a: groups table
            (grown_alloc_bytes(8 * label_slots), 480_048),  // 8b: member indices
            (alloc_block_bytes(label_slots), 20_002),       // 9: keep
            (alloc_block_bytes(16 * label_slots), 320_032), // 10: candidates
            (alloc_block_bytes(16 * label_slots.div_ceil(2)), 160_032), // 11: sort scratch
            (grown_alloc_bytes(32 * label_slots), 1_920_192), // 12: selection output
        ];
        let mut total = 0u64;
        for (i, (computed, pinned)) in rows.iter().enumerate() {
            assert_eq!(computed, pinned, "accounting row {i} drifted");
            total += computed;
        }
        assert!(
            total <= 7_360_882,
            "approx_topk peak accounting total {total} exceeds the documented ceiling"
        );
    }

    #[test]
    fn alloc_block_bytes_covers_allocator_size_class_rounding_at_class_boundaries() {
        /// The worst retained block any mainstream allocator keeps for an
        /// `request`-byte request (see the test doc).
        fn worst_mainstream_retained(request: u64) -> u64 {
            let pow2_class = request.max(1).next_power_of_two();
            let glibc_chunk = (request + 8).div_ceil(16) * 16;
            pow2_class.max(glibc_chunk).max(32)
        }

        let sizes: &[u64] = &[
            1,
            8,
            16,
            17,
            24,
            31,
            32,
            33,
            47,
            48,
            63,
            64,
            65,
            96,
            127,
            128,
            129,
            192,
            255,
            256,
            257,
            511,
            512,
            513,
            1023,
            1024,
            1025,
            4095,
            4096,
            4097,
            65_535,
            65_536,
            65_537,
            1 << 20,
            (1 << 20) + 1,
        ];
        for &size in sizes {
            let charge = alloc_block_bytes(size);
            let worst = worst_mainstream_retained(size);
            assert!(
                charge >= worst,
                "alloc_block_bytes({size}) = {charge} under-counts a retained \
                 block of {worst}"
            );
            // The realloc peak: the grown buffer's request is ≤ 2 × size and
            // the old buffer of ≤ size bytes is still mapped — BOTH size-class-rounded.
            let grown = grown_alloc_bytes(size);
            let peak = worst_mainstream_retained(2 * size) + worst;
            assert!(
                grown >= peak,
                "grown_alloc_bytes({size}) = {grown} under-counts the realloc \
                 peak of {peak}"
            );
        }
        // Non-vacuous: at the class-boundary sizes the pre-round-7
        // request-size charge (`size.max(32)`) sits BELOW the retained block,
        // so removing the rounding turns the asserts above red.
        for &size in &[33u64, 65, 129, 257, 1025, 4097] {
            assert!(
                worst_mainstream_retained(size) > size.max(MIN_ALLOC_BYTES),
                "size {size} must straddle a class boundary for this test to \
                 catch a removed rounding"
            );
        }
    }

    /// Review round 5, finding 1: the charge sizes the rendered JSON by
    /// walking the SAME escape arms the renderer uses, so the two cannot
    /// drift. Covers every arm: the two-byte escapes, the `\u00xx` six-byte
    /// C0 expansion (the one the round-4 charge counted as ONE byte),
    /// verbatim ASCII, multi-byte UTF-8, empty strings and the empty set.
    #[test]
    fn rendered_labels_json_len_matches_the_renderer_byte_for_byte() {
        let cases: Vec<Vec<(Cow<'_, str>, Cow<'_, str>)>> = vec![
            vec![],
            vec![(Cow::Borrowed(""), Cow::Borrowed(""))],
            vec![(Cow::Borrowed("app"), Cow::Borrowed("checkout"))],
            // Every short escape.
            vec![(Cow::Borrowed("q"), Cow::Borrowed("\"\\\n\r\t\u{08}\u{0C}"))],
            // Every C0 byte that has no short escape ⇒ six bytes each.
            vec![(
                Cow::Borrowed("c0"),
                Cow::Owned((0u8..0x20).map(|b| b as char).collect::<String>()),
            )],
            // Multi-byte UTF-8 is copied verbatim at its own width.
            vec![
                (Cow::Borrowed("é"), Cow::Borrowed("日本語")),
                (Cow::Borrowed("emoji"), Cow::Borrowed("🚀🚀")),
            ],
            // A dense mixture across several pairs (comma punctuation).
            vec![
                (Cow::Borrowed("a"), Cow::Borrowed("1")),
                (Cow::Borrowed("b"), Cow::Owned("\u{1}x\"y".repeat(7))),
                (Cow::Borrowed("c"), Cow::Borrowed("plain")),
            ],
        ];
        for pairs in &cases {
            assert_eq!(
                rendered_labels_json_len(pairs),
                render_labels_json_sorted(pairs).len() as u64,
                "sized length must equal the rendered length for {pairs:?}"
            );
        }
    }

    /// AC10: the retention cap's over-cap error is `MetricRetention` and the
    /// collision-group cap's is `TsCollisionGroup` — two DISTINCT named 422
    /// reasons, never conflated.
    #[test]
    fn sliding_over_cap_errors_are_distinct_named_reasons() {
        let retention = ReadError::QueryTooBroad(TooBroadReason::MetricRetention {
            count: MAX_RETAINED_WINDOW_POINTS + 1,
            cap: MAX_RETAINED_WINDOW_POINTS,
        })
        .to_string();
        let collision = ReadError::QueryTooBroad(TooBroadReason::TsCollisionGroup {
            count: MAX_TS_COLLISION_GROUP + 1,
            cap: MAX_TS_COLLISION_GROUP,
            bytes: 1,
            bytes_cap: MAX_TS_COLLISION_GROUP_BYTES,
        })
        .to_string();
        assert!(retention.contains("concurrent sample"), "{retention}");
        assert!(collision.contains("same-nanosecond"), "{collision}");
        assert_ne!(retention, collision);
    }

    // -----------------------------------------------------------------
    // Issue #236 — the result-series cap.
    // -----------------------------------------------------------------

    fn n_vector(count: usize) -> QueryResult {
        QueryResult::Vector(
            (0..count)
                .map(|i| VectorSample {
                    labels: vec![("id".to_string(), i.to_string())],
                    value: i as f64,
                })
                .collect(),
        )
    }

    fn n_matrix(count: usize) -> QueryResult {
        QueryResult::Matrix(
            (0..count)
                .map(|i| MatrixSeries {
                    labels: vec![("id".to_string(), i.to_string())],
                    points: vec![(0, i as f64), (1, i as f64)],
                })
                .collect(),
        )
    }

    /// AC 2 — `ensure_result_series` counts TOP-LEVEL SERIES and uses the
    /// reference's own `> cap` test, so exactly `MAX_QUERY_SERIES` is
    /// served and `cap + 1` is refused. Both vector and matrix shapes,
    /// plus the histogram twins and the three pass-through variants.
    #[test]
    fn ensure_result_series_admits_exactly_the_cap_and_refuses_one_more() {
        let cap = MAX_QUERY_SERIES as usize;
        assert_eq!(cap, 500);

        for at in [n_vector(cap), n_matrix(cap)] {
            ensure_result_series(&at).expect("exactly the cap must be served");
        }
        for over in [n_vector(cap + 1), n_matrix(cap + 1)] {
            match ensure_result_series(&over) {
                Err(ReadError::QueryTooBroad(TooBroadReason::MetricSeries { cap: got })) => {
                    assert_eq!(got, MAX_QUERY_SERIES);
                }
                other => panic!("expected MetricSeries, got {other:?}"),
            }
        }

        // A matrix with FEW series but MANY points is not a breach — the
        // reference counts distinct series, never points.
        let deep = QueryResult::Matrix(vec![MatrixSeries {
            labels: vec![],
            points: (0..100_000).map(|k| (k, k as f64)).collect(),
        }]);
        ensure_result_series(&deep).expect("point count is not the series axis");

        // Non-metric shapes pass: log streams are bounded by the entries
        // limit instead, and scalar/string carry no series at all.
        for other in [
            QueryResult::Streams {
                items: Vec::new(),
                partial: false,
            },
            QueryResult::Scalar(1.0),
            QueryResult::String("x".to_string()),
        ] {
            ensure_result_series(&other).expect("non-metric shapes carry no series axis");
        }
    }

    /// Issue #605: over the cap, a drilldown request keeps the first 500
    /// series by its [`PartialOrder`] and gains the reference's warning;
    /// any other request is refused as before.
    #[test]
    fn over_the_cap_a_partial_request_keeps_the_first_500_by_its_order() {
        use super::super::order::SortDir;
        let warning = vec![
            "maximum number of series (500) reached for a single query; returning partial results"
                .to_string(),
        ];
        let ids = |result: &QueryResult| -> Vec<String> {
            let mut ids: Vec<String> = match result {
                QueryResult::Vector(v) => v.iter().map(|s| s.labels[0].1.clone()).collect(),
                QueryResult::Matrix(m) => m.iter().map(|s| s.labels[0].1.clone()).collect(),
                other => panic!("unexpected {other:?}"),
            };
            ids.sort();
            ids
        };
        let as_given = |result: &QueryResult| -> Vec<String> {
            match result {
                QueryResult::Vector(v) => v.iter().map(|s| s.labels[0].1.clone()).collect(),
                other => panic!("unexpected {other:?}"),
            }
        };
        let reversed = |result: QueryResult| match result {
            QueryResult::Vector(mut v) => {
                v.reverse();
                QueryResult::Vector(v)
            }
            QueryResult::Matrix(mut m) => {
                m.reverse();
                QueryResult::Matrix(m)
            }
            other => other,
        };
        let sorted = |mut ids: Vec<String>| {
            ids.sort();
            ids
        };
        let by_label =
            sorted((0..501).map(|i: usize| i.to_string()).collect::<Vec<_>>())[..500].to_vec();

        // At the cap: unchanged, no warning, partial or not.
        let mut warnings = Warnings::new();
        let at = truncate_or_refuse(n_vector(500), true, PartialOrder::Labels, &mut warnings)
            .expect("served");
        assert_eq!(at, n_vector(500));
        assert!(warnings.is_empty());

        // Over the cap, not partial: refused exactly as before.
        let mut warnings = Warnings::new();
        match truncate_or_refuse(n_matrix(501), false, PartialOrder::Labels, &mut warnings) {
            Err(ReadError::QueryTooBroad(TooBroadReason::MetricSeries { cap: 500 })) => {}
            other => panic!("expected MetricSeries, got {other:?}"),
        }
        assert!(warnings.is_empty());

        // Label order, vector and matrix.
        for input in [reversed(n_vector(501)), reversed(n_matrix(501))] {
            let mut warnings = Warnings::new();
            let got = truncate_or_refuse(input, true, PartialOrder::Labels, &mut warnings)
                .expect("partial");
            assert_eq!(ids(&got), by_label);
            assert_eq!(warnings.as_strings(), warning);
            // Every matrix series starts at step 0, so the reference stops
            // there: step 1's points go.
            if let QueryResult::Matrix(m) = &got {
                assert!(m.iter().all(|s| s.points.len() == 1 && s.points[0].0 == 0));
            }
        }

        // As given: the first 500 of the vector, in its own order.
        let mut warnings = Warnings::new();
        let got = truncate_or_refuse(
            reversed(n_vector(501)),
            true,
            PartialOrder::AsGiven,
            &mut warnings,
        )
        .expect("partial");
        assert_eq!(
            as_given(&got),
            (1..501)
                .rev()
                .map(|i: usize| i.to_string())
                .collect::<Vec<_>>()
        );

        // Step-major: series `i` first appears at step `i % 3` with value
        // `i`; series 600-602 first appear at step 2 with NaN. Steps 0 and 1
        // fill 400; step 2 fills the last 100 in the sort's direction, NaN
        // last, so no NaN series is kept.
        let step_major_input = |count: usize| {
            let mut matrix: Vec<MatrixSeries> = (0..count)
                .map(|i| MatrixSeries {
                    labels: vec![("id".to_string(), format!("{i:04}"))],
                    points: vec![((i % 3) as i64, i as f64), (9, 0.0)],
                })
                .collect();
            for i in 600..603 {
                matrix.push(MatrixSeries {
                    labels: vec![("id".to_string(), format!("{i:04}"))],
                    points: vec![(2, f64::NAN)],
                });
            }
            QueryResult::Matrix(matrix)
        };
        let step = |k: usize| -> Vec<usize> { (0..600).filter(|i| i % 3 == k).collect() };
        let fmt = |v: Vec<usize>| v.into_iter().map(|i| format!("{i:04}")).collect::<Vec<_>>();
        let mut want_desc: Vec<usize> = step(0);
        want_desc.extend(step(1));
        let mut want_asc = want_desc.clone();
        want_desc.extend(step(2).iter().rev().take(100));
        want_asc.extend(step(2).iter().take(100));
        for (dir, want) in [(SortDir::Desc, want_desc), (SortDir::Asc, want_asc)] {
            let mut warnings = Warnings::new();
            let got = truncate_or_refuse(
                step_major_input(600),
                true,
                PartialOrder::StepMajor(dir),
                &mut warnings,
            )
            .expect("partial");
            assert_eq!(ids(&got), sorted(fmt(want)), "{dir:?}");
            assert_eq!(warnings.as_strings(), warning);
            // The walk stops at step 2, so the step-9 point of every kept
            // series goes and its first point stays.
            let QueryResult::Matrix(kept) = &got else {
                panic!("a matrix");
            };
            for series in kept {
                let id: usize = series.labels[0].1.parse().expect("id");
                assert_eq!(
                    series.points,
                    vec![((id % 3) as i64, id as f64)],
                    "{dir:?} {id}"
                );
            }
        }

        // Without a sort, a matrix still admits by first step: 400 series of
        // steps 0 and 1, then step 2's first 100 by label set.
        let mut warnings = Warnings::new();
        let got = truncate_or_refuse(
            step_major_input(600),
            true,
            PartialOrder::Labels,
            &mut warnings,
        )
        .expect("partial");
        let mut want: Vec<usize> = step(0);
        want.extend(step(1));
        let mut third: Vec<String> = step(2).into_iter().map(|i| format!("{i:04}")).collect();
        third.extend((600..603).map(|i| format!("{i:04}")));
        third.sort();
        let mut want = fmt(want);
        want.extend(third.into_iter().take(100));
        assert_eq!(ids(&got), sorted(want));
    }

    /// AC 11's static companion, as an executable check rather than a
    /// review-time grep: `MAX_QUERY_SERIES` is read by
    /// `result_series_breach` and by NOTHING else in production source.
    /// (Issue #277 split that predicate out of `ensure_result_series`, so
    /// the per-variant skip path reads the breach as a value; both reads
    /// moved with it and the census count is unchanged.)
    ///
    /// This is the property the plan calls normative — a constant that is
    /// *currently* read once and one that *can only* be read once are
    /// different guarantees, and the second is what stops the next person
    /// reintroducing a mid-scan group cap.
    ///
    /// **Scope, stated because an unscoped conclusion from a scoped
    /// census is worthless:** every `.rs` file under
    /// `crates/pulsus-read/src/logql/`, RECURSIVELY, less the
    /// subdirectories `src/logql/mod.rs` declares `#[cfg(test)]`. The
    /// walk was flat until issue #302 and `template/` — twelve files of
    /// production source — sat outside it. What pins the set is
    /// [`assert_source_set_matches_the_directory`], which compares
    /// `SOURCES` against that walk at run time, so a file added to the
    /// region is a loud failure rather than a quiet reduction in scope.
    /// (This paragraph used to name a test that does not exist.)
    /// Truncated at each file's column-0 `#[cfg(test)]` marker — i.e.
    /// PRODUCTION source. Test code is deliberately
    /// out of scope: this very test reads the constant, and so does
    /// `ensure_result_series_admits_exactly_the_cap_and_refuses_one_more`.
    /// The counted unit is SOURCE LINES mentioning the identifier outside
    /// a comment or its own definition.
    #[test]
    fn max_query_series_is_read_in_exactly_one_place() {
        let sources = census_sources();

        let mut reads: Vec<String> = Vec::new();
        for (name, src) in sources {
            for (i, line) in production(src).lines().enumerate() {
                if !line.contains("MAX_QUERY_SERIES") {
                    continue;
                }
                let trimmed = line.trim();
                // The definition and doc/line comments are not reads.
                if trimmed.starts_with("///")
                    || trimmed.starts_with("//")
                    || trimmed.starts_with("pub const")
                {
                    continue;
                }
                reads.push(format!("{name}:{}: {trimmed}", i + 1));
            }
        }
        // Exactly two production lines mention it, both inside
        // `result_series_breach`: the `> cap` test and the returned cap.
        assert_eq!(
            reads.len(),
            2,
            "MAX_QUERY_SERIES must be read only by result_series_breach; found {reads:#?}"
        );
        for read in &reads {
            assert!(read.starts_with("charge.rs:"), "unexpected reader: {read}");
        }
        // ...and the deleted mid-scan group cap must not return, under
        // its own name, anywhere in the tree (tests included). The
        // needles are assembled at runtime so this test's OWN source does
        // not contain them — a literal here would match itself and the
        // assertion would fail for the wrong reason.
        // R5: the corrected scope sentence is ASSERTED, not merely
        // written — the old claim covered a tree the walk did not read.
        // Assembled at run time so this file does not match itself, the
        // pattern already used for the deleted-cap needles. It still
        // holds after issue #302 widened the walk: recursive over
        // `src/logql/` is not the whole tree either.
        let stale_scope = format!("the whole tree in which the symbol {} nameable", "is");
        assert!(
            !include_str!("charge.rs").contains(&stale_scope),
            "the census still claims a scope its walk does not have"
        );
        let deleted_cap = format!("MAX_CLIENT_AGG{}SERIES", '_');
        let deleted_field = format!("caps{}series", '.');
        for (name, src) in sources {
            assert!(
                !src.contains(&deleted_cap),
                "{name} still references the deleted mid-scan group cap"
            );
            assert!(
                !src.contains(&deleted_field),
                "{name} still reads a per-state series cap"
            );
        }
    }

    /// AC 30 — the query-text premise #236's derivation rests on is
    /// ENFORCED by this change, not assumed by it. #279 shipped the cap as
    /// an EXCLUSIVE maximum (`limits.rs:40` rejects `len >= cap`), so the
    /// boundary is pinned from BOTH sides: `cap - 1` accepted, `cap` and
    /// `cap + 1` rejected. Plan v14 phrases it as `cap + 1` only; asserting
    /// the accepted side too is what makes an off-by-one visible.
    #[test]
    fn the_query_text_cap_exists_is_finite_and_rejects_at_the_boundary() {
        let cap = pulsus_logql::MAX_QUERY_BYTES;
        assert!(cap > 0 && cap < usize::MAX, "the cap must be finite");
        assert_eq!(cap, 131_072);

        // A selector whose label VALUE is padded to hit an exact byte
        // length — valid LogQL at every length, so the only thing under
        // test is the admission check.
        let pad = |total: usize| {
            let (head, tail) = (r#"{a=""#, r#""}"#);
            format!(
                "{head}{}{tail}",
                "b".repeat(total - head.len() - tail.len())
            )
        };

        let ok = pad(cap - 1);
        assert_eq!(ok.len(), cap - 1);
        pulsus_logql::parse(&ok).expect("cap - 1 bytes must be accepted");

        for len in [cap, cap + 1] {
            let too_long = pad(len);
            assert_eq!(too_long.len(), len);
            match pulsus_logql::parse(&too_long) {
                Err(pulsus_logql::LogQlError::QueryTooLong {
                    len: got, cap: c, ..
                }) => {
                    assert_eq!((got, c), (len, cap));
                }
                other => panic!("{len} bytes must be rejected, got {other:?}"),
            }
        }
    }

    /// AC 30's second half — the feasible region's `aggs.len()` operand is
    /// `min(MAX_DEPTH, Q/4)`, read from BOTH constants rather than a
    /// literal, so neither can drift without this failing.
    ///
    /// `pulsus_logql::MAX_DEPTH` is `pub(crate)`, so the depth is read
    /// back from the typed error the parser actually raises rather than
    /// by widening another crate's API — which also pins the value the
    /// guard ENFORCES, not merely the one it declares.
    #[test]
    fn the_aggregation_depth_operand_reads_both_constants() {
        let query_bytes = pulsus_logql::MAX_QUERY_BYTES as u64;

        let too_deep = format!(
            "{}{}{}",
            "sum(".repeat(200),
            r#"count_over_time({a="b"}[1m])"#,
            ")".repeat(200)
        );
        assert!(too_deep.len() < pulsus_logql::MAX_QUERY_BYTES);
        let depth = match pulsus_logql::parse(&too_deep) {
            Err(pulsus_logql::LogQlError::RecursionLimitExceeded { limit, .. }) => limit as u64,
            other => panic!("expected RecursionLimitExceeded, got {other:?}"),
        };
        assert_eq!(depth, 64);

        // Every nesting level costs at least `sum(` — four bytes of text.
        let operand = depth.min(query_bytes / 4);
        assert_eq!(
            operand, depth,
            "at Q = {query_bytes} the parser depth is binding"
        );
    }

    /// B5 / AC 9, re-derived by issue #236 (AC 35) — `AggCaps::DEFAULT` is
    /// the SIX remaining constants verbatim (`series` is deleted: it was
    /// the mid-scan group cap, and #236 moved the 500 to the final result
    /// as `MAX_QUERY_SERIES`); `divided` keeps the per-field sum ≤ the
    /// single-query bound with every field ≥ 1 for all admissible `n`; and
    /// the backstop is still DERIVED, now landing on
    /// `MAX_TS_COLLISION_GROUP == 10_000` instead of 500 — a strictly
    /// PERMISSIVE re-derivation (the reference is unbounded there).
    #[test]
    fn agg_caps_default_is_the_constants_and_divides_soundly() {
        let whole_caps = AggCaps::DEFAULT;
        assert_eq!(whole_caps.group_bytes, MAX_CLIENT_AGG_GROUP_BYTES);
        assert_eq!(whole_caps.retention_points, MAX_RETAINED_WINDOW_POINTS);
        assert_eq!(whole_caps.quantile_values, MAX_QUANTILE_VALUES);
        assert_eq!(whole_caps.counter_values, MAX_COUNTER_VALUES);
        assert_eq!(whole_caps.collision_members, MAX_TS_COLLISION_GROUP);
        assert_eq!(whole_caps.collision_bytes, MAX_TS_COLLISION_GROUP_BYTES);
        assert_eq!(whole_caps.result_points, MAX_METRIC_RESULT_POINTS);
        assert_eq!(
            whole_caps.divided(1),
            whole_caps,
            "divided(1) must be byte-identical"
        );
        // The re-derivation, pinned to the SYMBOL and to the VALUE so a
        // future cap change cannot silently move the backstop.
        assert_eq!(whole_caps.min_field(), MAX_TS_COLLISION_GROUP);
        assert_eq!(whole_caps.min_field(), 10_000);
        assert_eq!(plan::MAX_VARIANT_SUB_STATES, whole_caps.min_field());
        for sub_states in 1..=plan::MAX_VARIANT_SUB_STATES {
            let divided = whole_caps.divided(sub_states);
            for (field, whole) in [
                (divided.group_bytes, whole_caps.group_bytes),
                (divided.retention_points, whole_caps.retention_points),
                (divided.quantile_values, whole_caps.quantile_values),
                (divided.counter_values, whole_caps.counter_values),
                (divided.collision_members, whole_caps.collision_members),
                (divided.collision_bytes, whole_caps.collision_bytes),
                (divided.result_points, whole_caps.result_points),
            ] {
                assert!(field >= 1, "divided({sub_states}) floored a cap to 0");
                assert!(
                    field * sub_states <= whole,
                    "divided({sub_states}) sum exceeds the whole"
                );
            }
        }
        // B12 — the collision staging caps are divided like every other
        // field (the fourth N-multiplied allocation, #221 Δ3.3).
        assert_eq!(
            whole_caps.divided(2).collision_bytes,
            MAX_TS_COLLISION_GROUP_BYTES / 2
        );
        assert_eq!(
            whole_caps.divided(2).collision_members,
            MAX_TS_COLLISION_GROUP / 2
        );
        // Issue #236 §4: the result-point cap divides like every other
        // field, so a `variants(...)` query's sub-states SUM to the
        // single-query bound rather than each getting the whole of it.
        assert_eq!(
            whole_caps.divided(2).result_points,
            MAX_METRIC_RESULT_POINTS / 2
        );

        // The hand-written field lists above are the census's weak point:
        // a NEW cap added to `AggCaps` would be divided by `divided` and
        // ignored here. Destructuring is what makes that a build failure
        // — add a field and this stops compiling until it is listed.
        let AggCaps {
            group_bytes: _,
            retention_points: _,
            quantile_values: _,
            counter_values: _,
            collision_members: _,
            collision_bytes: _,
            result_points: _,
        } = whole_caps;
    }

    // -----------------------------------------------------------------
    // Issue #260 — the composed bound.
    // -----------------------------------------------------------------

    /// AC 2 — the total is its TERMS, not a written-down number. Both
    /// constants are pinned to their decimal values (so a change is
    /// visible in the diff and in the docs that quote them) AND
    /// recomputed from the caps, the multiplicities and the slot widths
    /// (so raising any cap, widening any slot or changing a listed
    /// multiplicity MOVES the number rather than leaving the two out of
    /// step).
    ///
    /// What it does NOT catch, said plainly: a counter that was never
    /// listed. `the_plurality_table_mirrors_every_agg_caps_axis` and
    /// `every_cap_read_is_enumerated` are what close that.
    #[test]
    fn the_composed_bound_equals_its_terms() {
        // The slot widths the derivation prices, pinned explicitly: a
        // struct that widens moves the bound, and a bound that did not
        // move would be wrong.
        assert_eq!(RETENTION_POINT_BYTES, 32);
        assert_eq!(QUANTILE_VALUE_BYTES, 8);
        assert_eq!(COUNTER_VALUE_BYTES, 16);
        assert_eq!(size_of::<VectorAccum>(), 24);
        assert_eq!(size_of::<KSel>(), 24);
        assert_eq!(RESULT_POINT_SLOT_BYTES, [16, 24]);

        // Every term, recomputed here from the CAPS and the declared
        // multiplicity — independently of `leaf_retained_bytes`, and one
        // per `AggCaps` axis so a missing term is a missing line here.
        let group_bytes = LEAF_COUNTERS.group_bytes * MAX_CLIENT_AGG_GROUP_BYTES;
        let retention = LEAF_COUNTERS.retention_points
            * alloc_block_bytes(MAX_RETAINED_WINDOW_POINTS * RETENTION_POINT_BYTES);
        let quantile = LEAF_COUNTERS.quantile_values
            * alloc_block_bytes(MAX_QUANTILE_VALUES * QUANTILE_VALUE_BYTES);
        let counter = LEAF_COUNTERS.counter_values
            * alloc_block_bytes(MAX_COUNTER_VALUES * COUNTER_VALUE_BYTES);
        // The count cap's members are priced by `collision_bytes` in the
        // same guard, so its own term is zero BY DERIVATION, not by
        // omission.
        let collision_members = LEAF_COUNTERS
            .collision_members
            .saturating_mul(COLLISION_MEMBER_BYTES);
        let collision_bytes = LEAF_COUNTERS.collision_bytes * MAX_TS_COLLISION_GROUP_BYTES;
        let result_points: u64 = RESULT_POINT_SLOT_BYTES
            .iter()
            .map(|w| alloc_block_bytes(MAX_METRIC_RESULT_POINTS * w))
            .sum();
        assert_eq!(group_bytes, 536_870_912);
        assert_eq!(retention, 256_000_000);
        assert_eq!(quantile, 64_000_000);
        assert_eq!(counter, 128_000_000);
        assert_eq!(collision_members, 0);
        assert_eq!(collision_bytes, 8_388_608);
        assert_eq!(result_points, 960_000_000);
        assert_eq!(
            MAX_LEAF_RETAINED_BYTES,
            group_bytes
                + retention
                + quantile
                + counter
                + collision_members
                + collision_bytes
                + result_points,
            "the leaf bound must equal the sum of its terms"
        );
        assert_eq!(MAX_LEAF_RETAINED_BYTES, 1_953_259_520);

        // The query bound sums every RESULT budget (issue #312 added the
        // streams term beside the metric leaf) plus exactly ONE row's
        // per-row output budgets — BOTH of them (issue #287 review round
        // 1, finding 2: #260's free-standing `+ template` addend lost the
        // json key ledger).
        assert_eq!(
            MAX_QUERY_RETAINED_BYTES,
            MAX_LEAF_RETAINED_BYTES
                + MAX_STREAMS_RESULT_BYTES
                + crate::logql::template::MAX_TEMPLATE_RENDER_BYTES
                + crate::logql::pipeline::MAX_JSON_FLATTEN_KEY_BYTES
        );
        assert_eq!(MAX_QUERY_RETAINED_BYTES, 3_161_219_072);

        // The variants leaf is strictly smaller, so the sum above really
        // is an upper bound for it too: its fan-out counter shares the
        // group-byte ceiling, its sub-states divide every cap, and it
        // never attaches a fold.
        let variants_leaf = crate::logql::variants::MAX_VARIANT_FANOUT_STATE_BYTES
            + MAX_CLIENT_AGG_GROUP_BYTES
            + alloc_block_bytes(MAX_METRIC_RESULT_POINTS * RESULT_POINT_SLOT_BYTES[0])
            + alloc_block_bytes(MAX_RETAINED_WINDOW_POINTS * RETENTION_POINT_BYTES)
            + alloc_block_bytes(MAX_QUANTILE_VALUES * QUANTILE_VALUE_BYTES)
            + alloc_block_bytes(MAX_COUNTER_VALUES * COUNTER_VALUE_BYTES)
            + MAX_TS_COLLISION_GROUP_BYTES;
        assert_eq!(variants_leaf, 1_377_259_520);
        assert!(
            variants_leaf < MAX_LEAF_RETAINED_BYTES,
            "the variants leaf must be inside the stated bound"
        );
    }

    /// Review round 1, finding 2 — the structural half of the
    /// completeness claim, and the one the first version lacked.
    ///
    /// `AggCaps` is, by its own contract (issue #221), EVERY per-query
    /// retention cap in one place. Destructuring both it and
    /// [`CounterPlurality`] with explicit field lists means a cap added
    /// to `AggCaps` stops this file compiling until it is given a
    /// multiplicity and a term — the compiler, not a reviewer, is what
    /// keeps the enumeration complete over the cap axes.
    #[test]
    fn the_plurality_table_mirrors_every_agg_caps_axis() {
        let AggCaps {
            group_bytes: cap_group_bytes,
            retention_points: cap_retention_points,
            quantile_values: cap_quantile_values,
            counter_values: cap_counter_values,
            collision_members: cap_collision_members,
            collision_bytes: cap_collision_bytes,
            result_points: cap_result_points,
        } = AggCaps::DEFAULT;
        let CounterPlurality {
            group_bytes,
            retention_points,
            quantile_values,
            counter_values,
            collision_members,
            collision_bytes,
            result_points,
        } = LEAF_COUNTERS;

        // Every axis carries at least one live counter — a zero would
        // mean an unpriced cap, which is the omission this test exists
        // to make impossible.
        for (axis, cap, plurality) in [
            ("group_bytes", cap_group_bytes, group_bytes),
            ("retention_points", cap_retention_points, retention_points),
            ("quantile_values", cap_quantile_values, quantile_values),
            ("counter_values", cap_counter_values, counter_values),
            (
                "collision_members",
                cap_collision_members,
                collision_members,
            ),
            ("collision_bytes", cap_collision_bytes, collision_bytes),
            ("result_points", cap_result_points, result_points),
        ] {
            assert!(cap > 0, "{axis}: a zero cap is not a cap");
            assert!(
                plurality >= 1,
                "{axis}: every AggCaps axis needs at least one enumerated counter"
            );
        }
    }

    /// Issue #287 review round 1, finding 2 — the same structural claim
    /// one layer up, on the axis #260 left as a free-standing addend.
    ///
    /// [`RowBudgets`] is destructured here, in [`row_budget_ceiling`]
    /// (whose `match` over [`super::super::pipeline::RowBudget`] is
    /// exhaustive) and in [`row_retained_bytes`], so a per-row ledger
    /// cannot reach the 422 surface without also reaching the total.
    /// This test adds what the compiler cannot say: that every field is
    /// a REAL ceiling and that the total is their sum, so a field
    /// silently zeroed — the arithmetic way to drop a term while keeping
    /// the destructure — still fails.
    #[test]
    fn every_per_row_budget_is_a_term_of_the_query_bound() {
        let RowBudgets {
            template_render,
            json_flatten_keys,
        } = ROW_BUDGETS;
        for (name, ceiling) in [
            ("template_render", template_render),
            ("json_flatten_keys", json_flatten_keys),
        ] {
            assert!(ceiling > 0, "{name}: a zero ceiling is not a ceiling");
        }
        assert_eq!(
            template_render,
            crate::logql::template::MAX_TEMPLATE_RENDER_BYTES
        );
        assert_eq!(
            json_flatten_keys,
            crate::logql::pipeline::MAX_JSON_FLATTEN_KEY_BYTES
        );
        assert_eq!(
            MAX_QUERY_RETAINED_BYTES - result_retained_bytes(),
            template_render + json_flatten_keys,
            "the query bound's row term must be the sum of every per-row budget"
        );
        assert_eq!(template_render + json_flatten_keys, 134_217_728);
    }

    /// AC 11 (issue #312) — the derivation stays ENUMERATED across the
    /// result term too. Both tables are DESTRUCTURED, so a new
    /// [`ResultBudgets`] field without a term in [`result_retained_bytes`]
    /// is a build failure rather than a silently missing summand — the
    /// [`RowBudgets`] shape, adopted here for the reason #287 gave: a
    /// free-standing addend is exactly what let a shipped ledger go
    /// unpublished.
    #[test]
    fn every_result_budget_is_a_term_of_the_query_bound() {
        let ResultBudgets {
            metric_leaf,
            streams_result,
        } = RESULT_BUDGETS;
        let RowBudgets {
            template_render,
            json_flatten_keys,
        } = ROW_BUDGETS;
        assert_eq!(metric_leaf, MAX_LEAF_RETAINED_BYTES);
        assert_eq!(streams_result, MAX_STREAMS_RESULT_BYTES);
        assert_eq!(
            MAX_QUERY_RETAINED_BYTES,
            metric_leaf + streams_result + template_render + json_flatten_keys,
            "the query bound must be the sum of every result AND per-row budget"
        );
        assert_eq!(MAX_QUERY_RETAINED_BYTES, 3_161_219_072);
    }

    /// AC 12 (issue #312) — the owner-required module-doc sentence
    /// exists, read back from the committed source so deleting it fails a
    /// check rather than merely losing a comment. ONE sentence must carry
    /// all three of `retained`, `stats.bytes` and
    /// `MAX_STREAMS_RESULT_BYTES`: the divergence is only stated if the
    /// three are stated together.
    #[test]
    fn the_module_doc_states_the_retained_vs_wire_divergence() {
        let src = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logql/charge.rs"),
        )
        .expect("charge.rs readable");
        // The `//!` header only — a `///` item doc would not be the
        // module-level statement the ruling asked for.
        let header: String = src
            .lines()
            .take_while(|l| l.starts_with("//!") || l.trim().is_empty())
            .map(|l| l.trim_start_matches("//!").trim())
            .collect::<Vec<_>>()
            .join(" ");
        // Split on a period followed by whitespace, so `stats.bytes`
        // survives intact.
        let sentences: Vec<&str> = header.split(". ").collect();
        assert!(
            sentences.iter().any(|s| s.contains("retained")
                && s.contains("stats.bytes")
                && s.contains("MAX_STREAMS_RESULT_BYTES")),
            "charge.rs's module doc has no single sentence stating that the cap is RETAINED \
             bytes while the observable guarantee is stats.bytes — issue #312's required \
             unit-divergence statement"
        );
    }

    /// AC 8 — the published bound is the SHIPPED one. `docs/features.md`
    /// quotes both constants, and a number a doc quotes is a number that
    /// drifts, so it is read back from the committed file and compared
    /// against the derivation.
    ///
    /// Also pins the two documentation corrections issue #260 made in
    /// passing: the variants fan-out budget is 256 MiB (it was documented
    /// as 64 MiB, which source never said), and the ledger's
    /// `template-output-budget` entry describes a per-ROW lifetime.
    #[test]
    fn the_docs_quote_the_shipped_bound() {
        /// `1828368384` → `"1,828,368,384"`, the spelling the docs use.
        fn grouped(mut number: u64) -> String {
            let mut parts = Vec::new();
            while number >= 1_000 {
                parts.push(format!("{:03}", number % 1_000));
                number /= 1_000;
            }
            parts.push(number.to_string());
            parts.reverse();
            parts.join(",")
        }

        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let features =
            std::fs::read_to_string(root.join("docs/features.md")).expect("features.md readable");
        for constant in [
            MAX_LEAF_RETAINED_BYTES,
            MAX_STREAMS_RESULT_BYTES,
            MAX_QUERY_RETAINED_BYTES,
        ] {
            let spelled = grouped(constant);
            assert!(
                features.contains(&spelled),
                "docs/features.md does not quote {spelled} — the published bound has drifted \
                 from the derived one"
            );
        }
        // AC 13 (issue #312): the streams term is now a TERM of the
        // published figure, so the residual list must stop naming it as
        // something the figure does not cover.
        let residuals = features
            .split("Stated residuals, not covered by this figure:")
            .nth(1)
            .and_then(|s| s.split_once("\n\n").map(|(head, _)| head))
            .expect("features.md still lists the retained-byte residuals");
        assert!(
            !residuals.contains("#312"),
            "docs/features.md still lists #312 as a residual this bound does not cover, but \
             MAX_STREAMS_RESULT_BYTES is now one of its terms"
        );
        // The stale variants-fan-out figure, corrected here.
        assert!(
            !features.contains("one 64 MiB budget before each allocation"),
            "docs/features.md still calls the variants fan-out budget 64 MiB; source says \
             {}",
            super::super::variants::MAX_VARIANT_FANOUT_STATE_BYTES
        );

        let ledger =
            std::fs::read_to_string(root.join("docs/benchmarks/logs-differential-ledger.md"))
                .expect("ledger readable");
        assert!(ledger.contains("cumulative per-ROW budget"));
        assert!(
            !ledger.contains("cumulative per-render budget"),
            "the ledger still describes the pre-#260 per-render lifetime"
        );
    }

    /// The [`MAX_LEAF_RETAINED_BYTES`] doc block, read back out of the
    /// committed source. Everything from the first `///` line above the
    /// `pub const` to the `pub const` itself — an unambiguous region, so
    /// the assertions below name one artifact rather than "the paragraph".
    fn leaf_retained_doc_block() -> String {
        let src = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logql/charge.rs"),
        )
        .expect("charge.rs readable");
        let lines: Vec<&str> = src.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.starts_with("pub const MAX_LEAF_RETAINED_BYTES"))
            .expect("MAX_LEAF_RETAINED_BYTES is declared");
        let mut start = at;
        while start > 0 && lines[start - 1].trim_start().starts_with("///") {
            start -= 1;
        }
        assert!(start < at, "MAX_LEAF_RETAINED_BYTES has no doc block");
        lines[start..at]
            .iter()
            .map(|l| l.trim().trim_start_matches("///").trim())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Issue #241 AC 13, first half — the CORRECTED residual paragraph.
    ///
    /// Two things this pins, both of which an earlier revision got wrong:
    /// the SQL-path clause #257 was cited under is gone (that arm is
    /// removed as unreachable, not charged), and the post-aggregation cap
    /// is described as a per-NODE bound on BYTES with no term-count bound
    /// — the shape the round-14 retraction settled on after two quoted
    /// term counts both turned out to be stale.
    ///
    /// A MISSING phrase is a definite failure, which is why this half is a
    /// phrase check. It is **not** a truth check: no mechanism here gates
    /// whether the prose beside these phrases is correct, and the
    /// substring census that tried to (a "must not contain 435" negative)
    /// was withdrawn precisely because a restatement passes it.
    #[test]
    fn the_leaf_retained_residual_states_the_per_node_byte_bound() {
        let doc = leaf_retained_doc_block();
        for phrase in [
            "per binary/aggregation NODE",
            "bytes, not series count",
            "no term-count bound",
        ] {
            assert!(
                doc.contains(phrase),
                "MAX_LEAF_RETAINED_BYTES' doc block no longer states {phrase:?} — the \
                 post-aggregation bound is being described as something other than a per-node \
                 byte cap"
            );
        }
        assert!(
            !doc.contains("#257 on the SQL path"),
            "the residual paragraph still charges #257 to the SQL path, but that arm is \
             removed as unreachable — there is nothing there to be uncharged"
        );
    }

    /// Issue #241 AC 13, second half — **the load-bearing one: a RELATION
    /// between two artifacts.**
    ///
    /// The post-aggregation audit row NAMES the shipped gate that
    /// establishes its property, and this test asserts a function of that
    /// exact name exists in the witness file. The row's claim is thereby
    /// pinned to a live gate rather than to its own wording: renaming or
    /// deleting the gate reddens the audit table.
    ///
    /// **The gate name is read out of the row, never restated here** — a
    /// literal in this test would be a second declaration that could
    /// disagree with the row and still compile.
    ///
    /// **What this does NOT do.** It guarantees the audit row points at a
    /// gate that exists. It does not guarantee the prose beside it is
    /// true. No mechanism in this module gates prose truth and none is
    /// implied by this test's presence.
    #[test]
    fn the_post_aggregation_audit_row_names_a_gate_that_exists() {
        let src = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logql/charge.rs"),
        )
        .expect("charge.rs readable");
        let row = src
            .lines()
            .find(|l| l.contains("| post-aggregation selection/grouping keys"))
            .expect("the audit table still carries the post-aggregation row");
        let marker = "**Gate:** `";
        let rest = row
            .split_once(marker)
            .map(|(_, r)| r)
            .unwrap_or_else(|| panic!("the post-aggregation audit row names no gate: {row}"));
        let gate = rest
            .split_once('`')
            .map(|(name, _)| name)
            .unwrap_or_else(|| panic!("the audit row's gate name is unterminated: {row}"));
        assert!(
            !gate.is_empty() && gate.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'),
            "the audit row's gate name is not an identifier: {gate:?}"
        );
        let witness = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/logql_post_agg_witness.rs"),
        )
        .expect("the post-aggregation witness is readable");
        assert!(
            witness.contains(&format!("fn {gate}(")),
            "the post-aggregation audit row names `{gate}` as the gate establishing its \
             property, and no such function exists in tests/logql_post_agg_witness.rs"
        );
    }

    /// AC 1 — the multiplicity table is not a claim, it is a CENSUS: the
    /// first argument of every production call to the four charge gates
    /// is extracted from source and matched against a pinned list, so a
    /// counter added anywhere in the flat `src/logql/` region either
    /// appears here or fails the test by name.
    ///
    /// **Scope**, stated because an unscoped conclusion from a scoped
    /// census is worthless: the same RECURSIVE `src/logql/**/*.rs`
    /// PRODUCTION region `max_query_series_is_read_in_exactly_one_place`
    /// walks — reusing its `SOURCES` list, its directory guard and its
    /// `#[cfg(test)]` truncation. `template/` is inside it as of issue
    /// #302 and holds no charge site, which is now a MEASURED result
    /// rather than the assertion it was while the walk could not see the
    /// directory; `testkit/` is excluded as test-only, derived from its
    /// `#[cfg(test)] mod` declaration. The directory guard is what stops
    /// the region shrinking silently.
    ///
    /// Fails CLOSED: an occurrence whose first argument is not in the
    /// pinned list is a failure naming the file and the token, not a
    /// silent omission.
    #[test]
    fn every_charge_counter_is_enumerated() {
        /// `(file, gate, first argument, occurrences)` — one row per
        /// distinct counter expression. The counters this sums to are
        /// [`LEAF_COUNTERS`]; see its table for which are simultaneously
        /// live.
        const EXPECTED: &[(&str, &str, &str, usize)] = &[
            // `ClientAggState::group_bytes` (instant, ×3: the
            // label-group and fingerprint-group arms plus issue #344's
            // equal-timestamp staging flush, which creates label groups
            // out of the SAME arm's staged rows and so charges the same
            // counter in the same units) and `RangeSlideState::
            // group_bytes` (range, ×2: the non-mutating `series_out` and
            // mutating `groups` arms).
            (
                "client_agg.rs",
                "charge_group_bytes",
                "&mut self.group_bytes",
                5,
            ),
            // `ReduceFold::group_bytes` XOR `SelectFold::group_bytes`,
            // reached through `charged_group_key`'s `&mut u64` parameter.
            ("fold.rs", "charge_group_bytes", "charged", 1),
            // `RangeSlideState::result_points` (×3: the two slider
            // creations and the absent-series emit).
            (
                "client_agg.rs",
                "charge_result_points",
                "&mut self.result_points",
                3,
            ),
            // `ReduceFold::slots` XOR `SelectFold::slots`, through the
            // `let charged = &mut self.slots` local (×3: the two dense
            // vectors and `SelectFold`'s per-candidate slot).
            ("fold.rs", "charge_result_points", "charged", 3),
            // `RangeSlideState::retained`, through `&mut u64` parameters
            // and the `let retained = &mut self.retained` local.
            ("client_agg.rs", "charge_retention", "retained", 4),
            // Issue #249: `PushdownInstantGroups::charged`, the SQL-pushdown
            // instant path's re-grouping map. A further XOR arm of
            // `MAX_CLIENT_AGG_GROUP_BYTES` — it runs only when
            // `client == None`, which is mutually exclusive with both
            // `MetricAggState` arms and with the variants path — so
            // `LEAF_COUNTERS.group_bytes` stays 2 and
            // `MAX_LEAF_RETAINED_BYTES` is unmoved.
            // Issue #507 (W2): `PushdownRangeGroups::charged`, the
            // SQL-pushdown BUCKETED RANGE path's re-grouping map (x3: the
            // dense series arm of issue #624, and the sparse arm's series and
            // grid-point charges at a range equal to the step, which charge
            // the same counter in the same units). A
            // further XOR arm of the same cap for the same reason: it runs
            // only when `client == None` AND `step_ns.is_some()`, which
            // excludes the instant pushdown arm above it as well as both
            // `MetricAggState` arms and the variants path. So
            // `LEAF_COUNTERS.group_bytes` stays 2 and
            // `MAX_LEAF_RETAINED_BYTES` is unmoved.
            // Issue #624 part 2: x5 — the staged mode's per-fingerprint and
            // per-label-set series, charged what today's route charges the
            // same series. Same counter, same cap, and still an XOR arm: the
            // staged fold is dropped before today's route runs on a refusal
            // or a memory failure, and runs only when `value` is `Staged`.
            (
                "exec/pushdown_instant.rs",
                "charge_group_bytes",
                "&mut self.charged",
                1,
            ),
            (
                "exec/pushdown_range.rs",
                "charge_group_bytes",
                "&mut self.charged",
                5,
            ),
            // Issue #624: `PushdownRangeGroups::points`, the bucketed range
            // path's dense slots, one grid's width per series. A further XOR
            // arm of `MAX_METRIC_RESULT_POINTS`: it runs only when
            // `client == None` and `step_ns.is_some()`, where no slider and
            // no fold is live. So `LEAF_COUNTERS` and
            // `MAX_LEAF_RETAINED_BYTES` are unmoved.
            // Issue #624 part 2: x4 — the staged mode's two series kinds and
            // `absent_over_time`'s one grid at finish, under the same XOR.
            (
                "exec/pushdown_range.rs",
                "charge_result_points",
                "&mut self.points",
                4,
            ),
            // Issue #624, part 4: `ReducedFold::charged` and
            // `ReducedFold::points`, one charge each at a new series, as
            // today's route charges the same series. A further XOR arm of
            // both caps: the fold is dropped before today's route starts.
            ("reduce.rs", "charge_group_bytes", "&mut self.charged", 1),
            ("reduce.rs", "charge_result_points", "&mut self.points", 1),
            // `VariantsAggState::charged` / `VariantArena::charged`.
            ("variants.rs", "charge_fanout_bytes", "&mut charged", 3),
            // The plan-time continuation of the SAME fan-out counter.
            ("plan.rs", "charge_fanout_bytes", "charged", 1),
            ("plan.rs", "charge_fanout_bytes", "&mut charged", 1),
        ];
        const GATES: &[&str] = &[
            "charge_group_bytes",
            "charge_result_points",
            "charge_retention",
            "charge_fanout_bytes",
        ];

        let sources = census_sources();
        let mut found: Vec<(&str, &str, String)> = Vec::new();
        for (name, src) in sources {
            // Whitespace-normalised so a multi-line call's first argument
            // is on the same "line" as its gate — the call sites are
            // rustfmt-wrapped, so a line-oriented scan would see the gate
            // and the argument separately.
            let compact = compact_ws(&code_only(production(src)));
            for gate in GATES {
                let needle = format!("{gate}(");
                let mut at = 0usize;
                while let Some(i) = compact[at..].find(&needle) {
                    let start = at + i;
                    at = start + needle.len();
                    // `discharge_<gate>` ends in an identifier character,
                    // so the preceding byte separates a call from a
                    // longer name that merely contains one.
                    let prev = compact[..start].chars().next_back().unwrap_or(' ');
                    if prev.is_alphanumeric() || prev == '_' {
                        continue;
                    }
                    // The definition is not a call.
                    if compact[..start].ends_with("fn ") {
                        continue;
                    }
                    found.push((name, gate, first_argument(&compact[at..])));
                }
            }
        }

        // Every occurrence must be a KNOWN counter — an unknown token is
        // a new counter, which changes the bound.
        for (file, gate, arg) in &found {
            assert!(
                EXPECTED
                    .iter()
                    .any(|(f, g, a, _)| f == file && g == gate && a == arg),
                "unenumerated {gate} counter in {file}: first argument {arg:?} — a new \
                 counter against a shipped cap changes MAX_LEAF_RETAINED_BYTES; add it to \
                 `LEAF_COUNTERS` and to this census"
            );
        }
        // ...and every pinned counter must still exist, at its count.
        for (file, gate, arg, count) in EXPECTED {
            let seen = found
                .iter()
                .filter(|(f, g, a)| f == file && g == gate && a == arg)
                .count();
            assert_eq!(
                seen, *count,
                "{file}: {gate}({arg}) occurs {seen}×, expected {count}×"
            );
        }
        assert_eq!(
            found.len(),
            EXPECTED.iter().map(|(_, _, _, n)| n).sum::<usize>(),
            "the census and the pinned table disagree on the total: {found:#?}"
        );

        // The INDIRECTIONS the census cannot see through (the fold passes
        // a parameter and a local, not a field), pinned by count so a
        // third fold counter cannot hide behind the same token.
        let fold = compact_ws(&code_only(production(include_str!("fold.rs"))));
        assert_eq!(
            fold.matches("&mut self.group_bytes").count(),
            LEAF_COUNTERS.group_bytes as usize,
            "fold.rs must route exactly the enumerated group-byte counters into \
             `charged_group_key`"
        );
        assert_eq!(
            fold.matches("&mut self.slots").count(),
            LEAF_COUNTERS.result_points as usize,
            "fold.rs must route exactly the enumerated slot counters into `charge_result_points`"
        );
    }

    /// Review round 1, finding 2 — a source-derived TRIPWIRE over cap
    /// enforcement. Not a proof: it matches literal `caps.<field>`
    /// tokens, so a destructured or aliased read evades it (review round
    /// 2). What is proved by the compiler is that every axis has a
    /// multiplicity and a term — see
    /// `the_plurality_table_mirrors_every_agg_caps_axis` and the
    /// destructure inside [`leaf_retained_bytes`].
    ///
    /// The gate census below can only see counters that pass through one
    /// of the four charge FUNCTIONS. `ClientAggState::quantile_values`
    /// and `counter_values` do not: they compare inline
    /// (`self.x > self.caps.x`), which is exactly how they escaped the
    /// first version of [`LEAF_COUNTERS`].
    ///
    /// This census is derived from the one thing every enforcement has
    /// in common, gated or not: **enforcing a cap means READING one.**
    /// Every production read of an [`AggCaps`] field in the flat
    /// `src/logql/` region is enumerated here, with the counter it
    /// enforces named. A new counter — inline, gated, in a new struct or
    /// a new file — must read a cap, so it lands in this table or fails
    /// the test by name.
    ///
    /// (`caps.name(...)` in `pipeline.rs` is a regex captures binding,
    /// not an `AggCaps` field; the scan matches only the seven field
    /// names, so it is not a special case.)
    #[test]
    fn every_cap_read_is_enumerated() {
        /// `(file, AggCaps field, reads, the counter each read enforces)`.
        const EXPECTED: &[(&str, &str, usize, &str)] = &[
            // 4 reads feed `charge_group_bytes` (2 in `ClientAggState`,
            // 2 in `RangeSlideState`); the 5th hands the cap to the fold
            // at `attach_fold`, which is the SECOND counter.
            (
                "client_agg.rs",
                "group_bytes",
                6,
                "ClientAggState::group_bytes | RangeSlideState::group_bytes | the fold's cap",
            ),
            // Issue #249: the SQL-pushdown instant path's re-grouping cap
            // read — the SAME cap and the SAME named 422 the client paths
            // use, so a query's refusal surface does not depend on how it
            // routed. XOR with both `MetricAggState` arms (see
            // `CounterPlurality`), so the composed bound is unmoved.
            // Issue #624: the bucketed range fold reads it three times — at a
            // new dense series, and at a new sparse series and a new sparse
            // grid point when the range equals the step — and part 2's staged
            // mode twice more, at a new per-fingerprint and a new
            // per-label-set series.
            (
                "exec/pushdown_instant.rs",
                "group_bytes",
                1,
                "PushdownInstantGroups::charged",
            ),
            (
                "exec/pushdown_range.rs",
                "group_bytes",
                5,
                "PushdownRangeGroups::charged",
            ),
            // Issue #624: the bucketed range fold's dense slots, one grid's
            // width per series. XOR with the slider and the fold (see the
            // charge census), so `LEAF_COUNTERS` is unmoved. Part 2's
            // staged mode reads it three times more: its two series kinds
            // and `absent_over_time`'s grid at finish.
            (
                "exec/pushdown_range.rs",
                "result_points",
                4,
                "PushdownRangeGroups::points",
            ),
            // Issue #624, part 4: the reduced fold's new-series charges, XOR
            // with today's route (the fold is dropped before it starts).
            (
                "reduce.rs",
                "group_bytes",
                1,
                "ReducedFold::charged (issue #624, part 4)",
            ),
            (
                "reduce.rs",
                "result_points",
                1,
                "ReducedFold::points (issue #624, part 4)",
            ),
            // Issue #249 cost work: 2 -> 3. `fan_out_sample_base`'s HIT
            // path accumulates straight into the cached group and so
            // reads the cap itself, where the MISS path reaches it
            // through `fan_out_sample`. Same counter
            // (`RangeSlideState::retained`), same cap, one more read
            // site — `LEAF_COUNTERS` is unmoved.
            (
                "client_agg.rs",
                "retention_points",
                3,
                "RangeSlideState::retained",
            ),
            (
                "client_agg.rs",
                "quantile_values",
                2,
                "ClientAggState::quantile_values (INLINE — no gate function)",
            ),
            (
                "client_agg.rs",
                "counter_values",
                2,
                "ClientAggState::counter_values (INLINE — no gate function)",
            ),
            // Issue #344: `ClientAggState::pending` joins
            // `RangeSlideState::coll` on BOTH collision axes. The two
            // buffers hold the same kind of thing — one equal-timestamp
            // run staged so it can be ordered before it is folded — and
            // are deliberately bounded by the same cap and the same named
            // 422; the instant one's run is the wider `(timestamp)` group
            // because cross-stream order is what it exists for.
            (
                "client_agg.rs",
                "collision_members",
                4,
                "RangeSlideState::coll member count | ClientAggState::pending",
            ),
            (
                "client_agg.rs",
                "collision_bytes",
                4,
                "RangeSlideState::coll_bytes | ClientAggState::pending_bytes",
            ),
            (
                "client_agg.rs",
                "result_points",
                4,
                "RangeSlideState::result_points | the fold's cap",
            ),
        ];

        let fields = [
            "group_bytes",
            "retention_points",
            "quantile_values",
            "counter_values",
            "collision_members",
            "collision_bytes",
            "result_points",
        ];
        // The scan's field list must BE `AggCaps`'s. Destructuring is
        // what makes a new cap a compile error here rather than a field
        // this census silently never looks for.
        let AggCaps {
            group_bytes: _,
            retention_points: _,
            quantile_values: _,
            counter_values: _,
            collision_members: _,
            collision_bytes: _,
            result_points: _,
        } = AggCaps::DEFAULT;
        assert_eq!(fields.len(), 7, "one scanned name per AggCaps field");

        let mut found: Vec<(&str, &str)> = Vec::new();
        for (name, src) in census_sources() {
            let compact = compact_ws(&code_only(production(src)));
            for field in fields {
                let needle = format!("caps.{field}");
                let mut at = 0usize;
                while let Some(i) = compact[at..].find(&needle) {
                    let start = at + i;
                    at = start + needle.len();
                    // `caps.result_points` must not also count as a read
                    // of a longer field name that ends the same way.
                    let next = compact[at..].chars().next().unwrap_or(' ');
                    if next.is_alphanumeric() || next == '_' {
                        continue;
                    }
                    found.push((name, field));
                }
            }
        }

        for (file, field) in &found {
            assert!(
                EXPECTED.iter().any(|(f, x, _, _)| f == file && x == field),
                "unenumerated `caps.{field}` read in {file} — a cap read is a counter, and a \
                 counter changes MAX_LEAF_RETAINED_BYTES; add it to `LEAF_COUNTERS` and to \
                 this census"
            );
        }
        for (file, field, count, enforces) in EXPECTED {
            let seen = found
                .iter()
                .filter(|(f, x)| f == file && x == field)
                .count();
            assert_eq!(
                seen, *count,
                "{file}: `caps.{field}` is read {seen}×, expected {count}× ({enforces})"
            );
        }
        assert_eq!(
            found.len(),
            EXPECTED.iter().map(|(_, _, n, _)| n).sum::<usize>(),
            "the cap-read census and the pinned table disagree: {found:#?}"
        );

        // Every enumerated axis is actually enforced somewhere — an axis
        // with no reads is a cap nothing checks, which the bound would
        // be pricing for no reason.
        for field in fields {
            assert!(
                found.iter().any(|(_, x)| *x == field),
                "`caps.{field}` is never read: the bound prices an axis nothing enforces"
            );
        }
    }

    /// AC 4, lexical half — a DRIFT TRIPWIRE over `attach_fold`'s call
    /// sites, and deliberately not more than that.
    ///
    /// **What it proves:** no new `.attach_fold(` call has appeared in
    /// the flat production region. **What it does not:** a
    /// fully-qualified call, a method alias, a macro expansion or a
    /// future dispatch arrangement is invisible to it (review round 1,
    /// C6). The claim that the variants path takes no fold — the premise
    /// [`LEAF_COUNTERS`]`.group_bytes == 2` rests on — is carried by
    /// `super::super::variants::tests::the_variants_sub_states_take_no_fold`,
    /// which builds a real `VariantsAggState` through the production
    /// constructor and asserts `sub_folded_aggs() == 0`, shows the
    /// outer-aggregation composition that would supply a fold is a 400,
    /// and shows the fold mechanism itself is live on a plain leaf.
    #[test]
    fn the_variants_path_attaches_no_fold() {
        let callers: Vec<(&str, usize)> = census_sources()
            .iter()
            .map(|(name, src)| {
                (
                    *name,
                    compact_ws(&code_only(production(src)))
                        .matches(".attach_fold(")
                        .count(),
                )
            })
            .filter(|(_, n)| *n > 0)
            .collect();
        assert_eq!(
            callers,
            vec![("exec/metric_routes.rs", 1), ("client_agg.rs", 1)],
            "a new `attach_fold` caller may put a fold on the variants path, which would \
             make the group-byte multiplicity 3 — re-run the runtime leg named above before \
             re-pinning this list"
        );
        // Neither caller is in `variants.rs`, and the fan-out driver
        // constructs its sub-states through `MetricAggState` alone.
        let variants = compact_ws(&code_only(production(include_str!("variants.rs"))));
        assert!(!variants.contains("attach_fold"));
    }

    /// The `SOURCES` list plus its directory guard, shared by the censuses
    /// scoped to the flat `src/logql/` production region (issue #260 adds
    /// the second and third readers of it).
    fn census_sources() -> &'static [(&'static str, &'static str)] {
        const SOURCES: &[(&str, &str)] = &[
            (
                "exec/compare_stop_tests.rs",
                include_str!("exec/compare_stop_tests.rs"),
            ),
            (
                "exec/detected_reads.rs",
                include_str!("exec/detected_reads.rs"),
            ),
            ("exec/discovery.rs", include_str!("exec/discovery.rs")),
            (
                "exec/explain_only_tests.rs",
                include_str!("exec/explain_only_tests.rs"),
            ),
            ("exec/explain_read.rs", include_str!("exec/explain_read.rs")),
            ("exec/fetch.rs", include_str!("exec/fetch.rs")),
            ("exec/metric.rs", include_str!("exec/metric.rs")),
            ("exec/metric_read.rs", include_str!("exec/metric_read.rs")),
            (
                "exec/metric_routes.rs",
                include_str!("exec/metric_routes.rs"),
            ),
            ("exec/mod.rs", include_str!("exec/mod.rs")),
            ("exec/predicates.rs", include_str!("exec/predicates.rs")),
            (
                "exec/pushdown_instant.rs",
                include_str!("exec/pushdown_instant.rs"),
            ),
            (
                "exec/pushdown_range.rs",
                include_str!("exec/pushdown_range.rs"),
            ),
            ("exec/query.rs", include_str!("exec/query.rs")),
            ("exec/results.rs", include_str!("exec/results.rs")),
            (
                "exec/settings_errors.rs",
                include_str!("exec/settings_errors.rs"),
            ),
            ("exec/stats.rs", include_str!("exec/stats.rs")),
            ("exec/stream_table.rs", include_str!("exec/stream_table.rs")),
            ("exec/streams.rs", include_str!("exec/streams.rs")),
            ("exec/tail.rs", include_str!("exec/tail.rs")),
            ("exec/tail_state.rs", include_str!("exec/tail_state.rs")),
            ("exec/volume.rs", include_str!("exec/volume.rs")),
            ("error.rs", include_str!("error.rs")),
            ("plan.rs", include_str!("plan.rs")),
            // Issue #492: the LogQL fit of the shared compile core.
            // Compiled and unwired — it reads no rows and charges no
            // counter — but the census is over the DIRECTORY, so leaving
            // it out would make the search cover less than the module.
            ("compile.rs", include_str!("compile.rs")),
            ("compare.rs", include_str!("compare.rs")),
            (
                "pipeline/parser_sql.rs",
                include_str!("pipeline/parser_sql.rs"),
            ),
            (
                "pipeline/stage_sql.rs",
                include_str!("pipeline/stage_sql.rs"),
            ),
            // Issue #272: `MetricNode`'s drop oracle. A `plan_`-prefixed
            // sibling rather than `plan/drop_order.rs`, because a `plan/`
            // directory is swallowed by a common global gitignore rule
            // and the source would never be committed.
            ("plan_drop_order.rs", include_str!("plan_drop_order.rs")),
            // Issue #293: the plan walk's paired stack gate, holding the
            // BODY of the recursive `build_metric_node` this issue deleted,
            // with two substituted child accessors, as its control.
            // Entirely `#[cfg(test)]`, so its production region
            // is empty by construction.
            (
                "plan_recursive_control.rs",
                include_str!("plan_recursive_control.rs"),
            ),
            ("mod.rs", include_str!("mod.rs")),
            ("pipeline.rs", include_str!("pipeline.rs")),
            ("sql.rs", include_str!("sql.rs")),
            ("detected.rs", include_str!("detected.rs")),
            ("cms.rs", include_str!("cms.rs")),
            ("rows.rs", include_str!("rows.rs")),
            ("params.rs", include_str!("params.rs")),
            ("explain.rs", include_str!("explain.rs")),
            ("escape.rs", include_str!("escape.rs")),
            ("ip.rs", include_str!("ip.rs")),
            // Issue #394 (folded into #388): the `json` stage's
            // extraction-expression sub-grammar.
            ("json_expr.rs", include_str!("json_expr.rs")),
            ("agg.rs", include_str!("agg.rs")),
            ("charge.rs", include_str!("charge.rs")),
            ("client_agg.rs", include_str!("client_agg.rs")),
            ("detected_probe.rs", include_str!("detected_probe.rs")),
            ("fold.rs", include_str!("fold.rs")),
            ("labels.rs", include_str!("labels.rs")),
            // Issue #247: the `| logfmt <id>="<expr>"` sub-grammar.
            ("logfmt_expr.rs", include_str!("logfmt_expr.rs")),
            // Issue #406: the instant-vector wire-order predicate.
            ("order.rs", include_str!("order.rs")),
            // Issue #388: the `pattern` stage's argument sub-grammar.
            ("pattern_expr.rs", include_str!("pattern_expr.rs")),
            ("post_agg.rs", include_str!("post_agg.rs")),
            // Issue #286: the checked-fragment/literal leaf.
            ("predicate.rs", include_str!("predicate.rs")),
            ("variants.rs", include_str!("variants.rs")),
            ("walkbound.rs", include_str!("walkbound.rs")),
            // Issue #277: the per-query response-warning accumulator.
            ("warnings.rs", include_str!("warnings.rs")),
            ("window.rs", include_str!("window.rs")),
            // Issue #302: `src/logql/template/` is PRODUCTION source and
            // sat outside this census entirely, because the directory
            // guard below read one level. `include_str!` still needs
            // literals, so these are written out — and the run-time
            // comparison against the now-recursive directory is what
            // stops the list going stale.
            ("template/mod.rs", include_str!("template/mod.rs")),
            ("template/decimal.rs", include_str!("template/decimal.rs")),
            ("template/eval.rs", include_str!("template/eval.rs")),
            ("template/funcs.rs", include_str!("template/funcs.rs")),
            ("template/gofmt.rs", include_str!("template/gofmt.rs")),
            ("template/golayout.rs", include_str!("template/golayout.rs")),
            ("template/lex.rs", include_str!("template/lex.rs")),
            ("template/methods.rs", include_str!("template/methods.rs")),
            ("template/parse.rs", include_str!("template/parse.rs")),
            ("template/retained.rs", include_str!("template/retained.rs")),
            ("template/timefns.rs", include_str!("template/timefns.rs")),
            ("template/value.rs", include_str!("template/value.rs")),
            // Issue #624, part 4: the lowered `| unwrap` reducers' fold.
            ("reduce.rs", include_str!("reduce.rs")),
            // Issue #614, part 2: the rollup route.
            ("rollup.rs", include_str!("rollup.rs")),
        ];
        assert_source_set_matches_the_directory(SOURCES);
        SOURCES
    }

    /// Whether a directory module declared in `mod_rs` is `#[cfg(test)]`.
    ///
    /// Textual rather than parsed, because this lives in the production
    /// crate's own `#[cfg(test)] mod tests` and `syn` is not a dependency
    /// here. The shape it looks for is the one rustfmt produces and the
    /// one `src/logql/mod.rs` uses: the attribute on the line directly
    /// above the declaration.
    fn is_test_only_mod(mod_rs: &str, name: &str) -> bool {
        let decl = format!("mod {name};");
        mod_rs.lines().enumerate().any(|(i, line)| {
            line.trim() == decl
                && i > 0
                && mod_rs
                    .lines()
                    .nth(i - 1)
                    .is_some_and(|prev| prev.trim() == "#[cfg(test)]")
        })
    }

    /// Every `.rs` under `dir`, RECURSIVELY, named relative to `root`,
    /// skipping subdirectories that directory's own `mod.rs` declares
    /// `#[cfg(test)]` (issue #302).
    ///
    /// **Derived, never a name list.** A list would be the thing that
    /// rots: the first subdirectory added without editing it would drop
    /// out of a census that still reports full coverage of the region —
    /// which is exactly how `template/`, twelve files of production
    /// source, sat outside this walk while it read one level. A new
    /// subdirectory that is not declared test-only is SCANNED, so the
    /// failure direction is a loud extra file rather than a quiet gap.
    fn walk_region(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
        let mod_rs = std::fs::read_to_string(dir.join("mod.rs")).unwrap_or_default();
        for entry in std::fs::read_dir(dir).expect("the logql source directory") {
            let path = entry.expect("dir entry").path();
            let name = path
                .file_name()
                .expect("file name")
                .to_string_lossy()
                .into_owned();
            if path.is_dir() {
                if !is_test_only_mod(&mod_rs, &name) {
                    walk_region(root, &path, out);
                }
            } else if path.extension().is_some_and(|x| x == "rs") {
                out.push(
                    path.strip_prefix(root)
                        .expect("a walked file is under the region root")
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }

    /// **The file set must not be able to shrink silently.** `include_str!`
    /// needs compile-time literals, so the list is written out — which
    /// means a source file added to `src/logql` would simply not be
    /// searched, and a census would keep passing while covering less. The
    /// list is therefore compared against the DIRECTORY at run time and a
    /// file it does not name is a loud failure naming the file, not a
    /// quiet reduction in scope.
    fn assert_source_set_matches_the_directory(sources: &[(&str, &str)]) {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/logql");
        let mut on_disk: Vec<String> = Vec::new();
        walk_region(&dir, &dir, &mut on_disk);
        on_disk.sort();
        let mut named: Vec<String> = sources.iter().map(|(n, _)| (*n).to_string()).collect();
        named.sort();
        assert_eq!(
            named, on_disk,
            "the census file set and `src/logql` have diverged — add the new file to \
             `SOURCES` (and to any other census scoped to this region) rather than \
             letting the search quietly cover less than the module"
        );
    }

    /// Everything above the file's `#[cfg(test)] mod tests` marker.
    ///
    /// Anchored on the test MODULE, not on any `#[cfg(test)]` attribute
    /// (issue #312): a test-only ITEM in the middle of a file — this
    /// issue left two, `exec::advance_tail_cursor` and
    /// `detected_probe::fan_out_sm_fast_path`, whose production callers
    /// it deleted — used to truncate the census at that item and hide
    /// every charge site below it. Observed: with `advance_tail_cursor`
    /// marked `#[cfg(test)]`, `every_charge_counter_is_enumerated`
    /// reported `exec.rs: charge_group_bytes(&mut self.charged) occurs
    /// 0×, expected 1×` — the `PushdownInstantGroups` counter 3 000
    /// lines further down had silently left the scanned region.
    /// `plan.rs`, which already carried three top-level `#[cfg(test)]`
    /// items, was blind the same way. Over-including a test-only item is
    /// the safe direction for a census: it can add a finding, never hide
    /// one.
    fn production(src: &str) -> &str {
        match src.find("\n#[cfg(test)]\nmod tests") {
            Some(i) => &src[..i],
            None => src,
        }
    }

    /// Production source with every FULL-LINE comment dropped, so a
    /// census cannot match its own prose. (`charge.rs`'s doc comments
    /// name `caps.group_bytes` and the charge gates by hand; without
    /// this the censuses would count their own documentation.) Dropping
    /// whole comment lines also improves the compaction below: a comment
    /// between a call and its first argument no longer separates them.
    fn code_only(src: &str) -> String {
        src.lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Every run of whitespace collapsed to one space, so a
    /// rustfmt-wrapped call and its arguments read as one string.
    fn compact_ws(src: &str) -> String {
        let mut out = String::with_capacity(src.len());
        let mut space = false;
        for character in src.chars() {
            if character.is_whitespace() {
                space = true;
                continue;
            }
            if space && !out.is_empty() {
                out.push(' ');
            }
            space = false;
            out.push(character);
        }
        out
    }

    /// The first argument of a call whose opening `(` has just been
    /// consumed: everything up to the first depth-0 `,` (or `)`).
    fn first_argument(rest: &str) -> String {
        let mut depth = 0i32;
        let mut end = rest.len();
        for (i, character) in rest.char_indices() {
            match character {
                '(' | '[' | '{' => depth += 1,
                ')' | ']' | '}' => {
                    if depth == 0 {
                        end = i;
                        break;
                    }
                    depth -= 1;
                }
                ',' if depth == 0 => {
                    end = i;
                    break;
                }
                _ => {}
            }
        }
        rest[..end].trim().to_string()
    }
}
