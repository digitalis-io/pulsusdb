//! `evaluate(plan, data) -> Result<QueryValue, PromqlError>` — the pure,
//! series-first evaluator (architect plan: "series-first evaluation" — all
//! steps for one series' selection are naturally colocated since each
//! step re-reads the same pre-fetched, pre-sorted `Vec<Sample>`; group
//! keys are computed once per step in [`aggregation`]/[`binop`], not
//! re-derived per series). Instant query = a single-step range (`params
//! .step_ms == 0`) yielding [`QueryValue::Vector`]/[`QueryValue::Scalar`];
//! a range query yields [`QueryValue::Matrix`].
//!
//! Owns the window-boundary math every downstream module (staleness,
//! range functions) is handed already-filtered data for: **left-open
//! right-closed** `(t − width, t]` at every step, for both the 5-minute
//! staleness lookback ([`staleness`]) and range-vector selection
//! ([`windowed_non_stale`], which additionally strips any stale-NaN-marked
//! sample before it ever reaches [`functions::eval_range_fn`]/
//! [`functions::eval_over_time`] — those functions never have to know
//! about staleness themselves).

mod agg_state;
pub mod aggregation;
pub mod binop;
pub mod datetime;
pub mod elementwise;
pub mod extended;
pub mod functions;
pub mod hist_range_fns;
pub mod histogram_fns;
pub(crate) mod info;
pub mod labels;
mod match_state;
mod ordinals;
pub mod quote;
mod series_first;
pub mod staleness;
pub mod window;

use std::cell::{Cell, RefCell};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::annotations::Annotations;
use crate::error::PromqlError;
use crate::plan::{
    AggOp, HistogramAccessorFn, MathFn, OverTimeFn, OverTimeParamFn, PlanExpr, QueryPlan,
    RangeSource, ScalarFn, SelectorId, SelectorSpec, SubqueryPlan, WindowMoments,
    subquery_grid_start, window_moments,
};
use crate::value::{
    FetchedSeries, InstantSample, Labels, MaterializedSeries, MaterializedSubquery, Point,
    PushedNode, QueryValue, RangeSeries, Sample, SeriesData, forget_reset,
};

/// The evaluator's view over the fetched data (issue #125): a selector
/// flagged [`SelectorSpec::histogram_stats`] reads its STATS-REDUCED copy
/// (buckets dropped, counter-reset hints synthesized —
/// [`reduce_histogram_stats_samples`]); every other selector — and every
/// query with no flagged selector at all — borrows the caller's
/// [`SeriesData`] untouched (zero cost for ordinary queries: `stats` is an
/// empty map and `get` falls straight through).
struct EvalData<'a> {
    base: &'a SeriesData,
    stats: HashMap<SelectorId, Vec<FetchedSeries>>,
    /// Issue #917: aggregate nodes this process computed series by series
    /// before stepping ([`series_first::prepare_nodes`]), by `self_pos`.
    local: HashMap<usize, PushedNode>,
}

impl<'a> EvalData<'a> {
    fn new(
        selectors: &[SelectorSpec],
        data: &'a SeriesData,
        cancel: &CancelToken,
    ) -> Result<Self, PromqlError> {
        let mut stats = HashMap::new();
        for spec in selectors {
            if spec.histogram_stats {
                stats.insert(
                    spec.id,
                    data.get(spec.id)
                        .iter()
                        .map(|fs| {
                            cancel.check()?;
                            let samples = reduce_histogram_stats_samples(&fs.samples);
                            Ok(FetchedSeries {
                                fingerprint: fs.fingerprint,
                                metric_name: fs.metric_name.clone(),
                                labels: fs.labels.clone(),
                                samples,
                                // Issue #155: the stats reduction is 1:1 per
                                // sample, so the aligned ST channel (if any)
                                // carries over unchanged.
                                start_ts: fs.start_ts.clone(),
                                raw_overlay: None,
                            })
                        })
                        .collect::<Result<_, PromqlError>>()?,
                );
            }
        }
        Ok(EvalData {
            base: data,
            stats,
            local: HashMap::new(),
        })
    }

    fn get(&self, id: SelectorId) -> &[FetchedSeries] {
        match self.stats.get(&id) {
            Some(v) => v.as_slice(),
            None => self.base.get(id),
        }
    }

    /// Issue #18: the selector's series from the first read, or from the
    /// second when `tail` (a range query read at a level's bucket ends).
    fn get_read(&self, id: SelectorId, tail: bool) -> &[FetchedSeries] {
        if tail {
            self.base.get_tail(id)
        } else {
            self.get(id)
        }
    }

    /// Issue #579: the database's answer for the `Aggregate` node at
    /// `self_pos`, if the fetch layer pushed it; issue #18 part 2b: that of
    /// the read the step at `t_ms` belongs to. Issue #917: else this
    /// process's own, computed before stepping.
    fn pushed(&self, self_pos: usize, t_ms: i64) -> Option<&PushedNode> {
        self.base
            .pushed(self_pos, t_ms)
            .or_else(|| self.local.get(&self_pos))
    }
}

/// The stats-decoding synthesis pass (issue #125) — one ts-order walk per
/// series, porting the pin's `HistogramStatsIterator.AtFloatHistogram` +
/// `getResetHint` (`promql/histogram_stats_iterator.go:91-168`):
///
/// - a REAL histogram sample emits the reduced `{schema, count, sum,
///   counter_reset_hint}` shape (buckets/zero-bucket/`custom_values`
///   dropped — the pin's `populateFH` literal keeps exactly those four
///   fields), with the hint resolved as: the STORED hint when ≠ Unknown;
///   else Unknown when no previous full histogram is retained; else
///   `detect_reset(curr_full, prev_full)` ⇒ CounterReset/NotCounterReset —
///   detection runs on the FULL histograms (`hsi.current.DetectReset(hsi.
///   last)`), never the reduced ones. The retained `prev` then becomes
///   this sample's full histogram (`setLastFromCurrent`).
/// - a STALE histogram sample is emitted unchanged and `prev` is NOT
///   mutated — neither updated nor cleared (the pin's `IsStaleNaN(sum)`
///   early return skips `setLastFromCurrent`, PRESERVING `hsi.last`
///   across the gap, so the next real sample's Unknown still resolves
///   against the pre-stale histogram — plan v3 Δ1, AC9).
/// - a float sample (stale markers included) passes through unchanged and
///   likewise never touches `prev` (floats never route through
///   `AtFloatHistogram`).
fn reduce_histogram_stats_samples(samples: &[Sample]) -> Vec<Sample> {
    use pulsus_model::{CounterResetHint, FloatHistogram};
    let mut prev: Option<&FloatHistogram> = None;
    let mut out = Vec::with_capacity(samples.len());
    for sample in samples {
        match &sample.h {
            Some(histogram) if !sample.is_stale() => {
                let hint = if histogram.counter_reset_hint != CounterResetHint::Unknown {
                    histogram.counter_reset_hint
                } else {
                    match prev {
                        None => CounterResetHint::Unknown,
                        Some(previous) => {
                            if histogram.detect_reset(previous) {
                                CounterResetHint::CounterReset
                            } else {
                                CounterResetHint::NotCounterReset
                            }
                        }
                    }
                };
                out.push(Sample::hist(
                    sample.t_ms,
                    FloatHistogram {
                        counter_reset_hint: hint,
                        schema: histogram.schema,
                        zero_threshold: 0.0,
                        zero_count: 0.0,
                        count: histogram.count,
                        sum: histogram.sum,
                        positive_spans: Vec::new(),
                        negative_spans: Vec::new(),
                        positive_buckets: Vec::new(),
                        negative_buckets: Vec::new(),
                        custom_values: Vec::new(),
                    },
                ));
                prev = Some(histogram);
            }
            // Stale (histogram OR float) and plain-float samples: emitted
            // unchanged, `prev` untouched.
            _ => out.push(sample.clone()),
        }
    }
    out
}

/// One step's evaluated value — collapsed into [`QueryValue`] once the
/// whole query (instant, or every range-query step) has been evaluated.
/// `String` (issue #86, M6-08d) only ever appears at the plan ROOT
/// (`plan` lifts top-level string literals and rejects string-typed range
/// queries), so no nested `eval_step` arm ever sees it.
#[derive(Debug, Clone)]
enum StepValue {
    Vector(Vec<InstantSample>),
    Scalar(f64),
    String(String),
}

/// The FULL upstream series identity (plan v3 Δ5): the kept metric name
/// (`None` for name-dropping constructs) alongside the non-name label
/// set — upstream hashes the complete label set, `__name__` included.
type SeriesIdentity = (Option<String>, Labels);

/// A range step's value held for the later steps of its bucket (issue
/// #795): a vector as its series' indices into the range accumulator, so a
/// held step neither clones nor hashes labels.
enum Held {
    Vector(Vec<(usize, f64, Option<Box<pulsus_model::FloatHistogram>>)>),
    Scalar(f64),
}

/// Issue #917: the bytes a range evaluation from memory holds, counted
/// against a warning threshold and a limit. It starts at what the caller
/// already holds; each range step adds what it allocated. The first count
/// past the threshold is recorded and the evaluation carries on; once the
/// count passes the limit the evaluation stops at the next step's
/// cancellation check.
#[derive(Debug)]
pub struct ByteBound {
    warn: u64,
    limit: u64,
    held: AtomicU64,
    tripped: AtomicBool,
    charges: AtomicU64,
    /// The first count past `warn`; `u64::MAX` until then.
    crossed: AtomicU64,
}

impl ByteBound {
    /// A bound holding `base` bytes, warning past `warn`, against `limit`.
    pub fn new(base: u64, warn: u64, limit: u64) -> Arc<Self> {
        Arc::new(ByteBound {
            warn,
            limit,
            held: AtomicU64::new(base),
            tripped: AtomicBool::new(base > limit),
            charges: AtomicU64::new(0),
            crossed: AtomicU64::new(if base > warn { base } else { u64::MAX }),
        })
    }

    /// The bytes counted so far.
    pub fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    /// The count passed the limit.
    pub fn tripped(&self) -> bool {
        self.tripped.load(Ordering::Relaxed)
    }

    /// The count when it first passed the warning threshold.
    pub fn crossed_at(&self) -> Option<u64> {
        let crossed = self.crossed.load(Ordering::Relaxed);
        (crossed != u64::MAX).then_some(crossed)
    }

    /// The steps charged.
    pub fn charges(&self) -> u64 {
        self.charges.load(Ordering::Relaxed)
    }

    /// One step's charge: `bytes` more held; the first count past the
    /// threshold recorded, and tripped once the count passes the limit.
    fn charge(&self, bytes: u64) {
        self.charges.fetch_add(1, Ordering::Relaxed);
        let held = self.held.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if held > self.warn {
            let _ =
                self.crossed
                    .compare_exchange(u64::MAX, held, Ordering::Relaxed, Ordering::Relaxed);
        }
        if held > self.limit {
            self.tripped.store(true, Ordering::Relaxed);
        }
    }
}

/// Cooperative cancellation, checked at eval-loop checkpoints (issue #93):
/// once per range step, once per subquery inner-grid point, and before the
/// single instant `eval_step`. `None` (via [`CancelToken::never`]) means
/// "never cancelled" — the shape [`evaluate`] uses, so every existing
/// caller (corpus, benches, count-gates) observes byte-identical behavior.
/// Carried by value on [`EvalCaches`], not a borrow: the flag is a fresh
/// per-call `Arc` owned by the read path, cheap to clone. Issue #917: a
/// token may also carry a [`ByteBound`], which each range step charges and
/// which cancels once tripped.
#[derive(Clone, Debug, Default)]
pub struct CancelToken {
    flag: Option<Arc<AtomicBool>>,
    bound: Option<Arc<ByteBound>>,
    /// Issue #990: set when the request itself is told to stop.
    stopped: Option<Arc<AtomicBool>>,
    /// The asks left before this one says stop.
    #[cfg(test)]
    asks_left: Option<Arc<AtomicU64>>,
}

impl CancelToken {
    /// A token that says stop once it was asked `asks` times.
    #[cfg(test)]
    fn stopping_after(asks: u64) -> Self {
        CancelToken {
            asks_left: Some(Arc::new(AtomicU64::new(asks))),
            ..CancelToken::never()
        }
    }

    /// Wraps a caller-owned flag: the read path sets it when the awaiting
    /// request future is dropped (client disconnect / timeout).
    pub fn new(flag: Arc<AtomicBool>) -> Self {
        Self {
            flag: Some(flag),
            bound: None,
            stopped: None,
            #[cfg(test)]
            asks_left: None,
        }
    }

    /// A token that never fires — [`evaluate`]'s wrapper shape.
    pub const fn never() -> Self {
        Self {
            flag: None,
            bound: None,
            stopped: None,
            #[cfg(test)]
            asks_left: None,
        }
    }

    /// Issue #917: this token, also charging every range step to `bound`
    /// and cancelling once it is tripped.
    pub fn with_bound(mut self, bound: Arc<ByteBound>) -> Self {
        self.bound = Some(bound);
        self
    }

    /// Issue #990: this token, also cancelled once `stopped` is set.
    pub fn with_stop(mut self, stopped: Option<Arc<AtomicBool>>) -> Self {
        self.stopped = stopped;
        self
    }

    /// `Relaxed` is sufficient: per-location atomic coherence guarantees
    /// the blocking thread eventually observes the reactor thread's store;
    /// no cross-location ordering is needed (matches [`crate`]'s sibling
    /// `EvalGate` gauges). `None` (never-cancelled) short-circuits to
    /// `false` without touching an atomic.
    #[inline]
    pub fn is_cancelled(&self) -> bool {
        #[cfg(test)]
        if let Some(left) = &self.asks_left {
            let less = |left: u64| left.checked_sub(1);
            return left
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, less)
                .is_err();
        }
        let set = |flag: &Option<Arc<AtomicBool>>| {
            flag.as_deref().is_some_and(|f| f.load(Ordering::Relaxed))
        };
        set(&self.flag)
            || set(&self.stopped)
            || self.bound.as_deref().is_some_and(ByteBound::tripped)
    }

    /// An error once cancelled.
    fn check(&self) -> Result<(), PromqlError> {
        if self.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        Ok(())
    }

    /// Issue #917: charges one step's `bytes`; nothing without a bound.
    fn charge(&self, bytes: u64) {
        if let Some(bound) = &self.bound {
            bound.charge(bytes);
            #[cfg(test)]
            tests::alloc_meter::step_end(bound.held());
        }
    }
}

/// Issue #917: the bytes a hash map's table holds at `capacity` entries of
/// `slot` bytes: its buckets (the capacity is seven eighths of them, or one
/// fewer below eight), one control byte each and one 16-byte group of
/// control bytes more, the slots rounded up to that group's alignment.
fn map_table_bytes(capacity: usize, slot: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        capacity + 1
    } else {
        capacity / 7 * 8
    };
    (buckets * slot).next_multiple_of(16) + buckets + 16
}

/// Issue #917: what a series' labels and name hold, as the memory route
/// counts them: [`Labels::held_bytes`] (by length, issue #964) and the
/// name's capacity.
fn held_label_bytes(labels: &Labels, name: Option<&String>) -> usize {
    labels.held_bytes() + name.map_or(0, String::capacity)
}

/// Evaluates `plan` against `data` — pure, no I/O. Returns the value
/// alongside the accumulated [`Annotations`] (M7-A5b-i): a generic sink —
/// empty for every float-only query (byte-identical to the pre-A5b-i
/// behavior) — that native-histogram arms populate (`histogram_quantile`'s
/// out-of-range φ, NaN-observation info, …).
pub fn evaluate(
    plan: &QueryPlan,
    data: &SeriesData,
) -> Result<(QueryValue, Annotations), PromqlError> {
    evaluate_cancellable(plan, data, CancelToken::never())
}

/// [`evaluate`] with a live cancellation token (issue #93): the offloaded
/// read path passes a token that fires when the awaiting request future is
/// dropped (client disconnect, or the server's request deadline expiring
/// — `503`/`timeout` on this surface since issue #471), so a still-running
/// `spawn_blocking` eval bails at its next checkpoint instead of burning a
/// full evaluation for a caller that is already gone.
pub fn evaluate_cancellable(
    plan: &QueryPlan,
    data: &SeriesData,
    cancel: CancelToken,
) -> Result<(QueryValue, Annotations), PromqlError> {
    evaluate_counted_with(plan, data, cancel, true)
        .map(|(value, _counts, annotations)| (value, annotations))
}

/// The evaluation-count observables [`evaluate_counted`] returns
/// alongside the value — each one a Tier-1 (scale-invariant) perf gate's
/// hook, never a wall-time assert.
#[derive(Debug, Default, Clone, Copy)]
struct EvalCounts {
    /// Subquery inner-grid evaluations (issue #83 round-2 gate): a
    /// per-outer-step re-evaluation implementation counts a multiple of
    /// the union-grid size and fails
    /// `tests::subqueries_materialize_once_over_the_union_grid`.
    inner_evals: u64,
    /// Genuine evaluations of MARKED step-invariant roots (issue #88):
    /// [`eval_step`] increments whenever a marked node is actually
    /// evaluated rather than served from cache — which happens exactly
    /// once, during [`prepare_step_invariant`] (it marks before
    /// evaluating, so its own single evaluation is counted through the
    /// same instrument). Per-step cache HITS return early and never
    /// count, so the `== 1` Tier-1 gate
    /// (`tests::step_invariant_roots_evaluate_once_across_a_range`)
    /// catches BOTH regression shapes (code review round 1, finding 1):
    /// a prep pass that recomputes per step, and a stepping phase that
    /// bypasses the cache and re-evaluates the marked subtree (`1 +
    /// steps` either way).
    step_invariant_evals: u64,
    /// Times [`finalize_metadata_labels`]'s `Matrix` arm ran its full
    /// clone + `HashMap` merge machinery (issue #93, finding 3 — the
    /// M6-08 reclaim gate). When NO element of the assembled matrix is
    /// `drop_name`, that pass is provably a no-op (the range accumulator
    /// already deduped on the identical `(metric_name, Labels)` identity
    /// and pre-sorted, and both metadata strips are guarded on
    /// `drop_name`), so it short-circuits WITHOUT incrementing this — a
    /// `drop_name`-free range MUST count 0
    /// (`tests::finalize_skips_the_matrix_merge_pass_when_no_series_is_drop_marked`),
    /// a `drop_name` case MUST count > 0.
    finalize_matrix_merge_passes: u64,
    /// Range queries answered by `selector_range` (issue #795).
    direct_selector_ranges: u64,
    /// Issue #917: aggregate nodes computed series by series before
    /// stepping ([`series_first::prepare_nodes`]).
    series_first_nodes: u64,
    /// Issue #917: range queries whose root range function was answered
    /// series by series ([`series_first::root_range`]).
    series_first_roots: u64,
    /// Issue #964 part 2: aggregate steps answered from a plain selector's
    /// fetched series ([`agg_state::AggNode::reduce_selected`]).
    aggregate_selected_steps: u64,
    /// Issue #964 part 2: aggregate steps answered through the node's
    /// groups ([`agg_state::AggNode::reduce`]).
    aggregate_cached_steps: u64,
    /// Issue #964 part 2: aggregate nodes whose address map the miss rule
    /// freed.
    aggregate_addresses_off: u64,
    /// Issue #964 part 2: address-map slots still allocated at the end.
    aggregate_address_capacity: u64,
    /// Issue #964 part 2: group keys kept at the end.
    aggregate_groups_kept: u64,
    /// Issue #964 part 2: the largest group-structure capacity of any node.
    aggregate_group_capacity: u64,
    /// Issue #964 part 3a, tests only: matching and `label_replace` node
    /// evaluations; address-map hits of `group_*` pairs and `label_replace`
    /// outputs; maps freed by the miss rule and their capacity left; the
    /// ordinals kept.
    #[cfg(test)]
    match_steps: u64,
    #[cfg(test)]
    relabel_steps: u64,
    #[cfg(test)]
    pair_hits: u64,
    #[cfg(test)]
    relabel_hits: u64,
    #[cfg(test)]
    node_addresses_off: u64,
    #[cfg(test)]
    node_address_capacity: u64,
    #[cfg(test)]
    node_ordinals_kept: u64,
    /// Issue #964 part 3a, tests only: the evaluation ran [`WithNodes`].
    #[cfg(test)]
    with_nodes: u64,
    /// Issue #964 part 3a, tests only: the nodes still held when the
    /// evaluation ends, and the node maps' capacity.
    #[cfg(test)]
    node_entries: u64,
    #[cfg(test)]
    node_map_capacity: u64,
}

impl EvalCounts {
    /// Issue #964 part 2: the aggregate nodes' counts, summed.
    fn add_nodes(&mut self, caches: &EvalCaches) {
        for node in caches.agg_nodes.borrow().values() {
            self.aggregate_selected_steps += node.selected_steps;
            self.aggregate_cached_steps += node.cached_steps;
            self.aggregate_addresses_off += u64::from(node.addresses_off());
            self.aggregate_address_capacity += node.address_capacity() as u64;
            self.aggregate_groups_kept += node.groups_kept() as u64;
            self.aggregate_group_capacity = self
                .aggregate_group_capacity
                .max(node.group_capacity() as u64);
        }
    }
}

/// [`evaluate`] plus [`EvalCounts`] and the drained [`Annotations`] sink —
/// the never-cancelled shape used by every existing caller (corpus, count-
/// gate tests, benches).
#[cfg(test)]
fn evaluate_counted(
    plan: &QueryPlan,
    data: &SeriesData,
) -> Result<(QueryValue, EvalCounts, Annotations), PromqlError> {
    evaluate_counted_with(plan, data, CancelToken::never(), true)
}

/// [`evaluate_counted`] with the plain-selector route off (issue #795):
/// every range query runs the step loop, so tests can compare the two
/// routes on one input.
#[cfg(test)]
fn evaluate_step_loop(
    plan: &QueryPlan,
    data: &SeriesData,
) -> Result<(QueryValue, EvalCounts, Annotations), PromqlError> {
    evaluate_counted_with(plan, data, CancelToken::never(), false)
}

/// [`evaluate_counted`] with an explicit [`CancelToken`] (issue #93).
/// `allow_direct` (issue #795) lets a range query whose root is a plain
/// selector skip the step loop.
fn evaluate_counted_with(
    plan: &QueryPlan,
    data: &SeriesData,
    cancel: CancelToken,
    allow_direct: bool,
) -> Result<(QueryValue, EvalCounts, Annotations), PromqlError> {
    // Issue #964 part 3a: the one choice, made before evaluation starts.
    if allow_direct && plan.match_nodes {
        let maps = RefCell::new(NodeMaps::default());
        #[allow(unused_mut)]
        let mut evaluated = evaluate_with(plan, data, cancel, allow_direct, WithNodes(&maps));
        #[cfg(test)]
        if let Ok((_, counts, _)) = &mut evaluated {
            maps.borrow().add_counts(counts);
            counts.with_nodes = 1;
        }
        return evaluated;
    }
    evaluate_with(plan, data, cancel, allow_direct, NoNodes)
}

/// [`evaluate_counted_with`]'s body, for one evaluator.
fn evaluate_with<N: Nodes>(
    plan: &QueryPlan,
    data: &SeriesData,
    cancel: CancelToken,
    allow_direct: bool,
    nodes: N,
) -> Result<(QueryValue, EvalCounts, Annotations), PromqlError> {
    let params = &plan.params;

    // Issue #125: build the per-flagged-selector stats-reduced view ONCE,
    // before any stepping. Unflagged selectors (and every query with no
    // `histogram_stats` flag at all) borrow `data` untouched.
    let mut eval_data = EvalData::new(&plan.selectors, data, &cancel)?;
    let data = &eval_data;

    // Issue #154: a top-level matrix selector of an INSTANT query
    // (root-only, built exclusively by `plan()`'s lift) — one window
    // slice per fetched series, no stepping, no subquery/step-invariant
    // prep, no annotations (upstream `matrixSelector` emits none).
    if let PlanExpr::RangeVector { source } = &plan.root {
        debug_assert_eq!(
            params.step_ms, 0,
            "plan() only lifts a matrix root for instant params"
        );
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let value = eval_range_vector_root(
            source,
            &plan.selectors,
            data,
            params.start_ms,
            params.lookback_ms,
            &cancel,
        )?;
        return Ok((value, EvalCounts::default(), Annotations::default()));
    }

    // Issue #83 (round-2 amendment): materialize every subquery ONCE over
    // its epoch-anchored union grid — inside-out for nested subqueries —
    // before any stepping; each step below only slices `(mint, maxt]`
    // windows from the shared results. Issue #82 rides the same pass:
    // every `info()` node's arg0 horizon is walked once here to build
    // its horizon-wide identifying-label narrowing (`prepare_info`).
    let mut caches = EvalCaches {
        cancel,
        // Issue #154: upstream's `ev.startTimestamp != ev.endTimestamp`
        // (engine.go:2166) — the sort-in-range-query warning gate, seeded
        // with the TOP evaluator's horizon (subquery prep re-scopes it).
        range_query: Cell::new(params.start_ms != params.end_ms),
        node_state: allow_direct,
        ..EvalCaches::default()
    };
    let mut counts = EvalCounts::default();
    // The classifier instance is per-call, like the caches (Δ4). It is
    // threaded through `prepare_subqueries` too (issue #95): each
    // subquery's invariant inner subtrees are frozen once at that
    // subquery's own grid start, from inside `prepare_subquery`.
    let mut classifier = crate::plan::StepInvariance::new(&plan.selectors);
    prepare_subqueries(
        &plan.root,
        &plan.selectors,
        data,
        StepGrid::Dense(Horizon {
            start_ms: params.start_ms,
            end_ms: params.end_ms,
            step_ms: params.step_ms,
        }),
        params.lookback_ms,
        &mut caches,
        &mut counts.inner_evals,
        &mut classifier,
        nodes,
    )?;

    // Issue #88: freeze every highest step-invariant subtree — evaluated
    // ONCE at the range start, the per-step loop below returns the cached
    // clone (upstream `StepInvariantExpr`'s once-and-copy). AFTER
    // `prepare_subqueries`, necessarily: a root over an `@`-anchored
    // subquery evaluates against the already-materialized union grid.
    prepare_step_invariant(
        &plan.root,
        &plan.selectors,
        data,
        params.start_ms,
        params.lookback_ms,
        &mut caches,
        &mut classifier,
        nodes,
    )?;

    if params.step_ms == 0 {
        // Issue #93: a single instant eval has no per-step loop to
        // checkpoint inside, so the cancellation check sits just before it.
        if caches.cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let value = match eval_step(
            &plan.root,
            &plan.selectors,
            data,
            params.start_ms,
            params.lookback_ms,
            &caches,
            nodes,
        )? {
            StepValue::Vector(v) => QueryValue::Vector(v),
            StepValue::Scalar(s) => QueryValue::Scalar(s),
            StepValue::String(s) => QueryValue::String(s),
        };
        counts.step_invariant_evals = caches.step_invariant_evals.get();
        counts.add_nodes(&caches);
        // Issue #130 Δ2: emit the horizon-wide limit_ratio cap warnings
        // BEFORE the annotations drain below.
        flush_ratio_warnings(&caches);
        let value = finalize_metadata_labels(value, &mut counts.finalize_matrix_merge_passes)?;
        return Ok((value, counts, caches.annotations.take()));
    }

    if allow_direct
        && let PlanExpr::Selector(id) = &plan.root
        && !plan.selectors[*id].smoothed
        && caches.step_invariant_marked.is_empty()
    {
        counts.direct_selector_ranges += 1;
        let out = selector_range(&plan.selectors[*id], data, params, &caches.cancel)?;
        flush_ratio_warnings(&caches);
        counts.step_invariant_evals = caches.step_invariant_evals.get();
        let value = range_answer(plan, out, &mut counts)?;
        return Ok((value, counts, caches.annotations.take()));
    }

    // Issue #917 (D2): a root range function over a plain selector, one
    // series at a time over every step.
    if allow_direct
        && caches.step_invariant_marked.is_empty()
        && let Some(out) =
            series_first::root_range(&plan.root, &plan.selectors, data, params, &caches.cancel)?
    {
        counts.series_first_roots += 1;
        flush_ratio_warnings(&caches);
        counts.step_invariant_evals = caches.step_invariant_evals.get();
        let value = range_answer(plan, out, &mut counts)?;
        return Ok((value, counts, caches.annotations.take()));
    }

    // Issue #917 (D1): every eligible aggregate node, computed for the whole
    // grid before stepping; the step loop reads it as a pushed node.
    if allow_direct {
        let nodes =
            series_first::prepare_nodes(&plan.root, &plan.selectors, data, params, &caches)?;
        counts.series_first_nodes += nodes.len() as u64;
        eval_data.local = nodes;
    }
    let data = &eval_data;

    // Issue #68 (plan v3 Δ5, superseding the #37 `Labels`-only key): the
    // range accumulator keys on the FULL upstream series identity
    // `(metric_name, Labels)` — upstream hashes the complete label set,
    // `__name__` included. The old key relied on "every member of one
    // `Labels` group agrees on `metric_name`", which M6-05's
    // `label_replace`/`label_join` `__name__` rewrites break (a nested
    // `label_replace` can produce two metric names sharing one non-name
    // label set — the `Labels`-only key silently merged them; see
    // `a_labels_only_range_key_would_collapse_distinct_metric_names`).
    // Cross-name merges cannot happen now because the key separates them;
    // every step of one `(metric_name, Labels)` group agrees on the name
    // by construction, so no per-entry assertion is needed. Existing
    // query classes are outcome-unchanged: name-dropping classes map to
    // `(None, Labels)` (a bijection with the old key) and name-keeping
    // classes carry one concrete name per selector (the plan invariant),
    // so the pair partitions identically. Rewritten series with the same
    // full identity at disjoint step times still merge into one output
    // series (they never coexist at a step; the per-step duplicate check
    // in `eval::labels` errors when they do overlap).
    //
    // Issue #86 (plan v2 Δ1): `drop_name` is deliberately NOT part of the
    // identity key — it is LATCHED at the identity's first evaluated step
    // and never updated (upstream `rangeEval`, engine.go ~:1556-1565: the
    // `seriess[h]` else-branch sets `DropName` at series creation; the
    // `ok` append-branch never touches it). `(m > 0) or (m + 1)`
    // legitimately alternates the per-step verdict for ONE identity (the
    // filter comparison keeps, the arithmetic drops), and upstream's
    // answer is whichever branch produced the first step. Folding
    // `drop_name` into the key instead would split that series into a
    // kept half and a dropped half with DIFFERENT post-strip labelsets —
    // two output series where upstream has one.
    //
    // Issue #795: the map holds each identity's index into `acc`; a held
    // step pushes its points by index without cloning or hashing labels.
    let mut index: HashMap<SeriesIdentity, usize> = HashMap::new();
    let mut acc: Vec<(bool, Vec<Point>)> = Vec::new();
    let mut scalar_points: Vec<Point> = Vec::new();
    let mut saw_vector = false;
    let mut saw_scalar = false;

    // Issue #18: a query read at a level's bucket ends (every selector has
    // the same `fill`) is evaluated once per bucket end `τ = ⌈t/L⌉·L` for
    // the steps at or before the last bucket end, each step taking the
    // value of the bucket that holds it; later steps are evaluated at their
    // own times. Points stay at the request's times, so the identity map
    // and the name latch below are those of any range query.
    let fill = plan.selectors.first().and_then(|s| s.fill);
    let mut held: Option<(i64, Held)> = None;
    let mut t_ms = params.start_ms;
    while t_ms <= params.end_ms {
        // Issue #93: one `Relaxed` load per step — O(1), no allocation, no
        // per-sample work inside `eval_step`.
        if caches.cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        // Issue #917: what this step allocates, by capacity, charged at its
        // end.
        let mut step_bytes = 0usize;
        let tau = match fill {
            Some(f) if t_ms <= f.until_ms => -(-t_ms).div_euclid(f.width_ms) * f.width_ms,
            _ => t_ms,
        };
        match &held {
            Some((at, held_value)) if fill.is_some() && *at == tau => match held_value {
                Held::Vector(rows) => {
                    saw_vector = true;
                    for group in rows.chunks(SERIES_AN_ASK) {
                        caches.cancel.check()?;
                        for (i, value, histogram) in group {
                            if let Some(histogram) = histogram {
                                step_bytes += histogram.bytes();
                            }
                            let cap = acc[*i].1.capacity();
                            acc[*i].1.push(Point {
                                t_ms,
                                v: *value,
                                h: histogram.clone(),
                            });
                            step_bytes +=
                                (acc[*i].1.capacity() - cap) * std::mem::size_of::<Point>();
                        }
                    }
                }
                Held::Scalar(scalar) => {
                    saw_scalar = true;
                    let cap = scalar_points.capacity();
                    scalar_points.push(Point::float(t_ms, *scalar));
                    step_bytes += (scalar_points.capacity() - cap) * std::mem::size_of::<Point>();
                }
            },
            _ => match eval_step(
                &plan.root,
                &plan.selectors,
                data,
                tau,
                params.lookback_ms,
                &caches,
                nodes,
            )? {
                StepValue::Vector(vector) => {
                    saw_vector = true;
                    let mut rows = Vec::new();
                    let mut vector = vector.into_iter();
                    while !vector.as_slice().is_empty() {
                        caches.cancel.check()?;
                        for sample in vector.by_ref().take(SERIES_AN_ASK) {
                            let (index_cap, acc_cap) = (index.capacity(), acc.capacity());
                            let mut inserted = None;
                            let i = match index.entry((sample.metric_name, sample.labels)) {
                                Entry::Occupied(e) => *e.get(),
                                // First step wins (the latch): later steps only
                                // append points.
                                Entry::Vacant(e) => {
                                    inserted =
                                        Some(held_label_bytes(&e.key().1, e.key().0.as_ref()));
                                    acc.push((sample.drop_name, Vec::new()));
                                    *e.insert(acc.len() - 1)
                                }
                            };
                            if let Some(labels) = inserted {
                                let slot = std::mem::size_of::<(SeriesIdentity, usize)>();
                                step_bytes += (acc.capacity() - acc_cap)
                                    * std::mem::size_of::<(bool, Vec<Point>)>()
                                    + map_table_bytes(index.capacity(), slot)
                                    - map_table_bytes(index_cap, slot)
                                    + labels;
                            }
                            if fill.is_some() {
                                rows.push((i, sample.v, sample.h.clone()));
                            }
                            if let Some(histogram) = &sample.h {
                                step_bytes += histogram.bytes();
                            }
                            // M7-A5a: the histogram channel rides the range
                            // materialization step point (the second selection
                            // site) verbatim; float steps carry `h: None`.
                            let cap = acc[i].1.capacity();
                            acc[i].1.push(Point {
                                t_ms,
                                v: sample.v,
                                h: sample.h,
                            });
                            step_bytes +=
                                (acc[i].1.capacity() - cap) * std::mem::size_of::<Point>();
                        }
                    }
                    if fill.is_some() {
                        held = Some((tau, Held::Vector(rows)));
                    }
                }
                StepValue::Scalar(scalar) => {
                    saw_scalar = true;
                    let cap = scalar_points.capacity();
                    scalar_points.push(Point::float(t_ms, scalar));
                    step_bytes += (scalar_points.capacity() - cap) * std::mem::size_of::<Point>();
                    if fill.is_some() {
                        held = Some((tau, Held::Scalar(scalar)));
                    }
                }
                // Unreachable through `plan()`: string-typed range queries
                // are rejected at plan time (defense in depth, the scalar-
                // subquery precedent).
                StepValue::String(_) => {
                    return Err(PromqlError::Unsupported {
                        construct: "string literal in a range query".to_string(),
                    });
                }
            },
        }
        caches.cancel.charge(step_bytes as u64);
        t_ms += params.step_ms;
    }

    // Issue #130 Δ2: after the step loop, before EITHER range return's
    // annotations drain (scalar-only below, vector at the tail).
    flush_ratio_warnings(&caches);

    counts.step_invariant_evals = caches.step_invariant_evals.get();
    counts.add_nodes(&caches);
    if saw_scalar && !saw_vector {
        return Ok((
            QueryValue::Matrix(vec![RangeSeries {
                labels: Labels::default(),
                metric_name: None,
                drop_name: false,
                points: scalar_points,
            }]),
            counts,
            caches.annotations.take(),
        ));
    }

    let mut out: Vec<RangeSeries> = index
        .into_iter()
        .map(|((metric_name, labels), i)| RangeSeries {
            labels,
            metric_name,
            drop_name: acc[i].0,
            points: std::mem::take(&mut acc[i].1),
        })
        .collect();
    // `(labels, metric_name)` tie-break (plan v3 Δ5): the wire order is
    // the encoder's own matrix label-sort either way — this only pins
    // internal determinism when two full identities share their non-name
    // labels.
    out.sort_by(|a, b| (&a.labels, &a.metric_name).cmp(&(&b.labels, &b.metric_name)));
    let value = range_answer(plan, out, &mut counts)?;
    Ok((value, counts, caches.annotations.take()))
}

/// A range query's series as they are answered. Those of an inner chart
/// (issue #1171) are a window's points yet, and keep the names that are taken
/// away at the end of a query.
fn range_answer(
    plan: &QueryPlan,
    series: Vec<RangeSeries>,
    counts: &mut EvalCounts,
) -> Result<QueryValue, PromqlError> {
    let value = QueryValue::Matrix(series);
    if plan.inner {
        return Ok(value);
    }
    finalize_metadata_labels(value, &mut counts.finalize_matrix_merge_passes)
}

/// Issue #130 Δ2: the once-per-query `limit_ratio` cap-warning emission —
/// the port of upstream's pre-step-loop extrema checks
/// (`engine.go:1655-1660` at the pin: `params.Max() > 1.0` ⇒ ONE
/// `NewInvalidRatioWarning(Max(), 1.0)`, `params.Min() < -1.0` ⇒ ONE
/// `…(Min(), -1.0)`; the per-step loop never warns). Called at exactly
/// two sites in [`evaluate_counted_with`] — after the instant eval and
/// after the range step loop — both before their annotations drain.
/// Error paths never reach a call site, matching upstream (its NaN error
/// precedes warn emission, and an `Err` return discards annotations).
/// Two nodes with identical extrema collapse to one message via
/// [`Annotations`]' exact-text dedup — same as upstream's message-keyed
/// map. Deliberately NOT ported (per-step outcome-identical for
/// everything the corpus pins): the all-zero `LIMIT_RATIO` early return
/// (`r = 0` selects nothing per step anyway) and `LIMITK`'s horizon-wide
/// `Max() < 1` / int64-overflow checks.
fn flush_ratio_warnings(caches: &EvalCaches) {
    let extrema = caches.ratio_extrema.borrow();
    let mut annos = caches.annotations.borrow_mut();
    for (_, extremum) in extrema.iter() {
        // Issue #128: `aggExpr.Param.PositionRange()` (engine.go:
        // 1657-1660) — the pos is stored in the extrema entry at record
        // time (the dedup key alone cannot recover the node).
        if extremum.max > 1.0 {
            annos.warning_at(
                extremum.param_pos,
                crate::annotations::messages::invalid_ratio_warning(extremum.max, 1.0),
            );
        }
        if extremum.min < -1.0 {
            annos.warning_at(
                extremum.param_pos,
                crate::annotations::messages::invalid_ratio_warning(extremum.min, -1.0),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Terminal metadata-label cleanup (issue #85, M6-08c — PROM-39)
// ---------------------------------------------------------------------------

/// The reserved metadata label names upstream `schema.IsMetadataLabel`
/// covers alongside `__name__` (`schema/labels.go` at the pinned v3.13.0
/// SHA). `__name__` itself is carried outside [`Labels`] by construction
/// (`InstantSample::metric_name`), so only these two ever appear in a
/// label vector. `pub(crate)` since issue #86: [`binop::emit_pair`] ports
/// upstream `resultMetric`'s IMMEDIATE metadata deletion for
/// vector-vector arithmetic (the one metadata drop that is unconditional
/// even under delayed removal — `schema.Metadata{}.SetToLabels` runs
/// whenever `changesMetricSchema(op)`, engine.go:3349).
pub(crate) const METADATA_LABEL_KEYS: [&str; 2] = ["__type__", "__unit__"];

/// Removes `__type__`/`__unit__` from `labels` iff the series' name is
/// dropped (`drop_name == true` — issue #86, M6-08d: the explicit delayed
/// verdict replacing 08c's `metric_name == None` proxy) — the PROM-39
/// metadata drop, unified with name removal exactly like upstream's
/// terminal `cleanupMetricLabels` (`engine.go:4224`):
/// `DropReserved(schema.IsMetadataLabel)` for every series with
/// `DropName` set. Keying on `drop_name` fixes the 08c residual: a
/// `label_replace` that DELETES `__name__` (an explicit write, not a
/// drop) now leaves `__type__`/`__unit__` intact, matching upstream.
///
/// **Timing is root-only, deliberately (plan v3 Δ1, adjudicated; #86
/// makes the delayed model the engine's sole one):** the corpus oracle
/// runs upstream with `EnableDelayedNameRemoval: true`
/// (`promql/promqltest/test.go:111`), under which every per-node
/// `DropReserved` is guarded OFF and the only metadata drop is this
/// terminal one (the single upstream exception — vector-vector
/// arithmetic's `resultMetric` deletion — is ported at its own site,
/// `binop::emit_pair`). Mid-tree, `__type__`/`__unit__` stay in `Labels`
/// so vector matching/grouping see the full signature — per-node
/// stripping would provably break `type_and_unit.test:77/92/222/237`
/// (the set-op signature excludes only `__name__`, `engine.go:1471`).
/// The e2e differential oracle runs with
/// `--enable-feature=promql-delayed-name-removal` so live parity is
/// validated under matching flag state (#86 adjudication).
fn strip_metadata_labels(drop_name: bool, labels: &mut Labels) {
    // Issue #964: copied only when a metadata label is there to remove.
    if drop_name
        && labels
            .0
            .iter()
            .any(|(k, _)| METADATA_LABEL_KEYS.contains(&k.as_str()))
    {
        labels
            .make_mut()
            .retain(|(k, _)| !METADATA_LABEL_KEYS.contains(&k.as_str()));
    }
}

/// The terminal `cleanupMetricLabels`-equivalent (issue #85 plan v4 Δ1;
/// re-keyed on `drop_name` by issue #86), applied once to the final
/// assembled [`QueryValue`]: for every `drop_name == true` element, strip
/// metadata labels per [`strip_metadata_labels`] AND null the retained
/// `metric_name` (the load-bearing named contract — `evaluate()`'s final
/// output carries `None` for dropped series, so the wire consumer
/// `with_metric_name` and the corpus judge never see a retained
/// to-be-dropped name), then resolve post-drop identity collisions with
/// pinned upstream semantics —
///
/// - **instant vector:** a duplicate `(metric_name, Labels)` identity is a
///   hard error, `vector cannot contain metrics with the same labelset`
///   (upstream `vec.ContainsSameLabelset()` → `errorf`, engine.go:4238);
/// - **range matrix:** series sharing a post-drop identity **merge** when
///   their timestamps are disjoint, and error with the same message when
///   any timestamp overlaps (upstream `mergeSeriesWithSameLabelset`,
///   engine.go:4252);
/// - **string/scalar:** passthrough.
fn finalize_metadata_labels(
    value: QueryValue,
    merge_passes: &mut u64,
) -> Result<QueryValue, PromqlError> {
    fn same_labelset_error() -> PromqlError {
        PromqlError::LabelSet {
            detail: "vector cannot contain metrics with the same labelset".to_string(),
        }
    }

    match value {
        QueryValue::Scalar(_) | QueryValue::String(_) => Ok(value),
        QueryValue::Vector(mut vector) => {
            for sample in &mut vector {
                strip_metadata_labels(sample.drop_name, &mut sample.labels);
                if sample.drop_name {
                    sample.metric_name = None;
                }
            }
            let mut seen: std::collections::HashSet<(Option<&str>, &Labels)> =
                std::collections::HashSet::with_capacity(vector.len());
            for sample in &vector {
                if !seen.insert((sample.metric_name.as_deref(), &sample.labels)) {
                    return Err(same_labelset_error());
                }
            }
            Ok(QueryValue::Vector(vector))
        }
        QueryValue::Matrix(matrix) => {
            // Issue #93 (finding 3 — M6-08 reclaim): short-circuit when
            // NO element is drop-marked. The range accumulator
            // (`evaluate_counted`, above) already deduped the matrix on
            // the EXACT `(metric_name, Labels)` identity this arm merges
            // on, and pre-sorted it. With no `drop_name`,
            // `strip_metadata_labels` and the `metric_name = None` write
            // are BOTH no-ops (each is guarded on `drop_name`), so every
            // post-strip identity equals the accumulator's already-unique,
            // already-sorted key: no merge is reachable, no same-labelset
            // collision is reachable, and the re-sort would re-establish
            // an order that already holds. Returning `matrix` verbatim is
            // therefore provably outcome-identical to running the full
            // pass — and it skips a per-series clone + `HashMap` build.
            // The `finalize_matrix_merge_passes` counter stays 0 (the
            // Tier-1 reclaim gate); a `drop_name` matrix falls through and
            // increments it. Corpus `expect fail` same-labelset cases
            // exercise the `drop_name` branch, so they never short-circuit.
            if matrix.iter().all(|s| !s.drop_name) {
                return Ok(QueryValue::Matrix(matrix));
            }
            *merge_passes += 1;
            let mut merged_at: Vec<usize> = Vec::new();
            let mut by_identity: HashMap<SeriesIdentity, usize> =
                HashMap::with_capacity(matrix.len());
            let mut out: Vec<RangeSeries> = Vec::with_capacity(matrix.len());
            for mut series in matrix {
                strip_metadata_labels(series.drop_name, &mut series.labels);
                if series.drop_name {
                    series.metric_name = None;
                }
                let key = (series.metric_name.clone(), series.labels.clone());
                match by_identity.get(&key) {
                    Some(&i) => {
                        out[i].points.extend(series.points);
                        merged_at.push(i);
                    }
                    None => {
                        by_identity.insert(key, out.len());
                        out.push(series);
                    }
                }
            }
            for i in merged_at {
                let points = &mut out[i].points;
                points.sort_by_key(|p| p.t_ms);
                if points.windows(2).any(|w| w[0].t_ms == w[1].t_ms) {
                    return Err(same_labelset_error());
                }
            }
            // Re-establish the assembly sort — a merge (or the strip
            // itself) can perturb the pre-strip `(labels, metric_name)`
            // order.
            out.sort_by(|a, b| (&a.labels, &a.metric_name).cmp(&(&b.labels, &b.metric_name)));
            Ok(QueryValue::Matrix(out))
        }
    }
}

// ---------------------------------------------------------------------------
// Subquery materialization (issue #83)
// ---------------------------------------------------------------------------

/// Materialized subqueries keyed by the [`SubqueryPlan`] node's address —
/// the plan tree is borrowed immutably for the whole evaluation, so node
/// identity is stable; each node appears in the tree exactly once.
type SubqueryCache = HashMap<*const SubqueryPlan, MaterializedSubquery>;

/// One `info()` node's prepared horizon (issue #82): the arg0 vector
/// materialized per evaluation step (upstream materializes the same
/// matrix via `ev.eval(args[0])`), plus the HORIZON-WIDE
/// identifying-label allowed-value map — built once from the full
/// non-ignored base matrix before any per-step combining, exactly as the
/// pin does (`fetchInfoSeries`'s `idLblValues`; the #82 round-2
/// adjudication rejected a per-step reconstruction, which would break
/// churn and duplicate-error semantics).
#[derive(Debug, Clone)]
struct PreparedInfo {
    /// Step time → the evaluated arg0 vector at that step. Keys are
    /// exactly the evaluation times of the node's enclosing horizon (the
    /// query's own steps at the root, a subquery's inner grid inside
    /// one) — `prepare_info` and the stepping phase walk the same grid.
    base_steps: HashMap<i64, Vec<InstantSample>>,
    /// Identifying label → its present, non-empty values across the
    /// non-ignored base matrix. Empty ⇒ the `info.go:183` short-circuit
    /// (zero info participation for the whole horizon).
    id_lbl_values: BTreeMap<String, BTreeSet<String>>,
    /// Issue #82 (retroactive re-review, Option B): the info-family
    /// selector's OWN fetched series (`SeriesData::get`), narrowed ONCE
    /// per horizon down to those passing
    /// `info::is_eligible_info_candidate` — the label-only half of
    /// `combine`'s steps 5+6 (name matchers, data matchers, and the
    /// horizon-wide `id_lbl_values` membership test), which is step-
    /// invariant (it never depends on a sample value or timestamp).
    /// Every series here carries a resolved `metric_name` (`Some`) — a
    /// genuinely nameless fetched series can never be an info source and
    /// is dropped during this narrowing, not carried forward as `None`.
    /// `eval_step`'s `PlanExpr::Info` arm resolves per-step staleness
    /// over ONLY this set, so per-step work is `O(eligible)`, not
    /// `O(fetched)` — fixing the retroactive re-review's [high] finding
    /// (unbounded `O(fetched × steps)` re-scan of the whole info family
    /// at every step).
    eligible_info: Vec<FetchedSeries>,
}

/// Prepared `info()` nodes keyed by the [`PlanExpr::Info`] node's address
/// (the [`SubqueryCache`] node-identity precedent).
type InfoCache = HashMap<*const PlanExpr, PreparedInfo>;

/// The running evaluation-wide `limit_ratio` parameter extrema for one
/// [`PlanExpr::Aggregate`] node (issue #130 Δ2): upstream materializes
/// the param expr over the WHOLE horizon before its step loop and warns
/// from `params.Max()`/`params.Min()` — at most one
/// `NewInvalidRatioWarning` per side per query (`engine.go:1649-1660` at
/// the pin), never per step. Our param is evaluated per step inside the
/// `Aggregate` arm, so the arm folds each step's raw (uncapped) value in
/// here and [`flush_ratio_warnings`] emits once after stepping. Both
/// engines evaluate the param at exactly the node's evaluation grid
/// points (subqueries materialize once over the union grid per #83; a
/// step-invariant root records once — extrema of a constant ≡ per-step),
/// so the accumulated pair equals upstream's `params.Max()/Min()`.
#[derive(Debug, Clone, Copy)]
struct RatioExtrema {
    /// Issue #128: the emitting Aggregate node's `param_pos`, stored at
    /// record time (`aggExpr.Param.PositionRange()` — the flush site
    /// cannot recover it from the node-address key).
    param_pos: usize,
    max: f64,
    min: f64,
}

/// Step-invariant cache roots keyed by node address (issue #88, the
/// [`SubqueryCache`]/[`InfoCache`] node-identity precedent): the highest
/// wrappable-invariant subtrees ([`crate::plan::step_invariance`]),
/// each evaluated exactly once at the range start by
/// [`prepare_step_invariant`]; [`eval_step`] short-circuits to the cached
/// clone at every step.
type StepInvariantCache = HashMap<*const PlanExpr, StepValue>;

/// Everything the prepare pass materializes before stepping begins —
/// subquery grids (issue #83), `info()` horizons (issue #82), and
/// step-invariant roots (issue #88), bundled so [`eval_step`]'s signature
/// carries one shared read-only handle.
///
/// **Lifetime (issue #88, plan v2 Δ4):** constructed fresh inside every
/// [`evaluate_counted`] call and dropped with it — the address keys carry
/// neither start time nor data identity, so any reuse across evaluations
/// would return stale values
/// (`tests::the_step_invariant_cache_is_fresh_per_evaluate_call`).
#[derive(Debug, Default)]
struct EvalCaches {
    subqueries: SubqueryCache,
    infos: InfoCache,
    step_invariant: StepInvariantCache,
    /// The marked-root address set, inserted BEFORE the root's single
    /// prep-pass evaluation (so that evaluation is itself observed by
    /// [`eval_step`]'s instrument). Identical keys to `step_invariant`
    /// once preparation finishes; kept separate so the count instrument
    /// works during the window where a root is being evaluated but not
    /// yet cached.
    step_invariant_marked: HashSet<*const PlanExpr>,
    /// Interior-mutable eval counter (a [`Cell`], because [`eval_step`]
    /// holds `&EvalCaches`); copied into
    /// [`EvalCounts::step_invariant_evals`] after stepping completes.
    /// Single-threaded by construction — the evaluator never shares
    /// `EvalCaches` across threads.
    step_invariant_evals: Cell<u64>,
    /// M7-A5b-i: the annotations sink, threaded via interior mutability
    /// (a [`RefCell`], because [`eval_step`] holds `&EvalCaches`) so
    /// native-histogram arms (and future non-histogram annotation sources)
    /// can push a warning/info without widening every frame's return type
    /// (plan v2 OQ1(a): "thread a collector, do not widen every `Result`").
    /// Drained by [`evaluate_counted`] at both return points.
    annotations: RefCell<Annotations>,
    /// Cooperative cancellation (issue #93): owned, not borrowed, so no
    /// lifetime is added to `EvalCaches` or any `prepare_*` signature.
    /// Defaults to [`CancelToken::never`] — the shape [`evaluate`] uses.
    cancel: CancelToken,
    /// Issue #130 Δ2: per-`limit_ratio`-node parameter extrema, keyed by
    /// node address (the [`InfoCache`] identity precedent — caches are
    /// fresh per [`evaluate_counted_with`] call, so addresses cannot
    /// collide or go stale). A `Vec` + linear scan keeps deterministic
    /// insertion-order emission in [`flush_ratio_warnings`]; N = the
    /// query's `limit_ratio` node count. Interior-mutable (`RefCell`)
    /// because the `Aggregate` arm holds `&EvalCaches`.
    ratio_extrema: RefCell<Vec<(*const PlanExpr, RatioExtrema)>>,
    /// Issue #154: whether the CURRENTLY EVALUATING horizon is
    /// range-shaped — upstream's PER-EVALUATOR `ev.startTimestamp !=
    /// ev.endTimestamp` (engine.go:2166): the top-level query's own
    /// span, or, while a subquery's inner is being materialized, that
    /// subquery's child-evaluator span (`subqStart != subqEnd`,
    /// runSubquery engine.go:1963-1965 — set/restored around the inner
    /// evaluation in [`prepare_subquery`], so a `sort()` nested in a
    /// subquery of an INSTANT query warns exactly like the pin). Read by
    /// the `Sort`/`SortByLabel` arms to emit `SortInRangeQueryWarning`;
    /// the per-step emission dedups on the message text, matching
    /// upstream's once-per-node `warnings.Add`. A `Cell` because
    /// [`eval_step`] holds `&EvalCaches` (the `step_invariant_evals`
    /// precedent).
    range_query: Cell<bool>,
    /// Issue #964 part 2: each `Aggregate` node's state, by node address.
    agg_nodes: RefCell<HashMap<*const PlanExpr, Box<agg_state::AggNode>>>,
    /// Each pushed node's reading place, by node address.
    node_cursors: RefCell<crate::value::NodeCursors>,
    /// Issue #964 part 2: whether `agg_nodes` is used. `allow_direct`, so the
    /// step-loop route of the tests is today's code.
    node_state: bool,
}

/// Issue #964 part 3a: each node's state, by node address. Lives beside
/// the evaluation, never in `EvalCaches`.
#[derive(Debug, Default)]
struct NodeMaps {
    matches: HashMap<*const PlanExpr, Box<match_state::MatchNode>>,
    relabels: HashMap<*const PlanExpr, Box<labels::RelabelNode>>,
    /// Tests only: the steps and hits of nodes dropped before the end
    /// (match steps, pair hits, relabel steps, relabel hits).
    #[cfg(test)]
    retired: [u64; 4],
}

impl NodeMaps {
    /// An operand is empty: the step's answer needs no state, and what the
    /// node kept is dropped, so nothing is held while the operand stays
    /// empty. A map left with no node gives back its table.
    fn retire_match(&mut self, expr: &PlanExpr) {
        if let Some(_node) = self.matches.remove(&(expr as *const PlanExpr)) {
            #[cfg(test)]
            {
                self.retired[0] += _node.steps;
                self.retired[1] += _node.pair_hits();
            }
            if self.matches.is_empty() {
                self.matches = HashMap::new();
            }
        }
    }

    /// [`NodeMaps::retire_match`] for a `label_replace` node.
    fn retire_relabel(&mut self, expr: &PlanExpr) {
        if let Some(_node) = self.relabels.remove(&(expr as *const PlanExpr)) {
            #[cfg(test)]
            {
                self.retired[2] += _node.steps;
                self.retired[3] += _node.hits();
            }
            if self.relabels.is_empty() {
                self.relabels = HashMap::new();
            }
        }
    }
}

#[cfg(test)]
impl NodeMaps {
    fn add_counts(&self, counts: &mut EvalCounts) {
        counts.node_entries += (self.matches.len() + self.relabels.len()) as u64;
        counts.node_map_capacity += (self.matches.capacity() + self.relabels.capacity()) as u64;
        counts.match_steps += self.retired[0];
        counts.pair_hits += self.retired[1];
        counts.relabel_steps += self.retired[2];
        counts.relabel_hits += self.retired[3];
        for node in self.matches.values() {
            counts.match_steps += node.steps;
            counts.pair_hits += node.pair_hits();
            counts.node_addresses_off += u64::from(node.pair_off());
            counts.node_address_capacity += node.pair_capacity() as u64;
            counts.node_ordinals_kept += node.ordinals_kept() as u64;
        }
        for node in self.relabels.values() {
            counts.relabel_steps += node.steps;
            counts.relabel_hits += node.hits();
            counts.node_addresses_off += u64::from(node.addresses_off());
            counts.node_ordinals_kept += node.ordinals_kept() as u64;
        }
    }
}

/// Issue #964 part 3a: which evaluator runs, chosen once per query from
/// [`QueryPlan::match_nodes`] before evaluation starts. `ON` is a constant,
/// so in [`NoNodes`]' evaluator every `N::ON && …` test is removed when it
/// is compiled.
trait Nodes: Copy {
    const ON: bool;
    fn maps(&self) -> &RefCell<NodeMaps>;
}

/// Today's evaluator: no node state.
#[derive(Debug, Clone, Copy)]
struct NoNodes;

impl Nodes for NoNodes {
    const ON: bool = false;
    fn maps(&self) -> &RefCell<NodeMaps> {
        unreachable!("only reached behind `N::ON`")
    }
}

/// The evaluator whose matching and `label_replace` nodes keep state.
#[derive(Debug, Clone, Copy)]
struct WithNodes<'a>(&'a RefCell<NodeMaps>);

impl Nodes for WithNodes<'_> {
    const ON: bool = true;
    fn maps(&self) -> &RefCell<NodeMaps> {
        self.0
    }
}

/// Issue #964 part 3a, for the planner: whether a matching node's
/// signature depends only on its label sets.
pub(crate) fn match_by_labels(matching: &crate::plan::Matching) -> bool {
    match_state::by_labels(matching)
}

/// The evaluation grid a node will be stepped over: the closed
/// `[start_ms, end_ms]` span plus its step (`0` ⇒ a single step at
/// `start_ms` — the instant-query shape). The query's own grid at the
/// root; a subquery's inner grid for its inner expression.
#[derive(Debug, Clone, Copy)]
struct Horizon {
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
}

impl Horizon {
    fn span(self) -> (i64, i64) {
        (self.start_ms, self.end_ms)
    }
}

/// The exact evaluation timestamps a subtree will be stepped at (issue
/// #83 plan v2, sparse subquery envelope pruning): threaded through the
/// subquery prepare pass (`prepare_subqueries`/`prepare_source`/
/// `prepare_subquery`/`prepare_info`) so `prepare_subquery` can prune its
/// own inner materialization to the consumer windows' union instead of
/// the full envelope.
#[derive(Debug, Clone, Copy)]
enum StepGrid<'a> {
    /// A regular grid, `start..=end` by `step` (`step <= 0` ⇒ a single
    /// point at `start` — the instant-query shape). The query's own grid
    /// at the root; a dense (unpruned) subquery's own materialization
    /// grid.
    Dense(Horizon),
    /// A pruned subquery grid: `live` is the ascending, deduped subset of
    /// `envelope`'s points that lies inside at least one consumer window
    /// (see [`live_grid_points`]). `envelope` is kept ONLY for anchor
    /// derivation (`mint_min`/`maxt_max`/`grid_start` in
    /// [`prepare_subquery`]) — upstream's child-evaluator bounds are
    /// envelope bounds regardless of any client-side pruning
    /// (`engine.go:1952-1954` at the pin), so an anchor must never be
    /// derived from `live`.
    Sparse { envelope: Horizon, live: &'a [i64] },
}

impl<'a> StepGrid<'a> {
    /// The full grid extent — ANCHOR DERIVATION ONLY (see the `Sparse`
    /// variant's doc); never the set of points actually visited.
    fn envelope(self) -> Horizon {
        match self {
            StepGrid::Dense(h) => h,
            StepGrid::Sparse { envelope, .. } => envelope,
        }
    }

    /// The ascending evaluation points this grid actually visits.
    fn points(self) -> GridPoints<'a> {
        match self {
            StepGrid::Dense(h) => GridPoints::Dense {
                next: Some(h.start_ms),
                end_ms: h.end_ms,
                step_ms: h.step_ms,
            },
            StepGrid::Sparse { live, .. } => GridPoints::Sparse(live.iter()),
        }
    }
}

/// [`StepGrid::points`]'s iterator — a plain `while` loop for `Dense`
/// (zero allocation, byte-identical to the pre-#83-round-2 materialization
/// loop) or a slice walk for `Sparse`.
enum GridPoints<'a> {
    Dense {
        next: Option<i64>,
        end_ms: i64,
        step_ms: i64,
    },
    Sparse(std::slice::Iter<'a, i64>),
}

impl Iterator for GridPoints<'_> {
    type Item = i64;

    fn next(&mut self) -> Option<i64> {
        match self {
            GridPoints::Dense {
                next,
                end_ms,
                step_ms,
            } => {
                let current = (*next)?;
                *next = if *step_ms <= 0 {
                    None
                } else {
                    let candidate = current + *step_ms;
                    (candidate <= *end_ms).then_some(candidate)
                };
                Some(current)
            }
            GridPoints::Sparse(it) => it.next().copied(),
        }
    }
}

/// Walks `expr` and materializes every [`RangeSource::Subquery`] node —
/// children (nested subqueries) first, so each materialization's own
/// inner evaluations find their nested results already cached. `grid` is
/// the exact set of evaluation times this node will be stepped at (the
/// query's own grid at the root; a subquery's own materialization grid —
/// dense or pruned, issue #83 plan v2 — for its inner expression).
// Issue #95 threads the step-invariance classifier through the subquery
// prep recursion (plan-mandated signature), pushing this to 8 params.
#[allow(clippy::too_many_arguments)]
fn prepare_subqueries<N: Nodes>(
    expr: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    grid: StepGrid<'_>,
    lookback_ms: i64,
    caches: &mut EvalCaches,
    inner_evals: &mut u64,
    classifier: &mut crate::plan::StepInvariance<'_>,
    nodes: N,
) -> Result<(), PromqlError> {
    match expr {
        PlanExpr::Selector(_)
        | PlanExpr::Scalar(_)
        | PlanExpr::StringLiteral(_)
        | PlanExpr::Time => Ok(()),
        // Issue #154: `RangeVector` is root-only and the instant path
        // short-circuits before this pass runs — the arm exists for
        // exhaustiveness and routes through the shared source prep
        // (a no-op for its always-Selector source).
        PlanExpr::RangeVector { source }
        | PlanExpr::RangeFn { source, .. }
        | PlanExpr::OverTime { source, .. }
        | PlanExpr::AbsentOverTime { source } => prepare_source(
            source,
            selectors,
            data,
            grid,
            lookback_ms,
            caches,
            inner_evals,
            classifier,
            nodes,
        ),
        PlanExpr::OverTimeParam { source, args, .. } => {
            for arg in args {
                prepare_subqueries(
                    arg,
                    selectors,
                    data,
                    grid,
                    lookback_ms,
                    caches,
                    inner_evals,
                    classifier,
                    nodes,
                )?;
            }
            prepare_source(
                source,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )
        }
        PlanExpr::Absent { arg, .. }
        | PlanExpr::Sort { arg, .. }
        | PlanExpr::SortByLabel { arg, .. }
        | PlanExpr::LabelReplace { arg, .. }
        | PlanExpr::LabelJoin { arg, .. }
        | PlanExpr::Timestamp { arg, .. }
        | PlanExpr::ScalarOf { arg }
        | PlanExpr::VectorOf { arg } => prepare_subqueries(
            arg,
            selectors,
            data,
            grid,
            lookback_ms,
            caches,
            inner_evals,
            classifier,
            nodes,
        ),
        PlanExpr::DateFn { arg, .. } => match arg {
            Some(arg) => prepare_subqueries(
                arg,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            ),
            None => Ok(()),
        },
        PlanExpr::HistogramQuantile { quantile, expr, .. } => {
            prepare_subqueries(
                quantile,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            prepare_subqueries(
                expr,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )
        }
        PlanExpr::HistogramQuantiles {
            expr, quantiles, ..
        } => {
            prepare_subqueries(
                expr,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            for quantile in quantiles {
                prepare_subqueries(
                    quantile,
                    selectors,
                    data,
                    grid,
                    lookback_ms,
                    caches,
                    inner_evals,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        PlanExpr::HistogramAccessor { arg, .. } => prepare_subqueries(
            arg,
            selectors,
            data,
            grid,
            lookback_ms,
            caches,
            inner_evals,
            classifier,
            nodes,
        ),
        PlanExpr::HistogramFraction {
            lower, upper, expr, ..
        } => {
            prepare_subqueries(
                lower,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            prepare_subqueries(
                upper,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            prepare_subqueries(
                expr,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )
        }
        // The database has worked out its arguments (issue #873).
        PlanExpr::Compare { .. } => Ok(()),
        PlanExpr::Aggregate { expr, param, .. } => {
            if let Some(parameter) = param {
                prepare_subqueries(
                    parameter,
                    selectors,
                    data,
                    grid,
                    lookback_ms,
                    caches,
                    inner_evals,
                    classifier,
                    nodes,
                )?;
            }
            prepare_subqueries(
                expr,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )
        }
        PlanExpr::CountValues { expr, .. } => prepare_subqueries(
            expr,
            selectors,
            data,
            grid,
            lookback_ms,
            caches,
            inner_evals,
            classifier,
            nodes,
        ),
        PlanExpr::Binary { lhs, rhs, .. } | PlanExpr::SetOp { lhs, rhs, .. } => {
            prepare_subqueries(
                lhs,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            prepare_subqueries(
                rhs,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )
        }
        PlanExpr::MathFn {
            arg, scalar_args, ..
        } => {
            prepare_subqueries(
                arg,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            for scalar_arg in scalar_args {
                prepare_subqueries(
                    scalar_arg,
                    selectors,
                    data,
                    grid,
                    lookback_ms,
                    caches,
                    inner_evals,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        PlanExpr::ScalarFn { args, .. } => {
            for arg in args {
                prepare_subqueries(
                    arg,
                    selectors,
                    data,
                    grid,
                    lookback_ms,
                    caches,
                    inner_evals,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        // Issue #82 (M6-05b): recurse into the base FIRST (nested
        // subqueries and nested info() nodes materialize inside-out,
        // like `prepare_subquery`), then walk the base over this node's
        // full horizon once to build the horizon-wide identifying-label
        // narrowing. The info-family selector itself is a plain instant
        // selector — never a subquery — so only `base` recurses.
        PlanExpr::Info { base, .. } => {
            prepare_subqueries(
                base,
                selectors,
                data,
                grid,
                lookback_ms,
                caches,
                inner_evals,
                classifier,
                nodes,
            )?;
            prepare_info(expr, selectors, data, grid, lookback_ms, caches, nodes)
        }
    }
}

/// Walks one `info()` node's arg0 over its enclosing horizon exactly
/// once (issue #82) — the evaluation-time counterpart of upstream
/// `evalInfo`'s `ev.eval(args[0])` matrix + `fetchInfoSeries`'s
/// `idLblValues` construction (`info.go:150-170`), which are both
/// horizon-wide, never per-step (the #82 round-2 adjudication). Caches
/// each step's base vector (reused verbatim by the stepping phase — the
/// base is never evaluated twice), the allowed identifying-label values
/// of every NON-ignored base series (ignored ⟺ the retained name matches
/// all effective name matchers; empty values never register), and
/// (issue #82 retroactive re-review, Option B) the info-family
/// selector's fetched series narrowed to the eligible subset ONCE — see
/// [`PreparedInfo::eligible_info`]'s doc for why this is sound (the
/// eligibility predicate is purely label-based, never sample-dependent).
///
/// Issue #83 plan v2 (edge case 5): `grid` may be a pruned [`StepGrid`]
/// when this `info()` node sits inside an annotation-free subquery inner
/// — `base_steps`/`id_lbl_values` are then built from only the LIVE
/// points, not the full envelope. That is value-exact: eligibility is
/// purely label-based (never sample-dependent), and the stepping phase
/// only ever looks up a live point's own `base_steps` entry (never a
/// pruned gap point's), so narrowing over a subset of steps that
/// (super)sets every step actually consulted is sound.
fn prepare_info<N: Nodes>(
    node: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    grid: StepGrid<'_>,
    lookback_ms: i64,
    caches: &mut EvalCaches,
    nodes: N,
) -> Result<(), PromqlError> {
    let PlanExpr::Info {
        base,
        info_selector,
        name_matchers,
        data_matchers,
    } = node
    else {
        // Only ever called from the `PlanExpr::Info` arm above.
        return Err(PromqlError::Unsupported {
            construct: "prepare_info over a non-info node".to_string(),
        });
    };
    let mut matcher_cache = info::MatcherCache::new();
    let mut base_steps: HashMap<i64, Vec<InstantSample>> = HashMap::new();
    let mut id_lbl_values: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for t_ms in grid.points() {
        let StepValue::Vector(vector) =
            eval_step(base, selectors, data, t_ms, lookback_ms, caches, nodes)?
        else {
            // The vendored parser type-checks info()'s first argument as
            // an instant vector; kept total (defense-in-depth).
            return Err(PromqlError::Unsupported {
                construct: "info() over a non-vector expression".to_string(),
            });
        };
        for sample in &vector {
            let retained = sample.metric_name.as_deref().unwrap_or("");
            if info::matches_all(&mut matcher_cache, name_matchers, retained)? {
                // Ignored (an info series itself) — contributes no
                // identifying-label values (info.go:152-154).
                continue;
            }
            for label in info::identifying_labels() {
                if let Some(value) = sample.labels.get(label)
                    && !value.is_empty()
                {
                    id_lbl_values
                        .entry(label.to_string())
                        .or_default()
                        .insert(value.to_string());
                }
            }
        }
        base_steps.insert(t_ms, vector);
    }

    // Issue #82 (retroactive re-review, Option B): narrow the
    // info-family selector's OWN fetched series to the eligible subset
    // exactly ONCE, over the whole horizon — the `:183` short-circuit
    // (`id_lbl_values` empty ⇒ zero participation, `combine`'s own
    // guard) applies here too, so a short-circuited horizon never even
    // walks the fetched set. Every kept series' `metric_name` is
    // resolved (concrete-name fallback, the `Selector` arm's own
    // contract) — a genuinely nameless series can never be an info
    // source and is dropped here rather than carried forward as `None`.
    let sel = &selectors[*info_selector];
    let mut eligible_info: Vec<FetchedSeries> = Vec::new();
    if !id_lbl_values.is_empty() {
        for series in data.get(*info_selector) {
            caches.cancel.check()?;
            let Some(metric_name) = series
                .metric_name
                .clone()
                .or_else(|| sel.metric_name.clone())
            else {
                continue;
            };
            if info::is_eligible_info_candidate(
                &mut matcher_cache,
                &metric_name,
                &series.labels,
                &id_lbl_values,
                name_matchers,
                data_matchers,
            )? {
                eligible_info.push(FetchedSeries {
                    metric_name: Some(metric_name),
                    ..series.clone()
                });
            }
        }
    }

    caches.infos.insert(
        node as *const _,
        PreparedInfo {
            base_steps,
            id_lbl_values,
            eligible_info,
        },
    );
    Ok(())
}

// Issue #95: threads the classifier to `prepare_subquery` (8 params).
#[allow(clippy::too_many_arguments)]
fn prepare_source<N: Nodes>(
    source: &RangeSource,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    grid: StepGrid<'_>,
    lookback_ms: i64,
    caches: &mut EvalCaches,
    inner_evals: &mut u64,
    classifier: &mut crate::plan::StepInvariance<'_>,
    nodes: N,
) -> Result<(), PromqlError> {
    match source {
        RangeSource::Selector(_) | RangeSource::Chart(_) => Ok(()),
        RangeSource::Subquery(sq) => prepare_subquery(
            sq,
            selectors,
            data,
            grid,
            lookback_ms,
            caches,
            inner_evals,
            classifier,
            nodes,
        ),
    }
}

/// [`prepare_subquery`]'s inner evaluation over `inner_grid`: the inner
/// expression's nested subqueries and step-invariant subtrees, then every
/// grid point into `acc`. `nested` is the evaluator the nested subqueries
/// choose from, each for its own grid; `points` evaluates this grid.
#[allow(clippy::type_complexity)]
fn materialize_inner<N: Nodes, M: Nodes>(
    sq: &SubqueryPlan,
    (selectors, data, inner_grid, grid_start, lookback_ms): (
        &[SelectorSpec],
        &EvalData<'_>,
        StepGrid<'_>,
        i64,
        i64,
    ),
    caches: &mut EvalCaches,
    inner_evals: &mut u64,
    classifier: &mut crate::plan::StepInvariance<'_>,
    acc: &mut BTreeMap<SeriesIdentity, (bool, Vec<Sample>)>,
    (nested, points): (N, M),
) -> Result<(), PromqlError> {
    prepare_subqueries(
        &sq.inner,
        selectors,
        data,
        inner_grid,
        lookback_ms,
        caches,
        inner_evals,
        classifier,
        nested,
    )?;

    // Issue #95: freeze the highest step-invariant subtrees INSIDE
    // this subquery's inner, anchored at `grid_start` — upstream's
    // `preprocessExprHelper` `SubqueryExpr` arm wraps the invariant
    // inner in a nested `StepInvariantExpr` evaluated once at
    // `subqStart` (engine.go:4577-4585 at the pin), which equals this
    // `grid_start` at every nesting level. The per-grid-point
    // `eval_step(&sq.inner, …, it)` below then returns the frozen
    // clone for those marked nodes instead of recomputing. Anchored
    // at `grid_start`, NOT the outer query start: the outer walk in
    // `prepare_step_invariant` stops at range sources and never
    // descends here, so the two anchors never collide.
    prepare_step_invariant(
        &sq.inner,
        selectors,
        data,
        grid_start,
        lookback_ms,
        caches,
        classifier,
        points,
    )?;

    // Issue #83 plan v2: `inner_grid.points()` visits the DENSE
    // envelope byte-identically to the pre-#83-round-2 `while it <=
    // maxt_max { …; it += sq.step_ms }` loop when `live` is `None`
    // (zero allocation — see `GridPoints::Dense`), or only the pruned
    // live points when `Some`.
    for it in inner_grid.points() {
        // Issue #93: one `Relaxed` load per grid point, mirroring the
        // outer range-step checkpoint above.
        if caches.cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        *inner_evals += 1;
        match eval_step(&sq.inner, selectors, data, it, lookback_ms, caches, points)? {
            StepValue::Vector(vector) => {
                let mut vector = vector.into_iter();
                while !vector.as_slice().is_empty() {
                    caches.cancel.check()?;
                    for sample in vector.by_ref().take(SERIES_AN_ASK) {
                        let mut histogram = sample.h;
                        forget_reset(&mut histogram);
                        acc.entry((sample.metric_name, sample.labels))
                            .or_insert_with(|| (sample.drop_name, Vec::new()))
                            .1
                            .push(Sample {
                                t_ms: it,
                                v: sample.v,
                                h: histogram,
                            });
                    }
                }
            }
            // The vendored parser type-checks subqueries as
            // instant-vector-only; kept total (defense-in-depth).
            StepValue::Scalar(_) | StepValue::String(_) => {
                return Err(PromqlError::Unsupported {
                    construct: "subquery over a non-vector expression".to_string(),
                });
            }
        }
    }
    Ok(())
}

/// Materializes one subquery over its own grid: the DENSE epoch-anchored
/// ASCENDING envelope `{ k·step : k·step > mint_min, k·step ≤ maxt_max }`
/// (a single window when the subquery carries its own `@` — the anchor is
/// fixed), or — issue #83 plan v2 — the SPARSE subset of that envelope
/// actually consumed by `grid` (the consumer's own evaluation-time set),
/// whenever pruning to it cannot drop a Prometheus-visible annotation
/// (see [`expr_may_annotate`]). `mint_min`/`maxt_max`/`grid_start` are
/// always derived from `grid.envelope()`, NEVER from `grid`'s live
/// points — upstream's child-evaluator bounds are envelope bounds
/// regardless of any client-side pruning (`engine.go:1952-1954,1981-1986`
/// at the pin), and the aggregate-param quirk (issue #88) makes the
/// freeze anchor value-bearing. Recursion depth is bounded by the
/// planner's `MAX_SUBQUERY_DEPTH` guard.
///
/// Issue #95: after the inside-out `prepare_subqueries` recursion and
/// before the grid loop, [`prepare_step_invariant`] freezes the highest
/// step-invariant subtrees of `sq.inner` at `grid_start`, so the grid
/// loop's per-point `eval_step(&sq.inner, …, it)` returns the frozen
/// clone for those marked nodes — upstream's nested `StepInvariantExpr`
/// copy at `subqStart == grid_start`.
// Issue #95 adds the classifier param (plan-mandated), pushing to 8.
#[allow(clippy::too_many_arguments)]
fn prepare_subquery<N: Nodes>(
    sq: &SubqueryPlan,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    grid: StepGrid<'_>,
    lookback_ms: i64,
    caches: &mut EvalCaches,
    inner_evals: &mut u64,
    classifier: &mut crate::plan::StepInvariance<'_>,
    nodes: N,
) -> Result<(), PromqlError> {
    let envelope = grid.envelope();
    let (anchor_min, anchor_max) = match sq.at_ms {
        Some(at) => (at, at),
        None => envelope.span(),
    };
    let WindowMoments {
        after_ms: mint_min,
        until_ms: maxt_max,
        first_ms: grid_start,
        last_ms: grid_last,
    } = window_moments(
        anchor_min,
        anchor_max,
        sq.range_ms,
        sq.offset_ms,
        sq.step_ms,
    );

    // Series identity → (first-step-latched drop_name, grid samples),
    // BTreeMap for deterministic order. The latch mirrors the outer range
    // accumulator's (issue #86 plan v2 Δ1 — see `MaterializedSeries`).
    let mut acc: BTreeMap<SeriesIdentity, (bool, Vec<Sample>)> = BTreeMap::new();
    if grid_start <= maxt_max {
        // Issue #154 (code-review round 1): re-scope the sort-warning
        // gate to THIS subquery's child-evaluator horizon — upstream's
        // `runSubquery` builds a fresh evaluator with `startTimestamp =
        // subqStart, endTimestamp = subqEnd` (engine.go:1963-1965), so a
        // `sort()` inside a subquery warns iff subqStart != subqEnd
        // (i.e. practically always, range > 0) even when the TOP query
        // is an instant one. Saved/restored so nested subqueries and the
        // enclosing horizon each see their own scope; error paths abort
        // the whole evaluation (annotations discarded), so no restore is
        // needed on them.
        let saved_range_query = caches.range_query.get();
        caches.range_query.set(grid_start != maxt_max);
        // Issue #83 plan v2 (codex Q1 ruling): prune to the consumer
        // windows' union ONLY when `sq.inner` is provably annotation-free
        // — a capable inner keeps the FULL envelope exactly as before
        // #83, because a gap point it would otherwise skip can carry a
        // Prometheus-visible warning/info this materialization is the
        // only place that ever observes.
        let live: Option<Vec<i64>> = if expr_may_annotate(&sq.inner) {
            None
        } else {
            live_grid_points(sq, grid, mint_min, maxt_max)
        };

        // Children first (inside-out): the inner expression's own nested
        // subqueries must be materialized before it can be evaluated. Its
        // own grid is this one (dense envelope, or the pruned live set —
        // nested subqueries AND any nested info() nodes are evaluated on
        // it, so pruning compounds inside-out).
        let inner_envelope = Horizon {
            start_ms: grid_start,
            end_ms: grid_last,
            step_ms: sq.step_ms,
        };
        let inner_grid = match live.as_deref() {
            Some(pts) => StepGrid::Sparse {
                envelope: inner_envelope,
                live: pts,
            },
            None => StepGrid::Dense(inner_envelope),
        };
        // Issue #964 part 3a: a grid of one point reuses nothing, so it is
        // evaluated without node state; a nested subquery decides for its
        // own grid.
        let args = (selectors, data, inner_grid, grid_start, lookback_ms);
        if inner_grid.points().nth(1).is_none() {
            let evaluators = (nodes, NoNodes);
            materialize_inner(
                sq,
                args,
                caches,
                inner_evals,
                classifier,
                &mut acc,
                evaluators,
            )?;
        } else {
            let evaluators = (nodes, nodes);
            materialize_inner(
                sq,
                args,
                caches,
                inner_evals,
                classifier,
                &mut acc,
                evaluators,
            )?;
        }
        caches.range_query.set(saved_range_query);
    }

    let series = acc
        .into_iter()
        .map(
            |((metric_name, labels), (drop_name, samples))| MaterializedSeries {
                labels,
                metric_name,
                drop_name,
                samples,
            },
        )
        .collect();
    // Always insert — an empty grid/result must still satisfy the
    // stepping phase's cache lookup (the at_modifier.test:227-255
    // empty-@ non-panic cases).
    caches
        .subqueries
        .insert(sq as *const _, MaterializedSubquery { series });
    Ok(())
}

/// Union of consumer windows on the subquery's own epoch grid (issue #83
/// plan v2). Per consumer evaluation time `t_ms` (ascending, from `consumer
/// .points()`): `eff_t = sq.at_ms.unwrap_or(t) − sq.offset_ms`, window
/// `(eff_t − sq.range_ms, eff_t]` — the EXACT arithmetic
/// `windowed_range_source` slices with. Emits every step-multiple inside
/// at least one such window, sorted ascending and unique BY CONSTRUCTION
/// (code review [medium]): the consumer points are ascending and the
/// offset is constant, so the windows are pre-sorted — a single
/// monotonic grid cursor resumes each overlapping window just past the
/// last emitted point, pushing every union point exactly once. No
/// duplicate ever enters the buffer and there is no sort/dedup pass, so
/// the work is `O(|consumer points| + |union|)`, never
/// `O(|consumer points| × points-per-window)`
/// (`tests::live_grid_points_with_heavily_overlapping_windows_emits_each_point_once`).
///
/// Returns `None` when pruning cannot help (the caller then iterates the
/// full envelope, unpruned): `sq.at_ms.is_some()` (a single fixed window
/// already equals the envelope), or a [`StepGrid::Dense`] consumer whose
/// step is `<= sq.range_ms` (its windows overlap or touch end-to-end, so
/// their union IS the envelope — the common non-sparse case, kept on
/// today's zero-allocation loop).
fn live_grid_points(
    sq: &SubqueryPlan,
    consumer: StepGrid<'_>,
    mint_min: i64,
    maxt_max: i64,
) -> Option<Vec<i64>> {
    if sq.at_ms.is_some() {
        return None;
    }
    if let StepGrid::Dense(horizon) = consumer
        && horizon.step_ms <= sq.range_ms
    {
        return None;
    }
    let mut live: Vec<i64> = Vec::new();
    let mut prev_eff_t: Option<i64> = None;
    for t_ms in consumer.points() {
        // `sq.at_ms` is `None` on this path (checked above).
        let eff_t = t_ms - sq.offset_ms;
        let lower_excl = eff_t - sq.range_ms;
        debug_assert!(
            lower_excl >= mint_min && eff_t <= maxt_max,
            "every consumer window must lie within the caller's envelope-derived bounds \
             (`mint_min`/`maxt_max`) — a violation means `grid`/`consumer` diverged from the \
             envelope this call's `mint_min`/`maxt_max` were computed against"
        );
        // The cursor's soundness contract: ascending consumer points
        // (both `GridPoints` arms are ascending by construction).
        debug_assert!(
            prev_eff_t.is_none_or(|prev| prev < eff_t),
            "consumer points must be strictly ascending for the monotonic cursor to be a union"
        );
        prev_eff_t = Some(eff_t);
        // First candidate in THIS window, clamped past the last emitted
        // point when the window overlaps its predecessor. Both operands
        // are multiples of `sq.step_ms` on the same epoch grid, so the
        // max stays grid-aligned.
        let mut point_ms = subquery_grid_start(lower_excl, sq.step_ms);
        if let Some(&last) = live.last() {
            point_ms = point_ms.max(last + sq.step_ms);
        }
        while point_ms <= eff_t {
            live.push(point_ms);
            point_ms += sq.step_ms;
        }
    }
    Some(live)
}

// ---------------------------------------------------------------------------
// Annotation-capability analysis (issue #83 plan v2, codex Q1 ruling)
// ---------------------------------------------------------------------------

/// CONSERVATIVE static annotation-capability analysis: `true` iff `expr`
/// MAY emit a warning/info [`Annotations`] entry on SOME data. Purely
/// structural — never inspects a sample. [`prepare_subquery`] retains the
/// full envelope (never prunes to the consumer windows' union) whenever
/// this returns `true` for a subquery's inner, because a gap point the
/// pruned grid would skip can be the ONLY place an annotation-capable
/// arm ever sees the data that triggers it.
///
/// Exhaustive match, no wildcard arm: a new [`PlanExpr`] variant is a
/// compile error here, forcing a conscious classification. Any future
/// change that adds an annotation emission site (a `caches.annotations`/
/// `&mut Annotations` access) to an evaluator arm currently classified
/// FREE below MUST move that shape to the CAPABLE side — this is a
/// standing obligation of that change, not merely a suggestion.
///
/// Emission-site inventory this whitelist is verified against (plan
/// review round 2, comment 5024575855): `eval/mod.rs:1659-1685,1803-
/// 1813,1853-1861,1935-1957,2167-2220,2364-2366,2718-2754`,
/// `aggregation.rs:238-349,407-454,571-576,624-626`,
/// `hist_range_fns.rs:64-65,143-177,227-311,492-520,625-629,705-706,780-
/// 782`, `histogram_fns.rs:110-115,128-136,262-270`, `binop.rs:111-254`.
/// No other evaluator module (`elementwise.rs`/`datetime.rs`/`labels.rs`/
/// `info.rs`/`staleness.rs`/`quote.rs`/`functions.rs`) touches the sink.
fn expr_may_annotate(expr: &PlanExpr) -> bool {
    match expr {
        // FREE leaves — no evaluator arm here ever touches the sink.
        // `RangeVector` (issue #154) is root-only (never inside a
        // subquery inner) and its arm emits no annotations.
        PlanExpr::Selector(_)
        | PlanExpr::Scalar(_)
        | PlanExpr::StringLiteral(_)
        | PlanExpr::RangeVector { .. }
        | PlanExpr::Time => false,

        // CAPABLE unconditionally: `rate`/`irate`/`increase`/`delta` all
        // carry mixed-floats/not-gauge/mixed-schema warnings and NHCB
        // reconcile infos (`hist_range_fns.rs:65-311`).
        PlanExpr::RangeFn { .. } => true,

        PlanExpr::OverTime { func, source, .. } => {
            over_time_fn_may_annotate(*func) || range_source_may_annotate(source)
        }
        // CAPABLE unconditionally: quantile/predict_linear/
        // double_exponential_smoothing all carry
        // `HistogramIgnoredInMixedRangeInfo` (`hist_range_fns.rs:706-781`).
        PlanExpr::OverTimeParam { .. } => true,
        PlanExpr::AbsentOverTime { source } => range_source_may_annotate(source),
        PlanExpr::Absent { arg, .. } => expr_may_annotate(arg),
        // CAPABLE own shape since issue #154: `SortInRangeQueryWarning`
        // fires whenever the EVALUATING horizon is range-shaped — the
        // engine.go:2165-2168 port, gated on the PER-EVALUATOR
        // `EvalCaches::range_query` scope (a subquery's inner grid is
        // such a horizon, so a sort inside a subquery of an instant
        // query warns like the pin). CAPABLE keeps the subquery
        // envelope retained so the warning-bearing grid points survive
        // pruning.
        PlanExpr::Sort { .. } => true,
        PlanExpr::SortByLabel { .. } => true,
        PlanExpr::LabelReplace { arg, .. } => expr_may_annotate(arg),
        PlanExpr::LabelJoin { arg, .. } => expr_may_annotate(arg),
        // CAPABLE unconditionally: partition warnings, invalid-φ and
        // NaN-observation infos, forced monotonicity (`histogram_fns.rs`).
        PlanExpr::HistogramQuantile { .. } => true,
        // Issue #153: same emission surface as the singular form (per-
        // quantile invalid-φ warnings on top).
        PlanExpr::HistogramQuantiles { .. } => true,
        // FREE own shape (pure accessors, no sink access — `mod.rs:2240-
        // 2266`), recurse into `arg`.
        PlanExpr::HistogramAccessor { arg, .. } => expr_may_annotate(arg),
        PlanExpr::HistogramFraction { .. } => true,
        PlanExpr::Aggregate {
            op, expr, param, ..
        } => {
            agg_op_may_annotate(*op)
                || expr_may_annotate(expr)
                || param.as_deref().is_some_and(expr_may_annotate)
        }
        // Its node's notes: histograms left out, steps without an answer.
        PlanExpr::Compare { .. } => true,
        // FREE own shape (`aggregation.rs:741-810`, no `annos` param),
        // recurse into `expr`.
        PlanExpr::CountValues { expr, .. } => expr_may_annotate(expr),
        // CAPABLE unconditionally: the incompatible-types info fires for
        // ANY operator the moment one operand sample is a histogram
        // (`binop.rs:112-230`).
        PlanExpr::Binary { .. } => true,
        // FREE own shape (verbatim passthrough, `binop.rs:403-430`, no
        // `annos` param), recurse into both operands.
        PlanExpr::SetOp { lhs, rhs, .. } => expr_may_annotate(lhs) || expr_may_annotate(rhs),
        PlanExpr::MathFn {
            arg, scalar_args, ..
        } => expr_may_annotate(arg) || scalar_args.iter().any(|a| expr_may_annotate(a)),
        PlanExpr::ScalarFn { args, .. } => args.iter().any(|a| expr_may_annotate(a)),
        PlanExpr::DateFn { arg, .. } => arg.as_deref().is_some_and(expr_may_annotate),
        PlanExpr::Timestamp { arg, .. } => expr_may_annotate(arg),
        PlanExpr::ScalarOf { arg } => expr_may_annotate(arg),
        PlanExpr::VectorOf { arg } => expr_may_annotate(arg),
        // FREE own shape (`info.rs` has no emission site), recurse into
        // `base`.
        PlanExpr::Info { base, .. } => expr_may_annotate(base),
    }
}

/// The vector at `t_ms` of a node the database answered, its notes taken.
fn pushed_vector(
    node: &PushedNode,
    t_ms: i64,
    caches: &EvalCaches,
) -> Result<Vec<InstantSample>, PromqlError> {
    let vector = node.vector_at(t_ms, &mut caches.node_cursors.borrow_mut());
    let Some(vector) = vector else {
        return Err(PromqlError::Unsupported {
            construct: format!(
                "a pushed aggregate read at {t_ms}, which is not a point of its grid"
            ),
        });
    };
    if !node.annotations.is_empty() {
        caches
            .annotations
            .borrow_mut()
            .merge(node.annotations.clone());
    }
    Ok(vector)
}

/// [`expr_may_annotate`]'s [`RangeSource`] half: a bare selector is
/// always FREE; a subquery source recurses into its own inner — the
/// nested-subquery-poisons-ancestors case (a capable node anywhere
/// beneath a subquery inner makes every enclosing subquery capable too).
fn range_source_may_annotate(source: &RangeSource) -> bool {
    match source {
        // A chart's own annotations come with its points.
        RangeSource::Selector(_) | RangeSource::Chart(_) => false,
        RangeSource::Subquery(sq) => expr_may_annotate(&sq.inner),
    }
}

/// [`expr_may_annotate`]'s [`OverTimeFn`] half (`hist_range_fns.rs:417-
/// 455` dispositions): CAPABLE = {`Sum`, `Avg`, `Min`, `Max`, `Stddev`,
/// `Stdvar`, `Mad`, `Deriv`, `TsOfMin`, `TsOfMax`, `Idelta`} (drop-set
/// info / mixed-agg warn / `instant_value_hist`); FREE = {`Last`,
/// `First`, `Count`, `Present`, `Resets`, `Changes`, `TsOfFirst`,
/// `TsOfLast`} (pure, no `annos` access).
fn over_time_fn_may_annotate(func: OverTimeFn) -> bool {
    match func {
        OverTimeFn::Sum
        | OverTimeFn::Avg
        | OverTimeFn::Min
        | OverTimeFn::Max
        | OverTimeFn::Stddev
        | OverTimeFn::Stdvar
        | OverTimeFn::Mad
        | OverTimeFn::Deriv
        | OverTimeFn::TsOfMin
        | OverTimeFn::TsOfMax
        | OverTimeFn::Idelta => true,
        OverTimeFn::Last
        | OverTimeFn::First
        | OverTimeFn::Count
        | OverTimeFn::Present
        | OverTimeFn::Resets
        | OverTimeFn::Changes
        | OverTimeFn::TsOfFirst
        | OverTimeFn::TsOfLast => false,
    }
}

/// [`expr_may_annotate`]'s [`AggOp`] half (`aggregation.rs:250-454,572,
/// 625`): CAPABLE = {`Sum`, `Avg`, `Min`, `Max`, `Stddev`, `Stdvar`,
/// `Quantile`, `Topk`, `Bottomk`} plus `LimitRatio` (issue #130: its
/// ratio-cap warning surface is now ported, emitted from
/// [`flush_ratio_warnings`]'s horizon-wide extrema — CAPABLE is
/// load-bearing precisely because [`expr_may_annotate`] then disables
/// subquery live-grid pruning, keeping every grid point's param in the
/// extrema, upstream's full `params` buffer); FREE = {`Count`, `Group`,
/// `LimitK`} (no `annos` access at all — `aggregation.rs:438-442,
/// 681-726`).
fn agg_op_may_annotate(op: AggOp) -> bool {
    match op {
        AggOp::Sum
        | AggOp::Avg
        | AggOp::Min
        | AggOp::Max
        | AggOp::Stddev
        | AggOp::Stdvar
        | AggOp::Quantile
        | AggOp::Topk
        | AggOp::Bottomk
        | AggOp::LimitRatio => true,
        AggOp::Count | AggOp::Group | AggOp::LimitK => false,
    }
}

// ---------------------------------------------------------------------------
// Step-invariant once-and-copy preparation (issue #88)
// ---------------------------------------------------------------------------

/// Registers the HIGHEST wrappable step-invariant subtrees as cache
/// roots, evaluating each exactly once at `start_ms` — the evaluation
/// model of upstream's `StepInvariantExpr` arm (engine.go:2563-2600 at
/// the pin: the wrapped expr is evaluated with `endTimestamp =
/// startTimestamp` and the single result duplicated across steps; our
/// range accumulator re-stamps step timestamps itself, so returning the
/// cached clone per step is the exact copy).
///
/// The walk mirrors where upstream `preprocessExprHelper` places
/// `StepInvariantExpr` wrappers: a wrappable-invariant node is a root
/// (descent stops — every evaluated descendant of an invariant node is
/// itself invariant, so roots are pairwise disjoint and never nested);
/// otherwise its children are walked, EXCEPT
///
/// - **aggregate params** — upstream's `AggregateExpr` arm never
///   descends into `n.Param`, so no wrapper ever lands inside one (the
///   param-ignoring quirk's flip side);
/// - **subquery inners** (issue #95) — roots ARE placed inside a
///   [`SubqueryPlan::inner`], but exclusively by [`prepare_subquery`]'s
///   own call anchored at that subquery's `grid_start` (its `subqStart`),
///   NEVER by this walk: this walk still stops at range sources (below),
///   so it can never leak the outer `start_ms` anchor into a subquery
///   inner. Upstream's `preprocessExprHelper` wraps the invariant inner
///   in a nested `StepInvariantExpr` frozen once at `subqStart`
///   (engine.go:4577-4585 at the pin), which #95 reproduces by the
///   `grid_start`-anchored freeze there;
/// - **range sources** as such — a matrix selector is not a [`PlanExpr`]
///   node (upstream: `MatrixSelector` returns `shouldWrap = false`; the
///   enclosing call is the wrap candidate), and an `@`-fixed subquery
///   node needs no root (its materialized grid and per-step slice are
///   already step-invariant by construction).
///
/// Must run AFTER [`prepare_subqueries`]: a root's single evaluation may
/// slice from materialized subquery grids.
///
/// A root is MARKED (`step_invariant_marked`) before its single
/// evaluation, so that evaluation flows through [`eval_step`]'s
/// marked-node count instrument — the one genuine eval the Tier-1
/// `== 1` gate expects; every later count is a cache-bypass regression
/// (review round 1, finding 1). `classifier` memoizes by node address,
/// so the walk classifies each node exactly once overall
/// (`tests::the_prepare_walk_classifies_each_node_once` — finding 3).
#[allow(clippy::too_many_arguments)]
fn prepare_step_invariant<N: Nodes>(
    expr: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    start_ms: i64,
    lookback_ms: i64,
    caches: &mut EvalCaches,
    classifier: &mut crate::plan::StepInvariance<'_>,
    nodes: N,
) -> Result<(), PromqlError> {
    let (invariant, wrappable) = classifier.classify(expr);
    if invariant && wrappable {
        let addr = expr as *const PlanExpr;
        caches.step_invariant_marked.insert(addr);
        let value = eval_step(expr, selectors, data, start_ms, lookback_ms, caches, nodes)?;
        caches.step_invariant.insert(addr, value);
        return Ok(());
    }
    match expr {
        // No children (or none reachable): leaves, and the range-source
        // arms per the doc comment above.
        PlanExpr::Selector(_)
        | PlanExpr::Scalar(_)
        | PlanExpr::StringLiteral(_)
        | PlanExpr::Time
        | PlanExpr::RangeVector { .. }
        | PlanExpr::RangeFn { .. }
        | PlanExpr::OverTime { .. }
        | PlanExpr::AbsentOverTime { .. } => Ok(()),
        // Scalar parameters of a variant call are wrap candidates of
        // their own (upstream wraps invariant args of an unsafe call).
        PlanExpr::OverTimeParam { args, .. } | PlanExpr::ScalarFn { args, .. } => {
            for arg in args {
                prepare_step_invariant(
                    arg,
                    selectors,
                    data,
                    start_ms,
                    lookback_ms,
                    caches,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        PlanExpr::Absent { arg, .. }
        | PlanExpr::Sort { arg, .. }
        | PlanExpr::SortByLabel { arg, .. }
        | PlanExpr::LabelReplace { arg, .. }
        | PlanExpr::LabelJoin { arg, .. }
        | PlanExpr::Timestamp { arg, .. }
        | PlanExpr::ScalarOf { arg }
        | PlanExpr::VectorOf { arg }
        | PlanExpr::HistogramAccessor { arg, .. } => prepare_step_invariant(
            arg,
            selectors,
            data,
            start_ms,
            lookback_ms,
            caches,
            classifier,
            nodes,
        ),
        PlanExpr::DateFn { arg, .. } => match arg {
            Some(arg) => prepare_step_invariant(
                arg,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            ),
            None => Ok(()),
        },
        // Issue #153: variable child count (1 vector + 1..=10 quantiles),
        // so it cannot join the two-child binding below.
        PlanExpr::HistogramQuantiles {
            expr, quantiles, ..
        } => {
            prepare_step_invariant(
                expr,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )?;
            for quantile in quantiles {
                prepare_step_invariant(
                    quantile,
                    selectors,
                    data,
                    start_ms,
                    lookback_ms,
                    caches,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        PlanExpr::HistogramQuantile {
            quantile: first,
            expr: second,
            ..
        }
        | PlanExpr::Binary {
            lhs: first,
            rhs: second,
            ..
        }
        | PlanExpr::SetOp {
            lhs: first,
            rhs: second,
            ..
        } => {
            prepare_step_invariant(
                first,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )?;
            prepare_step_invariant(
                second,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )
        }
        PlanExpr::HistogramFraction {
            lower, upper, expr, ..
        } => {
            prepare_step_invariant(
                lower,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )?;
            prepare_step_invariant(
                upper,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )?;
            prepare_step_invariant(
                expr,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )
        }
        PlanExpr::Compare { .. } => Ok(()),
        // The param (when present) is deliberately NOT walked — see the
        // doc comment.
        PlanExpr::Aggregate { expr, .. } | PlanExpr::CountValues { expr, .. } => {
            prepare_step_invariant(
                expr,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )
        }
        PlanExpr::MathFn {
            arg, scalar_args, ..
        } => {
            prepare_step_invariant(
                arg,
                selectors,
                data,
                start_ms,
                lookback_ms,
                caches,
                classifier,
                nodes,
            )?;
            for scalar_arg in scalar_args {
                prepare_step_invariant(
                    scalar_arg,
                    selectors,
                    data,
                    start_ms,
                    lookback_ms,
                    caches,
                    classifier,
                    nodes,
                )?;
            }
            Ok(())
        }
        // `Info` is never a root (classifier: `(false, false)`); its
        // base may hold lower roots. The registered root's prepared value
        // is only consulted if the base is re-evaluated (the stepping
        // phase reads `PreparedInfo::base_steps` instead) — harmless
        // either way, and faithful to the upstream wrapper placement.
        PlanExpr::Info { base, .. } => prepare_step_invariant(
            base,
            selectors,
            data,
            start_ms,
            lookback_ms,
            caches,
            classifier,
            nodes,
        ),
    }
}

/// One range-vector function input series at one step, already windowed.
struct WindowedSeries {
    labels: Labels,
    /// The source's RETAINED metric name — the fetched series' own
    /// per-row name (issue #85), or the materialized inner series' name
    /// for a subquery source. Under the delayed model (issue #86) every
    /// range-function output retains it; the verdict is `drop_name`.
    metric_name: Option<String>,
    /// The input's own delayed verdict (`false` for a selector source —
    /// a fetched series always keeps its name; the materialized inner
    /// series' latched verdict for a subquery source). The consuming arm
    /// ORs the function's verdict in (upstream
    /// `seriesDropName = dropName || inputDropName`, engine.go:2281).
    drop_name: bool,
    samples: Vec<Sample>,
    /// Issue #155: the optional start-timestamp channel, windowed in
    /// lockstep with `samples` (aligned 1:1, `0` = unset). `Some` only
    /// for a Selector source whose fetched series carried
    /// [`FetchedSeries::start_ts`]; a Subquery source always cuts it.
    /// Consumed only by the `RangeFn` (rate/irate/increase) and
    /// `OverTime::Resets` arms — the `engine.go:2243-2246` gate.
    st: Option<Vec<i64>>,
}

/// The extended range-selector mode (issue #150) of a [`WindowedSource`],
/// derived from the selector's flags. `Plain` for every subquery source
/// (the parser rejects a modifier on a subquery) and every unmodified
/// selector. `Anchored`/`Smoothed` widen only the sample slice — the
/// `(lower_excl, upper_incl]` bounds stay ORIGINAL so the extended ports
/// have the correct boundary math and `isRate` divisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeMode {
    Plain,
    Anchored,
    Smoothed,
}

/// Issue #18: a selector's window at evaluation time `t_ms`: its end
/// `eff_t`, the range it is read with, and whether its series come from the
/// second read. Without `fill`, `(@ or t) − offset` and the selector's own
/// range, from the first read. Filled, a time at or before the last bucket
/// end is already a bucket end, read from the first read over `range_ms`;
/// a later one from the second, over `tail_range_ms`.
fn window_end(sel: &SelectorSpec, t_ms: i64) -> (i64, Option<i64>, bool) {
    let end_ms = sel.data_time(t_ms) as i64;
    match sel.fill {
        Some(fill) if t_ms > fill.until_ms => (end_ms, fill.tail_range_ms, true),
        _ => (end_ms, sel.range_ms, false),
    }
}

/// Issue #795: a range query whose root is a plain selector. Each series'
/// labels are cloned once and its identity hashed once; the step loop does
/// both at every step. Same points, same order, same latch (`drop_name`
/// false) as the step loop.
fn selector_range(
    sel: &SelectorSpec,
    data: &EvalData<'_>,
    params: &crate::plan::PlanParams,
    cancel: &CancelToken,
) -> Result<Vec<RangeSeries>, PromqlError> {
    let mut index: HashMap<(Option<&str>, &Labels), usize> = HashMap::new();
    let mut out: Vec<RangeSeries> = Vec::new();
    // Per read (first, second): each fetched series' index into `out`.
    let mut slots: [Vec<Option<usize>>; 2] = [Vec::new(), Vec::new()];
    let fill = sel.fill;
    let mut t_ms = params.start_ms;
    while t_ms <= params.end_ms {
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let tau = match fill {
            Some(f) if t_ms <= f.until_ms => -(-t_ms).div_euclid(f.width_ms) * f.width_ms,
            _ => t_ms,
        };
        let (eff_t, _, tail) = window_end(sel, tau);
        let read = data.get_read(sel.id, tail);
        let slot = &mut slots[usize::from(tail)];
        // Issue #917: what this step allocates, by capacity, charged at its
        // end.
        let mut step_bytes = 0usize;
        if slot.len() != read.len() {
            let cap = slot.capacity();
            *slot = vec![None; read.len()];
            step_bytes +=
                slot.capacity().saturating_sub(cap) * std::mem::size_of::<Option<usize>>();
        }
        for (group, series) in read.chunks(SERIES_AN_ASK).enumerate() {
            cancel.check()?;
            let first = group * SERIES_AN_ASK;
            for (position, series) in (first..).zip(series) {
                let Some(sample) =
                    staleness::instant_value(&series.samples, eff_t, params.lookback_ms)
                else {
                    continue;
                };
                let i = match slot[position] {
                    Some(i) => i,
                    None => {
                        let name = series.metric_name.as_deref().or(sel.metric_name.as_deref());
                        let (index_cap, out_cap) = (index.capacity(), out.capacity());
                        let mut created = false;
                        let i = *index.entry((name, &series.labels)).or_insert_with(|| {
                            created = true;
                            out.push(RangeSeries {
                                labels: series.labels.clone(),
                                metric_name: name.map(str::to_owned),
                                drop_name: false,
                                points: Vec::new(),
                            });
                            out.len() - 1
                        });
                        if created {
                            let entry = std::mem::size_of::<((Option<&str>, &Labels), usize)>();
                            step_bytes += (out.capacity() - out_cap)
                                * std::mem::size_of::<RangeSeries>()
                                + map_table_bytes(index.capacity(), entry)
                                - map_table_bytes(index_cap, entry)
                                + held_label_bytes(&out[i].labels, out[i].metric_name.as_ref());
                        }
                        slot[position] = Some(i);
                        i
                    }
                };
                if let Some(histogram) = &sample.h {
                    step_bytes += histogram.bytes();
                }
                let cap = out[i].points.capacity();
                out[i].points.push(Point {
                    t_ms,
                    v: sample.v,
                    h: sample.h,
                });
                step_bytes += (out[i].points.capacity() - cap) * std::mem::size_of::<Point>();
            }
        }
        cancel.charge(step_bytes as u64);
        t_ms += params.step_ms;
    }
    out.sort_by(|a, b| (&a.labels, &a.metric_name).cmp(&(&b.labels, &b.metric_name)));
    Ok(out)
}

/// A range source resolved at one evaluation step: the `(lower_excl,
/// upper_incl]` window (`upper_incl` = the effective evaluation time) and
/// every series' windowed, non-stale samples — the shared input for all
/// four range-function arms (issue #83's `eval_range_source` helper).
struct WindowedSource {
    range_ms: i64,
    lower_excl: i64,
    upper_incl: i64,
    /// Issue #150: the extended range-selector mode. `Plain` unless the
    /// underlying selector carried `anchored`/`smoothed`.
    mode: RangeMode,
    series: Vec<WindowedSeries>,
}

/// How many series one step's loop works through between two asks whether to
/// stop: the loops that work through each series' window, and those that add
/// to its points, whose lists all grow, and are moved, at the same step. The
/// ask is outside the inner loop, where it made that loop slower.
const SERIES_AN_ASK: usize = 64;

fn windowed_range_source(
    source: &RangeSource,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    subqueries: &SubqueryCache,
    t_ms: i64,
    lookback_ms: i64,
    cancel: &CancelToken,
) -> Result<WindowedSource, PromqlError> {
    let source_view = match source {
        RangeSource::Selector(id) => {
            let sel = &selectors[*id];
            let (eff_t, range_ms, tail) = window_end(sel, t_ms);
            let range_ms =
                range_ms.expect("plan() only ever builds a range source over a matrix selector");
            let lower_excl = eff_t - range_ms;
            // Issue #150: the ORIGINAL `(lower_excl, eff_t]` bounds stay
            // fixed; the extended modes only widen the fetched sample slice
            // (anchored: `(lower−lb, upper]`; smoothed: `(lower−lb,
            // upper+lb]`) — engine.go:1007-1021's per-step window extension.
            let mode = if sel.anchored {
                RangeMode::Anchored
            } else if sel.smoothed {
                RangeMode::Smoothed
            } else {
                RangeMode::Plain
            };
            let (slice_lower, slice_upper) = match mode {
                RangeMode::Plain => (lower_excl, eff_t),
                RangeMode::Anchored => (lower_excl - lookback_ms, eff_t),
                RangeMode::Smoothed => (lower_excl - lookback_ms, eff_t + lookback_ms),
            };
            let read = data.get_read(*id, tail);
            // Collected from results, it would not know its length, and move
            // its rows as it grows, at each step.
            let mut series = Vec::with_capacity(read.len());
            for fetched in read {
                cancel.check()?;
                #[cfg(test)]
                tests::windowed_visits::add(*id);
                // Issue #155: a series carrying the ST channel windows
                // sample/ST PAIRS (the stale filter drops the paired
                // ST too); the overwhelmingly common `None` case takes
                // the untouched pre-change path.
                let (samples, st) = match &fetched.start_ts {
                    // Issue #18 part B (plan Q12): a window reaching
                    // time no rollup level covers reads the raw samples.
                    None => match &fetched.raw_overlay {
                        Some(o) if o.touches(lower_excl, eff_t) => (
                            windowed_non_stale(&o.samples, slice_lower, slice_upper),
                            None,
                        ),
                        _ => (
                            windowed_non_stale(&fetched.samples, slice_lower, slice_upper),
                            None,
                        ),
                    },
                    Some(st) => {
                        let (samples, st) = windowed_non_stale_with_st(
                            &fetched.samples,
                            st,
                            slice_lower,
                            slice_upper,
                        );
                        (samples, Some(st))
                    }
                };
                series.push(WindowedSeries {
                    labels: fetched.labels.clone(),
                    // Per-series name (issue #85), with the same
                    // concrete-name-only fallback the `Selector` arm
                    // documents.
                    metric_name: fetched
                        .metric_name
                        .clone()
                        .or_else(|| sel.metric_name.clone()),
                    drop_name: false,
                    samples,
                    st,
                });
            }
            WindowedSource {
                range_ms,
                lower_excl,
                upper_incl: eff_t,
                mode,
                series,
            }
        }
        RangeSource::Subquery(sq) => {
            let materialized = subqueries
                .get(&(sq.as_ref() as *const _))
                // Documented invariant: `prepare_subqueries` walks the
                // exact same tree `eval_step` walks and always inserts an
                // entry (empty grids included) before stepping begins.
                .expect("prepare_subqueries materializes every subquery before stepping");
            let window = (sq.range_ms, sq.offset_ms, sq.at_ms);
            windowed_points(materialized, window, t_ms, cancel)?
        }
        RangeSource::Chart(chart) => {
            let window = (chart.range_ms, chart.offset_ms, chart.at_ms);
            windowed_points(data.base.chart(chart.chart), window, t_ms, cancel)?
        }
    };
    // M7-A5b-ii/iii: the blanket "reject any histogram in the window"
    // guard that used to live here (M7-A5a) is gone — every `RangeFn`/
    // `OverTimeFn`/`OverTimeParamFn` now has its real pinned histogram
    // disposition (`hist_range_fns`); no 422 histogram guard remains
    // anywhere in the evaluator.
    Ok(source_view)
}

/// The window `(range, offset, @)` at the step `t_ms` over a subquery's points,
/// worked out here or read as a chart.
fn windowed_points(
    points: &MaterializedSubquery,
    (range_ms, offset_ms, at_ms): (i64, i64, Option<i64>),
    t_ms: i64,
    cancel: &CancelToken,
) -> Result<WindowedSource, PromqlError> {
    let eff_t = at_ms.unwrap_or(t_ms) - offset_ms;
    let lower_excl = eff_t - range_ms;
    // Slice this step's (mint, maxt] window from the shared
    // materialized grid — never re-evaluate the inner expression.
    // Materialized values are computed, never stale-marked, so a
    // plain slice (no stale filter) is exact.
    let mut series = Vec::with_capacity(points.series.len());
    for inner_series in &points.series {
        cancel.check()?;
        let start = inner_series
            .samples
            .partition_point(|p| p.t_ms <= lower_excl);
        let end = inner_series.samples.partition_point(|p| p.t_ms <= eff_t);
        series.push(WindowedSeries {
            labels: inner_series.labels.clone(),
            metric_name: inner_series.metric_name.clone(),
            drop_name: inner_series.drop_name,
            samples: inner_series.samples[start..end].to_vec(),
            // Issue #155: subqueries CUT start-timestamp
            // propagation — materialized inner series never
            // carry the channel (upstream: a materialized
            // `storageSeriesIterator.AtST` returns 0,
            // `promql/value.go:528-530`; witnessed by
            // `start_timestamps.test:35-40,:90-96`).
            st: None,
        });
    }
    Ok(WindowedSource {
        range_ms,
        lower_excl,
        upper_incl: eff_t,
        // A subquery source can never carry a modifier (the parser
        // rejects `foo[5m:1m] anchored`).
        mode: RangeMode::Plain,
        series,
    })
}

/// Issue #154: evaluates the root-only [`PlanExpr::RangeVector`] — the
/// top-level matrix selector of an instant query. One `(eff_t − range,
/// eff_t]` window slice per fetched series with stale markers dropped
/// (upstream `matrixIterSlice` skips stale NaNs), series with no
/// in-window samples omitted (upstream appends only `totalSize > 0`
/// series, engine.go:2864-2868), `__name__` KEPT (a raw selection, no
/// `drop_name`), output sorted `(labels, metric_name)`. A no-match or
/// all-empty selection is `Matrix(vec![])`. Single pass over the fetched
/// samples — no per-step loop, no extra allocation beyond the output.
///
/// Issue #166: an extended (anchored/smoothed) root widens the slice by
/// lookback (anchored: `(lower−lb, eff_t]`; smoothed: `(lower−lb,
/// eff_t+lb]` — the [`windowed_range_source`] mode rules, mirroring
/// upstream `matrixSelector`'s mint/maxt widening, engine.go:2821-2828),
/// aborts the whole query on any histogram point in a widened window
/// (`ev.errorf`, :2849-2857), then runs [`extended::extend_floats`]
/// against the ORIGINAL bounds — still omitting series whose extension
/// comes back empty. The `Plain` path is byte-identical to #154's.
fn eval_range_vector_root(
    source: &RangeSource,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    t_ms: i64,
    lookback_ms: i64,
    cancel: &CancelToken,
) -> Result<QueryValue, PromqlError> {
    let RangeSource::Selector(id) = source else {
        // `plan()` only ever lifts a bare MATRIX selector into this
        // root; a subquery root keeps its nested rejection (defense in
        // depth, never reachable through `plan()`).
        return Err(PromqlError::Unsupported {
            construct: "subquery as a top-level range-vector query".to_string(),
        });
    };
    let sel = &selectors[*id];
    let eff_t = sel.data_time(t_ms) as i64;
    let range_ms = sel
        .range_ms
        .expect("plan() only ever builds a range source over a matrix selector");
    let lower_excl = eff_t - range_ms;
    let mode = if sel.anchored {
        RangeMode::Anchored
    } else if sel.smoothed {
        RangeMode::Smoothed
    } else {
        RangeMode::Plain
    };
    let (slice_lower, slice_upper) = match mode {
        RangeMode::Plain => (lower_excl, eff_t),
        RangeMode::Anchored => (lower_excl - lookback_ms, eff_t),
        RangeMode::Smoothed => (lower_excl - lookback_ms, eff_t + lookback_ms),
    };
    let mut out: Vec<RangeSeries> = Vec::new();
    for series in data.get(*id) {
        cancel.check()?;
        let samples = windowed_non_stale(&series.samples, slice_lower, slice_upper);
        let samples = match mode {
            RangeMode::Plain => samples,
            RangeMode::Anchored | RangeMode::Smoothed => {
                // Per series, in the pin's order (engine.go:2846-2868):
                // any histogram point in the widened, stale-filtered
                // window aborts the WHOLE query (`ev.errorf`; a lone
                // stale histogram marker was already dropped above, like
                // `matrixIterSlice`'s stale skip), then `extendFloats`
                // runs against the ORIGINAL selector bounds.
                if samples.iter().any(|s| s.h.is_some()) {
                    return Err(PromqlError::ExtendedHistogram {
                        modifier: match mode {
                            RangeMode::Anchored => "anchored",
                            _ => "smoothed",
                        },
                    });
                }
                extended::extend_floats(
                    &samples,
                    lower_excl,
                    eff_t,
                    matches!(mode, RangeMode::Smoothed),
                )
            }
        };
        if samples.is_empty() {
            continue;
        }
        out.push(RangeSeries {
            labels: series.labels.clone(),
            metric_name: series
                .metric_name
                .clone()
                .or_else(|| sel.metric_name.clone()),
            drop_name: false,
            points: samples
                .into_iter()
                .map(|s| Point {
                    t_ms: s.t_ms,
                    v: s.v,
                    h: s.h,
                })
                .collect(),
        });
    }
    out.sort_by(|a, b| (&a.labels, &a.metric_name).cmp(&(&b.labels, &b.metric_name)));
    Ok(QueryValue::Matrix(out))
}

/// Slices `samples` (sorted ascending) to the left-open right-closed
/// window `(lower_excl, upper_incl]` and drops any stale-NaN-marked
/// sample — the shared windowing step for both range functions and
/// `*_over_time`.
fn windowed_non_stale(samples: &[Sample], lower_excl: i64, upper_incl: i64) -> Vec<Sample> {
    let start = samples.partition_point(|s| s.t_ms <= lower_excl);
    let end = samples.partition_point(|s| s.t_ms <= upper_incl);
    // M7-A5a: drop BOTH float and histogram stale markers (`Sample::is_stale`
    // folds the `sum`-bit case). Float-only samples take the identical
    // `v`-bit path as before, so float range output stays byte-identical.
    samples[start..end]
        .iter()
        .filter(|s| !s.is_stale())
        .cloned()
        .collect()
}

/// [`windowed_non_stale`]'s paired variant for a series carrying the
/// start-timestamp channel (issue #155): identical `(lower_excl,
/// upper_incl]` slicing and stale filtering, moving `(sample, st)` pairs
/// TOGETHER so the aligned-channel invariant survives windowing (a
/// desync would shift every reset placement by one).
fn windowed_non_stale_with_st(
    samples: &[Sample],
    st: &[i64],
    lower_excl: i64,
    upper_incl: i64,
) -> (Vec<Sample>, Vec<i64>) {
    debug_assert_eq!(
        samples.len(),
        st.len(),
        "start_ts must be aligned 1:1 with samples"
    );
    let start = samples.partition_point(|s| s.t_ms <= lower_excl);
    let end = samples.partition_point(|s| s.t_ms <= upper_incl);
    let mut out_samples = Vec::with_capacity(end - start);
    let mut out_st = Vec::with_capacity(end - start);
    for (sample, &s_st) in samples[start..end].iter().zip(&st[start..end]) {
        if !sample.is_stale() {
            out_samples.push(sample.clone());
            out_st.push(s_st);
        }
    }
    (out_samples, out_st)
}

/// Issue #150: `extrapolatedRate`'s anchored/smoothed branch
/// (functions.go:459-470) — the mixed / all-histogram / all-float dispatch
/// over the already extended-windowed `samples`. Only Rate/Increase/Delta
/// reach here (the plan-time allow-list rejects every other function on an
/// anchored/smoothed selector); the `(is_counter, is_rate)` pair follows
/// `extrapolatedRate`'s own callers.
#[allow(clippy::too_many_arguments)]
fn eval_extended_range_fn(
    func: crate::plan::RangeFn,
    samples: &[Sample],
    range_ms: i64,
    range_start_ms: i64,
    range_end_ms: i64,
    smoothed: bool,
    metric_name: &str,
    pos: usize,
    annos: &mut Annotations,
) -> Option<hist_range_fns::RangeValue> {
    use crate::plan::RangeFn;
    let (is_counter, is_rate) = match func {
        RangeFn::Rate => (true, true),
        RangeFn::Increase => (true, false),
        RangeFn::Delta => (false, false),
        RangeFn::Irate => unreachable!("irate is not in the anchored/smoothed allow-list"),
    };
    let hist_count = samples.iter().filter(|s| s.h.is_some()).count();
    if hist_count > 0 && hist_count < samples.len() {
        // Issue #128: `args[0].PositionRange()` (functions.go:459-462).
        annos.warning_at(
            pos,
            crate::annotations::messages::mixed_floats_histograms_warning(metric_name),
        );
        return None;
    }
    if hist_count > 0 {
        extended::extended_histogram_rate(
            samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            smoothed,
            is_counter,
            is_rate,
            metric_name,
            pos,
            annos,
        )
    } else if !samples.is_empty() {
        extended::extended_rate(
            samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            smoothed,
            is_counter,
            is_rate,
        )
        .map(hist_range_fns::RangeValue::Float)
    } else {
        None
    }
}

/// Converts a [`hist_range_fns::RangeValue`] into the `(v, h)` pair
/// [`InstantSample`] carries — `v: 0.0` for a histogram result (matching
/// [`crate::value::Sample::hist`]'s convention: `h` disambiguates).
fn range_value_to_sample_fields(
    value: hist_range_fns::RangeValue,
) -> (f64, Option<Box<pulsus_model::FloatHistogram>>) {
    match value {
        hist_range_fns::RangeValue::Float(v) => (v, None),
        hist_range_fns::RangeValue::Histogram(h) => (0.0, Some(Box::new(h))),
    }
}

/// Converts a [`hist_range_fns::OverTimeValue`] into the `(v, h)` pair
/// [`InstantSample`] carries — see [`range_value_to_sample_fields`].
fn over_time_value_to_sample_fields(
    value: hist_range_fns::OverTimeValue,
) -> (f64, Option<Box<pulsus_model::FloatHistogram>>) {
    match value {
        hist_range_fns::OverTimeValue::Float(v) => (v, None),
        hist_range_fns::OverTimeValue::Histogram(h) => (0.0, Some(Box::new(h))),
    }
}

// M7-A5b-iii: the A5a `histogram_unsupported`/`reject_histogram_vector`/
// `reject_histogram_samples` guard trio is fully retired — every derived
// operation now carries its pinned native-histogram disposition
// (compute / drop+info / passthrough), `predict_linear`/
// `double_exponential_smoothing` included
// (`hist_range_fns::eval_over_time_param_hist`, the last holdout).

/// M7-A5b-i port of upstream `EvalNodeHelper.resetHistograms`
/// (`engine.go:1311-1373`, pinned `40af9c2`): partitions
/// `histogram_quantile`/`histogram_fraction`'s input vector into
/// native-histogram samples and classic `le`-bucket groups, then applies
/// the native/classic same-timestamp conflict filter — an identity
/// carrying BOTH classic buckets and a native histogram evaluates
/// NEITHER, and `NewMixedClassicNativeHistogramsWarning` fires once per
/// conflicting native sample (`engine.go:1358-1369`: the classic group is
/// deleted and the native sample's `H` nil'd, so both are dropped).
/// Upstream keys the native side on the FULL label set (`Metric.Bytes`)
/// and the classic side on labels-without-`le`
/// (`BytesWithoutLabels(le)`); mirrored as `(metric_name, labels)` vs
/// `(metric_name, labels.without("le"))` — same values under the
/// name-outside-`Labels` split.
///
/// A classic (float) sample whose `le` label is missing or unparsable is
/// SKIPPED with a [`crate::annotations::messages::bad_bucket_label_warning`]
/// (`#124` review finding 4) — matching upstream's `resetHistograms`
/// exactly (`engine.go:1331-1341`): the bucket is dropped from its group,
/// not the whole query rejected. This corrects a pre-A5b (M2-era)
/// divergence that used to hard-error here.
fn partition_histogram_inputs(
    samples: Vec<InstantSample>,
    caches: &EvalCaches,
    arg_pos: usize,
) -> (
    Vec<InstantSample>,
    HashMap<SeriesIdentity, Vec<functions::Bucket>>,
) {
    let le_key = "le".to_string();
    let mut native: Vec<InstantSample> = Vec::new();
    let mut groups: HashMap<SeriesIdentity, Vec<functions::Bucket>> = HashMap::new();
    for sample in samples {
        if sample.h.is_some() {
            native.push(sample);
            continue;
        }
        // Group key = the FULL retained identity minus `le` (issue #86):
        // upstream's bucket signature is `BytesWithoutLabels(le)` over the
        // whole metric — under the delayed model that still includes the
        // retained `__name__` (`excludedLabels` at the pin is `le` alone,
        // quantile.go:51), so two bucket families sharing non-name labels
        // never merge; the output retains the group's name with
        // `drop_name: true`.
        let le_str = sample.labels.get("le").unwrap_or("");
        let le: Result<f64, _> = le_str.parse();
        let Ok(le) = le else {
            // Issue #128: `arg.PositionRange()` — resetHistograms' own
            // vector-argument position (engine.go:1336).
            caches.annotations.borrow_mut().warning_at(
                arg_pos,
                crate::annotations::messages::bad_bucket_label_warning(
                    sample.metric_name.as_deref().unwrap_or(""),
                    le_str,
                ),
            );
            continue;
        };
        let key = (
            sample.metric_name.clone(),
            sample.labels.without(std::slice::from_ref(&le_key)),
        );
        groups.entry(key).or_default().push(functions::Bucket {
            le,
            count: sample.v,
        });
    }
    // The conflict filter (`engine.go:1354-1371`): drop BOTH sides + warn.
    native.retain(|sample| {
        let key = (sample.metric_name.clone(), sample.labels.clone());
        if groups.get(&key).is_some_and(|b| !b.is_empty()) {
            // Issue #128: `arg.PositionRange()` (engine.go:1362-1365).
            caches.annotations.borrow_mut().warning_at(
                arg_pos,
                crate::annotations::messages::mixed_classic_native_histograms_warning(
                    sample.metric_name.as_deref().unwrap_or(""),
                ),
            );
            groups.remove(&key);
            false
        } else {
            true
        }
    });
    (native, groups)
}

/// Issue #153: port of `labels.FormatOpenMetricsFloat`
/// (`model/labels/float.go:35-60`, pinned `40af9c2`) — Go `%g` shortest
/// formatting with `".0"` appended when the result carries neither `.`
/// nor `e`. The hardcoded cases run FIRST, exactly as the pin's switch:
/// `f == 0` catches `-0.0` too (Go `-0.0 == 0` is true), which is
/// load-bearing — falling through would render `-0.0` as `"-0.0"` via
/// [`crate::annotations::go_float::format_g`]'s `"-0"`.
fn format_open_metrics_float(value: f64) -> String {
    if value == 1.0 {
        return "1.0".to_string();
    }
    if value == 0.0 {
        return "0.0".to_string();
    }
    if value == -1.0 {
        return "-1.0".to_string();
    }
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    let text = crate::annotations::go_float::format_g(value);
    if text.contains('.') || text.contains('e') {
        text
    } else {
        format!("{text}.0")
    }
}

/// Issue #153: stamps the quantile label onto one output sample's
/// identity — `Labels::set` overwrites an existing entry (upstream
/// `getOrCreateLblsWithQuantile`'s `labels.Builder.Set`); `"__name__"`
/// routes to the metric-name channel instead (`Labels` carries the name
/// outside the map by construction — the `count_values` precedent). The
/// caller keeps `drop_name: true`, so the `__name__` route's net effect
/// equals the pin's Set-then-DropName.
fn set_quantile_label(
    mut labels: Labels,
    metric_name: Option<String>,
    label: &str,
    q_str: &str,
) -> (Labels, Option<String>) {
    if label == "__name__" {
        (labels, Some(q_str.to_string()))
    } else {
        labels.set(label.to_string(), q_str.to_string());
        (labels, metric_name)
    }
}

/// Issue #964 part 3a: a `label_replace` node through its kept outputs.
/// Out of line, so `eval_step`'s code and frame do not grow.
#[inline(never)]
fn relabel_step(
    maps: &RefCell<NodeMaps>,
    expr: &PlanExpr,
    vector: Vec<InstantSample>,
    dst: &str,
    replacement: &str,
    src: &str,
    re: &regex::Regex,
) -> Result<Vec<InstantSample>, PromqlError> {
    let mut nodes = maps.borrow_mut();
    if vector.is_empty() {
        nodes.retire_relabel(expr);
        return Ok(vector);
    }
    let node = nodes.relabels.entry(expr as *const PlanExpr).or_default();
    node.label_replace(vector, dst, replacement, src, re)
}

/// Issue #964 part 3a: a vector–vector node through its kept signatures.
#[inline(never)]
fn match_vector_step(
    maps: &RefCell<NodeMaps>,
    expr: &PlanExpr,
    (op, bool_modifier, matching, group): (
        crate::plan::BinOp,
        bool,
        &crate::plan::Matching,
        &crate::plan::Group,
    ),
    (left, right): (&[InstantSample], &[InstantSample]),
    pos: usize,
    annos: &mut Annotations,
) -> Result<Vec<InstantSample>, PromqlError> {
    let mut nodes = maps.borrow_mut();
    if left.is_empty() || right.is_empty() {
        // `binop::vector_vector` without fill answers empty here.
        nodes.retire_match(expr);
        return Ok(Vec::new());
    }
    let node = nodes.matches.entry(expr as *const PlanExpr).or_default();
    node.vector_vector(op, bool_modifier, matching, group, left, right, pos, annos)
}

/// Issue #964 part 3a: a set-operator node through its kept signatures.
#[inline(never)]
fn match_set_step(
    maps: &RefCell<NodeMaps>,
    expr: &PlanExpr,
    op: crate::plan::SetOp,
    matching: &crate::plan::Matching,
    left: &[InstantSample],
    right: &[InstantSample],
) -> Vec<InstantSample> {
    let mut nodes = maps.borrow_mut();
    if left.is_empty() || right.is_empty() {
        // The empty-side answers of `binop::set_op`, without its key table.
        nodes.retire_match(expr);
        return match op {
            crate::plan::SetOp::And => Vec::new(),
            crate::plan::SetOp::Unless => left.to_vec(),
            crate::plan::SetOp::Or => left.iter().chain(right).cloned().collect(),
        };
    }
    let node = nodes.matches.entry(expr as *const PlanExpr).or_default();
    node.set_op(op, matching, left, right)
}

fn eval_step<N: Nodes>(
    expr: &PlanExpr,
    selectors: &[SelectorSpec],
    data: &EvalData<'_>,
    t_ms: i64,
    lookback_ms: i64,
    caches: &EvalCaches,
    nodes: N,
) -> Result<StepValue, PromqlError> {
    // Issue #88: a step-invariant cache root short-circuits to its
    // once-evaluated value — the copy half of once-and-copy (the range
    // accumulator/consuming arm stamps the step time, exactly like
    // upstream's duplicate-with-changed-timestamps). The `is_empty()`
    // guard keeps the common no-`@` query path at one bool check per
    // node, never a hash probe.
    if !caches.step_invariant_marked.is_empty() {
        let addr = expr as *const PlanExpr;
        if let Some(cached) = caches.step_invariant.get(&addr) {
            return Ok(cached.clone());
        }
        // A MARKED root reaching past the cache probe is being genuinely
        // evaluated. That happens exactly once — the prep-pass eval in
        // `prepare_step_invariant`, which marks before evaluating so
        // this instrument observes it. Any additional increment is a
        // per-step cache-bypass regression (review round 1, finding 1),
        // tripping the Tier-1 `== 1` gate.
        if caches.step_invariant_marked.contains(&addr) {
            caches
                .step_invariant_evals
                .set(caches.step_invariant_evals.get() + 1);
        }
    }
    match expr {
        PlanExpr::Scalar(v) => Ok(StepValue::Scalar(*v)),

        // Issue #86 (M6-08d): a top-level string-literal query — the
        // literal's value verbatim; the wire timestamp is stamped by the
        // response encoder (the `Scalar`/`at_ms` precedent).
        PlanExpr::StringLiteral(s) => Ok(StepValue::String(s.clone())),

        // Issue #154: root-only, handled by `evaluate_counted_with`'s
        // matrix short-circuit BEFORE any stepping — a `StepValue` has
        // no matrix shape, so reaching here is a plan-invariant breach
        // (defense in depth, never reachable through `plan()`).
        PlanExpr::RangeVector { .. } => Err(PromqlError::Unsupported {
            construct: "range vector outside an instant-query root".to_string(),
        }),

        // Issue #37: a bare selector returns the **verbatim value of an
        // existing series** — Prometheus keeps `__name__` here (captured:
        // `query.name_selector_keeps_get.json`; PROVENANCE.md's
        // "`__name__` keep/drop rule" table).
        //
        // Issue #85 (M6-08c): the name comes from the fetched series' own
        // `FetchedSeries::metric_name` channel — a matcher-only/
        // regex-`__name__` selector (`sel.metric_name: None`) matches
        // series across metrics, and each output element must carry its
        // own series' real name. The fetch layer (live:
        // `pulsus-read::metrics::exec`'s per-metric cache resolution;
        // hermetic: the corpus test store) owns both the
        // `sel.name_matchers` filter and the per-series name; the
        // evaluator never re-derives either. The `or_else` fallback to
        // `sel.metric_name` fires only for a **concrete-name** selector
        // whose fetch left the per-series channel empty — sound by the
        // fetch contract (every series of a `Some(name)` selector was
        // fetched under `PREWHERE metric_name = name` and is provably
        // that metric); it can never resurrect the pre-#85 single-name
        // synthesis for a multi-metric selector, whose spec name is
        // `None` by construction.
        PlanExpr::Selector(id) => {
            let sel = &selectors[*id];
            // Issue #83: an own `@` fixes the evaluation time (offset
            // applies relative to it) — step-invariant by construction.
            // Issue #18: a filled selector's later steps read the second
            // read.
            let (eff_t, _, tail) = window_end(sel, t_ms);
            let mut out = Vec::new();
            // Issue #150: a `smoothed` instant selector interpolates over the
            // `(eff_t−lb, eff_t+lb]` window per step (`smoothSeries`); the
            // metric name is KEPT (it is still a selection). An `anchored`
            // instant selector is a no-op upstream (engine.go only widens for
            // `Smoothed` in the instant arm), so it falls through unchanged.
            if sel.smoothed {
                for group in data.get_read(*id, tail).chunks(SERIES_AN_ASK) {
                    caches.cancel.check()?;
                    for series in group {
                        let metric_name = series
                            .metric_name
                            .clone()
                            .or_else(|| sel.metric_name.clone());
                        let smoothed = {
                            let mut annos = caches.annotations.borrow_mut();
                            // Issue #128: the smoothed instant selector's
                            // annotations carry the SELECTOR's own position
                            // (`ev.smoothSeries(e.Series, e.Offset,
                            // e.PositionRange())`, engine.go:2540).
                            extended::smoothed_instant(
                                &series.samples,
                                eff_t,
                                lookback_ms,
                                metric_name.as_deref().unwrap_or(""),
                                sel.pos_start,
                                &mut annos,
                            )
                        };
                        if let Some((float, histogram)) = smoothed {
                            out.push(InstantSample {
                                labels: series.labels.clone(),
                                metric_name,
                                drop_name: false,
                                t_ms,
                                v: float,
                                h: histogram,
                            });
                        }
                    }
                }
                return Ok(StepValue::Vector(out));
            }
            for group in data.get_read(*id, tail).chunks(SERIES_AN_ASK) {
                caches.cancel.check()?;
                for series in group {
                    if let Some(sample) =
                        staleness::instant_value(&series.samples, eff_t, lookback_ms)
                    {
                        // M7-A5a: a bare selector is the one selection site that
                        // carries the native-histogram channel through to the
                        // vector; every derived construct below produces floats
                        // (`h: None`) until the A5b function set lands.
                        out.push(InstantSample {
                            labels: series.labels.clone(),
                            metric_name: series
                                .metric_name
                                .clone()
                                .or_else(|| sel.metric_name.clone()),
                            drop_name: false,
                            t_ms,
                            v: sample.v,
                            h: sample.h,
                        });
                    }
                }
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #37: `rate`/`irate`/`increase`/`delta` **compute** a new
        // value from the windowed samples — a name-DROPPING class. Under
        // the delayed model (issue #86) the input's name is RETAINED with
        // `drop_name: true` (upstream funcCall wrapper: `seriesDropName =
        // dropName || inputDropName`, engine.go:2281 — `dropName` is true
        // for every range function but last/first_over_time), so a
        // downstream `label_replace(rate(…), …, "__name__", …)` still
        // reads it; the terminal cleanup nulls it. Issue #83: the source
        // may be a subquery — `windowed_range_source` slices its step
        // window from the once-materialized union grid.
        // M7-A5b-ii: histogram-aware — `hist_range_fns::eval_range_fn_hist`
        // dispatches float-only windows to the byte-unchanged
        // `functions::eval_range_fn` internally and adds the native-
        // histogram `rate`/`increase`/`delta`/`irate` semantics.
        PlanExpr::RangeFn {
            func,
            source,
            arg0_start,
        } => {
            let src = windowed_range_source(
                source,
                selectors,
                data,
                &caches.subqueries,
                t_ms,
                lookback_ms,
                &caches.cancel,
            )?;
            // Issue #18: the reader rounds a `rate` or `increase` range up
            // to whole level buckets; a rounded `increase` is scaled back to
            // the range asked, so it stays `rate × range`. The range read is
            // the one of the read in use.
            let scale = match source {
                RangeSource::Selector(id) if func.grows_with_range() => {
                    selectors[*id].written_scale(src.range_ms)
                }
                _ => None,
            };
            let mut out = Vec::new();
            let mut windows = src.series.into_iter();
            while !windows.as_slice().is_empty() {
                caches.cancel.check()?;
                for series in windows.by_ref().take(SERIES_AN_ASK) {
                    let metric_name = series.metric_name.as_deref().unwrap_or("");
                    // Issue #155: the four-function gate (engine.go:2243-2246)
                    // — only `rate`/`irate`/`increase` consume the ST channel;
                    // `delta` is outside the name list and gets `None`.
                    let st = {
                        use crate::plan::RangeFn;
                        matches!(func, RangeFn::Rate | RangeFn::Irate | RangeFn::Increase)
                            .then(|| series.st.as_deref())
                            .flatten()
                    };
                    let result = {
                        let mut annos = caches.annotations.borrow_mut();
                        if src.mode == RangeMode::Plain {
                            hist_range_fns::eval_range_fn_hist(
                                *func,
                                &series.samples,
                                hist_range_fns::RangeWindow {
                                    range_ms: src.range_ms,
                                    start_ms: src.lower_excl,
                                    end_ms: src.upper_incl,
                                },
                                st,
                                metric_name,
                                *arg0_start,
                                &mut annos,
                            )
                        } else {
                            // Issue #150: `extrapolatedRate`'s extended branch
                            // (functions.go:459-470). Plan gating guarantees only
                            // Rate/Increase/Delta reach an anchored/smoothed
                            // selector.
                            eval_extended_range_fn(
                                *func,
                                &series.samples,
                                src.range_ms,
                                src.lower_excl,
                                src.upper_incl,
                                src.mode == RangeMode::Smoothed,
                                metric_name,
                                *arg0_start,
                                &mut annos,
                            )
                        }
                    };
                    if let Some(value) = result {
                        let (mut float, mut histogram) = range_value_to_sample_fields(value);
                        if let Some(factor) = scale {
                            float *= factor;
                            if let Some(histogram) = histogram.as_mut() {
                                histogram.mul(factor);
                            }
                        }
                        out.push(InstantSample {
                            labels: series.labels,
                            metric_name: series.metric_name,
                            drop_name: true,
                            t_ms,
                            v: float,
                            h: histogram,
                        });
                    }
                }
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #37: `*_over_time` **computes** a new value — Prometheus
        // drops `__name__` (interactively verified:
        // `avg_over_time(up[1m])`, PROVENANCE.md's table) — with exactly
        // two exceptions (issue #67): `last_over_time`/`first_over_time`
        // act like a time-shifted selector and KEEP the metric name
        // (upstream engine.go: "The last_over_time function acts like
        // offset; thus, it should keep the metric name"; pinned by the
        // vendored `name_label_dropping.test:42-48` — "Does not drop
        // __name__ for last_over_time/first_over_time function" — and
        // arbitrated live by the #67 `last_over_time` differential row).
        // The kept name is the fetched series' own per-row
        // `FetchedSeries::metric_name` (issue #85 — see the `Selector`
        // arm), threaded through `WindowedSeries::metric_name`.
        PlanExpr::OverTime {
            func,
            source,
            arg0_start,
        } => {
            let src = windowed_range_source(
                source,
                selectors,
                data,
                &caches.subqueries,
                t_ms,
                lookback_ms,
                &caches.cancel,
            )?;
            let keeps_name = func.keeps_name();
            // Issue #18: a `sum_over_time` read over whole level buckets
            // wider than written is scaled back to the range asked.
            let sum_scale = match source {
                RangeSource::Selector(id) if func.grows_with_range() => {
                    selectors[*id].written_scale(src.range_ms)
                }
                _ => None,
            };
            let mut out = Vec::new();
            let mut windows = src.series.into_iter();
            while !windows.as_slice().is_empty() {
                caches.cancel.check()?;
                for series in windows.by_ref().take(SERIES_AN_ASK) {
                    // M7-A5b-iii: `sum_over_time`/`avg_over_time`'s histogram
                    // (KahanAdd) path lands in `hist_range_fns::eval_over_time_hist`
                    // alongside every other `OverTimeFn` — no more A5a/A5b-ii
                    // early guard.
                    let metric_name = series.metric_name.as_deref().unwrap_or("");
                    // Issue #150: an anchored selector (only `resets`/`changes`
                    // reach here — the allow-list) prepends the anchor sample and
                    // drops everything before it (`pickFirstSampleIndices`); no
                    // anchor after the range start ⇒ no output for the series.
                    let anchored_samples = if src.mode == RangeMode::Anchored {
                        match extended::anchor_trim(&series.samples, src.lower_excl) {
                            Some(s) => Some(s),
                            None => continue,
                        }
                    } else {
                        None
                    };
                    let windowed = anchored_samples.unwrap_or(&series.samples);
                    // Issue #155: only `resets` is in the four-function gate
                    // (engine.go:2243-2246) — every other `OverTimeFn` ignores
                    // the ST channel. `anchor_trim` keeps a SUFFIX of the
                    // windowed samples, so the paired channel is sliced by the
                    // same offset to preserve the 1:1 alignment.
                    let st = matches!(func, OverTimeFn::Resets)
                        .then(|| series.st.as_deref())
                        .flatten()
                        .map(|st| &st[series.samples.len() - windowed.len()..]);
                    let result = {
                        let mut annos = caches.annotations.borrow_mut();
                        hist_range_fns::eval_over_time_hist(
                            *func,
                            windowed,
                            st,
                            metric_name,
                            *arg0_start,
                            &mut annos,
                        )
                    };
                    if let Some(value) = result {
                        let (mut float, mut histogram) = over_time_value_to_sample_fields(value);
                        if let Some(factor) = sum_scale {
                            float *= factor;
                            if let Some(histogram) = histogram.as_mut() {
                                histogram.mul(factor);
                            }
                        }
                        out.push(InstantSample {
                            labels: series.labels,
                            // Retained name always (issue #86: selector
                            // source — the fetched series' own name, issue
                            // #85; subquery source — the materialized inner
                            // series' name); the verdict is the upstream OR:
                            // the function's own drop (everything but
                            // last/first_over_time) OR the input's (a
                            // subquery whose inner expression dropped —
                            // `name_label_dropping.test:50`,
                            // `last_over_time(abs(m)[10m:])`).
                            metric_name: series.metric_name,
                            drop_name: !keeps_name || series.drop_name,
                            t_ms,
                            v: float,
                            h: histogram,
                        });
                    }
                }
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #67 (M6-04): parameterized range-window functions — the
        // same windowing as `OverTime`, plus scalar parameter(s) evaluated
        // per step. `__name__` DROPS (computed values). `predict_linear`'s
        // regression intercept is the evaluation **step time** `t_ms`
        // (upstream `enh.Ts` — the #67 adjudication), passed through as
        // `eval_t_ms`.
        PlanExpr::OverTimeParam {
            func,
            source,
            args,
            arg0_start,
        } => {
            let mut scalars = Vec::with_capacity(args.len());
            for arg in args {
                let StepValue::Scalar(scalar) =
                    eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct: format!("{func:?} with a non-scalar parameter argument"),
                    });
                };
                scalars.push(scalar);
            }
            let src = windowed_range_source(
                source,
                selectors,
                data,
                &caches.subqueries,
                t_ms,
                lookback_ms,
                &caches.cancel,
            )?;
            let mut out = Vec::new();
            let mut windows = src.series.into_iter();
            while !windows.as_slice().is_empty() {
                caches.cancel.check()?;
                for series in windows.by_ref().take(SERIES_AN_ASK) {
                    // Upstream engine.go only invokes a matrix-argument
                    // function for a series with at least one point in the
                    // step's window (`if len(ss.Floats)+len(ss.Histograms) >
                    // 0`), so per-invocation side effects — specifically
                    // `double_exponential_smoothing`'s factor-validation panic
                    // — never fire for an empty selection (#67 code review
                    // finding 2, resolved empirically against
                    // prom/prometheus:v3.13.0: invalid sf/tf over a
                    // no-match/no-metric/empty-window selector is HTTP 200
                    // with an empty result; the same factors over a selection
                    // with data are a 422 execution error). This skip is that
                    // engine-level guard; the validation itself stays inside
                    // `eval_over_time_param`, mirroring upstream's layering.
                    // It also keeps the at_modifier.test:227-255 empty-@
                    // subquery cases empty-not-panicking (issue #83).
                    if series.samples.is_empty() {
                        continue;
                    }
                    // M7-A5b-ii: `quantile_over_time` gets the DROP-set
                    // histogram disposition (silent on a histogram-only
                    // window, `HistogramIgnoredInMixedRangeInfo` on a mixed
                    // one). M7-A5b-iii: `predict_linear`/
                    // `double_exponential_smoothing` get their pinned
                    // float-subset disposition too (`funcPredictLinear`/
                    // `funcDoubleExponentialSmoothing` — compute on the float
                    // subset, info on a mixed window, empty below 2 floats;
                    // the LAST A5a 422 histogram guard is gone).
                    let metric_name = series.metric_name.as_deref().unwrap_or("");
                    let computed = if *func == OverTimeParamFn::Quantile {
                        let mut annos = caches.annotations.borrow_mut();
                        hist_range_fns::eval_quantile_over_time_hist(
                            scalars[0],
                            &series.samples,
                            metric_name,
                            *arg0_start,
                            &mut annos,
                        )
                    } else {
                        // `predict_linear`'s regression intercept stays the
                        // outer evaluation STEP time `t_ms` — never the
                        // `@`/offset-shifted window edge (the #67
                        // adjudication; the offset golden lives in
                        // proof/m6_08a_at_subquery.test).
                        let mut annos = caches.annotations.borrow_mut();
                        hist_range_fns::eval_over_time_param_hist(
                            *func,
                            &series.samples,
                            &scalars,
                            t_ms,
                            metric_name,
                            *arg0_start,
                            &mut annos,
                        )?
                    };
                    if let Some(computed) = computed {
                        out.push(InstantSample {
                            labels: series.labels,
                            // Name-dropping class: retained name + verdict
                            // (issue #86, delayed model).
                            metric_name: series.metric_name,
                            drop_name: true,
                            t_ms,
                            v: computed,
                            h: None,
                        });
                    }
                }
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #67 (M6-04): `absent_over_time(m[r])` — one synthetic
        // series (value `1`) iff **no** matched series has a sample in the
        // step's window (a selector matching zero series included);
        // otherwise an empty vector. The synthetic labels port upstream
        // `createLabelsForAbsentFunction` (v3.13.0) exactly — see
        // [`labels::labels_for_absent`] (issue #68 factored the shared
        // matcher-walk out; the full upstream `labels.Builder` provenance
        // trace and the live-verified order-sensitivity live on that
        // helper's doc). `__name__` is never emitted (upstream skips
        // MetricName matchers; `sel.matchers` already excludes it by the
        // planner's metric-scoping rule).
        PlanExpr::AbsentOverTime { source } => {
            let src = windowed_range_source(
                source,
                selectors,
                data,
                &caches.subqueries,
                t_ms,
                lookback_ms,
                &caches.cancel,
            )?;
            let present = src.series.iter().any(|s| !s.samples.is_empty());
            if present {
                return Ok(StepValue::Vector(Vec::new()));
            }
            // Selector source: labels synthesized from the matchers;
            // subquery source (issue #83): the empty label set (upstream's
            // createLabelsForAbsentFunction walk only applies to a
            // vector-selector argument).
            let labels = match source {
                RangeSource::Selector(id) => labels::labels_for_absent(&selectors[*id].matchers),
                RangeSource::Subquery(_) | RangeSource::Chart(_) => Labels::default(),
            };
            Ok(StepValue::Vector(vec![InstantSample {
                labels,
                metric_name: None,
                drop_name: false,
                t_ms,
                v: 1.0,
                h: None,
            }]))
        }

        // Issue #68 (M6-05): `absent(v)` — one synthetic series (value
        // `1`) iff the evaluated instant vector is empty at the step;
        // otherwise an empty vector. A bare (paren-stripped) vector-
        // selector argument synthesizes labels from its matchers via the
        // exact `absent_over_time` walk ([`labels::labels_for_absent`] —
        // vendored functions.test:1700-1712); any computed argument
        // (`sum(...)`, `a+b`, `rate(...)`, a filter comparison) yields
        // the empty label set (:1735-1750). `__name__` is never emitted.
        PlanExpr::Absent { arg, selector } => {
            let StepValue::Vector(vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "absent() over a scalar expression".to_string(),
                });
            };
            // M7-A5b-iii: `funcAbsent` is type-agnostic (`len(vec) > 0`,
            // `functions.go:1643-1651`) — a histogram-valued vector still
            // suppresses `absent()`'s synthetic output.
            if !vector.is_empty() {
                return Ok(StepValue::Vector(Vec::new()));
            }
            let labels = match selector {
                Some(id) => labels::labels_for_absent(&selectors[*id].matchers),
                None => Labels::default(),
            };
            Ok(StepValue::Vector(vec![InstantSample {
                labels,
                metric_name: None,
                drop_name: false,
                t_ms,
                v: 1.0,
                h: None,
            }]))
        }

        // Issue #68 (M6-05): `sort(v)`/`sort_desc(v)` — pass-through of
        // existing series (KEEP `__name__`), reordered by value with NaN
        // last in BOTH directions (functions.test:703,715). Ordering is
        // observable only for an instant query (the range accumulator
        // above collapses per-step order by construction — upstream's
        // own "sort is ineffective for range queries"); the server
        // encoder preserves this order on the wire for sort-rooted
        // instant queries (`expr_is_sort_root`).
        PlanExpr::Sort {
            descending,
            arg,
            call_pos,
        } => {
            // Issue #154: `SortInRangeQueryWarning` (engine.go:2165-2168
            // at the pin) — emitted for a sort call under a range-shaped
            // horizon, BEFORE argument evaluation (upstream adds to
            // `warnings` before `rangeEval` runs); the per-step repeat
            // dedups on the message text.
            if caches.range_query.get() {
                // Issue #128: `e.PositionRange()` of the sort Call
                // (engine.go:2167).
                caches.annotations.borrow_mut().warning_at(
                    *call_pos,
                    crate::annotations::messages::sort_in_range_query_warning(),
                );
            }
            let StepValue::Vector(mut vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "sort()/sort_desc() over a scalar expression".to_string(),
                });
            };
            // M7-A5b-iii: `funcSort`/`funcSortDesc` DROP histogram samples
            // (`filterFloats`, `functions.go:964-971`) — never an error.
            vector.retain(|s| s.h.is_none());
            labels::sort_vector(&mut vector, *descending);
            Ok(StepValue::Vector(vector))
        }

        // Issue #68 (M6-05, experimental): `sort_by_label(_desc)(v, …)` —
        // pass-through reordered by natural (numeric-aware) label
        // collation in argument order, full-virtual-labelset tie-break
        // (functions.test:755-871; plan v2 Δ2).
        PlanExpr::SortByLabel {
            descending,
            labels: names,
            arg,
            call_pos,
        } => {
            // Issue #154: same `SortInRangeQueryWarning` gate as `Sort`
            // above (engine.go:2166 names all four sort functions).
            if caches.range_query.get() {
                // Issue #128: same Call position as `Sort` above.
                caches.annotations.borrow_mut().warning_at(
                    *call_pos,
                    crate::annotations::messages::sort_in_range_query_warning(),
                );
            }
            let StepValue::Vector(mut vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "sort_by_label()/sort_by_label_desc() over a scalar expression"
                        .to_string(),
                });
            };
            // M7-A5b-iii: sorts by LABEL only — value-agnostic, so a
            // histogram sample passes through unchanged (no guard).
            labels::sort_by_label_vector(&mut vector, names, *descending);
            Ok(StepValue::Vector(vector))
        }

        // Issue #68 (M6-05): `label_replace`/`label_join` — joint
        // `(metric_name, Labels)` rewrites (KEEP `__name__` unless the
        // rewrite itself targets it), with per-step duplicate-identity
        // detection (functions.test:477-527/:562-591).
        PlanExpr::LabelReplace {
            arg,
            dst,
            replacement,
            src,
            regex,
            keep,
        } => {
            let StepValue::Vector(vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "label_replace() over a scalar expression".to_string(),
                });
            };
            if N::ON && *keep && caches.range_query.get() {
                return relabel_step(
                    nodes.maps(),
                    expr,
                    vector,
                    dst,
                    replacement,
                    src,
                    regex.regex(),
                )
                .map(StepValue::Vector);
            }
            // M7-A5b-iii: label rewrites are value-agnostic — a histogram
            // sample's `h` passes through `label_replace_vector` untouched
            // (no guard).
            Ok(StepValue::Vector(labels::label_replace_vector(
                vector,
                dst,
                replacement,
                src,
                regex.regex(),
            )?))
        }
        PlanExpr::LabelJoin {
            arg,
            dst,
            separator,
            src_labels,
        } => {
            let StepValue::Vector(vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "label_join() over a scalar expression".to_string(),
                });
            };
            // M7-A5b-iii: value-agnostic — no guard (see `LabelReplace`).
            Ok(StepValue::Vector(labels::label_join_vector(
                vector, dst, separator, src_labels,
            )?))
        }

        // Issue #37 (M7-A5b-i extends to the native form): `histogram_quantile`
        // **computes** a new value from the bucket series — Prometheus drops
        // `__name__` (interactively verified: `histogram_quantile(0.5,
        // x_bucket_histogram_bucket)` -> `"metric":{}`, PROVENANCE.md's
        // table). Dispatches per sample via [`partition_histogram_inputs`]
        // (the `resetHistograms` port, incl. the native/classic conflict
        // filter): a histogram-valued sample (`h.is_some()`) takes the
        // native `quantile.go` `HistogramQuantile` path (no grouping — one
        // histogram per sample, unlike classic buckets); a float sample
        // carrying an `le` label takes the existing classic
        // `bucketQuantile` path (grouped by identity minus `le`,
        // `funcHistogramQuantile`, `functions.go`), which since M7-A5b-i
        // also reports upstream's forced-monotonicity info.
        PlanExpr::HistogramQuantile {
            quantile,
            expr,
            q_pos,
            vec_pos,
        } => {
            let StepValue::Scalar(phi) =
                eval_step(quantile, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_quantile's first argument must evaluate to a scalar"
                        .to_string(),
                });
            };
            let StepValue::Vector(vector) =
                eval_step(expr, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_quantile's second argument must evaluate to a vector"
                        .to_string(),
                });
            };

            if !functions::valid_quantile(phi) {
                // Issue #128: `validateQuantile(q, args[0])`
                // (functions.go:2084).
                caches.annotations.borrow_mut().warning_at(
                    *q_pos,
                    crate::annotations::messages::invalid_quantile_warning(phi),
                );
            }

            let (native, mut groups) = partition_histogram_inputs(vector, caches, *vec_pos);
            let mut out = Vec::new();
            for sample in native {
                let Some(histogram) = &sample.h else { continue };
                let metric_name = sample.metric_name.as_deref().unwrap_or("");
                let qv = {
                    let mut annos = caches.annotations.borrow_mut();
                    // Issue #128: the native NaN result/skew infos carry
                    // args[0]'s position (functions.go:2098).
                    histogram_fns::histogram_quantile(
                        phi,
                        histogram,
                        metric_name,
                        *q_pos,
                        &mut annos,
                    )
                };
                out.push(InstantSample {
                    labels: sample.labels,
                    metric_name: sample.metric_name,
                    drop_name: true,
                    t_ms,
                    v: qv,
                    h: None,
                });
            }

            let mut keys: Vec<SeriesIdentity> = groups.keys().cloned().collect();
            keys.sort();
            for key in keys {
                let buckets = groups.remove(&key).expect("key came from groups.keys()");
                let (value, report) =
                    functions::histogram_quantile_with_monotonicity_report(phi, buckets)?;
                let (metric_name, labels) = key;
                if report.forced {
                    // `funcHistogramQuantile` (`functions.go:2111-2117`):
                    // BucketQuantile forced monotonicity — info, with the
                    // group's retained metric name (the pin passes it
                    // under `enableDelayedNameRemoval`, pulsus's model).
                    // Repeat firings for the same metric name — other
                    // groups this step, other steps of a range query —
                    // MERGE into one widened info (the pin's per-step
                    // `warnings.Merge(ws)` in `rangeEval` runs
                    // `annoError.Merge` on the key collision).
                    // Issue #128: forced-monotonicity carries args[1]'s
                    // position (functions.go:2116).
                    caches.annotations.borrow_mut().forced_monotonicity_info_at(
                        *vec_pos,
                        crate::annotations::messages::histogram_quantile_forced_monotonicity_info(
                            metric_name.as_deref().unwrap_or(""),
                        ),
                        crate::annotations::ForcedMonotonicityDetail::single(
                            t_ms,
                            report.min_bucket,
                            report.max_bucket,
                            report.max_diff,
                        ),
                    );
                }
                out.push(InstantSample {
                    labels,
                    metric_name,
                    drop_name: true,
                    t_ms,
                    v: value,
                    h: None,
                });
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #153: `histogram_quantiles(v, label, q0, qs…)` — the pin's
        // `funcHistogramQuantiles` (`functions.go:2141-2214`). Order
        // matters, mirroring the pin: every quantile is validated (per-
        // value invalid-quantile warn) BEFORE the input is partitioned;
        // the partition runs ONCE (the single `resetHistograms` at
        // `functions.go:2168` — mixed-histograms / bad-`le` warns fire
        // once, not per quantile); then quantiles loop OUTER over the
        // natives-then-classics inner walk, reusing the singular arm's
        // primitives verbatim. Each output sample sets `label` to the
        // OpenMetrics-formatted quantile — overwriting an existing value
        // (upstream `labels.Builder.Set`); `label == "__name__"` routes to
        // the metric-name channel instead (`Labels` never carries the
        // name), with the net effect equal to the pin's Set-then-DropName
        // since `drop_name` stays true. Duplicate quantile values re-emit
        // (the pin does not de-duplicate).
        PlanExpr::HistogramQuantiles {
            expr,
            label,
            quantiles,
            vec_pos,
            label_pos,
            q_pos,
        } => {
            let StepValue::Vector(vector) =
                eval_step(expr, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_quantiles' first argument must evaluate to a vector"
                        .to_string(),
                });
            };
            let mut qs: Vec<f64> = Vec::with_capacity(quantiles.len());
            for (i, q_expr) in quantiles.iter().enumerate() {
                let StepValue::Scalar(phi) =
                    eval_step(q_expr, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct:
                            "histogram_quantiles' quantile arguments must evaluate to scalars"
                                .to_string(),
                    });
                };
                // `validateQuantile` per argument (`functions.go:2158`) —
                // issue #128: each warning carries ITS argument's
                // position (`args[i]`, `functions.go:2164`).
                if !functions::valid_quantile(phi) {
                    caches.annotations.borrow_mut().warning_at(
                        q_pos.get(i).copied().unwrap_or(0),
                        crate::annotations::messages::invalid_quantile_warning(phi),
                    );
                }
                qs.push(phi);
            }

            let (native, groups) = partition_histogram_inputs(vector, caches, *vec_pos);
            // Sort the classic group keys once (the singular arm's
            // determinism rule — upstream iterates a Go map).
            let mut keys: Vec<SeriesIdentity> = groups.keys().cloned().collect();
            keys.sort();

            let mut out = Vec::new();
            for &phi in &qs {
                let q_str = format_open_metrics_float(phi);
                for sample in &native {
                    let Some(histogram) = &sample.h else { continue };
                    let metric_name = sample.metric_name.as_deref().unwrap_or("");
                    let qv = {
                        let mut annos = caches.annotations.borrow_mut();
                        // Issue #128: args[0] here is the VECTOR argument
                        // (functions.go:2180).
                        histogram_fns::histogram_quantile(
                            phi,
                            histogram,
                            metric_name,
                            *vec_pos,
                            &mut annos,
                        )
                    };
                    let (labels, metric_name) = set_quantile_label(
                        sample.labels.clone(),
                        sample.metric_name.clone(),
                        label,
                        &q_str,
                    );
                    out.push(InstantSample {
                        labels,
                        metric_name,
                        drop_name: true,
                        t_ms,
                        v: qv,
                        h: None,
                    });
                }
                for key in &keys {
                    let buckets = groups.get(key).expect("key came from groups.keys()");
                    let (qv, report) = functions::histogram_quantile_with_monotonicity_report(
                        phi,
                        buckets.clone(),
                    )?;
                    let (metric_name, labels) = key.clone();
                    if report.forced {
                        // Merged exactly as the singular arm merges (see
                        // its comment on the pin's `Merge` collision).
                        // Issue #128: forced-monotonicity carries the
                        // STRING-LABEL argument's position (args[1],
                        // functions.go:2198).
                        caches.annotations.borrow_mut().forced_monotonicity_info_at(
                            *label_pos,
                            crate::annotations::messages::histogram_quantile_forced_monotonicity_info(
                                metric_name.as_deref().unwrap_or(""),
                            ),
                            crate::annotations::ForcedMonotonicityDetail::single(
                                t_ms,
                                report.min_bucket,
                                report.max_bucket,
                                report.max_diff,
                            ),
                        );
                    }
                    let (labels, metric_name) =
                        set_quantile_label(labels, metric_name, label, &q_str);
                    out.push(InstantSample {
                        labels,
                        metric_name,
                        drop_name: true,
                        t_ms,
                        v: qv,
                        h: None,
                    });
                }
            }
            Ok(StepValue::Vector(out))
        }

        // M7-A5b-i: the five single-vector-argument native-histogram
        // accessors (`histogram_count/_sum/_avg/_stddev/_stdvar`) —
        // `simpleHistogramFunc`/`histogramVariance`, `functions.go`.
        // Float-valued input samples are silently dropped (upstream:
        // "process only histogram samples"); the output drops the metric
        // name.
        PlanExpr::HistogramAccessor { func, arg } => {
            let StepValue::Vector(vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: format!("{func:?} over a scalar expression"),
                });
            };
            let mut out = Vec::new();
            for sample in vector {
                let Some(histogram) = &sample.h else { continue };
                let value = match func {
                    HistogramAccessorFn::Count => histogram_fns::histogram_count(histogram),
                    HistogramAccessorFn::Sum => histogram_fns::histogram_sum(histogram),
                    HistogramAccessorFn::Avg => histogram_fns::histogram_avg(histogram),
                    HistogramAccessorFn::StdDev => histogram_fns::histogram_stddev(histogram),
                    HistogramAccessorFn::StdVar => histogram_fns::histogram_stdvar(histogram),
                };
                out.push(InstantSample {
                    labels: sample.labels,
                    metric_name: sample.metric_name,
                    drop_name: true,
                    t_ms,
                    v: value,
                    h: None,
                });
            }
            Ok(StepValue::Vector(out))
        }

        // M7-A5b-i: `histogram_fraction(lower, upper, v)` — dispatches per
        // sample like `HistogramQuantile` (native vs classic `le`-labelled
        // float), `funcHistogramFraction`, `functions.go`.
        PlanExpr::HistogramFraction {
            lower,
            upper,
            expr,
            lower_pos,
            vec_pos,
        } => {
            let StepValue::Scalar(lower_v) =
                eval_step(lower, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_fraction's first argument must evaluate to a scalar"
                        .to_string(),
                });
            };
            let StepValue::Scalar(upper_v) =
                eval_step(upper, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_fraction's second argument must evaluate to a scalar"
                        .to_string(),
                });
            };
            let StepValue::Vector(vector) =
                eval_step(expr, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "histogram_fraction's third argument must evaluate to a vector"
                        .to_string(),
                });
            };

            let (native, mut groups) = partition_histogram_inputs(vector, caches, *vec_pos);
            let mut out = Vec::new();
            for sample in native {
                let Some(histogram) = &sample.h else { continue };
                let metric_name = sample.metric_name.as_deref().unwrap_or("");
                let fv = {
                    let mut annos = caches.annotations.borrow_mut();
                    // Issue #128: the NaN info carries args[0]'s (lower's)
                    // position (functions.go:2047).
                    histogram_fns::histogram_fraction(
                        lower_v,
                        upper_v,
                        histogram,
                        metric_name,
                        *lower_pos,
                        &mut annos,
                    )
                };
                out.push(InstantSample {
                    labels: sample.labels,
                    metric_name: sample.metric_name,
                    drop_name: true,
                    t_ms,
                    v: fv,
                    h: None,
                });
            }

            let mut keys: Vec<SeriesIdentity> = groups.keys().cloned().collect();
            keys.sort();
            for key in keys {
                let buckets = groups.remove(&key).expect("key came from groups.keys()");
                let fraction = functions::bucket_fraction(lower_v, upper_v, buckets);
                let (metric_name, labels) = key;
                out.push(InstantSample {
                    labels,
                    metric_name,
                    drop_name: true,
                    t_ms,
                    v: fraction,
                    h: None,
                });
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #873: only the database compares, and a request it cannot
        // compare for is refused before it is read.
        PlanExpr::Compare { self_pos, .. } => match data.pushed(*self_pos, t_ms) {
            Some(node) => pushed_vector(node, t_ms, caches).map(StepValue::Vector),
            None => Err(PromqlError::Unsupported {
                construct: "compare() that the database has not worked out".to_string(),
            }),
        },

        PlanExpr::Aggregate {
            op,
            // `input`, not `expr`: the arm needs the AGGREGATE node's own
            // address (the outer `expr`) as the `ratio_extrema` key
            // (issue #130 Δ2), which the field binding would shadow.
            expr: input,
            param,
            grouping,
            expr_pos,
            param_pos,
            self_pos,
        } => {
            // Issue #579: the database already answered this node. Its
            // vector at this step is the answer, and nothing below it is
            // evaluated — the fetch layer read no sample for its selector.
            if let Some(node) = data.pushed(*self_pos, t_ms) {
                let vector = pushed_vector(node, t_ms, caches)?;
                // Issue #989 step P6b: the kept results of a pick, put in
                // the order the evaluator gives them.
                if let Some(kept) = node.kept() {
                    let pos = aggregation::AggPos {
                        expr_pos: *expr_pos,
                        param_pos: param_pos.unwrap_or(0),
                        self_pos: *self_pos,
                    };
                    let mut annos = caches.annotations.borrow_mut();
                    return aggregation::aggregate(
                        *op,
                        &vector,
                        grouping.as_ref(),
                        Some(kept),
                        pos,
                        &mut annos,
                    )
                    .map(StepValue::Vector);
                }
                return Ok(StepValue::Vector(vector));
            }
            // Issue #964 part 2: the node keeps its groups from step to
            // step. Over a plain selector it reads the fetched series
            // directly (`reduce_selected`); over any other child it folds
            // the child's vector into its kept groups (`reduce`). A
            // histogram member hands the node back to the code below.
            let kept = caches.node_state && param.is_none() && agg_state::folds(*op);
            if kept
                && let PlanExpr::Selector(id) = &**input
                && let sel = &selectors[*id]
                && !sel.smoothed
                && sel.fill.is_none()
                && !sel.histogram_stats
            {
                let (eff_t, _, tail) = window_end(sel, t_ms);
                let mut nodes = caches.agg_nodes.borrow_mut();
                let node = nodes.entry(expr as *const PlanExpr).or_default();
                if !node.declined
                    && let Some(out) = node.reduce_selected(
                        *op,
                        sel,
                        data.get_read(*id, tail),
                        grouping.as_ref(),
                        eff_t,
                        lookback_ms,
                        t_ms,
                    )
                {
                    return Ok(StepValue::Vector(out));
                }
            }
            let StepValue::Vector(vector) =
                eval_step(input, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "aggregation over a scalar expression".to_string(),
                });
            };
            let param_v = match param {
                Some(parameter) => {
                    let StepValue::Scalar(scalar) =
                        eval_step(parameter, selectors, data, t_ms, lookback_ms, caches, nodes)?
                    else {
                        return Err(PromqlError::Unsupported {
                            construct: "aggregation parameter must evaluate to a scalar"
                                .to_string(),
                        });
                    };
                    Some(scalar)
                }
                None => None,
            };
            // M7-A5b-iii: every `AggOp` now has a defined native-histogram
            // disposition (compute for sum/avg, skip+info for min/max/
            // stddev/stdvar/quantile/topk/bottomk, type-agnostic for
            // count/group) — the A5a blanket reject is gone.
            if kept {
                let mut nodes = caches.agg_nodes.borrow_mut();
                let node = nodes.entry(expr as *const PlanExpr).or_default();
                if !node.declined
                    && let Some(out) = node.reduce(*op, &vector, grouping.as_ref())
                {
                    return Ok(StepValue::Vector(out));
                }
            }
            let out = {
                let mut annos = caches.annotations.borrow_mut();
                aggregation::aggregate(
                    *op,
                    &vector,
                    grouping.as_ref(),
                    param_v,
                    aggregation::AggPos {
                        expr_pos: *expr_pos,
                        param_pos: param_pos.unwrap_or(0),
                        self_pos: *self_pos,
                    },
                    &mut annos,
                )?
            };
            // Issue #130 Δ2: fold the RAW (uncapped) ratio into this
            // node's evaluation-wide extrema — AFTER `aggregate` returned
            // `Ok` (a NaN param already errored inside `aggregate_limit`,
            // aborting the query with annotations discarded, the same
            // observable as upstream's up-front `HasAnyNaN` error).
            // Emission happens once per query in `flush_ratio_warnings`,
            // never here (upstream warns from the whole-horizon
            // `params.Max()/Min()`, engine.go:1655-1660 at the pin).
            if *op == AggOp::LimitRatio
                && let Some(ratio) = param_v
            {
                let key = expr as *const PlanExpr;
                let mut extrema = caches.ratio_extrema.borrow_mut();
                match extrema.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, e)) => {
                        e.max = e.max.max(ratio);
                        e.min = e.min.min(ratio);
                    }
                    None => extrema.push((
                        key,
                        RatioExtrema {
                            param_pos: param_pos.unwrap_or(0),
                            max: ratio,
                            min: ratio,
                        },
                    )),
                }
            }
            Ok(StepValue::Vector(out))
        }

        // Issue #69 (M6-06): `count_values(label, v)` — the two-channel
        // value-label injection (`__name__` → the metric-name channel)
        // lives entirely in `aggregation::count_values`; the label name
        // was validated at plan time.
        PlanExpr::CountValues {
            label,
            expr,
            grouping,
        } => {
            let StepValue::Vector(vector) =
                eval_step(expr, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "aggregation over a scalar expression".to_string(),
                });
            };
            // M7-A5b-iii: a histogram sample's value-label text is its
            // `String()` rendering (`aggregation::histogram_display_string`).
            Ok(StepValue::Vector(aggregation::count_values(
                &vector,
                label,
                grouping.as_ref(),
            )))
        }

        // Issue #65 (M6-02): elementwise math/trig **computes** a new
        // value per sample — `__name__` DROPS (the same class as
        // `rate`/`*_over_time` per the #37 keep/drop table).
        PlanExpr::MathFn {
            func,
            arg,
            scalar_args,
        } => {
            let StepValue::Vector(mut vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: format!("{func:?} over a scalar expression"),
                });
            };
            // M7-A5b-iii: `simpleFloatFunc`'s shared `filterFloats` drops
            // histogram samples (`functions.go:964`) — never an error.
            vector.retain(|s| s.h.is_none());
            let mut scalars = Vec::with_capacity(scalar_args.len());
            for sa in scalar_args {
                let StepValue::Scalar(scalar) =
                    eval_step(sa, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct: format!("{func:?} with a non-scalar bound argument"),
                    });
                };
                scalars.push(scalar);
            }
            // The planner guarantees `scalar_args`' count per MathFn
            // discriminant; this match re-checks it structurally
            // (defense-in-depth — a descriptive error, never a panic,
            // plan v2 Δ3). Resolved to a tiny Copy op enum once per step —
            // no per-sample or per-step allocation in this hot path.
            #[derive(Clone, Copy)]
            enum Op {
                Clamp(f64, f64),
                ClampMin(f64),
                ClampMax(f64),
                Round(f64),
                Unary(MathFn),
            }
            let op = match (func, scalars.as_slice()) {
                (MathFn::Clamp, &[min, max]) => {
                    // Upstream funcClamp: `max < min` empties the whole
                    // step's vector. Ordinary `<` is NaN-safe here — a
                    // NaN bound never triggers this branch and flows to
                    // a NaN per-sample result instead (plan v2 Δ2).
                    if max < min {
                        return Ok(StepValue::Vector(Vec::new()));
                    }
                    Op::Clamp(min, max)
                }
                (MathFn::ClampMin, &[min]) => Op::ClampMin(min),
                (MathFn::ClampMax, &[max]) => Op::ClampMax(max),
                (MathFn::Round, &[to_nearest]) => Op::Round(to_nearest),
                (
                    func @ (MathFn::Clamp | MathFn::ClampMin | MathFn::ClampMax | MathFn::Round),
                    _,
                ) => {
                    return Err(PromqlError::Unsupported {
                        construct: format!(
                            "{func:?} with {} scalar argument(s) — plan() guarantees the \
                             per-function count; this plan was not built by plan()",
                            scalars.len()
                        ),
                    });
                }
                (func, []) => Op::Unary(*func),
                (func, _) => {
                    return Err(PromqlError::Unsupported {
                        construct: format!(
                            "unary {func:?} with {} scalar argument(s) — plan() guarantees \
                             none; this plan was not built by plan()",
                            scalars.len()
                        ),
                    });
                }
            };
            let out = vector
                .into_iter()
                .map(|sample| InstantSample {
                    labels: sample.labels,
                    // Name-dropping class (issue #86): retained + marked.
                    metric_name: sample.metric_name,
                    drop_name: true,
                    t_ms,
                    v: match op {
                        Op::Clamp(min, max) => elementwise::clamp(min, max, sample.v),
                        Op::ClampMin(min) => elementwise::clamp_min(min, sample.v),
                        Op::ClampMax(max) => elementwise::clamp_max(max, sample.v),
                        Op::Round(to_nearest) => elementwise::round(to_nearest, sample.v),
                        Op::Unary(func) => elementwise::unary(func, sample.v),
                    },
                    h: None,
                })
                .collect();
            Ok(StepValue::Vector(out))
        }

        // Issue #65 (M6-02): scalar→scalar functions.
        PlanExpr::ScalarFn { func, args } => {
            let mut scalars = Vec::with_capacity(args.len());
            for arg in args {
                let StepValue::Scalar(scalar) =
                    eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct: format!("{func:?} with a non-scalar argument"),
                    });
                };
                scalars.push(scalar);
            }
            let value = match (func, scalars.as_slice()) {
                (ScalarFn::Pi, []) => elementwise::pi(),
                (ScalarFn::MaxOf, &[a, b]) => elementwise::max_of(a, b),
                (ScalarFn::MinOf, &[a, b]) => elementwise::min_of(a, b),
                (func, _) => {
                    return Err(PromqlError::Unsupported {
                        construct: format!(
                            "{func:?} with {} argument(s) — plan() guarantees the \
                             per-function count; this plan was not built by plan()",
                            scalars.len()
                        ),
                    });
                }
            };
            Ok(StepValue::Scalar(value))
        }

        // Issue #66 (M6-03): `time()` — the evaluation step time in
        // seconds, a scalar (per-step in a range query via `evaluate`'s
        // ordinary scalar-step accumulation).
        PlanExpr::Time => Ok(StepValue::Scalar(t_ms as f64 / 1000.0)),

        // Issue #66 (M6-03): the date/time-field family **computes** a
        // new value — `__name__` DROPS (the same class as `rate` per the
        // #37 keep/drop table).
        PlanExpr::DateFn { func, arg } => match arg {
            // No argument: the field of the evaluation step time, one
            // empty-labelset element (upstream's `vector(time())`
            // default). Go computes `time.Unix(enh.Ts/1000, 0)` — integer
            // division truncating toward zero, exactly Rust `i64 /`.
            None => Ok(StepValue::Vector(vec![InstantSample {
                labels: Labels::default(),
                // Scalar-derived (the implicit `vector(time())`): a
                // genuinely nameless element, never a drop verdict.
                metric_name: None,
                drop_name: false,
                t_ms,
                v: datetime::field(*func, t_ms / 1000),
                h: None,
            }])),
            // Vector argument: each element's VALUE is the unix-seconds
            // instant. `to_unix_secs` is the total conversion (plan v2
            // Δ1): NaN/±Inf/|v| >= 2^63 yield a NaN result element (kept,
            // labels minus `__name__`), never a platform-defined cast.
            Some(arg) => {
                let StepValue::Vector(vector) =
                    eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct: format!("{func:?} over a scalar expression"),
                    });
                };
                // M7-A5b-iii: `dateWrapper` ignores a histogram sample
                // silently (`continue`, `functions.go:2482-2484`) — never
                // an error.
                let out = vector
                    .into_iter()
                    .filter(|s| s.h.is_none())
                    .map(|sample| InstantSample {
                        labels: sample.labels,
                        // Name-dropping class (issue #86): retained +
                        // marked.
                        metric_name: sample.metric_name,
                        drop_name: true,
                        t_ms,
                        v: datetime::to_unix_secs(sample.v)
                            .map(|secs| datetime::field(*func, secs))
                            .unwrap_or(f64::NAN),
                        h: None,
                    })
                    .collect();
                Ok(StepValue::Vector(out))
            }
        },

        // Issue #66 (M6-03): `timestamp(v)` — `__name__` DROPS (computed
        // value). The bare-(paren-stripped)-selector case returns each
        // series' REAL sample timestamp (upstream's special case: the
        // sample resolved by the ordinary staleness lookup at the
        // offset-shifted step time, its own `t_ms` in seconds — the raw
        // stored time, with no offset added back; the differential row
        // `timestamp(... offset 1m)` arbitrates that choice per the #66
        // adjudication). Every computed argument instead stamps the
        // evaluation step time per element.
        PlanExpr::Timestamp { arg, bare_selector } => match bare_selector {
            Some(id) => {
                let sel = &selectors[*id];
                // Issue #83: an own `@` fixes the lookup time, so the
                // returned sample timestamp is constant across steps
                // (at_modifier.test:168/:207/:279 — `timestamp(m @ T)`).
                let eff_t = sel.data_time(t_ms) as i64;
                let mut out = Vec::new();
                for series in data.get(*id) {
                    if let Some(sample) =
                        staleness::instant_value(&series.samples, eff_t, lookback_ms)
                    {
                        // M7-A5b-iii: `funcTimestamp` is value-agnostic
                        // (`float64(el.T)/1000`, `functions.go:1838`) — a
                        // histogram sample's timestamp is emitted exactly
                        // like a float sample's.
                        out.push(InstantSample {
                            labels: series.labels.clone(),
                            // Name-dropping class (issue #86): retained
                            // (the fetched series' own per-row name, with
                            // the `Selector` arm's concrete-name
                            // fallback) + marked.
                            metric_name: series
                                .metric_name
                                .clone()
                                .or_else(|| sel.metric_name.clone()),
                            drop_name: true,
                            t_ms,
                            v: sample.t_ms as f64 / 1000.0,
                            h: None,
                        });
                    }
                }
                Ok(StepValue::Vector(out))
            }
            None => {
                let StepValue::Vector(vector) =
                    eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
                else {
                    return Err(PromqlError::Unsupported {
                        construct: "timestamp() over a scalar expression".to_string(),
                    });
                };
                // M7-A5b-iii: value-agnostic (see the bare-selector arm
                // above) — no guard.
                let out = vector
                    .into_iter()
                    .map(|sample| InstantSample {
                        labels: sample.labels,
                        // Name-dropping class (issue #86): retained +
                        // marked.
                        metric_name: sample.metric_name,
                        drop_name: true,
                        t_ms,
                        v: t_ms as f64 / 1000.0,
                        h: None,
                    })
                    .collect();
                Ok(StepValue::Vector(out))
            }
        },

        // Issue #66 (M6-03): `scalar(v)` — the singleton element's value,
        // NaN for zero or multiple elements (upstream funcScalar).
        PlanExpr::ScalarOf { arg } => {
            let StepValue::Vector(vector) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "scalar() over a scalar expression".to_string(),
                });
            };
            // M7-A5b-iii: `funcScalar` ignores histogram samples and
            // returns the single remaining FLOAT (`>1` float found ⇒ NaN;
            // `functions.go:1104-1126`) — never an error.
            let floats: Vec<f64> = vector
                .iter()
                .filter(|s| s.h.is_none())
                .map(|s| s.v)
                .collect();
            Ok(StepValue::Scalar(match floats.as_slice() {
                [only] => *only,
                _ => f64::NAN,
            }))
        }

        // Issue #66 (M6-03): `vector(s)` — one element with the EMPTY
        // label set (and no `__name__`, upstream funcVector).
        PlanExpr::VectorOf { arg } => {
            let StepValue::Scalar(scalar) =
                eval_step(arg, selectors, data, t_ms, lookback_ms, caches, nodes)?
            else {
                return Err(PromqlError::Unsupported {
                    construct: "vector() over a non-scalar expression".to_string(),
                });
            };
            Ok(StepValue::Vector(vec![InstantSample {
                labels: Labels::default(),
                metric_name: None,
                drop_name: false,
                t_ms,
                v: scalar,
                h: None,
            }]))
        }

        PlanExpr::Binary {
            op,
            lhs,
            rhs,
            bool_modifier,
            matching,
            group,
            fill,
            // Told by the operands' values here.
            scalar_operand: _,
            pos_start,
        } => {
            let left_value = eval_step(lhs, selectors, data, t_ms, lookback_ms, caches, nodes)?;
            let right_value = eval_step(rhs, selectors, data, t_ms, lookback_ms, caches, nodes)?;
            // The planner's typed scalar-operand guard (issue #70,
            // parse.go:807-814) discards `group`/`fill` whenever either
            // operand is scalar-typed, so the scalar arms below can never
            // see them — asserted, not silently ignored.
            match (left_value, right_value) {
                (StepValue::Scalar(left), StepValue::Scalar(right)) => {
                    debug_assert!(
                        *group == crate::plan::Group::OneToOne && *fill == Default::default(),
                        "plan_binary discards group/fill for scalar operands"
                    );
                    // Issue #129: upstream `scalarBinop` panics for TRIM
                    // (`engine.go:3434`, surfaced as a query error via
                    // `ev.recover`).
                    binop::scalar_scalar(*op, left, right)
                        .map(StepValue::Scalar)
                        .ok_or(PromqlError::ScalarOp {
                            op: op.item_type_str(),
                        })
                }
                (StepValue::Vector(vector), StepValue::Scalar(scalar)) => {
                    debug_assert!(
                        *group == crate::plan::Group::OneToOne && *fill == Default::default(),
                        "plan_binary discards group/fill for scalar operands"
                    );
                    let mut annos = caches.annotations.borrow_mut();
                    Ok(StepValue::Vector(binop::vector_scalar(
                        *op,
                        *bool_modifier,
                        &vector,
                        scalar,
                        false,
                        *pos_start,
                        &mut annos,
                    )))
                }
                (StepValue::Scalar(scalar), StepValue::Vector(vector)) => {
                    debug_assert!(
                        *group == crate::plan::Group::OneToOne && *fill == Default::default(),
                        "plan_binary discards group/fill for scalar operands"
                    );
                    let mut annos = caches.annotations.borrow_mut();
                    Ok(StepValue::Vector(binop::vector_scalar(
                        *op,
                        *bool_modifier,
                        &vector,
                        scalar,
                        true,
                        *pos_start,
                        &mut annos,
                    )))
                }
                (StepValue::Vector(left), StepValue::Vector(right)) => {
                    let mut annos = caches.annotations.borrow_mut();
                    if N::ON
                        && caches.range_query.get()
                        && *fill == crate::plan::FillValues::default()
                        && match_state::by_labels(matching)
                    {
                        return match_vector_step(
                            nodes.maps(),
                            expr,
                            (*op, *bool_modifier, matching, group),
                            (&left, &right),
                            *pos_start,
                            &mut annos,
                        )
                        .map(StepValue::Vector);
                    }
                    Ok(StepValue::Vector(binop::vector_vector(
                        *op,
                        *bool_modifier,
                        matching,
                        group,
                        fill,
                        &left,
                        &right,
                        *pos_start,
                        &mut annos,
                    )?))
                }
                // Unreachable through `plan()`: a string literal only ever
                // plans as the ROOT (defense in depth, issue #86).
                _ => Err(PromqlError::Unsupported {
                    construct: "binary operator over a string operand".to_string(),
                }),
            }
        }

        // Issue #70 (M6-07): `and`/`or`/`unless` — both operands are
        // vector-typed by the vendored parser's own check ("set operator
        // ... not allowed in binary scalar expression"), so the non-vector
        // arm is defense-in-depth, never reachable through `parse()`.
        PlanExpr::SetOp {
            op,
            lhs,
            rhs,
            matching,
        } => {
            let left_value = eval_step(lhs, selectors, data, t_ms, lookback_ms, caches, nodes)?;
            let right_value = eval_step(rhs, selectors, data, t_ms, lookback_ms, caches, nodes)?;
            match (left_value, right_value) {
                // M7-A5b-iii: `and`/`or`/`unless` are value-agnostic
                // (`VectorAnd`/`VectorOr`/`VectorUnless` copy the surviving
                // element unchanged, `h` included) — no guard needed.
                (StepValue::Vector(left), StepValue::Vector(right)) => {
                    if N::ON && caches.range_query.get() && match_state::by_labels(matching) {
                        return Ok(StepValue::Vector(match_set_step(
                            nodes.maps(),
                            expr,
                            *op,
                            matching,
                            &left,
                            &right,
                        )));
                    }
                    Ok(StepValue::Vector(binop::set_op(
                        *op, matching, &left, &right,
                    )))
                }
                _ => Err(PromqlError::Unsupported {
                    construct: "set operator over a scalar operand".to_string(),
                }),
            }
        }

        // Issue #82 (M6-05b): `info()` — the metadata-join. The base
        // vector comes from this node's prepared horizon (`prepare_info`
        // evaluated arg0 exactly once per step); the info vector resolves
        // from the ALREADY-ELIGIBILITY-NARROWED `eligible_info` set
        // (retroactive re-review, Option B — `prepare_info` narrowed the
        // info-family selector's fetch to this set once per horizon, so
        // this loop is `O(eligible)`, never `O(fetched)`) at the
        // selector's own effective time (offset/@ copied from arg0's
        // first selector at plan time), carrying each series' real
        // metric name and the resolved sample's ORIGINAL timestamp (the
        // newest-wins dedup key). All narrowing/dedup/join semantics live
        // in `info::combine` — name-keeping with the delayed verdict
        // CLEARED: the pin builds fresh DropName-less output samples, so
        // a name-dropping arg0 re-emerges with its retained name kept
        // (see `combine`'s doc).
        PlanExpr::Info {
            base: _,
            info_selector,
            name_matchers,
            data_matchers,
        } => {
            let prepared = caches
                .infos
                .get(&(expr as *const _))
                // Documented invariant: `prepare_subqueries` walks the
                // exact same tree `eval_step` walks and prepares every
                // info node before stepping begins (the SubqueryCache
                // precedent).
                .expect("prepare_subqueries prepares every info node before stepping");
            let base_v = prepared
                .base_steps
                .get(&t_ms)
                // Documented invariant: `prepare_info` walked exactly the
                // enclosing horizon's evaluation grid (the query's own
                // steps, or the enclosing subquery's inner grid).
                .expect("prepare_info covers every evaluation step of its horizon")
                .clone();
            // Issue #130 Δ1: the info.go:371-373 empty-base short-circuit
            // — `combineWithInfoVector`'s FIRST statement returns an
            // empty result, no error, before any info-side sample is
            // inspected. Per step, exactly like upstream's per-step call.
            // `combine`'s own :268 guard remains the correctness anchor;
            // this one is pure work-skipping (the resolution walk below
            // cannot error since Δ3 moved the type check into `combine`).
            if base_v.is_empty() {
                return Ok(StepValue::Vector(Vec::new()));
            }
            // M7-A5b-iii, amended by issue #130 Δ3: `info()` passes the
            // BASE sample's `v`/`h` straight through (value-agnostic on
            // that side), but an info-side sample resolving to a native
            // histogram is upstream's `info sample should be float` error
            // (info.go:383-385) — carried as the `is_histogram` marker
            // below and validated inside `combine`'s dedup loop, so the
            // per-sample check-vs-duplicate error precedence matches
            // upstream's interleaved loop.

            let sel = &selectors[*info_selector];
            let eff_t = sel.data_time(t_ms) as i64;
            let mut info_v = Vec::new();
            for series in &prepared.eligible_info {
                if let Some(sample) = staleness::instant_value(&series.samples, eff_t, lookback_ms)
                {
                    info_v.push(info::InfoSeriesAtStep {
                        // `prepare_info` only ever keeps series whose
                        // name it already resolved (concrete-name
                        // fallback applied there) — documented invariant
                        // of `eligible_info`.
                        metric_name: series
                            .metric_name
                            .clone()
                            .expect("eligible_info series carry a resolved metric_name"),
                        labels: series.labels.clone(),
                        orig_t_ms: sample.t_ms,
                        is_histogram: sample.h.is_some(),
                    });
                }
            }

            let out = info::combine(
                base_v,
                info_v,
                &prepared.id_lbl_values,
                name_matchers,
                data_matchers,
                t_ms,
            )?;
            Ok(StepValue::Vector(out))
        }
    }
}

#[cfg(test)]
mod tests {
    use pulsus_model::Fingerprint;
    use pulsus_model::{NativeHistogram, STALE_NAN_BITS, Span};

    use super::*;
    use crate::plan::{PlanParams, plan};

    /// M7-A5b-i shim: the crate's public `evaluate` now returns
    /// `(QueryValue, Annotations)` (the annotations channel, plan v2
    /// OQ1(a)) — this local shadow (Rust resolves an inner-scope `fn` over
    /// the `use super::*;` glob import) keeps every pre-existing
    /// float-test call site (`evaluate(&p, &data)`) compiling with **zero
    /// assertion edits** (the A5a `Sample` Copy->Clone migration's own
    /// precedent). Tests that need the annotations directly call
    /// `super::evaluate` instead.
    fn evaluate(plan: &QueryPlan, data: &SeriesData) -> Result<QueryValue, PromqlError> {
        super::evaluate(plan, data).map(|(v, _annotations)| v)
    }

    /// `single_histogram` (`native_histograms.test:34`, A3 corpus fixture).
    fn single_histogram() -> NativeHistogram {
        NativeHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 4,
            sum: 5.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1, 1, -1],
            negative_buckets: vec![],
            custom_values: vec![],
        }
    }

    fn params(start_ms: i64, end_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            start_ms,
            end_ms,
            step_ms,
            lookback_ms: crate::plan::DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        }
    }

    // -- issue #125 (AC9 + plan edge cases): the stats-decoding synthesis
    //    pass (`reduce_histogram_stats_samples`), pinned against
    //    `promql/histogram_stats_iterator.go` @ 40af9c2 --

    /// A schema-0 histogram sample with `count` observations in one
    /// bucket (absolute `[count]`).
    fn count_hist(t_ms: i64, count: u64) -> Sample {
        Sample::hist(
            t_ms,
            NativeHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0,
                count,
                sum: count as f64,
                positive_spans: vec![Span {
                    offset: 0,
                    length: 1,
                }],
                negative_spans: vec![],
                positive_buckets: vec![count as i64],
                negative_buckets: vec![],
                custom_values: vec![],
            }
            .to_float(),
        )
    }

    fn synth_hint(sample: &Sample) -> pulsus_model::CounterResetHint {
        sample
            .h
            .as_ref()
            .expect("histogram sample")
            .counter_reset_hint
    }

    /// AC9, both directions: the stale sample takes the pin's early-return
    /// arm WITHOUT touching the retained `prev` (`AtFloatHistogram`'s
    /// `IsStaleNaN(sum)` arm skips `setLastFromCurrent` — `hsi.last` is
    /// PRESERVED, not cleared), so the post-stale sample's Unknown stored
    /// hint resolves against the PRE-STALE full histogram: `count 5 →
    /// stale → count 3` ⇒ CounterReset; `count 5 → stale → count 7` ⇒
    /// NotCounterReset. Drill (plan v3 Δ2): an implementation that CLEARS
    /// `prev` on the stale sample yields Unknown for the post-stale sample
    /// in BOTH cases — each assertion fails under that mutation.
    #[test]
    fn stats_synthesis_detects_reset_across_a_stale_gap() {
        use pulsus_model::CounterResetHint::{CounterReset, NotCounterReset};
        // The float stale-marker form (what the test grammar's `stale`
        // loads) and the histogram stale form (an empty histogram with a
        // stale-NaN sum, the A4 encoding the pin's `AtFloatHistogram` arm
        // handles) must BOTH preserve `prev`.
        let stale_forms: [Sample; 2] = [Sample::float(60_000, f64::from_bits(STALE_NAN_BITS)), {
            let mut histogram = single_histogram().to_float();
            histogram.sum = f64::from_bits(STALE_NAN_BITS);
            Sample::hist(60_000, histogram)
        }];
        for stale in stale_forms {
            let reset = reduce_histogram_stats_samples(&[
                count_hist(0, 5),
                stale.clone(),
                count_hist(120_000, 3),
            ]);
            assert_eq!(
                synth_hint(&reset[2]),
                CounterReset,
                "count 5 → stale → count 3 must detect against the PRE-STALE histogram"
            );
            // The stale sample itself is emitted with its content (and
            // hint channel) untouched. (`Sample`'s PartialEq is NaN-exact
            // on the float channel — `NaN != NaN` — so the stale FLOAT
            // form is compared field-by-bits instead.)
            assert_eq!(reset[1].t_ms, stale.t_ms);
            assert!(reset[1].is_stale());
            assert_eq!(reset[1].v.to_bits(), stale.v.to_bits());
            match (&reset[1].h, &stale.h) {
                (None, None) => {}
                (Some(emitted), Some(original)) => {
                    assert!(
                        emitted.bits_eq(original),
                        "stale histogram content untouched"
                    );
                    assert_eq!(
                        emitted.counter_reset_hint, original.counter_reset_hint,
                        "stale histogram hint untouched"
                    );
                }
                other => panic!("stale sample channel changed: {other:?}"),
            }

            let no_reset = reduce_histogram_stats_samples(&[
                count_hist(0, 5),
                stale.clone(),
                count_hist(120_000, 7),
            ]);
            assert_eq!(
                synth_hint(&no_reset[2]),
                NotCounterReset,
                "count 5 → stale → count 7 must resolve NOT-reset, never Unknown"
            );
        }
    }

    /// The plain chain rule (`getResetHint`): first sample with no prev ⇒
    /// Unknown; a stored (≠ Unknown) hint is KEPT verbatim; a stored hint
    /// still updates `prev` for the NEXT sample's detection.
    #[test]
    fn stats_synthesis_resolves_unknowns_and_keeps_stored_hints() {
        use pulsus_model::CounterResetHint::{CounterReset, Gauge, NotCounterReset, Unknown};
        let out = reduce_histogram_stats_samples(&[count_hist(0, 5), count_hist(60_000, 7)]);
        assert_eq!(synth_hint(&out[0]), Unknown, "no prev ⇒ Unknown");
        assert_eq!(synth_hint(&out[1]), NotCounterReset);

        // Stored hints are kept (the pin returns them without detection)…
        let mut gauge = count_hist(0, 5);
        gauge.h.as_mut().unwrap().counter_reset_hint = Gauge;
        let mut ncr = count_hist(60_000, 6);
        ncr.h.as_mut().unwrap().counter_reset_hint = NotCounterReset;
        // …and STILL update `prev` (setLastFromCurrent runs for every
        // non-stale sample): the third sample's Unknown resolves against
        // the second's FULL histogram.
        let third = count_hist(120_000, 3);
        let out = reduce_histogram_stats_samples(&[gauge, ncr, third]);
        assert_eq!(synth_hint(&out[0]), Gauge);
        assert_eq!(synth_hint(&out[1]), NotCounterReset);
        assert_eq!(synth_hint(&out[2]), CounterReset, "6 → 3 is a reset");
    }

    /// Plan edge case 2: the emitted sample keeps ONLY `{schema, count,
    /// sum, hint}` (the pin's `populateFH` literal), while detection runs
    /// on the FULL histograms — a bucket-only reset (equal counts,
    /// dropped bucket) is still detected even though the EMITTED shapes
    /// carry no buckets.
    #[test]
    fn stats_synthesis_reduces_shape_but_detects_on_full_histograms() {
        use pulsus_model::CounterResetHint::CounterReset;
        // Same count (4), but bucket 1 drops 2 → 1: a bucket-only reset.
        let first = Sample::hist(0, single_histogram().to_float()); // [1,2,1]
        let second = Sample::hist(
            60_000,
            NativeHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                schema: 0,
                zero_threshold: 0.0,
                zero_count: 0,
                count: 4,
                sum: 6.0,
                positive_spans: vec![Span {
                    offset: 0,
                    length: 3,
                }],
                negative_spans: vec![],
                positive_buckets: vec![1, 0, 1], // absolute [1,1,2]
                negative_buckets: vec![],
                custom_values: vec![],
            }
            .to_float(),
        );
        let out = reduce_histogram_stats_samples(&[first, second]);
        let reduced = out[1].h.as_ref().unwrap();
        assert_eq!(
            reduced.counter_reset_hint, CounterReset,
            "bucket-only reset must be detected on the FULL previous histogram"
        );
        assert_eq!(reduced.schema, 0, "schema preserved");
        assert_eq!(reduced.count, 4.0);
        assert!(reduced.positive_buckets.is_empty(), "buckets dropped");
        assert!(reduced.positive_spans.is_empty());
        assert_eq!(reduced.zero_count, 0.0);
        assert!(reduced.custom_values.is_empty());
    }

    /// A fetched series with an EMPTY per-series name channel — the
    /// concrete-name selector arms fall back to `sel.metric_name` for
    /// these (see the `Selector` arm's fallback doc), so every
    /// single-metric test keeps working without stamping a name; tests
    /// exercising the #85 per-series channel use [`named_series`].
    fn series(fp: u64, labels: &[(&str, &str)], samples: Vec<Sample>) -> FetchedSeries {
        FetchedSeries {
            fingerprint: Fingerprint::from_raw(u128::from(fp)),
            metric_name: None,
            labels: Labels::new(labels.iter().map(|(k, v)| (k.to_string(), v.to_string()))),
            samples,
            start_ts: None,
            raw_overlay: None,
        }
    }

    /// A fetched series carrying its own per-series metric name (issue
    /// #85) — what the fetch layer hands the evaluator for matcher-only /
    /// regex-`__name__` selectors.
    fn named_series(
        name: &str,
        fp: u64,
        labels: &[(&str, &str)],
        samples: Vec<Sample>,
    ) -> FetchedSeries {
        FetchedSeries {
            metric_name: Some(name.to_string()),
            ..series(fp, labels, samples)
        }
    }

    fn float_at(t_ms: i64, value: f64) -> Sample {
        Sample::float(t_ms, value)
    }

    // --- windowed_non_stale: left-open right-closed (AC) ---

    #[test]
    fn windowed_non_stale_excludes_the_lower_bound_and_includes_the_upper_bound() {
        let samples = vec![float_at(0, 1.0), float_at(100, 2.0), float_at(200, 3.0)];
        let windowed = windowed_non_stale(&samples, 0, 200);
        // t=0 excluded (left-open), t=100 and t=200 included (right-closed
        // at the upper edge too).
        assert_eq!(windowed, vec![float_at(100, 2.0), float_at(200, 3.0)]);
    }

    #[test]
    fn windowed_non_stale_drops_stale_marked_samples() {
        let stale = f64::from_bits(STALE_NAN_BITS);
        let samples = vec![float_at(0, 1.0), float_at(50, stale), float_at(100, 2.0)];
        let windowed = windowed_non_stale(&samples, -1, 100);
        assert_eq!(windowed, vec![float_at(0, 1.0), float_at(100, 2.0)]);
    }

    /// Issue #155: the paired variant slices and stale-filters `(sample,
    /// st)` pairs TOGETHER — the stale marker's ST is dropped with it and
    /// the bounds match [`windowed_non_stale`] exactly.
    #[test]
    fn windowed_non_stale_with_st_moves_pairs_together_through_slicing_and_stale_filtering() {
        let stale = f64::from_bits(STALE_NAN_BITS);
        let samples = vec![
            float_at(0, 1.0),
            float_at(50, stale),
            float_at(100, 2.0),
            float_at(200, 3.0),
        ];
        let st = vec![10, 20, 30, 40];
        let (windowed, w_st) = windowed_non_stale_with_st(&samples, &st, -1, 100);
        assert_eq!(windowed, vec![float_at(0, 1.0), float_at(100, 2.0)]);
        assert_eq!(w_st, vec![10, 30]);
        // Left-open lower bound drops the paired ST too.
        let (windowed, w_st) = windowed_non_stale_with_st(&samples, &st, 0, 200);
        assert_eq!(windowed, vec![float_at(100, 2.0), float_at(200, 3.0)]);
        assert_eq!(w_st, vec![30, 40]);
    }

    // --- end-to-end evaluate() ---

    #[test]
    fn evaluates_a_bare_selector_instant_query() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(900, 5.0)]),
                series(2, &[("job", "b")], vec![float_at(900, 7.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 2);
                assert_eq!(v[0].v, 5.0);
                assert_eq!(v[0].t_ms, 1_000);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    // --- issue #154: the instant matrix-selector root (PlanExpr::RangeVector) ---

    /// `foo[5m]` as a whole instant query returns the raw windowed
    /// samples as a matrix — `(eff_t − range, eff_t]` left-open (the
    /// t=0 sample is excluded at at=300s with a 5m range), `__name__`
    /// kept, sorted output.
    #[test]
    fn bare_matrix_selector_instant_root_returns_the_windowed_matrix() {
        let expr = crate::parser::parse("foo[5m]").unwrap();
        let planned = plan(&expr, params(300_000, 300_000, 0)).unwrap();
        assert!(matches!(planned.root, PlanExpr::RangeVector { .. }));
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("env", "b")],
                    vec![float_at(0, 1.0), float_at(60_000, 2.0)],
                ),
                series(2, &[("env", "a")], vec![float_at(120_000, 3.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 2);
                // Sorted `(labels, metric_name)`: env=a before env=b.
                assert_eq!(matrix[0].labels.get("env"), Some("a"));
                assert_eq!(matrix[0].metric_name.as_deref(), Some("foo"));
                assert!(!matrix[0].drop_name);
                assert_eq!(
                    matrix[0]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(120_000, 3.0)]
                );
                assert_eq!(
                    matrix[1]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(60_000, 2.0)],
                    "t=0 falls on the left-open bound and is excluded"
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Stale markers are dropped from the window (the pin's
    /// `matrixIterSlice` skips stale NaNs), and a series whose window is
    /// empty after filtering is omitted (upstream appends only
    /// `totalSize > 0` series).
    #[test]
    fn bare_matrix_selector_root_drops_stale_markers_and_empty_series() {
        let expr = crate::parser::parse("foo[5m]").unwrap();
        let planned = plan(&expr, params(300_000, 300_000, 0)).unwrap();
        let stale = f64::from_bits(STALE_NAN_BITS);
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("env", "a")],
                    vec![float_at(60_000, 1.0), float_at(120_000, stale)],
                ),
                series(2, &[("env", "b")], vec![float_at(60_000, stale)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1, "the all-stale series is omitted");
                assert_eq!(
                    matrix[0]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(60_000, 1.0)]
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// `offset` shifts the window; a no-match selection yields
    /// `Matrix(vec![])`.
    #[test]
    fn bare_matrix_selector_root_applies_offset_and_yields_empty_matrix_on_no_match() {
        let expr = crate::parser::parse("foo[1m] offset 1m").unwrap();
        let planned = plan(&expr, params(120_000, 120_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("env", "a")],
                vec![
                    float_at(30_000, 1.0),
                    float_at(60_000, 2.0),
                    float_at(90_000, 3.0),
                ],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                // eff_t = 120s − 60s = 60s; window (0s, 60s].
                assert_eq!(
                    matrix[0]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(30_000, 1.0), (60_000, 2.0)]
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
        let empty = SeriesData::new();
        match evaluate(&planned, &empty).unwrap() {
            QueryValue::Matrix(m) => assert!(m.is_empty(), "no match ⇒ empty matrix"),
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// The carve-out is ROOT-only and INSTANT-only: a range-shaped query
    /// over a bare matrix selector keeps the type error (the NESTED
    /// rejection is pinned in `plan::tests::
    /// a_bare_matrix_selector_outside_a_range_function_is_unsupported` —
    /// the vendored parser's own type checker rejects every parseable
    /// nested form, so that test hand-constructs the AST).
    #[test]
    fn range_shaped_matrix_selector_root_stays_rejected() {
        let root = crate::parser::parse("foo[5m]").unwrap();
        let err = plan(&root, params(0, 600_000, 60_000)).unwrap_err();
        assert!(
            err.to_string().contains("range vector used outside"),
            "range-shaped params keep the type error, got {err}"
        );
    }

    // --- issue #166: the extended (anchored/smoothed) matrix-selector root ---

    /// `PlanParams` for an extended-root query: the #166 shape is gated
    /// on `experimental_functions` (the #150 gate inside
    /// `plan_matrix_selector_id` still fires first).
    fn params_experimental(start_ms: i64) -> PlanParams {
        PlanParams {
            experimental_functions: true,
            ..params(start_ms, start_ms, 0)
        }
    }

    /// `foo[1m] anchored` as a whole instant query: the slice widens to
    /// `(lower−lb, eff_t]` (engine.go:2821-2823) and `extendFloats` emits
    /// a boundary point exactly AT the plain window's excluded left edge
    /// carrying the pre-mint anchor's value (engine.go:4841-4877); the
    /// sample at `eff_t` is filtered to the right boundary point of equal
    /// value. An all-at-or-before-mint series extends to nothing and is
    /// omitted (totalSize == 0, engine.go:2864-2868); a stale HISTOGRAM
    /// marker in the widened window is dropped BEFORE the histogram check
    /// (`matrixIterSlice`'s stale skip) and does not error.
    #[test]
    fn anchored_matrix_root_extends_the_window_with_boundary_points() {
        let expr = crate::parser::parse("foo[1m] anchored").unwrap();
        let planned = plan(&expr, params_experimental(120_000)).unwrap();
        assert!(matches!(planned.root, PlanExpr::RangeVector { .. }));
        let mut stale_hist = single_histogram().to_float();
        stale_hist.sum = f64::from_bits(STALE_NAN_BITS);
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("env", "a")],
                    vec![
                        float_at(30_000, 1.0),
                        float_at(90_000, 2.0),
                        Sample::hist(100_000, stale_hist),
                        float_at(120_000, 3.0),
                    ],
                ),
                // Only at/before mint (60s): extends to nothing → omitted.
                series(
                    2,
                    &[("env", "b")],
                    vec![float_at(30_000, 5.0), float_at(60_000, 6.0)],
                ),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(
                    matrix.len(),
                    1,
                    "the all-at-or-before-mint series is omitted"
                );
                assert_eq!(matrix[0].labels.get("env"), Some("a"));
                assert_eq!(matrix[0].metric_name.as_deref(), Some("foo"));
                assert!(!matrix[0].drop_name);
                assert_eq!(
                    matrix[0]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(60_000, 1.0), (90_000, 2.0), (120_000, 3.0)],
                    "left boundary at mint carries the t=30s anchor's value"
                );
                assert!(matrix[0].points.iter().all(|p| p.h.is_none()));
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// `foo[1m] smoothed`: the slice widens BOTH ways (engine.go:
    /// 2824-2828) and both boundaries interpolate — left between
    /// (30s, 1) and (90s, 2) at t=60s → 1.5; right between (90s, 2) and
    /// the post-window (150s, 4) at t=120s → 3.0 (functions.go:89-101,
    /// is_counter=false). An all-empty selection stays `Matrix(vec![])`.
    #[test]
    fn smoothed_matrix_root_interpolates_both_boundaries() {
        let expr = crate::parser::parse("foo[1m] smoothed").unwrap();
        let planned = plan(&expr, params_experimental(120_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("env", "a")],
                vec![
                    float_at(30_000, 1.0),
                    float_at(90_000, 2.0),
                    float_at(150_000, 4.0),
                ],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1);
                assert_eq!(
                    matrix[0]
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v))
                        .collect::<Vec<_>>(),
                    vec![(60_000, 1.5), (90_000, 2.0), (120_000, 3.0)]
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
        let empty = SeriesData::new();
        match evaluate(&planned, &empty).unwrap() {
            QueryValue::Matrix(m) => assert!(m.is_empty(), "no match ⇒ empty matrix"),
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Issue #166 AC4: a live (non-stale) histogram point anywhere in the
    /// WIDENED window aborts the whole query with upstream's `ev.errorf`
    /// text verbatim (engine.go:2849-2857) — the smoothed case plants the
    /// histogram BEYOND `eff_t` (inside the `+lb` widening only) to prove
    /// the check runs over the widened slice, and errors even though
    /// another series is clean.
    #[test]
    fn extended_matrix_root_rejects_histogram_points_verbatim() {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("env", "a")], vec![float_at(90_000, 1.0)]),
                series(
                    2,
                    &[("env", "b")],
                    vec![Sample::hist(90_000, single_histogram().to_float())],
                ),
            ],
        );
        let expr = crate::parser::parse("foo[1m] anchored").unwrap();
        let planned = plan(&expr, params_experimental(120_000)).unwrap();
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(
            err.to_string(),
            "anchored modifier is not supported with histograms"
        );

        // Smoothed twin: the histogram sits at 200s — outside the plain
        // `(60s, 120s]` window, inside the smoothed `(−240s, 420s]` one.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("env", "a")],
                vec![
                    float_at(90_000, 1.0),
                    Sample::hist(200_000, single_histogram().to_float()),
                ],
            )],
        );
        let expr = crate::parser::parse("foo[1m] smoothed").unwrap();
        let planned = plan(&expr, params_experimental(120_000)).unwrap();
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(
            err.to_string(),
            "smoothed modifier is not supported with histograms"
        );
    }

    /// Issue #154: the `SortInRangeQueryWarning` port (engine.go:
    /// 2165-2168) — a range-shaped horizon over `sort()` emits exactly
    /// ONE warning (per-step emission dedups on the message text); an
    /// instant horizon emits none.
    #[test]
    fn sort_in_a_range_query_warns_once_and_an_instant_sort_does_not() {
        let expr = crate::parser::parse("sort(up)").unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])]);

        let planned = plan(&expr, params(0, 120_000, 60_000)).unwrap();
        let (_v, annotations) = super::evaluate(&planned, &data).unwrap();
        let (warnings, infos) = annotations.base_messages();
        assert_eq!(
            warnings,
            vec![crate::annotations::messages::sort_in_range_query_warning()],
            "one deduped warning for the whole range query"
        );
        assert!(infos.is_empty());

        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let (_v, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(
            annotations.is_empty(),
            "an instant sort must not warn: {annotations:?}"
        );
    }

    /// Issue #154 (code-review round 1): the gate is PER-EVALUATOR, not
    /// per-top-level-query — a `sort()` nested in a subquery of an
    /// INSTANT query evaluates under the subquery's child horizon
    /// (`subqStart != subqEnd`, runSubquery engine.go:1963-1965) and
    /// warns, exactly like the pin.
    #[test]
    fn sort_inside_a_subquery_of_an_instant_query_warns_per_evaluator() {
        let expr = crate::parser::parse("max_over_time(sort(up)[2m:1m])").unwrap();
        let planned = plan(&expr, params(120_000, 120_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![float_at(0, 1.0), float_at(60_000, 2.0)],
            )],
        );
        let (_v, annotations) = super::evaluate(&planned, &data).unwrap();
        let (warnings, _infos) = annotations.base_messages();
        assert_eq!(
            warnings,
            vec![crate::annotations::messages::sort_in_range_query_warning()],
            "the subquery child horizon is range-shaped even though the top query is instant"
        );
    }

    // --- M7-A5a AC4: selection eval surface carries the histogram channel ---

    #[test]
    fn bare_instant_selector_over_a_histogram_series_yields_h_some() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![Sample::hist(900, single_histogram().to_float())],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                assert_eq!(vector.len(), 1);
                assert!(
                    vector[0]
                        .h
                        .as_deref()
                        .unwrap()
                        .bits_eq(&single_histogram().to_float()),
                    "the decoded histogram is carried through selection"
                );
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn bare_range_selector_over_a_histogram_series_carries_h_in_points() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(1_000, 2_000, 1_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    Sample::hist(1_000, single_histogram().to_float()),
                    Sample::hist(2_000, single_histogram().to_float()),
                ],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1);
                assert!(
                    matrix[0].points.iter().all(|pt| pt
                        .h
                        .as_deref()
                        .is_some_and(|h| h.bits_eq(&single_histogram().to_float()))),
                    "range materialization threads h into every step point"
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    #[test]
    fn a_stale_histogram_sample_makes_the_series_absent_at_that_step() {
        // A4 encodes histogram staleness as sum = STALE_NAN_BITS; the eval
        // layer drops it exactly as it drops a float stale marker.
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut stale = single_histogram().to_float();
        stale.sum = f64::from_bits(STALE_NAN_BITS);
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("job", "a")], vec![Sample::hist(900, stale)])],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert!(v.is_empty(), "a stale histogram makes the series absent")
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    // --- M7-A5a AC8: a DERIVED operation (anything beyond a bare selector)
    //     that consumes a histogram sample must ERROR (histogram-unsupported
    //     → 422 execution), NEVER fold `v`/emit `h: None` (a fabricated 0.0
    //     float). A5a is selection-only; the histogram function set is A5b. ---

    /// One histogram series at selector 0 (the sole selector of a
    /// single-metric query), with two in-window samples.
    fn histogram_selector_data() -> SeriesData {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    Sample::hist(900, single_histogram().to_float()),
                    Sample::hist(1_000, single_histogram().to_float()),
                ],
            )],
        );
        data
    }

    /// M7-A5b-iii superseded the A5a blanket reject for aggregation: a
    /// single-member `sum` group over a histogram series computes the
    /// (trivial, one-addend) Kahan sum — the input histogram, unchanged.
    #[test]
    fn sum_aggregation_over_a_single_histogram_series_computes_the_sum() {
        let expr = crate::parser::parse("sum(up)").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                let histogram = vector[0]
                    .h
                    .as_ref()
                    .expect("sum() over a histogram computes a histogram");
                assert!(histogram.bits_eq(&single_histogram().to_float()));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// `histogram + scalar` (`+` unsupported for float/histogram, only
    /// `*` is — `vectorElemBinop`'s `hlhs!=nil,hrhs==nil` arm): the
    /// element is dropped and an `IncompatibleTypesInBinOpInfo` fires,
    /// never an error and never a fabricated float.
    #[test]
    fn binary_op_add_over_a_histogram_and_a_scalar_drops_with_info() {
        let expr = crate::parser::parse("up + 1").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let (value, annos) = super::evaluate(&planned, &histogram_selector_data()).unwrap();
        assert_eq!(value, QueryValue::Vector(Vec::new()));
        let (_, infos) = annos.as_strings("", 0, 0);
        assert_eq!(
            infos,
            vec![
                crate::annotations::messages::incompatible_types_in_binop_info(
                    "histogram",
                    "+",
                    "float"
                )
            ]
        );
    }

    /// M7-A5b-iii (codex round-1 [medium]): a histogram-ONLY window is a
    /// SILENT empty result for `predict_linear` — `funcPredictLinear`
    /// returns before any annotation when `len(Floats) == 0`
    /// (`functions.go:1928-1934`), never a 422.
    #[test]
    fn predict_linear_over_a_histogram_only_window_is_silently_empty() {
        let expr = crate::parser::parse("predict_linear(up[5m], 10)").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let (value, annos) = super::evaluate(&planned, &histogram_selector_data()).unwrap();
        assert_eq!(value, QueryValue::Vector(Vec::new()));
        assert!(
            annos.is_empty(),
            "a histogram-only window is silent: {:?}",
            annos.as_strings("", 0, 0)
        );
    }

    /// A MIXED window (≥2 floats + histograms) computes the regression on
    /// the FLOAT SUBSET and emits `HistogramIgnoredInMixedRangeInfo` once
    /// (`functions.go:1936-1939`). Floats at t=0/1000ms with values 0/1
    /// regress to slope 1/s, intercept 1 at eval time 1s → `predict_linear
    /// (…, 10) = 11`; the interleaved histogram must not perturb it.
    #[test]
    fn predict_linear_over_a_mixed_window_computes_on_floats_and_annotates() {
        let expr = crate::parser::parse("predict_linear(up[5m], 10)").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    Sample::float(0, 0.0),
                    Sample::hist(500, single_histogram().to_float()),
                    Sample::float(1_000, 1.0),
                ],
            )],
        );
        let (value, annos) = super::evaluate(&planned, &data).unwrap();
        match value {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].v, 11.0);
                assert!(v[0].h.is_none());
            }
            other => panic!("expected a float vector, got {other:?}"),
        }
        let (warnings, infos) = annos.as_strings("", 0, 0);
        assert!(warnings.is_empty());
        assert_eq!(
            infos,
            vec![crate::annotations::messages::histogram_ignored_in_mixed_range_info("up")]
        );
    }

    /// ONE float + histograms → too few float points: EMPTY result but
    /// the mixed-window info still fires (`functions.go:1928-1932`'s
    /// `len(Floats) == 1 && len(Histograms) > 0` arm).
    #[test]
    fn predict_linear_with_one_float_in_a_mixed_window_is_empty_with_info() {
        let expr = crate::parser::parse("predict_linear(up[5m], 10)").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    Sample::hist(500, single_histogram().to_float()),
                    Sample::float(1_000, 1.0),
                ],
            )],
        );
        let (value, annos) = super::evaluate(&planned, &data).unwrap();
        assert_eq!(value, QueryValue::Vector(Vec::new()));
        let (_, infos) = annos.as_strings("", 0, 0);
        assert_eq!(
            infos,
            vec![crate::annotations::messages::histogram_ignored_in_mixed_range_info("up")]
        );
    }

    /// `double_exponential_smoothing` shares the disposition
    /// (`funcDoubleExponentialSmoothing`, `functions.go:930-963`) — mixed
    /// window computes on the float subset + info — AND its sf/tf
    /// validation still precedes the float-count check (`:923-928`): a
    /// histogram-only window with an invalid factor errors, with a valid
    /// factor it is silently empty.
    #[test]
    fn double_exponential_smoothing_histogram_disposition_and_validation_order() {
        let params_exp = PlanParams {
            experimental_functions: true,
            ..params(1_000, 1_000, 0)
        };
        // Histogram-only + valid factors → silent empty.
        let expr = crate::parser::parse("double_exponential_smoothing(up[5m], 0.5, 0.5)").unwrap();
        let planned = plan(&expr, params_exp).unwrap();
        let (value, annos) = super::evaluate(&planned, &histogram_selector_data()).unwrap();
        assert_eq!(value, QueryValue::Vector(Vec::new()));
        assert!(annos.is_empty());
        // Histogram-only + INVALID factor → the validation error fires
        // before the float-count check (the pin's panic ordering).
        let expr_bad =
            crate::parser::parse("double_exponential_smoothing(up[5m], 2.0, 0.5)").unwrap();
        let p_bad = plan(&expr_bad, params_exp).unwrap();
        assert!(matches!(
            super::evaluate(&p_bad, &histogram_selector_data()),
            Err(PromqlError::InvalidParameter { .. })
        ));
        // Mixed window → float-subset result + the mixed info.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    Sample::float(0, 1.0),
                    Sample::hist(500, single_histogram().to_float()),
                    Sample::float(1_000, 3.0),
                ],
            )],
        );
        let p2 = plan(
            &crate::parser::parse("double_exponential_smoothing(up[5m], 0.5, 0.5)").unwrap(),
            params_exp,
        )
        .unwrap();
        let (value2, annos2) = super::evaluate(&p2, &data).unwrap();
        match value2 {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                // Two floats [1, 3], sf=tf=0.5: s1 = 0.5*3 + 0.5*(1+2) = 3.
                assert_eq!(v[0].v, 3.0);
            }
            other => panic!("expected a float vector, got {other:?}"),
        }
        let (_, infos2) = annos2.as_strings("", 0, 0);
        assert_eq!(
            infos2,
            vec![crate::annotations::messages::histogram_ignored_in_mixed_range_info("up")]
        );
    }

    /// M7-A5b-ii: a native-histogram range function computes a real
    /// result — never an error, never a fabricated `0.0` float.
    #[test]
    fn range_function_over_a_histogram_series_now_computes_a_histogram() {
        let expr = crate::parser::parse("rate(up[5m])").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                assert!(
                    vector[0].h.is_some(),
                    "rate() over identical histogram samples yields a histogram result, not a fabricated float"
                );
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// M7-A5b-iii: `avg_over_time`'s histogram (KahanAdd direct-mean) path
    /// — two identical fixture samples average to the same histogram.
    #[test]
    fn avg_over_time_over_a_histogram_series_computes_the_mean() {
        let expr = crate::parser::parse("avg_over_time(up[5m])").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                let histogram = vector[0]
                    .h
                    .as_ref()
                    .expect("avg_over_time() over histograms computes a histogram");
                assert!(histogram.bits_eq(&single_histogram().to_float()));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// M7-A5b-iii: `simpleFloatFunc`'s `filterFloats` drops histogram
    /// samples silently (empty result, never an error).
    #[test]
    fn elementwise_math_drops_histogram_samples_silently() {
        let expr = crate::parser::parse("abs(up)").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        assert_eq!(
            evaluate(&plan, &histogram_selector_data()).unwrap(),
            QueryValue::Vector(Vec::new())
        );
    }

    /// M7-A5b-iii: `label_replace`/`label_join` are value-agnostic — a
    /// histogram sample's `h` passes through the label rewrite unchanged.
    #[test]
    fn label_replace_over_a_histogram_series_preserves_the_histogram() {
        let expr =
            crate::parser::parse("label_replace(up, \"x\", \"y\", \"job\", \".*\")").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                assert_eq!(vector[0].labels.get("x"), Some("y"));
                let histogram = vector[0]
                    .h
                    .as_ref()
                    .expect("label_replace() preserves the histogram sample");
                assert!(histogram.bits_eq(&single_histogram().to_float()));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    #[test]
    fn label_join_over_a_histogram_series_preserves_the_histogram() {
        let expr = crate::parser::parse("label_join(up, \"x\", \"-\", \"job\")").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                assert_eq!(vector[0].labels.get("x"), Some("a"));
                assert!(
                    vector[0].h.is_some(),
                    "label_join() preserves the histogram sample"
                );
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// M7-A5b-iii: `funcTimestamp` is value-agnostic — a histogram
    /// sample's real stored timestamp is emitted exactly like a float
    /// sample's (bare-selector special case, per the #66 adjudication).
    #[test]
    fn timestamp_of_a_bare_histogram_selector_returns_the_sample_time() {
        let expr = crate::parser::parse("timestamp(up)").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(v)) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].v, 1.0, "1000ms -> 1s");
                assert!(v[0].h.is_none(), "timestamp() always emits a float");
            }
            other => panic!("expected an Ok float-valued vector, got {other:?}"),
        }
    }

    /// The per-step matrix accumulation path (step_ms > 0) computes too,
    /// rather than rejecting or folding a fabricated `0.0` into the
    /// matrix.
    #[test]
    fn a_range_query_sum_aggregation_over_a_histogram_series_computes_every_step() {
        let expr = crate::parser::parse("sum(up)").unwrap();
        let plan = plan(&expr, params(1_000, 2_000, 1_000)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Matrix(matrix)) => {
                assert_eq!(matrix.len(), 1);
                assert_eq!(matrix[0].points.len(), 2);
                for point in &matrix[0].points {
                    let histogram = point
                        .h
                        .as_ref()
                        .expect("sum() computes a histogram at every step");
                    assert!(histogram.bits_eq(&single_histogram().to_float()));
                }
            }
            other => panic!("expected an Ok histogram-valued matrix, got {other:?}"),
        }
    }

    /// M7-A5b-iii: `and`/`or`/`unless` are value-agnostic passthroughs —
    /// a histogram operand's `h` survives the set-op membership filter.
    #[test]
    fn set_op_and_over_a_histogram_series_preserves_the_histogram() {
        let expr = crate::parser::parse("up and up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        // Cover either planner outcome (one shared or two distinct
        // selector ids) by populating both.
        for id in 0..2 {
            data.insert(
                id,
                vec![series(
                    1,
                    &[("job", "a")],
                    vec![Sample::hist(900, single_histogram().to_float())],
                )],
            );
        }
        match evaluate(&planned, &data) {
            Ok(QueryValue::Vector(v)) => {
                assert_eq!(v.len(), 1);
                assert!(v[0].h.is_some(), "and preserves the histogram operand");
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// The scalar-op-vector arm (`1 + up`) drops with the same
    /// `IncompatibleTypesInBinOpInfo` as the vector-op-scalar arm
    /// (`up + 1`, covered above) — `float`/`histogram` operand order
    /// swapped in the message.
    #[test]
    fn scalar_vector_binop_add_over_a_histogram_series_drops_with_info() {
        let expr = crate::parser::parse("1 + up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let (value, annos) = super::evaluate(&planned, &histogram_selector_data()).unwrap();
        assert_eq!(value, QueryValue::Vector(Vec::new()));
        let (_, infos) = annos.as_strings("", 0, 0);
        assert_eq!(
            infos,
            vec![
                crate::annotations::messages::incompatible_types_in_binop_info(
                    "float",
                    "+",
                    "histogram"
                )
            ]
        );
    }

    /// Both operands of `up + up` are histogram-valued vectors; `Add` is
    /// a SUPPORTED histogram/histogram op (`hlhs.Add(hrhs)`) — the
    /// vector-vector arm now computes the real sum, never an error.
    #[test]
    fn vector_vector_binop_add_over_histogram_operands_computes_the_sum() {
        let expr = crate::parser::parse("up + up").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        // `up + up` plans two distinct selector ids (no dedup); populate
        // both with the same histogram series so each operand is a
        // histogram vector.
        for id in 0..2 {
            data.insert(
                id,
                vec![series(
                    1,
                    &[("job", "a")],
                    vec![Sample::hist(1_000, single_histogram().to_float())],
                )],
            );
        }
        match evaluate(&planned, &data) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                let histogram = vector[0].h.as_ref().expect("up + up computes a histogram");
                let mut want = single_histogram().to_float();
                want.count = 8.0;
                want.sum = 10.0;
                want.positive_buckets = vec![2.0, 4.0, 2.0];
                assert!(histogram.bits_eq(&want));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// M7-A5b-iii: `sum_over_time`'s histogram (KahanAdd) path now
    /// computes through a subquery-materialized grid too, not just a
    /// plain range selector. The `:1s` inner step lands the fixture's
    /// t=1000 (=1s) histogram sample on a grid point.
    #[test]
    fn sum_over_time_subquery_over_a_histogram_series_computes_the_sum() {
        let expr = crate::parser::parse("sum_over_time(up[5m:1s])").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                let histogram = vector[0]
                    .h
                    .as_ref()
                    .expect("sum_over_time() over a subquery grid computes a histogram");
                assert!(histogram.bits_eq(&single_histogram().to_float()));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    /// `query` at `at_ms` over `samples` of the metric `m`: with its windows'
    /// insides evaluated here, and with each read as a chart (issue #1171).
    fn here_and_by_chart(query: &str, at_ms: i64, samples: &[Sample]) -> [QueryValue; 2] {
        let data_of = |plan: &QueryPlan| {
            let mut data = SeriesData::new();
            for spec in &plan.selectors {
                let labels = &[("job", "a")];
                data.insert(spec.id, vec![series(1, labels, samples.to_vec())]);
            }
            data
        };
        let expr = crate::parser::parse(query).unwrap();
        let here = plan(&expr, params(at_ms, at_ms, 0)).unwrap();
        let whole = crate::plan::plan_with_charts(&expr, params(at_ms, at_ms, 0)).unwrap();
        assert!(!whole.charts.is_empty(), "{query}: a chart");
        let mut data = data_of(&whole);
        let points = whole.charts.iter().map(|chart| {
            let moments = params(chart.start_ms, chart.end_ms, chart.step_ms);
            let inner = crate::plan::plan_chart(&chart.expr, moments).unwrap();
            match evaluate(&inner, &data_of(&inner)).unwrap() {
                QueryValue::Matrix(points) => points,
                other => panic!("{query}: {other:?}"),
            }
        });
        data.set_charts(points.collect());
        [
            evaluate(&here, &data_of(&here)).unwrap(),
            evaluate(&whole, &data).unwrap(),
        ]
    }

    /// **T10** (issue #1171): a chart's histograms say nothing of a counter's
    /// resets, as a subquery's do not: `rate` looks for them itself. That one
    /// is a gauge, or that nothing is known, they still say.
    #[test]
    fn histograms_of_a_chart() {
        use pulsus_model::CounterResetHint::{CounterReset, Gauge, NotCounterReset, Unknown};
        const STEP: i64 = 300_000;
        // Each five minutes of five hours one more, and again from 1 after
        // the 30th. What they say of it is wrong throughout.
        let counters: Vec<Sample> = (0..=60)
            .map(|index: i64| {
                let count = if index < 30 { index + 1 } else { index - 29 };
                let mut sample = count_hist(index * STEP, count as u64);
                sample.h.as_mut().unwrap().counter_reset_hint = match index {
                    30 => NotCounterReset,
                    _ => CounterReset,
                };
                sample
            })
            .collect();
        let histogram = |value: &QueryValue| match value {
            QueryValue::Vector(vector) => {
                assert_eq!(vector.len(), 1, "{vector:?}");
                vector[0].h.clone().expect("a histogram")
            }
            other => panic!("{other:?}"),
        };
        let increase = "increase(m[4h:5m])";
        let [here, by_chart] = here_and_by_chart(increase, 60 * STEP, &counters);
        let (here, by_chart) = (histogram(&here), histogram(&by_chart));
        assert!(by_chart.bits_eq(&here), "{by_chart:?}, here {here:?}");
        // From 14 up to 30, to 1 after the reset and up to 31: 47 in the 235
        // minutes between the first moment and the last, so 48 in 240.
        assert!((by_chart.count - 48.).abs() < 1e-9, "{by_chart:?}");
        for hint in [Gauge, Unknown, CounterReset, NotCounterReset] {
            let mut samples = counters.clone();
            samples[60].h.as_mut().unwrap().counter_reset_hint = hint;
            let [here, by_chart] =
                here_and_by_chart("last_over_time(m[4h:5m])", 60 * STEP, &samples);
            let want = if hint == Gauge { Gauge } else { Unknown };
            assert_eq!(histogram(&by_chart).counter_reset_hint, want, "{hint:?}");
            assert!(histogram(&by_chart).bits_eq(&histogram(&here)), "{hint:?}");
        }
    }

    /// Issue #1171: a chart's histograms keep their buckets, as a subquery's
    /// do, whatever stands around them: here two of equal count and sum are
    /// told apart by their buckets.
    #[test]
    fn histograms_of_a_chart_keep_their_buckets() {
        const STEP: i64 = 300_000;
        let samples: Vec<Sample> = (0..=60)
            .map(|index: i64| {
                let mut sample = count_hist(index * STEP, 4);
                sample.h.as_mut().unwrap().positive_spans[0].offset = (index % 2) as i32;
                sample
            })
            .collect();
        for (query, want) in [
            (
                "last_over_time(histogram_count(m == m offset 5m)[4h:5m])",
                None,
            ),
            (
                "last_over_time(histogram_count(m == m offset 10m)[4h:5m])",
                Some(4.),
            ),
        ] {
            for value in here_and_by_chart(query, 60 * STEP, &samples) {
                let QueryValue::Vector(vector) = value else {
                    panic!("{query}: {value:?}");
                };
                let got: Vec<f64> = vector.iter().map(|one| one.v).collect();
                assert_eq!(got, Vec::from_iter(want), "{query}");
            }
        }
    }

    /// Issue #1171: a chart inside a short window, and two that differ by the
    /// sign of a zero, give what the samples do.
    #[test]
    fn charts_give_what_the_samples_do() {
        const STEP: i64 = 300_000;
        let samples: Vec<Sample> = (0..=60)
            .map(|index: i64| Sample::float(index * STEP, (61 - index) as f64))
            .collect();
        for (query, want) in [
            // Each sample is one less than the one before, so four hours'
            // highest is their first: 50, 49 and 48 from the three moments.
            ("avg_over_time(max_over_time(m[4h:5m])[15m:5m])", 49.),
            (
                "max_over_time((m / 0)[4h:5m]) + max_over_time((m / -0)[4h:5m])",
                f64::NAN,
            ),
        ] {
            for value in here_and_by_chart(query, 60 * STEP, &samples) {
                let QueryValue::Vector(vector) = value else {
                    panic!("{query}: {value:?}");
                };
                let got: Vec<f64> = vector.iter().map(|one| one.v).collect();
                let right = got.len() == 1 && (got[0] == want || got[0].is_nan() && want.is_nan());
                assert!(right, "{query}: {got:?}, want {want}");
            }
        }
    }

    /// `@ 1` pins the selector at 1 s = 1000 ms — the fixture's second
    /// histogram sample — so the step-invariant `@`-pinned subtree still
    /// feeds a histogram vector into `sum`, which now computes.
    #[test]
    fn at_pinned_sum_aggregation_over_a_histogram_series_computes_the_sum() {
        let expr = crate::parser::parse("sum(up @ 1)").unwrap();
        let plan = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        match evaluate(&plan, &histogram_selector_data()) {
            Ok(QueryValue::Vector(vector)) => {
                assert_eq!(vector.len(), 1);
                let histogram = vector[0]
                    .h
                    .as_ref()
                    .expect("sum() over an @-pinned histogram computes");
                assert!(histogram.bits_eq(&single_histogram().to_float()));
            }
            other => panic!("expected an Ok histogram-valued vector, got {other:?}"),
        }
    }

    #[test]
    fn float_aggregation_is_unaffected_by_the_histogram_guard() {
        // No regression: the guard is a no-op for a float-only vector.
        let expr = crate::parser::parse("sum(up)").unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(900, 3.0)]),
                series(2, &[("job", "b")], vec![float_at(900, 4.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].v, 7.0);
                assert!(v[0].h.is_none(), "a float aggregation result stays float");
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn a_selector_with_no_sample_in_the_lookback_window_is_absent() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(1_000_000, 1_000_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 5.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => assert!(v.is_empty()),
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_rate_over_a_matrix_selector() {
        let expr = crate::parser::parse("rate(http_requests_total[1m])").unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        // t=1, not t=0: the range window at eval time 60_000 is left-open
        // `(0, 60_000]`, so a sample exactly at t=0 would be excluded.
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 0.0), float_at(60_000, 60.0)],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert!((v[0].v - 1.0).abs() < 1e-9);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_sum_by_aggregation() {
        let expr = crate::parser::parse("sum by (job) (up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(0, 1.0)]),
                series(2, &[("job", "a")], vec![float_at(0, 2.0)]),
                series(3, &[("job", "b")], vec![float_at(0, 5.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 2);
                assert_eq!(v[0].v, 3.0);
                assert_eq!(v[1].v, 5.0);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// Issue #69 (M6-06, AC3): the lifted `group` restriction end-to-end
    /// — `group` over computed bodies evaluates to constant 1 per group.
    #[test]
    fn evaluates_group_over_computed_expressions_to_one_per_group() {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(0, 3.0)]),
                series(2, &[("job", "b")], vec![float_at(0, 7.0)]),
            ],
        );
        for query in ["group(m + m)", "group by (job) (m * 2)"] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            // Both selectors of `m + m` get the same series.
            let mut copied = data.clone();
            for spec in &planned.selectors {
                copied.insert(spec.id, data.get(0).to_vec());
            }
            match evaluate(&planned, &copied).unwrap() {
                QueryValue::Vector(v) => {
                    assert!(!v.is_empty(), "{query}");
                    assert!(v.iter().all(|s| s.v == 1.0), "{query}: {v:?}");
                    assert!(v.iter().all(|s| s.metric_name.is_none()), "{query}");
                }
                other => panic!("{query}: expected Vector, got {other:?}"),
            }
        }
    }

    /// Issue #69 (M6-06, plan v2 Δ4): a non-scalar aggregation parameter
    /// (the parser does not type-check limitk/limit_ratio params) is a
    /// descriptive `Unsupported`, never a wrong answer.
    #[test]
    fn a_non_scalar_limitk_parameter_is_unsupported() {
        let expr = crate::parser::parse("limitk(m, m)").unwrap();
        let planned = plan(
            &expr,
            PlanParams {
                experimental_functions: true,
                ..params(0, 0, 0)
            },
        )
        .unwrap();
        let mut data = SeriesData::new();
        for spec in &planned.selectors {
            data.insert(
                spec.id,
                vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])],
            );
        }
        let err = evaluate(&planned, &data).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert!(construct.contains("scalar"), "{construct:?}")
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // --- issue #130 Δ2: limit_ratio cap warning from horizon-wide extrema ---

    /// The limit.test:118/:123 shape: a RANGE query with a CONSTANT
    /// out-of-range ratio emits exactly ONE warning with the pinned
    /// text — not one per step (`Annotations`' exact-text dedup would
    /// mask per-step emission here; the varying-param tests below
    /// discriminate the scheme).
    #[test]
    fn limit_ratio_constant_out_of_range_ratio_warns_exactly_once_over_a_range() {
        for (query, want) in [
            (
                "limit_ratio(1.1, m)",
                "PromQL warning: ratio value should be between -1 and 1, got 1.1, capping to 1",
            ),
            (
                "limit_ratio(-1.1, m)",
                "PromQL warning: ratio value should be between -1 and 1, got -1.1, capping to -1",
            ),
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, experimental(params(0, 120_000, 60_000))).unwrap();
            let mut data = SeriesData::new();
            for spec in &planned.selectors {
                data.insert(
                    spec.id,
                    vec![series(
                        1,
                        &[("job", "a")],
                        vec![
                            float_at(0, 1.0),
                            float_at(60_000, 1.0),
                            float_at(120_000, 1.0),
                        ],
                    )],
                );
            }
            let (_, annotations) = super::evaluate(&planned, &data).unwrap();
            let (warnings, infos) = annotations.as_strings("", 0, 0);
            assert_eq!(warnings, vec![want.to_string()], "{query}");
            assert!(infos.is_empty(), "{query}: {infos:?}");
        }
    }

    /// Boundary ratios (±1.0) are in range — silent, matching
    /// limit.test:110-115.
    #[test]
    fn limit_ratio_boundary_ratios_are_silent() {
        for query in ["limit_ratio(1.0, m)", "limit_ratio(-1.0, m)"] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, experimental(params(0, 120_000, 60_000))).unwrap();
            let mut data = SeriesData::new();
            for spec in &planned.selectors {
                data.insert(
                    spec.id,
                    vec![series(
                        1,
                        &[("job", "a")],
                        vec![
                            float_at(0, 1.0),
                            float_at(60_000, 1.0),
                            float_at(120_000, 1.0),
                        ],
                    )],
                );
            }
            let (_, annotations) = super::evaluate(&planned, &data).unwrap();
            assert!(
                annotations.is_empty(),
                "{query}: in-range ratios must not warn"
            );
        }
    }

    /// The scheme discriminator (plan v2 Δ2): a VARYING out-of-range
    /// param across range steps yields exactly ONE warning citing the
    /// horizon max — upstream warns from `params.Max()` once, never per
    /// distinct step value (engine.go:1655-1657 at the pin). Per-step
    /// emission would produce TWO distinct messages here (1.1 and 1.3).
    #[test]
    fn limit_ratio_varying_param_warns_once_from_the_horizon_max() {
        let expr = crate::parser::parse("limit_ratio(scalar(r), m)").unwrap();
        let planned = plan(&expr, experimental(params(0, 120_000, 60_000))).unwrap();
        let mut data = SeriesData::new();
        for spec in &planned.selectors {
            match spec.metric_name.as_deref() {
                Some("r") => data.insert(
                    spec.id,
                    vec![series(
                        1,
                        &[],
                        vec![
                            float_at(0, 0.5),
                            float_at(60_000, 1.1),
                            float_at(120_000, 1.3),
                        ],
                    )],
                ),
                Some("m") => data.insert(
                    spec.id,
                    vec![series(
                        2,
                        &[("job", "a")],
                        vec![
                            float_at(0, 1.0),
                            float_at(60_000, 1.0),
                            float_at(120_000, 1.0),
                        ],
                    )],
                ),
                other => panic!("unexpected selector {other:?}"),
            }
        }
        let (_, annotations) = super::evaluate(&planned, &data).unwrap();
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: ratio value should be between -1 and 1, got 1.3, capping to 1"
                    .to_string()
            ],
            "exactly one warning, citing the horizon max"
        );
        assert!(infos.is_empty(), "{infos:?}");
    }

    /// Two-sided variant: steps spanning 1.2 and −1.3 yield exactly the
    /// two extrema messages (`Max() > 1.0` and `Min() < -1.0` each fire
    /// once — engine.go:1655-1660 at the pin).
    #[test]
    fn limit_ratio_two_sided_varying_param_warns_once_per_extrema_side() {
        let expr = crate::parser::parse("limit_ratio(scalar(r), m)").unwrap();
        let planned = plan(&expr, experimental(params(0, 120_000, 60_000))).unwrap();
        let mut data = SeriesData::new();
        for spec in &planned.selectors {
            match spec.metric_name.as_deref() {
                Some("r") => data.insert(
                    spec.id,
                    vec![series(
                        1,
                        &[],
                        vec![
                            float_at(0, 1.2),
                            float_at(60_000, -1.3),
                            float_at(120_000, 0.5),
                        ],
                    )],
                ),
                Some("m") => data.insert(
                    spec.id,
                    vec![series(
                        2,
                        &[("job", "a")],
                        vec![
                            float_at(0, 1.0),
                            float_at(60_000, 1.0),
                            float_at(120_000, 1.0),
                        ],
                    )],
                ),
                other => panic!("unexpected selector {other:?}"),
            }
        }
        let (_, annotations) = super::evaluate(&planned, &data).unwrap();
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: ratio value should be between -1 and 1, got 1.2, capping to 1"
                    .to_string(),
                "PromQL warning: ratio value should be between -1 and 1, got -1.3, capping to -1"
                    .to_string(),
            ],
            "one warning per extrema side"
        );
        assert!(infos.is_empty(), "{infos:?}");
    }

    // --- issue #130 Δ1+Δ3: info() histogram info-sample rejection ---

    /// 4b′(ii): a non-empty base joined against an info-side series whose
    /// resolved sample is a native histogram is upstream's pinned error
    /// (info.go:383-385; info.test:191's `expect fail`).
    #[test]
    fn info_with_a_histogram_info_sample_over_a_non_empty_base_errors() {
        let expr = crate::parser::parse("info(m)").unwrap();
        let planned = plan(&expr, experimental(params(0, 0, 0))).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            planned.selectors[0].id,
            vec![series(
                1,
                &[("instance", "a"), ("job", "1")],
                vec![float_at(0, 0.0)],
            )],
        );
        data.insert(
            planned.selectors[1].id,
            vec![series(
                2,
                &[("instance", "a"), ("job", "1"), ("data", "x")],
                vec![Sample::hist(0, single_histogram().to_float())],
            )],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(err.to_string(), "info sample should be float");
    }

    /// 4b′(i): an EMPTY base step short-circuits BEFORE any info-side
    /// sample is inspected (info.go:371-373 — `combineWithInfoVector`'s
    /// first statement), so a histogram info sample resolving only at
    /// the empty step never errors. Step 0: base resolves, the info
    /// histogram does not (its sample is at 400s). Step 400s: base is
    /// past its 5m lookback (empty), the histogram resolves — and must
    /// be short-circuited past, not type-checked.
    #[test]
    fn info_with_an_empty_base_step_ignores_a_histogram_info_sample_at_that_step() {
        let expr = crate::parser::parse("info(m)").unwrap();
        let planned = plan(&expr, experimental(params(0, 400_000, 400_000))).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            planned.selectors[0].id,
            vec![series(
                1,
                &[("instance", "a"), ("job", "1")],
                vec![float_at(0, 7.0)],
            )],
        );
        data.insert(
            planned.selectors[1].id,
            vec![series(
                2,
                &[("instance", "a"), ("job", "1"), ("data", "x")],
                vec![Sample::hist(400_000, single_histogram().to_float())],
            )],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        match value {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1, "only the step-0 base point survives");
                assert_eq!(matrix[0].points.len(), 1);
                assert_eq!(matrix[0].points[0].t_ms, 0);
                assert_eq!(matrix[0].points[0].v, 7.0);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
        assert!(annotations.is_empty());
    }

    /// 4b′(iv): the float info path is unaffected — an ordinary
    /// `target_info` float sample still enriches, no error, no
    /// annotations.
    #[test]
    fn info_float_path_still_enriches_after_the_histogram_guard() {
        let expr = crate::parser::parse("info(m)").unwrap();
        let planned = plan(&expr, experimental(params(0, 0, 0))).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            planned.selectors[0].id,
            vec![series(
                1,
                &[("instance", "a"), ("job", "1")],
                vec![float_at(0, 3.0)],
            )],
        );
        data.insert(
            planned.selectors[1].id,
            vec![series(
                2,
                &[("instance", "a"), ("job", "1"), ("data", "x")],
                vec![float_at(0, 1.0)],
            )],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        match value {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].v, 3.0);
                assert_eq!(v[0].labels.get("data"), Some("x"), "enriched");
            }
            other => panic!("expected Vector, got {other:?}"),
        }
        assert!(annotations.is_empty());
    }

    /// Issue #69 (M6-06): `count_values` end-to-end through its dedicated
    /// plan variant, incl. the `__name__` destination writing the
    /// metric-name channel.
    #[test]
    fn evaluates_count_values_end_to_end() {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("i", "0")], vec![float_at(0, 6.0)]),
                series(2, &[("i", "1")], vec![float_at(0, 6.0)]),
                series(3, &[("i", "2")], vec![float_at(0, 7.0)]),
            ],
        );
        let expr = crate::parser::parse(r#"count_values("version", m)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                assert_eq!(vector.len(), 2);
                assert_eq!(vector[0].labels.get("version"), Some("6"));
                assert_eq!(vector[0].v, 2.0);
                assert_eq!(vector[1].labels.get("version"), Some("7"));
                assert_eq!(vector[1].v, 1.0);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
        let expr = crate::parser::parse(r#"count_values("__name__", m)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                assert_eq!(vector.len(), 2);
                assert!(vector.iter().all(|s| s.labels.is_empty()));
                let names: Vec<Option<&str>> =
                    vector.iter().map(|s| s.metric_name.as_deref()).collect();
                assert!(
                    names.contains(&Some("6")) && names.contains(&Some("7")),
                    "{vector:?}"
                );
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_vector_scalar_arithmetic() {
        let expr = crate::parser::parse("up * 2").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(0, 3.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => assert_eq!(v[0].v, 6.0),
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_vector_vector_arithmetic_with_on_matching() {
        let expr = crate::parser::parse("foo + on(job) bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 2.0)])]);
        data.insert(1, vec![series(2, &[("job", "a")], vec![float_at(0, 3.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => assert_eq!(v[0].v, 5.0),
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn evaluates_a_scalar_literal_expression() {
        let expr = crate::parser::parse("1 + 1").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let data = SeriesData::new();
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Scalar(v) => assert_eq!(v, 2.0),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    /// Issue #129: a trim operator (`</`/`>/`) between two scalars —
    /// upstream `scalarBinop` panics `operator %q not allowed for Scalar
    /// operations` (`engine.go:3434`), surfaced as a query error;
    /// `binop::scalar_scalar` has no answer for it.
    #[test]
    fn trim_operator_between_two_scalars_is_a_scalar_op_error() {
        for (query, want_op) in [("1 </ 2", "</"), ("1 >/ 2", ">/")] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let data = SeriesData::new();
            let err = evaluate(&planned, &data).unwrap_err();
            assert_eq!(err, PromqlError::ScalarOp { op: want_op }, "{query}");
        }
    }

    #[test]
    fn evaluates_histogram_quantile() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 1.0)]),
                series(2, &[("le", "0.2")], vec![float_at(0, 2.0)]),
                series(3, &[("le", "0.5")], vec![float_at(0, 5.0)]),
                series(4, &[("le", "1")], vec![float_at(0, 10.0)]),
                series(5, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert!((v[0].v - 0.5).abs() < 1e-9, "got {}", v[0].v);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// M7-A5b-i: the classic-`le` path reports upstream's
    /// forced-monotonicity info (`funcHistogramQuantile`,
    /// `functions.go:2111-2117`) when a genuine cumulative-count decrease
    /// was clamped — and stays silent for a monotone input.
    #[test]
    fn classic_histogram_quantile_forced_monotonicity_fires_the_info_once() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        // Cumulative counts 5 -> 3 (a real decrease) -> 10: forced.
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 5.0)]),
                series(2, &[("le", "0.5")], vec![float_at(0, 3.0)]),
                series(3, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(matches!(value, QueryValue::Vector(v) if v.len() == 1));
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert!(warnings.is_empty(), "no warning expected: {warnings:?}");
        assert_eq!(infos.len(), 1, "exactly one forced-monotonicity info");
        assert!(
            infos[0].contains("needed to be fixed for monotonicity")
                && infos[0].contains("for metric name \"x_bucket\""),
            "got {infos:?}"
        );

        // Monotone counterpart: NO annotation (float behavior unchanged).
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 3.0)]),
                series(2, &[("le", "0.5")], vec![float_at(0, 5.0)]),
                series(3, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (_, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(
            annotations.is_empty(),
            "monotone classic input adds no annotation"
        );
    }

    /// `#124` round-2 blocker B: a RANGE query that forces monotonicity at
    /// every step emits ONE merged info — not one per step — with the
    /// pin's widened detail (`over N samples from <minTs> to <maxTs>`),
    /// matching upstream's per-step `warnings.Merge(ws)` in `rangeEval`
    /// (`engine.go:1523-1525`) running `histogramQuantileForcedMonotonicityErr
    /// .Merge` on the base-message key collision.
    #[test]
    fn range_query_merges_forced_monotonicity_infos_across_steps_into_one_widened_info() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        // 3 steps: t = 0, 60s, 120s; the same forced decrease (5 -> 3,
        // clamped at le=0.5, diff 2) is visible at every step via the
        // staleness lookback.
        let planned = plan(&expr, params(0, 120_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 5.0)]),
                series(2, &[("le", "0.5")], vec![float_at(0, 3.0)]),
                series(3, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(matches!(value, QueryValue::Matrix(_)));
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert!(warnings.is_empty(), "no warning expected: {warnings:?}");
        assert_eq!(
            infos,
            vec![
                "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name \"x_bucket\", from buckets 0.5 to 0.5, with a max diff of 2, over 3 samples from 1970-01-01T00:00:00Z to 1970-01-01T00:02:00Z".to_string()
            ],
            "exactly one info, merged across the 3 steps"
        );
    }

    // -----------------------------------------------------------------
    // Issue #128: byte-exact HTTP-wire position suffixes, end to end
    // (parse → plan → eval → `as_strings(query, …)`), one pinned case
    // per mapping-table family. Every expected string is the FULL wire
    // line; offsets are hand-derived byte positions (upstream
    // `Annotations.AsStrings(query, 10, 10)` →
    // `PositionRange.StartPosInput`, pin `40af9c2`).
    // -----------------------------------------------------------------

    /// The suffix-rendering helper for the family tests below: evaluate
    /// and render exactly like the HTTP handler does.
    fn wire_strings(
        query: &str,
        planned: &QueryPlan,
        data: &SeriesData,
    ) -> (Vec<String>, Vec<String>) {
        let (_, annotations) = super::evaluate(planned, data).expect("query evaluates");
        annotations.as_strings(query, 10, 10)
    }

    /// `HistogramQuantile.q_pos` (args[0], `functions.go:2084`) — the
    /// plan's worked example: `1.5` at byte 19 → `(1:20)`.
    #[test]
    fn wire_suffix_histogram_quantile_invalid_q_points_at_args0() {
        let query = "histogram_quantile(1.5, up)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let (warnings, infos) = wire_strings(query, &planned, &SeriesData::new());
        assert!(infos.is_empty());
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: quantile value should be between 0 and 1, got 1.5 (1:20)"
                    .to_string()
            ]
        );
    }

    /// Multi-line: byte offsets run across `\n`s and the column counts
    /// bytes since the LAST newline — `1.5` at byte 22, one `\n` at 19
    /// → line 2, col 22 − 19 = 3.
    #[test]
    fn wire_suffix_multi_line_query_counts_lines_and_byte_columns() {
        let query = "histogram_quantile(\n  1.5,\n  up\n)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let (warnings, _) = wire_strings(query, &planned, &SeriesData::new());
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: quantile value should be between 0 and 1, got 1.5 (2:3)"
                    .to_string()
            ]
        );
    }

    /// `HistogramQuantile.vec_pos` (args[1], `functions.go:2116`) — the
    /// forced-monotonicity info points at the VECTOR argument:
    /// `x_bucket` at byte 24 → `(1:25)`; rendered base + detail +
    /// position (the pin's order, `annotations.go:340`).
    #[test]
    fn wire_suffix_forced_monotonicity_points_at_args1() {
        let query = "histogram_quantile(0.5, x_bucket)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 5.0)]),
                series(2, &[("le", "0.5")], vec![float_at(0, 3.0)]),
                series(3, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (warnings, infos) = wire_strings(query, &planned, &data);
        assert!(warnings.is_empty(), "{warnings:?}");
        assert_eq!(
            infos,
            vec![
                "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile) for metric name \"x_bucket\", from buckets 0.5 to 0.5, with a max diff of 2, over 1 samples from 1970-01-01T00:00:00Z to 1970-01-01T00:00:00Z (1:25)".to_string()
            ]
        );
    }

    /// `Aggregate.param_pos` (`aggExpr.Param.PositionRange()`,
    /// engine.go:1669) — `1.5` at byte 9 → `(1:10)`.
    #[test]
    fn wire_suffix_agg_quantile_param_points_at_the_param() {
        let query = "quantile(1.5, up)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let (warnings, _) = wire_strings(query, &planned, &SeriesData::new());
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: quantile value should be between 0 and 1, got 1.5 (1:10)"
                    .to_string()
            ]
        );
    }

    /// `Aggregate.expr_pos` (`e.Expr.PositionRange()`, engine.go:3652) —
    /// the ignored-histogram info points at the INNER expression: `up`
    /// at byte 4 → `(1:5)`.
    #[test]
    fn wire_suffix_agg_inner_ignored_histogram_points_at_the_inner_expr() {
        let query = "min(up)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![Sample::hist(0, single_histogram().to_float())],
            )],
        );
        let (_, infos) = wire_strings(query, &planned, &data);
        assert_eq!(
            infos,
            vec!["PromQL info: ignored histogram in min aggregation (1:5)".to_string()]
        );
    }

    /// `Aggregate.self_pos` (`e.PosRange`, engine.go:4036) — topk's
    /// ignored-histogram info points at the WHOLE aggregate expression:
    /// byte 0 → `(1:1)`.
    #[test]
    fn wire_suffix_topk_ignored_histogram_points_at_the_whole_aggregate() {
        let query = "topk(1, up)";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![Sample::hist(0, single_histogram().to_float())],
            )],
        );
        let (_, infos) = wire_strings(query, &planned, &data);
        assert_eq!(
            infos,
            vec!["PromQL info: ignored histogram in topk aggregation (1:1)".to_string()]
        );
    }

    /// `Binary.pos_start` (`e.PositionRange()` ≡ the LHS start,
    /// engine.go:3512) — byte 0 → `(1:1)`.
    #[test]
    fn wire_suffix_binop_incompatible_types_points_at_the_expression() {
        let query = "m + n";
        let planned = plan(&crate::parser::parse(query).unwrap(), params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![Sample::hist(0, single_histogram().to_float())],
            )],
        );
        data.insert(1, vec![series(2, &[("job", "a")], vec![float_at(0, 1.0)])]);
        let (_, infos) = wire_strings(query, &planned, &data);
        assert_eq!(
            infos,
            vec![
                "PromQL info: incompatible sample types encountered for binary operator \"+\": histogram + float (1:1)"
                    .to_string()
            ]
        );
    }

    /// `Sort.call_pos` (`e.PositionRange()` of the Call, engine.go:2167)
    /// — a range-shaped `sort` warns at the call: byte 0 → `(1:1)`.
    #[test]
    fn wire_suffix_sort_in_range_query_points_at_the_call() {
        let query = "sort(up)";
        let planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(0, 60_000, 60_000),
        )
        .unwrap();
        let (warnings, _) = wire_strings(query, &planned, &SeriesData::new());
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: sort is ineffective for range queries since results are always ordered by labels (1:1)"
                    .to_string()
            ]
        );
    }

    /// `RangeFn.arg0_start` (`args[0].PositionRange()`,
    /// functions.go:486) — the mixed-floats warning points at the range
    /// argument: `m[1m]` at byte 5 → `(1:6)`.
    #[test]
    fn wire_suffix_rate_mixed_floats_points_at_args0() {
        let query = "rate(m[1m])";
        let planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(60_000, 60_000, 0),
        )
        .unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("job", "a")],
                vec![
                    float_at(10_000, 1.0),
                    Sample::hist(30_000, single_histogram().to_float()),
                ],
            )],
        );
        let (warnings, _) = wire_strings(query, &planned, &data);
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: encountered a mix of histograms and floats for metric name \"m\" (1:6)"
                    .to_string()
            ]
        );
    }

    /// `OverTimeParam.arg0_start` — uniformly the FIRST call argument
    /// (`args[0].PositionRange()`, functions.go:1590): for
    /// `quantile_over_time` that is φ, at byte 19 → `(1:20)`.
    #[test]
    fn wire_suffix_quantile_over_time_invalid_phi_points_at_args0() {
        let query = "quantile_over_time(1.5, m[1m])";
        let planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(60_000, 60_000, 0),
        )
        .unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("job", "a")],
                vec![float_at(10_000, 1.0), float_at(30_000, 2.0)],
            )],
        );
        let (warnings, _) = wire_strings(query, &planned, &data);
        assert_eq!(
            warnings,
            vec![
                "PromQL warning: quantile value should be between 0 and 1, got 1.5 (1:20)"
                    .to_string()
            ]
        );
    }

    /// `OverTime.arg0_start` (`args[0].PositionRange()`,
    /// functions.go:1504-1526) — a drop-set function's mixed-window info
    /// points at the range argument: `m[1m]` at byte 14 → `(1:15)`.
    #[test]
    fn wire_suffix_min_over_time_mixed_window_points_at_args0() {
        let query = "min_over_time(m[1m])";
        let planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(60_000, 60_000, 0),
        )
        .unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("job", "a")],
                vec![
                    float_at(10_000, 1.0),
                    Sample::hist(30_000, single_histogram().to_float()),
                ],
            )],
        );
        let (_, infos) = wire_strings(query, &planned, &data);
        assert_eq!(
            infos,
            vec![
                "PromQL info: ignored histograms in a range containing both floats and histograms for metric name \"m\" (1:15)"
                    .to_string()
            ]
        );
    }

    /// M7-A5b-i: the `resetHistograms` conflict filter — one identity
    /// carrying BOTH classic `le` buckets and a native histogram at the
    /// same timestamp evaluates NEITHER and warns
    /// (`MixedClassicNativeHistogramsWarning`, `engine.go:1354-1371`);
    /// an unconflicted identity in the same vector still evaluates.
    #[test]
    fn mixed_classic_native_conflict_drops_both_sides_and_warns() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, m)"#).unwrap();
        let planned = plan(&expr, params(1_000, 1_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                // job=a: classic buckets AND a native histogram — conflict.
                series(1, &[("job", "a"), ("le", "1")], vec![float_at(900, 5.0)]),
                series(
                    2,
                    &[("job", "a"), ("le", "+Inf")],
                    vec![float_at(900, 10.0)],
                ),
                series(
                    3,
                    &[("job", "a")],
                    vec![Sample::hist(900, single_histogram().to_float())],
                ),
                // job=b: clean classic identity — evaluates normally.
                series(4, &[("job", "b"), ("le", "1")], vec![float_at(900, 5.0)]),
                series(
                    5,
                    &[("job", "b"), ("le", "+Inf")],
                    vec![float_at(900, 10.0)],
                ),
            ],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        match value {
            QueryValue::Vector(vector) => {
                assert_eq!(
                    vector.len(),
                    1,
                    "only the unconflicted identity evaluates: {vector:?}"
                );
                assert_eq!(vector[0].labels.get("job"), Some("b"));
            }
            other => panic!("expected Vector, got {other:?}"),
        }
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert!(infos.is_empty(), "no info expected: {infos:?}");
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].contains("mix of classic and native histograms"),
            "got {warnings:?}"
        );
    }

    /// `#124` review finding 4: a classic bucket with a malformed
    /// (unparsable) `le` label is SKIPPED — not a 422 — and warns
    /// `bad_bucket_label_warning`; the rest of the group still evaluates.
    /// Matches pinned `resetHistograms` (`engine.go:1331-1341`).
    #[test]
    fn histogram_quantile_skips_a_malformed_le_bucket_and_warns_instead_of_erroring() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 1.0)]),
                // Malformed `le` — must be skipped, not a hard error.
                series(2, &[("le", "notanumber")], vec![float_at(0, 2.0)]),
                series(3, &[("le", "1")], vec![float_at(0, 10.0)]),
                series(4, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(
            matches!(value, QueryValue::Vector(v) if v.len() == 1),
            "the query succeeds despite the malformed bucket"
        );
        let (warnings, infos) = annotations.as_strings("", 0, 0);
        assert!(infos.is_empty(), "no info expected: {infos:?}");
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].contains("bucket label \"le\" is missing or has a malformed value")
                && warnings[0].contains("\"notanumber\""),
            "got {warnings:?}"
        );
    }

    /// A MISSING `le` label (empty raw value, matching upstream's
    /// `labels.Get` not-found convention) is likewise skipped + warned.
    #[test]
    fn histogram_quantile_skips_a_bucket_missing_the_le_label_and_warns() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.1")], vec![float_at(0, 1.0)]),
                // No `le` label at all.
                series(2, &[("job", "a")], vec![float_at(0, 2.0)]),
                series(3, &[("le", "+Inf")], vec![float_at(0, 10.0)]),
            ],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        assert!(matches!(value, QueryValue::Vector(v) if v.len() == 1));
        let (warnings, _) = annotations.as_strings("", 0, 0);
        assert_eq!(warnings.len(), 1);
        assert!(
            warnings[0].contains("is missing or has a malformed value of \"\""),
            "got {warnings:?}"
        );
    }

    // --- issue #153: histogram_quantiles (experimental multi-quantile) ---

    /// AC6: the `FormatOpenMetricsFloat` port (`labels/float.go:35-60`) —
    /// exactly the pinned vector. `-0.0 → "0.0"` is the load-bearing
    /// hardcode-first case (Go `-0.0 == 0` is true; the `%g` fallback
    /// would render `"-0.0"`).
    #[test]
    fn format_open_metrics_float_matches_the_pinned_vector() {
        for (input, want) in [
            (1.0, "1.0"),
            (0.0, "0.0"),
            (-0.0, "0.0"),
            (-1.0, "-1.0"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "+Inf"),
            (f64::NEG_INFINITY, "-Inf"),
            (0.5, "0.5"),
            (0.81, "0.81"),
            (100.0, "100.0"),
            (1e21, "1e+21"),
            (1e-7, "1e-07"),
        ] {
            assert_eq!(format_open_metrics_float(input), want, "input {input:?}");
        }
    }

    /// AC7 (emission half): a two-quantile call over a native histogram
    /// emits one sample per input × quantile — quantile-outer order, the
    /// label set to the formatted value, the metric name dropped, and the
    /// per-quantile value equal to the singular primitive's (row 65's
    /// median witness).
    #[test]
    fn histogram_quantiles_emits_one_sample_per_input_and_quantile() {
        let params_exp = PlanParams {
            experimental_functions: true,
            ..params(60_000, 60_000, 0)
        };
        let expr = crate::parser::parse(r#"histogram_quantiles(m, "q", 0.5, 0.9)"#).unwrap();
        let planned = plan(&expr, params_exp).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("job", "a")],
                vec![Sample::hist(60_000, single_histogram().to_float())],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(
            vector.len(),
            2,
            "one sample per input × quantile: {vector:?}"
        );
        assert_eq!(vector[0].labels.get("q"), Some("0.5"));
        assert_eq!(vector[1].labels.get("q"), Some("0.9"));
        for sample in &vector {
            assert_eq!(sample.labels.get("job"), Some("a"));
            assert_eq!(sample.metric_name, None, "name dropped");
        }
        // The shared native primitive: `single_histogram`'s median is
        // √2 — exponential interpolation's midpoint of 1 < x <= 2
        // (`native_histograms.test:65`).
        assert!(
            (vector[0].v - std::f64::consts::SQRT_2).abs() < 1e-12,
            "got {}",
            vector[0].v
        );
    }

    /// AC7 (overwrite half): an EXISTING label under the quantile name is
    /// overwritten, never duplicated (upstream `labels.Builder.Set`).
    #[test]
    fn histogram_quantiles_overwrites_an_existing_quantile_label() {
        let params_exp = PlanParams {
            experimental_functions: true,
            ..params(60_000, 60_000, 0)
        };
        let expr = crate::parser::parse(r#"histogram_quantiles(m, "q", 0.5)"#).unwrap();
        let planned = plan(&expr, params_exp).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("q", "stale-value")],
                vec![Sample::hist(60_000, single_histogram().to_float())],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(
            vector[0].labels.get("q"),
            Some("0.5"),
            "overwritten, {vector:?}"
        );
        assert_eq!(
            vector[0].labels.0.iter().filter(|(k, _)| k == "q").count(),
            1,
            "no duplicate entry"
        );
    }

    /// `label == "__name__"` routes to the metric-name channel (the
    /// `count_values` precedent — `Labels` never carries the name), and
    /// `drop_name: true` still removes it from the output, matching the
    /// pin's Set-then-DropName net effect.
    #[test]
    fn histogram_quantiles_routes_a_dunder_name_label_to_the_name_channel() {
        let params_exp = PlanParams {
            experimental_functions: true,
            ..params(60_000, 60_000, 0)
        };
        let expr = crate::parser::parse(r#"histogram_quantiles(m, "__name__", 0.5)"#).unwrap();
        let planned = plan(&expr, params_exp).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("job", "a")],
                vec![Sample::hist(60_000, single_histogram().to_float())],
            )],
        );
        // Must not trip `Labels::set`'s `__name__` debug_assert; the
        // written name channel is then dropped (`drop_name: true`).
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].labels.get("__name__"), None);
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(vector[0].labels.get("job"), Some("a"));
    }

    /// AC7 (validation half): each out-of-`[0,1]`/NaN quantile fires its
    /// own `invalid_quantile_warning` (`validateQuantile` per argument,
    /// `functions.go:2158`) — and every quantile still emits its samples
    /// (the pin computes regardless).
    #[test]
    fn histogram_quantiles_warns_per_invalid_quantile_value() {
        let params_exp = PlanParams {
            experimental_functions: true,
            ..params(60_000, 60_000, 0)
        };
        let expr = crate::parser::parse(r#"histogram_quantiles(m, "q", 1.5, -0.5, 0.5)"#).unwrap();
        let planned = plan(&expr, params_exp).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[],
                vec![Sample::hist(60_000, single_histogram().to_float())],
            )],
        );
        let (value, annotations) = super::evaluate(&planned, &data).unwrap();
        let QueryValue::Vector(vector) = value else {
            panic!("expected Vector");
        };
        assert_eq!(vector.len(), 3, "invalid quantiles still emit: {vector:?}");
        // Quantile-outer emission order (argument source order).
        let qs: Vec<_> = vector.iter().map(|s| s.labels.get("q").unwrap()).collect();
        assert_eq!(qs, vec!["1.5", "-0.5", "0.5"]);
        let (warnings, _) = annotations.as_strings("", 0, 0);
        assert_eq!(
            warnings.len(),
            2,
            "one warn per offending value: {warnings:?}"
        );
        assert!(
            warnings.iter().any(|w| w.contains("1.5"))
                && warnings.iter().any(|w| w.contains("-0.5")),
            "got {warnings:?}"
        );
    }

    #[test]
    fn evaluates_a_range_query_into_a_matrix() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(0, 120_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    float_at(0, 1.0),
                    float_at(60_000, 2.0),
                    float_at(120_000, 3.0),
                ],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert_eq!(m[0].points, vec![(0, 1.0), (60_000, 2.0), (120_000, 3.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Issue #40 (architect adjudication's semantics guard): a range
    /// `count(...)` must evaluate **per step** with the real 5-minute
    /// staleness lookback — a series that starts mid-window changes the
    /// count from that step onward, never a constant repeated across every
    /// step. This is exactly the case the label-cache-only fast path
    /// cannot see (the cache only knows "active somewhere in an hour-long
    /// bucket", not "had a sample within 5 minutes of *this* step"), which
    /// is why #40 gates that fast path to instant queries only
    /// (`pulsus-read`'s `MetricsEngine::query_inner`) and routes every
    /// range `count`/`group` through this ordinary per-step evaluate path
    /// instead.
    #[test]
    fn a_range_count_with_a_mid_window_series_start_has_non_constant_per_step_counts() {
        let expr = crate::parser::parse("count(up)").unwrap();
        // 3 steps, spaced exactly one lookback (5m) apart: t=0, t=300_000,
        // t=600_000.
        let planned = plan(&expr, params(0, 600_000, 300_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                // Series A: present at every step.
                series(
                    1,
                    &[("job", "a")],
                    vec![
                        float_at(0, 1.0),
                        float_at(300_000, 1.0),
                        float_at(600_000, 1.0),
                    ],
                ),
                // Series B: first sample lands mid-window (t=300_000) — at
                // t=0 its lookback window `(-300_000, 0]` has no sample of
                // B in it, so it is correctly absent from that step alone.
                series(
                    2,
                    &[("job", "b")],
                    vec![float_at(300_000, 1.0), float_at(600_000, 1.0)],
                ),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1, "count(...) with no grouping is one series");
                assert_eq!(
                    matrix[0].points,
                    vec![(0, 1.0), (300_000, 2.0), (600_000, 2.0)],
                    "count must be 1 before series B starts and 2 from its first sample onward \
                     — never a constant 2 repeated across every step"
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    #[test]
    fn offset_shifts_the_effective_lookup_time() {
        let expr = crate::parser::parse("up offset 1m").unwrap();
        let planned = plan(&expr, params(120_000, 120_000, 0)).unwrap();
        let mut data = SeriesData::new();
        // Sample lives at t=60_000; querying "up offset 1m" at t=120_000
        // should look up t=60_000 effectively.
        data.insert(0, vec![series(1, &[], vec![float_at(60_000, 9.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                assert_eq!(vector.len(), 1);
                assert_eq!(vector[0].v, 9.0);
                // The reported timestamp is the query's own step time, not
                // the sample's own timestamp.
                assert_eq!(vector[0].t_ms, 120_000);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    // --- issue #37: `__name__` keep/drop rule per construct class ---
    //
    // Verified against real captured `prom/prometheus:v3.13.0` responses
    // (`crates/pulsus-server/tests/fixtures/prom_api/PROVENANCE.md`'s
    // "`__name__` keep/drop rule per construct class" table) — every case
    // below cites the construct class that table pins.

    fn instant_vector(value: QueryValue) -> Vec<InstantSample> {
        match value {
            QueryValue::Vector(v) => v,
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// Bare selector: KEEP (`query.name_selector_keeps_get.json`).
    #[test]
    fn bare_selector_keeps_metric_name() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name.as_deref(), Some("up"));
    }

    /// A selector's `metric_name` propagates into a range query's
    /// `RangeSeries` too (constant across every step of the same series).
    #[test]
    fn bare_selector_range_query_keeps_metric_name() {
        let expr = crate::parser::parse("up").unwrap();
        let planned = plan(&expr, params(0, 60_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![float_at(0, 1.0), float_at(60_000, 2.0)],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert_eq!(m[0].metric_name.as_deref(), Some("up"));
                assert_eq!(m[0].points.len(), 2);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Aggregation: DROP (`query.name_aggregation_drops_get.json`).
    #[test]
    fn aggregation_drops_metric_name() {
        let expr = crate::parser::parse("sum(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(0, 1.0)]),
                series(2, &[("job", "b")], vec![float_at(0, 2.0)]),
            ],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
    }

    /// `rate`/`increase`/`delta`/`irate`: DROP
    /// (`query.name_rate_drops_get.json`).
    #[test]
    fn rate_drops_metric_name() {
        let expr = crate::parser::parse("rate(http_requests_total[1m])").unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 0.0), float_at(60_000, 60.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
    }

    /// `*_over_time`: DROP (interactively verified — see PROVENANCE.md).
    #[test]
    fn over_time_drops_metric_name() {
        let expr = crate::parser::parse("avg_over_time(up[1m])").unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 1.0), float_at(60_000, 3.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
    }

    /// `histogram_quantile`: DROP (interactively verified — see
    /// PROVENANCE.md).
    #[test]
    fn histogram_quantile_drops_metric_name() {
        let expr = crate::parser::parse(r#"histogram_quantile(0.5, x_bucket)"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("le", "0.5")], vec![float_at(0, 5.0)]),
                series(2, &[("le", "+Inf")], vec![float_at(0, 5.0)]),
            ],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
    }

    /// Vector-scalar arithmetic: DROP (interactively verified: `up * 2`).
    #[test]
    fn vector_scalar_arithmetic_drops_metric_name() {
        let expr = crate::parser::parse("up * 2").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
    }

    /// Vector-scalar comparison, filter mode (no `bool`): KEEP
    /// (interactively verified: `up > 0`).
    #[test]
    fn vector_scalar_filter_comparison_keeps_metric_name() {
        let expr = crate::parser::parse("up > 0").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name.as_deref(), Some("up"));
    }

    /// Vector-scalar comparison, `bool` mode: DROP (interactively
    /// verified: `up > bool 0`).
    #[test]
    fn vector_scalar_bool_comparison_drops_metric_name() {
        let expr = crate::parser::parse("up > bool 0").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
    }

    /// Vector-vector arithmetic: DROP (interactively verified:
    /// `up + on(job) up`, i.e. `foo + on(job) bar` here).
    #[test]
    fn vector_vector_arithmetic_drops_metric_name() {
        let expr = crate::parser::parse("foo + on(job) bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 2.0)])]);
        data.insert(1, vec![series(2, &[("job", "a")], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
    }

    // --- issue #66 (M6-03): time/date functions + scalar/vector ---

    #[test]
    fn time_evaluates_to_the_eval_time_in_seconds() {
        let expr = crate::parser::parse("time()").unwrap();
        let planned = plan(&expr, params(55_000, 55_000, 0)).unwrap();
        match evaluate(&planned, &SeriesData::new()).unwrap() {
            QueryValue::Scalar(v) => assert_eq!(v, 55.0),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    /// AC6: `time()` varies per step in a range query — the existing
    /// `t_ms` threading, no new machinery.
    #[test]
    fn time_range_query_varies_per_step() {
        let expr = crate::parser::parse("time()").unwrap();
        let planned = plan(&expr, params(0, 120_000, 60_000)).unwrap();
        match evaluate(&planned, &SeriesData::new()).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1);
                assert!(matrix[0].labels.is_empty());
                assert_eq!(
                    matrix[0].points,
                    vec![(0, 0.0), (60_000, 60.0), (120_000, 120.0)]
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    #[test]
    fn scalar_of_a_singleton_vector_is_its_value() {
        let expr = crate::parser::parse("scalar(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 42.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Scalar(v) => assert_eq!(v, 42.0),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    #[test]
    fn scalar_of_a_non_singleton_or_empty_vector_is_nan() {
        let expr = crate::parser::parse("scalar(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        // Two elements -> NaN.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(0, 1.0)]),
                series(2, &[("job", "b")], vec![float_at(0, 2.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Scalar(v) => assert!(v.is_nan(), "two elements must be NaN, got {v}"),
            other => panic!("expected Scalar, got {other:?}"),
        }
        // Zero elements -> NaN.
        match evaluate(&planned, &SeriesData::new()).unwrap() {
            QueryValue::Scalar(v) => assert!(v.is_nan(), "empty must be NaN, got {v}"),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    #[test]
    fn vector_of_a_scalar_is_a_single_empty_labelset_element() {
        let expr = crate::parser::parse("vector(3)").unwrap();
        let planned = plan(&expr, params(7_000, 7_000, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
        assert_eq!(vector.len(), 1);
        assert!(vector[0].labels.is_empty(), "vector() labels must be empty");
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(vector[0].v, 3.0);
        assert_eq!(vector[0].t_ms, 7_000);
    }

    /// AC6: `timestamp(m)` over a bare selector returns the REAL sample
    /// timestamp — instant at 90s over 1-minute samples resolves the 60s
    /// sample, so the value is 60, not 90.
    #[test]
    fn timestamp_of_a_bare_selector_returns_the_sample_time_not_the_step_time() {
        let expr = crate::parser::parse("timestamp(up)").unwrap();
        let planned = plan(&expr, params(90_000, 90_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![float_at(0, 5.0), float_at(60_000, 7.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].v, 60.0, "must be the sample time (60s), not 90s");
        assert_eq!(vector[0].metric_name, None, "timestamp() drops __name__");
        assert_eq!(
            vector[0].t_ms, 90_000,
            "the reported step time stays the query's own"
        );
    }

    /// The eval-time branch: a computed argument stamps the step time per
    /// element (contrast with the bare-selector case above).
    #[test]
    fn timestamp_of_a_computed_argument_returns_the_step_time() {
        for query in [
            "timestamp(abs(up))",
            "timestamp(up + 0)",
            "timestamp(timestamp(up))",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(90_000, 90_000, 0)).unwrap();
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![series(
                    1,
                    &[("job", "a")],
                    vec![float_at(0, 5.0), float_at(60_000, 7.0)],
                )],
            );
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert_eq!(vector.len(), 1, "{query}");
            assert_eq!(
                vector[0].v, 90.0,
                "{query}: computed args carry the eval step time"
            );
        }
    }

    /// `timestamp(m offset 1m)`: the base implementation returns the raw
    /// stored sample time (no offset added back) — the differential row
    /// arbitrates this against real Prometheus (#66 adjudication).
    #[test]
    fn timestamp_with_offset_returns_the_raw_stored_sample_time() {
        let expr = crate::parser::parse("timestamp(up offset 1m)").unwrap();
        let planned = plan(&expr, params(120_000, 120_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(45_000, 9.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].v, 45.0);
    }

    #[test]
    fn date_fn_reads_element_values_as_unix_seconds_and_drops_metric_name() {
        let expr = crate::parser::parse("month(ts)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("t", "epoch")], vec![float_at(0, 0.0)]),
                series(2, &[("t", "nov85")], vec![float_at(0, 500_000_000.0)]),
            ],
        );
        let mut vector = instant_vector(evaluate(&planned, &data).unwrap());
        vector.sort_by(|a, b| a.labels.cmp(&b.labels));
        assert_eq!(vector.len(), 2);
        assert_eq!(vector[0].v, 1.0); // epoch -> January
        assert_eq!(vector[1].v, 11.0); // 500000000 -> November 1985
        assert!(vector.iter().all(|s| s.metric_name.is_none()));
    }

    /// Plan v2 Δ1: NaN/±Inf/out-of-range date inputs yield NaN result
    /// elements (kept, labels minus `__name__`) — our documented, total
    /// behavior — while finite siblings compute normally.
    #[test]
    fn date_fn_maps_nan_and_inf_inputs_to_nan_elements() {
        let expr = crate::parser::parse("year(ts)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("t", "nan")], vec![float_at(0, f64::NAN)]),
                series(2, &[("t", "inf")], vec![float_at(0, f64::INFINITY)]),
                series(3, &[("t", "ninf")], vec![float_at(0, f64::NEG_INFINITY)]),
                series(4, &[("t", "big")], vec![float_at(0, 1e19)]),
                series(5, &[("t", "fin")], vec![float_at(0, 500_000_000.0)]),
            ],
        );
        let mut vector = instant_vector(evaluate(&planned, &data).unwrap());
        vector.sort_by(|a, b| a.labels.cmp(&b.labels));
        let by_t: Vec<(&str, f64)> = vector
            .iter()
            .map(|s| (s.labels.get("t").unwrap(), s.v))
            .collect();
        assert_eq!(vector.len(), 5, "every element is kept");
        for (tag, val) in &by_t {
            match *tag {
                "fin" => assert_eq!(*val, 1985.0),
                _ => assert!(val.is_nan(), "{tag} must yield NaN, got {val}"),
            }
        }
    }

    #[test]
    fn no_argument_date_fn_uses_the_eval_time_with_an_empty_labelset() {
        // 4000s = 1970-01-01 01:06:40 UTC.
        let expr = crate::parser::parse("hour()").unwrap();
        let planned = plan(&expr, params(4_000_000, 4_000_000, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
        assert_eq!(vector.len(), 1);
        assert!(vector[0].labels.is_empty());
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(vector[0].v, 1.0);
    }

    // --- issue #67 (M6-04): range-vector function completion ---

    fn experimental(plan_params: PlanParams) -> PlanParams {
        PlanParams {
            experimental_functions: true,
            ..plan_params
        }
    }

    /// The new `*_over_time`/counter/regression fns **compute** — DROP
    /// (#37 rule), with the two upstream-pinned exceptions asserted in
    /// the next test.
    #[test]
    fn m6_04_computed_range_fns_drop_metric_name() {
        for query in [
            "stddev_over_time(up[1m])",
            "changes(up[1m])",
            "deriv(up[1m])",
            "quantile_over_time(0.5, up[1m])",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![series(
                    1,
                    &[],
                    vec![float_at(1, 1.0), float_at(60_000, 3.0)],
                )],
            );
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert_eq!(vector.len(), 1, "{query}");
            assert_eq!(vector[0].metric_name, None, "{query}");
        }
    }

    /// Issue #67: `last_over_time`/`first_over_time` KEEP `__name__` —
    /// upstream engine.go treats them like a time-shifted selector
    /// ("acts like offset; thus, it should keep the metric name"), pinned
    /// by the vendored `name_label_dropping.test:42-48`. This deviates
    /// from the plan's blanket drop-all-18 note deliberately: the #67
    /// `last_over_time` differential row compares full label sets against
    /// real Prometheus and would fail otherwise.
    #[test]
    fn last_and_first_over_time_keep_metric_name() {
        for (query, want) in [
            ("last_over_time(up[1m])", 3.0),
            ("first_over_time(up[1m])", 1.0),
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, experimental(params(60_000, 60_000, 0))).unwrap();
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![series(
                    1,
                    &[],
                    vec![float_at(1, 1.0), float_at(60_000, 3.0)],
                )],
            );
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert_eq!(vector.len(), 1, "{query}");
            assert_eq!(vector[0].metric_name.as_deref(), Some("up"), "{query}");
            assert_eq!(vector[0].v, want, "{query}");
        }
    }

    /// `predict_linear` end-to-end: the intercept anchors at the step
    /// time (samples at 1s/2s, step at 2s -> 23; see the functions.rs
    /// golden for the convention contrast).
    #[test]
    fn evaluates_predict_linear_at_the_step_time() {
        let expr = crate::parser::parse("predict_linear(up[1m], 10)").unwrap();
        let planned = plan(&expr, params(2_000, 2_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1_000, 1.0), float_at(2_000, 3.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].v, 23.0);
        assert_eq!(vector[0].metric_name, None);
    }

    /// An out-of-range smoothing factor surfaces as
    /// `PromqlError::InvalidParameter` through `evaluate` (never a wrong
    /// value, never a panic).
    #[test]
    fn double_exponential_smoothing_invalid_factor_errors_through_evaluate() {
        let expr = crate::parser::parse("double_exponential_smoothing(up[1m], 2, 0.5)").unwrap();
        let planned = plan(&expr, experimental(params(60_000, 60_000, 0))).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 1.0), float_at(60_000, 3.0)],
            )],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert!(
            matches!(err, PromqlError::InvalidParameter { .. }),
            "got {err:?}"
        );
    }

    /// #67 code review finding 2, pinned to real prom/prometheus:v3.13.0
    /// behavior (empirical: HTTP 200 + empty result in both shapes): an
    /// invalid smoothing/trend factor over a selection with **no windowed
    /// samples** — zero matched series, or matched series whose windows
    /// are empty at the step — succeeds with an empty vector, because the
    /// engine never invokes the function (and therefore never validates)
    /// for an empty selection. Only a selection with data errors (the
    /// test above).
    #[test]
    fn double_exponential_smoothing_invalid_factor_over_an_empty_selection_is_empty_not_error() {
        for (query, bad) in [
            ("double_exponential_smoothing(up[1m], 2, 0.5)", "sf"),
            ("double_exponential_smoothing(up[1m], 0.5, 2)", "tf"),
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, experimental(params(60_000, 60_000, 0))).unwrap();
            // Zero matched series.
            let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
            assert!(
                vector.is_empty(),
                "{query} ({bad}) zero-series: got {vector:?}"
            );
            // A matched series whose window is empty at the step (its
            // only sample lies far outside the 1m range window).
            let mut data = SeriesData::new();
            data.insert(0, vec![series(1, &[], vec![float_at(10_000_000, 1.0)])]);
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert!(
                vector.is_empty(),
                "{query} ({bad}) empty-window: got {vector:?}"
            );
        }
    }

    /// `absent_over_time`: present window -> empty vector; absent window
    /// (or zero matched series) -> one synthetic series, value 1, labels
    /// from the equality matchers.
    #[test]
    fn absent_over_time_emits_one_series_only_when_every_window_is_empty() {
        let expr = crate::parser::parse(r#"absent_over_time(up{job="api"}[1m])"#).unwrap();
        // Present at 60s.
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("job", "api")], vec![float_at(30_000, 1.0)])],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert!(
            vector.is_empty(),
            "present window must be empty, got {vector:?}"
        );
        // Absent at 10 minutes (sample far outside the window).
        let planned = plan(&expr, params(600_000, 600_000, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].v, 1.0);
        assert_eq!(
            vector[0].metric_name, None,
            "absent labels never carry __name__"
        );
        assert_eq!(
            vector[0].labels,
            Labels::new(vec![("job".to_string(), "api".to_string())])
        );
        // Zero matched series behaves identically to empty windows.
        let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].v, 1.0);
    }

    /// The `createLabelsForAbsentFunction` has/delete rule (#67 Δ3):
    /// a label targeted by a duplicate equality matcher, or by an
    /// equality-then-regex pair, is dropped entirely; a regex-then-
    /// equality pair keeps the (first-seen-equality) value — order
    /// matters exactly as upstream; negations/regexes alone contribute
    /// nothing.
    #[test]
    fn absent_over_time_label_synthesis_ports_the_has_delete_rule() {
        for (query, want) in [
            // Duplicate equality -> dropped.
            (
                r#"absent_over_time(up{a="1",a="2"}[1m])"#,
                Labels::default(),
            ),
            // Equality then regex on the same name -> dropped.
            (
                r#"absent_over_time(up{a="1",a=~"x"}[1m])"#,
                Labels::default(),
            ),
            // Regex then equality -> the later first-seen equality wins
            // (upstream's delete lands before the set).
            (
                r#"absent_over_time(up{a=~"x",a="1"}[1m])"#,
                Labels::new(vec![("a".to_string(), "1".to_string())]),
            ),
            // Mixed with an untouched second label (the upstream
            // functions.test shape).
            (
                r#"absent_over_time(up{a="1",a="2",instance="127.0.0.1"}[1m])"#,
                Labels::new(vec![("instance".to_string(), "127.0.0.1".to_string())]),
            ),
            // Pure regex/negation matchers contribute no labels.
            (
                r#"absent_over_time(up{a=~"x",b!="y"}[1m])"#,
                Labels::default(),
            ),
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(600_000, 600_000, 0)).unwrap();
            let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
            assert_eq!(vector.len(), 1, "{query}");
            assert_eq!(vector[0].labels, want, "{query}");
            assert_eq!(vector[0].v, 1.0, "{query}");
        }
    }

    /// A range query evaluates absence per step: present steps contribute
    /// nothing, absent steps contribute 1 — the synthetic series appears
    /// only from the step where the window empties.
    #[test]
    fn absent_over_time_range_query_is_per_step() {
        let expr = crate::parser::parse("absent_over_time(up[1m])").unwrap();
        // Steps at 60s, 120s, 180s; the only sample is at 50s, so the
        // 1m window is non-empty at 60s only.
        let planned = plan(&expr, params(60_000, 180_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[], vec![float_at(50_000, 1.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert!(m[0].labels.is_empty());
                assert_eq!(m[0].points, vec![(120_000, 1.0), (180_000, 1.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Vector-vector comparison, filter mode (no `bool`): KEEP the LHS's
    /// `metric_name` (interactively verified: `up > (up - 1)`).
    #[test]
    fn vector_vector_filter_comparison_keeps_the_lhs_metric_name() {
        let expr = crate::parser::parse("foo > bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 5.0)])]);
        data.insert(1, vec![series(2, &[("job", "a")], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name.as_deref(), Some("foo"));
    }

    // --- issue #65 (M6-02): elementwise math/trig + scalar functions ---

    /// Elementwise math **computes** a new value — DROP, the same class
    /// as `rate` (#37 keep/drop table). Mirrors `rate_drops_metric_name`.
    #[test]
    fn math_fn_drops_metric_name() {
        let expr = crate::parser::parse("abs(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, -3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(vector[0].v, 3.0);
    }

    #[test]
    fn clamp_applies_both_bounds_per_sample() {
        let expr = crate::parser::parse("clamp(up, -25, 75)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("l", "a")], vec![float_at(0, -50.0)]),
                series(2, &[("l", "b")], vec![float_at(0, 100.0)]),
            ],
        );
        let mut vector = instant_vector(evaluate(&planned, &data).unwrap());
        vector.sort_by(|a, b| a.labels.cmp(&b.labels));
        assert_eq!(vector[0].v, -25.0);
        assert_eq!(vector[1].v, 75.0);
    }

    /// Upstream funcClamp: `max < min` -> an **empty vector** for the
    /// step, not per-sample NaNs.
    #[test]
    fn clamp_with_max_below_min_returns_an_empty_vector() {
        let expr = crate::parser::parse("clamp(up, 5, -5)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("l", "a")], vec![float_at(0, 1.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert!(
            vector.is_empty(),
            "clamp(x, 5, -5) must be empty, got {vector:?}"
        );
    }

    /// A NaN bound never trips the `max < min` empty branch (`NaN < x` is
    /// false) — it flows through go_min/go_max to a NaN result for every
    /// sample (plan v2 Δ2).
    #[test]
    fn clamp_with_a_nan_bound_yields_nan_samples_not_an_empty_vector() {
        for query in ["clamp(up, 0, NaN)", "clamp(up, NaN, 0)"] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let mut data = SeriesData::new();
            data.insert(0, vec![series(1, &[("l", "a")], vec![float_at(0, 1.0)])]);
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert_eq!(vector.len(), 1, "{query}: NaN bound must keep the sample");
            assert!(
                vector[0].v.is_nan(),
                "{query}: expected NaN, got {}",
                vector[0].v
            );
        }
    }

    #[test]
    fn round_uses_the_planned_default_to_nearest() {
        let expr = crate::parser::parse("round(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("l", "a")], vec![float_at(0, 2.5)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].v, 3.0);
    }

    #[test]
    fn pi_evaluates_to_a_scalar() {
        let expr = crate::parser::parse("pi()").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let data = SeriesData::new();
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Scalar(v) => assert_eq!(v, std::f64::consts::PI),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    #[test]
    fn max_of_and_min_of_evaluate_with_go_semantics() {
        let experimental = PlanParams {
            experimental_functions: true,
            ..params(0, 0, 0)
        };
        for (query, want) in [("max_of(1, 2)", 2.0), ("min_of(1, 2)", 1.0)] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, experimental).unwrap();
            match evaluate(&planned, &SeriesData::new()).unwrap() {
                QueryValue::Scalar(v) => assert_eq!(v, want, "{query}"),
                other => panic!("{query}: expected Scalar, got {other:?}"),
            }
        }
        // Go's Inf-before-NaN precedence survives end-to-end.
        let expr = crate::parser::parse("max_of(Inf, NaN)").unwrap();
        let planned = plan(&expr, experimental).unwrap();
        match evaluate(&planned, &SeriesData::new()).unwrap() {
            QueryValue::Scalar(v) => assert_eq!(v, f64::INFINITY),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    /// A math fn over a range query produces per-step points like every
    /// other vector expression.
    #[test]
    fn math_fn_range_query_maps_every_step() {
        let expr = crate::parser::parse("abs(up)").unwrap();
        let planned = plan(&expr, params(0, 60_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("l", "a")],
                vec![float_at(0, -1.0), float_at(60_000, -2.0)],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert_eq!(m[0].metric_name, None);
                assert_eq!(m[0].points, vec![(0, 1.0), (60_000, 2.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Vector-vector comparison, `bool` mode: DROP (interactively
    /// verified: `up > bool up`).
    #[test]
    fn vector_vector_bool_comparison_drops_metric_name() {
        let expr = crate::parser::parse("foo > bool bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 5.0)])]);
        data.insert(1, vec![series(2, &[("job", "a")], vec![float_at(0, 3.0)])]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
    }

    /// `topk`/`bottomk`: KEEP — they select existing series verbatim,
    /// never compute a new value (interactively verified: `topk(1, up)`).
    #[test]
    fn topk_keeps_metric_name() {
        let expr = crate::parser::parse("topk(1, up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(1, &[("job", "a")], vec![float_at(0, 5.0)]),
                series(2, &[("job", "b")], vec![float_at(0, 1.0)]),
            ],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name.as_deref(), Some("up"));
    }

    /// Issue #37 code-review finding 3: `on(...)` DROPS `__name__` (captured:
    /// `query.name_comparison_on_drops_get.json`) — `Keep(job)` retains
    /// only the `on`-listed labels, `__name__` not among them.
    #[test]
    fn vector_vector_filter_comparison_with_on_drops_metric_name() {
        let expr = crate::parser::parse("foo == on(job) bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a"), ("instance", "1")],
                vec![float_at(0, 5.0)],
            )],
        );
        data.insert(
            1,
            vec![series(
                2,
                &[("job", "a"), ("instance", "2")],
                vec![float_at(0, 5.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
    }

    /// Issue #37 code-review finding 3: `ignoring(...)` KEEPS `__name__`
    /// (captured: `query.name_comparison_plain_keeps_get.json` covers the
    /// no-modifier case; `Del(instance)` drops only the ignored label,
    /// `__name__` survives).
    #[test]
    fn vector_vector_filter_comparison_with_ignoring_keeps_metric_name() {
        let expr = crate::parser::parse("foo == ignoring(instance) bar").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a"), ("instance", "1")],
                vec![float_at(0, 5.0)],
            )],
        );
        data.insert(
            1,
            vec![series(
                2,
                &[("job", "a"), ("instance", "2")],
                vec![float_at(0, 5.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name.as_deref(), Some("foo"));
    }

    // --- issue #68 (M6-05): label, sort & absence functions ---

    /// `sort`/`sort_desc` are pass-throughs of existing series — KEEP
    /// `__name__`, reorder by value with NaN last in BOTH directions
    /// (functions.test:703,715), end-to-end through `evaluate`.
    #[test]
    fn sort_and_sort_desc_keep_metric_name_and_put_nan_last_both_directions() {
        for (query, want) in [
            ("sort(up)", vec!["c", "b", "a"]),
            ("sort_desc(up)", vec!["b", "c", "a"]),
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![
                    series(1, &[("i", "a")], vec![float_at(0, f64::NAN)]),
                    series(2, &[("i", "b")], vec![float_at(0, 3.0)]),
                    series(3, &[("i", "c")], vec![float_at(0, 1.0)]),
                ],
            );
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            let order: Vec<&str> = vector.iter().map(|s| s.labels.get("i").unwrap()).collect();
            assert_eq!(order, want, "{query}");
            assert!(
                vector
                    .iter()
                    .all(|s| s.metric_name.as_deref() == Some("up")),
                "{query}: sort passes existing series through — __name__ kept"
            );
        }
    }

    /// `label_replace`/`label_join` keep the (possibly rewritten) joint
    /// `(metric_name, Labels)` identity end-to-end.
    #[test]
    fn label_replace_rewrites_labels_and_keeps_metric_name_end_to_end() {
        let expr =
            crate::parser::parse(r#"label_replace(up, "dst", "value-$1", "src", "source-(.*)")"#)
                .unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("src", "source-10")], vec![float_at(0, 1.0)])],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].labels.get("dst"), Some("value-10"));
        assert_eq!(vector[0].metric_name.as_deref(), Some("up"));
    }

    /// AC5: `absent()` and `absent_over_time()` share the exact
    /// `labels_for_absent` synthesis (`eval::labels` — both arms call the
    /// one helper): for every matcher shape the two functions synthesize
    /// identical labels over an absent selection.
    #[test]
    fn absent_and_absent_over_time_share_the_label_synthesis() {
        for matchers in [
            r#"{job="testjob", instance="testinstance", method=~".x"}"#,
            r#"{a="1",a="2",instance="127.0.0.1"}"#,
            r#"{a=~"x",a="1"}"#,
            "",
        ] {
            let instant = crate::parser::parse(&format!("absent(nonexistent{matchers})")).unwrap();
            let over_time =
                crate::parser::parse(&format!("absent_over_time(nonexistent{matchers}[1m])"))
                    .unwrap();
            let p_i = plan(&instant, params(0, 0, 0)).unwrap();
            let p_o = plan(&over_time, params(0, 0, 0)).unwrap();
            let v_i = instant_vector(evaluate(&p_i, &SeriesData::new()).unwrap());
            let v_o = instant_vector(evaluate(&p_o, &SeriesData::new()).unwrap());
            assert_eq!(v_i.len(), 1, "{matchers}");
            assert_eq!(v_o.len(), 1, "{matchers}");
            assert_eq!(v_i[0].labels, v_o[0].labels, "{matchers}");
            assert_eq!(v_i[0].metric_name, None, "{matchers}");
            assert_eq!(v_i[0].v, 1.0, "{matchers}");
        }
    }

    /// `absent()` over a present selection (or a non-empty computed
    /// vector) is empty; a computed argument synthesizes the EMPTY label
    /// set when absent (functions.test:1725-1750).
    #[test]
    fn absent_is_empty_when_present_and_empty_labeled_for_computed_arguments() {
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])]);
        for query in ["absent(up)", "absent(sum(up))"] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            assert!(
                vector.is_empty(),
                "{query}: present -> empty, got {vector:?}"
            );
        }
        for query in [
            r#"absent(sum(nonexistent{job="testjob"}))"#,
            "absent(nonexistent > 1)",
            "absent(a + b)",
            "absent(rate(nonexistent[5m]))",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let vector = instant_vector(evaluate(&planned, &SeriesData::new()).unwrap());
            assert_eq!(vector.len(), 1, "{query}");
            assert!(vector[0].labels.is_empty(), "{query}: computed arg -> {{}}");
            assert_eq!(vector[0].v, 1.0, "{query}");
        }
    }

    /// The Δ5(c) contamination regression golden, reachable today: a
    /// nested `label_replace` first writes `__name__` from a
    /// distinguishing label, then drops that label — two metric names
    /// sharing one non-name label set. The full-identity range
    /// accumulator must keep them as TWO separate output series with
    /// their own point sequences, at overlapping and at disjoint step
    /// times (AC12(iii)).
    #[test]
    fn range_query_keeps_distinct_metric_names_with_equal_non_name_labels_separate() {
        let query = r#"label_replace(label_replace(m, "__name__", "$1", "kind", "(.*)"), "kind", "", "kind", ".*")"#;
        let expr = crate::parser::parse(query).unwrap();
        let planned = plan(&expr, params(0, 600_000, 300_000)).unwrap();
        // Overlapping: both series present at every step.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("kind", "foo"), ("shared", "x")],
                    vec![
                        float_at(0, 1.0),
                        float_at(300_000, 2.0),
                        float_at(600_000, 3.0),
                    ],
                ),
                series(
                    2,
                    &[("kind", "bar"), ("shared", "x")],
                    vec![
                        float_at(0, 4.0),
                        float_at(300_000, 5.0),
                        float_at(600_000, 6.0),
                    ],
                ),
            ],
        );
        let QueryValue::Matrix(matrix) = evaluate(&planned, &data).unwrap() else {
            panic!("expected Matrix");
        };
        assert_eq!(
            matrix.len(),
            2,
            "two full identities, never merged: {matrix:?}"
        );
        let by_name = |name: &str| {
            matrix
                .iter()
                .find(|s| s.metric_name.as_deref() == Some(name))
                .unwrap_or_else(|| panic!("missing series {name}: {matrix:?}"))
        };
        assert_eq!(
            by_name("foo").points,
            vec![(0, 1.0), (300_000, 2.0), (600_000, 3.0)]
        );
        assert_eq!(
            by_name("bar").points,
            vec![(0, 4.0), (300_000, 5.0), (600_000, 6.0)]
        );
        assert!(matrix.iter().all(|s| s.labels.get("shared") == Some("x")));
        // Disjoint: the two series never coexist at a step — still two
        // separate series (same full-identity key, different names).
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("kind", "foo"), ("shared", "x")],
                    vec![float_at(0, 1.0)],
                ),
                series(
                    2,
                    &[("kind", "bar"), ("shared", "x")],
                    vec![float_at(600_000, 6.0)],
                ),
            ],
        );
        let QueryValue::Matrix(matrix) = evaluate(&planned, &data).unwrap() else {
            panic!("expected Matrix");
        };
        assert_eq!(
            matrix.len(),
            2,
            "disjoint steps must not merge across names: {matrix:?}"
        );
    }

    /// Trip-proof for the Δ5 rekey (plan v3: "locking in that the fix is
    /// load-bearing, not decorative"): the SAME per-step vectors run
    /// through a replica of the pre-fix `Labels`-only accumulator (its
    /// `debug_assert_eq!` included) panic in debug builds — and silently
    /// merge two metric names into one group in release builds — exactly
    /// the contamination the `(Option<metric_name>, Labels)` key removes.
    #[test]
    fn a_labels_only_range_key_would_collapse_distinct_metric_names() {
        let query = r#"label_replace(label_replace(m, "__name__", "$1", "kind", "(.*)"), "kind", "", "kind", ".*")"#;
        let expr = crate::parser::parse(query).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("kind", "foo"), ("shared", "x")],
                    vec![float_at(0, 1.0)],
                ),
                series(
                    2,
                    &[("kind", "bar"), ("shared", "x")],
                    vec![float_at(0, 4.0)],
                ),
            ],
        );
        // The pre-fix accumulator, verbatim in shape: keyed by `Labels`
        // alone, `metric_name` captured from whichever step first
        // populates the group, guarded by the old debug_assert.
        type PreFixGroupAcc = (Option<String>, Vec<(i64, f64)>);
        let replica = || {
            let mut acc: HashMap<Labels, PreFixGroupAcc> = HashMap::new();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            let vector = instant_vector(evaluate(&planned, &data).unwrap());
            for sample in vector {
                match acc.entry(sample.labels) {
                    std::collections::hash_map::Entry::Occupied(mut entry) => {
                        debug_assert_eq!(
                            entry.get().0,
                            sample.metric_name,
                            "issue #37 invariant: every step of one output series (same \
                             non-name Labels) must agree on metric_name"
                        );
                        entry.get_mut().1.push((sample.t_ms, sample.v));
                    }
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert((sample.metric_name, Vec::new()))
                            .1
                            .push((sample.t_ms, sample.v));
                    }
                }
            }
            acc
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(replica));
        if cfg!(debug_assertions) {
            assert!(
                outcome.is_err(),
                "the pre-fix Labels-only key must trip its debug_assert on this input"
            );
        } else {
            let acc = outcome.expect("no debug_assert in release");
            assert_eq!(
                acc.len(),
                1,
                "release-mode pre-fix key silently merges two metric names into one group"
            );
        }
    }

    /// AC12(i)/(ii) over the full identity: same `(metric_name, Labels)`
    /// at disjoint timestamps merges into ONE output series; the same
    /// identity coexisting at a shared step errors with the upstream
    /// duplicate-labelset message.
    #[test]
    fn range_rewrites_merge_disjoint_identities_and_error_on_overlap() {
        let query = r#"label_replace(m, "kind", "", "kind", ".*")"#;
        let expr = crate::parser::parse(query).unwrap();
        let planned = plan(&expr, params(0, 600_000, 300_000)).unwrap();
        // Disjoint: series one only at t=0, series two only at t=600s.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("kind", "one"), ("shared", "x")],
                    vec![float_at(0, 7.0)],
                ),
                series(
                    2,
                    &[("kind", "two"), ("shared", "x")],
                    vec![float_at(600_000, 9.0)],
                ),
            ],
        );
        let QueryValue::Matrix(matrix) = evaluate(&planned, &data).unwrap() else {
            panic!("expected Matrix");
        };
        assert_eq!(
            matrix.len(),
            1,
            "disjoint same-identity rewrites merge: {matrix:?}"
        );
        assert_eq!(matrix[0].points, vec![(0, 7.0), (600_000, 9.0)]);
        assert_eq!(matrix[0].metric_name.as_deref(), Some("m"));
        // Overlap: both present at t=0 — the per-step duplicate check
        // fails the whole query.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("kind", "one"), ("shared", "x")],
                    vec![float_at(0, 1.0)],
                ),
                series(
                    2,
                    &[("kind", "two"), ("shared", "x")],
                    vec![float_at(0, 2.0)],
                ),
            ],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert!(matches!(err, PromqlError::LabelSet { .. }), "{err:?}");
        assert_eq!(
            err.to_string(),
            "vector cannot contain metrics with the same labelset"
        );
    }

    // --- issue #83 (M6-08a): @ modifier + subqueries ---

    /// The epoch-anchored grid start: the smallest multiple of `step`
    /// STRICTLY GREATER than `mint`, for positive, boundary-aligned, and
    /// negative `mint` (Rust integer division truncates toward zero — the
    /// negative cases pin that the correction still lands on the right
    /// multiple, at_modifier.test:140's `(-50s, 50s]` window).
    #[test]
    fn subquery_grid_start_is_the_smallest_step_multiple_strictly_above_mint() {
        assert_eq!(subquery_grid_start(15_000, 3_000), 18_000);
        assert_eq!(subquery_grid_start(897, 10), 900);
        assert_eq!(subquery_grid_start(900, 10), 910, "boundary is exclusive");
        assert_eq!(subquery_grid_start(0, 1_000), 1_000);
        assert_eq!(subquery_grid_start(-50_000, 25_000), -25_000);
        assert_eq!(subquery_grid_start(-60_000, 25_000), -50_000);
        assert_eq!(subquery_grid_start(-1, 25), 0);
    }

    #[test]
    fn an_at_fixed_selector_is_step_invariant_across_a_range_query() {
        let expr = crate::parser::parse("up @ 100").unwrap();
        let planned = plan(&expr, params(0, 120_000, 60_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    float_at(60_000, 5.0),
                    float_at(100_000, 7.0),
                    float_at(120_000, 9.0),
                ],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1);
                // Every step reads the fixed time 100s → 7.0.
                assert_eq!(m[0].points, vec![(0, 7.0), (60_000, 7.0), (120_000, 7.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    #[test]
    fn offset_applies_relative_to_at() {
        let expr = crate::parser::parse("up @ 100 offset 50s").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(50_000, 3.0), float_at(100_000, 9.0)],
            )],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].v, 3.0, "lookup time is @100s − 50s = 50s");
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// The issue #83 round-2 evaluation-count gate: over a multi-step
    /// outer range query, a subquery's inner expression is evaluated
    /// EXACTLY once per union-grid point — a per-outer-step reevaluation
    /// implementation counts a multiple of the grid size and fails here.
    #[test]
    fn subqueries_materialize_once_over_the_union_grid() {
        let expr = crate::parser::parse("sum_over_time(up[60s:10s])").unwrap();
        // 7 outer steps (0..=60s step 10s); overlapping windows share
        // their inner-grid points.
        let planned = plan(&expr, params(0, 60_000, 10_000)).unwrap();
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (0..=12).map(|k| float_at(k * 10_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        // Union grid: multiples of 10s in (0−60s, 60s] = (−60s, 60s] →
        // {−50s, …, 60s} = 12 points. A per-outer-step reevaluation
        // implementation would count one eval per (window, point) pair —
        // 7 overlapping windows of 6–7 points each, i.e. ≫ 12.
        assert_eq!(
            counts.inner_evals, 12,
            "the inner expression must evaluate once per distinct union-grid point"
        );
        // Issue #95: the `up` inner is non-`@` ⇒ not step-invariant ⇒
        // unmarked; the subquery-inner freeze registers no root here.
        assert_eq!(counts.step_invariant_evals, 0);
        // And the sliced windows are still per-step correct: `up` has
        // samples from 0s on, so the sum of 1.0-valued grid points in
        // (t−60s, t] grows to 6 and saturates.
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(
            matrix[0].points,
            vec![
                (0, 1.0),
                (10_000, 2.0),
                (20_000, 3.0),
                (30_000, 4.0),
                (40_000, 5.0),
                (50_000, 6.0),
                (60_000, 6.0),
            ]
        );
    }

    /// Nested subqueries materialize inside-out under the same rule: the
    /// inner subquery evaluates once over ITS union grid (driven by the
    /// outer's grid extent), never per outer-grid point.
    #[test]
    fn nested_subqueries_materialize_inside_out() {
        let expr = crate::parser::parse("sum_over_time(sum_over_time(up[10s:10s])[30s:10s] @ 100)")
            .unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (0..=10).map(|k| float_at(k * 10_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[], samples)]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        // Outer grid: (70s, 100s] step 10s = {80, 90, 100}s → 3 evals of
        // the outer's inner expression. Inner union grid (materialized
        // FIRST, over the outer grid's extent): windows (70,80] ∪ (80,90]
        // ∪ (90,100] step 10s = {80, 90, 100}s → 3 evals of `up`. Exact
        // total: 3 + 3 = 6.
        assert_eq!(counts.inner_evals, 6);
        // Issue #95: the two `up` inners are non-`@` ⇒ not step-invariant ⇒
        // the #95 subquery-inner freeze marks nothing here. But the outer
        // subquery's `@ 100` fixes its whole result, so `sum_over_time(… @
        // 100)` is a step-invariant ROOT — the pre-existing #88 outer-root
        // freeze (unchanged by #95) marks it once. Verified pre-existing:
        // the count is 1 with the #95 sq.inner freeze disabled too.
        assert_eq!(counts.step_invariant_evals, 1);
        let QueryValue::Vector(vector) = value else {
            panic!("expected Vector");
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(
            vector[0].v, 3.0,
            "three inner windows of one 1.0 sample each"
        );
    }

    // -----------------------------------------------------------------
    // Issue #83 plan v2: annotation-capability-aware sparse envelope
    // pruning.
    // -----------------------------------------------------------------

    /// AC2: a sparse outer range whose step (600s) far exceeds the
    /// subquery's own range (30s) prunes the inner materialization to
    /// the DISCRETE UNION of the seven disjoint `(t−30s, t]` windows (21
    /// points) — never the 363-point envelope this same query would
    /// materialize on a capable inner (see the gap-annotation regression
    /// below). `up` is FREE (a bare selector), so pruning fires.
    #[test]
    fn sparse_subqueries_materialize_only_the_window_union() {
        let expr = crate::parser::parse("sum_over_time(up[30s:10s])").unwrap();
        let planned = plan(&expr, params(0, 3_600_000, 600_000)).unwrap();
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (0..=360).map(|k| float_at(k * 10_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);
        let (value, counts, annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.inner_evals, 21,
            "seven disjoint 3-point windows, deduped and unioned — never the 363-point envelope"
        );
        assert!(
            annotations.is_empty(),
            "a free (bare-selector) inner emits nothing regardless of pruning"
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].points,
            vec![
                (0, 1.0),
                (600_000, 3.0),
                (1_200_000, 3.0),
                (1_800_000, 3.0),
                (2_400_000, 3.0),
                (3_000_000, 3.0),
                (3_600_000, 3.0),
            ]
        );
    }

    /// Issue #990: each loop that copies every series' window asks whether
    /// the query was cancelled before each series.
    #[test]
    fn a_cancelled_query_copies_no_window() {
        let expr = crate::parser::parse("up[5m]").unwrap();
        let mut planned = plan(&expr, params(600_000, 600_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("job", "a")], vec![float_at(500_000, 1.0)])],
        );
        let cancelled = CancelToken::new(Arc::new(AtomicBool::new(true)));
        let live = EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap();
        let PlanExpr::RangeVector { source } = &planned.root else {
            panic!("a matrix selector");
        };
        let is_cancelled =
            |error: Option<PromqlError>| matches!(error, Some(PromqlError::Cancelled));
        assert!(is_cancelled(
            eval_range_vector_root(source, &planned.selectors, &live, 600_000, 0, &cancelled).err()
        ));
        assert!(is_cancelled(
            windowed_range_source(
                source,
                &planned.selectors,
                &live,
                &SubqueryCache::default(),
                600_000,
                0,
                &cancelled
            )
            .err()
        ));
        planned.selectors[0].histogram_stats = true;
        assert!(is_cancelled(
            EvalData::new(&planned.selectors, &data, &cancelled).err()
        ));
    }

    /// Issue #990: a selector's step ends at the next series, smoothed or not.
    #[test]
    fn a_cancelled_selector_looks_at_no_more_series() {
        for smoothed in [false, true] {
            let expr = crate::parser::parse("m").unwrap();
            let mut planned = plan(&expr, params(600_000, 600_000, 0)).unwrap();
            planned.selectors[0].smoothed = smoothed;
            let one = |id: u64| {
                let job = id.to_string();
                series(id, &[("job", job.as_str())], vec![float_at(590_000, 1.0)])
            };
            let mut data = SeriesData::new();
            data.insert(0, (1..=65).map(one).collect());
            let live = EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap();
            for (cancel, answered) in [
                (CancelToken::never(), true),
                (CancelToken::stopping_after(1), false),
            ] {
                let caches = EvalCaches {
                    cancel,
                    ..EvalCaches::default()
                };
                let (root, selectors) = (&planned.root, &planned.selectors);
                let step = eval_step(root, selectors, &live, 600_000, 0, &caches, NoNodes);
                assert_eq!(step.is_ok(), answered, "smoothed {smoothed}");
            }
        }
    }

    /// Issue #990: each loop that adds to every series' points asks at
    /// each 64th: the asks a 65th series adds, with those of the step's own
    /// loops.
    #[test]
    fn the_points_of_a_step_are_added_series_by_series() {
        let asks = |query: &str, held: bool, count: u64| {
            let expr = crate::parser::parse(query).unwrap();
            let mut planned = plan(&expr, params(601_000, 602_000, 1_000)).unwrap();
            if held {
                planned.selectors[0].fill = Some(crate::plan::SelectorFill {
                    width_ms: 60_000,
                    until_ms: 660_000,
                    tail_range_ms: None,
                });
            }
            let all = (1..=count).map(|id| {
                let job = id.to_string();
                series(id, &[("job", job.as_str())], vec![float_at(590_000, 1.0)])
            });
            let mut data = SeriesData::new();
            data.insert(0, all.collect());
            let ends = |asks: &u64| {
                evaluate_cancellable(&planned, &data, CancelToken::stopping_after(*asks)).is_ok()
            };
            (0..1_000).find(ends).expect("it ends")
        };
        for (query, held, a_series) in [
            // At each of two steps: the points.
            ("m", false, 2),
            // The selector, and the points.
            ("m + 0", false, 4),
            // Both steps in one bucket: the selector once, the points twice.
            ("m + 0", true, 3),
            // The inner steps at 540 s, without a sample, and at 600 s: the
            // selector at both, the points at one. Then at each step the
            // window copied, reduced, and its point.
            ("last_over_time((m + 0)[2m:1m])", false, 9),
        ] {
            let more = asks(query, held, 65) - asks(query, held, 64);
            assert_eq!(more, a_series, "{query}");
        }
    }

    /// Issue #990: the look for histograms ends at the next series.
    #[test]
    fn a_cancelled_look_for_histograms_ends_at_the_next_series() {
        let one = |id| series(id, &[("job", "a")], vec![float_at(0, 1.0)]);
        let read = [one(1), one(2)];
        let look = |cancel| series_first::all_floats(&read, &cancel);
        assert!(matches!(look(CancelToken::never()), Ok(true)));
        let stopped = look(CancelToken::stopping_after(1));
        assert!(matches!(stopped, Err(PromqlError::Cancelled)));
    }

    /// Issue #990: a query stopped after its windows are copied reduces none
    /// of them.
    #[test]
    fn a_cancelled_step_reduces_no_window() {
        for query in [
            "quantile_over_time(0.9, m[5m])",
            "sum_over_time(m[5m])",
            "rate(m[5m])",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(600_000, 600_000, 0)).unwrap();
            let mut data = SeriesData::new();
            let samples = vec![float_at(500_000, 1.0), float_at(560_000, 2.0)];
            data.insert(0, vec![series(1, &[("job", "a")], samples)]);
            let live = EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap();
            // Asked before the one window is copied, and before it is reduced.
            for asked_before_the_stop in [0, 1] {
                let caches = EvalCaches {
                    cancel: CancelToken::stopping_after(asked_before_the_stop),
                    ..EvalCaches::default()
                };
                let step = eval_step(
                    &planned.root,
                    &planned.selectors,
                    &live,
                    600_000,
                    0,
                    &caches,
                    NoNodes,
                );
                assert!(
                    matches!(step, Err(PromqlError::Cancelled)),
                    "{query}, {asked_before_the_stop}"
                );
            }
        }
    }

    /// Issue #990: `info()` asks before each step it evaluates and before
    /// each info series it copies, so one more series is one more ask.
    #[test]
    fn a_cancelled_info_copies_no_next_series() {
        let ends = |more: u64, asks: u64| {
            let expr = crate::parser::parse("info(m)").unwrap();
            let planned = plan(&expr, experimental(params(0, 240_000, 60_000))).unwrap();
            let mut data = SeriesData::new();
            let labels = [("instance", "a"), ("job", "1"), ("data", "x")];
            for (at, selector) in planned.selectors.iter().enumerate() {
                let one = |id| series(id, &labels[..at + 2], vec![float_at(0, 1.0)]);
                let read = (0..=at as u64 * more).map(|id| one(10 * at as u64 + id));
                data.insert(selector.id, read.collect());
            }
            let mut caches = EvalCaches {
                cancel: CancelToken::stopping_after(asks),
                ..EvalCaches::default()
            };
            let live = EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap();
            prepare_subqueries(
                &planned.root,
                &planned.selectors,
                &live,
                StepGrid::Dense(Horizon {
                    start_ms: 0,
                    end_ms: 240_000,
                    step_ms: 60_000,
                }),
                planned.params.lookback_ms,
                &mut caches,
                &mut 0,
                &mut crate::plan::StepInvariance::new(&planned.selectors),
                NoNodes,
            )
            .is_ok()
        };
        let asked = |more| (0..1_000).find(|&asks| ends(more, asks)).expect("it ends");
        assert!(asked(1) > 5, "each of five steps, and each series");
        assert_eq!(asked(2) - asked(1), 1);
    }

    /// AC2 (materialized-length half): the per-series materialized
    /// sample count is exactly the live points that resolve to a real
    /// sample — 19, not 21. Two of the union's 21 grid points (the first
    /// window's `−20s`/`−10s`, both before `up`'s earliest real sample at
    /// `0s`) evaluate to an empty vector and contribute nothing to the
    /// accumulator, even though they still count as one `eval_step` each
    /// (`inner_evals` stays 21 — proven by the sibling test above).
    #[test]
    fn sparse_subquery_materialized_length_matches_live_points_with_data() {
        let expr = crate::parser::parse("sum_over_time(up[30s:10s])").unwrap();
        let planned = plan(&expr, params(0, 3_600_000, 600_000)).unwrap();
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (0..=360).map(|k| float_at(k * 10_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);

        let PlanExpr::OverTime {
            source: RangeSource::Subquery(sq),
            ..
        } = &planned.root
        else {
            panic!("expected an OverTime node over a subquery source");
        };
        let mut caches = EvalCaches::default();
        let mut inner_evals = 0u64;
        let mut classifier = crate::plan::StepInvariance::new(&planned.selectors);
        prepare_subqueries(
            &planned.root,
            &planned.selectors,
            &EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap(),
            StepGrid::Dense(Horizon {
                start_ms: planned.params.start_ms,
                end_ms: planned.params.end_ms,
                step_ms: planned.params.step_ms,
            }),
            planned.params.lookback_ms,
            &mut caches,
            &mut inner_evals,
            &mut classifier,
            NoNodes,
        )
        .unwrap();
        let materialized = caches.subqueries.get(&(sq.as_ref() as *const _)).unwrap();
        assert_eq!(materialized.series.len(), 1);
        assert_eq!(
            materialized.series[0].samples.len(),
            19,
            "21 live points minus the 2 pre-data gap points (−20s, −10s) in the first window"
        );
    }

    /// AC3: nested pruning compounds inside-out. The outer subquery
    /// prunes to its own window union (driven by the query's 3 steps),
    /// and that pruned live set becomes the INNER subquery's consumer
    /// grid, so the inner prunes too instead of falling back to its own
    /// envelope (a `Sparse` consumer never gets the dense short-circuit —
    /// only a `Dense` one with `step ≤ range` does).
    #[test]
    fn nested_sparse_subqueries_compound_pruning() {
        let expr =
            crate::parser::parse("count_over_time(count_over_time(up[10s:10s])[20s:10s])").unwrap();
        let planned = plan(&expr, params(0, 1_200_000, 600_000)).unwrap();
        let mut data = SeriesData::new();
        // Dense 10s-spaced coverage from −10s through 1210s — every live
        // point either subquery ever visits falls inside this range.
        let samples: Vec<Sample> = (-1..=121).map(|k| float_at(k * 10_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        // Outer subquery (range=20s, step=10s): consumer = the query's 3
        // steps {0, 600, 1200}s; each window `(t−20s, t]` holds 2 grid
        // points, all six distinct ⇒ 6 outer live points. Those 6 points
        // become the inner subquery's (range=10s, step=10s) consumer
        // grid; each window degenerates to exactly the consumer point
        // itself ⇒ 6 inner live points too. Total: 6 + 6 = 12 — the full
        // envelope is ≈244 points.
        assert_eq!(counts.inner_evals, 12);
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].points,
            vec![(0, 2.0), (600_000, 2.0), (1_200_000, 2.0)]
        );
    }

    /// AC4: an `@`-fixed subquery is a single window — its envelope IS
    /// the union, so [`live_grid_points`] returns `None` (`sq.at_ms
    /// .is_some()`) and the full `[100s:1s] @ 100` grid (100 points)
    /// materializes exactly as before #83's round-2 amendment.
    #[test]
    fn at_fixed_subquery_grid_is_never_pruned() {
        let expr = crate::parser::parse("sum_over_time(metric[100s:1s] @ 100)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (0..=100).map(|k| float_at(k * 1_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[], samples)]);
        let (_value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.inner_evals, 100,
            "a single @-fixed window is its own full envelope — never pruned"
        );
    }

    /// AC6 (codex Q1 ruling; task-manager precision note, comment
    /// 5024580850): `(up + 1)`'s `Binary` root makes the inner
    /// unconditionally CAPABLE, so `prepare_subquery` retains the FULL
    /// envelope (363 points — the same envelope
    /// `sparse_subqueries_materialize_only_the_window_union`'s FREE `up`
    /// inner prunes to 21) even though every actual OUTPUT window is
    /// disjoint from the one histogram sample at `t=100s`. That gap
    /// point is evaluated anyway, and its
    /// `incompatible_types_in_binop_info` annotation surfaces in the
    /// response — proof the capability gate, not merely a comment, is
    /// what still forces the full-envelope evaluation. Values are
    /// asserted against an EXPLICIT full-envelope reference (hand-derived
    /// from the window arithmetic, not "identical to the free-inner
    /// `up`-only control" — `(up+1) != up`).
    #[test]
    fn capable_subquery_inner_keeps_the_envelope_and_the_gap_annotation_surfaces() {
        let expr = crate::parser::parse("sum_over_time((up + 1)[30s:10s])").unwrap();
        let planned = plan(&expr, params(0, 3_600_000, 600_000)).unwrap();
        let mut data = SeriesData::new();
        let mut samples: Vec<Sample> = (0..=360).map(|k| float_at(k * 10_000, 1.0)).collect();
        // A lone native-histogram sample at t=100s — a GAP point: 100s
        // lies outside every consumer window `(t−30s, t]` for t ∈ {0,
        // 600, …, 3600}s (the nearest window edges are 0s and 570s).
        let gap_idx = samples
            .iter()
            .position(|s| s.t_ms == 100_000)
            .expect("100s is one of the 10s-spaced grid points");
        samples[gap_idx] = Sample::hist(100_000, single_histogram().to_float());
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);

        let (value, counts, annotations) = evaluate_counted(&planned, &data).unwrap();
        // (a) Full envelope retained.
        assert_eq!(counts.inner_evals, 363);
        // (b) The gap-point annotation surfaces exactly as the capable
        // `Binary` arm emits it.
        let (_warnings, infos) = annotations.base_messages();
        assert!(
            infos.iter().any(|message| message
                == &crate::annotations::messages::incompatible_types_in_binop_info(
                    "histogram",
                    "+",
                    "float"
                )),
            "the gap-point histogram+scalar info must survive pruning: {infos:?}"
        );
        // (c) Values match an EXPLICIT full-envelope reference: `up`'s
        // all-float shape sums to `2 * (element count)` per window under
        // `+1` — the gap point at 100s never falls in ANY window, so its
        // type has zero effect on any value.
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].points,
            vec![
                (0, 2.0),
                (600_000, 6.0),
                (1_200_000, 6.0),
                (1_800_000, 6.0),
                (2_400_000, 6.0),
                (3_000_000, 6.0),
                (3_600_000, 6.0),
            ]
        );
    }

    /// AC7 (predicate unit tests): `expr_may_annotate` false for the
    /// plan's own worked FREE examples.
    #[test]
    fn expr_may_annotate_is_false_for_the_plans_free_worked_examples() {
        for query in [
            "up",
            "count_over_time(up[10s:10s])",
            "label_replace(up, \"x\", \"$1\", \"job\", \"(.*)\")",
            "abs(up)",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            assert!(
                !expr_may_annotate(&planned.root),
                "{query:?} must classify FREE"
            );
        }
    }

    /// AC7: `expr_may_annotate` true for the plan's own worked CAPABLE
    /// examples, including the nested-subquery-poisons-ancestors case
    /// (`count_over_time`'s own func is FREE, but its subquery inner
    /// wraps a capable `rate`).
    #[test]
    fn expr_may_annotate_is_true_for_the_plans_capable_worked_examples() {
        for query in [
            "rate(up[1m])",
            "up + 1",
            "up > 0",
            "sum(up)",
            "histogram_quantile(0.9, up)",
            "count_over_time(rate(up[1m])[10s:10s])",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            assert!(
                expr_may_annotate(&planned.root),
                "{query:?} must classify CAPABLE"
            );
        }
    }

    /// AC7: a capable grandchild under a FREE parent poisons the whole
    /// tree — `sort()` (FREE) wrapping `rate()` (CAPABLE) must classify
    /// CAPABLE, and the reverse (`rate()` wrapping nothing capable stays
    /// CAPABLE regardless) is covered above.
    #[test]
    fn a_capable_grandchild_poisons_a_free_ancestor() {
        let expr = crate::parser::parse("sort(rate(up[1m]))").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        assert!(expr_may_annotate(&planned.root));
    }

    /// AC8 (adversarial whitelist tripwire — the empirical backstop for
    /// the static predicate): every FREE shape, evaluated over data
    /// mixing floats, an exponential-schema histogram, a custom-buckets
    /// (NHCB) histogram, a NaN-sum histogram, and a "malformed" classic-
    /// bucket-shaped series (`le` label with a non-numeric value), yields
    /// EMPTY [`Annotations`]. A future change that adds data-dependent
    /// emission to one of these paths without updating the predicate
    /// would still need to move the shape here to CAPABLE — this is the
    /// runtime half of that obligation.
    #[test]
    fn every_free_shape_over_adversarial_data_emits_no_annotations() {
        let nhcb = pulsus_model::FloatHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: pulsus_model::CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 3.0,
            sum: 6.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            positive_buckets: vec![3.0],
            negative_buckets: vec![],
            custom_values: vec![1.0, 5.0, 10.0],
        };
        let nan_sum = pulsus_model::FloatHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: f64::NAN,
            sum: f64::NAN,
            positive_spans: vec![Span {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1.0],
            negative_buckets: vec![],
            custom_values: vec![],
        };

        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("job", "a")],
                    vec![
                        float_at(1_000, 5.0),
                        Sample::hist(2_000, single_histogram().to_float()),
                        Sample::hist(3_000, nhcb),
                        Sample::hist(4_000, nan_sum),
                        float_at(5_000, 7.0),
                    ],
                ),
                // A "malformed" classic-bucket-shaped series: an `le`
                // label whose value never parses as a bucket boundary.
                // None of the FREE shapes below ever interpret `le`
                // specially (only `histogram_quantile`'s classic-bucket
                // reconstruction does, and that shape is CAPABLE).
                series(
                    2,
                    &[("job", "a"), ("le", "not-a-number")],
                    vec![
                        float_at(1_000, 1.0),
                        float_at(3_000, 2.0),
                        float_at(5_000, 3.0),
                    ],
                ),
            ],
        );

        let queries = [
            "m{job=\"a\"}",
            "5",
            "time()",
            "vector(time())",
            "last_over_time(m{job=\"a\"}[10s])",
            "count_over_time(m{job=\"a\"}[10s])",
            "present_over_time(m{job=\"a\"}[10s])",
            "resets(m{job=\"a\"}[10s])",
            "changes(m{job=\"a\"}[10s])",
            "absent_over_time(nonexistent{job=\"a\"}[10s])",
            "absent(nonexistent{job=\"a\"})",
            "count(m{job=\"a\"})",
            "group(m{job=\"a\"})",
            "count_values(\"v\", m{job=\"a\"})",
            "m{job=\"a\"} and m{job=\"a\"}",
            "abs(m{job=\"a\"})",
            "pi()",
            "year(m{job=\"a\"})",
            "timestamp(m{job=\"a\"})",
            "scalar(m{job=\"a\"})",
            "vector(5)",
            // `sort(...)`/`sort_by_label(...)` left this list in issue
            // #154: `SortInRangeQueryWarning` made their own shape
            // CAPABLE.
            "label_replace(m{job=\"a\"}, \"x\", \"$1\", \"job\", \"(.*)\")",
            "label_join(m{job=\"a\"}, \"x\", \"-\", \"job\")",
            "histogram_count(m{job=\"a\"})",
            "histogram_sum(m{job=\"a\"})",
            "histogram_avg(m{job=\"a\"})",
        ];
        for query in queries {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 5_000, 0)).unwrap();
            assert!(
                !expr_may_annotate(&planned.root),
                "{query:?} must classify FREE"
            );
            let (_value, annotations) = super::evaluate(&planned, &data).unwrap();
            assert!(
                annotations.is_empty(),
                "{query:?} emitted annotations over adversarial data: {annotations:?}"
            );
        }
    }

    /// AC9 / edge case 4: a `Sparse` consumer with an EMPTY live set
    /// (reachable when an enclosing subquery's own pruning yields zero
    /// points) still inserts a materialized cache entry — the
    /// `windowed_range_source` invariant ("`prepare_subqueries`
    /// materializes every subquery before stepping") tolerates no
    /// exceptions, even for a subquery whose own grid never gets a
    /// single live point.
    #[test]
    fn a_sparse_consumer_with_no_live_points_still_inserts_an_empty_cache_entry() {
        let expr = crate::parser::parse("sum_over_time(up[10s:10s])").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let PlanExpr::OverTime {
            source: RangeSource::Subquery(sq),
            ..
        } = &planned.root
        else {
            panic!("expected an OverTime node over a subquery source");
        };
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])]);
        let mut caches = EvalCaches::default();
        let mut inner_evals = 0u64;
        let mut classifier = crate::plan::StepInvariance::new(&planned.selectors);
        prepare_subquery(
            sq,
            &planned.selectors,
            &EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap(),
            StepGrid::Sparse {
                envelope: Horizon {
                    start_ms: 0,
                    end_ms: 100_000,
                    step_ms: 10_000,
                },
                live: &[],
            },
            planned.params.lookback_ms,
            &mut caches,
            &mut inner_evals,
            &mut classifier,
            NoNodes,
        )
        .unwrap();
        assert_eq!(
            inner_evals, 0,
            "no consumer points ⇒ no grid points to evaluate"
        );
        let materialized = caches
            .subqueries
            .get(&(sq.as_ref() as *const _))
            .expect("the cache entry invariant holds even for an empty live grid");
        assert!(materialized.series.is_empty());
    }

    /// Edge case 2: `mint_min`/`maxt_max`/`grid_start` must derive from
    /// the CONSUMER's envelope, never from its (possibly pruned) live
    /// set — upstream's child-evaluator bounds are envelope bounds
    /// regardless of any client-side pruning. `(m + 0)` is `Binary` ⇒
    /// CAPABLE ⇒ never pruned, so the materialization loop always walks
    /// the DENSE, envelope-derived grid and its first point directly
    /// reveals `grid_start`. A `live[0]`-derived anchor bug would instead
    /// materialize starting at `5000`, not `4000`.
    #[test]
    fn subquery_anchors_derive_from_the_envelope_not_the_live_set() {
        let expr = crate::parser::parse("sum_over_time((m{job=\"a\"} + 0)[1s:1s])").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let PlanExpr::OverTime {
            source: RangeSource::Subquery(sq),
            ..
        } = &planned.root
        else {
            panic!("expected an OverTime node over a subquery source");
        };
        let mut data = SeriesData::new();
        let samples: Vec<Sample> = (3..=9).map(|k| float_at(k * 1_000, 1.0)).collect();
        data.insert(0, vec![series(1, &[("job", "a")], samples)]);

        let envelope = Horizon {
            start_ms: 4_000,
            end_ms: 9_000,
            step_ms: 1_000,
        };
        let live = [5_000i64];
        assert!(
            live[0] > envelope.start_ms,
            "the live set's first point must NOT be the envelope start"
        );

        let mut caches = EvalCaches::default();
        let mut inner_evals = 0u64;
        let mut classifier = crate::plan::StepInvariance::new(&planned.selectors);
        prepare_subquery(
            sq,
            &planned.selectors,
            &EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap(),
            StepGrid::Sparse {
                envelope,
                live: &live,
            },
            planned.params.lookback_ms,
            &mut caches,
            &mut inner_evals,
            &mut classifier,
            NoNodes,
        )
        .unwrap();
        let materialized = caches
            .subqueries
            .get(&(sq.as_ref() as *const _))
            .expect("cache entry present");
        assert_eq!(
            materialized.series[0].samples[0].t_ms, 4_000,
            "grid_start must be envelope-derived (4000), not live[0]-derived (5000)"
        );
        assert_eq!(
            inner_evals, 6,
            "grid_start=4000..=maxt_max=9000 step 1000 => 6 points"
        );
    }

    /// Code review [medium] (comment 5025425065): `live_grid_points`
    /// must compute the union with a monotonic cursor over the
    /// pre-sorted windows, never by pushing every candidate per window
    /// and globally sort/dedup-ing. Forty sparse consumer points 5s
    /// apart, each carrying a 100s window at a 1s subquery step —
    /// consecutive windows overlap 95%, so a per-window-push
    /// implementation materializes 40 × 100 = 4000 temporary entries
    /// for a 295-point union. Asserts (a) the emitted points equal a
    /// naive per-window-union reference, and (b) the buffer NEVER held a
    /// duplicate: the cursor path has no dedup pass, so any duplicate
    /// push would survive into the returned Vec and fail both the
    /// strictly-ascending walk and the exact 295 length (the
    /// work-proportionality seam — the output IS the raw buffer).
    #[test]
    fn live_grid_points_with_heavily_overlapping_windows_emits_each_point_once() {
        let expr = crate::parser::parse("sum_over_time(up[100s:1s])").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let PlanExpr::OverTime {
            source: RangeSource::Subquery(sq),
            ..
        } = &planned.root
        else {
            panic!("expected an OverTime node over a subquery source");
        };

        // 40 consumer points: 100s, 105s, …, 295s (windows (t−100s, t]).
        let consumer_points: Vec<i64> = (0..40).map(|k| 100_000 + k * 5_000).collect();
        let consumer = StepGrid::Sparse {
            envelope: Horizon {
                start_ms: 100_000,
                end_ms: 295_000,
                step_ms: 5_000,
            },
            live: &consumer_points,
        };
        // Envelope-derived bounds, exactly as `prepare_subquery` computes
        // them from `consumer.envelope().span()`.
        let mint_min = 100_000 - sq.range_ms;
        let maxt_max = 295_000;

        let live = live_grid_points(sq, consumer, mint_min, maxt_max)
            .expect("a sparse consumer without @ must take the pruning path");

        // (a) Value: identical to the naive per-window union.
        let mut reference = std::collections::BTreeSet::new();
        for &consumer_ms in &consumer_points {
            let eff_t = consumer_ms - sq.offset_ms;
            let mut point_ms = subquery_grid_start(eff_t - sq.range_ms, sq.step_ms);
            while point_ms <= eff_t {
                reference.insert(point_ms);
                point_ms += sq.step_ms;
            }
        }
        let reference: Vec<i64> = reference.into_iter().collect();
        assert_eq!(live, reference);

        // (b) Work: the union is 295 points (100 from the first window +
        // 5 new per subsequent window) and the returned buffer holds
        // exactly them, strictly ascending — a per-window-push
        // implementation would have returned 4000 entries (or needed the
        // removed dedup pass to hide them).
        assert_eq!(live.len(), 295);
        assert!(
            live.windows(2).all(|w| w[0] < w[1]),
            "no duplicate may ever enter the output buffer"
        );
    }

    /// Issue #614: `label_replace` compiles its pattern once per query,
    /// at plan time, and never per evaluation step. Over 241 steps the
    /// per-step compile counted 242; the answer is the anchored rewrite
    /// at every step either way, so the count is the gate.
    #[test]
    fn label_replace_compiles_its_pattern_once_over_a_241_step_range() {
        let before = labels::label_replace_compiles();
        let expr =
            crate::parser::parse(r#"label_replace(m{job="a"}, "sensor", "$1", "chip", "(.*)-x")"#)
                .unwrap();
        let planned = plan(&expr, params(0, 3_600_000, 15_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("chip", "core-x"), ("job", "a")],
                (0..=240).map(|i| float_at(i * 15_000, i as f64)).collect(),
            )],
        );
        let (value, _counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            labels::label_replace_compiles() - before,
            1,
            "one compile at plan time, none per step"
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(matrix[0].points.len(), 241);
        assert_eq!(
            matrix[0].labels.get("sensor"),
            Some("core"),
            "the anchored pattern rewrites the full value"
        );
    }

    /// Issue #88 (Δ2, the Tier-1 once-and-copy gate at the eval site): a
    /// wrappable step-invariant root is genuinely evaluated EXACTLY once
    /// across a multi-step range — a per-step recompute counts once per
    /// step (4 here) and, this being the aggregate-param quirk query,
    /// also flips the values (frozen `k = time()%2 = 1` vs oscillating
    /// `1 _ 1 _`) — double-caught.
    #[test]
    fn step_invariant_roots_evaluate_once_across_a_range() {
        let expr = crate::parser::parse("topk(time() % 2, m{job=\"a\"} @ 10)").unwrap();
        // Range 1s..4s step 1s — 4 steps, odd start ⇒ frozen k = 1.
        let planned = plan(&expr, params(1_000, 4_000, 1_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("job", "a")], vec![float_at(10_000, 1.0)])],
        );
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.step_invariant_evals, 1,
            "the marked aggregate root must evaluate once, not per step"
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].metric_name.as_deref(),
            Some("m"),
            "topk keeps names"
        );
        assert_eq!(
            matrix[0].points,
            vec![(1_000, 1.0), (2_000, 1.0), (3_000, 1.0), (4_000, 1.0)],
            "the frozen start-step value is copied to every step"
        );
    }

    /// Issue #88 (v1 AC2): the plain (non-quirk) once-and-copy shape —
    /// `abs(m @ 30)` over 7 steps evaluates the marked root once. Value
    /// parity for this class already held pre-#88 (the `@` pushdown), so
    /// the counter is the load-bearing assert.
    #[test]
    fn an_at_fixed_function_root_evaluates_once_over_seven_steps() {
        let expr = crate::parser::parse("abs(m{job=\"a\"} @ 30)").unwrap();
        let planned = plan(&expr, params(0, 60_000, 10_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(1, &[("job", "a")], vec![float_at(30_000, -3.0)])],
        );
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(counts.step_invariant_evals, 1);
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert!(
            matrix[0].points.iter().all(|p| p.v == 3.0),
            "{:?}",
            matrix[0]
        );
        assert_eq!(matrix[0].points.len(), 7);
    }

    /// The flagship #95 sample set: `m{job="a"} = t/10` on a 10s grid, so
    /// `m @ 30 = 3` (frozen at the pin) and the plain `m{job="a"}` reads
    /// 0 at 7–9s and 1 at 10–13s (last-sample lookback).
    fn m_ten_second_grid() -> Vec<Sample> {
        vec![
            float_at(0, 0.0),
            float_at(10_000, 1.0),
            float_at(20_000, 2.0),
            float_at(30_000, 3.0),
        ]
    }

    /// Issue #95 (Tier-1 gate — the subquery-inner freeze count): the
    /// step-invariant `topk(time()%2, m @ 30)` nested INSIDE a non-`@`-fixed
    /// subquery is frozen ONCE at the subquery grid start (`subqStart = 3`
    /// ⇒ `time()%2 = 1` ⇒ `k = 1`) and copied to every grid point, so
    /// `step_invariant_evals == 1`. A freeze-removal regresses to 0 (nothing
    /// marked), a per-grid-point recompute to `#grid` — both trip this gate
    /// AND the value goldens (the frozen `k = 1` vs oscillating parity).
    #[test]
    fn a_step_invariant_subquery_inner_freezes_once_at_the_grid_start() {
        let expr =
            crate::parser::parse("sum_over_time((topk(time() % 2, m{job=\"a\"} @ 30))[4s:1s])")
                .unwrap();
        // Range 6s..9s step 1s: subqStart = 3 ⇒ time()%2 = 1 ⇒ k = 1.
        let planned = plan(&expr, params(6_000, 9_000, 1_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], m_ten_second_grid())]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.step_invariant_evals, 1,
            "the invariant subquery inner freezes exactly once at the subquery grid start"
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        // Each grid point copies the frozen m@30 = 3; each outer window
        // holds 4 grid points ⇒ 12 at every step.
        assert_eq!(
            matrix[0].points,
            vec![(6_000, 12.0), (7_000, 12.0), (8_000, 12.0), (9_000, 12.0)]
        );
    }

    /// Issue #95 (the discriminating anchor gate): the freeze anchor is the
    /// SUBQUERY grid start — derived from the OUTER query start — not the
    /// eval timestamp. The identical query as an instant at 7s yields empty
    /// (`subqStart = 4` ⇒ `time()%2 = 0` ⇒ `topk(0)`), but the 7s STEP of the
    /// range 6s..9s yields 12 (`subqStart = 3` ⇒ `k = 1`): same eval
    /// timestamp, different value. No per-step or per-grid-point model can
    /// produce this pair — it is the load-bearing outer-start-anchor proof.
    #[test]
    fn the_subquery_inner_freeze_anchors_at_the_outer_start_not_the_eval_step() {
        let expr =
            crate::parser::parse("sum_over_time((topk(time() % 2, m{job=\"a\"} @ 30))[4s:1s])")
                .unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], m_ten_second_grid())]);

        // Instant at 7s: subqStart = 4 ⇒ k = 0 ⇒ topk(0) ⇒ empty.
        let planned = plan(&expr, params(7_000, 7_000, 0)).unwrap();
        let (value, _, _annotations) = evaluate_counted(&planned, &data).unwrap();
        let QueryValue::Vector(vector) = value else {
            panic!("expected Vector");
        };
        assert!(
            vector.is_empty(),
            "instant@7s freezes topk(0) ⇒ empty, got {vector:?}"
        );

        // Range 6s..9s: the 7s step reads 12, frozen at subqStart = 3 (k = 1).
        let planned = plan(&expr, params(6_000, 9_000, 1_000)).unwrap();
        let (value, _, _annotations) = evaluate_counted(&planned, &data).unwrap();
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        let seven = matrix[0]
            .points
            .iter()
            .find(|p| p.t_ms == 7_000)
            .map(|p| p.v);
        assert_eq!(
            seven,
            Some(12.0),
            "the 7s step of the range is frozen at the outer start (12), not empty like instant@7"
        );
    }

    /// Issue #95 (partial-invariant nesting): only the step-invariant `topk`
    /// subtree is frozen (`subqStart = 7` ⇒ `k = 1` ⇒ `m@30 = 3`); the
    /// sibling `m{job="a"}` VARIES per grid point (0 at 7–9s, 1 at 10–13s by
    /// last-sample lookback) and is windowed per outer step. Exactly one
    /// freeze; the `13 14 15 16` ramp proves the frozen and per-point halves
    /// coexist on disjoint node addresses.
    #[test]
    fn a_partially_invariant_subquery_inner_freezes_only_the_invariant_subtree() {
        let expr = crate::parser::parse(
            "sum_over_time((topk(time() % 2, m{job=\"a\"} @ 30) + m{job=\"a\"})[4s:1s])",
        )
        .unwrap();
        // Range 10s..13s step 1s: subqStart = 7 ⇒ time()%2 = 1 ⇒ k = 1.
        let planned = plan(&expr, params(10_000, 13_000, 1_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], m_ten_second_grid())]);
        data.insert(1, vec![series(1, &[("job", "a")], m_ten_second_grid())]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.step_invariant_evals, 1,
            "only the topk subtree is frozen; the sibling m{{job=a}} varies per grid point"
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].points,
            vec![
                (10_000, 13.0),
                (11_000, 14.0),
                (12_000, 15.0),
                (13_000, 16.0)
            ]
        );
    }

    /// Issue #93 (finding 3 — the M6-08 reclaim Tier-1 gate): a
    /// `drop_name`-FREE range matrix short-circuits
    /// [`finalize_metadata_labels`]'s `Matrix` arm, so
    /// `finalize_matrix_merge_passes` stays 0; a `drop_name` range falls
    /// through the full clone + merge pass and counts > 0.
    ///
    /// The gate proves the skip is OUTCOME-neutral, not merely
    /// counter-neutral, on BOTH branches (review round 1, finding 2):
    ///
    /// - **short-circuit branch** — the real `count_values` pipeline output
    ///   (drop_name-free, metadata-free, `metric_name: None`) is fed BACK
    ///   through `finalize_metadata_labels` with `drop_name` forced true,
    ///   which forces the full pass over the SAME series content (strip and
    ///   name-null are then content no-ops). The two results are asserted
    ///   identical on labels / name / points / order — so the taken
    ///   short-circuit provably yields exactly what the full pass yields on
    ///   the same input.
    /// - **full-pass branch** — a hand-built `drop_name` matrix whose two
    ///   series share a POST-strip identity with disjoint timestamps is
    ///   asserted to merge into one series with the metadata label stripped,
    ///   the name nulled, and the combined, time-sorted points — the exact
    ///   expected output, so the gate detects any full-pass output change.
    #[test]
    fn finalize_skips_the_matrix_merge_pass_when_no_series_is_drop_marked() {
        // --- short-circuit branch: `count_values` retains no name and marks
        // --- no series (aggregation stamps `drop_name: false`), the exact
        // --- M6-08 count_values-range shape the reclaim targets.
        let expr = crate::parser::parse(r#"count_values("v", m{job="a"})"#).unwrap();
        let planned = plan(&expr, params(0, 20_000, 10_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                series(
                    1,
                    &[("job", "a")],
                    vec![
                        float_at(0, 1.0),
                        float_at(10_000, 1.0),
                        float_at(20_000, 2.0),
                    ],
                ),
                series(
                    2,
                    &[("job", "a")],
                    vec![
                        float_at(0, 1.0),
                        float_at(10_000, 3.0),
                        float_at(20_000, 2.0),
                    ],
                ),
            ],
        );
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(
            counts.finalize_matrix_merge_passes, 0,
            "a drop_name-free range must short-circuit the finalize Matrix merge pass"
        );
        let QueryValue::Matrix(sc) = value else {
            panic!("expected Matrix");
        };
        assert!(!sc.is_empty());
        assert!(
            sc.iter().all(|sers| sers.metric_name.is_none()),
            "count_values output carries no metric name"
        );

        // Outcome-neutrality of the SKIP: force the full pass over the same
        // series content (metadata-free, `metric_name: None`, so
        // `drop_name = true` leaves strip + name-null content-neutral) and
        // prove it reproduces the short-circuit result on the
        // outcome-relevant fields — labels, name, points, and order.
        let forced = QueryValue::Matrix(
            sc.iter()
                .cloned()
                .map(|mut r| {
                    r.drop_name = true;
                    r
                })
                .collect(),
        );
        let mut forced_passes = 0u64;
        let QueryValue::Matrix(fp) = finalize_metadata_labels(forced, &mut forced_passes).unwrap()
        else {
            panic!("expected Matrix");
        };
        assert!(
            forced_passes > 0,
            "forcing drop_name must exercise the full merge pass, not the skip"
        );
        assert_eq!(
            sc.len(),
            fp.len(),
            "short-circuit and full pass disagree on series count"
        );
        for (short, full) in sc.iter().zip(&fp) {
            assert_eq!(
                short.labels, full.labels,
                "short-circuit vs full-pass labels diverge"
            );
            assert_eq!(
                short.metric_name, full.metric_name,
                "short-circuit vs full-pass metric_name diverge"
            );
            assert_eq!(
                short.points, full.points,
                "short-circuit vs full-pass points diverge"
            );
        }

        // --- full-pass branch: two `drop_name` series that share a POST-strip
        // --- identity with disjoint timestamps MUST merge into one series
        // --- with `__unit__` stripped, the name nulled, and the combined,
        // --- time-sorted points. Asserts the exact expected output so the
        // --- gate catches any change in what the full pass produces.
        let lbls = |unit: bool| {
            let mut pairs = vec![("job".to_string(), "a".to_string())];
            if unit {
                pairs.push(("__unit__".to_string(), "seconds".to_string()));
            }
            Labels::new(pairs)
        };
        let matrix = QueryValue::Matrix(vec![
            RangeSeries {
                labels: lbls(true),
                metric_name: Some("http_seconds".to_string()),
                drop_name: true,
                points: vec![Point::float(0, 1.0), Point::float(10_000, 2.0)],
            },
            RangeSeries {
                labels: lbls(true),
                metric_name: Some("http_seconds".to_string()),
                drop_name: true,
                points: vec![Point::float(20_000, 3.0)],
            },
        ]);
        let mut passes = 0u64;
        let QueryValue::Matrix(merged) = finalize_metadata_labels(matrix, &mut passes).unwrap()
        else {
            panic!("expected Matrix");
        };
        assert_eq!(
            passes, 1,
            "a drop_name matrix must run the full finalize Matrix merge pass"
        );
        assert_eq!(merged.len(), 1, "post-strip identical series must merge");
        assert_eq!(
            merged[0].labels,
            lbls(false),
            "__unit__ must be stripped from a dropped-name series"
        );
        assert_eq!(
            merged[0].metric_name, None,
            "a dropped name must be nulled by the full pass"
        );
        assert_eq!(
            merged[0].points,
            vec![(0, 1.0), (10_000, 2.0), (20_000, 3.0)],
            "merged points must be the combined, time-sorted union"
        );
    }

    /// Issue #88 (Δ4): the step-invariant cache is fresh per `evaluate`
    /// call — the same plan evaluated against different data reflects
    /// each call's own inputs (a leaked address-keyed cache would return
    /// the first call's frozen value for the second).
    #[test]
    fn the_step_invariant_cache_is_fresh_per_evaluate_call() {
        let expr = crate::parser::parse("abs(m{job=\"a\"} @ 30)").unwrap();
        let planned = plan(&expr, params(0, 20_000, 10_000)).unwrap();
        for want in [3.0, 7.0] {
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![series(1, &[("job", "a")], vec![float_at(30_000, -want)])],
            );
            let QueryValue::Matrix(matrix) = evaluate(&planned, &data).unwrap() else {
                panic!("expected Matrix");
            };
            assert_eq!(matrix.len(), 1);
            assert!(
                matrix[0].points.iter().all(|p| p.v == want),
                "want {want}: {:?}",
                matrix[0]
            );
        }
    }

    /// Issue #88 (review round 1, finding 3): the prepare walk is
    /// single-pass — over a left-deep chain of `n` additions (2n+1 plan
    /// nodes, none invariant, so the walk descends the whole chain) the
    /// classifier COMPUTES each node's verdict exactly once (memo hits
    /// excluded); the pre-review shape re-walked every suffix per level
    /// (≈ n²/2 ≫ 2n+1 computes).
    #[test]
    fn the_prepare_walk_classifies_each_node_once() {
        let depth = 60;
        let query = format!("m{}", " + 1".repeat(depth));
        let expr = crate::parser::parse(&query).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut classifier = crate::plan::StepInvariance::new(&planned.selectors);
        let mut caches = EvalCaches::default();
        let data = SeriesData::new();
        prepare_step_invariant(
            &planned.root,
            &planned.selectors,
            &EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap(),
            0,
            300_000,
            &mut caches,
            &mut classifier,
            NoNodes,
        )
        .unwrap();
        assert_eq!(
            classifier.computed,
            2 * depth as u64 + 1,
            "each of the 2n+1 nodes must be classified exactly once"
        );
    }

    /// Issue #88 (Δ1 negative control): the freeze needs an `@`-fixed
    /// expression — without one the aggregate is unmarked and the
    /// eval-time-dependent `k` still oscillates per step (`5 _ 5 _`,
    /// upstream-identical), and no genuine step-invariant eval happens.
    #[test]
    fn an_aggregate_without_at_is_not_marked_and_still_oscillates() {
        let expr = crate::parser::parse("topk(time() % 2, m{job=\"a\"})").unwrap();
        let planned = plan(&expr, params(1_000, 4_000, 1_000)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 5.0)])]);
        let (value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
        assert_eq!(counts.step_invariant_evals, 0);
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected Matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(
            matrix[0].points,
            vec![(1_000, 5.0), (3_000, 5.0)],
            "k oscillates 1,0,1,0 — only the odd-second steps emit"
        );
    }

    /// at_modifier.test:227-255's shape: a subquery `@` pointed at a
    /// data-free time returns empty — never panics (upstream note: "these
    /// were panicking before the fix").
    #[test]
    fn a_subquery_at_a_data_free_time_is_empty_not_a_panic() {
        for query in [
            "max_over_time(up[1h:1m] @ 1111111000)",
            "predict_linear(up[1h:1m] @ 1111111000, 0.1)",
            "rate(up[1h:1m] @ 1111111000)",
        ] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(1_111_111_000_000, 1_111_111_000_000, 0)).unwrap();
            let mut data = SeriesData::new();
            data.insert(
                0,
                vec![series(
                    1,
                    &[],
                    vec![float_at(0, 1.0), float_at(10_000, 2.0)],
                )],
            );
            match evaluate(&planned, &data).unwrap() {
                QueryValue::Vector(v) => assert!(v.is_empty(), "{query}: {v:?}"),
                other => panic!("{query}: expected Vector, got {other:?}"),
            }
        }
    }

    /// `last_over_time` over a subquery keeps the materialized series'
    /// own metric name (the selector-source path keeps the selector's) —
    /// the keeps-name rule survives the source generalization.
    #[test]
    fn last_over_time_over_a_subquery_keeps_the_inner_series_name() {
        let expr = crate::parser::parse("last_over_time(up[60s:10s])").unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 4.0)])]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].metric_name.as_deref(), Some("up"));
                assert_eq!(v[0].v, 4.0);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// Unary minus end-to-end (the adjudicated #83 fold): arithmetic-
    /// class — negated values, `__name__` dropped, labels kept; stacked
    /// unaries nest.
    #[test]
    fn unary_minus_negates_a_vector_and_drops_the_metric_name() {
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, 10.0)])]);
        for (query, want) in [("-up", -10.0), ("---up", -10.0), ("--up", 10.0)] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            match evaluate(&planned, &data).unwrap() {
                QueryValue::Vector(vector) => {
                    assert_eq!(vector.len(), 1, "{query}");
                    assert_eq!(vector[0].v, want, "{query}");
                    assert_eq!(
                        vector[0].metric_name, None,
                        "{query}: arithmetic drops __name__"
                    );
                    assert_eq!(vector[0].labels.get("job"), Some("a"), "{query}");
                }
                other => panic!("{query}: expected Vector, got {other:?}"),
            }
        }
    }

    // --- issue #85 (M6-08c): per-series names + the PROM-39 terminal
    // metadata strip ---

    /// AC6: a regex-`__name__` selector over multi-metric fetched data
    /// emits **per-series** metric names — the pre-#85 single-name
    /// synthesis from `sel.metric_name` is gone (the spec's name is
    /// `None` here, so the fallback is structurally inert).
    #[test]
    fn regex_name_selector_emits_per_series_metric_names() {
        let expr = crate::parser::parse(r#"{__name__=~"foo|bar"}"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                named_series("foo", 1, &[("job", "a")], vec![float_at(0, 1.0)]),
                named_series("bar", 2, &[("job", "a")], vec![float_at(0, 2.0)]),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                let mut names: Vec<Option<&str>> = vector
                    .iter()
                    .map(|smp| smp.metric_name.as_deref())
                    .collect();
                names.sort();
                assert_eq!(names, vec![Some("bar"), Some("foo")]);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// `strip_metadata_labels` drops `__type__`/`__unit__` iff the name
    /// was dropped — the unified name+metadata rule of upstream's
    /// terminal `cleanupMetricLabels`.
    #[test]
    fn strip_metadata_labels_drops_type_and_unit_iff_name_dropped() {
        let build = || {
            Labels::new(vec![
                ("__type__".to_string(), "counter".to_string()),
                ("__unit__".to_string(), "request".to_string()),
                ("job".to_string(), "api".to_string()),
            ])
        };
        let mut kept = build();
        strip_metadata_labels(false, &mut kept);
        assert_eq!(kept, build(), "kept name ⇒ metadata labels stay");
        let mut dropped = build();
        strip_metadata_labels(true, &mut dropped);
        assert_eq!(
            dropped,
            Labels::new(vec![("job".to_string(), "api".to_string())]),
            "dropped name ⇒ __type__/__unit__ stripped"
        );
    }

    /// The strip is terminal (root-only, the delayed-oracle timing —
    /// plan v3 Δ1): mid-tree the metadata labels stay in `Labels` so set-
    /// op matching sees the full signature (`type_and_unit.test:77`'s
    /// shape), and only the final output loses them.
    #[test]
    fn metadata_labels_match_mid_tree_and_strip_only_at_the_root() {
        let expr = crate::parser::parse("(m + 1) and m").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let sv = || {
            vec![named_series(
                "m",
                1,
                &[("__type__", "counter"), ("__unit__", "request"), ("l", "x")],
                vec![float_at(0, 5.0)],
            )]
        };
        let mut data = SeriesData::new();
        data.insert(0, sv());
        data.insert(1, sv());
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(vector) => {
                // Non-empty ⇒ the LHS (metadata kept mid-tree, name
                // dropped) matched the RHS on the full signature; a
                // per-node strip would have emptied this.
                assert_eq!(vector.len(), 1);
                assert_eq!(vector[0].v, 6.0);
                assert_eq!(vector[0].metric_name, None);
                assert_eq!(
                    vector[0].labels,
                    Labels::new(vec![("l".to_string(), "x".to_string())]),
                    "root strip removes __type__/__unit__ from the name-dropped output"
                );
            }
            other => panic!("expected Vector, got {other:?}"),
        }
        // Control: the bare selector keeps its name, so the metadata
        // labels survive the root cleanup untouched.
        let expr = crate::parser::parse("m").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, sv());
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Vector(v) => {
                assert_eq!(v[0].metric_name.as_deref(), Some("m"));
                assert_eq!(v[0].labels.get("__type__"), Some("counter"));
                assert_eq!(v[0].labels.get("__unit__"), Some("request"));
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// Plan v4 Δ1 (instant): two output samples whose identities collapse
    /// to one labelset after the terminal strip are a **hard error** with
    /// the pinned upstream message (`vec.ContainsSameLabelset()` →
    /// `errorf`, engine.go:4238).
    #[test]
    fn instant_metadata_collapse_is_the_upstream_duplicate_labelset_error() {
        let expr = crate::parser::parse("m + 0").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                named_series(
                    "m",
                    1,
                    &[("__type__", "counter"), ("l", "x")],
                    vec![float_at(0, 1.0)],
                ),
                named_series(
                    "m",
                    2,
                    &[("__type__", "gauge"), ("l", "x")],
                    vec![float_at(0, 2.0)],
                ),
            ],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(
            err.to_string(),
            "vector cannot contain metrics with the same labelset"
        );
    }

    /// Located regression pin for #69: `rate` retains each input series'
    /// name with `drop_name: true` under the delayed-name-removal model
    /// (#85/#86), so `sum by (__name__)` over two distinct-named `rate`
    /// outputs partitions into two name-dropped groups that BOTH strip to
    /// `{}` at finalization — the upstream duplicate-labelset error. This
    /// drives the full `rate → aggregate by(__name__) → finalize` chain
    /// through `evaluate()`: a bare `aggregate()`-only test would not be
    /// discriminating, since `group_key` already read `metric_name`
    /// correctly — the landed-#69 divergence lived in what `rate` used to
    /// emit (`None`), not in the grouping itself.
    #[test]
    fn sum_by_dunder_name_over_rate_of_distinct_names_is_the_duplicate_labelset_error() {
        let expr = crate::parser::parse("sum by (__name__) (rate({env=\"1\"}[10m]))").unwrap();
        let planned = plan(&expr, params(300_000, 300_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                named_series(
                    "metric_total",
                    1,
                    &[("env", "1")],
                    vec![float_at(1, 0.0), float_at(300_000, 30.0)],
                ),
                named_series(
                    "another_metric_total",
                    2,
                    &[("env", "1")],
                    vec![float_at(1, 0.0), float_at(300_000, 60.0)],
                ),
            ],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(
            err.to_string(),
            "vector cannot contain metrics with the same labelset"
        );
    }

    /// Plan v4 Δ1 (range): post-strip same-identity series **merge** when
    /// their timestamps are disjoint (upstream
    /// `mergeSeriesWithSameLabelset`) and **error** with the same message
    /// when any timestamp overlaps.
    #[test]
    fn range_metadata_collapse_merges_disjoint_timestamps_and_errors_on_overlap() {
        let expr = crate::parser::parse("m + 0").unwrap();
        let planned = plan(&expr, params(0, 300_000, 300_000)).unwrap();
        // Disjoint: counter-typed series only at step 0, gauge-typed only
        // at step 300s — one merged output series.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                named_series(
                    "m",
                    1,
                    &[("__type__", "counter"), ("l", "x")],
                    vec![float_at(0, 1.0)],
                ),
                named_series(
                    "m",
                    2,
                    &[("__type__", "gauge"), ("l", "x")],
                    vec![float_at(300_000, 2.0)],
                ),
            ],
        );
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(matrix) => {
                assert_eq!(
                    matrix.len(),
                    1,
                    "disjoint post-strip identities merge: {matrix:?}"
                );
                assert_eq!(matrix[0].points, vec![(0, 1.0), (300_000, 2.0)]);
                assert_eq!(
                    matrix[0].labels,
                    Labels::new(vec![("l".to_string(), "x".to_string())])
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
        // Overlap: both series present at step 0 (the 5m lookback keeps
        // the t=0 samples visible at step 300s too) — the merge finds a
        // duplicate timestamp and fails with the pinned message.
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![
                named_series(
                    "m",
                    1,
                    &[("__type__", "counter"), ("l", "x")],
                    vec![float_at(0, 1.0)],
                ),
                named_series(
                    "m",
                    2,
                    &[("__type__", "gauge"), ("l", "x")],
                    vec![float_at(0, 2.0)],
                ),
            ],
        );
        let err = evaluate(&planned, &data).unwrap_err();
        assert_eq!(
            err.to_string(),
            "vector cannot contain metrics with the same labelset"
        );
    }

    // --- issue #86 (M6-08d): delayed name removal + string results ---

    /// AC5 / plan v2 Δ2 Class B contract: the IMMEDIATE output of a
    /// name-dropping function retains the input name with
    /// `drop_name: true` (so downstream name readers still see it), and
    /// `evaluate()`'s terminal cleanup nulls it — the load-bearing named
    /// contract every `metric_name`-reading consumer relies on.
    #[test]
    fn a_name_dropping_function_retains_the_name_mid_tree_and_the_final_output_nulls_it() {
        let expr = crate::parser::parse("abs(up)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "a")], vec![float_at(0, -3.0)])]);

        // Mid-tree (one raw step, before finalize): retained + marked.
        let step = eval_step(
            &planned.root,
            &planned.selectors,
            &EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap(),
            0,
            crate::plan::DEFAULT_LOOKBACK_MS,
            &EvalCaches::default(),
            NoNodes,
        )
        .unwrap();
        let StepValue::Vector(vector) = step else {
            panic!("expected a vector step");
        };
        assert_eq!(vector[0].metric_name.as_deref(), Some("up"));
        assert!(vector[0].drop_name);

        // Final output: the terminal cleanup nulls the retained name.
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(vector[0].v, 3.0);
    }

    /// `label_replace` reads the RETAINED (to-be-dropped) name — the
    /// vendored `name_label_dropping.test:56-65` shapes: rewriting it
    /// into an ordinary label (name still dropped terminally) and
    /// re-writing `__name__` itself (drop verdict cleared).
    #[test]
    fn label_replace_reads_a_to_be_dropped_name_and_can_preserve_it() {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 0.0), float_at(60_000, 60.0)],
            )],
        );

        let expr = crate::parser::parse(
            r#"label_replace(rate(up[1m]), "my_name", "rate_$1", "__name__", "(.+)")"#,
        )
        .unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].labels.get("my_name"), Some("rate_up"));
        assert_eq!(vector[0].metric_name, None, "rate's drop still lands");

        let expr = crate::parser::parse(
            r#"label_replace(rate(up[1m]), "__name__", "rate_$1", "__name__", "(.+)")"#,
        )
        .unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(
            vector[0].metric_name.as_deref(),
            Some("rate_up"),
            "an explicit __name__ write clears the drop verdict"
        );
    }

    /// The 08c residual, fixed by keying the terminal cleanup on
    /// `drop_name`: `label_replace` DELETING `__name__` is an explicit
    /// write (not a drop), so `__type__`/`__unit__` must be RETAINED —
    /// while a genuine drop (`abs`) strips them.
    #[test]
    fn deleting_the_name_via_label_replace_retains_metadata_labels() {
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![named_series(
                "m",
                1,
                &[("__type__", "counter"), ("job", "a")],
                vec![float_at(0, 1.0)],
            )],
        );

        let expr = crate::parser::parse(r#"label_replace(m, "__name__", "", "", "")"#).unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(
            vector[0].metric_name, None,
            "the name was explicitly deleted"
        );
        assert_eq!(
            vector[0].labels.get("__type__"),
            Some("counter"),
            "an explicit delete is not a drop — metadata stays"
        );

        let expr = crate::parser::parse("abs(m)").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(
            vector[0].labels.get("__type__"),
            None,
            "a genuine drop strips metadata"
        );
    }

    /// Plan v2 Δ1: the range accumulator LATCHES `drop_name` at an
    /// identity's first step (upstream `rangeEval`'s seriess else-branch)
    /// — `(m > 0) or (m + 1)` alternates the per-step verdict for ONE
    /// identity, and the first step decides the output's name.
    #[test]
    fn range_drop_name_latches_at_the_identitys_first_step() {
        let expr = crate::parser::parse("(m > 0) or (m + 1)").unwrap();
        let planned = plan(&expr, params(0, 300_000, 300_000)).unwrap();
        // The same series feeds both operand selectors.
        let make_data = |samples: Vec<Sample>| {
            let mut data = SeriesData::new();
            for spec in &planned.selectors {
                data.insert(spec.id, vec![series(1, &[], samples.clone())]);
            }
            data
        };

        // First step passes the filter (drop_name=false latched) ⇒ the
        // name survives even though the second step came from the
        // name-dropping arithmetic arm.
        let data = make_data(vec![float_at(0, 1.0), float_at(300_000, -1.0)]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1, "{m:?}");
                assert_eq!(m[0].metric_name.as_deref(), Some("m"));
                assert_eq!(m[0].points, vec![(0, 1.0), (300_000, 0.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }

        // First step comes from the arithmetic arm (drop_name=true
        // latched) ⇒ the name is nulled for the whole series.
        let data = make_data(vec![float_at(0, -1.0), float_at(300_000, 1.0)]);
        match evaluate(&planned, &data).unwrap() {
            QueryValue::Matrix(m) => {
                assert_eq!(m.len(), 1, "{m:?}");
                assert_eq!(m[0].metric_name, None);
                assert_eq!(m[0].points, vec![(0, 0.0), (300_000, 1.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Review round 1 gap (a): the SUBQUERY materialization latches
    /// `drop_name` at an identity's first inner-grid step, exactly like
    /// the outer range accumulator — observed through `last_over_time`
    /// (name-keeping, ORs the input verdict): the inner
    /// `(m > 0) or (m + 1)` alternates its per-step verdict across the
    /// grid, and the FIRST grid step decides whether the output keeps
    /// the name. A per-step fold (or last-step-wins) implementation
    /// flips one of the two cases.
    #[test]
    fn subquery_materialization_latches_drop_name_at_the_first_inner_grid_step() {
        let expr = crate::parser::parse("last_over_time(((m > 0) or (m + 1))[4m:2m])").unwrap();
        let planned = plan(&expr, params(240_000, 240_000, 0)).unwrap();
        let make_data = |samples: Vec<Sample>| {
            let mut data = SeriesData::new();
            for spec in &planned.selectors {
                data.insert(spec.id, vec![series(1, &[], samples.clone())]);
            }
            data
        };

        // Inner grid = {120s, 240s}. First grid step takes the filter
        // branch (drop_name=false latched) ⇒ last_over_time's input
        // verdict is false ⇒ the name survives, even though the LAST
        // grid step came from the name-dropping arithmetic branch.
        let data = make_data(vec![float_at(120_000, 1.0), float_at(240_000, -1.0)]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name.as_deref(), Some("m"));
        assert_eq!(
            vector[0].v, 0.0,
            "last grid point is the arithmetic branch's m+1"
        );

        // First grid step takes the arithmetic branch (drop_name=true
        // latched) ⇒ the name drops, even though the LAST grid step was
        // the name-keeping filter branch.
        let data = make_data(vec![float_at(120_000, -1.0), float_at(240_000, 1.0)]);
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].metric_name, None);
        assert_eq!(
            vector[0].v, 1.0,
            "last grid point is the filter branch's pass-through"
        );
    }

    /// Review round 1 gap (b), end-to-end companion of the binop
    /// direct-call test: a vector-scalar FILTER comparison over an
    /// already-drop-marked input (`rate`) propagates the verdict — the
    /// final output must NOT resurrect the retained name.
    #[test]
    fn filter_comparison_over_a_drop_marked_input_still_drops_the_name_terminally() {
        let expr = crate::parser::parse("rate(up[1m]) > 0").unwrap();
        let planned = plan(&expr, params(60_000, 60_000, 0)).unwrap();
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[],
                vec![float_at(1, 0.0), float_at(60_000, 60.0)],
            )],
        );
        let vector = instant_vector(evaluate(&planned, &data).unwrap());
        assert_eq!(vector.len(), 1, "the comparison passes (rate > 0)");
        assert_eq!(
            vector[0].metric_name, None,
            "the filter pass-through carries rate's drop verdict — a forced \
             drop_name=false would leak the retained name here"
        );
    }

    /// AC4: a top-level string literal evaluates to
    /// [`QueryValue::String`] (parens transparent); nested strings stay
    /// rejected; string-typed range queries are rejected at plan time.
    #[test]
    fn a_top_level_string_literal_evaluates_to_a_string_value() {
        for query in ["\"Foo\"", "(\"Foo\")"] {
            let expr = crate::parser::parse(query).unwrap();
            let planned = plan(&expr, params(0, 0, 0)).unwrap();
            match evaluate(&planned, &SeriesData::new()).unwrap() {
                QueryValue::String(got) => assert_eq!(got, "Foo", "{query}"),
                other => panic!("{query}: expected String, got {other:?}"),
            }
        }
        let expr = crate::parser::parse("\"\"").unwrap();
        let planned = plan(&expr, params(0, 0, 0)).unwrap();
        assert_eq!(
            evaluate(&planned, &SeriesData::new()).unwrap(),
            QueryValue::String(String::new())
        );

        let expr = crate::parser::parse("\"Foo\"").unwrap();
        let err = plan(&expr, params(0, 60_000, 60_000)).unwrap_err();
        assert!(
            err.to_string().contains("range query"),
            "string range queries are a plan-time rejection: {err}"
        );
    }

    /// Issue #93 acceptance criteria 1-3: a pre-armed [`CancelToken`]
    /// short-circuits evaluation with `Err(PromqlError::Cancelled)`, never
    /// a partial/complete `Ok`. Non-vacuous: removing the range-step
    /// checkpoint turns the first case's assertion into a failing `Ok(..)`
    /// match. The `never()` token (what [`evaluate`] uses) is unaffected —
    /// the same plans/data still complete normally, proving the default
    /// path is unchanged.
    #[test]
    fn a_pre_armed_cancel_token_short_circuits_the_range_step_checkpoint() {
        let armed = CancelToken::new(Arc::new(AtomicBool::new(true)));

        let expr = crate::parser::parse("up").unwrap();
        let range_plan = plan(&expr, params(0, 60_000, 10_000)).unwrap();
        let mut range_data = SeriesData::new();
        range_data.insert(
            0,
            vec![series(
                1,
                &[("job", "a")],
                vec![float_at(0, 1.0), float_at(60_000, 2.0)],
            )],
        );
        assert!(
            matches!(
                evaluate_cancellable(&range_plan, &range_data, armed),
                Err(PromqlError::Cancelled)
            ),
            "a pre-armed token must short-circuit the range-step loop"
        );
        assert!(
            matches!(
                evaluate(&range_plan, &range_data),
                Ok(QueryValue::Matrix(_))
            ),
            "the never() token (evaluate's shape) must still complete the same plan"
        );
    }

    /// Issue #93 acceptance criterion 2 — isolates the subquery
    /// inner-grid checkpoint (`:1103`, inside `prepare_subquery`) from the
    /// stepping-phase checkpoints (`:159-160`/`:214`): calling
    /// `prepare_subqueries` directly (rather than through
    /// `evaluate_cancellable`) means no downstream checkpoint can mask an
    /// absent grid-loop check — the stepping phase this plan would
    /// otherwise reach is never invoked here. `inner_evals == 0` on the
    /// `Err` additionally proves the loop bailed on its FIRST grid point,
    /// not after materializing some/all of the grid. Non-vacuous: with the
    /// checkpoint removed, `prepare_subqueries` returns `Ok(())` and
    /// `inner_evals == 12` (the full union grid), failing both assertions.
    #[test]
    fn a_pre_armed_cancel_token_short_circuits_the_subquery_grid_checkpoint() {
        let armed = CancelToken::new(Arc::new(AtomicBool::new(true)));

        let expr = crate::parser::parse("sum_over_time(up[60s:10s])").unwrap();
        let sq_plan = plan(&expr, params(0, 0, 0)).unwrap();
        let mut sq_data = SeriesData::new();
        let samples: Vec<Sample> = (0..=12).map(|k| float_at(k * 10_000, 1.0)).collect();
        sq_data.insert(0, vec![series(1, &[("job", "a")], samples)]);

        let mut caches = EvalCaches {
            cancel: armed,
            ..EvalCaches::default()
        };
        let mut inner_evals = 0u64;
        let mut classifier = crate::plan::StepInvariance::new(&sq_plan.selectors);
        let err = prepare_subqueries(
            &sq_plan.root,
            &sq_plan.selectors,
            &EvalData::new(&sq_plan.selectors, &sq_data, &CancelToken::never()).unwrap(),
            StepGrid::Dense(Horizon {
                start_ms: sq_plan.params.start_ms,
                end_ms: sq_plan.params.end_ms,
                step_ms: sq_plan.params.step_ms,
            }),
            sq_plan.params.lookback_ms,
            &mut caches,
            &mut inner_evals,
            &mut classifier,
            NoNodes,
        )
        .expect_err("a pre-armed token must short-circuit the subquery inner-grid loop");
        assert!(matches!(err, PromqlError::Cancelled));
        assert_eq!(
            inner_evals, 0,
            "the grid loop must bail on its first point, not after materializing the grid"
        );

        // The never() token (evaluate's shape) still completes the same
        // plan end-to-end.
        assert!(
            evaluate(&sq_plan, &sq_data).is_ok(),
            "the never() token must still complete the subquery plan"
        );
    }

    // -- issue #579: an aggregate node the database already answered --

    /// The `self_pos` of the first `Aggregate` node in written order.
    fn first_aggregate_pos(expr: &PlanExpr) -> usize {
        match expr {
            PlanExpr::Aggregate { self_pos, .. } => *self_pos,
            PlanExpr::Binary { lhs, .. } => first_aggregate_pos(lhs),
            other => panic!("no aggregate on the left spine of {other:?}"),
        }
    }

    fn pushed_sample(mode: &str, t_ms: i64, value: f64) -> InstantSample {
        InstantSample {
            labels: Labels::new([("mode".to_string(), mode.to_string())]),
            metric_name: Some("m".to_string()),
            drop_name: true,
            t_ms,
            v: value,
            h: None,
        }
    }

    /// A pushed node answers for its `Aggregate` at every step, and the
    /// selector under it is not read: the fetched series below would give
    /// a different `rate`, and the answer is the pushed one, divided.
    #[test]
    fn a_pushed_aggregate_answers_from_the_database_at_every_step() {
        let planned = plan(
            &crate::parser::parse("sum by (mode) (rate(m[5m])) / 2").expect("parse"),
            params(0, 120_000, 60_000),
        )
        .expect("plan");
        let mut data = SeriesData::new();
        data.insert(
            0,
            vec![series(
                1,
                &[("mode", "user")],
                (0..20)
                    .map(|k| Sample::float(-300_000 + k * 15_000, 1e6 * k as f64))
                    .collect(),
            )],
        );
        data.insert_pushed(
            first_aggregate_pos(&planned.root),
            PushedNode {
                start_ms: 0,
                step_ms: 60_000,
                answer: crate::value::NodeAnswer::Steps(vec![
                    vec![pushed_sample("user", 0, 10.0)],
                    vec![],
                    vec![pushed_sample("user", 120_000, 30.0)],
                ]),
                annotations: Annotations::new(),
            },
        );
        let QueryValue::Matrix(matrix) = evaluate(&planned, &data).expect("evaluate") else {
            panic!("a range query answers a matrix");
        };
        assert_eq!(matrix.len(), 1, "one group: {matrix:?}");
        assert_eq!(
            matrix[0].labels,
            Labels::new([("mode".to_string(), "user".to_string())])
        );
        assert_eq!(matrix[0].metric_name, None, "the division drops the name");
        let points: Vec<(i64, u64)> = matrix[0]
            .points
            .iter()
            .map(|p| (p.t_ms, p.v.to_bits()))
            .collect();
        assert_eq!(
            points,
            vec![(0, 5.0f64.to_bits()), (120_000, 15.0f64.to_bits())],
            "the pushed values, divided, and a gap where the node had no group"
        );
    }

    /// The plan of `sum(rate(x[12m]))` from 240 s to 2400 s at 240 s,
    /// filled at 720 s until 2160 s, as U1 reads it.
    fn u1_plan() -> crate::plan::QueryPlan {
        let mut planned = plan(
            &crate::parser::parse("sum(rate(x[12m]))").expect("parse"),
            params(240_000, 2_400_000, 240_000),
        )
        .expect("plan");
        for sel in &mut planned.selectors {
            sel.fill = Some(crate::plan::SelectorFill {
                width_ms: 720_000,
                until_ms: 2_160_000,
                tail_range_ms: Some(720_000),
            });
        }
        planned
    }

    /// A pushed node on the grid `start_ms + k × step_ms`, one value a step,
    /// labelled as `sum` without grouping answers.
    fn u1_node(start_ms: i64, step_ms: i64, values: &[f64]) -> PushedNode {
        PushedNode {
            start_ms,
            step_ms,
            answer: crate::value::NodeAnswer::Steps(
                values
                    .iter()
                    .enumerate()
                    .map(|(key, value)| {
                        vec![InstantSample {
                            labels: Labels::new(Vec::<(String, String)>::new()),
                            metric_name: None,
                            drop_name: true,
                            t_ms: start_ms + key as i64 * step_ms,
                            v: *value,
                            h: None,
                        }]
                    })
                    .collect(),
            ),
            annotations: Annotations::new(),
        }
    }

    /// The one series of a matrix answer, as `(t, value)`.
    fn u1_points(value: &QueryValue) -> Vec<(i64, f64)> {
        let QueryValue::Matrix(matrix) = value else {
            panic!("a range query answers a matrix: {value:?}");
        };
        assert_eq!(matrix.len(), 1, "one series: {matrix:?}");
        matrix[0].points.iter().map(|p| (p.t_ms, p.v)).collect()
    }

    /// A counter rising by 1 every 15 s from 0 ms to 2400 s.
    fn u1_samples() -> Vec<Sample> {
        (0..=160)
            .map(|i| Sample::float(i * 15_000, i as f64))
            .collect()
    }

    /// **U1 (issue #18 part 2b): a filled query reads each read's pushed
    /// node.** The steps up to the last bucket end take the bucket-ends
    /// read's node at their bucket; a later step takes the second read's
    /// node. A read without a node is evaluated from that read's series.
    #[test]
    fn a_filled_query_reads_each_reads_pushed_node() {
        let planned = u1_plan();
        let pos = first_aggregate_pos(&planned.root);
        // Case 1: both reads pushed.
        let mut data = SeriesData::new();
        data.insert_pushed(pos, u1_node(720_000, 720_000, &[1.0, 2.0, 3.0]));
        let mut tail = SeriesData::new();
        tail.insert_pushed(pos, u1_node(2_400_000, 240_000, &[9.0]));
        data.take_as_tail(tail, 2_400_000);
        let got = evaluate(&planned, &data);
        assert!(got.is_ok(), "case 1: {got:?}");
        let want: Vec<(i64, f64)> = [1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 3.0, 3.0, 3.0, 9.0]
            .iter()
            .enumerate()
            .map(|(k, v)| (240_000 * (k as i64 + 1), *v))
            .collect();
        assert_eq!(u1_points(&got.expect("case 1")), want, "case 1");

        // Case 2: the second read has no node, only its series.
        let mut data = SeriesData::new();
        data.insert_pushed(pos, u1_node(720_000, 720_000, &[1.0, 2.0, 3.0]));
        let mut tail = SeriesData::new();
        tail.insert(0, vec![series(1, &[("job", "x")], u1_samples())]);
        data.take_as_tail(tail, 2_400_000);
        let got = evaluate(&planned, &data);
        assert!(got.is_ok(), "case 2: {got:?}");
        let points = u1_points(&got.expect("case 2"));
        let instant = plan(
            &crate::parser::parse("sum(rate(x[12m]))").expect("parse"),
            params(2_400_000, 2_400_000, 0),
        )
        .expect("plan");
        let mut alone = SeriesData::new();
        alone.insert(0, vec![series(1, &[("job", "x")], u1_samples())]);
        let QueryValue::Vector(vector) = evaluate(&instant, &alone).expect("instant") else {
            panic!("an instant query answers a vector");
        };
        assert_eq!(
            points.last().map(|p| (p.0, p.1.to_bits())),
            Some((2_400_000, vector[0].v.to_bits())),
            "case 2: the last step from the second read's series"
        );
        assert_eq!(
            points[..9].iter().map(|p| p.1).collect::<Vec<_>>(),
            want[..9].iter().map(|p| p.1).collect::<Vec<_>>(),
            "case 2: the bucket ends"
        );

        // Case 3: the first read has no node, only its series; the second
        // read's node answers the last step.
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "x")], u1_samples())]);
        let mut tail = SeriesData::new();
        tail.insert_pushed(pos, u1_node(2_400_000, 240_000, &[9.0]));
        data.take_as_tail(tail, 2_400_000);
        let got = evaluate(&planned, &data);
        assert!(got.is_ok(), "case 3: {got:?}");
        let points = u1_points(&got.expect("case 3"));
        let mut plain = SeriesData::new();
        plain.insert(0, vec![series(1, &[("job", "x")], u1_samples())]);
        plain.take_as_tail(SeriesData::new(), 2_400_000);
        let without = u1_points(&evaluate(&planned, &plain).expect("no node"));
        let bits = |p: &[(i64, f64)]| p.iter().map(|(t, v)| (*t, v.to_bits())).collect::<Vec<_>>();
        assert_eq!(
            bits(&points[..points.len() - 1]),
            bits(&without),
            "case 3: the bucket ends as with no node at all"
        );
        assert_eq!(
            points.last(),
            Some(&(2_400_000, 9.0)),
            "case 3: the last step"
        );
    }

    /// A pushed node is never read at a time off its own grid: that would
    /// answer from a different step. It is an error, not an empty vector.
    #[test]
    fn a_pushed_node_read_off_its_grid_is_an_error() {
        let planned = plan(
            &crate::parser::parse("sum by (mode) (rate(m[5m]))").expect("parse"),
            params(0, 0, 0),
        )
        .expect("plan");
        let mut data = SeriesData::new();
        data.insert_pushed(
            first_aggregate_pos(&planned.root),
            PushedNode {
                start_ms: 1_000,
                step_ms: 1,
                answer: crate::value::NodeAnswer::Steps(vec![vec![pushed_sample(
                    "user", 1_000, 1.0,
                )]]),
                annotations: Annotations::new(),
            },
        );
        assert!(
            evaluate(&planned, &data).is_err(),
            "an instant query at 0 against a node whose one point is at 1000"
        );
    }

    /// The annotations the database-side node carries reach the answer.
    #[test]
    fn a_pushed_nodes_annotations_reach_the_answer() {
        let planned = plan(
            &crate::parser::parse("max by (mode) (m)").expect("parse"),
            params(0, 0, 0),
        )
        .expect("plan");
        let mut annotations = Annotations::new();
        annotations.info_at(
            0,
            crate::annotations::messages::histogram_ignored_in_aggregation_info("max"),
        );
        let mut data = SeriesData::new();
        data.insert_pushed(
            first_aggregate_pos(&planned.root),
            PushedNode {
                start_ms: 0,
                step_ms: 1,
                answer: crate::value::NodeAnswer::Steps(vec![vec![pushed_sample("user", 0, 1.0)]]),
                annotations,
            },
        );
        let (value, annos) = super::evaluate(&planned, &data).expect("evaluate");
        let QueryValue::Vector(vector) = value else {
            panic!("an instant query answers a vector");
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(
            annos.base_messages().1,
            vec!["PromQL info: ignored histogram in max aggregation"]
        );
    }

    /// The one instant value of `query` at 600 s over `samples`, with the
    /// first selector's range set to `read` when given: the float, or the
    /// histogram's count and sum.
    fn at_600(query: &str, read: Option<i64>, samples: &[Sample]) -> (f64, Option<(f64, f64)>) {
        let mut planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(600_000, 600_000, 0),
        )
        .expect("plan");
        if let Some(read_ms) = read {
            planned.selectors[0].range_ms = Some(read_ms);
        }
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "x")], samples.to_vec())]);
        match evaluate(&planned, &data).expect("evaluate") {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1, "{query}: one sample");
                (v[0].v, v[0].h.as_ref().map(|h| (h.count, h.sum)))
            }
            other => panic!("{query}: expected a vector, got {other:?}"),
        }
    }

    /// **U7 (issue #18): a rounded `increase` is scaled to the range
    /// asked.** `x` rises by 1 every 15 s from 0. `increase(x[2m15s])`
    /// read over 5 m is `rate(x[5m]) × 135`, 9; a rounded `rate` is
    /// `rate(x[5m])`. A native histogram whose count and sum rise the same
    /// way scales both.
    #[test]
    fn a_rounded_increase_is_scaled_to_the_range_asked() {
        let close = |a: f64, b: f64| (a - b).abs() <= 1e-12 * b.abs().max(1.0);
        let floats: Vec<Sample> = (0..=40).map(|i| float_at(i * 15_000, i as f64)).collect();
        let (five, _) = at_600("rate(x[5m])", None, &floats);
        let (rate, _) = at_600("rate(x[2m15s])", Some(300_000), &floats);
        assert_eq!(
            rate.to_bits(),
            five.to_bits(),
            "a rounded rate is rate(x[5m])"
        );
        let (inc, _) = at_600("increase(x[2m15s])", Some(300_000), &floats);
        assert!(
            close(inc, five * 135.0),
            "increase {inc} against rate × 135 {}",
            five * 135.0
        );
        assert!(close(inc, 9.0), "increase {inc}");
        let hists: Vec<Sample> = (0..=40u64)
            .map(|i| count_hist(i as i64 * 15_000, i))
            .collect();
        let (_, histogram) = at_600("increase(x[2m15s])", Some(300_000), &hists);
        let (count, sum) = histogram.expect("a histogram");
        assert!(
            close(count, 9.0) && close(sum, 9.0),
            "count {count}, sum {sum}"
        );
    }

    /// The plan of `query` on the grid `(120 s, 2400 s, 120 s)`, every selector
    /// filled at 720 s until 2160 s, read at its bucket ends over `range`
    /// and after them over `tail_range`; `first` is every selector's first
    /// read and `second` its second. Evaluated.
    fn filled(
        query: &str,
        range: Option<i64>,
        tail_range: Option<i64>,
        first: &[Sample],
        second: &[Sample],
    ) -> QueryValue {
        let (planned, data) = filled_input(query, range, tail_range, first, second);
        evaluate(&planned, &data).expect("evaluate")
    }

    /// [`filled`]'s plan and data, before evaluation (issue #795).
    fn filled_input(
        query: &str,
        range: Option<i64>,
        tail_range: Option<i64>,
        first: &[Sample],
        second: &[Sample],
    ) -> (QueryPlan, SeriesData) {
        let mut planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(120_000, 2_400_000, 120_000),
        )
        .expect("plan");
        let (mut data, mut tail) = (SeriesData::new(), SeriesData::new());
        for sel in &mut planned.selectors {
            sel.range_ms = range;
            sel.fill = Some(crate::plan::SelectorFill {
                width_ms: 720_000,
                until_ms: 2_160_000,
                tail_range_ms: tail_range,
            });
            data.insert(sel.id, vec![series(1, &[("job", "x")], first.to_vec())]);
            tail.insert(sel.id, vec![series(1, &[("job", "x")], second.to_vec())]);
        }
        data.take_as_tail(tail, 2_280_000);
        (planned, data)
    }

    /// The 20 times of [`filled`]'s grid.
    fn filled_times() -> Vec<i64> {
        (1..=20).map(|k| k * 120_000).collect()
    }

    /// **U11 (issue #18): a filled selector reads the bucket that holds
    /// each step.** `max_over_time(x[2m])` read over 720 s at the bucket
    /// ends: the six steps of each bucket take its maximum; the two steps
    /// after 2160 s are read at their own times from the second read.
    #[test]
    fn a_filled_selector_reads_the_bucket_that_holds_each_step() {
        let value = filled(
            "max_over_time(x[2m])",
            Some(720_000),
            Some(120_000),
            &[
                float_at(600_000, 1.0),
                float_at(1_400_000, 2.0),
                float_at(2_100_000, 3.0),
            ],
            &[float_at(2_250_000, 9.0), float_at(2_390_000, 10.0)],
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("a range query answers a matrix: {value:?}");
        };
        assert_eq!(matrix.len(), 1, "one series: {matrix:?}");
        let got: Vec<(i64, f64)> = matrix[0].points.iter().map(|p| (p.t_ms, p.v)).collect();
        let want: Vec<(i64, f64)> = filled_times()
            .into_iter()
            .map(|t_ms| {
                let level_value = if t_ms <= 720_000 {
                    1.0
                } else if t_ms <= 1_440_000 {
                    2.0
                } else if t_ms <= 2_160_000 {
                    3.0
                } else if t_ms == 2_280_000 {
                    9.0
                } else {
                    10.0
                };
                (t_ms, level_value)
            })
            .collect();
        assert_eq!(got, want, "each step takes the bucket that holds it");
    }

    /// **U13 (issue #18): the first step latches the name across both
    /// reads.** `(m > 0) or (m + 1)` filled as U11: the bucket-end steps
    /// keep `m` by the filter, the later two drop it by the arithmetic; one
    /// series, the first step's verdict kept.
    #[test]
    fn the_first_step_latches_the_name_across_both_reads() {
        let value = filled(
            "(m > 0) or (m + 1)",
            None,
            None,
            &[
                float_at(600_000, 1.0),
                float_at(1_400_000, 1.0),
                float_at(2_100_000, 1.0),
            ],
            &[float_at(2_250_000, -5.0), float_at(2_390_000, -5.0)],
        );
        let QueryValue::Matrix(matrix) = value else {
            panic!("a range query answers a matrix: {value:?}");
        };
        assert_eq!(matrix.len(), 1, "one series: {matrix:?}");
        assert_eq!(
            matrix[0].metric_name.as_deref(),
            Some("m"),
            "the first step's verdict keeps the name: {matrix:?}"
        );
        let got: Vec<(i64, f64)> = matrix[0].points.iter().map(|p| (p.t_ms, p.v)).collect();
        let want: Vec<(i64, f64)> = filled_times()
            .into_iter()
            .map(|t| (t, if t <= 2_160_000 { 1.0 } else { -4.0 }))
            .collect();
        assert_eq!(got, want);
    }

    /// The one instant value of `query` at 720 s over `samples`, with the
    /// first selector's range set to `read`: the float, or the histogram's
    /// count and sum.
    fn at_720(query: &str, read: Option<i64>, samples: &[Sample]) -> (f64, Option<(f64, f64)>) {
        let mut planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(720_000, 720_000, 0),
        )
        .expect("plan");
        if let Some(read_ms) = read {
            planned.selectors[0].range_ms = Some(read_ms);
        }
        let mut data = SeriesData::new();
        data.insert(0, vec![series(1, &[("job", "x")], samples.to_vec())]);
        match evaluate(&planned, &data).expect("evaluate") {
            QueryValue::Vector(v) => {
                assert_eq!(v.len(), 1, "{query}: one sample");
                (v[0].v, v[0].h.as_ref().map(|h| (h.count, h.sum)))
            }
            other => panic!("{query}: expected a vector, got {other:?}"),
        }
    }

    /// **U12 (issue #18): a widened `sum_over_time` is scaled to the range
    /// asked.** `x` rises by 1 every 15 s from 0; `sum_over_time(x[2m])`
    /// read over 720 s is `sum_over_time(x[12m]) × 120 / 720`, a native
    /// histogram's count and sum the same.
    #[test]
    fn a_widened_sum_over_time_is_scaled_to_the_range_asked() {
        let close = |a: f64, b: f64| (a - b).abs() <= 1e-12 * b.abs().max(1.0);
        let scale = 120_000.0 / 720_000.0;
        let floats: Vec<Sample> = (0..=48).map(|i| float_at(i * 15_000, i as f64)).collect();
        let (twelve, _) = at_720("sum_over_time(x[12m])", None, &floats);
        let (sum, _) = at_720("sum_over_time(x[2m])", Some(720_000), &floats);
        assert!(
            close(sum, twelve * scale),
            "sum {sum} against sum_over_time(x[12m]) × 120 / 720 {}",
            twelve * scale
        );
        let hists: Vec<Sample> = (0..=48u64)
            .map(|i| count_hist(i as i64 * 15_000, i))
            .collect();
        let (_, h12) = at_720("sum_over_time(x[12m])", None, &hists);
        let (c12, s12) = h12.expect("a histogram");
        let (_, histogram) = at_720("sum_over_time(x[2m])", Some(720_000), &hists);
        let (count, sum) = histogram.expect("a histogram");
        assert!(
            close(count, c12 * scale) && close(sum, s12 * scale),
            "count {count} against {}, sum {sum} against {}",
            c12 * scale,
            s12 * scale
        );
    }

    // -- issue #795: a plain selector at the root of a range query is
    //    answered series by series --

    /// `single_histogram()` as a float histogram.
    fn h1() -> pulsus_model::FloatHistogram {
        single_histogram().to_float()
    }

    /// [`h1`] with `sum = 6.0`.
    fn h2() -> pulsus_model::FloatHistogram {
        let mut histogram = h1();
        histogram.sum = 6.0;
        histogram
    }

    /// The plan of `query` on `plan_params` over one selector's series.
    fn planned_over(
        query: &str,
        plan_params: PlanParams,
        series: Vec<FetchedSeries>,
    ) -> (QueryPlan, SeriesData) {
        let planned = plan(&crate::parser::parse(query).unwrap(), plan_params).expect("plan");
        let mut data = SeriesData::new();
        data.insert(0, series);
        (planned, data)
    }

    /// T3's input: two names sharing `{job=x}`, a histogram turning into a
    /// float, a stale marker, and a series with no sample in range.
    fn identities_input() -> (QueryPlan, SeriesData) {
        let stale = f64::from_bits(STALE_NAN_BITS);
        planned_over(
            r#"{__name__=~"a|b"}"#,
            params(0, 300_000, 60_000),
            vec![
                named_series(
                    "a",
                    1,
                    &[("job", "x")],
                    vec![float_at(0, 1.0), float_at(120_000, 2.0)],
                ),
                named_series(
                    "b",
                    2,
                    &[("job", "x")],
                    vec![float_at(60_000, 5.0), float_at(180_000, stale)],
                ),
                named_series(
                    "a",
                    3,
                    &[("job", "y")],
                    vec![Sample::hist(0, h1()), float_at(240_000, 7.0)],
                ),
                named_series("a", 4, &[("job", "z")], vec![float_at(-400_000, 1.0)]),
            ],
        )
    }

    /// T4's input.
    fn filled_float_input() -> (QueryPlan, SeriesData) {
        filled_input(
            "x",
            None,
            None,
            &[
                float_at(600_000, 1.0),
                float_at(1_400_000, 2.0),
                float_at(2_100_000, 3.0),
            ],
            &[float_at(2_250_000, 9.0)],
        )
    }

    /// T5's input.
    fn filled_hist_input() -> (QueryPlan, SeriesData) {
        filled_input(
            "x",
            None,
            None,
            &[
                Sample::hist(600_000, h1()),
                Sample::hist(1_400_000, h2()),
                float_at(2_100_000, 3.0),
            ],
            &[Sample::hist(2_250_000, h1())],
        )
    }

    /// T2's fourth input: `-0.0`, a NaN that is not a stale marker, `0.0`.
    fn signed_zero_input() -> (QueryPlan, SeriesData) {
        planned_over(
            "x",
            params(0, 120_000, 60_000),
            vec![series(
                1,
                &[("job", "a")],
                vec![
                    float_at(0, -0.0),
                    float_at(60_000, f64::NAN),
                    float_at(120_000, 0.0),
                ],
            )],
        )
    }

    /// A one-sample series at 0 s, the input of T1 (a), (c), (d), (e).
    fn one_sample() -> Vec<FetchedSeries> {
        vec![series(1, &[("job", "a")], vec![float_at(0, 1.0)])]
    }

    /// A matrix projected to bits: per series `(labels, metric_name,
    /// drop_name)`, per point `(t_ms, v.to_bits(), h.is_some())`.
    #[allow(clippy::type_complexity)]
    fn bits(value: &QueryValue) -> Vec<(Labels, Option<String>, bool, Vec<(i64, u64, bool)>)> {
        let QueryValue::Matrix(matrix) = value else {
            panic!("a range query answers a matrix: {value:?}");
        };
        matrix
            .iter()
            .map(|range_series| {
                (
                    range_series.labels.clone(),
                    range_series.metric_name.clone(),
                    range_series.drop_name,
                    range_series
                        .points
                        .iter()
                        .map(|p| (p.t_ms, p.v.to_bits(), p.h.is_some()))
                        .collect(),
                )
            })
            .collect()
    }

    /// **T1 (issue #795): a plain selector range is answered series by
    /// series**, and nothing else is.
    #[test]
    fn a_plain_selector_range_is_answered_series_by_series() {
        let cases: Vec<(&str, (QueryPlan, SeriesData), u64)> = vec![
            (
                "(a) x over a range",
                planned_over("x", params(0, 600_000, 60_000), one_sample()),
                1,
            ),
            ("(b) T3's input", identities_input(), 1),
            (
                "(c) rate(x[5m])",
                planned_over("rate(x[5m])", params(0, 600_000, 60_000), one_sample()),
                0,
            ),
            (
                "(d) x @ 300",
                planned_over("x @ 300", params(0, 600_000, 60_000), one_sample()),
                0,
            ),
            (
                "(e) x at one instant",
                planned_over("x", params(0, 0, 0), one_sample()),
                0,
            ),
        ];
        for (name, (planned, data), want) in cases {
            let (_value, counts, _annotations) = evaluate_counted(&planned, &data).unwrap();
            assert_eq!(
                counts.direct_selector_ranges, want,
                "{name}: direct_selector_ranges"
            );
        }
    }

    /// **T2 (issue #795): the direct route and the step loop agree**, bit
    /// for bit, `-0.0` and NaN included.
    #[test]
    fn the_direct_route_and_the_step_loop_agree() {
        let inputs = [
            ("T3", identities_input()),
            ("T4", filled_float_input()),
            ("T5", filled_hist_input()),
            ("signed zero and NaN", signed_zero_input()),
        ];
        for (name, (planned, data)) in inputs {
            let direct = evaluate(&planned, &data).expect("evaluate");
            let (stepped, _, _) = evaluate_step_loop(&planned, &data).expect("step loop");
            assert_eq!(bits(&direct), bits(&stepped), "{name}: the two routes");
            let (QueryValue::Matrix(direct_matrix), QueryValue::Matrix(stepped_matrix)) =
                (&direct, &stepped)
            else {
                panic!("{name}: both answer a matrix");
            };
            for (direct_series, stepped_series) in direct_matrix.iter().zip(stepped_matrix) {
                for (direct_point, stepped_point) in
                    direct_series.points.iter().zip(&stepped_series.points)
                {
                    if let (Some(hp), Some(hq)) = (&direct_point.h, &stepped_point.h) {
                        assert!(hp.bits_eq(hq), "{name}: histogram at {}", direct_point.t_ms);
                    }
                }
            }
        }
    }

    /// **T3 (issue #795): a plain selector range keeps each identity and
    /// its points.** Lookback is `(t − 300 s, t]`; a stale marker ends
    /// series `b`; series 4's one sample is out of range.
    #[test]
    fn a_plain_selector_range_keeps_each_identity_and_its_points() {
        let (planned, data) = identities_input();
        let value = evaluate(&planned, &data).expect("evaluate");
        let QueryValue::Matrix(matrix) = value else {
            panic!("a range query answers a matrix: {value:?}");
        };
        let labels = |job: &str| Labels::new([("job".to_string(), job.to_string())]);
        let floats = |pts: &[(i64, f64)]| -> Vec<Point> {
            pts.iter().map(|&(t, v)| Point::float(t, v)).collect()
        };
        let want = vec![
            RangeSeries {
                labels: labels("x"),
                metric_name: Some("a".to_string()),
                drop_name: false,
                points: floats(&[
                    (0, 1.0),
                    (60_000, 1.0),
                    (120_000, 2.0),
                    (180_000, 2.0),
                    (240_000, 2.0),
                    (300_000, 2.0),
                ]),
            },
            RangeSeries {
                labels: labels("x"),
                metric_name: Some("b".to_string()),
                drop_name: false,
                points: floats(&[(60_000, 5.0), (120_000, 5.0)]),
            },
            RangeSeries {
                labels: labels("y"),
                metric_name: Some("a".to_string()),
                drop_name: false,
                points: vec![
                    Point::hist(0, h1()),
                    Point::hist(60_000, h1()),
                    Point::hist(120_000, h1()),
                    Point::hist(180_000, h1()),
                    Point::float(240_000, 7.0),
                    Point::float(300_000, 7.0),
                ],
            },
        ];
        assert_eq!(matrix.len(), 3, "three identities: {matrix:?}");
        assert_eq!(matrix, want);
    }

    /// The answer of `input` through `evaluate` and through the step loop.
    fn both_routes(input: fn() -> (QueryPlan, SeriesData)) -> [(&'static str, QueryValue); 2] {
        let (planned, data) = input();
        let direct = evaluate(&planned, &data).expect("evaluate");
        let (stepped, _, _) = evaluate_step_loop(&planned, &data).expect("step loop");
        [("evaluate", direct), ("step loop", stepped)]
    }

    /// **T4 (issue #795): a filled plain selector reads its bucket and
    /// merges both reads.** Each step takes the sample at or before its
    /// bucket end `τ`; the last two take the second read's.
    #[test]
    fn a_filled_plain_selector_reads_its_bucket_and_merges_both_reads() {
        let want: Vec<Point> = filled_times()
            .into_iter()
            .map(|t_ms| {
                let value = if t_ms <= 720_000 {
                    1.0
                } else if t_ms <= 1_440_000 {
                    2.0
                } else if t_ms <= 2_160_000 {
                    3.0
                } else {
                    9.0
                };
                Point::float(t_ms, value)
            })
            .collect();
        for (route, value) in both_routes(filled_float_input) {
            let QueryValue::Matrix(matrix) = value else {
                panic!("{route}: a range query answers a matrix: {value:?}");
            };
            assert_eq!(matrix.len(), 1, "{route}: one series: {matrix:?}");
            assert_eq!(matrix[0].metric_name.as_deref(), Some("x"), "{route}: name");
            assert_eq!(matrix[0].points, want, "{route}: points");
        }
    }

    /// **T5 (issue #795): a held step carries its histogram on both
    /// routes.**
    #[test]
    fn a_held_step_carries_its_histogram_on_both_routes() {
        let want: Vec<Point> = filled_times()
            .into_iter()
            .map(|t_ms| {
                if t_ms <= 720_000 {
                    Point::hist(t_ms, h1())
                } else if t_ms <= 1_440_000 {
                    Point::hist(t_ms, h2())
                } else if t_ms <= 2_160_000 {
                    Point::float(t_ms, 3.0)
                } else {
                    Point::hist(t_ms, h1())
                }
            })
            .collect();
        for (route, value) in both_routes(filled_hist_input) {
            let QueryValue::Matrix(matrix) = value else {
                panic!("{route}: a range query answers a matrix: {value:?}");
            };
            assert_eq!(matrix.len(), 1, "{route}: one series: {matrix:?}");
            assert_eq!(matrix[0].points, want, "{route}: points");
        }
    }

    // -- issue #917: the per-step byte check (P1) --

    /// Issue #917: a count of the bytes this thread has allocated and not
    /// freed, and, while watched, the most the evaluation held at a step's
    /// end beyond what its byte bound was charged. Per thread: a
    /// `#[global_allocator]` serves every thread of the test binary, and the
    /// evaluation measured runs on the test's own thread. `const`-initialised
    /// and written through `try_with`, so the allocator never re-enters
    /// itself and allocates nothing during thread teardown.
    pub(super) mod alloc_meter {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        struct Meter;

        thread_local! {
            static LIVE: Cell<i64> = const { Cell::new(0) };
            /// The live bytes and the bound's held bytes when watching began.
            static WATCH: Cell<Option<(i64, u64)>> = const { Cell::new(None) };
            static WORST: Cell<i64> = const { Cell::new(i64::MIN) };
        }

        thread_local! {
            /// The allocations this thread has made.
            static COUNT: Cell<u64> = const { Cell::new(0) };
            /// The most live bytes since `peak_start`.
            static PEAK: Cell<i64> = const { Cell::new(0) };
        }

        fn add(bytes: i64) {
            let _ = LIVE.try_with(|c| {
                c.set(c.get() + bytes);
                let _ = PEAK.try_with(|p| p.set(p.get().max(c.get())));
            });
            if bytes > 0 {
                let _ = COUNT.try_with(|c| c.set(c.get() + 1));
            }
        }

        /// The allocations this thread has made: every `alloc` and
        /// `alloc_zeroed`, and each `realloc` that grows.
        pub fn allocs() -> u64 {
            COUNT.get()
        }

        /// Starts a peak at the live bytes now, and returns them.
        pub fn peak_start() -> i64 {
            let live = LIVE.get();
            PEAK.set(live);
            live
        }

        /// The most live bytes since `peak_start` returned `start`, above it.
        pub fn peak_since(start: i64) -> i64 {
            PEAK.get() - start
        }

        // SAFETY: delegates to the system allocator; the only side effect is
        // a thread-local counter, which allocates nothing.
        unsafe impl GlobalAlloc for Meter {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let pointer = unsafe { System.alloc(layout) };
                if !pointer.is_null() {
                    add(layout.size() as i64);
                }
                pointer
            }
            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                let pointer = unsafe { System.alloc_zeroed(layout) };
                if !pointer.is_null() {
                    add(layout.size() as i64);
                }
                pointer
            }
            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                add(-(layout.size() as i64));
                unsafe { System.dealloc(ptr, layout) }
            }
            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
                let pointer = unsafe { System.realloc(ptr, layout, new_size) };
                if !pointer.is_null() {
                    add(new_size as i64 - layout.size() as i64);
                }
                pointer
            }
        }

        #[global_allocator]
        static METER: Meter = Meter;

        /// The bytes this thread has allocated and not freed.
        pub fn live() -> i64 {
            LIVE.get()
        }

        /// Starts watching, with the bound holding `held`.
        pub fn watch(held: u64) {
            WATCH.set(Some((LIVE.get(), held)));
            WORST.set(i64::MIN);
        }

        /// Stops watching; the most allocated beyond the charge at any step
        /// end.
        pub fn stop() -> i64 {
            WATCH.set(None);
            WORST.get()
        }

        /// A step's end, its bound holding `held`.
        pub fn step_end(held: u64) {
            if let Ok(Some((live0, held0))) = WATCH.try_with(Cell::get) {
                let live = LIVE.try_with(Cell::get).unwrap_or(live0);
                let excess = (live - live0) - (held as i64 - held0 as i64);
                let _ = WORST.try_with(|w| w.set(w.get().max(excess)));
            }
        }
    }

    /// **Issue #917**: at every step's end, what the evaluation has
    /// allocated and not freed, counted by the allocator, is within what its
    /// byte bound was charged (and a few KiB made before the first step):
    /// 14,300 series over 21 steps, through `selector_range` (`m`) and the
    /// step loop (`m * 1`).
    #[test]
    fn the_charge_covers_what_each_step_holds() {
        const SLACK: i64 = 16 << 10;
        let plan_params = params(0, 300_000, 15_000);
        let series: Vec<FetchedSeries> = (0..14_300u64)
            .map(|i| {
                let instance = format!("host-{i}");
                series(
                    i,
                    &[
                        ("instance", instance.as_str()),
                        ("job", "service"),
                        ("zone", "west"),
                        ("cluster", "primary"),
                    ],
                    (0..30)
                        .map(|k| float_at(-280_000 + k * 20_000, k as f64))
                        .collect(),
                )
            })
            .collect();
        for query in ["m", "m * 1"] {
            let (plan, data) = planned_over(query, plan_params, series.clone());
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            alloc_meter::watch(bound.held());
            let answer = evaluate_cancellable(
                &plan,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            );
            let worst = alloc_meter::stop();
            assert!(answer.is_ok(), "{query}");
            assert_eq!(bound.charges(), 21, "{query}: every step charged");
            assert!(
                worst <= SLACK,
                "{query}: a step's end held {worst} B more than its charge of {} B",
                bound.held()
            );
        }
    }

    /// What `label_bytes` counts for a series' labels and name:
    /// [`Labels::held_bytes`] and the name's capacity.
    pub(super) fn p1_label_bytes(labels: &Labels, name: Option<&String>) -> u64 {
        (labels.held_bytes() + name.map_or(0, String::capacity)) as u64
    }

    /// P1's input: two float series of 20 samples every 5 s from 100 s, and
    /// one native-histogram series with one sample at the tenth step.
    fn p1_input(query: &str) -> (QueryPlan, SeriesData) {
        let floats = |fp: u64, job: &str| {
            series(
                fp,
                &[("job", job)],
                (0..20)
                    .map(|j| float_at(100_000 + 5_000 * j, (fp * 10 + j as u64) as f64))
                    .collect(),
            )
        };
        planned_over(
            query,
            params(100_000, 190_000, 10_000),
            vec![
                floats(1, "a"),
                floats(2, "b"),
                series(3, &[("job", "h")], vec![Sample::hist(190_000, h1())]),
            ],
        )
    }

    /// `C_k` for the step loop: the charge through each step, from the
    /// capacities of vectors and a map built here exactly as the loop
    /// builds them.
    fn p1_step_loop_charges(plan: &QueryPlan, data: &SeriesData) -> Vec<u64> {
        let plan_params = plan.params;
        let eval_data = EvalData::new(&plan.selectors, data, &CancelToken::never()).unwrap();
        let caches = EvalCaches::default();
        let mut index: HashMap<SeriesIdentity, usize> = HashMap::new();
        let mut acc: Vec<(bool, Vec<Point>)> = Vec::new();
        let (mut total, mut out) = (0u64, Vec::new());
        let mut t_ms = plan_params.start_ms;
        while t_ms <= plan_params.end_ms {
            let mut step = 0usize;
            let StepValue::Vector(vector) = eval_step(
                &plan.root,
                &plan.selectors,
                &eval_data,
                t_ms,
                plan_params.lookback_ms,
                &caches,
                NoNodes,
            )
            .expect("a step") else {
                panic!("a vector step");
            };
            for smp in vector {
                let key = (smp.metric_name, smp.labels);
                let i = match index.get(&key) {
                    Some(i) => *i,
                    None => {
                        let labels = p1_label_bytes(&key.1, key.0.as_ref()) as usize;
                        let acc_cap = acc.capacity();
                        acc.push((smp.drop_name, Vec::new()));
                        step +=
                            (acc.capacity() - acc_cap) * std::mem::size_of::<(bool, Vec<Point>)>();
                        let cap = index.capacity();
                        index.insert(key, acc.len() - 1);
                        let slot = std::mem::size_of::<(SeriesIdentity, usize)>();
                        step += map_table_bytes(index.capacity(), slot)
                            - map_table_bytes(cap, slot)
                            + labels;
                        acc.len() - 1
                    }
                };
                if let Some(histogram) = &smp.h {
                    step += histogram.bytes();
                }
                let cap = acc[i].1.capacity();
                acc[i].1.push(Point {
                    t_ms,
                    v: smp.v,
                    h: smp.h,
                });
                step += (acc[i].1.capacity() - cap) * std::mem::size_of::<Point>();
            }
            total += step as u64;
            out.push(total);
            t_ms += plan_params.step_ms;
        }
        out
    }

    /// `C_k` for `selector_range`, built the same way.
    fn p1_selector_range_charges(plan: &QueryPlan, data: &SeriesData) -> Vec<u64> {
        let plan_params = plan.params;
        let sel = &plan.selectors[0];
        let eval_data = EvalData::new(&plan.selectors, data, &CancelToken::never()).unwrap();
        let read = eval_data.get_read(sel.id, false);
        let mut index: HashMap<(Option<&str>, &Labels), usize> = HashMap::new();
        let mut out: Vec<RangeSeries> = Vec::new();
        let (mut total, mut charges) = (0u64, Vec::new());
        let mut t_ms = plan_params.start_ms;
        while t_ms <= plan_params.end_ms {
            // The per-series slots, made at the first step.
            let mut step = if t_ms == plan_params.start_ms {
                read.len() * std::mem::size_of::<Option<usize>>()
            } else {
                0
            };
            for series in read {
                let Some(sample) =
                    staleness::instant_value(&series.samples, t_ms, plan_params.lookback_ms)
                else {
                    continue;
                };
                let name = series.metric_name.as_deref().or(sel.metric_name.as_deref());
                let i = match index.get(&(name, &series.labels)) {
                    Some(i) => *i,
                    None => {
                        let out_cap = out.capacity();
                        out.push(RangeSeries {
                            labels: series.labels.clone(),
                            metric_name: name.map(str::to_owned),
                            drop_name: false,
                            points: Vec::new(),
                        });
                        step += (out.capacity() - out_cap) * std::mem::size_of::<RangeSeries>();
                        let last = out.last().expect("pushed");
                        step += p1_label_bytes(&last.labels, last.metric_name.as_ref()) as usize;
                        let cap = index.capacity();
                        index.insert((name, &series.labels), out.len() - 1);
                        let entry = std::mem::size_of::<((Option<&str>, &Labels), usize)>();
                        step +=
                            map_table_bytes(index.capacity(), entry) - map_table_bytes(cap, entry);
                        out.len() - 1
                    }
                };
                if let Some(histogram) = &sample.h {
                    step += histogram.bytes();
                }
                let cap = out[i].points.capacity();
                out[i].points.push(Point {
                    t_ms,
                    v: sample.v,
                    h: sample.h,
                });
                step += (out[i].points.capacity() - cap) * std::mem::size_of::<Point>();
            }
            total += step as u64;
            charges.push(total);
            t_ms += plan_params.step_ms;
        }
        charges
    }

    /// **P1 (issue #917)**: each range step charges what it allocated, by
    /// capacity, to the token's bound; the evaluation stops at the first
    /// step after the count passes the limit, and a crossing on the last
    /// step still marks the bound tripped.
    #[test]
    fn each_range_step_charges_what_it_allocated() {
        for (query, charges) in [
            (
                "m * 1",
                p1_step_loop_charges as fn(&QueryPlan, &SeriesData) -> Vec<u64>,
            ),
            ("m", p1_selector_range_charges),
        ] {
            let (plan, data) = p1_input(query);
            let charged = charges(&plan, &data);
            assert_eq!(charged.len(), 10, "{query}: ten steps");
            assert!(
                charged[9] > charged[8],
                "{query}: the histogram raises the tenth step's charge"
            );

            // L = C_3: stops at the first step past it.
            let limit = charged[2];
            let crossing = charged
                .iter()
                .position(|&x| x > limit)
                .expect("a later step passes C_3")
                + 1;
            assert!(
                crossing < 10,
                "{query}: the crossing is before the last step"
            );
            let bound = ByteBound::new(0, limit, limit);
            let answer = evaluate_cancellable(
                &plan,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            );
            assert!(
                matches!(answer, Err(PromqlError::Cancelled)),
                "{query}: {answer:?}"
            );
            assert!(bound.tripped(), "{query}: tripped");
            assert_eq!(bound.charges(), crossing as u64, "{query}: steps charged");
            assert_eq!(
                bound.held(),
                charged[crossing - 1],
                "{query}: bytes held at the stop"
            );

            // L = C_10 - 1: a crossing on the last step.
            let bound = ByteBound::new(0, charged[9] - 1, charged[9] - 1);
            let answer = evaluate_cancellable(
                &plan,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            );
            assert!(answer.is_ok(), "{query}: {answer:?}");
            assert!(bound.tripped(), "{query}: tripped on the last step");
            assert_eq!(bound.charges(), 10, "{query}: every step charged");

            // No limit: every step's bytes, each histogram once.
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            let answer = evaluate_cancellable(
                &plan,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            );
            let today = super::evaluate(&plan, &data);
            assert!(!bound.tripped(), "{query}");
            assert_eq!(bound.held(), charged[9], "{query}: every step's bytes");
            assert_eq!(
                format!("{answer:?}"),
                format!("{today:?}"),
                "{query}: a bound leaves the answer unchanged"
            );
            assert!(h1().bytes() > 0, "a histogram holds bytes");
        }
    }

    // -- issue #917: range aggregations over range functions evaluated
    //    series by series --

    /// The generated fixture of gate E1 (13,961 series with G3's label
    /// shape), read from the gate's own program.
    #[allow(dead_code)]
    mod e1 {
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/examples/series_first_bench.rs"
        ));
    }

    /// Issue #917 Q3: per selector, the series `windowed_range_source` has
    /// visited on this thread since the last [`windowed_visits::reset`].
    pub(super) mod windowed_visits {
        use std::cell::RefCell;
        use std::collections::HashMap;

        thread_local! {
            static VISITS: RefCell<HashMap<usize, u64>> = RefCell::new(HashMap::new());
        }

        pub fn add(id: usize) {
            VISITS.with(|v| *v.borrow_mut().entry(id).or_default() += 1);
        }

        pub fn reset() {
            VISITS.with(|v| v.borrow_mut().clear());
        }

        pub fn get(id: usize) -> u64 {
            VISITS.with(|v| v.borrow().get(&id).copied().unwrap_or(0))
        }
    }

    /// Issue #964 part 3a: `Weak`s made by `ordinals::weak`.
    pub(super) mod weak_probe {
        use std::cell::Cell;
        thread_local! {
            static MADE: Cell<u64> = const { Cell::new(0) };
        }
        pub fn made() {
            MADE.with(|c| c.set(c.get() + 1));
        }
        /// Since the last call; resets the count.
        pub fn take() -> u64 {
            MADE.with(|c| c.replace(0))
        }
    }

    /// Issue #964 part 3a: every signature hash 0, so every key shares one
    /// chain.
    pub(super) mod collide {
        use std::cell::Cell;
        thread_local! {
            static ON: Cell<bool> = const { Cell::new(false) };
        }
        pub fn on() -> bool {
            ON.get()
        }
        pub fn set(enabled: bool) {
            ON.set(enabled);
        }
    }

    /// Issue #917: what the series-first route reports to its tests: the
    /// evaluations it starts after a node's or root's shape passed, and,
    /// while recording, one event after each charge with the expected
    /// increment computed here from the structure the route hands over.
    pub(super) mod sf_probe {
        use std::borrow::Cow;
        use std::cell::{Cell, RefCell};
        use std::collections::{HashMap, HashSet};
        use std::mem::size_of;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        use crate::value::{InstantSample, Labels, PushedNode, RangeSeries};

        use super::super::series_first::Group;

        /// One charge of the series-first route.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Kind {
            Series,
            Step,
            Finalize,
            NodeMap,
        }

        #[derive(Debug, Clone, Copy)]
        pub struct Event {
            pub kind: Kind,
            /// The bound's held bytes after the charge.
            pub held: u64,
            /// What the prepared structures live now hold, recounted: at
            /// every output step and the finalizer, and at the first 256
            /// series, every 512th and the last (a recount at every series
            /// is quadratic in the series).
            pub prepared: Option<u64>,
            /// The charge this event must have added, computed here from
            /// the structures the route hands over.
            pub expected: Option<u64>,
        }

        /// The capacities and lengths seen at the previous event.
        #[derive(Default)]
        struct Recorder {
            events: Vec<Event>,
            outer_cap: usize,
            series: usize,
            map_cap: usize,
            list_cap: usize,
            list_len: usize,
            seen_cap: usize,
            out_cap: usize,
            out_len: usize,
            node_map_cap: usize,
        }

        thread_local! {
            static PREPARATIONS: Cell<u64> = const { Cell::new(0) };
            static RECORDER: RefCell<Option<Recorder>> = const { RefCell::new(None) };
            static WINDOWS: Cell<u64> = const { Cell::new(0) };
            static CANCEL_AT: RefCell<Option<(u64, Arc<AtomicBool>)>> = const { RefCell::new(None) };
        }

        thread_local! {
            static SLOTS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
        }

        /// Issue #964 part 3b: a prepared node's slot bytes and its step
        /// vectors' spare capacity, added up.
        pub fn slots(slot_bytes: u64, spare: u64) {
            SLOTS.with(|c| {
                let (bytes_so_far, spare_so_far) = c.get();
                c.set((bytes_so_far + slot_bytes, spare_so_far + spare));
            });
        }

        /// The slot bytes and spare capacity since the last call; resets them.
        pub fn take_slots() -> (u64, u64) {
            SLOTS.with(|c| c.replace((0, 0)))
        }

        /// A preparation started.
        pub fn prepared() {
            PREPARATIONS.with(|c| c.set(c.get() + 1));
        }

        /// Preparations since the last call; resets the count.
        pub fn take_preparations() -> u64 {
            PREPARATIONS.with(|c| c.replace(0))
        }

        /// Sets `flag` once the route has evaluated `windows` windows; resets the
        /// window count.
        pub fn cancel_at(windows: u64, flag: Arc<AtomicBool>) {
            WINDOWS.set(0);
            CANCEL_AT.with(|c| *c.borrow_mut() = Some((windows, flag)));
        }

        /// The windows evaluated since [`cancel_at`]'s flag was set.
        pub fn windows_after_cancel() -> u64 {
            let at = CANCEL_AT
                .with(|c| c.borrow_mut().take())
                .map_or(0, |(n, _)| n);
            WINDOWS.get().saturating_sub(at)
        }

        /// The route is about to evaluate one window.
        pub fn window() {
            let visited = WINDOWS.get() + 1;
            WINDOWS.set(visited);
            CANCEL_AT.with(|cancel_cell| {
                if let Some((at, flag)) = cancel_cell.borrow().as_ref()
                    && visited == *at
                {
                    flag.store(true, Ordering::Relaxed);
                }
            });
        }

        pub fn start() {
            RECORDER.with(|r| *r.borrow_mut() = Some(Recorder::default()));
        }

        pub fn stop() -> Vec<Event> {
            RECORDER.with(|r| r.borrow_mut().take().map(|r| r.events).unwrap_or_default())
        }

        fn push(kind: Kind, held: u64, prepared: Option<u64>, expected: Option<u64>) {
            RECORDER.with(|cell| {
                if let Some(recorder) = cell.borrow_mut().as_mut() {
                    recorder.events.push(Event {
                        kind,
                        held,
                        prepared,
                        expected,
                    });
                }
            });
        }

        /// Whether this series event recounts what is live.
        fn recount_due(last: bool) -> bool {
            RECORDER.with(|cell| {
                cell.borrow_mut().as_mut().is_some_and(|recorded| {
                    let i = recorded.series;
                    recorded.series += 1;
                    i < 256 || i % 512 == 0 || last
                })
            })
        }

        /// After an aggregate node's series charge: the group map `index`,
        /// the group list `groups`. Expected: each new group's two key
        /// copies and slot vector, and the map's and list's growth.
        pub fn on_node_series<A>(
            held: u64,
            last: bool,
            prepared: impl FnOnce() -> u64,
            index: &HashMap<(Labels, Option<String>), usize>,
            groups: &Vec<Group<A>>,
        ) {
            let due = recount_due(last);
            let expected = RECORDER.with(|cell| {
                cell.borrow_mut().as_mut().map(|recorder| {
                    let entry = size_of::<((Labels, Option<String>), usize)>();
                    let mut bytes = super::super::map_table_bytes(index.capacity(), entry)
                        - super::super::map_table_bytes(recorder.map_cap, entry)
                        + (groups.capacity() - recorder.list_cap) * size_of::<Group<A>>();
                    for group in &groups[recorder.list_len..] {
                        let (key, _) = index
                            .get_key_value(&(group.labels.clone(), group.name.clone()))
                            .expect("a new group is in the map");
                        bytes += super::p1_label_bytes(&key.0, key.1.as_ref()) as usize
                            + super::p1_label_bytes(&group.labels, group.name.as_ref()) as usize
                            + group.slots.capacity() * size_of::<Option<A>>();
                    }
                    recorder.map_cap = index.capacity();
                    recorder.list_cap = groups.capacity();
                    recorder.list_len = groups.len();
                    bytes as u64
                })
            });
            push(Kind::Series, held, due.then(prepared), expected);
        }

        /// After a root's series charge: the identity set `seen`, the owned
        /// labels of the newest identity, the matrix `out`. Expected: the
        /// set's growth and owned labels, a new row's points, labels and
        /// name, and the row vector's growth.
        pub fn on_root_series(
            held: u64,
            last: bool,
            prepared: impl FnOnce() -> u64,
            seen: &HashSet<(Option<&str>, Cow<'_, Labels>)>,
            owned: Option<u64>,
            out: &Vec<RangeSeries>,
        ) {
            let due = recount_due(last);
            let expected = RECORDER.with(|cell| {
                cell.borrow_mut().as_mut().map(|recorder| {
                    let entry = size_of::<(Option<&str>, Cow<'_, Labels>)>();
                    let mut bytes = super::super::map_table_bytes(seen.capacity(), entry)
                        - super::super::map_table_bytes(recorder.seen_cap, entry)
                        + owned.unwrap_or(0) as usize
                        + (out.capacity() - recorder.out_cap) * size_of::<RangeSeries>();
                    if out.len() > recorder.out_len {
                        let row = out.last().expect("a new row");
                        bytes += row.points.capacity() * size_of::<crate::value::Point>()
                            + super::p1_label_bytes(&row.labels, row.metric_name.as_ref()) as usize;
                    }
                    recorder.seen_cap = seen.capacity();
                    recorder.out_cap = out.capacity();
                    recorder.out_len = out.len();
                    bytes as u64
                })
            });
            push(Kind::Series, held, due.then(prepared), expected);
        }

        /// After an output step's charge: `outer` holds every step vector
        /// built so far, the newest last.
        pub fn on_step(held: u64, prepared: u64, outer: &Vec<Vec<InstantSample>>) {
            let growth = RECORDER.with(|cell| {
                cell.borrow_mut().as_mut().map_or(0, |recorded| {
                    let grown = outer.capacity() - recorded.outer_cap;
                    recorded.outer_cap = outer.capacity();
                    grown
                })
            });
            let step = outer.last().expect("a step vector");
            let expected = step.capacity() * size_of::<InstantSample>()
                + step
                    .iter()
                    .map(|s| super::p1_label_bytes(&s.labels, s.metric_name.as_ref()) as usize)
                    .sum::<usize>()
                + growth * size_of::<Vec<InstantSample>>();
            push(Kind::Step, held, Some(prepared), Some(expected as u64));
        }

        /// After the charge for the matrix the finalizer builds from `matrix`.
        pub fn on_finalize(held: u64, prepared: u64, matrix: &[RangeSeries]) {
            let rows = matrix.len();
            let expected = std::mem::size_of_val(matrix)
                + matrix
                    .iter()
                    .map(|s| super::p1_label_bytes(&s.labels, s.metric_name.as_ref()) as usize)
                    .sum::<usize>()
                + rows * (size_of::<(super::SeriesIdentity, usize)>() + 1);
            push(Kind::Finalize, held, Some(prepared), Some(expected as u64));
        }

        /// After the charge for the growth of the prepared nodes' map.
        pub fn on_node_map(held: u64, map: &HashMap<usize, PushedNode>) {
            let expected = RECORDER.with(|cell| {
                cell.borrow_mut().as_mut().map(|recorder| {
                    let entry = size_of::<(usize, PushedNode)>();
                    let bytes = super::super::map_table_bytes(map.capacity(), entry)
                        - super::super::map_table_bytes(recorder.node_map_cap, entry);
                    recorder.node_map_cap = map.capacity();
                    bytes as u64
                })
            });
            push(Kind::NodeMap, held, None, expected);
        }
    }

    /// Experimental functions on.
    fn params_exp(start_ms: i64, end_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            experimental_functions: true,
            ..params(start_ms, end_ms, step_ms)
        }
    }

    type Routed = Result<(QueryValue, EvalCounts, Annotations), PromqlError>;

    /// Issue #964 part 3a: a histogram's every field, floats by bits.
    fn hist_bits(histogram: &pulsus_model::FloatHistogram) -> String {
        let bits_of = |x: &[f64]| x.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
        format!(
            "{:?} {} {} {} {} {} {:?} {:?} {:?} {:?} {:?}",
            histogram.counter_reset_hint,
            histogram.schema,
            histogram.zero_threshold.to_bits(),
            histogram.zero_count.to_bits(),
            histogram.count.to_bits(),
            histogram.sum.to_bits(),
            histogram.positive_spans,
            histogram.negative_spans,
            bits_of(&histogram.positive_buckets),
            bits_of(&histogram.negative_buckets),
            bits_of(&histogram.custom_values),
        )
    }

    /// A routed result projected for exact comparison: the value to bits
    /// (labels, name, verdict, per point time, value bits and whether it is
    /// a histogram), the rendered annotations, or the error's text.
    fn sf_projection(query: &str, answer: &Routed) -> String {
        match answer {
            Err(e) => format!("error: {e}"),
            Ok((value, _, annotations)) => {
                let rendered = annotations.as_strings(query, 1_000, 1_000);
                match value {
                    QueryValue::Matrix(matrix) => {
                        let hists: Vec<String> = matrix
                            .iter()
                            .flat_map(|s| s.points.iter())
                            .filter_map(|p| p.h.as_deref().map(hist_bits))
                            .collect();
                        format!("{:?} {hists:?} {rendered:?}", bits(value))
                    }
                    other => format!("{other:?} {rendered:?}"),
                }
            }
        }
    }

    /// `query` through `evaluate` and through the step loop: both answers equal
    /// (§3.2) and the evaluate route's counts.
    fn sf_both(query: &str, planned: &QueryPlan, data: &SeriesData) -> (Routed, EvalCounts) {
        let new = evaluate_counted(planned, data);
        let old = evaluate_step_loop(planned, data);
        assert_eq!(
            sf_projection(query, &new),
            sf_projection(query, &old),
            "{query}: evaluate and the step loop"
        );
        let counts = new.as_ref().map(|(_, c, _)| *c).unwrap_or_default();
        (new, counts)
    }

    /// The float values of a one-series matrix, by step.
    fn sf_values(answer: &Routed) -> Vec<f64> {
        let Ok((QueryValue::Matrix(matrix), _, _)) = answer else {
            panic!("a matrix: {answer:?}");
        };
        assert!(matrix.len() <= 1, "one series at most: {matrix:?}");
        matrix
            .first()
            .map(|s| s.points.iter().map(|p| p.v).collect())
            .unwrap_or_default()
    }

    /// **Q1a–Q1c (issue #917)**: a group's members fold in fetch order, and
    /// the first equal extremum stays. One step, three series.
    #[test]
    fn a_prepared_aggregate_folds_in_fetch_order() {
        let cases: [(&str, [f64; 3], u64); 3] = [
            (
                "avg by () (last_over_time(m[1m]))",
                [9.5, 7.9, 8.4],
                0x4021_3333_3333_3334,
            ),
            (
                "sum(last_over_time(m[1m]))",
                [f64::MAX, f64::MAX, -f64::MAX],
                0x7ff0_0000_0000_0000,
            ),
            (
                "min(last_over_time(m[1m]))",
                [-0.0, 0.0, 0.0],
                0x8000_0000_0000_0000,
            ),
        ];
        for (query, values, want) in cases {
            let series = values
                .iter()
                .enumerate()
                .map(|(i, &value)| {
                    let job = format!("j{i}");
                    series(
                        i as u64 + 1,
                        &[("job", job.as_str())],
                        vec![float_at(60_000, value)],
                    )
                })
                .collect();
            let (planned, data) = planned_over(query, params(60_000, 60_000, 1_000), series);
            let (answer, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");
            let got: Vec<u64> = sf_values(&answer).iter().map(|v| v.to_bits()).collect();
            assert_eq!(got, vec![want], "{query}");
        }
    }

    /// **Q1d (issue #917)**: a `(group, step)` slot starts at its first
    /// member's value, not at a seed: a series with a value only at the last
    /// step counts there alone.
    #[test]
    fn a_prepared_slot_starts_at_its_first_member() {
        let every = |value: f64| {
            (20..=25)
                .map(|k| float_at(k * 1_000, value))
                .collect::<Vec<_>>()
        };
        let series = vec![
            series(1, &[("job", "a")], every(9.0)),
            series(2, &[("job", "b")], every(4.0)),
            series(3, &[("job", "c")], vec![float_at(25_000, 7.0)]),
        ];
        for (query, want) in [
            (
                "sum(last_over_time(m[1s]))",
                [13.0, 13.0, 13.0, 13.0, 13.0, 20.0],
            ),
            (
                "count(last_over_time(m[1s]))",
                [2.0, 2.0, 2.0, 2.0, 2.0, 3.0],
            ),
        ] {
            let (planned, data) =
                planned_over(query, params(20_000, 25_000, 1_000), series.clone());
            let (answer, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");
            assert_eq!(sf_values(&answer), want, "{query}");
        }
    }

    /// Fixture F-Q: 39 series of `m` in groups by `job` and `le`, and one of
    /// `n`, 30 samples every 15 s, with a counter reset, a NaN, `-0.0`,
    /// `+Inf`, a stale marker, a gap longer than the range and a repeated
    /// `(t, bits)`.
    fn fixture_fq() -> Vec<FetchedSeries> {
        const LE: [&str; 5] = ["0.1", "0.5", "1", "5", "+Inf"];
        let stale = f64::from_bits(STALE_NAN_BITS);
        (0..40u64)
            .map(|i| {
                let mut samples: Vec<Sample> = (0..30i64)
                    .map(|k| {
                        let value =
                            (k * (1 + i as i64 % 3)) as f64 + ((i as i64 * k) % 5) as f64 * 0.25;
                        float_at(-150_000 + 15_000 * k, value)
                    })
                    .collect();
                match i {
                    0 => samples.iter_mut().skip(10).for_each(|x| x.v -= 20.0),
                    1 => samples[12].v = f64::NAN,
                    2 => samples.iter_mut().skip(16).take(4).for_each(|x| x.v = -0.0),
                    3 => samples[15].v = f64::INFINITY,
                    4 => samples[14].v = stale,
                    5 => {
                        samples.drain(8..14);
                    }
                    6 => {
                        let duplicate = samples[9].clone();
                        samples.insert(9, duplicate);
                    }
                    _ => {}
                }
                let job = format!("job-{}", i % 4);
                let instance = format!("host-{i}");
                let le = LE[i as usize % LE.len()];
                let labels: [(&str, &str); 3] =
                    [("instance", &instance), ("job", &job), ("le", le)];
                let name = if i == 39 { "n" } else { "m" };
                named_series(name, i + 1, &labels, samples)
            })
            .collect()
    }

    /// Every function the series-first route takes.
    const SF_FUNCTIONS: [&str; 23] = [
        "rate",
        "irate",
        "increase",
        "delta",
        "avg_over_time",
        "min_over_time",
        "max_over_time",
        "sum_over_time",
        "count_over_time",
        "stddev_over_time",
        "stdvar_over_time",
        "last_over_time",
        "present_over_time",
        "first_over_time",
        "mad_over_time",
        "ts_of_min_over_time",
        "ts_of_max_over_time",
        "ts_of_first_over_time",
        "ts_of_last_over_time",
        "idelta",
        "resets",
        "changes",
        "deriv",
    ];

    /// A step vector projected to bits.
    #[allow(clippy::type_complexity)]
    fn sf_vector_bits(
        vector: &[InstantSample],
    ) -> Vec<(Labels, Option<String>, bool, i64, u64, bool)> {
        vector
            .iter()
            .map(|sample| {
                (
                    sample.labels.clone(),
                    sample.metric_name.clone(),
                    sample.drop_name,
                    sample.t_ms,
                    sample.v.to_bits(),
                    sample.h.is_some(),
                )
            })
            .collect()
    }

    /// **Q1e (issue #917)**: every eligible function, at the root and under
    /// each operator and grouping, answers on the series-first route exactly
    /// as the step loop answers; and each prepared step vector is the
    /// aggregation of the step loop's input vector at that step.
    #[test]
    fn every_eligible_function_answers_as_the_step_loop() {
        let plan_params = params_exp(0, 300_000, 15_000);
        let sel = r#"{__name__=~"m|n"}[1m]"#;
        for function in SF_FUNCTIONS {
            let query = format!("{function}({sel})");
            let (planned, data) = planned_over(&query, plan_params, fixture_fq());
            let (_, counts) = sf_both(&query, &planned, &data);
            assert_eq!(
                counts.series_first_roots, 1,
                "{query}: answered series by series"
            );
            for op in ["sum", "avg", "min", "max", "count", "group"] {
                for grouping in [" by (job)", " by (le)", " without (le)", ""] {
                    let query = format!("{op}{grouping} ({function}({sel}))");
                    let (planned, data) = planned_over(&query, plan_params, fixture_fq());
                    let (_, counts) = sf_both(&query, &planned, &data);
                    assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");

                    // Each prepared step vector against `aggregate` over the
                    // step loop's input vector.
                    let PlanExpr::Aggregate {
                        op: agg_op,
                        expr: input,
                        grouping: agg_grouping,
                        expr_pos,
                        self_pos,
                        ..
                    } = &planned.root
                    else {
                        panic!("{query}: an aggregate root");
                    };
                    let eval_data =
                        EvalData::new(&planned.selectors, &data, &CancelToken::never()).unwrap();
                    let caches = EvalCaches::default();
                    let nodes = series_first::prepare_nodes(
                        &planned.root,
                        &planned.selectors,
                        &eval_data,
                        &planned.params,
                        &caches,
                    )
                    .expect("prepare");
                    let node = nodes
                        .get(self_pos)
                        .unwrap_or_else(|| panic!("{query}: a node"));
                    let mut t_ms = plan_params.start_ms;
                    let mut step = 0;
                    while t_ms <= plan_params.end_ms {
                        let StepValue::Vector(vector) = eval_step(
                            input,
                            &planned.selectors,
                            &eval_data,
                            t_ms,
                            plan_params.lookback_ms,
                            &caches,
                            NoNodes,
                        )
                        .expect("step") else {
                            panic!("{query}: a vector");
                        };
                        let mut annos = Annotations::new();
                        let want = aggregation::aggregate(
                            *agg_op,
                            &vector,
                            agg_grouping.as_ref(),
                            None,
                            aggregation::AggPos {
                                expr_pos: *expr_pos,
                                param_pos: 0,
                                self_pos: *self_pos,
                            },
                            &mut annos,
                        )
                        .expect("aggregate");
                        assert_eq!(
                            sf_vector_bits(&node.vectors()[step]),
                            sf_vector_bits(&want),
                            "{query}: step {t_ms}"
                        );
                        t_ms += plan_params.step_ms;
                        step += 1;
                    }
                    assert_eq!(node.vectors().len(), step, "{query}: one vector per step");
                }
            }
        }
    }

    /// Q2's series: (10 s, 10), (20 s, 20), (25 s, 35).
    fn q2_series() -> FetchedSeries {
        series(
            1,
            &[],
            vec![
                float_at(10_000, 10.0),
                float_at(20_000, 20.0),
                float_at(25_000, 35.0),
            ],
        )
    }

    /// Q2's grid: seconds 20 to 25, step 1 s.
    fn q2_params() -> PlanParams {
        params_exp(20_000, 25_000, 1_000)
    }

    /// One Q2 case: `query` over `series`, the plan edited by `edit`, data by
    /// `edit_data`; both routes equal; returns the answer, the counts and
    /// the preparations started.
    fn q2_case(
        query: &str,
        series: Vec<FetchedSeries>,
        edit: impl FnOnce(&mut QueryPlan),
        edit_data: impl FnOnce(&QueryPlan, &mut SeriesData),
    ) -> (Routed, EvalCounts, u64) {
        let (mut planned, mut data) = planned_over(query, q2_params(), series);
        edit(&mut planned);
        edit_data(&planned, &mut data);
        sf_probe::take_preparations();
        let new = evaluate_counted(&planned, &data);
        let prepared = sf_probe::take_preparations();
        let old = evaluate_step_loop(&planned, &data);
        assert_eq!(
            sf_projection(query, &new),
            sf_projection(query, &old),
            "{query}: evaluate and the step loop"
        );
        let counts = new.as_ref().map(|(_, c, _)| *c).unwrap_or_default();
        (new, counts, prepared)
    }

    fn no_edit(_: &mut QueryPlan) {}
    fn no_data_edit(_: &QueryPlan, _: &mut SeriesData) {}

    /// The `self_pos` of the root aggregate.
    fn root_self_pos(planned: &QueryPlan) -> usize {
        match &planned.root {
            PlanExpr::Aggregate { self_pos, .. } => *self_pos,
            other => panic!("an aggregate root: {other:?}"),
        }
    }

    /// **Q2 (issue #917)**: each exclusion of §3.1 leaves the node or root to
    /// the step loop, and the answer is the step loop's.
    #[test]
    fn each_exclusion_leaves_the_step_loop_to_answer() {
        let ones = vec![1.0, 1.0, 1.0, 1.0, 1.0, 3.0];
        // The eligible control, at the root and under `sum`.
        for (query, roots, nodes) in [("irate(m[20s])", 1, 0), ("sum(irate(m[20s]))", 0, 1)] {
            let (answer, counts, _) = q2_case(query, vec![q2_series()], no_edit, no_data_edit);
            assert_eq!(sf_values(&answer), ones, "{query}");
            assert_eq!(
                (counts.series_first_roots, counts.series_first_nodes),
                (roots, nodes),
                "{query}: the control is taken"
            );
        }
        let none = |counts: &EvalCounts, query: &str| {
            assert_eq!(
                (counts.series_first_roots, counts.series_first_nodes),
                (0, 0),
                "{query}: left to the step loop"
            );
        };
        for query in ["irate(m[20s])", "sum(irate(m[20s]))"] {
            // Start timestamps.
            let mut st = q2_series();
            st.start_ts = Some(vec![1_000, 19_000, 0]);
            let (answer, counts, _) = q2_case(query, vec![st], no_edit, no_data_edit);
            assert_eq!(sf_values(&answer)[0], 2.0, "{query}: start timestamps");
            none(&counts, query);
            // A 5 s fill.
            let (answer, counts, prep) = q2_case(
                query,
                vec![q2_series()],
                |edited| {
                    edited.selectors[0].fill = Some(crate::plan::SelectorFill {
                        width_ms: 5_000,
                        until_ms: 25_000,
                        tail_range_ms: None,
                    });
                },
                no_data_edit,
            );
            assert_eq!(
                sf_values(&answer),
                vec![1.0, 3.0, 3.0, 3.0, 3.0, 3.0],
                "{query}: fill"
            );
            none(&counts, query);
            assert_eq!(prep, 0, "{query}: fill");
            // An overlay touching the window.
            let mut ov = q2_series();
            ov.raw_overlay = Some(crate::value::RawOverlay {
                pieces: vec![(0, 30_000)],
                samples: vec![float_at(10_000, 10.0), float_at(20_000, 50.0)],
            });
            let (answer, counts, _) = q2_case(query, vec![ov], no_edit, no_data_edit);
            assert_eq!(sf_values(&answer), vec![4.0; 6], "{query}: overlay");
            none(&counts, query);
        }
        // `@`.
        for query in ["irate(m[20s] @ 20)", "sum(irate(m[20s] @ 20))"] {
            let (answer, counts, prep) = q2_case(query, vec![q2_series()], no_edit, no_data_edit);
            assert_eq!(sf_values(&answer), vec![1.0; 6], "{query}");
            none(&counts, query);
            assert_eq!(prep, 0, "{query}");
        }
        // A pushed node.
        let query = "sum(irate(m[20s]))";
        let (answer, counts, prep) = q2_case(query, vec![q2_series()], no_edit, |planned, data| {
            let steps = (20..=25)
                .map(|step| {
                    vec![InstantSample {
                        labels: Labels::default(),
                        metric_name: None,
                        drop_name: true,
                        t_ms: step * 1_000,
                        v: 77.0,
                        h: None,
                    }]
                })
                .collect();
            data.insert_pushed(
                root_self_pos(planned),
                PushedNode {
                    start_ms: 20_000,
                    step_ms: 1_000,
                    answer: crate::value::NodeAnswer::Steps(steps),
                    annotations: Annotations::new(),
                },
            );
        });
        assert_eq!(sf_values(&answer), vec![77.0; 6], "{query}: pushed");
        none(&counts, query);
        assert_eq!(prep, 0, "{query}: pushed");
        // The range read wider than written.
        for query in ["increase(m[20s])", "sum(increase(m[20s]))"] {
            let (answer, counts, _) = q2_case(query, vec![q2_series()], no_edit, no_data_edit);
            assert_eq!(sf_values(&answer)[0], 20.0, "{query}: unscaled");
            assert_eq!(
                counts.series_first_roots + counts.series_first_nodes,
                1,
                "{query}"
            );
            let (answer, counts, prep) = q2_case(
                query,
                vec![q2_series()],
                |p| p.selectors[0].written_range_ms = Some(10_000),
                no_data_edit,
            );
            assert_eq!(sf_values(&answer)[0], 10.0, "{query}: scaled");
            none(&counts, query);
            assert_eq!(prep, 0, "{query}: scaled");
        }
        // A lone sample: plain `rate` answers nothing; `anchored` and
        // `smoothed` six zeros.
        let lone = || vec![series(1, &[], vec![float_at(20_000, 20.0)])];
        let (answer, counts, _) = q2_case("rate(m[20s])", lone(), no_edit, no_data_edit);
        assert_eq!(sf_values(&answer), Vec::<f64>::new(), "plain rate");
        assert_eq!(counts.series_first_roots, 1, "plain rate is taken");
        for query in ["rate(m[20s] anchored)", "rate(m[20s] smoothed)"] {
            let (answer, counts, prep) = q2_case(query, lone(), no_edit, no_data_edit);
            assert_eq!(sf_values(&answer), vec![0.0; 6], "{query}");
            none(&counts, query);
            assert_eq!(prep, 0, "{query}");
        }
        // A histogram in place of the middle float.
        let query = "sum(rate(m[1m]))";
        let mixed = series(
            1,
            &[],
            vec![
                float_at(10_000, 10.0),
                Sample::hist(20_000, h1()),
                float_at(25_000, 35.0),
            ],
        );
        let (answer, counts, _) = q2_case(query, vec![mixed], no_edit, no_data_edit);
        let Ok((QueryValue::Matrix(matrix), _, annotations)) = &answer else {
            panic!("{query}: {answer:?}");
        };
        assert!(matrix.is_empty(), "{query}: {matrix:?}");
        assert_eq!(
            annotations.as_strings(query, 10, 10).0,
            vec![
                r#"PromQL warning: encountered a mix of histograms and floats for metric name "m" (1:10)"#
            ],
            "{query}"
        );
        none(&counts, query);
        // Operators with a parameter.
        let two = || {
            vec![
                series(
                    1,
                    &[("job", "a")],
                    vec![float_at(20_000, 9.0), float_at(25_000, 9.0)],
                ),
                series(
                    2,
                    &[("job", "b")],
                    vec![float_at(20_000, 4.0), float_at(25_000, 4.0)],
                ),
            ]
        };
        for (query, want) in [
            ("topk(1, last_over_time(m[20s]))", 9.0),
            ("quantile(0.5, last_over_time(m[20s]))", 6.5),
        ] {
            let (answer, counts, prep) = q2_case(query, two(), no_edit, no_data_edit);
            assert_eq!(sf_values(&answer), vec![want; 6], "{query}");
            none(&counts, query);
            assert_eq!(prep, 0, "{query}");
        }
        // Two series with one full identity.
        let (answer, counts, _) = q2_case(
            "irate(m[20s])",
            vec![
                q2_series(),
                FetchedSeries {
                    fingerprint: Fingerprint::from_raw(2),
                    ..q2_series()
                },
            ],
            no_edit,
            no_data_edit,
        );
        assert_eq!(sf_values(&answer).len(), 12, "one series of twelve points");
        none(&counts, "two series with one identity");
        // Inside a subquery.
        let query = "max_over_time((sum(rate(m[1m])) * 2)[5s:1s])";
        let (answer, counts, prep) = q2_case(query, vec![q2_series()], no_edit, no_data_edit);
        assert_eq!(
            sf_values(&answer),
            vec![
                0.5,
                0.5333333333333333,
                0.5666666666666667,
                0.6000000000000001,
                0.6333333333333333,
                1.0416666666666665
            ],
            "{query}"
        );
        none(&counts, query);
        assert_eq!(prep, 0, "{query}: nothing prepared inside a subquery");
        // Below `info()`.
        let query = "info(sum(irate(m[20s])))";
        let (answer, counts, prep) = q2_case(query, vec![q2_series()], no_edit, no_data_edit);
        assert_eq!(sf_values(&answer), ones, "{query}");
        none(&counts, query);
        assert_eq!(prep, 0, "{query}: nothing prepared below info()");
        // Histogram statistics over float data.
        let query = "sum(irate(m[20s]))";
        let (answer, counts, prep) = q2_case(
            query,
            vec![q2_series()],
            |p| p.selectors[0].histogram_stats = true,
            no_data_edit,
        );
        assert_eq!(sf_values(&answer), ones, "{query}: histogram statistics");
        none(&counts, query);
        assert_eq!(prep, 0, "{query}: histogram statistics");
    }

    /// Q3's input: 2,000 series per selector `a` (id 0) and `b` (id 1),
    /// every 15 s.
    fn q3_planned(query: &str) -> (QueryPlan, SeriesData) {
        let make = |base: u64| -> Vec<FetchedSeries> {
            (0..2_000u64)
                .map(|i| {
                    let instance = format!("host-{i}");
                    series(
                        base + i,
                        &[("instance", instance.as_str())],
                        (0..30)
                            .map(|k| float_at(-150_000 + 15_000 * k, k as f64))
                            .collect(),
                    )
                })
                .collect()
        };
        let planned = plan(
            &crate::parser::parse(query).unwrap(),
            params(0, 300_000, 15_000),
        )
        .expect("plan");
        let mut data = SeriesData::new();
        data.insert(0, make(0));
        data.insert(1, make(10_000));
        (planned, data)
    }

    /// **Q3 (issue #917)**: the series-first route windows no series per
    /// step; the step loop windows each at every step; a step-invariant
    /// branch beside a prepared node is windowed once.
    #[test]
    fn the_series_first_route_windows_nothing_per_step() {
        for (query, root) in [
            ("rate(a[1m])", true),
            ("sum_over_time(a[1m])", true),
            ("sum(rate(a[1m]))", false),
            ("sum by (instance) (sum_over_time(a[1m]))", false),
        ] {
            let (planned, data) = q3_planned(query);
            windowed_visits::reset();
            let (_, counts, _) = evaluate_counted(&planned, &data).expect("evaluate");
            assert_eq!(windowed_visits::get(0), 0, "{query}: series-first windows");
            let taken = if root {
                counts.series_first_roots
            } else {
                counts.series_first_nodes
            };
            assert_eq!(taken, 1, "{query}: taken");
            windowed_visits::reset();
            evaluate_step_loop(&planned, &data).expect("step loop");
            assert_eq!(
                windowed_visits::get(0),
                42_000,
                "{query}: step loop windows"
            );
        }
        let query = "sum(rate(a[1m])) + sum(rate(b[1m] @ 100))";
        let (planned, data) = q3_planned(query);
        windowed_visits::reset();
        let (_, counts, _) = evaluate_counted(&planned, &data).expect("evaluate");
        assert_eq!(counts.series_first_nodes, 1, "{query}: one node prepared");
        assert_eq!(windowed_visits::get(0), 0, "{query}: a");
        assert_eq!(windowed_visits::get(1), 2_000, "{query}: b, once");
    }

    /// E1's fixture with only its last sample per series.
    fn e1_one_sample() -> Vec<FetchedSeries> {
        e1::fixture()
            .into_iter()
            .map(|s| FetchedSeries {
                samples: vec![s.samples.last().expect("a sample").clone()],
                ..s
            })
            .collect()
    }

    /// **MB1 (a), issue #917**: after every series and every output step,
    /// the bound holds at least what the prepared structures hold, less one
    /// series' scratch; each output step and the finalizer's matrix add
    /// exactly their bytes.
    #[test]
    fn the_series_first_route_charges_what_it_holds() {
        let metric = e1::METRIC;
        let cases: Vec<(String, Vec<FetchedSeries>, bool)> = vec![
            (
                format!("sum without (le) (rate({metric}[5m]))"),
                e1::fixture(),
                true,
            ),
            (format!("rate({metric}[5m])"), e1::fixture(), false),
            (format!("rate({metric}[5m])"), e1_one_sample(), false),
        ];
        for (query, series, node) in cases {
            let scratch = series
                .iter()
                .map(|s| s.samples.len() * std::mem::size_of::<Sample>())
                .max()
                .unwrap_or(0) as i64;
            let n_series = series.len();
            let (planned, data) = planned_over(&query, e1::range_params(), series);
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            sf_probe::start();
            let answer = evaluate_counted_with(
                &planned,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
                true,
            );
            let events = sf_probe::stop();
            let (value, counts, _) = answer.expect("evaluate");
            if node {
                assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");
            } else {
                assert_eq!(
                    counts.series_first_roots, 1,
                    "{query}: answered series by series"
                );
            }
            let of = |k: sf_probe::Kind| events.iter().filter(|e| e.kind == k).count();
            assert_eq!(
                of(sf_probe::Kind::Series),
                n_series,
                "{query}: a charge per series"
            );
            if node {
                assert_eq!(of(sf_probe::Kind::Step), 21, "{query}: a charge per step");
            }
            assert_eq!(
                of(sf_probe::Kind::NodeMap),
                usize::from(node),
                "{query}: the prepared nodes' map charged"
            );
            let QueryValue::Matrix(out) = &value else {
                panic!("{query}: a matrix");
            };
            if !node {
                assert_eq!(
                    of(sf_probe::Kind::Finalize),
                    usize::from(!out.is_empty()),
                    "{query}: the finalizer's charge"
                );
            }
            let mut prev = 0u64;
            let recounted = events.iter().filter(|e| e.prepared.is_some()).count();
            assert!(recounted >= 256, "{query}: {recounted} recounts");
            for (i, event) in events.iter().enumerate() {
                if let Some(prepared) = event.prepared {
                    assert!(
                        event.held as i64 >= prepared as i64 - scratch,
                        "{query}: event {i} ({:?}): held {} B, prepared {prepared} B",
                        event.kind,
                        event.held,
                    );
                }
                if let Some(want) = event.expected {
                    assert_eq!(
                        event.held - prev,
                        want,
                        "{query}: event {i} ({:?})",
                        event.kind
                    );
                }
                prev = event.held;
            }
        }
    }

    /// The bytes the memory route counts for merged series (stage 2's
    /// `merged_bytes`): the vector's slots by capacity, each series'
    /// samples, labels and name.
    #[allow(clippy::ptr_arg)] // the vector's capacity is part of the charge
    fn merged_bytes_of(series: &Vec<FetchedSeries>) -> u64 {
        (series.capacity() * std::mem::size_of::<FetchedSeries>()) as u64
            + series
                .iter()
                .map(|s| {
                    (s.samples.capacity() * std::mem::size_of::<Sample>()) as u64
                        + p1_label_bytes(&s.labels, s.metric_name.as_ref())
                })
                .sum::<u64>()
    }

    /// **R3 (issue #917, review round 1)**: a cancel in the middle of a
    /// series stops the series-first route within one window, and an
    /// already cancelled range query is `Cancelled` on both routes even with
    /// no series. The review's weekly moving average: a week at one-minute
    /// steps over a sample every 15 s, cancelled at the 100th window.
    #[test]
    fn a_cancel_stops_the_series_first_route_within_a_window() {
        let week = named_series(
            "m",
            1,
            &[],
            (-5_760..40_320)
                .map(|k| float_at(k * 15_000, ((k * 71) % 97) as f64))
                .collect(),
        );
        for query in ["avg_over_time(m[1d])", "sum(avg_over_time(m[1d]))"] {
            let (planned, data) = planned_over(
                query,
                params_exp(0, 604_740_000, 60_000),
                vec![week.clone()],
            );
            let flag = Arc::new(AtomicBool::new(false));
            sf_probe::cancel_at(100, Arc::clone(&flag));
            let answer = evaluate_counted_with(&planned, &data, CancelToken::new(flag), true);
            let after = sf_probe::windows_after_cancel();
            assert!(
                matches!(answer, Err(PromqlError::Cancelled)),
                "{query}: {answer:?}"
            );
            assert!(after <= 1, "{query}: {after} windows after the cancel");
        }
        for query in ["rate(m[5m])", "sum(rate(m[5m]))"] {
            let (planned, data) = planned_over(query, params(0, 300_000, 15_000), vec![]);
            for allow_direct in [true, false] {
                let armed = CancelToken::new(Arc::new(AtomicBool::new(true)));
                let answer = evaluate_counted_with(&planned, &data, armed, allow_direct);
                assert!(
                    matches!(answer, Err(PromqlError::Cancelled)),
                    "{query}, allow_direct {allow_direct}: {answer:?}"
                );
            }
        }
    }

    /// **MB1 (b), issue #917**: G3 over E1's fixture completes on the
    /// series-first route within the 128 MiB default of
    /// `PULSUS_RECENT_REQUEST_WARN_BYTES`, its merged input included.
    #[test]
    fn g3_completes_series_first_within_the_default_limit() {
        let series = e1::fixture();
        let merged = merged_bytes_of(&series);
        let (_, g3, _) = e1::QUERIES[0];
        let (planned, data) = planned_over(g3, e1::range_params(), series);
        let bound = ByteBound::new(merged, 128 << 20, 1 << 30);
        let answer = evaluate_counted_with(
            &planned,
            &data,
            CancelToken::never().with_bound(Arc::clone(&bound)),
            true,
        );
        let (_, counts, _) = answer.expect("G3 completes");
        assert_eq!(counts.series_first_nodes, 1, "G3's aggregate prepared");
        assert_eq!(
            bound.crossed_at(),
            None,
            "held {} B of 128 MiB",
            bound.held()
        );
    }

    /// **Addendum r2**: a bound records the bytes held when its count first
    /// passed the warning threshold, and trips only past the limit.
    #[test]
    fn the_bound_records_where_it_crossed_the_threshold() {
        let bound = ByteBound::new(10, 100, 1_000);
        bound.charge(60);
        assert_eq!(bound.crossed_at(), None, "70 of 100");
        bound.charge(60);
        assert_eq!(bound.crossed_at(), Some(130), "the first count past 100");
        bound.charge(60);
        assert_eq!(bound.crossed_at(), Some(130), "kept");
        assert!(!bound.tripped(), "190 of 1,000");
        bound.charge(900);
        assert!(bound.tripped(), "1,090 of 1,000");
        let over = ByteBound::new(200, 100, 1_000);
        assert_eq!(over.crossed_at(), Some(200), "a base past the threshold");
    }

    // -- issue #964 part 1: label sets shared, counter drops found once --

    /// Series by metric name (`""` for a selector without one).
    type ByName<'a> = Vec<(&'a str, Vec<FetchedSeries>)>;

    /// The plan of `query` on `plan_params`, each selector given the series
    /// listed under its metric name.
    fn planned_named(
        query: &str,
        plan_params: PlanParams,
        by_name: &ByName<'_>,
    ) -> (QueryPlan, SeriesData) {
        let planned = plan(&crate::parser::parse(query).unwrap(), plan_params).expect("plan");
        let mut data = SeriesData::new();
        for sel in &planned.selectors {
            let name = sel.metric_name.as_deref().unwrap_or("");
            let (_, series) = by_name
                .iter()
                .find(|(n, _)| *n == name)
                .expect("series for the selector");
            data.insert(sel.id, series.clone());
        }
        (planned, data)
    }

    /// `query` through `evaluate_counted` and through the step loop, with the
    /// counter-drop comparisons each made.
    fn sf_compared(query: &str, planned: &QueryPlan, data: &SeriesData) -> (Routed, u64, u64) {
        window::drop_probe::take();
        let new = evaluate_counted(planned, data);
        let new_compared = window::drop_probe::take();
        let old = evaluate_step_loop(planned, data);
        let old_compared = window::drop_probe::take();
        assert_eq!(
            sf_projection(query, &new),
            sf_projection(query, &old),
            "{query}: evaluate and the step loop"
        );
        (new, new_compared, old_compared)
    }

    /// **T4.1 (issue #964)**: the series-first route compares each adjacent
    /// pair of a series once, not once per window.
    #[test]
    fn counter_drops_are_found_once_per_series() {
        let query = "sum(increase(m[5m]))";
        let samples = (0..100i64)
            .map(|k| float_at(k * 15_000, (k % 7) as f64 + (k / 7) as f64 * 0.5))
            .collect();
        let (planned, data) = planned_over(
            query,
            params(300_000, 900_000, 15_000),
            vec![series(1, &[("job", "a")], samples)],
        );
        let (answer, new, old) = sf_compared(query, &planned, &data);
        let (_, counts, _) = answer.expect("evaluates");
        assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");
        assert_eq!(new, 99, "one comparison per adjacent pair");
        assert!(old > 41 * 19, "the step loop walks each window: {old}");
    }

    /// The three series of T4.2, stale markers included: a repeating
    /// pattern with drops, NaN and `-0.0`; the same shifted below zero;
    /// the pattern with a stale marker every 9 samples.
    fn drops_fixture() -> Vec<FetchedSeries> {
        const PATTERN: [f64; 15] = [
            10.0,
            11.0,
            12.0,
            5.0,
            6.0,
            7.0,
            1.0,
            2.0,
            3.0,
            0.5,
            -0.0,
            4.0,
            f64::NAN,
            5.0,
            2.0,
        ];
        let stale = f64::from_bits(STALE_NAN_BITS);
        let make = |value_of: &dyn Fn(usize) -> f64| -> Vec<Sample> {
            (0..120usize)
                .map(|k| float_at(k as i64 * 15_000, value_of(k)))
                .collect()
        };
        vec![
            series(1, &[("job", "a"), ("i", "1")], make(&|k| PATTERN[k % 15])),
            series(
                2,
                &[("job", "a"), ("i", "2")],
                make(&|k| PATTERN[k % 15] - 13.5),
            ),
            series(
                3,
                &[("job", "b"), ("i", "3")],
                make(&|k| if k % 9 == 8 { stale } else { PATTERN[k % 15] }),
            ),
        ]
    }

    /// **T4.2 (issue #964)**: `rate`, `increase` and `delta` answer on the
    /// series-first route as on the step loop, at the root and under an
    /// aggregate, with drops at every window offset.
    #[test]
    fn rate_increase_delta_answer_as_the_step_loop() {
        let plan_params = params(0, 1_800_000, 15_000);
        for function in ["rate", "increase", "delta"] {
            let query = format!("{function}(m[1m])");
            let (planned, data) = planned_over(&query, plan_params, drops_fixture());
            let (_, counts) = sf_both(&query, &planned, &data);
            assert_eq!(counts.series_first_roots, 1, "{query}: root taken");
            let query = format!("sum by (job) ({function}(m[1m]))");
            let (planned, data) = planned_over(&query, plan_params, drops_fixture());
            let (_, counts) = sf_both(&query, &planned, &data);
            assert_eq!(counts.series_first_nodes, 1, "{query}: prepared");
        }
    }

    /// **T4.3 (issue #964)**: each window's correction list, from the drops
    /// found once, is `summarize_counter`'s, element for element.
    #[test]
    fn each_windows_corrections_are_summarize_counters() {
        for fetched in drops_fixture() {
            let samples: Vec<Sample> = fetched
                .samples
                .iter()
                .filter(|x| !x.is_stale())
                .cloned()
                .collect();
            let drops = window::drops(&samples);
            for lo in 0..samples.len() {
                for hi in lo + 1..=(lo + 6).min(samples.len()) {
                    let got: Vec<u64> = window::corrections(&samples, &drops, lo, hi)
                        .iter()
                        .map(|c| c.to_bits())
                        .collect();
                    let want: Vec<u64> = window::summarize_counter(&samples[lo..hi])
                        .expect("a window")
                        .corrections
                        .iter()
                        .map(|c| c.to_bits())
                        .collect();
                    assert_eq!(got, want, "series {:?}, [{lo}, {hi})", fetched.labels);
                }
            }
        }
    }

    /// **T4.5 (issue #964)**: a drop whose pair straddles the window start
    /// is not a correction.
    #[test]
    fn a_drop_straddling_the_window_start_is_not_a_correction() {
        let query = "increase(m[45s])";
        let samples = [1.0, 2.0, 3.0, 1.0, 2.0, 3.0]
            .iter()
            .enumerate()
            .map(|(k, &v)| float_at((k as i64 + 1) * 15_000, v))
            .collect();
        let (planned, data) = planned_over(
            query,
            params(45_000, 90_000, 15_000),
            vec![series(1, &[("job", "a")], samples)],
        );
        let (answer, new, _) = sf_compared(query, &planned, &data);
        let (QueryValue::Matrix(matrix), counts, _) = answer.expect("evaluates") else {
            panic!("a matrix");
        };
        assert_eq!(counts.series_first_roots, 1, "{query}: root taken");
        let at_90 = matrix[0]
            .points
            .iter()
            .find(|p| p.t_ms == 90_000)
            .expect("a point at 90 s");
        assert_eq!(at_90.v.to_bits(), 3.0f64.to_bits(), "(3 - 1) x 45/30");
        assert_eq!(new, 5, "one comparison per adjacent pair");
    }

    /// **T4.4 (issue #964)**: corrections are added in time order, which
    /// reaches the value at `2^54`.
    #[test]
    fn corrections_are_added_in_time_order() {
        let query = "increase(m[1m])";
        let big = 2f64.powi(54);
        let samples = vec![
            float_at(15_000, big),
            float_at(30_000, 0.0),
            float_at(45_000, 1.0),
            float_at(60_000, 0.0),
        ];
        let (planned, data) = planned_over(
            query,
            params(60_000, 60_000, 15_000),
            vec![series(1, &[("job", "a")], samples)],
        );
        let (answer, new, _) = sf_compared(query, &planned, &data);
        let (_, counts, _) = answer.as_ref().expect("evaluates");
        assert_eq!(counts.series_first_roots, 1, "{query}: root taken");
        let got: Vec<u64> = sf_values(&answer).iter().map(|v| v.to_bits()).collect();
        assert_eq!(got, vec![(1.0 * (60.0 / 45.0f64)).to_bits()]);
        assert_eq!(new, 3, "one comparison per adjacent pair");
    }

    /// **T2.1 (issue #964)**: a label set's clone shares its pairs, and a
    /// write to a clone leaves the original as it was.
    #[test]
    fn a_label_set_clone_shares_its_pairs() {
        let original = Labels::new((0..10).map(|i| (format!("k{i}"), format!("v{i}"))));
        let before = alloc_meter::live();
        let copied = original.clone();
        let after = alloc_meter::live();
        assert_eq!(after, before, "a clone allocates nothing");
        let mut edited = original.clone();
        edited.set(String::from("z"), "1".into());
        assert_eq!(original.0.len(), 10, "the original keeps its pairs");
        assert_eq!(original.get("z"), None, "the original has no z");
        assert_eq!(edited.get("z"), Some("1"));
        assert_eq!(copied, original);
    }

    /// **T2.2 (issue #964)**: `label_replace` rewrites each step's copy,
    /// never the fetched series' shared labels.
    #[test]
    fn label_replace_never_rewrites_the_fetched_labels() {
        let query = r#"label_replace(m, "src", "x$1", "src", "(.*)")"#;
        let samples = (0..4i64).map(|k| float_at(k * 15_000, k as f64)).collect();
        let (planned, data) = planned_over(
            query,
            params(0, 45_000, 15_000),
            vec![series(1, &[("src", "a")], samples)],
        );
        let (answer, _) = sf_both(query, &planned, &data);
        let Ok((QueryValue::Matrix(matrix), _, _)) = answer else {
            panic!("a matrix: {answer:?}");
        };
        assert_eq!(matrix.len(), 1, "one series: {matrix:?}");
        assert_eq!(
            matrix[0].labels,
            Labels::new([("src".to_string(), "xa".to_string())])
        );
        assert_eq!(matrix[0].points.len(), 4, "every step");
    }

    /// **T2.3 (issue #964)**: the errors of a duplicate label set, a
    /// many-to-many match and a `group_left` with two equal outputs are
    /// today's text on both routes.
    #[test]
    fn duplicate_errors_keep_their_text() {
        let plan_params = params(0, 30_000, 15_000);
        let every = |value: f64| {
            (0..3i64)
                .map(|k| float_at(k * 15_000, value))
                .collect::<Vec<_>>()
        };
        let cases: [(&str, ByName<'_>, &str); 3] = [
            (
                r#"label_replace(m, "a", "z", "a", ".*")"#,
                vec![(
                    "m",
                    vec![
                        series(1, &[("a", "1"), ("b", "x")], every(1.0)),
                        series(2, &[("a", "2"), ("b", "x")], every(2.0)),
                    ],
                )],
                T2_3_LABEL_REPLACE,
            ),
            (
                "a * on (job) b",
                vec![
                    (
                        "a",
                        vec![series(1, &[("job", "x"), ("i", "1")], every(1.0))],
                    ),
                    (
                        "b",
                        vec![
                            series(2, &[("job", "x"), ("i", "1")], every(2.0)),
                            series(3, &[("job", "x"), ("i", "2")], every(3.0)),
                        ],
                    ),
                ],
                T2_3_MANY_TO_MANY,
            ),
            (
                r#"{__name__=~"a1|a2"} * on (job) group_left b"#,
                vec![
                    (
                        "",
                        vec![
                            named_series("a1", 1, &[("job", "x")], every(1.0)),
                            named_series("a2", 2, &[("job", "x")], every(2.0)),
                        ],
                    ),
                    ("b", vec![series(3, &[("job", "x")], every(3.0))]),
                ],
                T2_3_GROUP_LEFT,
            ),
        ];
        for (query, by_name, want) in cases {
            let (planned, data) = planned_named(query, plan_params, &by_name);
            let (answer, _) = sf_both(query, &planned, &data);
            let Err(error) = answer else {
                panic!("{query}: an error: {answer:?}");
            };
            assert_eq!(error.to_string(), want, "{query}");
        }
    }

    /// T2.3's error texts, recorded before label sets were shared.
    const T2_3_LABEL_REPLACE: &str = "vector cannot contain metrics with the same labelset";
    const T2_3_MANY_TO_MANY: &str = "found duplicate series for the match group {job=\"x\"} \
        on the right hand-side of the operation: \
        [{__name__=\"b\", i=\"2\", job=\"x\"}, {__name__=\"b\", i=\"1\", job=\"x\"}];\
        many-to-many matching not allowed: matching labels must be unique on one side";
    const T2_3_GROUP_LEFT: &str =
        "multiple matches for labels: grouping labels must ensure unique matches";

    /// **T2.4 (issue #964)**: two distinct warnings in one range query
    /// arrive through `evaluate` in today's order and text.
    #[test]
    fn two_warnings_keep_their_order_and_text() {
        let query = "sum(h) or rate(g_total[1m])";
        let floats = (0..7i64).map(|k| float_at(k * 15_000, k as f64)).collect();
        let hists = (0..7i64).map(|k| Sample::hist(k * 15_000, h1())).collect();
        let mixed = (0..7i64)
            .map(|step| {
                if step % 2 == 0 {
                    float_at(step * 15_000, step as f64)
                } else {
                    Sample::hist(step * 15_000, h1())
                }
            })
            .collect();
        let (planned, data) = planned_named(
            query,
            params(60_000, 90_000, 15_000),
            &vec![
                (
                    "h",
                    vec![
                        series(1, &[("job", "f")], floats),
                        series(2, &[("job", "h")], hists),
                    ],
                ),
                ("g_total", vec![series(3, &[("job", "g")], mixed)]),
            ],
        );
        let (_, annotations) = super::evaluate(&planned, &data).expect("evaluates");
        let (warnings, infos) = annotations.as_strings(query, 10, 10);
        assert_eq!(warnings, T2_4_WARNINGS.to_vec());
        assert!(infos.is_empty(), "{infos:?}");
    }

    /// T2.4's warnings, recorded before label sets were shared.
    const T2_4_WARNINGS: [&str; 2] = [
        "PromQL warning: encountered a mix of histograms and floats for aggregation (1:5)",
        "PromQL warning: encountered a mix of histograms and floats for metric name \"g_total\" (1:16)",
    ];

    /// **T2.5 (issue #964)**: the memory route's charge for each query is
    /// at most the figure recorded before label sets were shared.
    #[test]
    fn no_charge_rises_with_shared_label_sets() {
        let plan_params = params_exp(0, 300_000, 15_000);
        for (query, base) in T2_5_CHARGES {
            let (planned, data) = planned_over(query, plan_params, fixture_fq());
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            evaluate_cancellable(
                &planned,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            )
            .expect("evaluates");
            assert!(
                bound.held() <= base,
                "{query}: {} B against {base} B",
                bound.held()
            );
        }
    }

    /// T2.5's charges, recorded before label sets were shared.
    const T2_5_CHARGES: [(&str, u64); 4] = [
        ("m", 45_494),
        ("m * 1", 43_318),
        ("sum by (job) (rate(m[1m]))", 25_500),
        (r#"label_replace(m, "dst", "$1", "job", "(.*)")"#, 49_518),
    ];

    // -- issue #964 part 2: an aggregate keeps its groups from step to step --

    /// Four series of `m`, `instance` `i0`…`i3`, `job` a, a, b, b; series
    /// `j` with 80 samples at `−300 s + 15 s·k`, value `j + 1 + k`.
    fn p2_four() -> Vec<FetchedSeries> {
        let jobs = ["a", "a", "b", "b"];
        (0..4u64)
            .map(|j| {
                let instance = format!("i{j}");
                let samples = (0..80i64)
                    .map(|k| float_at(-300_000 + 15_000 * k, (j as i64 + 1 + k) as f64))
                    .collect();
                series(
                    j + 1,
                    &[("instance", instance.as_str()), ("job", jobs[j as usize])],
                    samples,
                )
            })
            .collect()
    }

    /// The allocations of one `evaluate_counted` and of one step-loop run.
    fn p2_allocs(planned: &QueryPlan, data: &SeriesData) -> (u64, u64) {
        let a0 = alloc_meter::allocs();
        let new = evaluate_counted(planned, data);
        let a1 = alloc_meter::allocs();
        drop(new);
        let a2 = alloc_meter::allocs();
        let old = evaluate_step_loop(planned, data);
        let a3 = alloc_meter::allocs();
        drop(old);
        (a1 - a0, a3 - a2)
    }

    /// The most live bytes above the start during one `evaluate_counted`
    /// and during one step-loop run.
    fn p2_peaks(planned: &QueryPlan, data: &SeriesData) -> (i64, i64) {
        let new_start = alloc_meter::peak_start();
        let new = evaluate_counted(planned, data);
        let new_peak = alloc_meter::peak_since(new_start);
        drop(new);
        let old_start = alloc_meter::peak_start();
        let old = evaluate_step_loop(planned, data);
        let old_peak = alloc_meter::peak_since(old_start);
        drop(old);
        (new_peak, old_peak)
    }

    /// `(t, v)` points.
    type P2Points = Vec<(i64, f64)>;

    /// The `(t, v)` points of a one-series matrix.
    fn p2_points(answer: &Routed) -> Vec<(i64, f64)> {
        let Ok((QueryValue::Matrix(matrix), _, _)) = answer else {
            panic!("a matrix: {answer:?}");
        };
        assert_eq!(matrix.len(), 1, "one series: {matrix:?}");
        matrix[0].points.iter().map(|p| (p.t_ms, p.v)).collect()
    }

    /// **T1**: an aggregate over a plain selector reads the fetched series
    /// and builds no vector per step.
    #[test]
    fn p2_t1_an_aggregate_over_a_selector_builds_no_vector() {
        let query = "sum by (job) (m)";
        let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.aggregate_selected_steps, 61);
        let (new, old) = p2_allocs(&planned, &data);
        assert!(new <= 2 * 61, "{new} allocations; the step loop {old}");
    }

    /// **T2**: an aggregate over another child finds each member's group
    /// once, not at every step.
    #[test]
    fn p2_t2_an_aggregate_finds_each_group_once() {
        let query = "sum by (job) (m * 2)";
        let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.aggregate_cached_steps, 61);
        let (new, old) = p2_allocs(&planned, &data);
        assert!(
            old.saturating_sub(new) >= 4 * 4 * 59,
            "{new} allocations; the step loop {old}"
        );
    }

    /// **T2b**: the ungrouped aggregate makes no key per member.
    #[test]
    fn p2_t2b_the_ungrouped_aggregate_makes_no_key_per_member() {
        let query = "sum(m * 2)";
        let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.aggregate_cached_steps, 61);
        let (new, old) = p2_allocs(&planned, &data);
        assert!(
            old.saturating_sub(new) >= 4 * 61,
            "{new} allocations; the step loop {old}"
        );
    }

    /// **T3**: every op, grouping and child equals the step loop.
    #[test]
    fn p2_t3_every_op_and_grouping_equals_the_step_loop() {
        let ops = [
            "sum", "avg", "min", "max", "count", "group", "stddev", "stdvar",
        ];
        let groupings = ["", "by (job)", "without (instance)", "by (__name__, job)"];
        let sel = r#"{__name__=~"m|n"}"#;
        let by: ByName<'_> = vec![("", fixture_fq())];
        let plan_params = params(0, 300_000, 15_000);
        let mut compared = 0;
        for op in ops {
            for grouping in groupings {
                for (child, selected) in [(sel.to_string(), true), (format!("{sel} > -Inf"), false)]
                {
                    let query = format!("{op} {grouping} ({child})");
                    let (planned, data) = planned_named(&query, plan_params, &by);
                    let (answer, counts) = sf_both(&query, &planned, &data);
                    assert!(
                        answer.is_ok(),
                        "{query}: {}",
                        sf_projection(&query, &answer)
                    );
                    if selected {
                        assert_eq!(counts.aggregate_selected_steps, 21, "{query}");
                    } else {
                        assert_eq!(counts.aggregate_cached_steps, 21, "{query}");
                    }
                    compared += 1;
                }
            }
        }
        assert_eq!(compared, 64);
        for (query, steps) in [
            (r#"sum by (job) ({__name__=~"m|n"} offset 1m)"#, 21),
            (r#"sum by (job) ({__name__=~"m|n"} @ 60)"#, 1),
            (
                r#"max_over_time(sum by (job) ({__name__=~"m|n"})[1m:15s])"#,
                24,
            ),
        ] {
            let (planned, data) = planned_named(query, plan_params, &by);
            let (answer, counts) = sf_both(query, &planned, &data);
            assert!(answer.is_ok(), "{query}: {}", sf_projection(query, &answer));
            assert_eq!(counts.aggregate_selected_steps, steps, "{query}");
        }
    }

    /// **T4**: the selected sample follows the selector's rules: a stale
    /// marker ends the series, the lookback's lower edge is excluded, and
    /// the offset shifts the read.
    #[test]
    fn p2_t4_the_selected_sample_follows_the_selector() {
        let stale = f64::from_bits(STALE_NAN_BITS);
        let cases: [(&str, PlanParams, Vec<Sample>, P2Points, u64); 3] = [
            (
                "sum(m)",
                params(0, 60_000, 15_000),
                vec![
                    float_at(0, 1.0),
                    float_at(30_000, 2.0),
                    float_at(45_000, stale),
                ],
                vec![(0, 1.0), (15_000, 1.0), (30_000, 2.0)],
                5,
            ),
            (
                "sum(m)",
                params(0, 300_000, 150_000),
                vec![float_at(0, 5.0)],
                vec![(0, 5.0), (150_000, 5.0)],
                3,
            ),
            (
                "sum(m offset 1m)",
                params(60_000, 120_000, 60_000),
                vec![
                    float_at(0, 1.0),
                    float_at(60_000, 2.0),
                    float_at(120_000, 3.0),
                ],
                vec![(60_000, 1.0), (120_000, 2.0)],
                2,
            ),
        ];
        for (query, plan_params, samples, want, steps) in cases {
            let (planned, data) = planned_over(
                query,
                plan_params,
                vec![series(1, &[("job", "a")], samples)],
            );
            let (answer, counts) = sf_both(query, &planned, &data);
            assert_eq!(p2_points(&answer), want, "{query}");
            assert_eq!(counts.aggregate_selected_steps, steps, "{query}");
        }
    }

    /// **T5**: a histogram member hands the node back to today's code for
    /// the rest of the evaluation, with nothing partly folded returned. The
    /// histograms at 90 s leave the lookback at 390 s; the steps after that
    /// are float only, and the node must not take them back.
    #[test]
    fn p2_t5_a_histogram_hands_the_node_back() {
        let mut ser = p2_four();
        ser[2]
            .samples
            .retain(|x| x.t_ms < 90_000 || x.t_ms > 105_000);
        ser[2].samples.push(Sample::hist(90_000, h1()));
        ser[2].samples.sort_by_key(|x| x.t_ms);
        ser.push(series(
            5,
            &[("instance", "i4"), ("job", "h")],
            vec![Sample::hist(90_000, h1())],
        ));
        for (query, selected) in [("sum by (job) (m)", true), ("sum by (job) (m * 1)", false)] {
            let (planned, data) = planned_over(query, params(0, 420_000, 15_000), ser.clone());
            let (answer, counts) = sf_both(query, &planned, &data);
            let old = evaluate_step_loop(&planned, &data);
            let hs = |answer: &Routed| -> Vec<pulsus_model::FloatHistogram> {
                let Ok((QueryValue::Matrix(matrix), _, _)) = answer else {
                    panic!("a matrix: {answer:?}");
                };
                matrix
                    .iter()
                    .filter(|s| s.labels.get("job") == Some("h"))
                    .flat_map(|s| s.points.iter().map(|p| (**p.h.as_ref().unwrap()).clone()))
                    .collect()
            };
            let (new_hists, old_hists) = (hs(&answer), hs(&old));
            // Group `h` from 90 s to 375 s.
            assert_eq!(new_hists.len(), 20, "{query}");
            assert_eq!(old_hists.len(), 20, "{query}");
            for (new_hist, old_hist) in new_hists.iter().zip(&old_hists) {
                assert!(new_hist.bits_eq(old_hist), "{query}");
                assert_eq!(
                    new_hist.counter_reset_hint, old_hist.counter_reset_hint,
                    "{query}"
                );
                assert_eq!(
                    (new_hist.count.to_bits(), new_hist.sum.to_bits()),
                    (h1().count.to_bits(), h1().sum.to_bits()),
                    "{query}"
                );
            }
            let steps = if selected {
                counts.aggregate_selected_steps
            } else {
                counts.aggregate_cached_steps
            };
            assert_eq!(steps, 6, "{query}");
        }
    }

    /// **T6**: the outer sum folds the inner output in label order, so a
    /// group that appears late takes its place in that order.
    #[test]
    fn p2_t6_a_late_group_takes_its_place() {
        let mx = f64::MAX;
        let every = |from: i64, v: f64| (from..6).map(|k| float_at(k * 15_000, v)).collect();
        let fixtures = [
            (
                vec![
                    series(1, &[("job", "a")], every(3, mx)),
                    series(2, &[("job", "b")], every(0, mx)),
                    series(3, &[("job", "c")], every(0, -mx)),
                ],
                [0.0, 0.0, 0.0, f64::INFINITY, f64::INFINITY, f64::INFINITY],
            ),
            (
                vec![
                    series(1, &[("job", "a")], every(0, mx)),
                    series(2, &[("job", "b")], every(0, -mx)),
                    series(3, &[("job", "c")], every(3, mx)),
                ],
                [0.0, 0.0, 0.0, mx, mx, mx],
            ),
        ];
        for (ser, want) in fixtures {
            for (query, selected, cached) in [
                ("sum(sum by (job) (m))", 6, 6),
                ("sum(sum by (job) (m * 1))", 0, 12),
            ] {
                let (planned, data) = planned_over(query, params(0, 75_000, 15_000), ser.clone());
                let (answer, counts) = sf_both(query, &planned, &data);
                assert_eq!(sf_values(&answer), want, "{query}");
                assert_eq!(
                    (
                        counts.aggregate_selected_steps,
                        counts.aggregate_cached_steps
                    ),
                    (selected, cached),
                    "{query}"
                );
            }
        }
    }

    /// **T7**: two names with one label set are one group.
    #[test]
    fn p2_t7_equal_keys_at_two_addresses_are_one_group() {
        let by: ByName<'_> = vec![(
            "",
            vec![
                named_series("a", 1, &[("job", "x")], vec![float_at(0, 1.5)]),
                named_series("b", 2, &[("job", "x")], vec![float_at(0, 2.25)]),
            ],
        )];
        let query = r#"sum by (job) ({__name__=~"a|b"} * 1)"#;
        let (planned, data) = planned_named(query, params(0, 30_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        let Ok((value, _, _)) = &answer else {
            panic!("{answer:?}");
        };
        let want = vec![(
            Labels::new([("job".to_string(), "x".to_string())]),
            None,
            true,
            [0, 15_000, 30_000]
                .map(|t| (t, 3.75f64.to_bits(), false))
                .to_vec(),
        )];
        assert_eq!(bits(value), want);
        assert_eq!(counts.aggregate_cached_steps, 3);
    }

    /// **T8**: one label set carrying two names is two groups under
    /// `by (__name__)`.
    #[test]
    fn p2_t8_one_address_with_two_names_is_two_groups() {
        let ser = vec![series(
            1,
            &[("job", "a")],
            (0..3).map(|k| float_at(k * 15_000, 2.0)).collect(),
        )];
        let query =
            r#"sum by (__name__) (label_replace(m, "__name__", "x", "", "") or on (__name__) m)"#;
        let by: ByName<'_> = vec![("m", ser)];
        let (planned, data) = planned_named(query, params(0, 30_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix: {answer:?}");
        };
        let got: Vec<(Option<&str>, P2Points)> = matrix
            .iter()
            .map(|range_series| {
                (
                    range_series.metric_name.as_deref(),
                    range_series.points.iter().map(|p| (p.t_ms, p.v)).collect(),
                )
            })
            .collect();
        let points = vec![(0, 2.0), (15_000, 2.0), (30_000, 2.0)];
        assert_eq!(got, [(Some("m"), points.clone()), (Some("x"), points)]);
        assert_eq!(counts.aggregate_cached_steps, 3);
    }

    /// **T9**: a child whose label sets are new at every step frees the
    /// address map, and the node then costs no more than the step loop.
    #[test]
    fn p2_t9_unstable_addresses_free_the_map() {
        let query = r#"sum by (job) (label_join(m, "x", "-", "job"))"#;
        let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.aggregate_cached_steps, 61);
        assert_eq!(counts.aggregate_addresses_off, 1);
        assert_eq!(counts.aggregate_address_capacity, 0);
        let (new, old) = p2_allocs(&planned, &data);
        assert!(new <= old, "{new} allocations; the step loop {old}");
        let (new, old) = p2_peaks(&planned, &data);
        assert!(new <= old, "peak {new} B; the step loop {old} B");
    }

    /// **T11**: an instant query takes the new routes at no more than the
    /// node's fixed allocations over the step loop's.
    #[test]
    fn p2_t11_an_instant_query() {
        for (query, selected, cached) in [
            ("sum by (job) (m)", 1, 0),
            ("sum by (job) (m * 2)", 0, 1),
            ("sum(m * 2)", 0, 1),
        ] {
            let (planned, data) = planned_over(query, params(60_000, 60_000, 0), p2_four());
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(
                (
                    counts.aggregate_selected_steps,
                    counts.aggregate_cached_steps
                ),
                (selected, cached),
                "{query}"
            );
            let (new, old) = p2_allocs(&planned, &data);
            assert!(
                new <= old + 8,
                "{query}: {new} allocations; the step loop {old}"
            );
        }
    }

    /// **T12**: the memory route charges what it charged before the node
    /// kept state.
    #[test]
    fn p2_t12_no_charge_is_added_for_the_node_state() {
        for (query, base) in P2_T12_CHARGES {
            let (planned, data) = planned_over(query, params(0, 300_000, 15_000), fixture_fq());
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            evaluate_cancellable(
                &planned,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
            )
            .expect("evaluates");
            assert_eq!(bound.held(), base, "{query}");
        }
    }

    /// T12's charges, recorded before the node kept state.
    const P2_T12_CHARGES: [(&str, u64); 2] =
        [("sum by (job) (m)", 3_768), ("sum by (job) (m * 1)", 3_768)];

    /// 240 pods, pod `j` with 60 samples every 15 s from `15 s·j`; pod
    /// names are 48 characters.
    fn p2_rolling() -> Vec<FetchedSeries> {
        (0..240u64)
            .map(|j| {
                let pod = format!("pod-{j:03}-{}", "x".repeat(40));
                let from = 15_000 * j as i64;
                let samples = (0..60i64)
                    .map(|k| float_at(from + 15_000 * k, (j as i64 + k) as f64))
                    .collect();
                series(
                    j + 1,
                    &[("namespace", "ns"), ("pod", pod.as_str())],
                    samples,
                )
            })
            .collect()
    }

    /// **T13**: under pod turnover the node keeps only about the groups
    /// present, and holds no more at its peak than the step loop.
    #[test]
    fn p2_t13_turnover_keeps_only_the_present_groups() {
        assert_eq!(format!("pod-000-{}", "x".repeat(40)).len(), 48);
        // Pods with a sample in (3,300 s, 3,600 s]: 162 ≤ j ≤ 239.
        let present = 78;
        for (query, selected, cached) in [
            ("sum by (pod) (m)", 241, 0),
            ("sum by (pod) (m * 1)", 0, 241),
            ("sum(sum by (pod) (m))", 241, 241),
            ("sum(sum by (pod) (m * 1))", 0, 482),
        ] {
            let (planned, data) = planned_over(query, params(0, 3_600_000, 15_000), p2_rolling());
            let (_, counts) = sf_both(query, &planned, &data);
            assert!(
                counts.aggregate_groups_kept <= 2 * present,
                "{query}: {counts:?}"
            );
            let (new, old) = p2_peaks(&planned, &data);
            assert!(new <= old, "{query}: peak {new} B; the step loop {old} B");
            assert_eq!(
                (
                    counts.aggregate_selected_steps,
                    counts.aggregate_cached_steps
                ),
                (selected, cached),
                "{query}"
            );
        }
    }

    /// **T14**: one group over many series keeps one group, with no group
    /// structure sized to the input, and the ungrouped aggregate holds a
    /// fixed amount over the step loop.
    #[test]
    fn p2_t14_one_group_over_many_series() {
        for count in [2_000u64, 8_000] {
            let ser: Vec<FetchedSeries> = (0..count)
                .map(|j| {
                    let instance = format!("host-{j}");
                    let samples = (0..80i64)
                        .map(|k| float_at(-300_000 + 15_000 * k, k as f64))
                        .collect();
                    series(
                        j + 1,
                        &[("instance", instance.as_str()), ("job", "a")],
                        samples,
                    )
                })
                .collect();
            for (query, grouped, selected) in [
                ("sum(m * 2)", false, false),
                ("sum by (job) (m * 2)", true, false),
                ("sum(m)", false, true),
            ] {
                let (planned, data) = planned_over(query, params(0, 900_000, 15_000), ser.clone());
                let (_, counts) = sf_both(query, &planned, &data);
                assert!(
                    counts.aggregate_group_capacity <= 4,
                    "{query} at {count}: {counts:?}"
                );
                let (new, old) = p2_peaks(&planned, &data);
                // The grouped query adds the address map, one entry per
                // member (§2.5): an address, a `Weak` and an ordinal, a
                // control byte, and at most 16/7 slots per entry — under
                // 64 bytes an entry.
                let allowed = if grouped {
                    1_024 + 64 * count as i64
                } else {
                    1_024
                };
                assert!(
                    new <= old + allowed,
                    "{query} at {count}: peak {new} B; the step loop {old} B"
                );
                let steps = if selected {
                    counts.aggregate_selected_steps
                } else {
                    counts.aggregate_cached_steps
                };
                assert_eq!(steps, 61, "{query} at {count}");
            }
        }
    }

    /// **T15**: an empty step costs the node nothing.
    #[test]
    fn p2_t15_an_empty_step_costs_nothing() {
        for query in ["sum(m == -1)", "sum by (job) (m == -1)", "sum(m * 2 == -1)"] {
            let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
            let (answer, counts) = sf_both(query, &planned, &data);
            let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
                panic!("a matrix: {answer:?}");
            };
            assert!(matrix.is_empty(), "{query}: {matrix:?}");
            let (new, old) = p2_allocs(&planned, &data);
            assert!(
                new <= old + 2,
                "{query}: {new} allocations; the step loop {old}"
            );
            assert_eq!(counts.aggregate_cached_steps, 61, "{query}");
        }
    }

    /// Pods `p0`…`p7` in `order`, value `100(j+1) + k`, every 15 s from
    /// −300 s. Survivors run to 885 s; the others stop at 150 s, except
    /// `back`, which returns from 600 s.
    fn p2_scale_down(order: &[u64], survivors: &[u64], back: u64) -> Vec<FetchedSeries> {
        order
            .iter()
            .map(|&j| {
                let pod = format!("p{j}");
                let samples = (0..80i64)
                    .map(|k| (k, -300_000 + 15_000 * k))
                    .filter(|&(_, t)| {
                        survivors.contains(&j) || t <= 150_000 || (j == back && t >= 600_000)
                    })
                    .map(|(k, t)| float_at(t, (100 * (j as i64 + 1) + k) as f64))
                    .collect();
                series(j + 1, &[("pod", pod.as_str())], samples)
            })
            .collect()
    }

    /// **T16**: each kept group keeps its own series across `compact`,
    /// whatever the fetch order and wherever the survivors sort.
    #[test]
    fn p2_t16_groups_keep_their_series_across_compact() {
        let orders: [[u64; 8]; 3] = [
            [0, 1, 2, 3, 4, 5, 6, 7],
            [7, 6, 5, 4, 3, 2, 1, 0],
            [3, 7, 1, 5, 0, 4, 2, 6],
        ];
        // Survivors at the start, middle and end of the key order, and
        // spread; each with the pod that returns.
        let sets: [(&[u64], u64); 4] = [(&[0, 1], 5), (&[3, 4], 0), (&[6, 7], 2), (&[0, 4, 7], 1)];
        // (query, P1 route, address map freed)
        let queries = [
            ("sum by (pod) (m)", true, 0),
            ("sum by (pod) (m * 1)", false, 0),
            (r#"sum by (pod) (label_join(m, "x", "-", "pod"))"#, false, 1),
        ];
        let mut cases = 0;
        for order in &orders {
            for &(survivors, back) in &sets {
                for &(query, selected, off) in &queries {
                    let data = p2_scale_down(order, survivors, back);
                    let (planned, data) = planned_over(query, params(0, 900_000, 15_000), data);
                    let (_, counts) = sf_both(query, &planned, &data);
                    let ctx = format!("{query}, order {order:?}, survivors {survivors:?}");
                    let steps = if selected {
                        counts.aggregate_selected_steps
                    } else {
                        counts.aggregate_cached_steps
                    };
                    assert_eq!(steps, 61, "{ctx}");
                    assert_eq!(counts.aggregate_addresses_off, off, "{ctx}");
                    assert_eq!(
                        counts.aggregate_groups_kept,
                        survivors.len() as u64 + 1,
                        "{ctx}"
                    );
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 36);
    }

    // -- issue #964 part 3a: matching and `label_replace` keep their work --

    /// Pods `p0`…`p{n-1}` of metric `name`, labels `namespace`, `pod`,
    /// `container` and `extra` (`extra` names one more label and its value);
    /// pod `j` with 80 samples at `−300 s + 15 s·k`, value `scale·(j + 1) + k`,
    /// within `[from, to]`.
    #[allow(clippy::too_many_arguments)]
    fn p3_pods(
        name: &str,
        fp: u64,
        pods: &[u64],
        scale: f64,
        extra: Option<(&str, &str)>,
        from: i64,
        to: i64,
    ) -> Vec<FetchedSeries> {
        pods.iter()
            .map(|&j| {
                let pod = format!("p{j}");
                let mut labels = vec![
                    ("namespace", "ns"),
                    ("pod", pod.as_str()),
                    ("container", "c"),
                ];
                if let Some(pair) = extra {
                    labels.push(pair);
                }
                let samples = (0..80i64)
                    .map(|k| (k, -300_000 + 15_000 * k))
                    .filter(|&(_, t)| from <= t && t <= to)
                    .map(|(k, t)| float_at(t, scale * (j as f64 + 1.0) + k as f64))
                    .collect();
                named_series(name, fp + j, &labels, samples)
            })
            .collect()
    }

    const P3_ALL: (i64, i64) = (i64::MIN, i64::MAX);

    /// **P3a-T1**: one-to-one matching finds each signature once; equal sets
    /// at two addresses share one.
    #[test]
    fn p3a_t1_one_to_one_finds_each_signature_once() {
        let series_a = p3_pods(
            "a",
            1,
            &[0, 1, 2, 3],
            1.0,
            Some(("__unit__", "bytes")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let series_b = p3_pods(
            "b",
            100,
            &[0, 1, 2, 3],
            2.0,
            Some(("__unit__", "bytes")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        let query = "a / b";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.with_nodes, 1);
        assert_eq!(counts.match_steps, 61);
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix")
        };
        assert_eq!(matrix.len(), 4);
        // p1 at 0 s: a = 2 + 20, b = 4 + 20.
        assert_eq!(matrix[1].points[0].v, 22.0 / 24.0);
        assert!(matrix.iter().all(|s| s.labels.get("__unit__").is_none()));
        // From step 3 no signature is built: 8 a step, each an `Arc`, a
        // vector and 8 strings.
        let (new, old) = p2_allocs(&planned, &data);
        assert!(
            old - new >= 8 * 10 * 59,
            "{new} allocations; the step loop {old}"
        );
    }

    /// **P3a-T2**: a `group_*` pair's labels and identity are found once.
    #[test]
    fn p3a_t2_group_pairs_are_found_once() {
        let mut series_a = p3_pods("a", 1, &[0, 1, 2], 1.0, None, P3_ALL.0, P3_ALL.1);
        // A second container in p1.
        let mut extra = p3_pods("a", 50, &[1], 3.0, None, P3_ALL.0, P3_ALL.1);
        extra[0].labels = Labels::new(
            [("namespace", "ns"), ("pod", "p1"), ("container", "d")]
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        series_a.extend(extra);
        // p0's one side is replaced at 315 s by a series with another owner.
        let mut series_b = p3_pods(
            "b",
            100,
            &[1, 2],
            2.0,
            Some(("owner", "rs-1-abc")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let mut old_p0 = p3_pods(
            "b",
            100,
            &[0],
            2.0,
            Some(("owner", "rs-1-abc")),
            P3_ALL.0,
            300_000,
        );
        old_p0[0]
            .samples
            .push(Sample::float(307_500, f64::from_bits(STALE_NAN_BITS)));
        series_b.extend(old_p0);
        series_b.extend(p3_pods(
            "b",
            200,
            &[0],
            2.0,
            Some(("owner", "rs-2-def")),
            315_000,
            P3_ALL.1,
        ));
        // Native histograms on the many side: p0 a counter histogram, p1
        // and p2 gauge histograms with negative buckets, so a lost hint or
        // a lost negative bucket changes the answer.
        let mut gauge = h1();
        gauge.counter_reset_hint = pulsus_model::CounterResetHint::Gauge;
        gauge.negative_spans = vec![pulsus_model::Span {
            offset: 1,
            length: 2,
        }];
        gauge.negative_buckets = vec![2.0, 3.0];
        gauge.count += 5.0;
        let series_h: Vec<FetchedSeries> =
            p3_pods("h", 300, &[0, 1, 2], 1.0, None, P3_ALL.0, P3_ALL.1)
                .into_iter()
                .enumerate()
                .map(|(i, fetched)| FetchedSeries {
                    samples: fetched
                        .samples
                        .iter()
                        .map(|x| Sample::hist(x.t_ms, if i == 0 { h1() } else { gauge.clone() }))
                        .collect(),
                    ..fetched
                })
                .collect();
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b), ("h", series_h)];
        for (query, many) in [
            ("a * on (pod) group_left (owner) b", 4),
            ("b * on (pod) group_right (owner) a", 4),
            ("a > on (pod) group_left (owner) b", 4),
            ("a > bool on (pod) group_left (owner) b", 4),
            ("a * on (pod) group_left (__name__) b", 4),
            ("a / ignoring (container, owner) group_left b", 4),
            ("h * on (pod) group_left (owner) b", 3),
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.match_steps, 61, "{query}");
            // Every many-side set from step 3; at 315 s p0's entry is found
            // with another one side and made again.
            assert_eq!(counts.pair_hits, 59 * many, "{query}");
            // From step 3 no many-side signature is built: 4 allocations each.
            let (new, old) = p2_allocs(&planned, &data);
            assert!(
                old - new >= 4 * many * 59,
                "{query}: {new} allocations; the step loop {old}"
            );
        }
        // One output read directly, so a histogram damaged on both routes
        // alike still fails: at 0 s p1's gauge histogram times b = 24 keeps
        // its hint, its negative span and its scaled negative buckets.
        let query = "h * on (pod) group_left (owner) b";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, _) = sf_both(query, &planned, &data);
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix")
        };
        let p1 = matrix
            .iter()
            .find(|s| s.labels.get("pod") == Some("p1"))
            .expect("p1");
        assert_eq!(p1.points[0].t_ms, 0);
        let hist = p1.points[0].h.as_deref().expect("a histogram");
        assert_eq!(
            hist.counter_reset_hint,
            pulsus_model::CounterResetHint::Gauge
        );
        assert_eq!(
            hist.negative_spans,
            vec![pulsus_model::Span {
                offset: 1,
                length: 2
            }]
        );
        assert_eq!(hist.negative_buckets, vec![48.0, 72.0]);
    }

    /// **P3a-T4**: set operators by ordinal, with a side empty for some steps.
    #[test]
    fn p3a_t4_set_operators_by_ordinal() {
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        let mut series_b = p3_pods("b", 100, &[1, 2, 4], 2.0, None, P3_ALL.0, 300_000);
        series_b.extend(p3_pods("b", 200, &[3], 2.0, None, 750_000, P3_ALL.1));
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        for query in [
            "a and on (pod) b",
            "a unless on (pod) b",
            "a or on (pod) b",
            "a and b",
            "a unless ignoring (container) b",
            "a or b",
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            // Steps 41–50 have `b` empty and return before the node.
            assert_eq!(counts.match_steps, 51, "{query}");
        }
    }

    /// **P3a-T5**: matching errors that first arise at a later step, through
    /// the address map, with the step loop's text.
    #[test]
    fn p3a_t5_late_matching_errors_keep_their_text() {
        let series_a = p3_pods("a", 1, &[0, 1], 1.0, None, P3_ALL.0, P3_ALL.1);
        // A second `b` for p1 from 45 s: two one-side series for one group.
        let mut series_b = p3_pods("b", 100, &[0, 1], 2.0, None, P3_ALL.0, P3_ALL.1);
        let mut late = p3_pods("b", 200, &[1], 2.0, None, 45_000, P3_ALL.1);
        late[0].labels = Labels::new(
            [("namespace", "ns"), ("pod", "p1"), ("container", "z")]
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        series_b.extend(late);
        // A second `a` for p1 from 45 s, differing only in `x`.
        let mut a2 = series_a.clone();
        let mut late_a = p3_pods("a", 300, &[1], 1.0, Some(("x", "2")), 45_000, P3_ALL.1);
        a2.append(&mut late_a);
        let b1 = p3_pods("b", 100, &[0, 1], 2.0, Some(("x", "9")), P3_ALL.0, P3_ALL.1);
        let cases: [(&str, ByName<'_>, &str); 3] = [
            (
                "a * on (pod) b",
                vec![("a", series_a.clone()), ("b", series_b)],
                "found duplicate series",
            ),
            (
                "a * on (pod) b",
                vec![("a", a2.clone()), ("b", b1.clone())],
                "many-to-one matching must be explicit",
            ),
            (
                "a * on (pod) group_left (x) b",
                vec![("a", a2), ("b", b1)],
                "grouping labels must ensure unique matches",
            ),
        ];
        for (query, by, text) in cases {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (answer, _) = sf_both(query, &planned, &data);
            let Err(error) = answer else {
                panic!("{query}: an error")
            };
            assert!(error.to_string().contains(text), "{query}: {error}");
            // The error is the late step's: a range ending at 30 s answers,
            // one ending at 45 s fails, on the node route too.
            let (planned, data) = planned_named(query, params(0, 30_000, 15_000), &by);
            let (answer, counts) = sf_both(query, &planned, &data);
            assert!(
                answer.is_ok() && counts.match_steps == 3,
                "{query}: {answer:?}"
            );
            let (planned, data) = planned_named(query, params(0, 45_000, 15_000), &by);
            assert!(sf_both(query, &planned, &data).0.is_err(), "{query}");
        }
    }

    /// **P3a-T6**: `label_replace` interns its outputs: a series replaced by
    /// another that rewrites to the same labels keeps the output's address.
    #[test]
    fn p3a_t6_label_replace_keeps_its_outputs() {
        let mut series_a = p3_pods("a", 1, &[1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        let mut old = p3_pods("a", 1, &[0], 1.0, None, P3_ALL.0, 300_000);
        old[0]
            .samples
            .push(Sample::float(307_500, f64::from_bits(STALE_NAN_BITS)));
        let mut new = p3_pods("a", 50, &[0], 1.0, None, 315_000, P3_ALL.1);
        new[0].labels = Labels::new(
            [("namespace", "ns"), ("pod", "p0"), ("container", "z")]
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        series_a.extend(old);
        series_a.extend(new);
        let series_b = p3_pods("b", 100, &[0, 1, 2, 3], 2.0, None, P3_ALL.0, P3_ALL.1);
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        let query = r#"label_replace(a, "container", "k", "", "") * on (pod) group_left () b"#;
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.relabel_steps, 61);
        // The new p0 series is a new input address at 315 s.
        assert_eq!(counts.relabel_hits, 59 * 4 - 1);
        // Its output is the old one's, so the pair above still finds it.
        assert_eq!(counts.pair_hits, 59 * 4);
    }

    /// **P3a-T7**: `label_replace` duplicates: equal outputs from a matched and
    /// an unmatched series; a collision only from 45 s; equal labels under
    /// two names, which is not one.
    #[test]
    fn p3a_t7_label_replace_duplicates() {
        let mut series_m = p3_pods("m", 1, &[0], 1.0, Some(("x", "a-1")), P3_ALL.0, P3_ALL.1);
        series_m.extend(p3_pods(
            "m",
            2,
            &[0],
            1.0,
            Some(("x", "b-2")),
            45_000,
            P3_ALL.1,
        ));
        let by: ByName<'_> = vec![("m", series_m)];
        let query = r#"label_replace(m, "x", "a-1", "x", "b-.*")"#;
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, _) = sf_both(query, &planned, &data);
        let Err(error) = answer else {
            panic!("{query}: an error")
        };
        assert!(error.to_string().contains("same labelset"), "{error}");
        // The error is the 45 s step's: a range ending at 30 s answers on
        // the node route, one ending at 45 s fails.
        let (planned, data) = planned_named(query, params(0, 30_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        assert!(
            answer.is_ok() && counts.relabel_steps == 3,
            "{query}: {answer:?}"
        );
        let (planned, data) = planned_named(query, params(0, 45_000, 15_000), &by);
        let (answer, _) = sf_both(query, &planned, &data);
        let Err(error) = answer else {
            panic!("{query}: an error at 45 s")
        };
        assert!(error.to_string().contains("same labelset"), "{error}");
        let mut ab = p3_pods("a", 1, &[0], 1.0, None, P3_ALL.0, P3_ALL.1);
        ab.extend(p3_pods("b", 2, &[0], 2.0, None, P3_ALL.0, P3_ALL.1));
        let by: ByName<'_> = vec![("", ab)];
        let query = r#"label_replace({__name__=~"a|b"}, "x", "1", "", "")"#;
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.relabel_steps, 61);
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix")
        };
        assert_eq!(matrix.len(), 2);
        let names: Vec<Option<&str>> = matrix.iter().map(|s| s.metric_name.as_deref()).collect();
        assert_eq!(names, vec![Some("a"), Some("b")]);
        // `dst` `__name__`: today's code.
        let query = r#"label_replace(a, "__name__", "x", "", "")"#;
        let by: ByName<'_> = vec![("a", p3_pods("a", 1, &[0], 1.0, None, P3_ALL.0, P3_ALL.1))];
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.relabel_steps, 0);
    }

    /// **P3a-T8**: ordinals keep their series across compaction, whatever
    /// the fetch order and wherever the survivors sort.
    #[test]
    fn p3a_t8_ordinals_keep_their_series_across_compaction() {
        let orders: [[u64; 8]; 3] = [
            [0, 1, 2, 3, 4, 5, 6, 7],
            [7, 6, 5, 4, 3, 2, 1, 0],
            [3, 7, 1, 5, 0, 4, 2, 6],
        ];
        let sets: [(&[u64], u64); 4] = [(&[0, 1], 5), (&[3, 4], 0), (&[6, 7], 2), (&[0, 4, 7], 1)];
        let queries = [
            ("a / on (pod) b", false),
            ("a * on (pod) group_left () b", false),
            ("a and on (pod) b", false),
            (r#"label_replace(a, "q", "$1", "pod", "p(.*)")"#, true),
        ];
        let mut cases = 0;
        for order in &orders {
            for &(survivors, back) in &sets {
                let series_a: Vec<FetchedSeries> = p2_scale_down(order, survivors, back)
                    .into_iter()
                    .map(|s| FetchedSeries {
                        metric_name: Some("a".into()),
                        ..s
                    })
                    .collect();
                // Each pod's `b` is its `a` times its own factor, so every
                // pod's quotient differs and a label given to the wrong pod
                // changes the answer.
                let series_b: Vec<FetchedSeries> = p2_scale_down(order, survivors, back)
                    .into_iter()
                    .map(|fetched| {
                        let pod = fetched.labels.get("pod").expect("a pod");
                        let factor = 7.0 + pod[1..].parse::<f64>().expect("p<j>");
                        FetchedSeries {
                            metric_name: Some("b".into()),
                            samples: fetched
                                .samples
                                .iter()
                                .map(|x| Sample::float(x.t_ms, x.v * factor))
                                .collect(),
                            ..fetched
                        }
                    })
                    .collect();
                let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
                for &(query, relabel) in &queries {
                    let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
                    let (_, counts) = sf_both(query, &planned, &data);
                    let ctx = format!("{query}, order {order:?}, survivors {survivors:?}");
                    let steps = if relabel {
                        counts.relabel_steps
                    } else {
                        counts.match_steps
                    };
                    assert_eq!(steps, 61, "{ctx}");
                    assert_eq!(counts.node_addresses_off, 0, "{ctx}");
                    assert_eq!(
                        counts.node_ordinals_kept,
                        survivors.len() as u64 + 1,
                        "{ctx}"
                    );
                    cases += 1;
                }
            }
        }
        assert_eq!(cases, 48);
    }

    /// **P3a-T9**: over a producer with new addresses every step, the maps are
    /// freed, no `Weak` is made once they are, and the peak stays near the
    /// step loop's.
    #[test]
    fn p3a_t9_unstable_producers_free_the_maps() {
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        let series_b = p3_pods(
            "b",
            100,
            &[0, 1, 2, 3],
            2.0,
            Some(("owner", "o")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        for (query, off, weaks) in [
            (
                r#"label_join(a, "x", "-", "pod") * on (pod) group_left (owner) b"#,
                1,
                2 * 3 * 4,
            ),
            (r#"label_join(a, "x", "-", "pod") / on (pod) b"#, 0, 0),
            // `label_join` gives new sets every step: this `label_replace`
            // keeps nothing (`keep` false at plan time) and runs today's code.
            (
                r#"label_replace(label_join(a, "x", "-", "pod"), "y", "$1", "x", "(.*)")"#,
                0,
                0,
            ),
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            weak_probe::take();
            let (_, counts) = sf_both(query, &planned, &data);
            let made = weak_probe::take();
            assert!(made <= weaks, "{query}: {made} weak references");
            assert_eq!(counts.node_addresses_off, off, "{query}");
            assert_eq!(counts.node_address_capacity, 0, "{query}");
            let (new, old) = p2_allocs(&planned, &data);
            let (pn, po) = p2_peaks(&planned, &data);
            assert!(
                new <= old + 32,
                "{query}: {new} allocations; the step loop {old}"
            );
            assert!(pn <= po, "{query}: peak {pn}; the step loop {po}");
        }
    }

    /// **P3a-T11**: an instant query runs today's code.
    #[test]
    fn p3a_t11_an_instant_query_runs_todays_code() {
        let series_a = p3_pods(
            "a",
            1,
            &[0, 1, 2, 3],
            1.0,
            Some(("owner", "deploy-1-abc")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let series_b = p3_pods(
            "b",
            100,
            &[0, 1, 2, 3],
            2.0,
            Some(("owner", "deploy-1-abc")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        for query in [
            "a / b",
            "a * on (pod) group_left (owner) b",
            "a and on (pod) b",
            r#"label_replace(a, "d", "$1", "owner", "(.*)-[a-z0-9]+")"#,
        ] {
            let (planned, data) = planned_named(query, params(60_000, 60_000, 0), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(
                (counts.match_steps, counts.relabel_steps, counts.with_nodes),
                (0, 0, 0),
                "{query}"
            );
            let (new, old) = p2_allocs(&planned, &data);
            assert_eq!(new, old, "{query}");
        }
        // A range query with no such node runs today's evaluator too.
        let query = "sum by (pod) (a) * 2";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.with_nodes, 0, "{query}");
    }

    /// **P3a-T10**: the node state adds no charge: each query's bound holds
    /// what the step loop's holds.
    #[test]
    fn p3a_t10_no_charge_is_added_for_the_node_state() {
        let series_a = p3_pods(
            "a",
            1,
            &[0, 1, 2, 3],
            1.0,
            Some(("owner", "deploy-1-abc")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let series_b = p3_pods(
            "b",
            100,
            &[0, 1, 2, 3],
            2.0,
            Some(("owner", "deploy-1-abc")),
            P3_ALL.0,
            P3_ALL.1,
        );
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        for query in [
            "a / b",
            "a * on (pod) group_left (owner) b",
            "a and on (pod) b",
            r#"label_replace(a, "d", "$1", "owner", "(.*)-[a-z0-9]+")"#,
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let held = |direct: bool| {
                let bound = ByteBound::new(0, u64::MAX, u64::MAX);
                let answer = evaluate_counted_with(
                    &planned,
                    &data,
                    CancelToken::never().with_bound(Arc::clone(&bound)),
                    direct,
                )
                .expect("evaluates");
                (bound.held(), answer.1.match_steps + answer.1.relabel_steps)
            };
            let (new, routed) = held(true);
            let (old, _) = held(false);
            assert!(routed > 0, "{query}");
            assert_eq!(new, old, "{query}");
        }
    }

    /// **P3a-T12**: a set operator keeps nothing for a probe that matches
    /// nothing: what it holds over the step loop does not grow with the
    /// rejected pods.
    #[test]
    fn p3a_t12_unmatched_probes_keep_nothing() {
        let mut excess = Vec::new();
        for count in [2_000u64, 4_000] {
            let pods: Vec<u64> = (0..count).collect();
            let by: ByName<'_> = vec![
                ("a", p3_pods("a", 1, &pods, 1.0, None, P3_ALL.0, P3_ALL.1)),
                (
                    "b",
                    p3_pods("b", 10_000, &[7], 2.0, None, P3_ALL.0, P3_ALL.1),
                ),
            ];
            let query = "a and on (pod) b";
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.match_steps, 61, "{count}");
            assert_eq!(counts.node_ordinals_kept, 1, "{count}");
            let (pn, po) = p2_peaks(&planned, &data);
            excess.push(pn - po);
        }
        // Nothing over the step loop at either size (measured −9 bytes at
        // both).
        assert!(excess.iter().all(|&e| e <= 0), "{excess:?}");
    }

    /// **P3a-T14b**: `or` builds one output vector.
    #[test]
    fn p3a_t14b_or_peaks_no_higher() {
        let left: Vec<u64> = (0..1_000).collect();
        let right: Vec<u64> = (1_000..2_000).collect();
        let by: ByName<'_> = vec![
            ("a", p3_pods("a", 1, &left, 1.0, None, P3_ALL.0, P3_ALL.1)),
            (
                "b",
                p3_pods("b", 10_000, &right, 2.0, None, P3_ALL.0, P3_ALL.1),
            ),
        ];
        let query = "a or on (pod) b";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.match_steps, 61);
        // The node keeps 1,000 signatures and still peaks below the step
        // loop (measured 3,630,488 against 3,877,373).
        let (pn, po) = p2_peaks(&planned, &data);
        assert!(pn <= po, "peak {pn}; the step loop {po}");
    }

    /// **P3a-T15**: with every signature hash equal, keys are still told
    /// apart by content.
    #[test]
    fn p3a_t15_colliding_hashes_compare_content() {
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        let series_b = p3_pods("b", 100, &[1, 2, 3, 4], 2.0, None, P3_ALL.0, P3_ALL.1);
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        collide::set(true);
        for query in [
            "a / on (pod) b",
            "a and on (pod) b",
            "a * on (pod) group_left () b",
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.match_steps, 61, "{query}");
        }
        collide::set(false);
    }

    /// **P3a-T13**: a right side of one pod that changes every step keeps
    /// only the current signature, however many pods have taken a turn.
    #[test]
    fn p3a_t13_a_rotating_right_side_keeps_one_signature() {
        let left: Vec<u64> = (0..200).collect();
        let stale = f64::from_bits(STALE_NAN_BITS);
        let right: Vec<FetchedSeries> = (0..61u64)
            .map(|j| {
                let pod = format!("p{j}");
                let t_ms = 15_000 * j as i64;
                named_series(
                    "b",
                    10_000 + j,
                    &[
                        ("namespace", "ns"),
                        ("pod", pod.as_str()),
                        ("container", "c"),
                    ],
                    vec![float_at(t_ms, 1.0), float_at(t_ms + 15_000, stale)],
                )
            })
            .collect();
        let by: ByName<'_> = vec![
            ("a", p3_pods("a", 1, &left, 1.0, None, P3_ALL.0, P3_ALL.1)),
            ("b", right),
        ];
        let query = "a and on (pod) b";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.match_steps, 61);
        assert!(
            counts.node_ordinals_kept <= 2,
            "{}",
            counts.node_ordinals_kept
        );
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix")
        };
        assert_eq!(matrix.len(), 61);
    }

    /// **P3a-T3**: `group_right` keeps the operands' source order: 1000 /
    /// 100 is 10 at every step.
    #[test]
    fn p3a_t3_group_right_divides_in_source_order() {
        let flat =
            |name: &str, fp: u64, value: f64, extra: Option<(&str, &str)>| -> Vec<FetchedSeries> {
                (0..3u64)
                    .map(|j| {
                        let pod = format!("p{j}");
                        let mut labels = vec![("namespace", "ns"), ("pod", pod.as_str())];
                        if let Some(pair) = extra {
                            labels.push(pair);
                        }
                        let samples = (0..80i64)
                            .map(|k| float_at(-300_000 + 15_000 * k, value))
                            .collect();
                        named_series(name, fp + j, &labels, samples)
                    })
                    .collect()
            };
        let by: ByName<'_> = vec![
            ("a", flat("a", 1, 1000.0, None)),
            ("b", flat("b", 100, 100.0, Some(("container", "c")))),
        ];
        let query = "a / on (pod) group_right () b";
        let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
        let (answer, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.match_steps, 61);
        let Ok((QueryValue::Matrix(matrix), _, _)) = &answer else {
            panic!("a matrix")
        };
        assert_eq!(matrix.len(), 3);
        assert!(
            matrix
                .iter()
                .all(|s| s.points.len() == 61 && s.points.iter().all(|p| p.v == 10.0))
        );
    }

    /// **P3a-T16**: the evaluator each gate shape runs. The query texts are
    /// generated from `examples/eval_shapes_bench.rs`; `q1p`/`q4p` share
    /// `q1`/`q4`'s text. A range query with a node runs [`WithNodes`]; every
    /// other query, and every instant query, [`NoNodes`].
    #[test]
    fn p3a_t16_each_gate_shape_runs_the_expected_evaluator() {
        let shapes: [(&str, &str, bool); 14] = [
            (
                "q1",
                r#"min by (namespace, pod) (kube_pod_container_status_ready{namespace=~".+", pod=~".+"}) and on (namespace, pod) (sum by (namespace, pod) (increase(kube_pod_container_status_restarts_total{namespace=~".+", pod=~".+"}[6h])) > 0)"#,
                true,
            ),
            (
                "q2",
                r#"sum by (namespace, deployment) (label_replace(kube_pod_container_status_restarts_total{namespace=~".+"} * on (namespace, pod) group_left (owner_name) kube_pod_owner{owner_kind="ReplicaSet", namespace=~".+"}, "deployment", "$1", "owner_name", "(.*)-[a-z0-9]+"))"#,
                true,
            ),
            (
                "q2b",
                r#"sum by (namespace, deployment) (label_replace(kube_pod_container_status_restarts_total{namespace=~".+"} * on (namespace, pod) group_left (owner_name) kube_pod_owner{owner_kind="ReplicaSet", namespace=~".+"}, "deployment", "$1", "owner_name", "(.*)-[a-z0-9]+"))"#,
                true,
            ),
            (
                "q3",
                r#"sum by (namespace) (container_memory_working_set_bytes{container!="", container!="POD", namespace=~".+", node=~".+", pod=~".+"})"#,
                false,
            ),
            (
                "q4",
                r#"100 * sum by (namespace, pod) (rate(container_cpu_cfs_throttled_periods_total{container!="", namespace=~".+", pod=~".+"}[1m])) / sum by (namespace, pod) (rate(container_cpu_cfs_periods_total{container!="", namespace=~".+", pod=~".+"}[1m]))"#,
                true,
            ),
            (
                "q5",
                r#"sum by (namespace) (increase(resetting_total[6h]))"#,
                false,
            ),
            (
                "q6",
                r#"sum by (namespace) (rate(resetting_total[5m]))"#,
                false,
            ),
            (
                "q7",
                r#"max by (namespace, pod) (resetting_total) and on (namespace) (avg by (namespace) (delta(resetting_total[10m])) > -1000)"#,
                true,
            ),
            (
                "q8",
                r#"sum by (namespace) (container_memory_working_set_bytes{container!="", namespace=~".+"} / 1048576)"#,
                false,
            ),
            (
                "q9",
                r#"count by (namespace) (kube_pod_container_status_ready{namespace=~".+"} == 1)"#,
                false,
            ),
            (
                "q10",
                r#"sum(container_memory_working_set_bytes{container!=""} * 2)"#,
                false,
            ),
            (
                "q11",
                r#"count(sum by (namespace, pod) (kube_pod_container_status_ready))"#,
                false,
            ),
            (
                "q11s",
                r#"sum by (namespace, pod) (kube_pod_container_status_ready)"#,
                false,
            ),
            (
                "q12",
                r#"(label_replace(kube_pod_container_status_ready, "app", "$1", "pod", "svc-([0-9]+)-.*") * on (namespace, pod) group_left () kube_pod_container_status_ready) and on (namespace, pod) kube_pod_container_status_ready"#,
                true,
            ),
        ];
        // Every selector reads the same three pods, so each query evaluates.
        let pods = |fp: u64| {
            p3_pods(
                "",
                fp,
                &[0, 1, 2],
                1.0,
                Some(("owner_kind", "ReplicaSet")),
                P3_ALL.0,
                P3_ALL.1,
            )
        };
        for (shape, text, with_nodes) in shapes {
            let expr = crate::parser::parse(text).expect("parse");
            for (plan_params, nodes) in [
                (params(0, 900_000, 15_000), with_nodes),
                (params(900_000, 900_000, 0), false),
            ] {
                let planned = plan(&expr, plan_params).expect("plan");
                assert_eq!(
                    planned.match_nodes, nodes,
                    "{shape}, step {}",
                    plan_params.step_ms
                );
                let mut data = SeriesData::new();
                for sel in &planned.selectors {
                    data.insert(sel.id, pods(100 * sel.id as u64));
                }
                let (_, counts, _) = evaluate_counted(&planned, &data).expect("evaluates");
                assert_eq!(
                    counts.with_nodes,
                    u64::from(nodes),
                    "{shape}, step {}",
                    plan_params.step_ms
                );
            }
        }
    }

    /// **P3a-T17**: no shape holds more than the step loop at its peak, and
    /// every charge is the step loop's: full grid, pod churn, one-to-one,
    /// `group_left`, `and` and `label_replace`, 200 pods.
    #[test]
    fn p3a_t17_no_peak_or_charge_rises() {
        let pods: Vec<u64> = (0..200).collect();
        let owner = Some(("owner", "rs-1-abc"));
        let series_a = p3_pods("a", 1, &pods, 1.0, owner, P3_ALL.0, P3_ALL.1);
        let series_b = p3_pods("b", 1_000, &pods, 2.0, owner, P3_ALL.0, P3_ALL.1);
        // Pod `j` alive for 300 s from `−300 s + 4.5 s·j`.
        let churn: Vec<FetchedSeries> = (0..200u64)
            .flat_map(|j| {
                let from = -300_000 + 4_500 * j as i64;
                p3_pods("c", 5_000, &[j], 1.0, owner, from, from + 300_000)
            })
            .collect();
        let replace = r#"label_replace(X, "d", "$1", "owner", "(.*)-[a-z0-9]+")"#;
        let cases: [(&str, ByName<'_>, String); 7] = [
            (
                "full one-to-one",
                vec![("a", series_a.clone()), ("b", series_b.clone())],
                "a / b".into(),
            ),
            (
                "full group_left",
                vec![("a", series_a.clone()), ("b", series_b.clone())],
                "a * on (pod) group_left (owner) b".into(),
            ),
            (
                "full and",
                vec![("a", series_a.clone()), ("b", series_b.clone())],
                "a and on (pod) b".into(),
            ),
            (
                "full label_replace",
                vec![("a", series_a.clone())],
                replace.replace('X', "a"),
            ),
            (
                "churn group_left",
                vec![("a", series_a.clone()), ("c", churn.clone())],
                "a * on (pod) group_left (owner) c".into(),
            ),
            (
                "churn and",
                vec![("a", series_a.clone()), ("c", churn.clone())],
                "a and on (pod) c".into(),
            ),
            (
                "churn label_replace",
                vec![("c", churn.clone())],
                replace.replace('X', "c"),
            ),
        ];
        for (name, by, query) in cases {
            let (planned, data) = planned_named(&query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(&query, &planned, &data);
            assert_eq!(counts.with_nodes, 1, "{name}");
            let (pn, po) = p2_peaks(&planned, &data);
            assert!(pn <= po, "{name}: peak {pn}; the step loop {po}");
            let held = |direct: bool| {
                let bound = ByteBound::new(0, u64::MAX, u64::MAX);
                evaluate_counted_with(
                    &planned,
                    &data,
                    CancelToken::never().with_bound(Arc::clone(&bound)),
                    direct,
                )
                .expect("evaluates");
                bound.held()
            };
            assert_eq!(held(true), held(false), "{name}");
        }
    }

    /// **P3a-T18**: a join with an operand that has no sample keeps no
    /// node: no map entry, no boxed node, no allocation the step loop does
    /// not make.
    #[test]
    fn p3a_t18_an_empty_join_keeps_no_node() {
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        // A join answers empty, as the step loop does, with the same
        // allocations; a set operator answers from the non-empty side
        // without building a key table, so with fewer.
        for (query, set_op) in [
            ("a / b", false),
            ("a * on (pod) group_left () b", false),
            ("a and on (pod) b", true),
            ("a unless on (pod) b", true),
            ("a or on (pod) b", true),
        ] {
            let by: ByName<'_> = vec![("a", series_a.clone()), ("b", Vec::new())];
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.with_nodes, 1, "{query}");
            assert_eq!(
                (counts.node_entries, counts.node_map_capacity),
                (0, 0),
                "{query}"
            );
            let (new, old) = p2_allocs(&planned, &data);
            if set_op {
                assert!(new < old, "{query}: {new} allocations; the step loop {old}");
            } else {
                assert_eq!(new, old, "{query}");
            }
        }
    }

    /// **P3a-T19**: when the one side goes away for good, the node is
    /// dropped at the first empty step: nothing it kept is held for the
    /// remaining steps.
    #[test]
    fn p3a_t19_a_vanished_operand_drops_the_node() {
        let stale = f64::from_bits(STALE_NAN_BITS);
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        // Every `b` ends at 300 s with a stale marker: steps 0-300 s have
        // it, steps 315-900 s do not.
        let mut series_b = p3_pods(
            "b",
            100,
            &[0, 1, 2, 3],
            2.0,
            Some(("owner", "rs-1-abc")),
            P3_ALL.0,
            300_000,
        );
        for fetched in &mut series_b {
            fetched.samples.push(Sample::float(307_500, stale));
        }
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        for (query, steps) in [
            ("a * on (pod) group_left (owner) b", 21),
            ("a / on (pod) b", 21),
            ("a and on (pod) b", 21),
            (
                r#"label_replace(b, "d", "$1", "owner", "(.*)-[a-z0-9]+")"#,
                21,
            ),
        ] {
            let (planned, data) = planned_named(query, params(0, 900_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.match_steps + counts.relabel_steps, steps, "{query}");
            assert_eq!(
                (counts.node_entries, counts.node_map_capacity),
                (0, 0),
                "{query}"
            );
            assert_eq!(
                (counts.node_ordinals_kept, counts.node_address_capacity),
                (0, 0),
                "{query}"
            );
            // A range ending at 315 s, the first step without `b`: the
            // node is already gone there.
            let (planned, data) = planned_named(query, params(0, 315_000, 15_000), &by);
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(
                (counts.node_entries, counts.node_map_capacity),
                (0, 0),
                "{query} to 315 s"
            );
        }
    }

    /// **P3a-T20**: a subquery whose grid is one point runs today's code,
    /// as the plan says; one with several points uses the node.
    #[test]
    fn p3a_t20_a_one_point_subquery_runs_todays_code() {
        let series_a = p3_pods("a", 1, &[0, 1, 2, 3], 1.0, None, P3_ALL.0, P3_ALL.1);
        let series_b = p3_pods("b", 100, &[0, 1, 2, 3], 2.0, None, P3_ALL.0, P3_ALL.1);
        let by: ByName<'_> = vec![("a", series_a), ("b", series_b)];
        // Steps 0 and 15 s; the windows (-10 s, 0] and (5 s, 15 s] share
        // the one 60 s grid point at 0.
        let query = "max_over_time((a / on (pod) b)[10s:60s])";
        let (planned, data) = planned_named(query, params(0, 15_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.with_nodes, 1);
        assert_eq!((counts.match_steps, counts.node_entries), (0, 0));
        // Two minutes at 60 s over the same steps: grid points at -60 s
        // and 0.
        let query = "max_over_time((a / on (pod) b)[2m:60s])";
        let (planned, data) = planned_named(query, params(0, 15_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.match_steps, 2);
        // A one-point subquery over a nested subquery of two points: the
        // nested grid chooses for itself and uses the node.
        let query = "max_over_time((max_over_time((a / on (pod) b)[2m:60s]))[10s:60s])";
        let (planned, data) = planned_named(query, params(0, 15_000, 15_000), &by);
        let (_, counts) = sf_both(query, &planned, &data);
        assert_eq!(counts.match_steps, 2);
    }

    /// **P3b-T1**: every folding op over a range function answers, through the
    /// prepared route, what the step loop answers, bit for bit: NaN, `-0.0`,
    /// `+Inf`, stale markers, gaps and counter resets (`fixture_fq`), and
    /// `MAX`-sized sums that overflow `avg`'s direct mean.
    #[test]
    fn p3b_t1_every_op_folds_as_the_step_loop() {
        // The ops the prepared route takes (`series_first::walk`).
        let ops = ["sum", "avg", "min", "max", "count", "group"];
        for op in ops {
            for inner in [
                "rate(m[1m])",
                "increase(m[2m])",
                "avg_over_time(m[1m])",
                "max_over_time(m[1m])",
            ] {
                for grouping in ["", "by (job)"] {
                    let query = format!("{op} {grouping} ({inner})");
                    let (planned, data) =
                        planned_over(&query, params(0, 300_000, 15_000), fixture_fq());
                    let (_, counts) = sf_both(&query, &planned, &data);
                    assert_eq!(counts.series_first_nodes, 1, "{query}");
                }
            }
        }
        let big: Vec<FetchedSeries> = [f64::MAX, f64::MAX, -f64::MAX, 3.0]
            .iter()
            .enumerate()
            .map(|(i, &value)| {
                let inst = format!("i{i}");
                let samples = (0..30i64)
                    .map(|k| float_at(-150_000 + 15_000 * k, value))
                    .collect();
                series(
                    i as u64 + 1,
                    &[("instance", inst.as_str()), ("job", "a")],
                    samples,
                )
            })
            .collect();
        for query in [
            "avg by (job) (last_over_time(m[1m]))",
            "sum by (job) (last_over_time(m[1m]))",
            "min by (job) (last_over_time(m[1m]))",
        ] {
            let (planned, data) = planned_over(query, params(0, 300_000, 15_000), big.clone());
            let (_, counts) = sf_both(query, &planned, &data);
            assert_eq!(counts.series_first_nodes, 1, "{query}");
        }
    }

    /// **P3b-T2**: under pod turnover a prepared aggregate holds one small
    /// slot per group and step, and each step's vector only its groups.
    #[test]
    fn p3b_t2_turnover_holds_small_slots_and_exact_steps() {
        // One pod alive for the whole hour beside the 240 that come and go:
        // the step vectors must still be sized per step.
        let mut with_full = p2_rolling();
        with_full.push(series(
            1_000,
            &[("namespace", "ns"), ("pod", "always")],
            (-4..=240i64)
                .map(|k| float_at(15_000 * k, k as f64))
                .collect(),
        ));
        for (fixture, groups) in [(p2_rolling(), 240usize), (with_full, 241)] {
            for (query, slot) in [
                // A `sum` slot is a compensated sum and a flag, 24 bytes; an
                // `avg` slot five fields, 40 bytes.
                ("sum by (pod) (rate(m[1m]))", 24usize),
                ("avg by (pod) (rate(m[1m]))", 40usize),
            ] {
                let (planned, data) =
                    planned_over(query, params(0, 3_600_000, 15_000), fixture.clone());
                sf_probe::take_slots();
                let (_, counts) = sf_both(query, &planned, &data);
                assert_eq!(counts.series_first_nodes, 1, "{query}");
                let (slot_bytes, spare) = sf_probe::take_slots();
                assert_eq!(
                    slot_bytes,
                    (groups * 241 * slot) as u64,
                    "{query} over {groups}"
                );
                assert_eq!(spare, 0, "{query} over {groups}");
            }
        }
    }

    /// **P3b-T3**: the turnover query charges and peaks below what the
    /// prepared route did before part 3b (literals recorded with part 3a).
    #[test]
    fn p3b_t3_turnover_charges_and_peaks_less() {
        let query = "sum by (pod) (rate(m[1m]))";
        let (planned, data) = planned_over(query, params(0, 3_600_000, 15_000), p2_rolling());
        let bound = ByteBound::new(0, u64::MAX, u64::MAX);
        let start = alloc_meter::peak_start();
        evaluate_counted_with(
            &planned,
            &data,
            CancelToken::never().with_bound(Arc::clone(&bound)),
            true,
        )
        .expect("evaluates");
        let peak = alloc_meter::peak_since(start);
        // Recorded with part 3a: held 10,537,978, peak 8,879,804 (part 3b
        // measured 3,955,262 and 2,297,088).
        assert!(bound.held() * 2 < 10_537_978, "held {}", bound.held());
        assert!(peak * 3 < 8_879_804, "peak {peak}");
    }

    /// **P3b-T4**: a full-grid prepared aggregate charges no more than before
    /// part 3b (literals recorded before part 3a, the same with it).
    #[test]
    fn p3b_t4_a_full_grid_aggregate_charges_no_more() {
        for (query, base) in [
            ("sum(rate(m[5m]))", 13_484),
            ("sum by (job) (rate(m[5m]))", 30_948),
        ] {
            let (planned, data) = planned_over(query, params(0, 900_000, 15_000), p2_four());
            let bound = ByteBound::new(0, u64::MAX, u64::MAX);
            let (_, counts, _) = evaluate_counted_with(
                &planned,
                &data,
                CancelToken::never().with_bound(Arc::clone(&bound)),
                true,
            )
            .expect("evaluates");
            assert_eq!(counts.series_first_nodes, 1, "{query}");
            assert!(bound.held() <= base, "{query}: {}", bound.held());
        }
    }
}
