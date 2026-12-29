//! The aggregation operators: `sum/avg/min/max/count/group/stddev/stdvar`
//! (reductions), `quantile` (reduction with a φ parameter),
//! `topk/bottomk/limitk/limit_ratio` (verbatim series selection), and
//! `count_values` (value-label injection + count), all with `by`/
//! `without` grouping. `sum`/`avg` use [`KahanSum`] (Neumaier-compensated
//! summation) and `stddev`/`stdvar` Welford's recurrence, **accumulation
//! order pinned to the input vector's own order** — which is itself
//! pinned to ascending-fingerprint order all the way back to the fetch
//! layer's `ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)`
//! (docs/schemas.md §2.3) and
//! never reshuffled by a `HashMap` in between (every grouping step here
//! accumulates into per-group state in the same relative order the input
//! vector arrives in, regardless of the `HashMap`'s own bucket iteration
//! order). Exact last-ULP parity with Prometheus's own series-storage
//! accumulation order is a #33 differential concern (architect plan Open
//! Q1), not assumed here.

use std::cmp::Ordering;
use std::collections::HashMap;

use pulsus_model::{FloatHistogram, FloatHistogramOpError};
use xxhash_rust::xxh64::xxh64;

use crate::annotations::{Annotations, go_float, messages};
use crate::error::PromqlError;
use crate::eval::functions::{quantile_of, valid_quantile};
use crate::eval::labels::full_labels;
use crate::math::KahanSum;
use crate::plan::{AggOp, Grouping, KeptLabels};
use crate::value::{InstantSample, Labels};

/// One aggregation group's identity (issue #69, M6-06, plan v2 Δ1): the
/// metric-name channel travels NEXT TO the non-name label set, mirroring
/// [`InstantSample`]'s own split-name invariant (docs/architecture.md
/// §2.3 — `Labels` never contains `__name__`). `name` is `Some` only
/// under `by (…, __name__, …)` over name-carrying inputs, so
/// `sum by(__name__)(bare_selector)` discriminates and preserves metric
/// names, while `without` and ungrouped aggregation drop the name as
/// before; `count_values("__name__", v)` writes its formatted value into
/// this channel too (never a `Labels` entry).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GroupKey {
    name: Option<String>,
    labels: Labels,
}

impl GroupKey {
    /// Its place among the groups of an answer ([`group_order`]).
    fn output_cmp(&self, other: &Self) -> Ordering {
        group_order(self.labels.cmp(&other.labels), || {
            self.name.cmp(&other.name)
        })
    }
}

/// The order an aggregate's groups are answered in: by their labels, then by
/// the metric's name, which a group has under `by (__name__)` alone. The one
/// place that says so, for the evaluator and for the numbers a statement's
/// groups are given; `labels` and `names` compare two groups' own.
pub fn group_order(labels: Ordering, names: impl FnOnce() -> Ordering) -> Ordering {
    labels.then_with(names)
}

/// [`group_order`] of two groups' samples.
fn sample_order(one: &InstantSample, other: &InstantSample) -> Ordering {
    group_order(one.labels.cmp(&other.labels), || {
        one.metric_name.cmp(&other.metric_name)
    })
}

/// Computes the sample's [`GroupKey`] under `grouping`:
/// - `by`: keep only the named labels; `__name__` in the `by` set reads
///   the sample's `metric_name` into the name channel (virtual-name
///   injection — `by(__name__)` discriminates metric names);
/// - `without`: drop the named labels; the name channel is ALWAYS `None`
///   (upstream deletes `__name__` unconditionally in its without branch);
/// - no grouping: the single anonymous group.
///
/// **Issue #86 (M6-08d) resolves the #69-recorded divergence:** under the
/// delayed model, `metric_name` is the RETAINED name even for
/// drop-marked inputs, so `by(__name__)` over `rate(…)` now partitions on
/// the retained strings exactly like upstream — multiple such series
/// yield distinct drop-marked groups whose post-drop labelsets collide at
/// the terminal cleanup (`name_label_dropping.test:84`'s `expect fail`).
/// The group's own verdict is the member OR ([`Acc::drop_name`]).
fn group_key(sample: &InstantSample, grouping: Option<&Grouping>) -> GroupKey {
    let (labels, name) = group_key_of(&sample.labels, sample.metric_name.as_deref(), grouping);
    GroupKey { name, labels }
}

/// [`group_key`]'s rule, taken over a label set and a metric name rather
/// than over an [`InstantSample`] — the same three arms in the same
/// order, returning the key as the pair `(non-name labels, name channel)`.
///
/// Extracted and exported for issue #549: `pulsus-read`'s grouped instant
/// read assigns every resolved fingerprint to a group **in our process**,
/// before any SQL is rendered, and it must assign it to the group the
/// evaluator would. Two implementations of one rule is how a pushed route
/// comes to answer a different set of series from the unpushed one, so
/// there is one function and both callers use it.
///
/// No behaviour change: [`group_key`] is now a wrapper over this, and
/// every existing aggregation test runs through it.
pub fn group_key_of(
    labels: &Labels,
    metric_name: Option<&str>,
    grouping: Option<&Grouping>,
) -> (Labels, Option<String>) {
    let name = metric_name.filter(|_| grouping.is_some_and(Grouping::keeps_name));
    let key = labels.kept(KeptLabels::of(grouping));
    (key, name.map(str::to_string))
}

/// Every `AggOp` aggregation. `param` is `topk`/`bottomk`/`limitk`'s `k`,
/// `quantile`'s φ, or `limit_ratio`'s `r` (already evaluated to a scalar
/// by the caller); `count_values` does not route through here (its
/// parameter is a string — see [`count_values`]). `annos` collects the
/// M7-A5b-iii native-histogram info/warning annotations (`engine.go`'s
/// `aggregation`/`aggregationK`) — a no-op sink for a float-only vector.
pub fn aggregate(
    op: AggOp,
    vector: &[InstantSample],
    grouping: Option<&Grouping>,
    param: Option<f64>,
    pos: AggPos,
    annos: &mut Annotations,
) -> Result<Vec<InstantSample>, PromqlError> {
    match op {
        // Issue #128: topk/bottomk's ignored-histogram info carries the
        // WHOLE aggregate expression's position (`e.PosRange`,
        // engine.go:4036-4077).
        AggOp::Topk | AggOp::Bottomk => {
            aggregate_topk(op, vector, grouping, param, pos.self_pos, annos)
        }
        AggOp::LimitK | AggOp::LimitRatio => aggregate_limit(op, vector, grouping, param),
        AggOp::Quantile => {
            aggregate_quantile(vector, grouping, param, pos.param_pos, pos.expr_pos, annos)
        }
        _ => Ok(aggregate_reduce(op, vector, grouping, pos.expr_pos, annos)),
    }
}

/// Issue #128: the three annotation positions an aggregation node can
/// emit at — the upstream per-site split (see [`aggregate`]'s arms):
/// `e.Expr.PositionRange()` for the inner-expression sites
/// (engine.go:3630-3940), `e.Param.PositionRange()` for the
/// quantile/ratio parameter warnings (:1657-1672), and the whole node's
/// `e.PosRange` for topk/bottomk's ignored-histogram info (:4036-4077).
#[derive(Debug, Clone, Copy)]
pub struct AggPos {
    pub expr_pos: usize,
    /// 0 when the operator has no parameter (never read then).
    pub param_pos: usize,
    pub self_pos: usize,
}

/// The aggregation-op name upstream's `NewHistogramIgnoredInAggregationInfo`
/// embeds (`engine.go`'s literal string arguments — `"min"`, `"max"`,
/// `"stddev"`, `"stdvar"`, `"quantile"`, `"topk"`, `"bottomk"`).
fn ignored_in_aggregation_name(op: AggOp) -> &'static str {
    match op {
        AggOp::Min => "min",
        AggOp::Max => "max",
        AggOp::Stddev => "stddev",
        AggOp::Stdvar => "stdvar",
        AggOp::Quantile => "quantile",
        AggOp::Topk => "topk",
        AggOp::Bottomk => "bottomk",
        _ => unreachable!("only called for the histogram-ignoring aggregation ops"),
    }
}

/// Issue #917 (D3): the float half of an aggregation group's state, and the
/// one fold and readout of `sum`, `avg`, `min`, `max`, `count`, `group`,
/// `stddev` and `stdvar` over float members. [`aggregate_reduce`] and the
/// series-first route (`eval::series_first`) both call it, so the two
/// routes cannot fold differently.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FloatAcc {
    kahan: KahanSum,
    /// Running minimum. Seeded `NaN` — "no member yet" — and replaced by
    /// every later member while it is still `NaN`, which is the pin's own
    /// rule: the first float initializes the group
    /// (engine.go:3601-3659 at 40af9c2, the seed at :3604) and the update
    /// arms replace on `old > new || IsNaN(old)` for `min` and
    /// `old < new || IsNaN(old)` for `max` (:3812-3828). Issue #551: the
    /// former `+Inf`/`-Inf` seeds were returned verbatim as the answer
    /// for a group whose float members are all `NaN`.
    min: f64,
    /// Running maximum; see [`FloatAcc::min`] for the shared extremum rule.
    max: f64,
    /// Members folded; the histogram `avg` arms read it too.
    count: f64,
    /// Welford running mean/M2 for `stddev`/`stdvar` (issue #69, M6-06 —
    /// upstream `aggregation()`'s own recurrence, run for EVERY sample
    /// including the first; that exact form is load-bearing for the
    /// vendored edge cases: single finite → `m2 = v·(v−v) = 0`, single
    /// `±Inf` → `m2 = Inf·(Inf−Inf) = NaN`, all-equal → exactly `0.0`).
    mean: f64,
    m2: f64,
    /// Issue #154: `avg`'s FLOAT channel — the pin's `floatValue`/
    /// `floatMean`/`floatKahanC`/`floatIncrementalMean`
    /// (engine.go:3783-3800 at 40af9c2, finalized :3893-3897): direct
    /// mean (running Kahan sum seeded with the FIRST member's raw value,
    /// group init :3604) as long as the running sum stays finite; on
    /// overflow, switch to the incremental-mean recurrence for the rest
    /// of the group (`aggregators.test:651-657`'s ±`big` cases — the old
    /// shared `KahanSum` direct mean returned ±Inf there). `Sum` keeps
    /// the pre-existing `kahan` field (a zero-seeded sum is the pin's
    /// own SUM shape).
    avg_sum: f64,
    avg_mean: f64,
    avg_kahan_c: f64,
    avg_incremental_mean: bool,
}

impl FloatAcc {
    pub(crate) fn fresh() -> Self {
        FloatAcc {
            kahan: KahanSum::new(),
            min: f64::NAN,
            max: f64::NAN,
            count: 0.0,
            mean: 0.0,
            m2: 0.0,
            avg_sum: 0.0,
            avg_mean: 0.0,
            avg_kahan_c: 0.0,
            avg_incremental_mean: false,
        }
    }

    /// Folds one float member `value` into the group under `op`; `first` is
    /// whether it is the group's first member.
    pub(crate) fn fold(&mut self, op: AggOp, value: f64, first: bool) {
        match op {
            AggOp::Sum => self.kahan.add(value),
            // Issue #154: the pin's AVG float step (engine.go:3783-3800
            // at 40af9c2). Group init seeds `floatValue` with the first
            // member's RAW value (:3604, no compensation); later members
            // fold via `kahansum.Inc` while the running sum stays finite;
            // the first overflow switches this group to the
            // incremental-mean recurrence (`q = (n-1)/n`), which then
            // absorbs the current member too (upstream falls through
            // after the switch — no skip).
            AggOp::Avg => {
                self.count += 1.0;
                if first {
                    self.avg_sum = value;
                } else {
                    if !self.avg_incremental_mean {
                        let (new_sum, new_c) =
                            crate::math::kahan_inc(value, self.avg_sum, self.avg_kahan_c);
                        if !new_sum.is_infinite() {
                            self.avg_sum = new_sum;
                            self.avg_kahan_c = new_c;
                        } else {
                            self.avg_incremental_mean = true;
                            self.avg_mean = self.avg_sum / (self.count - 1.0);
                            self.avg_kahan_c /= self.count - 1.0;
                        }
                    }
                    if self.avg_incremental_mean {
                        let prior_weight = (self.count - 1.0) / self.count;
                        let (mean, compensation) = crate::math::kahan_inc(
                            value / self.count,
                            prior_weight * self.avg_mean,
                            prior_weight * self.avg_kahan_c,
                        );
                        self.avg_mean = mean;
                        self.avg_kahan_c = compensation;
                    }
                }
            }
            // Issue #551: the pin's own replacement rule
            // (engine.go:3812-3828 at 40af9c2). A `NaN` accumulator
            // means "no member yet", so it is replaced by whatever
            // arrives; a `NaN` member never displaces a number.
            //
            // The old wrong answer came from the SEED, not from this
            // arm. With `+Inf`/`-Inf` seeded, an all-`NaN` group
            // never replaced the seed and the seed was returned as
            // the group's answer. Over a `NaN` seed, `f64::min`/
            // `f64::max` answer every case these tests cover
            // identically — measured: all four issue-#551 tests are
            // green with the old helpers and the new seeds.
            //
            // The explicit comparisons are kept on those methods'
            // documented contract, not on a measured difference:
            // they return EITHER operand when the two compare equal,
            // where strict `<`/`>` keeps the first member. No test in
            // this tree tells the two forms apart. What IS pinned, by
            // `min_and_max_of_a_signed_zero_tie_keep_the_first_members_bits`,
            // is the tie behaviour itself — `-0.0` arriving before
            // `+0.0` answers `-0.0` — which loosening these to
            // `<=`/`>=` would break.
            AggOp::Min | AggOp::Max => {
                if self.min > value || self.min.is_nan() {
                    self.min = value;
                }
                if self.max < value || self.max.is_nan() {
                    self.max = value;
                }
                self.count += 1.0;
            }
            AggOp::Stddev | AggOp::Stdvar => {
                self.count += 1.0;
                // Welford: count is incremented BEFORE the mean update
                // divides by it (the recurrence's own definition).
                let delta = value - self.mean;
                self.mean += delta / self.count;
                self.m2 += delta * (value - self.mean);
            }
            AggOp::Count => self.count += 1.0,
            AggOp::Group => {}
            AggOp::Topk | AggOp::Bottomk | AggOp::Quantile | AggOp::LimitK | AggOp::LimitRatio => {
                unreachable!("handled by aggregate_topk/aggregate_limit/aggregate_quantile")
            }
        }
    }

    /// The group's float answer under `op`.
    pub(crate) fn value(&self, op: AggOp) -> f64 {
        match op {
            AggOp::Sum => self.kahan.value(),
            // Issue #154: the pin's AVG float readout (engine.go:
            // 3893-3897): incremental → `floatMean + floatKahanC`;
            // direct → sum and compensation divided SEPARATELY
            // (`floatValue/groupCount + floatKahanC/groupCount`,
            // never `(sum+c)/n` — the sum alone may sit at the edge
            // of the float range).
            AggOp::Avg if self.avg_incremental_mean => self.avg_mean + self.avg_kahan_c,
            AggOp::Avg => self.avg_sum / self.count + self.avg_kahan_c / self.count,
            AggOp::Min => self.min,
            AggOp::Max => self.max,
            AggOp::Count => self.count,
            AggOp::Group => 1.0,
            // Population variance (upstream divides by count, not
            // count−1): a single sample yields exactly 0 (or NaN via
            // the Inf/NaN m2 edge, see `FloatAcc::mean`'s doc).
            AggOp::Stddev => (self.m2 / self.count).sqrt(),
            AggOp::Stdvar => self.m2 / self.count,
            AggOp::Topk | AggOp::Bottomk => unreachable!("handled by aggregate_topk"),
            AggOp::LimitK | AggOp::LimitRatio => unreachable!("handled by aggregate_limit"),
            AggOp::Quantile => unreachable!("handled by aggregate_quantile"),
        }
    }
}

struct Acc {
    /// The float half of the group's state (issue #917, D3).
    float: FloatAcc,
    /// Issue #86 (M6-08d): the group's delayed name-removal verdict — the
    /// OR of every member's `drop_name` (upstream `groupedAggregation.
    /// dropName`, "True if any sample in this group has DropName set",
    /// engine.go:3579; seeded at group creation :3608, OR-folded :3665,
    /// emitted :3945). Meaningful when `by(__name__)` retained the name
    /// in the group key: `sum by(__name__)(m or rate(n[5m]))` keeps the
    /// retained name mid-tree but drops it terminally iff any member was
    /// drop-marked (`name_label_dropping.test`'s OR-propagation cases).
    drop_name: bool,
    t_ms: i64,

    // --- M7-A5b-iii: native-histogram `sum`/`avg`/`min`/`max`/`stddev`/
    // `stdvar` state — mirrors `groupedAggregation`'s histogram fields
    // (`engine.go:3559-3583`). `seen` mirrors `group.seen`: `false` means
    // this group has not yet stabilized on a valid (non-histogram-only)
    // member for an op that skips histograms — the group produces NO
    // output (upstream's `if !aggr.seen { continue }`, `:3866`) unless a
    // later float sample re-stabilizes it.
    seen: bool,
    has_float: bool,
    has_histogram: bool,
    incompatible_histograms: bool,
    /// The running `sum`/`avg` histogram accumulator (upstream
    /// `histogramValue`). For `avg` this holds the running SUM until
    /// output-time division, exactly like the pin.
    hist_value: Option<FloatHistogram>,
    /// `avg`'s incremental-mean accumulator, populated only after a
    /// `HasOverflow` switch (upstream `histogramMean`).
    hist_mean: Option<FloatHistogram>,
    hist_incremental_mean: bool,
    /// The running FULL compensation histogram for `hist_value`/
    /// `hist_mean` (upstream `histogramKahanC` — `None` until the first
    /// `KahanAdd`, mirroring the pin's `nil`; every scalar AND bucket
    /// carries its own Neumaier remainder, `float_histogram_kahan.rs`).
    hist_kahan_c: Option<FloatHistogram>,
    /// Issue #125: upstream's `counterResetSeen`/`notCounterResetSeen`
    /// (`groupedAggregation`, `engine.go:3577-3578`) — tracked over INPUT
    /// sample hints (group init `:3619-3621`, SUM fold `:3681-3683`, AVG
    /// fold `:3736-3738`; only when the group's first member was a
    /// histogram, mirroring the pin's `group.histogramValue != nil`
    /// guard); both-seen ⇒ `HistogramCounterResetCollisionWarning` at
    /// group finalization (`:3939-3941`).
    counter_reset_seen: bool,
    not_counter_reset_seen: bool,
}

impl Acc {
    fn fresh(t_ms: i64) -> Self {
        Acc {
            float: FloatAcc::fresh(),
            drop_name: false,
            t_ms,
            seen: true,
            has_float: false,
            has_histogram: false,
            incompatible_histograms: false,
            hist_value: None,
            hist_mean: None,
            hist_incremental_mean: false,
            hist_kahan_c: None,
            counter_reset_seen: false,
            not_counter_reset_seen: false,
        }
    }
}

/// Issue #125: folds one INPUT sample's counter-reset hint into the
/// group's collision-tracking booleans — the pin's `switch
/// h.CounterResetHint` at the three tracked sites (`engine.go:3619-3621,
/// 3681-3683,3736-3738`).
fn track_counter_reset(acc: &mut Acc, histogram: &FloatHistogram) {
    match histogram.counter_reset_hint {
        pulsus_model::CounterResetHint::CounterReset => acc.counter_reset_seen = true,
        pulsus_model::CounterResetHint::NotCounterReset => acc.not_counter_reset_seen = true,
        _ => {}
    }
}

/// The pin's final compensation flush (`aggr.histogramValue.Add(aggr.
/// histogramKahanC)`, `engine.go:3877-3899` — the returned error is
/// asserted impossible upstream: "Add can theoretically return
/// ErrHistogramsIncompatibleSchema, but at this stage errors should not
/// occur if earlier KahanAdd calls succeeded"). Mirrored: the
/// compensation always shares the value's schema family, so `Err` is a
/// broken invariant — debug-asserted, falling back to the uncompensated
/// value rather than panicking.
fn flush_compensation(value: FloatHistogram, comp: &FloatHistogram) -> FloatHistogram {
    match value.add(comp) {
        Ok(outcome) => outcome.result,
        Err(_) => {
            debug_assert!(
                false,
                "the compensation histogram always shares the running sum's schema family"
            );
            value
        }
    }
}

/// Folds ONE histogram sample `histogram` into `acc` for `Sum`/`Avg` — the pin's
/// `AVG`/`SUM` step-case histogram arm (`engine.go:3673-3703,3719-3762`),
/// reached only when `acc.hist_value.is_some()` (i.e. this group's FIRST
/// member was itself a histogram — a float-first group's histogram
/// members are counted via `has_histogram` at the call site but never
/// folded here, matching `group.histogramValue != nil`). `annos`/`op`
/// only distinguish the two error/info sites' text (none differ by op
/// today — both use `HistogramOperation::Agg` — but kept explicit for the
/// reviewer).
fn fold_histogram_into_sum(
    acc: &mut Acc,
    sample_metric_name: &str,
    histogram: &FloatHistogram,
    pos: usize,
    annos: &mut Annotations,
) {
    let Some(current) = acc.hist_value.clone() else {
        return;
    };
    match current.kahan_add(histogram, acc.hist_kahan_c.as_ref()) {
        Ok(outcome) => {
            if outcome.nhcb_bounds_reconciled {
                annos.info_at(
                    pos,
                    messages::mismatched_custom_buckets_histograms_info(
                        messages::HistogramOperation::Agg,
                    ),
                );
            }
            acc.hist_value = Some(outcome.result);
            acc.hist_kahan_c = Some(outcome.compensation);
        }
        Err(FloatHistogramOpError::IncompatibleSchema) => {
            annos.warning_at(
                pos,
                messages::mixed_exponential_custom_histograms_warning(sample_metric_name),
            );
            acc.incompatible_histograms = true;
        }
    }
}

/// `avg`'s histogram step (upstream's `AVG` case's histogram arm,
/// `engine.go:3719-3762`): direct-mean Kahan accumulation with a switch to
/// incremental-mean once the running sum overflows (`HasOverflow`), and
/// the incremental-mean update every step thereafter. `acc.f.count` is the
/// group's `groupCount` — the caller increments it BEFORE calling this
/// (upstream's `group.groupCount++` precedes the `h != nil` branch,
/// unconditionally, for every avg sample regardless of type).
fn fold_histogram_into_avg(
    acc: &mut Acc,
    sample_metric_name: &str,
    histogram: &FloatHistogram,
    pos: usize,
    annos: &mut Annotations,
) {
    let Some(current) = acc.hist_value.clone() else {
        return;
    };
    if !acc.hist_incremental_mean {
        let outcome = match current.kahan_add(histogram, acc.hist_kahan_c.as_ref()) {
            Ok(o) => o,
            Err(FloatHistogramOpError::IncompatibleSchema) => {
                annos.warning_at(
                    pos,
                    messages::mixed_exponential_custom_histograms_warning(sample_metric_name),
                );
                acc.incompatible_histograms = true;
                return;
            }
        };
        if outcome.nhcb_bounds_reconciled {
            annos.info_at(
                pos,
                messages::mismatched_custom_buckets_histograms_info(
                    messages::HistogramOperation::Agg,
                ),
            );
        }
        if !outcome.result.has_overflow() {
            acc.hist_value = Some(outcome.result);
            acc.hist_kahan_c = Some(outcome.compensation);
            return;
        }
        // Overflow: switch to incremental mean, seeded from the
        // PRE-overflow running sum/compensation (`group.histogramValue`/
        // `group.histogramKahanC` — never mutated by the failed attempt
        // above, mirroring the pin's `v := group.histogramValue.Copy()`
        // local-copy discipline). The compensation is scaled as a WHOLE
        // histogram (`group.histogramKahanC.Div(group.groupCount - 1)`,
        // `engine.go:3746-3748` — full `Div`, buckets included).
        acc.hist_incremental_mean = true;
        let mut mean = current;
        mean.div(acc.float.count - 1.0);
        acc.hist_mean = Some(mean);
        if let Some(c) = acc.hist_kahan_c.as_mut() {
            c.div(acc.float.count - 1.0);
        }
    }
    // Incremental-mean update (both freshly-switched and already-
    // incremental paths share this tail — upstream has no `break` between
    // them, `engine.go:3743-3762`). `kahanC.Mul(q)` is a full-histogram
    // scale, guarded on presence like the pin's `!= nil`.
    let prior_weight = (acc.float.count - 1.0) / acc.float.count;
    if let Some(c) = acc.hist_kahan_c.as_mut() {
        c.mul(prior_weight);
    }
    let mut to_add = histogram.clone();
    to_add.div(acc.float.count);
    let mut scaled_mean = acc
        .hist_mean
        .clone()
        .expect("hist_incremental_mean implies hist_mean is Some");
    scaled_mean.mul(prior_weight);
    match scaled_mean.kahan_add(&to_add, acc.hist_kahan_c.as_ref()) {
        Ok(outcome) => {
            if outcome.nhcb_bounds_reconciled {
                annos.info_at(
                    pos,
                    messages::mismatched_custom_buckets_histograms_info(
                        messages::HistogramOperation::Agg,
                    ),
                );
            }
            acc.hist_mean = Some(outcome.result);
            acc.hist_kahan_c = Some(outcome.compensation);
        }
        Err(FloatHistogramOpError::IncompatibleSchema) => {
            annos.warning_at(
                pos,
                messages::mixed_exponential_custom_histograms_warning(sample_metric_name),
            );
            acc.incompatible_histograms = true;
        }
    }
}

fn aggregate_reduce(
    op: AggOp,
    vector: &[InstantSample],
    grouping: Option<&Grouping>,
    // Issue #128: every aggregate_reduce site is an inner-expression
    // position (`e.Expr.PositionRange()`, engine.go:3630-3940).
    pos: usize,
    annos: &mut Annotations,
) -> Vec<InstantSample> {
    let mut groups: HashMap<GroupKey, Acc> = HashMap::new();
    for sample in vector {
        let key = group_key(sample, grouping);
        let is_new = !groups.contains_key(&key);
        let acc = groups.entry(key).or_insert_with(|| Acc::fresh(sample.t_ms));
        // Upstream's `if !group.seen { *group = groupedAggregation{...};
        // <op-specific init>; continue }` (`engine.go:3598-3660`): a group
        // that has never stabilized (every member so far was a histogram,
        // for an op that skips them) re-runs the SAME "first sample" logic
        // on each new arrival.
        let is_first = is_new || !acc.seen;
        if is_first && !is_new {
            *acc = Acc::fresh(sample.t_ms);
        }
        // Upstream's `if group.incompatibleHistograms { continue }`
        // (`engine.go:3663-3665`), checked right after the not-seen/reinit
        // branch: once a group has hit an incompatible-schema fold, every
        // further member is skipped outright (no further annotations, no
        // further accumulation attempts).
        if !is_first && acc.incompatible_histograms {
            continue;
        }
        acc.drop_name |= sample.drop_name;

        match (op, &sample.h) {
            (AggOp::Sum, Some(histogram)) => {
                acc.has_histogram = true;
                if is_first {
                    acc.hist_value = Some((**histogram).clone());
                    track_counter_reset(acc, histogram);
                } else {
                    // Hint tracking only for a histogram-first group — the
                    // pin guards on `group.histogramValue != nil`
                    // (`engine.go:3679-3683`); a float-first group's
                    // histogram members are never folded OR tracked.
                    if acc.hist_value.is_some() {
                        track_counter_reset(acc, histogram);
                    }
                    fold_histogram_into_sum(
                        acc,
                        sample.metric_name.as_deref().unwrap_or(""),
                        histogram,
                        pos,
                        annos,
                    );
                }
            }
            (AggOp::Avg, Some(histogram)) => {
                acc.float.count += 1.0;
                acc.has_histogram = true;
                if is_first {
                    acc.hist_value = Some((**histogram).clone());
                    track_counter_reset(acc, histogram);
                } else {
                    if acc.hist_value.is_some() {
                        track_counter_reset(acc, histogram);
                    }
                    fold_histogram_into_avg(
                        acc,
                        sample.metric_name.as_deref().unwrap_or(""),
                        histogram,
                        pos,
                        annos,
                    );
                }
            }
            // Issue #917 (D3): every float arm is `FloatAcc::fold`.
            (AggOp::Sum | AggOp::Avg, None) => {
                acc.has_float = true;
                acc.float.fold(op, sample.v, is_first);
            }
            (AggOp::Min | AggOp::Max, Some(_)) => {
                annos.info_at(
                    pos,
                    messages::histogram_ignored_in_aggregation_info(ignored_in_aggregation_name(
                        op,
                    )),
                );
                if is_first {
                    acc.seen = false;
                }
                // Else: the group already stabilized on an earlier float
                // member — this histogram is simply skipped.
            }
            (AggOp::Min | AggOp::Max, None) => acc.float.fold(op, sample.v, is_first),
            (AggOp::Stddev | AggOp::Stdvar, Some(_)) => {
                annos.info_at(
                    pos,
                    messages::histogram_ignored_in_aggregation_info(ignored_in_aggregation_name(
                        op,
                    )),
                );
                if is_first {
                    acc.seen = false;
                }
            }
            (AggOp::Stddev | AggOp::Stdvar, None) | (AggOp::Count | AggOp::Group, _) => {
                acc.float.fold(op, sample.v, is_first);
            }
            _ => unreachable!("handled by aggregate_topk/aggregate_limit/aggregate_quantile"),
        }
    }

    let mut out: Vec<InstantSample> = groups
        .into_iter()
        .filter(|(_, acc)| acc.seen)
        .filter_map(|(key, acc)| {
            // M7-A5b-iii: mixed float+histogram poisons the WHOLE group
            // (`engine.go:3862-3865,3907-3910`) — checked before the
            // incompatible-schema drop, matching the pin's order.
            if (op == AggOp::Sum || op == AggOp::Avg) && acc.has_float && acc.has_histogram {
                annos.warning_at(pos, messages::mixed_floats_histograms_agg_warning());
                return None;
            }
            if acc.incompatible_histograms {
                return None;
            }
            // Issue #125: the group-finalization collision warning
            // (`engine.go:3939-3941`) — AFTER the mixed/incompatible
            // drops, exactly like the pin (a dropped group `continue`s
            // before its check runs). Only sum/avg ever set the booleans.
            if acc.counter_reset_seen && acc.not_counter_reset_seen {
                annos.warning_at(
                    pos,
                    messages::histogram_counter_reset_collision_warning(
                        messages::HistogramOperation::Agg,
                    ),
                );
            }
            let (value, histogram) = match op {
                // The pin's SUM output arm (`engine.go:3893-3901`): flush
                // the FULL compensation histogram via `Add` (skipped when
                // it never materialized — the `!= nil` guard), then
                // `Compact(0)`.
                AggOp::Sum if acc.has_histogram => {
                    let mut result = acc
                        .hist_value
                        .expect("has_histogram implies hist_value is Some for a stabilized group");
                    if let Some(c) = &acc.hist_kahan_c {
                        result = flush_compensation(result, c);
                    }
                    result.compact();
                    (0.0, Some(Box::new(result)))
                }
                // The pin's AVG output arm (`engine.go:3869-3891`):
                // incremental → `histogramMean.Add(kahanC)`; direct →
                // `histogramValue.Div(groupCount)` then
                // `.Add(kahanC.Div(groupCount))` (the compensation scaled
                // as a WHOLE histogram); then `Compact(0)`.
                AggOp::Avg if acc.has_histogram => {
                    let mut result = if acc.hist_incremental_mean {
                        let result = acc
                            .hist_mean
                            .expect("hist_incremental_mean implies hist_mean is Some");
                        match acc.hist_kahan_c {
                            Some(ref c) => flush_compensation(result, c),
                            None => result,
                        }
                    } else {
                        let mut result = acc.hist_value.expect(
                            "has_histogram implies hist_value is Some for a stabilized group",
                        );
                        result.div(acc.float.count);
                        match acc.hist_kahan_c {
                            Some(mut c) => {
                                c.div(acc.float.count);
                                flush_compensation(result, &c)
                            }
                            None => result,
                        }
                    };
                    result.compact();
                    (0.0, Some(Box::new(result)))
                }
                // Issue #917 (D3): every float readout is `FloatAcc::value`.
                _ => (acc.float.value(op), None),
            };
            // Issue #37: every `aggregate_reduce` op **computes** a new
            // value (a sum/avg/min/max/count/group/stddev/stdvar over a
            // whole group) — Prometheus drops `__name__` here (captured:
            // `query.name_aggregation_drops_get.json`), EXCEPT under
            // `by(__name__)`, where the name is part of the group key and
            // is preserved on the output (issue #69 plan v2 Δ1;
            // `name_label_dropping.test:79,107`). `aggregate_topk`/
            // `aggregate_limit` (below) are the aggregation ops that do
            // *not* go through this fn — they clone the original, matched
            // `InstantSample` verbatim, so `metric_name` survives there
            // unmodified (they select existing series, never compute a
            // value — captured/verified: `topk(1, up)` keeps `__name__`).
            Some(InstantSample {
                labels: key.labels,
                metric_name: key.name,
                drop_name: acc.drop_name,
                t_ms: acc.t_ms,
                v: value,
                h: histogram,
            })
        })
        .collect();
    // Deterministic output order (HashMap iteration order is not stable) —
    // not a correctness requirement, but keeps callers/tests from having
    // to sort themselves.
    out.sort_by(sample_order);
    out
}

fn aggregate_topk(
    op: AggOp,
    vector: &[InstantSample],
    grouping: Option<&Grouping>,
    param: Option<f64>,
    // Issue #128: `e.PosRange` — the whole aggregate expression.
    pos: usize,
    annos: &mut Annotations,
) -> Result<Vec<InstantSample>, PromqlError> {
    let limit = param.ok_or_else(|| PromqlError::BadMatching {
        detail: "topk/bottomk require a k parameter".to_string(),
    })?;
    // Issue #154: the pin's parameter gauntlet IN ORDER
    // (engine.go:1632-1645 at 40af9c2): `params.Max() < 1` returns empty
    // FIRST (Go `NaN < 1` is false, so NaN falls through), then NaN
    // errors ("Parameter value is NaN", pinned by `aggregators.test:422`),
    // then the int64 under/overflow errors. The `< 1` early return makes
    // the underflow arm unreachable here (single-extremum instant/step
    // shape) — kept for the message parity anyway.
    if limit < 1.0 {
        return Ok(Vec::new());
    }
    if limit.is_nan() {
        return Err(PromqlError::InvalidParameter {
            detail: "Parameter value is NaN".to_string(),
        });
    }
    if limit >= i64::MAX as f64 {
        return Err(PromqlError::InvalidParameter {
            detail: format!(
                "Scalar value {} overflows int64",
                crate::annotations::go_float::format_g(limit)
            ),
        });
    }
    let limit = limit as usize;

    // M7-A5b-iii: a histogram member is skipped + `HistogramIgnoredIn
    // AggregationInfo` (`aggregationK`'s `TOPK`/`BOTTOMK` cases,
    // `engine.go:4032-4083`) — it never enters the heap; a group whose
    // members are ALL histograms therefore never appears in `groups`
    // (equivalent to upstream's `!aggr.seen` output skip).
    let mut groups: HashMap<GroupKey, Vec<InstantSample>> = HashMap::new();
    for sample in vector {
        if sample.h.is_some() {
            annos.info_at(
                pos,
                messages::histogram_ignored_in_aggregation_info(ignored_in_aggregation_name(op)),
            );
            continue;
        }
        let key = group_key(sample, grouping);
        groups.entry(key).or_default().push(sample.clone());
    }

    let mut group_keys: Vec<GroupKey> = groups.keys().cloned().collect();
    group_keys.sort_by(GroupKey::output_cmp);

    // Issue #154: NaN is the LEAST element for topk and the GREATEST for
    // bottomk — the pin's `vectorByValueHeap.Less`/
    // `vectorByReverseValueHeap.Less` both return `true` when `vi` is NaN
    // (functions.go:2690-2729 at 40af9c2), so a NaN member is displaced
    // from the heap by any non-NaN candidate and, when it survives (fewer
    // than k non-NaN members), sorts LAST in the reversed output — for
    // BOTH directions. The old `partial_cmp(..).unwrap_or(Equal)`
    // comparator was NON-TRANSITIVE in the presence of NaN (garbage order
    // AND garbage selection — `aggregators.test:287-378`).
    fn nan_last(left: f64, right: f64, descending: bool) -> Ordering {
        match (left.is_nan(), right.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => {
                let ord = left.partial_cmp(&right).expect("both values are non-NaN");
                if descending { ord.reverse() } else { ord }
            }
        }
    }
    let mut out = Vec::new();
    for key in group_keys {
        let mut members = groups.remove(&key).expect("key came from groups.keys()");
        match op {
            AggOp::Topk => members.sort_by(|a, b| nan_last(a.v, b.v, true)),
            AggOp::Bottomk => members.sort_by(|a, b| nan_last(a.v, b.v, false)),
            _ => unreachable!("only called for Topk/Bottomk"),
        }
        out.extend(members.into_iter().take(limit));
    }
    Ok(out)
}

/// `quantile(φ, v)` (issue #69, M6-06): per group, [`quantile_of`] over
/// the members' values collected in input order — upstream's shared
/// `quantile()` (NaN sorts smallest, `rank = φ·(n−1)` linear
/// interpolation, out-of-range φ clamps to `±Inf`/`NaN` rather than
/// erroring, the #67 convention). Computes a new value ⇒ output identity
/// is the group key (name kept only under `by(__name__)`).
fn aggregate_quantile(
    vector: &[InstantSample],
    grouping: Option<&Grouping>,
    param: Option<f64>,
    // Issue #128: `e.Param.PositionRange()` (engine.go:1666-1672).
    param_pos: usize,
    // Issue #128: `e.Expr.PositionRange()` (engine.go:3642,3849).
    expr_pos: usize,
    annos: &mut Annotations,
) -> Result<Vec<InstantSample>, PromqlError> {
    let phi = param.ok_or_else(|| PromqlError::BadMatching {
        detail: "quantile requires a quantile parameter".to_string(),
    })?;

    // Issue #154: the pin's QUANTILE parameter warning (engine.go:
    // 1664-1674 at 40af9c2, pre-step-loop over the param extrema): NaN,
    // > 1, and < 0 each add `NewInvalidQuantileWarning` — emitted here
    // per step and deduped on the message text (an instant/constant-φ
    // query is outcome-identical to the pin's once-per-query emission).
    // Pinned by `aggregators.test:544` (`quantile without(point)(NaN,
    // data)` + `expect warn`).
    // `valid_quantile` is the one place with the bounds, NaN outside them;
    // the pin's three checks collapse into one.
    if !valid_quantile(phi) {
        annos.warning_at(param_pos, messages::invalid_quantile_warning(phi));
    }

    // M7-A5b-iii: a histogram member is skipped + `HistogramIgnoredIn
    // AggregationInfo` (`engine.go:3648-3652,3860-3863`) — never pushed to
    // the group's heap; a group whose members are ALL histograms never
    // appears in `groups` (equivalent to upstream's `!aggr.seen` skip).
    //
    // `(values, group drop_name OR — issue #86, the `Acc::drop_name`
    // rule, t_ms)` per group.
    let mut groups: HashMap<GroupKey, (Vec<f64>, bool, i64)> = HashMap::new();
    for sample in vector {
        if sample.h.is_some() {
            annos.info_at(
                expr_pos,
                messages::histogram_ignored_in_aggregation_info("quantile"),
            );
            continue;
        }
        let key = group_key(sample, grouping);
        let entry = groups
            .entry(key)
            .or_insert_with(|| (Vec::new(), false, sample.t_ms));
        entry.0.push(sample.v);
        entry.1 |= sample.drop_name;
    }

    let mut group_keys: Vec<GroupKey> = groups.keys().cloned().collect();
    group_keys.sort_by(GroupKey::output_cmp);

    let mut out = Vec::with_capacity(group_keys.len());
    for key in group_keys {
        let (mut values, drop_name, t_ms) =
            groups.remove(&key).expect("key came from groups.keys()");
        let value = quantile_of(phi, &mut values);
        out.push(InstantSample {
            labels: key.labels,
            metric_name: key.name,
            drop_name,
            t_ms,
            v: value,
            h: None,
        });
    }
    Ok(out)
}

/// `limitk(k, v)` / `limit_ratio(r, v)` (issue #69, M6-06, experimental —
/// planner-gated): both select existing series **verbatim** (`__name__`
/// kept, like `topk`).
///
/// A NaN parameter is a query error with upstream's exact message
/// (`Parameter value is NaN` / `Ratio value is NaN` — the vendored
/// `aggregators.test:425-429` expect-fail cases, which error even over an
/// empty selection, so the check runs before anything else; issue #69
/// coordinator adjudication overriding plan v2 Δ4's empty-result
/// inheritance).
///
/// - `limitk` keeps the first `min(k, |group|)` members per group in
///   input (ascending-fingerprint) order. The remaining k-parameter guard
///   is inherited from the reviewed `topk` guard (plan v2 Δ4): ±Inf and
///   `k < 1` ⇒ empty, fractional `k` truncates (the vendored corpus pins
///   nothing for ±Inf — revisable by a later differential). WHICH k
///   series is PulsusDB-deterministic but not upstream-defined
///   (upstream's own `limit.test` only asserts count/subset/boundary
///   invariants).
/// - `limit_ratio` includes each series iff
///   [`ratio_includes`]`(r, `[`series_offset`]`(s))` — upstream
///   `AddRatioSample`'s exact predicate; `r` caps to `[-1, 1]` first. The
///   cap warn annotation is NOT emitted here (issue #130): upstream warns
///   once per query from the evaluation-wide param extrema
///   (`engine.go:1655-1660` at the pin), so emission lives in
///   `eval::flush_ratio_warnings` over the per-node accumulator the
///   `Aggregate` arm folds each step's raw param into. Membership is
///   per-series, so `by`/`without` grouping cannot change the selected
///   set — the input is filtered directly in input order.
fn aggregate_limit(
    op: AggOp,
    vector: &[InstantSample],
    grouping: Option<&Grouping>,
    param: Option<f64>,
) -> Result<Vec<InstantSample>, PromqlError> {
    let param = param.ok_or_else(|| PromqlError::BadMatching {
        detail: "limitk/limit_ratio require a parameter".to_string(),
    })?;
    if param.is_nan() {
        return Err(PromqlError::InvalidParameter {
            detail: match op {
                AggOp::LimitK => "Parameter value is NaN".to_string(),
                _ => "Ratio value is NaN".to_string(),
            },
        });
    }
    match op {
        AggOp::LimitK => {
            if !param.is_finite() || param < 1.0 {
                return Ok(Vec::new());
            }
            let limit = param as usize;
            // Streaming first-k per group: preserves input order and only
            // clones the selected members.
            let mut taken: HashMap<GroupKey, usize> = HashMap::new();
            let mut out = Vec::new();
            for sample in vector {
                let count = taken.entry(group_key(sample, grouping)).or_insert(0);
                if *count < limit {
                    *count += 1;
                    out.push(sample.clone());
                }
            }
            Ok(out)
        }
        AggOp::LimitRatio => {
            let ratio = param.clamp(-1.0, 1.0);
            Ok(vector
                .iter()
                .filter(|s| ratio_includes(ratio, series_offset(s)))
                .cloned()
                .collect())
        }
        _ => unreachable!("only called for LimitK/LimitRatio"),
    }
}

/// `count_values(label, v)` (issue #69, M6-06): per sample, the group key
/// under `by`/`without` is augmented with `label = format(value)` —
/// overwriting an existing entry on either channel (the vendored
/// `aggregators.test:467-479` "Overwrite label with output" cases) — and
/// the output counts the members per augmented key. `label == "__name__"`
/// writes the **metric-name channel**, never a `Labels` entry (the
/// split-name invariant, docs/architecture.md §2.3 — the
/// `eval::labels::set_or_delete` precedent), overwriting even a
/// `by(__name__)`-injected name. Label-name validity was checked at plan
/// time. M7-A5b-iii: a histogram sample's value-label text is its
/// `String()` rendering (`engine.go:4188` — `aggregationCountValues`'s
/// `s.H.String()` arm), via [`histogram_display_string`].
pub fn count_values(
    vector: &[InstantSample],
    label: &str,
    grouping: Option<&Grouping>,
) -> Vec<InstantSample> {
    let mut groups: HashMap<GroupKey, (f64, i64)> = HashMap::new();
    for sample in vector {
        let mut key = group_key(sample, grouping);
        let formatted = match &sample.h {
            Some(h) => histogram_display_string(h),
            None => format_count_values_value(sample.v),
        };
        if label == "__name__" {
            key.name = Some(formatted);
        } else {
            key.labels.set(label.to_string(), formatted);
        }
        groups.entry(key).or_insert((0.0, sample.t_ms)).0 += 1.0;
    }
    let mut out: Vec<InstantSample> = groups
        .into_iter()
        .map(|(key, (count, t_ms))| InstantSample {
            labels: key.labels,
            metric_name: key.name,
            // A counted output is a fresh sample, never drop-marked
            // (upstream `countValues` constructs a default `Sample`) —
            // its `__name__` channel, when written, was written
            // explicitly.
            drop_name: false,
            t_ms,
            v: count,
            h: None,
        })
        .collect();
    out.sort_by(sample_order);
    out
}

/// M7-A5b-iii. Upstream `FloatHistogram.String()` (`float_histogram.go:
/// 176-203`): `{count:<g>, sum:<g>, <bucket>, <bucket>, …}` in ascending
/// numeric order (negative buckets, the zero bucket, positive buckets),
/// zero-count buckets omitted, each bucket rendered `[`/`(`+`<g>,<g>`+
/// `]`/`)`+`:<g>` per its inclusivity (`generic.go`'s `Bucket.String`,
/// `:148-159`). Reuses [`FloatHistogram::all_buckets`] — that method's own
/// doc proves its sequence (negative-descending, zero, positive-ascending)
/// is exactly the one `String()`'s reversed-negative-iterator walk
/// produces, so no separate walk is needed here.
fn histogram_display_string(histogram: &FloatHistogram) -> String {
    let mut text = format!(
        "{{count:{}, sum:{}",
        go_float::format_g(histogram.count),
        go_float::format_g(histogram.sum)
    );
    for bucket in histogram.all_buckets() {
        if bucket.count == 0.0 {
            continue;
        }
        text.push_str(&format!(
            ", {}{},{}{}:{}",
            if bucket.lower_inclusive { '[' } else { '(' },
            go_float::format_g(bucket.lower),
            go_float::format_g(bucket.upper),
            if bucket.upper_inclusive { ']' } else { ')' },
            go_float::format_g(bucket.count),
        ));
    }
    text.push('}');
    text
}

/// Go `strconv.FormatFloat(f, 'f', -1, 64)` — the value-label text
/// `count_values` stamps. For finite values Rust's `Display` is the same
/// shortest-round-trip positional decimal (never scientific notation,
/// `-0.0` prints `-0`) — pinned by goldens below; the non-finite
/// spellings differ (`+Inf`/`-Inf` vs Rust's `inf`) and are special-cased
/// (`NaN` is written explicitly too, for the golden's sake, though Rust
/// agrees there).
fn format_count_values_value(value: f64) -> String {
    if value == f64::INFINITY {
        "+Inf".to_string()
    } else if value == f64::NEG_INFINITY {
        "-Inf".to_string()
    } else if value.is_nan() {
        "NaN".to_string()
    } else {
        format!("{value}")
    }
}

/// The series' deterministic `limit_ratio` inclusion offset — upstream
/// `AddRatioSample`'s `float64(labels.Hash()) / float64(math.MaxUint64)`,
/// reproduced with the same canonical buffer byte layout (sorted
/// `key 0xFF value 0xFF` runs over the FULL identity, `__name__` spliced
/// at its lexical key position — [`full_labels`]) and hash primitive
/// (xxh64, seed 0 — the `pulsus_model::metric_fingerprint` layout).
/// **Not claimed bit-identical to upstream `labels.Hash()`** (that layout
/// is unverifiable from this repo and fragile across upstream build tags;
/// recorded as a documented divergence in the coverage manifest's
/// `rationale`, issue #69 adjudication 3) — but stable across steps and
/// processes, which is what the partition/stability/complement invariants
/// require of ANY fixed offset.
fn series_offset(sample: &InstantSample) -> f64 {
    let mut buf = Vec::new();
    for (label, value) in full_labels(sample) {
        buf.extend_from_slice(label.as_bytes());
        buf.push(0xFF);
        buf.extend_from_slice(value.as_bytes());
        buf.push(0xFF);
    }
    offset_from_hash(xxh64(&buf, 0))
}

/// `u64::MAX as f64` rounds to 2^64, and top-band hashes also round to
/// 2^64 — so the offset CAN equal exactly `1.0`, faithfully reproducing
/// upstream's non-guarantee at `r = 1.0` (a series whose offset rounds to
/// 1.0 is excluded even by `limit_ratio(1.0, …)`; only `r = -1.0`
/// guarantees all series — issue #69 plan v2 Δ2).
fn offset_from_hash(hash: u64) -> f64 {
    hash as f64 / (u64::MAX as f64)
}

/// Upstream `AddRatioSample`'s inclusion predicate, verbatim:
/// `(r >= 0 && offset < r) || (r < 0 && offset >= 1.0 + r)`. A NaN `r`
/// would fail both branches (every comparison with NaN is false) — kept
/// total, though [`aggregate_limit`] errors on a NaN parameter before
/// this predicate is ever reached.
fn ratio_includes(ratio: f64, offset: f64) -> bool {
    if ratio >= 0.0 {
        offset < ratio
    } else {
        offset >= 1.0 + ratio
    }
}

/// Issue #964 part 3b: one op's float fold, holding only the fields that op
/// uses; each does exactly what [`FloatAcc::fold`] and [`FloatAcc::value`]
/// do for its op.
pub(crate) trait Fold: Copy {
    fn fresh() -> Self;
    fn fold(&mut self, value: f64, first: bool);
    fn value(&self) -> f64;
}

#[derive(Clone, Copy)]
pub(crate) struct SumFold(crate::math::KahanSum);
impl Fold for SumFold {
    fn fresh() -> Self {
        SumFold(crate::math::KahanSum::new())
    }
    fn fold(&mut self, value: f64, _: bool) {
        self.0.add(value)
    }
    fn value(&self) -> f64 {
        self.0.value()
    }
}

#[derive(Clone, Copy)]
pub(crate) struct AvgFold {
    count: f64,
    sum: f64,
    mean: f64,
    compensation: f64,
    incremental: bool,
}
impl Fold for AvgFold {
    fn fresh() -> Self {
        AvgFold {
            count: 0.0,
            sum: 0.0,
            mean: 0.0,
            compensation: 0.0,
            incremental: false,
        }
    }
    fn fold(&mut self, value: f64, first: bool) {
        self.count += 1.0;
        if first {
            self.sum = value;
            return;
        }
        if !self.incremental {
            let (new_sum, new_c) = crate::math::kahan_inc(value, self.sum, self.compensation);
            if !new_sum.is_infinite() {
                self.sum = new_sum;
                self.compensation = new_c;
            } else {
                self.incremental = true;
                self.mean = self.sum / (self.count - 1.0);
                self.compensation /= self.count - 1.0;
            }
        }
        if self.incremental {
            let prior_weight = (self.count - 1.0) / self.count;
            let (mean, compensation) = crate::math::kahan_inc(
                value / self.count,
                prior_weight * self.mean,
                prior_weight * self.compensation,
            );
            self.mean = mean;
            self.compensation = compensation;
        }
    }
    fn value(&self) -> f64 {
        if self.incremental {
            self.mean + self.compensation
        } else {
            self.sum / self.count + self.compensation / self.count
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct MinFold(f64);
impl Fold for MinFold {
    fn fresh() -> Self {
        MinFold(f64::NAN)
    }
    fn fold(&mut self, value: f64, _: bool) {
        if self.0 > value || self.0.is_nan() {
            self.0 = value;
        }
    }
    fn value(&self) -> f64 {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(crate) struct MaxFold(f64);
impl Fold for MaxFold {
    fn fresh() -> Self {
        MaxFold(f64::NAN)
    }
    fn fold(&mut self, value: f64, _: bool) {
        if self.0 < value || self.0.is_nan() {
            self.0 = value;
        }
    }
    fn value(&self) -> f64 {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CountFold(f64);
impl Fold for CountFold {
    fn fresh() -> Self {
        CountFold(0.0)
    }
    fn fold(&mut self, _: f64, _: bool) {
        self.0 += 1.0;
    }
    fn value(&self) -> f64 {
        self.0
    }
}

#[derive(Clone, Copy)]
pub(crate) struct GroupFold;
impl Fold for GroupFold {
    fn fresh() -> Self {
        GroupFold
    }
    fn fold(&mut self, _: f64, _: bool) {}
    fn value(&self) -> f64 {
        1.0
    }
}

#[cfg(test)]
mod tests {
    /// Issue #128: tests exercise message content; positions are pinned
    /// by the engine-level suffix tests in eval/mod.rs.
    fn zero_pos() -> AggPos {
        AggPos {
            expr_pos: 0,
            param_pos: 0,
            self_pos: 0,
        }
    }

    use super::*;

    fn sample(labels: &[(&str, &str)], value: f64) -> InstantSample {
        InstantSample {
            labels: Labels::new(labels.iter().map(|(k, v)| (k.to_string(), v.to_string()))),
            metric_name: Some("test_metric".to_string()),
            drop_name: false,
            t_ms: 0,
            v: value,
            h: None,
        }
    }

    fn hist_sample(labels: &[(&str, &str)], histogram: FloatHistogram) -> InstantSample {
        InstantSample {
            labels: Labels::new(labels.iter().map(|(k, v)| (k.to_string(), v.to_string()))),
            metric_name: Some("metric".to_string()),
            drop_name: false,
            t_ms: 0,
            v: 0.0,
            h: Some(Box::new(histogram)),
        }
    }

    fn exp_hist(count: f64, sum: f64, buckets: Vec<f64>) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum,
            positive_spans: vec![pulsus_model::Span {
                offset: 0,
                length: buckets.len() as u32,
            }],
            negative_spans: vec![],
            positive_buckets: buckets,
            negative_buckets: vec![],
            custom_values: vec![],
        }
    }

    fn nhcb_hist(
        count: f64,
        sum: f64,
        custom_values: Vec<f64>,
        buckets: Vec<f64>,
    ) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: pulsus_model::CUSTOM_BUCKETS_SCHEMA,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count,
            sum,
            positive_spans: vec![pulsus_model::Span {
                offset: 0,
                length: buckets.len() as u32,
            }],
            negative_spans: vec![],
            positive_buckets: buckets,
            negative_buckets: vec![],
            custom_values,
        }
    }

    fn grouping(without: bool, labels: &[&str]) -> Grouping {
        Grouping {
            without,
            labels: labels.iter().map(|s| s.to_string()).collect(),
        }
    }

    // --- M7-A5b-iii: native-histogram sum/avg, corpus-cited
    // (`native_histograms.test`, "Test mixing exponential and custom
    // buckets" / "Test mismatched custom bucket boundaries") ---

    /// `native_histograms.test:1201-1213` T=0 column (exponential-only):
    /// `sum(metric)` over `exponential{sum:4,count:3,buckets:[1,2,1]}` +
    /// `other-exponential{sum:3,count:2,buckets:[1,1,1]}` ->
    /// `{{sum:7 count:5 buckets:[2 3 2]}}`, no warning.
    #[test]
    fn sum_over_two_exponential_histograms_matches_the_pinned_corpus_value() {
        let vector = vec![
            hist_sample(
                &[("series", "exponential")],
                exp_hist(3.0, 4.0, vec![1.0, 2.0, 1.0]),
            ),
            hist_sample(
                &[("series", "other-exponential")],
                exp_hist(2.0, 3.0, vec![1.0, 1.0, 1.0]),
            ),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Sum, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(out.len(), 1);
        let histogram = out[0].h.as_ref().unwrap();
        assert!(histogram.bits_eq(&exp_hist(5.0, 7.0, vec![2.0, 3.0, 2.0])));
        assert!(
            annos.as_strings("", 0, 0).0.is_empty(),
            "no warning expected"
        );
    }

    /// `native_histograms.test:1214-1216` T=12 column: the same group ALSO
    /// receiving `custom`/`other-custom` NHCB samples (mismatched SCHEMA,
    /// not just bounds) — `expect warn`, result `_` (the whole group is
    /// dropped, `MixedExponentialCustomHistogramsWarning`, not the
    /// binop-only `IncompatibleBucketLayoutInBinOpWarning`).
    #[test]
    fn sum_over_mixed_exponential_and_custom_bucket_histograms_warns_and_drops() {
        let vector = vec![
            hist_sample(
                &[("series", "exponential")],
                exp_hist(3.0, 4.0, vec![1.0, 2.0, 1.0]),
            ),
            hist_sample(
                &[("series", "other-exponential")],
                exp_hist(2.0, 3.0, vec![1.0, 1.0, 1.0]),
            ),
            hist_sample(
                &[("series", "custom")],
                nhcb_hist(1.0, 1.0, vec![5.0, 10.0], vec![1.0]),
            ),
            hist_sample(
                &[("series", "other-custom")],
                nhcb_hist(2.0, 15.0, vec![5.0, 10.0], vec![0.0, 2.0]),
            ),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Sum, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert!(out.is_empty(), "the mixed-schema group is dropped: {out:?}");
        let (warnings, _) = annos.as_strings("", 0, 0);
        assert_eq!(
            warnings,
            vec![messages::mixed_exponential_custom_histograms_warning(
                "metric"
            )]
        );
    }

    /// `native_histograms.test:1222-1228` T=0 column ("Test mismatched
    /// custom bucket boundaries"): `series="2"` (`custom_values:[10]
    /// buckets:[1]`) + `series="3"` (`custom_values:[2,10] buckets:[1]`,
    /// i.e. bucket 0 = `(-Inf,2]`) reconcile to the intersected bound
    /// `[10]` -> both land in target index 0 ->
    /// `{{schema:-53 count:2 sum:2 custom_values:[10] buckets:[2]}}`, no
    /// warning (an info instead — reconciliation, not a hard mismatch).
    #[test]
    fn sum_over_nhcb_histograms_with_mismatched_bounds_reconciles_matching_the_pinned_corpus_value()
    {
        let vector = vec![
            hist_sample(
                &[("series", "2")],
                nhcb_hist(1.0, 1.0, vec![10.0], vec![1.0]),
            ),
            hist_sample(
                &[("series", "3")],
                nhcb_hist(1.0, 1.0, vec![2.0, 10.0], vec![1.0]),
            ),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Sum, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(out.len(), 1);
        let histogram = out[0].h.as_ref().unwrap();
        assert!(histogram.bits_eq(&nhcb_hist(2.0, 2.0, vec![10.0], vec![2.0])));
        assert!(
            annos.as_strings("", 0, 0).0.is_empty(),
            "no warning expected"
        );
        assert_eq!(
            annos.as_strings("", 0, 0).1,
            vec![messages::mismatched_custom_buckets_histograms_info(
                messages::HistogramOperation::Agg
            )]
        );
    }

    /// `count`/`group` are type-agnostic (`native_histograms.test:1234-
    /// 1237`'s `count(metric)`/`group(metric)` rows) — a histogram sample
    /// counts exactly like a float one.
    #[test]
    fn count_and_group_over_histogram_samples_are_unaffected() {
        let vector = vec![
            hist_sample(&[("series", "1")], exp_hist(1.0, 1.0, vec![1.0])),
            hist_sample(&[("series", "2")], exp_hist(1.0, 1.0, vec![1.0])),
        ];
        let mut annos = Annotations::new();
        assert_eq!(
            aggregate(AggOp::Count, &vector, None, None, zero_pos(), &mut annos).unwrap()[0].v,
            2.0
        );
        assert_eq!(
            aggregate(AggOp::Group, &vector, None, None, zero_pos(), &mut annos).unwrap()[0].v,
            1.0
        );
    }

    /// `min`/`max`/`stddev`/`stdvar` skip a histogram sample and info once
    /// (`engine.go`'s `HistogramIgnoredInAggregationInfo`); a PURE-
    /// histogram group produces NO output series at all (never stabilizes
    /// — `!aggr.seen`).
    #[test]
    fn min_over_a_pure_histogram_group_produces_no_output_and_infos() {
        let vector = vec![hist_sample(&[("s", "1")], exp_hist(1.0, 1.0, vec![1.0]))];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Min, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert!(out.is_empty());
        assert_eq!(
            annos.as_strings("", 0, 0).1,
            vec![messages::histogram_ignored_in_aggregation_info("min")]
        );
    }

    /// A group with an EARLIER float baseline stays valid; a LATER
    /// histogram member is skipped (info) but does not poison the group.
    #[test]
    fn max_over_a_float_then_histogram_group_keeps_the_float_result() {
        let vector = vec![
            sample(&[("s", "1")], 5.0),
            hist_sample(&[("s", "1")], exp_hist(1.0, 1.0, vec![1.0])),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Max, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].v, 5.0);
        assert!(out[0].h.is_none());
        assert_eq!(
            annos.as_strings("", 0, 0).1,
            vec![messages::histogram_ignored_in_aggregation_info("max")]
        );
    }

    // --- Issue #551: `min`/`max` over a group with no non-NaN member ---

    /// The fixture NaN payload — the one `crates/pulsus-read/tests/
    /// live_metrics_answers.rs:331` writes into its all-NaN group. It is
    /// NOT `f64::NAN`'s own bit pattern (`0x7FF8_0000_0000_0000`), which
    /// is what makes "the answer carries the members' payload" an
    /// assertion rather than a coincidence.
    const MEMBER_NAN_BITS: u64 = 0x7FF8_0000_0000_0001;
    /// A second, distinct quiet-NaN payload, so that fold order is
    /// observable.
    const OTHER_NAN_BITS: u64 = 0x7FF8_0000_0000_00AB;

    /// Issue #551: folds one ungrouped group whose members are given as
    /// raw bit patterns, in that order, and returns `(min, max)` as raw
    /// bit patterns. Bits in, bits out: a NaN answer's payload is the
    /// thing under test, and `f64` equality cannot see it.
    fn extrema_bits(members: &[u64]) -> (u64, u64) {
        let labels: Vec<String> = (0..members.len()).map(|i| i.to_string()).collect();
        let vector: Vec<InstantSample> = members
            .iter()
            .zip(labels.iter())
            .map(|(bits, l)| sample(&[("s", l.as_str())], f64::from_bits(*bits)))
            .collect();
        let mut annos = Annotations::new();
        let min = aggregate(AggOp::Min, &vector, None, None, zero_pos(), &mut annos).unwrap();
        let max = aggregate(AggOp::Max, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(min.len(), 1, "min produced no group");
        assert_eq!(max.len(), 1, "max produced no group");
        (min[0].v.to_bits(), max[0].v.to_bits())
    }

    /// Issue #551 criterion 1. A group with no non-NaN member answers the
    /// NaN its members carried, for both extrema, at one member and at
    /// three. Before the fix the accumulator's seed leaked out instead:
    /// `-Inf` for `max`, `+Inf` for `min`. The group of ONE is the
    /// narrowest witness — a single silent series with a NaN sample is
    /// enough, and it is far more reachable than three simultaneous NaNs.
    ///
    /// The answer is the LAST NaN member in fold order (ascending
    /// fingerprint), which is the pin's rule too: it replaces a NaN
    /// accumulator with every later member (engine.go:3812-3828 at
    /// 40af9c2). Both two-payload orders are asserted, so the rule is
    /// pinned rather than inferred from a single-payload fixture.
    ///
    /// The `assert_ne!` against the stale marker names the failure mode
    /// an `is_nan()` assertion cannot see: the fold has no notion of a
    /// reserved payload, so a stale marker reaching it would come out as
    /// the group's answer. Nothing lets one reach it today — the lookback
    /// selection excludes it first — and this assertion is what would
    /// notice if that stopped being true.
    #[test]
    fn min_and_max_of_a_group_with_no_non_nan_member_answer_their_nan_bits() {
        for (label, members, want) in [
            ("one member", vec![MEMBER_NAN_BITS], MEMBER_NAN_BITS),
            ("three members", vec![MEMBER_NAN_BITS; 3], MEMBER_NAN_BITS),
            (
                "two payloads, the fixture's last",
                vec![OTHER_NAN_BITS, MEMBER_NAN_BITS],
                MEMBER_NAN_BITS,
            ),
            (
                "two payloads, the other last",
                vec![MEMBER_NAN_BITS, OTHER_NAN_BITS],
                OTHER_NAN_BITS,
            ),
        ] {
            let (min, max) = extrema_bits(&members);
            assert_eq!(
                min, want,
                "Min / {label}: answered {min:#018X}, the members carried {want:#018X}"
            );
            assert_eq!(
                max, want,
                "Max / {label}: answered {max:#018X}, the members carried {want:#018X}"
            );
            assert_ne!(
                min,
                pulsus_model::STALE_NAN_BITS,
                "Min / {label}: answered the reserved stale marker"
            );
            assert_ne!(
                max,
                pulsus_model::STALE_NAN_BITS,
                "Max / {label}: answered the reserved stale marker"
            );
        }
    }

    /// Issue #551 criterion 2. Exactly one non-NaN member among NaNs is
    /// the answer for BOTH extrema — the fix must not swallow the
    /// ordinary case. A NaN member never displaces a number, because the
    /// replacement rule's first half (`acc.min > s.v`) is false against a
    /// NaN and its second half (`acc.min.is_nan()`) is false once a
    /// number is in place.
    #[test]
    fn min_and_max_of_a_group_with_one_non_nan_member_answer_that_member() {
        let (min, max) = extrema_bits(&[MEMBER_NAN_BITS, 3.0f64.to_bits(), MEMBER_NAN_BITS]);
        assert_eq!(min, 3.0f64.to_bits(), "Min: answered {min:#018X}");
        assert_eq!(max, 3.0f64.to_bits(), "Max: answered {max:#018X}");
    }

    /// Issue #551 criterion 3. An infinity is a MEMBER, not an unset
    /// accumulator. This is the case the old seeds made unreadable: an
    /// answer of `-Inf` meant either "the group's largest member is
    /// `-Inf`" or "nothing replaced the seed", and the two were the same
    /// bits. The infinity-first orders are the discriminating ones —
    /// with `NaN` last, a rule that replaces on "not finite" rather than
    /// on "is NaN" throws the real member away again.
    #[test]
    fn min_and_max_of_a_group_whose_only_non_nan_member_is_an_infinity_answer_it() {
        for (label, members, want) in [
            (
                "-Inf first",
                vec![f64::NEG_INFINITY.to_bits(), MEMBER_NAN_BITS],
                f64::NEG_INFINITY.to_bits(),
            ),
            (
                "+Inf first",
                vec![f64::INFINITY.to_bits(), MEMBER_NAN_BITS],
                f64::INFINITY.to_bits(),
            ),
            (
                "-Inf last",
                vec![MEMBER_NAN_BITS, f64::NEG_INFINITY.to_bits()],
                f64::NEG_INFINITY.to_bits(),
            ),
        ] {
            let (min, max) = extrema_bits(&members);
            assert_eq!(min, want, "Min / {label}: answered {min:#018X}");
            assert_eq!(max, want, "Max / {label}: answered {max:#018X}");
        }
    }

    /// Issue #551 criterion 4. `-0.0` and `+0.0` compare equal, so the
    /// replacement rule decides which one's bits the group answers with:
    /// strict `<`/`>` never replaces on a tie, so the FIRST member's bits
    /// survive. That is the pin's rule (engine.go:3812-3828 at 40af9c2,
    /// `group.floatValue < f` / `>`). Loosening the comparison to
    /// `<=`/`>=` reddens this test and no other.
    ///
    /// What this test does NOT do is distinguish the explicit
    /// comparisons from `f64::min`/`f64::max`. Measured: substituting
    /// those methods, with the `NaN` seeds kept, leaves all four
    /// issue-#551 tests green, this one included. The explicit form is
    /// kept on their documented contract — for inputs that compare
    /// equal, either may be returned — not on any difference a test in
    /// this tree can see.
    #[test]
    fn min_and_max_of_a_signed_zero_tie_keep_the_first_members_bits() {
        for (label, members, want) in [
            (
                "-0.0 first",
                vec![(-0.0f64).to_bits(), 0.0f64.to_bits()],
                (-0.0f64).to_bits(),
            ),
            (
                "+0.0 first",
                vec![0.0f64.to_bits(), (-0.0f64).to_bits()],
                0.0f64.to_bits(),
            ),
        ] {
            let (min, max) = extrema_bits(&members);
            assert_eq!(min, want, "Min / {label}: answered {min:#018X}");
            assert_eq!(max, want, "Max / {label}: answered {max:#018X}");
        }
    }

    /// `topk`/`bottomk` skip a histogram member + info (`aggregationK`'s
    /// `TOPK`/`BOTTOMK` cases) rather than sorting on the fabricated
    /// `v: 0.0`.
    #[test]
    fn topk_skips_a_histogram_member_and_infos() {
        let vector = vec![
            sample(&[("s", "1")], 5.0),
            hist_sample(&[("s", "2")], exp_hist(1.0, 1.0, vec![1.0])),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(
            AggOp::Topk,
            &vector,
            None,
            Some(2.0),
            zero_pos(),
            &mut annos,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].v, 5.0);
        assert_eq!(
            annos.as_strings("", 0, 0).1,
            vec![messages::histogram_ignored_in_aggregation_info("topk")]
        );
    }

    /// `count_values` over a histogram sample stamps its `String()`
    /// rendering as the value label (`engine.go:4188`).
    #[test]
    fn count_values_over_a_histogram_sample_stamps_its_display_string() {
        let vector = vec![hist_sample(
            &[("s", "1")],
            exp_hist(4.0, 5.0, vec![1.0, 2.0, 1.0]),
        )];
        let out = count_values(&vector, "v", None);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].labels.get("v"),
            Some("{count:4, sum:5, (0.5,1]:1, (1,2]:2, (2,4]:1}")
        );
    }

    /// ADVERSARIAL (codex round-1 [high], end-to-end through `sum()`):
    /// the fold's BUCKET-level Kahan compensation recovers `+1.0`
    /// contributions plain accumulation loses above 2^53 — the output
    /// bucket (and count/sum/zero_count) is `2^53 + 2`, provably not the
    /// plain-add plateau `2^53`.
    #[test]
    fn sum_aggregation_bucket_compensation_recovers_lost_low_order_adds() {
        const BIG: f64 = 9007199254740992.0; // 2^53
        const BIG_PLUS_2: f64 = 9007199254740994.0;
        let mk = |label: &str, bucket: f64| {
            let mut histogram = exp_hist(bucket, bucket, vec![bucket]);
            histogram.zero_threshold = 0.001;
            histogram.zero_count = bucket;
            hist_sample(&[("s", label)], histogram)
        };
        let vector = vec![mk("1", BIG), mk("2", 1.0), mk("3", 1.0)];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Sum, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(out.len(), 1);
        let histogram = out[0].h.as_ref().unwrap();
        assert_eq!(histogram.positive_buckets, vec![BIG_PLUS_2]);
        assert_ne!(
            histogram.positive_buckets,
            vec![BIG],
            "plain bucket accumulation would plateau at 2^53"
        );
        assert_eq!(histogram.zero_count, BIG_PLUS_2);
        assert_eq!(histogram.count, BIG_PLUS_2);
        assert_eq!(histogram.sum, BIG_PLUS_2);
        assert!(annos.is_empty());
    }

    /// ADVERSARIAL through `avg()` (direct mean): the flushed compensated
    /// mean is `(2^53 + 2) / 3` computed as `(2^53)/3 + 2/3` via the
    /// pin's `Div(count)` + `Add(kahanC.Div(count))` arithmetic — a plain
    /// fold would yield exactly `2^53 / 3`.
    #[test]
    fn avg_aggregation_bucket_compensation_survives_the_mean_division() {
        const BIG: f64 = 9007199254740992.0;
        let vector = vec![
            hist_sample(&[("s", "1")], exp_hist(BIG, BIG, vec![BIG])),
            hist_sample(&[("s", "2")], exp_hist(1.0, 1.0, vec![1.0])),
            hist_sample(&[("s", "3")], exp_hist(1.0, 1.0, vec![1.0])),
        ];
        let mut annos = Annotations::new();
        let out = aggregate(AggOp::Avg, &vector, None, None, zero_pos(), &mut annos).unwrap();
        assert_eq!(out.len(), 1);
        let histogram = out[0].h.as_ref().unwrap();
        // The pin's exact arithmetic: value/3 + comp/3 (both compensations
        // are exactly 2.0 here since the two +1.0s were lost whole).
        let expected = BIG / 3.0 + 2.0 / 3.0;
        assert_eq!(histogram.positive_buckets, vec![expected]);
        assert_ne!(
            histogram.positive_buckets,
            vec![BIG / 3.0],
            "compensation must do work"
        );
        assert_eq!(histogram.count, expected);
    }

    #[test]
    fn sum_with_no_grouping_reduces_to_one_series() {
        let vector = vec![sample(&[("job", "a")], 1.0), sample(&[("job", "b")], 2.0)];
        let out = aggregate(
            AggOp::Sum,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].v, 3.0);
        assert!(out[0].labels.is_empty());
    }

    #[test]
    fn sum_by_groups_and_sums_per_group() {
        let vector = vec![
            sample(&[("job", "a"), ("inst", "1")], 1.0),
            sample(&[("job", "a"), ("inst", "2")], 2.0),
            sample(&[("job", "b"), ("inst", "1")], 5.0),
        ];
        let group_by = grouping(false, &["job"]);
        let out = aggregate(
            AggOp::Sum,
            &vector,
            Some(&group_by),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].labels.get("job"), Some("a"));
        assert_eq!(out[0].v, 3.0);
        assert_eq!(out[1].labels.get("job"), Some("b"));
        assert_eq!(out[1].v, 5.0);
    }

    #[test]
    fn sum_uses_kahan_summation_on_an_ordering_a_naive_sum_gets_wrong() {
        let vector = vec![
            sample(&[("s", "1")], 1e100),
            sample(&[("s", "2")], 1.0),
            sample(&[("s", "3")], -1e100),
        ];
        let out = aggregate(
            AggOp::Sum,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].v, 1.0);
    }

    #[test]
    fn without_excludes_the_named_labels_from_the_group_key() {
        let vector = vec![
            sample(&[("job", "a"), ("inst", "1")], 1.0),
            sample(&[("job", "a"), ("inst", "2")], 2.0),
        ];
        let without = grouping(true, &["inst"]);
        let out = aggregate(
            AggOp::Sum,
            &vector,
            Some(&without),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].v, 3.0);
    }

    #[test]
    fn avg_divides_by_group_member_count() {
        let vector = vec![sample(&[("job", "a")], 2.0), sample(&[("job", "a")], 4.0)];
        let out = aggregate(
            AggOp::Avg,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].v, 3.0);
    }

    #[test]
    fn min_and_max() {
        let vector = vec![
            sample(&[("job", "a")], 5.0),
            sample(&[("job", "a")], 1.0),
            sample(&[("job", "a")], 3.0),
        ];
        assert_eq!(
            aggregate(
                AggOp::Min,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            1.0
        );
        assert_eq!(
            aggregate(
                AggOp::Max,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            5.0
        );
    }

    #[test]
    fn count_counts_group_members() {
        let vector = vec![
            sample(&[("job", "a")], 1.0),
            sample(&[("job", "a")], 1.0),
            sample(&[("job", "b")], 1.0),
        ];
        let group_by = grouping(false, &["job"]);
        let out = aggregate(
            AggOp::Count,
            &vector,
            Some(&group_by),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].v, 2.0);
        assert_eq!(out[1].v, 1.0);
    }

    #[test]
    fn group_always_yields_one() {
        let vector = vec![sample(&[("job", "a")], 42.0)];
        let out = aggregate(
            AggOp::Group,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].v, 1.0);
    }

    #[test]
    fn topk_keeps_the_largest_k_values_per_group() {
        let vector = vec![
            sample(&[("s", "1")], 5.0),
            sample(&[("s", "2")], 1.0),
            sample(&[("s", "3")], 3.0),
        ];
        let out = aggregate(
            AggOp::Topk,
            &vector,
            None,
            Some(2.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].v, 5.0);
        assert_eq!(out[1].v, 3.0);
    }

    #[test]
    fn bottomk_keeps_the_smallest_k_values_per_group() {
        let vector = vec![
            sample(&[("s", "1")], 5.0),
            sample(&[("s", "2")], 1.0),
            sample(&[("s", "3")], 3.0),
        ];
        let out = aggregate(
            AggOp::Bottomk,
            &vector,
            None,
            Some(2.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].v, 1.0);
        assert_eq!(out[1].v, 3.0);
    }

    #[test]
    fn topk_retains_full_original_labels_not_the_grouping_key() {
        let vector = vec![sample(&[("job", "a"), ("inst", "1")], 5.0)];
        let out = aggregate(
            AggOp::Topk,
            &vector,
            None,
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].labels.get("inst"), Some("1"));
    }

    // --- issue #37: `__name__` keep/drop rule ---

    #[test]
    fn sum_drops_metric_name() {
        let vector = vec![sample(&[("job", "a")], 1.0), sample(&[("job", "b")], 2.0)];
        let out = aggregate(
            AggOp::Sum,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out[0].metric_name, None);
    }

    #[test]
    fn avg_min_max_count_group_stddev_stdvar_all_drop_metric_name() {
        let vector = vec![sample(&[("job", "a")], 1.0)];
        for op in [
            AggOp::Avg,
            AggOp::Min,
            AggOp::Max,
            AggOp::Count,
            AggOp::Group,
            AggOp::Stddev,
            AggOp::Stdvar,
        ] {
            let out =
                aggregate(op, &vector, None, None, zero_pos(), &mut Annotations::new()).unwrap();
            assert_eq!(out[0].metric_name, None, "{op:?} must drop __name__");
        }
    }

    /// `topk`/`bottomk` select existing series verbatim — they never
    /// compute a new value, so `__name__` is kept (captured/verified:
    /// `topk(1, up)`, see PROVENANCE.md).
    #[test]
    fn topk_and_bottomk_keep_metric_name() {
        let vector = vec![sample(&[("s", "1")], 5.0), sample(&[("s", "2")], 1.0)];
        let topk = aggregate(
            AggOp::Topk,
            &vector,
            None,
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(topk[0].metric_name.as_deref(), Some("test_metric"));
        let bottomk = aggregate(
            AggOp::Bottomk,
            &vector,
            None,
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(bottomk[0].metric_name.as_deref(), Some("test_metric"));
    }

    #[test]
    fn topk_without_a_k_parameter_is_bad_matching() {
        let vector = vec![sample(&[("s", "1")], 1.0)];
        let err = aggregate(
            AggOp::Topk,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap_err();
        assert!(matches!(err, PromqlError::BadMatching { .. }));
    }

    #[test]
    fn topk_by_groups_independently() {
        let vector = vec![
            sample(&[("job", "a")], 1.0),
            sample(&[("job", "a")], 2.0),
            sample(&[("job", "b")], 9.0),
        ];
        let group_by = grouping(false, &["job"]);
        let out = aggregate(
            AggOp::Topk,
            &vector,
            Some(&group_by),
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        let vals: Vec<f64> = out.iter().map(|s| s.v).collect();
        assert!(vals.contains(&2.0));
        assert!(vals.contains(&9.0));
    }

    #[test]
    fn an_empty_vector_aggregates_to_an_empty_result() {
        assert!(
            aggregate(
                AggOp::Sum,
                &[],
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()
            .is_empty()
        );
    }

    // --- issue #69 (M6-06): stddev/stdvar (Welford, population) ---

    fn named_sample(name: Option<&str>, labels: &[(&str, &str)], value: f64) -> InstantSample {
        InstantSample {
            labels: Labels::new(labels.iter().map(|(k, v)| (k.to_string(), v.to_string()))),
            metric_name: name.map(str::to_string),
            drop_name: false,
            t_ms: 0,
            v: value,
            h: None,
        }
    }

    /// `aggregators.test:799-830` (histogram row excluded, #22): the
    /// `{1, 2}` group — stdvar 0.25, stddev 0.5, EXACT.
    #[test]
    fn stddev_and_stdvar_of_one_and_two_are_exactly_half_and_quarter() {
        let vector = vec![
            sample(&[("label", "a")], 1.0),
            sample(&[("label", "b")], 2.0),
        ];
        assert_eq!(
            aggregate(
                AggOp::Stdvar,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.25
        );
        assert_eq!(
            aggregate(
                AggOp::Stddev,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.5
        );
    }

    /// A single finite sample has population variance exactly 0
    /// (`aggregators.test:820-830`'s per-label rows).
    #[test]
    fn stddev_and_stdvar_of_a_single_finite_sample_are_exactly_zero() {
        let vector = vec![sample(&[("label", "a")], 42.5)];
        assert_eq!(
            aggregate(
                AggOp::Stdvar,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.0
        );
        assert_eq!(
            aggregate(
                AggOp::Stddev,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.0
        );
    }

    /// `aggregators.test:960-967`: a single `Inf` sample is `NaN` (the
    /// Welford recurrence's `m2 += Inf · (Inf − Inf)` edge), NOT 0 — this
    /// is exactly why the recurrence must run for the first sample too.
    #[test]
    fn stddev_and_stdvar_of_a_single_inf_sample_are_nan() {
        for value in [f64::INFINITY, f64::NEG_INFINITY] {
            let vector = vec![sample(&[("label", "a")], value)];
            assert!(
                aggregate(
                    AggOp::Stdvar,
                    &vector,
                    None,
                    None,
                    zero_pos(),
                    &mut Annotations::new()
                )
                .unwrap()[0]
                    .v
                    .is_nan()
            );
            assert!(
                aggregate(
                    AggOp::Stddev,
                    &vector,
                    None,
                    None,
                    zero_pos(),
                    &mut Annotations::new()
                )
                .unwrap()[0]
                    .v
                    .is_nan()
            );
        }
    }

    /// `aggregators.test:903-910`: a single `NaN` sample is `NaN`.
    #[test]
    fn stddev_and_stdvar_of_a_single_nan_sample_are_nan() {
        let vector = vec![sample(&[("label", "a")], f64::NAN)];
        assert!(
            aggregate(
                AggOp::Stdvar,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v
                .is_nan()
        );
        assert!(
            aggregate(
                AggOp::Stddev,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v
                .is_nan()
        );
    }

    /// All-equal values yield EXACTLY `0.0` (every `delta` after the first is
    /// exactly 0 — no accumulated rounding), matching upstream's own
    /// Welford choice.
    #[test]
    fn stddev_and_stdvar_of_all_equal_values_are_exactly_zero() {
        let vector: Vec<InstantSample> = (0..5)
            .map(|i| sample(&[("s", &i.to_string())], 0.1 + 0.2))
            .collect();
        assert_eq!(
            aggregate(
                AggOp::Stdvar,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.0
        );
        assert_eq!(
            aggregate(
                AggOp::Stddev,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v,
            0.0
        );
    }

    /// `aggregators.test:857-900`: a NaN member poisons only ITS group —
    /// ungrouped → `{} NaN`; `by (label)` → 0, 0, NaN.
    #[test]
    fn stddev_by_isolates_a_nan_member_to_its_own_group() {
        let vector = vec![
            sample(&[("label", "a")], 1.0),
            sample(&[("label", "b")], 2.0),
            sample(&[("label", "c")], f64::NAN),
        ];
        assert!(
            aggregate(
                AggOp::Stddev,
                &vector,
                None,
                None,
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()[0]
                .v
                .is_nan()
        );
        let group_by = grouping(false, &["label"]);
        let out = aggregate(
            AggOp::Stddev,
            &vector,
            Some(&group_by),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 3);
        assert_eq!(out[0].v, 0.0);
        assert_eq!(out[1].v, 0.0);
        assert!(out[2].v.is_nan());
    }

    // --- issue #69 (M6-06): metric-name channel in the group key ---

    /// `by (__name__)` discriminates metric names via virtual-name
    /// injection (plan v2 Δ1; `name_label_dropping.test:79,107`): two
    /// metrics with identical non-name labels form TWO groups, each
    /// output preserving its name.
    #[test]
    fn sum_by_dunder_name_discriminates_and_preserves_metric_names() {
        let vector = vec![
            named_sample(Some("metric_a"), &[("env", "1")], 10.0),
            named_sample(Some("metric_b"), &[("env", "1")], 32.0),
        ];
        let group_by = grouping(false, &["__name__"]);
        let out = aggregate(
            AggOp::Sum,
            &vector,
            Some(&group_by),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2, "two names, two groups: {out:?}");
        assert_eq!(out[0].metric_name.as_deref(), Some("metric_a"));
        assert_eq!(out[0].v, 10.0);
        assert_eq!(out[1].metric_name.as_deref(), Some("metric_b"));
        assert_eq!(out[1].v, 32.0);
        assert!(out.iter().all(|s| s.labels.is_empty()));
    }

    /// These inputs are genuinely nameless (`metric_name: None,
    /// drop_name: false`), not name-DROPPED (e.g. `rate(…)` output, which
    /// retains `metric_name` with `drop_name: true` under the delayed-name-
    /// removal model). Two genuinely-nameless series with distinct
    /// non-name labels group under one absent-`__name__` key and merge
    /// into a single anonymous group here, matching upstream: with no
    /// retained name there is no `DropName` collision at cleanup
    /// (`name_label_dropping.test:107-112`). The name-DROPPED case (e.g.
    /// `sum by (__name__) (rate(...))` over distinct metrics) is a
    /// different input shape and is pinned separately as the upstream
    /// duplicate-labelset error — see
    /// `sum_by_dunder_name_over_rate_of_distinct_names_is_the_duplicate_labelset_error`
    /// in `eval/mod.rs`.
    #[test]
    fn sum_by_dunder_name_over_genuinely_nameless_inputs_merges_like_upstream() {
        let vector = vec![
            named_sample(None, &[("env", "1")], 0.2),
            named_sample(None, &[("env", "2")], 0.2),
        ];
        let group_by = grouping(false, &["__name__"]);
        let out = aggregate(
            AggOp::Sum,
            &vector,
            Some(&group_by),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].metric_name, None);
        assert_eq!(out[0].v, 0.4);
    }

    /// Regression pin: `without (…)` ALWAYS drops the name (upstream
    /// deletes `__name__` unconditionally in its without branch), even
    /// `without (job)` with distinct metric names — one merged group.
    #[test]
    fn sum_without_always_drops_the_metric_name_channel() {
        let vector = vec![
            named_sample(Some("metric_a"), &[("job", "a")], 1.0),
            named_sample(Some("metric_b"), &[("job", "b")], 2.0),
        ];
        let without = grouping(true, &["job"]);
        let out = aggregate(
            AggOp::Sum,
            &vector,
            Some(&without),
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].metric_name, None);
        assert_eq!(out[0].v, 3.0);
    }

    /// `topk by (__name__)` groups per name but still emits members
    /// verbatim (selection, never computation).
    #[test]
    fn topk_by_dunder_name_groups_per_name_and_stays_verbatim() {
        let vector = vec![
            named_sample(Some("metric_a"), &[("i", "1")], 1.0),
            named_sample(Some("metric_a"), &[("i", "2")], 9.0),
            named_sample(Some("metric_b"), &[("i", "1")], 5.0),
        ];
        let group_by = grouping(false, &["__name__"]);
        let out = aggregate(
            AggOp::Topk,
            &vector,
            Some(&group_by),
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2);
        let vals: Vec<(Option<&str>, f64)> = out
            .iter()
            .map(|s| (s.metric_name.as_deref(), s.v))
            .collect();
        assert!(vals.contains(&(Some("metric_a"), 9.0)));
        assert!(vals.contains(&(Some("metric_b"), 5.0)));
    }

    // --- issue #69 (M6-06): count_values ---

    /// `aggregators.test:447-451` (histogram rows excluded): counts per
    /// formatted value, injects the value label, drops `__name__`.
    #[test]
    fn count_values_counts_per_formatted_value_and_drops_the_name() {
        let vector = vec![
            sample(&[("i", "0")], 6.0),
            sample(&[("i", "1")], 6.0),
            sample(&[("i", "2")], 7.0),
        ];
        let out = count_values(&vector, "version", None);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].labels.get("version"), Some("6"));
        assert_eq!(out[0].v, 2.0);
        assert_eq!(out[1].labels.get("version"), Some("7"));
        assert_eq!(out[1].v, 1.0);
        assert!(out.iter().all(|s| s.metric_name.is_none()));
    }

    /// `aggregators.test:467-479` ("Overwrite label with output. Don't do
    /// this."): a destination label already in the group key is
    /// OVERWRITTEN, merging groups that shared a value across distinct
    /// original destinations.
    #[test]
    fn count_values_overwrites_an_existing_group_key_label() {
        // job=api/app both carry value 6 → one merged {job="6"} group.
        let vector = vec![
            sample(&[("job", "api"), ("g", "p")], 6.0),
            sample(&[("job", "app"), ("g", "p")], 6.0),
            sample(&[("job", "app"), ("g", "c")], 7.0),
        ];
        let group_by = grouping(false, &["job", "g"]);
        let out = count_values(&vector, "job", Some(&group_by));
        assert_eq!(out.len(), 2, "{out:?}");
        let six = out
            .iter()
            .find(|s| s.labels.get("job") == Some("6"))
            .unwrap();
        assert_eq!(six.labels.get("g"), Some("p"));
        assert_eq!(six.v, 2.0);
        let seven = out
            .iter()
            .find(|s| s.labels.get("job") == Some("7"))
            .unwrap();
        assert_eq!(seven.labels.get("g"), Some("c"));
        assert_eq!(seven.v, 1.0);
    }

    /// Plan v2 Δ1/Δ4: `count_values("__name__", v)` writes the
    /// metric-name CHANNEL — never a `Labels` entry — and the output
    /// still evaluates downstream (a further `count` over it).
    #[test]
    fn count_values_of_dunder_name_writes_the_metric_name_channel() {
        let vector = vec![
            sample(&[("i", "0")], 6.0),
            sample(&[("i", "1")], 6.0),
            sample(&[("i", "2")], 7.0),
        ];
        let out = count_values(&vector, "__name__", None);
        assert_eq!(out.len(), 2);
        assert!(
            out.iter().all(|s| s.labels.get("__name__").is_none()),
            "__name__ must never appear as a Labels entry: {out:?}"
        );
        let six = out
            .iter()
            .find(|s| s.metric_name.as_deref() == Some("6"))
            .unwrap();
        assert_eq!(six.v, 2.0);
        let seven = out
            .iter()
            .find(|s| s.metric_name.as_deref() == Some("7"))
            .unwrap();
        assert_eq!(seven.v, 1.0);
        // Downstream evaluation: count(count_values("__name__", v)) — the
        // synthesized names group away again without tripping anything.
        let downstream = aggregate(
            AggOp::Count,
            &out,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(downstream.len(), 1);
        assert_eq!(downstream[0].v, 2.0);
    }

    /// Collision golden on the name channel: a `by (__name__)`-injected
    /// name is overwritten by the formatted value, merging two distinct
    /// input metrics that share a value.
    #[test]
    fn count_values_of_dunder_name_overwrites_a_by_name_group_name() {
        let vector = vec![
            named_sample(Some("metric_a"), &[], 6.0),
            named_sample(Some("metric_b"), &[], 6.0),
        ];
        let group_by = grouping(false, &["__name__"]);
        let out = count_values(&vector, "__name__", Some(&group_by));
        assert_eq!(out.len(), 1, "shared value 6 merges both names: {out:?}");
        assert_eq!(out[0].metric_name.as_deref(), Some("6"));
        assert_eq!(out[0].v, 2.0);
    }

    /// `format_count_values_value` goldens — Go
    /// `strconv.FormatFloat(f, 'f', -1, 64)` parity for the
    /// formatting-safe classes plus the special-cased non-finite
    /// spellings (plan v2 Δ4 / AC5).
    #[test]
    fn count_values_formatting_matches_go_format_float() {
        for (value, want) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (6.0, "6"),
            (0.5, "0.5"),
            (-2.25, "-2.25"),
            // 'f' never switches to scientific notation, and neither does
            // Rust's Display.
            (1e21, "1000000000000000000000"),
            (1e-7, "0.0000001"),
            (f64::INFINITY, "+Inf"),
            (f64::NEG_INFINITY, "-Inf"),
            (f64::NAN, "NaN"),
        ] {
            assert_eq!(format_count_values_value(value), want, "value {value}");
        }
    }

    // --- issue #69 (M6-06): quantile ---

    /// `aggregators.test:487-556` (φ = 0.8/0.2 over the two/three/uneven/
    /// NaN-sample groups; NaN sorts smallest, interpolation through a NaN
    /// neighbour is NaN).
    #[test]
    fn quantile_matches_the_oracle_groups() {
        let data = |test: &str, vals: &[f64]| -> Vec<InstantSample> {
            vals.iter()
                .enumerate()
                .map(|(i, v)| sample(&[("test", test), ("point", &i.to_string())], *v))
                .collect()
        };
        let mut vector = data("two", &[0.0, 1.0]);
        vector.extend(data("three", &[0.0, 1.0, 2.0]));
        vector.extend(data("uneven", &[0.0, 1.0, 4.0]));
        vector.extend(data("nan", &[0.0, 1.0, f64::NAN]));
        let without = grouping(true, &["point"]);

        let by_test = |out: &[InstantSample], test: &str| -> f64 {
            out.iter()
                .find(|s| s.labels.get("test") == Some(test))
                .unwrap()
                .v
        };
        let p80 = aggregate(
            AggOp::Quantile,
            &vector,
            Some(&without),
            Some(0.8),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert!((by_test(&p80, "two") - 0.8).abs() < 1e-12);
        assert!((by_test(&p80, "three") - 1.6).abs() < 1e-12);
        assert!((by_test(&p80, "uneven") - 2.8).abs() < 1e-12);
        // NaN is the smallest sample: rank 1.6 interpolates 0..1 → 0.6.
        assert!((by_test(&p80, "nan") - 0.6).abs() < 1e-12);
        assert!(p80.iter().all(|s| s.metric_name.is_none()));

        let p20 = aggregate(
            AggOp::Quantile,
            &vector,
            Some(&without),
            Some(0.2),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert!((by_test(&p20, "two") - 0.2).abs() < 1e-12);
        assert!((by_test(&p20, "three") - 0.4).abs() < 1e-12);
        assert!((by_test(&p20, "uneven") - 0.4).abs() < 1e-12);
        // rank 0.4 interpolates NaN..0 → NaN.
        assert!(by_test(&p20, "nan").is_nan());
    }

    /// Out-of-range/NaN φ clamps per upstream `quantile()` (the #67
    /// convention): φ < 0 → -Inf, φ > 1 → +Inf, φ = NaN → NaN — never an
    /// error.
    #[test]
    fn quantile_phi_out_of_range_clamps_and_never_errors() {
        let vector = vec![sample(&[("s", "1")], 1.0), sample(&[("s", "2")], 2.0)];
        let low = aggregate(
            AggOp::Quantile,
            &vector,
            None,
            Some(-0.5),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(low[0].v, f64::NEG_INFINITY);
        let high = aggregate(
            AggOp::Quantile,
            &vector,
            None,
            Some(1.5),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(high[0].v, f64::INFINITY);
        let nan = aggregate(
            AggOp::Quantile,
            &vector,
            None,
            Some(f64::NAN),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert!(nan[0].v.is_nan());
    }

    #[test]
    fn quantile_by_dunder_name_preserves_the_group_name() {
        let vector = vec![
            named_sample(Some("metric_a"), &[("i", "1")], 1.0),
            named_sample(Some("metric_a"), &[("i", "2")], 3.0),
        ];
        let group_by = grouping(false, &["__name__"]);
        let out = aggregate(
            AggOp::Quantile,
            &vector,
            Some(&group_by),
            Some(0.5),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].metric_name.as_deref(), Some("metric_a"));
        assert_eq!(out[0].v, 2.0);
    }

    #[test]
    fn quantile_without_a_parameter_is_bad_matching() {
        let vector = vec![sample(&[("s", "1")], 1.0)];
        let err = aggregate(
            AggOp::Quantile,
            &vector,
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap_err();
        assert!(matches!(err, PromqlError::BadMatching { .. }));
    }

    // --- issue #69 (M6-06): limitk (hash/order-independent invariants) ---

    fn six_series() -> Vec<InstantSample> {
        (0..6)
            .map(|i| {
                let group = if i < 2 { "production" } else { "canary" };
                sample(&[("instance", &i.to_string()), ("group", group)], i as f64)
            })
            .collect()
    }

    /// `count(limitk(k, v)) == min(k, N)` per group, in input order (the
    /// vendored `limit.test:17-45` methodology, minus its `and`-based
    /// subset assertion — subset is asserted structurally below).
    #[test]
    fn limitk_count_is_min_of_k_and_group_size() {
        let vector = six_series();
        for (limit, want) in [(1.0, 1), (2.0, 2), (5.0, 5), (6.0, 6), (100.0, 6)] {
            let out = aggregate(
                AggOp::LimitK,
                &vector,
                None,
                Some(limit),
                zero_pos(),
                &mut Annotations::new(),
            )
            .unwrap();
            assert_eq!(out.len(), want, "k={limit}");
        }
        let group_by = grouping(false, &["group"]);
        // production has 2 members, canary 4: min(3,2)+min(3,4) = 5.
        let out = aggregate(
            AggOp::LimitK,
            &vector,
            Some(&group_by),
            Some(3.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 5);
    }

    /// Subset + verbatim: every selected series IS one of the inputs,
    /// byte-identical (`__name__` kept — selection never computes).
    #[test]
    fn limitk_selects_a_verbatim_subset_of_the_input() {
        let vector = six_series();
        let out = aggregate(
            AggOp::LimitK,
            &vector,
            None,
            Some(3.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 3);
        for sample in &out {
            assert!(
                vector.contains(sample),
                "not a verbatim input member: {sample:?}"
            );
            assert_eq!(sample.metric_name.as_deref(), Some("test_metric"));
        }
    }

    /// The inherited topk k-guard (plan v2 Δ4, deliberately pinned for
    /// the corpus-unpinned cases): `k < 1` and ±Inf yield empty;
    /// fractional k truncates. NaN is NOT here — it errors (below).
    #[test]
    fn limitk_parameter_boundaries_follow_the_topk_guard() {
        let vector = six_series();
        for limit in [0.0, -1.0, 0.9, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                aggregate(
                    AggOp::LimitK,
                    &vector,
                    None,
                    Some(limit),
                    zero_pos(),
                    &mut Annotations::new()
                )
                .unwrap()
                .is_empty(),
                "k={limit} must select nothing"
            );
        }
        let out = aggregate(
            AggOp::LimitK,
            &vector,
            None,
            Some(2.9),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(out.len(), 2, "fractional k truncates");
    }

    /// `aggregators.test:425-426`: a NaN k is a query error with
    /// upstream's exact message — even over an empty selection.
    #[test]
    fn limitk_nan_parameter_is_a_query_error() {
        for vector in [six_series(), Vec::new()] {
            let err = aggregate(
                AggOp::LimitK,
                &vector,
                None,
                Some(f64::NAN),
                zero_pos(),
                &mut Annotations::new(),
            )
            .unwrap_err();
            match err {
                PromqlError::InvalidParameter { ref detail } => {
                    assert_eq!(detail, "Parameter value is NaN")
                }
                other => panic!("expected InvalidParameter, got {other:?}"),
            }
            assert!(err.to_string().contains("Parameter value is NaN"));
        }
    }

    #[test]
    fn limitk_without_a_parameter_is_bad_matching() {
        let err = aggregate(
            AggOp::LimitK,
            &six_series(),
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap_err();
        assert!(matches!(err, PromqlError::BadMatching { .. }));
    }

    /// Cross-step stability: the same identities select the same subset
    /// regardless of sample timestamps/values (selection is identity-
    /// keyed input-order truncation, nothing else).
    #[test]
    fn limitk_selection_is_stable_across_steps() {
        let vector = six_series();
        let later: Vec<InstantSample> = vector
            .iter()
            .map(|s| InstantSample {
                t_ms: s.t_ms + 60_000,
                v: s.v + 100.0,
                ..s.clone()
            })
            .collect();
        let first: Vec<Labels> = aggregate(
            AggOp::LimitK,
            &vector,
            None,
            Some(3.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap()
        .into_iter()
        .map(|s| s.labels)
        .collect();
        let second: Vec<Labels> = aggregate(
            AggOp::LimitK,
            &later,
            None,
            Some(3.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap()
        .into_iter()
        .map(|s| s.labels)
        .collect();
        assert_eq!(first, second);
    }

    // --- issue #69 (M6-06): limit_ratio ---

    /// Boundary sets (plan v2 Δ2, upstream-faithful): `r = 0` → empty;
    /// `r = -1` → ALL (offset ≥ 0 always — the only GUARANTEED-all
    /// boundary); out-of-range r caps to ±1.
    #[test]
    fn limit_ratio_boundaries() {
        let vector = six_series();
        assert!(
            aggregate(
                AggOp::LimitRatio,
                &vector,
                None,
                Some(0.0),
                zero_pos(),
                &mut Annotations::new()
            )
            .unwrap()
            .is_empty()
        );
        let all = aggregate(
            AggOp::LimitRatio,
            &vector,
            None,
            Some(-1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(all, vector, "r = -1 selects everything, verbatim");
        // Caps: 1.1 → 1.0 and -1.1 → -1.0 (cap warn annotation deferred
        // to M6-08).
        let capped_pos = aggregate(
            AggOp::LimitRatio,
            &vector,
            None,
            Some(1.1),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        let at_one = aggregate(
            AggOp::LimitRatio,
            &vector,
            None,
            Some(1.0),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(capped_pos, at_one);
        let capped_neg = aggregate(
            AggOp::LimitRatio,
            &vector,
            None,
            Some(-1.1),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap();
        assert_eq!(capped_neg, vector);
    }

    /// `aggregators.test:428-429`: a NaN r is a query error with
    /// upstream's exact message — even over an empty selection.
    #[test]
    fn limit_ratio_nan_parameter_is_a_query_error() {
        for vector in [six_series(), Vec::new()] {
            let err = aggregate(
                AggOp::LimitRatio,
                &vector,
                None,
                Some(f64::NAN),
                zero_pos(),
                &mut Annotations::new(),
            )
            .unwrap_err();
            match err {
                PromqlError::InvalidParameter { ref detail } => {
                    assert_eq!(detail, "Ratio value is NaN")
                }
                other => panic!("expected InvalidParameter, got {other:?}"),
            }
            assert!(err.to_string().contains("Ratio value is NaN"));
        }
    }

    #[test]
    fn limit_ratio_without_a_parameter_is_bad_matching() {
        let err = aggregate(
            AggOp::LimitRatio,
            &six_series(),
            None,
            None,
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap_err();
        assert!(matches!(err, PromqlError::BadMatching { .. }));
    }

    /// Complement partition (`limit.test:127-158`'s `or`/`and` cases,
    /// asserted structurally without set ops): for any r ∈ (0, 1),
    /// `limit_ratio(r, v)` and `limit_ratio(-(1-r), v)` are disjoint and
    /// their union is the whole input — true for ANY fixed offset, which
    /// is exactly why this invariant (not the specific subset) is the
    /// gated surface.
    #[test]
    fn limit_ratio_complements_partition_the_input() {
        let vector = six_series();
        for ratio in [0.2, 0.5, 0.8] {
            let selected = aggregate(
                AggOp::LimitRatio,
                &vector,
                None,
                Some(ratio),
                zero_pos(),
                &mut Annotations::new(),
            )
            .unwrap();
            let complement = aggregate(
                AggOp::LimitRatio,
                &vector,
                None,
                Some(-(1.0 - ratio)),
                zero_pos(),
                &mut Annotations::new(),
            )
            .unwrap();
            assert_eq!(
                selected.len() + complement.len(),
                vector.len(),
                "r={ratio}: union must be everything"
            );
            for sample in &selected {
                assert!(
                    !complement.contains(sample),
                    "r={ratio}: {sample:?} in both sides — not disjoint"
                );
            }
            // Union == input (both sides preserve input order, so a merge
            // check suffices).
            let mut union: Vec<&InstantSample> = selected.iter().chain(&complement).collect();
            union.sort_by(|a, b| a.labels.cmp(&b.labels));
            let mut want: Vec<&InstantSample> = vector.iter().collect();
            want.sort_by(|a, b| a.labels.cmp(&b.labels));
            assert_eq!(union, want, "r={ratio}");
        }
    }

    /// Cross-step stability: offsets hash the series identity only —
    /// timestamps/values never change the selection.
    #[test]
    fn limit_ratio_selection_is_stable_across_steps() {
        let vector = six_series();
        let later: Vec<InstantSample> = vector
            .iter()
            .map(|s| InstantSample {
                t_ms: s.t_ms + 60_000,
                v: s.v + 100.0,
                ..s.clone()
            })
            .collect();
        let first: Vec<Labels> = aggregate(
            AggOp::LimitRatio,
            &vector,
            None,
            Some(0.5),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap()
        .into_iter()
        .map(|s| s.labels)
        .collect();
        let second: Vec<Labels> = aggregate(
            AggOp::LimitRatio,
            &later,
            None,
            Some(0.5),
            zero_pos(),
            &mut Annotations::new(),
        )
        .unwrap()
        .into_iter()
        .map(|s| s.labels)
        .collect();
        assert_eq!(first, second);
    }

    /// The Δ2 boundary golden: `u64::MAX as f64` rounds to 2^64, so a
    /// top-band hash yields an offset of exactly `1.0` — which
    /// `ratio_includes(1.0, ·)` EXCLUDES (`offset < r` is strict),
    /// reproducing upstream's `AddRatioSample` non-guarantee at r = 1.0.
    #[test]
    fn offset_can_round_to_one_and_is_excluded_at_ratio_one() {
        assert_eq!(offset_from_hash(u64::MAX), 1.0);
        assert!(!ratio_includes(1.0, 1.0));
        // …while r = -1.0 includes every representable offset, 1.0
        // included: offset >= 1.0 + (-1.0) = 0.0 always holds.
        assert!(ratio_includes(-1.0, 0.0));
        assert!(ratio_includes(-1.0, 1.0));
        assert_eq!(offset_from_hash(0), 0.0);
        assert!(!ratio_includes(0.0, 0.0));
    }

    /// The offset hashes the FULL identity — `__name__` included at its
    /// lexical position — so two series differing only by metric name get
    /// independent offsets.
    #[test]
    fn series_offset_depends_on_the_metric_name_channel() {
        let first = named_sample(Some("metric_a"), &[("job", "x")], 1.0);
        let second = named_sample(Some("metric_b"), &[("job", "x")], 1.0);
        assert_ne!(series_offset(&first), series_offset(&second));
        // And is a pure function of identity.
        assert_eq!(series_offset(&first), series_offset(&first.clone()));
        let offset = series_offset(&first);
        assert!((0.0..=1.0).contains(&offset));
    }
}
