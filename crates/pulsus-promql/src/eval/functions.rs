//! Range-vector functions (`rate`/`irate`/`increase`/`delta`),
//! `*_over_time` aggregations, and `histogram_quantile` — ported from
//! Prometheus v3.13's `promql/functions.go` (`extrapolatedRate`,
//! `instantValue`) and `promql/quantile.go` (`bucketQuantile`), not
//! re-derived.

use crate::error::PromqlError;
use crate::math::{KahanSum, kahan_inc};
use crate::plan::{OverTimeFn, OverTimeParamFn, RangeFn};
use crate::value::Sample;

use super::window;

/// `rate`/`increase`/`delta` + `irate`'s shared entry point. `samples` must
/// already be windowed to the step's range-vector window (left-open
/// right-closed, with any stale-NaN-marked sample already excluded by the
/// caller — [`crate::eval`]'s windowing helper) and sorted ascending.
/// `range_start_ms`/`range_end_ms` are the *nominal* window edges (`t −
/// offset − range`, `t − offset`) used only for the extrapolation distance
/// calculation, not for filtering (filtering already happened).
///
/// `start_ts` (issue #155) is the optional per-sample start-timestamp
/// side-channel, aligned 1:1 with `samples` (`0` = unset). The evaluator
/// only ever passes `Some` for `rate`/`irate`/`increase` (the
/// `engine.go:2243-2246` four-function gate — `delta` always gets
/// `None`); each consumer branches ONCE on the `Option`, with the `None`
/// arm the pre-change instruction sequence verbatim (the issue-#39 ULP
/// rule: no float-op reordering).
pub fn eval_range_fn(
    func: RangeFn,
    samples: &[Sample],
    range_ms: i64,
    range_start_ms: i64,
    range_end_ms: i64,
    start_ts: Option<&[i64]>,
) -> Option<f64> {
    match func {
        RangeFn::Irate => eval_irate(samples, start_ts),
        RangeFn::Rate => eval_extrapolated(
            samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            true,
            true,
            start_ts,
        ),
        RangeFn::Increase => eval_extrapolated(
            samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            true,
            false,
            start_ts,
        ),
        RangeFn::Delta => eval_extrapolated(
            samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            false,
            false,
            start_ts,
        ),
    }
}

/// `isStartTimestampReset` (`promql/functions.go:703-733`, v3.13.0
/// `40af9c2`), ported arm-for-arm: whether the current sample's start
/// timestamp marks a counter reset relative to the previous sample.
///
/// - `curr_st == 0` (unset) or `curr_st > curr_t` (clearly invalid) →
///   no reset (`:704-708`);
/// - `curr_st < prev_t` → no reset (`:710-712`);
/// - `curr_st > prev_t` → reset (`:714-716`);
/// - `curr_st == prev_t` (the OTel delta-vs-cumulative-with-unknown-start
///   disambiguation, `:718-732`): a previous start timestamp greater than
///   the previous sample timestamp is invalid — treated as unknown to
///   avoid a spurious reset (`:728-730`); otherwise a reset iff
///   `prev_st != 0` (`:732` — a KNOWN previous start means this is a
///   delta datapoint).
pub(super) fn is_start_timestamp_reset(
    prev_st: i64,
    prev_t: i64,
    curr_st: i64,
    curr_t: i64,
) -> bool {
    if curr_st == 0 || curr_st > curr_t {
        return false;
    }
    if curr_st < prev_t {
        return false;
    }
    if curr_st > prev_t {
        return true;
    }
    if prev_st > prev_t {
        return false;
    }
    prev_st != 0
}

/// `irate` — Prometheus's `instantValue(vals, samples, isRate=true)`: uses
/// only the last two samples, no extrapolation. A drop between them is
/// treated as a counter reset (the result is simply the last value, not
/// `last - previous`).
///
/// Issue #39 audit: re-verified operation-for-operation against
/// `promql/functions.go` (v3.13.0, lines 829-834, 836-840, 874-880) —
/// `sampledInterval := ss[1].T - ss[0].T` (a single `i64` subtraction,
/// matching `interval_ms` here), the reset-vs-diff branch (`ss[1].F -
/// ss[0].F`, matching `last.v - prev.v`), and a single final division
/// `resultSample.F /= float64(sampledInterval) / 1000` (matching `result /=
/// interval_ms as f64 / 1000.0`) — already bit-exact, unlike
/// `eval_extrapolated` below; no change needed here.
///
/// Issue #155: with a `Some` start-timestamp channel, the reset condition
/// becomes `ss[1].F < ss[0].F || isStartTimestampReset(ss[0].ST, ss[0].T,
/// ss[1].ST, ss[1].T)` (`functions.go:837` at the pin); `None` keeps the
/// value comparison alone (the pre-change path — upstream's ST fields are
/// zero-valued when the engine option is off, and `is_start_timestamp_
/// reset` with `curr_st == 0` is always false).
///
/// Issue #18 part 3: without a start-timestamp channel this is
/// [`window::summarize_last_two`] then [`window::finish_irate`], the same
/// operations; the `Some` arm keeps its sample loop.
fn eval_irate(samples: &[Sample], start_ts: Option<&[i64]>) -> Option<f64> {
    let Some(st) = start_ts else {
        return window::summarize_last_two(samples).and_then(|w| window::finish_irate(&w));
    };
    if samples.len() < 2 {
        return None;
    }
    let last = &samples[samples.len() - 1];
    let prev = &samples[samples.len() - 2];
    let interval_ms = last.t_ms - prev.t_ms;
    if interval_ms == 0 {
        return None;
    }
    let is_reset = last.v < prev.v
        || is_start_timestamp_reset(
            st[samples.len() - 2],
            prev.t_ms,
            st[samples.len() - 1],
            last.t_ms,
        );
    let mut result = if is_reset { last.v } else { last.v - prev.v };
    result /= interval_ms as f64 / 1000.0;
    Some(result)
}

/// `rate`/`increase`/`delta` — Prometheus's `extrapolatedRate`
/// (`promql/functions.go`, v3.13.0, lines 471-591), ported
/// operation-for-operation, not just formula-for-formula (issue #39: a
/// prior version of this port computed the right *values* via a
/// differently-*ordered* sequence of floating-point operations, which
/// silently produced 1-2 ULP-divergent results from real Prometheus on
/// real inputs — see the two numbered notes below for the two spots that
/// actually mattered).
///
/// Requires at least 2 samples in the window (the extrapolation heuristic
/// needs at least one interval to average).
///
/// Issue #18 part 3: the window is summarized ([`window::summarize_counter`]
/// for a counter, its ends alone for `delta`) and finished by
/// [`window::finish_extrapolated`], which carries the two numbered notes.
fn eval_extrapolated(
    samples: &[Sample],
    range_ms: i64,
    range_start_ms: i64,
    range_end_ms: i64,
    is_counter: bool,
    is_rate: bool,
    start_ts: Option<&[i64]>,
) -> Option<f64> {
    let summary = match start_ts {
        // Lines 519-524: counter-reset correction. Go's loop walks
        // `samples.Floats[1:]` (never comparing the very first sample
        // against anything), pairing each element with its immediate
        // predecessor. [`window::summarize_counter`] starts its
        // `last_value` at `0.0` and loops over every sample (including the
        // first), which is equivalent for a counter — the first comparison
        // (`first.v < 0.0`) can never fire for a genuine non-negative
        // counter reading — and records each addend in order. `delta`
        // reads no corrections, so none are built for it.
        None if is_counter => window::summarize_counter(samples),
        None => window::summarize_ends(samples),
        // Issue #155: one branch per WINDOW on the ST channel. This arm
        // mirrors the pin's `:521` condition `currPoint.F < prevPoint.F ||
        // (i+1 < len(startTimestamps) &&
        // isStartTimestampReset(startTimestamps[i], prevPoint.T,
        // startTimestamps[i+1], currPoint.T))`, recording the same addends
        // in the same order.
        Some(st) => {
            let mut summary = window::summarize_ends(samples);
            if let Some(summary) = summary.as_mut().filter(|_| is_counter) {
                for i in 1..samples.len() {
                    let prev = &samples[i - 1];
                    let curr = &samples[i];
                    if curr.v < prev.v
                        || (i < st.len()
                            && is_start_timestamp_reset(st[i - 1], prev.t_ms, st[i], curr.t_ms))
                    {
                        summary.corrections.push(prev.v);
                    }
                }
            }
            summary
        }
    }?;
    // Line 510 onward — `resultFloat = last - first`, each correction
    // added in order, then the duration and factor arithmetic — is
    // [`window::finish_extrapolated`], operation for operation.
    window::finish_extrapolated(
        &summary,
        range_ms,
        range_start_ms,
        range_end_ms,
        is_counter,
        is_rate,
    )
}

/// `avg/min/max/sum/count_over_time`. `None` for an empty window (series
/// absent at this step) — never a wrong `0`/`NaN` standing in for absence.
///
/// `sum_over_time` uses [`KahanSum`] (upstream `funcSumOverTime`,
/// `promql/functions.go` v3.13.0: `sum, c := 0., 0.; for _, f := range
/// s.Floats { sum, c = kahansum.Inc(f.F, sum, c) }; return sum + c` — seeds
/// at `0.0` and Kahan-adds *every* sample, exactly what [`KahanSum::new`]
/// + [`KahanSum::add`]-per-sample + [`KahanSum::value`] does).
///
/// `avg_over_time` (issue #39 audit finding) is **not** `sum_over_time /
/// count` — upstream's `funcAvgOverTime` uses a materially different
/// accumulation (see that function's own doc comment below) that this
/// port now replicates operation-for-operation instead of reusing
/// [`KahanSum`] the same way `sum_over_time` does.
///
/// `min`/`max_over_time` (issue #39) are now bit-faithful, including
/// `NaN`/signed-zero tie-breaking — see [`eval_extremum_over_time`], ported
/// from upstream's `compareOverTime` (`promql/functions.go` v3.13.0,
/// lines 1467-1494). `count_over_time` is a plain length and carries no
/// ULP or `NaN` risk at all.
pub fn eval_over_time(func: OverTimeFn, samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    match func {
        OverTimeFn::Count => Some(samples.len() as f64),
        OverTimeFn::Sum => {
            let mut total = KahanSum::new();
            for s in samples {
                total.add(s.v);
            }
            Some(total.value())
        }
        OverTimeFn::Avg => Some(eval_avg_over_time(samples)),
        OverTimeFn::Min => Some(eval_extremum_over_time(samples, WhichExtremum::Min)),
        OverTimeFn::Max => Some(eval_extremum_over_time(samples, WhichExtremum::Max)),
        // Issue #67 (M6-04) — the rest of the parameterless range-window
        // surface, each ported from `promql/functions.go` v3.13.0.
        OverTimeFn::Stddev => Some(eval_stdvar_over_time(samples).sqrt()),
        OverTimeFn::Stdvar => Some(eval_stdvar_over_time(samples)),
        // `funcLastOverTime`/`funcFirstOverTime`: the positional
        // last/first float sample's value (`el.Floats[len-1]` /
        // `el.Floats[0]` — floats-only here, #22 owns native histograms).
        OverTimeFn::Last => samples.last().map(|s| s.v),
        OverTimeFn::First => samples.first().map(|s| s.v),
        // `funcPresentOverTime`: `1` for any series with a sample in the
        // window (the empty case already returned `None` above).
        OverTimeFn::Present => Some(1.0),
        OverTimeFn::Idelta => eval_idelta(samples),
        OverTimeFn::Resets => Some(eval_resets(samples)),
        OverTimeFn::Changes => Some(eval_changes(samples)),
        OverTimeFn::Deriv => eval_deriv(samples),
        OverTimeFn::Mad => Some(eval_mad_over_time(samples)),
        OverTimeFn::TsOfMin => Some(eval_ts_of_extremum(samples, TsExtremum::Min)),
        OverTimeFn::TsOfMax => Some(eval_ts_of_extremum(samples, TsExtremum::Max)),
        // `funcTsOfFirstOverTime`/`funcTsOfLastOverTime`: positional.
        OverTimeFn::TsOfFirst => samples.first().map(|s| s.t_ms as f64 / 1000.0),
        OverTimeFn::TsOfLast => samples.last().map(|s| s.t_ms as f64 / 1000.0),
    }
}

/// The parameterized range-window functions (issue #67, M6-04):
/// `quantile_over_time(φ, m[r])`, `predict_linear(m[r], t)`,
/// `double_exponential_smoothing(m[r], sf, tf)`. `args` carries the
/// already-evaluated scalar parameter(s) in registry order (the planner
/// guarantees the count; re-checked structurally — a descriptive error,
/// never a panic). `eval_t_ms` is the evaluation step time —
/// `predict_linear`'s intercept timestamp (upstream `enh.Ts`; the #67
/// adjudication pins step time, NOT the offset-adjusted window edge —
/// the offset golden is M6-08's obligation).
///
/// Only `DoubleExpSmoothing` can error ([`PromqlError::InvalidParameter`]
/// on an out-of-range factor — upstream panics there); `Quantile`'s
/// out-of-range φ yields `±Inf`/`NaN` per upstream `quantile`, never an
/// error. The evaluator only calls this for a series with ≥ 1 windowed
/// sample (upstream's engine-level invocation guard — see
/// [`eval_double_exponential_smoothing`]'s validation-ordering rule), so
/// the empty-`samples` paths here are defensive totality, not reachable
/// through `evaluate`.
pub fn eval_over_time_param(
    func: OverTimeParamFn,
    samples: &[Sample],
    args: &[f64],
    eval_t_ms: i64,
) -> Result<Option<f64>, PromqlError> {
    match (func, args) {
        // `funcQuantileOverTime` (v3.13.0): an empty window yields no
        // sample *before* φ is even ranged-checked; otherwise the shared
        // `quantile` interpolation (out-of-range φ included — a warn
        // annotation upstream, never an error).
        (OverTimeParamFn::Quantile, &[phi]) => {
            if samples.is_empty() {
                return Ok(None);
            }
            let mut values: Vec<f64> = samples.iter().map(|s| s.v).collect();
            Ok(Some(quantile_of(phi, &mut values)))
        }
        // `funcPredictLinear` (v3.13.0): `slope*duration + intercept`,
        // regression intercept at `enh.Ts`; `< 2` samples yields nothing.
        (OverTimeParamFn::PredictLinear, &[duration_s]) => {
            if samples.len() < 2 {
                return Ok(None);
            }
            let (slope, intercept) = linear_regression(samples, eval_t_ms);
            Ok(Some(slope * duration_s + intercept))
        }
        (OverTimeParamFn::DoubleExpSmoothing, &[sf, tf]) => {
            eval_double_exponential_smoothing(samples, sf, tf)
        }
        (func, _) => Err(PromqlError::Unsupported {
            construct: format!(
                "{func:?} with {} scalar argument(s) — plan() guarantees the per-function \
                 count; this plan was not built by plan()",
                args.len()
            ),
        }),
    }
}

/// Simple linear regression — ported operation-for-operation from
/// `promql/functions.go` v3.13.0's `linearRegression(samples,
/// interceptTime)`: **plain uncompensated `+=` accumulation** for
/// `sumX/sumY/sumXY/sumX2` (the #67 review round-1 finding + adjudication:
/// upstream does NOT Kahan-compensate here, and compensating would itself
/// be a divergence — the #39 lesson is "match the reference's arithmetic",
/// not "improve" it), plus the `constY` short-circuit: a constant series
/// returns `(0, y)` before any division, or `(NaN, NaN)` when the constant
/// is `±Inf`. `seconds` is `(t_ms - intercept_time_ms) / 1e3`, exactly
/// upstream's `float64(sample.T-interceptTime) / 1e3`.
///
/// Callers guarantee `samples.len() >= 2` (`deriv`/`predict_linear` both
/// return `None` below that); `samples[0]` indexing is therefore safe, and
/// kept total anyway via the non-empty debug assert.
fn linear_regression(samples: &[Sample], intercept_time_ms: i64) -> (f64, f64) {
    debug_assert!(samples.len() >= 2, "callers check < 2 samples first");
    let init_y = samples[0].v;
    let mut const_y = true;
    let mut count = 0.0_f64;
    let mut sum_x = 0.0_f64;
    let mut sum_y = 0.0_f64;
    let mut sum_xy = 0.0_f64;
    let mut sum_x2 = 0.0_f64;
    for (i, sample) in samples.iter().enumerate() {
        if const_y && i > 0 && sample.v != init_y {
            const_y = false;
        }
        count += 1.0;
        let seconds = (sample.t_ms - intercept_time_ms) as f64 / 1e3;
        sum_x += seconds;
        sum_y += sample.v;
        sum_xy += seconds * sample.v;
        sum_x2 += seconds * seconds;
    }
    if const_y {
        if init_y.is_infinite() {
            return (f64::NAN, f64::NAN);
        }
        return (0.0, init_y);
    }
    let cov_xy = sum_xy - sum_x * sum_y / count;
    let var_x = sum_x2 - sum_x * sum_x / count;
    let slope = cov_xy / var_x;
    let intercept = sum_y / count - slope * sum_x / count;
    (slope, intercept)
}

/// `deriv` — `funcDeriv` (v3.13.0): the regression slope with the
/// intercept timestamp anchored at the window's **first sample**
/// (`samples.Floats[0].T` — upstream's own comment: an arbitrary
/// timestamp near the values, avoiding float accuracy issues). `< 2`
/// samples yields nothing.
fn eval_deriv(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let (slope, _) = linear_regression(samples, samples[0].t_ms);
    Some(slope)
}

/// `idelta` — upstream's shared `instantValue(vals, samples, isRate=false)`
/// rule set, mirroring [`eval_irate`] (v3.13.0 lines 829-880): `< 2`
/// samples → no sample, **equal last-two timestamps → no sample** (the
/// zero-interval drop applies to both rate and non-rate modes — #67 review
/// round-1 Δ2), otherwise the last two floats' plain difference (no
/// counter-reset branch and no per-second division in non-rate mode).
fn eval_idelta(samples: &[Sample]) -> Option<f64> {
    window::summarize_last_two(samples).and_then(|w| window::finish_idelta(&w))
}

/// `resets` — `funcResets` (v3.13.0, floats-only path): counts strict
/// drops (`cur < prev`) between consecutive samples. IEEE `<` makes any
/// NaN-adjacent pair a non-reset (both `NaN < x` and `x < NaN` are false).
fn eval_resets(samples: &[Sample]) -> f64 {
    window::summarize_steps(samples).map_or(0.0, |w| f64::from(w.resets))
}

/// `changes` — `funcChanges` (v3.13.0, floats-only path): counts
/// consecutive pairs where `cur != prev`, except the both-NaN pair
/// (upstream's explicit `!(IsNaN(cur) && IsNaN(prev))`) — a one-sided NaN
/// transition (`0 → NaN`, `NaN → 0`) still counts.
fn eval_changes(samples: &[Sample]) -> f64 {
    window::summarize_steps(samples).map_or(0.0, |w| f64::from(w.changes))
}

/// `stdvar_over_time` (`stddev_over_time` = its square root) —
/// `funcStdvarOverTime`/`funcStddevOverTime` (v3.13.0): Welford's online
/// recurrence with **Kahan-compensated** mean and aux accumulators
/// (`kahanSumInc` on both, exactly upstream — the #67 adjudication keeps
/// this function family's own Kahan convention; only `linearRegression`
/// is plain). Callers guarantee non-empty (the shared `eval_over_time`
/// empty check).
fn eval_stdvar_over_time(samples: &[Sample]) -> f64 {
    let mut count = 0.0_f64;
    let mut mean = 0.0_f64;
    let mut c_mean = 0.0_f64;
    let mut aux = 0.0_f64;
    let mut c_aux = 0.0_f64;
    for sample in samples {
        count += 1.0;
        let delta = sample.v - (mean + c_mean);
        let (new_mean, new_c_mean) = kahan_inc(delta / count, mean, c_mean);
        mean = new_mean;
        c_mean = new_c_mean;
        let (new_aux, new_c_aux) = kahan_inc(delta * (sample.v - (mean + c_mean)), aux, c_aux);
        aux = new_aux;
        c_aux = new_c_aux;
    }
    (aux + c_aux) / count
}

/// `mad_over_time` — `funcMadOverTime` (v3.13.0): the median of absolute
/// deviations from the median, both medians via the shared [`quantile_of`]
/// interpolation at φ = 0.5.
fn eval_mad_over_time(samples: &[Sample]) -> f64 {
    let mut values: Vec<f64> = samples.iter().map(|s| s.v).collect();
    let median = quantile_of(0.5, &mut values);
    let mut deviations: Vec<f64> = samples.iter().map(|s| (s.v - median).abs()).collect();
    quantile_of(0.5, &mut deviations)
}

/// Which extremum [`eval_ts_of_extremum`] tracks (an enum, not a boolean
/// parameter, per house style).
#[derive(Debug, Clone, Copy)]
enum TsExtremum {
    Min,
    Max,
}

/// `ts_of_min/max_over_time` — `funcTsOfMinOverTime`/`funcTsOfMaxOverTime`
/// (v3.13.0), comparison rules pinned per the #67 review round-1 Δ4:
/// strict `<`/`>` keeps the **first** occurrence of an equal finite
/// extremum; the `|| IsNaN(extremum)` disjunct **replaces a leading NaN**
/// with the first non-NaN sample (and keeps replacing while the tracked
/// extremum is NaN), so an **all-NaN window selects the last sample**.
/// Result is the selected sample's timestamp in seconds. Callers
/// guarantee non-empty.
fn eval_ts_of_extremum(samples: &[Sample], which: TsExtremum) -> f64 {
    debug_assert!(!samples.is_empty(), "caller already checked non-empty");
    let mut extremum = samples[0].v;
    let mut ts_ms = samples[0].t_ms;
    for sample in samples {
        let better = match which {
            TsExtremum::Min => sample.v < extremum,
            TsExtremum::Max => sample.v > extremum,
        };
        if better || extremum.is_nan() {
            extremum = sample.v;
            ts_ms = sample.t_ms;
        }
    }
    ts_ms as f64 / 1000.0
}

/// What a quantile asked for at `phi` answers where `phi` is not one:
/// `-Inf` below 0, `+Inf` above 1, NaN for NaN; `None` from 0 to 1. The one
/// place that holds the bounds. The routines that compute a quantile ask it,
/// each keeping its own answer for no input, before or after.
pub(crate) fn answer_outside_quantiles(phi: f64) -> Option<f64> {
    if phi.is_nan() {
        Some(f64::NAN)
    } else if phi < 0.0 {
        Some(f64::NEG_INFINITY)
    } else if phi > 1.0 {
        Some(f64::INFINITY)
    } else {
        None
    }
}

/// Whether `phi` is a quantile. A query with any other is answered with a
/// warning, and the database is never asked for one.
pub fn valid_quantile(phi: f64) -> bool {
    answer_outside_quantiles(phi).is_none()
}

/// The scalar quantile over raw values — ported from `promql/quantile.go`
/// v3.13.0's `quantile(q, values)`: NaN/out-of-range φ **clamps, never
/// errors** (`NaN → NaN`, `φ < 0 → -Inf`, `φ > 1 → +Inf` — the same rule
/// [`histogram_quantile`] above already applies, #67 plan v2 Δ5), then
/// sorts and linearly interpolates between the two straddling ranks.
/// Sorting places NaN values **first** (upstream's `vectorByValueHeap.Less`
/// returns true whenever the left value is NaN), materialized here as a
/// total order so `sort_by`'s contract holds: NaN < non-NaN, NaN == NaN.
/// Sorts `values` in place. Shared by `quantile_over_time`,
/// `mad_over_time`, and (issue #69, M6-06) the `quantile` aggregation
/// operator — upstream's own `quantile()` is likewise the single shared
/// implementation for all three.
pub(crate) fn quantile_of(phi: f64, values: &mut [f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    if let Some(answer) = answer_outside_quantiles(phi) {
        return answer;
    }
    values.sort_by(|left, right| match (left.is_nan(), right.is_nan()) {
        (true, true) => std::cmp::Ordering::Equal,
        (true, false) => std::cmp::Ordering::Less,
        (false, true) => std::cmp::Ordering::Greater,
        // Total by construction: both sides are non-NaN here.
        (false, false) => left.partial_cmp(right).unwrap_or(std::cmp::Ordering::Equal),
    });

    let count = values.len() as f64;
    let rank = phi * (count - 1.0);
    let lower_index = rank.floor().max(0.0);
    let upper_index = (lower_index + 1.0).min(count - 1.0);
    let weight = rank - rank.floor();
    values[lower_index as usize] * (1.0 - weight) + values[upper_index as usize] * weight
}

/// `double_exponential_smoothing` — `funcDoubleExponentialSmoothing`
/// (v3.13.0, experimental): Holt's linear-trend smoothing. Factor
/// validation mirrors upstream's `sf <= 0 || sf >= 1` panics (here a
/// [`PromqlError::InvalidParameter`] query error naming the parameter and
/// bounds — the #67 adjudication).
///
/// **Validation-ordering rule** (#67 code review finding 2, pinned
/// empirically against prom/prometheus:v3.13.0): *within an invocation*,
/// validation runs **before** the `< 2` samples check, exactly like
/// upstream — a one-sample window with a bad factor is an error, not an
/// empty result — but the **engine only invokes a matrix function for a
/// series with ≥ 1 point in the window** (the `PlanExpr::OverTimeParam`
/// arm's empty-window skip, mirroring engine.go's
/// `len(ss.Floats)+len(ss.Histograms) > 0` guard), so a selector matching
/// nothing (or only empty windows) succeeds with an empty result even
/// when the factors are invalid. A NaN factor passes both comparisons
/// (IEEE: `NaN <= 0` and `NaN >= 1` are both false), exactly as
/// upstream's Go comparisons do — no extra NaN rejection is added.
fn eval_double_exponential_smoothing(
    samples: &[Sample],
    sf: f64,
    tf: f64,
) -> Result<Option<f64>, PromqlError> {
    if sf <= 0.0 || sf >= 1.0 {
        return Err(PromqlError::InvalidParameter {
            detail: format!("invalid smoothing factor: expected 0 < sf < 1, got {sf}"),
        });
    }
    if tf <= 0.0 || tf >= 1.0 {
        return Err(PromqlError::InvalidParameter {
            detail: format!("invalid trend factor: expected 0 < tf < 1, got {tf}"),
        });
    }
    if samples.len() < 2 {
        return Ok(None);
    }

    let mut s0 = 0.0_f64;
    let mut s1 = samples[0].v;
    let mut trend = samples[1].v - samples[0].v;
    for (i, sample) in samples.iter().enumerate().skip(1) {
        // Scale the raw value against the smoothing factor.
        let from_sample = sf * sample.v;
        // Scale the last smoothed value with the trend at this point.
        trend = calc_trend_value(i - 1, tf, s0, s1, trend);
        let from_smoothed = (1.0 - sf) * (s1 + trend);
        s0 = s1;
        s1 = from_sample + from_smoothed;
    }
    Ok(Some(s1))
}

/// `calcTrendValue` (v3.13.0): the trend recurrence
/// `tf*(s1-s0) + (1-tf)*trend`, with the seed `trend` passed through
/// unchanged on the first iteration (`i == 0`).
fn calc_trend_value(i: usize, tf: f64, s0: f64, s1: f64, trend: f64) -> f64 {
    if i == 0 {
        return trend;
    }
    let from_change = tf * (s1 - s0);
    let from_trend = (1.0 - tf) * trend;
    from_change + from_trend
}

/// Which extremum [`eval_extremum_over_time`] tracks (an enum, not a
/// boolean parameter, per house style).
#[derive(Debug, Clone, Copy)]
enum WhichExtremum {
    Min,
    Max,
}

/// `min_over_time`/`max_over_time` float path — upstream `compareOverTime`
/// (`promql/functions.go` v3.13.0, lines 1467-1494) ported
/// operation-for-operation: seed with the first sample, then for every
/// sample replace when `(cur </> extremum) || extremum.is_nan()`.
/// Strict `</>` makes `-0 == +0` a non-replacement, so the first sample
/// wins on a signed-zero tie; the `is_nan()` disjunct keeps replacing while
/// the accumulator is NaN, so a leading NaN is overwritten by the first
/// non-NaN sample and an all-NaN window returns NaN. Structurally the same
/// comparison shape as [`eval_ts_of_extremum`] below. Callers guarantee
/// non-empty.
fn eval_extremum_over_time(samples: &[Sample], which: WhichExtremum) -> f64 {
    debug_assert!(!samples.is_empty(), "caller already checked non-empty");
    window::summarize_extremum(samples).map_or(f64::NAN, |w| match which {
        WhichExtremum::Min => w.min,
        WhichExtremum::Max => w.max,
    })
}

/// `avg_over_time` — upstream's `funcAvgOverTime` float path
/// (`promql/functions.go` v3.13.0, lines 1267-1297), ported
/// operation-for-operation (issue #39 audit finding: this is *not*
/// `sum_over_time(...) / count(...)`, and the original port here computed
/// it that way — a genuinely different accumulation, not just a
/// differently-rounded path to the same formula):
///
/// - `sum` is **seeded with the first sample's raw value directly** — no
///   Kahan compensation is applied to it — and only the *second* sample
///   onward is folded in via [`kahan_inc`]. Contrast `sum_over_time`
///   (above), which seeds at `0.0` and Kahan-adds *every* sample including
///   the first.
/// - The final combination is `sum/count + kahanC/count` — **two**
///   separate divisions, then added — never `(sum + kahanC) / count`.
/// - If the running sum ever overflows to `±Inf`, upstream falls back to
///   an *incremental mean* recurrence (`mean`/`kahanC` updated per-sample
///   via `q := (count-1)/count`) for the remainder of the series. Ported
///   here too for full fidelity even though no fixture/corpus value in
///   this codebase currently reaches it (avg_over_time's inputs are all
///   well within `f64` range) — this function must not go quietly wrong
///   the day one does.
fn eval_avg_over_time(samples: &[Sample]) -> f64 {
    debug_assert!(!samples.is_empty(), "caller already checked non-empty");
    let mut sum = samples[0].v;
    let mut mean = 0.0_f64;
    let mut kahan_c = 0.0_f64;
    let mut incremental_mean = false;
    let mut count = 1.0_f64;

    for (i, sample) in samples[1..].iter().enumerate() {
        count = (i + 2) as f64;
        if !incremental_mean {
            let (new_sum, new_c) = kahan_inc(sample.v, sum, kahan_c);
            if !new_sum.is_infinite() {
                sum = new_sum;
                kahan_c = new_c;
                continue;
            }
            // Switch to the incremental-mean recurrence, seeded from the
            // (pre-overflow) running sum's own mean so far.
            incremental_mean = true;
            mean = sum / (count - 1.0);
            kahan_c /= count - 1.0;
        }
        let prior_weight = (count - 1.0) / count;
        let (new_mean, new_c) = kahan_inc(
            sample.v / count,
            prior_weight * mean,
            prior_weight * kahan_c,
        );
        mean = new_mean;
        kahan_c = new_c;
    }

    if incremental_mean {
        mean + kahan_c
    } else {
        sum / count + kahan_c / count
    }
}

/// One classic-histogram bucket: `(le, cumulative_count)`. Grouping (by
/// every label except `le`) happens in [`crate::eval`]; this function
/// receives exactly one group's buckets.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    pub le: f64,
    pub count: f64,
}

/// `smallDeltaTolerance` (`quantile.go:45`) — the relative-delta threshold
/// below which a difference between successive cumulative bucket counts is
/// treated as a floating-point artifact (silently equalized, never
/// reported as forced monotonicity).
const SMALL_DELTA_TOLERANCE: f64 = 1e-12;

/// The smallest positive normal f64 — upstream `almost.minNormal`
/// (`util/almost/almost.go:22`, `math.Float64frombits(0x0010000000000000)`).
const MIN_NORMAL: f64 = f64::MIN_POSITIVE;

/// Upstream `almost.Equal` (`util/almost/almost.go`, pinned `40af9c2`),
/// ported for [`ensure_monotonic_and_ignore_small_deltas`]'s tolerance
/// check. The stale-NaN/NaN special cases are ported for fidelity even
/// though cumulative bucket counts are never NaN in practice.
fn almost_equal(left: f64, right: f64, epsilon: f64) -> bool {
    let a_stale = left.to_bits() == pulsus_model::STALE_NAN_BITS;
    let b_stale = right.to_bits() == pulsus_model::STALE_NAN_BITS;
    if a_stale || b_stale {
        return a_stale && b_stale;
    }
    if left.is_nan() && right.is_nan() {
        return true;
    }
    if left == right {
        return true;
    }
    let abs_sum = left.abs() + right.abs();
    let diff = (left - right).abs();
    if left == 0.0 || right == 0.0 || abs_sum < MIN_NORMAL {
        return diff < epsilon * MIN_NORMAL;
    }
    diff / abs_sum.min(f64::MAX) < epsilon
}

/// `ensureMonotonicAndIgnoreSmallDeltas`'s non-`fixedPrecision` returns
/// (M7-A5b-i #124 review finding 2a): the forced-monotonicity flag plus
/// the bucket-bound/diff detail `NewHistogramQuantileForcedMonotonicityInfo`
/// renders (`histogramQuantileForcedMonotonicityErr.Error()`,
/// `annotations.go:333-341`). `min_bucket`/`max_bucket` start at
/// `+Inf`/`-Inf` (upstream's zero-value-via-`math.Inf` convention,
/// `quantile.go:678-679`) and only move when a genuine decrease is
/// clamped; meaningless (and never rendered) when `forced` is `false`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MonotonicityReport {
    pub forced: bool,
    pub min_bucket: f64,
    pub max_bucket: f64,
    pub max_diff: f64,
}

impl MonotonicityReport {
    /// The "nothing forced" report every early-return path before
    /// `ensure_monotonic_and_ignore_small_deltas` runs uses (upstream:
    /// the zero value of `forcedMonotonic, minBucket, maxBucket, maxDiff`
    /// at those same early returns, `quantile.go:107-146`).
    const NONE: Self = Self {
        forced: false,
        min_bucket: 0.0,
        max_bucket: 0.0,
        max_diff: 0.0,
    };
}

/// Upstream `ensureMonotonicAndIgnoreSmallDeltas` (`quantile.go`, pinned
/// `40af9c2`), the count-mutating core: numerically-insignificant
/// differences between successive cumulative counts (relative delta below
/// `tolerance`, EITHER direction) are silently equalized to the previous
/// count; genuine decreases are clamped up and reported via
/// [`MonotonicityReport`] — the trigger for
/// `NewHistogramQuantileForcedMonotonicityInfo`. (The pin also returns
/// `fixedPrecision`; nothing in A5b-i's annotation text needs it, so it
/// is not ported.)
fn ensure_monotonic_and_ignore_small_deltas(
    buckets: &mut [Bucket],
    tolerance: f64,
) -> MonotonicityReport {
    let mut forced_monotonic = false;
    let mut min_bucket = f64::INFINITY;
    let mut max_bucket = f64::NEG_INFINITY;
    let mut max_diff = 0.0f64;
    let mut prev = buckets[0].count;
    for bucket in &mut buckets[1..] {
        let curr = bucket.count;
        if curr == prev {
            continue;
        }
        if almost_equal(prev, curr, tolerance) {
            // Silently correct numerically insignificant differences from
            // floating-point precision errors, regardless of direction.
            // `prev` is NOT updated (the difference is ignored).
            bucket.count = prev;
            continue;
        }
        if curr < prev {
            // Force monotonicity by removing any decreases regardless of
            // magnitude. `prev` is NOT updated (the decrease is ignored).
            bucket.count = prev;
            forced_monotonic = true;
            if bucket.le < min_bucket {
                min_bucket = bucket.le;
            }
            if bucket.le > max_bucket {
                max_bucket = bucket.le;
            }
            let diff = prev - curr;
            if diff > max_diff {
                max_diff = diff;
            }
            continue;
        }
        prev = curr;
    }
    MonotonicityReport {
        forced: forced_monotonic,
        min_bucket,
        max_bucket,
        max_diff,
    }
}

/// `histogram_quantile` — Prometheus's `bucketQuantile`, ported: sorts by
/// `le`, coalesces duplicate bounds, forces cumulative monotonicity
/// (independent scrapes can produce non-monotonic buckets), requires a
/// `+Inf` bucket, then linearly interpolates within the bucket the
/// requested quantile's rank falls into. Lowest-bucket rules (the pinned
/// switch, quantile.go:151-168): a lowest bucket with a nonpositive upper
/// bound returns that bound as-is (negative allowed); a lowest bucket with
/// a positive upper bound interpolates linearly from a 0 lower bound; an
/// interior bucket's lower bound is the previous bucket's `le` unclamped
/// (negative boundaries pass through). The float-value verdicts are
/// [`histogram_quantile_with_monotonicity_report`]'s; this thin wrapper
/// drops the forced-monotonicity report for callers that don't report the
/// info annotation.
pub fn histogram_quantile(quantile: f64, buckets: Vec<Bucket>) -> Result<f64, PromqlError> {
    histogram_quantile_with_monotonicity_report(quantile, buckets).map(|(q, _report)| q)
}

/// [`histogram_quantile`] plus upstream `BucketQuantile`'s
/// `forcedMonotonic`/`minBucket`/`maxBucket`/`maxDiff` returns
/// (M7-A5b-i): the [`MonotonicityReport`] a genuine (beyond
/// `smallDeltaTolerance`) cumulative-count decrease produces — the
/// trigger for `NewHistogramQuantileForcedMonotonicityInfo`
/// (`funcHistogramQuantile`, `functions.go:2111-2117`).
pub fn histogram_quantile_with_monotonicity_report(
    quantile: f64,
    mut buckets: Vec<Bucket>,
) -> Result<(f64, MonotonicityReport), PromqlError> {
    if let Some(answer) = answer_outside_quantiles(quantile) {
        return Ok((answer, MonotonicityReport::NONE));
    }
    if buckets.is_empty() {
        return Err(PromqlError::HistogramBucket {
            detail: "no buckets in the series group".to_string(),
        });
    }

    buckets.sort_by(|a, b| a.le.partial_cmp(&b.le).unwrap_or(std::cmp::Ordering::Equal));

    // Upstream `coalesceBuckets` (M7-A5b-i, landed with the monotonicity
    // report): duplicate `le` bounds (two series whose `le` strings parse
    // to the same f64, e.g. "1" and "1.0") merge by adding counts —
    // BEFORE the monotonicity pass, so a duplicate can never masquerade
    // as a forced-monotonicity decrease.
    let mut buckets = coalesce_buckets(buckets);

    // Ported from Prometheus's own `bucketQuantile`: fewer than 2 buckets
    // (e.g. a lone `+Inf` bucket, no finite boundary to interpolate
    // against) cannot produce an interpolated quantile.
    if buckets.len() < 2 {
        return Ok((f64::NAN, MonotonicityReport::NONE));
    }

    // Force cumulative monotonicity (edge case 5): independent scrapes can
    // produce a bucket whose count is lower than a smaller-`le` bucket's;
    // clamp it up rather than silently produce a wrong quantile. Tolerance
    // + reporting per the pin (`ensureMonotonicAndIgnoreSmallDeltas`).
    let report = ensure_monotonic_and_ignore_small_deltas(&mut buckets, SMALL_DELTA_TOLERANCE);

    let last = *buckets.last().expect("checked non-empty above");
    if last.le.is_finite() {
        return Err(PromqlError::HistogramBucket {
            detail: "no +Inf bucket found".to_string(),
        });
    }

    let total = last.count;
    if total == 0.0 {
        return Ok((f64::NAN, report));
    }

    let rank = quantile * total;
    let b_idx = buckets
        .iter()
        .position(|b| b.count >= rank)
        .unwrap_or(buckets.len() - 1);

    // The pinned `BucketQuantile` three-way switch (quantile.go:151-168),
    // branch order preserved: +Inf bucket first, then the nonpositive-upper
    // lowest bucket, then linear interpolation. A lowest bucket with a
    // POSITIVE upper bound falls through to the default arm and interpolates
    // from an implicit 0 lower bound; bucket bounds are never clamped to 0
    // (negative boundaries pass through as-is, quantile.go:154-155/163).
    let quantile = if b_idx == buckets.len() - 1 {
        // The rank falls in the +Inf bucket itself — Prometheus reports
        // the previous (highest finite) bucket boundary rather than +Inf.
        buckets[buckets.len() - 2].le
    } else if b_idx == 0 && buckets[0].le <= 0.0 {
        // Lowest bucket with a nonpositive upper bound: return the bound
        // as-is (negative allowed).
        buckets[0].le
    } else {
        let mut bucket_start = 0.0;
        let bucket_end = buckets[b_idx].le;
        let mut count = buckets[b_idx].count;
        let mut rank = rank;
        if b_idx > 0 {
            bucket_start = buckets[b_idx - 1].le;
            count -= buckets[b_idx - 1].count;
            rank -= buckets[b_idx - 1].count;
        }
        // No count<=0 guard, matching the pin: for b_idx > 0 the rank
        // search guarantees an in-bucket count > 0; at b_idx == 0 with a
        // zero-count lowest bucket (only reachable at q=0) the oracle
        // computes 0/0 = NaN.
        bucket_start + (bucket_end - bucket_start) * (rank / count)
    };
    Ok((quantile, report))
}

/// Merges buckets sharing the same `le` — mirrors upstream `coalesceBuckets`
/// (`quantile.go`). `buckets` must already be sorted by `le`.
fn coalesce_buckets(buckets: Vec<Bucket>) -> Vec<Bucket> {
    let mut out: Vec<Bucket> = Vec::with_capacity(buckets.len());
    for b in buckets {
        match out.last_mut() {
            Some(last) if last.le == b.le => last.count += b.count,
            _ => out.push(b),
        }
    }
    out
}

/// `interpolateLinearly` (`quantile.go`, `BucketFraction`'s inner closure):
/// the -Inf lower bound special case returns the bucket's own cumulative
/// count (no contribution beyond it — the same "skip the infinite-width
/// bucket" trick native `histogram_fraction`'s counterpart uses).
fn interpolate_bucket_linearly(
    lower_bound: f64,
    upper_bound: f64,
    count: f64,
    rank: f64,
    value: f64,
) -> f64 {
    if lower_bound == f64::NEG_INFINITY {
        count
    } else {
        rank + (count - rank) * (value - lower_bound) / (upper_bound - lower_bound)
    }
}

/// `histogram_fraction`'s classic-`le`-bucket counterpart — Prometheus's
/// `BucketFraction` (`quantile.go`), ported: the fraction of observations
/// between `lower` and `upper` over one group's classic (`_bucket`/`le`)
/// buckets. Mirrors [`histogram_quantile`]'s own sort/`+Inf`-requirement/
/// coalesce contract.
pub fn bucket_fraction(lower: f64, upper: f64, mut buckets: Vec<Bucket>) -> f64 {
    if buckets.is_empty() {
        return f64::NAN;
    }
    buckets.sort_by(|a, b| a.le.partial_cmp(&b.le).unwrap_or(std::cmp::Ordering::Equal));
    if !buckets
        .last()
        .expect("checked non-empty above")
        .le
        .is_infinite()
    {
        return f64::NAN;
    }
    let buckets = coalesce_buckets(buckets);

    let count = buckets.last().expect("checked non-empty above").count;
    if count == 0.0 || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    }
    if lower >= upper {
        return 0.0;
    }

    let mut rank = 0.0f64;
    let mut lower_rank = 0.0f64;
    let mut upper_rank = 0.0f64;
    let mut lower_set = false;
    let mut upper_set = false;
    let mut lower_bound = if buckets[0].le <= 0.0 {
        f64::NEG_INFINITY
    } else {
        0.0
    };

    for (i, bucket) in buckets.iter().enumerate() {
        if i > 0 {
            lower_bound = buckets[i - 1].le;
        }
        let upper_bound = bucket.le;

        if !lower_set && lower_bound >= lower {
            lower_rank = rank;
            lower_set = true;
        }
        if !upper_set && lower_bound >= upper {
            upper_rank = rank;
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        if !lower_set && lower_bound < lower && upper_bound > lower {
            lower_rank =
                interpolate_bucket_linearly(lower_bound, upper_bound, bucket.count, rank, lower);
            lower_set = true;
        }
        if !upper_set && lower_bound < upper && upper_bound > upper {
            upper_rank =
                interpolate_bucket_linearly(lower_bound, upper_bound, bucket.count, rank, upper);
            upper_set = true;
        }
        if lower_set && upper_set {
            break;
        }
        rank = bucket.count;
    }
    if !lower_set || lower_rank > count {
        lower_rank = count;
    }
    if !upper_set || upper_rank > count {
        upper_rank = count;
    }
    (upper_rank - lower_rank) / count
}

#[cfg(test)]
mod tests {
    use super::*;

    fn float_at(t_ms: i64, value: f64) -> Sample {
        Sample::float(t_ms, value)
    }

    // --- rate / increase / delta: edge case 2 (AC) ---

    #[test]
    fn rate_divides_increase_by_the_range_width_in_seconds() {
        // 2 samples exactly at the window edges: no extrapolation needed.
        let samples = vec![float_at(0, 0.0), float_at(60_000, 60.0)];
        let answer = eval_range_fn(RangeFn::Rate, &samples, 60_000, 0, 60_000, None).unwrap();
        assert!((answer - 1.0).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn increase_does_not_divide_by_the_range_width() {
        let samples = vec![float_at(0, 0.0), float_at(60_000, 60.0)];
        let answer = eval_range_fn(RangeFn::Increase, &samples, 60_000, 0, 60_000, None).unwrap();
        assert!((answer - 60.0).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn delta_does_not_apply_counter_reset_correction() {
        // A "drop" in a delta (gauge) series is a real negative delta, not
        // a reset to correct for.
        let samples = vec![float_at(0, 10.0), float_at(60_000, 4.0)];
        let answer = eval_range_fn(RangeFn::Delta, &samples, 60_000, 0, 60_000, None).unwrap();
        assert!((answer - (-6.0)).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn a_mid_window_counter_reset_adds_back_the_pre_drop_value() {
        // Counter goes 0 -> 100 -> 10 (reset) -> 40 over a 3-minute window
        // sampled every minute. Corrected total increase = 100 + (40-0) =
        // 140 (the drop from 100 to 10 adds the pre-drop value 100 back).
        let samples = vec![
            float_at(0, 0.0),
            float_at(60_000, 100.0),
            float_at(120_000, 10.0),
            float_at(180_000, 40.0),
        ];
        let answer = eval_range_fn(RangeFn::Increase, &samples, 180_000, 0, 180_000, None).unwrap();
        assert!((answer - 140.0).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn a_sample_near_the_edge_extrapolates_further_than_a_sample_far_from_it() {
        // `delta` (not `rate`/`increase`) deliberately: `is_counter` is
        // false, so the counter-reset "assume the series started near
        // zero" duration_to_start shortcut (edge case 2's other branch)
        // never fires here, isolating exactly the near-vs-far-edge
        // extrapolation behavior this test targets.
        //
        // 4 evenly-spaced samples every 60s; a window whose nominal edges
        // are only 10s beyond the observed samples on both ends
        // (duration_to_start/end = 10s, well under the 1.1x * 60s = 66s
        // threshold) -> both edges fully extrapolate by their small gap.
        let samples = vec![
            float_at(30_000, 0.0),
            float_at(90_000, 10.0),
            float_at(150_000, 20.0),
            float_at(210_000, 30.0),
        ];
        let answer =
            eval_range_fn(RangeFn::Delta, &samples, 200_000, 20_000, 220_000, None).unwrap();
        // sampled_interval = 180s, extrapolate_to = 180 + 10 + 10 = 200s
        // raw delta = 30, scale = 200/180 -> 100/3.
        assert!((answer - 100.0 / 3.0).abs() < 1e-6, "got {answer}");
    }

    #[test]
    fn a_sample_far_from_the_edge_extrapolates_only_half_the_average_interval() {
        // Same series and same `delta` rationale as the "near the edge"
        // case above, but a much wider nominal window (duration_to_start/
        // end now far exceed the 1.1x average-interval threshold on both
        // sides), so extrapolation is capped at half the average interval
        // per edge instead of the full observed gap — a materially
        // different result from the "near the edge" case (100/3 there vs.
        // 40 here), demonstrating the AC's near-vs-far distinction.
        let samples = vec![
            float_at(30_000, 0.0),
            float_at(90_000, 10.0),
            float_at(150_000, 20.0),
            float_at(210_000, 30.0),
        ];
        // range_start = -1_000_000 (duration_to_start huge), range_end =
        // 1_000_000 (duration_to_end huge): average interval = 60s,
        // extrapolate_to = 180 + 30 + 30 = 240s (half-interval each side).
        let answer = eval_range_fn(
            RangeFn::Delta,
            &samples,
            2_000_000,
            -1_000_000,
            1_000_000,
            None,
        )
        .unwrap();
        assert!((answer - 40.0).abs() < 1e-6, "got {answer}");
    }

    #[test]
    fn a_two_sample_series_still_extrapolates() {
        let samples = vec![float_at(10_000, 5.0), float_at(50_000, 25.0)];
        let answer = eval_range_fn(RangeFn::Increase, &samples, 60_000, 0, 60_000, None).unwrap();
        // sampled_interval = 40s, avg interval = 40s, threshold = 44s.
        // duration_to_start = 10s (< threshold) -> full extrapolation;
        // duration_to_end = 10s (< threshold) -> full extrapolation.
        // extrapolate_to = 40 + 10 + 10 = 60s; raw increase = 20; scale =
        // 60/40 -> 30.
        assert!((answer - 30.0).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn fewer_than_two_samples_yields_no_result() {
        assert_eq!(
            eval_range_fn(RangeFn::Rate, &[float_at(0, 1.0)], 60_000, 0, 60_000, None),
            None
        );
        assert_eq!(
            eval_range_fn(RangeFn::Rate, &[], 60_000, 0, 60_000, None),
            None
        );
    }

    /// Issue #39 hand-derived golden: the exact #33 differential-harness
    /// repro (`target/e2e-artifacts/metrics-diff/single/mismatch-
    /// 1784061239969673907.json`, not committed — gitignored under
    /// `target/`), reconstructed from the corpus generator's own
    /// deterministic algorithm (`e2e/src/corpus.rs`'s `splitmix64`/`mix`/
    /// `counter_increment`, `seed=424242` from
    /// `test/fixtures/metrics/differential.json`, `service_idx=1`
    /// ("svc-1"), `instance_idx=0` ("inst-000"), no counter reset on this
    /// particular series — `flat=68`, `68 % COUNTER_RESET_MODULUS(5) ==
    /// 3`) — not re-derived from first principles, so this test's raw
    /// sample values are independently verifiable against that generator.
    ///
    /// Query: `rate(requests_total{...}[2m])`, instant time
    /// `1784061189208` ms (the corpus's own last sample). Real Prometheus
    /// v3.13.0 (same pinned image `#32`'s goldens use) reported
    /// `134.55238095238093` for this exact input; this engine reported
    /// `134.55238095238096` (bit `...1b` vs. `...1a` in the low mantissa
    /// byte) before the `eval_extrapolated` operation-order fix above.
    /// Asserts the exact bit pattern (`to_bits`), not an epsilon — an
    /// epsilon comparison would have silently passed on the very bug this
    /// golden exists to catch.
    #[test]
    fn issue_39_rate_extrapolation_matches_prometheus_bit_exactly() {
        // 8 raw `requests_total` samples inside the `(range_start,
        // range_end]` window (step 15s, samples at ts_idx 32..=39 of the
        // corpus's 40; every value below matches `counter_value(seed=
        // 424242, service_idx=1, instance_idx=0, ts_idx)` computed
        // independently in Python against the corpus module's own
        // algorithm during this fix's investigation).
        let samples = vec![
            float_at(1_784_061_084_208, 66_846.0),
            float_at(1_784_061_099_208, 68_855.0),
            float_at(1_784_061_114_208, 70_858.0),
            float_at(1_784_061_129_208, 72_866.0),
            float_at(1_784_061_144_208, 74_905.0),
            float_at(1_784_061_159_208, 76_939.0),
            float_at(1_784_061_174_208, 78_951.0),
            float_at(1_784_061_189_208, 80_974.0),
        ];
        let range_ms = 120_000; // `[2m]`
        let range_end_ms = 1_784_061_189_208; // the corpus's last sample ts.
        let range_start_ms = range_end_ms - range_ms;

        let answer = eval_range_fn(
            RangeFn::Rate,
            &samples,
            range_ms,
            range_start_ms,
            range_end_ms,
            None,
        )
        .expect("8 samples in window");

        let expected = 134.552_380_952_380_93_f64;
        assert_eq!(
            answer.to_bits(),
            expected.to_bits(),
            "got {answer:?} (bits {:x}), want {expected:?} (bits {:x}) — real Prometheus's own \
             reported value for this exact input",
            answer.to_bits(),
            expected.to_bits()
        );
    }

    // --- irate ---

    #[test]
    fn irate_uses_only_the_last_two_samples() {
        let samples = vec![
            float_at(0, 0.0),
            float_at(60_000, 100.0),
            float_at(120_000, 130.0),
        ];
        let answer = eval_range_fn(RangeFn::Irate, &samples, 120_000, 0, 120_000, None).unwrap();
        // (130 - 100) / 60s = 0.5/s
        assert!((answer - 0.5).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn irate_treats_a_drop_as_a_reset_using_the_last_value() {
        let samples = vec![float_at(0, 100.0), float_at(60_000, 10.0)];
        let answer = eval_range_fn(RangeFn::Irate, &samples, 60_000, 0, 60_000, None).unwrap();
        assert!((answer - (10.0 / 60.0)).abs() < 1e-9, "got {answer}");
    }

    // --- over_time ---

    #[test]
    fn sum_over_time_uses_kahan_summation() {
        let samples = vec![
            float_at(0, 1e100),
            float_at(60_000, 1.0),
            float_at(120_000, -1e100),
        ];
        let answer = eval_over_time(OverTimeFn::Sum, &samples).unwrap();
        assert_eq!(answer, 1.0);
    }

    #[test]
    fn avg_over_time_divides_by_the_sample_count() {
        let samples = vec![float_at(0, 2.0), float_at(60_000, 4.0)];
        assert_eq!(eval_over_time(OverTimeFn::Avg, &samples), Some(3.0));
    }

    /// Issue #39 audit finding: `avg_over_time` is genuinely a different
    /// accumulation from `sum_over_time(...) / count(...)`, not just a
    /// differently-rounded path to the same formula — pinned here with a
    /// case where the two approaches provably diverge at the last bit
    /// (found by randomized search against a Python replica of both
    /// algorithms during this fix's investigation, then hand-verified).
    /// Bit-exact (`to_bits`), not an epsilon comparison, for the same
    /// reason as the rate-family golden above.
    #[test]
    fn avg_over_time_matches_upstreams_accumulation_not_sum_over_time_divided_by_count() {
        let values = [
            577_446.702_271,
            -812_280.826_452,
            -943_305.046_956,
            671_530.207_84,
            -134_465.864_19,
            524_560.164_916,
            -995_787.893_298,
        ];
        let samples: Vec<Sample> = values
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 60_000, v))
            .collect();

        let avg = eval_over_time(OverTimeFn::Avg, &samples).unwrap();

        let mut total = KahanSum::new();
        for v in values {
            total.add(v);
        }
        let naive_sum_then_divide = total.value() / values.len() as f64;

        assert_ne!(
            avg.to_bits(),
            naive_sum_then_divide.to_bits(),
            "this input was specifically chosen because the two accumulations diverge — if \
             they now match, either the input no longer exercises the difference or \
             avg_over_time regressed to the naive shape"
        );
        let expected: f64 = -158_900.365_124_142_85;
        assert_eq!(avg.to_bits(), expected.to_bits(), "got {avg:?}");
    }

    /// Issue #39: `avg_over_time`'s upstream incremental-mean overflow
    /// fallback must produce a finite, sane result rather than `NaN`/`Inf`
    /// garbage once the running sum overflows `f64::MAX`.
    #[test]
    fn avg_over_time_falls_back_to_incremental_mean_on_overflow() {
        let samples = vec![
            float_at(0, f64::MAX),
            float_at(60_000, f64::MAX),
            float_at(120_000, 1.0),
            float_at(180_000, 2.0),
        ];
        let avg = eval_over_time(OverTimeFn::Avg, &samples).unwrap();
        assert!(avg.is_finite(), "got {avg:?}");
        // Roughly `f64::MAX / 2` (the two `f64::MAX` terms dominate) —
        // sanity, not bit-exact (this path exists to avoid NaN/Inf, not to
        // be pinned to a captured Prometheus value).
        assert!(avg > 1e307, "got {avg:?}");
    }

    #[test]
    fn min_max_count_over_time() {
        let samples = vec![
            float_at(0, 3.0),
            float_at(60_000, 1.0),
            float_at(120_000, 2.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Min, &samples), Some(1.0));
        assert_eq!(eval_over_time(OverTimeFn::Max, &samples), Some(3.0));
        assert_eq!(eval_over_time(OverTimeFn::Count, &samples), Some(3.0));
    }

    /// Issue #39: an all-`NaN` window must yield `NaN` (upstream's
    /// `compareOverTime` seeds from `Floats[0]` and its `|| IsNaN(extremum)`
    /// disjunct keeps replacing while the accumulator is `NaN`, so it never
    /// escapes `NaN`) — not `+Inf`, which is what the old `f64::min` fold
    /// returned (`f64::min` ignores `NaN` operands entirely).
    #[test]
    fn min_over_time_all_nan_window_is_nan() {
        let two = vec![float_at(0, f64::NAN), float_at(60_000, f64::NAN)];
        let three = vec![
            float_at(0, f64::NAN),
            float_at(60_000, f64::NAN),
            float_at(120_000, f64::NAN),
        ];
        for samples in [two, three] {
            let answer = eval_over_time(OverTimeFn::Min, &samples).unwrap();
            assert!(answer.is_nan(), "got {answer:?}");
        }
    }

    /// Issue #39: same all-`NaN` case for `max_over_time` (old
    /// `f64::max`-fold returned `-Inf`).
    #[test]
    fn max_over_time_all_nan_window_is_nan() {
        let two = vec![float_at(0, f64::NAN), float_at(60_000, f64::NAN)];
        let three = vec![
            float_at(0, f64::NAN),
            float_at(60_000, f64::NAN),
            float_at(120_000, f64::NAN),
        ];
        for samples in [two, three] {
            let answer = eval_over_time(OverTimeFn::Max, &samples).unwrap();
            assert!(answer.is_nan(), "got {answer:?}");
        }
    }

    /// Issue #39: upstream's strict `<` never fires on an exact tie, so
    /// `-0 == +0` never replaces and the first sample wins — `min([+0,
    /// -0]) == +0`. The old `f64::min` fold returned `-0` here.
    /// `to_bits()` (not `==`, which treats `+0.0 == -0.0`) is required to
    /// observe the sign.
    #[test]
    fn min_over_time_signed_zero_tie_keeps_first() {
        let samples = vec![float_at(0, 0.0_f64), float_at(60_000, -0.0_f64)];
        let answer = eval_over_time(OverTimeFn::Min, &samples).unwrap();
        assert_eq!(
            answer.to_bits(),
            0.0_f64.to_bits(),
            "got {answer:?} (bits {:x})",
            answer.to_bits()
        );
    }

    /// Issue #39: same tie rule for `max_over_time` — `max([-0, +0]) ==
    /// -0`, first sample wins. The old `f64::max` fold returned `+0` here.
    #[test]
    fn max_over_time_signed_zero_tie_keeps_first() {
        let samples = vec![float_at(0, -0.0_f64), float_at(60_000, 0.0_f64)];
        let answer = eval_over_time(OverTimeFn::Max, &samples).unwrap();
        assert_eq!(
            answer.to_bits(),
            (-0.0_f64).to_bits(),
            "got {answer:?} (bits {:x})",
            answer.to_bits()
        );
    }

    /// Issue #39 regression guard (passes on both old and new code): an
    /// interior `NaN` alongside finite samples must not poison the result —
    /// the `is_nan()` disjunct only keeps replacing while the *accumulator*
    /// is `NaN`, so once a finite sample has been seen it sticks.
    #[test]
    fn min_max_over_time_skip_interior_nan() {
        let samples = vec![
            float_at(0, 5.0),
            float_at(60_000, f64::NAN),
            float_at(120_000, 3.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Min, &samples), Some(3.0));
        assert_eq!(eval_over_time(OverTimeFn::Max, &samples), Some(5.0));
    }

    /// Issue #39: a *leading* `NaN` seed must be replaced by the first finite
    /// sample and not poison the window — this exercises the accumulator-`NaN`
    /// disjunct on the seed itself (`compareOverTime` seeds from `samples[0]`,
    /// so a `NaN` seed relies on `|| extremum.is_nan()` to let a later finite
    /// value win). Distinct from the interior-`NaN` guard above.
    #[test]
    fn min_max_over_time_leading_nan_is_replaced_by_first_finite() {
        let samples = vec![
            float_at(0, f64::NAN),
            float_at(60_000, 5.0),
            float_at(120_000, 3.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Min, &samples), Some(3.0));
        assert_eq!(eval_over_time(OverTimeFn::Max, &samples), Some(5.0));
    }

    #[test]
    fn an_empty_window_is_absent_not_zero() {
        assert_eq!(eval_over_time(OverTimeFn::Sum, &[]), None);
        assert_eq!(eval_over_time(OverTimeFn::Count, &[]), None);
    }

    // --- histogram_quantile: edge case 5 (AC) ---

    fn buckets(pairs: &[(f64, f64)]) -> Vec<Bucket> {
        pairs
            .iter()
            .map(|&(le, count)| Bucket { le, count })
            .collect()
    }

    #[test]
    fn histogram_quantile_basic_interpolation() {
        // Classic textbook example: buckets 0.1/0.2/0.5/1/+Inf with counts
        // 1/2/5/10/10 (cumulative). p50 falls in the (0.2, 0.5] bucket.
        let bs = buckets(&[
            (0.1, 1.0),
            (0.2, 2.0),
            (0.5, 5.0),
            (1.0, 10.0),
            (f64::INFINITY, 10.0),
        ]);
        let answer = histogram_quantile(0.5, bs).unwrap();
        // rank = 5.0 -> exactly at the (0.5, 5.0) bucket boundary count;
        // b_idx finds the bucket where count >= rank, i.e. index 2 (le=0.5,
        // count=5.0). bucket_start = buckets[1].le = 0.2, count in bucket =
        // 5-2=3, rank_in_bucket = 5-2=3 -> interpolated = 0.2 + (0.5-0.2)*
        // (3/3) = 0.5.
        assert!((answer - 0.5).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn histogram_quantile_p90_interpolates_within_the_last_finite_bucket() {
        let bs = buckets(&[
            (0.1, 1.0),
            (0.2, 2.0),
            (0.5, 5.0),
            (1.0, 10.0),
            (f64::INFINITY, 10.0),
        ]);
        let answer = histogram_quantile(0.9, bs).unwrap();
        // rank = 9.0 -> falls in bucket le=1.0 (count 10 >= 9). bucket_start
        // = 0.5, count = 10-5=5, rank_in_bucket = 9-5=4 -> 0.5 + 0.5*(4/5)
        // = 0.9.
        assert!((answer - 0.9).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn histogram_quantile_forces_monotonicity_before_interpolating() {
        // A non-monotonic bucket (le=0.5 count dips below le=0.2's count)
        // must be clamped up, not used as-is.
        let bs = buckets(&[
            (0.1, 1.0),
            (0.2, 5.0),
            (0.5, 3.0),
            (1.0, 10.0),
            (f64::INFINITY, 10.0),
        ]);
        let answer = histogram_quantile(0.5, bs).unwrap();
        // After forcing monotonicity: le=0.5 count becomes 5 (clamped up
        // from 3). rank = 5.0 falls exactly at le=0.2 or le=0.5 (both count
        // 5) -> b_idx finds the first with count >= rank, index 1 (le=0.2).
        // bucket_start = buckets[0].le = 0.1, count = 5-1=4, rank_in_bucket
        // = 5-1=4 -> 0.1 + 0.1*(4/4) = 0.2.
        assert!((answer - 0.2).abs() < 1e-9, "got {answer}");
    }

    #[test]
    fn histogram_quantile_missing_inf_bucket_is_an_error() {
        let bs = buckets(&[(0.1, 1.0), (0.5, 5.0)]);
        let err = histogram_quantile(0.5, bs).unwrap_err();
        assert!(matches!(err, PromqlError::HistogramBucket { .. }));
    }

    #[test]
    fn histogram_quantile_single_bucket_is_nan_no_finite_boundary_to_interpolate() {
        // Only one bucket (+Inf itself, ported straight from Prometheus's
        // own `len(buckets) < 2` guard): no finite boundary exists to
        // interpolate against, so the result is NaN — never a fabricated
        // wrong quantile.
        let bs = buckets(&[(f64::INFINITY, 10.0)]);
        let answer = histogram_quantile(0.5, bs).unwrap();
        assert!(answer.is_nan());
    }

    #[test]
    fn histogram_quantile_of_zero_total_observations_is_nan() {
        let bs = buckets(&[(0.1, 0.0), (f64::INFINITY, 0.0)]);
        let answer = histogram_quantile(0.5, bs).unwrap();
        assert!(answer.is_nan());
    }

    #[test]
    fn histogram_quantile_clamps_out_of_range_quantiles() {
        let bs = buckets(&[(0.1, 1.0), (f64::INFINITY, 1.0)]);
        assert_eq!(
            histogram_quantile(-1.0, bs.clone()).unwrap(),
            f64::NEG_INFINITY
        );
        assert_eq!(histogram_quantile(1.5, bs).unwrap(), f64::INFINITY);
    }

    /// Issue #989 step P6a (T-P6a-7): the three routines that compute a
    /// quantile and [`valid_quantile`] agree on the bounds, to the next
    /// float past each; each keeps its own answer for no input.
    #[test]
    fn t_p6a_7_every_quantile_routine_has_the_same_bounds() {
        use crate::eval::histogram_fns::histogram_quantile as native_quantile;
        let native = |phi: f64, count: f64| {
            let histogram = pulsus_model::FloatHistogram {
                counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
                schema: 0,
                zero_threshold: 1.0,
                zero_count: count,
                count,
                sum: count,
                positive_spans: vec![],
                negative_spans: vec![],
                positive_buckets: vec![],
                negative_buckets: vec![],
                custom_values: vec![],
            };
            native_quantile(
                phi,
                &histogram,
                "",
                0,
                &mut crate::annotations::Annotations::new(),
            )
        };
        let classic = buckets(&[(1.0, 2.0), (2.0, 4.0), (f64::INFINITY, 4.0)]);
        let told = |answer: f64| match answer {
            f64::NEG_INFINITY => "-Inf",
            f64::INFINITY => "+Inf",
            other if other.is_nan() => "NaN",
            _ => "a number",
        };
        for (phi, expected) in [
            (f64::NEG_INFINITY, "-Inf"),
            (-0.1, "-Inf"),
            (-5e-324, "-Inf"),
            (-0.0, "a number"),
            (0.0, "a number"),
            (0.5, "a number"),
            (1.0, "a number"),
            (1.0000000000000002, "+Inf"),
            (95.0, "+Inf"),
            (f64::INFINITY, "+Inf"),
            (f64::NAN, "NaN"),
        ] {
            let inside = expected == "a number";
            assert_eq!(valid_quantile(phi), inside, "{phi:?}");
            assert_eq!(told(quantile_of(phi, &mut [3.0, 1.0])), expected, "{phi:?}");
            assert_eq!(
                told(histogram_quantile(phi, classic.clone()).unwrap()),
                expected,
                "{phi:?}"
            );
            assert_eq!(told(native(phi, 4.0)), expected, "{phi:?}");
            // No input: NaN for values whatever the number; for buckets and
            // for a native histogram the number is looked at first.
            assert_eq!(told(quantile_of(phi, &mut [])), "NaN", "{phi:?}");
            assert_eq!(
                histogram_quantile(phi, vec![]).ok().map(told),
                (!inside).then_some(expected),
                "{phi:?}"
            );
            let empty = if inside { "NaN" } else { expected };
            assert_eq!(told(native(phi, 0.0)), empty, "{phi:?}");
        }
    }

    // --- histogram_quantile lowest-bucket rules (#164): the pinned
    //     BucketQuantile switch, quantile.go:148-168 @ 40af9c2 (v3.13.0) ---

    #[test]
    fn histogram_quantile_lowest_bucket_nonpositive_upper_returns_the_upper_bound() {
        // quantile.go:154-155: b == 0 with a nonpositive upper bound
        // returns buckets[0].UpperBound AS-IS — negative allowed, never
        // clamped to 0. Also covers a zero-count first bucket at rank 0
        // (testhistogram3-negative shape).
        let bs = buckets(&[
            (-0.25, 0.0),
            (-0.2, 10.0),
            (-0.1, 20.0),
            (0.3, 20.0),
            (f64::INFINITY, 20.0),
        ]);
        let answer = histogram_quantile(0.0, bs).unwrap();
        assert_eq!(answer, -0.25, "got {answer}");
    }

    #[test]
    fn histogram_quantile_lowest_positive_bucket_interpolates_from_a_zero_lower_bound() {
        // quantile.go:156-167: b == 0 with a POSITIVE upper bound falls
        // through to the default arm and interpolates from bucketStart = 0
        // (testhistogram-positive shape). rank = 0.2*120 = 24 ->
        // 0 + 0.1*(24/50) = 0.048.
        let bs = buckets(&[
            (0.1, 50.0),
            (0.2, 70.0),
            (1.0, 110.0),
            (f64::INFINITY, 120.0),
        ]);
        let answer = histogram_quantile(0.2, bs).unwrap();
        assert!((answer - 0.048).abs() < 1e-12, "got {answer}");
    }

    #[test]
    fn histogram_quantile_interior_bucket_keeps_a_negative_lower_bound() {
        // quantile.go:163: bucketStart = buckets[b-1].UpperBound UNCLAMPED
        // — a negative lower bound passes through (testhistogram3-negative
        // shape). q=0.25: rank=5 in (-0.25,-0.2] -> -0.25 + 0.05*(5/10) =
        // -0.225. q=0.75: rank=15 in (-0.2,-0.1] -> -0.2 + 0.1*(5/10) =
        // -0.15.
        let shape = [
            (-0.25, 0.0),
            (-0.2, 10.0),
            (-0.1, 20.0),
            (0.3, 20.0),
            (f64::INFINITY, 20.0),
        ];
        let q25 = histogram_quantile(0.25, buckets(&shape)).unwrap();
        assert!((q25 - (-0.225)).abs() < 1e-12, "got {q25}");
        let q75 = histogram_quantile(0.75, buckets(&shape)).unwrap();
        assert!((q75 - (-0.15)).abs() < 1e-12, "got {q75}");
    }

    #[test]
    fn histogram_quantile_zero_rank_in_an_empty_positive_lowest_bucket_is_nan() {
        // Pins the removed count<=0 guard as oracle-faithful: at q=0 a
        // zero-count lowest bucket with a positive bound reaches the
        // default arm (quantile.go:156-167) and computes 0 + 0.1*(0/0) =
        // NaN — the pin has no count guard.
        let bs = buckets(&[(0.1, 0.0), (f64::INFINITY, 10.0)]);
        let answer = histogram_quantile(0.0, bs).unwrap();
        assert!(answer.is_nan(), "got {answer}");
    }

    // --- ensure_monotonic_and_ignore_small_deltas (M7-A5b-i: the
    //     forced-monotonicity report + smallDeltaTolerance port) ---

    #[test]
    fn a_genuine_decrease_is_clamped_and_reported_as_forced() {
        let mut bs = buckets(&[(0.1, 5.0), (0.5, 3.0), (f64::INFINITY, 10.0)]);
        let report = ensure_monotonic_and_ignore_small_deltas(&mut bs, SMALL_DELTA_TOLERANCE);
        assert!(report.forced);
        assert_eq!(bs[1].count, 5.0, "the decrease is clamped up to prev");
        // The clamped bucket (le=0.5) is both the min and max forced bound
        // for a single decrease; the diff is the clamped-away delta (2.0).
        assert_eq!(report.min_bucket, 0.5);
        assert_eq!(report.max_bucket, 0.5);
        assert_eq!(report.max_diff, 2.0);
        // The clamped quantile verdict is unchanged from the pre-A5b port.
        let (answer, report) = histogram_quantile_with_monotonicity_report(
            0.5,
            buckets(&[(0.1, 5.0), (0.5, 3.0), (f64::INFINITY, 10.0)]),
        )
        .unwrap();
        assert!(report.forced);
        assert!(answer.is_finite());
    }

    #[test]
    fn a_small_delta_below_tolerance_is_equalized_but_never_reported_as_forced() {
        // A relative delta of ~1e-16 (far below 1e-12) in EITHER direction
        // is a floating-point artifact: equalized to prev, no forced flag
        // (upstream `fixedPrecision`, quantile.go).
        let big = 1e15;
        let tiny_down = big - 0.1; // relative delta ~1e-16
        let mut bs = buckets(&[(0.1, big), (0.5, tiny_down), (f64::INFINITY, big)]);
        let report = ensure_monotonic_and_ignore_small_deltas(&mut bs, SMALL_DELTA_TOLERANCE);
        assert!(!report.forced, "a tolerance-level decrease is not forced");
        assert_eq!(bs[1].count, big, "equalized to the previous count");

        let tiny_up = big + 0.1;
        let mut bs = buckets(&[(0.1, big), (0.5, tiny_up), (f64::INFINITY, tiny_up)]);
        let report = ensure_monotonic_and_ignore_small_deltas(&mut bs, SMALL_DELTA_TOLERANCE);
        assert!(!report.forced);
        assert_eq!(
            bs[1].count, big,
            "a tolerance-level INCREASE is also equalized (upstream: 'regardless of direction')"
        );
    }

    #[test]
    fn a_monotone_input_is_untouched_and_unreported() {
        let mut bs = buckets(&[(0.1, 1.0), (0.5, 5.0), (f64::INFINITY, 10.0)]);
        let report = ensure_monotonic_and_ignore_small_deltas(&mut bs, SMALL_DELTA_TOLERANCE);
        assert!(!report.forced);
        assert_eq!(bs[1].count, 5.0);
    }

    #[test]
    fn almost_equal_matches_the_pinned_semantics() {
        // Exact equality and the zero/subnormal branch.
        assert!(almost_equal(1.0, 1.0, 1e-12));
        assert!(almost_equal(0.0, 0.0, 1e-12));
        assert!(!almost_equal(0.0, 1e-300, 1e-12)); // diff >= eps*minNormal
        // Relative branch.
        assert!(almost_equal(1e15, 1e15 - 0.1, 1e-12));
        assert!(!almost_equal(1.0, 2.0, 1e-12));
        // NaN pairs equal; stale-NaN only equals stale-NaN.
        assert!(almost_equal(f64::NAN, f64::NAN, 1e-12));
        let stale = f64::from_bits(pulsus_model::STALE_NAN_BITS);
        assert!(almost_equal(stale, stale, 1e-12));
        assert!(!almost_equal(stale, f64::NAN, 1e-12));
    }

    #[test]
    fn histogram_quantile_coalesces_duplicate_le_bounds_before_monotonicity() {
        // Two buckets at le=1.0 (counts 3 and 2) coalesce to one (count 5)
        // BEFORE the monotonicity pass — never reported as forced.
        let bs = vec![
            Bucket {
                le: 1.0,
                count: 3.0,
            },
            Bucket {
                le: 1.0,
                count: 2.0,
            },
            Bucket {
                le: f64::INFINITY,
                count: 5.0,
            },
        ];
        let (answer, report) = histogram_quantile_with_monotonicity_report(0.5, bs).unwrap();
        assert!(!report.forced, "a coalesced duplicate is not a decrease");
        assert!(answer.is_finite());
    }

    // --- bucket_fraction: classic-le histogram_fraction counterpart ---

    #[test]
    fn bucket_fraction_empty_is_nan() {
        assert!(bucket_fraction(0.0, 1.0, Vec::new()).is_nan());
    }

    #[test]
    fn bucket_fraction_missing_inf_bucket_is_nan() {
        let bs = buckets(&[(0.1, 1.0), (0.5, 5.0)]);
        assert!(bucket_fraction(0.0, 1.0, bs).is_nan());
    }

    #[test]
    fn bucket_fraction_lower_ge_upper_is_zero() {
        let bs = buckets(&[(1.0, 5.0), (f64::INFINITY, 10.0)]);
        assert_eq!(bucket_fraction(1.0, 1.0, bs.clone()), 0.0);
        assert_eq!(bucket_fraction(2.0, 1.0, bs), 0.0);
    }

    #[test]
    fn bucket_fraction_full_range_is_one() {
        let bs = buckets(&[(1.0, 5.0), (f64::INFINITY, 10.0)]);
        let fraction = bucket_fraction(f64::NEG_INFINITY, f64::INFINITY, bs);
        assert!((fraction - 1.0).abs() < 1e-12, "got {fraction}");
    }

    #[test]
    fn bucket_fraction_is_inverse_of_histogram_quantile_at_the_same_point() {
        let bs = buckets(&[(1.0, 5.0), (2.0, 8.0), (f64::INFINITY, 10.0)]);
        let median = histogram_quantile(0.5, bs.clone()).unwrap();
        let fraction = bucket_fraction(f64::NEG_INFINITY, median, bs);
        assert!(
            (fraction - 0.5).abs() < 1e-9,
            "quantile={median} fraction={fraction}"
        );
    }

    #[test]
    fn bucket_fraction_coalesces_duplicate_upper_bounds() {
        // Two buckets sharing le=1.0 (independent scrapes / a spurious
        // duplicate) coalesce to one before ranking.
        let bs = vec![
            Bucket {
                le: 1.0,
                count: 3.0,
            },
            Bucket {
                le: 1.0,
                count: 2.0,
            },
            Bucket {
                le: f64::INFINITY,
                count: 5.0,
            },
        ];
        // All 5 observations are at/below 1.0 (coalesced le=1.0 count=5),
        // so the full range [−Inf, +Inf) fraction is 1.0.
        let fraction = bucket_fraction(f64::NEG_INFINITY, f64::INFINITY, bs);
        assert!((fraction - 1.0).abs() < 1e-12, "got {fraction}");
    }

    // =======================================================================
    // Issue #67 (M6-04) hand-derived goldens — AC6. `to_bits` where the
    // computation is IEEE-exact or pinned to an independently-computed
    // (Python IEEE-754 double replica of the upstream operation order)
    // reference; 1e-9 tolerance where the value is hand-derived
    // arithmetically.
    // =======================================================================

    // --- linear_regression / deriv / predict_linear ---

    /// The constY short-circuit: a constant finite series has slope
    /// exactly `0` and intercept exactly the constant — `(0, y)` before
    /// any division (upstream linearRegression).
    #[test]
    fn deriv_and_predict_linear_of_a_constant_series_short_circuit_to_zero_slope() {
        let samples = vec![
            float_at(0, 5.0),
            float_at(60_000, 5.0),
            float_at(120_000, 5.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Deriv, &samples), Some(0.0));
        // predict = 0 * t + 5 exactly, regardless of duration/intercept time.
        assert_eq!(
            eval_over_time_param(OverTimeParamFn::PredictLinear, &samples, &[600.0], 120_000)
                .unwrap(),
            Some(5.0)
        );
    }

    /// The constY short-circuit's `±Inf` branch: a constant-infinite
    /// series yields `(NaN, NaN)`.
    #[test]
    fn deriv_and_predict_linear_of_a_constant_infinite_series_are_nan() {
        for inf in [f64::INFINITY, f64::NEG_INFINITY] {
            let samples = vec![
                float_at(0, inf),
                float_at(60_000, inf),
                float_at(120_000, inf),
            ];
            let slope = eval_over_time(OverTimeFn::Deriv, &samples).unwrap();
            assert!(
                slope.is_nan(),
                "constant {inf} deriv must be NaN, got {slope}"
            );
            let predicted =
                eval_over_time_param(OverTimeParamFn::PredictLinear, &samples, &[600.0], 120_000)
                    .unwrap()
                    .unwrap();
            assert!(
                predicted.is_nan(),
                "constant {inf} predict must be NaN, got {predicted}"
            );
        }
    }

    /// The upstream worked example (`functions.test`'s own comment block,
    /// derivable by hand: covXY = 105000, varX = 9900000): 11 samples at
    /// 0..3000s, values 0,10,20,30,40,0,10,20,30,40,50 — slope
    /// 105000/9900000. Bit-exact against the plain-accumulation reference.
    #[test]
    fn deriv_matches_the_upstream_worked_example_bit_exactly() {
        let vals = [
            0.0, 10.0, 20.0, 30.0, 40.0, 0.0, 10.0, 20.0, 30.0, 40.0, 50.0,
        ];
        let samples: Vec<Sample> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 300_000, v))
            .collect();
        let slope = eval_over_time(OverTimeFn::Deriv, &samples).unwrap();
        let expected = 0.010_606_060_606_060_607_f64;
        assert_eq!(slope.to_bits(), expected.to_bits(), "got {slope:?}");
    }

    /// The upstream `predict_linear(testcounter_reset_middle_total[50m],
    /// 3600)` case: 10 samples at 300..3000s (the left-open window drops
    /// t=0), intercept at the step time 3000s — hand-derivable to exactly
    /// 70 (covXY = 67500, varX = 7425000, slope*3600 + intercept = 70).
    /// Pins both the value and the intercept-at-step-time convention (an
    /// intercept at samples[0].t would give a different result).
    #[test]
    fn predict_linear_matches_the_upstream_worked_example_bit_exactly() {
        let vals = [10.0, 20.0, 30.0, 40.0, 0.0, 10.0, 20.0, 30.0, 40.0, 50.0];
        let samples: Vec<Sample> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at((i as i64 + 1) * 300_000, v))
            .collect();
        let predicted = eval_over_time_param(
            OverTimeParamFn::PredictLinear,
            &samples,
            &[3600.0],
            3_000_000,
        )
        .unwrap()
        .unwrap();
        assert_eq!(predicted.to_bits(), 70.0_f64.to_bits(), "got {predicted:?}");
    }

    /// The intercept-timestamp convention isolated on a 2-sample series
    /// (exact dyadic arithmetic): samples (1s, 1), (2s, 3), slope 2.
    /// Intercept at the step time 2s ⇒ intercept 3 ⇒ predict(10s) = 23;
    /// anchoring at samples[0] (1s) would instead give 21 — pinned apart.
    #[test]
    fn predict_linear_anchors_the_intercept_at_the_step_time_not_the_first_sample() {
        let samples = vec![float_at(1_000, 1.0), float_at(2_000, 3.0)];
        let at_step =
            eval_over_time_param(OverTimeParamFn::PredictLinear, &samples, &[10.0], 2_000)
                .unwrap()
                .unwrap();
        assert_eq!(at_step, 23.0);
        let at_first_sample =
            eval_over_time_param(OverTimeParamFn::PredictLinear, &samples, &[10.0], 1_000)
                .unwrap()
                .unwrap();
        assert_eq!(
            at_first_sample, 21.0,
            "sanity: the two anchor conventions genuinely differ on this input"
        );
    }

    /// The plain-vs-Kahan discriminator (#67 review round-1 Δ1 test gap):
    /// an ill-conditioned series (values oscillating between ~1e9 and
    /// ~1e5 magnitudes with non-dyadic decimals) where upstream's plain
    /// `+=` accumulation and a Kahan-compensated one produce **different
    /// bits** for both slope and intercept. Pins the plain-accumulation
    /// bits (computed independently in Python replicating upstream's
    /// exact operation order); the Kahan-compensated slope on the same
    /// input is 0xc13b410ced203bcb — a regression to Kahan here flips
    /// this assert.
    #[test]
    fn linear_regression_uses_plain_accumulation_not_kahan_pinned_by_bits() {
        let vals = [
            1_000_465_370.550_9,
            710_276.683_7,
            999_540_489.682,
            -676_624.352_1,
            1_000_748_348.674_7,
            124_156.976_2,
            223_538.645_4,
        ];
        let samples: Vec<Sample> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 60_000, v))
            .collect();
        // deriv = the regression slope anchored at samples[0].
        let slope = eval_over_time(OverTimeFn::Deriv, &samples).unwrap();
        assert_eq!(
            slope.to_bits(),
            0xc13b_410c_ed20_3bce,
            "plain-accumulation slope; Kahan would give 0xc13b410ced203bcb — got {slope:?}"
        );
        // predict_linear with duration 0 at intercept time 0 exposes the
        // intercept: slope * 0.0 is -0.0 here and x + -0.0 == x bit-exactly
        // for the non-zero intercept.
        let intercept = eval_over_time_param(OverTimeParamFn::PredictLinear, &samples, &[0.0], 0)
            .unwrap()
            .unwrap();
        assert_eq!(
            intercept.to_bits(),
            0x41c6_5bd8_f4da_c96a,
            "plain-accumulation intercept; Kahan would give 0x41c65bd8f4dac968 — got {intercept:?}"
        );
    }

    #[test]
    fn deriv_and_predict_linear_need_at_least_two_samples() {
        assert_eq!(eval_over_time(OverTimeFn::Deriv, &[float_at(0, 1.0)]), None);
        assert_eq!(
            eval_over_time_param(
                OverTimeParamFn::PredictLinear,
                &[float_at(0, 1.0)],
                &[60.0],
                0
            )
            .unwrap(),
            None
        );
    }

    // --- idelta ---

    #[test]
    fn idelta_is_the_last_two_samples_plain_difference() {
        // The upstream fixture: 0 50 100 50 -> idelta = -50 (no
        // counter-reset branch in non-rate mode, no per-second division).
        let samples = vec![
            float_at(0, 0.0),
            float_at(300_000, 50.0),
            float_at(600_000, 100.0),
            float_at(900_000, 50.0),
        ];
        let answer = eval_over_time(OverTimeFn::Idelta, &samples).unwrap();
        assert_eq!(answer.to_bits(), (-50.0_f64).to_bits());
    }

    #[test]
    fn idelta_with_fewer_than_two_samples_yields_no_result() {
        assert_eq!(eval_over_time(OverTimeFn::Idelta, &[]), None);
        assert_eq!(
            eval_over_time(OverTimeFn::Idelta, &[float_at(0, 1.0)]),
            None
        );
    }

    /// The shared `instantValue` zero-interval drop (#67 review round-1
    /// Δ2): equal final-two timestamps yield no sample even in non-rate
    /// mode — never a `v2 - v1` over a zero interval.
    #[test]
    fn idelta_with_equal_final_two_timestamps_yields_no_result() {
        let samples = vec![
            float_at(0, 1.0),
            float_at(60_000, 2.0),
            float_at(60_000, 5.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Idelta, &samples), None);
    }

    // --- resets / changes ---

    #[test]
    fn resets_counts_strict_drops_between_consecutive_samples() {
        // The upstream fixture rows ([50m] window): 1 2 3 0 1 0 0 1 2 0 ->
        // 3 resets; 1 2 3 4 5 1 2 3 4 5 -> 1; 0 0 0 0 0 1 1 1 1 1 -> 0.
        for (vals, want) in [
            (vec![1.0, 2.0, 3.0, 0.0, 1.0, 0.0, 0.0, 1.0, 2.0, 0.0], 3.0),
            (vec![1.0, 2.0, 3.0, 4.0, 5.0, 1.0, 2.0, 3.0, 4.0, 5.0], 1.0),
            (vec![0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0], 0.0),
        ] {
            let samples: Vec<Sample> = vals
                .iter()
                .enumerate()
                .map(|(i, &v)| float_at(i as i64 * 300_000, v))
                .collect();
            assert_eq!(
                eval_over_time(OverTimeFn::Resets, &samples),
                Some(want),
                "{vals:?}"
            );
        }
    }

    #[test]
    fn resets_never_counts_nan_adjacent_pairs() {
        // IEEE `<` is false for any NaN operand, so 0 -> NaN -> 0 has no
        // reset; a single sample has 0 resets (not absent).
        let samples = vec![
            float_at(0, 0.0),
            float_at(300_000, f64::NAN),
            float_at(600_000, 0.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Resets, &samples), Some(0.0));
        assert_eq!(
            eval_over_time(OverTimeFn::Resets, &[float_at(0, 7.0)]),
            Some(0.0)
        );
    }

    #[test]
    fn changes_counts_value_changes_including_one_sided_nan_transitions() {
        // The upstream NaN fixture: NaN NaN NaN -> 0 (NaN <-> NaN never
        // counts); 0 NaN 0 -> 2 (each one-sided NaN transition counts).
        let all_nan: Vec<Sample> = (0..3).map(|i| float_at(i * 300_000, f64::NAN)).collect();
        assert_eq!(eval_over_time(OverTimeFn::Changes, &all_nan), Some(0.0));
        let one_sided = vec![
            float_at(0, 0.0),
            float_at(300_000, f64::NAN),
            float_at(600_000, 0.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Changes, &one_sided), Some(2.0));
        // The counter fixture row, all 10 samples: 1 2 3 0 1 0 0 1 2 0 ->
        // 8 changes (the 0 -> 0 pair at indices 5,6 is the only
        // non-change). Upstream's `[50m]` figure of 7 is over the
        // left-open 9-sample window that drops the t=0 sample — the proof
        // corpus case pins that windowed form end-to-end.
        let counter: Vec<Sample> = [1.0, 2.0, 3.0, 0.0, 1.0, 0.0, 0.0, 1.0, 2.0, 0.0]
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 300_000, v))
            .collect();
        assert_eq!(eval_over_time(OverTimeFn::Changes, &counter), Some(8.0));
        assert_eq!(
            eval_over_time(OverTimeFn::Changes, &[float_at(0, 7.0)]),
            Some(0.0)
        );
    }

    // --- stddev_over_time / stdvar_over_time ---

    /// The upstream fixture `metric 0 8 8 2 3` -> stdvar 10.56 (mean 4.2,
    /// Σ(dev²) = 52.8, /5). Pinned bit-exactly to the Kahan-Welford
    /// reference value (independently computed with upstream's operation
    /// order); `10.559999999999999` is that exact double, one ULP below
    /// the decimal literal `10.56`'s nearest double.
    #[test]
    fn stdvar_and_stddev_over_time_match_the_kahan_welford_reference() {
        let samples: Vec<Sample> = [0.0, 8.0, 8.0, 2.0, 3.0]
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 10_000, v))
            .collect();
        let var = eval_over_time(OverTimeFn::Stdvar, &samples).unwrap();
        assert_eq!(
            var.to_bits(),
            10.559_999_999_999_999_f64.to_bits(),
            "got {var:?}"
        );
        let dev = eval_over_time(OverTimeFn::Stddev, &samples).unwrap();
        assert_eq!(dev.to_bits(), var.sqrt().to_bits());
        assert!((dev - 3.249_615_361_854_384).abs() < 1e-9);
    }

    /// The upstream #4927 regression fixture: a constant series has
    /// exactly zero variance (Welford's `delta` is exactly 0 from the
    /// second sample on) — no catastrophic-cancellation drift.
    #[test]
    fn stdvar_over_time_of_a_constant_series_is_exactly_zero() {
        let samples: Vec<Sample> = (0..3)
            .map(|i| float_at(i * 10_000, 1.599_050_563_727_786_8))
            .collect();
        assert_eq!(eval_over_time(OverTimeFn::Stdvar, &samples), Some(0.0));
        assert_eq!(eval_over_time(OverTimeFn::Stddev, &samples), Some(0.0));
        // A single sample is variance 0, not absent.
        assert_eq!(
            eval_over_time(OverTimeFn::Stdvar, &[float_at(0, 9.0)]),
            Some(0.0)
        );
    }

    // --- quantile_over_time / mad_over_time ---

    fn quantile_ot(phi: f64, vals: &[f64]) -> Option<f64> {
        let samples: Vec<Sample> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 10_000, v))
            .collect();
        eval_over_time_param(OverTimeParamFn::Quantile, &samples, &[phi], 0)
            .expect("quantile_over_time never errors")
    }

    #[test]
    fn quantile_over_time_interpolates_including_even_cardinality() {
        // The upstream fixture (odd cardinality): 0 1 2 at φ=0.75 -> 1.5.
        assert_eq!(quantile_ot(0.75, &[0.0, 1.0, 2.0]), Some(1.5));
        // Even cardinality: 4 values, φ=0.5 -> rank 1.5, midway between
        // the 2nd and 3rd sorted values.
        assert_eq!(quantile_ot(0.5, &[1.0, 3.0, 2.0, 4.0]), Some(2.5));
        // Two samples 0 1 at φ=0.8 -> 0.8 (upstream fixture).
        let answer = quantile_ot(0.8, &[0.0, 1.0]).unwrap();
        assert!((answer - 0.8).abs() < 1e-12, "got {answer}");
    }

    /// NaN samples sort FIRST (upstream vectorByValueHeap's Less), so
    /// they occupy the low ranks: [NaN, 0, 1] has median 0 and φ=0 -> NaN.
    #[test]
    fn quantile_over_time_sorts_nan_samples_first() {
        assert_eq!(quantile_ot(0.5, &[f64::NAN, 0.0, 1.0]), Some(0.0));
        assert_eq!(quantile_ot(0.5, &[0.0, f64::NAN, 1.0]), Some(0.0));
        let answer = quantile_ot(0.0, &[0.0, f64::NAN, 1.0]).unwrap();
        assert!(answer.is_nan(), "φ=0 selects the NaN rank, got {answer}");
    }

    /// Out-of-range/NaN φ clamps — NEVER an error (#67 plan v2 Δ5, the
    /// histogram_quantile rule): φ<0 -> -Inf, φ>1 -> +Inf, NaN -> NaN.
    #[test]
    fn quantile_over_time_clamps_out_of_range_phi_without_error() {
        assert_eq!(quantile_ot(-1.0, &[0.0, 1.0]), Some(f64::NEG_INFINITY));
        assert_eq!(quantile_ot(2.0, &[0.0, 1.0]), Some(f64::INFINITY));
        let answer = quantile_ot(f64::NAN, &[0.0, 1.0]).unwrap();
        assert!(answer.is_nan(), "got {answer}");
        // An empty window is absent regardless of φ (upstream returns
        // before ranging φ).
        assert_eq!(quantile_ot(2.0, &[]), None);
    }

    #[test]
    fn mad_over_time_is_the_median_absolute_deviation() {
        // The upstream fixture's [70s] window: 6 2 1 999 1 2 (even
        // cardinality) -> median 2, |dev| = 4 0 1 997 1 0 -> median 1.
        let samples: Vec<Sample> = [6.0, 2.0, 1.0, 999.0, 1.0, 2.0]
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 10_000, v))
            .collect();
        assert_eq!(eval_over_time(OverTimeFn::Mad, &samples), Some(1.0));
    }

    // --- last / first / present / ts_of_* ---

    #[test]
    fn last_first_present_over_time_are_positional() {
        let samples = vec![
            float_at(0, 5.0),
            float_at(10_000, 7.0),
            float_at(20_000, 3.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::Last, &samples), Some(3.0));
        assert_eq!(eval_over_time(OverTimeFn::First, &samples), Some(5.0));
        assert_eq!(eval_over_time(OverTimeFn::Present, &samples), Some(1.0));
        for func in [OverTimeFn::Last, OverTimeFn::First, OverTimeFn::Present] {
            assert_eq!(eval_over_time(func, &[]), None, "{func:?} of empty");
        }
    }

    #[test]
    fn ts_of_first_and_last_over_time_are_positional_timestamps_in_seconds() {
        let samples = vec![
            float_at(10_500, 5.0),
            float_at(20_500, 7.0),
            float_at(30_500, 3.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::TsOfFirst, &samples), Some(10.5));
        assert_eq!(eval_over_time(OverTimeFn::TsOfLast, &samples), Some(30.5));
    }

    /// Repeated extrema: strict `<`/`>` keeps the FIRST occurrence (#67
    /// review round-1 Δ4).
    #[test]
    fn ts_of_min_max_over_time_keep_the_first_equal_extremum() {
        let samples = vec![
            float_at(0, 1.0),
            float_at(10_000, 3.0),
            float_at(20_000, 3.0),
            float_at(30_000, 1.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::TsOfMax, &samples), Some(10.0));
        assert_eq!(eval_over_time(OverTimeFn::TsOfMin, &samples), Some(0.0));
    }

    /// A leading NaN is replaced by the first non-NaN sample (the
    /// `|| IsNaN(extremum)` disjunct), then ordinary comparison resumes.
    #[test]
    fn ts_of_min_max_over_time_replace_a_leading_nan() {
        let samples = vec![
            float_at(0, f64::NAN),
            float_at(10_000, 5.0),
            float_at(20_000, 2.0),
        ];
        assert_eq!(eval_over_time(OverTimeFn::TsOfMax, &samples), Some(10.0));
        assert_eq!(eval_over_time(OverTimeFn::TsOfMin, &samples), Some(20.0));
    }

    /// An all-NaN window keeps replacing the (still-NaN) extremum, so the
    /// LAST sample's timestamp wins.
    #[test]
    fn ts_of_min_max_over_time_of_an_all_nan_window_select_the_last_sample() {
        let samples: Vec<Sample> = (0..3).map(|i| float_at(i * 10_000, f64::NAN)).collect();
        assert_eq!(eval_over_time(OverTimeFn::TsOfMax, &samples), Some(20.0));
        assert_eq!(eval_over_time(OverTimeFn::TsOfMin, &samples), Some(20.0));
    }

    // --- double_exponential_smoothing ---

    /// Hand-derived (exact dyadic arithmetic, sf = tf = 0.5, values
    /// 1,4,9,16,25): s1 walks 4 -> 8 -> 13.75 -> 21.6875. Bit-exact.
    #[test]
    fn double_exponential_smoothing_matches_the_hand_derived_recurrence() {
        let samples: Vec<Sample> = [1.0, 4.0, 9.0, 16.0, 25.0]
            .iter()
            .enumerate()
            .map(|(i, &v)| float_at(i as i64 * 10_000, v))
            .collect();
        let answer = eval_over_time_param(
            OverTimeParamFn::DoubleExpSmoothing,
            &samples,
            &[0.5, 0.5],
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(answer.to_bits(), 21.6875_f64.to_bits(), "got {answer:?}");
    }

    #[test]
    fn double_exponential_smoothing_needs_at_least_two_samples() {
        let one = [float_at(0, 1.0)];
        assert_eq!(
            eval_over_time_param(OverTimeParamFn::DoubleExpSmoothing, &one, &[0.5, 0.5], 0)
                .unwrap(),
            None
        );
    }

    /// Out-of-range factors are `InvalidParameter` errors naming the
    /// parameter and bounds — and validation runs BEFORE the sample-count
    /// check (upstream panics before its `l < 2` guard), so even an
    /// empty/short window rejects an invalid factor.
    #[test]
    fn double_exponential_smoothing_rejects_out_of_range_factors() {
        let samples = vec![float_at(0, 1.0), float_at(10_000, 2.0)];
        for bad_sf in [0.0, 1.0, 2.0, -0.5] {
            let err = eval_over_time_param(
                OverTimeParamFn::DoubleExpSmoothing,
                &samples,
                &[bad_sf, 0.5],
                0,
            )
            .unwrap_err();
            match err {
                PromqlError::InvalidParameter { detail } => assert!(
                    detail.contains("smoothing factor") && detail.contains("0 < sf < 1"),
                    "sf={bad_sf}: got {detail:?}"
                ),
                other => panic!("sf={bad_sf}: expected InvalidParameter, got {other:?}"),
            }
        }
        let err = eval_over_time_param(
            OverTimeParamFn::DoubleExpSmoothing,
            &samples,
            &[0.5, 1.5],
            0,
        )
        .unwrap_err();
        match err {
            PromqlError::InvalidParameter { detail } => assert!(
                detail.contains("trend factor") && detail.contains("0 < tf < 1"),
                "got {detail:?}"
            ),
            other => panic!("expected InvalidParameter, got {other:?}"),
        }
        // Validation-before-count: a single-sample window still errors.
        let err = eval_over_time_param(
            OverTimeParamFn::DoubleExpSmoothing,
            &[float_at(0, 1.0)],
            &[2.0, 0.5],
            0,
        )
        .unwrap_err();
        assert!(matches!(err, PromqlError::InvalidParameter { .. }));
    }

    // -- issue #155 (AC6): `is_start_timestamp_reset` truth table, the 7
    //    arms pinned to `promql/functions.go:704-733` @ 40af9c2 --

    #[test]
    fn is_start_timestamp_reset_truth_table_matches_the_pin() {
        // 1. Unset current ST (the 0 sentinel) — never a reset (:705-708).
        assert!(!is_start_timestamp_reset(30_000, 60_000, 0, 120_000));
        // 2. Clearly invalid current ST (after its own sample) (:705-708).
        assert!(!is_start_timestamp_reset(30_000, 60_000, 120_001, 120_000));
        // 3. Current ST older than the previous sample (:710-712).
        assert!(!is_start_timestamp_reset(30_000, 60_000, 59_999, 120_000));
        // 4. Current ST newer than the previous sample — a reset (:714-716).
        assert!(is_start_timestamp_reset(30_000, 60_000, 60_001, 120_000));
        // 5. ST_curr == T_prev with UNKNOWN previous start (prev_st == 0):
        //    a cumulative series with unknown start — NOT a reset (:732).
        assert!(!is_start_timestamp_reset(0, 60_000, 60_000, 120_000));
        // 6. ST_curr == T_prev with a KNOWN, valid previous start: a delta
        //    datapoint — a reset (:732).
        assert!(is_start_timestamp_reset(30_000, 60_000, 60_000, 120_000));
        // 7. ST_curr == T_prev with an INVALID previous start (prev_st >
        //    prev_t): treated as unknown, no spurious reset (:728-730).
        assert!(!is_start_timestamp_reset(60_001, 60_000, 60_000, 120_000));
    }

    // -- issue #155 (AC7): the float consumption sites with a synthetic
    //    `Some(st)` channel --

    /// `eval_extrapolated`'s ST arm adds `prev.v` on an ST reset even
    /// though the values are monotone (no value drop): `increase` over a
    /// 2-sample window where the 2nd sample's ST lands after the 1st
    /// sample's timestamp (`functions.go:521`).
    #[test]
    fn eval_extrapolated_adds_the_previous_value_on_a_start_timestamp_reset() {
        let samples = [float_at(60_000, 1.0), float_at(120_000, 2.0)];
        let none = eval_range_fn(RangeFn::Increase, &samples, 120_000, 0, 120_000, None).unwrap();
        // No value drop ⇒ no reset without the ST channel: raw delta 1,
        // zero-point clamp keeps durationToStart at 60s ⇒ factor 2.
        assert_eq!(none, 2.0);
        let with_st = eval_range_fn(
            RangeFn::Increase,
            &samples,
            120_000,
            0,
            120_000,
            Some(&[0, 90_000]),
        )
        .unwrap();
        // ST reset (90_000 > 60_000) adds prev.v: delta 2, zero-point
        // 60*(1/2)=30s ⇒ factor 1.5 ⇒ 3.
        assert_eq!(with_st, 3.0);
    }

    /// `eval_irate`'s ST arm returns the LAST value verbatim on an ST
    /// reset (no subtraction), mirroring `instantValue`'s float arm
    /// (`functions.go:837`).
    #[test]
    fn eval_irate_returns_the_last_value_on_a_start_timestamp_reset() {
        let samples = [float_at(0, 5.0), float_at(60_000, 7.0)];
        let none = eval_range_fn(RangeFn::Irate, &samples, 60_000, 0, 60_000, None).unwrap();
        assert_eq!(none, (7.0 - 5.0) / 60.0);
        let with_st = eval_range_fn(
            RangeFn::Irate,
            &samples,
            60_000,
            0,
            60_000,
            Some(&[0, 30_000]),
        )
        .unwrap();
        assert_eq!(with_st, 7.0 / 60.0);
    }

    /// The four-function gate's `Delta` exclusion is enforced by the
    /// evaluator (it always passes `None` for `delta`) — but even a
    /// defensively-threaded channel is inert for a non-counter:
    /// `eval_extrapolated`'s ST site lives inside the `is_counter` block,
    /// exactly like the pin's.
    #[test]
    fn eval_delta_ignores_a_start_timestamp_channel() {
        let samples = [float_at(60_000, 1.0), float_at(120_000, 2.0)];
        let none = eval_range_fn(RangeFn::Delta, &samples, 120_000, 0, 120_000, None);
        let with_st = eval_range_fn(
            RangeFn::Delta,
            &samples,
            120_000,
            0,
            120_000,
            Some(&[0, 90_000]),
        );
        assert_eq!(none, with_st);
    }

    // --- issue #18 part 3: the refactored functions against their copies ---

    #[allow(dead_code)]
    mod legacy {
        use crate::value::Sample;
        include!("functions_legacy.rs");
    }

    /// The float sample lists of this module's tests above.
    fn existing_sample_lists() -> Vec<Vec<Sample>> {
        let spaced = |step: i64, vals: &[f64]| -> Vec<Sample> {
            vals.iter()
                .enumerate()
                .map(|(i, &v)| float_at(i as i64 * step, v))
                .collect()
        };
        let nan = f64::NAN;
        let inf = f64::INFINITY;
        vec![
            vec![float_at(0, 0.0), float_at(60_000, 60.0)],
            vec![float_at(0, 10.0), float_at(60_000, 4.0)],
            vec![
                float_at(0, 0.0),
                float_at(60_000, 100.0),
                float_at(120_000, 10.0),
                float_at(180_000, 40.0),
            ],
            vec![
                float_at(30_000, 0.0),
                float_at(90_000, 10.0),
                float_at(150_000, 20.0),
                float_at(210_000, 30.0),
            ],
            vec![float_at(10_000, 5.0), float_at(50_000, 25.0)],
            vec![float_at(0, 1.0)],
            vec![],
            vec![
                float_at(1_784_061_084_208, 66_846.0),
                float_at(1_784_061_099_208, 68_855.0),
                float_at(1_784_061_114_208, 70_858.0),
                float_at(1_784_061_129_208, 72_866.0),
                float_at(1_784_061_144_208, 74_905.0),
                float_at(1_784_061_159_208, 76_939.0),
                float_at(1_784_061_174_208, 78_951.0),
                float_at(1_784_061_189_208, 80_974.0),
            ],
            vec![
                float_at(0, 0.0),
                float_at(60_000, 100.0),
                float_at(120_000, 130.0),
            ],
            vec![float_at(0, 100.0), float_at(60_000, 10.0)],
            vec![
                float_at(0, 1e100),
                float_at(60_000, 1.0),
                float_at(120_000, -1e100),
            ],
            vec![float_at(0, 2.0), float_at(60_000, 4.0)],
            spaced(
                60_000,
                &[
                    577_446.702_271,
                    -812_280.826_452,
                    -943_305.046_956,
                    671_530.207_84,
                    -134_465.864_19,
                    524_560.164_916,
                    -995_787.893_298,
                ],
            ),
            vec![
                float_at(0, f64::MAX),
                float_at(60_000, f64::MAX),
                float_at(120_000, 1.0),
                float_at(180_000, 2.0),
            ],
            vec![
                float_at(0, 3.0),
                float_at(60_000, 1.0),
                float_at(120_000, 2.0),
            ],
            vec![float_at(0, nan), float_at(60_000, nan)],
            vec![
                float_at(0, nan),
                float_at(60_000, nan),
                float_at(120_000, nan),
            ],
            vec![float_at(0, 0.0), float_at(60_000, -0.0)],
            vec![float_at(0, -0.0), float_at(60_000, 0.0)],
            vec![
                float_at(0, 5.0),
                float_at(60_000, nan),
                float_at(120_000, 3.0),
            ],
            vec![
                float_at(0, nan),
                float_at(60_000, 5.0),
                float_at(120_000, 3.0),
            ],
            vec![
                float_at(0, 5.0),
                float_at(60_000, 5.0),
                float_at(120_000, 5.0),
            ],
            vec![
                float_at(0, inf),
                float_at(60_000, inf),
                float_at(120_000, inf),
            ],
            vec![
                float_at(0, -inf),
                float_at(60_000, -inf),
                float_at(120_000, -inf),
            ],
            vec![float_at(1_000, 1.0), float_at(2_000, 3.0)],
            vec![
                float_at(0, 0.0),
                float_at(300_000, 50.0),
                float_at(600_000, 100.0),
                float_at(900_000, 50.0),
            ],
            vec![
                float_at(0, 1.0),
                float_at(60_000, 2.0),
                float_at(60_000, 5.0),
            ],
            spaced(300_000, &[1.0, 2.0, 3.0, 0.0, 1.0, 0.0, 0.0, 1.0, 2.0, 0.0]),
            spaced(300_000, &[1.0, 2.0, 3.0, 4.0, 5.0, 1.0, 2.0, 3.0, 4.0, 5.0]),
            spaced(300_000, &[0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0]),
            vec![
                float_at(0, 0.0),
                float_at(300_000, nan),
                float_at(600_000, 0.0),
            ],
            vec![float_at(0, 7.0)],
            vec![float_at(0, 9.0)],
            vec![
                float_at(0, 5.0),
                float_at(10_000, 7.0),
                float_at(20_000, 3.0),
            ],
            vec![
                float_at(10_500, 5.0),
                float_at(20_500, 7.0),
                float_at(30_500, 3.0),
            ],
            vec![
                float_at(0, 1.0),
                float_at(10_000, 3.0),
                float_at(20_000, 3.0),
                float_at(30_000, 1.0),
            ],
            vec![
                float_at(0, nan),
                float_at(10_000, 5.0),
                float_at(20_000, 2.0),
            ],
            vec![float_at(0, 1.0), float_at(10_000, 2.0)],
            vec![float_at(60_000, 1.0), float_at(120_000, 2.0)],
            vec![float_at(0, 5.0), float_at(60_000, 7.0)],
        ]
    }

    /// splitmix64, the project's fixed-seed generator.
    struct Rng(u64);

    impl Rng {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut mixed = self.0;
            mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            mixed ^ (mixed >> 31)
        }

        fn below(&mut self, limit: u64) -> u64 {
            self.next_u64() % limit
        }
    }

    /// One generated window: 0 to 40 samples, mostly rising, with drops,
    /// and values drawn from small integers, ±0.0, NaN, ±∞, 1e300 and
    /// 1e-300. Times rise by 0 to 30 s, so equal milliseconds occur.
    fn generated(rng: &mut Rng) -> Vec<Sample> {
        let len = rng.below(41) as usize;
        let mut time_ms = rng.below(100_000) as i64;
        let mut value = 0.0_f64;
        (0..len)
            .map(|_| {
                time_ms += match rng.below(8) {
                    0 => 0,
                    1 => rng.below(30_000) as i64,
                    _ => 15_000,
                };
                value = match rng.below(16) {
                    0 => 0.0,
                    1 => -0.0,
                    2 => f64::NAN,
                    3 => f64::INFINITY,
                    4 => f64::NEG_INFINITY,
                    5 => 1e300,
                    6 => 1e-300,
                    7 => rng.below(5) as f64,
                    8 => -(rng.below(5) as f64),
                    _ => value + rng.below(4) as f64,
                };
                float_at(time_ms, value)
            })
            .collect()
    }

    /// Three windows around a sample list: tight on its samples, wide,
    /// and shifted.
    fn windows_for(samples: &[Sample]) -> [(i64, i64, i64); 3] {
        let first = samples.first().map_or(0, |x| x.t_ms);
        let last = samples.last().map_or(0, |x| x.t_ms);
        [
            (first - 1, last),
            (first - 60_000, last + 60_000),
            (first - 7_000, last + 3_000),
        ]
        .map(|(lo, hi)| (hi - lo, lo, hi))
    }

    /// Every refactored function and its copy, as bits.
    fn compare_with_legacy(samples: &[Sample], range: i64, lo: i64, hi: i64) -> usize {
        let bits = |v: Option<f64>| v.map(f64::to_bits);
        let nonempty = |f: fn(&[Sample]) -> f64| (!samples.is_empty()).then(|| f(samples));
        let pairs: [(&str, Option<f64>, Option<f64>); 9] = [
            (
                "rate",
                eval_range_fn(RangeFn::Rate, samples, range, lo, hi, None),
                legacy::eval_extrapolated(samples, range, lo, hi, true, true, None),
            ),
            (
                "increase",
                eval_range_fn(RangeFn::Increase, samples, range, lo, hi, None),
                legacy::eval_extrapolated(samples, range, lo, hi, true, false, None),
            ),
            (
                "delta",
                eval_range_fn(RangeFn::Delta, samples, range, lo, hi, None),
                legacy::eval_extrapolated(samples, range, lo, hi, false, false, None),
            ),
            (
                "irate",
                eval_range_fn(RangeFn::Irate, samples, range, lo, hi, None),
                legacy::eval_irate(samples, None),
            ),
            (
                "idelta",
                eval_over_time(OverTimeFn::Idelta, samples),
                legacy::eval_idelta(samples),
            ),
            (
                "resets",
                eval_over_time(OverTimeFn::Resets, samples),
                nonempty(legacy::eval_resets),
            ),
            (
                "changes",
                eval_over_time(OverTimeFn::Changes, samples),
                nonempty(legacy::eval_changes),
            ),
            (
                "min_over_time",
                eval_over_time(OverTimeFn::Min, samples),
                (!samples.is_empty())
                    .then(|| legacy::eval_extremum_over_time(samples, legacy::WhichExtremum::Min)),
            ),
            (
                "max_over_time",
                eval_over_time(OverTimeFn::Max, samples),
                (!samples.is_empty())
                    .then(|| legacy::eval_extremum_over_time(samples, legacy::WhichExtremum::Max)),
            ),
        ];
        for (name, got, want) in pairs {
            assert_eq!(
                bits(got),
                bits(want),
                "{name} over ({lo}, {hi}] of {samples:?}"
            );
        }
        pairs.len()
    }

    /// 3-c: the refactored functions return what their copies at the
    /// merge base return, as bits, over this module's sample lists,
    /// 10,000 generated lists and the cancellation fixture, three windows
    /// each.
    #[test]
    fn the_window_functions_answer_as_their_copies_at_the_base() {
        let mut inputs = existing_sample_lists();
        let mut rng = Rng(0x0018_0003);
        inputs.extend((0..10_000).map(|_| generated(&mut rng)));
        let cancellation = vec![
            float_at(0, 1e16),
            float_at(1_000, 0.0),
            float_at(2_000, 1.0),
            float_at(3_000, 0.0),
            float_at(4_000, 1.0),
        ];
        inputs.push(cancellation.clone());
        let mut compared = 0;
        for samples in &inputs {
            for (range, lo, hi) in windows_for(samples) {
                compared += compare_with_legacy(samples, range, lo, hi);
            }
        }
        assert_eq!(compared, inputs.len() * 3 * 9);
        assert_eq!(
            eval_range_fn(RangeFn::Increase, &cancellation, 5_000, -1_000, 4_000, None)
                .map(f64::to_bits),
            Some(0x3ff4_0000_0000_0000)
        );
    }
}
