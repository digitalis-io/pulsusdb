//! `QueryPlan` — the pure planner IR and `plan(expr, PlanParams) ->
//! Result<QueryPlan, PromqlError>`. Walks the parsed `Expr` (via
//! [`crate::parser`]), rejects any out-of-subset node with
//! [`PromqlError::Unsupported`], flattens every `VectorSelector`/
//! `MatrixSelector` into an id-indexed [`SelectorSpec`], and records the
//! typed evaluator IR ([`PlanExpr`]) [`crate::eval::evaluate`] walks.
//!
//! **Metric-scoping is structural** (edge case 9): `__name__` is always
//! extracted out of `matchers` — this is docs/schemas.md §2.1's
//! metric-scoped model, load-bearing for both the fetch
//! `PREWHERE metric_name = ...` and issue #30's
//! `SeriesResolver::resolve(metric_name, matchers, window)` signature.
//! Issue #85 (M6-08c) completes the selector model: a single concrete
//! `Eq`/bare name extracts into `SelectorSpec::metric_name = Some(name)`
//! (the PK-pruned single-metric fast path, byte-identical to the M2
//! shape); a `__name__`-less matcher-only selector or a
//! regex/negative-`__name__` selector plans with `metric_name: None` and
//! the non-`Eq` `__name__` matchers carried in
//! [`SelectorSpec::name_matchers`] — the fetch layer resolves those
//! against its name-keyed label cache (`pulsus-read`'s per-metric
//! fan-out, capped) and carries each fetched series' own name on
//! `FetchedSeries::metric_name`, so `__name__` still never enters the
//! matcher list or the evaluator's `Labels`. A second or later `Eq
//! __name__` matcher inside braces (e.g. `{__name__="a",__name__="b"}`)
//! also lands in `name_matchers` rather than erroring: the first `Eq`
//! still sets `metric_name`, and the fetch layer's existing intersection
//! resolves agreement to that name and conflict to an empty result with
//! no query issued.

use pulsus_model::{LabelMatcher, MatchOp};

use crate::error::PromqlError;
use crate::moments::{Inside, Moments, WindowShape};
use crate::parser::{
    self, AggregateExpr, BinaryExpr, Call, DurationExpr, Expr, LabelModifier, MatrixSelector,
    Offset, PLabelMatchOp, SelectorOp, SubqueryExpr, VectorMatchCardinality, VectorSelector, token,
};

/// Instant query = `start_ms == end_ms`, `step_ms == 0` (a single-step
/// range — the architect plan's "instant = single-step range").
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PlanParams {
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    /// The PromQL staleness lookback, milliseconds: the request's
    /// `lookback_delta`, defaulting to 5m (`DEFAULT_LOOKBACK_MS`; issue
    /// #499).
    pub lookback_ms: i64,
    /// Mirrors upstream Prometheus's
    /// `--enable-feature=promql-experimental-functions` (issue #65 —
    /// the first consumer of `ReaderConfig::promql_experimental_functions`,
    /// per the #64 Q2 adjudication): when `false`, planning an
    /// experimental function (`max_of`/`min_of`) is rejected by name as
    /// [`PromqlError::Unsupported`]; when `true`, implemented
    /// experimental functions plan normally.
    pub experimental_functions: bool,
}

impl PlanParams {
    /// The last step that is drawn; an instant query's one time.
    fn last_step_ms(&self) -> i64 {
        if self.step_ms > 0 {
            let steps = (self.end_ms - self.start_ms).div_euclid(self.step_ms);
            self.start_ms + steps * self.step_ms
        } else {
            self.end_ms
        }
    }
}

/// The PromQL default staleness lookback (5 minutes), milliseconds.
pub const DEFAULT_LOOKBACK_MS: i64 = 300_000;

/// The default subquery step when `expr[range:]` omits one — upstream's
/// default evaluation interval (1 minute). A `const` on the
/// `DEFAULT_LOOKBACK_MS`/#31-resolution-#4 precedent (issue #83 Q2
/// adjudication): no config knob carries the evaluation interval today;
/// promote only when a deployment needs one.
pub const DEFAULT_SUBQUERY_STEP_MS: i64 = 60_000;

/// The subquery nesting cap (issue #83, on the #56 stack-safety
/// precedent — `pulsus-traceql`'s `MAX_DEPTH`): planning (and therefore
/// the evaluator's inside-out subquery materialization, whose recursion
/// depth mirrors the plan's) refuses subqueries nested deeper than this,
/// as a named error rather than an unbounded-recursion risk.
pub const MAX_SUBQUERY_DEPTH: usize = 64;

pub type SelectorId = usize;

/// One flattened `VectorSelector`/`MatrixSelector` — the resolver/fetch
/// unit. `matchers` excludes `__name__` (see the module doc).
///
/// **Eval fields vs fetch fields (issue #83, the top correctness trap):**
/// the evaluator uses only `range_ms`/`offset_ms`/`at_ms` (the selector's
/// *own* syntactic modifiers — `eff_t = at_ms.unwrap_or(t) - offset_ms`);
/// the fetch layer uses only [`FetchExtent`] (the *accumulated* window
/// context, folding in every enclosing subquery's range/offset/`@`).
/// Never mix the two: an enclosing subquery's offset shifts what must be
/// **fetched**, but the selector's per-step evaluation time is computed
/// from the inner step time the subquery evaluator hands it.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectorSpec {
    pub id: SelectorId,
    /// `Some` ⟺ the selector names exactly one concrete metric (a bare
    /// name or a single `__name__` `Eq` matcher) — the PK-pruned
    /// single-metric fast path, byte-identical to the pre-#85 fetch SQL.
    /// `None` ⟺ a matcher-only or regex/negative-`__name__` selector —
    /// the fetch layer fans out over its name-keyed cache (issue #85).
    pub metric_name: Option<String>,
    /// Non-`Eq` `__name__` matchers (`=~`/`!~`/`!=`), plus any redundant or
    /// conflicting duplicate `Eq __name__` matcher beyond the first
    /// (issue #85), evaluated by the fetch layer against candidate metric
    /// *names* (the single concrete name when `metric_name` is `Some`, the
    /// cache's name key set when `None`) — never against `Labels`, which
    /// excludes `__name__` by construction.
    pub name_matchers: Vec<LabelMatcher>,
    pub matchers: Vec<LabelMatcher>,
    /// `Some` for a matrix selector (the range-vector width); `None` for
    /// an instant vector selector. Eval **and** fetch.
    pub range_ms: Option<i64>,
    /// The selector's own syntactic `offset`. Eval `eff_t` only — the
    /// fetch window reads [`FetchExtent::total_offset_ms`] instead.
    pub offset_ms: i64,
    /// The selector's own `@`, resolved to absolute ms at plan time
    /// (`start()`/`end()` from [`PlanParams`]). Eval `eff_t` only.
    pub at_ms: Option<i64>,
    /// Accumulated fetch-window context. Fetch only; never affects eval.
    pub fetch: FetchExtent,
    /// Issue #82 (retroactive re-review, v4 Δ1): `true` for the ONE
    /// synthetic selector `plan_info` pushes per `info()` node — the
    /// `*_info` metadata-family fetch. Fetch only; never affects eval.
    /// Marks the selector for the reader's pre-materialization
    /// `promql_max_info_series` cardinality cap (never applied to an
    /// ordinary selector, which must always return complete results).
    pub info_family: bool,
    /// Issue #125: `true` when only histogram STATS (`schema`/`count`/
    /// `sum`) of this selector's histogram samples are observable — the
    /// selector sits under `histogram_count`/`histogram_sum`/
    /// `histogram_avg` with no subquery and no whole-histogram function
    /// (`histogram_quantile`(`s`)/`histogram_fraction`) in between,
    /// mirroring the pin's `detectHistogramStatsDecoding`
    /// (`engine.go:4647-4696`, [`detect_histogram_stats`]). **Eval only;
    /// fetch untouched**: the evaluator builds a stats-reduced copy of the
    /// fetched series with counter-reset hints synthesized on the fly (the
    /// pin's `HistogramStatsIterator`); the fetch SQL/window is
    /// byte-identical either way.
    pub histogram_stats: bool,
    /// Issue #150: the selector carried the `anchored` extended-range
    /// modifier. Eval only (the sample-selection semantics); fetch is
    /// unchanged (the existing unconditional lookback lower bound already
    /// covers the anchor sample).
    pub anchored: bool,
    /// Issue #150: the selector carried the `smoothed` extended-range
    /// modifier. Eval AND fetch: [`SelectorSpec::fetch_window`] widens the
    /// upper bound by one `lookback_ms` (engine.go's `end += LookbackDelta`).
    pub smoothed: bool,
    /// Issue #128: the selector's own start byte offset — the smoothed
    /// instant selector's interpolation annotations carry
    /// `e.PositionRange()` of the VectorSelector
    /// (`ev.smoothSeries(e.Series, e.Offset, e.PositionRange())`,
    /// engine.go:2540). Eval only.
    pub pos_start: usize,
    /// Issue #18 part B: what the selector's consumer reads from it, when
    /// a rollup level can serve that consumer. Assigned by the post-plan
    /// pass [`assign_rollup_use`]; `None` keeps the selector on raw.
    pub rollup_use: Option<RollupUse>,
    /// Issue #18 part B: the selector sits inside a subquery. Fetch only.
    pub in_subquery: bool,
    /// Issue #18: the range as written, before the reader rounds a
    /// `rate` or `increase` range up to whole level buckets; `None` for an
    /// instant selector. Read through [`SelectorSpec::written_from`].
    pub(crate) written_range_ms: Option<i64>,
    /// Issue #18: set by the reader on a range query read at a rollup
    /// level's bucket ends; `None` evaluates the selector at each step's
    /// own time.
    pub fill: Option<SelectorFill>,
}

/// Issue #18: how a selector of a range query read at a level's bucket ends
/// is evaluated. A step at or before `until_ms` is evaluated at the bucket
/// end that holds it, from the first read, with the selector's `range_ms`;
/// a later step at its own time, from the second read, with
/// `tail_range_ms` (`None` for an instant selector).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SelectorFill {
    pub width_ms: i64,
    pub until_ms: i64,
    pub tail_range_ms: Option<i64>,
}

/// Issue #18 part B: the one column of a rollup level a selector's
/// consumer reads (design r13 section 2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollupUse {
    /// An instant selector, `last_over_time`, `present_over_time`,
    /// `absent_over_time`, `timestamp`: `last` at `t_last`.
    Last,
    /// `max_over_time`: `max` at `t_end`.
    Max,
    /// `min_over_time`: `min` at `t_end`.
    Min,
    /// `sum_over_time`: `sum` at `t_end`.
    Sum,
    /// `avg_over_time`: `sum / count` at `t_end`.
    Avg,
    /// `rate`, `increase`: a counter that never resets, from `last` and
    /// `inc`.
    Counter,
}

/// The fetch-window context accumulated over a selector's enclosing
/// subqueries (issue #83). A selector's own `@` **dominates**: it makes
/// the sub-tree step-invariant, so the enclosing subquery context is
/// discarded (`extra_range_ms = 0`, `total_offset_ms =` own offset).
/// Otherwise the nearest enclosing subquery `@` governs (`at_ms`), with
/// every enclosing subquery range below it widening the window and every
/// enclosing subquery offset shifting it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FetchExtent {
    /// The governing `@` (the selector's own, or the nearest enclosing
    /// subquery's); `None` ⇒ the window spans the whole eval range.
    pub at_ms: Option<i64>,
    /// Σ enclosing subquery ranges below the governing `@` — the window
    /// widening subquery inner grids need.
    pub extra_range_ms: i64,
    /// Own offset + Σ enclosing subquery offsets below the governing `@`.
    pub total_offset_ms: i64,
}

impl SelectorSpec {
    /// The time this selector is read at for evaluation time `t_ms`: its `@`
    /// or `t_ms`, less its offset. Wide, so the caller sees an overflow.
    pub fn data_time(&self, t_ms: i64) -> i128 {
        i128::from(self.at_ms.unwrap_or(t_ms)) - i128::from(self.offset_ms)
    }

    /// Issue #989 step P8d: ends the window that serves the evaluation time
    /// `t_ms` at the data time `end_ms`, which [`Self::data_time`] then gives
    /// for it. The `@` stays as written, so nothing becomes a fixed result
    /// for where its window ends.
    pub fn end_window_at(&mut self, t_ms: i64, end_ms: i64) {
        self.offset_ms += self.data_time(t_ms) as i64 - end_ms;
    }

    /// Whether a later step of a query is read at a later time
    /// ([`Self::data_time`]): not under an `@`.
    pub fn steps_move_it(&self) -> bool {
        self.at_ms.is_none()
    }

    /// How far [`Self::data_time`] moves in a query's step of `step_ms`.
    pub fn data_step(&self, step_ms: i64) -> i64 {
        if self.steps_move_it() { step_ms } else { 0 }
    }

    /// The range as written, when `read_ms`, the range of the read in use,
    /// is another: the one test of a rounded range.
    pub fn written_from(&self, read_ms: i64) -> Option<i64> {
        self.written_range_ms.filter(|written| *written != read_ms)
    }

    /// `written / read`, which scales a sum or an `increase` read over
    /// `read_ms` back to the range written. `None` when they are the same.
    pub fn written_scale(&self, read_ms: i64) -> Option<f64> {
        self.written_from(read_ms)
            .filter(|_| read_ms > 0)
            .map(|written| written as f64 / read_ms as f64)
    }

    /// Fetch bounds for the whole eval span (every step of a range query,
    /// or the single step of an instant query). Left-open right-closed.
    /// With no governing `@`: `lower_excl = start − range − extra_range −
    /// lookback − total_offset`, `upper_incl = end − total_offset`. With a
    /// governing `@` the `start`/`end` terms are both replaced by the
    /// fixed `@` time — the window is **invariant across eval spans**
    /// (issue #83 AC3, the Tier-1 pushdown gate). The `lookback` term is
    /// always subtracted, even for a matrix selector with its own
    /// `range_ms` — deliberately conservative (over-fetches by up to one
    /// lookback width for range-vector-only queries) rather than
    /// special-casing the two selector kinds' fetch bounds differently;
    /// never wrong, only occasionally fetches a little more than the
    /// evaluator strictly needs.
    pub fn fetch_window(&self, params: &PlanParams) -> (i64, i64) {
        let width = self.range_ms.unwrap_or(0) + self.fetch.extra_range_ms + params.lookback_ms;
        // Issue #150: `smoothed` interpolates at the RIGHT boundary too, so
        // the fetch window's upper bound widens by one lookback
        // (engine.go:1009,1020 `end += LookbackDelta`; instant and matrix
        // arms both). `anchored` needs NO change — the lower bound already
        // subtracts one unconditional lookback, which covers the anchor
        // sample (engine.go's anchored `start` extension folds into it).
        let upper_extra = if self.smoothed { params.lookback_ms } else { 0 };
        match self.fetch.at_ms {
            Some(at) => (
                at - width - self.fetch.total_offset_ms,
                at - self.fetch.total_offset_ms + upper_extra,
            ),
            None => (
                params.start_ms - width - self.fetch.total_offset_ms,
                params.end_ms - self.fetch.total_offset_ms + upper_extra,
            ),
        }
    }

    /// Issue #917: the window a range evaluation from memory reads, `(lo,
    /// hi]`. The upper bound is the last grid step (with a governing `@`,
    /// [`SelectorSpec::fetch_window`]'s), less the offset, plus one
    /// lookback when `smoothed`; a range selector neither `anchored` nor
    /// `smoothed` reaches back its range only, every other selector as far
    /// as [`SelectorSpec::fetch_window`].
    pub fn memory_window(&self, params: &PlanParams) -> (i64, i64) {
        let (fetch_lo, fetch_hi) = self.fetch_window(params);
        let hi = match self.fetch.at_ms {
            Some(_) => fetch_hi,
            None => {
                let last = params.last_step_ms();
                let upper_extra = if self.smoothed { params.lookback_ms } else { 0 };
                last - self.fetch.total_offset_ms + upper_extra
            }
        };
        let lo = if self.range_ms.is_some() && !self.anchored && !self.smoothed {
            fetch_lo + params.lookback_ms
        } else {
            fetch_lo
        };
        (lo, hi)
    }
}

/// What a range-vector function ranges over (issue #83): a bare matrix
/// selector (the M2 shape) or a subquery. Exactly one [`SelectorSpec`]
/// per underlying selector either way — a subquery's inner selectors are
/// flattened into the plan's ordinary selector set with widened
/// [`FetchExtent`]s, never fetched per inner step (the one-fetch-per-
/// selector pushdown gate).
#[derive(Debug, Clone, PartialEq)]
pub enum RangeSource {
    Selector(SelectorId),
    Subquery(Box<SubqueryPlan>),
    /// Issue #1171: a subquery whose inner expression is read as a chart.
    Chart(Box<ChartWindow>),
}

/// Issue #1171: the window `[range:step] (offset o)? (@ t)?` over the points
/// of one of the plan's [`QueryPlan::charts`]; `chart` is its index there.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ChartWindow {
    pub chart: usize,
    pub range_ms: i64,
    pub step_ms: i64,
    pub offset_ms: i64,
    pub at_ms: Option<i64>,
}

/// Issue #1171: what stands inside a window, as a range query of its own:
/// `expr` at every moment that the window needs, for all the query's steps.
#[derive(Debug, Clone, PartialEq)]
pub struct InnerChart {
    pub expr: Expr,
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
}

impl InnerChart {
    /// Whether both have the same points. `0` and `-0` are equal, but as they
    /// are written they differ, and `x / 0` and `x / -0` do too.
    fn is_the_same(&self, other: &Self) -> bool {
        self == other && self.expr.to_string() == other.expr.to_string()
    }
}

/// A planned subquery `inner[range:step] (offset o)? (@ t)?` — only ever
/// built as a range-function argument (a bare top-level subquery stays an
/// error, mirroring the bare-`MatrixSelector` arm). `at_ms` is resolved
/// at plan time exactly like [`SelectorSpec::at_ms`]. The evaluator
/// materializes `inner` **once per query** over the epoch-anchored union
/// grid and slices each outer step's `(mint, maxt]` window from that
/// shared result (issue #83 round-2 amendment) — see
/// `eval::prepare_subquery`.
#[derive(Debug, Clone, PartialEq)]
pub struct SubqueryPlan {
    pub inner: Box<PlanExpr>,
    pub range_ms: i64,
    pub step_ms: i64,
    pub offset_ms: i64,
    pub at_ms: Option<i64>,
}

/// Range-vector functions with counter-reset correction + extrapolation
/// (`rate`/`increase`/`delta`) or last-two-samples-only (`irate`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeFn {
    Rate,
    Irate,
    Increase,
    Delta,
}

impl RangeFn {
    /// Whether the value grows with the range ([`OverTimeFn::grows_with_range`]).
    pub fn grows_with_range(self) -> bool {
        matches!(self, RangeFn::Increase)
    }
}

/// Parameterless range-window functions — every discriminant maps one
/// windowed sample slice to at most one value (`&[Sample] -> Option<f64>`,
/// [`crate::eval::functions::eval_over_time`]). The M2 five are the
/// original `*_over_time` aggregations; issue #67 (M6-04) adds the rest of
/// the range-vector surface, all sharing the exact same fetch/window
/// machinery (zero read-path change — the fetch SQL for `deriv(m[5m])` is
/// byte-identical to `sum_over_time(m[5m])`'s, pinned by
/// `tests::m6_04_range_fns_keep_the_selector_set_byte_identical`).
/// `First`/`Mad`/`TsOf*` are experimental (registry `experimental: true`)
/// — [`plan_call`] rejects them unless
/// [`PlanParams::experimental_functions`] is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverTimeFn {
    // M2.
    Avg,
    Min,
    Max,
    Sum,
    Count,
    // Issue #67 (M6-04), non-experimental.
    Stddev,
    Stdvar,
    Last,
    Present,
    Idelta,
    Resets,
    Changes,
    Deriv,
    // Issue #67 (M6-04), experimental.
    First,
    Mad,
    TsOfMin,
    TsOfMax,
    TsOfFirst,
    TsOfLast,
}

impl OverTimeFn {
    /// The registry `experimental: true` subset of the range-window
    /// surface (`registry-v3.13.json`) — gated behind
    /// [`PlanParams::experimental_functions`] in [`plan_call`].
    fn is_experimental(self) -> bool {
        matches!(
            self,
            OverTimeFn::First
                | OverTimeFn::Mad
                | OverTimeFn::TsOfMin
                | OverTimeFn::TsOfMax
                | OverTimeFn::TsOfFirst
                | OverTimeFn::TsOfLast
        )
    }

    /// Whether the series' name stays: the value is a reading as it stands.
    pub fn keeps_name(self) -> bool {
        matches!(self, OverTimeFn::Last | OverTimeFn::First)
    }

    /// Whether the value grows with the range, so that one read over a
    /// longer range than written is scaled back
    /// ([`SelectorSpec::written_scale`]).
    pub fn grows_with_range(self) -> bool {
        matches!(self, OverTimeFn::Sum)
    }
}

/// Range-window functions taking scalar parameter(s) alongside the matrix
/// selector (issue #67, M6-04): `quantile_over_time(φ, m[r])`,
/// `predict_linear(m[r], t)`, `double_exponential_smoothing(m[r], sf, tf)`
/// (the last experimental, gated like [`OverTimeFn::is_experimental`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverTimeParamFn {
    Quantile,
    PredictLinear,
    DoubleExpSmoothing,
}

/// Aggregation operators. All are pure post-fetch reductions/selections
/// over the already-fetched instant vector (identical fetch SQL to the
/// unwrapped expression — zero extra round-trips).
///
/// `Group` was historically restricted to a bare instant-vector selector
/// body (M2 code review round 1, finding 4; the shape once doubled for
/// the removed `QueryPlan::cache_answerable` fast path, issue #33) —
/// issue #69 (M6-06, the aggregation-operator completion) lifts that
/// restriction: `group()` is fully general like every other operator
/// here.
///
/// Issue #69 additions: `Stddev`/`Stdvar` compute **population** variance
/// via Welford's recurrence; `Quantile` takes a scalar φ parameter (the
/// shared upstream `quantile()` interpolation); `LimitK`/`LimitRatio` are
/// **experimental** (registry `experimental: true`, planner-gated behind
/// [`PlanParams::experimental_functions`]) and, like `Topk`/`Bottomk`,
/// select existing series **verbatim** (`__name__` kept). `count_values`
/// is deliberately NOT an `AggOp` — its parameter is a *string* (the
/// injected label name), so it plans to the dedicated
/// [`PlanExpr::CountValues`] variant instead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    Sum,
    Avg,
    Min,
    Max,
    Count,
    Group,
    Topk,
    Bottomk,
    Stddev,
    Stdvar,
    Quantile,
    LimitK,
    LimitRatio,
}

impl AggOp {
    /// Where the note that this aggregation left a native histogram out
    /// points: `topk` and `bottomk` at the aggregate itself, `whole`, the
    /// others at what it is over, `operand`. The one definition, for the
    /// evaluator and for an aggregate the database works out (issue #989 step
    /// P6b).
    pub fn noted_at(self, operand: usize, whole: usize) -> usize {
        match self {
            AggOp::Topk | AggOp::Bottomk => whole,
            _ => operand,
        }
    }
}

/// M7-A5b-i: the five single-vector-argument native-histogram accessors
/// (`histogram_fraction` takes two extra scalar args, so it is its own
/// [`PlanExpr::HistogramFraction`] variant rather than a sixth
/// discriminant here).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramAccessorFn {
    Count,
    Sum,
    Avg,
    StdDev,
    StdVar,
}

/// Elementwise vector→vector math/trig functions (issue #65, M6-02):
/// pure post-fetch transforms — every discriminant maps one input sample
/// to one output value, so the wrapped expression's selector set (and
/// therefore its fetch SQL) is byte-identical to the unwrapped one's.
/// The 23 unary discriminants take no scalar arguments; `Clamp` takes
/// two (`min`, `max`), `ClampMin`/`ClampMax` one, and `Round` one
/// (`to_nearest`, defaulted to `1` by the planner when omitted).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MathFn {
    Abs,
    Ceil,
    Floor,
    Sqrt,
    Sgn,
    Deg,
    Rad,
    Exp,
    Ln,
    Log2,
    Log10,
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Sinh,
    Cosh,
    Tanh,
    Asinh,
    Acosh,
    Atanh,
    Clamp,
    ClampMin,
    ClampMax,
    Round,
}

/// Scalar→scalar functions (issue #65, M6-02). `MaxOf`/`MinOf` are
/// experimental (registry `experimental: true`) — [`plan_call`] rejects
/// them unless [`PlanParams::experimental_functions`] is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarFn {
    Pi,
    MaxOf,
    MinOf,
}

/// The eight date/time-field functions (issue #66, M6-03): each maps a
/// unix-seconds instant to one UTC calendar/clock field, computed by the
/// pure integer civil calendar in [`crate::eval::datetime`]. All are
/// pure post-fetch transforms — the optional vector argument's selector
/// set (and therefore its fetch SQL) is byte-identical to the bare
/// expression's, and the no-argument form emits no selector at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateFn {
    Year,
    Month,
    DayOfMonth,
    DayOfWeek,
    DayOfYear,
    DaysInMonth,
    Hour,
    Minute,
}

/// `by (...)` / `without (...)` grouping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grouping {
    pub without: bool,
    pub labels: Vec<String>,
}

impl Grouping {
    /// The clause that keeps all of a series' labels.
    pub fn every_label() -> Self {
        Grouping {
            without: true,
            labels: Vec::new(),
        }
    }

    /// `by (…)` naming `__name__`: the group key then carries the metric
    /// name. The one test of it, for the evaluator's key and the pushed
    /// reads' (issue #989 step P4a2).
    pub fn keeps_name(&self) -> bool {
        !self.without && self.labels.iter().any(|l| l == "__name__")
    }
}

/// The labels of a series that its group's key keeps: the one definition,
/// for the evaluator's key ([`crate::group_key_of`]), for a pushed read's
/// numbers and for its SQL (issue #989 step P8a).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptLabels<'g> {
    /// No clause: one group.
    Nothing,
    /// `by (…)`.
    Only(&'g [String]),
    /// `without (…)`.
    AllBut(&'g [String]),
}

impl<'g> KeptLabels<'g> {
    pub fn of(grouping: Option<&'g Grouping>) -> Self {
        match grouping {
            None => KeptLabels::Nothing,
            Some(clause) if clause.without => KeptLabels::AllBut(&clause.labels),
            Some(clause) => KeptLabels::Only(&clause.labels),
        }
    }

    pub fn keeps(self, label: &str) -> bool {
        match self {
            KeptLabels::Nothing => false,
            KeptLabels::Only(names) => names.iter().any(|name| name == label),
            KeptLabels::AllBut(names) => !names.iter().any(|name| name == label),
        }
    }

    /// What two series are matched by, under `on (labels)` or `ignoring
    /// (labels)`: these of their labels, and whether their names too. The one
    /// definition, for the evaluator's match at a step and for a pair whose
    /// series are matched before they are read (issue #989 step P8b).
    pub fn matched_by(on: bool, labels: &'g [String]) -> (Self, bool) {
        if on {
            let kept = KeptLabels::Only(labels);
            (kept, kept.keeps("__name__"))
        } else {
            (KeptLabels::AllBut(labels), false)
        }
    }
}

/// Whether a matched pair's result has `label` from its own side, the "many"
/// one under `group_left (copied)` or `group_right (copied)`: a copied label
/// is the other side's to give, and an operator that changes what is measured
/// (`drops_metadata`) takes the type and the unit away. The one definition,
/// for the evaluator and for a pair whose groups are found before it is read
/// (issue #989 step P8b).
pub fn pair_keeps(copied: &[String], drops_metadata: bool, label: &str) -> bool {
    let taken = drops_metadata && crate::eval::METADATA_LABEL_KEYS.contains(&label);
    !taken && !copied.iter().any(|name| name == label)
}

/// Whether a matched pair's result has a label of this value: the reference
/// removes an empty one from every result before its identity and the
/// aggregate (issue #579 part 5, B4a). A match's key is not a result: there an
/// empty label is not an absent one. The one definition, as [`pair_keeps`].
pub fn result_has(value: &str) -> bool {
    !value.is_empty()
}

/// The metric's name a matched pair's result has, of the "many" side's and
/// the "one" side's: an operator that changes what is measured takes it away,
/// one to one it stays where the matching keeps `__name__`, and `group_left
/// (__name__)` copies the "one" side's. `copied` is `None` one to one. The one
/// definition, as [`pair_keeps`] is of the labels (issue #989 step P6b).
pub fn pair_name<'n>(
    op: BinOp,
    (on, labels): (bool, &[String]),
    copied: Option<&[String]>,
    many: Option<&'n str>,
    one: Option<&'n str>,
) -> Option<&'n str> {
    let named = |labels: &[String]| labels.iter().any(|name| name == "__name__");
    match copied {
        Some(copied) if named(copied) => one.filter(|name| result_has(name)),
        _ if op.changes_metric_schema() => None,
        None if named(labels) != on => None,
        _ => many,
    }
}

/// Binary arithmetic/comparison operators. `Atan2` (issue #70, M6-07) is
/// arithmetic-class — upstream `changesMetricSchema` (`promql/engine.go`
/// v3.13 @ 40af9c2) lists `ATAN2` alongside the six arithmetic operators,
/// so it drops `__name__` and never filters. Set operators (`and`/`or`/
/// `unless`) are not `BinOp`s at all — they plan to [`PlanExpr::SetOp`].
///
/// `TrimUpper`/`TrimLower` (issue #129) are Prometheus's experimental
/// native-histogram **trim** operators (`</` TRIM_UPPER, `>/` TRIM_LOWER,
/// `promql/parser/lex.go:470-489` at the pinned v3.13.0 conformance SHA
/// `40af9c2`) — NOT comparisons: they are deliberately excluded from the
/// vendored parser's `is_comparison_operator` (`token.rs`), which is what
/// makes `bool` parse-reject on them and exempts their scalar operands
/// from the BOOL-modifier requirement. [`Self::is_comparison`] mirrors
/// that exclusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Atan2,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    TrimUpper,
    TrimLower,
}

impl BinOp {
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge
        )
    }

    /// Whether this is a native-histogram trim operator (`</`/`>/`) —
    /// issue #129.
    pub fn is_trim(self) -> bool {
        matches!(self, BinOp::TrimUpper | BinOp::TrimLower)
    }

    /// Upstream `changesMetricSchema` (`promql/engine.go:4407-4414`,
    /// pinned `40af9c2`): whether the operator computes a new value and so
    /// drops `__name__` (and other metadata) immediately — the six
    /// arithmetic operators plus `atan2`. Comparisons and the trim
    /// operators are excluded (a trim's result stays "the same metric,
    /// filtered/reshaped" for naming purposes, exactly like a filter-mode
    /// comparison).
    pub fn changes_metric_schema(self) -> bool {
        matches!(
            self,
            BinOp::Add
                | BinOp::Sub
                | BinOp::Mul
                | BinOp::Div
                | BinOp::Mod
                | BinOp::Pow
                | BinOp::Atan2
        )
    }

    /// M7-A5b-iii: the operator's canonical text — upstream
    /// `parser.ItemTypeStr[op]` (`promql/parser/lex.go`), the operand-type
    /// text `NewIncompatibleTypesInBinOpInfo`/
    /// `NewIncompatibleBucketLayoutInBinOpWarning` embed.
    pub fn item_type_str(self) -> &'static str {
        match self {
            BinOp::Add => "+",
            BinOp::Sub => "-",
            BinOp::Mul => "*",
            BinOp::Div => "/",
            BinOp::Mod => "%",
            BinOp::Pow => "^",
            BinOp::Atan2 => "atan2",
            BinOp::Eq => "==",
            BinOp::Ne => "!=",
            BinOp::Lt => "<",
            BinOp::Le => "<=",
            BinOp::Gt => ">",
            BinOp::Ge => ">=",
            BinOp::TrimUpper => "</",
            BinOp::TrimLower => ">/",
        }
    }
}

/// Set operators (issue #70, M6-07): verbatim-passthrough set membership
/// on the [`Matching`] signature — never a computed value, never a label
/// reduction, never a `__name__` drop (upstream `VectorAnd`/`VectorOr`/
/// `VectorUnless` copy the surviving element unchanged).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOp {
    And,
    Or,
    Unless,
}

/// Vector-matching cardinality for [`PlanExpr::Binary`] (issue #70,
/// M6-07). `Left`/`Right` carry the `group_left(...)`/`group_right(...)`
/// include labels — additional labels copied to the output **from the
/// "one" side** (deleted when absent there).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Group {
    OneToOne,
    Left(Vec<String>),
    Right(Vec<String>),
}

/// The experimental `fill`/`fill_left`/`fill_right` binary-operator
/// modifier values (issue #70, M6-07; upstream feature-flagged behind
/// `EnableBinopFillModifiers`, mirrored here behind
/// [`PlanParams::experimental_functions`]): a missing operand for a match
/// group is substituted by its side's fill value; `None` = no filling for
/// that side (`fill(v)` sets both). `lhs`/`rhs` are **source-text operand
/// sides**, but the evaluator applies them positionally AFTER its
/// `group_right` operand swap (upstream-exact) — so under `group_right`,
/// `fill_left` effectively fills the source-RHS/many side (pinned by
/// `fill-modifier.test`'s `group_right fill_left(1)` case).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct FillValues {
    pub lhs: Option<f64>,
    pub rhs: Option<f64>,
}

/// Vector-vector matching mode. The default (no `on`/`ignoring` clause)
/// behaves identically to an empty `ignoring()` — match on the full label
/// set — so it is represented uniformly rather than as a separate case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matching {
    /// `true` = `on (labels)`; `false` = `ignoring (labels)` (or the
    /// default, with `labels` empty).
    pub on: bool,
    pub labels: Vec<String>,
}

impl Matching {
    fn default_ignoring_none() -> Self {
        Matching {
            on: false,
            labels: Vec::new(),
        }
    }
}

/// The typed evaluator IR [`crate::eval::evaluate`] walks. Boxed
/// recursion — a query's AST depth is bounded by the input text length, so
/// stack growth is not a practical concern at PromQL query sizes.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanExpr {
    /// An instant-vector selector — [`crate::eval::staleness`] resolves
    /// one sample per series per step from the selector's fetched samples.
    Selector(SelectorId),
    /// Issue #154 (owner-approved): the top-level matrix selector of an
    /// INSTANT query (`foo[5m]`) — the raw windowed samples as a matrix,
    /// Prometheus's instant-API behaviour (upstream `matrixSelector`,
    /// engine.go:2805-2872 at the pin). ROOT-ONLY: built exclusively by
    /// [`plan`]'s pre-`plan_expr` lift (the `Expr::StringLiteral` carve-
    /// out pattern), never by [`plan_expr`], whose nested rejection
    /// stands; range-shaped params keep the type error. The fetch is the
    /// identical [`SelectorSpec`] pushdown as `rate()`'s range source —
    /// no new SQL shape, no extra round trip.
    RangeVector {
        source: RangeSource,
    },
    RangeFn {
        func: RangeFn,
        /// Issue #83: a bare matrix selector or a subquery.
        source: RangeSource,
        /// Issue #128: start byte offset of the call's first argument —
        /// upstream passes `args[0].PositionRange()` to every annotation
        /// this family emits (`functions.go:385,459,486,612-696`;
        /// `irate`/`idelta`'s `args.PositionRange()` ≡ args[0] for one
        /// argument, `ast.go:519`).
        arg0_start: usize,
    },
    OverTime {
        func: OverTimeFn,
        source: RangeSource,
        /// Issue #128: start byte offset of the call's first argument
        /// (`args[0].PositionRange()` at every over-time emission site —
        /// `functions.go:936,959,1154,1192-1195,1262,1378,1465,
        /// 1504-1526,1560,1612,1903-1938`).
        arg0_start: usize,
    },
    /// Issue #67 (M6-04): a parameterized range-window function. `args`
    /// carries the scalar parameter expression(s) in registry order —
    /// exactly one for `Quantile` (φ) and `PredictLinear` (t seconds),
    /// two for `DoubleExpSmoothing` (sf, tf); planner-enforced arity, the
    /// evaluator re-checks structurally (a descriptive error, never a
    /// panic — the `MathFn` pattern).
    OverTimeParam {
        func: OverTimeParamFn,
        source: RangeSource,
        args: Vec<Box<PlanExpr>>,
        /// Issue #128: start byte offset of the call's FIRST argument as
        /// written — uniformly `args[0].PositionRange()` upstream:
        /// `quantile_over_time`'s φ (`functions.go:1590,1593`),
        /// `predict_linear`/`double_exponential_smoothing`'s range arg.
        arg0_start: usize,
    },
    /// Issue #67 (M6-04): `absent_over_time(m[r])` — emits one synthetic
    /// series (value `1`, labels ported from upstream
    /// `createLabelsForAbsentFunction`, see the evaluator arm) iff every
    /// matched series' window is empty at the step; an empty vector
    /// otherwise. A subquery source (issue #83) synthesizes the **empty**
    /// label set (upstream's matcher walk only applies to a vector-
    /// selector argument).
    AbsentOverTime {
        source: RangeSource,
    },
    /// Issue #68 (M6-05): `absent(v)` — the instant-vector counterpart of
    /// [`PlanExpr::AbsentOverTime`]. When the (paren-stripped) argument is
    /// a bare vector selector, `selector` carries its id so the evaluator
    /// can synthesize labels from the matchers (the shared
    /// `createLabelsForAbsentFunction` walk); any computed argument plans
    /// normally with `selector: None` (empty synthetic label set).
    Absent {
        arg: Box<PlanExpr>,
        selector: Option<SelectorId>,
    },
    /// Issue #68 (M6-05): `sort(v)`/`sort_desc(v)` — a pure pass-through
    /// reorder (value order, NaN last in both directions). Ordering is
    /// observable for instant queries only.
    Sort {
        descending: bool,
        arg: Box<PlanExpr>,
        /// Issue #128: start byte offset of the `sort`/`sort_desc` call —
        /// `e.PositionRange()` of the Call at the range-query warning
        /// site (`engine.go:2167`).
        call_pos: usize,
    },
    /// Issue #68 (M6-05, experimental): `sort_by_label(v, names…)`/
    /// `sort_by_label_desc(v, names…)` — natural (numeric-aware) label
    /// collation in argument order, full-label-set tie-break.
    SortByLabel {
        descending: bool,
        labels: Vec<String>,
        arg: Box<PlanExpr>,
        /// Issue #128: start byte offset of the call — see
        /// [`PlanExpr::Sort::call_pos`].
        call_pos: usize,
    },
    /// Issue #68 (M6-05): `label_replace(v, dst, replacement, src,
    /// regex)`. `regex` is compiled once, at plan time, with upstream's
    /// exact `^(?s:…)$` dot-all anchoring, and every evaluation step uses
    /// that compiled pattern (issue #614); `dst` name validity is checked
    /// at plan time too (both mirror upstream funcLabelReplace's
    /// before-the-loop checks, so they error even over an empty selection).
    LabelReplace {
        arg: Box<PlanExpr>,
        dst: String,
        replacement: String,
        src: String,
        regex: crate::eval::labels::LabelReplaceRegex,
        /// Issue #964 part 3a: the node keeps its outputs from step to step:
        /// neither `src` nor `dst` is `__name__`, and `arg` returns the same
        /// label set for a series at every step ([`address_stable`]).
        keep: bool,
    },
    /// Issue #68 (M6-05): `label_join(v, dst, separator, src…)`. `dst`
    /// and every `src` name are validated at plan time (upstream
    /// funcLabelJoin's own order).
    LabelJoin {
        arg: Box<PlanExpr>,
        dst: String,
        separator: String,
        src_labels: Vec<String>,
    },
    HistogramQuantile {
        quantile: Box<PlanExpr>,
        expr: Box<PlanExpr>,
        /// Issue #128: start byte offset of args[0] (the φ expression) —
        /// the invalid-quantile warning and the native NaN result/skew
        /// infos (`functions.go:2084,2098,2136`).
        q_pos: usize,
        /// Issue #128: start byte offset of args[1] (the vector) — the
        /// forced-monotonicity info (`functions.go:2116`) and
        /// `resetHistograms`' bad-bucket/mixed-classic-native warnings
        /// (`functions.go:2087`; `engine.go:1336-1365`).
        vec_pos: usize,
    },
    /// Issue #153: `histogram_quantiles(v, label, q0, qs…)` — the
    /// experimental multi-quantile variant (`parser/functions.go:214-220`,
    /// `funcHistogramQuantiles` `functions.go:2141-2214`). Partitions the
    /// input ONCE and loops the quantiles over the same native/classic
    /// primitives the singular [`PlanExpr::HistogramQuantile`] uses,
    /// setting `label` on each output sample to the OpenMetrics-formatted
    /// quantile value.
    HistogramQuantiles {
        /// Arg 0 (vector) — planned FIRST (selector source order).
        expr: Box<PlanExpr>,
        /// Arg 1 — a string literal, extracted at plan time.
        label: String,
        /// Args 2.. — 1..=10 scalar expressions, source order.
        quantiles: Vec<Box<PlanExpr>>,
        /// Issue #128: start byte offset of args[0] (the vector) —
        /// `resetHistograms` and the native-quantile annos
        /// (`functions.go:2158,2168,2180`).
        vec_pos: usize,
        /// Issue #128: start byte offset of args[1] (the string label) —
        /// the forced-monotonicity info uses the STRING-LABEL argument's
        /// position (`functions.go:2198`).
        label_pos: usize,
        /// Issue #128: start byte offsets of args[2+i], aligned 1:1 with
        /// `quantiles` — the per-quantile invalid-quantile warnings
        /// (`functions.go:2164` via `validateQuantile(q, args[i])`).
        q_pos: Vec<usize>,
    },
    /// M7-A5b-i: the single-vector-argument native-histogram accessors
    /// (`histogram_count`/`_sum`/`_avg`/`_stddev`/`_stdvar`,
    /// `functions.go` `simpleHistogramFunc`/`histogramVariance`). Each
    /// silently drops a float-valued input sample (upstream: "process only
    /// histogram samples") and drops the metric name on output (`DropName:
    /// true`, mirroring [`PlanExpr::HistogramQuantile`]).
    HistogramAccessor {
        func: HistogramAccessorFn,
        arg: Box<PlanExpr>,
    },
    /// M7-A5b-i: `histogram_fraction(lower, upper, v)` — dispatches per
    /// sample like [`PlanExpr::HistogramQuantile`] (native histogram vs
    /// classic `le`-labelled float), `functions.go` `funcHistogramFraction`.
    HistogramFraction {
        lower: Box<PlanExpr>,
        upper: Box<PlanExpr>,
        expr: Box<PlanExpr>,
        /// Issue #128: start byte offset of args[0] (lower) — the NaN
        /// info from `HistogramFraction` (`functions.go:2047`).
        lower_pos: usize,
        /// Issue #128: start byte offset of args[2] (the vector) —
        /// `resetHistograms` (`functions.go:2036`).
        vec_pos: usize,
    },
    Aggregate {
        op: AggOp,
        expr: Box<PlanExpr>,
        /// `topk`/`bottomk`/`limitk`'s `k`, `quantile`'s φ, or
        /// `limit_ratio`'s `r` — always a scalar expression.
        param: Option<Box<PlanExpr>>,
        grouping: Option<Grouping>,
        /// Issue #128: start byte offset of the aggregated inner
        /// expression — `e.Expr.PositionRange()` at the ignored-histogram
        /// /mixed-floats-agg/collision/mismatched sites
        /// (`engine.go:3630-3940`).
        expr_pos: usize,
        /// Issue #128: start byte offset of the parameter expression —
        /// `e.Param.PositionRange()` at the quantile/ratio warnings
        /// (`engine.go:1657-1672`). `None` iff `param` is `None`.
        param_pos: Option<usize>,
        /// Issue #128: start byte offset of the WHOLE aggregate
        /// expression — `e.PosRange` at the `topk`/`bottomk`/`limitk`
        /// ignored-histogram sites (`engine.go:4036-4077`).
        self_pos: usize,
    },
    /// Issue #69 (M6-06): `count_values(label, v)` — the one aggregation
    /// whose parameter is a *string* (the injected value-label name), so
    /// it cannot share [`PlanExpr::Aggregate`]'s scalar `param` slot. The
    /// label name is validated at plan time (`invalid label name "…"` —
    /// mirroring the label-function dst checks); `label == "__name__"`
    /// routes to the metric-name channel in the evaluator, never a
    /// `Labels` entry.
    CountValues {
        label: String,
        expr: Box<PlanExpr>,
        grouping: Option<Grouping>,
    },
    /// `compare(first, second)` (issue #873): the labels that set the series
    /// of `first` that have a partner in `second` apart from the others. Only
    /// the database works it out, so the evaluator reads neither argument.
    Compare {
        first: Box<PlanExpr>,
        second: Box<PlanExpr>,
        /// Start byte offsets: of the call, which the node's answer is found
        /// by, and of each argument, for the notes about it.
        self_pos: usize,
        first_pos: usize,
        second_pos: usize,
    },
    Binary {
        op: BinOp,
        lhs: Box<PlanExpr>,
        rhs: Box<PlanExpr>,
        bool_modifier: bool,
        /// Whether an operand is a number, by the parser's type: then the
        /// matching below is the default one, and says nothing.
        scalar_operand: bool,
        matching: Matching,
        /// Issue #70 (M6-07): one-to-one (the M2 default) or the
        /// `group_left`/`group_right` many-to-one cardinality with its
        /// include labels.
        group: Group,
        /// Issue #70 (M6-07): the experimental fill modifier values —
        /// always [`FillValues::default`] (no filling) unless
        /// [`PlanParams::experimental_functions`] is set.
        fill: FillValues,
        /// Issue #128: start byte offset of the whole binary expression
        /// (≡ its LHS start) — `e.PositionRange()` at every binop
        /// annotation site (`engine.go:2506-2519` →
        /// `vectorElemBinop` `:3488-3552`, hist add/sub `:4346,4362`).
        pos_start: usize,
    },
    /// Issue #70 (M6-07): `and`/`or`/`unless` — set membership on the
    /// matching signature, both operands instant vectors (the vendored
    /// parser rejects a scalar operand at parse time). No `bool`, no
    /// `group_*`, no `fill` (all parser- or plan-rejected per upstream
    /// parse.go).
    SetOp {
        op: SetOp,
        lhs: Box<PlanExpr>,
        rhs: Box<PlanExpr>,
        matching: Matching,
    },
    /// Issue #65 (M6-02): an elementwise math/trig function over a vector
    /// expression. `scalar_args` carries exactly the argument count
    /// [`MathFn`]'s doc pins per discriminant (planner-enforced arity —
    /// the evaluator re-checks structurally and returns
    /// [`PromqlError::Unsupported`] on the impossible mismatch, never
    /// panics).
    MathFn {
        func: MathFn,
        arg: Box<PlanExpr>,
        scalar_args: Vec<Box<PlanExpr>>,
    },
    /// Issue #65 (M6-02): a scalar→scalar function. `args` is empty for
    /// `Pi`, two scalar expressions for `MaxOf`/`MinOf`.
    ScalarFn {
        func: ScalarFn,
        args: Vec<Box<PlanExpr>>,
    },
    /// Issue #66 (M6-03): `time()` — the evaluation step time as a scalar
    /// (`t_ms / 1000` seconds, varying per step in a range query). Emits
    /// no selector.
    Time,
    /// Issue #66 (M6-03): one of the eight date/time-field functions.
    /// `arg: None` is the upstream no-argument default (the field of the
    /// evaluation step time — `vector(time())` semantics); `Some` applies
    /// the field per element, reading each element's **value** as unix
    /// seconds.
    DateFn {
        func: DateFn,
        arg: Option<Box<PlanExpr>>,
    },
    /// Issue #66 (M6-03): `timestamp(v)`. Prometheus special-cases a
    /// (paren-stripped) **bare vector selector** argument to return each
    /// series' real sample timestamp — `bare_selector` carries that
    /// selector's id, and the evaluator reads
    /// `staleness::instant_value(...).t_ms` directly instead of the step
    /// time. Every computed argument (`timestamp(m+0)`,
    /// `timestamp(abs(m))`, nested `timestamp(timestamp(m))`, ...) takes
    /// the `None` branch: each output element carries the evaluation
    /// step time (upstream `at_modifier.test`'s own contrast).
    Timestamp {
        arg: Box<PlanExpr>,
        bare_selector: Option<SelectorId>,
    },
    /// Issue #66 (M6-03): `scalar(v)` — the single element's value when
    /// the vector has exactly one element, `NaN` otherwise (including
    /// empty).
    ScalarOf {
        arg: Box<PlanExpr>,
    },
    /// Issue #66 (M6-03): `vector(s)` — a one-element instant vector with
    /// the empty label set. Emits no selector of its own.
    VectorOf {
        arg: Box<PlanExpr>,
    },
    /// Issue #82 (M6-05b, experimental): `info(v [, data-selector])` —
    /// the metadata-join. The info-family fetch is ONE ordinary synthetic
    /// [`SelectorSpec`] (`info_selector`, flattened into
    /// `plan.selectors` like any other instant selector: effective
    /// `__name__` matchers in the `metric_name`/`name_matchers` channels,
    /// arg1's non-name matchers pushed into `matchers`, `offset`/`@`
    /// copied from arg0's first selector — upstream `infoSelectHints`'s
    /// first-selector rule), so the fetch layers resolve it with zero
    /// special-casing and no new SQL shape. The join itself is
    /// [`crate::eval::info::combine`], driven by the horizon-wide
    /// identifying-label narrowing `eval::prepare_info` reconstructs.
    Info {
        base: Box<PlanExpr>,
        info_selector: SelectorId,
        /// The effective `__name__` matchers (post
        /// [`crate::eval::info::effective_info_name_matchers`]): the
        /// eligibility filter for both "ignore this base series" and
        /// "this fetched series is a valid info source".
        name_matchers: Vec<LabelMatcher>,
        /// arg1's non-`__name__` matchers grouped by label name; drives
        /// the client-side include/conflict/empty-fallback logic.
        /// `__name__` never appears here (the structural
        /// `removeNameFromDataLabelMatchers` port — it selects the info
        /// family, it is not a data label).
        data_matchers: Vec<(String, Vec<LabelMatcher>)>,
    },
    Scalar(f64),
    /// Issue #86 (M6-08d): a **top-level** string-literal query (`"Foo"`,
    /// `("Foo")` — parens are transparent). Only ever the plan ROOT:
    /// [`plan`] lifts it before `plan_expr` runs, so no other variant can
    /// contain one; nested string literals stay routed through the
    /// dedicated string-argument extractors (`plan_string_arg`) and are
    /// otherwise rejected by `plan_expr` exactly as before. Instant
    /// queries only — upstream rejects a string-typed range query
    /// ("invalid expression type ... for range query"), mirrored as a
    /// plan-time rejection.
    StringLiteral(String),
}

/// A parsed query, planned against `params`.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryPlan {
    pub root: PlanExpr,
    pub selectors: Vec<SelectorSpec>,
    pub params: PlanParams,
    /// Issue #778: a duration expression (`range()`, `step()`, arithmetic in
    /// a range, offset or subquery field) was planned. Such a query reads
    /// the request's own span, so the read cache refuses it.
    pub uses_duration_expr: bool,
    /// Issue #964 part 3a: a range query holding a node that keeps its
    /// matching or `label_replace` work from step to step. Evaluation picks
    /// its evaluator from this before anything else runs.
    pub match_nodes: bool,
    /// Issue #1171: the charts that the query's [`RangeSource::Chart`]s read,
    /// in the order of the query, equal ones once. Empty in a plan of
    /// [`plan`].
    pub charts: Box<[InnerChart]>,
    /// Issue #1171: [`plan_with_charts`] gives this query a chart.
    pub can_chart: bool,
    /// Issue #1171: this is the plan of an [`InnerChart`], from
    /// [`plan_chart`]. It is read as it is written, and its series keep the names that
    /// the end of a query takes away.
    pub inner: bool,
}

// Issue #33 architect adjudication (superseding #31's ratified zero-
// ClickHouse `count`/`group` AC and #40's instant-only narrowing of it):
// `QueryPlan::cache_answerable`/`CacheAnswerable` — the structural
// predicate that used to let `pulsus-read`'s `MetricsEngine` answer
// `count`/`group` straight from the label cache — are deleted, not merely
// left unused. The differential proved live that the cache's activity-
// *bucket* granularity (1h) cannot distinguish "had a sample within the
// 5-minute PromQL staleness lookback" from "active somewhere in an
// up-to-24h-old 1-hour bucket" (`count(mem_usage_bytes{service="svc-0"})`:
// this engine returned 69 including 12 series silent for over 5 minutes,
// Prometheus correctly returned 57) — no eligibility/age check on the
// cache itself can close that per-series granularity gap. A predicate that
// can never be lookback-correct is a latent trap for a future caller, not
// a dormant optimization worth keeping around; every `count`/`group` query
// now always resolves -> fetches `metric_samples` -> evaluates, where the
// evaluator applies the real 5-minute lookback per step
// (`pulsus-read`'s `MetricsEngine::query_inner`).

/// The enclosing-subquery fetch context threaded through the walk (issue
/// #83): saved/replaced around [`plan_subquery`]'s inner-expression walk
/// and folded into every pushed selector's [`FetchExtent`] (unless the
/// selector's own `@` dominates). Mirrors [`FetchExtent`]'s field
/// semantics exactly.
#[derive(Debug, Clone, Copy, Default)]
struct SubqueryCtx {
    at_ms: Option<i64>,
    extra_range_ms: i64,
    total_offset_ms: i64,
}

/// Planner state: accumulates flattened selectors while recursively
/// walking the AST. Carries `start_ms`/`end_ms` from [`PlanParams`] for
/// plan-time `@ start()`/`@ end()` resolution (issue #83), plus the
/// enclosing-subquery fetch context and nesting depth.
struct Planner {
    selectors: Vec<SelectorSpec>,
    /// [`PlanParams::experimental_functions`], carried into
    /// [`plan_call`]'s `max_of`/`min_of` gate and issue #84's
    /// duration-expression gate ([`gate_duration_expr`]).
    experimental: bool,
    /// [`PlanParams::start_ms`]/[`PlanParams::end_ms`] — `@ start()` and
    /// `@ end()` resolve against these (for an instant query both are the
    /// eval time, upstream's own rule).
    start_ms: i64,
    end_ms: i64,
    /// [`PlanParams::step_ms`] — issue #84: `step()` in a duration
    /// expression resolves to this (0 for an instant query, upstream's
    /// own rule).
    step_ms: i64,
    ctx: SubqueryCtx,
    subquery_depth: usize,
    /// Issue #778: set when a duration expression is planned
    /// ([`QueryPlan::uses_duration_expr`]). A `Cell` because the subquery
    /// fields are resolved through `&Planner`.
    uses_duration_expr: std::cell::Cell<bool>,
    /// Issue #964 part 3a: [`QueryPlan::match_nodes`] before the range test.
    match_nodes: bool,
    /// Issue #1171: the selectors walked, with those that are a chart's.
    selectors_walked: usize,
    /// Issue #1171: when what is being walked is worked out, if that is known.
    moments: Option<Moments>,
    charts: Charts,
    /// Issue #1171: what was walked means the whole request's times, which a
    /// chart of its own would take for its own: `start()`, `end()`, `range()`
    /// or `step()`, behind an `@` or in a duration too. A `Cell` because the
    /// fields are resolved through `&Planner`.
    request_time: std::cell::Cell<bool>,
}

/// Issue #1171: what the planner knows of the query's charts.
#[derive(Default)]
struct Charts {
    /// Whether windows get theirs ([`plan_with_charts`]).
    wanted: bool,
    made: Vec<InnerChart>,
    /// Whether a window was found that has one, wanted or not.
    possible: bool,
    /// Whether the query has a `compare()`.
    compares: bool,
}

impl Planner {
    fn new(params: &PlanParams, with_charts: bool) -> Self {
        Planner {
            selectors: Vec::new(),
            experimental: params.experimental_functions,
            start_ms: params.start_ms,
            end_ms: params.end_ms,
            step_ms: params.step_ms,
            ctx: SubqueryCtx::default(),
            subquery_depth: 0,
            uses_duration_expr: std::cell::Cell::new(false),
            match_nodes: false,
            selectors_walked: 0,
            moments: Some(Moments::every(
                params.step_ms,
                params.start_ms,
                params.last_step_ms(),
            )),
            charts: Charts {
                wanted: with_charts,
                ..Charts::default()
            },
            request_time: std::cell::Cell::new(false),
        }
    }

    /// Issue #778: records that `expr` is a duration expression, if it is one,
    /// and (issue #1171) whether it is worked out from the request.
    fn note_duration_expr(&self, expr: &Option<DurationExpr>) {
        if let Some(duration) = expr {
            self.uses_duration_expr.set(true);
            if reads_the_request(duration) {
                self.request_time.set(true);
            }
        }
    }

    /// `info_family` (issue #82, retroactive re-review v4 Δ1): `true`
    /// only from `plan_info`'s single call site — marks the synthetic
    /// `*_info` metadata-family selector for the reader's
    /// pre-materialization cardinality cap. The
    /// `gate_duration_expr`/`experimental` precedent for a plain `bool`
    /// param on a narrow, internal, few-call-site helper.
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)] // internal builder; mirrors SelectorSpec's fields
    fn push_selector(
        &mut self,
        metric_name: Option<String>,
        name_matchers: Vec<LabelMatcher>,
        matchers: Vec<LabelMatcher>,
        range_ms: Option<i64>,
        offset_ms: i64,
        at_ms: Option<i64>,
        info_family: bool,
        anchored: bool,
        smoothed: bool,
        pos_start: usize,
    ) -> SelectorId {
        // Own `@` dominates and discards the accumulated subquery context
        // (the sub-tree is step-invariant at that fixed time); otherwise
        // the enclosing context governs and the selector's own offset
        // stacks onto it.
        let fetch = match at_ms {
            Some(at) => FetchExtent {
                at_ms: Some(at),
                extra_range_ms: 0,
                total_offset_ms: offset_ms,
            },
            None => FetchExtent {
                at_ms: self.ctx.at_ms,
                extra_range_ms: self.ctx.extra_range_ms,
                total_offset_ms: self.ctx.total_offset_ms + offset_ms,
            },
        };
        self.selectors_walked += 1;
        let id = self.selectors.len();
        self.selectors.push(SelectorSpec {
            id,
            metric_name,
            name_matchers,
            matchers,
            range_ms,
            offset_ms,
            at_ms,
            fetch,
            info_family,
            // Issue #125: assigned by the post-plan pass
            // ([`detect_histogram_stats`]) once the whole tree exists —
            // the flag depends on the selector's ANCESTORS.
            histogram_stats: false,
            anchored,
            smoothed,
            pos_start,
            // Issue #18 part B: assigned by the post-plan pass
            // ([`assign_rollup_use`]) once the whole tree exists.
            rollup_use: None,
            in_subquery: self.subquery_depth > 0,
            written_range_ms: range_ms,
            fill: None,
        });
        id
    }

    /// Issue #84: `range()` resolves to the query range, `end - start`
    /// (0 for an instant query, upstream's own rule).
    fn query_range_ms(&self) -> i64 {
        self.end_ms - self.start_ms
    }

    /// Issue #84: the concrete offset — the resolved duration expression
    /// when one was written (negative permitted, upstream
    /// `calculateDuration(_, true)`), else the parser-folded literal.
    /// Callers gate `expr` first ([`gate_duration_expr`]).
    fn resolve_offset_ms(
        &self,
        offset: &Option<Offset>,
        expr: &Option<DurationExpr>,
    ) -> Result<i64, PromqlError> {
        match expr {
            Some(e) => resolve_duration_expr(e, self.step_ms, self.query_range_ms(), true),
            None => Ok(offset_ms(offset)),
        }
    }

    /// Issue #84: the concrete range/step width — the resolved duration
    /// expression when one was written (must be positive), else the
    /// parser-folded literal. Callers gate `expr` first.
    fn resolve_range_ms(
        &self,
        range: std::time::Duration,
        expr: &Option<DurationExpr>,
    ) -> Result<i64, PromqlError> {
        match expr {
            Some(e) => resolve_duration_expr(e, self.step_ms, self.query_range_ms(), false),
            None => Ok(duration_ms(range)),
        }
    }

    /// Resolves an `@` modifier to absolute milliseconds at plan time.
    /// The parser pre-rounds a literal to whole ms (`@ 1.234` →
    /// `1234 ms`); a pre-epoch literal round-trips through the
    /// `SystemTime` error's own duration (upstream permits negative `@`).
    fn resolve_at(&self, at: &Option<parser::AtModifier>) -> Option<i64> {
        at.as_ref().map(|modifier| match modifier {
            parser::AtModifier::Start => {
                self.request_time.set(true);
                self.start_ms
            }
            parser::AtModifier::End => {
                self.request_time.set(true);
                self.end_ms
            }
            parser::AtModifier::At(st) => match st.duration_since(std::time::UNIX_EPOCH) {
                Ok(d) => d.as_millis() as i64,
                Err(e) => -(e.duration().as_millis() as i64),
            },
        })
    }
}

/// [`plan`], with what stands inside a window of three hours or more read as
/// a chart of its own ([`QueryPlan::charts`], issue #1171).
pub fn plan_with_charts(expr: &Expr, params: PlanParams) -> Result<QueryPlan, PromqlError> {
    let planned = plan_with(expr, params, true)?;
    // What refuses a `compare()` over or in a window does so before anything
    // is read: such a query has no chart anywhere.
    if planned.can_chart || planned.charts.is_empty() {
        return Ok(planned);
    }
    plan(expr, params)
}

/// The plan of an [`InnerChart`]: `expr` over the chart's own moments, with the
/// charts that stand inside its windows.
pub fn plan_chart(expr: &Expr, params: PlanParams) -> Result<QueryPlan, PromqlError> {
    let mut planned = plan_with_charts(expr, params)?;
    planned.inner = true;
    // In a subquery's path the buckets are kept ([`detect_histogram_stats`]),
    // and a chart is always in one. The samples are read, as they are under
    // such a function anywhere.
    for spec in &mut planned.selectors {
        if std::mem::take(&mut spec.histogram_stats) {
            spec.rollup_use = None;
        }
    }
    Ok(planned)
}

/// Plans `expr` into a [`QueryPlan`] against `params`.
pub fn plan(expr: &Expr, params: PlanParams) -> Result<QueryPlan, PromqlError> {
    plan_with(expr, params, false)
}

fn plan_with(expr: &Expr, params: PlanParams, with_charts: bool) -> Result<QueryPlan, PromqlError> {
    // Issue #86 (M6-08d): a TOP-LEVEL string literal is a valid instant
    // query (`"Foo"` → `resultType:"string"`; the vendored
    // `literals.test` `expect string` cases). Lifted here — before
    // `plan_expr`, which keeps rejecting nested string literals — with
    // parens stripped (upstream's parser treats them as transparent).
    // Range queries stay rejected: upstream errors with `invalid
    // expression type "string" for range query` at query construction.
    {
        let mut stripped = expr;
        while let Expr::Paren(paren) = stripped {
            stripped = &paren.expr;
        }
        if let Expr::StringLiteral(literal) = stripped {
            if params.step_ms != 0 {
                return Err(unsupported(
                    "invalid expression type \"string\" for range query",
                ));
            }
            return Ok(QueryPlan {
                root: PlanExpr::StringLiteral(literal.val.clone()),
                selectors: Vec::new(),
                params,
                uses_duration_expr: false,
                match_nodes: false,
                charts: Box::default(),
                can_chart: false,
                inner: false,
            });
        }
        // Issue #154 (owner-approved): a TOP-LEVEL matrix selector of an
        // INSTANT query is valid — the raw windowed samples as a matrix
        // (Prometheus's instant API returns `resultType:"matrix"` for
        // `foo[5m]`). Same root-only lift pattern as the string literal
        // above: parens stripped, `plan_expr`'s nested rejection
        // retained, and a range-shaped query falls through to that same
        // type error (upstream rejects a range query over a range
        // vector at query construction).
        if let Expr::MatrixSelector(ms) = stripped
            && params.step_ms == 0
        {
            let mut planner = Planner::new(&params, false);
            // Directly through the matrix-selector planner — the
            // identical `SelectorSpec` fetch/pushdown as `rate()`'s
            // argument (the experimental gate inside still fires
            // first, so gate-off behaviour is unchanged).
            //
            // Issue #166: an extended (anchored/smoothed) BARE root
            // is EVALUATED, not rejected — the pinned oracle's
            // `matrixSelector` widens the fetch by lookback and runs
            // `extendFloats` boundary interpolation (engine.go:
            // 2806-2872, 4841-4877 at 40af9c2), erroring per series
            // on histogram points (:2849-2857); see `eval::
            // eval_range_vector_root` and `eval::extended::
            // extend_floats`. The #150 allow-list
            // (`check_extended_allow_list`) is deliberately skipped
            // for the root only — upstream's check hangs off the
            // ENCLOSING range function (engine.go:2192-2201), which
            // a bare root doesn't have; every function-argument
            // caller of `plan_range_source` keeps it.
            let id = plan_matrix_selector_id(&mut planner, ms)?;
            let source = RangeSource::Selector(id);
            let uses_duration_expr = planner.uses_duration_expr.get();
            let mut selectors = planner.selectors;
            let root = PlanExpr::RangeVector { source };
            detect_histogram_stats(&root, &mut selectors);
            assign_rollup_use(&root, &mut selectors);
            return Ok(QueryPlan {
                root,
                selectors,
                params,
                uses_duration_expr,
                match_nodes: false,
                charts: Box::default(),
                can_chart: false,
                inner: false,
            });
        }
    }

    let mut planner = Planner::new(&params, with_charts);
    let root = plan_expr(&mut planner, expr)?;
    let uses_duration_expr = planner.uses_duration_expr.get();
    let match_nodes = planner.match_nodes && params.step_ms > 0;
    let Charts {
        made: charts,
        possible,
        compares,
        ..
    } = planner.charts;
    let mut selectors = planner.selectors;
    detect_histogram_stats(&root, &mut selectors);
    assign_rollup_use(&root, &mut selectors);
    Ok(QueryPlan {
        root,
        selectors,
        params,
        uses_duration_expr,
        match_nodes,
        charts: charts.into(),
        can_chart: possible && !compares,
        inner: false,
    })
}

/// Issue #125: the post-plan pass mirroring the pin's
/// `detectHistogramStatsDecoding` (`engine.go:4647-4696`). The pin walks
/// each vector selector's ancestor path innermost-out: a subquery ⇒
/// `false` and stop; a `histogram_count`/`histogram_sum`/`histogram_avg`
/// call ⇒ `true`, keep scanning; a `histogram_quantile`/
/// `histogram_quantiles`/`histogram_fraction` call ⇒ `false` and stop.
/// Because every stop rule assigns `false`, the walk's fixpoint is
/// exactly: flagged ⟺ (some stats accessor is an ancestor) AND (no
/// subquery/whole-histogram ancestor anywhere on the path) — computed
/// here top-down with two carried booleans. `histogram_stddev`/`stdvar`
/// do NOT enable (the pin's list is count/sum/avg only); the pin's
/// `BinaryExpr` `TRIM_UPPER`/`TRIM_LOWER` stop rule IS ported (issue #129
/// added `</`/`>/` to this grammar — trimming depends on buckets).
fn detect_histogram_stats(root: &PlanExpr, selectors: &mut [SelectorSpec]) {
    fn mark_source(
        source: &RangeSource,
        in_accessor: bool,
        in_stop: bool,
        selectors: &mut [SelectorSpec],
    ) {
        match source {
            RangeSource::Selector(id) => {
                if let Some(spec) = selectors.get_mut(*id) {
                    spec.histogram_stats = in_accessor && !in_stop;
                }
            }
            // "If we ever see a subquery in the path, we will not skip
            // the buckets. We need the buckets for correct counter reset
            // detection." (`engine.go:4670-4675`).
            RangeSource::Subquery(sq) => walk(&sq.inner, in_accessor, true, selectors),
            // Its selectors are its own plan's.
            RangeSource::Chart(_) => {}
        }
    }

    fn walk(expr: &PlanExpr, in_accessor: bool, in_stop: bool, selectors: &mut [SelectorSpec]) {
        match expr {
            PlanExpr::Selector(id) => {
                if let Some(spec) = selectors.get_mut(*id) {
                    spec.histogram_stats = in_accessor && !in_stop;
                }
            }
            // Issue #154: `RangeVector` (root-only) walks like the other
            // range-source shapes — `in_accessor` is necessarily false
            // at the root, so its selector keeps full histograms
            // (upstream `matrixSelector` never stats-decodes).
            PlanExpr::RangeVector { source }
            | PlanExpr::RangeFn { source, .. }
            | PlanExpr::OverTime { source, .. }
            | PlanExpr::AbsentOverTime { source } => {
                mark_source(source, in_accessor, in_stop, selectors);
            }
            PlanExpr::OverTimeParam { source, args, .. } => {
                mark_source(source, in_accessor, in_stop, selectors);
                for arg in args {
                    walk(arg, in_accessor, in_stop, selectors);
                }
            }
            PlanExpr::HistogramAccessor { func, arg } => {
                let enables = matches!(
                    func,
                    HistogramAccessorFn::Count
                        | HistogramAccessorFn::Sum
                        | HistogramAccessorFn::Avg
                );
                // `histogram_stddev`/`stdvar` neither enable nor stop —
                // the pin's `Call` arm simply doesn't match them.
                walk(arg, in_accessor || enables, in_stop, selectors);
            }
            // Whole-histogram functions stop-and-clear; every argument
            // position (φ/bound scalars included) lies under the call in
            // the pin's path walk.
            PlanExpr::HistogramQuantile { quantile, expr, .. } => {
                walk(quantile, in_accessor, true, selectors);
                walk(expr, in_accessor, true, selectors);
            }
            // Issue #153: `histogram_quantiles` is in the pin's stop list
            // (`engine.go:4680`) alongside the singular form — stop-and-
            // clear, so `histogram_quantiles(m unless histogram_count(m)
            // == 0, …)` never reads stats-only.
            PlanExpr::HistogramQuantiles {
                expr, quantiles, ..
            } => {
                walk(expr, in_accessor, true, selectors);
                for quantile in quantiles {
                    walk(quantile, in_accessor, true, selectors);
                }
            }
            PlanExpr::HistogramFraction {
                lower, upper, expr, ..
            } => {
                walk(lower, in_accessor, true, selectors);
                walk(upper, in_accessor, true, selectors);
                walk(expr, in_accessor, true, selectors);
            }
            PlanExpr::Absent { arg, .. }
            | PlanExpr::Sort { arg, .. }
            | PlanExpr::SortByLabel { arg, .. }
            | PlanExpr::LabelReplace { arg, .. }
            | PlanExpr::LabelJoin { arg, .. }
            | PlanExpr::ScalarOf { arg }
            | PlanExpr::VectorOf { arg }
            | PlanExpr::Timestamp { arg, .. } => walk(arg, in_accessor, in_stop, selectors),
            PlanExpr::MathFn {
                arg, scalar_args, ..
            } => {
                walk(arg, in_accessor, in_stop, selectors);
                for scalar_arg in scalar_args {
                    walk(scalar_arg, in_accessor, in_stop, selectors);
                }
            }
            PlanExpr::Aggregate { expr, param, .. } => {
                walk(expr, in_accessor, in_stop, selectors);
                if let Some(parameter) = param {
                    walk(parameter, in_accessor, in_stop, selectors);
                }
            }
            PlanExpr::CountValues { expr, .. } => walk(expr, in_accessor, in_stop, selectors),
            // Its answer is numbers, whatever is asked of it.
            PlanExpr::Compare { first, second, .. } => {
                walk(first, in_accessor, true, selectors);
                walk(second, in_accessor, true, selectors);
            }
            PlanExpr::Binary { op, lhs, rhs, .. } => {
                // The pin's `BinaryExpr` arm (`engine.go:4692-4696`):
                // "Trimming depends on buckets, we will not skip them" —
                // `</`/`>/` stop-and-clear like the whole-histogram
                // functions (issue #129 added the operators to this
                // grammar).
                let stop = in_stop || op.is_trim();
                walk(lhs, in_accessor, stop, selectors);
                walk(rhs, in_accessor, stop, selectors);
            }
            PlanExpr::SetOp { lhs, rhs, .. } => {
                walk(lhs, in_accessor, in_stop, selectors);
                walk(rhs, in_accessor, in_stop, selectors);
            }
            PlanExpr::DateFn { arg, .. } => {
                if let Some(argument) = arg {
                    walk(argument, in_accessor, in_stop, selectors);
                }
            }
            PlanExpr::Info { base, .. } => {
                // The synthetic info-family selector is not part of the
                // walked tree — it stays unflagged (safe default: full
                // histograms).
                walk(base, in_accessor, in_stop, selectors);
            }
            PlanExpr::Time | PlanExpr::Scalar(_) | PlanExpr::StringLiteral(_) => {}
            PlanExpr::ScalarFn { args, .. } => {
                for arg in args {
                    walk(arg, in_accessor, in_stop, selectors);
                }
            }
        }
    }

    walk(root, false, false, selectors);
}

/// Issue #18 part B: the post-plan pass that records, on each selector,
/// what its consumer reads (`SelectorSpec::rollup_use`).
///
/// An instant selector reads `last` (`timestamp(x)` reads one too); a
/// range selector that is the direct source of `rate`/`increase` reads the
/// counter, of `max_`/`min_`/`sum_`/`avg_over_time` that column, of
/// `last_`/`present_over_time` or `absent_over_time` `last`; every other
/// range selector nothing (design r13 section 2's map).
fn assign_rollup_use(root: &PlanExpr, selectors: &mut [SelectorSpec]) {
    for spec in selectors.iter_mut() {
        spec.rollup_use = spec.range_ms.is_none().then_some(RollupUse::Last);
    }
    fn walk(expr: &PlanExpr, selectors: &mut [SelectorSpec]) {
        let direct = match expr {
            PlanExpr::RangeFn {
                func: RangeFn::Rate | RangeFn::Increase,
                source: RangeSource::Selector(id),
                ..
            } => Some((*id, RollupUse::Counter)),
            PlanExpr::OverTime {
                func,
                source: RangeSource::Selector(id),
                ..
            } => match func {
                OverTimeFn::Max => Some((*id, RollupUse::Max)),
                OverTimeFn::Min => Some((*id, RollupUse::Min)),
                OverTimeFn::Sum => Some((*id, RollupUse::Sum)),
                OverTimeFn::Avg => Some((*id, RollupUse::Avg)),
                OverTimeFn::Last | OverTimeFn::Present => Some((*id, RollupUse::Last)),
                _ => None,
            },
            PlanExpr::AbsentOverTime {
                source: RangeSource::Selector(id),
            } => Some((*id, RollupUse::Last)),
            _ => None,
        };
        if let Some((id, use_)) = direct
            && let Some(spec) = selectors.get_mut(id)
        {
            spec.rollup_use = Some(use_);
        }
        for_each_child(expr, &mut |child| walk(child, selectors));
    }
    walk(root, selectors);
}

/// Every direct child expression of `expr`, a subquery source's inner
/// expression included: the one list of what stands under an expression.
pub fn for_each_child<'q>(expr: &'q PlanExpr, visit: &mut dyn FnMut(&'q PlanExpr)) {
    fn source<'q>(range_source: &'q RangeSource, visit: &mut dyn FnMut(&'q PlanExpr)) {
        if let RangeSource::Subquery(subquery) = range_source {
            visit(&subquery.inner);
        }
    }
    match expr {
        PlanExpr::Selector(_)
        | PlanExpr::Time
        | PlanExpr::Scalar(_)
        | PlanExpr::StringLiteral(_) => {}
        PlanExpr::RangeVector {
            source: range_source,
        }
        | PlanExpr::RangeFn {
            source: range_source,
            ..
        }
        | PlanExpr::OverTime {
            source: range_source,
            ..
        }
        | PlanExpr::AbsentOverTime {
            source: range_source,
        } => source(range_source, visit),
        PlanExpr::OverTimeParam {
            source: range_source,
            args,
            ..
        } => {
            source(range_source, visit);
            for arg in args {
                visit(arg);
            }
        }
        PlanExpr::HistogramAccessor { arg, .. }
        | PlanExpr::Absent { arg, .. }
        | PlanExpr::Sort { arg, .. }
        | PlanExpr::SortByLabel { arg, .. }
        | PlanExpr::LabelReplace { arg, .. }
        | PlanExpr::LabelJoin { arg, .. }
        | PlanExpr::ScalarOf { arg }
        | PlanExpr::VectorOf { arg }
        | PlanExpr::Timestamp { arg, .. } => visit(arg),
        PlanExpr::HistogramQuantile { quantile, expr, .. } => {
            visit(quantile);
            visit(expr);
        }
        PlanExpr::HistogramQuantiles {
            expr, quantiles, ..
        } => {
            visit(expr);
            for quantile in quantiles {
                visit(quantile);
            }
        }
        PlanExpr::HistogramFraction {
            lower, upper, expr, ..
        } => {
            visit(lower);
            visit(upper);
            visit(expr);
        }
        PlanExpr::MathFn {
            arg, scalar_args, ..
        } => {
            visit(arg);
            for scalar_arg in scalar_args {
                visit(scalar_arg);
            }
        }
        PlanExpr::Aggregate { expr, param, .. } => {
            visit(expr);
            if let Some(parameter) = param {
                visit(parameter);
            }
        }
        PlanExpr::CountValues { expr, .. } => visit(expr),
        PlanExpr::Compare { first, second, .. } => {
            visit(first);
            visit(second);
        }
        PlanExpr::Binary { lhs, rhs, .. } | PlanExpr::SetOp { lhs, rhs, .. } => {
            visit(lhs);
            visit(rhs);
        }
        PlanExpr::DateFn { arg, .. } => {
            if let Some(argument) = arg {
                visit(argument);
            }
        }
        PlanExpr::Info { base, .. } => visit(base),
        PlanExpr::ScalarFn { args, .. } => {
            for arg in args {
                visit(arg);
            }
        }
    }
}

/// Issue #18: whether the expression reads the evaluation time — `time()`,
/// a date function without an argument, or `timestamp` — anywhere in its
/// tree. Such a range query keeps the request's own steps.
pub fn reads_eval_time(root: &PlanExpr) -> bool {
    if matches!(
        root,
        PlanExpr::Time | PlanExpr::DateFn { arg: None, .. } | PlanExpr::Timestamp { .. }
    ) {
        return true;
    }
    let mut found = false;
    for_each_child(root, &mut |child| found = found || reads_eval_time(child));
    found
}

/// Issue #32 code-review round-1 fix: a `match[]` discovery selector
/// (`/series`, `/labels`, `/label/{name}/values`) is looser than a
/// [`SelectorSpec`] — Prometheus's own `match[]` contract permits a
/// **matcher-only** selector with no concrete metric name at all (e.g.
/// `{job="api"}`), which [`extract_name_and_matchers`]/[`plan`] reject by
/// design (the fetch/resolve path is always metric-scoped). This is the
/// discovery-only counterpart: `expr` must be a bare [`Expr::VectorSelector`]
/// (anything else — an aggregate, a binary expression, a function call —
/// is not a `match[]` selector at all, `PromqlError::Unsupported`).
///
/// - A single `__name__` **`Equal`** matcher (or the bare-name syntax,
///   `up{...}`) -> `Some(name)`, removed from the returned matchers.
/// - No `__name__` matcher at all -> `None` (every matcher, including any
///   ordinary label matchers, is retained) — the standard `{job="api"}`
///   discovery case.
/// - `__name__` matched via `Re`/`NotRe`/`NotEqual` -> the third channel
///   (`name_matchers`), `metric_name` staying `None` (issue #89): the
///   discovery path resolves candidate metric names through the label
///   cache under the fan-out cap and fetches them with one flat
///   `metric_name IN (…) AND fingerprint IN (…)` query, exactly as the
///   #85 query path does — so this extraction is literally
///   [`extract_name_and_matchers`], not a parallel copy of it.
///
/// Brace-level `or` matchers stay rejected (not upstream v3.13.0 syntax
/// anywhere, `match[]` included), as does a non-vector-selector `match[]`
/// value (e.g. `sum(up)`).
pub fn series_selector(expr: &Expr) -> Result<ExtractedSelector, PromqlError> {
    let Expr::VectorSelector(vs) = expr else {
        return Err(unsupported(
            "match[] selector must be a bare vector selector",
        ));
    };
    extract_name_and_matchers(vs)
}

/// Issue #501 part 2: every vector selector in `expr`, in the order the
/// expression is written, a selector equal to an earlier one dropped —
/// the selectors `/api/v1/query_exemplars` reads exemplars for, as the
/// reference's `parser.ExtractSelectors` does. A matrix selector counts as
/// its vector selector. An expression with none (`1`, `time()`) gives an
/// empty list.
///
/// The walk recurses once per AST level, and the parser already caps the
/// depth ([`crate::MAX_EXPR_DEPTH`]).
pub fn exemplar_selectors(expr: &Expr) -> Result<Vec<ExtractedSelector>, PromqlError> {
    fn walk(expr: &Expr, out: &mut Vec<ExtractedSelector>) -> Result<(), PromqlError> {
        match expr {
            Expr::VectorSelector(vs) => push_unique(out, extract_name_and_matchers(vs)?),
            Expr::MatrixSelector(ms) => push_unique(out, extract_name_and_matchers(&ms.vs)?),
            Expr::Aggregate(aggregate) => {
                walk(&aggregate.expr, out)?;
                if let Some(param) = &aggregate.param {
                    walk(param, out)?;
                }
            }
            Expr::Unary(u) => walk(&u.expr, out)?,
            Expr::Paren(p) => walk(&p.expr, out)?,
            Expr::Subquery(s) => walk(&s.expr, out)?,
            Expr::Binary(b) => {
                walk(&b.lhs, out)?;
                walk(&b.rhs, out)?;
            }
            Expr::Call(c) => {
                for arg in &c.args.args {
                    walk(arg, out)?;
                }
            }
            Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Extension(_) => {}
        }
        Ok(())
    }
    fn push_unique(out: &mut Vec<ExtractedSelector>, selector: ExtractedSelector) {
        if !out.contains(&selector) {
            out.push(selector);
        }
    }
    let mut out = Vec::new();
    walk(expr, &mut out)?;
    Ok(out)
}

fn unsupported(construct: impl Into<String>) -> PromqlError {
    PromqlError::Unsupported {
        construct: construct.into(),
    }
}

fn duration_ms(duration: std::time::Duration) -> i64 {
    duration.as_millis() as i64
}

fn offset_ms(offset: &Option<Offset>) -> i64 {
    match offset {
        None => 0,
        Some(Offset::Pos(d)) => duration_ms(*d),
        Some(Offset::Neg(d)) => -duration_ms(*d),
    }
}

/// Issue #84 (M6-08b): the plan-time experimental gate for duration
/// expressions, keyed on the single [`PlanParams::experimental_functions`]
/// toggle (the #65 binop-fill-modifiers precedent — one pulsus gate mirrors
/// the tested upstream feature-flag set, here `--enable-feature=
/// promql-duration-expr` at the pinned v3.13.0 conformance SHA, OFF by
/// default). The parser is unconditional; a `*_expr` field is `Some` iff
/// the grammar built a *non-literal* duration expression (arithmetic,
/// unary-of-expression, parentheses — including `(2)` — `step()`,
/// `range()`, `min_of`/`max_of`), so plain and sign-folded literals
/// (`[1800]`, `offset -4`) are never gated. The `construct` carries
/// upstream parse.go's rejection verbatim as a substring ("experimental
/// duration expression is not enabled") plus the house toggle name.
fn gate_duration_expr(expr: &Option<DurationExpr>, experimental: bool) -> Result<(), PromqlError> {
    if expr.is_some() && !experimental {
        return Err(PromqlError::Unsupported {
            construct: "experimental duration expression is not enabled \
                        (requires promql-experimental-functions)"
                .to_string(),
        });
    }
    Ok(())
}

/// Issue #150: the plan-time experimental gate for the `anchored`/`smoothed`
/// extended range-selector modifiers. Upstream gates them behind the parser
/// option `EnableExtendedRangeSelectors` (parse.go:1079,1107); matching the
/// G1 duration-expression precedent the vendored parser parses them
/// unconditionally and the single [`PlanParams::experimental_functions`]
/// toggle governs here (Q2 adjudicated YES). Checked BEFORE the allow-list
/// (upstream's ordering), carrying parse.go's message verbatim.
fn gate_extended_modifier(
    anchored: bool,
    smoothed: bool,
    experimental: bool,
) -> Result<(), PromqlError> {
    if experimental {
        return Ok(());
    }
    if anchored {
        return Err(unsupported(
            "anchored modifier is experimental and not enabled",
        ));
    }
    if smoothed {
        return Err(unsupported(
            "smoothed modifier is experimental and not enabled",
        ));
    }
    Ok(())
}

/// Issue #150: `AnchoredSafeFunctions` (functions.go:2667-2673) — the sorted
/// set of functions valid with the `anchored` modifier.
const ANCHORED_SAFE_FUNCTIONS: [&str; 5] = ["changes", "delta", "increase", "rate", "resets"];

/// Issue #150: `SmoothedSafeFunctions` (functions.go:2677-2681) — the sorted
/// set of functions valid with the `smoothed` modifier.
const SMOOTHED_SAFE_FUNCTIONS: [&str; 3] = ["delta", "increase", "rate"];

/// Issue #150: the plan-time allow-list check for a range-function argument
/// that carried an extended modifier (engine.go:2192-2201). Upstream raises
/// a semantic (post-parse) error, satisfying the corpus `eval_fail` rows —
/// the label-validation-at-plan-time precedent. `name` is the enclosing
/// range function; the sets are already sorted (the pin joins
/// `slices.Sorted(maps.Keys(...))`).
fn check_extended_allow_list(
    planner: &Planner,
    name: &str,
    id: SelectorId,
) -> Result<(), PromqlError> {
    let sel = &planner.selectors[id];
    if sel.anchored && !ANCHORED_SAFE_FUNCTIONS.contains(&name) {
        return Err(unsupported(format!(
            "anchored modifier can only be used with: {} - not with {name}",
            ANCHORED_SAFE_FUNCTIONS.join(", ")
        )));
    }
    if sel.smoothed && !SMOOTHED_SAFE_FUNCTIONS.contains(&name) {
        return Err(unsupported(format!(
            "smoothed modifier can only be used with: {} - not with {name}",
            SMOOTHED_SAFE_FUNCTIONS.join(", ")
        )));
    }
    Ok(())
}

/// Issue #84: a resolve-time duration error — upstream
/// `promql/durations.go` text verbatim (its position prefix excepted),
/// carried on the [`PromqlError::Parse`] verbatim-text contract.
fn duration_error(msg: &str) -> PromqlError {
    PromqlError::Parse(msg.to_string())
}

/// Issue #84: plan-time constant folding of a duration expression to
/// concrete milliseconds — upstream `durations.go::calculateDuration`:
/// evaluate to float seconds, reject NaN/±Inf, require `> 0` unless the
/// position permits a negative (`offset`), bound to ±(2^63)/1e9 seconds
/// (Go's `time.Duration` nanosecond range), then truncate to whole
/// milliseconds exactly like Go's `time.Duration(duration*1000)`
/// conversion. The result feeds the unchanged `SelectorSpec`/`FetchExtent`
/// machinery as if the user had typed the literal.
fn resolve_duration_expr(
    expr: &DurationExpr,
    step_ms: i64,
    query_range_ms: i64,
    allow_negative: bool,
) -> Result<i64, PromqlError> {
    // Parenthesised/unary-signed numeric literals keep upstream's
    // *literal* semantics (v3.13 carries them as `*NumberLiteral`s —
    // the paren form is still experimental-gated, which is why they
    // arrive here as a `Some(*_expr)` at all): the selector-boundary
    // conversion is the literal nanosecond-rounding path
    // (`time.Duration(math.Round(val*1e9))`, then millisecond
    // truncation), NOT the durationVisitor's `duration*1000`
    // truncation — `[(0.0009999996)]` is 1 ms, exactly like the
    // unparenthesised literal, never 0. The parse-time literal guards
    // (positivity, div/mod by literal zero, out-of-range) have already
    // run for these; the checks below are kept as cheap defense in
    // depth.
    if let Some(secs) = expr.literal_value() {
        if !secs.is_finite() {
            return Err(duration_error("duration is NaN or infinite"));
        }
        if secs <= 0.0 && !allow_negative {
            return Err(duration_error("duration must be greater than 0"));
        }
        if duration_out_of_range(secs) {
            // The parse-time literal guard's message (this arm is
            // defense in depth — parse already rejected it).
            return Err(duration_error("duration out of range"));
        }
        // Integer nanoseconds first, then integer millisecond division —
        // exactly the bare-literal conversion (`Duration::from_nanos(
        // round(secs*1e9))` + `as_millis`); a float divide here can be
        // 1 ms off the bare path at large in-range magnitudes.
        let ns = (secs * 1e9).round() as i64;
        return Ok(ns / 1_000_000);
    }

    let secs = eval_duration_expr(expr, step_ms, query_range_ms)?;
    if secs.is_nan() || secs.is_infinite() {
        return Err(duration_error("duration is NaN or infinite"));
    }
    if secs <= 0.0 && !allow_negative {
        return Err(duration_error("duration must be greater than 0"));
    }
    if duration_out_of_range(secs) {
        return Err(duration_error("duration is out of range"));
    }
    Ok((secs * 1000.0) as i64)
}

/// Go's `time.Duration` bound, ±(2^63)/1e9 seconds.
fn duration_out_of_range(secs: f64) -> bool {
    const MAX_SECS: f64 = (1u64 << 63) as f64 / 1e9;
    !(-MAX_SECS..=MAX_SECS).contains(&secs)
}

/// Whether `expr` has a `step()` or a `range()` in it.
fn reads_the_request(expr: &DurationExpr) -> bool {
    match expr {
        DurationExpr::Number(_) => false,
        DurationExpr::Step | DurationExpr::Range => true,
        DurationExpr::Pos(inner) | DurationExpr::Neg(inner) | DurationExpr::Wrapped(inner) => {
            reads_the_request(inner)
        }
        DurationExpr::Add(left, right)
        | DurationExpr::Sub(left, right)
        | DurationExpr::Mul(left, right)
        | DurationExpr::Div(left, right)
        | DurationExpr::Mod(left, right)
        | DurationExpr::Pow(left, right)
        | DurationExpr::MinOf(left, right)
        | DurationExpr::MaxOf(left, right) => reads_the_request(left) || reads_the_request(right),
    }
}

/// Upstream `durations.go::evaluateDurationExpr`, on this crate's
/// [`DurationExpr`] shape: recursive float-seconds evaluation.
/// Division/modulo by a *computed* zero errors here (the literal-zero
/// forms are already parse errors); `min_of`/`max_of` propagate NaN like
/// Go's `math.Min`/`math.Max` (Rust's `f64::min` would discard it).
fn eval_duration_expr(
    expr: &DurationExpr,
    step_ms: i64,
    query_range_ms: i64,
) -> Result<f64, PromqlError> {
    let eval = |e: &DurationExpr| eval_duration_expr(e, step_ms, query_range_ms);
    Ok(match expr {
        DurationExpr::Number(v) => *v,
        DurationExpr::Step => step_ms as f64 / 1000.0,
        DurationExpr::Range => query_range_ms as f64 / 1000.0,
        DurationExpr::Pos(e) | DurationExpr::Wrapped(e) => eval(e)?,
        DurationExpr::Neg(e) => -eval(e)?,
        DurationExpr::Add(l, r) => eval(l)? + eval(r)?,
        DurationExpr::Sub(l, r) => eval(l)? - eval(r)?,
        DurationExpr::Mul(l, r) => eval(l)? * eval(r)?,
        DurationExpr::Div(left, right) => {
            let (left, right) = (eval(left)?, eval(right)?);
            if right == 0.0 {
                return Err(duration_error("division by zero"));
            }
            left / right
        }
        DurationExpr::Mod(left, right) => {
            let (left, right) = (eval(left)?, eval(right)?);
            if right == 0.0 {
                return Err(duration_error("modulo by zero"));
            }
            left % right
        }
        DurationExpr::Pow(l, r) => eval(l)?.powf(eval(r)?),
        DurationExpr::MinOf(left, right) => {
            let (left, right) = (eval(left)?, eval(right)?);
            if left.is_nan() || right.is_nan() {
                f64::NAN
            } else {
                left.min(right)
            }
        }
        DurationExpr::MaxOf(left, right) => {
            let (left, right) = (eval(left)?, eval(right)?);
            if left.is_nan() || right.is_nan() {
                f64::NAN
            } else {
                left.max(right)
            }
        }
    })
}

/// The brace-level `or` (`{a="x" or b="y"}`) rejection (issue #85 plan v2
/// Δ1/v3 Δ3): the vendored parser crate accepts this syntax, but pinned
/// upstream Prometheus v3.13.0 does not — `generated_parser.y`'s
/// `label_match_list` is COMMA-only, so accepting it would be a silent
/// divergence with no upstream oracle. Rejected at plan time (the parse
/// already happened) as a **permanent** [`PromqlError::Parse`] — never an
/// `Unsupported` "not yet supported" feature. The exact final string is
/// pinned by the `m6_08c_utf8_selectors.test` `eval_fail` witness, so a
/// parser bump that silently starts planning it fails loudly.
fn or_matchers_rejection() -> PromqlError {
    PromqlError::Parse(
        "label matchers must be comma-separated; \"or\" between matchers is not valid \
         Prometheus selector syntax"
            .to_string(),
    )
}

/// Extracts `(metric_name, name_matchers, matchers-excluding-__name__)`
/// from a [`VectorSelector`], per the module doc's metric-scoping rule
/// (issue #85: matcher-only and regex/negative-`__name__` selectors now
/// extract instead of erroring — `metric_name: None` plus the non-`Eq`
/// `__name__` matchers in the dedicated name channel). A second or later
/// `Eq __name__` matcher (braces-only forms only — the parser still
/// rejects a bare name combined with an explicit `__name__` matcher) also
/// lands in the name channel rather than being rejected, so the fetch
/// layer's intersection resolves agreement/conflict Prometheus-exactly.
/// Public because it is [`series_selector`]'s return type (issue #89).
pub type ExtractedSelector = (Option<String>, Vec<LabelMatcher>, Vec<LabelMatcher>);

fn extract_name_and_matchers(vs: &VectorSelector) -> Result<ExtractedSelector, PromqlError> {
    if !vs.matchers.or_matchers.is_empty() {
        return Err(or_matchers_rejection());
    }

    let mut metric_name: Option<String> = vs.name.clone();
    let mut name_matchers = Vec::new();
    let mut matchers = Vec::with_capacity(vs.matchers.matchers.len());
    for matcher in &vs.matchers.matchers {
        if matcher.name == "__name__" {
            match &matcher.op {
                PLabelMatchOp::Equal if metric_name.is_none() => {
                    metric_name = Some(matcher.value.clone());
                }
                // A second (or later) `Eq __name__` matcher — the parser
                // rejects a bare name plus an explicit `__name__` matcher
                // together (`metric name must not be set twice`), but
                // braces-only forms like `{__name__="a",__name__="b"}` parse
                // fine (issue #85: upstream only guards the bare-name case).
                // Route it through `name_matchers`, which every consumer
                // already intersects against the concrete name: agreement
                // resolves to that name, conflict resolves to empty with no
                // fetch issued.
                _ => {
                    name_matchers.push(convert_matcher(matcher)?);
                }
            }
            continue;
        }
        matchers.push(convert_matcher(matcher)?);
    }

    Ok((metric_name, name_matchers, matchers))
}

fn convert_matcher(matcher: &parser::PMatcher) -> Result<LabelMatcher, PromqlError> {
    let op = match &matcher.op {
        PLabelMatchOp::Equal => MatchOp::Eq,
        PLabelMatchOp::NotEqual => MatchOp::Neq,
        PLabelMatchOp::Re(_) => MatchOp::Re,
        PLabelMatchOp::NotRe(_) => MatchOp::Nre,
    };
    Ok(LabelMatcher {
        key: matcher.name.clone(),
        op,
        value: matcher.value.clone(),
    })
}

fn plan_vector_selector(
    planner: &mut Planner,
    vs: &VectorSelector,
) -> Result<PlanExpr, PromqlError> {
    // Issue #84/#150: gate before any resolution.
    gate_duration_expr(&vs.offset_expr, planner.experimental)?;
    planner.note_duration_expr(&vs.offset_expr);
    gate_extended_modifier(vs.anchored, vs.smoothed, planner.experimental)?;
    let (metric_name, name_matchers, matchers) = extract_name_and_matchers(vs)?;
    let at_ms = planner.resolve_at(&vs.at);
    let offset = planner.resolve_offset_ms(&vs.offset, &vs.offset_expr)?;
    let id = planner.push_selector(
        metric_name,
        name_matchers,
        matchers,
        None,
        offset,
        at_ms,
        false,
        vs.anchored,
        vs.smoothed,
        vs.pos.start().unwrap_or(0),
    );
    Ok(PlanExpr::Selector(id))
}

/// Plans a matrix selector into a selector-id, for the range/over_time
/// function call sites that expect exactly this shape as their sole
/// argument. Not reachable from generic `plan_expr` (a bare matrix
/// expression outside a range function is rejected there).
fn plan_matrix_selector_id(
    planner: &mut Planner,
    ms: &MatrixSelector,
) -> Result<SelectorId, PromqlError> {
    // Issue #84/#150: gate before any resolution.
    gate_duration_expr(&ms.range_expr, planner.experimental)?;
    gate_duration_expr(&ms.vs.offset_expr, planner.experimental)?;
    planner.note_duration_expr(&ms.range_expr);
    planner.note_duration_expr(&ms.vs.offset_expr);
    gate_extended_modifier(ms.vs.anchored, ms.vs.smoothed, planner.experimental)?;
    let (metric_name, name_matchers, matchers) = extract_name_and_matchers(&ms.vs)?;
    let at_ms = planner.resolve_at(&ms.vs.at);
    let range_ms = planner.resolve_range_ms(ms.range, &ms.range_expr)?;
    let offset = planner.resolve_offset_ms(&ms.vs.offset, &ms.vs.offset_expr)?;
    let id = planner.push_selector(
        metric_name,
        name_matchers,
        matchers,
        Some(range_ms),
        offset,
        at_ms,
        false,
        ms.vs.anchored,
        ms.vs.smoothed,
        ms.vs.pos.start().unwrap_or(0),
    );
    Ok(id)
}

/// Plans a range-vector function's argument (issue #83): a bare matrix
/// selector (the M2 shape) or a subquery — anything else stays a named
/// rejection. Shared by all four range-source variants' call sites.
/// Issue #154: parens around the argument are stripped first — the pin
/// runs `unwrapParenExpr` on every Call argument during preprocessing
/// (`engine.go:4544-4550` at 40af9c2), so `rate((m[5m]))` is exactly
/// `rate(m[5m])` (pinned by `operators.test:131`).
fn plan_range_source(
    planner: &mut Planner,
    name: &str,
    arg: &Expr,
) -> Result<RangeSource, PromqlError> {
    let mut arg = arg;
    while let Expr::Paren(paren) = arg {
        arg = &paren.expr;
    }
    match arg {
        Expr::MatrixSelector(ms) => {
            let id = plan_matrix_selector_id(planner, ms)?;
            // Issue #150: the extended-modifier allow-list (only reachable
            // for a matrix-selector argument — a subquery can't carry a
            // modifier). Covers every matrix-arg caller (RangeFn, OverTime,
            // OverTimeParam, AbsentOverTime) so e.g. `irate`/
            // `absent_over_time` reject too.
            check_extended_allow_list(planner, name, id)?;
            Ok(RangeSource::Selector(id))
        }
        Expr::Subquery(sq) => plan_subquery(planner, sq),
        _ => Err(unsupported(format!(
            "{name}() over an expression other than a range-vector selector or subquery"
        ))),
    }
}

/// Issue #84: gates (before any resolution) and resolves a subquery's
/// `(range_ms, step_ms, offset_ms)`. Deliberately `#[inline(never)]` and
/// out of [`plan_subquery`]: that function sits on the plan recursion
/// cycle (`plan_expr -> plan_call -> plan_range_source -> plan_subquery`),
/// whose per-level debug-build frame budget is what sizes
/// [`MAX_SUBQUERY_DEPTH`] against the 2 MiB test-thread stack — this
/// resolution work must not ride every recursion frame.
#[inline(never)]
fn resolve_subquery_fields(
    planner: &Planner,
    sq: &SubqueryExpr,
) -> Result<(i64, i64, i64), PromqlError> {
    gate_duration_expr(&sq.range_expr, planner.experimental)?;
    gate_duration_expr(&sq.step_expr, planner.experimental)?;
    gate_duration_expr(&sq.offset_expr, planner.experimental)?;
    planner.note_duration_expr(&sq.range_expr);
    planner.note_duration_expr(&sq.step_expr);
    planner.note_duration_expr(&sq.offset_expr);
    let range_ms = planner.resolve_range_ms(sq.range, &sq.range_expr)?;
    let step_ms = match &sq.step_expr {
        Some(e) => resolve_duration_expr(e, planner.step_ms, planner.query_range_ms(), false)?,
        None => sq.step.map(duration_ms).unwrap_or(DEFAULT_SUBQUERY_STEP_MS),
    };
    // The parser rejects zero duration literals and the #84 resolver
    // rejects non-positive resolved expressions; kept total so the
    // evaluator's epoch-grid arithmetic can never divide by zero.
    if step_ms <= 0 || range_ms <= 0 {
        return Err(unsupported(
            "subquery with a non-positive range or step".to_string(),
        ));
    }
    let offset = planner.resolve_offset_ms(&sq.offset, &sq.offset_expr)?;
    Ok((range_ms, step_ms, offset))
}

/// Plans a subquery `inner[range:step]` (issue #83). The inner expression
/// is walked under the widened/shifted [`SubqueryCtx`] (own `@` replaces
/// the enclosing context — the sub-tree is step-invariant; otherwise
/// range/offset stack onto it), so every inner selector's [`FetchExtent`]
/// covers the whole union grid in **one** fetch. Nesting is capped at
/// [`MAX_SUBQUERY_DEPTH`] (the #56 stack-safety convention).
///
/// Issue #1171: where the inner expression is a chart ([`inner_chart`]), its
/// selectors are that chart's plan's and are taken out of this one.
fn plan_subquery(planner: &mut Planner, sq: &SubqueryExpr) -> Result<RangeSource, PromqlError> {
    if planner.subquery_depth >= MAX_SUBQUERY_DEPTH {
        return Err(unsupported(format!(
            "subquery nesting deeper than {MAX_SUBQUERY_DEPTH} levels"
        )));
    }
    let (range_ms, step_ms, offset) = resolve_subquery_fields(planner, sq)?;
    let at_ms = planner.resolve_at(&sq.at);
    let extra_range_ms = planner.ctx.extra_range_ms + range_ms;

    let saved = planner.ctx;
    planner.ctx = match at_ms {
        Some(at) => SubqueryCtx {
            at_ms: Some(at),
            extra_range_ms: range_ms,
            total_offset_ms: offset,
        },
        None => SubqueryCtx {
            at_ms: saved.at_ms,
            extra_range_ms,
            total_offset_ms: saved.total_offset_ms + offset,
        },
    };
    planner.subquery_depth += 1;
    let before = Before::of(planner);
    let shape = WindowShape {
        range_ms,
        step_ms,
        offset_ms: offset,
        at_ms,
    };
    let inside = before.moments.and_then(|around| around.inside(&shape));
    planner.moments = inside.map(|inside| inside.moments);
    let request_time = planner.request_time.take();
    let inner = plan_expr(planner, &sq.expr);
    planner.subquery_depth -= 1;
    planner.ctx = saved;
    planner.moments = before.moments;
    let inner = Box::new(inner?);

    let window = SubqueryPlan {
        inner,
        range_ms,
        step_ms,
        offset_ms: offset,
        at_ms,
    };
    let chart = inner_chart(planner, sq, &window, (&before, inside));
    planner
        .request_time
        .set(planner.request_time.get() || request_time);
    Ok(match chart {
        Some(chart) => {
            planner.selectors.truncate(before.selectors);
            planner.match_nodes = before.match_nodes;
            RangeSource::Chart(Box::new(chart))
        }
        None => RangeSource::Subquery(Box::new(window)),
    })
}

/// What a [`Planner`] had before it walked the inside of a window.
struct Before {
    selectors: usize,
    selectors_walked: usize,
    charts: usize,
    match_nodes: bool,
    moments: Option<Moments>,
}

impl Before {
    #[inline(never)]
    fn of(planner: &Planner) -> Self {
        Before {
            selectors: planner.selectors.len(),
            selectors_walked: planner.selectors_walked,
            charts: planner.charts.made.len(),
            match_nodes: planner.match_nodes,
            moments: planner.moments,
        }
    }
}

/// An inner chart whose first and last moment are less than this apart is no
/// chart: its samples are read, as ever.
const LEAST_CHART_MS: i64 = 10_800_000;

/// Issue #1171, the one place that decides it: the chart that `window`, just
/// planned, is read from, if charts are wanted and it has one. `before` is what
/// there was before it, and `inside` what is known of the moments of what
/// stands in it. A window inside another is asked at the moments of that one,
/// and has its chart where the other has none; a chart reads those inside it
/// itself. Out of [`plan_subquery`] for the reason of
/// [`resolve_subquery_fields`].
#[inline(never)]
fn inner_chart(
    planner: &mut Planner,
    sq: &SubqueryExpr,
    window: &SubqueryPlan,
    (before, inside): (&Before, Option<Inside>),
) -> Option<ChartWindow> {
    let &SubqueryPlan {
        range_ms,
        step_ms,
        offset_ms,
        at_ms,
        ..
    } = window;
    let Inside { moments, is_whole } = inside?;
    let is_a_chart = planner.selectors_walked > before.selectors_walked
        && is_whole
        && !planner.request_time.get()
        && moments.last_ms - moments.first_ms >= LEAST_CHART_MS;
    planner.charts.possible |= is_a_chart;
    if !(is_a_chart && planner.charts.wanted) {
        return None;
    }
    let wanted = InnerChart {
        expr: (*sq.expr).clone(),
        start_ms: moments.first_ms,
        end_ms: moments.last_ms,
        step_ms,
    };
    let made = &mut planner.charts.made;
    made.truncate(before.charts);
    let chart = made
        .iter()
        .position(|chart| chart.is_the_same(&wanted))
        .unwrap_or(made.len());
    if chart == made.len() {
        made.push(wanted);
    }
    Some(ChartWindow {
        chart,
        range_ms,
        step_ms,
        offset_ms,
        at_ms,
    })
}

/// The moments at which a window's inner expression is worked out, for every
/// step that looks through the window: the multiples of its step after
/// `after_ms` and up to `until_ms`.
pub(crate) struct WindowMoments {
    pub(crate) after_ms: i64,
    pub(crate) until_ms: i64,
    /// The first of them and the last; the first is the later one where there
    /// are none.
    pub(crate) first_ms: i64,
    pub(crate) last_ms: i64,
}

/// The moments of a window of `range_ms` and `step_ms`, `offset_ms` back,
/// seen from every step between `from_ms` and `to_ms`.
pub(crate) fn window_moments(
    from_ms: i64,
    to_ms: i64,
    range_ms: i64,
    offset_ms: i64,
    step_ms: i64,
) -> WindowMoments {
    let (after_ms, until_ms) = (from_ms - offset_ms - range_ms, to_ms - offset_ms);
    let first_ms = subquery_grid_start(after_ms, step_ms);
    WindowMoments {
        after_ms,
        until_ms,
        first_ms,
        last_ms: until_ms - (until_ms - first_ms).rem_euclid(step_ms),
    }
}

/// The first inner-grid timestamp for a subquery window `(mint, maxt]`:
/// the smallest multiple of `step` STRICTLY GREATER than `mint` — the
/// epoch-anchored ascending grid (upstream `runSubquery`: `subqStart :=
/// step * floor(mint/step)`, corrected up one step on the boundary).
///
/// NOTE (issue #83 plan v2 Δ1): the vendored `at_modifier.test:159`
/// inline comment ("inner subquery: at 905=…, at 915=…") mis-states this
/// grid — the compiled engine at the pinned SHA emits `{900s, 910s}` for
/// that case (epoch-anchored), and the asserted aggregate (360)
/// coincidentally matches both. Do not re-derive an end-anchored grid
/// from that comment; `proof/m6_08a_at_subquery.test`'s
/// `sum_over_time(vector(time())[10s:3s] @ 25) = 63` golden fails any
/// end-anchored port (which would yield 66).
pub(crate) fn subquery_grid_start(mint: i64, step: i64) -> i64 {
    debug_assert!(step > 0, "plan_subquery rejects non-positive steps");
    let floored = (mint / step) * step;
    if floored <= mint {
        floored + step
    } else {
        floored
    }
}

/// A `compare()` (issue #873). Apart from [`plan_call`], whose frame every
/// nested call takes again.
#[inline(never)]
fn plan_compare(planner: &mut Planner, call: &Call) -> Result<PlanExpr, PromqlError> {
    planner.charts.compares = true;
    let [first, second] = call.args.args.as_slice() else {
        return Err(unsupported("compare() with != 2 arguments"));
    };
    Ok(PlanExpr::Compare {
        first_pos: first.pos_start().unwrap_or(0),
        second_pos: second.pos_start().unwrap_or(0),
        first: Box::new(plan_expr(planner, first)?),
        second: Box::new(plan_expr(planner, second)?),
        self_pos: call.pos.start().unwrap_or(0),
    })
}

fn plan_call(planner: &mut Planner, call: &Call) -> Result<PlanExpr, PromqlError> {
    let name = call.func.name;
    let args = &call.args.args;

    let range_fn = match name {
        "rate" => Some(RangeFn::Rate),
        "irate" => Some(RangeFn::Irate),
        "increase" => Some(RangeFn::Increase),
        "delta" => Some(RangeFn::Delta),
        _ => None,
    };
    if let Some(func) = range_fn {
        let [arg] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 1 argument")));
        };
        let source = plan_range_source(planner, name, arg)?;
        // Issue #128: captured from the UNSTRIPPED arg AST (a
        // paren-wrapped arg's position is its `(` — upstream keeps the
        // ParenExpr in `e.Args`); `unwrap_or(0)` covers hand-built ASTs
        // only (every parse-produced node carries an offset — the
        // parser.rs twin test).
        let arg0_start = arg.pos_start().unwrap_or(0);
        return Ok(PlanExpr::RangeFn {
            func,
            source,
            arg0_start,
        });
    }

    let over_time_fn = match name {
        "avg_over_time" => Some(OverTimeFn::Avg),
        "min_over_time" => Some(OverTimeFn::Min),
        "max_over_time" => Some(OverTimeFn::Max),
        "sum_over_time" => Some(OverTimeFn::Sum),
        "count_over_time" => Some(OverTimeFn::Count),
        // Issue #67 (M6-04): the rest of the parameterless range-window
        // surface — same shape, same fetch, pure post-fetch computation.
        "stddev_over_time" => Some(OverTimeFn::Stddev),
        "stdvar_over_time" => Some(OverTimeFn::Stdvar),
        "last_over_time" => Some(OverTimeFn::Last),
        "present_over_time" => Some(OverTimeFn::Present),
        "idelta" => Some(OverTimeFn::Idelta),
        "resets" => Some(OverTimeFn::Resets),
        "changes" => Some(OverTimeFn::Changes),
        "deriv" => Some(OverTimeFn::Deriv),
        "first_over_time" => Some(OverTimeFn::First),
        "mad_over_time" => Some(OverTimeFn::Mad),
        "ts_of_min_over_time" => Some(OverTimeFn::TsOfMin),
        "ts_of_max_over_time" => Some(OverTimeFn::TsOfMax),
        "ts_of_first_over_time" => Some(OverTimeFn::TsOfFirst),
        "ts_of_last_over_time" => Some(OverTimeFn::TsOfLast),
        _ => None,
    };
    if let Some(func) = over_time_fn {
        if func.is_experimental() && !planner.experimental {
            return Err(unsupported(format!(
                "experimental function {name}() (requires promql-experimental-functions)"
            )));
        }
        let [arg] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 1 argument")));
        };
        let source = plan_range_source(planner, name, arg)?;
        let arg0_start = arg.pos_start().unwrap_or(0);
        return Ok(PlanExpr::OverTime {
            func,
            source,
            arg0_start,
        });
    }

    // Issue #67 (M6-04): `absent_over_time(m[r])` — the selector's own
    // variant (its output labels come from the *matchers*, not from any
    // fetched series). Issue #83: a subquery argument (upstream-legal)
    // plans too — its synthetic labels are the empty set.
    if name == "absent_over_time" {
        let [arg] = args.as_slice() else {
            return Err(unsupported("absent_over_time() with != 1 argument"));
        };
        let source = plan_range_source(planner, name, arg)?;
        return Ok(PlanExpr::AbsentOverTime { source });
    }

    // Issue #67 (M6-04): parameterized range-window functions. Scalar
    // parameter sub-expressions plan via `plan_expr` (the
    // `histogram_quantile` quantile-arg shape), in source-argument order
    // so any selector a parameter expression contains keeps its id in
    // source order.
    if matches!(
        name,
        "quantile_over_time" | "predict_linear" | "double_exponential_smoothing"
    ) {
        return plan_over_time_param(planner, name, args);
    }

    if name == "histogram_quantile" {
        return plan_histogram_quantile(planner, args);
    }

    // M7-A5b-i: the five single-vector-argument native-histogram accessors.
    if let Some(func) = histogram_accessor_fn(name) {
        return plan_histogram_accessor(planner, name, func, args);
    }

    // M7-A5b-i: `histogram_fraction(lower, upper, v)`.
    if name == "histogram_fraction" {
        return plan_histogram_fraction(planner, args);
    }

    // Issue #153: `histogram_quantiles(v, label, q0, qs…)` — experimental.
    if name == "histogram_quantiles" {
        return plan_histogram_quantiles(planner, args);
    }

    // Issue #65 (M6-02): the 23 unary elementwise math/trig functions —
    // one vector argument, no scalar arguments.
    let unary_fn = match name {
        "abs" => Some(MathFn::Abs),
        "ceil" => Some(MathFn::Ceil),
        "floor" => Some(MathFn::Floor),
        "sqrt" => Some(MathFn::Sqrt),
        "sgn" => Some(MathFn::Sgn),
        "deg" => Some(MathFn::Deg),
        "rad" => Some(MathFn::Rad),
        "exp" => Some(MathFn::Exp),
        "ln" => Some(MathFn::Ln),
        "log2" => Some(MathFn::Log2),
        "log10" => Some(MathFn::Log10),
        "sin" => Some(MathFn::Sin),
        "cos" => Some(MathFn::Cos),
        "tan" => Some(MathFn::Tan),
        "asin" => Some(MathFn::Asin),
        "acos" => Some(MathFn::Acos),
        "atan" => Some(MathFn::Atan),
        "sinh" => Some(MathFn::Sinh),
        "cosh" => Some(MathFn::Cosh),
        "tanh" => Some(MathFn::Tanh),
        "asinh" => Some(MathFn::Asinh),
        "acosh" => Some(MathFn::Acosh),
        "atanh" => Some(MathFn::Atanh),
        _ => None,
    };
    if let Some(func) = unary_fn {
        let [arg] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 1 argument")));
        };
        let arg = plan_expr(planner, arg)?;
        return Ok(PlanExpr::MathFn {
            func,
            arg: Box::new(arg),
            scalar_args: Vec::new(),
        });
    }

    // Issue #65 (M6-02): the clamp family — vector plus scalar bound(s).
    // Scalar sub-arguments plan via `plan_expr` (the same shape as
    // `histogram_quantile`'s quantile arg), forward-compatible with
    // `scalar()`/`time()` expressions in those positions.
    if name == "clamp" {
        let [vector_arg, min_arg, max_arg] = args.as_slice() else {
            return Err(unsupported("clamp() with != 3 arguments"));
        };
        let arg = plan_expr(planner, vector_arg)?;
        let min = plan_expr(planner, min_arg)?;
        let max = plan_expr(planner, max_arg)?;
        return Ok(PlanExpr::MathFn {
            func: MathFn::Clamp,
            arg: Box::new(arg),
            scalar_args: vec![Box::new(min), Box::new(max)],
        });
    }
    if let Some(func) = match name {
        "clamp_min" => Some(MathFn::ClampMin),
        "clamp_max" => Some(MathFn::ClampMax),
        _ => None,
    } {
        let [vector_arg, bound_arg] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 2 arguments")));
        };
        let arg = plan_expr(planner, vector_arg)?;
        let bound = plan_expr(planner, bound_arg)?;
        return Ok(PlanExpr::MathFn {
            func,
            arg: Box::new(arg),
            scalar_args: vec![Box::new(bound)],
        });
    }

    // Issue #65 (M6-02): `round(v [, to_nearest])` — variadic with an
    // upstream default `to_nearest` of `1`, materialized here at plan
    // time so the evaluator always sees exactly one scalar argument.
    if name == "round" {
        let (vector_arg, to_nearest) = match args.as_slice() {
            [vector_arg] => (vector_arg, PlanExpr::Scalar(1.0)),
            [vector_arg, to_nearest_arg] => (vector_arg, plan_expr(planner, to_nearest_arg)?),
            _ => return Err(unsupported("round() with != 1..2 arguments")),
        };
        let arg = plan_expr(planner, vector_arg)?;
        return Ok(PlanExpr::MathFn {
            func: MathFn::Round,
            arg: Box::new(arg),
            scalar_args: vec![Box::new(to_nearest)],
        });
    }

    // Issue #65 (M6-02): scalar→scalar functions. `pi()` takes no
    // arguments; `max_of`/`min_of` are experimental and gated behind
    // `PlanParams::experimental_functions` (the #64 Q2 adjudication:
    // this is the flag's first consumer).
    if name == "pi" {
        if !args.is_empty() {
            return Err(unsupported("pi() with arguments"));
        }
        return Ok(PlanExpr::ScalarFn {
            func: ScalarFn::Pi,
            args: Vec::new(),
        });
    }
    if let Some(func) = match name {
        "max_of" => Some(ScalarFn::MaxOf),
        "min_of" => Some(ScalarFn::MinOf),
        _ => None,
    } {
        if !planner.experimental {
            return Err(unsupported(format!(
                "experimental function {name}() (requires promql-experimental-functions)"
            )));
        }
        let [first, second] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 2 arguments")));
        };
        let first = plan_expr(planner, first)?;
        let second = plan_expr(planner, second)?;
        return Ok(PlanExpr::ScalarFn {
            func,
            args: vec![Box::new(first), Box::new(second)],
        });
    }

    // Issue #66 (M6-03): time/date functions + scalar/vector.
    if name == "time" {
        if !args.is_empty() {
            return Err(unsupported("time() with arguments"));
        }
        return Ok(PlanExpr::Time);
    }
    if let Some(func) = match name {
        "year" => Some(DateFn::Year),
        "month" => Some(DateFn::Month),
        "day_of_month" => Some(DateFn::DayOfMonth),
        "day_of_week" => Some(DateFn::DayOfWeek),
        "day_of_year" => Some(DateFn::DayOfYear),
        "days_in_month" => Some(DateFn::DaysInMonth),
        "hour" => Some(DateFn::Hour),
        "minute" => Some(DateFn::Minute),
        _ => None,
    } {
        // Registry arity: 0 or 1 argument (the upstream default is the
        // evaluation step time).
        let arg = match args.as_slice() {
            [] => None,
            [arg] => Some(Box::new(plan_expr(planner, arg)?)),
            _ => return Err(unsupported(format!("{name}() with > 1 argument"))),
        };
        return Ok(PlanExpr::DateFn { func, arg });
    }
    if name == "timestamp" {
        let [arg] = args.as_slice() else {
            return Err(unsupported("timestamp() with != 1 argument"));
        };
        // Prometheus strips parentheses before deciding whether the
        // argument is a bare selector (real-sample-time branch) — mirror
        // that with the same `unwrap_parens` the `group` guard uses.
        // Routing through `plan_vector_selector` keeps its existing `@`
        // reject (and metric-scoping rules) in force here too.
        return Ok(match unwrap_parens(arg) {
            Expr::VectorSelector(vs) => {
                let planned = plan_vector_selector(planner, vs)?;
                let PlanExpr::Selector(id) = planned else {
                    // `plan_vector_selector` only ever builds a Selector —
                    // kept total (a descriptive error, never a panic).
                    return Err(unsupported(
                        "timestamp() over an unexpected selector plan shape",
                    ));
                };
                PlanExpr::Timestamp {
                    arg: Box::new(PlanExpr::Selector(id)),
                    bare_selector: Some(id),
                }
            }
            other => PlanExpr::Timestamp {
                arg: Box::new(plan_expr(planner, other)?),
                bare_selector: None,
            },
        });
    }
    if name == "scalar" {
        let [arg] = args.as_slice() else {
            return Err(unsupported("scalar() with != 1 argument"));
        };
        let arg = plan_expr(planner, arg)?;
        return Ok(PlanExpr::ScalarOf { arg: Box::new(arg) });
    }
    if name == "vector" {
        let [arg] = args.as_slice() else {
            return Err(unsupported("vector() with != 1 argument"));
        };
        let arg = plan_expr(planner, arg)?;
        return Ok(PlanExpr::VectorOf { arg: Box::new(arg) });
    }

    if name == "compare" {
        return plan_compare(planner, call);
    }

    // Issue #68 (M6-05): sort family. Pure pass-through reorders — no
    // string arguments for the value-sorting pair; the experimental
    // `sort_by_label*` pair takes 0+ label-name string literals (registry
    // variadic `-1`: `sort_by_label(m)` with no names is valid upstream —
    // the full-label-set fallback alone orders it).
    if let Some(descending) = match name {
        "sort" => Some(false),
        "sort_desc" => Some(true),
        _ => None,
    } {
        let [arg] = args.as_slice() else {
            return Err(unsupported(format!("{name}() with != 1 argument")));
        };
        let arg = plan_expr(planner, arg)?;
        return Ok(PlanExpr::Sort {
            descending,
            arg: Box::new(arg),
            // Issue #128: the Call node's own start (`e.PositionRange()`,
            // engine.go:2167).
            call_pos: call.pos.start().unwrap_or(0),
        });
    }
    if let Some(descending) = match name {
        "sort_by_label" => Some(false),
        "sort_by_label_desc" => Some(true),
        _ => None,
    } {
        if !planner.experimental {
            return Err(unsupported(format!(
                "experimental function {name}() (requires promql-experimental-functions)"
            )));
        }
        let Some((vector_arg, label_args)) = args.split_first() else {
            return Err(unsupported(format!("{name}() with no arguments")));
        };
        let arg = plan_expr(planner, vector_arg)?;
        let labels = label_args
            .iter()
            .map(|a| plan_string_arg(name, a))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(PlanExpr::SortByLabel {
            descending,
            labels,
            arg: Box::new(arg),
            call_pos: call.pos.start().unwrap_or(0),
        });
    }

    // Issue #68 (M6-05): `label_replace`/`label_join`. String arguments
    // are pulled directly from the (paren-stripped) AST — never via
    // `plan_expr`, which rejects `Expr::StringLiteral` outright — and the
    // regex/label-name validity checks run at plan time, mirroring
    // upstream's before-the-loop checks (they error even over an empty
    // selection).
    if name == "label_replace" {
        let [vector_arg, dst_arg, replacement_arg, src_arg, regex_arg] = args.as_slice() else {
            return Err(unsupported("label_replace() with != 5 arguments"));
        };
        let arg = plan_expr(planner, vector_arg)?;
        let dst = plan_string_arg(name, dst_arg)?;
        let replacement = plan_string_arg(name, replacement_arg)?;
        let src = plan_string_arg(name, src_arg)?;
        let regex = plan_string_arg(name, regex_arg)?;
        // Plan v2 Δ1: upstream's exact `^(?s:regex)$` dot-all anchoring,
        // compiled here once and carried to every step (issue #614).
        let regex = crate::eval::labels::LabelReplaceRegex::compile(regex)?;
        if !crate::eval::labels::is_valid_label_name(&dst) {
            return Err(PromqlError::LabelSet {
                detail: format!("invalid destination label name in label_replace(): {dst}"),
            });
        }
        let keep = dst != "__name__" && src != "__name__" && address_stable(&arg);
        if keep {
            planner.match_nodes = true;
        }
        return Ok(PlanExpr::LabelReplace {
            arg: Box::new(arg),
            dst,
            replacement,
            src,
            regex,
            keep,
        });
    }
    if name == "label_join" {
        // Registry arity: vector, dst, separator, then 0+ src labels
        // (variadic `-1` — `label_join(m, "dst", ", ")` is valid and
        // joins to `""`, deleting dst).
        if args.len() < 3 {
            return Err(unsupported("label_join() with < 3 arguments"));
        }
        let arg = plan_expr(planner, &args[0])?;
        let dst = plan_string_arg(name, &args[1])?;
        let separator = plan_string_arg(name, &args[2])?;
        let mut src_labels = Vec::with_capacity(args.len() - 3);
        for label_arg in &args[3..] {
            src_labels.push(plan_string_arg(name, label_arg)?);
        }
        if !crate::eval::labels::is_valid_label_name(&dst) {
            return Err(PromqlError::LabelSet {
                detail: format!("invalid destination label name in label_join(): {dst}"),
            });
        }
        for src in &src_labels {
            if !crate::eval::labels::is_valid_label_name(src) {
                return Err(PromqlError::LabelSet {
                    detail: format!("invalid source label name in label_join(): {src}"),
                });
            }
        }
        return Ok(PlanExpr::LabelJoin {
            arg: Box::new(arg),
            dst,
            separator,
            src_labels,
        });
    }

    // Issue #68 (M6-05): `absent(v)`. A bare (paren-stripped) vector-
    // selector argument records its selector id so the evaluator can
    // synthesize labels from the matchers (the `timestamp()` special-case
    // shape); every computed argument plans normally with no selector
    // (empty synthetic label set).
    if name == "absent" {
        let [arg] = args.as_slice() else {
            return Err(unsupported("absent() with != 1 argument"));
        };
        return Ok(match unwrap_parens(arg) {
            Expr::VectorSelector(vs) => {
                let planned = plan_vector_selector(planner, vs)?;
                let PlanExpr::Selector(id) = planned else {
                    // `plan_vector_selector` only ever builds a Selector —
                    // kept total (a descriptive error, never a panic).
                    return Err(unsupported(
                        "absent() over an unexpected selector plan shape",
                    ));
                };
                PlanExpr::Absent {
                    arg: Box::new(PlanExpr::Selector(id)),
                    selector: Some(id),
                }
            }
            other => PlanExpr::Absent {
                arg: Box::new(plan_expr(planner, other)?),
                selector: None,
            },
        });
    }

    // Issue #82 (M6-05b): `info(v [, data-selector])` — experimental at
    // the pin (`parser/functions.go:247`), gated like `max_of`/`min_of`.
    // Out-of-line (the `resolve_subquery_fields` precedent): `plan_call`
    // sits on the plan recursion cycle whose per-level debug-build frame
    // budget sizes `MAX_SUBQUERY_DEPTH` — this arm's locals must not
    // ride every recursion frame.
    if name == "info" {
        return plan_info(planner, args);
    }

    // Issue #157: the experimental query-context functions — folded to
    // constants at plan time, the analogue of upstream
    // foldQueryContextFunctions (engine.go:4436-4481): parents classify
    // step-invariant through PlanExpr::Scalar exactly as upstream's
    // NumberLiteral rewrite intends.
    if matches!(name, "start" | "end" | "range" | "step") {
        if !planner.experimental {
            return Err(unsupported(format!(
                "experimental function {name}() (requires promql-experimental-functions)"
            )));
        }
        if !args.is_empty() {
            // Parser-unreachable (check_call_arity enforces 0); kept total
            // for synthesized Calls, matching every other arm's style.
            return Err(unsupported(format!("{name}() with != 0 arguments")));
        }
        planner.request_time.set(true);
        let secs = match name {
            "start" => planner.start_ms as f64 / 1000.0,
            "end" => planner.end_ms as f64 / 1000.0,
            "range" => planner.query_range_ms() as f64 / 1000.0,
            // step() = 0 whenever start == end, regardless of step_ms
            // (engine.go:4448-4453) — not "instant iff step_ms == 0".
            _ => {
                if planner.start_ms == planner.end_ms {
                    0.0
                } else {
                    planner.step_ms as f64 / 1000.0
                }
            }
        };
        return Ok(PlanExpr::Scalar(secs));
    }

    Err(unsupported(format!("function {name}()")))
}

/// The `info()` planning arm (issue #82) — see the call site's comment
/// for why this is a separate `#[inline(never)]` function.
#[inline(never)]
fn plan_info(planner: &mut Planner, args: &[Box<Expr>]) -> Result<PlanExpr, PromqlError> {
    {
        if !planner.experimental {
            return Err(unsupported(
                "experimental function info() (requires promql-experimental-functions)",
            ));
        }
        let (base_arg, label_arg) = match args {
            [base_arg] => (base_arg, None),
            [base_arg, label_arg] => (base_arg, Some(label_arg)),
            _ => return Err(unsupported("info() with != 1..2 arguments")),
        };
        // arg0 first, so its selectors keep source-order ids and the
        // synthetic info-family selector lands after them (AC2).
        let base = plan_expr(planner, base_arg)?;

        // arg1 must be a bare vector selector (the absent()/timestamp()
        // bare-selector precedent): the vendored parser now rejects any
        // non-direct-selector shape at parse time (vendored PATCHES.md
        // #7, issue #132 — upstream parse.go:846-859), so this branch is
        // a defense-in-depth backstop for caller-supplied ASTs (`plan()`
        // is a public API over `&Expr`). Only the selector's matchers
        // are read (upstream ignores any offset/@ on it); a bare metric
        // name is the parser's own `__name__` equality.
        let mut info_name_matchers: Vec<LabelMatcher> = Vec::new();
        let mut data_matchers: Vec<(String, Vec<LabelMatcher>)> = Vec::new();
        if let Some(arg) = label_arg {
            let Expr::VectorSelector(vs) = arg.as_ref() else {
                return Err(unsupported(
                    "info() with a second argument that is not a plain label selector",
                ));
            };
            if !vs.matchers.or_matchers.is_empty() {
                return Err(or_matchers_rejection());
            }
            // Upstream rejects a bare metric name in this position at
            // parse time ("expected label selectors only, got vector
            // selector instead", parse.go:852) — since issue #132 the
            // vendored parser does too (PATCHES.md #7), so this is the
            // defense-in-depth backstop for caller-supplied ASTs,
            // carrying the same wording.
            if vs.name.is_some() {
                return Err(unsupported(
                    "info() second argument: expected label selectors only, \
                     got vector selector instead",
                ));
            }
            for matcher in &vs.matchers.matchers {
                let lm = convert_matcher(matcher)?;
                if matcher.name == "__name__" {
                    info_name_matchers.push(lm);
                } else {
                    match data_matchers.iter_mut().find(|(k, _)| *k == matcher.name) {
                        Some((_, ms)) => ms.push(lm),
                        None => data_matchers.push((matcher.name.clone(), vec![lm])),
                    }
                }
            }
        }
        let effective = crate::eval::info::effective_info_name_matchers(info_name_matchers);

        // Split the effective matchers into the synthetic selector's
        // name channels, the `extract_name_and_matchers` rule: a single
        // `Eq` is the PK-pruned single-metric fast path; anything else
        // fans out through the name-matcher channel (issue #85).
        let (metric_name, name_channel) = match effective.as_slice() {
            [only] if only.op == MatchOp::Eq => (Some(only.value.clone()), Vec::new()),
            _ => (None, effective.clone()),
        };
        // arg1's data matchers narrow the fetch (upstream fetchInfoSeries
        // pushes them into its Select), flat and in source order.
        let sel_matchers: Vec<LabelMatcher> = data_matchers
            .iter()
            .flat_map(|(_, ms)| ms.iter().cloned())
            .collect();
        // `offset`/`@` copied from arg0's FIRST selector (upstream
        // infoSelectHints' `parser.Inspect … "end traversal"` rule); no
        // selector → 0/None.
        let (offset_ms, at_ms) = match first_vector_selector(base_arg) {
            Some(vs) => (
                planner.resolve_offset_ms(&vs.offset, &vs.offset_expr)?,
                planner.resolve_at(&vs.at),
            ),
            None => (0, None),
        };
        let info_selector = planner.push_selector(
            metric_name,
            name_channel,
            sel_matchers,
            None,
            offset_ms,
            at_ms,
            true,
            false,
            false,
            // The synthetic info-family selector never annotates.
            0,
        );
        Ok(PlanExpr::Info {
            base: Box::new(base),
            info_selector,
            name_matchers: effective,
            data_matchers,
        })
    }
}

/// The parameterized range-window planning arms (issue #67) — out of
/// line since issue #128 (the `resolve_subquery_fields`/`plan_info`
/// precedent): `plan_call` sits on the plan recursion cycle whose
/// per-level debug-build frame budget sizes [`MAX_SUBQUERY_DEPTH`] —
/// these arms' locals must not ride every recursion frame.
#[inline(never)]
fn plan_over_time_param(
    planner: &mut Planner,
    name: &str,
    args: &[Box<Expr>],
) -> Result<PlanExpr, PromqlError> {
    if name == "quantile_over_time" {
        let [phi_arg, matrix_arg] = args else {
            return Err(unsupported("quantile_over_time() with != 2 arguments"));
        };
        let phi = plan_expr(planner, phi_arg)?;
        let source = plan_range_source(planner, name, matrix_arg)?;
        return Ok(PlanExpr::OverTimeParam {
            func: OverTimeParamFn::Quantile,
            source,
            args: vec![Box::new(phi)],
            // Issue #128: the first CALL argument as written — φ here.
            arg0_start: phi_arg.pos_start().unwrap_or(0),
        });
    }
    if name == "predict_linear" {
        let [matrix_arg, t_arg] = args else {
            return Err(unsupported("predict_linear() with != 2 arguments"));
        };
        let source = plan_range_source(planner, name, matrix_arg)?;
        let parameter = plan_expr(planner, t_arg)?;
        return Ok(PlanExpr::OverTimeParam {
            func: OverTimeParamFn::PredictLinear,
            source,
            args: vec![Box::new(parameter)],
            // Issue #128: the first CALL argument — the range arg here.
            arg0_start: matrix_arg.pos_start().unwrap_or(0),
        });
    }
    if !planner.experimental {
        return Err(unsupported(format!(
            "experimental function {name}() (requires promql-experimental-functions)"
        )));
    }
    let [matrix_arg, sf_arg, tf_arg] = args else {
        return Err(unsupported(
            "double_exponential_smoothing() with != 3 arguments",
        ));
    };
    let source = plan_range_source(planner, name, matrix_arg)?;
    let sf = plan_expr(planner, sf_arg)?;
    let tf = plan_expr(planner, tf_arg)?;
    Ok(PlanExpr::OverTimeParam {
        func: OverTimeParamFn::DoubleExpSmoothing,
        source,
        args: vec![Box::new(sf), Box::new(tf)],
        // Issue #128: the first CALL argument — the range arg here.
        arg0_start: matrix_arg.pos_start().unwrap_or(0),
    })
}

/// The `histogram_quantile(q, v)` planning arm (issue #37) — out of line
/// (the `resolve_subquery_fields`/`plan_info` precedent, extended to this
/// pre-existing arm by M7-A5b-i when the two new histogram arms below
/// pushed `plan_call`'s frame past [`MAX_SUBQUERY_DEPTH`]'s tuned budget):
/// `plan_call` sits on the plan recursion cycle whose per-level debug-build
/// frame budget sizes `MAX_SUBQUERY_DEPTH` — this arm's locals must not
/// ride every recursion frame.
#[inline(never)]
fn plan_histogram_quantile(
    planner: &mut Planner,
    args: &[Box<Expr>],
) -> Result<PlanExpr, PromqlError> {
    let [quantile_arg, expr_arg] = args else {
        return Err(unsupported("histogram_quantile() with != 2 arguments"));
    };
    let quantile = plan_expr(planner, quantile_arg)?;
    let expr = plan_expr(planner, expr_arg)?;
    Ok(PlanExpr::HistogramQuantile {
        quantile: Box::new(quantile),
        expr: Box::new(expr),
        // Issue #128: captured from the UNSTRIPPED arg ASTs, before any
        // paren-strip (upstream's `args[0/1].PositionRange()`).
        q_pos: quantile_arg.pos_start().unwrap_or(0),
        vec_pos: expr_arg.pos_start().unwrap_or(0),
    })
}

/// The `histogram_quantiles(v, label, q0, qs…)` planning arm (issue
/// #153) — out of line (the `resolve_subquery_fields`/`plan_info`
/// precedent): `plan_call` sits on the plan recursion cycle whose
/// per-level debug-build frame budget sizes [`MAX_SUBQUERY_DEPTH`] — this
/// arm's locals must not ride every recursion frame.
///
/// Experimental at the pin (`parser/functions.go:219`), gated like
/// `info()`. The vendored parser already enforces the oracle arity
/// (3..=12, `parse.go:832-844`) and per-argument types (arg 1 must be a
/// string — `check_args_match_types`), so the shape match here is
/// defense-in-depth for caller-supplied ASTs. The string label is
/// extracted BEFORE `plan_expr` (which rejects string literals — the
/// `label_replace` precedent); the vector arg plans before the quantile
/// args so any selector inside a quantile expression keeps its id in
/// source order.
#[inline(never)]
fn plan_histogram_quantiles(
    planner: &mut Planner,
    args: &[Box<Expr>],
) -> Result<PlanExpr, PromqlError> {
    if !planner.experimental {
        return Err(unsupported(
            "experimental function histogram_quantiles() (requires promql-experimental-functions)",
        ));
    }
    let [expr_arg, label_arg, q_args @ ..] = args else {
        return Err(unsupported("histogram_quantiles() with < 3 arguments"));
    };
    if q_args.is_empty() || q_args.len() > 10 {
        return Err(unsupported(
            "histogram_quantiles() with a quantile count outside 1..=10",
        ));
    }
    let label = plan_string_arg("histogram_quantiles", label_arg)?;
    let expr = plan_expr(planner, expr_arg)?;
    let quantiles = q_args
        .iter()
        .map(|q| plan_expr(planner, q).map(Box::new))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PlanExpr::HistogramQuantiles {
        expr: Box::new(expr),
        label,
        quantiles,
        // Issue #128 (`functions.go:2158-2198`): the vector arg for
        // resetHistograms + native-quantile annos, the STRING-LABEL arg
        // for forced-monotonicity, args[2+i] per quantile.
        vec_pos: expr_arg.pos_start().unwrap_or(0),
        label_pos: label_arg.pos_start().unwrap_or(0),
        q_pos: q_args.iter().map(|q| q.pos_start().unwrap_or(0)).collect(),
    })
}

/// `name` -> the matching [`HistogramAccessorFn`] discriminant, or `None`.
/// A tiny, non-recursive lookup (no `plan_expr` call), so it stays inline
/// in `plan_call` without affecting the recursion-cycle frame budget (see
/// [`plan_histogram_accessor`]'s own doc for the functions that DO need
/// the out-of-line split).
fn histogram_accessor_fn(name: &str) -> Option<HistogramAccessorFn> {
    match name {
        "histogram_count" => Some(HistogramAccessorFn::Count),
        "histogram_sum" => Some(HistogramAccessorFn::Sum),
        "histogram_avg" => Some(HistogramAccessorFn::Avg),
        "histogram_stddev" => Some(HistogramAccessorFn::StdDev),
        "histogram_stdvar" => Some(HistogramAccessorFn::StdVar),
        _ => None,
    }
}

/// The single-vector-argument native-histogram accessor planning arm
/// (M7-A5b-i) — out of line (the `resolve_subquery_fields`/`plan_info`
/// precedent): `plan_call` sits on the plan recursion cycle whose
/// per-level debug-build frame budget sizes [`MAX_SUBQUERY_DEPTH`] — this
/// arm's locals must not ride every recursion frame.
#[inline(never)]
fn plan_histogram_accessor(
    planner: &mut Planner,
    name: &str,
    func: HistogramAccessorFn,
    args: &[Box<Expr>],
) -> Result<PlanExpr, PromqlError> {
    let [arg] = args else {
        return Err(unsupported(format!("{name}() with != 1 argument")));
    };
    let arg = plan_expr(planner, arg)?;
    Ok(PlanExpr::HistogramAccessor {
        func,
        arg: Box::new(arg),
    })
}

/// The `histogram_fraction(lower, upper, v)` planning arm (M7-A5b-i) — out
/// of line, same rationale as [`plan_histogram_accessor`].
#[inline(never)]
fn plan_histogram_fraction(
    planner: &mut Planner,
    args: &[Box<Expr>],
) -> Result<PlanExpr, PromqlError> {
    let [lower_arg, upper_arg, expr_arg] = args else {
        return Err(unsupported("histogram_fraction() with != 3 arguments"));
    };
    let lower = plan_expr(planner, lower_arg)?;
    let upper = plan_expr(planner, upper_arg)?;
    let expr = plan_expr(planner, expr_arg)?;
    Ok(PlanExpr::HistogramFraction {
        lower: Box::new(lower),
        upper: Box::new(upper),
        expr: Box::new(expr),
        // Issue #128: `functions.go:2047` (lower) / `:2036` (vector).
        lower_pos: lower_arg.pos_start().unwrap_or(0),
        vec_pos: expr_arg.pos_start().unwrap_or(0),
    })
}

/// The first `VectorSelector` in pre-order source order — the port of
/// upstream `infoSelectHints`'s `parser.Inspect(expr, …)` walk (which
/// captures the first selector's `Timestamp`/`OriginalOffset` and ends
/// traversal). Child order mirrors the pinned `parser.ChildrenIter`:
/// aggregate body before its param, binary LHS before RHS, call args in
/// source order, a matrix selector yields its inner vector selector.
fn first_vector_selector(expr: &Expr) -> Option<&VectorSelector> {
    match expr {
        Expr::VectorSelector(vs) => Some(vs),
        Expr::MatrixSelector(ms) => Some(&ms.vs),
        Expr::Paren(p) => first_vector_selector(&p.expr),
        Expr::Unary(u) => first_vector_selector(&u.expr),
        Expr::Subquery(sq) => first_vector_selector(&sq.expr),
        Expr::Aggregate(agg) => first_vector_selector(&agg.expr)
            .or_else(|| agg.param.as_deref().and_then(first_vector_selector)),
        Expr::Binary(bin) => {
            first_vector_selector(&bin.lhs).or_else(|| first_vector_selector(&bin.rhs))
        }
        Expr::Call(call) => call.args.args.iter().find_map(|a| first_vector_selector(a)),
        Expr::NumberLiteral(_) | Expr::StringLiteral(_) | Expr::Extension(_) => None,
    }
}

/// Extracts a string-literal argument for the label/sort functions
/// (issue #68): parentheses are stripped first — the vendored
/// `label_replace((((testmetric))), (("dst")), …)` case requires it —
/// then the literal's value is taken **directly from the AST**
/// (`plan_expr` rejects `Expr::StringLiteral` outright, so string
/// arguments never route through it).
fn plan_string_arg(func: &str, expr: &Expr) -> Result<String, PromqlError> {
    match unwrap_parens(expr) {
        Expr::StringLiteral(s) => Ok(s.val.clone()),
        _ => Err(unsupported(format!(
            "{func}() with a non-string-literal string argument"
        ))),
    }
}

fn agg_op(op: token::TokenType) -> Option<AggOp> {
    match op.id() {
        id if id == token::T_SUM => Some(AggOp::Sum),
        id if id == token::T_AVG => Some(AggOp::Avg),
        id if id == token::T_MIN => Some(AggOp::Min),
        id if id == token::T_MAX => Some(AggOp::Max),
        id if id == token::T_COUNT => Some(AggOp::Count),
        id if id == token::T_GROUP => Some(AggOp::Group),
        id if id == token::T_TOPK => Some(AggOp::Topk),
        id if id == token::T_BOTTOMK => Some(AggOp::Bottomk),
        // Issue #69 (M6-06). `count_values` deliberately absent: it plans
        // to `PlanExpr::CountValues` (string parameter), not an `AggOp`.
        id if id == token::T_STDDEV => Some(AggOp::Stddev),
        id if id == token::T_STDVAR => Some(AggOp::Stdvar),
        id if id == token::T_QUANTILE => Some(AggOp::Quantile),
        id if id == token::T_LIMITK => Some(AggOp::LimitK),
        id if id == token::T_LIMIT_RATIO => Some(AggOp::LimitRatio),
        _ => None,
    }
}

/// Strips every layer of `Expr::Paren` wrapping, returning the innermost
/// non-paren expression — mirrors `plan_expr`'s own `Expr::Paren(p) =>
/// plan_expr(planner, &p.expr)` transparent unwrap, so raw-AST structural
/// checks performed *before* planning (e.g. [`plan_string_arg`]'s
/// paren-stripped string literals, `absent`/`timestamp`'s bare-selector
/// detection) agree with what planning itself would see. `((up))`
/// unwraps to `up` in two iterations; a non-paren expression unwraps to
/// itself in zero.
fn unwrap_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(paren) = expr {
        expr = &paren.expr;
    }
    expr
}

fn plan_aggregate(planner: &mut Planner, agg: &AggregateExpr) -> Result<PlanExpr, PromqlError> {
    let grouping = agg.modifier.as_ref().map(|modifier| match modifier {
        LabelModifier::Include(ls) => Grouping {
            without: false,
            labels: ls.labels.clone(),
        },
        LabelModifier::Exclude(ls) => Grouping {
            without: true,
            labels: ls.labels.clone(),
        },
    });

    // Issue #69 (M6-06): `count_values(label, v)` — its parameter is a
    // *string* (the injected value-label name), which the shared
    // scalar-`param` path below cannot carry, so it branches to the
    // dedicated `PlanExpr::CountValues` variant before `agg_op` (which
    // deliberately does not map `T_COUNT_VALUES`). The label name is
    // validated here at plan time (upstream errors inside the engine;
    // this mirrors `label_replace`'s before-the-loop dst check, so it
    // errors even over an empty selection). The vendored parser already
    // type-checks the parameter as a string and requires it, so both
    // rejections below are defense-in-depth.
    if agg.op.id() == token::T_COUNT_VALUES {
        let Some(param) = &agg.param else {
            return Err(unsupported("count_values without a label parameter"));
        };
        let label = plan_string_arg("count_values", param)?;
        if !crate::eval::labels::is_valid_label_name(&label) {
            return Err(PromqlError::LabelSet {
                detail: format!("invalid label name \"{label}\""),
            });
        }
        let expr = plan_expr(planner, &agg.expr)?;
        return Ok(PlanExpr::CountValues {
            label,
            expr: Box::new(expr),
            grouping,
        });
    }

    let Some(op) = agg_op(agg.op) else {
        return Err(unsupported(format!("aggregation operator {}", agg.op)));
    };
    // Issue #69 (M6-06): `limitk`/`limit_ratio` are the two experimental
    // aggregation operators (lex.go IsExperimentalAggregator) — gated by
    // name exactly like the experimental functions (plan_call), before
    // any other work.
    if matches!(op, AggOp::LimitK | AggOp::LimitRatio) && !planner.experimental {
        return Err(unsupported(format!(
            "experimental function {}() (requires promql-experimental-functions)",
            agg.op
        )));
    }
    let param = match &agg.param {
        Some(p) => Some(Box::new(plan_expr(planner, p)?)),
        None => None,
    };
    // Defense-in-depth: the vendored parser's `is_aggregator_with_param`
    // already requires the parameter for all five at parse time.
    if matches!(
        op,
        AggOp::Topk | AggOp::Bottomk | AggOp::Quantile | AggOp::LimitK | AggOp::LimitRatio
    ) && param.is_none()
    {
        return Err(unsupported(format!(
            "{} without its required parameter",
            agg.op
        )));
    }
    // Issue #69 (M6-06) lifted the M2 `group`-over-a-bare-selector-only
    // restriction (see `AggOp`'s doc): every operator body plans
    // generally; a range-vector body still fails through `plan_expr`'s
    // own `Expr::MatrixSelector` arm (a genuine matrix type error —
    // upstream's parser rejects that shape before it ever reaches us).
    let expr = plan_expr(planner, &agg.expr)?;
    Ok(PlanExpr::Aggregate {
        op,
        expr: Box::new(expr),
        param,
        grouping,
        // Issue #128: inner-expr / param / whole-node positions — see
        // the variant doc for the upstream per-site split.
        expr_pos: agg.expr.pos_start().unwrap_or(0),
        param_pos: agg.param.as_ref().map(|p| p.pos_start().unwrap_or(0)),
        self_pos: agg.pos.start().unwrap_or(0),
    })
}

fn bin_op(op: token::TokenType) -> Option<BinOp> {
    match op.id() {
        id if id == token::T_ADD => Some(BinOp::Add),
        id if id == token::T_SUB => Some(BinOp::Sub),
        id if id == token::T_MUL => Some(BinOp::Mul),
        id if id == token::T_DIV => Some(BinOp::Div),
        id if id == token::T_MOD => Some(BinOp::Mod),
        id if id == token::T_POW => Some(BinOp::Pow),
        id if id == token::T_ATAN2 => Some(BinOp::Atan2),
        id if id == token::T_EQLC => Some(BinOp::Eq),
        id if id == token::T_NEQ => Some(BinOp::Ne),
        id if id == token::T_LSS => Some(BinOp::Lt),
        id if id == token::T_LTE => Some(BinOp::Le),
        id if id == token::T_GTR => Some(BinOp::Gt),
        id if id == token::T_GTE => Some(BinOp::Ge),
        id if id == token::T_TRIM_UPPER => Some(BinOp::TrimUpper),
        id if id == token::T_TRIM_LOWER => Some(BinOp::TrimLower),
        _ => None,
    }
}

fn set_op_token(op: token::TokenType) -> Option<SetOp> {
    match op.id() {
        id if id == token::T_LAND => Some(SetOp::And),
        id if id == token::T_LOR => Some(SetOp::Or),
        id if id == token::T_LUNLESS => Some(SetOp::Unless),
        _ => None,
    }
}

/// Converts the vendored modifier's `on`/`ignoring` clause into
/// [`Matching`] (shared by the arithmetic/comparison and set-op paths).
fn matching_of(matching: Option<&LabelModifier>) -> Matching {
    match matching {
        None => Matching::default_ignoring_none(),
        Some(LabelModifier::Include(ls)) => Matching {
            on: true,
            labels: ls.labels.clone(),
        },
        Some(LabelModifier::Exclude(ls)) => Matching {
            on: false,
            labels: ls.labels.clone(),
        },
    }
}

/// The named experimental rejection for every `fill`/`fill_left`/
/// `fill_right` spelling with the flag off (issue #70 fill-gating delta:
/// the #81 blanket reject reworded to the experimental-rejection form —
/// upstream gates the fill grammar behind `EnableBinopFillModifiers`,
/// mirrored on [`PlanParams::experimental_functions`]).
fn fill_requires_experimental() -> PromqlError {
    unsupported(
        "experimental fill/fill_left/fill_right (binary-operator fill modifier) (requires \
         promql-experimental-functions)",
    )
}

/// Issue #964 part 3a: whether `expr` returns, under the evaluator with node
/// state, one label-set allocation per series at every step: a selector, a
/// scalar literal, an aggregate whose groups part 2 keeps, a matching node
/// over such inputs, or a kept `label_replace`. Anything else (a
/// `label_join`, `count_values`, a function that rebuilds labels) is
/// treated as new every step.
fn address_stable(expr: &PlanExpr) -> bool {
    match expr {
        PlanExpr::Selector(_) | PlanExpr::Scalar(_) => true,
        PlanExpr::Aggregate { op, param, .. } => {
            param.is_none()
                && matches!(
                    op,
                    AggOp::Sum
                        | AggOp::Avg
                        | AggOp::Min
                        | AggOp::Max
                        | AggOp::Count
                        | AggOp::Group
                        | AggOp::Stddev
                        | AggOp::Stdvar
                )
        }
        PlanExpr::Binary {
            lhs,
            rhs,
            fill,
            matching,
            ..
        } => {
            *fill == FillValues::default()
                && crate::eval::match_by_labels(matching)
                && address_stable(lhs)
                && address_stable(rhs)
        }
        PlanExpr::SetOp {
            lhs, rhs, matching, ..
        } => crate::eval::match_by_labels(matching) && address_stable(lhs) && address_stable(rhs),
        PlanExpr::LabelReplace { keep, .. } => *keep,
        _ => false,
    }
}

/// Issue #70 (M6-07): `and`/`or`/`unless`. The vendored parser's
/// `check_ast_for_binary_expr` already guarantees both operands are
/// vector-typed ("set operator ... not allowed in binary scalar
/// expression"), rejects `group_left`/`group_right` ("no grouping allowed
/// for ... operation") and `bool` (comparison-only) — only the fill
/// modifier is unchecked there, so it is rejected here exactly like
/// upstream parse.go @ 40af9c2 ("filling in missing series not allowed
/// for set operators"), behind the experimental gate first so the
/// flag-off path stays the uniform named rejection.
fn plan_set_op(
    planner: &mut Planner,
    bin: &BinaryExpr,
    op: SetOp,
) -> Result<PlanExpr, PromqlError> {
    if let Some(modifier) = &bin.modifier
        && (modifier.fill_values.lhs.is_some() || modifier.fill_values.rhs.is_some())
    {
        if !planner.experimental {
            return Err(fill_requires_experimental());
        }
        return Err(PromqlError::BadMatching {
            detail: "filling in missing series not allowed for set operators".to_string(),
        });
    }
    let matching = matching_of(bin.modifier.as_ref().and_then(|m| m.matching.as_ref()));
    let lhs = plan_expr(planner, &bin.lhs)?;
    let rhs = plan_expr(planner, &bin.rhs)?;
    if crate::eval::match_by_labels(&matching) {
        planner.match_nodes = true;
    }
    Ok(PlanExpr::SetOp {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        matching,
    })
}

fn plan_binary(planner: &mut Planner, bin: &BinaryExpr) -> Result<PlanExpr, PromqlError> {
    if let Some(op) = set_op_token(bin.op) {
        return plan_set_op(planner, bin, op);
    }
    let Some(op) = bin_op(bin.op) else {
        return Err(unsupported(format!("binary operator {}", bin.op)));
    };

    // Upstream's scalar-operand guard is *typed*, not runtime: parse.go
    // (@ 40af9c2, the checkAST BinaryExpr arm) inspects the operands'
    // static value types — mirrored here via the vendored AST's own
    // `value_type()`.
    let scalar_operand = bin.lhs.value_type() == crate::parser::ValueType::Scalar
        || bin.rhs.value_type() == crate::parser::ValueType::Scalar;

    let (bool_modifier, matching, group, fill) = match &bin.modifier {
        None => (
            false,
            Matching::default_ignoring_none(),
            Group::OneToOne,
            FillValues::default(),
        ),
        Some(modifier) => {
            let fill = FillValues {
                lhs: modifier.fill_values.lhs,
                rhs: modifier.fill_values.rhs,
            };
            let fill_present = fill.lhs.is_some() || fill.rhs.is_some();
            // Issue #70 (M6-07), superseding #81's blanket reject: real
            // fill semantics exist now, but only behind the experimental
            // flag (upstream's own `EnableBinopFillModifiers` posture).
            if fill_present && !planner.experimental {
                return Err(fill_requires_experimental());
            }
            if scalar_operand {
                // parse.go:807-814 exactly (issue #70 plan v2 D4, as
                // amended by the round-2 adjudication): with a scalar
                // operand, error ONLY on a non-empty `on`/`ignoring`
                // label list or a fill value — then discard the whole
                // matching modifier (`group_left`/`group_right` with
                // empty matching is SILENTLY discarded, like upstream's
                // `n.VectorMatching = nil`). `bool` survives the discard
                // (it lives outside upstream's VectorMatching). The
                // non-empty-labels arm is defense-in-depth: the vendored
                // parser already rejects it at parse time ("vector
                // matching only allowed between vectors").
                let labels_nonempty = bin
                    .modifier
                    .as_ref()
                    .and_then(|m| m.matching.as_ref())
                    .is_some_and(|lm| !lm.labels().labels.is_empty());
                if labels_nonempty {
                    return Err(PromqlError::BadMatching {
                        detail: "vector matching only allowed between instant vectors".to_string(),
                    });
                }
                if fill_present {
                    return Err(PromqlError::BadMatching {
                        detail: "filling in missing series only allowed between instant vectors"
                            .to_string(),
                    });
                }
                (
                    modifier.return_bool,
                    Matching::default_ignoring_none(),
                    Group::OneToOne,
                    FillValues::default(),
                )
            } else {
                let group = match &modifier.card {
                    // `ManyToMany` is set-operator-only (the vendored
                    // parser only ever assigns it in the set-op arm, which
                    // routes to `plan_set_op` above) — unreachable here
                    // through `parse()`, folded into the one-to-one arm
                    // rather than left as a panic path.
                    VectorMatchCardinality::OneToOne | VectorMatchCardinality::ManyToMany => {
                        Group::OneToOne
                    }
                    VectorMatchCardinality::ManyToOne(ls) => Group::Left(ls.labels.clone()),
                    VectorMatchCardinality::OneToMany(ls) => Group::Right(ls.labels.clone()),
                };
                (
                    modifier.return_bool,
                    matching_of(modifier.matching.as_ref()),
                    group,
                    fill,
                )
            }
        }
    };

    let lhs = plan_expr(planner, &bin.lhs)?;
    let rhs = plan_expr(planner, &bin.rhs)?;
    if !scalar_operand && fill == FillValues::default() && crate::eval::match_by_labels(&matching) {
        planner.match_nodes = true;
    }
    Ok(PlanExpr::Binary {
        op,
        lhs: Box::new(lhs),
        rhs: Box::new(rhs),
        bool_modifier,
        scalar_operand,
        matching,
        group,
        fill,
        // Issue #128: `e.PositionRange().Start` ≡ the LHS start.
        pos_start: bin.lhs.pos_start().unwrap_or(0),
    })
}

fn plan_expr(planner: &mut Planner, expr: &Expr) -> Result<PlanExpr, PromqlError> {
    match expr {
        Expr::VectorSelector(vs) => plan_vector_selector(planner, vs),
        Expr::MatrixSelector(_) => Err(unsupported(
            "range vector used outside rate/irate/increase/delta/*_over_time",
        )),
        Expr::Call(call) => plan_call(planner, call),
        Expr::Aggregate(agg) => plan_aggregate(planner, agg),
        Expr::Binary(bin) => plan_binary(planner, bin),
        Expr::Paren(p) => plan_expr(planner, &p.expr),
        Expr::NumberLiteral(n) => Ok(PlanExpr::Scalar(n.val)),
        // A NESTED string literal (issue #86): the top-level form is
        // lifted by `plan` itself before this walker runs, and every
        // legitimate nested string position (function label/regex
        // arguments) routes through `plan_string_arg` — anything reaching
        // here (`"a" + 1`, `sum("x")`, …) is genuinely unplannable.
        Expr::StringLiteral(_) => Err(unsupported("string literal")),
        // Issue #83 (adjudicated fold from the M6-08 split), reworked by
        // issue #124 (M7-A6): unary minus desugars to `operand * -1` —
        // upstream semantics exactly (unary minus is arithmetic-class:
        // per-element negation, `__name__` dropped like every arithmetic
        // operator; scalar operands negate through the same scalar-scalar
        // path). The vendored parser folds unary over a bare number
        // literal itself, so this arm only sees composite operands
        // (`-metric`, `-10^3` ≡ `-(10^3)`, `---m`). Pinned by
        // `at_modifier.test:61,65` (`-metric @ 100`, `---metric @ 100`).
        //
        // **`Mul`, not `Sub` (M7-A6 fix):** the ORIGINAL `0 - operand`
        // desugaring was byte-identical to upstream for floats
        // (`0.0 - x == -x`), but the pin does NOT actually evaluate
        // `-metric` as a scalar-vector subtraction at all — `UnaryExpr`
        // has its OWN dedicated engine case (`engine.go:2461-2480`) that
        // negates floats and `Mul(-1)`s histograms directly. A `0 -
        // histogram` genuinely has no disposal in the pin's own binop
        // matrix (`vectorElemBinop`'s `hlhs==nil,hrhs!=nil` case supports
        // only `MUL`; `SUB` there returns `IncompatibleTypesInBinOpInfo`
        // and drops) — so the old desugaring silently dropped every
        // histogram-valued unary-minus operand (`native_histograms.test`
        // `-histogram_mul_div`/`-metric`). `operand * -1` uses the
        // SYMMETRIC disposal the pin's matrix DOES support in both
        // scalar-position arrangements (`hlhs!=nil,hrhs==nil,MUL` ⇒
        // `hlhs.Copy().Mul(rhs)`), is bit-identical to `0 - x` for every
        // float value (including signed zero and infinities), and
        // preserves the same arithmetic-class `__name__`-drop semantics
        // (`eval/binop.rs::vector_scalar` drops uniformly across every
        // non-comparison operator, not `Sub`-specific).
        Expr::Unary(unary) => {
            let operand = plan_expr(planner, &unary.expr)?;
            Ok(PlanExpr::Binary {
                op: BinOp::Mul,
                lhs: Box::new(operand),
                rhs: Box::new(PlanExpr::Scalar(-1.0)),
                bool_modifier: false,
                scalar_operand: true,
                matching: Matching::default_ignoring_none(),
                group: Group::OneToOne,
                fill: FillValues::default(),
                // Issue #128: the desugared node's position is the unary
                // expression's own start (its sign token) — upstream's
                // dedicated UnaryExpr engine case never annotates, but
                // this desugar routes through the binop path, so the
                // nearest-node position is the honest one.
                pos_start: unary.pos.start().unwrap_or(0),
            })
        }
        // Issue #83: subqueries plan only as range-function arguments
        // ([`plan_range_source`]) — a bare subquery in a vector/scalar
        // position mirrors the bare-`MatrixSelector` rejection above.
        Expr::Subquery(SubqueryExpr { .. }) => Err(unsupported(
            "subquery used outside a range-vector function argument",
        )),
        Expr::Extension(_) => Err(unsupported("extension expression")),
    }
}

// ---------------------------------------------------------------------------
// Step-invariance classification (issue #88)
// ---------------------------------------------------------------------------

/// Plan-time step-invariance classification (issue #88): whether `expr`'s
/// value is provably independent of the evaluation step time
/// (`invariant`), and whether the node is a legal once-and-copy cache
/// root (`wrappable`). Mirrors upstream `preprocessExprHelper`
/// (`promql/engine.go:4509-4610` at the pinned v3.13.0 SHA) EXACTLY,
/// including its two quirks:
///
/// - **Aggregate params are IGNORED** — upstream's `AggregateExpr` arm
///   returns `preprocessExprHelper(n.Expr)` alone, so
///   `topk(time() % 2, m @ 10)` freezes the WHOLE aggregate (an
///   eval-time-dependent `k` included) at the range start
///   (oracle-confirmed at the pin, plan v2 Δ1). `histogram_quantile`/
///   binary operands are NOT quirked — their params flow through the
///   `Call`/`BinaryExpr` arms' all-args AND.
/// - **`timestamp()` of a bare `@`-fixed selector is invariant** despite
///   `timestamp` being `@`-modifier-unsafe (upstream
///   `isTimestampWithAllArgsStepInvariantSafe`): the returned value is
///   the fixed sample's own timestamp. Any computed argument reads the
///   step time and stays variant.
///
/// The exclusion set is `AtModifierUnsafeFunctions`
/// (`promql/functions.go:2654`): `time`, the eight date/time-field
/// functions, `predict_linear`, `timestamp` (plus `range`/`step`/
/// `start`/`end`, which have no [`PlanExpr`] node in this subset — they
/// resolve at plan time). `invariant && !wrappable` is the
/// scalar/string-literal shape (upstream `NumberLiteral`/`StringLiteral`:
/// constant, but never worth a wrapper of its own).
///
/// [`PlanExpr::Info`] is deliberately `(false, false)` — a marked info()
/// root would interact with the per-step `InfoCache`/`prepare_info`
/// machinery (#82) for no value change (conservative; forgoes only a
/// perf micro-win on an experimental function).
///
/// Classification is memoized by node address (code review round 1,
/// finding 3): the prepare walk in `eval` classifies a node, then
/// descends and classifies its children — without the memo a left-deep
/// chain re-walks every suffix (quadratic). With it, each node's verdict
/// is computed exactly once per [`StepInvariance`] instance (O(n) total,
/// gated by `eval::tests::the_prepare_walk_classifies_each_node_once`),
/// and instances live no longer than one `evaluate` call — the same
/// borrowed-plan address-stability argument as the eval-side caches.
#[derive(Debug)]
pub(crate) struct StepInvariance<'a> {
    selectors: &'a [SelectorSpec],
    memo: std::collections::HashMap<*const PlanExpr, (bool, bool)>,
    /// Genuine (non-memo-hit) classification executions — the O(n)
    /// single-pass observable, test-only.
    #[cfg(test)]
    pub(crate) computed: u64,
}

impl<'a> StepInvariance<'a> {
    pub(crate) fn new(selectors: &'a [SelectorSpec]) -> Self {
        Self {
            selectors,
            memo: std::collections::HashMap::new(),
            #[cfg(test)]
            computed: 0,
        }
    }

    /// The memoizing entry point: `(invariant, wrappable)` for `expr`.
    pub(crate) fn classify(&mut self, expr: &PlanExpr) -> (bool, bool) {
        let addr = expr as *const PlanExpr;
        if let Some(&verdict) = self.memo.get(&addr) {
            return verdict;
        }
        #[cfg(test)]
        {
            self.computed += 1;
        }
        let verdict = self.compute(expr);
        self.memo.insert(addr, verdict);
        verdict
    }

    /// The per-variant table (see the struct doc for provenance).
    fn compute(&mut self, expr: &PlanExpr) -> (bool, bool) {
        match expr {
            // Upstream NumberLiteral/StringLiteral: constant, never
            // wrapped.
            PlanExpr::Scalar(_) | PlanExpr::StringLiteral(_) => (true, false),
            // Issue #154: root-only, instant-only — the instant path
            // short-circuits before any step-invariance pass, so this
            // node is never classified in practice; never wrapped.
            PlanExpr::RangeVector { .. } => (false, false),
            // Upstream VectorSelector: `n.Timestamp != nil` twice over.
            PlanExpr::Selector(id) => {
                let inv = self.selectors[*id].at_ms.is_some();
                (inv, inv)
            }
            // Calls over a range source (functions all `@`-safe):
            // upstream routes the MatrixSelector/SubqueryExpr arms —
            // invariance is the source's own `@` (`n.Timestamp != nil`),
            // and the matrix selector itself is never wrapped (the
            // enclosing call is).
            PlanExpr::RangeFn { source, .. }
            | PlanExpr::OverTime { source, .. }
            | PlanExpr::AbsentOverTime { source } => {
                let inv = range_source_invariant(source, self.selectors);
                (inv, inv)
            }
            PlanExpr::OverTimeParam {
                func, source, args, ..
            } => {
                let inv = !over_time_param_fn_is_at_modifier_unsafe(*func)
                    && range_source_invariant(source, self.selectors)
                    && args.iter().all(|a| self.classify(a).0);
                (inv, inv)
            }
            // Single-vector-argument `@`-safe calls: all args invariant
            // ⟺ the arg is (label/string parameters are literals).
            PlanExpr::Absent { arg, .. }
            | PlanExpr::Sort { arg, .. }
            | PlanExpr::SortByLabel { arg, .. }
            | PlanExpr::LabelReplace { arg, .. }
            | PlanExpr::LabelJoin { arg, .. }
            | PlanExpr::ScalarOf { arg }
            | PlanExpr::VectorOf { arg } => {
                let inv = self.classify(arg).0;
                (inv, inv)
            }
            // `time()` and the date/time-field functions are
            // `@`-modifier-unsafe regardless of their arguments.
            PlanExpr::Time | PlanExpr::DateFn { .. } => (false, false),
            // The `isTimestampWithAllArgsStepInvariantSafe` special
            // case: a bare `@`-fixed selector argument is invariant (the
            // fixed sample time); everything else keeps `timestamp`
            // unsafe.
            PlanExpr::Timestamp { bare_selector, .. } => match bare_selector {
                Some(id) if self.selectors[*id].at_ms.is_some() => (true, true),
                _ => (false, false),
            },
            PlanExpr::HistogramQuantile { quantile, expr, .. } => {
                let inv = self.classify(quantile).0 && self.classify(expr).0;
                (inv, inv)
            }
            PlanExpr::HistogramQuantiles {
                expr, quantiles, ..
            } => {
                let inv = self.classify(expr).0 && quantiles.iter().all(|q| self.classify(q).0);
                (inv, inv)
            }
            PlanExpr::HistogramAccessor { arg, .. } => {
                let inv = self.classify(arg).0;
                (inv, inv)
            }
            PlanExpr::HistogramFraction {
                lower, upper, expr, ..
            } => {
                let inv = self.classify(lower).0 && self.classify(upper).0 && self.classify(expr).0;
                (inv, inv)
            }
            // The param-IGNORING quirk: upstream's AggregateExpr arm
            // returns `preprocessExprHelper(n.Expr)` verbatim — the
            // param is neither classified nor ever wrapped.
            // `CountValues`' param is a string literal, so the same rule
            // is trivially exact for it.
            PlanExpr::Aggregate { expr, .. } | PlanExpr::CountValues { expr, .. } => {
                self.classify(expr)
            }
            PlanExpr::Compare { first, second, .. } => {
                let inv = self.classify(first).0 && self.classify(second).0;
                (inv, inv)
            }
            PlanExpr::Binary { lhs, rhs, .. } | PlanExpr::SetOp { lhs, rhs, .. } => {
                let inv = self.classify(lhs).0 && self.classify(rhs).0;
                (inv, inv)
            }
            PlanExpr::MathFn {
                arg, scalar_args, ..
            } => {
                let inv = self.classify(arg).0 && scalar_args.iter().all(|a| self.classify(a).0);
                (inv, inv)
            }
            PlanExpr::ScalarFn { args, .. } => {
                let inv = args.iter().all(|a| self.classify(a).0);
                (inv, inv)
            }
            PlanExpr::Info { .. } => (false, false),
        }
    }
}

/// `n.Timestamp != nil` for a range source: the matrix selector's own
/// `@` ([`SelectorSpec::at_ms`]) or the subquery node's
/// ([`SubqueryPlan::at_ms`]). A subquery's invariance is SOLELY its own
/// `@` — upstream never consults the inner expression for it (the inner
/// is handled inside the subquery's own evaluation, which #88
/// deliberately does not descend into — adjudicated Δ3).
fn range_source_invariant(source: &RangeSource, selectors: &[SelectorSpec]) -> bool {
    match source {
        RangeSource::Selector(id) => selectors[*id].at_ms.is_some(),
        RangeSource::Subquery(sq) => sq.at_ms.is_some(),
        RangeSource::Chart(window) => window.at_ms.is_some(),
    }
}

/// The `AtModifierUnsafeFunctions` membership for the parameterized
/// range-window functions: only `predict_linear` (its intercept is the
/// evaluation step time); `quantile_over_time`/
/// `double_exponential_smoothing` are safe.
fn over_time_param_fn_is_at_modifier_unsafe(func: OverTimeParamFn) -> bool {
    matches!(func, OverTimeParamFn::PredictLinear)
}

/// Issue #820: the matchers of a profiles label selector, in written order,
/// each value as written: a regex reaches the database uncompiled.
pub fn metric_selector(query: &str) -> Result<Vec<LabelMatcher>, PromqlError> {
    Ok(crate::parser::parse_metric_selector(query)?
        .into_iter()
        .map(|(key, op, value)| LabelMatcher {
            key,
            op: match op {
                SelectorOp::Eq => MatchOp::Eq,
                SelectorOp::Neq => MatchOp::Neq,
                SelectorOp::Re => MatchOp::Re,
                SelectorOp::Nre => MatchOp::Nre,
            },
            value,
        })
        .collect())
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::parser::parse;

    fn params() -> PlanParams {
        PlanParams {
            start_ms: 1_000_000,
            end_ms: 1_000_000,
            step_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        }
    }

    fn params_experimental() -> PlanParams {
        PlanParams {
            experimental_functions: true,
            ..params()
        }
    }

    // --- issue #150: extended range-selector modifiers ---

    fn plan_err(query: &str, plan_params: PlanParams) -> String {
        let expr = parse(query).unwrap();
        plan(&expr, plan_params).unwrap_err().to_string()
    }

    #[test]
    fn extended_modifier_gate_off_rejects_verbatim() {
        // The experimental gate (params(): experimental_functions=false)
        // fires BEFORE the allow-list, with parse.go's verbatim message.
        assert!(
            plan_err("rate(m[1m] anchored)", params())
                .contains("anchored modifier is experimental and not enabled")
        );
        assert!(
            plan_err("rate(m[1m] smoothed)", params())
                .contains("smoothed modifier is experimental and not enabled")
        );
        // Instant selector variant too.
        assert!(
            plan_err("m smoothed", params())
                .contains("smoothed modifier is experimental and not enabled")
        );
    }

    #[test]
    fn smoothed_allow_list_rejects_every_corpus_case_verbatim() {
        let want = "smoothed modifier can only be used with: delta, increase, rate";
        for (query, func) in [
            ("deriv(foo[3m] smoothed)", "deriv"),
            ("resets(foo[3m] smoothed)", "resets"),
            ("changes(foo[3m] smoothed)", "changes"),
            ("max_over_time(foo[3m] smoothed)", "max_over_time"),
            ("predict_linear(foo[3m] smoothed, 4)", "predict_linear"),
        ] {
            let msg = plan_err(query, params_experimental());
            assert!(
                msg.contains(&format!("{want} - not with {func}")),
                "{query}: {msg}"
            );
        }
    }

    #[test]
    fn anchored_allow_list_rejects_every_corpus_case_verbatim() {
        let want =
            "anchored modifier can only be used with: changes, delta, increase, rate, resets";
        for (query, func) in [
            ("deriv(foo[3m] anchored)", "deriv"),
            ("max_over_time(foo[3m] anchored)", "max_over_time"),
            ("predict_linear(foo[3m] anchored, 4)", "predict_linear"),
            ("irate(m[1m] anchored)", "irate"),
        ] {
            let msg = plan_err(query, params_experimental());
            assert!(
                msg.contains(&format!("{want} - not with {func}")),
                "{query}: {msg}"
            );
        }
    }

    #[test]
    fn anchored_resets_and_changes_plan_ok() {
        for query in ["resets(foo[3m] anchored)", "changes(foo[3m] anchored)"] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params_experimental())
                .unwrap_or_else(|e| panic!("{query} should plan: {e}"));
            assert_eq!(
                planned.selectors.len(),
                1,
                "{query} emits exactly one selector"
            );
            assert!(planned.selectors[0].anchored);
        }
    }

    #[test]
    fn smoothed_fetch_window_widens_only_the_upper_bound() {
        // A smoothed selector's fetch upper bound is the plain upper + one
        // lookback; the lower bound is byte-equal to plain. Compared against
        // the same query without the modifier.
        let plan_params = params_experimental();
        let smoothed = plan(&parse("rate(m[1m] smoothed)").unwrap(), plan_params).unwrap();
        let plain = plan(&parse("rate(m[1m])").unwrap(), plan_params).unwrap();
        let (s_lo, s_hi) = smoothed.selectors[0].fetch_window(&plan_params);
        let (p_lo, p_hi) = plain.selectors[0].fetch_window(&plan_params);
        assert_eq!(s_lo, p_lo, "smoothed lower bound unchanged");
        assert_eq!(
            s_hi,
            p_hi + DEFAULT_LOOKBACK_MS,
            "smoothed upper += lookback"
        );
        // Exactly one selector — no extra fetch (Tier-1 pushdown invariance).
        assert_eq!(smoothed.selectors.len(), 1);
    }

    #[test]
    fn anchored_fetch_window_is_byte_equal_to_plain() {
        // The existing conservative lower-bound lookback subtraction already
        // covers the anchor sample — anchored needs no fetch change.
        let plan_params = params_experimental();
        let anchored = plan(&parse("rate(m[1m] anchored)").unwrap(), plan_params).unwrap();
        let plain = plan(&parse("rate(m[1m])").unwrap(), plan_params).unwrap();
        assert_eq!(
            anchored.selectors[0].fetch_window(&plan_params),
            plain.selectors[0].fetch_window(&plan_params)
        );
        assert_eq!(anchored.selectors.len(), 1);
    }

    #[test]
    fn plans_a_bare_selector_with_extracted_metric_name() {
        let expr = parse("up").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors.len(), 1);
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("up"));
        assert!(planned.selectors[0].name_matchers.is_empty());
        assert!(planned.selectors[0].matchers.is_empty());
        assert_eq!(planned.root, PlanExpr::Selector(0));
    }

    #[test]
    fn plans_a_selector_with_matchers_excluding_name() {
        let expr = parse(r#"up{job="api"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("up"));
        assert_eq!(
            planned.selectors[0].matchers,
            vec![LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Eq,
                value: "api".to_string(),
            }]
        );
    }

    #[test]
    fn plans_an_explicit_name_matcher_form() {
        let expr = parse(r#"{__name__="up",job="api"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("up"));
        assert_eq!(planned.selectors[0].matchers.len(), 1);
        assert_eq!(planned.selectors[0].matchers[0].key, "job");
    }

    // --- issue #85 (M6-08c): the completed selector model — matcher-only
    // and regex/negative-`__name__` selectors plan Ok (previously
    // named-Unsupported by the M2 metric-scoped model). ---

    #[test]
    fn a_matcher_only_selector_plans_with_no_metric_name() {
        let expr = parse(r#"{job="api"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        assert!(planned.selectors[0].name_matchers.is_empty());
        assert_eq!(
            planned.selectors[0].matchers,
            vec![LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Eq,
                value: "api".to_string(),
            }]
        );
    }

    #[test]
    fn a_regex_name_matcher_plans_into_the_name_matcher_channel() {
        let expr = parse(r#"{__name__=~"up.*"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        assert_eq!(
            planned.selectors[0].name_matchers,
            vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Re,
                value: "up.*".to_string(),
            }]
        );
        assert!(planned.selectors[0].matchers.is_empty());
    }

    /// The multi-metric alternation shape the #37 adjudication once
    /// pinned as rejected — issue #85 activates it: `{__name__=~"foo|bar"}`
    /// plans with `metric_name: None` and the alternation in the name
    /// channel (the fetch layer resolves the matched names and carries
    /// each series' own name on `FetchedSeries::metric_name`).
    #[test]
    fn a_name_alternation_regex_matcher_plans_into_the_name_matcher_channel() {
        let expr = parse(r#"{__name__=~"foo|bar"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        assert_eq!(planned.selectors[0].name_matchers.len(), 1);
        assert_eq!(planned.selectors[0].name_matchers[0].op, MatchOp::Re);
    }

    #[test]
    fn a_negative_name_matcher_plans_alongside_ordinary_matchers() {
        let expr = parse(r#"{__name__!="up",job="api"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        assert_eq!(planned.selectors[0].name_matchers.len(), 1);
        assert_eq!(planned.selectors[0].name_matchers[0].op, MatchOp::Neq);
        assert_eq!(planned.selectors[0].matchers.len(), 1);
        assert_eq!(planned.selectors[0].matchers[0].key, "job");
    }

    #[test]
    fn a_regex_name_matrix_selector_plans_too() {
        let expr = parse(r#"rate({__name__=~"up.*"}[5m])"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name, None);
        assert_eq!(planned.selectors[0].range_ms, Some(300_000));
        assert_eq!(planned.selectors[0].name_matchers.len(), 1);
    }

    /// Issue #85 plan v2 Δ1 (adjudicated): brace-level `or`
    /// (`{a="x" or b="y"}`) is a vendored-parser-crate extension with no
    /// pinned-upstream oracle (v3.13.0 `label_match_list` is COMMA-only)
    /// — permanently rejected at plan time as a `Parse` error whose exact
    /// text the `m6_08c_utf8_selectors.test` `eval_fail` witness pins.
    #[test]
    fn brace_level_or_matchers_are_rejected_as_a_parse_error() {
        let expr = parse(r#"{a="x" or b="y"}"#).unwrap();
        let err = plan(&expr, params()).unwrap_err();
        match err {
            PromqlError::Parse(msg) => assert_eq!(
                msg,
                "label matchers must be comma-separated; \"or\" between matchers is not valid \
                 Prometheus selector syntax"
            ),
            other => panic!("expected Parse, got {other:?}"),
        }
    }

    // --- issue #85 combined/duplicate __name__ equality matchers: a
    // second-or-later `Eq __name__` matcher (braces-only forms; a bare
    // name plus an explicit matcher is still a parse-time reject) is now
    // intersected via `name_matchers` instead of being rejected. ---

    #[test]
    fn a_conflicting_duplicate_name_matcher_intersects_instead_of_rejecting() {
        let expr = parse(r#"{__name__="a",__name__="b"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("a"));
        assert_eq!(
            planned.selectors[0].name_matchers,
            vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Eq,
                value: "b".to_string(),
            }]
        );
        assert!(planned.selectors[0].matchers.is_empty());
    }

    #[test]
    fn an_agreeing_duplicate_name_matcher_intersects_to_the_same_name() {
        let expr = parse(r#"{__name__="a",__name__="a"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("a"));
        assert_eq!(
            planned.selectors[0].name_matchers,
            vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Eq,
                value: "a".to_string(),
            }]
        );
    }

    #[test]
    fn a_quoted_leading_name_plus_a_name_matcher_intersects() {
        let expr = parse(r#"{"bar", __name__="baz"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("bar"));
        assert_eq!(
            planned.selectors[0].name_matchers,
            vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Eq,
                value: "baz".to_string(),
            }]
        );
    }

    #[test]
    fn three_or_more_duplicate_name_matchers_all_land_in_the_name_channel() {
        let expr = parse(r#"{__name__="a",__name__="a",__name__="b"}"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("a"));
        assert_eq!(
            planned.selectors[0].name_matchers,
            vec![
                LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Eq,
                    value: "a".to_string(),
                },
                LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Eq,
                    value: "b".to_string(),
                },
            ]
        );
    }

    // --- exemplar_selectors (issue #501 part 2) ---

    fn eq(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Eq,
            value: value.to_string(),
        }
    }

    /// U1: every vector selector, in written order — under an aggregate, a
    /// binary operator's right side, a call, a matrix selector and a
    /// subquery — a repeat dropped; none for an expression without one; a
    /// name matcher kept in its own channel.
    #[test]
    fn exemplar_selectors_are_every_vector_selector_in_order() {
        let expr = parse(
            r#"histogram_quantile(0.9, sum by (le) (rate(a_bucket{x="1"}[5m]))) / on() group_left b + count_over_time(c[1m:30s]) + a_bucket{x="1"}"#,
        )
        .unwrap();
        assert_eq!(
            exemplar_selectors(&expr).unwrap(),
            vec![
                (Some("a_bucket".to_string()), vec![], vec![eq("x", "1")]),
                (Some("b".to_string()), vec![], vec![]),
                (Some("c".to_string()), vec![], vec![]),
            ]
        );
        let expr = parse("1 + time()").unwrap();
        assert_eq!(exemplar_selectors(&expr).unwrap(), vec![]);
        let expr = parse(r#"{__name__=~"a.+"}"#).unwrap();
        assert_eq!(
            exemplar_selectors(&expr).unwrap(),
            vec![(
                None,
                vec![LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Re,
                    value: "a.+".to_string(),
                }],
                vec![],
            )]
        );
    }

    // --- series_selector (issue #32 code-review round-1 fix) ---

    #[test]
    fn series_selector_extracts_the_bare_metric_name() {
        let expr = parse("up").unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, Some("up".to_string()));
        assert!(name_matchers.is_empty());
        assert!(matchers.is_empty());
    }

    #[test]
    fn series_selector_extracts_the_explicit_name_matcher_form() {
        let expr = parse(r#"{__name__="up",job="api"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, Some("up".to_string()));
        assert!(name_matchers.is_empty());
        assert_eq!(matchers.len(), 1);
        assert_eq!(matchers[0].key, "job");
    }

    #[test]
    fn series_selector_permits_a_matcher_only_selector_with_no_metric_name() {
        let expr = parse(r#"{job="api"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, None);
        assert!(name_matchers.is_empty());
        assert_eq!(
            matchers,
            vec![LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Eq,
                value: "api".to_string(),
            }]
        );
    }

    #[test]
    fn series_selector_retains_matchers_alongside_a_named_metric() {
        let expr = parse(r#"up{job="api",env=~"prod.*"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, Some("up".to_string()));
        assert!(name_matchers.is_empty());
        assert_eq!(matchers.len(), 2);
    }

    #[test]
    fn series_selector_extracts_a_regex_name_matcher() {
        let expr = parse(r#"{__name__=~"up.*"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, None);
        assert_eq!(name_matchers.len(), 1);
        assert_eq!(name_matchers[0].key, "__name__");
        assert_eq!(name_matchers[0].op, MatchOp::Re);
        assert_eq!(name_matchers[0].value, "up.*");
        assert!(matchers.is_empty());
    }

    #[test]
    fn series_selector_extracts_a_negative_name_matcher() {
        // A bare `__name__!=...` matcher is not itself a valid selector
        // (the upstream parser requires at least one non-negated
        // matcher) — pairs it with an ordinary matcher so parsing
        // succeeds and `series_selector`'s own extraction is exercised.
        let expr = parse(r#"{__name__!="up",job="api"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, None);
        assert_eq!(name_matchers.len(), 1);
        assert_eq!(name_matchers[0].op, MatchOp::Neq);
        assert_eq!(matchers.len(), 1);
        assert_eq!(matchers[0].key, "job");
    }

    #[test]
    fn series_selector_extracts_a_not_regex_name_matcher() {
        let expr = parse(r#"{__name__!~"up.*",job="api"}"#).unwrap();
        let (name, name_matchers, matchers) = series_selector(&expr).unwrap();
        assert_eq!(name, None);
        assert_eq!(name_matchers.len(), 1);
        assert_eq!(name_matchers[0].op, MatchOp::Nre);
        assert_eq!(matchers.len(), 1);
    }

    #[test]
    fn series_selector_rejects_a_non_selector_expression() {
        let expr = parse("sum(up)").unwrap();
        let err = series_selector(&expr).unwrap_err();
        assert!(matches!(err, PromqlError::Unsupported { .. }));
    }

    #[test]
    fn plans_offset_into_offset_ms() {
        let expr = parse("up offset 5m").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].offset_ms, 300_000);
    }

    #[test]
    fn plans_negative_offset() {
        let expr = parse("up offset -5m").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].offset_ms, -300_000);
    }

    // --- issue #83 (M6-08a): the @ modifier ---

    #[test]
    fn plans_the_at_modifier_into_at_ms() {
        let expr = parse("up @ 100").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].at_ms, Some(100_000));
        assert_eq!(planned.selectors[0].offset_ms, 0);
        // Own `@` governs the fetch window too.
        assert_eq!(planned.selectors[0].fetch.at_ms, Some(100_000));
    }

    #[test]
    fn the_at_modifier_pre_rounds_to_whole_milliseconds() {
        // The vendored parser rounds `@ 1.234` to 1234 ms before this
        // crate ever sees it (at_modifier.test:70's ms-precision case).
        let expr = parse("m @ 1.234").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].at_ms, Some(1_234));
    }

    #[test]
    fn at_start_and_at_end_resolve_against_the_plan_params() {
        let p_range = PlanParams {
            start_ms: 5_000,
            end_ms: 65_000,
            step_ms: 10_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let planned = plan(&parse("m @ start()").unwrap(), p_range).unwrap();
        assert_eq!(planned.selectors[0].at_ms, Some(5_000));
        let planned = plan(&parse("m @ end()").unwrap(), p_range).unwrap();
        assert_eq!(planned.selectors[0].at_ms, Some(65_000));
    }

    #[test]
    fn a_negative_at_literal_resolves_to_negative_milliseconds() {
        // Upstream permits pre-epoch `@` times; the parser carries them as
        // a SystemTime before UNIX_EPOCH.
        let expr = parse("m @ -100").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].at_ms, Some(-100_000));
    }

    #[test]
    fn offset_applies_relative_to_at_regardless_of_spelling_order() {
        for query in ["m @ 100 offset 50s", "m offset 50s @ 100"] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            assert_eq!(planned.selectors[0].at_ms, Some(100_000), "{query}");
            assert_eq!(planned.selectors[0].offset_ms, 50_000, "{query}");
            assert_eq!(
                planned.selectors[0].fetch.total_offset_ms, 50_000,
                "{query}"
            );
        }
    }

    /// AC3(b), Tier-1 pushdown gate (standing query-performance mandate):
    /// an `@ T` selector's fetch window is **byte-identical across two
    /// different eval spans** — the fetch never scales with the query
    /// range.
    #[test]
    fn an_at_fixed_selector_fetch_window_is_invariant_across_eval_spans() {
        let expr = parse("m @ 100").unwrap();
        let span_a = PlanParams {
            start_ms: 0,
            end_ms: 60_000,
            step_ms: 10_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let span_b = PlanParams {
            start_ms: 9_000_000,
            end_ms: 90_000_000,
            step_ms: 60_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let plan_a = plan(&expr, span_a).unwrap();
        let plan_b = plan(&expr, span_b).unwrap();
        let win_a = plan_a.selectors[0].fetch_window(&span_a);
        let win_b = plan_b.selectors[0].fetch_window(&span_b);
        assert_eq!(
            win_a, win_b,
            "@-fixed fetch window must not track the eval span"
        );
        assert_eq!(win_a, (100_000 - DEFAULT_LOOKBACK_MS, 100_000));
    }

    #[test]
    fn plans_a_matrix_selector_inside_rate() {
        let expr = parse("rate(http_requests_total[5m])").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors[0].range_ms, Some(300_000));
        assert_eq!(
            planned.root,
            PlanExpr::RangeFn {
                func: RangeFn::Rate,
                source: RangeSource::Selector(0),
                arg0_start: 5,
            }
        );
    }

    #[test]
    fn a_bare_matrix_selector_outside_a_range_function_is_unsupported() {
        // The vendored parser's own type checker already rejects every
        // surface-syntax way of placing a matrix-typed expression outside
        // a range-function argument position (e.g. `sum(foo[5m])` fails to
        // *parse* at all: "expected type vector in aggregation
        // expression, got matrix") — so `plan_expr`'s `MatrixSelector`
        // arm is defense-in-depth, never reachable through a query this
        // crate's own `parse()` can produce. Exercised directly here by
        // hand-constructing the AST node, bypassing `parse()`.
        //
        // Issue #154 (owner-approved): the ROOT + INSTANT shape is now
        // the `PlanExpr::RangeVector` carve-out (`foo[5m]` as a whole
        // instant query returns a matrix) — the rejections that remain
        // are the NESTED position (any `plan_expr` path) and a
        // range-shaped query over a matrix-selector root.
        let matrix = || {
            parser::Expr::MatrixSelector(parser::MatrixSelector {
                vs: parser::VectorSelector::from("foo"),
                range: std::time::Duration::from_secs(60),
                range_expr: None,
            })
        };
        let planned = plan(&matrix(), params()).unwrap();
        assert!(
            matches!(
                planned.root,
                PlanExpr::RangeVector {
                    source: RangeSource::Selector(0)
                }
            ),
            "root + instant plans the #154 carve-out, got {:?}",
            planned.root
        );
        assert_eq!(planned.selectors[0].range_ms, Some(60_000));

        // NESTED (via the unary-minus desugar, the one hand-buildable
        // wrapper that routes straight through `plan_expr`).
        let nested = parser::Expr::Unary(parser::UnaryExpr {
            expr: Box::new(matrix()),
            pos: Default::default(),
        });
        let err = plan(&nested, params()).unwrap_err();
        assert!(matches!(err, PromqlError::Unsupported { .. }));

        // Range-shaped params keep the type error at the root too.
        let range_params = PlanParams {
            step_ms: 60_000,
            end_ms: 1_600_000,
            ..params()
        };
        let err = plan(&matrix(), range_params).unwrap_err();
        assert!(matches!(err, PromqlError::Unsupported { .. }));
    }

    /// Issue #166: a bare anchored/smoothed matrix-selector ROOT plans to
    /// `PlanExpr::RangeVector` under the experimental gate — the #150
    /// allow-list is a FUNCTION-argument check (upstream's hangs off the
    /// enclosing Call, engine.go:2192-2201) and no longer fires for the
    /// root lift; the pinned oracle evaluates the bare shape
    /// (engine.go:2806-2872).
    #[test]
    fn extended_bare_matrix_root_plans_to_range_vector_under_the_gate() {
        for (query, anchored, smoothed) in [
            ("m[1m] anchored", true, false),
            ("m[1m] smoothed", false, true),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params_experimental())
                .unwrap_or_else(|e| panic!("{query} should plan: {e}"));
            assert!(
                matches!(
                    planned.root,
                    PlanExpr::RangeVector {
                        source: RangeSource::Selector(0)
                    }
                ),
                "{query}: expected the RangeVector root, got {:?}",
                planned.root
            );
            assert_eq!(
                planned.selectors.len(),
                1,
                "{query} emits exactly one selector"
            );
            assert_eq!(planned.selectors[0].anchored, anchored, "{query}");
            assert_eq!(planned.selectors[0].smoothed, smoothed, "{query}");
        }
    }

    /// Issue #166: gate-off behaviour is unchanged — the experimental gate
    /// inside `plan_matrix_selector_id` still fires first for the bare
    /// root, with parse.go's verbatim message.
    #[test]
    fn extended_bare_matrix_root_still_rejects_with_the_gate_off() {
        assert!(
            plan_err("m[1m] anchored", params())
                .contains("anchored modifier is experimental and not enabled")
        );
        assert!(
            plan_err("m[1m] smoothed", params())
                .contains("smoothed modifier is experimental and not enabled")
        );
    }

    #[test]
    fn rate_over_a_subquery_plans_a_subquery_source() {
        // Pre-#83 this was the named `Unsupported` rejection; subqueries
        // now plan as range sources.
        let expr = parse("rate(sum(foo)[5m:1m])").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::RangeFn {
                func: RangeFn::Rate,
                source: RangeSource::Subquery(sq),
                ..
            } => {
                assert_eq!(sq.range_ms, 300_000);
                assert_eq!(sq.step_ms, 60_000);
                assert_eq!(sq.offset_ms, 0);
                assert_eq!(sq.at_ms, None);
                assert!(matches!(*sq.inner, PlanExpr::Aggregate { .. }));
            }
            other => panic!("expected RangeFn over a subquery, got {other:?}"),
        }
    }

    #[test]
    fn rate_over_an_instant_vector_is_rejected_by_the_parser_type_check() {
        // The vendored parser's own type checker rejects a vector-typed
        // argument before plan() is ever reached — the plan-level
        // `plan_range_source` rejection stays as defense-in-depth for
        // hand-constructed ASTs.
        let err = parse("rate(foo)").unwrap_err();
        assert!(matches!(err, PromqlError::Parse(_)));
    }

    #[test]
    fn a_subquery_without_an_explicit_step_uses_the_default_step_const() {
        let expr = parse("max_over_time(m[10m:])").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::OverTime {
                source: RangeSource::Subquery(sq),
                ..
            } => {
                assert_eq!(sq.step_ms, DEFAULT_SUBQUERY_STEP_MS);
                assert_eq!(DEFAULT_SUBQUERY_STEP_MS, 60_000);
            }
            other => panic!("expected OverTime over a subquery, got {other:?}"),
        }
    }

    #[test]
    fn a_bare_subquery_outside_a_range_function_is_unsupported() {
        let expr = parse("m[5m:1m]").unwrap();
        let err = plan(&expr, params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert!(construct.contains("subquery"), "{construct:?}")
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn subquery_nesting_beyond_the_depth_cap_is_a_named_rejection() {
        // MAX_SUBQUERY_DEPTH + 1 nested subqueries.
        let mut query = String::from("m");
        for _ in 0..=MAX_SUBQUERY_DEPTH {
            query = format!("last_over_time({query}[5m:1m])");
        }
        let expr = parse(&query).unwrap();
        let err = plan(&expr, params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => assert!(
                construct.contains("nesting") && construct.contains("64"),
                "{construct:?}"
            ),
            other => panic!("expected Unsupported, got {other:?}"),
        }
        // Exactly at the cap still plans.
        let mut query = String::from("m");
        for _ in 0..MAX_SUBQUERY_DEPTH {
            query = format!("last_over_time({query}[5m:1m])");
        }
        assert!(plan(&parse(&query).unwrap(), params()).is_ok());
    }

    /// AC3(a), Tier-1 pushdown gate: a subquery plans to **exactly one**
    /// `SelectorSpec` per inner selector — never O(inner-steps) fetches —
    /// over any eval span.
    #[test]
    fn a_subquery_plans_exactly_one_selector_over_any_eval_span() {
        for plan_params in [
            params(),
            PlanParams {
                start_ms: 0,
                end_ms: 86_400_000,
                step_ms: 60_000,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                experimental_functions: false,
            },
        ] {
            let planned = plan(&parse("max_over_time(m[1h:5m])").unwrap(), plan_params).unwrap();
            assert_eq!(
                planned.selectors.len(),
                1,
                "one SelectorSpec regardless of the eval span / inner step count"
            );
        }
    }

    /// AC3(c), Tier-1 pushdown gate: the subquery selector's fetch-window
    /// lower bound is widened by exactly the enclosing subquery's
    /// `range_ms` (and its upper bound shifted by the subquery offset) —
    /// compared against the bare selector's window under identical params.
    #[test]
    fn a_subquery_widens_the_inner_selector_fetch_window_by_exactly_its_range() {
        let plan_params = params();
        let bare = plan(&parse("m").unwrap(), plan_params).unwrap();
        let subq = plan(&parse("max_over_time(m[1h:5m])").unwrap(), plan_params).unwrap();
        let (bare_lower, bare_upper) = bare.selectors[0].fetch_window(&plan_params);
        let (subq_lower, subq_upper) = subq.selectors[0].fetch_window(&plan_params);
        assert_eq!(subq_upper, bare_upper);
        assert_eq!(subq_lower, bare_lower - 3_600_000);
        assert_eq!(subq.selectors[0].fetch.extra_range_ms, 3_600_000);
    }

    #[test]
    fn nested_subqueries_accumulate_ranges_and_offsets_below_the_governing_at() {
        // Outer subquery carries @ 1000 (governing); the middle subquery's
        // range and offset accumulate below it (at_modifier.test:159's
        // shape).
        let expr = parse(
            "sum_over_time(sum_over_time(sum_over_time(m[20s])[20s:10s] offset 10s)[100s:25s] @ 1000)",
        )
        .unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors.len(), 1);
        let sel = &planned.selectors[0];
        assert_eq!(sel.range_ms, Some(20_000));
        assert_eq!(sel.at_ms, None, "the selector has no own @");
        assert_eq!(sel.fetch.at_ms, Some(1_000_000), "outer @ governs");
        assert_eq!(
            sel.fetch.extra_range_ms,
            100_000 + 20_000,
            "both subquery ranges widen"
        );
        assert_eq!(sel.fetch.total_offset_ms, 10_000);
        let pp = params();
        let (lower, upper) = sel.fetch_window(&pp);
        assert_eq!(upper, 1_000_000 - 10_000);
        assert_eq!(
            lower,
            1_000_000 - 10_000 - 20_000 - 120_000 - DEFAULT_LOOKBACK_MS
        );
    }

    #[test]
    fn an_inner_selectors_own_at_dominates_the_enclosing_subquery_context() {
        // at_modifier.test:125's shape: the inner selector's own @ makes
        // its sub-tree step-invariant — the enclosing subquery context is
        // discarded from its fetch extent.
        let expr = parse("sum_over_time(sum_over_time(m[100s] @ 100)[100s:25s] @ 50)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(planned.selectors.len(), 1);
        let sel = &planned.selectors[0];
        assert_eq!(sel.at_ms, Some(100_000));
        assert_eq!(
            sel.fetch,
            FetchExtent {
                at_ms: Some(100_000),
                extra_range_ms: 0,
                total_offset_ms: 0,
            }
        );
    }

    #[test]
    fn plans_sum_by_with_grouping() {
        let expr = parse("sum by (job) (up)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, grouping, .. } => {
                assert_eq!(*op, AggOp::Sum);
                assert_eq!(
                    grouping,
                    &Some(Grouping {
                        without: false,
                        labels: vec!["job".to_string()]
                    })
                );
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn plans_topk_with_its_k_parameter() {
        let expr = parse("topk(5, up)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, param, .. } => {
                assert_eq!(*op, AggOp::Topk);
                assert_eq!(param.as_deref(), Some(&PlanExpr::Scalar(5.0)));
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    /// Issue #83 (adjudicated unary fold), reworked by issue #124
    /// (M7-A6, `operand * -1` — the pin has no `0 - histogram` disposal):
    /// unary minus desugars to `operand * -1` — arithmetic-class, so
    /// `__name__` drops and scalar operands negate through the ordinary
    /// scalar path.
    #[test]
    fn unary_minus_desugars_to_operand_times_minus_one() {
        let planned = plan(&parse("-up").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::Binary {
                op: BinOp::Mul,
                lhs,
                rhs,
                bool_modifier: false,
                ..
            } => {
                assert_eq!(**lhs, PlanExpr::Selector(0));
                assert_eq!(**rhs, PlanExpr::Scalar(-1.0));
            }
            other => panic!("expected up * -1, got {other:?}"),
        }
        // Stacked unaries nest (at_modifier.test:65's `---metric`).
        assert!(plan(&parse("---up").unwrap(), params()).is_ok());
        // Composite scalar operands too (`-10^3` ≡ `-(10^3)`).
        assert!(plan(&parse("-10^3").unwrap(), params()).is_ok());
        // Unary over an aggregate.
        assert!(plan(&parse("-sum(up)").unwrap(), params()).is_ok());
    }

    #[test]
    fn plans_a_vector_scalar_binary_expression() {
        let expr = parse("up * 2").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { op, lhs, rhs, .. } => {
                assert_eq!(*op, BinOp::Mul);
                assert_eq!(**lhs, PlanExpr::Selector(0));
                assert_eq!(**rhs, PlanExpr::Scalar(2.0));
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    #[test]
    fn plans_on_matching() {
        let expr = parse("foo * on(job) bar").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { matching, .. } => {
                assert!(matching.on);
                assert_eq!(matching.labels, vec!["job".to_string()]);
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    #[test]
    fn plans_bool_comparison() {
        let expr = parse("up == bool 1").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary {
                op, bool_modifier, ..
            } => {
                assert_eq!(*op, BinOp::Eq);
                assert!(bool_modifier);
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    // --- issue #70 (M6-07): group_left/group_right, set ops, atan2,
    // fill modifiers ---

    #[test]
    fn plans_group_left_with_include_labels() {
        let expr = parse("foo * on(job) group_left(x, y) bar").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { group, .. } => {
                assert_eq!(group, &Group::Left(vec!["x".to_string(), "y".to_string()]));
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    #[test]
    fn plans_group_right_with_include_labels() {
        let expr = parse("foo * on(job) group_right(x) bar").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { group, .. } => {
                assert_eq!(group, &Group::Right(vec!["x".to_string()]));
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    #[test]
    fn plans_atan2_as_an_arithmetic_class_binop() {
        let expr = parse("foo atan2 bar").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { op, .. } => {
                assert_eq!(*op, BinOp::Atan2);
                assert!(!op.is_comparison(), "atan2 is arithmetic-class");
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    /// Issue #129: `</`/`>/` plan to their own `BinOp` variants, are NOT
    /// comparison-class (`is_comparison`), and do NOT change the metric
    /// schema (`changes_metric_schema` — `engine.go:4407-4414` excludes
    /// TRIM, unlike the six arithmetic operators + `atan2`).
    #[test]
    fn plans_trim_operators_as_their_own_non_comparison_non_schema_changing_class() {
        for (query, want_op, want_str) in [
            ("foo </ 3", BinOp::TrimUpper, "</"),
            ("foo >/ 3", BinOp::TrimLower, ">/"),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::Binary { op, .. } => {
                    assert_eq!(*op, want_op, "{query}");
                    assert!(op.is_trim(), "{query}: must be trim-class");
                    assert!(!op.is_comparison(), "{query}: trim is not comparison-class");
                    assert!(
                        !op.changes_metric_schema(),
                        "{query}: trim does not change the metric schema"
                    );
                    assert_eq!(op.item_type_str(), want_str);
                }
                other => panic!("{query}: expected Binary, got {other:?}"),
            }
        }
    }

    /// Issue #129: `bool` is parse-rejected on a trim operator — the
    /// vendored parser's `is_comparison_operator` deliberately excludes
    /// `T_TRIM_UPPER`/`T_TRIM_LOWER` (`token.rs`), matching upstream's
    /// `IsComparisonOperator` (`lex.go:82-90`).
    #[test]
    fn trim_operator_with_bool_modifier_is_a_parse_error() {
        for query in ["foo </ bool 3", "foo >/ bool 3"] {
            let err = parse(query).unwrap_err();
            assert!(
                err.to_string()
                    .contains("bool modifier can only be used on comparison operators"),
                "{query}: got {err}"
            );
        }
    }

    #[test]
    fn plans_set_operators_with_their_matching() {
        for (query, want_op) in [
            ("foo and bar", SetOp::And),
            ("foo or bar", SetOp::Or),
            ("foo unless bar", SetOp::Unless),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::SetOp { op, matching, .. } => {
                    assert_eq!(*op, want_op, "{query}");
                    assert!(!matching.on, "{query}: default matching is ignoring()");
                    assert!(matching.labels.is_empty(), "{query}");
                }
                other => panic!("{query}: expected SetOp, got {other:?}"),
            }
        }
        let expr = parse("foo and on(job) bar").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::SetOp { matching, .. } => {
                assert!(matching.on);
                assert_eq!(matching.labels, vec!["job".to_string()]);
            }
            other => panic!("expected SetOp, got {other:?}"),
        }
    }

    /// Perf Tier-1 gate (issue #70 plan; standing query-performance
    /// mandate): every binary form flattens to exactly its operands'
    /// selectors — two concurrent fetches, never an N×M cross-product
    /// fetch, no extra round trip. Set ops, matching, include-copy, and
    /// fill are all pure post-fetch hashing.
    #[test]
    fn binary_forms_flatten_to_exactly_two_selectors() {
        for (query, plan_params) in [
            ("foo and bar", params()),
            ("foo * on(job) group_left(x) bar", params()),
            ("foo + on(l) fill(0) bar", params_experimental()),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, plan_params).unwrap();
            assert_eq!(
                planned.selectors.len(),
                2,
                "{query}: exactly one SelectorSpec per operand"
            );
        }
    }

    /// Issue #70 fill-gating delta (plan v2 D3): with the experimental
    /// flag OFF, every fill spelling is the named experimental rejection
    /// — the #81 blanket reject reworded to the `max_of`/`sort_by_label`
    /// gate form. This unit test IS the flag-off gate: the corpus runner
    /// always plans with the flag on (`runner.rs::params_for`), so
    /// flag-off behavior can only be pinned here.
    #[test]
    fn every_fill_modifier_spelling_is_gated_behind_experimental_functions() {
        for query in [
            "foo + fill(0) bar",
            "foo + fill_left(0) bar",
            "foo + fill_right(0) bar",
            "foo + fill_left(5) fill_right(7) bar",
            "foo == bool fill(30) bar",
            "foo + on(job) fill(0) bar",
            "foo and fill(0) bar",
        ] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert!(
                    construct.contains("fill")
                        && construct.contains("experimental")
                        && construct.contains("promql-experimental-functions"),
                    "{query}: error must name the fill construct and the gate, got {construct:?}"
                ),
                other => panic!("{query}: expected Unsupported, got {other:?}"),
            }
        }
    }

    /// Flag ON: every fill spelling plans, carrying the parsed per-side
    /// values (`fill(v)` sets both sides; `fill_left`/`fill_right` one).
    #[test]
    fn fill_modifiers_plan_with_the_experimental_flag() {
        for (query, want) in [
            (
                "foo + fill(0) bar",
                FillValues {
                    lhs: Some(0.0),
                    rhs: Some(0.0),
                },
            ),
            (
                "foo + fill_left(5) bar",
                FillValues {
                    lhs: Some(5.0),
                    rhs: None,
                },
            ),
            (
                "foo + fill_right(7) bar",
                FillValues {
                    lhs: None,
                    rhs: Some(7.0),
                },
            ),
            (
                "foo + fill_left(5) fill_right(7) bar",
                FillValues {
                    lhs: Some(5.0),
                    rhs: Some(7.0),
                },
            ),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params_experimental()).unwrap();
            match &planned.root {
                PlanExpr::Binary { fill, .. } => assert_eq!(fill, &want, "{query}"),
                other => panic!("{query}: expected Binary, got {other:?}"),
            }
        }
    }

    /// Upstream parse.go @ 40af9c2: "filling in missing series not
    /// allowed for set operators" — the vendored parser does not check
    /// fill on set ops, so the planner does (flag-on; flag-off is the
    /// uniform experimental rejection above).
    #[test]
    fn fill_on_a_set_operator_is_bad_matching_with_the_flag_on() {
        let expr = parse("foo and fill(0) bar").unwrap();
        let err = plan(&expr, params_experimental()).unwrap_err();
        match err {
            PromqlError::BadMatching { detail } => assert!(
                detail.contains("filling in missing series not allowed for set operators"),
                "got {detail:?}"
            ),
            other => panic!("expected BadMatching, got {other:?}"),
        }
    }

    // --- issue #70 plan v2 D4 (as amended): the scalar-operand guard is
    // parse.go:807-814 exactly — with a scalar operand, error ONLY on a
    // non-empty on/ignoring label list or a fill value; empty `on()`/
    // `ignoring()` and `group_left`/`group_right` are silently discarded.

    #[test]
    fn empty_on_with_a_scalar_operand_plans_with_the_matching_discarded() {
        let expr = parse("foo + on() 5").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary {
                matching, group, ..
            } => {
                assert!(!matching.on, "matching is cleared to the default");
                assert!(matching.labels.is_empty());
                assert_eq!(group, &Group::OneToOne);
            }
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    /// The round-2 adjudication's golden pin, at the nearest
    /// grammar-reachable spelling: `group_left`/`group_right` with a
    /// scalar operand and *empty* matching is accepted-with-discard —
    /// the group modifier simply has no effect (upstream clears
    /// `VectorMatching` after the label/fill checks). The adjudication's
    /// literal `foo + group_left(x) 5` cannot parse in ANY PromQL
    /// grammar — upstream's `group_modifiers` production only admits
    /// `group_left`/`group_right` *after* an `on`/`ignoring` clause, and
    /// the vendored parser mirrors that ("unexpected <group_left>",
    /// pinned below) — so the `on()`-prefixed spellings here are the
    /// exact upstream-reachable forms of the same semantics.
    #[test]
    fn group_left_with_a_scalar_operand_and_empty_matching_is_silently_discarded() {
        for query in [
            "foo + on() group_left(x) 5",
            "foo + on() group_right(x) 5",
            "foo + on() group_left 5",
            "foo + ignoring() group_right(x) 5",
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::Binary {
                    matching, group, ..
                } => {
                    assert_eq!(group, &Group::OneToOne, "{query}: group discarded");
                    assert!(matching.labels.is_empty(), "{query}: matching cleared");
                }
                other => panic!("{query}: expected Binary, got {other:?}"),
            }
        }
    }

    /// The grammar-level companion to the discard pin above: a bare
    /// `group_left` with no preceding `on`/`ignoring` clause is a parse
    /// error in the upstream grammar and the vendored parser alike.
    #[test]
    fn group_left_without_on_or_ignoring_is_a_parse_error() {
        let err = parse("foo + group_left(x) 5").unwrap_err();
        assert!(matches!(err, PromqlError::Parse(_)), "got {err:?}");
    }

    /// `bool` lives outside upstream's `VectorMatching` — it survives the
    /// scalar-operand discard.
    #[test]
    fn bool_survives_the_scalar_operand_matching_discard() {
        let expr = parse("foo > bool on() 5").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Binary { bool_modifier, .. } => assert!(bool_modifier),
            other => panic!("expected Binary, got {other:?}"),
        }
    }

    /// A NON-empty matching label list with a scalar operand errors — the
    /// vendored parser already rejects it at parse time ("vector matching
    /// only allowed between vectors"), pinned here so the plan-level
    /// defense-in-depth arm stays honest about which layer fires.
    #[test]
    fn nonempty_on_with_a_scalar_operand_is_a_parse_error() {
        let err = parse("foo + on(job) 5").unwrap_err();
        assert!(
            err.to_string()
                .contains("vector matching only allowed between vectors"),
            "got {err}"
        );
    }

    /// A fill value with a scalar operand errors at plan time (the
    /// vendored parser has no fill check): upstream parse.go's "filling
    /// in missing series only allowed between instant vectors".
    #[test]
    fn fill_with_a_scalar_operand_is_bad_matching_with_the_flag_on() {
        for query in ["foo + fill(0) 5", "5 + fill_left(1) foo"] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, params_experimental()).unwrap_err();
            match err {
                PromqlError::BadMatching { detail } => assert!(
                    detail
                        .contains("filling in missing series only allowed between instant vectors"),
                    "{query}: got {detail:?}"
                ),
                other => panic!("{query}: expected BadMatching, got {other:?}"),
            }
        }
    }

    /// Issue #81 guard for the non-fill side (kept through #70): a
    /// modifier *without* fill values (plain `on(...)`) keeps planning
    /// exactly as before — never a new cost or behavior change for
    /// non-fill queries.
    #[test]
    fn a_modifier_without_fill_values_still_plans() {
        let expr = parse("foo * on(job) bar").unwrap();
        assert!(plan(&expr, params()).is_ok());
    }

    #[test]
    fn a_function_outside_the_implemented_list_is_unsupported() {
        // Issue #157 moved the previous stand-in (`start` — succession:
        // `abs` → `sort` → `histogram_count` → `histogram_quantiles` →
        // #153's synthesized `start()`) into the plan-time context-fold
        // arm, completing the registry: every registered function now has
        // a planner mapping, so the fall-through (`function {name}()`) is
        // unreachable from query text AND from any registered name. It
        // stays pinned by synthesizing a `Call` under an UNREGISTERED
        // name directly through the vendor crate's public constructors.
        let call = Call {
            pos: Default::default(),
            func: promql_parser::parser::Function::new(
                "no_such_function",
                vec![],
                0,
                crate::parser::ValueType::Scalar,
                true,
            ),
            args: promql_parser::parser::FunctionArgs::empty_args(),
        };
        let err = plan(&Expr::Call(call), params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert!(construct.contains("no_such_function"), "got {construct:?}");
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // --- issue #157: the query-context functions start()/end()/step()/
    // range(), folded to PlanExpr::Scalar at plan time (upstream
    // foldQueryContextFunctions, engine.go:4436-4481) ---

    #[test]
    fn context_functions_gate_off_reject_with_the_experimental_message() {
        for name in ["start", "end", "step", "range"] {
            let expr = parse(&format!("{name}()")).unwrap();
            let err = plan(&expr, params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert_eq!(
                    construct,
                    format!(
                        "experimental function {name}() \
                         (requires promql-experimental-functions)"
                    )
                ),
                other => panic!("{name}(): expected Unsupported, got {other:?}"),
            }
        }
    }

    #[test]
    fn context_functions_fold_to_the_query_window_on_a_range_query() {
        // Range query 100s..130s step 10s: start 100, end 130, range 30,
        // step 10 (all in seconds, the oracle's engine.go:4436-4481).
        let plan_params = PlanParams {
            start_ms: 100_000,
            end_ms: 130_000,
            step_ms: 10_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        };
        for (query, expected) in [
            ("start()", 100.0),
            ("end()", 130.0),
            ("range()", 30.0),
            ("step()", 10.0),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, plan_params).unwrap();
            assert_eq!(
                planned.root,
                PlanExpr::Scalar(expected),
                "{query} on 100s..130s/10s"
            );
            assert!(planned.selectors.is_empty(), "{query}: no fetch");
        }
    }

    #[test]
    fn context_functions_fold_to_the_instant_on_an_instant_query() {
        // Instant at 100s (upstream preprocesses with (ts, ts, 0),
        // engine.go:558): start 100, end 100, range 0, step 0.
        let plan_params = PlanParams {
            start_ms: 100_000,
            end_ms: 100_000,
            step_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        };
        for (query, expected) in [
            ("start()", 100.0),
            ("end()", 100.0),
            ("range()", 0.0),
            ("step()", 0.0),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, plan_params).unwrap();
            assert_eq!(planned.root, PlanExpr::Scalar(expected), "{query} at 100s");
        }
    }

    #[test]
    fn step_folds_to_zero_when_start_equals_end_regardless_of_step_ms() {
        // The oracle rule is `start == end` (engine.go:4448-4453), NOT
        // "step_ms == 0" — the promqltest runner's instant convention
        // ((at, at, 0)) masks the difference, so this pins it directly.
        let plan_params = PlanParams {
            start_ms: 100_000,
            end_ms: 100_000,
            step_ms: 10_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        };
        let expr = parse("step()").unwrap();
        let planned = plan(&expr, plan_params).unwrap();
        assert_eq!(planned.root, PlanExpr::Scalar(0.0));
    }

    #[test]
    fn a_synthesized_context_call_with_arguments_is_rejected_totally() {
        // Parser-unreachable (check_call_arity enforces zero arity); the
        // arm stays total for synthesized Calls.
        let call = Call {
            pos: Default::default(),
            func: promql_parser::parser::Function::new(
                "start",
                vec![],
                0,
                crate::parser::ValueType::Scalar,
                true,
            ),
            args: promql_parser::parser::FunctionArgs::new_args(Expr::from(1.0)),
        };
        let err = plan(&Expr::Call(call), params_experimental()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert_eq!(construct, "start() with != 0 arguments");
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // --- issue #65 (M6-02): elementwise math/trig + scalar functions ---

    #[test]
    fn plans_a_unary_math_fn_over_a_selector() {
        let expr = parse("abs(up)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::MathFn {
                func,
                arg,
                scalar_args,
            } => {
                assert_eq!(*func, MathFn::Abs);
                assert_eq!(**arg, PlanExpr::Selector(0));
                assert!(scalar_args.is_empty());
            }
            other => panic!("expected MathFn, got {other:?}"),
        }
    }

    /// Issue #128: the byte-identical selector-set gates compare FETCH
    /// inputs; `pos_start` is eval-only annotation metadata whose value
    /// legitimately differs with the selector's byte offset in the query
    /// text, so it is normalized out before comparing.
    fn strip_pos(mut selectors: Vec<SelectorSpec>) -> Vec<SelectorSpec> {
        for selector in &mut selectors {
            selector.pos_start = 0;
            // Issue #18 part B: the column a rollup level would serve the
            // consumer from differs by function; the raw fetch does not.
            selector.rollup_use = None;
        }
        selectors
    }
    #[test]
    fn a_unary_math_fn_keeps_the_wrapped_selector_set_byte_identical() {
        // Perf Tier-1 gate (issue #65 plan; standing query-performance
        // mandate): `abs(m)`'s selector set — the input the fetch SQL is
        // generated from — is identical to `m`'s, proving the function
        // adds no fetch work, no extra round trip, and no SQL change.
        let wrapped = plan(
            &parse(r#"abs(mem_usage_bytes{service="svc-1"})"#).unwrap(),
            params(),
        )
        .unwrap();
        let bare = plan(
            &parse(r#"mem_usage_bytes{service="svc-1"}"#).unwrap(),
            params(),
        )
        .unwrap();
        assert_eq!(strip_pos(wrapped.selectors), strip_pos(bare.selectors));
    }

    #[test]
    fn plans_clamp_with_two_scalar_args() {
        let expr = parse("clamp(up, 0, 10)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::MathFn {
                func,
                arg,
                scalar_args,
            } => {
                assert_eq!(*func, MathFn::Clamp);
                assert_eq!(**arg, PlanExpr::Selector(0));
                assert_eq!(scalar_args.len(), 2);
                assert_eq!(*scalar_args[0], PlanExpr::Scalar(0.0));
                assert_eq!(*scalar_args[1], PlanExpr::Scalar(10.0));
            }
            other => panic!("expected MathFn, got {other:?}"),
        }
    }

    #[test]
    fn plans_clamp_min_and_clamp_max_with_one_scalar_arg() {
        for (query, want) in [
            ("clamp_min(up, 0)", MathFn::ClampMin),
            ("clamp_max(up, 10)", MathFn::ClampMax),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::MathFn {
                    func, scalar_args, ..
                } => {
                    assert_eq!(*func, want, "{query}");
                    assert_eq!(scalar_args.len(), 1, "{query}");
                }
                other => panic!("{query}: expected MathFn, got {other:?}"),
            }
        }
    }

    #[test]
    fn round_defaults_its_to_nearest_argument_to_one() {
        let expr = parse("round(up)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::MathFn {
                func, scalar_args, ..
            } => {
                assert_eq!(*func, MathFn::Round);
                assert_eq!(scalar_args.len(), 1);
                assert_eq!(*scalar_args[0], PlanExpr::Scalar(1.0));
            }
            other => panic!("expected MathFn, got {other:?}"),
        }
    }

    #[test]
    fn round_plans_an_explicit_to_nearest_argument() {
        let expr = parse("round(up, 0.5)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::MathFn { scalar_args, .. } => {
                assert_eq!(*scalar_args[0], PlanExpr::Scalar(0.5));
            }
            other => panic!("expected MathFn, got {other:?}"),
        }
    }

    #[test]
    fn plans_pi_as_a_scalar_fn() {
        let expr = parse("pi()").unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert_eq!(
            planned.root,
            PlanExpr::ScalarFn {
                func: ScalarFn::Pi,
                args: Vec::new(),
            }
        );
    }

    #[test]
    fn max_of_and_min_of_are_unsupported_without_the_experimental_flag() {
        for query in ["max_of(1, 2)", "min_of(1, 2)"] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert!(
                    construct.contains("experimental")
                        && construct.contains("promql-experimental-functions"),
                    "{query}: error must name the gate, got {construct:?}"
                ),
                other => panic!("{query}: expected Unsupported, got {other:?}"),
            }
        }
    }

    #[test]
    fn max_of_and_min_of_plan_with_the_experimental_flag() {
        for (query, want) in [
            ("max_of(1, 2)", ScalarFn::MaxOf),
            ("min_of(1, 2)", ScalarFn::MinOf),
        ] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params_experimental()).unwrap();
            match &planned.root {
                PlanExpr::ScalarFn { func, args } => {
                    assert_eq!(*func, want, "{query}");
                    assert_eq!(args.len(), 2, "{query}");
                    assert_eq!(*args[0], PlanExpr::Scalar(1.0));
                    assert_eq!(*args[1], PlanExpr::Scalar(2.0));
                }
                other => panic!("{query}: expected ScalarFn, got {other:?}"),
            }
        }
    }

    #[test]
    fn non_experimental_math_fns_plan_without_the_experimental_flag() {
        // The gate applies only to the experimental pair — the rest of the
        // M6-02 surface plans regardless of the flag state.
        for query in ["abs(up)", "clamp(up, 0, 1)", "round(up)", "pi()"] {
            let expr = parse(query).unwrap();
            assert!(plan(&expr, params()).is_ok(), "{query}");
        }
    }

    // --- Issue #84 (M6-08b): duration expressions ---

    /// A 60s range query with a 10s step — `step()`/`range()` resolve to
    /// non-zero values here.
    fn range_params() -> PlanParams {
        PlanParams {
            start_ms: 1_000_000,
            end_ms: 1_060_000,
            step_ms: 10_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        }
    }

    /// The AC9 gate-off matrix: every non-literal duration-expression form
    /// (`+ - * / % ^`, unary, parentheses — including a parenthesised
    /// bare literal — `step()`, `range()`, `min_of`, `max_of`) × every
    /// position (range selector, subquery range, subquery step, and the
    /// vector/matrix/subquery `offset`). Note the arithmetic forms in the
    /// `offset` position require parentheses by the grammar itself
    /// (`m offset 26m+4m` is `(m offset 26m) + 4m`, an expression-level
    /// binary over a *literal* offset — upstream precedence).
    fn gated_duration_queries() -> Vec<String> {
        let range_forms = [
            "26m+4m",
            "34m-4m",
            "2m*15",
            "1h/2",
            "1h30m%1h",
            "2m^2",
            "+step()",
            "(30m)",
            "step()",
            "range()",
            "min_of(step(),1h)",
            "max_of(30m,1h)",
        ];
        let offset_forms = [
            "(26m+4m)",
            "(34m-4m)",
            "(2m*15)",
            "(1h/2)",
            "(1h30m%1h)",
            "(2^2)",
            "-step()",
            "+range()",
            "(100)",
            "step()",
            "range()",
            "min_of(step(),1s)",
            "-min_of(step(),1s)",
            "max_of(3s,1s)",
        ];
        let mut queries = Vec::new();
        for form in range_forms {
            queries.push(format!("rate(m[{form}])"));
            // The subquery-range slot needs a digit before the colon (the
            // lexer's got-duration rule, upstream v3.13 parity — a bare
            // `m[step():10s]` is a lex error there too), so the
            // digit-free forms ride an added `+0s` term.
            if form.contains(|c: char| c.is_ascii_digit()) {
                queries.push(format!("max_over_time(m[{form}:10s])"));
            } else {
                queries.push(format!("max_over_time(m[{form}+0s:10s])"));
            }
            queries.push(format!("max_over_time(m[30m:{form}])"));
        }
        for form in offset_forms {
            queries.push(format!("m offset {form}"));
        }
        // The matrix-selector and subquery offset positions.
        queries.push("rate(m[5m] offset step())".to_string());
        queries.push("max_over_time(m[10s:5s] offset (5s-8))".to_string());
        queries
    }

    /// AC9, disabled lane: every non-literal form × position is rejected
    /// under `experimental_functions: false`, with the pinned upstream
    /// parse.go substring in the construct.
    #[test]
    fn duration_expressions_are_unsupported_without_the_experimental_flag() {
        for query in gated_duration_queries() {
            let expr = parse(&query).unwrap_or_else(|e| panic!("{query}: {e}"));
            let err = plan(&expr, params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert!(
                    construct.contains("experimental duration expression is not enabled"),
                    "{query}: error must carry the pinned upstream substring, got {construct:?}"
                ),
                other => panic!("{query}: expected Unsupported, got {other:?}"),
            }
        }
    }

    /// AC9, companion: plain and sign-folded literals in the same
    /// positions never trip the gate — they resolve to the concrete
    /// fields at parse time.
    #[test]
    fn literal_durations_plan_without_the_experimental_flag() {
        for query in [
            "rate(m[1800])",
            "rate(m[30m])",
            "m offset -4",
            "m offset 300",
            "m offset -(5)",
            "m offset +(5)",
            "max_over_time(m[30m:15s])",
            "max_over_time(m[1800:15])",
        ] {
            let expr = parse(query).unwrap();
            assert!(plan(&expr, params()).is_ok(), "{query}");
        }
    }

    /// AC9, enabled lane: the whole gate-off matrix plans and resolves
    /// under `experimental_functions: true` (a range query, so
    /// `step()`/`range()` are non-zero).
    #[test]
    fn duration_expressions_plan_with_the_experimental_flag() {
        for query in gated_duration_queries() {
            let expr = parse(&query).unwrap();
            let planned = plan(&expr, range_params());
            assert!(planned.is_ok(), "{query}: {planned:?}");
        }
    }

    /// Issue #778: a plan with `uses_duration_expr` cleared, so a duration
    /// expression's plan compares with its literal's on everything else.
    fn literal_view(planned: QueryPlan) -> QueryPlan {
        QueryPlan {
            uses_duration_expr: false,
            ..planned
        }
    }

    /// AC7, the Tier-1 plan-equality perf gate: duration resolution is
    /// plan-time constant folding — the resulting `QueryPlan` is
    /// byte-identical to the one the equivalent literal produces, so the
    /// unchanged fetch machinery sees zero shape change.
    #[test]
    fn duration_expressions_fold_to_the_identical_literal_plan() {
        let expr_a = parse("changes(http_requests[26m+4m])").unwrap();
        let expr_b = parse("changes(http_requests[30m])").unwrap();
        let pa = plan(&expr_a, params_experimental()).unwrap();
        let pb = plan(&expr_b, params_experimental()).unwrap();
        assert!(pa.uses_duration_expr);
        assert!(!pb.uses_duration_expr);
        assert_eq!(literal_view(pa), pb);

        let expr_a = parse("count_over_time(m[step()])").unwrap();
        let expr_b = parse("count_over_time(m[10s])").unwrap();
        let pa = plan(&expr_a, range_params()).unwrap();
        let pb = plan(&expr_b, range_params()).unwrap();
        assert!(pa.uses_duration_expr);
        assert!(!pb.uses_duration_expr);
        assert_eq!(literal_view(pa), pb);
    }

    /// Resolution semantics against upstream durations.go: offsets may be
    /// negative, `step()`/`range()` read the query params, arithmetic
    /// folds in float seconds and truncates to whole ms.
    #[test]
    fn duration_expressions_resolve_offsets_and_subquery_fields() {
        let expr = parse("m offset -min_of(step(), 1s)").unwrap();
        let planned = plan(&expr, range_params()).unwrap();
        assert_eq!(planned.selectors[0].offset_ms, -1_000);

        let expr = parse("m offset range()").unwrap();
        let planned = plan(&expr, range_params()).unwrap();
        assert_eq!(planned.selectors[0].offset_ms, 60_000);

        let expr = parse("max_over_time(m[29s+1s:((((8 - 2) / 3) * 7s) % 4) + 8000ms])").unwrap();
        let planned = plan(&expr, range_params()).unwrap();
        match &planned.root {
            PlanExpr::OverTime {
                source: RangeSource::Subquery(sq),
                ..
            } => {
                assert_eq!(sq.range_ms, 30_000);
                assert_eq!(sq.step_ms, 10_000);
            }
            other => panic!("expected subquery source, got {other:?}"),
        }
    }

    /// Instant query: `step()` and `range()` are 0 — `offset range()` is
    /// offset 0 (the corpus-pinned case), while a zero-width range errors
    /// with the upstream resolve-time message.
    #[test]
    fn duration_expressions_on_an_instant_query_resolve_step_and_range_to_zero() {
        let expr = parse("m offset range()").unwrap();
        let planned = plan(&expr, params_experimental()).unwrap();
        assert_eq!(planned.selectors[0].offset_ms, 0);

        let expr = parse("rate(m[range()])").unwrap();
        let err = plan(&expr, params_experimental()).unwrap_err();
        assert_eq!(
            err,
            PromqlError::Parse("duration must be greater than 0".to_string())
        );
    }

    /// Resolve-time guards (upstream durations.go verbatim): a *computed*
    /// zero divisor/modulus, a non-positive range, and an out-of-range
    /// result — the literal-zero forms are already parse errors.
    #[test]
    fn duration_expression_resolve_errors_carry_upstream_messages() {
        for (query, want) in [
            ("rate(m[30m/(10-10)])", "division by zero"),
            ("rate(m[30m%(10-10)])", "modulo by zero"),
            ("rate(m[-step()])", "duration must be greater than 0"),
            ("m offset (9e9*9e9)", "duration is out of range"),
        ] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, range_params()).unwrap_err();
            assert_eq!(
                err,
                PromqlError::Parse(want.to_string()),
                "{query}: expected the upstream resolve-time message"
            );
        }
    }

    /// Issue #86 (M6-08d, AC4): a TOP-LEVEL string literal plans (was a
    /// blanket `unsupported`), parens transparently; a NESTED string
    /// literal stays rejected; a string-typed RANGE query is a plan-time
    /// rejection (upstream's "invalid expression type" check).
    #[test]
    fn top_level_string_literals_plan_and_nested_or_range_forms_stay_rejected() {
        for query in ["\"x\"", "(\"x\")", "((`x`))"] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            assert_eq!(
                planned.root,
                PlanExpr::StringLiteral("x".to_string()),
                "{query}"
            );
            assert!(planned.selectors.is_empty(), "{query}: no selectors");
        }
        // A nested string literal never even reaches `plan_expr`'s
        // rejection arm through `parse()` — the vendored parser
        // type-checks it out first (the arm stays as defense in depth).
        assert!(parse("\"a\" + 1").is_err());
        let err = plan(
            &parse("\"x\"").unwrap(),
            PlanParams {
                end_ms: 60_000,
                step_ms: 60_000,
                ..params()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("range query"), "{err}");
    }

    /// #84 review round 1: parenthesised/unary-signed numeric literals
    /// keep upstream's *literal* semantics end to end — (a) the literal
    /// guards fire at parse time straight through parentheses/signs,
    /// (b) the selector-boundary conversion is the literal
    /// nanosecond-rounding path (a sub-millisecond literal is 1 ms
    /// whether parenthesised or not — never the expression path's
    /// truncation to 0), and (c) the parenthesised form is still
    /// experimental-gated (upstream's `paren_duration_expr` gates before
    /// unwrapping the literal — verified against the pinned oracle).
    #[test]
    fn parenthesized_literals_keep_upstream_literal_semantics() {
        // (a) literal guards through parens/signs are PARSE errors.
        for (query, want) in [
            ("rate(m[(0)])", "duration must be greater than 0"),
            ("rate(m[-(5)])", "duration must be greater than 0"),
            ("rate(m[5s/(0)])", "division by zero"),
            ("rate(m[5s%(0)])", "modulo by zero"),
        ] {
            let err = parse(query).unwrap_err();
            assert_eq!(
                err,
                PromqlError::Parse(want.to_string()),
                "{query}: expected the upstream parse-time literal guard"
            );
        }

        // (b) sub-millisecond literal rounding: byte-identical plans and
        // a 1 ms range for both spellings (0.0009999996 s rounds to
        // 1_000_000 ns == 1 ms on the literal path; the expression
        // path's `duration*1000` truncation would make the wrapped form
        // 0 ms and error).
        let wrapped = parse("rate(m[(0.0009999996)])").unwrap();
        let plain = parse("rate(m[0.0009999996])").unwrap();
        let wrapped_plan = plan(&wrapped, params_experimental()).unwrap();
        let plain_plan = plan(&plain, params_experimental()).unwrap();
        assert!(wrapped_plan.uses_duration_expr);
        assert!(!plain_plan.uses_duration_expr);
        assert_eq!(literal_view(wrapped_plan.clone()), plain_plan);
        assert_eq!(wrapped_plan.selectors[0].range_ms, Some(1));
        // ... and at a large in-range magnitude (~285 years): the
        // resolver's conversion must be integer-ns then integer-ms,
        // exactly like the bare-literal `Duration::from_nanos` +
        // `as_millis` path — a float millisecond divide is 1 ms off
        // here (#84 review round 2).
        let wrapped = parse("rate(m[(9000000000.008)])").unwrap();
        let plain = parse("rate(m[9000000000.008])").unwrap();
        let pa = plan(&wrapped, params_experimental()).unwrap();
        let pb = plan(&plain, params_experimental()).unwrap();
        assert!(pa.uses_duration_expr);
        assert!(!pb.uses_duration_expr);
        assert_eq!(literal_view(pa), pb);
        // The plain-literal equivalents of the (a) whole-expression
        // guards, for symmetry: parenthesised 30m folds to the same plan
        // as the bare literal.
        let expr_a = parse("rate(m[(30m)])").unwrap();
        let expr_b = parse("rate(m[30m])").unwrap();
        let pa = plan(&expr_a, params_experimental()).unwrap();
        let pb = plan(&expr_b, params_experimental()).unwrap();
        assert!(pa.uses_duration_expr);
        assert!(!pb.uses_duration_expr);
        assert_eq!(literal_view(pa), pb);
        let expr_a = parse("m offset (5)").unwrap();
        let expr_b = parse("m offset 5").unwrap();
        let pa = plan(&expr_a, params_experimental()).unwrap();
        let pb = plan(&expr_b, params_experimental()).unwrap();
        assert!(pa.uses_duration_expr);
        assert!(!pb.uses_duration_expr);
        assert_eq!(literal_view(pa), pb);

        // (c) the parenthesised literal is still gated when the flag is
        // off — upstream parity (`foo[(5m)]` flag-off is the gate error
        // at the pin).
        let expr = parse("rate(m[(5m)])").unwrap();
        match plan(&expr, params()).unwrap_err() {
            PromqlError::Unsupported { construct } => assert!(
                construct.contains("experimental duration expression is not enabled"),
                "got {construct:?}"
            ),
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn plans_histogram_quantile() {
        let expr = parse("histogram_quantile(0.9, rate(x_bucket[5m]))").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::HistogramQuantile { quantile, expr, .. } => {
                assert_eq!(**quantile, PlanExpr::Scalar(0.9));
                assert!(matches!(
                    **expr,
                    PlanExpr::RangeFn {
                        func: RangeFn::Rate,
                        ..
                    }
                ));
            }
            other => panic!("expected HistogramQuantile, got {other:?}"),
        }
    }

    // --- issue #153: histogram_quantiles (experimental multi-quantile) ---

    /// AC2 (gate-off half): without the experimental flag the planner
    /// rejects by name, carrying the house toggle (the `info()` wording
    /// pattern).
    #[test]
    fn histogram_quantiles_is_gated_behind_the_experimental_flag() {
        let expr = parse(r#"histogram_quantiles(up, "q", 0.5)"#).unwrap();
        let err = plan(&expr, params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert!(
                    construct.contains("histogram_quantiles")
                        && construct.contains("promql-experimental-functions"),
                    "got {construct:?}"
                );
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    /// AC2 (gate-on half): the same query plans with the flag, extracting
    /// the label at plan time; multi-quantile keeps source order.
    #[test]
    fn histogram_quantiles_plans_with_the_experimental_flag() {
        let expr = parse(r#"histogram_quantiles(up, "q", 0.5)"#).unwrap();
        let planned = plan(&expr, params_experimental()).unwrap();
        match &planned.root {
            PlanExpr::HistogramQuantiles {
                expr,
                label,
                quantiles,
                ..
            } => {
                assert_eq!(**expr, PlanExpr::Selector(0));
                assert_eq!(label, "q");
                assert_eq!(quantiles.len(), 1);
                assert_eq!(*quantiles[0], PlanExpr::Scalar(0.5));
            }
            other => panic!("expected HistogramQuantiles, got {other:?}"),
        }

        let expr = parse(r#"histogram_quantiles(up, "phi", 0.5, 0.9, 0.99)"#).unwrap();
        let planned = plan(&expr, params_experimental()).unwrap();
        match &planned.root {
            PlanExpr::HistogramQuantiles {
                label, quantiles, ..
            } => {
                assert_eq!(label, "phi");
                assert_eq!(
                    quantiles.iter().map(|q| (**q).clone()).collect::<Vec<_>>(),
                    vec![
                        PlanExpr::Scalar(0.5),
                        PlanExpr::Scalar(0.9),
                        PlanExpr::Scalar(0.99)
                    ]
                );
            }
            other => panic!("expected HistogramQuantiles, got {other:?}"),
        }
    }

    /// AC3: the oracle arity bounds (3..=12, `parse.go:832-844` with
    /// `ArgTypes` 4 / `Variadic` 9) and the arg-1 string type are enforced
    /// by the vendored parser — these are PARSE errors, before the
    /// planner's gate can fire.
    #[test]
    fn histogram_quantiles_arity_and_label_type_are_parse_errors() {
        let err = parse(r#"histogram_quantiles(up, "q")"#).unwrap_err();
        assert!(
            err.to_string().contains("expected at least 3 argument(s)"),
            "got {err}"
        );

        // 13 args = 11 quantiles: one past the Variadic:9 cap.
        let err = parse(
            r#"histogram_quantiles(up, "q", 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 0.99)"#,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("expected at most 12 argument(s)"),
            "got {err}"
        );

        // A non-string label argument fails the parser's type check.
        let err = parse("histogram_quantiles(up, up, 0.5)").unwrap_err();
        assert!(
            err.to_string().contains("expected type string"),
            "got {err}"
        );
    }

    /// **U14 (issue #18): `reads_eval_time` finds the step time.** `time()`,
    /// a date function without an argument and `timestamp` anywhere in the
    /// tree read it; a date function of a vector reads its values.
    #[test]
    fn reads_eval_time_finds_the_step_time() {
        let reads = |q: &str| reads_eval_time(&plan(&parse(q).unwrap(), params()).unwrap().root);
        for query in [
            "time()",
            "x * 0 + time()",
            "hour()",
            "day_of_week()",
            "timestamp(x)",
            "timestamp(rate(x[5m]))",
            "sum(x) + minute()",
        ] {
            assert!(reads(query), "{query} reads the evaluation time");
        }
        for query in ["x", "rate(x[5m])", "hour(x)", "vector(1)"] {
            assert!(!reads(query), "{query} does not read the evaluation time");
        }
    }

    /// **U10-2** (issue #989 step 10): whether a range was rounded, and the
    /// factor back to the range written, are worked out in
    /// [`SelectorSpec::written_from`] and [`SelectorSpec::written_scale`]
    /// alone.
    #[test]
    fn u10_2_a_rounded_range_is_told_in_one_place() {
        let planned = plan(&parse("increase(x[135s])").unwrap(), params()).unwrap();
        let selector = &planned.selectors[0];
        let told = |read_ms| {
            let scale = selector.written_scale(read_ms).map(f64::to_bits);
            (selector.written_from(read_ms), scale)
        };
        assert_eq!(told(135_000), (None, None), "read as written");
        assert_eq!(told(300_000), (Some(135_000), Some(0.45f64.to_bits())));
        assert_eq!(told(60_000), (Some(135_000), Some(2.25f64.to_bits())));
        assert_eq!(told(0), (Some(135_000), None), "no range to scale by");
        let instant = plan(&parse("x").unwrap(), params()).unwrap();
        assert_eq!(instant.selectors[0].written_from(300_000), None);

        let product = |text: &'static str| text.split("\nmod tests {").next().unwrap_or(text);
        let reads = |text| product(text).matches(".written_range_ms").count();
        assert_eq!(reads(include_str!("plan.rs")), 1);
        assert_eq!(reads(include_str!("eval/mod.rs")), 0);
        assert_eq!(reads(include_str!("eval/series_first.rs")), 0);
    }

    #[test]
    fn fetch_window_subtracts_range_lookback_and_offset() {
        let sel = SelectorSpec {
            written_range_ms: None,
            fill: None,
            id: 0,
            metric_name: Some("up".to_string()),
            name_matchers: Vec::new(),
            pos_start: 0,
            matchers: Vec::new(),
            range_ms: Some(300_000),
            offset_ms: 60_000,
            at_ms: None,
            // What push_selector builds for an own offset with no
            // enclosing subquery context.
            fetch: FetchExtent {
                at_ms: None,
                extra_range_ms: 0,
                total_offset_ms: 60_000,
            },
            info_family: false,
            histogram_stats: false,
            anchored: false,
            smoothed: false,
            rollup_use: None,
            in_subquery: false,
        };
        let plan_params = PlanParams {
            start_ms: 10_000_000,
            end_ms: 10_000_000,
            step_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let (lower_excl, upper_incl) = sel.fetch_window(&plan_params);
        assert_eq!(lower_excl, 10_000_000 - 300_000 - 300_000 - 60_000);
        assert_eq!(upper_incl, 10_000_000 - 60_000);
    }

    // --- `group` (issue #69, M6-06: the M2 bare-selector restriction is
    // lifted — general grouping) ---

    #[test]
    fn group_over_a_bare_instant_selector_is_planned() {
        let expr = parse(r#"group(up)"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, expr, .. } => {
                assert_eq!(*op, AggOp::Group);
                assert!(matches!(**expr, PlanExpr::Selector(_)));
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn group_by_over_a_bare_instant_selector_is_planned() {
        let expr = parse(r#"group by (job) (up)"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert!(matches!(
            planned.root,
            PlanExpr::Aggregate {
                op: AggOp::Group,
                ..
            }
        ));
    }

    /// Issue #69 (M6-06): flipped from `…_is_unsupported` — the bare-
    /// selector restriction is lifted, `group()` over a computed body
    /// plans like every other aggregation operator.
    #[test]
    fn group_over_a_computed_expression_is_planned() {
        let expr = parse(r#"group(rate(x[5m]))"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, expr, .. } => {
                assert_eq!(*op, AggOp::Group);
                assert!(matches!(**expr, PlanExpr::RangeFn { .. }));
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    /// Issue #69 (M6-06): flipped from `…_is_unsupported`.
    #[test]
    fn group_over_vector_scalar_arithmetic_is_planned() {
        let expr = parse(r#"group(up * 2)"#).unwrap();
        let planned = plan(&expr, params()).unwrap();
        assert!(matches!(
            planned.root,
            PlanExpr::Aggregate {
                op: AggOp::Group,
                ..
            }
        ));
    }

    #[test]
    fn count_over_a_computed_expression_is_still_general() {
        let expr = parse(r#"count(rate(x[5m]))"#).unwrap();
        assert!(plan(&expr, params()).is_ok());
    }

    // --- `group` over a range vector: still a genuine matrix type error,
    // independent of the lifted restriction ---

    #[test]
    fn group_over_a_range_vector_body_is_rejected_by_the_parser_itself() {
        // `group(up[5m])` never reaches this crate's `plan()` at all: the
        // vendored parser's own type checker rejects a matrix-typed
        // aggregation body ("expected type vector in aggregation
        // expression, got matrix") at `parse()` time — the same upstream
        // behavior `sum(foo[5m])` hits (see
        // `a_bare_matrix_selector_outside_a_range_function_is_unsupported`).
        let err = parse("group(up[5m])").unwrap_err();
        assert!(err.to_string().contains("matrix"));
    }

    #[test]
    fn group_over_a_range_vector_body_is_unsupported_when_hand_constructed() {
        // Defense-in-depth: even though `parse()` itself already rejects
        // this shape (see the test above), hand-construct the AST to
        // bypass `parse()` entirely. Since issue #69 lifted the group
        // guard, the rejection now comes from `plan_expr`'s generic
        // `Expr::MatrixSelector` arm ("range vector used outside …")
        // rather than a group-specific message.
        let matrix = parser::Expr::MatrixSelector(parser::MatrixSelector {
            vs: parser::VectorSelector::from("up"),
            range: std::time::Duration::from_secs(300),
            range_expr: None,
        });
        let group_expr = parser::Expr::Aggregate(parser::AggregateExpr {
            op: token::TokenType::new(token::T_GROUP),
            expr: Box::new(matrix),
            param: None,
            modifier: None,
            pos: Default::default(),
        });
        let err = plan(&group_expr, params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => assert!(construct.contains("range vector")),
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn group_over_a_bare_instant_selector_with_offset_is_permitted() {
        // `offset` permitted (M2 code review round 2, the ratified
        // historical-variant sanction): `group(up offset 5m)` still plans
        // to `PlanExpr::Aggregate { op: Group, expr: Selector(_), .. }`.
        let expr = parse("group(up offset 5m)").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, expr, .. } => {
                assert_eq!(*op, AggOp::Group);
                let PlanExpr::Selector(id) = expr.as_ref() else {
                    panic!("expected Selector, got {expr:?}")
                };
                assert_eq!(planned.selectors[*id].offset_ms, 300_000);
                assert!(planned.selectors[*id].range_ms.is_none());
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn group_over_a_paren_wrapped_bare_instant_selector_is_permitted() {
        let expr = parse("group((up))").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, expr, .. } => {
                assert_eq!(*op, AggOp::Group);
                assert!(matches!(**expr, PlanExpr::Selector(_)));
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn group_over_a_doubly_paren_wrapped_selector_with_offset_is_permitted() {
        let expr = parse("group(((up offset 5m)))").unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::Aggregate { op, expr, .. } => {
                assert_eq!(*op, AggOp::Group);
                let PlanExpr::Selector(id) = expr.as_ref() else {
                    panic!("expected Selector, got {expr:?}")
                };
                assert_eq!(planned.selectors[*id].offset_ms, 300_000);
            }
            other => panic!("expected Aggregate, got {other:?}"),
        }
    }

    #[test]
    fn group_over_a_paren_wrapped_range_vector_is_still_unsupported() {
        // The vendored parser's own type checker sees through parens too
        // (`group((up[5m]))` fails to parse at all, same as
        // `group(up[5m])`) — asserted here so this stays honest about
        // which layer actually rejects it.
        let err = parse("group((up[5m]))").unwrap_err();
        assert!(err.to_string().contains("matrix"));
    }

    #[test]
    fn group_over_a_paren_wrapped_range_vector_is_unsupported_when_hand_constructed() {
        // Defense-in-depth (mirrors
        // `group_over_a_range_vector_body_is_unsupported_when_hand_constructed`):
        // bypasses `parse()`'s own (also-correct) rejection; the rejection
        // comes from `plan_expr`'s `Expr::MatrixSelector` arm via its
        // transparent `Expr::Paren` unwrap (issue #69 removed the
        // group-specific raw-AST guard).
        let matrix = parser::Expr::MatrixSelector(parser::MatrixSelector {
            vs: parser::VectorSelector::from("up"),
            range: std::time::Duration::from_secs(300),
            range_expr: None,
        });
        let paren_wrapped = parser::Expr::Paren(parser::ParenExpr {
            expr: Box::new(matrix),
            pos: Default::default(),
        });
        let group_expr = parser::Expr::Aggregate(parser::AggregateExpr {
            op: token::TokenType::new(token::T_GROUP),
            expr: Box::new(paren_wrapped),
            param: None,
            modifier: None,
            pos: Default::default(),
        });
        let err = plan(&group_expr, params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => assert!(construct.contains("range vector")),
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    // --- issue #69 (M6-06): the six new aggregation-operator plans ---

    #[test]
    fn plans_stddev_stdvar_and_quantile() {
        for (query, want) in [
            ("stddev(m)", AggOp::Stddev),
            ("stdvar(m)", AggOp::Stdvar),
            ("quantile(0.5, m)", AggOp::Quantile),
        ] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            match &planned.root {
                PlanExpr::Aggregate { op, param, .. } => {
                    assert_eq!(*op, want, "{query}");
                    if want == AggOp::Quantile {
                        assert_eq!(param.as_deref(), Some(&PlanExpr::Scalar(0.5)));
                    }
                }
                other => panic!("{query}: expected Aggregate, got {other:?}"),
            }
        }
    }

    #[test]
    fn plans_count_values_to_its_dedicated_variant() {
        let planned = plan(&parse(r#"count_values("version", m)"#).unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::CountValues {
                label,
                expr,
                grouping,
            } => {
                assert_eq!(label, "version");
                assert!(matches!(**expr, PlanExpr::Selector(_)));
                assert!(grouping.is_none());
            }
            other => panic!("expected CountValues, got {other:?}"),
        }
    }

    /// The vendored `aggregators.test:453` shape: the string argument may
    /// be paren-wrapped (`plan_string_arg` strips parens).
    #[test]
    fn plans_count_values_with_a_paren_wrapped_label_and_grouping() {
        let planned = plan(
            &parse(r#"count_values by (job) ((("version")), m)"#).unwrap(),
            params(),
        )
        .unwrap();
        match &planned.root {
            PlanExpr::CountValues {
                label, grouping, ..
            } => {
                assert_eq!(label, "version");
                assert_eq!(
                    grouping,
                    &Some(Grouping {
                        without: false,
                        labels: vec!["job".to_string()]
                    })
                );
            }
            other => panic!("expected CountValues, got {other:?}"),
        }
    }

    /// The reachable invalid label name is the empty string (a Rust
    /// `String` cannot hold the vendored corpus's lone `0xC5` byte —
    /// `aggregators.test:481`'s `"a\xc5z"` case is a parser-level
    /// divergence, same class as the #68 byte-level error goldens).
    #[test]
    fn count_values_with_an_empty_label_name_is_a_query_error() {
        let err = plan(&parse(r#"count_values("", m)"#).unwrap(), params()).unwrap_err();
        match err {
            PromqlError::LabelSet { detail } => {
                assert_eq!(detail, "invalid label name \"\"");
            }
            other => panic!("expected LabelSet, got {other:?}"),
        }
    }

    #[test]
    fn limitk_and_limit_ratio_are_unsupported_without_the_experimental_flag() {
        for query in ["limitk(1, m)", "limit_ratio(0.5, m)"] {
            let err = plan(&parse(query).unwrap(), params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert!(
                    construct.contains("experimental")
                        && construct.contains("promql-experimental-functions"),
                    "{query}: rejection must name the gate, got {construct:?}"
                ),
                other => panic!("{query}: expected Unsupported, got {other:?}"),
            }
        }
    }

    #[test]
    fn limitk_and_limit_ratio_plan_with_the_experimental_flag() {
        for (query, want) in [
            ("limitk(1, m)", AggOp::LimitK),
            ("limit_ratio(0.5, m)", AggOp::LimitRatio),
        ] {
            let planned = plan(&parse(query).unwrap(), params_experimental()).unwrap();
            match &planned.root {
                PlanExpr::Aggregate { op, param, .. } => {
                    assert_eq!(*op, want, "{query}");
                    assert!(param.is_some());
                }
                other => panic!("{query}: expected Aggregate, got {other:?}"),
            }
        }
    }

    // --- issue #66 (M6-03): time/date functions + scalar/vector ---

    #[test]
    fn plans_time_as_a_zero_selector_scalar_node() {
        let planned = plan(&parse("time()").unwrap(), params()).unwrap();
        assert_eq!(planned.root, PlanExpr::Time);
        assert!(planned.selectors.is_empty(), "time() must emit no selector");
    }

    #[test]
    fn time_with_arguments_is_unsupported() {
        // The vendored parser's arity check already rejects `time(m)`;
        // hand-construct the call to exercise plan_call's own guard.
        let expr = parse("time()").unwrap();
        let Expr::Call(call) = &expr else {
            panic!("expected Call")
        };
        let mut call = call.clone();
        call.args.args.push(Box::new(parse("m").unwrap()));
        let err = plan(&Expr::Call(call), params()).unwrap_err();
        assert!(matches!(err, PromqlError::Unsupported { .. }));
    }

    #[test]
    fn plans_every_date_fn_over_a_vector_argument() {
        for (query, want) in [
            ("year(m)", DateFn::Year),
            ("month(m)", DateFn::Month),
            ("day_of_month(m)", DateFn::DayOfMonth),
            ("day_of_week(m)", DateFn::DayOfWeek),
            ("day_of_year(m)", DateFn::DayOfYear),
            ("days_in_month(m)", DateFn::DaysInMonth),
            ("hour(m)", DateFn::Hour),
            ("minute(m)", DateFn::Minute),
        ] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            match &planned.root {
                PlanExpr::DateFn { func, arg } => {
                    assert_eq!(*func, want, "{query}");
                    assert_eq!(arg.as_deref(), Some(&PlanExpr::Selector(0)), "{query}");
                }
                other => panic!("{query}: expected DateFn, got {other:?}"),
            }
        }
    }

    #[test]
    fn plans_a_no_argument_date_fn_with_zero_selectors() {
        let planned = plan(&parse("month()").unwrap(), params()).unwrap();
        assert_eq!(
            planned.root,
            PlanExpr::DateFn {
                func: DateFn::Month,
                arg: None,
            }
        );
        assert!(
            planned.selectors.is_empty(),
            "month() must emit no selector"
        );
    }

    #[test]
    fn plans_timestamp_over_a_bare_selector_with_the_special_branch() {
        let planned = plan(&parse("timestamp(m)").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::Timestamp { arg, bare_selector } => {
                assert_eq!(**arg, PlanExpr::Selector(0));
                assert_eq!(*bare_selector, Some(0));
            }
            other => panic!("expected Timestamp, got {other:?}"),
        }
    }

    #[test]
    fn timestamp_strips_parentheses_before_detecting_a_bare_selector() {
        // Prometheus paren-strips the argument, so `timestamp(((m)))`
        // takes the real-sample-time branch exactly like `timestamp(m)`.
        let planned = plan(&parse("timestamp(((m)))").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::Timestamp { bare_selector, .. } => assert_eq!(*bare_selector, Some(0)),
            other => panic!("expected Timestamp, got {other:?}"),
        }
    }

    #[test]
    fn timestamp_over_a_computed_argument_takes_the_eval_time_branch() {
        for query in [
            "timestamp(m + 0)",
            "timestamp(abs(m))",
            "timestamp(rate(m[1m]))",
        ] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            match &planned.root {
                PlanExpr::Timestamp { bare_selector, .. } => {
                    assert_eq!(*bare_selector, None, "{query}");
                }
                other => panic!("{query}: expected Timestamp, got {other:?}"),
            }
        }
    }

    #[test]
    fn timestamp_over_an_at_fixed_selector_keeps_the_bare_selector_branch() {
        // Issue #83 lifted the `@` rejection: the bare-selector branch
        // routes through plan_vector_selector, which now stamps at_ms —
        // the evaluator returns the fixed sample time, constant across
        // steps (at_modifier.test:168/:279).
        let planned = plan(&parse("timestamp(m @ 100)").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::Timestamp {
                bare_selector: Some(id),
                ..
            } => assert_eq!(planned.selectors[*id].at_ms, Some(100_000)),
            other => panic!("expected Timestamp with a bare selector, got {other:?}"),
        }
    }

    #[test]
    fn plans_scalar_and_vector_wrappers() {
        let planned = plan(&parse("scalar(m)").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::ScalarOf { arg } => assert_eq!(**arg, PlanExpr::Selector(0)),
            other => panic!("expected ScalarOf, got {other:?}"),
        }
        let planned = plan(&parse("vector(1)").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::VectorOf { arg } => assert_eq!(**arg, PlanExpr::Scalar(1.0)),
            other => panic!("expected VectorOf, got {other:?}"),
        }
        assert!(
            planned.selectors.is_empty(),
            "vector(1) must emit no selector"
        );
    }

    // --- issue #67 (M6-04): range-vector function completion ---

    #[test]
    fn plans_every_new_parameterless_range_fn_to_its_over_time_discriminant() {
        for (query, want) in [
            ("stddev_over_time(m[5m])", OverTimeFn::Stddev),
            ("stdvar_over_time(m[5m])", OverTimeFn::Stdvar),
            ("last_over_time(m[5m])", OverTimeFn::Last),
            ("present_over_time(m[5m])", OverTimeFn::Present),
            ("idelta(m[5m])", OverTimeFn::Idelta),
            ("resets(m[5m])", OverTimeFn::Resets),
            ("changes(m[5m])", OverTimeFn::Changes),
            ("deriv(m[5m])", OverTimeFn::Deriv),
            // Experimental subset — planned under the flag.
            ("first_over_time(m[5m])", OverTimeFn::First),
            ("mad_over_time(m[5m])", OverTimeFn::Mad),
            ("ts_of_min_over_time(m[5m])", OverTimeFn::TsOfMin),
            ("ts_of_max_over_time(m[5m])", OverTimeFn::TsOfMax),
            ("ts_of_first_over_time(m[5m])", OverTimeFn::TsOfFirst),
            ("ts_of_last_over_time(m[5m])", OverTimeFn::TsOfLast),
        ] {
            let planned = plan(&parse(query).unwrap(), params_experimental()).unwrap();
            match &planned.root {
                PlanExpr::OverTime {
                    func,
                    source: RangeSource::Selector(selector),
                    ..
                } => {
                    assert_eq!(*func, want, "{query}");
                    assert_eq!(
                        planned.selectors[*selector].range_ms,
                        Some(300_000),
                        "{query}"
                    );
                }
                other => panic!("{query}: expected OverTime, got {other:?}"),
            }
        }
    }

    /// AC2: each of the 7 experimental names is a named `Unsupported`
    /// without the flag (same gate wording as `max_of`/`min_of`) and
    /// plans with it.
    #[test]
    fn m6_04_experimental_fns_are_gated_behind_the_experimental_flag() {
        for query in [
            "first_over_time(m[5m])",
            "mad_over_time(m[5m])",
            "ts_of_min_over_time(m[5m])",
            "ts_of_max_over_time(m[5m])",
            "ts_of_first_over_time(m[5m])",
            "ts_of_last_over_time(m[5m])",
            "double_exponential_smoothing(m[5m], 0.5, 0.5)",
        ] {
            let err = plan(&parse(query).unwrap(), params()).unwrap_err();
            match err {
                PromqlError::Unsupported { construct } => assert!(
                    construct.contains("experimental")
                        && construct.contains("promql-experimental-functions"),
                    "{query}: error must name the gate, got {construct:?}"
                ),
                other => panic!("{query}: expected Unsupported, got {other:?}"),
            }
            assert!(
                plan(&parse(query).unwrap(), params_experimental()).is_ok(),
                "{query} must plan with the flag on"
            );
        }
    }

    #[test]
    fn m6_04_non_experimental_fns_plan_without_the_experimental_flag() {
        for query in [
            "stddev_over_time(m[5m])",
            "last_over_time(m[5m])",
            "idelta(m[5m])",
            "deriv(m[5m])",
            "absent_over_time(m[5m])",
            "quantile_over_time(0.5, m[5m])",
            "predict_linear(m[5m], 60)",
        ] {
            assert!(plan(&parse(query).unwrap(), params()).is_ok(), "{query}");
        }
    }

    #[test]
    fn plans_absent_over_time_to_its_own_variant() {
        let planned = plan(
            &parse(r#"absent_over_time(m{job="api"}[5m])"#).unwrap(),
            params(),
        )
        .unwrap();
        match &planned.root {
            PlanExpr::AbsentOverTime {
                source: RangeSource::Selector(selector),
            } => {
                assert_eq!(
                    planned.selectors[*selector].metric_name.as_deref(),
                    Some("m")
                );
                assert_eq!(planned.selectors[*selector].range_ms, Some(300_000));
                assert_eq!(planned.selectors[*selector].matchers.len(), 1);
            }
            other => panic!("expected AbsentOverTime, got {other:?}"),
        }
    }

    #[test]
    fn plans_quantile_over_time_with_phi_before_the_selector() {
        let planned = plan(&parse("quantile_over_time(0.9, m[5m])").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::OverTimeParam {
                func,
                source: RangeSource::Selector(selector),
                args,
                ..
            } => {
                assert_eq!(*func, OverTimeParamFn::Quantile);
                assert_eq!(planned.selectors[*selector].range_ms, Some(300_000));
                assert_eq!(args.len(), 1);
                assert_eq!(*args[0], PlanExpr::Scalar(0.9));
            }
            other => panic!("expected OverTimeParam, got {other:?}"),
        }
    }

    #[test]
    fn plans_predict_linear_and_double_exponential_smoothing_args() {
        let planned = plan(&parse("predict_linear(m[5m], 3600)").unwrap(), params()).unwrap();
        match &planned.root {
            PlanExpr::OverTimeParam { func, args, .. } => {
                assert_eq!(*func, OverTimeParamFn::PredictLinear);
                assert_eq!(args.len(), 1);
                assert_eq!(*args[0], PlanExpr::Scalar(3600.0));
            }
            other => panic!("expected OverTimeParam, got {other:?}"),
        }
        let planned = plan(
            &parse("double_exponential_smoothing(m[5m], 0.4, 0.2)").unwrap(),
            params_experimental(),
        )
        .unwrap();
        match &planned.root {
            PlanExpr::OverTimeParam { func, args, .. } => {
                assert_eq!(*func, OverTimeParamFn::DoubleExpSmoothing);
                assert_eq!(args.len(), 2);
                assert_eq!(*args[0], PlanExpr::Scalar(0.4));
                assert_eq!(*args[1], PlanExpr::Scalar(0.2));
            }
            other => panic!("expected OverTimeParam, got {other:?}"),
        }
    }

    #[test]
    fn m6_04_fns_over_subquery_arguments_plan_subquery_sources() {
        // Issue #83 lifted the pre-M6-08 rejection: subquery arguments
        // (upstream-legal) plan for every range-source variant.
        for query in [
            "deriv(sum(foo)[5m:1m])",
            "absent_over_time(rate(foo[5m])[5m:1m])",
            "quantile_over_time(0.5, sum(foo)[5m:1m])",
        ] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap_or_else(|e| {
                panic!("{query}: {e}");
            });
            let source = match &planned.root {
                PlanExpr::RangeFn { source, .. }
                | PlanExpr::OverTime { source, .. }
                | PlanExpr::OverTimeParam { source, .. }
                | PlanExpr::AbsentOverTime { source } => source,
                other => panic!("{query}: unexpected root {other:?}"),
            };
            assert!(
                matches!(source, RangeSource::Subquery(_)),
                "{query}: expected a subquery source"
            );
        }
        // An instant-vector argument never reaches plan() — the vendored
        // parser's type checker rejects it first.
        for query in ["deriv(foo)", "quantile_over_time(0.5, sum(foo))"] {
            assert!(parse(query).is_err(), "{query}");
        }
    }

    /// AC7 (Tier-1 perf gate; standing query-performance mandate): every
    /// M6-04 function is a pure post-fetch computation — its selector set
    /// (the input the fetch SQL is generated from) is **byte-identical**
    /// to `sum_over_time`'s over the same matrix selector, so the fetch
    /// SQL is byte-identical too (same `SelectorSpec` ⇒ same
    /// `fetch_window` ⇒ same query text). Zero new fetch work, zero new
    /// round trips; there is no metrics rollup/downsample read path to
    /// bypass (grep-verified in the plan: `pulsus-read/src/metrics/` has
    /// none). Scalar parameters add no selector.
    #[test]
    fn m6_04_range_fns_keep_the_selector_set_byte_identical() {
        let bare = plan(
            &parse(r#"sum_over_time(mem_usage_bytes{service="svc-1"}[5m])"#).unwrap(),
            params_experimental(),
        )
        .unwrap();
        for query in [
            r#"stddev_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"stdvar_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"last_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"first_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"present_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"absent_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"idelta(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"resets(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"changes(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"deriv(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"mad_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"ts_of_min_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"ts_of_max_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"ts_of_first_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"ts_of_last_over_time(mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"quantile_over_time(0.9, mem_usage_bytes{service="svc-1"}[5m])"#,
            r#"predict_linear(mem_usage_bytes{service="svc-1"}[5m], 3600)"#,
            r#"double_exponential_smoothing(mem_usage_bytes{service="svc-1"}[5m], 0.5, 0.5)"#,
        ] {
            let planned = plan(&parse(query).unwrap(), params_experimental()).unwrap();
            assert_eq!(
                strip_pos(planned.selectors),
                strip_pos(bare.selectors.clone()),
                "{query}"
            );
        }
    }

    /// Perf Tier-1 gate (issue #66 plan; standing query-performance
    /// mandate): the M6-03 wrappers add no fetch work — a wrapped
    /// expression's selector set (the input the fetch SQL is generated
    /// from) is byte-identical to the bare expression's, and the
    /// selector-free shapes emit no selector at all.
    #[test]
    fn m6_03_wrappers_keep_the_selector_set_byte_identical() {
        let bare = plan(
            &parse(r#"mem_usage_bytes{service="svc-1"}"#).unwrap(),
            params(),
        )
        .unwrap();
        for query in [
            r#"timestamp(mem_usage_bytes{service="svc-1"})"#,
            r#"scalar(mem_usage_bytes{service="svc-1"})"#,
            r#"month(mem_usage_bytes{service="svc-1"})"#,
            r#"timestamp(timestamp(mem_usage_bytes{service="svc-1"}))"#,
        ] {
            let wrapped = plan(&parse(query).unwrap(), params()).unwrap();
            assert_eq!(
                strip_pos(wrapped.selectors),
                strip_pos(bare.selectors.clone()),
                "{query}"
            );
        }
        for query in ["time()", "month()", "vector(1)", "vector(time())"] {
            let planned = plan(&parse(query).unwrap(), params()).unwrap();
            assert!(
                planned.selectors.is_empty(),
                "{query} must emit no selector"
            );
        }
    }

    // --- issue #68 (M6-05): label, sort & absence functions ---

    /// Perf Tier-1 gate (AC6; standing query-performance mandate): every
    /// M6-05 function is pure post-fetch — the wrapped expression's
    /// selector set (the input the fetch SQL — and therefore the
    /// `X-Pulsus-Explain` `sample_fetch` stage — is generated from) is
    /// byte-identical to the bare expression's, mirroring the
    /// #65/#66/#67 gates above.
    #[test]
    fn m6_05_label_sort_absence_fns_keep_the_selector_set_byte_identical() {
        let bare = plan(
            &parse(r#"mem_usage_bytes{service="svc-1"}"#).unwrap(),
            params_experimental(),
        )
        .unwrap();
        for query in [
            r#"sort(mem_usage_bytes{service="svc-1"})"#,
            r#"sort_desc(mem_usage_bytes{service="svc-1"})"#,
            r#"sort_by_label(mem_usage_bytes{service="svc-1"}, "service")"#,
            r#"sort_by_label_desc(mem_usage_bytes{service="svc-1"}, "service")"#,
            r#"label_replace(mem_usage_bytes{service="svc-1"}, "dst", "$1", "service", "(.*)")"#,
            r#"label_join(mem_usage_bytes{service="svc-1"}, "dst", "-", "service")"#,
            r#"absent(mem_usage_bytes{service="svc-1"})"#,
        ] {
            let wrapped = plan(&parse(query).unwrap(), params_experimental()).unwrap();
            assert_eq!(
                strip_pos(wrapped.selectors),
                strip_pos(bare.selectors.clone()),
                "{query}"
            );
        }
    }

    /// `sort_by_label`/`sort_by_label_desc` are registry-experimental —
    /// rejected by name unless the gate is on (the `max_of`/`first_over_
    /// time` pattern), including the zero-label-argument form the
    /// coverage auto-probe uses.
    #[test]
    fn sort_by_label_is_gated_behind_experimental_functions() {
        for query in [
            r#"sort_by_label(up, "job")"#,
            r#"sort_by_label_desc(up, "job")"#,
            "sort_by_label(up)",
        ] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, params()).unwrap_err();
            assert!(matches!(err, PromqlError::Unsupported { .. }), "{query}");
            let planned = plan(&expr, params_experimental()).unwrap();
            match &planned.root {
                PlanExpr::SortByLabel { .. } => {}
                other => panic!("{query}: expected SortByLabel, got {other:?}"),
            }
        }
    }

    /// String arguments are pulled from the paren-stripped AST — the
    /// vendored `label_replace((((testmetric))), (("dst")), …)` shape.
    #[test]
    fn label_replace_accepts_paren_wrapped_string_arguments() {
        let expr = parse(
            r#"label_replace((((testmetric))), (("dst")), (("value-$1")), (("src")), (("re")))"#,
        )
        .unwrap();
        let planned = plan(&expr, params()).unwrap();
        match &planned.root {
            PlanExpr::LabelReplace {
                dst,
                replacement,
                src,
                regex,
                ..
            } => {
                assert_eq!(dst, "dst");
                assert_eq!(replacement, "value-$1");
                assert_eq!(src, "src");
                assert_eq!(regex.as_str(), "re");
            }
            other => panic!("expected LabelReplace, got {other:?}"),
        }
    }

    /// A non-string expression in a string position (and a short
    /// `label_join` argument list) never reaches the planner at all — the
    /// vendored parser's own type/arity check rejects it first
    /// (`plan_string_arg`'s `Unsupported` branch is defense-in-depth for
    /// a hand-built AST, kept total rather than relied upon).
    #[test]
    fn label_fns_non_string_or_short_argument_lists_are_parse_errors() {
        for query in [
            r#"label_replace(up, up, "r", "s", ".*")"#,
            r#"label_join(up, "d", 1)"#,
            r#"sort_by_label(up, up)"#,
            r#"label_join(up, "dst")"#,
        ] {
            let err = parse(query).unwrap_err();
            assert!(matches!(err, PromqlError::Parse(_)), "{query}: {err:?}");
        }
    }

    /// Plan-time validation (mirroring upstream's before-the-loop checks,
    /// so these error even over an empty selection): invalid regex under
    /// the `^(?s:…)$` anchor, and invalid (empty) destination/source
    /// label names, each with the exact upstream message.
    #[test]
    fn label_fns_plan_time_validation_errors_carry_the_upstream_messages() {
        for (query, want) in [
            (
                r#"label_replace(up, "dst", "v", "src", "(.*")"#,
                "invalid regular expression in label_replace(): (.*",
            ),
            (
                r#"label_replace(up, "", "v", "src", "(.*)")"#,
                "invalid destination label name in label_replace(): ",
            ),
            (
                r#"label_join(up, "", ",", "src")"#,
                "invalid destination label name in label_join(): ",
            ),
            (
                r#"label_join(up, "dst", ",", "")"#,
                "invalid source label name in label_join(): ",
            ),
        ] {
            let expr = parse(query).unwrap();
            let err = plan(&expr, params()).unwrap_err();
            assert!(matches!(err, PromqlError::LabelSet { .. }), "{query}");
            assert_eq!(err.to_string(), want, "{query}");
        }
    }

    /// A valid `(?s:…)`-anchored regex plans fine — the dot-all wrapper
    /// itself must not break compilation of ordinary patterns (including
    /// an already-flagged one).
    #[test]
    fn label_replace_accepts_ordinary_and_flagged_regexes_at_plan_time() {
        for query in [
            r#"label_replace(up, "dst", "$1", "src", "source-value-(.*)")"#,
            r#"label_replace(up, "dst", "${x}", "src", "(?P<x>.*)")"#,
            r#"label_replace(up, "dst", "$1", "src", "(?i)(A.B)")"#,
        ] {
            let expr = parse(query).unwrap();
            assert!(plan(&expr, params()).is_ok(), "{query}");
        }
    }

    /// `absent` over a bare (paren-stripped) selector records the
    /// selector id for label synthesis; any computed argument records
    /// `None`.
    #[test]
    fn absent_records_the_bare_selector_and_only_the_bare_selector() {
        for query in ["absent(up)", "absent(((up)))", r#"absent(up{job="x"})"#] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::Absent {
                    selector: Some(id), ..
                } => assert_eq!(*id, 0, "{query}"),
                other => panic!("{query}: expected Absent with a selector, got {other:?}"),
            }
        }
        for query in ["absent(sum(up))", "absent(up + up)", "absent(rate(up[5m]))"] {
            let expr = parse(query).unwrap();
            let planned = plan(&expr, params()).unwrap();
            match &planned.root {
                PlanExpr::Absent { selector: None, .. } => {}
                other => panic!("{query}: expected Absent without a selector, got {other:?}"),
            }
        }
    }

    // --- issue #82 (M6-05b): info() ---

    /// AC1: the experimental gate, the `max_of`/`min_of` wording.
    #[test]
    fn m6_05b_info_is_gated_behind_the_experimental_flag() {
        let err = plan(&parse("info(m)").unwrap(), params()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => assert!(
                construct.contains("experimental")
                    && construct.contains("info()")
                    && construct.contains("promql-experimental-functions"),
                "error must name the gate, got {construct:?}"
            ),
            other => panic!("expected Unsupported, got {other:?}"),
        }
        assert!(plan(&parse("info(m)").unwrap(), params_experimental()).is_ok());
    }

    /// AC2 (the Tier-1 pushdown gate): `info(m)` flattens exactly two
    /// selectors — base `m` plus a `metric_name: Some("target_info")`
    /// instant selector (the PK-pruned single-metric fast path; the fetch
    /// SQL is byte-identical to any existing concrete-name shape).
    #[test]
    fn m6_05b_info_flattens_the_base_plus_one_concrete_target_info_selector() {
        let planned = plan(&parse("info(m)").unwrap(), params_experimental()).unwrap();
        assert_eq!(planned.selectors.len(), 2);
        assert_eq!(planned.selectors[0].metric_name.as_deref(), Some("m"));
        assert!(
            !planned.selectors[0].info_family,
            "the base selector is an ordinary fetch, never info-family"
        );
        assert_eq!(
            planned.selectors[1].metric_name.as_deref(),
            Some("target_info")
        );
        assert!(
            planned.selectors[1].info_family,
            "issue #82 (retroactive re-review): the synthetic info-family \
             selector must carry the pre-materialization cap marker"
        );
        assert!(planned.selectors[1].name_matchers.is_empty());
        assert!(planned.selectors[1].matchers.is_empty());
        assert_eq!(planned.selectors[1].range_ms, None);
        match &planned.root {
            PlanExpr::Info {
                base,
                info_selector,
                name_matchers,
                data_matchers,
            } => {
                assert_eq!(**base, PlanExpr::Selector(0));
                assert_eq!(*info_selector, 1);
                assert_eq!(
                    name_matchers,
                    &vec![LabelMatcher {
                        key: "__name__".to_string(),
                        op: MatchOp::Eq,
                        value: "target_info".to_string(),
                    }]
                );
                assert!(data_matchers.is_empty());
            }
            other => panic!("expected Info, got {other:?}"),
        }
    }

    /// AC2: a regex `__name__` arg1 plans a `metric_name: None` selector
    /// carrying the matcher in the issue-#85 name channel.
    #[test]
    fn m6_05b_info_regex_name_arg_plans_through_the_name_matcher_channel() {
        let planned = plan(
            &parse(r#"info(m, {__name__=~".+_info"})"#).unwrap(),
            params_experimental(),
        )
        .unwrap();
        assert_eq!(planned.selectors.len(), 2);
        assert_eq!(planned.selectors[1].metric_name, None);
        assert_eq!(
            planned.selectors[1].name_matchers,
            vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Re,
                value: ".+_info".to_string(),
            }]
        );
        assert!(planned.selectors[1].matchers.is_empty());
    }

    /// AC2: arg1's data matchers are pushed onto the synthetic selector's
    /// `matchers` (the fetch narrowing) AND grouped on the Info node.
    #[test]
    fn m6_05b_info_data_matchers_are_pushed_onto_the_info_selector() {
        let planned = plan(
            &parse(r#"info(m, {data=~".+"})"#).unwrap(),
            params_experimental(),
        )
        .unwrap();
        let want = LabelMatcher {
            key: "data".to_string(),
            op: MatchOp::Re,
            value: ".+".to_string(),
        };
        assert_eq!(
            planned.selectors[1].metric_name.as_deref(),
            Some("target_info")
        );
        assert_eq!(planned.selectors[1].matchers, vec![want.clone()]);
        match &planned.root {
            PlanExpr::Info { data_matchers, .. } => {
                assert_eq!(data_matchers, &vec![("data".to_string(), vec![want])]);
            }
            other => panic!("expected Info, got {other:?}"),
        }
    }

    /// An only-negative arg1 `__name__` set gets the synthetic `.+_info`
    /// prepended (effective-matcher branch 2) — carried on both the
    /// selector's name channel and the Info node.
    #[test]
    fn m6_05b_info_only_negative_name_matchers_prepend_the_synthetic_info_regex() {
        let planned = plan(
            &parse(r#"info(m, {__name__!~"websvc_.+"})"#).unwrap(),
            params_experimental(),
        )
        .unwrap();
        assert_eq!(planned.selectors[1].metric_name, None);
        assert_eq!(planned.selectors[1].name_matchers.len(), 2);
        assert_eq!(planned.selectors[1].name_matchers[0].op, MatchOp::Re);
        assert_eq!(planned.selectors[1].name_matchers[0].value, ".+_info");
        assert_eq!(planned.selectors[1].name_matchers[1].op, MatchOp::Nre);
    }

    /// The info selector copies arg0's FIRST selector's `offset`/`@`
    /// (upstream `infoSelectHints`'s first-selector rule); a selector-free
    /// arg0 leaves them at `0`/`None`.
    #[test]
    fn m6_05b_info_selector_copies_the_first_base_selector_offset_and_at() {
        let planned = plan(&parse("info(m offset 1m)").unwrap(), params_experimental()).unwrap();
        assert_eq!(planned.selectors[1].offset_ms, 60_000);
        assert_eq!(planned.selectors[1].at_ms, None);

        let planned = plan(&parse("info(m @ 60)").unwrap(), params_experimental()).unwrap();
        assert_eq!(planned.selectors[1].at_ms, Some(60_000));

        let planned = plan(
            &parse("info(sum(rate(m[5m] offset 2m)) / on() group_left sum(n))").unwrap(),
            params_experimental(),
        )
        .unwrap();
        let info_sel = planned.selectors.last().unwrap();
        assert_eq!(info_sel.metric_name.as_deref(), Some("target_info"));
        assert_eq!(info_sel.offset_ms, 120_000, "first selector in pre-order");

        let planned = plan(&parse("info(vector(1))").unwrap(), params_experimental()).unwrap();
        assert_eq!(
            planned.selectors[0].metric_name.as_deref(),
            Some("target_info")
        );
        assert_eq!(planned.selectors[0].offset_ms, 0);
        assert_eq!(planned.selectors[0].at_ms, None);
    }

    /// arg1 must be a bare vector selector — since issue #132 the
    /// vendored parser rejects a non-selector shape at parse time
    /// (PATCHES.md #7), so `plan_info`'s branch is a defense-in-depth
    /// backstop for caller-supplied ASTs (`plan()` is a public API over
    /// `&Expr`): reached here by AST surgery, swapping `sum(x)` into
    /// arg1 of a parseable `info()` call.
    #[test]
    fn m6_05b_info_rejects_a_non_selector_second_argument() {
        // The raw query now rejects at parse time with upstream's message.
        let err = parse("info(m, sum(x))").unwrap_err();
        assert_eq!(err.to_string(), "expected label selectors only");

        let Expr::Call(mut call) = parse(r#"info(m, {data="x"})"#).unwrap() else {
            panic!("expected Call");
        };
        *call.args.args[1] = parse("sum(x)").unwrap();
        let err = plan(&Expr::Call(call), params_experimental()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => {
                assert!(construct.contains("info()"), "{construct}");
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    /// A bare metric name in arg1 is rejected — since issue #132 at
    /// parse time (upstream's "expected label selectors only, got
    /// vector selector instead", parse.go:852, vendored PATCHES.md #7);
    /// `plan_info`'s same-wording rejection stays as the
    /// defense-in-depth backstop for caller-supplied ASTs, reached here
    /// by AST surgery.
    #[test]
    fn m6_05b_info_rejects_a_bare_metric_name_second_argument() {
        // The raw query now rejects at parse time with upstream's message.
        let err = parse(r#"info(m, build_info{data="x"})"#).unwrap_err();
        assert_eq!(
            err.to_string(),
            "expected label selectors only, got vector selector instead"
        );

        let Expr::Call(mut call) = parse(r#"info(m, {data="x"})"#).unwrap() else {
            panic!("expected Call");
        };
        *call.args.args[1] = parse(r#"build_info{data="x"}"#).unwrap();
        let err = plan(&Expr::Call(call), params_experimental()).unwrap_err();
        match err {
            PromqlError::Unsupported { construct } => assert!(
                construct.contains("expected label selectors only, got vector selector instead"),
                "{construct}"
            ),
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    /// The vendor patch (PATCHES.md #6): an all-empty-matching arg1 —
    /// legal upstream via `BypassEmptyMatcherCheck` — parses and plans;
    /// the same selector anywhere else keeps failing at parse time.
    #[test]
    fn m6_05b_info_arg1_bypasses_the_empty_matcher_check() {
        for query in [
            r#"info(m, {data=~".*"})"#,
            r#"info(m, {__name__!="target_info"})"#,
            r#"info(m, {__name__!~".+_info", data=~".*"})"#,
        ] {
            assert!(
                plan(&parse(query).unwrap(), params_experimental()).is_ok(),
                "{query}"
            );
        }
        let err = parse(r#"{data=~".*"}"#).unwrap_err();
        assert!(
            err.to_string()
                .contains("vector selector must contain at least one non-empty matcher"),
            "{err}"
        );
    }

    /// Issue #82 v5/v6 AC2: `info(m, {})` — the literal empty matcher as
    /// `info()`'s second argument, now accepted by the vendored parser —
    /// plans IDENTICALLY to `info(m)` (no arg1 at all): empty
    /// `info_name_matchers`/`data_matchers` fold to the same
    /// `effective_info_name_matchers` default-`target_info` branch, so
    /// the flattened selector set and the `PlanExpr::Info` node are
    /// byte-equal.
    #[test]
    fn m6_05b_info_empty_matcher_second_arg_plans_identically_to_info_m() {
        let with_empty = plan(&parse("info(m, {})").unwrap(), params_experimental()).unwrap();
        let bare = plan(&parse("info(m)").unwrap(), params_experimental()).unwrap();
        assert_eq!(with_empty.selectors, bare.selectors);
        assert_eq!(with_empty.root, bare.root);
    }

    /// Issue #82 v6: field-modifier wrappers on the exempt direct
    /// selector (`@`/`offset` are in-place `VectorSelector` fields, not
    /// wrapper nodes) still parse and plan — `info(m, {}@5)` carries the
    /// same empty-matcher arg1 as `info(m, {})`, just with an `@`
    /// attached that upstream's bypass also accepts.
    #[test]
    fn m6_05b_info_empty_matcher_with_at_or_offset_modifier_still_plans() {
        for query in ["info(m, {}@5)", "info(m, {} offset 5m)"] {
            let planned = plan(&parse(query).unwrap(), params_experimental());
            assert!(planned.is_ok(), "{query}: {planned:?}");
            match &planned.unwrap().root {
                PlanExpr::Info { .. } => {}
                other => panic!("{query}: expected Info, got {other:?}"),
            }
        }
    }

    /// Issue #82 v6: a paren-wrapped empty matcher in `info()`'s second
    /// argument is REJECTED (Prometheus v3.13.0 parity — the bypass
    /// type-asserts a direct `*VectorSelector`; a `*ParenExpr` fails
    /// that assertion). Confirms the plan-time rejection surfaces the
    /// parser's own message, not a plan-time panic.
    #[test]
    fn m6_05b_info_paren_wrapped_empty_matcher_second_arg_is_rejected() {
        for query in ["info(m, ({}))", "info(m, (({})))"] {
            let err = parse(query).unwrap_err();
            assert!(
                err.to_string()
                    .contains("vector selector must contain at least one non-empty matcher"),
                "{query}: {err}"
            );
        }
    }

    // -----------------------------------------------------------------
    // Issue #88 (M6-08e): step-invariance classification
    // -----------------------------------------------------------------

    /// Plans `query` and classifies its root.
    fn classify(query: &str) -> (bool, bool) {
        let planned = plan(&parse(query).unwrap(), params()).unwrap();
        StepInvariance::new(&planned.selectors).classify(&planned.root)
    }

    /// AC1: the classifier mirrors `preprocessExprHelper`'s per-variant
    /// verdicts exactly — each case asserts the exact
    /// `(invariant, wrappable)` pair for the plan root.
    #[test]
    fn m6_08e_step_invariance_mirrors_the_upstream_classifier() {
        for (query, want) in [
            // Wrap-roots: every input `@`-fixed, function `@`-safe.
            ("abs(m @ 30)", (true, true)),
            ("timestamp(m @ 50)", (true, true)),
            ("m @ 100 + m @ 200", (true, true)),
            ("rate(m[5m] @ 100)", (true, true)),
            ("sum_over_time(vector(time())[10s:3s] @ 25)", (true, true)),
            ("sum(m @ 100)", (true, true)),
            // The Aggregate param-IGNORING quirk (plan v2 Δ1): the
            // eval-time-dependent k/φ does NOT block the freeze.
            ("topk(time() % 2, m @ 10)", (true, true)),
            ("bottomk(time() % 2, m @ 10)", (true, true)),
            ("quantile(time() / 4, m @ 10)", (true, true)),
            // Variant roots.
            ("time()", (false, false)),
            ("vector(time())", (false, false)),
            ("timestamp(abs(m @ 30))", (false, false)),
            ("predict_linear(m[5m] @ 100, 60)", (false, false)),
            ("sum_over_time(m[5m])", (false, false)),
            ("topk(time() % 2, m)", (false, false)),
            // NOT quirked: histogram_quantile's φ and MathFn scalar args
            // flow through the all-args AND (upstream Call arm).
            ("histogram_quantile(time(), h @ 10)", (false, false)),
            ("clamp(m @ 10, 0, time())", (false, false)),
            // hour()/month()/… are unsafe regardless of the argument.
            ("hour(m @ 100)", (false, false)),
            // The plan-v1 edge-case-2 statement: the alternating-verdict
            // delayed-name class is never marked (no `@` anywhere).
            ("(m > 0) or (m + 1)", (false, false)),
        ] {
            assert_eq!(classify(query), want, "{query}");
        }
    }

    /// `timestamp(abs(m @ 30))`: the outer call stays variant (the
    /// upstream special case demands a BARE selector argument), while the
    /// inner `abs` subtree is a wrap-root of its own — the lower-root
    /// contrast `proof/m6_08e_step_invariant.test` pins by value.
    #[test]
    fn m6_08e_timestamp_of_a_computed_arg_exposes_the_inner_root() {
        let planned = plan(&parse("timestamp(abs(m @ 30))").unwrap(), params()).unwrap();
        let mut classifier = StepInvariance::new(&planned.selectors);
        assert_eq!(classifier.classify(&planned.root), (false, false));
        let PlanExpr::Timestamp { arg, bare_selector } = &planned.root else {
            panic!("expected Timestamp root, got {:?}", planned.root);
        };
        assert_eq!(*bare_selector, None);
        assert_eq!(classifier.classify(arg), (true, true));
    }

    /// Scalar/string literals are invariant but never wrappable
    /// (upstream `NumberLiteral`/`StringLiteral` → `(true, false)`);
    /// a composite all-scalar subtree IS wrappable (`BinaryExpr` both
    /// sides invariant → `(true, true)`).
    #[test]
    fn m6_08e_literals_are_invariant_but_not_wrappable() {
        assert_eq!(classify("3"), (true, false));
        assert_eq!(classify("1 + 2"), (true, true));
    }

    // --- issue #125 (AC4): the histogram_stats plan pass mirrors the
    // pin's detectHistogramStatsDecoding (engine.go:4647-4696) ---

    /// The flag of every selector of `query`, in plan order.
    fn stats_flags(query: &str) -> Vec<bool> {
        let planned = plan(&parse(query).unwrap(), params()).unwrap();
        planned
            .selectors
            .iter()
            .map(|s| s.histogram_stats)
            .collect()
    }

    #[test]
    fn histogram_stats_enables_under_count_sum_avg_accessors() {
        assert_eq!(stats_flags("histogram_count(sum(m))"), vec![true]);
        assert_eq!(stats_flags("histogram_sum(m)"), vec![true]);
        assert_eq!(stats_flags("histogram_avg(rate(m[1m]))"), vec![true]);
        assert_eq!(stats_flags("histogram_count(rate(m[1m]))"), vec![true]);
        assert_eq!(
            stats_flags("histogram_count(sum_over_time(m[2m]))"),
            vec![true],
            "a plain matrix selector under the accessor is NOT a subquery"
        );
    }

    /// "If we ever see a subquery in the path, we will not skip the
    /// buckets" — the subquery arm stops-and-clears (edge case 6: the
    /// `histogram_count(increase(h[40m:9m]))` corpus rows rely on full
    /// buckets for a bucket-only reset).
    #[test]
    fn histogram_stats_is_cleared_by_an_enclosing_subquery() {
        assert_eq!(
            stats_flags("histogram_count(sum_over_time(m[2m:1m]))"),
            vec![false]
        );
        assert_eq!(
            stats_flags("histogram_count(increase(m[40m:9m]))"),
            vec![false]
        );
    }

    #[test]
    fn histogram_stats_is_cleared_by_whole_histogram_functions() {
        assert_eq!(stats_flags("histogram_quantile(0.5, m)"), vec![false]);
        assert_eq!(stats_flags("histogram_fraction(0, 1, m)"), vec![false]);
        // The stop is PER-PATH: `m` (under the quantile call) clears even
        // with the accessor further out — the pin sets false and breaks
        // at the quantile call — while `m2` (under the accessor only)
        // still flags.
        assert_eq!(
            stats_flags("histogram_count(histogram_quantile(0.5, m) + on() m2)"),
            vec![false, true]
        );
    }

    /// The flag of every selector of `query`, planned with the
    /// experimental gate on (issue #153: `histogram_quantiles` is
    /// experimental, so its stop-arm coverage needs the gated planner).
    fn stats_flags_experimental(query: &str) -> Vec<bool> {
        let planned = plan(&parse(query).unwrap(), params_experimental()).unwrap();
        planned
            .selectors
            .iter()
            .map(|s| s.histogram_stats)
            .collect()
    }

    /// Issue #153: `histogram_quantiles` is in the pin's stop list
    /// (`engine.go:4680`) exactly like the singular form — including the
    /// row-1989 shape, where a `histogram_count` (enabler) sits UNDER the
    /// quantiles call and must still read full buckets.
    #[test]
    fn histogram_stats_is_cleared_by_histogram_quantiles() {
        assert_eq!(
            stats_flags_experimental(r#"histogram_quantiles(m, "q", 0.5)"#),
            vec![false]
        );
        assert_eq!(
            stats_flags_experimental(
                r#"histogram_quantiles(m unless histogram_count(m) == 0, "q", 0.5)"#
            ),
            vec![false, false]
        );
    }

    /// `histogram_stddev`/`stdvar` do NOT enable stats decoding (the
    /// pin's accessor list is count/sum/avg only).
    #[test]
    fn histogram_stats_is_not_enabled_by_stddev_or_stdvar() {
        assert_eq!(stats_flags("histogram_stddev(m)"), vec![false]);
        assert_eq!(stats_flags("histogram_stdvar(m)"), vec![false]);
    }

    /// Ordinary queries never flag — the eval-side reduction pass stays
    /// zero-cost for them.
    #[test]
    fn histogram_stats_stays_false_without_an_accessor_ancestor() {
        assert_eq!(stats_flags("sum(rate(m[1m]))"), vec![false]);
        assert_eq!(stats_flags("m"), vec![false]);
    }

    /// Independent selectors keep independent flags (per-selector
    /// assignment, not a query-global bit).
    #[test]
    fn histogram_stats_is_per_selector() {
        assert_eq!(
            stats_flags("histogram_count(sum(m)) + on() sum(m2)"),
            vec![true, false]
        );
    }

    /// **B1b (issue #18 part B): each selector records what its consumer
    /// reads.** An instant selector reads `last`; the direct source of
    /// `rate`/`increase` the counter; of `max_`/`min_`/`sum_`/`avg_over_time`
    /// that column; of `last_`/`present_`/`absent_over_time` `last`; every
    /// other range selector nothing. `in_subquery` is set only inside a
    /// subquery.
    #[test]
    fn b1b_each_selector_records_what_its_consumer_reads() {
        let uses = |query: &str| -> Vec<(Option<RollupUse>, bool)> {
            let expr = parse(query).unwrap();
            plan(&expr, params())
                .unwrap()
                .selectors
                .iter()
                .map(|s| (s.rollup_use, s.in_subquery))
                .collect()
        };
        let cases: [(&str, Option<RollupUse>); 18] = [
            ("rate(m[5m])", Some(RollupUse::Counter)),
            ("increase(m[5m])", Some(RollupUse::Counter)),
            ("max_over_time(m[5m])", Some(RollupUse::Max)),
            ("min_over_time(m[5m])", Some(RollupUse::Min)),
            ("sum_over_time(m[5m])", Some(RollupUse::Sum)),
            ("avg_over_time(m[5m])", Some(RollupUse::Avg)),
            ("last_over_time(m[5m])", Some(RollupUse::Last)),
            ("present_over_time(m[5m])", Some(RollupUse::Last)),
            ("absent_over_time(m[5m])", Some(RollupUse::Last)),
            ("timestamp(m)", Some(RollupUse::Last)),
            ("m", Some(RollupUse::Last)),
            ("quantile_over_time(0.5, m[5m])", None),
            ("irate(m[5m])", None),
            ("delta(m[5m])", None),
            ("changes(m[5m])", None),
            ("count_over_time(m[5m])", None),
            ("deriv(m[5m])", None),
            ("stddev_over_time(m[5m])", None),
        ];
        for (query, want) in cases {
            assert_eq!(uses(query), vec![(want, false)], "{query}");
        }
        // The selector inside the subquery reads the counter, and is
        // marked as inside a subquery; the one outside is not.
        assert_eq!(
            uses("max_over_time(rate(m[5m])[1h:5m]) + m"),
            vec![
                (Some(RollupUse::Counter), true),
                (Some(RollupUse::Last), false)
            ]
        );
    }

    /// M2 (issue #820): a profiles label selector's matchers, in written
    /// order, with a regex value verbatim; anything but a bare selector is
    /// refused.
    #[test]
    fn m2_metric_selector_returns_the_matchers_as_written() {
        let matcher = |op, key: &str, value: &str| LabelMatcher {
            key: key.to_string(),
            op,
            value: value.to_string(),
        };
        assert_eq!(metric_selector("{}"), Ok(vec![]));
        assert_eq!(
            metric_selector(r#"{env!="p"}"#),
            Ok(vec![matcher(MatchOp::Neq, "env", "p")])
        );
        assert_eq!(
            metric_selector(r#"{env!~"prod"}"#),
            Ok(vec![matcher(MatchOp::Nre, "env", "prod")])
        );
        assert_eq!(
            metric_selector(r#"process_cpu{a="b"}"#),
            Ok(vec![
                matcher(MatchOp::Eq, "__name__", "process_cpu"),
                matcher(MatchOp::Eq, "a", "b"),
            ])
        );
        assert_eq!(
            metric_selector(r#"{env=~"("}"#),
            Ok(vec![matcher(MatchOp::Re, "env", "(")]),
            "the pattern reaches the caller verbatim, never compiled"
        );
        for refused in [
            "sum(x)",
            "x offset 1m",
            "x[5m]",
            r#"{a="1" or b="2"}"#,
            r#"x{__name__="y"}"#,
        ] {
            assert!(
                metric_selector(refused).is_err(),
                "{refused:?} must be refused"
            );
        }
    }

    /// Issue #917 (W1): a range evaluation from memory reads each
    /// selector's window up to the last grid step, not the request's end;
    /// a range selector neither anchored nor smoothed reaches back its
    /// range only.
    #[test]
    fn memory_window_ends_at_the_last_step() {
        let start_ms = 1_000_000;
        let end_ms = start_ms + 8 * 15_000;
        let plan_params = PlanParams {
            start_ms,
            end_ms: end_ms + 14_000,
            step_ms: 15_000,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        };
        let lb = DEFAULT_LOOKBACK_MS;
        for (query, want) in [
            ("rate(m[1m])", (start_ms - 60_000, end_ms)),
            ("m", (start_ms - lb, end_ms)),
            ("rate(m[1m] anchored)", (start_ms - 60_000 - lb, end_ms)),
            (
                "sum_over_time(m[1m] offset 30s)",
                (start_ms - 90_000, end_ms - 30_000),
            ),
            ("rate(m[1m] @ 100)", (40_000, 100_000)),
        ] {
            let plan = plan(&parse(query).unwrap(), plan_params).unwrap();
            assert_eq!(plan.selectors.len(), 1, "{query}");
            assert_eq!(
                plan.selectors[0].memory_window(&plan.params),
                want,
                "{query}"
            );
        }
    }
    // --- issue #1171: what stands inside a window is a chart ---

    /// 2025-12-06 06:00 UTC.
    const WHOLE_HOUR: i64 = 1_765_000_800_000;
    const A_MINUTE: i64 = 60_000;
    const AN_HOUR: i64 = 60 * A_MINUTE;
    const A_DAY: i64 = 24 * AN_HOUR;

    fn asked(start_ms: i64, end_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            start_ms,
            end_ms,
            step_ms,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        }
    }

    /// The charts of `query`: expression, first and last moment after
    /// [`WHOLE_HOUR`], and step. Who asks for none gets none, and is told that
    /// there are some.
    fn charts_of(query: &str, params: PlanParams) -> Vec<(String, i64, i64, i64)> {
        let expr = parse(query).unwrap_or_else(|e| panic!("{query}: {e}"));
        let with = plan_with_charts(&expr, params).unwrap_or_else(|e| panic!("{query}: {e}"));
        let without = plan(&expr, params).unwrap();
        assert_eq!(without.charts[..], [], "{query}: not asked for");
        for planned in [&with, &without] {
            assert_eq!(planned.can_chart, !with.charts.is_empty(), "{query}");
        }
        with.charts
            .iter()
            .map(|chart| {
                (
                    chart.expr.to_string(),
                    chart.start_ms - WHOLE_HOUR,
                    chart.end_ms - WHOLE_HOUR,
                    chart.step_ms,
                )
            })
            .collect()
    }

    /// **T1** (issue #1171): what stands inside a window is a chart over the
    /// moments that the window's steps need, where it is three hours long.
    #[test]
    fn a_window_has_its_chart() {
        let at = asked(WHOLE_HOUR, WHOLE_HOUR, 0);
        let hourly = |from: i64, to: i64| asked(WHOLE_HOUR + from, WHOLE_HOUR + to, AN_HOUR);
        let five = 5 * A_MINUTE;
        let sum = "sum(rate(x[5m]))";
        for (query, params, first, last, step) in [
            // A start that is itself a moment is not in the window.
            (
                format!("max_over_time({sum}[30d:5m])"),
                at,
                five - 30 * A_DAY,
                0,
                five,
            ),
            (
                format!("max_over_time({sum}[1d:5m] offset 1h)"),
                at,
                five - 25 * AN_HOUR,
                -AN_HOUR,
                five,
            ),
            (
                format!("max_over_time({sum}[1d:5m] @ 1764914400)"),
                hourly(-AN_HOUR, 0),
                five - 2 * A_DAY,
                -A_DAY,
                five,
            ),
            // 1,764,914,760 s and 1,765,000,440 s: multiples of 420.
            (
                format!("max_over_time({sum}[1d:7m])"),
                at,
                6 * A_MINUTE - A_DAY,
                -6 * A_MINUTE,
                7 * A_MINUTE,
            ),
            // One for all the steps, to the last that is drawn.
            (
                format!("max_over_time({sum}[1h:1m])"),
                asked(WHOLE_HOUR - 6 * AN_HOUR, WHOLE_HOUR, A_MINUTE),
                A_MINUTE - 7 * AN_HOUR,
                0,
                A_MINUTE,
            ),
            (
                format!("max_over_time({sum}[2h:5m])"),
                hourly(-3 * AN_HOUR, AN_HOUR / 2),
                five - 5 * AN_HOUR,
                0,
                five,
            ),
            // Three hours from the first to the last.
            (
                format!("max_over_time({sum}[185m:5m])"),
                at,
                -3 * AN_HOUR,
                0,
                five,
            ),
            // The steps as far apart as the window is long.
            (
                format!("max_over_time({sum}[1h:5m])"),
                hourly(-3 * AN_HOUR, 0),
                five - 4 * AN_HOUR,
                0,
                five,
            ),
            // Behind the window the request's times are fine.
            (
                format!("max_over_time({sum}[1d:5m] @ end())"),
                hourly(-AN_HOUR, 0),
                five - A_DAY,
                0,
                five,
            ),
            (
                format!("max_over_time({sum}[range() * 4:5m])"),
                hourly(-AN_HOUR, 0),
                five - 5 * AN_HOUR,
                0,
                five,
            ),
        ] {
            let want = vec![(sum.to_string(), first, last, step)];
            assert_eq!(charts_of(&query, params), want, "{query}");
        }
    }

    /// **T1** (W4): a long window inside another is a chart at the moments of
    /// the one around it, where that one is none itself.
    #[test]
    fn a_long_window_in_a_short_one_has_its_chart() {
        let at = asked(WHOLE_HOUR, WHOLE_HOUR, 0);
        let hourly = asked(WHOLE_HOUR - AN_HOUR, WHOLE_HOUR, AN_HOUR);
        let five = 5 * A_MINUTE;
        let sum = "sum(rate(x[5m]))";
        let month = 30 * A_DAY;
        for (query, params, want, first, last) in [
            // Seen from ten and five minutes before the end, and from it.
            (
                format!("avg_over_time(max_over_time({sum}[30d:5m])[15m:5m])"),
                at,
                sum.to_string(),
                -month - five,
                0,
            ),
            (
                format!("avg_over_time(max_over_time({sum}[30d:5m] offset 1h)[15m:5m])"),
                at,
                sum.to_string(),
                -month - five - AN_HOUR,
                -AN_HOUR,
            ),
            (
                format!("avg_over_time(max_over_time({sum}[30d:5m])[15m:5m] offset 1h)"),
                at,
                sum.to_string(),
                -month - five - AN_HOUR,
                -AN_HOUR,
            ),
            (
                format!("avg_over_time(max_over_time({sum}[30d:5m])[15m:5m] @ 1764914400)"),
                hourly,
                sum.to_string(),
                -month - five - A_DAY,
                -A_DAY,
            ),
            // From the 15 minutes before each of two hours.
            (
                format!("avg_over_time(max_over_time({sum}[30d:5m])[15m:5m])"),
                hourly,
                sum.to_string(),
                -month - five - AN_HOUR,
                0,
            ),
            // Two short ones around it.
            (
                format!(
                    "max_over_time(avg_over_time(max_over_time({sum}[30d:5m])[15m:5m])[10m:5m])"
                ),
                at,
                sum.to_string(),
                -month - 2 * five,
                0,
            ),
            // The short one ends with the request, and the long one does not.
            (
                format!("avg_over_time((max_over_time({sum}[30d:5m]) + end())[15m:5m])"),
                at,
                sum.to_string(),
                -month - five,
                0,
            ),
            // The one around it is a chart, which has the inner one.
            (
                format!("max_over_time(avg_over_time({sum}[1d:5m])[30d:1h])"),
                at,
                format!("avg_over_time({sum}[1d:5m])"),
                AN_HOUR - month,
                0,
            ),
        ] {
            assert_eq!(
                charts_of(&query, params),
                [(want, first, last, params_step(&query))],
                "{query}"
            );
        }
        // The chart of the last has one of its own, which its plan makes: of
        // the days before each of its hours.
        let chart = {
            let query = format!("max_over_time(avg_over_time({sum}[1d:5m])[30d:1h])");
            let planned = plan_with_charts(&parse(&query).unwrap(), at).unwrap();
            planned.charts[0].clone()
        };
        let its_own = asked(chart.start_ms, chart.end_ms, chart.step_ms);
        let first = AN_HOUR - month + five - A_DAY;
        assert_eq!(
            charts_of(&chart.expr.to_string(), its_own),
            [(sum.to_string(), first, 0, five)]
        );
        assert_eq!(plan_chart(&chart.expr, its_own).unwrap().charts.len(), 1);

        // By the hour, [45m:30m] needs its inside each half hour, which
        // windows of as much leave no time between.
        let six_hours = |step_ms: i64| asked(WHOLE_HOUR - 6 * AN_HOUR, WHOLE_HOUR, step_ms);
        let query = format!("avg_over_time(max_over_time({sum}[30m:5m])[45m:30m])");
        assert_eq!(
            charts_of(&query, six_hours(AN_HOUR)),
            [(sum.to_string(), -7 * AN_HOUR + five, 0, five)],
            "{query}"
        );
        // By the quarter, [10m:10m] needs it at 0, 10 and 30 minutes past:
        // windows of 15 minutes leave five of them out.
        let query = format!("avg_over_time(max_over_time({sum}[15m:5m])[10m:10m])");
        let quarters = six_hours(15 * A_MINUTE);
        assert_eq!(charts_of(&query, quarters), [], "{query}");

        // Four hours apart, the quarters of an hour need an hour each.
        let apart = asked(WHOLE_HOUR - A_DAY, WHOLE_HOUR, 4 * AN_HOUR);
        let query = format!("avg_over_time(max_over_time({sum}[1h:5m])[15m:5m])");
        assert_eq!(charts_of(&query, apart), [], "{query}");
    }

    /// The step of the chart of `query`: by the hour if its outer window is.
    fn params_step(query: &str) -> i64 {
        match query.contains(":1h]") {
            true => AN_HOUR,
            false => 5 * A_MINUTE,
        }
    }

    /// **T1**: what stays as it was.
    #[test]
    fn a_window_has_no_chart() {
        let at = asked(WHOLE_HOUR, WHOLE_HOUR, 0);
        let by = |step_ms: i64, back_ms: i64| asked(WHOLE_HOUR - back_ms, WHOLE_HOUR, step_ms);
        for (query, params) in [
            // 2 h 55 min from the first moment to the last.
            ("max_over_time(sum(x)[3h:5m])", at),
            (
                "max_over_time(sum(x)[1h:5m])",
                asked(WHOLE_HOUR - 2 * AN_HOUR, WHOLE_HOUR + 5 * A_MINUTE, AN_HOUR),
            ),
            ("max_over_time(sum(x @ start())[1d:5m])", at),
            ("max_over_time(sum(x @ end())[1d:5m])", at),
            (
                "max_over_time(sum(rate(x[range() / 24]))[1d:5m])",
                by(AN_HOUR, A_DAY),
            ),
            (
                "max_over_time(sum(x offset step())[1d:5m])",
                by(AN_HOUR, A_DAY),
            ),
            ("max_over_time((sum(x) + start())[1d:5m])", at),
            ("max_over_time((sum(x) + end())[1d:5m])", at),
            ("max_over_time((sum(x) + range())[1d:5m])", at),
            ("max_over_time((sum(x) + step())[1d:5m])", at),
            // Of a window in a window, behind the inner one.
            (
                "max_over_time(avg_over_time(sum(x)[1h:5m] @ end())[1d:1h])",
                at,
            ),
            ("max_over_time(sum(x)[5m:1m])", by(AN_HOUR, A_DAY)),
            ("max_over_time(vector(1)[1d:5m])", at),
            ("max_over_time(vector(1)[1d:5m]) + sum(x)", at),
            (
                "compare(x, x offset 1h) + on () max_over_time(sum(x)[1d:5m])",
                at,
            ),
            ("compare(max_over_time(sum(x)[1d:5m]), x)", at),
            ("sum(rate(x[1d]))", at),
        ] {
            assert_eq!(charts_of(query, params), [], "{query}");
        }
    }

    /// **T1**: an equal window is the same chart; each window names its own;
    /// and the selectors inside are not the plan's, those beside are.
    #[test]
    fn windows_share_a_chart_and_keep_their_selectors() {
        let at = asked(WHOLE_HOUR, WHOLE_HOUR, 0);
        let windows_of = |query: &str| {
            let planned = plan_with_charts(&parse(query).unwrap(), at).unwrap();
            let mut windows = Vec::new();
            fn walk(expr: &PlanExpr, windows: &mut Vec<usize>) {
                if let PlanExpr::OverTime {
                    source: RangeSource::Chart(window),
                    ..
                } = expr
                {
                    windows.push(window.chart);
                }
                for_each_child(expr, &mut |child| walk(child, windows));
            }
            walk(&planned.root, &mut windows);
            let names: Vec<_> = planned
                .selectors
                .iter()
                .map(|sel| (sel.id, sel.metric_name.clone().unwrap()))
                .collect();
            (planned.charts.len(), windows, names)
        };
        let none: Vec<(usize, String)> = Vec::new();
        assert_eq!(
            windows_of("max_over_time(sum(x)[1d:5m]) - min_over_time(sum(x)[1d:5m])"),
            (1, vec![0, 0], none.clone())
        );
        assert_eq!(
            windows_of("max_over_time(sum(x)[1d:5m]) - min_over_time(sum(x)[1d:1m])"),
            (2, vec![0, 1], none.clone())
        );
        // A zero and a negative zero divide to other infinities.
        assert_eq!(
            windows_of("max_over_time((x / 0)[1d:5m]) + max_over_time((x / -0)[1d:5m])"),
            (2, vec![0, 1], none)
        );
        assert_eq!(
            windows_of("sum(a) / max_over_time(sum(x)[1d:5m]) + sum(b)"),
            (1, vec![0], vec![(0, "a".to_string()), (1, "b".to_string())])
        );
    }
}
