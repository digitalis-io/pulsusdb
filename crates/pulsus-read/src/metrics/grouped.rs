//! Issues #549, #579 and #989: the aggregates the database works out: what a
//! node of the query is ([`LeafShape`], [`JoinShape`]), the steps it is asked
//! at ([`Grid`]), and the reading of its statement's rows back into its
//! answer.
//!
//! An aggregate is a leaf, the numbers applied to it, and a fold:
//!
//! - **the leaf** ([`LeafValue`]) gives what a series' value is at a step: a
//!   plain metric's last reading, or a range function over its window
//!   (`rate`, `irate`, `increase`, or one of [`GRID_FNS`]);
//! - **the fold** ([`RangeAggOp`]) is `sum`, `avg`, `min`, `max`, `count`,
//!   `group`, `stddev`, `stdvar` or `quantile`;
//! - a pair of two leaves ([`JoinShape`]) stands where one leaf does.
//!
//! # Where the decision is taken
//!
//! ```text
//! query_inner
//!   |-- plan = pulsus_promql::plan(expr, params)
//!   |-- stage::node_verdicts(&plan, &plan_params, push, arms)
//!   |     PURE, before the fetch loop. Every aggregate of the query,
//!   |     with a PushShape or the NodeDecline that names why not
//!   |     (stage::Stage::of).
//!   `-- the phase-1 loop, for each selector a pushed node owns
//!         resolution = resolver.resolve_labelled(...)   <- the ONE resolve
//!         shape::choose: what the selector is read as; a node's series are
//!           numbered from the naming's list, or from a lookup sent first
//!         the node's one statement, its series in a table beside it
//! ```
//!
//! The evaluator then takes each pushed node's vector at every step from
//! `SeriesData::pushed` and evaluates nothing below it; every other node
//! is evaluated over the pushed nodes' results as before.
//!
//! [`super::stage::node_verdicts`] is the **sole owner** of the overflow guard
//! and of the feature flag: no statement builder re-checks either.
//!
//! # Where the group key is computed
//!
//! This process numbers a node's series and their groups
//! ([`super::series_table::Numbering`], [`super::pair_table::PairTable`]), by
//! the evaluator's own rule for which labels a clause keeps and its own order
//! of the groups ([`pulsus_promql::group_order`]); the statement reads the
//! numbers from the tables sent beside it, and each row carries its group's.
//!
//! # What the charge counts
//!
//! A statement is charged the runs of its groups, stretches of steps with one
//! value, against the same query-wide `SampleBudget` the unpushed route uses.
//! That is a different number from the source rows ClickHouse read, and
//! deliberately so: the budget's own contract is the query's total
//! *materialized* rows, and what this path materialises is runs. Every run of
//! one series ends where a sample's coverage opens or closes, so a statement
//! returns at most two a sample.

use std::cmp::Ordering;
use std::sync::Arc;

use pulsus_promql::eval::binop;
use pulsus_promql::eval::functions::valid_quantile;
use pulsus_promql::{
    AggOp, Annotations, CancelToken, Grouping, PlanExpr, PlanParams, PromqlError, PushedNode,
    SelectorId, group_order,
};

use super::stage::{Cause, NodeDecline};

/// The evaluation grid the statement reduces onto.
///
/// `step_ms` is always `>= 1`: an instant query (`params.step_ms == 0`)
/// becomes a one-point grid with a step of 1, which the coverage
/// arithmetic divides by and the single `least(grid_n, …)` clamp makes
/// irrelevant.
///
/// Issue #989 step P7b: the grid is in data time, the time a selector's
/// windows end at: `x offset 1h` at 10:00 is a point at 09:00. A shift is
/// this one struct's: every statement renders `start_ms`, `step_ms` and
/// `points` as they are, and only [`Grid::step_time`] and
/// [`Grid::answered`] turn a data time into the request's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grid {
    pub start_ms: i64,
    pub step_ms: i64,
    pub points: u32,
    /// How much later than its window's end a point is answered: the
    /// selector's offset. `None` when the one window answers every step of a
    /// range query (`@`).
    pub later_ms: Option<i64>,
    /// Issue #989 step P8d: whether one window serves the whole answer
    /// ([`one_window`]).
    pub one_window: bool,
}

impl Grid {
    /// Issue #989 step P8d: whether a leaf on this grid, read at a level or
    /// not, tells the point the level is built to, and no step after it is
    /// answered: at a level, and its windows move with the steps.
    pub fn tells_built(self, at_level: bool) -> bool {
        at_level && !self.one_window
    }

    /// Issue #989 step P2: the one-point grid at index `index`; a pinned
    /// grid's one point is every index's.
    pub fn point(self, index: u32) -> Grid {
        if self.is_pinned() {
            return self;
        }
        Grid {
            start_ms: self.start_ms + i64::from(index) * self.step_ms,
            points: 1,
            ..self
        }
    }

    /// Issue #989 step P7b: whether the one window answers every step of a
    /// range query.
    pub fn is_pinned(self) -> bool {
        self.later_ms.is_none()
    }

    /// Whether it is one point, as an instant's is, and a range's pinned by
    /// `@`.
    pub fn one_step(self) -> bool {
        self.points == 1
    }

    /// What a level is read over for these points, of a selector's window
    /// `(lo, hi]`: nothing after the last of them.
    pub fn served(self, (lo, hi): (i64, i64)) -> (i64, i64) {
        (lo, self.end_ms().min(hi))
    }

    /// The data time of the last point.
    pub fn end_ms(self) -> i64 {
        self.start_ms + (i64::from(self.points) - 1) * self.step_ms
    }

    /// The request's time for the data time `data_ms`; `None` when pinned:
    /// a data time is then no step's.
    pub fn step_time(self, data_ms: i64) -> Option<i64> {
        self.later_ms.map(|later| data_ms.saturating_add(later))
    }

    /// The start and step the evaluator reads this grid's answer at
    /// ([`PushedNode`]): a pinned grid's answer holds at every step.
    fn answered(self) -> (i64, i64) {
        match self.step_time(self.start_ms) {
            Some(start_ms) => (start_ms, self.step_ms),
            None => (self.start_ms, 0),
        }
    }

    /// The first of the steps `asked` for and the step, in step time, as data
    /// time; `None` for a pinned grid, whose one answer holds at every step.
    pub fn asked(self, (first_ms, step_ms): (i64, i64)) -> Option<(i64, i64)> {
        Some((first_ms.saturating_sub(self.later_ms?), step_ms))
    }

    /// How much later this grid's points are than those of `side`, a grid
    /// of the same node: what takes `side`'s data time to this one's.
    pub fn ahead_of(self, side: Grid) -> i64 {
        self.start_ms.saturating_sub(side.start_ms)
    }

    /// A data time of `side`, a grid of the same node, in this grid's.
    pub fn told(self, side: Grid, data_ms: i64) -> i64 {
        data_ms.saturating_add(self.ahead_of(side))
    }
}

/// Issue #904: past this many series × steps a node listing more than
/// [`SPLIT_LISTED_NODES`] members takes today's route (part 1's rule; #579
/// split nodes by time here until #904 part 3).
pub const LISTED_SPLIT_SERIES_STEPS: usize = 1_048_576;

/// Issue #904: the server's `max_ast_elements` default; see [`LISTED_SPLIT_SERIES_STEPS`].
pub const SPLIT_LISTED_NODES: usize = 50_000;

/// Issue #579: the aggregations the database answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeAggOp {
    Sum,
    Avg,
    Count,
    Min,
    Max,
    Group,
    Stddev,
    Stdvar,
    Quantile(Phi),
}

/// Issue #989 step P6b: what becomes of a group's members at a step: one
/// value, or some of them as they are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverGroup {
    Fold(RangeAggOp),
    Pick(Pick),
}

/// Which members of a group are kept, and at most how many.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pick {
    pub by: PickBy,
    pub keep: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PickBy {
    Largest,
    Smallest,
    /// The first in series order.
    First,
}

impl PickBy {
    /// Its aggregation's name in PromQL.
    fn name(self) -> &'static str {
        match self {
            PickBy::Largest => "topk",
            PickBy::Smallest => "bottomk",
            PickBy::First => "limitk",
        }
    }
}

impl Pick {
    /// `number` as the evaluator reads it; `None` where it answers nothing or
    /// an error without looking at a member.
    fn of(by: PickBy, number: f64) -> Option<Self> {
        (1. ..i64::MAX as f64).contains(&number).then_some(Pick {
            by,
            keep: number as u64,
        })
    }
}

impl OverGroup {
    pub fn pick(self) -> Option<Pick> {
        match self {
            OverGroup::Fold(_) => None,
            OverGroup::Pick(pick) => Some(pick),
        }
    }

    /// The one owner of which aggregations, with which parameter, the
    /// database computes: over a plain selector, a range function and a pair.
    pub(super) fn of(op: AggOp, param: Option<&PlanExpr>) -> Result<Self, Cause> {
        let number = || param.and_then(constant_of);
        let phi = || number().and_then(Phi::of);
        let phi = || phi().ok_or(Cause::AggregationNumber);
        let pick = |by| number().and_then(|number| Pick::of(by, number));
        let pick = |by| pick(by).ok_or(Cause::AggregationNumber);
        Ok(match op {
            AggOp::Sum => OverGroup::Fold(RangeAggOp::Sum),
            AggOp::Avg => OverGroup::Fold(RangeAggOp::Avg),
            AggOp::Count => OverGroup::Fold(RangeAggOp::Count),
            AggOp::Min => OverGroup::Fold(RangeAggOp::Min),
            AggOp::Max => OverGroup::Fold(RangeAggOp::Max),
            AggOp::Group => OverGroup::Fold(RangeAggOp::Group),
            AggOp::Stddev => OverGroup::Fold(RangeAggOp::Stddev),
            AggOp::Stdvar => OverGroup::Fold(RangeAggOp::Stdvar),
            AggOp::Quantile => OverGroup::Fold(RangeAggOp::Quantile(phi()?)),
            AggOp::Topk => OverGroup::Pick(pick(PickBy::Largest)?),
            AggOp::Bottomk => OverGroup::Pick(pick(PickBy::Smallest)?),
            AggOp::LimitK => OverGroup::Pick(pick(PickBy::First)?),
            _ => return Err(Cause::Aggregation),
        })
    }

    /// Its name in PromQL.
    pub(super) fn name(self) -> &'static str {
        match self {
            OverGroup::Fold(op) => op.name(),
            OverGroup::Pick(pick) => pick.by.name(),
        }
    }

    /// As an explain entry says it.
    fn told(self) -> String {
        match self {
            OverGroup::Fold(op) => op.name().to_string(),
            OverGroup::Pick(Pick { by, keep }) => format!("{} {keep}", by.name()),
        }
    }
}

/// Issue #989 step P6a: a `quantile`'s parameter where the database answers
/// it: from 0 to 1. Any other (NaN among them) is the evaluator's, which
/// answers it without reading the members and warns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Phi(f64);

/// No NaN is a [`Phi`].
impl Eq for Phi {}

impl Phi {
    pub fn of(number: f64) -> Option<Self> {
        valid_quantile(number).then_some(Phi(number))
    }

    pub fn number(self) -> f64 {
        self.0
    }
}

/// Issue #579: the range functions the database computes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum PushedRangeFn {
    Rate,
    Irate,
    Increase,
    /// Issue #989 step P7a: a function ClickHouse computes itself.
    Grid(GridCall),
}

/// Issue #989 step P7a: a range function ClickHouse has an aggregate
/// function for, `timeSeries…ToGrid`: one series' samples in, its value at
/// every step out.
#[derive(Debug, PartialEq)]
pub struct GridFn {
    /// The PromQL function.
    of: Windowed,
    /// Its name there.
    promql: &'static str,
    /// ClickHouse's, between `timeSeries` and `ToGrid`.
    pub name: &'static str,
    /// The number it is given beside the range.
    pub parameter: Parameter,
    /// Whether it compares its samples' bits, so that `-0` is given to it as
    /// the `0` it is equal to.
    pub compares_bits: bool,
    /// Whether its last digits can be others than the evaluator's
    /// (`docs/api.md` §3.6).
    close: bool,
}

/// A range function as the plan names it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Windowed {
    Range(pulsus_promql::RangeFn),
    Over(pulsus_promql::plan::OverTimeFn),
    With(pulsus_promql::plan::OverTimeParamFn),
}

/// The evaluator's own properties of each.
impl Windowed {
    fn keeps_name(self) -> bool {
        matches!(self, Windowed::Over(func) if func.keeps_name())
    }

    fn grows_with_range(self) -> bool {
        match self {
            Windowed::Range(func) => func.grows_with_range(),
            Windowed::Over(func) => func.grows_with_range(),
            Windowed::With(_) => false,
        }
    }
}

/// The number a [`GridFn`] is given.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Parameter {
    None,
    /// A quantile, from 0 to 1: ClickHouse takes it after the value.
    Quantile,
    /// Seconds: ClickHouse takes them after the range.
    Seconds,
}

impl Parameter {
    /// The one test of a function's parameters: `args` as the number the
    /// database is given, or `None` where the evaluator must answer: one
    /// that is not the same at every step, a quantile it warns of, or no
    /// time at all.
    fn read(self, args: &[Box<PlanExpr>]) -> Option<Option<f64>> {
        let number = match args {
            [] => None,
            [arg] => Some(constant_of(arg)?),
            _ => return None,
        };
        match (self, number) {
            (Parameter::None, None) => Some(None),
            (Parameter::Quantile, Some(phi)) => {
                pulsus_promql::eval::functions::valid_quantile(phi).then_some(number)
            }
            (Parameter::Seconds, Some(seconds)) => seconds.is_finite().then_some(number),
            _ => None,
        }
    }
}

/// A [`GridFn`] and the number it is given.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GridCall {
    pub func: &'static GridFn,
    pub parameter: Option<f64>,
}

/// Every range function ClickHouse computes: the one place that says which,
/// and what each needs. `docs/api.md` §3.6 says how far the last six are
/// from the evaluator.
static GRID_FNS: [GridFn; 16] = {
    use pulsus_promql::RangeFn;
    use pulsus_promql::plan::{OverTimeFn, OverTimeParamFn};
    const fn entry(of: Windowed, promql: &'static str, name: &'static str) -> GridFn {
        GridFn {
            of,
            promql,
            name,
            parameter: Parameter::None,
            compares_bits: false,
            close: false,
        }
    }
    const fn close(func: GridFn) -> GridFn {
        GridFn {
            close: true,
            ..func
        }
    }
    [
        entry(Windowed::Over(OverTimeFn::Max), "max_over_time", "Max"),
        entry(Windowed::Over(OverTimeFn::Min), "min_over_time", "Min"),
        entry(Windowed::Over(OverTimeFn::Sum), "sum_over_time", "Sum"),
        entry(
            Windowed::Over(OverTimeFn::Count),
            "count_over_time",
            "Count",
        ),
        entry(Windowed::Over(OverTimeFn::Last), "last_over_time", "Last"),
        entry(
            Windowed::Over(OverTimeFn::Present),
            "present_over_time",
            "Present",
        ),
        GridFn {
            parameter: Parameter::Quantile,
            ..entry(
                Windowed::With(OverTimeParamFn::Quantile),
                "quantile_over_time",
                "Quantile",
            )
        },
        GridFn {
            compares_bits: true,
            ..entry(Windowed::Over(OverTimeFn::Changes), "changes", "Changes")
        },
        entry(Windowed::Over(OverTimeFn::Resets), "resets", "Resets"),
        entry(Windowed::Over(OverTimeFn::Idelta), "idelta", "InstantDelta"),
        close(entry(
            Windowed::Over(OverTimeFn::Avg),
            "avg_over_time",
            "Avg",
        )),
        close(entry(
            Windowed::Over(OverTimeFn::Stddev),
            "stddev_over_time",
            "Stddev",
        )),
        close(entry(
            Windowed::Over(OverTimeFn::Stdvar),
            "stdvar_over_time",
            "Stdvar",
        )),
        close(entry(Windowed::Range(RangeFn::Delta), "delta", "Delta")),
        close(entry(Windowed::Over(OverTimeFn::Deriv), "deriv", "Deriv")),
        close(GridFn {
            parameter: Parameter::Seconds,
            ..entry(
                Windowed::With(OverTimeParamFn::PredictLinear),
                "predict_linear",
                "PredictLinear",
            )
        }),
    ]
};

/// Issue #989 step P8a2: what a leaf gives of each series at a step.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LeafValue {
    /// A plain metric's: its last reading, none after a stale marker.
    LastReading,
    /// A range function's, over its window.
    Window(PushedRangeFn),
}

impl LeafValue {
    /// The range function it is, if it is one.
    pub fn windowed(self) -> Option<PushedRangeFn> {
        match self {
            LeafValue::LastReading => None,
            LeafValue::Window(func) => Some(func),
        }
    }

    /// Whether its last digits can be others than the evaluator's.
    fn close(self) -> bool {
        matches!(self, LeafValue::Window(PushedRangeFn::Grid(call)) if call.func.close)
    }

    /// Whether its leaf applies the aggregate's numbers, to each reading; the
    /// others' rows are given them by the last stage.
    pub fn applies_numbers(self) -> bool {
        self.windowed().is_none()
    }
}

/// Issue #989 step P8a2: what a native histogram among a leaf's readings does
/// to the aggregate over it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnHistogram {
    /// It counts as a reading.
    Counted,
    /// It is passed over, and the answer says so, naming the aggregation, at
    /// a place in the query.
    LeftOut {
        aggregation: &'static str,
        noted_at: usize,
    },
    /// The database has no answer: the selector is read in instead.
    ReadIn,
    /// Neither has the evaluator: the query is refused.
    Refused,
}

/// What a leaf's values are made into.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MadeInto {
    Group(OverGroup),
    /// An argument of `compare()` (issue #873).
    Comparison,
}

impl From<OverGroup> for MadeInto {
    fn from(op: OverGroup) -> Self {
        MadeInto::Group(op)
    }
}

impl OnHistogram {
    /// The one place that says it, for what `value` is made into, with the numbers
    /// `steps` applied, a note about it at `noted_at` in the query. A number
    /// applied first may drop a histogram, scale it or raise an annotation, so
    /// such an aggregate answers over numbers alone, as one over a range
    /// function does. Members kept by their value leave one out, as `min` and
    /// `max` do; one kept by its place would be a member.
    pub fn of(
        value: LeafValue,
        made_into: impl Into<MadeInto>,
        steps: &ScalarSteps,
        noted_at: usize,
    ) -> Self {
        let made_into = made_into.into();
        if value != LeafValue::LastReading || !steps.is_empty() {
            return match made_into {
                MadeInto::Group(_) => OnHistogram::ReadIn,
                MadeInto::Comparison => OnHistogram::Refused,
            };
        }
        let left_out = |aggregation| OnHistogram::LeftOut {
            aggregation,
            noted_at,
        };
        let op = match made_into {
            MadeInto::Group(op) => op,
            MadeInto::Comparison => return left_out("compare"),
        };
        match op {
            OverGroup::Fold(RangeAggOp::Count | RangeAggOp::Group) => OnHistogram::Counted,
            OverGroup::Fold(op @ (RangeAggOp::Min | RangeAggOp::Max)) => left_out(op.name()),
            OverGroup::Pick(Pick {
                by: by @ (PickBy::Largest | PickBy::Smallest),
                ..
            }) => left_out(by.name()),
            OverGroup::Fold(_) | OverGroup::Pick(_) => OnHistogram::ReadIn,
        }
    }

    /// What an aggregate does that met one.
    pub fn on_met(self) -> OnMet {
        match self {
            OnHistogram::LeftOut {
                aggregation,
                noted_at,
            } => OnMet::LeftOut(aggregation, noted_at),
            OnHistogram::Counted | OnHistogram::ReadIn | OnHistogram::Refused => OnMet::Nothing,
        }
    }
}

/// Issue #579 part 4: where a selector's rows come from, decided once in
/// `query_inner` after the range is rounded: `Level` when today's code
/// reads it from a rollup level by that route, `Raw` otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Arm {
    Raw,
    Level(super::rollup::Route),
}

/// One selector an aggregate reads, alone or on a side of a pair: what of it,
/// at which steps, and the numbers applied to each of its values. The one
/// place it is read from the query is `stage.rs`'s `leaf_of`.
#[derive(Debug, Clone, PartialEq)]
pub struct Leaf {
    pub value: LeafValue,
    /// Step P5c: the numbers applied to a series' value before it is
    /// aggregated or matched.
    pub steps: ScalarSteps,
    pub selector: SelectorId,
    /// The selector's one concrete metric name, or `None` for a selector with
    /// none (issue #579 part 2), which a side of a pair is not.
    pub metric_name: Option<String>,
    /// How far back a step's value reads: a range function's window, or the
    /// lookback.
    pub range_ms: i64,
    /// A rounded range's `asked / read` ([`range_scale`]).
    pub scale: Option<f64>,
    /// Its own grid (issue #989 step P7b).
    pub grid: Grid,
    /// Part 4: the selector's arm. Issue #18 part 2a: any level (D5).
    pub arm: Arm,
}

impl Leaf {
    /// Whether its series' metric name is no part of its answer: as its range
    /// function has it, or the numbers applied.
    pub fn drops_name(&self) -> bool {
        let window = self.value.windowed().is_some_and(PushedRangeFn::drops_name);
        window || self.steps.drops_name()
    }

    /// What it reads, as an explain entry says it.
    pub(super) fn told(&self) -> String {
        let range = super::rollup::duration_text(self.range_ms);
        let read = match self.value {
            LeafValue::LastReading => format!("the last reading within {range}"),
            LeafValue::Window(func) => format!("{}[{range}]", func.name()),
        };
        format!("{}{read}", self.steps.told())
    }
}

/// What [`super::stage::Stage::of`] establishes for an aggregate over one
/// selector: a leaf and a fold over it.
#[derive(Debug, Clone, PartialEq)]
pub struct LeafShape {
    pub op: OverGroup,
    pub grouping: Option<Grouping>,
    pub leaf: Leaf,
    /// Where in the query a note about its members points
    /// ([`AggOp::noted_at`]).
    pub noted_at: usize,
}

impl LeafShape {
    pub fn on_histogram(&self) -> OnHistogram {
        let leaf = &self.leaf;
        OnHistogram::of(leaf.value, self.op, &leaf.steps, self.noted_at)
    }

    /// The stages of its statement, as its explain entry begins with them,
    /// the last worked out first: `sum by (i); numbers applied: 1; rate[5m]`.
    pub fn stages(&self) -> String {
        let fold = told_fold(self.op, self.grouping.as_ref());
        format!("{fold}; {}", self.leaf.told())
    }
}

/// An aggregation and its clause, as an explain entry says them.
fn told_fold(op: OverGroup, grouping: Option<&Grouping>) -> String {
    let clause = grouping.map_or_else(String::new, |grouping| {
        let word = if grouping.without { "without" } else { "by" };
        format!(" {word} ({})", grouping.labels.join(", "))
    });
    format!("{}{clause}", op.told())
}

/// Issue #579 part 4: shape C, an aggregation over `R1 op R2`.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinShape {
    pub op: OverGroup,
    pub grouping: Option<Grouping>,
    /// What it reads, in written order, at most [`MOST_INPUTS`].
    pub inputs: Vec<Leaf>,
    /// What is made of them.
    pub result: Combined,
    /// Part 5: `None` for the default matching (S3b); the node's `on`,
    /// `ignoring` and `group_*` otherwise (S3c).
    pub matching: Option<MatchSpec>,
}

/// How many selectors one aggregate reads at most: a bit each in the table
/// of its series.
pub const MOST_INPUTS: usize = 8;

/// Two results made one, and the steps applied to it.
#[derive(Debug, Clone, PartialEq)]
pub struct Combined {
    pub by: Combine,
    pub sides: [Term; 2],
    pub steps: ScalarSteps,
}

/// A side of a [`Combined`]: a selector's value, by its place among
/// [`JoinShape::inputs`], or another result.
#[derive(Debug, Clone, PartialEq)]
pub enum Term {
    Input(usize),
    Result(Box<Combined>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Combine {
    Operator {
        /// As the query has it: what it is called, and whether it takes the
        /// type and the unit from its result.
        named: pulsus_promql::BinOp,
        /// As the statement computes it.
        written: JoinOp,
        bool_modifier: bool,
    },
    Set(pulsus_promql::plan::SetOp),
}

impl Term {
    /// Whether it can have a value of a match, `there` being the inputs, a
    /// bit each, with a series in it.
    fn can(&self, there: u8) -> bool {
        match self {
            Term::Input(at) => there >> at & 1 == 1,
            Term::Result(result) => result.can(there),
        }
    }

    /// The inputs, a bit each, whose series its results can be.
    fn leads(&self) -> u8 {
        match self {
            Term::Input(at) => 1 << at,
            Term::Result(result) => result.leads(),
        }
    }

    fn told(&self) -> String {
        match self {
            Term::Input(at) => (at + 1).to_string(),
            Term::Result(result) => format!("({}{})", result.steps.told(), result.told()),
        }
    }
}

impl Combined {
    /// Tests only: two inputs under `written`, kept while the tests run.
    #[cfg(test)]
    pub(super) fn for_test(
        written: JoinOp,
        bool_modifier: bool,
        steps: ScalarSteps,
    ) -> &'static Self {
        Box::leak(Box::new(Combined {
            by: Combine::Operator {
                named: pulsus_promql::BinOp::Add,
                written,
                bool_modifier,
            },
            sides: [Term::Input(0), Term::Input(1)],
            steps,
        }))
    }

    pub fn can(&self, there: u8) -> bool {
        let (left, right) = (self.sides[0].can(there), self.sides[1].can(there));
        let has = self.by.has();
        (has.left_alone && left) || (has.right_alone && right) || (has.both && left && right)
    }

    /// Where the right side alone gives a result, it is that side's series;
    /// any other is the left's.
    pub fn leads(&self) -> u8 {
        let [left, right] = &self.sides;
        match self.by.has().right_alone {
            true => left.leads() | right.leads(),
            false => left.leads(),
        }
    }

    /// Whether `test` holds of it or of a result inside it.
    pub fn any(&self, test: &impl Fn(&Combine) -> bool) -> bool {
        test(&self.by)
            || self.sides.iter().any(|side| match side {
                Term::Input(_) => false,
                Term::Result(result) => result.any(test),
            })
    }

    /// Whether some input can be missing where a result is.
    pub fn has_sets(&self) -> bool {
        self.any(&|by| matches!(by, Combine::Set(_)))
    }

    fn told(&self) -> String {
        let [left, right] = &self.sides;
        format!("{} {} {}", left.told(), self.by.told(), right.told())
    }
}

/// At which steps of a match there is a result: where only the left side has a
/// value, only the right, or both.
#[derive(Debug, Clone, Copy)]
pub struct Has {
    pub left_alone: bool,
    pub right_alone: bool,
    pub both: bool,
}

impl Combine {
    /// The one owner of what an operator needs: the numbering and the
    /// statement both ask it. A result of a set operator is the left side's
    /// value and series, or the right's where that stands alone.
    pub fn has(&self) -> Has {
        use pulsus_promql::plan::SetOp;
        let (left_alone, right_alone, both) = match self {
            Combine::Operator { .. } | Combine::Set(SetOp::And) => (false, false, true),
            Combine::Set(SetOp::Or) => (true, true, true),
            Combine::Set(SetOp::Unless) => (true, false, false),
        };
        Has {
            left_alone,
            right_alone,
            both,
        }
    }

    pub fn changes_metric_schema(&self) -> bool {
        matches!(self, Combine::Operator { named, .. } if named.changes_metric_schema())
    }

    /// The operator as the query has it.
    pub(super) fn written(&self) -> &'static str {
        use pulsus_promql::plan::SetOp;
        match self {
            Combine::Operator { named, .. } => named.item_type_str(),
            Combine::Set(SetOp::And) => "and",
            Combine::Set(SetOp::Or) => "or",
            Combine::Set(SetOp::Unless) => "unless",
        }
    }

    fn told(&self) -> String {
        let modifier = match self {
            Combine::Operator {
                bool_modifier: true,
                ..
            } => " bool",
            Combine::Operator { .. } | Combine::Set(_) => "",
        };
        format!("{}{modifier}", self.written())
    }
}

/// Step P8c: the one rule for a value whose last digits can be others than
/// the evaluator's. It may be added, scaled and held to a bound, for then only
/// last digits can differ. No function that [`jumps`](ValueFn::jumps) is given
/// one, for a whole unit could; nor, in a node that is `strict`, is it compared
/// or ranked by, for another series could be the answer.
struct Close {
    strict: bool,
}

impl Close {
    /// Whether a value is close once `steps` are applied to it, or `None`
    /// where one of them decides by it.
    fn after(&self, close: bool, steps: &ScalarSteps) -> Option<bool> {
        let decides = |step: &ValueStep| match step {
            ValueStep::Number(step) => self.strict && step.op.is_cmp(),
            ValueStep::Function(func) => func.jumps(),
        };
        (!close || !steps.iter().any(decides)).then_some(close)
    }

    fn result(&self, result: &Combined, inputs: &[bool]) -> Option<bool> {
        let mut close = false;
        for side in &result.sides {
            close |= match side {
                Term::Input(at) => inputs[*at],
                Term::Result(inner) => self.result(inner, inputs)?,
            };
        }
        let compares = matches!(result.by, Combine::Operator { written, .. } if written.is_cmp());
        if close && self.strict && compares {
            return None;
        }
        self.after(close, &result.steps)
    }
}

/// Whether an aggregate over `inputs`, or over the `result` of them, is more
/// than one over a selector or a pair with numbers: a function is applied in
/// it, or it has a third input or a set operator.
pub fn is_general(inputs: &[Leaf], result: Option<&Combined>) -> bool {
    let steps = inputs.iter().map(|leaf| &leaf.steps);
    let mut steps = steps.chain(result.map(|result| &result.steps));
    let longer = result.is_some_and(|result| inputs.len() > 2 || result.has_sets());
    longer || steps.any(ScalarSteps::has_functions)
}

/// Whether the answer of `op` over `inputs`, or over the `result` of them,
/// would turn on a last digit. A number compared with one selector or a pair,
/// a comparison of the two and a pick over either are let be: `docs/api.md`
/// §3.6 says what they do.
pub fn turns_on_last_digits(op: OverGroup, inputs: &[Leaf], result: Option<&Combined>) -> bool {
    let rule = Close {
        strict: is_general(inputs, result),
    };
    let close: Option<Vec<bool>> = inputs
        .iter()
        .map(|leaf| rule.after(leaf.value.close(), &leaf.steps))
        .collect();
    let close = close.and_then(|close| match result {
        Some(result) => rule.result(result, &close),
        None => Some(close[0]),
    });
    let ranks = op.pick().is_some_and(|pick| pick.by != PickBy::First);
    close.is_none_or(|close| close && rule.strict && ranks)
}

impl JoinShape {
    /// Issue #989 step P7b: the node's grid: that of its first input that is
    /// not pinned, or, when all are, of its first.
    pub fn grid(&self) -> Grid {
        let mut grids = self.inputs.iter().map(|input| input.grid);
        let moves = grids.find(|grid| !grid.is_pinned());
        moves.unwrap_or(self.inputs[0].grid)
    }

    /// Whether it is two inputs under one operator, whose matching can be any.
    pub fn is_pair(&self) -> bool {
        self.inputs.len() == 2 && !self.result.has_sets()
    }

    /// Whether its matching is `on` its labels or ignores them; the default
    /// matching ignores none.
    pub fn matched_by(&self) -> (bool, &[String]) {
        let spec = self.matching.as_ref();
        spec.map_or((false, &[]), |spec| (spec.on, &spec.labels))
    }

    /// The place among [`Self::sides`] of the side a result keeps the series
    /// of: the "many" one, the left of a one-to-one match.
    pub fn many_at(&self) -> usize {
        usize::from(self.matching.as_ref().is_some_and(MatchSpec::one_is_left))
    }

    /// The labels `group_left` or `group_right` copies, `None` one to one.
    pub fn copied(&self) -> Option<&[String]> {
        let copied = self.matching.as_ref().and_then(MatchSpec::grouping);
        copied.map(Vec::as_slice)
    }

    /// The metric's name its results have, each side being one metric's.
    pub fn result_name(&self) -> Option<String> {
        let (matched_by, copied) = (self.matched_by(), self.copied());
        let Combine::Operator { named, .. } = self.result.by else {
            return None;
        };
        let name = |at: usize| self.inputs[at].metric_name.as_deref();
        let (many, one) = (name(self.many_at()), name(1 - self.many_at()));
        pulsus_promql::pair_name(named, matched_by, copied, many, one).map(str::to_string)
    }

    /// Whether its results' names are no part of its answer.
    pub fn drops_name(&self) -> bool {
        let bool_modifier = matches!(
            self.result.by,
            Combine::Operator {
                bool_modifier: true,
                ..
            }
        );
        bool_modifier || self.result.steps.drops_name()
    }

    /// The stages of its statement, as its explain entry begins with them,
    /// the last worked out first, then each side.
    pub fn stages(&self) -> String {
        let fold = told_fold(self.op, self.grouping.as_ref());
        let matching = self
            .matching
            .as_ref()
            .map_or_else(String::new, MatchSpec::told);
        let by = match self.is_pair() {
            true => self.result.by.told(),
            false => self.result.told(),
        };
        let inputs: Vec<String> = self.inputs.iter().map(Leaf::told).collect();
        format!(
            "{fold}; {}{by}{matching}; {}",
            self.result.steps.told(),
            inputs.join("; ")
        )
    }
}

/// Issue #579 part 5: a C-match node's matching — `on` or `ignoring`, its
/// labels, and its grouping.
#[derive(Debug, Clone, PartialEq)]
pub struct MatchSpec {
    pub on: bool,
    pub labels: Vec<String>,
    pub group: pulsus_promql::Group,
}

impl MatchSpec {
    /// The match as an explain entry says it.
    fn told(&self) -> String {
        let word = if self.on { "on" } else { "ignoring" };
        let group = match &self.group {
            pulsus_promql::Group::OneToOne => String::new(),
            pulsus_promql::Group::Left(copied) => format!(" group_left ({})", copied.join(", ")),
            pulsus_promql::Group::Right(copied) => format!(" group_right ({})", copied.join(", ")),
        };
        format!(" {word} ({}){group}", self.labels.join(", "))
    }

    /// Issue #989 step P2: the one owner of the node's orientation: under
    /// `group_right` the "one" side is the left operand, as the evaluator
    /// swaps them; otherwise the right.
    pub fn one_is_left(&self) -> bool {
        matches!(self.group, pulsus_promql::Group::Right(_))
    }

    /// Issue #989 step P2: the one owner of which collision a step raises
    /// beside many-to-many: `None` (one-to-one) raises many-to-one, the
    /// `group_*` labels raise the grouping error.
    pub fn grouping(&self) -> Option<&Vec<String>> {
        match &self.group {
            pulsus_promql::Group::OneToOne => None,
            pulsus_promql::Group::Left(copied) | pulsus_promql::Group::Right(copied) => {
                Some(copied)
            }
        }
    }
}

/// The operator of a pushed join (shape C) or of a number inside an
/// aggregate ([`ScalarStep`]). [`JoinOp::of`] is the one owner of which
/// PromQL operators are pushed, and [`JoinOp::sql`] of the SQL each is
/// written as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinOp {
    Add,
    Sub,
    Mul,
    Div,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl JoinOp {
    /// `bin`'s join operator, or the decline for an operator no join
    /// statement computes. Every operator is named: a new one must be
    /// placed here before it compiles.
    #[deny(clippy::wildcard_enum_match_arm)]
    pub fn of(bin: pulsus_promql::BinOp) -> Result<JoinOp, NodeDecline> {
        use pulsus_promql::BinOp;
        match bin {
            BinOp::Add => Ok(JoinOp::Add),
            BinOp::Sub => Ok(JoinOp::Sub),
            BinOp::Mul => Ok(JoinOp::Mul),
            BinOp::Div => Ok(JoinOp::Div),
            BinOp::Eq => Ok(JoinOp::Eq),
            BinOp::Ne => Ok(JoinOp::Ne),
            BinOp::Lt => Ok(JoinOp::Lt),
            BinOp::Le => Ok(JoinOp::Le),
            BinOp::Gt => Ok(JoinOp::Gt),
            BinOp::Ge => Ok(JoinOp::Ge),
            BinOp::Mod | BinOp::Pow | BinOp::Atan2 | BinOp::TrimUpper | BinOp::TrimLower => {
                Err(NodeDecline::Operator)
            }
        }
    }

    /// The operator as the statement writes it.
    pub fn sql(self) -> &'static str {
        match self {
            JoinOp::Add => "+",
            JoinOp::Sub => "-",
            JoinOp::Mul => "*",
            JoinOp::Div => "/",
            JoinOp::Eq => "=",
            JoinOp::Ne => "!=",
            JoinOp::Lt => "<",
            JoinOp::Le => "<=",
            JoinOp::Gt => ">",
            JoinOp::Ge => ">=",
        }
    }

    /// Whether it is a comparison.
    pub fn is_cmp(self) -> bool {
        match self {
            JoinOp::Add | JoinOp::Sub | JoinOp::Mul | JoinOp::Div => false,
            JoinOp::Eq | JoinOp::Ne | JoinOp::Lt | JoinOp::Le | JoinOp::Gt | JoinOp::Ge => true,
        }
    }
}

/// Issue #989 step P5c: one number applied to a value inside an aggregate:
/// `x * 8`, `0.01 < x`, `x > bool 1`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScalarStep {
    pub op: JoinOp,
    pub number: f64,
    /// `number op x`, not `x op number`.
    pub number_on_left: bool,
    pub bool_modifier: bool,
    /// Whether the evaluator drops the series' name for it.
    pub drops_name: bool,
}

/// One thing applied to a value inside an aggregate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueStep {
    Number(ScalarStep),
    /// The evaluator drops the series' name for each.
    Function(ValueFn),
}

/// The functions of one value the database computes to the last bit.
/// [`ValueFn::of`] is the one owner of which they are, and
/// `render::grouped`'s `function_value` of the SQL each is written as.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueFn {
    Abs,
    Ceil,
    Floor,
    Sqrt,
    Sgn,
    Deg,
    Rad,
    /// To the nearest multiple of the number.
    Round(f64),
    /// `clamp_min`.
    AtLeast(f64),
    /// `clamp_max`.
    AtMost(f64),
}

impl ValueFn {
    /// Whether two values that differ in their last digits can give two that
    /// differ by more: `sqrt` gives NaN just under 0.
    fn jumps(self) -> bool {
        match self {
            ValueFn::Ceil | ValueFn::Floor | ValueFn::Round(_) | ValueFn::Sgn | ValueFn::Sqrt => {
                true
            }
            ValueFn::Abs
            | ValueFn::Deg
            | ValueFn::Rad
            | ValueFn::AtLeast(_)
            | ValueFn::AtMost(_) => false,
        }
    }

    /// The steps `func` over a value is, in the order they are applied, or why
    /// the evaluator must answer: a function whose last digits ClickHouse
    /// gives otherwise, a number not known beforehand or not finite, or
    /// `clamp` with its bounds the wrong way round.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn of(func: pulsus_promql::MathFn, args: &[Box<PlanExpr>]) -> Result<Vec<ValueFn>, Cause> {
        use pulsus_promql::MathFn;
        let number = |at: usize| {
            let number = args.get(at).and_then(|arg| constant_of(arg));
            let kept =
                |number: &f64| number.is_finite() && !(*number == 0. && number.is_sign_negative());
            number.filter(kept).ok_or(Cause::FunctionNumbers)
        };
        Ok(vec![match func {
            MathFn::Abs => ValueFn::Abs,
            MathFn::Ceil => ValueFn::Ceil,
            MathFn::Floor => ValueFn::Floor,
            MathFn::Sqrt => ValueFn::Sqrt,
            MathFn::Sgn => ValueFn::Sgn,
            MathFn::Deg => ValueFn::Deg,
            MathFn::Rad => ValueFn::Rad,
            MathFn::Round => ValueFn::Round(number(0)?),
            MathFn::ClampMin => ValueFn::AtLeast(number(0)?),
            MathFn::ClampMax => ValueFn::AtMost(number(0)?),
            MathFn::Clamp => {
                let (least, most) = (number(0)?, number(1)?);
                return (least <= most)
                    .then(|| vec![ValueFn::AtMost(most), ValueFn::AtLeast(least)])
                    .ok_or(Cause::FunctionNumbers);
            }
            MathFn::Exp
            | MathFn::Ln
            | MathFn::Log2
            | MathFn::Log10
            | MathFn::Sin
            | MathFn::Cos
            | MathFn::Tan
            | MathFn::Asin
            | MathFn::Acos
            | MathFn::Atan
            | MathFn::Sinh
            | MathFn::Cosh
            | MathFn::Tanh
            | MathFn::Asinh
            | MathFn::Acosh
            | MathFn::Atanh => return Err(Cause::Function),
        }])
    }

    /// The steps `expr` is over its argument, and the argument, or why it is
    /// none; `None` for what is no such function.
    pub(super) fn over(expr: &PlanExpr) -> Option<Result<(Vec<ValueFn>, &PlanExpr), Cause>> {
        let PlanExpr::MathFn {
            func,
            arg,
            scalar_args,
        } = expr
        else {
            return None;
        };
        let steps = ValueFn::of(*func, scalar_args);
        Some(steps.map(|steps| (steps, &**arg)))
    }

    fn told(self) -> String {
        match self {
            ValueFn::Abs => "abs".to_string(),
            ValueFn::Ceil => "ceil".to_string(),
            ValueFn::Floor => "floor".to_string(),
            ValueFn::Sqrt => "sqrt".to_string(),
            ValueFn::Sgn => "sgn".to_string(),
            ValueFn::Deg => "deg".to_string(),
            ValueFn::Rad => "rad".to_string(),
            ValueFn::Round(number) => format!("round {number}"),
            ValueFn::AtLeast(number) => format!("clamp_min {number}"),
            ValueFn::AtMost(number) => format!("clamp_max {number}"),
        }
    }
}

/// Issue #989 step P5c: the numbers applied to each member's value before it
/// is aggregated, in the order they are applied: `(x / 1024) / 1024`.
/// `render::grouped::stepped` writes them. Most nodes have none, which holds
/// nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct ScalarSteps(Option<Arc<Vec<ValueStep>>>);

impl ScalarSteps {
    pub const NONE: ScalarSteps = ScalarSteps(None);

    pub fn of(steps: Vec<ValueStep>) -> Self {
        ScalarSteps((!steps.is_empty()).then(|| Arc::new(steps)))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub fn iter(&self) -> impl Iterator<Item = &ValueStep> {
        self.0.iter().flat_map(|steps| steps.iter())
    }

    fn has_functions(&self) -> bool {
        self.iter()
            .any(|step| matches!(step, ValueStep::Function(_)))
    }

    /// Whether the evaluator drops the series' name for them.
    pub fn drops_name(&self) -> bool {
        self.iter().any(|step| match step {
            ValueStep::Number(step) => step.drops_name,
            ValueStep::Function(_) => true,
        })
    }

    /// What is applied, the last first and all before what it is applied to,
    /// as an explain entry says it: `sum(abs(m - 1) / 8 / 2)` has `numbers
    /// applied: 2; functions applied: abs; numbers applied: 1; `.
    pub(super) fn told(&self) -> String {
        let steps: Vec<&ValueStep> = self.iter().collect();
        steps
            .chunk_by(|one, next| {
                matches!(one, ValueStep::Number(_)) == matches!(next, ValueStep::Number(_))
            })
            .rev()
            .map(|run| {
                let functions: Vec<String> = run
                    .iter()
                    .rev()
                    .filter_map(|step| match step {
                        ValueStep::Number(_) => None,
                        ValueStep::Function(func) => Some(func.told()),
                    })
                    .collect();
                match functions.is_empty() {
                    true => format!("numbers applied: {}; ", run.len()),
                    false => format!("functions applied: {}; ", functions.join(", ")),
                }
            })
            .collect()
    }
}

/// Issue #989 step P5c: the number `expr` is at every step: a literal, or
/// arithmetic between such numbers, worked out by the evaluator's own
/// function. `time()`, `scalar(…)` and `pi()` are not read as one.
pub(super) fn constant_of(expr: &PlanExpr) -> Option<f64> {
    match expr {
        PlanExpr::Scalar(number) => Some(*number),
        PlanExpr::Binary { op, lhs, rhs, .. } => {
            binop::scalar_scalar(*op, constant_of(lhs)?, constant_of(rhs)?)
        }
        _ => None,
    }
}

/// Issue #579: a node of stages the database answers, and what its rows are
/// read by.
#[derive(Debug, Clone)]
pub struct RangePush {
    pub grid: Grid,
    /// Issue #989 steps P8a and P8b: the series its statement numbers, whose
    /// groups, or for a pick its results, its rows' numbers are of.
    pub series: std::sync::Arc<super::series_table::NodeSeries>,
    /// The output's delayed name drop.
    pub drop_name: bool,
    /// What each count of native histograms its rows tell does.
    pub met: [OnMet; COUNTS],
    /// What a comparison's rows are read by (issue #873).
    pub compared: Option<Box<super::promql_compare::Compared>>,
    /// How many members of a group it keeps, where it does.
    pub kept: Option<f64>,
}

/// How many counts of native histograms a node's rows tell: an aggregate's
/// one, and one for each argument of a comparison.
pub const COUNTS: usize = super::promql_compare::ARGUMENTS;

/// What it does that a node's rows count a native histogram.
#[derive(Debug, Clone, Default)]
pub enum OnMet {
    /// The node is read in, or counts it.
    #[default]
    Nothing,
    /// The note that the aggregation named left it out, and where.
    LeftOut(&'static str, usize),
    /// The query is refused, with this.
    Refused(Box<str>),
}

impl RangePush {
    /// What the query is refused with for the native histograms `counted`.
    pub fn refused(&self, counted: [f64; COUNTS]) -> Option<PromqlError> {
        let mut met = self.met.iter().zip(counted);
        met.find_map(|(on_met, count)| match on_met {
            OnMet::Refused(construct) if count > 0. => Some(PromqlError::Unsupported {
                construct: construct.to_string(),
            }),
            _ => None,
        })
    }

    /// The error of an argument of a comparison, its match wrong at a step the
    /// levels are `built` to: the first step's, and there the first
    /// argument's.
    pub fn wrong_match(&self, rows: &RangeRows, built: Option<i64>) -> Option<PromqlError> {
        let compared = self.compared.as_ref()?;
        let steps = rows.wrong_matches.iter().enumerate();
        let first = steps.filter_map(|(argument, step)| Some(((*step)?, argument)));
        let (step, argument) = first.min()?;
        let at_ms = self.grid.point(step).start_ms;
        // One at a fixed time is the error of the first step.
        let asked_ms = self.grid.step_time(at_ms).unwrap_or(compared.asked_ms.0);
        let answered = built.is_none_or(|built| at_ms <= built);
        answered.then(|| compared.wrong_match(argument, asked_ms, self.grid.step_ms))
    }
}

/// D4: `by (__name__)`: the one test of whether a group has its series'
/// metric name, which a range function's leaf cannot tell apart.
pub(super) fn by_name(grouping: Option<&Grouping>) -> bool {
    grouping.is_some_and(Grouping::keeps_name)
}

/// Issue #989 step P7a: a range function's call in the plan.
pub(super) struct RangeCall<'e> {
    of: Windowed,
    args: &'e [Box<PlanExpr>],
    source: &'e pulsus_promql::plan::RangeSource,
}

impl<'e> RangeCall<'e> {
    /// The one reader of a range function, or `None` for any other
    /// expression.
    pub(super) fn of(expr: &'e PlanExpr) -> Option<Self> {
        let (of, args, source): (_, &[Box<PlanExpr>], _) = match expr {
            PlanExpr::RangeFn { func, source, .. } => (Windowed::Range(*func), &[], source),
            PlanExpr::OverTime { func, source, .. } => (Windowed::Over(*func), &[], source),
            PlanExpr::OverTimeParam {
                func, source, args, ..
            } => (Windowed::With(*func), args, source),
            _ => return None,
        };
        Some(RangeCall { of, args, source })
    }

    /// The function as the database computes it, or why it does not, and what
    /// it is over.
    pub(super) fn parts(
        self,
    ) -> (
        Result<PushedRangeFn, Cause>,
        &'e pulsus_promql::plan::RangeSource,
    ) {
        let counter = [
            PushedRangeFn::Rate,
            PushedRangeFn::Irate,
            PushedRangeFn::Increase,
        ]
        .into_iter()
        .find(|func| func.windowed() == self.of);
        let grid = || {
            let func = GRID_FNS.iter().find(|func| func.of == self.of);
            let func = func.ok_or(Cause::RangeFunction)?;
            let parameter = func.parameter.read(self.args);
            let parameter = parameter.ok_or(Cause::RangeFunctionNumber)?;
            Ok(PushedRangeFn::Grid(GridCall { func, parameter }))
        };
        (counter.map_or_else(grid, Ok), self.source)
    }
}
/// A rounded range's factor, `asked / read`: the evaluator's own
/// ([`pulsus_promql::SelectorSpec::written_scale`]), for a function whose
/// value grows with its range. `None` for every other function and an
/// unrounded range.
pub fn range_scale(func: PushedRangeFn, sel: &pulsus_promql::SelectorSpec) -> Option<f64> {
    sel.range_ms
        .filter(|_| func.windowed().grows_with_range())
        .and_then(|read_ms| sel.written_scale(read_ms))
}

/// Issue #989 step P8a: a row of an aggregate's statement, by what it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunsClass {
    /// Number 0's: counts, built times and the steps a match is wrong at.
    Facts,
    /// A number's runs.
    Runs,
}

/// A row's class, for its charge and for [`RangeRows::push_runs_as`].
pub fn runs_class(row: &super::grouped_rows::RunsRow) -> RunsClass {
    match row.sn {
        0 => RunsClass::Facts,
        _ => RunsClass::Runs,
    }
}

/// The rows of a statement written from stages (issue #989 step P8a), read as
/// they arrive: each number's runs, and number 0's facts.
#[derive(Debug, Default)]
pub struct RangeRows {
    histograms: [f64; COUNTS],
    hist_n: f64,
    /// Whether an answered step has a value no share can be taken of.
    undivided: bool,
    /// Issue #989 step P8b: the first step, in grid order, at which a match
    /// is wrong.
    first_bad: Option<u32>,
    /// The same of each argument of a comparison.
    wrong_matches: [Option<u32>; COUNTS],
    /// P3-cut: the least point its levels are built to.
    built: Option<i64>,
    /// The runs, and each number's place among them.
    spans: Vec<pulsus_promql::Span>,
    places: Vec<(u32, std::ops::Range<u32>)>,
}

impl RangeRows {
    /// Takes one number's runs, or the facts, of a node of `points` steps.
    pub fn push_runs_as(
        &mut self,
        row: super::grouped_rows::RunsRow,
        class: RunsClass,
        points: u32,
    ) {
        use super::render::stages::{
            NODE_HISTOGRAMS, SCOPE_HISTOGRAMS, SECOND_HISTOGRAMS, UNDIVIDED, WRONG_MATCHES,
        };
        match class {
            RunsClass::Facts => {
                for (gi, value) in row.points {
                    if gi < points {
                        self.first_bad = Some(self.first_bad.map_or(gi, |bad| bad.min(gi)));
                    } else if gi == points {
                        self.built = Some(self.built.map_or(value as i64, |b| b.min(value as i64)));
                    } else if gi == points + NODE_HISTOGRAMS {
                        self.histograms[0] += value;
                    } else if gi == points + SECOND_HISTOGRAMS {
                        self.histograms[1] += value;
                    } else if gi == points + UNDIVIDED {
                        self.undivided = true;
                    } else if gi == points + SCOPE_HISTOGRAMS {
                        self.hist_n += value;
                    } else if let Some(wrong) = gi
                        .checked_sub(points + WRONG_MATCHES)
                        .and_then(|argument| self.wrong_matches.get_mut(argument as usize))
                    {
                        *wrong = Some(value as u32);
                    }
                }
            }
            RunsClass::Runs => {
                let first = self.spans.len() as u32;
                self.spans.extend(row.runs());
                self.places.push((row.sn, first..self.spans.len() as u32));
            }
        }
    }

    /// How many histogram samples the node's own series have (F6), for a
    /// comparison those of each argument.
    pub fn histograms(&self) -> [f64; COUNTS] {
        self.histograms
    }

    /// `hist_n`'s count (issue #810, D9).
    pub fn hist_n(&self) -> f64 {
        self.hist_n
    }

    /// P3-cut: the least point its levels are built to, if a scan said one.
    pub fn built(&self) -> Option<i64> {
        self.built
    }

    /// The first grid index at which a match is wrong (F12).
    pub fn first_bad(&self) -> Option<u32> {
        self.first_bad
    }
}

/// P3-cut: the built point a level statement that ran reports: its
/// carrier's point, else `lo`, because its scan saw no run row.
pub fn observed(carrier: Option<i64>, lo: i64) -> i64 {
    carrier.unwrap_or(lo)
}

/// P3-cut: the leaves of a node that tell the point their level is built to,
/// and the point taken where one tells none: its scan saw no run, so nothing
/// after its window's start is known to be built. Worked out once for a node,
/// for its statement, which takes the point where some leaf tells none, and
/// for the reader, which takes it where none does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuiltLeaves {
    pub count: usize,
    /// The least start of their windows, in the node's data time.
    pub least_start_ms: i64,
}

impl BuiltLeaves {
    /// `starts`: each such leaf's window start, in the node's data time.
    /// `None` where no leaf tells its point.
    pub fn of(starts: impl Iterator<Item = i64>) -> Option<Self> {
        starts.fold(None, |met: Option<Self>, start_ms| {
            let (count, least) = met.map_or((0, start_ms), |met| (met.count, met.least_start_ms));
            Some(BuiltLeaves {
                count: count + 1,
                least_start_ms: least.min(start_ms),
            })
        })
    }

    /// `leaves` and, if it tells its point, one more, its window's start
    /// `told_ms`.
    pub fn with(leaves: Option<Self>, told_ms: Option<i64>) -> Option<Self> {
        let one = BuiltLeaves::of(told_ms.into_iter());
        let (Some(met), Some(more)) = (leaves, one) else {
            return leaves.or(one);
        };
        Some(BuiltLeaves {
            count: met.count + more.count,
            least_start_ms: met.least_start_ms.min(more.least_start_ms),
        })
    }

    /// The point the node is answered to, of what its statement `told`.
    pub fn observed(self, told: Option<i64>) -> i64 {
        observed(told, self.least_start_ms)
    }
}

/// `items`, and none more once the request is cancelled.
fn until_cancelled<T>(items: Vec<T>, cancel: &CancelToken) -> impl Iterator<Item = T> {
    let items = items.into_iter();
    items.take_while(|_| !cancel.is_cancelled())
}

/// The node's answer from its rows, its groups in label order and a pick's
/// results in series order: their numbers' order, but where two parts of a
/// number make a group ([`NodeSeries`]). A request cancelled meanwhile has none: it is asked before each group is
/// named.
///
/// [`NodeSeries`]: super::series_table::NodeSeries
pub fn range_rows_node(
    push: &RangePush,
    rows: RangeRows,
    cancel: &CancelToken,
) -> Result<PushedNode, PromqlError> {
    let mut annotations = Annotations::new();
    for (on_met, counted) in push.met.iter().zip(rows.histograms) {
        if let (OnMet::LeftOut(aggregation, at), true) = (on_met, counted > 0.) {
            use pulsus_promql::annotations::messages::histogram_ignored_in_aggregation_info;
            annotations.info_at(*at, histogram_ignored_in_aggregation_info(aggregation));
        }
    }
    let shares_at = push.compared.as_ref().map(|compared| compared.shares_at);
    if let Some(at) = shares_at.filter(|_| rows.undivided) {
        use pulsus_promql::annotations::messages::compare_needs_finite_values_info;
        annotations.info_at(at, compare_needs_finite_values_info());
    }
    let RangeRows {
        mut spans,
        mut places,
        ..
    } = rows;
    if !push.series.as_sent() {
        places.sort_unstable_by_key(|(number, _)| *number);
    }
    spans.shrink_to_fit();
    let groups = until_cancelled(places, cancel).map(|(number, place)| {
        let (labels, name) = push.series.told(number);
        (labels, name, push.drop_name, place)
    });
    let answer = if push.series.in_order() {
        pulsus_promql::SpanSeries::of_runs(push.grid.points, spans, groups)
    } else {
        let mut groups: Vec<_> = groups.collect();
        // A pair's groups have no name.
        groups.sort_by(|(one, ..), (other, ..)| group_order(one.cmp(other), || Ordering::Equal));
        pulsus_promql::SpanSeries::of_runs(push.grid.points, spans, groups.into_iter())
    };
    if cancel.is_cancelled() {
        return Err(PromqlError::Cancelled);
    }
    let (start_ms, step_ms) = push.grid.answered();
    Ok(PushedNode {
        start_ms,
        step_ms,
        answer: pulsus_promql::NodeAnswer::Spans(Box::new(answer.keeping(push.kept))),
        annotations,
    })
}

impl RangeAggOp {
    /// Its name in PromQL.
    fn name(self) -> &'static str {
        match self {
            RangeAggOp::Sum => "sum",
            RangeAggOp::Avg => "avg",
            RangeAggOp::Count => "count",
            RangeAggOp::Min => "min",
            RangeAggOp::Max => "max",
            RangeAggOp::Group => "group",
            RangeAggOp::Stddev => "stddev",
            RangeAggOp::Stdvar => "stdvar",
            RangeAggOp::Quantile(_) => "quantile",
        }
    }
}

impl PushedRangeFn {
    /// Its name in PromQL, and the number it is given, if one:
    /// `quantile_over_time(0.9)`.
    pub(super) fn name(self) -> String {
        match self {
            PushedRangeFn::Rate => "rate".to_string(),
            PushedRangeFn::Irate => "irate".to_string(),
            PushedRangeFn::Increase => "increase".to_string(),
            PushedRangeFn::Grid(GridCall { func, parameter }) => match parameter {
                None => func.promql.to_string(),
                Some(number) => format!("{}({number})", func.promql),
            },
        }
    }

    /// The PromQL function it is: the one place that pairs the two.
    fn windowed(self) -> Windowed {
        use pulsus_promql::RangeFn;
        match self {
            PushedRangeFn::Rate => Windowed::Range(RangeFn::Rate),
            PushedRangeFn::Irate => Windowed::Range(RangeFn::Irate),
            PushedRangeFn::Increase => Windowed::Range(RangeFn::Increase),
            PushedRangeFn::Grid(call) => call.func.of,
        }
    }

    /// Whether ClickHouse computes it with a function of its own, which its
    /// statement must ask leave for.
    pub fn is_grid(self) -> bool {
        matches!(self, PushedRangeFn::Grid(_))
    }

    /// The function as it answers over `grid`. `predict_linear`'s seconds
    /// run from the step asked, and ClickHouse's from its window's end, so an
    /// `offset` is added to them. `None` where that is no one number: a
    /// window pinned by `@` is another distance from each step.
    pub(super) fn on(self, grid: Grid) -> Option<Self> {
        let PushedRangeFn::Grid(call) = self else {
            return Some(self);
        };
        let (Parameter::Seconds, Some(seconds)) = (call.func.parameter, call.parameter) else {
            return Some(self);
        };
        let later_ms = grid.later_ms?;
        Some(PushedRangeFn::Grid(GridCall {
            parameter: Some(seconds + later_ms as f64 / 1000.),
            ..call
        }))
    }

    /// Whether the evaluator drops the series' name for it.
    pub fn drops_name(self) -> bool {
        !self.windowed().keeps_name()
    }
}

/// Issue #989 step P7b: how much later than its window's end an answer over
/// `sel` stands; `None` under an `@`, whose window no step moves.
pub(super) fn later_ms(sel: &pulsus_promql::SelectorSpec) -> Option<i64> {
    sel.steps_move_it().then_some(sel.offset_ms)
}

/// Issue #989 step P8d: whether `sel` reads one window for the whole answer
/// of a request of `step_ms`: an instant query's, or an `@`'s. Read at a
/// level, such a window ends where the level is built, if that is earlier
/// ([`WindowEnd`]); one that moves with the steps ends at its step, and a
/// step past the built point has no value. The one place that is decided.
pub(super) fn one_window(sel: &pulsus_promql::SelectorSpec, step_ms: i64) -> bool {
    sel.data_step(step_ms) == 0
}

/// Issue #989 step P8d: where the one window of a read at a level ends, asked
/// for at the data time `asked_ms`: there, or where the level is built. The
/// one rule for a statement (`render::grouped::window_end`) and for the
/// reader ([`WindowEnd::at`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowEnd {
    pub asked_ms: i64,
}

impl WindowEnd {
    /// Which of the two times it is: by the database's function and by the
    /// reader's.
    pub const EARLIER: (&'static str, fn(i64, i64) -> i64) = ("least", i64::min);

    /// Its end, the level built to `built_ms`.
    pub fn at(self, built_ms: i64) -> i64 {
        Self::EARLIER.1(self.asked_ms, built_ms)
    }
}

/// Issue #989 step P7b: the request as `sel` reads it, in data time, and
/// how much later its answers stand ([`Grid::later_ms`]): its window's end
/// at a step is the step, or its `@` time, less its offset, as the
/// evaluator's. The one place a shift is read. `None` when a time overflows.
fn shifted(
    sel: &pulsus_promql::SelectorSpec,
    params: &PlanParams,
) -> Option<(PlanParams, Option<i64>)> {
    let start_ms = i64::try_from(sel.data_time(params.start_ms)).ok()?;
    let end_ms = i64::try_from(sel.data_time(params.end_ms)).ok()?;
    let request = PlanParams {
        start_ms,
        end_ms,
        step_ms: sel.data_step(params.step_ms),
        ..*params
    };
    // An instant query has the one step.
    let later = match params.step_ms {
        0 => Some(params.start_ms.checked_sub(start_ms)?),
        _ => later_ms(sel),
    };
    Some((request, later))
}

/// The grid of a selector's windows, `range_ms` long, a range function's range
/// or the lookback; `None` when the arithmetic the DATABASE evaluates would
/// overflow: a reading covers steps up to `range_ms` after it.
///
/// **The guard is the database's own expression, not a proxy for it.**
/// Measured on 26.3: `toInt64(i64::MAX) + 300000` wraps to
/// `-9223372036854475809`, silently. A request the API admits —
/// `start = 999999999699999`, `end = 9223372036854475806`,
/// `step = 1000000000000000`, lookback `300000` — is 9,222 step
/// intervals, under the grid-resolution cap, and both of the obvious
/// proxies fit exactly at `i64::MAX`:
///
/// ```text
/// end + lookback + 1                     = 9223372036854775807   fits
/// (end - start) + step                   = 9223372036854775807   fits
/// (end + lookback) - start + step - 1    = 9223372036855075806   WRAPS
/// ```
///
/// So the check below is the numerator the statement evaluates, in the
/// same association order, plus the `leadInFrame` default.
pub(super) fn grid_of(
    sel: &pulsus_promql::SelectorSpec,
    params: &PlanParams,
    range_ms: i64,
) -> Option<Grid> {
    let (request, later_ms) = shifted(sel, params)?;
    let grid = data_grid(&request, range_ms)?;
    Some(Grid {
        later_ms,
        one_window: one_window(sel, params.step_ms),
        ..grid
    })
}

/// The grid of `params`' own times ([`grid_of`]'s guard).
fn data_grid(params: &PlanParams, range_ms: i64) -> Option<Grid> {
    // `step_ms == 0` stays the request's instant test.
    let (end_ms, eval_step) = (params.end_ms, params.step_ms);
    if params.step_ms < 0 || end_ms < params.start_ms {
        return None;
    }
    let (step_ms, points) = if params.step_ms == 0 {
        (1i64, 1u32)
    } else {
        let intervals = end_ms
            .checked_sub(params.start_ms)?
            .checked_div(eval_step)?;
        (eval_step, u32::try_from(intervals.checked_add(1)?).ok()?)
    };
    // `intDiv(cover_end - grid_start + grid_step - 1, grid_step)` at
    // `cover_end`'s maximum, which is `end + range`.
    end_ms
        .checked_add(range_ms)?
        .checked_sub(params.start_ms)?
        .checked_add(step_ms)?
        .checked_sub(1)?;
    // `leadInFrame(ts, 1, toInt64(<upper>) + range + 1)`.
    end_ms.checked_add(range_ms)?.checked_add(1)?;
    // The window's lower bound.
    params.start_ms.checked_sub(range_ms)?;
    Some(Grid {
        start_ms: params.start_ms,
        step_ms,
        points,
        later_ms: Some(0),
        one_window: false,
    })
}

/// A group's number must fit the statement's `UInt32` column.
///
/// There is **no runtime guard** on the cast, and there does not need to
/// be one while the configuration ceiling holds: a selector cannot
/// resolve more series than `PULSUS_CACHE_MAX_SERIES` admits, and config
/// load refuses a value above this ceiling. Raising the ceiling past the
/// cast boundary fails the BUILD rather than a test — when this fires,
/// compilation stops and nothing in the test list could report it.
const _: () = assert!(
    pulsus_config::CACHE_MAX_SERIES_CEILING <= u32::MAX as u64,
    "a group's number no longer fits u32: the statement's column must widen"
);

#[cfg(test)]
impl LeafShape {
    /// `sum <grouping>` over a plain metric `name`, at one step.
    pub(super) fn for_test(grouping: Option<&Grouping>, name: Option<&str>) -> Self {
        LeafShape {
            op: OverGroup::Fold(RangeAggOp::Sum),
            grouping: grouping.cloned(),
            leaf: Leaf {
                value: LeafValue::LastReading,
                steps: ScalarSteps::NONE,
                selector: 0,
                metric_name: name.map(str::to_string),
                range_ms: 300_000,
                scale: None,
                grid: Grid {
                    start_ms: 0,
                    step_ms: 1,
                    points: 1,
                    later_ms: Some(0),
                    one_window: true,
                },
                arm: Arm::Raw,
            },
            noted_at: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::grouped_rows::RunsRow;
    use super::super::stage::*;
    use super::*;
    use pulsus_promql::QueryPlan;

    /// Why a verdict reads its aggregate in.
    fn refused(verdict: &Verdict) -> Option<NodeDecline> {
        verdict.as_ref().err().map(|refused| refused.why)
    }

    /// The nodes the database works out, whatever the arms: raw.
    fn pushed_nodes(plan: &QueryPlan, params: &PlanParams, push: bool) -> Vec<PushShape> {
        node_verdicts(plan, params, push, &HashMap::new())
            .into_iter()
            .filter_map(Result::ok)
            .collect()
    }

    use pulsus_promql::{DEFAULT_LOOKBACK_MS, InstantSample, Labels, parse};
    use std::collections::HashMap;

    fn params(start_ms: i64, end_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            start_ms,
            end_ms,
            step_ms,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            experimental_functions: true,
        }
    }

    fn range_params() -> PlanParams {
        params(1_782_907_200_000, 1_782_910_800_000, 15_000)
    }

    /// The plan's one node over a plain selector, or `None` when it has none
    /// or more than one.
    fn shape(query: &str, plan_params: PlanParams, on: bool) -> Option<LeafShape> {
        let plan = pulsus_promql::plan(&parse(query).expect("parse"), plan_params).expect("plan");
        let mut plain: Vec<LeafShape> = pushed_nodes(&plan, &plan_params, on)
            .into_iter()
            .filter_map(|node| match node.kind {
                Stage::Fold(shape) if shape.leaf.value == LeafValue::LastReading => Some(shape),
                Stage::Fold(_) | Stage::Join(_) | Stage::Compare(_) => None,
            })
            .collect();
        (plain.len() == 1).then(|| plain.remove(0))
    }

    /// The one node of `offered`, an aggregate over one selector.
    #[track_caller]
    fn the_fold(mut offered: Vec<PushShape>, query: &str) -> LeafShape {
        assert_eq!(offered.len(), 1, "{query}: {offered:?}");
        match offered.remove(0).kind {
            Stage::Fold(shape) => shape,
            other => panic!("{query}: {other:?}"),
        }
    }

    /// **T-P8a-7: facts go to their places and runs to their numbers.** The
    /// least built time of the rows, each count apart, and no fact among the
    /// runs.
    #[test]
    fn t_p8a_7_facts_and_runs_are_told_apart() {
        let mut read = RangeRows::default();
        for (sn, points) in [
            (0, vec![(3, 120.), (4, 2.)]),
            (2, vec![(0, 5.), (1, 5.), (2, 6.)]),
            (0, vec![(3, 100.), (5, 7.)]),
            (1, vec![(1, 9.)]),
            (0, vec![(6, 2.), (7, 4.)]),
        ] {
            let row = RunsRow { sn, points };
            let class = runs_class(&row);
            read.push_runs_as(row, class, 3);
        }
        assert_eq!(read.built, Some(100));
        assert_eq!((read.histograms, read.hist_n), ([2., 4.], 7.));
        assert!(read.undivided);
        assert_eq!(read.places, [(2, 0..2), (1, 2..3)]);
        let spans: Vec<_> = read
            .spans
            .iter()
            .map(|run| (run.start, run.end, run.value))
            .collect();
        assert_eq!(spans, [(0, 1, 5.), (2, 2, 6.), (1, 1, 9.)]);
    }

    #[test]
    fn the_four_aggregations_over_a_plain_instant_selector_are_eligible() {
        for (query, op) in [
            ("max by (status) (m)", RangeAggOp::Max),
            ("min without (instance) (m)", RangeAggOp::Min),
            ("count(m)", RangeAggOp::Count),
            ("group by (status) (m)", RangeAggOp::Group),
        ] {
            let pushed =
                shape(query, range_params(), true).unwrap_or_else(|| panic!("{query} declined"));
            assert_eq!(pushed.op, OverGroup::Fold(op), "{query}");
            assert_eq!(pushed.leaf.metric_name.as_deref(), Some("m"), "{query}");
        }
    }

    /// The flag is read in `node_verdicts` and nowhere else, so turning it off
    /// makes every eligible query take today's route.
    #[test]
    fn the_flag_off_declines_every_query() {
        for query in [
            "max by (status) (m)",
            "min without (instance) (m)",
            "count(m)",
            "group by (status) (m)",
        ] {
            assert!(shape(query, range_params(), false).is_none(), "{query}");
        }
    }

    #[test]
    fn everything_out_of_scope_declines() {
        for query in [
            // not one the database computes
            "limit_ratio(0.5, m)",
            "quantile(2, m)",
            "count_values(\"v\", m)",
            // the child is not the selector
            "max by (status) (rate(m[5m]))",
            "max by (status) (max_over_time(m[5m]))",
            "max by (status) (exp(m))",
            "max by (status) (exp(m) * 2)",
            // the selector is not plain
            "max_over_time(max by (status) (m)[5m:1m])",
            // a concrete name with another `__name__` matcher (issue #579
            // part 2 pushes a selector with no concrete name)
            "max by (status) ({__name__=\"m\", __name__!~\"x\"})",
            // not an aggregate at all
            "m",
            "max_over_time(m[5m])",
        ] {
            assert!(
                shape(query, range_params(), true).is_none(),
                "{query} was eligible"
            );
        }
    }

    /// What a native histogram does to the aggregate `query`.
    fn on_histogram(query: &str) -> OnHistogram {
        over_one(query).on_histogram()
    }

    /// `rows` as the answer of `shape` over one series on `grid`.
    fn runs_node(shape: &LeafShape, grid: Grid, rows: Vec<RunsRow>) -> PushedNode {
        runs_answer(shape, grid, rows, &CancelToken::never()).expect("a node")
    }

    /// The same, for a request that `cancel` can end.
    fn runs_answer(
        shape: &LeafShape,
        grid: Grid,
        rows: Vec<RunsRow>,
        cancel: &CancelToken,
    ) -> Result<PushedNode, PromqlError> {
        let mut numbering = super::super::series_table::Numbering::new(shape, 1);
        numbering.meet(
            "m",
            pulsus_model::Fingerprint::from_raw(1),
            [("g", "0")].into_iter(),
        );
        let push = RangePush {
            grid,
            series: super::super::series_table::NodeSeries::One(numbering.finish()).into(),
            drop_name: shape.leaf.drops_name(),
            met: [shape.on_histogram().on_met(), OnMet::Nothing],
            compared: None,
            kept: None,
        };
        let mut read = RangeRows::default();
        for row in rows {
            let class = runs_class(&row);
            read.push_runs_as(row, class, grid.points);
        }
        range_rows_node(&push, read, cancel)
    }

    /// The answer of the aggregate `query`, over one series of the group `0`,
    /// from the points `sent`, on its own grid.
    fn answered(
        query: &str,
        sent: Vec<(u32, Vec<(u32, f64)>)>,
        cancel: &CancelToken,
    ) -> Result<PushedNode, PromqlError> {
        let shape = over_one(query);
        let rows = sent.into_iter().map(|(sn, points)| RunsRow { sn, points });
        runs_answer(&shape, shape.leaf.grid, rows.collect(), cancel)
    }

    /// **T-P8a2-8**: a cancelled request ends before its groups are named, or
    /// between two of them.
    #[test]
    fn t_p8a2_8_a_cancelled_request_names_no_group() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let ask =
            |cancel: &CancelToken| answered("max by (g) (m)", vec![(1, vec![(0, 2.5)])], cancel);
        let node = ask(&CancelToken::never()).expect("a node");
        assert_eq!(node.vectors()[0][0].v, 2.5);
        let left = std::sync::Arc::new(AtomicBool::new(true));
        assert!(matches!(
            ask(&CancelToken::new(left.clone())),
            Err(PromqlError::Cancelled)
        ));
        left.store(false, Ordering::Relaxed);
        let cancel = CancelToken::new(left.clone());
        let named: Vec<u32> = until_cancelled(vec![1, 2, 3], &cancel)
            .inspect(|number| left.store(*number == 2, Ordering::Relaxed))
            .collect();
        assert_eq!(named, [1, 2]);
    }

    /// **T-P8a2-6**: what a native histogram does to an aggregate is said in
    /// one place, and the answer over a number and a histogram, its notes
    /// with it, is the evaluator's; an aggregate it says nothing for is read
    /// in, as one with a number applied or over a range function is.
    #[test]
    fn t_p8a2_6_a_histogram_does_what_the_evaluator_does() {
        // `m` stands at 12 in `max by (g) (m)`.
        let left_out = |aggregation| OnHistogram::LeftOut {
            aggregation,
            noted_at: 12,
        };
        for (op, agg_op, said) in [
            ("max", AggOp::Max, left_out("max")),
            ("min", AggOp::Min, left_out("min")),
            ("count", AggOp::Count, OnHistogram::Counted),
            ("group", AggOp::Group, OnHistogram::Counted),
        ] {
            let query = format!("{op} by (g) (m)");
            assert_eq!(on_histogram(&query), said, "{query}");
            for read_in in [format!("{op}(m * 2)"), format!("{op}(rate(m[5m]))")] {
                assert_eq!(on_histogram(&read_in), OnHistogram::ReadIn, "{read_in}");
            }
            let shape = over_one(&query);
            let sample = |histogram: Option<pulsus_model::FloatHistogram>| InstantSample {
                labels: Labels::new([("g".to_string(), "0".to_string())]),
                metric_name: Some("m".to_string()),
                drop_name: false,
                t_ms: shape.leaf.grid.start_ms,
                v: if histogram.is_some() { 0.0 } else { 42.0 },
                h: histogram.map(Box::new),
            };
            let mut want = Annotations::new();
            let reference = pulsus_promql::eval::aggregation::aggregate(
                agg_op,
                &[sample(None), sample(Some(one_histogram()))],
                shape.grouping.as_ref(),
                None,
                pulsus_promql::eval::aggregation::AggPos {
                    expr_pos: shape.noted_at,
                    param_pos: 0,
                    self_pos: 0,
                },
                &mut want,
            )
            .expect("aggregate");
            // What the database sends: the value at the step, and, where a
            // histogram is left out, that one was.
            let mut sent = vec![(1, vec![(0, reference[0].v)])];
            let left_out = said != OnHistogram::Counted;
            if left_out {
                let told = shape.leaf.grid.points + super::super::render::stages::NODE_HISTOGRAMS;
                sent.push((0, vec![(told, 1.)]));
            }
            let node = answered(&query, sent, &CancelToken::never()).expect("a node");
            assert_eq!(node.vectors()[0], reference, "{query}");
            assert_eq!(node.annotations.base_messages(), want.base_messages());
            assert_eq!(want.base_messages().1.len(), usize::from(left_out));
        }
        for op in ["sum", "avg", "stddev", "stdvar"] {
            assert_eq!(
                on_histogram(&format!("{op}(m)")),
                OnHistogram::ReadIn,
                "{op}"
            );
        }
        assert_eq!(on_histogram("quantile(0.9, m)"), OnHistogram::ReadIn);
    }

    /// **T-P8a2-6**, step P6b: members kept by their value leave a histogram
    /// out; one kept by its place would be a member, so the evaluator answers.
    /// The note, and the place it points at in the query, are the
    /// evaluator's: the whole aggregate for `topk` and `bottomk`, its operand
    /// for `max` beside them.
    #[test]
    fn t_p8a2_6_a_pick_does_what_the_evaluator_does_with_a_histogram() {
        for (op, agg_op, keep) in [
            ("topk", AggOp::Topk, Some(3.)),
            ("bottomk", AggOp::Bottomk, Some(3.)),
            ("limitk", AggOp::LimitK, Some(3.)),
            ("max", AggOp::Max, None),
        ] {
            let query = match keep {
                Some(keep) => format!("1 + {op}({keep}, m)"),
                None => format!("1 + {op}(m)"),
            };
            let place = |text: &str| query.find(text).expect("in the query");
            let mut want = Annotations::new();
            pulsus_promql::eval::aggregation::aggregate(
                agg_op,
                &[InstantSample {
                    labels: Labels::default(),
                    metric_name: Some("m".to_string()),
                    drop_name: false,
                    t_ms: 1_000,
                    v: 0.,
                    h: Some(Box::new(one_histogram())),
                }],
                None,
                keep,
                pulsus_promql::eval::aggregation::AggPos {
                    expr_pos: place("m)"),
                    param_pos: 0,
                    self_pos: place(op),
                },
                &mut want,
            )
            .expect("aggregate");
            let mut got = Annotations::new();
            if let OnMet::LeftOut(aggregation, at) = on_histogram(&query).on_met() {
                use pulsus_promql::annotations::messages::histogram_ignored_in_aggregation_info;
                got.info_at(at, histogram_ignored_in_aggregation_info(aggregation));
            }
            let told = |notes: &Annotations| notes.as_strings(&query, 0, 0);
            assert_eq!(told(&got), told(&want), "{query}");
            assert_eq!(told(&want).1.len(), usize::from(op != "limitk"), "{query}");
        }
        for op in ["topk", "bottomk", "limitk"] {
            for read_in in [format!("{op}(3, m * 2)"), format!("{op}(3, rate(m[5m]))")] {
                assert_eq!(on_histogram(&read_in), OnHistogram::ReadIn, "{read_in}");
            }
        }
    }

    /// **T-P5a-1**: `sum` and `avg` over a plain selector are offered with
    /// their op, over a range and at an instant.
    #[test]
    fn t_p5a_1_a_sum_and_an_average_over_a_selector_are_offered() {
        for (query, op) in [
            ("sum by (status) (m)", RangeAggOp::Sum),
            ("sum(m)", RangeAggOp::Sum),
            ("avg without (instance) (m)", RangeAggOp::Avg),
            ("avg(m)", RangeAggOp::Avg),
        ] {
            for query_params in [range_params(), params(1_000, 1_000, 0)] {
                let offered = shape(query, query_params, true)
                    .unwrap_or_else(|| panic!("{query} was declined"));
                assert_eq!(offered.op, OverGroup::Fold(op), "{query}");
            }
        }
        // Not a plain selector: declined for that, as `max` is.
        assert_declines(
            &[
                "histogram_count(sum(m))",
                "sum({__name__=\"m\", __name__!~\"x\"})",
            ],
            NodeDecline::Selector,
        );
    }

    /// The steps a node was offered with, as `op number`, `number op` when
    /// the number is on the left, `bool` marked.
    fn steps_text(steps: &ScalarSteps) -> String {
        let written = steps.iter().map(|step| {
            let step = match step {
                ValueStep::Number(step) => step,
                ValueStep::Function(func) => return func.told(),
            };
            let op = format!("{:?}{}", step.op, if step.bool_modifier { "?" } else { "" });
            if step.number_on_left {
                format!("{:?} {op}", step.number)
            } else {
                format!("{op} {:?}", step.number)
            }
        });
        written.collect::<Vec<_>>().join(", ")
    }

    /// **T-P5c-1**: the numbers inside an aggregate are read into the node's
    /// steps, in the order they are applied, over a plain selector and over a
    /// range function; the node's op is the fold whatever the aggregation;
    /// what is not such a number declines, or is no candidate.
    #[test]
    fn t_p5c_1_the_numbers_inside_an_aggregate_are_its_steps() {
        for (inside, want, drops_name) in [
            ("X * 8", "Mul 8.0", true),
            ("8 / X", "8.0 Div", true),
            ("X / 1024 / 1024", "Div 1024.0, Div 1024.0", true),
            ("X / (1024 * 1024)", "Div 1048576.0", true),
            ("X / 2 ^ 30", "Div 1073741824.0", true),
            ("2 - (X + 1) * 3", "Add 1.0, Mul 3.0, 2.0 Sub", true),
            ("-X", "Mul -1.0", true),
            ("X * -0", "Mul -0.0", true),
            ("X > 0.01", "Gt 0.01", false),
            ("0.01 < X", "0.01 Lt", false),
            ("X != 0 < 5", "Ne 0.0, Lt 5.0", false),
            ("X > bool 0.01", "Gt? 0.01", true),
            ("(X > 1) * 8", "Gt 1.0, Mul 8.0", true),
            ("X * 8 == Inf", "Mul 8.0, Eq inf", true),
            ("X != NaN", "Ne NaN", false),
        ] {
            for (op, fold) in [
                ("sum", RangeAggOp::Sum),
                ("avg", RangeAggOp::Avg),
                ("min", RangeAggOp::Min),
                ("max", RangeAggOp::Max),
                ("count", RangeAggOp::Count),
                ("group", RangeAggOp::Group),
                ("stddev", RangeAggOp::Stddev),
                ("stdvar", RangeAggOp::Stdvar),
                (
                    "quantile",
                    RangeAggOp::Quantile(Phi::of(0.9).expect("a quantile")),
                ),
            ] {
                let param = if op == "quantile" { "0.9, " } else { "" };
                let over = |leaf: &str| format!("{param}{}", inside.replace('X', leaf));
                let query = format!("{op} by (status) ({})", over("m"));
                for query_params in [range_params(), params(1_000, 1_000, 0)] {
                    let offered = shape(&query, query_params, true)
                        .unwrap_or_else(|| panic!("{query} was declined"));
                    assert_eq!(offered.op, OverGroup::Fold(fold), "{query}");
                    assert_eq!(steps_text(&offered.leaf.steps), want, "{query}");
                    assert_eq!(offered.leaf.steps.drops_name(), drops_name, "{query}");
                }
                let query = format!("{op} by (status) ({})", over("rate(m[5m])"));
                let range = the_fold(nodes(&query, range_params()), &query);
                assert_eq!(
                    (range.op, steps_text(&range.leaf.steps)),
                    (OverGroup::Fold(fold), want.into())
                );
            }
        }
        // With no number a node is what it was.
        let plain = shape("max(m)", range_params(), true).expect("eligible");
        assert_eq!(
            (plain.op, plain.leaf.steps),
            (OverGroup::Fold(RangeAggOp::Max), ScalarSteps::NONE)
        );

        for (queries, want) in [
            (
                &[
                    "sum(m % 2)",
                    "count(2 ^ m)",
                    "sum((m atan2 1) * 8)",
                    "max(rate(m[5m]) % 2)",
                ][..],
                NodeDecline::Operator,
            ),
            (
                &["quantile(2, m * 2)", "topk(0, m * 2)"],
                NodeDecline::Aggregation,
            ),
            (
                &["sum(mad_over_time(m[5m]) * 2)"],
                NodeDecline::RangeFunction,
            ),
            (
                &["sum by (__name__) (rate(m[5m]) * 8)"],
                NodeDecline::NameGrouping,
            ),
        ] {
            assert_declines(queries, want);
        }
        for (query, want) in [
            ("sum(m * time())", NodeDecline::Parameter),
            ("sum(m * scalar(n))", NodeDecline::Parameter),
            ("sum(m * pi())", NodeDecline::Parameter),
            ("sum(exp(m) * 2)", NodeDecline::Function),
            ("sum(m * 8 * n ^ o)", NodeDecline::Operator),
            ("sum(m * 8 / n % 2)", NodeDecline::Operator),
        ] {
            assert_eq!(
                verdict_of_query(query, &[]).map(|_| ()),
                Err(want),
                "{query}"
            );
        }
        // `step()` and its kind are numbers once the query is planned.
        let experimental = PlanParams {
            experimental_functions: true,
            ..range_params()
        };
        let offered = shape("sum(m * step())", experimental, true).expect("eligible");
        let step_secs = experimental.step_ms as f64 / 1000.0;
        assert_eq!(
            steps_text(&offered.leaf.steps),
            format!("Mul {step_secs:?}")
        );
        // Outside the aggregate a number is the evaluator's.
        let outside = shape("sum(m) * 8", range_params(), true).expect("eligible");
        assert!(outside.leaf.steps.is_empty());
    }

    /// **T-P6a-1**: `stddev`, `stdvar` and `quantile` are offered with their
    /// op over a plain selector, a range function and a join; `quantile` with
    /// a constant parameter from 0 to 1, and with no other.
    #[test]
    fn t_p6a_1_a_deviation_and_a_quantile_are_offered() {
        let quantile =
            |number: f64| RangeAggOp::Quantile(Phi::of(number).expect("a number from 0 to 1"));
        for (aggregate, op) in [
            ("stddev", RangeAggOp::Stddev),
            ("stdvar", RangeAggOp::Stdvar),
            ("quantile 0.9, ", quantile(0.9)),
            ("quantile 0, ", quantile(0.)),
            ("quantile 1, ", quantile(1.)),
            ("quantile 95 / 100, ", quantile(0.95)),
            ("quantile (1 - 0.01), ", quantile(1. - 0.01)),
            ("quantile 2 > bool 1, ", quantile(1.)),
        ] {
            let (name, param) = aggregate.split_once(' ').unwrap_or((aggregate, ""));
            for grouping in ["", "by (job) ", "without (i) "] {
                let query = |over: &str| format!("{name} {grouping}({param}{over})");
                let plain = the_fold(nodes(&query("m"), range_params()), &query("m"));
                assert_eq!(plain.op, OverGroup::Fold(op), "{}", query("m"));
                for over in ["rate(m[5m])", "irate(m[5m])", "increase(m[5m])"] {
                    let query = query(over);
                    let range = the_fold(nodes(&query, params(1_000, 1_000, 0)), &query);
                    assert_eq!(range.op, OverGroup::Fold(op), "{query}");
                }
                let joined = query("rate(m[5m]) / on (i) rate(n[5m])");
                let join = join_of(&joined, &[]);
                assert_eq!(join.op, OverGroup::Fold(op), "{joined}");
            }
        }
        // The evaluator answers these: a number out of range without the
        // members and with a warning, a histogram trim of two numbers with
        // its error; the last three may change with the step.
        for param in [
            "2",
            "1.0000000000000002",
            "1 </ 2",
            "-0.1",
            "NaN",
            "Inf",
            "-Inf",
            "scalar(x)",
            "time()",
            "1 / scalar(x)",
        ] {
            for over in ["m", "rate(m[5m])", "rate(m[5m]) + rate(n[5m])"] {
                assert_declines(
                    &[&format!("quantile by (job) ({param}, {over})")],
                    NodeDecline::Aggregation,
                );
            }
        }
        // Declined for what they are over, as `sum` is.
        assert_declines(
            &[
                "stddev({__name__=\"m\", __name__!~\"x\"})",
                "quantile(0.9, rate({__name__=\"m\", __name__!~\"x\"}[5m]))",
            ],
            NodeDecline::Selector,
        );
        assert_declines(
            &[
                "stdvar(mad_over_time(m[5m]))",
                "quantile(0.9, mad_over_time(m[5m]))",
            ],
            NodeDecline::RangeFunction,
        );
        assert_declines(
            &["stddev by (__name__) (rate(m[5m]))"],
            NodeDecline::NameGrouping,
        );
    }

    /// An instant query is eligible and answers a one-point grid.
    #[test]
    fn an_instant_query_is_a_one_point_grid() {
        let pushed = shape("max by (status) (m)", params(1_000, 1_000, 0), true).expect("eligible");
        assert_eq!(
            pushed.leaf.grid,
            Grid {
                start_ms: 1_000,
                step_ms: 1,
                points: 1,
                later_ms: Some(0),
                one_window: true,
            }
        );
    }

    #[test]
    fn a_range_query_grid_counts_its_step_boundaries() {
        let pushed = shape("max by (status) (m)", range_params(), true).expect("eligible");
        assert_eq!(pushed.leaf.grid.points, 241);
        assert_eq!(pushed.leaf.grid.step_ms, 15_000);
    }

    /// Criterion 8: the overflow boundary, at a request the API admits.
    /// The first end value is the witness that both obvious proxy sums
    /// admit while the expression the database evaluates wraps.
    #[test]
    fn the_overflow_boundary_refuses_exactly_where_the_databases_numerator_wraps() {
        let start_ms = 999_999_999_699_999i64;
        let step_ms = 1_000_000_000_000_000i64;
        let end_ms = 9_223_372_036_854_475_806i64;
        let lookback_ms = 300_000i64;
        // The two proxies an earlier design guarded, both fitting exactly.
        assert_eq!(
            end_ms
                .checked_add(lookback_ms)
                .and_then(|x| x.checked_add(1)),
            Some(i64::MAX)
        );
        assert_eq!(
            end_ms
                .checked_sub(start_ms)
                .and_then(|x| x.checked_add(step_ms)),
            Some(i64::MAX)
        );
        let mut plan_params = params(start_ms, end_ms, step_ms);
        plan_params.lookback_ms = lookback_ms;
        assert_eq!(
            data_grid(&plan_params, plan_params.lookback_ms),
            None,
            "the database's numerator wraps here"
        );

        let mut lower_params = params(start_ms, end_ms - step_ms, step_ms);
        lower_params.lookback_ms = lookback_ms;
        let grid = data_grid(&lower_params, lower_params.lookback_ms)
            .expect("one step lower, the numerator fits");
        assert_eq!(grid.points, 9_222);
    }

    fn range_grid() -> Grid {
        data_grid(&range_params(), DEFAULT_LOOKBACK_MS).expect("grid")
    }

    /// **T-P4a-14 (b)**: a steps node is read by index with no cursor and
    /// allocates exactly what cloning each step allocates; a spans node
    /// gets one cursor.
    #[test]
    fn t_p4a_14_a_steps_node_reads_as_before() {
        use crate::metrics::promql_recent::tests::alloc_meter;
        let steps: Vec<Vec<InstantSample>> = (0..361i64)
            .map(|i| {
                (0..20)
                    .map(|group| InstantSample {
                        labels: Labels::new([("g".to_string(), group.to_string())]),
                        metric_name: None,
                        drop_name: false,
                        t_ms: 1_000 + 10 * i,
                        v: (i * group) as f64,
                        h: None,
                    })
                    .collect()
            })
            .collect();
        alloc_meter::watch();
        let mut want = Vec::new();
        for step in &steps {
            want.push(step.to_vec());
        }
        let clone_count = alloc_meter::count();
        drop(want);
        let clone_peak = alloc_meter::stop();
        let node = PushedNode {
            start_ms: 1_000,
            step_ms: 10,
            answer: pulsus_promql::NodeAnswer::Steps(steps),
            annotations: Annotations::new(),
        };
        let mut cursors = pulsus_promql::NodeCursors::default();
        alloc_meter::watch();
        let mut got = Vec::new();
        for i in 0..361i64 {
            got.push(node.vector_at(1_000 + 10 * i, &mut cursors).expect("point"));
        }
        let read_count = alloc_meter::count();
        drop(got);
        let read_peak = alloc_meter::stop();
        assert_eq!((read_count, read_peak), (clone_count, clone_peak));
        assert!(cursors.is_empty(), "a steps node has no cursor");
        let points = (0..10).map(|gi| (gi, 1.0)).collect();
        let grid = Grid {
            start_ms: 1_000,
            step_ms: 10,
            points: 10,
            later_ms: Some(0),
            one_window: false,
        };
        let spans = runs_node(&over_one("max(m)"), grid, vec![RunsRow { sn: 1, points }]);
        for i in 0..10i64 {
            spans
                .vector_at(1_000 + 10 * i, &mut cursors)
                .expect("point");
        }
        assert_eq!(cursors.len(), 1);
    }

    // ---------------------------------------------------------- the fold

    /// The one fixed histogram shape these tests need — a value, not a
    /// shape under test.
    fn one_histogram() -> pulsus_model::FloatHistogram {
        pulsus_model::FloatHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 4.0,
            sum: 5.0,
            positive_spans: vec![pulsus_model::Span {
                offset: 0,
                length: 3,
            }],
            negative_spans: Vec::new(),
            positive_buckets: vec![1.0, 2.0, 1.0],
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        }
    }

    // ------------------------------------------------------ issue #579

    const ISSUE_QUERY: &str = "sum by (mode) (rate(node_cpu_seconds_total[5m])) / on() \
                               group_left count(count by (cpu)(node_cpu_seconds_total)) * 100";

    fn plan_of(query: &str, plan_params: PlanParams) -> QueryPlan {
        pulsus_promql::plan(&parse(query).expect("parse"), plan_params).expect("plan")
    }

    fn nodes(query: &str, plan_params: PlanParams) -> Vec<PushShape> {
        pushed_nodes(&plan_of(query, plan_params), &plan_params, true)
    }

    fn verdicts(query: &str, plan_params: PlanParams) -> Vec<Verdict> {
        node_verdicts(
            &plan_of(query, plan_params),
            &plan_params,
            true,
            &HashMap::new(),
        )
    }

    /// T5: the issue's query pushes two nodes — shape A at `sum`, shape B
    /// at the inner `count` — and the outer `count`, the division and the
    /// multiplication stay in the evaluator.
    #[test]
    fn the_issue_query_pushes_two_nodes() {
        let got = nodes(ISSUE_QUERY, range_params());
        assert_eq!(got.len(), 2, "{got:?}");
        assert_eq!(got[0].self_pos, 0, "sum is the first node in written order");
        let Stage::Fold(range_shape) = &got[0].kind else {
            panic!("sum over rate is shape A: {got:?}");
        };
        assert_eq!(
            (
                range_shape.op,
                range_shape.leaf.value,
                range_shape.leaf.selector,
                range_shape.leaf.range_ms
            ),
            (
                OverGroup::Fold(RangeAggOp::Sum),
                LeafValue::Window(PushedRangeFn::Rate),
                0,
                300_000
            )
        );
        assert_eq!(
            range_shape.leaf.metric_name.as_deref(),
            Some("node_cpu_seconds_total")
        );
        assert_eq!(range_shape.leaf.grid, range_grid());
        let inner = ISSUE_QUERY.find("count by (cpu)").expect("inner count");
        assert_eq!(got[1].self_pos, inner);
        let Stage::Fold(plain) = &got[1].kind else {
            panic!("the inner count is shape B: {got:?}");
        };
        assert_eq!(
            (plain.op, plain.leaf.value, plain.leaf.selector),
            (
                OverGroup::Fold(RangeAggOp::Count),
                LeafValue::LastReading,
                1
            )
        );
    }

    /// Every one of the six aggregations over every one of the three
    /// functions, under every grouping form but `by (__name__)`, is shape A.
    #[test]
    fn every_covered_shape_is_a_range_node() {
        for (agg, op) in [
            ("sum", RangeAggOp::Sum),
            ("avg", RangeAggOp::Avg),
            ("count", RangeAggOp::Count),
            ("min", RangeAggOp::Min),
            ("max", RangeAggOp::Max),
            ("group", RangeAggOp::Group),
        ] {
            for (name, func) in [
                ("rate", PushedRangeFn::Rate),
                ("irate", PushedRangeFn::Irate),
                ("increase", PushedRangeFn::Increase),
            ] {
                for grouping in ["by (mode) ", "by (cpu) ", "without (cpu) ", ""] {
                    let query = format!("{agg} {grouping}({name}(m[5m]))");
                    let got = nodes(&query, range_params());
                    assert_eq!(got.len(), 1, "{query}: {got:?}");
                    let Stage::Fold(range_shape) = &got[0].kind else {
                        panic!("{query}: {got:?}");
                    };
                    assert_eq!(
                        (range_shape.op, range_shape.leaf.value),
                        (OverGroup::Fold(op), LeafValue::Window(func)),
                        "{query}"
                    );
                }
            }
        }
    }

    /// Shape B is pushed at any node, whatever else the plan holds.
    #[test]
    fn shape_b_is_pushed_at_any_node() {
        let got = nodes("max by (status) (m) + max by (status) (n)", range_params());
        assert_eq!(got.len(), 2, "{got:?}");
        assert!(got.iter().all(|node| matches!(
            node.kind,
            Stage::Fold(LeafShape {
                op: OverGroup::Fold(RangeAggOp::Max),
                leaf: Leaf {
                    value: LeafValue::LastReading,
                    ..
                },
                ..
            })
        )));
        assert_eq!((got[0].selector(), got[1].selector()), (0, 1));

        let got = nodes("count(count by (cpu) (m))", range_params());
        assert_eq!(got.len(), 1, "only the inner count: {got:?}");
        assert_eq!(got[0].self_pos, "count(".len());
    }

    /// A subquery evaluates its inner expression on its own grid, so no
    /// node inside one is pushed.
    #[test]
    fn nothing_inside_a_subquery_is_pushed() {
        for query in [
            "max_over_time(sum(rate(m[5m]))[10m:1m])",
            "max_over_time(max by (status) (m)[10m:1m])",
        ] {
            assert!(nodes(query, range_params()).is_empty(), "{query}");
        }
    }

    /// The one pushed node of `query`, whatever its shape, and its sides'
    /// grids.
    fn shifted_grids(query: &str, plan_params: PlanParams) -> (Grid, Vec<Grid>) {
        let mut found = nodes(query, plan_params);
        assert_eq!(found.len(), 1, "{query}: {found:?}");
        match found.remove(0).kind {
            Stage::Fold(shape) => (shape.leaf.grid, vec![shape.leaf.grid]),
            Stage::Join(join) => (
                join.grid(),
                join.inputs.iter().map(|side| side.grid).collect(),
            ),
            Stage::Compare(_) => panic!("{query}: a comparison"),
        }
    }

    /// **T-P7b-1** (issue #989 step P7b): a shifted selector's grid is in
    /// data time: `offset` moves the start and keeps the step and the points;
    /// `@` is one point, answered at every step of a range query and at the
    /// one step of an instant query.
    #[test]
    fn t_p7b_1_a_shift_is_the_grids() {
        const START: i64 = 1_782_907_200_000;
        const AT: i64 = 1_782_900_000_000;
        let range = range_params();
        let instant = params(START, START, 0);
        for (shift, request, want) in [
            ("", range, (START, 15_000, 241, Some(0))),
            (
                " offset 1h",
                range,
                (START - 3_600_000, 15_000, 241, Some(3_600_000)),
            ),
            (" offset -7ms", range, (START + 7, 15_000, 241, Some(-7))),
            (" @ 1782900000", range, (AT, 1, 1, None)),
            (" @ 1782900000 offset 1m", range, (AT - 60_000, 1, 1, None)),
            (" offset -1m @ 1782900000", range, (AT + 60_000, 1, 1, None)),
            (" @ start()", range, (START, 1, 1, None)),
            (" @ end()", range, (START + 3_600_000, 1, 1, None)),
            (
                " offset 1h",
                instant,
                (START - 3_600_000, 1, 1, Some(3_600_000)),
            ),
            (" @ 1782900000", instant, (AT, 1, 1, Some(START - AT))),
            (
                " @ end() offset 1m",
                instant,
                (START - 60_000, 1, 1, Some(60_000)),
            ),
        ] {
            for query in [
                format!("sum by (job) (m{shift})"),
                format!("max(rate(m[5m]{shift}))"),
                format!("sum(rate(m[5m]{shift}) / rate(n[5m]{shift}))"),
                format!("stddev(m{shift})"),
                format!("stdvar(rate(m[5m]{shift}))"),
                format!("quantile(0.9, rate(m[5m]{shift}) / rate(n[5m]{shift}))"),
            ] {
                let (grid, sides) = shifted_grids(&query, request);
                let got = (grid.start_ms, grid.step_ms, grid.points, grid.later_ms);
                assert_eq!(got, want, "{query}");
                assert!(sides.iter().all(|side| *side == grid), "{query}: {sides:?}");
            }
        }
    }

    /// **T-P7b-2**: a join's grid is its first side's that is not pinned,
    /// and each side keeps its own.
    #[test]
    fn t_p7b_2_a_joins_grid_is_its_first_side_with_steps() {
        let later = |query: &str| {
            let (grid, sides) = shifted_grids(query, range_params());
            let sides: Vec<_> = sides.iter().map(|side| side.later_ms).collect();
            (grid.later_ms, sides)
        };
        for (lhs, rhs, want) in [
            ("", " offset 1w", (Some(0), [Some(0), Some(604_800_000)])),
            (
                " offset 1w",
                "",
                (Some(604_800_000), [Some(604_800_000), Some(0)]),
            ),
            (" @ end()", " offset 1s", (Some(1_000), [None, Some(1_000)])),
            (" offset 1s", " @ end()", (Some(1_000), [Some(1_000), None])),
            (" @ start()", " @ end()", (None, [None, None])),
        ] {
            let query = format!("sum(rate(m[5m]{lhs}) / rate(n[5m]{rhs}))");
            assert_eq!(later(&query), (want.0, want.1.to_vec()), "{query}");
        }
        let (grid, _) = shifted_grids(
            "sum(rate(m[5m] @ start()) / rate(n[5m] @ end()))",
            range_params(),
        );
        assert_eq!(
            grid.start_ms,
            range_params().start_ms,
            "both pinned: the first"
        );
    }

    /// **T-P8c-7 (issue #1125)**: the grid of more than two inputs is that of
    /// the first that is not pinned, wherever it stands; of pinned ones, the
    /// first's.
    #[test]
    fn t_p8c_7_a_longer_expressions_grid_is_its_first_input_with_steps() {
        let (start, end) = (range_params().start_ms, range_params().end_ms);
        for (query, later, from, inputs) in [
            (
                "sum((a @ end()) + (b @ end()) + c)",
                Some(0),
                start,
                vec![None, None, Some(0)],
            ),
            (
                "sum((a @ end()) or b offset 1s or c)",
                Some(1_000),
                start - 1_000,
                vec![None, Some(1_000), Some(0)],
            ),
            (
                "sum((a @ end()) - ((b @ start()) + c @ start()))",
                None,
                end,
                vec![None, None, None],
            ),
        ] {
            let (grid, sides) = shifted_grids(query, range_params());
            let sides: Vec<_> = sides.iter().map(|side| side.later_ms).collect();
            assert_eq!(
                (grid.later_ms, grid.start_ms, sides),
                (later, from, inputs),
                "{query}"
            );
        }
    }

    /// **T-P7b-4**: a shift that takes a time past what the database's
    /// arithmetic holds is declined, as an unshifted request's is.
    #[test]
    fn t_p7b_4_a_shift_past_the_arithmetic_is_declined() {
        let far = params(i64::MIN + 1_000_000, i64::MIN + 2_000_000, 1_000);
        let late = params(i64::MAX - 2_000_000, i64::MAX - 1_000_000, 1_000);
        for (query, request) in [
            ("sum(m offset 1h)", far),
            ("sum(rate(m[5m] offset 1h))", far),
            // The shift fits; the window's start does not.
            ("sum(m offset 15m)", far),
            ("sum(rate(m[5m] offset 15m))", far),
            ("sum(rate(m[5m]) / rate(n[5m] offset 1h))", far),
            ("sum(m offset -1h)", late),
            ("sum(rate(m[5m] offset -1h) / rate(n[5m]))", late),
        ] {
            let told = verdicts(query, request);
            assert!(
                told.iter()
                    .any(|verdict| refused(verdict) == Some(NodeDecline::GridOverflow)),
                "{query}: {told:?}"
            );
        }
    }

    /// **T-P7b-5**: a shift does not make a subquery's selector one the
    /// database reads.
    #[test]
    fn t_p7b_5_a_shifted_subquery_stays_here() {
        for query in [
            "max_over_time(sum(rate(m[5m] offset 1h))[10m:1m])",
            "max_over_time(sum(m @ 1782907200)[10m:1m] offset 1h)",
            "sum(rate(m[10m:1m] offset 1h))",
            "sum(rate(m[10m:1m] @ 1782907200))",
        ] {
            assert!(nodes(query, range_params()).is_empty(), "{query}");
        }
    }

    /// **T-P7b-12**: what still stays here with a shift says why, as it does
    /// without one.
    #[test]
    fn t_p7b_12_a_shifted_decline_names_its_reason() {
        for shift in ["", " offset 1h", " @ 1782907200"] {
            for (query, want) in [
                (
                    format!("sum by (__name__) (rate(m[5m]{shift}))"),
                    NodeDecline::NameGrouping,
                ),
                (
                    format!("sum(rate(m[5m]{shift}) % rate(n[5m]))"),
                    NodeDecline::Operator,
                ),
                (
                    format!("sum(rate(m[5m]{shift}) + fill(0) rate(n[5m]))"),
                    NodeDecline::Matching,
                ),
                (format!("quantile(2, m{shift})"), NodeDecline::Aggregation),
            ] {
                assert_declines(&[&query], want);
            }
        }
    }

    fn assert_declines(cases: &[&str], want: NodeDecline) {
        for query in cases {
            let plan_params = range_params();
            assert!(nodes(query, plan_params).is_empty(), "{query} was pushed");
            let told = verdicts(query, plan_params);
            assert!(
                told.iter().any(|verdict| refused(verdict) == Some(want)),
                "{query}: the verdicts {told:?} do not name {want:?}"
            );
        }
    }

    /// T5, F1: any other aggregation over a range function, and an
    /// aggregation neither shape answers over a plain selector.
    #[test]
    fn f1_other_aggregations_decline_and_name_it() {
        assert_declines(
            &[
                "quantile by (mode) (2, rate(m[5m]))",
                "limit_ratio by (mode) (0.5, rate(m[5m]))",
                "topk by (mode) (0, rate(m[5m]))",
                "quantile by (mode) (2, m)",
                "limitk by (mode) (0, m)",
            ],
            NodeDecline::Aggregation,
        );
        assert!(nodes("count_values(\"v\", rate(m[5m]))", range_params()).is_empty());
    }

    /// T5, F2: any other range function.
    #[test]
    fn f2_other_range_functions_decline_and_name_it() {
        assert_declines(
            &[
                "sum by (mode) (mad_over_time(m[5m]))",
                "group by (mode) (first_over_time(m[5m]))",
                "sum by (mode) (ts_of_max_over_time(m[5m]))",
                "sum by (mode) (double_exponential_smoothing(m[5m], 0.5, 0.5))",
                "sum by (mode) (quantile_over_time(scalar(n), m[5m]))",
                "sum by (mode) (quantile_over_time(time(), m[5m]))",
                "sum by (mode) (quantile_over_time(-0.1, m[5m]))",
                "sum by (mode) (quantile_over_time(1.1, m[5m]))",
                "sum by (mode) (quantile_over_time(NaN, m[5m]))",
                "sum by (mode) (predict_linear(m[5m], scalar(n)))",
                "sum by (mode) (predict_linear(m[5m], Inf))",
                "sum by (mode) (predict_linear(m[5m], NaN))",
            ],
            NodeDecline::RangeFunction,
        );
    }

    /// **T-P7a-1** (issue #989 step P7a): the sixteen range functions
    /// ClickHouse computes, each with its function and the number it is
    /// given, alone and on either side of a join, over a range and at an
    /// instant. The list is written here, not taken from the table.
    #[test]
    fn t_p7a_1_each_range_function_has_its_own() {
        for (inside, name, number) in [
            ("max_over_time(X)", "Max", None),
            ("min_over_time(X)", "Min", None),
            ("sum_over_time(X)", "Sum", None),
            ("count_over_time(X)", "Count", None),
            ("last_over_time(X)", "Last", None),
            ("present_over_time(X)", "Present", None),
            ("quantile_over_time(0.9, X)", "Quantile", Some(0.9)),
            ("quantile_over_time(0, X)", "Quantile", Some(0.)),
            ("quantile_over_time(95 / 100, X)", "Quantile", Some(0.95)),
            ("changes(X)", "Changes", None),
            ("resets(X)", "Resets", None),
            ("idelta(X)", "InstantDelta", None),
            ("avg_over_time(X)", "Avg", None),
            ("stddev_over_time(X)", "Stddev", None),
            ("stdvar_over_time(X)", "Stdvar", None),
            ("delta(X)", "Delta", None),
            ("deriv(X)", "Deriv", None),
            (
                "predict_linear(X, 4 * 3600)",
                "PredictLinear",
                Some(14_400.),
            ),
            ("predict_linear(X, -60)", "PredictLinear", Some(-60.)),
        ] {
            let grid = |func: PushedRangeFn| match func {
                PushedRangeFn::Grid(call) => (call.func.name, call.parameter),
                other => panic!("{inside}: {other:?}"),
            };
            let of = |range: &str| inside.replace('X', range);
            for query_params in [range_params(), params(1_000_000, 1_000_000, 0)] {
                for op in [
                    "sum", "avg", "count", "min", "max", "group", "stddev", "stdvar", "quantile",
                ] {
                    let first = if op == "quantile" { "0.5, " } else { "" };
                    let query = format!("{op} by (mode) ({first}{})", of("m[5m]"));
                    let got = nodes(&query, query_params);
                    let [
                        PushShape {
                            kind: Stage::Fold(range),
                            ..
                        },
                    ] = &got[..]
                    else {
                        panic!("{query}: {got:?}");
                    };
                    let func = range.leaf.value.windowed().expect("a range function");
                    assert_eq!(grid(func), (name, number), "{query}");
                    assert_eq!(range.leaf.range_ms, 300_000, "{query}");
                    let drops = range.leaf.drops_name();
                    assert_eq!(drops, inside != "last_over_time(X)", "{query}");
                }
                for (query, side) in [
                    (format!("sum({} / rate(n[5m]))", of("m[5m]")), 0),
                    (format!("sum(rate(n[5m]) - {})", of("m[5m]")), 1),
                ] {
                    let got = nodes(&query, query_params);
                    let [
                        PushShape {
                            kind: Stage::Join(join),
                            ..
                        },
                    ] = &got[..]
                    else {
                        panic!("{query}: {got:?}");
                    };
                    assert_eq!(
                        grid(
                            join.inputs[side]
                                .value
                                .windowed()
                                .expect("a range function")
                        ),
                        (name, number),
                        "{query}"
                    );
                }
            }
        }
    }

    /// **T-P7a-2**: what does not change with the function: an aggregation no
    /// statement computes, a grouping by the name, and a range over a
    /// subquery, each declined for its own reason.
    #[test]
    fn t_p7a_2_the_other_conditions_hold_for_each_range_function() {
        assert_declines(
            &[
                "limit_ratio(0.5, max_over_time(m[5m]))",
                "quantile(2, delta(m[5m]))",
                "limitk(0, first_over_time(m[5m]) - rate(n[5m]))",
            ],
            NodeDecline::Aggregation,
        );
        // Two range functions are a candidate, whichever they are.
        assert_declines(
            &[
                "sum(first_over_time(m[5m]) - rate(n[5m]))",
                "sum(max_over_time(m[5m]) / mad_over_time(n[5m]))",
            ],
            NodeDecline::RangeFunction,
        );
        assert_declines(
            &["max by (__name__) (last_over_time(m[5m]))"],
            NodeDecline::NameGrouping,
        );
        assert_declines(
            &[
                "max(max_over_time(m[1h:1m]))",
                "sum(max_over_time(m[5m:1m]) / rate(m[5m]))",
            ],
            NodeDecline::Selector,
        );
        // An operator beside it that no statement computes.
        assert_declines(&["sum(max_over_time(m[5m]) % 2)"], NodeDecline::Operator);
    }

    /// **T-P7a-7**: `predict_linear`'s seconds run from the step asked, so
    /// they are the longer by an `offset`, alone and in a join; `@` puts each
    /// step at another distance, but for an instant, which has the one.
    /// `delta` and a quantile are given the same under any.
    #[test]
    fn t_p7a_7_an_offset_is_added_to_the_seconds_ahead() {
        let instant = params(1_000_000, 1_000_000, 0);
        for (inside, query_params, want) in [
            (
                "predict_linear(m[5m] offset 1h, 60)",
                range_params(),
                Some(Some(3_660.)),
            ),
            (
                "predict_linear(m[5m] offset -90s, 60)",
                range_params(),
                Some(Some(-30.)),
            ),
            ("predict_linear(m[5m] @ 900, 60)", range_params(), None),
            ("predict_linear(m[5m] @ 900, 60)", instant, Some(Some(160.))),
            (
                "predict_linear(m[5m] @ 900 offset 1m, 60)",
                instant,
                Some(Some(220.)),
            ),
            ("delta(m[5m] offset 1h)", range_params(), Some(None)),
            ("delta(m[5m] @ 900)", range_params(), Some(None)),
            (
                "quantile_over_time(0.9, m[5m] @ 900)",
                range_params(),
                Some(Some(0.9)),
            ),
        ] {
            for query in [
                format!("sum({inside})"),
                format!("sum(rate(n[5m]) - {inside})"),
            ] {
                let given = match &nodes(&query, query_params)[..] {
                    [] => None,
                    [shape] => match &shape.kind {
                        Stage::Fold(range) => range.leaf.value.windowed(),
                        Stage::Join(join) => join.inputs[1].value.windowed(),
                        Stage::Compare(_) => panic!("{query}: a comparison"),
                    },
                    other => panic!("{query}: {other:?}"),
                };
                let given = given.map(|func| match func {
                    PushedRangeFn::Grid(call) => call.parameter,
                    other => panic!("{query}: {other:?}"),
                });
                assert_eq!(given, want, "{query}");
                if want.is_none() {
                    let told = verdicts(&query, query_params);
                    let declined = |verdict: &super::super::stage::Verdict| {
                        matches!(verdict,
                        Err(refused) if refused.why == NodeDecline::RangeFunction)
                    };
                    assert!(told.iter().any(declined), "{told:?}");
                }
            }
        }
    }

    /// **T-P7a-3**: the range functions whose value grows with their range
    /// are scaled back to the one asked, as the evaluator scales them, and
    /// no other.
    #[test]
    fn t_p7a_3_a_rounded_range_is_scaled_for_the_functions_that_grow_with_it() {
        for (inside, scaled) in [
            ("increase(m[2m15s])", true),
            ("sum_over_time(m[2m15s])", true),
            ("rate(m[2m15s])", false),
            ("avg_over_time(m[2m15s])", false),
            ("max_over_time(m[2m15s])", false),
            ("last_over_time(m[2m15s])", false),
            ("delta(m[2m15s])", false),
        ] {
            let mut plan = plan_of(&format!("sum({inside} + rate(n[2m15s]))"), range_params());
            for sel in &mut plan.selectors {
                sel.range_ms = Some(300_000);
            }
            let told = verdicts_at(&plan, &[]);
            let Some(Ok(PushShape {
                kind: Stage::Join(join),
                ..
            })) = told.first()
            else {
                panic!("{inside}: {told:?}");
            };
            let want = scaled.then_some(135_000f64 / 300_000f64);
            assert_eq!(join.inputs[0].scale, want, "{inside}");
        }
    }

    /// T5, F3: a selector that is not plain.
    #[test]
    fn f3_selectors_that_are_not_plain_decline_and_name_it() {
        assert_declines(
            &[
                "sum by (mode) (rate(m[5m:1m]))",
                "sum by (mode) (rate({__name__=\"m\", __name__!~\"x\"}[5m]))",
                "histogram_count(sum by (mode) (rate(m[5m])))",
            ],
            NodeDecline::Selector,
        );
    }

    /// T5, F4: the name channel of a range function's output is not
    /// carried by the group id.
    #[test]
    fn f4_by_name_over_a_range_function_declines_and_names_it() {
        assert_declines(
            &[
                "sum by (__name__) (rate(m[5m]))",
                "max by (__name__, mode) (irate(m[5m]))",
            ],
            NodeDecline::NameGrouping,
        );
    }

    /// T5, F8: the database's grid arithmetic would wrap: a sample covers
    /// grid indices up to `ts + range`, and `end + range` passes
    /// `i64::MAX` here for a 200-year range but not for five minutes.
    #[test]
    fn f8_a_grid_that_would_overflow_declines_and_names_it() {
        let end_ms = i64::MAX - 5_000_000_000_000;
        let plan_params = params(end_ms - 10_000_000_000_000, end_ms, 10_000_000_000);
        let query = "sum by (mode) (rate(m[200y]))";
        assert!(nodes(query, plan_params).is_empty(), "{query} was pushed");
        assert!(
            verdicts(query, plan_params)
                .iter()
                .any(|verdict| refused(verdict) == Some(NodeDecline::GridOverflow)),
            "{query}: {:?}",
            verdicts(query, plan_params)
        );
        // The same grid with a range the arithmetic holds is pushed.
        assert_eq!(nodes("sum by (mode) (rate(m[5m]))", plan_params).len(), 1);
    }

    /// The flag gates both shapes, and with it off there is no verdict to
    /// report either.
    #[test]
    fn the_flag_off_pushes_no_node_of_either_shape() {
        let plan_params = range_params();
        let plan = plan_of(ISSUE_QUERY, plan_params);
        assert!(pushed_nodes(&plan, &plan_params, false).is_empty());
        assert!(node_verdicts(&plan, &plan_params, false, &HashMap::new()).is_empty());
    }

    /// The aggregate `query` over the one selector it has.
    fn over_one(query: &str) -> LeafShape {
        the_fold(nodes(query, range_params()), query)
    }

    // ------------------------------------------------ issue #579 part 2

    /// T5: a selector with no concrete name is pushed by either shape; a
    /// concrete name with extra `__name__` matchers stays F3, and `by
    /// (__name__)` over a range function stays F4.
    #[test]
    fn multi_name_selectors_are_pushed() {
        let plan_params = range_params();
        for query in [
            "count by (__name__) ({__name__=~\"a.+\"})",
            "count({job=\"x\"})",
        ] {
            let got = nodes(query, plan_params);
            assert_eq!(got.len(), 1, "{query}: {got:?}");
            assert!(
                matches!(&got[0].kind, Stage::Fold(shape) if shape.leaf.value == LeafValue::LastReading),
                "{query} is shape B: {got:?}"
            );
        }
        let query = "sum(rate({__name__=~\"a.+\"}[5m]))";
        let got = nodes(query, plan_params);
        assert_eq!(got.len(), 1, "{query}: {got:?}");
        assert!(
            matches!(&got[0].kind, Stage::Fold(shape) if shape.leaf.value != LeafValue::LastReading),
            "{query} is shape A: {got:?}"
        );
        assert_declines(
            &["count({__name__=\"up\", __name__!~\"x\"})"],
            NodeDecline::Selector,
        );
        assert_declines(
            &["sum by (__name__) (rate({__name__=~\"a.+\"}[5m]))"],
            NodeDecline::NameGrouping,
        );
    }

    // ------------------------------------------- issue #579 part 4, T8 / T9

    fn level_arm(level: usize, res_ms: i64) -> Arm {
        Arm::Level(super::super::rollup::Route {
            level,
            res_ms,
            table: format!("metric_samples_{}s", res_ms / 1000),
            use_: pulsus_promql::RollupUse::Counter,
        })
    }

    fn verdicts_at(plan: &QueryPlan, arms: &[(SelectorId, Arm)]) -> Vec<Verdict> {
        let plan_params = range_params();
        node_verdicts(plan, &plan_params, true, &arms.iter().cloned().collect())
    }

    /// The one verdict of `query`'s plan under `arms`.
    fn verdict_of_query(query: &str, arms: &[(SelectorId, Arm)]) -> Result<PushShape, NodeDecline> {
        let told = verdicts_at(&plan_of(query, range_params()), arms);
        assert_eq!(told.len(), 1, "{query}: {told:?}");
        told.into_iter()
            .next()
            .expect("one verdict")
            .map_err(|refused| refused.why)
    }

    fn join_of(query: &str, arms: &[(SelectorId, Arm)]) -> JoinShape {
        match verdict_of_query(query, arms).map(|n| n.kind) {
            Ok(Stage::Join(join)) => *join,
            other => panic!("{query} is not shape C: {other:?}"),
        }
    }

    /// T8: an aggregation over a one-to-one match of two range functions is
    /// shape C, for every operator part 4 pushes, with or without `bool`,
    /// and `ignoring()` is the default matching.
    #[test]
    fn a_vector_match_under_an_aggregate_is_shape_c() {
        let join = join_of("sum by (instance) (rate(rx[5m]) + rate(tx[5m]))", &[]);
        assert_eq!(
            (join.op, join.result.by),
            (
                OverGroup::Fold(RangeAggOp::Sum),
                Combine::Operator {
                    named: pulsus_promql::BinOp::Add,
                    written: JoinOp::Add,
                    bool_modifier: false
                }
            )
        );
        assert_eq!(
            (
                join.inputs[0].selector,
                join.inputs[0].metric_name.as_deref(),
                join.inputs[0].value
            ),
            (0, Some("rx"), LeafValue::Window(PushedRangeFn::Rate))
        );
        assert_eq!(
            (
                join.inputs[1].selector,
                join.inputs[1].metric_name.as_deref(),
                join.inputs[1].range_ms
            ),
            (1, Some("tx"), 300_000)
        );
        assert_eq!(
            (join.inputs[0].arm.clone(), join.inputs[1].arm.clone()),
            (Arm::Raw, Arm::Raw)
        );
        assert_eq!(join.grid(), range_grid());
        let join = join_of(
            "max without (device) (irate(rx[5m]) > bool increase(tx[5m]))",
            &[(1, level_arm(0, 60_000))],
        );
        assert!(join.drops_name());
        assert_eq!(
            (join.inputs[0].value, join.inputs[1].value),
            (
                LeafValue::Window(PushedRangeFn::Irate),
                LeafValue::Window(PushedRangeFn::Increase)
            )
        );
        assert_eq!(
            (join.inputs[0].arm.clone(), join.inputs[1].arm.clone()),
            (Arm::Raw, level_arm(0, 60_000))
        );
        for op in ["+", "-", "*", "/", "==", "!=", ">", "<", ">=", "<="] {
            for modifier in ["", " bool", " ignoring()"] {
                if modifier == " bool" && !matches!(op, "==" | "!=" | ">" | "<" | ">=" | "<=") {
                    continue;
                }
                for agg in ["count", "group"] {
                    let query = format!("{agg}(rate(rx[5m]) {op}{modifier} rate(tx[5m]))");
                    join_of(&query, &[]);
                }
            }
        }
        let shape = verdict_of_query("sum(rate(rx[5m]) + rate(tx[5m]))", &[]).expect("pushed");
        // Issue #989 step 4.2: the one membership rule, and the candidates'
        // owner of each selector it names.
        assert_eq!(shape.selector_ids().collect::<Vec<_>>(), vec![0, 1]);
        let candidates = super::super::shape::Candidates::new(verdicts_at(
            &plan_of("sum(rate(rx[5m]) + rate(tx[5m]))", range_params()),
            &[],
        ));
        let node = candidates.owner(0).expect("the join owns its left side");
        assert!(matches!(node.kind, Stage::Join(_)), "{node:?}");
        assert!(
            candidates.owner(1).is_some_and(|n| std::ptr::eq(n, node)),
            "the join owns its right side"
        );
        let range = verdict_of_query("sum(rate(rx[5m]))", &[]).expect("pushed");
        assert_eq!(range.selector_ids().collect::<Vec<_>>(), vec![0]);
        let candidates = super::super::shape::Candidates::new(verdicts_at(
            &plan_of("sum(rate(rx[5m]))", range_params()),
            &[],
        ));
        assert!(
            candidates.owner(0).is_some(),
            "the range node owns its selector"
        );
        assert!(candidates.owner(1).is_none(), "nothing else is owned");
        // A child that is not two range functions is read in.
        assert_eq!(
            verdict_of_query("sum(exp(rate(rx[5m])))", &[]).map(|_| ()),
            Err(NodeDecline::Function)
        );
    }

    /// T8: a rounded `increase` side carries the evaluator's `asked / read`
    /// factor, and an unrounded one none.
    #[test]
    fn a_rounded_increase_side_carries_its_scale() {
        let mut plan = plan_of("sum(increase(rx[2m15s]) + rate(tx[2m15s]))", range_params());
        for sel in &mut plan.selectors {
            sel.range_ms = Some(300_000);
        }
        let told = verdicts_at(&plan, &[]);
        let Some(Ok(PushShape {
            kind: Stage::Join(join),
            ..
        })) = told.first()
        else {
            panic!("not shape C: {told:?}");
        };
        assert_eq!(join.inputs[0].scale, Some(135_000f64 / 300_000f64));
        assert_eq!(join.inputs[1].scale, None, "rate is never scaled");
        let join = join_of("sum(increase(rx[5m]) + increase(tx[5m]))", &[]);
        assert_eq!((join.inputs[0].scale, join.inputs[1].scale), (None, None));
    }

    fn assert_part4_declines(cases: &[&str], arms: &[(SelectorId, Arm)], want: NodeDecline) {
        for query in cases {
            assert_eq!(
                verdict_of_query(query, arms).map(|n| n.kind),
                Err(want),
                "{query} under {arms:?}"
            );
        }
    }

    /// T8: every row of part 4's section 4 table, on one query each.
    #[test]
    fn each_part4_condition_declines_and_names_it() {
        // D1.
        assert_part4_declines(
            &[
                "quantile(2, rate(rx[5m]) + rate(tx[5m]))",
                "limit_ratio(0.5, rate(rx[5m]) + rate(tx[5m]))",
            ],
            &[],
            NodeDecline::Aggregation,
        );
        // D2.
        assert_part4_declines(
            &["sum(rate(rx[5m]) + mad_over_time(tx[5m]))"],
            &[],
            NodeDecline::RangeFunction,
        );
        // D3: not plain, or no concrete name.
        assert_part4_declines(
            &[
                "sum(rate(rx[5m]) + rate({__name__=~\"p_.x_total\"}[5m]))",
                "sum(rate({job=\"x\"}[5m]) + rate(tx[5m]))",
            ],
            &[],
            NodeDecline::Selector,
        );
        // D4.
        assert_part4_declines(
            &["sum by (__name__) (rate(rx[5m]) + rate(tx[5m]))"],
            &[],
            NodeDecline::NameGrouping,
        );
        // D6.
        assert_part4_declines(
            &[
                "sum(rate(rx[5m]) % rate(tx[5m]))",
                "sum(rate(rx[5m]) ^ rate(tx[5m]))",
                "sum(rate(rx[5m]) atan2 rate(tx[5m]))",
                "sum(rate(rx[5m]) </ rate(tx[5m]))",
                "sum(rate(rx[5m]) >/ rate(tx[5m]))",
            ],
            &[],
            NodeDecline::Operator,
        );
        // D7a (part 5: on, ignoring and group_* are pushed, U1).
        assert_part4_declines(
            &["sum(rate(rx[5m]) + fill(0) rate(tx[5m]))"],
            &[],
            NodeDecline::Matching,
        );
        // D8: the database's grid arithmetic would wrap on either side.
        let end_ms = i64::MAX - 5_000_000_000_000;
        let plan_params = params(end_ms - 10_000_000_000_000, end_ms, 10_000_000_000);
        let query = "sum(rate(rx[5m]) + rate(tx[200y]))";
        let told = node_verdicts(
            &plan_of(query, plan_params),
            &plan_params,
            true,
            &HashMap::new(),
        );
        assert!(
            told.iter()
                .any(|verdict| refused(verdict) == Some(NodeDecline::GridOverflow)),
            "{query}: {told:?}"
        );
    }

    /// Every PromQL operator, in a fixed list, maps to one join operator or
    /// declines (`JoinOp::of`, the one owner of the pushed operator set).
    #[test]
    fn every_promql_operator_maps_to_one_join_op_or_declines() {
        use pulsus_promql::BinOp;
        let want = [
            (BinOp::Add, Ok(JoinOp::Add)),
            (BinOp::Sub, Ok(JoinOp::Sub)),
            (BinOp::Mul, Ok(JoinOp::Mul)),
            (BinOp::Div, Ok(JoinOp::Div)),
            (BinOp::Mod, Err(NodeDecline::Operator)),
            (BinOp::Pow, Err(NodeDecline::Operator)),
            (BinOp::Atan2, Err(NodeDecline::Operator)),
            (BinOp::Eq, Ok(JoinOp::Eq)),
            (BinOp::Ne, Ok(JoinOp::Ne)),
            (BinOp::Lt, Ok(JoinOp::Lt)),
            (BinOp::Le, Ok(JoinOp::Le)),
            (BinOp::Gt, Ok(JoinOp::Gt)),
            (BinOp::Ge, Ok(JoinOp::Ge)),
            (BinOp::TrimUpper, Err(NodeDecline::Operator)),
            (BinOp::TrimLower, Err(NodeDecline::Operator)),
        ];
        let failures: Vec<String> = want
            .iter()
            .filter(|(bin, w)| JoinOp::of(*bin) != *w)
            .map(|(bin, w)| format!("{bin:?}: {:?}, want {w:?}", JoinOp::of(*bin)))
            .collect();
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// A join operator is the size of the operator it replaces, so no shape
    /// that holds one grows.
    #[test]
    fn join_op_is_the_size_of_bin_op() {
        assert_eq!(
            std::mem::size_of::<JoinOp>(),
            std::mem::size_of::<pulsus_promql::BinOp>()
        );
    }

    /// T8: a `Level` arm at the finest level is pushed for both shapes, and
    /// carried on the shape.
    #[test]
    fn a_finest_level_arm_is_pushed() {
        let fine = level_arm(0, 60_000);
        match verdict_of_query("sum(rate(rx[5m]))", &[(0, fine.clone())]).map(|n| n.kind) {
            Ok(Stage::Fold(shape)) => assert_eq!(shape.leaf.arm, fine),
            other => panic!("not shape A: {other:?}"),
        }
        let join = join_of(
            "sum(rate(rx[5m]) + rate(tx[5m]))",
            &[(0, fine.clone()), (1, fine.clone())],
        );
        assert_eq!((&join.inputs[0].arm, &join.inputs[1].arm), (&fine, &fine));
    }

    /// **U1 (issue #18 part 2a): every arm is pushable** — a 720 s level
    /// on either side of either shape, and a 60 s level that is not the
    /// finest, are pushed and carried on the shape.
    #[test]
    fn every_arm_is_pushable() {
        for arm in [level_arm(1, 720_000), level_arm(1, 60_000)] {
            match verdict_of_query("sum(rate(rx[1h]))", &[(0, arm.clone())]).map(|n| n.kind) {
                Ok(Stage::Fold(shape)) => assert_eq!(shape.leaf.arm, arm, "shape A"),
                other => panic!("sum(rate(rx[1h])) under {arm:?}: {other:?}"),
            }
            for side in [0, 1] {
                let query = "sum(rate(rx[1h]) + rate(tx[1h]))";
                match verdict_of_query(query, &[(side, arm.clone())]).map(|n| n.kind) {
                    Ok(Stage::Join(join)) => {
                        assert_eq!(join.inputs[side].arm, arm, "{query}, side {side}");
                    }
                    other => panic!("{query} under {arm:?} on side {side}: {other:?}"),
                }
            }
        }
    }

    /// **U1 (issue #579 part 5): a C-match node is shape C with its
    /// matching**, the default matching keeps `None`, and `fill` and `%`
    /// still decline.
    #[test]
    fn each_part5_matching_is_shape_c_or_declined() {
        use pulsus_promql::Group;
        let strs = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let spec = |on: bool, labels: &[&str], group: Group| MatchSpec {
            on,
            labels: strs(labels),
            group,
        };
        let cases: [(&str, MatchSpec); 8] = [
            (
                "sum(rate(a[5m]) + on (__name__, i) rate(b[5m]))",
                spec(true, &["__name__", "i"], Group::OneToOne),
            ),
            (
                "sum(rate(a[5m]) * on (i) group_left (__name__) rate(b[5m]))",
                spec(true, &["i"], Group::Left(strs(&["__name__"]))),
            ),
            (
                "sum(rate(a[5m]) + on (i) rate(b[5m]))",
                spec(true, &["i"], Group::OneToOne),
            ),
            (
                "sum(rate(a[5m]) + ignoring (i) rate(b[5m]))",
                spec(false, &["i"], Group::OneToOne),
            ),
            (
                "sum(rate(a[5m]) * on (i) group_left (r) rate(b[5m]))",
                spec(true, &["i"], Group::Left(strs(&["r"]))),
            ),
            (
                "sum(rate(a[5m]) * on (i) group_right rate(b[5m]))",
                spec(true, &["i"], Group::Right(Vec::new())),
            ),
            (
                "sum(rate(a[5m]) * on () group_left rate(b[5m]))",
                spec(true, &[], Group::Left(Vec::new())),
            ),
            (
                "sum(rate(a[5m]) + ignoring (__name__, i) rate(b[5m]))",
                spec(false, &["__name__", "i"], Group::OneToOne),
            ),
        ];
        for (query, want) in cases {
            match verdict_of_query(query, &[]).map(|n| n.kind) {
                Ok(Stage::Join(join)) => assert_eq!(join.matching, Some(want), "{query}"),
                other => panic!("{query}: {other:?}"),
            }
        }
        for query in [
            "sum(rate(a[5m]) + rate(b[5m]))",
            "sum(rate(a[5m]) + ignoring () rate(b[5m]))",
        ] {
            assert_eq!(join_of(query, &[]).matching, None, "{query}");
        }
        assert_eq!(
            verdict_of_query("sum(rate(a[5m]) + fill(0) rate(b[5m]))", &[]).map(|n| n.kind),
            Err(NodeDecline::Matching),
            "fill"
        );
        assert_eq!(
            verdict_of_query("sum(rate(a[5m]) % on (i) rate(b[5m]))", &[]).map(|n| n.kind),
            Err(NodeDecline::Operator)
        );
    }
}
