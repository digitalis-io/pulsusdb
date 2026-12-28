//! Issues #549 and #579: the aggregate nodes the database answers —
//! eligibility, group assignment, and the reading of the
//! statements' rows back into each node's answer. A selector's `offset` or
//! `@` is its grid's ([`Grid`], step P7b).
//!
//! Two shapes, at any node of the query:
//!
//! - **shape B** (#549, #989): `sum`/`avg`/`min`/`max`/`count`/`group`/
//!   `stddev`/`stdvar`/`quantile` over a plain instant selector, one run
//!   statement;
//! - **shape A** (#579, #989): the same nine over `rate`/`irate`/`increase`
//!   of a plain range selector, one statement per node, returning one row
//!   per group per step.
//!
//! # Where the decision is taken
//!
//! ```text
//! query_inner
//!   |-- plan = pulsus_promql::plan(expr, params)
//!   |-- grouped::node_verdicts(&plan, &plan_params, &cfg)
//!   |     PURE, before the fetch loop. Every Aggregate node over a
//!   |     selector or a range function, with a PushShape or the
//!   |     NodeDecline that names why not. The flag is on.
//!   `-- the phase-1 loop, for each selector a pushed node owns
//!         resolution = resolver.resolve_labelled(...)   <- the ONE resolve
//!         shape::choose (shape B): the naming's list, after any split
//!           lookup, is the members; a lookup -> the lookup inside the
//!           statement (P4a2)
//!         grouped::decide (shape B): gids from the members
//!         grouped::decide_range (shape A)
//!           any resolution -> the node's statements read the selector's
//!                             ID statement; the resolution only says how
//!                             many series there are, when it knows
//!         Ok  -> render the node's statements, skip the chunk builders
//!         Err -> fall through with the SAME resolution
//! ```
//!
//! The evaluator then takes each pushed node's vector at every step from
//! `SeriesData::pushed` and evaluates nothing below it; every other node
//! is evaluated over the pushed nodes' results as before.
//!
//! [`node_verdicts`] is the **sole owner** of the overflow guard and of
//! the feature flag: [`decide`] and [`decide_range`] re-check neither,
//! and neither statement builder re-checks either.
//!
//! # Where the group key is computed
//!
//! Shape B over a listed selector: a group id is assigned here, in this process, by
//! [`pulsus_promql::group_key_of`] — the same function the evaluator's
//! own aggregation uses, so the pushed route cannot partition series
//! differently from the unpushed one. `by`, `without` and bare therefore
//! produce byte-identical statement text for the same assignment and
//! [`RunForm`]; only the `gids` array moves. (The label-index statement
//! sets the key in SQL.)
//!
//! Shape A (issue #579 part 3): the statement computes each series' group
//! key from its stored labels, by `group_key_of`'s rule
//! ([`super::render::grouped::group_key_expression`]), and each row carries
//! its group's labels, so no ID list reaches the statement whatever the
//! series count.
//!
//! # Every shape B node is pushed
//!
//! Issue #989 step P4a: whatever its series per group. A run ends where
//! the group's answer changes, so what a statement returns is how often
//! that happens, which the series and group counts do not determine.
//!
//! Rows ARE bounded either way: every run boundary is a sample's coverage
//! opening or closing, so a sample can begin at most two runs and
//! `pushed_rows <= 2 * raw_rows`. Bytes are not — the run row is wider
//! than a sample row and the wire size depends on framing.
//!
//! # What the charge counts
//!
//! The pushed route charges the per-statement **partial run rows** it
//! materialises, per row, inside the same drain loop and against the same
//! query-wide `SampleBudget` the unpushed route uses. That is a different
//! number from the source rows ClickHouse read, and deliberately so: the
//! budget's own contract is the query's total *materialized* rows, and
//! what this path materialises is runs. Owner ruling, 2026-09-17.

use std::collections::HashMap;
use std::sync::Arc;

use pulsus_promql::eval::binop;
use pulsus_promql::eval::functions::valid_quantile;
use pulsus_promql::{
    AggOp, Annotations, CancelToken, Grouping, InstantSample, Labels, PlanExpr, PlanParams,
    PromqlError, PushedNode, QueryPlan, SelectorId, group_key_of,
};

use pulsus_model::{Fingerprint, LabelSet};

/// P4r: how a range run statement turns its members' readings into runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunForm {
    /// Each reading copied onto every chart point it covers, then grouped
    /// per point: any group size.
    PerPoint,
    /// One row a reading that reaches a chart point, equal neighbours
    /// merged per group: every group has exactly one member.
    PerSeries,
}

impl RunForm {
    /// The one decision of a run statement's form: `PerSeries` when every
    /// one of `groups` holds exactly one of `members`.
    pub fn of(members: usize, groups: usize) -> Self {
        if every_group_one_member(members, groups) {
            RunForm::PerSeries
        } else {
            RunForm::PerPoint
        }
    }
}

/// P4a2: a count a run form is judged over: a number here, a statement's
/// column in `render::grouped`. `B` is what a comparison of two counts is.
pub trait MemberCounts {
    type Comparison;
    fn positive(&self) -> Self::Comparison;
    fn equals(&self, other: &Self) -> Self::Comparison;
    fn and(left: Self::Comparison, right: Self::Comparison) -> Self::Comparison;
}

/// P4a2: the one definition of "every group has exactly one member, and
/// there is one", over numbers or statement columns.
pub fn every_group_one_member<C: MemberCounts>(members: C, groups: C) -> C::Comparison {
    C::and(members.positive(), members.equals(&groups))
}

impl MemberCounts for usize {
    type Comparison = bool;
    fn positive(&self) -> bool {
        *self > 0
    }
    fn equals(&self, other: &Self) -> bool {
        self == other
    }
    fn and(left: bool, right: bool) -> bool {
        left && right
    }
}

/// How a run statement answers an aggregation over a plain selector.
///
/// `min`, `max`, `count` and `group` of the readings themselves are
/// answered whatever the members hold. `sum` and `avg` (issue #989 step
/// P5a), `stddev`, `stdvar` and `quantile` (step P6a), and every op over
/// readings a number was applied to (step P5c), are the evaluator's own fold
/// over float members; a node whose rows show a histogram member is
/// discarded and its selector read in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupedOp {
    Min,
    Max,
    Count,
    Group,
    Fold(RangeAggOp),
}

impl GroupedOp {
    /// P4b: whether this op's runs carry flags (a float member, a
    /// histogram member): `count` and `group` carry none. The one rule the
    /// run statements' renderer and every run decoder read.
    pub fn carries_flags(self) -> bool {
        !matches!(self, GroupedOp::Count | GroupedOp::Group)
    }

    /// Issue #989 step P5a: the fold this op's value is, over the members'
    /// values in member order: shape A's own. `None` for an op an aggregate
    /// function answers. An op with a fold has no answer over a histogram
    /// member, which is why its node may be read in instead.
    pub fn fold(self) -> Option<RangeAggOp> {
        match self {
            GroupedOp::Fold(fold) => Some(fold),
            GroupedOp::Min | GroupedOp::Max | GroupedOp::Count | GroupedOp::Group => None,
        }
    }

    /// The one place that says how a run statement answers `op` with its
    /// parameter, for the ops [`RangeAggOp::of`] says the database computes.
    /// `stepped`: numbers are applied to the readings first (step P5c). A
    /// number may drop a histogram, scale it or raise an annotation, so such
    /// a node answers over float members alone: by the fold, whatever the op.
    fn of(op: AggOp, param: Option<&PlanExpr>, stepped: bool) -> Option<Self> {
        Some(match RangeAggOp::of(op, param)? {
            RangeAggOp::Min if !stepped => GroupedOp::Min,
            RangeAggOp::Max if !stepped => GroupedOp::Max,
            RangeAggOp::Count if !stepped => GroupedOp::Count,
            RangeAggOp::Group if !stepped => GroupedOp::Group,
            fold => GroupedOp::Fold(fold),
        })
    }

    /// The name the ignored-histogram info annotation carries — the
    /// `Min`/`Max` arms of `pulsus-promql`'s own
    /// `ignored_in_aggregation_name`. `Count`/`Group` raise no
    /// annotation at all: they count a histogram member rather than
    /// ignoring it, so they have nothing to report. A fold's node with a
    /// histogram member never answers from its runs.
    fn ignored_in_aggregation_name(self) -> Option<&'static str> {
        match self {
            GroupedOp::Min => Some("min"),
            GroupedOp::Max => Some("max"),
            GroupedOp::Count | GroupedOp::Group | GroupedOp::Fold(_) => None,
        }
    }
}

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
    pub lookback_ms: i64,
    /// How much later than its window's end a point is answered: the
    /// selector's offset. `None` when the one window answers every step of a
    /// range query (`@`).
    pub later_ms: Option<i64>,
}

impl Grid {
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

/// One partial run, as the reader holds it: a stretch of consecutive grid
/// indices over which one group's answer from ONE statement does not
/// change.
///
/// `flags` is `None` for `count`/`group`, whose templates carry no flags
/// column — the distinction is the row shape's, not a sentinel value.
#[derive(Debug, Clone, Copy)]
pub struct Run {
    pub gid: u32,
    pub gi_start: u32,
    pub gi_end: u32,
    pub agg: f64,
    pub flags: Option<u8>,
}

/// The run flags' two bits: a float member, a histogram member. The run
/// statements write them and every reader of a run tests them.
pub const FLOAT_FLAG: u8 = 1;
pub const HIST_FLAG: u8 = 2;

/// Whether a run holds a histogram member: the one reader of [`HIST_FLAG`].
fn holds_histogram(run: &Run) -> bool {
    run.flags.is_some_and(|flags| flags & HIST_FLAG != 0)
}

/// Issue #989 step P5a: whether any of a node's runs holds a histogram
/// member.
pub fn hold_histograms(runs: &[Run]) -> bool {
    runs.iter().any(holds_histogram)
}

/// What [`node_verdicts`] establishes for a shape-B node without looking
/// at any resolution.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupedShape {
    pub op: GroupedOp,
    /// Step P5c: the numbers applied to each reading before `op`.
    pub steps: ScalarSteps,
    pub selector: SelectorId,
    /// The selector's one concrete metric name, or `None` for a selector
    /// with no concrete name (issue #579 part 2). [`decide`] reads each
    /// member's own name into the group key's name channel.
    pub metric_name: Option<String>,
    pub grouping: Option<Grouping>,
    pub grid: Grid,
    /// The aggregated inner expression's start byte offset — the position
    /// `aggregate_reduce` gives its ignored-histogram info annotation
    /// (`e.Expr.PositionRange()`).
    pub expr_pos: usize,
    /// `true` for an instant query, whose answer is a vector; `false` for
    /// a range query, whose answer is a matrix.
    pub instant: bool,
}

/// What [`decide`] establishes once the resolution is in hand.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupedPush {
    pub op: GroupedOp,
    /// As [`GroupedShape::steps`].
    pub steps: ScalarSteps,
    pub selector: SelectorId,
    pub metric_name: Option<String>,
    /// In member order, `(metric_name, fingerprint)`: the order the run
    /// statement's NaN payload rule folds in.
    pub fingerprints: Vec<Fingerprint>,
    /// Parallel to `fingerprints`: `gids[i]` is the group id of
    /// `fingerprints[i]`.
    pub gids: Vec<u32>,
    /// Indexed by group id — the output identity of each group.
    pub groups: Vec<(Labels, Option<String>)>,
    pub grid: Grid,
    pub expr_pos: usize,
    pub instant: bool,
}

impl GroupedPush {
    /// P4r: this node's run statement form, by [`RunForm::of`].
    pub fn run_form(&self) -> RunForm {
        RunForm::of(self.fingerprints.len(), self.groups.len())
    }
}

/// Issue #904: past this many series × steps a node listing more than
/// [`SPLIT_LISTED_NODES`] members takes today's route (part 1's rule; #579
/// split nodes by time here until #904 part 3).
pub const LISTED_SPLIT_SERIES_STEPS: usize = 1_048_576;

/// Issue #904: the server's `max_ast_elements` default; see [`LISTED_SPLIT_SERIES_STEPS`].
pub const SPLIT_LISTED_NODES: usize = 50_000;

/// Issue #579: the aggregations shape A answers in the database.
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

/// Issue #579: the range functions shape A computes in the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushedRangeFn {
    Rate,
    Irate,
    Increase,
}

/// Issue #579 part 4: where a selector's rows come from, decided once in
/// `query_inner` after the range is rounded: `Level` when today's code
/// reads it from a rollup level by that route, `Raw` otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Arm {
    Raw,
    Level(super::rollup::Route),
}

/// Issue #579: what [`pushed_nodes`] establishes for a shape-A node — an
/// aggregation over `rate`/`irate`/`increase` of a plain range selector.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeShape {
    pub op: RangeAggOp,
    /// Step P5c: the numbers applied to each series' value before `op`.
    pub steps: ScalarSteps,
    pub func: PushedRangeFn,
    pub selector: SelectorId,
    pub metric_name: Option<String>,
    pub grouping: Option<Grouping>,
    /// The selector's grid. `lookback_ms` is carried but unused: a range
    /// function's window is `range_ms`.
    pub grid: Grid,
    pub range_ms: i64,
    pub instant: bool,
    /// Part 4: the selector's arm. Issue #18 part 2a: any level (D5).
    pub arm: Arm,
}

/// Issue #579 part 4: one side of a shape-C node, `rate`/`increase`/`irate`
/// of a plain concrete-name selector.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinSide {
    pub func: PushedRangeFn,
    pub selector: SelectorId,
    pub metric_name: String,
    pub range_ms: i64,
    /// A rounded `increase`'s `asked / read`, the evaluator's own factor.
    pub scale: Option<f64>,
    pub arm: Arm,
    /// The side's own grid (issue #989 step P7b).
    pub grid: Grid,
}

/// Issue #579 part 4: shape C, an aggregation over a one-to-one `R1 op R2`.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinShape {
    pub op: RangeAggOp,
    pub grouping: Option<Grouping>,
    pub bin: JoinOp,
    pub bool_modifier: bool,
    pub lhs: JoinSide,
    pub rhs: JoinSide,
    /// Part 5: `None` for the default matching (S3b); the node's `on`,
    /// `ignoring` and `group_*` otherwise (S3c).
    pub matching: Option<MatchSpec>,
}

impl JoinShape {
    /// Issue #989 step 9b-3: the operands in the order a join's sides are
    /// listed, staged and rendered in: left, then right.
    pub fn sides(&self) -> [&JoinSide; 2] {
        [&self.lhs, &self.rhs]
    }

    /// Issue #989 step P7b: the node's grid: that of its first side that is
    /// not pinned, or, when both are, of its first.
    pub fn grid(&self) -> Grid {
        let (lhs, rhs) = (self.lhs.grid, self.rhs.grid);
        if lhs.is_pinned() && !rhs.is_pinned() {
            rhs
        } else {
            lhs
        }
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
            pulsus_promql::Group::Left(i) | pulsus_promql::Group::Right(i) => Some(i),
        }
    }

    /// `(many, one)` of the written operands `(lhs, rhs)`.
    pub fn many_one<T>(&self, lhs: T, rhs: T) -> (T, T) {
        if self.one_is_left() {
            (rhs, lhs)
        } else {
            (lhs, rhs)
        }
    }
}

/// Issue #579: the kinds of node the database answers.
#[derive(Debug, Clone, PartialEq)]
pub enum PushKind {
    /// Shape A: plan section 3.1.
    Range(RangeShape),
    /// Shape B: issue #549's grouped instant read, at any node.
    Instant(GroupedShape),
    /// Shape C: part 4. Boxed: each side has its own grid (step P7b), and
    /// a node of another kind does not hold it.
    Join(Box<JoinShape>),
}

/// Issue #579: one `Aggregate` node the database can answer, keyed by its
/// `self_pos` — the key the evaluator looks the answer up by.
#[derive(Debug, Clone, PartialEq)]
pub struct PushShape {
    pub self_pos: usize,
    pub kind: PushKind,
}

impl PushShape {
    /// The first selector under this node: shape C's left side.
    pub fn selector(&self) -> SelectorId {
        match &self.kind {
            PushKind::Range(r) => r.selector,
            PushKind::Instant(g) => g.selector,
            PushKind::Join(j) => j.lhs.selector,
        }
    }

    /// Every selector under this node, in written order, without
    /// allocating: a join's left side then its right, else the one
    /// selector.
    pub fn selector_ids(&self) -> impl Iterator<Item = SelectorId> + '_ {
        let (first, rhs) = match &self.kind {
            PushKind::Join(j) => {
                let [lhs, rhs] = j.sides();
                (lhs.selector, Some(rhs.selector))
            }
            _ => (self.selector(), None),
        };
        std::iter::once(first).chain(rhs)
    }

    /// Every selector under this node, in written order.
    pub fn selectors(&self) -> Vec<SelectorId> {
        self.selector_ids().collect()
    }
}

/// Issue #579: why an `Aggregate` node over a selector or a range
/// function is not pushed, decided from the plan alone. The numbers are
/// the design's named fallbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeDecline {
    /// F1: an aggregation neither shape answers over this child.
    Aggregation,
    /// F2: a range function other than `rate`, `irate` or `increase`.
    RangeFunction,
    /// F3: the selector is not plain — a subquery source,
    /// `anchored`/`smoothed`, the `info()` family, histogram statistics,
    /// or no single concrete metric name.
    Selector,
    /// F4: `by (__name__)` over a range function.
    NameGrouping,
    /// F8: the grid arithmetic would overflow in the database.
    GridOverflow,
    /// Part 4, D6: the operator of shape C, or of a number inside the
    /// aggregate, is not `+ - * /` or a comparison.
    Operator,
    /// Part 4, D7: shape C names `on`, `ignoring (…)`, `group_*` or `fill`.
    Matching,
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

/// Issue #989 step P5c: the numbers applied to each member's value before it
/// is aggregated, in the order they are applied: `(x / 1024) / 1024`.
/// `render::grouped::stepped` writes them. Most nodes have none, which holds
/// nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct ScalarSteps(Option<Arc<Vec<ScalarStep>>>);

impl ScalarSteps {
    pub const NONE: ScalarSteps = ScalarSteps(None);

    pub fn of(steps: Vec<ScalarStep>) -> Self {
        ScalarSteps((!steps.is_empty()).then(|| Arc::new(steps)))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    pub fn iter(&self) -> impl Iterator<Item = &ScalarStep> {
        self.0.iter().flat_map(|steps| steps.iter())
    }

    /// Whether the evaluator drops the series' name for them.
    pub fn drops_name(&self) -> bool {
        self.iter().any(|step| step.drops_name)
    }
}

/// Issue #989 step P5c: what an aggregate is over: `leaf`, and the numbers
/// applied to its value, or the decline for an operator no statement
/// computes.
struct Operand<'e> {
    leaf: &'e PlanExpr,
    steps: Result<ScalarSteps, NodeDecline>,
}

impl<'e> Operand<'e> {
    /// The one reader of an aggregate's child. A binary expression with a
    /// number on one side is a step over the other; one with a number on
    /// neither side, or on both, is a leaf.
    fn of(expr: &'e PlanExpr) -> Self {
        let mut leaf = expr;
        let mut steps = Vec::new();
        let mut declined = None;
        while let PlanExpr::Binary {
            op: bin,
            lhs,
            rhs,
            bool_modifier,
            ..
        } = leaf
        {
            let (number, number_on_left, inner) = match (constant_of(lhs), constant_of(rhs)) {
                (None, Some(number)) => (number, false, lhs),
                (Some(number), None) => (number, true, rhs),
                (None, None) | (Some(_), Some(_)) => break,
            };
            match JoinOp::of(*bin) {
                Ok(op) => steps.push(ScalarStep {
                    op,
                    number,
                    number_on_left,
                    bool_modifier: *bool_modifier,
                    drops_name: binop::vector_scalar_drops_name(*bin, *bool_modifier),
                }),
                Err(decline) => declined = Some(decline),
            }
            leaf = inner;
        }
        // Read from the outside in; applied from the inside out.
        steps.reverse();
        Operand {
            leaf,
            steps: match declined {
                Some(decline) => Err(decline),
                None => Ok(ScalarSteps::of(steps)),
            },
        }
    }

    /// Whether a number is applied to the leaf's value.
    fn stepped(&self) -> bool {
        !matches!(&self.steps, Ok(steps) if steps.is_empty())
    }
}

/// Issue #989 step P5c: the number `expr` is at every step: a literal, or
/// arithmetic between such numbers, worked out by the evaluator's own
/// function. `time()`, `scalar(…)` and `pi()` are not read as one.
fn constant_of(expr: &PlanExpr) -> Option<f64> {
    match expr {
        PlanExpr::Scalar(number) => Some(*number),
        PlanExpr::Binary { op, lhs, rhs, .. } => {
            binop::scalar_scalar(*op, constant_of(lhs)?, constant_of(rhs)?)
        }
        _ => None,
    }
}

/// Issue #579: a shape-A node the database answers. Part 3: its
/// statements read the selector's ID statement and compute the groups
/// themselves, so nothing here depends on the resolution.
#[derive(Debug, Clone, PartialEq)]
pub struct RangePush {
    pub op: RangeAggOp,
    pub func: PushedRangeFn,
    pub selector: SelectorId,
    /// The selector's one metric name, when it has one: the members'
    /// label rows are read in that name's key range.
    pub metric_name: Option<String>,
    pub grouping: Option<Grouping>,
    pub grid: Grid,
    pub range_ms: i64,
    /// Issue #989 step P8a: the series its statement numbers, whose groups its
    /// rows' numbers are of; `None` for a join.
    pub table: Option<std::sync::Arc<super::series_table::SeriesTable>>,
}

/// Issue #579: a shape-A node's rows, read back.
#[derive(Debug, Clone)]
pub enum RangeOutcome {
    /// The node's answer.
    Node(PushedNode),
    /// The sentinel row counted this many histogram samples in the
    /// window (F6): the answer is discarded and the selector is fetched
    /// as it is without the push.
    Histograms(u64),
}

/// Issue #579: every `Aggregate` node over a selector or a range function,
/// in written order, with its verdict. Nodes inside a subquery are not
/// visited: a subquery evaluates its inner expression on its own grid.
pub fn node_verdicts(
    plan: &QueryPlan,
    params: &PlanParams,
    push: bool,
    arms: &HashMap<SelectorId, Arm>,
) -> Vec<(usize, Result<PushShape, NodeDecline>)> {
    // The switch is read HERE and nowhere else in this module or in
    // `render::grouped`.
    if !push {
        return Vec::new();
    }
    let mut out = Vec::new();
    walk(&plan.root, plan, params, arms, &mut out);
    out
}

/// Visits `parent` and its children in written order. A node that is pushed
/// is not descended into: everything below it is the database's.
fn walk(
    parent: &PlanExpr,
    plan: &QueryPlan,
    params: &PlanParams,
    arms: &HashMap<SelectorId, Arm>,
    out: &mut Vec<(usize, Result<PushShape, NodeDecline>)>,
) {
    if let PlanExpr::Aggregate {
        op,
        expr,
        param,
        grouping,
        expr_pos,
        self_pos,
        ..
    } = parent
        && let Some(verdict) = verdict_of(
            *op,
            expr,
            param.as_deref(),
            grouping.as_ref(),
            *expr_pos,
            plan,
            params,
            arms,
        )
    {
        let pushed = verdict.is_ok();
        out.push((
            *self_pos,
            verdict.map(|kind| PushShape {
                self_pos: *self_pos,
                kind,
            }),
        ));
        if pushed {
            return;
        }
    }
    for child in children(parent) {
        walk(child, plan, params, arms, out);
    }
}

/// A node's children in written order. **No `_` arm**, so a new
/// [`PlanExpr`] variant fails to compile here. A subquery's inner
/// expression is deliberately not a child: it is evaluated on the
/// subquery's own grid, never the request's.
fn children(parent: &PlanExpr) -> Vec<&PlanExpr> {
    match parent {
        PlanExpr::Selector(_)
        | PlanExpr::Time
        | PlanExpr::Scalar(_)
        | PlanExpr::StringLiteral(_)
        | PlanExpr::RangeVector { .. }
        | PlanExpr::RangeFn { .. }
        | PlanExpr::OverTime { .. }
        | PlanExpr::AbsentOverTime { .. } => Vec::new(),
        PlanExpr::OverTimeParam { args, .. } | PlanExpr::ScalarFn { args, .. } => {
            args.iter().map(Box::as_ref).collect()
        }
        PlanExpr::Absent { arg, .. }
        | PlanExpr::Sort { arg, .. }
        | PlanExpr::SortByLabel { arg, .. }
        | PlanExpr::LabelReplace { arg, .. }
        | PlanExpr::LabelJoin { arg, .. }
        | PlanExpr::HistogramAccessor { arg, .. }
        | PlanExpr::Timestamp { arg, .. }
        | PlanExpr::ScalarOf { arg }
        | PlanExpr::VectorOf { arg } => vec![arg.as_ref()],
        PlanExpr::HistogramQuantile { quantile, expr, .. } => vec![quantile, expr],
        PlanExpr::HistogramQuantiles {
            expr, quantiles, ..
        } => std::iter::once(expr.as_ref())
            .chain(quantiles.iter().map(Box::as_ref))
            .collect(),
        PlanExpr::HistogramFraction {
            lower, upper, expr, ..
        } => vec![lower, upper, expr],
        PlanExpr::Aggregate { expr, param, .. } => std::iter::once(expr.as_ref())
            .chain(param.iter().map(Box::as_ref))
            .collect(),
        PlanExpr::CountValues { expr, .. } => vec![expr.as_ref()],
        PlanExpr::Binary { lhs, rhs, .. } | PlanExpr::SetOp { lhs, rhs, .. } => vec![lhs, rhs],
        PlanExpr::MathFn {
            arg, scalar_args, ..
        } => std::iter::once(arg.as_ref())
            .chain(scalar_args.iter().map(Box::as_ref))
            .collect(),
        PlanExpr::DateFn { arg, .. } => arg.iter().map(Box::as_ref).collect(),
        PlanExpr::Info { base, .. } => vec![base.as_ref()],
    }
}

/// The verdict on one `Aggregate` node, or `None` when its child is
/// neither a selector nor a range function — not a candidate for either
/// shape, so there is nothing to report.
#[allow(clippy::too_many_arguments)]
fn verdict_of(
    op: AggOp,
    expr: &PlanExpr,
    param: Option<&PlanExpr>,
    grouping: Option<&Grouping>,
    expr_pos: usize,
    plan: &QueryPlan,
    params: &PlanParams,
    arms: &HashMap<SelectorId, Arm>,
) -> Option<Result<PushKind, NodeDecline>> {
    let operand = Operand::of(expr);
    let stepped = operand.stepped();
    match operand.leaf {
        // Shape B: issue #549's checks, at any node.
        PlanExpr::Selector(id) => {
            let Some(op) = GroupedOp::of(op, param, stepped) else {
                return Some(Err(NodeDecline::Aggregation));
            };
            let sel = plan.selectors.iter().find(|s| s.id == *id)?;
            let Some(metric_name) = plain_metric_name(sel).filter(|_| sel.range_ms.is_none())
            else {
                return Some(Err(NodeDecline::Selector));
            };
            let steps = match operand.steps {
                Ok(steps) => steps,
                Err(decline) => return Some(Err(decline)),
            };
            let Some(grid) = grid_of(sel, params) else {
                return Some(Err(NodeDecline::GridOverflow));
            };
            Some(Ok(PushKind::Instant(GroupedShape {
                op,
                steps,
                selector: *id,
                metric_name,
                grouping: grouping.cloned(),
                grid,
                expr_pos,
                instant: params.step_ms == 0,
            })))
        }
        // Shape A.
        PlanExpr::RangeFn { func, source, .. } => {
            let Some(op) = RangeAggOp::of(op, param) else {
                return Some(Err(NodeDecline::Aggregation));
            };
            let Some(func) = PushedRangeFn::of(*func) else {
                return Some(Err(NodeDecline::RangeFunction));
            };
            let pulsus_promql::plan::RangeSource::Selector(id) = source else {
                return Some(Err(NodeDecline::Selector));
            };
            let sel = plan.selectors.iter().find(|s| s.id == *id)?;
            let (Some(metric_name), Some(range_ms)) = (plain_metric_name(sel), sel.range_ms) else {
                return Some(Err(NodeDecline::Selector));
            };
            // The output's name channel is the group key's, which the gid
            // does not carry.
            if by_name(grouping) {
                return Some(Err(NodeDecline::NameGrouping));
            }
            let steps = match operand.steps {
                Ok(steps) => steps,
                Err(decline) => return Some(Err(decline)),
            };
            let arm = arm_of(arms, *id);
            let Some(grid) = range_grid_of(sel, params, range_ms) else {
                return Some(Err(NodeDecline::GridOverflow));
            };
            Some(Ok(PushKind::Range(RangeShape {
                op,
                steps,
                func,
                selector: *id,
                metric_name,
                grouping: grouping.cloned(),
                grid,
                range_ms,
                instant: params.step_ms == 0,
                arm,
            })))
        }
        // Shape C (part 4): conditions D1 to D8 of plan section 4, in
        // that order. A child other than two range functions, or a number
        // applied to their result, is not a candidate.
        PlanExpr::Binary { .. } if stepped => None,
        PlanExpr::Binary {
            op: bin,
            lhs,
            rhs,
            bool_modifier,
            matching,
            group,
            fill,
            ..
        } => {
            let (
                PlanExpr::RangeFn {
                    func: lf,
                    source: ls,
                    ..
                },
                PlanExpr::RangeFn {
                    func: rf,
                    source: rs,
                    ..
                },
            ) = (lhs.as_ref(), rhs.as_ref())
            else {
                return None;
            };
            let Some(op) = RangeAggOp::of(op, param) else {
                return Some(Err(NodeDecline::Aggregation));
            };
            let (Some(lf), Some(rf)) = (PushedRangeFn::of(*lf), PushedRangeFn::of(*rf)) else {
                return Some(Err(NodeDecline::RangeFunction));
            };
            let mut sides = Vec::with_capacity(2);
            let mut fits = true;
            for (func, source) in [(lf, ls), (rf, rs)] {
                let pulsus_promql::plan::RangeSource::Selector(id) = source else {
                    return Some(Err(NodeDecline::Selector));
                };
                let sel = plan.selectors.iter().find(|s| s.id == *id)?;
                let (Some(Some(metric_name)), Some(range_ms)) =
                    (plain_metric_name(sel), sel.range_ms)
                else {
                    return Some(Err(NodeDecline::Selector));
                };
                let grid = range_grid_of(sel, params, range_ms);
                fits &= grid.is_some();
                sides.extend(grid.map(|grid| JoinSide {
                    func,
                    selector: *id,
                    metric_name,
                    range_ms,
                    scale: increase_scale(func, sel),
                    arm: arm_of(arms, *id),
                    grid,
                }));
            }
            if by_name(grouping) {
                return Some(Err(NodeDecline::NameGrouping));
            }
            let bin = match JoinOp::of(*bin) {
                Ok(b) => b,
                Err(d) => return Some(Err(d)),
            };
            // Part 5, D7a: `fill` stays in the process.
            if *fill != pulsus_promql::FillValues::default() {
                return Some(Err(NodeDecline::Matching));
            }
            // D7b: the default matching is part 4's S3b; D7c: any other
            // `on`, `ignoring` or `group_*` is S3c.
            let match_spec = (matching.on
                || !matching.labels.is_empty()
                || *group != pulsus_promql::Group::OneToOne)
                .then(|| MatchSpec {
                    on: matching.on,
                    labels: matching.labels.clone(),
                    group: group.clone(),
                });
            if !fits {
                return Some(Err(NodeDecline::GridOverflow));
            }
            let rhs = sides.pop()?;
            let lhs = sides.pop()?;
            Some(Ok(PushKind::Join(Box::new(JoinShape {
                op,
                grouping: grouping.cloned(),
                bin,
                bool_modifier: *bool_modifier,
                lhs,
                rhs,
                matching: match_spec,
            }))))
        }
        PlanExpr::OverTime { .. } | PlanExpr::OverTimeParam { .. } => {
            Some(Err(if RangeAggOp::of(op, param).is_some() {
                NodeDecline::RangeFunction
            } else {
                NodeDecline::Aggregation
            }))
        }
        _ => None,
    }
}

/// D4: `by (__name__)`, whose output name the statement's group key does
/// not carry; P4a2: the one test of whether a statement-R-fed node keeps
/// the name in its key.
pub(super) fn by_name(grouping: Option<&Grouping>) -> bool {
    grouping.is_some_and(Grouping::keeps_name)
}

/// A selector's arm; one the caller did not decide is `Raw`.
fn arm_of(arms: &HashMap<SelectorId, Arm>, id: SelectorId) -> Arm {
    arms.get(&id).cloned().unwrap_or(Arm::Raw)
}

/// A rounded `increase`'s factor, `asked / read`: the evaluator's own
/// ([`pulsus_promql::SelectorSpec::written_scale`]). `None` for every other
/// function and an unrounded range.
pub fn increase_scale(func: PushedRangeFn, sel: &pulsus_promql::SelectorSpec) -> Option<f64> {
    match func {
        PushedRangeFn::Increase => sel.range_ms.and_then(|read_ms| sel.written_scale(read_ms)),
        _ => None,
    }
}

/// `None` when the selector is not PLAIN: an enclosing subquery, the
/// `info()` family, a histogram-stats reduction, either extended-range
/// modifier, or a concrete name that also carries `__name__` matchers. An
/// `offset` or an `@` is its grid's ([`grid_of`]). Otherwise its concrete
/// name, or `Some(None)` for a selector with no concrete name — a `__name__`
/// regex or label matchers only, which the multi-name fan-out resolves (issue
/// #579 part 2). The range is the caller's to check.
fn plain_metric_name(sel: &pulsus_promql::SelectorSpec) -> Option<Option<String>> {
    let name = sel.metric_name.clone();
    if (name.is_some() && !sel.name_matchers.is_empty())
        || sel.in_subquery
        || sel.info_family
        || sel.histogram_stats
        || sel.anchored
        || sel.smoothed
    {
        return None;
    }
    Some(name)
}

/// Issue #579 part 2: one series a pushed node aggregates — its ID, its
/// own metric name, and its labels.
#[derive(Debug, Clone, PartialEq)]
pub struct Member {
    pub fingerprint: Fingerprint,
    pub metric_name: String,
    pub labels: pulsus_model::LabelSet,
}

/// Issue #579 part 2: a listed concrete-name selector's members.
pub fn members_of(pairs: &[(Fingerprint, LabelSet)], metric_name: &str) -> Vec<Member> {
    pairs
        .iter()
        .map(|(fp, labels)| Member {
            fingerprint: *fp,
            metric_name: metric_name.to_string(),
            labels: labels.clone(),
        })
        .collect()
}

/// Issue #579 part 2: a multi-name selector's members, from the name-keyed
/// fan-out's groups.
pub fn members_of_groups(groups: &[super::labels::MetricSeriesGroup]) -> Vec<Member> {
    groups
        .iter()
        .flat_map(|group| {
            group.series.iter().map(|(fp, labels)| Member {
                fingerprint: *fp,
                metric_name: group.metric_name.clone(),
                labels: labels.clone(),
            })
        })
        .collect()
}

/// Issue #579: every `Aggregate` node the database can answer.
pub fn pushed_nodes(plan: &QueryPlan, params: &PlanParams, push: bool) -> Vec<PushShape> {
    node_verdicts(plan, params, push, &HashMap::new())
        .into_iter()
        .filter_map(|(_, v)| v.ok())
        .collect()
}

/// Issue #579: a shape-A node, pushed whatever the resolution. No
/// threshold: one row per group per step is fewer rows than the raw
/// samples for every grouping.
pub fn decide_range(
    shape: &RangeShape,
    table: std::sync::Arc<super::series_table::SeriesTable>,
) -> RangePush {
    RangePush {
        op: shape.op,
        func: shape.func,
        selector: shape.selector,
        metric_name: shape.metric_name.clone(),
        grouping: shape.grouping.clone(),
        grid: shape.grid,
        range_ms: shape.range_ms,
        table: Some(table),
    }
}

/// Issue #579 part 3: whether a shape-A row is the sentinel that counts
/// the window's histogram samples — the one key no series' labels make,
/// [`super::render::grouped::HISTOGRAM_SENTINEL_KEY`].
pub fn is_histogram_sentinel(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v.is_empty())
}

/// Issue #810 (D9): whether a row carries `hist_n`,
/// [`super::render::grouped::HIST_N_SENTINEL_KEY`].
pub fn is_hist_n_sentinel(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v == "hist_n")
}

/// Issue #904 part 6: whether a shape-A row carries a statement-R-fed
/// statement's series count, [`super::render::grouped::SERIES_SENTINEL_KEY`].
pub fn is_series_sentinel(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v == "series")
}

/// Issue #904 part 6: a shape-B node's push from the group keys its one
/// statement computed (`keys_json`, `toJSONString(keys)`, indexed by group
/// id) and its runs, `(gid, gi_start, gi_end, agg, flags)`. A key's
/// `__name__` pair is the group's name channel.
pub fn push_from_mem(
    shape: &GroupedShape,
    keys_json: &str,
    ids_json: Option<&str>,
    runs: Vec<(u32, u32, u32, f64, u8)>,
) -> Result<(GroupedPush, Vec<Run>), PromqlError> {
    // P4a2: the members' IDs in gid order, one a group: gid `i` is ID `i`.
    let fingerprints: Vec<Fingerprint> = match ids_json {
        None => Vec::new(),
        Some(text) => serde_json::from_str::<Vec<String>>(text)
            .map_err(|e| PromqlError::Unsupported {
                construct: format!("a pushed node's member IDs: {e}"),
            })?
            .iter()
            .map(|id| {
                id.parse::<u128>().map(Fingerprint::from_raw).map_err(|e| {
                    PromqlError::Unsupported {
                        construct: format!("a pushed node's member ID: {e}"),
                    }
                })
            })
            .collect::<Result<_, _>>()?,
    };
    let gids = (0..u32::try_from(fingerprints.len()).unwrap_or(u32::MAX)).collect();
    let keys: Vec<Vec<(String, String)>> =
        serde_json::from_str(keys_json).map_err(|e| PromqlError::Unsupported {
            construct: format!("a pushed node's group keys: {e}"),
        })?;
    let groups = keys
        .into_iter()
        .map(|pairs| {
            let mut name = None;
            let labels = pairs
                .into_iter()
                .filter_map(|(key, value)| {
                    if key == "__name__" {
                        name = Some(value);
                        None
                    } else {
                        Some((key, value))
                    }
                })
                .collect::<Vec<_>>();
            (Labels::new(labels), name)
        })
        .collect();
    // `min` and `max` carry their flags; `count` and `group` none.
    let flagged = shape.op.carries_flags();
    let runs = runs
        .into_iter()
        .map(|(gid, gi_start, gi_end, agg, flags)| Run {
            gid,
            gi_start,
            gi_end,
            agg,
            flags: flagged.then_some(flags),
        })
        .collect();
    Ok((
        GroupedPush {
            op: shape.op,
            steps: shape.steps.clone(),
            selector: shape.selector,
            metric_name: shape.metric_name.clone(),
            fingerprints,
            gids,
            groups,
            grid: shape.grid,
            expr_pos: shape.expr_pos,
            instant: shape.instant,
        },
        runs,
    ))
}

/// Issue #989 step 5.1: what a range row is, by its key: one of the four
/// sentinels, or a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeClass {
    /// P3-cut: a level statement's carrier, the built point its scan saw.
    Built(i64),
    HistSentinel,
    HistNSentinel,
    /// The series count, as a whole number.
    SeriesSentinel(u64),
    MatchSentinel,
    Value,
}

/// A range row's class, by its key, in the order `push_plain` tested them.
pub fn range_class(row: &super::grouped_rows::RangeAggRow) -> RangeClass {
    class_of_key(&row.gid, row.agg)
}

/// The one reading of a row's key into its class, for a range row and a
/// keyed statement's sentinel arm alike.
fn class_of_key(gid: &[(String, String)], agg: Option<f64>) -> RangeClass {
    if is_built_sentinel(gid) {
        // A point in milliseconds, written as a whole Float64.
        RangeClass::Built(agg.unwrap_or(0.0) as i64)
    } else if is_histogram_sentinel(gid) {
        RangeClass::HistSentinel
    } else if is_hist_n_sentinel(gid) {
        RangeClass::HistNSentinel
    } else if is_series_sentinel(gid) {
        // A count, so whole and non-negative.
        RangeClass::SeriesSentinel(agg.unwrap_or(0.0) as u64)
    } else if is_match_sentinel(gid) {
        RangeClass::MatchSentinel
    } else {
        RangeClass::Value
    }
}

/// Issue #989 step 5.1: what a keyed row is, by its arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyedClass {
    /// Arm 2: a group's key.
    Key,
    /// Arm 0: a data cell.
    Cell,
    /// Any other arm: a sentinel, read as a plain row of the class its key
    /// gives (P3-cut: the carrier is [`RangeClass::Built`]), decided here
    /// once and carried to [`RangeRows::push_plain_as`].
    Plain(RangeClass),
}

/// A keyed row's class, by its arm.
pub fn keyed_class(row: &super::grouped_rows::KeyedAggRow) -> KeyedClass {
    match row.arm {
        2 => KeyedClass::Key,
        0 => KeyedClass::Cell,
        _ => KeyedClass::Plain(class_of_key(&row.gid, row.agg)),
    }
}

/// P3-cut: whether a row is a level statement's carrier,
/// [`super::render::grouped::BUILT_SENTINEL_KEY`].
pub fn is_built_sentinel(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v == "built")
}

/// Issue #579 part 5: whether a row is S3c's matching sentinel,
/// [`super::render::grouped::MATCH_SENTINEL_KEY`].
pub fn is_match_sentinel(gid: &[(String, String)]) -> bool {
    matches!(gid, [(k, v)] if k.is_empty() && v == "match")
}

/// Issue #579: a shape-A node's rows read into the node's answer. `chunks`
/// is `(0, rows)` of the node's one statement, or empty. Each row's `gid`
/// is its group's labels; the groups are output in label order,
/// `aggregate_reduce`'s own.
/// Issue #989 step 1 (the OOM fix): one data cell of a pushed range node:
/// its group in the node's key table, its grid index and its value.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RangeCell {
    pub group: u32,
    pub gi: u32,
    pub value: f64,
}

/// Issue #989 step 1 (the OOM fix): a pushed range statement's rows, read
/// compactly as they arrive: a key table (group → one shared [`Labels`])
/// and one 16-byte [`RangeCell`] per data row, with the sentinels' counts.
/// A plain row interns its key on arrival and its own vector is dropped; a
/// keyed statement fills the table from its key rows. No row's labels are
/// kept or copied per row.
#[derive(Debug, Default)]
pub struct RangeRows {
    keys: HashMap<u32, Labels>,
    /// A plain row's key → its group, so a repeated key is one group.
    intern: HashMap<Vec<(String, String)>, u32>,
    cells: Vec<RangeCell>,
    histograms: f64,
    hist_n: f64,
    /// Issue #989 step P2: the first step, in grid order, at which the
    /// matching sentinel came, stored plus one.
    first_bad: Option<std::num::NonZeroU32>,
    /// P3-cut: the least point of the carrier rows that came.
    built: Option<i64>,
    /// A data row came with no value: refused when the node is read.
    null_agg: bool,
    /// Issue #989 step P8a: the runs of a statement written from stages, and
    /// each number's place among them.
    spans: Vec<pulsus_promql::Span>,
    places: Vec<(u32, std::ops::Range<u32>)>,
}

impl RangeRows {
    /// Takes one `gid, gi, agg` row: a sentinel's count, or a data cell in
    /// its key's group, the key interned the first time it is seen.
    pub fn push_plain(&mut self, row: super::grouped_rows::RangeAggRow) {
        let class = range_class(&row);
        self.push_plain_as(row, class);
    }

    /// Issue #989 step 5.1: [`Self::push_plain`] with the row's class
    /// already taken ([`range_class`]).
    pub fn push_plain_as(&mut self, row: super::grouped_rows::RangeAggRow, class: RangeClass) {
        match class {
            RangeClass::Built(b) => self.built = Some(self.built.map_or(b, |x| x.min(b))),
            RangeClass::HistSentinel => self.histograms += row.agg.unwrap_or(0.0),
            RangeClass::HistNSentinel => self.hist_n += row.agg.unwrap_or(0.0),
            RangeClass::SeriesSentinel(_) => {}
            RangeClass::MatchSentinel => {
                let at = std::num::NonZeroU32::new(row.gi.saturating_add(1));
                self.first_bad = self.first_bad.min(at).or(self.first_bad).or(at);
            }
            RangeClass::Value => {
                let Some(value) = row.agg else {
                    self.null_agg = true;
                    return;
                };
                let group = match self.intern.get(&row.gid) {
                    Some(g) => *g,
                    None => {
                        let group = self.intern.len() as u32;
                        self.keys
                            .insert(group, Labels::new(row.gid.iter().cloned()));
                        self.intern.insert(row.gid, group);
                        group
                    }
                };
                self.cells.push(RangeCell {
                    group,
                    gi: row.gi,
                    value,
                });
            }
        }
    }

    /// Issue #989 step P8a: takes one number's runs, or the facts, of a node
    /// of `points` steps.
    pub fn push_runs(&mut self, row: super::grouped_rows::RunsRow, points: u32) {
        use super::render::stages::{NODE_HISTOGRAMS, SCOPE_HISTOGRAMS};
        if row.sn == 0 {
            for (gi, value) in row.points {
                if gi == points {
                    self.built = Some(self.built.map_or(value as i64, |b| b.min(value as i64)));
                } else if gi == points + NODE_HISTOGRAMS {
                    self.histograms += value;
                } else if gi == points + SCOPE_HISTOGRAMS {
                    self.hist_n += value;
                }
            }
            return;
        }
        let first = self.spans.len() as u32;
        self.spans.extend(row.runs());
        self.places.push((row.sn, first..self.spans.len() as u32));
    }

    /// Takes one keyed row.
    pub fn push_keyed(&mut self, row: super::grouped_rows::KeyedAggRow) {
        let class = keyed_class(&row);
        self.push_keyed_as(row, class);
    }

    /// Issue #989 step 5.1: [`Self::push_keyed`] with the row's class
    /// already taken ([`keyed_class`]).
    pub fn push_keyed_as(&mut self, row: super::grouped_rows::KeyedAggRow, class: KeyedClass) {
        match class {
            KeyedClass::Key => {
                self.keys.insert(row.gx, Labels::new(row.gid));
            }
            KeyedClass::Cell => match row.agg {
                Some(value) => self.cells.push(RangeCell {
                    group: row.gx,
                    gi: row.gi,
                    value,
                }),
                None => self.null_agg = true,
            },
            KeyedClass::Plain(class) => self.push_plain_as(
                super::grouped_rows::RangeAggRow {
                    gid: row.gid,
                    gi: row.gi,
                    agg: row.agg,
                },
                class,
            ),
        }
    }

    /// The rows once every row has arrived: every data cell's group has a
    /// key.
    pub fn seal(self) -> Result<RangeRows, PromqlError> {
        if let Some(cell) = self
            .cells
            .iter()
            .find(|c| !self.keys.contains_key(&c.group))
        {
            return Err(PromqlError::Unsupported {
                construct: format!("a keyed row of group {} with no key", cell.group),
            });
        }
        Ok(self)
    }

    /// The histogram sentinel's count (F6).
    pub fn histograms(&self) -> f64 {
        self.histograms
    }

    /// `hist_n`'s count (issue #810, D9).
    pub fn hist_n(&self) -> f64 {
        self.hist_n
    }

    /// P3-cut: the least built point of the carrier rows that came, if any.
    pub fn built(&self) -> Option<i64> {
        self.built
    }

    /// Whether a step raised the vector match's error (part 5, F12).
    pub fn matched(&self) -> bool {
        self.first_bad.is_some()
    }

    /// Issue #989 step P2: the first grid index at which the matching
    /// sentinel came.
    pub fn first_bad(&self) -> Option<u32> {
        self.first_bad.map(|n| n.get() - 1)
    }

    /// No data cell and no count.
    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
            && self.histograms == 0.0
            && self.hist_n == 0.0
            && self.first_bad.is_none()
            && self.places.is_empty()
            && !self.null_agg
    }
}

/// P3-cut: the built point a level statement that ran reports: its
/// carrier's point, else `lo`, because its scan saw no run row.
pub fn observed(carrier: Option<i64>, lo: i64) -> i64 {
    carrier.unwrap_or(lo)
}

/// Issue #989 step 1 (the OOM fix): the node from compact rows, the one
/// decoder every pushed range statement's rows go through. Each step's
/// samples are in label order and share their group's one [`Labels`].
pub fn range_rows_node(
    push: &RangePush,
    rows: RangeRows,
    drop_name: bool,
    cancel: &CancelToken,
) -> Result<RangeOutcome, PromqlError> {
    if rows.null_agg {
        return Err(PromqlError::Unsupported {
            construct: "a NULL aggregate in a pushed node's row".to_string(),
        });
    }
    if rows.histograms > 0.0 {
        return Ok(RangeOutcome::Histograms(rows.histograms as u64));
    }
    let RangeRows {
        keys,
        cells,
        mut spans,
        mut places,
        ..
    } = rows;
    if let Some(table) = &push.table {
        let (start_ms, step_ms) = push.grid.answered();
        places.sort_unstable_by_key(|(sn, _)| *sn);
        spans.shrink_to_fit();
        let series = places
            .into_iter()
            .map(|(sn, place)| (table.group(sn), None, drop_name, place));
        return Ok(RangeOutcome::Node(PushedNode {
            start_ms,
            step_ms,
            answer: pulsus_promql::NodeAnswer::Spans(Box::new(pulsus_promql::SpanSeries::of_runs(
                push.grid.points,
                spans,
                series,
            ))),
            annotations: Annotations::new(),
        }));
    }
    let (start_ms, step_ms) = push.grid.answered();
    let points = push.grid.points as usize;
    // `aggregate_reduce`'s output order: by labels. The name is never part
    // of a shape-A key (F4).
    let mut order: Vec<u32> = keys.keys().copied().collect();
    order.sort_by(|a, b| keys[a].cmp(&keys[b]));
    let position: HashMap<u32, u32> = order
        .iter()
        .enumerate()
        .map(|(i, g)| (*g, i as u32))
        .collect();
    let mut by_step: Vec<Vec<(u32, u32, f64)>> = vec![Vec::new(); points];
    for (index, cell) in cells.into_iter().enumerate() {
        if index % 65_536 == 0 && cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let gi = cell.gi as usize;
        // Unreachable: `gi` is below the node's points.
        if gi >= points {
            continue;
        }
        let pos = *position
            .get(&cell.group)
            .ok_or_else(|| PromqlError::Unsupported {
                construct: format!("a keyed row of group {} with no key", cell.group),
            })?;
        by_step[gi].push((pos, cell.group, cell.value));
    }
    let mut steps = Vec::with_capacity(points);
    for (gi, mut cell) in by_step.into_iter().enumerate() {
        if gi % 1_024 == 0 && cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        cell.sort_by_key(|(pos, _, _)| *pos);
        let t_ms = start_ms + gi as i64 * step_ms;
        steps.push(
            cell.into_iter()
                .map(|(_, group, value)| InstantSample {
                    labels: keys[&group].clone(),
                    metric_name: None,
                    // The group's verdict is the OR of its members': a
                    // range function's, `true`; shape C's, its operator's
                    // (part 4, plan section 5.3).
                    drop_name,
                    t_ms,
                    v: value,
                    h: None,
                })
                .collect(),
        );
    }
    Ok(RangeOutcome::Node(PushedNode {
        start_ms,
        step_ms,
        answer: pulsus_promql::NodeAnswer::Steps(steps),
        annotations: Annotations::new(),
    }))
}

/// Issue #579: a shape-A node's rows, read back: `chunks` of `(first grid
/// index, rows)`, read through [`range_rows_node`].
pub fn range_node(
    push: &RangePush,
    chunks: Vec<(u32, Vec<super::grouped_rows::RangeAggRow>)>,
    drop_name: bool,
    cancel: &CancelToken,
) -> Result<RangeOutcome, PromqlError> {
    let mut rows = RangeRows::default();
    for (g0, chunk) in chunks {
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        for mut row in chunk {
            row.gi += g0;
            rows.push_plain(row);
        }
    }
    range_rows_node(push, rows, drop_name, cancel)
}

/// Issue #579: a shape-B node's runs, folded into the node's answer, held
/// as spans: one group at a time, its runs folded into one scratch row over
/// the cells they cover. Cancellation is checked once per run, before the
/// sort, and once per group.
pub fn instant_node(
    push: &GroupedPush,
    chunks: Vec<Vec<Run>>,
    cancel: &CancelToken,
) -> Result<PushedNode, PromqlError> {
    let mut annotations = Annotations::new();
    let points = push.grid.points as usize;
    let mut runs: Vec<Run> = if chunks.len() == 1 {
        chunks.into_iter().next().unwrap_or_default()
    } else {
        chunks.into_iter().flatten().collect()
    };
    let clip = |run: &Run| -> Option<(usize, usize)> {
        let lo = run.gi_start as usize;
        if lo >= points {
            return None;
        }
        let hi = (run.gi_end as usize).min(points - 1);
        (hi >= lo).then_some((lo, hi))
    };
    // Once per run, in arrival order: the cancellation check, and whether a
    // histogram member reached a grid point of a known group.
    let mut any_histogram_member = false;
    for run in &runs {
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        if (run.gid as usize) < push.groups.len() && clip(run).is_some() {
            any_histogram_member |= holds_histogram(run);
        }
    }
    // Stable: each group's runs keep their arrival order.
    runs.sort_by_key(|r| r.gid);
    let mut order: Vec<usize> = (0..push.groups.len()).collect();
    order.sort_by(|&a, &b| {
        let (la, na) = &push.groups[a];
        let (lb, nb) = &push.groups[b];
        (la, na).cmp(&(lb, nb))
    });
    // The group's verdict is its members', all alike.
    let drop_name = push.steps.drops_name();
    let mut row: Vec<Cell> = Vec::new();
    let mut out = pulsus_promql::SpanSeries::default();
    for group in order {
        if cancel.is_cancelled() {
            return Err(PromqlError::Cancelled);
        }
        let from = runs.partition_point(|r| (r.gid as usize) < group);
        let to = runs.partition_point(|r| (r.gid as usize) <= group);
        let rs = &runs[from..to];
        let (mut lo, mut hi) = (usize::MAX, 0usize);
        for run in rs {
            if let Some((low, high)) = clip(run) {
                lo = lo.min(low);
                hi = hi.max(high);
            }
        }
        if lo > hi {
            continue;
        }
        row.clear();
        row.resize(hi - lo + 1, EMPTY_CELL);
        for run in rs {
            if let Some((low, high)) = clip(run) {
                for cell in &mut row[low - lo..=high - lo] {
                    fold_one(push.op, cell, run);
                }
            }
        }
        let (labels, name) = &push.groups[group];
        out.series(labels.clone(), name.clone(), drop_name);
        for (offset, cell) in row.iter().enumerate() {
            if emits(push.op, cell) {
                out.point((lo + offset) as u32, cell.value);
            }
        }
    }
    if any_histogram_member && let Some(name) = push.op.ignored_in_aggregation_name() {
        annotations.info_at(
            push.expr_pos,
            pulsus_promql::annotations::messages::histogram_ignored_in_aggregation_info(name),
        );
    }
    let (start_ms, step_ms) = push.grid.answered();
    Ok(PushedNode {
        start_ms,
        step_ms,
        answer: pulsus_promql::NodeAnswer::Spans(Box::new(out.finish(points as u32))),
        annotations,
    })
}

impl RangeAggOp {
    /// The one owner of which aggregations, with which parameter, the
    /// database computes: over a plain selector ([`GroupedOp::of`]), a range
    /// function and a join.
    fn of(op: AggOp, param: Option<&PlanExpr>) -> Option<Self> {
        match op {
            AggOp::Sum => Some(RangeAggOp::Sum),
            AggOp::Avg => Some(RangeAggOp::Avg),
            AggOp::Count => Some(RangeAggOp::Count),
            AggOp::Min => Some(RangeAggOp::Min),
            AggOp::Max => Some(RangeAggOp::Max),
            AggOp::Group => Some(RangeAggOp::Group),
            AggOp::Stddev => Some(RangeAggOp::Stddev),
            AggOp::Stdvar => Some(RangeAggOp::Stdvar),
            AggOp::Quantile => param
                .and_then(constant_of)
                .and_then(Phi::of)
                .map(RangeAggOp::Quantile),
            _ => None,
        }
    }
}

impl PushedRangeFn {
    fn of(func: pulsus_promql::RangeFn) -> Option<Self> {
        match func {
            pulsus_promql::RangeFn::Rate => Some(PushedRangeFn::Rate),
            pulsus_promql::RangeFn::Irate => Some(PushedRangeFn::Irate),
            pulsus_promql::RangeFn::Increase => Some(PushedRangeFn::Increase),
            pulsus_promql::RangeFn::Delta => None,
        }
    }
}

/// Issue #989 step P7b: how much later than its window's end an answer over
/// `sel` stands; `None` under an `@`, whose window no step moves.
pub(super) fn later_ms(sel: &pulsus_promql::SelectorSpec) -> Option<i64> {
    sel.steps_move_it().then_some(sel.offset_ms)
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

/// The grid of a selector's windows, or `None` when the arithmetic the
/// DATABASE evaluates would overflow.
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
fn grid_of(sel: &pulsus_promql::SelectorSpec, params: &PlanParams) -> Option<Grid> {
    let (request, later_ms) = shifted(sel, params)?;
    let grid = data_grid(&request)?;
    Some(Grid { later_ms, ..grid })
}

/// The grid of `params`' own times ([`grid_of`]'s guard).
fn data_grid(params: &PlanParams) -> Option<Grid> {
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
    // `cover_end`'s maximum, which is `end + lookback`.
    end_ms
        .checked_add(params.lookback_ms)?
        .checked_sub(params.start_ms)?
        .checked_add(step_ms)?
        .checked_sub(1)?;
    // `leadInFrame(ts, 1, toInt64(<upper>) + lookback + 1)`.
    end_ms.checked_add(params.lookback_ms)?.checked_add(1)?;
    // The window's lower bound.
    params.start_ms.checked_sub(params.lookback_ms)?;
    Some(Grid {
        start_ms: params.start_ms,
        step_ms,
        points,
        lookback_ms: params.lookback_ms,
        later_ms: Some(0),
    })
}

/// Issue #579: the selector's grid for a shape-A node, or `None` when the
/// arithmetic its statement evaluates would overflow: [`grid_of`]'s guard
/// with the range in place of the lookback — a sample covers grid indices
/// up to `ts + range`.
fn range_grid_of(
    sel: &pulsus_promql::SelectorSpec,
    params: &PlanParams,
    range_ms: i64,
) -> Option<Grid> {
    let ranged = PlanParams {
        lookback_ms: range_ms,
        ..*params
    };
    let grid = grid_of(sel, &ranged)?;
    Some(Grid {
        lookback_ms: params.lookback_ms,
        ..grid
    })
}

/// A gid must fit the statement's `UInt32` column.
///
/// There is **no runtime guard** on the cast, and there does not need to
/// be one while the configuration ceiling holds: a selector cannot
/// resolve more series than `PULSUS_CACHE_MAX_SERIES` admits, and config
/// load refuses a value above this ceiling. Raising the ceiling past the
/// cast boundary fails the BUILD rather than a test — when this fires,
/// compilation stops and nothing in the test list could report it.
const _: () = assert!(
    pulsus_config::CACHE_MAX_SERIES_CEILING <= u32::MAX as u64,
    "a gid no longer fits u32: the grouped read's gid column must widen"
);

/// Assign every member to a group. Issue #989 step P4a: a shape B node
/// is pushed whatever its series per group; an empty membership yields
/// no statement and an empty answer.
pub fn decide(shape: &GroupedShape, members: &[Member], grid: Grid) -> GroupedPush {
    let (fingerprints, gids, groups) = assign_groups(members, shape.grouping.as_ref());
    GroupedPush {
        op: shape.op,
        steps: shape.steps.clone(),
        selector: shape.selector,
        metric_name: shape.metric_name.clone(),
        fingerprints,
        gids,
        groups,
        grid,
        expr_pos: shape.expr_pos,
        instant: shape.instant,
    }
}

/// The group of every member, by [`pulsus_promql::group_key_of`] over the
/// member's own labels and name: members in `(metric_name, fingerprint)`
/// order, their gids in parallel, and each group's key indexed by gid.
///
/// That order is the one the unpushed route evaluates in — the multi-name
/// fetch sorts its series by it, and a concrete name's series share their
/// name, so for them it is ascending fingerprint (issue #579 part 2). The
/// statements fold by a member's position in this list, never by its
/// fingerprint: the run statement's NaN payload rule, and the
/// folds of [`RangeAggOp`], whose answer depends on the order.
#[allow(clippy::type_complexity)]
fn assign_groups(
    members: &[Member],
    grouping: Option<&Grouping>,
) -> (Vec<Fingerprint>, Vec<u32>, Vec<(Labels, Option<String>)>) {
    let mut ordered: Vec<&Member> = members.iter().collect();
    ordered.sort_unstable_by(|a, b| {
        (a.metric_name.as_str(), a.fingerprint).cmp(&(b.metric_name.as_str(), b.fingerprint))
    });

    let mut groups: Vec<(Labels, Option<String>)> = Vec::new();
    let mut seen: HashMap<(Labels, Option<String>), u32> = HashMap::new();
    let mut fingerprints = Vec::with_capacity(ordered.len());
    let mut gids = Vec::with_capacity(ordered.len());
    for member in ordered {
        let key = group_key_of(
            &super::exec::to_promql_labels(&member.labels),
            Some(&member.metric_name),
            grouping,
        );
        let gid = match seen.get(&key) {
            Some(g) => *g,
            None => {
                // The cast is safe under the ceiling asserted above.
                let group = groups.len() as u32;
                groups.push(key.clone());
                seen.insert(key, group);
                group
            }
        };
        fingerprints.push(member.fingerprint);
        gids.push(gid);
    }
    (fingerprints, gids, groups)
}

/// One group's answer at one grid index, folded across runs.
#[derive(Debug, Clone, Copy)]
struct Cell {
    seen: bool,
    value: f64,
    flags: u8,
}

const EMPTY_CELL: Cell = Cell {
    seen: false,
    value: 0.0,
    flags: 0,
};

fn fold_one(op: GroupedOp, cell: &mut Cell, run: &Run) {
    match op {
        GroupedOp::Min | GroupedOp::Max => {
            cell.flags |= run.flags.unwrap_or(0);
            if !cell.seen {
                cell.seen = true;
                cell.value = run.agg;
                return;
            }
            let replace = match op {
                GroupedOp::Max => cell.value < run.agg,
                _ => cell.value > run.agg,
            };
            if replace || cell.value.is_nan() {
                cell.value = run.agg;
            }
        }
        GroupedOp::Count => {
            if !cell.seen {
                cell.seen = true;
                cell.value = 0.0;
            }
            cell.value += run.agg;
        }
        GroupedOp::Group => {
            cell.seen = true;
            cell.value = 1.0;
        }
        // The statement folded the whole group: one run covers a point.
        GroupedOp::Fold(_) => {
            cell.seen = true;
            cell.value = run.agg;
        }
    }
}

/// Whether a folded cell reaches the client.
///
/// `min`/`max` drop a group whose members at this grid index were all
/// histograms — bit 0 clear — which is the reference's not-seen rule.
/// `count`/`group` count a histogram member, so every covered cell is
/// emitted.
fn emits(op: GroupedOp, cell: &Cell) -> bool {
    match op {
        GroupedOp::Min | GroupedOp::Max => cell.seen && cell.flags & FLOAT_FLAG != 0,
        GroupedOp::Count | GroupedOp::Group | GroupedOp::Fold(_) => cell.seen,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use pulsus_promql::{DEFAULT_LOOKBACK_MS, Point, QueryValue, RangeSeries, parse};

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

    /// The plan's one shape-B node, or `None` when it has none or more
    /// than one.
    fn shape(query: &str, plan_params: PlanParams, on: bool) -> Option<GroupedShape> {
        let plan = pulsus_promql::plan(&parse(query).expect("parse"), plan_params).expect("plan");
        let mut instant: Vec<GroupedShape> = pushed_nodes(&plan, &plan_params, on)
            .into_iter()
            .filter_map(|n| match n.kind {
                PushKind::Instant(g) => Some(g),
                PushKind::Range(_) | PushKind::Join(_) => None,
            })
            .collect();
        (instant.len() == 1).then(|| instant.remove(0))
    }

    /// **T-P8a-7: facts go to their places and runs to their numbers.** The
    /// least built time of the rows, each count apart, and no fact among the
    /// runs.
    #[test]
    fn t_p8a_7_facts_and_runs_are_told_apart() {
        use super::super::grouped_rows::RunsRow;
        let mut read = RangeRows::default();
        for (sn, points) in [
            (0, vec![(3, 120.), (4, 2.)]),
            (2, vec![(0, 5.), (1, 5.), (2, 6.)]),
            (0, vec![(3, 100.), (5, 7.)]),
            (1, vec![(1, 9.)]),
        ] {
            read.push_runs(RunsRow { sn, points }, 3);
        }
        assert_eq!(read.built, Some(100));
        assert_eq!((read.histograms, read.hist_n), (2., 7.));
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
            ("max by (status) (m)", GroupedOp::Max),
            ("min without (instance) (m)", GroupedOp::Min),
            ("count(m)", GroupedOp::Count),
            ("group by (status) (m)", GroupedOp::Group),
        ] {
            let pushed =
                shape(query, range_params(), true).unwrap_or_else(|| panic!("{query} declined"));
            assert_eq!(pushed.op, op, "{query}");
            assert_eq!(pushed.metric_name.as_deref(), Some("m"), "{query}");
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
            "topk(3, m)",
            "quantile(2, m)",
            "count_values(\"v\", m)",
            // the child is not the selector
            "max by (status) (rate(m[5m]))",
            "max by (status) (max_over_time(m[5m]))",
            "max by (status) (abs(m))",
            "max by (status) (abs(m) * 2)",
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

    /// **T-P5a-1**: `sum` and `avg` over a plain selector are offered with
    /// their op, over a range and at an instant.
    #[test]
    fn t_p5a_1_a_sum_and_an_average_over_a_selector_are_offered() {
        for (query, op) in [
            ("sum by (status) (m)", GroupedOp::Fold(RangeAggOp::Sum)),
            ("sum(m)", GroupedOp::Fold(RangeAggOp::Sum)),
            (
                "avg without (instance) (m)",
                GroupedOp::Fold(RangeAggOp::Avg),
            ),
            ("avg(m)", GroupedOp::Fold(RangeAggOp::Avg)),
        ] {
            for query_params in [range_params(), params(1_000, 1_000, 0)] {
                let offered = shape(query, query_params, true)
                    .unwrap_or_else(|| panic!("{query} was declined"));
                assert_eq!(offered.op, op, "{query}");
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
                    assert_eq!(offered.op, GroupedOp::Fold(fold), "{query}");
                    assert_eq!(steps_text(&offered.steps), want, "{query}");
                    assert_eq!(offered.steps.drops_name(), drops_name, "{query}");
                }
                let query = format!("{op} by (status) ({})", over("rate(m[5m])"));
                let offered = nodes(&query, range_params());
                let [
                    PushShape {
                        kind: PushKind::Range(range),
                        ..
                    },
                ] = &offered[..]
                else {
                    panic!("{query}: {offered:?}");
                };
                assert_eq!((range.op, steps_text(&range.steps)), (fold, want.into()));
            }
        }
        // With no number a node is what it was.
        let plain = shape("max(m)", range_params(), true).expect("eligible");
        assert_eq!((plain.op, plain.steps), (GroupedOp::Max, ScalarSteps::NONE));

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
                &["quantile(2, m * 2)", "topk(3, m * 2)"],
                NodeDecline::Aggregation,
            ),
            (&["sum(delta(m[5m]) * 2)"], NodeDecline::RangeFunction),
            (
                &["sum by (__name__) (rate(m[5m]) * 8)"],
                NodeDecline::NameGrouping,
            ),
        ] {
            assert_declines(queries, want);
        }
        for query in [
            "sum(m * time())",
            "sum(m * scalar(n))",
            "sum(m * pi())",
            "sum(abs(m) * 2)",
            "sum(m * 8 * n)",
            "sum((rate(m[5m]) / rate(n[5m])) * 100)",
            "sum(rate(m[5m]) * 8 / rate(n[5m]))",
        ] {
            let found = verdicts(query, range_params());
            assert!(found.is_empty(), "{query}: {found:?}");
        }
        // `step()` and its kind are numbers once the query is planned.
        let experimental = PlanParams {
            experimental_functions: true,
            ..range_params()
        };
        let offered = shape("sum(m * step())", experimental, true).expect("eligible");
        let step_secs = experimental.step_ms as f64 / 1000.0;
        assert_eq!(steps_text(&offered.steps), format!("Mul {step_secs:?}"));
        // Outside the aggregate a number is the evaluator's.
        let outside = shape("sum(m) * 8", range_params(), true).expect("eligible");
        assert!(outside.steps.is_empty());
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
                let offered = nodes(&query("m"), range_params());
                let [
                    PushShape {
                        kind: PushKind::Instant(instant),
                        ..
                    },
                ] = &offered[..]
                else {
                    panic!("{}: {offered:?}", query("m"));
                };
                assert_eq!(instant.op, GroupedOp::Fold(op), "{}", query("m"));
                for over in ["rate(m[5m])", "irate(m[5m])", "increase(m[5m])"] {
                    let offered = nodes(&query(over), params(1_000, 1_000, 0));
                    let [
                        PushShape {
                            kind: PushKind::Range(range),
                            ..
                        },
                    ] = &offered[..]
                    else {
                        panic!("{}: {offered:?}", query(over));
                    };
                    assert_eq!(range.op, op, "{}", query(over));
                }
                let joined = query("rate(m[5m]) / on (i) rate(n[5m])");
                let join = join_of(&joined, &[]);
                assert_eq!(join.op, op, "{joined}");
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
                "stdvar(delta(m[5m]))",
                "quantile(0.9, max_over_time(m[5m]))",
            ],
            NodeDecline::RangeFunction,
        );
        assert_declines(
            &["stddev by (__name__) (rate(m[5m]))"],
            NodeDecline::NameGrouping,
        );
    }

    /// **T-P5a-2**: a fold's run answers its value at every point it covers
    /// and at no other; a node holds a histogram when any run's flags say
    /// so, and never for an op that carries no flags.
    #[test]
    fn t_p5a_2_a_folds_run_is_its_value() {
        let run = |agg: f64, flags: Option<u8>| Run {
            gid: 0,
            gi_start: 0,
            gi_end: 1,
            agg,
            flags,
        };
        for op in [
            GroupedOp::Fold(RangeAggOp::Sum),
            GroupedOp::Fold(RangeAggOp::Avg),
        ] {
            let mut cell = EMPTY_CELL;
            assert!(!emits(op, &cell), "{op:?}: a point no run covers");
            fold_one(op, &mut cell, &run(2.5, Some(FLOAT_FLAG)));
            assert!(emits(op, &cell), "{op:?}");
            assert_eq!(cell.value.to_bits(), 2.5f64.to_bits(), "{op:?}");
        }
        let held = |flags: &[Option<u8>]| {
            hold_histograms(
                &flags
                    .iter()
                    .map(|flags| run(1., *flags))
                    .collect::<Vec<_>>(),
            )
        };
        assert!(!held(&[]));
        assert!(!held(&[None, Some(0), Some(FLOAT_FLAG)]));
        assert!(held(&[Some(FLOAT_FLAG), Some(HIST_FLAG)]));
        assert!(held(&[Some(FLOAT_FLAG | HIST_FLAG)]));
    }

    /// An instant query is eligible and answers a one-point grid.
    #[test]
    fn an_instant_query_is_a_one_point_grid() {
        let pushed = shape("max by (status) (m)", params(1_000, 1_000, 0), true).expect("eligible");
        assert!(pushed.instant);
        assert_eq!(
            pushed.grid,
            Grid {
                start_ms: 1_000,
                step_ms: 1,
                points: 1,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            }
        );
    }

    #[test]
    fn a_range_query_grid_counts_its_step_boundaries() {
        let pushed = shape("max by (status) (m)", range_params(), true).expect("eligible");
        assert!(!pushed.instant);
        assert_eq!(pushed.grid.points, 241);
        assert_eq!(pushed.grid.step_ms, 15_000);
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
            data_grid(&plan_params),
            None,
            "the database's numerator wraps here"
        );

        let mut lower_params = params(start_ms, end_ms - step_ms, step_ms);
        lower_params.lookback_ms = lookback_ms;
        let grid = data_grid(&lower_params).expect("one step lower, the numerator fits");
        assert_eq!(grid.points, 9_222);
    }

    fn ls(pairs: &[(&str, &str)]) -> pulsus_model::LabelSet {
        pulsus_model::LabelSet::from_verbatim(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>(),
        )
    }

    /// The members of one concrete name, `m`, as `members_of` builds them.
    fn resolution(pairs: &[(u128, &[(&str, &str)])]) -> Vec<Member> {
        members_of(
            &pairs
                .iter()
                .map(|(fp, l)| (Fingerprint::from_raw(*fp), ls(l)))
                .collect::<Vec<_>>(),
            "m",
        )
    }

    fn shape_for(query: &str) -> GroupedShape {
        shape(query, range_params(), true).expect("eligible")
    }

    #[test]
    fn group_ids_follow_the_evaluators_own_group_key() {
        let pushed = shape_for("max by (status) (m)");
        let resolved = resolution(&[
            (3, &[("status", "500"), ("instance", "c")]),
            (1, &[("status", "200"), ("instance", "a")]),
            (4, &[("status", "500"), ("instance", "d")]),
            (2, &[("status", "200"), ("instance", "b")]),
        ]);
        let push = decide(&pushed, &resolved, pushed.grid);
        // Ascending fingerprints, gids assigned in that order.
        assert_eq!(push.fingerprints, [1, 2, 3, 4].map(Fingerprint::from_raw));
        assert_eq!(push.gids, vec![0, 0, 1, 1]);
        assert_eq!(
            push.groups,
            vec![
                (
                    Labels::new([("status".to_string(), "200".to_string())]),
                    None
                ),
                (
                    Labels::new([("status".to_string(), "500".to_string())]),
                    None
                ),
            ]
        );
    }

    /// `without` and bare partition differently from `by`, and the
    /// difference reaches the statement only through `gids`.
    #[test]
    fn without_and_bare_partition_by_their_own_rule() {
        let resolved = resolution(&[
            (1, &[("status", "200"), ("instance", "a")]),
            (2, &[("status", "200"), ("instance", "a")]),
            (3, &[("status", "500"), ("instance", "a")]),
            (4, &[("status", "500"), ("instance", "a")]),
        ]);
        let bare = decide(&shape_for("count(m)"), &resolved, range_grid());
        assert_eq!(bare.gids, vec![0, 0, 0, 0]);
        assert_eq!(bare.groups.len(), 1);

        let without = decide(
            &shape_for("count without (status) (m)"),
            &resolved,
            range_grid(),
        );
        assert_eq!(without.gids, vec![0, 0, 0, 0]);

        let by = decide(&shape_for("count by (status) (m)"), &resolved, range_grid());
        assert_eq!(by.gids, vec![0, 0, 1, 1]);
    }

    /// `by (__name__)` reads the selector's concrete metric name into the
    /// group key's name channel, which is what the output's `__name__`
    /// comes from.
    #[test]
    fn by_dunder_name_carries_the_metric_name_into_the_group_key() {
        let pushed = shape_for("max by (__name__) (m)");
        let resolved = resolution(&[(1, &[("a", "x")]), (2, &[("a", "y")])]);
        let push = decide(&pushed, &resolved, pushed.grid);
        assert_eq!(
            push.groups,
            vec![(Labels::default(), Some("m".to_string()))]
        );
    }

    fn range_grid() -> Grid {
        data_grid(&range_params()).expect("grid")
    }

    /// **T-P4a2-11**: the one-member-a-group rule has one text. No product
    /// file of `metrics/` writes it outside `every_group_one_member` and
    /// its two `MemberCounts` implementations, which spell it only through
    /// `positive`, `equals` and `and`.
    #[test]
    fn t_p4a2_11_one_member_a_group_is_written_once() {
        use super::super::series::tests::metrics_product;
        let mut hits = Vec::new();
        for (name, lines) in metrics_product() {
            for (i, line) in lines.iter().enumerate() {
                let trimmed = line.trim();
                if trimmed.starts_with("//") {
                    continue;
                }
                for token in [
                    "series_n = groups_n",
                    "series_n > 0 AND",
                    "members == groups",
                    "members > 0 &&",
                ] {
                    if trimmed.contains(token) {
                        hits.push(format!("{name}:{}: {trimmed}", i + 1));
                    }
                }
            }
        }
        assert!(hits.is_empty(), "T-P4a2-11:\n{}", hits.join("\n"));
    }

    /// T-P4a-4: no threshold. Three series in two groups, once below the
    /// former `2 * groups`, are pushed: one gid a member, in group order.
    #[test]
    fn t_p4a_4_three_series_in_two_groups_are_pushed() {
        let pushed = shape_for("max by (status) (m)");
        let three = resolution(&[
            (1, &[("status", "200")]),
            (2, &[("status", "200")]),
            (3, &[("status", "500")]),
        ]);
        let push = decide(&pushed, &three, pushed.grid);
        assert_eq!(push.fingerprints.len(), 3);
        assert_eq!(push.gids, vec![0, 0, 1]);
        assert_eq!(push.groups.len(), 2);
    }

    /// T-P4a-4: `max by (instance) (m)` over one series per instance is one
    /// group per series, and is pushed with one gid each.
    #[test]
    fn t_p4a_4_one_group_per_series_is_pushed() {
        let pushed = shape_for("max by (instance) (m)");
        let resolved = resolution(&[
            (1, &[("instance", "a")]),
            (2, &[("instance", "b")]),
            (3, &[("instance", "c")]),
        ]);
        let push = decide(&pushed, &resolved, pushed.grid);
        assert_eq!(push.gids, vec![0, 1, 2]);
        assert_eq!(push.groups.len(), 3);
    }

    /// An empty resolution yields an empty push: zero fingerprints, so no
    /// statement.
    #[test]
    fn an_empty_resolution_pushes_nothing_and_declines_nothing() {
        let pushed = shape_for("max by (status) (m)");
        let push = decide(&pushed, &resolution(&[]), pushed.grid);
        assert!(push.fingerprints.is_empty());
        assert!(push.groups.is_empty());
    }

    /// T-P4a-10: today's `fold` contract, answered through
    /// [`instant_node`]: the node's annotations merged into `annotations`,
    /// every step read through one `NodeCursors`, and the answer regrouped
    /// as a vector (instant) or a matrix whose series keep the node's own
    /// order.
    fn fold(
        push: &GroupedPush,
        chunks: Vec<Vec<Run>>,
        annotations: &mut Annotations,
        cancel: &CancelToken,
    ) -> Result<QueryValue, PromqlError> {
        let node = instant_node(push, chunks, cancel)?;
        annotations.merge(node.annotations.clone());
        let pulsus_promql::NodeAnswer::Spans(spans) = &node.answer else {
            panic!("a shape B node holds spans");
        };
        let keys: Vec<(Labels, Option<String>)> = spans
            .keys()
            .map(|(l, n)| (l.clone(), n.map(str::to_string)))
            .collect();
        let mut cursors = pulsus_promql::NodeCursors::default();
        let mut points: Vec<Vec<Point>> = vec![Vec::new(); keys.len()];
        let mut instant = Vec::new();
        for i in 0..push.grid.points as i64 {
            let t_ms = push.grid.start_ms + i * push.grid.step_ms;
            // A step's samples come in the node's series order.
            let mut position = 0;
            for sample in node.vector_at(t_ms, &mut cursors).expect("a grid point") {
                while keys[position].0 != sample.labels || keys[position].1 != sample.metric_name {
                    position += 1;
                }
                points[position].push(Point {
                    t_ms,
                    v: sample.v,
                    h: None,
                });
                instant.push(sample);
            }
        }
        Ok(if push.instant {
            QueryValue::Vector(instant)
        } else {
            QueryValue::Matrix(
                keys.into_iter()
                    .zip(points)
                    .map(|((labels, metric_name), points)| RangeSeries {
                        labels,
                        metric_name,
                        drop_name: false,
                        points,
                    })
                    .collect(),
            )
        })
    }

    /// **T-P4a-10 (b)**: a generated node — 300 groups, three statements'
    /// runs of 1 to 40 points over a 1,441-point grid, values drawn from
    /// a few bit patterns (two NaN payloads, ±0, repeats), float, histogram
    /// and mixed flags, some runs past the grid, some of an unknown group —
    /// answers what the base's `fold` answered, for each operator, range
    /// and instant, digested over labels, steps and value bits in order.
    #[test]
    fn t_p4a_10_b_a_generated_node_answers_as_the_base() {
        fn generated(groups: u32, points: u32) -> Vec<Vec<Run>> {
            let mut state: u64 = 0x2545_f491_4f6c_dd1d;
            let mut next = move || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let vals = [
                1.0,
                2.0,
                f64::from_bits(0x7ff8_0000_0000_0001),
                f64::from_bits(0x7ff8_0000_0000_0002),
                0.0,
                -0.0,
                5.5,
            ];
            (0..3)
                .map(|_| {
                    let mut out = Vec::new();
                    for group in 0..groups + 2 {
                        let mut gi = (next() % 7) as u32;
                        while gi < points + 3 {
                            let len = 1 + (next() % 40) as u32;
                            let value = vals[(next() % vals.len() as u64) as usize];
                            let flags =
                                [Some(1), Some(1), Some(2), Some(3), None][(next() % 5) as usize];
                            out.push(run(group, gi, gi + len - 1, value, flags));
                            gi += len + (next() % 3) as u32;
                        }
                    }
                    out
                })
                .collect()
        }
        let mut got = Vec::new();
        for op in [
            GroupedOp::Max,
            GroupedOp::Min,
            GroupedOp::Count,
            GroupedOp::Group,
        ] {
            for (points, instant) in [(1_441u32, false), (1, true)] {
                let push = push_of(op, 300, points, instant);
                let mut annos = Annotations::new();
                let answer = folded(&push, generated(300, points), &mut annos);
                let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
                let mut eat = |bytes: &[u8]| {
                    for byte in bytes {
                        hash ^= u64::from(*byte);
                        hash = hash.wrapping_mul(0x100_0000_01b3);
                    }
                };
                let mut count = 0usize;
                match answer {
                    QueryValue::Matrix(matrix) => {
                        for series in matrix {
                            eat(format!("{:?}", series.labels).as_bytes());
                            for point in series.points {
                                eat(&point.t_ms.to_le_bytes());
                                eat(&point.v.to_bits().to_le_bytes());
                                count += 1;
                            }
                        }
                    }
                    QueryValue::Vector(vs) => {
                        for sample in vs {
                            eat(format!("{:?}", sample.labels).as_bytes());
                            eat(&sample.t_ms.to_le_bytes());
                            eat(&sample.v.to_bits().to_le_bytes());
                            count += 1;
                        }
                    }
                    other => panic!("{other:?}"),
                }
                eat(format!("{:?}", annos.base_messages()).as_bytes());
                got.push(format!("{op:?} {points} {count} {hash:016x}"));
            }
        }
        println!("T-P4a-10b {got:?}");
        assert_eq!(got, T_P4A_10B);
    }

    /// **T-P4a-10 (7r)**: case 7r's runs (`max by (i) (g{job="x"})` over
    /// 2 h at 60 s on C2's fixture), as P4a-2's per-series statement
    /// returns them in each tenant (`p4a_7r_runs.tsv`: tenant, gid,
    /// gi_start, gi_end, agg, flags), through `folded`: series, points and
    /// the FNV-1a digest equal the base `fold`'s (plan-P4a-2 §3.1).
    #[test]
    fn t_p4a_10_7r_runs_answer_as_the_base() {
        let file = include_str!("../../tests/golden/promql_compiler/p4a_7r_runs.tsv");
        let mut got = Vec::new();
        for org in ["''", "'t2'"] {
            let runs: Vec<Run> = file
                .lines()
                .filter_map(|l| l.strip_prefix(&format!("{org}\t")))
                .map(|line| {
                    let fields: Vec<&str> = line.split('\t').collect();
                    run(
                        fields[0].parse().expect("gid"),
                        fields[1].parse().expect("gi_start"),
                        fields[2].parse().expect("gi_end"),
                        fields[3].parse().expect("agg"),
                        Some(fields[4].parse().expect("flags")),
                    )
                })
                .collect();
            let push = push_of(GroupedOp::Max, 4, 121, false);
            let mut annos = Annotations::new();
            let answer = folded(&push, vec![runs], &mut annos);
            let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
            let mut eat = |bytes: &[u8]| {
                for byte in bytes {
                    hash ^= u64::from(*byte);
                    hash = hash.wrapping_mul(0x100_0000_01b3);
                }
            };
            let QueryValue::Matrix(matrix) = answer else {
                panic!("a matrix")
            };
            let series = matrix.len();
            let mut count = 0usize;
            for range_series in matrix {
                eat(format!("{:?}", range_series.labels).as_bytes());
                for point in range_series.points {
                    eat(&point.t_ms.to_le_bytes());
                    eat(&point.v.to_bits().to_le_bytes());
                    count += 1;
                }
            }
            eat(format!("{annos:?}").as_bytes());
            got.push(format!("{org} {series} {count} {hash:016x}"));
        }
        assert_eq!(
            got,
            ["'' 4 484 af71c92f100806bc", "'t2' 4 484 e906b14e0bafe3df"],
            "T-P4a-10 (7r)"
        );
    }

    const T_P4A_10B: [&str; 8] = [
        "Max 1441 396989 41d2ff87bd157254",
        "Max 1 70 1c725994fd8ebbcc",
        "Min 1441 396989 6597c01cafe65ba3",
        "Min 1 70 6b6c79dd00db34bb",
        "Count 1441 431838 9d9a5d974e67b90f",
        "Count 1 106 6d3bcb8fd4699d31",
        "Group 1441 431838 0348a4f80c661ad6",
        "Group 1 106 34668ead715d84fc",
    ];

    /// **T-P4a-9**: 2,000 groups of one ten-point run each on a 1,441-point
    /// grid hold one span a group and no grid-wide row.
    #[test]
    fn t_p4a_9_a_sparse_node_holds_spans_not_rows() {
        use crate::metrics::promql_recent::tests::alloc_meter;
        let push = push_of(GroupedOp::Max, 2_000, 1_441, false);
        let runs: Vec<Run> = (0..2_000u32)
            .map(|g| {
                let lo = (g * 7) % 1_431;
                run(g, lo, lo + 9, f64::from(g), Some(1))
            })
            .collect();
        alloc_meter::watch();
        let node = instant_node(&push, vec![runs], &CancelToken::never()).expect("node");
        let peak = alloc_meter::stop();
        let pulsus_promql::NodeAnswer::Spans(spans) = &node.answer else {
            panic!("spans");
        };
        assert_eq!((spans.keys().count(), spans.spans_len()), (2_000, 2_000));
        let first: Vec<&str> = spans
            .keys()
            .take(4)
            .map(|(l, _)| l.get("g").unwrap_or(""))
            .collect();
        assert_eq!(
            first,
            ["0", "1", "10", "100"],
            "groups in label order, not gid order"
        );
        assert!(peak < 1 << 20, "peak {peak} B");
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
        let push = push_of(GroupedOp::Max, 1, 10, false);
        let spans = instant_node(
            &push,
            vec![vec![run(0, 0, 9, 1.0, Some(1))]],
            &CancelToken::never(),
        )
        .expect("node");
        for i in 0..10i64 {
            spans
                .vector_at(1_000 + 10 * i, &mut cursors)
                .expect("point");
        }
        assert_eq!(cursors.len(), 1);
    }

    /// [`fold`] with a token that never fires — every test below is
    /// about the reduction, not about cancellation, and the one test
    /// that IS about cancellation calls `fold` directly with a live one.
    fn folded(
        push: &GroupedPush,
        chunks: Vec<Vec<Run>>,
        annotations: &mut Annotations,
    ) -> QueryValue {
        fold(push, chunks, annotations, &CancelToken::never()).expect("the token never fires")
    }

    /// The fold's cancellation checkpoint is REACHED **at each of its two
    /// positions independently** — and each case fails if only its own
    /// checkpoint is removed.
    ///
    /// The two checkpoints guard different loops, and a case that merely
    /// sets the flag and folds something ordinary cannot tell them apart:
    /// with the per-run check deleted the expansion finishes and the
    /// per-GROUP check answers the same `Cancelled`, so the test stays
    /// green while the expansion — the large half of the work, and the
    /// whole reason for the offload — has become uncancellable. Measured:
    /// that is exactly what happened to the first version of this test.
    ///
    /// So each case is shaped so the OTHER checkpoint cannot be reached:
    ///
    /// ```text
    ///   case            groups  runs   the other loop           removing
    ///                                                           its own check
    ///   per-run              0     1   emit walks 0 groups      -> Ok(empty)
    ///   per-group            1     0   no run to check          -> Ok(empty)
    /// ```
    ///
    /// **The zero-group and zero-run shapes are chosen to isolate a
    /// checkpoint, not because a query produces them.** A zero-run fold
    /// does ship — it is what a statement returning nothing folds to —
    /// while a zero-group push does not; both are legal inputs to this
    /// function, and what the case asserts is where the check sits.
    #[test]
    fn each_cancellation_checkpoint_is_reached_on_its_own() {
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        let token = CancelToken::new(std::sync::Arc::clone(&flag));
        let cases: [(&str, usize, Vec<Vec<Run>>); 2] = [
            (
                "the per-run checkpoint",
                0,
                vec![vec![run(0, 0, 2, 1.0, Some(1))]],
            ),
            ("the per-group checkpoint", 1, Vec::new()),
        ];
        for (what, groups, chunks) in cases {
            let push = push_of(GroupedOp::Max, groups, 3, false);
            let mut annos = Annotations::new();
            match fold(&push, chunks.clone(), &mut annos, &token) {
                Err(PromqlError::Cancelled) => {}
                other => panic!("{what}: a live flag must stop the fold, got {other:?}"),
            }
            // The same input with the flag CLEAR answers normally, so the
            // case above stopped on the token and not on its shape.
            flag.store(false, std::sync::atomic::Ordering::Relaxed);
            let mut annos = Annotations::new();
            let answer = fold(&push, chunks, &mut annos, &token)
                .unwrap_or_else(|e| panic!("{what}: a clear flag must answer, got {e:?}"));
            assert!(
                matrix_bits(answer).is_empty(),
                "{what}: this shape answers an empty matrix when it is not cancelled"
            );
            flag.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// And the checkpoints do not fire when the token is clear, on an
    /// input that really does produce an answer — so the two isolating
    /// shapes above have not quietly become the only thing covered.
    #[test]
    fn a_clear_token_folds_the_whole_answer() {
        let push = push_of(GroupedOp::Max, 1, 3, false);
        let mut annos = Annotations::new();
        let answer = fold(
            &push,
            vec![vec![run(0, 0, 2, 1.0, Some(1))]],
            &mut annos,
            &CancelToken::never(),
        )
        .expect("a token that never fires");
        assert_eq!(
            matrix_bits(answer)[0].1.len(),
            3,
            "three points, one per grid index"
        );
    }

    // ---------------------------------------------------------- the fold

    fn push_of(op: GroupedOp, groups: usize, points: u32, instant: bool) -> GroupedPush {
        GroupedPush {
            op,
            steps: ScalarSteps::NONE,
            selector: 0,
            metric_name: Some("m".to_string()),
            fingerprints: Vec::new(),
            gids: Vec::new(),
            groups: (0..groups)
                .map(|i| {
                    (
                        Labels::new([("g".to_string(), i.to_string())]),
                        None::<String>,
                    )
                })
                .collect(),
            grid: Grid {
                start_ms: 1_000,
                step_ms: 10,
                points,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            },
            expr_pos: 7,
            instant,
        }
    }

    /// **T-P4r-1**: a run statement is per series exactly when every group
    /// has one member; a push decides by its own members and groups.
    #[test]
    fn t_p4r_1_one_member_a_group_reads_per_series() {
        assert_eq!(
            [RunForm::of(3, 3), RunForm::of(3, 2), RunForm::of(0, 0)],
            [RunForm::PerSeries, RunForm::PerPoint, RunForm::PerPoint]
        );
        let mut push = push_of(GroupedOp::Max, 3, 10, false);
        push.fingerprints = (1..=3u128).map(Fingerprint::from_raw).collect();
        push.gids = vec![0, 1, 2];
        assert_eq!(push.run_form(), RunForm::PerSeries);
    }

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

    fn run(gid: u32, gi_start: u32, gi_end: u32, agg: f64, flags: Option<u8>) -> Run {
        Run {
            gid,
            gi_start,
            gi_end,
            agg,
            flags,
        }
    }

    /// One matrix series' labels and its points, values as raw bit
    /// patterns so NaN compares equal to NaN.
    type MatrixBits = Vec<(Vec<(String, String)>, Vec<(i64, u64)>)>;

    fn matrix_bits(value: QueryValue) -> MatrixBits {
        let QueryValue::Matrix(matrix) = value else {
            panic!("expected a matrix, got {value:?}");
        };
        matrix
            .into_iter()
            .map(|series| {
                (
                    series.labels.into_vec(),
                    series
                        .points
                        .into_iter()
                        .map(|p| (p.t_ms, p.v.to_bits()))
                        .collect(),
                )
            })
            .collect()
    }

    /// **The flags fold is bitwise.** One float-only group spanning two
    /// chunks returns `flags = 1` from each; `1 | 1` keeps bit 0 set and
    /// the group is emitted, where `1 + 1 = 2` reads as histogram-only
    /// and drops it.
    #[test]
    fn two_float_only_chunks_of_one_group_keep_the_group() {
        let push = push_of(GroupedOp::Max, 1, 1, false);
        let mut annos = Annotations::new();
        let answer = folded(
            &push,
            vec![
                vec![run(0, 0, 0, 500.0, Some(1))],
                vec![run(0, 0, 0, 501.0, Some(1))],
            ],
            &mut annos,
        );
        assert_eq!(
            matrix_bits(answer),
            vec![(
                vec![("g".to_string(), "0".to_string())],
                vec![(1_000, 501.0f64.to_bits())]
            )]
        );
    }

    /// The extremum fold is the reference's replacement rule: a NaN
    /// member never displaces a number, whichever order the chunks
    /// arrive in.
    #[test]
    fn a_nan_member_never_displaces_a_number() {
        for chunks in [
            vec![
                vec![run(0, 0, 0, f64::NAN, Some(1))],
                vec![run(0, 0, 0, 3.0, Some(1))],
            ],
            vec![
                vec![run(0, 0, 0, 3.0, Some(1))],
                vec![run(0, 0, 0, f64::NAN, Some(1))],
            ],
        ] {
            let push = push_of(GroupedOp::Max, 1, 1, false);
            let mut annos = Annotations::new();
            assert_eq!(
                matrix_bits(folded(&push, chunks, &mut annos))[0].1,
                vec![(1_000, 3.0f64.to_bits())]
            );
        }
    }

    /// An all-NaN group answers the payload its LAST member in fold order
    /// carried, which is the highest fingerprint — never a manufactured
    /// NaN.
    #[test]
    fn an_all_nan_group_answers_its_last_members_payload() {
        let first = f64::from_bits(0x7FF8_0000_0000_0001);
        let last = f64::from_bits(0x7FF8_0000_0000_0002);
        let push = push_of(GroupedOp::Max, 1, 1, false);
        let mut annos = Annotations::new();
        let answer = folded(
            &push,
            vec![
                vec![run(0, 0, 0, first, Some(1))],
                vec![run(0, 0, 0, last, Some(1))],
            ],
            &mut annos,
        );
        assert_eq!(matrix_bits(answer)[0].1, vec![(1_000, last.to_bits())]);
    }

    /// A group with no float member at a grid index is dropped under
    /// `min`/`max` — the reference's not-seen rule — and the
    /// ignored-histogram info is raised once.
    #[test]
    fn a_histogram_only_group_is_dropped_and_annotated_once() {
        let push = push_of(GroupedOp::Max, 2, 1, false);
        let mut annos = Annotations::new();
        let answer = folded(
            &push,
            vec![vec![
                run(0, 0, 0, 42.0, Some(3)),
                run(1, 0, 0, 0.0, Some(2)),
            ]],
            &mut annos,
        );
        assert_eq!(
            matrix_bits(answer),
            vec![(
                vec![("g".to_string(), "0".to_string())],
                vec![(1_000, 42.0f64.to_bits())]
            )]
        );
        let (warnings, infos) = annos.base_messages();
        assert!(warnings.is_empty());
        assert_eq!(
            infos,
            vec!["PromQL info: ignored histogram in max aggregation"]
        );
    }

    /// `count` sums its chunks' partial counts; `group` answers 1
    /// wherever any chunk covered the index; neither raises an
    /// annotation for a histogram member, because neither ignores one.
    #[test]
    fn count_sums_its_chunks_and_group_answers_one() {
        let push = push_of(GroupedOp::Count, 1, 1, false);
        let mut annos = Annotations::new();
        let answer = folded(
            &push,
            vec![
                vec![run(0, 0, 0, 500.0, None)],
                vec![run(0, 0, 0, 1.0, None)],
            ],
            &mut annos,
        );
        assert_eq!(matrix_bits(answer)[0].1, vec![(1_000, 501.0f64.to_bits())]);
        assert_eq!(annos.base_messages(), (Vec::new(), Vec::new()));

        let push = push_of(GroupedOp::Group, 1, 1, false);
        let mut annos = Annotations::new();
        let answer = folded(&push, vec![vec![run(0, 0, 0, 1.0, None)]], &mut annos);
        assert_eq!(matrix_bits(answer)[0].1, vec![(1_000, 1.0f64.to_bits())]);
    }

    /// A run covers every grid index between its ends, and a group absent
    /// from a stretch contributes no point there — the gap the unpushed
    /// route produces by the lookback expiring.
    #[test]
    fn a_run_expands_to_its_grid_indices_and_a_gap_stays_a_gap() {
        let push = push_of(GroupedOp::Max, 1, 5, false);
        let mut annos = Annotations::new();
        let answer = folded(
            &push,
            vec![vec![run(0, 0, 1, 7.0, Some(1)), run(0, 3, 4, 9.0, Some(1))]],
            &mut annos,
        );
        assert_eq!(
            matrix_bits(answer)[0].1,
            vec![
                (1_000, 7.0f64.to_bits()),
                (1_010, 7.0f64.to_bits()),
                (1_030, 9.0f64.to_bits()),
                (1_040, 9.0f64.to_bits()),
            ]
        );
    }

    /// An instant query's answer is a vector stamped at the grid's one
    /// point.
    #[test]
    fn an_instant_query_folds_to_a_vector() {
        let mut push = push_of(GroupedOp::Max, 1, 1, true);
        push.grid.step_ms = 1;
        let mut annos = Annotations::new();
        let QueryValue::Vector(vector) =
            folded(&push, vec![vec![run(0, 0, 0, 5.0, Some(1))]], &mut annos)
        else {
            panic!("expected a vector");
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].t_ms, 1_000);
        assert_eq!(vector[0].v.to_bits(), 5.0f64.to_bits());
        assert!(!vector[0].drop_name);
    }

    /// Our histogram-ignored annotation set is the one
    /// `pulsus_promql::eval::aggregation::aggregate` produces for the
    /// same shape — checked against that function rather than against a
    /// sentence in this file.
    #[test]
    fn the_annotation_set_matches_the_evaluators_own() {
        for (op, agg_op) in [
            (GroupedOp::Max, AggOp::Max),
            (GroupedOp::Min, AggOp::Min),
            (GroupedOp::Count, AggOp::Count),
            (GroupedOp::Group, AggOp::Group),
        ] {
            let vector = vec![
                InstantSample {
                    labels: Labels::new([("g".to_string(), "0".to_string())]),
                    metric_name: Some("m".to_string()),
                    drop_name: false,
                    t_ms: 1_000,
                    v: 42.0,
                    h: None,
                },
                InstantSample {
                    labels: Labels::new([("g".to_string(), "0".to_string())]),
                    metric_name: Some("m".to_string()),
                    drop_name: false,
                    t_ms: 1_000,
                    v: 0.0,
                    h: Some(Box::new(one_histogram())),
                },
            ];
            let mut reference = Annotations::new();
            pulsus_promql::eval::aggregation::aggregate(
                agg_op,
                &vector,
                None,
                None,
                pulsus_promql::eval::aggregation::AggPos {
                    expr_pos: 7,
                    param_pos: 0,
                    self_pos: 0,
                },
                &mut reference,
            )
            .expect("aggregate");

            let push = push_of(op, 1, 1, false);
            let mut ours = Annotations::new();
            // A group with a float member and a histogram member: flags
            // bit 0 AND bit 1 for the extremum templates, no flags column
            // at all for the counting ones.
            let flags = matches!(op, GroupedOp::Min | GroupedOp::Max).then_some(3);
            folded(&push, vec![vec![run(0, 0, 0, 42.0, flags)]], &mut ours);
            assert_eq!(ours.base_messages(), reference.base_messages(), "{op:?}");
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

    fn verdicts(
        query: &str,
        plan_params: PlanParams,
    ) -> Vec<(usize, Result<PushShape, NodeDecline>)> {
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
        let PushKind::Range(range_shape) = &got[0].kind else {
            panic!("sum over rate is shape A: {got:?}");
        };
        assert_eq!(
            (
                range_shape.op,
                range_shape.func,
                range_shape.selector,
                range_shape.range_ms
            ),
            (RangeAggOp::Sum, PushedRangeFn::Rate, 0, 300_000)
        );
        assert_eq!(
            range_shape.metric_name.as_deref(),
            Some("node_cpu_seconds_total")
        );
        assert_eq!(range_shape.grid, range_grid());
        let inner = ISSUE_QUERY.find("count by (cpu)").expect("inner count");
        assert_eq!(got[1].self_pos, inner);
        let PushKind::Instant(instant_shape) = &got[1].kind else {
            panic!("the inner count is shape B: {got:?}");
        };
        assert_eq!(
            (instant_shape.op, instant_shape.selector),
            (GroupedOp::Count, 1)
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
                    let PushKind::Range(range_shape) = &got[0].kind else {
                        panic!("{query}: {got:?}");
                    };
                    assert_eq!((range_shape.op, range_shape.func), (op, func), "{query}");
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
            PushKind::Instant(GroupedShape {
                op: GroupedOp::Max,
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
            PushKind::Instant(shape) => (shape.grid, vec![shape.grid]),
            PushKind::Range(shape) => (shape.grid, vec![shape.grid]),
            PushKind::Join(join) => (join.grid(), join.sides().map(|side| side.grid).to_vec()),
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
                assert_eq!(grid.lookback_ms, DEFAULT_LOOKBACK_MS, "{query}");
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

    /// **T-P7b-3**: a node is answered at the request's times: a shifted
    /// grid's rows at its steps, a pinned grid's one row at every step.
    #[test]
    fn t_p7b_3_an_answer_stands_at_the_requests_times() {
        let grid = |later_ms, points| Grid {
            start_ms: 1_000,
            step_ms: 10,
            points,
            lookback_ms: 5,
            later_ms,
        };
        let cancel = CancelToken::never();
        let of_runs = |grid: Grid| {
            let mut push = decide(&shape_for("sum(m)"), &resolution(&[(1, &[])]), grid);
            push.grid = grid;
            let run = Run {
                gid: 0,
                gi_start: 0,
                gi_end: grid.points - 1,
                agg: 2.5,
                flags: Some(FLOAT_FLAG),
            };
            instant_node(&push, vec![vec![run]], &cancel).expect("a node")
        };
        let of_rows = |grid: Grid| {
            let push = RangePush {
                op: RangeAggOp::Sum,
                func: PushedRangeFn::Rate,
                selector: 0,
                metric_name: None,
                grouping: None,
                grid,
                range_ms: 5,
                table: None,
            };
            let rows = (0..grid.points)
                .map(|gi| super::super::grouped_rows::RangeAggRow {
                    gid: Vec::new(),
                    gi,
                    agg: Some(2.5),
                })
                .collect();
            node_of(range_node(&push, vec![(0, rows)], true, &cancel).expect("a node"))
        };
        let read = |node: &PushedNode, t_ms: i64| {
            let vector = node.vector_at(t_ms, &mut pulsus_promql::NodeCursors::default());
            vector.map(|vector| vector.iter().map(|s| (s.t_ms, s.v)).collect::<Vec<_>>())
        };
        for node in [of_runs(grid(Some(500), 3)), of_rows(grid(Some(500), 3))] {
            assert_eq!(node.vectors().len(), 3);
            assert_eq!(read(&node, 1_500), Some(vec![(1_500, 2.5)]));
            assert_eq!(read(&node, 1_520), Some(vec![(1_520, 2.5)]));
            for outside in [1_000, 1_490, 1_505, 1_530] {
                assert_eq!(read(&node, outside), None, "{outside}");
            }
        }
        for node in [of_runs(grid(None, 1)), of_rows(grid(None, 1))] {
            assert_eq!(node.vectors().len(), 1);
            for step in [-5, 0, 1_000, 987_654_321] {
                assert_eq!(read(&node, step), Some(vec![(step, 2.5)]), "{step}");
            }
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
                    .any(|(_, verdict)| *verdict == Err(NodeDecline::GridOverflow)),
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
                told.iter().any(|(_, r)| *r == Err(want)),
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
                "topk by (mode) (3, rate(m[5m]))",
                "bottomk by (mode) (3, rate(m[5m]))",
                "quantile by (mode) (2, m)",
                "topk by (mode) (3, m)",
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
                "sum by (mode) (delta(m[5m]))",
                "sum by (mode) (max_over_time(m[5m]))",
                "group by (mode) (max_over_time(m[5m]))",
                "sum by (mode) (deriv(m[5m]))",
                "sum by (mode) (resets(m[5m]))",
                "sum by (mode) (quantile_over_time(0.5, m[5m]))",
            ],
            NodeDecline::RangeFunction,
        );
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
                .any(|(_, r)| *r == Err(NodeDecline::GridOverflow)),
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

    fn range_shape_for(query: &str) -> RangeShape {
        match nodes(query, range_params())
            .into_iter()
            .next()
            .map(|n| n.kind)
        {
            Some(PushKind::Range(r)) => r,
            other => panic!("{query} is not shape A: {other:?}"),
        }
    }

    /// Issue #579 part 3: a shape-A node is pushed whatever the resolution
    /// — the statement reads the selector's ID statement — and carries the
    /// selector's name and grouping for it.
    #[test]
    fn a_range_node_is_pushed_without_a_member_list() {
        let pushed = range_shape_for("sum by (mode) (rate(m[5m]))");
        let push = decide_range(
            &pushed,
            super::super::series_table::Numbering::new(None, 0)
                .finish()
                .into(),
        );
        assert_eq!(push.metric_name.as_deref(), Some("m"));
        assert_eq!(
            push.grouping,
            Some(Grouping {
                without: false,
                labels: vec!["mode".to_string()],
            })
        );
        assert_eq!((push.op, push.func), (RangeAggOp::Sum, PushedRangeFn::Rate));
        assert_eq!(push.range_ms, 300_000);
        assert_eq!(push.grid, pushed.grid);
    }

    fn range_push(points: u32) -> RangePush {
        RangePush {
            op: RangeAggOp::Sum,
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: Some("m".to_string()),
            grouping: None,
            grid: Grid {
                start_ms: 1_000,
                step_ms: 10,
                points,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            },
            range_ms: 300_000,
            table: None,
        }
    }

    fn row(mode: &str, gi: u32, agg: f64) -> super::super::grouped_rows::RangeAggRow {
        super::super::grouped_rows::RangeAggRow {
            gid: vec![("mode".to_string(), mode.to_string())],
            gi,
            agg: Some(agg),
        }
    }

    fn sentinel(agg: f64) -> super::super::grouped_rows::RangeAggRow {
        super::super::grouped_rows::RangeAggRow {
            gid: vec![(String::new(), String::new())],
            gi: 0,
            agg: Some(agg),
        }
    }

    /// Issue #989 step 1: a node as `(labels, time, value bits, drop_name)`
    /// per step.
    #[allow(clippy::type_complexity)]
    fn flat(node: &PushedNode) -> Vec<Vec<(Vec<(String, String)>, i64, u64, bool)>> {
        node.vectors()
            .iter()
            .map(|step| {
                step.iter()
                    .map(|s| (s.labels.0.to_vec(), s.t_ms, s.v.to_bits(), s.drop_name))
                    .collect()
            })
            .collect()
    }

    /// The node U1-6's and U1-7's rows make, written out by hand: two
    /// steps of `range_push(2)` (1,000 and 1,010 ms), `mode="idle"` then
    /// `mode="user"` in each, `drop_name` set.
    #[allow(clippy::type_complexity)]
    fn two_modes() -> Vec<Vec<(Vec<(String, String)>, i64, u64, bool)>> {
        let mode = |m: &str| vec![("mode".to_string(), m.to_string())];
        vec![
            vec![
                (mode("idle"), 1_000, 3.0f64.to_bits(), true),
                (mode("user"), 1_000, 1.0f64.to_bits(), true),
            ],
            vec![
                (mode("idle"), 1_010, 5.0f64.to_bits(), true),
                (mode("user"), 1_010, 2.0f64.to_bits(), true),
            ],
        ]
    }

    fn node_of(outcome: RangeOutcome) -> PushedNode {
        match outcome {
            RangeOutcome::Node(node) => node,
            other => panic!("{other:?}"),
        }
    }

    /// **U1-7 (issue #989 step 1, the OOM fix)**: plain rows, each key
    /// interned as it arrives, read through the production decoder give the
    /// node written out by hand; the sentinels' counts are read back.
    #[test]
    fn u1_7_compact_rows_read_as_the_node() {
        let push = range_push(2);
        let mut plain = RangeRows::default();
        for cell_row in [
            row("user", 1, 2.0),
            row("idle", 0, 3.0),
            row("user", 0, 1.0),
            row("idle", 1, 5.0),
            sentinel(0.0),
        ] {
            plain.push_plain(cell_row);
        }
        let node = node_of(
            range_rows_node(
                &push,
                plain.seal().expect("sealed"),
                true,
                &CancelToken::never(),
            )
            .expect("read"),
        );
        assert_eq!(flat(&node), two_modes());
        let mut counted = RangeRows::default();
        counted.push_plain(sentinel(4.0));
        counted.push_plain(super::super::grouped_rows::RangeAggRow {
            gid: vec![(String::new(), "hist_n".to_string())],
            gi: 0,
            agg: Some(7.0),
        });
        assert_eq!(
            (counted.histograms(), counted.hist_n(), counted.matched()),
            (4.0, 7.0, false)
        );
    }

    /// **U1-6 (issue #989 step 1)**: a keyed statement's rows, its data
    /// rows out of key order and its keys last, read through the production
    /// decoder (`push_keyed`, `seal`, `range_rows_node`) give the node
    /// written out by hand; key rows are not charged, data and sentinel
    /// rows are; a data row whose group has no key is refused.
    #[test]
    fn u1_6_keyed_rows_read_back_as_their_keys() {
        use super::super::grouped_rows::KeyedAggRow;
        let key = |m: &str| vec![("mode".to_string(), m.to_string())];
        let keyed =
            |arm: u8, gx: u32, gid: Vec<(String, String)>, gi: u32, agg: Option<f64>| KeyedAggRow {
                arm,
                gx,
                gid,
                gi,
                agg,
            };
        let rows = vec![
            keyed(0, 2, Vec::new(), 1, Some(2.0)),
            keyed(0, 1, Vec::new(), 0, Some(3.0)),
            keyed(0, 2, Vec::new(), 0, Some(1.0)),
            keyed(0, 1, Vec::new(), 1, Some(5.0)),
            keyed(1, 0, vec![(String::new(), String::new())], 0, Some(0.0)),
            keyed(2, 1, key("idle"), 0, None),
            keyed(2, 2, key("user"), 0, None),
        ];
        let mut decode = RangeRows::default();
        // Issue #989 step 5.1: whether a row is charged is its class's.
        let charged: Vec<bool> = rows
            .into_iter()
            .map(|r| {
                let class = keyed_class(&r);
                decode.push_keyed_as(r, class);
                class != KeyedClass::Key
            })
            .collect();
        assert_eq!(
            charged,
            [true, true, true, true, true, false, false],
            "key rows are not charged"
        );
        let push = range_push(2);
        let node = node_of(
            range_rows_node(
                &push,
                decode.seal().expect("every key"),
                true,
                &CancelToken::never(),
            )
            .expect("read"),
        );
        assert_eq!(flat(&node), two_modes());
        let mut missing = RangeRows::default();
        missing.push_keyed(keyed(0, 3, Vec::new(), 0, Some(1.0)));
        missing.push_keyed(keyed(2, 1, key("idle"), 0, None));
        assert!(missing.seal().is_err(), "a group with no key");
    }

    /// Rows are placed by `(gid, gi)`, never by position; the sentinel is
    /// picked out by its key wherever it arrives; each step's vector is in
    /// label order, carries the step's time and `drop_name`; and a chunk's
    /// `gi` is offset by its first grid index.
    #[test]
    fn range_rows_are_placed_by_group_and_index() {
        // "user" arrives first: the output order is the labels', not the
        // rows'.
        let push = range_push(4);
        let chunks = vec![
            (
                0,
                vec![
                    sentinel(0.0),
                    row("user", 1, 2.0),
                    row("idle", 0, 3.0),
                    row("user", 0, 1.0),
                ],
            ),
            (2, vec![row("idle", 1, 5.0), sentinel(0.0)]),
        ];
        let RangeOutcome::Node(node) =
            range_node(&push, chunks, true, &CancelToken::never()).expect("read")
        else {
            panic!("no histogram sample was counted");
        };
        assert_eq!((node.start_ms, node.step_ms), (1_000, 10));
        let got: Vec<Vec<(String, i64, u64, bool)>> = node
            .vectors()
            .iter()
            .map(|vector| {
                vector
                    .iter()
                    .map(|sample| {
                        (
                            sample.labels.get("mode").unwrap_or("").to_string(),
                            sample.t_ms,
                            sample.v.to_bits(),
                            sample.drop_name,
                        )
                    })
                    .collect()
            })
            .collect();
        assert_eq!(
            got,
            vec![
                vec![
                    ("idle".to_string(), 1_000, 3.0f64.to_bits(), true),
                    ("user".to_string(), 1_000, 1.0f64.to_bits(), true),
                ],
                vec![("user".to_string(), 1_010, 2.0f64.to_bits(), true)],
                vec![],
                vec![("idle".to_string(), 1_030, 5.0f64.to_bits(), true)],
            ]
        );
    }

    /// F6: any chunk's sentinel counting a histogram sample discards the
    /// node's answer.
    #[test]
    fn a_sentinel_counting_histograms_discards_the_answer() {
        let push = range_push(2);
        let chunks = vec![
            (0, vec![row("user", 0, 1.0), sentinel(0.0)]),
            (1, vec![sentinel(20.0)]),
        ];
        match range_node(&push, chunks, true, &CancelToken::never()).expect("read") {
            RangeOutcome::Histograms(n) => assert_eq!(n, 20),
            RangeOutcome::Node(n) => panic!("histograms were counted, got {n:?}"),
        }
    }

    /// A shape-B node's runs become one vector per grid index, with the
    /// fold's annotations carried on the node.
    #[test]
    fn instant_runs_become_one_vector_per_index() {
        let push = push_of(GroupedOp::Max, 2, 3, false);
        let node = instant_node(
            &push,
            vec![vec![run(1, 0, 2, 7.0, Some(1)), run(0, 1, 1, 9.0, Some(3))]],
            &CancelToken::never(),
        )
        .expect("fold");
        let got: Vec<Vec<(String, i64, u64)>> = node
            .vectors()
            .iter()
            .map(|vector| {
                vector
                    .iter()
                    .map(|sample| {
                        (
                            sample.labels.get("g").unwrap_or("").to_string(),
                            sample.t_ms,
                            sample.v.to_bits(),
                        )
                    })
                    .collect()
            })
            .collect();
        assert_eq!(
            got,
            vec![
                vec![("1".to_string(), 1_000, 7.0f64.to_bits())],
                vec![
                    ("0".to_string(), 1_010, 9.0f64.to_bits()),
                    ("1".to_string(), 1_010, 7.0f64.to_bits()),
                ],
                vec![("1".to_string(), 1_020, 7.0f64.to_bits())],
            ]
        );
        assert!(node.vectors().iter().flatten().all(|s| !s.drop_name));
        assert_eq!(
            node.annotations.base_messages().1,
            vec!["PromQL info: ignored histogram in max aggregation"]
        );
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
                matches!(got[0].kind, PushKind::Instant(_)),
                "{query} is shape B: {got:?}"
            );
        }
        let query = "sum(rate({__name__=~\"a.+\"}[5m]))";
        let got = nodes(query, plan_params);
        assert_eq!(got.len(), 1, "{query}: {got:?}");
        assert!(
            matches!(got[0].kind, PushKind::Range(_)),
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

    fn member(fp: u128, name: &str, pairs: &[(&str, &str)]) -> Member {
        Member {
            fingerprint: Fingerprint::from_raw(fp),
            metric_name: name.to_string(),
            labels: ls(pairs),
        }
    }

    /// T6: a node's members are ordered by `(metric_name, fingerprint)`,
    /// and `by (__name__)` keys each member by its own name.
    #[test]
    fn members_of_two_names_order_by_name_then_id() {
        let members = vec![
            member(1, "b", &[("k", "1")]),
            member(2, "a", &[("k", "1")]),
            member(3, "b", &[("k", "2")]),
            member(4, "a", &[("k", "2")]),
        ];
        let by_name = match nodes("count by (__name__) ({__name__=~\"a|b\"})", range_params())
            .into_iter()
            .next()
            .map(|n| n.kind)
        {
            Some(PushKind::Instant(g)) => g,
            other => panic!("not shape B: {other:?}"),
        };
        let push = decide(&by_name, &members, by_name.grid);
        assert_eq!(push.fingerprints, [2, 4, 1, 3].map(Fingerprint::from_raw));
        assert_eq!(push.gids, vec![0, 0, 1, 1]);
        assert_eq!(
            push.groups,
            vec![
                (Labels::default(), Some("a".to_string())),
                (Labels::default(), Some("b".to_string())),
            ]
        );
    }

    /// The fan-out's groups become members carrying their own name.
    #[test]
    fn the_fan_outs_groups_become_named_members() {
        let groups = vec![
            crate::metrics::labels::MetricSeriesGroup {
                metric_name: "a".to_string(),
                series: vec![(Fingerprint::from_raw(9), ls(&[("k", "1")]))],
            },
            crate::metrics::labels::MetricSeriesGroup {
                metric_name: "b".to_string(),
                series: vec![(Fingerprint::from_raw(1), ls(&[("k", "2")]))],
            },
        ];
        assert_eq!(
            members_of_groups(&groups),
            vec![member(9, "a", &[("k", "1")]), member(1, "b", &[("k", "2")])]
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

    fn verdicts_at(
        plan: &QueryPlan,
        arms: &[(SelectorId, Arm)],
    ) -> Vec<(usize, Result<PushShape, NodeDecline>)> {
        let plan_params = range_params();
        node_verdicts(plan, &plan_params, true, &arms.iter().cloned().collect())
    }

    /// The one verdict of `query`'s plan under `arms`.
    fn verdict_of_query(query: &str, arms: &[(SelectorId, Arm)]) -> Result<PushShape, NodeDecline> {
        let told = verdicts_at(&plan_of(query, range_params()), arms);
        assert_eq!(told.len(), 1, "{query}: {told:?}");
        told.into_iter().next().expect("one verdict").1
    }

    fn join_of(query: &str, arms: &[(SelectorId, Arm)]) -> JoinShape {
        match verdict_of_query(query, arms).map(|n| n.kind) {
            Ok(PushKind::Join(join)) => *join,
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
            (join.op, join.bin, join.bool_modifier),
            (RangeAggOp::Sum, JoinOp::Add, false)
        );
        assert_eq!(
            (
                join.lhs.selector,
                join.lhs.metric_name.as_str(),
                join.lhs.func
            ),
            (0, "rx", PushedRangeFn::Rate)
        );
        assert_eq!(
            (
                join.rhs.selector,
                join.rhs.metric_name.as_str(),
                join.rhs.range_ms
            ),
            (1, "tx", 300_000)
        );
        assert_eq!(
            (join.lhs.arm.clone(), join.rhs.arm.clone()),
            (Arm::Raw, Arm::Raw)
        );
        assert_eq!(join.grid(), range_grid());
        let join = join_of(
            "max without (device) (irate(rx[5m]) > bool increase(tx[5m]))",
            &[(1, level_arm(0, 60_000))],
        );
        assert!(join.bool_modifier);
        assert_eq!(
            (join.lhs.func, join.rhs.func),
            (PushedRangeFn::Irate, PushedRangeFn::Increase)
        );
        assert_eq!(
            (join.lhs.arm.clone(), join.rhs.arm.clone()),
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
        assert_eq!(shape.selectors(), vec![0, 1]);
        // Issue #989 step 4.2: the one membership rule, and the candidates'
        // owner of each selector it names.
        assert_eq!(shape.selector_ids().collect::<Vec<_>>(), vec![0, 1]);
        let candidates = super::super::shape::Candidates::new(verdicts_at(
            &plan_of("sum(rate(rx[5m]) + rate(tx[5m]))", range_params()),
            &[],
        ));
        let node = candidates.owner(0).expect("the join owns its left side");
        assert!(matches!(node.kind, PushKind::Join(_)), "{node:?}");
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
        // A child that is not two range functions is not a candidate.
        assert!(verdicts_at(&plan_of("sum(abs(rate(rx[5m])))", range_params()), &[]).is_empty());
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
        let Some((
            _,
            Ok(PushShape {
                kind: PushKind::Join(join),
                ..
            }),
        )) = told.first()
        else {
            panic!("not shape C: {told:?}");
        };
        assert_eq!(join.lhs.scale, Some(135_000f64 / 300_000f64));
        assert_eq!(join.rhs.scale, None, "rate is never scaled");
        let join = join_of("sum(increase(rx[5m]) + increase(tx[5m]))", &[]);
        assert_eq!((join.lhs.scale, join.rhs.scale), (None, None));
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
                "topk(3, rate(rx[5m]) + rate(tx[5m]))",
            ],
            &[],
            NodeDecline::Aggregation,
        );
        // D2.
        assert_part4_declines(
            &["sum(rate(rx[5m]) + delta(tx[5m]))"],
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
                .any(|(_, r)| *r == Err(NodeDecline::GridOverflow)),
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
            Ok(PushKind::Range(r)) => assert_eq!(r.arm, fine),
            other => panic!("not shape A: {other:?}"),
        }
        let join = join_of(
            "sum(rate(rx[5m]) + rate(tx[5m]))",
            &[(0, fine.clone()), (1, fine.clone())],
        );
        assert_eq!((join.lhs.arm, join.rhs.arm), (fine.clone(), fine));
    }

    /// **U1 (issue #18 part 2a): every arm is pushable** — a 720 s level
    /// on either side of either shape, and a 60 s level that is not the
    /// finest, are pushed and carried on the shape.
    #[test]
    fn every_arm_is_pushable() {
        for arm in [level_arm(1, 720_000), level_arm(1, 60_000)] {
            match verdict_of_query("sum(rate(rx[1h]))", &[(0, arm.clone())]).map(|n| n.kind) {
                Ok(PushKind::Range(r)) => assert_eq!(r.arm, arm, "shape A"),
                other => panic!("sum(rate(rx[1h])) under {arm:?}: {other:?}"),
            }
            for side in [0, 1] {
                let query = "sum(rate(rx[1h]) + rate(tx[1h]))";
                match verdict_of_query(query, &[(side, arm.clone())]).map(|n| n.kind) {
                    Ok(PushKind::Join(j)) => {
                        let carried = if side == 0 { j.lhs.arm } else { j.rhs.arm };
                        assert_eq!(carried, arm, "{query}, side {side}");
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
                Ok(PushKind::Join(j)) => assert_eq!(j.matching, Some(want), "{query}"),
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

    /// **U-P2-2 (issue #989 step P2): the first bad step is the least grid
    /// index of the matching sentinel's rows, in any arrival order; the
    /// rows keep their size.**
    #[test]
    fn u_p2_2_the_first_bad_step_is_the_least() {
        let row = |gid: &[(&str, &str)], gi: u32, agg: Option<f64>| {
            super::super::grouped_rows::RangeAggRow {
                gid: gid
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                gi,
                agg,
            }
        };
        let mut rows = RangeRows::default();
        rows.push_plain(row(&[("job", "x")], 0, Some(1.0)));
        assert_eq!((rows.matched(), rows.first_bad()), (false, None));
        for gi in [9, 4, 6] {
            rows.push_plain(row(&[("", "match")], gi, Some(f64::NAN)));
        }
        assert_eq!((rows.matched(), rows.first_bad()), (true, Some(4)));
        let mut zero = RangeRows::default();
        zero.push_plain(row(&[("", "match")], 0, Some(f64::NAN)));
        assert_eq!(zero.first_bad(), Some(0));
        assert_eq!(std::mem::size_of::<RangeRows>(), RANGE_ROWS_SIZE);
    }

    /// `RangeRows`'s size on the entry (881f2e7d).
    const RANGE_ROWS_SIZE: usize = 160;

    /// **U3 (issue #579 part 5): the match sentinel is its own key.**
    #[test]
    fn the_match_sentinel_is_its_own_key() {
        let kv = |k: &str, v: &str| vec![(k.to_string(), v.to_string())];
        assert!(is_match_sentinel(&kv("", "match")));
        assert!(!is_match_sentinel(&kv("", "")));
        assert!(!is_match_sentinel(&kv("role", "match")));
    }

    /// **U3 (issue #904 part 6): the statement's group keys become the
    /// push's groups**, a `__name__` pair as the name channel, and each run
    /// keeps its group id.
    #[test]
    fn mem_keys_become_groups() {
        let shape = GroupedShape {
            op: GroupedOp::Count,
            steps: ScalarSteps::NONE,
            selector: 0,
            metric_name: None,
            grouping: Some(Grouping {
                without: false,
                labels: vec!["__name__".to_string(), "k1".to_string()],
            }),
            grid: Grid {
                start_ms: 1_000,
                step_ms: 10,
                points: 3,
                lookback_ms: DEFAULT_LOOKBACK_MS,
                later_ms: Some(0),
            },
            expr_pos: 0,
            instant: false,
        };
        let (push, runs) = push_from_mem(
            &shape,
            r#"[[["__name__","a"],["k1","x"]],[["k1","y"]]]"#,
            None,
            vec![(0, 0, 2, 3.0, 0), (1, 1, 1, 1.0, 0)],
        )
        .expect("keys");
        assert_eq!(
            push.groups,
            vec![
                (
                    Labels::new([("k1".to_string(), "x".to_string())]),
                    Some("a".to_string())
                ),
                (Labels::new([("k1".to_string(), "y".to_string())]), None),
            ]
        );
        assert_eq!(
            runs.iter()
                .map(|r| (r.gid, r.gi_start, r.gi_end, r.agg.to_bits(), r.flags))
                .collect::<Vec<_>>(),
            vec![
                (0, 0, 2, 3.0f64.to_bits(), None),
                (1, 1, 1, 1.0f64.to_bits(), None)
            ]
        );
    }

    /// **U4 (issue #904 part 6): the series sentinel is not a group.**
    #[test]
    fn the_series_sentinel_is_not_a_group() {
        let push = range_push(1);
        let series = super::super::grouped_rows::RangeAggRow {
            gid: vec![(String::new(), "series".to_string())],
            gi: 0,
            agg: Some(7.0),
        };
        let RangeOutcome::Node(node) = range_node(
            &push,
            vec![(0, vec![series, row("user", 0, 2.0)])],
            true,
            &CancelToken::never(),
        )
        .expect("read") else {
            panic!("no histogram sample was counted");
        };
        assert_eq!(node.vectors().len(), 1);
        assert_eq!(
            node.vectors()[0].len(),
            1,
            "one group: {:?}",
            node.vectors()
        );
        assert_eq!(node.vectors()[0][0].labels.get("mode"), Some("user"));
        assert!(
            node.vectors().iter().flatten().all(|s| s.v != 7.0),
            "{:?}",
            node.vectors()
        );
    }

    /// **T-Pcut-7** (grouped.rs): a level statement's carrier rows, among
    /// its data rows. (a) Two carriers: the least is the node's point, and
    /// neither is a data cell or a count. (b) None: no point. (c)
    /// [`observed`]: the carrier's point, else `lo`.
    #[test]
    fn t_pcut_7_the_carrier_sets_the_point_and_is_no_cell() {
        use crate::metrics::grouped_rows::RangeAggRow;
        let carrier = |b: f64| RangeAggRow {
            gid: vec![(String::new(), "built".to_string())],
            gi: 5,
            agg: Some(b),
        };
        let data = |gi: u32| RangeAggRow {
            gid: vec![("i".to_string(), "a".to_string())],
            gi,
            agg: Some(1.5),
        };
        // (a)
        let mut rows = RangeRows::default();
        for row in [
            data(0),
            carrier(7_200_000.),
            data(1),
            carrier(3_600_000.),
            data(2),
        ] {
            rows.push_plain(row);
        }
        assert_eq!(rows.built(), Some(3_600_000), "(a) the least carrier");
        assert_eq!(rows.cells.len(), 3, "(a) the data rows alone are cells");
        assert_eq!(
            (rows.histograms(), rows.hist_n(), rows.matched()),
            (0.0, 0.0, false),
            "(a) a carrier is no count"
        );
        assert_eq!(rows.keys.len(), 1, "(a) one group, the data rows'");
        // (b)
        let mut none = RangeRows::default();
        none.push_plain(data(0));
        assert_eq!(none.built(), None, "(b) no carrier, no point");
        // (c)
        assert_eq!(observed(None, 1_000), 1_000, "(c) no run row: lo");
        assert_eq!(
            observed(Some(5_000), 1_000),
            5_000,
            "(c) the carrier's point"
        );
    }
}
