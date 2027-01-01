//! May an aggregate be worked out in the database, and if not, why:
//! [`Stage::of`], asked once for each aggregate of the query before its
//! series are looked for. Once they are known a node can still be read in:
//! those reasons are `exec.rs`'s `Decline` records.

use std::collections::HashMap;

use pulsus_promql::eval::binop;
use pulsus_promql::plan::{RangeSource, for_each_child};
use pulsus_promql::{Grouping, PlanExpr, PlanParams, QueryPlan, SelectorId, SelectorSpec};

use super::grouped::{
    Arm, Combine, Combined, JoinOp, JoinShape, Leaf, LeafShape, LeafValue, MOST_INPUTS, MatchSpec,
    OverGroup, RangeCall, ScalarStep, ScalarSteps, Term, ValueFn, ValueStep, by_name, constant_of,
    grid_of, is_general, range_scale, turns_on_last_digits,
};
use super::promql_compare::{Argument, CompareShape};
use super::render::grouped::leaf_fits;
use super::render::stages::result_fits;

/// What the database works out for one aggregate. [`Stage::of`] is the one
/// place that says so.
#[derive(Debug, Clone, PartialEq)]
// Nearly every node is a `Fold`; boxed, each would allocate once more.
#[allow(clippy::large_enum_variant)]
pub enum Stage {
    /// An aggregate over one selector.
    Fold(LeafShape),
    /// An aggregate over a pair, each side a range function or a plain
    /// metric. Boxed: each side has its own grid (step P7b), and a node of
    /// another kind does not hold it.
    Join(Box<JoinShape>),
    /// `compare()` over two arguments, each a selector or one of the two above
    /// (issue #873).
    Compare(Box<CompareShape>),
}

/// Issue #579: one `Aggregate` node the database can answer, keyed by its
/// `self_pos` — the key the evaluator looks the answer up by.
#[derive(Debug, Clone, PartialEq)]
pub struct PushShape {
    pub self_pos: usize,
    pub kind: Stage,
}

impl PushShape {
    /// The first selector under this node: shape C's left side.
    pub fn selector(&self) -> SelectorId {
        self.selector_ids().next().expect("a node reads a selector")
    }

    /// Every selector under this node, in written order, without
    /// allocating: a join's left side then its right, else the one
    /// selector; of a comparison, those of its first argument, then of its
    /// second.
    pub fn selector_ids(&self) -> impl Iterator<Item = SelectorId> + '_ {
        let arguments: &[Argument] = match &self.kind {
            Stage::Fold(_) | Stage::Join(_) => &[],
            Stage::Compare(compare) => &compare.arguments,
        };
        let inputs = self.kind.inputs().iter();
        inputs
            .chain(arguments.iter().flat_map(Argument::inputs))
            .map(|leaf| leaf.selector)
    }
}

/// Why an aggregate is read in and worked out in this process, by its name
/// in explain. [`Stage::of`] gives it, from the query, its times and each
/// selector's arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeDecline {
    /// An aggregation no statement computes, `quantile` with a number that is
    /// not one from 0 to 1 at every step, `topk`, `bottomk` or `limitk` with
    /// one that keeps no member or is not known beforehand, or an aggregate
    /// over another.
    Aggregation,
    /// A range function the database does not compute, or not with the
    /// number it is given, or whose last digits the answer would turn on.
    RangeFunction,
    /// A function no statement computes over its series.
    Function,
    /// The selector is not plain: a subquery's, `anchored` or `smoothed`,
    /// `info()`'s, under `histogram_count`, `histogram_sum` or
    /// `histogram_avg`, a metric name with another matcher on the name, or
    /// one of a pair without a metric name.
    Selector,
    /// `by (__name__)` over a range function.
    NameGrouping,
    /// The grid's arithmetic would overflow in the database.
    GridOverflow,
    /// An operator no statement computes, or a third vector.
    Operator,
    /// `fill` in a vector match.
    Matching,
    /// An operand that is a number not worked out beforehand: one that can
    /// change with the step, or `pi()`.
    Parameter,
    /// What is applied to the values takes more text than
    /// [`MOST_TEXT`](super::render::grouped::MOST_TEXT).
    StatementTooLarge,
}

/// Why an expression is not worked out in the database, as closely as the
/// place that decides it knows. A comparison's refusal says it
/// (`promql_compare.rs`); explain tells an aggregate's [`NodeDecline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// An aggregation no statement computes, or one under another.
    Aggregation,
    /// An aggregation that is computed, but not with its number.
    AggregationNumber,
    /// A range function the database does not compute.
    RangeFunction,
    /// One it does, but not with its number.
    RangeFunctionNumber,
    /// `predict_linear` whose time is another distance from each step.
    RangeFunctionFixed,
    /// A function no statement computes.
    Function,
    /// One that is computed, but not with its numbers.
    FunctionNumbers,
    /// A range function over a subquery.
    OfSubquery,
    /// A selector that stands in a subquery.
    InSubquery,
    Smoothed,
    Anchored,
    /// A metric name with another matcher on the name.
    SecondName,
    /// A side of a pair without a metric name.
    NoName,
    /// Any other that is not plain, such as `info()`'s.
    Selector,
    NameGrouping,
    GridOverflow,
    /// An operator no statement computes, or two vectors right under none.
    Operator,
    /// More than [`MOST_INPUTS`] vectors.
    TooManyVectors,
    /// Members kept of the results of two vectors whose names differ.
    MembersOfSeveral,
    /// `fill` in a vector match.
    Fill,
    /// Labels chosen for the match of more than two vectors.
    ChosenLabels,
    Parameter,
    StatementTooLarge,
}

impl Cause {
    /// The name explain has for it.
    pub fn decline(self) -> NodeDecline {
        match self {
            Cause::Aggregation | Cause::AggregationNumber => NodeDecline::Aggregation,
            Cause::RangeFunction | Cause::RangeFunctionNumber | Cause::RangeFunctionFixed => {
                NodeDecline::RangeFunction
            }
            Cause::Function | Cause::FunctionNumbers => NodeDecline::Function,
            Cause::OfSubquery
            | Cause::InSubquery
            | Cause::Smoothed
            | Cause::Anchored
            | Cause::SecondName
            | Cause::NoName
            | Cause::Selector => NodeDecline::Selector,
            Cause::NameGrouping => NodeDecline::NameGrouping,
            Cause::GridOverflow => NodeDecline::GridOverflow,
            Cause::Operator | Cause::TooManyVectors | Cause::MembersOfSeveral => {
                NodeDecline::Operator
            }
            Cause::Fill | Cause::ChosenLabels => NodeDecline::Matching,
            Cause::Parameter => NodeDecline::Parameter,
            Cause::StatementTooLarge => NodeDecline::StatementTooLarge,
        }
    }
}

/// What [`Stage::of`] says of one aggregate of the query.
pub type Verdict = Result<PushShape, Refused>;

/// An aggregate read in: its place in the query (`self_pos`), which
/// `count_values` has none of, and why.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused {
    pub self_pos: Option<usize>,
    pub why: NodeDecline,
    /// Of a comparison, the place of what in it is declined, and the cause:
    /// nothing else can work that one out, so the query is refused, and says
    /// this.
    pub declined: Option<(Place, Cause)>,
}

/// Where an expression stands in a query: how many [`for_each_child`] meets
/// before it, from the whole of it on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Place(usize);

impl Place {
    /// The place of `node`, an expression of `plan` itself.
    fn of(plan: &QueryPlan, node: &PlanExpr) -> Option<Place> {
        let mut met = 0;
        let wanted = &mut |expr: &PlanExpr| {
            met += 1;
            std::ptr::eq(expr, node)
        };
        first_met(&plan.root, wanted, &mut Vec::new()).then(|| Place(met - 1))
    }

    /// The expression of `plan` that stands here, the last, after those it
    /// stands in, from the whole query in.
    pub fn in_query(self, plan: &QueryPlan) -> Vec<&PlanExpr> {
        let mut left = self.0 + 1;
        let wanted = &mut |_: &PlanExpr| {
            left -= 1;
            left == 0
        };
        let mut path = Vec::new();
        first_met(&plan.root, wanted, &mut path);
        path
    }
}

/// Adds to `path` the way from `expr` to the first expression of it, itself
/// included, that is `wanted`, if one is.
fn first_met<'e>(
    expr: &'e PlanExpr,
    wanted: &mut dyn FnMut(&PlanExpr) -> bool,
    path: &mut Vec<&'e PlanExpr>,
) -> bool {
    path.push(expr);
    let mut found = wanted(expr);
    if !found {
        for_each_child(expr, &mut |child| {
            found = found || first_met(child, wanted, path);
        });
    }
    if !found {
        path.pop();
    }
    found
}

/// Why an expression is not worked out in the database, and which one it is:
/// said once, where it is decided.
type Declined<'e> = (Cause, &'e PlanExpr);

/// Issue #989 step P5c: what an aggregate is over: `leaf`, and the numbers
/// applied to its value, or the decline for an operator no statement
/// computes.
struct Operand<'e> {
    leaf: &'e PlanExpr,
    steps: Result<ScalarSteps, Declined<'e>>,
}

impl<'e> Operand<'e> {
    /// The one reader of an aggregate's child. A binary expression with a
    /// number on one side is a step over the other; one with a number on
    /// neither side, or on both, is a leaf.
    fn of(expr: &'e PlanExpr) -> Self {
        let mut leaf = expr;
        let mut steps = Vec::new();
        let mut declined = None;
        loop {
            if let Some(Ok((funcs, inner))) = ValueFn::over(leaf) {
                steps.extend(funcs.into_iter().rev().map(ValueStep::Function));
                leaf = inner;
                continue;
            }
            let PlanExpr::Binary {
                op: bin,
                lhs,
                rhs,
                bool_modifier,
                ..
            } = leaf
            else {
                break;
            };
            let (number, number_on_left, inner) = match (constant_of(lhs), constant_of(rhs)) {
                (None, Some(number)) => (number, false, lhs),
                (Some(number), None) => (number, true, rhs),
                (None, None) | (Some(_), Some(_)) => break,
            };
            match JoinOp::of(*bin) {
                Ok(op) => steps.push(ValueStep::Number(ScalarStep {
                    op,
                    number,
                    number_on_left,
                    bool_modifier: *bool_modifier,
                    drops_name: binop::vector_scalar_drops_name(*bin, *bool_modifier),
                })),
                Err(_) => declined = Some((Cause::Operator, leaf)),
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
}

/// What [`Stage::of`] reads beside the aggregate: the query's selectors and
/// times, and each selector's arm.
pub struct Asked<'q> {
    pub plan: &'q QueryPlan,
    pub params: &'q PlanParams,
    pub arms: &'q HashMap<SelectorId, Arm>,
}

impl<'q> Asked<'q> {
    /// A selector's arm; one the caller did not decide is `Raw`.
    fn arm(&self, id: SelectorId) -> Arm {
        self.arms.get(&id).cloned().unwrap_or(Arm::Raw)
    }
}

/// What an expression reads of a selector at each step.
struct Read<'q> {
    value: LeafValue,
    selector: &'q SelectorSpec,
    range_ms: i64,
}

/// What `expr` reads, if an aggregate over it, or over a pair of which it is
/// a side, is worked out in the database; or why not. **No `_` arm**: what a
/// new kind of expression is under an aggregate is said here before it
/// compiles. A pair is no leaf.
#[deny(clippy::wildcard_enum_match_arm)]
fn read_of<'q>(expr: &PlanExpr, asked: &Asked<'q>) -> Result<Read<'q>, Cause> {
    if let Some(call) = RangeCall::of(expr) {
        let (func, source) = call.parts();
        let func = func?;
        let RangeSource::Selector(id) = source else {
            return Err(Cause::OfSubquery);
        };
        let selector = &asked.plan.selectors[*id];
        return Ok(Read {
            value: LeafValue::Window(func),
            selector,
            range_ms: selector.range_ms.ok_or(Cause::Selector)?,
        });
    }
    match expr {
        PlanExpr::Selector(id) => {
            let selector = &asked.plan.selectors[*id];
            if selector.range_ms.is_some() {
                return Err(Cause::Selector);
            }
            Ok(Read {
                value: LeafValue::LastReading,
                selector,
                range_ms: asked.params.lookback_ms,
            })
        }
        PlanExpr::Binary {
            scalar_operand: true,
            ..
        } => Err(Cause::Parameter),
        // A pair is worked out only right under an aggregate.
        PlanExpr::Binary { .. } | PlanExpr::SetOp { .. } => Err(Cause::Operator),
        PlanExpr::Aggregate { .. } | PlanExpr::CountValues { .. } => Err(Cause::Aggregation),
        PlanExpr::Info { .. } => Err(Cause::Selector),
        PlanExpr::MathFn { .. } => Err(match ValueFn::over(expr) {
            Some(Err(cause)) => cause,
            _ => Cause::Function,
        }),
        PlanExpr::DateFn { .. }
        | PlanExpr::Timestamp { .. }
        | PlanExpr::Absent { .. }
        | PlanExpr::AbsentOverTime { .. }
        | PlanExpr::VectorOf { .. }
        | PlanExpr::Compare { .. }
        | PlanExpr::Sort { .. }
        | PlanExpr::SortByLabel { .. }
        | PlanExpr::LabelReplace { .. }
        | PlanExpr::LabelJoin { .. }
        | PlanExpr::HistogramQuantile { .. }
        | PlanExpr::HistogramQuantiles { .. }
        | PlanExpr::HistogramAccessor { .. }
        | PlanExpr::HistogramFraction { .. } => Err(Cause::Function),
        // Calls, which `RangeCall::of` has taken above.
        PlanExpr::RangeFn { .. } | PlanExpr::OverTime { .. } | PlanExpr::OverTimeParam { .. } => {
            Err(Cause::RangeFunction)
        }
        // Numbers, a string and a bare range: the parser puts none of
        // them under an aggregate.
        PlanExpr::Scalar(_)
        | PlanExpr::Time
        | PlanExpr::ScalarFn { .. }
        | PlanExpr::ScalarOf { .. }
        | PlanExpr::StringLiteral(_)
        | PlanExpr::RangeVector { .. } => Err(Cause::Function),
    }
}

/// The leaf `operand` is, of an aggregate alone or of a side of a pair: the
/// one place it is decided. Its grid is given apart: one that would overflow
/// is the last reason of all.
fn leaf_of<'e>(operand: Operand<'e>, asked: &Asked<'_>) -> Result<Option<Leaf>, Declined<'e>> {
    let node = operand.leaf;
    let Read {
        value,
        selector,
        range_ms,
    } = read_of(node, asked).map_err(|cause| (cause, node))?;
    let metric_name = plain_metric_name(selector).map_err(|cause| (cause, node))?;
    let steps = operand.steps?;
    let Some(grid) = grid_of(selector, asked.params, range_ms) else {
        return Ok(None);
    };
    let (value, scale) = match value {
        LeafValue::Window(func) => {
            let func = func.on(grid).ok_or((Cause::RangeFunctionFixed, node))?;
            (LeafValue::Window(func), range_scale(func, selector))
        }
        LeafValue::LastReading => (LeafValue::LastReading, None),
    };
    Ok(Some(Leaf {
        value,
        steps,
        selector: selector.id,
        metric_name,
        range_ms,
        scale,
        grid,
        arm: asked.arm(selector.id),
    }))
}

/// The leaf `operand` is, a side of a pair.
fn input_of<'e>(operand: Operand<'e>, asked: &Asked<'_>) -> Result<Option<Leaf>, Declined<'e>> {
    let node = operand.leaf;
    let leaf = leaf_of(operand, asked)?;
    // The match may be by the name, and one table holds its series.
    if leaf.as_ref().is_some_and(|leaf| leaf.metric_name.is_none()) {
        return Err((Cause::NoName, node));
    }
    Ok(leaf)
}

impl Stage {
    /// The selectors it reads, in written order; none for a comparison, whose
    /// [arguments](Argument::inputs) have them.
    pub fn inputs(&self) -> &[Leaf] {
        match self {
            Stage::Fold(shape) => std::slice::from_ref(&shape.leaf),
            Stage::Join(join) => &join.inputs,
            Stage::Compare(_) => &[],
        }
    }

    /// Its aggregation's name; `compare` for a comparison.
    pub fn name(&self) -> &'static str {
        match self {
            Stage::Fold(shape) => shape.op.name(),
            Stage::Join(join) => join.op.name(),
            Stage::Compare(_) => "compare",
        }
    }

    /// Whether its answer would turn on a last digit
    /// ([`turns_on_last_digits`]).
    fn turns_on_last_digits(&self) -> bool {
        match self {
            Stage::Fold(shape) => turns_on_last_digits(shape.op, self.inputs(), None),
            Stage::Join(join) => turns_on_last_digits(join.op, self.inputs(), Some(&join.result)),
            Stage::Compare(_) => false,
        }
    }

    /// What the database works out for `node`, or why not; `None` where it is
    /// no aggregation of groups.
    fn aggregate<'e>(node: &'e PlanExpr, asked: &Asked<'_>) -> Option<Result<Self, Declined<'e>>> {
        let PlanExpr::Aggregate {
            op,
            expr,
            param,
            grouping,
            self_pos,
            expr_pos,
            ..
        } = node
        else {
            return None;
        };
        let noted_at = op.noted_at(*expr_pos, *self_pos);
        let over = OverGroup::of(*op, param.as_deref()).map_err(|cause| (cause, node));
        let name_declined = by_name(grouping.as_ref()).then_some((Cause::NameGrouping, node));
        Some(
            over.and_then(|op| {
                Self::over(op, expr, grouping.as_ref(), name_declined, noted_at, asked)
            }),
        )
    }

    /// Whether the database works out `node`, and as what, or why it is read
    /// in, with its place; `None` when `node` is no aggregate. The one place
    /// that decides it from the query.
    pub fn of(node: &PlanExpr, asked: &Asked<'_>) -> Option<Verdict> {
        match node {
            PlanExpr::Aggregate { self_pos, .. } => {
                let self_pos = *self_pos;
                let stage = Self::aggregate(node, asked)?;
                // By itself it is better read in than decided by a last digit.
                let stage = stage.map_err(|(cause, _)| cause.decline());
                let stage = stage.and_then(|stage| match stage.turns_on_last_digits() {
                    true => Err(NodeDecline::RangeFunction),
                    false => Ok(stage),
                });
                Some(match stage {
                    Ok(kind) => Ok(PushShape { self_pos, kind }),
                    Err(why) => Err(Refused {
                        self_pos: Some(self_pos),
                        why,
                        declined: None,
                    }),
                })
            }
            // Its groups are made from the values.
            PlanExpr::CountValues { .. } => Some(Err(Refused {
                self_pos: None,
                why: NodeDecline::Aggregation,
                declined: None,
            })),
            PlanExpr::Compare {
                first,
                second,
                self_pos,
                first_pos,
                second_pos,
            } => {
                let self_pos = *self_pos;
                let argument = |expr: &PlanExpr, noted_at: usize| {
                    Self::argument(expr, noted_at, asked).map_err(|(cause, node)| Refused {
                        self_pos: Some(self_pos),
                        why: cause.decline(),
                        declined: Place::of(asked.plan, node).map(|place| (place, cause)),
                    })
                };
                let both = argument(first, *first_pos)
                    .and_then(|input| Ok([input, argument(second, *second_pos)?]));
                Some(both.map(|arguments| PushShape {
                    self_pos,
                    kind: Stage::Compare(Box::new(CompareShape {
                        arguments,
                        self_pos,
                    })),
                }))
            }
            _ => None,
        }
    }

    /// Whether `other` is the same aggregation as this one, worked out of other
    /// selectors: of the same series, the two have the same results. Whatever
    /// else they have has to be equal.
    pub fn works_as(&self, other: &Stage) -> bool {
        let mut other = other.clone();
        if let (Stage::Fold(own), Stage::Fold(other)) = (self, &mut other) {
            other.noted_at = own.noted_at;
        }
        let inputs = match &mut other {
            Stage::Fold(shape) => std::slice::from_mut(&mut shape.leaf),
            Stage::Join(join) => &mut join.inputs[..],
            Stage::Compare(_) => &mut [],
        };
        for (own, other) in self.inputs().iter().zip(inputs) {
            other.selector = own.selector;
        }
        *self == other
    }

    /// What a comparison's argument is, or what of it is declined, and why: the
    /// expression inside the numbers and the functions of one value first, then
    /// an operator with a number. The refusal names what is given here. Its
    /// last digits are no reason to decline it: nothing else can work a
    /// comparison out. `docs/api.md` §3.8 says what they do.
    fn argument<'e>(
        expr: &'e PlanExpr,
        noted_at: usize,
        asked: &Asked<'_>,
    ) -> Result<Argument, Declined<'e>> {
        let Operand { leaf: node, steps } = Operand::of(expr);
        let argument = match Self::aggregate(node, asked) {
            Some(stage) => Argument::Results(stage?, steps?),
            None => {
                let by_itself = Operand {
                    leaf: node,
                    steps: Ok(ScalarSteps::NONE),
                };
                let leaf = leaf_of(by_itself, asked)?;
                let steps = steps?;
                let leaf = leaf.ok_or((Cause::GridOverflow, node))?;
                Argument::Leaf(Leaf { steps, ..leaf }, noted_at)
            }
        };
        match leaf_fits(argument.steps()) {
            true => Ok(argument),
            false => Err((Cause::StatementTooLarge, node)),
        }
    }

    /// `op` over `expr`. `name_declined` is the decline of a grouping by the
    /// metric's name, for what gives no name to it.
    fn over<'e>(
        op: OverGroup,
        expr: &'e PlanExpr,
        grouping: Option<&Grouping>,
        name_declined: Option<Declined<'e>>,
        noted_at: usize,
        asked: &Asked<'_>,
    ) -> Result<Stage, Declined<'e>> {
        let operand = Operand::of(expr);
        let node = operand.leaf;
        if !combines(operand.leaf) {
            let leaf = leaf_of(operand, asked)?;
            // The output's name channel is the group key's: a range function
            // gives no name to it.
            let named = leaf
                .as_ref()
                .is_none_or(|leaf| leaf.value == LeafValue::LastReading);
            if let Some(declined) = name_declined.filter(|_| !named) {
                return Err(declined);
            }
            let leaf = leaf.ok_or((Cause::GridOverflow, node))?;
            if is_general(std::slice::from_ref(&leaf), None) && !leaf_fits(&leaf.steps) {
                return Err((Cause::StatementTooLarge, node));
            }
            return Ok(Stage::Fold(LeafShape {
                op,
                grouping: grouping.cloned(),
                leaf,
                noted_at,
            }));
        }
        let mut inputs = Vec::new();
        let mut matched = Matched::default();
        let result = combined(operand, asked, &mut inputs, &mut matched)?;
        if let Some(declined) = name_declined {
            return Err(declined);
        }
        let result = result?;
        if let Some(declined) = matched.declined {
            return Err(declined);
        }
        let shape = JoinShape {
            op,
            grouping: grouping.cloned(),
            // `None` for the default matching.
            matching: matched.explicit,
            inputs: inputs
                .into_iter()
                .collect::<Option<_>>()
                .ok_or((Cause::GridOverflow, node))?,
            result,
        };
        if !shape.is_pair() {
            if shape.matching.is_some() {
                return Err((Cause::ChosenLabels, node));
            }
            // A kept member's name can be any input's.
            if op.pick().is_some() {
                return Err((Cause::MembersOfSeveral, node));
            }
            if shape.inputs.len() > MOST_INPUTS {
                return Err((Cause::TooManyVectors, node));
            }
        }
        if is_general(&shape.inputs, Some(&shape.result)) && !result_fits(&shape) {
            return Err((Cause::StatementTooLarge, node));
        }
        Ok(Stage::Join(Box::new(shape)))
    }
}

/// Whether `expr` makes one result of two.
pub(super) fn combines(expr: &PlanExpr) -> bool {
    matches!(
        expr,
        PlanExpr::SetOp { .. }
            | PlanExpr::Binary {
                scalar_operand: false,
                ..
            }
    )
}

/// How the results of an expression are matched.
#[derive(Default)]
struct Matched<'e> {
    /// Any that is not the default.
    explicit: Option<MatchSpec>,
    declined: Option<Declined<'e>>,
}

/// The result `operand` is of two, its inputs added to `inputs` in written
/// order. A reason an input is read in comes first, then that of an operator.
fn combined<'e>(
    operand: Operand<'e>,
    asked: &Asked<'_>,
    inputs: &mut Vec<Option<Leaf>>,
    matched: &mut Matched<'e>,
) -> Result<Result<Combined, Declined<'e>>, Declined<'e>> {
    let node = operand.leaf;
    let (by, lhs, rhs, matching, group, filled) = match node {
        PlanExpr::Binary {
            op,
            lhs,
            rhs,
            bool_modifier,
            matching,
            group,
            fill,
            ..
        } => {
            let by = JoinOp::of(*op).map(|written| Combine::Operator {
                named: *op,
                written,
                bool_modifier: *bool_modifier,
            });
            let filled = *fill != pulsus_promql::FillValues::default();
            (by, lhs, rhs, matching, group.clone(), filled)
        }
        PlanExpr::SetOp {
            op,
            lhs,
            rhs,
            matching,
        } => {
            let group = pulsus_promql::Group::OneToOne;
            (Ok(Combine::Set(*op)), lhs, rhs, matching, group, false)
        }
        _ => return Err((Cause::Operator, node)),
    };
    let mut side = |expr: &'e PlanExpr| {
        let operand = Operand::of(expr);
        if combines(operand.leaf) {
            let result = combined(operand, asked, inputs, matched)?;
            return Ok(result.map(|result| Term::Result(Box::new(result))));
        }
        inputs.push(input_of(operand, asked)?);
        Ok(Ok(Term::Input(inputs.len() - 1)))
    };
    let sides = (side(lhs)?, side(rhs)?);
    if filled {
        matched.declined = Some((Cause::Fill, node));
    }
    if matching.on || !matching.labels.is_empty() || group != pulsus_promql::Group::OneToOne {
        matched.explicit = Some(MatchSpec {
            on: matching.on,
            labels: matching.labels.clone(),
            group,
        });
    }
    let made = || {
        Ok(Combined {
            by: by.map_err(|_| (Cause::Operator, node))?,
            sides: [sides.0?, sides.1?],
            steps: operand.steps?,
        })
    };
    Ok(made())
}

/// Every aggregate of the query with what [`Stage::of`] says of it, in the
/// order [`for_each_child`] meets them, a subquery's inner ones too. One
/// under an aggregate the database works out is part of that one, and is
/// not asked about.
pub fn node_verdicts(
    plan: &QueryPlan,
    params: &PlanParams,
    push: bool,
    arms: &HashMap<SelectorId, Arm>,
) -> Vec<Verdict> {
    // The switch is read HERE and nowhere else in this module or in
    // `render::grouped`.
    if !push {
        return Vec::new();
    }
    let mut out = Vec::new();
    walk(&plan.root, &Asked { plan, params, arms }, &mut out);
    out
}

/// Asks about `parent` and goes on to its children, unless the database
/// works it out: everything below it is the database's then.
fn walk(parent: &PlanExpr, asked: &Asked<'_>, out: &mut Vec<Verdict>) {
    if let Some(verdict) = Stage::of(parent, asked) {
        let pushed = verdict.is_ok();
        out.push(verdict);
        if pushed {
            return;
        }
    }
    for_each_child(parent, &mut |child| walk(child, asked, out));
}

/// Why, when the selector is not PLAIN: an enclosing subquery, the
/// `info()` family, a histogram-stats reduction, either extended-range
/// modifier, or a concrete name that also carries `__name__` matchers. An
/// `offset` or an `@` is its grid's ([`grid_of`]). Otherwise its concrete
/// name, or `None` for a selector with no concrete name — a `__name__`
/// regex or label matchers only, which the multi-name fan-out resolves (issue
/// #579 part 2). The range is the caller's to check.
fn plain_metric_name(selector: &SelectorSpec) -> Result<Option<String>, Cause> {
    let name = selector.metric_name.clone();
    let causes = [
        (selector.in_subquery, Cause::InSubquery),
        (selector.smoothed, Cause::Smoothed),
        (selector.anchored, Cause::Anchored),
        (
            name.is_some() && !selector.name_matchers.is_empty(),
            Cause::SecondName,
        ),
        (
            selector.info_family || selector.histogram_stats,
            Cause::Selector,
        ),
    ];
    match causes.into_iter().find(|(holds, _)| *holds) {
        Some((_, cause)) => Err(cause),
        None => Ok(name),
    }
}

#[cfg(test)]
mod tests {
    use super::super::shape::Candidates;
    use super::*;

    const HOUR: i64 = 3_600_000;
    const END: i64 = 1_765_000_800_000;

    fn asked_at(start_ms: i64, step_ms: i64) -> PlanParams {
        PlanParams {
            start_ms,
            end_ms: END,
            step_ms,
            experimental_functions: true,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
        }
    }

    /// What is said of each aggregate of `query`, in written order: the kind
    /// it is worked out as, or why it is read in.
    fn told(query: &str, params: PlanParams, arms: &HashMap<SelectorId, Arm>) -> Vec<String> {
        let expr = pulsus_promql::parse(query).unwrap_or_else(|error| panic!("{query}: {error}"));
        let plan =
            pulsus_promql::plan(&expr, params).unwrap_or_else(|error| panic!("{query}: {error}"));
        node_verdicts(&plan, &plan.params, true, arms)
            .into_iter()
            .map(|verdict| match verdict.map(|node| node.kind) {
                Ok(Stage::Fold(shape)) => match shape.leaf.value {
                    LeafValue::Window(_) => "range".to_string(),
                    LeafValue::LastReading => "plain".to_string(),
                },
                Ok(Stage::Join(_)) => "join".to_string(),
                Ok(Stage::Compare(_)) => "compare".to_string(),
                Err(refused) => format!("{:?}", refused.why),
            })
            .collect()
    }

    /// **T-P8b2-3**: an explain entry says every part of a pair: the fold and
    /// its clause, the numbers, the operator, `bool`, the match, each side.
    #[test]
    fn t_p8b2_3_an_explain_entry_says_every_part_of_a_pair() {
        const LAST: &str = "the last reading within 5m";
        for (query, want) in [
            ("sum(m / n)", format!("sum; /; {LAST}; {LAST}")),
            (
                "max without (i) (m > bool ignoring (a, b) group_right (c) n)",
                format!("max without (i); > bool ignoring (a, b) group_right (c); {LAST}; {LAST}"),
            ),
            (
                "count(m == bool n)",
                format!("count; == bool; {LAST}; {LAST}"),
            ),
            // Step P6b: the members kept, and how many.
            (
                "topk by (i) (2 * 5, m / n)",
                format!("topk 10 by (i); /; {LAST}; {LAST}"),
            ),
            (
                "sum(abs(m - 1) / clamp(n, 0, 1))",
                format!(
                    "sum; /; functions applied: abs; numbers applied: 1; {LAST}; functions applied: clamp_min 0, clamp_max 1; {LAST}"
                ),
            ),
            (
                "sum((abs(m) - 1) / n)",
                format!("sum; /; numbers applied: 1; functions applied: abs; {LAST}; {LAST}"),
            ),
            (
                "limitk without (i) (3.9, m / n)",
                format!("limitk 3 without (i); /; {LAST}; {LAST}"),
            ),
            // Issue #1125: a function on a side and on the result.
            (
                "sum(round(m / n, 0.1))",
                format!("sum; functions applied: round 0.1; /; {LAST}; {LAST}"),
            ),
            (
                "sum(abs(m - 1) / clamp(n, 0, 1))",
                format!(
                    "sum; /; functions applied: abs; numbers applied: 1; {LAST}; functions applied: clamp_min 0, clamp_max 1; {LAST}"
                ),
            ),
            // More than two inputs, and a set operator: an input by its place.
            (
                "sum by (job) (rate(a[5m]) or rate(b[5m]) or rate(c[5m]))",
                "sum by (job); (1 or 2) or 3; rate[5m]; rate[5m]; rate[5m]".to_string(),
            ),
            (
                "sum(rate(a[5m]) / rate(b[5m]) or irate(a[5m]) / irate(b[5m]) or avg_over_time(c[5m]) or avg_over_time(c[5m]))",
                "sum; (((1 / 2) or (3 / 4)) or 5) or 6; rate[5m]; rate[5m]; irate[5m]; irate[5m]; \
                 avg_over_time[5m]; avg_over_time[5m]"
                    .to_string(),
            ),
            (
                "sum(a - (b - c))",
                format!("sum; 1 - (2 - 3); {LAST}; {LAST}; {LAST}"),
            ),
            (
                "count(abs((a > bool b) * 2) unless c)",
                format!(
                    "count; (functions applied: abs; numbers applied: 1; 1 > bool 2) unless 3; {LAST}; {LAST}; {LAST}"
                ),
            ),
            (
                "count(rate(m[10m]) != on (i) n)",
                format!("count; != on (i); rate[10m]; {LAST}"),
            ),
            (
                "sum by (i) (m - on () group_left () (2 * n / 3) > 1)",
                format!(
                    "sum by (i); numbers applied: 1; - on () group_left (); {LAST}; numbers applied: 2; {LAST}"
                ),
            ),
        ] {
            let expr = pulsus_promql::parse(query).expect("parses");
            let plan = pulsus_promql::plan(&expr, asked_at(END - HOUR, 60_000)).expect("plans");
            let told: Vec<String> = node_verdicts(&plan, &plan.params, true, &HashMap::new())
                .into_iter()
                .map(|verdict| match verdict.map(|node| node.kind) {
                    Ok(Stage::Join(pair)) => pair.stages(),
                    _ => panic!("{query}: no pair"),
                })
                .collect();
            assert_eq!(told, [want], "{query}");
        }
    }

    /// The stage `query` is, one aggregate over selectors read raw, its first
    /// selector the `before`th after others.
    fn stage_after(before: usize, query: &str) -> Stage {
        let text = format!("{}{query}", "sum(before) or ".repeat(before));
        let expr = pulsus_promql::parse(&text).unwrap_or_else(|error| panic!("{text}: {error}"));
        let params = asked_at(END - HOUR, 60_000);
        let plan = pulsus_promql::plan(&expr, params).unwrap_or_else(|e| panic!("{text}: {e}"));
        let verdicts = node_verdicts(&plan, &plan.params, true, &HashMap::new());
        let last = verdicts.into_iter().last().expect("an aggregate");
        last.unwrap_or_else(|why| panic!("{query}: {why:?}")).kind
    }

    /// Two aggregations are one where nothing of them differs but their
    /// selectors and their places in the query.
    #[test]
    fn two_aggregations_alike_work_as_one() {
        let base = "sum by (i) (rate(m[5m]) * 2 / on (i) group_left (b) n > 1)";
        let pick = "topk by (i) (2, rate(m[5m]))";
        for (one, other, alike) in [
            (base, base, true),
            (pick, pick, true),
            ("max by (i) (m)", "max by (i) (m)", true),
            (
                base,
                "avg by (i) (rate(m[5m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (pick, "topk by (i) (3, rate(m[5m]))", false),
            (pick, "bottomk by (i) (2, rate(m[5m]))", false),
            (
                base,
                "sum without (i) (rate(m[5m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (b) (rate(m[5m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (irate(m[5m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[10m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 3 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (i) group_left (b) (n * 2) > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (i) group_left (b) n > 2)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 * on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (j) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (i) group_left (c) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (i) group_right (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m] offset 1m) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(m[5m]) * 2 / on (i) group_left (b) n @ 1700000000 > 1)",
                false,
            ),
            (
                base,
                "sum by (i) (rate(k[5m]) * 2 / on (i) group_left (b) n > 1)",
                false,
            ),
            ("sum(m > n)", "sum(m > bool n)", false),
            ("sum(m / n)", "sum(m)", false),
            ("sum(m + n + m)", "sum(m + n)", false),
            ("sum(m or n)", "sum(m and n)", false),
        ] {
            for (one, other) in [(one, other), (other, one)] {
                let told = stage_after(0, one).works_as(&stage_after(3, other));
                assert_eq!(told, alike, "{one}\n{other}");
            }
        }
        // What only a level changes: the range's scale, and the level.
        let raw = stage_after(0, pick);
        let changed = |change: &dyn Fn(&mut Leaf)| {
            let mut other = stage_after(1, pick);
            let Stage::Fold(shape) = &mut other else {
                panic!("one selector");
            };
            change(&mut shape.leaf);
            raw.works_as(&other)
        };
        assert!(changed(&|_| ()));
        assert!(!changed(&|leaf| leaf.scale = Some(0.9)));
        assert!(!changed(&|leaf| {
            leaf.arm = Arm::Level(super::super::rollup::Route {
                level: 0,
                res_ms: 60_000,
                table: "metric_samples_60s".to_string(),
                use_: pulsus_promql::RollupUse::Counter,
            });
        }));
    }

    /// The kind of each aggregate's operand under `parent`.
    fn note_operands(parent: &PlanExpr, seen: &mut std::collections::BTreeSet<String>) {
        if let PlanExpr::Aggregate { expr, .. } | PlanExpr::CountValues { expr, .. } = parent {
            let shown = format!("{:?}", Operand::of(expr).leaf);
            let end = shown.find(|letter: char| !letter.is_alphanumeric());
            seen.insert(shown[..end.unwrap_or(shown.len())].to_string());
        }
        for_each_child(parent, &mut |child| note_operands(child, seen));
    }

    /// **T-P8s-1**: each aggregate of a query has one verdict, in written
    /// order, whatever it is over: every kind of expression that can stand
    /// inside one, and one inside another, a function, an operator, a
    /// parameter or a subquery.
    #[test]
    fn t_p8s_1_every_aggregate_has_a_verdict() {
        let mut seen = std::collections::BTreeSet::new();
        for (query, want) in [
            ("sum(m)", &["plain"][..]),
            ("sum(m * 8)", &["plain"]),
            ("sum(rate(m[5m]))", &["range"]),
            ("sum(rate(m[5m]) / rate(n[5m]))", &["join"]),
            // The members kept, and an aggregation no statement computes.
            ("topk(5, m)", &["plain"]),
            ("bottomk(5, rate(m[5m]))", &["range"]),
            ("topk by (i) (2 * 5, rate(m[5m]) > 0)", &["range"]),
            ("topk(5.7, rate(m[5m]) / rate(n[5m]))", &["join"]),
            ("topk by (__name__) (5, rate(m[5m]))", &["NameGrouping"]),
            ("topk(0.9, rate(m[5m]))", &["Aggregation"]),
            ("topk(-1, rate(m[5m]))", &["Aggregation"]),
            ("topk(NaN, rate(m[5m]))", &["Aggregation"]),
            ("topk(Inf, rate(m[5m]))", &["Aggregation"]),
            ("topk(9223372036854775807, rate(m[5m]))", &["Aggregation"]),
            ("topk(9223372036854774784, rate(m[5m]))", &["range"]),
            ("topk(scalar(n), rate(m[5m]))", &["Aggregation"]),
            ("sum(topk(5, rate(m[5m])))", &["Aggregation", "range"]),
            ("limitk(5, m)", &["plain"]),
            ("limitk by (i) (5, m > 0)", &["plain"]),
            ("limitk(5, m / rate(n[5m]))", &["join"]),
            ("limitk(Inf, m)", &["Aggregation"]),
            ("topk by (__name__) (5, m)", &["plain"]),
            ("topk by (__name__) (5, m / n)", &["NameGrouping"]),
            ("topk(5, exp(m))", &["Function"]),
            ("topk(5, abs(m))", &["plain"]),
            ("limit_ratio(0.5, exp(m))", &["Aggregation"]),
            ("quantile(scalar(n), m)", &["Aggregation"]),
            (r#"count_values("v", m)"#, &["Aggregation"]),
            // Over another aggregate: the inner one has its own.
            (
                "topk(5, sum by (i) (rate(m[5m])))",
                &["Aggregation", "range"],
            ),
            ("count(count by (i) (m))", &["Aggregation", "plain"]),
            (
                r#"sum(count_values by (i) ("v", max by (i) (m)))"#,
                &["Aggregation", "Aggregation", "plain"],
            ),
            (
                "quantile(scalar(sum(n)), sum(exp(m)))",
                &["Aggregation", "Function", "plain"],
            ),
            // A range function.
            ("sum(delta(m[5m]))", &["range"]),
            ("sum(max_over_time(m[5m]))", &["range"]),
            ("sum(quantile_over_time(0.9, m[5m]))", &["range"]),
            ("sum(rate(m[5m]) / delta(n[5m]))", &["join"]),
            ("sum(mad_over_time(m[5m]))", &["RangeFunction"]),
            ("sum(quantile_over_time(2, m[5m]))", &["RangeFunction"]),
            (
                "sum(rate(m[5m]) / first_over_time(n[5m]))",
                &["RangeFunction"],
            ),
            ("sum(max_over_time(m[5m]) / n)", &["join"]),
            ("sum(n - mad_over_time(m[5m]))", &["RangeFunction"]),
            // A function.
            ("sum(exp(m))", &["Function"]),
            ("sum(exp(m) * 8)", &["Function"]),
            ("sum(ln(abs(m)))", &["Function"]),
            ("sum(hour(m))", &["Function"]),
            ("sum(timestamp(m))", &["Function"]),
            ("sum(absent(m))", &["Function"]),
            ("sum(absent_over_time(m[5m]))", &["Function"]),
            ("sum(vector(1))", &["Function"]),
            ("sum(sort(m))", &["Function"]),
            (r#"sum(sort_by_label(m, "i"))"#, &["Function"]),
            (
                r#"sum(label_replace(m, "a", "$1", "i", "(.*)"))"#,
                &["Function"],
            ),
            (r#"sum(label_join(m, "a", "-", "i"))"#, &["Function"]),
            ("sum(histogram_quantile(0.9, m))", &["Function"]),
            (
                r#"sum(histogram_quantiles(m, "q", 0.5, 0.9))"#,
                &["Function"],
            ),
            ("sum(histogram_count(m))", &["Function"]),
            ("sum(histogram_fraction(0, 1, m))", &["Function"]),
            // An operator, or what it stands between.
            ("sum(m % 2)", &["Operator"]),
            ("sum(rate(m[5m]) ^ rate(n[5m]))", &["Operator"]),
            // Two results, of either kind, and numbers on a side and on both.
            ("sum(m / n)", &["join"]),
            ("sum(rate(m[5m]) / n)", &["join"]),
            ("sum((rate(m[5m]) / rate(n[5m])) * 100)", &["join"]),
            ("count(100 * m / (n > 0) > bool 90)", &["join"]),
            ("sum(-m / n)", &["join"]),
            ("sum(m / n % 2)", &["Operator"]),
            ("sum(m % 2 / n)", &["Operator"]),
            ("sum(m ^ n)", &["Operator"]),
            ("sum(m / scalar(n))", &["Parameter"]),
            ("sum(m / (n * scalar(o)))", &["Parameter"]),
            ("sum(time() - m / n)", &["Parameter"]),
            ("sum(exp(m) / n)", &["Function"]),
            ("sum(m / exp(n))", &["Function"]),
            ("sum(exp(m / n))", &["Function"]),
            (r#"sum({job="x"} / n)"#, &["Selector"]),
            (r#"sum(m / {__name__=~"n|o"})"#, &["Selector"]),
            ("sum(m / (n offset 5m))", &["join"]),
            ("sum by (__name__) (m / n)", &["NameGrouping"]),
            // Two reasons: the leaf's first.
            ("sum by (__name__) (rate(m[5m]) % 2)", &["Operator"]),
            ("sum(m / fill(0) n)", &["Matching"]),
            ("sum(m / fill_left(0) n)", &["Matching"]),
            ("sum(m / fill_right(0) n)", &["Matching"]),
            ("sum(m atan2 n)", &["Operator"]),
            ("sum(m % fill(0) n)", &["Operator"]),
            ("sum(sum by (i) (m) / n)", &["Aggregation", "plain"]),
            ("topk(5, m / n)", &["join"]),
            ("sum(rate(m[5m] smoothed) / n)", &["Selector"]),
            ("sum(m or on (i) n)", &["Matching"]),
            ("sum(m unless ignoring (i) n)", &["Matching"]),
            ("sum(m / on() group_left sum(n))", &["Aggregation", "plain"]),
            ("sum(rate(m[5m]) + fill(0) rate(n[5m]))", &["Matching"]),
            // A number not worked out beforehand.
            ("sum(m * time())", &["Parameter"]),
            ("sum(scalar(n) * m)", &["Parameter"]),
            ("sum(m * (2 * pi()))", &["Parameter"]),
            ("sum(m * scalar(max(n)))", &["Parameter", "plain"]),
            // What it is over.
            ("sum(info(m))", &["Selector"]),
            ("sum(rate(m[10m:1m]))", &["Selector"]),
            ("sum(rate(m[5m] anchored))", &["Selector"]),
            ("histogram_count(sum(m))", &["Selector"]),
            (
                "histogram_quantile(0.9, sum by (le) (rate(m[5m])))",
                &["range"],
            ),
            ("sum by (__name__) (rate(m[5m]))", &["NameGrouping"]),
            ("sum by (__name__) (m)", &["plain"]),
            // In a subquery, of each kind of function over a range.
            ("max_over_time(sum(m)[10m:1m])", &["Selector"]),
            ("rate(sum(rate(m[5m]))[10m:1m])", &["Selector"]),
            ("quantile_over_time(0.9, sum(m)[10m:1m])", &["Selector"]),
            ("absent_over_time(sum(m / n)[10m:1m])", &["Selector"]),
            (
                "sum(max_over_time(topk(1, sum(m))[10m:1m]))",
                &["Selector", "Aggregation", "Selector"],
            ),
            // Beside each other, and none.
            ("sum(m) / sum(exp(n))", &["plain", "Function"]),
            ("m / n", &[]),
        ] {
            for params in [asked_at(END - HOUR, 60_000), asked_at(END, 0)] {
                assert_eq!(told(query, params, &HashMap::new()), want, "{query}");
            }
            let expr = pulsus_promql::parse(query).expect("parses");
            let plan = pulsus_promql::plan(&expr, asked_at(END, 0)).expect("plans");
            note_operands(&plan.root, &mut seen);
        }
        // Every kind but the six the parser puts under no aggregate: a
        // number (four of them), a string and a bare range.
        assert_eq!(
            seen.into_iter().collect::<Vec<_>>(),
            [
                "Absent",
                "AbsentOverTime",
                "Aggregate",
                "Binary",
                "CountValues",
                "DateFn",
                "HistogramAccessor",
                "HistogramFraction",
                "HistogramQuantile",
                "HistogramQuantiles",
                "Info",
                "LabelJoin",
                "LabelReplace",
                "MathFn",
                "OverTime",
                "OverTimeParam",
                "RangeFn",
                "Selector",
                "SetOp",
                "Sort",
                "SortByLabel",
                "Timestamp",
                "VectorOf",
            ]
        );
    }

    /// **T-P8s-2**: a plain metric read at a level is worked out for one
    /// point as for more (issue #989 step P8d).
    #[test]
    fn t_p8s_2_a_level_for_one_point_is_worked_out() {
        let level = Arm::Level(super::super::rollup::Route {
            level: 0,
            res_ms: 60_000,
            table: "metric_samples_60s".to_string(),
            use_: pulsus_promql::RollupUse::Last,
        });
        let at_level = HashMap::from([(0, level)]);
        let one_step = asked_at(END, 60_000);
        let two_steps = asked_at(END - 60_000, 60_000);
        for (query, params, arms, want) in [
            ("sum(m)", asked_at(END, 0), &at_level, "plain"),
            ("max(m * 8)", asked_at(END, 0), &at_level, "plain"),
            ("sum(m)", one_step, &at_level, "plain"),
            ("sum(m)", two_steps, &at_level, "plain"),
            (
                "sum(m @ end())",
                asked_at(END - HOUR, 60_000),
                &at_level,
                "plain",
            ),
            ("sum(m @ end())", asked_at(END, 0), &at_level, "plain"),
            ("sum(rate(m[5m]))", asked_at(END, 0), &at_level, "range"),
            ("sum(m)", asked_at(END, 0), &HashMap::new(), "plain"),
        ] {
            assert_eq!(told(query, params, arms), [want], "{query} {params:?}");
        }
        assert_eq!(
            told("count(count by (i) (m))", one_step, &at_level),
            ["Aggregation", "plain"]
        );
    }

    /// **T-P8a2-10**: a pair with a side that names no metric is read in, and
    /// neither of its selectors is a node's: each has its own read. Under a
    /// single function such a selector is a node's.
    #[test]
    fn t_p8a2_10_a_pair_without_a_metric_name_is_read_in() {
        let params = asked_at(END - HOUR, 60_000);
        let owned = |query: &str| {
            let expr = pulsus_promql::parse(query).expect("parses");
            let plan = pulsus_promql::plan(&expr, params).expect("plans");
            let verdicts = node_verdicts(&plan, &plan.params, true, &HashMap::new());
            let candidates = Candidates::new(verdicts);
            let selectors = 0..plan.selectors.len();
            selectors
                .map(|id| candidates.owner(id).is_some() && candidates.wanted(id).is_some())
                .collect::<Vec<bool>>()
        };
        let raw = HashMap::new();
        for nameless in [r#"{job="x"}"#, r#"{__name__=~"a.+"}"#] {
            for (lhs, rhs) in [(nameless, "m"), ("m", nameless), (nameless, nameless)] {
                let query = format!("sum(rate({lhs}[5m]) / rate({rhs}[5m]))");
                assert_eq!(told(&query, params, &raw), ["Selector"], "{query}");
                assert_eq!(owned(&query), [false, false], "{query}");
            }
            let query = format!("sum(rate({nameless}[5m]))");
            assert_eq!(told(&query, params, &raw), ["range"], "{query}");
            assert_eq!(owned(&query), [true], "{query}");
        }
    }

    /// What an aggregate over one selector says of itself in explain.
    fn stages_of(query: &str) -> String {
        let expr = pulsus_promql::parse(query).expect("parses");
        let plan = pulsus_promql::plan(&expr, asked_at(END - HOUR, 60_000)).expect("plans");
        let mut verdicts = node_verdicts(&plan, &plan.params, true, &HashMap::new());
        match verdicts.remove(0).map(|node| node.kind) {
            Ok(Stage::Fold(shape)) => shape.stages(),
            Ok(Stage::Join(_)) => panic!("{query}: a pair"),
            Ok(Stage::Compare(_)) => panic!("{query}: a comparison"),
            Err(refused) => format!("declined: {:?}", refused.why),
        }
    }

    /// **T-P8c-5 (issue #1125)**: an explain entry says what is applied to a
    /// value, the last first, a function with its numbers.
    #[test]
    fn t_p8c_5_an_explain_entry_says_the_functions_applied() {
        const LAST: &str = "the last reading within 5m";
        for (query, want) in [
            (
                "sum(clamp(m, 0, 1))",
                format!("sum; functions applied: clamp_min 0, clamp_max 1; {LAST}"),
            ),
            (
                "sum(abs(m - 1))",
                format!("sum; functions applied: abs; numbers applied: 1; {LAST}"),
            ),
            (
                "sum(abs(m) - 1)",
                format!("sum; numbers applied: 1; functions applied: abs; {LAST}"),
            ),
            (
                "max by (i) (-deg(round(rate(m[5m]) * 8 / 2, 5)))",
                "max by (i); numbers applied: 1; functions applied: deg, round 5; numbers applied: 2; rate[5m]"
                    .to_string(),
            ),
        ] {
            assert_eq!(stages_of(query), want, "{query}");
        }
    }

    /// **T-P8c-9 (issue #1125)**: each form of a function, of three inputs and
    /// more and of a set operator, with the reason it is read in for, where it
    /// is: both sides of eight inputs and of the text's limit; and for each
    /// function whose last digits ClickHouse gives otherwise, what may be done
    /// to its value in a form of today and in a new one.
    #[test]
    fn t_p8c_9_each_form_has_its_verdict() {
        let (range, plain, join) = ("range", "plain", "join");
        let (function, operator) = ("Function", "Operator");
        let (long, turns) = ("StatementTooLarge", "RangeFunction");
        let mut rows: Vec<(String, &str)> = Vec::new();
        let mut add = |query: &str, want| rows.push((query.to_string(), want));
        // Each function, over a plain metric, a rate, a pair; several in a
        // row, among numbers, and under a pick.
        for call in [
            "abs({})",
            "ceil({})",
            "floor({})",
            "sqrt({})",
            "sgn({})",
            "deg({})",
            "rad({})",
            "round({})",
            "round({}, 0.1)",
            "round({}, 2 * 5)",
            "clamp_min({}, 0)",
            "clamp_max({}, -2.5)",
            "clamp({}, 0, 1)",
            "clamp({}, 1, 1)",
            "abs(ceil({} * 0.5)) - 1",
        ] {
            for (operand, want) in [("m", plain), ("rate(m[5m])", range), ("m / n", join)] {
                let value = call.replace("{}", operand);
                for aggregate in ["sum({})", "topk(3, {})", "quantile by (i) (0.5, {})"] {
                    add(&aggregate.replace("{}", &value), want);
                }
            }
        }
        // The functions ClickHouse gives other last digits for, and bounds
        // that are not known beforehand or cannot be written.
        for call in [
            "exp(m)",
            "ln(m)",
            "log2(m)",
            "log10(m)",
            "sin(m)",
            "cos(m)",
            "tan(m)",
            "asin(m)",
            "acos(m)",
            "atan(m)",
            "sinh(m)",
            "cosh(m)",
            "tanh(m)",
            "asinh(m)",
            "acosh(m)",
            "atanh(m)",
            "clamp_max(m, pi())",
            "clamp_max(m, scalar(n))",
            "clamp_max(m, time())",
            "clamp_max(m, Inf)",
            "clamp_min(m, NaN)",
            "clamp_min(m, -0.0)",
            "clamp(m, 1, 0)",
            "round(m, NaN)",
            "round(m, time())",
        ] {
            add(&format!("sum({call})"), function);
        }
        // Three inputs and more, and the set operators.
        for (operand, want) in [
            ("m + n + o", join),
            ("m - (n - o)", join),
            ("m > n > bool o", join),
            ("m or n", join),
            ("m and n", join),
            ("m unless n", join),
            ("m or m", join),
            ("(m or n) + o", join),
            ("m unless (n or o)", join),
            ("(m + n) * 2 - abs(o)", join),
            ("m or on (i) n", "Matching"),
            ("m and ignoring (i) n", "Matching"),
            ("m + on (i) n + o", "Matching"),
            ("m + o * on (i) group_left n", "Matching"),
            ("m or n + fill(0) o", "Matching"),
            ("m + n % o", operator),
            ("m + n ^ 2", operator),
            ("m + n + o ^ 2", operator),
            ("m or vector(0)", function),
            ("m or sum(n)", "Aggregation"),
            ("m + n * scalar(o)", "Parameter"),
            (r#"m or {job="x"}"#, "Selector"),
            (r#"m + n + {__name__=~"o|p"}"#, "Selector"),
        ] {
            add(&format!("sum({operand})"), want);
            add(&format!("avg by (i) ({operand})"), want);
        }
        for query in [
            "topk(3, m or n)",
            "bottomk(3, m + n + o)",
            "limitk(3, m and n)",
        ] {
            add(query, operator);
        }
        add("sum by (__name__) (m or n)", "NameGrouping");
        add("sum by (__name__) (abs(m))", plain);
        // Eight inputs and nine, of one metric too.
        for name in ["m", "m{}"] {
            for by in [" + ", " or "] {
                let of = |count: usize| -> String {
                    let inputs: Vec<String> = (0..count)
                        .map(|at| name.replace("{}", &at.to_string()))
                        .collect();
                    format!("sum({})", inputs.join(by))
                };
                add(&of(8), join);
                add(&of(9), operator);
            }
        }
        // The text's limit: the longest let through, and one step more, on a
        // value, on a pair's result, on an input, and spread over nested ones.
        let nested = |call: &str, times: usize, inside: &str| -> String {
            (0..times).fold(inside.to_string(), |inner, _| call.replace("{}", &inner))
        };
        for (call, most) in [
            ("sgn({})", 5),
            ("clamp_min({}, 1)", 8),
            ("clamp({}, 0, 1)", 4),
        ] {
            for (operand, want) in [("m", plain), ("rate(m[5m])", range)] {
                add(&format!("sum({})", nested(call, most, operand)), want);
                add(&format!("sum({})", nested(call, most + 1, operand)), long);
            }
            add(&format!("sum({} / n)", nested(call, most, "m")), join);
            add(&format!("sum({} / n)", nested(call, most + 1, "m")), long);
        }
        add("sum(sgn(sgn(sgn(sgn(m / n)))))", join);
        add("sum(sgn(sgn(sgn(sgn(sgn(sgn(m / n)))))))", long);
        add(
            "sum(sgn(sgn(sgn(sgn(sgn(sgn(m * on (i) group_left n)))))))",
            long,
        );
        add("sum(sgn(sgn(m * on (i) group_left n)))", join);
        add("sum((((((m > 1) or n) > 1) or n) > 1) or n)", join);
        add(
            "sum((((((((m > 1) or n) > 1) or n) > 1) or n) > 1) or n)",
            join,
        );
        add(
            "sum((((((((((m > 1) or n) > 1) or n) > 1) or n) > 1) or n) > 1) or n)",
            long,
        );
        add("sum(sgn(sgn(sgn(sgn(sgn(m + n)) + sgn(o)) or n)))", join);
        add(
            "sum(sgn(sgn(sgn(sgn(sgn(sgn(m + n)) + sgn(o)) or n))))",
            long,
        );
        // A chain of numbers is as long as the query has it, unless a function
        // stands among them.
        for (operand, want) in [("m", plain), ("(m / n)", join)] {
            let numbers = nested("({} + 1234.5)", 100, operand);
            let compared = nested("({} > 1)", 8, &numbers);
            add(&format!("sum({compared})"), want);
            add(&format!("sum(abs({compared}))"), long);
        }
        // What may be done to a value whose last digits differ, and to one
        // whose do not.
        for (value, close) in [
            ("avg_over_time(m[5m])", true),
            ("stddev_over_time(m[5m])", true),
            ("stdvar_over_time(m[5m])", true),
            ("delta(m[5m])", true),
            ("deriv(m[5m])", true),
            ("predict_linear(m[5m], 60)", true),
            ("max_over_time(m[5m])", false),
            ("rate(m[5m])", false),
        ] {
            let decided = |want| if close { turns } else { want };
            let mut of = |query: &str, want| add(&query.replace("F", value), want);
            // Added, scaled, bounded, or chosen by another's presence.
            of("sum(F * 2 + 1)", range);
            of("sum(-abs(deg(rad(F))))", range);
            of("sum(clamp(clamp_min(clamp_max(F, 9), 1), 0, 5))", range);
            of("sum(F / n)", join);
            of("sum(F + n + o)", join);
            of("sum(F or n)", join);
            of("sum(n unless F)", join);
            of("sum((F and n) * 2)", join);
            of("quantile(0.5, abs(F))", range);
            of("limitk(3, abs(F))", range);
            // Compared: today's forms, and a new one.
            of("sum(F > 1)", range);
            of("sum(F > bool 1)", range);
            of("sum(F == n)", join);
            of("sum((F - n) > 0)", join);
            of("sum(abs(F) > 1)", decided(range));
            of("sum(abs(F > 1))", decided(range));
            of("sum(abs(F) > bool 1)", decided(range));
            of("sum((F == n) or o)", decided(join));
            of("sum((F > 1) or n)", decided(join));
            of("sum(F + n + o > 1)", decided(join));
            of("sum(n > (F or o))", decided(join));
            of("sum(abs(F) == bool n)", decided(join));
            // Ranked.
            of("topk(3, F)", range);
            of("bottomk(3, F / n)", join);
            of("topk(3, abs(F))", decided(range));
            of("bottomk(3, abs(F / n))", decided(join));
            // A whole unit.
            for function in ["floor", "ceil", "round", "sgn", "sqrt"] {
                of(&format!("sum({function}(F))"), decided(range));
                of(&format!("sum({function}(F * 2 - 1))"), decided(range));
                of(&format!("sum({function}(n - F))"), decided(join));
                of(&format!("sum({function}(n or F))"), decided(join));
            }
            // Where the value is not what is compared.
            of("sum((n > 1) or F)", join);
            of("sum(floor(n) + F)", join);
        }
        let mut failures = Vec::new();
        for (query, want) in &rows {
            let got = told(query, asked_at(END - HOUR, 60_000), &HashMap::new());
            // An operand with an aggregate of its own has a verdict of its own.
            if got.first().map(String::as_str) != Some(*want) {
                let shown: String = query.chars().take(120).collect();
                failures.push(format!("{shown}: {got:?}, want {want}"));
            }
        }
        assert!(
            failures.is_empty(),
            "T-P8c-9: {} of {}:\n{}",
            failures.len(),
            rows.len(),
            failures.join("\n")
        );
    }

    /// **T-P8s-3**: a node is found by its place in the query, accepted or
    /// declined, and only the accepted ones are kept for the read.
    #[test]
    fn t_p8s_3_a_verdict_is_found_by_its_place() {
        let params = asked_at(END - HOUR, 60_000);
        let expr =
            pulsus_promql::parse(r#"count_values("v", m) + topk(5, sum(m))"#).expect("parses");
        let plan = pulsus_promql::plan(&expr, params).expect("plans");
        let mut candidates =
            Candidates::new(node_verdicts(&plan, &plan.params, true, &HashMap::new()));
        assert_eq!(
            candidates.refusal(23),
            Some(NodeDecline::Aggregation),
            "topk"
        );
        assert_eq!(candidates.refusal(31), None, "sum");
        assert_eq!(candidates.refusal(0), None, "count_values has no place");
        let places: Vec<usize> = candidates.nodes().map(|node| node.self_pos).collect();
        assert_eq!(places, [31]);
        candidates.keep_accepted();
        assert_eq!(candidates.declined().count(), 0);
        assert_eq!(candidates.nodes().count(), 1);
    }
}
