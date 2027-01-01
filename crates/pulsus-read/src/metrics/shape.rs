//! Issue #989 step 4.1: stage P. What one selector is read as, chosen once
//! from its source, its push candidate and its arm (design part 1 §4.3).

use std::collections::HashMap;
use std::sync::Arc;

use pulsus_promql::{PromqlError, QueryPlan, SelectorId};

use super::exec::{Fallback, NodeLeaf, PushSide, SideSpec};
use super::grouped::{
    Arm, BuiltLeaves, COUNTS, Grid, JoinShape, Leaf, LeafShape, OnHistogram, OnMet, OverGroup,
    RangePush, ScalarSteps,
};
use super::labels::MetricGroups;
use super::pair_table::{PairTable, SideRule};
use super::promql_compare::{Argument, ArgumentSeries, CompareShape, CompareTable, refusal};
use super::render::names::TableName;
use super::render::stages::PairSql;
use super::render::{Statement, Then};
use super::series::{ByIndex, SelectorSeries, Taken};
use super::series_table::{NodeSeries, Numbered, SeriesTable, Wanted};
use super::stage::{NodeDecline, PushShape, Refused, Stage, Verdict};

/// The candidate nodes (design part 1 §4.3): `node_verdicts`' output,
/// wrapped once, before stage S. It owns the vector the verdicts are built
/// in, and answers every ownership question stage S and stage P ask.
pub(super) struct Candidates {
    verdicts: Vec<Verdict>,
}

impl Candidates {
    pub(super) fn new(verdicts: Vec<Verdict>) -> Self {
        Candidates { verdicts }
    }

    /// The accepted node that reads `id`: the last in verdict order.
    pub(super) fn owner(&self, id: SelectorId) -> Option<&PushShape> {
        self.nodes()
            .rev()
            .find(|node| node.selector_ids().any(|s| s == id))
    }

    /// What the series of `id` are numbered for, where a node reads it.
    pub(super) fn wanted(&self, id: SelectorId) -> Option<Wanted<'_>> {
        wanted_by(&self.owner(id)?.kind, id)
    }

    /// The accepted nodes, in verdict (written) order.
    pub(super) fn nodes(&self) -> impl DoubleEndedIterator<Item = &PushShape> + Clone {
        self.verdicts
            .iter()
            .filter_map(|verdict| verdict.as_ref().ok())
    }

    /// The accepted nodes over several selectors, in the same order.
    pub(super) fn joins(&self) -> impl Iterator<Item = &PushShape> {
        self.nodes()
            .filter(|node| !matches!(node.kind, Stage::Fold(_)))
    }

    /// What the query of `plan` is refused with: a comparison that is
    /// declined, for nothing else works one out.
    pub(super) fn refused_query(&self, plan: &QueryPlan) -> Option<PromqlError> {
        self.refused().find_map(|refused| refusal(plan, refused))
    }

    /// Why each declined node is not offered, in verdict order.
    pub(super) fn declined(&self) -> impl Iterator<Item = NodeDecline> {
        self.refused().map(|refused| refused.why)
    }

    /// Why the node at `self_pos` is declined, if it is.
    pub(super) fn refusal(&self, self_pos: usize) -> Option<NodeDecline> {
        self.refused()
            .find(|refused| refused.self_pos == Some(self_pos))
            .map(|refused| refused.why)
    }

    fn refused(&self) -> impl Iterator<Item = &Refused> {
        self.verdicts
            .iter()
            .filter_map(|verdict| verdict.as_ref().err())
    }

    /// The declined entries dropped, and the room they took, so only accepted
    /// nodes are held through the read loop.
    pub(super) fn keep_accepted(&mut self) {
        let asked = self.verdicts.len();
        self.verdicts.retain(Result::is_ok);
        if self.verdicts.len() < asked {
            self.verdicts.shrink_to_fit();
        }
    }
}

/// What the series of `id`, a selector of `stage`, are numbered for; `None`
/// where it reads no such selector.
fn wanted_by(stage: &Stage, id: SelectorId) -> Option<Wanted<'_>> {
    let at = || stage.inputs().iter().position(|leaf| leaf.selector == id);
    match stage {
        Stage::Fold(shape) => at().map(|_| Wanted::Group(shape)),
        Stage::Join(join) => at().map(|at| Wanted::Side(SideRule::of(join)(at))),
        Stage::Compare(compare) => compare
            .arguments
            .iter()
            .find_map(|argument| match argument {
                Argument::Leaf(leaf, _) => {
                    (leaf.selector == id).then(|| Wanted::Side(SideRule::whole()))
                }
                Argument::Results(stage, _) => wanted_by(stage, id),
            }),
    }
}

/// Issue #989 step 9b-4: the candidate at `self_pos` in the plan: what a
/// staged node, or a kept one, names its candidate by.
pub(super) fn node_at<'c>(
    mut nodes: impl Iterator<Item = &'c PushShape>,
    self_pos: usize,
) -> Option<&'c PushShape> {
    nodes.find(|node| node.self_pos == self_pos)
}

/// One node to stage (design part 1 §4: `nodes: Vec<NodePlan>`): its place
/// in the plan, and what it reads, for stage P and for P9's raw push alike
/// (issue #989 step 9b-3).
pub(super) struct NodePlan<'n> {
    pub self_pos: usize,
    pub node: FoldNode<'n>,
}

/// What a node works out.
#[derive(Clone, Copy)]
pub(super) enum FoldShape<'n> {
    One(&'n LeafShape),
    Pair(&'n JoinShape),
    Compare(&'n CompareShape),
}

impl<'n> FoldShape<'n> {
    pub(super) fn of(stage: &'n Stage) -> Self {
        match stage {
            Stage::Fold(shape) => FoldShape::One(shape),
            Stage::Join(join) => FoldShape::Pair(join),
            Stage::Compare(compare) => FoldShape::Compare(compare),
        }
    }

    pub(super) fn grid(self) -> Grid {
        match self {
            FoldShape::One(shape) => shape.leaf.grid,
            FoldShape::Pair(join) => join.grid(),
            FoldShape::Compare(compare) => compare.grid(),
        }
    }

    /// The aggregation of its groups, and the numbers applied to a member of
    /// one: a pair's are applied where its result is made. `None` for a
    /// comparison, which has no groups.
    pub(super) fn fold(self) -> Option<(OverGroup, &'n ScalarSteps)> {
        match self {
            FoldShape::One(shape) => Some((shape.op, &shape.leaf.steps)),
            FoldShape::Pair(join) => Some((join.op, &ScalarSteps::NONE)),
            FoldShape::Compare(_) => None,
        }
    }

    /// The output's delayed name drop: a range function's or its numbers', a
    /// pair's `bool` (part 4, plan section 5.3).
    pub(super) fn drops_name(self) -> bool {
        match self {
            FoldShape::One(shape) => shape.leaf.drops_name(),
            FoldShape::Pair(join) => join.drops_name(),
            // Its answer has no metric's name.
            FoldShape::Compare(_) => false,
        }
    }

    /// What each of its selectors works out, in written order.
    pub(super) fn specs(self) -> Vec<SideSpec> {
        match self {
            FoldShape::One(shape) => vec![spec_of(&shape.leaf)],
            FoldShape::Pair(join) => join.inputs.iter().map(spec_of).collect(),
            FoldShape::Compare(compare) => {
                let inputs = compare.arguments.iter().flat_map(Argument::inputs);
                inputs.map(spec_of).collect()
            }
        }
    }

    /// What a native histogram does to it; to a comparison, one in its first
    /// argument.
    pub(super) fn on_histogram(self) -> OnHistogram {
        match self {
            FoldShape::One(shape) => shape.on_histogram(),
            FoldShape::Pair(_) => OnHistogram::ReadIn,
            FoldShape::Compare(compare) => compare.arguments[0].on_histogram(),
        }
    }

    /// How many members of a group it keeps, where it does.
    pub(super) fn members(self) -> Option<f64> {
        self.fold()?.0.pick().map(|pick| pick.keep as f64)
    }

    /// What each count of native histograms its rows tell does.
    pub(super) fn met(self) -> [OnMet; COUNTS] {
        match self {
            FoldShape::One(_) | FoldShape::Pair(_) => {
                [self.on_histogram().on_met(), OnMet::Nothing]
            }
            FoldShape::Compare(compare) => {
                compare
                    .arguments
                    .each_ref()
                    .map(|argument| match argument.on_histogram() {
                        OnHistogram::Refused => OnMet::Refused(argument.of_histograms().into()),
                        other => other.on_met(),
                    })
            }
        }
    }

    /// What it is refused with where its statement is too long: `None` for an
    /// aggregate, whose selectors are read in then.
    pub(super) fn too_long(self) -> Option<PromqlError> {
        match self {
            FoldShape::One(_) | FoldShape::Pair(_) => None,
            FoldShape::Compare(_) => Some(super::promql_compare::too_long()),
        }
    }

    /// The comparison it is, if it is one.
    pub(super) fn compared(self) -> Option<&'n CompareShape> {
        match self {
            FoldShape::One(_) | FoldShape::Pair(_) => None,
            FoldShape::Compare(compare) => Some(compare),
        }
    }

    /// What it is refused with for its `series`: `None` for an aggregate,
    /// whose selectors are read in then.
    pub(super) fn refused_over(self, series: &NodeSeries) -> Option<PromqlError> {
        match series {
            NodeSeries::One(_) | NodeSeries::Pair(_) => None,
            NodeSeries::Compare(table) => self.compared()?.refused_over(table),
        }
    }

    /// The stages its explain entry begins with.
    pub(super) fn stages(self) -> String {
        match self {
            FoldShape::One(shape) => shape.stages(),
            FoldShape::Pair(join) => join.stages(),
            FoldShape::Compare(compare) => compare.stages(),
        }
    }

    /// How its statement combines two results, `None` for an aggregate over
    /// one selector.
    pub(super) fn pair(self, series: &NodeSeries) -> Option<PairSql<'n>> {
        let (FoldShape::Pair(join), NodeSeries::Pair(pair)) = (self, series) else {
            return None;
        };
        Some(PairSql {
            inputs: join.inputs.iter().map(|input| &input.steps).collect(),
            result: &join.result,
            one_is_left: join.copied().map(|_| join.many_at() == 1),
            checked: pair.checked,
            adds: pair.adds(),
            apart: pair.apart(),
            leads_apart: pair.leads_apart(),
        })
    }
}

/// What a leaf reads, the numbers applied to it apart: two sides of one read
/// can have different ones.
fn spec_of(leaf: &Leaf) -> SideSpec {
    SideSpec {
        value: leaf.value,
        range_ms: leaf.range_ms,
        scale: leaf.scale,
        grid: leaf.grid,
    }
}

/// A node: its series, wherever they were found, and where each of
/// its selectors is read.
pub(super) struct FoldNode<'n> {
    pub shape: FoldShape<'n>,
    pub series: Arc<NodeSeries>,
    /// How many series its selectors have, in a match or not.
    pub found: usize,
    /// Its selectors in written order, each with its leaf.
    pub sides: Vec<(SelectorId, NodeLeaf)>,
}

/// What a node reads, or an aggregation that is an argument of it.
pub(super) struct NodeReads<'f, 'n> {
    pub shape: FoldShape<'n>,
    pub series: &'f NodeSeries,
    /// The node's sides, and the place of its own first among them.
    sides: &'f [(SelectorId, NodeLeaf)],
    from: usize,
    argument: Option<usize>,
}

/// One read of a selector: the table of its series, its place among the node's
/// inputs, and where it is read.
pub(super) struct LeafRead<'f> {
    pub table: TableName,
    pub input: usize,
    pub leaf: &'f NodeLeaf,
}

/// One read of a node: a selector's, or the aggregation an argument is, whose
/// results are of the series of the table named.
pub(super) enum NodeRead<'f, 'n> {
    Leaf(LeafRead<'f>),
    Results(TableName, NodeReads<'f, 'n>),
}

impl<'f, 'n> NodeReads<'f, 'n> {
    /// Each of its statement's reads. Two inputs read alike are one.
    pub(super) fn each(&self) -> impl Iterator<Item = NodeRead<'f, 'n>> {
        (0..self.series.leaves()).map(|leaf| self.read(leaf))
    }

    /// Those of a selector.
    pub(super) fn leaves(&self) -> impl Iterator<Item = LeafRead<'f>> {
        self.each().filter_map(|read| match read {
            NodeRead::Leaf(leaf) => Some(leaf),
            NodeRead::Results(..) => None,
        })
    }

    fn read(&self, leaf: usize) -> NodeRead<'f, 'n> {
        let given = self.series.read_by(leaf);
        let (input, results) = match (self.shape, self.series) {
            (FoldShape::Compare(compare), NodeSeries::Compare(table)) => {
                let before = compare.arguments[..given].iter();
                let input = before.map(|argument| argument.inputs().len()).sum();
                let results = compare.arguments[given].results();
                (input, results.zip(table.results(leaf)))
            }
            _ => (given, None),
        };
        let input = self.from + input;
        if let Some((stage, series)) = results {
            let reads = NodeReads {
                shape: FoldShape::of(stage),
                series,
                sides: self.sides,
                from: input,
                argument: Some(leaf),
            };
            return NodeRead::Results(TableName::of_side(leaf), reads);
        }
        let table = match self.argument {
            Some(argument) => TableName::of_argument(argument, leaf),
            None => TableName::of_side(leaf),
        };
        NodeRead::Leaf(LeafRead {
            table,
            input,
            leaf: &self.sides[input].1,
        })
    }
}

/// The series `stage` works on, of its inputs' `series` in written order:
/// matched, grouped or compared. `alike` tells whether two inputs, by their
/// places from `from`, are read alike.
fn series_of(
    stage: &Stage,
    mut series: Vec<Numbered>,
    from: usize,
    alike: &dyn Fn(usize, usize) -> bool,
) -> NodeSeries {
    match stage {
        Stage::Fold(_) => match series.pop() {
            Some(Numbered::Group(table)) => NodeSeries::One(table),
            _ => unreachable!("an aggregate's series are grouped"),
        },
        Stage::Join(join) => {
            let (mut leaf_of, mut reads) = (Vec::with_capacity(series.len()), 0);
            for at in 0..series.len() {
                let same = (0..at).find(|before| alike(from + before, from + at));
                leaf_of.push(same.map_or(reads, |before| leaf_of[before]));
                reads += usize::from(same.is_none());
            }
            let sides = series.into_iter().map(Numbered::into_side).collect();
            NodeSeries::Pair(PairTable::of(join, sides, &leaf_of))
        }
        Stage::Compare(compare) => {
            let inputs = compare.arguments[0].inputs().len();
            // Two selectors' series are compared one by one, and can differ.
            let one_read = compare.one_read(|first, second| {
                let results = compare.arguments[0].results().is_some();
                alike(from + first, from + second) && (!results || series[first] == series[second])
            });
            let second = series.split_off(inputs);
            let of_argument = |argument: &Argument, mut series: Vec<Numbered>, from| match argument
            {
                Argument::Leaf(..) => {
                    let side = series.pop().expect("a selector's series");
                    ArgumentSeries::Selector(side.into_side())
                }
                Argument::Results(stage, _) => {
                    ArgumentSeries::Results(series_of(stage, series, from, alike))
                }
            };
            let sides = [
                of_argument(&compare.arguments[0], series, from),
                of_argument(&compare.arguments[1], second, from + inputs),
            ];
            NodeSeries::Compare(Box::new(CompareTable::of(sides, one_read)))
        }
    }
}

impl<'n> FoldNode<'n> {
    /// What its statement reads.
    pub(super) fn reads(&self) -> NodeReads<'_, 'n> {
        NodeReads {
            shape: self.shape,
            series: &self.series,
            sides: &self.sides,
            from: 0,
            argument: None,
        }
    }

    /// The window the native histograms of `leaf`'s series are counted over,
    /// for the statement's own condition and the request's alike: the one its
    /// selector is read raw over, which can begin before a level's.
    pub(super) fn window(leaf: &NodeLeaf) -> (i64, i64) {
        leaf.raw_window()
    }
}

impl<'n> NodePlan<'n> {
    /// An aggregate over `selector` alone, read as `leaf`.
    pub(super) fn one(
        node: &'n PushShape,
        selector: SelectorId,
        table: SeriesTable,
        leaf: NodeLeaf,
    ) -> Self {
        let shape = FoldShape::of(&node.kind);
        let found = table.len();
        let series = Arc::new(NodeSeries::One(table));
        Self::fold(node, shape, series, found, vec![(selector, leaf)])
    }

    /// A node over several selectors, its `sides` in written order: the one
    /// place their series are matched, and the one that says whether one read
    /// gives two of them.
    pub(super) fn several(node: &'n PushShape, sides: Vec<PushSide>) -> Self {
        let shape = FoldShape::of(&node.kind);
        let specs = shape.specs();
        let found = sides.iter().map(|side| side.series.len()).sum();
        let mut leaves = Vec::with_capacity(sides.len());
        // Collected, they would keep the room of `sides`.
        let mut series = Vec::with_capacity(sides.len());
        for side in sides {
            leaves.push((side.selector, side.leaf));
            series.push(side.series);
        }
        let alike = |first: usize, second: usize| {
            specs[first] == specs[second] && leaves[first].1.reads_as(&leaves[second].1)
        };
        let series = Arc::new(series_of(&node.kind, series, 0, &alike));
        Self::fold(node, shape, series, found, leaves)
    }

    /// Issue #989 step P9: a node read again, its series the numbers they
    /// had.
    pub(super) fn again(
        node: &PushShape,
        shape: FoldShape<'n>,
        series: Arc<NodeSeries>,
        sides: Vec<(SelectorId, NodeLeaf)>,
    ) -> Self {
        let found = series.len();
        Self::fold(node, shape, series, found, sides)
    }

    fn fold(
        node: &PushShape,
        shape: FoldShape<'n>,
        series: Arc<NodeSeries>,
        found: usize,
        sides: Vec<(SelectorId, NodeLeaf)>,
    ) -> Self {
        NodePlan {
            self_pos: node.self_pos,
            node: FoldNode {
                shape,
                series,
                found,
                sides,
            },
        }
    }
}

/// Issues #549 and #579, #989 step 9b-4: a pushed node as staged: its
/// statement, and what reads the rows. It borrows nothing: it names its
/// candidate by `self_pos`, and `MetricsEngine::run_pushes` takes from that
/// candidate what only it holds.
pub(super) struct StagedNode {
    /// Its place in the plan, its candidate's.
    pub self_pos: usize,
    pub sql: NodeStatement,
    pub reading: Reading,
}

/// Issue #989 step 9b-6: a staged node's one statement, which holds what its
/// rows may decide. A listed node with no series has none, and holds the set
/// itself: kept, it is a node read at a level or raw like any other.
pub(super) enum NodeStatement {
    One(Statement),
    NoSeries(Then),
}

impl NodeStatement {
    /// A node's statement, if it has one, and its set: the one place a
    /// node's set is recorded.
    pub(super) fn of(sql: Option<Statement>, then: Then) -> Self {
        match sql {
            Some(sql) => NodeStatement::One(sql.deciding(then)),
            None => NodeStatement::NoSeries(then),
        }
    }

    /// What the node's rows may decide, and the statement to be sent.
    pub(super) fn into_parts(self) -> (Then, Option<Statement>) {
        match self {
            NodeStatement::One(sql) => (sql.then(), Some(sql)),
            NodeStatement::NoSeries(then) => (then, None),
        }
    }
}

impl StagedNode {
    /// Issue #989 step 6.4a: its own statement. Its fallbacks are written,
    /// and checked, when they are sent (steps 7 and 9b-2).
    pub(super) fn statement(&self) -> Option<&Statement> {
        match &self.sql {
            NodeStatement::One(sql) => Some(sql),
            NodeStatement::NoSeries(_) => None,
        }
    }
}

/// Issue #989 step 9b-5: the nodes staged for the phase about to be sent,
/// in the order they were staged. A type of its own because the compiled
/// query holds the only one: what is explained, checked, sent, or keeps the
/// listed reads apart cannot be another list.
pub(super) struct StagedNodes(Vec<StagedNode>);

impl StagedNodes {
    /// None staged: a query just compiled.
    pub(super) const fn none() -> Self {
        StagedNodes(Vec::new())
    }

    /// A round's nodes, once its last is staged.
    pub(super) fn hold(&mut self, staged: Vec<StagedNode>) {
        self.0 = staged;
    }

    pub(super) fn iter(&self) -> std::slice::Iter<'_, StagedNode> {
        self.0.iter()
    }

    /// Whether nothing is staged: a node with no statement is a staged one.
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The nodes, to be sent; none are left.
    pub(super) fn take(&mut self) -> Vec<StagedNode> {
        std::mem::take(&mut self.0)
    }
}

/// What a staged node's rows are read by: each group's points, and today's
/// fetch for each selector of the node, sent only on F6 or F12.
pub(super) struct Reading {
    pub push: RangePush,
    pub fallbacks: Vec<(SelectorId, Fallback)>,
    /// P3-cut: its levels that tell their built point.
    pub built: Option<BuiltLeaves>,
}

/// What one selector is read as (design part 1 §4.3's table).
pub(super) enum Shape<'s, 'n> {
    /// An excluded name, or a name-less selector with no groups.
    Empty,
    /// No name and no `__name__` matcher, not pushed: one labelled read.
    IndexRead(ByIndex),
    /// The same under a pushed node.
    IndexFold {
        node: &'n PushShape,
        by_index: ByIndex,
    },
    /// The label cache's groups, read in one statement.
    FanOut(MetricGroups),
    /// The label cache's groups under a pushed node.
    GroupsFold {
        node: &'n PushShape,
        wanted: Wanted<'n>,
        groups: MetricGroups,
    },
    /// A concrete name, read as listed or through its lookup.
    Plain { series: SelectorSeries<'s> },
    /// A concrete name read at a rollup level.
    Routed {
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
    },
    /// A concrete name under a pushed node, read at the level of `route`, or
    /// raw.
    Leaf {
        node: &'n PushShape,
        wanted: Wanted<'n>,
        route: Option<&'n super::rollup::Route>,
        series: SelectorSeries<'s>,
    },
}

impl<'n> Shape<'_, 'n> {
    /// The selector read at a level, alone or as a node's side, and the
    /// level.
    pub(super) fn route(&self) -> Option<(SelectorId, &'n super::rollup::Route)> {
        match self {
            Shape::Routed { series, route, .. }
            | Shape::Leaf {
                series,
                route: Some(route),
                ..
            } => Some((series.id(), *route)),
            _ => None,
        }
    }
}

/// The only place a selector's shape is decided, from its source, its push
/// candidate and its arm, in the order the read always tested them. Pure:
/// no I/O and no explain. It looks up only what the source needs: an
/// excluded name nothing, a name-less source its owner, a concrete name its
/// owner and then its arm.
pub(super) fn choose<'s, 'n>(
    taken: Taken<'s>,
    id: SelectorId,
    candidates: &'n Candidates,
    arms: &'n HashMap<SelectorId, Arm>,
) -> Shape<'s, 'n> {
    let owned = || Some((candidates.owner(id)?, candidates.wanted(id)?));
    match taken {
        Taken::Excluded => Shape::Empty,
        Taken::ByIndex(by_index) => match owned() {
            Some((node, _)) => Shape::IndexFold { node, by_index },
            None => Shape::IndexRead(by_index),
        },
        Taken::Groups(groups) | Taken::LookedUp(groups) if groups.names_len() == 0 => Shape::Empty,
        Taken::Groups(groups) | Taken::LookedUp(groups) => match owned() {
            Some((node, wanted)) => Shape::GroupsFold {
                node,
                wanted,
                groups,
            },
            None => Shape::FanOut(groups),
        },
        Taken::Concrete { series } => {
            let route = match arms.get(&id) {
                Some(Arm::Level(route)) => Some(route),
                _ => None,
            };
            match (owned(), route) {
                // Issue #579 part 4: whatever its arm, it is read inside the
                // node's statement.
                (Some((node, wanted)), route) => Shape::Leaf {
                    node,
                    wanted,
                    route,
                    series,
                },
                (None, Some(route)) => Shape::Routed { route, series },
                (None, None) => Shape::Plain { series },
            }
        }
    }
}

/// Tests only: a [`Shape`]'s variant, without its fields.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeKind {
    Empty,
    IndexRead,
    IndexFold,
    FanOut,
    GroupsFold,
    Plain,
    Routed,
    LevelLeaf,
    RawLeaf,
}

#[cfg(test)]
impl Shape<'_, '_> {
    pub(super) fn kind(&self) -> ShapeKind {
        match self {
            Shape::Empty => ShapeKind::Empty,
            Shape::IndexRead(_) => ShapeKind::IndexRead,
            Shape::IndexFold { .. } => ShapeKind::IndexFold,
            Shape::FanOut(_) => ShapeKind::FanOut,
            Shape::GroupsFold { .. } => ShapeKind::GroupsFold,
            Shape::Plain { .. } => ShapeKind::Plain,
            Shape::Routed { .. } => ShapeKind::Routed,
            Shape::Leaf { route: Some(_), .. } => ShapeKind::LevelLeaf,
            Shape::Leaf { route: None, .. } => ShapeKind::RawLeaf,
        }
    }
}

/// Tests only: one selector's shape, whether its naming was a lookup, and
/// the heap allocations `choose` made for it.
#[cfg(test)]
#[derive(Debug, PartialEq)]
pub(super) struct ChoiceCount {
    pub kind: ShapeKind,
    pub lookup: bool,
    pub allocations: u64,
}

/// Tests only: each selector's shape for one request, without rendering.
#[cfg(test)]
impl super::exec::MetricsEngine {
    /// `expr` over `params`: compiled, stage S, then each selector taken and
    /// its shape chosen, in selector order.
    pub(super) async fn shapes_for(
        &self,
        tenant: &pulsus_model::Tenant,
        expr: &pulsus_promql::parser::Expr,
        params: &super::exec::MetricQueryParams,
    ) -> Result<Vec<ShapeKind>, crate::ReadError> {
        Ok(self
            .shape_allocations_for(tenant, expr, params)
            .await?
            .into_iter()
            .map(|c| c.kind)
            .collect())
    }

    /// [`Self::shapes_for`], with each selector's naming form and the heap
    /// allocations its `choose` call made (P4b, T-P4b-5).
    pub(super) async fn shape_allocations_for(
        &self,
        tenant: &pulsus_model::Tenant,
        expr: &pulsus_promql::parser::Expr,
        params: &super::exec::MetricQueryParams,
    ) -> Result<Vec<ChoiceCount>, crate::ReadError> {
        use super::matcher::DataWindow;
        use super::promql_recent::tests::alloc_meter;
        let whole = self.compile_whole(expr, params);
        let front = self.compile_front(
            tenant,
            expr,
            &whole,
            params,
            super::compiled::MemoryMode::Off,
        );
        let compiled = self.compile(params, front.tenant, front.planned?);
        let (plan, route) = (&compiled.plan, &compiled.route);
        let candidates = Candidates::new(super::stage::node_verdicts(
            plan,
            &plan.params,
            self.push,
            &route.arms,
        ));
        let window_of = |sel: &pulsus_promql::SelectorSpec| {
            let (lo, hi) = super::exec::routed_window(route, sel, &plan.params);
            DataWindow {
                start_ms: lo,
                end_ms: hi,
            }
        };
        let mut series = self.first_answers(&compiled, &window_of).await;
        self.split(&compiled, &mut series, &candidates, &window_of, None)
            .await?;
        let mut candidates = candidates;
        candidates.keep_accepted();
        let mut out = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            let taken = self.take_series(&compiled, &mut series, id, sel, window_of(sel))?;
            let lookup = matches!(
                &taken,
                Taken::Concrete { series, .. } if matches!(series.naming_ref(), super::series::NamingRef::Lookup)
            );
            alloc_meter::watch();
            let shape = choose(taken, id, &candidates, &route.arms);
            let allocations = alloc_meter::count();
            alloc_meter::stop();
            out.push(ChoiceCount {
                kind: shape.kind(),
                lookup,
                allocations,
            });
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::super::series::tests::{block, count, find, metrics_product};

    /// **T4-5**: one candidate list and one plan per node. exec.rs builds no
    /// `RangeStage` or `NodeShape`, clones no node and sorts no sides; the
    /// read loop tests no node kind and keeps no owner map; a pair's side is
    /// built in one place.
    /// `split` keeps no set of its own, and only `Candidates` reads the
    /// verdicts.
    #[test]
    fn each_node_has_one_plan() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let mut failures = Vec::new();
        let exec = file("exec.rs");
        for token in [
            "struct RangeStage",
            "enum NodeShape",
            "NodeShape::",
            "RangeStage {",
            "node.clone()",
            "sort_by_key(|s| s.selector",
        ] {
            if count(exec, token) != 0 {
                failures.push(format!("exec.rs: `{token}` {}", count(exec, token)));
            }
        }
        let start =
            find(exec, 0, |l| l.starts_with("async fn read_selectors(")).expect("read_selectors");
        let body = block(exec, start);
        for token in ["Stage::", "owners"] {
            if count(body, token) != 0 {
                failures.push(format!("read_selectors: `{token}` {}", count(body, token)));
            }
        }
        // `PushSide {` as a construction: not the struct or impl line, and
        // not a return type.
        let built: Vec<usize> = (0..exec.len())
            .filter(|&i| {
                let line = exec[i].trim();
                line.contains("PushSide {")
                    && !line.contains("-> PushSide {")
                    && !line.starts_with("struct PushSide")
                    && !line.starts_with("pub(super) struct PushSide")
                    && !line.starts_with("impl PushSide")
            })
            .collect();
        let inside = |name: &str, at: usize| {
            find(exec, 0, |l| l.contains(name))
                .is_some_and(|f| at > f && at < f + block(exec, f).len())
        };
        if built.len() != 1 || !inside("fn leaf(", built[0]) {
            failures.push(format!(
                "exec.rs: `PushSide {{` built at lines {built:?}, want once, in `leaf`"
            ));
        }
        // Issue #989 step P8b: a node's drop of names is its shape's, read once
        // where it is staged.
        let staged = "drop_name: node.shape.drops_name(),";
        if count(exec, staged) != 1 {
            failures.push(format!(
                "exec.rs: `{staged}` {}, want 1",
                count(exec, staged)
            ));
        }
        let series = file("series.rs");
        for token in ["HashSet<SelectorId>", "Stage::"] {
            if count(series, token) != 0 {
                failures.push(format!("series.rs: `{token}` {}", count(series, token)));
            }
        }
        // shape.rs reads the verdicts only inside `Candidates`; comments
        // are not reads.
        let shape: Vec<String> = file("shape.rs")
            .iter()
            .filter(|l| !l.trim().starts_with("//"))
            .cloned()
            .collect();
        let shape = &shape;
        let owned: usize = ["pub(super) struct Candidates {", "impl Candidates {"]
            .iter()
            .filter_map(|anchor| find(shape, 0, |l| l.starts_with(anchor)))
            .map(|at| count(block(shape, at), "verdicts"))
            .sum();
        if owned == 0 || count(shape, "verdicts") != owned {
            failures.push(format!(
                "shape.rs: `verdicts` {} times, {owned} of them in `Candidates`",
                count(shape, "verdicts")
            ));
        }
        assert!(failures.is_empty(), "T4-5:\n{}", failures.join("\n"));
    }

    /// **T-P8s-5**: the aggregates that are read in take no room through the
    /// read, however many are beside one that is worked out.
    #[test]
    fn t_p8s_5_a_refused_aggregate_takes_no_room_in_the_read() {
        for (query, kept) in [
            (
                "sum(m) + sum(m or on (i) n) + sum(exp(m)) + sum(m * time())",
                1,
            ),
            ("sum(m or on (i) n)", 0),
        ] {
            let params = pulsus_promql::PlanParams {
                start_ms: 0,
                end_ms: 3_600_000,
                step_ms: 60_000,
                experimental_functions: false,
                lookback_ms: 300_000,
            };
            let expr = pulsus_promql::parse(query).expect("parses");
            let plan = pulsus_promql::plan(&expr, params).expect("plans");
            let mut candidates = super::Candidates::new(super::super::stage::node_verdicts(
                &plan,
                &plan.params,
                true,
                &std::collections::HashMap::new(),
            ));
            candidates.keep_accepted();
            assert_eq!(candidates.verdicts.len(), kept, "{query}");
            assert_eq!(candidates.verdicts.capacity(), kept, "{query}");
        }
    }

    /// **T4-6**: the candidates answer ownership: a join's two sides are
    /// owned by its one node, and their series matched; two range nodes each
    /// own their selector, its series grouped, and so does a plain metric.
    #[test]
    fn the_candidates_answer_ownership() {
        use super::super::exec::MetricQueryParams;
        use super::super::grouped::Arm;
        use super::super::series_table::Wanted;
        use super::super::stage::node_verdicts;
        use super::Candidates;
        let params = MetricQueryParams {
            // Fixture D's hour (explain_only_stub_tests' `T`).
            start_ms: 1_765_000_000_000 - 3_600_000,
            end_ms: 1_765_000_000_000,
            step_ms: 60_000,
            peer_view: None,
        };
        let candidates_of = |query: &str| {
            let plan = pulsus_promql::plan(
                &pulsus_promql::parse(query).expect("parses"),
                params.plan_params(true, 300_000),
            )
            .expect("plans");
            let arms: std::collections::HashMap<_, _> =
                plan.selectors.iter().map(|s| (s.id, Arm::Raw)).collect();
            Candidates::new(node_verdicts(&plan, &plan.params, true, &arms))
        };
        let candidates = candidates_of("sum(rate(m[5m]) / on(job) rate(n[5m]))");
        let lhs = candidates.owner(0).expect("the join owns its left side");
        assert!(
            candidates.owner(1).is_some_and(|n| std::ptr::eq(n, lhs)),
            "one node"
        );
        assert_eq!(candidates.nodes().count(), 1);
        for id in [0, 1] {
            assert!(matches!(candidates.wanted(id), Some(Wanted::Side(_))));
        }
        let candidates = candidates_of("sum(rate(m[5m])) + sum(rate(n[5m]))");
        assert_eq!(candidates.nodes().count(), 2);
        let owned: Vec<Vec<usize>> = candidates
            .nodes()
            .map(|n| n.selector_ids().collect())
            .collect();
        assert_eq!(owned, vec![vec![0], vec![1]]);
        assert!(candidates.owner(0).is_some_and(|n| n.selector() == 0));
        assert!(candidates.owner(1).is_some_and(|n| n.selector() == 1));
        for id in [0, 1] {
            assert!(matches!(candidates.wanted(id), Some(Wanted::Group(_))));
        }
        let candidates = candidates_of("sum(m)");
        assert!(candidates.owner(0).is_some());
        assert!(matches!(candidates.wanted(0), Some(Wanted::Group(_))));
        // A plain metric beside a range function is a side as any other.
        let candidates = candidates_of("sum(m / on(job) (2 * rate(n[5m])))");
        for id in [0, 1] {
            assert!(matches!(candidates.wanted(id), Some(Wanted::Side(_))));
        }
    }

    /// **T4-2**: the read loop decides no selector's shape itself: it calls
    /// `shape::choose` once, and `choose` is the one place the owner, the
    /// arm and the grouped instant decision are read. The index push, the
    /// level side and its member form read the shape they are given.
    #[test]
    fn the_shape_is_chosen_in_one_place() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let mut failures = Vec::new();
        let exec = file("exec.rs");
        let start =
            find(exec, 0, |l| l.starts_with("async fn read_selectors(")).expect("read_selectors");
        let at = find(exec, start, |l| {
            l.starts_with("for (selector_id, sel) in plan.selectors.iter().enumerate() {")
        })
        .expect("the read loop");
        let body = block(exec, at);
        for (token, want) in [
            ("owners.get(", 0),
            ("arms.get(", 0),
            (".get(&selector_id)", 0),
            ("Stage::", 0),
            ("Arm::Level", 0),
            ("grouped::decide(", 0),
            ("members_of", 0),
            ("level_owned", 0),
            ("names_len() == 0", 0),
            (".cloned()", 0),
            ("shape::choose(", 1),
        ] {
            if count(body, token) != want {
                failures.push(format!(
                    "the read loop: `{token}` {}, want {want}",
                    count(body, token)
                ));
            }
        }
        for owner in ["fn stage_node(", "fn level_leaf("] {
            let lines = find(exec, 0, |l| l.contains(owner)).map_or(&[][..], |at| block(exec, at));
            if lines.is_empty() {
                failures.push(format!("exec.rs: no `{owner}`"));
            }
            for token in ["Stage::", "owner.map("] {
                if count(lines, token) != 0 {
                    failures.push(format!("`{owner}`: `{token}` {}", count(lines, token)));
                }
            }
        }
        let shape = file("shape.rs");
        if count(shape, "fn choose") != 1 {
            failures.push(format!(
                "shape.rs: {} `fn choose`",
                count(shape, "fn choose")
            ));
        }
        assert!(failures.is_empty(), "T4-2:\n{}", failures.join("\n"));
    }
}
