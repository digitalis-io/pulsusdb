//! Issue #989 step 4.1: stage P. What one selector is read as, chosen once
//! from its source, its push candidate and its arm (design part 1 §4.3).

use std::collections::HashMap;

use pulsus_promql::SelectorId;

use super::exec::{
    Fallback, IndexMembers, KeptRead, MemMembers, OwnRead, PushSide, RoutedRead, SideSpec,
};
use super::grouped::{
    Arm, Grid, GroupedPush, GroupedShape, JoinShape, NodeDecline, PushKind, PushShape, RangePush,
    RangeShape, members_of, members_of_groups,
};
use super::labels::MetricGroups;
use super::render::{Statement, Then};
use super::series::{ByIndex, Naming, NamingRef, SelectorSeries, Taken};

/// The candidate nodes (design part 1 §4.3): `node_verdicts`' output,
/// wrapped once, before stage S. It owns the vector the verdicts are built
/// in, and answers every ownership question stage S and stage P ask.
pub(super) struct Candidates {
    verdicts: Vec<(usize, Result<PushShape, NodeDecline>)>,
}

impl Candidates {
    pub(super) fn new(verdicts: Vec<(usize, Result<PushShape, NodeDecline>)>) -> Self {
        Candidates { verdicts }
    }

    /// The accepted node that reads `id`: the last in verdict order.
    pub(super) fn owner(&self, id: SelectorId) -> Option<&PushShape> {
        self.nodes()
            .rev()
            .find(|node| node.selector_ids().any(|s| s == id))
    }

    /// Whether `id` is a side of an accepted range or join node and reads
    /// raw: such a miss keeps its lookup inside the node's statement.
    pub(super) fn owns_raw_side(&self, id: SelectorId, arms: &HashMap<SelectorId, Arm>) -> bool {
        matches!(arms.get(&id), Some(Arm::Raw))
            && self.nodes().any(|node| {
                matches!(node.kind, PushKind::Range(_) | PushKind::Join(_))
                    && node.selector_ids().any(|s| s == id)
            })
    }

    /// The accepted nodes, in verdict (written) order.
    pub(super) fn nodes(&self) -> impl DoubleEndedIterator<Item = &PushShape> + Clone {
        self.verdicts.iter().filter_map(|(_, v)| v.as_ref().ok())
    }

    /// The accepted joins, in the same order.
    pub(super) fn joins(&self) -> impl Iterator<Item = (&PushShape, &JoinShape)> {
        self.nodes().filter_map(|node| match &node.kind {
            PushKind::Join(shape) => Some((node, &**shape)),
            _ => None,
        })
    }

    /// Why each declined node is not offered, in verdict order.
    pub(super) fn declined(&self) -> impl Iterator<Item = impl std::fmt::Debug> {
        self.verdicts.iter().filter_map(|(_, v)| v.as_ref().err())
    }

    /// The declined entries dropped, so only accepted nodes are held through
    /// the read loop.
    pub(super) fn keep_accepted(&mut self) {
        self.verdicts.retain(|(_, v)| v.is_ok());
        // With no accepted node left, the allocation is released, as the
        // base released the verdicts it consumed.
        if self.verdicts.is_empty() {
            self.verdicts = Vec::new();
        }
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
/// in the plan, and the form `choose` gave it with what that form reads.
/// Each form is made by one of its constructors, for stage P and for P9's
/// raw push alike (issue #989 step 9b-3).
pub(super) struct NodePlan<'n> {
    pub self_pos: usize,
    pub form: NodeForm<'n>,
}

/// What a staged node reads, chosen once and never tested again.
#[allow(clippy::large_enum_variant)]
pub(super) enum NodeForm<'n> {
    /// A grouped instant over a list, read raw over `window`; `own` is its
    /// selector's read when it is declined.
    Listed {
        push: GroupedPush,
        own: OwnRead,
        window: (i64, i64),
    },
    /// P4b: a grouped instant over a list, read at a level; `read` is its
    /// selector's routed read.
    LevelInstant {
        push: GroupedPush,
        read: Box<RoutedRead>,
    },
    /// Issue #904 part 6 and P4a2: a grouped instant that reads statement R.
    MemInstant {
        shape: &'n GroupedShape,
        members: MemMembers,
        window: (i64, i64),
    },
    /// Issue #904 part 6: a range node that reads statement R.
    MemRange {
        shape: &'n RangeShape,
        members: IndexMembers,
        window: (i64, i64),
    },
    /// A range node over a raw side.
    RawRange {
        shape: &'n RangeShape,
        side: PushSide,
    },
    /// A range node over a level side, or a join.
    Sided { form: SidedForm<'n>, sides: Sides },
}

/// The node [`NodeForm::Sided`] stages, whose statement `render::node`
/// writes.
#[derive(Clone, Copy)]
pub(super) enum SidedForm<'n> {
    /// A range node over a level side, with its `increase` scale.
    LevelRange(&'n RangeShape, Option<f64>),
    /// A join node.
    Join(&'n JoinShape),
}

/// A node's sides, inline: a range node has one, a join two, lhs first.
// Inline on purpose: a node's sides are moved, never stored in bulk, and a
// box would add an allocation per node.
#[allow(clippy::large_enum_variant)]
pub(super) enum Sides {
    One(PushSide),
    Two([PushSide; 2]),
}

impl Sides {
    pub(super) fn as_slice(&self) -> &[PushSide] {
        match self {
            Sides::One(side) => std::slice::from_ref(side),
            Sides::Two(sides) => sides,
        }
    }

    /// P3b: the sides in order, to give each its table form.
    pub(super) fn as_mut_slice(&mut self) -> &mut [PushSide] {
        match self {
            Sides::One(side) => std::slice::from_mut(side),
            Sides::Two(sides) => sides,
        }
    }
}

/// The sides in order, their count exact, so a list collected from them
/// is allocated at its length.
impl IntoIterator for Sides {
    type Item = PushSide;
    type IntoIter = std::iter::Chain<std::iter::Once<PushSide>, std::option::IntoIter<PushSide>>;

    fn into_iter(self) -> Self::IntoIter {
        let (first, second) = match self {
            Sides::One(side) => (side, None),
            Sides::Two([lhs, rhs]) => (lhs, Some(rhs)),
        };
        std::iter::once(first).chain(second)
    }
}

impl<'n> NodePlan<'n> {
    pub(super) fn listed(
        node: &PushShape,
        push: GroupedPush,
        own: OwnRead,
        window: (i64, i64),
    ) -> Self {
        Self::at(node, NodeForm::Listed { push, own, window })
    }

    pub(super) fn level_instant(
        node: &PushShape,
        push: GroupedPush,
        read: Box<RoutedRead>,
    ) -> Self {
        Self::at(node, NodeForm::LevelInstant { push, read })
    }

    pub(super) fn mem_instant(
        node: &PushShape,
        shape: &'n GroupedShape,
        members: MemMembers,
        window: (i64, i64),
    ) -> Self {
        let form = NodeForm::MemInstant {
            shape,
            members,
            window,
        };
        Self::at(node, form)
    }

    pub(super) fn mem_range(
        node: &PushShape,
        shape: &'n RangeShape,
        members: IndexMembers,
        window: (i64, i64),
    ) -> Self {
        let form = NodeForm::MemRange {
            shape,
            members,
            window,
        };
        Self::at(node, form)
    }

    pub(super) fn raw_range(node: &PushShape, shape: &'n RangeShape, side: PushSide) -> Self {
        Self::at(node, NodeForm::RawRange { shape, side })
    }

    pub(super) fn level_range(
        node: &PushShape,
        shape: &'n RangeShape,
        scale: Option<f64>,
        side: PushSide,
    ) -> Self {
        let form = SidedForm::LevelRange(shape, scale);
        let sides = Sides::One(side);
        Self::at(node, NodeForm::Sided { form, sides })
    }

    /// Its sides in `JoinShape::sides`' order, the one place a side is put
    /// in its operand's position: `side` gives the side of the selector it
    /// is asked for, staged first or again (P9).
    pub(super) fn join(
        node: &PushShape,
        shape: &'n JoinShape,
        mut side: impl FnMut(SelectorId) -> PushSide,
    ) -> Self {
        let form = SidedForm::Join(shape);
        let sides = Sides::Two(shape.sides().map(|s| side(s.selector)));
        Self::at(node, NodeForm::Sided { form, sides })
    }

    fn at(node: &PushShape, form: NodeForm<'n>) -> Self {
        NodePlan {
            self_pos: node.self_pos,
            form,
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
    pub kind: StagedKind,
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

/// What a staged node's rows are read by, by the rows' kind.
pub(super) enum StagedKind {
    /// Shape B, its runs. P4b: over a level-routed selector, its routed
    /// read, which its level answer is kept or read again by.
    Instant {
        push: GroupedPush,
        level: Option<Box<RoutedRead>>,
        /// P5a: read raw, its selector's unsent read, sent only when its
        /// rows decline it (`exec::folded`); `None` when they never do.
        own: Option<Box<Fallback>>,
    },
    /// Issue #904 part 6: a shape-B node whose statement reads statement R,
    /// so always has one: its members' count row, then its runs.
    Mem {
        shape: GroupedShape,
        cap: Option<u64>,
        /// P4a2: the statement's window, which the listed per-series read
        /// covers when the push follows (`then`'s Follow) and the sentinel
        /// shows one member a group.
        window: (i64, i64),
        /// P5a: as `Instant`'s.
        own: Option<Box<Fallback>>,
    },
    /// Shapes A and C, a row a group and step, and today's fetch for each
    /// selector of the node, sent only on F6.
    Range {
        push: RangePush,
        fallbacks: Vec<(SelectorId, Fallback)>,
        /// The output's delayed name drop: `true` over a range function,
        /// shape C's `bool` (part 4, plan section 5.3).
        drop_name: bool,
        /// Addendum r6: with a `Level` side, how each `Raw` side is read
        /// again raw.
        again: Vec<(SelectorId, KeptRead)>,
        /// P3-cut: with a `Level` side on a range grid, the least window
        /// start of those sides; `None` otherwise.
        level_lo: Option<i64>,
    },
}

/// What `range_node` reads a range node's rows by, and the output's delayed
/// name drop.
pub(super) fn range_push(shape: &RangeShape) -> (RangePush, bool) {
    (super::grouped::decide_range(shape), true)
}

impl<'n> SidedForm<'n> {
    /// The node's evaluation grid.
    pub(super) fn grid(&self) -> Grid {
        match self {
            SidedForm::LevelRange(r, _) => r.grid,
            SidedForm::Join(join) => join.grid(),
        }
    }

    /// Each side's range function, range, scale and name, in side order.
    pub(super) fn specs(&self) -> Vec<SideSpec<'n>> {
        match *self {
            SidedForm::LevelRange(r, scale) => vec![range_spec(r, scale)],
            SidedForm::Join(j) => j.sides().into_iter().map(join_spec).collect(),
        }
    }

    /// What `range_node` reads the rows by, and the output's delayed name
    /// drop.
    pub(super) fn push(&self) -> (RangePush, bool) {
        match self {
            SidedForm::LevelRange(r, _) => range_push(r),
            SidedForm::Join(join) => (
                RangePush {
                    op: join.op,
                    func: join.lhs.func,
                    selector: join.lhs.selector,
                    metric_name: Some(join.lhs.metric_name.clone()),
                    grouping: join.grouping.clone(),
                    grid: join.grid(),
                    range_ms: join.lhs.range_ms,
                },
                join.bool_modifier,
            ),
        }
    }
}

/// A join side's spec: the push's sides and the verdict's (issue #989
/// step P2) read it here.
pub(super) fn join_spec(side: &super::grouped::JoinSide) -> SideSpec<'_> {
    SideSpec {
        func: side.func,
        range_ms: side.range_ms,
        scale: side.scale,
        metric_name: &side.metric_name,
        grid: side.grid,
    }
}

/// A range node's one side spec.
fn range_spec(shape: &RangeShape, scale: Option<f64>) -> SideSpec<'_> {
    SideSpec {
        func: shape.func,
        range_ms: shape.range_ms,
        scale,
        metric_name: shape.metric_name.as_deref().unwrap_or(""),
        grid: shape.grid,
    }
}

/// What one selector is read as (design part 1 §4.3's table).
pub(super) enum Shape<'s, 'n> {
    /// An excluded name, or a name-less selector with no groups.
    Empty,
    /// No name and no `__name__` matcher, not pushed: one labelled read.
    IndexRead(ByIndex),
    /// No name and no `__name__` matcher under a pushed instant or range
    /// node: statement R inside the node's statement.
    IndexPush {
        node: &'n PushShape,
        kind: PushedKind<'n>,
        by_index: ByIndex,
    },
    /// The label cache's groups, read in one statement.
    FanOut(MetricGroups),
    /// The label cache's groups under a pushed grouped instant read.
    GroupsInstant {
        node: &'n PushShape,
        push: GroupedPush,
        groups: MetricGroups,
    },
    /// The label cache's groups under a pushed range node.
    GroupsRange {
        node: &'n PushShape,
        shape: &'n RangeShape,
        groups: MetricGroups,
    },
    /// A concrete name, read as listed or through its lookup.
    Plain { series: SelectorSeries<'s> },
    /// A concrete name read at a rollup level.
    Routed {
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
    },
    /// P4b: a concrete name read at a rollup level under a pushed grouped
    /// instant read, its members the cache's list, on a grid that reads its
    /// built point.
    LevelInstant {
        node: &'n PushShape,
        push: GroupedPush,
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
    },
    /// A concrete name, the level side of a pushed range node.
    LevelRange {
        node: &'n PushShape,
        shape: &'n RangeShape,
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
    },
    /// A concrete name, a level side of a pushed join.
    LevelJoinSide {
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
    },
    /// A concrete name under a pushed grouped instant read, over its list or,
    /// P4a2, its lookup.
    RawInstant {
        node: &'n PushShape,
        shape: &'n GroupedShape,
        name: &'n str,
        instant: RawInstant,
    },
    /// A concrete name, the raw side of a pushed range node.
    RawRange {
        node: &'n PushShape,
        shape: &'n RangeShape,
        series: SelectorSeries<'s>,
    },
    /// A concrete name, a raw side of a pushed join.
    RawJoinSide { series: SelectorSeries<'s> },
}

impl<'n> Shape<'_, 'n> {
    /// The selector read at a level, alone or as a node's side, and the
    /// level.
    pub(super) fn route(&self) -> Option<(SelectorId, &'n super::rollup::Route)> {
        match self {
            Shape::Routed { series, route, .. }
            | Shape::LevelInstant { series, route, .. }
            | Shape::LevelRange { series, route, .. }
            | Shape::LevelJoinSide { series, route, .. } => Some((series.id(), *route)),
            _ => None,
        }
    }
}

/// The kind of node an index push renders.
pub(super) enum PushedKind<'n> {
    Instant(&'n GroupedShape),
    Range(&'n RangeShape),
}

/// A selector's shape. Issue #989 step 9b-1: a staging decline is
/// recorded by the one fit (`fit_node`), not here.
pub(super) struct Choice<'s, 'n> {
    pub shape: Shape<'s, 'n>,
}

/// The only place a selector's shape is decided, from its source, its push
/// candidate and its arm, in the order the read always tested them. Pure:
/// no I/O and no explain. It looks up only what the source needs: an
/// excluded name nothing, a name-less source its owner, a concrete name its
/// owner and then its arm.
pub(super) fn choose<'s, 'n>(
    taken: Taken<'s, 'n>,
    id: SelectorId,
    candidates: &'n Candidates,
    arms: &'n HashMap<SelectorId, Arm>,
) -> Choice<'s, 'n> {
    let chosen = |shape| Choice { shape };
    match taken {
        Taken::Excluded => chosen(Shape::Empty),
        Taken::ByIndex(by_index) => {
            // Issue #904 parts 5 and 6: a pushed instant or range node reads
            // statement R inside its own statement.
            let kind = candidates.owner(id).and_then(|node| match &node.kind {
                PushKind::Instant(shape) => Some((node, PushedKind::Instant(shape))),
                PushKind::Range(shape) => Some((node, PushedKind::Range(shape))),
                PushKind::Join(_) => None,
            });
            chosen(match kind {
                Some((node, kind)) => Shape::IndexPush {
                    node,
                    kind,
                    by_index,
                },
                None => Shape::IndexRead(by_index),
            })
        }
        Taken::Groups(groups) if groups.names_len() == 0 => chosen(Shape::Empty),
        Taken::Groups(groups) => match candidates.owner(id).map(|node| (node, &node.kind)) {
            Some((node, PushKind::Instant(shape))) => {
                let push = instant_push(shape, members_of_groups(groups.groups()));
                chosen(Shape::GroupsInstant { node, push, groups })
            }
            Some((node, PushKind::Range(shape))) => chosen(Shape::GroupsRange {
                node,
                shape,
                groups,
            }),
            Some((_, PushKind::Join(_))) | None => chosen(Shape::FanOut(groups)),
        },
        Taken::Concrete { series, name } => {
            let node = candidates.owner(id).map(|node| (node, &node.kind));
            let level = match arms.get(&id) {
                Some(Arm::Level(route)) => Some(route),
                _ => None,
            };
            // P4b: the naming, read once; a grouped instant read's push over
            // the cache's list, made once: on the raw arm, or on a level arm on
            // a grid that reads its built point (`reads_built_point`, the one
            // owner).
            let listed_push = match (node, series.naming_ref()) {
                (Some((_, PushKind::Instant(shape))), NamingRef::Listed(list))
                    if level.is_some() && super::exec::reads_built_point(shape.grid) =>
                {
                    Some(listed_push(shape, list, name))
                }
                _ => None,
            };
            match (node, level) {
                // Issue #579 part 4: a range or join node's side whose arm
                // is a level reads the level inside the node's statement.
                (Some((node, PushKind::Range(shape))), Some(route)) => chosen(Shape::LevelRange {
                    node,
                    shape,
                    route,
                    series,
                }),
                (Some((_, PushKind::Join(_))), Some(route)) => {
                    chosen(Shape::LevelJoinSide { route, series })
                }
                // P4b: a listed selector routed to a level, under a grouped
                // instant read on a grid that reads its built point.
                (Some((node, PushKind::Instant(_))), Some(route)) if listed_push.is_some() => {
                    let push = listed_push.expect("a listed push");
                    chosen(Shape::LevelInstant {
                        node,
                        push,
                        route,
                        series,
                    })
                }
                // Issue #18 part B: any other routed selector is read by its
                // routed read.
                (_, Some(route)) => chosen(Shape::Routed { route, series }),
                // Issue #989 step P4a: the members are the naming's list, a
                // split lookup's list included.
                // P4a2: a lookup reads its members inside the statement.
                (Some((node, PushKind::Instant(shape))), None) => chosen(Shape::RawInstant {
                    node,
                    shape,
                    name,
                    instant: raw_instant(shape, series.into_naming(), name),
                }),
                (Some((node, PushKind::Range(shape))), None) => chosen(Shape::RawRange {
                    node,
                    shape,
                    series,
                }),
                (Some((_, PushKind::Join(_))), None) => chosen(Shape::RawJoinSide { series }),
                (None, None) => chosen(Shape::Plain { series }),
            }
        }
    }
}

/// A raw grouped instant push's form (issue #989 steps P4a, P4a2 and P9):
/// a listed naming the listed push over its members, a lookup statement R
/// by that lookup inside the statement. The one choice and preparation;
/// stage P's raw arm and P9's raw push call it, and
/// `MetricsEngine::raw_instant_node` makes either's plan.
pub(super) enum RawInstant {
    /// The push, and the naming its selector's own read takes.
    Listed(GroupedPush, Naming),
    Lookup(String),
}

pub(super) fn raw_instant(shape: &GroupedShape, naming: Naming, name: &str) -> RawInstant {
    match naming {
        Naming::Lookup(ids) => RawInstant::Lookup(ids),
        Naming::Listed(list) => {
            RawInstant::Listed(listed_push(shape, &list, name), Naming::Listed(list))
        }
    }
}

/// Issues #989 P4a and P9: a listed grouped instant push from its list's
/// members, the one preparation stage P and P9's raw push both read.
pub(super) fn listed_push(
    shape: &GroupedShape,
    list: &[(pulsus_model::Fingerprint, pulsus_model::LabelSet)],
    name: &str,
) -> GroupedPush {
    instant_push(shape, members_of(list, name))
}

/// Issues #549 and #579: a grouped instant read over `members`, or why it
/// is declined.
fn instant_push(shape: &GroupedShape, members: Vec<super::grouped::Member>) -> GroupedPush {
    super::grouped::decide(shape, &members, shape.grid)
}

/// Tests only: a [`Shape`]'s variant, without its fields.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeKind {
    Empty,
    IndexRead,
    IndexPush,
    LookupPush,
    FanOut,
    GroupsInstant,
    GroupsRange,
    Plain,
    Routed,
    LevelInstant,
    LevelRange,
    LevelJoinSide,
    Instant,
    RawRange,
    RawJoinSide,
}

#[cfg(test)]
impl Shape<'_, '_> {
    pub(super) fn kind(&self) -> ShapeKind {
        match self {
            Shape::Empty => ShapeKind::Empty,
            Shape::IndexRead(_) => ShapeKind::IndexRead,
            Shape::IndexPush { .. } => ShapeKind::IndexPush,
            Shape::FanOut(_) => ShapeKind::FanOut,
            Shape::GroupsInstant { .. } => ShapeKind::GroupsInstant,
            Shape::GroupsRange { .. } => ShapeKind::GroupsRange,
            Shape::Plain { .. } => ShapeKind::Plain,
            Shape::Routed { .. } => ShapeKind::Routed,
            Shape::LevelInstant { .. } => ShapeKind::LevelInstant,
            Shape::LevelRange { .. } => ShapeKind::LevelRange,
            Shape::LevelJoinSide { .. } => ShapeKind::LevelJoinSide,
            Shape::RawInstant { instant, .. } => match instant {
                RawInstant::Listed(..) => ShapeKind::Instant,
                RawInstant::Lookup(_) => ShapeKind::LookupPush,
            },
            Shape::RawRange { .. } => ShapeKind::RawRange,
            Shape::RawJoinSide { .. } => ShapeKind::RawJoinSide,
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
        let candidates = Candidates::new(super::grouped::node_verdicts(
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
        let mut series = self.first_answers(tenant, plan, &window_of).await;
        self.split(&compiled, &mut series, &candidates, &window_of, None)
            .await?;
        let mut candidates = candidates;
        candidates.keep_accepted();
        let mut out = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            let taken = self.take_series(&compiled, &mut series, id, sel, window_of(sel))?;
            let lookup = matches!(
                &taken,
                Taken::Concrete { series, .. } if matches!(series.naming_ref(), NamingRef::Lookup)
            );
            alloc_meter::watch();
            let Choice { shape } = choose(taken, id, &candidates, &route.arms);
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
    /// read loop tests no node kind and keeps no owner map; a side is built
    /// in two places only, and a concrete raw side's ID statement in one.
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
        for token in ["PushKind::", "owners"] {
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
        if built.len() != 2
            || !built.iter().any(|&i| inside("fn raw_side(", i))
            || !built.iter().any(|&i| inside("fn level_side(", i))
        {
            failures.push(format!("exec.rs: `PushSide {{` built at lines {built:?}, want once in `raw_side` and once in `level_side`"));
        }
        let raw_ids = find(exec, 0, |l| l.contains("fn concrete_raw_side("))
            .map_or(0, |at| count(block(exec, at), "id_statement("));
        if raw_ids != 1 {
            failures.push(format!(
                "`concrete_raw_side`: `id_statement(` {raw_ids}, want 1"
            ));
        }
        for arm in ["Shape::RawRange {", "Shape::RawJoinSide {"] {
            let times = find(exec, start, |l| l.starts_with(arm))
                .map_or(0, |at| count(block(exec, at), "id_statement("));
            if times != 0 {
                failures.push(format!("`{arm}`: `id_statement(` {times}, want 0"));
            }
        }
        // Review r1, finding 2: the name drop of a node with sides is its
        // form's, read once where it is staged, never set there.
        let staged = "let (push, drop_name) = self.form.push();";
        if count(exec, staged) != 1 || count(exec, "drop_name: true") != 0 {
            failures.push(format!(
                "exec.rs: `{staged}` {}, `drop_name: true` {}, want 1 and 0",
                count(exec, staged),
                count(exec, "drop_name: true")
            ));
        }
        let series = file("series.rs");
        for token in ["HashSet<SelectorId>", "PushKind::"] {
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

    /// **T4-6**: the candidates answer ownership: a join's two sides are
    /// owned by its one node; two range nodes each own their selector; every
    /// side on a raw arm is a raw side.
    #[test]
    fn the_candidates_answer_ownership() {
        use super::super::exec::MetricQueryParams;
        use super::super::grouped::{Arm, node_verdicts};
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
            let candidates = Candidates::new(node_verdicts(&plan, &plan.params, true, &arms));
            (candidates, arms)
        };
        let (candidates, arms) = candidates_of("sum(rate(m[5m]) / on(job) rate(n[5m]))");
        let lhs = candidates.owner(0).expect("the join owns its left side");
        assert!(
            candidates.owner(1).is_some_and(|n| std::ptr::eq(n, lhs)),
            "one node"
        );
        assert_eq!(candidates.nodes().count(), 1);
        assert!(candidates.owns_raw_side(0, &arms) && candidates.owns_raw_side(1, &arms));
        let (candidates, arms) = candidates_of("sum(rate(m[5m])) + sum(rate(n[5m]))");
        assert_eq!(candidates.nodes().count(), 2);
        let owned: Vec<Vec<usize>> = candidates
            .nodes()
            .map(|n| n.selector_ids().collect())
            .collect();
        assert_eq!(owned, vec![vec![0], vec![1]]);
        assert!(candidates.owner(0).is_some_and(|n| n.selector() == 0));
        assert!(candidates.owner(1).is_some_and(|n| n.selector() == 1));
        assert!(candidates.owns_raw_side(0, &arms) && candidates.owns_raw_side(1, &arms));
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
            ("PushKind::", 0),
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
        for owner in ["fn stage_node(", "fn stage_form<", "fn level_side("] {
            let lines = find(exec, 0, |l| l.contains(owner)).map_or(&[][..], |at| block(exec, at));
            if lines.is_empty() {
                failures.push(format!("exec.rs: no `{owner}`"));
            }
            for token in ["PushKind::", "owner.map("] {
                if count(lines, token) != 0 {
                    failures.push(format!("`{owner}`: `{token}` {}", count(lines, token)));
                }
            }
        }
        // Step 6.2a: the side's form is decided in `names::side_form`, from
        // the role its builder already knows, never from the node's kind.
        let names = file("render/names.rs");
        let lines = find(names, 0, |l| l.contains("pub fn side_form("))
            .map_or(&[][..], |at| block(names, at));
        if lines.is_empty() {
            failures.push("names.rs: no `pub fn side_form(`".to_string());
        }
        if count(lines, "PushKind::") != 0 {
            failures.push(format!(
                "`fn side_form`: `PushKind::` {}",
                count(lines, "PushKind::")
            ));
        }
        let shape = file("shape.rs");
        for (token, want) in [
            ("fn choose", 1),
            ("grouped::decide(", 1),
            ("members_of(", 1),
            ("members_of_groups(", 1),
        ] {
            if count(shape, token) != want {
                failures.push(format!(
                    "shape.rs: `{token}` {}, want {want}",
                    count(shape, token)
                ));
            }
        }
        assert!(failures.is_empty(), "T4-2:\n{}", failures.join("\n"));
    }
}
