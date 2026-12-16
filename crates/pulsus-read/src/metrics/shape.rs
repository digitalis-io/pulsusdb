//! Issue #989 step 4.1: stage P. What one selector is read as, chosen once
//! from its source, its push candidate and its arm (design part 1 §4.3).

use std::collections::HashMap;

use pulsus_promql::SelectorId;

use super::grouped::{
    Arm, DeclineReason, GroupedPush, GroupedShape, PushKind, PushShape, RangeShape, members_of,
    members_of_groups,
};
use super::labels::MetricGroups;
use super::series::{ByIndex, SelectorSeries, Taken};

/// The candidate nodes (design part 1 §4.3): `node_verdicts`' output,
/// wrapped once, before stage S.
pub(super) struct Candidates {
    verdicts: Vec<(usize, Result<PushShape, super::grouped::NodeDecline>)>,
}

impl Candidates {
    pub(super) fn new(
        verdicts: Vec<(usize, Result<PushShape, super::grouped::NodeDecline>)>,
    ) -> Self {
        Candidates { verdicts }
    }

    /// TESTS-FIRST STUB.
    pub(super) fn owner(&self, _id: SelectorId) -> Option<&PushShape> {
        let _ = &self.verdicts;
        None
    }

    /// TESTS-FIRST STUB.
    pub(super) fn owns_raw_side(&self, _id: SelectorId, _arms: &HashMap<SelectorId, Arm>) -> bool {
        false
    }

    /// TESTS-FIRST STUB.
    pub(super) fn nodes(&self) -> impl Iterator<Item = &PushShape> {
        std::iter::empty()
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
    /// A concrete name, the level side of a pushed range node.
    LevelRange {
        node: &'n PushShape,
        shape: &'n RangeShape,
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
        name: &'n str,
    },
    /// A concrete name, a level side of a pushed join.
    LevelJoinSide {
        node: &'n PushShape,
        route: &'n super::rollup::Route,
        series: SelectorSeries<'s>,
        name: &'n str,
    },
    /// A concrete name under a pushed grouped instant read.
    Instant {
        node: &'n PushShape,
        push: GroupedPush,
        series: SelectorSeries<'s>,
    },
    /// A concrete name, the raw side of a pushed range node.
    RawRange {
        node: &'n PushShape,
        shape: &'n RangeShape,
        series: SelectorSeries<'s>,
        name: &'n str,
    },
    /// A concrete name, a raw side of a pushed join.
    RawJoinSide {
        node: &'n PushShape,
        series: SelectorSeries<'s>,
        name: &'n str,
    },
}

/// The kind of node an index push renders.
pub(super) enum PushedKind<'n> {
    Instant(&'n GroupedShape),
    Range(&'n RangeShape),
}

/// A selector's shape, and the reason its grouped instant read was
/// declined, when it was.
pub(super) struct Choice<'s, 'n> {
    pub shape: Shape<'s, 'n>,
    pub declined: Option<DeclineReason>,
}

/// The only place a selector's shape is decided, from its source, its push
/// candidate and its arm, in the order the read always tested them. Pure:
/// no I/O and no explain. It looks up only what the source needs: an
/// excluded name nothing, a name-less source its owner, a concrete name its
/// owner and then its arm.
pub(super) fn choose<'s, 'n>(
    taken: Taken<'s, 'n>,
    id: SelectorId,
    owners: &'n HashMap<SelectorId, PushShape>,
    arms: &'n HashMap<SelectorId, Arm>,
) -> Choice<'s, 'n> {
    let chosen = |shape| Choice {
        shape,
        declined: None,
    };
    match taken {
        Taken::Excluded => chosen(Shape::Empty),
        Taken::ByIndex(by_index) => {
            // Issue #904 parts 5 and 6: a pushed instant or range node reads
            // statement R inside its own statement.
            let kind = owners.get(&id).and_then(|node| match &node.kind {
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
        Taken::Groups(groups) => match owners.get(&id).map(|node| (node, &node.kind)) {
            Some((node, PushKind::Instant(shape))) => {
                match instant_push(shape, members_of_groups(groups.groups())) {
                    Ok(push) => chosen(Shape::GroupsInstant { node, push, groups }),
                    Err(reason) => Choice {
                        shape: Shape::FanOut(groups),
                        declined: Some(reason),
                    },
                }
            }
            Some((node, PushKind::Range(shape))) => chosen(Shape::GroupsRange {
                node,
                shape,
                groups,
            }),
            Some((_, PushKind::Join(_))) | None => chosen(Shape::FanOut(groups)),
        },
        Taken::Concrete { series, name } => {
            let node = owners.get(&id).map(|node| (node, &node.kind));
            let level = match arms.get(&id) {
                Some(Arm::Level(route)) => Some(route),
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
                    name,
                }),
                (Some((node, PushKind::Join(_))), Some(route)) => chosen(Shape::LevelJoinSide {
                    node,
                    route,
                    series,
                    name,
                }),
                // Issue #18 part B: a routed selector is never pushed below
                // a grouped instant read.
                (_, Some(route)) => chosen(Shape::Routed { route, series }),
                // Issue #980 part 2: a split selector is judged on its first
                // answer, so the grouped read declines as before the lookup.
                (Some((node, PushKind::Instant(shape))), None) => {
                    match members_of(series.basis_listed(), name)
                        .and_then(|members| instant_push(shape, members))
                    {
                        Ok(push) => chosen(Shape::Instant { node, push, series }),
                        Err(reason) => Choice {
                            shape: Shape::Plain { series },
                            declined: Some(reason),
                        },
                    }
                }
                (Some((node, PushKind::Range(shape))), None) => chosen(Shape::RawRange {
                    node,
                    shape,
                    series,
                    name,
                }),
                (Some((node, PushKind::Join(_))), None) => {
                    chosen(Shape::RawJoinSide { node, series, name })
                }
                (None, None) => chosen(Shape::Plain { series }),
            }
        }
    }
}

/// Issues #549 and #579: a grouped instant read over `members`, or why it
/// is declined.
fn instant_push(
    shape: &GroupedShape,
    members: Vec<super::grouped::Member>,
) -> Result<GroupedPush, DeclineReason> {
    super::grouped::decide(shape, &members, shape.grid)
}

/// Tests only: a [`Shape`]'s variant, without its fields.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ShapeKind {
    Empty,
    IndexRead,
    IndexPush,
    FanOut,
    GroupsInstant,
    GroupsRange,
    Plain,
    Routed,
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
            Shape::LevelRange { .. } => ShapeKind::LevelRange,
            Shape::LevelJoinSide { .. } => ShapeKind::LevelJoinSide,
            Shape::Instant { .. } => ShapeKind::Instant,
            Shape::RawRange { .. } => ShapeKind::RawRange,
            Shape::RawJoinSide { .. } => ShapeKind::RawJoinSide,
        }
    }
}

/// Tests only: each selector's shape for one request, without rendering.
#[cfg(test)]
impl super::exec::MetricsEngine {
    /// `expr` over `p`: compiled, stage S, then each selector taken and
    /// its shape chosen, in selector order.
    pub(super) async fn shapes_for(
        &self,
        tenant: &pulsus_model::Tenant,
        expr: &pulsus_promql::parser::Expr,
        p: &super::exec::MetricQueryParams,
    ) -> Result<Vec<(ShapeKind, Option<DeclineReason>)>, crate::ReadError> {
        use super::matcher::DataWindow;
        let whole = self.compile_whole(expr, p);
        let front = self.compile_front(tenant, expr, &whole, p, super::compiled::MemoryMode::Off);
        let compiled = self.compile(p, front.planned?);
        let (plan, route) = (&compiled.plan, &compiled.route);
        let verdicts = super::grouped::node_verdicts(plan, &plan.params, &self.config, &route.arms);
        let window_of = |sel: &pulsus_promql::SelectorSpec| {
            let (lo, hi) = super::exec::routed_window(route, sel, &plan.params, route.read_until);
            DataWindow {
                start_ms: lo,
                end_ms: hi,
            }
        };
        let mut series = self.first_answers(tenant, plan, &window_of).await;
        self.split(
            tenant,
            plan,
            &mut series,
            &verdicts,
            &route.arms,
            &window_of,
            None,
            compiled.now_ms,
        )
        .await?;
        let mut owners: HashMap<SelectorId, PushShape> = HashMap::new();
        for (_, verdict) in verdicts {
            if let Ok(node) = verdict {
                for id in node.selectors() {
                    owners.insert(id, node.clone());
                }
            }
        }
        let mut out = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            let taken = self.take_series(tenant, &mut series, id, sel, window_of(sel))?;
            let Choice { shape, declined } = choose(taken, id, &owners, &route.arms);
            out.push((shape.kind(), declined));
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
                let l = exec[i].trim();
                l.contains("PushSide {")
                    && !l.contains("-> PushSide {")
                    && !l.starts_with("struct PushSide")
                    && !l.starts_with("pub(super) struct PushSide")
                    && !l.starts_with("impl PushSide")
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
        let raw_ids = find(exec, 0, |l| l.contains("fn concrete_raw_side(")).map_or(0, |at| {
            count(block(exec, at), "historical_series_subquery(")
        });
        if raw_ids != 1 {
            failures.push(format!(
                "`concrete_raw_side`: `historical_series_subquery(` {raw_ids}, want 1"
            ));
        }
        for arm in ["Shape::RawRange {", "Shape::RawJoinSide {"] {
            let n = find(exec, start, |l| l.starts_with(arm)).map_or(0, |at| {
                count(block(exec, at), "historical_series_subquery(")
            });
            if n != 0 {
                failures.push(format!(
                    "`{arm}`: `historical_series_subquery(` {n}, want 0"
                ));
            }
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
        use super::super::read_cache_stub_tests::metrics_config;
        use super::Candidates;
        let p = MetricQueryParams {
            // Fixture D's hour (explain_only_stub_tests' `T`).
            start_ms: 1_765_000_000_000 - 3_600_000,
            end_ms: 1_765_000_000_000,
            step_ms: 60_000,
            peer_view: None,
        };
        let candidates_of = |q: &str| {
            let plan = pulsus_promql::plan(
                &pulsus_promql::parse(q).expect("parses"),
                p.plan_params(true, 300_000),
            )
            .expect("plans");
            let arms: std::collections::HashMap<_, _> =
                plan.selectors.iter().map(|s| (s.id, Arm::Raw)).collect();
            let candidates =
                Candidates::new(node_verdicts(&plan, &plan.params, &metrics_config(), &arms));
            (candidates, arms)
        };
        let (c, arms) = candidates_of("sum(rate(m[5m]) / on(job) rate(n[5m]))");
        let lhs = c.owner(0).expect("the join owns its left side");
        assert!(c.owner(1).is_some_and(|n| std::ptr::eq(n, lhs)), "one node");
        assert_eq!(c.nodes().count(), 1);
        assert!(c.owns_raw_side(0, &arms) && c.owns_raw_side(1, &arms));
        let (c, arms) = candidates_of("sum(rate(m[5m])) + sum(rate(n[5m]))");
        assert_eq!(c.nodes().count(), 2);
        let owned: Vec<Vec<usize>> = c.nodes().map(|n| n.selector_ids().collect()).collect();
        assert_eq!(owned, vec![vec![0], vec![1]]);
        assert!(c.owner(0).is_some_and(|n| n.selector() == 0));
        assert!(c.owner(1).is_some_and(|n| n.selector() == 1));
        assert!(c.owns_raw_side(0, &arms) && c.owns_raw_side(1, &arms));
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
        for owner in ["fn stage_mem_push(", "fn level_side(", "impl MemberForm {"] {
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
