//! Issue #989 step 2.1: stage R. One evaluated grid's level routing,
//! decided once: the lattice, each selector's arm and range, the grid the
//! reads are made on, and what the reads take from the level list.

use std::collections::HashMap;
use std::sync::Arc;

use pulsus_promql::plan::for_each_child;
use pulsus_promql::{PlanExpr, PlanParams, QueryPlan, RollupUse, SelectorId, SelectorSpec};

use super::compiled::Planned;
use super::exec::{MetricQueryParams, ReadMix};
use super::grouped::Arm;
use super::promql_recent::Kind;
use super::rollup::{self, Lattice, Levels};

/// Stage R's decisions for one evaluated grid.
pub(super) struct Route {
    /// The level list, when it is not empty.
    pub levels: Option<Arc<Levels>>,
    /// The range width the whole request's span chooses.
    pub width: Option<i64>,
    /// The lattice the request is read at, when one is.
    pub lattice: Option<(Arc<Levels>, Lattice)>,
    /// The grid the reads are made on: a filled lattice's bucket ends, else
    /// the evaluated grid.
    pub read_grid: MetricQueryParams,
    /// `read_grid`'s plan parameters.
    pub read_params: PlanParams,
    /// A filled lattice's last evaluated step: nothing after it is read.
    pub read_until: Option<i64>,
    /// Each selector's arm.
    pub arms: HashMap<SelectorId, Arm>,
    /// How the reads are routed.
    pub reads: ReadMix,
    /// How many selectors are read at a level.
    pub routed: usize,
    /// Issue #836: the shard count a level's built point is taken over.
    pub shards: u32,
    /// Issue #873: the first step asked for and the step, where the read is
    /// made at a level's bucket ends: of those ends, only the ones a step asked
    /// for falls in are answered. `None` where every step read was asked for.
    pub asked: Option<(i64, i64)>,
}

/// The key of one route question: the selector, its range, the plan
/// parameters and the width.
type RouteKey = (SelectorId, Option<i64>, (i64, i64, i64, i64, bool), i64);

/// Memo for one stage R call: `rollup::route` is asked at most once per input.
pub(crate) struct Routes<'l> {
    levels: &'l Levels,
    asked: HashMap<RouteKey, Option<rollup::Route>>,
}

impl<'l> Routes<'l> {
    pub(crate) fn new(levels: &'l Levels) -> Self {
        Routes {
            levels,
            asked: HashMap::new(),
        }
    }

    /// The route of `sel` read with `params` at width `res`, asked once.
    pub(crate) fn route_once(
        &mut self,
        sel: &SelectorSpec,
        params: &PlanParams,
        res: i64,
    ) -> Option<rollup::Route> {
        let key = (
            sel.id,
            sel.range_ms,
            (
                params.start_ms,
                params.end_ms,
                params.step_ms,
                params.lookback_ms,
                params.experimental_functions,
            ),
            res,
        );
        let levels = self.levels;
        self.asked
            .entry(key)
            .or_insert_with(|| rollup::route(sel, params, levels, res))
            .clone()
    }
}

/// Request-grid path, one selector of a `kind` request: its arm, and its
/// range rounded in place (D6) when it is a counter that misses, unless it
/// is read as it is written.
pub(super) fn select(
    routes: &mut Routes<'_>,
    sel: &mut SelectorSpec,
    params: &PlanParams,
    kind: Kind,
    res: i64,
    as_written: bool,
) -> Arm {
    if !rollup::eligible(sel) {
        return Arm::Raw;
    }
    if let Some(route) = routes.route_once(sel, params, res) {
        return Arm::Level(route);
    }
    if !as_written && let Some(r2) = counter_rounding(routes, sel, params, kind, res) {
        // Set whether or not it then routes, as before.
        sel.range_ms = Some(r2);
        return routes
            .route_once(sel, params, res)
            .map_or(Arm::Raw, Arm::Level);
    }
    Arm::Raw
}

/// D6, decided here only: the range an eligible counter of a range request
/// is read with when its asked range has no level at `res`; `None`
/// otherwise. Its route is asked through the memo, so a caller that has
/// asked it already costs no evaluation. [`rollup::round_counter_range`]
/// is this with a fresh memo.
pub(crate) fn counter_rounding(
    routes: &mut Routes<'_>,
    sel: &SelectorSpec,
    params: &PlanParams,
    kind: Kind,
    res: i64,
) -> Option<i64> {
    if kind != Kind::Range
        || sel.rollup_use != Some(RollupUse::Counter)
        || !rollup::eligible(sel)
        || routes.route_once(sel, params, res).is_some()
    {
        return None;
    }
    rollup::rounded_counter_range(sel, params, routes.levels, res)
}

/// Stage R: the routing of `plan`, the evaluated grid `grid`'s plan, which
/// it rounds or sets at the lattice's ranges in place.
pub(super) fn decide(
    planned: &Planned,
    grid: &MetricQueryParams,
    plan: &mut QueryPlan,
    experimental: bool,
    lookback_ms: i64,
) -> Route {
    let levels = planned.levels.as_ref();
    let mut routes = levels.map(|lv| Routes::new(lv));
    // Issue #18: a range query whose range selects a level, and whose
    // selectors that level serves at its bucket ends, is read at them. An
    // inner chart keeps its moments and its ranges: a peak must not be lost
    // in a wider mean (issue #1171).
    let lattice = match (levels, planned.width, routes.as_mut()) {
        (Some(lv), Some(width), Some(routes))
            if planned.kind == Kind::Range && !planned.plan.inner =>
        {
            rollup::lattice_grid(plan, grid, lv, width, routes).map(|(l, g)| (Arc::clone(lv), l, g))
        }
        _ => None,
    };
    let mut arms = HashMap::with_capacity(plan.selectors.len());
    let (read_grid, read_until, lattice) = match lattice {
        Some((lv, accepted, accepted_grid)) => {
            for ((sel, range), selector_route) in plan
                .selectors
                .iter_mut()
                .zip(accepted_grid.ranges)
                .zip(accepted_grid.routes)
            {
                if let Some(range) = range {
                    sel.range_ms = Some(range);
                }
                arms.insert(sel.id, Arm::Level(selector_route));
            }
            let (read_grid, read_until) = match accepted.until_ms {
                None => (grid.clone(), None),
                Some(gu) => (
                    MetricQueryParams {
                        start_ms: accepted_grid.start_ms,
                        end_ms: gu,
                        step_ms: accepted.width,
                        peer_view: grid.peer_view.clone(),
                    },
                    Some(accepted_grid.t_last_ms),
                ),
            };
            (read_grid, read_until, Some((lv, accepted)))
        }
        None => {
            let routing = planned.grid_routing.clone();
            let params = plan.params;
            for sel in &mut plan.selectors {
                let arm = match (&routing, routes.as_mut()) {
                    (Some((_, res)), Some(routes)) => {
                        select(routes, sel, &params, planned.kind, *res, planned.plan.inner)
                    }
                    _ => Arm::Raw,
                };
                arms.insert(sel.id, arm);
            }
            compare_at_one_place(plan, &planned.plan, &mut arms);
            (grid.clone(), None, None)
        }
    };
    let read_params = read_grid.plan_params(experimental, lookback_ms);
    let (reads, routed) = read_mix(&arms);
    Route {
        levels: levels.cloned(),
        width: planned.width,
        shards: levels.map_or(1, |l| l.shards.max(1)),
        lattice,
        reads,
        routed,
        read_grid,
        read_params,
        read_until,
        arms,
        asked: read_until.map(|_| (grid.start_ms, grid.step_ms)),
    }
}

/// Issue #873: a comparison reads each of its selectors at a level or each of
/// them raw: where one has no level, none is read at one, and a counter's range
/// that was rounded for its level is again the one `asked` has.
fn compare_at_one_place(
    plan: &mut QueryPlan,
    asked: &QueryPlan,
    arms: &mut HashMap<SelectorId, Arm>,
) {
    let mut raw = Vec::new();
    for_each_comparison(&plan.root, &mut |selectors| {
        if selectors.iter().any(|id| arms.get(id) == Some(&Arm::Raw)) {
            raw.extend(selectors);
        }
    });
    for id in raw {
        arms.insert(id, Arm::Raw);
        plan.selectors[id].range_ms = asked.selectors[id].range_ms;
    }
}

/// Whether `expr` has a `compare()` in it.
pub(super) fn compares(expr: &PlanExpr) -> bool {
    let mut found = false;
    for_each_comparison(expr, &mut |_| found = true);
    found
}

/// Calls `visit` with the selectors under each outermost `compare()` of `expr`.
fn for_each_comparison(expr: &PlanExpr, visit: &mut dyn FnMut(Vec<SelectorId>)) {
    if matches!(expr, PlanExpr::Compare { .. }) {
        let mut selectors = Vec::new();
        selectors_under(expr, &mut selectors);
        visit(selectors);
        return;
    }
    for_each_child(expr, &mut |child| for_each_comparison(child, visit));
}

/// Adds every selector under `expr` to `selectors`.
fn selectors_under(expr: &PlanExpr, selectors: &mut Vec<SelectorId>) {
    selectors.extend(super::compile::own_selector(expr));
    for_each_child(expr, &mut |child| selectors_under(child, selectors));
}

impl Route {
    /// Issue #18 (D9): whether the query is read at its lattice's bucket
    /// ends and each step filled from the bucket that holds it.
    pub(super) fn filled(&self) -> bool {
        self.read_until.is_some()
    }

    /// Issue #836: how long the level of `route` is behind at worst while its
    /// builds succeed ([`rollup::build_age_ms`]).
    pub(super) fn build_age_ms(&self, route: &rollup::Route) -> i64 {
        let levels = self.levels.as_ref();
        levels.map_or(0, |levels| rollup::build_age_ms(levels, route.res_ms))
    }
}

/// The routes of the selectors read at a level.
pub(super) fn level_routes(
    arms: &HashMap<SelectorId, Arm>,
) -> impl Iterator<Item = &rollup::Route> {
    arms.values().filter_map(|a| match a {
        Arm::Level(route) => Some(route),
        Arm::Raw => None,
    })
}

/// Issue #810 (D14): how a query's reads are routed, from each selector's
/// arm, and how many are read at a level.
fn read_mix(arms: &HashMap<SelectorId, Arm>) -> (ReadMix, usize) {
    let routed = level_routes(arms).count();
    let mix = match routed {
        0 => ReadMix::Unrouted,
        n if n == arms.len() => ReadMix::AllRouted,
        _ => ReadMix::Mixed,
    };
    (mix, routed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::compiled::MemoryMode;
    use crate::metrics::exec::MetricsEngine;
    use crate::metrics::exec::instant_routing_tests::defaults;
    use crate::metrics::labels::LabelCache;
    use crate::metrics::pass_failure_tests::{cache_config, stub_client};
    use crate::metrics::read_cache_stub_tests::metrics_config;
    use crate::metrics::rollup::LevelSlot;
    use crate::metrics::stub_server::{Mode, StubServer};

    /// 2025-12-06 00:00 UTC, on every level's grid.
    const MIDNIGHT: i64 = 1_764_979_200_000;
    const SECOND: i64 = 1_000;
    const MINUTE: i64 = 60 * SECOND;
    const HOUR: i64 = 60 * MINUTE;
    const DAY: i64 = 24 * HOUR;

    /// An engine with the default levels, which sends nothing here.
    async fn engine() -> MetricsEngine {
        let server = StubServer::start(Mode::Code(60));
        let slot = LevelSlot::new();
        slot.set((*defaults()).clone());
        let cache = LabelCache::new(stub_client(&[&server]).await, cache_config());
        MetricsEngine::new(
            stub_client(&[&server]).await,
            Arc::new(cache),
            metrics_config(),
        )
        .with_rollup_levels(Arc::new(slot))
    }

    /// For each selector of `query` over `grid`: the width of the level it is
    /// read from and the range it is read with, `inside` a window or as the
    /// whole query.
    fn read_as(
        engine: &MetricsEngine,
        query: &str,
        grid: &MetricQueryParams,
        inside: bool,
    ) -> Vec<(Option<i64>, Option<i64>)> {
        let tenant = pulsus_model::Tenant::from_header(None, false).expect("the empty tenant");
        let expr = pulsus_promql::parse(query).expect("parses");
        let whole = engine.compile_whole(&expr, grid);
        let front = engine.compile_front(&tenant, &expr, &whole, grid, MemoryMode::Off);
        let planned = front.planned.expect("plans");
        let planned = if inside {
            let chart = pulsus_promql::InnerChart {
                expr: expr.clone(),
                start_ms: grid.start_ms,
                end_ms: grid.end_ms,
                step_ms: grid.step_ms,
            };
            engine.plan_chart(&chart, grid, planned.levels.as_ref())
        } else {
            engine.with_charts(&expr, grid, planned)
        };
        let compiled = engine.compile(grid, &tenant, planned.expect("plans"));
        let width = |arm: &Arm| match arm {
            Arm::Level(level) => Some(level.res_ms),
            Arm::Raw => None,
        };
        let selectors = compiled.plan.selectors.iter();
        selectors
            .map(|sel| (width(&compiled.route.arms[&sel.id]), sel.range_ms))
            .collect()
    }

    /// **T2** (issue #1171, W1, W2, W6): an inner chart reads the widest level
    /// that its own range, offset and step fit, and its range stays as it is
    /// written; what stands beside a window is read as it was.
    #[tokio::test]
    async fn an_inner_chart_is_read_as_written() {
        let engine = engine().await;
        let days = |step_ms: i64| MetricQueryParams {
            start_ms: MIDNIGHT - 30 * DAY,
            end_ms: MIDNIGHT,
            step_ms,
            peer_view: None,
        };
        // (query, step, as an inner chart, as a chart of its own)
        for (query, step_ms, inside, alone) in [
            (
                "rate(x[5m])",
                5 * MINUTE,
                (Some(MINUTE), 5 * MINUTE),
                (Some(2 * HOUR), 2 * HOUR),
            ),
            (
                "rate(x[1h])",
                HOUR,
                (Some(12 * MINUTE), HOUR),
                (Some(2 * HOUR), 2 * HOUR),
            ),
            (
                "rate(x[5m])",
                15 * SECOND,
                (None, 5 * MINUTE),
                (Some(2 * HOUR), 2 * HOUR),
            ),
            (
                "rate(x[5m] offset 1s)",
                5 * MINUTE,
                (None, 5 * MINUTE),
                (None, 5 * MINUTE),
            ),
            (
                "rate(x[7m])",
                7 * MINUTE,
                (Some(MINUTE), 7 * MINUTE),
                (Some(2 * HOUR), 2 * HOUR),
            ),
        ] {
            for (is_inside, (width, range_ms)) in [(true, inside), (false, alone)] {
                assert_eq!(
                    read_as(&engine, query, &days(step_ms), is_inside),
                    [(width, Some(range_ms))],
                    "{query} by {step_ms}, inside: {is_inside}"
                );
            }
        }
        let gauge = read_as(&engine, "m", &days(2 * HOUR), true);
        assert_eq!(gauge, [(Some(2 * HOUR), None)], "a gauge");
        // The window's own selector, which has no range, still counts for the
        // level of an instant query: none.
        let now = MetricQueryParams {
            start_ms: MIDNIGHT,
            end_ms: MIDNIGHT,
            step_ms: 0,
            peer_view: None,
        };
        let beside = "rate(x[4h]) / max_over_time(m[1d:5m])";
        assert_eq!(
            read_as(&engine, beside, &now, false),
            [(None, Some(4 * HOUR))],
            "{beside}"
        );
        assert_eq!(
            read_as(&engine, "rate(x[4h])", &now, false),
            [(Some(MINUTE), Some(4 * HOUR))],
            "with no window beside it"
        );
    }
}
