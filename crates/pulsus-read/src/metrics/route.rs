//! Issue #989 step 2.1: stage R. One evaluated grid's level routing,
//! decided once: the lattice, each selector's arm and range, the grid the
//! reads are made on, and what the reads take from the level list.

use std::collections::HashMap;
use std::sync::Arc;

use pulsus_promql::{PlanParams, QueryPlan, RollupUse, SelectorId, SelectorSpec};

use super::compiled::Planned;
use super::exec::{MetricQueryParams, ReadMix};
use super::grouped::Arm;
use super::promql_recent::Kind;
use super::rollup::{self, Lattice, Levels};

/// Stage R's decisions for one evaluated grid.
pub(super) struct Route {
    /// The level list is not empty.
    pub has_levels: bool,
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
    /// The width the reads are routed at.
    pub route_res: Option<i64>,
    /// Issue #836: how much earlier an instant level read starts its window.
    pub instant_lead: i64,
    /// Issue #836: the shard count a level's built point is taken over.
    pub shards: u32,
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
/// range rounded in place (D6) when it is a counter that misses.
pub(super) fn select(
    routes: &mut Routes<'_>,
    sel: &mut SelectorSpec,
    params: &PlanParams,
    kind: Kind,
    res: i64,
) -> Arm {
    if !rollup::eligible(sel) {
        return Arm::Raw;
    }
    if let Some(route) = routes.route_once(sel, params, res) {
        return Arm::Level(route);
    }
    if let Some(r2) = counter_rounding(routes, sel, params, kind, res) {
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
    // selectors that level serves at its bucket ends, is read at them.
    let lattice = match (levels, planned.width, routes.as_mut()) {
        (Some(lv), Some(width), Some(routes)) if planned.kind == Kind::Range => {
            rollup::lattice_grid(plan, grid, lv, width, routes).map(|(l, g)| (Arc::clone(lv), l, g))
        }
        _ => None,
    };
    let mut arms = HashMap::with_capacity(plan.selectors.len());
    let (routing, read_grid, read_until, lattice) = match lattice {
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
            (
                Some((Arc::clone(&lv), accepted.width)),
                read_grid,
                read_until,
                Some((lv, accepted)),
            )
        }
        None => {
            let routing = planned.grid_routing.clone();
            let params = plan.params;
            for sel in &mut plan.selectors {
                let arm = match (&routing, routes.as_mut()) {
                    (Some((_, res)), Some(routes)) => {
                        select(routes, sel, &params, planned.kind, *res)
                    }
                    _ => Arm::Raw,
                };
                arms.insert(sel.id, arm);
            }
            (routing, grid.clone(), None, None)
        }
    };
    let read_params = read_grid.plan_params(experimental, lookback_ms);
    let instant_lead = match &routing {
        Some((lv, res)) if planned.kind == Kind::Instant => rollup::build_age_ms(lv, *res),
        _ => 0,
    };
    let (reads, routed) = read_mix(&arms);
    Route {
        has_levels: levels.is_some(),
        width: planned.width,
        route_res: routing.as_ref().map(|(_, r)| *r),
        shards: levels.map_or(1, |l| l.shards.max(1)),
        lattice,
        reads,
        routed,
        read_grid,
        read_params,
        read_until,
        arms,
        instant_lead,
    }
}

impl Route {
    /// Issue #18 (D9): whether the query is read at its lattice's bucket
    /// ends and each step filled from the bucket that holds it.
    pub(super) fn filled(&self) -> bool {
        self.read_until.is_some()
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
