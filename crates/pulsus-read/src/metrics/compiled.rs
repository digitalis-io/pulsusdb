//! Issue #989 step 2.1: one evaluated grid compiles once: one planner
//! call, one level-list read, one range width, the memory route's verdict
//! before its slot, the clock, and stage R ([`super::route`]). Step 2.2: a
//! range request compiles once before the read cache chooses
//! ([`WholeRequest`]); its key, its plan facts and every evaluation of it
//! read that one compile.

use std::sync::{Arc, Mutex, OnceLock};

use pulsus_model::Tenant;
use pulsus_promql::parser::Expr;
use pulsus_promql::{Annotations, InnerChart, PlanParams, PromqlError, QueryPlan};

use super::exec::{
    ExplainOnly, MetricQueryParams, MetricsEngine, PlanFacts, QueryFacts, ReadMix, plan_facts_of,
};
use super::labels::Access;
use super::promql_recent::{Decline, Kind, Outcome, Prechecked, RecentRoute};
use super::rollup::Levels;
use super::route::Route;
use crate::languages::{self, Language};
use crate::logql::QueryResult;
use crate::logql::error::ReadError;

/// How a compile treats the memory route.
pub(super) enum MemoryMode<'r> {
    /// No memory route, or an explained request.
    Off,
    /// The route serves the request when it can.
    Serve(&'r Arc<RecentRoute>),
    /// Explain-only: what the route would do, nothing counted.
    Preview {
        route: &'r Arc<RecentRoute>,
        stats: bool,
    },
}

/// The memory route's verdict before its slot, made once.
pub(super) enum MemoryGate {
    Off,
    NoSelector,
    Declined(Outcome),
    Refused(ReadError),
    Candidate(Prechecked),
}

/// The compile's first pass: what both the memory route and storage read.
pub(super) struct Front<'q> {
    /// The evaluated grid: the request's, or a read cache tail's.
    pub grid: &'q MetricQueryParams,
    /// `Instant` when `grid.step_ms == 0`; kept when planning fails.
    pub kind: Kind,
    /// Stage R's memory verdict, made once (design part 1 §4.2).
    pub memory: MemoryGate,
    /// The route the evaluation tries the verdict on: set only when the
    /// compile was asked to serve (`MemoryMode::Serve`).
    pub serving: Option<&'q Arc<RecentRoute>>,
    pub planned: Result<Planned, ReadError>,
    /// Issue #989 step 6.3c: the request's tenant, until `compile` takes it.
    pub tenant: &'q Tenant,
    /// The query as it was written.
    pub expr: &'q Expr,
}

/// The one plan of an evaluated grid and the routing inputs read with it.
pub(super) struct Planned {
    /// The planner's output; never rounded.
    pub plan: QueryPlan,
    /// The plan's facts, computed the first time they are asked for, or
    /// carried from the whole request that computed them.
    facts: OnceLock<PlanFacts>,
    /// The whole request's level-list read; `None` with no levels.
    pub levels: Option<Arc<Levels>>,
    /// The request's kind, as `Front.kind`: stage R reads it.
    pub kind: Kind,
    /// The range width the whole request's span chooses on its step;
    /// `None` for an instant request.
    pub width: Option<i64>,
    /// Issue #18: the request grid's routing: an instant query's by its
    /// smallest selector range (issue #810, D5), else `width`.
    pub grid_routing: Option<(Arc<Levels>, i64)>,
    /// Whose query it is; `None` for PromQL's own.
    pub language: Option<&'static Language>,
}

impl Planned {
    /// The plan's facts, computed at most once.
    pub(super) fn facts(&self) -> PlanFacts {
        *self.facts.get_or_init(|| plan_facts_of(&self.plan))
    }
}

/// One evaluated grid, compiled.
pub(super) struct CompiledQuery<'q> {
    /// Read once; #987's retry reads it.
    pub now_ms: i64,
    /// The planned plan: the routing-off view (D9).
    pub raw_plan: QueryPlan,
    /// `raw_plan`, rounded or ranged at the lattice by stage R.
    pub plan: QueryPlan,
    pub route: Route,
    /// Issue #989 step 6.3c: the request's tenant, from the `Front`; every
    /// statement of the request renders it.
    tenant: &'q Tenant,
    /// Issue #989 step 6.4a: the engine's config, whose tables the check
    /// reads.
    config: &'q super::exec::MetricsConfig,
    /// Issue #989 step 9b-5 (design part 1 §4): the pushed nodes staged for
    /// the phase about to be sent, each named by its place in the plan
    /// (`StagedNode::self_pos`), in the order they were staged, which is the
    /// order they are explained, checked, sent and answered in. Set once a
    /// round, when the round's last node is staged; taken when it is sent.
    pub(super) nodes: super::shape::StagedNodes,
}

impl CompiledQuery<'_> {
    /// Issue #989 step 6.4a: the engine's config, for the tables a
    /// statement of the request may read.
    pub(super) fn config(&self) -> &super::exec::MetricsConfig {
        self.config
    }

    /// Issue #989 step 6.3c: the request's tenant, the one every
    /// statement after `compile` reads.
    pub(super) fn tenant(&self) -> &Tenant {
        self.tenant
    }
}

/// A request compiled once, before the read cache chooses (design part 1
/// §4.2): its one plan, that plan's facts and one level-list snapshot. The
/// read cache's key, its decision and every evaluation of the request (the
/// whole request, or a tail) read them.
pub struct WholeRequest {
    params: MetricQueryParams,
    /// The one plan, taken by the first compile of its grid.
    plan: Mutex<Option<Result<QueryPlan, PromqlError>>>,
    /// Computed from `plan` the first time they are asked for.
    facts: OnceLock<PlanFacts>,
    /// The one level-list snapshot; `None` with no levels.
    levels: Option<Arc<Levels>>,
    /// The range width the whole request's span chooses: the key's and
    /// every range evaluation's.
    width: Option<i64>,
    /// The identity of `levels`.
    levels_id: u64,
}

impl WholeRequest {
    pub fn params(&self) -> &MetricQueryParams {
        &self.params
    }

    /// The facts the read cache decides on, computed once from the held
    /// plan; the planning error as the planner gave it. Asked before the
    /// request is evaluated: the evaluation takes the plan.
    pub fn facts(&self) -> Result<PlanFacts, ReadError> {
        if let Some(facts) = self.facts.get() {
            return Ok(*facts);
        }
        let plan = self.plan.lock().unwrap_or_else(|p| p.into_inner());
        match plan
            .as_ref()
            .expect("facts are asked before the plan is taken")
        {
            Ok(plan) => Ok(*self.facts.get_or_init(|| plan_facts_of(plan))),
            Err(e) => Err(ReadError::from(e.clone())),
        }
    }

    /// The range width the read cache keys on; `None` raw.
    pub fn resolution_ms(&self) -> Option<i64> {
        self.width
    }

    /// Issue #810 (D14): the identity of the level list the request reads,
    /// a hash of each level's width, switch point and table, the counter
    /// bucket count and the shard count; `0` with no levels.
    pub fn levels_id(&self) -> u64 {
        self.levels_id
    }

    /// The whole request's plan, with its facts if already computed, when
    /// `grid` is the whole request; else `None`. The plan is taken either
    /// way, so a tail's compile frees it before planning the tail.
    fn take_plan_for(
        &self,
        grid: &MetricQueryParams,
    ) -> Option<(Result<QueryPlan, PromqlError>, Option<PlanFacts>)> {
        let plan = self.plan.lock().unwrap_or_else(|p| p.into_inner()).take();
        plan.filter(|_| *grid == self.params)
            .map(|plan| (plan, self.facts.get().copied()))
    }
}

/// The range width that the span of `grid` chooses; `None` for an instant
/// request.
fn range_width(levels: Option<&Levels>, grid: &MetricQueryParams) -> Option<i64> {
    let span_ms = grid.end_ms - grid.start_ms;
    super::rollup::resolution_for_span(span_ms, grid.step_ms, levels?)
}

/// Issue #810 (D14): [`WholeRequest::levels_id`] of `levels`.
fn levels_id(levels: Option<&Levels>) -> u64 {
    use std::hash::{Hash, Hasher};
    let Some(lv) = levels else {
        return 0;
    };
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    for level in &lv.levels {
        (level.res_ms, level.from_ms, &level.table).hash(&mut hasher);
    }
    (lv.counter_buckets, lv.shards).hash(&mut hasher);
    hasher.finish().max(1)
}

/// [`pulsus_promql::plan`], or [`pulsus_promql::plan_with_charts`].
type Planner = fn(&Expr, PlanParams) -> Result<QueryPlan, PromqlError>;

/// The only planner call in the metrics read path.
fn plan_query(
    planner: Planner,
    expr: &Expr,
    params: &MetricQueryParams,
    experimental: bool,
    lookback_ms: i64,
) -> Result<QueryPlan, PromqlError> {
    #[cfg(test)]
    plan_probe::CALLS.with(|c| c.set(c.get() + 1));
    planner(expr, params.plan_params(experimental, lookback_ms))
}

impl MetricsEngine {
    /// `expr` over `grid`, planned by `planner` with this engine's settings.
    fn plan(
        &self,
        planner: Planner,
        expr: &Expr,
        grid: &MetricQueryParams,
    ) -> Result<QueryPlan, PromqlError> {
        plan_query(
            planner,
            expr,
            grid,
            self.config.experimental_functions,
            self.lookback_ms,
        )
    }

    /// `expr` over `params`, compiled once: its plan and one read of the level
    /// slot. The only reader of the level slot in the metrics read path.
    pub fn compile_whole(&self, expr: &Expr, params: &MetricQueryParams) -> WholeRequest {
        let levels = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty());
        WholeRequest {
            params: params.clone(),
            plan: Mutex::new(Some(self.plan(pulsus_promql::plan, expr, params))),
            facts: OnceLock::new(),
            levels_id: levels_id(levels.as_deref()),
            width: range_width(levels.as_deref(), params),
            levels,
        }
    }

    /// Issue #1171: `planned`, the plan of `expr` over `grid`, as ClickHouse
    /// is asked: with the charts that stand inside its windows, if it has
    /// any. What was decided from the whole query stays: its facts, and the
    /// level of what stands beside a window.
    pub(super) fn with_charts(
        &self,
        expr: &Expr,
        grid: &MetricQueryParams,
        planned: Planned,
    ) -> Result<Planned, ReadError> {
        if !(self.charts && planned.plan.can_chart) {
            return Ok(planned);
        }
        planned.facts();
        let plan = self.plan(pulsus_promql::plan_with_charts, expr, grid)?;
        Ok(Planned { plan, ..planned })
    }

    /// Issue #1171: the plan of `chart` over its own moments, `grid`, with
    /// the level list `levels` of the query it stands in.
    pub(super) fn plan_chart(
        &self,
        chart: &InnerChart,
        grid: &MetricQueryParams,
        levels: Option<&Arc<Levels>>,
    ) -> Result<Planned, ReadError> {
        let mut plan = self.plan(pulsus_promql::plan_with_charts, &chart.expr, grid)?;
        plan.inner = true;
        let width = range_width(levels.map(Arc::as_ref), grid);
        Ok(Self::planned(
            levels.cloned(),
            width,
            Kind::Range,
            plan,
            None,
        ))
    }

    /// Evaluates `grid` (the whole request, or a read cache tail) of
    /// `whole`, with what it charged.
    pub async fn query_whole(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        whole: &WholeRequest,
        grid: &MetricQueryParams,
    ) -> Result<(QueryResult, Annotations, QueryFacts), ReadError> {
        let mut facts = QueryFacts {
            charged_samples: 0,
            plan: PlanFacts {
                shape_allowed: false,
                oldest_input_ms: i64::MAX,
                reach_ms: 0,
            },
            reads: ReadMix::Unrouted,
            raw: false,
        };
        let front = self.compile_front(tenant, expr, whole, grid, self.memory_mode(false));
        let (result, annotations) = self
            .query_inner_facts(front, None, Some(&mut facts))
            .await?;
        Ok((result, annotations, facts))
    }

    /// Issue #914: the statements `grid` of `whole` would send first, none
    /// sent, sorted by text, with the memory route's verdict when `route`
    /// is given.
    pub async fn query_explain_only_whole(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        whole: &WholeRequest,
        grid: &MetricQueryParams,
        route: Option<&Arc<RecentRoute>>,
        stats: bool,
    ) -> Result<ExplainOnly, ReadError> {
        let mode = route.map_or(MemoryMode::Off, |route| MemoryMode::Preview {
            route,
            stats,
        });
        let front = self.compile_front(tenant, expr, whole, grid, mode);
        self.explain_only_front(front).await
    }

    /// The first pass of `grid` of `whole`: its plan, the routing inputs
    /// and the memory route's verdict before its slot. The plan is the
    /// whole request's when `grid` is the whole request, else `grid`'s own.
    pub(super) fn compile_front<'q>(
        &'q self,
        tenant: &'q Tenant,
        expr: &'q Expr,
        whole: &WholeRequest,
        grid: &'q MetricQueryParams,
        mode: MemoryMode<'q>,
    ) -> Front<'q> {
        let kind = Kind::of(grid.step_ms);
        let (plan, facts) = whole
            .take_plan_for(grid)
            .unwrap_or_else(|| (self.plan(pulsus_promql::plan, expr, grid), None));
        let planned = plan
            .map(|plan| Self::planned(whole.levels.clone(), whole.width, kind, plan, facts))
            .map_err(ReadError::from);
        let serving = match mode {
            MemoryMode::Serve(route) => Some(route),
            MemoryMode::Off | MemoryMode::Preview { .. } => None,
        };
        let memory = self.memory_gate(tenant, grid, kind, &planned, mode);
        Front {
            grid,
            kind,
            memory,
            serving,
            planned,
            tenant,
            expr,
        }
    }

    /// The routing inputs, from the whole request's level list and width.
    fn planned(
        levels: Option<Arc<Levels>>,
        width: Option<i64>,
        kind: Kind,
        plan: QueryPlan,
        facts: Option<PlanFacts>,
    ) -> Planned {
        let width = width.filter(|_| kind == Kind::Range);
        let grid_routing = levels.as_ref().and_then(|lv| {
            let res = if kind == Kind::Instant {
                super::rollup::instant_resolution(&plan, lv)
            } else {
                width
            };
            res.map(|res| (Arc::clone(lv), res))
        });
        Planned {
            language: languages::of(&plan),
            plan,
            facts: facts.map_or_else(OnceLock::new, OnceLock::from),
            levels,
            kind,
            width,
            grid_routing,
        }
    }

    /// The memory route's verdict before its slot, in each mode's order.
    fn memory_gate(
        &self,
        tenant: &Tenant,
        params: &MetricQueryParams,
        kind: Kind,
        planned: &Result<Planned, ReadError>,
        mode: MemoryMode<'_>,
    ) -> MemoryGate {
        let (route, preview, stats) = match mode {
            MemoryMode::Off => return MemoryGate::Off,
            MemoryMode::Serve(route) => (route, false, false),
            MemoryMode::Preview { route, stats } => (route, true, stats),
        };
        let planned = match planned {
            Err(_) if stats => return MemoryGate::Declined(Outcome::Request),
            Err(_) => return MemoryGate::Declined(Outcome::Error),
            Ok(planned) => planned,
        };
        // What a language reads is in no memory.
        if planned.plan.selectors.is_empty() || planned.language.is_some() {
            return MemoryGate::NoSelector;
        }
        if stats {
            return MemoryGate::Declined(Outcome::Request);
        }
        // 3 (Q2): a request today's routing reads at a level.
        if planned.grid_routing.is_some() {
            return MemoryGate::Declined(Outcome::Rollup);
        }
        // Issue #873: a comparison is worked out in the database alone.
        if super::route::compares(&planned.plan.root) {
            return MemoryGate::Declined(Outcome::Shape);
        }
        let access = if preview {
            Access::Preview
        } else {
            self.access
        };
        let pre = match self.recent_prechecks(route, tenant, &planned.plan, params, kind, access) {
            Ok(pre) => pre,
            Err(Decline::Out(outcome)) => return MemoryGate::Declined(outcome),
            Err(Decline::Refused(e)) => return MemoryGate::Refused(e),
        };
        if !preview {
            return MemoryGate::Candidate(pre);
        }
        // Preview: the resolution too, with the route and the tenant in hand.
        match self.recent_resolve(
            route,
            tenant,
            &planned.plan,
            &pre.name_match,
            pre.floor,
            kind,
            Access::Preview,
        ) {
            Ok(_) => MemoryGate::Candidate(pre),
            Err(Decline::Out(outcome)) => MemoryGate::Declined(outcome),
            Err(Decline::Refused(_)) => MemoryGate::Declined(Outcome::Error),
        }
    }

    /// Stage R over `grid`'s plan, and the clock.
    pub(super) fn compile<'q>(
        &'q self,
        grid: &'q MetricQueryParams,
        tenant: &'q Tenant,
        planned: Planned,
    ) -> CompiledQuery<'q> {
        let now_ms = self.now_ms();
        let mut plan = planned.plan.clone();
        let route = crate::metrics::route::decide(
            &planned,
            grid,
            &mut plan,
            self.config.experimental_functions,
            self.lookback_ms,
        );
        CompiledQuery {
            now_ms,
            raw_plan: planned.plan,
            plan,
            route,
            tenant,
            config: &self.config,
            nodes: super::shape::StagedNodes::none(),
        }
    }

    /// The clock a compile reads.
    fn now_ms(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(now_ms) = self.fixed_now_ms {
            return now_ms;
        }
        super::refresh::now_unix_ms()
    }
}

/// Tests only: the [`plan_query`] calls on this thread.
#[cfg(test)]
pub(crate) mod plan_probe {
    thread_local! {
        pub(crate) static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    /// A source file's product text: every `#[cfg(test)]` module left out
    /// (a declaration's line, or an inline module's lines to its closing
    /// brace), wherever it sits in the file; comment lines left out.
    fn product(src: &str) -> Vec<&str> {
        let mut out = Vec::new();
        let mut prev = "";
        let mut depth: Option<i64> = None;
        for line in src.lines() {
            let trimmed = line.trim_start();
            if let Some(open_braces) = depth.as_mut() {
                *open_braces += line.matches('{').count() as i64 - line.matches('}').count() as i64;
                if *open_braces <= 0 {
                    depth = None;
                }
                prev = line;
                continue;
            }
            let is_mod = trimmed.starts_with("mod ")
                || trimmed.starts_with("pub mod ")
                || trimmed.starts_with("pub(crate) mod ")
                || trimmed.starts_with("pub(super) mod ");
            if prev.trim_start().starts_with("#[cfg(test)]") && is_mod {
                out.pop();
                let opened = line.matches('{').count() as i64 - line.matches('}').count() as i64;
                if opened > 0 {
                    depth = Some(opened);
                }
                prev = line;
                continue;
            }
            prev = line;
            if trimmed.starts_with("//") {
                continue;
            }
            out.push(line);
        }
        out
    }

    /// Tests only (issue #989 step 6.3c): an instant grid at 0, for a test's
    /// compiled query.
    pub(crate) static TEST_GRID: super::MetricQueryParams = super::MetricQueryParams {
        start_ms: 0,
        end_ms: 0,
        step_ms: 0,
        peer_view: None,
    };

    /// Tests only (issue #989 step 6.3c): `m` over `grid`, compiled for
    /// `tenant` with no levels, for a test that calls a function after
    /// `compile` directly.
    pub(crate) fn compiled_for<'q>(
        grid: &'q super::MetricQueryParams,
        tenant: &'q super::Tenant,
    ) -> super::CompiledQuery<'q> {
        compiled_with(grid, tenant, None)
    }

    /// [`compiled_for`], with `levels`; an instant is read at the first.
    pub(crate) fn compiled_with<'q>(
        grid: &'q super::MetricQueryParams,
        tenant: &'q super::Tenant,
        levels: Option<super::Arc<super::Levels>>,
    ) -> super::CompiledQuery<'q> {
        let expr = pulsus_promql::parse("m").expect("parses");
        let plan = pulsus_promql::plan(&expr, grid.plan_params(false, 300_000)).expect("plans");
        let planned = super::Planned {
            plan,
            facts: super::OnceLock::new(),
            grid_routing: levels
                .as_ref()
                .map(|levels| (super::Arc::clone(levels), levels.levels[0].res_ms)),
            levels,
            kind: super::Kind::of(grid.step_ms),
            width: None,
            language: None,
        };
        let mut plan = planned.plan.clone();
        let route = crate::metrics::route::decide(&planned, grid, &mut plan, false, 300_000);
        super::CompiledQuery {
            now_ms: grid.end_ms,
            raw_plan: planned.plan,
            plan,
            route,
            tenant,
            config: {
                static CONFIG: std::sync::OnceLock<crate::metrics::exec::MetricsConfig> =
                    std::sync::OnceLock::new();
                CONFIG.get_or_init(crate::metrics::read_cache_stub_tests::metrics_config)
            },
            nodes: crate::metrics::shape::StagedNodes::none(),
        }
    }

    /// **T63c-4** (issue #989 step 6.3c): a borrowed compiled query can move
    /// between threads, so a read that holds it across an await is `Send`.
    /// A compile-time check: this test builds only if it holds.
    #[test]
    fn t63c_4_a_compiled_query_is_send() {
        fn assert_send<T: Send>(_: T) {}
        let tenant = super::Tenant::from_header(None, false).expect("the empty tenant");
        let cq = compiled_for(&TEST_GRID, &tenant);
        assert_send(&cq);
    }

    /// `src` cut at its first `#[cfg(test)]` line followed by a `mod` line.
    fn before_tests(src: &str) -> &str {
        let mut at = 0;
        let mut prev: Option<usize> = None;
        for line in src.split_inclusive('\n') {
            if let Some(start) = prev
                && line.trim_start().starts_with("mod ")
            {
                return &src[..start];
            }
            prev = line.trim_start().starts_with("#[cfg(test)]").then_some(at);
            at += line.len();
        }
        src
    }

    fn count(lines: &[&str], token: &str) -> usize {
        lines.iter().map(|l| l.matches(token).count()).sum()
    }

    /// **U2-3**, extended by **V2-5** (step 2.2): each decision the compile
    /// makes once has one site.
    #[test]
    fn each_compiled_decision_has_one_site() {
        let exec = product(include_str!("exec.rs"));
        let recent = product(include_str!("promql_recent.rs"));
        let compiled = product(include_str!("compiled.rs"));
        let route = product(include_str!("route.rs"));
        let files = [
            ("exec.rs", &exec),
            ("promql_recent.rs", &recent),
            ("compiled.rs", &compiled),
            ("route.rs", &route),
        ];
        let failures = std::cell::RefCell::new(Vec::new());
        let expect = |file: &str, lines: &[&str], token: &str, want: usize| {
            let got = count(lines, token);
            if got != want {
                failures
                    .borrow_mut()
                    .push(format!("{file}: `{token}` {got}, want {want}"));
            }
        };
        for (file, lines) in files {
            let planner = usize::from(file == "compiled.rs");
            expect(file, lines, "pulsus_promql::plan(", 0);
            expect(file, lines, "planner(expr", planner);
            // V2-5 (step 2.2): the one planner call is the compile's.
            let calls = count(lines, "plan_query(") - count(lines, "fn plan_query(");
            let want = usize::from(file == "compiled.rs");
            if calls != want {
                failures
                    .borrow_mut()
                    .push(format!("{file}: `plan_query(` calls {calls}, want {want}"));
            }
            if file != "promql_recent.rs" {
                expect(file, lines, "resolution_for_span(", planner);
            }
            expect(
                file,
                lines,
                "rollup::route(",
                usize::from(file == "route.rs"),
            );
            expect(file, lines, "lattice_with(", 0);
            expect(file, lines, "round_counter_range(", 0);
        }
        for token in [
            "now_unix_ms(",
            "lattice_range(",
            "div_euclid(l.width)",
            "fn arm_of",
            "fn routed_series",
            "fn level_shards",
            "fn bucket_ends",
            "fn request_grid_routing",
        ] {
            expect("exec.rs", &exec, token, 0);
        }
        let mut levels: Vec<&str> = exec
            .iter()
            .filter(|l| l.contains("rollup_levels"))
            .map(|l| l.trim())
            .collect();
        levels.sort_unstable();
        let mut want = vec![
            "pub(super) rollup_levels: Option<std::sync::Arc<super::rollup::LevelSlot>>,",
            "rollup_levels: None,",
            "pub fn with_rollup_levels(mut self, slot: std::sync::Arc<super::rollup::LevelSlot>) -> Self {",
            "self.rollup_levels = Some(slot);",
        ];
        want.sort_unstable();
        if levels != want {
            failures.borrow_mut().push(format!(
                "exec.rs: `rollup_levels` lines {levels:#?}, want the field, the default \
                 and `with_rollup_levels`"
            ));
        }
        // The request's kind is classified once: U2-10.
        let rollup = product(include_str!("rollup.rs"));
        let routed = product(include_str!("render/routed.rs"));
        for (file, lines) in files
            .iter()
            .copied()
            .chain([("rollup.rs", &rollup), ("render/routed.rs", &routed)])
        {
            // Code review r2, finding 2: whether a counter rounds its range
            // is decided once, in `route::counter_rounding`.
            let counter = count(lines, "rollup_use == Some(RollupUse::Counter)")
                + count(lines, "rollup_use != Some(RollupUse::Counter)");
            let rounds =
                count(lines, "rounded_counter_range(") - count(lines, "fn rounded_counter_range(");
            let want = usize::from(file == "route.rs");
            if counter != want || rounds != want {
                failures.borrow_mut().push(format!(
                    "{file}: counter tests {counter}, `rounded_counter_range(` calls {rounds}, want {want} each"
                ));
            }
        }
        expect("promql_recent.rs", &recent, "rollup_levels", 0);
        // V2-5 (step 2.2): the level slot is read once per request, by
        // `compile_whole`; the server reads no level, plan or facts of a
        // request beside it. The server's two other mentions are the status
        // endpoint's level list and the slot handed to each engine.
        let handlers = product(before_tests(include_str!(
            "../../../pulsus-server/src/prom_api/handlers.rs"
        )));
        let engine = product(before_tests(include_str!(
            "../../../pulsus-server/src/prom_api/engine.rs"
        )));
        for (file, lines, want) in [
            ("compiled.rs", &compiled, 1),
            ("exec.rs", &exec, 0),
            ("route.rs", &route, 0),
            ("promql_recent.rs", &recent, 0),
            ("handlers.rs", &handlers, 1),
            ("engine.rs", &engine, 1),
        ] {
            // A read of the slot field; `with_rollup_levels` sets it.
            let reads = count(lines, ".rollup_levels") - count(lines, ".rollup_levels = ");
            if reads != want {
                failures.borrow_mut().push(format!(
                    "{file}: `.rollup_levels` reads {reads}, want {want}"
                ));
            }
        }
        for token in [
            "fn with_request(",
            "fn levels_id(",
            "fn resolution_ms(",
            "fn plan_facts(",
            "request:",
        ] {
            expect("exec.rs", &exec, token, 0);
        }
        for token in [
            "engine.plan_facts(",
            "engine.resolution_ms(",
            "engine.levels_id()",
        ] {
            expect("handlers.rs", &handlers, token, 0);
        }
        expect("engine.rs", &engine, "with_request(", 0);
        expect("promql_recent.rs", &recent, "instant_resolution(", 0);
        let prechecks =
            count(&recent, "recent_prechecks(") - count(&recent, "fn recent_prechecks(");
        if prechecks != 0 {
            failures.borrow_mut().push(format!(
                "promql_recent.rs: `recent_prechecks(` calls {prechecks}, want 0"
            ));
        }
        let failures = failures.into_inner();
        assert!(failures.is_empty(), "U2-3:\n{}", failures.join("\n"));
    }

    /// Every product source file of this crate, as (path under `src/`, its
    /// product lines). Files of modules declared `#[cfg(test)]` are left
    /// out.
    fn crate_product() -> Vec<(String, Vec<String>)> {
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read_dir") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|x| x == "rs") {
                    out.push(path);
                }
            }
        }
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut paths = Vec::new();
        walk(&src, &mut paths);
        let texts: Vec<(std::path::PathBuf, String)> = paths
            .into_iter()
            .map(|path| {
                let text = std::fs::read_to_string(&path).expect("read");
                (path, text)
            })
            .collect();
        let mut test_mods = std::collections::HashSet::new();
        for (_, text) in &texts {
            let mut prev = "";
            for line in text.lines() {
                let trimmed = line.trim();
                if prev.starts_with("#[cfg(test)]")
                    && trimmed.ends_with(';')
                    && trimmed.contains("mod ")
                {
                    let name = trimmed
                        .trim_end_matches(';')
                        .rsplit(' ')
                        .next()
                        .unwrap_or("");
                    test_mods.insert(name.to_string());
                }
                prev = trimmed;
            }
        }
        let mut out = Vec::new();
        for (path, text) in &texts {
            let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
            let module = if stem == "mod" {
                path.parent()
                    .and_then(|d| d.file_name())
                    .and_then(|s| s.to_str())
                    .unwrap_or("")
            } else {
                stem
            };
            if test_mods.contains(module) {
                continue;
            }
            let rel = path
                .strip_prefix(&src)
                .expect("under src")
                .to_string_lossy()
                .replace('\\', "/");
            let lines = product(text)
                .into_iter()
                .map(|l| l.trim().to_string())
                .collect();
            out.push((rel, lines));
        }
        out.sort();
        out
    }

    /// `needle` in `line` where it starts an identifier path (the character
    /// before it is not part of an identifier).
    fn hits(line: &str, needle: &str) -> usize {
        line.match_indices(needle)
            .filter(|(at, _)| {
                !line[..*at]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_')
            })
            .count()
    }

    /// **U2-10** (code review r3): the request's kind is classified once,
    /// by `Kind::of`, at the compile and in two standalone public wrappers;
    /// every other site reads the kind it is given. Pinned across the
    /// crate's product code: (a) every reference to `Kind::of`, in any form
    /// (call, function value, import), and no alias of `Kind`; (b) every
    /// line naming `Kind::Instant` or `Kind::Range`, so a kind built from
    /// anything else is a new line; (c) every line of `metrics/` that reads
    /// a step (`step_ms`), so a step test of any form, or a helper that
    /// wraps one, is a new line; (d) every line of the compile path that
    /// reads a grid's point count.
    #[test]
    fn u2_10_the_request_kind_is_classified_once() {
        let files = crate_product();
        assert!(
            files.iter().any(|(f, _)| f == "metrics/compiled.rs"),
            "the walk finds this file"
        );
        let mut failures = Vec::new();
        // (a)
        let mut of = Vec::new();
        for (file, lines) in &files {
            let times: usize = lines.iter().map(|l| hits(l, "Kind::of")).sum();
            if times > 0 {
                of.push(format!("{file} {times}"));
            }
            let alias: usize = lines
                .iter()
                .map(|l| hits(l, "Kind as ") + usize::from(l.contains("Self::of")))
                .sum();
            if alias > 0 {
                failures.push(format!("{file}: {alias} alias of `Kind` or `Self::of`"));
            }
        }
        if of != ["metrics/compiled.rs 1", "metrics/rollup.rs 2"] {
            failures.push(format!(
                "`Kind::of` references {of:#?}, want the compile and the two wrappers"
            ));
        }
        // (b), (c), (d)
        let compile_path = [
            "metrics/compiled.rs",
            "metrics/route.rs",
            "metrics/exec.rs",
            "metrics/promql_recent.rs",
            "metrics/rollup.rs",
            "metrics/render/mod.rs",
        ];
        let mut kinds = Vec::new();
        let mut steps = Vec::new();
        let mut points = Vec::new();
        for (file, lines) in &files {
            for line in lines {
                if hits(line, "Kind::Instant") + hits(line, "Kind::Range") > 0 {
                    kinds.push(format!("{file}: {line}"));
                }
                if file.starts_with("metrics/") && line.contains("step_ms") {
                    steps.push(format!("{file}: {line}"));
                }
                if compile_path.contains(&file.as_str())
                    && (line.contains("grid.points") || line.contains("grid().points"))
                {
                    points.push(format!("{file}: {line}"));
                }
            }
        }
        for (what, got, want) in [
            ("kind", &kinds, KIND_LINES),
            ("step", &steps, STEP_LINES),
            ("point-count", &points, POINT_LINES),
        ] {
            let mut got: Vec<&str> = got.iter().map(String::as_str).collect();
            let mut want = want.to_vec();
            got.sort_unstable();
            want.sort_unstable();
            if got != want {
                let extra: Vec<_> = got.iter().filter(|l| !want.contains(l)).collect();
                let gone: Vec<_> = want.iter().filter(|l| !got.contains(l)).collect();
                failures.push(format!(
                    "{what} lines differ (counts {} against {}): new {extra:#?}, gone {gone:#?}",
                    got.len(),
                    want.len()
                ));
            }
        }
        assert!(failures.is_empty(), "U2-10:\n{}", failures.join("\n"));
    }

    /// U2-10 (b): the lines naming a kind on 0fbee739; step 2.2 moved the
    /// width's line.
    const KIND_LINES: &[&str] = &[
        "metrics/language.rs: range: planned.kind == Kind::Range,",
        "metrics/compiled.rs: let width = width.filter(|_| kind == Kind::Range);",
        // Issue #1171: what stands inside a window is a range query.
        "metrics/compiled.rs: Kind::Range,",
        "metrics/compiled.rs: let res = if kind == Kind::Instant {",
        "metrics/promql_recent.rs: Kind::Instant",
        "metrics/promql_recent.rs: Kind::Instant => (lo, hi, false),",
        "metrics/promql_recent.rs: Kind::Instant => self.count(outcome),",
        "metrics/promql_recent.rs: Kind::Instant => super::exec::read_window(sel, &plan.params, None).0,",
        "metrics/promql_recent.rs: Kind::Range",
        "metrics/promql_recent.rs: Kind::Range => sel.memory_window(&plan.params).0,",
        "metrics/promql_recent.rs: Kind::Range => self.count_range(outcome),",
        "metrics/promql_recent.rs: Kind::Range => {",
        "metrics/rollup.rs: if super::promql_recent::Kind::of(params.step_ms) != super::promql_recent::Kind::Range {",
        "metrics/route.rs: if planned.kind == Kind::Range && !planned.plan.inner =>",
        "metrics/route.rs: if kind != Kind::Range",
    ];
    /// U2-10 (c): the lines of `metrics/` that read a step on 0fbee739; step
    /// 2.2 moved the kind's and the width's lines.
    const STEP_LINES: &[&str] = &[
        "metrics/compile.rs: step_ns: Some(params.step_ms.saturating_mul(1_000_000)),",
        "metrics/compiled.rs: let kind = Kind::of(grid.step_ms);",
        "metrics/compiled.rs: super::rollup::resolution_for_span(span_ms, grid.step_ms, levels?)",
        // Issue #1171: an inner chart's step, asked for and told.
        "metrics/exec.rs: step_ms: chart.step_ms,",
        "metrics/explain.rs: super::rollup::duration_text(chart.step_ms)",
        "metrics/exec.rs: (self.start_ms, self.end_ms, self.step_ms) == (other.start_ms, other.end_ms, other.step_ms)",
        "metrics/exec.rs: let (width_ms, until_ms) = (route.read_grid.step_ms, route.read_grid.end_ms);",
        "metrics/exec.rs: pub step_ms: i64,",
        "metrics/exec.rs: step_ms: self.step_ms,",
        "metrics/explain.rs: super::rollup::duration_text(params.step_ms)",
        "metrics/grouped.rs: .checked_add(step_ms)?",
        "metrics/grouped.rs: if params.step_ms < 0 || end_ms < params.start_ms {",
        "metrics/grouped.rs: let (end_ms, eval_step) = (params.end_ms, params.step_ms);",
        "metrics/grouped.rs: let (step_ms, points) = if params.step_ms == 0 {",
        "metrics/grouped.rs: pub step_ms: i64,",
        "metrics/grouped.rs: step_ms,",
        // Issue #989 step P7b: a grid's end, the step its answer is read
        // at, an `@`'s one point, and a side's own grid.
        "metrics/grouped.rs: Some(start_ms) => (start_ms, self.step_ms),",
        "metrics/grouped.rs: let (start_ms, step_ms) = push.grid.answered();",
        "metrics/grouped.rs: let later = match params.step_ms {",
        "metrics/grouped.rs: self.start_ms + (i64::from(self.points) - 1) * self.step_ms",
        "metrics/grouped.rs: step_ms: sel.data_step(params.step_ms),",
        "metrics/grouped.rs: step_ms,",
        // Issue #989 step P2: the one-point grid at a step.
        "metrics/grouped.rs: start_ms: self.start_ms + i64::from(index) * self.step_ms,",
        // P8a: an aggregate's one statement, and the reading of its runs. P8b:
        // and a leaf's own grid.
        "metrics/render/stages.rs: step_ms,",
        "metrics/render/stages.rs: step_ms,",
        "metrics/render/stages.rs: \"WITH {start} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n{count}\\n{steps}\"",
        "metrics/grouped.rs: Some((first_ms.saturating_sub(self.later_ms?), step_ms))",
        "metrics/grouped.rs: pub fn asked(self, (first_ms, step_ms): (i64, i64)) -> Option<(i64, i64)> {",
        "metrics/route.rs: asked: read_until.map(|_| (grid.start_ms, grid.step_ms)),",
        // P8d: whether one window serves the answer, asked of each selector.
        "metrics/grouped.rs: one_window: one_window(sel, params.step_ms),",
        "metrics/grouped.rs: pub(super) fn one_window(sel: &pulsus_promql::SelectorSpec, step_ms: i64) -> bool {",
        "metrics/grouped.rs: sel.data_step(step_ms) == 0",
        "metrics/exec.rs: if super::grouped::one_window(sel, params.step_ms) =>",
        "metrics/exec.rs: fn read(&mut self, sel: &SelectorSpec, step_ms: i64, built_ms: i64) {",
        "metrics/exec.rs: match super::grouped::one_window(sel, step_ms) {",
        "metrics/exec.rs: built.read(sel, cq.plan.params.step_ms, built_ms);",
        "metrics/promql_cache_peer.rs: key.step_ms,",
        "metrics/promql_cache_peer.rs: let (step_ms, phase_ms, lookback_ms, resolution_ms) =",
        "metrics/promql_cache_peer.rs: step_ms = key.step_ms,",
        "metrics/promql_cache_peer.rs: step_ms,",
        "metrics/promql_recent.rs: if step_ms == 0 {",
        "metrics/promql_recent.rs: pub(crate) fn of(step_ms: i64) -> Self {",
        "metrics/promql_recent.rs: step_ms = self.step_ms,",
        "metrics/promql_recent.rs: step_ms: i64,",
        "metrics/promql_recent.rs: step_ms: plan.params.step_ms,",
        "metrics/read_cache.rs: && params.start_ms <= entry.c1_ms + params.step_ms",
        "metrics/read_cache.rs: + (kept_through - params.start_ms).div_euclid(params.step_ms) * params.step_ms,",
        "metrics/read_cache.rs: + (params.end_ms - params.start_ms).div_euclid(params.step_ms) * params.step_ms;",
        "metrics/read_cache.rs: if params.step_ms <= 0 || params.end_ms < params.start_ms {",
        "metrics/read_cache.rs: phase_ms: params.start_ms.rem_euclid(params.step_ms.max(1)),",
        "metrics/read_cache.rs: pub step_ms: i64,",
        "metrics/read_cache.rs: start_ms: entry.c1_ms + params.step_ms,",
        "metrics/read_cache.rs: start_ms: entry.c1_ms + params.step_ms,",
        "metrics/read_cache.rs: step_ms: params.step_ms,",
        "metrics/read_cache.rs: step_ms: params.step_ms,",
        "metrics/read_cache.rs: step_ms: params.step_ms,",
        "metrics/rollup.rs: && sel.data_step(params.step_ms).rem_euclid(res) == 0",
        "metrics/rollup.rs: i128::from(params.step_ms),",
        "metrics/rollup.rs: if step_ms <= 0 || span_ms < 0 {",
        "metrics/rollup.rs: if super::promql_recent::Kind::of(params.step_ms) != super::promql_recent::Kind::Range {",
        "metrics/rollup.rs: pub fn resolution_for_span(span_ms: i64, step_ms: i64, levels: &Levels) -> Option<i64> {",
        "metrics/rollup.rs: resolution_for_span(params.end_ms - params.start_ms, params.step_ms, levels)",
        "metrics/rollup.rs: step_ms: width,",
        "metrics/rollup.rs: super::promql_recent::Kind::of(params.step_ms),",
        "metrics/route.rs: params.step_ms,",
        "metrics/route.rs: step_ms: accepted.width,",
        // Issue #873: the step asked for that a comparison's error is told at.
        "metrics/exec.rs: let asked = asked.unwrap_or((params.start_ms, params.step_ms));",
        "metrics/promql_compare.rs: let (first_ms, step_ms) = self.asked_ms;",
        "metrics/grouped.rs: answered.then(|| compared.wrong_match(argument, asked_ms, self.grid.step_ms))",
        "metrics/promql_compare.rs: let after_ms = first_ms.saturating_sub(from_ms).rem_euclid(step_ms.max(1));",
        "metrics/render/stages.rs: grid.start_ms, grid.step_ms",
        "metrics/render/stages.rs: let own = (grid.start_ms, grid.step_ms);",
        "metrics/grouped.rs: step_ms: 1,",
        "metrics/render/stages.rs: \"WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n,",
    ];
    /// U2-10 (d): the compile path's lines that read a point count on 0fbee739.
    /// Step 4.2: a node's statement reads the grid from its form. Issue
    /// #989 step P4a: statement R's charge rule carries no point count.
    const POINT_LINES: &[&str] = &[
        // P8a: where a node's facts stand, past its steps.
        "metrics/exec.rs: let rows = self.range_rows(sql, grid.points, budget, tables).await?;",
    ];
}
