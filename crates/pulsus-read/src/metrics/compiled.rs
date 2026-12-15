//! Issue #989 step 2.1: one evaluated grid compiles once: one planner
//! call, one level-list read, one range width, the memory route's verdict
//! before its slot, the clock, and stage R ([`super::route`]).

use std::sync::Arc;

use pulsus_model::Tenant;
use pulsus_promql::parser::Expr;
use pulsus_promql::{PromqlError, QueryPlan};

use super::exec::{MetricQueryParams, MetricsEngine};
use super::labels::Access;
use super::promql_recent::{Decline, Kind, Outcome, Prechecked, RecentRoute};
use super::rollup::Levels;
use super::route::Route;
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
    pub planned: Result<Planned<'q>, ReadError>,
}

/// The one plan of an evaluated grid and the routing inputs read with it.
pub(super) struct Planned<'q> {
    /// The whole request (issue #810, D14), else the evaluated grid.
    #[allow(dead_code)] // the width is chosen from it; step 2.2 reads it
    pub whole: &'q MetricQueryParams,
    /// The planner's output; never rounded.
    pub plan: QueryPlan,
    /// The one level-list read; `None` with no levels.
    pub levels: Option<Arc<Levels>>,
    /// The request's kind, as `Front.kind`: stage R reads it.
    pub kind: Kind,
    /// The range width the whole request's span chooses on the grid's step;
    /// `None` for an instant request.
    pub width: Option<i64>,
    /// Issue #18: the request grid's routing: an instant query's by its
    /// smallest selector range (issue #810, D5), else `width`.
    pub grid_routing: Option<(Arc<Levels>, i64)>,
}

/// One evaluated grid, compiled.
pub(super) struct CompiledQuery<'q> {
    pub grid: &'q MetricQueryParams,
    /// Read once; #987's retry reads it.
    pub now_ms: i64,
    /// The planned plan: the routing-off view (D9).
    pub raw_plan: QueryPlan,
    /// `raw_plan`, rounded or ranged at the lattice by stage R.
    pub plan: QueryPlan,
    pub route: Route,
}

/// The only planner call in the metrics read path.
pub(super) fn plan_query(
    expr: &Expr,
    p: &MetricQueryParams,
    experimental: bool,
    lookback_ms: i64,
) -> Result<QueryPlan, PromqlError> {
    #[cfg(test)]
    plan_probe::CALLS.with(|c| c.set(c.get() + 1));
    pulsus_promql::plan(expr, p.plan_params(experimental, lookback_ms))
}

impl MetricsEngine {
    /// The first pass of `expr` over `p`: its plan, the routing inputs and
    /// the memory route's verdict before its slot.
    pub(super) fn compile_front<'q>(
        &'q self,
        tenant: &Tenant,
        expr: &Expr,
        p: &'q MetricQueryParams,
        mode: MemoryMode<'q>,
    ) -> Front<'q> {
        let kind = Kind::of(p.step_ms);
        let planned = plan_query(
            expr,
            p,
            self.config.experimental_functions,
            self.lookback_ms,
        )
        .map(|plan| self.planned(p, kind, plan))
        .map_err(ReadError::from);
        let serving = match mode {
            MemoryMode::Serve(route) => Some(route),
            MemoryMode::Off | MemoryMode::Preview { .. } => None,
        };
        let memory = self.memory_gate(tenant, p, kind, &planned, mode);
        Front {
            grid: p,
            kind,
            memory,
            serving,
            planned,
        }
    }

    /// The level list, read once, and the widths chosen from it.
    fn planned<'q>(&'q self, p: &'q MetricQueryParams, kind: Kind, plan: QueryPlan) -> Planned<'q> {
        let levels = self
            .rollup_levels
            .as_ref()
            .and_then(|slot| slot.get())
            .filter(|l| !l.levels.is_empty());
        let whole = self.request.as_ref().unwrap_or(p);
        let width = levels
            .as_ref()
            .filter(|_| kind == Kind::Range)
            .and_then(|lv| {
                super::rollup::resolution_for_span(whole.end_ms - whole.start_ms, p.step_ms, lv)
            });
        let grid_routing = levels.as_ref().and_then(|lv| {
            let res = if kind == Kind::Instant {
                super::rollup::instant_resolution(&plan, lv)
            } else {
                width
            };
            res.map(|res| (Arc::clone(lv), res))
        });
        Planned {
            whole,
            plan,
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
        p: &MetricQueryParams,
        kind: Kind,
        planned: &Result<Planned<'_>, ReadError>,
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
        if planned.plan.selectors.is_empty() {
            return MemoryGate::NoSelector;
        }
        if stats {
            return MemoryGate::Declined(Outcome::Request);
        }
        // 3 (Q2): a request today's routing reads at a level.
        if planned.grid_routing.is_some() {
            return MemoryGate::Declined(Outcome::Rollup);
        }
        let access = if preview {
            Access::Preview
        } else {
            self.access
        };
        let pre = match self.recent_prechecks(route, tenant, &planned.plan, p, kind, access) {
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
        &self,
        grid: &'q MetricQueryParams,
        planned: Planned<'q>,
    ) -> CompiledQuery<'q> {
        let now_ms = self.now_ms();
        let mut plan = planned.plan.clone();
        let route = super::route::decide(
            &planned,
            grid,
            &mut plan,
            self.config.experimental_functions,
            self.lookback_ms,
        );
        CompiledQuery {
            grid,
            now_ms,
            raw_plan: planned.plan,
            plan,
            route,
        }
    }

    /// The clock a compile reads.
    fn now_ms(&self) -> i64 {
        #[cfg(test)]
        if let Some(n) = self.fixed_now_ms {
            return n;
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
mod tests {
    /// A source file's product text: cut at its first `#[cfg(test)]`
    /// followed by a `mod` line, comment lines left out.
    fn product(src: &str) -> Vec<&str> {
        let mut out = Vec::new();
        let mut prev = "";
        for line in src.lines() {
            let t = line.trim_start();
            let is_mod = t.starts_with("mod ")
                || t.starts_with("pub mod ")
                || t.starts_with("pub(crate) mod ");
            if prev.trim_start().starts_with("#[cfg(test)]") && is_mod {
                break;
            }
            prev = line;
            if t.starts_with("//") {
                continue;
            }
            out.push(line);
        }
        out
    }

    fn count(lines: &[&str], token: &str) -> usize {
        lines.iter().map(|l| l.matches(token).count()).sum()
    }

    /// **U2-3**: each decision step 2.1 compiles once has one site.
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
            expect(file, lines, "pulsus_promql::plan(", planner);
            let calls = count(lines, "plan_query(") - count(lines, "fn plan_query(");
            let want = match file {
                "compiled.rs" | "exec.rs" => 1,
                _ => 0,
            };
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
            ".rollup_levels",
            ".rollup_levels",
            "pub fn with_rollup_levels(mut self, slot: std::sync::Arc<super::rollup::LevelSlot>) -> Self {",
            "self.rollup_levels = Some(slot);",
        ];
        want.sort_unstable();
        if levels != want {
            failures.borrow_mut().push(format!(
                "exec.rs: `rollup_levels` lines {levels:#?}, want the field, the default, \
                 `with_rollup_levels`, `levels_id` and `resolution_ms`"
            ));
        }
        // Code review r1, finding 6, and r2, finding 1: the request's kind is
        // decided once, in `Kind::of`; every other site reads the kind. The
        // one other step test is `resolution_for_span`'s guard on its own
        // input, which the compile calls only for a range.
        let rollup = product(include_str!("rollup.rs"));
        for (file, lines) in files.iter().copied().chain([("rollup.rs", &rollup)]) {
            let tests: usize = [
                "step_ms == 0",
                "step_ms != 0",
                "step_ms > 0",
                "step_ms >= 0",
                "step_ms < 0",
                "step_ms <= 0",
            ]
            .iter()
            .map(|t| count(lines, t))
            .sum();
            let want = usize::from(file == "promql_recent.rs" || file == "rollup.rs");
            if tests != want {
                failures
                    .borrow_mut()
                    .push(format!("{file}: step tests {tests}, want {want}"));
            }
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
}
