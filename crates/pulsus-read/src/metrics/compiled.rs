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
    /// A source file's product text: every `#[cfg(test)]` module left out
    /// (a declaration's line, or an inline module's lines to its closing
    /// brace), wherever it sits in the file; comment lines left out.
    fn product(src: &str) -> Vec<&str> {
        let mut out = Vec::new();
        let mut prev = "";
        let mut depth: Option<i64> = None;
        for line in src.lines() {
            let t = line.trim_start();
            if let Some(d) = depth.as_mut() {
                *d += line.matches('{').count() as i64 - line.matches('}').count() as i64;
                if *d <= 0 {
                    depth = None;
                }
                prev = line;
                continue;
            }
            let is_mod = t.starts_with("mod ")
                || t.starts_with("pub mod ")
                || t.starts_with("pub(crate) mod ")
                || t.starts_with("pub(super) mod ");
            if prev.trim_start().starts_with("#[cfg(test)]") && is_mod {
                out.pop();
                let d = line.matches('{').count() as i64 - line.matches('}').count() as i64;
                if d > 0 {
                    depth = Some(d);
                }
                prev = line;
                continue;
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
        // The request's kind is classified once: U2-10.
        let rollup = product(include_str!("rollup.rs"));
        for (file, lines) in files.iter().copied().chain([("rollup.rs", &rollup)]) {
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

    /// Every product source file of this crate, as (path under `src/`, its
    /// product lines). Files of modules declared `#[cfg(test)]` are left
    /// out.
    fn crate_product() -> Vec<(String, Vec<String>)> {
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for e in std::fs::read_dir(dir).expect("read_dir") {
                let path = e.expect("entry").path();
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
            .map(|p| {
                let t = std::fs::read_to_string(&p).expect("read");
                (p, t)
            })
            .collect();
        let mut test_mods = std::collections::HashSet::new();
        for (_, text) in &texts {
            let mut prev = "";
            for line in text.lines() {
                let t = line.trim();
                if prev.starts_with("#[cfg(test)]") && t.ends_with(';') && t.contains("mod ") {
                    let name = t.trim_end_matches(';').rsplit(' ').next().unwrap_or("");
                    test_mods.insert(name.to_string());
                }
                prev = t;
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
            .filter(|(i, _)| {
                !line[..*i]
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
            let n: usize = lines.iter().map(|l| hits(l, "Kind::of")).sum();
            if n > 0 {
                of.push(format!("{file} {n}"));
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
        ];
        let mut kinds = Vec::new();
        let mut steps = Vec::new();
        let mut points = Vec::new();
        for (file, lines) in &files {
            for l in lines {
                if hits(l, "Kind::Instant") + hits(l, "Kind::Range") > 0 {
                    kinds.push(format!("{file}: {l}"));
                }
                if file.starts_with("metrics/") && l.contains("step_ms") {
                    steps.push(format!("{file}: {l}"));
                }
                if compile_path.contains(&file.as_str())
                    && (l.contains("grid.points") || l.contains("grid().points"))
                {
                    points.push(format!("{file}: {l}"));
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

    /// U2-10 (b): the lines naming a kind on 0fbee739.
    const KIND_LINES: &[&str] = &[
        "metrics/compiled.rs: .filter(|_| kind == Kind::Range)",
        "metrics/compiled.rs: let res = if kind == Kind::Instant {",
        "metrics/exec.rs: && kind == Kind::Instant",
        "metrics/exec.rs: Some(b) if kind == Kind::Range => answered_through(result, b),",
        "metrics/promql_recent.rs: Kind::Instant",
        "metrics/promql_recent.rs: Kind::Instant => (lo, hi, false),",
        "metrics/promql_recent.rs: Kind::Instant => self.count(outcome),",
        "metrics/promql_recent.rs: Kind::Instant => super::exec::read_window(sel, &plan.params, None).0,",
        "metrics/promql_recent.rs: Kind::Range",
        "metrics/promql_recent.rs: Kind::Range => sel.memory_window(&plan.params).0,",
        "metrics/promql_recent.rs: Kind::Range => self.count_range(outcome),",
        "metrics/promql_recent.rs: Kind::Range => {",
        "metrics/rollup.rs: if super::promql_recent::Kind::of(p.step_ms) != super::promql_recent::Kind::Range {",
        "metrics/route.rs: (Some(lv), Some(width), Some(routes)) if planned.kind == Kind::Range => {",
        "metrics/route.rs: Some((lv, res)) if planned.kind == Kind::Instant => rollup::build_age_ms(lv, *res),",
        "metrics/route.rs: if kind != Kind::Range",
    ];
    /// U2-10 (c): the lines of `metrics/` that read a step on 0fbee739.
    const STEP_LINES: &[&str] = &[
        "metrics/compile.rs: step_ns: Some(params.step_ms.saturating_mul(1_000_000)),",
        "metrics/compiled.rs: let kind = Kind::of(p.step_ms);",
        "metrics/compiled.rs: super::rollup::resolution_for_span(whole.end_ms - whole.start_ms, p.step_ms, lv)",
        "metrics/exec.rs: (self.start_ms, self.end_ms, self.step_ms) == (other.start_ms, other.end_ms, other.step_ms)",
        "metrics/exec.rs: let (width_ms, until_ms) = (route.read_grid.step_ms, route.read_grid.end_ms);",
        "metrics/exec.rs: let grid_end = grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms;",
        "metrics/exec.rs: pub step_ms: i64,",
        "metrics/exec.rs: step_ms: self.step_ms,",
        "metrics/exec.rs: super::rollup::duration_text(p.step_ms)",
        "metrics/grouped.rs: .checked_add(step_ms)?",
        "metrics/grouped.rs: if params.step_ms < 0 || end_ms < params.start_ms {",
        "metrics/grouped.rs: instant: params.step_ms == 0,",
        "metrics/grouped.rs: instant: params.step_ms == 0,",
        "metrics/grouped.rs: let (end_ms, eval_step) = (params.end_ms, params.step_ms);",
        "metrics/grouped.rs: let (step_ms, points) = if params.step_ms == 0 {",
        "metrics/grouped.rs: let index = |t_ms: i64| ((t_ms - push.grid.start_ms) / push.grid.step_ms) as usize;",
        "metrics/grouped.rs: let t_ms = push.grid.start_ms + gi as i64 * push.grid.step_ms;",
        "metrics/grouped.rs: pts.push((push.grid.start_ms + i as i64 * push.grid.step_ms, cell.v));",
        "metrics/grouped.rs: pub step_ms: i64,",
        "metrics/grouped.rs: step_ms,",
        "metrics/grouped.rs: step_ms: push.grid.step_ms,",
        "metrics/grouped.rs: step_ms: push.grid.step_ms,",
        "metrics/grouped_sql.rs: \"WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, \\",
        "metrics/grouped_sql.rs: \"WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, {lookback_ms} AS lookback,\\n\\",
        "metrics/grouped_sql.rs: \"WITH {start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n, {range_ms} AS range_ms{with_tail}",
        "metrics/grouped_sql.rs: \"{start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n,\\n     {ids}\"",
        "metrics/grouped_sql.rs: grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms,",
        "metrics/grouped_sql.rs: let mut with = format!(\"{start_ms} AS grid_start, {step_ms} AS grid_step, {points} AS grid_n\");",
        "metrics/grouped_sql.rs: step_ms,",
        "metrics/grouped_sql.rs: step_ms,",
        "metrics/grouped_sql.rs: step_ms,",
        "metrics/grouped_sql.rs: step_ms,",
        "metrics/grouped_sql.rs: step_ms,",
        "metrics/promql_cache_peer.rs: key.step_ms,",
        "metrics/promql_cache_peer.rs: let (step_ms, phase_ms, lookback_ms, resolution_ms) = (c.i64()?, c.i64()?, c.i64()?, c.i64()?);",
        "metrics/promql_cache_peer.rs: step_ms = key.step_ms,",
        "metrics/promql_cache_peer.rs: step_ms,",
        "metrics/promql_recent.rs: if step_ms == 0 {",
        "metrics/promql_recent.rs: pub(crate) fn of(step_ms: i64) -> Self {",
        "metrics/promql_recent.rs: step_ms = self.step_ms,",
        "metrics/promql_recent.rs: step_ms: i64,",
        "metrics/promql_recent.rs: step_ms: plan.params.step_ms,",
        "metrics/read_cache.rs: && p.start_ms <= e.c1_ms + p.step_ms",
        "metrics/read_cache.rs: Some(p.start_ms + (k - p.start_ms).div_euclid(p.step_ms) * p.step_ms)",
        "metrics/read_cache.rs: if p.step_ms <= 0 || p.end_ms < p.start_ms {",
        "metrics/read_cache.rs: let t_last = p.start_ms + (p.end_ms - p.start_ms).div_euclid(p.step_ms) * p.step_ms;",
        "metrics/read_cache.rs: phase_ms: p.start_ms.rem_euclid(p.step_ms.max(1)),",
        "metrics/read_cache.rs: pub step_ms: i64,",
        "metrics/read_cache.rs: start_ms: e.c1_ms + p.step_ms,",
        "metrics/read_cache.rs: start_ms: entry.c1_ms + p.step_ms,",
        "metrics/read_cache.rs: step_ms: p.step_ms,",
        "metrics/read_cache.rs: step_ms: p.step_ms,",
        "metrics/read_cache.rs: step_ms: p.step_ms,",
        "metrics/rollup.rs: && p.step_ms.rem_euclid(res) == 0",
        "metrics/rollup.rs: i128::from(p.step_ms),",
        "metrics/rollup.rs: if step_ms <= 0 || span_ms < 0 {",
        "metrics/rollup.rs: if super::promql_recent::Kind::of(p.step_ms) != super::promql_recent::Kind::Range {",
        "metrics/rollup.rs: pub fn resolution_for_span(span_ms: i64, step_ms: i64, levels: &Levels) -> Option<i64> {",
        "metrics/rollup.rs: resolution_for_span(p.end_ms - p.start_ms, p.step_ms, levels)",
        "metrics/rollup.rs: step_ms: width,",
        "metrics/rollup.rs: super::promql_recent::Kind::of(p.step_ms),",
        "metrics/route.rs: p.step_ms,",
        "metrics/route.rs: step_ms: l.width,",
    ];
    /// U2-10 (d): the compile path's lines that read a point count on 0fbee739.
    const POINT_LINES: &[&str] = &[
        "metrics/exec.rs: built: (shape.grid().points > 1).then(|| super::grouped_sql::BuiltCut {",
        "metrics/exec.rs: let grid_end = grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms;",
        "metrics/exec.rs: let mut charge = MemCharge::new(cap, shape.grid.points);",
        "metrics/exec.rs: n.max(1).saturating_mul(grid.points as usize)",
    ];
}
