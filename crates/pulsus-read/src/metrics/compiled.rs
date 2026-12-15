//! Issue #989 step 2.1: one evaluated grid compiles once.

use pulsus_promql::parser::Expr;
use pulsus_promql::{PromqlError, QueryPlan};

use super::exec::MetricQueryParams;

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
