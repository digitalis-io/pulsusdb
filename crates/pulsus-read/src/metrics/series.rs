//! Issue #989 step 3.1: stage S. Each concrete-name selector's series for
//! one read pass are decided here, once: the label cache's answer, the
//! split lookup (statement 1) and #987's re-ask (design part 1 §4.1).

use std::collections::HashMap;

use pulsus_model::Tenant;
use pulsus_promql::{QueryPlan, SelectorId, SelectorSpec};

use super::exec::MetricsEngine;
use super::grouped::{Arm, NodeDecline, PushShape};
use super::labels::LabelledResolution;
use super::matcher::DataWindow;
use crate::logql::error::ReadError;
use crate::logql::explain::PlanExplain;

/// The concrete-name selectors' series for one read pass (design part 1
/// §4.1), by selector.
pub(super) struct SeriesPlans {
    /// What each selector is read as: the label cache's answer, or the list
    /// that replaced its miss.
    naming: Vec<Option<LabelledResolution>>,
    /// The first answer of each selector whose miss a list replaced.
    replaced: HashMap<SelectorId, LabelledResolution>,
    /// Why a miss keeps its lookup inside its read.
    inside: HashMap<SelectorId, &'static str>,
}

impl SeriesPlans {
    /// The selector's first answer: the miss a list replaced, else what it
    /// is read as. Never a clone.
    pub(super) fn basis(&self, id: SelectorId) -> Option<&LabelledResolution> {
        self.replaced
            .get(&id)
            .or_else(|| self.naming.get(id).and_then(Option::as_ref))
    }

    /// What the selector is read as, taken for its read.
    pub(super) fn take_naming(&mut self, id: SelectorId) -> Option<LabelledResolution> {
        self.naming.get_mut(id).and_then(Option::take)
    }

    /// The miss a list replaced.
    pub(super) fn replaced(&self, id: SelectorId) -> Option<&LabelledResolution> {
        self.replaced.get(&id)
    }

    /// Why the selector's miss keeps its lookup inside its read.
    pub(super) fn inside(&self, id: SelectorId) -> Option<&'static str> {
        self.inside.get(&id).copied()
    }

    /// TESTS-FIRST STUB: this pass's series as today's three structures.
    pub(super) fn from_parts(
        naming: Vec<Option<LabelledResolution>>,
        replaced: HashMap<SelectorId, LabelledResolution>,
        inside: HashMap<SelectorId, &'static str>,
    ) -> Self {
        Self {
            naming,
            replaced,
            inside,
        }
    }

    /// TESTS-FIRST STUB: what each selector is read as, given back.
    pub(super) fn into_naming(self) -> Vec<Option<LabelledResolution>> {
        self.naming
    }

    /// TESTS-FIRST STUB: the selector's naming, as a careless move reads it.
    pub(super) fn naming(&self, id: SelectorId) -> Option<&LabelledResolution> {
        self.naming.get(id).and_then(Option::as_ref)
    }
}

impl MetricsEngine {
    /// Stage S, first call. TESTS-FIRST STUB: answers nothing.
    pub(super) async fn first_answers(
        &self,
        _tenant: &Tenant,
        _plan: &QueryPlan,
        _window_of: impl Fn(&SelectorSpec) -> DataWindow,
    ) -> SeriesPlans {
        SeriesPlans::from_parts(Vec::new(), HashMap::new(), HashMap::new())
    }

    /// Stage S, second call. TESTS-FIRST STUB: decides nothing.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn split(
        &self,
        _tenant: &Tenant,
        _plan: &QueryPlan,
        _series: &mut SeriesPlans,
        _verdicts: &[(usize, Result<PushShape, NodeDecline>)],
        _arms: &HashMap<SelectorId, Arm>,
        _window_of: impl Fn(&SelectorSpec) -> DataWindow,
        _explain: Option<&mut PlanExplain>,
        _now_ms: i64,
    ) -> Result<(), ReadError> {
        Ok(())
    }
}

/// Tests only: stage S of one request, as its read runs it.
#[cfg(test)]
impl MetricsEngine {
    /// `expr` over `p`, compiled, then stage S's two calls over the
    /// compiled plan and route.
    pub(super) async fn series_for(
        &self,
        tenant: &Tenant,
        expr: &pulsus_promql::parser::Expr,
        p: &super::exec::MetricQueryParams,
    ) -> Result<SeriesPlans, ReadError> {
        let whole = self.compile_whole(expr, p);
        let front = self.compile_front(tenant, expr, &whole, p, super::compiled::MemoryMode::Off);
        let compiled = self.compile(p, front.planned?);
        let (plan, route) = (&compiled.plan, &compiled.route);
        let verdicts = super::grouped::node_verdicts(plan, &plan.params, &self.config, &route.arms);
        let window_of = |sel: &SelectorSpec| {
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
        Ok(series)
    }
}

#[cfg(test)]
mod tests {
    /// `src` cut at its first `#[cfg(test)]` line followed by a `mod` line;
    /// comment lines left out.
    fn product(src: &str) -> String {
        let mut out = String::new();
        let mut prev = "";
        for line in src.lines() {
            let t = line.trim_start();
            if prev.starts_with("#[cfg(test)]") && t.starts_with("mod ") {
                break;
            }
            prev = t;
            if !t.starts_with("//") {
                out.push_str(line);
                out.push('\n');
            }
        }
        out
    }

    /// **S3-2**: the label cache's answers, the resident probes and the
    /// split's bookkeeping are stage S's alone.
    #[test]
    fn stage_s_owns_the_series_decisions() {
        let exec = product(include_str!("exec.rs"));
        let series = product(include_str!("series.rs"));
        let mut failures = Vec::new();
        for call in [
            "resolve_labelled_in(",
            "resident_list_upto(",
            "resident_count_upto(",
            "resident_count_in_hours(",
        ] {
            let (e, s) = (exec.matches(call).count(), series.matches(call).count());
            if (e, s) != (0, 1) {
                failures.push(format!(
                    "`{call}`: exec.rs {e}, series.rs {s}; want 0 and 1"
                ));
            }
        }
        for token in ["fn split_lookups", "originals"] {
            let e = exec.matches(token).count();
            if e != 0 {
                failures.push(format!("exec.rs: `{token}` {e}, want 0"));
            }
        }
        assert!(failures.is_empty(), "S3-2:\n{}", failures.join("\n"));
    }
}
