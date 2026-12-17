//! Issue #989 step 3.1: stage S. Each concrete-name selector's series for
//! one read pass are decided here, once: the label cache's answer, the
//! split lookup (statement 1) and #987's re-ask (design part 1 §4.1).

use std::collections::{HashMap, HashSet};

use futures::future::join_all;
use pulsus_clickhouse::ChError;
use pulsus_model::{Fingerprint, LabelSet, Tenant};
use pulsus_promql::{QueryPlan, SelectorId, SelectorSpec};

use super::exec::MetricsEngine;
use super::grouped::{Arm, NodeDecline, PushKind, PushShape};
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

    /// Tests only: a pass's series as given.
    #[cfg(test)]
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
}

/// Issue #980 part 2: the most series statement 1 lists; past it the
/// selector is read with the lookup inside, as before.
const SPLIT_LOOKUP_MAX_SERIES: u64 = 256;

/// Issue #980 part 2: statement 1 is sent only when the label cache holds
/// at most this many series for the selector, or cannot count them.
const SPLIT_LOOKUP_MAX_HELD: usize = 128;

/// Issue #983 part 2: the most label-cache candidates the count of
/// residents in a window's hours visits before it gives no answer.
const SPLIT_LOOKUP_MAX_CANDIDATES: usize = 10_000;

/// Issue #980 part 3: the candidates the label cache walks, at most, when
/// a stale miss whose window ends after now is asked again at now.
const REASK_MAX_CANDIDATES: usize = 10_000;

impl MetricsEngine {
    /// Stage S, first call (issue #810, addendum r6): every concrete-name
    /// selector resolved once, over its read's own fetch window, before any
    /// statement is rendered; the reads and every histogram count use it.
    /// Then the test hook.
    pub(super) async fn first_answers(
        &self,
        tenant: &Tenant,
        plan: &QueryPlan,
        window_of: impl Fn(&SelectorSpec) -> DataWindow,
    ) -> SeriesPlans {
        let naming = plan
            .selectors
            .iter()
            .map(|sel| {
                sel.metric_name.as_deref().map(|name| {
                    self.resolver.resolve_labelled_in(
                        self.access,
                        tenant,
                        name,
                        &sel.matchers,
                        window_of(sel),
                    )
                })
            })
            .collect();
        if let Some(hook) = &self.after_resolution {
            hook().await;
        }
        SeriesPlans {
            naming,
            replaced: HashMap::new(),
            inside: HashMap::new(),
        }
    }

    /// Stage S, second call (today's `split_lookups`, issue #980 part 2):
    /// for each concrete-name selector the label cache
    /// cannot list (a `SqlFallback` resolution), statement 1 — the series'
    /// IDs and labels alone — sent before its read, and its rows put in
    /// place of the miss, so the selector is read as a cache hit reads.
    /// Not for an `info()` selector, a raw side of a pushed range or join
    /// aggregate (that statement reads the ID statement whatever the cache
    /// holds), or a selector the cache holds more than
    /// [`SPLIT_LOOKUP_MAX_HELD`] series for. The statements go out
    /// together. Each miss replaced is kept in `series.replaced`, and why each
    /// other miss keeps the lookup inside its read in `series.inside`.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn split(
        &self,
        tenant: &Tenant,
        plan: &QueryPlan,
        series: &mut SeriesPlans,
        verdicts: &[(usize, Result<PushShape, NodeDecline>)],
        arms: &HashMap<SelectorId, Arm>,
        window_of: impl Fn(&SelectorSpec) -> DataWindow,
        mut explain: Option<&mut PlanExplain>,
        now_ms: i64,
    ) -> Result<(), ReadError> {
        let pushed_raw: HashSet<SelectorId> = verdicts
            .iter()
            .filter_map(|(_, v)| v.as_ref().ok())
            .filter(|node| matches!(node.kind, PushKind::Range(_) | PushKind::Join(_)))
            .flat_map(|node| node.selectors())
            .filter(|id| matches!(arms.get(id), Some(Arm::Raw)))
            .collect();
        // (selector, statement 1, its stage)
        let mut lookups: Vec<(SelectorId, String, Option<usize>)> = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            let Some(LabelledResolution::SqlFallback { .. }) = &series.naming[id] else {
                continue;
            };
            let Some(name) = sel.metric_name.as_deref() else {
                continue;
            };
            if super::labels::concrete_name_matches(&sel.name_matchers, name) != Ok(true) {
                continue;
            }
            if sel.info_family {
                series.inside.insert(id, "info()");
                continue;
            }
            if pushed_raw.contains(&id) {
                series.inside.insert(id, "pushed raw aggregate");
                continue;
            }
            let window = window_of(sel);
            // Issue #980 part 3: a stale miss whose window ends after now
            // is asked again at now, and a list of 1 to
            // min(`PULSUS_CACHE_MAX_SERIES`, 256) series is read as
            // statement 1's would be.
            if window.end_ms > now_ms
                && let Some(LabelledResolution::SqlFallback {
                    reason: super::labels::FallbackReason::StaleCache { .. },
                    ..
                }) = &series.naming[id]
                && let Some(pairs) = self.resolver.resident_list_upto(
                    self.access,
                    tenant,
                    name,
                    &sel.matchers,
                    DataWindow {
                        start_ms: window.start_ms,
                        end_ms: now_ms,
                    },
                    REASK_MAX_CANDIDATES,
                    usize::try_from(
                        self.resolver
                            .config
                            .cache_max_series
                            .min(SPLIT_LOOKUP_MAX_SERIES),
                    )
                    .unwrap_or(usize::MAX),
                )
            {
                if let Some(e) = explain.as_mut() {
                    e.push(
                        "series_resolution",
                        format!(
                            "label cache: {} matching series (end after now)",
                            pairs.len()
                        ),
                        None,
                    );
                }
                let miss = series.naming[id].replace(LabelledResolution::Series(pairs));
                series
                    .replaced
                    .insert(id, miss.expect("a miss was resolved"));
                continue;
            }
            let held = self.resolver.resident_count_upto(
                self.access,
                tenant,
                name,
                &sel.matchers,
                window,
                SPLIT_LOOKUP_MAX_HELD,
            );
            if held.is_some_and(|n| n > SPLIT_LOOKUP_MAX_HELD) {
                series.inside.insert(id, "over 128 held");
                continue;
            }
            // Issue #983 part 2: where the cache cannot judge the window's
            // end, it may still hold more residents active in the window's
            // hours than statement 1 may return, each one a row statement
            // 1 returns: its answer would be thrown away, so it is not sent.
            if held.is_none()
                && self.resolver.resident_count_in_hours(
                    self.access,
                    tenant,
                    name,
                    &sel.matchers,
                    window,
                    SPLIT_LOOKUP_MAX_CANDIDATES,
                    SPLIT_LOOKUP_MAX_SERIES as usize,
                ) == Some(SPLIT_LOOKUP_MAX_SERIES as usize + 1)
            {
                series
                    .inside
                    .insert(id, "over 256 resident in the window's hours");
                continue;
            }
            let sql = super::exec::split_lookup_query(
                tenant,
                &self.config.series_table,
                &self.config.labels_table,
                name,
                window,
                &sel.matchers,
                SPLIT_LOOKUP_MAX_SERIES,
            );
            // Issue #914 (D8): the stage, with its statement, before the
            // statement is sent; its note, which the rows decide, after.
            let stage = explain.as_mut().map(|e| {
                e.push("series_resolution", sql.clone(), None);
                e.stages.len() - 1
            });
            lookups.push((id, sql, stage));
        }
        if lookups.is_empty() {
            return Ok(());
        }
        // Issue #914: statement 1's rows decide what each selector sends.
        self.lead();
        let answers = join_all(
            lookups
                .iter()
                .map(|(_, sql, _)| self.fetch_series_rows::<super::rows::SeriesRow>(sql.clone())),
        )
        .await;
        // An explain-only run stops at the lookups. A lookup that fails, or
        // finds no series, keeps the miss: the read then fails, charges and
        // refuses as before the lookup, in selector order.
        let mut listed = Vec::with_capacity(lookups.len());
        for ((id, _, stage), rows) in lookups.into_iter().zip(answers) {
            match rows {
                Err(ReadError::Clickhouse(ChError::NotSent)) => {
                    return Err(ReadError::Clickhouse(ChError::NotSent));
                }
                rows => listed.push((id, stage, rows)),
            }
        }
        for (id, stage, rows) in listed {
            // The note, under explain only, leads with why the cache could
            // not list it.
            let why = match (&explain, &series.naming[id]) {
                (Some(_), Some(LabelledResolution::SqlFallback { reason, .. })) => {
                    format!("{reason:?}; ")
                }
                _ => String::new(),
            };
            let note = match rows {
                Err(e) => format!("lookup failed: read with the lookup inside ({e})"),
                Ok(rows) if rows.is_empty() => "no series: read with the lookup inside".to_string(),
                Ok(rows) if rows.len() as u64 > SPLIT_LOOKUP_MAX_SERIES => {
                    format!("over {SPLIT_LOOKUP_MAX_SERIES} series: read with the lookup inside")
                }
                Ok(rows) => {
                    let n = rows.len();
                    let pairs: Vec<(Fingerprint, LabelSet)> = rows
                        .into_iter()
                        .map(|row| {
                            (
                                row.fingerprint,
                                crate::canonical_labels::parse_canonical_label_set(&row.labels),
                            )
                        })
                        .collect();
                    let miss = series.naming[id].replace(LabelledResolution::Series(pairs));
                    series
                        .replaced
                        .insert(id, miss.expect("a miss was resolved"));
                    format!("label lookup: {n} series")
                }
            };
            if let (Some(e), Some(i)) = (explain.as_mut(), stage) {
                e.stages[i].note = Some(format!("{why}{note}"));
            }
        }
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
