//! Issue #989 step 3.1: stage S. Each concrete-name selector's series for
//! one read pass are decided here, once: the label cache's answer, the
//! split lookup (statement 1) and #987's re-ask (design part 1 §4.1).

use std::collections::HashMap;

use futures::future::join_all;
use pulsus_clickhouse::ChError;
use pulsus_model::{Fingerprint, LabelSet, Tenant};
use pulsus_promql::{QueryPlan, SelectorId, SelectorSpec};

use super::compiled::CompiledQuery;
use super::exec::MetricsEngine;
use super::grouped::RangeShape;
use super::labels::{FallbackReason, LabelledResolution, MetricGroups, MultiMetricResolution};
use super::matcher::{DataWindow, LabelMatcher};
use super::shape::Candidates;
use crate::logql::error::{ReadError, TooBroadReason};

/// The concrete-name selectors' series for one read pass (design part 1
/// §4.1), by selector.
pub(super) struct SeriesPlans {
    /// Each selector's source, decided once in `first_answers`.
    slots: Vec<Slot>,
    /// The first answer of each selector whose miss a list replaced.
    replaced: HashMap<SelectorId, LabelledResolution>,
    /// Why a miss keeps its lookup inside its read.
    inside: HashMap<SelectorId, &'static str>,
    /// A range node's series that the label cache could not list, looked up.
    numbered: HashMap<SelectorId, super::series_table::SeriesTable>,
    /// The refusal of a selector whose name matchers cannot be evaluated,
    /// raised at its turn.
    refused: HashMap<SelectorId, ReadError>,
}

/// Stage S's decision for one selector.
enum Slot {
    /// A concrete name its matchers accept: what it is read as, the label
    /// cache's answer or the list that replaced its miss.
    Concrete(LabelledResolution),
    /// A concrete name its matchers exclude: an empty answer.
    Excluded,
    /// A concrete name whose matchers cannot be evaluated: refused at its
    /// turn (`SeriesPlans::refused`).
    Refused,
    /// No name and no `__name__` matcher: the label index, in SQL.
    Index,
    /// No name, some `__name__` matcher: the label cache's name walk.
    Cache,
    /// Taken by its read.
    Taken,
}

// A slot is the size of the `Option<LabelledResolution>` it replaces, so
// the pass allocates as before.
const _: () =
    assert!(std::mem::size_of::<Slot>() == std::mem::size_of::<Option<LabelledResolution>>());

impl SeriesPlans {
    /// A concrete selector's naming, before its take.
    fn concrete(&self, id: SelectorId) -> Option<&LabelledResolution> {
        match self.slots.get(id) {
            Some(Slot::Concrete(naming)) => Some(naming),
            _ => None,
        }
    }

    /// Puts `pairs` in place of a concrete selector's miss, kept as its
    /// first answer.
    fn list_in_place(&mut self, id: SelectorId, pairs: Vec<(Fingerprint, LabelSet)>) {
        if let Some(Slot::Concrete(naming)) = self.slots.get_mut(id) {
            let miss = std::mem::replace(
                naming,
                LabelledResolution::Series {
                    pairs,
                    // Statement 1's rows: no cache fact about the metric.
                    whole: false,
                },
            );
            self.replaced.insert(id, miss);
        }
    }

    /// Tests only: what the selector is read as, before any take.
    #[cfg(test)]
    pub(super) fn naming_for_test(&self, id: SelectorId) -> Option<&LabelledResolution> {
        self.concrete(id)
    }

    /// Tests only: a concrete selector's series, taken.
    #[cfg(test)]
    pub(super) fn take_for_test(&mut self, id: SelectorId) -> Option<SelectorSeries<'_>> {
        match std::mem::replace(self.slots.get_mut(id)?, Slot::Taken) {
            Slot::Concrete(naming) => Some(SelectorSeries {
                id,
                naming,
                replaced: &self.replaced,
                inside: &self.inside,
                numbered: None,
            }),
            _ => None,
        }
    }

    /// Tests only: why the cache could not list a selector whose miss a
    /// list replaced.
    #[cfg(test)]
    pub(super) fn replaced_reason_for_test(&self, id: SelectorId) -> Option<&FallbackReason> {
        match self.replaced.get(&id)? {
            LabelledResolution::SqlFallback { reason, .. } => Some(reason),
            LabelledResolution::Series { .. } => None,
        }
    }

    /// Tests only: a pass's series as given.
    #[cfg(test)]
    pub(super) fn from_parts(
        naming: Vec<Option<LabelledResolution>>,
        replaced: HashMap<SelectorId, LabelledResolution>,
        inside: HashMap<SelectorId, &'static str>,
    ) -> Self {
        Self {
            slots: naming
                .into_iter()
                .map(|n| n.map_or(Slot::Taken, Slot::Concrete))
                .collect(),
            replaced,
            inside,
            numbered: HashMap::new(),
            refused: HashMap::new(),
        }
    }
}

/// What a read names, moved out of a selector's resolution: its listed
/// series, or the statement that looks them up.
pub(super) enum Naming {
    Listed(Vec<(Fingerprint, LabelSet)>),
    Lookup(String),
}

impl Naming {
    /// How many series it lists; `None` for a lookup.
    pub(super) fn listed_len(&self) -> Option<usize> {
        match self {
            Naming::Listed(pairs) => Some(pairs.len()),
            Naming::Lookup(_) => None,
        }
    }
}

/// [`Naming`]'s kind and list, borrowed from the selector (P4a2).
pub(super) enum NamingRef<'a> {
    Listed(&'a [(Fingerprint, LabelSet)]),
    Lookup,
}

/// What statement 1 found of a selector's series (issue #980 part 2): judged
/// once, for the read and for its explain note.
pub(super) enum Found {
    /// It failed, or listed nothing or more than the most it may: the
    /// selector keeps its miss.
    Failed(ReadError),
    Nothing,
    Over(u64),
    /// Its series, read as a cache hit's are.
    Listed(Vec<(Fingerprint, LabelSet)>),
}

impl Found {
    fn of(rows: Result<Vec<super::rows::SeriesRow>, ReadError>) -> Self {
        match rows {
            Err(e) => Found::Failed(e),
            Ok(rows) if rows.is_empty() => Found::Nothing,
            Ok(rows) if rows.len() as u64 > SPLIT_LOOKUP_MAX_SERIES => {
                Found::Over(SPLIT_LOOKUP_MAX_SERIES)
            }
            Ok(rows) => Found::Listed(
                rows.into_iter()
                    .map(|row| {
                        (
                            row.fingerprint,
                            crate::canonical_labels::parse_canonical_label_set(&row.labels),
                        )
                    })
                    .collect(),
            ),
        }
    }
}

/// What a selector's explain stage says (issue #980 part 2).
#[derive(Debug, PartialEq)]
pub(super) enum Note<'a> {
    /// Its lookup's stage is already pushed.
    LookupStaged,
    /// The label cache listed this many series.
    Listed(usize),
    /// The read looks its series up inside it.
    Fallback {
        reason: &'a FallbackReason,
        inside: Option<&'static str>,
    },
}

impl Note<'_> {
    /// Tests only: the inside reason a fallback's note carries.
    #[cfg(test)]
    pub(super) fn into_inside(self) -> Option<&'static str> {
        match self {
            Note::Fallback { inside, .. } => inside,
            Note::LookupStaged | Note::Listed(_) => None,
        }
    }
}

/// One concrete-name selector's series, held by its loop iteration.
pub(super) struct SelectorSeries<'s> {
    id: SelectorId,
    naming: LabelledResolution,
    replaced: &'s HashMap<SelectorId, LabelledResolution>,
    inside: &'s HashMap<SelectorId, &'static str>,
    numbered: Option<super::series_table::SeriesTable>,
}

impl SeriesPlans {
    /// Before any take: the selector's first answer's list (the histogram
    /// scope's).
    pub(super) fn basis_listed(&self, id: SelectorId) -> Option<&[(Fingerprint, LabelSet)]> {
        let naming = self.concrete(id)?;
        listed(first_answer(self.replaced.get(&id), naming))
    }
}

impl SeriesPlans {
    /// Why the label cache could not list the selector's series.
    fn reason(&self, id: SelectorId) -> Option<&FallbackReason> {
        match self.concrete(id) {
            Some(LabelledResolution::SqlFallback { reason, .. }) => Some(reason),
            _ => None,
        }
    }
}

impl SelectorSeries<'_> {
    /// Whose series they are.
    pub(super) fn id(&self) -> SelectorId {
        self.id
    }

    /// Issue #989 steps P4a and P4a2: what the naming names, borrowed: a
    /// shape B push's members, or that a statement looks them up.
    pub(super) fn naming_ref(&self) -> NamingRef<'_> {
        match &self.naming {
            LabelledResolution::Series { pairs, .. } => NamingRef::Listed(pairs),
            LabelledResolution::SqlFallback { .. } => NamingRef::Lookup,
        }
    }

    /// Issue #989 step 7: whether the read's list is every series the
    /// label cache holds for the metric (part W); false for a lookup. The
    /// one reader of that fact.
    pub(super) fn naming_whole(&self) -> bool {
        matches!(self.naming, LabelledResolution::Series { whole: true, .. })
    }

    /// The `info()` cap's input: how many series the first answer lists.
    /// An `info()` selector keeps its lookup inside (`split`), so its first
    /// answer is its naming.
    pub(super) fn info_first_answer_len(&self) -> Option<usize> {
        debug_assert!(
            !self.replaced.contains_key(&self.id),
            "an info() selector is never replaced"
        );
        listed(&self.naming).map(<[_]>::len)
    }

    /// What the selector's explain stage says.
    pub(super) fn note(&self) -> Note<'_> {
        let inside = self.inside.get(&self.id).copied();
        match &self.naming {
            LabelledResolution::Series { pairs, .. } => {
                if std::ptr::eq(
                    first_answer(self.replaced.get(&self.id), &self.naming),
                    &self.naming,
                ) {
                    Note::Listed(pairs.len())
                } else {
                    Note::LookupStaged
                }
            }
            // A range node's lookup has its stage already.
            LabelledResolution::SqlFallback { .. } if self.numbered.is_some() => Note::LookupStaged,
            LabelledResolution::SqlFallback { reason, .. } => Note::Fallback { reason, inside },
        }
    }

    /// A range node's series, looked up.
    pub(super) fn take_numbered(&mut self) -> Option<super::series_table::SeriesTable> {
        self.numbered.take()
    }

    /// What the read names, by move.
    pub(super) fn into_naming(self) -> Naming {
        match self.naming {
            LabelledResolution::Series { pairs, .. } => Naming::Listed(pairs),
            LabelledResolution::SqlFallback { sql, .. } => Naming::Lookup(sql),
        }
    }
}

/// A resolution's list, or `None` for a miss.
fn listed(resolution: &LabelledResolution) -> Option<&[(Fingerprint, LabelSet)]> {
    match resolution {
        LabelledResolution::Series { pairs, .. } => Some(pairs),
        LabelledResolution::SqlFallback { .. } => None,
    }
}

/// A selector's first answer: the miss a list replaced, else its naming.
fn first_answer<'a>(
    replaced: Option<&'a LabelledResolution>,
    naming: &'a LabelledResolution,
) -> &'a LabelledResolution {
    replaced.unwrap_or(naming)
}

/// Where a selector's series come from, decided from its name and
/// `__name__` matchers alone (the query path and discovery).
#[derive(Debug, PartialEq)]
pub(super) enum Route<'a> {
    /// A concrete metric name: the label cache's answer.
    Concrete(&'a str),
    /// No name and no `__name__` matcher: the label index, in SQL.
    Index,
    /// No name, some `__name__` matcher: the label cache's name walk.
    Cache,
}

/// The source of a selector or a discovery filter with `name` and
/// `name_matchers`. No regex is compiled.
pub(super) fn route<'a>(name: Option<&'a str>, name_matchers: &[LabelMatcher]) -> Route<'a> {
    match name {
        Some(name) => Route::Concrete(name),
        None if name_matchers.is_empty() => Route::Index,
        None => Route::Cache,
    }
}

/// The name test of a concrete route (the query path and discovery):
/// whether `name_matchers` accept `name`, or the refusal when they cannot
/// be evaluated. Issue #316: an uncompilable `__name__` regex is a
/// malformed request (`400`), not a degraded cache.
pub(super) fn name_accepts(name: &str, name_matchers: &[LabelMatcher]) -> Result<bool, ReadError> {
    super::labels::concrete_name_matches(name_matchers, name).map_err(|reason| {
        super::re2_authority::first_invalid_regex_detail(&[name_matchers]).map_or_else(
            || ReadError::NamelessSelectorUnresolvable {
                reason: format!("{reason:?}"),
            },
            |detail| ReadError::Promql(pulsus_promql::PromqlError::InvalidRegexMatcher { detail }),
        )
    })
}

/// A name-less cache walk's answer, its breaches refused.
#[derive(Debug, PartialEq)]
pub(super) enum MultiAnswer {
    Groups(MetricGroups),
    Unresolvable(FallbackReason),
}

/// The one mapping of a name-less cache walk's breach to its refusal (the
/// query path and discovery).
pub(super) fn multi_answer(
    resolution: MultiMetricResolution,
) -> Result<MultiAnswer, TooBroadReason> {
    match resolution {
        MultiMetricResolution::Groups(groups) => Ok(MultiAnswer::Groups(groups)),
        MultiMetricResolution::Unresolvable { reason } => Ok(MultiAnswer::Unresolvable(reason)),
        MultiMetricResolution::FanoutExceeded { matched, cap } => {
            Err(TooBroadReason::MetricFanout { matched, cap })
        }
        MultiMetricResolution::ScanBudgetExceeded { cap, .. } => {
            Err(TooBroadReason::CacheScan { cap })
        }
    }
}

/// A selector's series, taken at its turn in the read loop.
pub(super) enum Taken<'s, 'a> {
    /// A concrete name: its series, and the name borrowed from the
    /// selector.
    Concrete {
        series: SelectorSeries<'s>,
        name: &'a str,
    },
    /// Its name matchers exclude its concrete name: an empty answer.
    Excluded,
    /// Read through the label index.
    ByIndex(ByIndex),
    /// The label cache's groups.
    Groups(MetricGroups),
}

/// A name-less selector read through the label index: statement 1,
/// rendered once, the series cap, and the window `(lo, hi]` it is read
/// over: a pushed node's reads and its fallback's take all three from here.
#[derive(Debug, PartialEq)]
pub(super) struct ByIndex {
    pub ids_sql: String,
    pub cap: u64,
    pub window: (i64, i64),
    /// Issue #989 step P8a: its series, looked up for a range node.
    pub numbered: Option<super::series_table::SeriesTable>,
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
    /// A selector's series at its turn in the read loop, over `window`:
    /// a concrete selector's naming moved out; a name-less selector's index
    /// statement or cache groups made now; an excluded name; or the
    /// refusal stored for it.
    pub(super) fn take_series<'s, 'a>(
        &self,
        cq: &CompiledQuery<'_>,
        series: &'s mut SeriesPlans,
        id: SelectorId,
        sel: &'a SelectorSpec,
        window: DataWindow,
    ) -> Result<Taken<'s, 'a>, ReadError> {
        let slot = series
            .slots
            .get_mut(id)
            .map(|slot| std::mem::replace(slot, Slot::Taken));
        match slot {
            Some(Slot::Concrete(naming)) => Ok(Taken::Concrete {
                series: SelectorSeries {
                    id,
                    naming,
                    replaced: &series.replaced,
                    inside: &series.inside,
                    numbered: series.numbered.remove(&id),
                },
                name: sel
                    .metric_name
                    .as_deref()
                    .expect("a concrete slot has a name"),
            }),
            Some(Slot::Excluded) => Ok(Taken::Excluded),
            Some(Slot::Refused) => Err(series
                .refused
                .remove(&id)
                .expect("a refused slot keeps its refusal")),
            Some(Slot::Index) => Ok(Taken::ByIndex(ByIndex {
                ids_sql: super::render::series::nameless_ids_query(
                    cq.tenant(),
                    self.series_tables(),
                    &sel.matchers,
                    window,
                ),
                cap: self.limits().cache_max_series(),
                window: (window.start_ms, window.end_ms),
                numbered: series.numbered.remove(&id),
            })),
            Some(Slot::Cache) => self
                .cache_groups(cq.tenant(), sel, window)
                .map(Taken::Groups),
            Some(Slot::Taken) | None => panic!("selector {id} is taken once, after the pass"),
        }
    }

    /// Issue #85 (M6-08c): a selector with `__name__` matchers and no name
    /// resolved from the name-keyed cache, capped by `max_metric_fanout`. A
    /// degraded cache is a named error, never an unbounded scan.
    fn cache_groups(
        &self,
        tenant: &Tenant,
        sel: &SelectorSpec,
        window: DataWindow,
    ) -> Result<MetricGroups, ReadError> {
        let resolution = self.resolver.resolve_multi_metric_in(
            self.access,
            tenant,
            &sel.name_matchers,
            &sel.matchers,
            window,
            self.limits().max_metric_fanout(),
            self.limits().max_cache_scan(),
        );
        // Issue #316: a NON-EMPTY resolution is its own proof that every
        // regex matcher compiled — a group exists only if some metric name
        // passed every name matcher and some series passed every label
        // matcher, and both walks short-circuit on the first matcher that
        // cannot be evaluated. Every other outcome leaves a matcher
        // unproven, and this path has no SQL fallback to learn the verdict
        // from (#85): an uncompilable matcher is a 400 `bad_data` whatever
        // the cache is doing.
        if !matches!(&resolution, MultiMetricResolution::Groups(g) if g.names_len() > 0)
            && let Some(detail) = super::re2_authority::first_invalid_regex_detail(&[
                &sel.name_matchers,
                &sel.matchers,
            ])
        {
            return Err(ReadError::Promql(
                pulsus_promql::PromqlError::InvalidRegexMatcher { detail },
            ));
        }
        let groups = match multi_answer(resolution).map_err(ReadError::QueryTooBroad)? {
            MultiAnswer::Groups(groups) => groups,
            MultiAnswer::Unresolvable(reason) => {
                return Err(ReadError::NamelessSelectorUnresolvable {
                    reason: format!("{reason:?}"),
                });
            }
        };
        // Issue #82 (retroactive re-review, Finding 1): the info()
        // cardinality cap, on the walk's own count, before any statement.
        if sel.info_family
            && let Some(reason) = self.limits().info_bound(groups.series_len() as u64)
        {
            return Err(ReadError::QueryTooBroad(reason));
        }
        Ok(groups)
    }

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
        let mut refused = HashMap::new();
        let slots = plan
            .selectors
            .iter()
            .enumerate()
            .map(
                |(id, sel)| match route(sel.metric_name.as_deref(), &sel.name_matchers) {
                    Route::Index => Slot::Index,
                    Route::Cache => Slot::Cache,
                    Route::Concrete(name) => {
                        // Resolved before the name test, as the read always
                        // was: the resolution registers a tenant the cache has
                        // not seen.
                        let naming = self.resolver.resolve_labelled_in(
                            self.access,
                            tenant,
                            name,
                            &sel.matchers,
                            window_of(sel),
                        );
                        match name_accepts(name, &sel.name_matchers) {
                            Ok(true) => Slot::Concrete(naming),
                            Ok(false) => Slot::Excluded,
                            Err(e) => {
                                refused.insert(id, e);
                                Slot::Refused
                            }
                        }
                    }
                },
            )
            .collect();
        if let Some(hook) = &self.after_resolution {
            hook().await;
        }
        SeriesPlans {
            slots,
            replaced: HashMap::new(),
            inside: HashMap::new(),
            numbered: HashMap::new(),
            refused,
        }
    }

    /// A node's series, numbered as its lookup's rows arrive.
    async fn numbered(
        &self,
        shape: &RangeShape,
        stmt: &super::render::Statement,
    ) -> Result<super::series_table::SeriesTable, ReadError> {
        let mut table = super::series_table::Numbering::new(shape.grouping.as_ref(), 0);
        self.fetch_lookup_each::<super::rows::NodeSeriesRow>(stmt, |row| {
            let labels = row.key.iter().map(|(k, v)| (k.as_str(), v.as_str()));
            table.meet(&row.metric_name, row.fingerprint, labels);
        })
        .await?;
        Ok(table.finish())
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
    pub(super) async fn split(
        &self,
        cq: &CompiledQuery<'_>,
        series: &mut SeriesPlans,
        candidates: &Candidates,
        window_of: impl Fn(&SelectorSpec) -> DataWindow,
        mut explain: Option<&mut super::explain::Trace>,
    ) -> Result<(), ReadError> {
        let (plan, arms, now_ms) = (&cq.plan, &cq.route.arms, cq.now_ms);
        let mut lookups: Vec<(SelectorId, super::render::Statement)> = Vec::new();
        let mut node_lookups: Vec<(SelectorId, super::render::Statement)> = Vec::new();
        for (id, sel) in plan.selectors.iter().enumerate() {
            // Issue #989 step P8a: a range node's series are looked up
            // whatever their number, but where the label cache lists them.
            let node = candidates.range_owner(id);
            if let (Some(shape), Some(Slot::Index)) = (node, series.slots.get(id)) {
                let r_sql = super::render::series::nameless_resolution_query(
                    cq.tenant(),
                    self.series_tables(),
                    &sel.matchers,
                    window_of(sel),
                    self.limits().cache_max_series(),
                );
                let stmt = super::render::node_lookup(cq, &r_sql, true, shape.grouping.as_ref());
                if let Some(trace) = explain.as_mut() {
                    trace.lookup(id, &stmt);
                }
                node_lookups.push((id, stmt));
                continue;
            }
            let Some(LabelledResolution::SqlFallback { .. }) = series.concrete(id) else {
                continue;
            };
            let Some(name) = sel.metric_name.as_deref() else {
                continue;
            };
            if sel.info_family {
                series.inside.insert(id, "info()");
                continue;
            }
            if node.is_none() && candidates.owns_raw_side(id, arms) {
                series.inside.insert(id, "pushed raw aggregate");
                continue;
            }
            let window = window_of(sel);
            // Issue #980 part 3: a stale miss whose window ends after now
            // is asked again at now. A list of 1 to
            // min(`PULSUS_CACHE_MAX_SERIES`, 256) series is read as
            // statement 1's would be; a range node's series, up to that
            // cap, are numbered where the cache holds them, as its lookup's.
            if window.end_ms > now_ms
                && let Some(LabelledResolution::SqlFallback {
                    reason: super::labels::FallbackReason::StaleCache { .. },
                    ..
                }) = series.concrete(id)
            {
                let as_of_now = DataWindow {
                    start_ms: window.start_ms,
                    end_ms: now_ms,
                };
                let cap = self.resolver.config.cache_max_series;
                let found = if let Some(shape) = node {
                    let table = self.resolver.resident_each_upto(
                        self.access,
                        cq.tenant(),
                        name,
                        &sel.matchers,
                        as_of_now,
                        REASK_MAX_CANDIDATES,
                        usize::try_from(cap).unwrap_or(usize::MAX),
                        |index, ids| {
                            let mut table = super::series_table::Numbering::new(
                                shape.grouping.as_ref(),
                                ids.len(),
                            );
                            for &series in ids {
                                let labels = index.label_pairs(series);
                                table.meet("", index.fingerprint(series), labels);
                            }
                            table.finish()
                        },
                    );
                    table.map(|table| {
                        let found = table.len();
                        series.numbered.insert(id, table);
                        found
                    })
                } else {
                    let pairs = self.resolver.resident_list_upto(
                        self.access,
                        cq.tenant(),
                        name,
                        &sel.matchers,
                        as_of_now,
                        REASK_MAX_CANDIDATES,
                        usize::try_from(cap.min(SPLIT_LOOKUP_MAX_SERIES)).unwrap_or(usize::MAX),
                    );
                    pairs.map(|pairs| {
                        let found = pairs.len();
                        series.list_in_place(id, pairs);
                        found
                    })
                };
                if let Some(found) = found {
                    if let Some(trace) = explain.as_mut() {
                        trace.listed_as_of_now(found);
                    }
                    continue;
                }
            }
            if let Some(shape) = node {
                let r_sql = super::render::series::historical_resolution_query(
                    cq.tenant(),
                    &self.config.series_table,
                    &self.config.labels_table,
                    name,
                    window,
                    &sel.matchers,
                );
                let stmt = super::render::node_lookup(cq, &r_sql, false, shape.grouping.as_ref());
                if let Some(trace) = explain.as_mut() {
                    trace.lookup(id, &stmt);
                }
                node_lookups.push((id, stmt));
                continue;
            }
            let held = self.resolver.resident_count_upto(
                self.access,
                cq.tenant(),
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
                    cq.tenant(),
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
            let stmt = super::render::split_lookup(
                cq,
                &self.config.series_table,
                &self.config.labels_table,
                name,
                window,
                &sel.matchers,
                SPLIT_LOOKUP_MAX_SERIES,
            );
            // Issue #914 (D8): the stage, with its statement, before the
            // statement is sent; its note, which the rows decide, after.
            if let Some(trace) = explain.as_mut() {
                trace.lookup(id, &stmt);
            }
            lookups.push((id, stmt));
        }
        if lookups.is_empty() && node_lookups.is_empty() {
            return Ok(());
        }
        // Issue #989 step 6.4a: the lookup phase, checked before any of it
        // is sent.
        let phase = lookups.iter().chain(&node_lookups).map(|(_, stmt)| stmt);
        super::render::check::phase(phase, cq)?;
        // Issue #914: the lookups' rows decide what each selector sends.
        self.lead();
        let (answers, tables) = futures::future::join(
            join_all(
                lookups
                    .iter()
                    .map(|(_, stmt)| self.fetch_lookup::<super::rows::SeriesRow>(stmt)),
            ),
            join_all(node_lookups.iter().map(|(id, stmt)| {
                let shape = candidates.range_owner(*id).expect("a node's lookup");
                self.numbered(shape, stmt)
            })),
        )
        .await;
        for ((id, _), table) in node_lookups.into_iter().zip(tables) {
            let table = table?;
            if let Slot::Index = series.slots[id] {
                super::exec::within_cardinality(
                    table.len() as u64,
                    self.limits().cache_max_series(),
                )?;
            }
            if let Some(trace) = explain.as_mut() {
                trace.numbered(id, series.reason(id), table.len());
            }
            series.numbered.insert(id, table);
        }
        // An explain-only run stops at the lookups. A lookup that fails, or
        // finds no series, keeps the miss: the read then fails, charges and
        // refuses as before the lookup, in selector order.
        let mut listed = Vec::with_capacity(lookups.len());
        for ((id, _), rows) in lookups.into_iter().zip(answers) {
            match rows {
                Err(ReadError::Clickhouse(ChError::NotSent)) => {
                    return Err(ReadError::Clickhouse(ChError::NotSent));
                }
                rows => listed.push((id, rows)),
            }
        }
        // What each found is judged once every lookup's statement is dropped.
        for (id, rows) in listed {
            let found = Found::of(rows);
            if let Some(trace) = explain.as_mut() {
                let Some(LabelledResolution::SqlFallback { reason, .. }) = series.concrete(id)
                else {
                    unreachable!("a selector is looked up in place of a miss");
                };
                trace.looked_up(id, reason, &found);
            }
            if let Found::Listed(pairs) = found {
                series.list_in_place(id, pairs);
            }
        }
        Ok(())
    }
}

/// Tests only: stage S of one request, as its read runs it.
#[cfg(test)]
impl MetricsEngine {
    /// `expr` over `params`, compiled, then stage S's two calls over the
    /// compiled plan and route.
    pub(super) async fn series_for(
        &self,
        tenant: &Tenant,
        expr: &pulsus_promql::parser::Expr,
        params: &super::exec::MetricQueryParams,
    ) -> Result<SeriesPlans, ReadError> {
        Ok(self.series_for_plan(tenant, expr, params).await?.1)
    }

    /// [`Self::series_for`], with the compiled plan its selectors are read
    /// from.
    pub(super) async fn series_for_plan(
        &self,
        tenant: &Tenant,
        expr: &pulsus_promql::parser::Expr,
        params: &super::exec::MetricQueryParams,
    ) -> Result<(QueryPlan, SeriesPlans), ReadError> {
        let whole = self.compile_whole(expr, params);
        let front = self.compile_front(
            tenant,
            expr,
            &whole,
            params,
            super::compiled::MemoryMode::Off,
        );
        let compiled = self.compile(params, tenant, front.planned?);
        let (plan, route) = (&compiled.plan, &compiled.route);
        let candidates = Candidates::new(super::grouped::node_verdicts(
            plan,
            &plan.params,
            self.push,
            &route.arms,
        ));
        let window_of =
            |sel: &SelectorSpec| super::exec::series_window(&compiled, &candidates, sel);
        let mut series = self.first_answers(tenant, plan, &window_of).await;
        self.split(&compiled, &mut series, &candidates, &window_of, None)
            .await?;
        Ok((compiled.plan, series))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    /// `src` cut at its first `#[cfg(test)]` line followed by a `mod` line;
    /// comment lines left out.
    fn product(src: &str) -> String {
        let mut out = String::new();
        let mut prev = "";
        for line in src.lines() {
            let trimmed = line.trim_start();
            if prev.starts_with("#[cfg(test)]") && trimmed.starts_with("mod ") {
                break;
            }
            prev = trimmed;
            if !trimmed.starts_with("//") {
                out.push_str(line);
                out.push('\n');
            }
        }
        out
    }

    /// `src` without comment lines and without any item that follows a
    /// `#[cfg(test)]` attribute (at any indentation): each such item is
    /// skipped to the end of its braces, or of its line for a field or a
    /// statement (its `,` or `;`), and the scan carries on after it.
    pub(crate) fn without_tests(src: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut skipping = false;
        // Within a skipped item: its brace depth, whether a brace opened,
        // and its parenthesis depth (a signature's parameters end in `,`).
        let (mut depth, mut opened, mut parens) = (0i64, false, 0i64);
        for line in src.lines() {
            let trimmed = line.trim();
            if skipping {
                let count = |c: char| line.matches(c).count() as i64;
                opened |= count('{') > 0;
                depth += count('{') - count('}');
                parens += count('(') - count(')');
                let braced_end = opened && depth <= 0;
                // A field, a struct literal's entry or a statement ends at
                // its `,` or `;` when no brace opened.
                let line_end =
                    !opened && parens <= 0 && (trimmed.ends_with(';') || trimmed.ends_with(','));
                if braced_end || line_end {
                    skipping = false;
                }
                continue;
            }
            if trimmed.starts_with("#[cfg(test)]") {
                (skipping, depth, opened, parens) = (true, 0, false, 0);
                continue;
            }
            if !trimmed.starts_with("//") {
                out.push(line.to_string());
            }
        }
        out
    }

    /// The scan skips a test-only item, field or statement, and keeps every
    /// production line after it.
    #[test]
    fn the_scan_keeps_what_follows_a_test_item() {
        let src = "struct S {
    #[cfg(test)]
    a: u8,
    b: LabelledResolution::Kept,
}
fn f() {
    #[cfg(test)]
    if x {
        y();
    }
    #[cfg(test)]
    probe::CALLS.with(|c| c.set(1));
    kept_after_statement();
}
#[cfg(test)]
mod tests {
    gone();
}
";
        let kept = without_tests(src).join("\n");
        for line in ["b: LabelledResolution::Kept,", "kept_after_statement();"] {
            assert!(kept.contains(line), "`{line}` dropped:\n{kept}");
        }
        for line in ["a: u8,", "y();", "probe::CALLS", "gone();"] {
            assert!(!kept.contains(line), "`{line}` kept:\n{kept}");
        }
    }

    /// The lines of the block that starts at `lines[at]`, to its closing
    /// brace.
    pub(crate) fn block(lines: &[String], at: usize) -> &[String] {
        let (mut depth, mut opened) = (0i64, false);
        for (i, line) in lines.iter().enumerate().skip(at) {
            let (opens, closes) = (
                line.matches('{').count() as i64,
                line.matches('}').count() as i64,
            );
            opened |= opens > 0;
            depth += opens - closes;
            if opened && depth <= 0 {
                return &lines[at..=i];
            }
        }
        &lines[at..]
    }

    /// The first line at or after `from` that `hit` accepts.
    pub(crate) fn find(lines: &[String], from: usize, hit: impl Fn(&str) -> bool) -> Option<usize> {
        (from..lines.len()).find(|&i| hit(lines[i].trim()))
    }

    pub(crate) fn count(lines: &[String], token: &str) -> usize {
        lines.iter().map(|l| l.matches(token).count()).sum()
    }

    /// The product files of `metrics/` and its subdirectories, by path
    /// from `metrics/`: every `.rs` file except those `mod.rs` declares
    /// under `#[cfg(test)]`.
    pub(crate) fn metrics_product() -> Vec<(String, Vec<String>)> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/metrics");
        let modrs = std::fs::read_to_string(dir.join("mod.rs")).expect("mod.rs");
        let mut test_mods = Vec::new();
        let mut cfg_test = false;
        for line in modrs.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("#[cfg(test)]") {
                cfg_test = true;
            } else if cfg_test && trimmed.starts_with("#[") {
                // another attribute on the same item
            } else {
                if cfg_test
                    && let Some(name) = trimmed
                        .strip_prefix("mod ")
                        .or_else(|| trimmed.strip_prefix("pub(crate) mod "))
                {
                    test_mods.push(format!("{}.rs", name.trim_end_matches(';')));
                }
                cfg_test = false;
            }
        }
        // Issue #989 step 6.3b: the walk descends into `render/`; a file
        // below `metrics/` is named by its path from there.
        let mut names = Vec::new();
        let mut dirs = vec![String::new()];
        while let Some(sub) = dirs.pop() {
            for entry in std::fs::read_dir(dir.join(&sub)).expect("read_dir") {
                let path = entry.expect("entry").path();
                let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                let name = format!("{sub}{name}");
                if path.is_dir() {
                    dirs.push(format!("{name}/"));
                } else if path.extension().is_some_and(|x| x == "rs") {
                    names.push(name);
                }
            }
        }
        let mut files: Vec<(String, Vec<String>)> = names
            .into_iter()
            .filter(|name| !test_mods.contains(name))
            .map(|name| {
                let text = std::fs::read_to_string(dir.join(&name)).expect("read");
                (name, without_tests(&text))
            })
            .collect();
        files.sort();
        files
    }

    /// The accessors of a selector's series, as its consumers call them.
    const ACCESSORS: [&str; 5] = [
        "info_first_answer_len(",
        ".note(",
        "basis_listed(",
        "naming_ref(",
        "naming_whole(",
    ];

    /// **S3-8 (U3-2)**: each consumer of a selector's series reads one
    /// field, through one owner: the first-answer choice and the listed read
    /// are written once in this file, and every consumer in `read_selectors`
    /// calls its own accessor and no other.
    #[test]
    fn each_consumer_reads_one_field_through_its_owner() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let mut failures = Vec::new();
        for (name, lines) in &files {
            let times = count(lines, "LabelledResolution::");
            if times > 0 && !["series.rs", "labels.rs", "promql_recent.rs"].contains(&name.as_str())
            {
                failures.push(format!("{name}: `LabelledResolution::` {times}"));
            }
        }
        // series.rs: the two choices, each written once, and every accessor
        // goes through them.
        let series = file("series.rs");
        for token in ["fn first_answer<", "fn listed("] {
            if count(series, token) != 1 {
                failures.push(format!("series.rs: `{token}` {}", count(series, token)));
            }
        }
        for (accessor, calls) in [
            (
                "fn basis_listed(&self, id: SelectorId)",
                &["first_answer(", "listed("][..],
            ),
            ("fn naming_ref(", &[][..]),
            ("fn info_first_answer_len(", &["listed("][..]),
            ("fn note(", &["first_answer("][..]),
        ] {
            match find(series, 0, |l| l.contains(accessor)) {
                None => failures.push(format!("series.rs: no `{accessor}`")),
                Some(at) => {
                    let body = block(series, at);
                    for call in calls {
                        if count(&body[1..], call) == 0 {
                            failures
                                .push(format!("series.rs: `{accessor}` does not call `{call}`"));
                        }
                    }
                }
            }
        }
        // exec.rs: no map read, the threshold compared once, one refusal.
        let exec = file("exec.rs");
        for (token, want) in [
            (".replaced(", 0),
            (".inside(", 0),
            ("take_naming(", 0),
            // Step 6.2a: the threshold is compared inside `names::side_form`.
            ("SERIES_IDS_KNOWN_ABOVE", 0),
            ("RAW_LISTED_AT_MOST", 0),
            ("RAW_JOIN_LISTED_AT_MOST", 0),
            ("TooBroadReason::InfoCardinality {", 1),
        ] {
            if count(exec, token) != want {
                failures.push(format!(
                    "exec.rs: `{token}` {}, want {want}",
                    count(exec, token)
                ));
            }
        }
        let names = file("render/names.rs");
        let side_form = find(names, 0, |l| l.starts_with("pub fn side_form("))
            .map_or(&[][..], |at| block(names, at));
        for threshold in [
            "SERIES_IDS_KNOWN_ABOVE",
            "RAW_LISTED_AT_MOST",
            "RAW_JOIN_LISTED_AT_MOST",
        ] {
            if count(side_form, threshold) != 1 {
                failures.push(format!(
                    "names.rs: `{threshold}` {} in `fn side_form`, want 1",
                    count(side_form, threshold)
                ));
            }
        }
        // Each consumer's block calls its own accessor once and no other
        // (step 4.1: the consumers sit in `Trace::series`, `choose`,
        // `level_side` and the read loop's `Shape` arms; step 4.2: the raw
        // range and join arms read through `concrete_raw_side`, and call no
        // accessor themselves).
        let shape = file("shape.rs");
        let explain = file("explain.rs");
        let start =
            find(exec, 0, |l| l.starts_with("async fn read_selectors(")).expect("read_selectors");
        let in_exec =
            |anchor: &str| find(exec, start, |l| l.starts_with(anchor)).map(|at| (exec, at));
        // A consumer's block: its file's lines and where it starts.
        type Block<'a> = Option<(&'a Vec<String>, usize)>;
        let consumers: [(&str, Block<'_>, &[&str]); 7] = [
            (
                "info cap",
                in_exec("if sel.info_family"),
                &["info_first_answer_len("],
            ),
            (
                "explain",
                find(explain, 0, |l| l.starts_with("pub(super) fn series("))
                    .map(|at| (explain, at)),
                &[".note("],
            ),
            (
                "grouped instant",
                find(shape, 0, |l| l.starts_with("pub(super) fn choose")).map(|at| (shape, at)),
                &["naming_ref("],
            ),
            (
                "level side",
                find(exec, 0, |l| l.starts_with("fn level_side(")).map(|at| (exec, at)),
                // Issue #989 step P9: part W's fact, for its raw push. Step
                // 9b-3: the count is `Naming::listed_len`'s.
                &["naming_whole("],
            ),
            (
                "raw side",
                find(exec, 0, |l| l.starts_with("fn concrete_raw_side(")).map(|at| (exec, at)),
                // Issue #989 step 7: part W's fact.
                &["naming_whole("],
            ),
            // The arms themselves read no accessor.
            ("range side", in_exec("Shape::RawRange {"), &[]),
            ("join side", in_exec("Shape::RawJoinSide {"), &[]),
        ];
        for (consumer, at, own) in consumers {
            let Some((lines, at)) = at else {
                failures.push(format!("no {consumer} block"));
                continue;
            };
            let body = block(lines, at);
            for accessor in ACCESSORS {
                let (got, want) = (count(body, accessor), usize::from(own.contains(&accessor)));
                if got != want {
                    failures.push(format!("{consumer}: `{accessor}` {got}, want {want}"));
                }
            }
        }
        assert!(failures.is_empty(), "S3-8:\n{}", failures.join("\n"));
    }

    /// B10 (review note 3): an excluded name carries nothing. With a field,
    /// `Slot::Excluded` is no longer a unit value and this does not build.
    #[test]
    fn the_excluded_slot_has_no_fields() {
        let slot = super::Slot::Excluded;
        assert!(matches!(slot, super::Slot::Excluded));
    }

    /// **S3-11**: each name-less decision has one owner: the route, the
    /// name test, the cache walk and its refusals, statement 1 and the
    /// series count live in this file; exec.rs reads them.
    #[test]
    fn stage_s_owns_the_name_less_decisions() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let mut failures = Vec::new();
        let exec = file("exec.rs");
        let series = file("series.rs");
        for (token, want) in [
            ("concrete_name_matches(", 0),
            ("fn resolve_multi(", 0),
            ("fn invalid_name_matcher_error", 0),
            ("fn resolves_through_the_label_index", 0),
            ("fn takes_plain_discovery_route", 0),
            ("nameless_ids_query(", 0),
            ("MultiMetricResolution::", 0),
            ("TooBroadReason::CacheScan {", 0),
            (".series.len()).sum()", 0),
            ("name_matchers.is_empty()", 0),
            ("resolve_multi_metric_in(", 1),
            ("TooBroadReason::MetricFanout {", 1),
        ] {
            if count(exec, token) != want {
                failures.push(format!(
                    "exec.rs: `{token}` {}, want {want}",
                    count(exec, token)
                ));
            }
        }
        // exec.rs's one walk is discovery's, and its one fan-out refusal is
        // the probe's bound.
        for (owner, token) in [
            ("fn discovery_multi_query(", "resolve_multi_metric_in("),
            ("fn probe_fanout_bound(", "TooBroadReason::MetricFanout {"),
        ] {
            let inside =
                find(exec, 0, |l| l.contains(owner)).map_or(0, |at| count(block(exec, at), token));
            if inside != 1 {
                failures.push(format!(
                    "exec.rs: `{token}` {inside} inside `{owner}`, want 1"
                ));
            }
        }
        for (token, want) in [
            ("resolve_multi_metric_in(", 1),
            ("concrete_name_matches(", 1),
            ("nameless_ids_query(", 1),
            ("MetricFanout {", 1),
            ("CacheScan {", 1),
            ("name_matchers.is_empty()", 1),
            (".series.len()", 0),
        ] {
            if count(series, token) != want {
                failures.push(format!(
                    "series.rs: `{token}` {}, want {want}",
                    count(series, token)
                ));
            }
        }
        for (name, lines) in &files {
            let times = count(lines, "MultiMetricResolution::");
            if times > 0 && !["series.rs", "labels.rs"].contains(&name.as_str()) {
                failures.push(format!("{name}: `MultiMetricResolution::` {times}"));
            }
        }
        assert!(failures.is_empty(), "S3-11:\n{}", failures.join("\n"));
    }

    /// **S3-15**: the cache walk's answers mapped to their refusals, and
    /// each route.
    #[test]
    fn the_walk_answer_and_the_route_are_decided_once() {
        use super::super::labels::{FallbackReason, MetricGroups, MultiMetricResolution};
        use super::super::matcher::{LabelMatcher, MatchOp};
        use super::{MultiAnswer, Route, multi_answer, route};
        use crate::logql::error::TooBroadReason;
        assert_eq!(
            multi_answer(MultiMetricResolution::FanoutExceeded {
                matched: 1001,
                cap: 1000
            }),
            Err(TooBroadReason::MetricFanout {
                matched: 1001,
                cap: 1000
            })
        );
        assert_eq!(
            multi_answer(MultiMetricResolution::ScanBudgetExceeded {
                examined: 5,
                cap: 4
            }),
            Err(TooBroadReason::CacheScan { cap: 4 })
        );
        match multi_answer(MultiMetricResolution::Groups(MetricGroups::default())) {
            Ok(MultiAnswer::Groups(g)) => assert_eq!(g.series_len(), 0),
            other => panic!("empty groups: {other:?}"),
        }
        assert_eq!(
            multi_answer(MultiMetricResolution::Unresolvable {
                reason: FallbackReason::OutOfWindow
            }),
            Ok(MultiAnswer::Unresolvable(FallbackReason::OutOfWindow))
        );
        let name = |op: MatchOp, value: &str| LabelMatcher {
            key: "__name__".to_string(),
            op,
            value: value.to_string(),
        };
        assert_eq!(route(Some("m"), &[]), Route::Concrete("m"));
        assert_eq!(route(None, &[]), Route::Index);
        assert_eq!(route(None, &[name(MatchOp::Re, "a")]), Route::Cache);
        assert_eq!(
            route(Some("m"), &[name(MatchOp::Neq, "m")]),
            Route::Concrete("m")
        );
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
            let (in_exec, in_series) = (exec.matches(call).count(), series.matches(call).count());
            if (in_exec, in_series) != (0, 1) {
                failures.push(format!(
                    "`{call}`: exec.rs {in_exec}, series.rs {in_series}; want 0 and 1"
                ));
            }
        }
        for token in ["fn split_lookups", "originals"] {
            let in_exec = exec.matches(token).count();
            if in_exec != 0 {
                failures.push(format!("exec.rs: `{token}` {in_exec}, want 0"));
            }
        }
        assert!(failures.is_empty(), "S3-2:\n{}", failures.join("\n"));
    }
}
