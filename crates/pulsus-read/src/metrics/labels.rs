//! [`LabelCache`]: the resident, time-aware label cache and its
//! synchronous, pure [`SeriesResolver::resolve`] — docs/architecture.md
//! §5.2. [`LabelCache::refresh`] (async, ClickHouse-touching) lives in
//! [`super::refresh`]; the index itself in [`super::promql_label_index`];
//! this module owns the resolver contract, its gates, and the bounded
//! compiled-regex cache.
//!
//! **Purity is deliberate** (architect plan): `resolve` never awaits and
//! never talks to ClickHouse — it reads the tenant's [`LabelIndex`] under
//! its read lock, held for the call and never across an `.await`, and
//! every degradation (cold, stale, out-of-window, over-cardinality,
//! unsupported regex) is a data-driven branch returning
//! [`Resolution::SqlFallback`] — never a wrong result, never a panic.
//! [`resolve_over`] is the pure algorithmic core, factored out of
//! [`LabelCache`] itself so it is unit-testable against a hand-built
//! [`LabelIndex`] with no `ChClient`/network dependency at all — only
//! [`LabelCache::new`]/[`LabelCache::refresh`] need a ClickHouse connection.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use pulsus_clickhouse::ChClient;
use pulsus_model::{Fingerprint, LabelSet, Tenant};
use pulsus_promql::re2_pattern_to_rust;
use regex::Regex;

use super::charge::within_cap;
use super::matcher::{DataWindow, LabelMatcher, MatchOp};
use super::promql_label_index::LabelIndex;
use super::re2_authority::{first_matcher_requiring_re2_authority, pattern_requires_re2_authority};
use super::stats::{CacheMetrics, CacheMetricsSnapshot};

/// The documented staleness constant (task-manager resolution #2 on issue
/// #30): a warm cache older than `staleness_multiplier * ttl` degrades to
/// the SQL path, following the writer's "documented constant until a
/// deployment needs to tune it" precedent (`WriterRuntime`'s own constants).
/// Promote to a dedicated `PULSUS_CACHE_STALENESS` env var only if a
/// deployment needs to tune it independently of `PULSUS_CACHE_TTL`.
pub const DEFAULT_STALENESS_MULTIPLIER: u32 = 3;

/// The bounded compiled-regex cache's capacity (architect plan amendment
/// §1: "bounded compiled-regex cache" — a documented constant, same
/// precedent as every other hand-rolled cap in this workspace, e.g. #9's
/// spool dir/LRU cap). Once full, a *new* pattern is never admitted (no
/// eviction policy) — [`resolve_over`] maps that to
/// [`FallbackReason::RegexUnsupported`], never a panic or a wrong result.
const REGEX_CACHE_CAPACITY: usize = 4_096;

/// Owned, `EngineConfig`-style construction parameters for a [`LabelCache`]
/// (mirrors `logql::EngineConfig`'s "owned `String`s/values, no borrowed
/// lifetime on the engine itself" shape).
#[derive(Debug, Clone)]
pub struct LabelCacheConfig {
    /// `CLICKHOUSE_DB` — carried through for parity with `EngineConfig`;
    /// the sweep SQL itself does not table-prefix (the connection's default
    /// database resolves the unqualified `series_table` name).
    pub db: String,
    /// `metric_series` (or its `_dist`-suffixed wrapper — cluster-aware
    /// resolution lives in the server's config wiring, not here).
    pub series_table: String,
    /// `metric_labels` (or its `_dist`-suffixed wrapper), one row per
    /// series, which the label cache's start-up build reads (issue #880).
    pub labels_table: String,
    /// `PULSUS_CACHE_WINDOW`, milliseconds — bounds cache *residency*
    /// (reading 1, task-manager resolution #1 on issue #30).
    pub window_ms: i64,
    /// `PULSUS_CACHE_MAX_SERIES` — the **per-selector** guard (reading 1):
    /// an in-process match exceeding this falls back to the SQL/JOIN
    /// sub-query, never a resident-cache size cap.
    pub cache_max_series: u64,
    /// `PULSUS_CACHE_TTL` — how often a pass runs.
    pub ttl: Duration,
    /// See [`DEFAULT_STALENESS_MULTIPLIER`].
    pub staleness_multiplier: u32,
    /// Issue #398: `reader.promql_read_max_memory_bytes` — the same
    /// `max_memory_usage` ceiling (throw-not-spill) every request-path
    /// metrics read carries, applied to the label cache's statements too
    /// ([`super::refresh::sweep_settings`]). They are not on any request
    /// path and their failure never becomes an HTTP status, so they are
    /// bounded here rather than exempted: an exemption would leave one
    /// unbounded metrics read competing for server memory, which is the
    /// carve-out shape #398 exists to remove. A failed pass warns and the
    /// cache keeps answering from what it holds.
    pub read_max_memory_bytes: u64,
    /// `metric_landing` (or its `_dist`-suffixed wrapper), whose kind-2
    /// rows — the series registrations — every pass after the build reads
    /// (issue #880).
    pub landing_table: String,
    /// How far before its watermark a feed starts reading, and how far behind the pass its
    /// settled slice runs (issues #880, #913): `CLAIM_INSERT_BOUND + PULSUS_QUERY_TIMEOUT + 60 s`,
    /// the bound on how late a registration becomes readable after the writer stamps it.
    pub feed_overlap_ms: i64,
}

/// Why a query degraded to the SQL/JOIN fallback — explain-friendly (#31's
/// `X-Pulsus-Explain`). Pattern value/regex text is deliberately never
/// carried here (architect plan amendment §1: "kept OUT of the reason" to
/// keep explain output injection-free) — only structural facts (a label
/// key, a match count, an age).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FallbackReason {
    /// No successful sweep yet.
    ColdCache,
    /// `window.end_ms > snapshot.sweep_time_ms + staleness_threshold_ms`
    /// (code-review round-2 fix: this **replaces** a wall-clock-only
    /// staleness check) — the query's upper edge reaches far enough past
    /// the cache's last sweep that a series whose first activity falls in
    /// that gap could be invisible to the cache. `age_ms =
    /// window.end_ms.saturating_sub(snapshot.sweep_time_ms)`, i.e. how far
    /// past the sweep the query's own end reaches — not wall-clock age.
    StaleCache { age_ms: u64 },
    /// `window.start_ms < snapshot.covered_from_ms` — the query reaches
    /// further back than the cache's covered window (docs/architecture.md
    /// §5.2's correctness rule, never an optimization).
    OutOfWindow,
    /// The in-process match exceeded `cache_max_series` (a per-selector
    /// guard, not a resident-cache cap — reading 1).
    OverCardinality { matched: usize, cap: u64 },
    /// A `Re`/`Nre` matcher's pattern could not be evaluated in-process:
    /// the Rust `regex` crate could not compile it, the bounded
    /// compiled-regex cache had no room to admit a new pattern, or (issue
    /// #309) the pattern uses syntax whose Rust-vs-RE2 acceptance is
    /// undecidable here, so the storage engine's RE2 — the authority, per
    /// #280 — must return the verdict
    /// ([`super::re2_authority`]). `key` is the offending matcher's label
    /// key; the pattern/value is deliberately omitted (architect plan
    /// amendment §1).
    RegexUnsupported { key: String },
    /// A `Re`/`Nre` matcher's pattern is past the regex compile memory
    /// ceiling (issue #291's budget): compiling it here could allocate
    /// more than the ceiling. `detail` is the budget's refusal, without
    /// the pattern.
    RegexTooLarge { key: String, detail: String },
}

/// TEST SEAM (issue #917): every pattern [`RegexCache::compiled`]
/// compiled, kept or not.
#[doc(hidden)]
pub static REGEX_COMPILES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Why [`RegexCache::compiled`] gave no compiled pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Uncompiled {
    /// Only the storage engine's RE2 can decide it (issue #309), or the
    /// engine refused it: the storage path answers.
    Unsupported,
    /// Past the compile memory ceiling: the budget's refusal.
    TooLarge(String),
}

impl Uncompiled {
    /// The fallback reason for matcher `key`.
    pub(crate) fn reason(self, key: &str) -> FallbackReason {
        match self {
            Uncompiled::Unsupported => FallbackReason::RegexUnsupported {
                key: key.to_string(),
            },
            Uncompiled::TooLarge(detail) => FallbackReason::RegexTooLarge {
                key: key.to_string(),
                detail,
            },
        }
    }
}

/// [`pulsus_re2::compile_user_regex_anchored`]'s refusal, as [`Uncompiled`].
fn uncompiled(error: pulsus_re2::RegexCompileError) -> Uncompiled {
    match error {
        e @ pulsus_re2::RegexCompileError::TooLarge { .. } => Uncompiled::TooLarge(e.to_string()),
        pulsus_re2::RegexCompileError::Engine(_) => Uncompiled::Unsupported,
    }
}

/// Either fully answered in-process, or an injection-safe `metric_series`
/// sub-query for the caller (issue #31) to inline as
/// `fingerprint IN ( <sql> )`.
#[derive(Debug, Clone, PartialEq)]
pub enum Resolution {
    /// Sorted, deduped fingerprints, fully answered from the current
    /// snapshot (§2.3 fast path).
    Fingerprints(Vec<Fingerprint>),
    /// `sql` is the un-doubled, injection-safe `metric_series` sub-query
    /// (see [`super::sql`]'s placeholder-doubling contract) with
    /// bucket-floored bounds; `reason` names why the cache degraded.
    SqlFallback { sql: String, reason: FallbackReason },
}

/// [`LabelCache::resolve_labelled`]'s result — like [`Resolution`], but
/// carries each matched fingerprint's resolved [`LabelSet`], not just the
/// bare fingerprint. Originally added for issue #31's `count`/`group`
/// cache-only fast path (task-manager resolution #2 on issue #31, since
/// removed — issue #33 architect adjudication, bucket-granularity cache
/// resolution cannot reproduce PromQL's exact 5-minute lookback), it is
/// now the ordinary fetch path's own label-hydration mechanism
/// (`pulsus-read`'s `MetricsEngine::query_inner`): every fetched selector
/// needs each matched series' labels to build its final `(labels,
/// samples)` pair for the evaluator, not just fingerprints. On the SQL/
/// out-of-window path this returns the identical [`FallbackReason`] and
/// sub-query [`Resolution::resolve`] would, so `count`/`group` historical
/// variants route through `metric_series` exactly like any other query.
#[derive(Debug, Clone, PartialEq)]
pub enum LabelledResolution {
    /// Sorted by fingerprint, fully answered from the current snapshot.
    /// `whole`: the matchers selected every series the snapshot holds for
    /// the metric (issue #989 part W). A raw read names a list in place of
    /// its lookup only then: a list that leaves out some of a metric's IDs
    /// makes every shard read the granules where they sit.
    Series {
        pairs: Vec<(Fingerprint, LabelSet)>,
        whole: bool,
    },
    /// Identical contract to [`Resolution::SqlFallback`].
    SqlFallback { sql: String, reason: FallbackReason },
}

/// One matched metric's series set from a multi-metric resolution
/// (issue #85, M6-08c): the metric name plus its matcher-passing
/// `(fingerprint, labels)` pairs, sorted by fingerprint.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricSeriesGroup {
    pub metric_name: String,
    pub series: Vec<(Fingerprint, LabelSet)>,
}

/// [`LabelCache::resolve_multi_metric`]'s result (issue #85, M6-08c) —
/// the name-less/regex-`__name__` selector resolution. There is no SQL
/// fallback variant: a query looks up what the cache cannot answer before
/// it asks for the walk (`cache_or_lookup`). Issue #989 step 3.3: the groups
/// and their series count, counted by what built them.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MetricGroups {
    groups: Vec<MetricSeriesGroup>,
    series: usize,
}

impl MetricGroups {
    /// The groups of a lookup's rows, which come each series once, by name and
    /// then ID, as the walk's groups do.
    pub(super) fn of(rows: Vec<super::rows::SeriesRow>) -> Self {
        let series = rows.len();
        let mut groups: Vec<MetricSeriesGroup> = Vec::new();
        for row in rows {
            let labels = crate::canonical_labels::parse_canonical_label_set(&row.labels);
            match groups.last_mut() {
                Some(group) if group.metric_name == row.metric_name => {
                    group.series.push((row.fingerprint, labels));
                }
                _ => groups.push(MetricSeriesGroup {
                    metric_name: row.metric_name,
                    series: vec![(row.fingerprint, labels)],
                }),
            }
        }
        MetricGroups { groups, series }
    }

    /// How many series the groups hold.
    pub fn series_len(&self) -> usize {
        self.series
    }

    /// How many metric names matched.
    pub fn names_len(&self) -> usize {
        self.groups.len()
    }

    pub fn groups(&self) -> &[MetricSeriesGroup] {
        &self.groups
    }

    /// The groups, by move.
    pub fn into_groups(self) -> Vec<MetricSeriesGroup> {
        self.groups
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum MultiMetricResolution {
    /// Matched series grouped per metric name — names sorted ascending,
    /// fingerprints sorted within each group — with their series count
    /// ([`MetricGroups`]). Only non-empty groups are returned (a metric
    /// whose series all fail the label matchers never enters the fetch
    /// `IN` set).
    Groups(MetricGroups),
    /// The cache is not authoritative for this window (cold / out-of-
    /// window / stale) or a matcher regex could not be evaluated
    /// in-process — the caller asks the database instead.
    Unresolvable { reason: FallbackReason },
    /// More metric names matched than the configured fan-out cap
    /// (`ReaderConfig::promql_max_metric_fanout`, default 1000 — the #85
    /// adjudication) — the caller surfaces the named
    /// metric-fan-out-exceeded error; operator-scale tuning routes to
    /// issue #25.
    FanoutExceeded { matched: usize, cap: u64 },
    /// Issue #89 (retroactive re-review): the walk *examined* more cache
    /// entries (metric names plus candidate fingerprints) than
    /// `ReaderConfig::promql_max_cache_scan` (default 200_000) before it
    /// could finish — a regex/negated-`__name__` selector with a low or
    /// zero match rate can examine the whole resident cache without
    /// tripping [`FanoutExceeded`]/`OverCardinality` (which count only
    /// matched results). This is an independent, examined-entry bound: the
    /// walk bails the instant the count would cross the budget, so
    /// `examined` is a **lower bound** (it never exceeds `cap + 1`, and
    /// reaches exactly `cap + 1` whenever the walk had that many entries to
    /// examine). Never routed to the discovery `Probe` fallback — a warm
    /// cache that reaches this bound is not degraded, it is genuinely too
    /// broad.
    ScanBudgetExceeded { examined: usize, cap: u64 },
}

/// Issue #85: evaluates a selector's `name_matchers` against one concrete
/// candidate metric name. Regexes compile directly (anchored `^(?:…)$`,
/// the same anchoring as [`RegexCache`]/the SQL path) rather than through
/// the bounded cache — this runs once per query per matcher, never
/// per-series. `Err` carries the label key of the first pattern that
/// cannot be evaluated in-process: uncompilable by the Rust `regex` crate,
/// or (issue #309) screened as needing the storage engine's RE2 verdict.
pub(crate) fn concrete_name_matches(
    name_matchers: &[LabelMatcher],
    name: &str,
) -> Result<bool, FallbackReason> {
    for matcher in name_matchers {
        let ok = match matcher.op {
            MatchOp::Eq => name == matcher.value,
            MatchOp::Neq => name != matcher.value,
            MatchOp::Re | MatchOp::Nre => {
                // Issue #309: the same screen the cached path applies —
                // this site compiles directly, so it must ask on its own.
                if pattern_requires_re2_authority(&matcher.value) {
                    return Err(FallbackReason::RegexUnsupported {
                        key: matcher.key.clone(),
                    });
                }
                // Issue #317: RE2's reading of the pattern (the storage
                // path's own), never the Rust crate's superset grammar.
                // Issue #291: through the shared compile budget; an
                // over-budget pattern falls back to the storage engine
                // exactly like an uncompilable one, which is this site's
                // existing behaviour for every compile failure.
                let re =
                    pulsus_re2::compile_user_regex_anchored(&re2_pattern_to_rust(&matcher.value))
                        .map_err(|e| uncompiled(e).reason(&matcher.key))?;
                let is_match = re.is_match(name);
                if matcher.op == MatchOp::Re {
                    is_match
                } else {
                    !is_match
                }
            }
        };
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Evaluates `name_matchers` against a candidate metric name via the
/// bounded compiled-regex cache — the per-cache-key hot path of
/// [`resolve_multi_metric_over`].
fn cached_name_matches(
    regex_cache: &dyn RegexSource,
    name_matchers: &[LabelMatcher],
    name: &str,
) -> Result<bool, FallbackReason> {
    for matcher in name_matchers {
        let ok = match matcher.op {
            MatchOp::Eq => name == matcher.value,
            MatchOp::Neq => name != matcher.value,
            MatchOp::Re => regex_cache
                .compiled(&matcher.value)
                .map(|re| re.is_match(name))
                .map_err(|u| u.reason(&matcher.key))?,
            MatchOp::Nre => !regex_cache
                .compiled(&matcher.value)
                .map(|re| re.is_match(name))
                .map_err(|u| u.reason(&matcher.key))?,
        };
        if !ok {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The issue #85 name-less/regex-`__name__` resolution, pure over the
/// index (the [`resolve_over`] factoring precedent): walk the index's
/// metric-name lists in native `HashMap` iteration order, keep
/// the names passing `name_matchers`, evaluate the ordinary label
/// `matchers` over each kept name's series, and return the non-empty
/// per-metric groups (sorted by name before returning — see below). Shares
/// [`resolve_over`]'s cold/out-of-window/stale gates verbatim (a snapshot
/// that cannot answer a single-metric query cannot answer a multi-metric
/// one either).
///
/// Issue #89 (retroactive re-review): the fan-out cap and the
/// `cache_max_series` total-series guard bound only the **matched**
/// result, not the **walk** — a selector whose name/label matchers yield
/// few or no matches (e.g. `{__name__=~".*", nonexistent="x"}`) previously
/// completed a full scan of every resident name (and every resident
/// fingerprint) before either guard could fire. `scan_budget` closes that
/// hole independently: `examined` counts one unit per metric name
/// inspected plus one per candidate fingerprint inspected, and the walk
/// bails to [`MultiMetricResolution::ScanBudgetExceeded`] the instant that
/// count would cross `scan_budget`. Per-query in-process work is therefore
/// bounded by `scan_budget + 1` examined entries regardless of resident
/// cache size — the fan-out/`cache_max_series` guards still bound the
/// matched result, `scan_budget` bounds the examined universe.
/// Pure scan-budget decision (issue #133, mirroring #96's
/// `probe_fanout_bound` extraction): `true` when the walk has examined
/// more entries than the budget admits. Extracted so the bound is
/// provable at the max config-accepted `promql_max_cache_scan`
/// (`pulsus_config::PROMQL_MAX_CACHE_SCAN_CEILING`) without an
/// O(ceiling) resident cache. Behavior-identical to the inline
/// `examined > scan_budget` it replaced.
#[inline]
fn scan_budget_exhausted(examined: u64, scan_budget: u64) -> bool {
    examined > scan_budget
}

/// Why the label cache cannot answer for `window` and the regexes of
/// `matcher_sets`, or `None` when it can: the one rule, whatever asks.
fn cannot_answer(
    snapshot: &LabelIndex,
    config: &LabelCacheConfig,
    matcher_sets: &[&[LabelMatcher]],
    window: DataWindow,
) -> Option<FallbackReason> {
    if snapshot.generation == 0 {
        return Some(FallbackReason::ColdCache);
    }
    if window.start_ms < snapshot.covered_from_ms {
        return Some(FallbackReason::OutOfWindow);
    }
    let staleness_threshold_ms =
        config.ttl.as_millis() as i64 * i64::from(config.staleness_multiplier);
    let recency_edge_ms = snapshot
        .sweep_time_ms
        .saturating_add(staleness_threshold_ms);
    if window.end_ms > recency_edge_ms {
        let age_ms = window.end_ms.saturating_sub(snapshot.sweep_time_ms).max(0) as u64;
        return Some(FallbackReason::StaleCache { age_ms });
    }
    let screened = matcher_sets
        .iter()
        .find_map(|matchers| first_matcher_requiring_re2_authority(matchers))?;
    Some(FallbackReason::RegexUnsupported {
        key: screened.key.clone(),
    })
}

/// [`cannot_answer`], a miss counted under its reason.
fn unanswerable(
    snapshot: &LabelIndex,
    metrics: &CacheMetrics,
    config: &LabelCacheConfig,
    matcher_sets: &[&[LabelMatcher]],
    window: DataWindow,
) -> Option<FallbackReason> {
    let why = cannot_answer(snapshot, config, matcher_sets, window)?;
    let missed = match why {
        FallbackReason::ColdCache => &metrics.miss_cold_total,
        FallbackReason::OutOfWindow => &metrics.miss_out_of_window_total,
        FallbackReason::StaleCache { .. } => &metrics.miss_stale_total,
        FallbackReason::OverCardinality { .. } => &metrics.miss_over_cardinality_total,
        FallbackReason::RegexUnsupported { .. } | FallbackReason::RegexTooLarge { .. } => {
            &metrics.miss_regex_unsupported_total
        }
    };
    missed.fetch_add(1, Ordering::Relaxed);
    Some(why)
}

#[allow(clippy::too_many_arguments)] // mirrors resolve_over/resolve_labelled_over's shape
pub(crate) fn resolve_multi_metric_over(
    snapshot: &LabelIndex,
    regex_cache: &dyn RegexSource,
    metrics: &CacheMetrics,
    config: &LabelCacheConfig,
    name_matchers: &[LabelMatcher],
    matchers: &[LabelMatcher],
    window: DataWindow,
    fanout_cap: u64,
    scan_budget: u64,
) -> MultiMetricResolution {
    let sets = [name_matchers, matchers];
    if let Some(reason) = unanswerable(snapshot, metrics, config, &sets, window) {
        return MultiMetricResolution::Unresolvable { reason };
    }

    // Issue #89 fix: walk the metric-name lists directly in native
    // `HashMap` order — NO pre-loop `keys().collect()`/sort, and each name
    // is borrowed from the symbol table, so the walk allocates nothing per
    // name. `examined` gates the enumeration itself: one unit per name,
    // and for a name that passes, one per series in its list, counted
    // before the list is matched; the walk bails to `ScanBudgetExceeded`
    // the instant the count crosses `scan_budget`, reporting
    // `scan_budget + 1`. Determinism is preserved on the success path by
    // sorting the bounded `groups` output below (never the input
    // universe): when the walk completes under budget, every name was
    // examined, so the matched set is order-independent regardless of
    // which order the map was walked in.
    let mut groups: Vec<MetricSeriesGroup> = Vec::new();
    let mut total_series = 0usize;
    let mut examined: u64 = 0;
    let over_budget = |metrics: &CacheMetrics| {
        metrics
            .miss_scan_budget_total
            .fetch_add(1, Ordering::Relaxed);
        MultiMetricResolution::ScanBudgetExceeded {
            examined: scan_budget.saturating_add(1) as usize,
            cap: scan_budget,
        }
    };
    for (name, candidates) in snapshot.metrics() {
        examined += 1;
        if scan_budget_exhausted(examined, scan_budget) {
            return over_budget(metrics);
        }
        match cached_name_matches(regex_cache, name_matchers, name) {
            Ok(true) => {}
            Ok(false) => continue,
            Err(reason) => {
                metrics
                    .miss_regex_unsupported_total
                    .fetch_add(1, Ordering::Relaxed);
                return MultiMetricResolution::Unresolvable { reason };
            }
        }
        examined = examined.saturating_add(candidates.len() as u64);
        if scan_budget_exhausted(examined, scan_budget) {
            return over_budget(metrics);
        }
        let selected = match snapshot.select_from(candidates, matchers, regex_cache) {
            Ok(ids) => ids,
            Err(reason) => {
                metrics
                    .miss_regex_unsupported_total
                    .fetch_add(1, Ordering::Relaxed);
                return MultiMetricResolution::Unresolvable { reason };
            }
        };
        if selected.is_empty() {
            continue;
        }
        total_series += selected.len();
        if !within_cap(total_series as u64, config.cache_max_series) {
            metrics
                .miss_over_cardinality_total
                .fetch_add(1, Ordering::Relaxed);
            return MultiMetricResolution::Unresolvable {
                reason: FallbackReason::OverCardinality {
                    matched: total_series,
                    cap: config.cache_max_series,
                },
            };
        }
        if groups.len() as u64 >= fanout_cap {
            // One more non-empty group would exceed the cap — a named,
            // early-bailing rejection, never an unbounded IN set. The
            // reported `matched` is a lower bound (the walk stops here).
            metrics
                .miss_over_cardinality_total
                .fetch_add(1, Ordering::Relaxed);
            return MultiMetricResolution::FanoutExceeded {
                matched: groups.len() + 1,
                cap: fanout_cap,
            };
        }
        let mut matched: Vec<(Fingerprint, LabelSet)> = selected
            .iter()
            .map(|&id| (snapshot.fingerprint(id), snapshot.label_set(id)))
            .collect();
        matched.sort_unstable_by_key(|(fp, _)| *fp);
        groups.push(MetricSeriesGroup {
            metric_name: name.to_string(),
            series: matched,
        });
    }

    // Sort only the BOUNDED matched output (<= fanout_cap groups), not the
    // resident name universe: the walk completed under budget, so every
    // name was examined and the matched set is independent of `HashMap`
    // iteration order — sorting here reproduces the deterministic `IN`
    // list / explain trace the old pre-loop sort provided, at O(matched)
    // cost instead of O(resident).
    groups.sort_unstable_by(|a, b| a.metric_name.cmp(&b.metric_name));

    metrics.hits_total.fetch_add(1, Ordering::Relaxed);
    MultiMetricResolution::Groups(MetricGroups {
        groups,
        series: total_series,
    })
}

/// Pure over the current snapshot. Implemented by [`LabelCache`]; a
/// separate trait (rather than an inherent method) so issue #31 can depend
/// on the contract without depending on the concrete refresh/ClickHouse
/// machinery.
pub trait SeriesResolver {
    /// `matchers` excludes `__name__` (metric-scoped by `metric_name`,
    /// docs/schemas.md §2.1's structural model). Fingerprints are sorted
    /// and deduped.
    fn resolve(
        &self,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> Resolution;
}

/// One admitted pattern's in-process verdict.
#[derive(Debug, Clone)]
enum CachedPattern {
    /// Compiled, and its acceptance agrees with RE2's — safe to answer
    /// from the snapshot.
    InProcess(Arc<Regex>),
    /// Issue #309: the Rust `regex` crate compiled it, but whether RE2
    /// would is undecidable here ([`super::re2_authority`]). Memoized
    /// alongside the compiled patterns so the screen costs one byte-scan
    /// per distinct pattern, never one per candidate series.
    Re2Authority,
}

/// A bounded compiled-regex cache: `pattern -> compiled ^(?:pattern)$`.
/// Once at capacity, a pattern not already present is never admitted (no
/// eviction) — [`RegexCache::is_match`] returns `None`, which
/// [`resolve_over`] maps to [`FallbackReason::RegexUnsupported`]. Regexes
/// are always rendered fully anchored (`^(?:...)$`), mirroring ClickHouse
/// RE2's `match()` semantics on the SQL fallback path
/// (`escape::ch_regex_anchored_promql_re2`) — load-bearing for the
/// cache-vs-SQL differential test. Issue #324: the SQL side additionally
/// carries a `(?-s)` prefix, which is not a divergence but the correction
/// that makes the two agree — ClickHouse's `match()` sets RE2's `dot_nl`
/// option, while the Rust crate's `.` already excludes a newline exactly as
/// RE2 does. Interior mutability via a `std::sync::Mutex` is sound
/// here despite `resolve` taking `&self`: the critical section is entirely
/// synchronous (a hashmap lookup/insert plus a regex compile), never held
/// across an `.await`.
///
/// Issue #309: every per-series in-process match goes through here (the
/// only other compile site is [`concrete_name_matches`], which screens on
/// its own), so the RE2-authority screen lives here too — a screened
/// pattern can never be answered from the snapshot even if a future call
/// site forgets the selector-level check ([`re2_authority_fallback`]). That
/// selector-level check is still required, not redundant: it fires before
/// the short-circuits that return an empty result without consulting a
/// single matcher.
#[derive(Debug)]
pub(crate) struct RegexCache {
    capacity: usize,
    compiled: Mutex<HashMap<String, CachedPattern>>,
}

impl RegexCache {
    pub(crate) fn new(capacity: usize) -> Self {
        RegexCache {
            capacity,
            compiled: Mutex::new(HashMap::new()),
        }
    }

    /// `Err` means "cannot evaluate this pattern in-process": it failed
    /// to compile, it is past the compile memory ceiling, or (issue #309)
    /// only the storage engine's RE2 can decide whether it is even a valid
    /// pattern. Never panics: a poisoned lock (only reachable if a prior
    /// holder panicked while holding it, which nothing in this short,
    /// infallible critical section does) still degrades gracefully rather
    /// than propagating a panic.
    #[cfg(test)]
    fn is_match(&self, pattern: &str, value: &str) -> Result<bool, Uncompiled> {
        self.compiled(pattern).map(|re| re.is_match(value))
    }

    /// `pattern` compiled, anchored, for a caller that tests many values
    /// against it (issue #880): the same admission and RE2-authority rules
    /// as [`Self::is_match`], with `Err` meaning the same thing. With the
    /// table full, a new pattern is compiled for this call and not kept
    /// (issue #917): a full table never sends a query elsewhere.
    pub(crate) fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, Uncompiled> {
        let mut guard = self.table();
        if let Some(entry) = guard.get(pattern) {
            return entry.verdict();
        }
        if guard.len() >= self.capacity {
            // This caller's alone, and freed by it.
            drop(guard);
            return admit(pattern)?.verdict();
        }
        // The table outlives this request: it and what it keeps are no
        // request's (issue #990).
        pulsus_meter::outside(|| {
            let entry = admit(pattern)?;
            let verdict = entry.verdict();
            guard.insert(pattern.to_string(), entry);
            verdict
        })
    }

    fn table(&self) -> std::sync::MutexGuard<'_, HashMap<String, CachedPattern>> {
        match self.compiled.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Issue #914: the kept verdict for `pattern`, read under the lock,
    /// nothing inserted; `None` when the table does not hold it.
    fn kept(&self, pattern: &str) -> Option<Result<Arc<Regex>, Uncompiled>> {
        self.table().get(pattern).map(CachedPattern::verdict)
    }

    /// Issue #914: how many patterns the table keeps.
    fn len(&self) -> usize {
        self.table().len()
    }
}

impl CachedPattern {
    fn verdict(&self) -> Result<Arc<Regex>, Uncompiled> {
        match self {
            CachedPattern::InProcess(re) => Ok(Arc::clone(re)),
            CachedPattern::Re2Authority => Err(Uncompiled::Unsupported),
        }
    }
}

/// `pattern`'s in-process verdict by the RE2-authority and compile rules:
/// the entry a table keeps, or the compile's refusal, which no table keeps.
fn admit(pattern: &str) -> Result<CachedPattern, Uncompiled> {
    if pattern_requires_re2_authority(pattern) {
        return Ok(CachedPattern::Re2Authority);
    }
    // Issue #317: compile RE2's reading of the pattern, not the Rust
    // crate's superset grammar. Once per distinct pattern, behind the
    // memo, so the per-series loop never sees it.
    // Issue #291: through the shared compile budget. A pattern past the
    // budget's ceiling is refused as such; an uncompilable one defers
    // to the storage engine.
    REGEX_COMPILES.fetch_add(1, Ordering::Relaxed);
    let re = pulsus_re2::compile_user_regex_anchored(&re2_pattern_to_rust(pattern))
        .map_err(uncompiled)?;
    Ok(CachedPattern::InProcess(Arc::new(re)))
}

/// Issue #914: the patterns an explain-only read uses. A pattern the
/// tenant's table keeps is used from it, and nothing is added to that
/// table; any other is kept here, for this read only, while the two
/// together hold fewer than the table's capacity, by the same rules.
pub(crate) struct PreviewPatterns<'a> {
    shared: &'a RegexCache,
    local: Mutex<HashMap<String, CachedPattern>>,
}

impl<'a> PreviewPatterns<'a> {
    pub(crate) fn new(shared: &'a RegexCache) -> Self {
        PreviewPatterns {
            shared,
            local: Mutex::new(HashMap::new()),
        }
    }
}

impl RegexSource for PreviewPatterns<'_> {
    fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, Uncompiled> {
        if let Some(verdict) = self.shared.kept(pattern) {
            return verdict;
        }
        let mut local = match self.local.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(entry) = local.get(pattern) {
            return entry.verdict();
        }
        let keep = self.shared.len() + local.len() < self.shared.capacity;
        let entry = admit(pattern)?;
        if keep {
            local.insert(pattern.to_string(), entry.clone());
        }
        entry.verdict()
    }
}

/// Renders the fallback sub-query and pairs it with `reason` — shared by
/// both [`resolve_over`] (wraps into [`Resolution::SqlFallback`]) and
/// [`resolve_labelled_over`] (wraps into
/// [`LabelledResolution::SqlFallback`]), so the two resolution paths can
/// never disagree on *which* sub-query a given fallback reason renders.
fn sql_fallback_sql(
    config: &LabelCacheConfig,
    tenant: &Tenant,
    metric_name: &str,
    window: DataWindow,
    matchers: &[LabelMatcher],
) -> String {
    super::render::series::historical_series_subquery(
        tenant,
        &config.series_table,
        &config.labels_table,
        metric_name,
        window,
        matchers,
    )
}

fn sql_fallback(
    config: &LabelCacheConfig,
    tenant: &Tenant,
    metric_name: &str,
    window: DataWindow,
    matchers: &[LabelMatcher],
    reason: FallbackReason,
) -> Resolution {
    Resolution::SqlFallback {
        sql: sql_fallback_sql(config, tenant, metric_name, window, matchers),
        reason,
    }
}

fn labelled_sql_fallback(
    config: &LabelCacheConfig,
    tenant: &Tenant,
    metric_name: &str,
    window: DataWindow,
    matchers: &[LabelMatcher],
    reason: FallbackReason,
) -> LabelledResolution {
    LabelledResolution::SqlFallback {
        sql: sql_fallback_sql(config, tenant, metric_name, window, matchers),
        reason,
    }
}

/// The pure resolution algorithm: `resolve`'s whole contract, factored out
/// of [`LabelCache`] so it is testable against a hand-built
/// [`LabelIndex`] with no `ChClient` at all. `metrics` is updated with
/// exactly one hit/miss counter per call (architect plan: every
/// degradation is a data-driven branch, recorded for `/metrics`).
///
/// **Recency gate (code-review round-2 fix, adjudicated):** the cache is
/// authoritative for a query iff **both** `window.start_ms >=
/// snapshot.covered_from_ms` **and** `window.end_ms <=
/// snapshot.sweep_time_ms + staleness_threshold_ms`. The lower-bound half
/// is the original out-of-window rule; the upper-bound half **replaces**
/// the previous wall-clock-only staleness check (`now - refreshed_at`) — a
/// periodic-refresh cache structurally cannot contain a series whose first
/// activity is after its last sweep, so a query whose end reaches past
/// `sweep_time_ms` risks missing brand-new series. For a live `end == now`
/// query the two formulations are equivalent; for a `end` further in the
/// past the new rule is correctly *more* permissive (no new-series risk
/// there), and for `end` beyond the staleness threshold it is correctly
/// *stricter*. This is a bounded, documented recency gap, not an
/// unbounded one: a brand-new series is invisible to the cache for at most
/// one refresh interval in normal operation (worst case
/// `staleness_threshold_ms = staleness_multiplier * ttl`), after which the
/// query is forced to the SQL fallback — see docs/architecture.md §5.2.
#[allow(clippy::too_many_arguments)] // the tenant beside the resolver's own inputs
pub(crate) fn resolve_over(
    snapshot: &LabelIndex,
    regex_cache: &RegexCache,
    metrics: &CacheMetrics,
    config: &LabelCacheConfig,
    tenant: &Tenant,
    metric_name: &str,
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> Resolution {
    if let Some(reason) = unanswerable(snapshot, metrics, config, &[matchers], window) {
        return sql_fallback(config, tenant, metric_name, window, matchers, reason);
    }

    let selected = match snapshot.select(metric_name, matchers, regex_cache) {
        Ok(ids) => ids,
        Err(reason) => {
            metrics
                .miss_regex_unsupported_total
                .fetch_add(1, Ordering::Relaxed);
            return sql_fallback(config, tenant, metric_name, window, matchers, reason);
        }
    };
    let mut matched: Vec<Fingerprint> = selected
        .iter()
        .map(|&id| snapshot.fingerprint(id))
        .collect();

    if !within_cap(matched.len() as u64, config.cache_max_series) {
        metrics
            .miss_over_cardinality_total
            .fetch_add(1, Ordering::Relaxed);
        let matched_count = matched.len();
        return sql_fallback(
            config,
            tenant,
            metric_name,
            window,
            matchers,
            FallbackReason::OverCardinality {
                matched: matched_count,
                cap: config.cache_max_series,
            },
        );
    }

    matched.sort_unstable();
    metrics.hits_total.fetch_add(1, Ordering::Relaxed);
    Resolution::Fingerprints(matched)
}

/// [`LabelCache::resolve_labelled`]'s pure core — issue #31's addition,
/// mirroring [`resolve_over`]'s every gate (cold/out-of-window/stale/
/// regex-unsupported/over-cardinality) exactly, but collecting each
/// matched fingerprint's [`LabelSet`] alongside it rather than discarding
/// it. Kept as a near-duplicate of [`resolve_over`] rather than having one
/// call the other: [`resolve_over`]'s `Resolution::Fingerprints` is a
/// stable public contract already depended on by other call sites/tests,
/// and re-deriving labels from fingerprints after the fact would mean a
/// second read of the index, under a second lock — reading it once under
/// one lock for both fingerprint and label output avoids that race
/// entirely.
#[allow(clippy::too_many_arguments)] // the tenant beside the resolver's own inputs
pub(crate) fn resolve_labelled_over(
    snapshot: &LabelIndex,
    regex_cache: &dyn RegexSource,
    metrics: &CacheMetrics,
    config: &LabelCacheConfig,
    tenant: &Tenant,
    metric_name: &str,
    matchers: &[LabelMatcher],
    window: DataWindow,
) -> LabelledResolution {
    if let Some(reason) = unanswerable(snapshot, metrics, config, &[matchers], window) {
        return labelled_sql_fallback(config, tenant, metric_name, window, matchers, reason);
    }

    let selected = match snapshot.select(metric_name, matchers, regex_cache) {
        Ok(ids) => ids,
        Err(reason) => {
            metrics
                .miss_regex_unsupported_total
                .fetch_add(1, Ordering::Relaxed);
            return labelled_sql_fallback(config, tenant, metric_name, window, matchers, reason);
        }
    };
    if !within_cap(selected.len() as u64, config.cache_max_series) {
        metrics
            .miss_over_cardinality_total
            .fetch_add(1, Ordering::Relaxed);
        let matched_count = selected.len();
        return labelled_sql_fallback(
            config,
            tenant,
            metric_name,
            window,
            matchers,
            FallbackReason::OverCardinality {
                matched: matched_count,
                cap: config.cache_max_series,
            },
        );
    }
    let mut matched: Vec<(Fingerprint, LabelSet)> = Vec::with_capacity(selected.len());
    for &id in selected.iter() {
        if pulsus_clickhouse::request_memory::stopped() {
            break;
        }
        matched.push((snapshot.fingerprint(id), snapshot.label_set(id)));
    }

    matched.sort_unstable_by_key(|(fp, _)| *fp);
    metrics.hits_total.fetch_add(1, Ordering::Relaxed);
    LabelledResolution::Series {
        whole: selected.len() == snapshot.metric_len(metric_name),
        pairs: matched,
    }
}

/// The resident label cache: one [`LabelIndex`] and compiled-regex cache
/// per tenant in use (issue #635 part 4), the config, the `ChClient` the
/// passes query through, and the metrics atomics. Fields are
/// `pub(crate)` — visible to [`super::refresh`] (which owns the pass)
/// without leaking outside this crate.
pub struct LabelCache {
    pub(crate) client: ChClient,
    pub(crate) config: LabelCacheConfig,
    /// Every tenant a read has asked for, and the empty tenant from the
    /// start. Each pass reads each, with that tenant's statement.
    pub(crate) tenants: RwLock<HashMap<Tenant, Arc<TenantCache>>>,
    pub(crate) metrics: CacheMetrics,
    /// Issue #803: one pass at a time. A pass rebinds the one client at the
    /// start of each attempt, so two passes at once would move each other's
    /// binding mid-request.
    pass: tokio::sync::Mutex<()>,
    /// The patterns each tenant's compiled-regex table keeps.
    regex_capacity: usize,
    /// Issue #946: when this cache was built, unix milliseconds. A server
    /// copying this one's cache copies all of it after this changes.
    pub(crate) epoch: i64,
    /// Issue #946: the other servers of `PULSUS_PEERS`, when there are any.
    pub(crate) peers: Option<PeerLink>,
}

/// Issue #946: the other servers a label cache may copy, and the bounds of
/// one call.
pub(crate) struct PeerLink {
    pub(crate) peers: Arc<pulsus_recent::peer::Peers>,
    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES`.
    pub(crate) limit: u64,
    /// `PULSUS_QUERY_TIMEOUT`.
    pub(crate) timeout: Duration,
}

/// Issue #946: the server a tenant's cache last copied, and the pass of its
/// cache that copy carried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Position {
    /// The member's name.
    pub(crate) peer: String,
    pub(crate) epoch: i64,
    pub(crate) generation: u64,
}

/// One tenant's resident cache (issue #635 part 4): its index, kept
/// current with its own statements (issue #880), and its compiled regexes.
pub(crate) struct TenantCache {
    pub(crate) index: RwLock<LabelIndex>,
    pub(crate) regex_cache: RegexCache,
    /// Issue #946: the server and pass this tenant's cache last copied.
    pub(crate) follow: Mutex<Option<Position>>,
    /// Issue #946: when this tenant's last pass failed, unix milliseconds;
    /// `i64::MIN` when none has since it last committed.
    pub(crate) failed_at_ms: std::sync::atomic::AtomicI64,
    /// Issue #946: when this tenant's cache was opened, unix milliseconds.
    pub(crate) opened_ms: i64,
    /// Issue #946: the source's last copy came from another cache window,
    /// so this tenant reads ClickHouse itself on a source's schedule.
    pub(crate) own_only: std::sync::atomic::AtomicBool,
}

impl TenantCache {
    pub(crate) fn new(regex_capacity: usize, opened_ms: i64) -> Self {
        TenantCache {
            index: RwLock::new(LabelIndex::default()),
            regex_cache: RegexCache::new(regex_capacity),
            follow: Mutex::new(None),
            failed_at_ms: std::sync::atomic::AtomicI64::new(i64::MIN),
            opened_ms,
            own_only: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The position this tenant's cache copied from, if any.
    pub(crate) fn position(&self) -> Option<Position> {
        match self.follow.lock() {
            Ok(g) => g.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    /// Stores the position this tenant's cache copied from.
    pub(crate) fn set_position(&self, position: Option<Position>) {
        *match self.follow.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        } = position;
    }

    /// When this tenant's last pass failed, if it has not committed since.
    pub(crate) fn failed_at(&self) -> Option<i64> {
        let failed_ms = self.failed_at_ms.load(Ordering::Relaxed);
        (failed_ms != i64::MIN).then_some(failed_ms)
    }

    /// The index for reading. Never held across an `.await`.
    pub(crate) fn read_index(&self) -> RwLockReadGuard<'_, LabelIndex> {
        match self.index.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// The index for one batch of a pass or its commit. Never held across
    /// an `.await`.
    pub(crate) fn write_index(&self) -> RwLockWriteGuard<'_, LabelIndex> {
        match self.index.write() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

impl LabelCache {
    /// Starts cold (`generation == 0`) — [`LabelCache::is_warm`] is `false`
    /// until the first successful [`super::refresh::spawn_refresh_loop`]
    /// sweep.
    pub fn new(client: ChClient, cfg: LabelCacheConfig) -> Self {
        let now = super::refresh::now_unix_ms();
        let mut tenants = HashMap::new();
        tenants.insert(
            Tenant::from_header(None, false).expect("the empty tenant"),
            Arc::new(TenantCache::new(REGEX_CACHE_CAPACITY, now)),
        );
        LabelCache {
            client,
            config: cfg,
            tenants: RwLock::new(tenants),
            metrics: CacheMetrics::default(),
            pass: tokio::sync::Mutex::new(()),
            regex_capacity: REGEX_CACHE_CAPACITY,
            epoch: now,
            peers: None,
        }
    }

    /// Issue #946: the other servers of `PULSUS_PEERS`, whose label caches
    /// this one copies ([`LabelCache::tick`]). `limit` is
    /// `PULSUS_RECENT_REQUEST_LIMIT_BYTES` and `timeout`
    /// `PULSUS_QUERY_TIMEOUT`.
    pub fn with_peers(
        mut self,
        peers: Arc<pulsus_recent::peer::Peers>,
        limit: u64,
        timeout: Duration,
    ) -> Self {
        self.peers = Some(PeerLink {
            peers,
            limit,
            timeout,
        });
        self
    }

    /// TEST SEAM (issue #946): `tenant`'s cache commits an empty pass that
    /// started at `watermark_ms`, covering this cache's window. Test builds
    /// only (issue #989).
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn warm_for_test(&self, tenant: &Tenant, watermark_ms: i64) {
        let lower = super::refresh::lower_bound_ms(watermark_ms, self.config.window_ms);
        self.tenant_cache(tenant)
            .write_index()
            .commit(watermark_ms, lower);
    }

    /// TEST SEAM (issue #989): one pass of `tenant`'s cache as if it started
    /// at `now_ms`: its rows, covered edge, sweep time and watermark all
    /// from `now_ms`, none from the clock. Test builds only.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn refresh_tenant_at_for_test(
        &self,
        tenant: &Tenant,
        now_ms: i64,
    ) -> Result<(), pulsus_clickhouse::ChError> {
        let _one_pass = self.pass.lock().await;
        let slot = self.tenant_cache(tenant);
        let stamp =
            super::refresh::pass_tenant_at(&self.client, &self.config, tenant, &slot, now_ms)
                .await?;
        self.commit_sweep(super::refresh::SweepOutcome {
            swept: vec![(tenant.clone(), stamp)],
            ..Default::default()
        })
    }

    /// TEST SEAM (issue #946): this cache was built at `ms`, and so was the
    /// empty tenant's slot. Call before the first read.
    #[doc(hidden)]
    pub fn with_epoch_for_test(mut self, ms: i64) -> Self {
        self.epoch = ms;
        let capacity = self.regex_capacity;
        let tenants = self.tenants.get_mut().unwrap_or_else(|p| p.into_inner());
        for t in tenants.values_mut() {
            *t = Arc::new(TenantCache::new(capacity, ms));
        }
        self
    }

    /// Issue #946: one tick of the refresh loop with membership on: one
    /// [`Self::tick_with_view`] over the current view of the member map.
    /// Without peers it is [`Self::refresh`].
    pub async fn tick(self: &Arc<Self>, now_ms: i64) {
        match self.peers.as_ref() {
            Some(link) => {
                let view = link.peers.view();
                self.tick_with_view(now_ms, &view).await;
            }
            None => {
                if let Err(err) = self.refresh().await {
                    tracing::warn!(
                        error = %err,
                        "label cache pass failed; answering from what the cache holds"
                    );
                }
            }
        }
    }

    /// One tick over `view`, under the one-pass lock throughout. (1) The
    /// source is [`pulsus_recent::members::label_source`] of `view` at
    /// `now_ms`, read once for the whole tick. (2) Each tenant whose own pass is due
    /// ([`Self::next_own_at`]) runs it, each at most once this tick. (3)
    /// With another server as the source, one labels call carries every
    /// tenant, bounded by the time to the first untried tenant's own pass,
    /// and each section is applied. (4) Step 2 again, for the tenants the
    /// call did not commit. Public for the tests that hand it a view.
    #[doc(hidden)]
    pub async fn tick_with_view(
        self: &Arc<Self>,
        now_ms: i64,
        view: &pulsus_recent::members::View,
    ) {
        let Some(link) = self.peers.as_ref() else {
            return;
        };
        let _one_pass = self.pass.lock().await;
        let slots: Vec<(Tenant, Arc<TenantCache>)> = self
            .tenants_in_use()
            .into_iter()
            .map(|t| {
                let slot = self.tenant_cache(&t);
                (t, slot)
            })
            .collect();
        let src = pulsus_recent::members::label_source(view, link.peers.me(), now_ms);
        let is_source = src.is_none();
        let mut tried: HashSet<Tenant> = HashSet::new();
        let t_check = self
            .own_passes(&slots, is_source, &mut tried, &HashSet::new())
            .await;
        let mut committed: HashSet<Tenant> = HashSet::new();
        if let Some(i) = src {
            let name = view.asked[i].name.clone();
            let timeout = slots
                .iter()
                .filter(|(t, _)| !tried.contains(t))
                .map(|(_, slot)| self.next_own_at(slot, false).saturating_sub(t_check))
                .min()
                .map_or(link.timeout, |ms| {
                    Duration::from_millis(ms.max(0) as u64).min(link.timeout)
                });
            let asked: Vec<super::promql_label_peer::ReqTenant> = slots
                .iter()
                .map(|(t, slot)| super::promql_label_peer::request_of(slot, t, &name))
                .collect();
            let body = pulsus_recent::peer::Bytes::from(pulsus_recent::wire::gzip(
                &super::promql_label_peer::encode_request(
                    &super::promql_label_peer::LabelsRequest {
                        window_ms: self.config.window_ms,
                        tenants: asked.clone(),
                    },
                ),
            ));
            match link.peers.labels(view, i, body, link.limit, timeout).await {
                Ok(zipped) => {
                    let (cache, sections) = (Arc::clone(self), slots.clone());
                    let applied = tokio::task::spawn_blocking(move || {
                        super::promql_label_peer::apply_answer(
                            &cache, &name, &sections, &asked, &zipped,
                        )
                    })
                    .await;
                    let result = match applied {
                        Ok(outcomes) => {
                            let whole = outcomes.len() == slots.len()
                                && outcomes.iter().all(|(_, o)| {
                                    *o != super::promql_label_peer::SectionOutcome::Failed
                                });
                            committed.extend(outcomes.into_iter().filter_map(|(t, o)| {
                                matches!(o, super::promql_label_peer::SectionOutcome::Copied(_))
                                    .then_some(t)
                            }));
                            if whole {
                                pulsus_recent::peer::CallResult::Ok
                            } else {
                                pulsus_recent::peer::CallResult::Error
                            }
                        }
                        Err(_) => pulsus_recent::peer::CallResult::Error,
                    };
                    link.peers.record_labels(view, i, result);
                }
                Err(result) => link.peers.record_labels(view, i, result),
            }
        }
        self.own_passes(&slots, is_source, &mut tried, &committed)
            .await;
    }

    /// Issue #946: before this server answers a labels call, one pass of
    /// its own for each requested tenant that is eligible: the asker wants
    /// a pass (its tenant has never committed and does not read ClickHouse
    /// itself); this server's window equals the asker's, so the asker can
    /// use the copy; the
    /// tenant is warm here and its last pass started before the asker
    /// opened; the asker did not open in this server's future; and no pass
    /// of the tenant failed within the last TTL. The pass is a feed.
    ///
    /// No call waits for a pass: when one is already running (this
    /// server's own tick, or another asker's), this returns at once, the
    /// answer says behind, and the asker asks again at its next poll. The
    /// conditions are checked again under the one-pass lock; a failed pass
    /// stamps the tenant's failure, so it is not retried within a TTL.
    pub async fn pass_for_cold_askers(&self, req: &super::promql_label_peer::LabelsRequest) {
        let ttl_ms = self.config.ttl.as_millis() as i64;
        let eligible = |asked: &super::promql_label_peer::ReqTenant, now_ms: i64| {
            if !asked.wants_pass
                || self.config.window_ms != req.window_ms
                || asked.watermark_ms > now_ms
            {
                return false;
            }
            let slot = self.tenant_cache(&asked.tenant);
            if slot
                .failed_at()
                .is_some_and(|t| now_ms < t.saturating_add(ttl_ms))
            {
                return false;
            }
            let index = slot.read_index();
            index.generation >= 1 && index.watermark_ms < asked.watermark_ms
        };
        let now_ms = super::refresh::now_unix_ms();
        if !req.tenants.iter().any(|r| eligible(r, now_ms)) {
            return;
        }
        let Ok(_one_pass) = self.pass.try_lock() else {
            return;
        };
        let now_ms = super::refresh::now_unix_ms();
        let mut tenants: Vec<Tenant> = req
            .tenants
            .iter()
            .filter(|r| eligible(r, now_ms))
            .map(|r| r.tenant.clone())
            .collect();
        tenants.sort();
        tenants.dedup();
        if tenants.is_empty() {
            return;
        }
        if let Err(err) = self.pass_locked(&tenants).await {
            tracing::warn!(
                error = %err,
                "label cache pass for a server copying it failed; it is answered behind"
            );
        }
    }

    /// Issue #946: the earliest [`Self::next_own_at`] of every tenant in
    /// use, with the source of one view of the member map at `now_ms`;
    /// `i64::MAX` with no tenant.
    pub(crate) fn earliest_next_own_at(&self, now_ms: i64) -> i64 {
        let is_source = self.peers.as_ref().is_none_or(|link| {
            let view = link.peers.view();
            pulsus_recent::members::label_source(&view, link.peers.me(), now_ms).is_none()
        });
        self.tenants_in_use()
            .iter()
            .map(|t| self.next_own_at(&self.tenant_cache(t), is_source))
            .min()
            .unwrap_or(i64::MAX)
    }

    /// Steps 2 and 4 of [`Self::tick`]: until none is left, one pass over
    /// every tenant of `slots` not in `tried` or `skip` whose own pass is
    /// due; each tenant passed goes to `tried`. Returns the time of the
    /// last check, which found none due.
    async fn own_passes(
        &self,
        slots: &[(Tenant, Arc<TenantCache>)],
        is_source: bool,
        tried: &mut HashSet<Tenant>,
        skip: &HashSet<Tenant>,
    ) -> i64 {
        loop {
            let t_check = super::refresh::now_unix_ms();
            let due: Vec<Tenant> = slots
                .iter()
                .filter(|(t, slot)| {
                    !tried.contains(t)
                        && !skip.contains(t)
                        && t_check >= self.next_own_at(slot, is_source)
                })
                .map(|(t, _)| t.clone())
                .collect();
            if due.is_empty() {
                return t_check;
            }
            if let Err(err) = self.pass_locked(&due).await {
                tracing::warn!(
                    error = %err,
                    "label cache pass failed; answering from what the cache holds"
                );
            }
            tried.extend(due);
        }
    }

    /// Issue #946: when `slot` next reads ClickHouse itself
    /// ([`super::refresh::next_own_at`]); a tenant whose source's copy came
    /// from another cache window passes as a source does.
    pub(crate) fn next_own_at(&self, slot: &TenantCache, is_source: bool) -> i64 {
        let is_source = is_source || slot.own_only.load(Ordering::Relaxed);
        let (generation, watermark_ms) = {
            let index = slot.read_index();
            (index.generation, index.watermark_ms)
        };
        super::refresh::next_own_at(
            generation,
            watermark_ms,
            slot.opened_ms,
            slot.failed_at(),
            self.config.ttl.as_millis() as i64,
            is_source,
        )
    }

    /// TEST SEAM (issue #917): each tenant's compiled-regex table keeps at
    /// most `capacity` patterns. Call before the first read.
    #[doc(hidden)]
    pub fn with_regex_capacity(mut self, capacity: usize) -> Self {
        self.regex_capacity = capacity;
        let tenants = self.tenants.get_mut().unwrap_or_else(|p| p.into_inner());
        for t in tenants.values_mut() {
            *t = Arc::new(TenantCache::new(capacity, t.opened_ms));
        }
        self
    }

    /// One pass for every tenant in use (delegates to [`super::refresh`],
    /// the only ClickHouse-touching code in this module), as one read
    /// request (issue #803). A tenant whose statement fails keeps its
    /// header while the others commit, and the first failure is returned.
    pub async fn refresh(&self) -> Result<(), pulsus_clickhouse::ChError> {
        self.refresh_pass(&self.tenants_in_use()).await
    }

    /// One pass over `tenant`'s cache (issue #635 part 4), which puts the
    /// tenant in use.
    pub async fn refresh_tenant(&self, tenant: &Tenant) -> Result<(), pulsus_clickhouse::ChError> {
        self.tenant_cache(tenant);
        self.refresh_pass(std::slice::from_ref(tenant)).await
    }

    /// Saves an accepted label-cache pass (issue #803): commits each
    /// tenant whose statement ended without error (issue #880: its age-out
    /// once an hour, then its header), counts one refresh failure per
    /// tenant whose statement failed, and returns the first such failure,
    /// as [`Self::refresh`] always has. A tenant that failed keeps its
    /// header while the others commit.
    pub(crate) fn commit_sweep(
        &self,
        outcome: super::refresh::SweepOutcome,
    ) -> Result<(), pulsus_clickhouse::ChError> {
        for (tenant, stamp) in outcome.swept {
            let slot = self.tenant_cache(&tenant);
            let series_count = {
                let mut index = slot.write_index();
                index.commit(stamp.now_ms, stamp.lower_bound_ms);
                slot.failed_at_ms.store(i64::MIN, Ordering::Relaxed);
                index.len() as u64
            };
            self.metrics
                .record_refresh(series_count, self.config.cache_max_series);
        }
        let returned = super::refresh::now_unix_ms();
        for tenant in &outcome.failed {
            self.tenant_cache(tenant)
                .failed_at_ms
                .store(returned, Ordering::Relaxed);
            self.metrics.record_refresh_failure();
        }
        outcome.first_error.map_or(Ok(()), Err)
    }

    /// One label-cache pass over `tenants` (issue #803): one read request,
    /// every tenant's statement on one server, run once more on another
    /// when that server fails. Only the accepted attempt is committed; when
    /// both attempts fail, every tenant keeps its header and counts one
    /// refresh failure. The rows either attempt applied stay (issue #880):
    /// each is a registration the store holds.
    async fn refresh_pass(&self, tenants: &[Tenant]) -> Result<(), pulsus_clickhouse::ChError> {
        let _one_pass = self.pass.lock().await;
        self.pass_locked(tenants).await
    }

    /// [`Self::refresh_pass`] with the one-pass lock already held.
    async fn pass_locked(&self, tenants: &[Tenant]) -> Result<(), pulsus_clickhouse::ChError> {
        let client = &self.client;
        let config = &self.config;
        let slots: Vec<(Tenant, Arc<TenantCache>)> = tenants
            .iter()
            .map(|t| (t.clone(), self.tenant_cache(t)))
            .collect();
        let slots = slots.as_slice();
        let outcome = client
            .run_read_request(
                move |avoid| async move {
                    client.rebind_avoiding(avoid);
                    let result = super::refresh::sweep_attempt(client, config, slots).await;
                    pulsus_clickhouse::Attempt {
                        result,
                        failure: client.server_failure(),
                    }
                },
                pulsus_clickhouse::ChError::from,
            )
            .await;
        match outcome {
            Ok(outcome) => self.commit_sweep(outcome),
            Err(err) => {
                let returned = super::refresh::now_unix_ms();
                for tenant in tenants {
                    self.tenant_cache(tenant)
                        .failed_at_ms
                        .store(returned, Ordering::Relaxed);
                    self.metrics.record_refresh_failure();
                }
                Err(err)
            }
        }
    }

    /// The tenants each pass reads, sorted.
    pub(crate) fn tenants_in_use(&self) -> Vec<Tenant> {
        let guard = match self.tenants.read() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        let mut out: Vec<Tenant> = guard.keys().cloned().collect();
        out.sort();
        out
    }

    /// `tenant`'s cache, started cold the first time a read asks for it.
    pub(crate) fn tenant_cache(&self, tenant: &Tenant) -> Arc<TenantCache> {
        {
            let guard = match self.tenants.read() {
                Ok(g) => g,
                Err(poisoned) => poisoned.into_inner(),
            };
            if let Some(slot) = guard.get(tenant) {
                return Arc::clone(slot);
            }
        }
        let mut guard = match self.tenants.write() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        Arc::clone(guard.entry(tenant.clone()).or_insert_with(|| {
            Arc::new(TenantCache::new(
                self.regex_capacity,
                super::refresh::now_unix_ms(),
            ))
        }))
    }

    /// `true` once at least one pass has committed (task-manager
    /// resolution #3 on issue #30: warm-empty counts as warm — a fresh
    /// cluster with no series yet must still become ready). Never holds
    /// the index lock across an `.await` (this method isn't even async),
    /// mirroring `ops::ready`'s own discipline.
    pub fn is_warm(&self) -> bool {
        self.empty_tenant().read_index().generation >= 1
    }

    /// Age since the last committed pass, in milliseconds
    /// (`now_ms - sweep_time_ms`) — `None` when cold (`generation == 0`).
    /// Code-review round-2 fix: the `/metrics` age gauge. Deliberately
    /// **not** a stored atomic — age changes continuously, so it is derived
    /// fresh on every call from the header's `sweep_time_ms` (the same
    /// recency anchor [`resolve_over`]'s upper-bound gate uses) and the
    /// wall clock.
    pub fn age_ms(&self) -> Option<u64> {
        let slot = self.empty_tenant();
        let (generation, sweep_time_ms) = {
            let index = slot.read_index();
            (index.generation, index.sweep_time_ms)
        };
        if generation == 0 {
            return None;
        }
        let now_ms = super::refresh::now_unix_ms();
        Some(now_ms.saturating_sub(sweep_time_ms).max(0) as u64)
    }

    pub fn metrics(&self) -> CacheMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Issue #778: when `tenant`'s last pass started, `None` while it is
    /// cold. The read cache keeps nothing newer than this allows.
    pub fn sweep_time_ms(&self, tenant: &Tenant) -> Option<i64> {
        self.sweep_time_ms_in(Access::Serve, tenant)
    }

    /// The empty tenant's cache: the single-tenant deployment's, and what
    /// readiness and the age gauge report.
    fn empty_tenant(&self) -> Arc<TenantCache> {
        self.tenant_cache(&Tenant::from_header(None, false).expect("the empty tenant"))
    }
}

/// The resident cache's own summary of itself: `numSeries` plus a
/// bounded, sorted-descending top-N by per-metric series count (issue #32
/// `status/tsdb`, task-manager resolution #2: "from the resident #30 cache,
/// zero extra ClickHouse — freshness = cache TTL"). Deliberately
/// never a full unbounded metric-name listing: a cardinality report is
/// only ever useful as a bounded "top offenders" view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsdbCacheSnapshot {
    pub num_series: u64,
    /// Sorted descending by count, ties broken ascending by name, capped
    /// at the request's `limit`, [`TSDB_TOP_METRIC_NAMES`] by default
    /// (issue #499).
    pub series_count_by_metric_name: Vec<(String, u64)>,
}

/// The default bound on `status/tsdb`'s `seriesCountByMetricName` (issue
/// #32); a request's `limit` sets its own (issue #499).
pub const TSDB_TOP_METRIC_NAMES: usize = 10;

/// [`LabelCache::tsdb_snapshot`]'s pure core, factored out the same way
/// [`resolve_over`] is: testable against a hand-built [`LabelIndex`]
/// with no `ChClient` at all.
pub(crate) fn tsdb_snapshot_over(snapshot: &LabelIndex, limit: usize) -> TsdbCacheSnapshot {
    let mut by_metric: Vec<(String, u64)> = snapshot
        .metrics()
        .map(|(name, ids)| (name.to_string(), ids.len() as u64))
        .collect();
    by_metric.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    by_metric.truncate(limit);
    TsdbCacheSnapshot {
        num_series: snapshot.len() as u64,
        series_count_by_metric_name: by_metric,
    }
}

impl LabelCache {
    /// Issue #32's `status/tsdb` accessor: a read of the tenant's index
    /// under its read lock (mirrors [`LabelCache::is_warm`]'s own
    /// discipline — never held across an `.await`, and this method isn't
    /// even async). A cold cache (`generation == 0`) yields an all-zero,
    /// empty summary rather than a ClickHouse fallback query (task-manager
    /// resolution #2: "no SQL variant for M2").
    pub fn tsdb_snapshot(&self, tenant: &Tenant, limit: usize) -> TsdbCacheSnapshot {
        tsdb_snapshot_over(&self.tenant_cache(tenant).read_index(), limit)
    }
}

impl SeriesResolver for LabelCache {
    fn resolve(
        &self,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> Resolution {
        let slot = self.tenant_cache(tenant);
        let snapshot = slot.read_index();
        resolve_over(
            &snapshot,
            &slot.regex_cache,
            &self.metrics,
            &self.config,
            tenant,
            metric_name,
            matchers,
            window,
        )
    }
}

impl LabelCache {
    /// Issue #31's addition: like [`SeriesResolver::resolve`], but carries
    /// each matched fingerprint's [`LabelSet`] — see [`LabelledResolution`]'s
    /// own doc for why the ordinary fetch path needs this (not just the
    /// now-removed cache-only fast path it was originally added for). Not
    /// part of the [`SeriesResolver`] trait itself (that contract is #30's
    /// and already depended on elsewhere with its narrower
    /// fingerprints-only signature) — an inherent method alongside it
    /// instead.
    pub fn resolve_labelled(
        &self,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> LabelledResolution {
        self.resolve_labelled_in(Access::Serve, tenant, metric_name, matchers, window)
    }

    /// Issue #917: runs `read` over `tenant`'s index under one read guard, so
    /// every resolution and listing `read` makes reads one snapshot.
    pub fn with_snapshot<R>(
        &self,
        tenant: &Tenant,
        read: impl FnOnce(&LabelSnapshot<'_>) -> R,
    ) -> R {
        self.with_snapshot_in(Access::Serve, tenant, read)
    }

    /// Issue #85 (M6-08c): resolves a name-less/regex-`__name__` selector
    /// over the name-keyed snapshot — see [`resolve_multi_metric_over`]
    /// and [`MultiMetricResolution`] for the contract (no SQL fallback here;
    /// degraded caches and cap breaches are named outcomes). `fanout_cap`
    /// is `ReaderConfig::promql_max_metric_fanout`; `scan_budget` (issue
    /// #89) is `ReaderConfig::promql_max_cache_scan` — both threaded per
    /// call by `MetricsEngine` rather than stored here (they are
    /// reader/query caps, not cache-shape parameters).
    pub fn resolve_multi_metric(
        &self,
        tenant: &Tenant,
        name_matchers: &[LabelMatcher],
        matchers: &[LabelMatcher],
        window: DataWindow,
        fanout_cap: u64,
        scan_budget: u64,
    ) -> MultiMetricResolution {
        self.resolve_multi_metric_in(
            Access::Serve,
            tenant,
            name_matchers,
            matchers,
            window,
            fanout_cap,
            scan_budget,
        )
    }
}

/// Issue #914: how a read reaches the label cache. `Serve` is a served
/// request's; `Preview` (explain-only) registers no tenant, keeps no
/// pattern in a tenant's table and moves no counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Serve,
    Preview,
}

impl LabelCache {
    /// Issue #914: `tenant`'s cache for a read with `access`. `Serve` is
    /// [`Self::tenant_cache`]. `Preview` reads the tenant's cache when it is
    /// in use and otherwise a cold one of its own, so nothing is
    /// registered and no pass ever reads it.
    fn slot(&self, tenant: &Tenant, access: Access) -> Arc<TenantCache> {
        match access {
            Access::Serve => self.tenant_cache(tenant),
            Access::Preview => {
                let guard = match self.tenants.read() {
                    Ok(g) => g,
                    Err(poisoned) => poisoned.into_inner(),
                };
                guard.get(tenant).cloned().unwrap_or_else(|| {
                    Arc::new(TenantCache::new(
                        self.regex_capacity,
                        super::refresh::now_unix_ms(),
                    ))
                })
            }
        }
    }

    /// Issue #914: `read` over `slot`'s index with the counters and patterns of
    /// `access`: the cache's own for `Serve`; for `Preview`, counters of
    /// the call's own and [`PreviewPatterns`] over the tenant's table.
    fn read_with<R>(
        &self,
        slot: &TenantCache,
        access: Access,
        read: impl FnOnce(&LabelIndex, &(dyn RegexSource + Sync), &CacheMetrics) -> R,
    ) -> R {
        let index = slot.read_index();
        match access {
            Access::Serve => read(&index, &slot.regex_cache, &self.metrics),
            Access::Preview => read(
                &index,
                &PreviewPatterns::new(&slot.regex_cache),
                &CacheMetrics::default(),
            ),
        }
    }

    /// Issue #914: [`Self::resolve_labelled`] with `access`.
    pub fn resolve_labelled_in(
        &self,
        access: Access,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> LabelledResolution {
        #[cfg(test)]
        resolve_probe::CALLS.with(|c| c.set(c.get() + 1));
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, metrics| {
            resolve_labelled_over(
                index,
                patterns,
                metrics,
                &self.config,
                tenant,
                metric_name,
                matchers,
                window,
            )
        })
    }

    /// Issue #914: [`Self::with_snapshot`] with `access`.
    pub fn with_snapshot_in<R>(
        &self,
        access: Access,
        tenant: &Tenant,
        read: impl FnOnce(&LabelSnapshot<'_>) -> R,
    ) -> R {
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, metrics| {
            read(&LabelSnapshot {
                index,
                regex_cache: patterns,
                metrics,
                config: &self.config,
                tenant,
            })
        })
    }

    /// Issue #914: [`Self::resolve_multi_metric`] with `access`.
    #[allow(clippy::too_many_arguments)]
    pub fn resolve_multi_metric_in(
        &self,
        access: Access,
        tenant: &Tenant,
        name_matchers: &[LabelMatcher],
        matchers: &[LabelMatcher],
        window: DataWindow,
        fanout_cap: u64,
        scan_budget: u64,
    ) -> MultiMetricResolution {
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, metrics| {
            resolve_multi_metric_over(
                index,
                patterns,
                metrics,
                &self.config,
                name_matchers,
                matchers,
                window,
                fanout_cap,
                scan_budget,
            )
        })
    }

    /// Why [`Self::resolve_multi_metric_in`] cannot answer for `window` and
    /// these matchers, asked before its walk.
    pub(super) fn unanswerable_in(
        &self,
        access: Access,
        tenant: &Tenant,
        name_matchers: &[LabelMatcher],
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> Option<FallbackReason> {
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, _, metrics| {
            let sets = [name_matchers, matchers];
            unanswerable(index, metrics, &self.config, &sets, window)
        })
    }

    /// Issue #980 part 2: how many resident series of `metric_name`
    /// `matchers` select, counted up to `limit + 1`, when the cache can
    /// judge a window ending at `window.end_ms`: the cache is built, the
    /// window ends no earlier than its last pass less the staleness
    /// tolerance, and every matcher can be evaluated in process. `None`
    /// otherwise. Moves no counter.
    pub fn resident_count_upto(
        &self,
        access: Access,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
        limit: usize,
    ) -> Option<usize> {
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, _| {
            if index.generation == 0 {
                return None;
            }
            let tolerance_ms =
                self.config.ttl.as_millis() as i64 * i64::from(self.config.staleness_multiplier);
            if window.end_ms.saturating_add(tolerance_ms) < index.sweep_time_ms {
                return None;
            }
            if first_matcher_requiring_re2_authority(matchers).is_some() {
                return None;
            }
            index
                .count_selected(metric_name, matchers, patterns, limit)
                .ok()
        })
    }

    /// Issue #983 part 2: how many resident series of `metric_name` that
    /// `matchers` select have their newest activity hour in `window`'s
    /// hours, by [`LabelIndex::count_in_hours_bounded`]: a lower bound on
    /// statement 1's rows. `None` when the cache was never built or a
    /// matcher needs ClickHouse's regex engine.
    #[allow(clippy::too_many_arguments)]
    pub fn resident_count_in_hours(
        &self,
        access: Access,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
        max_candidates: usize,
        limit: usize,
    ) -> Option<usize> {
        #[cfg(test)]
        hours_probe::CALLS.with(|c| c.set(c.get() + 1));
        if first_matcher_requiring_re2_authority(matchers).is_some() {
            return None;
        }
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, _| {
            if index.generation == 0 {
                return None;
            }
            index.count_in_hours_bounded(
                metric_name,
                matchers,
                patterns,
                window,
                max_candidates,
                limit,
            )
        })
    }

    /// Issue #980 part 3: the resident series of `metric_name` that
    /// `matchers` select, as `(fingerprint, labels)` sorted by fingerprint,
    /// under [`Self::resident_each_upto`]'s limits.
    #[allow(clippy::too_many_arguments)]
    pub fn resident_list_upto(
        &self,
        access: Access,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
        max_candidates: usize,
        max_matches: usize,
    ) -> Option<Vec<(Fingerprint, LabelSet)>> {
        self.resident_each_upto(
            access,
            tenant,
            metric_name,
            matchers,
            window,
            max_candidates,
            max_matches,
            |index, ids| {
                let mut pairs: Vec<(Fingerprint, LabelSet)> = ids
                    .iter()
                    .map(|&id| (index.fingerprint(id), index.label_set(id)))
                    .collect();
                pairs.sort_unstable_by_key(|(fp, _)| *fp);
                pairs
            },
        )
    }

    /// `take` over the resident series of `metric_name` that `matchers`
    /// select, in the cache's order and by its own label texts, when the
    /// cache can list them for a window ending at `window.end_ms` and the
    /// walk finds 1 to `max_matches` of them in at most `max_candidates`
    /// candidates. `None` otherwise. One read of one snapshot; moves no
    /// counter.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn resident_each_upto<R>(
        &self,
        access: Access,
        tenant: &Tenant,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
        max_candidates: usize,
        max_matches: usize,
        take: impl FnOnce(&LabelIndex, &[super::promql_label_index::SeriesId]) -> R,
    ) -> Option<R> {
        let slot = self.slot(tenant, access);
        self.read_with(&slot, access, |index, patterns, _| {
            if cannot_answer(index, &self.config, &[matchers], window).is_some() {
                return None;
            }
            let ids = index
                .select_bounded(metric_name, matchers, patterns, max_candidates, max_matches)
                .ok()??;
            Some(take(index, &ids))
        })
    }

    /// Issue #914: [`Self::sweep_time_ms`] with `access`.
    pub fn sweep_time_ms_in(&self, access: Access, tenant: &Tenant) -> Option<i64> {
        let slot = self.slot(tenant, access);
        let index = slot.read_index();
        (index.generation >= 1).then_some(index.sweep_time_ms)
    }
}

/// Issue #89 (plan v3/v4): a narrow, `#[doc(hidden)]` test seam letting the
/// isolated allocation-gate binary (`tests/multi_metric_scan_alloc.rs`)
/// reach the `pub(crate)` resolver core without exposing it as public API.
/// These items cannot live under `#[cfg(test)]` — an external integration
/// test binary does not see this crate's `cfg(test)` items, and gating
/// them behind a cargo feature would either not compile under the plain
/// `cargo test --workspace` CI lane (feature off) or ship the seam anyway
/// (feature on by default) — so `#[doc(hidden)] pub` is the smallest
/// CI-runnable surface (plan review round 3). Internals (`RegexCache`,
/// `CacheMetrics`, `LabelCacheConfig` construction) stay `pub(crate)`/
/// private; only the two opaque entry points below are public.
impl LabelIndex {
    /// `names` one-series metrics (`m000000`..), each with an empty
    /// [`LabelSet`] — mirrors the `#[cfg(test)]` `many_metric_snapshot`
    /// helper, but public so the isolated alloc-gate binary can build a
    /// large resident-cache fixture with no `ChClient`/network dependency.
    /// Warm and window-open (`generation: 1`, `covered_from_ms: 0`, a
    /// sweep timestamp far in the future) so control reaches the walk
    /// rather than one of the cold/stale/out-of-window short-circuits.
    #[doc(hidden)]
    pub fn with_distinct_metric_names_for_test(names: usize) -> LabelIndex {
        let mut index = LabelIndex::default();
        for i in 0..names {
            index.apply(
                Fingerprint::from_raw(i as u128),
                &format!("m{i:06}"),
                0,
                0,
                LabelSet::default,
            );
        }
        // Mirrors the `#[cfg(test)]` `BASE_SWEEP_MS` baseline: far larger
        // than any window used against this fixture, so the staleness gate
        // never fires.
        index.sweep_time_ms = 1_000_000_000_000;
        index.covered_from_ms = 0;
        index.generation = 1;
        index
    }
}

impl LabelCache {
    /// `tenant`'s header: generation, recency anchor and watermark (issue
    /// #880), for the live suites.
    #[doc(hidden)]
    pub fn header_for_test(&self, tenant: &Tenant) -> (u64, i64, i64) {
        let slot = self.tenant_cache(tenant);
        let index = slot.read_index();
        (index.generation, index.sweep_time_ms, index.watermark_ms)
    }

    /// TEST SEAM (issue #917, b7): counts one age-out on `tenant`'s index,
    /// as a pass that renumbers its series does, without renumbering.
    #[doc(hidden)]
    pub fn count_age_out_for_test(&self, tenant: &Tenant) {
        let slot = self.tenant_cache(tenant);
        let mut index = slot.write_index();
        index.renumbered = index.renumbered.saturating_add(1);
    }
}

/// Issue #917: where a label snapshot is: the passes and the age-outs its
/// index has committed, and its series count. A later snapshot with the
/// same age-out count holds the same series under the same ids, plus the
/// ones inserted since, numbered from the series count on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListingMark {
    pub passes: u64,
    pub age_outs: u64,
    pub len: usize,
}

/// Issue #917: one tenant's label index, read under one guard (see
/// [`LabelCache::with_snapshot`]).
pub struct LabelSnapshot<'a> {
    index: &'a LabelIndex,
    regex_cache: &'a (dyn RegexSource + Sync),
    metrics: &'a CacheMetrics,
    config: &'a LabelCacheConfig,
    tenant: &'a Tenant,
}

impl LabelSnapshot<'_> {
    /// [`LabelCache::resolve_labelled`] over this snapshot.
    pub fn resolve_labelled(
        &self,
        metric_name: &str,
        matchers: &[LabelMatcher],
        window: DataWindow,
    ) -> LabelledResolution {
        resolve_labelled_over(
            self.index,
            self.regex_cache,
            self.metrics,
            self.config,
            self.tenant,
            metric_name,
            matchers,
            window,
        )
    }

    /// Counts a regex this snapshot could not evaluate in process, as
    /// `pulsus_label_cache_misses_total{reason="regex_unsupported"}`, for a
    /// caller that refuses the request instead of resolving it here.
    pub fn count_regex_unsupported(&self) {
        self.metrics
            .miss_regex_unsupported_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Issue #917: `matchers` with each regex compiled once, for the
    /// checks one request makes against many series
    /// ([`LabelSnapshot::excluded`]). A pattern the table is full for is
    /// compiled here and not kept; `Err` names a pattern that cannot be
    /// evaluated in process, past the compile ceiling or not.
    pub fn compile<'m>(
        &self,
        matchers: &'m [LabelMatcher],
    ) -> Result<CompiledMatchers<'m>, FallbackReason> {
        let regexes = matchers
            .iter()
            .map(|matcher| match matcher.op {
                MatchOp::Re | MatchOp::Nre => self
                    .regex_cache
                    .compiled(&matcher.value)
                    .map(Some)
                    .map_err(|u| u.reason(&matcher.key)),
                MatchOp::Eq | MatchOp::Neq => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(CompiledMatchers { matchers, regexes })
    }

    /// Issue #917: [`LabelSnapshot::resolve_labelled`] over `matchers`
    /// compiled once by [`LabelSnapshot::compile`].
    pub fn resolve_compiled(
        &self,
        metric_name: &str,
        matchers: &CompiledMatchers<'_>,
        window: DataWindow,
    ) -> LabelledResolution {
        resolve_labelled_over(
            self.index,
            matchers,
            self.metrics,
            self.config,
            self.tenant,
            metric_name,
            matchers.matchers,
            window,
        )
    }

    /// Issue #917: true when `ids` is empty, or every id is listed under
    /// `metric_name` and `matchers` select none of them (as
    /// [`LabelIndex::select_from`] decides, the function that resolved the
    /// selector). An unlisted id or another metric's id: false.
    pub fn excluded(
        &self,
        metric_name: &str,
        matchers: &CompiledMatchers<'_>,
        ids: &[Fingerprint],
    ) -> bool {
        if ids.is_empty() {
            return true;
        }
        let metric = self.metric_symbol(metric_name);
        ids.iter()
            .all(|fp| self.excluded_one(metric, matchers, *fp))
    }

    /// Where this snapshot is (see [`ListingMark`]).
    pub fn mark(&self) -> ListingMark {
        ListingMark {
            passes: self.index.generation,
            age_outs: self.index.renumbered,
            len: self.index.len(),
        }
    }

    /// Issue #917: calls `each` with every series of `metric_name` the
    /// snapshot at `mark` listed. Valid only while this snapshot's age-out
    /// count is `mark`'s: the caller checks [`LabelSnapshot::mark`] first.
    /// A series that snapshot listed and did not resolve for a selector is
    /// one the selector does not select, since a series' labels never
    /// change. Allocates nothing.
    pub fn for_each_listed_at(
        &self,
        metric_name: &str,
        mark: ListingMark,
        each: &mut dyn FnMut(Fingerprint),
    ) {
        self.index
            .for_each_metric_fingerprint_before(metric_name, mark.len, each);
    }

    /// The symbol [`LabelSnapshot::excluded_one`] takes for `metric_name`;
    /// `None` when no listed series has that name.
    pub fn metric_symbol(&self, metric_name: &str) -> Option<u32> {
        self.index.symbol_of(metric_name)
    }

    /// [`LabelSnapshot::excluded`] for one id, allocating nothing:
    /// `metric` is [`LabelSnapshot::metric_symbol`] of the selector's
    /// metric.
    pub fn excluded_one(
        &self,
        metric: Option<u32>,
        matchers: &CompiledMatchers<'_>,
        fp: Fingerprint,
    ) -> bool {
        match (metric, self.index.find(fp)) {
            (Some(metric), Some(id)) if self.index.metric_symbol(id) == metric => !self
                .index
                .matches_one(id, matchers.matchers, &matchers.regexes),
            _ => false,
        }
    }
}

/// Issue #917: a selector's matchers with every regex compiled
/// ([`LabelSnapshot::compile`]).
pub struct CompiledMatchers<'m> {
    matchers: &'m [LabelMatcher],
    regexes: Vec<Option<Arc<Regex>>>,
}

/// Where a matcher's compiled pattern comes from: the bounded table, or a
/// selector's matchers compiled once for a request.
pub(crate) trait RegexSource {
    fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, Uncompiled>;
}

impl RegexSource for RegexCache {
    fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, Uncompiled> {
        RegexCache::compiled(self, pattern)
    }
}

impl RegexSource for CompiledMatchers<'_> {
    /// A pattern of these matchers, already compiled; any other is one
    /// they cannot answer.
    fn compiled(&self, pattern: &str) -> Result<Arc<Regex>, Uncompiled> {
        self.matchers
            .iter()
            .zip(&self.regexes)
            .find_map(|(m, re)| re.as_ref().filter(|_| m.value == pattern))
            .map(Arc::clone)
            .ok_or(Uncompiled::Unsupported)
    }
}

/// Issue #880: one tenant's cache driven through the pass's own batch path
/// ([`super::refresh::apply_batch`]) and commit with no `ChClient`, for the
/// peak-memory suite (`tests/promql_label_index_memory.rs`).
#[doc(hidden)]
pub struct LabelPassProbe {
    slot: TenantCache,
}

impl LabelPassProbe {
    #[doc(hidden)]
    pub fn new_for_test() -> Self {
        LabelPassProbe {
            slot: TenantCache::new(REGEX_CACHE_CAPACITY, 0),
        }
    }

    /// One batch of a pass, a build's or a feed's; `rows` is left empty.
    #[doc(hidden)]
    pub fn apply_batch_for_test(
        &self,
        rows: &mut Vec<super::rows::RegistrationRow>,
        build: bool,
        now_ms: i64,
        lower_bound_ms: i64,
    ) {
        super::refresh::apply_batch(&self.slot, rows, build, now_ms, lower_bound_ms);
    }

    /// Commits the pass, as an accepted attempt does.
    #[doc(hidden)]
    pub fn commit_for_test(&self, now_ms: i64, lower_bound_ms: i64) {
        self.slot.write_index().commit(now_ms, lower_bound_ms);
    }

    #[doc(hidden)]
    pub fn series_count_for_test(&self) -> usize {
        self.slot.read_index().len()
    }
}

/// Issue #89: an opaque probe over [`resolve_multi_metric_over`], reusing
/// [`RegexCache`] — the isolated alloc-gate binary's only way to reach the
/// `pub(crate)` resolver. Its name matcher is fixed at construction (a
/// reject-all `__name__` regex that matches no
/// [`LabelIndex::with_distinct_metric_names_for_test`] fixture name),
/// so every call examines up to `scan_budget + 1` names and rejects — the
/// binary measures only the resolver's own aux heap over that walk, never
/// any network/ClickHouse machinery (none exists here).
#[doc(hidden)]
pub struct MultiMetricScanProbe {
    regex_cache: RegexCache,
    metrics: CacheMetrics,
    config: LabelCacheConfig,
    name_matchers: Vec<LabelMatcher>,
    matchers: Vec<LabelMatcher>,
    window: DataWindow,
    fanout_cap: u64,
}

/// The in-memory probes' config: the production defaults.
fn probe_config() -> LabelCacheConfig {
    LabelCacheConfig {
        db: "pulsus".to_string(),
        series_table: "metric_series".to_string(),
        labels_table: "metric_labels".to_string(),
        window_ms: 24 * 3_600_000,
        cache_max_series: 50_000,
        ttl: Duration::from_secs(60),
        staleness_multiplier: DEFAULT_STALENESS_MULTIPLIER,
        // Never dispatches (the probes are in-memory only); the value is
        // the production default for shape parity.
        read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
        landing_table: "metric_landing".to_string(),
        feed_overlap_ms: 300_000,
    }
}

impl MultiMetricScanProbe {
    #[doc(hidden)]
    pub fn new_reject_all_for_test() -> Self {
        MultiMetricScanProbe {
            regex_cache: RegexCache::new(REGEX_CACHE_CAPACITY),
            metrics: CacheMetrics::default(),
            config: probe_config(),
            // Never matches any `m######` fixture name — every examined
            // name `continue`s, so the fingerprint loop never runs and no
            // `groups`/`matched` allocation happens on the success path.
            name_matchers: vec![LabelMatcher {
                key: "__name__".to_string(),
                op: MatchOp::Re,
                value: "zzz_no_such_metric_.*".to_string(),
            }],
            matchers: Vec::new(),
            window: DataWindow {
                start_ms: 0,
                end_ms: 1_000,
            },
            fanout_cap: 1_000,
        }
    }

    #[doc(hidden)]
    pub fn resolve_for_test(
        &self,
        snapshot: &LabelIndex,
        scan_budget: u64,
    ) -> MultiMetricResolution {
        resolve_multi_metric_over(
            snapshot,
            &self.regex_cache,
            &self.metrics,
            &self.config,
            &self.name_matchers,
            &self.matchers,
            self.window,
            self.fanout_cap,
            scan_budget,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Issue #133: guard-fires-at-the-accepted-max boundary proofs ---
    // Synthetic counts (the #96 `probe_fanout_bound` shape) — no
    // O(ceiling) resident cache is built; the extracted pure decisions
    // ARE the guard sites' comparisons.

    /// The examined-entry walk budget still trips at the maximum
    /// config-accepted `reader.promql_max_cache_scan` — the guard is not
    /// disable-able by any value config load accepts.
    #[test]
    fn scan_budget_still_trips_at_the_max_accepted_cache_scan() {
        let cap = pulsus_config::PROMQL_MAX_CACHE_SCAN_CEILING;
        assert!(scan_budget_exhausted(cap + 1, cap));
        assert!(!scan_budget_exhausted(cap, cap));
    }

    /// Issue #990: a pattern that stays in a tenant's table, and the table,
    /// are not the request's that brought it.
    #[test]
    fn the_table_of_patterns_is_no_requests() {
        let table = RegexCache::new(REGEX_CACHE_CAPACITY);
        let meter = pulsus_meter::Meter::default();
        for at in 0..REGEX_CACHE_CAPACITY {
            let pattern = format!("api-(a|b|c)-{at}.*");
            pulsus_meter::within(&meter, || drop(table.compiled(&pattern).expect("compiles")));
        }
        assert_eq!(table.len(), REGEX_CACHE_CAPACITY);
        assert_eq!(meter.signed(), 0, "kept");
        // The table is full: a further pattern is its caller's, who asks for
        // it once for every name.
        let name_matcher = LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Re,
            value: "nothing_(a|b|c)_.*".to_string(),
        };
        pulsus_meter::within(&meter, || {
            for at in 0..2_000 {
                let name = format!("metric_{at}_total");
                let matches =
                    cached_name_matches(&table, std::slice::from_ref(&name_matcher), &name);
                assert_eq!(matches, Ok(false));
            }
        });
        assert_eq!(table.len(), REGEX_CACHE_CAPACITY);
        assert_eq!(meter.signed(), 0, "one caller's");
        pulsus_meter::within(&meter, || drop(table));
        assert!(meter.signed() < 0, "the allocator counts here");
    }

    /// The matched-series cardinality guard still trips at the maximum
    /// config-accepted `reader.cache_max_series`.
    #[test]
    fn series_cap_still_trips_at_the_max_accepted_cache_max_series() {
        let cap = pulsus_config::CACHE_MAX_SERIES_CEILING;
        assert!(!within_cap(cap + 1, cap));
        assert!(within_cap(cap, cap));
    }

    fn labels(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::from_verbatim(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>(),
        )
    }

    fn config() -> LabelCacheConfig {
        LabelCacheConfig {
            db: "pulsus".to_string(),
            series_table: "metric_series".to_string(),
            labels_table: "metric_labels".to_string(),
            window_ms: 24 * 3_600_000,
            cache_max_series: 50_000,
            ttl: Duration::from_secs(60),
            staleness_multiplier: DEFAULT_STALENESS_MULTIPLIER,
            read_max_memory_bytes: 8 * 1024 * 1024 * 1024,
            landing_table: "metric_landing".to_string(),
            feed_overlap_ms: 300_000,
        }
    }

    /// `(metric_name, fingerprint, label pairs)` — a test-only shorthand for
    /// [`snapshot`]'s fixture entries, factored into a `type` alias purely
    /// to keep the function signature under clippy's type-complexity lint.
    type SnapshotEntry<'a> = (&'a str, Fingerprint, &'a [(&'a str, &'a str)]);

    /// A `sweep_time_ms` baseline far larger than any `window`/
    /// `covered_from_ms` value used by tests that are not specifically
    /// exercising the recency gate — keeps every such test's `window.end_ms
    /// <= sweep_time_ms + staleness_threshold_ms` trivially true regardless
    /// of `ttl`/`staleness_multiplier`, so only the tests that intend to
    /// probe [`FallbackReason::StaleCache`] need to reason about it.
    const BASE_SWEEP_MS: i64 = 1_000_000_000_000;

    /// A hand-built index holding `entries`, with this header.
    fn snapshot(
        entries: Vec<SnapshotEntry<'_>>,
        covered_from_ms: i64,
        sweep_time_ms: i64,
        generation: u64,
    ) -> LabelIndex {
        let mut index = LabelIndex::default();
        for (metric_name, fp, pairs) in entries {
            index.apply(fp, metric_name, 0, 0, || labels(pairs));
        }
        index.sweep_time_ms = sweep_time_ms;
        index.covered_from_ms = covered_from_ms;
        index.generation = generation;
        index
    }

    fn window(start_ms: i64, end_ms: i64) -> DataWindow {
        DataWindow { start_ms, end_ms }
    }

    fn resolve(
        snap: &LabelIndex,
        cfg: &LabelCacheConfig,
        metric_name: &str,
        matchers: &[LabelMatcher],
        data_window: DataWindow,
    ) -> Resolution {
        let regex_cache = RegexCache::new(REGEX_CACHE_CAPACITY);
        let metrics = CacheMetrics::default();
        resolve_over(
            snap,
            &regex_cache,
            &metrics,
            cfg,
            &Tenant::from_header(None, false).expect("the empty tenant"),
            metric_name,
            matchers,
            data_window,
        )
    }

    #[test]
    fn a_cold_cache_always_falls_back_regardless_of_window() {
        let snap = LabelIndex::default();
        assert_eq!(snap.generation, 0);
        let res = resolve(&snap, &config(), "up", &[], window(0, 1_000));
        match res {
            Resolution::SqlFallback { reason, .. } => {
                assert_eq!(reason, FallbackReason::ColdCache)
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn a_warm_in_window_query_with_no_matchers_returns_sorted_fingerprints() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(20), &[("job", "api")]),
                ("up", Fingerprint::from_raw(10), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        match resolve(&snap, &config(), "up", &[], window(0, 1_000)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [10, 20].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_metric_name_returns_an_empty_fingerprint_vector_not_a_fallback() {
        let snap = snapshot(vec![], 0, BASE_SWEEP_MS, 1);
        match resolve(&snap, &config(), "unknown_metric", &[], window(0, 1_000)) {
            Resolution::Fingerprints(fps) => assert!(fps.is_empty()),
            other => panic!("expected empty Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn eq_matcher_filters_to_the_matching_series() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [1].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    /// Absent-label negative-matcher parity (architect plan edge case 4):
    /// `label != "x"` must include series lacking the label entirely
    /// (Prometheus absent == `""`).
    #[test]
    fn neq_matcher_includes_series_missing_the_label_entirely() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Neq,
            value: "api".to_string(),
        };
        match resolve(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [2].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn re_matcher_evaluates_in_process_and_returns_sorted_fingerprints() {
        let snap = snapshot(
            vec![
                (
                    "http_requests_total",
                    Fingerprint::from_raw(30),
                    &[("status", "500")],
                ),
                (
                    "http_requests_total",
                    Fingerprint::from_raw(10),
                    &[("status", "503")],
                ),
                (
                    "http_requests_total",
                    Fingerprint::from_raw(20),
                    &[("status", "200")],
                ),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Re,
            value: "5..".to_string(),
        };
        match resolve(
            &snap,
            &config(),
            "http_requests_total",
            &[matcher],
            window(0, 1_000),
        ) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [10, 30].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn nre_matcher_negates_the_regex_result() {
        let snap = snapshot(
            vec![
                (
                    "http_requests_total",
                    Fingerprint::from_raw(1),
                    &[("status", "500")],
                ),
                (
                    "http_requests_total",
                    Fingerprint::from_raw(2),
                    &[("status", "200")],
                ),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Nre,
            value: "5..".to_string(),
        };
        match resolve(
            &snap,
            &config(),
            "http_requests_total",
            &[matcher],
            window(0, 1_000),
        ) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [2].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn an_uncompilable_regex_degrades_to_sql_fallback_with_the_matcher_key() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Re,
            value: "(unclosed".to_string(),
        };
        match resolve(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
            Resolution::SqlFallback { reason, sql } => {
                assert_eq!(
                    reason,
                    FallbackReason::RegexUnsupported {
                        key: "job".to_string()
                    }
                );
                assert!(sql.contains("metric_series"));
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    /// Issue #309: `\p{Alphabetic}` compiles in the Rust `regex` crate and
    /// has no table in RE2, so a **warm, in-window** cache used to answer it
    /// in-process — `200` with an empty result where upstream Prometheus
    /// (reference of record, #283) answers `400`. Every resolution path must
    /// instead degrade to storage, where #280's classifier owns the verdict.
    ///
    /// The metric-absent case is the load-bearing one: `resolve`/
    /// `resolve_labelled` return an empty result *without consulting a
    /// single matcher* when the name is not resident, so a per-series screen
    /// would miss it entirely.
    #[test]
    fn an_re2_undecidable_regex_is_never_answered_in_process() {
        const UNDECIDABLE: &str = r"\p{Alphabetic}";
        assert!(
            Regex::new(&format!("^(?:{UNDECIDABLE})$")).is_ok(),
            "premise: the Rust `regex` crate must ACCEPT {UNDECIDABLE:?}, \
             or this test guards nothing"
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Re,
            value: UNDECIDABLE.to_string(),
        };
        let expected = FallbackReason::RegexUnsupported {
            key: "job".to_string(),
        };

        let resident = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let absent = snapshot(vec![], 0, BASE_SWEEP_MS, 1);

        for (label, snap) in [("resident metric", &resident), ("absent metric", &absent)] {
            match resolve(
                snap,
                &config(),
                "up",
                std::slice::from_ref(&matcher),
                window(0, 1_000),
            ) {
                Resolution::SqlFallback { reason, sql } => {
                    assert_eq!(reason, expected, "{label}");
                    assert!(sql.contains("metric_series"), "{label}");
                }
                other => panic!("{label}: expected SqlFallback, got {other:?}"),
            }
            match resolve_labelled(
                snap,
                &config(),
                "up",
                std::slice::from_ref(&matcher),
                window(0, 1_000),
            ) {
                LabelledResolution::SqlFallback { reason, .. } => {
                    assert_eq!(reason, expected, "{label} (labelled)")
                }
                other => panic!("{label}: expected SqlFallback, got {other:?}"),
            }
        }

        // The name-less path: both matcher sets are screened. It has no SQL
        // fallback by design (#85), so the degradation is a named, loud
        // failure — never a silent empty result.
        match resolve_multi(
            &resident,
            &config(),
            &[name_re(UNDECIDABLE)],
            &[],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Unresolvable { reason } => assert_eq!(
                reason,
                FallbackReason::RegexUnsupported {
                    key: "__name__".to_string()
                }
            ),
            other => panic!("expected Unresolvable, got {other:?}"),
        }
        match resolve_multi(
            &resident,
            &config(),
            &[],
            std::slice::from_ref(&matcher),
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Unresolvable { reason } => assert_eq!(reason, expected),
            other => panic!("expected Unresolvable, got {other:?}"),
        }

        // The direct-compile site (a concrete-name selector's `__name__`
        // matchers) screens on its own — it never touches `RegexCache`.
        assert_eq!(
            concrete_name_matches(&[name_re(UNDECIDABLE)], "up"),
            Err(FallbackReason::RegexUnsupported {
                key: "__name__".to_string()
            })
        );

        // ... and the compiled-regex cache refuses it too, so no future
        // call site can reach an in-process verdict for it.
        assert_eq!(
            RegexCache::new(REGEX_CACHE_CAPACITY).is_match(UNDECIDABLE, "api"),
            Err(Uncompiled::Unsupported)
        );
    }

    /// The other half, and the one that matters more: over-rejecting breaks
    /// valid queries. A pattern both engines read identically must still be
    /// answered from the warm cache — no fallback, no rejection.
    #[test]
    fn a_portable_regex_is_still_answered_from_the_warm_cache() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        for pattern in ["ap.*", r"(?i)API", r"\d+|api", "a{1,1000}pi"] {
            let matcher = LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Re,
                value: pattern.to_string(),
            };
            match resolve(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
                Resolution::Fingerprints(fps) => {
                    assert_eq!(fps, [1].map(Fingerprint::from_raw), "{pattern}")
                }
                other => panic!("{pattern}: expected in-process Fingerprints, got {other:?}"),
            }
        }

        // Issue #317: a brace that opens no repetition is a LITERAL in
        // RE2, which the Rust crate used to reject outright — so
        // `a{bbb}c` took the storage round-trip this asymmetry existed to
        // serve. The rewrite gives the crate RE2's reading, so it is now
        // answered in-process, correctly, as a pattern matching neither
        // `api` nor `web`.
        for pattern in ["a{bbb}c", "a{,5}", r"a\{bbb\}c"] {
            let matcher = LabelMatcher {
                key: "job".to_string(),
                op: MatchOp::Re,
                value: pattern.to_string(),
            };
            match resolve(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
                Resolution::Fingerprints(fps) => assert!(fps.is_empty(), "{pattern}: {fps:?}"),
                other => panic!("{pattern}: expected in-process Fingerprints, got {other:?}"),
            }
        }
        // …and `a{bbb}c` really does match the literal string, both here
        // and (per the live differential) in RE2.
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Re,
            value: "a{bbb}c".to_string(),
        };
        let literal = snapshot(
            vec![("up", Fingerprint::from_raw(7), &[("job", "a{bbb}c")])],
            0,
            BASE_SWEEP_MS,
            1,
        );
        match resolve(&literal, &config(), "up", &[matcher], window(0, 1_000)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [7].map(Fingerprint::from_raw)),
            other => panic!("expected in-process Fingerprints, got {other:?}"),
        }
    }

    #[test]
    fn a_stale_cache_falls_back_with_the_observed_age() {
        let mut cfg = config();
        cfg.ttl = Duration::from_millis(1);
        cfg.staleness_multiplier = 1; // staleness_threshold_ms = 1
        // sweep_time_ms = 0; a query whose end reaches far past the 1ms
        // threshold must fall back, and `age_ms` must reflect how far past
        // the sweep the query's own end reaches (not wall-clock age).
        let snap = snapshot(vec![], 0, 0, 1);
        match resolve(&snap, &cfg, "up", &[], window(0, 1_000)) {
            Resolution::SqlFallback { reason, .. } => {
                assert_eq!(reason, FallbackReason::StaleCache { age_ms: 1_000 });
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    /// Recency-gate boundary tests (code-review round-2 fix, adjudicated
    /// rule): cache authoritative iff `start_ms >= covered_from_ms` AND
    /// `end_ms <= sweep_time_ms + staleness_threshold_ms`. `ttl = 100ms`,
    /// `staleness_multiplier = 3` -> `staleness_threshold_ms = 300`;
    /// `sweep_time_ms = 1_000`.
    fn recency_config() -> LabelCacheConfig {
        let mut cfg = config();
        cfg.ttl = Duration::from_millis(100);
        cfg.staleness_multiplier = 3;
        cfg
    }

    #[test]
    fn recency_gate_end_equal_to_sweep_time_is_cache_authoritative() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            1_000,
            1,
        );
        assert!(matches!(
            resolve(&snap, &recency_config(), "up", &[], window(0, 1_000)),
            Resolution::Fingerprints(_)
        ));
    }

    #[test]
    fn recency_gate_end_equal_to_sweep_time_plus_ttl_is_cache_authoritative() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            1_000,
            1,
        );
        // sweep_time_ms(1000) + ttl(100) = 1100.
        assert!(matches!(
            resolve(&snap, &recency_config(), "up", &[], window(0, 1_100)),
            Resolution::Fingerprints(_)
        ));
    }

    #[test]
    fn recency_gate_end_equal_to_the_staleness_threshold_is_cache_authoritative_inclusive() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            1_000,
            1,
        );
        // sweep_time_ms(1000) + staleness_threshold_ms(300) = 1300, inclusive.
        assert!(matches!(
            resolve(&snap, &recency_config(), "up", &[], window(0, 1_300)),
            Resolution::Fingerprints(_)
        ));
    }

    #[test]
    fn recency_gate_end_past_the_staleness_threshold_falls_back_to_sql() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            1_000,
            1,
        );
        match resolve(&snap, &recency_config(), "up", &[], window(0, 1_301)) {
            Resolution::SqlFallback { reason, .. } => {
                assert_eq!(reason, FallbackReason::StaleCache { age_ms: 301 });
            }
            other => panic!("expected SqlFallback(StaleCache), got {other:?}"),
        }
    }

    /// Correctness case for the recency gate (code-review round-2 fix): a
    /// series first seen *after* `sweep_time_ms` is structurally invisible
    /// to the in-process snapshot — this is the bounded, documented gap
    /// architecture.md §5.2 accepts, not a bug. It is recovered two ways:
    /// (a) once the query's own `end_ms` crosses the staleness threshold,
    /// the resolver forces the SQL fallback (which sees the real table);
    /// (b) after the *next* refresh, the snapshot itself picks the series
    /// up and answers it in-process.
    #[test]
    fn a_series_first_seen_after_sweep_time_is_recovered_via_fallback_then_via_the_next_refresh() {
        let cfg = recency_config();
        // Snapshot A: swept at sweep_time_ms = 1_000, before the new series
        // (fingerprint 2) was ever registered — it simply isn't there.
        let snap_a = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            0,
            1_000,
            1,
        );

        // (within the recency window) the cache answers, but of course
        // cannot know about a series it never swept.
        match resolve(&snap_a, &cfg, "up", &[], window(0, 1_100)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [1].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }

        // (b) once `end_ms` crosses the staleness threshold, the resolver
        // itself forces the SQL fallback rather than risk answering from a
        // snapshot that predates the query's own reach.
        match resolve(&snap_a, &cfg, "up", &[], window(0, 1_301)) {
            Resolution::SqlFallback {
                reason: FallbackReason::StaleCache { .. },
                ..
            } => {}
            other => panic!("expected SqlFallback(StaleCache), got {other:?}"),
        }

        // (a) after the next refresh sweeps the new series in, the
        // snapshot answers it in-process again — no permanent gap.
        let snap_b = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "web")]),
            ],
            0,
            1_100,
            2,
        );
        match resolve(&snap_b, &cfg, "up", &[], window(0, 1_150)) {
            Resolution::Fingerprints(fps) => assert_eq!(fps, [1, 2].map(Fingerprint::from_raw)),
            other => panic!("expected Fingerprints, got {other:?}"),
        }
    }

    /// The whole point of the time-awareness invariant (architect plan edge
    /// case 2): a query reaching further back than the cache's covered
    /// window must never be answered from the cache, even though the cache
    /// is warm and fresh.
    #[test]
    fn a_query_starting_before_the_covered_window_falls_back_out_of_window() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            10_000,
            BASE_SWEEP_MS,
            1,
        );
        match resolve(&snap, &config(), "up", &[], window(0, 20_000)) {
            Resolution::SqlFallback { reason, .. } => {
                assert_eq!(reason, FallbackReason::OutOfWindow)
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn a_query_fully_inside_the_covered_window_is_never_out_of_window() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            10_000,
            BASE_SWEEP_MS,
            1,
        );
        assert!(matches!(
            resolve(&snap, &config(), "up", &[], window(10_000, 20_000)),
            Resolution::Fingerprints(_)
        ));
    }

    #[test]
    fn a_match_exceeding_cache_max_series_falls_back_to_sql_not_a_giant_in_list() {
        let mut cfg = config();
        cfg.cache_max_series = 1;
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "api")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve(&snap, &cfg, "up", &[matcher], window(0, 1_000)) {
            Resolution::SqlFallback { reason, sql } => {
                assert_eq!(
                    reason,
                    FallbackReason::OverCardinality { matched: 2, cap: 1 }
                );
                // The matchers select from the label table in a sub-query
                // (issue #623); no fingerprint list is materialized.
                assert!(!sql.contains("IN (toUInt128"), "{sql}");
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn is_warm_semantics_are_generation_at_least_one() {
        // Warm-empty readiness (task-manager resolution #3): generation 1
        // with zero resident series must still be warm; generation 0 must
        // not be.
        assert!(LabelIndex::default().generation < 1);
        let warm_empty = snapshot(vec![], 0, BASE_SWEEP_MS, 1);
        assert!(warm_empty.generation >= 1);
    }

    /// Issue #917 (review round 2): a full table compiles a new pattern
    /// for the call and does not keep it; the kept one keeps working.
    #[test]
    fn regex_cache_compiles_without_keeping_once_at_capacity() {
        let cache = RegexCache::new(1);
        assert_eq!(cache.is_match("a", "a"), Ok(true));
        // Capacity is 1 and "a" already occupies it: "b" is answered, not
        // admitted.
        assert_eq!(cache.is_match("b", "b"), Ok(true));
        {
            let kept = cache.compiled.lock().expect("lock");
            assert!(kept.contains_key("a"), "the first pattern is kept");
            assert!(!kept.contains_key("b"), "the new one is not");
            assert_eq!(kept.len(), 1, "one kept");
        }
        assert_eq!(cache.is_match("b", "c"), Ok(false));
        // The already-cached pattern keeps working.
        assert_eq!(cache.is_match("a", "b"), Ok(false));
    }

    /// Issue #917 (review round 2): a pattern past the compile memory
    /// ceiling is reported as such, not as one only the storage engine
    /// can decide.
    #[test]
    fn regex_cache_reports_a_pattern_past_the_compile_ceiling() {
        let pattern = std::iter::repeat_n(r"[\x{80}-\x{10FFFF}]", 20_000)
            .collect::<Vec<_>>()
            .join("|");
        let got = RegexCache::new(4).is_match(&pattern, "x");
        assert!(
            matches!(&got, Err(Uncompiled::TooLarge(d)) if d.starts_with("expression too large")),
            "{got:?}"
        );
    }

    #[test]
    fn regex_cache_anchors_every_pattern() {
        let cache = RegexCache::new(4);
        // Unanchored "b" would match "ab" as a substring; anchored, it must not.
        assert_eq!(cache.is_match("b", "ab"), Ok(false));
        assert_eq!(cache.is_match("b", "b"), Ok(true));
    }

    #[test]
    fn regex_cache_rejects_an_uncompilable_pattern() {
        let cache = RegexCache::new(4);
        assert_eq!(
            cache.is_match("(unclosed", "x"),
            Err(Uncompiled::Unsupported)
        );
    }

    // --- resolve_labelled (issue #31) ---

    fn resolve_labelled(
        snap: &LabelIndex,
        cfg: &LabelCacheConfig,
        metric_name: &str,
        matchers: &[LabelMatcher],
        data_window: DataWindow,
    ) -> LabelledResolution {
        let regex_cache = RegexCache::new(REGEX_CACHE_CAPACITY);
        let metrics = CacheMetrics::default();
        resolve_labelled_over(
            snap,
            &regex_cache,
            &metrics,
            cfg,
            &Tenant::from_header(None, false).expect("the empty tenant"),
            metric_name,
            matchers,
            data_window,
        )
    }

    /// A request told to stop copies no more labels out of the cache.
    #[tokio::test]
    async fn a_stopped_request_copies_no_more_labels() {
        use pulsus_clickhouse::request_memory::{Requests, scope};
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(20), &[("job", "api")]),
                ("up", Fingerprint::from_raw(10), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let found = || match resolve_labelled(&snap, &config(), "up", &[], window(0, 1_000)) {
            LabelledResolution::Series { pairs, .. } => pairs.len(),
            other => panic!("expected Series, got {other:?}"),
        };
        for asks in [0, 1, 2] {
            let request = Requests::default().enter("/q", "id");
            request.stop_after(asks);
            assert_eq!(scope(request, async { found() }).await as u64, asks);
        }
    }

    #[test]
    fn resolve_labelled_returns_fingerprints_paired_with_their_labels() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(20), &[("job", "api")]),
                ("up", Fingerprint::from_raw(10), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        match resolve_labelled(&snap, &config(), "up", &[], window(0, 1_000)) {
            LabelledResolution::Series { pairs: series, .. } => {
                assert_eq!(series.len(), 2);
                // Sorted by fingerprint (10, 20).
                assert_eq!(series[0].0, Fingerprint::from_raw(10));
                assert_eq!(series[0].1.get("job"), Some("web"));
                assert_eq!(series[1].0, Fingerprint::from_raw(20));
                assert_eq!(series[1].1.get("job"), Some("api"));
            }
            other => panic!("expected Series, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_applies_matchers_identically_to_resolve() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve_labelled(&snap, &config(), "up", &[matcher], window(0, 1_000)) {
            LabelledResolution::Series { pairs: series, .. } => {
                assert_eq!(
                    series,
                    vec![(Fingerprint::from_raw(1), labels(&[("job", "api")]))]
                );
            }
            other => panic!("expected Series, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_of_a_cold_cache_falls_back_with_the_same_reason_as_resolve() {
        let snap = LabelIndex::default();
        match resolve_labelled(&snap, &config(), "up", &[], window(0, 1_000)) {
            LabelledResolution::SqlFallback { reason, .. } => {
                assert_eq!(reason, FallbackReason::ColdCache)
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_out_of_window_falls_back_to_the_same_sql_metric_series_routes_through() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[("job", "api")])],
            10_000,
            BASE_SWEEP_MS,
            1,
        );
        match resolve_labelled(&snap, &config(), "up", &[], window(0, 20_000)) {
            LabelledResolution::SqlFallback { reason, sql } => {
                assert_eq!(reason, FallbackReason::OutOfWindow);
                assert!(sql.contains("metric_series"));
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_an_unknown_metric_name_is_an_empty_series_not_a_fallback() {
        let snap = snapshot(vec![], 0, BASE_SWEEP_MS, 1);
        match resolve_labelled(&snap, &config(), "unknown_metric", &[], window(0, 1_000)) {
            LabelledResolution::Series { pairs: series, .. } => assert!(series.is_empty()),
            other => panic!("expected empty Series, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_over_cardinality_falls_back_to_sql() {
        let mut cfg = config();
        cfg.cache_max_series = 1;
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[("job", "api")]),
                ("up", Fingerprint::from_raw(2), &[("job", "api")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve_labelled(&snap, &cfg, "up", &[matcher], window(0, 1_000)) {
            LabelledResolution::SqlFallback { reason, .. } => {
                assert_eq!(
                    reason,
                    FallbackReason::OverCardinality { matched: 2, cap: 1 }
                );
            }
            other => panic!("expected SqlFallback, got {other:?}"),
        }
    }

    #[test]
    fn resolve_labelled_matches_resolve_on_which_fingerprints_hit() {
        // Differential-style sanity check: the two paths' matcher
        // evaluation must never diverge on the *set* of matched
        // fingerprints, only on whether labels are carried alongside.
        let snap = snapshot(
            vec![
                (
                    "http_requests_total",
                    Fingerprint::from_raw(30),
                    &[("status", "500")],
                ),
                (
                    "http_requests_total",
                    Fingerprint::from_raw(10),
                    &[("status", "503")],
                ),
                (
                    "http_requests_total",
                    Fingerprint::from_raw(20),
                    &[("status", "200")],
                ),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "status".to_string(),
            op: MatchOp::Re,
            value: "5..".to_string(),
        };
        let cfg = config();
        let plain = resolve(
            &snap,
            &cfg,
            "http_requests_total",
            std::slice::from_ref(&matcher),
            window(0, 1_000),
        );
        let labelled = resolve_labelled(
            &snap,
            &cfg,
            "http_requests_total",
            &[matcher],
            window(0, 1_000),
        );
        match (plain, labelled) {
            (Resolution::Fingerprints(fps), LabelledResolution::Series { pairs: series, .. }) => {
                let labelled_fps: Vec<Fingerprint> = series.iter().map(|(fp, _)| *fp).collect();
                assert_eq!(fps, labelled_fps);
            }
            other => panic!("expected matching Fingerprints/Series, got {other:?}"),
        }
    }

    // --- tsdb_snapshot_over (issue #32) ---

    #[test]
    fn tsdb_snapshot_over_a_cold_cache_is_empty() {
        let snap = tsdb_snapshot_over(&LabelIndex::default(), TSDB_TOP_METRIC_NAMES);
        assert_eq!(snap.num_series, 0);
        assert!(snap.series_count_by_metric_name.is_empty());
    }

    #[test]
    fn tsdb_snapshot_over_counts_series_and_sorts_by_metric_descending() {
        let snap = snapshot(
            vec![
                ("up", Fingerprint::from_raw(1), &[]),
                ("up", Fingerprint::from_raw(2), &[]),
                ("http_requests_total", Fingerprint::from_raw(3), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let summary = tsdb_snapshot_over(&snap, TSDB_TOP_METRIC_NAMES);
        assert_eq!(summary.num_series, 3);
        assert_eq!(
            summary.series_count_by_metric_name,
            vec![
                ("up".to_string(), 2),
                ("http_requests_total".to_string(), 1)
            ]
        );
    }

    #[test]
    fn tsdb_snapshot_over_ties_break_ascending_by_name() {
        let snap = snapshot(
            vec![
                ("zeta", Fingerprint::from_raw(1), &[]),
                ("alpha", Fingerprint::from_raw(2), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let summary = tsdb_snapshot_over(&snap, TSDB_TOP_METRIC_NAMES);
        assert_eq!(
            summary.series_count_by_metric_name,
            vec![("alpha".to_string(), 1), ("zeta".to_string(), 1)]
        );
    }

    // --- resolve_multi_metric_over (issue #85, M6-08c) ---

    fn name_re(pattern: &str) -> LabelMatcher {
        LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Re,
            value: pattern.to_string(),
        }
    }

    fn resolve_multi(
        snap: &LabelIndex,
        cfg: &LabelCacheConfig,
        name_matchers: &[LabelMatcher],
        matchers: &[LabelMatcher],
        data_window: DataWindow,
        fanout_cap: u64,
        scan_budget: u64,
    ) -> MultiMetricResolution {
        let regex_cache = RegexCache::new(REGEX_CACHE_CAPACITY);
        let metrics = CacheMetrics::default();
        resolve_multi_metric_over(
            snap,
            &regex_cache,
            &metrics,
            cfg,
            name_matchers,
            matchers,
            data_window,
            fanout_cap,
            scan_budget,
        )
    }

    #[test]
    fn multi_metric_matcher_only_groups_every_metric_with_matching_series() {
        let snap = snapshot(
            vec![
                ("bbb", Fingerprint::from_raw(2), &[("job", "api")]),
                ("aaa", Fingerprint::from_raw(1), &[("job", "api")]),
                ("ccc", Fingerprint::from_raw(3), &[("job", "web")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve_multi(
            &snap,
            &config(),
            &[],
            &[matcher],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Groups(groups) => {
                let groups = groups.groups();
                // Sorted by name; `ccc` (no matching series) is absent.
                let names: Vec<&str> = groups.iter().map(|g| g.metric_name.as_str()).collect();
                assert_eq!(names, vec!["aaa", "bbb"]);
                assert_eq!(groups[0].series[0].0, Fingerprint::from_raw(1));
                assert_eq!(groups[1].series[0].0, Fingerprint::from_raw(2));
            }
            other => panic!("expected Groups, got {other:?}"),
        }
    }

    #[test]
    fn multi_metric_name_regex_prunes_the_key_set_first() {
        let snap = snapshot(
            vec![
                ("http_total", Fingerprint::from_raw(1), &[]),
                ("http_errors", Fingerprint::from_raw(2), &[]),
                ("grpc_total", Fingerprint::from_raw(3), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        match resolve_multi(
            &snap,
            &config(),
            &[name_re("http_.*")],
            &[],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Groups(groups) => {
                let names: Vec<&str> = groups
                    .groups()
                    .iter()
                    .map(|g| g.metric_name.as_str())
                    .collect();
                assert_eq!(names, vec!["http_errors", "http_total"]);
            }
            other => panic!("expected Groups, got {other:?}"),
        }
    }

    #[test]
    fn multi_metric_negative_name_matcher_excludes_the_named_metric() {
        let snap = snapshot(
            vec![
                ("keep", Fingerprint::from_raw(1), &[]),
                ("drop", Fingerprint::from_raw(2), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let neq = LabelMatcher {
            key: "__name__".to_string(),
            op: MatchOp::Neq,
            value: "drop".to_string(),
        };
        match resolve_multi(
            &snap,
            &config(),
            &[neq],
            &[],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Groups(groups) => {
                let groups = groups.groups();
                assert_eq!(groups.len(), 1);
                assert_eq!(groups[0].metric_name, "keep");
            }
            other => panic!("expected Groups, got {other:?}"),
        }
    }

    /// A snapshot with `names` one-series metrics (`m0000`..), for the cap
    /// boundary tests.
    fn many_metric_snapshot(names: usize) -> LabelIndex {
        let mut index = LabelIndex::default();
        for i in 0..names {
            index.apply(
                Fingerprint::from_raw(i as u128),
                &format!("m{i:04}"),
                0,
                0,
                || labels(&[]),
            );
        }
        index.sweep_time_ms = BASE_SWEEP_MS;
        index.generation = 1;
        index
    }

    /// The adjudicated boundary (issuecomment-4997289437/-4997456745):
    /// exactly 1000 matched metric names pass under the default cap;
    /// 1001 reject with the named fan-out outcome.
    #[test]
    fn multi_metric_fanout_cap_passes_at_1000_and_rejects_at_1001() {
        let cfg = config();
        match resolve_multi(
            &many_metric_snapshot(1_000),
            &cfg,
            &[],
            &[],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::Groups(groups) => assert_eq!(groups.names_len(), 1_000),
            other => panic!("1000 matched metrics must pass at cap 1000, got {other:?}"),
        }
        match resolve_multi(
            &many_metric_snapshot(1_001),
            &cfg,
            &[],
            &[],
            window(0, 1_000),
            1_000,
            u64::MAX,
        ) {
            MultiMetricResolution::FanoutExceeded { matched, cap } => {
                assert_eq!(cap, 1_000);
                assert!(matched > 1_000, "reported matched is the breach point");
            }
            other => panic!("1001 matched metrics must reject at cap 1000, got {other:?}"),
        }
    }

    /// The cap is a config knob, not a constant: an override is honored
    /// in both directions.
    #[test]
    fn multi_metric_fanout_cap_override_is_honored() {
        let snap = many_metric_snapshot(3);
        assert!(matches!(
            resolve_multi(&snap, &config(), &[], &[], window(0, 1_000), 2, u64::MAX),
            MultiMetricResolution::FanoutExceeded { cap: 2, .. }
        ));
        assert!(matches!(
            resolve_multi(&snap, &config(), &[], &[], window(0, 1_000), 3, u64::MAX),
            MultiMetricResolution::Groups(_)
        ));
    }

    #[test]
    fn multi_metric_cold_stale_and_out_of_window_are_unresolvable_not_scans() {
        let cfg = config();
        // Cold.
        assert!(matches!(
            resolve_multi(
                &LabelIndex::default(),
                &cfg,
                &[],
                &[],
                window(0, 1_000),
                1_000,
                u64::MAX,
            ),
            MultiMetricResolution::Unresolvable {
                reason: FallbackReason::ColdCache
            }
        ));
        // Out of window.
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[])],
            10_000,
            BASE_SWEEP_MS,
            1,
        );
        assert!(matches!(
            resolve_multi(&snap, &cfg, &[], &[], window(0, 20_000), 1_000, u64::MAX),
            MultiMetricResolution::Unresolvable {
                reason: FallbackReason::OutOfWindow
            }
        ));
        // Stale.
        let mut stale_cfg = config();
        stale_cfg.ttl = Duration::from_millis(1);
        stale_cfg.staleness_multiplier = 1;
        let snap = snapshot(vec![("up", Fingerprint::from_raw(1), &[])], 0, 0, 1);
        assert!(matches!(
            resolve_multi(
                &snap,
                &stale_cfg,
                &[],
                &[],
                window(0, 1_000),
                1_000,
                u64::MAX
            ),
            MultiMetricResolution::Unresolvable {
                reason: FallbackReason::StaleCache { .. }
            }
        ));
    }

    #[test]
    fn multi_metric_total_series_over_cache_max_series_is_unresolvable() {
        let mut cfg = config();
        cfg.cache_max_series = 1;
        let snap = snapshot(
            vec![
                ("a", Fingerprint::from_raw(1), &[]),
                ("b", Fingerprint::from_raw(2), &[]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        assert!(matches!(
            resolve_multi(&snap, &cfg, &[], &[], window(0, 1_000), 1_000, u64::MAX),
            MultiMetricResolution::Unresolvable {
                reason: FallbackReason::OverCardinality { matched: 2, cap: 1 }
            }
        ));
    }

    #[test]
    fn multi_metric_uncompilable_name_regex_is_unresolvable() {
        let snap = snapshot(
            vec![("up", Fingerprint::from_raw(1), &[])],
            0,
            BASE_SWEEP_MS,
            1,
        );
        assert!(matches!(
            resolve_multi(
                &snap,
                &config(),
                &[name_re("(unclosed")],
                &[],
                window(0, 1_000),
                1_000,
                u64::MAX,
            ),
            MultiMetricResolution::Unresolvable {
                reason: FallbackReason::RegexUnsupported { .. }
            }
        ));
    }

    // --- scan-budget bound (issue #89, retroactive re-review) ---

    /// One metric name with `series_count` fingerprints, for the fingerprint-dimension
    /// scan-budget tests.
    fn many_fingerprint_snapshot(name: &str, series_count: usize) -> LabelIndex {
        let mut index = LabelIndex::default();
        for i in 0..series_count {
            index.apply(Fingerprint::from_raw(i as u128), name, 0, 0, || labels(&[]));
        }
        index.sweep_time_ms = BASE_SWEEP_MS;
        index.generation = 1;
        index
    }

    /// v2 test (a): the fingerprint-dimension bound — a single name with
    /// `N` (much greater than the budget) candidate fingerprints, a label
    /// matcher matching none, proves the per-fingerprint counter bails the
    /// walk at `budget + 1` regardless of `N`.
    #[test]
    fn multi_metric_scan_budget_bounds_the_walk() {
        let snap = many_fingerprint_snapshot("m", 10_000);
        let never_matches = LabelMatcher {
            key: "nonexistent".to_string(),
            op: MatchOp::Eq,
            value: "x".to_string(),
        };
        match resolve_multi(
            &snap,
            &config(),
            &[],
            &[never_matches],
            window(0, 1_000),
            1_000,
            4,
        ) {
            MultiMetricResolution::ScanBudgetExceeded { examined, cap } => {
                assert_eq!(
                    examined, 5,
                    "examined must stop at budget + 1, not scale with N"
                );
                assert_eq!(cap, 4);
            }
            other => panic!("expected ScanBudgetExceeded, got {other:?}"),
        }
    }

    /// v2 test (b): a selective query well under the budget still resolves
    /// — the scan budget must never false-reject a query that finishes
    /// examining a small candidate set.
    #[test]
    fn multi_metric_selective_query_under_scan_budget_still_groups() {
        let snap = snapshot(
            vec![
                ("aaa", Fingerprint::from_raw(1), &[("job", "api")]),
                ("bbb", Fingerprint::from_raw(2), &[("job", "api")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher = LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Eq,
            value: "api".to_string(),
        };
        match resolve_multi(
            &snap,
            &config(),
            &[],
            &[matcher],
            window(0, 1_000),
            1_000,
            10,
        ) {
            MultiMetricResolution::Groups(groups) => assert_eq!(groups.names_len(), 2),
            other => panic!("expected Groups under budget, got {other:?}"),
        }
    }

    /// Demoted secondary check (v2/v3 plan): the name-enumeration
    /// dimension bails at `budget + 1` regardless of the resident name
    /// universe's size — a reject-all name matcher costs exactly one
    /// budget unit per examined name, so the fingerprint loop never runs.
    /// **This test alone is vacuous against a regressed pre-loop
    /// `keys().collect() + sort` — a broken implementation that restores
    /// that O(N) step but keeps this loop counter reports the identical
    /// `examined == BUDGET + 1`.** The primary, non-vacuous proof of the fix is
    /// the bytes allocation gate in
    /// `crates/pulsus-read/tests/multi_metric_scan_alloc.rs` (round-2 plan
    /// review finding); this unit test is retained only as a cheap,
    /// hermetic secondary bound.
    #[test]
    fn multi_metric_scan_budget_is_scale_invariant_over_the_name_universe() {
        const BUDGET: u64 = 4;
        let nomatch = name_re("nomatch.*");
        for names in [2 * BUDGET as usize, 4 * BUDGET as usize] {
            match resolve_multi(
                &many_metric_snapshot(names),
                &config(),
                std::slice::from_ref(&nomatch),
                &[],
                window(0, 1_000),
                1_000,
                BUDGET,
            ) {
                MultiMetricResolution::ScanBudgetExceeded { examined, cap } => {
                    assert_eq!(examined, (BUDGET + 1) as usize, "universe size {names}");
                    assert_eq!(cap, BUDGET);
                }
                other => panic!("expected ScanBudgetExceeded for universe {names}, got {other:?}"),
            }
        }
    }

    // --- concrete_name_matches (issue #85: name_matchers over a
    // concrete-name selector) ---

    #[test]
    fn concrete_name_matches_evaluates_every_operator_anchored() {
        let name = "http_requests_total";
        for (matcher, want) in [
            (name_re("http_.*"), true),
            (name_re("http"), false), // anchored: no substring match
            (
                LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Nre,
                    value: "grpc_.*".to_string(),
                },
                true,
            ),
            (
                LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Eq,
                    value: name.to_string(),
                },
                true,
            ),
            (
                LabelMatcher {
                    key: "__name__".to_string(),
                    op: MatchOp::Neq,
                    value: name.to_string(),
                },
                false,
            ),
        ] {
            assert_eq!(
                concrete_name_matches(std::slice::from_ref(&matcher), name).unwrap(),
                want,
                "{matcher:?}"
            );
        }
        assert!(matches!(
            concrete_name_matches(&[name_re("(unclosed")], name),
            Err(FallbackReason::RegexUnsupported { .. })
        ));
    }

    #[test]
    fn tsdb_snapshot_over_caps_at_the_top_n_metric_names() {
        const NAMES: [&str; TSDB_TOP_METRIC_NAMES + 5] = [
            "m00", "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11",
            "m12", "m13", "m14",
        ];
        let entries: Vec<SnapshotEntry<'_>> = NAMES
            .iter()
            .enumerate()
            .map(|(i, name)| -> SnapshotEntry<'_> {
                (name, Fingerprint::from_raw(i as u128), &[][..])
            })
            .collect();
        let snap = snapshot(entries, 0, BASE_SWEEP_MS, 1);
        let summary = tsdb_snapshot_over(&snap, TSDB_TOP_METRIC_NAMES);
        assert_eq!(
            summary.series_count_by_metric_name.len(),
            TSDB_TOP_METRIC_NAMES
        );
    }

    /// Issue #499, R1: the request's `limit` cuts the list, keeping the
    /// largest; the series count is the whole cache's.
    #[test]
    fn tsdb_snapshot_over_cuts_at_the_requested_limit() {
        const NAMES: [&str; 15] = [
            "m00", "m01", "m02", "m03", "m04", "m05", "m06", "m07", "m08", "m09", "m10", "m11",
            "m12", "m13", "m14",
        ];
        let entries: Vec<SnapshotEntry<'_>> = NAMES
            .iter()
            .enumerate()
            .map(|(i, name)| -> SnapshotEntry<'_> {
                (name, Fingerprint::from_raw(i as u128), &[][..])
            })
            .collect();
        let snap = snapshot(entries, 0, BASE_SWEEP_MS, 1);
        let three = tsdb_snapshot_over(&snap, 3);
        assert_eq!(
            three.series_count_by_metric_name,
            [("m00", 1), ("m01", 1), ("m02", 1)].map(|(n, c)| (n.to_string(), c))
        );
        assert_eq!(three.num_series, 15);
        assert_eq!(
            tsdb_snapshot_over(&snap, 100)
                .series_count_by_metric_name
                .len(),
            15
        );
    }

    /// Issue #803 (T6): an accepted pass in which one tenant's statement
    /// failed for a reason other than a server failure keeps that tenant's
    /// header, commits the others, counts one failure and returns it. Issue
    /// #880: the pass applied fingerprint 42 to t2's index before the
    /// commit.
    #[tokio::test(flavor = "multi_thread")]
    async fn commit_sweep_keeps_the_tenants_that_succeeded() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::refresh::{PassStamp, SweepOutcome};
        use crate::metrics::stub_server::{Mode, StubServer};

        let stub = StubServer::start(Mode::Code(60));
        let cache = LabelCache::new(stub_client(&[&stub]).await, cache_config());
        let t1 = Tenant::from_header(None, false).expect("the empty tenant");
        let t2 = Tenant::from_header(Some(&http::HeaderValue::from_static("t2")), false)
            .expect("tenant t2");
        for t in [&t1, &t2] {
            *cache.tenant_cache(t).write_index() = snapshot(Vec::new(), 0, BASE_SWEEP_MS, 1);
        }
        let fp = Fingerprint::from_raw(42);
        cache
            .tenant_cache(&t2)
            .write_index()
            .apply(fp, "up", 0, 0, LabelSet::default);
        let failures_before = cache.metrics.snapshot().refresh_failures_total;
        let out = cache.commit_sweep(SweepOutcome {
            swept: vec![(
                t2.clone(),
                PassStamp {
                    now_ms: BASE_SWEEP_MS,
                    lower_bound_ms: 0,
                },
            )],
            failed: vec![t1.clone()],
            first_error: Some(pulsus_clickhouse::ChError::Server {
                code: 241,
                message: "Code: 241. DB::Exception: memory".to_string(),
            }),
        });
        assert!(
            matches!(
                out,
                Err(pulsus_clickhouse::ChError::Server { code: 241, .. })
            ),
            "{out:?}"
        );
        let s2 = cache.tenant_cache(&t2);
        assert_eq!(s2.read_index().generation, 2, "t2 committed");
        assert!(
            s2.read_index().find(fp).is_some(),
            "t2 holds the applied series"
        );
        assert_eq!(
            cache.tenant_cache(&t1).read_index().generation,
            1,
            "t1 keeps its header"
        );
        assert_eq!(
            cache.metrics.snapshot().refresh_failures_total - failures_before,
            1
        );
    }

    /// **L1**: an id set is excluded when every id is listed under the
    /// metric and the matchers select none; an unlisted id, another
    /// metric's id, or a selected id is not.
    #[test]
    fn excluded_holds_only_listed_unselected_ids_of_the_metric() {
        let metric_id = |i: u128| Fingerprint::from_raw(100 + i);
        let n0 = Fingerprint::from_raw(200);
        let index = snapshot(
            vec![
                ("m", metric_id(0), &[("i", "0")]),
                ("m", metric_id(1), &[("i", "1")]),
                ("m", metric_id(2), &[("i", "2")]),
                ("n", n0, &[("i", "0")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let regex_cache = RegexCache::new(REGEX_CACHE_CAPACITY);
        let metrics = CacheMetrics::default();
        let cfg = config();
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let snap = LabelSnapshot {
            index: &index,
            regex_cache: &regex_cache,
            metrics: &metrics,
            config: &cfg,
            tenant: &tenant,
        };
        let ms = [LabelMatcher {
            key: "i".to_string(),
            op: MatchOp::Eq,
            value: "0".to_string(),
        }];
        let ms = snap.compile(&ms).expect("compiles");
        assert!(
            snap.excluded("m", &ms, &[metric_id(1), metric_id(2)]),
            "listed, not selected"
        );
        assert!(!snap.excluded("m", &ms, &[metric_id(0)]), "selected");
        assert!(!snap.excluded("m", &ms, &[metric_id(9)]), "not listed");
        assert!(!snap.excluded("m", &ms, &[n0]), "another metric's id");
        assert!(snap.excluded("m", &ms, &[]), "nothing to check");
    }

    // ---- issue #914: the preview access ----

    fn tenant_named(name: &'static str) -> Tenant {
        Tenant::from_header(Some(&http::HeaderValue::from_static(name)), false)
            .expect("a valid tenant")
    }

    /// U6: a preview of an unseen tenant registers no tenant and moves no
    /// counter, and resolves as a cold cache; a served read registers the
    /// tenant and counts the cold miss.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_preview_registers_no_tenant_and_counts_nothing() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};

        let stub = StubServer::start(Mode::Code(60));
        let cache = LabelCache::new(stub_client(&[&stub]).await, cache_config());
        let unseen = tenant_named("u914");
        let tenants = cache.tenants_in_use();
        let metrics = cache.metrics();

        let res = cache.resolve_labelled_in(Access::Preview, &unseen, "m", &[], window(0, 1_000));
        assert!(
            matches!(
                res,
                LabelledResolution::SqlFallback {
                    reason: FallbackReason::ColdCache,
                    ..
                }
            ),
            "{res:?}"
        );
        cache.with_snapshot_in(Access::Preview, &unseen, |snap| {
            let _ = snap.resolve_labelled("m", &[], window(0, 1_000));
        });
        assert_eq!(cache.sweep_time_ms_in(Access::Preview, &unseen), None);
        assert_eq!(cache.tenants_in_use(), tenants, "no tenant registered");
        assert_eq!(cache.metrics(), metrics, "no counter moved");

        // Control: the served read registers the tenant and counts.
        let _ = cache.resolve_labelled_in(Access::Serve, &unseen, "m", &[], window(0, 1_000));
        assert!(cache.tenants_in_use().contains(&unseen), "registered");
        assert_eq!(
            cache.metrics().miss_cold_total,
            metrics.miss_cold_total + 1,
            "the served read counts its cold miss"
        );
    }

    /// U6b: a preview resolves a regex in process without taking a place in
    /// the tenant's pattern table, so the place is left for a served read.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_preview_takes_no_place_in_the_pattern_table() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};

        let stub = StubServer::start(Mode::Code(60));
        let cache = LabelCache::new(stub_client(&[&stub]).await, cache_config());
        let tenant = tenant_named("t914");
        let slot = cache.tenant_cache(&tenant);
        let (first_id, second_id) = (Fingerprint::from_raw(1), Fingerprint::from_raw(2));
        *slot.write_index() = snapshot(
            vec![
                ("m", first_id, &[("job", "a")]),
                ("m", second_id, &[("job", "b")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        for i in 0..REGEX_CACHE_CAPACITY - 1 {
            slot.regex_cache
                .compiled(&format!("p{i}"))
                .expect("a plain pattern compiles");
        }
        let kept = || slot.regex_cache.compiled.lock().expect("table").len();
        assert_eq!(kept(), REGEX_CACHE_CAPACITY - 1);
        let re = |v: &str| LabelMatcher {
            key: "job".to_string(),
            op: MatchOp::Re,
            value: v.to_string(),
        };

        let previewed = cache.resolve_labelled_in(
            Access::Preview,
            &tenant,
            "m",
            &[re("a|x")],
            window(0, 1_000),
        );
        match previewed {
            LabelledResolution::Series { pairs, .. } => {
                assert_eq!(pairs, vec![(first_id, labels(&[("job", "a")]))])
            }
            other => panic!("the preview answers in process: {other:?}"),
        }
        assert_eq!(kept(), REGEX_CACHE_CAPACITY - 1, "one free place left");

        let served =
            cache.resolve_labelled_in(Access::Serve, &tenant, "m", &[re("b|y")], window(0, 1_000));
        match served {
            LabelledResolution::Series { pairs, .. } => {
                assert_eq!(pairs, vec![(second_id, labels(&[("job", "b")]))])
            }
            other => panic!("the served read answers in process: {other:?}"),
        }
    }

    /// **TW-1** (issue #989 part W): `whole` is true exactly when the
    /// matchers select every series the tenant's index holds for the
    /// metric. The same query and the same pairs differ by tenant when the
    /// tenants hold different series; another metric's series never count.
    #[tokio::test(flavor = "multi_thread")]
    async fn tw1_whole_is_the_tenants_whole_cached_metric() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};

        let stub = StubServer::start(Mode::Code(60));
        let cache = LabelCache::new(stub_client(&[&stub]).await, cache_config());
        let default = Tenant::from_header(None, false).expect("the default tenant");
        let t2 = tenant_named("t2");
        let fp = Fingerprint::from_raw;
        *cache.tenant_cache(&default).write_index() = snapshot(
            vec![
                ("m", fp(1), &[("i", "a"), ("job", "x")]),
                ("m", fp(2), &[("i", "b"), ("job", "x")]),
                ("n", fp(9), &[("i", "a"), ("job", "x")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        *cache.tenant_cache(&t2).write_index() = snapshot(
            vec![
                ("m", fp(1), &[("i", "a"), ("job", "x")]),
                ("m", fp(2), &[("i", "b"), ("job", "x")]),
                ("m", fp(3), &[("i", "c"), ("job", "y")]),
            ],
            0,
            BASE_SWEEP_MS,
            1,
        );
        let matcher_of = |key: &str, op: MatchOp, value: &str| LabelMatcher {
            key: key.to_string(),
            op,
            value: value.to_string(),
        };
        let series_a = (fp(1), labels(&[("i", "a"), ("job", "x")]));
        let series_b = (fp(2), labels(&[("i", "b"), ("job", "x")]));
        let series_c = (fp(3), labels(&[("i", "c"), ("job", "y")]));
        // (tenant, metric, matchers, pairs, whole)
        type Row<'r> = (
            &'r Tenant,
            &'r str,
            Vec<LabelMatcher>,
            Vec<(Fingerprint, LabelSet)>,
            bool,
        );
        let rows: Vec<Row<'_>> = vec![
            (
                &default,
                "m",
                vec![],
                vec![series_a.clone(), series_b.clone()],
                true,
            ),
            (
                &t2,
                "m",
                vec![],
                vec![series_a.clone(), series_b.clone(), series_c.clone()],
                true,
            ),
            (
                &default,
                "m",
                vec![matcher_of("job", MatchOp::Eq, "x")],
                vec![series_a.clone(), series_b.clone()],
                true,
            ),
            (
                &t2,
                "m",
                vec![matcher_of("job", MatchOp::Eq, "x")],
                vec![series_a.clone(), series_b.clone()],
                false,
            ),
            (
                &default,
                "m",
                vec![matcher_of("i", MatchOp::Re, "a|c")],
                vec![series_a.clone()],
                false,
            ),
            (
                &t2,
                "m",
                vec![matcher_of("i", MatchOp::Re, "a|c")],
                vec![series_a.clone(), series_c.clone()],
                false,
            ),
            (
                &default,
                "m",
                vec![matcher_of("i", MatchOp::Eq, "none")],
                vec![],
                false,
            ),
            (
                &t2,
                "m",
                vec![matcher_of("i", MatchOp::Eq, "none")],
                vec![],
                false,
            ),
            (&default, "absent", vec![], vec![], true),
            (&t2, "absent", vec![], vec![], true),
        ];
        for (tenant, metric, matchers, want_pairs, want_whole) in rows {
            let got = cache.resolve_labelled_in(
                Access::Serve,
                tenant,
                metric,
                &matchers,
                window(0, 1_000),
            );
            assert_eq!(
                got,
                LabelledResolution::Series {
                    pairs: want_pairs,
                    whole: want_whole,
                },
                "TW-1 {tenant:?} {metric} {matchers:?}"
            );
        }
    }
}

/// Issue #983 part 2, tests only: the
/// [`LabelCache::resident_count_in_hours`] calls on this thread.
#[cfg(test)]
pub(crate) mod hours_probe {
    thread_local! {
        pub(crate) static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
}

/// Tests only (issue #989 step 3.1): the
/// [`LabelCache::resolve_labelled_in`] calls on this thread.
#[cfg(test)]
pub(crate) mod resolve_probe {
    thread_local! {
        pub(crate) static CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }
}
