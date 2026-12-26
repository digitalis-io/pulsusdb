//! `MetricsEngine` — orchestrates `pulsus_promql::plan` -> resolve/fetch ->
//! `pulsus_promql::evaluate`, mirroring [`crate::logql::LogQlEngine`]'s
//! shape (`query`/`query_explained`, `EngineConfig`-style owned config).
//! This module is the **only** place in the workspace that calls into
//! both `pulsus_promql` (the pure planner/evaluator) and `pulsus_read`'s
//! own ClickHouse-touching machinery (`ChClient`, `LabelCache`) — every
//! actual PromQL semantic (resets, extrapolation, staleness, Kahan,
//! `histogram_quantile`) lives in `pulsus-promql` and is not re-derived
//! here; this module's whole job is I/O: turn a [`SelectorSpec`] into
//! fetched samples.
//!
//! **Concurrency contract (ratified, task-manager pre-approved on issue
//! #31's plan amendment §2):** `query`/`query_explained` issue **every**
//! selector's resolve+fetch concurrently via [`futures::future::join_all`]
//! over the full selector set — satisfying "binary expressions evaluate
//! both sides concurrently" at the I/O layer, since both sides of every
//! binop are themselves selectors (or trees of selectors) in that same
//! set. `pulsus_promql::evaluate` then runs serially over the assembled
//! [`SeriesData`] — the evaluator is pure CPU with no I/O, so the
//! latency-relevant concurrency is entirely at this fetch layer.
//! Fingerprint sets `>= 500` additionally split into parallel chunk
//! fetches *within* one selector (edge case 7).
//!
//! **`X-Pulsus-Explain` carries real SQL** (code review round 1, finding
//! 5): every `sample_fetch` stage's SQL is built once, synchronously, in
//! `query_inner`'s phase-1 loop (a pure function of `(selector,
//! resolution, window)` — see [`listed_statements`]/
//! [`sample::sample_fetch_subquery`]) and handed pre-built into phase
//! 2's concurrent fetches, so the explain trace and the actual executed
//! SQL can never drift. A cache-hit selector splitting into >1 chunk
//! surfaces only the first chunk's SQL plus a `"(+N more chunks...)"`
//! note (chunk SQL is textually identical modulo the `IN (...)` list, so
//! per-chunk explain entries would be O(chunks) noise for no new
//! information).

use std::collections::{HashMap, HashSet};
use std::future::Future;

use futures::future::{join, join_all};
use pulsus_clickhouse::{ChClient, ChError, ChRow, QuerySettings};
use pulsus_model::{Fingerprint, FpLiteral, LabelSet, NativeHistogram, Tenant};
use pulsus_promql::parser::Expr;
use pulsus_promql::{
    DEFAULT_LOOKBACK_MS, FetchedSeries, InstantSample, Labels, PlanParams, QueryValue, RangeSeries,
    Sample, SelectorId, SelectorSpec, SeriesData,
};

use super::charge::{ChargeRule, LabelledClass, Meter, Metered};
use super::compile;
use super::compiled::{CompiledQuery, Front, MemoryGate, MemoryMode};
use super::labels::MetricSeriesGroup;
use super::matcher::{DataWindow, DiscoveryFilter};
use super::promql_recent::{Kind, Recent};
use super::render::names::LabelSource;
use super::render::sample::{self, MultiSql, listed_statements, multi_statements};
use super::render::{self, Continuation, Statement, Then};
use super::sample_rows::{
    HistSampleRow, LabelledPairedRow, MultiHistSampleRow, MultiSampleRow, PairedSampleRow,
    SampleRow,
};
use super::series::{
    ByIndex, MultiAnswer, Naming, Note, Route, Taken, multi_answer, name_accepts, route,
};
use super::shape::{
    Candidates, Choice, LevelPart, NodeForm, NodePlan, NodeStatement, PushedKind, Shape, SidedForm,
    Sides, StagedKind, StagedNode, StagedNodes,
};
use crate::compile::fold::Pred;
use crate::logql::error::{ReadError, TooBroadReason};
use crate::logql::exec::{
    HistMatrixSeries, HistOrFloat, HistVectorSample, MatrixSeries, QueryResult, VectorSample,
};
use crate::logql::explain::PlanExplain;

/// Mints a resolved fingerprint set into the only form that may enter SQL
/// (issue #498). Every `super::render::sample` builder takes `&[FpLiteral]`, so a raw
/// identity cannot reach a statement: above `2^64` a bare decimal literal
/// is read by ClickHouse as `Float64` and silently matches the wrong row.
/// One allocation per statement built, 16 bytes per fingerprint.
fn sql_literals(fps: &[Fingerprint]) -> Vec<FpLiteral> {
    fps.iter().copied().map(Fingerprint::sql_literal).collect()
}

/// Issue #989 step 7: a listed side's pairs, each ID minted, for
/// [`super::render::grouped::listed_side`].
fn minted_pairs(pairs: &[(Fingerprint, LabelSet)]) -> Vec<(FpLiteral, &LabelSet)> {
    pairs.iter().map(|(fp, l)| (fp.sql_literal(), l)).collect()
}

/// Owned table configuration a [`MetricsEngine`] plans every query
/// against — mirrors [`crate::logql::EngineConfig`]'s "owned `String`s, no
/// borrowed lifetime on the engine itself" shape.
#[derive(Debug, Clone)]
pub struct MetricsConfig {
    /// Carried for parity with [`crate::logql::EngineConfig`]; the
    /// generated SQL never table-prefixes (the connection's default
    /// database resolves the unqualified table names).
    pub db: String,
    /// `metric_samples`.
    pub samples_table: String,
    /// `metric_hist_samples` (M7-A5a) — the dual-read's complementary
    /// native-histogram table, `_dist`-aware exactly like `samples_table`
    /// (co-sharded Metrics family). Every metrics fetch reads BOTH tables
    /// (compound-PK-pruned) and 2-way-merges by `unix_milli`; a single-type
    /// series' complementary read touches zero granules (EXPLAIN gate).
    pub hist_samples_table: String,
    /// `metric_series` — needed for the `SqlFallback` path's label
    /// hydration query ([`super::render::series::series_labels_by_fingerprint`]) and
    /// (issue #32) the discovery endpoints' own `metric_series`-backed
    /// query ([`super::sql::discovery_query`]).
    pub series_table: String,
    /// `metric_labels` — one row per series, keyed `(metric_name,
    /// fingerprint)` (issue #623). Every read that needs a series' labels
    /// takes them from its own row here; `_dist`-aware like `series_table`.
    pub labels_table: String,
    /// `metric_label_index` (issue #635): one row per key, value and series,
    /// sorted by them; `_dist`-aware like `labels_table`. A name-less read
    /// with a positive label matcher, and the label endpoints, read it.
    pub label_index_table: String,
    /// `metric_label_values` (issue #635): one row per key and value.
    /// **Never** `_dist`-suffixed: it is named locally inside a statement
    /// dispatched with `distributed_product_mode = 'local'`.
    pub label_values_table: String,
    /// `metric_exemplars` (issue #501 part 2): every stored exemplar,
    /// `/api/v1/query_exemplars`' table; `_dist`-aware like `series_table`.
    pub exemplars_table: String,
    /// `metric_metadata` — issue #32's `/api/v1/metadata`
    /// ([`super::sql::metadata_query`]). **Never** `_dist`-suffixed
    /// (docs/schemas.md §2.1: it is a global, unsharded catalog table) —
    /// callers deriving table names from `Config` must not apply the same
    /// `_dist` rule they use for `samples_table`/`series_table`.
    pub metadata_table: String,
    /// Issue #65 (M6-02): `ReaderConfig::promql_experimental_functions`,
    /// threaded into every query's `PlanParams` by [`MetricsEngine::
    /// query_inner`] — the planner rejects experimental functions
    /// (`max_of`/`min_of`) by name when this is `false`.
    pub experimental_functions: bool,
    /// Issue #85 (M6-08c): `ReaderConfig::promql_max_metric_fanout` — the
    /// cap on how many metric names a single name-less/regex-`__name__`
    /// selector may fan out to (default 1000, the adjudicated value).
    /// Above it the query fails with the named
    /// [`crate::logql::error::TooBroadReason::MetricFanout`] error, never
    /// an unbounded `IN` set. Operator-scale tuning routes to issue #25.
    pub max_metric_fanout: u64,
    /// Issue #89 (retroactive re-review): `ReaderConfig::promql_max_cache_scan`
    /// — the independent bound on how many cache entries (metric names
    /// plus candidate fingerprints) one name-less/regex-`__name__`
    /// selector's resolution may *examine* before it is rejected as too
    /// broad (default 200_000). Distinct from `max_metric_fanout` (which
    /// bounds only the matched result): a selector whose matchers yield
    /// few or no matches can still examine the whole resident cache.
    /// Above it the resolution fails with the named
    /// [`crate::logql::error::TooBroadReason::CacheScan`] error on both
    /// the query and discovery paths — the discovery path never routes
    /// this to the degraded-cache probe fallback.
    pub max_cache_scan: u64,
    /// Issue #635 part 3: `reader.cache_max_series` — the most series one
    /// selector with no metric name and no `__name__` matcher may resolve
    /// to in SQL. Statement R reads `cache_max_series + 1` rows at most;
    /// more than `cache_max_series` answers `NamelessSelectorUnresolvable`
    /// naming `OverCardinality`, the label cache's own error for the case.
    pub cache_max_series: u64,
    /// Issue #82 (retroactive re-review): `ReaderConfig::
    /// promql_max_info_series` — the pathological-cardinality backstop
    /// on a PromQL `info()` node's synthetic `*_info` metadata-family
    /// selector (`SelectorSpec::info_family`, default 100_000). Enforced
    /// BEFORE any sample fetch: the warm label-cache path caps the
    /// resolved series count before building chunk SQL; the degraded/
    /// regex paths bound the series-selection query itself. Above it,
    /// [`crate::logql::error::TooBroadReason::InfoCardinality`]. Never
    /// applied to an ordinary (non-`info_family`) selector, which must
    /// always return complete results. Identifying-label VALUE
    /// narrowing of the fetch routes to issue #25.
    pub max_info_series: u64,
    /// Issue #138: `ReaderConfig::promql_max_samples` — the per-query
    /// evaluation sample budget (default 50_000_000). One [`SampleBudget`]
    /// per `query_inner` call, shared across ALL of the query's selector
    /// fetches; a "sample" is one fetched row from `metric_samples` or
    /// `metric_hist_samples` (float and histogram rows each count 1,
    /// pre-dedup/pre-merge — the actual materialization cost), charged
    /// per row inside the drain loop so the guard bounds materialization
    /// itself, not a post-hoc total. Hydration/probe/discovery fetches
    /// never charge. Breach →
    /// [`crate::logql::error::TooBroadReason::MetricSamples`]. Fetched-row
    /// semantics, not Prometheus's per-step in-eval peak accounting: here
    /// the whole fetch drains before the offloaded eval, so the fetch IS
    /// the memory event (docs/configuration.md §6 documents the
    /// divergence). Operator-scale tuning routes to issue #25.
    pub max_samples: u64,
    /// Issue #136: mirrors [`crate::traces::exec::TraceReadConfig::
    /// distributed`] — `true` iff `Config::cluster` is configured
    /// (`pulsus-server`'s `metrics_config_from`). Gates
    /// `distributed_product_mode='local'` on the `SqlFallback` sample
    /// fetch and the series and label reads ([`series_read_settings`]);
    /// the `Chunks`/`Multi` sample fetches keep [`metrics_read_settings`].
    pub distributed: bool,
    /// Issue #398: `reader.promql_read_max_memory_bytes` — the
    /// `max_memory_usage` ceiling (throw-not-spill) every metrics read
    /// carries, applied in [`metrics_read_settings`] and handed to the
    /// sealed dispatch so its mapper can name the budget it broke. Breach
    /// → server code 241 →
    /// [`crate::logql::error::TooBroadReason::PromqlReadMemory`] → `422
    /// execution`.
    pub read_max_memory_bytes: u64,
    /// `PULSUS_SKIP_UNAVAILABLE_SHARDS` (#603 follow-up): sent on every
    /// metrics read as part of the answer pins ([`metrics_read_settings`]).
    pub skip_unavailable_shards: bool,
    /// Issue #18 part 2c: `PULSUS_PROMQL_MAX_REPLICA_DELAY`, seconds: every
    /// PromQL read sets `max_replica_delay_for_distributed_queries` to it.
    pub max_replica_delay_secs: u64,
}

/// Issue #989 step 5.2: every cap a read is refused against (design part 1
/// §4.4): a view of the one `MetricsConfig` and the planning text cap. The
/// caps stay in the config; every read of them goes through these
/// accessors.
#[derive(Clone, Copy)]
pub(super) struct Limits<'e> {
    config: &'e MetricsConfig,
    text_cap: u64,
}

impl Limits<'_> {
    pub(super) fn max_samples(&self) -> u64 {
        self.config.max_samples
    }
    pub(super) fn cache_max_series(&self) -> u64 {
        self.config.cache_max_series
    }
    pub(super) fn max_metric_fanout(&self) -> u64 {
        self.config.max_metric_fanout
    }
    pub(super) fn max_cache_scan(&self) -> u64 {
        self.config.max_cache_scan
    }
    pub(super) fn max_info_series(&self) -> u64 {
        self.config.max_info_series
    }
    /// The planning text cap: a statement at or past it is not sent as
    /// planned.
    pub(super) fn text_cap(&self) -> u64 {
        self.text_cap
    }
    /// The one text test: `sql`'s escaped length under the planning cap.
    pub(super) fn fits_text(&self, sql: &str) -> bool {
        fits_text(sql, self.text_cap)
    }
    /// P4c: whether a statement holding at least `lower` bytes of literal
    /// text cannot fit the planning cap. A necessary condition only: a
    /// statement it passes is rendered and tested by [`Self::fits_text`].
    pub(super) fn cannot_fit(&self, lower: u64) -> bool {
        !crate::querytext::fits_len(lower, self.text_cap)
    }
    /// P3b: whether `sql`, finished, fits a request with external tables
    /// (P3a's limit). Not the planning cap: that models `max_query_size`,
    /// and the form limit is below it.
    pub(super) fn fits_with_tables(&self, sql: &str) -> bool {
        sql.len() <= pulsus_clickhouse::TABLE_QUERY_TEXT_MAX
    }
    /// The one `info()` refusal: so many `series` past the info cap.
    pub(super) fn info_bound(&self, series: u64) -> Option<TooBroadReason> {
        info_cardinality_bound(series, self.max_info_series())
    }
}

/// Issue #82 (retroactive re-review, Finding 1): the info() degraded-path
/// cardinality probe's result row
/// ([`super::render::series::info_series_cardinality_probe`]'s `SELECT fingerprint`).
/// **`pub` for one reason (issue #498):** the round-trip suite
/// `crates/pulsus-read/tests/live_fingerprint_rowbinary.rs` reads a
/// `UInt128` column through every `Row` struct that carries a fingerprint,
/// and the client validates a row type per STATEMENT — a struct left at
/// `u64` fails on the first row of its own statement and on no other. A
/// struct it cannot name is a struct nothing checks.
#[derive(
    Debug, Clone, PartialEq, Eq, pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize,
)]
pub struct FingerprintOnlyRow {
    pub fingerprint: Fingerprint,
}

/// [`MetricsEngine::metadata`]'s `metric_metadata` result row
/// ([`super::sql::metadata_query`]'s columns: one distinct descriptor of a name).
#[derive(
    Debug, Clone, PartialEq, Eq, pulsus_clickhouse::Row, serde::Serialize, serde::Deserialize,
)]
struct MetricMetaRow {
    metric_name: String,
    metric_type: String,
    help: String,
    unit: String,
}

/// One `metric_metadata` row (issue #32): `name` is always the **base
/// family name** (docs/schemas.md §2.1's writer contract) — a derived
/// series' `_bucket`/`_sum`/`_count` suffix is never stripped by this type
/// or by [`MetricsEngine::metadata`]; callers must already be querying by
/// the base name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricMeta {
    pub name: String,
    pub metric_type: String,
    pub help: String,
    pub unit: String,
}

/// `GET /api/v1/status/tsdb`'s payload (issue #32; code-review round-1
/// fix): `num_series`/`series_count_by_metric_name` reflect the resident
/// label-cache snapshot (freshness = cache TTL, docs/api.md §3.4) — **zero
/// ClickHouse**, per task-manager resolution #2. A `num_samples` field
/// previously queried `count() FROM metric_samples` live, violating that
/// contract; it is also not a real Prometheus `headStats` field (real
/// `headStats` is `numSeries`/`numLabelPairs`/`chunkCount`/`minTime`/
/// `maxTime`) and cannot be served from the cache (which holds
/// `fingerprint -> labels`, no sample counts) — removed rather than kept
/// as a live-query exception.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsdbStatus {
    pub num_series: u64,
    pub series_count_by_metric_name: Vec<(String, u64)>,
}

/// A metrics query's time span. Instant = `start_ms == end_ms`,
/// `step_ms == 0` (mirrors `pulsus_promql::PlanParams`'s own contract,
/// which this is turned into 1:1 plus the request's staleness lookback,
/// 5m unless the request sets `lookback_delta` — issue #499).
#[derive(Debug, Clone)]
pub struct MetricQueryParams {
    pub start_ms: i64,
    pub end_ms: i64,
    pub step_ms: i64,
    /// Issue #948: the membership view the request took once, carried to
    /// every evaluation, copy and tail of it; `None` takes the current one
    /// where it is used.
    pub peer_view: Option<std::sync::Arc<pulsus_recent::members::View>>,
}

/// Equal spans with the same view, by identity.
impl PartialEq for MetricQueryParams {
    fn eq(&self, other: &Self) -> bool {
        (self.start_ms, self.end_ms, self.step_ms) == (other.start_ms, other.end_ms, other.step_ms)
            && match (&self.peer_view, &other.peer_view) {
                (None, None) => true,
                (Some(a), Some(b)) => std::sync::Arc::ptr_eq(a, b),
                _ => false,
            }
    }
}

impl Eq for MetricQueryParams {}

impl MetricQueryParams {
    /// Builds the planner's [`PlanParams`]. `experimental_functions`
    /// comes from [`MetricsConfig::experimental_functions`] — passed in
    /// by the caller because this type carries only the request's own
    /// time span, not engine config (issue #65 plan v2 Δ4; `pub` so the
    /// server's production-path composition test can exercise the exact
    /// `ReaderConfig -> MetricsConfig -> PlanParams -> plan()` chain
    /// hermetically).
    pub fn plan_params(&self, experimental_functions: bool, lookback_ms: i64) -> PlanParams {
        PlanParams {
            start_ms: self.start_ms,
            end_ms: self.end_ms,
            step_ms: self.step_ms,
            lookback_ms,
            experimental_functions,
        }
    }
}

/// TEST SEAM (issue #135) — never installed by `pulsus-server`. Parks
/// every selector fetch (`MetricsEngine::execute_fetch_plan`) at entry
/// until [`FetchProbe::release`], exposing a concurrency high-water mark
/// (`max_in_flight`) that proves — deterministically, independent of
/// scheduler, thread count, or ClickHouse round-trip latency — that
/// `query_inner`'s `join_all` fan-out dispatches every selector's fetch
/// concurrently rather than one at a time. When unset (the only
/// production configuration) the sole cost is one `Option` branch per
/// selector FETCH, not per row: zero atomics, zero clock.
///
/// [`SelectorFetchPlan::Empty`] also parks here — harmless for the
/// concurrency test (both metrics it seeds resolve to real fetch plans),
/// but a future probe user with an empty selector should expect it too.
#[derive(Debug)]
pub struct FetchProbe {
    in_flight: std::sync::atomic::AtomicUsize,
    max_in_flight: std::sync::atomic::AtomicUsize,
    // Retained via `send_replace`; `enter()`'s `wait_for` is a
    // borrow-then-changed check, so there is no lost-wakeup window and a
    // release landing before any `enter()` call (or after every parked
    // entry has already dropped) still unparks every later entry — see
    // issue #135's plan v2 review round.
    release: tokio::sync::watch::Sender<bool>,
}

impl FetchProbe {
    pub fn new() -> std::sync::Arc<Self> {
        let (release, _rx) = tokio::sync::watch::channel(false);
        std::sync::Arc::new(Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max_in_flight: std::sync::atomic::AtomicUsize::new(0),
            release,
        })
    }

    /// Increments `in_flight`, records the new high-water mark, then parks
    /// until [`FetchProbe::release`] — returning a guard whose `Drop`
    /// decrements `in_flight`, keeping it a true gauge.
    pub(crate) async fn enter(&self) -> ProbeGuard<'_> {
        let in_flight = self
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.max_in_flight
            .fetch_max(in_flight, std::sync::atomic::Ordering::SeqCst);
        let mut rx = self.release.subscribe();
        // `wait_for` checks the CURRENT retained value first: a late
        // `enter()` (subscribing after `release()` already ran) observes
        // `true` immediately and never awaits. `Err` only if the `Sender`
        // dropped, which cannot happen — `self` (the `FetchProbe`) owns it
        // for as long as any `enter()` call can run.
        rx.wait_for(|released| *released)
            .await
            .expect("FetchProbe owns the watch Sender");
        ProbeGuard(self)
    }

    /// Releases every parked (and every future) `enter()` call.
    /// `send_replace` stores the value unconditionally — retained even
    /// with zero receivers — and is idempotent, unlike plain `send` (which
    /// errors and drops the value when no receiver exists, which would
    /// strand late entries parked forever).
    pub fn release(&self) {
        self.release.send_replace(true);
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// RAII guard returned by [`FetchProbe::enter`]; decrements `in_flight` on
/// drop.
#[derive(Debug)]
pub struct ProbeGuard<'a>(&'a FetchProbe);

impl Drop for ProbeGuard<'_> {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// TEST SEAM (issue #623) — never installed by `pulsus-server`. Entered by
/// every charged statement where the dispatcher sends it, the one point they
/// all pass (`MetricsDispatch::fetch_each_charged`). The first statement
/// waits there until a second has entered, for at most
/// [`StatementProbe::WAIT`]; [`Self::max_in_flight`] then says whether a
/// selector's float and histogram reads were in flight together. A path
/// that sent one only after the other finished parks its first for the
/// whole wait and records one.
#[derive(Debug)]
pub struct StatementProbe {
    in_flight: std::sync::atomic::AtomicUsize,
    max_in_flight: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::watch::Sender<usize>,
}

impl StatementProbe {
    /// How long the first statement waits for a second.
    pub const WAIT: std::time::Duration = std::time::Duration::from_secs(5);

    pub fn new() -> std::sync::Arc<Self> {
        let (entered, _rx) = tokio::sync::watch::channel(0);
        let probe = std::sync::Arc::new(Self {
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            max_in_flight: std::sync::atomic::AtomicUsize::new(0),
            entered,
        });
        // Issue #989 step 5.1, tests only: a new probe counts from 0.
        #[cfg(test)]
        super::charge::taken::forget(std::sync::Arc::as_ptr(&probe) as usize);
        probe
    }

    /// Counts this statement in, records the high-water mark, then waits
    /// until a second statement has entered — at most [`Self::WAIT`], the
    /// one bounded wait. The guard counts it out when the statement ends.
    pub(crate) async fn enter(&self) -> StatementGuard<'_> {
        let in_flight = self
            .in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        self.max_in_flight
            .fetch_max(in_flight, std::sync::atomic::Ordering::SeqCst);
        self.entered.send_modify(|entered| *entered += 1);
        let mut rx = self.entered.subscribe();
        // `wait_for` reads the retained count first, so the second
        // statement passes at once; a timeout only ends the wait.
        let _ = tokio::time::timeout(Self::WAIT, rx.wait_for(|entered| *entered >= 2)).await;
        StatementGuard(self)
    }

    /// Issue #989 step 5.1, tests only: the statements in flight now.
    #[cfg(test)]
    pub(crate) fn current(&self) -> usize {
        self.in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Issue #989 step 5.1, tests only: the rows charged drains have
    /// taken while this probe was entered.
    #[cfg(test)]
    pub(crate) fn drained(&self) -> usize {
        super::charge::taken::of(std::ptr::from_ref(self) as usize)
    }

    /// The most statements that were in flight at once.
    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// RAII guard returned by [`StatementProbe::enter`]; decrements
/// `in_flight` when the statement ends.
#[derive(Debug)]
pub struct StatementGuard<'a>(&'a StatementProbe);

impl StatementGuard<'_> {
    /// Issue #989 step 5.1, tests only: the probe this guard entered.
    #[cfg(test)]
    pub(crate) fn probe_addr(&self) -> usize {
        std::ptr::from_ref(self.0) as usize
    }
}

/// Issue #989 step 5.1, tests only: a probe's row count goes with it.
#[cfg(test)]
impl Drop for StatementProbe {
    fn drop(&mut self) {
        super::charge::taken::forget(std::ptr::from_ref(self) as usize);
    }
}

impl Drop for StatementGuard<'_> {
    fn drop(&mut self) {
        // Issue #989 step 5.1, tests only: its drain's registration ends.
        #[cfg(test)]
        super::charge::taken::release(std::ptr::from_ref(self) as usize);
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Issue #138: the per-query fetched-sample budget
/// ([`MetricsConfig::max_samples`] ← `reader.promql_max_samples`). One
/// instance per [`MetricsEngine::query_inner`] call, shared by reference
/// across every selector's concurrent sample fetch — so the cap bounds
/// the QUERY's total materialized sample rows, not each fetch's. Each
/// drain errors on its first over-cap row and drops its `ChRowStream`;
/// sibling drains (`join_all`) hit the exhausted budget on their own next
/// row, so total materialization stays ≤ cap + one row per in-flight
/// drain. Charging must stay per-row inside the drain loop — a post-drain
/// total would reopen the unbounded single-fetch hole this guard closes.
#[derive(Debug)]
pub(super) struct SampleBudget {
    used: std::sync::atomic::AtomicU64,
    cap: u64,
}

impl SampleBudget {
    /// `pub(super)` so `metrics::dispatch`'s hermetic drain tests can
    /// build one (issue #549 review round 1) — the same visibility
    /// [`Self::charge_one`] already has, and for the same reason: the
    /// budget's guarantee lives in the drain loop, which is in that
    /// module.
    pub(super) fn new(cap: u64) -> Self {
        Self {
            used: std::sync::atomic::AtomicU64::new(0),
            cap,
        }
    }

    /// `Ok` admits the row; `Err(MetricSamples { cap })` once `cap` rows
    /// are already admitted — exactly-cap succeeds, the (cap+1)-th row
    /// errors. `fetch_add(1, Relaxed)` hands every concurrent caller a
    /// unique prior count, so admission is exact under concurrency
    /// (exactly `cap` charges ever succeed); `Relaxed` suffices because
    /// only the counter itself is synchronized — no other memory is
    /// published through it.
    pub(super) fn charge_one(&self) -> Result<(), TooBroadReason> {
        let prior = self.used.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if prior >= self.cap {
            return Err(TooBroadReason::MetricSamples { cap: self.cap });
        }
        Ok(())
    }

    /// Issue #778: the rows admitted so far, the request's charge.
    pub(super) fn used(&self) -> u64 {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// TEST SEAM: pre-loads the admitted count so ceiling-scale boundary
    /// tests never iterate 5×10^10 charges (`eval_gate`'s seeded-counter
    /// precedent).
    #[cfg(test)]
    fn seed(&self, used: u64) {
        self.used.store(used, std::sync::atomic::Ordering::Relaxed);
    }
}

pub struct MetricsEngine {
    /// Issue #280: the ClickHouse handle lives behind
    /// [`super::dispatch::MetricsDispatch`], whose own field is private to
    /// that module — so no fetch path added here can reach `query_stream`
    /// without going through the `ChError` classification that turns an
    /// RE2-rejected user matcher into Prometheus's 400 rather than a 500.
    dispatch: super::dispatch::MetricsDispatch,
    pub(super) resolver: std::sync::Arc<super::labels::LabelCache>,
    pub(super) config: MetricsConfig,
    /// Issue #549, #579: whether aggregate nodes are offered to the
    /// database. `true` from [`MetricsEngine::new`]; P4e: off only through
    /// the test seam [`MetricsEngine::without_push`]. Read only by
    /// `node_verdicts`, through its one parameter.
    pub(super) push: bool,
    /// Issue #101: the process-wide eval-concurrency permit bounding the
    /// one CPU-bound offload below (`evaluate_offloaded`). `new` seeds a
    /// throwaway default gate so the ~28 in-crate/live-test call sites need
    /// no change; production overrides it via [`MetricsEngine::with_eval_gate`]
    /// with the `AppState`-owned shared gate (an engine-local gate would
    /// reset every request — the engine is rebuilt per query — and bound
    /// nothing).
    pub(super) eval_gate: std::sync::Arc<crate::eval_gate::EvalGate>,
    /// Issue #135: an optional test-only rendezvous installed via
    /// [`MetricsEngine::with_fetch_probe`]. `None` in production and in
    /// every call site that doesn't opt in, so the only cost when unset is
    /// one `Option` branch per selector fetch in `execute_fetch_plan` —
    /// zero atomics, zero clock.
    fetch_probe: Option<std::sync::Arc<FetchProbe>>,
    /// TEST SEAM (issue #623): see [`StatementProbe`]. `None` in production.
    statement_probe: Option<std::sync::Arc<StatementProbe>>,
    /// TEST SEAM (issue #904 part 4): see [`SplitProbe`]. `None` in
    /// production.
    split_probe: Option<SplitProbe>,
    /// The staleness lookback, milliseconds (issue #499): the request's
    /// `lookback_delta`, or [`DEFAULT_LOOKBACK_MS`].
    pub(super) lookback_ms: i64,
    /// TEST SEAM (issue #501 part 2): the byte budget of one exemplar
    /// answer — [`super::exemplars::EXEMPLAR_ANSWER_BYTES`] in production,
    /// lowered by [`MetricsEngine::with_exemplar_answer_bytes`] so a suite
    /// can pass it at a corpus it can afford.
    exemplar_answer_bytes: usize,
    /// Issue #18 part B: the process-wide rollup level list. `None` reads
    /// every selector raw.
    pub(super) rollup_levels: Option<std::sync::Arc<super::rollup::LevelSlot>>,
    /// TEST SEAM (issue #18 part 2c): the statement-size cap F13 refuses a
    /// pushed node at; [`crate::querytext::MAX_QUERY_TEXT_BYTES`] in
    /// production.
    text_cap: u64,
    /// TEST SEAM (issue #810): run after a read resolves its selectors and
    /// before it renders a statement. `None` in production.
    pub(super) after_resolution: Option<AfterResolution>,
    /// Issue #917: the memory route for instant queries and range
    /// evaluations; `None` sends every query to ClickHouse.
    recent: Option<std::sync::Arc<super::promql_recent::RecentRoute>>,
    /// TEST SEAM (issue #917): called around the memory route's evaluation.
    /// `None` in production.
    pub(super) recent_eval_hook: Option<RecentEvalHook>,
    /// TEST SEAM (issue #917): called by the memory route once its
    /// selectors are resolved, before it reads the store. `None` in
    /// production.
    pub(super) recent_resolution_hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
    /// TEST SEAM (issue #917): called by the memory route on a server
    /// listing only itself between the resolution and the read of its own
    /// store; with other servers, after their answers. `None` in production.
    pub(super) recent_check_hook: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
    /// TEST SEAM (issue #917): called by the memory route when it sends
    /// its peer calls and when it gives them up at the deadline. `None` in
    /// production.
    pub(super) recent_peer_hook: Option<std::sync::Arc<dyn Fn(PeerEvent) + Send + Sync>>,
    /// Issue #917: how the memory route ended for this engine's instant
    /// request or range evaluation, set when the route counts it.
    pub(super) recent_outcome: std::sync::Arc<std::sync::OnceLock<super::promql_recent::Outcome>>,
    /// Issue #917: the request's query text, for the memory route's
    /// warning log line; set by the handler.
    query_text: std::sync::Arc<std::sync::OnceLock<String>>,
    /// Issue #917: when the API request's deadline passes, in unix
    /// milliseconds; the memory route's calls to other servers carry it when
    /// it comes before their own deadline. Set by the handler.
    pub(super) request_expiry_ms: Option<i64>,
    /// Issue #917: the evaluations this engine ran.
    evaluations: std::sync::Arc<std::sync::atomic::AtomicU64>,
    /// TEST SEAM (issue #778): a server failure [`MetricsEngine::server_failure`]
    /// reports whatever the reads met.
    #[cfg(test)]
    injected_failure: Option<pulsus_clickhouse::ServerFailure>,
    /// TEST SEAM (issue #989 step 2.1): the clock a compile reads.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fixed_now_ms: Option<i64>,
    /// TEST SEAM (issue #989 step 3.2): run after stage S's split.
    #[cfg(test)]
    after_split: Option<TestHook>,
    /// TEST SEAM (issue #989 step 3.2): run after `read_selectors`' loop,
    /// before its reads are sent.
    #[cfg(test)]
    after_loop: Option<TestHook>,
    /// Issue #914: how this engine reads the label cache; `Preview` on an
    /// explain-only engine.
    pub(super) access: super::labels::Access,
    /// Issue #914: a withheld statement's rows decide what this engine
    /// sends next ([`Self::lead`]).
    lead: std::sync::atomic::AtomicBool,
    /// Issue #914: `(sql, note)` of a withheld statement no stage carries.
    notes: std::sync::Mutex<Vec<(String, String)>>,
}

/// Issue #914: the `undetermined` entry of a memory route `candidate`.
pub const MEMORY_ENTRY: &str =
    "memory: these statements are sent only if the memory route declines";

/// Issue #914: the `undetermined` entry of a run that stopped before its
/// concurrent fetch.
pub const STOPPED_ENTRY: &str = "statements after these depend on their rows";

/// Issue #914: the `undetermined` entry of selector `i`, whose statement's
/// rows decide what it sends next.
pub(crate) fn selector_entry(i: usize) -> String {
    format!("selector {i}: what it sends after this statement depends on its rows")
}

/// Issue #914: an explain-only answer: the trace, every statement the run
/// built before it stopped, sorted by text, and the memory route's verdict.
#[derive(Debug, Clone)]
pub struct ExplainOnly {
    pub explain: PlanExplain,
    pub statements: Vec<pulsus_clickhouse::WithheldStatement>,
    pub memory: super::promql_recent::Memory,
}

/// TEST SEAM (issue #917): where the memory route's evaluation is when
/// [`MetricsEngine::with_recent_eval_hook`]'s hook is called.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvalPhase {
    /// On the blocking pool, holding the slot, before evaluating.
    Before,
    /// After evaluating; `cancelled` when the evaluation stopped because
    /// the request was dropped.
    After { cancelled: bool },
}

/// TEST SEAM (issue #917): what the memory route's peer hook is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerEvent {
    /// The samples calls were sent.
    Sent,
    /// The deadline passed with a call unanswered; the route declines.
    Abandoned,
}

/// TEST SEAM (issue #917): see [`MetricsEngine::with_recent_eval_hook`].
pub type RecentEvalHook = std::sync::Arc<dyn Fn(EvalPhase) + Send + Sync>;

/// TEST SEAM (issue #904 part 4): see [`MetricsEngine::with_split_probe`].
pub type SplitProbe = std::sync::Arc<dyn Fn(SelectorId, &[PairedSampleRow]) + Send + Sync>;

/// TEST SEAM (issue #989 step 3.2): a hook `read_selectors` calls.
#[cfg(test)]
pub(crate) type TestHook = std::sync::Arc<dyn Fn() + Send + Sync>;

/// TEST SEAM (P3b, T-P3b-8): the range rows a node's reader has taken
/// whose key holds [`held_rows::KEY`], counted as each is taken.
#[cfg(test)]
pub(crate) mod held_rows {
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(crate) const KEY: &str = "p3b_held";
    pub(crate) static TAKEN: AtomicUsize = AtomicUsize::new(0);

    pub(crate) fn taken(gid: &[(String, String)]) {
        if gid.iter().any(|(k, _)| k == KEY) {
            TAKEN.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[cfg(test)]
thread_local! {
    /// TEST SEAM (P3-cut, T-Pcut-7): the pushed nodes rendered on this
    /// thread, counted where a node's statement is built.
    pub(crate) static NODE_RENDERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// TEST SEAM (P3b, T-P3b-11): when set, the length a node's table form
    /// is padded to before its fit is tested.
    pub(crate) static TABLE_FORM_LEN: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// TEST SEAM (P4c, T-P4c-8b): when set, the counted syntax nodes and
    /// the series count the split count reads, in place of the sides'.
    pub(crate) static COUNT_INPUTS: std::cell::Cell<Option<(usize, usize)>> = const { std::cell::Cell::new(None) };
    /// TEST SEAM (issue #989 step 6.4a): run on this thread as a query's
    /// raw re-reads begin, before the re-read selectors are collected. A
    /// thread-local, so the engine's size (T5-9) is unchanged.
    pub(crate) static BEFORE_AGAIN: std::cell::RefCell<Option<TestHook>> =
        const { std::cell::RefCell::new(None) };
    /// TEST SEAM (issue #989 step P9, T-P9-15): when set, the continuations
    /// a level instant is staged with, in place of the table's set, so a
    /// test drives the decline the table would declare.
    pub(crate) static LEVEL_INSTANT_SET: std::cell::Cell<Option<Then>> = const { std::cell::Cell::new(None) };
}

/// TEST SEAM (issue #810): see [`MetricsEngine::with_after_resolution`].
pub type AfterResolution = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;

/// Issue #778: what planning alone says about a query, for the read cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanFacts {
    /// The plan-shape gate (`read_cache::shape_allowed`).
    pub shape_allowed: bool,
    /// The least lower bound of every selector's fetch window; `i64::MAX`
    /// with no selector.
    pub oldest_input_ms: i64,
    /// How far past a step's time a point reads (a negative offset).
    pub reach_ms: i64,
}

/// Issue #778: what an evaluation charged, beside what planning says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryFacts {
    /// The sample rows the evaluation materialised (`SampleBudget::used`).
    pub charged_samples: u64,
    pub plan: PlanFacts,
    /// Issue #810: whether every read was routed to a level, some were, or
    /// none.
    pub reads: ReadMix,
    /// Issue #810 (D9): the query was read and evaluated raw because a
    /// routed selector meets a native-histogram sample.
    pub raw: bool,
}

/// Issue #810 (D14): how a request's reads were routed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMix {
    /// Every read is routed to a rollup level.
    AllRouted,
    /// A routed read and an unrouted one.
    Mixed,
    /// No read is routed.
    Unrouted,
}

impl MetricsEngine {
    pub fn new(
        client: ChClient,
        resolver: std::sync::Arc<super::labels::LabelCache>,
        config: MetricsConfig,
    ) -> Self {
        Self {
            dispatch: super::dispatch::MetricsDispatch::new(client, config.read_max_memory_bytes),
            resolver,
            config,
            push: true,
            eval_gate: std::sync::Arc::new(crate::eval_gate::EvalGate::new(
                crate::eval_gate::DEFAULT_EVAL_CONCURRENCY,
            )),
            fetch_probe: None,
            statement_probe: None,
            split_probe: None,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            exemplar_answer_bytes: super::exemplars::EXEMPLAR_ANSWER_BYTES,
            rollup_levels: None,
            text_cap: crate::querytext::MAX_QUERY_TEXT_BYTES,
            after_resolution: None,
            recent: None,
            recent_eval_hook: None,
            recent_resolution_hook: None,
            recent_check_hook: None,
            recent_peer_hook: None,
            recent_outcome: std::sync::Arc::new(std::sync::OnceLock::new()),
            query_text: std::sync::Arc::new(std::sync::OnceLock::new()),
            request_expiry_ms: None,
            evaluations: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            #[cfg(test)]
            injected_failure: None,
            #[cfg(any(test, feature = "test-support"))]
            fixed_now_ms: None,
            #[cfg(test)]
            after_split: None,
            #[cfg(test)]
            after_loop: None,
            access: super::labels::Access::Serve,
            lead: std::sync::atomic::AtomicBool::new(false),
            notes: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Tests only (P4e): this engine with no aggregate node offered to the
    /// database: the push-off reference route.
    #[cfg(any(test, feature = "test-support"))]
    pub fn without_push(mut self) -> Self {
        self.push = false;
        self
    }

    /// Issue #914: the statement about to be withheld is a lead: its rows
    /// decide what this engine sends next. Nothing on an engine that sends.
    pub(super) fn lead(&self) {
        if self.dispatch.withholding() {
            self.lead.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Issue #914: `note()` for the withheld statement `sql`. Nothing, and
    /// no note made, on an engine that sends.
    fn note(&self, sql: &str, note: impl FnOnce() -> String) {
        if self.dispatch.withholding() {
            self.notes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((sql.to_string(), note()));
        }
    }

    /// Issue #914: what this engine withheld since the last take, emptied:
    /// its statements, whether a statement's rows decide what it sends
    /// next, and the notes of its statements.
    pub fn take_explain_only(&self) -> crate::logql::WithheldRun {
        crate::logql::WithheldRun {
            statements: self.dispatch.take_withheld(),
            explain: None,
            lead: self.lead.swap(false, std::sync::atomic::Ordering::Relaxed),
            notes: std::mem::take(&mut *self.notes.lock().unwrap_or_else(|p| p.into_inner())),
        }
    }

    /// Issue #914: this engine withholds every statement and reads the
    /// label cache without registering anything.
    pub fn explain_only(mut self) -> Self {
        self.dispatch = self.dispatch.withhold();
        self.access = super::labels::Access::Preview;
        self
    }

    /// Issue #914: the statements `expr` over `params` would send first, none
    /// sent, sorted by text, with the memory route's verdict when `route`
    /// is given. The run stops at the first statement it would send; what
    /// it cannot settle is in `explain.undetermined`.
    pub async fn query_explain_only(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        params: &MetricQueryParams,
        route: Option<&std::sync::Arc<super::promql_recent::RecentRoute>>,
        stats: bool,
    ) -> Result<ExplainOnly, ReadError> {
        self.query_explain_only_whole(
            tenant,
            expr,
            &self.compile_whole(expr, params),
            params,
            route,
            stats,
        )
        .await
    }

    /// [`MetricsEngine::query_explain_only`] over a compiled first pass.
    pub(super) async fn explain_only_front(
        &self,
        front: super::compiled::Front<'_>,
    ) -> Result<ExplainOnly, ReadError> {
        use super::promql_recent::Memory;
        assert!(
            self.dispatch.withholding(),
            "explain-only on an engine that sends"
        );
        let memory = Self::memory_verdict(&front);
        // What an earlier call left, ended by an error, is not this call's.
        let _ = self.dispatch.take_withheld();
        let mut explain = PlanExplain::new("metrics");
        match self
            .query_inner_facts(front, Some(&mut explain), None)
            .await
        {
            Ok(_) | Err(ReadError::Clickhouse(ChError::NotSent)) => {}
            Err(e) => return Err(e),
        }
        let mut statements = self.dispatch.take_withheld();
        statements.sort_by(|a, b| a.sql.cmp(&b.sql));
        let mut first = Vec::new();
        if memory == Memory::Candidate {
            first.push(MEMORY_ENTRY.to_string());
        }
        if !explain.fetch_started && !statements.is_empty() {
            first.push(STOPPED_ENTRY.to_string());
        }
        explain.undetermined.splice(0..0, first);
        Ok(ExplainOnly {
            explain,
            statements,
            memory,
        })
    }

    /// Issue #917: instant queries and range evaluations this engine runs
    /// try the memory route first.
    pub fn with_recent(mut self, route: std::sync::Arc<super::promql_recent::RecentRoute>) -> Self {
        self.recent = Some(route);
        self
    }

    /// TEST SEAM (issue #917): `hook` runs once the memory route has
    /// resolved its selectors and before it reads the store. Never called by
    /// `pulsus-server`.
    #[doc(hidden)]
    pub fn with_recent_resolution_hook(
        mut self,
        hook: std::sync::Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        self.recent_resolution_hook = Some(hook);
        self
    }

    /// TEST SEAM (issue #917): `hook` runs, on a server listing only
    /// itself, between the memory route's resolution and the read of its own
    /// store; with other servers, once the route has their answers. Never
    /// called by `pulsus-server`.
    #[doc(hidden)]
    pub fn with_recent_check_hook(mut self, hook: std::sync::Arc<dyn Fn() + Send + Sync>) -> Self {
        self.recent_check_hook = Some(hook);
        self
    }

    /// TEST SEAM (issue #917): `hook` is told when the memory route sends
    /// its peer calls and when it gives them up at the deadline. Never
    /// called by `pulsus-server`.
    #[doc(hidden)]
    pub fn with_recent_peer_hook(
        mut self,
        hook: std::sync::Arc<dyn Fn(PeerEvent) + Send + Sync>,
    ) -> Self {
        self.recent_peer_hook = Some(hook);
        self
    }

    /// Issue #917: when the API request's deadline passes, in unix
    /// milliseconds.
    pub fn with_request_expiry(mut self, expiry_ms: i64) -> Self {
        self.request_expiry_ms = Some(expiry_ms);
        self
    }

    /// Issue #917: the request's query text, which the memory route's
    /// warning log line names. The first call sets it.
    pub fn set_query_text(&self, query: &str) {
        let _ = self.query_text.set(query.to_string());
    }

    /// Issue #917: how the memory route ended for this engine's instant
    /// request or range evaluation; `None` when it did not count one.
    pub fn recent_outcome(&self) -> Option<super::promql_recent::Outcome> {
        self.recent_outcome.get().copied()
    }

    /// Issue #917: this engine ran an evaluation.
    pub fn evaluated(&self) -> bool {
        self.evaluations.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// TEST SEAM (issue #917): `hook` runs on the blocking pool around the
    /// memory route's evaluation. Never called by `pulsus-server`.
    #[doc(hidden)]
    pub fn with_recent_eval_hook(mut self, hook: RecentEvalHook) -> Self {
        self.recent_eval_hook = Some(hook);
        self
    }

    /// TEST SEAM (issue #778): this engine reports `failure` as its server
    /// failure.
    #[cfg(test)]
    pub(crate) fn with_injected_failure(
        mut self,
        failure: pulsus_clickhouse::ServerFailure,
    ) -> Self {
        self.injected_failure = Some(failure);
        self
    }

    /// TEST SEAM (issue #989 step 2.1): this engine's compiles read `now_ms`
    /// as the clock.
    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub fn with_now_ms(mut self, now_ms: i64) -> Self {
        self.fixed_now_ms = Some(now_ms);
        self
    }

    /// TEST SEAM (issue #989 step 3.2): `hook` runs after stage S's split.
    #[cfg(test)]
    pub(crate) fn with_after_split(mut self, hook: TestHook) -> Self {
        self.after_split = Some(hook);
        self
    }

    /// TEST SEAM (issue #989 step 3.2): `hook` runs after `read_selectors`'
    /// loop, before its reads are sent.
    #[cfg(test)]
    pub(crate) fn with_after_loop(mut self, hook: TestHook) -> Self {
        self.after_loop = Some(hook);
        self
    }

    /// TEST SEAM (issue #810): `hook` runs after a read resolves its
    /// selectors and before it renders a statement. Never called by
    /// `pulsus-server`.
    #[doc(hidden)]
    pub fn with_after_resolution(mut self, hook: AfterResolution) -> Self {
        self.after_resolution = Some(hook);
        self
    }

    /// Issue #778: the staleness lookback this engine plans with.
    pub fn lookback_ms(&self) -> i64 {
        self.lookback_ms
    }

    /// Issue #778: [`MetricsEngine::query`] plus what it charged.
    pub async fn query_with_facts(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        params: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations, QueryFacts), ReadError> {
        self.query_whole(tenant, expr, &self.compile_whole(expr, params), params)
            .await
    }

    /// Issue #18 part B: the process-wide rollup level list the router
    /// reads.
    pub fn with_rollup_levels(mut self, slot: std::sync::Arc<super::rollup::LevelSlot>) -> Self {
        self.rollup_levels = Some(slot);
        self
    }

    /// TEST SEAM (issue #18 part 2c): the statement-size cap F13 refuses a
    /// pushed node at, [`crate::querytext::MAX_QUERY_TEXT_BYTES`] in
    /// production.
    #[doc(hidden)]
    /// Issue #989 step 5.2: every cap, read through one view.
    pub(super) fn limits(&self) -> Limits<'_> {
        Limits {
            config: &self.config,
            text_cap: self.text_cap,
        }
    }

    pub fn with_statement_cap(mut self, cap: u64) -> Self {
        self.text_cap = cap;
        self
    }

    /// Issue #614: every statement this engine sends carries
    /// `log_comment = comment` — the server passes the request's id, so
    /// `system.query_log` attributes each statement to its request.
    pub fn with_query_log_comment(mut self, comment: impl Into<String>) -> Self {
        self.dispatch = self.dispatch.with_log_comment(comment.into());
        self
    }

    /// Issue #803: the first server failure this engine's reads met since
    /// its client was bound.
    pub fn server_failure(&self) -> Option<pulsus_clickhouse::ServerFailure> {
        #[cfg(test)]
        if let Some(f) = &self.injected_failure {
            return Some(f.clone());
        }
        self.dispatch.server_failure()
    }

    /// Issue #803: saves what this engine's accepted request read into
    /// state shared beyond it. The metrics engine keeps nothing, so this
    /// does nothing.
    pub fn commit(&self) {}

    /// Issue #499: the request's `lookback_delta`, in milliseconds, as the
    /// staleness lookback every plan of this engine uses.
    pub fn with_lookback_ms(mut self, lookback_ms: i64) -> Self {
        self.lookback_ms = lookback_ms;
        self
    }

    /// Issue #101: installs the shared process-wide eval-concurrency gate
    /// (owned by `AppState`, so the bound survives this engine's
    /// per-request rebuild). Not a `new` parameter — that would churn ~28
    /// test call sites for no behavioural gain (the throwaway default gate
    /// `new` seeds is a single negligible `Arc` alloc, dwarfed by the CH
    /// query).
    pub fn with_eval_gate(mut self, gate: std::sync::Arc<crate::eval_gate::EvalGate>) -> Self {
        self.eval_gate = gate;
        self
    }

    /// TEST SEAM (issue #135) — installs a [`FetchProbe`] that parks every
    /// selector fetch at entry until released. Never called by
    /// `pulsus-server`; production `MetricsEngine`s always run with
    /// `fetch_probe: None`.
    pub fn with_fetch_probe(mut self, probe: std::sync::Arc<FetchProbe>) -> Self {
        self.fetch_probe = Some(probe);
        self
    }

    /// TEST SEAM (issue #623) — installs a [`StatementProbe`]. Never called
    /// by `pulsus-server`.
    #[doc(hidden)]
    pub fn with_statement_probe(mut self, probe: std::sync::Arc<StatementProbe>) -> Self {
        self.statement_probe = Some(probe);
        self
    }

    /// TEST SEAM (issue #904 part 4): told each listed selector's paired
    /// rows after the merged statement is split, or after its own
    /// statement; never called by `pulsus-server`.
    #[doc(hidden)]
    pub fn with_split_probe(mut self, probe: SplitProbe) -> Self {
        self.split_probe = Some(probe);
        self
    }

    /// Returns the encoded result alongside its accumulated
    /// [`pulsus_promql::Annotations`] (M7-A5b-i) — empty for every
    /// float-only query (byte-identical to the pre-A5b-i behavior).
    pub async fn query(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        params: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        self.query_inner(tenant, expr, params, None).await
    }

    /// [`MetricsEngine::query`] plus its `X-Pulsus-Explain` trace, in the
    /// same single pass (no second execution) — mirrors
    /// [`crate::logql::LogQlEngine::query_explained`]'s contract.
    pub async fn query_explained(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        params: &MetricQueryParams,
    ) -> Result<(QueryResult, pulsus_promql::Annotations, PlanExplain), ReadError> {
        let mut explain = PlanExplain::new("metrics");
        let (result, annotations) = self
            .query_inner(tenant, expr, params, Some(&mut explain))
            .await?;
        Ok((result, annotations, explain))
    }

    async fn query_inner(
        &self,
        tenant: &Tenant,
        expr: &Expr,
        params: &MetricQueryParams,
        explain: Option<&mut PlanExplain>,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        let whole = self.compile_whole(expr, params);
        let front = self.compile_front(
            tenant,
            expr,
            &whole,
            params,
            self.memory_mode(explain.as_deref()),
        );
        self.query_inner_facts(front, explain, None).await
    }

    /// Issue #917: an unexplained evaluation tries the memory route first
    /// when this engine has one.
    pub(super) fn memory_mode(&self, explain: Option<&PlanExplain>) -> MemoryMode<'_> {
        match &self.recent {
            Some(route) if explain.is_none() => MemoryMode::Serve(route),
            _ => MemoryMode::Off,
        }
    }

    pub(super) async fn query_inner_facts(
        &self,
        front: Front<'_>,
        mut explain: Option<&mut PlanExplain>,
        facts: Option<&mut QueryFacts>,
    ) -> Result<(QueryResult, pulsus_promql::Annotations), ReadError> {
        self.evaluations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Front {
            grid,
            kind,
            memory,
            serving,
            mut planned,
            tenant,
        } = front;
        // Issue #917: an instant query or a range evaluation is answered
        // from memory when it can be, with no statement; a declined one takes
        // the path below unchanged. The compile chose the route, or none.
        if let Some(route) = serving {
            match memory {
                MemoryGate::Off | MemoryGate::NoSelector => {}
                MemoryGate::Declined(outcome) => self.count_pre_slot(route, kind, outcome),
                MemoryGate::Refused(e) => {
                    self.count_pre_slot(route, kind, super::promql_recent::Outcome::Error);
                    return Err(e);
                }
                MemoryGate::Candidate(pre) => {
                    let ready = planned.expect("a candidate's plan");
                    let query = self.query_text.get().map_or("", String::as_str);
                    match self
                        .recent_eval(route, tenant, ready, kind, pre, query)
                        .await?
                    {
                        Recent::Served(result, annotations, plan_facts) => {
                            if let Some(facts_out) = facts {
                                *facts_out = QueryFacts {
                                    charged_samples: 0,
                                    plan: plan_facts,
                                    reads: ReadMix::Unrouted,
                                    raw: false,
                                };
                            }
                            return Ok((result, annotations));
                        }
                        Recent::Declined(back) => planned = Ok(back),
                    }
                }
            }
        }
        let mut compiled = self.compile(grid, tenant, planned?);
        let budget = SampleBudget::new(self.limits().max_samples());
        let route = &compiled.route;
        // Issue #914: the routing decision, from the planned reads.
        if let Some(plan_explain) = explain.as_mut() {
            plan_explain.set_routing(routing_decision(
                &route.arms,
                route.reads,
                route.has_levels,
                route.width.is_some(),
                route.lattice.is_some(),
            ));
        }
        let rollup_before = explain.as_ref().is_some_and(|e| e.rollup);
        let filled = match &route.lattice {
            None => false,
            Some((_, lattice)) => {
                // D9: `rollup_lattice` first, then the reads' stages.
                if let Some(plan_explain) = explain.as_mut() {
                    plan_explain.push(
                        "rollup_lattice",
                        String::new(),
                        Some(lattice_note(lattice, route.read_grid.start_ms)),
                    );
                    // A filled step takes its bucket's value.
                    plan_explain.rollup |= lattice.until_ms.is_some();
                }
                lattice.until_ms.is_some()
            }
        };
        let Read { data, raw, built } = if filled {
            self.read_filled(&mut compiled, &budget, explain.as_deref_mut())
                .await?
        } else {
            self.read_selectors(&mut compiled, &budget, explain.as_deref_mut())
                .await?
        };
        // Read here, not before: held beside the compiled query, they would
        // make the request's future larger (step 9b-5).
        let plan_facts = facts.as_ref().map(|_| compiled.facts());
        let (reads, route_res) = (compiled.route.reads, compiled.route.route_res);
        let grid = compiled.grid;
        // D9: a statement counted a native-histogram sample of a routed
        // selector: every read returned, or was read again for, the raw
        // samples, and the query is evaluated as with routing off.
        let mut plan = if raw {
            if let Some(e) = explain.as_mut() {
                e.rollup = rollup_before;
            }
            compiled.raw_plan
        } else {
            compiled.plan
        };
        // Issue #836: no step after the newest bucket every shard has built
        // is answered; an instant query read at a level is evaluated as of
        // that bucket, keeping the request's time.
        let built = built.filter(|_| !raw);
        if let (Some(built_ms), Some(res)) = (built, route_res)
            && kind == Kind::Instant
            && reads == ReadMix::AllRouted
            && built_ms < grid.end_ms
        {
            let at = built_ms.div_euclid(res.max(1)) * res.max(1);
            plan.params.start_ms = at;
            plan.params.end_ms = at;
        }

        // Issue #93 (finding 2): `pulsus_promql::evaluate` is CPU-bound and
        // multi-hundred-ms at scale — offload it off the reactor onto the
        // blocking pool so a heavy range eval cannot stall a tokio worker
        // (the sole latency win here). `plan`/`data` are owned
        // (`QueryPlan`/`SeriesData` carry no lifetimes) and `Send + 'static`,
        // and the fetch fully drained every `ChRowStream` into a `Vec`
        // before `join_all` completed above, so NO pooled-connection lease
        // is held across this offload.
        //
        // Cancellation/concurrency bound (issue #101, hardening #93's Δ2):
        // tokio does NOT cancel a `spawn_blocking` task when its awaiter is
        // dropped. `self.eval_gate` (the shared `AppState`-owned
        // `EvalGate`) bounds BOTH in-flight and queued evals: the permit is
        // acquired inside `run_blocking` — AFTER the `join_all` fetch above
        // fully drained every `ChRowStream`, so no pooled-connection lease
        // is ever held across the offload — and released only when the
        // blocking eval finishes. Exhaustion is a bounded wait
        // (`acquire().await`), bounded by the upstream request deadline
        // (`middleware::RequestDeadlineLayer`, `query_timeout`), whose
        // breach on this surface is `503`/`timeout` since issue #471; a
        // timed-out/disconnected waiter releases its queued reservation
        // cleanly. No 429 and no new timeout knob.
        //
        // Cooperative cancellation (issue #93, follow-up): a disconnected/
        // timed-out client's eval used to still run to completion once
        // admitted (the gate only bounds concurrency, not duration).
        // `evaluate_offloaded` now arms a [`CancelOnDrop`] guard that fires
        // when this async frame is dropped, so an already-abandoned eval
        // bails at its next `pulsus_promql` checkpoint instead of burning a
        // full evaluation.
        //
        // The only reachable `JoinError` is a PANIC in `evaluate_cancellable`:
        // we own the handle and `.await` it directly (never `abort`, never
        // drop it early), so cancellation is unreachable. Re-raising the
        // panic preserves today's panic-on-bug behavior exactly (no new
        // `ReadError` variant — a panic is not a domain error).
        let (value, annotations) = evaluate_offloaded(
            &self.eval_gate,
            plan,
            data,
            pulsus_promql::evaluate_cancellable,
        )
        .await?;
        if let (Some(facts_out), Some(pf)) = (facts, plan_facts) {
            *facts_out = QueryFacts {
                charged_samples: budget.used(),
                plan: pf,
                reads,
                raw,
            };
        }
        let result = value_to_query_result(value);
        let result = match built {
            Some(b) if kind == Kind::Range => answered_through(result, b),
            _ => result,
        };
        Ok((result, annotations))
    }

    /// Issue #18: a range query filled from a level's bucket ends `(g0,
    /// gu, L)`, stage R's read grid. Issue #810 (D3): one read, every
    /// selector's fetch window ending at the last step less its offset;
    /// every step takes the bucket that holds it. Sets each selector's
    /// `fill`.
    async fn read_filled(
        &self,
        compiled: &mut CompiledQuery<'_>,
        budget: &SampleBudget,
        explain: Option<&mut PlanExplain>,
    ) -> Result<Read, ReadError> {
        // The one plan, on the read grid while it is read.
        let asked = std::mem::replace(&mut compiled.plan.params, compiled.route.read_params);
        let data = self.read_selectors(compiled, budget, explain).await?;
        compiled.plan.params = asked;
        let route = &compiled.route;
        let (width_ms, until_ms) = (route.read_grid.step_ms, route.read_grid.end_ms);
        for selector in compiled.plan.selectors.iter_mut() {
            selector.fill = Some(pulsus_promql::SelectorFill {
                width_ms,
                until_ms,
                tail_range_ms: None,
            });
        }
        Ok(data)
    }

    /// Every selector's statements, run, and the pushed nodes' answers: the
    /// reads of `cq.plan` on stage R's read grid (its `params`), each
    /// selector by its arm. With `push` false no node is pushed and no push
    /// stage is written.
    #[allow(clippy::too_many_arguments)]
    async fn read_selectors(
        &self,
        cq: &mut CompiledQuery<'_>,
        budget: &SampleBudget,
        mut explain: Option<&mut PlanExplain>,
    ) -> Result<Read, ReadError> {
        let (plan, route, raw_plan, now_ms) = (&cq.plan, &cq.route, &cq.raw_plan, cq.now_ms);
        let plan_params = plan.params;
        let read_grid = &route.read_grid;
        let read_until = route.read_until;
        // Issue #579 part 4: each selector's arm, stage R's.
        let arms = &route.arms;
        // Issue #836: the shard count a level's built point is taken over.
        let shards = route.shards;
        let read_window =
            |sel: &SelectorSpec, p: &pulsus_promql::PlanParams, until: Option<i64>| {
                routed_window(route, sel, p, until)
            };
        // Issues #549 and #579: which aggregate nodes the database can
        // answer. PURE, decided before the resolution; a node that is not
        // pushed leaves every line below exactly as it was. `node_verdicts`
        // is the sole reader of the engine's push switch and the sole owner
        // of the grid-overflow guard.
        let mut candidates = Candidates::new(super::grouped::node_verdicts(
            plan,
            &plan_params,
            self.push,
            arms,
        ));
        // Stage S (design part 1 §4.1): each concrete-name selector's
        // series, over its read's own fetch window.
        let window_of = |sel: &SelectorSpec| {
            let (lo, hi) = read_window(sel, &plan_params, read_until);
            DataWindow {
                start_ms: lo,
                end_ms: hi,
            }
        };
        let mut series = self.first_answers(cq.tenant(), plan, &window_of).await;
        // Issue #980 part 2: the histogram scope is the misses', so a
        // looked-up selector's siblings are read, charged and refused as
        // before the lookup.
        let scope = &hist_scope(plan, raw_plan, arms, &series);
        // Issue #980 part 2: a selector the cache cannot list looks up its
        // series in a statement of its own, then reads them as a cache hit
        // does.
        self.split(
            cq,
            plan,
            &mut series,
            &candidates,
            arms,
            &window_of,
            explain.as_deref_mut(),
            now_ms,
        )
        .await?;
        #[cfg(test)]
        if let Some(hook) = &self.after_split {
            hook();
        }

        // Issue #33 architect adjudication (superseding #31's ratified
        // zero-ClickHouse `count`/`group` AC and #40's instant-only gate on
        // it): the cache-only fast path this comment used to describe has
        // been **removed**, not merely narrowed further. The label cache
        // resolves series presence at activity-*bucket* granularity (1h,
        // `ACTIVITY_BUCKET_MS`), which cannot distinguish "had a
        // sample within the 5-minute PromQL staleness lookback" from
        // "active somewhere in an up-to-24h-old 1-hour bucket" — a
        // structural granularity gap no eligibility/age check on the cache
        // itself can close, proven live by the #33 differential
        // (`count(mem_usage_bytes{service="svc-0"})`: this engine returned
        // 69 including 12 series silent for over 5 minutes, Prometheus
        // correctly returned 57). `count`/`group` are ordinary PromQL
        // aggregation with exact lookback semantics
        // (architecture.md §5.1: "100% of semantics in Rust,
        // Prometheus-exact") — a value-matrix correctness concern, never
        // eligible for an approximate answer — so every `count`/`group`
        // query (instant and range alike) now always resolves → fetches
        // `metric_samples` → evaluates, where the evaluator applies the
        // real 5-minute lookback (`eval::staleness`) per step. One extra
        // fetch versus the old fast path; correct by construction.
        //
        // `QueryPlan::cache_answerable`/`CacheAnswerable` (the structural
        // predicate this branch used to consult) are deleted from
        // `pulsus-promql` entirely, not merely left unused — a predicate
        // that can never be lookback-correct at bucket granularity is a
        // latent trap for a future caller, not a dormant optimization
        // worth keeping around. `resolve_labelled` itself is unaffected —
        // the fetch path below (and issue #32's discovery endpoints) still
        // use it for label hydration/resolution.

        // Phase 1 (sync, cheap): resolve every selector, build its fetch
        // plan (the actual `sample_fetch` SQL — a pure function of `(sel,
        // resolution, window)`), and push both the `series_resolution` and
        // `sample_fetch` explain stages with the real generated SQL (code
        // review round 1, finding 5 — AC requires explain to carry SQL,
        // not just a table name + series count). Nothing here awaits — see
        // `LabelCache::resolve_labelled`'s own purity contract — except
        // statement R of a selector with no metric name and no `__name__`
        // matcher, once per such selector (issue #635 part 3).
        let mut fetch_plans = Vec::with_capacity(plan.selectors.len());
        // Issue #548: what each selector's statements read, in the compile
        // core's predicate lattice, recorded ONLY under the explain
        // header. On the unexplained path this vector is never pushed to
        // and never allocates.
        let mut reads = compile::SelectorReads::empty();
        // Issues #549 and #579: which aggregate nodes the database can
        // answer. PURE, decided before the loop; a node that is not pushed
        // leaves every line below exactly as it was. `node_verdicts` is
        // the sole reader of the engine's push switch and the sole owner of
        // the grid-overflow guard.
        // The declined nodes' stages, in verdict order; only the accepted
        // nodes are held through the loop.
        candidates.push_declined(explain.as_deref_mut());
        // The nodes a resolution has confirmed, in the order they are
        // staged: the joins last. A selector is owned by at most one node.
        let mut staged: Vec<StagedNode> = Vec::new();
        // Part 4: each shape-C node's recorded sides.
        let mut join_sides: Vec<PushSide> = Vec::new();
        for (selector_id, sel) in plan.selectors.iter().enumerate() {
            let (lower_excl, upper_incl) = read_window(sel, &plan_params, read_until);
            let window = DataWindow {
                start_ms: lower_excl,
                end_ms: upper_incl,
            };

            // Stage S's source for the selector, taken at its turn (issue
            // #989 step 3.3): an excluded name, the label index (issue #635
            // part 3), the label cache's groups (issue #85), or a concrete
            // name. Each refusal is raised here, in selector order.
            let taken = self.take_series(cq, &mut series, selector_id, sel, window)?;
            if let Taken::Concrete {
                series: sel_series, ..
            } = &taken
            {
                // Issue #82 (retroactive re-review, Finding 1): the info()
                // cardinality cap on the WARM path, enforced BEFORE
                // `listed_statements` — the sample query is never issued for
                // an over-cap info-family selector. The degraded
                // (SqlFallback) path's cap is bounded further below, in its
                // own probe.
                if sel.info_family
                    && let Some(listed) = sel_series.info_first_answer_len()
                    && let Some(reason) = self.limits().info_bound(listed as u64)
                {
                    return Err(ReadError::QueryTooBroad(reason));
                }
            }
            if let Some(e) = explain.as_mut() {
                series_note(e, &taken, sel, &self.limits());
            }
            // Stage P (design part 1 §4.3): what the selector is read as,
            // chosen once.
            let Choice { shape } = super::shape::choose(taken, selector_id, &candidates, arms);
            let own = match shape {
                Shape::Empty => Planned::Read(SelectorFetchPlan::Empty),
                Shape::IndexRead(by_index) => {
                    // Issue #904 part 5: the selector's samples and its
                    // series' names and labels are one statement; statement
                    // R is not sent.
                    let ByIndex {
                        ids_sql: ids,
                        cap,
                        window,
                    } = by_index;
                    let sql = self.index_read(cq, &ids, cap, window);
                    if let Some(plan_explain) = explain.as_mut() {
                        plan_explain.push(
                            "series_resolution",
                            format!(
                                "label index: read in the sample statement \
                                     (name-less selector, cap {cap})"
                            ),
                            None,
                        );
                        plan_explain.push("sample_fetch", sql.sql().to_string(), None);
                        reads.push(compile::SelectorRead {
                            selector: selector_id,
                            pred: compile::selector_pred(
                                None,
                                &sample::window_predicate(lower_excl, upper_incl),
                                &sample::subquery_predicate(&ids),
                            ),
                            shape: compile::PqlShape::Samples,
                        });
                    }
                    Planned::Read(SelectorFetchPlan::Nameless {
                        sql,
                        cap,
                        info: sel.info_family,
                    })
                }
                // Issue #904 part 6: a pushed node over the label index is
                // one statement, statement R inside it; R is not sent.
                Shape::IndexPush {
                    node,
                    kind,
                    by_index,
                } => {
                    let window = by_index.window;
                    let members = self.mem_of_index(cq, sel, by_index, explain.as_deref_mut());
                    Planned::Node(match kind {
                        PushedKind::Instant(shape) => {
                            NodePlan::mem_instant(node, shape, members.into(), window)
                        }
                        PushedKind::Range(shape) => {
                            NodePlan::mem_range(node, shape, members, window)
                        }
                    })
                }
                // Issues #549 and #579: the grouped instant read; past the
                // statement-size cap, today's read. P4a2: over a lookup, its
                // members are read inside the statement.
                Shape::RawInstant {
                    node,
                    shape,
                    name,
                    instant,
                } => {
                    let window = (lower_excl, upper_incl);
                    Planned::Node(self.raw_instant_node(cq, node, shape, name, instant, window))
                }
                Shape::FanOut(groups) => Planned::Read(self.fan_out_plan(
                    cq,
                    selector_id,
                    groups,
                    (lower_excl, upper_incl),
                    explain.as_deref_mut(),
                    &mut reads,
                )?),
                Shape::GroupsInstant { node, push, groups } => Planned::Node(NodePlan::listed(
                    node,
                    push,
                    OwnRead::Groups(groups),
                    (lower_excl, upper_incl),
                )),
                Shape::GroupsRange {
                    node,
                    shape,
                    groups,
                } => {
                    // Issue #579 part 3: the statement reads the selector's
                    // own ID statement; the resolution says only whether a
                    // listed node has no series.
                    let series = groups.series_len();
                    let ids_sql = super::render::series::name_matcher_ids_query(
                        cq.tenant(),
                        &self.config.series_table,
                        &self.config.labels_table,
                        &sel.name_matchers,
                        &sel.matchers,
                        window,
                    );
                    // F6: today's multi-name fetch, sent only if the
                    // statement counts a histogram sample; refused now if
                    // its series are too many to name (step 9b-2).
                    let fan_out = FanOut::of(groups.into_groups(), (lower_excl, upper_incl))?;
                    let side = raw_side(
                        selector_id,
                        ids_sql,
                        super::render::names::SideForm::new(
                            super::render::names::side_form(
                                super::render::names::SideRole::NameRegex,
                                Some(series),
                            ),
                            None,
                        ),
                        Some(series),
                        (lower_excl, upper_incl),
                        Fallback::FanOut(fan_out),
                    );
                    Planned::Node(NodePlan::raw_range(node, shape, side))
                }
                // Issue #18 part B: a selector a rollup level can serve
                // reads it, however its series were found (issue #18
                // follow-up, R4).
                Shape::Routed { route, series } => {
                    let window = (lower_excl, upper_incl);
                    let (place, series) =
                        self.routed_inputs(cq, sel, route, window, shards, series, scope);
                    Planned::Read(self.rollup_fetch_plan(
                        cq,
                        sel,
                        place,
                        series,
                        &plan_params,
                        explain.as_deref_mut(),
                        scope,
                    ))
                }
                // P4b: a grouped instant node over a level-routed list.
                Shape::LevelInstant {
                    node,
                    push,
                    route,
                    series,
                } => {
                    let window = (lower_excl, upper_incl);
                    let (place, routed) =
                        self.routed_inputs(cq, sel, route, window, shards, series, scope);
                    let read = self.record_routed(cq, sel, place, routed, scope);
                    if let Some(e) = explain.as_mut() {
                        push_rollup_route(e, sel, route, &plan_params);
                    }
                    Planned::Node(NodePlan::level_instant(node, push, read))
                }
                // Issue #579 part 4: a range node's level side is staged
                // now; the node then reads the levels and the raw samples.
                Shape::LevelRange {
                    node,
                    shape,
                    route,
                    series,
                } => {
                    let side = self.level_side(
                        cq,
                        sel,
                        Some(shape),
                        route,
                        series,
                        window,
                        &plan_params,
                        scope,
                        shards,
                        explain.as_deref_mut(),
                    );
                    let scale = super::grouped::increase_scale(shape.func, sel);
                    Planned::Node(NodePlan::level_range(node, shape, scale, side))
                }
                // Part 4: a join's level side, staged with the node after
                // the loop.
                Shape::LevelJoinSide { route, series } => Planned::Side(self.level_side(
                    cq,
                    sel,
                    None,
                    route,
                    series,
                    window,
                    &plan_params,
                    scope,
                    shards,
                    explain.as_deref_mut(),
                )),
                Shape::RawRange {
                    node,
                    shape,
                    series,
                } => {
                    // Issue #579 part 3: pushed whatever the resolution.
                    // The statement reads the selector's ID statement —
                    // matchers included, warm cache or not — and the
                    // cache's list, when it has one, says only whether a
                    // listed node has no series.
                    let series = RawNaming::Resolved(series);
                    Planned::Node(self.raw_range_node(cq, node, shape, sel, window, series))
                }
                // Part 4: a shape-C side read raw, recorded with today's
                // fetch as its fallback.
                Shape::RawJoinSide { series } => {
                    Planned::Side(self.raw_join_side(cq, sel, window, RawNaming::Resolved(series)))
                }
                Shape::Plain { series } => Planned::Read(self.concrete_fetch_plan(
                    cq,
                    sel,
                    series.into_naming(),
                    lower_excl,
                    upper_incl,
                    explain.as_deref_mut(),
                    Some(&mut reads),
                )),
            };
            // A node staged now owns its selector's read; declined, the
            // selector takes its own.
            match own {
                Planned::Read(read) => fetch_plans.push(read),
                Planned::Side(side) => {
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    // Room at the first side for up to four joins' sides, no
                    // more at any time than step 9b-2's table of joins.
                    if join_sides.is_empty() {
                        join_sides.reserve_exact(2 * candidates.joins().count().min(4));
                    }
                    join_sides.push(side);
                }
                Planned::Node(node) => {
                    fetch_plans.push(SelectorFetchPlan::Empty);
                    self.stage_first(
                        cq,
                        plan,
                        node,
                        scope,
                        explain.as_deref_mut(),
                        &mut reads,
                        &mut staged,
                        &mut fetch_plans,
                    )?;
                }
            }
        }
        #[cfg(test)]
        if let Some(hook) = &self.after_loop {
            hook();
        }

        // Part 4: each shape-C node is staged once both its sides are
        // recorded, in node order. An accepted join's selectors each have a
        // plain metric name and one owner, so each side is recorded above
        // (T9b3-4).
        for (node, shape) in candidates.joins() {
            let join = NodePlan::join(node, shape, |id| {
                let at = join_sides
                    .iter()
                    .position(|side| side.selector == id)
                    .expect("both sides of an accepted join");
                join_sides.swap_remove(at)
            });
            self.stage_first(
                cq,
                plan,
                join,
                scope,
                explain.as_deref_mut(),
                &mut reads,
                &mut staged,
                &mut fetch_plans,
            )?;
        }

        // Issue #989 step 9b-5: from here the compiled query holds them.
        cq.nodes.hold(staged);

        // Issue #548: the chain model, built once, only under the
        // explain header, and rendered as one additive key. It is
        // O(tree nodes) with no I/O and no round trip, and it drives
        // nothing: phase 2 below fetches and evaluates exactly as it did
        // before this existed.
        if let Some(e) = explain.as_mut() {
            for shape in compile::plan_shapes(plan, &reads, read_grid)? {
                e.push_plan(shape);
            }
        }

        // Phase 2 (async, concurrent across the full selector set — the
        // ratified binop-concurrency contract): execute every selector's
        // already-built fetch plan at once via `join_all`. ONE sample
        // budget (issue #138) spans the whole set — the per-query bound,
        // not a per-selector one — and, issue #18, both reads of a query
        // read at a level's bucket ends.

        // Issues #549 and #579: every pushed node's statements run
        // concurrently with every other selector's fetch. Their rows are
        // charged to the SAME `budget`, per drained row, inside the
        // same drain loop.
        // Issue #914 (D8): each routed read's stage, with its statement,
        // before it is sent; its note, which the rows decide, after. And
        // what the statements sent here cannot settle: the selectors and
        // nodes whose rows decide what is sent next.
        let mut piece_at: Vec<Option<usize>> = vec![None; fetch_plans.len()];
        if let Some(plan_explain) = explain.as_mut() {
            plan_explain.fetch_started = true;
            for (i, fetch_plan) in fetch_plans.iter().enumerate() {
                if let SelectorFetchPlan::Rollup(rf) = fetch_plan {
                    plan_explain.push("rollup_piece", rf.sql.sql().to_string(), None);
                    piece_at[i] = Some(plan_explain.stages.len() - 1);
                }
            }
            for (i, fetch_plan) in fetch_plans.iter().enumerate() {
                if fetch_plan.statements().any(|s| s.then().decides()) {
                    plan_explain.undetermined.push(selector_entry(i));
                }
            }
            // P4a2, step 9a: a node with no statement leaves nothing open.
            for node in cq.nodes.iter() {
                if let Some(sql) = node.statement()
                    && let Some(entry) = render::continuation_entry(node.self_pos, sql.then())
                {
                    plan_explain.undetermined.push(entry);
                }
            }
        }
        // Issue #904 part 4: a request of listed reads sends them as one
        // statement first; each such read then takes its rows from it.
        let together = merged_listed_read(
            cq,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            &fetch_plans,
            self.limits().text_cap(),
        );
        // Issue #989 step 6.4a: the read phase, checked before any of it
        // is sent: every fetch plan's statements, every staged node's own,
        // and the merged read. A pushed node's fallbacks are written, and
        // checked, in the round that sends them (step 9b-2).
        self.check_phase(
            cq,
            Phase::Read {
                plans: &fetch_plans,
                together: together.as_ref().map(|(_, stmt)| stmt),
            },
        )?;
        let mut merged = self
            .read_listed_together(together, &fetch_plans, budget, explain.as_deref_mut())
            .await?;
        let fetches =
            plan.selectors
                .iter()
                .zip(fetch_plans)
                .enumerate()
                .map(|(i, (sel, fetch_plan))| {
                    self.execute_fetch_plan(sel, fetch_plan, merged[i].take(), budget, scope)
                });
        let (fetched, pushed) = join(
            join_all(fetches),
            self.run_pushes(&mut cq.nodes, candidates.nodes(), budget),
        )
        .await;
        self.continue_reads(cq, budget, scope, explain, fetched, pushed, piece_at)
            .await
    }

    /// Issue #989 step 9a (design part 1 §4.3): the phases after the read
    /// phase, each checked by [`Self::check_phase`] before it is sent: the
    /// follow-up reads (P4a2), round 1 (the declined nodes' fallbacks and
    /// the verdicts, P2), round 2 (the fallbacks of nodes whose verdict
    /// found nothing) and the raw re-read (D9). What fires is each
    /// statement's continuations as [`Fired::of`] reads them, in node order.
    #[allow(clippy::too_many_arguments)]
    async fn continue_reads(
        &self,
        cq: &mut CompiledQuery<'_>,
        budget: &SampleBudget,
        scope: &HistScope,
        mut explain: Option<&mut PlanExplain>,
        fetched: Vec<Result<FetchedWithTrace, ReadError>>,
        sent: Vec<Result<Sent<'_>, ReadError>>,
        piece_at: Vec<Option<usize>>,
    ) -> Result<Read, ReadError> {
        let plan = &cq.plan;
        // P4a2: the listed reads the first statements showed are needed,
        // sent after the join; boxed, so a request with none holds nothing
        // more. Borrowed only inside this block, so the list is not held
        // across a later await.
        let replies = self
            .follow_if_any(cq, sent, budget, explain.as_deref_mut())
            .await?;

        // Issue #836: the earliest built point of the reads served from a
        // level.
        let mut built: Option<i64> = None;
        // Addendum r6: the routed reads that returned level rows, read again
        // raw if the query turns out raw.
        let mut again: Vec<(SelectorId, Again)> = Vec::new();
        let mut data = SeriesData::new();
        for ((sel, series), piece) in plan.selectors.iter().zip(fetched).zip(piece_at) {
            let (series, trace) = series?;
            // Issue #18 part B: a routed selector's pieces, from its first
            // chunk, and whether a level served any of it.
            if let Some(trace) = trace {
                take_trace(
                    sel,
                    trace,
                    piece,
                    &mut again,
                    &mut built,
                    explain.as_deref_mut(),
                );
            }
            data.insert(sel.id, series);
        }

        // Issue #989 step 9a: each pushed node's reply, in node order: what
        // its rows fired ([`Fired::of`]). A node none fires on keeps its
        // answer.
        let mut kept: Vec<NodeRows> = Vec::with_capacity(replies.len());
        let mut kept_again: Vec<(usize, Vec<(SelectorId, KeptRead)>)> = Vec::new();
        // Addendum r6: a node kept on its level answer keeps its fallbacks,
        // its `Level` sides' re-reads.
        let mut fallbacks: Vec<(SelectorId, SelectorFetchPlan)> = Vec::new();
        // Issue #989 step P2: the matching nodes asked for their verdict
        // at their first bad step, in node order.
        let mut asks: Vec<VerdictAsk> = Vec::new();
        for reply in replies {
            let NodeReply { node, seen, fired } = reply?;
            // Issue #810 (D9): a statement that counted a histogram turns the
            // query raw.
            if seen {
                scope.saw_histograms();
            }
            let (reason, sides) = match fired {
                Fired::Kept { again, level } => {
                    // P3-cut: a kept node's observed point, already in step
                    // time (a pushed selector has no offset and no `@`).
                    if let Some(b) = level.built {
                        lower_built(&mut built, b);
                    }
                    if let (Some(e), Some((stage, note))) = (explain.as_mut(), level.note) {
                        e.stages[stage].note = Some(note);
                    }
                    if let Some(records) = again {
                        // Issue #810 (D6): a level side marks the answer
                        // `rollup` whatever rows it returned.
                        if let Some(e) = explain.as_mut() {
                            e.rollup = true;
                        }
                        kept_again.push((node.self_pos, records));
                    }
                    kept.push(node);
                    continue;
                }
                Fired::Declined { reason, sides } => (reason, sides),
            };
            // Issue #989 step P2: a matching node whose sides are both read
            // raw asks for its verdict at its first bad step instead of
            // reading its sides in.
            if let Reason::Matched(at, MatchJoin { shape: join, spec }) = reason
                && sides.iter().all(|(_, f)| matches!(f, Fallback::Raw { .. }))
            {
                // The first bad step's one-point grid, built once: the
                // verdict reads it and the request's errors are ordered by
                // it.
                let at = join.grid.point(at);
                if let Some(stmt) = self.render_verdict(cq, join, spec, &sides, at)
                    && self.limits().fits_text(stmt.sql())
                {
                    let stage = explain.as_mut().map(|plan_explain| {
                        reason.stage(plan_explain);
                        plan_explain.push("match_verdict", stmt.sql().to_string(), None);
                        plan_explain.stages.len()
                    });
                    asks.push(VerdictAsk {
                        stmt,
                        stage,
                        t_ms: at.start_ms,
                        spec: spec.clone(),
                        one_name: spec.many_one(&join.lhs, &join.rhs).1.metric_name.clone(),
                        fallbacks: sides,
                    });
                    continue;
                }
            }
            // Issue #989 step 7: the node's fallbacks are sent now, so
            // written now.
            fallbacks.extend(self.decline_node(
                cq,
                plan,
                sides,
                scope,
                reason,
                explain.as_deref_mut(),
            ));
        }
        // Issue #989 step 6.4a: the fallbacks' phase, checked before any
        // fallback is sent (step 7: a raw side's is written at F6, above);
        // step P2: the round's verdicts with them.
        self.check_phase(
            cq,
            Phase::Round {
                fallbacks: &fallbacks,
                verdicts: &asks,
            },
        )?;
        // Issue #989 step P2 (D6): the round's fallback reads and verdicts
        // go out together; the fallbacks' read errors are checked first, in
        // node order, then each verdict's, then the earliest verdict's
        // matching error is returned.
        let (refetched, verdicts) = join(
            self.send_fallbacks(plan, &mut fallbacks, budget, scope),
            join_all(
                asks.iter()
                    .map(|a| self.fetch_lookup::<super::grouped_rows::MatchVerdictRow>(&a.stmt)),
            ),
        )
        .await;
        take_fallbacks(
            plan,
            fallbacks,
            refetched,
            &mut again,
            &mut built,
            explain.as_deref_mut(),
            &mut data,
        )?;
        // A node whose step raises nothing on its fallbacks' series reads
        // them in, as before, in a second round.
        let mut raised: Option<(i64, pulsus_promql::PromqlError)> = None;
        let mut gap: Vec<(SelectorId, SelectorFetchPlan)> = Vec::new();
        // Stages inserted so far, which move later nodes' places.
        let mut moved = 0;
        for (ask, rows) in asks.into_iter().zip(verdicts) {
            match rows?.into_iter().next() {
                Some(row) => {
                    if raised.as_ref().is_none_or(|(t, _)| ask.t_ms < *t) {
                        raised = Some((ask.t_ms, verdict_error(&ask.spec, &ask.one_name, row)));
                    }
                }
                None => {
                    // The node's side-read stages go where today's are:
                    // right after its own stages.
                    let mut stages = ask.stage.map(|_| PlanExplain::new("metrics"));
                    for (selector, fallback) in ask.fallbacks {
                        let resolved =
                            self.fallback_plan(cq, &plan.selectors[selector], fallback, scope);
                        if let Some(stages) = stages.as_mut() {
                            push_fallback_stages(stages, &resolved);
                        }
                        gap.push((selector, resolved));
                    }
                    if let (Some(plan_explain), Some(at), Some(stages)) =
                        (explain.as_mut(), ask.stage, stages)
                    {
                        let added = stages.stages.len();
                        plan_explain
                            .stages
                            .splice(at + moved..at + moved, stages.stages);
                        moved += added;
                    }
                }
            }
        }
        if let Some((_, e)) = raised {
            return Err(ReadError::Promql(e));
        }
        // Step 6.4a: round 2's phase, checked before it is sent.
        self.check_phase(
            cq,
            Phase::Round {
                fallbacks: &gap,
                verdicts: &[],
            },
        )?;
        let regap = self.send_fallbacks(plan, &mut gap, budget, scope).await;
        take_fallbacks(
            plan,
            gap,
            regap,
            &mut again,
            &mut built,
            explain.as_deref_mut(),
            &mut data,
        )?;
        // Addendum r6: a statement counted a histogram. Every read that
        // returned level rows, and every node kept on its level answer, is
        // read again raw, one statement a selector; the node is then
        // evaluated here.
        let raw = scope.seen();
        if raw {
            let reread: std::collections::HashSet<usize> =
                kept_again.iter().map(|(pos, _)| *pos).collect();
            kept.retain(|node| !reread.contains(&node.self_pos));
            #[cfg(test)]
            BEFORE_AGAIN.with(|hook| {
                if let Some(hook) = hook.borrow().as_ref() {
                    hook();
                }
            });
            // Issue #989 step P9: a kept level node's re-read is its push on
            // the raw route, in the routing-off request's own shape and
            // stager, each side named as its routed read named it. The
            // routing-off plan is chosen here for the whole round.
            let raw_plan = &cq.raw_plan;
            // The routing-off verdicts, once when a node is kept; the pushes
            // borrow their shapes.
            let raw_nodes = if kept_again.is_empty() {
                Vec::new()
            } else {
                super::grouped::pushed_nodes(raw_plan, &raw_plan.params, self.push)
            };
            let mut staged: Vec<StagedNode> = Vec::new();
            let mut raw_back: Vec<(SelectorId, SelectorFetchPlan)> = Vec::new();
            {
                for (pos, records) in kept_again {
                    // A node the routing-off plan does not push (its grid
                    // overflows) is read again raw, as before.
                    let Some(node) = super::shape::node_at(raw_nodes.iter(), pos) else {
                        again.extend(records.into_iter().map(|(s, r)| (s, r.into_again())));
                        continue;
                    };
                    self.stage_raw_again(
                        cq,
                        raw_plan,
                        node,
                        records,
                        explain.as_deref_mut(),
                        &mut staged,
                        &mut |id, read| raw_back.push((id, read)),
                    )?;
                }
            }
            cq.nodes.hold(staged);
            // Issue #989 step 6.4a: the raw re-read phase, checked before
            // any re-read is sent. Each statement is built, checked and
            // dropped in turn, so no second list is held; each is built
            // again where it is sent.
            self.check_phase(
                cq,
                Phase::Reread {
                    plan,
                    again: &again,
                },
            )?;
            self.check_phase(
                cq,
                Phase::RawPush {
                    fallbacks: &raw_back,
                },
            )?;
            let pushes = self.run_pushes(&mut cq.nodes, raw_nodes.iter(), budget);
            let cq = &*cq;
            let selectors: Vec<SelectorId> = again.iter().map(|(selector, _)| *selector).collect();
            let rereads = join_all(again.into_iter().map(|(selector, a)| {
                self.fetch_raw_again(cq, &plan.selectors[selector], a, budget)
            }));
            let backs = self.send_fallbacks(raw_plan, &mut raw_back, budget, scope);
            let ((read, repushed), back_read) = join(join(rereads, pushes), backs).await;
            // P4a2: a raw shape B push whose rows show one member a group
            // sends its listed read, as the first round's does.
            let repushed = self
                .follow_if_any(cq, repushed, budget, explain.as_deref_mut())
                .await?;
            for (selector, series) in selectors.into_iter().zip(read) {
                let (series, trace) = series?;
                if let (Some(trace), Some(e)) = (trace, explain.as_mut()) {
                    for (sql, note) in trace.stages {
                        e.push("rollup_piece", sql, Some(note));
                    }
                }
                data.insert(selector, series);
            }
            take_raw_fallbacks(
                raw_plan,
                raw_back,
                back_read,
                explain.as_deref_mut(),
                &mut data,
            )?;
            // P9: a raw push whose rows decline it (or whose match raises)
            // reads its sides by their fallbacks in a second round, and the
            // evaluator answers or raises.
            let mut declined: Vec<(SelectorId, SelectorFetchPlan)> = Vec::new();
            for reply in repushed {
                let NodeReply { node, fired, .. } = reply?;
                match fired {
                    Fired::Kept { .. } => kept.push(node),
                    Fired::Declined { reason, sides } => declined.extend(self.decline_node(
                        cq,
                        raw_plan,
                        sides,
                        scope,
                        reason,
                        explain.as_deref_mut(),
                    )),
                }
            }
            if !declined.is_empty() {
                self.check_phase(
                    cq,
                    Phase::Round {
                        fallbacks: &declined,
                        verdicts: &[],
                    },
                )?;
                let read = self
                    .send_fallbacks(raw_plan, &mut declined, budget, scope)
                    .await;
                take_raw_fallbacks(raw_plan, declined, read, explain, &mut data)?;
            }
        }
        if !kept.is_empty() {
            for (self_pos, node) in nodes_offloaded(&self.eval_gate, kept).await? {
                data.insert_pushed(self_pos, node);
            }
        }
        Ok(Read { data, raw, built })
    }

    /// Issue #989 step 9a: the one place a phase is checked (6.4a) before
    /// it is sent.
    fn check_phase(&self, cq: &CompiledQuery<'_>, phase: Phase<'_>) -> Result<(), ReadError> {
        use super::render::check;
        // The staged nodes' own statements, of either round.
        let nodes = cq.nodes.iter().filter_map(StagedNode::statement);
        match phase {
            Phase::Read { plans, together } => check::phase(
                plans
                    .iter()
                    .flat_map(SelectorFetchPlan::statements)
                    .chain(nodes)
                    .chain(together),
                cq,
            ),
            Phase::Follow(stmts) => check::phase(stmts.iter().flatten(), cq),
            Phase::Round {
                fallbacks,
                verdicts,
            } => check::phase(
                fallbacks
                    .iter()
                    .flat_map(|(_, fallback)| fallback.statements())
                    .chain(verdicts.iter().map(|a| &a.stmt)),
                cq,
            ),
            Phase::RawPush { fallbacks } => check::phase(
                nodes.chain(
                    fallbacks
                        .iter()
                        .flat_map(|(_, fallback)| fallback.statements()),
                ),
                cq,
            ),
            Phase::Reread { plan, again } => {
                for (selector, a) in again {
                    let stmt = self.render_again(cq, &plan.selectors[*selector], a)?;
                    check::phase(std::iter::once(&stmt), cq)?;
                }
                Ok(())
            }
        }
    }

    /// Issue #989 steps 7 and 9b-2: a pushed side's fallback as the fetch
    /// it sends, written here when it is sent: the one place a [`Fallback`]
    /// is written, with no explain, because its stages are its sender's
    /// ([`push_fallback_stages`]). `scope` is the request's own.
    fn fallback_plan(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        fallback: Fallback,
        scope: &HistScope,
    ) -> SelectorFetchPlan {
        match fallback {
            Fallback::Raw {
                naming,
                window: (lo, hi),
            } => self.concrete_fetch_plan(cq, sel, naming, lo, hi, None, None),
            Fallback::Routed(read) => {
                let RoutedRead {
                    place,
                    naming,
                    others,
                    ..
                } = *read;
                self.routed_plan(cq, sel, place, others, named_series(naming), scope)
            }
            Fallback::FanOut(fan_out) => self.multi_fetch_plan(cq, fan_out, None).0,
            Fallback::Index { ids, cap, window } => SelectorFetchPlan::Nameless {
                sql: self.index_read(cq, &ids, cap, window),
                cap,
                info: false,
            },
        }
    }

    /// Issue #989 step 9b-3: declined nodes' fallbacks written to be sent,
    /// one a selector of `plan`, in their order.
    fn write_fallbacks(
        &self,
        cq: &CompiledQuery<'_>,
        plan: &pulsus_promql::QueryPlan,
        fallbacks: impl IntoIterator<Item = (SelectorId, Fallback)>,
        scope: &HistScope,
    ) -> impl Iterator<Item = (SelectorId, SelectorFetchPlan)> {
        fallbacks
            .into_iter()
            .map(move |(s, f)| (s, self.fallback_plan(cq, &plan.selectors[s], f, scope)))
    }

    /// Issue #904 part 5: a name-less selector's samples and its series'
    /// names and labels in one statement, over its ID statement `ids`.
    fn index_read(
        &self,
        cq: &CompiledQuery<'_>,
        ids: &str,
        cap: u64,
        (lower_excl, upper_incl): (i64, i64),
    ) -> Statement {
        let labels = super::render::series::nameless_series_labels(
            cq.tenant(),
            &self.config.labels_table,
            ids,
            cap,
        );
        render::labelled(
            cq,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            ids,
            &labels,
            "concat(labels, '\\n', metric_name)",
            None,
            lower_excl,
            upper_incl,
        )
    }

    /// Declined nodes' fallbacks, sent together; each read's result in
    /// the fallbacks' order.
    async fn send_fallbacks(
        &self,
        plan: &pulsus_promql::QueryPlan,
        fallbacks: &mut [(SelectorId, SelectorFetchPlan)],
        budget: &SampleBudget,
        scope: &HistScope,
    ) -> Vec<Result<FetchedWithTrace, ReadError>> {
        join_all(fallbacks.iter_mut().map(|(selector, fallback)| {
            let fetch_plan = std::mem::replace(fallback, SelectorFetchPlan::Empty);
            self.execute_fetch_plan(&plan.selectors[*selector], fetch_plan, None, budget, scope)
        }))
        .await
    }

    /// Issue #989 step P2: a matching node's verdict statement on the
    /// one-point grid `at`, each side named by its fallback's series: a
    /// listed fallback by its IDs where the ID statement was (step 8's
    /// `ListedIds`, members from the label table), a lookup fallback by its
    /// lookup. `None` when a side's form is not one the verdict can name
    /// its fallback's series in (`names::side_form`, `SideRole::Verdict`).
    fn render_verdict(
        &self,
        cq: &CompiledQuery<'_>,
        join: &super::grouped::JoinShape,
        spec: &super::grouped::MatchSpec,
        fallbacks: &[(SelectorId, Fallback)],
        at: super::grouped::Grid,
    ) -> Option<Statement> {
        use super::render::names::{self, SideForm};
        let named = |sel: SelectorId| -> Option<(SideForm, &str, (i64, i64))> {
            let Some(Fallback::Raw { naming, window }) =
                fallbacks.iter().find(|(s, _)| *s == sel).map(|(_, f)| f)
            else {
                unreachable!("a verdict's sides are read raw")
            };
            let listed = match naming {
                Naming::Listed(pairs) => Some(pairs.len()),
                Naming::Lookup(_) => None,
            };
            let kind = names::side_form(names::SideRole::Verdict, listed);
            // A listed fallback the form does not list (over the limit) has
            // no text the verdict can name its series by.
            if listed.is_some() && !kind.is_listed() {
                return None;
            }
            let (written, ids) = match naming {
                Naming::Listed(pairs) => (
                    Some(super::render::grouped::listed_side(
                        kind,
                        minted_pairs(pairs),
                        None,
                        false,
                    )),
                    "",
                ),
                Naming::Lookup(ids) => (None, ids.as_str()),
            };
            Some((SideForm::new(kind, written), ids, *window))
        };
        let (lf, lids, lw) = named(join.lhs.selector)?;
        let (rf, rids, rw) = named(join.rhs.selector)?;
        let (ls, rs) = (
            super::shape::join_spec(&join.lhs),
            super::shape::join_spec(&join.rhs),
        );
        let side = |form, ids, spec, window| {
            render::NodeSide::new(
                form,
                ids,
                cq,
                &self.config.samples_table,
                &self.config.labels_table,
                spec,
                window,
                None,
            )
        };
        let sides = [side(&lf, lids, &ls, lw), side(&rf, rids, &rs, rw)];
        Some(render::match_verdict(cq, spec, join.bin, &sides, at))
    }

    /// The fetch plan of a concrete-name selector from its resolution —
    /// the statements today's route sends. With `explain` and `reads` it
    /// records what it renders; [`Self::fallback_plan`] writes a pushed
    /// side's fallback with neither.
    #[allow(clippy::too_many_arguments)]
    fn concrete_fetch_plan(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        naming: Naming,
        lower_excl: i64,
        upper_incl: i64,
        mut explain: Option<&mut PlanExplain>,
        reads: Option<&mut compile::SelectorReads>,
    ) -> SelectorFetchPlan {
        match naming {
            Naming::Listed(pairs) => {
                let labels_by_fp: HashMap<Fingerprint, LabelSet> = pairs.iter().cloned().collect();
                let fps: Vec<Fingerprint> = pairs.into_iter().map(|(fp, _)| fp).collect();
                let total_fps = fps.len();
                // The plan leaf's list, kept only under the explain header.
                let leaf_fps = explain.is_some().then(|| fps.clone());
                // #835 addendum: one paired statement over the whole
                // list, today's chunks only past the text limit.
                let sqls = listed_statements(
                    cq,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    sql_literals(&fps),
                    lower_excl,
                    upper_incl,
                    self.limits().text_cap(),
                );
                drop(fps);
                // Issue #548: the leaf carries the FIRST statement's
                // fingerprint list — the whole list, or past the text
                // limit the first chunk's — which is the rule the explain
                // surface already follows for stage SQL; the chunk driver
                // is not represented and the module doc says so. Sorted
                // here the way `listed_statements` sorts, so the leaf and
                // the statement carry one list.
                //
                // **A read is recorded only where a statement is sent**:
                // an empty fingerprint set — a concrete metric name the
                // cache does not know — yields zero statements, and a read
                // recorded there would put a plan naming a statement on
                // the explain surface for a read the database never
                // performed (code review round 2).
                if let Some(mut sorted) = leaf_fps
                    && let Some(reads) = reads
                    && !sqls.is_empty()
                {
                    sorted.sort_unstable();
                    let lits = sql_literals(&sorted);
                    let first: &[FpLiteral] = if sqls.len() == 1 {
                        &lits
                    } else {
                        sample::chunk_fingerprints(&lits, sample::CHUNK_THRESHOLD)[0]
                    };
                    reads.push(compile::SelectorRead {
                        selector: sel.id,
                        pred: compile::selector_pred(
                            None,
                            &sample::window_predicate(lower_excl, upper_incl),
                            &sample::fingerprints_predicate(first),
                        ),
                        shape: compile::PqlShape::Samples,
                    });
                }
                if let Some(plan_explain) = explain.as_mut() {
                    // Chunk elision (finding 5): only the first chunk's
                    // SQL is surfaced verbatim; a note names how many
                    // more chunks (and total fingerprints) were fetched
                    // identically, avoiding an O(chunks) explain blow-up
                    // for a selector matching thousands of series.
                    if let Some(first) = sqls.first() {
                        let note = (sqls.len() > 1).then(|| {
                            format!(
                                "(+{} more chunks like this one, {total_fps} fingerprints total)",
                                sqls.len() - 1
                            )
                        });
                        plan_explain.push("sample_fetch", first.sql().to_string(), note);
                    }
                }
                SelectorFetchPlan::Chunks {
                    sqls,
                    labels_by_fp,
                    window: (lower_excl, upper_incl),
                }
            }
            Naming::Lookup(sql) => {
                if explain.is_some()
                    && let Some(reads) = reads
                {
                    reads.push(compile::SelectorRead {
                        selector: sel.id,
                        pred: compile::selector_pred(
                            None,
                            &sample::window_predicate(lower_excl, upper_incl),
                            &sample::subquery_predicate(&sql),
                        ),
                        shape: compile::PqlShape::Samples,
                    });
                }
                // Issue #904 part 5: the float and histogram parts and
                // the series' labels in one statement; for `info()`'s
                // metadata selector, its cap checked inside it.
                let name = sel.metric_name.as_deref().unwrap_or_default();
                let guard = sel.info_family.then_some(self.limits().max_info_series());
                let fetch_sql = render::labelled(
                    cq,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    &sql,
                    &super::render::series::one_name_labels(
                        cq.tenant(),
                        &self.config.labels_table,
                        name,
                        &sql,
                    ),
                    "labels",
                    guard,
                    lower_excl,
                    upper_incl,
                );
                if let Some(e) = explain.as_mut() {
                    e.push("sample_fetch", fetch_sql.sql().to_string(), None);
                }
                SelectorFetchPlan::Fallback {
                    sql: fetch_sql,
                    info: guard.is_some(),
                }
            }
        }
    }

    /// Issue #989 step 9b-3: a node staged by stage P, in its loop or, a
    /// join, after it: declined, each of its selectors takes its own read in
    /// its place in `fetch_plans`; a recorded fallback writes no stage here.
    #[allow(clippy::too_many_arguments)]
    fn stage_first(
        &self,
        cq: &CompiledQuery<'_>,
        plan: &pulsus_promql::QueryPlan,
        node: NodePlan<'_>,
        scope: &HistScope,
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        staged: &mut Vec<StagedNode>,
        fetch_plans: &mut [SelectorFetchPlan],
    ) -> Result<(), ReadError> {
        self.stage_node(
            cq,
            plan,
            node,
            scope,
            false,
            explain,
            reads,
            staged,
            &mut |id, read| fetch_plans[id] = read,
        )
    }

    /// Issue #989 step 9b-3: the one stager of a pushed node, whatever its
    /// form, for stage P and for P9's raw push: its statement fitted, its
    /// explain entries, and the staged record. The reads its selectors take
    /// instead when it is declined, given to `own`; none when it is staged. A
    /// [`NodeForm`] is told apart here and nowhere after.
    #[allow(clippy::too_many_arguments)]
    fn stage_node(
        &self,
        cq: &CompiledQuery<'_>,
        plan: &pulsus_promql::QueryPlan,
        node: NodePlan<'_>,
        scope: &HistScope,
        restaged: bool,
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        staged: &mut Vec<StagedNode>,
        own: &mut TakeRead<'_>,
    ) -> Result<(), ReadError> {
        let NodePlan { self_pos, form } = node;
        let at = At {
            engine: self,
            cq,
            plan,
            scope,
            self_pos,
            restaged,
        };
        match form {
            NodeForm::Listed {
                push,
                own: read,
                window,
            } => {
                let form = ListedInstant {
                    at,
                    push,
                    window,
                    own: read,
                };
                self.stage_form(at, form, explain, reads, staged, own)
            }
            NodeForm::LevelInstant { push, read } => self.stage_form(
                at,
                LevelInstant::new(at, push, read),
                explain,
                reads,
                staged,
                own,
            ),
            NodeForm::MemInstant {
                shape,
                members,
                window,
            } => {
                let form = MemInstant::new(at, shape, members, window);
                self.stage_form(at, form, explain, reads, staged, own)
            }
            NodeForm::MemRange {
                shape,
                members,
                window,
            } => {
                let form = MemRange {
                    at,
                    shape,
                    members,
                    window,
                };
                self.stage_form(at, form, explain, reads, staged, own)
            }
            NodeForm::RawRange { shape, side } => self.stage_form(
                at,
                RawRange { at, shape, side },
                explain,
                reads,
                staged,
                own,
            ),
            NodeForm::Sided { form, sides } => {
                self.stage_form(at, Sided::new(at, form, sides), explain, reads, staged, own)
            }
        }
    }

    /// [`Self::stage_node`]'s body, one for every form.
    #[allow(clippy::too_many_arguments)]
    fn stage_form<F: StagedForm>(
        &self,
        at: At<'_, '_>,
        mut form: F,
        mut explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        staged: &mut Vec<StagedNode>,
        own: &mut TakeRead<'_>,
    ) -> Result<(), ReadError> {
        let sent = match self.fit_node(&mut form, explain.as_deref_mut()) {
            Ok(sent) => sent,
            // The rejected push is dropped before its selectors' reads are
            // written.
            Err(why) => return self.read_declined(at, form.declined(why), explain, reads, own),
        };
        // The same rule the sample fetch follows: a read is recorded only
        // where a statement is sent.
        let mut stage = None;
        let sql = sent.map(|(stmt, note)| {
            if let Some(e) = explain {
                form.reads(reads);
                e.push(F::STAGE, stmt.sql().to_string(), note);
                stage = Some(e.stages.len() - 1);
            }
            stmt
        });
        let (then, kind) = form.staged(stage);
        staged.push(StagedNode {
            self_pos: at.self_pos,
            sql: NodeStatement::of(sql, then),
            kind,
        });
        Ok(())
    }

    /// Issue #989 step 9b-3: a node declined while it is staged: its
    /// selectors' reads, written and given to `own`, the one place. A read of
    /// its selector's own writes its explain stages; a recorded fallback's are
    /// written for a restaged node alone (`At::restaged`).
    fn read_declined(
        &self,
        at: At<'_, '_>,
        declined: Declined,
        mut explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
        own: &mut TakeRead<'_>,
    ) -> Result<(), ReadError> {
        let At {
            cq, plan, scope, ..
        } = at;
        let mut fallback = |back: (SelectorId, Fallback)| {
            for (id, read) in self.write_fallbacks(cq, plan, [back], scope) {
                if let (true, Some(e)) = (at.restaged, explain.as_deref_mut()) {
                    push_fallback_stages(e, &read);
                }
                own(id, read);
            }
        };
        match declined {
            Declined::Own { id, read, window } => {
                let read = match read {
                    OwnRead::Named(naming) => self.concrete_fetch_plan(
                        cq,
                        &plan.selectors[id],
                        naming,
                        window.0,
                        window.1,
                        explain,
                        Some(reads),
                    ),
                    OwnRead::Groups(groups) => {
                        self.fan_out_plan(cq, id, groups, window, explain, reads)?
                    }
                };
                own(id, read);
            }
            Declined::Routed(id, read) => fallback((id, Fallback::Routed(read))),
            Declined::Sides(sides) => sides
                .into_iter()
                .for_each(|s| fallback((s.selector, s.fallback))),
        }
        Ok(())
    }

    /// Issue #85 (M6-08c): a name-less selector's groups read in ONE flat
    /// `fingerprint IN (…)` fetch, with its read recorded under explain.
    fn fan_out_plan(
        &self,
        cq: &CompiledQuery<'_>,
        selector_id: SelectorId,
        groups: super::labels::MetricGroups,
        (lower_excl, upper_incl): (i64, i64),
        explain: Option<&mut PlanExplain>,
        reads: &mut compile::SelectorReads,
    ) -> Result<SelectorFetchPlan, ReadError> {
        let fan_out = FanOut::of(groups.into_groups(), (lower_excl, upper_incl))?;
        let (fetch_plan, read) = self.multi_fetch_plan(cq, fan_out, explain);
        if let Some(pred) = read {
            reads.push(compile::SelectorRead {
                selector: selector_id,
                pred,
                shape: compile::PqlShape::Samples,
            });
        }
        Ok(fetch_plan)
    }

    /// Issue #989 step 9b-3: a concrete selector's raw range node, its side
    /// prepared as a range's, staged first or again (P9).
    fn raw_range_node<'n>(
        &self,
        cq: &CompiledQuery<'_>,
        node: &super::grouped::PushShape,
        shape: &'n super::grouped::RangeShape,
        sel: &SelectorSpec,
        window: DataWindow,
        series: RawNaming<'_>,
    ) -> NodePlan<'n> {
        let side = self.concrete_raw_side(cq, sel, window, series, Some(shape));
        NodePlan::raw_range(node, shape, side)
    }

    /// Issue #989 step 9b-3: a raw join side, staged first or again (P9).
    fn raw_join_side(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        window: DataWindow,
        series: RawNaming<'_>,
    ) -> PushSide {
        self.concrete_raw_side(cq, sel, window, series, None)
    }

    /// Issue #989 step 9b-3: a concrete selector's raw grouped instant node,
    /// staged first or again (P9): over its list, its own read the list's; or
    /// over its lookup, statement R inside the statement (P4a2).
    fn raw_instant_node<'n>(
        &self,
        cq: &CompiledQuery<'_>,
        node: &super::grouped::PushShape,
        shape: &'n super::grouped::GroupedShape,
        name: &str,
        instant: super::shape::RawInstant,
        window: (i64, i64),
    ) -> NodePlan<'n> {
        match instant {
            super::shape::RawInstant::Listed(push, naming) => {
                NodePlan::listed(node, push, OwnRead::Named(naming), window)
            }
            super::shape::RawInstant::Lookup(ids) => {
                NodePlan::mem_instant(node, shape, self.mem_of_lookup(cq, ids, name), window)
            }
        }
    }

    /// A concrete selector's raw side, a raw range's (`range`) or a raw
    /// join's, as `raw_range_node` or `raw_join_side` asks: its listed count,
    /// its ID statement — matchers included, warm cache or not — its form,
    /// and what today's fetch is written from, sent only on F6, F11 or F13.
    /// Its naming is given by [`RawNaming`]: the one writer of a raw side's
    /// form (issue #989 step P9).
    fn concrete_raw_side(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        window: DataWindow,
        series: RawNaming<'_>,
        range: Option<&super::grouped::RangeShape>,
    ) -> PushSide {
        let raw_ids = || self.id_statement(cq, sel, (window.start_ms, window.end_ms));
        // A recorded naming keeps the routed read's members (design §6): its
        // list, or its lookup's own text, for the push and its fallback
        // alike.
        let (ids_sql, naming, whole) = match series {
            RawNaming::Resolved(series) => {
                let whole = series.naming_whole();
                (raw_ids(), series.into_naming(), whole)
            }
            // A lookup's own text.
            RawNaming::Recorded(Naming::Lookup(text), whole) => {
                (text.clone(), Naming::Lookup(text), whole)
            }
            RawNaming::Recorded(naming, whole) => (raw_ids(), naming, whole),
        };
        let listed = naming.listed_len();
        // Issue #989 step 7: a range node's raw side names its series by
        // the range rule (design part 2 §5.1) when its list is the metric's
        // whole cached set (part W); step 8: a join side by its IDs when
        // their text is no longer than its ID statement's.
        let role = match range {
            Some(_) => super::render::names::SideRole::RawRange { whole },
            None => super::render::names::SideRole::RawJoin {
                whole,
                list_len: match &naming {
                    Naming::Listed(pairs) => pulsus_model::FpSet::rendered_len_of(
                        pairs.iter().map(|(fp, _)| fp.sql_literal()),
                    ),
                    Naming::Lookup(_) => 0,
                },
                ids_len: ids_sql.len(),
            },
        };
        let kind = super::render::names::side_form(role, listed);
        let known = match &naming {
            Naming::Listed(pairs) if kind.is_listed() => Some(super::render::grouped::listed_side(
                kind,
                minted_pairs(pairs),
                range.and_then(|shape| shape.grouping.as_ref()),
                false,
            )),
            _ => None,
        };
        raw_side(
            sel.id,
            ids_sql,
            super::render::names::SideForm::new(kind, known),
            listed,
            (window.start_ms, window.end_ms),
            Fallback::Raw {
                naming,
                window: (window.start_ms, window.end_ms),
            },
        )
    }

    /// Issue #989 step P9: a kept level node on the raw route, over
    /// `raw_plan`, the routing-off plan, in the form the routing-off request
    /// gives it, each side named as its routed read, or its own raw side,
    /// named it (the cache's list, or its ID statement).
    fn raw_again<'n>(
        &self,
        cq: &CompiledQuery<'_>,
        raw_plan: &pulsus_promql::QueryPlan,
        node: &'n super::grouped::PushShape,
        records: Vec<(SelectorId, KeptRead)>,
    ) -> Result<NodePlan<'n>, ReadError> {
        use super::grouped::PushKind;
        let selectors = &raw_plan.selectors;
        let mut kept = KeptSides::of(records);
        let named = |(naming, whole, (start_ms, end_ms)): Recorded| {
            let window = DataWindow { start_ms, end_ms };
            (window, RawNaming::Recorded(naming, whole))
        };
        Ok(match &node.kind {
            PushKind::Range(shape) => {
                let (window, series) = named(kept.take(shape.selector));
                let sel = &selectors[shape.selector];
                self.raw_range_node(cq, node, shape, sel, window, series)
            }
            PushKind::Join(j) => NodePlan::join(node, j, |id| {
                let (window, series) = named(kept.take(id));
                self.raw_join_side(cq, &selectors[id], window, series)
            }),
            // P4b's level instant node: raw shape B, as the routing-off
            // request stages it: its list's members, else statement R by
            // its lookup inside it (P4a2's lookup push).
            PushKind::Instant(shape) => {
                let (naming, _, window) = kept.take(shape.selector);
                let name = concrete_name(&selectors[shape.selector])?;
                let instant = super::shape::raw_instant(shape, naming, name);
                self.raw_instant_node(cq, node, shape, name, instant, window)
            }
        })
    }

    /// Issue #989 step P9: a kept level node staged again raw, prepared and
    /// staged over `raw_plan`; the reads of its sides, given to `own`, when
    /// it is declined at staging.
    #[allow(clippy::too_many_arguments)]
    fn stage_raw_again(
        &self,
        cq: &CompiledQuery<'_>,
        raw_plan: &pulsus_promql::QueryPlan,
        node: &super::grouped::PushShape,
        records: Vec<(SelectorId, KeptRead)>,
        mut explain: Option<&mut PlanExplain>,
        staged: &mut Vec<StagedNode>,
        own: &mut TakeRead<'_>,
    ) -> Result<(), ReadError> {
        let raw = self.raw_again(cq, raw_plan, node, records)?;
        // The push's explain stage is the last one its stager writes, when
        // it stages a statement (`p9_note`).
        let before = explain.as_ref().map_or(0, |e| e.stages.len());
        let nodes = staged.len();
        self.stage_node(
            cq,
            raw_plan,
            raw,
            &HistScope::routing_off(),
            true,
            explain.as_deref_mut(),
            &mut compile::SelectorReads::empty(),
            staged,
            own,
        )?;
        // The push's own stage is the last one written when a push was
        // staged: a declined join writes no push, and a push writes no
        // stage after its own.
        p9_note(explain, before, staged.len() > nodes);
        Ok(())
    }

    /// Issue #579 part 4: a level side of a range (`range`) or join node:
    /// it reads its coverage now (S1, one a level from the route's down,
    /// issue #18 part 2a); the node's statements then read the levels and
    /// the raw samples. Its fallback is today's route.
    #[allow(clippy::too_many_arguments)]
    fn level_side(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        range: Option<&super::grouped::RangeShape>,
        route: &super::rollup::Route,
        sel_series: super::series::SelectorSeries<'_>,
        window: DataWindow,
        plan_params: &pulsus_promql::PlanParams,
        scope: &HistScope,
        shards: u32,
        mut explain: Option<&mut PlanExplain>,
    ) -> PushSide {
        let whole = sel_series.naming_whole();
        let naming = sel_series.into_naming();
        let count = naming.listed_len();
        let role = if range.is_some() {
            super::render::names::SideRole::Range
        } else {
            super::render::names::SideRole::LevelJoin
        };
        let kind = super::render::names::side_form(role, count);
        // Issue #18 part 2c: a side the label cache
        // answered names the cache's own series and
        // members, as the in-process route reads them.
        let known_nodes: usize = match &naming {
            // Issue #989 step 1: a level range node
            // above 256 names its IDs once and writes
            // its members as literal arrays, one syntax
            // node each whatever the count.
            Naming::Listed(_) if kind == super::render::names::FormKind::ListedOnce => 0,
            Naming::Listed(pairs) => pairs
                .iter()
                .map(|(_, l)| 5 + super::render::grouped::member_labels(l).count())
                .sum(),
            Naming::Lookup(_) => 0,
        };
        // Issue #983: above 256 series a level node's members name the
        // statement's ID array, and only the labels its grouping reads;
        // none with no grouping. P3b: the labels each member carries by the
        // one rule the table rows follow; step 7: the one writer of a
        // listed side's list and members.
        let known = match &naming {
            Naming::Listed(pairs) => Some(super::render::grouped::listed_side(
                kind,
                minted_pairs(pairs),
                range.and_then(|shape| shape.grouping.as_ref()),
                true,
            )),
            Naming::Lookup(_) => None,
        };
        let form = super::render::names::SideForm::new(kind, known);
        let window = (window.start_ms, window.end_ms);
        let place = RoutedPlace::of(sel.id, route, window, shards, whole, scope);
        let ids_sql = self.id_statement(cq, sel, place.window);
        let fallback = self.record_routed(
            cq,
            sel,
            place,
            // The node's own ID statement, when the list came with none.
            rollup_series(naming, || ids_sql.clone()),
            scope,
        );
        if let Some(e) = explain.as_mut() {
            push_rollup_route(e, sel, route, plan_params);
        }
        // The node reads where its fallback does.
        let at = &fallback.place;
        let level = LevelSide {
            table: at.route.table.clone(),
            res_ms: at.route.res_ms,
            window: at.window,
            shards: at.shards,
        };
        PushSide {
            selector: sel.id,
            ids_sql,
            form,
            known_nodes,
            series: count,
            window: at.window,
            fallback: Fallback::Routed(fallback),
            level: Some(level),
        }
    }

    /// Issue #904 part 6 and P4a2: a name-less shape B node's members over
    /// the label index: its ID statement, statement R (capped) and the cap,
    /// and its `series_resolution` stage; one construction for both grids.
    fn mem_of_index(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        by_index: ByIndex,
        explain: Option<&mut PlanExplain>,
    ) -> IndexMembers {
        let ByIndex {
            ids_sql,
            cap,
            window: (start_ms, end_ms),
        } = by_index;
        if let Some(plan_explain) = explain {
            plan_explain.push(
                "series_resolution",
                format!(
                    "label index: read in the pushed statement (name-less selector, cap {cap})"
                ),
                None,
            );
        }
        let r_sql = super::render::series::nameless_resolution_query(
            cq.tenant(),
            self.series_tables(),
            &sel.matchers,
            DataWindow { start_ms, end_ms },
            cap,
        );
        IndexMembers {
            ids_sql,
            r_sql,
            cap,
        }
    }

    /// P4a2 and issue #989 step P9: a grouped instant's members over a
    /// concrete name's lookup `ids`: statement R scoped by the name.
    fn mem_of_lookup(&self, cq: &CompiledQuery<'_>, ids: String, name: &str) -> MemMembers {
        let r_sql = super::render::series::one_name_labels(
            cq.tenant(),
            &self.config.labels_table,
            name,
            &ids,
        );
        MemMembers {
            ids_sql: ids,
            r_sql,
            cap: None,
        }
    }

    /// Issue #85 (M6-08c): the fan-out's ONE flat `fingerprint IN (…)`
    /// fetch over every resolved series ID, and its histogram twin, from
    /// a name-less selector's non-empty cache groups. Records the explain
    /// stages and returns the read only when `explain` is given — a
    /// pushed node's F6 fallback is written without it.
    fn multi_fetch_plan(
        &self,
        cq: &CompiledQuery<'_>,
        fan_out: FanOut,
        mut explain: Option<&mut PlanExplain>,
    ) -> (SelectorFetchPlan, Option<Pred>) {
        let FanOut {
            groups,
            fps,
            window: (lower_excl, upper_incl),
        } = fan_out;
        // Read by the predicate below alone.
        let names: Option<Vec<String>> = explain
            .is_some()
            .then(|| groups.iter().map(|g| g.metric_name.clone()).collect());
        // Name and labels per resolved series ID (issue #623). The fetch
        // reads exactly these IDs, so every row it returns has an entry.
        let mut labels_by: HashMap<Fingerprint, (String, LabelSet)> = HashMap::new();
        for g in groups {
            for (fp, labels) in g.series {
                labels_by.insert(fp, (g.metric_name.clone(), labels));
            }
        }

        // #835 addendum: one paired statement, today's two past the text
        // limit.
        let sql = multi_statements(
            cq,
            &self.config.samples_table,
            &self.config.hist_samples_table,
            &fps,
            lower_excl,
            upper_incl,
            self.limits().text_cap(),
        );
        if let Some(e) = explain.as_mut() {
            push_multi_stages(e, &sql);
        }
        // Issue #548: the fan-out's own predicate, built only under the
        // explain header.
        let read = names.map(|names| {
            compile::selector_pred(
                Some(&sample::names_predicate(&names)),
                &sample::window_predicate(lower_excl, upper_incl),
                &sample::fingerprints_predicate(fps.literals()),
            )
        });
        (
            SelectorFetchPlan::Multi {
                sql,
                labels_by,
                window: (lower_excl, upper_incl),
            },
            read,
        )
    }

    /// Issue #904 part 5: a [`sample::labelled_paired_fetch`]
    /// statement read row by row: its sample rows, each charged to
    /// `budget` once, and its label rows, never charged, in arrival order.
    async fn read_labelled(
        &self,
        sql: Statement,
        budget: &SampleBudget,
        nameless: bool,
    ) -> Result<Labelled, ReadError> {
        let mut got = Labelled {
            paired: Vec::new(),
            labels: Vec::new(),
            ids_seen: None,
        };
        let (sql, mut meter) = self.charged(sql, budget)?;
        self.fetch_each_charged::<LabelledPairedRow, _>(
            sql,
            &mut meter,
            clickhouse::query::NoTables,
            |row, class| {
                match class {
                    // Neither charged nor kept: the count of series IDs.
                    LabelledClass::IdCount(t) => {
                        got.ids_seen = Some(u64::try_from(t).unwrap_or(0));
                    }
                    LabelledClass::Label => {
                        let text = row.h.into_iter().next().map(|x| x.labels).ok_or_else(|| {
                            ReadError::NamelessSelectorUnresolvable {
                                reason: "issue #904 part 5: a label row without its text".into(),
                            }
                        })?;
                        // Parsed as it arrives, overlapping the decode of the
                        // rows still to come (addendum 1).
                        let (name, labels) = if nameless {
                            nameless_label_row(&text)?
                        } else {
                            (
                                String::new(),
                                crate::canonical_labels::parse_canonical_label_set(&text),
                            )
                        };
                        got.labels.push((row.fingerprint, name, labels));
                    }
                    LabelledClass::Sample => got.paired.push(PairedSampleRow {
                        arm: row.arm,
                        fingerprint: row.fingerprint,
                        t: row.t,
                        v: row.v,
                        h: row.h.into_iter().map(|x| x.hist).collect(),
                    }),
                    other => {
                        return Err(ReadError::NamelessSelectorUnresolvable {
                            reason: format!("issue #989 step 5.1: a labelled read's row {other:?}"),
                        });
                    }
                }
                Ok(())
            },
        )
        .await?;
        Ok(got)
    }

    /// Issue #904 part 4: a request's listed reads as one statement
    /// ([`merged_listed_read`]). One entry per plan: `None` for a read sent
    /// as today, else the read's paired rows, in the statement's order —
    /// `Some` and empty for a read that returned none, so it is not sent
    /// again. Every row is charged to `budget`, a row two reads hold twice.
    async fn read_listed_together(
        &self,
        together: Option<(Vec<SelectorId>, Statement)>,
        plans: &[SelectorFetchPlan],
        budget: &SampleBudget,
        explain: Option<&mut PlanExplain>,
    ) -> Result<Vec<Option<Vec<PairedSampleRow>>>, ReadError> {
        let mut out: Vec<Option<Vec<PairedSampleRow>>> = (0..plans.len()).map(|_| None).collect();
        let Some((selectors, sql)) = together else {
            return Ok(out);
        };
        for &selector in &selectors {
            out[selector] = Some(Vec::new());
        }
        if let Some(plan_explain) = explain {
            plan_explain.push(
                "combined_read",
                sql.sql().to_string(),
                Some(format!(
                    "issue #904 part 4: {} listed reads in one statement",
                    selectors.len()
                )),
            );
        }
        // Issue #989 step 5.1: each delivered copy is charged, by the one
        // charger made before the drain; step 6.3a: the statement's own
        // rule.
        let (sql, mut meter) = self.charged(sql, budget)?;
        let copies = meter.copy_charger()?;
        let unnamed = || ReadError::NamelessSelectorUnresolvable {
            reason: "issue #904 part 4: a merged row names no read".into(),
        };
        // Bit `read_index` of a series' entry for each read that lists it, and
        // each read's window.
        let mut held: HashMap<Fingerprint, u64> = HashMap::new();
        let mut windows: Vec<(i64, i64)> = Vec::with_capacity(selectors.len());
        for (read_index, &selector) in selectors.iter().enumerate() {
            let (fps, window): (Vec<Fingerprint>, (i64, i64)) = match &plans[selector] {
                SelectorFetchPlan::Chunks {
                    labels_by_fp,
                    window,
                    ..
                } => (labels_by_fp.keys().copied().collect(), *window),
                SelectorFetchPlan::Multi {
                    labels_by, window, ..
                } => (labels_by.keys().copied().collect(), *window),
                _ => return Err(unnamed()),
            };
            for fp in fps {
                *held.entry(fp).or_default() |= 1u64 << read_index;
            }
            windows.push(window);
        }
        // A series' rows arrive together in each branch, so its entry is
        // looked up once per series.
        let mut last_fp: Option<(Fingerprint, u64)> = None;
        // Each row goes, as it is decoded, to every read that holds its
        // series and whose window holds its time, copied for all but the
        // last and charged once per copy.
        self.fetch_each_charged::<PairedSampleRow, _>(
            sql,
            &mut meter,
            clickhouse::query::NoTables,
            |paired, ()| {
                let bits = match last_fp {
                    Some((fp, bits)) if fp == paired.fingerprint => bits,
                    _ => {
                        let bits = *held.get(&paired.fingerprint).ok_or_else(unnamed)?;
                        last_fp = Some((paired.fingerprint, bits));
                        bits
                    }
                };
                let mut mask = 0u64;
                let mut rest = bits;
                while rest != 0 {
                    let read_index = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    let (lo, hi) = windows[read_index];
                    if paired.t > lo && paired.t <= hi {
                        mask |= 1u64 << read_index;
                    }
                }
                if mask == 0 {
                    return Err(unnamed());
                }
                let mut push = |read_index: usize, row: PairedSampleRow| -> Result<(), ReadError> {
                    let read = selectors
                        .get(read_index)
                        .and_then(|&selector| out[selector].as_mut())
                        .ok_or_else(unnamed)?;
                    copies.charge()?;
                    read.push(row);
                    Ok(())
                };
                let last = 63 - mask.leading_zeros() as usize;
                let mut rest = mask & !(1u64 << last);
                while rest != 0 {
                    let k = rest.trailing_zeros() as usize;
                    rest &= rest - 1;
                    push(k, paired.clone())?;
                }
                push(last, paired)
            },
        )
        .await?;
        Ok(out)
    }

    /// Executes one selector's already-built [`SelectorFetchPlan`]: the
    /// cache-hit path fetches every chunk's pre-built SQL concurrently;
    /// the `SqlFallback` path issues the single nested-subquery sample
    /// fetch, then hydrates labels for just the fingerprints that returned
    /// samples; the `Multi` path (issue #85) issues its single flat
    /// IN-set fetch and groups rows per series ID.
    ///
    /// Issue #138: `budget` is the query-wide [`SampleBudget`] — exactly
    /// the SIX sample dispatches below (Chunks/Fallback/Multi × float +
    /// histogram) charge it; the info-cardinality probe and the fallback
    /// label hydration do not (charging them would spuriously reject
    /// legitimate queries whose sample volume is under budget).
    async fn execute_fetch_plan(
        &self,
        sel: &SelectorSpec,
        fetch_plan: SelectorFetchPlan,
        read: Option<Vec<PairedSampleRow>>,
        budget: &SampleBudget,
        scope: &HistScope,
    ) -> Result<FetchedWithTrace, ReadError> {
        // Issue #135 TEST SEAM: when a probe is installed, park here until
        // released — proving (via `FetchProbe::max_in_flight`) that
        // `query_inner`'s `join_all` (:524-529) truly dispatches every
        // selector's fetch concurrently rather than sequentially. `None`
        // in production: a single `Option` branch, no atomics, no clock.
        let _probe_guard = match &self.fetch_probe {
            Some(p) => Some(p.enter().await),
            None => None,
        };
        // Issue #989 step 6.3a: each statement carries its own charge rule
        // and shape; its meter is built from it.
        let series = match fetch_plan {
            SelectorFetchPlan::Empty => Ok(Vec::new()),
            SelectorFetchPlan::Rollup(plan) => {
                return self.fetch_rollup(sel, *plan, budget, scope).await;
            }
            SelectorFetchPlan::Chunks {
                sqls, labels_by_fp, ..
            } => {
                if sqls.is_empty() {
                    return Ok((Vec::new(), None));
                }
                let metric_name = concrete_name(sel)?;
                // #835 addendum: each statement holds both parts; past the
                // text limit the chunks run concurrently, merged in
                // dispatch order, which is fingerprint order. Issue #904
                // part 4: or the request's merged statement read them.
                let read_was_merged = read.is_some();
                let paired = match read {
                    Some(rows) => rows,
                    None => {
                        fetch_all_concurrently(sqls, |stmt| async move {
                            let (stmt, mut meter) = self.charged(stmt, budget)?;
                            self.fetch_charged::<PairedSampleRow>(stmt, &mut meter)
                                .await
                        })
                        .await?
                    }
                };
                if let Some(p) = &self.split_probe {
                    p(sel.id, &paired)
                }
                if read_was_merged {
                    let name = metric_name.to_string();
                    // Issue #904 part 4: each merged read groups on its own
                    // blocking thread, all at once, behind the process eval
                    // gate.
                    match self
                        .eval_gate
                        .run_blocking(move || {
                            let (rows, hist_rows) = split_paired(paired);
                            group_merged_rows(rows, hist_rows, &labels_by_fp, &name)
                        })
                        .await
                    {
                        Ok(series) => series,
                        Err(join) => std::panic::resume_unwind(join.into_panic()),
                    }
                } else {
                    let (rows, hist_rows) = split_paired(paired);
                    group_merged_rows(rows, hist_rows, &labels_by_fp, metric_name)
                }
            }
            SelectorFetchPlan::Fallback { sql, info } => {
                // Issue #904 part 5: the samples and the series' labels in
                // one statement, under `series_read_settings` (issue #136).
                let got = self.read_labelled(sql, budget, false).await?;
                // Issue #82: the cap is judged on the series IDs the
                // statement counted (addendum 2, note 5); over it no sample
                // was read.
                if info {
                    let ids =
                        got.ids_seen
                            .ok_or_else(|| ReadError::NamelessSelectorUnresolvable {
                                reason: "issue #904 part 5: the info() count row is missing".into(),
                            })?;
                    if let Some(reason) = self.limits().info_bound(ids) {
                        return Err(ReadError::QueryTooBroad(reason));
                    }
                }
                let (rows, hist_rows) = split_paired(got.paired);
                if rows.is_empty() && hist_rows.is_empty() {
                    return Ok((Vec::new(), None));
                }
                let labels_by_fp: HashMap<Fingerprint, LabelSet> = got
                    .labels
                    .into_iter()
                    .map(|(fp, _, labels)| (fp, labels))
                    .collect();
                group_merged_rows(rows, hist_rows, &labels_by_fp, concrete_name(sel)?)
            }
            SelectorFetchPlan::Nameless { sql, cap, info } => {
                // Issue #904 part 5: the samples and the series' names and
                // labels in one statement; statement R's checks on its
                // label rows.
                let got = self.read_labelled(sql, budget, true).await?;
                within_cardinality(got.labels.len() as u64, cap)?;
                if info && let Some(reason) = self.limits().info_bound(got.labels.len() as u64) {
                    return Err(ReadError::QueryTooBroad(reason));
                }
                nameless_series(got)
            }
            SelectorFetchPlan::Multi { sql, labels_by, .. } => {
                // Issue #904 part 4: a merged read groups on its own blocking
                // thread, all at once, behind the process eval gate.
                if let (MultiSql::One(_), Some(paired)) = (&sql, read) {
                    return match self
                        .eval_gate
                        .run_blocking(move || {
                            let (rows, hist_rows) = split_paired_multi(paired);
                            let mut series = group_merged_multi_rows(rows, hist_rows, &labels_by)?;
                            sort_fan_out(&mut series);
                            Ok(series)
                        })
                        .await
                    {
                        Ok(series) => series.map(|s| (s, None)),
                        Err(join) => std::panic::resume_unwind(join.into_panic()),
                    };
                }
                let (rows, hist_rows): (Vec<MultiSampleRow>, Vec<MultiHistSampleRow>) = match sql {
                    // #835 addendum: both parts in one statement.
                    MultiSql::One(sql) => {
                        let (sql, mut meter) = self.charged(sql, budget)?;
                        let paired: Vec<PairedSampleRow> =
                            self.fetch_charged(sql, &mut meter).await?;
                        split_paired_multi(paired)
                    }
                    // Past the text limit: today's two, concurrently.
                    MultiSql::Two { sql, hist_sql } => {
                        let (sql, mut floats) = self.charged(sql, budget)?;
                        let (hist_sql, mut hists) = self.charged(hist_sql, budget)?;
                        fetch_dual_concurrently(
                            self.fetch_charged(sql, &mut floats),
                            self.fetch_charged(hist_sql, &mut hists),
                        )
                        .await?
                    }
                };
                let mut series = group_merged_multi_rows(rows, hist_rows, &labels_by)?;
                sort_fan_out(&mut series);
                Ok(series)
            }
        };
        series.map(|s| (s, None))
    }

    /// P4b: the one fit order every pushed node is staged by, and the one
    /// record of a staging decline: the split rule (P4c), the empty list on
    /// a level side of a range grid (P3-cut), then the node with the other
    /// routed selectors' histogram conditions, without them, and the form's
    /// own last one (P3b's tables; a raw range's lookup form; the one form
    /// of a node that reads statement R), each under its own limit; none
    /// fits: the form's own record. Issue #989 step 9b-1: every staged node,
    /// each rendering tested once; a decline written from its record. `None`
    /// is a listed node with no series: no statement, an empty answer.
    fn fit_node<F: StagedForm>(
        &self,
        form: &mut F,
        explain: Option<&mut PlanExplain>,
    ) -> Result<Option<Fitted>, F::Refusal> {
        let decline = |why: F::Refusal| {
            if let Some(e) = explain {
                let d = why.record();
                e.push(d.stage, d.reason.to_string(), Some(d.note.to_string()));
            }
            Err(why)
        };
        let inputs = form.fit();
        if let Some(why) = inputs.split {
            return decline(why);
        }
        if inputs.listed == Some(0) {
            return match inputs.on_empty {
                OnEmpty::NoStatement => Ok(None),
                OnEmpty::Decline(why) => decline(why),
            };
        }
        let limits = self.limits();
        let fits = |s: &Statement| limits.fits_text(s.sql());
        // Tries 1 and 2, each rendering tested once; one that does not fit
        // is dropped before the next is tested, as before.
        let first = if !inputs.first_forms || limits.cannot_fit(inputs.lower) {
            None
        } else {
            let with = form.render(inputs.conditions.with.as_deref());
            if fits(&with) {
                Some(with)
            } else if inputs.conditions.droppable {
                let without = form.render(inputs.conditions.without.as_deref());
                drop(with);
                fits(&without).then_some(without)
            } else {
                None
            }
        };
        if let Some(stmt) = first {
            return Ok(Some((stmt, None)));
        }
        match form.last() {
            Ok(fitted) => Ok(Some(fitted)),
            Err(why) => decline(why),
        }
    }

    /// Issue #810 (D11): a routed selector's one statement, and its
    /// `rollup_route` explain stage.
    #[allow(clippy::too_many_arguments)]
    fn rollup_fetch_plan(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        place: RoutedPlace,
        series: RollupSeries,
        params: &pulsus_promql::PlanParams,
        explain: Option<&mut PlanExplain>,
        scope: &HistScope,
    ) -> SelectorFetchPlan {
        let form = self.choose_routed(cq, sel, &place, series, scope);
        if let Some(e) = explain {
            push_rollup_route(e, sel, &place.route, params);
        }
        self.routed_plan(cq, sel, place, form.others, form.series.named(), scope)
    }

    /// Issue #989 step 9b-2: the one choice of a routed read's form, for a
    /// read sent now and for one recorded: each form's text is counted
    /// against the cap, none is built. With it, the pairs that form keeps.
    fn choose_routed(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        place: &RoutedPlace,
        series: RollupSeries,
        scope: &HistScope,
    ) -> ChosenRead {
        let RollupSeries { pairs, ids } = series;
        let form = self.gated_read(sel, place, scope).choose(
            cq.tenant(),
            pairs.as_deref().map(named_list),
            super::render::names::Named::by_lookup(ids),
            self.limits().text_cap(),
        );
        ChosenRead {
            series: ChosenSeries::of(form.named, pairs),
            others: form.others,
            first_form: form.first_form,
        }
    }

    /// Issue #989 step 9b-2: a routed read's one plan, its statement written
    /// in the form chosen: `series` as it names them, and whether it counts
    /// the `others`' histograms.
    fn routed_plan(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        place: RoutedPlace,
        others: bool,
        (named, pairs): (
            super::render::names::Named,
            Option<Vec<(Fingerprint, LabelSet)>>,
        ),
        scope: &HistScope,
    ) -> SelectorFetchPlan {
        let sql = render::routed_as(cq, &self.gated_read(sel, &place, scope), others, &named);
        SelectorFetchPlan::Rollup(Box::new(RollupFetch::of(place, (named, pairs), sql)))
    }

    /// Issue #989 step 9b-2: what a routed statement reads, the one
    /// preparation its form is chosen from and its text written from. The
    /// statement counts its own series as it names them, and the other
    /// routed selectors the label cache lists (addendum r6).
    fn gated_read<'a>(
        &'a self,
        sel: &'a SelectorSpec,
        place: &'a RoutedPlace,
        scope: &'a HistScope,
    ) -> render::routed::GatedRead<'a> {
        render::routed::GatedRead {
            tables: self.routed_tables(&place.route.table),
            name: read_name(sel),
            window: render::routed::RoutedWindow {
                level: place.window,
                raw: place.raw_window,
            },
            others: scope.beside(sel.id),
        }
    }

    /// Issue #989 step 9b-2: a concrete selector's ID statement over its
    /// fetch window `(lo, hi]`: the one a pushed side names its series by, and
    /// the one its own read, sent now or recorded, does.
    fn id_statement(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        (start_ms, end_ms): (i64, i64),
    ) -> String {
        super::render::series::historical_series_subquery(
            cq.tenant(),
            &self.config.series_table,
            &self.config.labels_table,
            read_name(sel),
            DataWindow { start_ms, end_ms },
            &sel.matchers,
        )
    }

    /// Issue #989 step 9b-2: where a routed selector with no level side of
    /// its own is read, sent now or recorded, and its series, its ID
    /// statement over that place's window.
    #[allow(clippy::too_many_arguments)]
    fn routed_inputs(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        route: &super::rollup::Route,
        window: (i64, i64),
        shards: u32,
        series: super::series::SelectorSeries<'_>,
        scope: &HistScope,
    ) -> (RoutedPlace, RollupSeries) {
        let whole = series.naming_whole();
        let place = RoutedPlace::of(sel.id, route, window, shards, whole, scope);
        let series = rollup_series(series.into_naming(), || {
            self.id_statement(cq, sel, place.window)
        });
        (place, series)
    }

    /// Issue #989 step 9b-2: a pushed node's routed read, recorded where the
    /// node is staged, in the form [`Self::choose_routed`] gives it. It holds
    /// the pairs only when that form names the list;
    /// [`Self::fallback_plan`] writes it.
    fn record_routed(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        place: RoutedPlace,
        series: RollupSeries,
        scope: &HistScope,
    ) -> Box<RoutedRead> {
        let form = self.choose_routed(cq, sel, &place, series, scope);
        Box::new(RoutedRead {
            place,
            naming: form.series.naming(),
            others: form.others,
            first_form: form.first_form,
        })
    }

    /// Issue #810 (D11): the tables a routed statement over `level` reads.
    fn routed_tables<'a>(&'a self, level: &'a str) -> super::render::routed::RoutedTables<'a> {
        super::render::routed::RoutedTables {
            level,
            samples: &self.config.samples_table,
            hist: &self.config.hist_samples_table,
            labels: &self.config.labels_table,
            shard: render::routed::shard_expr(self.config.distributed),
        }
    }

    /// Addendum r6: a selector's raw re-read statement, in the form `again`
    /// recorded; the raw form reads no level. Issue #989 step 6.4a: built
    /// once to check before any re-read is sent, and again where it is.
    fn render_again(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        again: &Again,
    ) -> Result<Statement, ReadError> {
        Ok(render::routed_again(
            cq,
            &self.routed_tables(""),
            concrete_name(sel)?,
            again.raw_window,
            &again.named,
        ))
    }

    /// Addendum r6: a selector read again raw, its floats and native
    /// histograms over its window in the routing-off plan, in one statement
    /// that names its series as `again` says.
    async fn fetch_raw_again(
        &self,
        cq: &CompiledQuery<'_>,
        sel: &SelectorSpec,
        again: Again,
        budget: &SampleBudget,
    ) -> Result<FetchedWithTrace, ReadError> {
        use super::rollup::RoutedRow;
        let metric_name = concrete_name(sel)?;
        let stmt = self.render_again(cq, sel, &again)?;
        // The trace keeps the text; the send takes the one copy the base
        // made to send.
        let (sent, mut meter) = self.charged(stmt.clone(), budget)?;
        let rows: Vec<RoutedRow> = self.fetch_charged(sent, &mut meter).await?;
        let sql = stmt.into_sql();
        let labels = routed_labels(&rows, again.named.as_ref().labels_from(), again.labels);
        let series = raw_routed_series(&rows, &labels, metric_name)?;
        let (rlo, rhi) = again.raw_window;
        let trace = RollupTrace {
            stages: vec![(
                sql,
                format!("native histograms: read again raw ({rlo}, {rhi}]"),
            )],
            served_from_level: false,
            again: None,
            built: None,
        };
        Ok((series, Some(trace)))
    }

    /// Issue #810 (D11): a routed selector's one statement, sent: its level
    /// rows as pseudo-samples, or (`hist_n > 0`, D9) its raw floats and
    /// native histograms, and its series' labels from the cache's list or
    /// the statement's labels arm.
    async fn fetch_rollup(
        &self,
        sel: &SelectorSpec,
        plan: RollupFetch,
        budget: &SampleBudget,
        scope: &HistScope,
    ) -> Result<FetchedWithTrace, ReadError> {
        use super::rollup::{RoutedRow, Tagged, assemble};
        let metric_name = concrete_name(sel)?;
        // Issue #989 step 9a: whether its level answer is read again raw is
        // its recorded continuation; its rows say whether it was a level
        // answer.
        let reread = plan.sql.then().has(Continuation::Reread);
        // The trace keeps the text; the send takes the one copy the base
        // made to send.
        let (sent, mut meter) = self.charged(plan.sql.clone(), budget)?;
        let rows: Vec<RoutedRow> = self.fetch_charged(sent, &mut meter).await?;
        let hist_n = rows
            .iter()
            .find(|r| super::rollup::routed_is_hist_n(r))
            .map_or(0, |r| r.t);
        if hist_n > 0 {
            scope.saw_histograms();
            let (rlo, rhi) = plan.raw_window;
            let labels = routed_labels(
                &rows,
                plan.named.as_ref().labels_from(),
                plan.pairs
                    .map(|p| p.into_iter().collect())
                    .unwrap_or_default(),
            );
            let series = raw_routed_series(&rows, &labels, metric_name)?;
            let trace = RollupTrace {
                stages: vec![(
                    plan.sql.into_sql(),
                    format!("native histograms: read raw ({rlo}, {rhi}]"),
                )],
                served_from_level: false,
                again: None,
                built: None,
            };
            return Ok((series, Some(trace)));
        }
        let labels_by_fp = routed_labels(
            &rows,
            plan.named.as_ref().labels_from(),
            plan.pairs
                .map(|p| p.into_iter().collect())
                .unwrap_or_default(),
        );
        let use_ = plan.route.use_;
        let res_ms = plan.route.res_ms;
        let mut points = Vec::new();
        let mut seq: Vec<Tagged> = Vec::new();
        let mut at: Option<Fingerprint> = None;
        let flush = |fp: Fingerprint, seq: &mut Vec<Tagged>, points: &mut Vec<SampleRow>| {
            let (pts, _) = assemble(use_, res_ms, seq, &Vec::new());
            points.extend(pts.into_iter().map(|s| SampleRow {
                fingerprint: fp,
                unix_milli: s.t_ms,
                value: s.v,
            }));
            seq.clear();
        };
        for row in rows
            .iter()
            .filter(|row| super::rollup::routed_is_level(row))
        {
            if at.is_some_and(|fp| fp != row.fingerprint) {
                flush(at.expect("a series"), &mut seq, &mut points);
            }
            at = Some(row.fingerprint);
            seq.push(Tagged::Level {
                res_ms,
                row: super::rollup::LevelRow {
                    fingerprint: row.fingerprint,
                    t_end: row.t,
                    t_last: row.t_last,
                    last: row.last,
                    min: row.min,
                    max: row.max,
                    sum: row.sum,
                    count: row.count,
                    inc: row.inc,
                    flags: row.flags,
                },
            });
        }
        if let Some(fp) = at {
            flush(fp, &mut seq, &mut points);
        }
        let series = group_merged_rows(points, Vec::new(), &labels_by_fp, metric_name)?;
        // Addendum r6: read again in the form this read took.
        let again = Again {
            labels: labels_by_fp,
            named: plan.named,
            raw_window: plan.raw_window,
        };
        let (lo, hi) = plan.window;
        // Issue #836: the newest bucket every shard has built.
        let runs: Vec<(u32, i64)> = rows
            .iter()
            .filter(|r| super::rollup::routed_is_run(r))
            .map(|r| (r.shard, r.t))
            .collect();
        let built = super::rollup::built_point(&runs, plan.shards, lo);
        let trace = RollupTrace {
            stages: vec![(
                plan.sql.into_sql(),
                super::rollup::served_note(&plan.route, (lo, hi), built),
            )],
            // D6: a selector read at a level marks the answer `rollup`.
            served_from_level: true,
            again: reread.then(|| Box::new(again)),
            built: Some(built),
        };
        Ok((series, Some(trace)))
    }

    /// Issue #989 step 9b-4: the one dispatch of staged nodes, stage P's and
    /// P9's raw ones, together and in their order, each with the explicit
    /// match of its candidate, found by its place among `candidates`, those
    /// it was staged from. Step 9b-5: the nodes are the compiled query's,
    /// the only [`StagedNodes`] there is, taken when this is called, so the
    /// query holds none of what is sent and is free to be read meanwhile.
    fn run_pushes<'e, 'c, C: Iterator<Item = &'c super::grouped::PushShape> + Clone>(
        &'e self,
        nodes: &mut StagedNodes,
        candidates: C,
        budget: &'e SampleBudget,
    ) -> impl Future<Output = Vec<Result<Sent<'c>, ReadError>>> + use<'e, 'c, C> {
        join_all(nodes.take().into_iter().map(|node| {
            let candidate = super::shape::node_at(candidates.clone(), node.self_pos)
                .expect("a staged node's candidate");
            self.run_push(node, MatchJoin::of(candidate), budget)
        }))
    }

    /// Issues #549 and #579: runs one pushed node's statement; `join` is the
    /// node's explicit match, which goes with a range node's rows.
    async fn run_push<'c>(
        &self,
        node: StagedNode,
        join: Option<MatchJoin<'c>>,
        budget: &SampleBudget,
    ) -> Result<Sent<'c>, ReadError> {
        let StagedNode {
            self_pos,
            sql,
            kind,
        } = node;
        let (then, sql) = sql.into_parts();
        match (kind, sql) {
            (
                StagedKind::Instant {
                    push,
                    level: Some(level),
                },
                Some(sql),
            ) => {
                let (runs, hist_n, carrier) = self.fetch_level_runs(&push, sql, budget).await?;
                let LevelPart {
                    selector,
                    fallback,
                    lo,
                    stage,
                } = *level;
                let seen = hist_n > 0;
                let built = super::grouped::observed(carrier, lo);
                // As the routed read's stage: what the level served.
                let served = |stage| {
                    let place = &fallback.place;
                    (
                        stage,
                        super::rollup::served_note(&place.route, place.window, built),
                    )
                };
                let level = AtLevel {
                    built: Some(built),
                    note: stage.map(served),
                };
                let side = Some((selector, Fallback::Routed(fallback)));
                Ok(Sent::Reply(NodeReply::of_instant(
                    self_pos, then, push, runs, seen, side, level,
                )))
            }
            (StagedKind::Instant { push, .. }, sql) => {
                let runs = self.fetch_grouped_runs(&push, sql, budget).await?;
                Ok(Sent::Reply(NodeReply::instant(self_pos, then, push, runs)))
            }
            (StagedKind::Mem { shape, cap, window }, sql) => {
                let sql = sql.expect("a node that reads statement R has a statement");
                // Issue #904 part 6: each row charged as it arrives; the
                // cap and the route judged after the stream.
                let (sql, mut meter) = self.charged(sql, budget)?;
                let mut read = MemRunsRead::default();
                self.fetch_each_charged::<LabelledPairedRow, _>(
                    sql,
                    &mut meter,
                    clickhouse::query::NoTables,
                    |row, class| read.row(row, class),
                )
                .await?;
                mem_result(self_pos, &shape, read.finish(cap)?, window, then)
            }
            (
                StagedKind::Range {
                    push,
                    fallbacks,
                    drop_name,
                    again,
                    level_lo,
                },
                sql,
            ) => {
                // Issue #904 part 3: the node's one statement, which nests
                // the series tables, so it carries `series_read_settings`.
                // Issue #989 step 1: every form's rows are read compactly
                // as they arrive, each key interned or taken from its key
                // row, never held per row. Step 5.1: the statement's rule
                // says which rows it is.
                let (rows, built) = match sql {
                    // Issue #989 step 6.3a: the statement's own rule says
                    // which rows it is. P3b: a table node's tables are built
                    // here, from its fallbacks' pairs, and its read boxed, so
                    // every other node's read is today's.
                    Some(sql) => {
                        let rows = if sql.table_sides().next().is_some() {
                            let tables = node_tables(&sql, &push, &fallbacks);
                            Box::pin(self.range_rows(sql, budget, tables)).await?
                        } else {
                            self.range_rows(sql, budget, clickhouse::query::NoTables)
                                .await?
                        };
                        // P3-cut: the point the statement's scan observed.
                        let built = level_lo.map(|lo| super::grouped::observed(rows.built(), lo));
                        (rows, built)
                    }
                    None => (super::grouped::RangeRows::default(), None),
                };
                // The sentinel's least step is the one observation: its
                // presence is the match, its value the verdict's step.
                let bad = join.and_then(|join| Some((rows.first_bad()?, join)));
                let level = AtLevel { built, note: None };
                Ok(Sent::Reply(NodeReply {
                    seen: rows.hist_n() > 0.0,
                    fired: Fired::of(then, rows.histograms() > 0.0, bad, fallbacks, again, level),
                    node: NodeRows {
                        self_pos,
                        rows: Rows::Range {
                            push,
                            rows,
                            drop_name,
                        },
                    },
                }))
            }
        }
    }

    /// Issue #989 steps 7, P9 and 9b-2: a node, range or level instant,
    /// declined by its rows (`reason`): its sides' fallbacks written
    /// over `plan`, then its decline stage and their stages. The one writer
    /// of that effect; the first round's matching verdicts are judged
    /// before it, apart.
    fn decline_node(
        &self,
        cq: &CompiledQuery<'_>,
        plan: &pulsus_promql::QueryPlan,
        fallbacks: Vec<(SelectorId, Fallback)>,
        scope: &HistScope,
        reason: Reason<'_>,
        explain: Option<&mut PlanExplain>,
    ) -> Vec<(SelectorId, SelectorFetchPlan)> {
        let written: Vec<_> = self.write_fallbacks(cq, plan, fallbacks, scope).collect();
        if let Some(plan_explain) = explain {
            reason.stage(plan_explain);
            for (_, fallback) in &written {
                push_fallback_stages(plan_explain, fallback);
            }
        }
        written
    }

    /// P4a2: every node's reply, each follow-up's listed read sent when any
    /// is owed one; boxed, so a request with none holds nothing more. The one
    /// dispatch of follow-ups: the first round's and P9's raw pushes'.
    async fn follow_if_any<'c>(
        &self,
        cq: &CompiledQuery<'_>,
        sent: Vec<Result<Sent<'c>, ReadError>>,
        budget: &SampleBudget,
        explain: Option<&mut PlanExplain>,
    ) -> Result<Vec<Result<NodeReply<'c>, ReadError>>, ReadError> {
        let runs = if follow_ups(&sent).next().is_some() {
            Box::pin(self.follow_listed(cq, &sent, budget, explain)).await?
        } else {
            Vec::new()
        };
        Ok(follow_results(sent, runs))
    }

    /// P4a2: the listed per-series read of every node whose first
    /// statement showed one member a group, rendered from the push that
    /// statement's keys and IDs built, checked as one phase (6.4a), and
    /// sent together; a node with no member answers with no runs. One
    /// answer a follow-up, in their order.
    async fn follow_listed(
        &self,
        cq: &CompiledQuery<'_>,
        sent: &[Result<Sent<'_>, ReadError>],
        budget: &SampleBudget,
        mut explain: Option<&mut PlanExplain>,
    ) -> Result<Vec<Result<Vec<super::grouped::Run>, ReadError>>, ReadError> {
        // Step 9a: the form `mem_result` established, rendered as it is: the
        // follow-up makes no decision of its own.
        let stmts: Vec<Option<Statement>> = follow_ups(sent)
            .map(|follow_up| {
                grouped_statement(
                    cq,
                    &self.config.samples_table,
                    &self.config.hist_samples_table,
                    &follow_up.push,
                    follow_up.window.0,
                    follow_up.window.1,
                    follow_up.shape,
                )
            })
            .collect();
        self.check_phase(cq, Phase::Follow(&stmts))?;
        if let Some(plan_explain) = explain.as_mut() {
            for stmt in stmts.iter().flatten() {
                plan_explain.push(
                    INSTANT_STAGE,
                    stmt.sql().to_string(),
                    Some("sent: every group has one member".to_string()),
                );
            }
        }
        let sends = follow_ups(sent)
            .zip(stmts)
            .map(|(f, stmt)| self.fetch_grouped_runs(&f.push, stmt, budget));
        Ok(join_all(sends).await)
    }

    /// A range node's rows, read by its statement's own rule, with
    /// `tables` beside it (P3b; `NoTables` for every other node).
    async fn range_rows<C: clickhouse::query::Tables>(
        &self,
        sql: Statement,
        budget: &SampleBudget,
        tables: C,
    ) -> Result<super::grouped::RangeRows, ReadError> {
        let (sql, mut meter) = self.charged(sql, budget)?;
        let mut read = super::grouped::RangeRows::default();
        Ok(match meter.rule() {
            // Issue #904 part 6: statement R inside it; the cap
            // judged after the stream.
            ChargeRule::RangeSentinels => {
                self.fetch_each_charged::<super::grouped_rows::RangeAggRow, _>(
                    sql,
                    &mut meter,
                    tables,
                    |row, class| {
                        read.push_plain_as(row, class);
                        Ok(())
                    },
                )
                .await?;
                range_finish(meter.series_n(), meter.cap(), read)?
            }
            // Issue #989 step 1: the keyed form.
            ChargeRule::KeyedValues => {
                self.fetch_each_charged::<super::grouped_rows::KeyedAggRow, _>(
                    sql,
                    &mut meter,
                    tables,
                    |row, class| {
                        read.push_keyed_as(row, class);
                        Ok(())
                    },
                )
                .await?;
                read.seal().map_err(ReadError::Promql)?
            }
            // Each row charged, then interned.
            _ => {
                self.fetch_each_charged::<super::grouped_rows::RangeAggRow, _>(
                    sql,
                    &mut meter,
                    tables,
                    |row, class| {
                        #[cfg(test)]
                        held_rows::taken(&row.gid);
                        read.push_plain_as(row, class);
                        Ok(())
                    },
                )
                .await?;
                read
            }
        })
    }

    /// Issue #549: runs the node's one grouped statement (issue #904
    /// part 2) and returns its runs. Its rows are charged as they drain.
    /// P4b: a level node's rows: its runs (charged), `hist_n` and the built
    /// point its scan observed.
    async fn fetch_level_runs(
        &self,
        push: &super::grouped::GroupedPush,
        sql: Statement,
        budget: &SampleBudget,
    ) -> Result<(Vec<super::grouped::Run>, i64, Option<i64>), ReadError> {
        use super::charge::{LevelClass, level_class};
        use super::grouped_rows::LevelRunRow;
        let (sql, mut meter) = self.charged(sql, budget)?;
        let rows: Vec<LevelRunRow> = self.fetch_charged(sql, &mut meter).await?;
        let flagged = push.op.carries_flags();
        let (mut hist_n, mut built) = (0, None);
        let mut runs = Vec::with_capacity(rows.len());
        for row in rows {
            match level_class(&row) {
                LevelClass::Run => runs.push(super::grouped::Run {
                    gid: row.gid,
                    gi_start: row.gi_start,
                    gi_end: row.gi_end,
                    agg: row.agg,
                    flags: flagged.then_some(row.flags),
                }),
                LevelClass::Built(b) => built = Some(b),
                LevelClass::HistN(n) => hist_n = n,
                LevelClass::Unexpected => {}
            }
        }
        Ok((runs, hist_n, built))
    }

    /// An instant's runs, read raw, for its own statement and for a listed
    /// read that follows alike: with no statement, as [`grouped_statement`]
    /// gives for no member, nothing is sent and there are none.
    async fn fetch_grouped_runs(
        &self,
        push: &super::grouped::GroupedPush,
        sql: Option<Statement>,
        budget: &SampleBudget,
    ) -> Result<Vec<super::grouped::Run>, ReadError> {
        use super::grouped_rows::{GroupedCountRow, GroupedRunRow};

        let Some(sql) = sql else {
            return Ok(Vec::new());
        };
        // Issue #989 step 6.3a: the rule `render::grouped` bound.
        let (sql, mut meter) = self.charged(sql, budget)?;
        Ok(if push.op.carries_flags() {
            self.fetch_charged::<GroupedRunRow>(sql, &mut meter)
                .await?
                .into_iter()
                .map(GroupedRunRow::into_run)
                .collect()
        } else {
            self.fetch_charged::<GroupedCountRow>(sql, &mut meter)
                .await?
                .into_iter()
                .map(GroupedCountRow::into_run)
                .collect()
        })
    }

    /// Issue #989 step 6.3a: `stmt`, charged by `meter`, its rows collected.
    async fn fetch_charged<R: ChRow + Metered>(
        &self,
        stmt: Statement,
        meter: &mut Meter<'_>,
    ) -> Result<Vec<R>, ReadError> {
        let mut out = Vec::new();
        self.fetch_each_charged(stmt, meter, clickhouse::query::NoTables, |row, _| {
            out.push(row);
            Ok(())
        })
        .await?;
        Ok(out)
    }

    /// Issue #989 step 6.3a: the one charged send: `stmt`, sent with its
    /// recorded settings (step 9c) and charged by `meter`, whose rule must be
    /// the statement's; each row handed to `each` with its class as it
    /// arrives. Its text moves to the transport, which drops it when the
    /// stream opens, as the base dropped its `String`.
    fn fetch_each_charged<R: ChRow + Metered, C: clickhouse::query::Tables>(
        &self,
        stmt: Statement,
        meter: &mut Meter<'_>,
        tables: C,
        each: impl FnMut(R, R::Class) -> Result<(), ReadError>,
    ) -> impl Future<Output = Result<(), ReadError>> {
        let probe = self.statement_probe.as_deref();
        self.dispatch
            .fetch_each_charged(self.outgoing(stmt), probe, meter, tables, each)
    }

    /// Issue #989 step 6.3a: a lookup statement, sent uncharged. The queue
    /// keeps the statement; a copy of its text is sent and dropped when its
    /// stream opens, as the base's clone was. A statement with a charge rule
    /// is not a lookup, and a statement not checked when built (step 6.4a)
    /// is not sent.
    pub(super) async fn fetch_lookup<R: ChRow>(
        &self,
        stmt: &Statement,
    ) -> Result<Vec<R>, ReadError> {
        if !stmt.checked() {
            return Err(ReadError::Contract(super::render::check::UNCHECKED));
        }
        if stmt.charge().is_some() {
            return Err(ReadError::Contract(super::render::check::Breach {
                rule: super::render::check::Rule::Send,
                at: 0,
                detail: "a charged statement sent as a lookup",
            }));
        }
        self.dispatch
            .fetch_rows_with(self.outgoing(stmt.clone()))
            .await
    }

    /// Issue #989 step 9c: a read outside a compiled query: a discovery or
    /// metadata read, the name probe, the exemplars' count. Sent with the
    /// settings its writer gave it, by the sealed
    /// [`MetricsDispatch::fetch_rows_with`], and never charged to the sample
    /// budget (issue #138).
    async fn fetch_text<R: ChRow>(&self, text: BareText) -> Result<Vec<R>, ReadError> {
        self.dispatch.fetch_rows_with(self.outgoing(text)).await
    }

    /// Discovery resolution shared by [`MetricsEngine::label_names`],
    /// [`MetricsEngine::label_values`], and [`MetricsEngine::series`]
    /// (issue #32). **Always** resolves via [`super::sql::discovery_query`]
    /// — the metric_series-backed SQL path with bucket-floored bounds for
    /// the caller's *exact* window — never the label cache's in-process
    /// fast path ([`LabelledResolution`]/[`super::labels::Resolution`]).
    /// The cache's resident snapshot spans the whole `PULSUS_CACHE_WINDOW`
    /// (e.g. 24h) and does not track each series' own bucketed activity
    /// time, so reusing the cache-hit branch here would leak that wider
    /// residency window into a narrower discovery response (#30 handoff
    /// AC: "the cache's bucket-granularity superset must not leak into
    /// /series results"). `filters` empty is Prometheus's own "no
    /// `match[]`" contract (docs/api.md §3.3) — every series in the
    /// window, unfiltered; each element otherwise applies its own
    /// window-bound read (statement 2, the window exact to the hour,
    /// issue #623), concurrently (`join_all`, mirroring `query_inner`'s
    /// fetch-concurrency contract), unioned and deduplicated by
    /// `(metric_name, fingerprint)`.
    ///
    /// Issue #89: a filter carrying regex/negated `__name__` matchers
    /// instead routes through [`Self::discovery_sql_for`]'s cache-resolved
    /// read, scoped to the cache's names and IDs — still one statement per
    /// filter, still window-bound in SQL.
    async fn discovery_series(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<(String, LabelSet)>, ReadError> {
        let effective = effective_filters(filters);
        // Resolve pre-pass (synchronous, in-process cache reads only) —
        // a filter whose name matchers can be answered statically
        // contributes no query at all. A regex/negated-`__name__` filter
        // against a degraded/cold cache yields a [`DiscoveryQuery::Probe`]
        // (issue #96) rather than a named error.
        let mut fetch_sqls: Vec<BareText> = Vec::with_capacity(effective.len());
        let mut probe_specs: Vec<ProbeSpec> = Vec::new();
        for filter in &effective {
            match self.discovery_query_for(
                tenant,
                filter,
                window,
                DiscoveryProjection::SeriesLabels,
            )? {
                Some(DiscoveryQuery::Sql(sql)) => fetch_sqls.push(sql),
                Some(DiscoveryQuery::Probe {
                    name_matchers,
                    matchers,
                    reason,
                }) => probe_specs.push(ProbeSpec {
                    name_matchers,
                    matchers,
                    reason,
                }),
                None => {}
            }
        }
        let read = |sqls: Vec<BareText>| {
            join_all(
                sqls.into_iter()
                    .map(|sql| self.fetch_text::<super::rows::SeriesRow>(sql)),
            )
        };
        // Wave 1 (issue #96): run every degraded-cache name probe
        // concurrently; each non-empty probe result feeds the SAME flat
        // `metric_name IN (…)` fetch shape (with label matchers in SQL),
        // appended to the fetch set below. Scoped so no probe's pooled
        // connection lease survives into wave 2.
        // Issue #914: an engine that withholds reads the direct fetches in
        // the probes' round, so every statement built before the stop is
        // listed; an engine that sends keeps the two rounds.
        let mut direct: Vec<Result<Vec<super::rows::SeriesRow>, ReadError>> = Vec::new();
        if !probe_specs.is_empty() {
            let probe_futs = probe_specs.iter().map(|spec| {
                self.probe_distinct_names(tenant, &spec.name_matchers, window, &spec.reason)
            });
            let probe_results: Vec<Result<Vec<String>, ReadError>> = if self.dispatch.withholding()
            {
                let fetches = read(std::mem::take(&mut fetch_sqls));
                let (probes, fetched) = join(join_all(probe_futs), fetches).await;
                direct = fetched;
                probes
            } else {
                join_all(probe_futs).await
            };
            for (names, spec) in probe_results.into_iter().zip(&probe_specs) {
                let names = names?;
                if !names.is_empty() {
                    fetch_sqls.push(super::sql::discovery_fetch_by_names(
                        tenant,
                        &self.config.series_table,
                        &self.config.labels_table,
                        &names,
                        &spec.matchers,
                        window,
                    ));
                }
            }
        }
        // Wave 2: fetch every (direct + probe-derived) query concurrently.
        let results: Vec<Result<Vec<super::rows::SeriesRow>, ReadError>> = read(fetch_sqls).await;
        let mut seen: std::collections::HashSet<(String, Fingerprint)> =
            std::collections::HashSet::new();
        let mut out = Vec::new();
        for rows in direct.into_iter().chain(results) {
            for row in rows? {
                if seen.insert((row.metric_name.clone(), row.fingerprint)) {
                    out.push((
                        row.metric_name,
                        crate::canonical_labels::parse_canonical_label_set(&row.labels),
                    ));
                }
            }
        }
        Ok(out)
    }

    /// Builds one [`DiscoveryFilter`]'s `metric_series` query (issue #89's
    /// discovery/query-path selector parity), or `None` when the filter is
    /// statically empty and needs no round-trip at all. Three routes:
    ///
    /// - **concrete name** (`metric_name = Some(n)`): any non-`Eq`
    ///   `__name__` matchers are evaluated once against `n`
    ///   ([`super::labels::concrete_name_matches`], the query path's own
    ///   helper); a miss is `None`, a hit is the existing
    ///   [`super::sql::discovery_query`] — byte-unchanged.
    /// - **name-matcher-only** (`metric_name = None`, `name_matchers`
    ///   non-empty): candidate `(metric_name, fingerprint)` pairs resolve
    ///   in-process via [`super::labels::LabelCache::resolve_multi_metric`]
    ///   under the fan-out cap, then ONE
    ///   [`super::sql::discovery_fetch_multi`] fetch — the request window
    ///   re-applied there, so the cache's wider residency window cannot
    ///   leak into the response. A degraded cache is a named error, never
    ///   an unbounded scan (`MultiMetricResolution` has no SQL-fallback
    ///   variant).
    /// - **matcher-only / unfiltered** (`name_matchers` empty): the
    ///   existing unscoped [`super::sql::discovery_query`], byte-unchanged
    ///   and deliberately NOT routed through the fan-out cap —
    ///   `{job="api"}` must not fail on a deployment with many metric
    ///   names, and its SQL already prunes without a resolved name set.
    ///
    /// `projection` selects which statement the two **plain** routes render
    /// (issue #472) and is ignored by the name-matcher route, whose
    /// adjudicated fan-out shape is untouched. Under
    /// [`DiscoveryProjection::SeriesLabels`] every arm's outcome — the
    /// concrete-name arm's issue #316 error mapping included — is byte-
    /// unchanged from before #472.
    /// Issue #635: the tables a series read may name, the label index
    /// included.
    pub(super) fn series_tables(&self) -> super::render::series_where::SeriesTables<'_> {
        super::render::series_where::SeriesTables {
            series: &self.config.series_table,
            labels: &self.config.labels_table,
            label_index: Some(&self.config.label_index_table),
            label_values: Some(&self.config.label_values_table),
        }
    }

    /// Issue #635: `/labels` and `/label/{name}/values` (`name` not
    /// `__name__`) for the filters with no metric-name scope and no
    /// `__name__` matcher, answered in SQL from the label index — one
    /// `DISTINCT` statement per filter, concurrently, with every other
    /// filter on [`Self::discovery_series`]. The union is the caller's.
    ///
    /// `key` is `None` for `/labels`. Returns the names or values the SQL
    /// statements found, and the series the other filters selected.
    async fn label_discovery(
        &self,
        tenant: &Tenant,
        key: Option<&str>,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<(Vec<String>, Vec<(String, LabelSet)>), ReadError> {
        let mut sqls: Vec<BareText> = Vec::new();
        let mut rest: Vec<DiscoveryFilter> = Vec::new();
        for filter in effective_filters(filters) {
            if matches!(
                route(filter.metric_name.as_deref(), &filter.name_matchers),
                Route::Index
            ) {
                sqls.push(match key {
                    None => super::sql::discovery_label_names_query(
                        tenant,
                        self.series_tables(),
                        &filter,
                        window,
                    ),
                    Some(label) => super::sql::discovery_label_values_query(
                        tenant,
                        self.series_tables(),
                        label,
                        &filter,
                        window,
                    ),
                });
            } else {
                rest.push(filter);
            }
        }
        let indexed = async {
            match key {
                None => {
                    join_all(sqls.into_iter().map(|sql| async move {
                        self.fetch_text::<super::rows::LabelKeyRow>(sql)
                            .await
                            .map(|rows| rows.into_iter().map(|r| r.key).collect::<Vec<_>>())
                    }))
                    .await
                }
                Some(_) => {
                    join_all(sqls.into_iter().map(|sql| async move {
                        self.fetch_text::<super::rows::LabelValueRow>(sql)
                            .await
                            .map(|rows| rows.into_iter().map(|r| r.value).collect::<Vec<_>>())
                    }))
                    .await
                }
            }
        };
        let others = async {
            if rest.is_empty() {
                Ok(Vec::new())
            } else {
                self.discovery_series(tenant, &rest, window).await
            }
        };
        let (indexed, others) = join(indexed, others).await;
        let mut found = Vec::new();
        for rows in indexed {
            found.extend(rows?);
        }
        Ok((found, others?))
    }

    fn discovery_query_for(
        &self,
        tenant: &Tenant,
        filter: &DiscoveryFilter,
        window: DataWindow,
        projection: DiscoveryProjection,
    ) -> Result<Option<DiscoveryQuery>, ReadError> {
        let route = route(filter.metric_name.as_deref(), &filter.name_matchers);
        if route == Route::Cache {
            return self.discovery_multi_query(tenant, filter, window);
        }
        // Issue #635: a name-less filter with a positive label matcher
        // reads its IDs from the label index; every other filter renders
        // the lookup statement unchanged.
        let discovery_query = || {
            DiscoveryQuery::Sql(match projection {
                DiscoveryProjection::SeriesLabels => super::render::series::discovery_series_query(
                    tenant,
                    self.series_tables(),
                    filter,
                    window,
                ),
                DiscoveryProjection::MetricNamesOnly => {
                    super::sql::discovery_names_query(tenant, self.series_tables(), filter, window)
                }
            })
        };
        match route {
            // Issue #316: the query path's name test and refusal.
            Route::Concrete(name) => {
                Ok(name_accepts(name, &filter.name_matchers)?.then(discovery_query))
            }
            Route::Index | Route::Cache => Ok(Some(discovery_query())),
        }
    }

    /// The name-matcher discovery route (issue #89 warm path + issue #96
    /// degraded fallback): cache resolution (capped) -> one flat
    /// `metric_name IN (…) AND fingerprint IN (…)` fetch when the cache is
    /// authoritative; a degraded/cold cache ([`MultiMetricResolution::
    /// Unresolvable`]) instead yields a [`DiscoveryQuery::Probe`] (issue
    /// #96) — a bounded `SELECT DISTINCT metric_name` probe over
    /// `metric_series` whose sorted names feed the SAME flat fetch shape
    /// with label matchers in SQL. The cap-breach error mapping stays
    /// identical to [`Self::resolve_multi`] (the query path keeps
    /// its degraded `422`; only discovery falls back). A
    /// [`MultiMetricResolution::ScanBudgetExceeded`] breach (retroactive
    /// re-review) is a THIRD, distinct outcome: it maps to the same named
    /// `422` [`Self::resolve_multi`] uses, never the `Probe`
    /// fallback — the walk only reaches this bound on a warm, authoritative
    /// cache (the fallback exists for a degraded one, not a too-broad
    /// query against a healthy one).
    fn discovery_multi_query(
        &self,
        tenant: &Tenant,
        filter: &DiscoveryFilter,
        window: DataWindow,
    ) -> Result<Option<DiscoveryQuery>, ReadError> {
        let resolution = self.resolver.resolve_multi_metric_in(
            self.access,
            tenant,
            &filter.name_matchers,
            &filter.matchers,
            window,
            self.limits().max_metric_fanout(),
            self.limits().max_cache_scan(),
        );
        let groups: Vec<MetricSeriesGroup> =
            match multi_answer(resolution).map_err(ReadError::QueryTooBroad)? {
                MultiAnswer::Groups(groups) => groups.into_groups(),
                MultiAnswer::Unresolvable(reason) => {
                    // Issue #96: a degraded/cold cache (cold / stale / out-of-
                    // window / regex-cache-full) no longer surfaces a named
                    // `422` on the discovery path — it defers to a bounded SQL
                    // probe over `metric_series`. Only the NAME matchers go to
                    // the probe (names-only superset cap, adjudicated); the
                    // label matchers apply in the downstream fetch.
                    return Ok(Some(DiscoveryQuery::Probe {
                        name_matchers: filter.name_matchers.clone(),
                        matchers: filter.matchers.clone(),
                        reason,
                    }));
                }
            };
        if groups.is_empty() {
            return Ok(None);
        }
        // Group order is sorted-by-name and fingerprints are sorted within
        // each group (the resolver's contract), so the rendered IN lists
        // are deterministic.
        let names: Vec<String> = groups.iter().map(|g| g.metric_name.clone()).collect();
        let mut fps: Vec<Fingerprint> = groups
            .iter()
            .flat_map(|g| g.series.iter().map(|(fp, _)| *fp))
            .collect();
        fps.sort_unstable();
        fps.dedup();
        Ok(Some(DiscoveryQuery::Sql(
            super::sql::discovery_fetch_multi(
                tenant,
                &self.config.series_table,
                &self.config.labels_table,
                &names,
                &sql_literals(&fps),
                window,
            )
            .map_err(ReadError::QueryTooBroad)?,
        )))
    }

    /// Issue #96's degraded-cache discovery probe: resolves the candidate
    /// metric-name set for a regex/negated-`__name__` selector when the
    /// label cache cannot ([`MultiMetricResolution::Unresolvable`]). Runs
    /// the bounded [`super::sql::distinct_metric_names_probe`] (`SELECT
    /// DISTINCT metric_name … LIMIT cap+1`), then enforces the fan-out
    /// **bound** on the RETURNED rows via [`probe_fanout_bound`]: more than
    /// `cap` distinct names is [`TooBroadReason::MetricFanout`] (a
    /// names-only superset cap — the name regex is what bounds the scan;
    /// label matchers apply later in the fetch). Never an unbounded `IN`
    /// set. Returns sorted, deduped names; an empty set means no fetch at
    /// all. The probe is NOT EXPLAIN-index-gated (a regex `metric_name`
    /// predicate can't range-prune the leading primary-key column); its
    /// bound is the gate, its scan rows are recorded (issue #25 for scale
    /// wall-time).
    async fn probe_distinct_names(
        &self,
        tenant: &Tenant,
        name_matchers: &[super::matcher::LabelMatcher],
        window: DataWindow,
        reason: &super::labels::FallbackReason,
    ) -> Result<Vec<String>, ReadError> {
        let cap = self.limits().max_metric_fanout();
        let sql = super::sql::distinct_metric_names_probe(
            tenant,
            &self.config.series_table,
            &self.config.labels_table,
            name_matchers,
            window,
            cap,
        );
        // Issue #914: the probe's names decide the fetch, and its note
        // says why the label cache could not answer.
        self.note(sql.sql(), || format!("label cache cannot list: {reason:?}"));
        self.lead();
        let rows: Vec<super::rows::MetricNameRow> = self.fetch_text(sql).await?;
        if let Some(reason) = probe_fanout_bound(rows.len(), cap) {
            return Err(ReadError::QueryTooBroad(reason));
        }
        let mut names: Vec<String> = rows.into_iter().map(|r| r.metric_name).collect();
        names.sort_unstable();
        names.dedup();
        Ok(names)
    }

    /// `GET|POST /api/v1/labels` (issue #32): the union of label keys over
    /// every series [`DiscoveryFilter`] matches, plus `__name__` always
    /// (docs/api.md §3.3) — even when the resolved series set is empty, an
    /// absent `metric_name` from every filter, or a metric whose series
    /// carry no labels at all: Prometheus's `/labels` always advertises
    /// `__name__` as a known label name.
    pub async fn label_names(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<String>, ReadError> {
        let (keys, series) = self.label_discovery(tenant, None, filters, window).await?;
        let mut names: std::collections::BTreeSet<String> = keys.into_iter().collect();
        names.insert("__name__".to_string());
        for (_, labels) in &series {
            for (k, _) in labels.iter() {
                names.insert(k.to_string());
            }
        }
        Ok(names.into_iter().collect())
    }

    /// Issue #472. `label_values("__name__", …)`: the distinct metric names
    /// only, never the series' label sets.
    ///
    /// Filters on the plain route ([`takes_plain_discovery_route`]) render
    /// [`super::sql::discovery_distinct_names_query`] — the same `WHERE`
    /// [`super::sql::discovery_query`] would have rendered, with the
    /// `fingerprint`/`labels` columns dropped from the projection and the
    /// per-series rows collapsed to one row per metric name. Every other
    /// filter is handed to the untouched [`Self::discovery_series`] **as a
    /// non-empty slice**, so its own empty-slice substitution can never fire
    /// here and silently add an unfiltered query. Each filter is routed
    /// exactly once — `discovery_multi_query`'s cache resolution must not
    /// run twice for one request, which is why the partition asks the pure
    /// [`takes_plain_discovery_route`] rather than calling
    /// [`Self::discovery_query_for`] to find out.
    ///
    /// The two waves run concurrently ([`join`]), keeping
    /// `discovery_series`'s own fetch-concurrency contract for a request
    /// that mixes both route kinds.
    async fn discovery_metric_names(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<String>, ReadError> {
        let effective = effective_filters(filters);
        let mut narrow_sqls: Vec<BareText> = Vec::with_capacity(effective.len());
        let mut wide: Vec<DiscoveryFilter> = Vec::new();
        for filter in &effective {
            if route(filter.metric_name.as_deref(), &filter.name_matchers) == Route::Cache {
                wide.push(filter.clone());
                continue;
            }
            match self.discovery_query_for(
                tenant,
                filter,
                window,
                DiscoveryProjection::MetricNamesOnly,
            )? {
                Some(DiscoveryQuery::Sql(sql)) => narrow_sqls.push(sql),
                // Unreachable while `discovery_query_for` branches on
                // `takes_plain_discovery_route`: the plain arm returns
                // `Sql`/`None` only. Routed to the untouched wide path
                // rather than panicking, so a future arm that did return a
                // probe here would degrade to the old behaviour instead of
                // aborting the request. No filter is resolved twice: the
                // plain arm reads no cache at all.
                Some(DiscoveryQuery::Probe { .. }) => wide.push(filter.clone()),
                None => {}
            }
        }

        let narrow = async {
            let fetches = narrow_sqls
                .into_iter()
                .map(|sql| self.fetch_text::<super::rows::MetricNameRow>(sql));
            join_all(fetches).await
        };
        let wide_series = async {
            if wide.is_empty() {
                Ok(Vec::new())
            } else {
                self.discovery_series(tenant, &wide, window).await
            }
        };
        let (narrow_results, wide_result) = join(narrow, wide_series).await;

        let mut values: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for rows in narrow_results {
            for row in rows? {
                values.insert(row.metric_name);
            }
        }
        for (metric_name, _) in wide_result? {
            values.insert(metric_name);
        }
        Ok(values.into_iter().collect())
    }

    /// `GET /api/v1/label/{name}/values` (issue #32): distinct values of
    /// `name` across every series [`DiscoveryFilter`] matches.
    /// `name == "__name__"` returns the distinct metric names themselves
    /// (docs/api.md §3.3) — through [`Self::discovery_metric_names`]'s
    /// narrow projection (issue #472), never by reading every series' label
    /// blob and discarding it.
    pub async fn label_values(
        &self,
        tenant: &Tenant,
        name: &str,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<String>, ReadError> {
        if name == "__name__" {
            return self.discovery_metric_names(tenant, filters, window).await;
        }
        let (found, series) = self
            .label_discovery(tenant, Some(name), filters, window)
            .await?;
        let mut values: std::collections::BTreeSet<String> = found.into_iter().collect();
        for (_, labels) in &series {
            if let Some(v) = labels.get(name) {
                values.insert(v.to_string());
            }
        }
        Ok(values.into_iter().collect())
    }

    /// `GET|POST /api/v1/series` (issue #32): every matching series' full
    /// label set, each with `__name__=<metric_name>` spliced in (docs/api.md
    /// §3.3), sorted deterministically. `filters` must be non-empty —
    /// enforced by the caller (`pulsus-server`'s param parsing, `match[]`
    /// required), not re-validated here.
    pub async fn series(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<Vec<(String, String)>>, ReadError> {
        let series = self.discovery_series(tenant, filters, window).await?;
        let mut out: Vec<Vec<(String, String)>> = series
            .into_iter()
            .map(|(metric_name, labels)| {
                let mut pairs: Vec<(String, String)> = labels
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                pairs.push(("__name__".to_string(), metric_name));
                pairs.sort();
                pairs
            })
            .collect();
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// `GET|POST /api/v1/query_exemplars` (issue #501 part 2): the stored
    /// exemplars of the series any of `filters` selects in `window`.
    ///
    /// Statement C counts them and finds their window; none is an empty
    /// answer. A then reads every distinct one in that window. Its
    /// 100,001st row — more than [`super::exemplars::EXEMPLAR_ANSWER_CAP`]
    /// merged from shards each under the cap — or a node's code 158 sends
    /// the request to T, which reads one per slice instead. H hydrates the series labels of the
    /// rows, one statement per [`super::exemplars::HYDRATION_CHUNK_FINGERPRINTS`]
    /// IDs, one after another. Every row of A, T and H is charged to one
    /// [`super::exemplars::EXEMPLAR_ANSWER_BYTES`] budget as it arrives.
    pub async fn exemplars(
        &self,
        tenant: &Tenant,
        filters: &[DiscoveryFilter],
        window: DataWindow,
    ) -> Result<Vec<super::exemplars::ExemplarSeries>, ReadError> {
        use super::dispatch::Drained;
        use super::exemplars::{
            AnswerBudget, ENVELOPE_CHARGE, EXEMPLAR_SENTINEL_ROW, assemble, exemplar_row_charge,
            hydration_chunks, keep_exemplar, keep_series, series_row_charge, slice_width,
        };
        use super::sql::{
            exemplar_count_query, exemplar_rows_query, exemplar_series_query,
            exemplar_thinned_query,
        };
        let tables = self.exemplar_tables();
        // Issue #914: C's count decides whether A, T and H are sent.
        self.lead();
        let counts: Vec<super::rows::ExemplarCountRow> = self
            .fetch_text(exemplar_count_query(tenant, tables, filters, window))
            .await?;
        let Some(count) = counts.into_iter().next().filter(|c| c.n > 0) else {
            return Ok(Vec::new());
        };
        let mut budget = AnswerBudget::new(self.exemplar_answer_bytes);
        budget.charge(ENVELOPE_CHARGE)?;
        // A's outcome decides the branch (r8 §3.3): at most the cap is the
        // answer; its sentinel row, or a node's own code 158, sends the
        // request to T. The drain has released A's charge either way.
        let read = exemplar_rows_query(tenant, tables, filters, window, count.lo, count.hi);
        let answer = self
            .dispatch
            .fetch_rows_charged_bytes(
                self.outgoing(read),
                &mut budget,
                exemplar_row_charge,
                keep_exemplar,
                Some(EXEMPLAR_SENTINEL_ROW),
            )
            .await;
        let rows = match answer {
            Ok(Drained::Rows(rows)) => rows,
            Ok(Drained::Sentinel)
            | Err(ReadError::Clickhouse(ChError::Server {
                code: CODE_TOO_MANY_ROWS,
                ..
            })) => {
                let slice_ms = slice_width(window, count.lo, count.hi);
                let read = exemplar_thinned_query(
                    tenant, tables, filters, window, count.lo, count.hi, slice_ms,
                );
                match self
                    .dispatch
                    .fetch_rows_charged_bytes(
                        self.outgoing(read),
                        &mut budget,
                        exemplar_row_charge,
                        keep_exemplar,
                        None,
                    )
                    .await?
                {
                    Drained::Rows(rows) => rows,
                    Drained::Sentinel => unreachable!("T is drained with no sentinel"),
                }
            }
            Err(e) => return Err(e),
        };
        let fps: Vec<Fingerprint> = rows.iter().map(|(fp, _)| *fp).collect();
        let mut series = Vec::new();
        for chunk in hydration_chunks(&fps) {
            let read = exemplar_series_query(tenant, tables, &chunk);
            match self
                .dispatch
                .fetch_rows_charged_bytes(
                    self.outgoing(read),
                    &mut budget,
                    series_row_charge,
                    keep_series,
                    None,
                )
                .await?
            {
                Drained::Rows(rows) => series.extend(rows),
                Drained::Sentinel => unreachable!("H is drained with no sentinel"),
            }
        }
        Ok(assemble(rows, series))
    }

    /// TEST SEAM (issue #501 part 2): the byte budget one exemplar answer
    /// may keep and write.
    pub fn with_exemplar_answer_bytes(mut self, bytes: usize) -> Self {
        self.exemplar_answer_bytes = bytes;
        self
    }

    /// Issue #501 part 2: the tables the exemplar statements name.
    fn exemplar_tables(&self) -> super::sql::ExemplarTables<'_> {
        super::sql::ExemplarTables {
            exemplars: &self.config.exemplars_table,
            ids: self.series_tables(),
            distributed: self.config.distributed,
        }
    }

    /// `GET /api/v1/metadata` (issues #32 and #500): every distinct
    /// descriptor of each name, in name, type, help, unit order; the names
    /// are the base family names the writer stored (docs/schemas.md §2.1's
    /// writer contract — never stripped/derived here).
    pub async fn metadata(
        &self,
        tenant: &Tenant,
        metric: Option<&str>,
        limit: Option<usize>,
        limit_per_metric: Option<i64>,
    ) -> Result<Vec<MetricMeta>, ReadError> {
        let sql = super::sql::metadata_query(
            tenant,
            &self.config.metadata_table,
            metric,
            limit,
            limit_per_metric,
        );
        let rows: Vec<MetricMetaRow> = self.fetch_text(sql).await?;
        Ok(rows
            .into_iter()
            .map(|row| MetricMeta {
                name: row.metric_name,
                metric_type: row.metric_type,
                help: row.help,
                unit: row.unit,
            })
            .collect())
    }

    /// `GET /api/v1/status/tsdb` (issue #32; code-review round-1 fix):
    /// `numSeries`, and the request's `limit` largest of
    /// `seriesCountByMetricName` (issue #499), from the resident label-cache
    /// snapshot — **zero ClickHouse**, task-manager resolution #2,
    /// freshness = cache age. `async` only for call-site parity with
    /// every other `MetricsEngine` method; this never actually awaits
    /// anything.
    pub async fn tsdb_status(
        &self,
        tenant: &Tenant,
        limit: usize,
    ) -> Result<TsdbStatus, ReadError> {
        let cache_snapshot = self.resolver.tsdb_snapshot(tenant, limit);
        Ok(TsdbStatus {
            num_series: cache_snapshot.num_series,
            series_count_by_metric_name: cache_snapshot.series_count_by_metric_name,
        })
    }
}

/// The metrics read-path settings (issue #35): `max_query_size` plus
/// (issue #398) the per-query memory ceiling. Closes a live gap:
/// the fetch previously sent `QuerySettings::new()` (no settings at
/// all), so a broad selector's rendered `metric_name IN (...)`/
/// `fingerprint IN (...)` lists could trip ClickHouse's 262,144-byte
/// `max_query_size` default with an opaque parse error instead of the
/// engine's own `422 query_too_broad`.
///
/// **Issue #398 narrows, but does not reverse, the standing scope
/// decision** recorded on [`MetricsEngine::fetch_text`]: BYTE budgets
/// (`max_bytes_to_read`) remain out of scope for the metrics path, so this
/// stays narrower than `logql::exec::read_query_settings`. What comes in
/// is the MEMORY ceiling — `max_memory_usage` from
/// `reader.promql_read_max_memory_bytes` plus
/// `max_bytes_before_external_group_by = 0` (throw, not spill) — because a
/// metrics read that exhausts ClickHouse's memory answered `500` for
/// exactly the reason a LogQL one did, and leaving one of the three read
/// surfaces unbounded would reproduce the carve-out shape #398 exists to
/// remove.
///
/// **Issue #549 pins `max_block_size`.** A user profile can set it to `1`;
/// a query-level setting overrides a profile one, measured both ways. The
/// grouped instant read's result is one row per RUN, so at a block size
/// of 1 a 964-run answer arrives as hundreds of one-row blocks — framing
/// overhead on the metered hop, for a path whose whole purpose is to move
/// fewer bytes over it. The value is ClickHouse's own default, so a
/// deployment that has not touched the profile setting sends exactly what
/// it sent before. It **bounds** the framing rather than fixing it: later
/// transforms coalesce blocks beyond the input setting, and at the
/// smallest setting the grouped statement was measured returning two-row
/// blocks where a simple probe gives one-row blocks.
///
/// **Issue #913 pins `empty_result_for_aggregation_by_empty_set` at its
/// default, 0.** Statement 1's lookup is a scalar `groupUniqArray`; a
/// lookup matching nothing must stay one row holding `[]`, so every read
/// of it reads nothing. At 1 the aggregate answers no row and the
/// statement fails (`INCORRECT_RESULT_OF_SCALAR_SUBQUERY`).
///
/// **`optimize_empty_string_comparisons = 0` keeps the default tenant's
/// read in key order.** At the server default, 1, ClickHouse rewrites
/// `org_id = ''` to `empty(org_id)`. The rewritten term no longer fixes the
/// sorting key's first column, so an `ORDER BY` on the next key columns
/// reads `Default` instead of `InOrder` and sorts the whole result before
/// its first row. The request-path settings root of each of the four
/// signals sends it; this is the passage the others cite.
fn metrics_read_settings(
    read_max_memory_bytes: u64,
    skip_unavailable_shards: bool,
    lag_guard_secs: Option<u64>,
) -> QuerySettings {
    let settings = QuerySettings::new()
        .answer_pins(false, skip_unavailable_shards)
        .set("max_query_size", crate::querytext::MAX_QUERY_TEXT_BYTES)
        .set("max_memory_usage", read_max_memory_bytes)
        .set("max_bytes_before_external_group_by", 0u64)
        .set("max_block_size", CH_DEFAULT_MAX_BLOCK_SIZE)
        .set("empty_result_for_aggregation_by_empty_set", 0u64)
        .set("optimize_empty_string_comparisons", 0u64);
    match lag_guard_secs {
        Some(secs) => lag_guard(settings, secs),
        None => settings,
    }
}

/// Issue #18 part 2c: ClickHouse's own lag guard, on every PromQL read whose
/// text keeps it ([`ReadSettings`]). A Distributed-table access skips the
/// replicas whose copy lags by `max_replica_delay_secs` or more, the local
/// one included while another is within it; when every copy of a shard lags
/// that much the read still answers
/// (`fallback_to_stale_replicas_for_distributed_queries = 1`), from the
/// local copy when the host holds one. `prefer_localhost_replica` is pinned
/// at the engine's default so a server profile cannot change which copy is
/// preferred. On one node it changes nothing.
pub(crate) fn lag_guard(settings: QuerySettings, max_replica_delay_secs: u64) -> QuerySettings {
    settings
        .set(
            "max_replica_delay_for_distributed_queries",
            max_replica_delay_secs,
        )
        .set("fallback_to_stale_replicas_for_distributed_queries", 1u64)
        .set("prefer_localhost_replica", 1u64)
}

/// ClickHouse 26.3's own `max_block_size` default, pinned per query by
/// [`metrics_read_settings`] so a profile cannot shrink the grouped
/// read's blocks (issue #549).
const CH_DEFAULT_MAX_BLOCK_SIZE: u64 = 65_409;

/// The settings of every read that nests one metrics table inside another
/// (issues #136, #623): [`metrics_read_settings`] plus, when clustered,
/// `distributed_product_mode='local'`. Those are the `SqlFallback` sample
/// fetch (`metric_samples*_dist` over a `metric_series*_dist` sub-query) and
/// every series read that filters on or returns labels
/// (`metric_series*_dist` beside a `metric_labels*_dist` sub-query or join).
/// A double-distributed shape is rejected at analysis time under
/// ClickHouse's default `distributed_product_mode='deny'` (Code 288,
/// `DISTRIBUTED_IN_JOIN_SUBQUERY_DENIED`).
///
/// `local` is exact here (not merely permissive): every landing row of a
/// series — its registration, samples, histogram samples and exemplars — is
/// stored on the shard `cityHash64(fingerprint)` selects (`metric_landing`'s
/// wrapper), so the rows one shard-local read pairs are all of that series'
/// rows — the same precedent already
/// applied to the traces metrics semi-join (`crate::traces::exec::
/// metrics_settings`, issue #59). Not applied to the `Chunks`/`Multi` sample
/// fetches, which nest nothing — a blanket client-wide default would let a
/// future non-co-located subquery silently return wrong shard-local results
/// instead of failing loud.
fn series_read_settings(
    read_max_memory_bytes: u64,
    distributed: bool,
    skip_unavailable_shards: bool,
    lag_guard_secs: Option<u64>,
) -> QuerySettings {
    // The label joins' build side is the scoped metrics' label rows; the
    // plain hash join, for `refresh::sweep_settings`' reason. The unnamed
    // names join sets its own algorithm in its text.
    let base = metrics_read_settings(
        read_max_memory_bytes,
        skip_unavailable_shards,
        lag_guard_secs,
    )
    .set("join_algorithm", "hash");
    if distributed {
        base.set("distributed_product_mode", "local")
    } else {
        base
    }
}

/// Issue #989 step 5.3: which read settings a statement carries (design
/// part 1 §4.4), set by its shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadShape {
    /// Nests no series table: `metrics_read_settings`.
    Samples,
    /// Nests the series tables: `series_read_settings`.
    Series,
    /// An exemplar statement: `exemplar_settings`.
    Exemplar(ExemplarStatement),
}

/// Issue #989 step 9c: what a read is sent with, all but what is the same for
/// every read of the request: a statement records it ([`Statement::settings`])
/// and `MetricsEngine::sent_settings` gives the list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ReadSettings {
    pub(super) shape: ReadShape,
    /// Whether the lag guard's three are among them ([`lag_guard`]).
    pub(super) lag_guard: bool,
}

impl ReadSettings {
    /// What `sql` is sent with, beside the tables `supplied`: its shape's,
    /// and the lag guard when it reads one table per access. The one place
    /// that is judged.
    pub(super) fn of(shape: ReadShape, sql: &str, supplied: &[Option<&str>]) -> Self {
        ReadSettings {
            shape,
            lag_guard: super::dispatch::one_table_per_access(sql, supplied),
        }
    }
}

/// Issue #989 step 9c: a read the transport sends, which says what it is sent
/// with.
pub(super) trait Sendable {
    fn settings(&self) -> ReadSettings;
    fn into_sql(self) -> String;
}

impl Sendable for Statement {
    fn settings(&self) -> ReadSettings {
        Statement::settings(self)
    }

    fn into_sql(self) -> String {
        Statement::into_sql(self)
    }
}

/// Issue #989 step 9c: the text of a read outside a compiled query, and its
/// shape, given together by the function that writes the text. The engine
/// makes none, so whoever sends one chooses nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BareText {
    shape: ReadShape,
    sql: String,
}

impl BareText {
    pub(super) fn new(shape: ReadShape, sql: String) -> Self {
        BareText { shape, sql }
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }
}

impl Sendable for BareText {
    /// Judged as a statement's is when it is checked; no table is sent with
    /// it.
    fn settings(&self) -> ReadSettings {
        ReadSettings::of(self.shape, &self.sql, &[])
    }

    fn into_sql(self) -> String {
        self.sql
    }
}

impl MetricsEngine {
    /// Issue #989 step 6.3a: one charged send's parts: the statement and its
    /// meter, read from the statement alone. By value in and out, so no
    /// caller's future borrows the statement.
    pub(super) fn charged<'b>(
        &self,
        stmt: Statement,
        budget: &'b SampleBudget,
    ) -> Result<(Statement, Meter<'b>), ReadError> {
        Meter::of(stmt, budget, &self.limits())
    }

    /// Issue #989 step 9c: `read` as it is sent, with its own settings: the
    /// one place a read and its list are put together.
    fn outgoing<T: Sendable>(&self, read: T) -> super::dispatch::Outgoing<T> {
        super::dispatch::Outgoing::of(read, |of| self.sent_settings(of))
    }

    /// Issue #989 step 9c: the settings a read is sent with, the client's own
    /// additions apart: `of`'s, from the config, and the request's
    /// `log_comment`. The one place they are made, for every send and for
    /// whatever says what is sent.
    pub(super) fn sent_settings(&self, of: ReadSettings) -> QuerySettings {
        let config = &self.config;
        let lag_guard_secs = of.lag_guard.then_some(config.max_replica_delay_secs);
        let settings = match of.shape {
            ReadShape::Samples => metrics_read_settings(
                config.read_max_memory_bytes,
                config.skip_unavailable_shards,
                lag_guard_secs,
            ),
            ReadShape::Series => series_read_settings(
                config.read_max_memory_bytes,
                config.distributed,
                config.skip_unavailable_shards,
                lag_guard_secs,
            ),
            ReadShape::Exemplar(statement) => exemplar_settings(
                statement,
                config.read_max_memory_bytes,
                config.distributed,
                config.skip_unavailable_shards,
                lag_guard_secs,
            ),
        };
        match self.dispatch.log_comment() {
            Some(comment) => settings.set("log_comment", comment),
            None => settings,
        }
    }
}

/// The four exemplar statements (issue #501 part 2), for their settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExemplarStatement {
    /// C, the count and window.
    Count,
    /// A, every distinct exemplar, refused past the cap.
    Rows,
    /// T, one exemplar per slice.
    Thinned,
    /// H, the series labels.
    Series,
}

/// ClickHouse's `TOO_MANY_ROWS` (issue #501 part 2): statement A's
/// `max_rows_to_group_by` refusal on one node, a signal to thin. The limit
/// is checked by each node over its own groups and not at the merge, so it
/// bounds memory; the merged count is A's sentinel row.
const CODE_TOO_MANY_ROWS: i32 = 158;

/// The settings of one exemplar statement (issue #501 part 2): the series
/// reads' settings ([`series_read_settings`]), whose answer pins carry
/// `optimize_skip_unused_shards = 0` on all four; when clustered, on A and H, which
/// group by the sharding key's column, `optimize_distributed_group_by_
/// sharding_key = 0`, so the initiator merges a group stored on two
/// shards; on A the row cap that decides the branch; on A, T and H the
/// result byte ceiling and the block size of the byte bound.
fn exemplar_settings(
    statement: ExemplarStatement,
    read_max_memory_bytes: u64,
    distributed: bool,
    skip_unavailable_shards: bool,
    lag_guard_secs: Option<u64>,
) -> QuerySettings {
    use super::exemplars::{EXEMPLAR_ANSWER_BYTES, EXEMPLAR_ANSWER_CAP, EXEMPLAR_MAX_BLOCK_ROWS};
    let mut settings = series_read_settings(
        read_max_memory_bytes,
        distributed,
        skip_unavailable_shards,
        lag_guard_secs,
    );
    if statement == ExemplarStatement::Rows {
        settings = settings
            .set("max_rows_to_group_by", EXEMPLAR_ANSWER_CAP)
            .set("group_by_overflow_mode", "throw");
    }
    if statement != ExemplarStatement::Count {
        settings = settings
            .set("max_result_bytes", EXEMPLAR_ANSWER_BYTES)
            .set("result_overflow_mode", "throw")
            .set("max_block_size", EXEMPLAR_MAX_BLOCK_ROWS);
    }
    if distributed
        && matches!(
            statement,
            ExemplarStatement::Rows | ExemplarStatement::Series
        )
    {
        settings = settings.set("optimize_distributed_group_by_sharding_key", 0u64);
    }
    settings
}

/// Pure fan-out bound decision for the degraded-cache discovery probe
/// (issue #96 retroactive re-review): `Some(reason)` when the probe
/// returned more distinct names than `cap` admits, `None` otherwise.
/// Extracted from [`MetricsEngine::probe_distinct_names`] so the
/// returned-row bound — `rows.len() as u64 > cap` — is provable at the
/// max config-accepted `promql_max_metric_fanout`
/// (`pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING`) without a live
/// ClickHouse. `matched` is a lower bound (the probe stopped at `cap+1`
/// rows), mirroring the warm path's `FanoutExceeded` reporting.
fn probe_fanout_bound(returned: usize, cap: u64) -> Option<TooBroadReason> {
    (returned as u64 > cap).then_some(TooBroadReason::MetricFanout {
        matched: returned,
        cap,
    })
}

/// Pure `info()` cardinality bound decision (issue #133, mirroring
/// [`probe_fanout_bound`]): `Some(reason)` when the cache-resolved
/// `*_info` family matched more series than `reader.promql_max_info_series`
/// admits. Extracted from the fully-in-memory pre-fetch check so the
/// guard — `total_series as u64 > cap` — is provable at the max
/// config-accepted cap (`pulsus_config::PROMQL_MAX_INFO_SERIES_CEILING`)
/// with a synthetic count.
pub(super) fn info_cardinality_bound(total_series: u64, cap: u64) -> Option<TooBroadReason> {
    (total_series > cap).then_some(TooBroadReason::InfoCardinality {
        matched: usize::try_from(total_series).unwrap_or(usize::MAX),
        cap,
    })
}

/// One discovery filter's resolved plan (issue #89 + #96): either a ready
/// `metric_series` fetch SQL, or — for a regex/negated-`__name__` filter
/// against a degraded/cold cache — a deferred [`Self::Probe`] step whose
/// bounded `SELECT DISTINCT metric_name` probe resolves the candidate name
/// set before the fetch is built. Keeps `discovery_query_for` synchronous
/// (in-process cache reads only); the async probe runs in
/// `discovery_series`'s wave 1.
/// Which projection the plain `metric_series` discovery route renders
/// (issue #472). The name-matcher ([`MetricsEngine::discovery_multi_query`])
/// and degraded-probe routes ignore this: their projections are adjudicated
/// (#85/#89/#96, docs/api.md §3.3) and unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiscoveryProjection {
    /// `SELECT fingerprint, metric_name, labels …` — fetched as
    /// [`super::rows::SeriesRow`].
    SeriesLabels,
    /// `SELECT DISTINCT metric_name …` — fetched as
    /// [`super::rows::MetricNameRow`] (issue #472).
    MetricNamesOnly,
}

/// `filters` empty is Prometheus's "no `match[]`" contract (docs/api.md
/// §3.3) — one unfiltered [`DiscoveryFilter`], i.e. every series in the
/// window. Shared by [`MetricsEngine::discovery_series`] and
/// [`MetricsEngine::discovery_metric_names`] so the two cannot disagree
/// about it; **calling either with an empty slice must keep meaning "every
/// series in the window", never "no query at all"** — which is also why
/// `discovery_metric_names` never hands `discovery_series` an empty
/// leftover slice.
fn effective_filters(filters: &[DiscoveryFilter]) -> Vec<DiscoveryFilter> {
    if filters.is_empty() {
        vec![DiscoveryFilter::default()]
    } else {
        filters.to_vec()
    }
}

enum DiscoveryQuery {
    /// A ready-to-run `metric_series` fetch SQL (concrete-name, matcher-
    /// only, or the warm name-matcher [`super::sql::discovery_fetch_multi`]
    /// path).
    Sql(BareText),
    /// Issue #96: the degraded-cache name-matcher route — the name matchers
    /// bound a probe; the label matchers apply in the probe-derived fetch.
    Probe {
        name_matchers: Vec<super::matcher::LabelMatcher>,
        matchers: Vec<super::matcher::LabelMatcher>,
        /// Why the label cache could not answer (issue #914's note).
        reason: super::labels::FallbackReason,
    },
}

/// A pending [`DiscoveryQuery::Probe`] carried from `discovery_series`'s
/// synchronous pre-pass into its concurrent wave-1 probe execution.
struct ProbeSpec {
    name_matchers: Vec<super::matcher::LabelMatcher>,
    matchers: Vec<super::matcher::LabelMatcher>,
    reason: super::labels::FallbackReason,
}

/// Issue #549: the explain entry of a shape-B node `decide` declined.
/// A selector's `series_resolution` stage, from its source: why an excluded
/// name reads nothing, the cache's fan-out, or a concrete name's note
/// (issue #980 part 2: a looked-up selector's stage is the lookup's). An
/// index read's stage is its renderer's.
fn series_note(
    explain: &mut PlanExplain,
    taken: &Taken<'_, '_>,
    sel: &SelectorSpec,
    limits: &Limits<'_>,
) {
    match taken {
        Taken::Excluded => explain.push(
            "series_resolution",
            "name matchers exclude the selector's concrete metric name (empty result)".to_string(),
            None,
        ),
        Taken::ByIndex(_) => {}
        Taken::Groups(groups) => explain.push(
            "series_resolution",
            format!(
                "label cache: {} matching series across {} metric names \
                 (name-less selector fan-out, cap {})",
                groups.series_len(),
                groups.names_len(),
                limits.max_metric_fanout()
            ),
            None,
        ),
        Taken::Concrete { series, .. } => match series.note() {
            Note::LookupStaged => {}
            Note::Listed(n) => explain.push(
                "series_resolution",
                format!("label cache: {n} matching series"),
                None,
            ),
            Note::Fallback {
                sql,
                reason,
                inside,
            } => {
                let lookup_inside = inside
                    .map(|why| format!("; lookup inside: {why}"))
                    .unwrap_or_default();
                let note = if sel.info_family {
                    format!(
                        "{reason:?}; issue #904 part 5: info() cardinality cap {}, \
                         checked inside the sample statement{lookup_inside}",
                        limits.max_info_series()
                    )
                } else {
                    format!("{reason:?}{lookup_inside}")
                };
                explain.push("series_resolution", sql.to_string(), Some(note));
            }
        },
    }
}

/// Issue #18, D9: the `rollup_lattice` stage's note; `g0` is the first
/// bucket a filled lattice reads.
fn lattice_note(lattice: &super::rollup::Lattice, g0: i64) -> String {
    let width = super::rollup::duration_text(lattice.width);
    let Some(gu) = lattice.until_ms else {
        return format!("lattice {width} on the request's steps");
    };
    format!("lattice {width} from {g0} to {gu}, each step takes the bucket that holds it")
}

/// Issue #914: the routing decision of a query, from each selector's arm
/// and how its reads are routed: the level widths the routed selectors
/// read, never the request's width.
fn routing_decision(
    arms: &HashMap<SelectorId, super::grouped::Arm>,
    reads: ReadMix,
    levels: bool,
    width: bool,
    lattice: bool,
) -> crate::logql::plan::RoutingDecision {
    use crate::logql::plan::{RouteChoice, RoutingDecision};
    let raw = |reason: &str| RoutingDecision {
        chosen: RouteChoice::Raw,
        reason: reason.to_string(),
    };
    if !levels {
        return raw("no rollup levels");
    }
    let mut widths: Vec<i64> = arms
        .values()
        .filter_map(|a| match a {
            super::grouped::Arm::Level(route) => Some(route.res_ms),
            super::grouped::Arm::Raw => None,
        })
        .collect();
    widths.sort_unstable();
    widths.dedup();
    let ws = widths
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let suffix = if lattice {
        ", read at its bucket ends"
    } else {
        ""
    };
    let rollup = |reason: String| RoutingDecision {
        chosen: RouteChoice::Rollup,
        reason,
    };
    match reads {
        ReadMix::AllRouted => rollup(format!("level {ws} ms for every selector{suffix}")),
        ReadMix::Mixed => {
            let at_level = arms
                .values()
                .filter(|a| matches!(a, super::grouped::Arm::Level(_)))
                .count();
            rollup(format!(
                "level {ws} ms for {at_level} of {} selectors; the rest raw{suffix}",
                arms.len()
            ))
        }
        ReadMix::Unrouted if width => raw("no selector reads a level"),
        ReadMix::Unrouted => raw("no rollup level serves the request"),
    }
}

/// Issue #836: a range answer's points at or before `built_ms`, a series with
/// none dropped.
fn answered_through(result: QueryResult, built_ms: i64) -> QueryResult {
    match result {
        QueryResult::Matrix(mut matrix) => {
            for s in &mut matrix {
                s.points.retain(|(t, _)| *t <= built_ms);
            }
            matrix.retain(|s| !s.points.is_empty());
            QueryResult::Matrix(matrix)
        }
        QueryResult::MatrixHist(mut matrix) => {
            for s in &mut matrix {
                s.points.retain(|(t, _)| *t <= built_ms);
            }
            matrix.retain(|s| !s.points.is_empty());
            QueryResult::MatrixHist(matrix)
        }
        other => other,
    }
}

/// Issue #836: the ID a level's run rows carry.
pub(super) const RUN_ROW_ID: Fingerprint = Fingerprint::from_raw(0);

/// What [`MetricsEngine::read_selectors`] returns: the data, whether a
/// statement counted a native histogram (D9), and (issue #836) the earliest
/// built point of the reads served from a level.
struct Read {
    data: SeriesData,
    raw: bool,
    built: Option<i64>,
}

/// Issue #810 (D9, addendum r6): a read's routed selectors the label cache
/// lists, each with its native-histogram condition over its window in the
/// routing-off plan; every selector's window there; and whether any
/// statement counted a native-histogram sample.
struct HistScope {
    /// Each listed routed selector's condition, by its literal list.
    listed: Vec<(SelectorId, String)>,
    raw_windows: HashMap<SelectorId, (i64, i64)>,
    seen: std::sync::atomic::AtomicBool,
}

impl HistScope {
    /// The listed conditions of the routed selectors not in `own`.
    fn others(&self, own: &[SelectorId]) -> Vec<&str> {
        self.listed
            .iter()
            .filter(|(id, _)| !own.contains(id))
            .map(|(_, cond)| cond.as_str())
            .collect()
    }

    /// The conditions beside selector `id`'s own: a routed read's, and a
    /// level instant's, which reads one selector.
    fn beside(&self, id: SelectorId) -> Vec<&str> {
        self.others(&[id])
    }

    /// Issue #989 step P9: the routing-off request's scope: no routed
    /// selector to count.
    fn routing_off() -> HistScope {
        HistScope {
            listed: Vec::new(),
            raw_windows: HashMap::new(),
            seen: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The window selector `id`, read over `window`, is read raw over: its
    /// own in the routing-off plan, else `window`.
    fn raw_window(&self, id: SelectorId, window: (i64, i64)) -> (i64, i64) {
        self.raw_windows.get(&id).copied().unwrap_or(window)
    }

    fn saw_histograms(&self) {
        self.seen.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn seen(&self) -> bool {
        self.seen.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Issue #989 step P9: the explain note of a node pushed again raw.
const P9_NOTE: &str = "native histograms in the query: pushed again raw";

/// Issue #989 step P9: the note on a pushed-again node's stage, the last
/// one its stager wrote, when it staged a statement: called before any
/// fallback stage, so a declined push or a push of no statement notes none.
fn p9_note(explain: Option<&mut PlanExplain>, before: usize, staged: bool) {
    if staged
        && let Some(plan_explain) = explain
        && plan_explain.stages.len() > before
        && let Some(stage) = plan_explain.stages.last_mut()
    {
        stage.note = Some(P9_NOTE.to_string());
    }
}

/// Issue #810 (addendum r6): the [`HistScope`] of one read of `plan`, from
/// the resolution pass: each routed selector (its `arms` entry `Level`)
/// whose resolution is a list, by that list over its fetch window in
/// `raw_plan`, the routing-off plan.
fn hist_scope(
    plan: &pulsus_promql::QueryPlan,
    raw_plan: &pulsus_promql::QueryPlan,
    arms: &HashMap<SelectorId, super::grouped::Arm>,
    series: &super::series::SeriesPlans,
) -> HistScope {
    let raw_windows: HashMap<SelectorId, (i64, i64)> = raw_plan
        .selectors
        .iter()
        .map(|r| (r.id, r.fetch_window(&raw_plan.params)))
        .collect();
    let mut listed = Vec::new();
    for sel in &plan.selectors {
        let (Some(super::grouped::Arm::Level(_)), Some(pairs)) =
            (arms.get(&sel.id), series.basis_listed(sel.id))
        else {
            continue;
        };
        let Some(window) = raw_windows.get(&sel.id) else {
            continue;
        };
        // The list as the selector's own read renders it, ascending.
        let mut ids: Vec<(Fingerprint, ())> = pairs.iter().map(|(fp, _)| (*fp, ())).collect();
        super::render::names::ascending(&mut ids);
        listed.push((
            sel.id,
            super::render::routed::hist_part(named_list(&ids).as_ref().set(), *window),
        ));
    }
    HistScope {
        listed,
        raw_windows,
        seen: std::sync::atomic::AtomicBool::new(false),
    }
}

/// A selector's fetch window `(lo, hi]` in a read on `params`; issue #810
/// (D3): nothing after `read_until`, the last step, is read.
pub(super) fn read_window(
    sel: &SelectorSpec,
    params: &pulsus_promql::PlanParams,
    read_until: Option<i64>,
) -> (i64, i64) {
    let (lo, hi) = sel.fetch_window(params);
    match read_until {
        Some(t) => (lo, hi.min(t - sel.offset_ms)),
        None => (lo, hi),
    }
}

/// A selector's fetch window `(lo, hi]` in a read routed by `route`:
/// [`read_window`], and issue #836: an instant query read at a level starts
/// its window the level's build delay earlier, so it can be evaluated as of
/// the newest bucket built.
pub(super) fn routed_window(
    route: &super::route::Route,
    sel: &SelectorSpec,
    params: &pulsus_promql::PlanParams,
    read_until: Option<i64>,
) -> (i64, i64) {
    let (lo, hi) = read_window(sel, params, read_until);
    match route.arms.get(&sel.id) {
        Some(super::grouped::Arm::Level(_)) => (lo - route.instant_lead, hi),
        _ => (lo, hi),
    }
}

/// Issue #18 part B: a routed selector's `rollup_route` explain stage.
fn push_rollup_route(
    explain: &mut PlanExplain,
    sel: &SelectorSpec,
    route: &super::rollup::Route,
    params: &pulsus_promql::PlanParams,
) {
    let mut range = sel
        .range_ms
        .map_or_else(|| "none".to_string(), super::rollup::duration_text);
    if let Some(w) = sel.written_range_ms
        && sel.written_range_ms != sel.range_ms
    {
        range = format!("{range} (asked {})", super::rollup::promql_duration_text(w));
    }
    explain.push(
        "rollup_route",
        String::new(),
        Some(format!(
            "{}, use {:?}, step {}, range {range}",
            route.table,
            route.use_,
            super::rollup::duration_text(params.step_ms)
        )),
    );
}

/// #835 addendum: the multi-name read's statements, for explain.
fn push_multi_stages(explain: &mut PlanExplain, sql: &MultiSql) {
    match sql {
        MultiSql::One(sql) => explain.push("sample_fetch", sql.sql().to_string(), None),
        MultiSql::Two { sql, hist_sql } => {
            explain.push("sample_fetch", sql.sql().to_string(), None);
            explain.push("hist_sample_fetch", hist_sql.sql().to_string(), None);
        }
    }
}

/// Issue #579: the statements a pushed node's fallback sends, for explain.
fn push_fallback_stages(explain: &mut PlanExplain, fallback: &SelectorFetchPlan) {
    match fallback {
        SelectorFetchPlan::Chunks { sqls, .. } => {
            if let Some(first) = sqls.first() {
                explain.push("sample_fetch", first.sql().to_string(), None);
            }
        }
        // Issue #579 part 2: a multi-name node's fallback is the fan-out's
        // fetch.
        SelectorFetchPlan::Multi { sql, .. } => push_multi_stages(explain, sql),
        // Issue #579 part 3: a node pushed over the SQL route falls back to
        // that route's fetch.
        SelectorFetchPlan::Fallback { sql, .. } => {
            explain.push("sample_fetch", sql.sql().to_string(), None);
        }
        // Issue #904 part 6: a name-less node's fallback is part 5's read.
        SelectorFetchPlan::Nameless { sql, .. } => {
            explain.push("sample_fetch", sql.sql().to_string(), None);
        }
        // Part 4: a `Level` side's fallback is the level route, whose
        // pieces reach explain when it runs.
        _ => {}
    }
}

/// Issue #579 part 4: one side of a pushed node as phase 1 recorded it.
pub(super) struct PushSide {
    selector: SelectorId,
    /// The selector's series ID statement.
    ids_sql: String,
    /// How the side names its series, decided once where it is built
    /// (issue #989 step 6.2a). Issue #18 part 2c: a listed side carries the
    /// label cache's fingerprints as a literal list and its members, in
    /// ascending fingerprint order.
    form: super::render::names::SideForm,
    /// Issue #904: Σ(5 + labels) over the listed members; 0 when not listed.
    known_nodes: usize,
    /// The series count, when the resolution carried a list.
    series: Option<usize>,
    /// The selector's fetch window `(lo, hi]`.
    window: (i64, i64),
    /// Today's fetch for the selector, sent only on F6, F11 or F13.
    fallback: Fallback,
    /// `None` for a `Raw` arm.
    level: Option<LevelSide>,
}

/// A side read raw: its ID statement, its form, its listed count, its
/// fetch window and today's fetch as its fallback. The one place a raw side
/// is built.
fn raw_side(
    selector: SelectorId,
    ids_sql: String,
    form: super::render::names::SideForm,
    series: Option<usize>,
    window: (i64, i64),
    fallback: Fallback,
) -> PushSide {
    PushSide {
        selector,
        ids_sql,
        form,
        known_nodes: 0,
        series,
        window,
        fallback,
        level: None,
    }
}

/// Issue #989 step P9: where a raw side's naming comes from: its
/// resolution at stage P; the list its routed read named, recorded for a
/// raw push (with part W's fact); or its ID statement.
pub(super) enum RawNaming<'s> {
    Resolved(super::series::SelectorSeries<'s>),
    Recorded(Naming, bool),
}

/// Issue #989 step P9: one side's recorded naming, part W's fact and its
/// routing-off window (`hist_scope`'s, as its re-read takes it).
type Recorded = (Naming, bool, (i64, i64));

/// The `MatchCardinality` decline's stage text: the arm F6 precedes.
const MATCH_DECLINE: &str = "declined: MatchCardinality";

/// The last step a request can answer, lowered to `point` in step time: the
/// least point the levels it was answered from are built to, whichever kept
/// node or routed read brings it (issue #836).
fn lower_built(built: &mut Option<i64>, point: i64) {
    *built = Some(built.map_or(point, |b| b.min(point)));
}

/// What a routed read's reply says beside its rows, for a read sent in the
/// read phase and for a fallback alike: the read to make again if the query
/// turns out raw, the point its level is built to, its pieces and whether a
/// level served any. `piece` is the stage pushed before the read, which
/// takes its note (issue #914, D8).
fn take_trace(
    sel: &SelectorSpec,
    mut trace: RollupTrace,
    piece: Option<usize>,
    again: &mut Vec<(SelectorId, Again)>,
    built: &mut Option<i64>,
    explain: Option<&mut PlanExplain>,
) {
    if let Some(a) = trace.again.take() {
        again.push((sel.id, *a));
    }
    // In step time: a selector read with an offset reads its data that much
    // earlier; one pinned by `@` reads the same data at every step, and cuts
    // none.
    if let Some(b) = trace.built.filter(|_| sel.at_ms.is_none()) {
        lower_built(built, b.saturating_add(sel.offset_ms));
    }
    if let Some(plan_explain) = explain {
        let mut stages = trace.stages.into_iter();
        if let Some(i) = piece
            && let Some((_, note)) = stages.next()
        {
            plan_explain.stages[i].note = Some(note);
        }
        for (sql, note) in stages {
            plan_explain.push("rollup_piece", sql, Some(note));
        }
        // D8: a rounded range answers a `rate` over the range read, not the
        // range asked.
        plan_explain.rollup |= trace.served_from_level || sel.written_range_ms != sel.range_ms;
    }
}

/// Declined nodes' fallback reads taken in, in the fallbacks' order: the
/// first read error is returned; a `Level` side's fallback is today's level
/// route, whose pieces and flag reach explain as the routed selectors' do.
#[allow(clippy::too_many_arguments)]
fn take_fallbacks(
    plan: &pulsus_promql::QueryPlan,
    fallbacks: Vec<(SelectorId, SelectorFetchPlan)>,
    reads: Vec<Result<FetchedWithTrace, ReadError>>,
    again: &mut Vec<(SelectorId, Again)>,
    built: &mut Option<i64>,
    mut explain: Option<&mut PlanExplain>,
    data: &mut SeriesData,
) -> Result<(), ReadError> {
    for ((selector, _), series) in fallbacks.into_iter().zip(reads) {
        let (series, trace) = series?;
        if let Some(trace) = trace {
            let sel = &plan.selectors[selector];
            take_trace(sel, trace, None, again, built, explain.as_deref_mut());
        }
        data.insert(selector, series);
    }
    Ok(())
}

/// [`take_fallbacks`] in the raw round, whose reads are raw: what a level's
/// answer says beside its rows is not kept.
fn take_raw_fallbacks(
    raw_plan: &pulsus_promql::QueryPlan,
    fallbacks: Vec<(SelectorId, SelectorFetchPlan)>,
    reads: Vec<Result<FetchedWithTrace, ReadError>>,
    explain: Option<&mut PlanExplain>,
    data: &mut SeriesData,
) -> Result<(), ReadError> {
    take_fallbacks(
        raw_plan,
        fallbacks,
        reads,
        &mut Vec::new(),
        &mut None,
        explain,
        data,
    )
}

/// Issue #989 step P2: a matching node's verdict statement and what its
/// row is read with: its step, its matching, the one side's name and its
/// fallbacks.
struct VerdictAsk {
    stmt: Statement,
    /// Under explain, where the node's round-2 stages go.
    stage: Option<usize>,
    t_ms: i64,
    spec: super::grouped::MatchSpec,
    one_name: String,
    fallbacks: Vec<(SelectorId, Fallback)>,
}

/// Issue #989 step P2: the evaluator's error from a verdict row.
fn verdict_error(
    spec: &super::grouped::MatchSpec,
    one_name: &str,
    row: super::grouped_rows::MatchVerdictRow,
) -> pulsus_promql::PromqlError {
    use pulsus_promql::eval::binop;
    let swapped = spec.one_is_left();
    if row.e1 == 0 {
        return match spec.grouping() {
            None => binop::one_to_one_error(),
            Some(_) => binop::group_error(),
        };
    }
    // The match group's name is the one the statement put in `sig`.
    let key_name = row
        .sig
        .iter()
        .find(|(k, _)| k == "__name__")
        .map(|(_, v)| v.clone());
    let named = |kv: Vec<(String, String)>| {
        (
            pulsus_promql::Labels::new(kv),
            Some(one_name.to_string()).filter(|n| !n.is_empty()),
        )
    };
    binop::duplicate_one_side_of(
        (pulsus_promql::Labels::new(row.sig), key_name),
        swapped,
        named(row.sample),
        named(row.duplicate),
    )
}

/// Issue #989 steps 7 and 9b-2: a pushed side's fallback, today's fetch for
/// its selector, as the inputs it is written from:
/// [`MetricsEngine::fallback_plan`] writes it only when it is sent (F6,
/// F11, F13). The node's statement already names the series, and most
/// fallbacks are never sent.
pub(super) enum Fallback {
    /// A concrete selector read raw: its naming and window.
    Raw { naming: Naming, window: (i64, i64) },
    /// A level side: its routed read.
    Routed(Box<RoutedRead>),
    /// A name-regex selector: its fan-out.
    FanOut(FanOut),
    /// A name-less selector: part 5's read by its ID statement.
    Index {
        ids: String,
        cap: u64,
        window: (i64, i64),
    },
}

impl Fallback {
    /// P3b: the cache's list this routed read names in the first form
    /// offered, ascending: the rows of the table its side may be sent as.
    /// `None` for any other fallback, whose side is sent as no table.
    fn table_pairs(&self) -> Option<&[(Fingerprint, LabelSet)]> {
        if let Fallback::Routed(routed) = self
            && let Naming::Listed(pairs) = &routed.naming
            && routed.first_form
        {
            Some(pairs)
        } else {
            None
        }
    }
}

/// Issue #989 step 9b-2: a routed read not yet written:
/// [`MetricsEngine::record_routed`] makes it, and
/// [`MetricsEngine::fallback_plan`] writes it.
pub(super) struct RoutedRead {
    place: RoutedPlace,
    /// The naming of its chosen form: the label cache's pairs, ascending,
    /// or its ID statement.
    naming: Naming,
    /// Its form counts the other routed selectors' histograms too.
    others: bool,
    /// P3b: its form is the first offered.
    first_form: bool,
}

/// Issue #989 step 9b-2: where a routed read reads, whether it is sent now
/// or recorded.
pub(super) struct RoutedPlace {
    route: super::rollup::Route,
    /// The selector's fetch window `(lo, hi]`, and its window in the
    /// routing-off plan, read with `hist_n > 0` (D9).
    window: (i64, i64),
    raw_window: (i64, i64),
    /// Issue #836: the shards its built point is taken over.
    shards: u32,
    /// Issue #989 step P9: part W's fact of its list, for its raw push should
    /// its node be kept.
    whole: bool,
}

impl RoutedPlace {
    /// Selector `id` read at `route` over `window`.
    fn of(
        id: SelectorId,
        route: &super::rollup::Route,
        window: (i64, i64),
        shards: u32,
        whole: bool,
        scope: &HistScope,
    ) -> RoutedPlace {
        RoutedPlace {
            route: route.clone(),
            window,
            raw_window: scope.raw_window(id, window),
            shards,
            whole,
        }
    }
}

impl RoutedRead {
    /// Its node is kept, so it is never sent: what a raw re-read needs, the
    /// level's route and window dropped.
    fn kept(self) -> KeptRead {
        KeptRead {
            naming: self.naming,
            raw_window: self.place.raw_window,
            whole: self.place.whole,
        }
    }
}

/// Issue #989 step 9b-2: a kept node's unsent [`RoutedRead`], as a raw push
/// or a raw re-read of its selector names its series: its naming, its raw
/// window and part W's fact.
pub(super) struct KeptRead {
    naming: Naming,
    raw_window: (i64, i64),
    whole: bool,
}

impl KeptRead {
    /// Issue #989 step P9: the naming a raw push of this selector takes,
    /// with whether its list is the metric's whole cached set (part W), which
    /// `side_form` reads of a list alone.
    fn into_naming(self) -> Recorded {
        (self.naming, self.whole, self.raw_window)
    }

    /// How the selector is read again raw.
    fn into_again(self) -> Again {
        let (named, pairs) = named_series(self.naming);
        Again {
            labels: pairs.unwrap_or_default().into_iter().collect(),
            named,
            raw_window: self.raw_window,
        }
    }
}

/// Issue #989 step 9b-3: a kept level node's records as its raw push takes
/// them, each by its selector: a join has two, any other node one. In place,
/// so the list they came in is dropped before a side is prepared.
struct KeptSides([Option<(SelectorId, Recorded)>; 2]);

impl KeptSides {
    fn of(records: Vec<(SelectorId, KeptRead)>) -> KeptSides {
        let mut records = records.into_iter();
        KeptSides(std::array::from_fn(|_| {
            records.next().map(|(id, read)| (id, read.into_naming()))
        }))
    }

    fn take(&mut self, id: SelectorId) -> Recorded {
        self.0
            .iter_mut()
            .find_map(|kept| kept.take_if(|(selector, _)| *selector == id))
            .expect("every side of a kept level node is recorded")
            .1
    }
}

/// Issue #989 step 9b-2: a recorded naming as a routed statement names it,
/// and the pairs its labels come from.
fn named_series(
    naming: Naming,
) -> (
    super::render::names::Named,
    Option<Vec<(Fingerprint, LabelSet)>>,
) {
    use super::render::names::Named;
    match naming {
        Naming::Listed(pairs) => (named_list(&pairs), Some(pairs)),
        Naming::Lookup(ids) => (Named::by_lookup(ids), None),
    }
}

/// Issue #989 step 9b-2: a routed read's series named by the list of
/// `pairs`, in their order.
fn named_list<L>(pairs: &[(Fingerprint, L)]) -> super::render::names::Named {
    let fps: Vec<FpLiteral> = pairs.iter().map(|(fp, _)| fp.sql_literal()).collect();
    super::render::names::Named::by_list(sample::render_fingerprint_list(&fps))
}

/// Issue #989 step 9b-3: a routed read's form as
/// [`MetricsEngine::choose_routed`] chose it.
struct ChosenRead {
    series: ChosenSeries,
    /// It counts the other routed selectors' histograms too.
    others: bool,
    /// P3b: it is the first offered.
    first_form: bool,
}

/// Issue #989 step 9b-3: the series a routed read's form names, told apart
/// once: by the list, whose pairs it keeps, or by its ID statement, whose
/// rows carry its labels.
enum ChosenSeries {
    Listed(super::render::names::Named, Vec<(Fingerprint, LabelSet)>),
    Lookup(String),
}

impl ChosenSeries {
    fn of(named: super::render::names::Named, pairs: Option<Vec<(Fingerprint, LabelSet)>>) -> Self {
        match named.into_lookup() {
            Ok(ids) => ChosenSeries::Lookup(ids),
            Err(list) => {
                ChosenSeries::Listed(list, pairs.expect("a list is offered with its pairs"))
            }
        }
    }

    /// Recorded for later: the list's text is written again when it is sent.
    fn naming(self) -> Naming {
        match self {
            ChosenSeries::Listed(_, pairs) => Naming::Listed(pairs),
            ChosenSeries::Lookup(ids) => Naming::Lookup(ids),
        }
    }

    /// Sent now.
    fn named(
        self,
    ) -> (
        super::render::names::Named,
        Option<Vec<(Fingerprint, LabelSet)>>,
    ) {
        match self {
            ChosenSeries::Listed(list, pairs) => (list, Some(pairs)),
            ChosenSeries::Lookup(ids) => (super::render::names::Named::by_lookup(ids), None),
        }
    }
}

/// Issue #989 step 9b-2: a fan-out not yet written: a name-regex selector's
/// groups, its IDs ascending under the 8 MiB preflight, and its window.
pub(super) struct FanOut {
    groups: Vec<MetricSeriesGroup>,
    fps: sample::FittedSet,
    window: (i64, i64),
}

impl FanOut {
    /// The one place a fan-out is refused for its series' text
    /// (`QueryTooBroad`), whether it is a read or a node's fallback.
    fn of(groups: Vec<MetricSeriesGroup>, window: (i64, i64)) -> Result<FanOut, ReadError> {
        // Group order is sorted-by-name (the resolver's contract) and
        // fingerprints are sorted within each group, so the rendered IN
        // lists — and therefore the explain trace — are deterministic.
        let mut fps: Vec<Fingerprint> = groups
            .iter()
            .flat_map(|g| g.series.iter().map(|(fp, _)| *fp))
            .collect();
        fps.sort_unstable();
        fps.dedup();
        let fps = sample::FittedSet::of(sql_literals(&fps)).map_err(ReadError::QueryTooBroad)?;
        Ok(FanOut {
            groups,
            fps,
            window,
        })
    }
}

/// Issue #989 step 9b-3: what a pushed selector is read as at stage P: its
/// own read, a join's side, staged with the node after the loop, or, staged
/// at once, its node.
#[allow(clippy::large_enum_variant)]
enum Planned<'n> {
    Read(SelectorFetchPlan),
    Side(PushSide),
    Node(NodePlan<'n>),
}

/// Issue #989 step 9b-3: a listed grouped instant's selector, read itself
/// when the node is declined: its naming, or a name-less selector's groups.
pub(super) enum OwnRead {
    Named(Naming),
    Groups(super::labels::MetricGroups),
}

/// Issue #579 part 4: a `Level` side's level. Issue #810 (D1): the
/// route's level alone, over the selector's fetch window.
pub(super) struct LevelSide {
    table: String,
    res_ms: i64,
    window: (i64, i64),
    /// Issue #836: the shard count its built point is taken over.
    shards: u32,
}

/// Issue #836, P3-cut: whether a node's level sides read and report their
/// built point: a grid of more than one point. A one-point grid (an instant
/// query's, or a one-point range request) keeps main's statement and
/// reports none. The one owner of that decision.
pub(super) fn reads_built_point(grid: super::grouped::Grid) -> bool {
    grid.points > 1
}

/// One side of a [`NodePlan`], in side order.
pub(super) struct SideSpec<'a> {
    pub(super) func: super::grouped::PushedRangeFn,
    pub(super) range_ms: i64,
    pub(super) scale: Option<f64>,
    pub(super) metric_name: &'a str,
}

/// F12: a node declined because a step of its vector match raises the
/// matching error.
const MATCHING: (&str, &str) = (
    MATCH_DECLINE,
    "issue #579 part 5: a step of the vector match raises today's matching \
     error; the node's selectors take today's route",
);

/// F6: a node declined because its window holds histogram samples.
const HISTOGRAMS: (&str, &str) = (
    "declined: HistogramSamples",
    "issue #579: the window holds histogram samples; this selector \
     takes the sample fetch",
);

/// P4b: what [`MetricsEngine::fit_node`] is given of a node, which its form
/// decides. `N` is the form's decline.
struct FitInputs<'a, N> {
    /// P4c's split rule holds: the node is declined with this record.
    split: Option<N>,
    /// The node's listed series count; `None` when a side is not listed.
    listed: Option<usize>,
    /// Step 9b-1: a listed count of 0 sends nothing, or, with a level side
    /// on a grid that reads its built point (P3-cut), declines.
    on_empty: OnEmpty<N>,
    /// Step 9b-1: the node has first forms (tries 1 and 2); `false` for a
    /// node whose one form is its last: a raw range side already in its
    /// lookup form, and a node that reads statement R.
    first_forms: bool,
    /// P4c: the literal list bytes every table-less form writes.
    lower: u64,
    conditions: &'a Conditions,
}

/// Issue #989 step 9b-3: the histogram conditions a node's first forms are
/// offered, the one rule: its own with the other listed routed selectors',
/// then, when there are others, its own alone.
struct Conditions {
    with: Option<String>,
    without: Option<String>,
    /// Another selector's condition is offered.
    droppable: bool,
}

/// A node that reads no level.
static NO_CONDITIONS: Conditions = Conditions {
    with: None,
    without: None,
    droppable: false,
};

impl Conditions {
    fn of(own: &[&str], others: &[&str]) -> Conditions {
        Conditions {
            with: super::render::routed::hist_alternatives(own, others),
            without: super::render::routed::hist_alternatives(own, &[]),
            droppable: !others.is_empty(),
        }
    }
}

impl<N> FitInputs<'_, N> {
    /// A node of `listed` series with no split rule, no level side and no
    /// other selector's condition.
    fn plain(listed: Option<usize>) -> Self {
        FitInputs {
            split: None,
            listed,
            on_empty: OnEmpty::NoStatement,
            first_forms: true,
            lower: 0,
            conditions: &NO_CONDITIONS,
        }
    }
}

/// Issue #989 step 9b-1: a staging decline's record, as explain writes
/// it. Each node kind's records are these constants, chosen by its form;
/// [`MetricsEngine::fit_node`] writes the one that applies.
struct Decline {
    stage: &'static str,
    reason: &'static str,
    note: &'static str,
}

/// Issue #989 step 9b-3: why a form's node is declined while it is staged:
/// a record, or [`Infallible`](std::convert::Infallible) for a form whose
/// last statement is accepted at any length, which nothing declines.
trait Refusal: Copy {
    fn record(self) -> &'static Decline;
}

impl Refusal for &'static Decline {
    fn record(self) -> &'static Decline {
        self
    }
}

impl Refusal for std::convert::Infallible {
    fn record(self) -> &'static Decline {
        match self {}
    }
}

/// What the fit does with a listed node whose sides list no series.
enum OnEmpty<N> {
    /// No statement, an empty answer.
    NoStatement,
    /// Declined with this record.
    Decline(N),
}

/// A node's statement and its explain note.
type Fitted = (Statement, Option<String>);

/// The explain stage of a pushed range or join node, and of a declined
/// node.
pub(super) const NODE_STAGE: &str = "pushed_aggregate";
const TOO_LARGE: &str = "declined: StatementTooLarge";

/// A range, join or level node with no form under its limit.
const NODE_TOO_LARGE: Decline = Decline {
    stage: NODE_STAGE,
    reason: TOO_LARGE,
    note: "issue #18: a statement of this node would pass the query text cap; \
           the node takes today's route",
};

/// P4c's split rule.
const NODE_SPLIT: Decline = Decline {
    stage: NODE_STAGE,
    reason: "declined: SplitListedMembers",
    note: "issue #904: the node lists too many members to push it split into \
           several statements; the node takes today's route",
};

/// P3-cut: a level side's empty list on a grid that reads its built point.
const NODE_NO_SERIES: Decline = Decline {
    stage: NODE_STAGE,
    reason: "declined: NoSeriesListed",
    note: "P3-cut: the node's sides list no series, so no statement observes \
           its levels' built point; each side takes today's route",
};

impl OnEmpty<&'static Decline> {
    /// Step 9b-3: a node that lists no series is declined when it reads a
    /// level up to its built point, which only a statement can observe.
    fn over_level(reads_built: bool) -> Self {
        if reads_built {
            OnEmpty::Decline(&NODE_NO_SERIES)
        } else {
            OnEmpty::NoStatement
        }
    }
}

/// A raw grouped instant past the text cap (issue #904 part 2).
const INSTANT_TOO_LARGE: Decline = Decline {
    stage: "grouped_push",
    reason: TOO_LARGE,
    note: "issue #549: this selector takes the sample fetch below",
};

/// Issue #989 step 9b-3: the explain stage of a grouped instant's
/// statement.
const INSTANT_STAGE: &str = "grouped_fetch";

/// Issue #989 step 9b-3: what takes a declined node's selectors' reads, one
/// call a selector.
type TakeRead<'a> = dyn FnMut(SelectorId, SelectorFetchPlan) + 'a;

/// Issue #989 step 9b-3: what a declined node's selectors read instead, not
/// yet written; one is held at a time, on the stack.
#[allow(clippy::large_enum_variant)]
enum Declined {
    /// A listed instant's selector, by its own read.
    Own {
        id: SelectorId,
        read: OwnRead,
        window: (i64, i64),
    },
    /// A level instant's selector, by its routed read.
    Routed(SelectorId, Box<RoutedRead>),
    /// Each side by its fallback.
    Sides(Sides),
}

/// Issue #989 step 9b-3: what every node is staged with: the plan its
/// selectors are of, the scope its reads are written under, and its place
/// in the plan.
#[derive(Clone, Copy)]
struct At<'e, 'q> {
    engine: &'e MetricsEngine,
    cq: &'e CompiledQuery<'q>,
    plan: &'e pulsus_promql::QueryPlan,
    scope: &'e HistScope,
    self_pos: usize,
    /// Step P9's restage of a kept node, which explains its declined sides'
    /// reads; stage P does not.
    restaged: bool,
}

/// Issue #989 steps 9b-1 and 9b-3: a node's form, as
/// [`MetricsEngine::stage_form`] stages it: everything in which one form
/// differs from another, each form's in its one impl.
trait StagedForm: Sized {
    /// Why the node may be declined while it is staged.
    type Refusal: Refusal;
    /// The explain stage of its statement.
    const STAGE: &'static str;
    /// What the fit is given. A form that gives neither this nor `last`
    /// has one statement, accepted at any length.
    fn fit(&self) -> FitInputs<'_, Self::Refusal> {
        FitInputs {
            first_forms: false,
            ..FitInputs::plain(None)
        }
    }
    /// The node with these histogram conditions.
    fn render(&self, hist_parts: Option<&str>) -> Statement;
    /// The node's last form, under its own limit, and its explain note, or
    /// the decline when it has none.
    fn last(&mut self) -> Result<Fitted, Self::Refusal> {
        Ok((self.render(None), None))
    }
    /// Under explain, what its statement reads of each selector.
    fn reads(&self, reads: &mut compile::SelectorReads);
    /// What the node's rows may decide, and what reads and follows them;
    /// `stage` is its statement's, under explain.
    fn staged(self, stage: Option<usize>) -> (Then, StagedKind);
    /// What its selectors read, declined.
    fn declined(self, why: Self::Refusal) -> Declined;
}

/// The read recorded for a grouped instant's statement: selector `selector`
/// over `(lo, hi]`, its series `ids` names.
fn grouped_read(
    self_pos: usize,
    selector: SelectorId,
    (lo, hi): (i64, i64),
    ids: &str,
) -> compile::SelectorRead {
    compile::SelectorRead {
        selector,
        pred: compile::grouped_selector_pred(&sample::window_predicate(lo, hi), ids),
        shape: compile::PqlShape::GroupedRuns { node: self_pos },
    }
}

/// The read recorded for a range or join node's raw selector, its series
/// its ID statement's.
fn range_read(
    selector: SelectorId,
    grid: super::grouped::Grid,
    range_ms: i64,
    ids_sql: &str,
) -> compile::SelectorRead {
    let (lo, hi) = super::render::grouped::range_window(grid, range_ms);
    compile::SelectorRead {
        selector,
        pred: compile::selector_pred(
            None,
            &sample::window_predicate(lo, hi),
            &sample::subquery_predicate(ids_sql),
        ),
        shape: compile::PqlShape::Samples,
    }
}

/// A staged range node with no level side: over `shape`, its one selector's
/// fallback sent only when its rows count a histogram (F6).
fn raw_range_push(shape: &super::grouped::RangeShape, fallback: Fallback) -> (Then, StagedKind) {
    let (push, drop_name) = super::shape::range_push(shape);
    let kind = StagedKind::Range {
        fallbacks: vec![(push.selector, fallback)],
        push,
        drop_name,
        again: Vec::new(),
        level_lo: None,
    };
    (Then::for_node(false), kind)
}

/// Issues #549 and #579: a grouped instant over a list, read raw: its run
/// statement, or none for a list of no series. Issue #904 part 2: past the
/// query text cap its selector takes its own read.
struct ListedInstant<'e, 'q> {
    at: At<'e, 'q>,
    push: super::grouped::GroupedPush,
    window: (i64, i64),
    own: OwnRead,
}

impl StagedForm for ListedInstant<'_, '_> {
    type Refusal = &'static Decline;
    const STAGE: &'static str = INSTANT_STAGE;

    fn fit(&self) -> FitInputs<'_, Self::Refusal> {
        FitInputs::plain(Some(self.push.fingerprints.len()))
    }
    fn render(&self, _: Option<&str>) -> Statement {
        let (lo, hi) = self.window;
        let shape =
            super::render::grouped::RunShape::of(self.push.grid, lo, hi, self.push.run_form());
        grouped_run_statement(
            self.at.cq,
            &self.at.engine.config.samples_table,
            &self.at.engine.config.hist_samples_table,
            &self.push,
            lo,
            hi,
            shape,
        )
    }
    fn last(&mut self) -> Result<Fitted, Self::Refusal> {
        Err(&INSTANT_TOO_LARGE)
    }
    fn reads(&self, reads: &mut compile::SelectorReads) {
        reads.push(grouped_read(
            self.at.self_pos,
            self.push.selector,
            self.window,
            &sample::fingerprints_predicate(&sql_literals(&self.push.fingerprints)),
        ));
    }
    fn staged(self, _: Option<usize>) -> (Then, StagedKind) {
        let kind = StagedKind::Instant {
            push: self.push,
            level: None,
        };
        (Then::NONE, kind)
    }
    fn declined(self, _: Self::Refusal) -> Declined {
        Declined::Own {
            id: self.push.selector,
            read: self.own,
            window: self.window,
        }
    }
}

/// P4b: a grouped instant over a level-routed selector's list, on a grid
/// that reads its built point; declined, its selector takes its routed read.
struct LevelInstant<'e, 'q> {
    at: At<'e, 'q>,
    push: super::grouped::GroupedPush,
    read: Box<RoutedRead>,
    /// The node's own histogram condition's length.
    lower: u64,
    conditions: Conditions,
}

impl<'e, 'q> LevelInstant<'e, 'q> {
    fn new(at: At<'e, 'q>, push: super::grouped::GroupedPush, read: Box<RoutedRead>) -> Self {
        // The node counts its own list's histograms over the selector's
        // window in the routing-off plan, as `hist_scope` writes a listed
        // routed selector's condition, and the other listed routed
        // selectors'.
        // `push.fingerprints` is in member order, ascending fingerprint for
        // one name (`assign_groups`): the list's order already.
        let list = sample::render_fingerprint_list(&sql_literals(&push.fingerprints));
        let own = super::render::routed::hist_part(
            super::render::names::Set::List(&list),
            read.place.raw_window,
        );
        let own = own.as_str();
        let others = at.scope.beside(push.selector);
        LevelInstant {
            conditions: Conditions::of(&[own], &others),
            lower: own.len() as u64,
            at,
            push,
            read,
        }
    }
}

impl StagedForm for LevelInstant<'_, '_> {
    type Refusal = &'static Decline;
    const STAGE: &'static str = INSTANT_STAGE;

    fn fit(&self) -> FitInputs<'_, Self::Refusal> {
        FitInputs {
            on_empty: OnEmpty::over_level(true),
            lower: self.lower,
            conditions: &self.conditions,
            ..FitInputs::plain(Some(self.push.fingerprints.len()))
        }
    }
    fn render(&self, hist_parts: Option<&str>) -> Statement {
        // The node reads where its routed read does.
        let place = &self.read.place;
        render::level_grouped(
            self.at.cq,
            &self.at.engine.routed_tables(&place.route.table),
            place.shards,
            hist_parts.unwrap_or_default(),
            &sql_literals(&self.push.fingerprints),
            &self.push.gids,
            self.push.grid,
            place.window,
            self.push.op,
            self.push.run_form(),
        )
    }
    fn last(&mut self) -> Result<Fitted, Self::Refusal> {
        Err(&NODE_TOO_LARGE)
    }
    /// None, as a routed read records none: its statement reads a level.
    fn reads(&self, _: &mut compile::SelectorReads) {}
    fn staged(self, stage: Option<usize>) -> (Then, StagedKind) {
        let then = Then::LEVEL_INSTANT;
        #[cfg(test)]
        let then = LEVEL_INSTANT_SET.with(std::cell::Cell::get).unwrap_or(then);
        let kind = StagedKind::Instant {
            level: Some(Box::new(LevelPart {
                selector: self.push.selector,
                lo: self.read.place.window.0,
                fallback: self.read,
                // The stage takes its note when its rows are in.
                stage,
            })),
            push: self.push,
        };
        (then, kind)
    }
    fn declined(self, _: Self::Refusal) -> Declined {
        Declined::Routed(self.push.selector, self.read)
    }
}

/// Issue #904 part 6 and P4a2: a grouped instant whose members statement R
/// reads inside its statement. On a range grid the statement's sample reads
/// are gated shut when every group has one member, and the completion then
/// sends the listed per-series read (its `Follow`). Accepted at any length.
struct MemInstant<'e, 'q, 'n> {
    at: At<'e, 'q>,
    shape: &'n super::grouped::GroupedShape,
    members: MemMembers,
    window: (i64, i64),
    /// Step 9a: decided once. On a range grid the statement's gate reads
    /// nothing when every group has one member, and the listed read follows
    /// (P4a2); the window is that read's payload.
    instant: bool,
}

impl<'e, 'q, 'n> MemInstant<'e, 'q, 'n> {
    fn new(
        at: At<'e, 'q>,
        shape: &'n super::grouped::GroupedShape,
        members: MemMembers,
        window: (i64, i64),
    ) -> Self {
        MemInstant {
            instant: super::render::grouped::is_instant(shape.grid, window.0, window.1),
            at,
            shape,
            members,
            window,
        }
    }
}

impl StagedForm for MemInstant<'_, '_, '_> {
    type Refusal = std::convert::Infallible;
    const STAGE: &'static str = INSTANT_STAGE;

    fn render(&self, _: Option<&str>) -> Statement {
        let (lo, hi) = self.window;
        let shape = self.shape;
        render::grouped_by_mem(
            self.at.cq,
            &self.at.engine.config.samples_table,
            &self.at.engine.config.hist_samples_table,
            &self.members.ids_sql,
            &self.members.r_sql,
            shape.grouping.as_ref(),
            super::grouped::by_name(shape.grouping.as_ref()),
            shape.grid,
            lo,
            hi,
            shape.op,
            self.members.cap,
            self.instant,
        )
    }
    fn reads(&self, reads: &mut compile::SelectorReads) {
        reads.push(grouped_read(
            self.at.self_pos,
            self.shape.selector,
            self.window,
            &sample::subquery_predicate(&self.members.ids_sql),
        ));
    }
    fn staged(self, _: Option<usize>) -> (Then, StagedKind) {
        let then = if self.instant {
            Then::NONE
        } else {
            Then::FOLLOW
        };
        let kind = StagedKind::Mem {
            shape: self.shape.clone(),
            cap: self.members.cap,
            window: self.window,
        };
        (then, kind)
    }
    fn declined(self, why: Self::Refusal) -> Declined {
        match why {}
    }
}

/// Issue #904 part 6: a range node over a selector with no metric name and
/// no `__name__` matcher, statement R inside its statement. Accepted at any
/// length; part 5's read is its fallback.
struct MemRange<'e, 'q, 'n> {
    at: At<'e, 'q>,
    shape: &'n super::grouped::RangeShape,
    members: IndexMembers,
    window: (i64, i64),
}

impl StagedForm for MemRange<'_, '_, '_> {
    type Refusal = std::convert::Infallible;
    const STAGE: &'static str = NODE_STAGE;

    fn render(&self, _: Option<&str>) -> Statement {
        let shape = self.shape;
        render::range_by_mem(
            self.at.cq,
            &self.at.engine.config.samples_table,
            &self.at.engine.config.hist_samples_table,
            shape.grouping.as_ref(),
            shape.grid,
            shape.range_ms,
            shape.op,
            shape.func,
            &self.members.r_sql,
            self.members.cap,
        )
    }
    fn reads(&self, reads: &mut compile::SelectorReads) {
        let shape = self.shape;
        reads.push(range_read(
            shape.selector,
            shape.grid,
            shape.range_ms,
            &self.members.ids_sql,
        ));
    }
    fn staged(self, _: Option<usize>) -> (Then, StagedKind) {
        let fallback = Fallback::Index {
            ids: self.members.ids_sql,
            cap: self.members.cap,
            window: self.window,
        };
        raw_range_push(self.shape, fallback)
    }
    fn declined(self, why: Self::Refusal) -> Declined {
        match why {}
    }
}

/// Issue #579: a range node over a raw side. Issue #904 part 3: one
/// statement over the whole grid, none when the cache lists no series.
/// Issue #989 step 7: the side's form names its series; a statement that
/// would pass the text cap is written in its lookup form, whose size does
/// not grow with the series count, accepted at any length.
struct RawRange<'e, 'q, 'n> {
    at: At<'e, 'q>,
    shape: &'n super::grouped::RangeShape,
    side: PushSide,
}

impl RawRange<'_, '_, '_> {
    fn render_as(&self, form: &super::render::names::SideForm) -> Statement {
        let shape = self.shape;
        render::range(
            self.at.cq,
            &self.at.engine.config.samples_table,
            &self.at.engine.config.hist_samples_table,
            &self.at.engine.config.labels_table,
            form,
            &self.side.ids_sql,
            shape.metric_name.as_deref(),
            shape.grouping.as_ref(),
            shape.grid,
            shape.range_ms,
            shape.op,
            shape.func,
        )
    }
}

impl StagedForm for RawRange<'_, '_, '_> {
    type Refusal = std::convert::Infallible;
    const STAGE: &'static str = NODE_STAGE;

    fn fit(&self) -> FitInputs<'_, Self::Refusal> {
        FitInputs {
            // A side already in its lookup form has no other.
            first_forms: self.side.form != super::render::names::SideForm::Lookup,
            ..FitInputs::plain(self.side.series)
        }
    }
    fn render(&self, _: Option<&str>) -> Statement {
        self.render_as(&self.side.form)
    }
    fn last(&mut self) -> Result<Fitted, Self::Refusal> {
        Ok((
            self.render_as(&super::render::names::SideForm::Lookup),
            None,
        ))
    }
    fn reads(&self, reads: &mut compile::SelectorReads) {
        let shape = self.shape;
        reads.push(range_read(
            shape.selector,
            shape.grid,
            shape.range_ms,
            &self.side.ids_sql,
        ));
    }
    fn staged(self, _: Option<usize>) -> (Then, StagedKind) {
        raw_range_push(self.shape, self.side.fallback)
    }
    fn declined(self, why: Self::Refusal) -> Declined {
        match why {}
    }
}

/// Issue #579 part 4: a range node over a rollup level, or a join, over its
/// sides; declined, each side takes its fallback.
struct Sided<'e, 'q, 'n> {
    at: At<'e, 'q>,
    form: SidedForm<'n>,
    sides: Sides,
    specs: Vec<SideSpec<'n>>,
    split: bool,
    listed: Option<usize>,
    /// P3-cut: with a level side on a grid that reads its built point, the
    /// least window start of those sides, the node's point when its scan
    /// sees no run row.
    level_lo: Option<i64>,
    lower: u64,
    conditions: Conditions,
}

impl<'e, 'q, 'n> Sided<'e, 'q, 'n> {
    fn new(at: At<'e, 'q>, form: SidedForm<'n>, node_sides: Sides) -> Self {
        let sides = node_sides.as_slice();
        let grid = form.grid();
        // Addendum r6: the node's statements count its `Level` sides'
        // series as they name them, and the other routed selectors the
        // label cache lists, those dropped from a statement that would pass
        // the text cap with them.
        let own: Vec<SelectorId> = sides.iter().map(|s| s.selector).collect();
        let own_parts = super::render::routed::hist_parts(own_hist_inputs(sides));
        let own_parts: Vec<&str> = own_parts.iter().map(String::as_str).collect();
        let others = at.scope.others(&own);
        let known_nodes: usize = sides.iter().map(|s| s.known_nodes).sum();
        let listed: Option<usize> = sides.iter().map(|s| s.series).sum();
        #[cfg(test)]
        let (known_nodes, counted_series) = match COUNT_INPUTS.with(std::cell::Cell::get) {
            Some((k, n)) => (k, Some(n)),
            None => (known_nodes, listed),
        };
        #[cfg(not(test))]
        let counted_series = listed;
        let listed_large = known_nodes > super::grouped::SPLIT_LISTED_NODES;
        // P4c: each side's literal list length where the label cache lists
        // it (`SideForm::series`, the one classifier of a side's form).
        let lists: Vec<Option<u64>> = sides
            .iter()
            .map(|s| match s.form.series(&s.ids_sql) {
                super::render::grouped::SideSeries::Known { list, .. } => Some(list.len() as u64),
                _ => None,
            })
            .collect();
        // P4c: the count stands in for `max_ast_elements`, which counts a
        // literal list as one element; a node of listed level sides on a
        // range grid is not counted (its fit is the text cap's).
        let counted = !(reads_built_point(grid) && lists.iter().all(Option::is_some));
        let split = counted
            && listed_large
            && counted_series.is_none_or(|n| {
                n.max(1).saturating_mul(grid.points as usize)
                    > super::grouped::LISTED_SPLIT_SERIES_STEPS
            });
        let level_lo = reads_built_point(grid)
            .then(|| {
                sides
                    .iter()
                    .filter_map(|s| s.level.as_ref().map(|l| l.window.0))
                    .min()
            })
            .flatten();
        Sided {
            specs: form.specs(),
            split,
            listed,
            level_lo,
            // P4c: every table-less form writes each side's list at least
            // once, so lists that reach the cap need no render of tries 1–2.
            lower: lists.iter().flatten().sum(),
            conditions: Conditions::of(&own_parts, &others),
            at,
            form,
            sides: node_sides,
        }
    }

    /// The node's statement, built by `render::node` (issue #989 step
    /// 6.3a). Issue #810: a `Level` side reads its level from the fetch
    /// window's start to the grid's end, cut at the window's end.
    fn render_sides(&self, hist_parts: Option<&str>) -> Statement {
        #[cfg(test)]
        NODE_RENDERS.with(|n| n.set(n.get() + 1));
        let config = &self.at.engine.config;
        let grid = self.form.grid();
        let grid_end = grid.start_ms + (i64::from(grid.points) - 1) * grid.step_ms;
        let node_sides: Vec<render::NodeSide<'_>> = self
            .sides
            .as_slice()
            .iter()
            .zip(&self.specs)
            .map(|(side, spec)| {
                render::NodeSide::new(
                    &side.form,
                    &side.ids_sql,
                    self.at.cq,
                    &config.samples_table,
                    &config.labels_table,
                    spec,
                    side.window,
                    side.level
                        .as_ref()
                        .map(|level| super::render::grouped::LevelRead {
                            table: &level.table,
                            res_ms: level.res_ms,
                            served: (level.window.0, grid_end.min(level.window.1)),
                            // Issue #836: on a range grid, no step after the
                            // side's built point.
                            built: reads_built_point(grid).then(|| {
                                super::render::grouped::BuiltCut {
                                    shard: render::routed::shard_expr(config.distributed),
                                    shards: level.shards,
                                }
                            }),
                            markers_hi: level.window.1,
                        }),
                )
            })
            .collect();
        render::node(
            self.at.cq,
            &self.form,
            &node_sides,
            &config.hist_samples_table,
            grid,
            &super::render::grouped::Counts { hist_parts },
        )
    }

    /// P3b, try 3: the node's statement with each side read from its
    /// external table, and its explain note; `None` unless the node is the
    /// in-cap node with its lists moved (no other selector's part offered,
    /// a grid that reads its built point, every side listed with a
    /// first-form fallback) and the text fits a request with tables.
    fn table_form(&mut self) -> Option<Fitted> {
        if self.conditions.droppable || !reads_built_point(self.form.grid()) {
            return None;
        }
        let forms: Vec<super::render::names::SideForm> = self
            .sides
            .as_slice()
            .iter()
            .enumerate()
            .map(|(i, side)| {
                side.form.to_table(
                    side.fallback.table_pairs().is_some(),
                    super::render::names::TableName::of_side(i),
                )
            })
            .collect::<Option<_>>()?;
        for (s, f) in self.sides.as_mut_slice().iter_mut().zip(forms) {
            s.form = f;
        }
        let sides = self.sides.as_slice();
        let own_parts = super::render::routed::hist_parts(own_hist_inputs(sides));
        let own: Vec<&str> = own_parts.iter().map(String::as_str).collect();
        let parts = super::render::routed::hist_alternatives(&own, &[]);
        let stmt = self.render_sides(parts.as_deref());
        #[cfg(test)]
        let stmt = match TABLE_FORM_LEN.with(std::cell::Cell::get) {
            Some(len) => stmt.padded_for_test(len),
            None => stmt,
        };
        if !self.at.engine.limits().fits_with_tables(stmt.sql()) {
            return None;
        }
        // The note names the tables the send will attach: the statement's
        // own enumeration, each with its side's listed count.
        let tables: Vec<String> = stmt
            .table_sides()
            .map(|(i, name, _)| {
                let rows = sides.get(i).and_then(|s| s.series).unwrap_or(0);
                format!("{} ({rows} rows)", name.as_str())
            })
            .collect();
        let note = format!(
            "P3b: the series lists are sent beside the statement as external tables: {}",
            tables.join(", ")
        );
        Some((stmt, Some(note)))
    }
}

impl StagedForm for Sided<'_, '_, '_> {
    type Refusal = &'static Decline;
    const STAGE: &'static str = NODE_STAGE;

    fn fit(&self) -> FitInputs<'_, Self::Refusal> {
        FitInputs {
            split: self.split.then_some(&NODE_SPLIT),
            on_empty: OnEmpty::over_level(self.level_lo.is_some()),
            lower: self.lower,
            conditions: &self.conditions,
            ..FitInputs::plain(self.listed)
        }
    }
    fn render(&self, hist_parts: Option<&str>) -> Statement {
        self.render_sides(hist_parts)
    }
    fn last(&mut self) -> Result<Fitted, Self::Refusal> {
        self.table_form().ok_or(&NODE_TOO_LARGE)
    }
    /// Its raw sides', as a routed read records none.
    fn reads(&self, reads: &mut compile::SelectorReads) {
        for (side, spec) in self.sides.as_slice().iter().zip(&self.specs) {
            if side.level.is_none() {
                reads.push(range_read(
                    side.selector,
                    self.form.grid(),
                    spec.range_ms,
                    &side.ids_sql,
                ));
            }
        }
    }
    fn staged(self, _: Option<usize>) -> (Then, StagedKind) {
        let (push, drop_name) = self.form.push();
        // Issue #989 step 9a: its continuations, from its sides, recorded
        // once.
        let then = Then::for_node(self.sides.as_slice().iter().any(|s| s.level.is_some()));
        // Addendum r6: how each `Raw` side of a node with a `Level` side is
        // read again raw, should the node keep its level answer in a query
        // found raw: by its ID statement, its rows carrying its labels
        // (step 8). A `Level` side is read again from its fallback.
        let reread = then.has(Continuation::Reread);
        let mut again = Vec::new();
        let mut fallbacks = Vec::with_capacity(self.specs.len());
        for side in self.sides {
            if reread && side.level.is_none() {
                again.push((
                    side.selector,
                    KeptRead {
                        naming: Naming::Lookup(side.ids_sql),
                        raw_window: self.at.scope.raw_window(side.selector, side.window),
                        whole: false,
                    },
                ));
            }
            fallbacks.push((side.selector, side.fallback));
        }
        let kind = StagedKind::Range {
            push,
            fallbacks,
            drop_name,
            again,
            level_lo: self.level_lo,
        };
        (then, kind)
    }
    fn declined(self, _: Self::Refusal) -> Declined {
        Declined::Sides(self.sides)
    }
}

/// Issue #989 step 9b-7: a pushed node's rows: all the evaluator answers the
/// node from.
struct NodeRows {
    self_pos: usize,
    rows: Rows,
}

/// A pushed node's rows, by their kind, and what they are read by.
enum Rows {
    /// Shape B, its runs.
    Instant {
        push: super::grouped::GroupedPush,
        runs: Vec<super::grouped::Run>,
    },
    /// Shapes A and C, read compactly (issue #989 step 1); empty when no
    /// statement was sent.
    Range {
        push: super::grouped::RangePush,
        rows: super::grouped::RangeRows,
        drop_name: bool,
    },
}

impl NodeRows {
    /// The node's answer. Its caller took every node whose own rows counted
    /// a histogram sample out ([`Fired::of`]).
    fn answer(
        self,
        cancel: &pulsus_promql::CancelToken,
    ) -> Result<(usize, pulsus_promql::PushedNode), pulsus_promql::PromqlError> {
        let node = match self.rows {
            Rows::Instant { push, runs } => {
                super::grouped::instant_node(&push, vec![runs], cancel)?
            }
            Rows::Range {
                push,
                rows,
                drop_name,
            } => match super::grouped::range_rows_node(&push, rows, drop_name, cancel)? {
                super::grouped::RangeOutcome::Node(node) => node,
                super::grouped::RangeOutcome::Histograms(_) => {
                    return Err(pulsus_promql::PromqlError::Unsupported {
                        construct: "a pushed node over histogram samples".to_string(),
                    });
                }
            },
        };
        Ok((self.self_pos, node))
    }
}

/// Issue #989 step 9b-7: a [`StagedNode`] whose rows are all read: the rows,
/// and what follows from them. The driver tells no kind of node apart.
struct NodeReply<'c> {
    node: NodeRows,
    /// The statement counted a histogram: the request turns raw.
    seen: bool,
    fired: Fired<'c>,
}

impl NodeReply<'_> {
    /// Shape B's runs, read raw: nothing counted, nothing else to read.
    fn instant(
        self_pos: usize,
        then: Then,
        push: super::grouped::GroupedPush,
        runs: Vec<super::grouped::Run>,
    ) -> Self {
        NodeReply::of_instant(self_pos, then, push, runs, false, None, AtLevel::default())
    }

    /// Shape B's runs: the one count is both the node's own and what the
    /// request turns raw on (`seen`), there is no match, and `side`, its
    /// selector's unsent read, is its only one, so no raw side's record.
    fn of_instant(
        self_pos: usize,
        then: Then,
        push: super::grouped::GroupedPush,
        runs: Vec<super::grouped::Run>,
        seen: bool,
        side: Option<(SelectorId, Fallback)>,
        level: AtLevel,
    ) -> Self {
        NodeReply {
            node: NodeRows {
                self_pos,
                rows: Rows::Instant { push, runs },
            },
            seen,
            fired: Fired::of(then, seen, None, side, Vec::new(), level),
        }
    }
}

/// Issue #989 step 9b-7: what a staged node's statement came back as.
enum Sent<'c> {
    Reply(NodeReply<'c>),
    Follow(FollowUp),
}

/// P4a2: a statement-R-fed node whose first statement showed one member a
/// group on a range grid: its listed per-series read over `window` is still
/// to be sent ([`MetricsEngine::follow_listed`]), and gives its runs.
struct FollowUp {
    self_pos: usize,
    then: Then,
    push: super::grouped::GroupedPush,
    window: (i64, i64),
    /// Step 9a: its form, established by [`mem_result`] from the first
    /// statement's counts.
    shape: super::render::grouped::RunShape,
}

/// The nodes a listed read is still to be sent for, in their order.
fn follow_ups<'a>(sent: &'a [Result<Sent<'_>, ReadError>]) -> impl Iterator<Item = &'a FollowUp> {
    sent.iter().filter_map(|r| match r {
        Ok(Sent::Follow(f)) => Some(f),
        _ => None,
    })
}

/// Issue #989 step 9a: an explicit-match join, classified once, in
/// [`MatchJoin::of`], and handed to the verdict path with its rows.
#[derive(Clone, Copy)]
struct MatchJoin<'c> {
    shape: &'c super::grouped::JoinShape,
    spec: &'c super::grouped::MatchSpec,
}

impl<'c> MatchJoin<'c> {
    /// `node`'s, when it is a join with an explicit match.
    fn of(node: &'c super::grouped::PushShape) -> Option<Self> {
        let super::grouped::PushKind::Join(shape) = &node.kind else {
            return None;
        };
        let spec = shape.matching.as_ref()?;
        Some(MatchJoin { shape, spec })
    }
}

/// Issue #989 step 9a: what a pushed node's rows fired, with what each
/// outcome needs (step 9b-7).
enum Fired<'c> {
    /// None: the node keeps its answer.
    Kept {
        /// Of a node answered at a level, how each selector is read again,
        /// should the request turn raw.
        again: Option<Vec<(SelectorId, KeptRead)>>,
        level: AtLevel,
    },
    /// The node is discarded and its selectors read instead.
    Declined {
        reason: Reason<'c>,
        sides: Vec<(SelectorId, Fallback)>,
    },
}

/// Why a node's rows discard it.
#[derive(Clone, Copy)]
enum Reason<'c> {
    /// F6: its own sides hold histograms.
    Histograms,
    /// F12: the match sentinel's first bad step, and the node's join, which
    /// its verdict is asked for.
    Matched(u32, MatchJoin<'c>),
}

impl Reason<'_> {
    /// The discarded node's stage: the decline, and its note.
    fn stage(self, explain: &mut PlanExplain) {
        let (declined, note) = match self {
            Reason::Histograms => HISTOGRAMS,
            Reason::Matched(..) => MATCHING,
        };
        explain.push(NODE_STAGE, declined.to_string(), Some(note.to_string()));
    }
}

/// Issue #989 step 9b-7: what a level's answer says beside its rows, told
/// when the node is kept.
#[derive(Default)]
struct AtLevel {
    /// P3-cut: the built point the statement observed.
    built: Option<i64>,
    /// Under explain, the node's stage and what the level served.
    note: Option<(usize, String)>,
}

impl<'c> Fired<'c> {
    /// Issue #989 step 9a: the one decision of what a node's rows fire, made
    /// where they are read, by what its continuations allow: F6 on its `own`
    /// histogram count, before the match sentinel, `bad` (P2 D6). `sides`
    /// are its selectors' unsent reads and `again` its raw sides' records.
    fn of(
        then: Then,
        own: bool,
        bad: Option<(u32, MatchJoin<'c>)>,
        sides: impl IntoIterator<Item = (SelectorId, Fallback), IntoIter: ExactSizeIterator>,
        mut again: Vec<(SelectorId, KeptRead)>,
        level: AtLevel,
    ) -> Self {
        let reason = if own && then.has(Continuation::Histograms) {
            Some(Reason::Histograms)
        } else {
            bad.map(|(at, join)| Reason::Matched(at, join))
        };
        if let Some(reason) = reason {
            return Fired::Declined {
                reason,
                sides: sides.into_iter().collect(),
            };
        }
        if !then.has(Continuation::Reread) {
            return Fired::Kept { again: None, level };
        }
        // Step 9b-2: its level sides' unsent reads as they are; what they
        // become is decided only if the request turns raw.
        let sides = sides.into_iter();
        again.reserve_exact(sides.len());
        for (selector, side) in sides {
            if let Fallback::Routed(read) = side {
                again.push((selector, read.kept()));
            }
        }
        Fired::Kept {
            again: Some(again),
            level,
        }
    }
}

/// Issue #989 step 9a (6.4a): a phase of the executor's statements,
/// checked by [`MetricsEngine::check_phase`] before any of it is sent.
enum Phase<'p> {
    /// Every fetch plan's statements, every staged node's own (the compiled
    /// query's), and the merged read.
    Read {
        plans: &'p [SelectorFetchPlan],
        together: Option<&'p Statement>,
    },
    /// P4a2: the listed reads that follow.
    Follow(&'p [Option<Statement>]),
    /// P2: a round's fallback reads and verdicts.
    Round {
        fallbacks: &'p [(SelectorId, SelectorFetchPlan)],
        verdicts: &'p [VerdictAsk],
    },
    /// Issue #989 step P9: the raw pushes (the compiled query's staged
    /// nodes) and the fallbacks of the nodes declined at their staging.
    RawPush {
        fallbacks: &'p [(SelectorId, SelectorFetchPlan)],
    },
    /// D9: the raw re-reads, each built, checked and dropped in turn, so
    /// no second list is held.
    Reread {
        plan: &'p pulsus_promql::QueryPlan,
        again: &'p [(SelectorId, Again)],
    },
}

/// A selector's fully pre-built fetch plan — built once, synchronously, in
/// `query_inner`'s phase-1 loop (so the actual generated SQL is available
/// for `X-Pulsus-Explain`, code review round 1 finding 5), then executed
/// in phase 2 without re-deriving anything.
enum SelectorFetchPlan {
    /// Cache-hit path (#835 addendum): one paired statement over the whole
    /// ascending list ([`listed_statements`]), or, past the text limit, one
    /// per 500-fingerprint chunk; plus the labels the cache already
    /// resolved.
    Chunks {
        sqls: Vec<Statement>,
        labels_by_fp: HashMap<Fingerprint, LabelSet>,
        /// The read's `(lower_excl, upper_incl)`; issue #904 part 4 merges
        /// reads by it.
        window: (i64, i64),
    },
    /// `SqlFallback` path: the nested-subquery read, its float and
    /// histogram parts and, issue #904 part 5, its series' labels in one
    /// statement ([`sample::labelled_paired_fetch`]).
    Fallback {
        sql: Statement,
        /// Issue #82: `Some(max_info_series)` for an `info_family`
        /// selector, whose statement checks the cap before it reads a
        /// sample (issue #904 part 5); more label rows than the cap is
        /// `InfoCardinality`.
        info: bool,
    },
    /// Issue #85 (M6-08c): the name-less/regex-`__name__` fan-out — one
    /// `fingerprint IN (…)` read over every resolved series ID, each ID's
    /// name and labels pre-resolved (an ID names one series, issue #623),
    /// its float and histogram parts in one statement, or today's two past
    /// the text limit (#835 addendum). Labels are never fabricated empty —
    /// see [`group_multi_rows`].
    ///
    /// Issue #635 part 3: `nested` when the read takes the IDs by
    /// statement 1 as a sub-query rather than a literal list — it then
    /// runs with [`series_read_settings`].
    Multi {
        sql: MultiSql,
        labels_by: HashMap<Fingerprint, (String, LabelSet)>,
        /// The read's `(lower_excl, upper_incl)`; issue #904 part 4 merges
        /// reads by it.
        window: (i64, i64),
    },
    /// Issue #904 part 5: a selector with no metric name, its samples and
    /// its series' names and labels in one statement.
    Nameless {
        sql: Statement,
        cap: u64,
        info: bool,
    },
    /// Provably-empty selection with no fetch at all: a concrete-name
    /// selector whose `name_matchers` exclude its own name (issue #85),
    /// or a fan-out that matched zero metric names.
    Empty,
    /// Issue #18 part B: a selector a rollup level serves, its float
    /// series read from the levels and raw (plan section 4), its
    /// histogram series by today's histogram statements.
    Rollup(Box<RollupFetch>),
}

/// Issue #18 follow-up, R4: how a routed selector's series are known,
/// however the label cache resolved them: the cache's list, with the ID
/// statement `ids` gives for it, or the fallback's series statement.
fn rollup_series(naming: Naming, ids: impl FnOnce() -> String) -> RollupSeries {
    match naming {
        Naming::Listed(mut pairs) => {
            super::render::names::ascending(&mut pairs);
            RollupSeries {
                pairs: Some(pairs),
                ids: ids(),
            }
        }
        Naming::Lookup(ids) => RollupSeries { pairs: None, ids },
    }
}

/// Issue #18 follow-up, R4: a routed selector's series as its statement may
/// name them.
#[derive(Debug, PartialEq)]
struct RollupSeries {
    /// From the label cache, ascending by series ID; `None` when it could
    /// not answer.
    pairs: Option<Vec<(Fingerprint, LabelSet)>>,
    /// The series-ID statement: for a selector the cache could not answer,
    /// the series and their labels are read by it before the levels.
    ids: String,
}

/// Addendum r6, issue #983: the node's own histogram parts' inputs, each
/// level side's set as the statement names it and its raw window. P3b: the
/// one choice, for tries 1–2 and for the table form; `render` writes them.
fn own_hist_inputs<'a>(
    sides: &'a [PushSide],
) -> impl Iterator<Item = (super::render::names::Set<'a>, (i64, i64))> + 'a {
    sides.iter().filter_map(|s| match &s.fallback {
        Fallback::Routed(r) => Some((s.form.count_set(&s.ids_sql), r.place.raw_window)),
        _ => None,
    })
}

/// P3b: the external tables of `stmt`'s table sides, in written side
/// order, each from its side's fallback pairs (ascending by fingerprint,
/// rank its 1-based position, what `arrayEnumerate` over the ascending
/// list gives); labels as [`super::render::names::member_projection`]
/// says, `''` for none. Empty, and allocating nothing, for a statement with
/// no table side.
fn node_tables(
    stmt: &Statement,
    push: &super::grouped::RangePush,
    fallbacks: &[(SelectorId, Fallback)],
) -> Vec<clickhouse::query::ExternalTable> {
    use super::render::names::{FormKind, Projection, member_projection};
    let mut out = Vec::with_capacity(2);
    for (i, name, once) in stmt.table_sides() {
        let pairs = fallbacks
            .get(i)
            .and_then(|(_, f)| f.table_pairs())
            .expect("a table side's list, which its form required");
        let kind = if once {
            FormKind::ListedOnce
        } else {
            FormKind::Listed
        };
        let projection = member_projection(kind, push.grouping.as_ref(), true);
        let mut json = String::new();
        let mut ends: Vec<u32> = Vec::with_capacity(pairs.len());
        for (_, labels) in pairs {
            match projection {
                Projection::None => {}
                Projection::All => super::render::grouped::member_json(labels, None, &mut json),
                Projection::Keep(keep) => {
                    super::render::grouped::member_json(labels, Some(keep), &mut json)
                }
            }
            ends.push(json.len() as u32);
        }
        let rows = || {
            pairs.iter().enumerate().map(|(j, (fp, _))| {
                let start = if j == 0 { 0 } else { ends[j - 1] as usize };
                (
                    pulsus_recent::wire::raw(*fp),
                    j as u64 + 1,
                    &json[start..ends[j] as usize],
                )
            })
        };
        let table = pulsus_clickhouse::id_table::encode(rows);
        drop(ends);
        drop(json);
        let table = table.into_table(name.as_str().to_string());
        out.push(table);
    }
    out
}

/// Issue #810 (D11): a routed selector's one statement, decided in phase 1.
struct RollupFetch {
    route: super::rollup::Route,
    /// The label cache's series, ascending, held only when the statement's
    /// labels come from them.
    pairs: Option<Vec<(Fingerprint, LabelSet)>>,
    /// Issue #989 step 6.2b: the form the statement named its series in:
    /// the cache's list or the selector's ID statement.
    named: super::render::names::Named,
    sql: Statement,
    /// The selector's fetch window `(lo, hi]`.
    window: (i64, i64),
    /// Its window in the routing-off plan, read with `hist_n > 0` (D9).
    raw_window: (i64, i64),
    /// Issue #836: the shards its built point is taken over.
    shards: u32,
}

impl RollupFetch {
    /// A routed read's plan at `place`, its series named and labelled.
    fn of(
        place: RoutedPlace,
        (named, pairs): (
            super::render::names::Named,
            Option<Vec<(Fingerprint, LabelSet)>>,
        ),
        sql: Statement,
    ) -> Self {
        let RoutedPlace {
            route,
            window,
            raw_window,
            shards,
            whole: _,
        } = place;
        RollupFetch {
            shards,
            route,
            pairs,
            named,
            // Issue #989 step 9a: a level answer is read again raw.
            sql: sql.deciding(Then::ROUTED),
            window,
            raw_window,
        }
    }
}

impl SelectorFetchPlan {
    /// Issue #989 step 6.4a: the plan's statements, in place.
    fn statements(&self) -> impl Iterator<Item = &Statement> {
        let (many, one, two): (&[Statement], Option<&Statement>, Option<&Statement>) = match self {
            SelectorFetchPlan::Chunks { sqls, .. } => (sqls, None, None),
            SelectorFetchPlan::Fallback { sql, .. } | SelectorFetchPlan::Nameless { sql, .. } => {
                (&[], Some(sql), None)
            }
            SelectorFetchPlan::Multi {
                sql: MultiSql::One(sql),
                ..
            } => (&[], Some(sql), None),
            SelectorFetchPlan::Multi {
                sql: MultiSql::Two { sql, hist_sql },
                ..
            } => (&[], Some(sql), Some(hist_sql)),
            SelectorFetchPlan::Rollup(rollup) => (&[], Some(&rollup.sql), None),
            SelectorFetchPlan::Empty => (&[], None, None),
        };
        many.iter().chain(one).chain(two)
    }
}

/// Addendum r6: how a selector whose read returned level rows, in a query
/// found raw, is read again raw: in the form its read took, by the label
/// cache's list or by its ID statement.
pub(super) struct Again {
    /// The series' labels the read had.
    labels: HashMap<Fingerprint, LabelSet>,
    /// The form the read took, which the re-read takes too.
    named: super::render::names::Named,
    /// Its window in the routing-off plan.
    raw_window: (i64, i64),
}

/// Issue #810 (D11): a routed statement's series labels, from where its
/// form says (issue #989 step 6.2b): from the list, the labels `given`; from
/// the rows, `given` and each labels-arm row's labels where its series has
/// none.
fn routed_labels(
    rows: &[super::rollup::RoutedRow],
    from: LabelSource,
    mut given: HashMap<Fingerprint, LabelSet>,
) -> HashMap<Fingerprint, LabelSet> {
    match from {
        // A routed statement's labels come from its list or its rows; the
        // carriers' own sources hold theirs already.
        LabelSource::List | LabelSource::Groups | LabelSource::PerRead => given,
        LabelSource::Rows => {
            for r in rows.iter().filter(|r| super::rollup::routed_is_labels(r)) {
                given.entry(r.fingerprint).or_insert_with(|| {
                    crate::canonical_labels::parse_canonical_label_set(&r.labels)
                });
            }
            given
        }
    }
}

/// Issue #810 (D9): a routed statement's raw arms as series: its floats
/// (arm 3) and native histograms (arm 1).
fn raw_routed_series(
    rows: &[super::rollup::RoutedRow],
    labels: &HashMap<Fingerprint, LabelSet>,
    metric_name: &str,
) -> Result<Vec<FetchedSeries>, ReadError> {
    let floats: Vec<SampleRow> = rows
        .iter()
        .filter(|r| super::rollup::routed_is_raw_float(r))
        .map(|r| SampleRow {
            fingerprint: r.fingerprint,
            unix_milli: r.t,
            value: r.last,
        })
        .collect();
    let hists: Vec<HistSampleRow> = rows
        .iter()
        .filter(|r| super::rollup::routed_is_raw_hist(r))
        .filter_map(|row| {
            row.h.first().map(|hist| HistSampleRow {
                fingerprint: row.fingerprint,
                unix_milli: row.t,
                schema: hist.schema,
                zero_threshold: hist.zero_threshold,
                zero_count: hist.zero_count,
                count: hist.count,
                sum: hist.sum,
                pos_span_offsets: hist.pos_span_offsets.clone(),
                pos_span_lengths: hist.pos_span_lengths.clone(),
                pos_bucket_deltas: hist.pos_bucket_deltas.clone(),
                neg_span_offsets: hist.neg_span_offsets.clone(),
                neg_span_lengths: hist.neg_span_lengths.clone(),
                neg_bucket_deltas: hist.neg_bucket_deltas.clone(),
                custom_values: hist.custom_values.clone(),
                counter_reset_hint: hist.counter_reset_hint,
            })
        })
        .collect();
    group_merged_rows(floats, hists, labels, metric_name)
}

/// Issue #18 part B: what a routed selector's fetch read, for explain.
pub(super) struct RollupTrace {
    /// The first chunk's pieces, `(statement, note)`, in time order.
    stages: Vec<(String, String)>,
    /// A kept level row produced at least one pseudo-sample, in any
    /// chunk.
    served_from_level: bool,
    /// Addendum r6: the read returned level rows; how it is read again raw
    /// should the query turn out raw.
    again: Option<Box<Again>>,
    /// Issue #836: the read's built point, from the run rows its level
    /// scan returned: no step after it is answered.
    built: Option<i64>,
}

/// A selector's fetched series and, for a routed selector, its trace.
type FetchedWithTrace = (Vec<FetchedSeries>, Option<RollupTrace>);

/// The order the fan-out answered in before issue #623, when its rows
/// arrived by name: sorted names, then ascending IDs.
fn sort_fan_out(series: &mut [FetchedSeries]) {
    series.sort_by(|a, b| {
        (a.metric_name.as_deref(), a.fingerprint).cmp(&(b.metric_name.as_deref(), b.fingerprint))
    });
}

/// Issue #989 step 9b-2: a routed or pushed selector's metric name, for its
/// ID statement and its routed read; these are staged for a name only.
fn read_name(sel: &SelectorSpec) -> &str {
    sel.metric_name.as_deref().unwrap_or("")
}

/// The concrete metric name a [`SelectorFetchPlan::Chunks`]/`Fallback`
/// plan was built for. Those variants are only ever built on the
/// `Some(metric_name)` branch of `query_inner`, so the `None` arm is a
/// documented impossibility kept as a descriptive error (never a panic).
fn concrete_name(sel: &SelectorSpec) -> Result<&str, ReadError> {
    sel.metric_name
        .as_deref()
        .ok_or_else(|| ReadError::NamelessSelectorUnresolvable {
            reason: "internal: a Chunks/Fallback fetch plan was built for a name-less \
                     selector (query_inner routes those to the Multi plan)"
                .to_string(),
        })
}

/// Issue #93 (finding 2): runs `pulsus_promql::evaluate` on the blocking
/// pool so its CPU-bound, multi-hundred-ms-at-scale work cannot stall a
/// tokio reactor worker. `plan`/`data` are owned + `Send + 'static` and
/// moved into the closure; the caller has already drained every
/// `ChRowStream` so no pooled-connection lease crosses this offload. The
/// sole reachable `JoinError` is a panic in `evaluate` (we own and directly
/// await the handle, never cancel), re-raised verbatim to preserve
/// panic-on-bug behavior — no new `ReadError` variant. Extracted so the
/// reactor-non-starvation gate (`tests::offloaded_evaluate_does_not_starve_
/// the_reactor`) exercises this exact code path.
///
/// Issue #101: the offload runs through `gate.run_blocking`, so the eval
/// holds an [`crate::eval_gate::EvalGate`] permit for the whole blocking
/// closure — bounding concurrent CPU-bound evals (including disconnected-
/// client evals tokio will not cancel).
///
/// The eval body is a closure parameter (`eval`), not hard-wired: production
/// passes [`pulsus_promql::evaluate_cancellable`] (a zero-sized fn item — no
/// runtime cost, no hot-path instrumentation), while tests can inject an
/// eval-equivalent closure that observes concurrency *inside* the offloaded
/// blocking task. This is the only deterministic way to gate the "permit is
/// held for the DURATION of the blocking eval" property through this exact
/// function (the gate view alone cannot see it: a regression that dropped
/// the permit before `spawn_blocking` would make the gate look *idle* while
/// N+k evals ran, so the over-admission must be counted at the eval itself).
///
/// Issue #93: tokio does not cancel a running `spawn_blocking` when its
/// awaiter is dropped (client disconnect, or the server's request-deadline layer
/// firing first) — the CPU-bound eval would otherwise burn a full
/// evaluation for a caller already gone. `flag`/`token` are a fresh
/// per-call pair: `token` rides into the blocking closure via `eval`'s
/// `CancelToken` parameter, and `_guard` — held in THIS async frame, across
/// the `.await` — sets `flag` on drop, whether that drop is the normal
/// return or the future being dropped mid-`.await`. Either way the
/// blocking closure observes the flag at its next eval-loop checkpoint and
/// bails with `PromqlError::Cancelled`.
pub(super) async fn evaluate_offloaded<F>(
    gate: &crate::eval_gate::EvalGate,
    plan: pulsus_promql::QueryPlan,
    data: pulsus_promql::SeriesData,
    eval: F,
) -> Result<(pulsus_promql::QueryValue, pulsus_promql::Annotations), ReadError>
where
    F: FnOnce(
            &pulsus_promql::QueryPlan,
            &pulsus_promql::SeriesData,
            pulsus_promql::CancelToken,
        ) -> Result<
            (pulsus_promql::QueryValue, pulsus_promql::Annotations),
            pulsus_promql::PromqlError,
        > + Send
        + 'static,
{
    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let token = pulsus_promql::CancelToken::new(std::sync::Arc::clone(&flag));
    let _guard = CancelOnDrop(flag);
    match gate.run_blocking(move || eval(&plan, &data, token)).await {
        Ok(res) => Ok(res?),
        Err(join) => std::panic::resume_unwind(join.into_panic()),
    }
}

/// Builds every pushed node's answer on the blocking pool behind the
/// shared [`crate::eval_gate::EvalGate`], cancellable when this frame is
/// dropped (code review round 1 on issue #549).
///
/// This is [`evaluate_offloaded`] for the pushed nodes, and deliberately
/// the same shape rather than a second mechanism: the same gate bounds
/// in-flight and queued work, the same [`CancelOnDrop`] guard fires when
/// a disconnected or timed-out client's frame is dropped, the same
/// `PromqlError::Cancelled` reaches the client as `503` `timeout`, and a
/// panic is re-raised rather than turned into a domain error. The work is
/// not free: a shape-B run is EXPANDED into the grid points it covers.
///
/// The rows are moved in because `spawn_blocking` needs `Send +
/// 'static`; they are owned data with no pooled connection lease.
async fn nodes_offloaded(
    gate: &crate::eval_gate::EvalGate,
    nodes: Vec<NodeRows>,
) -> Result<Vec<(usize, pulsus_promql::PushedNode)>, ReadError> {
    let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let token = pulsus_promql::CancelToken::new(std::sync::Arc::clone(&flag));
    let _guard = CancelOnDrop(flag);
    let run = move || -> Result<_, pulsus_promql::PromqlError> {
        let mut out = Vec::with_capacity(nodes.len());
        for node in nodes {
            out.push(node.answer(&token)?);
        }
        Ok(out)
    };
    match gate.run_blocking(run).await {
        Ok(res) => Ok(res?),
        Err(join) => std::panic::resume_unwind(join.into_panic()),
    }
}

/// Sets its flag on drop (issue #93) — armed in [`evaluate_offloaded`]'s
/// async frame across the `.await`, so dropping that frame (client
/// disconnect / request timeout) signals the still-running `spawn_blocking`
/// closure to bail at its next [`pulsus_promql::CancelToken`] checkpoint.
/// Fires on the happy path too: harmless, since the flag is a fresh
/// per-call `Arc` the closure has already finished with by the time this
/// drops, and `Relaxed` stores cost one atomic write, never inside a loop.
struct CancelOnDrop(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
thread_local! {
    /// TEST SEAM (issue #904 part 4): how many reads' series
    /// [`merged_listed_read`] has collected and sorted on this thread.
    static LISTS_COLLECTED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Issue #904 part 4: the most listed reads one statement carries, one bit
/// each of a series' `UInt64` mask.
const MAX_MERGED_READS: usize = 64;

/// Issue #904 part 4: a request's listed reads as one statement — each
/// part's selector and [`sample::paired_fetch_merged`]'s text — or
/// `None` when the request is sent as today: a node is staged, with a
/// statement or not, a read is not one listed statement (`Empty` reads and
/// listed reads with no series are left out), fewer than 2 or more than
/// [`MAX_MERGED_READS`] reads remain, or the text reaches `cap`.
fn merged_listed_read(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_table: &str,
    plans: &[SelectorFetchPlan],
    cap: u64,
) -> Option<(Vec<SelectorId>, Statement)> {
    if !cq.nodes.is_empty() {
        return None;
    }
    // Which reads merge, decided before any series is touched: a request
    // that sends as today pays nothing here.
    let mut selectors: Vec<SelectorId> = Vec::new();
    for (selector, plan) in plans.iter().enumerate() {
        match plan {
            SelectorFetchPlan::Empty => continue,
            SelectorFetchPlan::Chunks { sqls, .. } if sqls.is_empty() => continue,
            SelectorFetchPlan::Chunks { sqls, .. } if sqls.len() == 1 => {}
            // Issue #989 step 6.3a: a fan-out read of one statement naming
            // its IDs as a literal list, by the statement's own facts.
            SelectorFetchPlan::Multi {
                sql: MultiSql::One(one),
                ..
            } if one.shape() == ReadShape::Samples
                && one.form() == render::Forms::One(super::render::names::Form::Inline) => {}
            _ => return None,
        }
        selectors.push(selector);
        if selectors.len() > MAX_MERGED_READS {
            return None;
        }
    }
    if selectors.len() < 2 {
        return None;
    }
    let mut lists: Vec<(Vec<FpLiteral>, (i64, i64))> = Vec::with_capacity(selectors.len());
    for &selector in &selectors {
        let (mut fps, window): (Vec<Fingerprint>, (i64, i64)) = match &plans[selector] {
            SelectorFetchPlan::Chunks {
                labels_by_fp,
                window,
                ..
            } => (labels_by_fp.keys().copied().collect(), *window),
            SelectorFetchPlan::Multi {
                labels_by, window, ..
            } => (labels_by.keys().copied().collect(), *window),
            _ => return None,
        };
        #[cfg(test)]
        LISTS_COLLECTED.with(|n| n.set(n.get() + 1));
        fps.sort_unstable();
        lists.push((sql_literals(&fps), window));
    }
    let parts: Vec<sample::PairedPart<'_>> = lists
        .iter()
        .map(|(fps, (lower_excl_ms, upper_incl_ms))| sample::PairedPart {
            fps,
            lower_excl_ms: *lower_excl_ms,
            upper_incl_ms: *upper_incl_ms,
        })
        .collect();
    let sql = render::paired_merged(cq, samples_table, hist_table, &parts);
    fits_text(sql.sql(), cap).then_some((selectors, sql))
}

/// Whether `sql` is under the dispatcher's text limit `cap`, measured over
/// its escaped text as the dispatcher measures it.
pub(super) fn fits_text(sql: &str, cap: u64) -> bool {
    crate::querytext::fits_len(text_len(format_args!("{sql}")), cap)
}

/// Issue #989 step 9b-2: the one measure of a statement against the text
/// limit: its escaped length, of a text built or only counted.
pub(super) fn text_len(text: std::fmt::Arguments<'_>) -> u64 {
    struct Len(u64);
    impl std::fmt::Write for Len {
        fn write_str(&mut self, piece: &str) -> std::fmt::Result {
            self.0 += crate::logql::exec::escaped_len(piece) as u64;
            Ok(())
        }
    }
    let mut len = Len(0);
    // `Len` never fails, so neither does the text's own formatting.
    let _ = std::fmt::write(&mut len, text);
    len.0
}

/// Issue #904 part 5: what [`MetricsEngine::read_labelled`] read: the
/// sample rows and each series' label text.
struct Labelled {
    paired: Vec<PairedSampleRow>,
    /// Each series' name (empty for a concrete-name read) and labels,
    /// parsed as its row arrived.
    labels: Vec<(Fingerprint, String, LabelSet)>,
    /// `info()`'s series-ID count, from the guarded statement's `arm` 4
    /// row; `None` when the statement has no such row.
    ids_seen: Option<u64>,
}

/// P4a2: where a statement-R-fed shape B node's members come from: the
/// ID statement, statement R, and the cap (`None`: a concrete lookup,
/// which has none).
pub(super) struct MemMembers {
    ids_sql: String,
    r_sql: String,
    cap: Option<u64>,
}

/// Issue #904 part 6 and P4a2: a name-less node's members, read from the
/// label index: [`MetricsEngine::mem_of_index`]'s, for either grid.
pub(super) struct IndexMembers {
    ids_sql: String,
    r_sql: String,
    cap: u64,
}

impl From<IndexMembers> for MemMembers {
    fn from(members: IndexMembers) -> Self {
        MemMembers {
            ids_sql: members.ids_sql,
            r_sql: members.r_sql,
            cap: Some(members.cap),
        }
    }
}

/// P4a2: each pushed node's reply after the follow-ups: a node owed a listed
/// read takes its runs, one a follow-up, in their order; every other reply is
/// as it was.
fn follow_results<'c>(
    sent: Vec<Result<Sent<'c>, ReadError>>,
    runs: Vec<Result<Vec<super::grouped::Run>, ReadError>>,
) -> Vec<Result<NodeReply<'c>, ReadError>> {
    let mut runs = runs.into_iter();
    sent.into_iter()
        .map(|result| match result? {
            Sent::Reply(reply) => Ok(reply),
            Sent::Follow(f) => {
                let runs = runs.next().expect("a follow-up's runs")?;
                Ok(NodeReply::instant(f.self_pos, f.then, f.push, runs))
            }
        })
        .collect()
}

/// Issue #904 part 6 and P4a2: a statement-R-fed node's result from its
/// statement's read: on a range grid of one member a group, the listed
/// read that follows over the window; else the statement's runs.
fn mem_result(
    self_pos: usize,
    shape: &super::grouped::GroupedShape,
    read: MemRead,
    window: (i64, i64),
    then: Then,
) -> Result<Sent<'static>, ReadError> {
    use super::grouped::RunForm;
    let MemRead {
        series_n,
        groups_n,
        keys_json,
        ids_json,
        runs,
    } = read;
    let form = RunForm::of(
        usize::try_from(series_n).unwrap_or(usize::MAX),
        usize::try_from(groups_n).unwrap_or(usize::MAX),
    );
    match (form, then.has(Continuation::Follow)) {
        (RunForm::PerSeries, true) => {
            drop(runs);
            let (push, _) =
                super::grouped::push_from_mem(shape, &keys_json, ids_json.as_deref(), Vec::new())
                    .map_err(ReadError::Promql)?;
            Ok(Sent::Follow(FollowUp {
                self_pos,
                then,
                push,
                window,
                shape: super::render::grouped::RunShape::range(form),
            }))
        }
        _ => {
            let (push, runs) = super::grouped::push_from_mem(shape, &keys_json, None, runs)
                .map_err(ReadError::Promql)?;
            Ok(Sent::Reply(NodeReply::instant(self_pos, then, push, runs)))
        }
    }
}

/// Issue #904 part 6: what a statement-R-fed shape-B statement
/// ([`super::render::grouped::grouped_fetch_by_mem`]) read: the group keys,
/// `toJSONString(keys)`, and each run as `(gid, gi_start, gi_end, agg,
/// flags)`.
struct MemRead {
    series_n: u64,
    groups_n: u64,
    keys_json: String,
    /// P4a2: the members' IDs in gid order, when the statement returned
    /// them (one member a group, on a range grid).
    ids_json: Option<String>,
    runs: Vec<(u32, u32, u32, f64, u8)>,
}

/// Today's `OverCardinality` for `matched` series past `cap`: the one check
/// of a reply's series, a node's count and its fallback's labels alike.
fn within_cardinality(matched: u64, cap: u64) -> Result<(), ReadError> {
    if super::charge::within_cap(matched, cap) {
        return Ok(());
    }
    Err(ReadError::NamelessSelectorUnresolvable {
        reason: format!(
            "{:?}",
            super::labels::FallbackReason::OverCardinality {
                matched: usize::try_from(matched).unwrap_or(usize::MAX),
                cap,
            }
        ),
    })
}

/// The error of a statement that returned no sentinel row.
fn no_sentinel() -> ReadError {
    ReadError::NamelessSelectorUnresolvable {
        reason: "issue #904 part 6: the pushed statement returned no series count".into(),
    }
}

/// Issue #904 part 6 (D3): a statement-R-fed shape-B statement's rows,
/// stored one at a time as they arrive, by the class `mem_runs_class` gave
/// each (issue #989 step 5.1: its charge is the statement's `MemRuns`
/// rule): the sentinel's counts and key text, and each run with its group
/// index still in the `fingerprint` column.
#[derive(Default)]
struct MemRunsRead {
    /// The sentinel's `(series_n, groups_n, keys text, IDs text)`.
    sentinel: Option<(u64, u64, String, Option<String>)>,
    /// Each run with its group index still in the `fingerprint` column.
    runs: Vec<(Fingerprint, u32, u32, f64, u8)>,
}

impl MemRunsRead {
    fn row(&mut self, row: LabelledPairedRow, class: LabelledClass) -> Result<(), ReadError> {
        match class {
            LabelledClass::Sentinel => {
                let mut labels = row.h.into_iter().map(|x| x.labels);
                let text = labels.next().unwrap_or_default();
                let ids = labels.next();
                // Both counts are lengths, so whole and non-negative.
                self.sentinel = Some((u64::try_from(row.t).unwrap_or(0), row.v as u64, text, ids));
            }
            LabelledClass::Run => {
                let flags = row.h.first().map_or(0, |x| x.hist.counter_reset_hint);
                // `t` is `gi_start · 2³² + gi_end`.
                self.runs.push((
                    row.fingerprint,
                    (row.t >> 32) as u32,
                    (row.t & 0xFFFF_FFFF) as u32,
                    row.v,
                    flags,
                ));
            }
            // Addendum 1: the statement has the runs route alone.
            _ => {
                return Err(ReadError::NamelessSelectorUnresolvable {
                    reason: "issue #904 part 6: a sample row on the runs route".into(),
                });
            }
        }
        Ok(())
    }

    /// After the stream: today's `OverCardinality` past `cap`, else the
    /// runs.
    fn finish(self, cap: Option<u64>) -> Result<MemRead, ReadError> {
        let (series_n, groups_n, keys_json, ids_json) = self.sentinel.ok_or_else(no_sentinel)?;
        if let Some(cap) = cap {
            within_cardinality(series_n, cap)?;
        }
        // The group index, read back from the `UInt128` column it rode in.
        let gid_of: HashMap<Fingerprint, u32> = (0..u32::try_from(groups_n).unwrap_or(u32::MAX))
            .map(|g| (Fingerprint::from_raw(u128::from(g)), g))
            .collect();
        let runs = self
            .runs
            .into_iter()
            .map(|(fp, gi_start, gi_end, agg, flags)| {
                gid_of
                    .get(&fp)
                    .map(|gid| (*gid, gi_start, gi_end, agg, flags))
                    .ok_or_else(|| ReadError::NamelessSelectorUnresolvable {
                        reason: "issue #904 part 6: a run outside the statement's groups".into(),
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(MemRead {
            series_n,
            groups_n,
            keys_json,
            ids_json,
            runs,
        })
    }
}

/// Statement R's range rows after the stream: today's `OverCardinality`
/// past the cap, no rows when no series matched, else the node's rows; no
/// series count at all is an error.
pub(super) fn range_finish(
    series_n: Option<u64>,
    cap: u64,
    rows: super::grouped::RangeRows,
) -> Result<super::grouped::RangeRows, ReadError> {
    let series_n = series_n.ok_or_else(no_sentinel)?;
    within_cardinality(series_n, cap)?;
    if series_n == 0 {
        return Ok(super::grouped::RangeRows::default());
    }
    Ok(rows)
}

/// Issue #904 part 5: a name-less read's series from its sample rows and
/// each series' name and labels.
fn nameless_series(got: Labelled) -> Result<Vec<FetchedSeries>, ReadError> {
    let labels_by: HashMap<Fingerprint, (String, LabelSet)> = got
        .labels
        .into_iter()
        .map(|(fp, name, labels)| (fp, (name, labels)))
        .collect();
    let (rows, hist_rows) = split_paired_multi(got.paired);
    let mut series = group_merged_multi_rows(rows, hist_rows, &labels_by)?;
    sort_fan_out(&mut series);
    Ok(series)
}

/// Issue #904 part 5: the name and label set of one name-less label row,
/// its text `labels` then a newline then the name. Canonical JSON escapes
/// every control character, so the first newline ends the labels.
fn nameless_label_row(text: &str) -> Result<(String, LabelSet), ReadError> {
    let (labels, name) =
        text.split_once('\n')
            .ok_or_else(|| ReadError::NamelessSelectorUnresolvable {
                reason: "issue #904 part 5: a series row without its name".into(),
            })?;
    Ok((
        name.to_string(),
        crate::canonical_labels::parse_canonical_label_set(labels),
    ))
}

/// [`split_paired`] for the multi-name read's grouping.
fn split_paired_multi(
    rows: Vec<PairedSampleRow>,
) -> (Vec<MultiSampleRow>, Vec<MultiHistSampleRow>) {
    let (floats, hists) = split_paired(rows);
    (
        floats
            .into_iter()
            .map(|r| MultiSampleRow {
                fingerprint: r.fingerprint,
                unix_milli: r.unix_milli,
                value: r.value,
            })
            .collect(),
        hists
            .into_iter()
            .map(|hist_row| MultiHistSampleRow {
                fingerprint: hist_row.fingerprint,
                unix_milli: hist_row.unix_milli,
                schema: hist_row.schema,
                zero_threshold: hist_row.zero_threshold,
                zero_count: hist_row.zero_count,
                count: hist_row.count,
                sum: hist_row.sum,
                pos_span_offsets: hist_row.pos_span_offsets,
                pos_span_lengths: hist_row.pos_span_lengths,
                pos_bucket_deltas: hist_row.pos_bucket_deltas,
                neg_span_offsets: hist_row.neg_span_offsets,
                neg_span_lengths: hist_row.neg_span_lengths,
                neg_bucket_deltas: hist_row.neg_bucket_deltas,
                custom_values: hist_row.custom_values,
                counter_reset_hint: hist_row.counter_reset_hint,
            })
            .collect(),
    )
}

/// Issue #989 step 5.1: whether a paired row is a histogram sample (arm
/// 1), else a float.
fn paired_is_hist(row: &PairedSampleRow) -> bool {
    row.arm == 1
}

/// #835 addendum: a paired read's rows split by part, each part's order
/// kept.
fn split_paired(rows: Vec<PairedSampleRow>) -> (Vec<SampleRow>, Vec<HistSampleRow>) {
    let mut floats = Vec::new();
    let mut hists = Vec::new();
    for row in rows {
        if paired_is_hist(&row) {
            if let Some(hist) = row.h.into_iter().next() {
                hists.push(HistSampleRow {
                    fingerprint: row.fingerprint,
                    unix_milli: row.t,
                    schema: hist.schema,
                    zero_threshold: hist.zero_threshold,
                    zero_count: hist.zero_count,
                    count: hist.count,
                    sum: hist.sum,
                    pos_span_offsets: hist.pos_span_offsets,
                    pos_span_lengths: hist.pos_span_lengths,
                    pos_bucket_deltas: hist.pos_bucket_deltas,
                    neg_span_offsets: hist.neg_span_offsets,
                    neg_span_lengths: hist.neg_span_lengths,
                    neg_bucket_deltas: hist.neg_bucket_deltas,
                    custom_values: hist.custom_values,
                    counter_reset_hint: hist.counter_reset_hint,
                });
            }
        } else {
            floats.push(SampleRow {
                fingerprint: row.fingerprint,
                unix_milli: row.t,
                value: row.v,
            });
        }
    }
    (floats, hists)
}

/// Issue #549: the node's one run statement over all its members (issue
/// #904 part 2), or `None` when the resolution is empty and nothing is
/// sent. `gids` is parallel to `fingerprints`, both in member order.
fn grouped_statement(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    push: &super::grouped::GroupedPush,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    shape: super::render::grouped::RunShape,
) -> Option<Statement> {
    (!push.fingerprints.is_empty()).then(|| {
        grouped_run_statement(
            cq,
            samples_table,
            hist_samples_table,
            push,
            lower_excl_ms,
            upper_incl_ms,
            shape,
        )
    })
}

/// [`grouped_statement`]'s text, rendered: a node's run statement over its
/// members (step 9b-1: the instant's fit renders it).
fn grouped_run_statement(
    cq: &CompiledQuery<'_>,
    samples_table: &str,
    hist_samples_table: &str,
    push: &super::grouped::GroupedPush,
    lower_excl_ms: i64,
    upper_incl_ms: i64,
    shape: super::render::grouped::RunShape,
) -> Statement {
    render::grouped(
        cq,
        samples_table,
        hist_samples_table,
        &sql_literals(&push.fingerprints),
        &push.gids,
        push.grid,
        lower_excl_ms,
        upper_incl_ms,
        push.op,
        shape,
    )
}

/// Fetches every already-built SQL string concurrently via `join_all`,
/// concatenating results in **dispatch order** — `join_all` returns
/// results in **input order**, regardless of which future actually
/// completes first, so out-of-order completion never reorders the merged
/// rows. Proven by
/// `fetch_all_concurrently_merges_in_dispatch_order_despite_reversed_completion`
/// below (a mock fetch layer whose earlier-dispatched SQL deliberately
/// completes *after* its later-dispatched sibling).
async fn fetch_all_concurrently<T, R, F, Fut>(sqls: Vec<T>, fetch: F) -> Result<Vec<R>, ReadError>
where
    F: Fn(T) -> Fut,
    Fut: Future<Output = Result<Vec<R>, ReadError>>,
{
    let results: Vec<Result<Vec<R>, ReadError>> = join_all(sqls.into_iter().map(&fetch)).await;
    let mut rows = Vec::new();
    for r in results {
        rows.extend(r?);
    }
    Ok(rows)
}

/// M7-A5a: dispatches the float and complementary histogram reads
/// CONCURRENTLY and returns both results, mirroring the injectable
/// [`fetch_all_concurrently`] seam. Both futures are handed to
/// [`futures::future::join`], so both are in flight before either is
/// awaited — the A1 v5 latency-hiding contract (a single-type series' zero-
/// granule complementary read must not add a serial round trip). The
/// AC7b rendezvous-mock gate (`fetch_dual_concurrently_dispatches_both_*`)
/// proves the two are simultaneously in flight: a serial dispatch would
/// deadlock the two-sided barrier and trip the `tokio::time::timeout`.
async fn fetch_dual_concurrently<FF, HF, T, U>(float: FF, hist: HF) -> Result<(T, U), ReadError>
where
    FF: Future<Output = Result<T, ReadError>>,
    HF: Future<Output = Result<U, ReadError>>,
{
    let (float_res, hist_res) = futures::future::join(float, hist).await;
    Ok((float_res?, hist_res?))
}

/// Decodes a `metric_hist_samples` row's value columns into a
/// [`pulsus_model::FloatHistogram`] (M7-A5a decode, M7-A5b-i `to_float`
/// eval-boundary conversion) — `from_columns` **only**, never `validate`:
/// the A4 ingest seam validated before storing, so re-validating on the hot
/// read path is wasted work that would reject nothing new (trusted-storage
/// decode). A structural failure maps to [`ReadError::HistogramDecode`].
/// `to_float` runs here, once, so no integer histogram survives past this
/// function — every sample the value model carries downstream is
/// `FloatHistogram` (M7-A5b plan v3 finding 1).
fn decode_hist(
    cols: &pulsus_model::HistogramColumns,
) -> Result<pulsus_model::FloatHistogram, ReadError> {
    Ok(NativeHistogram::from_columns(cols)?.to_float())
}

/// The float half of a mergeable sample row (`SampleRow`/`MultiSampleRow`).
trait FloatPoint {
    fn unix_milli(&self) -> i64;
    fn value(&self) -> f64;
}

/// The histogram half of a mergeable sample row
/// (`HistSampleRow`/`MultiHistSampleRow`).
/// Compares two histogram rows column by column, floats by `to_bits()`.
/// A macro rather than a generic function because the two row types share
/// no trait carrying their columns, and cloning them through
/// `to_columns()` to compare would allocate seven vectors per comparison
/// on a read path.
macro_rules! same_stored_histogram {
    ($left:expr, $right:expr) => {
        $left.schema == $right.schema
            && $left.zero_threshold.to_bits() == $right.zero_threshold.to_bits()
            && $left.zero_count == $right.zero_count
            && $left.count == $right.count
            && $left.sum.to_bits() == $right.sum.to_bits()
            && $left.counter_reset_hint == $right.counter_reset_hint
            && $left.pos_span_offsets == $right.pos_span_offsets
            && $left.pos_span_lengths == $right.pos_span_lengths
            && $left.pos_bucket_deltas == $right.pos_bucket_deltas
            && $left.neg_span_offsets == $right.neg_span_offsets
            && $left.neg_span_lengths == $right.neg_span_lengths
            && $left.neg_bucket_deltas == $right.neg_bucket_deltas
            && $left.custom_values.len() == $right.custom_values.len()
            && $left
                .custom_values
                .iter()
                .zip(&$right.custom_values)
                .all(|(x, y)| x.to_bits() == y.to_bits())
    };
}

/// The 128-bit digest behind [`HistPoint::identity`], over the same
/// columns [`same_stored_histogram`] compares and in the same order.
/// Floats enter as `to_bits()`, so `0.0` and `-0.0` digest differently
/// exactly as they compare differently.
macro_rules! stored_histogram_identity {
    ($hist:expr) => {{
        use xxhash_rust::xxh3::Xxh3;
        let mut digest = Xxh3::new();
        digest.update(&($hist.schema as i64).to_le_bytes());
        digest.update(&$hist.zero_threshold.to_bits().to_le_bytes());
        digest.update(&$hist.zero_count.to_le_bytes());
        digest.update(&$hist.count.to_le_bytes());
        digest.update(&$hist.sum.to_bits().to_le_bytes());
        digest.update(&[$hist.counter_reset_hint]);
        for v in &$hist.pos_span_offsets {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.pos_span_lengths {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.pos_bucket_deltas {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.neg_span_offsets {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.neg_span_lengths {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.neg_bucket_deltas {
            digest.update(&v.to_le_bytes());
        }
        for v in &$hist.custom_values {
            digest.update(&v.to_bits().to_le_bytes());
        }
        digest.digest128()
    }};
}

trait HistPoint {
    fn unix_milli(&self) -> i64;
    fn decode(&self) -> Result<pulsus_model::FloatHistogram, ReadError>;
    /// Whether two rows at one `(series, millisecond)` carry the same
    /// stored histogram, compared bitwise on every value column — issue
    /// #494 §7's identity for the histogram half. Never a decode: two rows
    /// that decode to equal histograms from different stored columns are
    /// two samples.
    fn same_stored_value(&self, other: &Self) -> bool;
    /// A 128-bit digest of the same stored columns, so a long run can be
    /// indexed instead of scanned. Equal values digest equally; unequal
    /// ones are verified with [`Self::same_stored_value`] on a hit, so the
    /// digest is an index and never the decision.
    fn identity(&self) -> u128;
}

impl FloatPoint for SampleRow {
    fn unix_milli(&self) -> i64 {
        self.unix_milli
    }
    fn value(&self) -> f64 {
        self.value
    }
}

impl FloatPoint for MultiSampleRow {
    fn unix_milli(&self) -> i64 {
        self.unix_milli
    }
    fn value(&self) -> f64 {
        self.value
    }
}

impl HistPoint for HistSampleRow {
    fn unix_milli(&self) -> i64 {
        self.unix_milli
    }
    fn decode(&self) -> Result<pulsus_model::FloatHistogram, ReadError> {
        decode_hist(&self.to_columns())
    }
    fn same_stored_value(&self, other: &Self) -> bool {
        same_stored_histogram!(self, other)
    }
    fn identity(&self) -> u128 {
        stored_histogram_identity!(self)
    }
}

impl HistPoint for MultiHistSampleRow {
    fn unix_milli(&self) -> i64 {
        self.unix_milli
    }
    fn decode(&self) -> Result<pulsus_model::FloatHistogram, ReadError> {
        decode_hist(&self.to_columns())
    }
    fn same_stored_value(&self, other: &Self) -> bool {
        same_stored_histogram!(self, other)
    }
    fn identity(&self) -> u128 {
        stored_histogram_identity!(self)
    }
}

/// Issue #494 §7, the rule this read path implements at one
/// `(series, millisecond)`:
///
/// > **If any histogram is present the answer is a histogram and no float
/// > survives; otherwise the answer is each distinct float value-bit
/// > identity, in value-bits order.**
///
/// The comparison is over the whole timestamp RUN, not the previous row.
/// Float rows arrive ordered by `(fingerprint, unix_milli, value bits)`
/// (the fetch `ORDER BY fingerprint, unix_milli, reinterpretAsUInt64(value)`
/// contract, issue #18 part 3), so a run is contiguous and its floats are
/// in value-bits order, and in the ordinary case a run is one row long and
/// the loops below do one comparison each.
///
/// Two floats and one histogram at one millisecond used to leave a stray
/// float behind — the tie-break consumed ONE float and one histogram, and
/// the tail loop then emitted the second float, so `count_over_time`
/// answered `"2"` where the histogram alone is the answer.
///
/// Identity is bits, never `==`: `0.0` and `-0.0` are equal under `==` and
/// are two different samples the client sent, while `NaN != NaN` would make
/// a repeated stale marker two samples. Histogram identity is likewise the
/// stored columns compared bitwise.
fn emit_timestamp_run<F: FloatPoint, H: HistPoint>(
    out: &mut Vec<Sample>,
    t_ms: i64,
    floats: &[F],
    hists: &[H],
    run: &mut RunDedup,
) -> Result<(), ReadError> {
    if !hists.is_empty() {
        emit_histogram_run(out, t_ms, hists)?;
        return Ok(());
    }
    for f in floats {
        run.push_float(out, t_ms, f.value());
    }
    Ok(())
}

/// One timestamp run's histograms: each distinct stored value once, in
/// arrival order. The histogram fetch orders by `fingerprint, unix_milli`
/// alone; only floats are ordered by value bits.
///
/// Linear while the run is short, which is every run a well-formed store
/// produces — one histogram per `(series, millisecond)` is the invariant.
/// Past that the run indexes by a 128-bit digest of the stored columns and
/// **verifies structurally on a hit**, so a digest collision cannot drop a
/// sample the client sent; it can only cost one extra comparison.
fn emit_histogram_run<H: HistPoint>(
    out: &mut Vec<Sample>,
    t_ms: i64,
    hists: &[H],
) -> Result<(), ReadError> {
    if hists.len() <= RUN_LINEAR_MAX {
        for (position, hist) in hists.iter().enumerate() {
            if hists[..position]
                .iter()
                .any(|prev| prev.same_stored_value(hist))
            {
                continue;
            }
            out.push(Sample::hist(t_ms, hist.decode()?));
        }
        return Ok(());
    }
    let mut by_identity: HashMap<u128, Vec<usize>> = HashMap::new();
    for (position, hist) in hists.iter().enumerate() {
        let identity = hist.identity();
        let seen = by_identity.entry(identity).or_default();
        if seen.iter().any(|&j| hists[j].same_stored_value(hist)) {
            continue;
        }
        seen.push(position);
        out.push(Sample::hist(t_ms, hist.decode()?));
    }
    Ok(())
}

/// How many samples a timestamp run may hold before [`RunDedup`] stops
/// scanning the run it has already emitted and indexes it instead.
///
/// A run is one sample long in the ordinary case, so the scan is one
/// comparison and a set would be pure overhead. The threshold is what
/// keeps that true while bounding the pathological case: round 2 of this
/// issue's code review measured the unbounded scan at `49,995,000`
/// comparisons for ten thousand samples at one millisecond and
/// `199,990,000` for twenty thousand — four times the work for twice the
/// input, on a read path that is not allowed to regress.
const RUN_LINEAR_MAX: usize = 8;

/// First-seen-order deduplication inside ONE timestamp run, shared by every
/// path that applies issue #494 §7's rule.
///
/// Held across a whole grouping rather than per run, so the set behind it
/// is allocated at most once for a call and reused by every later run.
#[derive(Default)]
pub(super) struct RunDedup {
    t_ms: i64,
    /// Samples of the current run already in the output. A repeat does not
    /// count: a run of ten thousand identical values stays at one.
    len: usize,
    /// The run's value bits, populated only once the run outgrows
    /// [`RUN_LINEAR_MAX`].
    seen: HashSet<u64>,
}

// Samples `RunDedup::push_float` has examined, counted under `cfg(test)`
// so the cost gate can read the quantity that was quadratic rather than a
// stand-in for it. A gate over the INPUT reads cannot see this at all: the
// scan it replaced walked the OUTPUT, so the input was read once either
// way.
#[cfg(test)]
thread_local! {
    pub(super) static RUN_SAMPLES_EXAMINED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn count_examined(count: u64) {
    RUN_SAMPLES_EXAMINED.with(|c| c.set(c.get() + count));
}

#[cfg(not(test))]
fn count_examined(_n: u64) {}

impl RunDedup {
    /// Appends `value` unless the run at `t_ms` already holds a sample with
    /// the same bits. A different `t_ms` starts a new run.
    fn push_float(&mut self, out: &mut Vec<Sample>, t_ms: i64, value: f64) {
        if self.len == 0 || self.t_ms != t_ms {
            self.t_ms = t_ms;
            self.len = 0;
            self.seen.clear();
        }
        let bits = value.to_bits();
        let duplicate = if self.len > RUN_LINEAR_MAX {
            if self.seen.is_empty() {
                // One-time promotion: the run already in `out` moves into
                // the set, and every later sample costs one lookup.
                count_examined(self.len as u64);
                for sample in out.iter().rev().take(self.len) {
                    if sample.h.is_none() {
                        self.seen.insert(sample.v.to_bits());
                    }
                }
            }
            count_examined(1);
            !self.seen.insert(bits)
        } else {
            let mut examined = 0u64;
            let found = out
                .iter()
                .rev()
                .take(self.len)
                .inspect(|_| examined += 1)
                .any(|sample| sample.h.is_none() && sample.v.to_bits() == bits);
            count_examined(examined);
            found
        };
        if duplicate {
            return;
        }
        out.push(Sample::float(t_ms, value));
        self.len += 1;
    }

    /// Ends the current run. Two series can start at the same millisecond,
    /// and the second must not be read against the first's samples.
    fn end_run(&mut self) {
        self.len = 0;
        self.seen.clear();
    }
}

/// Per-series merge by `unix_milli` under [`emit_timestamp_run`]'s rule.
/// Both inputs are ascending by `unix_milli` (the fetch `ORDER BY`
/// contract). Stale markers are PRESERVED here (not filtered) so
/// `windowed_non_stale`/`staleness` own staleness exactly as the float path
/// does today.
///
/// The one-shot form, used by the tests that exercise a single series.
/// Production groups many series and threads one [`RunDedup`] through them
/// all, which is [`merge_series_with`].
#[cfg(test)]
fn merge_series<F: FloatPoint, H: HistPoint>(
    float: &[F],
    hist: &[H],
) -> Result<Vec<Sample>, ReadError> {
    let mut run = RunDedup::default();
    merge_series_with(float, hist, &mut run)
}

/// [`merge_series`] against a `RunDedup` the caller owns, so a grouping
/// walking many series allocates the set at most once.
fn merge_series_with<F: FloatPoint, H: HistPoint>(
    float: &[F],
    hist: &[H],
    run: &mut RunDedup,
) -> Result<Vec<Sample>, ReadError> {
    run.end_run();
    let mut out = Vec::with_capacity(float.len() + hist.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < float.len() || j < hist.len() {
        let t_ms = match (float.get(i), hist.get(j)) {
            (Some(f), Some(h)) => f.unix_milli().min(h.unix_milli()),
            (Some(f), None) => f.unix_milli(),
            (None, Some(h)) => h.unix_milli(),
            (None, None) => break,
        };
        let f_start = i;
        while i < float.len() && float[i].unix_milli() == t_ms {
            i += 1;
        }
        let h_start = j;
        while j < hist.len() && hist[j].unix_milli() == t_ms {
            j += 1;
        }
        emit_timestamp_run(&mut out, t_ms, &float[f_start..i], &hist[h_start..j], run)?;
    }
    Ok(out)
}

/// Groups already fingerprint-ordered `rows` (the fetch `ORDER BY
/// fingerprint, unix_milli` contract) into [`FetchedSeries`], preserving
/// that order — never re-sorted via a `HashMap` (edge case 4/7: the
/// evaluator's Kahan accumulation order is pinned to ascending-fingerprint
/// input order, which must survive every merge step unchanged).
/// `metric_name` is the metric-scoped fetch's one concrete name, stamped
/// onto every series' per-series name channel (issue #85 —
/// `FetchedSeries::metric_name`).
///
/// **A fingerprint with no label row of its own yields no series** (issue
/// #623): its rows are skipped, never answered with an empty label set,
/// which would merge distinct series into one.
pub(super) fn group_rows(
    rows: impl IntoIterator<Item = SampleRow>,
    labels_by_fp: &HashMap<Fingerprint, LabelSet>,
    metric_name: &str,
) -> Vec<FetchedSeries> {
    let mut out: Vec<FetchedSeries> = Vec::new();
    let mut run = RunDedup::default();
    let mut current: Option<Fingerprint> = None;
    // Whether `current` produced an output series (false = skipped, so its
    // remaining rows must not attach to an earlier fingerprint's series).
    let mut current_kept = false;
    for row in rows {
        if current == Some(row.fingerprint) {
            // Issue #494 §7: two rows identical in
            // `(fingerprint, unix_milli, value bits)` are one sample.
            if current_kept && let Some(last) = out.last_mut() {
                run.push_float(&mut last.samples, row.unix_milli, row.value);
            }
            continue;
        }
        run.end_run();
        current = Some(row.fingerprint);
        current_kept = match labels_by_fp.get(&row.fingerprint) {
            Some(labels) => {
                out.push(FetchedSeries {
                    fingerprint: row.fingerprint,
                    metric_name: Some(metric_name.to_string()),
                    labels: to_promql_labels(labels),
                    samples: Vec::new(),
                    start_ts: None,
                    raw_overlay: None,
                });
                // Through `RunDedup` like every other row, so the run it
                // starts is one the next row can be read against.
                let last = out.last_mut().expect("just pushed");
                run.push_float(&mut last.samples, row.unix_milli, row.value);
                true
            }
            None => false,
        };
    }
    out
}

/// Issue #85 (M6-08c): [`group_rows`]'s multi-metric counterpart — rows
/// arrive `ORDER BY fingerprint, unix_milli`, so consecutive grouping on the
/// series ID yields one [`FetchedSeries`] per matched series. The ID names
/// one series (issue #623), so each takes its name and its labels from its
/// own entry in `labels_by`, the cache's resolution the fetch was scoped
/// to. Order stays deterministic (ascending IDs) without any re-sort here.
///
/// **Labels are never fabricated:** an ID with no entry is skipped, rows
/// and all, so an empty-labels series never reaches the evaluator.
fn group_multi_rows(
    rows: Vec<MultiSampleRow>,
    labels_by: &HashMap<Fingerprint, (String, LabelSet)>,
) -> Vec<FetchedSeries> {
    let mut out: Vec<FetchedSeries> = Vec::new();
    let mut run = RunDedup::default();
    let mut current: Option<Fingerprint> = None;
    // Whether `current` produced an output series (false = the ID was
    // skipped, so its remaining rows must not attach to `out.last_mut()`,
    // which belongs to an earlier ID).
    let mut current_kept = false;
    for row in rows {
        if current == Some(row.fingerprint) {
            // Issue #494 §7, as in `group_rows`.
            if current_kept && let Some(last) = out.last_mut() {
                run.push_float(&mut last.samples, row.unix_milli, row.value);
            }
            continue;
        }
        run.end_run();
        current = Some(row.fingerprint);
        current_kept = match labels_by.get(&row.fingerprint) {
            Some((name, labels)) => {
                out.push(FetchedSeries {
                    fingerprint: row.fingerprint,
                    metric_name: Some(name.clone()),
                    labels: to_promql_labels(labels),
                    samples: Vec::new(),
                    start_ts: None,
                    raw_overlay: None,
                });
                let last = out.last_mut().expect("just pushed");
                run.push_float(&mut last.samples, row.unix_milli, row.value);
                true
            }
            None => false,
        };
    }
    out
}

/// M7-A5a: [`group_rows`]'s dual-read counterpart — merges the float and
/// complementary histogram reads (both ascending by `fingerprint,
/// unix_milli`) into per-fingerprint [`FetchedSeries`], preserving the
/// ascending-fingerprint accumulation order (the Kahan input-order
/// invariant — never a `HashMap` re-sort). When `hist` is empty the merge
/// reduces to the float-only [`group_rows`] fast path, so a pure-float
/// selector's output is byte-identical to pre-A5a. Per series the two
/// ascending-`unix_milli` streams 2-way merge via [`merge_series`]
/// (histogram-wins tie-break).
pub(super) fn group_merged_rows(
    float: Vec<SampleRow>,
    hist: Vec<HistSampleRow>,
    labels_by_fp: &HashMap<Fingerprint, LabelSet>,
    metric_name: &str,
) -> Result<Vec<FetchedSeries>, ReadError> {
    if hist.is_empty() {
        return Ok(group_rows(float, labels_by_fp, metric_name));
    }
    let mut run = RunDedup::default();
    let mut out: Vec<FetchedSeries> = Vec::new();
    let (mut fi, mut hi) = (0usize, 0usize);
    while fi < float.len() || hi < hist.len() {
        // Next fingerprint = the smaller of the two cursors' heads; both
        // streams are ascending, so advancing past all of `next_fp`'s rows
        // on both sides keeps the walk ascending and non-repeating.
        let next_fp = match (float.get(fi), hist.get(hi)) {
            (Some(f), Some(h)) => f.fingerprint.min(h.fingerprint),
            (Some(f), None) => f.fingerprint,
            (None, Some(h)) => h.fingerprint,
            (None, None) => break,
        };
        let f_start = fi;
        while fi < float.len() && float[fi].fingerprint == next_fp {
            fi += 1;
        }
        let h_start = hi;
        while hi < hist.len() && hist[hi].fingerprint == next_fp {
            hi += 1;
        }
        // Issue #623: a fingerprint with no label row of its own yields no
        // series (as in `group_rows`).
        let Some(labels) = labels_by_fp.get(&next_fp).cloned() else {
            continue;
        };
        let samples = merge_series_with(&float[f_start..fi], &hist[h_start..hi], &mut run)?;
        out.push(FetchedSeries {
            fingerprint: next_fp,
            metric_name: Some(metric_name.to_string()),
            labels: to_promql_labels(&labels),
            samples,
            start_ts: None,
            raw_overlay: None,
        });
    }
    Ok(out)
}

/// Issue #917: [`group_merged_rows`] over rows from several sources, each
/// source's float and histogram rows one run in `(fingerprint,
/// unix_milli)` order starting at its offset in `float_starts` and
/// `hist_starts`, without putting the rows in one order first. Each
/// fingerprint's rows are gathered from every run into scratch reused from
/// series to series, floats ordered by `(unix_milli, value bits)` and
/// histograms by `unix_milli` with equal stamps in source order: the order
/// sorting all the rows gave. So the series are [`group_merged_rows`]'s
/// over those sorted rows, and no second copy of the rows is held.
pub(super) fn group_merged_runs(
    float: &[SampleRow],
    float_starts: &[usize],
    hist: &[HistSampleRow],
    hist_starts: &[usize],
    labels_by_fp: &HashMap<Fingerprint, LabelSet>,
    metric_name: &str,
) -> Result<Vec<FetchedSeries>, ReadError> {
    // Per run, its next row and its end.
    let runs = |starts: &[usize], total: usize| -> Vec<(usize, usize)> {
        starts
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, starts.get(i + 1).copied().unwrap_or(total)))
            .filter(|(a, b)| a < b)
            .collect()
    };
    let mut float_runs = runs(float_starts, float.len());
    let mut hist_runs = runs(hist_starts, hist.len());
    let mut run = RunDedup::default();
    let mut out: Vec<FetchedSeries> = Vec::new();
    let mut fs: Vec<SampleRow> = Vec::new();
    let mut hs: Vec<HistSampleRow> = Vec::new();
    loop {
        let next_fp = float_runs
            .iter()
            .filter(|(c, e)| c < e)
            .map(|&(c, _)| float[c].fingerprint)
            .chain(
                hist_runs
                    .iter()
                    .filter(|(c, e)| c < e)
                    .map(|&(c, _)| hist[c].fingerprint),
            )
            .min();
        let Some(fp) = next_fp else {
            break;
        };
        // This fingerprint's rows in each run, which are contiguous.
        let take = |runs: &mut Vec<(usize, usize)>, at: &dyn Fn(usize) -> Fingerprint| {
            let mut spans = Vec::with_capacity(runs.len());
            for (cursor, end) in runs.iter_mut() {
                let from = *cursor;
                while *cursor < *end && at(*cursor) == fp {
                    *cursor += 1;
                }
                spans.push((from, *cursor));
            }
            spans
        };
        let float_spans = take(&mut float_runs, &|i| float[i].fingerprint);
        let hist_spans = take(&mut hist_runs, &|i| hist[i].fingerprint);
        let Some(labels) = labels_by_fp.get(&fp) else {
            continue;
        };
        fs.clear();
        hs.clear();
        fs.reserve_exact(float_spans.iter().map(|(a, b)| b - a).sum());
        hs.reserve_exact(hist_spans.iter().map(|(a, b)| b - a).sum());
        for &(a, b) in &float_spans {
            fs.extend_from_slice(&float[a..b]);
        }
        for &(a, b) in &hist_spans {
            hs.extend(hist[a..b].iter().cloned());
        }
        fs.sort_unstable_by_key(|r| (r.unix_milli, r.value.to_bits()));
        hs.sort_by_key(|r| r.unix_milli);
        let samples = merge_series_with(&fs, &hs, &mut run)?;
        out.push(FetchedSeries {
            fingerprint: fp,
            metric_name: Some(metric_name.to_string()),
            labels: to_promql_labels(labels),
            samples,
            start_ts: None,
            raw_overlay: None,
        });
    }
    Ok(out)
}

/// M7-A5a: [`group_multi_rows`]'s dual-read counterpart. Both reads arrive
/// `ORDER BY fingerprint, unix_milli`; a two-cursor walk over consecutive
/// IDs 2-way merges each series (histogram-wins). The label rule is
/// [`group_multi_rows`]'s exactly (an ID with no entry is skipped). When
/// `hist` is empty this reduces to the float-only [`group_multi_rows`] fast
/// path (byte-identical).
fn group_merged_multi_rows(
    float: Vec<MultiSampleRow>,
    hist: Vec<MultiHistSampleRow>,
    labels_by: &HashMap<Fingerprint, (String, LabelSet)>,
) -> Result<Vec<FetchedSeries>, ReadError> {
    if hist.is_empty() {
        return Ok(group_multi_rows(float, labels_by));
    }
    let mut run = RunDedup::default();
    let mut out: Vec<FetchedSeries> = Vec::new();
    let (mut fi, mut hi) = (0usize, 0usize);
    while fi < float.len() || hi < hist.len() {
        let next_fp = match (float.get(fi), hist.get(hi)) {
            (Some(f), Some(h)) => f.fingerprint.min(h.fingerprint),
            (Some(f), None) => f.fingerprint,
            (None, Some(h)) => h.fingerprint,
            (None, None) => break,
        };
        let f_start = fi;
        while fi < float.len() && float[fi].fingerprint == next_fp {
            fi += 1;
        }
        let h_start = hi;
        while hi < hist.len() && hist[hi].fingerprint == next_fp {
            hi += 1;
        }
        let Some((name, labels)) = labels_by.get(&next_fp) else {
            continue;
        };
        let samples = merge_series_with(&float[f_start..fi], &hist[h_start..hi], &mut run)?;
        out.push(FetchedSeries {
            fingerprint: next_fp,
            metric_name: Some(name.clone()),
            labels: to_promql_labels(labels),
            samples,
            start_ts: None,
            raw_overlay: None,
        });
    }
    Ok(out)
}

pub(super) fn to_promql_labels(ls: &LabelSet) -> Labels {
    Labels::new(ls.iter().map(|(k, v)| (k.to_string(), v.to_string())))
}

/// Splices `metric_name` back in as a `__name__` entry (issue #37 fix) —
/// exactly the pattern `MetricsEngine::series` already uses for `/series`'s
/// discovery results (`series.push(("__name__".to_string(), metric_name))`),
/// now applied at the query path's own label-assembly seam too, so
/// `/api/v1/query`/`/api/v1/query_range` and `/api/v1/series` agree.
/// `pulsus_promql::eval`'s per-construct-class keep/drop verdict
/// (`InstantSample`/`RangeSeries::metric_name`, see that type's doc) is the
/// single source of truth for *whether* this pushes anything; the ordering
/// within the returned `Vec` does not matter — `prom_api::encode`'s
/// `labels_object_json` renders through a `serde_json::Map` (a `BTreeMap`),
/// which always re-sorts keys, `__name__` included.
fn with_metric_name(labels: Labels, metric_name: Option<String>) -> Vec<(String, String)> {
    let mut pairs = labels.into_vec();
    if let Some(name) = metric_name {
        pairs.push(("__name__".to_string(), name));
    }
    pairs
}

fn vector_to_query_result(vector: Vec<InstantSample>) -> QueryResult {
    QueryResult::Vector(
        vector
            .into_iter()
            .map(|s| VectorSample {
                labels: with_metric_name(s.labels, s.metric_name),
                value: s.v,
            })
            .collect(),
    )
}

/// Converts the evaluator's [`QueryValue`] to the read-side
/// [`QueryResult`] — the sole `QueryValue`→wire chokepoint in the metrics
/// read path.
///
/// **M7-A5b-i histogram encoding (plan v3 finding 1, replacing the A5a
/// `HistogramResultUnsupported` reject):** a `Vector`/`Matrix` carrying at
/// least one histogram-valued element/point routes through
/// [`QueryResult::VectorHist`]/[`QueryResult::MatrixHist`] (the
/// `pulsus_model::FloatHistogram`-carrying siblings — `prom_api::encode`
/// walks `FloatHistogram::all_bucket_iterator`-equivalent
/// (`all_buckets`) to render the Prometheus `histogram` JSON shape); an
/// all-float `Vector`/`Matrix` takes the EXACT SAME path as before
/// (`vector_to_query_result`/the plain `QueryResult::Matrix` arm), so float
/// output stays byte-identical (AC5) and no path emits `0.0` for a
/// histogram.
/// Issue #778: [`PlanFacts`] of a planned query.
pub(super) fn plan_facts_of(plan: &pulsus_promql::QueryPlan) -> PlanFacts {
    let oldest_input_ms = plan
        .selectors
        .iter()
        .map(|s| s.fetch_window(&plan.params).0)
        .min()
        .unwrap_or(i64::MAX);
    let reach_ms = plan
        .selectors
        .iter()
        .map(|selector| {
            let upper_extra = if selector.smoothed {
                plan.params.lookback_ms
            } else {
                0
            };
            upper_extra - selector.fetch.total_offset_ms
        })
        .max()
        .unwrap_or(0)
        .max(0);
    PlanFacts {
        shape_allowed: super::read_cache::shape_allowed(plan),
        oldest_input_ms,
        reach_ms,
    }
}

pub(super) fn value_to_query_result(value: QueryValue) -> QueryResult {
    match value {
        QueryValue::Vector(vector) => {
            if vector.iter().any(|s| s.h.is_some()) {
                QueryResult::VectorHist(
                    vector
                        .into_iter()
                        .map(|sample| HistVectorSample {
                            labels: with_metric_name(sample.labels, sample.metric_name),
                            value: match sample.h {
                                Some(h) => HistOrFloat::Hist(h),
                                None => HistOrFloat::Float(sample.v),
                            },
                        })
                        .collect(),
                )
            } else {
                vector_to_query_result(vector)
            }
        }
        QueryValue::Matrix(matrix) => {
            if matrix
                .iter()
                .any(|s| s.points.iter().any(|p| p.h.is_some()))
            {
                QueryResult::MatrixHist(
                    matrix
                        .into_iter()
                        .map(|series: RangeSeries| HistMatrixSeries {
                            labels: with_metric_name(series.labels, series.metric_name),
                            points: series
                                .points
                                .into_iter()
                                .map(|point| {
                                    let value = match point.h {
                                        Some(h) => HistOrFloat::Hist(h),
                                        None => HistOrFloat::Float(point.v),
                                    };
                                    (point.t_ms, value)
                                })
                                .collect(),
                        })
                        .collect(),
                )
            } else {
                QueryResult::Matrix(
                    matrix
                        .into_iter()
                        .map(|s: RangeSeries| MatrixSeries {
                            labels: with_metric_name(s.labels, s.metric_name),
                            points: s.points.into_iter().map(|p| (p.t_ms, p.v)).collect(),
                        })
                        .collect(),
                )
            }
        }
        QueryValue::Scalar(v) => QueryResult::Scalar(v),
        // Issue #86 (M6-08d): a top-level string-literal query — value
        // only; the encoder stamps the eval-time timestamp (the Scalar
        // precedent).
        QueryValue::String(s) => QueryResult::String(s),
    }
}

#[cfg(test)]
mod tests {
    /// **T-P4e-4**: in the metrics product files the push switch is a
    /// test seam only: `without_push` is defined once, under
    /// `#[cfg(any(test, feature = "test-support"))]`, and called nowhere;
    /// no `grouped_push` identifier is left (the explain stage's name
    /// `"grouped_push"` stays); `read_selectors` takes no `push`.
    #[test]
    fn t_p4e_4_the_push_switch_is_a_test_seam() {
        let mut failures = Vec::new();
        let mut defined = 0;
        for (name, lines) in crate::metrics::series::tests::metrics_product() {
            for (number, line) in lines.iter().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                if code.contains("without_push") {
                    let gated = number >= 1
                        && lines[number.saturating_sub(3)..number]
                            .iter()
                            .any(|l| l.contains("#[cfg(any(test, feature = \"test-support\"))]"));
                    if code.contains("fn without_push") && gated {
                        defined += 1;
                    } else {
                        failures.push(format!("{name}:{}: {}", number + 1, line.trim()));
                    }
                }
                if code
                    .replace("\"grouped_push\"", "")
                    .contains("grouped_push")
                {
                    failures.push(format!("{name}:{}: {}", number + 1, line.trim()));
                }
            }
            if name == "exec.rs" {
                let text = lines.join("\n");
                if let Some(at) = text.find("fn read_selectors(") {
                    let sig = &text[at..at + text[at..].find('{').unwrap_or(0)];
                    if sig.contains("push") {
                        failures.push(format!("read_selectors takes a push: {sig}"));
                    }
                }
            }
        }
        if defined != 1 {
            failures.push(format!(
                "{defined} gated definitions of without_push, want 1"
            ));
        }
        assert!(failures.is_empty(), "T-P4e-4:\n{}", failures.join("\n"));
    }

    use super::*;

    /// **T63c-4** (issue #989 step 6.3c), its executor half: the future
    /// `read_selectors` returns holds the compiled query across its awaits
    /// and is `Send`. A compile-time check: this test builds only if it
    /// holds.
    #[test]
    fn t63c_4_the_read_future_is_send() {
        fn assert_send<T: Send>(_: T) {}
        #[allow(dead_code)]
        fn read_is_send(engine: &MetricsEngine, cq: &mut CompiledQuery<'_>, budget: &SampleBudget) {
            assert_send(engine.read_selectors(cq, budget, None));
        }
    }

    /// The single-tenant deployment's tenant: no `X-Scope-OrgID`.
    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    /// **S3-4 (issue #989 step 3.1)**: the histogram scope lists each
    /// routed selector by its first answer: a list the split put in place of
    /// a miss is not in it.
    #[test]
    fn the_histogram_scope_reads_each_selectors_first_answer() {
        use super::super::labels::LabelledResolution;
        let expr = pulsus_promql::parse("rate(a[5m]) + rate(b[5m])").expect("parses");
        let params = MetricQueryParams {
            start_ms: 1_000_000_000,
            end_ms: 1_000_000_000,
            step_ms: 0,
            peer_view: None,
        };
        let plan = pulsus_promql::plan(&expr, params.plan_params(false, 300_000)).expect("plans");
        let level = super::super::grouped::Arm::Level(super::super::rollup::Route {
            level: 0,
            res_ms: 60_000,
            table: "metric_samples_60s".to_string(),
            use_: pulsus_promql::RollupUse::Last,
        });
        let arms: HashMap<SelectorId, super::super::grouped::Arm> = plan
            .selectors
            .iter()
            .map(|s| (s.id, level.clone()))
            .collect();
        // Part W: the first selector's list is the cache's answer; the
        // second's replaces a miss (`replaced` below), so it is not whole.
        let listed = |fps: [u128; 2], whole: bool| {
            Some(LabelledResolution::Series {
                pairs: fps
                    .iter()
                    .map(|fp| (Fingerprint::from_raw(*fp), LabelSet::default()))
                    .collect(),
                whole,
            })
        };
        let miss = LabelledResolution::SqlFallback {
            sql: String::new(),
            reason: super::super::labels::FallbackReason::StaleCache { age_ms: 1 },
        };
        let series = super::super::series::SeriesPlans::from_parts(
            vec![listed([1, 2], true), listed([3, 4], false)],
            HashMap::from([(1, miss)]),
            HashMap::new(),
        );
        let scope = hist_scope(&plan, &plan, &arms, &series);
        let ids: Vec<SelectorId> = scope.listed.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, [0], "only selector 0 is listed: {:?}", scope.listed);
        let part = &scope.listed[0].1;
        assert!(part.contains("'1'") && part.contains("'2'"), "{part}");
        assert!(!part.contains("'3'") && !part.contains("'4'"), "{part}");
    }

    /// Issue #989 step 5.1: statement R's range rows, charged by
    /// `RangeSentinels { cap }` through the one charged drain and stored as
    /// `run_push` stores them.
    struct RangeDrain<'a> {
        meter: super::super::charge::Meter<'a>,
        rows: super::super::grouped::RangeRows,
        cap: u64,
    }

    impl<'a> RangeDrain<'a> {
        fn new(budget: &'a SampleBudget, cap: u64) -> Self {
            RangeDrain {
                meter: super::super::charge::Meter::with_cap(
                    ChargeRule::RangeSentinels,
                    budget,
                    cap,
                ),
                rows: super::super::grouped::RangeRows::default(),
                cap,
            }
        }

        async fn drain(
            &mut self,
            stream: impl futures::Stream<
                Item = Result<super::super::grouped_rows::RangeAggRow, ChError>,
            > + Unpin,
        ) -> Result<(), ReadError> {
            let rows = &mut self.rows;
            super::super::dispatch::drain_charged(stream, &mut self.meter, 1, |r, c| {
                rows.push_plain_as(r, c);
                Ok(())
            })
            .await
        }

        fn finish(self) -> Result<super::super::grouped::RangeRows, ReadError> {
            range_finish(self.meter.series_n(), self.cap, self.rows)
        }
    }

    /// Issue #989 step 5.1: statement R's runs, charged by `MemRuns` and
    /// stored by class as `run_push` stores them.
    struct MemDrain<'a> {
        meter: super::super::charge::Meter<'a>,
        read: MemRunsRead,
    }

    impl<'a> MemDrain<'a> {
        fn new(budget: &'a SampleBudget) -> Self {
            MemDrain {
                meter: super::super::charge::Meter::new(ChargeRule::MemRuns, budget),
                read: MemRunsRead::default(),
            }
        }

        fn row(&mut self, row: LabelledPairedRow) -> Result<(), ReadError> {
            use super::super::charge::Metered;
            let class = row.take(&mut self.meter)?;
            self.read.row(row, class)
        }

        async fn drain(
            &mut self,
            stream: impl futures::Stream<Item = Result<LabelledPairedRow, ChError>> + Unpin,
        ) -> Result<(), ReadError> {
            let read = &mut self.read;
            super::super::dispatch::drain_charged(stream, &mut self.meter, 1, |r, c| read.row(r, c))
                .await
        }

        fn finish(self, cap: u64) -> Result<MemRead, ReadError> {
            self.read.finish(Some(cap))
        }
    }

    /// **U5 (issue #904 part 6): a charge that passes the budget stops the
    /// drain at the refused row**; the cap and the empty answer are judged
    /// after the stream with nothing charged.
    #[tokio::test(flavor = "current_thread")]
    async fn charges_stop_the_drain_at_the_refused_row() {
        use super::super::grouped_rows::RangeAggRow;
        use futures::StreamExt;
        use std::cell::Cell;

        let range_row = |k: &str, v: &str, gi: u32, agg: f64| RangeAggRow {
            gid: vec![(k.to_string(), v.to_string())],
            gi,
            agg: Some(agg),
        };
        let series = |n: f64| range_row("", "series", 0, n);
        let hist = || range_row("", "", 0, 0.0);
        let data = |gi: u32| range_row("grp", "0", gi, 1.0);
        let failure = || ChError::Server {
            code: 241,
            message: "memory limit".to_string(),
        };
        let refused = |error: &ReadError| {
            matches!(
                error,
                ReadError::QueryTooBroad(TooBroadReason::MetricSamples { cap: 2 })
            )
        };

        // Refused on the second data row, the fourth poll.
        let polls = Cell::new(0u32);
        let budget = SampleBudget::new(2);
        let mut charge = RangeDrain::new(&budget, 50_000);
        let stream = futures::stream::iter(vec![
            Ok(series(7.0)),
            Ok(hist()),
            Ok(data(0)),
            Ok(data(1)),
            Ok(data(2)),
            Err(failure()),
            Ok(data(3)),
        ])
        .inspect(|_| polls.set(polls.get() + 1));
        let got = charge.drain(stream).await;
        let err = got.expect_err("the third charge passes the budget");
        assert!(refused(&err), "{err:?}");
        assert_eq!(polls.get(), 4);
        // Two admitted, and the refused third: the counter counts each try.
        assert_eq!(budget.used(), 3);

        // Over the cap: nothing charged, today's error after the stream.
        let budget = SampleBudget::new(2);
        let mut charge = RangeDrain::new(&budget, 50_000);
        let stream = futures::stream::iter(vec![Ok(series(50_001.0)), Ok(hist())]);
        charge.drain(stream).await.expect("the drain ends normally");
        assert_eq!(budget.used(), 0);
        let over = format!(
            "{:?}",
            super::super::labels::FallbackReason::OverCardinality {
                matched: 50_001,
                cap: 50_000,
            }
        );
        match charge.finish() {
            Err(ReadError::NamelessSelectorUnresolvable { reason }) => assert_eq!(reason, over),
            other => panic!("want OverCardinality, got {other:?}"),
        }

        // No series: nothing charged, an empty answer.
        let budget = SampleBudget::new(2);
        let mut charge = RangeDrain::new(&budget, 50_000);
        let stream = futures::stream::iter(vec![Ok(hist()), Ok(series(0.0))]);
        charge.drain(stream).await.expect("the drain ends normally");
        assert_eq!(budget.used(), 0);
        assert!(charge.finish().expect("empty").is_empty());

        // Shape B: refused on the third run row, the fourth poll.
        let labelled = |arm: u8, at_ms: i64, value: f64, text: &str| LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(9),
            t: at_ms,
            v: value,
            h: vec![super::super::rollup::LabelledHistTuple {
                hist: super::super::rollup::HistTuple {
                    schema: 0,
                    zero_threshold: 0.0,
                    zero_count: 0,
                    count: 0,
                    sum: 0.0,
                    pos_span_offsets: Vec::new(),
                    pos_span_lengths: Vec::new(),
                    pos_bucket_deltas: Vec::new(),
                    neg_span_offsets: Vec::new(),
                    neg_span_lengths: Vec::new(),
                    neg_bucket_deltas: Vec::new(),
                    custom_values: Vec::new(),
                    counter_reset_hint: 0,
                },
                labels: text.to_string(),
            }],
        };
        let polls = Cell::new(0u32);
        let budget = SampleBudget::new(2);
        let mut charge = MemDrain::new(&budget);
        let stream = futures::stream::iter(vec![
            Ok(labelled(6, 4, 1.0, "[[]]")),
            Ok(labelled(5, 1, 1.0, "")),
            Ok(labelled(5, 2, 1.0, "")),
            Ok(labelled(5, 3, 1.0, "")),
            Err(failure()),
        ])
        .inspect(|_| polls.set(polls.get() + 1));
        let got = charge.drain(stream).await;
        let err = got.expect_err("the third run passes the budget");
        assert!(refused(&err), "{err:?}");
        assert_eq!(polls.get(), 4);
        assert_eq!(budget.used(), 3);
    }

    /// **Addendum 1, F2 (issue #904 part 6): a name-less run statement
    /// answers on the runs route whatever its series per group**: three
    /// series in three groups give the three runs.
    #[test]
    fn a_name_less_run_statement_keeps_the_runs_route() {
        let budget = SampleBudget::new(100);
        let mut charge = MemDrain::new(&budget);
        let row = |arm: u8, fp: u128, at_ms: i64, value: f64, text: &str| LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(fp),
            t: at_ms,
            v: value,
            h: vec![super::super::rollup::LabelledHistTuple {
                hist: super::super::rollup::HistTuple {
                    schema: 0,
                    zero_threshold: 0.0,
                    zero_count: 0,
                    count: 0,
                    sum: 0.0,
                    pos_span_offsets: Vec::new(),
                    pos_span_lengths: Vec::new(),
                    pos_bucket_deltas: Vec::new(),
                    neg_span_offsets: Vec::new(),
                    neg_span_lengths: Vec::new(),
                    neg_bucket_deltas: Vec::new(),
                    custom_values: Vec::new(),
                    counter_reset_hint: 0,
                },
                labels: text.to_string(),
            }],
        };
        let keys = r#"[[["s","0"]],[["s","1"]],[["s","2"]]]"#;
        for run_row in [
            row(6, 0, 3, 3.0, keys),
            row(5, 0, 0, 1.0, "raw"),
            row(5, 1, 0, 1.0, "raw"),
            row(5, 2, 0, 1.0, "raw"),
        ] {
            charge.row(run_row).expect("charged");
        }
        let MemRead {
            keys_json, runs, ..
        } = charge.finish(50_000).expect("the runs");
        assert_eq!(keys_json, keys);
        assert_eq!(runs.iter().map(|r| r.0).collect::<Vec<_>>(), vec![0, 1, 2]);
    }

    /// One run-statement row for the addendum 4 charge tests.
    fn mem_row(arm: u8, gid: u128, at_ms: i64, value: f64, text: &str) -> LabelledPairedRow {
        LabelledPairedRow {
            arm,
            fingerprint: Fingerprint::from_raw(gid),
            t: at_ms,
            v: value,
            h: vec![super::super::rollup::LabelledHistTuple {
                hist: super::super::rollup::HistTuple {
                    schema: 0,
                    zero_threshold: 0.0,
                    zero_count: 0,
                    count: 0,
                    sum: 0.0,
                    pos_span_offsets: Vec::new(),
                    pos_span_lengths: Vec::new(),
                    pos_bucket_deltas: Vec::new(),
                    neg_span_offsets: Vec::new(),
                    neg_span_lengths: Vec::new(),
                    neg_bucket_deltas: Vec::new(),
                    custom_values: Vec::new(),
                    counter_reset_hint: 0,
                },
                labels: text.to_string(),
            }],
        }
    }

    /// **Issue #989 step P4a: statement R's runs are charged one unit a
    /// run**, a row at the former count index included.
    #[test]
    fn mem_charge_takes_one_unit_a_run() {
        let keys = format!(
            "[{}]",
            (0..11)
                .map(|g| format!(r#"[["s","{g}"]]"#))
                .collect::<Vec<_>>()
                .join(",")
        );
        let rows = || {
            let mut rows = Vec::new();
            for g in 0..11u128 {
                rows.push(mem_row(5, g, 0, 1.0, ""));
            }
            rows.push(mem_row(6, 0, 11, 11.0, &keys));
            rows
        };
        let budget = SampleBudget::new(11);
        let mut charge = MemDrain::new(&budget);
        for r in rows() {
            charge.row(r).expect("within the budget");
        }
        assert_eq!(budget.used(), 11);
        let MemRead { runs, .. } = charge.finish(50_000).expect("the runs");
        assert_eq!(runs.len(), 11);
        assert!(runs.iter().all(|r| r.1 == 0 && r.2 == 0), "{runs:?}");

        let budget = SampleBudget::new(10);
        let mut charge = MemDrain::new(&budget);
        let got = rows().into_iter().try_for_each(|r| charge.row(r));
        assert!(
            matches!(
                got,
                Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                    cap: 10
                }))
            ),
            "{got:?}"
        );
        assert_eq!(budget.used(), 11);

        // A row at the former count index is one run, charged 1.
        let budget = SampleBudget::new(2);
        let mut charge = MemDrain::new(&budget);
        charge
            .row(mem_row(5, 0, (1i64 << 32) | 1, 5.0, ""))
            .expect("one run within the budget");
        assert_eq!(budget.used(), 1);
    }

    /// **Review r2, findings 1 and 4 (issue #904 part 6): a pushed node's
    /// runs are charged as they arrive, before the sentinel**, so the
    /// refusal is the row today refused at, and a later read error never
    /// replaces it.
    #[tokio::test(flavor = "current_thread")]
    async fn a_run_before_the_sentinel_is_refused_where_today_refused() {
        use futures::StreamExt;
        use std::cell::Cell;

        let polls = Cell::new(0u32);
        let budget = SampleBudget::new(2);
        let mut charge = MemDrain::new(&budget);
        let keys = r#"[[["k","a"]],[["k","b"]],[["k","c"]]]"#;
        let stream = futures::stream::iter(vec![
            Ok(mem_row(5, 0, 0, 1.0, "")),
            Ok(mem_row(5, 1, 0, 1.0, "")),
            Ok(mem_row(5, 2, 0, 1.0, "")),
            Err(ChError::Server {
                code: 241,
                message: "memory limit".to_string(),
            }),
            Ok(mem_row(6, 0, 6, 3.0, keys)),
        ])
        .inspect(|_| polls.set(polls.get() + 1));
        let got = charge.drain(stream).await;
        assert!(
            matches!(
                got,
                Err(ReadError::QueryTooBroad(TooBroadReason::MetricSamples {
                    cap: 2
                }))
            ),
            "{got:?}"
        );
        assert_eq!(polls.get(), 3, "refused on the third run");
        assert_eq!(budget.used(), 3);
    }

    use pulsus_promql::Point;
    use pulsus_promql::eval::aggregation;

    /// Issue #398: a distinctive, non-default
    /// `reader.promql_read_max_memory_bytes` for the settings tests —
    /// unequal to any other number these tests use, so a mix-up shows up
    /// as a value mismatch rather than an accidental pass.
    const TEST_READ_MEM: u64 = 7_654_321;

    fn ls(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::from_verbatim(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>(),
        )
    }

    fn job_join() -> super::super::grouped::JoinShape {
        use super::super::grouped::{
            Arm, Grid, JoinOp, JoinShape, JoinSide, MatchSpec, PushedRangeFn, RangeAggOp,
        };
        let side = |selector: usize, name: &str| JoinSide {
            func: PushedRangeFn::Rate,
            selector,
            metric_name: name.to_string(),
            range_ms: 300_000,
            scale: None,
            arm: Arm::Raw,
        };
        JoinShape {
            op: RangeAggOp::Sum,
            grouping: None,
            bin: JoinOp::of(pulsus_promql::BinOp::Div).expect("a pushed operator"),
            bool_modifier: false,
            lhs: side(0, "a"),
            rhs: side(1, "b"),
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 3,
                lookback_ms: 300_000,
            },
            matching: Some(MatchSpec {
                on: true,
                labels: vec!["job".to_string()],
                group: pulsus_promql::Group::OneToOne,
            }),
        }
    }

    /// **T-P9-14** (issue #989 step P9, code review r1 finding 1; step
    /// 9b-7): the continuations decide a histogram decline, whatever kind of
    /// node its rows are. Rows whose set holds `Histograms` and whose own
    /// sides counted one decline the node, before a failed match; a set that
    /// does not (a level instant's) keeps it; so does a count of none. A
    /// failed match is declined at its step under its own reason.
    #[test]
    fn t_p9_14_the_continuations_decide_the_decline() {
        let join = job_join();
        let spec = join.matching.as_ref().expect("an explicit match");
        let bad = Some((2, MatchJoin { shape: &join, spec }));
        let declining = Then::of(&[Continuation::Histograms, Continuation::Reread]);
        for (name, then, own, bad, want) in [
            ("counted", declining, true, None, Some(None)),
            ("counted, a failed match", declining, true, bad, Some(None)),
            ("a level instant", Then::LEVEL_INSTANT, true, None, None),
            ("a routed read's set", Then::ROUTED, true, None, None),
            ("none counted", declining, false, None, None),
            ("a failed match", declining, false, bad, Some(Some(2))),
        ] {
            let got = match Fired::of(then, own, bad, [], Vec::new(), AtLevel::default()) {
                Fired::Kept { .. } => None,
                Fired::Declined { reason, .. } => Some(match reason {
                    Reason::Histograms => None,
                    Reason::Matched(at, _) => Some(at),
                }),
            };
            assert_eq!(got, want, "T-P9-14: {name}");
        }
    }

    /// **U9b7-2** (issue #989 step 9b-7): the arms no request reaches. An
    /// instant's reply, direct or followed, is judged by the set its
    /// statement held: one that allowed a re-read would be recorded, with
    /// nothing to read, not passed over. A range node whose own rows counted
    /// histograms, which its set declines before evaluation, is refused, not
    /// answered.
    #[test]
    fn u9b7_2_the_arms_no_request_reaches() {
        use super::super::grouped::{
            Grid, GroupedOp, GroupedPush, PushedRangeFn, RangeAggOp, RangePush, RangeRows,
        };
        let grid = Grid {
            start_ms: 0,
            step_ms: 60_000,
            points: 3,
            lookback_ms: 300_000,
        };
        let push = || GroupedPush {
            op: GroupedOp::Max,
            selector: 0,
            metric_name: Some("m".to_string()),
            gids: vec![0],
            fingerprints: vec![Fingerprint::from_raw(5)],
            groups: vec![(pulsus_promql::Labels::default(), None::<String>)],
            grid,
            expr_pos: 0,
            instant: false,
        };
        let again = |then: Then| {
            let follow = FollowUp {
                self_pos: 1,
                then,
                push: push(),
                window: (0, 120_000),
                shape: super::super::render::grouped::RunShape::PerSeries,
            };
            let direct = Sent::Reply(NodeReply::instant(0, then, push(), Vec::new()));
            follow_results(
                vec![Ok(direct), Ok(Sent::Follow(follow))],
                vec![Ok(Vec::new())],
            )
            .into_iter()
            .map(|r| match r.expect("a reply").fired {
                Fired::Kept { again, .. } => again.map(|records| records.len()),
                Fired::Declined { .. } => panic!("nothing was counted"),
            })
            .collect::<Vec<_>>()
        };
        assert_eq!(again(Then::NONE), [None, None], "U9b7-2: none allowed");
        assert_eq!(
            again(Then::ROUTED),
            [Some(0), Some(0)],
            "U9b7-2: a re-read allowed"
        );
        let mut rows = RangeRows::default();
        rows.push_plain(super::super::grouped_rows::RangeAggRow {
            gid: vec![(String::new(), String::new())],
            gi: 0,
            agg: Some(1.0),
        });
        let node = NodeRows {
            self_pos: 0,
            rows: Rows::Range {
                push: RangePush {
                    op: RangeAggOp::Sum,
                    func: PushedRangeFn::Rate,
                    selector: 0,
                    metric_name: Some("m".to_string()),
                    grouping: None,
                    grid,
                    range_ms: 300_000,
                },
                rows,
                drop_name: true,
            },
        };
        let got = node.answer(&pulsus_promql::CancelToken::never());
        assert!(
            matches!(
                &got,
                Err(pulsus_promql::PromqlError::Unsupported { construct })
                    if construct == "a pushed node over histogram samples"
            ),
            "U9b7-2: a range over histograms is refused"
        );
    }

    /// **U9b7-4** (issue #989 step 9b-7): a range node's answer is its own:
    /// at its position, its rows' values at their steps, and each sample under
    /// the name rule the node was staged with.
    #[test]
    fn u9b7_4_a_range_nodes_answer_is_its_own() {
        use super::super::grouped::{Grid, PushedRangeFn, RangeAggOp, RangePush, RangeRows};
        for drop_name in [true, false] {
            let mut rows = RangeRows::default();
            rows.push_plain(super::super::grouped_rows::RangeAggRow {
                gid: vec![("job".to_string(), "x".to_string())],
                gi: 1,
                agg: Some(5.0),
            });
            let node = NodeRows {
                self_pos: 7,
                rows: Rows::Range {
                    push: RangePush {
                        op: RangeAggOp::Sum,
                        func: PushedRangeFn::Rate,
                        selector: 0,
                        metric_name: Some("m".to_string()),
                        grouping: None,
                        grid: Grid {
                            start_ms: 0,
                            step_ms: 60_000,
                            points: 3,
                            lookback_ms: 300_000,
                        },
                        range_ms: 300_000,
                    },
                    rows,
                    drop_name,
                },
            };
            let (at, node) = node
                .answer(&pulsus_promql::CancelToken::never())
                .expect("a node");
            let steps = node.vectors();
            let got: Vec<Vec<_>> = steps
                .iter()
                .map(|step| {
                    step.iter()
                        .map(|s| (s.labels.get("job"), s.t_ms, s.v.to_bits(), s.drop_name))
                        .collect()
                })
                .collect();
            assert_eq!(at, 7, "U9b7-4: its position");
            assert_eq!(
                got,
                [
                    vec![],
                    vec![(Some("x"), 60_000, 5f64.to_bits(), drop_name)],
                    vec![]
                ],
                "U9b7-4: its samples"
            );
        }
    }

    /// **T-P4a2-13**: each follow-up's runs go to the node they were sent
    /// for. Two `Follow`s (nodes 0 and 2) around a node that answered
    /// directly (node 1): node 0 takes runs of 7, node 2 runs of 2, node 1
    /// keeps its own.
    #[test]
    fn t_p4a2_13_each_follow_up_keeps_its_own_runs() {
        use super::super::grouped::{Grid, GroupedOp, GroupedPush, Run};
        let push = |id: u128| GroupedPush {
            op: GroupedOp::Count,
            selector: 0,
            metric_name: Some("m".to_string()),
            gids: vec![0],
            fingerprints: vec![Fingerprint::from_raw(id)],
            groups: vec![(pulsus_promql::Labels::default(), None::<String>)],
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 3,
                lookback_ms: 300_000,
            },
            expr_pos: 0,
            instant: false,
        };
        let run = |agg: f64| Run {
            gid: 0,
            gi_start: 0,
            gi_end: 2,
            agg,
            flags: None,
        };
        let follow = |position: usize, id: u128| {
            Ok(Sent::Follow(FollowUp {
                self_pos: position,
                then: Then::FOLLOW,
                push: push(id),
                window: (0, 120_000),
                shape: super::super::render::grouped::RunShape::PerSeries,
            }))
        };
        let direct = Ok(Sent::Reply(NodeReply::instant(
            1,
            Then::NONE,
            push(11),
            vec![run(5.0)],
        )));
        let got = follow_results(
            vec![follow(0, 10), direct, follow(2, 12)],
            vec![Ok(vec![run(7.0)]), Ok(vec![run(2.0)])],
        );
        let seen: Vec<(usize, Fingerprint, Vec<u64>)> = got
            .into_iter()
            .map(|reply| match reply {
                Ok(NodeReply {
                    node:
                        NodeRows {
                            self_pos,
                            rows: Rows::Instant { push, runs },
                        },
                    fired: Fired::Kept { again: None, .. },
                    ..
                }) => (
                    self_pos,
                    push.fingerprints[0],
                    runs.iter().map(|r| r.agg.to_bits()).collect(),
                ),
                _ => panic!("every node kept, with its runs"),
            })
            .collect();
        assert_eq!(
            seen,
            vec![
                (0, Fingerprint::from_raw(10), vec![7f64.to_bits()]),
                (1, Fingerprint::from_raw(11), vec![5f64.to_bits()]),
                (2, Fingerprint::from_raw(12), vec![2f64.to_bits()]),
            ]
        );
    }

    /// **T-P4r-5**: a push of four members in four groups, on a range grid,
    /// sends the per-series statement: no reading copied onto the chart
    /// points, one grouping by group.
    #[test]
    fn t_p4r_5_a_push_of_one_member_a_group_reads_per_series() {
        use super::super::grouped::{Grid, GroupedOp, GroupedPush};
        let fingerprints: Vec<Fingerprint> = (1..=4u128).map(Fingerprint::from_raw).collect();
        let push = GroupedPush {
            op: GroupedOp::Max,
            selector: 0,
            metric_name: Some("m".to_string()),
            gids: vec![0, 1, 2, 3],
            fingerprints,
            groups: (0..4)
                .map(|i| {
                    (
                        pulsus_promql::Labels::new([("g".to_string(), i.to_string())]),
                        None::<String>,
                    )
                })
                .collect(),
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 10,
                lookback_ms: 300_000,
            },
            expr_pos: 0,
            instant: false,
        };
        let stmt = grouped_statement(
            &crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &no_tenant(),
            ),
            "metric_samples",
            "metric_hist_samples",
            &push,
            -300_000,
            540_000,
            super::super::render::grouped::RunShape::of(
                push.grid,
                -300_000,
                540_000,
                push.run_form(),
            ),
        )
        .expect("four members send a statement");
        let sql = stmt.sql();
        assert!(!sql.contains("arrayJoin(range("), "{sql}");
        assert_eq!(sql.matches("GROUP BY gid").count(), 1, "{sql}");
    }

    /// Issue #904 part 2, U1: a shape-B node is ONE run statement over all
    /// its members, however many there are; an empty resolution is none.
    #[test]
    fn a_grouped_read_is_one_statement() {
        use super::super::grouped::{Grid, GroupedOp, GroupedPush};
        let fingerprints: Vec<Fingerprint> = (1..=1001u128).map(Fingerprint::from_raw).collect();
        let mut push = GroupedPush {
            op: GroupedOp::Max,
            selector: 0,
            metric_name: Some("m".to_string()),
            gids: (0..fingerprints.len() as u32).map(|i| i % 3).collect(),
            fingerprints,
            groups: (0..3)
                .map(|i| {
                    (
                        pulsus_promql::Labels::new([("g".to_string(), i.to_string())]),
                        None::<String>,
                    )
                })
                .collect(),
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 10,
                lookback_ms: 300_000,
            },
            expr_pos: 0,
            instant: false,
        };
        let sql = grouped_statement(
            &crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &no_tenant(),
            ),
            "metric_samples",
            "metric_hist_samples",
            &push,
            -300_000,
            540_000,
            super::super::render::grouped::RunShape::of(
                push.grid,
                -300_000,
                540_000,
                push.run_form(),
            ),
        )
        .expect("1,001 members send a statement");
        let sql = sql.sql();
        assert_eq!(sql.matches(" AS fps").count(), 1, "one fingerprint array");
        assert!(
            sql.contains(&sample::render_fingerprint_array(&sql_literals(
                &push.fingerprints
            ))),
            "the statement carries every member"
        );
        push.fingerprints.clear();
        push.gids.clear();
        assert_eq!(
            grouped_statement(
                &crate::metrics::compiled::tests::compiled_for(
                    &crate::metrics::compiled::tests::TEST_GRID,
                    &no_tenant()
                ),
                "metric_samples",
                "metric_hist_samples",
                &push,
                -300_000,
                540_000,
                super::super::render::grouped::RunShape::of(
                    push.grid,
                    -300_000,
                    540_000,
                    push.run_form()
                ),
            ),
            None,
            "an empty resolution sends nothing"
        );
    }

    /// Issue #635 part 3, U1: a selector with no metric name and no
    /// `__name__` matcher resolves through the label index; one with a
    /// `__name__` matcher, or with a concrete name, does not.
    #[test]
    fn a_selector_with_no_name_and_no_name_matcher_resolves_through_the_index() {
        let selector = |query: &str| {
            let expr = pulsus_promql::parser::parse(query).expect("parse");
            let params = MetricQueryParams {
                start_ms: 0,
                end_ms: 0,
                step_ms: 0,
                peer_view: None,
            }
            .plan_params(false, DEFAULT_LOOKBACK_MS);
            pulsus_promql::plan(&expr, params)
                .expect("plan")
                .selectors
                .remove(0)
        };
        for query in [r#"{job="api", status=~"5.."}"#, r#"{status=~"5.."}"#] {
            let sel = selector(query);
            assert_eq!(
                route(sel.metric_name.as_deref(), &sel.name_matchers),
                Route::Index,
                "{query}"
            );
        }
        for query in [
            r#"{__name__=~"m_1.*", job="api"}"#,
            r#"{__name__!="up", job="api"}"#,
            r#"up{job="api"}"#,
            r#"{__name__="up", job="api"}"#,
        ] {
            let sel = selector(query);
            assert_ne!(
                route(sel.metric_name.as_deref(), &sel.name_matchers),
                Route::Index,
                "{query}"
            );
        }
    }

    // --- probe_fanout_bound: issue #96 (retroactive re-review) ---

    /// Proves the too-broad guard still fires at the maximum config-
    /// accepted `promql_max_metric_fanout`
    /// (`pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING`) — the guard is
    /// NOT disable-able by any value config load accepts. Hermetic (no
    /// ClickHouse): exercises the exact `rows.len() as u64 > cap` decision
    /// extracted from `probe_distinct_names`.
    #[test]
    fn probe_fanout_bound_still_trips_at_the_max_accepted_cap() {
        let cap = pulsus_config::PROMQL_MAX_METRIC_FANOUT_CEILING;
        assert_eq!(
            probe_fanout_bound(cap as usize + 1, cap),
            Some(TooBroadReason::MetricFanout {
                matched: cap as usize + 1,
                cap,
            })
        );
        assert_eq!(probe_fanout_bound(cap as usize, cap), None);
    }

    /// Issue #133: the `info()` cardinality backstop still fires at the
    /// maximum config-accepted `promql_max_info_series` — the guard is
    /// not disable-able by any value config load accepts. Hermetic:
    /// exercises the exact `total_series as u64 > cap` decision
    /// extracted from the name-less-selector fetch plan.
    #[test]
    fn info_cardinality_bound_still_trips_at_the_max_accepted_cap() {
        let cap = pulsus_config::PROMQL_MAX_INFO_SERIES_CEILING;
        assert_eq!(
            info_cardinality_bound(cap + 1, cap),
            Some(TooBroadReason::InfoCardinality {
                matched: cap as usize + 1,
                cap,
            })
        );
        assert_eq!(info_cardinality_bound(cap, cap), None);
    }

    // --- SampleBudget: issue #138 (the per-query evaluation sample
    // budget, `reader.promql_max_samples`) ---

    /// AC6 (exactness): cap = 3 admits charges 1–3 and rejects the 4th
    /// with the named `MetricSamples` reason — exactly-cap succeeds, the
    /// (cap+1)-th row errors.
    #[test]
    fn sample_budget_admits_exactly_cap_charges_and_rejects_the_next() {
        let budget = SampleBudget::new(3);
        for i in 1..=3 {
            assert!(budget.charge_one().is_ok(), "charge {i} of 3 must admit");
        }
        assert_eq!(
            budget.charge_one(),
            Err(TooBroadReason::MetricSamples { cap: 3 }),
            "the cap+1-th charge must reject with the named reason"
        );
        assert_eq!(
            budget.charge_one(),
            Err(TooBroadReason::MetricSamples { cap: 3 }),
            "an exhausted budget stays exhausted"
        );
    }

    /// AC6 (concurrency): two threads hammering one shared budget admit
    /// exactly `cap` charges in total — `fetch_add`'s unique prior count
    /// per caller makes admission exact, never approximately-cap.
    #[test]
    fn sample_budget_admits_exactly_cap_across_two_threads() {
        let cap: u64 = 10_000;
        let budget = SampleBudget::new(cap);
        let admitted = std::sync::atomic::AtomicU64::new(0);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    for _ in 0..cap {
                        if budget.charge_one().is_ok() {
                            admitted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        assert_eq!(
            admitted.load(std::sync::atomic::Ordering::Relaxed),
            cap,
            "exactly cap admissions across concurrent chargers"
        );
    }

    /// AC5 (#133-class use-site proof): the guard still fires at the
    /// maximum config-accepted `reader.promql_max_samples`
    /// (`pulsus_config::PROMQL_MAX_SAMPLES_CEILING`) — not disable-able by
    /// any value config load accepts. Seeded counter (`eval_gate`'s
    /// precedent), never a 5×10^10-iteration loop.
    #[test]
    fn sample_budget_still_trips_at_the_max_accepted_cap() {
        let ceiling = pulsus_config::PROMQL_MAX_SAMPLES_CEILING;
        let budget = SampleBudget::new(ceiling);
        budget.seed(ceiling - 1);
        assert!(
            budget.charge_one().is_ok(),
            "the ceiling-th row itself must still admit (exactly-cap succeeds)"
        );
        assert_eq!(
            budget.charge_one(),
            Err(TooBroadReason::MetricSamples { cap: ceiling }),
            "the ceiling+1-th row must reject even at the max accepted cap"
        );
    }

    // --- Issue #35: full-shape parse bound (metrics read path) ---

    /// Issue #398 AC M1: every metrics read carries the per-query memory
    /// ceiling and throws rather than spills. This NARROWS the standing
    /// "budgets are out of scope for the metrics path" decision recorded on
    /// `metrics_read_settings` — byte budgets stay out, the memory ceiling
    /// comes in — so the byte-budget keys must still be absent.
    #[test]
    fn metrics_read_settings_carry_the_memory_ceiling() {
        let settings = metrics_read_settings(TEST_READ_MEM, false, Some(5));
        assert_eq!(
            settings.get("max_memory_usage"),
            Some(TEST_READ_MEM.to_string().as_str())
        );
        assert_eq!(
            settings.get("max_bytes_before_external_group_by"),
            Some("0")
        );
        assert_eq!(
            settings.get("max_bytes_to_read"),
            None,
            "byte budgets remain out of scope for the metrics path (issue #398 narrows that \
             decision, it does not reverse it)"
        );
        // Issue #913 (D8): a lookup that matches nothing stays one empty
        // row, whatever a profile says.
        assert_eq!(
            settings.get("empty_result_for_aggregation_by_empty_set"),
            Some("0")
        );
        // The `SqlFallback` variant layers on top and must keep both.
        for distributed in [false, true] {
            let series = series_read_settings(TEST_READ_MEM, distributed, false, Some(5));
            assert_eq!(
                series.get("max_memory_usage"),
                Some(TEST_READ_MEM.to_string().as_str()),
                "series_read_settings(distributed={distributed}) must carry the ceiling"
            );
            assert_eq!(series.get("max_bytes_before_external_group_by"), Some("0"));
            assert_eq!(
                series.get("empty_result_for_aggregation_by_empty_set"),
                Some("0"),
                "series_read_settings(distributed={distributed}) must pin the empty set"
            );
        }
    }

    /// Issue #398 AC M4: the background label-cache refresh sweep — the one
    /// metrics ClickHouse read that sent `QuerySettings::new()`, i.e. no
    /// bound at all — carries the same ceiling. It is bounded rather than
    /// exempted: an exemption would leave one unbounded metrics read
    /// competing for server memory, which is the carve-out shape #398
    /// exists to remove.
    #[test]
    fn label_cache_sweep_carries_the_memory_ceiling() {
        let settings = crate::metrics::refresh::sweep_settings(TEST_READ_MEM);
        assert_eq!(
            settings.get("max_memory_usage"),
            Some(TEST_READ_MEM.to_string().as_str())
        );
        assert_eq!(
            settings.get("max_bytes_before_external_group_by"),
            Some("0")
        );
        // Issue #623: the label side nests the series read, and the join
        // is the plain hash join.
        assert_eq!(settings.get("distributed_product_mode"), Some("local"));
        assert_eq!(settings.get("join_algorithm"), Some("hash"));
        // U42 (issue #778, addendum 6): the sweep names its task.
        assert_eq!(
            settings.get("log_comment"),
            Some("background:label-cache-sweep")
        );
        // Issue #880: every cache statement reads every shard and refuses
        // a replica 30 s or more behind, whatever the server is set to.
        assert_eq!(settings.get("skip_unavailable_shards"), Some("0"));
        assert_eq!(
            settings.get("max_replica_delay_for_distributed_queries"),
            Some("30")
        );
        assert_eq!(
            settings.get("fallback_to_stale_replicas_for_distributed_queries"),
            Some("0")
        );
        assert_eq!(settings.get("prefer_localhost_replica"), Some("1"));
    }

    #[test]
    fn metrics_read_settings_sets_the_raised_query_text_cap() {
        let settings = metrics_read_settings(TEST_READ_MEM, false, Some(5));
        assert_eq!(
            settings.get("max_query_size"),
            Some(crate::querytext::MAX_QUERY_TEXT_BYTES.to_string().as_str())
        );
    }

    /// Acceptance criterion 3: the metrics path's own default-scale
    /// envelope (50,000 fingerprints) fits under the raised cap while exceeding ClickHouse's
    /// 262,144-byte default — proving the newly-sent setting is
    /// load-bearing here too (the fetch previously sent NO settings at
    /// all).
    #[test]
    fn metrics_default_envelope_fits_the_query_text_cap_and_exceeds_the_ch_default() {
        let fps: Vec<FpLiteral> =
            std::iter::repeat_n(Fingerprint::from_raw(u128::MAX).sql_literal(), 50_000).collect();
        let sql = sample::sample_fetch_multi(&no_tenant(), "metric_samples", &fps, 0, i64::MAX)
            .expect("fits");
        let bytes = sql.len() as u64;
        assert!(
            bytes > 262_144,
            "default-scale envelope SQL ({bytes} B) must exceed the ClickHouse default cap to \
             prove the raised setting is load-bearing"
        );
        assert!(
            crate::querytext::ensure_query_text_fits(&sql).is_ok(),
            "default-scale envelope SQL ({bytes} B) must fit under the 8 MiB cap"
        );
    }

    /// A ceiling-scale fan-out (near `PROMQL_MAX_METRIC_FANOUT_CEILING`)
    /// would render a list past [`crate::querytext::MAX_QUERY_TEXT_BYTES`] —
    /// the builder's own preflight refuses it as `QueryTextBytes` before
    /// any text is built (issue #399), instead of ClickHouse hitting an
    /// opaque parse error.
    #[test]
    fn metrics_ceiling_scale_envelope_is_rejected_by_the_guard() {
        let fps: Vec<FpLiteral> =
            std::iter::repeat_n(Fingerprint::from_raw(u128::MAX).sql_literal(), 1_000_000)
                .collect();
        match sample::sample_fetch_multi(&no_tenant(), "metric_samples", &fps, 0, i64::MAX) {
            Err(TooBroadReason::QueryTextBytes { .. }) => {}
            other => panic!(
                "expected QueryTextBytes rejection, got {:?}",
                other.map(|sql| format!("a {}-byte statement", sql.len()))
            ),
        }
    }

    // --- Issue #136: SqlFallback settings gate the local product mode ---

    #[test]
    fn series_read_settings_carries_the_read_settings_and_omits_local_product_mode_unclustered() {
        let unclustered = format!(
            "{:?}",
            series_read_settings(TEST_READ_MEM, false, false, Some(5))
        );
        assert!(
            unclustered.contains("max_query_size"),
            "missing max_query_size in {unclustered}"
        );
        assert!(
            !unclustered.contains("distributed_product_mode"),
            "the local-product rewrite is clustered-only: {unclustered}"
        );
    }

    #[test]
    fn series_read_settings_adds_the_local_product_mode_when_clustered() {
        let clustered = format!(
            "{:?}",
            series_read_settings(TEST_READ_MEM, true, false, Some(5))
        );
        assert!(clustered.contains("max_query_size"));
        assert!(clustered.contains("distributed_product_mode"));
        assert!(clustered.contains("local"));
    }

    /// U2b (issue #501 part 2): each exemplar statement's own settings
    /// over the series reads' settings.
    #[test]
    fn the_exemplar_statements_carry_their_settings() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        let get = |st, distributed, key: &str| {
            exemplar_settings(st, TEST_READ_MEM, distributed, false, Some(5))
                .get(key)
                .map(str::to_string)
        };
        let some = |v: &str| Some(v.to_string());
        for distributed in [false, true] {
            for st in [Count, Rows, Thinned, Series] {
                assert_eq!(
                    get(st, distributed, "max_memory_usage"),
                    Some(TEST_READ_MEM.to_string()),
                    "{st:?} {distributed}: the series read settings"
                );
                let byte_bound = st != Count;
                assert_eq!(
                    get(st, distributed, "max_result_bytes"),
                    byte_bound.then(|| "268435456".to_string()),
                    "{st:?} {distributed}"
                );
                // An answer pin on every statement (#603 follow-up).
                assert_eq!(
                    get(st, distributed, "result_overflow_mode"),
                    some("throw"),
                    "{st:?} {distributed}"
                );
                if byte_bound {
                    assert_eq!(get(st, distributed, "max_block_size"), some("4096"));
                }
                let capped = st == Rows;
                assert_eq!(
                    get(st, distributed, "max_rows_to_group_by"),
                    capped.then(|| "100000".to_string()),
                    "{st:?} {distributed}"
                );
                // An answer pin on every statement (#603 follow-up).
                assert_eq!(
                    get(st, distributed, "group_by_overflow_mode"),
                    some("throw"),
                    "{st:?} {distributed}"
                );
                let merged = distributed && matches!(st, Rows | Series);
                assert_eq!(
                    get(
                        st,
                        distributed,
                        "optimize_distributed_group_by_sharding_key"
                    ),
                    merged.then(|| "0".to_string()),
                    "{st:?} {distributed}"
                );
                assert_eq!(
                    get(st, distributed, "distributed_product_mode"),
                    distributed.then(|| "local".to_string()),
                    "{st:?} {distributed}"
                );
                assert_eq!(
                    get(st, distributed, "optimize_skip_unused_shards"),
                    some("0"),
                    "{st:?} {distributed}"
                );
            }
        }
    }

    /// **U2 (issue #18 part 2c): the request-path settings builders carry
    /// the lag guard.** `metrics_read_settings`, `series_read_settings` and
    /// each `exemplar_settings`, clustered or not, set the configured delay,
    /// stale replicas as the last resort, and the local copy preferred.
    /// Which statements keep the guard when sent is `ReadSettings::of`'s
    /// (U8). The label cache's own guard is in
    /// `label_cache_sweep_carries_the_memory_ceiling` (issue #880).
    #[test]
    fn the_read_builders_carry_the_lag_guard() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        for distributed in [false, true] {
            let mut builders: Vec<(String, QuerySettings)> = vec![
                (
                    "metrics_read_settings".to_string(),
                    metrics_read_settings(TEST_READ_MEM, false, Some(7)),
                ),
                (
                    "series_read_settings".to_string(),
                    series_read_settings(TEST_READ_MEM, distributed, false, Some(7)),
                ),
            ];
            for st in [Count, Rows, Thinned, Series] {
                builders.push((
                    format!("exemplar_settings({st:?})"),
                    exemplar_settings(st, TEST_READ_MEM, distributed, false, Some(7)),
                ));
            }
            for (builder, settings) in &builders {
                for (name, want) in [
                    ("max_replica_delay_for_distributed_queries", "7"),
                    ("fallback_to_stale_replicas_for_distributed_queries", "1"),
                    ("prefer_localhost_replica", "1"),
                ] {
                    assert_eq!(
                        settings.get(name),
                        Some(want),
                        "{builder}, distributed {distributed}: {name}"
                    );
                }
            }
        }
    }

    /// MU (#603 follow-up): every metrics settings root, and every builder
    /// over it, carries the answer pins with pruning off and the option as
    /// configured, clustered or not.
    #[test]
    fn every_metrics_read_carries_the_answer_pins() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        for skip in [false, true] {
            let pins = QuerySettings::new().answer_pins(false, skip);
            for distributed in [false, true] {
                let mut builders: Vec<(String, QuerySettings)> = vec![
                    (
                        "metrics_read_settings".to_string(),
                        metrics_read_settings(TEST_READ_MEM, skip, Some(5)),
                    ),
                    (
                        "series_read_settings".to_string(),
                        series_read_settings(TEST_READ_MEM, distributed, skip, Some(5)),
                    ),
                ];
                for st in [Count, Rows, Thinned, Series] {
                    builders.push((
                        format!("exemplar_settings({st:?})"),
                        exemplar_settings(st, TEST_READ_MEM, distributed, skip, Some(5)),
                    ));
                }
                for (builder, settings) in &builders {
                    for name in pulsus_clickhouse::ANSWER_PIN_NAMES {
                        assert_eq!(
                            settings.get(name),
                            pins.get(name),
                            "{builder}, distributed {distributed}, skip {skip}: {name}"
                        );
                    }
                }
            }
        }
    }

    /// Every metrics settings root, and every builder over it, turns off
    /// `optimize_empty_string_comparisons`, so a default-tenant read keeps
    /// its `org_id = ''` term and reads in key order.
    #[test]
    fn every_metrics_read_keeps_the_empty_tenant_in_key_order() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        for distributed in [false, true] {
            let mut builders: Vec<(String, QuerySettings)> = vec![
                (
                    "metrics_read_settings".to_string(),
                    metrics_read_settings(TEST_READ_MEM, false, Some(5)),
                ),
                (
                    "series_read_settings".to_string(),
                    series_read_settings(TEST_READ_MEM, distributed, false, Some(5)),
                ),
            ];
            for st in [Count, Rows, Thinned, Series] {
                builders.push((
                    format!("exemplar_settings({st:?})"),
                    exemplar_settings(st, TEST_READ_MEM, distributed, false, Some(5)),
                ));
            }
            for (builder, settings) in &builders {
                assert_eq!(
                    settings.get("optimize_empty_string_comparisons"),
                    Some("0"),
                    "{builder}, distributed {distributed}"
                );
            }
        }
    }

    // --- listed_statements / fetch_all_concurrently: cross-chunk merge
    // determinism (code review round 1, finding 3) ---

    #[test]
    fn listed_statements_sort_fingerprints_before_rendering() {
        // Unsorted input: chunk_size large enough for one chunk, so the
        // single resulting SQL's `IN (...)` list must read ascending
        // regardless of input order.
        let sqls = listed_statements(
            &crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &no_tenant(),
            ),
            "metric_samples",
            "metric_hist_samples",
            sql_literals(&[
                Fingerprint::from_raw(3),
                Fingerprint::from_raw(1),
                Fingerprint::from_raw(2),
            ]),
            0,
            100,
            crate::querytext::MAX_QUERY_TEXT_BYTES,
        );
        assert_eq!(sqls.len(), 1);
        assert!(
            sqls[0].sql().contains("IN ('1', '2', '3')"),
            "got: {}",
            sqls[0].sql()
        );
    }

    /// **R4b (#835 addendum): one paired statement while it fits the text
    /// limit, today's chunks or today's two past it.**
    #[test]
    fn a_read_is_one_statement_until_the_text_limit() {
        let tenant = no_tenant();
        let fps: Vec<Fingerprint> = (1..=1_200).map(Fingerprint::from_raw).collect();
        let lits = sql_literals(&fps);
        let one = sample::paired_fetch(
            &tenant,
            "metric_samples",
            "metric_hist_samples",
            sample::PairedSeries::List(&lits),
            0,
            100,
        );
        let len = crate::logql::exec::escape_query_placeholders(&one).len() as u64;
        // Issue #989 step 6.3a: compared by their texts.
        let listed = |cap| -> Vec<String> {
            listed_statements(
                &crate::metrics::compiled::tests::compiled_for(
                    &crate::metrics::compiled::tests::TEST_GRID,
                    &tenant,
                ),
                "metric_samples",
                "metric_hist_samples",
                sql_literals(&fps),
                0,
                100,
                cap,
            )
            .iter()
            .map(|s| s.sql().to_string())
            .collect()
        };
        assert_eq!(listed(len + 1), vec![one.clone()], "listed: over, one");
        let chunks: Vec<String> = sample::chunk_fingerprints(&lits, sample::CHUNK_THRESHOLD)
            .into_iter()
            .map(|chunk| {
                sample::paired_fetch(
                    &tenant,
                    "metric_samples",
                    "metric_hist_samples",
                    sample::PairedSeries::List(chunk),
                    0,
                    100,
                )
            })
            .collect();
        assert_eq!(chunks.len(), 3);
        assert_eq!(listed(len), chunks, "listed: under, today's chunks paired");
        let ten = &lits[..10];
        let one = sample::paired_fetch(
            &tenant,
            "metric_samples",
            "metric_hist_samples",
            sample::PairedSeries::List(ten),
            0,
            100,
        );
        let len = crate::logql::exec::escape_query_placeholders(&one).len() as u64;
        // Issue #989 step 6.3a: compared by their texts.
        let multi = |cap| -> Vec<String> {
            match multi_statements(
                &crate::metrics::compiled::tests::compiled_for(
                    &crate::metrics::compiled::tests::TEST_GRID,
                    &tenant,
                ),
                "metric_samples",
                "metric_hist_samples",
                &sample::FittedSet::of(ten.to_vec()).expect("fits the set limit"),
                0,
                100,
                cap,
            ) {
                MultiSql::One(one) => vec![one.sql().to_string()],
                MultiSql::Two { sql, hist_sql } => {
                    vec![sql.sql().to_string(), hist_sql.sql().to_string()]
                }
            }
        };
        assert_eq!(multi(len + 1), vec![one], "multi: over, one");
        assert_eq!(
            multi(len),
            vec![
                sample::sample_fetch_multi(&tenant, "metric_samples", ten, 0, 100).expect("sql"),
                sample::hist_sample_fetch_multi(&tenant, "metric_hist_samples", ten, 0, 100)
                    .expect("sql"),
            ],
            "multi: under, today's two"
        );
    }

    #[test]
    fn listed_statements_split_at_the_chunk_threshold_past_the_text_limit() {
        let fps: Vec<Fingerprint> = (0..1_200).map(Fingerprint::from_raw).collect();
        // Past the text limit only (#835 addendum).
        let sqls = listed_statements(
            &crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &no_tenant(),
            ),
            "metric_samples",
            "metric_hist_samples",
            sql_literals(&fps),
            0,
            100,
            1,
        );
        assert_eq!(sqls.len(), 3);
    }

    /// A mock fetch layer whose **earlier-dispatched** SQL (identified by
    /// a marker substring standing in for "covers the smaller
    /// fingerprints") deliberately sleeps *longer* than its later-
    /// dispatched sibling, so it completes *after* it — proving the merged
    /// output's order tracks dispatch order, not completion order.
    #[tokio::test(flavor = "multi_thread")]
    async fn fetch_all_concurrently_merges_in_dispatch_order_despite_reversed_completion() {
        let sqls = vec!["chunk_a(1,2)".to_string(), "chunk_b(3,4)".to_string()];
        let rows = fetch_all_concurrently(sqls, |sql| async move {
            let fps: Vec<Fingerprint> = if sql.starts_with("chunk_a") {
                // Dispatched first, but finishes last.
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                vec![Fingerprint::from_raw(1), Fingerprint::from_raw(2)]
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                vec![Fingerprint::from_raw(3), Fingerprint::from_raw(4)]
            };
            Ok(fps
                .into_iter()
                .enumerate()
                .map(|(i, fp)| SampleRow {
                    fingerprint: fp,
                    unix_milli: 0,
                    value: i as f64,
                })
                .collect())
        })
        .await
        .unwrap();

        let fingerprints: Vec<Fingerprint> = rows.iter().map(|r| r.fingerprint).collect();
        assert_eq!(
            fingerprints,
            [1, 2, 3, 4].map(Fingerprint::from_raw),
            "merged rows must stay in dispatch order even though chunk_a completed after chunk_b"
        );
    }

    /// The same reversed-completion scenario, but asserting the
    /// **aggregation result** (Kahan/Neumaier sum) is bit-identical to a
    /// reference computed from a single, already-ordered, unchunked fetch
    /// — proving the merge doesn't just "look" ordered but actually feeds
    /// the evaluator identical input to what an unchunked fetch would.
    #[tokio::test(flavor = "multi_thread")]
    async fn fetch_all_concurrently_result_matches_a_single_chunk_reference_bit_for_bit() {
        let values: HashMap<Fingerprint, f64> = [(1, 1e100), (2, 1.0), (3, 2.0), (4, -1e100)]
            .into_iter()
            .map(|(fp, v)| (Fingerprint::from_raw(fp), v))
            .collect();
        let make_rows = |fps: &[Fingerprint]| -> Vec<SampleRow> {
            fps.iter()
                .map(|&fp| SampleRow {
                    fingerprint: fp,
                    unix_milli: 0,
                    value: values[&fp],
                })
                .collect()
        };

        // Chunked (2 chunks of 2), fetched concurrently with reversed
        // completion order (mirrors the test above).
        let chunked_sqls = vec!["chunk_a(1,2)".to_string(), "chunk_b(3,4)".to_string()];
        let chunked_rows = fetch_all_concurrently(chunked_sqls, |sql| async move {
            if sql.starts_with("chunk_a") {
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                Ok(make_rows(&[
                    Fingerprint::from_raw(1),
                    Fingerprint::from_raw(2),
                ]))
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                Ok(make_rows(&[
                    Fingerprint::from_raw(3),
                    Fingerprint::from_raw(4),
                ]))
            }
        })
        .await
        .unwrap();

        // Reference: a single "chunk" covering every fingerprint, no
        // concurrency, no reordering possible.
        let reference_sqls = vec!["single_chunk(1,2,3,4)".to_string()];
        let reference_rows = fetch_all_concurrently(reference_sqls, |_sql| async move {
            Ok(make_rows(&[
                Fingerprint::from_raw(1),
                Fingerprint::from_raw(2),
                Fingerprint::from_raw(3),
                Fingerprint::from_raw(4),
            ]))
        })
        .await
        .unwrap();

        let labels_by_fp: HashMap<Fingerprint, LabelSet> = (1..=4)
            .map(|fp| (Fingerprint::from_raw(fp), ls(&[("job", "a")])))
            .collect();
        let chunked_series = group_rows(chunked_rows, &labels_by_fp, "m");
        let reference_series = group_rows(reference_rows, &labels_by_fp, "m");

        let to_vector = |series: &[FetchedSeries]| -> Vec<InstantSample> {
            series
                .iter()
                .map(|sample| InstantSample {
                    labels: sample.labels.clone(),
                    metric_name: None,
                    drop_name: false,
                    t_ms: 0,
                    v: sample.samples[0].v,
                    h: None,
                })
                .collect()
        };
        let zero_pos = || aggregation::AggPos {
            expr_pos: 0,
            param_pos: 0,
            self_pos: 0,
        };
        let chunked_sum = aggregation::aggregate(
            pulsus_promql::AggOp::Sum,
            &to_vector(&chunked_series),
            None,
            None,
            zero_pos(),
            &mut pulsus_promql::Annotations::new(),
        )
        .unwrap();
        let reference_sum = aggregation::aggregate(
            pulsus_promql::AggOp::Sum,
            &to_vector(&reference_series),
            None,
            None,
            zero_pos(),
            &mut pulsus_promql::Annotations::new(),
        )
        .unwrap();

        assert_eq!(chunked_sum, reference_sum);
        // Also pin the actual Neumaier-compensated value (the classic
        // large-value-cancellation case, math.rs's own golden): naive
        // summation of these four values in this order loses everything
        // but the finite terms; Neumaier recovers 1.0 + 2.0 = 3.0 exactly.
        assert_eq!(chunked_sum[0].v, 3.0);
    }

    /// Builds a deliberately heavy in-memory range eval (a group_right
    /// binop over many series × steps) — a synthetic, ClickHouse-free
    /// stand-in for a multi-hundred-ms production query. Rebuilt per call
    /// (rather than cloned) so each arm of the reactor gate gets its own
    /// owned `plan`/`data`.
    fn heavy_eval_fixture() -> (pulsus_promql::QueryPlan, pulsus_promql::SeriesData) {
        use pulsus_promql::{FetchedSeries, Labels, PlanParams, Sample, SeriesData};
        const GROUPS: usize = 8;
        const MANY: usize = 8;
        const STEPS: i64 = 200;
        const STEP_MS: i64 = 15_000;
        let params = PlanParams {
            start_ms: 0,
            end_ms: (STEPS - 1) * STEP_MS,
            step_ms: STEP_MS,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let expr = pulsus_promql::parse("foo / on(g) group_right bar").unwrap();
        let plan = pulsus_promql::plan(&expr, params).unwrap();
        let samples = |base: f64| -> Vec<Sample> {
            (0..STEPS)
                .map(|k| Sample::float(k * STEP_MS, base + k as f64))
                .collect()
        };
        let mut data = SeriesData::new();
        for sel in &plan.selectors {
            let name = sel.metric_name.clone().unwrap();
            let mut series = Vec::new();
            if name == "foo" {
                for group in 0..GROUPS {
                    series.push(FetchedSeries {
                        fingerprint: Fingerprint::from_raw(u128::from(group as u64)),
                        metric_name: Some("foo".to_string()),
                        labels: Labels::new([("g".to_string(), format!("g{group}"))]),
                        samples: samples(1.0),
                        start_ts: None,
                        raw_overlay: None,
                    });
                }
            } else {
                let mut fp = 100_000u64;
                for group in 0..GROUPS {
                    for member in 0..MANY {
                        series.push(FetchedSeries {
                            fingerprint: Fingerprint::from_raw(u128::from(fp)),
                            metric_name: Some("bar".to_string()),
                            labels: Labels::new([
                                ("g".to_string(), format!("g{group}")),
                                ("inst".to_string(), format!("i{member}")),
                                ("region".to_string(), "us-east-1".to_string()),
                            ]),
                            samples: samples(2.0),
                            start_ts: None,
                            raw_overlay: None,
                        });
                        fp += 1;
                    }
                }
            }
            data.insert(sel.id, series);
        }
        (plan, data)
    }

    /// Issue #93 (finding 2 — the reactor-non-starvation gate): on a
    /// SINGLE-THREADED (`current_thread`) runtime, a concurrently-spawned
    /// cooperative task can only run when the driving future YIELDS to the
    /// scheduler. `evaluate_offloaded` awaits `spawn_blocking`, so it
    /// yields while the CPU-bound eval runs on the blocking pool — the
    /// concurrent task is polled and makes progress DURING the eval. The
    /// contrast arm runs the SAME eval INLINE (await-free, exactly the
    /// pre-#93 shape): it never yields, so the concurrent task is starved —
    /// the failure mode the fix removes. Both assertions are booleans
    /// ("did it make progress at all"), never a wall-time bound, so the
    /// gate is robust on a loaded CI box.
    #[tokio::test(flavor = "current_thread")]
    async fn offloaded_evaluate_does_not_starve_the_reactor() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        // --- OFFLOAD path (the fix): the eval runs off-reactor, so the
        // --- concurrent task completes while it is in flight.
        let (plan, data) = heavy_eval_fixture();
        let progressed = Arc::new(AtomicBool::new(false));
        let flag = progressed.clone();
        tokio::spawn(async move { flag.store(true, Ordering::SeqCst) });
        // No `.await` between the spawn and here: the task cannot have run
        // yet on a current_thread runtime.
        assert!(
            !progressed.load(Ordering::SeqCst),
            "sanity: the spawned task must not run before the driver yields"
        );
        let gate = crate::eval_gate::EvalGate::new(crate::eval_gate::DEFAULT_EVAL_CONCURRENCY);
        let out = evaluate_offloaded(&gate, plan, data, pulsus_promql::evaluate_cancellable)
            .await
            .unwrap();
        assert!(
            progressed.load(Ordering::SeqCst),
            "the concurrent task made progress during the offloaded eval — the reactor stayed live"
        );
        assert!(
            matches!(out.0, pulsus_promql::QueryValue::Matrix(ref m) if !m.is_empty()),
            "the heavy fixture must produce a non-empty matrix"
        );

        // --- CONTRAST (failure-mode proof): the identical eval run INLINE
        // --- on this runtime never yields, so the concurrent task starves.
        let (plan, data) = heavy_eval_fixture();
        let starved = Arc::new(AtomicBool::new(false));
        let flag = starved.clone();
        tokio::spawn(async move { flag.store(true, Ordering::SeqCst) });
        let inline = pulsus_promql::evaluate(&plan, &data).unwrap();
        assert!(
            !starved.load(Ordering::SeqCst),
            "inline (non-offloaded) eval starves the reactor: the concurrent task must NOT have run"
        );
        std::hint::black_box(&inline);
    }

    /// Issue #101 (AC6 — production wiring, made deterministic per the plan
    /// review): `evaluate_offloaded` takes an eval permit for the whole
    /// eval and releases it after. Proven without any wall-time race by
    /// holding the sole permit of an `EvalGate::new(1)` first, starting
    /// `evaluate_offloaded` (which must therefore QUEUE — `waiting == 1`),
    /// then releasing the held permit and asserting the eval completes and
    /// the permit is returned (`available == 1`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloaded_evaluate_holds_a_permit_for_the_eval_and_releases_it() {
        use std::sync::Arc;

        let gate = Arc::new(crate::eval_gate::EvalGate::new(1));
        // Hold the sole permit so the eval below is forced to queue.
        let held = gate.acquire().await;

        let (plan, data) = heavy_eval_fixture();
        let eval_gate = Arc::clone(&gate);
        let handle = tokio::spawn(async move {
            evaluate_offloaded(&eval_gate, plan, data, pulsus_promql::evaluate_cancellable)
                .await
                .unwrap()
        });

        // The eval cannot start while we hold the permit: it is queued.
        loop {
            if gate.snapshot().waiting == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            gate.snapshot().available,
            0,
            "the held permit blocks the eval from starting"
        );

        // Release the permit; the eval now runs to completion.
        drop(held);
        let out = handle.await.unwrap();
        assert!(
            matches!(out.0, pulsus_promql::QueryValue::Matrix(ref m) if !m.is_empty()),
            "the heavy fixture must produce a non-empty matrix"
        );
        assert_eq!(
            gate.snapshot().available,
            1,
            "the eval permit is returned after the blocking eval finishes"
        );
    }

    /// Issue #101 (AC6, strengthened per code-review round 1, then
    /// re-strengthened per group-D re-review comment 5011870282 / plan
    /// comment 5026188137): proves the permit is held for the WHOLE
    /// DURATION of the blocking eval *inside* `evaluate_offloaded`, not
    /// merely queued-before / released-after. This is AC2's counting-gate
    /// shape driven THROUGH `evaluate_offloaded`: `PERMITS + QUEUED` concurrent calls
    /// share an `EvalGate::new(N)`, and each injected eval closure counts
    /// the evals concurrently in flight *inside the offloaded blocking
    /// task* via a `fetch_max` (read only after every task joins — no race,
    /// no wall-time assert). If the permit were dropped before the spawn,
    /// all `PERMITS + QUEUED` eval closures would run at once and `max_seen` would
    /// exceed `PERMITS`. The closure ends by running the real
    /// `pulsus_promql::evaluate`, so the integration still exercises actual
    /// eval work.
    ///
    /// The round-1 version of this test had two defects, both fixed here:
    /// 1. **Vacuous-pass window:** `entered.acquire_many(N)` only proves the
    ///    first `PERMITS` closures entered — nothing forced the `QUEUED` excess
    ///    `evaluate_offloaded` calls to have been *polled* before the
    ///    assertions ran, so under the exact regression this test exists to
    ///    catch (permit dropped before `spawn_blocking`), the excess
    ///    closures over-admitted only if the scheduler happened to have run
    ///    them already. Fixed with a second rendezvous: loop until
    ///    `gate.snapshot().waiting == K` (every excess acquirer provably
    ///    reached the contended slow path), asserting
    ///    `entered.available_permits() == 0` on every iteration as an
    ///    over-admission tripwire. Termination is deterministic under any
    ///    scheduler — a correct gate makes every excess task eventually
    ///    register in `waiting`; a broken gate makes it eventually enter and
    ///    trip the in-loop assert instead.
    /// 2. **Counting window excluded the eval:** `in_flight.fetch_sub` used
    ///    to run *before* `pulsus_promql::evaluate`, so the concurrency
    ///    counter never observed the real evaluation. Fixed by moving the
    ///    decrement to *after* `evaluate` returns, so the counting window
    ///    now spans the real eval, not just the parked prefix.
    ///
    /// `contended_total == K` is a load-bearing identity precondition: it
    /// only holds because no permit is released (`release`/`admitted`)
    /// before the second rendezvous completes — every one of the first `PERMITS`
    /// holders is still parked, so exactly `PERMITS` fast-path successes and `QUEUED`
    /// slow-path acquisitions have occurred by that point.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloaded_evaluate_holds_its_permit_for_the_whole_eval_bounding_concurrency() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::sync::Semaphore as TokioSemaphore;

        const PERMITS: usize = 2;
        const QUEUED: usize = 3;

        let gate = Arc::new(crate::eval_gate::EvalGate::new(PERMITS));
        let release = Arc::new(AtomicBool::new(false));
        // Counts eval closures that have started running (i.e. hold a permit).
        let entered = Arc::new(TokioSemaphore::new(0));
        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..(PERMITS + QUEUED) {
            let gate = Arc::clone(&gate);
            let release = Arc::clone(&release);
            let entered = Arc::clone(&entered);
            let in_flight = Arc::clone(&in_flight);
            let max_seen = Arc::clone(&max_seen);
            let (plan, data) = heavy_eval_fixture();
            handles.push(tokio::spawn(async move {
                evaluate_offloaded(&gate, plan, data, move |plan, data, _cancel| {
                    // Runs on the blocking pool while the permit is held.
                    let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_seen.fetch_max(cur, Ordering::SeqCst);
                    entered.add_permits(1);
                    while !release.load(Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    // The counting window spans the real eval: decrement
                    // only after `evaluate` returns, not before it runs.
                    let out = pulsus_promql::evaluate(plan, data);
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    out
                })
                .await
                .unwrap()
            }));
        }

        // Wait until exactly N eval closures are running (parked on the
        // release flag); the K extra provably queue at the gate.
        let admitted = entered.acquire_many(PERMITS as u32).await.unwrap();
        assert_eq!(
            entered.available_permits(),
            0,
            "only N eval closures may run inside evaluate_offloaded while the gate is full"
        );
        assert!(
            max_seen.load(Ordering::SeqCst) <= PERMITS,
            "evaluate_offloaded must never run more than N eval closures concurrently"
        );
        assert_eq!(
            gate.snapshot().available,
            0,
            "the gate is fully occupied by the in-flight evals"
        );

        // Second rendezvous: force every excess call to be provably queued
        // at the gate before trusting the over-admission tripwire — closes
        // the round-1 vacuous-pass window (see doc comment above).
        loop {
            assert_eq!(
                entered.available_permits(),
                0,
                "over-admission: more than N eval closures entered while the gate is full"
            );
            if gate.snapshot().waiting == QUEUED as u64 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            gate.snapshot().available,
            0,
            "the gate is fully occupied by the in-flight evals"
        );
        assert_eq!(
            gate.snapshot().contended_total,
            QUEUED as u64,
            "exactly the K excess acquisitions take the contended slow path"
        );

        // Release everyone and let all N+K run to completion.
        drop(admitted);
        release.store(true, Ordering::SeqCst);
        for handle in handles {
            let out = handle.await.unwrap();
            assert!(
                matches!(out.0, pulsus_promql::QueryValue::Matrix(ref m) if !m.is_empty()),
                "each offloaded eval must produce the heavy fixture's non-empty matrix"
            );
        }

        assert_eq!(
            max_seen.load(Ordering::SeqCst),
            PERMITS,
            "the bound is tight: exactly N evals ran concurrently inside evaluate_offloaded"
        );
        assert_eq!(
            gate.snapshot().available,
            PERMITS,
            "every eval permit is returned after evaluate_offloaded completes"
        );
    }

    /// Issue #93 — proves the `CancelOnDrop` guard: aborting the task that
    /// is `.await`ing `evaluate_offloaded` drops its async frame, which
    /// must set the token the still-running blocking closure observes.
    ///
    /// The injected closure loops checking `cancel.is_cancelled()`,
    /// sleeping 1ms/iteration, up to a FINITE cap. Plan-review note 2: that
    /// cap (`CAP_ITERS * SLEEP` = 10s) is deliberately built to EXCEED the
    /// 5s liveness ceiling below — an uncancelled closure cannot finish
    /// its cap inside that window, so a broken (non-cancelling) `evaluate_
    /// offloaded` cannot pass this test by racing to completion; the
    /// `.expect` on the timeout panics instead. The 5s bound is a generous
    /// liveness ceiling on a boolean property (did cancellation get
    /// observed), never a race — a correct implementation observes
    /// cancellation within ~1ms of the abort and returns almost
    /// immediately.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborting_the_awaiter_mid_eval_is_observed_by_the_blocking_closure() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::sync::Semaphore as TokioSemaphore;

        // 10_000 * 1ms = 10s, deliberately > the 5s liveness ceiling below.
        const CAP_ITERS: u64 = 10_000;
        const SLEEP: Duration = Duration::from_millis(1);

        let gate = Arc::new(crate::eval_gate::EvalGate::new(
            crate::eval_gate::DEFAULT_EVAL_CONCURRENCY,
        ));
        let started = Arc::new(TokioSemaphore::new(0));
        let observed_cancel = Arc::new(AtomicBool::new(false));
        let finished_uncancelled = Arc::new(AtomicBool::new(false));

        let (plan, data) = heavy_eval_fixture();
        let eval_gate = Arc::clone(&gate);
        let eval_started = Arc::clone(&started);
        let oc = Arc::clone(&observed_cancel);
        let fu = Arc::clone(&finished_uncancelled);
        let awaiter = tokio::spawn(async move {
            evaluate_offloaded(&eval_gate, plan, data, move |plan, data, cancel| {
                // Signals the closure is running on the blocking pool
                // (holds the eval-gate permit) before the abort below.
                eval_started.add_permits(1);
                for _ in 0..CAP_ITERS {
                    if cancel.is_cancelled() {
                        oc.store(true, Ordering::SeqCst);
                        return pulsus_promql::evaluate(plan, data);
                    }
                    std::thread::sleep(SLEEP);
                }
                // Only reachable if cancellation was never observed — the
                // failure mode this test guards against.
                fu.store(true, Ordering::SeqCst);
                pulsus_promql::evaluate(plan, data)
            })
            .await
        });

        // Deterministically wait for the closure to start (no race on
        // "did the blocking closure even begin running yet").
        started.acquire().await.unwrap().forget();

        // Drops `evaluate_offloaded`'s async frame mid-`.await`, firing
        // the `CancelOnDrop` guard.
        awaiter.abort();

        tokio::time::timeout(Duration::from_secs(5), async {
            while !observed_cancel.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(
            "the blocking closure must observe cancellation within the 5s liveness ceiling \
             (a broken/uncancellable impl cannot finish its 10s finite cap in time)",
        );

        assert!(
            observed_cancel.load(Ordering::SeqCst),
            "the closure must have observed the cancel token"
        );
        assert!(
            !finished_uncancelled.load(Ordering::SeqCst),
            "the closure must bail via cancellation, never run its finite cap to completion"
        );
    }

    #[test]
    fn to_promql_labels_converts_and_sorts() {
        let labels = to_promql_labels(&ls(&[("job", "api"), ("env", "prod")]));
        assert_eq!(
            *labels.0,
            vec![
                ("env".to_string(), "prod".to_string()),
                ("job".to_string(), "api".to_string()),
            ]
        );
    }

    #[test]
    fn group_rows_groups_contiguous_same_fingerprint_rows() {
        let rows = vec![
            SampleRow {
                fingerprint: Fingerprint::from_raw(1),
                unix_milli: 0,
                value: 1.0,
            },
            SampleRow {
                fingerprint: Fingerprint::from_raw(1),
                unix_milli: 1000,
                value: 2.0,
            },
            SampleRow {
                fingerprint: Fingerprint::from_raw(2),
                unix_milli: 0,
                value: 5.0,
            },
        ];
        let mut labels_by_fp = HashMap::new();
        labels_by_fp.insert(Fingerprint::from_raw(1), ls(&[("job", "a")]));
        labels_by_fp.insert(Fingerprint::from_raw(2), ls(&[("job", "b")]));
        let series = group_rows(rows, &labels_by_fp, "up");
        assert_eq!(series.len(), 2);
        assert_eq!(series[0].fingerprint, Fingerprint::from_raw(1));
        assert_eq!(series[0].samples.len(), 2);
        assert_eq!(series[1].fingerprint, Fingerprint::from_raw(2));
        assert_eq!(series[1].samples.len(), 1);
    }

    #[test]
    fn group_rows_of_an_empty_input_is_empty() {
        assert!(group_rows(Vec::new(), &HashMap::new(), "up").is_empty());
    }

    // --- group_multi_rows (issue #85, M6-08c) ---

    /// F11 (issue #623): one multi fetch returns two IDs under two
    /// names. The rows carry no name; each series takes its name and its
    /// labels from its own ID's entry, float and histogram alike.
    #[test]
    fn a_multi_fetch_gives_each_id_its_own_name_and_labels() {
        let (first_id, second_id) = (Fingerprint::from_raw(7), Fingerprint::from_raw(9));
        let rows = vec![
            multi_float_row(first_id, 0, 1.0),
            multi_float_row(first_id, 1_000, 2.0),
            multi_float_row(second_id, 0, 9.0),
        ];
        let mut labels_by = HashMap::new();
        labels_by.insert(first_id, ("aaa".to_string(), ls(&[("job", "a")])));
        labels_by.insert(second_id, ("bbb".to_string(), ls(&[("job", "b")])));
        let series = group_multi_rows(rows.clone(), &labels_by);
        assert_eq!(series.len(), 2, "{series:?}");
        assert_eq!(series[0].fingerprint, first_id);
        assert_eq!(series[0].metric_name.as_deref(), Some("aaa"));
        assert_eq!(series[0].labels, to_promql_labels(&ls(&[("job", "a")])));
        assert_eq!(series[0].samples.len(), 2);
        assert_eq!(series[1].fingerprint, second_id);
        assert_eq!(series[1].metric_name.as_deref(), Some("bbb"));
        assert_eq!(series[1].labels, to_promql_labels(&ls(&[("job", "b")])));
        assert_eq!(series[1].samples.len(), 1);

        let hist = vec![multi_hist_row(second_id, 5)];
        let merged = group_merged_multi_rows(rows, hist, &labels_by).unwrap();
        assert_eq!(merged.len(), 2, "{merged:?}");
        assert_eq!(merged[0].metric_name.as_deref(), Some("aaa"));
        assert_eq!(merged[1].metric_name.as_deref(), Some("bbb"));
        assert_eq!(merged[1].labels, to_promql_labels(&ls(&[("job", "b")])));
        assert_eq!(merged[1].samples.len(), 2);
    }

    #[test]
    fn group_multi_rows_of_an_empty_input_is_empty() {
        assert!(group_multi_rows(Vec::new(), &HashMap::new()).is_empty());
    }

    /// U9 (issue #623): a fingerprint the hydration found no label row for
    /// yields no series, float or histogram — never one with empty labels,
    /// which would merge distinct series into one.
    #[test]
    fn a_fingerprint_with_no_label_row_yields_no_series() {
        let hist = single_histogram();
        let float = vec![
            float_row(Fingerprint::from_raw(1), 0, 1.0),
            float_row(Fingerprint::from_raw(3), 0, 3.0),
        ];
        let hists = vec![hist_row(Fingerprint::from_raw(2), 0, &hist)];
        let mut labels = HashMap::new();
        labels.insert(Fingerprint::from_raw(1), ls(&[("job", "a")]));
        let plain = group_rows(float.clone(), &labels, "m");
        assert_eq!(plain.len(), 1, "{plain:?}");
        let merged = group_merged_rows(float, hists, &labels, "m").unwrap();
        assert_eq!(merged.len(), 1, "{merged:?}");
        assert_eq!(merged[0].fingerprint, Fingerprint::from_raw(1));
    }

    /// An ID with no label entry is skipped whole, including its
    /// follow-on rows, which must not attach to the preceding series.
    #[test]
    fn group_multi_rows_skips_a_wholly_unknown_id_and_all_its_rows() {
        let (known, unknown) = (Fingerprint::from_raw(7), Fingerprint::from_raw(9));
        let rows = vec![
            multi_float_row(known, 0, 1.0),
            multi_float_row(unknown, 0, 2.0),
            multi_float_row(unknown, 1_000, 3.0),
        ];
        let mut labels_by = HashMap::new();
        labels_by.insert(known, ("aaa".to_string(), ls(&[("job", "a")])));
        let series = group_multi_rows(rows, &labels_by);
        assert_eq!(series.len(), 1, "unknown ID never surfaces: {series:?}");
        assert_eq!(series[0].metric_name.as_deref(), Some("aaa"));
        assert_eq!(
            series[0].samples.len(),
            1,
            "the skipped ID's rows must not leak into the previous series"
        );
    }

    #[test]
    fn group_rows_stamps_the_concrete_metric_name_on_every_series() {
        let rows = vec![SampleRow {
            fingerprint: Fingerprint::from_raw(1),
            unix_milli: 0,
            value: 1.0,
        }];
        let series = group_rows(rows, &labelled(1), "up");
        assert_eq!(series[0].metric_name.as_deref(), Some("up"));
    }

    #[test]
    fn vector_to_query_result_carries_labels_and_values() {
        let vector = vec![InstantSample {
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            metric_name: None,
            drop_name: false,
            t_ms: 0,
            v: 3.0,
            h: None,
        }];
        match vector_to_query_result(vector) {
            QueryResult::Vector(v) => {
                assert_eq!(v.len(), 1);
                assert_eq!(v[0].value, 3.0);
                assert_eq!(v[0].labels, vec![("job".to_string(), "api".to_string())]);
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    /// Issue #37 regression: a selector's `metric_name: Some(...)` must be
    /// spliced back in as `__name__` — the root cause of the bug this test
    /// pins against ever regressing.
    #[test]
    fn vector_to_query_result_splices_metric_name_as_dunder_name() {
        let vector = vec![InstantSample {
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            metric_name: Some("up".to_string()),
            drop_name: false,
            t_ms: 0,
            v: 1.0,
            h: None,
        }];
        match vector_to_query_result(vector) {
            QueryResult::Vector(vector) => {
                assert_eq!(vector.len(), 1);
                assert!(
                    vector[0]
                        .labels
                        .contains(&("__name__".to_string(), "up".to_string()))
                );
                assert!(
                    vector[0]
                        .labels
                        .contains(&("job".to_string(), "api".to_string()))
                );
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn vector_to_query_result_omits_dunder_name_when_metric_name_is_none() {
        let vector = vec![InstantSample {
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            metric_name: None,
            drop_name: false,
            t_ms: 0,
            v: 1.0,
            h: None,
        }];
        match vector_to_query_result(vector) {
            QueryResult::Vector(v) => {
                assert!(!v[0].labels.iter().any(|(k, _)| k == "__name__"));
            }
            other => panic!("expected Vector, got {other:?}"),
        }
    }

    #[test]
    fn value_to_query_result_maps_scalar() {
        match value_to_query_result(QueryValue::Scalar(42.0)) {
            QueryResult::Scalar(v) => assert_eq!(v, 42.0),
            other => panic!("expected Scalar, got {other:?}"),
        }
    }

    /// Issue #86 (M6-08d, plan v2 Δ5): a top-level string-literal query
    /// maps value-only — the encoder stamps the eval-time timestamp
    /// externally (the Scalar precedent).
    #[test]
    fn value_to_query_result_maps_string() {
        match value_to_query_result(QueryValue::String("Foo".to_string())) {
            QueryResult::String(s) => assert_eq!(s, "Foo"),
            other => panic!("expected String, got {other:?}"),
        }
    }

    #[test]
    fn value_to_query_result_maps_matrix() {
        let matrix = vec![RangeSeries {
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            metric_name: None,
            drop_name: false,
            points: vec![Point::float(0, 1.0), Point::float(1000, 2.0)],
        }];
        match value_to_query_result(QueryValue::Matrix(matrix)) {
            QueryResult::Matrix(m) => {
                assert_eq!(m.len(), 1);
                assert_eq!(m[0].points, vec![(0, 1.0), (1000, 2.0)]);
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Issue #37 regression: a `RangeSeries`'s `metric_name: Some(...)`
    /// (a plain selector's own range query, e.g. `up` over `[start,end]`)
    /// must be spliced back in as `__name__`, matching the instant-vector
    /// case above.
    #[test]
    fn value_to_query_result_matrix_splices_metric_name_as_dunder_name() {
        let matrix = vec![RangeSeries {
            labels: Labels::new(vec![("job".to_string(), "api".to_string())]),
            metric_name: Some("up".to_string()),
            drop_name: false,
            points: vec![Point::float(0, 1.0), Point::float(1000, 2.0)],
        }];
        match value_to_query_result(QueryValue::Matrix(matrix)) {
            QueryResult::Matrix(matrix) => {
                assert_eq!(matrix.len(), 1);
                assert!(
                    matrix[0]
                        .labels
                        .contains(&("__name__".to_string(), "up".to_string()))
                );
            }
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    // ===================================================================
    // M7-A5a: dual-read merge + decode + concurrency + histogram rejection
    // ===================================================================

    use pulsus_model::{NativeHistogram, STALE_NAN_BITS, Span};

    /// `single_histogram` (`native_histograms.test:34`, A3 corpus fixture).
    fn single_histogram() -> NativeHistogram {
        NativeHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: 0,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 4,
            sum: 5.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1, 1, -1],
            negative_buckets: vec![],
            custom_values: vec![],
        }
    }

    /// `custom_buckets_histogram` (`native_histograms.test:1078`, NHCB).
    fn custom_buckets_histogram() -> NativeHistogram {
        NativeHistogram {
            counter_reset_hint: pulsus_model::CounterResetHint::Unknown,
            schema: -53,
            zero_threshold: 0.0,
            zero_count: 0,
            count: 4,
            sum: 5.0,
            positive_spans: vec![Span {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            positive_buckets: vec![1, 1, -1],
            negative_buckets: vec![],
            custom_values: vec![5.0, 10.0],
        }
    }

    fn float_row(fp: Fingerprint, at_ms: i64, value: f64) -> SampleRow {
        SampleRow {
            fingerprint: fp,
            unix_milli: at_ms,
            value,
        }
    }

    /// Fingerprint `fp`'s own label row, as the hydration would find it.
    fn labelled(fp: u128) -> HashMap<Fingerprint, LabelSet> {
        HashMap::from([(Fingerprint::from_raw(fp), ls(&[("job", "a")]))])
    }

    fn multi_float_row(fp: Fingerprint, at_ms: i64, value: f64) -> MultiSampleRow {
        MultiSampleRow {
            fingerprint: fp,
            unix_milli: at_ms,
            value,
        }
    }

    fn multi_hist_row(fp: Fingerprint, at_ms: i64) -> MultiHistSampleRow {
        let row = hist_row(fp, at_ms, &single_histogram());
        MultiHistSampleRow {
            fingerprint: fp,
            unix_milli: at_ms,
            schema: row.schema,
            zero_threshold: row.zero_threshold,
            zero_count: row.zero_count,
            count: row.count,
            sum: row.sum,
            pos_span_offsets: row.pos_span_offsets,
            pos_span_lengths: row.pos_span_lengths,
            pos_bucket_deltas: row.pos_bucket_deltas,
            neg_span_offsets: row.neg_span_offsets,
            neg_span_lengths: row.neg_span_lengths,
            neg_bucket_deltas: row.neg_bucket_deltas,
            custom_values: row.custom_values,
            counter_reset_hint: row.counter_reset_hint,
        }
    }

    fn hist_row(fp: Fingerprint, at_ms: i64, hist: &NativeHistogram) -> HistSampleRow {
        let columns = hist.to_columns().expect("to_columns");
        HistSampleRow {
            fingerprint: fp,
            unix_milli: at_ms,
            schema: columns.schema,
            zero_threshold: columns.zero_threshold,
            zero_count: columns.zero_count,
            count: columns.count,
            sum: columns.sum,
            pos_span_offsets: columns.pos_span_offsets,
            pos_span_lengths: columns.pos_span_lengths,
            pos_bucket_deltas: columns.pos_bucket_deltas,
            neg_span_offsets: columns.neg_span_offsets,
            neg_span_lengths: columns.neg_span_lengths,
            neg_bucket_deltas: columns.neg_bucket_deltas,
            custom_values: columns.custom_values,
            counter_reset_hint: columns.counter_reset_hint,
        }
    }

    // -- AC2: merge correctness, histogram-wins, lossless decode --

    #[test]
    fn decode_hist_round_trips_a_hist_row_bit_for_bit() {
        for hist in [single_histogram(), custom_buckets_histogram()] {
            let row = hist_row(Fingerprint::from_raw(1), 0, &hist);
            let back = decode_hist(&row.to_columns()).expect("decode");
            assert!(
                back.bits_eq(&hist.to_float()),
                "round-trip mismatch: {back:?} != {hist:?}"
            );
        }
    }

    #[test]
    fn merge_series_interleaves_float_and_histogram_by_unix_milli() {
        // float at 0,20; hist at 10 — merged ascending 0(f),10(h),20(f).
        let hist = single_histogram();
        let float = [
            float_row(Fingerprint::from_raw(1), 0, 1.0),
            float_row(Fingerprint::from_raw(1), 20, 2.0),
        ];
        let hists = [hist_row(Fingerprint::from_raw(1), 10, &hist)];
        let merged = merge_series(&float, &hists).unwrap();
        assert_eq!(merged.len(), 3);
        assert_eq!((merged[0].t_ms, merged[0].h.is_none()), (0, true));
        assert_eq!(merged[0].v, 1.0);
        assert_eq!(merged[1].t_ms, 10);
        assert!(merged[1].h.as_deref().unwrap().bits_eq(&hist.to_float()));
        assert_eq!((merged[2].t_ms, merged[2].h.is_none()), (20, true));
    }

    #[test]
    fn merge_series_histogram_wins_at_an_equal_timestamp() {
        // Same unix_milli in both streams: the histogram is emitted, the
        // float dropped, and BOTH cursors advance (one value per timestamp).
        let hist = single_histogram();
        let float = [float_row(Fingerprint::from_raw(1), 10, 99.0)];
        let hists = [hist_row(Fingerprint::from_raw(1), 10, &hist)];
        let merged = merge_series(&float, &hists).unwrap();
        assert_eq!(merged.len(), 1, "the float at the collision is dropped");
        assert_eq!(merged[0].t_ms, 10);
        assert!(merged[0].h.as_deref().unwrap().bits_eq(&hist.to_float()));
    }

    #[test]
    fn merge_series_preserves_a_stale_nan_histogram_marker() {
        // A4 encodes histogram staleness as sum = STALE_NAN_BITS; the merge
        // must NOT drop it (staleness is owned at the eval layer).
        let mut stale = single_histogram();
        stale.sum = f64::from_bits(STALE_NAN_BITS);
        let merged =
            merge_series::<SampleRow, _>(&[], &[hist_row(Fingerprint::from_raw(1), 5, &stale)])
                .unwrap();
        assert_eq!(merged.len(), 1);
        assert!(merged[0].is_stale());
        assert_eq!(
            merged[0].h.as_deref().unwrap().sum.to_bits(),
            STALE_NAN_BITS
        );
    }

    // -- Issue #494 §7: one answer per `(series, millisecond)` --

    /// `5.0, 7.0, 5.0` at one millisecond is two samples, `5.0` and `7.0`:
    /// the identity is the value's bits, and the comparison is over the
    /// whole run rather than the previous row, so the repeat two places
    /// later is still the repeat.
    #[test]
    fn group_rows_keeps_one_sample_per_distinct_value_at_one_millisecond() {
        let fp = Fingerprint::from_raw(1);
        let rows = vec![
            float_row(fp, 1, 5.0),
            float_row(fp, 1, 7.0),
            float_row(fp, 1, 5.0),
        ];
        let series = group_rows(rows, &labelled(1), "m");
        assert_eq!(series.len(), 1);
        let values: Vec<f64> = series[0].samples.iter().map(|s| s.v).collect();
        assert_eq!(values, vec![5.0, 7.0], "arrival order, one per identity");
    }

    #[test]
    fn group_rows_collapses_a_repeat_and_keeps_the_next_millisecond() {
        let fp = Fingerprint::from_raw(1);
        let rows = vec![
            float_row(fp, 1, 5.0),
            float_row(fp, 1, 5.0),
            float_row(fp, 2, 7.0),
        ];
        let series = group_rows(rows, &labelled(1), "m");
        let got: Vec<(i64, f64)> = series[0].samples.iter().map(|s| (s.t_ms, s.v)).collect();
        assert_eq!(got, vec![(1, 5.0), (2, 7.0)]);
    }

    /// Two different values at one millisecond are left exactly as stored —
    /// the read path does not resolve a contradiction it cannot resolve.
    #[test]
    fn group_rows_leaves_two_different_values_at_one_millisecond_alone() {
        let fp = Fingerprint::from_raw(1);
        let rows = vec![float_row(fp, 1, 1.0), float_row(fp, 1, 2.0)];
        let series = group_rows(rows, &labelled(1), "m");
        let values: Vec<f64> = series[0].samples.iter().map(|s| s.v).collect();
        assert_eq!(values, vec![1.0, 2.0]);
    }

    /// `0.0` and `-0.0` are equal under `==` and are two samples the client
    /// sent. An `==`-keyed collapse would drop one of them.
    #[test]
    fn group_rows_keeps_negative_zero_beside_zero() {
        let fp = Fingerprint::from_raw(1);
        let rows = vec![float_row(fp, 1, -0.0), float_row(fp, 1, 0.0)];
        let series = group_rows(rows, &labelled(1), "m");
        let bits: Vec<u64> = series[0].samples.iter().map(|s| s.v.to_bits()).collect();
        assert_eq!(bits, vec![0x8000_0000_0000_0000, 0x0000_0000_0000_0000]);
    }

    #[test]
    fn group_multi_rows_keeps_one_sample_per_distinct_value_at_one_millisecond() {
        let fp = Fingerprint::from_raw(1);
        let rows = vec![
            multi_float_row(fp, 1, 5.0),
            multi_float_row(fp, 1, 7.0),
            multi_float_row(fp, 1, 5.0),
        ];
        let mut labels_by = HashMap::new();
        labels_by.insert(fp, ("m".to_string(), ls(&[("job", "a")])));
        let series = group_multi_rows(rows, &labels_by);
        let values: Vec<f64> = series[0].samples.iter().map(|s| s.v).collect();
        assert_eq!(values, vec![5.0, 7.0]);
    }

    /// The defect this replaces: the old tie-break consumed ONE float and
    /// one histogram, and the tail loop then emitted the second float. The
    /// histogram consumes the WHOLE float run.
    #[test]
    fn two_floats_and_one_histogram_at_one_millisecond_leave_the_histogram_alone() {
        let fp = Fingerprint::from_raw(1);
        let hist = single_histogram();
        let float = [float_row(fp, 1, 5.0), float_row(fp, 1, 7.0)];
        let h = [hist_row(fp, 1, &hist)];
        let merged = merge_series(&float, &h).unwrap();
        assert_eq!(merged.len(), 1, "no float survives the histogram");
        assert!(merged[0].h.as_deref().unwrap().bits_eq(&hist.to_float()));
    }

    #[test]
    fn two_bit_identical_histograms_at_one_millisecond_are_one_sample() {
        let fp = Fingerprint::from_raw(1);
        let hist = single_histogram();
        let h = [hist_row(fp, 1, &hist), hist_row(fp, 1, &hist)];
        let merged = merge_series::<SampleRow, _>(&[], &h).unwrap();
        assert_eq!(merged.len(), 1);
    }

    #[test]
    fn two_differing_histograms_at_one_millisecond_are_two_samples() {
        let fp = Fingerprint::from_raw(1);
        let first = single_histogram();
        let mut second = single_histogram();
        second.count += 1;
        let h = [hist_row(fp, 1, &first), hist_row(fp, 1, &second)];
        let merged = merge_series::<SampleRow, _>(&[], &h).unwrap();
        assert_eq!(merged.len(), 2, "different stored columns are two samples");
    }

    /// Bits, not a decode: two rows whose `sum` carries a different NaN
    /// payload decode to histograms a value comparison would call equal.
    #[test]
    fn two_histograms_differing_only_in_a_nan_payload_are_two_samples() {
        let fp = Fingerprint::from_raw(1);
        let mut first = single_histogram();
        first.sum = f64::from_bits(0x7ff8_0000_0000_0001);
        let mut second = single_histogram();
        second.sum = f64::from_bits(0x7ff8_0000_0000_0002);
        let h = [hist_row(fp, 1, &first), hist_row(fp, 1, &second)];
        let merged = merge_series::<SampleRow, _>(&[], &h).unwrap();
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn group_merged_rows_builds_float_and_histogram_series() {
        // fp 1: float-only; fp 2: histogram-only. Ascending-fp order kept.
        let hist = single_histogram();
        let float = vec![
            float_row(Fingerprint::from_raw(1), 0, 1.0),
            float_row(Fingerprint::from_raw(1), 10, 2.0),
        ];
        let hists = vec![hist_row(Fingerprint::from_raw(2), 0, &hist)];
        let mut labels = HashMap::new();
        labels.insert(Fingerprint::from_raw(1), ls(&[("job", "a")]));
        labels.insert(Fingerprint::from_raw(2), ls(&[("job", "b")]));
        let series = group_merged_rows(float, hists, &labels, "m").unwrap();
        assert_eq!(series.len(), 2);
        assert_eq!(series[0].fingerprint, Fingerprint::from_raw(1));
        assert!(series[0].samples.iter().all(|s| s.h.is_none()));
        assert_eq!(series[1].fingerprint, Fingerprint::from_raw(2));
        assert_eq!(series[1].samples.len(), 1);
        assert!(
            series[1].samples[0]
                .h
                .as_deref()
                .unwrap()
                .bits_eq(&hist.to_float())
        );
    }

    #[test]
    fn group_merged_rows_with_empty_hist_is_the_float_only_fast_path() {
        // Byte-identical to group_rows (the pure-float dual-read case).
        let float = vec![
            float_row(Fingerprint::from_raw(1), 0, 1.0),
            float_row(Fingerprint::from_raw(2), 0, 5.0),
        ];
        let labels = HashMap::new();
        let merged = group_merged_rows(float.clone(), Vec::new(), &labels, "m").unwrap();
        let plain = group_rows(float, &labels, "m");
        assert_eq!(merged, plain);
    }

    // -- AC7b: fetch_dual_concurrently dispatches both fetches concurrently.
    //    A two-sided rendezvous (tokio Barrier) completes ONLY if both
    //    futures are in flight at once; a serial dispatch deadlocks it and
    //    trips the timeout.

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ac7b_chunks_dispatches_float_and_hist_concurrently() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Barrier;
        let barrier = Arc::new(Barrier::new(2));
        let (bf, bh) = (barrier.clone(), barrier.clone());
        let float_fut = fetch_all_concurrently(vec!["f".to_string()], move |_| {
            let float_barrier = bf.clone();
            async move {
                float_barrier.wait().await;
                Ok(vec![float_row(Fingerprint::from_raw(1), 0, 1.0)])
            }
        });
        let hist_fut = fetch_all_concurrently(vec!["h".to_string()], move |_| {
            let hist_barrier = bh.clone();
            async move {
                hist_barrier.wait().await;
                Ok(Vec::<HistSampleRow>::new())
            }
        });
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_dual_concurrently(float_fut, hist_fut),
        )
        .await
        .expect("both fetches must be in flight simultaneously (serial dispatch deadlocks)")
        .unwrap();
        assert_eq!(out.0.len(), 1);
        assert!(out.1.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ac7b_fallback_dispatches_float_and_hist_concurrently() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Barrier;
        let barrier = Arc::new(Barrier::new(2));
        let (bf, bh) = (barrier.clone(), barrier.clone());
        let float_fut = async move {
            bf.wait().await;
            Ok::<_, ReadError>(vec![float_row(Fingerprint::from_raw(1), 0, 1.0)])
        };
        let hist_fut = async move {
            bh.wait().await;
            Ok::<_, ReadError>(vec![hist_row(
                Fingerprint::from_raw(1),
                5,
                &single_histogram(),
            )])
        };
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_dual_concurrently(float_fut, hist_fut),
        )
        .await
        .expect("serial dispatch would deadlock the rendezvous")
        .unwrap();
        assert_eq!(out.0.len(), 1);
        assert_eq!(out.1.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ac7b_multi_dispatches_float_and_hist_concurrently() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Barrier;
        let barrier = Arc::new(Barrier::new(2));
        let (bf, bh) = (barrier.clone(), barrier.clone());
        let float_fut = async move {
            bf.wait().await;
            Ok::<_, ReadError>(Vec::<MultiSampleRow>::new())
        };
        let hist_fut = async move {
            bh.wait().await;
            Ok::<_, ReadError>(Vec::<MultiHistSampleRow>::new())
        };
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_dual_concurrently(float_fut, hist_fut),
        )
        .await
        .expect("serial dispatch would deadlock the rendezvous")
        .unwrap();
        assert!(out.0.is_empty());
        assert!(out.1.is_empty());
    }

    /// The failure-mode proof: a SERIAL dispatch (await the float future to
    /// completion before starting the histogram future) never reaches the
    /// rendezvous's second party and times out — the exact regression the
    /// concurrent `fetch_dual_concurrently` prevents.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ac7b_serial_dispatch_deadlocks_the_rendezvous() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Barrier;
        let barrier = Arc::new(Barrier::new(2));
        let (bf, bh) = (barrier.clone(), barrier.clone());
        let float_fut = async move {
            bf.wait().await;
            Ok::<(), ReadError>(())
        };
        let hist_fut = async move {
            bh.wait().await;
            Ok::<(), ReadError>(())
        };
        let serial = async move {
            float_fut.await?;
            hist_fut.await?;
            Ok::<(), ReadError>(())
        };
        let res = tokio::time::timeout(Duration::from_millis(300), serial).await;
        assert!(
            res.is_err(),
            "serial dispatch must time out — the barrier's second party never arrives"
        );
    }

    // -- M7-A5b-i: histogram-valued API results now ENCODE (VectorHist/
    //    MatrixHist), replacing the A5a HistogramResultUnsupported reject.
    //    Vector and Matrix paths are exercised independently; a pure-float
    //    result still takes the unchanged float path (byte-identical, AC5).

    fn hist_instant() -> InstantSample {
        InstantSample {
            labels: Labels::new(vec![("job".to_string(), "a".to_string())]),
            metric_name: Some("m".to_string()),
            drop_name: false,
            t_ms: 0,
            v: 0.0,
            h: Some(Box::new(single_histogram().to_float())),
        }
    }

    #[test]
    fn a_histogram_vector_result_encodes_as_vector_hist() {
        match value_to_query_result(QueryValue::Vector(vec![hist_instant()])) {
            QueryResult::VectorHist(v) => {
                assert_eq!(v.len(), 1);
                assert!(matches!(v[0].value, HistOrFloat::Hist(_)));
            }
            other => panic!("expected VectorHist, got {other:?}"),
        }
    }

    #[test]
    fn a_histogram_matrix_point_encodes_as_matrix_hist() {
        let matrix = vec![RangeSeries {
            labels: Labels::new(vec![("job".to_string(), "a".to_string())]),
            metric_name: Some("m".to_string()),
            drop_name: false,
            points: vec![Point::hist(0, single_histogram().to_float())],
        }];
        match value_to_query_result(QueryValue::Matrix(matrix)) {
            QueryResult::MatrixHist(m) => {
                assert_eq!(m.len(), 1);
                assert!(matches!(m[0].points[0].1, HistOrFloat::Hist(_)));
            }
            other => panic!("expected MatrixHist, got {other:?}"),
        }
    }

    #[test]
    fn pure_float_vector_and_matrix_still_convert_unchanged() {
        let vector = QueryValue::Vector(vec![InstantSample {
            labels: Labels::new(vec![("job".to_string(), "a".to_string())]),
            metric_name: Some("m".to_string()),
            drop_name: false,
            t_ms: 0,
            v: 3.0,
            h: None,
        }]);
        assert!(matches!(
            value_to_query_result(vector),
            QueryResult::Vector(_)
        ));
        let matrix = QueryValue::Matrix(vec![RangeSeries {
            labels: Labels::new(vec![("job".to_string(), "a".to_string())]),
            metric_name: Some("m".to_string()),
            drop_name: false,
            points: vec![Point::float(0, 1.0)],
        }]);
        match value_to_query_result(matrix) {
            QueryResult::Matrix(m) => assert_eq!(m[0].points, vec![(0, 1.0)]),
            other => panic!("expected Matrix, got {other:?}"),
        }
    }

    /// Issue #989 step 6.3a: carriers' statements for tests, each with its
    /// constructor's facts (plan §2.2).
    mod test_statement {
        use super::super::super::render::names::{Form, LabelSource};
        use super::super::super::render::{Forms, Statement};
        use super::super::{ChargeRule, ReadShape};

        pub(super) fn listed() -> Statement {
            Statement::for_test(
                "SELECT 1",
                ReadShape::Samples,
                Some(ChargeRule::Every),
                Forms::One(Form::Inline),
                LabelSource::List,
            )
        }

        /// A fan-out read: its IDs as a list, or nested by statement 1.
        pub(super) fn fan_out(nested: bool) -> Statement {
            let (shape, form) = if nested {
                (ReadShape::Series, Form::Lookup)
            } else {
                (ReadShape::Samples, Form::Inline)
            };
            Statement::for_test(
                "SELECT 1",
                shape,
                Some(ChargeRule::Every),
                Forms::One(form),
                LabelSource::Groups,
            )
        }

        pub(super) fn labelled() -> Statement {
            Statement::for_test(
                "SELECT 1",
                ReadShape::Series,
                Some(ChargeRule::SampleArms),
                Forms::One(Form::Lookup),
                LabelSource::Rows,
            )
        }

        pub(super) fn routed() -> Statement {
            Statement::for_test(
                "SELECT 1",
                ReadShape::Series,
                Some(ChargeRule::Routed),
                Forms::One(Form::Lookup),
                LabelSource::Rows,
            )
        }
    }

    /// **U2 (issue #904 part 4): only a request of listed reads merges.**
    #[test]
    fn only_listed_reads_merge() {
        const CAP: u64 = crate::querytext::MAX_QUERY_TEXT_BYTES;
        let tenant = no_tenant();
        let fps = |vs: &[u128]| -> Vec<Fingerprint> {
            vs.iter().map(|&v| Fingerprint::from_raw(v)).collect()
        };
        let chunks_over =
            |vs: &[Fingerprint], window: (i64, i64), n: usize| SelectorFetchPlan::Chunks {
                sqls: (0..n).map(|_| test_statement::listed()).collect(),
                labels_by_fp: vs.iter().map(|&f| (f, LabelSet::default())).collect(),
                window,
            };
        let listed = || chunks_over(&fps(&[205, 101]), (0, 300_000), 1);
        // Issue #989 step 6.3a: whether a fan-out nests is its statement's
        // facts (`test_statement::fan_out`).
        let multi = |sql: MultiSql| SelectorFetchPlan::Multi {
            sql,
            labels_by: fps(&[990, 7])
                .into_iter()
                .map(|f| (f, ("m".to_string(), LabelSet::default())))
                .collect(),
            window: (0, 300_000),
        };
        // Issue #989 step 9b-5: the staged nodes are the compiled query's.
        // A listed instant with no series, as `max by (job) (m{i="none"})`.
        let no_statement = || StagedNode {
            self_pos: 0,
            sql: NodeStatement::NoSeries(Then::NONE),
            kind: StagedKind::Instant {
                push: super::super::grouped::GroupedPush {
                    op: super::super::grouped::GroupedOp::Max,
                    selector: 0,
                    metric_name: Some("m".to_string()),
                    fingerprints: Vec::new(),
                    gids: Vec::new(),
                    groups: Vec::new(),
                    grid: super::super::grouped::Grid {
                        start_ms: 0,
                        step_ms: 1,
                        points: 1,
                        lookback_ms: 300_000,
                    },
                    expr_pos: 0,
                    instant: true,
                },
                level: None,
            },
        };
        let merge = |plans: &[SelectorFetchPlan], pushed: bool, cap: u64| {
            let mut cq = crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &tenant,
            );
            if pushed {
                cq.nodes.hold(vec![no_statement()]);
            }
            merged_listed_read(&cq, "metric_samples", "metric_hist_samples", plans, cap)
        };
        let lits = sql_literals(&fps(&[101, 205]));
        let part = |fps| sample::PairedPart {
            fps,
            lower_excl_ms: 0,
            upper_incl_ms: 300_000,
        };

        // Two listed reads: one statement over both.
        let (sels, sql) = merge(&[listed(), listed()], false, CAP).expect("two listed reads merge");
        assert_eq!(sels, vec![0, 1]);
        assert_eq!(
            sql.sql(),
            sample::paired_fetch_merged(
                &tenant,
                "metric_samples",
                "metric_hist_samples",
                &[part(&lits), part(&lits)]
            )
        );

        // Sent as today.
        let fallback = SelectorFetchPlan::Fallback {
            sql: test_statement::labelled(),
            info: false,
        };
        let rollup = SelectorFetchPlan::Rollup(Box::new(RollupFetch {
            route: super::super::rollup::Route {
                level: 0,
                res_ms: 60_000,
                table: "metric_samples_60s".to_string(),
                use_: pulsus_promql::RollupUse::Last,
            },
            pairs: None,
            named: super::super::render::names::Named::Lookup {
                ids: "SELECT 1".to_string(),
            },
            sql: test_statement::routed().deciding(Then::ROUTED),
            window: (0, 300_000),
            raw_window: (0, 300_000),
            shards: 1,
        }));
        let two = MultiSql::Two {
            sql: test_statement::fan_out(false),
            hist_sql: test_statement::fan_out(false),
        };
        let none_cases: Vec<(&str, Vec<SelectorFetchPlan>, bool, u64)> = vec![
            ("a node staged", vec![listed(), listed()], true, CAP),
            (
                "a read of two statements",
                vec![listed(), chunks_over(&fps(&[1, 2]), (0, 300_000), 2)],
                false,
                CAP,
            ),
            ("a fallback read", vec![listed(), fallback], false, CAP),
            ("a level read", vec![listed(), rollup], false, CAP),
            (
                "a nested read",
                vec![
                    listed(),
                    multi(MultiSql::One(test_statement::fan_out(true))),
                ],
                false,
                CAP,
            ),
            (
                "a read of two parts",
                vec![listed(), multi(two)],
                false,
                CAP,
            ),
            (
                "one listed read beside an empty one",
                vec![listed(), SelectorFetchPlan::Empty],
                false,
                CAP,
            ),
            (
                "65 listed reads",
                (0..65).map(|_| listed()).collect(),
                false,
                CAP,
            ),
            ("at the text cap", vec![listed(), listed()], false, 1),
            (
                "a name-less read",
                vec![
                    listed(),
                    SelectorFetchPlan::Nameless {
                        sql: test_statement::labelled(),
                        cap: 1,
                        info: false,
                    },
                ],
                false,
                CAP,
            ),
        ];
        for (what, plans, pushed, cap) in none_cases {
            assert!(merge(&plans, pushed, cap).is_none(), "{what}: merged");
        }

        // Merged.
        let sixty_four: Vec<SelectorFetchPlan> = (0..64).map(|_| listed()).collect();
        let (sels, _) = merge(&sixty_four, false, CAP).expect("64 listed reads merge");
        assert_eq!(sels, (0..64).collect::<Vec<_>>());
        let big = |from: u128| -> Vec<Fingerprint> {
            (from..from + 3_500).map(Fingerprint::from_raw).collect()
        };
        let large = [
            chunks_over(&big(1), (0, 3_600_000), 1),
            chunks_over(&big(10_001), (0, 3_600_000), 1),
        ];
        assert!(
            merge(&large, false, CAP).is_some(),
            "two reads of 3,500 series over an hour: no size limit"
        );
        let mixed = [
            SelectorFetchPlan::Empty,
            listed(),
            multi(MultiSql::One(test_statement::fan_out(false))),
        ];
        let (sels, sql) =
            merge(&mixed, false, CAP).expect("a listed read and a listed fan-out merge");
        assert_eq!(sels, vec![1, 2]);
        let fan = sql_literals(&fps(&[7, 990]));
        assert_eq!(
            sql.sql(),
            sample::paired_fetch_merged(
                &tenant,
                "metric_samples",
                "metric_hist_samples",
                &[part(&lits), part(&fan)]
            )
        );
    }

    /// **Issue #904 part 4, code review r1 finding 2: a request with fewer
    /// than two listed reads collects no series and renders nothing.** One
    /// listed read, alone or beside an empty one, leaves the collection
    /// count where it was; two listed reads collect both.
    #[test]
    fn a_single_listed_read_collects_nothing() {
        let tenant = no_tenant();
        let listed = || SelectorFetchPlan::Chunks {
            sqls: vec![test_statement::listed()],
            labels_by_fp: [205u128, 101]
                .into_iter()
                .map(|v| (Fingerprint::from_raw(v), LabelSet::default()))
                .collect(),
            window: (0, 300_000),
        };
        let collected = || LISTS_COLLECTED.with(std::cell::Cell::get);
        let merge = |plans: &[SelectorFetchPlan]| {
            merged_listed_read(
                &crate::metrics::compiled::tests::compiled_for(
                    &crate::metrics::compiled::tests::TEST_GRID,
                    &tenant,
                ),
                "metric_samples",
                "metric_hist_samples",
                plans,
                crate::querytext::MAX_QUERY_TEXT_BYTES,
            )
        };
        for (what, plans) in [
            ("one listed read", vec![listed()]),
            (
                "one listed read beside an empty one",
                vec![listed(), SelectorFetchPlan::Empty],
            ),
        ] {
            let before = collected();
            assert!(merge(&plans).is_none(), "{what}: merged");
            assert_eq!(collected(), before, "{what}: series collected");
        }
        let before = collected();
        assert!(merge(&[listed(), listed()]).is_some(), "two listed reads");
        assert_eq!(collected(), before + 2, "two listed reads: both collected");
    }

    /// **U3 (issue #904 part 5): a series row splits at its first
    /// newline**: canonical JSON escapes every control character, so the
    /// first newline ends the labels and the rest is the name, newlines and
    /// all; a text with none is refused.
    #[test]
    fn a_series_row_splits_at_its_first_newline() {
        assert_eq!(
            nameless_label_row("{\"job\":\"a\"}\nup").expect("a series row"),
            (
                "up".to_string(),
                crate::canonical_labels::parse_canonical_label_set("{\"job\":\"a\"}")
            )
        );
        assert_eq!(
            nameless_label_row("{}\nname\nwith a newline").expect("a series row"),
            ("name\nwith a newline".to_string(), LabelSet::default())
        );
        assert!(
            matches!(
                nameless_label_row("{}"),
                Err(ReadError::NamelessSelectorUnresolvable { .. })
            ),
            "a text with no newline"
        );
    }
}

#[cfg(test)]
mod timestamp_run_cost {
    //! Issue #494, round 2 of the code review: the §7 timestamp-run rule
    //! scanned the run it had already emitted, once per input row, so the
    //! work grew with the square of the run. Measured there under
    //! `rustc 1.93.0`:
    //!
    //! ```text
    //!   n=10000  elapsed=410.202961ms   comparisons=49995000
    //!   n=20000  elapsed=1.648571537s   comparisons=199990000
    //! ```
    //!
    //! Four times the comparisons for twice the input, on a read path that
    //! is not allowed to regress.
    //!
    //! **The gate below counts, it does not time.** A wall-clock assertion
    //! would flake on a shared machine and says nothing scale-invariant;
    //! the count is the thing that was quadratic. It is read from
    //! [`RUN_SAMPLES_EXAMINED`], a `cfg(test)` counter [`RunDedup`]
    //! increments on both of its branches. (An earlier version of this
    //! paragraph said the count came from a value type that counted its
    //! own reads. It never did: the scan walks the emitted [`Sample`]s,
    //! which are production values the test cannot substitute.)
    //!
    //! **What the counter itself is checked against.** A counter is only
    //! evidence if it counts everything, and nothing in the ratio
    //! assertions would notice a missing `count_examined` call — deleting
    //! one makes every figure smaller in the same proportion, which is
    //! what those assertions compare. So
    //! [`the_counter_matches_the_closed_form_the_two_branches_give`]
    //! asserts the exact total, derived on paper from the two branches
    //! rather than measured:
    //!
    //! ```text
    //!   sample i (0-based), all values distinct, one millisecond:
    //!     i = 0 ..= L        len = i <= L   linear branch, scans i
    //!                                       -> sum = L(L+1)/2
    //!     i = L+1            len > L, set empty: promotion scans len = L+1,
    //!                                       then one lookup -> L+2
    //!     i = L+2 ..= n-1    one lookup each  -> n - L - 2
    //!   total = L(L+1)/2 + n,    L = RUN_LINEAR_MAX
    //! ```

    use super::*;
    use std::cell::Cell;

    /// The three run lengths the gate measures. They are constants
    /// because `the_sizes_can_tell_the_two_shapes_apart` asserts a
    /// quadratic build would breach the bounds AT THESE SIZES; a size
    /// changed here changes both tests together.
    const N1: usize = 10_000;
    const N2: usize = 20_000;
    const N4: usize = 40_000;

    /// Samples examined while emitting one run of `run_len` at one millisecond,
    /// `distinct` of them carrying different values — read from the
    /// production counter, not from a stand-in.
    fn examined_for(run_len: usize, distinct: usize) -> (u64, usize) {
        let floats: Vec<SampleRow> = (0..run_len)
            .map(|i| SampleRow {
                fingerprint: Fingerprint::from_raw(1),
                unix_milli: 1,
                value: (i % distinct) as f64,
            })
            .collect();
        let mut out = Vec::new();
        let mut run = RunDedup::default();
        RUN_SAMPLES_EXAMINED.with(|c| c.set(0));
        emit_timestamp_run::<SampleRow, HistSampleRow>(&mut out, 1, &floats, &[], &mut run)
            .expect("float-only run");
        assert_eq!(out.len(), distinct, "the rule's answer is unchanged");
        (RUN_SAMPLES_EXAMINED.with(Cell::get), out.len())
    }

    /// The worst case: a run of `run_len` samples in which every one carries a
    /// different value, so the run the scan would walk grows with the
    /// input.
    ///
    /// It is a named function taking one argument rather than an entry in
    /// a list of distinctness values, because a list is what a later edit
    /// shortens. `distinct` is fixed to `run_len` in this one place.
    fn examined_all_distinct(run_len: usize) -> u64 {
        let (examined, emitted) = examined_for(run_len, run_len);
        assert_eq!(
            emitted, run_len,
            "this function measures the worst case, in which the emitted \
             run grows with the input; a run of {run_len} that emitted {emitted} \
             is a weaker fixture and cannot fail on a quadratic build"
        );
        examined
    }

    /// Doubling the run must not quadruple the work.
    ///
    /// **Only the all-distinct run can fail on a quadratic build, and
    /// three things stop that case being weakened back out.** The scan
    /// walks the samples already EMITTED, so a run of ten thousand
    /// samples carrying a thousand distinct values never scans more than
    /// a thousand: the cost grows with the input only when the distinct
    /// values do. The first version of this gate used a fixed thousand at
    /// every size and stayed green with the indexing removed.
    ///
    /// 1. The three measurements that matter are taken **outside any
    ///    loop and from no list**, through [`examined_all_distinct`],
    ///    which fixes `distinct = n` in one place. There is no
    ///    distinctness parameter here for an edit to lower.
    /// 2. [`examined_all_distinct`] then asserts the run it measured
    ///    really emitted `n` samples. Lowering the distinctness inside it
    ///    — the exact edit that produced the gate that passed on a
    ///    quadratic build — fails that assertion rather than quietly
    ///    making the measurement cheap.
    /// 3. [`the_sizes_can_tell_the_two_shapes_apart`] computes what a
    ///    quadratic implementation would examine at `N1`, `N2` and `N4`
    ///    and asserts those figures breach these same two bounds.
    ///    Shrinking the sizes, or moving them closer together, reddens
    ///    that test.
    ///
    /// None of that survives deleting the assertions themselves. What it
    /// removes is the quiet route: every way of weakening the fixture
    /// short of deleting a named assertion turns some test red.
    ///
    /// The bound is deliberately loose — three times, not two — because
    /// the promotion from scan to set costs a constant that is visible at
    /// these sizes. What it refuses is the shape the review measured: four
    /// times the work for twice the input, and sixteen times for four
    /// times.
    #[test]
    fn a_long_timestamp_run_costs_no_more_than_linear() {
        let at_n1 = examined_all_distinct(N1);
        let at_n2 = examined_all_distinct(N2);
        assert!(
            at_n2 <= at_n1 * 3,
            "all distinct: {at_n1} samples examined for {N1} and {at_n2} for {N2} — \
             doubling the run more than tripled the work"
        );
        let at_n4 = examined_all_distinct(N4);
        assert!(
            at_n4 <= at_n1 * 6,
            "all distinct: {at_n1} samples examined for {N1} and {at_n4} for {N4}"
        );

        // The low-distinctness runs are kept because they pin the rule's
        // ANSWER at the shapes a dashboard actually sends. They are not
        // the gate: none of them can fail on a quadratic build, because
        // the run they emit never grows.
        for distinct in [1usize, 2, 1_000] {
            let (at_n1, _) = examined_for(N1, distinct);
            let (at_n2, _) = examined_for(N2, distinct);
            assert!(
                at_n2 <= at_n1 * 3,
                "distinct={distinct}: {at_n1} samples examined for {N1} and {at_n2} for {N2}"
            );
        }
    }

    /// The counter counts every sample the rule examines.
    ///
    /// **This is the gate on the instrument, and the ratio assertions
    /// cannot be it.** They compare three figures produced by the same
    /// counter, so a `count_examined` call that is deleted, or a counter
    /// that stops counting altogether, moves all three together and they
    /// stay green: at zero, `0 <= 0 * 3` holds. The closed form above is
    /// derived from the two branches of [`RunDedup::push_float`] and from
    /// [`RUN_LINEAR_MAX`], so it pins the total rather than a ratio, and
    /// it moves when the constant moves.
    ///
    /// Measured against it: 10,036 / 20,036 / 40,036 at the three
    /// lengths, which is `8 * 9 / 2 + n`.
    #[test]
    fn the_counter_matches_the_closed_form_the_two_branches_give() {
        let linear_max = RUN_LINEAR_MAX as u64;
        for run_len in [N1, N2, N4] {
            let expected = linear_max * (linear_max + 1) / 2 + run_len as u64;
            assert_eq!(
                examined_all_distinct(run_len),
                expected,
                "a run of {run_len} all-distinct samples examines L(L+1)/2 + n with \
                 L = RUN_LINEAR_MAX = {linear_max}; a figure that is not this one means \
                 a branch of RunDedup::push_float is not counted, and the ratio \
                 assertions cannot see that"
            );
        }
    }

    /// The sizes the gate measures at must be able to fail on a quadratic
    /// build.
    ///
    /// A build that scans the emitted run once per input row examines
    /// `n(n-1)/2` samples — 49,995,000 at `N1` and 199,990,000 at `N2`,
    /// which are the two figures round 2 of this issue's code review
    /// measured from the quadratic code itself. If those figures did not
    /// breach the bounds
    /// [`a_long_timestamp_run_costs_no_more_than_linear`] applies, that
    /// gate could not fail however bad the code was, and lowering `N2`
    /// towards `N1` is how someone would arrive there without touching
    /// the assertion.
    #[test]
    fn the_sizes_can_tell_the_two_shapes_apart() {
        const fn quadratic(run_len: u64) -> u64 {
            run_len * (run_len - 1) / 2
        }
        let at_n1 = quadratic(N1 as u64);
        let at_n2 = quadratic(N2 as u64);
        let at_n4 = quadratic(N4 as u64);
        assert!(
            at_n2 > at_n1 * 3,
            "a quadratic build examines {at_n1} at {N1} and {at_n2} at {N2}: the \
             doubling bound could not fail at these sizes"
        );
        assert!(
            at_n4 > at_n1 * 6,
            "a quadratic build examines {at_n1} at {N1} and {at_n4} at {N4}: the \
             quadrupling bound could not fail at these sizes"
        );
    }

    /// The figures themselves, for the record. Not an assertion: run with
    /// `--nocapture` to see them.
    #[test]
    fn print_the_timestamp_run_cost() {
        for n in [10_000usize, 20_000] {
            let (examined, _) = examined_for(n, n / 2);
            println!("issue #494 timestamp-run cost: n={n} samples_examined={examined}");
        }
    }

    /// The wall-clock figures, for the record. `#[ignore]` because a timing
    /// is not a gate on a shared machine —
    /// `a_long_timestamp_run_costs_no_more_than_linear` is the gate, and it
    /// counts rather than times.
    #[test]
    #[ignore]
    fn the_wall_clock_figures_for_the_record() {
        for run_len in [10_000usize, 20_000] {
            let floats: Vec<SampleRow> = (0..run_len)
                .map(|i| SampleRow {
                    fingerprint: Fingerprint::from_raw(1),
                    unix_milli: 1,
                    value: i as f64,
                })
                .collect();
            let mut out = Vec::new();
            let mut run = RunDedup::default();
            RUN_SAMPLES_EXAMINED.with(|c| c.set(0));
            let started = std::time::Instant::now();
            emit_timestamp_run::<SampleRow, HistSampleRow>(&mut out, 1, &floats, &[], &mut run)
                .expect("float-only run");
            let elapsed = started.elapsed();
            println!(
                "TIMING n={run_len} elapsed={elapsed:?} samples_examined={}",
                RUN_SAMPLES_EXAMINED.with(Cell::get)
            );
        }
    }
}

/// **U2-4 (issue #989 step 2.1), parity with T3's routing half (issue #18
/// follow-up, R4).** Stage R routes a selector the label cache could not
/// answer as one it answered; the routed read takes its series by the
/// fallback's statement, or by the cache's list.
#[cfg(test)]
mod routed_series_tests {
    use super::*;
    use crate::metrics::rollup::{Level, Levels};

    #[test]
    fn a_selector_the_label_cache_cannot_answer_is_routed() {
        let levels = Levels {
            levels: vec![Level {
                res_ms: 720_000,
                table: "metric_samples_720s".to_string(),
                from_ms: 0,
            }],
            shards: 1,
            counter_buckets: 5,
        };
        // A UTC midnight, on every level's grid.
        let start = 1_788_825_600_000;
        let params = pulsus_promql::PlanParams {
            start_ms: start,
            end_ms: start + 86_400_000,
            step_ms: 720_000,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let mut plan =
            pulsus_promql::plan(&pulsus_promql::parse("rate(m[1h])").unwrap(), params).unwrap();
        let mut routes = super::super::route::Routes::new(&levels);
        let arm = super::super::route::select(
            &mut routes,
            &mut plan.selectors[0],
            &params,
            super::super::promql_recent::Kind::Range,
            720_000,
        );
        match arm {
            super::super::grouped::Arm::Level(r) => {
                assert_eq!(r.table, "metric_samples_720s", "the level's table")
            }
            super::super::grouped::Arm::Raw => panic!("the selector is routed"),
        }
        let fallback = Naming::Lookup("SELECT fingerprint FROM metric_series".to_string());
        assert_eq!(
            rollup_series(fallback, || panic!("it has its own")),
            RollupSeries {
                pairs: None,
                ids: "SELECT fingerprint FROM metric_series".to_string()
            },
            "the SQL fallback's selector reads by its statement"
        );
        assert_eq!(
            rollup_series(Naming::Listed(Vec::new()), || "SELECT 1".to_string()),
            RollupSeries {
                pairs: Some(Vec::new()),
                ids: "SELECT 1".to_string()
            },
            "the control: the label cache's selector reads its list"
        );
    }
}

/// Issue #810, D5: an instant query reads a level only when every
/// selector's range is at or past that level's switch point.
#[cfg(test)]
mod instant_routing_tests {
    use super::*;
    use crate::metrics::rollup::{Level, Levels};

    /// The default levels, each the resolution from its own switch point.
    fn defaults() -> std::sync::Arc<Levels> {
        std::sync::Arc::new(Levels {
            levels: pulsus_schema::DEFAULT_ROLLUP_LEVELS
                .iter()
                .zip(pulsus_schema::DEFAULT_ROLLUP_RANGES)
                .map(|(&s, &from)| Level {
                    res_ms: i64::from(s) * 1000,
                    table: format!("metric_samples_{s}s"),
                    from_ms: u64::from(from) * 1000,
                })
                .collect(),
            shards: 1,
            counter_buckets: 5,
        })
    }

    /// **T5 (issue #810): an instant query routes only for a long range.**
    /// `rate(x[5m])` is under the first switch point (3 h); `increase(x[30d])`
    /// is past 7 days (2 h) and under 90 days (1 d); `increase(x[30d]) / x`
    /// has a selector with no range, which counts 0.
    #[tokio::test]
    async fn an_instant_query_routes_only_for_a_long_range() {
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        // A UTC midnight, on every level's grid.
        let at_ms = 1_788_825_600_000;
        let params = MetricQueryParams {
            start_ms: at_ms,
            end_ms: at_ms,
            step_ms: 0,
            peer_view: None,
        };
        let server = StubServer::start(Mode::Code(60));
        let slot = super::super::rollup::LevelSlot::new();
        slot.set((*defaults()).clone());
        let engine = MetricsEngine::new(
            stub_client(&[&server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[&server]).await,
                cache_config(),
            )),
            crate::metrics::read_cache_stub_tests::metrics_config(),
        )
        .with_rollup_levels(std::sync::Arc::new(slot));
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let got = |query: &str| {
            let expr = pulsus_promql::parse(query).unwrap();
            let whole = engine.compile_whole(&expr, &params);
            let front = engine.compile_front(&tenant, &expr, &whole, &params, MemoryMode::Off);
            front
                .planned
                .expect("plans")
                .grid_routing
                .map(|(_, res)| res)
        };
        assert_eq!(got("rate(x[5m])"), None, "rate(x[5m])");
        assert_eq!(got("increase(x[30d])"), Some(7_200_000), "increase(x[30d])");
        assert_eq!(got("increase(x[30d]) / x"), None, "increase(x[30d]) / x");
    }
}

#[cfg(test)]
mod split_lookup_query_tests {
    use super::*;
    use crate::metrics::matcher::{LabelMatcher, MatchOp};
    use crate::metrics::render::series::split_lookup_query;

    fn no_tenant() -> Tenant {
        Tenant::from_header(None, false).expect("no header is the empty tenant")
    }

    fn eq(key: &str, value: &str) -> LabelMatcher {
        LabelMatcher {
            key: key.to_string(),
            op: MatchOp::Eq,
            value: value.to_string(),
        }
    }

    /// **S1 (issue #980 part 2)**: statement 1 is the label read over the
    /// selector's own ID statement with `LIMIT cap + 1`, the tenant in each
    /// of its three reads.
    #[test]
    fn split_lookup_query_is_the_labels_of_the_id_statement_with_a_limit() {
        const NOW_MS: i64 = 1_765_000_000_000;
        let window = DataWindow {
            start_ms: NOW_MS - 30 * 3_600_000,
            end_ms: NOW_MS,
        };
        let header = http::HeaderValue::from_static("t2");
        let t2 = Tenant::from_header(Some(&header), false).expect("tenant t2");
        let matchers = [eq("job", "x")];
        for tenant in [no_tenant(), t2.clone()] {
            let ids = super::super::render::series::historical_series_subquery(
                &tenant,
                "metric_series",
                "metric_labels",
                "m",
                window,
                &matchers,
            );
            let labels = super::super::render::series::series_labels_by_fingerprint(
                &tenant,
                "metric_labels",
                &["m".to_string()],
                &ids,
            );
            for (cap, limit) in [(256u64, "\nLIMIT 257"), (3, "\nLIMIT 4")] {
                let got = split_lookup_query(
                    &tenant,
                    "metric_series",
                    "metric_labels",
                    "m",
                    window,
                    &matchers,
                    cap,
                );
                assert_eq!(got, format!("{labels}{limit}"), "cap {cap}");
            }
        }
        let got = split_lookup_query(
            &t2,
            "metric_series",
            "metric_labels",
            "m",
            window,
            &matchers,
            256,
        );
        assert_eq!(got.matches("org_id = 't2'").count(), 3, "{got}");
        assert!(!got.contains("org_id = ''"), "{got}");
    }
}

/// Issue #989 step 5.2: the caps' one view.
#[cfg(test)]
mod limits_tests {
    use super::super::series::tests::{block, find, metrics_product};
    use super::*;

    /// `MetricsEngine`'s size on the base (5395d7e3's product code, 96a4aea1)
    /// and on step 5.1's head (a8c56fd9): 752 bytes on both.
    const ENGINE_BYTES: usize = 752;

    /// **T5-9**: the view adds nothing to the engine, which is built per
    /// request.
    #[test]
    fn t5_9_the_engine_is_the_size_it_was() {
        assert_eq!(std::mem::size_of::<MetricsEngine>(), ENGINE_BYTES);
    }

    /// **T5-8**: each accessor reads its own cap; the text test is `<` the
    /// cap over the escaped length; the info refusal is past the cap.
    #[tokio::test]
    async fn t5_8_each_cap_is_read_through_its_accessor() {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        let server = StubServer::start(Mode::Code(60));
        let mut config = crate::metrics::read_cache_stub_tests::metrics_config();
        config.max_samples = 1;
        config.cache_max_series = 2;
        config.max_metric_fanout = 3;
        config.max_cache_scan = 4;
        config.max_info_series = 5;
        let engine = MetricsEngine::new(
            stub_client(&[&server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[&server]).await,
                cache_config(),
            )),
            config,
        )
        .with_statement_cap(100);
        let limits = engine.limits();
        assert_eq!(
            (
                limits.max_samples(),
                limits.cache_max_series(),
                limits.max_metric_fanout(),
                limits.max_cache_scan(),
                limits.max_info_series(),
                limits.text_cap()
            ),
            (1, 2, 3, 4, 5, 100)
        );
        let text = |n: usize| "x".repeat(n);
        assert_eq!(
            crate::logql::exec::escape_query_placeholders(&text(99)).len(),
            99
        );
        assert!(
            limits.fits_text(&text(99)),
            "99 escaped bytes fit a cap of 100"
        );
        assert!(!limits.fits_text(&text(100)), "100 do not");
        assert_eq!(limits.info_bound(5), None);
        assert!(
            matches!(
                limits.info_bound(6),
                Some(TooBroadReason::InfoCardinality { matched: 6, cap: 5 })
            ),
            "{:?}",
            limits.info_bound(6)
        );
    }

    /// Whether `text` holds `ident` as a whole identifier at `at`.
    fn whole(text: &str, at: usize, ident: &str) -> bool {
        let before = text[..at].chars().next_back();
        let after = text[at + ident.len()..].chars().next();
        let part = |c: Option<char>| c.is_some_and(|c| c.is_alphanumeric() || c == '_');
        !part(before) && !part(after)
    }

    /// The whole-identifier hits of `ident` in `text`.
    fn hits(text: &str, ident: &str) -> usize {
        text.match_indices(ident)
            .filter(|(at, _)| whole(text, *at, ident))
            .count()
    }

    /// Lines without their comments, joined with their whitespace removed,
    /// so a chain rustfmt breaks over lines reads as one.
    fn joined(lines: &[String]) -> String {
        lines
            .iter()
            .filter(|l| !l.trim_start().starts_with("//"))
            .flat_map(|l| l.chars().filter(|c| !c.is_whitespace()))
            .collect()
    }

    /// **T5-7**: every cap is read through `Limits`, the text test is
    /// `fits_text` alone, and the info refusal is `info_bound` alone. Review
    /// note 2: the caps that reach the cache's resolver (`fanout_cap`,
    /// `scan_budget`), the discovery fan-out cap and the explain text are
    /// read through `Limits` too; `max_matches` is the cache's own setting.
    #[test]
    fn t5_7_every_cap_is_read_through_limits() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let exec = file("exec.rs");
        let limits = find(exec, 0, |l| l.starts_with("impl Limits<'_> {"))
            .map(|at| joined(block(exec, at)))
            .unwrap_or_default();
        let mut failures = Vec::new();
        // Each cap read from the config only inside `impl Limits`. The
        // cache's own readers are named exceptions.
        for cap in [
            "config.max_samples",
            "config.max_metric_fanout",
            "config.max_cache_scan",
            "config.max_info_series",
            "config.cache_max_series",
        ] {
            for (name, lines) in &files {
                if name == "labels.rs" || name == "stats.rs" {
                    continue;
                }
                let text = joined(lines);
                let mut outside = hits(&text, cap);
                if cap == "config.cache_max_series" {
                    outside -= hits(&text, "resolver.config.cache_max_series")
                        + hits(&text, "cache.config.cache_max_series");
                }
                if name == "exec.rs" {
                    outside -= hits(&limits, cap);
                }
                if outside != 0 {
                    failures.push(format!(
                        "{name}: `{cap}` {outside} times outside `impl Limits`"
                    ));
                }
            }
            if hits(&limits, cap) != 1 {
                failures.push(format!(
                    "`impl Limits` reads `{cap}` {} times, want 1",
                    hits(&limits, cap)
                ));
            }
        }
        // No `statement_cap`, as a whole identifier; no `info_cap`.
        for (name, lines) in &files {
            let text = joined(lines);
            for ident in ["statement_cap", "info_cap"] {
                if hits(&text, ident) != 0 {
                    failures.push(format!("{name}: `{ident}` {}", hits(&text, ident)));
                }
            }
        }
        // One measure of an escaped length, `fn text_len`: no text is
        // escaped to be measured, and no other place counts one.
        let mut lengths = 0;
        for (name, lines) in &files {
            let text = joined(lines);
            for (at, _) in text.match_indices("escape_query_placeholders(") {
                let rest = &text[at + "escape_query_placeholders(".len()..];
                let mut depth = 1;
                let close = rest.char_indices().find(|&(_, c)| {
                    depth += i32::from(c == '(') - i32::from(c == ')');
                    depth == 0
                });
                if close.is_some_and(|(i, _)| rest[i + 1..].starts_with(".len()")) {
                    failures.push(format!("{name}: a text escaped to be measured"));
                }
            }
            if text.contains("'?'") || text.contains("\"??\"") {
                failures.push(format!("{name}: writes the escaping rule"));
            }
            for (at, _) in text.match_indices("escaped_len(") {
                lengths += 1;
                if name != "exec.rs" || !text[..at].ends_with("self.0+=crate::logql::exec::") {
                    failures.push(format!("{name}: an escaped length outside `fn text_len`"));
                }
            }
        }
        if lengths != 1 {
            failures.push(format!("{lengths} escaped-length measures, want 1"));
        }
        // The info refusal is `Limits::info_bound`'s alone.
        let bounds: usize = files
            .iter()
            .map(|(_, lines)| {
                let text = joined(lines);
                text.matches("info_cardinality_bound(").count()
                    - text.matches("fninfo_cardinality_bound(").count()
            })
            .sum();
        if bounds != 1 || limits.matches("info_cardinality_bound(").count() != 1 {
            failures.push(format!(
                "`info_cardinality_bound(` called {bounds} times, want once, in `impl Limits`"
            ));
        }
        // Review note 2: each reader the caps reach reads them through
        // `Limits`.
        let series = joined(file("series.rs"));
        let exec_text = joined(exec);
        for (name, text, read, want) in [
            (
                "series.rs, the resolver's `fanout_cap`",
                &series,
                "limits().max_metric_fanout()",
                1,
            ),
            (
                "series.rs, the resolver's `scan_budget`",
                &series,
                "limits().max_cache_scan()",
                1,
            ),
            (
                "series.rs, the cache series cap",
                &series,
                "limits().cache_max_series()",
                1,
            ),
            (
                "exec.rs, discovery's `fanout_cap` and fan-out cap",
                &exec_text,
                "limits().max_metric_fanout()",
                2,
            ),
            (
                "exec.rs, discovery's `scan_budget`",
                &exec_text,
                "limits().max_cache_scan()",
                1,
            ),
        ] {
            if text.matches(read).count() < want {
                failures.push(format!(
                    "{name}: `{read}` {} times, want {want}",
                    text.matches(read).count()
                ));
            }
        }
        if !exec_text.contains("fnseries_note(") || !exec_text.contains("limits:&Limits") {
            failures.push("`series_note` does not take `&Limits`".to_string());
        }
        if hits(&series, "resolver.config.cache_max_series") != 1 {
            failures.push(
                "series.rs: `max_matches` is not the cache's own `cache_max_series`".to_string(),
            );
        }
        assert!(failures.is_empty(), "T5-7:\n{}", failures.join("\n"));
    }
}

/// Issue #989 step 5.3: the settings each statement's shape resolves to.
#[cfg(test)]
pub(in crate::metrics) mod read_settings_tests {
    use super::super::series::tests::{block, count, metrics_product};
    use super::*;

    /// An engine over a config with the plan's values.
    pub(in crate::metrics) async fn engine(distributed: bool) -> MetricsEngine {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        let server = StubServer::start(Mode::Code(60));
        let mut config = crate::metrics::read_cache_stub_tests::metrics_config();
        config.read_max_memory_bytes = 1_000;
        config.skip_unavailable_shards = true;
        config.max_replica_delay_secs = 30;
        config.distributed = distributed;
        MetricsEngine::new(
            stub_client(&[&server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[&server]).await,
                cache_config(),
            )),
            config,
        )
    }

    /// **T5-10**: each shape resolves to its builder's settings, and to
    /// the fixed values of the keys that tell the shapes apart.
    #[tokio::test]
    async fn t5_10_each_shape_resolves_to_its_settings() {
        use ExemplarStatement::{Count, Rows, Series, Thinned};
        let shown = |s: &QuerySettings| format!("{s:?}");
        let mut failures = Vec::new();
        for distributed in [false, true] {
            let engine = engine(distributed).await;
            let sent = |shape| {
                engine.sent_settings(ReadSettings {
                    shape,
                    lag_guard: true,
                })
            };
            let mut check = |name: String,
                             got: QuerySettings,
                             want: QuerySettings,
                             keys: &[(&str, Option<&str>)]| {
                if shown(&got) != shown(&want) {
                    failures.push(format!(
                        "{name}: {} against the builder's {}",
                        shown(&got),
                        shown(&want)
                    ));
                }
                for (key, value) in keys {
                    if got.get(key) != *value {
                        failures.push(format!(
                            "{name}: `{key}` {:?}, want {value:?}",
                            got.get(key)
                        ));
                    }
                }
            };
            let product = distributed.then_some("local");
            let common = |extra: &[(&'static str, Option<&'static str>)]| -> Vec<(&'static str, Option<&'static str>)> {
                let mut keys = vec![
                    ("max_query_size", Some("8388608")),
                    ("max_memory_usage", Some("1000")),
                    ("max_replica_delay_for_distributed_queries", Some("30")),
                    ("fallback_to_stale_replicas_for_distributed_queries", Some("1")),
                    ("prefer_localhost_replica", Some("1")),
                ];
                keys.extend_from_slice(extra);
                keys
            };
            check(
                format!("Samples ({distributed})"),
                sent(ReadShape::Samples),
                metrics_read_settings(1_000, true, Some(30)),
                &common(&[("join_algorithm", None), ("distributed_product_mode", None)]),
            );
            check(
                format!("Series ({distributed})"),
                sent(ReadShape::Series),
                series_read_settings(1_000, distributed, true, Some(30)),
                &[
                    common(&[("join_algorithm", Some("hash"))]).as_slice(),
                    &[("distributed_product_mode", product)],
                ]
                .concat(),
            );
            for st in [Count, Rows, Thinned, Series] {
                let bytes = (st != Count).then_some("268435456");
                let block = if st == Count { "65409" } else { "4096" };
                let sharding = (distributed && matches!(st, Rows | Series)).then_some("0");
                check(
                    format!("Exemplar({st:?}) ({distributed})"),
                    sent(ReadShape::Exemplar(st)),
                    exemplar_settings(st, 1_000, distributed, true, Some(30)),
                    &common(&[
                        ("join_algorithm", Some("hash")),
                        ("distributed_product_mode", product),
                        ("max_rows_to_group_by", (st == Rows).then_some("100000")),
                        ("max_result_bytes", bytes),
                        ("max_block_size", Some(block)),
                        ("optimize_distributed_group_by_sharding_key", sharding),
                    ]),
                );
            }
            // Step 9c: a text that does not keep the guard is sent the same
            // but its three.
            for shape in [
                ReadShape::Samples,
                ReadShape::Series,
                ReadShape::Exemplar(Count),
                ReadShape::Exemplar(Rows),
                ReadShape::Exemplar(Thinned),
                ReadShape::Exemplar(Series),
            ] {
                let guarded = sent(shape);
                let want: Vec<(&str, &str)> = guarded
                    .entries()
                    .filter(|(key, _)| {
                        ![
                            "max_replica_delay_for_distributed_queries",
                            "fallback_to_stale_replicas_for_distributed_queries",
                            "prefer_localhost_replica",
                        ]
                        .contains(key)
                    })
                    .collect();
                let got = engine.sent_settings(ReadSettings {
                    shape,
                    lag_guard: false,
                });
                if got.entries().collect::<Vec<_>>() != want {
                    failures.push(format!("{shape:?} with no guard: {}", shown(&got)));
                }
            }
        }
        assert!(failures.is_empty(), "T5-10:\n{}", failures.join("\n"));
    }

    /// **T5-12 (d)**: a fan-out read's shape follows whether it nests the
    /// series tables, bound by its constructor (issue #989 step 6.3a).
    #[test]
    fn t5_12_d_a_fan_out_read_nests_or_not() {
        use super::super::render::names::Form;
        use super::super::render::{Forms, paired_multi};
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let lits = [Fingerprint::from_raw(1).sql_literal()];
        // Review r1 finding 3: the series source alone decides the facts.
        let facts = |series| {
            let stmt = paired_multi(
                &crate::metrics::compiled::tests::compiled_for(
                    &crate::metrics::compiled::tests::TEST_GRID,
                    &tenant,
                ),
                "s",
                "h",
                series,
                0,
                1,
            );
            (stmt.shape(), stmt.form())
        };
        assert_eq!(
            facts(sample::PairedSeries::Ids("IDS")),
            (ReadShape::Series, Forms::One(Form::Lookup))
        );
        assert_eq!(
            facts(sample::PairedSeries::List(&lits)),
            (ReadShape::Samples, Forms::One(Form::Inline))
        );
    }

    /// **T5-11**: each settings builder is called only by the one function
    /// that makes the sent settings (and the builders that build on each
    /// other), and there is one.
    #[test]
    fn t5_11_settings_are_chosen_by_shape_in_one_place() {
        let files = metrics_product();
        let file =
            |name: &str| -> &Vec<String> { &files.iter().find(|(n, _)| n == name).expect(name).1 };
        let exec = file("exec.rs");
        let mut failures = Vec::new();
        let owners = |names: &[&str]| -> Vec<(usize, usize)> {
            (0..exec.len())
                .filter(|&i| {
                    let line = exec[i]
                        .trim()
                        .trim_start_matches("pub(super) ")
                        .trim_start_matches("pub(crate) ");
                    names.iter().any(|n| line.starts_with(&format!("fn {n}(")))
                })
                .map(|i| (i, i + block(exec, i).len()))
                .collect()
        };
        for (call, allowed) in [
            (
                "metrics_read_settings(",
                &["sent_settings", "series_read_settings"][..],
            ),
            (
                "series_read_settings(",
                &["sent_settings", "exemplar_settings"][..],
            ),
            ("exemplar_settings(", &["sent_settings"][..]),
        ] {
            let spans = owners(allowed);
            for (i, line) in exec.iter().enumerate() {
                let code = line.trim();
                if code.starts_with("fn ")
                    || code.starts_with("pub(super) fn ")
                    || code.starts_with("//")
                {
                    continue;
                }
                if code.contains(call)
                    && !code.contains(&format!("_{call}"))
                    && !spans.iter().any(|&(a, b)| i > a && i < b)
                {
                    failures.push(format!(
                        "exec.rs: `{code}` calls `{call}` outside {allowed:?}"
                    ));
                }
            }
        }
        // Plan §5: every metrics file. The builders are exec.rs's own; no
        // other file calls them.
        for (name, lines) in &files {
            if name == "exec.rs" {
                continue;
            }
            for call in [
                "metrics_read_settings(",
                "series_read_settings(",
                "exemplar_settings(",
            ] {
                if count(lines, call) != 0 {
                    failures.push(format!("{name}: calls `{call}`"));
                }
            }
        }
        if count(exec, "series_settings(") != 0 {
            failures.push(format!(
                "exec.rs: `series_settings(` {}",
                count(exec, "series_settings(")
            ));
        }
        // Step 9c: one function makes the list; the dispatcher sends it.
        let makers = |wanted: &str| {
            file(wanted)
                .iter()
                .filter(|l| l.contains("fn sent_settings("))
                .count()
        };
        if makers("exec.rs") != 1 || makers("dispatch.rs") != 0 {
            failures
                .push("the sent settings are not computed by one `fn sent_settings`".to_string());
        }
        assert!(failures.is_empty(), "T5-11:\n{}", failures.join("\n"));
    }
}

/// Issue #989 step 6.2b: the routed read's form and label source, recorded
/// once.
#[cfg(test)]
mod routed_form_tests {
    use super::super::render::names::{Form, LabelSource};
    use super::super::rollup::RoutedRow;
    use super::*;

    fn set(value: &str) -> LabelSet {
        LabelSet::from_normalized([("i".to_string(), value.to_string())]).0
    }

    fn label_row(fp: u128, labels: &LabelSet) -> RoutedRow {
        RoutedRow {
            arm: 2,
            fingerprint: Fingerprint::from_raw(fp),
            t: 0,
            t_last: 0,
            last: 0.,
            min: 0.,
            max: 0.,
            sum: 0.,
            count: 0,
            inc: 0.,
            flags: 0,
            h: Vec::new(),
            labels: labels.to_canonical_json(),
            shard: 0,
        }
    }

    /// **T62b-3**: from the list, exactly the labels given; from the rows,
    /// the labels given and each labels-arm row's labels where the series
    /// has none.
    #[test]
    fn t62b_3_labels_come_from_where_the_form_says() {
        let rows = vec![label_row(7, &set("row7")), label_row(5, &set("row5"))];
        let given = || HashMap::from([(Fingerprint::from_raw(5), set("given5"))]);
        assert_eq!(
            routed_labels(&rows, LabelSource::List, given()),
            given(),
            "from the list"
        );
        let mut want = given();
        want.insert(Fingerprint::from_raw(7), set("row7"));
        assert_eq!(
            routed_labels(&rows, LabelSource::Rows, given()),
            want,
            "from the rows"
        );
    }

    /// **T62b-4**: the form and the label source are decided once, where
    /// the statement is chosen, and every consumer reads them.
    #[test]
    fn t62b_4_no_consumer_re_derives_the_form() {
        use crate::metrics::series::tests::metrics_product;
        use crate::metrics::tests::{code, fn_spans};
        let files: Vec<(String, String)> = metrics_product()
            .into_iter()
            .map(|(name, lines)| (name, code(&lines)))
            .collect();
        let file = |wanted: &str| {
            files
                .iter()
                .find(|(name, _)| name == wanted)
                .map(|(_, t)| t.as_str())
                .unwrap_or_else(|| panic!("no {wanted}"))
        };
        let (exec, rollup, routed) = (file("exec.rs"), file("rollup.rs"), file("render/routed.rs"));
        // A function's whole text, by its bare name.
        let body = |text: &str, name: &str| -> String {
            fn_spans(text, name)
                .into_iter()
                .map(|(a, b)| text[a..b].to_string())
                .collect()
        };
        let mut failures = Vec::new();
        for (name, text) in [
            ("exec.rs", exec),
            ("rollup.rs", rollup),
            ("render/routed.rs", routed),
            ("render/sample.rs", file("render/sample.rs")),
            ("render/series.rs", file("render/series.rs")),
        ] {
            if text.contains("by_ids") {
                failures.push(format!("{name}: `by_ids`"));
            }
        }
        for item in ["struct RollupFetch {", "struct Again {"] {
            let at = exec.find(item).unwrap_or_else(|| panic!("no `{item}`"));
            let end = at + exec[at..].find("\n}").expect("the struct's end");
            for field in ["known:", " ids:", "labels_from:"] {
                if exec[at..end].contains(field) {
                    failures.push(format!("`{item}` has `{field}`"));
                }
            }
        }
        // A `LabelSource` value is produced only in names.rs and, since
        // step 6.3a, `render`'s constructors; elsewhere the name is a match
        // pattern on a value `labels_from` returned.
        for (name, text) in &files {
            if name == "render/names.rs" || name == "render/mod.rs" {
                continue;
            }
            for (at, _) in text.match_indices("LabelSource::") {
                let line_start = text[..at].rfind('\n').map_or(0, |n| n + 1);
                let line_end = at + text[at..].find('\n').unwrap_or(text.len() - at);
                let arm = text[at..line_end].contains("=>");
                let tested = text[line_start..at].ends_with("labels_from(), ");
                if !arm && !tested {
                    let line = text[..at].matches('\n').count() + 1;
                    failures.push(format!("{name}:{line}: a `LabelSource` decided here"));
                }
            }
        }
        for (name, text) in [
            ("routed_statement", body(routed, "routed_statement")),
            ("fetch_rollup", body(exec, "fetch_rollup")),
            ("fetch_raw_again", body(exec, "fetch_raw_again")),
        ] {
            if !text.contains(".labels_from()") {
                failures.push(format!("`{name}` does not call `.labels_from()`"));
            }
            for variant in ["NamedRef::", "Named::"] {
                if text.contains(variant) {
                    failures.push(format!("`{name}` matches on `{variant}`"));
                }
            }
        }
        if body(exec, "fetch_raw_again").contains("fits_text(") {
            failures.push("`fetch_raw_again` tests the text cap".to_string());
        }
        for (name, token, want) in [
            ("exec.rs", "routed_labels_onto", 0),
            // Issue #989 step 6.3a: the routed statement is `render`'s.
            ("exec.rs", "render::routed_as(", 1),
            ("exec.rs", "routed_fetch(", 0),
            ("rollup.rs", "fits_text(", 0),
            ("render/routed.rs", "fits_text(", 0),
            ("render/routed.rs", "fits_len(", 1),
        ] {
            let n = file(name).matches(token).count();
            if n != want {
                failures.push(format!("{name}: `{token}` {n}, want {want}"));
            }
        }
        if !body(routed, "choose").contains("fits_len(") {
            failures.push("`choose` does not test the text cap".to_string());
        }
        for (name, text) in &files {
            if name != "render/routed.rs" && text.contains("RoutedFetch::") {
                failures.push(format!("{name}: `RoutedFetch::`"));
            }
            if name != "render/names.rs"
                && name != "render/routed.rs"
                && (text.contains("Named::Lookup {") || text.contains("Named::Inline {"))
            {
                failures.push(format!("{name}: builds a `Named`"));
            }
        }
        assert!(failures.is_empty(), "T62b-4:\n{}", failures.join("\n"));
    }

    /// **T-P9-16** (issue #989 step P9, code review r1 finding 2): a raw
    /// side named by a recorded lookup keeps the lookup's own text and the
    /// listed count and part W's fact its record holds, as given.
    #[tokio::test]
    async fn t_p9_16_a_recorded_lookup_keeps_its_facts() {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        let server = StubServer::start(Mode::Code(60));
        let expr = pulsus_promql::parse("max_over_time(m[12m])").expect("parses");
        let end = 1_764_999_360_000;
        let params = MetricQueryParams {
            start_ms: end - 4 * 3_600_000,
            end_ms: end,
            step_ms: 720_000,
            peer_view: None,
        };
        let plan = pulsus_promql::plan(&expr, params.plan_params(false, 300_000)).expect("plans");
        let sel = &plan.selectors[0];
        let (lo, hi) = sel.fetch_window(&plan.params);
        let engine = MetricsEngine::new(
            stub_client(&[&server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[&server]).await,
                cache_config(),
            )),
            crate::metrics::read_cache_stub_tests::metrics_config(),
        );
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let cq = crate::metrics::compiled::tests::compiled_for(
            &crate::metrics::compiled::tests::TEST_GRID,
            &tenant,
        );
        let text = "SELECT fingerprint FROM recorded";
        let side = engine.concrete_raw_side(
            &cq,
            sel,
            DataWindow {
                start_ms: lo,
                end_ms: hi,
            },
            RawNaming::Recorded(Naming::Lookup(text.to_string()), false),
            None,
        );
        assert_eq!(
            (side.ids_sql.as_str(), side.series),
            (text, None),
            "T-P9-16: the recorded lookup's text, which lists nothing"
        );
    }

    /// **T62b-6**: a routed plan whose list does not fit the cap holds the
    /// lookup and no pairs; at the default cap, the list and its pairs.
    #[tokio::test]
    async fn t62b_6_a_lookup_plan_keeps_no_pairs() {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::stub_server::{Mode, StubServer};
        let server = StubServer::start(Mode::Code(60));
        let expr = pulsus_promql::parse("max_over_time(m[12m])").expect("parses");
        let end = 1_764_999_360_000;
        let params = MetricQueryParams {
            start_ms: end - 4 * 3_600_000,
            end_ms: end,
            step_ms: 720_000,
            peer_view: None,
        };
        let plan = pulsus_promql::plan(&expr, params.plan_params(false, 300_000)).expect("plans");
        let sel = &plan.selectors[0];
        let route = super::super::rollup::Route {
            level: 0,
            res_ms: 720_000,
            table: "metric_samples_720s".to_string(),
            use_: pulsus_promql::RollupUse::Max,
        };
        let pairs: Vec<(Fingerprint, LabelSet)> = (0..300u128)
            .map(|k| (Fingerprint::from_raw(9_100_000 + k), set(&k.to_string())))
            .collect();
        let scope = HistScope {
            listed: Vec::new(),
            raw_windows: HashMap::new(),
            seen: std::sync::atomic::AtomicBool::new(false),
        };
        let window = sel.fetch_window(&plan.params);
        let mut failures = Vec::new();
        for (cap, form, held) in [
            (Some(2_000), Form::Lookup, false),
            (None, Form::Inline, true),
        ] {
            let engine = MetricsEngine::new(
                stub_client(&[&server]).await,
                std::sync::Arc::new(super::super::labels::LabelCache::new(
                    stub_client(&[&server]).await,
                    cache_config(),
                )),
                crate::metrics::read_cache_stub_tests::metrics_config(),
            );
            let engine = match cap {
                Some(c) => engine.with_statement_cap(c),
                None => engine,
            };
            let tenant = Tenant::from_header(None, false).expect("the empty tenant");
            let cq = crate::metrics::compiled::tests::compiled_for(
                &crate::metrics::compiled::tests::TEST_GRID,
                &tenant,
            );
            let got = engine.rollup_fetch_plan(
                &cq,
                sel,
                RoutedPlace::of(sel.id, &route, window, 1, false, &scope),
                rollup_series(Naming::Listed(pairs.clone()), || {
                    engine.id_statement(&cq, sel, window)
                }),
                &plan.params,
                None,
                &scope,
            );
            let SelectorFetchPlan::Rollup(rf) = got else {
                panic!("a routed plan")
            };
            if (rf.named.form(), rf.pairs.is_some()) != (form, held) {
                failures.push(format!(
                    "cap {cap:?}: form {:?}, pairs held {}",
                    rf.named.form(),
                    rf.pairs.is_some()
                ));
            }
        }
        assert!(failures.is_empty(), "T62b-6:\n{}", failures.join("\n"));
    }
}

/// **U-P2-3 (issue #989 step P2)**: a verdict row's error is the
/// evaluator's own text, by kind and side.
#[cfg(test)]
mod verdict_tests {
    use super::super::grouped::MatchSpec;
    use super::super::grouped_rows::MatchVerdictRow;
    use super::verdict_error;
    use pulsus_promql::{Group, PromqlError};

    /// The functions `needle` occurs in, in order, its own `fn` aside.
    fn homes(hay: &str, needle: &str) -> Vec<String> {
        hay.match_indices(needle)
            .filter(|(at, _)| !hay[..*at].ends_with("fn "))
            .map(|(at, _)| {
                let head = &hay[..at];
                let from = head
                    .rfind("\n    fn ")
                    .into_iter()
                    .chain(head.rfind("\n    async fn "))
                    .chain(head.rfind("\n    pub fn "))
                    .chain(head.rfind("\n    pub async fn "))
                    .chain(head.rfind("\n    pub(super) async fn "))
                    .chain(head.rfind("\n    pub(super) fn "))
                    .chain(head.rfind("\nfn "))
                    .chain(head.rfind("\nasync fn "))
                    .chain(head.rfind("\npub fn "))
                    .chain(head.rfind("\npub(crate) fn "))
                    .chain(head.rfind("\npub(super) fn "))
                    .chain(head.rfind("\n    pub(in crate::metrics) fn "))
                    .chain(head.rfind("\n        pub(in crate::metrics) fn "))
                    .chain(head.rfind("\npub(in crate::metrics) fn "))
                    .max()
                    .expect("a function");
                let sig = &head[from..];
                let name = &sig[sig.find("fn ").expect("fn") + 3..];
                name[..name.find(['(', '<']).expect("its name")].to_string()
            })
            .collect()
    }

    fn kv(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn row(e1: u8) -> MatchVerdictRow {
        MatchVerdictRow {
            e1,
            sig: kv(&[("job", "x")]),
            sample: kv(&[("i", "e"), ("job", "x")]),
            duplicate: kv(&[("i", "d"), ("job", "x")]),
        }
    }

    fn text(spec: &MatchSpec, name: &str, row: MatchVerdictRow) -> String {
        match verdict_error(spec, name, row) {
            PromqlError::BadMatching { detail } => detail,
            other => panic!("{other:?}"),
        }
    }

    /// **U9a-2**: each continuation decision has one place: every phase is
    /// checked in `check_phase`; a node's rows are judged in `Fired::of`;
    /// each staged kind's set is written by its stager alone; the explain-only entry is written once.
    #[test]
    fn u9a_2_each_continuation_decision_has_one_place() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let body = |head: &str| -> &str {
            let from = product.find(head).unwrap_or_else(|| panic!("{head}"));
            let rest = &product[from..];
            &rest[..rest.find("\n}\n").expect("its end")]
        };
        let occurrences = |hay: &str, needle: &str| hay.matches(needle).count();
        let check = body("    fn check_phase(");
        let check = &check[..check.find("\n    }\n").expect("its end")];
        assert_eq!(
            (
                occurrences(product, "check::phase("),
                occurrences(check, "check::phase(")
            ),
            // Issue #989 step P9: + `Phase::RawPush`.
            (5, 5),
            "U9a-2: check_phase is the one caller of check::phase"
        );
        // Step 9a r2: every fact an effect of `Fired::of` or `continue_reads`
        // rests on is computed in one place (the plan's §2.1): its text
        // occurs that often in the product and inside that function.
        let fn_text = |head: &str| -> &str {
            let from = product.find(head).unwrap_or_else(|| panic!("{head}"));
            let rest = &product[from..];
            let end = if head.starts_with("    ") {
                "\n    }\n"
            } else {
                "\n}\n"
            };
            &rest[..rest.find(end).expect("its end")]
        };
        for (fact, home, times, here) in [
            // Step 9a r2 (code review r1): the follow-up's form, decided
            // once where its rows are read and rendered as it is; the
            // instant push's own, by its stager.
            ("RunShape::range(", "\nfn mem_result(", Some(1), 1),
            ("follow_up.shape,", "    async fn follow_listed(", None, 1),
            (
                "RunShape::of(",
                "\nimpl StagedForm for ListedInstant<",
                Some(1),
                1,
            ),
            // Step 9b-7: where the rows are read.
            ("rows.hist_n()", "    async fn run_push<", Some(1), 1),
            ("hist_n > 0;", "    async fn run_push<", Some(1), 1),
            ("rows.histograms()", "    async fn run_push<", Some(1), 1),
            (".first_bad()", "    async fn run_push<", Some(1), 1),
            (
                "MatchJoin { shape, spec }",
                "\nimpl<'c> MatchJoin<'c> {",
                Some(1),
                1,
            ),
            (
                "Fallback::Raw { .. }))",
                "    async fn continue_reads(",
                Some(1),
                1,
            ),
            (
                "fits_text(stmt.sql())",
                "    async fn continue_reads(",
                Some(1),
                1,
            ),
            (
                "rows?.into_iter().next()",
                "    async fn continue_reads(",
                Some(1),
                1,
            ),
            ("scope.seen()", "    async fn continue_reads(", Some(1), 1),
            (
                "then.has(Continuation::Follow)",
                "\nfn mem_result(",
                Some(1),
                1,
            ),
            ("reread.then(", "    async fn fetch_rollup(", Some(1), 1),
            (
                "continuation_entry(",
                "    async fn read_selectors(",
                Some(1),
                1,
            ),
            (
                "SelectorFetchPlan::Rollup(",
                "    async fn read_selectors(",
                None,
                1,
            ),
            // Step 9b-2: a kept level side's unsent read is a record.
            (
                "SelectorFetchPlan::Rollup(",
                "    async fn continue_reads(",
                None,
                0,
            ),
            // Issue #989 step P9's rows (plan-P9 §0, 9a's §2.1 layout).
            (
                "pushed_nodes(raw_plan,",
                "    async fn continue_reads(",
                Some(1),
                1,
            ),
            (
                ".stage_raw_again(",
                "    async fn continue_reads(",
                Some(1),
                1,
            ),
            // Step 9b-3: a side's recorded naming, taken once.
            (
                "read.into_naming()",
                "    fn of(records: Vec<(SelectorId, KeptRead)>)",
                Some(1),
                1,
            ),
            (
                "self.decline_node(",
                "    async fn continue_reads(",
                Some(2),
                2,
            ),
            ("p9_note(", "    fn stage_raw_again(", Some(2), 1),
            (
                "fetch_window(&raw.params)",
                "    fn stage_raw_again(",
                Some(0),
                0,
            ),
            (
                "HistScope::routing_off()",
                "    fn stage_raw_again(",
                Some(1),
                1,
            ),
        ] {
            if let Some(times) = times {
                assert_eq!(
                    occurrences(product, fact),
                    times,
                    "U9a-2: `{fact}` computed {times}"
                );
            }
            assert_eq!(
                occurrences(fn_text(home), fact),
                here,
                "U9a-2: `{fact}` in `{}`",
                home.trim()
            );
        }
        // One representation a decision: the follow-up on `then`'s Follow,
        // its window only the payload.
        let words = |head: &str, word: &str| {
            let code: String = fn_text(head)
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .collect::<Vec<_>>()
                .join("\n");
            regex::Regex::new(&format!(r"\b{word}\b"))
                .expect("a pattern")
                .find_iter(&code)
                .count()
        };
        assert_eq!(
            words("\nfn mem_result(", "window"),
            2,
            "U9a-2: the window decides"
        );
        // The match is the first bad step's presence, read once.
        assert_eq!(
            occurrences(product, ".matched()"),
            0,
            "U9a-2: the match read twice"
        );
        // The driver names no node's rows: a verdict's alone, matched once.
        let code: String = fn_text("    async fn continue_reads(")
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        assert_eq!(
            regex::Regex::new(r"\brows\b")
                .expect("a pattern")
                .find_iter(&code)
                .count(),
            2,
            "U9a-2: the driver reads a verdict's rows"
        );
        assert_eq!(
            regex::Regex::new(r"\.matching\b")
                .expect("a pattern")
                .find_iter(product)
                .count(),
            1,
            "U9a-2: the explicit-match join classified once"
        );
        // Each staged kind's set is written once, by its stager, and read
        // back as a field: no reader maps a variant to a set.
        for (set, writers) in [
            ("Then::for_node(", 2),
            ("Then::LEVEL_INSTANT", 1),
            ("Then::FOLLOW", 1),
            ("Then::ROUTED", 1),
        ] {
            assert_eq!(
                occurrences(product, set),
                writers,
                "U9a-2: {set} written once a stager"
            );
        }
        // Step 9b-7: each is its statement's, read back by no other name.
        assert_eq!(
            occurrences(product, "    fn then(&self) -> Then {"),
            0,
            "U9a-2: a reader of its own"
        );
        // The follow-up's one decision: the form's `is_instant`, passed to
        // the renderer that writes the statement's gate.
        let mem = body("impl<'e, 'q, 'n> MemInstant<'e, 'q, 'n> {");
        assert_eq!(
            (
                occurrences(product, "is_instant("),
                occurrences(mem, "is_instant(")
            ),
            (1, 1),
            "U9a-2: the follow-up decided once, in the form's `new`"
        );
        // A routed read's re-read is its recorded continuation.
        let rollup = body("    async fn fetch_rollup(");
        let rollup = &rollup[..rollup.find("\n    }\n").expect("its end")];
        assert!(
            rollup.contains("plan.sql.then().has(Continuation::Reread)")
                && !rollup.contains("again: Some("),
            "U9a-2: fetch_rollup reads its continuation"
        );
        let grouped = include_str!("render/grouped.rs");
        let by_mem = &grouped[grouped
            .find("pub fn grouped_fetch_by_mem(")
            .expect("the renderer")..];
        let by_mem = &by_mem[..by_mem.find("\n}\n").expect("its end")];
        assert!(
            !by_mem.contains("is_instant("),
            "U9a-2: the renderer takes the decision"
        );
        let follow = fn_text("    async fn follow_listed(");
        let fetch = &grouped[grouped
            .find("pub fn grouped_fetch(\n")
            .expect("the renderer")..];
        let fetch = &fetch[..fetch.find("\n}\n").expect("its end")];
        for decision in ["is_instant(", "RunShape::of(", "RunForm::of(", "run_form("] {
            assert!(
                !follow.contains(decision) && !fetch.contains(decision),
                "U9a-2: the follow-up's form decided again (`{decision}`)"
            );
        }
        assert_eq!(
            occurrences(product, "level_sides"),
            0,
            "U9a-2: no second record"
        );
        assert_eq!(
            occurrences(product, "continuation_entry("),
            1,
            "U9a-2: one entry writer"
        );
    }

    /// **U9b3-1** (issue #989 step 9b-3): one stager over `NodePlan`: each
    /// form is told apart in `stage_node` alone and made by its one
    /// constructor, whichever caller stages it; each push, its explain entry
    /// and its recorded read are written by `stage_form` alone.
    #[test]
    fn u9b3_1_one_stager_over_the_node_plan() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let shape = include_str!("shape.rs");
        let shape = &shape[..shape.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (hay, needle, want) in [
            // The callers of the stager, and of the one that restages.
            (
                product,
                ".stage_node(",
                &["stage_first", "stage_raw_again"][..],
            ),
            (
                product,
                ".stage_first(",
                &["read_selectors", "read_selectors"],
            ),
            (product, ".stage_raw_again(", &["continue_reads"]),
            (product, ".stage_form(", &["stage_node"; 6]),
            (product, ".fit_node(", &["stage_form"]),
            (product, "NodeForm::", &["stage_node"; 6]),
            // What a staged node writes.
            (product, "staged.push(", &["stage_form"]),
            (product, "e.push(F::STAGE", &["stage_form"]),
            (product, "form.reads(", &["stage_form"]),
            (product, "form.declined(", &["stage_form"]),
            (product, "self.read_declined(", &["stage_form"]),
            // One statement, accepted at any length: the trait's default.
            (product, "first_forms: false", &["fit"]),
            (product, "Ok((self.render(None), None))", &["last"]),
            // No series and a built point to observe.
            (product, "&NODE_NO_SERIES", &["over_level"]),
            // Each form's constructor: stage P's callers, then P9's.
            (
                product,
                "NodePlan::listed(",
                &["read_selectors", "raw_instant_node"],
            ),
            (product, "NodePlan::level_instant(", &["read_selectors"]),
            (
                product,
                "NodePlan::mem_instant(",
                &["read_selectors", "raw_instant_node"],
            ),
            (product, "NodePlan::mem_range(", &["read_selectors"]),
            (
                product,
                "NodePlan::raw_range(",
                &["read_selectors", "raw_range_node"],
            ),
            // What a raw form is prepared as, staged first or again.
            (
                product,
                ".concrete_raw_side(",
                &["raw_range_node", "raw_join_side"],
            ),
            (
                product,
                ".raw_range_node(",
                &["read_selectors", "raw_again"],
            ),
            (product, ".raw_join_side(", &["read_selectors", "raw_again"]),
            (
                product,
                ".raw_instant_node(",
                &["read_selectors", "raw_again"],
            ),
            (shape, "raw_instant(", &["choose"]),
            (product, "raw_instant(", &["raw_again"]),
            (
                product,
                ".listed_len()",
                &["concrete_raw_side", "level_side"],
            ),
            (product, "NodePlan::level_range(", &["read_selectors"]),
            (product, "NodePlan::join(", &["read_selectors", "raw_again"]),
            (shape, "NodeForm::Listed {", &["listed"]),
            (shape, "NodeForm::LevelInstant {", &["level_instant"]),
            (shape, "NodeForm::MemInstant {", &["mem_instant"]),
            (shape, "NodeForm::MemRange {", &["mem_range"]),
            (shape, "NodeForm::RawRange {", &["raw_range"]),
            (shape, "NodeForm::Sided {", &["level_range", "join"]),
            // A concrete name's members, for stage P and for P9.
            (product, ".mem_of_lookup(", &["raw_instant_node"]),
            (product, "KeptSides::of(", &["raw_again"]),
            (product, "kept.take(", &["raw_again"; 3]),
            // The plan a kept node is staged again over: chosen once, for
            // its preparation, its declined reads and what is sent.
            (
                product,
                "&cq.raw_plan",
                &["read_selectors", "continue_reads"],
            ),
            // A declined node's reads, written for a stager and a decline.
            (
                product,
                "self.write_fallbacks(",
                &["read_declined", "decline_node"],
            ),
            // The conditions a first form is offered; the series a routed
            // read's form names.
            (product, "Conditions::of(", &["new", "new"]),
            (product, "ChosenSeries::of(", &["choose_routed"]),
            // A join's operands, in order: put in position for either
            // caller, and rendered.
            (product, ".sides()", &[]),
            (shape, ".sides()", &["join", "specs"]),
            // A join's side, kept until its node is staged.
            (product, "join_sides.push(", &["read_selectors"]),
            (product, ".into_lookup()", &["of"]),
            // A staged range node's payload with no level side, and each
            // kind's recorded read.
            (product, "raw_range_push(", &["staged", "staged"]),
            (product, "range_read(", &["reads", "reads", "reads"]),
            (product, "grouped_read(", &["reads", "reads"]),
            // How a range node's rows are read, and that its name drops.
            (product, "range_push(shape)", &["raw_range_push"]),
            (shape, "decide_range(", &["range_push"]),
            (shape, "range_push(r)", &["push"]),
            (product, "decide_range(", &[]),
            // Gone: a join with one side, a side with no naming.
            (product, "JoinSides", &[]),
            (product, "RecordedNode", &[]),
            (product, "names_series", &[]),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        // A selector is given once: no function takes it and its ID too.
        let both: Vec<&str> = regex::Regex::new(r"\bfn (\w+)(?:<[^(]*>)?\(([^{;]*?)\) (?:->|\{)")
            .expect("a pattern")
            .captures_iter(product)
            .filter(|c| c[2].contains(": &SelectorSpec") && c[2].contains(": SelectorId"))
            .map(|c| c.get(1).expect("a name").as_str())
            .collect();
        if !both.is_empty() {
            failures.push(format!("a selector and its ID: {both:?}"));
        }
        // An explain stage's name is spelled once.
        for stage in [
            concat!("\"", "pushed_aggregate\""),
            concat!("\"", "grouped_fetch\""),
        ] {
            let n = [product, shape].map(|s| s.matches(stage).count());
            if n != [1, 0] {
                failures.push(format!("{stage}: {n:?}, want once in exec.rs"));
            }
        }
        let stagers: Vec<&str> = regex::Regex::new(r"fn (stage_\w+)")
            .expect("a pattern")
            .captures_iter(product)
            .map(|c| c.get(1).expect("a name").as_str())
            .collect();
        if stagers != ["stage_first", "stage_node", "stage_form", "stage_raw_again"] {
            failures.push(format!("the stagers: {stagers:?}"));
        }
        assert!(failures.is_empty(), "U9b3-1:\n{}", failures.join("\n"));
    }

    /// **U9c-1** (issue #989 step 9c): what a statement is sent with is
    /// judged once, recorded where the statement is checked, and made into
    /// the list in one place, for every send; no caller passes settings
    /// beside a statement.
    #[test]
    fn u9c_1_a_statements_settings_have_one_place() {
        let cut = |text: &'static str| match text.find("\nmod tests {") {
            Some(at) => &text[..at],
            None => text,
        };
        let exec = cut(include_str!("exec.rs"));
        let dispatch = cut(include_str!("dispatch.rs"));
        let render = cut(include_str!("render/mod.rs"));
        let check = cut(include_str!("render/check.rs"));
        let sql = cut(include_str!("sql.rs"));
        let series = cut(include_str!("render/series.rs"));
        let series_where = cut(include_str!("render/series_where.rs"));
        let mut failures = Vec::new();
        for (file, hay, needle, want) in [
            // Whether the text keeps the lag guard.
            ("exec", exec, "one_table_per_access(", &["of"][..]),
            ("dispatch", dispatch, "one_table_per_access(", &[]),
            ("render", render, "one_table_per_access(", &[]),
            // Recorded with the mark, and judged at the send only for a text
            // no statement holds.
            ("render", render, "ReadSettings::of(", &["mark_checked"]),
            ("check", check, ".mark_checked()", &["at_build"]),
            ("exec", exec, "ReadSettings::of(", &["settings"]),
            // The tables sent with it, named once for the two readers.
            ("render", render, ".external_names()", &["mark_checked"]),
            ("check", check, ".external_names()", &["for_statement"]),
            ("check", check, ".table_sides()", &[]),
            // A read and its list are put together once: by the read itself.
            ("dispatch", dispatch, "read.settings()", &["of"]),
            ("exec", exec, "stmt.settings()", &[]),
            ("exec", exec, "Outgoing::of(", &["outgoing"]),
            (
                "exec",
                exec,
                "self.outgoing(",
                &[
                    "fetch_each_charged",
                    "fetch_lookup",
                    "fetch_text",
                    "exemplars",
                    "exemplars",
                    "exemplars",
                ],
            ),
            // A bare text's shape is its writer's: the engine gives none,
            // and sends every one by one entry.
            ("exec", exec, "BareText::new(", &[]),
            ("exec", exec, "BareText { shape", &["new"]),
            ("exec", exec, "fetch_rows(", &[]),
            ("exec", exec, "fetch_series_rows", &[]),
            ("series", series, "BareText::new(", &[]),
            // The labelled series read, whichever way its series are named.
            (
                "series_where",
                series_where,
                "BareText::new(",
                &["labelled"],
            ),
            ("series", series, ".labelled(", &["discovery_series_query"]),
            // A statement's shape, told once from its other facts.
            ("render", render, "ReadShape::Samples", &["given", "shape"]),
            (
                "render",
                render,
                "ReadShape::Series",
                &["new", "given", "shape"],
            ),
            (
                "render",
                render,
                "Facts::new(",
                &["given", "unchecked_for_test"],
            ),
            (
                "sql",
                sql,
                ".labelled(",
                &["discovery_fetch_multi", "discovery_fetch_by_names"],
            ),
            (
                "sql",
                sql,
                "BareText::new(",
                &[
                    "discovery_names_query",
                    "discovery_label_names_query",
                    "discovery_label_values_query",
                    "distinct_metric_names_probe",
                    "metadata_query",
                    "exemplar_count_query",
                    "exemplar_rows_query",
                    "exemplar_thinned_query",
                    "exemplar_series_query",
                ],
            ),
            // The list, made in one place, the comment in it.
            ("exec", exec, ".sent_settings(", &["outgoing"]),
            ("dispatch", dispatch, "sent_settings(", &[]),
            (
                "exec",
                exec,
                "lag_guard(settings",
                &["metrics_read_settings"],
            ),
            ("exec", exec, ".log_comment()", &["sent_settings"]),
            ("exec", exec, "\"log_comment\"", &["sent_settings"]),
            ("dispatch", dispatch, "\"log_comment\"", &[]),
            // The dispatcher changes none, and sends them once.
            ("dispatch", dispatch, ".set(", &[]),
            ("dispatch", dispatch, ".without(", &[]),
            ("dispatch", dispatch, "settings.clone()", &[]),
            // None beside a statement.
            ("exec", exec, "&settings", &[]),
            ("exec", exec, ": &QuerySettings", &[]),
            ("dispatch", dispatch, ": &QuerySettings", &[]),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("{file}: `{needle}`: {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "U9c-1:\n{}", failures.join("\n"));
    }

    /// **U9b4-1** (issue #989 step 9b-4): a staged node is an owned record,
    /// made in one place and dispatched in one, which finds its candidate by
    /// its place and takes the explicit match from it alone.
    #[test]
    fn u9b4_1_a_staged_node_is_dispatched_in_one_place() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let shape = include_str!("shape.rs");
        let shape = &shape[..shape.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (hay, needle, want) in [
            // The record: made by the stager, each kind by its form.
            (product, "staged.push(StagedNode {", &["stage_form"][..]),
            (product, "form.staged(", &["stage_form"]),
            (
                product,
                "let kind = StagedKind::",
                &["raw_range_push", "staged", "staged", "staged", "staged"],
            ),
            // Its statement, for a phase's check and the explain entry.
            (product, "StagedNode::statement", &["check_phase"]),
            (product, ".statement()", &["read_selectors"]),
            // Its dispatch: stage P's nodes over stage P's candidates, P9's
            // over the routing-off ones they were staged from.
            (product, ".run_push(", &["run_pushes"]),
            (
                product,
                ".run_pushes(",
                &["read_selectors", "continue_reads"],
            ),
            (
                product,
                ".run_pushes(&mut cq.nodes, candidates.nodes(), budget)",
                &["read_selectors"],
            ),
            (
                product,
                ".run_pushes(&mut cq.nodes, raw_nodes.iter(), budget)",
                &["continue_reads"],
            ),
            // A candidate by its place, for the restage and the dispatch.
            (product, "node_at(", &["continue_reads", "run_pushes"]),
            (shape, ".self_pos == self_pos", &["node_at"]),
            (product, ".self_pos ==", &[]),
            // The explicit match, read from the candidate alone.
            (product, "MatchJoin::of(", &["run_pushes"]),
            (product, "MatchJoin { shape, spec }", &["of"]),
            (product, "PendingPush", &[]),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        // It borrows nothing, and stands beside the plan it is staged from.
        for head in [
            "\npub(super) struct StagedNode {",
            "\npub(super) enum StagedKind {",
        ] {
            if shape.matches(head).count() != 1 {
                failures.push(format!("`{}`: not once", head.trim()));
            }
        }
        assert!(failures.is_empty(), "U9b4-1:\n{}", failures.join("\n"));
    }

    /// **U9b5-1** (issue #989 step 9b-5): the compiled query holds the
    /// staged nodes, the only `StagedNodes` made: set once a round, when
    /// the round is staged, taken in one place, when it is sent, and read
    /// between by the explain entries, the phase checks and the merge rule,
    /// which are given no other list; and one plan is read, the compiled
    /// query's, named once in each function that reads it.
    #[test]
    fn u9b5_1_the_compiled_query_holds_the_staged_nodes() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let compiled = include_str!("compiled.rs");
        let compiled = &compiled[..compiled.find("mod tests {").expect("the tests")];
        let rounds = &["read_selectors", "continue_reads"][..];
        let mut failures = Vec::new();
        for (hay, needle, want) in [
            // Set, open, sent; set, sent; checked; the merge rule.
            (
                product,
                "cq.nodes",
                &[
                    "read_selectors",
                    "read_selectors",
                    "read_selectors",
                    "continue_reads",
                    "continue_reads",
                    "check_phase",
                    "merged_listed_read",
                ][..],
            ),
            (product, "let mut staged: Vec<StagedNode> = ", rounds),
            (product, "cq.nodes.hold(staged);", rounds),
            (product, ".run_pushes(&mut cq.nodes, ", rounds),
            (product, "nodes.take()", &["run_pushes"]),
            (product, "for node in cq.nodes.iter()", &["read_selectors"]),
            (product, "cq.nodes.iter().filter_map(", &["check_phase"]),
            (product, "!cq.nodes.is_empty()", &["merged_listed_read"]),
            // No other list of them is made, or handed to a reader.
            (product, "StagedNodes::", &[]),
            (compiled, "StagedNodes::none(),", &["compile"]),
            (product, "[StagedNode]", &[]),
            // One plan: the compiled query's, on the read grid while a
            // filled request is read.
            (product, "compiled.plan.clone()", &[]),
            (product, "compiled.plan.params", &["read_filled"; 2]),
            (product, "&cq.plan", rounds),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        let field = "    pub(super) nodes: super::shape::StagedNodes,";
        if compiled.matches(field).count() != 1 {
            failures.push(format!("`{}`: not once", field.trim()));
        }
        assert!(failures.is_empty(), "U9b5-1:\n{}", failures.join("\n"));
    }

    /// **U9b6-1** (issue #989 step 9b-6): what a statement's rows may decide
    /// is held by the statement. It is recorded in two places, by the stager
    /// for a node, whose set stands alone only when it has no statement, and
    /// by a routed read's one constructor; the explain-only entries, the
    /// dispatch and a routed read's re-read take it from there; no carrier
    /// holds a set beside its statement.
    #[test]
    fn u9b6_1_the_continuations_are_on_the_statement() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let shape = include_str!("shape.rs");
        let shape = &shape[..shape.find("\nmod tests {").expect("the tests")];
        let render = include_str!("render/mod.rs");
        let render = &render[..render.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (hay, needle, want) in [
            // Recorded.
            (product, ".deciding(", &["of"][..]),
            (product, "sql.deciding(Then::ROUTED)", &["of"]),
            (product, "NodeStatement::of(sql, then)", &["stage_form"]),
            (shape, ".deciding(", &["of"]),
            (shape, "=> NodeStatement::NoSeries(then)", &["of"]),
            (render, ".deciding(", &["deciding"]),
            // Read: a selector's entry; a node's entry, a routed read's
            // re-read, and what goes with a node's rows.
            // Whether a set leaves anything open: one test, for both.
            (product, "s.then().decides()", &["read_selectors"]),
            (product, "= Then::NONE", &[]),
            (render, "then.decides()", &["continuation_entry"]),
            (render, "= Then::NONE", &["decides"]),
            (product, "sql.then()", &["read_selectors", "fetch_rollup"]),
            (product, "sql.into_parts()", &["run_push"]),
            (shape, "sql.then()", &["into_parts"]),
            (product, "fetch_plan.then()", &[]),
            (product, "node.then", &[]),
            (product, "plan.then", &[]),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        for (hay, head, sets) in [
            (product, "\nstruct RollupFetch {", 0),
            (shape, "\npub(super) struct StagedNode {", 0),
            (shape, "\npub(super) enum StagedKind {", 0),
            (shape, "\npub(super) struct LevelPart {", 0),
            (shape, "\npub(super) enum NodeStatement {", 1),
        ] {
            let got = hay.find(head).map(|at| {
                let item = &hay[at..];
                item[..item.find("\n}").expect("its end")]
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("//"))
                    .filter(|l| l.contains("Then"))
                    .count()
            });
            if got != Some(sets) {
                failures.push(format!("`{}`: {got:?} sets, want {sets}", head.trim()));
            }
        }
        assert!(failures.is_empty(), "U9b6-1:\n{}", failures.join("\n"));
    }

    /// **U9b7-1** (issue #989 step 9b-7): what a pushed node's rows decide is
    /// decided once, where they are read, for every kind of node and both
    /// rounds; the driver takes the outcome and tells no kind apart; a node a
    /// listed read is owed to is no reply until it is read; and the evaluator
    /// is given the rows alone.
    #[test]
    fn u9b7_1_a_nodes_rows_are_judged_where_they_are_read() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (needle, want) in [
            ("PushResult", &[][..]),
            // The one decision, of a range node's rows and of an instant's,
            // which one maker gives for a level's and a raw one's; and the
            // sets it reads.
            ("Fired::of(", &["run_push", "of_instant"]),
            ("NodeReply::of_instant(", &["run_push", "instant"]),
            ("then.has(Continuation::Histograms)", &["of"]),
            ("then.has(Continuation::Reread)", &["staged", "of"]),
            (
                "Fired::Declined {",
                &["continue_reads", "continue_reads", "of"],
            ),
            (
                "Fired::Kept {",
                &["continue_reads", "continue_reads", "of", "of"],
            ),
            // The re-read's records, made where a node is kept.
            (".kept()", &["of"]),
            // Why a node is discarded, and its stage.
            ("Reason::Histograms", &["stage", "of"]),
            ("Reason::Matched(", &["continue_reads", "stage", "of"]),
            (
                "reason.stage(plan_explain)",
                &["continue_reads", "decline_node"],
            ),
            ("explain.push(NODE_STAGE", &["stage"]),
            ("=> HISTOGRAMS", &["stage"]),
            ("=> MATCHING", &["stage"]),
            // What a level's answer says, beside its rows.
            ("lower_built(&mut built, b)", &["continue_reads"]),
            ("served_note(", &["fetch_rollup", "run_push"]),
            ("e.rollup = true", &["continue_reads"]),
            // The nodes a listed read is owed to.
            (
                "Sent::Follow(",
                &["follow_ups", "follow_results", "mem_result"],
            ),
            (
                "follow_ups(",
                &["follow_if_any", "follow_listed", "follow_listed"],
            ),
            // A node's rows, told apart by the evaluator alone.
            ("Rows::Instant {", &["answer", "of_instant"]),
            ("Rows::Range {", &["run_push", "answer"]),
            (".answer(&token)", &["nodes_offloaded"]),
            // An instant's runs, direct or followed: one reader, given the
            // statement or none.
            ("self.fetch_grouped_runs(", &["run_push", "follow_listed"]),
            // What the raw round does not keep of its fallbacks' replies.
            ("&mut None", &["take_raw_fallbacks"]),
            ("take_raw_fallbacks(", &["continue_reads", "continue_reads"]),
        ] {
            let got = homes(product, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        // An instant with no statement has no runs: the reader says so, and
        // neither of its callers.
        let mut empty = homes(product, "Vec::new()");
        empty.retain(|f| ["run_push", "follow_listed", "fetch_grouped_runs"].contains(&f.as_str()));
        if empty != ["fetch_grouped_runs"] {
            failures.push(format!("no runs, said in {empty:?}"));
        }
        // No set is held once the rows are read, but by a node still owed a
        // read, whose reply it decides; no kept node holds what is sent.
        for (head, words, times) in [
            ("\nstruct NodeReply<'c> {", "Then", 0),
            ("\nstruct NodeRows {", "Then|Fallback|KeptRead|MatchJoin", 0),
            ("\nenum Rows {", "Then|Fallback|KeptRead|MatchJoin", 0),
            ("\nstruct FollowUp {", "Then", 1),
        ] {
            let got = product.find(head).map(|at| {
                let item = &product[at..];
                let item: String = item[..item.find("\n}").expect("its end")]
                    .lines()
                    .filter(|l| !l.trim_start().starts_with("//"))
                    .collect();
                regex::Regex::new(&format!(r"\b(?:{words})\b"))
                    .expect("a pattern")
                    .find_iter(&item)
                    .count()
            });
            if got != Some(times) {
                failures.push(format!("`{}`: {got:?} of {words}", head.trim()));
            }
        }
        assert!(failures.is_empty(), "U9b7-1:\n{}", failures.join("\n"));
    }

    /// **U9b2-1** (issue #989 step 9b-2): each decision of a fallback is made
    /// in one place: its text occurs that often in the product, each time in
    /// one of the functions named.
    #[test]
    fn u9b2_1_each_fallback_decision_has_one_place() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let routed = include_str!("render/routed.rs");
        let sample = include_str!("render/sample.rs");
        let series = include_str!("render/series.rs");
        let grouped = include_str!("render/grouped.rs");
        let grouped = &grouped[..grouped.find("\nmod tests {").expect("the tests")];
        let sent = include_str!("../logql/exec/settings_errors.rs");
        let sent = &sent[..sent.find("\nmod tests {").expect("the tests")];
        let mut failures = Vec::new();
        for (hay, needle, want) in [
            // No fallback holds a written plan.
            (product, "Fallback::Plan", vec![]),
            // A routed read, sent now or recorded: where it reads, the form
            // chosen, its text and its plan, each once.
            (
                product,
                "self.record_routed(",
                vec!["read_selectors", "level_side"],
            ),
            (
                product,
                "RoutedPlace::of(",
                vec!["level_side", "routed_inputs"],
            ),
            (
                product,
                "self.choose_routed(",
                vec!["rollup_fetch_plan", "record_routed"],
            ),
            (
                product,
                "self.routed_plan(",
                vec!["fallback_plan", "rollup_fetch_plan"],
            ),
            (
                product,
                "self.gated_read(",
                vec!["choose_routed", "routed_plan"],
            ),
            (product, ".choose(", vec!["choose_routed"]),
            (
                product,
                "querytext::fits_len(",
                vec!["cannot_fit", "fits_text"],
            ),
            (
                product,
                concat!("render::", "routed_as("),
                vec!["routed_plan"],
            ),
            (product, "RollupFetch::of(", vec!["routed_plan"]),
            // The series a pushed side and its own read name.
            (product, "historical_series_subquery(", vec!["id_statement"]),
            (
                product,
                "self.id_statement(",
                vec!["concrete_raw_side", "level_side", "routed_inputs"],
            ),
            (grouped, "ascending(&mut", vec!["listed_side"]),
            // The name both a side's ID statement and its routed read take;
            // the labels a member is counted by and written with; the
            // column of a routed arm with no histogram; its raw window.
            (product, ".unwrap_or(\"\")", vec!["read_name"]),
            (product, "member_labels(", vec!["level_side"]),
            (grouped, "member_labels(", vec!["member_json"]),
            (routed, "'Array({HIST_TUPLE})'", vec!["routed_statement"]),
            (routed, "unix_milli <=", vec![]),
            // What a routed reply says beside its rows, read in the read
            // phase or later.
            (
                product,
                "take_trace(",
                vec!["continue_reads", "take_fallbacks"],
            ),
            (product, "trace.built", vec!["take_trace"]),
            // The last step a request can answer: a kept node's point and a
            // routed reply's.
            (
                product,
                "lower_built(",
                vec!["continue_reads", "take_trace"],
            ),
            (product, "built.map_or(", vec!["lower_built"]),
            (product, "trace.served_from_level", vec!["take_trace"]),
            (
                routed,
                "{ROUTED_COLUMNS}",
                vec!["routed_statement", "routed_statement"],
            ),
            // The series cap a node's reply and a labelled read's are held to.
            (product, "within_cap(", vec!["within_cardinality"]),
            (
                product,
                "within_cardinality(got.labels.len() as u64, cap)",
                vec!["execute_fetch_plan"],
            ),
            (
                product,
                "within_cardinality(",
                vec!["execute_fetch_plan", "finish", "range_finish"],
            ),
            (
                routed,
                "{ROUTED_ORDER}",
                vec!["routed_statement", "routed_statement"],
            ),
            // A capped read's limit, a node's and its fallback's.
            (series, "saturating_add(1)", vec!["one_past"]),
            (
                series,
                "one_past(",
                vec![
                    "info_series_cardinality_probe",
                    "nameless_resolution_query",
                    "nameless_series_labels",
                    "split_lookup_query",
                ],
            ),
            (grouped, "saturating_add(1)", vec![]),
            (sample, "saturating_add(1)", vec![]),
            // The node's own statement, and the routed read's.
            (product, "scope.beside(", vec!["gated_read", "new"]),
            // One gated text, counted and written.
            (routed, concat!("RoutedFetch", "::Gated"), vec!["text"]),
            (routed, "routed_statement(", vec!["text", "routed_again"]),
            (routed, "sql_text)", vec!["write"]),
            (routed, "text_len)", vec!["choose"]),
            // One escaping rule, its text and its length, and one measure.
            (sent, concat!("'", "?'"), vec!["escaped_pieces"; 2]),
            (
                sent,
                "escaped_pieces(",
                vec!["escape_query_placeholders", "escaped_len"],
            ),
            (product, concat!("escaped_len", "("), vec!["text_len"]),
            (product, "text_len(", vec!["fits_text"]),
            (
                product,
                "self.fallback_plan(",
                vec!["continue_reads", "write_fallbacks"],
            ),
            // The name-less read's statement has one builder.
            (product, "nameless_series_labels(", vec!["index_read"]),
            // The 8 MiB refusal is made with the set, at staging.
            (product, "FittedSet::of(", vec!["of"]),
            (
                product,
                "FanOut::of(",
                vec!["read_selectors", "fan_out_plan"],
            ),
            (sample, "ensure_fingerprint_set_fits(", vec!["of"]),
            // A kept node's re-reads are made only in the raw round.
            (product, ".into_again(", vec!["continue_reads"]),
            // P3b: a table node reads the recorded form, twice nowhere.
            (product, "routed.first_form", vec!["table_pairs"]),
            (product, ".table_pairs(", vec!["table_form", "node_tables"]),
            (product, "Then::ROUTED", vec!["of"]),
            // A read's series order, list text and raw window, and which
            // form keeps its pairs.
            // A list's order, wherever it is named or stands beside a list.
            (
                product,
                "ascending(&mut",
                vec!["hist_scope", "rollup_series"],
            ),
            (product, "Named::by_list(", vec!["named_list"]),
            (
                product,
                "named_list",
                vec!["choose_routed", "hist_scope", "named_series"],
            ),
            (product, ".copied().unwrap_or(window)", vec!["raw_window"]),
            // Of a level read's node and its fallback, once; of a raw side
            // beside a level side, its own.
            (product, "scope.raw_window(", vec!["of", "staged"]),
            // One fan-out statement or two.
            (
                sample,
                "exec::fits_text(",
                vec!["listed_statements", "multi_statements"],
            ),
        ] {
            let got = homes(hay, needle);
            if got != want {
                failures.push(format!("`{needle}`: {got:?}, want {want:?}"));
            }
        }
        // The re-reads are made after the driver has found the query raw.
        let raw = product.find("\n        if raw {\n").expect("the raw round");
        if product.matches("\n        if raw {\n").count() != 1
            || product
                .match_indices(".into_again(")
                .any(|(at, _)| at < raw)
        {
            failures.push("a re-read is made before the raw round".to_string());
        }
        assert!(failures.is_empty(), "U9b2-1:\n{}", failures.join("\n"));
    }

    /// **U9b2-2** (issue #989 step 9b-2): a name-less selector's reply may
    /// hold as many series as the cap, and one more is refused by name.
    #[test]
    fn u9b2_2_a_reply_holds_as_many_series_as_the_cap() {
        let finish = |n| super::range_finish(Some(n), 3, Default::default());
        assert!(finish(3).is_ok(), "U9b2-2: at the cap");
        let refused = finish(4).expect_err("U9b2-2: over the cap").to_string();
        assert!(
            refused.contains("OverCardinality { matched: 4, cap: 3 }"),
            "U9b2-2: {refused}"
        );
    }

    /// **U9a-3** (sizes, this toolchain, the test profile): the staged push
    /// no larger than step 9b-6's (9b-4: 224 bytes, 8 of them the set its
    /// statement now holds), what it comes back as than step 9a's; and step
    /// 9b-7: a kept node's rows, held until they are evaluated, than theirs.
    #[test]
    fn u9a_3_a_staged_push_is_no_larger() {
        let (pending, sent, kept) = (
            std::mem::size_of::<super::StagedNode>(),
            std::mem::size_of::<super::Sent>(),
            std::mem::size_of::<super::NodeRows>(),
        );
        assert!(
            pending <= 216 && sent <= 368 && kept <= 288,
            "StagedNode {pending} (9b-4 224), Sent {sent} (9a 368), NodeRows {kept} (9a 368)"
        );
    }

    /// **U9b4-2** (issue #989 step 9b-4): the staged record borrows
    /// nothing, and one node's dispatch, which holds the record while it
    /// runs, is no larger than step 9b-3's 2,584 bytes (this toolchain, the
    /// test profile), so a request of any number of nodes holds no more.
    #[test]
    fn u9b4_2_a_staged_nodes_dispatch_is_no_larger() {
        use super::{MatchJoin, MetricsEngine, SampleBudget, StagedNode};
        fn owned<T: 'static>() {}
        fn sent<'a, 'c, F: Future + 'a>(
            _: fn(&'a MetricsEngine, StagedNode, Option<MatchJoin<'c>>, &'a SampleBudget) -> F,
        ) -> usize {
            std::mem::size_of::<F>()
        }
        owned::<StagedNode>();
        let got = sent(|e, n, j, b| e.run_push(n, j, b));
        assert!(got <= 2_552, "U9b4-2: {got} (9b-3 2,584)");
    }

    /// **U9b1-1** (issue #989 step 9b-1): `fit_node` is the one fit of a
    /// staged node. Every node stager that fits calls it once; no stager
    /// tests the text cap, the empty list or the lookup form itself; the
    /// fit tests each rendering once; each kind's decline record is data,
    /// the instant's stage written once.
    #[test]
    fn u9b1_1_one_fit() {
        let text = include_str!("exec.rs");
        let product = &text[..text.find("\nmod tests {").expect("the tests")];
        let occurrences = |hay: &str, needle: &str| hay.matches(needle).count();
        let fn_text = |head: &str| -> &str {
            let from = product.find(head).unwrap_or_else(|| panic!("{head}"));
            let rest = &product[from..];
            let end = if head.starts_with("    ") {
                "\n    }\n"
            } else {
                "\n}\n"
            };
            &rest[..rest.find(end).expect("its end")]
        };
        // Step 9b-3: one stager, its forms data.
        let forms = [
            "\nimpl StagedForm for ListedInstant<",
            "\nimpl StagedForm for LevelInstant<",
            "\nimpl StagedForm for MemInstant<",
            "\nimpl StagedForm for MemRange<",
            "\nimpl StagedForm for RawRange<",
            "\nimpl StagedForm for Sided<",
        ];
        assert_eq!(
            occurrences(product, ".fit_node("),
            1,
            "U9b1-1: one stager fits"
        );
        assert_eq!(occurrences(fn_text("    fn stage_form<"), ".fit_node("), 1);
        assert_eq!(occurrences(product, " StagedForm for "), forms.len());
        for head in forms {
            for own in [
                "fits_text(",
                "cannot_fit(",
                "Some(0)",
                "fingerprints.is_empty()",
                "e.push(",
                ".stages",
                "staged.push(",
            ] {
                assert_eq!(
                    occurrences(fn_text(head), own),
                    0,
                    "U9b1-1: {head} does `{own}` itself"
                );
            }
        }
        let fit = fn_text("    fn fit_node<");
        for (fact, times) in [
            ("fits_text(", 1),
            ("fits(&", 2),
            ("listed == Some(0)", 1),
            ("e.push(", 1),
            ("d.stage", 1),
            ("\"declined", 0),
            ("NODE_STAGE", 0),
            ("\"pushed_aggregate\"", 0),
            (r#""grouped_push""#, 0),
        ] {
            assert_eq!(
                occurrences(fit, fact),
                times,
                "U9b1-1: `{fact}` in fit_node"
            );
        }
        // Each kind's records are chosen once, by its stager.
        for (record, head, times) in [
            ("&INSTANT_TOO_LARGE", forms[0], 1),
            ("&NODE_TOO_LARGE", forms[1], 1),
            ("OnEmpty::over_level(", forms[1], 1),
            ("&NODE_TOO_LARGE", forms[5], 1),
            ("OnEmpty::over_level(", forms[5], 1),
            ("&NODE_SPLIT", forms[5], 1),
        ] {
            assert_eq!(
                occurrences(fn_text(head), record),
                times,
                "U9b1-1: {record} in {head}"
            );
        }
        for (record, want) in [
            ("&INSTANT_TOO_LARGE", 1),
            ("&NODE_NO_SERIES", 1),
            ("&NODE_SPLIT", 1),
            ("&NODE_TOO_LARGE", 2),
        ] {
            assert_eq!(
                occurrences(product, record),
                want,
                "U9b1-1: {record} chosen"
            );
        }
        // A raw range's lookup form is classified once, in its inputs.
        assert_eq!(
            occurrences(
                fn_text(forms[4]),
                "form != super::render::names::SideForm::Lookup"
            ),
            1,
            "U9b1-1: the lookup side"
        );
        // The instant's empty list is the fit's to decide: its steps render
        // the statement without testing the list.
        let steps = fn_text(forms[0]);
        assert_eq!(
            (
                occurrences(steps, "grouped_run_statement("),
                occurrences(steps, "grouped_statement(")
            ),
            (1, 0),
            "U9b1-1: the instant's steps"
        );
        for (fact, times) in [
            (r#""grouped_push""#, 1),
            (r#""declined: StatementTooLarge""#, 1),
            ("instant_push_declined", 0),
            ("first_forms: self.side.form != ", 1),
            (".render_as(&super::render::names::SideForm::Lookup)", 1),
        ] {
            assert_eq!(
                occurrences(product, fact),
                times,
                "U9b1-1: `{fact}` in exec.rs"
            );
        }
    }

    /// **U-P2-5**: `render_verdict` takes every side's form from
    /// `names::side_form` through `SideForm::new`, and builds no variant
    /// itself.
    #[test]
    fn u_p2_5_the_verdict_builds_no_side_form_itself() {
        let text = include_str!("exec.rs");
        let from = text
            .find("    fn render_verdict(")
            .expect("fn render_verdict");
        let body = &text[from..];
        let body = &body[..body.find("\n    }\n").expect("its end")];
        let built: Vec<&str> = regex::Regex::new(r"SideForm::(\w+)")
            .expect("a pattern")
            .captures_iter(body)
            .map(|c| c.get(1).expect("a name").as_str())
            .filter(|v| *v != "new")
            .collect();
        assert!(built.is_empty(), "U-P2-5: render_verdict builds {built:?}");
        assert_eq!(
            body.matches("SideForm::new(").count(),
            1,
            "U-P2-5: one construction"
        );
        assert_eq!(
            body.matches("side_form(").count(),
            1,
            "U-P2-5: one decision"
        );
    }

    #[test]
    fn u_p2_3_a_verdict_row_is_the_evaluators_error() {
        let on = |group: Group| MatchSpec {
            on: true,
            labels: vec!["job".to_string()],
            group,
        };
        assert_eq!(
            text(&on(Group::OneToOne), "n_total", row(1)),
            "found duplicate series for the match group {job=\"x\"} on the right hand-side of the operation: [{__name__=\"n_total\", i=\"e\", job=\"x\"}, {__name__=\"n_total\", i=\"d\", job=\"x\"}];many-to-many matching not allowed: matching labels must be unique on one side"
        );
        assert_eq!(
            text(&on(Group::Right(Vec::new())), "m_total", row(1)),
            "found duplicate series for the match group {job=\"x\"} on the left hand-side of the operation: [{__name__=\"m_total\", i=\"e\", job=\"x\"}, {__name__=\"m_total\", i=\"d\", job=\"x\"}];many-to-many matching not allowed: matching labels must be unique on one side"
        );
        assert_eq!(
            text(&on(Group::OneToOne), "n_total", row(0)),
            "multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)"
        );
        // A match group that holds the name (`on (__name__, job)`): the
        // name comes from the row's signature.
        let named = MatchVerdictRow {
            sig: kv(&[("__name__", "n_total"), ("job", "x")]),
            ..row(1)
        };
        let on_name = MatchSpec {
            on: true,
            labels: vec!["__name__".to_string(), "job".to_string()],
            group: Group::OneToOne,
        };
        assert_eq!(
            text(&on_name, "n_total", named),
            "found duplicate series for the match group {__name__=\"n_total\", job=\"x\"} on the right hand-side of the operation: [{__name__=\"n_total\", i=\"e\", job=\"x\"}, {__name__=\"n_total\", i=\"d\", job=\"x\"}];many-to-many matching not allowed: matching labels must be unique on one side"
        );
        for group in [Group::Left(Vec::new()), Group::Right(vec!["i".to_string()])] {
            assert_eq!(
                text(&on(group), "n_total", row(0)),
                "multiple matches for labels: grouping labels must ensure unique matches"
            );
        }
    }
}

/// Issue #989 step 6.3a: a statement sent through its own meter.
#[cfg(test)]
pub(crate) mod statement_tests {
    use super::super::render::names::{Form, LabelSource};
    use super::super::render::{Forms, Statement};
    use super::*;
    use crate::metrics::stub_server::{Mode, Reply, StubServer};

    /// **T-P9-11** (issue #989 step P9): a recorded naming as a raw push
    /// takes it: a list with its count and part W's fact, an empty one
    /// counted 0; a lookup by its text, with neither; each over the raw
    /// window.
    #[test]
    fn t_p9_11_a_record_gives_a_raw_push_its_naming() {
        let taken = |naming: Naming, whole: bool| {
            KeptRead {
                naming,
                raw_window: (90, 190),
                whole,
            }
            .into_naming()
        };
        let list = |n: u128| {
            let pairs = (1..=n).map(|i| (Fingerprint::from_raw(i), LabelSet::default()));
            Naming::Listed(pairs.collect())
        };
        for (ids_listed, whole) in [(2, true), (1, false), (0, true)] {
            let (naming, got, window) = taken(list(ids_listed), whole);
            let listed = naming.listed_len();
            assert!(matches!(&naming, Naming::Listed(p) if p.len() == ids_listed as usize));
            assert_eq!(
                (listed, got, window),
                (Some(ids_listed as usize), whole, (90, 190)),
                "T-P9-11: a list of {ids_listed}"
            );
        }
        let (naming, whole, window) = taken(Naming::Lookup("SELECT 1".to_string()), true);
        let listed = naming.listed_len();
        assert!(matches!(&naming, Naming::Lookup(ids) if ids == "SELECT 1"));
        assert_eq!((listed, whole, window), (None, true, (90, 190)));
    }

    /// **T9b3-5** (issue #989 step 9b-3): a kept level node whose raw push
    /// is declined at staging gives its sides' reads back, each explained
    /// once, and stages nothing: a listed instant, whose read writes its own
    /// stage, and a join, whose sides' are written by the restage; both
    /// tenants. It is prepared and staged over the plan it is given, not
    /// the compiled query's (which here has one selector), and each side
    /// takes its own selector's record, in whichever order they came. No
    /// request declines the first: its raw statement is shorter than the
    /// level statement that was sent.
    #[tokio::test]
    async fn t9b3_5_a_declined_raw_push_explains_each_read_once() {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::compiled::tests::compiled_for;
        let server = StubServer::start(Mode::Code(60));
        let end = 1_764_999_360_000;
        let params = MetricQueryParams {
            start_ms: end - 4 * 3_600_000,
            end_ms: end,
            step_ms: 720_000,
            peer_view: None,
        };
        let engine = MetricsEngine::new(
            stub_client(&[&server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[&server]).await,
                cache_config(),
            )),
            crate::metrics::read_cache_stub_tests::metrics_config(),
        )
        .with_statement_cap(1);
        for org in [None, Some("t2")] {
            let tenant =
                Tenant::from_header(org.map(http::HeaderValue::from_static).as_ref(), false)
                    .expect("a tenant");
            for (query, want) in [
                ("max by (job) (m)", &["grouped_push", "sample_fetch"][..]),
                (
                    "sum(rate(m[12m]) / on(job) rate(n[12m]))",
                    &["pushed_aggregate", "sample_fetch", "sample_fetch"],
                ),
                // Mixed: `n`, read raw beside `m`'s level, is recorded by its
                // lookup.
                (
                    "sum(rate(m[12m]) / on(job) irate(n[12m]))",
                    &["pushed_aggregate", "sample_fetch", "sample_fetch"],
                ),
            ] {
                const LOOKUP: &str = "SELECT fingerprint FROM recorded_n";
                let looked_up = |id: SelectorId| id == 1 && query.contains("irate(");
                let expr = pulsus_promql::parse(query).expect("parses");
                let cq = compiled_for(&params, &tenant);
                let raw_plan =
                    pulsus_promql::plan(&expr, params.plan_params(false, 300_000)).expect("plans");
                assert!(cq.raw_plan.selectors.len() < 2 && cq.raw_plan != raw_plan);
                let nodes = super::super::grouped::pushed_nodes(&raw_plan, &raw_plan.params, true);
                let [node] = nodes.as_slice() else {
                    panic!("{query}: one node");
                };
                let ids: Vec<SelectorId> = node.selector_ids().collect();
                let record = |id: &SelectorId| {
                    let labels = LabelSet::from_normalized([("job".to_string(), "x".to_string())]);
                    let fp = Fingerprint::from_raw(9_060_001 + *id as u128);
                    let naming = if looked_up(*id) {
                        Naming::Lookup(LOOKUP.to_string())
                    } else {
                        Naming::Listed(vec![(fp, labels.0)])
                    };
                    let read = KeptRead {
                        naming,
                        raw_window: (90, 190),
                        whole: true,
                    };
                    (*id, read)
                };
                let reversed = ids.iter().rev().map(record).collect();
                for records in [ids.iter().map(record).collect(), reversed] {
                    let (mut explain, mut pending) = (PlanExplain::new("metrics"), Vec::new());
                    let mut back = Vec::new();
                    engine
                        .stage_raw_again(
                            &cq,
                            &raw_plan,
                            node,
                            records,
                            Some(&mut explain),
                            &mut pending,
                            &mut |id, _| back.push(id),
                        )
                        .expect("staged");
                    assert_eq!((back, pending.len()), (ids.clone(), 0), "{query} {org:?}");
                    let stages: Vec<&str> = explain.stages.iter().map(|s| s.name).collect();
                    assert_eq!(stages, want, "{query} {org:?}: {:?}", explain.stages);
                    assert!(
                        explain.stages[0]
                            .sql
                            .starts_with("declined: StatementTooLarge")
                    );
                    for (stage, id) in explain.stages[1..].iter().zip(&ids) {
                        assert_eq!(stage.note, None, "{query} {org:?}");
                        for part in [
                            format!("org_id = '{}'", org.unwrap_or("")),
                            "unix_milli > 90 AND unix_milli <= 190".to_string(),
                            if looked_up(*id) {
                                LOOKUP.to_string()
                            } else {
                                format!("'{}'", 9_060_001 + id)
                            },
                        ] {
                            assert!(
                                stage.sql.contains(&part),
                                "{query} {org:?}: {part}: {}",
                                stage.sql
                            );
                        }
                    }
                }
            }
        }
    }

    /// **U9b2-3** (issue #989 step 9b-2): a routed reply's built point is
    /// taken in step time, the least of them kept, whichever round read it:
    /// an offset moves it, and a selector pinned by `@` gives none.
    #[test]
    fn u9b2_3_a_routed_replys_built_point_is_the_least_in_step_time() {
        let params = pulsus_promql::PlanParams {
            start_ms: 0,
            end_ms: 3_600_000,
            step_ms: 60_000,
            lookback_ms: pulsus_promql::DEFAULT_LOOKBACK_MS,
            experimental_functions: false,
        };
        let mut built = None;
        for (query, read, want) in [
            ("a @ 100", 1, None),
            ("b offset 5m", 100_000, Some(400_000)),
            ("c", 300_000, Some(300_000)),
            ("d", 500_000, Some(300_000)),
        ] {
            let expr = pulsus_promql::parse(query).expect("a query");
            let plan = pulsus_promql::plan(&expr, params).expect("a plan");
            let trace = super::RollupTrace {
                stages: Vec::new(),
                served_from_level: true,
                again: None,
                built: Some(read),
            };
            super::take_trace(
                &plan.selectors[0],
                trace,
                None,
                &mut Vec::new(),
                &mut built,
                None,
            );
            assert_eq!(built, want, "U9b2-3: after `{query}`");
        }
    }

    /// **T9b2-6** (issue #989 step 9b-2): a routed read never sent, whose
    /// side is read again alone (the node has no raw push): (a) by its list,
    /// the list's text ascending, its labels by series; (b) by its lookup, no
    /// labels; each over the raw window; and (c) a raw side's record is as it
    /// was.
    #[test]
    fn t9b2_6_a_side_read_again_alone_keeps_its_recorded_naming() {
        let labels = |i: &str| LabelSet::from_normalized([("i".to_string(), i.to_string())]).0;
        let record = |naming: Naming| {
            let read = RoutedRead {
                place: RoutedPlace {
                    route: super::super::rollup::Route {
                        level: 0,
                        res_ms: 720_000,
                        table: "metric_samples_720s".to_string(),
                        use_: pulsus_promql::RollupUse::Counter,
                    },
                    window: (100, 200),
                    raw_window: (90, 190),
                    shards: 1,
                    whole: true,
                },
                naming,
                others: true,
                first_form: true,
            };
            read.kept()
        };
        let (one, two) = (Fingerprint::from_raw(101), Fingerprint::from_raw(205));
        let got: Vec<(SelectorId, Again)> = [
            (
                3,
                record(Naming::Listed(vec![(one, labels("a")), (two, labels("b"))])),
            ),
            (1, record(Naming::Lookup("SELECT 1".to_string()))),
            // A raw join side's, as its form records it.
            (
                2,
                KeptRead {
                    naming: Naming::Lookup("SELECT 2".to_string()),
                    raw_window: (70, 80),
                    whole: false,
                },
            ),
        ]
        .into_iter()
        .map(|(selector, read)| (selector, read.into_again()))
        .collect();
        let [(3, listed), (1, lookup), (2, raw)] = got.as_slice() else {
            panic!("T9b2-6: {} records", got.len());
        };
        assert!(
            matches!(&listed.named, super::super::render::names::Named::Inline { list } if list == "'101', '205'")
        );
        assert_eq!(listed.labels.len(), 2);
        assert_eq!(listed.labels.get(&one), Some(&labels("a")));
        assert_eq!(listed.labels.get(&two), Some(&labels("b")));
        assert!(
            matches!(&lookup.named, super::super::render::names::Named::Lookup { ids } if ids == "SELECT 1")
        );
        assert!(lookup.labels.is_empty());
        for again in [listed, lookup] {
            assert_eq!(again.raw_window, (90, 190));
        }
        assert!(
            matches!(&raw.named, super::super::render::names::Named::Lookup { ids } if ids == "SELECT 2")
        );
        assert_eq!(raw.raw_window, (70, 80));
    }

    fn paired_header() -> Vec<(&'static str, &'static str)> {
        let hist_type: &'static str = Box::leak(
            format!("Array({})", super::super::render::routed::HIST_TUPLE).into_boxed_str(),
        );
        vec![
            ("arm", "UInt8"),
            ("fingerprint", "UInt128"),
            ("t", "Int64"),
            ("v", "Float64"),
            ("h", hist_type),
        ]
    }

    /// `row_count` float rows of one series.
    fn paired_rows(row_count: usize) -> Reply {
        let mut out = Vec::new();
        for row_index in 0..row_count {
            out.push(3);
            out.extend_from_slice(&9_000_001u128.to_le_bytes());
            out.extend_from_slice(&(row_index as i64).to_le_bytes());
            out.extend_from_slice(&1.0f64.to_le_bytes());
            out.push(0);
        }
        Reply::Rows(paired_header(), out)
    }

    async fn engine(server: &StubServer) -> MetricsEngine {
        use super::super::pass_failure_tests::{cache_config, stub_client};
        MetricsEngine::new(
            stub_client(&[server]).await,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client(&[server]).await,
                cache_config(),
            )),
            crate::metrics::read_cache_stub_tests::metrics_config(),
        )
    }

    fn charged(sql: &str, rule: ChargeRule) -> Statement {
        Statement::for_test(
            sql,
            ReadShape::Samples,
            Some(rule),
            Forms::One(Form::Inline),
            LabelSource::List,
        )
    }

    /// **T63a-3**: a lookup has no meter; a charged statement is not sent
    /// as a lookup; a meter's statement is sent once.
    #[tokio::test]
    async fn t63a_3_a_meter_sends_its_statement_once() {
        use super::render::check::{Breach, Rule};
        let server = StubServer::start(Mode::Route {
            prefix: "",
            reply: paired_rows(1),
            otherwise: paired_rows(1),
        });
        let engine = engine(&server).await;
        let budget = SampleBudget::new(100);
        let lookup = Statement::for_test(
            "SELECT 1",
            ReadShape::Series,
            None,
            Forms::One(Form::Lookup),
            LabelSource::Rows,
        );
        let mut failures = Vec::new();
        let from = server.answered();
        // Review r1 finding 1: each breach is an internal error; step
        // 6.4a: a `Contract` breach of the send rule.
        let of = Meter::of(lookup, &budget, &engine.limits()).map(|_| ());
        if !matches!(
            of,
            Err(ReadError::Contract(Breach {
                rule: Rule::Send,
                ..
            }))
        ) {
            failures.push(format!("a lookup's meter: {of:?}"));
        }
        let stmt = charged("SELECT 2", ChargeRule::Every);
        let looked = engine
            .fetch_lookup::<PairedSampleRow>(&stmt)
            .await
            .map(|_| ());
        if !matches!(
            looked,
            Err(ReadError::Contract(Breach {
                rule: Rule::Send,
                ..
            }))
        ) {
            failures.push(format!("a charged statement sent as a lookup: {looked:?}"));
        }
        if server.answered() != from {
            failures.push(format!(
                "{} sent before the meter",
                server.answered() - from
            ));
        }
        // A statement sent with another rule's meter: refused, nothing sent.
        let merged = charged("SELECT 3", ChargeRule::PerCopy);
        let (merged, mut meter) = Meter::of(merged, &budget, &engine.limits()).expect("a meter");
        let listed_s = charged("SELECT 4", ChargeRule::Every);
        let other = engine
            .fetch_charged::<PairedSampleRow>(listed_s, &mut meter)
            .await;
        if !matches!(
            other,
            Err(ReadError::Contract(Breach {
                rule: Rule::Send,
                ..
            }))
        ) || server.answered() != from
        {
            failures.push(format!(
                "another rule's meter: {other:?}, {} sent",
                server.answered() - from
            ));
        }
        let own = engine
            .fetch_charged::<PairedSampleRow>(merged, &mut meter)
            .await;
        if server.answered() != from + 1 {
            failures.push(format!(
                "its own meter: {own:?}, {} sent",
                server.answered() - from
            ));
        }
        assert!(failures.is_empty(), "T63a-3:\n{}", failures.join("\n"));
    }

    /// **T64-4** (issue #989 step 6.4a): each send entry refuses a statement
    /// not checked when built, and sends nothing.
    #[tokio::test]
    async fn t64_4_an_entry_refuses_an_unchecked_statement() {
        use super::render::check::UNCHECKED;
        let server = StubServer::start(Mode::Route {
            prefix: "",
            reply: paired_rows(1),
            otherwise: paired_rows(1),
        });
        let from = server.answered();
        let engine = engine(&server).await;
        let budget = SampleBudget::new(100);
        let unchecked = |sql: &str, rule: Option<ChargeRule>| {
            Statement::unchecked_for_test(
                sql,
                ReadShape::Samples,
                rule,
                Forms::One(Form::Inline),
                LabelSource::List,
            )
        };
        let mut failures = Vec::new();
        let refused = |got: &Result<(), ReadError>| matches!(got, Err(ReadError::Contract(b)) if *b == UNCHECKED);
        let (stmt, mut meter) = Meter::of(
            unchecked("SELECT 1", Some(ChargeRule::Every)),
            &budget,
            &engine.limits(),
        )
        .expect("a meter");
        let got = engine
            .fetch_charged::<PairedSampleRow>(stmt, &mut meter)
            .await
            .map(|_| ());
        if !refused(&got) {
            failures.push(format!("fetch_charged: {got:?}"));
        }
        let (stmt, mut meter) = Meter::of(
            unchecked("SELECT 2", Some(ChargeRule::Every)),
            &budget,
            &engine.limits(),
        )
        .expect("a meter");
        let got = engine
            .fetch_each_charged::<PairedSampleRow, _>(
                stmt,
                &mut meter,
                clickhouse::query::NoTables,
                |_, _| Ok(()),
            )
            .await;
        if !refused(&got) {
            failures.push(format!("fetch_each_charged: {got:?}"));
        }
        let lookup = Statement::unchecked_for_test(
            "SELECT 3",
            ReadShape::Series,
            None,
            Forms::One(Form::Lookup),
            LabelSource::Rows,
        );
        let got = engine
            .fetch_lookup::<PairedSampleRow>(&lookup)
            .await
            .map(|_| ());
        if !refused(&got) {
            failures.push(format!("fetch_lookup: {got:?}"));
        }
        if server.answered() != from {
            failures.push(format!("{} sent", server.answered() - from));
        }
        assert!(failures.is_empty(), "T64-4:\n{}", failures.join("\n"));
    }

    /// **T63a-7**: a charged statement's text is freed when its stream
    /// opens, before its rows drain, as the base freed its `String`; the
    /// lookup's sent copy likewise.
    #[tokio::test]
    async fn t63a_7_a_sent_text_is_freed_before_its_rows_drain() {
        use crate::metrics::promql_recent::tests::alloc_meter;
        const TEXT_BYTES: usize = 1 << 20;
        const ROWS: usize = 4_000;
        let stub = || {
            StubServer::start(Mode::Route {
                prefix: "",
                reply: paired_rows(ROWS),
                otherwise: paired_rows(ROWS),
            })
        };
        let server = stub();
        let held_engine = engine(&server).await;
        let budget = SampleBudget::new(1_000_000);
        let text = || format!("SELECT 1 /* {} */", "x".repeat(TEXT_BYTES));
        let mut failures = Vec::new();
        // (a) each row as it arrives: the bytes held at each row.
        alloc_meter::watch();
        let (stmt, mut meter) = held_engine
            .charged(charged(&text(), ChargeRule::Every), &budget)
            .expect("parts");
        let mut held = 0i64;
        let got = held_engine
            .fetch_each_charged::<PairedSampleRow, _>(
                stmt,
                &mut meter,
                clickhouse::query::NoTables,
                |_, _| {
                    held = held.max(alloc_meter::live());
                    Ok(())
                },
            )
            .await;
        alloc_meter::stop();
        eprintln!("T63a-7 (a) held at the rows {held}, {got:?}");
        if got.is_err() || held >= TEXT_BYTES as i64 {
            failures.push(format!(
                "(a) {held} bytes held at the rows, text {TEXT_BYTES}: {got:?}"
            ));
        }
        // (b) the rows collected, 40,000 of them: with the text built
        // before the watch, the peak is the rows', the text gone by then.
        let many = || {
            StubServer::start(Mode::Route {
                prefix: "",
                reply: paired_rows(10 * ROWS),
                otherwise: paired_rows(10 * ROWS),
            })
        };
        let budget = &budget;
        let peak_with = |len: usize| {
            let many_server = many();
            async move {
                let many_engine = engine(&many_server).await;
                let parts = many_engine
                    .charged(
                        charged(
                            &format!("SELECT 1 /* {} */", "x".repeat(len)),
                            ChargeRule::Every,
                        ),
                        budget,
                    )
                    .expect("parts");
                let (stmt, mut meter) = parts;
                alloc_meter::watch();
                let got = many_engine
                    .fetch_charged::<PairedSampleRow>(stmt, &mut meter)
                    .await;
                assert!(got.is_ok(), "{got:?}");
                drop(got);
                alloc_meter::stop()
            }
        };
        let rows_only = peak_with(1).await;
        let with_text = peak_with(TEXT_BYTES / 4).await;
        eprintln!(
            "T63a-7 (b) peak {with_text}, rows alone {rows_only}, text {}",
            TEXT_BYTES / 4
        );
        if with_text > rows_only - (TEXT_BYTES / 8) as i64 {
            failures.push(format!(
                "(b) peak {with_text}: the text {} and the rows {rows_only} at once",
                TEXT_BYTES / 4
            ));
        }
        // (c) a lookup: its sent copy freed when its stream opens; the
        // queued statement, built before the watch, is the caller's.
        let lookup_peak = |len: usize| {
            let many_server = many();
            async move {
                let many_engine = engine(&many_server).await;
                let stmt = Statement::for_test(
                    &format!("SELECT 1 /* {} */", "x".repeat(len)),
                    ReadShape::Series,
                    None,
                    Forms::One(Form::Lookup),
                    LabelSource::Rows,
                );
                alloc_meter::watch();
                let got = many_engine.fetch_lookup::<PairedSampleRow>(&stmt).await;
                assert!(got.is_ok(), "{got:?}");
                drop(got);
                alloc_meter::stop()
            }
        };
        let rows_only = lookup_peak(1).await;
        let with_text = lookup_peak(TEXT_BYTES / 4).await;
        eprintln!(
            "T63a-7 (c) peak {with_text}, rows alone {rows_only}, text {}",
            TEXT_BYTES / 4
        );
        if with_text >= rows_only + (TEXT_BYTES / 8) as i64 {
            failures.push(format!(
                "(c) peak {with_text}: the copy {} and the rows {rows_only} at once",
                TEXT_BYTES / 4
            ));
        }
        assert!(failures.is_empty(), "T63a-7:\n{}", failures.join("\n"));
    }

    /// **T63a-4**: a statement is the size of a `String`, and no carrier is
    /// larger than on 6.2b's head (1861af08).
    #[test]
    fn t63a_4_no_carrier_grows() {
        use std::mem::size_of;
        assert_eq!(size_of::<Statement>(), size_of::<String>(), "Statement");
        for (name, got, base) in [
            ("SelectorFetchPlan", size_of::<SelectorFetchPlan>(), 120),
            ("StagedNode", size_of::<StagedNode>(), 240),
            ("RollupFetch", size_of::<RollupFetch>(), 168),
            // Issue #989 step P9: + part W's fact (8 bytes with padding).
            ("Again", size_of::<Again>(), 104),
        ] {
            assert!(got <= base, "{name}: {got} bytes, 6.2b's {base}");
        }
    }

    /// **T63a-4** (futures): the charged entries' futures are no larger than
    /// 6.2b's (e64aa37d, this toolchain, the test profile): a statement
    /// borrowed inside one is kept in it to the end of its scope.
    #[tokio::test]
    async fn t63a_4_the_entries_futures_do_not_grow() {
        use std::mem::size_of_val;
        let server = StubServer::start(Mode::Code(60));
        let engine = engine(&server).await;
        let budget = SampleBudget::new(10);
        let (stmt, mut meter) = engine
            .charged(charged("S", ChargeRule::Every), &budget)
            .expect("parts");
        let collected = engine.fetch_charged::<PairedSampleRow>(stmt, &mut meter);
        let charged_n = size_of_val(&collected);
        drop(collected);
        let (stmt, mut meter) = engine
            .charged(charged("S", ChargeRule::Every), &budget)
            .expect("parts");
        let each_future = engine.fetch_each_charged::<PairedSampleRow, _>(
            stmt,
            &mut meter,
            clickhouse::query::NoTables,
            |_, _| Ok(()),
        );
        let each_n = size_of_val(&each_future);
        drop(each_future);
        let stmt = Statement::for_test(
            "S",
            ReadShape::Series,
            None,
            Forms::One(Form::Lookup),
            LabelSource::Rows,
        );
        let lookup_future = engine.fetch_lookup::<super::super::rows::SeriesRow>(&stmt);
        let lookup_n = size_of_val(&lookup_future);
        drop(lookup_future);
        eprintln!("T63a-4 futures: charged {charged_n}, each {each_n}, lookup {lookup_n}");
        assert!(
            charged_n <= 1_528 && each_n <= 1_416 && lookup_n <= 1_440,
            "charged {charged_n} (base 1,528), each {each_n} (base 1,416), lookup {lookup_n} (base 1,440)"
        );
    }

    /// **T-P4a2-14** (futures): the follow-up phase adds nothing to the
    /// futures of a request that sends none: `read_selectors` and
    /// `query_inner_facts` are no larger than the base's (2788450c, this
    /// toolchain, the test profile: 3,136 and 5,184 B). Issue #989 step P2:
    /// its two rounds add 96 B to each (3,232 and 5,280 B). Step 9a: the
    /// continuations' own future, 2,784 and 5,024 B. Step 9b-3: one stager,
    /// 2,736 and 5,024 B. Step 9b-5: the staged nodes on the compiled query,
    /// 2,736 and 5,008 B.
    #[allow(unreachable_code, unused_variables, clippy::diverging_sub_expression)]
    #[tokio::test]
    async fn t_p4a2_14_the_follow_up_phase_keeps_the_futures() {
        fn size<F: FnOnce() -> Fut, Fut>(_: &F) -> usize {
            std::mem::size_of::<Fut>()
        }
        let server = StubServer::start(Mode::Code(60));
        let engine = engine(&server).await;
        let budget = SampleBudget::new(10);
        let rs = || engine.read_selectors(todo!(), &budget, None);
        let qf = || engine.query_inner_facts(todo!(), None, None);
        let (rs, qf) = (size(&rs), size(&qf));
        assert!(
            rs <= 2_736 && qf <= 5_008,
            "read_selectors {rs} (9b-3 2,736), query_inner_facts {qf} (9b-5 5,008)"
        );
    }

    /// **T63a-6**: the merged read charges each delivered copy and the
    /// listed read each row, each by its own rule: over four rows each
    /// delivered twice, the merged read is refused one copy past eight and
    /// the listed read one row past four.
    #[tokio::test]
    async fn t63a_6_each_read_is_charged_by_its_own_rule() {
        let server = StubServer::start(Mode::Route {
            prefix: "",
            reply: paired_rows(4),
            otherwise: paired_rows(4),
        });
        let engine = engine(&server).await;
        async fn merged(engine: &MetricsEngine, budget: &SampleBudget) -> Result<(), ReadError> {
            let stmt = charged("SELECT merged", ChargeRule::PerCopy);
            let (stmt, mut meter) = engine.charged(stmt, budget)?;
            let copies = meter.copy_charger()?;
            engine
                .fetch_each_charged::<PairedSampleRow, _>(
                    stmt,
                    &mut meter,
                    clickhouse::query::NoTables,
                    |_, _| {
                        copies.charge()?;
                        copies.charge()
                    },
                )
                .await
        }
        async fn listed(engine: &MetricsEngine, budget: &SampleBudget) -> Result<(), ReadError> {
            let stmt = charged("SELECT listed", ChargeRule::Every);
            let (stmt, mut meter) = engine.charged(stmt, budget)?;
            engine
                .fetch_charged::<PairedSampleRow>(stmt, &mut meter)
                .await
                .map(|_| ())
        }
        let mut failures = Vec::new();
        for (name, cap, ok) in [("merged", 8, true), ("merged", 7, false)] {
            let budget = SampleBudget::new(cap);
            let got = merged(&engine, &budget).await;
            if got.is_ok() != ok {
                failures.push(format!("{name} at {cap}: {got:?}"));
            }
        }
        for (name, cap, ok) in [("listed", 4, true), ("listed", 3, false)] {
            let budget = SampleBudget::new(cap);
            let got = listed(&engine, &budget).await;
            if got.is_ok() != ok {
                failures.push(format!("{name} at {cap}: {got:?}"));
            }
        }
        assert!(failures.is_empty(), "T63a-6:\n{}", failures.join("\n"));
    }

    /// The rows of an ID table: `(fp, rank, labels)`, read back from its
    /// `RowBinary` (16 bytes, 8 bytes, a leb128 length and the bytes).
    fn id_rows(data: &[u8]) -> Vec<(u128, u64, String)> {
        let mut out = Vec::new();
        let mut at = 0;
        while at < data.len() {
            let fp = u128::from_le_bytes(data[at..at + 16].try_into().expect("16 bytes"));
            let rank = u64::from_le_bytes(data[at + 16..at + 24].try_into().expect("8 bytes"));
            at += 24;
            let (mut len, mut shift) = (0usize, 0);
            loop {
                let byte = data[at];
                at += 1;
                len |= ((byte & 0x7f) as usize) << shift;
                shift += 7;
                if byte & 0x80 == 0 {
                    break;
                }
            }
            out.push((
                fp,
                rank,
                String::from_utf8(data[at..at + len].to_vec()).expect("utf-8"),
            ));
            at += len;
        }
        out
    }

    /// A routed fallback holding `pairs`.
    fn fallback_of(pairs: Vec<(Fingerprint, LabelSet)>) -> Fallback {
        Fallback::Routed(Box::new(RoutedRead {
            place: RoutedPlace {
                route: super::super::rollup::Route {
                    level: 0,
                    res_ms: 720_000,
                    table: "metric_samples_720s".to_string(),
                    use_: pulsus_promql::RollupUse::Last,
                },
                window: (0, 300_000),
                raw_window: (0, 300_000),
                shards: 1,
                whole: false,
            },
            naming: Naming::Listed(pairs),
            others: false,
            first_form: true,
        }))
    }

    /// **U9b7-3** (issue #989 step 9b-7): a kept node's records hold its raw
    /// sides' and its level sides', in that order, and take room for no more:
    /// one record would otherwise take four places, in every level instant
    /// kept.
    #[test]
    fn u9b7_3_a_kept_nodes_records_take_only_their_own_room() {
        let raw = || KeptRead {
            naming: Naming::Lookup("SELECT 2".to_string()),
            raw_window: (70, 80),
            whole: false,
        };
        for (again, want) in [(vec![], vec![4]), (vec![(9, raw())], vec![9, 4])] {
            let sides = [(4, fallback_of(Vec::new()))];
            let level = AtLevel::default();
            let Fired::Kept { again, .. } =
                Fired::of(Then::ROUTED, false, None, sides, again, level)
            else {
                panic!("nothing was counted");
            };
            let again = again.expect("a re-read is allowed");
            let selectors: Vec<SelectorId> = again.iter().map(|(selector, _)| *selector).collect();
            assert_eq!(selectors, want, "U9b7-3: the records");
            assert_eq!(again.capacity(), want.len(), "U9b7-3: their room");
        }
    }

    /// **T-P3b-10** (plan-P3b §2.4): a table node's rows: ascending
    /// fingerprints, ranks from 1, and each member's labels by the one
    /// projection rule (every label but `__name__` for `Listed`, the `by`
    /// labels for `ListedOnce` grouped `by`, none ungrouped), JSON as
    /// `members_known_for` writes it; a side listing no series is a table
    /// of no rows.
    #[test]
    fn t_p3b_10_a_table_holds_its_sides_members() {
        use super::super::grouped::{Grid, PushedRangeFn, RangeAggOp, RangePush};
        let labels = |i: &str| {
            LabelSet::from_verbatim([
                ("__name__".to_string(), "m_total".to_string()),
                ("i".to_string(), i.to_string()),
                ("job".to_string(), "x".to_string()),
            ])
        };
        let pairs: Vec<(Fingerprint, LabelSet)> = [(11u128, "a"), (205, "b\"q"), (9_000_000, "c")]
            .into_iter()
            .map(|(fp, i)| (Fingerprint::from_raw(fp), labels(i)))
            .collect();
        let push = |grouping: Option<pulsus_promql::Grouping>| RangePush {
            op: RangeAggOp::Sum,
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: Some("m_total".to_string()),
            grouping,
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 61,
                lookback_ms: 300_000,
            },
            range_ms: 300_000,
        };
        let by = Some(pulsus_promql::Grouping {
            without: false,
            labels: vec!["i".to_string()],
        });
        let all = [
            r#"{"i":"a","job":"x"}"#,
            r#"{"i":"b\"q","job":"x"}"#,
            r#"{"i":"c","job":"x"}"#,
        ];
        let by_i = [r#"{"i":"a"}"#, r#"{"i":"b\"q"}"#, r#"{"i":"c"}"#];
        let none = ["", "", ""];
        let mut failures = Vec::new();
        for (what, once, grouping, want) in [
            ("Listed, by", false, by.clone(), all),
            ("ListedOnce, by", true, by.clone(), by_i),
            ("ListedOnce, ungrouped", true, None, none),
        ] {
            let form = Form::Table { once };
            let stmt = Statement::for_test(
                "SELECT 1",
                ReadShape::Samples,
                Some(ChargeRule::Every),
                Forms::Two(form, form),
                LabelSource::Groups,
            );
            let fallbacks = vec![
                (0, fallback_of(pairs.clone())),
                (1, fallback_of(Vec::new())),
            ];
            let tables = node_tables(&stmt, &push(grouping), &fallbacks);
            let names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
            if names != ["ids_lhs", "ids_rhs"] {
                failures.push(format!("{what}: tables {names:?}"));
                continue;
            }
            let got = id_rows(&tables[0].data);
            let expected: Vec<(u128, u64, String)> = [11u128, 205, 9_000_000]
                .into_iter()
                .zip(want)
                .enumerate()
                .map(|(k, (fp, l))| (fp, k as u64 + 1, l.to_string()))
                .collect();
            if got != expected {
                failures.push(format!("{what}: rows {got:?}, want {expected:?}"));
            }
            if !tables[1].data.is_empty() {
                failures.push(format!(
                    "{what}: the empty side holds {:?}",
                    id_rows(&tables[1].data)
                ));
            }
            let structure = (tables[0].structure, tables[0].format);
            if structure != (pulsus_clickhouse::id_table::STRUCTURE, "RowBinary") {
                failures.push(format!("{what}: {structure:?}"));
            }
        }
        // A statement with no table side has no table.
        let plain = charged("SELECT 1", ChargeRule::Every);
        if !node_tables(&plain, &push(None), &[(0, fallback_of(pairs.clone()))]).is_empty() {
            failures.push("a statement with no table side has a table".to_string());
        }
        assert!(failures.is_empty(), "T-P3b-10:\n{}", failures.join("\n"));
    }

    /// P3b's unit fixture (T-P3b-6, T-P3b-11): 12j,
    /// `sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))`
    /// over 48 h at 12 m, each side seven listed series, on an explain-only
    /// engine with the 60 s and 720 s levels, under `cap` when given.
    pub(crate) async fn p3b_join_explain_only(cap: Option<u64>) -> ExplainOnly {
        p4c_explain_only(
            r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#,
            None,
            cap,
        )
        .await
    }

    /// The 12j fixture's cache and levels, `query` over 48 h at 12 m (or the
    /// one point at its end when `instant`), under `cap` when given.
    pub(crate) async fn p4c_explain_only(
        query: &str,
        instant: Option<bool>,
        cap: Option<u64>,
    ) -> ExplainOnly {
        use std::sync::Arc;

        use crate::metrics::labels::LabelCache;
        use crate::metrics::pass_failure_tests::{cache_config, stub_client};
        use crate::metrics::promql_label_index::LabelIndex;
        use crate::metrics::read_cache_stub_tests::metrics_config;
        use crate::metrics::rollup::{Level, LevelSlot, Levels};
        const MIN: i64 = 60_000;
        const HOUR: i64 = 3_600_000;
        const NOW_MS: i64 = 1_764_999_360_000;
        let tenant = Tenant::from_header(None, false).expect("the empty tenant");
        let cache_server = StubServer::start(Mode::Code(60));
        let cache = Arc::new(LabelCache::new(
            stub_client(&[&cache_server]).await,
            cache_config(),
        ));
        let mut index = LabelIndex::default();
        for (metric_index, metric) in ["m_total", "n_total"].into_iter().enumerate() {
            for (series, i) in ["a", "b", "c", "d", "e", "f", "g"].into_iter().enumerate() {
                index.apply(
                    Fingerprint::from_raw(
                        7_000_000 + (metric_index as u128) * 1_000 + series as u128,
                    ),
                    metric,
                    NOW_MS - HOUR,
                    0,
                    || {
                        LabelSet::from_normalized(vec![
                            ("i".to_string(), i.to_string()),
                            ("job".to_string(), "x".to_string()),
                        ])
                        .0
                    },
                );
            }
        }
        index.sweep_time_ms = NOW_MS;
        index.covered_from_ms = NOW_MS - 50 * HOUR;
        index.generation = 1;
        *cache.tenant_cache(&tenant).write_index() = index;
        let params = match instant {
            Some(true) => MetricQueryParams {
                start_ms: NOW_MS,
                end_ms: NOW_MS,
                step_ms: 0,
                peer_view: None,
            },
            Some(false) => MetricQueryParams {
                start_ms: NOW_MS - 12 * MIN,
                end_ms: NOW_MS,
                step_ms: 12 * MIN,
                peer_view: None,
            },
            None => MetricQueryParams {
                start_ms: NOW_MS - 48 * HOUR,
                end_ms: NOW_MS,
                step_ms: 12 * MIN,
                peer_view: None,
            },
        };
        let expr = pulsus_promql::parse(query).expect("parses");
        let server = StubServer::start(Mode::Code(60));
        let slot = LevelSlot::new();
        slot.set(Levels {
            levels: [60_000i64, 720_000]
                .into_iter()
                .map(|res_ms| Level {
                    res_ms,
                    table: format!("metric_samples_{}s", res_ms / 1_000),
                    from_ms: 0,
                })
                .collect(),
            shards: 1,
            counter_buckets: 0,
        });
        let engine = MetricsEngine::new(stub_client(&[&server]).await, cache, metrics_config())
            .with_rollup_levels(Arc::new(slot))
            .explain_only();
        let engine = match cap {
            Some(c) => engine.with_statement_cap(c),
            None => engine,
        };
        engine
            .query_explain_only(&tenant, &expr, &params, None, false)
            .await
            .unwrap_or_else(|err| panic!("{err:?}"))
    }

    /// The escaped length of the node `got` pushed.
    pub(crate) fn p3b_node_len(got: &ExplainOnly) -> u64 {
        let node = got
            .explain
            .stages
            .iter()
            .find(|s| s.name == "pushed_aggregate" && !s.sql.starts_with("declined"))
            .unwrap_or_else(|| panic!("no pushed node: {:#?}", got.explain.stages));
        node.sql.replace('?', "??").len() as u64
    }

    /// **T-P3b-11** (plan-P3b §2.3): with the cap below both of the node's
    /// table-less forms, a table form of 131,072 bytes is sent, one node
    /// statement; one of 131,073 bytes is declined, no node statement.
    #[tokio::test]
    async fn t_p3b_11_the_table_form_is_the_third_try() {
        let len = p3b_node_len(&p3b_join_explain_only(None).await);
        let mut failures = Vec::new();
        for (pad, sent) in [(TABLE_QUERY_MAX, 1usize), (TABLE_QUERY_MAX + 1, 0)] {
            TABLE_FORM_LEN.with(|l| l.set(Some(pad)));
            let got = p3b_join_explain_only(Some(len)).await;
            TABLE_FORM_LEN.with(|l| l.set(None));
            let nodes: Vec<&str> = got
                .statements
                .iter()
                .map(|s| s.sql.as_str())
                .filter(|sql| sql.contains("grid_start"))
                .collect();
            let declined =
                got.explain.stages.iter().any(|s| {
                    s.name == "pushed_aggregate" && s.sql == "declined: StatementTooLarge"
                });
            let tabled = nodes
                .iter()
                .all(|sql| sql.contains("FROM ids_lhs") && sql.len() == pad);
            if nodes.len() != sent || declined != (sent == 0) || !tabled {
                failures.push(format!(
                    "table form {pad} bytes: {} node statements ({:?}), declined {declined}",
                    nodes.len(),
                    nodes.iter().map(|s| s.len()).collect::<Vec<_>>()
                ));
            }
        }
        assert!(failures.is_empty(), "T-P3b-11:\n{}", failures.join("\n"));
    }

    const TABLE_QUERY_MAX: usize = pulsus_clickhouse::TABLE_QUERY_TEXT_MAX;

    /// The 12j fixture's two literal lists' total length, as the sides hold
    /// them.
    fn p4c_lists_len() -> u64 {
        [7_000_000u128, 7_001_000]
            .iter()
            .map(|base| {
                let fps: Vec<Fingerprint> =
                    (0..7).map(|s| Fingerprint::from_raw(base + s)).collect();
                sample::render_fingerprint_list(&sql_literals(&fps)).len() as u64
            })
            .sum()
    }

    /// **T-P4c-8**: plan-P4c §4.3's seven rows on the 12j fixture, with a
    /// sibling the cache lists (so no table form is offered) and without:
    /// per row (renders, `declined: StatementTooLarge` stages, statements,
    /// statements reading `ids_lhs`). Lists that reach the cap render no
    /// table-less form; one byte under, tries 1 and 2 are rendered as today;
    /// at the node's own length the table form follows try 1.
    #[tokio::test]
    async fn t_p4c_8_lists_at_the_cap_render_no_table_less_form() {
        let join = r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#;
        let sibling = format!("{join} + count(last_over_time(m_total{{job=\"x\"}}[12m]))");
        // The two figures the rows' caps are taken from, asserted first.
        assert_eq!(p4c_lists_len(), 150, "the two lists' total length");
        let uncapped = p4c_explain_only(join, None, None).await;
        let node: Vec<usize> = uncapped.statements.iter().map(|s| s.sql.len()).collect();
        assert_eq!(node, vec![11_362], "the uncapped node's length");
        let mut failures = Vec::new();
        for (row, query, cap, want) in [
            (
                1,
                sibling.as_str(),
                149u64,
                (0usize, 1usize, 3usize, 0usize),
            ),
            (2, sibling.as_str(), 150, (0, 1, 3, 0)),
            (3, sibling.as_str(), 151, (2, 1, 3, 0)),
            (4, join, 149, (0, 1, 2, 0)),
            (5, join, 150, (0, 1, 2, 0)),
            (6, join, 151, (1, 1, 2, 0)),
            (7, join, 11_362, (2, 0, 1, 1)),
        ] {
            NODE_RENDERS.with(|n| n.set(0));
            let got = p4c_explain_only(query, None, Some(cap)).await;
            let rendered = NODE_RENDERS.with(|n| n.get());
            let declined = got
                .explain
                .stages
                .iter()
                .filter(|s| s.sql == "declined: StatementTooLarge")
                .count();
            let tabled = got
                .statements
                .iter()
                .filter(|s| s.sql.contains("ids_lhs"))
                .count();
            let have = (rendered, declined, got.statements.len(), tabled);
            if have != want {
                failures.push(format!("row {row} (cap {cap}): {have:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "T-P4c-8:\n{}", failures.join("\n"));
    }

    /// **T-P4c-8b**: two listed level sides counted past both limits
    /// (60,000 syntax nodes, 1,048,577 series) decline on an instant grid
    /// and are not counted on a range grid.
    #[tokio::test]
    async fn t_p4c_8b_the_count_stays_on_an_instant_grid() {
        let query = r#"sum(rate(m_total{job="x"}[12m]) / rate(n_total{job="x"}[12m]))"#;
        let mut failures = Vec::new();
        for (what, instant, split) in [("instant", true, true), ("2-point range", false, false)] {
            COUNT_INPUTS.with(|c| c.set(Some((60_000, 1_048_577))));
            let got = p4c_explain_only(query, Some(instant), None).await;
            COUNT_INPUTS.with(|c| c.set(None));
            let declined = got
                .explain
                .stages
                .iter()
                .any(|s| s.sql == "declined: SplitListedMembers");
            if declined != split {
                failures.push(format!(
                    "{what}: SplitListedMembers {declined}, want {split}"
                ));
            }
        }
        assert!(failures.is_empty(), "T-P4c-8b:\n{}", failures.join("\n"));
    }

    /// A server for T-P3b-8 on a loopback port: it answers the connect
    /// ping, and the one request carrying an external table with the
    /// header and `first` row, then holds `second` until the reader has
    /// taken a held row or 5 s pass. It sends back that request's target
    /// and body, and whether it waited the 5 s out.
    fn held_server(
        header: Vec<u8>,
        first: Vec<u8>,
        second: Vec<u8>,
    ) -> (u16, std::sync::mpsc::Receiver<(String, Vec<u8>, bool)>) {
        use std::io::{Read, Write};
        use std::sync::atomic::Ordering;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(mut sock) = sock else { return };
                let (tx, header, first, second) =
                    (tx.clone(), header.clone(), first.clone(), second.clone());
                std::thread::spawn(move || {
                    let mut pending = Vec::new();
                    let mut buf = [0u8; 8192];
                    loop {
                        let head_end = loop {
                            if let Some(i) = pending.windows(4).position(|w| w == b"\r\n\r\n") {
                                break i + 4;
                            }
                            match sock.read(&mut buf) {
                                Ok(0) | Err(_) => return,
                                Ok(n) => pending.extend_from_slice(&buf[..n]),
                            }
                        };
                        let head = String::from_utf8_lossy(&pending[..head_end]).to_string();
                        let len: usize = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().to_string())
                            })
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0);
                        while pending.len() < head_end + len {
                            match sock.read(&mut buf) {
                                Ok(0) | Err(_) => return,
                                Ok(n) => pending.extend_from_slice(&buf[..n]),
                            }
                        }
                        let body = pending[head_end..head_end + len].to_vec();
                        pending.drain(..head_end + len);
                        let target = head.split_whitespace().nth(1).unwrap_or("").to_string();
                        let block = |b: &[u8]| clickhouse::_priv::lz4_compress(b).expect("lz4");
                        let reply = |sock: &mut std::net::TcpStream, parts: &[Vec<u8>]| {
                            let n: usize = parts.iter().map(Vec::len).sum();
                            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {n}\r\n\r\n");
                            sock.write_all(head.as_bytes()).is_ok()
                        };
                        if !body.windows(7).any(|w| w == b"ids_lhs") {
                            let one = block(b"1\n").to_vec();
                            if !reply(&mut sock, std::slice::from_ref(&one))
                                || sock.write_all(&one).is_err()
                            {
                                return;
                            }
                            continue;
                        }
                        let mut first_part = header.clone();
                        first_part.extend_from_slice(&first);
                        let (first_block, second_block) =
                            (block(&first_part).to_vec(), block(&second).to_vec());
                        if !reply(&mut sock, &[first_block.clone(), second_block.clone()])
                            || sock.write_all(&first_block).is_err()
                        {
                            return;
                        }
                        let _ = sock.flush();
                        let since = std::time::Instant::now();
                        let mut waited_out = false;
                        while held_rows::TAKEN.load(Ordering::SeqCst) == 0 {
                            if since.elapsed() > std::time::Duration::from_secs(5) {
                                waited_out = true;
                                break;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(10));
                        }
                        let _ = sock.write_all(&second_block);
                        let _ = sock.flush();
                        let _ = tx.send((target, body, waited_out));
                    }
                });
            }
        });
        (port, rx)
    }

    /// **T-P3b-8** (plan-P3b §2.4): a table node's statement left unmarked
    /// is refused before anything is sent; a marked one is sent with its
    /// table, and its rows reach the reader as they arrive: the first is
    /// taken while the second is held.
    #[tokio::test(flavor = "multi_thread")]
    async fn t_p3b_8_a_table_read_streams_its_rows() {
        use super::super::grouped::{Grid, PushedRangeFn, RangeAggOp, RangePush};
        use super::render::check::UNCHECKED;
        let table = Form::Table { once: false };
        // The node's tables as the send builds them, from its fallback.
        let push = RangePush {
            op: RangeAggOp::Sum,
            func: PushedRangeFn::Rate,
            selector: 0,
            metric_name: Some("m_total".to_string()),
            grouping: None,
            grid: Grid {
                start_ms: 0,
                step_ms: 60_000,
                points: 2,
                lookback_ms: 300_000,
            },
            range_ms: 300_000,
        };
        let fallbacks = vec![(
            0,
            fallback_of(vec![(
                Fingerprint::from_raw(7),
                LabelSet::from_verbatim([("i".to_string(), "a".to_string())]),
            )]),
        )];
        let of = |stmt: &Statement| node_tables(stmt, &push, &fallbacks);
        let mut failures = Vec::new();
        // An unmarked table statement: refused, nothing sent.
        let server = StubServer::start(Mode::Code(60));
        let from = server.answered();
        let engine = engine(&server).await;
        let unmarked = Statement::unchecked_for_test(
            "SELECT gid, gi, agg FROM ids_lhs",
            ReadShape::Samples,
            Some(ChargeRule::Every),
            Forms::One(table),
            LabelSource::Groups,
        );
        let tables = of(&unmarked);
        let got = engine
            .range_rows(unmarked, &SampleBudget::new(100), tables)
            .await;
        if !matches!(&got, Err(ReadError::Contract(b)) if *b == UNCHECKED) {
            failures.push(format!("unmarked: {:?}", got.err()));
        }
        if server.answered() != from || !server.recorded().is_empty() {
            failures.push(format!("unmarked: {} sent", server.answered() - from));
        }
        // A marked one through the held server.
        let header = {
            let mut bytes = vec![3u8];
            for name in ["gid", "gi", "agg"] {
                bytes.push(name.len() as u8);
                bytes.extend_from_slice(name.as_bytes());
            }
            for ty in [
                "Array(Tuple(String, String))",
                "UInt32",
                "Nullable(Float64)",
            ] {
                bytes.push(ty.len() as u8);
                bytes.extend_from_slice(ty.as_bytes());
            }
            bytes
        };
        let row = |gi: u32, value: f64| {
            let mut bytes = vec![1u8];
            for s in [held_rows::KEY, "x"] {
                bytes.push(s.len() as u8);
                bytes.extend_from_slice(s.as_bytes());
            }
            bytes.extend_from_slice(&gi.to_le_bytes());
            bytes.push(0);
            bytes.extend_from_slice(&value.to_le_bytes());
            bytes
        };
        held_rows::TAKEN.store(0, std::sync::atomic::Ordering::SeqCst);
        let (port, rx) = held_server(header, row(0, 1.0), row(1, 2.0));
        let client = ChClient::new(pulsus_clickhouse::ChConnConfig {
            endpoints: vec![pulsus_clickhouse::ChEndpoint {
                host: "127.0.0.1".to_string(),
                http_port: port,
                zone: None,
            }],
            database: "default".to_string(),
            pool_size: 2,
            query_timeout: std::time::Duration::from_secs(15),
            ..pulsus_clickhouse::ChConnConfig::default()
        })
        .await
        .expect("connect to the held server");
        let engine = MetricsEngine::new(
            client,
            std::sync::Arc::new(super::super::labels::LabelCache::new(
                stub_client_of(&server).await,
                super::super::pass_failure_tests::cache_config(),
            )),
            crate::metrics::read_cache_stub_tests::metrics_config(),
        );
        let marked = Statement::for_test(
            "SELECT gid, gi, agg FROM ids_lhs",
            ReadShape::Samples,
            Some(ChargeRule::Every),
            Forms::One(table),
            LabelSource::Groups,
        );
        let tables = of(&marked);
        if tables.len() != 1 {
            failures.push(format!("{} tables for one table side", tables.len()));
        }
        let got = engine
            .range_rows(marked, &SampleBudget::new(100), tables)
            .await;
        match rx.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok((target, body, waited_out)) => {
                if waited_out {
                    failures.push("row 1 was not taken while row 2 was held".to_string());
                }
                let body = String::from_utf8_lossy(&body);
                if !target.contains("ids_lhs_structure=") || !body.contains("name=\"ids_lhs\"") {
                    failures.push(format!("the request carries no table: {target}"));
                }
            }
            Err(e) => failures.push(format!("no request: {e}")),
        }
        let taken = held_rows::TAKEN.load(std::sync::atomic::Ordering::SeqCst);
        if got.is_err() || taken != 2 {
            failures.push(format!("{taken} rows taken: {:?}", got.err()));
        }
        assert!(failures.is_empty(), "T-P3b-8:\n{}", failures.join("\n"));
    }

    async fn stub_client_of(server: &StubServer) -> ChClient {
        super::super::pass_failure_tests::stub_client(&[server]).await
    }
}
